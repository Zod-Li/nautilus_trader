"""Runtime client, warmup loader, readiness gate, alert, and instrument metadata helpers for `nautilus_trader.quant.nodes`."""

from __future__ import annotations

import json
import logging
import math
import os
import time
import urllib.request
import uuid
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Any

import psycopg2
from quant_kernel.contracts import inject_trace_headers
from quant_kernel.contracts import trace_span

from nautilus_trader.adapters.datainfra import DataInfraCatalog
from nautilus_trader.adapters.datainfra import DataInfraConfig
from nautilus_trader.model import Bar
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.quant.contracts.execution_seams import FreezeLatchRequest
from nautilus_trader.quant.contracts.execution_seams import PlanGateBackend
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import _to_decimal
from nautilus_trader.quant.contracts.models import rule_612_tick_size
from nautilus_trader.quant.nodes.live_guard_sync import CriticalAlertRecord
from nautilus_trader.quant.nodes.live_guard_sync import record_critical_alert_outbox
from nautilus_trader.quant.nodes.live_node_types import AccountEquityMetadataRecord
from nautilus_trader.quant.nodes.live_node_types import FreezeErrorPolicy
from nautilus_trader.quant.nodes.live_node_types import InstrumentCriticalAlert
from nautilus_trader.quant.nodes.live_node_types import InstrumentReadinessContext
from nautilus_trader.quant.nodes.live_node_types import LiveNodeAlertRecord
from nautilus_trader.quant.nodes.live_node_types import ResolvedInstrumentEntry
from nautilus_trader.quant.nodes.live_node_types import SipFeederConfigPolicy
from nautilus_trader.quant.nodes.live_node_types import SipFeederSyncResult
from nautilus_trader.quant.nodes.live_node_types import WarmupBarQuerySpec
from nautilus_trader.quant.strategies.base import required_warmup_bars


if TYPE_CHECKING:
    from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy


logger = logging.getLogger(__name__)
_INSERT_CRITICAL_ALERT_SQL = (
    "INSERT INTO alert_outbox (event_type, severity, source, title, body, payload, dedup_key, status) "
    "VALUES (%s, 'CRITICAL', 'nautilus:live_node', %s, %s, %s::jsonb, %s, 'PENDING') "
    "ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL AND status IN ('PENDING', 'FAILED') DO NOTHING"
)


class SipFeederSubscriptionClient:
    """Single-responsibility HTTP client syncing active plan and carry-over symbols with `sip-feeder`."""

    def __init__(
        self, base_url: str | None = None, *, timeout_secs: float = 5.0,
        max_retries: int = 2, config_policy: SipFeederConfigPolicy = SipFeederConfigPolicy.OPTIONAL,
    ) -> None:
        raw = str(base_url).strip() if base_url is not None else os.environ.get("SIP_FEEDER_URL", "").strip()
        self._base_url = raw.rstrip("/")
        self._timeout_secs = max(0.5, float(timeout_secs))
        self._max_retries = max(0, int(max_retries))
        self._config_policy = config_policy

    @property
    def base_url(self) -> str:
        return self._base_url

    @property
    def is_configured(self) -> bool:
        return bool(self._base_url)

    @staticmethod
    def normalize_symbols(symbols: Iterable[str]) -> list[str]:
        normalized = {tok for raw in symbols if raw and (tok := str(raw).strip().upper().split(".", 1)[0].strip())}
        return sorted(normalized)

    def _request_subscriptions(self, method: str, symbols: Sequence[str]) -> dict[str, object]:
        payload_bytes = json.dumps({"bars": list(symbols), "quotes": list(symbols), "statuses": list(symbols)}).encode("utf-8")
        url, verb = f"{self._base_url}/v1/subscriptions", method.upper()
        with trace_span(f"sip_feeder.{verb} /v1/subscriptions", attributes={"http.request.method": verb, "symbol.count": len(symbols)}, kind="CLIENT"):
            for attempt in range(self._max_retries + 1):
                headers: dict[str, str] = {"Content-Type": "application/json"}
                inject_trace_headers(headers)
                req = urllib.request.Request(url, data=payload_bytes, headers=headers, method=verb)
                try:
                    with urllib.request.urlopen(req, timeout=self._timeout_secs) as resp:
                        raw_body = resp.read().decode("utf-8")
                        return json.loads(raw_body) if raw_body.strip() else {}
                except Exception as exc:
                    if attempt == self._max_retries:
                        raise RuntimeError(f"sip-feeder {verb} {url} failed for symbols={list(symbols)}: {exc}") from exc
        raise RuntimeError(f"sip-feeder {verb} {url} failed for symbols={list(symbols)}")

    def sync_plan_subscriptions(self, active_symbols: Iterable[str], remove_symbols: Iterable[str] = ()) -> SipFeederSyncResult:
        """Synchronize active and retired symbols with `sip-feeder`, failing closed when required."""
        active_list = self.normalize_symbols(active_symbols)
        active_set = set(active_list)
        remove_list = [s for s in self.normalize_symbols(remove_symbols) if s not in active_set]
        if not self.is_configured:
            if self._config_policy is SipFeederConfigPolicy.REQUIRE_CONFIGURED:
                raise RuntimeError("SIP_FEEDER_URL is required in live/paper mode (fail-closed)")
            return SipFeederSyncResult(status="SKIPPED_UNCONFIGURED", added=tuple(active_list), removed=tuple(remove_list))
        added_view = self._request_subscriptions("POST", active_list) if active_list else None
        removed_view = self._request_subscriptions("DELETE", remove_list) if remove_list else None
        return SipFeederSyncResult(status="SYNCED", added=tuple(active_list), removed=tuple(remove_list), added_view=added_view, removed_view=removed_view)


def compute_warmup_query_start_ns(bar_timeframe: str, req_bars: int, end_ts_ns: int | None = None) -> int:
    """Compute UTC epoch start timestamp (ns) for historical warmup queries."""
    tf = str(bar_timeframe or "15m").strip().lower()
    if tf == "1w":
        lookback_days = max(365, int(req_bars * 10))
    elif tf == "1d":
        lookback_days = max(60, int(req_bars * 2) + 30)
    else:
        lookback_days = max(30, int(math.ceil(req_bars / 6.0) * 3))
    anchor_ns = int(end_ts_ns) if end_ts_ns is not None and end_ts_ns > 0 else int(datetime.now(UTC).timestamp() * 1_000_000_000)
    delta_ns = int(timedelta(days=lookback_days).total_seconds() * 1_000_000_000)
    return max(0, anchor_ns - delta_ns)


def _bar_sort_key(bar: Any) -> int:
    return int(getattr(bar, "ts_init", 0) or getattr(bar, "ts_event", 0) or 0)


def _sort_and_trim_bars(bars: Iterable[Bar], req_bars: int) -> list[Bar]:
    ordered = sorted(bars, key=_bar_sort_key)
    return ordered[-req_bars:] if len(ordered) > req_bars else ordered


def _query_clickhouse_warmup_bars(
    datainfra_config: DataInfraConfig, spec: WarmupBarQuerySpec, req_bars: int,
) -> list[Bar]:
    prim_inst = str(spec.instrument_id)
    prim_sym = prim_inst.split(".", 1)[0].strip().upper()
    venue = prim_inst.split(".", 1)[1].strip().upper() if "." in prim_inst else "ALPACA"
    catalog = None
    try:
        catalog = DataInfraCatalog(datainfra_config)
        now_ns = int(time.time() * 1_000_000_000)
        start_ts_ns = compute_warmup_query_start_ns(spec.bar_timeframe, req_bars, end_ts_ns=now_ns)
        if hasattr(catalog, "register_equity"):
            catalog.register_equity(prim_sym, venue=venue, lot_size=1)
        try:
            raw = catalog.query_bars(
                [prim_sym], start_ts_ns=start_ts_ns, end_ts_ns=now_ns, timeframe=spec.bar_timeframe,
                adjustment="adjusted", market_session="REG", venue=venue,
            )
        except TypeError:
            raw = catalog.query_bars([prim_sym], start_ns=start_ts_ns, end_ns=now_ns, timeframe=spec.bar_timeframe)
        return _sort_and_trim_bars(raw, req_bars)
    except Exception as exc:
        logger.error("ClickHouse warmup query failed for %s: %s", prim_sym, exc)
        raise
    finally:
        catalog = None


def load_warmup_bars_for_spec(
    spec: WarmupBarQuerySpec, *, bars_override: Sequence[Bar] | None = None,
    historical_bar_loader: Callable[[str, str, int], Sequence[Bar]] | None = None,
    datainfra_config: DataInfraConfig | None = None,
) -> list[Bar]:
    """Load sorted historical warmup bars from override, injected loader, or ClickHouse."""
    if bars_override is not None:
        return list(bars_override)
    req_bars = required_warmup_bars(spec.lookback_window)
    prim_sym = str(spec.instrument_id).split(".", 1)[0].strip().upper()
    if historical_bar_loader is not None:
        collected = _sort_and_trim_bars(historical_bar_loader(prim_sym, spec.bar_timeframe, req_bars), req_bars)
    elif datainfra_config is not None and getattr(datainfra_config, "clickhouse_url", None):
        collected = _query_clickhouse_warmup_bars(datainfra_config, spec, req_bars)
    else:
        collected = []
    return sorted(collected, key=_bar_sort_key)


def load_warmup_bars_for_strategy_with_sources(
    strategy: BaseArchetypeStrategy, *, bars_override: Sequence[Bar] | None = None,
    historical_bar_loader: Callable[[str, str, int], Sequence[Bar]] | None = None,
    datainfra_config: DataInfraConfig | None = None,
) -> list[Bar]:
    """Load historical warmup bars using a strategy's `archetype_config`."""
    cfg = strategy.archetype_config
    spec = WarmupBarQuerySpec(instrument_id=cfg.instrument_id, bar_timeframe=cfg.bar_timeframe, lookback_window=cfg.lookback_window)
    return load_warmup_bars_for_spec(spec, bars_override=bars_override, historical_bar_loader=historical_bar_loader, datainfra_config=datainfra_config)


def _query_clickhouse_warmup_group(
    datainfra_config: DataInfraConfig,
    group_specs: Sequence[tuple[str, WarmupBarQuerySpec, int]],
    tf_venue: tuple[str, str],
) -> dict[str, list[Bar]]:
    bar_tf, venue = tf_venue
    syms = [sym for sym, _, _ in group_specs]
    catalog = DataInfraCatalog(datainfra_config)
    now_ns = int(time.time() * 1_000_000_000)
    min_start_ns = min(compute_warmup_query_start_ns(bar_tf, req_b, end_ts_ns=now_ns) for _, _, req_b in group_specs)
    if hasattr(catalog, "register_equity"):
        for sym in syms:
            catalog.register_equity(sym, venue=venue, lot_size=1)
    try:
        raw = catalog.query_bars(
            syms, start_ts_ns=min_start_ns, end_ts_ns=now_ns, timeframe=bar_tf,
            adjustment="adjusted", market_session="REG", venue=venue,
        )
    except TypeError:
        raw = catalog.query_bars(syms, start_ns=min_start_ns, end_ns=now_ns, timeframe=bar_tf)
    by_sym: dict[str, list[Bar]] = {sym: [] for sym in syms}
    for bar in raw:
        sym_k = str(bar.bar_type.instrument_id).split(".", 1)[0].strip().upper()
        if sym_k in by_sym:
            by_sym[sym_k].append(bar)
    return {sym: _sort_and_trim_bars(by_sym.get(sym, ()), req_b) for sym, _, req_b in group_specs}


def load_warmup_bars_batch_with_sources(
    specs_by_symbol: Mapping[str, WarmupBarQuerySpec],
    *,
    bars_override_by_symbol: Mapping[str, Sequence[Bar]] | None = None,
    historical_bar_loader: Callable[[str, str, int], Sequence[Bar]] | None = None,
    datainfra_config: DataInfraConfig | None = None,
) -> dict[str, list[Bar]]:
    """Batch-load historical warmup bars across symbols with 1 ClickHouse query per `(timeframe, venue)`."""
    out: dict[str, list[Bar]] = {}
    groups: dict[tuple[str, str], list[tuple[str, WarmupBarQuerySpec, int]]] = {}
    for raw_sym, spec in specs_by_symbol.items():
        sym = str(raw_sym).strip().upper()
        if bars_override_by_symbol and sym in bars_override_by_symbol:
            out[sym] = sorted(bars_override_by_symbol[sym], key=_bar_sort_key)
            continue
        req_bars = required_warmup_bars(spec.lookback_window)
        if historical_bar_loader is not None:
            out[sym] = _sort_and_trim_bars(historical_bar_loader(sym, spec.bar_timeframe, req_bars), req_bars)
            continue
        if datainfra_config is None or not getattr(datainfra_config, "clickhouse_url", None):
            out[sym] = []
            continue
        inst_s = str(spec.instrument_id)
        venue = inst_s.split(".", 1)[1].strip().upper() if "." in inst_s else "ALPACA"
        groups.setdefault((spec.bar_timeframe, venue), []).append((sym, spec, req_bars))
    for tf_venue, grp in groups.items():
        out.update(_query_clickhouse_warmup_group(datainfra_config, grp, tf_venue))  # type: ignore[arg-type]
    return out


def prefetch_plan_item_warmup_bars(
    items: Sequence[PlanItemContract],
    *,
    bars_override_by_symbol: Mapping[str, Sequence[Bar]] | None = None,
    historical_bar_loader: Callable[[str, str, int], Sequence[Bar]] | None = None,
    datainfra_config: DataInfraConfig | None = None,
) -> dict[str, list[Bar]]:
    """Batch-prefetch historical warmup bars for `PlanItemContract`s (1 CH query per timeframe/venue)."""
    specs = {
        str(it.symbol).strip().upper(): WarmupBarQuerySpec(
            instrument_id=it.strategy_config.instrument_id,
            bar_timeframe=it.strategy_config.bar_timeframe,
            lookback_window=it.strategy_config.lookback_window,
        )
        for it in items
    }
    return load_warmup_bars_batch_with_sources(
        specs,
        bars_override_by_symbol=bars_override_by_symbol,
        historical_bar_loader=historical_bar_loader,
        datainfra_config=datainfra_config,
    )


def mount_strategy_on_node_and_trader(node: Any, strategy: Any) -> None:
    """Mount a `Strategy` onto `LiveNode` and its underlying `Trader` (ignoring duplicate-already-added)."""
    node.add_strategy(strategy)
    trader = getattr(node, "trader", None)
    if trader is not None and hasattr(trader, "add_strategy"):
        try:
            trader.add_strategy(strategy)
        except Exception as trader_exc:
            if "already" not in str(trader_exc).lower() and "duplicate" not in str(trader_exc).lower():
                raise


def verify_rust_live_node_contract(node: object) -> object | None:
    """Verify the target runtime node exposes a compiled cache supporting instrument registration."""
    try:
        cache_obj = getattr(node, "cache", None)
    except RuntimeError:
        return None
    if cache_obj is None:
        return None
    if not callable(getattr(cache_obj, "add_instrument", None)) or not callable(getattr(cache_obj, "instrument", None)):
        raise RuntimeError(f"Rust Cache contract violated on {type(cache_obj).__name__}: missing callable add_instrument() or instrument()")
    return cache_obj


def record_live_node_critical_alert(dsn: str | None, alert: LiveNodeAlertRecord) -> None:
    """Persist a `CRITICAL` alert outbox record from `LiveNodeAlertRecord`."""
    record_critical_alert_outbox(
        dsn,
        CriticalAlertRecord(event_type=alert.event_type, title=alert.title, body=alert.body, payload=alert.payload, dedup_key=alert.dedup_key),
    )


def emit_critical_instrument_alert(dsn: str | None, alert: InstrumentCriticalAlert) -> None:
    """Persist a symbol-scoped `CRITICAL` alert into `alert_outbox` if present."""
    if not dsn:
        return
    try:
        conn = psycopg2.connect(dsn, connect_timeout=5)
        try:
            with conn, conn.cursor() as cur:
                cur.execute("SELECT to_regclass('public.alert_outbox')")
                row = cur.fetchone()
                if not row or row[0] is None:
                    return
                dedup = f"{alert.event_type}:{alert.symbol}:{uuid.uuid4().hex[:12]}"
                cur.execute(_INSERT_CRITICAL_ALERT_SQL, (alert.event_type, alert.title, alert.body, json.dumps(dict(alert.payload)), dedup))
        finally:
            conn.close()
    except Exception as exc:
        logger.error("Failed to insert CRITICAL alert %s for %s: %s", alert.event_type, alert.symbol, exc)


def latch_backend_freeze_safe(
    pg_backend: PlanGateBackend | None, request: FreezeLatchRequest,
    *, error_policy: FreezeErrorPolicy = FreezeErrorPolicy.LOG_AND_CONTINUE,
) -> None:
    """Latch `ENTRY_FREEZE` on `pg_backend` respecting the configured error policy."""
    if pg_backend is None:
        return
    eff_reason = str(request.reason or "").strip() or str(request.alert_event_type or "").strip() or "ENTRY_FREEZE"
    normalized_req = replace(request, reason=eff_reason)
    if error_policy is FreezeErrorPolicy.RAISE_ON_ERROR:
        pg_backend.latch_entry_freeze(normalized_req)
        return
    try:
        pg_backend.latch_entry_freeze(normalized_req)
    except Exception as freeze_exc:
        logger.error("Failed latching ENTRY_FREEZE (%s): %s", request.alert_event_type, freeze_exc)


def trip_critical_freeze(
    pg_backend: PlanGateBackend | None, dsn: str | None, *, event_type: str, symbol: str, reason: str,
) -> None:
    """Fail closed by latching `ENTRY_FREEZE` and recording a `CRITICAL` symbol alert."""
    latch_backend_freeze_safe(
        pg_backend, FreezeLatchRequest(reason=reason, updated_by=f"nautilus:live_node:{symbol}", alert_event_type=event_type),
        error_policy=FreezeErrorPolicy.RAISE_ON_ERROR,
    )
    emit_critical_instrument_alert(
        dsn, InstrumentCriticalAlert(event_type=event_type, symbol=symbol, title=reason, body=reason, payload={"symbol": symbol, "reason": reason}),
    )


def _add_resolved_instruments_to_cache(
    cache_obj: Any, resolved_instruments: Mapping[str, ResolvedInstrumentEntry],
) -> None:
    add_ccy = getattr(cache_obj, "add_currency", None)
    for entry in resolved_instruments.values():
        inst = getattr(entry, "instrument", None)
        if inst is None:
            continue
        if callable(add_ccy) and (q_ccy := getattr(inst, "quote_currency", None)) is not None:
            add_ccy(q_ccy)
        cache_obj.add_instrument(inst)


def _register_and_verify_cache_instruments(
    cache_obj: Any, items: Sequence[PlanItemContract],
    resolved_instruments: Mapping[str, ResolvedInstrumentEntry], venue: str,
) -> None:
    if not callable(getattr(cache_obj, "add_instrument", None)) or not callable(getattr(cache_obj, "instrument", None)):
        raise RuntimeError(f"Rust PyCache contract missing add_instrument/instrument on {type(cache_obj).__name__}")
    _add_resolved_instruments_to_cache(cache_obj, resolved_instruments)
    missing_ids: list[str] = []
    for item in items:
        if not (sym := str(getattr(item, "symbol", "") or "").strip().upper()):
            continue
        entry = resolved_instruments.get(sym)
        inst_obj = getattr(entry, "instrument", None) if entry is not None else None
        inst_id = getattr(inst_obj, "id", None) if inst_obj is not None else InstrumentId.from_str(f"{sym}.{venue}")
        if cache_obj.instrument(inst_id) is None:
            missing_ids.append(str(inst_id))
    if missing_ids:
        raise RuntimeError(f"Instrument read-back verification failed for Cache: missing {missing_ids}")


def _record_readiness_freeze_and_alert(
    ctx: InstrumentReadinessContext, title: str, body: str, payload: Mapping[str, object], error_policy: FreezeErrorPolicy,
) -> None:
    td_key = ctx.trading_date.isoformat() if ctx.trading_date else "na"
    latch_backend_freeze_safe(ctx.pg_backend, FreezeLatchRequest(reason=body, updated_by="nautilus:readiness_gate"), error_policy=error_policy)
    record_live_node_critical_alert(
        ctx.dsn, LiveNodeAlertRecord(event_type="LIVE_NODE_INSTRUMENT_CACHE_UNREADY", title=title, body=body, payload=payload, dedup_key=f"LIVE_NODE_INSTRUMENT_CACHE_UNREADY:{td_key}"),
    )


def verify_plan_instruments_ready(
    cache_obj: object, items: Sequence[PlanItemContract], resolved_instruments: Mapping[str, ResolvedInstrumentEntry],
    *, readiness_context: InstrumentReadinessContext | None = None,
) -> None:
    """Register all resolved plan instruments into Rust `PyCache` and read-back verify every item (fail-closed)."""
    ctx = readiness_context or InstrumentReadinessContext()
    td_iso = ctx.trading_date.isoformat() if ctx.trading_date else None
    if cache_obj is None:
        if items or any(getattr(e, "instrument", None) is not None for e in resolved_instruments.values()):
            msg = "LIVE_NODE_INSTRUMENT_CACHE_UNREADY: node.cache is None"
            _record_readiness_freeze_and_alert(ctx, "LiveNode Startup Readiness Gate Failed (cache=None)", msg, {"trading_date": td_iso}, FreezeErrorPolicy.RAISE_ON_ERROR)
            raise RuntimeError(msg)
        return
    try:
        _register_and_verify_cache_instruments(cache_obj, items, resolved_instruments, ctx.venue)
    except Exception as exc:
        msg = f"LIVE_NODE_INSTRUMENT_CACHE_UNREADY: {exc}"
        logger.critical("%s", msg, exc_info=True)
        payload: dict[str, object] = {"trading_date": td_iso, "symbols": [str(i.symbol) for i in items], "error": str(exc)}
        _record_readiness_freeze_and_alert(ctx, "LiveNode Instrument Cache Readiness Gate Failed", msg, payload, FreezeErrorPolicy.LOG_AND_CONTINUE)
        raise RuntimeError(msg) from exc


def is_carry_over_item(item: PlanItemContract) -> bool:
    """Return True if `item` represents an existing carry-over / renewed position."""
    co_status = str(getattr(item, "carry_over_status", None) or item.sizing_trace.get("carry_over_status") or "").strip().upper()
    return (
        co_status in ("RENEWED_ACTIVE", "CARRY_OVER_EXIT_ONLY", "THESIS_INVALIDATED_EXIT")
        or item.sizing_trace.get("carry_over_position_qty") is not None
        or item.filled_qty > Decimal(0)
    )


def _resolve_equity_tick_and_lot(rec: Mapping[str, object], ref_price: float | None) -> tuple[int, str, int]:
    raw_tick, raw_prec = rec.get("price_increment"), rec.get("price_precision")
    if raw_tick is not None and raw_prec is not None:
        prec = max(1, min(9, int(raw_prec)))  # type: ignore[arg-type]
        tick_str = f"{_to_decimal(raw_tick, 'price_increment'):.{prec}f}"
    else:
        ref_dec = Decimal(str(ref_price)) if ref_price is not None and float(ref_price) > 0.0 else Decimal(100)
        prec = 4 if rule_612_tick_size(ref_dec) < Decimal("0.01") else 2
        tick_str = "0.0001" if prec == 4 else "0.01"
    raw_lot = rec.get("lot_size") or rec.get("min_order_size") or 1
    return prec, tick_str, max(1, int(Decimal(str(raw_lot))))


def equity_from_metadata_record(
    record: AccountEquityMetadataRecord | Mapping[str, object], venue_str: str = "ALPACA", ref_price: float | None = None,
) -> Equity:
    """Construct a Nautilus `Equity` from an `AccountEquityMetadataRecord` or DB mapping."""
    rec = record.to_db_record() if isinstance(record, AccountEquityMetadataRecord) else record
    sym = str(rec.get("symbol") or "").split(".", 1)[0].strip().upper()
    inst_id = InstrumentId.from_str(f"{sym}.{venue_str}")
    prec, tick_str, lot_int = _resolve_equity_tick_and_lot(rec, ref_price)
    return Equity(
        instrument_id=inst_id, raw_symbol=inst_id.symbol, currency=Currency.from_str("USD"),
        price_precision=prec, price_increment=Price.from_str(tick_str), lot_size=Quantity.from_int(lot_int),
        ts_event=0, ts_init=0,
    )


def metadata_record_from_equity(eq: Equity) -> AccountEquityMetadataRecord:
    """Extract an immutable `AccountEquityMetadataRecord` from a Nautilus `Equity`."""
    sym = str(eq.id.symbol).split(".", 1)[0].strip().upper()
    inc = _to_decimal(getattr(eq, "price_increment", None) or Decimal("0.01"), "price_increment")
    prec = max(1, min(9, int(getattr(eq, "price_precision", 2) or 2)))
    lot = _to_decimal(getattr(eq, "lot_size", None) or getattr(eq, "min_quantity", None) or 1, "lot_size")
    min_qty = _to_decimal(getattr(eq, "min_quantity", None) or lot, "min_order_size")
    return AccountEquityMetadataRecord(symbol=sym, min_order_size=min_qty, price_increment=inc, price_precision=prec, lot_size=lot)


def sync_sip_feeder_with_alert(
    client: Any, active_symbols: Sequence[str], remove_symbols: Sequence[str],
    readiness_context: InstrumentReadinessContext | None = None,
) -> dict[str, object]:
    """Synchronize sip-feeder subscriptions and record freeze/alert fail-closed diagnostics on error."""
    ctx = readiness_context or InstrumentReadinessContext()
    try:
        raw_res = client.sync_plan_subscriptions(active_symbols=active_symbols, remove_symbols=remove_symbols)
        return raw_res.to_dict() if isinstance(raw_res, SipFeederSyncResult) else dict(raw_res)
    except Exception as exc:
        logger.error("Failed to synchronize sip-feeder subscriptions during rollover (active=%s, remove=%s): %s", active_symbols, remove_symbols, exc)
        msg = f"SIP_FEEDER_SUBSCRIPTION_SYNC_FAILED: {exc}"
        latch_backend_freeze_safe(ctx.pg_backend, FreezeLatchRequest(reason=msg, updated_by="nautilus:sip_feeder_sync"), error_policy=FreezeErrorPolicy.LOG_AND_CONTINUE)
        td_key = ctx.trading_date.isoformat() if ctx.trading_date else "na"
        record_live_node_critical_alert(
            ctx.dsn,
            LiveNodeAlertRecord(
                event_type="SIP_FEEDER_SUBSCRIPTION_SYNC_FAILED", title="sip-feeder Rollover Subscription Synchronization Failed",
                body=msg, payload={"active_symbols": list(active_symbols), "remove_symbols": list(remove_symbols), "error": str(exc)},
                dedup_key=f"SIP_FEEDER_SUBSCRIPTION_SYNC_FAILED:rollover:{td_key}",
            ),
        )
        added = tuple(SipFeederSubscriptionClient.normalize_symbols(active_symbols))
        return SipFeederSyncResult(status="ERROR", added=added, removed=tuple(remove_symbols), error=str(exc)).to_dict()


__all__ = [
    "SipFeederSubscriptionClient", "compute_warmup_query_start_ns", "emit_critical_instrument_alert", "equity_from_metadata_record",
    "is_carry_over_item", "latch_backend_freeze_safe", "load_warmup_bars_for_spec", "load_warmup_bars_for_strategy_with_sources",
    "metadata_record_from_equity", "record_live_node_critical_alert", "sync_sip_feeder_with_alert", "trip_critical_freeze",
    "verify_plan_instruments_ready", "verify_rust_live_node_contract",
]
