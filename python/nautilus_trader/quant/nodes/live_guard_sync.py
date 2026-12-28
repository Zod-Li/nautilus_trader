"""Live-node entry guard coordinator for PDT, short-borrowability, and WS/Kafka fault freeze."""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass
from datetime import date
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Any
from typing import Mapping
from typing import Sequence
from zoneinfo import ZoneInfo

from quant_kernel.contracts import FactOwner
from quant_kernel.contracts import HealthDetailCode
from quant_kernel.contracts import HealthFact
from quant_kernel.contracts import HealthFactKind
from quant_kernel.contracts import HealthScope
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import ScopeKind

from nautilus_trader.adapters.alpaca import AlpacaAssetCatalogEntry
from nautilus_trader.adapters.alpaca import AlpacaExecClientConfig
from nautilus_trader.adapters.alpaca import AlpacaExecutionClientFactory
from nautilus_trader.adapters.alpaca import fetch_alpaca_pdt_account_state
from nautilus_trader.adapters.alpaca import load_alpaca_asset_catalog_entries
from nautilus_trader.adapters.datainfra import DataInfraDataClientFactory
from nautilus_trader.quant.contracts.execution_seams import BorrowEligibilityUpdate
from nautilus_trader.quant.contracts.execution_seams import EntryGuardSink
from nautilus_trader.quant.contracts.execution_seams import FreezeControlPort
from nautilus_trader.quant.contracts.execution_seams import FreezeLatchRequest
from nautilus_trader.quant.contracts.execution_seams import LifecycleFaultEvent
from nautilus_trader.quant.contracts.execution_seams import LifecycleFaultSource
from nautilus_trader.quant.contracts.execution_seams import PdtAccountStateUpdate
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.governance._plan_gate_lrc_helpers import PlanGateSafetyTarget
from nautilus_trader.quant.governance._plan_gate_lrc_helpers import bind_plan_gate_safety_controls
from nautilus_trader.quant.nodes._live_mode_facts_helper import LocalModeJoinEvaluator
from nautilus_trader.quant.nodes._live_mode_facts_helper import clear_feed_disconnect_fact
from nautilus_trader.quant.nodes._live_mode_facts_helper import emit_feed_disconnect_fact


FINRA_PDT_EQUITY_FLOOR_USD = Decimal(25000)
FINRA_PDT_DAY_TRADE_THRESHOLD = 3
logger = logging.getLogger(__name__)

_ALPACA_FAULT_SOURCES: dict[str, LifecycleFaultSource] = {
    "ALPACA_WS_AUTH_FAILED": LifecycleFaultSource.ALPACA_WS_AUTH_FAILED,
    "ALPACA_WS_DISCONNECTED": LifecycleFaultSource.ALPACA_WS_DISCONNECTED,
    "ALPACA_WS_RECONNECTING": LifecycleFaultSource.ALPACA_WS_RECONNECTING,
}
_ALPACA_WS_TRANSIENT_FAULT_SOURCES: frozenset[LifecycleFaultSource] = frozenset({
    LifecycleFaultSource.ALPACA_WS_DISCONNECTED,
    LifecycleFaultSource.ALPACA_WS_RECONNECTING,
})
_ALPACA_WS_FAULT_SOURCES: frozenset[LifecycleFaultSource] = frozenset(_ALPACA_FAULT_SOURCES.values())


@dataclass(frozen=True, slots=True)
class CriticalAlertRecord:
    """Typed payload for persisting a `CRITICAL` alert row into `alert_outbox`."""

    event_type: str
    title: str
    body: str
    payload: Mapping[str, Any]
    dedup_key: str
    source: str = "nautilus:live_node"


def record_critical_alert_outbox(dsn: str | None, record: CriticalAlertRecord) -> None:
    """Persists a `CRITICAL` record into PostgreSQL `alert_outbox` when `dsn` is configured."""
    dsn_str = str(dsn or "").strip()
    if not dsn_str.startswith(("postgresql://", "postgres://")):
        return
    try:
        import psycopg2

        with psycopg2.connect(dsn_str, connect_timeout=2) as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO alert_outbox (event_type, severity, source, title, body, payload, dedup_key)
                VALUES (%s, 'CRITICAL', %s, %s, %s, %s::jsonb, %s)
                ON CONFLICT (dedup_key)
                    WHERE dedup_key IS NOT NULL AND status IN ('PENDING', 'FAILED')
                DO NOTHING
                """,
                (
                    record.event_type,
                    record.source,
                    record.title,
                    record.body,
                    json.dumps(dict(record.payload)),
                    record.dedup_key,
                ),
            )
    except Exception as exc:
        logger.error("Failed persisting %s alert into alert_outbox: %s", record.event_type, exc)


def _read_attr_or_key(obj: Any, key: str) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(key)
    val = getattr(obj, key, None)
    if val is not None:
        return val
    getter = getattr(obj, "get", None)
    return getter(key) if callable(getter) else None


def _coerce_decimal_or_none(raw: Any) -> Decimal | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        dec = Decimal(str(raw).strip())
    except (InvalidOperation, ValueError, TypeError):
        return None
    return dec if dec.is_finite() else None


def _first_present(sources: tuple[Any, ...], keys: tuple[str, ...]) -> Any:
    for source in sources:
        if source is None:
            continue
        for key in keys:
            val = _read_attr_or_key(source, key)
            if val is not None:
                return val
    return None


def _extract_balance_total(event: Any) -> Decimal | None:
    balances = _read_attr_or_key(event, "balances")
    if callable(balances):
        balances = balances()
    if isinstance(balances, Mapping):
        balances = list(balances.values())
    if not isinstance(balances, (list, tuple)) or not balances:
        return None
    tot = _read_attr_or_key(balances[0], "total")
    return _coerce_decimal_or_none(tot() if callable(tot) else tot)


def _extract_event_equity(event: Any, info_obj: Any) -> Decimal | None:
    raw = _first_present((info_obj, event), ("equity_usd", "equity", "total_equity", "net_liquidation"))
    dec = _coerce_decimal_or_none(raw)
    return dec if dec is not None else _extract_balance_total(event)


def _parse_pdt_update_from_event(event: Any) -> PdtAccountStateUpdate | None:
    if event is None:
        return None
    info_obj = _read_attr_or_key(event, "info")
    sources = (info_obj, event)
    raw_pdt = _first_present(sources, ("pattern_day_trader",))
    raw_count = _first_present(sources, ("daytrade_count", "day_trade_count"))
    if raw_pdt is None and raw_count is None:
        return None

    has_int_count = raw_count is not None and not isinstance(raw_count, bool)
    day_trade_count = (
        int(raw_count) if has_int_count else (FINRA_PDT_DAY_TRADE_THRESHOLD if bool(raw_pdt) else 0)
    )
    equity_usd = _extract_event_equity(event, info_obj)
    explicit_floor = _first_present(sources, ("equity_above_pdt_floor",))
    computed_floor = equity_usd >= FINRA_PDT_EQUITY_FLOOR_USD if equity_usd is not None else False
    return PdtAccountStateUpdate(
        is_pattern_day_trader=bool(raw_pdt),
        day_trade_count=max(0, day_trade_count),
        equity_above_pdt_floor=bool(explicit_floor) if explicit_floor is not None else computed_floor,
        equity_usd=equity_usd,
    )


class LiveGuardCoordinator:
    """Coordinates live PDT, short-borrowability, and WS/Kafka fault ENTRY_FREEZE hooks."""

    def __init__(
        self,
        guard_sink: EntryGuardSink,
        freeze_port: FreezeControlPort,
        dsn: str | None = None,
    ) -> None:
        self._guard_sink = guard_sink
        self._freeze_port = freeze_port
        self._dsn = str(dsn).strip() if dsn else None
        self._lock = threading.Lock()
        self._pg_fact_lock = threading.Lock()
        self._latched_fault_keys: set[tuple[str, str]] = set()
        self._mode_evaluator = LocalModeJoinEvaluator(self._dsn)

    def sync_borrow_from_catalog(
        self,
        entries: Sequence[BorrowEligibilityUpdate],
        *,
        short_plan_symbols: frozenset[str],
    ) -> int:
        """Applies real catalog borrow flags and fails closed for missing SHORT plan symbols."""
        covered: set[str] = set()
        applied = 0
        for entry in entries:
            self._guard_sink.apply_borrow_eligibility(entry)
            covered.add(entry.symbol)
            applied += 1

        for raw_sym in sorted(short_plan_symbols):
            sym = str(raw_sym or "").split(".", 1)[0].strip().upper()
            if not sym or sym in covered:
                continue
            self._guard_sink.apply_borrow_eligibility(
                BorrowEligibilityUpdate(
                    symbol=sym,
                    shortable=False,
                    easy_to_borrow=False,
                    source="fail_closed_missing_catalog",
                )
            )
            covered.add(sym)
            applied += 1
        return applied

    def sync_pdt_snapshot(self, update: PdtAccountStateUpdate) -> None:
        """Applies a validated PDT snapshot immediately to the `EntryGuardSink`."""
        self._guard_sink.apply_pdt_account_state(update)

    def bind_pg_pool(self, pg_pool: object | None) -> None:
        """Attach a shared bounded PG connection pool for `SYSTEM_MODE` reads."""
        self._mode_evaluator.bind_pg_pool(pg_pool)

    def sync_pdt_from_account_event(self, event: object) -> bool:
        """Parses an `AccountState` / mapping event and updates PDT guards; clears transient Alpaca WS faults."""
        update = _parse_pdt_update_from_event(event)
        if update is None:
            return False
        self.sync_pdt_snapshot(update)
        self.clear_alpaca_ws_disconnect()
        return True

    def handle_lifecycle_fault(self, fault: LifecycleFaultEvent) -> None:
        """Records `LOCAL_FEED_DISCONNECT` (respecting 15s grace for transient faults; 0ms hard latch on auth fail)."""
        reason = f"{fault.alert_event_type}: [{fault.source.value}] {fault.endpoint} - {fault.reason}"
        if fault.source is LifecycleFaultSource.ALPACA_WS_AUTH_FAILED:
            self._freeze_port.latch_entry_freeze(
                FreezeLatchRequest(
                    reason=reason,
                    updated_by=f"nautilus:lifecycle_fault:{fault.source.value.lower()}",
                    alert_event_type=fault.alert_event_type,
                )
            )
        now_ns = time.time_ns()
        session_date = datetime.now(ZoneInfo("America/New_York")).date()
        dedup_pair = (fault.source.value, fault.endpoint)
        with self._lock:
            self._mode_evaluator.record_local_fact(
                HealthFact(
                    kind=HealthFactKind.LOCAL_FEED_DISCONNECT,
                    scope=HealthScope(kind=ScopeKind.GLOBAL, symbol=None),
                    owner=FactOwner.NAUTILUS_FEED,
                    detail=HealthDetailCode.DATA_WS_DISCONNECTED,
                    observed_session=session_date,
                    first_observed_ns=now_ns,
                    last_observed_ns=now_ns,
                )
            )
            is_new = dedup_pair not in self._latched_fault_keys
            self._latched_fault_keys.add(dedup_pair)
        self._sync_pg_feed_disconnect(session_date, now_ns)
        if not is_new:
            return
        record_critical_alert_outbox(
            self._dsn,
            CriticalAlertRecord(
                event_type=fault.alert_event_type,
                title=f"Adapter Lifecycle Fault Freeze: {fault.source.value}",
                body=reason,
                payload={
                    "source": fault.source.value,
                    "endpoint": fault.endpoint,
                    "reason": fault.reason,
                },
                dedup_key=f"{fault.alert_event_type}:{fault.source.value}:{fault.endpoint}",
                source=f"nautilus:lifecycle_fault:{fault.source.value.lower()}",
            ),
        )

    def _sync_pg_feed_disconnect(self, session_date: date, now_ns: int) -> None:
        if not self._dsn:
            return
        with self._pg_fact_lock:
            with self._lock:
                active_now = bool(self._latched_fault_keys)
            if not active_now:
                return
            try:
                emit_feed_disconnect_fact(self._dsn, session_date, now_ns)
            except Exception as exc:
                logger.warning("Failed publishing LOCAL_FEED_DISCONNECT fact: %s", exc)
            with self._lock:
                still_active = bool(self._latched_fault_keys)
            if not still_active:
                try:
                    clear_feed_disconnect_fact(self._dsn)
                except Exception as exc:
                    logger.warning("Failed compensating clear for LOCAL_FEED_DISCONNECT: %s", exc)

    def _clear_pg_feed_disconnect_if_empty(self) -> None:
        if not self._dsn:
            return
        with self._pg_fact_lock:
            with self._lock:
                if self._latched_fault_keys:
                    return
            try:
                clear_feed_disconnect_fact(self._dsn)
            except Exception as exc:
                logger.warning("Failed clearing LOCAL_FEED_DISCONNECT fact: %s", exc)

    def clear_feed_disconnect(
        self,
        *,
        sources: frozenset[LifecycleFaultSource] | None = None,
    ) -> None:
        """Clear latched feed fault keys (scoped to `sources` if given) and clear `LOCAL_FEED_DISCONNECT` only when empty."""
        with self._lock:
            had_faults = bool(self._latched_fault_keys)
            if sources is None:
                self._latched_fault_keys.clear()
            else:
                allowed = {src.value for src in sources}
                self._latched_fault_keys = {
                    pair for pair in self._latched_fault_keys if pair[0] not in allowed
                }
            remaining = bool(self._latched_fault_keys)
            if not remaining:
                self._mode_evaluator.clear_local_fact(
                    HealthFactKind.LOCAL_FEED_DISCONNECT,
                    HealthScope(kind=ScopeKind.GLOBAL, symbol=None),
                )
        if not remaining and had_faults:
            self._clear_pg_feed_disconnect_if_empty()

    def clear_alpaca_ws_disconnect(self) -> None:
        """Clear transient Alpaca WS disconnect/reconnect faults (preserving `ALPACA_WS_AUTH_FAILED`)."""
        self.clear_feed_disconnect(sources=_ALPACA_WS_TRANSIENT_FAULT_SOURCES)

    def clear_datainfra_stream_disconnect(self) -> None:
        """Clear `DATAINFRA_KAFKA_STREAM` fault and release `LOCAL_FEED_DISCONNECT` if no Alpaca faults remain."""
        self.clear_feed_disconnect(sources=frozenset({LifecycleFaultSource.DATAINFRA_KAFKA_STREAM}))

    def evaluate_joined_mode(
        self,
        current_session: date,
        now_ns: int,
        *,
        pg_decision: ModeDecision | None = None,
    ) -> ModeDecision:
        """Evaluate local feed facts via `evaluate_mode` and join `max(PG, local)`."""
        self._sync_pg_feed_disconnect(current_session, now_ns)
        with self._lock:
            decision = self._mode_evaluator.evaluate_joined(
                current_session, now_ns, pg_decision=pg_decision
            )
        if isinstance(self._freeze_port, PlanGateSafetyTarget):
            bind_plan_gate_safety_controls(self._freeze_port, mode_decision=decision)
        return decision

    def latch_guard_sync_failure(
        self,
        *,
        event_type: str,
        reason: str,
        payload: Mapping[str, Any] | None = None,
    ) -> None:
        """Fails closed by latching `ENTRY_FREEZE` and persisting a `CRITICAL` guard sync alert."""
        msg = f"{event_type}: {reason}"
        self._freeze_port.latch_entry_freeze(
            FreezeLatchRequest(reason=msg, updated_by="nautilus:live_guard_sync")
        )
        record_critical_alert_outbox(
            self._dsn,
            CriticalAlertRecord(
                event_type=event_type,
                title=f"Live Guard Sync Failed: {event_type}",
                body=msg,
                payload=dict(payload or {"reason": reason}),
                dedup_key=f"{event_type}:{reason[:64]}",
                source="nautilus:live_guard_sync",
            ),
        )


def load_alpaca_catalog_entries_for_live_node(
    symbols: Sequence[str],
    *,
    config: Any | None = None,
    ref_prices: Mapping[str, Any] | None = None,
    venue: str | None = None,
) -> list[AlpacaAssetCatalogEntry]:
    """Fetches `AlpacaAssetCatalogEntry` records for `NautilusLiveNodeAssembler`."""
    resolved_cfg = (
        config
        if config is not None
        else AlpacaExecClientConfig(venue=str(venue) if venue is not None else "ALPACA")
    )
    return list(
        load_alpaca_asset_catalog_entries(
            list(symbols),
            resolved_cfg,
            ref_prices=dict(ref_prices) if ref_prices else None,
        )
    )


def wire_adapter_fault_callbacks(
    datainfra_config: Any,
    alpaca_config: Any,
    coordinator: LiveGuardCoordinator,
) -> None:
    """Attaches non-blocking lifecycle fault callbacks directly on `DataInfraConfig` and `AlpacaConfig`."""
    if datainfra_config is not None:
        def _on_datainfra_fault(endpoint: str, reason: str) -> None:
            coordinator.handle_lifecycle_fault(
                LifecycleFaultEvent(
                    source=LifecycleFaultSource.DATAINFRA_KAFKA_STREAM,
                    endpoint=str(endpoint or "datainfra:kafka"),
                    reason=str(reason or "datainfra stream fault"),
                    alert_event_type="DATAINFRA_STREAM_FAULT",
                )
            )

        def _on_datainfra_reconnected(_endpoint: str) -> None:
            coordinator.clear_datainfra_stream_disconnect()

        datainfra_config.set_stream_fault_callback(
            _on_datainfra_fault,
            recovery_callback=_on_datainfra_reconnected,
        )

    if alpaca_config is not None:
        endpoint = str(alpaca_config.ws_url or "alpaca:trade_updates")

        def _on_alpaca_ws_fault(fault_kind: str, reason: str) -> None:
            kind_tok = str(fault_kind or "ALPACA_WS_DISCONNECTED").strip().upper()
            source = _ALPACA_FAULT_SOURCES.get(kind_tok, LifecycleFaultSource.ALPACA_WS_DISCONNECTED)
            coordinator.handle_lifecycle_fault(
                LifecycleFaultEvent(
                    source=source,
                    endpoint=endpoint,
                    reason=str(reason or kind_tok),
                    alert_event_type=kind_tok,
                )
            )

        def _on_alpaca_ws_recovered(_detail: str) -> None:
            coordinator.clear_alpaca_ws_disconnect()

        alpaca_config.set_ws_fault_callback(
            _on_alpaca_ws_fault,
            recovery_callback=_on_alpaca_ws_recovered,
        )


def extract_catalog_entry_parts(
    raw_obj: Any,
) -> tuple[Any, BorrowEligibilityUpdate | None, dict[str, Any] | None]:
    """Unpacks a strong-typed `AlpacaAssetCatalogEntry` (or bare `Equity`) without fabricating borrow flags."""
    if isinstance(raw_obj, AlpacaAssetCatalogEntry):
        eq = raw_obj.instrument
        sym = raw_obj.symbol.split(".", 1)[0].strip().upper()
        borrow = BorrowEligibilityUpdate(
            symbol=sym,
            shortable=raw_obj.shortable,
            easy_to_borrow=raw_obj.easy_to_borrow,
            source="alpaca_v2_assets",
        )
        meta = {
            "symbol": sym,
            "asset_class": "us_equity",
            "status": "active",
            "tradable": raw_obj.tradable,
            "marginable": raw_obj.marginable,
            "shortable": raw_obj.shortable,
            "easy_to_borrow": raw_obj.easy_to_borrow,
            "fractionable": raw_obj.fractionable,
            "min_order_size": raw_obj.min_order_size,
            "price_increment": raw_obj.price_increment or str(eq.price_increment),
            "price_precision": int(eq.price_precision),
            "lot_size": str(eq.lot_size),
        }
        return eq, borrow, meta
    return raw_obj, None, None


def borrow_update_from_cache_row(
    symbol: str,
    rec: Mapping[str, Any] | None,
) -> BorrowEligibilityUpdate | None:
    """Extracts a real `BorrowEligibilityUpdate` from PG cache only when both borrow fields exist."""
    if not rec or rec.get("shortable") is None or rec.get("easy_to_borrow") is None:
        return None
    return BorrowEligibilityUpdate(
        symbol=symbol,
        shortable=bool(rec["shortable"]),
        easy_to_borrow=bool(rec["easy_to_borrow"]),
        source="pg_instrument_metadata_cache",
    )


def hydrate_plan_guards(
    coordinator: LiveGuardCoordinator,
    plan_items: Sequence[Any],
    resolved_instruments: Mapping[str, Any],
    alpaca_config: Any | None = None,
) -> None:
    """Hydrates short-borrowability and Alpaca PDT guards after plan gate creation or rollover."""
    borrow_entries: list[BorrowEligibilityUpdate] = []
    for entry in resolved_instruments.values():
        bu = getattr(entry, "borrow_update", None)
        if isinstance(bu, BorrowEligibilityUpdate):
            borrow_entries.append(bu)

    short_syms = frozenset(
        str(getattr(item, "symbol", "") or "").strip().upper()
        for item in plan_items
        if getattr(getattr(item, "risk_envelope", None), "side", None) == PlanSide.SHORT
        and str(getattr(item, "symbol", "") or "").strip()
    )
    coordinator.sync_borrow_from_catalog(borrow_entries, short_plan_symbols=short_syms)

    if alpaca_config is None:
        return
    try:
        snap = fetch_alpaca_pdt_account_state(alpaca_config)
        coordinator.sync_pdt_snapshot(
            PdtAccountStateUpdate(
                is_pattern_day_trader=bool(snap.pattern_day_trader),
                day_trade_count=int(snap.daytrade_count),
                equity_above_pdt_floor=bool(snap.equity_above_pdt_floor),
                equity_usd=_coerce_decimal_or_none(snap.equity_usd),
            )
        )
    except Exception as exc:
        logger.critical("Failed syncing Alpaca PDT account state: %s", exc, exc_info=True)
        coordinator.latch_guard_sync_failure(
            event_type="ALPACA_PDT_SYNC_FAILED",
            reason=str(exc),
        )


def wire_and_build_node_clients(
    builder: Any,
    datainfra_config: Any,
    alpaca_config: Any,
    extra_exec_clients: Sequence[Any],
    coordinator: LiveGuardCoordinator,
) -> tuple[Any, list[str]]:
    """Wires lifecycle fault hooks, attaches data/exec clients, and builds `LiveNode`."""
    wire_adapter_fault_callbacks(datainfra_config, alpaca_config, coordinator)
    builder.add_data_client(None, DataInfraDataClientFactory(), datainfra_config)
    routed_venues: list[str] = []
    if alpaca_config is not None:
        builder.add_exec_client(None, AlpacaExecutionClientFactory(), alpaca_config)
        routed_venues.append("ALPACA")
    for extra in extra_exec_clients:
        builder.add_exec_client(extra.name, extra.factory, extra.config)
        routed_venues.append(extra.venue.strip().upper())
    return builder.build(), routed_venues


def _safe_cleanup_call(target: Any, fn: Any) -> None:
    if target is None:
        return
    try:
        fn(target)
    except Exception as exc:
        logger.debug("Ignoring cleanup failure during aborted build_live_node: %s", exc)


def cleanup_failed_live_node_build(
    pg_backend: Any,
    telemetry_actor: Any,
    collared_twap: Any,
    node: Any,
    close_pg_backend: bool,
) -> None:
    """Releases partially constructed LiveNode resources when `build_live_node` aborts."""
    if close_pg_backend:
        _safe_cleanup_call(pg_backend, lambda b: b.close())
    _safe_cleanup_call(
        telemetry_actor,
        lambda t: (
            setattr(t, "_cancel_symbol_entries_callback", None),
            setattr(t, "_plan_gate_backend", None),
            setattr(t, "_plan_repo", None),
            t.close(),
        ),
    )
    if collared_twap is not None:
        for attr in ("_schedules_by_primary", "_primary_by_child", "_primary_by_timer", "_primaries_by_symbol"):
            getattr(collared_twap, attr).clear()
    _safe_cleanup_call(node, lambda n: n.dispose())


def record_live_catalog_item(
    sym: str,
    entry_tuple: tuple[Any, BorrowEligibilityUpdate | None, dict[str, Any] | None],
    upserts: list[dict[str, Any]],
    resolved: dict[str, Any],
    entry_cls: Any,
) -> None:
    """Appends non-empty metadata upsert and records a `RESOLVED_LIVE` entry."""
    eq, borrow_up, meta = entry_tuple
    if meta is not None:
        upserts.append(meta)
    resolved[sym] = entry_cls(symbol=sym, instrument=eq, status="RESOLVED_LIVE", borrow_update=borrow_up)
