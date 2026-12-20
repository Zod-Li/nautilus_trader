"""PostgreSQL transactional telemetry store for accounts, positions, orders, fills, and alerts."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import replace
from datetime import date
from decimal import Decimal
from typing import Any
from uuid import UUID

import psycopg2
from quant_kernel.contracts import is_go_broker_truth_writer as _l0_is_go_broker_truth_writer
from quant_kernel.contracts import parse_environment
from quant_kernel.contracts import require_runtime_environment

from nautilus_trader.quant.contracts.execution_seams import PersistenceMode
from nautilus_trader.quant.contracts.repository import PlanContractRepository
from nautilus_trader.quant.contracts.time_semantics import BAR_FINALIZATION_GRACE_SECS
from nautilus_trader.quant.contracts.time_semantics import compute_wall_clock_expiry_finalize_ns
from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorker
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoDict
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoSet
from nautilus_trader.quant.governance.order_meta_cache import OrderMetadataSnapshot
from nautilus_trader.quant.governance.order_meta_cache import normalize_symbol
from nautilus_trader.quant.governance.order_meta_cache import positive_ns
from nautilus_trader.quant.governance.order_meta_cache import to_decimal
from nautilus_trader.quant.governance.protective_oco_store import pg_table_exists
from nautilus_trader.quant.governance.tca_repository import OrderExecutionTcaRepository
from nautilus_trader.quant.governance.tca_repository import OrderTcaUpsertRequest


logger = logging.getLogger(__name__)
_DEFAULT_INITIAL_CAPITAL = 100000.0

_BROKER_AUTHORITATIVE_ENVS: frozenset[str] = frozenset({"PAPER", "LIVE"})

_SELECT_ACCOUNT_SQL = (
    "SELECT account_id, currency, initial_capital, cash_balance, realized_pnl, "
    "unrealized_pnl, total_market_value, total_cost_basis, equity, buying_power "
    "FROM trading_accounts WHERE LOWER(broker) = LOWER(%s) AND UPPER(environment) = UPPER(%s) "
    "ORDER BY updated_at DESC LIMIT 1"
)
_SELECT_POS_AGG_SQL = (
    "SELECT "
    "COALESCE(SUM(CASE WHEN ABS(qty) > 1e-9 THEN ("
    "CASE WHEN LOWER(side) = 'short' THEN -ABS(COALESCE(market_value, qty * COALESCE(current_price, avg_entry_price, 0.0))) "
    "ELSE ABS(COALESCE(market_value, qty * COALESCE(current_price, avg_entry_price, 0.0))) END"
    ") ELSE 0.0 END), 0.0) AS pos_mv, "
    "COALESCE(SUM(CASE WHEN ABS(qty) > 1e-9 THEN COALESCE(cost_basis, ABS(qty) * COALESCE(avg_entry_price, 0.0)) ELSE 0.0 END), 0.0) AS pos_cb, "
    "COALESCE(SUM(CASE WHEN ABS(qty) > 1e-9 THEN ("
    "CASE WHEN LOWER(side) = 'short' THEN -ABS(COALESCE(cost_basis, ABS(qty) * COALESCE(avg_entry_price, 0.0))) "
    "ELSE ABS(COALESCE(cost_basis, ABS(qty) * COALESCE(avg_entry_price, 0.0))) END"
    ") ELSE 0.0 END), 0.0) AS pos_net_cb, "
    "COALESCE(SUM(CASE WHEN ABS(qty) > 1e-9 THEN COALESCE(unrealized_pl, 0.0) ELSE 0.0 END), 0.0) AS pos_upnl, "
    "COALESCE(SUM(COALESCE(realized_pl, 0.0)), 0.0) AS pos_rpnl "
    "FROM trading_positions WHERE LOWER(broker) = LOWER(%s) AND UPPER(environment) = UPPER(%s)"
)
_SELECT_FILL_FLOW_SQL = (
    "SELECT "
    "COALESCE(SUM(CASE WHEN UPPER(side) = 'BUY' THEN last_qty * last_px + COALESCE(commission, 0.0) "
    "WHEN UPPER(side) = 'SELL' THEN -(last_qty * last_px - COALESCE(commission, 0.0)) ELSE 0.0 END), 0.0) AS net_fill_outflow, "
    "COALESCE(SUM(CASE WHEN UPPER(side) = 'BUY' THEN last_qty * last_px "
    "WHEN UPPER(side) = 'SELL' THEN -(last_qty * last_px) ELSE 0.0 END), 0.0) AS net_fill_mv "
    "FROM order_fills WHERE LOWER(broker) = LOWER(%s) AND UPPER(environment) = UPPER(%s)"
)
_UPSERT_ACCOUNT_SQL = (
    "INSERT INTO trading_accounts (broker, environment, account_id, currency, initial_capital, "
    "cash_balance, realized_pnl, unrealized_pnl, total_market_value, total_cost_basis, equity, buying_power, updated_at) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW()) ON CONFLICT (broker, environment) DO UPDATE SET "
    "account_id = EXCLUDED.account_id, currency = EXCLUDED.currency, initial_capital = EXCLUDED.initial_capital, "
    "cash_balance = EXCLUDED.cash_balance, realized_pnl = EXCLUDED.realized_pnl, unrealized_pnl = EXCLUDED.unrealized_pnl, "
    "total_market_value = EXCLUDED.total_market_value, total_cost_basis = EXCLUDED.total_cost_basis, "
    "equity = EXCLUDED.equity, buying_power = EXCLUDED.buying_power, updated_at = NOW()"
)
_UPSERT_POSITION_SQL = (
    "INSERT INTO trading_positions (broker, environment, symbol, strategy_id, side, qty, avg_entry_price, "
    "cost_basis, current_price, market_value, realized_pl, last_bar_ts, updated_at) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW()) ON CONFLICT (broker, symbol) DO UPDATE SET "
    "environment = EXCLUDED.environment, strategy_id = EXCLUDED.strategy_id, side = EXCLUDED.side, qty = EXCLUDED.qty, "
    "avg_entry_price = EXCLUDED.avg_entry_price, cost_basis = EXCLUDED.cost_basis, current_price = EXCLUDED.current_price, "
    "market_value = EXCLUDED.market_value, realized_pl = EXCLUDED.realized_pl, last_bar_ts = EXCLUDED.last_bar_ts, updated_at = NOW()"
)
_SELECT_PLAN_BY_DATE_SQL = (
    "SELECT p.plan_id, i.item_id FROM trading_plans p LEFT JOIN trading_plan_items i "
    "ON i.plan_id = p.plan_id AND i.symbol = %s WHERE p.trading_date = %s AND p.market = %s "
    "ORDER BY (p.status = 'LOCKED') DESC, p.locked_at DESC NULLS LAST, p.created_at DESC LIMIT 1"
)
_SELECT_PLAN_LATEST_SQL = (
    "SELECT p.plan_id, i.item_id FROM trading_plans p LEFT JOIN trading_plan_items i "
    "ON i.plan_id = p.plan_id AND i.symbol = %s WHERE p.market = %s "
    "ORDER BY (i.item_id IS NOT NULL) DESC, (p.status = 'LOCKED') DESC, p.trading_date DESC, p.locked_at DESC NULLS LAST LIMIT 1"
)
_INSERT_PLAN_EVENT_SQL = "INSERT INTO trading_plan_events (plan_id, item_id, event_type, actor, reason, payload) VALUES (%s, %s, %s, %s, %s, %s::jsonb)"
_INSERT_ALERT_SQL = (
    "INSERT INTO alert_outbox (event_type, severity, source, title, body, payload, dedup_key, status) "
    "VALUES (%s, %s, 'nautilus:telemetry_actor', %s, %s, %s::jsonb, %s, 'PENDING') "
    "ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL AND status IN ('PENDING', 'FAILED') DO NOTHING"
)
_UPSERT_ORDER_SQL = (
    "INSERT INTO orders (order_id, client_order_id, strategy_id, broker, environment, symbol, action, qty, order_type, "
    "limit_price, status, filled_qty, filled_avg_price, signal_ts_ns, gate_admitted_ts_ns, broker_ack_ts_ns, raw_response, updated_at) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, NOW()) ON CONFLICT (order_id) DO UPDATE SET "
    "client_order_id = CASE WHEN EXCLUDED.client_order_id <> '' THEN EXCLUDED.client_order_id ELSE orders.client_order_id END, "
    "strategy_id = CASE WHEN EXCLUDED.strategy_id <> '' THEN EXCLUDED.strategy_id ELSE orders.strategy_id END, "
    "qty = CASE WHEN EXCLUDED.qty > 0 THEN EXCLUDED.qty ELSE orders.qty END, "
    "order_type = CASE WHEN EXCLUDED.order_type <> 'MARKET' THEN EXCLUDED.order_type ELSE orders.order_type END, "
    "limit_price = COALESCE(EXCLUDED.limit_price, orders.limit_price), "
    "status = CASE WHEN orders.status = 'FILLED' AND EXCLUDED.status IN ('SUBMITTED', 'ACCEPTED') THEN orders.status ELSE EXCLUDED.status END, "
    "filled_qty = GREATEST(orders.filled_qty, EXCLUDED.filled_qty), filled_avg_price = COALESCE(EXCLUDED.filled_avg_price, orders.filled_avg_price), "
    "signal_ts_ns = COALESCE(orders.signal_ts_ns, EXCLUDED.signal_ts_ns), gate_admitted_ts_ns = COALESCE(orders.gate_admitted_ts_ns, EXCLUDED.gate_admitted_ts_ns), "
    "broker_ack_ts_ns = COALESCE(orders.broker_ack_ts_ns, EXCLUDED.broker_ack_ts_ns), raw_response = EXCLUDED.raw_response, updated_at = NOW()"
)
_INSERT_FILL_SQL = (
    "INSERT INTO order_fills (trade_id, event_id, order_id, client_order_id, venue_order_id, strategy_id, broker, environment, "
    "symbol, side, last_qty, last_px, commission, liquidity_side, ts_event_ns, payload) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb) "
    "ON CONFLICT (client_order_id, trade_id) DO UPDATE SET venue_order_id = EXCLUDED.venue_order_id, "
    "last_qty = EXCLUDED.last_qty, last_px = EXCLUDED.last_px, commission = EXCLUDED.commission, ts_event_ns = EXCLUDED.ts_event_ns"
)


@dataclass(frozen=True, slots=True)
class TelemetryStoreConfig:
    """Configuration for `TelemetryPgStore`."""

    broker: str
    environment: str
    market: str
    dsn: str
    persistence: PersistenceMode


@dataclass(frozen=True, slots=True)
class AccountSnapshot:
    """Strongly typed account state snapshot replacing bare dict extractions."""

    event_id: str
    account_id: str
    currency: str
    initial_capital: Decimal | None
    cash_balance: Decimal | None
    equity: Decimal | None
    buying_power: Decimal | None
    total_market_value: Decimal | None
    total_cost_basis: Decimal | None
    unrealized_pnl: Decimal | None
    realized_pnl: Decimal | None


@dataclass(frozen=True, slots=True)
class AlertOutboxRequest:
    """Strongly typed deduplicated `alert_outbox` record request."""

    event_type: str
    severity: str
    title: str
    body: str
    dedup_key: str


@dataclass(frozen=True, slots=True)
class PositionUpsertRequest:
    """Strongly typed request for asynchronous `trading_positions` persistence."""

    symbol: str
    qty: Decimal
    avg_entry_price: Decimal
    side: str
    event_id: str
    event_type: str
    session_trading_date: date | None
    reason: str
    plan_id: str | None = None
    item_id: str | None = None
    strategy_id: str = ""
    position_id: str = ""
    realized_pnl: Decimal = Decimal(0)
    last_bar_ts: int = 0

    @classmethod
    def from_lifecycle_event(cls, event: Any, plan_event_type: str, session_trading_date: date | None) -> PositionUpsertRequest:
        sym = normalize_symbol(_pick_snap_text(event, "instrument_id", "") or _pick_snap_text(event, "symbol", ""))
        pos_id, avg_px = _pick_snap_text(event, "position_id", ""), to_decimal(getattr(event, "avg_px_open", None), "0")
        side_raw = (_pick_snap_text(event, "entry", "") or _pick_snap_text(event, "side", "LONG")).upper()
        qty = Decimal(0) if plan_event_type == "POSITION_CLOSED" else abs(to_decimal(getattr(event, "quantity", None), "0"))
        return cls(
            symbol=sym, qty=qty, avg_entry_price=avg_px, side="short" if ("SHORT" in side_raw or "SELL" in side_raw) else "long",
            event_id=_pick_snap_text(event, "event_id", f"{plan_event_type}:{pos_id}:{sym}"), event_type=plan_event_type,
            session_trading_date=session_trading_date, reason=f"{plan_event_type} for {sym} qty={qty} avg_px={avg_px}",
            strategy_id=_pick_snap_text(event, "strategy_id", ""), position_id=pos_id,
            realized_pnl=to_decimal(getattr(event, "realized_pnl", None), "0"), last_bar_ts=int(getattr(event, "ts_event", 0) or 0),
        )

    @classmethod
    def from_cache_snapshot(cls, pos: Any, session_trading_date: date | None) -> PositionUpsertRequest:
        sym = normalize_symbol(_pick_snap_text(pos, "instrument_id", "") or _pick_snap_text(pos, "symbol", ""))
        is_closed = bool(getattr(pos, "is_closed", False))
        ev_type = "POSITION_CLOSED" if is_closed else ("POSITION_OPENED" if int(getattr(pos, "event_count", 1) or 1) <= 1 else "POSITION_CHANGED")
        qty = Decimal(0) if is_closed else abs(to_decimal(getattr(pos, "quantity", None), "0"))
        pos_id, avg_px, ts_last = _pick_snap_text(pos, "id", ""), to_decimal(getattr(pos, "avg_px_open", None), "0"), int(getattr(pos, "ts_last", 0) or 0)
        return cls(
            symbol=sym, qty=qty, avg_entry_price=avg_px, side="short" if "SHORT" in _pick_snap_text(pos, "side", "LONG").upper() else "long",
            event_id=f"pos_snap:{pos_id}:{qty}:{is_closed}:{ts_last}", event_type=ev_type, session_trading_date=session_trading_date,
            reason=f"{ev_type} for {sym} qty={qty} avg_px={avg_px}", strategy_id=_pick_snap_text(pos, "strategy_id", ""),
            position_id=pos_id, realized_pnl=to_decimal(getattr(pos, "realized_pnl", None), "0"), last_bar_ts=ts_last,
        )

    def to_synthetic_open_snapshot(self, pos: Any) -> PositionUpsertRequest:
        open_qty = abs(to_decimal(getattr(pos, "peak_qty", None), "0"))
        ts_opened = int(getattr(pos, "ts_opened", 0) or self.last_bar_ts or 0)
        return replace(
            self, qty=open_qty, event_id=f"pos_open_snap:{self.position_id}:{ts_opened}", event_type="POSITION_OPENED",
            reason=f"POSITION_OPENED for {self.symbol} qty={open_qty} avg_px={self.avg_entry_price}", realized_pnl=Decimal(0), last_bar_ts=ts_opened,
        )


@dataclass(frozen=True, slots=True)
class OrderEventUpsertRequest:
    """Strongly typed request for `orders` / `order_fills` / `trading_plan_events` writes."""

    meta: OrderMetadataSnapshot
    status: str
    event_id: str
    event_type: str
    reason: str
    filled_qty: Decimal | None
    filled_avg_price: Decimal | None
    last_event_name: str
    venue_order_id: str
    session_trading_date: date | None
    plan_item_lookup: tuple[str | None, str | None] | None = None
    alert: AlertOutboxRequest | None = None
    trade_id: str = ""
    commission: Decimal = Decimal(0)
    liquidity_side: str = "TAKER"
    ts_event_ns: int = 0


@dataclass(frozen=True, slots=True)
class PlanEventInsertRequest:
    """Strongly typed `trading_plan_events` row insertion payload."""

    symbol: str
    event_type: str
    actor: str
    reason: str
    event_id: str
    session_trading_date: date | None
    payload_summary: str


def _event_field(event: Any, raw_map: Mapping[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in raw_map and raw_map[key] is not None:
            return raw_map[key]
        if (attr := getattr(event, key, None)) is not None:
            return attr
    return None


def _opt_dec_field(event: Any, raw_map: Mapping[str, Any], *keys: str, default: str = "0") -> Decimal | None:
    raw = _event_field(event, raw_map, *keys)
    return to_decimal(raw, default) if raw is not None else None


def _bal_dec(bal: Any, key: str) -> Decimal | None:
    raw = bal.get(key) if isinstance(bal, Mapping) else getattr(bal, key, None)
    val = raw() if callable(raw) else raw
    return to_decimal(val, "0") if val is not None else None


def _extract_first_balance(balances: Any, currency: str) -> tuple[Decimal | None, Decimal | None, str]:
    if callable(balances):
        balances = balances()
    if isinstance(balances, Mapping):
        balances = list(balances.values())
    if not isinstance(balances, (list, tuple)) or not balances:
        return None, None, currency
    b0 = balances[0]
    raw_cur = b0.get("currency") if isinstance(b0, Mapping) else getattr(b0, "currency", None)
    cur = str(raw_cur).strip().upper() if raw_cur else currency
    return _bal_dec(b0, "total"), _bal_dec(b0, "free"), cur


@dataclass(frozen=True, slots=True)
class _PositionAggregates:
    pos_mv: float = 0.0
    pos_cb: float = 0.0
    pos_upnl: float = 0.0
    pos_rpnl: float = 0.0
    pos_net_cb: float = 0.0


def _query_position_aggregates(cur: Any, cfg: TelemetryStoreConfig) -> _PositionAggregates:
    if not pg_table_exists(cur, "trading_positions"):
        return _PositionAggregates()
    cur.execute(_SELECT_POS_AGG_SQL, (cfg.broker, cfg.environment))
    row = cur.fetchone() or {}
    pos_cb = float(row.get("pos_cb") or 0.0)
    raw_net_cb = row.get("pos_net_cb")
    return _PositionAggregates(
        pos_mv=float(row.get("pos_mv") or 0.0),
        pos_cb=pos_cb,
        pos_upnl=float(row.get("pos_upnl") or 0.0),
        pos_rpnl=float(row.get("pos_rpnl") or 0.0),
        pos_net_cb=float(raw_net_cb) if raw_net_cb is not None else pos_cb,
    )


def _query_fill_flow(cur: Any, cfg: TelemetryStoreConfig) -> tuple[float, float]:
    if not pg_table_exists(cur, "order_fills"):
        return 0.0, 0.0
    cur.execute(_SELECT_FILL_FLOW_SQL, (cfg.broker, cfg.environment))
    row = cur.fetchone() or {}
    return float(row.get("net_fill_outflow") or 0.0), max(0.0, float(row.get("net_fill_mv") or 0.0))


def _pick_snap_decimal(snap: AccountSnapshot | None, attr: str, fallback: float) -> float:
    val = getattr(snap, attr, None) if snap is not None else None
    return float(val) if val is not None else fallback


def _resolve_cash_fallback(
    cur: Any, cfg: TelemetryStoreConfig, totals: tuple[float, float, float, float, float]
) -> tuple[float, float, float]:
    init_cap, mv, cb, rpnl, net_cb = totals
    net_out, net_mv = _query_fill_flow(cur, cfg)
    if net_out != 0.0:
        return init_cap - net_out, (net_mv if mv == 0.0 else mv), (net_mv if cb == 0.0 else cb)
    return init_cap - net_cb + rpnl, mv, cb


def _resolve_cash_without_snapshot(
    cur: Any, cfg: TelemetryStoreConfig, existing: Mapping[str, Any], totals: tuple[float, float, float, float, float]
) -> tuple[float, float, float]:
    init_cap, mv, cb, rpnl, net_cb = totals
    env_u = parse_environment(cfg.environment).value
    if env_u in _BROKER_AUTHORITATIVE_ENVS and existing.get("cash_balance") is not None:
        return float(existing["cash_balance"]), mv, cb
    if cb > 0.0 or mv != 0.0 or rpnl != 0.0:
        return init_cap - net_cb + rpnl, mv, cb
    return _resolve_cash_fallback(cur, cfg, totals)


def _resolve_cash_and_totals(
    cur: Any, cfg: TelemetryStoreConfig, snap: AccountSnapshot | None, existing: Mapping[str, Any], pos_agg: _PositionAggregates
) -> tuple[float, float, float, float, float]:
    init_cap = _pick_snap_decimal(snap, "initial_capital", float(existing.get("initial_capital") or _DEFAULT_INITIAL_CAPITAL))
    mv, cb = _pick_snap_decimal(snap, "total_market_value", pos_agg.pos_mv), _pick_snap_decimal(snap, "total_cost_basis", pos_agg.pos_cb)
    rpnl_default = pos_agg.pos_rpnl if pos_agg.pos_rpnl != 0.0 else float(existing.get("realized_pnl") or 0.0)
    rpnl = _pick_snap_decimal(snap, "realized_pnl", rpnl_default)
    if snap and snap.cash_balance is not None:
        return init_cap, float(snap.cash_balance), mv, cb, rpnl
    cash, mv, cb = _resolve_cash_without_snapshot(cur, cfg, existing, (init_cap, mv, cb, rpnl, pos_agg.pos_net_cb))
    return init_cap, cash, mv, cb, rpnl


def _pick_snap_text(snap: Any, attr: str, fallback: str) -> str:
    val = getattr(snap, attr, None) if snap is not None else None
    return str(val) if val else fallback


def _is_go_broker_truth_writer(cur: Any, cfg: TelemetryStoreConfig) -> bool:
    """Return True when Go `BrokerTruthProjector` owns `trading_accounts` / `trading_positions`."""
    env_u = parse_environment(cfg.environment).value
    if env_u not in _BROKER_AUTHORITATIVE_ENVS or not pg_table_exists(cur, "system_flags"):
        return False
    return _l0_is_go_broker_truth_writer(cur)


def _upsert_trading_account_in_tx(cur: Any, cfg: TelemetryStoreConfig, snap: AccountSnapshot | None = None) -> None:
    if not pg_table_exists(cur, "trading_accounts"):
        return
    if _is_go_broker_truth_writer(cur, cfg):
        cur.execute("SELECT pg_notify('broker_truth_refresh', 'nautilus_telemetry')")
        return
    broker_norm = str(cfg.broker or "alpaca").strip().lower()
    env_norm = parse_environment(cfg.environment).value
    cur.execute(_SELECT_ACCOUNT_SQL, (broker_norm, env_norm))
    existing = cur.fetchone() or {}
    pos_agg = _query_position_aggregates(cur, cfg)
    init_cap, cash, mv, cb, rpnl = _resolve_cash_and_totals(cur, cfg, snap, existing, pos_agg)
    account_id = _pick_snap_text(snap, "account_id", str(existing.get("account_id") or f"{broker_norm.upper()}-{env_norm}"))
    currency = _pick_snap_text(snap, "currency", str(existing.get("currency") or "USD")).strip().upper()
    upnl = _pick_snap_decimal(snap, "unrealized_pnl", pos_agg.pos_upnl)
    equity = _pick_snap_decimal(snap, "equity", cash + mv)
    bp = _pick_snap_decimal(snap, "buying_power", max(0.0, cash))
    cur.execute(_UPSERT_ACCOUNT_SQL, (broker_norm, env_norm, account_id, currency, init_cap, cash, rpnl, upnl, mv, cb, equity, bp))


def _insert_alert_if_absent(cur: Any, alert: AlertOutboxRequest, payload_json: str) -> None:
    cur.execute(_INSERT_ALERT_SQL, (alert.event_type, alert.severity, alert.title, alert.body, payload_json, alert.dedup_key))


def _serialize_order_raw(session_trading_date: date | None, raw_response: Mapping[str, Any]) -> str:
    resp = dict(raw_response)
    if session_trading_date is not None and "trading_date" not in resp:
        resp["trading_date"] = session_trading_date.isoformat()
    return json.dumps(resp)


def _upsert_order_row_in_tx(
    cur: Any, cfg: TelemetryStoreConfig, req: OrderEventUpsertRequest, raw_response: Mapping[str, Any]
) -> None:
    meta = req.meta
    order_id = meta.client_order_id or req.venue_order_id or meta.venue_order_id
    if not order_id:
        return
    cur.execute(
        _UPSERT_ORDER_SQL,
        (
            order_id, meta.client_order_id, meta.strategy_id, cfg.broker, cfg.environment,
            meta.symbol, meta.side or "BUY", float(meta.quantity), meta.order_type or "MARKET",
            float(meta.limit_price) if meta.limit_price is not None else None, req.status,
            float(req.filled_qty) if req.filled_qty is not None else 0.0,
            float(req.filled_avg_price) if req.filled_avg_price is not None else None,
            positive_ns(meta.signal_ts_ns), positive_ns(meta.gate_admitted_ts_ns),
            positive_ns(meta.broker_ack_ts_ns), _serialize_order_raw(req.session_trading_date, raw_response),
        ),
    )


class TelemetryPgStore:
    """Unified PostgreSQL persistence coordinator for orders, fills, positions, accounts, and alerts."""

    def __init__(self, config: TelemetryStoreConfig, worker: AsyncPgWorker | None) -> None:
        self._config = replace(
            config,
            broker=str(config.broker or "alpaca").strip().lower(),
            environment=require_runtime_environment(config.environment or None).value,
        )
        self._worker = worker
        self._plan_item_cache: _BoundedFifoDict = _BoundedFifoDict(2048)
        self._persisted_plan_event_ids: _BoundedFifoSet = _BoundedFifoSet(16384)

    def set_worker(self, worker: AsyncPgWorker | None) -> None:
        """Update or detach the backing `AsyncPgWorker` handle."""
        self._worker = worker

    def clear_plan_item_cache(self) -> None:
        """Clear plan/item lookup cache safely on the async worker thread when active."""
        if self._config.persistence is PersistenceMode.PERSIST and self._worker is not None:
            self._worker.submit(lambda _cur: self._plan_item_cache.clear())
        else:
            self._plan_item_cache.clear()

    def _submit(self, task: Callable[[Any], None]) -> None:
        if self._config.persistence is PersistenceMode.PERSIST and self._worker is not None:
            self._worker.submit(task)

    def _resolve_plan_pair(
        self, cur: Any, symbol: str, trading_date: date | None, pre_resolved: tuple[str | None, str | None] | None = None
    ) -> tuple[Any, Any] | None:
        if pre_resolved is not None and pre_resolved[0]:
            return pre_resolved
        cache_key = (trading_date, self._config.market, symbol)
        if (cached := self._plan_item_cache.get(cache_key)) is not None:
            return cached
        sql, params = (_SELECT_PLAN_BY_DATE_SQL, (symbol, trading_date, self._config.market)) if trading_date is not None else (_SELECT_PLAN_LATEST_SQL, (symbol, self._config.market))
        cur.execute(sql, params)
        plan_row = cur.fetchone()
        if not plan_row or not plan_row.get("plan_id"):
            return None
        pair = (plan_row["plan_id"], plan_row.get("item_id"))
        self._plan_item_cache[cache_key] = pair
        return pair

    def _insert_plan_event_in_tx(
        self, cur: Any, req: PlanEventInsertRequest, pre_resolved: tuple[str | None, str | None] | None = None
    ) -> None:
        if not req.symbol:
            return
        pair = self._resolve_plan_pair(cur, req.symbol, req.session_trading_date, pre_resolved)
        if pair is None:
            return
        plan_id, item_id = pair
        dedup_key = f"{plan_id}:{req.event_type}:{req.event_id}" if req.event_id else ""
        if dedup_key and dedup_key in self._persisted_plan_event_ids:
            return
        cur.execute(_INSERT_PLAN_EVENT_SQL, (plan_id, item_id, req.event_type, req.actor, req.reason, req.payload_summary))
        if dedup_key:
            self._persisted_plan_event_ids.add(dedup_key)

    @staticmethod
    def extract_account_snapshot(event: Any) -> AccountSnapshot:
        """Extract a strongly typed `AccountSnapshot` from a Nautilus `AccountState` or mapping."""
        raw_map = dict(event) if isinstance(event, Mapping) else {}
        acct_raw = _event_field(event, raw_map, "account_id", "id")
        ev_raw = _event_field(event, raw_map, "event_id")
        currency = str(_event_field(event, raw_map, "currency", "base_currency") or "USD").strip().upper()
        bal_tot, bal_free, currency = _extract_first_balance(_event_field(event, raw_map, "balances"), currency)
        cash_raw = _event_field(event, raw_map, "cash_balance", "cash", "free_balance", "balance")
        bp_raw = _event_field(event, raw_map, "buying_power")
        return AccountSnapshot(
            event_id=str(ev_raw).strip() if ev_raw is not None else "",
            account_id=str(acct_raw).strip() if acct_raw is not None else "",
            currency=currency or "USD",
            initial_capital=_opt_dec_field(event, raw_map, "initial_capital", default="100000"),
            cash_balance=to_decimal(cash_raw, "0") if cash_raw is not None else (bal_tot if bal_tot is not None else bal_free),
            equity=_opt_dec_field(event, raw_map, "equity", "total_equity", "net_liquidation"),
            buying_power=to_decimal(bp_raw, "0") if bp_raw is not None else bal_free,
            total_market_value=_opt_dec_field(event, raw_map, "total_market_value", "market_value"),
            total_cost_basis=_opt_dec_field(event, raw_map, "total_cost_basis", "cost_basis"),
            unrealized_pnl=_opt_dec_field(event, raw_map, "unrealized_pnl", "unrealized_pl"),
            realized_pnl=_opt_dec_field(event, raw_map, "realized_pnl", "realized_pl"),
        )

    def submit_account_upsert(self, snapshot: AccountSnapshot) -> None:
        """Persist `AccountSnapshot` asynchronously into `trading_accounts`."""
        self._submit(lambda cur: _upsert_trading_account_in_tx(cur, self._config, snapshot))

    def submit_position_upsert(
        self, request: PositionUpsertRequest, row_request: PositionUpsertRequest | None = None
    ) -> None:
        """Persist aggregated symbol position row, matching plan event, and recalculated account totals."""
        row = row_request or request
        cost_basis = float(row.qty * row.avg_entry_price)
        payload = json.dumps({
            "event_id": request.event_id, "position_id": request.position_id, "symbol": request.symbol,
            "side": request.side, "qty": str(request.qty), "avg_px_open": str(request.avg_entry_price), "realized_pnl": str(request.realized_pnl),
        })
        plan_req = PlanEventInsertRequest(
            symbol=request.symbol, event_type=request.event_type, actor=f"nautilus:telemetry:{request.strategy_id or 'actor'}",
            reason=request.reason, event_id=request.event_id, session_trading_date=request.session_trading_date, payload_summary=payload,
        )
        pre = (request.plan_id, request.item_id) if request.plan_id else None

        def _task(cur: Any) -> None:
            if _is_go_broker_truth_writer(cur, self._config):
                cur.execute("SELECT pg_notify('broker_truth_refresh', 'nautilus_position')")
            else:
                cur.execute(_UPSERT_POSITION_SQL, (
                    self._config.broker, self._config.environment, row.symbol, row.strategy_id, row.side,
                    float(row.qty), float(row.avg_entry_price), cost_basis, float(row.avg_entry_price), cost_basis,
                    float(row.realized_pnl), row.last_bar_ts,
                ))
            self._insert_plan_event_in_tx(cur, plan_req, pre)
            _upsert_trading_account_in_tx(cur, self._config)

        self._submit(_task)

    def submit_order_and_plan_event(self, request: OrderEventUpsertRequest) -> None:
        """Persist order lifecycle row, plan event, and optional deduplicated alert."""
        meta, vid = request.meta, request.venue_order_id or request.meta.venue_order_id
        raw_resp = {"last_event": request.last_event_name, "event_id": request.event_id, "reason": request.reason, "venue_order_id": vid}
        plan_payload = json.dumps({
            "event_id": request.event_id, "client_order_id": meta.client_order_id, "venue_order_id": vid,
            "symbol": meta.symbol, "side": meta.side, "quantity": str(meta.quantity), "status": request.status, "reason": request.reason,
        })
        plan_req = PlanEventInsertRequest(
            symbol=meta.symbol, event_type=request.event_type, actor=f"nautilus:telemetry:{meta.strategy_id or 'actor'}",
            reason=request.reason, event_id=request.event_id, session_trading_date=request.session_trading_date, payload_summary=plan_payload,
        )
        alert_payload = json.dumps({
            "event_id": request.event_id, "client_order_id": meta.client_order_id,
            "symbol": meta.symbol, "status": request.status, "reason": request.reason,
        })

        def _task(cur: Any) -> None:
            _upsert_order_row_in_tx(cur, self._config, request, raw_resp)
            self._insert_plan_event_in_tx(cur, plan_req, request.plan_item_lookup)
            if request.alert is not None:
                _insert_alert_if_absent(cur, request.alert, alert_payload)

        self._submit(_task)

    def submit_fill_and_tca(
        self, fill_request: OrderEventUpsertRequest, tca_request: OrderTcaUpsertRequest, last_qty: Decimal, last_px: Decimal
    ) -> None:
        """Persist `order_fills`, `orders`, `order_execution_tca`, plan event, and account totals in one tx."""
        meta, vid = fill_request.meta, fill_request.venue_order_id or fill_request.meta.venue_order_id
        order_id = meta.client_order_id or vid
        cum_qty = fill_request.filled_qty if fill_request.filled_qty is not None else Decimal(0)
        raw_resp = {"last_event": fill_request.last_event_name, "event_id": fill_request.event_id, "trade_id": fill_request.trade_id, "venue_order_id": vid}
        fill_payload = json.dumps({
            "event_id": fill_request.event_id, "trade_id": fill_request.trade_id, "client_order_id": meta.client_order_id,
            "venue_order_id": vid, "symbol": meta.symbol, "side": meta.side, "last_qty": str(last_qty),
            "last_px": str(last_px), "commission": str(fill_request.commission),
        })
        plan_payload = json.dumps({
            "event_id": fill_request.event_id, "trade_id": fill_request.trade_id, "client_order_id": meta.client_order_id,
            "venue_order_id": vid, "symbol": meta.symbol, "last_qty": str(last_qty), "last_px": str(last_px),
            "cum_qty": str(cum_qty), "status": fill_request.status,
        })
        plan_req = PlanEventInsertRequest(
            symbol=meta.symbol, event_type=fill_request.event_type, actor=f"nautilus:telemetry:{meta.strategy_id or 'actor'}",
            reason=fill_request.reason, event_id=fill_request.event_id, session_trading_date=fill_request.session_trading_date, payload_summary=plan_payload,
        )

        def _task(cur: Any) -> None:
            cur.execute(_INSERT_FILL_SQL, (
                fill_request.trade_id, fill_request.event_id, order_id, meta.client_order_id, vid, meta.strategy_id,
                self._config.broker, self._config.environment, meta.symbol, meta.side, last_qty, last_px,
                fill_request.commission, fill_request.liquidity_side, fill_request.ts_event_ns, fill_payload,
            ))
            _upsert_order_row_in_tx(cur, self._config, fill_request, raw_resp)
            OrderExecutionTcaRepository.upsert_in_tx(cur, tca_request)
            self._insert_plan_event_in_tx(cur, plan_req, fill_request.plan_item_lookup)
            _upsert_trading_account_in_tx(cur, self._config)

        self._submit(_task)

    def submit_item_expired(
        self, item_id: UUID, plan_repo: PlanContractRepository | None, valid_until_ns: int | None = None
    ) -> None:
        """Persist `EXPIRED` plan item status transition asynchronously."""
        extra: dict[str, Any] | None = None
        if valid_until_ns is not None and valid_until_ns > 0:
            extra = {"valid_until_ns": int(valid_until_ns), "finalize_at_ns": compute_wall_clock_expiry_finalize_ns(int(valid_until_ns)), "grace_secs": BAR_FINALIZATION_GRACE_SECS}
        updater = plan_repo if plan_repo is not None else PlanContractRepository

        def _task(cur: Any) -> None:
            updater.update_item_status_in_tx(cur, item_id, "EXPIRED", actor="system:telemetry_actor", reason="VALID_UNTIL_EXPIRED", extra_payload=extra)

        self._submit(_task)

    def submit_expiry_cancel_alert(
        self, symbol: str, context: str, reason: str, session_date: date, error_detail: str = ""
    ) -> None:
        """Enqueue critical `EXPIRY_CANCEL_FAILED` alert into `alert_outbox` when persistent."""
        if self._config.persistence is not PersistenceMode.PERSIST or self._worker is None:
            return
        alert = AlertOutboxRequest(
            event_type="EXPIRY_CANCEL_FAILED", severity="CRITICAL",
            title=f"Expired entry cancellation failed for {symbol}", body=reason,
            dedup_key=f"expiry_cancel_failed:{symbol}:{context}:{session_date.isoformat()}",
        )
        payload = json.dumps({"symbol": symbol, "context": context, "error": error_detail, "entry_freeze": True})

        def _task(cur: Any) -> None:
            if pg_table_exists(cur, "alert_outbox"):
                _insert_alert_if_absent(cur, alert, payload)

        try:
            self._worker.submit(_task)
        except Exception as exc:
            logger.error("Failed enqueuing expiry cancel alert for %s (%s): %s", symbol, context, exc, exc_info=True)

    @staticmethod
    def record_subscribe_failure_alert(dsn: str, reason: str, error_text: str, session_date: date) -> None:
        """Persist `TELEMETRY_ACTOR_MSGBUS_SUBSCRIBE_FAILED` alert synchronously at startup."""
        dsn_str = str(dsn or "").strip()
        if not dsn_str.startswith(("postgresql://", "postgres://")):
            return
        try:
            dedup_key = f"telemetry_msgbus_subscribe_failed:{session_date.isoformat()}"
            payload = json.dumps({"reason": reason, "error": error_text})
            with psycopg2.connect(dsn_str, connect_timeout=2) as conn, conn.cursor() as cur:
                cur.execute(_INSERT_ALERT_SQL, ("TELEMETRY_ACTOR_MSGBUS_SUBSCRIBE_FAILED", "CRITICAL", "TelemetryActor Typed MessageBus Subscription Failed", reason, payload, dedup_key))
        except Exception as exc:
            logger.error("Failed persisting TELEMETRY_ACTOR_MSGBUS_SUBSCRIBE_FAILED alert: %s", exc)


__all__ = [
    "AccountSnapshot", "AlertOutboxRequest", "OrderEventUpsertRequest",
    "PlanEventInsertRequest", "PositionUpsertRequest", "TelemetryPgStore", "TelemetryStoreConfig",
]
