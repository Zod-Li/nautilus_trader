"""PostgreSQL transactional telemetry store for accounts, positions, orders, fills, and alerts."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any

from nautilus_trader.quant.contracts.execution_seams import PersistenceMode
from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorker
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoDict
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoSet
from nautilus_trader.quant.governance.order_meta_cache import OrderMetadataSnapshot
from nautilus_trader.quant.governance.order_meta_cache import to_decimal
from nautilus_trader.quant.governance.protective_oco_store import pg_table_exists


logger = logging.getLogger(__name__)
_DEFAULT_INITIAL_CAPITAL = 100000.0

_SELECT_ACCOUNT_SQL = (
    "SELECT account_id, currency, initial_capital, cash_balance, realized_pnl, "
    "unrealized_pnl, total_market_value, total_cost_basis, equity, buying_power "
    "FROM trading_accounts WHERE broker = %s AND environment = %s LIMIT 1"
)
_SELECT_POS_AGG_SQL = (
    "SELECT "
    "COALESCE(SUM(CASE WHEN ABS(qty) > 1e-9 THEN COALESCE(market_value, qty * COALESCE(current_price, avg_entry_price, 0.0)) ELSE 0.0 END), 0.0) AS pos_mv, "
    "COALESCE(SUM(CASE WHEN ABS(qty) > 1e-9 THEN COALESCE(cost_basis, ABS(qty) * COALESCE(avg_entry_price, 0.0)) ELSE 0.0 END), 0.0) AS pos_cb, "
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


def _query_position_aggregates(cur: Any, cfg: TelemetryStoreConfig) -> tuple[float, float, float, float]:
    if not pg_table_exists(cur, "trading_positions"):
        return 0.0, 0.0, 0.0, 0.0
    cur.execute(_SELECT_POS_AGG_SQL, (cfg.broker, cfg.environment))
    row = cur.fetchone() or {}
    return (
        float(row.get("pos_mv") or 0.0), float(row.get("pos_cb") or 0.0),
        float(row.get("pos_upnl") or 0.0), float(row.get("pos_rpnl") or 0.0),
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
    cur: Any, cfg: TelemetryStoreConfig, existing: Mapping[str, Any], totals: tuple[float, float, float, float]
) -> tuple[float, float, float]:
    init_cap, mv, cb, rpnl = totals
    net_out, net_mv = _query_fill_flow(cur, cfg)
    if net_out != 0.0:
        return init_cap - net_out, (net_mv if mv == 0.0 else mv), (net_mv if cb == 0.0 else cb)
    cash = float(existing["cash_balance"]) if existing.get("cash_balance") is not None else (init_cap - cb + rpnl)
    return cash, mv, cb


def _resolve_cash_and_totals(
    cur: Any, cfg: TelemetryStoreConfig, snap: AccountSnapshot | None, existing: Mapping[str, Any], pos_agg: tuple[float, float, float, float]
) -> tuple[float, float, float, float, float]:
    pos_mv, pos_cb, _, pos_rpnl = pos_agg
    init_cap = _pick_snap_decimal(snap, "initial_capital", float(existing.get("initial_capital") or _DEFAULT_INITIAL_CAPITAL))
    mv, cb = _pick_snap_decimal(snap, "total_market_value", pos_mv), _pick_snap_decimal(snap, "total_cost_basis", pos_cb)
    rpnl_default = pos_rpnl if pos_rpnl != 0.0 else float(existing.get("realized_pnl") or 0.0)
    rpnl = _pick_snap_decimal(snap, "realized_pnl", rpnl_default)
    if snap and snap.cash_balance is not None:
        return init_cap, float(snap.cash_balance), mv, cb, rpnl
    if pos_cb > 0.0 or pos_mv > 0.0 or pos_rpnl != 0.0:
        return init_cap, init_cap - cb + rpnl, mv, cb, rpnl
    cash, mv, cb = _resolve_cash_fallback(cur, cfg, existing, (init_cap, mv, cb, rpnl))
    return init_cap, cash, mv, cb, rpnl


def _pick_snap_text(snap: AccountSnapshot | None, attr: str, fallback: str) -> str:
    val = getattr(snap, attr, None) if snap is not None else None
    return str(val) if val else fallback


def _upsert_trading_account_in_tx(cur: Any, cfg: TelemetryStoreConfig, snap: AccountSnapshot | None = None) -> None:
    if not pg_table_exists(cur, "trading_accounts"):
        return
    cur.execute(_SELECT_ACCOUNT_SQL, (cfg.broker, cfg.environment))
    existing = cur.fetchone() or {}
    pos_agg = _query_position_aggregates(cur, cfg)
    init_cap, cash, mv, cb, rpnl = _resolve_cash_and_totals(cur, cfg, snap, existing, pos_agg)
    account_id = _pick_snap_text(snap, "account_id", str(existing.get("account_id") or f"{cfg.broker.upper()}-{cfg.environment}"))
    currency = _pick_snap_text(snap, "currency", str(existing.get("currency") or "USD")).strip().upper()
    upnl = _pick_snap_decimal(snap, "unrealized_pnl", pos_agg[2])
    equity = _pick_snap_decimal(snap, "equity", cash + mv)
    bp = _pick_snap_decimal(snap, "buying_power", max(0.0, cash))
    cur.execute(_UPSERT_ACCOUNT_SQL, (cfg.broker, cfg.environment, account_id, currency, init_cap, cash, rpnl, upnl, mv, cb, equity, bp))


class TelemetryPgStore:
    """Unified PostgreSQL persistence coordinator for orders, fills, positions, accounts, and alerts."""

    def __init__(self, config: TelemetryStoreConfig, worker: AsyncPgWorker | None) -> None:
        self._config = config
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

    def submit_position_upsert(self, request: PositionUpsertRequest) -> None:
        """Persist position state, matching plan event, and recalculated account totals."""
        cost_basis = float(request.qty * request.avg_entry_price)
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
            cur.execute(_UPSERT_POSITION_SQL, (
                self._config.broker, self._config.environment, request.symbol, request.strategy_id, request.side,
                float(request.qty), float(request.avg_entry_price), cost_basis, float(request.avg_entry_price), cost_basis,
                float(request.realized_pnl), request.last_bar_ts,
            ))
            self._insert_plan_event_in_tx(cur, plan_req, pre)
            _upsert_trading_account_in_tx(cur, self._config)

        self._submit(_task)


__all__ = [
    "AccountSnapshot", "AlertOutboxRequest", "OrderEventUpsertRequest",
    "PlanEventInsertRequest", "PositionUpsertRequest", "TelemetryPgStore", "TelemetryStoreConfig",
]
