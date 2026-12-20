"""Multi-source startup reservation reconciler synchronizing PlanGate against cache, PG, and positions."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import RealDictCursor

from nautilus_trader.model import ClientOrderId
from nautilus_trader.quant.contracts.execution_seams import EXIT_INTENT_TAGS
from nautilus_trader.quant.contracts.execution_seams import PersistenceMode
from nautilus_trader.quant.contracts.execution_seams import PlanGateBackend
from nautilus_trader.quant.contracts.execution_seams import ReleaseReservationRequest
from nautilus_trader.quant.contracts.execution_seams import SymbolReservationReconcileRequest
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.governance._startup_safety_recovery import (
    StartupOrderSupersetMismatchError,
)
from nautilus_trader.quant.governance._startup_safety_recovery import (
    StartupSafetyRecoveryCoordinator,
)
from nautilus_trader.quant.governance._startup_safety_recovery import StartupSafetyRecoveryDeps
from nautilus_trader.quant.governance._startup_safety_recovery import StartupSafetyRecoveryReport
from nautilus_trader.quant.governance.order_meta_cache import OrderMetadataSnapshot
from nautilus_trader.quant.governance.order_meta_cache import has_reconciliation_tag
from nautilus_trader.quant.governance.order_meta_cache import is_protective_stop_order_type
from nautilus_trader.quant.governance.order_meta_cache import normalize_order_type_str
from nautilus_trader.quant.governance.order_meta_cache import normalize_side_str
from nautilus_trader.quant.governance.order_meta_cache import normalize_symbol
from nautilus_trader.quant.governance.order_meta_cache import to_decimal
from nautilus_trader.quant.governance.position_netting import net_open_qty_from_positions
from nautilus_trader.quant.governance.protective_oco_store import pg_table_exists


logger = logging.getLogger(__name__)

_NS_PER_SEC = 1_000_000_000
_NY_TZ = ZoneInfo("America/New_York")
_CARRY_OVER_KINDS: frozenset[str] = frozenset({"CARRY_OVER", "POSITION_MGMT"})
_CARRY_OVER_STATUSES: frozenset[str] = frozenset(
    {"CARRY_OVER_EXIT_ONLY", "THESIS_INVALIDATED_EXIT", "RENEWED_ACTIVE"}
)

_PG_FILLED_ORDERS_SQL = """
SELECT UPPER(symbol) AS sym,
       UPPER(action) AS act,
       COALESCE(SUM(COALESCE(filled_qty, 0)), 0) AS total_filled
FROM orders
WHERE LOWER(broker) = LOWER(%s)
  AND UPPER(environment) = UPPER(%s)
  AND UPPER(COALESCE(order_type, '')) NOT LIKE '%%STOP%%'
  AND COALESCE((created_at AT TIME ZONE 'America/New_York')::date, %s) = %s
GROUP BY UPPER(symbol), UPPER(action)
"""

_PG_OPEN_POSITIONS_SQL = """
SELECT UPPER(symbol) AS sym,
       ABS(COALESCE(qty, 0)) AS abs_qty,
       (updated_at AT TIME ZONE 'America/New_York')::date AS pos_date
FROM trading_positions
WHERE LOWER(broker) = LOWER(%s)
  AND UPPER(environment) = UPPER(%s)
  AND COALESCE(qty, 0) <> 0
"""

_PG_PLAN_ITEMS_SQL = """
SELECT UPPER(i.symbol) AS sym,
       UPPER(COALESCE(i.kind, '')) AS kind,
       COALESCE(i.filled_qty, 0) AS filled_qty,
       i.sizing_trace
FROM trading_plan_items i
JOIN trading_plans p ON p.plan_id = i.plan_id
WHERE p.trading_date = %s
  AND p.market = %s
"""


def is_entry_order_obj(order: Any) -> bool:
    """Return True when `order` is an entry order rather than reduce-only, stop, exit, or synthetic reconciliation."""
    if has_reconciliation_tag(order) or bool(getattr(order, "is_reduce_only", False)):
        return False
    otype = normalize_order_type_str(getattr(order, "order_type", "MARKET"))
    if is_protective_stop_order_type(otype):
        return False
    exec_params = getattr(order, "exec_algorithm_params", None) or {}
    if isinstance(exec_params, Mapping):
        intent = str(exec_params.get("intent") or exec_params.get("action") or "").strip().upper()
        if intent in EXIT_INTENT_TAGS:
            return False
    return True


@dataclass(frozen=True, slots=True)
class StartupReconcileConfig:
    """Configuration bundle for `StartupReservationReconciler`."""

    broker: str
    environment: str
    market: str
    dsn: str
    persistence: PersistenceMode
    connect_timeout_secs: int = 3


@dataclass(frozen=True, slots=True)
class StartupReconcileOutcome:
    """Result of startup reconciliation returned to the host actor."""

    reconciled_symbols: tuple[str, ...]
    unadmitted_entry_orders: Mapping[str, tuple[str, Decimal]]
    db_error_reason: str | None = None


@dataclass(frozen=True, slots=True)
class _PgReconcileState:
    filled_by_key: Mapping[tuple[str, str], Decimal]
    pos_by_sym: Mapping[str, tuple[Decimal, date | None]]
    carry_over_by_sym: Mapping[str, Decimal]
    session_date: date


@dataclass(frozen=True, slots=True)
class _SymbolFacts:
    sym: str
    expected_action: str
    cache_fills_today: Decimal
    pg_filled_today: Decimal
    abs_pos_broker: Decimal
    open_leaves: Decimal


def _empty_pg_state(session_date: date) -> _PgReconcileState:
    return _PgReconcileState(filled_by_key={}, pos_by_sym={}, carry_over_by_sym={}, session_date=session_date)


def _safe_cache_list(cache: Any | None, method_name: str) -> list[Any]:
    if cache is None:
        return []
    fn = getattr(cache, method_name, None)
    if not callable(fn):
        return []
    try:
        return list(fn() or ())
    except Exception:
        return []


def _parse_sizing_trace(raw_trace: Any) -> Mapping[str, Any]:
    trace = raw_trace or {}
    if isinstance(trace, str):
        try:
            trace = json.loads(trace)
        except (TypeError, ValueError):
            return {}
    return trace if isinstance(trace, Mapping) else {}


def _query_pg_filled_today(
    cur: Any, config: StartupReconcileConfig, session_date: date
) -> dict[tuple[str, str], Decimal]:
    if not pg_table_exists(cur, "orders"):
        return {}
    cur.execute(_PG_FILLED_ORDERS_SQL, (config.broker, config.environment, session_date, session_date))
    filled: dict[tuple[str, str], Decimal] = {}
    for row in cur.fetchall() or ():
        r_sym = str(row.get("sym") or "").strip().upper()
        r_act = str(row.get("act") or "").strip().upper()
        if r_sym and r_act:
            filled[(r_sym, r_act)] = max(Decimal(0), to_decimal(row.get("total_filled"), "0"))
    return filled


def _query_pg_open_positions(
    cur: Any, config: StartupReconcileConfig
) -> dict[str, tuple[Decimal, date | None]]:
    if not pg_table_exists(cur, "trading_positions"):
        return {}
    cur.execute(_PG_OPEN_POSITIONS_SQL, (config.broker, config.environment))
    positions: dict[str, tuple[Decimal, date | None]] = {}
    for row in cur.fetchall() or ():
        p_sym = str(row.get("sym") or "").strip().upper()
        if not p_sym:
            continue
        p_qty = max(Decimal(0), to_decimal(row.get("abs_qty"), "0"))
        p_date = row.get("pos_date")
        if isinstance(p_date, datetime):
            p_date = p_date.date()
        if p_qty > Decimal(0):
            positions[p_sym] = (p_qty, p_date)
    return positions


def _extract_row_carry_over(
    row: Mapping[str, Any], pg_pos_by_sym: Mapping[str, tuple[Decimal, date | None]], c_sym: str
) -> Decimal | None:
    trace = _parse_sizing_trace(row.get("sizing_trace"))
    r_co_qty = trace.get("carry_over_position_qty")
    if r_co_qty is not None and str(r_co_qty).strip() != "":
        return abs(to_decimal(r_co_qty, "0"))
    r_kind = str(row.get("kind") or trace.get("kind") or "").strip().upper()
    r_co_status = str(trace.get("carry_over_status") or "").strip().upper()
    if r_kind not in _CARRY_OVER_KINDS and r_co_status not in _CARRY_OVER_STATUSES:
        return None
    co_dec = abs(to_decimal(row.get("filled_qty"), "0"))
    if co_dec == Decimal(0) and c_sym in pg_pos_by_sym:
        return pg_pos_by_sym[c_sym][0]
    return co_dec


def _query_pg_carry_overs(
    cur: Any,
    config: StartupReconcileConfig,
    session_date: date,
    pg_pos_by_sym: Mapping[str, tuple[Decimal, date | None]],
) -> dict[str, Decimal]:
    if not (pg_table_exists(cur, "trading_plan_items") and pg_table_exists(cur, "trading_plans")):
        return {}
    cur.execute(_PG_PLAN_ITEMS_SQL, (session_date, config.market))
    carry_overs: dict[str, Decimal] = {}
    for row in cur.fetchall() or ():
        c_sym = str(row.get("sym") or "").strip().upper()
        if not c_sym:
            continue
        co_dec = _extract_row_carry_over(row, pg_pos_by_sym, c_sym)
        if co_dec is not None:
            carry_overs[c_sym] = max(carry_overs.get(c_sym, Decimal(0)), co_dec)
    return carry_overs


def _load_pg_reconcile_state(
    config: StartupReconcileConfig, session_date: date
) -> tuple[_PgReconcileState | None, str | None]:
    if config.persistence is not PersistenceMode.PERSIST or not config.dsn:
        return _empty_pg_state(session_date), None
    try:
        conn = psycopg2.connect(
            config.dsn, cursor_factory=RealDictCursor, connect_timeout=config.connect_timeout_secs
        )
        try:
            with conn.cursor() as cur:
                filled_by_key = _query_pg_filled_today(cur, config, session_date)
                pos_by_sym = _query_pg_open_positions(cur, config)
                carry_over_by_sym = _query_pg_carry_overs(cur, config, session_date, pos_by_sym)
            return _PgReconcileState(filled_by_key, pos_by_sym, carry_over_by_sym, session_date), None
        finally:
            conn.close()
    except Exception as exc:
        logger.error("Startup reservation reconciliation DB error: %s", exc, exc_info=True)
        return None, f"STARTUP_RECONCILE_DB_ERROR: {exc}"


def _status_tail(order: Any) -> str:
    raw = str(getattr(order, "status", "") or "").upper()
    return raw.rsplit(".", 1)[-1] if "." in raw else raw


def _matches_symbol_entry_side(order: Any, sym: str, expected_action: str) -> bool:
    if normalize_symbol(getattr(order, "instrument_id", "")) != sym:
        return False
    if not is_entry_order_obj(order):
        return False
    return normalize_side_str(getattr(order, "side", "")) == expected_action


def _sum_cache_fills_today(
    all_orders: list[Any], sym: str, expected_action: str, session_start_ns: int
) -> Decimal:
    total = Decimal(0)
    for order in all_orders:
        if not _matches_symbol_entry_side(order, sym, expected_action):
            continue
        if _status_tail(order) == "INITIALIZED":
            continue
        ts_init = int(getattr(order, "ts_init", 0) or 0)
        if 0 < ts_init < session_start_ns:
            continue
        total += max(Decimal(0), to_decimal(getattr(order, "filled_qty", None), "0"))
    return total


def _sum_broker_open_position(open_positions: list[Any], sym: str) -> Decimal:
    return net_open_qty_from_positions(open_positions, sym)


def _collect_open_entry_leaves(
    open_orders: list[Any], sym: str, expected_action: str, plan_gate: PlanGateBackend
) -> tuple[Decimal, dict[str, tuple[str, Decimal]]]:
    open_leaves = Decimal(0)
    unadmitted: dict[str, tuple[str, Decimal]] = {}
    for order in open_orders:
        if not _matches_symbol_entry_side(order, sym, expected_action) or _status_tail(order) == "INITIALIZED":
            continue
        ord_qty = max(Decimal(0), to_decimal(getattr(order, "quantity", None), "0"))
        ord_filled = max(Decimal(0), to_decimal(getattr(order, "filled_qty", None), "0"))
        leaves = max(Decimal(0), ord_qty - ord_filled)
        if leaves <= Decimal(0):
            continue
        open_leaves += leaves
        cid = str(getattr(order, "client_order_id", "") or "")
        if cid and not plan_gate.has_admitted_reservation(cid):
            unadmitted[cid] = (sym, ord_qty)
    return open_leaves, unadmitted


def _is_prior_session_carry(facts: _SymbolFacts, pg_pos_qty: Decimal, pg_pos_date: date | None, session_date: date) -> bool:
    if pg_pos_qty <= Decimal(0):
        return False
    if pg_pos_date is not None and pg_pos_date < session_date:
        return True
    return (
        facts.pg_filled_today > Decimal(0)
        and pg_pos_qty < facts.abs_pos_broker
        and (facts.abs_pos_broker - pg_pos_qty) >= facts.pg_filled_today
    )


def _item_attr_upper(item: Any, trace: Mapping[str, Any], key: str) -> str:
    return str(getattr(item, key, None) or trace.get(key) or "").strip().upper()


def _resolve_carry_over_qty(
    item: Any, facts: _SymbolFacts, pg_state: _PgReconcileState
) -> tuple[Decimal, str]:
    trace = item.sizing_trace
    co_status = _item_attr_upper(item, trace, "carry_over_status")
    item_kind = _item_attr_upper(item, trace, "kind")
    raw_co_qty = trace.get("carry_over_position_qty")
    pg_entry = pg_state.pos_by_sym.get(facts.sym)
    pg_pos_qty, pg_pos_date = pg_entry if pg_entry is not None else (Decimal(0), None)
    db_co_qty = pg_state.carry_over_by_sym.get(facts.sym)

    if raw_co_qty is not None and str(raw_co_qty).strip():
        return abs(to_decimal(raw_co_qty, "0")), co_status
    if item_kind in _CARRY_OVER_KINDS or co_status in _CARRY_OVER_STATUSES:
        item_filled = abs(to_decimal(getattr(item, "filled_qty", None), "0"))
        return max(item_filled, pg_pos_qty, db_co_qty or Decimal(0)), co_status
    if db_co_qty is not None:
        return max(db_co_qty, pg_pos_qty), co_status
    if _is_prior_session_carry(facts, pg_pos_qty, pg_pos_date, pg_state.session_date):
        return pg_pos_qty, co_status
    return Decimal(0), co_status


def _compute_reconciled_reservation(
    item: Any, facts: _SymbolFacts, abs_carry_over: Decimal, co_status: str
) -> tuple[Decimal, Decimal | None]:
    pyramid_enabled = bool(item.sizing_trace.get("pyramid_enabled", False))
    if co_status == "RENEWED_ACTIVE" and abs_carry_over > Decimal(0):
        max_day_fill = max(facts.cache_fills_today, facts.pg_filled_today)
        actual = max(abs_carry_over + max_day_fill, facts.abs_pos_broker) + facts.open_leaves
        reconciled = actual if pyramid_enabled else max(actual, item.risk_envelope.approved_qty_cap)
    else:
        net_new_pos = max(Decimal(0), facts.abs_pos_broker - abs_carry_over)
        actual = max(facts.cache_fills_today, facts.pg_filled_today, net_new_pos) + facts.open_leaves
        reconciled = actual
    persist_filled = actual if reconciled != actual else None
    return reconciled, persist_filled


class StartupReservationReconciler:
    """Startup reservation reconciler syncing `PlanGateBackend` with cache, PG, and positions."""

    def __init__(self, config: StartupReconcileConfig) -> None:
        self._config = config

    def reconcile(
        self, plan_gate: PlanGateBackend, cache: Any | None, session_date: date
    ) -> StartupReconcileOutcome:
        """Reconcile per-symbol entry reservations against cache, PG orders, and positions."""
        items_map = plan_gate.plan_items_snapshot()
        if not items_map:
            return StartupReconcileOutcome(reconciled_symbols=(), unadmitted_entry_orders={})
        pg_state, db_err = _load_pg_reconcile_state(self._config, session_date)
        if db_err is not None or pg_state is None:
            return StartupReconcileOutcome(reconciled_symbols=(), unadmitted_entry_orders={}, db_error_reason=db_err)

        ny_midnight = datetime(session_date.year, session_date.month, session_date.day, tzinfo=_NY_TZ)
        session_start_ns = int(ny_midnight.astimezone(UTC).timestamp() * _NS_PER_SEC)
        all_orders = _safe_cache_list(cache, "orders")
        open_orders = _safe_cache_list(cache, "orders_open")
        open_positions = _safe_cache_list(cache, "positions_open")
        unadmitted: dict[str, tuple[str, Decimal]] = {}
        reconciled_syms: list[str] = []

        for raw_sym, item in list(items_map.items()):
            sym = normalize_symbol(raw_sym)
            if not sym:
                continue
            expected_action = "BUY" if item.risk_envelope.side == PlanSide.LONG else "SELL"
            open_leaves, sym_unadmitted = _collect_open_entry_leaves(open_orders, sym, expected_action, plan_gate)
            unadmitted.update(sym_unadmitted)
            facts = _SymbolFacts(
                sym=sym, expected_action=expected_action,
                cache_fills_today=_sum_cache_fills_today(all_orders, sym, expected_action, session_start_ns),
                pg_filled_today=pg_state.filled_by_key.get((sym, expected_action), Decimal(0)),
                abs_pos_broker=_sum_broker_open_position(open_positions, sym),
                open_leaves=open_leaves,
            )
            abs_carry_over, co_status = _resolve_carry_over_qty(item, facts, pg_state)
            reconciled_qty, persist_filled = _compute_reconciled_reservation(item, facts, abs_carry_over, co_status)
            plan_gate.reconcile_symbol_reservation(
                SymbolReservationReconcileRequest(
                    symbol=sym, reconciled_reserved_qty=reconciled_qty,
                    persistence=self._config.persistence, persist_filled_qty=persist_filled,
                )
            )
            reconciled_syms.append(sym)
        return StartupReconcileOutcome(reconciled_symbols=tuple(reconciled_syms), unadmitted_entry_orders=unadmitted)

    @staticmethod
    def recover_safety_spine(
        deps: StartupSafetyRecoveryDeps,
        cache: object | None,
        session_date: date,
        now_ns: int,
        corporate_actions: tuple[object, ...] = (),
    ) -> StartupSafetyRecoveryReport:
        """Execute ordered LRC-A startup recovery (`LivePositionBook` -> Superset -> CA -> Stops)."""
        return StartupSafetyRecoveryCoordinator(deps).run(
            cache, session_date, now_ns, corporate_actions=corporate_actions,  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class TerminalEntryReleaseRequest:
    """Strongly typed payload for releasing unfilled entry reservations on terminal order state."""

    meta: OrderMetadataSnapshot
    terminal_reason: str
    fills_sum: Decimal
    cache: Any | None


def _read_cached_order_filled_qty(cache: Any | None, cid: str, sym: str) -> Decimal:
    if cache is None:
        return Decimal(0)
    try:
        ord_obj = cache.order(ClientOrderId(cid))
        return to_decimal(getattr(ord_obj, "filled_qty", None), "0") if ord_obj is not None else Decimal(0)
    except Exception as exc:
        logger.warning("Failed reading cached order %s for reservation release (%s): %s", cid, sym, exc, exc_info=True)
        return Decimal(0)


def release_terminal_entry_reservation(
    request: TerminalEntryReleaseRequest,
    plan_gate: PlanGateBackend | None,
    startup_reservations: dict[str, tuple[str, Decimal]],
) -> None:
    """Release unfilled admitted or startup-reconciled entry reservation on terminal order state."""
    if plan_gate is None:
        return
    cid = request.meta.client_order_id.strip()
    sym = normalize_symbol(request.meta.symbol or request.meta.instrument_id)
    cached_filled = _read_cached_order_filled_qty(request.cache, cid, sym)
    cum_filled = max(request.meta.filled_qty, request.fills_sum, cached_filled)
    if plan_gate.has_admitted_reservation(cid):
        plan_gate.reconcile_terminal_order(client_order_id=cid, symbol=sym, filled_qty=cum_filled)
        startup_reservations.pop(cid, None)
        return
    if cid not in startup_reservations:
        return
    startup_sym, startup_qty = startup_reservations.pop(cid)
    unfilled = max(Decimal(0), startup_qty - cum_filled)
    if unfilled > Decimal(0):
        plan_gate.release_reservation(
            ReleaseReservationRequest(symbol=startup_sym, quantity=unfilled, reason=request.terminal_reason)
        )


__all__ = [
    "StartupOrderSupersetMismatchError",
    "StartupReconcileConfig",
    "StartupReconcileOutcome",
    "StartupReservationReconciler",
    "StartupSafetyRecoveryCoordinator",
    "StartupSafetyRecoveryDeps",
    "StartupSafetyRecoveryReport",
    "TerminalEntryReleaseRequest",
    "is_entry_order_obj",
    "release_terminal_entry_reservation",
]
