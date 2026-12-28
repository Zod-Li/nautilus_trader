"""LRC-A R-4 and ModeDecision helpers for `plan_gate_backend`."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from decimal import Decimal
from enum import StrEnum
from typing import Callable
from typing import Protocol
from typing import runtime_checkable

import psycopg2
from quant_kernel.contracts import MODE_RULES_V1
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import OrderClass
from quant_kernel.contracts import SystemMode
from quant_kernel.contracts import is_go_broker_truth_writer
from quant_kernel.contracts import permits
from quant_kernel.contracts import require_runtime_environment


class LrcOrderDirection(StrEnum):
    """Normalized order direction for R-4 validation."""

    SELL = "SELL"
    BUY = "BUY"


class LrcOrderIntentKind(StrEnum):
    """Normalized order intent classification for LRC precheck."""

    EXIT_OR_REDUCE = "EXIT_OR_REDUCE"
    NEW_ENTRY = "NEW_ENTRY"


def _no_sell_qty_limit(_symbol: str) -> Decimal | None:
    return None


@dataclass
class LrcSafetyControls:
    """Mutable LRC safety bindings held inside `InProcessPlanGate`."""

    mode_decision: ModeDecision = ModeDecision(
        global_mode=SystemMode.NORMAL,
        symbol_modes=(),
        rules_version=MODE_RULES_V1.rules_version,
    )
    mode_freeze_reason: str = ""
    sync_rust_freeze_fn: Callable[[str], None] | None = None
    available_sell_qty_fn: Callable[[str], Decimal | None] = _no_sell_qty_limit
    owner_strategy_by_symbol: dict[str, str] = field(default_factory=dict)


@runtime_checkable
class PlanGateSafetyTarget(Protocol):
    """Minimal private binding interface for `InProcessPlanGate` LRC safety controls."""

    _lrc_controls: LrcSafetyControls


@dataclass(frozen=True, slots=True)
class LrcPrecheckInput:
    """Immutable request parameters for `evaluate_lrc_order_precheck`."""

    symbol: str
    direction: LrcOrderDirection
    quantity: Decimal
    intent_kind: LrcOrderIntentKind
    strategy_id: str = ""


@dataclass(frozen=True, slots=True)
class LrcPrecheckVerdict:
    """Outcome of LRC mode and R-4 precheck."""

    handled: bool
    allowed: bool
    reason: str | None


def bind_plan_gate_safety_controls(
    gate: PlanGateSafetyTarget,
    *,
    mode_decision: ModeDecision | None = None,
    available_sell_qty_resolver: Callable[[str], Decimal | None] | None = None,
) -> None:
    """Attach `ModeDecision` and available sell-qty resolver to a `PlanGate` instance."""
    if mode_decision is not None:
        gate._lrc_controls.mode_decision = mode_decision
        mode_reason = (
            ""
            if mode_decision.global_mode is SystemMode.NORMAL
            else f"SYSTEM_MODE={mode_decision.global_mode.name}"
        )
        gate._lrc_controls.mode_freeze_reason = mode_reason
        if gate._lrc_controls.sync_rust_freeze_fn is not None:
            gate._lrc_controls.sync_rust_freeze_fn(mode_reason)
    if available_sell_qty_resolver is not None:
        gate._lrc_controls.available_sell_qty_fn = available_sell_qty_resolver


def _resolve_intent_mode_str(
    is_reduce_only: bool,
    is_exit_intent: bool,
    collar_market_order: bool,
) -> str:
    if (is_reduce_only or is_exit_intent) and collar_market_order:
        raise ValueError(
            "Contradictory order intent: collar_market_order=True cannot be combined with "
            f"is_reduce_only={is_reduce_only}, is_exit_intent={is_exit_intent}"
        )
    if is_reduce_only:
        return "REDUCE_ONLY_EXIT" if is_exit_intent else "REDUCE_ONLY_ORDER"
    if is_exit_intent:
        return "EXIT_INTENT"
    return "ENTRY_COLLAR_MARKET" if collar_market_order else "ENTRY_EXPLICIT_LIMIT"


def _validate_reduce_only_bypass(
    direction: LrcOrderDirection,
    quantity: Decimal,
    available_sell_qty: Decimal | None,
) -> tuple[bool, str | None]:
    if quantity <= Decimal(0):
        return False, "R4_REDUCE_ONLY_NON_POSITIVE_QTY"
    if direction is not LrcOrderDirection.SELL:
        return False, "R4_REDUCE_ONLY_INVALID_SIDE"
    if available_sell_qty is None:
        return False, "REDUCE_ONLY_UNVERIFIED_POSITION"
    if available_sell_qty <= Decimal(0):
        return False, "R4_REDUCE_ONLY_NO_AVAILABLE_POSITION"
    if quantity > available_sell_qty:
        return False, "R4_REDUCE_ONLY_EXCEEDS_AVAILABLE_QTY"
    return True, None


def _query_decimal_scalar(cur: object, sql: str, params: tuple[object, ...]) -> Decimal:
    execute_fn = getattr(cur, "execute", None)
    fetchone_fn = getattr(cur, "fetchone", None)
    if not callable(execute_fn) or not callable(fetchone_fn):
        return Decimal(0)
    execute_fn(sql, params)
    row = fetchone_fn()
    if isinstance(row, tuple) and row and row[0] is not None:
        return Decimal(str(row[0]))
    return Decimal(0)


logger = logging.getLogger(__name__)


def _pg_table_exists(cur: object, table_name: str) -> bool:
    execute_fn = getattr(cur, "execute", None)
    fetchone_fn = getattr(cur, "fetchone", None)
    if not callable(execute_fn) or not callable(fetchone_fn):
        return False
    execute_fn(f"SELECT to_regclass('public.{table_name}') IS NOT NULL")
    row = fetchone_fn()
    return bool(isinstance(row, tuple) and row and row[0])


def _query_open_sell_qty(
    cur: object,
    env_clause: str,
    base_params: tuple[object, ...],
) -> Decimal:
    if is_go_broker_truth_writer(cur) and _pg_table_exists(cur, "broker_open_orders"):
        return _query_decimal_scalar(
            cur,
            "SELECT COALESCE(SUM(GREATEST(COALESCE(qty, 0) - COALESCE(filled_qty, 0), 0)), 0) "
            f"FROM broker_open_orders WHERE {env_clause}UPPER(symbol) = %s AND LOWER(side) = 'sell' "
            "AND LOWER(status) NOT IN ('filled', 'canceled', 'cancelled', 'expired', 'rejected', 'done_for_day', 'replaced')",
            base_params,
        )
    orders_sell = _query_decimal_scalar(
        cur,
        "SELECT COALESCE(SUM(GREATEST(COALESCE(qty, 0) - COALESCE(filled_qty, 0), 0)), 0) "
        f"FROM orders WHERE {env_clause}UPPER(symbol) = %s AND UPPER(action) = 'SELL' "
        "AND LOWER(status) IN ('new', 'submitted', 'open', 'pending', 'working', 'accepted', 'pending_new', 'partially_filled', 'held', 'pending_replace')",
        base_params,
    )
    if not _pg_table_exists(cur, "protective_orders"):
        return orders_sell
    prot_sell = _query_decimal_scalar(
        cur,
        "SELECT COALESCE(SUM(GREATEST(COALESCE(qty, 0), 0)), 0) "
        "FROM protective_orders WHERE UPPER(symbol) = %s "
        "AND UPPER(COALESCE(status, '')) IN ('ACTIVE', 'WORKING', 'OPEN', 'SUBMITTED', 'NEW', 'ACCEPTED')",
        (base_params[1],),
    )
    return max(orders_sell, prot_sell)


def query_pg_available_sell_qty(
    dsn: str,
    symbol: str,
    environment: str = "",
    connect_timeout_secs: int = 3,
) -> Decimal | None:
    """Query net available MANAGED long sell qty minus writer-aware working sells."""
    norm_sym = symbol.strip().upper()
    if not dsn or not norm_sym:
        return None
    env_u = require_runtime_environment(environment or None).value
    env_clause = "UPPER(environment) = UPPER(%s) AND "
    base_params: tuple[object, ...] = (env_u, norm_sym)
    try:
        conn = psycopg2.connect(dsn, connect_timeout=max(1, int(connect_timeout_secs)))
        try:
            with conn.cursor() as cur:
                long_qty = _query_decimal_scalar(
                    cur,
                    f"SELECT COALESCE(SUM(open_qty), 0) FROM position_lots "
                    f"WHERE {env_clause}UPPER(symbol) = %s AND management = 'MANAGED' "
                    "AND closed_at IS NULL AND open_qty > 0",
                    base_params,
                )
                if long_qty <= Decimal(0):
                    broker_qty = _query_decimal_scalar(
                        cur,
                        "SELECT COALESCE(SUM("
                        "CASE WHEN LOWER(COALESCE(side, 'long')) = 'short' THEN -ABS(qty) ELSE ABS(qty) END"
                        f"), 0) FROM trading_positions WHERE {env_clause}UPPER(symbol) = %s AND qty > 0",
                        base_params,
                    )
                    ext_qty = _query_decimal_scalar(
                        cur,
                        f"SELECT COALESCE(SUM(open_qty), 0) FROM position_lots "
                        f"WHERE {env_clause}UPPER(symbol) = %s AND management = 'EXTERNAL_DECLARED' "
                        "AND closed_at IS NULL AND open_qty > 0",
                        base_params,
                    )
                    long_qty = max(Decimal(0), broker_qty - ext_qty)
                open_sell = _query_open_sell_qty(cur, env_clause, base_params)
                return max(Decimal(0), long_qty - open_sell)
        finally:
            conn.close()
    except Exception as exc:
        logger.warning("query_pg_available_sell_qty(%s, env=%s) failed: %s", norm_sym, environment, exc)
        return None


def _check_mode_decision_allows(
    mode_decision: ModeDecision | None,
    symbol: str,
    intent_kind: LrcOrderIntentKind,
) -> str | None:
    if mode_decision is None:
        return None
    order_class = (
        OrderClass.EXIT
        if intent_kind is LrcOrderIntentKind.EXIT_OR_REDUCE
        else OrderClass.NEW_ENTRY
    )
    if permits(mode_decision, symbol.upper(), order_class):
        return None
    return f"MODE_MATRIX_BLOCKED:{order_class.value}"


def evaluate_lrc_order_precheck(
    gate: PlanGateSafetyTarget,
    req: LrcPrecheckInput,
) -> LrcPrecheckVerdict:
    """Evaluate ModeDecision and R-4 bypass using zero-bool typed enums."""
    controls = gate._lrc_controls
    if (
        mode_reason := _check_mode_decision_allows(
            controls.mode_decision, req.symbol, req.intent_kind
        )
    ) is not None:
        return LrcPrecheckVerdict(handled=True, allowed=False, reason=mode_reason)
    if req.intent_kind is LrcOrderIntentKind.EXIT_OR_REDUCE:
        avail = (
            controls.available_sell_qty_fn(req.symbol.upper())
            if controls.available_sell_qty_fn is not None
            else None
        )
        ok, r4_reason = _validate_reduce_only_bypass(
            req.direction, req.quantity, avail
        )
        return LrcPrecheckVerdict(handled=True, allowed=ok, reason=r4_reason)
    owner = controls.owner_strategy_by_symbol.get(req.symbol.upper(), "").strip()
    if owner and req.strategy_id.strip() != owner:
        return LrcPrecheckVerdict(
            handled=True,
            allowed=False,
            reason=f"STRATEGY_OWNER_MISMATCH: strategy_id '{req.strategy_id}' does not own symbol {req.symbol.upper()} (expected '{owner}')",
        )
    return LrcPrecheckVerdict(handled=False, allowed=True, reason=None)


class PlanGateOrderRequestView(Protocol):
    """Typed structural view over `PlanGateOrderRequest` avoiding `getattr` defaults."""

    @property
    def symbol(self) -> str: ...
    @property
    def order_side(self) -> object: ...
    @property
    def quantity(self) -> Decimal: ...
    @property
    def is_reduce_only(self) -> bool: ...
    @property
    def is_exit_intent(self) -> bool: ...
    @property
    def strategy_id(self) -> str: ...


def evaluate_plan_gate_request_lrc(
    gate: PlanGateSafetyTarget,
    request: PlanGateOrderRequestView,
) -> tuple[bool, bool, str | None, bool]:
    """Build `LrcPrecheckInput` from `PlanGateOrderRequest` and return `(handled, allowed, reason, is_exit)`."""
    is_exit = bool(request.is_reduce_only) or bool(request.is_exit_intent)
    side_str = str(request.order_side).upper()
    direction = (
        LrcOrderDirection.SELL if "SELL" in side_str else LrcOrderDirection.BUY
    )
    inp = LrcPrecheckInput(
        symbol=str(request.symbol),
        direction=direction,
        quantity=request.quantity,
        intent_kind=(
            LrcOrderIntentKind.EXIT_OR_REDUCE
            if is_exit
            else LrcOrderIntentKind.NEW_ENTRY
        ),
        strategy_id=str(getattr(request, "strategy_id", "") or ""),
    )
    verdict = evaluate_lrc_order_precheck(gate, inp)
    return verdict.handled, verdict.allowed, verdict.reason, is_exit


def bind_pg_plan_gate_safety_controls(
    gate: PlanGateSafetyTarget,
    dsn: str,
    connect_timeout_secs: int = 3,
    environment: str = "",
) -> None:
    """Bind PG-backed sell-capacity resolver onto a `PostgresPlanGateBackend`."""
    env_str = require_runtime_environment(environment or None).value
    bind_plan_gate_safety_controls(
        gate,
        available_sell_qty_resolver=lambda sym: query_pg_available_sell_qty(
            dsn, sym, env_str, connect_timeout_secs
        ),
    )


def _classify_plan_gate_health_fact(
    reason: str,
    updated_by: str,
    alert_event_type: str,
) -> tuple[str, str, str, str]:
    """Map an automated PlanGate latch to its authoritative SSOT health_fact (NEVER OPERATOR_HOLD)."""
    haystack = f"{alert_event_type} {updated_by} {reason}".upper()
    if "AUTH_FAILED" in haystack:
        return (
            "EXECUTION_GUARD_LATCH",
            "NAUTILUS_EXIT",
            "TICKET_TERMINAL_OR_CANCEL_STUCK",
            "HUMAN_ACK",
        )
    if any(tok in haystack for tok in ("WS", "FEED", "KAFKA", "STREAM", "DISCONNECT", "GUARD_SYNC")):
        return (
            "LOCAL_FEED_DISCONNECT",
            "NAUTILUS_FEED",
            "DATA_WS_DISCONNECTED",
            "AUTO_AFTER_CLEAN_OBSERVATIONS",
        )
    if any(tok in haystack for tok in ("CATALYST", "NEWS", "MACRO_CALENDAR", "DEFENSE")):
        return (
            "INTRADAY_CATALYST_DEFENSE",
            "NAUTILUS_DEFENSE",
            "INTRADAY_SEVERE_CATALYST",
            "AUTO_NEXT_SESSION",
        )
    return (
        "EXECUTION_GUARD_LATCH",
        "NAUTILUS_EXIT",
        "TICKET_TERMINAL_OR_CANCEL_STUCK",
        "HUMAN_ACK",
    )


def is_non_authoritative_freeze_echo(
    reason: str,
    updated_by: str,
    alert_event_type: str = "",
) -> bool:
    """Return True for derived `SYSTEM_MODE=` summaries or external-freeze preservation echoes."""
    if str(updated_by or "").strip().lower() == "nautilus:preserve_external_freeze":
        return True
    if str(alert_event_type or "").strip().upper() not in ("", "PLAN_GATE_ENTRY_FREEZE"):
        return False
    parts = [p.strip() for p in str(reason or "").split("|") if p.strip()]
    return bool(parts) and all(p.upper().startswith("SYSTEM_MODE=") for p in parts)


def _cursor_has_health_facts_table(cur: object) -> bool:
    execute_fn = getattr(cur, "execute", None)
    fetchone_fn = getattr(cur, "fetchone", None)
    if not callable(execute_fn) or not callable(fetchone_fn):
        return False
    execute_fn("SELECT to_regclass('public.health_facts') IS NOT NULL")
    row = fetchone_fn()
    if isinstance(row, tuple):
        return bool(row and row[0])
    return bool(row.get("?column?", False)) if isinstance(row, dict) else False


def upsert_entry_freeze_health_fact(
    cur: object,
    *,
    reason: str = "",
    updated_by: str = "",
    alert_event_type: str = "",
) -> None:
    """Persist an authoritative automated `health_facts` row via canonical L0 single-writer."""
    if is_non_authoritative_freeze_echo(reason, updated_by, alert_event_type):
        return
    if not _cursor_has_health_facts_table(cur):
        return
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from quant_kernel.contracts import ClearPolicyKind
    from quant_kernel.contracts import FactOwner
    from quant_kernel.contracts import HealthDetailCode
    from quant_kernel.contracts import HealthFactKind
    from quant_kernel.contracts import HealthFactWrite
    from quant_kernel.contracts import HealthScope
    from quant_kernel.contracts import ScopeKind
    from quant_kernel.contracts import raise_health_fact_in_tx

    kind_s, owner_s, detail_s, clear_s = _classify_plan_gate_health_fact(reason, updated_by, alert_event_type)
    now_dt = datetime.now(tz=UTC)
    ny_session = now_dt.astimezone(ZoneInfo("America/New_York")).date()
    raise_health_fact_in_tx(
        cur,  # type: ignore[arg-type]
        HealthFactWrite(
            kind=HealthFactKind(kind_s),
            scope=HealthScope(kind=ScopeKind.GLOBAL),
            owner=FactOwner(owner_s),
            detail=HealthDetailCode(detail_s),
            clear_policy=ClearPolicyKind(clear_s),
            observed_session=ny_session,
            observed_at_ns=int(now_dt.timestamp() * 1_000_000_000),
        ),
    )
