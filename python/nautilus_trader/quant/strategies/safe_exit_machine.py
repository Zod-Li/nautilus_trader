"""Self-contained Two-Phase Safe Exit state machine (`W2-04`)."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Protocol
from typing import runtime_checkable

from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.execution_seams import SafeExitCancelContext
from nautilus_trader.quant.contracts.execution_seams import SafeExitCancelDecision
from nautilus_trader.quant.contracts.execution_seams import SafeExitCancelDisposition
from nautilus_trader.quant.contracts.execution_seams import StrategyGovernancePort


logger = logging.getLogger(__name__)
TERMINAL_STOP_STATUSES: frozenset[str] = frozenset({"CANCELED", "EXPIRED", "REJECTED", "DENIED", "FILLED"})
SAFE_EXIT_TTL_NS: int = 15_000_000_000
MAX_EMERGENCY_EXIT_RETRIES: int = 3
_GONE_CANCEL_MARKERS = ("without venueorderid", "not found", "404", "already cancel", "already expired", "already rejected")
_REPLACE_CANCEL_MARKERS = ("pending_replace", "pending_update", "replace")


def _normalize_symbol(raw: object) -> str:
    return str(raw or "").strip().upper().split(".", 1)[0]


def _match_terminal_cancel_status(cached: str, reason_lower: str) -> SafeExitCancelDisposition | None:
    if cached == "FILLED" or "already filled" in reason_lower:
        return SafeExitCancelDisposition.ADVANCE_STOP_FILLED
    if "filled" in reason_lower and "not" not in reason_lower and "partial" not in reason_lower:
        return SafeExitCancelDisposition.ADVANCE_STOP_FILLED
    if cached in ("CANCELED", "EXPIRED", "REJECTED", "DENIED") or any(m in reason_lower for m in _GONE_CANCEL_MARKERS):
        return SafeExitCancelDisposition.ADVANCE_STOP_ALREADY_GONE
    return None


def _is_pending_replace_reason(cached: str, reason_lower: str) -> bool:
    return cached == "PENDING_UPDATE" or any(m in reason_lower for m in _REPLACE_CANCEL_MARKERS)


def _classify_stop_cancel_rejection(
    ctx: SafeExitCancelContext, retries_by_sym: dict[str, int], max_retries: int
) -> SafeExitCancelDecision:
    sym = _normalize_symbol(ctx.symbol)
    cached, reason_lower = str(ctx.cached_status or "").strip().upper(), str(ctx.venue_reason or "").strip().lower()
    if (term_disp := _match_terminal_cancel_status(cached, reason_lower)) is not None:
        retries_by_sym.pop(sym, None)
        return SafeExitCancelDecision(term_disp, 0, None, None)
    prior = max(int(ctx.prior_retry_count), retries_by_sym.get(sym, 0))
    if _is_pending_replace_reason(cached, reason_lower):
        return SafeExitCancelDecision(SafeExitCancelDisposition.AWAIT_PENDING_REPLACE, prior, None, None)
    if prior < max_retries:
        next_retry = prior + 1
        if sym:
            retries_by_sym[sym] = next_retry
        return SafeExitCancelDecision(SafeExitCancelDisposition.RETRY_CANCEL_PRESERVE_INTENT, next_retry, None, None)
    tag = str(ctx.venue_reason or "UNKNOWN").strip() or "UNKNOWN"
    return SafeExitCancelDecision(SafeExitCancelDisposition.ESCALATE_FREEZE_AND_FORCE_EXIT, prior, f"SAFE_EXIT_CANCEL_REJECTED_EXHAUSTED:{sym}:{ctx.stop_cid}:{tag}", "SAFE_EXIT_CANCEL_REJECTED_EXHAUSTED")


def _compute_remaining_exit_qty(
    current_abs_pos: Decimal, initial_abs_pos: Decimal, total_stop_filled: Decimal, had_cache_pos: bool, requested_qty: Decimal
) -> Decimal:
    if total_stop_filled > Decimal(0):
        if Decimal(0) < current_abs_pos < initial_abs_pos:
            remaining = current_abs_pos
        elif current_abs_pos == initial_abs_pos and initial_abs_pos > Decimal(0):
            remaining = max(Decimal(0), initial_abs_pos - total_stop_filled)
        else:
            remaining = max(Decimal(0), requested_qty - total_stop_filled) if not had_cache_pos else Decimal(0)
    elif current_abs_pos > Decimal(0):
        remaining = current_abs_pos
    else:
        remaining = requested_qty if not had_cache_pos else Decimal(0)
    return min(requested_qty, remaining) if (requested_qty > Decimal(0) and remaining > Decimal(0)) else remaining


def _is_oco_cancel_suppressed(oco_mon: object, norm_sym: str, reason: str) -> bool:
    reason_up = reason.upper()
    if "CANCELED" not in reason_up:
        return False
    se_fn = getattr(oco_mon, "is_safe_exit_active", None)
    if callable(se_fn) and se_fn(norm_sym) and not any(t in reason_up for t in ("REJECTED", "DENIED", "EXPIRED")):
        return True
    cov_fn = getattr(oco_mon, "get_coverage", None)
    cov = cov_fn(norm_sym) if callable(cov_fn) else None
    return cov is not None and str(getattr(cov, "status", "")).upper() == "REPLACING"


def normalize_external_order_claims(instrument_id: str | InstrumentId) -> list[InstrumentId]:
    """Build the strategy's `external_order_instrument_ids` claim list from `instrument_id`."""
    if isinstance(instrument_id, InstrumentId):
        return [instrument_id]
    text = str(instrument_id or "").strip()
    if not text:
        return []
    try:
        return [InstrumentId.from_str(text)]
    except (AttributeError, ValueError, TypeError):
        return []


def _verify_uncovered_pos(oco_mon: object, norm_sym: str, pos_qty: Decimal, reason: str) -> None:
    if pos_qty <= Decimal(0) or _is_oco_cancel_suppressed(oco_mon, norm_sym, reason):
        return
    qty_fn, ver_fn = getattr(oco_mon, "get_position_qty", None), getattr(oco_mon, "verify_position_coverage", None)
    if callable(ver_fn) and (not callable(qty_fn) or qty_fn(norm_sym) <= Decimal(0)):
        try:
            ver_fn(symbol=norm_sym, pos_qty=pos_qty, override_reason=reason)
        except Exception as exc:
            logger.error("Failed verifying uncovered OCO position for %s (%s): %s", norm_sym, reason, exc)


def _notify_raw_oco_fail_closed(oco_mon: object, norm_sym: str, broker_order_id: str, pos_qty: Decimal, reason: str) -> None:
    try:
        already_froze = False
        inv_fn = getattr(oco_mon, "invalidate_protective_order", None)
        if broker_order_id and callable(inv_fn):
            res = inv_fn(symbol=norm_sym, broker_order_id=broker_order_id, reason=reason)
            already_froze = bool(res is not None and getattr(res, "triggered_entry_freeze", False))
        ver_fn = getattr(oco_mon, "verify_position_coverage", None)
        if not already_froze and callable(ver_fn) and not _is_oco_cancel_suppressed(oco_mon, norm_sym, reason):
            ver_fn(symbol=norm_sym, pos_qty=pos_qty, override_reason=reason)
    except Exception as exc:
        logger.error("Failed triggering fail-closed OCO alert for %s (%s): %s", norm_sym, reason, exc)


def notify_oco_fail_closed(
    target: StrategyGovernancePort | object | None, *, symbol: str, broker_order_id: str, pos_qty: Decimal, reason: str
) -> None:
    """Mark a protective OCO stop lost and emit at most one fail-closed coverage alert."""
    norm_sym = _normalize_symbol(symbol)
    clean_reason = str(reason or "").strip() or f"SAFE_EXIT_FAIL_CLOSED:{norm_sym}"
    if not norm_sym:
        return
    logger.critical("OCO fail-closed alert check for %s (%s): %s", norm_sym, broker_order_id, clean_reason)
    if target is None:
        return
    oco_mon = getattr(target, "oco_monitor", None)
    if isinstance(target, StrategyGovernancePort):
        target.invalidate_protective_oco(norm_sym, broker_order_id or None, reason=clean_reason)
        if oco_mon is not None:
            _verify_uncovered_pos(oco_mon, norm_sym, pos_qty, clean_reason)
        return
    if oco_mon is not None:
        _notify_raw_oco_fail_closed(oco_mon, norm_sym, broker_order_id, pos_qty, clean_reason)


class SafeExitPhase(str, Enum):
    """两阶段安全平仓显式状态机阶段。"""

    IDLE = "IDLE"
    AWAITING_STOP_CANCEL = "AWAITING_STOP_CANCEL"
    EXIT_ORDER_IN_FLIGHT = "EXIT_ORDER_IN_FLIGHT"


class StopEventDisposition(str, Enum):
    """Safe-Exit 等待撤单期间收到止损终态事件的语义分类。"""

    STOP_FILLED = "STOP_FILLED"
    STOP_CANCELED_OR_GONE = "STOP_CANCELED_OR_GONE"


class ExitOrderCompletionState(str, Enum):
    """平仓母单完成状态枚举。"""

    OPEN_PARTIAL = "OPEN_PARTIAL"
    CLOSED_OR_EXHAUSTED = "CLOSED_OR_EXHAUSTED"


class StrategyExitUrgency(str, Enum):
    """平仓重试紧急模式枚举。"""

    NORMAL = "NORMAL"
    FAIL_CLOSED_FORCED = "FAIL_CLOSED_FORCED"


@dataclass(frozen=True, slots=True)
class SafeExitInitiationRequest:
    """触发两阶段安全平仓的强类型请求（取代 7 参 dict 构造与裸 kwargs）。"""

    instrument_id: InstrumentId
    exit_side: OrderSide
    quantity: Decimal
    reference_price: float
    reason_tag: str
    signal_tags: tuple[str, ...] = ()
    open_stop_cids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.quantity.is_finite() or self.quantity <= Decimal(0) or not str(self.reason_tag or "").strip():
            raise ValueError("SafeExitInitiationRequest requires finite quantity > 0 and non-empty reason_tag")


@dataclass(frozen=True, slots=True)
class MarketExitOrderRequest:
    """`SafeExitHostPort.submit_market_exit` 的强类型市价平仓指令值对象。"""

    instrument_id: InstrumentId
    order_side: OrderSide
    quantity: Decimal
    reference_price: float
    tags: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.quantity.is_finite() or self.quantity <= Decimal(0):
            raise ValueError("MarketExitOrderRequest requires finite quantity > 0")


@dataclass(slots=True)
class SafeExitSpec:
    """`TwoPhaseSafeExitMachine` 内部受管状态对象（取代裸 `dict[str, Any]`）。"""

    instrument_id: InstrumentId
    symbol: str
    exit_side: OrderSide
    quantity: Decimal
    initial_abs_pos_qty: Decimal
    had_open_position_in_cache: bool
    reference_price: float
    reason_tag: str
    signal_tags: tuple[str, ...]
    pending_stop_cids: set[str]
    stop_filled_qty_dec: Decimal = Decimal(0)
    submitted_exit_cid: str | None = None
    phase: SafeExitPhase = SafeExitPhase.AWAITING_STOP_CANCEL
    cancel_retry_count: int = 0


@runtime_checkable
class SafeExitHostPort(Protocol):
    """`TwoPhaseSafeExitMachine` 依赖的最小策略宿主 Seam（零 `bool` 参数、零 `_` 属性访问）。"""

    def open_position_signed_qty(self, instrument_id: InstrumentId) -> Decimal: ...
    def lookup_order_status(self, cid: str) -> tuple[str, Decimal]: ...
    def submit_market_exit(self, request: MarketExitOrderRequest) -> str: ...
    def cancel_stop_by_cid(self, cid: str) -> None: ...
    def remove_tracked_stop(self, cid: str, instrument_id: InstrumentId) -> None: ...
    def get_stop_order_qty(self, cid: str) -> Decimal: ...
    def enter_exit_only_mode(self) -> None: ...
    def clear_trailing_stop_on_flat(self, instrument_id: InstrumentId) -> None: ...
    def schedule_ttl_timer(self, alert_name: str, delay_ns: int, callback: Callable[[object], None]) -> None: ...
    def cancel_ttl_timer(self, alert_name: str) -> None: ...
    def has_open_protective_stops(self, instrument_id: InstrumentId) -> bool: ...
    def count_open_protective_stops(self, instrument_id: InstrumentId) -> int: ...
    def clear_pending_entry_stops_for(self, instrument_id: InstrumentId) -> None: ...


@runtime_checkable
class SafeExitPort(Protocol):
    """供 `ProtectiveStopLifecycleManager` 触发与查询 Safe-Exit 的窄端口契约（零 `bool` 参数）。"""

    def initiate_safe_exit(self, request: SafeExitInitiationRequest) -> str | None: ...
    def is_active_for(self, instrument_id: InstrumentId) -> bool: ...
    def is_pending_stop_cid(self, cid: str) -> bool: ...
    def is_active_exit_cid(self, cid: str) -> bool: ...
    def on_position_closed(self, instrument_id: InstrumentId) -> None: ...
    def reset_all(self) -> None: ...


__all__ = [
    "MAX_EMERGENCY_EXIT_RETRIES", "SAFE_EXIT_TTL_NS", "TERMINAL_STOP_STATUSES", "ExitOrderCompletionState",
    "MarketExitOrderRequest", "SafeExitHostPort", "SafeExitInitiationRequest", "SafeExitPhase",
    "SafeExitPort", "SafeExitSpec", "StopEventDisposition", "StrategyExitUrgency",
    "normalize_external_order_claims", "notify_oco_fail_closed",
]
