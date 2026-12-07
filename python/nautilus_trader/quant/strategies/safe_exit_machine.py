"""Self-contained Two-Phase Safe Exit state machine (`W2-04`)."""

from __future__ import annotations

import logging
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from types import MappingProxyType
from typing import Protocol
from typing import runtime_checkable

from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.execution_seams import DEFAULT_MAX_SAFE_EXIT_CANCEL_RETRIES
from nautilus_trader.quant.contracts.execution_seams import FreezeLatchRequest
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


class TwoPhaseSafeExitMachine(SafeExitPort):
    """自持状态的两阶段安全平仓深 Module（吸收 `safe_exit_coordinator.py` 与 `SafeExitCancelRejectionPolicy`，<= 500 LOC）。"""

    def __init__(
        self, host: SafeExitHostPort, governance: StrategyGovernancePort, max_cancel_retries: int = DEFAULT_MAX_SAFE_EXIT_CANCEL_RETRIES
    ) -> None:
        retries = int(max_cancel_retries)
        if retries < 0:
            raise ValueError(f"max_cancel_retries must be >= 0: {retries}")
        self._host, self._governance, self._max_cancel_retries = host, governance, retries
        self._pending_safe_exits: dict[str, SafeExitSpec] = {}
        self._active_exit_orders_by_inst: dict[str, str] = {}
        self._exit_retry_count_by_inst: dict[str, int] = {}
        self._cancel_retry_count_by_sym: dict[str, int] = {}
        self._safe_exit_ttl_alert_names: dict[str, str] = {}
        self._submit_depth: int = 0
        self._completed_in_submit_cids: set[str] = set()

    @property
    def has_any_active(self) -> bool:
        """Return True when any instrument has a pending or in-flight safe exit."""
        return bool(self._pending_safe_exits or self._active_exit_orders_by_inst)

    @property
    def pending_safe_exits_view(self) -> Mapping[str, SafeExitSpec]:
        """Read-only view of pending Safe-Exit specs keyed by instrument string."""
        return MappingProxyType(self._pending_safe_exits)

    @property
    def active_exit_orders_view(self) -> Mapping[str, str]:
        """Read-only view of active exit order client IDs keyed by instrument string."""
        return MappingProxyType(self._active_exit_orders_by_inst)

    def rebind_governance(self, governance: StrategyGovernancePort) -> None:
        """Rebind `StrategyGovernancePort` after late actor attachment or disposal."""
        self._governance = governance

    def reset_cancel_retries(self, symbol: str) -> None:
        """Clear cancel retry counter for `symbol`."""
        sym = _normalize_symbol(symbol)
        if sym:
            self._cancel_retry_count_by_sym.pop(sym, None)

    def register_in_flight_exit_cid(self, instrument_id: InstrumentId, cid: str) -> None:
        """Pre-register an exit client_order_id before synchronous engine submission."""
        clean_cid = str(cid or "").strip()
        if clean_cid:
            self._active_exit_orders_by_inst[str(instrument_id)] = clean_cid

    def _mark_exit_completed(self, inst_key: str) -> None:
        popped_cid = self._active_exit_orders_by_inst.pop(inst_key, None)
        if popped_cid and self._submit_depth > 0:
            self._completed_in_submit_cids.add(popped_cid)

    def _cancel_ttl_for(self, inst_key: str) -> None:
        alert_name = self._safe_exit_ttl_alert_names.pop(inst_key, None)
        if alert_name:
            self._host.cancel_ttl_timer(alert_name)

    def _submit_market_exit_order(
        self, instrument_id: InstrumentId, order_side: OrderSide, quantity: Decimal, reference_price: float, tags: tuple[str, ...]
    ) -> str:
        inst_key = str(instrument_id)
        self._submit_depth += 1
        try:
            exit_cid = self._host.submit_market_exit(MarketExitOrderRequest(instrument_id, order_side, quantity, float(reference_price), tags))
            if exit_cid and exit_cid not in self._completed_in_submit_cids:
                self._active_exit_orders_by_inst.setdefault(inst_key, exit_cid)
            return exit_cid
        finally:
            self._submit_depth -= 1
            if self._submit_depth == 0:
                self._completed_in_submit_cids.clear()

    def _update_pending_spec(self, spec: SafeExitSpec, request: SafeExitInitiationRequest) -> None:
        spec.exit_side, spec.quantity, spec.reason_tag = request.exit_side, request.quantity, request.reason_tag
        if request.reference_price > 0.0:
            spec.reference_price = float(request.reference_price)
        if request.signal_tags:
            spec.signal_tags = request.signal_tags

    def initiate_safe_exit(self, request: SafeExitInitiationRequest) -> str | None:
        """Execute Two-Phase Safe Exit (or direct market exit when no stops are open)."""
        self._host.clear_pending_entry_stops_for(request.instrument_id)
        inst_key = str(request.instrument_id)
        if inst_key in self._pending_safe_exits or inst_key in self._active_exit_orders_by_inst:
            if (existing := self._pending_safe_exits.get(inst_key)) is not None:
                self._update_pending_spec(existing, request)
            return ""
        stop_cids = tuple(str(c).strip() for c in request.open_stop_cids if str(c or "").strip())
        if not stop_cids:
            return self._submit_market_exit_order(request.instrument_id, request.exit_side, request.quantity, request.reference_price, (request.reason_tag, *request.signal_tags))
        sym = _normalize_symbol(request.instrument_id)
        signed_pos = self._host.open_position_signed_qty(request.instrument_id)
        self._governance.begin_safe_exit(sym)
        spec = SafeExitSpec(
            request.instrument_id, sym, request.exit_side, request.quantity, abs(signed_pos),
            signed_pos != Decimal(0), float(request.reference_price), request.reason_tag, request.signal_tags, set(stop_cids),
        )
        self._pending_safe_exits[inst_key] = spec
        alert_name = f"safe_exit_ttl_{sym}_{inst_key}"
        self._safe_exit_ttl_alert_names[inst_key] = alert_name
        self._host.schedule_ttl_timer(alert_name, SAFE_EXIT_TTL_NS, self.on_ttl_expired)
        for cid in stop_cids:
            self._host.cancel_stop_by_cid(cid)
        return spec.submitted_exit_cid

    def _finalize_phase1_and_submit_exit(self, inst_key: str, spec: SafeExitSpec) -> None:
        self._cancel_ttl_for(inst_key)
        self._pending_safe_exits.pop(inst_key, None)
        current_abs_pos = abs(self._host.open_position_signed_qty(spec.instrument_id))
        exit_qty = _compute_remaining_exit_qty(current_abs_pos, spec.initial_abs_pos_qty, spec.stop_filled_qty_dec, spec.had_open_position_in_cache, spec.quantity)
        if exit_qty <= Decimal(0):
            self._host.clear_trailing_stop_on_flat(spec.instrument_id)
            self._exit_retry_count_by_inst.pop(inst_key, None)
            self.reset_cancel_retries(spec.symbol)
            self._governance.end_safe_exit(spec.symbol)
            return
        spec.phase = SafeExitPhase.EXIT_ORDER_IN_FLIGHT
        spec.submitted_exit_cid = self._submit_market_exit_order(spec.instrument_id, spec.exit_side, exit_qty, spec.reference_price, (spec.reason_tag, *spec.signal_tags))

    def _consume_stop_terminal(self, spec: SafeExitSpec, cid: str, disposition: StopEventDisposition, fill_qty: Decimal) -> None:
        if disposition is StopEventDisposition.STOP_FILLED:
            eff_fill = fill_qty if fill_qty > Decimal(0) else (self._host.get_stop_order_qty(cid) or spec.quantity)
            spec.stop_filled_qty_dec += eff_fill
            stop_total = self._host.get_stop_order_qty(cid) or spec.initial_abs_pos_qty
            cached_status, _ = self._host.lookup_order_status(cid)
            if stop_total <= Decimal(0) or spec.stop_filled_qty_dec >= stop_total or cached_status in TERMINAL_STOP_STATUSES:
                spec.pending_stop_cids.discard(cid)
                self._host.remove_tracked_stop(cid, spec.instrument_id)
            return
        spec.pending_stop_cids.discard(cid)
        self._host.remove_tracked_stop(cid, spec.instrument_id)

    def on_stop_event(self, cid: str, disposition: StopEventDisposition, fill_qty: Decimal = Decimal(0)) -> bool:
        """Advance Phase-1 safe exit on pending stop fill/cancel; return True if matched."""
        clean_cid = str(cid or "").strip()
        if not clean_cid:
            return False
        matched = False
        for inst_key, spec in list(self._pending_safe_exits.items()):
            if clean_cid not in spec.pending_stop_cids:
                continue
            matched = True
            self._consume_stop_terminal(spec, clean_cid, disposition, fill_qty)
            if not spec.pending_stop_cids:
                self._finalize_phase1_and_submit_exit(inst_key, spec)
        return matched

    def _escalate_cancel_exhausted(
        self, inst_key: str, spec: SafeExitSpec, decision: SafeExitCancelDecision, ctx: SafeExitCancelContext
    ) -> None:
        self._host.enter_exit_only_mode()
        freeze_reason = decision.freeze_reason or f"SAFE_EXIT_CANCEL_REJECTED:{ctx.stop_cid}"
        alert_type = decision.alert_event_type or "SAFE_EXIT_CANCEL_REJECTED_EXHAUSTED"
        self._governance.latch_entry_freeze(FreezeLatchRequest(freeze_reason, f"nautilus:strategy:{spec.symbol}", alert_type))
        notify_oco_fail_closed(self._governance, symbol=spec.symbol, broker_order_id=ctx.stop_cid, pos_qty=max(ctx.open_position_qty, spec.quantity), reason="SAFE_EXIT_CANCEL_REJECT_ESCALATED")
        self._cancel_ttl_for(inst_key)
        self._pending_safe_exits.pop(inst_key, None)
        self.reset_cancel_retries(spec.symbol)
        self._governance.end_safe_exit(spec.symbol)
        if ctx.open_stop_count == 0 and ctx.open_position_qty > Decimal(0):
            tags = (f"{spec.reason_tag}_CANCEL_REJECT_FORCE_EXIT", *spec.signal_tags)
            spec.submitted_exit_cid = self._submit_market_exit_order(spec.instrument_id, spec.exit_side, ctx.open_position_qty, spec.reference_price, tags)

    def on_stop_cancel_rejected(self, cid: str, reason: str, cached_status: str, filled_qty: Decimal) -> SafeExitCancelDisposition:
        """Handle venue stop-cancel rejection deterministically without silently dropping exit intent."""
        clean_cid = str(cid or "").strip()
        for inst_key, spec in list(self._pending_safe_exits.items()):
            if clean_cid not in spec.pending_stop_cids:
                continue
            open_stops, open_pos = self._host.count_open_protective_stops(spec.instrument_id), abs(self._host.open_position_signed_qty(spec.instrument_id))
            ctx = SafeExitCancelContext(spec.symbol, inst_key, clean_cid, cached_status, reason, open_stops, open_pos, spec.cancel_retry_count)
            decision = _classify_stop_cancel_rejection(ctx, self._cancel_retry_count_by_sym, self._max_cancel_retries)
            disp = decision.disposition
            if disp is SafeExitCancelDisposition.ADVANCE_STOP_FILLED:
                self.on_stop_event(clean_cid, StopEventDisposition.STOP_FILLED, fill_qty=filled_qty)
            elif disp is SafeExitCancelDisposition.ADVANCE_STOP_ALREADY_GONE:
                self.on_stop_event(clean_cid, StopEventDisposition.STOP_CANCELED_OR_GONE)
            elif disp is SafeExitCancelDisposition.RETRY_CANCEL_PRESERVE_INTENT:
                spec.cancel_retry_count = decision.next_retry_count
                self._host.enter_exit_only_mode()
                logger.warning("Safe-exit stop cancel rejected for %s (%s, retry=%d); retrying", spec.symbol, clean_cid, decision.next_retry_count)
                self._host.cancel_stop_by_cid(clean_cid)
            elif disp is SafeExitCancelDisposition.ESCALATE_FREEZE_AND_FORCE_EXIT:
                self._escalate_cancel_exhausted(inst_key, spec, decision, ctx)
            return disp
        return SafeExitCancelDisposition.ADVANCE_STOP_ALREADY_GONE

    def _retry_fail_closed_residual(self, inst_key: str, target_inst: InstrumentId, rem_signed: Decimal) -> str | None:
        retry_cnt = self._exit_retry_count_by_inst.get(inst_key, 0)
        if retry_cnt >= MAX_EMERGENCY_EXIT_RETRIES:
            return None
        self._exit_retry_count_by_inst[inst_key] = retry_cnt + 1
        exit_side = OrderSide.BUY if rem_signed < Decimal(0) else OrderSide.SELL
        return self.initiate_safe_exit(SafeExitInitiationRequest(target_inst, exit_side, abs(rem_signed), 0.0, "RESIDUAL_POSITION_FAIL_CLOSED_EXIT"))

    def on_exit_order_fill(self, cid: str, completion: ExitOrderCompletionState, urgency: StrategyExitUrgency) -> str | None:
        """Advance Phase-2 exit order completion; retry fail-closed residual exits up to cap."""
        clean_cid = str(cid or "").strip()
        for inst_key, active_cid in list(self._active_exit_orders_by_inst.items()):
            if active_cid != clean_cid:
                continue
            target_inst = InstrumentId.from_str(inst_key)
            sym, rem_signed = _normalize_symbol(target_inst), self._host.open_position_signed_qty(target_inst)
            if rem_signed == Decimal(0):
                self._mark_exit_completed(inst_key)
                self._exit_retry_count_by_inst.pop(inst_key, None)
                self.reset_cancel_retries(sym)
                self._governance.end_safe_exit(sym)
                return None
            if completion is not ExitOrderCompletionState.CLOSED_OR_EXHAUSTED:
                return None
            self._mark_exit_completed(inst_key)
            self._governance.end_safe_exit(sym)
            if urgency is StrategyExitUrgency.FAIL_CLOSED_FORCED:
                return self._retry_fail_closed_residual(inst_key, target_inst, rem_signed)
        return None

    def on_exit_order_terminal_failure(self, cid: str, reason: str) -> None:
        """Clear in-flight exit and trigger fail-closed OCO check if uncovered position remains."""
        clean_cid = str(cid or "").strip()
        for inst_key, active_cid in list(self._active_exit_orders_by_inst.items()):
            if active_cid != clean_cid:
                continue
            self._mark_exit_completed(inst_key)
            target_inst = InstrumentId.from_str(inst_key)
            sym = _normalize_symbol(target_inst)
            self.reset_cancel_retries(sym)
            self._governance.end_safe_exit(sym)
            signed_qty = self._host.open_position_signed_qty(target_inst)
            if signed_qty != Decimal(0) and not self._host.has_open_protective_stops(target_inst):
                notify_oco_fail_closed(self._governance, symbol=sym, broker_order_id=clean_cid, pos_qty=abs(signed_qty), reason=f"SAFE_EXIT_ORDER_FAILED:{reason}:{clean_cid}")

    def _force_ttl_timeout_exit(
        self, spec: SafeExitSpec, terminal_stops: list[tuple[str, str, Decimal]], pending_cids: list[str], still_open_cids: list[str]
    ) -> None:
        for cid, _status, _qty in terminal_stops:
            self._host.remove_tracked_stop(cid, spec.instrument_id)
        unresolved = still_open_cids or pending_cids
        logger.error("Safe-exit TTL (15s) expired for %s awaiting stop cancel %s; forcing fail-closed exit", spec.symbol, unresolved)
        self._host.enter_exit_only_mode()
        current_abs_pos = abs(self._host.open_position_signed_qty(spec.instrument_id))
        exit_qty = _compute_remaining_exit_qty(current_abs_pos, spec.initial_abs_pos_qty, spec.stop_filled_qty_dec, spec.had_open_position_in_cache, spec.quantity)
        self._governance.end_safe_exit(spec.symbol)
        if exit_qty > Decimal(0):
            spec.submitted_exit_cid = self._submit_market_exit_order(spec.instrument_id, spec.exit_side, exit_qty, spec.reference_price, (f"{spec.reason_tag}_TTL_TIMEOUT", *spec.signal_tags))
        notify_oco_fail_closed(self._governance, symbol=spec.symbol, broker_order_id=unresolved[0] if unresolved else "", pos_qty=max(current_abs_pos, exit_qty), reason=f"SAFE_EXIT_TTL_TIMEOUT:{','.join(unresolved)}")

    def _process_single_ttl_expiry(self, inst_key: str) -> None:
        self._safe_exit_ttl_alert_names.pop(inst_key, None)
        if (spec := self._pending_safe_exits.get(inst_key)) is None:
            return
        pending_cids = sorted(spec.pending_stop_cids)
        terminal_stops: list[tuple[str, str, Decimal]] = []
        still_open: list[str] = []
        for cid in pending_cids:
            status_str, filled_qty = self._host.lookup_order_status(cid)
            (terminal_stops.append((cid, status_str, filled_qty)) if status_str in TERMINAL_STOP_STATUSES else still_open.append(cid))
        if terminal_stops and not still_open:
            logger.warning("Safe-exit TTL fired for %s with terminal cached stops; advancing without ENTRY_FREEZE", spec.symbol)
            for cid, status_str, filled_qty in terminal_stops:
                self.on_stop_event(cid, StopEventDisposition.STOP_FILLED if status_str == "FILLED" else StopEventDisposition.STOP_CANCELED_OR_GONE, fill_qty=filled_qty)
            return
        if (popped := self._pending_safe_exits.pop(inst_key, None)) is not None:
            self._force_ttl_timeout_exit(popped, terminal_stops, pending_cids, still_open)

    def on_ttl_expired(self, event: object = None) -> None:
        """Process Safe-Exit 15s TTL expiry, verifying cached terminal status before freezing."""
        ev_name = str(getattr(event, "name", "") or "")
        for inst_key in [k for k, a in list(self._safe_exit_ttl_alert_names.items()) if (not ev_name or a == ev_name) and k in self._pending_safe_exits]:
            self._process_single_ttl_expiry(inst_key)

    def on_position_closed(self, instrument_id: InstrumentId) -> None:
        """Clear Safe-Exit state and cancel TTL timer upon full position close."""
        inst_key, sym = str(instrument_id), _normalize_symbol(instrument_id)
        self._cancel_ttl_for(inst_key)
        self._pending_safe_exits.pop(inst_key, None)
        self._mark_exit_completed(inst_key)
        self._exit_retry_count_by_inst.pop(inst_key, None)
        self.reset_cancel_retries(sym)
        self._governance.end_safe_exit(sym)

    def is_active_for(self, instrument_id: InstrumentId) -> bool:
        """Return True if Safe-Exit Phase 1 or Phase 2 is active for `instrument_id`."""
        inst_key = str(instrument_id)
        return inst_key in self._pending_safe_exits or inst_key in self._active_exit_orders_by_inst

    def is_pending_stop_cid(self, cid: str) -> bool:
        """Return True if `cid` is an awaited Phase-1 stop cancel for any instrument."""
        clean_cid = str(cid or "").strip()
        return bool(clean_cid) and any(clean_cid in spec.pending_stop_cids for spec in self._pending_safe_exits.values())

    def is_active_exit_cid(self, cid: str) -> bool:
        """Return True if `cid` is the active Phase-2 market exit order for any instrument."""
        clean_cid = str(cid or "").strip()
        return bool(clean_cid) and clean_cid in self._active_exit_orders_by_inst.values()

    def reset_all(self) -> None:
        """Cancel all active TTL timers and reset all Safe-Exit tracking dictionaries."""
        for alert_name in list(self._safe_exit_ttl_alert_names.values()):
            self._host.cancel_ttl_timer(alert_name)
        self._safe_exit_ttl_alert_names.clear()
        self._pending_safe_exits.clear()
        self._active_exit_orders_by_inst.clear()
        self._exit_retry_count_by_inst.clear()
        self._cancel_retry_count_by_sym.clear()
        self._completed_in_submit_cids.clear()


__all__ = [
    "MAX_EMERGENCY_EXIT_RETRIES", "SAFE_EXIT_TTL_NS", "TERMINAL_STOP_STATUSES", "ExitOrderCompletionState",
    "MarketExitOrderRequest", "SafeExitHostPort", "SafeExitInitiationRequest", "SafeExitPhase",
    "SafeExitPort", "SafeExitSpec", "StopEventDisposition", "StrategyExitUrgency",
    "TwoPhaseSafeExitMachine", "normalize_external_order_claims", "notify_oco_fail_closed",
]
