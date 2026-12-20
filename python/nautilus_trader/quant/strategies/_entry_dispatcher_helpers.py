"""Helper utilities and LRC-A entry protection evaluation for `entry_dispatcher`."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Protocol

from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import ClearPolicyKind
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ExitTiming
from quant_kernel.contracts import FactOwner
from quant_kernel.contracts import HealthDetailCode
from quant_kernel.contracts import HealthFactKind
from quant_kernel.contracts import HealthFactStore
from quant_kernel.contracts import HealthFactWrite
from quant_kernel.contracts import HealthScope
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import ScopeKind

from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.control_intent import ExecutionLeaseGuardPort
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.ports import ProtectionAction
from nautilus_trader.quant.contracts.ports import ProtectionActionKind
from nautilus_trader.quant.strategies import entry_models as em
from nautilus_trader.quant.strategies.entry_models import EntryHostPort
from nautilus_trader.quant.strategies.entry_protection import EntryProtectionContext
from nautilus_trader.quant.strategies.entry_protection import EntryProtectionPhase
from nautilus_trader.quant.strategies.entry_protection import EntryProtectionProtocol
from nautilus_trader.quant.strategies.entry_protection import EntryRemainderState
from nautilus_trader.quant.strategies.entry_protection import StopCoverageState
from nautilus_trader.quant.strategies.entry_protection import UnrecoverableEscalation
from nautilus_trader.quant.strategies.safe_exit_machine import SafeExitInitiationRequest


_log = logging.getLogger(__name__)
_NS_SEC = 1_000_000_000.0
_MIN_DELAY_STOP = 0.01
_CANCEL_RETRY_NS = 5_000_000_000
_TERMINAL_ORDER_STATUSES = frozenset({"FILLED", "CANCELED", "CANCELLED", "EXPIRED", "REJECTED", "DENIED"})


class ExitRouterSubmitPort(Protocol):
    """Minimal exit router submission interface for unrecoverable entry exits."""

    def submit(self, intent: ExitIntent) -> object:
        """Submit or coalesce an `ExitIntent`."""
        ...


def _no_lot_id(_inst: InstrumentId, _cid: str) -> LotId | None:
    return None


def _no_recorded_lot(_event: object) -> LotId | None:
    return None


@dataclass(frozen=True, slots=True)
class EntryProtectionWiring:
    """LRC-A safety spine collaborators bound onto `PlanGatedEntryDispatcher`."""

    broker: BrokerId = BrokerId.ALPACA
    exit_router: ExitRouterSubmitPort | None = None
    stop_coverage_fn: Callable[[InstrumentId, Decimal], StopCoverageState] | None = None
    arm_stop_fn: Callable[[InstrumentId, Decimal, Decimal, str], object] | None = None
    resolve_lot_fn: Callable[[InstrumentId, str], LotId | None] = _no_lot_id
    record_entry_fill_fn: Callable[[object], LotId | None] = _no_recorded_lot
    lease_guard: ExecutionLeaseGuardPort | None = None
    pinned_fence_epoch: int | None = None
    fact_store: HealthFactStore | None = None
    pending_stop_price_fn: Callable[[str], Decimal | None] | None = None
    clear_pending_stop_fn: Callable[[str], None] | None = None
    is_stop_confirmed_fn: Callable[[InstrumentId, str], bool] | None = None
    cancel_symbol_entries_fn: Callable[[str], None] | None = None
    is_safe_exit_active_fn: Callable[[InstrumentId], bool] | None = None
    should_submit_stop_fn: Callable[[], bool] | None = None
    is_arm_transition_pending_fn: Callable[[InstrumentId], bool] | None = None
    has_live_exposure_fn: Callable[[InstrumentId], bool] | None = None


@dataclass
class TrackedEntryRecord:
    """Single-ownership FSM state for an active or partially filled entry order."""

    cid: str
    inst: InstrumentId
    bar_seq: int
    target_qty: Decimal
    filled_qty: Decimal = Decimal(0)
    fill_events_qty: Decimal = Decimal(0)
    canceling: bool = False
    lot_id: LotId | None = None
    remainder_terminal: bool = False
    stop_price_hint: Decimal | None = None
    initial_pos_qty: Decimal = Decimal(0)
    first_fill_ns: int = 0
    last_fill_px: float | None = None
    last_fill_ts_ns: int = 0
    phase: EntryProtectionPhase = EntryProtectionPhase.WORKING_UNFILLED
    cancel_sent_ns: int = 0
    armed_stop_cid: str | None = None
    stop_rejected: bool = False
    unrecoverable_fact_raised: bool = False
    exit_dispatched: bool = False
    flat_closed: bool = False


@dataclass(frozen=True, slots=True)
class RetiredEntryMeta:
    """Bounded tombstone preserving stop & fill metadata for out-of-order late fills."""

    cid: str
    inst: InstrumentId
    bar_seq: int
    target_qty: Decimal
    initial_pos_qty: Decimal
    stop_price_hint: Decimal | None
    lot_id: LotId | None
    filled_qty: Decimal = Decimal(0)
    fill_events_qty: Decimal = Decimal(0)


@dataclass(frozen=True, slots=True)
class EntryFillUpdate:
    """Normalized fill event payload consumed by `EntryProtectionCoordinator.on_fill`."""

    cid: str
    fill_qty: Decimal
    is_full: bool
    event_ts_ns: int = 0
    fill_price: float | None = None
    stop_price_hint: Decimal | None = None


@dataclass(frozen=True, slots=True)
class EntryCancelRejectEvent:
    """Normalized cancel-rejection payload for entry buy orders."""

    cid: str
    reason: str
    order_status: str = ""
    filled_qty: Decimal = Decimal(0)
    event_ts_ns: int = 0


def bar_ts_ns(bar: object) -> int:
    """Return nanosecond event/init timestamp of `bar`."""
    ev = int(getattr(bar, "ts_event", 0) or 0)
    return ev if ev > 0 else int(getattr(bar, "ts_init", 0) or 0)


def inst_symbol(inst: InstrumentId) -> str:
    """Normalize `AAPL.ALPACA` -> `AAPL`."""
    return str(inst).strip().upper().split(".", 1)[0]


def positive_float(raw: object) -> float | None:
    """Return finite positive float or `None`."""
    if not isinstance(raw, (int, float, str, Decimal)) or isinstance(raw, bool):
        return None
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    return v if (math.isfinite(v) and v > 0.0) else None


def valid_until_ns(env: PlanRiskEnvelope | None) -> int:
    """Return `PlanRiskEnvelope.valid_until` in UTC nanoseconds."""
    vu = getattr(env, "valid_until", None) if env is not None else None
    if isinstance(vu, datetime):
        return int((vu if vu.tzinfo is not None else vu.replace(tzinfo=UTC)).timestamp() * _NS_SEC)
    return int(vu) if isinstance(vu, (int, float)) else 0


def order_leaves_qty(obj: object) -> tuple[bool, Decimal]:
    """Extract `(has_leaves_info, remaining_leaves_qty)` from an order snapshot."""
    raw_l, raw_q, raw_f = getattr(obj, "leaves_qty", None), getattr(obj, "quantity", None), getattr(obj, "filled_qty", None)
    tot = Decimal(str(raw_q)) if raw_q is not None else Decimal(0)
    fld = Decimal(str(raw_f)) if raw_f is not None else Decimal(0)
    if raw_l is not None:
        v = raw_l.as_decimal() if hasattr(raw_l, "as_decimal") else raw_l
        return True, Decimal(str(v if v is not None else 0))
    if tot > Decimal(0):
        return True, max(Decimal(0), tot - fld)
    return (fld > Decimal(0)), Decimal(0)


def order_filled_qty(obj: object | None) -> Decimal:
    """Extract non-negative Decimal `filled_qty` from an order snapshot."""
    if obj is None or (raw_f := getattr(obj, "filled_qty", None)) is None:
        return Decimal(0)
    try:
        v = raw_f.as_decimal() if hasattr(raw_f, "as_decimal") else raw_f
        return max(Decimal(0), Decimal(str(v if v is not None else 0)))
    except Exception:
        return Decimal(0)


def order_status_name(obj: object) -> str:
    """Return normalized uppercase order status token."""
    st = getattr(obj, "status", None)
    raw = st.name if hasattr(st, "name") else (str(st) if st is not None else "")
    return raw.strip().upper().split(".")[-1]


def root_client_order_id(cid: str) -> str:
    """Strip TWAP child `-E*` suffix to recover parent client order id."""
    return cid.rsplit("-E", 1)[0] if "-E" in cid else cid


def reanchor_delayed_entry(req: em.PlanGatedEntryRequest, px: float) -> em.PlanGatedEntryRequest:
    """Reanchor delayed entry limit & stop price around fresh market price."""
    if px <= 0.0:
        return req
    spx = req.stop_loss_price
    if spx is not None and spx > 0.0:
        d = abs(float(req.reference_price) - float(spx))
        spx = em.format_entry_stop_price(max(_MIN_DELAY_STOP, px - d) if req.order_side == OrderSide.BUY else (px + d))
    return replace(req, reference_price=px, limit_price=px, stop_loss_price=spx)


@dataclass(frozen=True, slots=True)
class EntryProtectionEvalInput:
    """Bundled inputs for `evaluate_record_protection` (`<= 5` params)."""

    rec: TrackedEntryRecord
    first_fill_ns: int
    now_ns: int
    issued_session: date
    environment: Environment


@dataclass(frozen=True, slots=True)
class _ResolvedLot:
    lot_id: LotId
    is_real: bool


def _is_order_obj_terminal(obj: object) -> bool:
    if order_status_name(obj) in _TERMINAL_ORDER_STATUSES:
        return True
    if (raw_leaves := getattr(obj, "leaves_qty", None)) is None:
        return False
    try:
        lv = raw_leaves.as_decimal() if hasattr(raw_leaves, "as_decimal") else Decimal(str(raw_leaves))
        return lv <= Decimal(0)
    except Exception:
        return False


def _has_open_entry_order(host: EntryHostPort, inst: InstrumentId) -> bool:
    if not hasattr(host, "list_open_entry_orders"):
        return False
    return any(not _is_order_obj_terminal(o) for o in host.list_open_entry_orders(inst))


def _pending_or_open(rec: TrackedEntryRecord) -> EntryRemainderState:
    return EntryRemainderState.CANCEL_PENDING if rec.canceling else EntryRemainderState.OPEN


def _resolve_remainder_state(host: EntryHostPort, rec: TrackedEntryRecord) -> EntryRemainderState:
    if _has_open_entry_order(host, rec.inst):
        return _pending_or_open(rec)
    if rec.remainder_terminal:
        return EntryRemainderState.NONE
    obj = host.lookup_order(rec.cid) if hasattr(host, "lookup_order") else None
    if obj is not None:
        return EntryRemainderState.NONE if _is_order_obj_terminal(obj) else _pending_or_open(rec)
    if rec.target_qty > Decimal(0) and rec.filled_qty >= rec.target_qty:
        return EntryRemainderState.NONE
    return _pending_or_open(rec)


def _resolve_stop_coverage(rec: TrackedEntryRecord, wiring: EntryProtectionWiring | None) -> StopCoverageState:
    if rec.stop_rejected:
        return StopCoverageState.REJECTED
    if wiring is not None and wiring.stop_coverage_fn is not None:
        return wiring.stop_coverage_fn(rec.inst, rec.initial_pos_qty + rec.filled_qty)
    return StopCoverageState.UNARMED


def _is_stop_confirmed(rec: TrackedEntryRecord, wiring: EntryProtectionWiring | None) -> bool:
    if wiring is None or wiring.is_stop_confirmed_fn is None:
        return True
    return bool(wiring.is_stop_confirmed_fn(rec.inst, rec.armed_stop_cid or ""))


def _is_safe_exit_active(inst: InstrumentId, wiring: EntryProtectionWiring | None) -> bool:
    return bool(wiring is not None and wiring.is_safe_exit_active_fn is not None and wiring.is_safe_exit_active_fn(inst))


def _is_arm_transition_pending(inst: InstrumentId, wiring: EntryProtectionWiring | None) -> bool:
    return bool(
        wiring is not None
        and wiring.is_arm_transition_pending_fn is not None
        and wiring.is_arm_transition_pending_fn(inst)
    )


def _has_live_exposure(inst: InstrumentId, wiring: EntryProtectionWiring | None) -> bool:
    if wiring is None or wiring.has_live_exposure_fn is None:
        return True
    return bool(wiring.has_live_exposure_fn(inst))


def _resolve_target_stop_price(host: EntryHostPort, rec: TrackedEntryRecord, wiring: EntryProtectionWiring | None) -> Decimal:
    candidates: list[object] = []
    if wiring is not None and wiring.pending_stop_price_fn is not None:
        candidates.append(wiring.pending_stop_price_fn(rec.cid))
    candidates.extend((rec.stop_price_hint, host.confirmed_stop_price()))
    env = getattr(host.stop_ratchet_config(), "plan_risk_envelope", None)
    if env is not None:
        candidates.append(getattr(env, "initial_stop_price", None))
    for raw in candidates:
        if (val := positive_float(raw)) is not None:
            return Decimal(str(val))
    return Decimal(0)


def _resolve_protection_lot_id(rec: TrackedEntryRecord, wiring: EntryProtectionWiring | None) -> LotId | None:
    if rec.lot_id is not None:
        return rec.lot_id
    if wiring is not None and (resolved := wiring.resolve_lot_fn(rec.inst, rec.cid)) is not None:
        rec.lot_id = resolved
        return resolved
    return None


def _raise_unrecoverable_fact_once(inp: EntryProtectionEvalInput, wiring: EntryProtectionWiring | None) -> None:
    if inp.rec.unrecoverable_fact_raised or wiring is None or wiring.fact_store is None:
        return
    inp.rec.unrecoverable_fact_raised = True
    wiring.fact_store.raise_fact(
        HealthFactWrite(
            kind=HealthFactKind.EXIT_EXECUTION_FAILED,
            scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=inst_symbol(inp.rec.inst)),
            owner=FactOwner.NAUTILUS_EXIT,
            detail=HealthDetailCode.STOP_QTY_OR_PRICE_DEFICIT,
            clear_policy=ClearPolicyKind.HUMAN_ACK,
            observed_session=inp.issued_session,
            observed_at_ns=inp.now_ns,
        )
    )


def _dispatch_cancel_cascade(
    host: EntryHostPort,
    rec: TrackedEntryRecord,
    wiring: EntryProtectionWiring | None,
    now_ns: int,
) -> None:
    rec.canceling = True
    if now_ns > 0:
        rec.cancel_sent_ns = now_ns
    if rec.phase not in (EntryProtectionPhase.UNRECOVERABLE_WAIT_CANCEL, EntryProtectionPhase.UNRECOVERABLE_EXIT_DISPATCHED):
        rec.phase = EntryProtectionPhase.CANCELING_REMAINDER
    host.dispatch_cancel_order(rec.cid)
    if hasattr(host, "list_open_entry_orders"):
        for o in host.list_open_entry_orders(rec.inst):
            host.dispatch_cancel_order(o)
    if wiring is not None and wiring.cancel_symbol_entries_fn is not None:
        if sym := inst_symbol(rec.inst):
            wiring.cancel_symbol_entries_fn(sym)


def _dispatch_unrecoverable_exit(
    host: EntryHostPort,
    rec: TrackedEntryRecord,
    intent: ExitIntent,
    wiring: EntryProtectionWiring | None,
    *,
    has_real_lot: bool,
) -> None:
    if rec.exit_dispatched or _is_safe_exit_active(rec.inst, wiring):
        rec.exit_dispatched = True
        rec.phase = EntryProtectionPhase.UNRECOVERABLE_EXIT_DISPATCHED
        return
    rec.exit_dispatched = True
    rec.phase = EntryProtectionPhase.UNRECOVERABLE_EXIT_DISPATCHED
    if has_real_lot and wiring is not None and wiring.exit_router is not None:
        wiring.exit_router.submit(intent)
        return
    policy_side = host.entry_policy().plan_side
    exit_side = OrderSide.SELL if policy_side.name == "LONG" else OrderSide.BUY
    snap = host.snapshot_cache_prices(rec.inst)
    ref_px = float(snap.last_trade_px or snap.best_cache_bar_close or snap.pref_book_px or 0.0)
    host.forward_delayed_exit(
        SafeExitInitiationRequest(
            instrument_id=rec.inst,
            exit_side=exit_side,
            quantity=rec.filled_qty,
            reference_price=ref_px,
            reason_tag="PROTECTIVE_COVERAGE_UNRECOVERABLE",
            signal_tags=("STOP_LOSS", "PROTECTIVE_STOP"),
            open_stop_cids=(),
        ),
        ref_px,
    )


def _handle_arm_failure(
    host: EntryHostPort,
    inp: EntryProtectionEvalInput,
    wiring: EntryProtectionWiring | None,
    lot: _ResolvedLot,
) -> None:
    rec = inp.rec
    rec.stop_rejected = True
    _raise_unrecoverable_fact_once(inp, wiring)
    if _resolve_remainder_state(host, rec) != EntryRemainderState.NONE:
        rec.phase = EntryProtectionPhase.UNRECOVERABLE_WAIT_CANCEL
        if not rec.canceling:
            _dispatch_cancel_cascade(host, rec, wiring, inp.now_ns)
        return
    broker = wiring.broker if wiring is not None else BrokerId.ALPACA
    intent = ExitIntent(
        lot=lot.lot_id,
        position_key=PositionKey(broker=broker, environment=inp.environment, symbol=inst_symbol(rec.inst)),
        requested_qty=rec.filled_qty,
        reason=ExitReason.PROTECTIVE_COVERAGE_UNRECOVERABLE,
        timing=ExitTiming.NOW_IF_RTH_ELSE_NEXT_OPEN,
        issued_session=inp.issued_session,
        issued_at_ns=inp.now_ns,
    )
    _dispatch_unrecoverable_exit(host, rec, intent, wiring, has_real_lot=lot.is_real)


def build_tracked_entry_record(
    spec: em.LimitEntryBuildSpec,
    cid: str,
    out: em.EntrySubmitOutcome,
    meta: tuple[int, Decimal, Decimal, LotId | None, int],
) -> TrackedEntryRecord:
    """Construct `TrackedEntryRecord` from submission outcome (`<= 5` params, low CC)."""
    bar_seq, tq, init_pos, lot_id, eff_ts = meta
    is_imm = out.status is em.EntrySubmissionStatus.IMMEDIATE_PARTIAL_OR_FULL and out.filled_qty > Decimal(0)
    stop_hint = Decimal(str(spx)) if (spx := positive_float(spec.stop_loss_price)) is not None else None
    rec = TrackedEntryRecord(
        cid=cid, inst=spec.instrument_id, bar_seq=bar_seq, target_qty=tq,
        lot_id=lot_id, stop_price_hint=stop_hint, initial_pos_qty=init_pos,
    )
    if is_imm:
        rec.filled_qty = out.filled_qty
        rec.fill_events_qty = out.filled_qty
        rec.remainder_terminal = tq > Decimal(0) and out.filled_qty >= tq
        rec.first_fill_ns = eff_ts
        rec.last_fill_px = out.avg_fill_px
        rec.last_fill_ts_ns = eff_ts
        rec.phase = EntryProtectionPhase.PARTIAL_OPEN
    return rec


def _is_exit_already_initiated(arm_res: object, inst: InstrumentId, wiring: EntryProtectionWiring) -> bool:
    return (isinstance(arm_res, str) and arm_res.startswith("EXIT_ROUTER:")) or _is_safe_exit_active(inst, wiring)


def _is_arm_accepted_or_pending(arm_res: object, rec: TrackedEntryRecord, wiring: EntryProtectionWiring) -> bool:
    if _resolve_stop_coverage(rec, wiring) == StopCoverageState.ARMED:
        return True
    return isinstance(arm_res, str) and bool(arm_res) and _is_arm_transition_pending(rec.inst, wiring)


def _invoke_arm_stop_fn(rec: TrackedEntryRecord, stop_px: Decimal, wiring: EntryProtectionWiring) -> object:
    try:
        return wiring.arm_stop_fn(rec.inst, rec.filled_qty, stop_px, rec.cid)  # type: ignore[misc]
    except Exception as exc:
        _log.error("arm_stop_fn failed for %s (%s): %s", rec.inst, rec.cid, exc)
        return None


def _execute_arm_action(
    host: EntryHostPort,
    inp: EntryProtectionEvalInput,
    stop_px: Decimal,
    wiring: EntryProtectionWiring | None,
    lot: _ResolvedLot,
) -> None:
    rec = inp.rec
    if wiring is None or wiring.arm_stop_fn is None:
        host.sync_stop_on_immediate_fill(rec.cid, rec.filled_qty, rec.last_fill_px, rec.last_fill_ts_ns or inp.now_ns)
        return
    arm_res = _invoke_arm_stop_fn(rec, stop_px, wiring)
    if _is_exit_already_initiated(arm_res, rec.inst, wiring):
        rec.exit_dispatched = True
        rec.phase = EntryProtectionPhase.UNRECOVERABLE_EXIT_DISPATCHED
        _raise_unrecoverable_fact_once(inp, wiring)
        return
    if arm_res is None and not _has_live_exposure(rec.inst, wiring):
        rec.exit_dispatched = True
        rec.flat_closed = True
        rec.phase = EntryProtectionPhase.UNRECOVERABLE_EXIT_DISPATCHED
        return
    if _is_arm_accepted_or_pending(arm_res, rec, wiring):
        rec.armed_stop_cid = arm_res if (isinstance(arm_res, str) and arm_res) else rec.armed_stop_cid
        rec.phase = EntryProtectionPhase.ARMING_PENDING_ACK
        return
    _handle_arm_failure(host, inp, wiring, lot)


def _build_protection_ctx(
    host: EntryHostPort,
    inp: EntryProtectionEvalInput,
    wiring: EntryProtectionWiring | None,
    rem_state: EntryRemainderState,
    lot: _ResolvedLot,
) -> EntryProtectionContext:
    rec = inp.rec
    broker = wiring.broker if wiring is not None else BrokerId.ALPACA
    return EntryProtectionContext(
        lot=lot.lot_id,
        position_key=PositionKey(broker=broker, environment=inp.environment, symbol=inst_symbol(rec.inst)),
        filled_qty=rec.filled_qty,
        stop_price=_resolve_target_stop_price(host, rec, wiring),
        first_fill_ns=rec.first_fill_ns or inp.first_fill_ns or inp.now_ns,
        now_ns=inp.now_ns,
        issued_session=inp.issued_session,
        stop_state=_resolve_stop_coverage(rec, wiring),
        remainder_state=rem_state,
    )


def _execute_plan_actions(
    host: EntryHostPort,
    inp: EntryProtectionEvalInput,
    actions: tuple[ProtectionAction, ...],
    wiring: EntryProtectionWiring | None,
    lot: _ResolvedLot,
) -> None:
    for act in actions:
        if act.kind == ProtectionActionKind.CANCEL_REMAINING_ENTRY and not inp.rec.canceling:
            _dispatch_cancel_cascade(host, inp.rec, wiring, inp.now_ns)
        elif act.kind == ProtectionActionKind.ARM_STOP and act.stop_price is not None:
            _execute_arm_action(host, inp, act.stop_price, wiring, lot)


def _maybe_retry_stale_cancel(
    host: EntryHostPort,
    inp: EntryProtectionEvalInput,
    rem_state: EntryRemainderState,
    wiring: EntryProtectionWiring | None,
) -> None:
    rec = inp.rec
    if rem_state == EntryRemainderState.CANCEL_PENDING and rec.cancel_sent_ns > 0 and (inp.now_ns - rec.cancel_sent_ns) >= _CANCEL_RETRY_NS:
        _dispatch_cancel_cascade(host, rec, wiring, inp.now_ns)


def _stops_disabled(wiring: EntryProtectionWiring | None) -> bool:
    return bool(wiring is not None and wiring.should_submit_stop_fn is not None and not wiring.should_submit_stop_fn())


def _should_skip_protection_eval(rec: TrackedEntryRecord, wiring: EntryProtectionWiring | None) -> bool:
    if rec.filled_qty <= Decimal(0) or _stops_disabled(wiring):
        return True
    if rec.exit_dispatched or rec.phase is EntryProtectionPhase.UNRECOVERABLE_EXIT_DISPATCHED:
        return True
    if _is_safe_exit_active(rec.inst, wiring):
        return True
    return rec.phase is EntryProtectionPhase.ARMING_PENDING_ACK and _is_arm_transition_pending(rec.inst, wiring)


def evaluate_record_protection(
    host: EntryHostPort,
    protocol: EntryProtectionProtocol,
    inp: EntryProtectionEvalInput,
    wiring: EntryProtectionWiring | None,
) -> list[ProtectionAction]:
    """Evaluate `EntryProtectionProtocol`, execute cancel/arm/unrecoverable-exit, and return actions."""
    rec = inp.rec
    if _should_skip_protection_eval(rec, wiring):
        return []
    rem_state = _resolve_remainder_state(host, rec)
    _maybe_retry_stale_cancel(host, inp, rem_state, wiring)
    real_lot = _resolve_protection_lot_id(rec, wiring)
    lot = _ResolvedLot(real_lot if real_lot is not None else LotId(f"missing-lot:{rec.cid}"), real_lot is not None)
    plan = protocol.plan_actions(_build_protection_ctx(host, inp, wiring, rem_state, lot))
    if plan.unrecoverable_escalation is not UnrecoverableEscalation.NONE:
        _raise_unrecoverable_fact_once(inp, wiring)
        if plan.unrecoverable_escalation is UnrecoverableEscalation.CANCEL_FIRST_AWAIT_TERMINAL:
            rec.phase = EntryProtectionPhase.UNRECOVERABLE_WAIT_CANCEL
    _execute_plan_actions(host, inp, plan.actions, wiring, lot)
    if plan.unrecoverable_exit is not None:
        _dispatch_unrecoverable_exit(host, rec, plan.unrecoverable_exit, wiring, has_real_lot=lot.is_real)
    return list(plan.actions)
