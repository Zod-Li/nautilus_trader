"""LRC-A protection-coverage gap and unrecoverable-exit helpers for `ProtectiveStopLifecycleManager`."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Protocol
from zoneinfo import ZoneInfo

from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import HealthFactStore
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PositionKey

from nautilus_trader.model import Bar
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.control_intent import ExecutionLeaseGuardPort
from nautilus_trader.quant.contracts.execution_seams import StrategyGovernancePort
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.position_book import LotView
from nautilus_trader.quant.strategies import protective_stop_models as _m
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryProtectionWiring
from nautilus_trader.quant.strategies._spine_exit_dispatch import BoundSpineExitSpec
from nautilus_trader.quant.strategies._spine_exit_dispatch import allocate_fifo_lot_views
from nautilus_trader.quant.strategies._spine_exit_dispatch import dispatch_bound_spine_exit
from nautilus_trader.quant.strategies._spine_exit_dispatch import emit_protection_coverage_gap
from nautilus_trader.quant.strategies._spine_exit_dispatch import map_reason_tag_to_exit_reason
from nautilus_trader.quant.strategies._spine_exit_dispatch import raise_missing_lot_exit_failed_fact
from nautilus_trader.quant.strategies._spine_exit_dispatch import resolve_spine_lot_targets
from nautilus_trader.quant.strategies._spine_exit_dispatch import resolve_spine_session_and_ns
from nautilus_trader.quant.strategies._spine_exit_dispatch import submit_spine_exit_intents
from nautilus_trader.quant.strategies.entry_protection import StopCoverageState
from nautilus_trader.quant.strategies.protective_stop_models import EntryFillStopSyncRequest


_ET_ZONE = ZoneInfo("America/New_York")
_CONFIRMED_STOP_STATUSES = frozenset({"ACCEPTED", "TRIGGERED", "STOPPED", "PARTIALLY_FILLED", "PENDING_UPDATE"})


class ExitRouterSubmitPort(Protocol):
    """Minimal exit router submission contract."""

    def submit(self, intent: ExitIntent) -> object:
        """Submit or coalesce an `ExitIntent`."""
        ...


def _no_resolved_lot(_inst: InstrumentId, _cid: str) -> LotId | None:
    return None


def _no_resolved_lots(_inst: InstrumentId, _cid: str) -> tuple[LotId, ...]:
    return ()


def _no_resolved_lot_views(_inst: InstrumentId, _cid: str) -> tuple[LotView, ...]:
    return ()


def _no_recorded_lot(_event: object) -> LotId | None:
    return None


@dataclass(frozen=True, slots=True)
class ProtectiveCoverageSpineBindings:
    """LRC-A safety spine bindings attached to `ProtectiveStopLifecycleManager`."""

    fact_store: HealthFactStore
    exit_router: ExitRouterSubmitPort
    position_key: PositionKey
    lot_id: LotId | None = None
    resolve_lot_fn: Callable[[InstrumentId, str], LotId | None] = _no_resolved_lot
    lease_guard: ExecutionLeaseGuardPort | None = None
    pinned_fence_epoch: int | None = None
    resolve_lots_fn: Callable[[InstrumentId, str], tuple[LotId, ...]] = _no_resolved_lots
    resolve_lot_views_fn: Callable[[InstrumentId, str], tuple[LotView, ...]] = _no_resolved_lot_views
    now_instant_fn: Callable[[], SessionInstant] | None = None


@dataclass(frozen=True, slots=True)
class StrategySafetySpineBindings:
    """Complete LRC-A safety spine bundle attached to `BaseArchetypeStrategy`."""

    fact_store: HealthFactStore
    exit_router: ExitRouterSubmitPort
    position_key: PositionKey
    lot_id: LotId | None = None
    environment: Environment = Environment.PAPER
    broker: BrokerId = BrokerId.ALPACA
    resolve_lot_fn: Callable[[InstrumentId, str], LotId | None] = _no_resolved_lot
    record_entry_fill_fn: Callable[[object], LotId | None] = _no_recorded_lot
    ratchet_lot_stop_fn: Callable[[InstrumentId, Decimal], None] | None = None
    lease_guard: ExecutionLeaseGuardPort | None = None
    pinned_fence_epoch: int | None = None
    resolve_lots_fn: Callable[[InstrumentId, str], tuple[LotId, ...]] = _no_resolved_lots
    resolve_lot_views_fn: Callable[[InstrumentId, str], tuple[LotView, ...]] = _no_resolved_lot_views
    now_instant_fn: Callable[[], SessionInstant] | None = None


@dataclass(frozen=True, slots=True)
class OcoFailClosedReasons:
    """Reason pair passed to fail-closed OCO alert/exit handlers."""

    exit_reason: str
    suppressed_reason: str


@dataclass(frozen=True, slots=True)
class StopModifyAckCommit:
    """Committed stop-modify ack payload (`<= 5` params in `_commit_updated_stop`)."""

    committed_qty: Decimal
    committed_px: Decimal
    outcome: _m.StopModifyAckOutcome


@dataclass(frozen=True, slots=True)
class StopFinishUpdatePayload:
    """Resolved update payload passed to `_finish_updated_stop`."""

    effective_qty: Decimal
    effective_px: float
    outcome: _m.StopModifyAckOutcome


@dataclass(frozen=True, slots=True)
class LiveModifyRejectContext:
    """Bundled rejection context for `_handle_live_modify_rejection` (`<= 5` params)."""

    has_prior: bool
    attempted_px: float
    reason_l: str


class _StopRegistryPort(Protocol):
    """Minimal registry view required to evaluate protective stop coverage."""

    def active_covered_qty(self, instrument_id: str) -> Decimal:
        ...


class StopManagerSpinePort(Protocol):
    """Minimal protective stop manager surface bound to the LRC-A safety spine."""

    @property
    def registry(self) -> _StopRegistryPort:
        ...

    def bind_coverage_spine(self, bindings: ProtectiveCoverageSpineBindings) -> None:
        ...

    def get_open_protective_stop_orders(self, instrument_id: InstrumentId | None = None) -> tuple[object, ...]:
        ...

    def on_entry_fill(self, request: EntryFillStopSyncRequest) -> str | None:
        ...


class EntryDispatcherSpinePort(Protocol):
    """Minimal entry dispatcher surface bound to the LRC-A safety spine."""

    def bind_safety_spine(self, wiring: EntryProtectionWiring) -> None:
        ...

    def evaluate_entry_protection(
        self,
        now_ns: int,
        issued_session: date,
        environment: Environment = Environment.PAPER,
    ) -> object:
        ...


class _SafetySpineStrategyHost(Protocol):
    _safety_spine_env: Environment

    def current_clock_ns(self) -> int:
        ...


@dataclass(frozen=True, slots=True)
class _LocalStopProtectionCallbacks:
    coverage_fn: Callable[[InstrumentId, Decimal], StopCoverageState]
    arm_fn: Callable[[InstrumentId, Decimal, Decimal, str], object]
    pending_stop_price_fn: Callable[[str], Decimal | None]
    is_stop_confirmed_fn: Callable[[InstrumentId, str], bool]
    is_safe_exit_active_fn: Callable[[InstrumentId], bool]
    is_arm_transition_pending_fn: Callable[[InstrumentId], bool]
    has_live_exposure_fn: Callable[[InstrumentId], bool]
    clear_pending_stop_fn: Callable[[str], None] | None


def _refresh_existing_pending_spec(
    stop_manager: StopManagerSpinePort,
    inst: InstrumentId,
    spec: _m.PendingEntryStopSpec,
    stop_px: Decimal,
) -> _m.PendingEntryStopSpec:
    open_stops = stop_manager.get_open_protective_stop_orders(inst)
    work_fn = getattr(stop_manager.registry, "working_covered_qty", None)
    working_cov = work_fn(open_stops) if (open_stops and callable(work_fn)) else Decimal(0)
    eff_covered = max(Decimal(0), working_cov - spec.initial_pos_qty_dec)
    spec.covered_qty_dec = min(spec.covered_qty_dec, eff_covered)
    if spec.stop_loss_price <= 0.0 and stop_px > Decimal(0):
        spec.stop_loss_price = float(stop_px)
    return spec


def _register_pending_spec(stop_manager: StopManagerSpinePort, cid: str, spec: _m.PendingEntryStopSpec) -> None:
    reg_fn = getattr(stop_manager, "register_pending_entry_stop", None)
    if callable(reg_fn):
        reg_fn(cid, spec)
    else:
        stop_manager.registry.register_pending_entry_stop(cid, spec)  # type: ignore[attr-defined]


def _ensure_pending_entry_spec(
    strategy: _SafetySpineStrategyHost,
    stop_manager: StopManagerSpinePort,
    entry_dispatcher: EntryDispatcherSpinePort,
    inst: InstrumentId,
    qty_px_cid: tuple[Decimal, Decimal, str],
) -> _m.PendingEntryStopSpec | None:
    qty, stop_px, cid = qty_px_cid
    found = stop_manager.registry.lookup_pending_entry_stop(cid)  # type: ignore[attr-defined]
    if found is not None:
        return _refresh_existing_pending_spec(stop_manager, inst, found[1], stop_px)
    if stop_px <= Decimal(0) or qty <= Decimal(0):
        return None
    plan_side_fn = getattr(strategy, "plan_side", None)
    side = OrderSide.BUY if (not callable(plan_side_fn) or plan_side_fn() == PlanSide.LONG) else OrderSide.SELL
    init_fn = getattr(entry_dispatcher, "initial_pos_qty_for", None)
    init_pos = init_fn(cid) if callable(init_fn) else Decimal(0)
    spec = _m.PendingEntryStopSpec(
        instrument_id=inst,
        entry_side=side,
        target_qty_dec=qty,
        stop_loss_price=float(stop_px),
        parent_entry_cid=cid,
        initial_pos_qty_dec=init_pos,
    )
    _register_pending_spec(stop_manager, cid, spec)
    return spec


def _make_arm_stop_callback(
    strategy: _SafetySpineStrategyHost,
    stop_manager: StopManagerSpinePort,
    entry_dispatcher: EntryDispatcherSpinePort,
) -> Callable[[InstrumentId, Decimal, Decimal, str], object]:
    def _arm(inst: InstrumentId, qty: Decimal, stop_px: Decimal, cid: str) -> object:
        spec = _ensure_pending_entry_spec(strategy, stop_manager, entry_dispatcher, inst, (qty, stop_px, cid))
        if spec is None:
            return None
        delta_qty = max(Decimal(0), qty - spec.covered_qty_dec) if spec.covered_qty_dec > Decimal(0) else qty
        ctx_fn = getattr(entry_dispatcher, "last_fill_context", None)
        last_px, last_ts = ctx_fn(cid) if callable(ctx_fn) else (None, 0)
        return stop_manager.on_entry_fill(
            EntryFillStopSyncRequest(
                fill_cid=cid,
                fill_qty=delta_qty if delta_qty > Decimal(0) else qty,
                fill_price=last_px,
                fill_ts_ns=last_ts if last_ts > 0 else strategy.current_clock_ns(),
                completeness=_m.FillCompleteness.FULL,
            )
        )

    return _arm


def _build_local_stop_callbacks(
    strategy: _SafetySpineStrategyHost,
    stop_manager: StopManagerSpinePort,
    entry_dispatcher: EntryDispatcherSpinePort,
) -> _LocalStopProtectionCallbacks:
    def _coverage(inst: InstrumentId, required_qty: Decimal) -> StopCoverageState:
        open_stops = stop_manager.get_open_protective_stop_orders(inst)
        if not open_stops:
            return StopCoverageState.UNARMED
        work_fn = getattr(stop_manager.registry, "working_covered_qty", None)
        covered = work_fn(open_stops) if callable(work_fn) else stop_manager.registry.active_covered_qty(str(inst))
        return StopCoverageState.ARMED if covered >= required_qty else StopCoverageState.UNARMED

    def _is_transition_pending(inst: InstrumentId) -> bool:
        pending_fn = getattr(stop_manager.registry, "has_pending_coverage_transition", None)
        return bool(callable(pending_fn) and pending_fn(str(inst)))

    def _is_stop_confirmed(inst: InstrumentId, _stop_cid: str) -> bool:
        if _is_transition_pending(inst):
            return False
        open_stops = stop_manager.get_open_protective_stop_orders(inst)
        if not open_stops:
            return False
        acc_fn = getattr(stop_manager.registry, "is_order_accepted", None)
        return all(
            (bool(ocid := _m.order_cid(o)) and callable(acc_fn) and acc_fn(ocid))
            or (_m.normalize_order_status(o) in _CONFIRMED_STOP_STATUSES)
            for o in open_stops
        )

    def _pending_stop_px(cid: str) -> Decimal | None:
        found = stop_manager.registry.lookup_pending_entry_stop(cid)  # type: ignore[attr-defined]
        px = Decimal(str(found[1].stop_loss_price)) if found is not None else Decimal(0)
        return px if px > Decimal(0) else None

    def _is_safe_exit_active(inst: InstrumentId) -> bool:
        any_fn = getattr(stop_manager, "is_any_exit_active", None)
        if callable(any_fn) and any_fn(inst):
            return True
        se = getattr(strategy, "_safe_exit_machine", None)
        return bool(se is not None and se.is_active_for(inst))

    def _has_live_exposure(inst: InstrumentId) -> bool:
        cur_fn, fil_fn = getattr(strategy, "current_position_qty", None), getattr(strategy, "entry_filled_qty", None)
        if not callable(cur_fn) and not callable(fil_fn):
            return True
        return (callable(cur_fn) and float(cur_fn(inst) or 0.0) > 0.0) or (callable(fil_fn) and fil_fn(inst) > Decimal(0))

    return _LocalStopProtectionCallbacks(
        coverage_fn=_coverage,
        arm_fn=_make_arm_stop_callback(strategy, stop_manager, entry_dispatcher),
        pending_stop_price_fn=_pending_stop_px,
        is_stop_confirmed_fn=_is_stop_confirmed,
        is_safe_exit_active_fn=_is_safe_exit_active,
        is_arm_transition_pending_fn=_is_transition_pending,
        has_live_exposure_fn=_has_live_exposure,
        clear_pending_stop_fn=getattr(stop_manager, "clear_pending_entry_stop", None),
    )


def bind_default_local_entry_protection(
    strategy: _SafetySpineStrategyHost,
    stop_manager: StopManagerSpinePort,
    entry_dispatcher: EntryDispatcherSpinePort,
    governance: StrategyGovernancePort | None = None,
) -> None:
    """Bind real `stop_manager` coverage & arming by default at strategy construction."""
    _ = governance
    cb = _build_local_stop_callbacks(strategy, stop_manager, entry_dispatcher)
    should_fn = getattr(strategy, "should_submit_protective_stop", None)
    entry_dispatcher.bind_safety_spine(
        EntryProtectionWiring(
            stop_coverage_fn=cb.coverage_fn,
            arm_stop_fn=cb.arm_fn,
            pending_stop_price_fn=cb.pending_stop_price_fn,
            clear_pending_stop_fn=cb.clear_pending_stop_fn,
            is_stop_confirmed_fn=cb.is_stop_confirmed_fn,
            is_safe_exit_active_fn=cb.is_safe_exit_active_fn,
            should_submit_stop_fn=should_fn if callable(should_fn) else None,
            is_arm_transition_pending_fn=cb.is_arm_transition_pending_fn,
            has_live_exposure_fn=cb.has_live_exposure_fn,
        )
    )


def bind_strategy_safety_spine(
    strategy: _SafetySpineStrategyHost,
    stop_manager: StopManagerSpinePort,
    entry_dispatcher: EntryDispatcherSpinePort,
    bindings: StrategySafetySpineBindings,
) -> None:
    """Bind `ProtectiveStopLifecycleManager` and `PlanGatedEntryDispatcher` LRC-A spines."""
    strategy._safety_spine_env = bindings.environment
    strategy._ratchet_lot_stop_fn = bindings.ratchet_lot_stop_fn  # type: ignore[attr-defined]
    stop_manager.bind_coverage_spine(
        ProtectiveCoverageSpineBindings(
            fact_store=bindings.fact_store,
            exit_router=bindings.exit_router,
            position_key=bindings.position_key,
            lot_id=bindings.lot_id,
            resolve_lot_fn=bindings.resolve_lot_fn,
            lease_guard=bindings.lease_guard,
            pinned_fence_epoch=bindings.pinned_fence_epoch,
            resolve_lots_fn=bindings.resolve_lots_fn,
            resolve_lot_views_fn=bindings.resolve_lot_views_fn,
            now_instant_fn=bindings.now_instant_fn,
        )
    )
    cb = _build_local_stop_callbacks(strategy, stop_manager, entry_dispatcher)
    should_fn = getattr(strategy, "should_submit_protective_stop", None)
    wiring = EntryProtectionWiring(
        broker=bindings.broker,
        exit_router=bindings.exit_router,
        stop_coverage_fn=cb.coverage_fn,
        arm_stop_fn=cb.arm_fn,
        resolve_lot_fn=bindings.resolve_lot_fn,
        record_entry_fill_fn=bindings.record_entry_fill_fn,
        lease_guard=bindings.lease_guard,
        pinned_fence_epoch=bindings.pinned_fence_epoch,
        fact_store=bindings.fact_store,
        pending_stop_price_fn=cb.pending_stop_price_fn,
        clear_pending_stop_fn=cb.clear_pending_stop_fn,
        is_stop_confirmed_fn=cb.is_stop_confirmed_fn,
        is_safe_exit_active_fn=cb.is_safe_exit_active_fn,
        should_submit_stop_fn=should_fn if callable(should_fn) else None,
        is_arm_transition_pending_fn=cb.is_arm_transition_pending_fn,
        has_live_exposure_fn=cb.has_live_exposure_fn,
    )
    bind_fn = entry_dispatcher.bind_safety_spine
    try:
        bind_fn(wiring, environment=bindings.environment)  # type: ignore[call-arg]
    except TypeError:
        bind_fn(wiring)


def evaluate_strategy_entry_protection(
    entry_dispatcher: EntryDispatcherSpinePort,
    env: Environment,
    eff_ns: int,
) -> None:
    """Evaluate `T_naked <= 60s` partial-fill protection for tracked active entries."""
    if eff_ns <= 0:
        return
    session_date = datetime.fromtimestamp(eff_ns / 1_000_000_000, tz=_ET_ZONE).date()
    entry_dispatcher.evaluate_entry_protection(eff_ns, session_date, environment=env)


def extract_valid_bar_ohlc(bar: Bar, target_inst: InstrumentId) -> tuple[float, float, float, float] | None:
    """Validate and extract `(open, high, low, close)` floats from `bar`."""
    o = float(bar.open.as_double()) if hasattr(bar, "open") else float(bar.close.as_double())
    h, low_px, c = float(bar.high.as_double()), float(bar.low.as_double()), float(bar.close.as_double())
    if not all(math.isfinite(p) and p > 0.0 for p in (o, h, low_px, c)) or h < low_px:
        logging.getLogger(__name__).warning(
            "Skipping malformed bar in stop/tp check for %s: OHLC=(%s,%s,%s,%s)",
            target_inst,
            o,
            h,
            low_px,
            c,
        )
        return None
    return o, h, low_px, c


def resolve_fail_closed_ref_price(
    host: _m.ProtectiveStopHostPort,
    inst: InstrumentId,
    ref_px: float,
) -> float:
    """Resolve fallback market reference price for fail-closed emergency exit."""
    if (eff_ref := float(ref_px)) > 0.0:
        return eff_ref
    if (mkt_px := float(host.resolve_latest_market_price(inst) or 0.0)) > 0.0:
        return mkt_px
    if str(inst) == str(host.primary_instrument_id()):
        return float(host.latest_bar_close_price() or 0.0)
    return 0.0


def record_stop_submission_tca(
    host: _m.ProtectiveStopHostPort,
    governance: StrategyGovernancePort,
    inst: InstrumentId,
    cid: str,
    receipt: _m.StopOrderSubmitReceipt,
) -> None:
    """Record decision/arrival TCA anchors and update active stop price in governance."""
    sym, px_dec = _m.normalize_symbol(inst), receipt.formatted_stop_price
    gov_plan, gov_item = governance.lookup_plan_ids(sym)
    params = getattr(receipt.order, "exec_algorithm_params", None)
    if isinstance(params, Mapping):
        gov_plan = params.get("plan_id") or gov_plan
        gov_item = params.get("plan_item_id") or params.get("item_id") or gov_item
    governance.record_stop_tca(
        _m.StopTcaRecordRequest(
            client_order_id=cid,
            instrument_id=str(inst),
            qty=receipt.formatted_qty,
            stop_price=px_dec if px_dec > Decimal(0) else None,
            plan_id=gov_plan,
            plan_item_id=gov_item,
            signal_ts_ns=host.current_clock_ns(),
        )
    )
    if px_dec > Decimal(0):
        governance.update_stop_price(sym, px_dec)


def classify_cancel_rejection_event(
    host: _m.ProtectiveStopHostPort,
    event: object,
    cid: str,
    order_obj: object | None,
) -> _m.CancelRejectionKind:
    """Classify cancel rejection using authoritative host fill state + order status."""
    eff_status = "FILLED" if host.is_order_filled(cid) else _m.normalize_order_status(order_obj)
    reason_l = str(_m.extract_event_field(event, "reason", "") or "").lower()
    return _m.classify_cancel_rejection_status(eff_status, reason_l)


@dataclass(frozen=True, slots=True)
class FailClosedContext:
    """Context for fail-closed stop replacement failure handling."""

    reason: str
    old_cid: str = ""


def build_replacement_notice(
    inst: InstrumentId,
    old_cid: str,
    new_cid: str,
    qty: Decimal,
    stop_px: float,
) -> _m.StopReplacementNotice:
    """Build an ACTIVE `StopReplacementNotice` for OCO tracking."""
    return _m.StopReplacementNotice(
        _m.normalize_symbol(inst),
        old_cid,
        new_cid,
        qty,
        Decimal(f"{float(stop_px):.4f}"),
        _m.OcoStopLegStatus.ACTIVE,
    )


def compute_live_reject_prices(
    host: _m.ProtectiveStopHostPort,
    live_base_px: float,
    has_prior: bool,
    attempted_px: float,
    disp: _m.StopSideDisposition,
) -> tuple[float, float]:
    """Compute fallback live and target stop prices after a live modify rejection."""
    live_px = live_base_px
    if not has_prior:
        live_px = _m.tighten_stop_price(live_px, host.current_trailing_stop_price(), disp)
    live_px = live_px if live_px > 0.0 else float(host.plan_initial_stop_price() or 0.0)
    target_px = _m.tighten_stop_price(
        attempted_px if attempted_px > 0.0 else live_px,
        host.current_trailing_stop_price(),
        disp,
    )
    return live_px, target_px


def clamp_stop_to_market(
    host: _m.ProtectiveStopHostPort,
    raw_px: float,
    inst: InstrumentId,
    venue_stop_px: float,
    disp: _m.StopSideDisposition,
) -> float | None:
    """Clamp stop price safely outside current market and verify monotonic tightening."""
    latest_px = host.resolve_latest_market_price(inst)
    bar_px = host.latest_bar_close_price() if str(inst) == str(host.primary_instrument_id()) else 0.0
    market_px = (
        max(latest_px, bar_px)
        if (latest_px <= 0.0 or bar_px <= 0.0)
        else (min(latest_px, bar_px) if disp is _m.StopSideDisposition.LONG else max(latest_px, bar_px))
    )
    tick = float(host.resolve_tick_size(inst))
    fmt_new = _m.extract_price_float(host.format_price(raw_px, inst))
    if market_px <= tick or not _m.is_stop_price_breached(fmt_new, market_px, disp):
        return raw_px
    clamped = _m.clamp_stop_outside_market(fmt_new, market_px, tick, 0.0, disp)
    if not clamped or clamped <= 0.0:
        return None
    fmt_clamped = _m.extract_price_float(host.format_price(clamped, inst))
    return fmt_clamped if _m.tightens_venue_stop(fmt_clamped, venue_stop_px, disp) else None


def is_live_modify_rejection_breached(
    host: _m.ProtectiveStopHostPort,
    target_inst: InstrumentId,
    live_px: float,
    reason_l: str,
    disp: _m.StopSideDisposition,
) -> tuple[bool, float]:
    """Evaluate if a live stop-modify rejection means market has breached the stop."""
    latest_px = host.resolve_latest_market_price(target_inst)
    fmt_live = _m.extract_price_float(host.format_price(live_px, target_inst))
    has_exposure = (
        host.current_position_qty(target_inst) > 0.0
        or host.open_position_signed_qty(target_inst) != Decimal(0)
    )
    breached = has_exposure and _m.is_modify_rejection_breached(reason_l, fmt_live, latest_px, disp)
    return breached, latest_px


def is_cancel_owned_by_exit_router(
    bindings: ProtectiveCoverageSpineBindings | None,
    cid: str,
) -> bool:
    """Return True when `ExitRouter` owns the cancel of `cid` or active exit phase on its position key."""
    if bindings is None:
        return False
    check = getattr(bindings.exit_router, "is_cancel_owned_by_router", None)
    if not callable(check):
        return False
    return bool(check(bindings.position_key, cid))


def is_exit_router_active(bindings: ProtectiveCoverageSpineBindings | None) -> bool:
    """Return True when `ExitRouter` holds an actively executing exit ticket (excludes `SCHEDULED_NEXT_OPEN`)."""
    if bindings is None:
        return False
    exec_check = getattr(bindings.exit_router, "has_active_execution_ticket", None)
    if callable(exec_check):
        return bool(exec_check(bindings.position_key))
    check = getattr(bindings.exit_router, "has_active_ticket", None)
    if callable(check):
        return bool(check(bindings.position_key))
    return is_cancel_owned_by_exit_router(bindings, "")


def compute_uncovered_stop_qty(
    open_stops: Sequence[object],
    failed_cid: str,
    total_qty: Decimal,
    stop_qty_lookup: Callable[[str], Decimal],
) -> Decimal:
    """Compute remaining uncovered exposure after excluding `failed_cid` from surviving working stops."""
    covered = Decimal(0)
    for stop_ord in open_stops:
        other_cid = _m.order_cid(stop_ord)
        if not other_cid or other_cid == failed_cid:
            continue
        qty_dec = _m.order_qty_or_default(stop_ord, stop_qty_lookup(other_cid))
        if qty_dec > Decimal(0):
            covered += qty_dec
    return max(Decimal(0), total_qty - covered)


__all__ = [
    "BoundSpineExitSpec",
    "ExitRouterSubmitPort",
    "FailClosedContext",
    "OcoFailClosedReasons",
    "ProtectiveCoverageSpineBindings",
    "StrategySafetySpineBindings",
    "allocate_fifo_lot_views",
    "bind_strategy_safety_spine",
    "build_replacement_notice",
    "clamp_stop_to_market",
    "classify_cancel_rejection_event",
    "compute_live_reject_prices",
    "compute_uncovered_stop_qty",
    "dispatch_bound_spine_exit",
    "emit_protection_coverage_gap",
    "evaluate_strategy_entry_protection",
    "extract_valid_bar_ohlc",
    "is_cancel_owned_by_exit_router",
    "is_exit_router_active",
    "is_live_modify_rejection_breached",
    "map_reason_tag_to_exit_reason",
    "raise_missing_lot_exit_failed_fact",
    "record_stop_submission_tca",
    "resolve_fail_closed_ref_price",
    "resolve_spine_lot_targets",
    "resolve_spine_session_and_ns",
    "submit_spine_exit_intents",
]
