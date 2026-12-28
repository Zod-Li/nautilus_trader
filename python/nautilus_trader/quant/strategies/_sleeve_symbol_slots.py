"""Per-symbol execution slots managed by a single mounted `ComposableSleeveStrategy` (`1 Sleeve = 1 Strategy`)."""

from __future__ import annotations

import logging
import math
import threading
import time
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import replace
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Any
from typing import Protocol
from typing import runtime_checkable
from zoneinfo import ZoneInfo

from quant_kernel.contracts import ExitAndStopKind
from quant_kernel.contracts import ExitTiming
from quant_kernel.contracts import LotId
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import OrderClass
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import permits

from nautilus_trader.model import Bar
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce
from nautilus_trader.quant.contracts.execution_seams import PlanItemSyncDelta
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId as ModelStrategyArchetypeId
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.governance.order_meta_cache import is_synthetic_reconciliation_event
from nautilus_trader.quant.strategies._composable_sleeve_helpers import AdverseDropStatus
from nautilus_trader.quant.strategies._composable_sleeve_helpers import PhaseBDispatchOutcome
from nautilus_trader.quant.strategies._composable_sleeve_helpers import evaluate_adverse_drop
from nautilus_trader.quant.strategies._sleeve_slot_lifecycle import SlotStopAckTracker
from nautilus_trader.quant.strategies._sleeve_slot_lifecycle import route_slot_order_event
from nautilus_trader.quant.strategies._sleeve_slot_protection import SlotProtectiveStopAdapter
from nautilus_trader.quant.strategies._sleeve_slot_protection import assert_slot_fence_current
from nautilus_trader.quant.strategies._sleeve_slot_protection import bar_type_for_config
from nautilus_trader.quant.strategies._sleeve_slot_protection import evaluate_slot_t_naked
from nautilus_trader.quant.strategies._sleeve_slot_protection import update_slot_chandelier_ratchet
from nautilus_trader.quant.strategies._spine_exit_dispatch import BoundSpineExitSpec
from nautilus_trader.quant.strategies._spine_exit_dispatch import dispatch_bound_spine_exit
from nautilus_trader.quant.strategies._spine_exit_dispatch import resolve_spine_lot_targets
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig
from nautilus_trader.quant.strategies.base import StrategyContractBuildOptions
from nautilus_trader.quant.strategies.cache_price_and_tca import format_price_from_cache
from nautilus_trader.quant.strategies.composable_sleeve_archetype import (
    ComposableSleeveArchetypeConfig,
)


if TYPE_CHECKING:
    from nautilus_trader.quant.strategies.composable_sleeve_executor import ComposableSleeveStrategy
    from nautilus_trader.quant.strategies.composable_sleeve_executor import PhaseBDispatchOrder


_log = logging.getLogger(__name__)
_ET_ZONE = ZoneInfo("America/New_York")


@runtime_checkable
class SymbolExecutionHandle(Protocol):
    """Unified per-symbol handle implemented by both `SleeveSymbolSlot` and legacy `BaseArchetypeStrategy`."""

    @property
    def instrument_id(self) -> InstrumentId: ...

    @property
    def archetype_config(self) -> BaseArchetypeStrategyConfig: ...

    @property
    def risk_envelope(self) -> PlanRiskEnvelope | None: ...

    @property
    def strategy_id(self) -> object: ...

    def plan_side(self) -> PlanSide: ...
    def confirmed_stop_price(self) -> float | None: ...
    def bind_owner_thread(self, thread_id: int | None = None) -> None: ...
    def bind_mode_decision(self, decision: ModeDecision | None) -> None: ...
    def bind_safety_spine(self, bindings: object) -> None: ...
    def bind_telemetry_actor(self, telemetry_actor: object) -> None: ...
    def bind_exit_and_stop_kind(self, exit_kind: ExitAndStopKind) -> None: ...
    def bind_warmup_loader(self, loader: Callable[[], Sequence[Bar]]) -> None: ...
    def evaluate_entry_protection_at(self, now_ns: int | None = None) -> None: ...
    def warmup_historical_bars(self, bars: Sequence[Bar]) -> int: ...
    def on_plan_item_sync_delta(self, delta: PlanItemSyncDelta) -> None: ...
    def set_tracked_position_signed_qty(self, qty: Decimal) -> None: ...
    def open_position_signed_qty(self) -> Decimal: ...
    def enter_carry_over_exit_only_mode(self) -> None: ...
    def mark_instrument_halted(self) -> None: ...
    def cancel_all_working_entries(self) -> int: ...


def resolve_plan_item_sleeve_id(item: PlanItemContract) -> StrategySleeveId | None:
    """Resolve `StrategySleeveId` for a sleeve-bound `PlanItemContract`, or `None` for legacy standalone items."""
    raw = item.sizing_trace.get("sleeve_id") if isinstance(item.sizing_trace, Mapping) else None
    if raw is not None and str(raw).strip():
        try:
            return StrategySleeveId(str(raw).strip().upper())
        except ValueError:
            pass
    if item.strategy_config.archetype_id == ModelStrategyArchetypeId.COMPOSABLE_SLEEVE:
        return StrategySleeveId.CROSS_SECTIONAL_CORE_1D
    return None


def is_sleeve_bound_plan_item(item: PlanItemContract) -> bool:
    """Return True if `item` executes under a singleton `ComposableSleeveStrategy` (`1 Sleeve = 1 Strategy`)."""
    return resolve_plan_item_sleeve_id(item) is not None


def _symbol_from_event(event: Any) -> str:
    inst = getattr(event, "instrument_id", None)
    return str(inst).split(".", 1)[0].strip().upper() if inst is not None else ""


def _decimal_attr(obj: Any, attr: str) -> Decimal:
    raw = getattr(obj, attr, None)
    if raw is None:
        return Decimal(0)
    try:
        return Decimal(str(raw.as_double() if hasattr(raw, "as_double") else raw))
    except Exception:
        return Decimal(0)


class SleeveSymbolSlot:
    """Lightweight non-Strategy per-symbol execution handle owned by a mounted `ComposableSleeveStrategy`."""

    def __init__(
        self,
        item: PlanItemContract,
        sleeve_id: StrategySleeveId,
        archetype_config: BaseArchetypeStrategyConfig,
        *,
        options: StrategyContractBuildOptions | None = None,
    ) -> None:
        self._item = item
        self._sleeve_id = sleeve_id
        self._archetype_config = archetype_config
        self._build_options = options
        self._symbol = str(item.symbol).strip().upper()
        self._parent_sleeve: ComposableSleeveStrategy | None = None
        self._owner_thread_id: int | None = None
        self._mode_decision: ModeDecision | None = None
        self._exit_kind: ExitAndStopKind = ExitAndStopKind.ALPHA_RANK_DECAY_PLUS_DISASTER_STOP
        self._safety_spine: Any = None
        self._telemetry_actor: Any = None
        self._warmup_loader: Callable[[], Sequence[Bar]] | None = None
        self._sleeve_coordinator_bound: bool = True
        self._warmup_bars: list[Bar] = []
        self._in_warmup: bool = False
        self._tracked_signed_qty: Decimal = Decimal(0)
        self._carry_over_exit_only: bool = False
        self._thesis_invalidated: bool = False
        self._is_halted: bool = False
        self._stopped: bool = False
        self._last_price: Decimal | None = None
        self._chandelier_hwm: float | None = None
        self._tightest_stop_price: Decimal | None = item.risk_envelope.initial_stop_price
        self._confirmed_stop_price: float | None = None
        self._first_unprotected_fill_ns: int | None = None
        self._last_cancel_retry_ns: int = 0
        self._stop_rejected: bool = False
        self._stop_ack_tracker = SlotStopAckTracker()
        self._stop_manager = SlotProtectiveStopAdapter(self)

    @classmethod
    def from_plan_item(
        cls,
        item: PlanItemContract,
        *,
        sleeve_id: StrategySleeveId,
        options: StrategyContractBuildOptions | None = None,
    ) -> SleeveSymbolSlot:
        """Construct a lightweight slot directly from a `PlanItemContract` (zero Nautilus `Strategy` allocation)."""
        cfg = ComposableSleeveArchetypeConfig.from_plan_item(plan_item=item, options=options)
        return cls(item=item, sleeve_id=sleeve_id, archetype_config=cfg, options=options)

    @property
    def sleeve_id(self) -> StrategySleeveId:
        return self._sleeve_id

    @property
    def symbol(self) -> str:
        return self._symbol

    @property
    def instrument_id(self) -> InstrumentId:
        return self._archetype_config.instrument_id

    @property
    def archetype_config(self) -> BaseArchetypeStrategyConfig:
        return self._archetype_config

    @property
    def risk_envelope(self) -> PlanRiskEnvelope:
        return self._item.risk_envelope

    @property
    def strategy_id(self) -> str:
        return f"SLEEVE-{self._sleeve_id.value}"

    @property
    def id(self) -> str:
        return self.strategy_id

    @property
    def protective_stop_manager(self) -> SlotProtectiveStopAdapter:
        return self._stop_manager

    @property
    def cache(self) -> Any:
        if self._parent_sleeve is None:
            return None
        try:
            return getattr(self._parent_sleeve, "cache", None)
        except RuntimeError:
            return None

    def plan_side(self) -> PlanSide:
        return self._item.risk_envelope.side

    def confirmed_stop_price(self) -> float | None:
        return self._confirmed_stop_price

    def _record_confirmed_stop(self, stop_price: Decimal) -> None:
        self._tightest_stop_price = stop_price
        self._confirmed_stop_price = float(stop_price)

    def _sync_confirmed_stop_from_tracker(self) -> None:
        self._confirmed_stop_price = self._stop_ack_tracker.confirmed_stop_price

    def on_order_lifecycle_event(self, event_kind: str, event: Any) -> None:
        route_slot_order_event(self, event_kind, event)

    def attach_parent_sleeve(self, sleeve: ComposableSleeveStrategy) -> None:
        self._parent_sleeve = sleeve

    def bind_owner_thread(self, thread_id: int | None = None) -> None:
        self._owner_thread_id = threading.get_ident() if thread_id is None else int(thread_id)

    def is_owner_thread(self) -> bool:
        return self._owner_thread_id is not None and threading.get_ident() == self._owner_thread_id

    def flush_cross_thread_orders(self) -> None:
        """No-op hook satisfying `DailyPlanReconciler` owner-thread sync protocol."""

    def get_open_protective_stop_orders(self) -> tuple[Any, ...]:
        return self._stop_manager.get_open_protective_stop_orders(self.instrument_id)

    def is_running(self) -> bool:
        if self._stopped:
            return False
        if self._parent_sleeve is not None and callable(getattr(self._parent_sleeve, "is_running", None)):
            try:
                return bool(self._parent_sleeve.is_running())
            except Exception:
                return True
        return True

    def owner_loop(self) -> Any:
        fn = getattr(self._parent_sleeve, "owner_loop", None)
        return fn() if callable(fn) else None

    def bind_mode_decision(self, decision: ModeDecision | None) -> None:
        self._mode_decision = decision

    def bind_safety_spine(self, bindings: object) -> None:
        self._safety_spine = bindings

    def bind_telemetry_actor(self, telemetry_actor: object) -> None:
        self._telemetry_actor = telemetry_actor

    def bind_exit_and_stop_kind(self, exit_kind: ExitAndStopKind) -> None:
        self._exit_kind = exit_kind

    def bind_sleeve_coordinator(self, bound: bool = True) -> None:
        self._sleeve_coordinator_bound = bool(bound)

    def bind_warmup_loader(self, loader: Callable[[], Sequence[Bar]]) -> None:
        self._warmup_loader = loader

    def run_warmup_loader_if_needed(self) -> int:
        if self._warmup_bars or self._warmup_loader is None:
            return 0
        bars = self._warmup_loader()
        return self.warmup_historical_bars(bars) if bars else 0

    def warmup_historical_bars(self, bars: Sequence[Bar]) -> int:
        self._in_warmup = True
        try:
            self._warmup_bars = list(bars)
            if self._warmup_bars:
                self._last_price = Decimal(str(self._warmup_bars[-1].close.as_double()))
            return len(self._warmup_bars)
        finally:
            self._in_warmup = False

    def resolve_daily_atr_14(self) -> float:
        candidates: tuple[object, ...] = (
            self._item.daily_atr_14,
            self._item.risk_envelope.daily_atr_14,
            self._item.sizing_trace.get("daily_atr_14") if isinstance(self._item.sizing_trace, Mapping) else None,
        )
        for raw in candidates:
            if raw is None or isinstance(raw, bool):
                continue
            try:
                val = float(raw)
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(val) and val > 0.0:
                return val
        return 0.0

    def current_tightest_stop_price(self) -> Decimal | None:
        return self._tightest_stop_price

    def set_tracked_position_signed_qty(self, qty: Decimal) -> None:
        self._tracked_signed_qty = qty

    def open_position_signed_qty(self) -> Decimal:
        return self._tracked_signed_qty

    def enter_carry_over_exit_only_mode(self) -> None:
        self._carry_over_exit_only = True

    def mark_instrument_halted(self) -> None:
        self._is_halted = True

    def _is_instrument_halted(self, _instrument_id: InstrumentId | None = None) -> bool:
        return bool(self._is_halted)

    def evaluate_entry_protection_at(self, now_ns: int | None = None) -> None:
        eff_ns = now_ns if (now_ns is not None and now_ns > 0) else time.time_ns()
        evaluate_slot_t_naked(self, eff_ns)

    def apply_renewed_plan_item(
        self,
        new_item: PlanItemContract,
        *,
        enforce_monotonic_stop: bool = True,
    ) -> PlanRiskEnvelope:
        """Apply a renewed `PlanItemContract` in place with optional monotonic stop tightening."""
        new_env = new_item.risk_envelope
        eff_stop = new_env.initial_stop_price
        if enforce_monotonic_stop and self._tightest_stop_price is not None and self._tightest_stop_price > Decimal(0):
            if new_env.side is PlanSide.LONG:
                eff_stop = max(eff_stop, self._tightest_stop_price)
            else:
                eff_stop = min(eff_stop, self._tightest_stop_price)
        renewed_env = replace(new_env, initial_stop_price=eff_stop)
        self._item = replace(new_item, risk_envelope=renewed_env)
        self._tightest_stop_price = eff_stop
        if not enforce_monotonic_stop:
            self._confirmed_stop_price = None
            self._chandelier_hwm = None
            self._carry_over_exit_only = False
            self._thesis_invalidated = False
        return renewed_env

    def on_stop(self) -> None:
        self._stopped = True

    def on_plan_item_sync_delta(self, delta: PlanItemSyncDelta) -> None:
        if str(getattr(delta, "symbol", "")).strip().upper() != self._symbol:
            return
        new_stop = getattr(delta, "stop_price", None)
        if new_stop is not None and Decimal(str(new_stop)) > (self._tightest_stop_price or Decimal(0)):
            self._stop_manager.replace_stop_price_detailed(float(new_stop), self.instrument_id)

    def _resolve_live_exit_qty(self) -> Decimal:
        if abs(self._tracked_signed_qty) > Decimal(0):
            return abs(self._tracked_signed_qty)
        cache = self.cache
        if cache is not None and callable(getattr(cache, "positions_open", None)):
            for pos in cache.positions_open(instrument_id=self.instrument_id) or ():
                if (q := abs(_decimal_attr(pos, "signed_qty"))) > Decimal(0):
                    return q
                if (q2 := abs(_decimal_attr(pos, "quantity"))) > Decimal(0):
                    return q2
        return Decimal(0)

    def _resolve_live_lot_id(self) -> LotId | None:
        lot_id = getattr(self._safety_spine, "lot_id", None)
        if lot_id is not None:
            return lot_id
        resolver = getattr(self._safety_spine, "resolve_lot_fn", None)
        return resolver(self.instrument_id, "") if callable(resolver) else None

    def _resolve_live_lot_targets(self, total_qty: Decimal) -> tuple[tuple[LotId, Decimal], ...]:
        if self._safety_spine is None or total_qty <= Decimal(0):
            return ()
        return resolve_spine_lot_targets(self._safety_spine, self.instrument_id, total_qty)

    def trigger_thesis_invalidated_exit(
        self,
        *,
        execute_immediately: bool = True,
        reason_tag: str = "THESIS_INVALIDATED_EXIT",
    ) -> None:
        self._thesis_invalidated = True
        self._carry_over_exit_only = True
        qty = self._resolve_live_exit_qty()
        if self._safety_spine is None or qty <= Decimal(0):
            return
        timing = ExitTiming.NOW_IF_RTH_ELSE_NEXT_OPEN if execute_immediately else ExitTiming.NEXT_OPEN
        dispatch_bound_spine_exit(
            self._safety_spine,
            None,
            BoundSpineExitSpec(
                instrument_id=self.instrument_id,
                quantity=qty,
                reason_tag=reason_tag,
                timing=timing,
            ),
            0,
        )

    @staticmethod
    def _cancel_working_entry_batch(cancel_fn: Callable[[object], object], orders: Sequence[object], seen: set[str]) -> int:
        canceled = 0
        for order in orders:
            cid = str(order.client_order_id).strip() if hasattr(order, "client_order_id") and order.client_order_id else ""
            key = cid or str(id(order))
            if key in seen or (hasattr(order, "is_reduce_only") and bool(order.is_reduce_only)):
                continue
            seen.add(key)
            if "STOP" in (str(order.order_type).upper() if hasattr(order, "order_type") else ""):
                continue
            cancel_fn(order)
            canceled += 1
        return canceled

    def cancel_all_working_entries(self) -> int:
        parent, cache = self._parent_sleeve, self.cache
        cancel_fn = getattr(parent, "cancel_order", None) if parent is not None else None
        if cache is None or not callable(cancel_fn):
            return 0
        seen: set[str] = set()
        canceled = 0
        for method in ("orders_open", "orders_inflight"):
            if callable(fetch_fn := getattr(cache, method, None)):
                raw = fetch_fn(instrument_id=self.instrument_id)
                if isinstance(raw, Sequence):
                    canceled += self._cancel_working_entry_batch(cancel_fn, raw, seen)
        return canceled

    def _apply_fill_delta(self, event: Any, fill_qty: Decimal) -> None:
        is_buy = "BUY" in str(getattr(event, "order_side", "")).upper()
        self._tracked_signed_qty += fill_qty if is_buy else -fill_qty
        if is_buy and self._tracked_signed_qty > Decimal(0):
            self._stop_rejected = False
            ts_ns = int(getattr(event, "ts_event", 0) or time.time_ns())
            if self._first_unprotected_fill_ns is None:
                self._first_unprotected_fill_ns = ts_ns
            evaluate_slot_t_naked(self, ts_ns)
            return
        if self._tracked_signed_qty <= Decimal(0):
            self._tracked_signed_qty = Decimal(0)
            self._first_unprotected_fill_ns = None
            self._stop_rejected = False

    def on_order_filled(self, event: Any) -> None:
        """Update tracked exposure, arm GTC protective stop on entry fill, and notify telemetry."""
        if is_synthetic_reconciliation_event(event, self.cache):
            return
        if (fill_qty := abs(_decimal_attr(event, "last_qty"))) > Decimal(0):
            self._apply_fill_delta(event, fill_qty)
        if self._telemetry_actor is not None and callable(getattr(self._telemetry_actor, "record_slot_fill", None)):
            self._telemetry_actor.record_slot_fill(self._symbol, event)

    def on_position_opened(self, event: Any) -> None:
        signed_q = _decimal_attr(event, "signed_qty")
        if signed_q != Decimal(0):
            self._tracked_signed_qty = signed_q

    def on_position_closed(self, _event: Any) -> None:
        self._tracked_signed_qty = Decimal(0)
        self._first_unprotected_fill_ns = None
        self._last_cancel_retry_ns = 0
        self._stop_rejected = False
        self._chandelier_hwm = None
        self._stop_ack_tracker.reset()
        self._confirmed_stop_price = None

    def on_bar(self, bar: Bar) -> None:
        self._warmup_bars.append(bar)
        if len(self._warmup_bars) > max(64, int(self._archetype_config.lookback_window) * 2):
            self._warmup_bars = self._warmup_bars[-max(64, int(self._archetype_config.lookback_window)) :]
        self._last_price = Decimal(str(bar.close.as_double()))
        update_slot_chandelier_ratchet(self, bar)

    def on_quote(self, tick: Any) -> None:
        bid = getattr(tick, "bid_price", None)
        if bid is not None:
            self._last_price = Decimal(str(bid.as_double() if hasattr(bid, "as_double") else bid))

    def _can_submit_phase_b(self) -> bool:
        if (
            self._in_warmup
            or self._stopped
            or self._carry_over_exit_only
            or self._thesis_invalidated
            or self._is_halted
            or not self._sleeve_coordinator_bound
        ):
            return False
        if self._mode_decision is not None and not permits(self._mode_decision, self._symbol, OrderClass.NEW_ENTRY):
            return False
        return self._parent_sleeve is not None

    def _build_phase_b_limit_kwargs(self, dispatch: PhaseBDispatchOrder, qty_int: int) -> dict[str, Any]:
        kw: dict[str, Any] = {
            "instrument_id": self.instrument_id,
            "order_side": OrderSide.BUY,
            "quantity": Quantity.from_str(str(qty_int)),
            "price": format_price_from_cache(self.cache, dispatch.item.worst_limit_price, self.instrument_id),
            "time_in_force": TimeInForce.DAY,
            "tags": [f"plan_item_id={self._item.item_id}", f"sleeve_id={self._sleeve_id.value}"],
        }
        exec_alg = getattr(self._archetype_config, "exec_algorithm_id", None) or (
            getattr(self._build_options, "exec_algorithm_id", None) if self._build_options is not None else None
        )
        if exec_alg is not None:
            kw["exec_algorithm_id"] = exec_alg
            if dispatch.adverse_drop_floor_price is not None:
                kw["exec_algorithm_params"] = {
                    "adverse_drop_floor_price": str(dispatch.adverse_drop_floor_price),
                }
        return kw

    def _check_adverse_drop_outcome(self, dispatch: PhaseBDispatchOrder) -> PhaseBDispatchOutcome | None:
        drop_status = evaluate_adverse_drop(self._last_price, dispatch.adverse_drop_floor_price)
        if drop_status is AdverseDropStatus.BREACHED:
            return PhaseBDispatchOutcome.ABORTED_ADVERSE_DROP
        if drop_status is AdverseDropStatus.DATA_UNAVAILABLE and dispatch.adverse_drop_floor_price is not None:
            return PhaseBDispatchOutcome.DEFERRED_NOT_READY
        return None

    def submit_phase_b_dispatch(
        self, dispatch: PhaseBDispatchOrder, now: SessionInstant,
    ) -> PhaseBDispatchOutcome:
        """Execute a Phase-B entry order directly via the parent singleton `ComposableSleeveStrategy`."""
        if not self._can_submit_phase_b() or not assert_slot_fence_current(self):
            return PhaseBDispatchOutcome.DEFERRED_NOT_READY
        if (blocked := self._check_adverse_drop_outcome(dispatch)) is not None:
            return blocked
        parent = self._parent_sleeve
        assert parent is not None
        if getattr(parent, "_entry_executor", None) is not None:
            res = parent._entry_executor(dispatch, now)  # type: ignore[misc]
            return PhaseBDispatchOutcome.SUBMITTED if res is None or bool(res) else PhaseBDispatchOutcome.DEFERRED_NOT_READY
        factory = getattr(parent, "order_factory", None)
        qty_int = int(dispatch.item.sizing.qty)
        if factory is None or not callable(getattr(factory, "limit", None)) or qty_int <= 0:
            return PhaseBDispatchOutcome.DEFERRED_NOT_READY
        parent.submit_order(factory.limit(**self._build_phase_b_limit_kwargs(dispatch, qty_int)))
        return PhaseBDispatchOutcome.SUBMITTED


class SleeveSymbolSlotManager:
    """Manages all `SleeveSymbolSlot`s owned by one mounted `ComposableSleeveStrategy` singleton."""

    def __init__(self, parent_sleeve: ComposableSleeveStrategy) -> None:
        self._parent = parent_sleeve
        self._slots: dict[str, SleeveSymbolSlot] = {}
        self._subscribed_symbols: set[str] = set()

    def register_slot(self, slot: SleeveSymbolSlot) -> None:
        slot.attach_parent_sleeve(self._parent)
        self._slots[slot.symbol] = slot
        self._parent.register_symbol_executor(slot.symbol, slot.submit_phase_b_dispatch)
        if self._is_parent_running():
            self._subscribe_slot(slot)

    def reset_slots(self) -> None:
        self._slots.clear()

    def slot_for(self, symbol: str) -> SleeveSymbolSlot | None:
        return self._slots.get(str(symbol or "").strip().upper())

    def all_slots(self) -> tuple[SleeveSymbolSlot, ...]:
        return tuple(self._slots.values())

    def _is_parent_running(self) -> bool:
        fn = getattr(self._parent, "is_running", None)
        try:
            return bool(fn()) if callable(fn) else False
        except Exception:
            return False

    def _subscribe_slot(self, slot: SleeveSymbolSlot) -> None:
        if slot.symbol in self._subscribed_symbols:
            return
        slot.run_warmup_loader_if_needed()
        bar_type = bar_type_for_config(slot.archetype_config)
        if bar_type is not None and callable(getattr(self._parent, "subscribe_bars", None)):
            try:
                self._parent.subscribe_bars(bar_type)
            except Exception as exc:
                _log.debug("subscribe_bars skipped for %s: %s", slot.symbol, exc)
        if callable(getattr(self._parent, "subscribe_quotes", None)):
            try:
                self._parent.subscribe_quotes(slot.instrument_id)
            except Exception as exc:
                _log.debug("subscribe_quotes skipped for %s: %s", slot.symbol, exc)
        self._subscribed_symbols.add(slot.symbol)

    def on_parent_start(self) -> None:
        for slot in self._slots.values():
            self._subscribe_slot(slot)

    def on_parent_stop(self) -> None:
        for slot in self._slots.values():
            slot.on_stop()

    def on_parent_bar(self, bar: Bar) -> None:
        sym = str(bar.bar_type.instrument_id).split(".", 1)[0].strip().upper()
        if (slot := self._slots.get(sym)) is not None:
            slot.on_bar(bar)

    def on_parent_quote(self, tick: Any) -> None:
        if (slot := self._slots.get(_symbol_from_event(tick))) is not None:
            slot.on_quote(tick)

    def on_parent_order_filled(self, event: Any) -> None:
        if (slot := self._slots.get(_symbol_from_event(event))) is not None:
            slot.on_order_filled(event)

    def on_parent_order_event(self, event_kind: str, event: Any) -> None:
        if (slot := self._slots.get(_symbol_from_event(event))) is not None:
            slot.on_order_lifecycle_event(event_kind, event)

    def on_parent_position_opened(self, event: Any) -> None:
        if (slot := self._slots.get(_symbol_from_event(event))) is not None:
            slot.on_position_opened(event)

    def on_parent_position_closed(self, event: Any) -> None:
        if (slot := self._slots.get(_symbol_from_event(event))) is not None:
            slot.on_position_closed(event)


def instantiate_execution_handle_from_contract(
    item: PlanItemContract,
    *,
    options: StrategyContractBuildOptions | None = None,
) -> SleeveSymbolSlot | BaseArchetypeStrategy:
    """Return a lightweight `SleeveSymbolSlot` for sleeve-bound items, or legacy `BaseArchetypeStrategy`."""
    if (sid := resolve_plan_item_sleeve_id(item)) is not None:
        return SleeveSymbolSlot.from_plan_item(item, sleeve_id=sid, options=options)
    from nautilus_trader.quant.strategies.registry import instantiate_strategy_from_contract

    return instantiate_strategy_from_contract(item, options=options)


__all__ = [
    "SleeveSymbolSlot",
    "SleeveSymbolSlotManager",
    "SymbolExecutionHandle",
    "instantiate_execution_handle_from_contract",
    "is_sleeve_bound_plan_item",
    "resolve_plan_item_sleeve_id",
]
