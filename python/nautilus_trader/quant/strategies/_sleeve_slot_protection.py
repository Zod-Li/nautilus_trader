"""Protective stop, `T_naked` supervision, and Chandelier ratchet helpers for `SleeveSymbolSlot`."""

from __future__ import annotations

import logging
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Any
from zoneinfo import ZoneInfo

from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitAndStopKind
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import WashTradePolicy

from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TriggerType
from nautilus_trader.quant.contracts.ports import ArmStopAction
from nautilus_trader.quant.contracts.ports import CancelRemainingEntryAction
from nautilus_trader.quant.strategies._sleeve_slot_lifecycle import is_stop_order_confirmed_in_cache
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig
from nautilus_trader.quant.strategies.cache_price_and_tca import format_price_from_cache
from nautilus_trader.quant.strategies.entry_protection import EntryProtectionContext
from nautilus_trader.quant.strategies.entry_protection import EntryProtectionProtocol
from nautilus_trader.quant.strategies.entry_protection import EntryRemainderState
from nautilus_trader.quant.strategies.entry_protection import StopCoverageState


if TYPE_CHECKING:
    from nautilus_trader.quant.strategies._sleeve_symbol_slots import SleeveSymbolSlot


_log = logging.getLogger(__name__)
_ET_ZONE = ZoneInfo("America/New_York")
_T_NAKED_TIMEOUT_NS: int = 60_000_000_000
_CANCEL_RETRY_INTERVAL_NS: int = 5_000_000_000
_CANCEL_REMAINDER_START_NS: int = 45_000_000_000
_SLOT_ENTRY_PROTECTION = EntryProtectionProtocol(
    t_naked_secs=45.0,
    wash_trade_policy=WashTradePolicy.REJECT_OPPOSITE_OPEN,
)
_TERMINAL_ENTRY_STATUSES = frozenset({"FILLED", "CANCELED", "CANCELLED", "EXPIRED", "REJECTED", "DENIED"})
_NON_WORKING_STOP_STATUSES = _TERMINAL_ENTRY_STATUSES | {"PENDING_CANCEL"}
_DEFAULT_CHANDELIER_ATR_MULT: float = 3.0
_DEFAULT_CHANDELIER_COLLAR_ATR: float = 0.25


def assert_slot_fence_current(slot: SleeveSymbolSlot) -> bool:
    """Return False and log critical if `BROKER_FENCE_EPOCH` has advanced past the slot's pinned epoch."""
    spine = getattr(slot, "_safety_spine", None)
    if spine is None:
        return True
    lease_guard = getattr(spine, "lease_guard", None)
    pinned_epoch = getattr(spine, "pinned_fence_epoch", None)
    if lease_guard is None or pinned_epoch is None:
        return True
    try:
        lease_guard.assert_fence_epoch_current(pinned_epoch)
        return True
    except Exception as exc:
        _log.critical("Sleeve slot %s blocked by BROKER_FENCE_EPOCH advance: %s", slot.symbol, exc)
        return False


def is_exit_router_executing_for_slot(slot: SleeveSymbolSlot) -> bool:
    """Return True when `ExitRouter` has an active execution ticket for `slot` (yield stop re-arming)."""
    spine = getattr(slot, "_safety_spine", None)
    if spine is None:
        return False
    exit_router = getattr(spine, "exit_router", None)
    pos_key = getattr(spine, "position_key", None)
    if exit_router is None or pos_key is None:
        return False
    has_exec_fn = getattr(exit_router, "has_active_execution_ticket", None)
    return bool(callable(has_exec_fn) and has_exec_fn(pos_key))


def bar_type_for_config(cfg: BaseArchetypeStrategyConfig) -> BarType | None:
    """Build a valid Nautilus v2 `BarType` (`<INST>-<STEP>-<AGG>-LAST-EXTERNAL`) for `cfg`."""
    tf_raw = str(getattr(cfg, "bar_timeframe", "15m") or "15m").strip().lower()
    spec_str = "1-DAY-LAST" if tf_raw == "1d" else ("1-MINUTE-LAST" if tf_raw == "1m" else "15-MINUTE-LAST")
    try:
        return BarType.from_str(f"{cfg.instrument_id}-{spec_str}-EXTERNAL")
    except Exception as exc:
        _log.warning("Failed to parse BarType for %s (%s): %s", cfg.instrument_id, spec_str, exc)
        return None


def _order_remaining_qty(order: Any) -> Decimal:
    for attr in ("leaves_qty", "quantity"):
        raw = getattr(order, attr, None)
        if raw is None:
            continue
        try:
            val = Decimal(str(raw.as_double() if hasattr(raw, "as_double") else raw))
            if attr == "leaves_qty":
                return max(Decimal(0), val)
            filled_raw = getattr(order, "filled_qty", None)
            filled = Decimal(str(filled_raw.as_double() if hasattr(filled_raw, "as_double") else (filled_raw or 0)))
            return max(Decimal(0), val - filled)
        except Exception:
            continue
    return Decimal(0)


class SlotProtectiveStopAdapter:
    """Routes protective stop queries/replacements for one slot through its parent `ComposableSleeveStrategy`."""

    def __init__(self, slot: SleeveSymbolSlot) -> None:
        self._slot = slot

    def _parent_cache(self) -> Any:
        parent = self._slot._parent_sleeve
        if parent is None:
            return None
        try:
            return getattr(parent, "cache", None)
        except RuntimeError:
            return None

    def get_open_protective_stop_orders(self, instrument_id: InstrumentId) -> tuple[Any, ...]:
        orders = _collect_open_and_inflight_orders(self._slot, instrument_id)
        return tuple(
            o for o in orders
            if "STOP" in (str(o.order_type).upper() if hasattr(o, "order_type") else "")
            and _order_status_upper(o) not in _NON_WORKING_STOP_STATUSES
        )

    def covered_protective_stop_qty(self, instrument_id: InstrumentId) -> Decimal:
        """Return total remaining working quantity (open + inflight) for stop deduplication."""
        return sum((_order_remaining_qty(o) for o in self.get_open_protective_stop_orders(instrument_id)), Decimal(0))

    def _is_confirmed_stop_order(self, order: Any, open_only_keys: frozenset[str]) -> bool:
        if is_stop_order_confirmed_in_cache(self._slot, order):
            return True
        if _order_status_upper(order) != "":
            return False
        cid = str(getattr(order, "client_order_id", "") or "").strip()
        return _order_dedup_key(order) in open_only_keys and cid not in self._slot._stop_ack_tracker._pending

    def confirmed_protective_stop_qty(self, instrument_id: InstrumentId) -> Decimal:
        """Return total remaining quantity covered strictly by Broker-ACK confirmed protective stops."""
        open_only_keys = _open_only_order_keys(self._slot, instrument_id)
        confirmed = (
            o for o in self.get_open_protective_stop_orders(instrument_id)
            if self._is_confirmed_stop_order(o, open_only_keys)
        )
        return sum((_order_remaining_qty(o) for o in confirmed), Decimal(0))

    def _dispatch_stop_submit(self, parent: Any, order: Any, stop_price: Decimal) -> object:
        cid = str(getattr(order, "client_order_id", "") or "").strip()
        if cid:
            self._slot._stop_ack_tracker.record_submitted_stop(cid, stop_price)
        try:
            parent.submit_order(order)
        except Exception:
            if cid:
                self._slot._stop_ack_tracker.on_order_terminal(cid)
            raise
        return order

    def _submit_stop_order(self, instrument_id: InstrumentId, qty: Decimal, stop_price: Decimal) -> object | None:
        if not assert_slot_fence_current(self._slot):
            return None
        parent = self._slot._parent_sleeve
        factory = getattr(parent, "order_factory", None) if parent is not None else None
        if qty <= Decimal(0) or stop_price <= Decimal(0) or factory is None or not callable(getattr(factory, "stop_market", None)):
            return None
        qty_int = int(qty)
        if qty_int <= 0:
            return None
        order = factory.stop_market(
            instrument_id=instrument_id,
            order_side=OrderSide.SELL,
            quantity=Quantity.from_str(str(qty_int)),
            trigger_price=format_price_from_cache(self._parent_cache(), stop_price, instrument_id),
            trigger_type=TriggerType.DEFAULT,
            time_in_force=TimeInForce.GTC,
            reduce_only=True,
        )
        return self._dispatch_stop_submit(parent, order, stop_price)

    def _expand_existing_stop_coverage(
        self, instrument_id: InstrumentId, open_stops: tuple[Any, ...], qty: Decimal, stop_price: Decimal,
    ) -> object | None:
        if not assert_slot_fence_current(self._slot):
            return None
        covered = sum((_order_remaining_qty(o) for o in open_stops), Decimal(0))
        delta_qty = qty - covered
        parent = self._slot._parent_sleeve
        if parent is not None and callable(getattr(parent, "modify_order", None)):
            cid = str(getattr(open_stops[0], "client_order_id", "") or "").strip()
            if cid:
                self._slot._stop_ack_tracker.record_pending_modify(cid, stop_price)
            try:
                expanded_first = _order_remaining_qty(open_stops[0]) + delta_qty
                parent.modify_order(open_stops[0], quantity=Quantity.from_str(str(int(expanded_first))))
                return open_stops[0]
            except Exception as exc:
                if cid:
                    self._slot._stop_ack_tracker.on_modify_rejected(cid)
                _log.warning("modify_order qty expansion failed for %s qty=%s: %s", instrument_id, qty, exc)
        return self._submit_stop_order(instrument_id, delta_qty, stop_price)

    def _confirmed_open_stop_min_px(self, open_stops: tuple[Any, ...]) -> Decimal | None:
        confirmed_pxs: list[Decimal] = []
        for order in open_stops:
            if not is_stop_order_confirmed_in_cache(self._slot, order):
                return None
            raw_px = getattr(order, "trigger_price", None) or getattr(order, "stop_price", None)
            if raw_px is not None:
                confirmed_pxs.append(Decimal(str(raw_px.as_double() if hasattr(raw_px, "as_double") else raw_px)))
        return min(confirmed_pxs) if confirmed_pxs else None

    def arm_initial_stop_on_fill(
        self, instrument_id: InstrumentId, qty: Decimal, stop_price: Decimal,
    ) -> object | None:
        """Arm or expand broker-native GTC `STOP_MARKET` coverage so `covered_qty >= qty` (Broker-ACK gated)."""
        if qty <= Decimal(0) or stop_price <= Decimal(0):
            return None
        open_stops = self.get_open_protective_stop_orders(instrument_id)
        if open_stops:
            if sum((_order_remaining_qty(o) for o in open_stops), Decimal(0)) >= qty:
                if (min_px := self._confirmed_open_stop_min_px(open_stops)) is not None:
                    self._slot._record_confirmed_stop(min_px)
                return open_stops[0]
            return self._expand_existing_stop_coverage(instrument_id, open_stops, qty, stop_price)
        return self._submit_stop_order(instrument_id, qty, stop_price)

    def ensure_coverage_on_start(self, instrument_id: InstrumentId) -> None:
        pos_qty = abs(self._slot.open_position_signed_qty())
        if pos_qty <= Decimal(0) or self.covered_protective_stop_qty(instrument_id) >= pos_qty:
            return
        stop_px = self._slot.current_tightest_stop_price()
        if stop_px is not None and stop_px > Decimal(0):
            self.arm_initial_stop_on_fill(instrument_id, pos_qty, stop_px)

    def _record_pending_modify(self, order: Any, target: Decimal) -> None:
        if (cid := str(getattr(order, "client_order_id", "") or "").strip()):
            self._slot._stop_ack_tracker.record_pending_modify(cid, target)

    def _dispatch_stop_price_modify(
        self, parent: Any, order: Any, target: Decimal, instrument_id: InstrumentId,
    ) -> tuple[str, object | None]:
        if not assert_slot_fence_current(self._slot):
            return "FAILED", None
        cid = str(getattr(order, "client_order_id", "") or "").strip()
        self._record_pending_modify(order, target)
        try:
            parent.modify_order(order, trigger_price=format_price_from_cache(self._parent_cache(), target, instrument_id))
        except Exception as exc:
            if cid:
                self._slot._stop_ack_tracker.on_modify_rejected(cid)
            _log.warning("modify_order failed for %s stop=%s: %s", instrument_id, target, exc)
            return "FAILED", None
        return "DISPATCHED", order

    def replace_stop_price_detailed(self, new_stop_price: float, instrument_id: InstrumentId) -> tuple[str, object | None]:
        pos_qty = abs(self._slot.open_position_signed_qty())
        if pos_qty <= Decimal(0):
            return "NO_POSITION", None
        target = Decimal(f"{float(new_stop_price):.4f}")
        prev = self._slot.current_tightest_stop_price()
        if prev is not None and target <= prev:
            return "UNCHANGED_NOOP", None
        parent = self._slot._parent_sleeve
        open_stops = self.get_open_protective_stop_orders(instrument_id)
        if parent is not None and open_stops and callable(getattr(parent, "modify_order", None)):
            return self._dispatch_stop_price_modify(parent, open_stops[0], target, instrument_id)
        submitted = self._submit_stop_order(instrument_id, pos_qty, target)
        return ("FAILED", None) if submitted is None else ("DISPATCHED", submitted)

    def replace_stop_price(self, new_stop_price: float, instrument_id: InstrumentId) -> object | None:
        status, res = self.replace_stop_price_detailed(new_stop_price, instrument_id)
        return res if status in ("DISPATCHED", "UNCHANGED_NOOP") else None

    def replace_stops_after_corporate_action(
        self, instrument_id: InstrumentId, qty: Decimal, stop_price: Decimal,
    ) -> object | None:
        if not assert_slot_fence_current(self._slot):
            return None
        parent = self._slot._parent_sleeve
        if parent is None:
            return None
        for existing in self.get_open_protective_stop_orders(instrument_id):
            if callable(getattr(parent, "cancel_order", None)):
                parent.cancel_order(existing)
        return self._submit_stop_order(instrument_id, qty, stop_price)

    def _trigger_fail_closed_exit(self, instrument_id: InstrumentId, reason: str, qty: Decimal, _ref_px: float) -> None:
        _log.critical("Slot fail-closed exit triggered for %s (%s, qty=%s)", instrument_id, reason, qty)
        self._slot.trigger_thesis_invalidated_exit(execute_immediately=True, reason_tag=reason)


def _order_status_upper(order: object) -> str:
    status_fn = getattr(order, "status_string", None)
    if callable(status_fn):
        return str(status_fn() or "").strip().upper()
    st = getattr(order, "status", None)
    raw = st.name if hasattr(st, "name") else (str(st) if st is not None else "")
    return raw.strip().upper().split(".")[-1]


def _order_dedup_key(order: object) -> str:
    raw = getattr(order, "client_order_id", None)
    cid = str(raw).strip() if raw else ""
    return cid or str(id(order))


def _open_only_order_keys(slot: SleeveSymbolSlot, instrument_id: InstrumentId | None = None) -> frozenset[str]:
    cache = slot.cache
    fn = getattr(cache, "orders_open", None) if cache is not None else None
    if not callable(fn):
        return frozenset()
    target_inst = instrument_id or slot.instrument_id
    return frozenset(_order_dedup_key(order) for order in (fn(instrument_id=target_inst) or ()))


def _collect_open_and_inflight_orders(
    slot: SleeveSymbolSlot, instrument_id: InstrumentId | None = None,
) -> tuple[object, ...]:
    cache = slot.cache
    if cache is None:
        return ()
    target_inst = instrument_id or slot.instrument_id
    by_key: dict[str, object] = {}
    for method in ("orders_open", "orders_inflight"):
        fn = getattr(cache, method, None)
        orders = fn(instrument_id=target_inst) if callable(fn) else ()
        for order in orders or ():
            by_key.setdefault(_order_dedup_key(order), order)
    return tuple(by_key.values())


def _is_open_buy_entry_order(order: object) -> bool:
    if hasattr(order, "is_reduce_only") and bool(order.is_reduce_only):
        return False
    otype = str(order.order_type) if hasattr(order, "order_type") else ""
    if "STOP" in otype.upper():
        return False
    raw_side = order.side if hasattr(order, "side") else (order.order_side if hasattr(order, "order_side") else "")
    return "BUY" in str(raw_side).upper()


def _derive_slot_entry_remainder_state(slot: SleeveSymbolSlot) -> EntryRemainderState:
    has_cancel_pending = False
    for order in _collect_open_and_inflight_orders(slot):
        if not _is_open_buy_entry_order(order):
            continue
        status = _order_status_upper(order)
        if status in _TERMINAL_ENTRY_STATUSES:
            continue
        if status == "PENDING_CANCEL":
            has_cancel_pending = True
            continue
        return EntryRemainderState.OPEN
    return EntryRemainderState.CANCEL_PENDING if has_cancel_pending else EntryRemainderState.NONE


def _resolve_slot_protection_context(
    slot: SleeveSymbolSlot, pos_qty: Decimal, now_ns: int, remainder_state: EntryRemainderState,
) -> EntryProtectionContext:
    spine = slot._safety_spine
    pos_key = (
        getattr(spine, "position_key", None)
        or PositionKey(broker=BrokerId.ALPACA, environment=Environment.PAPER, symbol=slot.symbol)
    )
    now_fn = getattr(spine, "now_instant_fn", None) if spine is not None else None
    issued_session = (
        now_fn().trading_session
        if callable(now_fn)
        else datetime.fromtimestamp(now_ns / 1_000_000_000, tz=_ET_ZONE).date()
    )
    lot_id = slot._resolve_live_lot_id() or LotId(f"slot:{slot.symbol}")
    stop_px = slot.current_tightest_stop_price() or Decimal(0)
    stop_state = StopCoverageState.REJECTED if slot._stop_rejected else StopCoverageState.UNARMED
    return EntryProtectionContext(
        lot=lot_id,
        position_key=pos_key,
        filled_qty=pos_qty,
        stop_price=stop_px,
        first_fill_ns=int(slot._first_unprotected_fill_ns or now_ns),
        now_ns=int(now_ns),
        issued_session=issued_session,
        stop_state=stop_state,
        remainder_state=remainder_state,
    )


def _execute_slot_protection_actions(
    slot: SleeveSymbolSlot, pos_qty: Decimal, actions: tuple[object, ...],
) -> None:
    for action in actions:
        if isinstance(action, CancelRemainingEntryAction):
            slot.cancel_all_working_entries()
        elif isinstance(action, ArmStopAction):
            slot.protective_stop_manager.arm_initial_stop_on_fill(slot.instrument_id, pos_qty, action.stop_price)


def _maybe_retry_cancel_pending(
    slot: SleeveSymbolSlot, remainder_state: EntryRemainderState, now_ns: int,
) -> None:
    if remainder_state is not EntryRemainderState.CANCEL_PENDING:
        return
    if int(now_ns) - int(slot._first_unprotected_fill_ns or now_ns) < _CANCEL_REMAINDER_START_NS:
        return
    last_retry = int(slot._last_cancel_retry_ns) if hasattr(slot, "_last_cancel_retry_ns") else 0
    if last_retry > 0 and int(now_ns) - last_retry < _CANCEL_RETRY_INTERVAL_NS:
        return
    slot.cancel_all_working_entries()
    if hasattr(slot, "_last_cancel_retry_ns"):
        slot._last_cancel_retry_ns = int(now_ns)


def evaluate_slot_t_naked(slot: SleeveSymbolSlot, now_ns: int) -> None:
    """Enforce `EntryProtectionProtocol` (`WashTradePolicy.REJECT_OPPOSITE_OPEN`, `T_naked <= 60s`) for a `SleeveSymbolSlot`."""
    if is_exit_router_executing_for_slot(slot):
        slot._first_unprotected_fill_ns = None
        return
    pos_qty = abs(slot.open_position_signed_qty())
    if pos_qty <= Decimal(0) or slot.protective_stop_manager.confirmed_protective_stop_qty(slot.instrument_id) >= pos_qty:
        slot._first_unprotected_fill_ns = None
        slot._stop_rejected = False
        return
    if slot._first_unprotected_fill_ns is None:
        slot._first_unprotected_fill_ns = int(now_ns)
    remainder_state = _derive_slot_entry_remainder_state(slot)
    plan = _SLOT_ENTRY_PROTECTION.plan_actions(_resolve_slot_protection_context(slot, pos_qty, now_ns, remainder_state))
    _execute_slot_protection_actions(slot, pos_qty, plan.actions)
    _maybe_retry_cancel_pending(slot, remainder_state, now_ns)
    if slot.protective_stop_manager.confirmed_protective_stop_qty(slot.instrument_id) >= pos_qty:
        slot._first_unprotected_fill_ns = None
        slot._stop_rejected = False
        return
    timed_out = int(now_ns) - int(slot._first_unprotected_fill_ns) >= _T_NAKED_TIMEOUT_NS
    if plan.unrecoverable_exit is not None or timed_out:
        _log.critical(
            "Unrecoverable entry protection / T_naked breach for sleeve slot %s (qty=%s, rejected=%s, remainder=%s); triggering fail-closed exit",
            slot.symbol, pos_qty, slot._stop_rejected, remainder_state.value,
        )
        slot.trigger_thesis_invalidated_exit(execute_immediately=True, reason_tag="PROTECTIVE_COVERAGE_UNRECOVERABLE")


def update_slot_chandelier_ratchet(slot: SleeveSymbolSlot, bar: Bar) -> None:
    """Monotonically ratchet a slot's protective stop using daily ATR Chandelier HWM."""
    if slot._in_warmup or slot._exit_kind is not ExitAndStopKind.HORIZON_TIME_PLUS_CHANDELIER_STOP:
        return
    if slot.open_position_signed_qty() <= Decimal(0):
        return
    daily_atr = slot.resolve_daily_atr_14()
    if daily_atr <= 0.0:
        return
    bar_high = float(bar.high.as_double())
    if slot._chandelier_hwm is None or bar_high > slot._chandelier_hwm:
        slot._chandelier_hwm = bar_high
    candidate = slot._chandelier_hwm - (_DEFAULT_CHANDELIER_ATR_MULT * daily_atr)
    if candidate <= 0.0:
        return
    cur = slot.current_tightest_stop_price()
    min_step = _DEFAULT_CHANDELIER_COLLAR_ATR * daily_atr
    if cur is not None and candidate < float(cur) + min_step:
        return
    slot.protective_stop_manager.replace_stop_price_detailed(candidate, slot.instrument_id)


__all__ = [
    "SlotProtectiveStopAdapter",
    "assert_slot_fence_current",
    "bar_type_for_config",
    "evaluate_slot_t_naked",
    "is_exit_router_executing_for_slot",
    "update_slot_chandelier_ratchet",
]
