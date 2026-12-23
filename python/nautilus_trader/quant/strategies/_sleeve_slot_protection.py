"""Protective stop, `T_naked` supervision, and Chandelier ratchet helpers for `SleeveSymbolSlot`."""

from __future__ import annotations

import logging
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Any

from quant_kernel.contracts import ExitAndStopKind

from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TriggerType
from nautilus_trader.quant.strategies._sleeve_slot_lifecycle import is_stop_order_confirmed_in_cache
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig
from nautilus_trader.quant.strategies.cache_price_and_tca import format_price_from_cache


if TYPE_CHECKING:
    from nautilus_trader.quant.strategies._sleeve_symbol_slots import SleeveSymbolSlot


_log = logging.getLogger(__name__)
_T_NAKED_TIMEOUT_NS: int = 60_000_000_000
_DEFAULT_CHANDELIER_ATR_MULT: float = 3.0
_DEFAULT_CHANDELIER_COLLAR_ATR: float = 0.25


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
        cache = self._parent_cache()
        if cache is None or not callable(getattr(cache, "orders_open", None)):
            return ()
        orders = cache.orders_open(instrument_id=instrument_id) or ()
        return tuple(o for o in orders if "STOP" in str(getattr(o, "order_type", "")).upper())

    def covered_protective_stop_qty(self, instrument_id: InstrumentId) -> Decimal:
        """Return total remaining open quantity covered by broker-native protective stop orders."""
        return sum((_order_remaining_qty(o) for o in self.get_open_protective_stop_orders(instrument_id)), Decimal(0))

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


def evaluate_slot_t_naked(slot: SleeveSymbolSlot, now_ns: int) -> None:
    """Enforce `T_naked <= 60s` full-qty entry protection supervision for a `SleeveSymbolSlot`."""
    pos_qty = abs(slot.open_position_signed_qty())
    if pos_qty <= Decimal(0):
        slot._first_unprotected_fill_ns = None
        return
    if slot.protective_stop_manager.covered_protective_stop_qty(slot.instrument_id) >= pos_qty:
        slot._first_unprotected_fill_ns = None
        return
    if slot._first_unprotected_fill_ns is None:
        slot._first_unprotected_fill_ns = int(now_ns)
    slot.protective_stop_manager.ensure_coverage_on_start(slot.instrument_id)
    if slot.protective_stop_manager.covered_protective_stop_qty(slot.instrument_id) >= pos_qty:
        slot._first_unprotected_fill_ns = None
        return
    if int(now_ns) - int(slot._first_unprotected_fill_ns) >= _T_NAKED_TIMEOUT_NS:
        _log.critical(
            "T_naked breach (>60s uncovered qty) for sleeve slot %s (qty=%s); triggering fail-closed exit",
            slot.symbol,
            pos_qty,
        )
        slot.trigger_thesis_invalidated_exit(
            execute_immediately=True,
            reason_tag="T_NAKED_ENTRY_PROTECTION_BREACH",
        )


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
    "bar_type_for_config",
    "evaluate_slot_t_naked",
    "update_slot_chandelier_ratchet",
]
