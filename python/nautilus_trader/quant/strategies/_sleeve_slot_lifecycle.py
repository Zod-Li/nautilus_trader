"""Broker-ACK gated stop lifecycle and entry-protection routing for `SleeveSymbolSlot`."""

from __future__ import annotations

import logging
import time
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Any


if TYPE_CHECKING:
    from nautilus_trader.quant.strategies._sleeve_symbol_slots import SleeveSymbolSlot


_log = logging.getLogger(__name__)
_ACCEPTED_CACHE_STATUSES = frozenset(("ACCEPTED", "OPEN", "PARTIALLY_FILLED", "TRIGGERED", "PENDING_UPDATE"))
_UNCONFIRMED_CACHE_STATUSES = frozenset(
    ("INITIALIZED", "SUBMITTED", "PENDING_CANCEL", "FILLED", "CANCELED", "CANCELLED", "EXPIRED", "REJECTED", "DENIED")
)


def _event_cid(event: Any) -> str:
    raw = getattr(event, "client_order_id", None)
    return str(raw).strip() if raw is not None else ""


def _order_trigger_price(order: Any) -> Decimal | None:
    for attr in ("trigger_price", "stop_price", "price"):
        raw = getattr(order, attr, None)
        if raw is None:
            continue
        try:
            val = Decimal(str(raw.as_double() if hasattr(raw, "as_double") else raw))
        except Exception:
            continue
        if val > Decimal(0):
            return val
    return None


def _normalized_order_status(order: Any) -> str:
    status_fn = getattr(order, "status_string", None)
    if callable(status_fn):
        return str(status_fn() or "").strip().upper()
    st = getattr(order, "status", None)
    raw = st.name if hasattr(st, "name") else (str(st) if st is not None else "")
    return raw.strip().upper().split(".")[-1]


def _is_order_broker_accepted(order: Any) -> bool:
    return _normalized_order_status(order) in _ACCEPTED_CACHE_STATUSES


def _is_cancel_owned_by_router(slot: SleeveSymbolSlot, cid: str) -> bool:
    spine = slot._safety_spine
    if spine is None or spine.exit_router is None or spine.position_key is None:
        return False
    if bool(spine.exit_router.is_cancel_owned_by_router(spine.position_key, cid)):
        return True
    has_exec = getattr(spine.exit_router, "has_active_execution_ticket", None)
    return bool(callable(has_exec) and has_exec(spine.position_key))


def _seed_existing_stops_from_cache(slot: SleeveSymbolSlot) -> None:
    """Seed any pre-restart broker-native open protective stops into `SlotStopAckTracker`."""
    for order in slot.protective_stop_manager.get_open_protective_stop_orders(slot.instrument_id):
        cid = _event_cid(order)
        if cid and not slot._stop_ack_tracker.is_tracked_stop(cid):
            px = _order_trigger_price(order)
            if px is not None and px > Decimal(0):
                slot._stop_ack_tracker.seed_existing_stop(cid, px, accepted=_is_order_broker_accepted(order))


class SlotStopAckTracker:
    """Tracks protective stop orders for a slot with strict Broker-ACK confirmation gating."""

    def __init__(self) -> None:
        self._pending: dict[str, Decimal] = {}
        self._confirmed: dict[str, Decimal] = {}
        self._confirmed_price: float | None = None

    @property
    def confirmed_stop_price(self) -> float | None:
        return self._confirmed_price

    def is_tracked_stop(self, cid: str) -> bool:
        return bool(cid) and (cid in self._pending or cid in self._confirmed)

    def seed_existing_stop(self, cid: str, stop_price: Decimal, *, accepted: bool) -> None:
        if not cid or stop_price <= Decimal(0):
            return
        if accepted:
            self._confirmed[cid] = stop_price
            self._recompute_confirmed_price()
        else:
            self._pending[cid] = stop_price

    def record_submitted_stop(self, cid: str, stop_price: Decimal) -> None:
        if cid and stop_price > Decimal(0):
            self._pending[cid] = stop_price

    def record_pending_modify(self, cid: str, stop_price: Decimal) -> None:
        if cid and stop_price > Decimal(0):
            self._pending[cid] = stop_price

    def _recompute_confirmed_price(self) -> None:
        if not self._confirmed:
            self._confirmed_price = None
            return
        # Conservative weakest-protection floor (matches SQL `v_position_protection` MIN(stop_price)).
        self._confirmed_price = float(min(self._confirmed.values()))

    def on_order_accepted(self, cid: str, fallback_px: Decimal | None) -> Decimal | None:
        if not cid:
            return None
        px = fallback_px if (fallback_px is not None and fallback_px > Decimal(0)) else self._pending.pop(cid, None)
        if px is None or px <= Decimal(0):
            return None
        self._pending.pop(cid, None)
        self._confirmed[cid] = px
        self._recompute_confirmed_price()
        return Decimal(str(self._confirmed_price)) if self._confirmed_price is not None else px

    def on_order_updated(self, cid: str, updated_px: Decimal | None) -> Decimal | None:
        if not cid or not self.is_tracked_stop(cid):
            return None
        pending_px = self._pending.get(cid)
        if updated_px is not None and updated_px > Decimal(0):
            self._confirmed[cid] = updated_px
            if pending_px is not None and updated_px == pending_px:
                self._pending.pop(cid, None)
        elif pending_px is not None and pending_px > Decimal(0):
            self._confirmed[cid] = pending_px
            self._pending.pop(cid, None)
        else:
            return None
        self._recompute_confirmed_price()
        return Decimal(str(self._confirmed_price)) if self._confirmed_price is not None else None

    def on_modify_rejected(self, cid: str) -> bool:
        return self._pending.pop(cid, None) is not None

    def on_order_terminal(self, cid: str) -> bool:
        was_pending = self._pending.pop(cid, None) is not None
        was_confirmed = self._confirmed.pop(cid, None) is not None
        if was_confirmed:
            self._recompute_confirmed_price()
        return was_pending or was_confirmed

    def reset(self) -> None:
        self._pending.clear()
        self._confirmed.clear()
        self._confirmed_price = None


def _handle_stop_accepted_or_updated(
    slot: SleeveSymbolSlot, event_kind: str, cid: str, event: Any,
) -> None:
    tracker = slot._stop_ack_tracker
    px = _order_trigger_price(event)
    confirmed_px = (
        tracker.on_order_accepted(cid, px)
        if event_kind == "accepted"
        else tracker.on_order_updated(cid, px)
    )
    if confirmed_px is not None:
        slot._stop_rejected = False
        slot._record_confirmed_stop(confirmed_px)


def _handle_stop_lost(slot: SleeveSymbolSlot, event_kind: str, cid: str, now_ns: int) -> None:
    router_owned = _is_cancel_owned_by_router(slot, cid)
    slot._stop_ack_tracker.on_order_terminal(cid)
    slot._sync_confirmed_stop_from_tracker()
    if router_owned:
        return
    pos_qty = abs(slot.open_position_signed_qty())
    if pos_qty <= Decimal(0):
        return
    if event_kind in ("rejected", "denied"):
        slot._stop_rejected = True
    _log.warning(
        "Sleeve slot %s lost protective stop %s (%s) with open_qty=%s; driving EntryProtectionProtocol",
        slot.symbol,
        cid,
        event_kind,
        pos_qty,
    )
    slot.evaluate_entry_protection_at(now_ns)


def _handle_modify_rejected(slot: SleeveSymbolSlot, cid: str) -> None:
    was_pending = slot._stop_ack_tracker.on_modify_rejected(cid)
    if not was_pending or _is_cancel_owned_by_router(slot, cid):
        return
    _log.warning("Sleeve slot %s stop modify rejected for %s; checking residual coverage", slot.symbol, cid)
    pos_qty = abs(slot.open_position_signed_qty())
    if pos_qty > Decimal(0) and slot.protective_stop_manager.covered_protective_stop_qty(slot.instrument_id) < pos_qty:
        slot.protective_stop_manager.ensure_coverage_on_start(slot.instrument_id)


def route_slot_order_event(slot: SleeveSymbolSlot, event_kind: str, event: Any) -> None:
    """Route all 8 Nautilus order lifecycle callbacks cleanly with Broker-ACK stop gating."""
    cid = _event_cid(event)
    if not cid:
        return
    _seed_existing_stops_from_cache(slot)
    if event_kind in ("accepted", "updated"):
        if slot._stop_ack_tracker.is_tracked_stop(cid):
            _handle_stop_accepted_or_updated(slot, event_kind, cid, event)
        return
    if event_kind == "cancel_rejected":
        if slot._stop_ack_tracker.is_tracked_stop(cid):
            _log.warning("Sleeve slot %s protective stop cancel rejected for %s", slot.symbol, cid)
        return
    if event_kind == "modify_rejected":
        _handle_modify_rejected(slot, cid)
        return
    if event_kind in ("rejected", "denied", "canceled", "expired"):
        if slot._stop_ack_tracker.is_tracked_stop(cid):
            now_ns = int(getattr(event, "ts_event", 0) or time.time_ns())
            _handle_stop_lost(slot, event_kind, cid, now_ns)


def is_stop_order_confirmed_in_cache(slot: SleeveSymbolSlot, order: Any) -> bool:
    status = _normalized_order_status(order)
    if status in _UNCONFIRMED_CACHE_STATUSES:
        return False
    cid = _event_cid(order)
    if cid and cid in slot._stop_ack_tracker._confirmed:
        return True
    return status in _ACCEPTED_CACHE_STATUSES


__all__ = [
    "SlotStopAckTracker",
    "is_stop_order_confirmed_in_cache",
    "route_slot_order_event",
]
