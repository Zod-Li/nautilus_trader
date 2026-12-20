"""Single-ownership FSM coordinator for active and partially filled entry tracking."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal

from nautilus_trader.model import InstrumentId
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import _TERMINAL_ORDER_STATUSES
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryCancelRejectEvent
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryFillUpdate
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryProtectionWiring
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import RetiredEntryMeta
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import TrackedEntryRecord
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import _dispatch_cancel_cascade
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import _has_open_entry_order
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import _is_order_obj_terminal
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import _is_safe_exit_active
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import _is_stop_confirmed
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import _resolve_remainder_state
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import _resolve_stop_coverage
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import inst_symbol
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import order_filled_qty
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import order_leaves_qty
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import root_client_order_id
from nautilus_trader.quant.strategies.entry_models import EntryHostPort
from nautilus_trader.quant.strategies.entry_protection import EntryProtectionPhase
from nautilus_trader.quant.strategies.entry_protection import EntryRemainderState
from nautilus_trader.quant.strategies.entry_protection import StopCoverageState


_MAX_TOMBSTONES = 64
_ALREADY_GONE_TOKENS = (
    "already", "filled", "canceled", "cancelled", "closed", "unknown order", "not found", "gone",
)


@dataclass(frozen=True, slots=True)
class EntryRetireOptions:
    """Options controlling retirement tombstone preservation and pending-stop cleanup."""

    save_tombstone: bool = False
    clear_pending_fn: Callable[[str], None] | None = None


class EntryProtectionCoordinator:
    """Single-ownership FSM coordinator for `_active` entry tracking and bounded tombstones."""

    def __init__(self) -> None:
        self._active: dict[str, TrackedEntryRecord] = {}
        self._tombstones: dict[str, RetiredEntryMeta] = {}

    @property
    def active(self) -> dict[str, TrackedEntryRecord]:
        return self._active

    def register_active(self, rec: TrackedEntryRecord) -> None:
        self._active[str(rec.inst)] = rec
        self._tombstones.pop(rec.cid, None)

    def find_by_cid(self, cid: str) -> tuple[str, TrackedEntryRecord] | None:
        rcid = root_client_order_id(cid)
        for k, rec in self._active.items():
            if rec.cid in (cid, rcid):
                return k, rec
        return None

    def is_tracking_cid(self, cid: str) -> bool:
        return self.find_by_cid(cid) is not None

    def has_partial_fill_for_cid(self, cid: str) -> bool:
        found = self.find_by_cid(cid)
        return bool(found is not None and found[1].filled_qty > Decimal(0))

    def last_fill_context(self, cid: str) -> tuple[float | None, int]:
        found = self.find_by_cid(cid)
        return (found[1].last_fill_px, found[1].last_fill_ts_ns) if found is not None else (None, 0)

    def initial_pos_qty_for(self, cid: str) -> Decimal:
        found = self.find_by_cid(cid)
        return found[1].initial_pos_qty if found is not None else Decimal(0)

    def _save_tombstone(self, rec: TrackedEntryRecord) -> None:
        self._tombstones.pop(rec.cid, None)
        self._tombstones[rec.cid] = RetiredEntryMeta(
            cid=rec.cid,
            inst=rec.inst,
            bar_seq=rec.bar_seq,
            target_qty=rec.target_qty,
            initial_pos_qty=rec.initial_pos_qty,
            stop_price_hint=rec.stop_price_hint,
            lot_id=rec.lot_id,
            filled_qty=rec.filled_qty,
            fill_events_qty=rec.fill_events_qty,
        )
        while len(self._tombstones) > _MAX_TOMBSTONES:
            self._tombstones.pop(next(iter(self._tombstones)), None)

    def retire_record(
        self,
        inst_key: str,
        wiring: EntryProtectionWiring | None,
        options: EntryRetireOptions | None = None,
    ) -> bool:
        rec = self._active.pop(inst_key, None)
        if rec is None:
            return False
        opts = options or EntryRetireOptions()
        if opts.save_tombstone:
            self._save_tombstone(rec)
        if opts.clear_pending_fn is not None:
            opts.clear_pending_fn(rec.cid)
        elif wiring is not None and wiring.clear_pending_stop_fn is not None:
            wiring.clear_pending_stop_fn(rec.cid)
        return True

    def should_retire_armed(
        self,
        host: EntryHostPort,
        rec: TrackedEntryRecord,
        wiring: EntryProtectionWiring | None,
    ) -> bool:
        if rec.filled_qty <= Decimal(0) or _resolve_remainder_state(host, rec) != EntryRemainderState.NONE:
            return False
        if wiring is not None and wiring.should_submit_stop_fn is not None and not wiring.should_submit_stop_fn():
            return True
        if rec.stop_rejected:
            return False
        return _resolve_stop_coverage(rec, wiring) == StopCoverageState.ARMED and _is_stop_confirmed(rec, wiring)

    def _resurrect_from_tombstone(self, cid: str) -> TrackedEntryRecord | None:
        rcid = root_client_order_id(cid)
        meta = self._tombstones.get(cid) or self._tombstones.get(rcid)
        if meta is None:
            return None
        existing = self._active.get(str(meta.inst))
        if existing is not None and existing.cid != meta.cid:
            return None
        self._tombstones.pop(meta.cid, None)
        rec = TrackedEntryRecord(
            cid=meta.cid,
            inst=meta.inst,
            bar_seq=meta.bar_seq,
            target_qty=meta.target_qty,
            filled_qty=meta.filled_qty,
            fill_events_qty=meta.fill_events_qty,
            lot_id=meta.lot_id,
            remainder_terminal=True,
            stop_price_hint=meta.stop_price_hint,
            initial_pos_qty=meta.initial_pos_qty,
            phase=EntryProtectionPhase.PARTIAL_OPEN,
        )
        self._active[str(meta.inst)] = rec
        return rec

    @staticmethod
    def _apply_fill_timestamps(rec: TrackedEntryRecord, eff_ts: int) -> None:
        if eff_ts <= 0:
            return
        rec.last_fill_ts_ns = eff_ts
        if rec.filled_qty > Decimal(0) and rec.first_fill_ns <= 0:
            rec.first_fill_ns = eff_ts

    @staticmethod
    def _apply_fill_metadata(rec: TrackedEntryRecord, upd: EntryFillUpdate, eff_ts: int) -> None:
        EntryProtectionCoordinator._apply_fill_timestamps(rec, eff_ts)
        if upd.fill_price is not None and upd.fill_price > 0.0:
            rec.last_fill_px = float(upd.fill_price)
        if upd.stop_price_hint is not None and upd.stop_price_hint > Decimal(0):
            rec.stop_price_hint = upd.stop_price_hint
        if rec.phase == EntryProtectionPhase.WORKING_UNFILLED and rec.filled_qty > Decimal(0):
            rec.phase = EntryProtectionPhase.PARTIAL_OPEN

    @staticmethod
    def _is_entry_fully_filled(rec: TrackedEntryRecord, upd: EntryFillUpdate) -> bool:
        return (upd.cid == rec.cid and upd.is_full) or (rec.target_qty > Decimal(0) and rec.filled_qty >= rec.target_qty)

    def on_fill(self, upd: EntryFillUpdate, default_ts_ns: int) -> TrackedEntryRecord | None:
        found = self.find_by_cid(upd.cid)
        rec = found[1] if found is not None else self._resurrect_from_tombstone(upd.cid)
        if rec is None:
            return None
        delta = max(Decimal(0), upd.fill_qty)
        if delta > Decimal(0):
            rec.fill_events_qty += delta
            rec.filled_qty = max(rec.filled_qty, rec.fill_events_qty)
        elif upd.is_full and rec.target_qty > rec.filled_qty:
            rec.filled_qty = rec.target_qty
        self._apply_fill_metadata(rec, upd, upd.event_ts_ns or default_ts_ns)
        if self._is_entry_fully_filled(rec, upd):
            rec.remainder_terminal = True
            rec.canceling = False
        return rec

    def on_entry_terminal(
        self,
        host: EntryHostPort,
        cid: str,
        cached_filled_qty: Decimal,
        wiring: EntryProtectionWiring | None,
    ) -> tuple[str, ...]:
        found = self.find_by_cid(cid)
        if found is None:
            return ()
        k, rec = found
        obj_filled = order_filled_qty(host.lookup_order(rec.cid) if hasattr(host, "lookup_order") else None)
        rec.filled_qty = max(rec.filled_qty, cached_filled_qty, obj_filled)
        if cid == rec.cid:
            rec.remainder_terminal = True
        has_open = _has_open_entry_order(host, rec.inst)
        if rec.filled_qty > Decimal(0):
            if not has_open:
                rec.canceling = False
            return ()
        if has_open:
            return ()
        self.retire_record(k, wiring, EntryRetireOptions(save_tombstone=True))
        return (k,)

    def on_entry_cancel_rejected(self, ev: EntryCancelRejectEvent) -> bool:
        found = self.find_by_cid(ev.cid)
        if found is None:
            return False
        _, rec = found
        rec.filled_qty = max(rec.filled_qty, ev.filled_qty)
        reason_l = ev.reason.lower()
        gone = ev.order_status.upper() in _TERMINAL_ORDER_STATUSES or any(tok in reason_l for tok in _ALREADY_GONE_TOKENS)
        if gone:
            if ev.cid == rec.cid:
                rec.remainder_terminal = True
                rec.canceling = False
            return True
        rec.canceling = False
        rec.cancel_sent_ns = 0
        if rec.filled_qty > Decimal(0) and rec.phase == EntryProtectionPhase.CANCELING_REMAINDER:
            rec.phase = EntryProtectionPhase.PARTIAL_OPEN
        return True

    def on_stop_accepted(self, cid: str) -> bool:
        return any(
            rec.armed_stop_cid == cid or rec.phase == EntryProtectionPhase.ARMING_PENDING_ACK
            for rec in self._active.values()
        )

    def rebind_armed_stop_cid(self, old_cid: str, new_cid: str, inst_key: str = "") -> bool:
        if not new_cid:
            return False
        rebound = False
        for k, rec in self._active.items():
            if rec.phase != EntryProtectionPhase.ARMING_PENDING_ACK:
                continue
            if rec.armed_stop_cid in (old_cid, None, "") or (inst_key and k == inst_key):
                rec.armed_stop_cid = new_cid
                rebound = True
        return rebound

    def on_stop_rejected(self, cid: str, wiring: EntryProtectionWiring | None) -> bool:
        matched = False
        for rec in self._active.values():
            if rec.phase == EntryProtectionPhase.ARMING_PENDING_ACK and rec.armed_stop_cid in (cid, None, ""):
                if _is_safe_exit_active(rec.inst, wiring):
                    rec.exit_dispatched = True
                    rec.phase = EntryProtectionPhase.UNRECOVERABLE_EXIT_DISPATCHED
                else:
                    rec.stop_rejected = True
                    matched = True
        return matched

    @staticmethod
    def _cancel_untracked_orders(host: EntryHostPort, inst: InstrumentId, wiring: EntryProtectionWiring | None) -> None:
        for o in host.list_open_entry_orders(inst):
            host.dispatch_cancel_order(o)
        if wiring is not None and wiring.cancel_symbol_entries_fn is not None and (sym := inst_symbol(inst)):
            wiring.cancel_symbol_entries_fn(sym)

    @staticmethod
    def _is_sync_canceled_zero_fill(host: EntryHostPort, rec: TrackedEntryRecord) -> bool:
        obj = host.lookup_order(rec.cid) if hasattr(host, "lookup_order") else None
        if rec.filled_qty > Decimal(0) or order_filled_qty(obj) > Decimal(0):
            return False
        return obj is not None and _is_order_obj_terminal(obj) and not _has_open_entry_order(host, rec.inst)

    def request_cancel(
        self,
        host: EntryHostPort,
        inst: InstrumentId,
        now_ns: int,
        wiring: EntryProtectionWiring | None,
    ) -> None:
        k = str(inst)
        rec = self._active.get(k)
        if rec is None:
            self._cancel_untracked_orders(host, inst, wiring)
            return
        _dispatch_cancel_cascade(host, rec, wiring, now_ns)
        if self._is_sync_canceled_zero_fill(host, rec):
            self.retire_record(k, wiring, EntryRetireOptions(save_tombstone=True))

    @staticmethod
    def _is_zero_fill_order_done(host: EntryHostPort, rec: TrackedEntryRecord, obj: object) -> bool:
        has_l, l_dec = order_leaves_qty(obj)
        return (_is_order_obj_terminal(obj) or (has_l and l_dec <= Decimal(0))) and not _has_open_entry_order(host, rec.inst)

    def _cancel_if_past_valid_until(
        self,
        host: EntryHostPort,
        rec: TrackedEntryRecord,
        now_ns: int,
        vu_ns: int,
        wiring: EntryProtectionWiring | None,
    ) -> None:
        if vu_ns > 0 and now_ns > vu_ns and not rec.canceling and _resolve_remainder_state(host, rec) == EntryRemainderState.OPEN:
            self.request_cancel(host, rec.inst, now_ns, wiring)

    def prune_entry(
        self,
        host: EntryHostPort,
        k: str,
        now_ns: int,
        vu_ns: int,
        wiring: EntryProtectionWiring | None,
    ) -> None:
        rec = self._active.get(k)
        if rec is None:
            return
        if rec.canceling or rec.filled_qty > Decimal(0):
            self._cancel_if_past_valid_until(host, rec, now_ns, vu_ns, wiring)
            return
        obj = host.lookup_order(rec.cid) if hasattr(host, "lookup_order") else None
        if obj is None:
            return
        if (obj_f := order_filled_qty(obj)) > Decimal(0):
            rec.filled_qty = obj_f
            return
        if self._is_zero_fill_order_done(host, rec, obj):
            self.retire_record(k, wiring, EntryRetireOptions(save_tombstone=True))
        elif vu_ns > 0 and now_ns > vu_ns:
            self.request_cancel(host, rec.inst, now_ns, wiring)

    def has_active_or_unprotected(self, host: EntryHostPort, inst: InstrumentId) -> bool:
        """Pure read-only predicate (NEVER mutates `_active`)."""
        rec = self._active.get(str(inst))
        if rec is None:
            return _has_open_entry_order(host, inst)
        if rec.filled_qty > Decimal(0) or rec.canceling:
            return True
        if _has_open_entry_order(host, inst):
            return True
        obj = host.lookup_order(rec.cid) if hasattr(host, "lookup_order") else None
        return obj is not None and not _is_order_obj_terminal(obj)

    def clear_instrument(self, inst: InstrumentId, wiring: EntryProtectionWiring | None) -> None:
        self.retire_record(str(inst), wiring, EntryRetireOptions(save_tombstone=False))

    def clear_all(self) -> None:
        self._active.clear()
        self._tombstones.clear()
