"""Cohesive registry and Broker-ACK ledger for protective stop lifecycles."""

from __future__ import annotations

import math
from collections.abc import Sequence
from decimal import Decimal

from nautilus_trader.model import InstrumentId
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.strategies import protective_stop_models as _m


MAX_STOP_AUDIT_HISTORY = 2048
_TERMINAL_STATUSES = frozenset(("DENIED", "REJECTED", "CANCELED", "EXPIRED", "FILLED"))


def _fifo_put(store: dict[str, object], key: str, value: object) -> None:
    store.pop(key, None)
    store[key] = value
    if len(store) > MAX_STOP_AUDIT_HISTORY:
        store.pop(next(iter(store)), None)


def _matches_stop_side(order: object, host: _m.ProtectiveStopHostPort) -> bool:
    order_inst = getattr(order, "instrument_id", None) or host.primary_instrument_id()
    pos_signed = host.open_position_signed_qty(order_inst)
    is_long = pos_signed > Decimal(0) if pos_signed != Decimal(0) else host.plan_side() == PlanSide.LONG
    side_str = str(getattr(order, "side", getattr(order, "order_side", "")) or "").upper()
    return ("SELL" in side_str) if is_long else ("BUY" in side_str)


def _empty_rb(cid: str = "", timer: str | None = None) -> _m.StopModifyRollbackResult:
    return _m.StopModifyRollbackResult(False, cid, "", Decimal(0), Decimal(0), Decimal(0), timer)


class ProtectiveStopRegistry:
    """Encapsulates active stops, Broker-ACK modify ledger, deferred groups, and entry specs."""

    def __init__(self, ack_timeout_secs: float = _m.DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS) -> None:
        timeout = float(ack_timeout_secs)
        if not math.isfinite(timeout) or timeout <= 0.0:
            raise ValueError(f"ack_timeout_secs must be finite and > 0: {ack_timeout_secs!r}")
        self._ack_timeout_secs: float = timeout
        self._pending_modifies: dict[str, _m.PendingStopModify] = {}
        self._timer_to_cid: dict[str, str] = {}
        self._entry_stops: dict[str, _m.PendingEntryStopSpec] = {}
        self._active_by_inst: dict[str, list[str]] = {}
        self._orders: dict[str, object] = {}
        self._qtys: dict[str, Decimal] = {}
        self._prices: dict[str, float] = {}
        self._primary_cid: str | None = None
        self._primary_qty: float = 0.0
        self._confirmed_px: float | None = None
        self._unconfirmed: dict[str, None] = {}
        self._accepted: dict[str, None] = {}
        self._replaced: dict[str, None] = {}
        self._gone: dict[str, None] = {}
        self._bar_seqs: dict[str, int] = {}
        self._venue_ids: dict[str, object] = {}
        self._pending_sync_by_inst: dict[str, tuple[float, float]] = {}
        self._def_groups: dict[str, _m.DeferredReplaceGroup] = {}
        self._def_by_cid: dict[str, _m.DeferredReplaceGroup] = {}
        self._def_fallback: tuple[float, float] | None = None
        self._audit_cids: list[str] = []

    @property
    def ack_timeout_secs(self) -> float:
        return self._ack_timeout_secs

    @property
    def confirmed_stop_price(self) -> float | None:
        return self._confirmed_px

    @confirmed_stop_price.setter
    def confirmed_stop_price(self, price: float | None) -> None:
        self._confirmed_px = price

    @property
    def primary_stop_cid(self) -> str | None:
        return self._primary_cid

    @property
    def primary_stop_qty(self) -> float:
        return self._primary_qty

    @property
    def stop_order_ids_audit(self) -> tuple[str, ...]:
        return tuple(self._audit_cids)

    @property
    def pending_stop_sync(self) -> tuple[float, float] | None:
        if "*" in self._pending_sync_by_inst:
            return self._pending_sync_by_inst["*"]
        return next(iter(self._pending_sync_by_inst.values()), None)

    def pending_stop_sync_for(self, inst_key: str) -> tuple[float, float] | None:
        return self._pending_sync_by_inst.get(inst_key) or self._pending_sync_by_inst.get("*")

    def set_pending_stop_sync(self, qty: float, stop_px: float, inst_key: str = "") -> None:
        self._pending_sync_by_inst[inst_key or "*"] = (float(qty), float(stop_px))

    def pop_pending_stop_sync(self, inst_key: str = "") -> tuple[float, float] | None:
        if inst_key and inst_key in self._pending_sync_by_inst:
            return self._pending_sync_by_inst.pop(inst_key)
        if "*" in self._pending_sync_by_inst:
            return self._pending_sync_by_inst.pop("*")
        if not inst_key and self._pending_sync_by_inst:
            first_key = next(iter(self._pending_sync_by_inst))
            return self._pending_sync_by_inst.pop(first_key)
        return None

    def active_stops_for(self, inst_key: str) -> tuple[str, ...]:
        return tuple(self._active_by_inst.get(inst_key, ()))

    def set_single_active_stop(self, inst_key: str, cid: str | None) -> None:
        self._active_by_inst[inst_key] = [cid] if cid else []

    def stop_qty_for(self, cid: str) -> Decimal:
        return self._qtys.get(cid, Decimal(0))

    def set_stop_qty_for(self, cid: str, qty: Decimal) -> None:
        self._qtys[cid] = qty

    def stop_price_for(self, cid: str) -> float:
        return self._prices.get(cid, 0.0)

    def stop_order_for(self, cid: str) -> object | None:
        return self._orders.get(cid)

    def register_pending_entry_stop(self, entry_cid: str, spec: _m.PendingEntryStopSpec) -> None:
        if entry_cid:
            self._entry_stops[entry_cid] = spec

    def lookup_pending_entry_stop(self, cid: str) -> tuple[str, _m.PendingEntryStopSpec] | None:
        spec = self._entry_stops.get(cid)
        if spec is not None:
            return cid, spec
        if "-E" not in cid:
            return None
        base_cid = cid.rsplit("-E", 1)[0]
        base_spec = self._entry_stops.get(base_cid)
        return (base_cid, base_spec) if base_spec is not None else None

    def clear_pending_entry_stop(self, entry_cid: str) -> None:
        self._entry_stops.pop(entry_cid, None)
        if "-E" in entry_cid:
            self._entry_stops.pop(entry_cid.rsplit("-E", 1)[0], None)

    def has_pending_entry_stops(self) -> bool:
        return bool(self._entry_stops)

    def clear_pending_entry_stops_for(self, instrument_id: InstrumentId) -> None:
        for pending_cid in [k for k, v in self._entry_stops.items() if str(v.instrument_id) == str(instrument_id)]:
            self._entry_stops.pop(pending_cid, None)

    def register_pending_modify(self, pending: _m.PendingStopModify, order: object | None = None) -> None:
        prev = self._pending_modifies.get(pending.client_order_id)
        if prev is not None:
            self._timer_to_cid.pop(prev.timeout_timer_name, None)
        self._pending_modifies[pending.client_order_id] = pending
        self._timer_to_cid[pending.timeout_timer_name] = pending.client_order_id
        if order is not None:
            self._orders[pending.client_order_id] = order
        if self._primary_cid != pending.client_order_id:
            self._primary_cid = pending.client_order_id

    def pending_modify_for(self, client_order_id: str) -> _m.PendingStopModify | None:
        cid = str(client_order_id or "").strip()
        return self._pending_modifies.get(cid) if cid else None

    def _commit_with_pending(self, cmd: _m.StopModifyAckCommand, pending: _m.PendingStopModify) -> _m.StopModifyAckResult:
        if _m.is_stale_stop_ack(cmd, pending):
            return _m.StopModifyAckResult(_m.StopModifyAckOutcome.STALE_OR_IGNORED, cmd.client_order_id, pending.instrument_id, pending.prior_qty, pending.prior_stop_price, None)
        self._pending_modifies.pop(cmd.client_order_id, None)
        self._timer_to_cid.pop(pending.timeout_timer_name, None)
        c_qty, c_px = cmd.confirmed_qty, cmd.confirmed_stop_price
        eff_qty = c_qty if (c_qty is not None and c_qty > Decimal(0)) else pending.attempted_qty
        eff_px = c_px if (c_px is not None and c_px > Decimal(0)) else pending.attempted_stop_price
        return _m.StopModifyAckResult(_m.StopModifyAckOutcome.COMMITTED_PENDING_MODIFY, cmd.client_order_id, pending.instrument_id, eff_qty, eff_px, pending.timeout_timer_name)

    def commit_broker_ack(self, command: _m.StopModifyAckCommand) -> _m.StopModifyAckResult:
        self._unconfirmed.pop(command.client_order_id, None)
        pending = self._pending_modifies.get(command.client_order_id)
        if pending is not None:
            return self._commit_with_pending(command, pending)
        qty_ok = command.confirmed_qty is not None and command.confirmed_qty > Decimal(0)
        px_ok = command.confirmed_stop_price is not None and command.confirmed_stop_price > Decimal(0)
        outcome = _m.StopModifyAckOutcome.CONFIRMED_WITHOUT_PENDING if (qty_ok or px_ok) else _m.StopModifyAckOutcome.STALE_OR_IGNORED
        return _m.StopModifyAckResult(outcome, command.client_order_id, "", command.confirmed_qty if qty_ok else Decimal(0), command.confirmed_stop_price if px_ok else Decimal(0), None)

    def rollback_on_rejection(self, client_order_id: str) -> _m.StopModifyRollbackResult:
        cid = str(client_order_id or "").strip()
        pending = self._pending_modifies.pop(cid, None) if cid else None
        if pending is None:
            return _empty_rb(cid=cid)
        self._timer_to_cid.pop(pending.timeout_timer_name, None)
        return _m.StopModifyRollbackResult(True, pending.client_order_id, pending.instrument_id, pending.prior_qty, pending.prior_stop_price, pending.attempted_stop_price, pending.timeout_timer_name)

    def rollback_on_timeout(self, timer_name: str) -> _m.StopModifyRollbackResult:
        clean_timer = str(timer_name or "").strip()
        cid = self._timer_to_cid.pop(clean_timer, "") if clean_timer else ""
        return self.rollback_on_rejection(cid) if cid else _empty_rb(timer=clean_timer or None)

    def clear_pending_modifies(self, instrument_id: str = "") -> tuple[str, ...]:
        timers: list[str] = []
        for cid in [c for c, p in self._pending_modifies.items() if not instrument_id.strip() or p.instrument_id == instrument_id.strip()]:
            pending = self._pending_modifies.pop(cid, None)
            if pending is not None:
                self._timer_to_cid.pop(pending.timeout_timer_name, None)
                timers.append(pending.timeout_timer_name)
        return tuple(timers)

    def register_submitted_stop(self, receipt: _m.StopOrderSubmitReceipt, instrument_id: InstrumentId, bar_seq: int) -> None:
        cid = receipt.client_order_id
        self._audit_cids.append(cid)
        if len(self._audit_cids) > MAX_STOP_AUDIT_HISTORY:
            del self._audit_cids[0]
        if receipt.order is not None:
            self._orders[cid] = receipt.order
        self._qtys[cid] = receipt.formatted_qty
        px_f = float(receipt.formatted_stop_price)
        if px_f > 0.0:
            self._prices[cid], self._confirmed_px = px_f, px_f
        self._primary_cid, self._primary_qty = cid, float(receipt.formatted_qty)
        _fifo_put(self._unconfirmed, cid, None)
        _fifo_put(self._bar_seqs, cid, int(bar_seq))
        inst_cids = self._active_by_inst.setdefault(str(instrument_id), [])
        if cid not in inst_cids:
            inst_cids.append(cid)

    def _discard_from_inst(self, cid: str, instrument_id: InstrumentId | None, primary_key: str) -> bool:
        keys = (str(instrument_id),) if instrument_id is not None else tuple(self._active_by_inst.keys())
        affected = False
        for key in keys:
            cids = self._active_by_inst.get(key)
            if cids and cid in cids:
                cids.remove(cid)
            if key == primary_key:
                affected = True
        return affected

    def remove_tracked_stop(self, cid: str, instrument_id: InstrumentId | None, host: _m.ProtectiveStopHostPort) -> None:
        for m in (self._orders, self._qtys, self._prices, self._unconfirmed, self._accepted, self._bar_seqs):
            m.pop(cid, None)
        if (pending := self._pending_modifies.pop(cid, None)) is not None:
            self._timer_to_cid.pop(pending.timeout_timer_name, None)
            host.cancel_ack_timeout(pending.timeout_timer_name)
        if self._primary_cid == cid:
            self._primary_cid, self._primary_qty = None, 0.0
        primary_inst = host.primary_instrument_id()
        primary_key = str(primary_inst)
        affected_primary = self._discard_from_inst(cid, instrument_id, primary_key)
        if affected_primary and not self._active_by_inst.get(primary_key) and host.open_position_signed_qty(primary_inst) == Decimal(0):
            self._confirmed_px = None
            host.on_stop_cleared_when_flat(primary_inst)

    def record_order_accepted(self, cid: str) -> None:
        _fifo_put(self._accepted, cid, None)
        self._unconfirmed.pop(cid, None)

    def is_order_accepted(self, cid: str) -> bool:
        return bool(cid and cid in self._accepted)

    def record_venue_order_id(self, cid: str, venue_id: object) -> None:
        if venue_id is None:
            return
        _fifo_put(self._venue_ids, cid, venue_id)
        tracked = self._orders.get(cid)
        if tracked is not None and getattr(tracked, "venue_order_id", None) is None:
            try:
                tracked.venue_order_id = venue_id
            except (AttributeError, TypeError):
                return

    def apply_confirmed_update(self, cid: str, qty: Decimal, stop_price: Decimal) -> None:
        if qty > Decimal(0):
            self._qtys[cid], self._primary_qty = qty, float(qty)
        if stop_price > Decimal(0):
            px_f = float(stop_price)
            self._prices[cid], self._confirmed_px = px_f, px_f

    def apply_rollback_baseline(self, cid: str, rb: _m.StopModifyRollbackResult) -> tuple[bool, float]:
        if rb.restored_qty > Decimal(0):
            self._qtys[cid], self._primary_qty = rb.restored_qty, float(rb.restored_qty)
        has_prior = rb.restored_stop_price > Decimal(0)
        if has_prior:
            px_f = float(rb.restored_stop_price)
            self._prices[cid], self._confirmed_px = px_f, px_f
        return has_prior, float(rb.attempted_stop_price)

    def mark_replaced_cid(self, old_cid: str, new_cid: str) -> None:
        if old_cid and new_cid and new_cid != old_cid and not new_cid.startswith("deferred-replace-"):
            _fifo_put(self._replaced, old_cid, None)
        if new_cid and not new_cid.startswith("deferred-replace-"):
            self._replaced.pop(new_cid, None)

    def consume_replaced_cid(self, cid: str) -> bool:
        return bool(cid and self._replaced.pop(cid, "MISSING") != "MISSING")

    def mark_cid_gone(self, cid: str) -> None:
        if cid:
            _fifo_put(self._gone, cid, None)

    def is_tracked_stop(self, cid: str) -> bool:
        if not cid:
            return False
        if cid == self._primary_cid or cid in self._pending_modifies or cid in self._orders or cid in self._qtys or cid in self._def_by_cid:
            return True
        return any(cid in cids for cids in self._active_by_inst.values())

    @staticmethod
    def _qualifies_as_working_hard_stop(order: object) -> bool:
        status_u = _m.normalize_order_status(order)
        if status_u in _TERMINAL_STATUSES or status_u in ("HELD", "PENDING_CANCEL"):
            return False
        otype_u = str(getattr(order, "order_type", "") or "").upper()
        if not otype_u:
            return False
        if "TRAILING" in otype_u:
            return False
        if "STOP_LIMIT" in otype_u:
            return status_u in ("TRIGGERED", "STOPPED", "PARTIALLY_FILLED")
        return "STOP" in otype_u

    def _matches_tracked_stop_identity(self, order: object, active_set: set[str] | None) -> bool:
        cid = _m.order_cid(order)
        if bool(cid) and ((active_set is not None and cid in active_set) or cid.startswith("prot_") or cid == self._primary_cid):
            return True
        return _m.matches_stop_tags_or_intent(order)

    def is_protective_stop_order(self, order: object, host: _m.ProtectiveStopHostPort, active_set: set[str] | None = None) -> bool:
        if not self._qualifies_as_working_hard_stop(order):
            return False
        if self._matches_tracked_stop_identity(order, active_set):
            return True
        if "STOP" not in str(getattr(order, "order_type", "") or "").upper():
            return False
        return bool(getattr(order, "is_reduce_only", False)) or _matches_stop_side(order, host)

    def is_order_unconfirmed_submitted(self, order: object, host: _m.ProtectiveStopHostPort) -> bool:
        if order is None:
            return False
        cid, status_str = _m.order_cid(order), _m.normalize_order_status(order)
        if status_str in ("PENDING_CANCEL", "PENDING_UPDATE", "SUBMITTED"):
            return True
        venue_id = getattr(order, "venue_order_id", None) or self._venue_ids.get(cid)
        if status_str != "INITIALIZED" or venue_id is not None or cid in self._accepted:
            return False
        return True if host.is_trader_registered() else (cid in self._unconfirmed and self._bar_seqs.get(cid) == host.post_warmup_bar_seq())

    def _hydrate_stop_qty(self, order: object, cid: str) -> None:
        raw_leaves = getattr(order, "leaves_qty", None) or getattr(order, "quantity", None)
        if raw_leaves is None or cid in self._qtys:
            return
        qty_dec = _m.coerce_decimal(raw_leaves, "0")
        if qty_dec > Decimal(0):
            self._qtys[cid] = qty_dec
            if self._primary_qty <= 0.0:
                self._primary_qty = float(qty_dec)

    def _hydrate_stop_from_live_order(self, order: object, cid: str, inst_key: str, host: _m.ProtectiveStopHostPort) -> None:
        self._orders[cid] = order
        inst_cids = self._active_by_inst.setdefault(inst_key, [])
        if cid not in inst_cids:
            inst_cids.append(cid)
        trig_px = _m.extract_price_float(getattr(order, "trigger_price", None))
        if trig_px > 0.0:
            disp = _m.stop_disposition_from_side(Decimal(0), host.plan_side())
            self._prices[cid] = trig_px
            self._confirmed_px = _m.tighten_stop_price(self._confirmed_px or 0.0, trig_px, disp)
            host.sync_trailing_stop_price(_m.tighten_stop_price(host.current_trailing_stop_price() or 0.0, trig_px, disp))
        self._hydrate_stop_qty(order, cid)
        self._primary_cid = self._primary_cid or cid

    def _collect_live_stops(self, live_orders: tuple[object, ...], host: _m.ProtectiveStopHostPort, inst_key: str, active_set: set[str]) -> tuple[list[object], set[str]]:
        seen: set[str] = set()
        result: list[object] = []
        for order in live_orders:
            cid = _m.order_cid(order)
            if not cid or cid in seen or cid in self._gone or _m.normalize_order_status(order) in _TERMINAL_STATUSES:
                continue
            if self.is_protective_stop_order(order, host, active_set):
                seen.add(cid)
                result.append(order)
                self._hydrate_stop_from_live_order(order, cid, inst_key, host)
        return result, seen

    def _resolve_fallback_stop(self, cid: str, has_live: bool, host: _m.ProtectiveStopHostPort) -> object | None:
        if cid in self._gone:
            return None
        cached = host.lookup_order(self._orders.get(cid) or cid)
        order_obj = cached if cached is not None else self._orders.get(cid)
        if order_obj is None or _m.normalize_order_status(order_obj) in _TERMINAL_STATUSES:
            return None
        return None if (cached is not None and has_live) else order_obj

    def collect_open_stops(self, instrument_id: InstrumentId, host: _m.ProtectiveStopHostPort) -> tuple[object, ...]:
        inst_key = str(instrument_id)
        active_cids = list(self._active_by_inst.get(inst_key, ()))
        if instrument_id == host.primary_instrument_id() and self._primary_cid and self._primary_cid not in active_cids:
            active_cids.append(self._primary_cid)
        live_orders = host.list_open_and_inflight_orders(instrument_id)
        result, seen = self._collect_live_stops(live_orders, host, inst_key, set(active_cids))
        for cid in active_cids:
            fb = None if cid in seen else self._resolve_fallback_stop(cid, bool(live_orders), host)
            if fb is not None:
                seen.add(cid)
                result.append(fb)
        return tuple(result)

    def current_tightest_stop_price(self, instrument_id: InstrumentId, host: _m.ProtectiveStopHostPort) -> Decimal | None:
        candidates: list[Decimal] = []
        _m.append_positive_dec(candidates, host.plan_initial_stop_price())
        _m.append_positive_dec(candidates, host.current_trailing_stop_price())
        _m.append_positive_dec(candidates, self._confirmed_px)
        for stop_order in self.collect_open_stops(instrument_id, host):
            _m.append_positive_dec(candidates, self._prices.get(_m.order_cid(stop_order), 0.0))
            _m.append_positive_dec(candidates, _m.coerce_decimal(getattr(stop_order, "trigger_price", None), "0"))
        if not candidates:
            return None
        return max(candidates) if host.plan_side() == PlanSide.LONG else min(candidates)

    def current_venue_stop_price(self, open_stops: Sequence[object], disp: _m.StopSideDisposition) -> float:
        prices = [p for p in (self._prices.get(_m.order_cid(s), 0.0) for s in open_stops) if p > 0.0]
        if self._confirmed_px is not None and float(self._confirmed_px) > 0.0:
            prices.append(float(self._confirmed_px))
        if not prices:
            return 0.0
        return max(prices) if disp is _m.StopSideDisposition.LONG else min(prices)

    def is_atomic_modify_noop(self, cid: str, qty_dec: Decimal, rounded_px: float, tick_dec: Decimal) -> bool:
        if not cid or cid in self._pending_modifies or cid not in self._prices:
            return False
        px_close = abs(rounded_px - self._prices[cid]) < float(tick_dec) * 0.5
        return px_close and abs(float(qty_dec) - float(self._qtys.get(cid, Decimal(0)))) <= 1e-6

    def resolve_desired_qty(self, inst: InstrumentId, open_stops: Sequence[object], host: _m.ProtectiveStopHostPort) -> Decimal:
        abs_pos = abs(host.open_position_signed_qty(inst)) or host.entry_filled_qty(inst)
        if abs_pos > Decimal(0):
            return abs_pos
        if open_stops:
            first_cid = _m.order_cid(open_stops[0])
            return self._qtys.get(first_cid, Decimal(0)) or _m.order_qty_or_default(open_stops[0], Decimal(0))
        return Decimal(f"{self._primary_qty:.6f}") if self._primary_qty > 0.0 else Decimal(0)

    def _default_resync_pair(self, inst: InstrumentId, stop_f: float, cur_px: float, host: _m.ProtectiveStopHostPort) -> tuple[float, float]:
        pos_f = host.current_position_qty(inst)
        disp = _m.stop_disposition_from_side(host.open_position_signed_qty(inst), host.plan_side())
        desired = _m.tighten_stop_price(float(self._confirmed_px or cur_px), host.current_trailing_stop_price(), disp)
        return (pos_f if pos_f > 0.0 else stop_f), (desired if desired > 0.0 else cur_px)

    def resolve_resync_target(self, inst: InstrumentId, cid: str, base_px: float, host: _m.ProtectiveStopHostPort) -> tuple[Decimal, float] | None:
        stop_f = float(self._qtys.get(cid, Decimal(0)) or self._primary_qty)
        cur_px = base_px or self._prices.get(cid, 0.0) or float(self._confirmed_px or 0.0)
        pending = self.pop_pending_stop_sync(str(inst))
        t_qty, t_px = (float(pending[0]), float(pending[1])) if pending is not None else self._default_resync_pair(inst, stop_f, cur_px, host)
        if t_qty > 0.0 and t_px > 0.0 and _m.resync_needed(t_qty, stop_f, t_px, cur_px, float(host.resolve_tick_size(inst))):
            return Decimal(f"{t_qty:.6f}"), t_px
        return None

    def restore_live_stop(self, inst_key: str, cid: str, order_obj: object | None, pos_f: float, target_px: float) -> tuple[Decimal, float]:
        active_list = self._active_by_inst.setdefault(inst_key, [])
        if cid not in active_list:
            active_list.append(cid)
        if order_obj is not None:
            self._orders[cid] = order_obj
        ex_qty = self._qtys.get(cid, Decimal(0)) or _m.order_qty_or_default(order_obj, Decimal(f"{pos_f:.6f}"))
        raw_trig = _m.extract_price_float(getattr(order_obj, "trigger_price", None)) if order_obj is not None else 0.0
        ex_px = self._prices.get(cid, 0.0) or raw_trig or target_px or float(self._confirmed_px or 0.0)
        return ex_qty, ex_px

    def active_covered_qty(self, inst_key: str) -> Decimal:
        return sum((self._qtys.get(sc, Decimal(0)) for sc in self._active_by_inst.get(inst_key, ())), Decimal(0))

    def working_covered_qty(self, open_stops: Sequence[object]) -> Decimal:
        total = Decimal(0)
        for stop_ord in open_stops:
            cid = _m.order_cid(stop_ord)
            qty = self._qtys.get(cid, Decimal(0)) or _m.order_qty_or_default(stop_ord, Decimal(0))
            if qty > Decimal(0):
                total += qty
        return total

    def has_pending_coverage_transition(self, inst_key: str) -> bool:
        if inst_key in self._def_groups or inst_key in self._pending_sync_by_inst:
            return True
        if any(str(g.instrument_id) == inst_key for g in self._def_by_cid.values()):
            return True
        if any(p.instrument_id == inst_key for p in self._pending_modifies.values()):
            return True
        return "*" in self._pending_sync_by_inst and (
            self._primary_cid is None or self._primary_cid in self._active_by_inst.get(inst_key, ())
        )

    def is_entry_coverage_satisfied(
        self, spec: _m.PendingEntryStopSpec, new_cov: Decimal, open_stops: Sequence[object]
    ) -> bool:
        if new_cov > spec.covered_qty_dec or spec.target_qty_dec <= Decimal(0):
            return False
        return bool(open_stops) and self.working_covered_qty(open_stops) >= spec.initial_pos_qty_dec + new_cov

    def should_clear_entry_stop(
        self, spec: _m.PendingEntryStopSpec, new_cov: Decimal, synced_cid: str, host: _m.ProtectiveStopHostPort
    ) -> bool:
        if spec.target_qty_dec > Decimal(0) and new_cov < spec.target_qty_dec:
            return False
        if self.has_pending_coverage_transition(str(spec.instrument_id)):
            return False
        return self.is_order_accepted(synced_cid) or not self.is_order_unconfirmed_submitted(self._orders.get(synced_cid), host)

    def clear_instrument_stops(self, instrument_id: InstrumentId, open_stops: Sequence[object], host: _m.ProtectiveStopHostPort) -> None:
        self.clear_pending_entry_stops_for(instrument_id)
        for cid in {c for c in (*self.active_stops_for(str(instrument_id)), *(_m.order_cid(s) for s in open_stops)) if c}:
            self.remove_tracked_stop(cid, instrument_id, host)
        self.set_single_active_stop(str(instrument_id), None)

    def collect_still_open_cids(self, inst_key: str, old_cids: Sequence[str], old_by_cid: dict[str, object], host: _m.ProtectiveStopHostPort) -> list[str]:
        existing = self._def_groups.get(inst_key)
        prior_open = [str(c) for c in existing.pending_cids if c and self._is_open_in_cache(str(c), None, host)] if existing else []
        new_open = [c for c in old_cids if self._is_open_in_cache(c, old_by_cid.get(c), host)]
        return list(dict.fromkeys(prior_open + new_open))

    def _is_open_in_cache(self, cid: str, order: object | None, host: _m.ProtectiveStopHostPort) -> bool:
        if not cid or cid in self._gone:
            return False
        cached = (host.lookup_order(order) if order is not None else None) or host.lookup_order(cid)
        return cached is not None and not bool(getattr(cached, "is_closed", True))

    def register_deferred_group(self, *, target_inst: InstrumentId, still_open_cids: Sequence[str], target_qty: Decimal, target_stop_px: float, parent_entry_cid: str) -> str:
        inst_key = str(target_inst)
        prior = self._def_groups.pop(inst_key, None)
        if prior is not None:
            for stale_cid in prior.pending_cids:
                self._def_by_cid.pop(stale_cid, None)
        group = _m.DeferredReplaceGroup(target_inst, {str(c) for c in still_open_cids if str(c)}, target_qty, float(target_stop_px), parent_entry_cid, str(still_open_cids[-1]))
        self._def_groups[inst_key], self._def_fallback = group, (float(target_qty), float(target_stop_px))
        for old_cid in group.pending_cids:
            self._def_by_cid[old_cid] = group
        self._confirmed_px, self._primary_qty, self._active_by_inst[inst_key] = float(target_stop_px), float(target_qty), []
        return group.anchor_cid

    def register_single_deferred_replace(self, cid: str, target_inst: InstrumentId, target_qty: float, target_stop_px: float) -> None:
        self._def_fallback = (float(target_qty), float(target_stop_px))
        if cid:
            self._def_by_cid[cid] = _m.DeferredReplaceGroup(target_inst, set(), Decimal(f"{float(target_qty):.6f}"), float(target_stop_px), "", cid)

    def pop_deferred_for_cid(self, cid: str) -> tuple[_m.DeferredReplaceGroup | None, tuple[float, float] | None]:
        return (self._def_by_cid.pop(cid, None) if cid else None), self._def_fallback

    def discard_deferred_group_for(self, target_inst: InstrumentId, meta: _m.DeferredReplaceGroup | None, cid: str) -> None:
        if meta is None or not meta.pending_cids:
            self._def_fallback = None
            return
        meta.pending_cids.discard(cid)
        if not meta.pending_cids:
            self._def_groups.pop(str(target_inst), None)
            if not self._def_groups:
                self._def_fallback = None

    def _consume_group_event(self, cid: str, meta: _m.DeferredReplaceGroup) -> tuple[InstrumentId, float, float, str] | None:
        if cid:
            meta.pending_cids.discard(cid)
        if meta.pending_cids:
            return None
        self._def_groups.pop(str(meta.instrument_id), None)
        if not self._def_groups:
            self._def_fallback = None
        sym = str(meta.instrument_id).split(".", 1)[0]
        return meta.instrument_id, float(meta.target_qty), float(meta.target_stop_px), (meta.parent_entry_cid or f"cancel-replace-{sym}")

    def consume_deferred_event(self, cid: str, meta: _m.DeferredReplaceGroup | None, fallback: tuple[float, float] | None, host: _m.ProtectiveStopHostPort) -> tuple[InstrumentId, float, float, str] | None:
        if meta is not None and meta.pending_cids:
            return self._consume_group_event(cid, meta)
        self._def_fallback = None
        target_inst = meta.instrument_id if meta is not None else host.primary_instrument_id()
        if fallback is None and meta is None:
            return None
        t_qty, t_px = fallback if fallback is not None else (float(meta.target_qty), float(meta.target_stop_px))
        return target_inst, float(t_qty), float(t_px), f"cancel-replace-{str(target_inst).split('.', 1)[0]}"

    def reset_instrument_on_flat(self, inst_key: str) -> tuple[str, ...]:
        for old_cid in list(self._active_by_inst.pop(inst_key, ())):
            for m in (self._orders, self._qtys, self._prices, self._unconfirmed, self._accepted, self._bar_seqs):
                m.pop(old_cid, None)
        self._primary_cid, self._primary_qty, self._confirmed_px = None, 0.0, None
        self._pending_sync_by_inst.pop(inst_key, None)
        self._pending_sync_by_inst.pop("*", None)
        self._def_groups.pop(inst_key, None)
        for def_cid in [c for c, g in self._def_by_cid.items() if str(g.instrument_id) == inst_key]:
            self._def_by_cid.pop(def_cid, None)
        if not self._def_groups and not self._def_by_cid:
            self._def_fallback = None
        return self.clear_pending_modifies(inst_key)

    def reset_all(self) -> tuple[str, ...]:
        timers = self.clear_pending_modifies("")
        for store in (self._entry_stops, self._active_by_inst, self._orders, self._qtys, self._prices, self._unconfirmed, self._accepted, self._replaced, self._gone, self._bar_seqs, self._venue_ids, self._pending_sync_by_inst, self._def_groups, self._def_by_cid, self._audit_cids):
            store.clear()
        self._primary_cid, self._primary_qty, self._confirmed_px, self._def_fallback = None, 0.0, None, None
        return timers


__all__ = ["MAX_STOP_AUDIT_HISTORY", "ProtectiveStopRegistry"]
