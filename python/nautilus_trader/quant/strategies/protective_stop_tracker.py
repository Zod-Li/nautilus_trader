"""Cohesive registry and Broker-ACK ledger for protective stop lifecycles."""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Sequence

from nautilus_trader.model import InstrumentId
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.strategies.protective_stop_models import (
    DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS,
)
from nautilus_trader.quant.strategies.protective_stop_models import DeferredReplaceGroup
from nautilus_trader.quant.strategies.protective_stop_models import PendingEntryStopSpec
from nautilus_trader.quant.strategies.protective_stop_models import PendingStopModify
from nautilus_trader.quant.strategies.protective_stop_models import ProtectiveStopHostPort
from nautilus_trader.quant.strategies.protective_stop_models import StopModifyAckCommand
from nautilus_trader.quant.strategies.protective_stop_models import StopModifyAckOutcome
from nautilus_trader.quant.strategies.protective_stop_models import StopModifyAckResult
from nautilus_trader.quant.strategies.protective_stop_models import StopModifyRollbackResult
from nautilus_trader.quant.strategies.protective_stop_models import StopOrderSubmitReceipt
from nautilus_trader.quant.strategies.protective_stop_models import coerce_decimal
from nautilus_trader.quant.strategies.protective_stop_models import extract_price_float
from nautilus_trader.quant.strategies.protective_stop_models import normalize_order_status


MAX_STOP_AUDIT_HISTORY = 2048
_TERMINAL_STATUSES = frozenset(("DENIED", "REJECTED", "CANCELED", "EXPIRED", "FILLED"))
_STOP_INTENTS = frozenset(("STOP", "STOP_LOSS", "PROTECTIVE_STOP", "OCO_STOP"))


def _fifo_put(store: dict[str, object], key: str, value: object) -> None:
    store.pop(key, None)
    store[key] = value
    if len(store) > MAX_STOP_AUDIT_HISTORY:
        store.pop(next(iter(store)), None)


def _cid_from_order(order: object) -> str:
    return str(getattr(order, "client_order_id", "") or "")


def _is_stale_ack(cmd: StopModifyAckCommand, pending: PendingStopModify) -> bool:
    return cmd.event_ts_ns > 0 and pending.submitted_ts_ns > 0 and cmd.event_ts_ns < pending.submitted_ts_ns


def _append_pos_dec(targets: list[Decimal], raw: float | Decimal | None) -> None:
    if isinstance(raw, Decimal):
        if raw > Decimal(0):
            targets.append(raw)
    elif raw is not None and float(raw) > 0.0:
        targets.append(Decimal(f"{float(raw):.4f}"))


def _matches_stop_tags_or_intent(order: object) -> bool:
    for tag in getattr(order, "tags", None) or ():
        if str(tag).strip().upper() in ("PROTECTIVE_STOP", "STOP_LOSS"):
            return True
    ep = getattr(order, "exec_algorithm_params", None) or {}
    return str(ep.get("intent", "") or "").strip().upper() in _STOP_INTENTS


def _matches_stop_side(order: object, host: ProtectiveStopHostPort) -> bool:
    order_inst = getattr(order, "instrument_id", None) or host.primary_instrument_id()
    pos_signed = host.open_position_signed_qty(order_inst)
    is_long = pos_signed > Decimal(0) if pos_signed != Decimal(0) else host.plan_side() == PlanSide.LONG
    side_str = str(getattr(order, "side", getattr(order, "order_side", "")) or "").upper()
    return ("SELL" in side_str) if is_long else ("BUY" in side_str)


def _empty_rb(cid: str = "", timer: str | None = None) -> StopModifyRollbackResult:
    return StopModifyRollbackResult(False, cid, "", Decimal(0), Decimal(0), Decimal(0), timer)


class ProtectiveStopRegistry:
    """Encapsulates active stops, Broker-ACK modify ledger, deferred groups, and entry specs."""

    def __init__(self, ack_timeout_secs: float = DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS) -> None:
        timeout = float(ack_timeout_secs)
        if not math.isfinite(timeout) or timeout <= 0.0:
            raise ValueError(f"ack_timeout_secs must be finite and > 0: {ack_timeout_secs!r}")
        self._ack_timeout_secs: float = timeout
        self._pending_modifies: dict[str, PendingStopModify] = {}
        self._timer_to_cid: dict[str, str] = {}
        self._entry_stops: dict[str, PendingEntryStopSpec] = {}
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
        self._bar_seqs: dict[str, int] = {}
        self._venue_ids: dict[str, object] = {}
        self._pending_sync: tuple[float, float] | None = None
        self._def_groups: dict[str, DeferredReplaceGroup] = {}
        self._def_by_cid: dict[str, DeferredReplaceGroup] = {}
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
        return self._pending_sync

    def set_pending_stop_sync(self, qty: float, stop_px: float) -> None:
        self._pending_sync = (float(qty), float(stop_px))

    def pop_pending_stop_sync(self) -> tuple[float, float] | None:
        pending, self._pending_sync = self._pending_sync, None
        return pending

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

    def register_pending_entry_stop(self, entry_cid: str, spec: PendingEntryStopSpec) -> None:
        if entry_cid:
            self._entry_stops[entry_cid] = spec

    def lookup_pending_entry_stop(self, cid: str) -> tuple[str, PendingEntryStopSpec] | None:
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

    def clear_pending_entry_stops_for(self, instrument_id: InstrumentId) -> None:
        inst_key = str(instrument_id)
        for pending_cid in [k for k, v in self._entry_stops.items() if str(v.instrument_id) == inst_key]:
            self._entry_stops.pop(pending_cid, None)

    def register_pending_modify(self, pending: PendingStopModify) -> None:
        prev = self._pending_modifies.get(pending.client_order_id)
        if prev is not None:
            self._timer_to_cid.pop(prev.timeout_timer_name, None)
        self._pending_modifies[pending.client_order_id] = pending
        self._timer_to_cid[pending.timeout_timer_name] = pending.client_order_id

    def pending_modify_for(self, client_order_id: str) -> PendingStopModify | None:
        cid = str(client_order_id or "").strip()
        return self._pending_modifies.get(cid) if cid else None

    def _commit_with_pending(self, cmd: StopModifyAckCommand, pending: PendingStopModify) -> StopModifyAckResult:
        if _is_stale_ack(cmd, pending):
            return StopModifyAckResult(StopModifyAckOutcome.STALE_OR_IGNORED, cmd.client_order_id, pending.instrument_id, pending.prior_qty, pending.prior_stop_price, None)
        self._pending_modifies.pop(cmd.client_order_id, None)
        self._timer_to_cid.pop(pending.timeout_timer_name, None)
        c_qty, c_px = cmd.confirmed_qty, cmd.confirmed_stop_price
        eff_qty = c_qty if (c_qty is not None and c_qty > Decimal(0)) else pending.attempted_qty
        eff_px = c_px if (c_px is not None and c_px > Decimal(0)) else pending.attempted_stop_price
        return StopModifyAckResult(StopModifyAckOutcome.COMMITTED_PENDING_MODIFY, cmd.client_order_id, pending.instrument_id, eff_qty, eff_px, pending.timeout_timer_name)

    def commit_broker_ack(self, command: StopModifyAckCommand) -> StopModifyAckResult:
        pending = self._pending_modifies.get(command.client_order_id)
        if pending is not None:
            return self._commit_with_pending(command, pending)
        qty_ok = command.confirmed_qty is not None and command.confirmed_qty > Decimal(0)
        px_ok = command.confirmed_stop_price is not None and command.confirmed_stop_price > Decimal(0)
        outcome = StopModifyAckOutcome.CONFIRMED_WITHOUT_PENDING if (qty_ok or px_ok) else StopModifyAckOutcome.STALE_OR_IGNORED
        return StopModifyAckResult(outcome, command.client_order_id, "", command.confirmed_qty if qty_ok else Decimal(0), command.confirmed_stop_price if px_ok else Decimal(0), None)

    def rollback_on_rejection(self, client_order_id: str) -> StopModifyRollbackResult:
        cid = str(client_order_id or "").strip()
        pending = self._pending_modifies.pop(cid, None) if cid else None
        if pending is None:
            return _empty_rb(cid=cid)
        self._timer_to_cid.pop(pending.timeout_timer_name, None)
        return StopModifyRollbackResult(True, pending.client_order_id, pending.instrument_id, pending.prior_qty, pending.prior_stop_price, pending.attempted_stop_price, pending.timeout_timer_name)

    def rollback_on_timeout(self, timer_name: str) -> StopModifyRollbackResult:
        clean_timer = str(timer_name or "").strip()
        cid = self._timer_to_cid.pop(clean_timer, "") if clean_timer else ""
        return self.rollback_on_rejection(cid) if cid else _empty_rb(timer=clean_timer or None)

    def clear_pending_modifies(self, instrument_id: str = "") -> tuple[str, ...]:
        inst = str(instrument_id or "").strip()
        timers: list[str] = []
        for cid in [c for c, p in self._pending_modifies.items() if not inst or p.instrument_id == inst]:
            pending = self._pending_modifies.pop(cid, None)
            if pending is not None:
                self._timer_to_cid.pop(pending.timeout_timer_name, None)
                timers.append(pending.timeout_timer_name)
        return tuple(timers)

    def register_submitted_stop(self, receipt: StopOrderSubmitReceipt, instrument_id: InstrumentId, bar_seq: int) -> None:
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

    def remove_tracked_stop(self, cid: str, instrument_id: InstrumentId | None, host: ProtectiveStopHostPort) -> None:
        for m in (self._orders, self._qtys, self._prices, self._unconfirmed, self._bar_seqs):
            m.pop(cid, None)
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

    def apply_rollback_baseline(self, cid: str, rb: StopModifyRollbackResult) -> tuple[bool, float]:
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

    def is_tracked_stop(self, cid: str) -> bool:
        if not cid:
            return False
        if cid == self._primary_cid or cid in self._pending_modifies or cid in self._orders or cid in self._qtys:
            return True
        return any(cid in cids for cids in self._active_by_inst.values())

    def is_protective_stop_order(self, order: object, host: ProtectiveStopHostPort, active_set: set[str] | None = None) -> bool:
        cid = _cid_from_order(order)
        if bool(cid) and ((active_set is not None and cid in active_set) or cid.startswith("prot_") or cid == self._primary_cid):
            return True
        if _matches_stop_tags_or_intent(order):
            return True
        if "STOP" not in str(getattr(order, "order_type", "") or "").upper():
            return False
        return True if getattr(order, "is_reduce_only", False) else _matches_stop_side(order, host)

    def is_order_unconfirmed_submitted(self, order: object, host: ProtectiveStopHostPort) -> bool:
        if order is None:
            return False
        cid, status_str = _cid_from_order(order), normalize_order_status(order)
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
        qty_dec = coerce_decimal(raw_leaves, "0")
        if qty_dec > Decimal(0):
            self._qtys[cid] = qty_dec
            if self._primary_qty <= 0.0:
                self._primary_qty = float(qty_dec)

    def _hydrate_stop_from_live_order(self, order: object, cid: str, inst_key: str) -> None:
        self._orders[cid] = order
        inst_cids = self._active_by_inst.setdefault(inst_key, [])
        if cid not in inst_cids:
            inst_cids.append(cid)
        trig_px = extract_price_float(getattr(order, "trigger_price", None))
        if trig_px > 0.0:
            self._prices[cid] = trig_px
            if (self._confirmed_px or 0.0) <= 0.0:
                self._confirmed_px = trig_px
        self._hydrate_stop_qty(order, cid)
        self._primary_cid = self._primary_cid or cid

    def _collect_live_stops(self, live_orders: tuple[object, ...], host: ProtectiveStopHostPort, inst_key: str, active_set: set[str]) -> tuple[list[object], set[str]]:
        seen: set[str] = set()
        result: list[object] = []
        for order in live_orders:
            cid = _cid_from_order(order)
            if not cid or cid in seen or normalize_order_status(order) in _TERMINAL_STATUSES:
                continue
            if self.is_protective_stop_order(order, host, active_set):
                seen.add(cid)
                result.append(order)
                self._hydrate_stop_from_live_order(order, cid, inst_key)
        return result, seen

    def _resolve_fallback_stop(self, cid: str, has_live: bool, host: ProtectiveStopHostPort) -> object | None:
        cached = host.lookup_order(self._orders.get(cid) or cid)
        order_obj = cached if cached is not None else self._orders.get(cid)
        if order_obj is None or normalize_order_status(order_obj) in _TERMINAL_STATUSES:
            return None
        return None if (cached is not None and has_live) else order_obj

    def collect_open_stops(self, instrument_id: InstrumentId, host: ProtectiveStopHostPort) -> tuple[object, ...]:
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

    def current_tightest_stop_price(self, instrument_id: InstrumentId, host: ProtectiveStopHostPort) -> Decimal | None:
        candidates: list[Decimal] = []
        _append_pos_dec(candidates, host.plan_initial_stop_price())
        _append_pos_dec(candidates, host.trailing_stop_price())
        _append_pos_dec(candidates, self._confirmed_px)
        for stop_order in self.collect_open_stops(instrument_id, host):
            _append_pos_dec(candidates, self._prices.get(_cid_from_order(stop_order), 0.0))
            _append_pos_dec(candidates, coerce_decimal(getattr(stop_order, "trigger_price", None), "0"))
        if not candidates:
            return None
        return max(candidates) if host.plan_side() == PlanSide.LONG else min(candidates)

    def collect_still_open_cids(self, inst_key: str, old_cids: Sequence[str], old_by_cid: dict[str, object], host: ProtectiveStopHostPort) -> list[str]:
        existing = self._def_groups.get(inst_key)
        prior_open = [str(c) for c in existing.pending_cids if c and self._is_open_in_cache(str(c), None, host)] if existing else []
        new_open = [c for c in old_cids if self._is_open_in_cache(c, old_by_cid.get(c), host)]
        return list(dict.fromkeys(prior_open + new_open))

    @staticmethod
    def _is_open_in_cache(cid: str, order: object | None, host: ProtectiveStopHostPort) -> bool:
        cached = (host.lookup_order(order) if order is not None else None) or (host.lookup_order(cid) if cid else None)
        return cached is not None and not bool(getattr(cached, "is_closed", True))

    def register_deferred_group(
        self, *, target_inst: InstrumentId, still_open_cids: Sequence[str],
        target_qty: Decimal, target_stop_px: float, parent_entry_cid: str,
    ) -> str:
        inst_key = str(target_inst)
        prior = self._def_groups.pop(inst_key, None)
        if prior is not None:
            for stale_cid in prior.pending_cids:
                self._def_by_cid.pop(stale_cid, None)
        group = DeferredReplaceGroup(target_inst, {str(c) for c in still_open_cids if str(c)}, target_qty, float(target_stop_px), parent_entry_cid, str(still_open_cids[-1]))
        self._def_groups[inst_key], self._def_fallback = group, (float(target_qty), float(target_stop_px))
        for old_cid in group.pending_cids:
            self._def_by_cid[old_cid] = group
        self._confirmed_px, self._primary_qty, self._active_by_inst[inst_key] = float(target_stop_px), float(target_qty), []
        return group.anchor_cid

    def register_single_deferred_replace(self, cid: str, target_inst: InstrumentId, target_qty: float, target_stop_px: float) -> None:
        self._def_fallback = (float(target_qty), float(target_stop_px))
        if cid:
            self._def_by_cid[cid] = DeferredReplaceGroup(target_inst, set(), Decimal(f"{float(target_qty):.6f}"), float(target_stop_px), "", cid)

    def pop_deferred_for_cid(self, cid: str) -> tuple[DeferredReplaceGroup | None, tuple[float, float] | None]:
        return (self._def_by_cid.pop(cid, None) if cid else None), self._def_fallback

    def discard_deferred_group_for(self, target_inst: InstrumentId, meta: DeferredReplaceGroup | None, cid: str) -> None:
        if meta is None or not meta.pending_cids:
            self._def_fallback = None
            return
        meta.pending_cids.discard(cid)
        if not meta.pending_cids:
            self._def_groups.pop(str(target_inst), None)
            if not self._def_groups:
                self._def_fallback = None

    def _consume_group_event(self, cid: str, meta: DeferredReplaceGroup) -> tuple[InstrumentId, float, float, str] | None:
        if cid:
            meta.pending_cids.discard(cid)
        if meta.pending_cids:
            return None
        self._def_groups.pop(str(meta.instrument_id), None)
        if not self._def_groups:
            self._def_fallback = None
        sym = str(meta.instrument_id).split(".", 1)[0]
        return meta.instrument_id, float(meta.target_qty), float(meta.target_stop_px), (meta.parent_entry_cid or f"cancel-replace-{sym}")

    def consume_deferred_event(self, cid: str, meta: DeferredReplaceGroup | None, fallback: tuple[float, float] | None, host: ProtectiveStopHostPort) -> tuple[InstrumentId, float, float, str] | None:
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
            for m in (self._orders, self._qtys, self._prices, self._unconfirmed, self._bar_seqs):
                m.pop(old_cid, None)
        self._primary_cid, self._primary_qty, self._confirmed_px = None, 0.0, None
        self._pending_sync, self._def_fallback = None, None
        self._def_groups.clear()
        self._def_by_cid.clear()
        return self.clear_pending_modifies(inst_key)

    def reset_all(self) -> tuple[str, ...]:
        timers = self.clear_pending_modifies("")
        for store in (
            self._entry_stops, self._active_by_inst, self._orders, self._qtys, self._prices,
            self._unconfirmed, self._accepted, self._replaced, self._bar_seqs, self._venue_ids,
            self._def_groups, self._def_by_cid, self._audit_cids,
        ):
            store.clear()
        self._primary_cid, self._primary_qty, self._confirmed_px = None, 0.0, None
        self._pending_sync, self._def_fallback = None, None
        return timers


__all__ = ["MAX_STOP_AUDIT_HISTORY", "ProtectiveStopRegistry"]
