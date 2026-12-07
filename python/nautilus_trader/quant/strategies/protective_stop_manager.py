"""Deep module managing protective stop lifecycle, Broker-ACK gating, and OCO sync."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from decimal import Decimal

from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.execution_seams import StrategyGovernancePort
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import quantize_price_rule_612
from nautilus_trader.quant.strategies import protective_stop_models as _m
from nautilus_trader.quant.strategies.protective_stop_tracker import ProtectiveStopRegistry
from nautilus_trader.quant.strategies.safe_exit_machine import SafeExitInitiationRequest
from nautilus_trader.quant.strategies.safe_exit_machine import SafeExitPort
from nautilus_trader.quant.strategies.safe_exit_machine import notify_oco_fail_closed


logger = logging.getLogger(__name__)
_REJECTED_STATUSES = frozenset(("DENIED", "REJECTED", "CANCELED", "EXPIRED"))


class ProtectiveStopLifecycleManager:
    """Deep module owning protective stop lifecycle, Broker-ACK gating, and OCO governance."""

    def __init__(self, host: _m.ProtectiveStopHostPort, governance: StrategyGovernancePort, safe_exit: SafeExitPort, ack_timeout_secs: float = _m.DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS) -> None:
        self._host, self._governance, self._safe_exit = host, governance, safe_exit
        self._registry = ProtectiveStopRegistry(ack_timeout_secs=ack_timeout_secs)

    def rebind_governance(self, governance: StrategyGovernancePort) -> None:
        self._governance = governance

    @property
    def registry(self) -> ProtectiveStopRegistry:
        return self._registry

    @property
    def confirmed_stop_price(self) -> float | None:
        return self._registry.confirmed_stop_price

    def register_pending_entry_stop(self, entry_cid: str, spec: _m.PendingEntryStopSpec) -> None:
        if entry_cid:
            self._registry.register_pending_entry_stop(entry_cid, spec)

    def clear_pending_entry_stop(self, entry_cid: str) -> None:
        if entry_cid:
            self._registry.clear_pending_entry_stop(entry_cid)

    def current_tightest_stop_price(self, instrument_id: InstrumentId | None = None) -> Decimal | None:
        return self._registry.current_tightest_stop_price(instrument_id or self._host.primary_instrument_id(), self._host)

    def get_open_protective_stop_orders(self, instrument_id: InstrumentId | None = None) -> tuple[object, ...]:
        return self._registry.collect_open_stops(instrument_id or self._host.primary_instrument_id(), self._host)

    def is_protective_stop_order(self, order: object) -> bool:
        return False if order is None else self._registry.is_protective_stop_order(order, self._host)

    def is_tracked_stop(self, cid: str) -> bool:
        return bool(cid) and self._registry.is_tracked_stop(cid)

    def on_position_closed(self, instrument_id: InstrumentId) -> None:
        for timer_name in self._registry.reset_instrument_on_flat(str(instrument_id)):
            self._host.cancel_ack_timeout(timer_name)

    def reset_all(self) -> None:
        for timer_name in self._registry.reset_all():
            self._host.cancel_ack_timeout(timer_name)

    def _disp(self, inst: InstrumentId) -> _m.StopSideDisposition:
        return _m.stop_disposition_from_side(self._host.open_position_signed_qty(inst), self._host.plan_side())

    def _inst_for_cid(self, cid: str) -> tuple[object | None, InstrumentId]:
        order_obj = self._host.lookup_order(cid) or self._registry.stop_order_for(cid)
        return order_obj, getattr(order_obj, "instrument_id", None) or self._host.primary_instrument_id()

    def _notify_leg(self, notice: _m.StopReplacementNotice) -> None:
        self._registry.mark_replaced_cid(notice.old_cid, notice.new_cid)
        self._governance.notify_stop_leg_replaced(notice)

    def _register_oco(self, sym: str, qty: Decimal, px_f: float, broker_cid: str) -> None:
        self._governance.register_protective_oco(_m.OcoRegistrationRequest(symbol=sym, covered_qty=qty, stop_price=Decimal(f"{px_f:.4f}"), broker_order_id=broker_cid, persistence=_m.PersistenceMode.PERSIST))

    def _sync_oco_active(self, inst: InstrumentId, cid: str, qty: Decimal, px_f: float) -> None:
        if px_f <= 0.0 or qty <= Decimal(0):
            return
        sym, px_dec = _m.normalize_symbol(inst), Decimal(f"{px_f:.4f}")
        agg_qty = max(qty, self._registry.active_covered_qty(str(inst)))
        self._notify_leg(_m.StopReplacementNotice(sym, cid, cid, qty, px_dec, _m.OcoStopLegStatus.ACTIVE))
        self._register_oco(sym, agg_qty, px_f, cid)
        self._governance.update_stop_price(sym, px_dec)

    def _check_breach(self, inst: InstrumentId, stop_px: float, disp: _m.StopSideDisposition, fill_ctx: tuple[float | None, int | None] = (None, None)) -> tuple[bool, float]:
        if stop_px <= 0.0:
            return False, 0.0
        fill_px, fill_ts = fill_ctx
        p_side = PlanSide.LONG if disp is _m.StopSideDisposition.LONG else PlanSide.SHORT
        eff_px = self._host.check_fresh_quote_breach(inst, float(fill_px), int(fill_ts or 0), p_side) if (fill_px is not None and fill_px > 0.0) else self._host.resolve_latest_market_price(inst)
        if eff_px <= 0.0:
            return False, 0.0
        return _m.is_stop_price_breached(_m.extract_price_float(self._host.format_price(float(stop_px), inst)), eff_px, disp), eff_px

    def _trigger_fail_closed_exit(self, inst: InstrumentId, reason: str, qty: Decimal, ref_px: float, invalidate_cid: str | None = None) -> str | None:
        eff_qty = float(qty) if qty > Decimal(0) else max(self._host.current_position_qty(inst), float(self._host.entry_filled_qty(inst)))
        if eff_qty <= 0.0:
            return None
        sym, qty_dec = _m.normalize_symbol(inst), Decimal(f"{eff_qty:.6f}")
        self._host.cancel_open_entries_and_freeze_mode(inst)
        if invalidate_cid is not None:
            self._governance.invalidate_protective_oco(sym, invalidate_cid, reason=reason)
        self._governance.begin_safe_exit(sym)
        stop_cids = tuple(_m.order_cid(o) for o in self.get_open_protective_stop_orders(inst) if _m.order_cid(o))
        exit_cid = self._safe_exit.initiate_safe_exit(SafeExitInitiationRequest(inst, _m.exit_side(self._disp(inst)), qty_dec, float(ref_px), reason, ("STOP_LOSS", "PROTECTIVE_STOP"), stop_cids))
        if not exit_cid and not self._safe_exit.is_active_for(inst):
            self._governance.end_safe_exit(sym)
            return None
        return exit_cid or reason

    def _fail_closed_or_alert_oco(self, inst: InstrumentId, cid: str, qty_dec: Decimal, ref_px: float, reasons: tuple[str, str]) -> str | None:
        exit_cid = self._trigger_fail_closed_exit(inst, reasons[0], qty_dec, ref_px, None)
        if exit_cid or self._safe_exit.is_active_for(inst):
            return exit_cid or reasons[0]
        notify_oco_fail_closed(self._governance, symbol=_m.normalize_symbol(inst), broker_order_id=cid, pos_qty=qty_dec, reason=reasons[1])
        return None

    def _submit_new_stop(self, inst: InstrumentId, disp: _m.StopSideDisposition, qty: Decimal, stop_px: float, parent_entry_cid: str) -> str | None:
        if stop_px <= 0.0 or qty <= Decimal(0):
            return None
        receipt = self._host.build_and_submit_stop_market(_m.StopOrderSubmitSpec(inst, _m.exit_side(disp), qty, float(stop_px), ("PROTECTIVE_STOP", "STOP_LOSS"), parent_entry_cid))
        if receipt is None:
            return None
        cid, cached = receipt.client_order_id, (self._host.lookup_order(receipt.client_order_id) or receipt.order)
        if (cached is not None and _m.normalize_order_status(cached) in _REJECTED_STATUSES) or self._host.is_order_filled(cid):
            self._registry.remove_tracked_stop(cid, inst, self._host)
            return None
        self._registry.register_submitted_stop(receipt, inst, self._host.post_warmup_bar_seq())
        sym, px_dec = _m.normalize_symbol(inst), receipt.formatted_stop_price
        plan_id, item_id = self._governance.lookup_plan_ids(sym)
        self._governance.record_stop_tca(_m.StopTcaRecordRequest(client_order_id=cid, instrument_id=str(inst), qty=receipt.formatted_qty, stop_price=px_dec if px_dec > Decimal(0) else None, plan_id=plan_id, plan_item_id=item_id, signal_ts_ns=self._host.current_clock_ns()))
        if px_dec > Decimal(0):
            self._governance.update_stop_price(sym, px_dec)
        return cid

    def _submit_or_fail_closed(self, inst: InstrumentId, qty: Decimal, px: float, parent_cid: str, fail_ctx: tuple[str, str]) -> str | None:
        fail_reason, ref_old_cid = fail_ctx
        new_cid = self._submit_new_stop(inst, self._disp(inst), qty, px, parent_cid)
        sym, inst_key = _m.normalize_symbol(inst), str(inst)
        if not new_cid:
            self._registry.set_single_active_stop(inst_key, None)
            self._trigger_fail_closed_exit(inst, fail_reason, qty, px, ref_old_cid)
            return None
        self._notify_leg(_m.StopReplacementNotice(sym, ref_old_cid or new_cid, new_cid, qty, Decimal(f"{float(px):.4f}"), _m.OcoStopLegStatus.ACTIVE))
        self._registry.set_single_active_stop(inst_key, new_cid)
        return new_cid

    def _create_carry_over_stop(self, instrument_id: InstrumentId, signed_pos: Decimal) -> str | None:
        if not self._host.should_submit_protective_stop() or not self._host.is_trader_registered():
            return None
        if (eff_stop := self.current_tightest_stop_price(instrument_id) or self._host.plan_initial_stop_price()) is None or eff_stop <= Decimal(0):
            return None
        abs_pos, sym, disp = abs(signed_pos), _m.normalize_symbol(instrument_id), _m.stop_disposition_from_side(signed_pos, self._host.plan_side())
        breached, eff_px = self._check_breach(instrument_id, float(eff_stop), disp)
        if breached:
            return self._fail_closed_or_alert_oco(instrument_id, "", abs_pos, eff_px, ("CARRY_OVER_STOP_BREACHED_IMMEDIATE_EXIT", "CARRY_OVER_STOP_BREACHED_EXIT_SUPPRESSED"))
        if new_cid := self._submit_new_stop(instrument_id, disp, abs_pos, float(eff_stop), f"carry-over-{sym}"):
            self._register_oco(sym, abs_pos, float(eff_stop), new_cid)
            return new_cid
        self._trigger_fail_closed_exit(instrument_id, f"CARRY_OVER_PROTECTIVE_STOP_SUBMISSION_FAILED:{sym}", abs_pos, 0.0, "")
        return None

    def ensure_coverage_on_start(self, instrument_id: InstrumentId) -> str | None:
        if not self._host.is_owner_thread() or self._host.is_thesis_exit_pending():
            return None
        if (signed_pos := self._host.open_position_signed_qty(instrument_id)) == Decimal(0):
            return None
        open_stops = self.get_open_protective_stop_orders(instrument_id)
        if not open_stops:
            return self._create_carry_over_stop(instrument_id, signed_pos)
        cid, sym, abs_pos = _m.order_cid(open_stops[0]), _m.normalize_symbol(instrument_id), abs(signed_pos)
        stop_px = self._registry.stop_price_for(cid) or float(self._registry.confirmed_stop_price or 0.0)
        if stop_px > 0.0:
            self._governance.update_stop_price(sym, Decimal(f"{stop_px:.4f}"))
            self._register_oco(sym, abs_pos, stop_px, str(getattr(open_stops[0], "venue_order_id", "") or cid or ""))
        return cid

    def _register_deferred_replace_group(self, target_inst: InstrumentId, open_stops: Sequence[object], desired_qty: Decimal, stop_px: float, parent_entry_cid: str) -> str | None:
        sym = _m.normalize_symbol(target_inst)
        planned_id = f"deferred-replace-{sym}-{self._host.current_clock_ns()}"
        old_cids, old_by_cid = [], {}
        for old_stop in open_stops:
            if not (old_cid := _m.order_cid(old_stop)):
                continue
            old_cids.append(old_cid)
            old_by_cid[old_cid] = old_stop
            self._notify_leg(_m.StopReplacementNotice(sym, old_cid, planned_id, desired_qty, Decimal(f"{float(stop_px):.4f}"), _m.OcoStopLegStatus.REPLACING))
            self._registry.remove_tracked_stop(old_cid, target_inst, self._host)
            cached = self._host.lookup_order(old_stop) or self._host.lookup_order(old_cid)
            if cached is None or (not bool(getattr(cached, "is_closed", True)) and _m.normalize_order_status(cached) != "PENDING_CANCEL"):
                self._host.dispatch_cancel_order(old_stop)
        still_open = self._registry.collect_still_open_cids(str(target_inst), old_cids, old_by_cid, self._host)
        if still_open:
            anchor = self._registry.register_deferred_group(target_inst=target_inst, still_open_cids=still_open, target_qty=desired_qty, target_stop_px=stop_px, parent_entry_cid=parent_entry_cid)
            self._notify_leg(_m.StopReplacementNotice(sym, still_open[0], f"deferred-replace-{still_open[0]}", desired_qty, Decimal(f"{float(stop_px):.4f}"), _m.OcoStopLegStatus.REPLACING))
            return anchor
        return self._submit_or_fail_closed(target_inst, desired_qty, stop_px, parent_entry_cid, ("PROTECTIVE_STOP_REPLACE_SUBMISSION_FAILED", old_cids[-1] if old_cids else ""))

    def _queue_unconfirmed_sync(self, existing_cid: str, sym: str, qty: float, stop_px: float) -> str:
        prev = self._registry.pending_stop_sync
        pending_qty = max(qty, prev[0]) if prev is not None else qty
        self._registry.set_pending_stop_sync(pending_qty, stop_px)
        if stop_px > 0.0:
            self._registry.confirmed_stop_price = stop_px
            if existing_cid:
                self._notify_leg(_m.StopReplacementNotice(sym, existing_cid, f"deferred-replace-{existing_cid}", Decimal(f"{pending_qty:.6f}"), Decimal(f"{float(stop_px):.4f}"), _m.OcoStopLegStatus.REPLACING))
        return existing_cid

    def _clamp_stop_to_market(self, raw_px: float, inst: InstrumentId, open_stops: Sequence[object], disp: _m.StopSideDisposition) -> float | None:
        latest_px, bar_px = self._host.resolve_latest_market_price(inst), self._host.latest_bar_close_price()
        market_px = max(latest_px, bar_px) if (latest_px <= 0.0 or bar_px <= 0.0) else (min(latest_px, bar_px) if disp is _m.StopSideDisposition.LONG else max(latest_px, bar_px))
        tick, fmt_new = float(self._host.resolve_tick_size(inst)), _m.extract_price_float(self._host.format_price(raw_px, inst))
        if market_px <= tick or not _m.is_stop_price_breached(fmt_new, market_px, disp):
            return raw_px
        clamped = _m.clamp_stop_outside_market(fmt_new, market_px, tick, 0.0, disp)
        if clamped is None or clamped <= 0.0:
            return None
        fmt_clamped = _m.extract_price_float(self._host.format_price(clamped, inst))
        return _m.clamp_stop_outside_market(fmt_clamped, market_px, tick, self._registry.current_venue_stop_price(open_stops, disp), disp)

    def _dispatch_single_stop_update(self, ex_stop: object, inst: InstrumentId, qty: Decimal, px: float, parent_cid: str) -> str | None:
        ex_cid, sym = _m.order_cid(ex_stop), _m.normalize_symbol(inst)
        if self._registry.is_order_unconfirmed_submitted(ex_stop, self._host):
            return self._queue_unconfirmed_sync(ex_cid, sym, float(qty), px)
        st = self.apply_atomic_modify(ex_stop, qty, px, inst)
        if st in (_m.ModifyDispatchStatus.DISPATCHED, _m.ModifyDispatchStatus.UNCHANGED_NOOP):
            return ex_cid
        if st is _m.ModifyDispatchStatus.ORDER_NOT_LIVE:
            self._registry.remove_tracked_stop(ex_cid, inst, self._host)
            open_after = self.get_open_protective_stop_orders(inst)
            if open_after:
                return self._register_deferred_replace_group(inst, open_after, qty, px, parent_cid)
            return self._submit_or_fail_closed(inst, qty, px, parent_cid, (f"PROTECTIVE_STOP_NOT_LIVE_REPLACE_FAILED:{ex_cid}", ex_cid))
        return None

    def replace_stop_price(self, new_stop_price: float, instrument_id: InstrumentId) -> str | None:
        if self._safe_exit.is_active_for(instrument_id):
            return None
        open_stops = self.get_open_protective_stop_orders(instrument_id)
        desired_qty = self._registry.resolve_desired_qty(instrument_id, open_stops, self._host)
        if desired_qty <= Decimal(0) or (not open_stops and not self._host.should_submit_protective_stop()):
            return None
        adj_px = self._clamp_stop_to_market(float(new_stop_price), instrument_id, open_stops, self._disp(instrument_id))
        if adj_px is None or adj_px <= 0.0:
            return None
        parent_cid = f"rollover-{_m.normalize_symbol(instrument_id)}"
        if len(open_stops) != 1:
            return self._register_deferred_replace_group(instrument_id, open_stops, desired_qty, adj_px, parent_cid)
        return self._dispatch_single_stop_update(open_stops[0], instrument_id, desired_qty, adj_px, parent_cid)

    def _begin_pending_modify(self, order: object, cid: str, inst: InstrumentId, qty_dec: Decimal, rounded_px: float) -> None:
        base_px = self._registry.stop_price_for(cid) or float(self._registry.confirmed_stop_price or 0.0)
        timer_name = f"stop_modify_ack_{cid}"
        self._registry.register_pending_modify(_m.PendingStopModify(cid, str(inst), max(Decimal(0), self._registry.stop_qty_for(cid)), Decimal(f"{max(0.0, base_px):.6f}"), qty_dec, Decimal(f"{rounded_px:.6f}"), self._host.current_clock_ns(), timer_name), order)
        self._host.schedule_ack_timeout(timer_name, self._registry.ack_timeout_secs, self.on_stop_modify_ack_timeout)
        oco_px = base_px if base_px > 0.0 else rounded_px
        self._notify_leg(_m.StopReplacementNotice(_m.normalize_symbol(inst), cid, cid, qty_dec, Decimal(f"{oco_px:.4f}"), _m.OcoStopLegStatus.REPLACING))

    def apply_atomic_modify(self, order: object, target_qty: Decimal, target_stop_px: float, instrument_id: InstrumentId) -> _m.ModifyDispatchStatus:
        existing_cid = _m.order_cid(order) or (self._registry.primary_stop_cid or "")
        qty_obj = self._host.format_quantity(target_qty, instrument_id)
        qty_dec, tick_dec = _m.coerce_decimal(qty_obj, "0"), self._host.resolve_tick_size(instrument_id)
        rounded_px = float(quantize_price_rule_612(Decimal(f"{max(0.0, float(target_stop_px)):.6f}"), side=self._host.plan_side(), tick_size=tick_dec))
        if self._registry.is_atomic_modify_noop(existing_cid, qty_dec, rounded_px, tick_dec):
            sym, px_dec = _m.normalize_symbol(instrument_id), Decimal(f"{rounded_px:.4f}")
            self._registry.apply_confirmed_update(existing_cid, qty_dec, Decimal(f"{rounded_px:.6f}"))
            self._notify_leg(_m.StopReplacementNotice(sym, "", existing_cid, qty_dec, px_dec, _m.OcoStopLegStatus.ACTIVE))
            self._governance.update_stop_price(sym, px_dec)
            return _m.ModifyDispatchStatus.UNCHANGED_NOOP
        status = self._host.dispatch_modify_order(order, qty_obj, self._host.format_price(rounded_px, instrument_id))
        if status is not _m.ModifyDispatchStatus.DISPATCHED:
            pos_qty = self._host.current_position_qty(instrument_id)
            if status is _m.ModifyDispatchStatus.DISPATCH_FAILED and pos_qty > 0.0:
                self._trigger_fail_closed_exit(instrument_id, f"ATOMIC_STOP_MODIFY_FAILED:{existing_cid}", Decimal(f"{pos_qty:.6f}"), rounded_px, existing_cid)
            return status
        if existing_cid and qty_dec > Decimal(0) and rounded_px > 0.0:
            self._begin_pending_modify(order, existing_cid, instrument_id, qty_dec, rounded_px)
        return _m.ModifyDispatchStatus.DISPATCHED

    def on_entry_fill(self, request: _m.EntryFillStopSyncRequest) -> str | None:
        if not self._host.should_submit_protective_stop() or (found := self._registry.lookup_pending_entry_stop(request.fill_cid)) is None:
            return None
        lookup_cid, spec = found
        new_cov = _m.advance_entry_coverage(spec, request.fill_qty)
        if new_cov <= spec.covered_qty_dec and spec.target_qty_dec > Decimal(0):
            if self._registry.active_stops_for(str(spec.instrument_id)):
                self._registry.clear_pending_entry_stop(lookup_cid)
            return None
        synced_cid = self._sync_stop_after_entry(spec, new_cov if new_cov > Decimal(0) else spec.target_qty_dec, request)
        if synced_cid is not None:
            spec.covered_qty_dec = new_cov
            if spec.target_qty_dec <= Decimal(0) or new_cov >= spec.target_qty_dec:
                self._registry.clear_pending_entry_stop(lookup_cid)
        return synced_cid

    def _sync_stop_after_entry(self, spec: _m.PendingEntryStopSpec, eff_cov: Decimal, request: _m.EntryFillStopSyncRequest) -> str | None:
        inst_id, abs_net = spec.instrument_id, abs(self._host.open_position_signed_qty(spec.instrument_id))
        desired = max(abs_net, spec.initial_pos_qty_dec + eff_cov) if abs_net <= spec.initial_pos_qty_dec else max(abs_net, eff_cov)
        if desired <= Decimal(0):
            return None
        disp = _m.StopSideDisposition.LONG if spec.entry_side == OrderSide.BUY else _m.StopSideDisposition.SHORT
        target_px = _m.tighten_stop_price(spec.stop_loss_price or float(self._registry.confirmed_stop_price or 0.0), self._host.trailing_stop_price(), disp)
        breached, eff_mkt = self._check_breach(inst_id, target_px, disp, (request.fill_price, request.fill_ts_ns))
        if breached:
            return self._fail_closed_or_alert_oco(inst_id, "", desired, eff_mkt, ("FILL_BAR_STOP_BREACHED_IMMEDIATE_EXIT", "FILL_BAR_STOP_BREACHED_EXIT_SUPPRESSED"))
        open_stops = self.get_open_protective_stop_orders(inst_id)
        if len(open_stops) == 1:
            return self._update_single_entry_stop(open_stops[0], spec, desired, target_px)
        if open_stops:
            return self._register_deferred_replace_group(inst_id, open_stops, desired, target_px, spec.parent_entry_cid)
        return self._submit_or_fail_closed(inst_id, desired, target_px, spec.parent_entry_cid, (f"PROTECTIVE_STOP_SUBMISSION_FAILED:{spec.parent_entry_cid}", ""))

    def _update_single_entry_stop(self, ex_stop: object, spec: _m.PendingEntryStopSpec, desired: Decimal, target_px: float) -> str | None:
        ex_cid = _m.order_cid(ex_stop)
        ex_qty = self._registry.stop_qty_for(ex_cid) or _m.order_qty_or_default(ex_stop, Decimal(0))
        ex_px = self._registry.stop_price_for(ex_cid) or _m.extract_price_float(getattr(ex_stop, "trigger_price", None))
        if ex_qty >= desired and (target_px <= 0.0 or ex_px <= 0.0 or abs(ex_px - target_px) < 1e-6):
            return ex_cid
        eff_px = target_px if target_px > 0.0 else ex_px
        return self._dispatch_single_stop_update(ex_stop, spec.instrument_id, desired, eff_px, spec.parent_entry_cid)


__all__ = ["ProtectiveStopLifecycleManager"]
