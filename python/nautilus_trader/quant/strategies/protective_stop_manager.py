"""Deep module managing protective stop lifecycle, Broker-ACK gating, and OCO sync."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from collections.abc import Sequence
from decimal import Decimal

from nautilus_trader.model import ClientOrderId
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
        self._notify_leg(_m.StopReplacementNotice(sym, cid, cid, qty, px_dec, _m.OcoStopLegStatus.ACTIVE))
        self._register_oco(sym, max(qty, self._registry.active_covered_qty(str(inst))), px_f, cid)
        self._governance.update_stop_price(sym, px_dec)

    def _check_breach(self, inst: InstrumentId, stop_px: float, disp: _m.StopSideDisposition, fill_ctx: tuple[float | None, int | None] = (None, None)) -> tuple[bool, float]:
        if stop_px <= 0.0:
            return False, 0.0
        eff_px = self._host.check_fresh_quote_breach(inst, float(fill_ctx[0]), int(fill_ctx[1] or 0), PlanSide.LONG if disp is _m.StopSideDisposition.LONG else PlanSide.SHORT) if (fill_ctx[0] is not None and fill_ctx[0] > 0.0) else self._host.resolve_latest_market_price(inst)
        return (_m.is_stop_price_breached(_m.extract_price_float(self._host.format_price(float(stop_px), inst)), eff_px, disp), eff_px) if eff_px > 0.0 else (False, 0.0)

    def _resolve_fail_closed_ref_price(self, inst: InstrumentId, ref_px: float) -> float:
        if (eff_ref := float(ref_px)) > 0.0:
            return eff_ref
        if (mkt_px := float(self._host.resolve_latest_market_price(inst) or 0.0)) > 0.0:
            return mkt_px
        if str(inst) == str(self._host.primary_instrument_id()):
            return float(self._host.latest_bar_close_price() or 0.0)
        return 0.0

    def _trigger_fail_closed_exit(self, inst: InstrumentId, reason: str, qty: Decimal, ref_px: float, invalidate_cid: str | None = None) -> str | None:
        eff_qty = float(qty) if qty > Decimal(0) else max(self._host.current_position_qty(inst), float(self._host.entry_filled_qty(inst)))
        if eff_qty <= 0.0:
            return None
        eff_ref = self._resolve_fail_closed_ref_price(inst, ref_px)
        sym, qty_dec = _m.normalize_symbol(inst), Decimal(f"{eff_qty:.6f}")
        self._host.cancel_open_entries_and_freeze_mode(inst)
        if invalidate_cid is not None:
            notify_oco_fail_closed(self._governance, symbol=sym, broker_order_id=invalidate_cid, pos_qty=qty_dec, reason=reason)
        self._governance.begin_safe_exit(sym)
        stop_cids = tuple(_m.order_cid(o) for o in self.get_open_protective_stop_orders(inst) if _m.order_cid(o))
        exit_cid = self._safe_exit.initiate_safe_exit(SafeExitInitiationRequest(inst, _m.exit_side(self._disp(inst)), qty_dec, eff_ref, reason, ("STOP_LOSS", "PROTECTIVE_STOP"), stop_cids))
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

    def _has_live_exposure(self, inst: InstrumentId) -> bool:
        return self._host.current_position_qty(inst) > 0.0 or self._host.entry_filled_qty(inst) > Decimal(0)

    def _record_stop_submission_tca(self, inst: InstrumentId, cid: str, receipt: _m.StopOrderSubmitReceipt) -> None:
        sym, px_dec = _m.normalize_symbol(inst), receipt.formatted_stop_price
        gov_plan, gov_item = self._governance.lookup_plan_ids(sym)
        params = getattr(receipt.order, "exec_algorithm_params", None)
        if isinstance(params, Mapping):
            gov_plan, gov_item = (params.get("plan_id") or gov_plan), (params.get("plan_item_id") or params.get("item_id") or gov_item)
        self._governance.record_stop_tca(_m.StopTcaRecordRequest(client_order_id=cid, instrument_id=str(inst), qty=receipt.formatted_qty, stop_price=px_dec if px_dec > Decimal(0) else None, plan_id=gov_plan, plan_item_id=gov_item, signal_ts_ns=self._host.current_clock_ns()))
        if px_dec > Decimal(0):
            self._governance.update_stop_price(sym, px_dec)

    def _submit_new_stop(self, inst: InstrumentId, disp: _m.StopSideDisposition, qty: Decimal, stop_px: float, parent_entry_cid: str) -> str | None:
        if stop_px <= 0.0 or qty <= Decimal(0):
            return None
        built: list[str] = []
        receipt = self._host.build_and_submit_stop_market(_m.StopOrderSubmitSpec(inst, _m.exit_side(disp), qty, float(stop_px), ("PROTECTIVE_STOP", "STOP_LOSS"), parent_entry_cid, lambda rec: (built.append(rec.client_order_id), self._registry.register_submitted_stop(rec, inst, self._host.post_warmup_bar_seq()), None)[2]))
        if receipt is None:
            if built:
                self._registry.remove_tracked_stop(built[0], inst, self._host)
            return None
        if not built:
            self._registry.register_submitted_stop(receipt, inst, self._host.post_warmup_bar_seq())
        cid, cached = receipt.client_order_id, (self._host.lookup_order(receipt.client_order_id) or receipt.order)
        if cached is not None and _m.normalize_order_status(cached) in _REJECTED_STATUSES:
            self._registry.remove_tracked_stop(cid, inst, self._host)
            return None
        self._record_stop_submission_tca(inst, cid, receipt)
        if self._host.is_order_filled(cid):
            self._registry.remove_tracked_stop(cid, inst, self._host)
            return None
        return cid

    def _submit_or_fail_closed(self, inst: InstrumentId, qty: Decimal, px: float, parent_cid: str, fail_ctx: tuple[str, str]) -> str | None:
        new_cid = self._submit_new_stop(inst, self._disp(inst), qty, px, parent_cid)
        if not new_cid:
            self._registry.set_single_active_stop(str(inst), None)
            if self._has_live_exposure(inst):
                self._trigger_fail_closed_exit(inst, fail_ctx[0], Decimal(0), px, fail_ctx[1])
            return None
        self._notify_leg(_m.StopReplacementNotice(_m.normalize_symbol(inst), fail_ctx[1] or new_cid, new_cid, qty, Decimal(f"{float(px):.4f}"), _m.OcoStopLegStatus.ACTIVE))
        self._registry.set_single_active_stop(str(inst), new_cid)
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
        if self._has_live_exposure(instrument_id):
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

    def _collect_replace_candidates(self, target_inst: InstrumentId | None, open_stops: Sequence[object]) -> dict[str, object]:
        active = self._registry.active_stops_for(str(target_inst)) if target_inst is not None else ()
        return {p: self._registry.stop_order_for(p) or ClientOrderId(p) for p in active if p} | {c: o for o in open_stops if (c := _m.order_cid(o))}

    def _register_deferred_replace_group(self, target_inst: InstrumentId, by_cid: dict[str, object], desired_qty: Decimal, stop_px: float, parent_entry_cid: str) -> str | None:
        sym, old_cids = _m.normalize_symbol(target_inst), list(by_cid.keys())
        planned_id = f"deferred-replace-{sym}-{self._host.current_clock_ns()}"
        for old_cid, old_stop in by_cid.items():
            self._registry.mark_replaced_cid(old_cid, f"replacing-{sym}")
            self._notify_leg(_m.StopReplacementNotice(sym, old_cid, planned_id, desired_qty, Decimal(f"{float(stop_px):.4f}"), _m.OcoStopLegStatus.REPLACING))
            self._registry.remove_tracked_stop(old_cid, target_inst, self._host)
            cached = self._host.lookup_order(old_stop) or self._host.lookup_order(old_cid)
            if cached is None or (not bool(getattr(cached, "is_closed", True)) and _m.normalize_order_status(cached) != "PENDING_CANCEL"):
                self._host.dispatch_cancel_order(old_stop)
        still_open = self._registry.collect_still_open_cids(str(target_inst), old_cids, by_cid, self._host)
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
        latest_px = self._host.resolve_latest_market_price(inst)
        bar_px = self._host.latest_bar_close_price() if str(inst) == str(self._host.primary_instrument_id()) else 0.0
        market_px = max(latest_px, bar_px) if (latest_px <= 0.0 or bar_px <= 0.0) else (min(latest_px, bar_px) if disp is _m.StopSideDisposition.LONG else max(latest_px, bar_px))
        tick, fmt_new = float(self._host.resolve_tick_size(inst)), _m.extract_price_float(self._host.format_price(raw_px, inst))
        if market_px <= tick or not _m.is_stop_price_breached(fmt_new, market_px, disp):
            return raw_px
        if not (clamped := _m.clamp_stop_outside_market(fmt_new, market_px, tick, 0.0, disp)) or clamped <= 0.0:
            return None
        fmt_clamped = _m.extract_price_float(self._host.format_price(clamped, inst))
        return fmt_clamped if _m.tightens_venue_stop(fmt_clamped, self._registry.current_venue_stop_price(open_stops, disp), disp) else None

    def _dispatch_single_stop_update(self, ex_stop: object, inst: InstrumentId, qty: Decimal, px: float, parent_cid: str) -> tuple[_m.ModifyDispatchStatus, str | None]:
        ex_cid, sym = _m.order_cid(ex_stop), _m.normalize_symbol(inst)
        if self._registry.is_order_unconfirmed_submitted(ex_stop, self._host):
            return _m.ModifyDispatchStatus.DISPATCHED, self._queue_unconfirmed_sync(ex_cid, sym, float(qty), px)
        st = self.apply_atomic_modify(ex_stop, qty, px, inst)
        if st is not _m.ModifyDispatchStatus.ORDER_NOT_LIVE:
            return st, (ex_cid if st in (_m.ModifyDispatchStatus.DISPATCHED, _m.ModifyDispatchStatus.UNCHANGED_NOOP) else None)
        self._registry.remove_tracked_stop(ex_cid, inst, self._host)
        if open_after := self.get_open_protective_stop_orders(inst):
            return _m.ModifyDispatchStatus.DISPATCHED, self._register_deferred_replace_group(inst, self._collect_replace_candidates(None, open_after), qty, px, parent_cid)
        new_cid = self._submit_or_fail_closed(inst, qty, px, parent_cid, (f"PROTECTIVE_STOP_NOT_LIVE_REPLACE_FAILED:{ex_cid}", ex_cid))
        return (_m.ModifyDispatchStatus.DISPATCHED, new_cid) if new_cid else (_m.ModifyDispatchStatus.DISPATCH_FAILED, None)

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
            return self._register_deferred_replace_group(instrument_id, self._collect_replace_candidates(None, open_stops), desired_qty, adj_px, parent_cid)
        st, cid = self._dispatch_single_stop_update(open_stops[0], instrument_id, desired_qty, adj_px, parent_cid)
        return cid if st is _m.ModifyDispatchStatus.DISPATCHED else None

    def _prepare_pending_modify(self, order: object, cid: str, inst: InstrumentId, qty_dec: Decimal, rounded_px: float) -> tuple[Decimal, float, float, str]:
        base_px = self._registry.stop_price_for(cid) or float(self._registry.confirmed_stop_price or 0.0)
        timer_name = f"stop_modify_ack_{cid}"
        self._registry.register_pending_modify(_m.PendingStopModify(cid, str(inst), max(Decimal(0), self._registry.stop_qty_for(cid)), Decimal(f"{max(0.0, base_px):.6f}"), qty_dec, Decimal(f"{rounded_px:.6f}"), self._host.current_clock_ns(), timer_name), order)
        return qty_dec, (base_px if base_px > 0.0 else rounded_px), rounded_px, timer_name

    def _finalize_modify_dispatch(self, status: _m.ModifyDispatchStatus, cid: str, inst: InstrumentId, pending_ctx: tuple[Decimal, float, float, str] | None) -> _m.ModifyDispatchStatus:
        if status is not _m.ModifyDispatchStatus.DISPATCHED:
            if pending_ctx is not None:
                self._registry.rollback_on_rejection(cid)
            if status is _m.ModifyDispatchStatus.DISPATCH_FAILED and (pos_qty := self._host.current_position_qty(inst)) > 0.0:
                self._trigger_fail_closed_exit(inst, f"ATOMIC_STOP_MODIFY_FAILED:{cid}", Decimal(f"{pos_qty:.6f}"), pending_ctx[2] if pending_ctx else 0.0, cid)
            return status
        if pending_ctx is not None and self._registry.pending_modify_for(cid) is not None:
            self._host.schedule_ack_timeout(pending_ctx[3], self._registry.ack_timeout_secs, self.on_stop_modify_ack_timeout)
            self._notify_leg(_m.StopReplacementNotice(_m.normalize_symbol(inst), cid, cid, pending_ctx[0], Decimal(f"{pending_ctx[1]:.4f}"), _m.OcoStopLegStatus.REPLACING))
        return _m.ModifyDispatchStatus.DISPATCHED

    def _apply_noop_modify(self, existing_cid: str, instrument_id: InstrumentId, qty_dec: Decimal, rounded_px: float) -> _m.ModifyDispatchStatus:
        sym, px_dec = _m.normalize_symbol(instrument_id), Decimal(f"{rounded_px:.4f}")
        self._registry.apply_confirmed_update(existing_cid, qty_dec, Decimal(f"{rounded_px:.6f}"))
        self._notify_leg(_m.StopReplacementNotice(sym, "", existing_cid, qty_dec, px_dec, _m.OcoStopLegStatus.ACTIVE))
        self._governance.update_stop_price(sym, px_dec)
        return _m.ModifyDispatchStatus.UNCHANGED_NOOP

    def apply_atomic_modify(self, order: object, target_qty: Decimal, target_stop_px: float, instrument_id: InstrumentId) -> _m.ModifyDispatchStatus:
        existing_cid = _m.order_cid(order) or (self._registry.primary_stop_cid or "")
        qty_obj = self._host.format_quantity(target_qty, instrument_id)
        qty_dec, tick_dec = _m.coerce_decimal(qty_obj, "0"), self._host.resolve_tick_size(instrument_id)
        rounded_px = float(quantize_price_rule_612(Decimal(f"{max(0.0, float(target_stop_px)):.6f}"), side=self._host.plan_side(), tick_size=tick_dec))
        if self._registry.is_atomic_modify_noop(existing_cid, qty_dec, rounded_px, tick_dec):
            return self._apply_noop_modify(existing_cid, instrument_id, qty_dec, rounded_px)
        pending_ctx = self._prepare_pending_modify(order, existing_cid, instrument_id, qty_dec, rounded_px) if (existing_cid and qty_dec > Decimal(0) and rounded_px > 0.0) else None
        status = self._host.dispatch_modify_order(order, qty_obj, self._host.format_price(rounded_px, instrument_id))
        return self._finalize_modify_dispatch(status, existing_cid, instrument_id, pending_ctx)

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
        target_px = _m.tighten_stop_price(spec.stop_loss_price or float(self._registry.confirmed_stop_price or 0.0), self._host.current_trailing_stop_price(), disp)
        breached, eff_mkt = self._check_breach(inst_id, target_px, disp, (request.fill_price, request.fill_ts_ns))
        if breached:
            return self._fail_closed_or_alert_oco(inst_id, "", desired, eff_mkt, ("FILL_BAR_STOP_BREACHED_IMMEDIATE_EXIT", "FILL_BAR_STOP_BREACHED_EXIT_SUPPRESSED"))
        open_stops = self.get_open_protective_stop_orders(inst_id)
        if len(open_stops) == 1:
            return self._update_single_entry_stop(open_stops[0], spec, desired, target_px)
        if by_cid := self._collect_replace_candidates(inst_id, open_stops):
            return self._register_deferred_replace_group(inst_id, by_cid, desired, target_px, spec.parent_entry_cid)
        return self._submit_or_fail_closed(inst_id, desired, target_px, spec.parent_entry_cid, (f"PROTECTIVE_STOP_SUBMISSION_FAILED:{spec.parent_entry_cid}", ""))

    def _update_single_entry_stop(self, ex_stop: object, spec: _m.PendingEntryStopSpec, desired: Decimal, target_px: float) -> str | None:
        ex_cid = _m.order_cid(ex_stop)
        ex_qty = self._registry.stop_qty_for(ex_cid) or _m.order_qty_or_default(ex_stop, Decimal(0))
        ex_px = self._registry.stop_price_for(ex_cid) or _m.extract_price_float(getattr(ex_stop, "trigger_price", None))
        if ex_qty >= desired and (target_px <= 0.0 or ex_px <= 0.0 or abs(ex_px - target_px) < 1e-6):
            return ex_cid
        eff_px = target_px if target_px > 0.0 else ex_px
        st, cid = self._dispatch_single_stop_update(ex_stop, spec.instrument_id, desired, eff_px, spec.parent_entry_cid)
        return cid if st in (_m.ModifyDispatchStatus.DISPATCHED, _m.ModifyDispatchStatus.UNCHANGED_NOOP) else None

    def on_order_accepted(self, event: object) -> None:
        if not (cid := _m.event_cid(event)):
            return
        self._registry.record_order_accepted(cid)
        self._registry.record_venue_order_id(cid, _m.extract_event_field(event, "venue_order_id", None))
        if not self._registry.is_tracked_stop(cid):
            return
        order_obj, inst_id = self._inst_for_cid(cid)
        if (target := self._registry.resolve_resync_target(inst_id, cid, 0.0, self._host)) is not None and order_obj is not None:
            self.apply_atomic_modify(order_obj, target[0], target[1], inst_id)

    def on_order_updated(self, event: object) -> None:
        cid = _m.event_cid(event)
        pending_ack = self._registry.pending_modify_for(cid) if cid else None
        if not cid or (not self._registry.is_tracked_stop(cid) and pending_ack is None):
            return
        self._registry.record_venue_order_id(cid, _m.extract_event_field(event, "venue_order_id", None))
        res = self._registry.commit_broker_ack(_m.build_stop_modify_ack_command(cid, event))
        if pending_ack is not None and res.outcome == _m.StopModifyAckOutcome.STALE_OR_IGNORED:
            return
        if res.timeout_timer_name:
            self._host.cancel_ack_timeout(res.timeout_timer_name)
        order_obj, target_inst = self._inst_for_cid(cid)
        target_inst = InstrumentId.from_str(res.instrument_id) if res.instrument_id else target_inst
        self._commit_updated_stop(target_inst, cid, order_obj, (res.committed_qty, res.committed_stop_price, res.outcome))

    def _commit_updated_stop(self, target_inst: InstrumentId, cid: str, order_obj: object | None, ack_info: tuple[Decimal, Decimal, _m.StopModifyAckOutcome]) -> None:
        conf_qty, conf_px_dec, outcome = ack_info
        self._registry.apply_confirmed_update(cid, conf_qty, conf_px_dec)
        eff_qty = self._registry.stop_qty_for(cid) or conf_qty
        eff_px = self._registry.stop_price_for(cid) or float(self._registry.confirmed_stop_price or conf_px_dec)
        if outcome is _m.StopModifyAckOutcome.COMMITTED_PENDING_MODIFY and eff_px > 0.0:
            self._host.sync_trailing_stop_price(_m.tighten_stop_price(eff_px, self._host.current_trailing_stop_price(), self._disp(target_inst)))
        if conf_px_dec > Decimal(0):
            self._governance.update_stop_tca_trigger(cid, conf_px_dec)
        if self._safe_exit.is_pending_stop_cid(cid):
            self._host.dispatch_cancel_order(order_obj if order_obj is not None else ClientOrderId(cid))
            return
        self._finish_updated_stop(target_inst, cid, order_obj, (eff_qty, eff_px, outcome))

    def _finish_updated_stop(self, target_inst: InstrumentId, cid: str, order_obj: object | None, committed: tuple[Decimal, float, _m.StopModifyAckOutcome]) -> None:
        conf_qty, conf_px, outcome = committed
        if order_obj is not None and self._registry.is_order_unconfirmed_submitted(order_obj, self._host):
            if outcome == _m.StopModifyAckOutcome.COMMITTED_PENDING_MODIFY and self._registry.pending_stop_sync is None:
                self._sync_oco_active(target_inst, cid, conf_qty, conf_px)
            elif conf_px > 0.0 and conf_qty > Decimal(0):
                self._governance.update_stop_price(_m.normalize_symbol(target_inst), Decimal(f"{conf_px:.4f}"))
            return
        target = self._registry.resolve_resync_target(target_inst, cid, conf_px, self._host)
        if target is not None and order_obj is not None:
            self.apply_atomic_modify(order_obj, target[0], target[1], target_inst)
        else:
            self._sync_oco_active(target_inst, cid, conf_qty, conf_px)

    def _apply_rollback(self, rb: _m.StopModifyRollbackResult) -> tuple[bool, float]:
        if rb.timeout_timer_name:
            self._host.cancel_ack_timeout(rb.timeout_timer_name)
        if not rb.had_pending:
            return False, 0.0
        has_prior, attempted_px = self._registry.apply_rollback_baseline(rb.client_order_id, rb)
        if has_prior:
            self._host.sync_trailing_stop_price(float(rb.restored_stop_price))
            self._governance.update_stop_tca_trigger(rb.client_order_id, rb.restored_stop_price)
            inst = InstrumentId.from_str(rb.instrument_id) if rb.instrument_id else self._host.primary_instrument_id()
            self._sync_oco_active(inst, rb.client_order_id, rb.restored_qty or self._registry.stop_qty_for(rb.client_order_id), float(rb.restored_stop_price))
        return has_prior, attempted_px

    def on_stop_modify_ack_timeout(self, event_or_timer_name: object) -> None:
        timer_name = event_or_timer_name if isinstance(event_or_timer_name, str) else str(_m.extract_event_field(event_or_timer_name, "name", "") or "")
        if not (rb := self._registry.rollback_on_timeout(timer_name)).had_pending:
            return
        self._apply_rollback(rb)
        logger.warning("Stop modify ACK timeout (%s) for %s; rolled back to prior baseline", timer_name, rb.client_order_id)
        inst = InstrumentId.from_str(rb.instrument_id) if rb.instrument_id else self._host.primary_instrument_id()
        signed_pos = self._host.open_position_signed_qty(inst)
        live_px = float(rb.restored_stop_price) if rb.restored_stop_price > Decimal(0) else float(self._registry.confirmed_stop_price or 0.0)
        breached, latest_px = self._check_breach(inst, live_px, self._disp(inst))
        if signed_pos != Decimal(0) and breached:
            self._trigger_fail_closed_exit(inst, f"STOP_MODIFY_ACK_TIMEOUT_BREACHED:{rb.client_order_id}", abs(signed_pos), latest_px, rb.client_order_id)

    def _live_reject_prices(self, cid: str, has_prior: bool, attempted_px: float, disp: _m.StopSideDisposition) -> tuple[float, float]:
        live_px = float(self._registry.confirmed_stop_price or self._registry.stop_price_for(cid) or 0.0)
        if not has_prior:
            live_px = _m.tighten_stop_price(live_px, self._host.current_trailing_stop_price(), disp)
        live_px = live_px if live_px > 0.0 else float(self._host.plan_initial_stop_price() or 0.0)
        target_px = _m.tighten_stop_price(attempted_px if attempted_px > 0.0 else live_px, self._host.current_trailing_stop_price(), disp)
        return live_px, target_px

    def _handle_live_modify_rejection(self, cid: str, order_obj: object | None, target_inst: InstrumentId, rb_info: tuple[bool, float], reason_l: str) -> None:
        pos_f = self._host.current_position_qty(target_inst)
        target_qty = pos_f or float(self._registry.stop_qty_for(cid) or self._registry.primary_stop_qty)
        disp = self._disp(target_inst)
        live_px, target_px = self._live_reject_prices(cid, rb_info[0], rb_info[1], disp)
        if target_qty <= 0.0 or live_px <= 0.0:
            return
        sym, qty_dec = _m.normalize_symbol(target_inst), Decimal(f"{target_qty:.6f}")
        latest_px, fmt_live = self._host.resolve_latest_market_price(target_inst), _m.extract_price_float(self._host.format_price(live_px, target_inst))
        if (pos_f > 0.0 or self._host.open_position_signed_qty(target_inst) != Decimal(0)) and _m.is_modify_rejection_breached(reason_l, fmt_live, latest_px, disp):
            self._fail_closed_or_alert_oco(target_inst, cid, qty_dec, latest_px or target_px, ("PROTECTIVE_STOP_MODIFY_BREACHED_FAIL_CLOSED", f"EMERGENCY_EXIT_FAILED_ON_STOP_MODIFY_REJECT:{cid}:{reason_l}"))
            return
        self._notify_leg(_m.StopReplacementNotice(sym, cid, f"deferred-replace-{cid}", qty_dec, Decimal(f"{live_px:.4f}"), _m.OcoStopLegStatus.REPLACING))
        self._registry.register_single_deferred_replace(cid, target_inst, target_qty, target_px)
        self._host.dispatch_cancel_order(order_obj or ClientOrderId(cid))

    def on_order_modify_rejected(self, event: object) -> None:
        if not (cid := _m.event_cid(event)) or not self._registry.is_tracked_stop(cid) or self._host.is_order_filled(cid):
            return
        order_obj, target_inst = self._inst_for_cid(cid)
        if order_obj is not None and _m.normalize_order_status(order_obj) == "FILLED":
            return
        rb_info = self._apply_rollback(self._registry.rollback_on_rejection(cid))
        if self._safe_exit.is_pending_stop_cid(cid):
            self._host.dispatch_cancel_order(order_obj or ClientOrderId(cid))
            return
        self._handle_live_modify_rejection(cid, order_obj, target_inst, rb_info, str(_m.extract_event_field(event, "reason", "") or "").lower())

    def _consume_and_replace_deferred(self, cid: str, meta: _m.DeferredReplaceGroup | None, fallback: tuple[float, float] | None, prefix: str) -> None:
        if (consumed := self._registry.consume_deferred_event(cid, meta, fallback, self._host)) is None:
            return
        target_inst, _, target_px, parent_cid = consumed
        pos_f = self._host.current_position_qty(target_inst)
        if pos_f <= 0.0 or target_px <= 0.0 or self.get_open_protective_stop_orders(target_inst):
            return
        breached, eff_mkt = self._check_breach(target_inst, target_px, self._disp(target_inst))
        qty_dec = Decimal(f"{pos_f:.6f}")
        if breached:
            self._fail_closed_or_alert_oco(target_inst, "", qty_dec, eff_mkt, ("DEFERRED_STOP_BREACHED_IMMEDIATE_EXIT", "DEFERRED_STOP_BREACHED_EXIT_SUPPRESSED"))
        else:
            self._submit_or_fail_closed(target_inst, qty_dec, target_px, parent_cid, (f"{prefix}:{cid}", cid or f"deferred-replace-{_m.normalize_symbol(target_inst)}"))

    def _is_unexpected_stop_cancel(self, cid: str, inst: InstrumentId, is_def: bool) -> bool:
        if not cid or is_def or self._safe_exit.is_pending_stop_cid(cid) or not self._registry.is_tracked_stop(cid):
            return False
        if not self._registry.consume_replaced_cid(cid):
            return True
        pos_flat = self._host.open_position_signed_qty(inst) == Decimal(0) and self._host.entry_filled_qty(inst) <= Decimal(0)
        return not pos_flat and not any(_m.order_cid(s) != cid for s in self.get_open_protective_stop_orders(inst))

    def on_order_canceled(self, event: object) -> None:
        cid = _m.event_cid(event)
        meta, fallback = self._registry.pop_deferred_for_cid(cid)
        is_def = meta is not None or (fallback is not None and self._registry.is_tracked_stop(cid))
        _, inst = self._inst_for_cid(cid)
        if self._is_unexpected_stop_cancel(cid, inst, is_def):
            self.on_order_terminal_failure(event, "CANCELED")
        else:
            self._registry.remove_tracked_stop(cid, inst, self._host)
        if is_def:
            self._consume_and_replace_deferred(cid, meta, fallback, "DEFERRED_STOP_REPLACE_SUBMISSION_FAILED")

    def _apply_cancel_reject(self, cid: str, order_obj: object | None, kind: _m.CancelRejectionKind, def_ctx: tuple[_m.DeferredReplaceGroup | None, tuple[float, float] | None]) -> None:
        meta, fallback = def_ctx
        target_inst = meta.instrument_id if meta is not None else self._host.primary_instrument_id()
        if kind is _m.CancelRejectionKind.ALREADY_GONE:
            self._registry.mark_cid_gone(cid)
            self._registry.remove_tracked_stop(cid, target_inst, self._host)
            self._consume_and_replace_deferred(cid, meta, fallback, "DEFERRED_STOP_CANCEL_REJECTED_REPLACE_FAILED")
        elif kind is _m.CancelRejectionKind.LIVE_OR_TRANSIENT:
            self._registry.discard_deferred_group_for(target_inst, meta, cid)
            self._recover_live_stop_after_cancel_reject(cid, target_inst, order_obj, float(fallback[1] if fallback else meta.target_stop_px))

    def on_order_cancel_rejected(self, event: object) -> None:
        if not (cid := _m.event_cid(event)):
            return
        order_obj, _ = self._inst_for_cid(cid)
        eff_status = "FILLED" if self._host.is_order_filled(cid) else _m.normalize_order_status(order_obj)
        kind = _m.classify_cancel_rejection_status(eff_status, str(_m.extract_event_field(event, "reason", "") or "").lower())
        if kind is _m.CancelRejectionKind.FILLED:
            return
        meta, fallback = self._registry.pop_deferred_for_cid(cid)
        if meta is None and (fallback is None or not self._registry.is_tracked_stop(cid)):
            return
        self._apply_cancel_reject(cid, order_obj, kind, (meta, fallback))

    def _recover_live_stop_after_cancel_reject(self, cid: str, target_inst: InstrumentId, order_obj: object | None, target_px: float) -> None:
        pos_f = self._host.current_position_qty(target_inst)
        ex_qty, ex_px = self._registry.restore_live_stop(str(target_inst), cid, order_obj, pos_f, target_px)
        if ex_qty > Decimal(0) and ex_px > 0.0:
            self._notify_leg(_m.StopReplacementNotice(_m.normalize_symbol(target_inst), cid, cid, ex_qty, Decimal(f"{ex_px:.4f}"), _m.OcoStopLegStatus.ACTIVE))
        if pos_f <= 0.0 or target_px <= 0.0 or not _m.resync_needed(pos_f, float(ex_qty), target_px, ex_px, float(self._host.resolve_tick_size(target_inst))):
            return
        if order_obj is not None and not self._registry.is_order_unconfirmed_submitted(order_obj, self._host):
            if self.apply_atomic_modify(order_obj, Decimal(f"{pos_f:.6f}"), target_px, target_inst) in (_m.ModifyDispatchStatus.DISPATCHED, _m.ModifyDispatchStatus.UNCHANGED_NOOP):
                return
        self._registry.set_pending_stop_sync(pos_f, target_px)

    def on_order_terminal_failure(self, event: object, status_str: str) -> None:
        if not (cid := _m.event_cid(event)) or not self._registry.is_tracked_stop(cid):
            return
        target_inst = self._inst_for_cid(cid)[1]
        self._registry.remove_tracked_stop(cid, target_inst, self._host)
        if not self._has_live_exposure(target_inst):
            return
        pos_qty = self._host.current_position_qty(target_inst)
        reason_msg, st = str(_m.extract_event_field(event, "reason", "UNKNOWN") or "UNKNOWN"), status_str.upper()
        qty_dec = Decimal(f"{pos_qty:.6f}") if pos_qty > 0.0 else self._host.entry_filled_qty(target_inst)
        self._fail_closed_or_alert_oco(target_inst, cid, qty_dec, 0.0, (f"PROTECTIVE_STOP_{st}_FAIL_CLOSED", f"EMERGENCY_EXIT_FAILED_ON_STOP_{st}:{cid}:{reason_msg}"))

    def _record_tracked_stop_fill(self, cid: str, fill_qty: Decimal, completeness: _m.FillCompleteness) -> None:
        order_obj, target_inst = self._inst_for_cid(cid)
        stop_total = self._registry.stop_qty_for(cid) or _m.order_qty_or_default(order_obj, Decimal(0))
        if completeness is _m.FillCompleteness.FULL and (stop_total <= Decimal(0) or fill_qty >= stop_total):
            self._registry.remove_tracked_stop(cid, target_inst, self._host)
        else:
            self._registry.set_stop_qty_for(cid, _m.remaining_stop_qty(order_obj, stop_total, fill_qty))

    def on_stop_filled(self, cid: str, fill_qty: Decimal, completeness: _m.FillCompleteness, event_ts_ns: int) -> bool:
        is_tracked = self._registry.is_tracked_stop(cid)
        meta, fallback = self._registry.pop_deferred_for_cid(cid)
        if not is_tracked and meta is None:
            return False
        if is_tracked:
            self._record_tracked_stop_fill(cid, fill_qty, completeness)
        if meta is not None or (is_tracked and fallback is not None):
            self._consume_and_replace_deferred(cid, meta, fallback, "DEFERRED_STOP_FILL_REPLACE_FAILED")
        return True

    def on_exit_residual_uncovered(self, instrument_id: InstrumentId, rem_signed: Decimal, fill_px: float | None, fill_ts_ns: int | None) -> None:
        if rem_signed == Decimal(0) or not self._host.should_submit_protective_stop() or self._registry.active_covered_qty(str(instrument_id)) >= (rem_abs := abs(rem_signed)):
            return
        disp = _m.stop_disposition_from_side(rem_signed, self._host.plan_side())
        stop_px = _m.tighten_stop_price(float(self.current_tightest_stop_price(instrument_id) or self._registry.confirmed_stop_price or 0.0), self._host.current_trailing_stop_price(), disp)
        if stop_px <= 0.0:
            return
        breached, eff_mkt = self._check_breach(instrument_id, stop_px, disp, (fill_px, fill_ts_ns))
        if breached:
            self._fail_closed_or_alert_oco(instrument_id, "", rem_abs, eff_mkt, ("RESIDUAL_STOP_BREACHED_IMMEDIATE_EXIT", "RESIDUAL_STOP_BREACHED_EXIT_SUPPRESSED"))
        else:
            self._submit_new_stop(instrument_id, disp, rem_abs, stop_px, f"residual-{_m.normalize_symbol(instrument_id)}")

    def cancel_all_for_instrument(self, instrument_id: InstrumentId) -> None:
        open_stops = self.get_open_protective_stop_orders(instrument_id)
        self._registry.clear_instrument_stops(instrument_id, open_stops, self._host)
        for stop_order in open_stops:
            self._host.dispatch_cancel_order(stop_order)


__all__ = ["ProtectiveStopLifecycleManager"]
