"""Plan-gated entry signal arming, delayed execution queue, order risk gating, and dispatch."""

from __future__ import annotations

import logging
import math
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from quant_kernel.contracts import Environment
from quant_kernel.contracts import LotId
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import OrderClass
from quant_kernel.contracts import permits

from nautilus_trader.model import ExecAlgorithmId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.execution_seams import StrategyGovernancePort
from nautilus_trader.quant.contracts.models import ExecAlgorithm
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import TriggerPolicy
from nautilus_trader.quant.contracts.models import default_limit_collar_for_archetype
from nautilus_trader.quant.contracts.ports import ProtectionAction
from nautilus_trader.quant.execution_algorithms.collared_twap import COLLARED_TWAP_EXEC_ALGORITHM_ID
from nautilus_trader.quant.strategies import entry_models as em
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryCancelRejectEvent
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryFillUpdate
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryProtectionEvalInput
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryProtectionWiring
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import (
    TrackedEntryRecord as _EntryRec,
)
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import bar_ts_ns as _ts_ns
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import build_tracked_entry_record
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import evaluate_record_protection
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import inst_symbol as _sym
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import positive_float as _pos
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import reanchor_delayed_entry
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import (
    root_client_order_id as _root_cid,
)
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import valid_until_ns as _vu_ns
from nautilus_trader.quant.strategies._entry_protection_fsm import EntryProtectionCoordinator
from nautilus_trader.quant.strategies._entry_protection_fsm import EntryRetireOptions
from nautilus_trader.quant.strategies.bar_feature_window import BarFeatureWindow
from nautilus_trader.quant.strategies.entry_models import EntryHostPort
from nautilus_trader.quant.strategies.entry_protection import EntryProtectionProtocol
from nautilus_trader.quant.strategies.protective_stop_models import FillCompleteness
from nautilus_trader.quant.strategies.protective_stop_models import PendingEntryStopSpec
from nautilus_trader.quant.strategies.safe_exit_machine import SafeExitInitiationRequest


if TYPE_CHECKING:
    from nautilus_trader.model import Bar
    from nautilus_trader.quant.strategies.base import EntryPolicyConfig
    from nautilus_trader.quant.strategies.base import StopRatchetConfig

log = logging.getLogger(__name__)
_EPOCH_NS = 100_000_000_000_000_000
_NS_SEC = 1_000_000_000.0
_ET_ZONE = ZoneInfo("America/New_York")
_REQ = "REQUIRED"


def _dir_stop(s: float, ref: float, side: OrderSide) -> bool:
    return s > 0.0 and ((s < ref) if side == OrderSide.BUY else (s > ref))


def _algo_id(p: EntryPolicyConfig) -> ExecAlgorithmId | None:
    a = p.execution_spec.exec_algorithm
    if a == ExecAlgorithm.COLLARED_TWAP and p.exec_algorithm_id is not None:
        return COLLARED_TWAP_EXEC_ALGORITHM_ID
    return None if a == ExecAlgorithm.DIRECT_COLLARED_LIMIT else p.exec_algorithm_id


class PlanGatedEntryDispatcher:
    """Signal arming, delayed execution queue, risk clamping, and limit entry dispatcher."""

    def __init__(self, host: EntryHostPort, governance: StrategyGovernancePort, feature_window: BarFeatureWindow) -> None:
        self._h = host
        self._gov = governance
        self._fw = feature_window
        self._armed: em.ArmedEntrySignal | None = None
        self._fsm = EntryProtectionCoordinator()
        self._active: dict[str, _EntryRec] = self._fsm.active
        self._queue: list[em.DelayedOrderItem] = []
        self._flushing: bool = False
        self._mode_decision: ModeDecision | None = None
        self._protection = EntryProtectionProtocol()
        self._protection_wiring: EntryProtectionWiring | None = None
        self._protection_env: Environment = Environment.PAPER
        self._exec_param_overrides: dict[str, dict[str, str]] = {}
        self._lot_id_by_cid: dict[str, LotId] = {}

    def bind_safety_spine(self, wiring: EntryProtectionWiring, *, environment: Environment | None = None) -> None:
        """Bind broker, ExitRouter, stop-coverage, and stop-arm callbacks for T_naked enforcement."""
        self._protection_wiring = wiring
        if environment is not None:
            self._protection_env = environment

    def _effective_wiring(self) -> EntryProtectionWiring | None:
        w = self._protection_wiring
        if w is None:
            return EntryProtectionWiring(cancel_symbol_entries_fn=self._gov.cancel_symbol_entries)
        return w if w.cancel_symbol_entries_fn is not None else replace(w, cancel_symbol_entries_fn=self._gov.cancel_symbol_entries)

    def _now_ns(self, explicit_ns: int = 0) -> int:
        return explicit_ns if explicit_ns > 0 else (self._h.current_clock_ns() or max(self._fw.last_exec_bar_ts_ns, self._fw.last_bar_ts_ns))

    def set_exec_param(
        self,
        key: str,
        value: str,
        instrument_id: InstrumentId | None = None,
    ) -> None:
        """Set execution algorithm parameter override (e.g. `adverse_drop_floor_price`)."""
        bucket = str(instrument_id) if instrument_id is not None else "*"
        self._exec_param_overrides.setdefault(bucket, {})[str(key)] = str(value)

    def record_entry_fill_from_event(self, event: object, cid: str = "") -> LotId | None:
        """Persist entry fill via bound `LotLedger` callback and bind real UUID `LotId`."""
        wiring = self._protection_wiring
        if wiring is None:
            return None
        lot_id = wiring.record_entry_fill_fn(event)
        if lot_id is None:
            return None
        rcid = _root_cid(cid) if cid else ""
        if cid:
            self._lot_id_by_cid[cid] = lot_id
        if rcid:
            self._lot_id_by_cid[rcid] = lot_id
        for rec in self._active.values():
            if not cid or rec.cid in (cid, rcid):
                rec.lot_id = lot_id
        return lot_id

    def bind_mode_decision(self, decision: ModeDecision | None) -> None:
        """Update active `ModeDecision` lattice controlling NEW_ENTRY admission."""
        self._mode_decision = decision

    @property
    def armed_entry_signal(self) -> em.ArmedEntrySignal | None:
        return self._armed

    @property
    def is_flushing_delayed_orders(self) -> bool:
        return self._flushing

    def rebind_governance(self, governance: StrategyGovernancePort) -> None:
        """Rebind governance adapter."""
        self._gov = governance

    def clear_armed_signal(self) -> None:
        """Clear armed breakout or AVWAP pullback signal."""
        self._armed = None

    def is_entry_past_valid_until(self, now_ts_ns: int | None = None) -> bool:
        """Return True when time exceeds locked `valid_until`."""
        vu = _vu_ns(self._h.stop_ratchet_config().plan_risk_envelope)
        if vu <= 0:
            return False
        now = int(now_ts_ns or 0) or max(self._fw.last_exec_bar_ts_ns, self._fw.last_bar_ts_ns) or self._h.current_clock_ns()
        return now > vu

    def clear_armed_if_expired(self, now_ts_ns: int) -> bool:
        """Clear armed signal if past `valid_until`; return True if cleared."""
        if self._armed is None or not self.is_entry_past_valid_until(now_ts_ns):
            return False
        self._armed = None
        return True

    def dispatch_signal(self, request: em.EntrySignalRequest) -> str:
        """Dispatch immediate entry or arm pending execution-bar trigger."""
        ts = _ts_ns(request.bar)
        if self.is_entry_past_valid_until(ts):
            self._armed = None
            return ""
        p = self._h.entry_policy()
        spec = p.execution_spec
        if spec.trigger_policy == TriggerPolicy.FIRST_WINDOW_IMMEDIATE or p.execution_bar_type == p.bar_type:
            return self._fire_immediate(request, self._eff_atr(0.0, p))
        mq, tq = spec.window_quantile, request.tod_volume_quantile
        if spec.trigger_policy == TriggerPolicy.HYBRID_15M_1M_BREAKOUT and mq is not None and tq is not None and tq < float(mq):
            return ""
        b = request.bar
        ext = b.high.as_double() if request.order_side == OrderSide.BUY else b.low.as_double()
        self._armed = em.ArmedEntrySignal(
            order_side=request.order_side, breakout_level=float(ext), reference_price=float(request.reference_price),
            stop_loss_price=float(request.stop_loss_price), tags=tuple(request.tags), armed_ts_ns=ts, trigger_policy=spec.trigger_policy,
        )
        return ""

    def _fire_immediate(self, r: em.EntrySignalRequest, atr: float) -> str:
        b = r.bar
        def_pk = float(b.high.as_double()) if r.order_side == OrderSide.BUY else float(b.low.as_double())
        pk = r.peak_favorable_price if r.peak_favorable_price is not None else def_pk
        prev = self._h.ratchet_anchor_for_entry(r.stop_loss_price, pk)
        cid = self.submit_plan_gated_entry(em.PlanGatedEntryRequest(order_side=r.order_side, reference_price=r.reference_price, atr=atr, limit_price=r.reference_price, stop_loss_price=r.stop_loss_price, tags=tuple(r.tags)))
        if not cid:
            self._h.restore_ratchet_anchor(prev[0], prev[1])
        return cid

    def _exec_triggered(self, a: em.ArmedEntrySignal, bar: Bar) -> bool:
        c, h, l_px = float(bar.close.as_double()), float(bar.high.as_double()), float(bar.low.as_double())
        if a.trigger_policy == TriggerPolicy.HYBRID_15M_1M_BREAKOUT:
            return (c >= a.breakout_level or h > a.breakout_level) if a.order_side == OrderSide.BUY else (c <= a.breakout_level or l_px < a.breakout_level)
        if a.trigger_policy == TriggerPolicy.INTRADAY_AVWAP_PULLBACK:
            av = self._fw.current_intraday_avwap()
            return av > 0.0 and ((l_px <= av <= c) if a.order_side == OrderSide.BUY else (h >= av >= c))
        return False

    def _exec_ready(self, inst: InstrumentId) -> bool:
        return (not self._h.is_warmup_or_halted_or_frozen(inst)) and (not self.has_inflight_or_open_entry(inst)) and (self._h.open_position_signed_qty(inst) == Decimal(0))

    def _fire_exec_bar(self, a: em.ArmedEntrySignal, bar: Bar, p: EntryPolicyConfig) -> None:
        c = float(bar.close.as_double())
        s_atr = self._fw.resolve_daily_atr_14()
        dist = float(self._h.stop_ratchet_config().atr_stop_multiplier) * s_atr
        spx = em.format_entry_stop_price(c - dist if a.order_side == OrderSide.BUY else c + dist)
        pk = float(bar.high.as_double()) if a.order_side == OrderSide.BUY else float(bar.low.as_double())
        prev = self._h.ratchet_anchor_for_entry(spx, pk)
        e_atr = s_atr if (p.use_limit_orders or self._fw.has_explicit_plan_atr()) else 0.0
        if not self.submit_plan_gated_entry(em.PlanGatedEntryRequest(order_side=a.order_side, reference_price=c, atr=e_atr, limit_price=c, stop_loss_price=spx, tags=a.tags)):
            self._h.restore_ratchet_anchor(prev[0], prev[1])

    def evaluate_execution_bar(self, bar: Bar) -> None:
        """Evaluate execution bar against armed triggers and fire entry."""
        if (a := self._armed) is None:
            return
        p = self._h.entry_policy()
        if not self._exec_ready(p.instrument_id) or self.is_entry_past_valid_until(_ts_ns(bar)):
            self._armed = None
            return
        if self._exec_triggered(a, bar):
            self._armed = None
            self._fire_exec_bar(a, bar, p)

    def _eff_atr(self, req_atr: float, p: EntryPolicyConfig) -> float:
        if self._fw.has_explicit_plan_atr():
            return self._fw.resolve_daily_atr_14()
        if req_atr > 0.0:
            return req_atr
        return self._fw.resolve_daily_atr_14() if p.use_limit_orders else 0.0

    def _derive_stop(self, r: em.PlanGatedEntryRequest, atr: float, inst: InstrumentId, sc: StopRatchetConfig) -> float | None:
        if (spx := _pos(r.stop_loss_price)) is not None:
            return spx
        env = sc.plan_risk_envelope
        if sc.stop_policy != _REQ or env is None or env.initial_stop_price <= Decimal(0):
            return None
        dist = atr * float(sc.atr_stop_multiplier) if atr > 0.0 else None
        return _pos(self._h.resolve_protective_stop_price(r.reference_price, r.order_side, dist, inst))

    def _resolve_atr_stop(self, r: em.PlanGatedEntryRequest, inst: InstrumentId) -> tuple[float, float | None, Decimal]:
        p, sc = self._h.entry_policy(), self._h.stop_ratchet_config()
        atr = self._eff_atr(float(r.atr), p)
        spx = self._derive_stop(r, atr, inst, sc)
        raw_q = Decimal(str(r.quantity)) if r.quantity is not None else p.trade_qty
        creq = replace(r, atr=atr, quantity=raw_q, instrument_id=inst, stop_loss_price=spx)
        cs, cq = em.clamp_entry_stop_and_qty(creq, raw_q, sc.plan_risk_envelope, sc.atr_stop_multiplier)
        if cs is not None and spx is not None and cs != spx:
            self._h.tighten_ratchet_stop_if_active(cs, PlanSide.LONG if r.order_side == OrderSide.BUY else PlanSide.SHORT)
        return atr, cs, cq

    def _add_opt_params(self, d: dict[str, str], atr: float, spx: float | None, inst: InstrumentId) -> None:
        sc = self._h.stop_ratchet_config()
        ts = max(self._fw.last_exec_bar_ts_ns, self._fw.last_bar_ts_ns) or self._h.current_clock_ns()
        if atr > 0.0:
            d["daily_atr_14"], d["atr"] = f"{atr:.6f}", f"{atr:.6f}"
        if ts > 0:
            d["signal_ts_ns"] = str(ts)
        if ts > _EPOCH_NS:
            d["evaluation_ts"] = datetime.fromtimestamp(ts / _NS_SEC, tz=UTC).isoformat()
        if spx is not None:
            d["stop_loss_price"] = f"{spx:.6f}"
        gp, gi = self._gov.lookup_plan_ids(_sym(inst))
        if iid := (gi or sc.plan_item_id):
            d["item_id"] = str(iid)
        if pid := (gp or sc.plan_id):
            d["plan_id"] = str(pid)

    def _exec_params(self, r: em.PlanGatedEntryRequest, lpx_str: str, atr: float, spx: float | None) -> dict[str, str]:
        p, sc = self._h.entry_policy(), self._h.stop_ratchet_config()
        inst = r.instrument_id or p.instrument_id
        env, es = sc.plan_risk_envelope, p.execution_spec
        col = env.collar if (env is not None and env.collar is not None) else default_limit_collar_for_archetype(p.archetype_id)
        d: dict[str, str] = {
            "intent": "ENTRY", "reference_price": f"{r.reference_price:.6f}", "worst_limit_price": lpx_str,
            "limit_collar_pct": str(col.limit_collar_pct), "limit_collar_atr": str(col.limit_collar_atr),
            "exec_algorithm": es.exec_algorithm.value, "trigger_policy": es.trigger_policy.value, "archetype_id": p.archetype_id.value,
            "horizon_secs": str(float(es.twap_horizon_secs)),
            "interval_secs": str(float(es.twap_interval_secs)),
        }
        d.update(self._exec_param_overrides.get("*", {}))
        d.update(self._exec_param_overrides.get(str(inst), {}))
        self._add_opt_params(d, atr, spx, inst)
        return d

    def _sync_active(self, spec: em.LimitEntryBuildSpec, cid: str, out: em.EntrySubmitOutcome, tq: Decimal, init_pos: Decimal) -> None:
        lot_id = self._lot_id_by_cid.get(cid)
        if lot_id is None and self._protection_wiring is not None:
            lot_id = self._protection_wiring.resolve_lot_fn(spec.instrument_id, cid)
        eff_ts = self._now_ns(int(out.fill_ts_ns or 0))
        rec = build_tracked_entry_record(spec, cid, out, (self._h.post_warmup_bar_seq(), tq, init_pos, lot_id, eff_ts))
        self._fsm.register_active(rec)
        if rec.filled_qty > Decimal(0):
            self.evaluate_entry_protection_now(eff_ts)

    def _finalize(self, spec: em.LimitEntryBuildSpec, out: em.EntrySubmitOutcome, tq: Decimal, init_pos: Decimal) -> str:
        cid = out.client_order_id or ""
        if out.status is em.EntrySubmissionStatus.REJECTED_OR_FAILED or not cid:
            if cid:
                self._h.clear_pending_entry_stop(cid)
            self._fsm.clear_instrument(spec.instrument_id, self._protection_wiring)
            return ""
        if spec.stop_loss_price is not None and spec.stop_loss_price > 0.0:
            self._h.register_pending_entry_stop(cid, PendingEntryStopSpec(instrument_id=spec.instrument_id, entry_side=spec.order_side, target_qty_dec=tq, stop_loss_price=spec.stop_loss_price, parent_entry_cid=cid, initial_pos_qty_dec=init_pos))
        self._sync_active(spec, cid, out, tq, init_pos)
        return cid

    def _sanitize(self, r: em.PlanGatedEntryRequest, inst: InstrumentId) -> em.PlanGatedEntryRequest | None:
        if (ref := _pos(r.reference_price)) is None:
            return None
        try:
            af = float(r.atr)
        except (TypeError, ValueError):
            return None
        return replace(r, reference_price=ref, atr=(af if math.isfinite(af) and af >= 0.0 else 0.0), limit_price=_pos(r.limit_price), instrument_id=inst, stop_loss_price=_pos(r.stop_loss_price), tags=tuple(r.tags))

    def _build_spec(self, cr: em.PlanGatedEntryRequest, atr: float, spx: float | None, q_dec: Decimal) -> em.LimitEntryBuildSpec | None:
        p, sc = self._h.entry_policy(), self._h.stop_ratchet_config()
        inst = cr.instrument_id or p.instrument_id
        ctx = em.EntryCollarContext(policy=p, stop_cfg=sc, tick_size=self._h.resolve_tick_size(inst), eff_atr=atr)
        if (lim := em.resolve_collared_entry_limit_price(cr.order_side, cr.reference_price, cr.limit_price, ctx)) <= 0.0:
            return None
        qo, lo = self._h.format_quantity(q_dec, inst), self._h.format_price(lim, inst)
        tq = Decimal(str(qo.as_decimal())) if hasattr(qo, "as_decimal") else q_dec
        lpx = float(lo.as_double()) if hasattr(lo, "as_double") else lim
        stop_px = spx if sc.stop_policy == _REQ else None
        return em.LimitEntryBuildSpec(instrument_id=inst, order_side=cr.order_side, quantity=tq, limit_price=lpx, tags=cr.tags, exec_algorithm_id=_algo_id(p), exec_algorithm_params=self._exec_params(cr, str(lo), atr, spx), stop_loss_price=stop_px)

    def build_limit_entry_spec(self, request: em.PlanGatedEntryRequest) -> em.LimitEntryBuildSpec | None:
        """Sanitize, clamp, and build collared `LimitEntryBuildSpec`."""
        inst = request.instrument_id or self._h.entry_policy().instrument_id
        if (cr := self._sanitize(request, inst)) is None:
            return None
        atr, spx, q_dec = self._resolve_atr_stop(cr, inst)
        if self._h.stop_ratchet_config().stop_policy == _REQ and (spx is None or spx <= 0.0):
            log.error("Refusing unprotected entry for %s: stop=%r", inst, spx)
            return None
        return self._build_spec(cr, atr, spx, q_dec)

    def _is_fence_epoch_valid(self) -> bool:
        wiring = self._protection_wiring
        if wiring is None or wiring.lease_guard is None or wiring.pinned_fence_epoch is None:
            return True
        try:
            wiring.lease_guard.assert_fence_epoch_current(wiring.pinned_fence_epoch)
            return True
        except Exception as exc:
            log.critical("EntryDispatcher blocked by BROKER_FENCE_EPOCH advance: %s", exc)
            return False

    def _blocked(self, inst: InstrumentId) -> bool:
        if not self._is_fence_epoch_valid():
            return True
        if self._mode_decision is not None and not permits(self._mode_decision, _sym(inst), OrderClass.NEW_ENTRY):
            return True
        return self._h.is_warmup_or_halted_or_frozen(inst) or self.is_entry_past_valid_until() or self._h.is_same_bar_stop_exit_blocked(self._fw.last_bar_ts_ns)

    def submit_plan_gated_entry(self, request: em.PlanGatedEntryRequest) -> str:
        """Sanitize, delay or risk-clamp entry request and submit collared limit order."""
        p = self._h.entry_policy()
        inst = request.instrument_id or p.instrument_id
        if (cr := self._sanitize(request, inst)) is None or self._blocked(inst):
            return ""
        if p.execution_delay_bars > 0 and not self._flushing:
            due = self._h.post_warmup_bar_seq() + p.execution_delay_bars
            self._queue.append(em.DelayedOrderItem(due_bar_seq=due, kind=em.DelayedOrderKind.ENTRY, entry_req=cr))
            return f"DELAYED-ENTRY-{due}"
        if (spec := self.build_limit_entry_spec(cr)) is None:
            return ""
        init_pos = abs(self._h.open_position_signed_qty(spec.instrument_id))
        return self._finalize(spec, self._h.submit_limit_entry(spec), spec.quantity, init_pos)

    def _fb_ref(self, r: em.PlanGatedEntryRequest) -> float | None:
        if (ref := _pos(r.reference_price)) is not None:
            return ref
        if self._fw.closes:
            return _pos(self._fw.closes[-1])
        env = self._h.stop_ratchet_config().plan_risk_envelope
        if env is None:
            return None
        if (er := _pos(getattr(env, "reference_price", None))) is not None:
            return er
        return _pos(env.target_notional_usd / env.target_qty) if (env.target_qty > Decimal(0) and env.target_notional_usd > Decimal(0)) else None

    def _env_stop_px(self, sc: StopRatchetConfig) -> float:
        if (cpx := _pos(self._h.confirmed_stop_price())) is not None:
            return cpx
        env = sc.plan_risk_envelope
        return float(env.initial_stop_price) if (env is not None and env.initial_stop_price > Decimal(0)) else 0.0

    def _fb_atr(self, r: em.PlanGatedEntryRequest, ref: float, p: EntryPolicyConfig, sc: StopRatchetConfig) -> float | None:
        if r.atr > 0.0:
            return _pos(r.atr)
        if p.use_limit_orders or self._fw.has_explicit_plan_atr():
            if (res := _pos(self._fw.resolve_daily_atr_14())) is not None:
                return res
        es, mult = self._env_stop_px(sc), float(sc.atr_stop_multiplier)
        return _pos(abs(ref - es) / mult) if (es > 0.0 and not math.isclose(ref, es, rel_tol=1e-9, abs_tol=1e-12) and mult > 0.0) else None

    def submit_entry(self, request: em.PlanGatedEntryRequest) -> str:
        """Resolve fallback ref/ATR/stop and submit entry."""
        p, sc = self._h.entry_policy(), self._h.stop_ratchet_config()
        inst = request.instrument_id or p.instrument_id
        if self._h.is_warmup_or_halted_or_frozen(inst) or (ref := self._fb_ref(request)) is None:
            return ""
        if (atr := self._fb_atr(request, ref, p, sc)) is None:
            return ""
        spx = _pos(request.stop_loss_price) or self._resolve_entry_stop(request.order_side, ref, atr, inst)
        fwd = replace(request, reference_price=ref, atr=atr, limit_price=_pos(request.limit_price), instrument_id=inst, stop_loss_price=spx, tags=tuple(request.tags))
        return self.submit_plan_gated_entry(fwd)

    def _resolve_entry_stop(self, side: OrderSide, ref: float, atr: float, inst: InstrumentId) -> float | None:
        sc = self._h.stop_ratchet_config()
        env, conf = sc.plan_risk_envelope, self._h.confirmed_stop_price()
        if conf is not None and _dir_stop(float(conf), ref, side):
            spx: float | None = float(conf)
        elif env is not None and _dir_stop(float(env.initial_stop_price), ref, side):
            spx = float(env.initial_stop_price)
        else:
            spx = _pos(self._h.resolve_protective_stop_price(ref, side, float(sc.atr_stop_multiplier) * atr, inst))
        if spx is not None and env is not None:
            return em.clamp_entry_stop_and_qty(em.PlanGatedEntryRequest(order_side=side, reference_price=ref, atr=atr, stop_loss_price=spx), Decimal(0), env, sc.atr_stop_multiplier)[0]
        return spx

    def enqueue_delayed_exit(self, exit_req: SafeExitInitiationRequest) -> str:
        """Queue exit request after configured delay bars."""
        due = self._h.post_warmup_bar_seq() + self._h.entry_policy().execution_delay_bars
        self._queue.append(em.DelayedOrderItem(due_bar_seq=due, kind=em.DelayedOrderKind.EXIT, exit_req=exit_req))
        return f"DELAYED-EXIT-{due}"

    def _run_delayed(self, it: em.DelayedOrderItem, px: float, ts: int) -> None:
        if it.kind is em.DelayedOrderKind.ENTRY and it.entry_req is not None:
            if not self.is_entry_past_valid_until(ts):
                self.submit_plan_gated_entry(reanchor_delayed_entry(it.entry_req, px))
        elif it.kind is em.DelayedOrderKind.EXIT and it.exit_req is not None:
            self._h.forward_delayed_exit(it.exit_req, px if px > 0.0 else it.exit_req.reference_price)

    def flush_delayed_orders(self, current_bar: Bar) -> None:
        """Release queued entries/exits with `due_bar_seq <= post_warmup_bar_seq()`."""
        if not self._queue:
            return
        cur = self._h.post_warmup_bar_seq()
        due = [it for it in self._queue if it.due_bar_seq <= cur]
        if not due:
            return
        self._queue = [it for it in self._queue if it.due_bar_seq > cur]
        px, ts, prev = float(current_bar.close.as_double()), _ts_ns(current_bar), self._flushing
        self._flushing = True
        try:
            for it in due:
                self._run_delayed(it, px, ts)
        finally:
            self._flushing = prev

    def expire_stale_entries(self, now_ts_ns: int | None = None) -> None:
        """Prune completed zero-fill entries and cancel open entries past `valid_until`."""
        if not self._active:
            return
        vu = _vu_ns(self._h.stop_ratchet_config().plan_risk_envelope)
        now = int(now_ts_ns) if (now_ts_ns is not None and int(now_ts_ns) > 0) else max(self._fw.last_exec_bar_ts_ns, self._fw.last_bar_ts_ns, self._h.current_clock_ns())
        wiring = self._effective_wiring()
        for k in list(self._active.keys()):
            self._fsm.prune_entry(self._h, k, now, vu, wiring)

    def cancel_open_entries(self, instrument_id: InstrumentId) -> None:
        """Clear armed/delayed entries and cancel open venue entries without dropping partial fills."""
        self._armed = None
        self._queue = [it for it in self._queue if it.kind is not em.DelayedOrderKind.ENTRY]
        self._fsm.request_cancel(self._h, instrument_id, self._now_ns(), self._effective_wiring())

    def has_inflight_or_open_entry(self, instrument_id: InstrumentId) -> bool:
        """Pure read-only check for delayed, tracked, open, or unarmed partially filled entries."""
        k = str(instrument_id)
        for it in self._queue:
            if it.kind is em.DelayedOrderKind.ENTRY and it.entry_req is not None and str(it.entry_req.instrument_id or self._h.entry_policy().instrument_id) == k:
                return True
        return self._fsm.has_active_or_unprotected(self._h, instrument_id)

    def has_pending_delayed_exit(self, instrument_id: InstrumentId) -> bool:
        """Return True when a delayed exit is queued for `instrument_id`."""
        k = str(instrument_id)
        return any(it.kind is em.DelayedOrderKind.EXIT and it.exit_req is not None and str(it.exit_req.instrument_id) == k for it in self._queue)

    def has_tracked_entry(self, instrument_id: InstrumentId) -> bool:
        """Return True if `instrument_id` has a tracked active entry."""
        return str(instrument_id) in self._active

    def is_tracking_cid(self, cid: str) -> bool:
        """Return True if `cid` (or parent root) is currently tracked by the entry FSM."""
        return self._fsm.is_tracking_cid(cid)

    def last_fill_context(self, cid: str) -> tuple[float | None, int]:
        """Return `(last_fill_price, last_fill_ts_ns)` for tracked entry `cid`."""
        return self._fsm.last_fill_context(cid)

    def initial_pos_qty_for(self, cid: str) -> Decimal:
        """Return pre-entry open position quantity recorded when `cid` was submitted."""
        return self._fsm.initial_pos_qty_for(cid)

    def resolve_latest_market_price(self, instrument_id: InstrumentId) -> float:
        """Resolve freshest market price via `BarFeatureWindow` and cache snapshot."""
        p = self._h.entry_policy()
        sc = em.InstrumentScope.PRIMARY if str(instrument_id) == str(p.instrument_id) else em.InstrumentScope.AUXILIARY
        return em.resolve_latest_market_price(self._fw.latest_price_snapshot(), self._h.snapshot_cache_prices(instrument_id), p.plan_side, scope=sc)

    def record_entry_fill_update(self, update: EntryFillUpdate) -> bool:
        """Advance filled quantity (or resurrect tombstone) without dropping unarmed records."""
        return self._fsm.on_fill(update, self._now_ns()) is not None

    def on_entry_fill_progress(self, cid: str, fill_qty: Decimal, completeness: FillCompleteness, event_ts_ns: int = 0) -> None:
        """Advance filled quantity and terminal flags via unified entry protection FSM."""
        self.record_entry_fill_update(
            EntryFillUpdate(cid=cid, fill_qty=fill_qty, is_full=(completeness is FillCompleteness.FULL), event_ts_ns=event_ts_ns)
        )

    @property
    def wash_trade_policy(self) -> object:
        """Return active `WashTradePolicy` enforced by `EntryProtectionProtocol`."""
        return self._protection._wash_trade_policy

    def has_partial_fill_for_cid(self, cid: str) -> bool:
        """Return True if tracked entry `cid` has positive filled quantity awaiting stop arming."""
        return self._fsm.has_partial_fill_for_cid(cid)

    def record_stop_price_hint(self, cid: str, stop_price: Decimal) -> None:
        """Record authoritative plan stop price onto tracked entry record for protection ticks."""
        if stop_price > Decimal(0) and (found := self._fsm.find_by_cid(cid)) is not None:
            found[1].stop_price_hint = stop_price

    def evaluate_entry_protection_now(self, now_ns: int = 0, environment: Environment | None = None) -> tuple[ProtectionAction, ...]:
        """Evaluate entry protection immediately using `now_ns` (or host clock) and active env."""
        eff_ns = self._now_ns(now_ns)
        if eff_ns <= 0 or not self._active:
            return ()
        session_date = datetime.fromtimestamp(eff_ns / _NS_SEC, tz=_ET_ZONE).date()
        return self.evaluate_entry_protection(eff_ns, session_date, environment=environment or self._protection_env)

    def evaluate_entry_protection(
        self,
        now_ns: int,
        issued_session: date,
        environment: Environment = Environment.PAPER,
    ) -> tuple[ProtectionAction, ...]:
        """Enforce `T_naked <= 60s` remainder cancel + protective stop arming for active entries."""
        self._protection_env = environment
        actions: list[ProtectionAction] = []
        wiring = self._effective_wiring()
        for k, rec in list(self._active.items()):
            if rec.filled_qty <= Decimal(0):
                continue
            inp = EntryProtectionEvalInput(rec=rec, first_fill_ns=rec.first_fill_ns or now_ns, now_ns=now_ns, issued_session=issued_session, environment=environment)
            actions.extend(evaluate_record_protection(self._h, self._protection, inp, wiring))
            if rec.flat_closed:
                self._fsm.retire_record(k, wiring)
            elif self._fsm.should_retire_armed(self._h, rec, wiring):
                self._fsm.retire_record(k, wiring, EntryRetireOptions(save_tombstone=True))
        return tuple(actions)

    def on_entry_terminal(self, cid: str, *, preserve_partial_fill: bool = False, cached_filled_qty: Decimal = Decimal(0)) -> tuple[str, ...]:
        """Mark terminal remainder or retire confirmed zero-fill entry (NEVER drops partial fills)."""
        _ = preserve_partial_fill
        return self._fsm.on_entry_terminal(self._h, cid, cached_filled_qty, self._effective_wiring())

    def on_entry_cancel_rejected(self, event: EntryCancelRejectEvent) -> None:
        """Reset cancel-pending deadlock on transient reject or finalize already-gone order."""
        if self._fsm.on_entry_cancel_rejected(event):
            self.evaluate_entry_protection_now(event.event_ts_ns)

    def on_stop_accepted(self, cid: str, event_ts_ns: int = 0) -> None:
        """Retire `ARMING_PENDING_ACK` entry once broker acknowledges protective stop."""
        if self._fsm.on_stop_accepted(cid):
            self.evaluate_entry_protection_now(event_ts_ns)

    def rebind_armed_stop_cid(self, old_cid: str, new_cid: str, event_ts_ns: int = 0, inst_key: str = "") -> None:
        """Rebind tracked `ARMING_PENDING_ACK` stop cid after legitimate deferred stop replacement."""
        if self._fsm.rebind_armed_stop_cid(old_cid, new_cid, inst_key):
            self.evaluate_entry_protection_now(event_ts_ns)

    def on_stop_rejected(self, cid: str, event_ts_ns: int = 0) -> None:
        """Transition rejected protective stop into `StopCoverageState.REJECTED` and escalate."""
        if self._fsm.on_stop_rejected(cid, self._effective_wiring()):
            self.evaluate_entry_protection_now(event_ts_ns)

    def on_position_closed(self, instrument_id: InstrumentId) -> None:
        """Clear tracked entry and primary armed signal on flat close."""
        self._fsm.clear_instrument(instrument_id, self._protection_wiring)
        self._exec_param_overrides.pop(str(instrument_id), None)
        if str(instrument_id) == str(self._h.entry_policy().instrument_id):
            self._armed = None

    def reset_all(self) -> None:
        """Clear armed entry state, active entries, and delay queue."""
        self._armed, self._flushing = None, False
        self._fsm.clear_all()
        self._queue.clear()
        self._exec_param_overrides.clear()
        self._lot_id_by_cid.clear()


__all__ = [
    "EntryHostPort",
    "PlanGatedEntryDispatcher",
]
