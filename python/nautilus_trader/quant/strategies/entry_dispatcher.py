"""Plan-gated entry signal arming, delayed execution queue, order risk gating, and dispatch."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from nautilus_trader.model import ExecAlgorithmId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.execution_seams import StrategyGovernancePort
from nautilus_trader.quant.contracts.models import ExecAlgorithm
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import TriggerPolicy
from nautilus_trader.quant.contracts.models import default_limit_collar_for_archetype
from nautilus_trader.quant.execution_algorithms.collared_twap import COLLARED_TWAP_EXEC_ALGORITHM_ID
from nautilus_trader.quant.strategies import entry_models as em
from nautilus_trader.quant.strategies.bar_feature_window import BarFeatureWindow
from nautilus_trader.quant.strategies.entry_models import EntryHostPort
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
_MIN_DELAY_STOP = 0.01
_TERM = frozenset({"DENIED", "REJECTED", "CANCELED", "EXPIRED", "FILLED"})
_REQ = "REQUIRED"


@dataclass
class _EntryRec:
    cid: str
    inst: InstrumentId
    bar_seq: int
    target_qty: Decimal
    filled_qty: Decimal = Decimal(0)
    canceling: bool = False


def _dir_stop(s: float, ref: float, side: OrderSide) -> bool:
    return s > 0.0 and ((s < ref) if side == OrderSide.BUY else (s > ref))


def _ts_ns(bar: object) -> int:
    ev = int(getattr(bar, "ts_event", 0) or 0)
    return ev if ev > 0 else int(getattr(bar, "ts_init", 0) or 0)


def _sym(inst: InstrumentId) -> str:
    return str(inst).strip().upper().split(".", 1)[0]


def _pos(raw: object) -> float | None:
    if raw is None:
        return None
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    return v if (math.isfinite(v) and v > 0.0) else None


def _vu_ns(env: PlanRiskEnvelope | None) -> int:
    vu = getattr(env, "valid_until", None) if env is not None else None
    if isinstance(vu, datetime):
        return int((vu if vu.tzinfo is not None else vu.replace(tzinfo=UTC)).timestamp() * _NS_SEC)
    return int(vu) if isinstance(vu, (int, float)) else 0


def _leaves_qty(obj: object) -> tuple[bool, Decimal]:
    raw_l = getattr(obj, "leaves_qty", None)
    tot = Decimal(str(getattr(obj, "quantity", 0) or 0))
    fld = Decimal(str(getattr(obj, "filled_qty", 0) or 0))
    if raw_l is not None:
        v = raw_l.as_decimal() if hasattr(raw_l, "as_decimal") else raw_l
        return True, Decimal(str(v or 0))
    if tot > Decimal(0):
        return True, max(Decimal(0), tot - fld)
    return (fld > Decimal(0)), Decimal(0)


def _status(obj: object) -> str:
    st = getattr(obj, "status", "")
    return (st.name if hasattr(st, "name") else str(st or "")).strip().upper().split(".")[-1]


def _algo_id(p: EntryPolicyConfig) -> ExecAlgorithmId | None:
    a = p.execution_spec.exec_algorithm
    if a == ExecAlgorithm.COLLARED_TWAP and p.exec_algorithm_id is not None:
        return COLLARED_TWAP_EXEC_ALGORITHM_ID
    return None if a == ExecAlgorithm.DIRECT_COLLARED_LIMIT else p.exec_algorithm_id


def _root_cid(cid: str) -> str:
    return cid.rsplit("-E", 1)[0] if "-E" in cid else cid


class PlanGatedEntryDispatcher:
    """Signal arming, delayed execution queue, risk clamping, and limit entry dispatcher."""

    def __init__(self, host: EntryHostPort, governance: StrategyGovernancePort, feature_window: BarFeatureWindow) -> None:
        self._h = host
        self._gov = governance
        self._fw = feature_window
        self._armed: em.ArmedEntrySignal | None = None
        self._active: dict[str, _EntryRec] = {}
        self._queue: list[em.DelayedOrderItem] = []
        self._flushing: bool = False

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
            "horizon_secs": str(float(getattr(es, "twap_horizon_secs", 900) or 900.0)),
            "interval_secs": str(float(getattr(es, "twap_interval_secs", 60) or 60.0)),
        }
        self._add_opt_params(d, atr, spx, inst)
        return d

    def _sync_active(self, spec: em.LimitEntryBuildSpec, cid: str, out: em.EntrySubmitOutcome, tq: Decimal) -> None:
        if out.status is em.EntrySubmissionStatus.IMMEDIATE_PARTIAL_OR_FULL:
            self._h.sync_stop_on_immediate_fill(cid, out.filled_qty, out.avg_fill_px, out.fill_ts_ns)
            if out.filled_qty >= tq:
                self._active.pop(str(spec.instrument_id), None)
                return
        self._active[str(spec.instrument_id)] = _EntryRec(cid=cid, inst=spec.instrument_id, bar_seq=self._h.post_warmup_bar_seq(), target_qty=tq, filled_qty=out.filled_qty)

    def _finalize(self, spec: em.LimitEntryBuildSpec, out: em.EntrySubmitOutcome, tq: Decimal, init_pos: Decimal) -> str:
        cid = out.client_order_id or ""
        if out.status is em.EntrySubmissionStatus.REJECTED_OR_FAILED or not cid:
            if cid:
                self._h.clear_pending_entry_stop(cid)
            self._active.pop(str(spec.instrument_id), None)
            return ""
        if spec.stop_loss_price is not None and spec.stop_loss_price > 0.0:
            self._h.register_pending_entry_stop(cid, PendingEntryStopSpec(instrument_id=spec.instrument_id, entry_side=spec.order_side, target_qty_dec=tq, stop_loss_price=spec.stop_loss_price, parent_entry_cid=cid, initial_pos_qty_dec=init_pos))
        self._sync_active(spec, cid, out, tq)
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

    def _blocked(self, inst: InstrumentId) -> bool:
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
        return _pos(abs(ref - es) / mult) if (es > 0.0 and ref != es and mult > 0.0) else None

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

    def _reanchor(self, req: em.PlanGatedEntryRequest, px: float) -> em.PlanGatedEntryRequest:
        if px <= 0.0:
            return req
        spx = req.stop_loss_price
        if spx is not None and spx > 0.0:
            d = abs(float(req.reference_price) - float(spx))
            spx = em.format_entry_stop_price(max(_MIN_DELAY_STOP, px - d) if req.order_side == OrderSide.BUY else (px + d))
        return replace(req, reference_price=px, limit_price=px, stop_loss_price=spx)

    def _run_delayed(self, it: em.DelayedOrderItem, px: float, ts: int) -> None:
        if it.kind is em.DelayedOrderKind.ENTRY and it.entry_req is not None:
            if not self.is_entry_past_valid_until(ts):
                self.submit_plan_gated_entry(self._reanchor(it.entry_req, px))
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

    def _prune_entry(self, k: str, rec: _EntryRec, now: int, vu: int) -> None:
        if rec.canceling:
            return
        if (obj := self._h.lookup_order(rec.cid)) is None:
            self._active.pop(k, None)
            return
        has_l, l_dec = _leaves_qty(obj)
        if _status(obj) in _TERM or (has_l and l_dec <= Decimal(0)):
            self._active.pop(k, None)
        elif vu > 0 and now > vu:
            self.cancel_open_entries(rec.inst)

    def expire_stale_entries(self, now_ts_ns: int | None = None) -> None:
        """Prune completed entries and cancel open entry orders past `valid_until`."""
        if not self._active:
            return
        vu = _vu_ns(self._h.stop_ratchet_config().plan_risk_envelope)
        now = int(now_ts_ns) if (now_ts_ns is not None and int(now_ts_ns) > 0) else max(self._fw.last_exec_bar_ts_ns, self._fw.last_bar_ts_ns)
        for k, rec in list(self._active.items()):
            self._prune_entry(k, rec, now, vu)

    def cancel_open_entries(self, instrument_id: InstrumentId) -> None:
        """Clear armed/delayed/open venue entries and notify governance."""
        self._armed = None
        self._queue = [it for it in self._queue if it.kind is not em.DelayedOrderKind.ENTRY]
        if (rec := self._active.pop(str(instrument_id), None)) is not None:
            self._h.dispatch_cancel_order(rec.cid)
        for o in self._h.list_open_entry_orders(instrument_id):
            self._h.dispatch_cancel_order(o)
        if sym := _sym(instrument_id):
            self._gov.cancel_symbol_entries(sym)

    def has_inflight_or_open_entry(self, instrument_id: InstrumentId) -> bool:
        """Return True if any delayed, tracked, open, or inflight entry exists."""
        k = str(instrument_id)
        for it in self._queue:
            if it.kind is em.DelayedOrderKind.ENTRY and it.entry_req is not None and str(it.entry_req.instrument_id or self._h.entry_policy().instrument_id) == k:
                return True
        if (rec := self._active.get(k)) is not None:
            if (obj := self._h.lookup_order(rec.cid)) is not None and _status(obj) not in _TERM:
                return True
            self._active.pop(k, None)
        return bool(self._h.list_open_entry_orders(instrument_id))

    def has_pending_delayed_exit(self, instrument_id: InstrumentId) -> bool:
        """Return True when a delayed exit is queued for `instrument_id`."""
        k = str(instrument_id)
        return any(it.kind is em.DelayedOrderKind.EXIT and it.exit_req is not None and str(it.exit_req.instrument_id) == k for it in self._queue)

    def has_tracked_entry(self, instrument_id: InstrumentId) -> bool:
        """Return True if `instrument_id` has a tracked active entry."""
        return str(instrument_id) in self._active

    def resolve_latest_market_price(self, instrument_id: InstrumentId) -> float:
        """Resolve freshest market price via `BarFeatureWindow` and cache snapshot."""
        p = self._h.entry_policy()
        sc = em.InstrumentScope.PRIMARY if str(instrument_id) == str(p.instrument_id) else em.InstrumentScope.AUXILIARY
        return em.resolve_latest_market_price(self._fw.latest_price_snapshot(), self._h.snapshot_cache_prices(instrument_id), p.plan_side, scope=sc)

    def on_entry_fill_progress(self, cid: str, fill_qty: Decimal, completeness: FillCompleteness) -> None:
        """Advance filled quantity or retire record when parent entry completes."""
        rcid = _root_cid(cid)
        for k, rec in list(self._active.items()):
            if rec.cid in (cid, rcid):
                rec.filled_qty += max(Decimal(0), fill_qty)
                if (cid == rec.cid and completeness is FillCompleteness.FULL) or (
                    rec.target_qty > Decimal(0) and rec.filled_qty >= rec.target_qty
                ):
                    self._active.pop(k, None)

    def on_entry_terminal(self, cid: str) -> tuple[str, ...]:
        """Remove `cid` or parent from tracked entries and return keys."""
        rcid, retired = _root_cid(cid), []
        for k, rec in list(self._active.items()):
            if rec.cid in (cid, rcid):
                self._active.pop(k, None)
                retired.append(k)
        return tuple(retired)

    def on_position_closed(self, instrument_id: InstrumentId) -> None:
        """Clear tracked entry and primary armed signal on flat close."""
        self._active.pop(str(instrument_id), None)
        if str(instrument_id) == str(self._h.entry_policy().instrument_id):
            self._armed = None

    def reset_all(self) -> None:
        """Clear armed entry state, active entries, and delay queue."""
        self._armed = None
        self._active.clear()
        self._queue.clear()
        self._flushing = False


__all__ = [
    "EntryHostPort",
    "PlanGatedEntryDispatcher",
]
