"""Monotone daily-ATR chandelier stop ratchet and dual-track intra-bar protection check."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING
from typing import Protocol
from typing import runtime_checkable

from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.contracts.models import default_limit_collar_for_archetype
from nautilus_trader.quant.contracts.models import quantize_price_rule_612
from nautilus_trader.quant.strategies.bar_feature_window import BarStreamKind
from nautilus_trader.quant.strategies.safe_exit_machine import SafeExitInitiationRequest


if TYPE_CHECKING:
    from nautilus_trader.model import Bar
    from nautilus_trader.quant.strategies.base import EntryPolicyConfig
    from nautilus_trader.quant.strategies.base import StopRatchetConfig

_MINUTE_NS = 60_000_000_000
_HOUR_NS = 3_600_000_000_000
_DAY_NS = 86_400_000_000_000
_HALF_TICK = 0.5
_TF_STEP_NS_MAP: dict[str, int] = {
    "1m": _MINUTE_NS,
    "5m": 5 * _MINUTE_NS,
    "15m": 15 * _MINUTE_NS,
    "30m": 30 * _MINUTE_NS,
    "1h": _HOUR_NS,
    "4h": 4 * _HOUR_NS,
    "1d": _DAY_NS,
}
_ARCHETYPE_STOP_TAGS: dict[StrategyArchetypeId, str] = {
    StrategyArchetypeId.VOLATILITY_BREAKOUT: "VOL_ADAPTIVE_STOP",
    StrategyArchetypeId.MEAN_REVERSION: "MEAN_REV_DISASTER_STOP",
    StrategyArchetypeId.ALPHA_SWING_EXECUTION: "ALPHA_SWING_CHANDELIER_STOP",
}


class BarProtectionAction(str, Enum):
    """Outcome of same-bar stop/take-profit protection evaluation."""

    NONE = "NONE"
    EXIT_STOP_HIT = "EXIT_STOP_HIT"
    EXIT_TAKE_PROFIT_HIT = "EXIT_TAKE_PROFIT_HIT"


class StopProtectionScope(str, Enum):
    """Scope selector for intra-bar protection evaluation (replaces boolean flags)."""

    STOP_AND_TAKE_PROFIT = "STOP_AND_TAKE_PROFIT"
    TAKE_PROFIT_ONLY = "TAKE_PROFIT_ONLY"


class ExposurePresence(str, Enum):
    """Open position presence state used during plan renewal (replaces boolean flags)."""

    OPEN_EXPOSURE = "OPEN_EXPOSURE"
    FLAT = "FLAT"


@dataclass(frozen=True, slots=True)
class BarProtectionCheckInput:
    """Strongly-typed input packet for evaluating stop/take-profit breaches on a bar."""

    instrument_id: InstrumentId
    bar_ts_ns: int
    close_px: float
    raw_high_px: float
    raw_low_px: float
    stop_reason_tag: str | None = None
    protection_scope: StopProtectionScope = StopProtectionScope.STOP_AND_TAKE_PROFIT
    step_ns: int = 0


@runtime_checkable
class ChandelierRatchetHostPort(Protocol):
    """Minimal host seam required by `ChandelierTrailingRatchet` (zero boolean traps)."""

    def entry_policy(self) -> EntryPolicyConfig: ...
    def stop_ratchet_config(self) -> StopRatchetConfig: ...
    def open_position_signed_qty(self, instrument_id: InstrumentId) -> Decimal: ...
    def current_position_qty(self, instrument_id: InstrumentId) -> float: ...
    def is_owner_thread(self) -> bool: ...
    def has_same_or_pre_entry_open_position(self, instrument_id: InstrumentId, bar_ts_ns: int, step_ns: int) -> bool: ...
    def is_safe_exit_active_for(self, instrument_id: InstrumentId) -> bool: ...
    def resolve_daily_atr_14(self) -> float: ...
    def resolve_tick_size(self, instrument_id: InstrumentId) -> Decimal: ...
    def resolve_latest_market_price(self, instrument_id: InstrumentId) -> float: ...
    def open_stop_prices(self, instrument_id: InstrumentId) -> tuple[float, ...]: ...
    def confirmed_stop_price(self) -> float | None: ...
    def replace_protective_stop_price(self, new_stop_px: float, instrument_id: InstrumentId) -> str | None: ...
    def submit_protection_exit(self, request: SafeExitInitiationRequest) -> None: ...


@dataclass(frozen=True, slots=True)
class _RatchetStepContext:
    inst_id: InstrumentId
    is_long: bool
    close_px: float
    high_px: float
    low_px: float
    atr_dist: float
    tick_dec: Decimal
    tick_f: float
    min_step: float
    has_open_stops: bool
    pos_stops: tuple[float, ...]
    conf_px: float | None
    latest_px: float
    plan_stop: float


def _step_ns_from_bar_spec(bar: Bar) -> int:
    bar_bt = getattr(bar, "bar_type", None)
    bar_spec = getattr(bar_bt, "spec", None)
    if bar_spec is None:
        return 0
    try:
        raw_step = int(getattr(bar_spec, "step", 0) or 0)
        agg_str = str(getattr(bar_spec, "aggregation", "") or "").upper()
    except (TypeError, ValueError):
        return 0
    if raw_step <= 0:
        return 0
    if "MINUTE" in agg_str:
        return raw_step * _MINUTE_NS
    if "HOUR" in agg_str:
        return raw_step * _HOUR_NS
    if "DAY" in agg_str:
        return raw_step * _DAY_NS
    return 0


def resolve_bar_protection_step_ns(bar: Bar, policy: EntryPolicyConfig, stream_kind: BarStreamKind) -> int:
    """Return primary bar step in nanoseconds when a separate 1m execution stream exists, else `0`."""
    if stream_kind is not BarStreamKind.PRIMARY or policy.execution_bar_type == policy.bar_type:
        return 0
    step_ns = _step_ns_from_bar_spec(bar)
    if step_ns <= 0:
        step_ns = _TF_STEP_NS_MAP.get(policy.bar_timeframe.strip().lower(), 0)
    return step_ns if step_ns > _MINUTE_NS else 0


def _default_stop_reason_tag(archetype_id: StrategyArchetypeId) -> str:
    return _ARCHETYPE_STOP_TAGS.get(archetype_id, "ATR_TRAILING_STOP")


def _positive_finite_or_none(value: float | None) -> float | None:
    if value is None:
        return None
    val = float(value)
    return val if (math.isfinite(val) and val > 0.0) else None


def _resolve_c_collar_atr(policy: EntryPolicyConfig, stop_cfg: StopRatchetConfig) -> float:
    env = stop_cfg.plan_risk_envelope
    collar = getattr(env, "collar", None) if env is not None else None
    if collar is not None:
        return float(collar.limit_collar_atr)
    return float(default_limit_collar_for_archetype(policy.archetype_id).limit_collar_atr)


def _clamp_long(cand_q: float, ctx: _RatchetStepContext) -> tuple[float, float] | None:
    half_tick = ctx.tick_f * _HALF_TICK
    market_limit = min(ctx.close_px, ctx.latest_px) if ctx.latest_px > 0.0 else ctx.close_px
    if market_limit > ctx.tick_f and cand_q >= market_limit - half_tick:
        raw_adm = Decimal(f"{max(ctx.tick_f, market_limit - ctx.tick_f):.6f}")
        cand_q = float(quantize_price_rule_612(raw_adm, side=PlanSide.LONG, tick_size=ctx.tick_dec))
        if cand_q <= 0.0 or cand_q >= market_limit - half_tick:
            return None
    return cand_q, market_limit


def _clamp_short(cand_q: float, ctx: _RatchetStepContext) -> tuple[float, float] | None:
    half_tick = ctx.tick_f * _HALF_TICK
    market_limit = max(ctx.close_px, ctx.latest_px) if ctx.latest_px > 0.0 else ctx.close_px
    if market_limit > 0.0 and cand_q <= market_limit + half_tick:
        raw_adm = Decimal(f"{market_limit + ctx.tick_f:.6f}")
        cand_q = float(quantize_price_rule_612(raw_adm, side=PlanSide.SHORT, tick_size=ctx.tick_dec))
        if cand_q <= market_limit + half_tick:
            return None
    return cand_q, market_limit


def _is_valid_confirmed_stop(conf_px: float | None, close_px: float, is_long: bool) -> float:
    if conf_px is None:
        return 0.0
    val = float(conf_px)
    valid = (0.0 < val < close_px) if is_long else (val > close_px)
    return val if valid else 0.0


def _resolve_env_bound(ctx: _RatchetStepContext) -> float:
    if ctx.plan_stop <= 0.0:
        return 0.0
    if ctx.is_long:
        return ctx.plan_stop if ctx.plan_stop < min(ctx.close_px, ctx.low_px) else 0.0
    return ctx.plan_stop if ctx.plan_stop > max(ctx.close_px, ctx.high_px) else 0.0


class ChandelierTrailingRatchet:
    """Deep module owning monotone daily-ATR chandelier stop ratcheting and dual-track stop/TP checks."""

    def __init__(self, host: ChandelierRatchetHostPort) -> None:
        self._host = host
        self._trailing_stop_price: float | None = None
        self._peak_favorable_price: float | None = None

    @property
    def trailing_stop_price(self) -> float | None:
        return self._trailing_stop_price

    @property
    def peak_favorable_price(self) -> float | None:
        return self._peak_favorable_price

    @property
    def stop_price(self) -> float | None:
        return self._trailing_stop_price

    def record_entry_anchor(self, stop_price: float | None, peak_price: float | None) -> tuple[float | None, float | None]:
        """Set initial stop and peak anchors after entry submission and return prior `(stop, peak)` for rollback."""
        prev = (self._trailing_stop_price, self._peak_favorable_price)
        self._trailing_stop_price = _positive_finite_or_none(stop_price)
        self._peak_favorable_price = _positive_finite_or_none(peak_price)
        return prev

    def restore_entry_anchor(self, prev_stop: float | None, prev_peak: float | None) -> None:
        """Restore prior `(stop, peak)` anchors when entry submission fails or resets peak-only state."""
        self._trailing_stop_price = _positive_finite_or_none(prev_stop)
        self._peak_favorable_price = _positive_finite_or_none(prev_peak)

    def sync_stop_price(self, price: float | None) -> None:
        """Synchronize authoritative stop price (hydration, broker rejection rollback, or stop-delta sync)."""
        if (clean := _positive_finite_or_none(price)) is not None:
            self._trailing_stop_price = clean

    def apply_confirmed_stop_price(self, confirmed_px: float, plan_side: PlanSide) -> None:
        """Monotonically tighten trailing stop toward `confirmed_px` when stronger than active stop."""
        if (clean := _positive_finite_or_none(confirmed_px)) is None:
            return
        cur = self._trailing_stop_price
        if cur is None or cur <= 0.0:
            self._trailing_stop_price = clean
            return
        tighter = clean > cur if plan_side == PlanSide.LONG else clean < cur
        if tighter:
            self._trailing_stop_price = clean

    def tighten_stop_if_active(self, stop_px: float, plan_side: PlanSide) -> None:
        """Tighten an already-initialized trailing stop against `stop_px` during entry stop clamping."""
        cur = self._trailing_stop_price
        if cur is None or (clean := _positive_finite_or_none(stop_px)) is None:
            return
        tighter = clean > cur if plan_side == PlanSide.LONG else clean < cur
        if tighter:
            self._trailing_stop_price = clean

    def apply_renewed_envelope(self, tightened_stop_dec: Decimal, exposure: ExposurePresence) -> None:
        """Synchronize trailing stop anchor after in-place plan renewal (`RENEWED_ACTIVE`)."""
        stop_f = float(tightened_stop_dec)
        if not (math.isfinite(stop_f) and stop_f > 0.0):
            return
        if self._trailing_stop_price is not None:
            side = self._host.entry_policy().plan_side
            self._trailing_stop_price = max(self._trailing_stop_price, stop_f) if side == PlanSide.LONG else min(self._trailing_stop_price, stop_f)
        elif exposure is ExposurePresence.OPEN_EXPOSURE:
            self._trailing_stop_price = stop_f

    def clear_on_flat(self) -> None:
        """Reset both trailing stop and peak favorable anchors when position closes to flat."""
        self._trailing_stop_price = None
        self._peak_favorable_price = None

    def _check_stop_hit(self, req: BarProtectionCheckInput, is_long: bool, qty_dec: Decimal) -> bool:
        if req.protection_scope is not StopProtectionScope.STOP_AND_TAKE_PROFIT:
            return False
        stop_px = self._trailing_stop_price
        if stop_px is None or stop_px <= 0.0:
            return False
        hit = (req.raw_low_px <= stop_px) if is_long else (req.raw_high_px >= stop_px)
        if not hit:
            return False
        tag = req.stop_reason_tag.strip() if (req.stop_reason_tag is not None and str(req.stop_reason_tag).strip() != "") else _default_stop_reason_tag(self._host.entry_policy().archetype_id)
        exit_side = OrderSide.SELL if is_long else OrderSide.BUY
        self._host.submit_protection_exit(SafeExitInitiationRequest(instrument_id=req.instrument_id, exit_side=exit_side, quantity=qty_dec, reference_price=req.close_px, reason_tag=tag))
        return True

    def _check_take_profit_hit(self, req: BarProtectionCheckInput, is_long: bool, qty_dec: Decimal) -> bool:
        env = self._host.stop_ratchet_config().plan_risk_envelope
        tp_dec = getattr(env, "take_profit_price", None) if env is not None else None
        if tp_dec is None or Decimal(str(tp_dec)) <= Decimal(0):
            return False
        tp_px = float(tp_dec)
        hit = (req.raw_high_px >= tp_px) if is_long else (req.raw_low_px <= tp_px)
        if not hit:
            return False
        exit_side = OrderSide.SELL if is_long else OrderSide.BUY
        self._host.submit_protection_exit(SafeExitInitiationRequest(instrument_id=req.instrument_id, exit_side=exit_side, quantity=qty_dec, reference_price=req.close_px, reason_tag="TAKE_PROFIT_REACHED"))
        return True

    def _is_bar_protection_skipped(self, req: BarProtectionCheckInput) -> bool:
        if self._host.is_safe_exit_active_for(req.instrument_id):
            return True
        return req.bar_ts_ns > 0 and self._host.is_owner_thread() and self._host.has_same_or_pre_entry_open_position(req.instrument_id, req.bar_ts_ns, req.step_ns)

    def evaluate_bar_protection(self, req: BarProtectionCheckInput) -> BarProtectionAction:
        """Evaluate stop-loss breach and take-profit target against dual-track bar extremes."""
        if self._is_bar_protection_skipped(req):
            return BarProtectionAction.NONE
        signed_pos = self._host.open_position_signed_qty(req.instrument_id)
        pos_qty = float(abs(signed_pos)) if signed_pos != Decimal(0) else self._host.current_position_qty(req.instrument_id)
        if pos_qty <= 0.0:
            return BarProtectionAction.NONE
        is_long = signed_pos > Decimal(0) if signed_pos != Decimal(0) else (self._host.entry_policy().plan_side == PlanSide.LONG)
        qty_dec = abs(signed_pos) if signed_pos != Decimal(0) else Decimal(str(pos_qty))
        if self._check_stop_hit(req, is_long, qty_dec):
            return BarProtectionAction.EXIT_STOP_HIT
        if self._check_take_profit_hit(req, is_long, qty_dec):
            return BarProtectionAction.EXIT_TAKE_PROFIT_HIT
        return BarProtectionAction.NONE

    def _build_ratchet_context(self, bar: Bar, target_inst: InstrumentId, is_long: bool, daily_atr: float) -> _RatchetStepContext | None:
        close_px, high_px, low_px = float(bar.close.as_double()), float(bar.high.as_double()), float(bar.low.as_double())
        if not all(math.isfinite(p) and p > 0.0 for p in (close_px, high_px, low_px)):
            return None
        policy, stop_cfg = self._host.entry_policy(), self._host.stop_ratchet_config()
        tick_dec = self._host.resolve_tick_size(target_inst)
        tick_f = float(tick_dec)
        c_collar = _resolve_c_collar_atr(policy, stop_cfg)
        raw_stops = self._host.open_stop_prices(target_inst)
        env = stop_cfg.plan_risk_envelope
        plan_stop = float(env.initial_stop_price) if (env is not None and env.initial_stop_price > Decimal(0)) else 0.0
        return _RatchetStepContext(
            inst_id=target_inst,
            is_long=is_long,
            close_px=close_px,
            high_px=high_px,
            low_px=low_px,
            atr_dist=float(stop_cfg.atr_stop_multiplier) * daily_atr,
            tick_dec=tick_dec,
            tick_f=tick_f,
            min_step=max(tick_f, c_collar * daily_atr),
            has_open_stops=bool(raw_stops),
            pos_stops=tuple(p for p in raw_stops if p > 0.0),
            conf_px=self._host.confirmed_stop_price(),
            latest_px=self._host.resolve_latest_market_price(target_inst),
            plan_stop=plan_stop,
        )

    def _resolve_active_stop(self, ctx: _RatchetStepContext) -> float:
        pick = max if ctx.is_long else min
        venue_stop = pick(ctx.pos_stops) if ctx.pos_stops else 0.0
        conf_fb = _is_valid_confirmed_stop(ctx.conf_px, ctx.close_px, ctx.is_long)
        active_stop = float(self._trailing_stop_price or venue_stop or conf_fb or 0.0)
        if self._trailing_stop_price is None and active_stop > 0.0:
            self._trailing_stop_price = active_stop
        return active_stop

    def _update_peak_and_candidate(self, ctx: _RatchetStepContext, active_stop: float) -> float | None:
        pick = max if ctx.is_long else min
        fav_px = ctx.high_px if ctx.is_long else ctx.low_px
        self._peak_favorable_price = fav_px if self._peak_favorable_price is None else pick(self._peak_favorable_price, fav_px)
        bound = active_stop if active_stop > 0.0 else _resolve_env_bound(ctx)
        raw_cand = self._peak_favorable_price - ctx.atr_dist if ctx.is_long else self._peak_favorable_price + ctx.atr_dist
        bounded = pick(raw_cand, bound) if bound > 0.0 else raw_cand
        if bounded <= 0.0:
            return None
        side = PlanSide.LONG if ctx.is_long else PlanSide.SHORT
        return float(quantize_price_rule_612(Decimal(f"{bounded:.6f}"), side=side, tick_size=ctx.tick_dec))

    def _commit_ratchet_candidate(
        self, cand_q: float, market_limit: float, active_stop: float, ctx: _RatchetStepContext
    ) -> float | None:
        half_tick = ctx.tick_f * _HALF_TICK
        if ctx.is_long:
            step_ok = active_stop <= 0.0 or cand_q >= active_stop + ctx.min_step
            mkt_ok = cand_q < market_limit - half_tick
        else:
            step_ok = active_stop <= 0.0 or cand_q <= active_stop - ctx.min_step
            mkt_ok = cand_q > market_limit + half_tick
        if not (step_ok and mkt_ok):
            return None
        replaced_cid = self._host.replace_protective_stop_price(cand_q, ctx.inst_id)
        if replaced_cid is not None or not ctx.has_open_stops:
            self._trailing_stop_price = cand_q
            return cand_q
        return None

    def update_ratchet(self, bar: Bar) -> float | None:
        """Advance monotone chandelier stop by one bar and replace broker stop if throttled step satisfied."""
        target_inst = bar.bar_type.instrument_id if hasattr(bar, "bar_type") and hasattr(bar.bar_type, "instrument_id") else self._host.entry_policy().instrument_id
        if self._host.is_safe_exit_active_for(target_inst):
            return None
        signed_pos = self._host.open_position_signed_qty(target_inst)
        daily_atr = self._host.resolve_daily_atr_14() if signed_pos != Decimal(0) else 0.0
        if daily_atr <= 0.0:
            return None
        if (ctx := self._build_ratchet_context(bar, target_inst, signed_pos > Decimal(0), daily_atr)) is None:
            return None
        active_stop = self._resolve_active_stop(ctx)
        if (cand_q := self._update_peak_and_candidate(ctx, active_stop)) is None:
            return None
        clamp_fn = _clamp_long if ctx.is_long else _clamp_short
        if (clamped := clamp_fn(cand_q, ctx)) is None:
            return None
        return self._commit_ratchet_candidate(clamped[0], clamped[1], active_stop, ctx)


__all__ = [
    "BarProtectionAction",
    "BarProtectionCheckInput",
    "ChandelierRatchetHostPort",
    "ChandelierTrailingRatchet",
    "ExposurePresence",
    "StopProtectionScope",
    "resolve_bar_protection_step_ns",
]
