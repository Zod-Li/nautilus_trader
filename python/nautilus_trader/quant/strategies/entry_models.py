"""Value objects and pure domain functions for plan-gated entry clamping, collar limits, and price arbitration."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import ROUND_CEILING
from decimal import ROUND_FLOOR
from decimal import Decimal
from enum import Enum
from types import MappingProxyType
from typing import TYPE_CHECKING
from typing import Protocol
from typing import runtime_checkable

from nautilus_trader.model import ExecAlgorithmId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import TriggerPolicy
from nautilus_trader.quant.contracts.models import default_limit_collar_for_archetype
from nautilus_trader.quant.contracts.models import quantize_price_rule_612
from nautilus_trader.quant.strategies.bar_feature_window import BarPriceSnapshot
from nautilus_trader.quant.strategies.protective_stop_models import PendingEntryStopSpec
from nautilus_trader.quant.strategies.safe_exit_machine import SafeExitInitiationRequest


if TYPE_CHECKING:
    from nautilus_trader.model import Bar
    from nautilus_trader.quant.strategies.base import EntryPolicyConfig
    from nautilus_trader.quant.strategies.base import StopRatchetConfig

_LIMIT_EQ_EPS = 1e-9
_PLAN_DIFF_EPS = 1e-6
_PLAN_STOP_MATCH_EPS = 1e-4
_USD_QTY_EPS = 1e-6
_RISK_BUDGET_SLACK_USD = 1.0
_MIN_STOP_PRICE = 0.0001
_MIN_FLOOR_PRICE_DEC = Decimal("0.01")
_STOP_QUANT_UNIT = Decimal("0.000001")


class DelayedOrderKind(str, Enum):
    """Discriminator for delayed bar execution queue items."""

    ENTRY = "ENTRY"
    EXIT = "EXIT"


class EntrySubmissionStatus(str, Enum):
    """Terminal submission outcome of a collared limit entry order."""

    SUBMITTED_OPEN = "SUBMITTED_OPEN"
    IMMEDIATE_PARTIAL_OR_FULL = "IMMEDIATE_PARTIAL_OR_FULL"
    REJECTED_OR_FAILED = "REJECTED_OR_FAILED"


class InstrumentScope(str, Enum):
    """Target instrument scope selector replacing `is_primary_inst: bool`."""

    PRIMARY = "PRIMARY"
    AUXILIARY = "AUXILIARY"


@dataclass(frozen=True, slots=True)
class EntrySignalRequest:
    """Strongly-typed signal request from concrete strategy archetypes to `PlanGatedEntryDispatcher`."""

    order_side: OrderSide
    bar: Bar
    reference_price: float
    stop_loss_price: float
    peak_favorable_price: float | None = None
    tags: tuple[str, ...] = ()
    tod_volume_quantile: float | None = None


@dataclass(frozen=True, slots=True)
class LimitEntryBuildSpec:
    """Strongly-typed specification passed to `EntryHostPort.submit_limit_entry`."""

    instrument_id: InstrumentId
    order_side: OrderSide
    quantity: Decimal
    limit_price: float
    tags: tuple[str, ...] = ()
    exec_algorithm_id: ExecAlgorithmId | None = None
    exec_algorithm_params: Mapping[str, str] | None = None
    stop_loss_price: float | None = None

    def __post_init__(self) -> None:
        if self.exec_algorithm_params is not None:
            frozen = MappingProxyType({str(k): str(v) for k, v in self.exec_algorithm_params.items()})
            object.__setattr__(self, "exec_algorithm_params", frozen)


@dataclass(frozen=True, slots=True)
class EntrySubmitOutcome:
    """Normalized submission receipt returned by `EntryHostPort.submit_limit_entry`."""

    status: EntrySubmissionStatus
    client_order_id: str | None = None
    filled_qty: Decimal = Decimal(0)
    avg_fill_px: float | None = None
    fill_ts_ns: int | None = None
    failure_reason: str | None = None


@dataclass(frozen=True, slots=True)
class PlanGatedEntryRequest:
    """Consolidated immutable request object replacing multi-parameter entry dispatch signatures."""

    order_side: OrderSide
    reference_price: float
    atr: float = 0.0
    limit_price: float | None = None
    quantity: Decimal | float | None = None
    instrument_id: InstrumentId | None = None
    stop_loss_price: float | None = None
    tags: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ArmedEntrySignal:
    """Armed breakout or AVWAP-pullback entry pending execution bar confirmation."""

    order_side: OrderSide
    breakout_level: float
    reference_price: float
    stop_loss_price: float
    tags: tuple[str, ...]
    armed_ts_ns: int
    trigger_policy: TriggerPolicy


@dataclass(frozen=True, slots=True)
class DelayedOrderItem:
    """Execution-delayed order item queued for release at `due_bar_seq`."""

    due_bar_seq: int
    kind: DelayedOrderKind
    entry_req: PlanGatedEntryRequest | None = None
    exit_req: SafeExitInitiationRequest | None = None


@dataclass(frozen=True, slots=True)
class LatestCachePriceSnapshot:
    """Latest Nautilus Cache Bar / Quote / Trade snapshot for deterministic price arbitration."""

    best_cache_bar_close: float = 0.0
    best_cache_bar_ts: int = 0
    best_cache_bar_is_exec: bool = False
    quote_bid: float = 0.0
    quote_ask: float = 0.0
    quote_ts: int = 0
    pref_book_px: float = 0.0
    last_trade_px: float = 0.0
    trade_ts: int = 0


@dataclass(frozen=True, slots=True)
class EntryCollarContext:
    """Bundled configuration context for computing collared marketable limit entry prices."""

    policy: EntryPolicyConfig
    stop_cfg: StopRatchetConfig
    tick_size: Decimal
    eff_atr: float = 0.0


@runtime_checkable
class EntryHostPort(Protocol):
    """Minimal host seam required by `PlanGatedEntryDispatcher` (zero boolean traps)."""

    def entry_policy(self) -> EntryPolicyConfig: ...
    def stop_ratchet_config(self) -> StopRatchetConfig: ...
    def is_warmup_or_halted_or_frozen(self, instrument_id: InstrumentId) -> bool: ...
    def is_same_bar_stop_exit_blocked(self, last_bar_ts_ns: int) -> bool: ...
    def post_warmup_bar_seq(self) -> int: ...
    def current_clock_ns(self) -> int: ...
    def open_position_signed_qty(self, instrument_id: InstrumentId) -> Decimal: ...
    def resolve_tick_size(self, instrument_id: InstrumentId) -> Decimal: ...
    def format_price(self, raw_price: float, instrument_id: InstrumentId) -> Price: ...
    def format_quantity(self, raw_qty: Decimal | float, instrument_id: InstrumentId) -> Quantity: ...
    def snapshot_cache_prices(self, instrument_id: InstrumentId) -> LatestCachePriceSnapshot: ...
    def list_open_entry_orders(self, instrument_id: InstrumentId) -> tuple[object, ...]: ...
    def lookup_order(self, cid_or_order: object) -> object | None: ...
    def submit_limit_entry(self, order_spec: LimitEntryBuildSpec) -> EntrySubmitOutcome: ...
    def dispatch_cancel_order(self, order_or_cid: object) -> None: ...
    def register_pending_entry_stop(self, entry_cid: str, spec: PendingEntryStopSpec) -> None: ...
    def sync_stop_on_immediate_fill(self, entry_cid: str, filled_qty: Decimal, avg_px: float | None, ts_ns: int | None) -> None: ...
    def forward_delayed_exit(self, exit_req: SafeExitInitiationRequest, ref_px: float) -> None: ...
    def ratchet_anchor_for_entry(self, stop_px: float, peak_px: float) -> tuple[float | None, float | None]: ...
    def restore_ratchet_anchor(self, prev_stop: float | None, prev_peak: float | None) -> None: ...
    def tighten_ratchet_stop_if_active(self, stop_px: float, plan_side: PlanSide) -> None: ...
    def confirmed_stop_price(self) -> float | None: ...
    def resolve_protective_stop_price(self, reference_price: float, side: OrderSide, raw_stop_distance: float | None, instrument_id: InstrumentId) -> float: ...
    def clear_pending_entry_stop(self, entry_cid: str) -> None: ...


def format_entry_stop_price(raw_stop_price: float) -> float:
    """Format a strategy-derived ATR stop price cleanly to 4 decimal places without clamping."""
    val = float(raw_stop_price)
    if not math.isfinite(val) or val <= 0.0:
        raise ValueError(f"raw_stop_price must be positive finite, got {raw_stop_price!r}")
    return float(Decimal(f"{val:.4f}"))


def _resolve_plan_ref_dec(envelope: PlanRiskEnvelope) -> Decimal:
    if envelope.target_qty > Decimal(0) and envelope.target_notional_usd > Decimal(0):
        return envelope.target_notional_usd / envelope.target_qty
    fallback = getattr(envelope, "reference_price", Decimal(0))
    return fallback if isinstance(fallback, Decimal) else Decimal(str(fallback or 0))


def _eff_stop_distance(atr: float, atr_stop_mult: Decimal, plan_ref_px: float, plan_stop_px: float) -> float:
    atr_dist = max(0.0, float(atr)) * max(float(atr_stop_mult), 1.0)
    plan_dist = abs(plan_ref_px - plan_stop_px) if (plan_ref_px > 0.0 and plan_ref_px != plan_stop_px) else atr_dist
    if atr_dist > 0.0 and plan_dist > 0.0:
        return min(atr_dist, plan_dist)
    return max(atr_dist, plan_dist)


def _reanchor_crossed_plan_stop(entry_req: PlanGatedEntryRequest, envelope: PlanRiskEnvelope, atr_stop_mult: Decimal, plan_ref_px: float) -> float | None:
    stop_px = entry_req.stop_loss_price
    plan_stop_px = float(envelope.initial_stop_price)
    ref_px = float(entry_req.reference_price)
    if stop_px is None or plan_stop_px <= 0.0 or abs(float(stop_px) - plan_stop_px) > _PLAN_STOP_MATCH_EPS:
        return stop_px
    crossed = (float(stop_px) >= ref_px) if entry_req.order_side == OrderSide.BUY else (float(stop_px) <= ref_px)
    if not crossed:
        return stop_px
    eff_dist = _eff_stop_distance(entry_req.atr, atr_stop_mult, plan_ref_px, plan_stop_px)
    if eff_dist <= 0.0:
        return stop_px
    return max(_MIN_STOP_PRICE, ref_px - eff_dist) if entry_req.order_side == OrderSide.BUY else (ref_px + eff_dist)


def _clamp_buy_stop(ref_px: float, stop_px: float, plan_ref_dec: Decimal, plan_stop_dec: Decimal) -> float:
    ref_dec = Decimal(f"{ref_px:.6f}")
    if ref_dec > plan_stop_dec:
        raw_bound: Decimal | None = plan_stop_dec
    elif plan_ref_dec > plan_stop_dec:
        raw_bound = max(_MIN_FLOOR_PRICE_DEC, ref_dec - (plan_ref_dec - plan_stop_dec))
    else:
        return stop_px
    eff_floor = float(raw_bound.quantize(_STOP_QUANT_UNIT, rounding=ROUND_CEILING))
    return eff_floor if stop_px < eff_floor < ref_px else stop_px


def _clamp_sell_stop(ref_px: float, stop_px: float, plan_ref_dec: Decimal, plan_stop_dec: Decimal) -> float:
    ref_dec = Decimal(f"{ref_px:.6f}")
    if ref_dec < plan_stop_dec:
        raw_bound: Decimal | None = plan_stop_dec
    elif Decimal(0) < plan_ref_dec < plan_stop_dec:
        raw_bound = ref_dec + (plan_stop_dec - plan_ref_dec)
    else:
        return stop_px
    eff_ceil = float(raw_bound.quantize(_STOP_QUANT_UNIT, rounding=ROUND_FLOOR))
    return eff_ceil if stop_px > eff_ceil > ref_px else stop_px


def _clamp_stop_to_plan_bound(
    side: OrderSide, ref_px: float, stop_px: float | None, plan_ref_dec: Decimal, plan_stop_dec: Decimal
) -> float | None:
    if float(plan_stop_dec) <= 0.0 or stop_px is None or float(stop_px) <= 0.0:
        return stop_px
    if side == OrderSide.BUY:
        return _clamp_buy_stop(ref_px, float(stop_px), plan_ref_dec, plan_stop_dec)
    if side == OrderSide.SELL:
        return _clamp_sell_stop(ref_px, float(stop_px), plan_ref_dec, plan_stop_dec)
    return stop_px


def _cap_qty_by_budget(scaled_int: int, unit_cost: float, max_budget: float) -> int:
    if max_budget <= 0.0 or unit_cost <= 0.0 or float(scaled_int) * unit_cost <= max_budget + _USD_QTY_EPS:
        return scaled_int
    cap = int(math.floor((max_budget + _USD_QTY_EPS) / unit_cost))
    return min(scaled_int, cap) if cap >= 1 else scaled_int


def _cap_entry_qty_to_envelope(ref_px: float, stop_px: float | None, raw_qty: Decimal, envelope: PlanRiskEnvelope, plan_ref_px: float) -> Decimal:
    plan_stop_px, max_risk = float(envelope.initial_stop_price), float(envelope.max_risk_budget_usd)
    within_budget = float(envelope.target_qty) * abs(plan_ref_px - plan_stop_px) <= max_risk + _RISK_BUDGET_SLACK_USD
    if not (plan_ref_px > 0.0 and plan_stop_px > 0.0 and within_budget):
        return raw_qty
    if not (Decimal(0) < raw_qty <= envelope.approved_qty_cap and abs(ref_px - plan_ref_px) > _PLAN_DIFF_EPS):
        return raw_qty
    scaled_int = _cap_qty_by_budget(int(raw_qty), ref_px, float(envelope.target_notional_usd))
    if stop_px is not None and float(stop_px) > 0.0:
        scaled_int = _cap_qty_by_budget(scaled_int, abs(ref_px - float(stop_px)), max_risk)
    return Decimal(str(scaled_int)) if scaled_int < int(raw_qty) else raw_qty


def clamp_entry_stop_and_qty(entry_req: PlanGatedEntryRequest, raw_qty: Decimal, envelope: PlanRiskEnvelope | None, atr_stop_mult: Decimal) -> tuple[float | None, Decimal]:
    """Clamp protective stop to plan envelope bounds and cap share quantity within notional/risk budget."""
    ref_px = float(entry_req.reference_price)
    if envelope is None or ref_px <= 0.0:
        return entry_req.stop_loss_price, raw_qty
    plan_ref_dec = _resolve_plan_ref_dec(envelope)
    plan_ref_px = float(plan_ref_dec)
    stop_px = _reanchor_crossed_plan_stop(entry_req, envelope, atr_stop_mult, plan_ref_px)
    stop_px = _clamp_stop_to_plan_bound(entry_req.order_side, ref_px, stop_px, plan_ref_dec, envelope.initial_stop_price)
    plan_stop_px = float(envelope.initial_stop_price)
    coherent_dir = (plan_ref_px > plan_stop_px) if entry_req.order_side == OrderSide.BUY else (plan_stop_px > plan_ref_px)
    if not coherent_dir:
        return stop_px, raw_qty
    return stop_px, _cap_entry_qty_to_envelope(ref_px, stop_px, raw_qty, envelope, plan_ref_px)


def _apply_explicit_limit(
    limit_price: float | None, reference_price: float, worst_limit: float, plan_side: PlanSide, tick_size: Decimal
) -> float:
    if limit_price is None or float(limit_price) <= 0.0 or abs(float(limit_price) - reference_price) <= _LIMIT_EQ_EPS:
        return worst_limit
    req_limit = float(quantize_price_rule_612(Decimal(f"{float(limit_price):.6f}"), side=plan_side, tick_size=tick_size))
    return min(req_limit, worst_limit) if plan_side == PlanSide.LONG else max(req_limit, worst_limit)


def resolve_collared_entry_limit_price(order_side: OrderSide, reference_price: float, limit_price: float | None, ctx: EntryCollarContext) -> float:
    """Resolve marketable Rule-612 limit entry price clamped against `MarketableLimitCollar`."""
    if reference_price <= 0.0:
        return float(limit_price or 0.0)
    env = ctx.stop_cfg.plan_risk_envelope
    plan_side = PlanSide.LONG if "BUY" in str(order_side).upper() else PlanSide.SHORT
    ref_dec = Decimal(f"{float(reference_price):.6f}")
    atr_dec = Decimal(f"{max(0.0, ctx.eff_atr):.6f}") if ctx.eff_atr > 0.0 else None
    daily_atr_arg = (env.daily_atr_14 if env is not None else None) if ctx.eff_atr > 0.0 else None
    collar = env.collar if (env is not None and env.collar is not None) else default_limit_collar_for_archetype(ctx.policy.archetype_id)
    worst_limit = float(collar.compute_worst_limit_price(plan_side, ref_dec, atr_dec, daily_atr_14=daily_atr_arg, tick_size=ctx.tick_size))
    return _apply_explicit_limit(limit_price, float(reference_price), worst_limit, plan_side, ctx.tick_size)


def _merge_bar_prices(
    bar_snap: BarPriceSnapshot, cache_snap: LatestCachePriceSnapshot, scope: InstrumentScope
) -> tuple[float, int]:
    best_close, best_ts = float(cache_snap.best_cache_bar_close), max(0, int(cache_snap.best_cache_bar_ts))
    best_is_exec = bool(cache_snap.best_cache_bar_is_exec)
    if scope is InstrumentScope.PRIMARY:
        exec_ts, exec_close = max(0, int(bar_snap.exec_ts_ns)), float(bar_snap.exec_close)
        if exec_close > 0.0 and (best_close <= 0.0 or exec_ts > best_ts or (exec_ts == best_ts and not best_is_exec)):
            best_close, best_ts, best_is_exec = exec_close, exec_ts, True
        prim_ts, prim_close = max(0, int(bar_snap.primary_ts_ns)), float(bar_snap.primary_close)
        if prim_close > 0.0 and (best_close <= 0.0 or prim_ts > best_ts):
            best_close, best_ts = prim_close, prim_ts
    return best_close, best_ts


def _pick_fresh_quote_price(cache_snap: LatestCachePriceSnapshot, plan_side: PlanSide, best_ts: int) -> float:
    if best_ts > 0 and cache_snap.quote_ts < best_ts:
        return 0.0
    bid_val, ask_val = float(cache_snap.quote_bid), float(cache_snap.quote_ask)
    if plan_side == PlanSide.LONG and bid_val > 0.0:
        return bid_val
    if plan_side == PlanSide.SHORT and ask_val > 0.0:
        return ask_val
    if bid_val > 0.0 and ask_val > 0.0:
        return 0.5 * (bid_val + ask_val)
    return float(cache_snap.pref_book_px) if cache_snap.pref_book_px > 0.0 else 0.0


def resolve_latest_market_price(bar_snap: BarPriceSnapshot, cache_snap: LatestCachePriceSnapshot, plan_side: PlanSide, *, scope: InstrumentScope = InstrumentScope.PRIMARY) -> float:
    """Resolve freshest market price by deterministic timestamp arbitration across bar, quote, and trade snapshots."""
    best_bar_close, best_bar_ts = _merge_bar_prices(bar_snap, cache_snap, scope)
    if (quote_px := _pick_fresh_quote_price(cache_snap, plan_side, best_bar_ts)) > 0.0:
        return quote_px
    if (best_bar_ts <= 0 or cache_snap.trade_ts >= best_bar_ts) and cache_snap.last_trade_px > 0.0:
        return float(cache_snap.last_trade_px)
    return float(best_bar_close) if best_bar_close > 0.0 else 0.0


__all__ = [
    "ArmedEntrySignal",
    "DelayedOrderItem",
    "DelayedOrderKind",
    "EntryCollarContext",
    "EntryHostPort",
    "EntrySignalRequest",
    "EntrySubmissionStatus",
    "EntrySubmitOutcome",
    "InstrumentScope",
    "LatestCachePriceSnapshot",
    "LimitEntryBuildSpec",
    "PlanGatedEntryRequest",
    "clamp_entry_stop_and_qty",
    "format_entry_stop_price",
    "resolve_collared_entry_limit_price",
    "resolve_latest_market_price",
]
