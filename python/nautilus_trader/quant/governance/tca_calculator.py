"""Pure, zero-I/O domain engine for order execution TCA calculation and cost attribution."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from quant_kernel.contracts import ArrivalQuoteContext
from quant_kernel.contracts import ExecutionFeePolicy
from quant_kernel.contracts import LiquidityRole
from quant_kernel.contracts import RoundLotPolicy
from quant_kernel.contracts import ShadowFeePolicyPair
from quant_kernel.contracts import classify_effective_liquidity_role
from quant_kernel.contracts import compute_shadow_benchmark_fee
from quant_kernel.contracts import is_sell_side

from nautilus_trader.quant.governance.order_meta_cache import OrderMetadataSnapshot
from nautilus_trader.quant.governance.order_meta_cache import positive_ns
from nautilus_trader.quant.governance.order_meta_cache import to_decimal
from nautilus_trader.quant.governance.tca_context import ArrivalTcaContext
from nautilus_trader.quant.governance.tca_context import DecisionTcaContext
from nautilus_trader.quant.governance.tca_context import OrderTcaRecord


_BPS_SCALE = Decimal(10000)
_BPS_QUANT = Decimal("0.0001")
_SPREAD_NUM_MULT = Decimal(2)
_HALF_DIVISOR = Decimal(2)
_NS_PER_MS = 1_000_000
_NS_PER_SEC = 1_000_000_000
_MIN_EPOCH_NS = 100_000_000_000_000_000
_DEFAULT_ORDER_TYPE = "LIMIT"
_DEFAULT_VENUE = "ALPACA"
_LIVE_ROUTING_REGIMES: frozenset[str] = frozenset({"PAPER", "LIVE"})
_EXISTING_TCA_COLS: tuple[str, ...] = (
    "order_type", "parent_original_qty", "liquidity_role", "plan_id", "item_id",
    "decision_bid", "decision_ask", "decision_mid", "decision_spread_bps",
    "arrival_ts_ns", "arrival_bid", "arrival_ask", "arrival_price", "arrival_touch",
    "arrival_spread_bps", "quote_quality", "quote_age_ms",
)


def _pos_dec(raw: Any) -> Decimal | None:
    if raw is None:
        return None
    val = to_decimal(raw, "0")
    return val if val > Decimal(0) else None


def _opt_dec(raw: Any) -> Decimal | None:
    return to_decimal(raw, "0") if raw is not None else None


def _opt_text(raw: Any) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    return text if text else None


def _opt_int(raw: Any) -> int | None:
    return None if (raw is None or isinstance(raw, bool)) else int(raw)


def _maybe_uuid(raw: str | None) -> str | None:
    if not raw:
        return None
    try:
        return str(UUID(str(raw).strip()))
    except Exception:
        return None


def _pick(attr: str, *objs: Any) -> Any:
    for obj in objs:
        if obj is not None and (val := getattr(obj, attr, None)) is not None:
            return val
    return None


def _pick_str(attr: str, *objs: Any) -> str | None:
    for obj in objs:
        if obj is not None and (val := getattr(obj, attr, None)):
            return str(val)
    return None


def _pick_pos(attr: str, *objs: Any) -> Decimal | None:
    for obj in objs:
        if obj is not None and (val := getattr(obj, attr, None)) is not None and val > Decimal(0):
            return val
    return None


def _quant_opt(val: Decimal | None) -> Decimal | None:
    return val.quantize(_BPS_QUANT) if val is not None else None


def _build_arrival_quote_ctx(
    limit_px: Decimal | None, arr_bid: Decimal | None, arr_ask: Decimal | None, liq_side: str
) -> ArrivalQuoteContext:
    ok = arr_bid is not None and arr_ask is not None and arr_bid > Decimal(0) and arr_ask >= arr_bid
    lim = limit_px if (limit_px is not None and limit_px > Decimal(0)) else None
    return ArrivalQuoteContext(
        limit_price=lim, arrival_bid=arr_bid if ok else None,
        arrival_ask=arr_ask if ok else None, declared_liquidity_side=liq_side,
    )


@dataclass(frozen=True, slots=True)
class ExistingTcaRowSnapshot:
    """Strongly typed fallback snapshot hydrated from an existing `order_execution_tca` row."""

    order_type: str | None = None
    parent_original_qty: Decimal | None = None
    liquidity_role: str | None = None
    plan_id: str | None = None
    item_id: str | None = None
    decision_bid: Decimal | None = None
    decision_ask: Decimal | None = None
    decision_mid: Decimal | None = None
    decision_spread_bps: Decimal | None = None
    arrival_ts_ns: int | None = None
    arrival_bid: Decimal | None = None
    arrival_ask: Decimal | None = None
    arrival_price: Decimal | None = None
    arrival_touch: Decimal | None = None
    arrival_spread_bps: Decimal | None = None
    quote_quality: str | None = None
    quote_age_ms: int | None = None

    @classmethod
    def from_row(cls, row: Any) -> ExistingTcaRowSnapshot | None:
        """Normalize a DB `RealDictCursor` mapping or 17-column positional tuple."""
        if row is None:
            return None
        data: Mapping[str, Any] = row if isinstance(row, Mapping) else dict(zip(_EXISTING_TCA_COLS, row, strict=False))
        return cls(
            order_type=_opt_text(data.get("order_type")),
            parent_original_qty=_pos_dec(data.get("parent_original_qty")),
            liquidity_role=_opt_text(data.get("liquidity_role")),
            plan_id=_opt_text(data.get("plan_id")), item_id=_opt_text(data.get("item_id")),
            decision_bid=_pos_dec(data.get("decision_bid")), decision_ask=_pos_dec(data.get("decision_ask")),
            decision_mid=_pos_dec(data.get("decision_mid")), decision_spread_bps=_opt_dec(data.get("decision_spread_bps")),
            arrival_ts_ns=positive_ns(data.get("arrival_ts_ns")),
            arrival_bid=_pos_dec(data.get("arrival_bid")), arrival_ask=_pos_dec(data.get("arrival_ask")),
            arrival_price=_pos_dec(data.get("arrival_price")), arrival_touch=_pos_dec(data.get("arrival_touch")),
            arrival_spread_bps=_opt_dec(data.get("arrival_spread_bps")),
            quote_quality=_opt_text(data.get("quote_quality")), quote_age_ms=_opt_int(data.get("quote_age_ms")),
        )


@dataclass(frozen=True, slots=True)
class TcaCalculationInput:
    """Strongly typed input bundle for pure `OrderExecutionTcaCalculator.compute`."""

    order_id: str
    client_order_id: str
    meta: OrderMetadataSnapshot
    side: str
    liquidity_side: str
    cum_qty: Decimal
    cum_notional: Decimal
    first_fill_ts_ns: int | None
    last_fill_ts_ns: int | None
    tca_record: OrderTcaRecord | None
    existing_tca: ExistingTcaRowSnapshot | None
    environment: str
    broker: str
    market: str
    quote_stale_ms: int
    primary_fee_policy: ExecutionFeePolicy
    shadow_fee_policy: ExecutionFeePolicy


@dataclass(frozen=True, slots=True)
class ComputedOrderTca:
    """Quantized 48-field execution TCA record aligned with `order_execution_tca` schema."""

    order_id: str
    symbol: str
    side: str
    qty: Decimal
    arrival_price: Decimal
    fill_price: Decimal
    slippage_bps: Decimal
    executed_at: datetime
    root_client_order_id: str
    decision_ref_id: str
    plan_id: str | None
    item_id: str | None
    venue_id: str
    market: str
    order_type: str
    routing_regime: str
    fee_profile_id: str
    liquidity_role: str
    parent_original_qty: Decimal
    slice_seq: int
    lot_tier: str
    round_lot_size: int
    alpha_decision_ts_ns: int | None
    decision_ts_ns: int | None
    decision_bid: Decimal | None
    decision_ask: Decimal | None
    decision_mid: Decimal | None
    decision_spread_bps: Decimal | None
    arrival_ts_ns: int | None
    arrival_bid: Decimal | None
    arrival_ask: Decimal | None
    arrival_touch: Decimal | None
    arrival_spread_bps: Decimal | None
    quote_quality: str
    quote_age_ms: int | None
    delay_drift_bps: Decimal
    half_spread_bps: Decimal
    price_improvement_bps: Decimal
    effective_spread_ratio: float | None
    broker_commission_usd: Decimal
    min_ticket_surcharge_usd: Decimal
    venue_liquidity_fee_usd: Decimal
    regulatory_and_clearing_fee_usd: Decimal
    reported_total_fee_usd: Decimal
    shadow_benchmark_fee_usd: Decimal
    shadow_fee_profile_id: str
    first_fill_ts_ns: int | None
    last_fill_ts_ns: int | None


@dataclass(frozen=True, slots=True)
class _QuoteBenchmarks:
    decision_bid: Decimal | None
    decision_ask: Decimal | None
    decision_mid: Decimal | None
    decision_spread_bps: Decimal | None
    arrival_ts_ns: int | None
    arrival_bid: Decimal | None
    arrival_ask: Decimal | None
    arrival_mid: Decimal | None
    arrival_price: Decimal
    arrival_touch: Decimal | None
    arrival_spread_bps: Decimal | None
    quote_quality: str
    quote_age_ms: int | None


@dataclass(frozen=True, slots=True)
class _SlippageMetrics:
    slippage_bps: Decimal
    delay_drift_bps: Decimal
    half_spread_bps: Decimal
    price_improvement_bps: Decimal
    effective_spread_ratio: float | None


def _ctx_parts(inp: TcaCalculationInput) -> tuple[DecisionTcaContext | None, ArrivalTcaContext | None, ExistingTcaRowSnapshot | None]:
    rec = inp.tca_record
    return (rec.decision if rec is not None else None), (rec.arrival if rec is not None else None), inp.existing_tca


def _resolve_order_prices_and_type(inp: TcaCalculationInput) -> tuple[str, Decimal | None, Decimal | None, Decimal | None]:
    dec, arr, ex = _ctx_parts(inp)
    raw_type = _pick_str("order_type", arr, dec, inp.meta, ex)
    order_type = raw_type.upper() if raw_type else _DEFAULT_ORDER_TYPE
    limit_px = _pick("limit_price", arr, dec, inp.meta)
    stop_px = _pick("stop_trigger_price", dec)
    if stop_px is None:
        stop_px = inp.meta.trigger_price
    ref_px = _pick("reference_price", dec)
    return order_type, limit_px, stop_px, ref_px


def _resolve_quote_age_ms(arr: ArrivalTcaContext | None, ex: ExistingTcaRowSnapshot | None, arrival_ts_ns: int | None) -> int | None:
    arr_q_ts = _pick("arrival_quote_ts_ns", arr)
    if arrival_ts_ns and arr_q_ts and arrival_ts_ns > 0 and arr_q_ts > 0:
        return max(0, (int(arrival_ts_ns) - int(arr_q_ts)) // _NS_PER_MS)
    return _pick("quote_age_ms", ex)


def _resolve_quote_quality(arr: ArrivalTcaContext | None, ex: ExistingTcaRowSnapshot | None, arrival_touch: Decimal | None, quote_age_ms: int | None, quote_stale_ms: int) -> str:
    has_mem = arr is not None and any(getattr(arr, k) is not None for k in ("arrival_bid", "arrival_ask", "arrival_mid", "arrival_quote_ts_ns"))
    if ex is not None and not has_mem and ex.quote_quality:
        return ex.quote_quality
    if arrival_touch is None:
        return "MISSING_QUOTE"
    return "STALE_QUOTE" if (quote_age_ms is not None and quote_age_ms > quote_stale_ms) else "VALID_L1_NBBO"


def _resolve_arrival_touch(arr_bid: Decimal | None, arr_ask: Decimal | None, is_sell: bool, is_stop: bool, ex: ExistingTcaRowSnapshot | None) -> Decimal | None:
    if arr_bid is not None and arr_ask is not None and arr_ask >= arr_bid > Decimal(0):
        return arr_bid if is_sell else arr_ask
    return ex.arrival_touch if (not is_stop and ex is not None) else None


def _resolve_nonstop_arrival_mid(arr: ArrivalTcaContext | None, ex: ExistingTcaRowSnapshot | None, arr_spread: Decimal | None) -> Decimal | None:
    if (mem_mid := _pick("arrival_mid", arr)) is not None:
        return mem_mid
    if ex is not None and ex.arrival_price is not None:
        if (ex.quote_quality or "") != "MISSING_QUOTE" or arr_spread is not None:
            return ex.arrival_price
    return None


def _resolve_nonstop_benchmarks(
    inp: TcaCalculationInput, dec_mid: Decimal | None, stop_px: Decimal | None, ref_px: Decimal | None, avg_fill_px: Decimal
) -> tuple[Decimal | None, Decimal | None, Decimal | None, Decimal | None, Decimal]:
    _, arr, ex = _ctx_parts(inp)
    arr_bid, arr_ask = _pick("arrival_bid", arr, ex), _pick("arrival_ask", arr, ex)
    arr_spread = _pick("arrival_spread_bps", arr, ex)
    arr_mid = _resolve_nonstop_arrival_mid(arr, ex, arr_spread)
    eff_dec_mid = dec_mid if dec_mid is not None else (_pos_dec(stop_px) or ref_px)
    arr_price = arr_mid if (arr_mid is not None and arr_mid > Decimal(0)) else (_pick_pos("arrival_price", ex) or _pos_dec(eff_dec_mid) or avg_fill_px)
    return arr_bid, arr_ask, arr_mid, eff_dec_mid, arr_price


def _resolve_quote_benchmarks(
    inp: TcaCalculationInput, order_type: str, stop_px: Decimal | None, ref_px: Decimal | None, avg_fill_px: Decimal
) -> _QuoteBenchmarks:
    dec, arr, ex = _ctx_parts(inp)
    dec_mid = _pick("decision_mid", dec, ex)
    arr_spread = _pick("arrival_spread_bps", arr, ex)
    arr_ts = _pick("arrival_ts_ns", arr) or positive_ns(inp.meta.gate_admitted_ts_ns) or positive_ns(inp.meta.broker_ack_ts_ns) or _pick("arrival_ts_ns", ex)
    is_stop = "STOP" in order_type
    if is_stop and stop_px is not None and stop_px > Decimal(0):
        arr_bid = arr_ask = arr_mid = arr_spread = None
        dec_mid = arr_price = stop_px
    else:
        arr_bid, arr_ask, arr_mid, dec_mid, arr_price = _resolve_nonstop_benchmarks(inp, dec_mid, stop_px, ref_px, avg_fill_px)
    arr_touch = _resolve_arrival_touch(arr_bid, arr_ask, is_sell_side(inp.side), is_stop, ex)
    q_age = _resolve_quote_age_ms(arr, ex, arr_ts)
    return _QuoteBenchmarks(
        decision_bid=_pick("decision_bid", dec, ex), decision_ask=_pick("decision_ask", dec, ex),
        decision_mid=dec_mid, decision_spread_bps=_pick("decision_spread_bps", dec, ex),
        arrival_ts_ns=arr_ts, arrival_bid=arr_bid, arrival_ask=arr_ask, arrival_mid=arr_mid,
        arrival_price=arr_price, arrival_touch=arr_touch, arrival_spread_bps=arr_spread,
        quote_quality=_resolve_quote_quality(arr, ex, arr_touch, q_age, inp.quote_stale_ms), quote_age_ms=q_age,
    )


def _bps_diff(sign: Decimal, px_num: Decimal | None, px_den: Decimal | None) -> Decimal:
    if px_num is None or px_den is None or px_num <= Decimal(0) or px_den <= Decimal(0):
        return Decimal(0)
    return (sign * ((px_num - px_den) / px_den) * _BPS_SCALE).quantize(_BPS_QUANT)


def _effective_spread_ratio(bm: _QuoteBenchmarks, avg_fill_px: Decimal, dir_sign: Decimal) -> float | None:
    if bm.arrival_bid is None or bm.arrival_ask is None or bm.arrival_mid is None:
        return None
    if bm.arrival_ask <= bm.arrival_bid or bm.arrival_mid <= Decimal(0):
        return None
    return float((_SPREAD_NUM_MULT * dir_sign * (avg_fill_px - bm.arrival_mid)) / (bm.arrival_ask - bm.arrival_bid))


def _compute_slippage_metrics(bm: _QuoteBenchmarks, avg_fill_px: Decimal, is_sell: bool) -> _SlippageMetrics:
    dir_sign = Decimal(-1) if is_sell else Decimal(1)
    slip = (dir_sign * ((avg_fill_px - bm.arrival_price) / bm.arrival_price) * _BPS_SCALE).quantize(_BPS_QUANT) if bm.arrival_price > Decimal(0) else Decimal(0)
    drift = _bps_diff(dir_sign, bm.arrival_mid, bm.decision_mid)
    half_sp = (bm.arrival_spread_bps / _HALF_DIVISOR).quantize(_BPS_QUANT) if bm.arrival_spread_bps is not None else Decimal(0)
    pi_bps = _bps_diff(-dir_sign, avg_fill_px, bm.arrival_touch) if (avg_fill_px > Decimal(0) and bm.arrival_touch is not None) else Decimal(0)
    return _SlippageMetrics(
        slippage_bps=slip, delay_drift_bps=drift, half_spread_bps=half_sp,
        price_improvement_bps=pi_bps, effective_spread_ratio=_effective_spread_ratio(bm, avg_fill_px, dir_sign),
    )


def _resolve_liquidity_role(inp: TcaCalculationInput, order_type: str, limit_px: Decimal | None, bm: _QuoteBenchmarks) -> str:
    _, arr, ex = _ctx_parts(inp)
    for src in (arr, ex):
        if (role := _pick_str("effective_liquidity_role" if src is arr else "liquidity_role", src)) and role != "UNKNOWN":
            return role
    quote_ctx = _build_arrival_quote_ctx(limit_px, bm.arrival_bid, bm.arrival_ask, inp.liquidity_side)
    return classify_effective_liquidity_role(order_type=order_type, side=inp.side, arrival=quote_ctx).value


def _resolve_lineage_timestamps_and_seq(
    dec: DecisionTcaContext | None, inp: TcaCalculationInput, eff_qty: Decimal
) -> tuple[int, Decimal, int | None, int | None, datetime]:
    dec_seq = _pick("slice_index", dec)
    slice_seq = int(dec_seq) if (dec_seq is not None and dec_seq >= 1) else 1
    parent_orig = _pick_pos("parent_original_qty", dec) or eff_qty
    dec_sig = _pick("signal_ts_ns", dec) or None
    alpha_ts = (_pick("armed_ts_ns", dec) or None) or dec_sig
    decision_ts = dec_sig or positive_ns(inp.meta.signal_ts_ns)
    exec_ns = inp.last_fill_ts_ns or 0
    executed_at = datetime.fromtimestamp(exec_ns / _NS_PER_SEC, tz=UTC) if exec_ns > _MIN_EPOCH_NS else datetime.now(UTC)
    return slice_seq, parent_orig, alpha_ts, decision_ts, executed_at


def _compute_fees_and_ids(
    inp: TcaCalculationInput, order_type: str, limit_px: Decimal | None, bm: _QuoteBenchmarks, avg_fill_px: Decimal
) -> tuple[Any, str, Any, str | None, str | None, str, Decimal]:
    dec, _, ex = _ctx_parts(inp)
    eff_qty = max(inp.meta.quantity, _pick_pos("parent_original_qty", dec) or Decimal(0), _pick_pos("parent_original_qty", ex) or Decimal(0), inp.cum_qty)
    lot_cls = RoundLotPolicy.classify_lot_tier(eff_qty, bm.arrival_price)
    liq_role = _resolve_liquidity_role(inp, order_type, limit_px, bm)
    costs = compute_shadow_benchmark_fee(
        side=inp.side, cumulative_qty=inp.cum_qty, avg_fill_px=avg_fill_px,
        policy_pair=ShadowFeePolicyPair(primary_policy=inp.primary_fee_policy, shadow_policy=inp.shadow_fee_policy),
        effective_liquidity_role=LiquidityRole(str(liq_role).strip().upper()),
    )
    plan_id = _maybe_uuid(_pick_str("plan_id", dec, inp.meta, ex))
    item_id = _maybe_uuid(_pick_str("plan_item_id", dec, inp.meta) or _pick_str("item_id", ex))
    root_cid = _pick_str("parent_client_order_id", dec) or (inp.client_order_id or inp.order_id)
    return costs, liq_role, lot_cls, plan_id, item_id, root_cid, eff_qty


class OrderExecutionTcaCalculator:
    """Stateless pure domain engine decomposing execution TCA into cohesive bounded steps."""

    @staticmethod
    def compute(inp: TcaCalculationInput) -> ComputedOrderTca | None:
        """Compute full quantized 48-field TCA snapshot, or return None on non-positive fills."""
        if not inp.order_id or inp.cum_qty <= Decimal(0) or inp.cum_notional <= Decimal(0):
            return None
        dec, _, _ = _ctx_parts(inp)
        avg_fill_px = inp.cum_notional / inp.cum_qty
        order_type, limit_px, stop_px, ref_px = _resolve_order_prices_and_type(inp)
        bm = _resolve_quote_benchmarks(inp, order_type, stop_px, ref_px, avg_fill_px)
        slip = _compute_slippage_metrics(bm, avg_fill_px, is_sell_side(inp.side))
        costs, liq_role, lot_cls, plan_id, item_id, root_cid, eff_qty = _compute_fees_and_ids(
            inp, order_type, limit_px, bm, avg_fill_px
        )
        slice_seq, parent_orig, alpha_ts, decision_ts, executed_at = _resolve_lineage_timestamps_and_seq(dec, inp, eff_qty)
        venue_id = str(inp.broker or _DEFAULT_VENUE).strip().upper() or _DEFAULT_VENUE
        regime = inp.environment if inp.environment in _LIVE_ROUTING_REGIMES else "SIMULATED"
        return ComputedOrderTca(
            order_id=inp.order_id, symbol=inp.meta.symbol, side=inp.side, qty=inp.cum_qty,
            arrival_price=bm.arrival_price, fill_price=avg_fill_px, slippage_bps=slip.slippage_bps,
            executed_at=executed_at, root_client_order_id=root_cid,
            decision_ref_id=str(item_id or plan_id or root_cid), plan_id=plan_id, item_id=item_id,
            venue_id=venue_id, market=inp.market, order_type=order_type, routing_regime=regime,
            fee_profile_id=costs.broker_profile, liquidity_role=liq_role, parent_original_qty=parent_orig,
            slice_seq=slice_seq, lot_tier=lot_cls.lot_tier.value, round_lot_size=lot_cls.round_lot_size,
            alpha_decision_ts_ns=alpha_ts, decision_ts_ns=decision_ts,
            decision_bid=bm.decision_bid, decision_ask=bm.decision_ask,
            decision_mid=bm.decision_mid, decision_spread_bps=_quant_opt(bm.decision_spread_bps),
            arrival_ts_ns=bm.arrival_ts_ns, arrival_bid=bm.arrival_bid, arrival_ask=bm.arrival_ask,
            arrival_touch=bm.arrival_touch, arrival_spread_bps=_quant_opt(bm.arrival_spread_bps),
            quote_quality=bm.quote_quality, quote_age_ms=bm.quote_age_ms,
            delay_drift_bps=slip.delay_drift_bps, half_spread_bps=slip.half_spread_bps,
            price_improvement_bps=slip.price_improvement_bps, effective_spread_ratio=slip.effective_spread_ratio,
            broker_commission_usd=costs.commission_usd, min_ticket_surcharge_usd=costs.min_ticket_surcharge_usd,
            venue_liquidity_fee_usd=costs.venue_liquidity_fee_usd,
            regulatory_and_clearing_fee_usd=costs.sec_fee_usd + costs.finra_taf_usd,
            reported_total_fee_usd=costs.total_fee_usd, shadow_benchmark_fee_usd=costs.shadow_total_fee_usd,
            shadow_fee_profile_id=costs.shadow_broker_profile,
            first_fill_ts_ns=inp.first_fill_ts_ns, last_fill_ts_ns=inp.last_fill_ts_ns,
        )


__all__ = ["ComputedOrderTca", "ExistingTcaRowSnapshot", "OrderExecutionTcaCalculator", "TcaCalculationInput"]
