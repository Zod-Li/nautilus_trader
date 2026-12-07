"""Pure cache-price inspection, Rule-612 formatting, order-state normalization, and best-effort TCA helpers."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Any
from typing import List
from typing import Sequence
from typing import Tuple

from nautilus_trader.model import AggregationSource
from nautilus_trader.model import BarType
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Price
from nautilus_trader.model import PriceType
from nautilus_trader.model import Quantity
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import quantize_price_rule_612
from nautilus_trader.quant.contracts.models import rule_612_tick_size
from nautilus_trader.quant.governance.tca_context import DecisionTcaContext
from nautilus_trader.quant.governance.tca_context import OrderTcaContextRegistry
from nautilus_trader.quant.governance.tca_context import build_arrival_context_from_cache
from nautilus_trader.quant.governance.tca_context import capture_top_of_book
from nautilus_trader.quant.strategies.entry_models import InstrumentScope
from nautilus_trader.quant.strategies.entry_models import LatestCachePriceSnapshot
from nautilus_trader.quant.strategies.entry_models import LimitEntryBuildSpec
from nautilus_trader.quant.strategies.safe_exit_machine import MarketExitOrderRequest
from nautilus_trader.quant.strategies.strategy_config import _to_decimal


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class QuoteBreachContext:
    """Value bundle for fresh QuoteTick stop-breach tightening."""

    fill_px: float
    fill_ts_ns: int
    side: PlanSide
    fallback_bar_ts_ns: int = 0


@dataclass(frozen=True, slots=True)
class ExitTcaRecordInput:
    """Value bundle for best-effort market-exit TCA decision & arrival recording."""

    cid: str
    request: MarketExitOrderRequest
    qty_obj: Quantity
    ref_px: float
    plan_id: str | None
    item_id: str | None
    archetype_id: str
    now_ns: int = 0


@dataclass(frozen=True, slots=True)
class EntryTcaRecordInput:
    """Value bundle for best-effort limit-entry TCA decision & arrival recording."""

    cid: str
    order_spec: LimitEntryBuildSpec
    limit_px_obj: Price
    armed_ts_ns: int | None
    archetype_id: str
    exec_spec: ExecutionSpec
    now_ns: int = 0


def event_get(event: Any, key: str, default: Any = None) -> Any:
    """Read an attribute or mapping key cleanly from dict or Nautilus event."""
    return event.get(key, default) if isinstance(event, dict) else getattr(event, key, default)


def extract_price_float(raw_px: Any) -> float:
    """Coerce Nautilus `Price` or numeric object to float, returning `0.0` on invalid input."""
    if raw_px is None:
        return 0.0
    if hasattr(raw_px, "as_double"):
        try:
            return float(raw_px.as_double())
        except (AttributeError, TypeError, ValueError) as exc:
            logger.debug("Price as_double conversion failed: %s", exc)
    try:
        return float(raw_px)
    except Exception:
        return 0.0


def quote_reference_price(tick: Any) -> float:
    """Compute mid price when both sides are positive, otherwise max valid bid/ask."""
    bid_px = extract_price_float(getattr(tick, "bid_price", None))
    ask_px = extract_price_float(getattr(tick, "ask_price", None))
    return 0.5 * (bid_px + ask_px) if (bid_px > 0.0 and ask_px > 0.0) else max(bid_px, ask_px, 0.0)


def extract_cache_obj_ts_ns(obj: Any) -> int:
    """Return latest positive `ts_init`/`ts_event` nanosecond timestamp from cached bar/quote/trade."""
    if obj is None:
        return 0
    try:
        raw_init = int(getattr(obj, "ts_init", 0) or 0)
    except (TypeError, ValueError):
        raw_init = 0
    try:
        raw_ev = int(getattr(obj, "ts_event", 0) or 0)
    except (TypeError, ValueError):
        raw_ev = 0
    return max(0, raw_init, raw_ev)


def normalized_order_status(order: Any) -> str:
    """Normalize Nautilus enum/string order status to bare uppercase status token."""
    status_str = str(getattr(order, "status", "") or "").upper()
    return status_str.rsplit(".", 1)[-1] if "." in status_str else status_str


def sum_position_signed_qty(positions: Sequence[Any]) -> Decimal:
    """Compute signed net position quantity across Nautilus position records."""
    total = Decimal(0)
    for pos in positions:
        qty = _to_decimal(getattr(pos, "quantity", 0))
        side_str = str(getattr(pos, "side", "LONG")).upper()
        if "SHORT" in side_str:
            total -= qty
        elif "LONG" in side_str:
            total += qty
    return total


def query_cache_order_keys(cache_obj: Any, cid_or_order: Any, cid_str: str) -> Any | None:
    """Probe Nautilus `cache.order(...)` using object attribute, `ClientOrderId`, and string keys."""
    if cache_obj is None or not hasattr(cache_obj, "order"):
        return None
    for key in (getattr(cid_or_order, "client_order_id", None), ClientOrderId(cid_str), cid_str):
        if key is None:
            continue
        try:
            if (found := cache_obj.order(key)) is not None:
                return found
        except Exception:
            continue
    return None


def is_cached_order_fully_filled(cached: Any) -> bool:
    """Return True when cached order indicates zero remaining open leaves quantity."""
    if bool(getattr(cached, "is_closed", False)):
        return True
    co_qty = _to_decimal(getattr(cached, "quantity", None), "0")
    if co_qty <= Decimal(0):
        return False
    co_filled = _to_decimal(getattr(cached, "filled_qty", None), "0")
    raw_leaves = getattr(cached, "leaves_qty", None)
    co_leaves = (
        _to_decimal(raw_leaves.as_decimal() if hasattr(raw_leaves, "as_decimal") else raw_leaves, "1")
        if raw_leaves is not None
        else max(Decimal(0), co_qty - co_filled)
    )
    return co_leaves <= Decimal(0) or co_filled >= co_qty


def extract_event_price_and_ts(event: Any) -> tuple[float | None, int | None]:
    """Extract optional positive `last_px` and timestamp ns from order fill event."""
    px = extract_price_float(event_get(event, "last_px", None))
    ts_raw = event_get(event, "ts_event", None)
    ts = int((ts_raw if ts_raw is not None else event_get(event, "ts_init", None)) or 0)
    return (px if px > 0.0 else None), (ts if ts > 0 else None)


def resolve_post_submit_px_ts(live_order: Any) -> tuple[float | None, int | None]:
    """Extract optional fill avg price and timestamp ns from a live/cached order."""
    px = extract_price_float(getattr(live_order, "avg_px", None))
    ts_raw = getattr(live_order, "ts_last", None)
    ts_val = int((ts_raw if ts_raw is not None else getattr(live_order, "ts_init", 0)) or 0)
    return (px if px > 0.0 else None), (ts_val if ts_val > 0 else None)


def extract_filled_qty_for_submission(
    live_order: Any,
    target_qty: Decimal,
    open_pos_delta: Decimal,
    status_str: str,
) -> Decimal:
    """Determine immediate filled quantity after synchronous submit from order, pos delta, or status."""
    filled = _to_decimal(getattr(live_order, "filled_qty", 0), "0")
    if filled > Decimal(0):
        return filled
    if open_pos_delta > Decimal(0):
        return open_pos_delta
    return target_qty if status_str == "FILLED" else Decimal(0)


def lookup_instrument_price_meta(
    cache_obj: Any | None,
    target_inst: InstrumentId,
    default_inc: str = "0",
) -> tuple[int, Decimal | None] | None:
    """Resolve `(price_precision, positive_tick_increment)` from cache when available."""
    if cache_obj is None:
        return None
    try:
        inst = cache_obj.instrument(target_inst)
    except (AttributeError, KeyError, RuntimeError, TypeError, ValueError) as exc:
        logger.debug("Instrument price metadata lookup skipped (%s): %s", target_inst, exc)
        return None
    if inst is None:
        return None
    prec = int(getattr(inst, "price_precision", 2) or 2)
    px_inc = getattr(inst, "price_increment", None)
    if px_inc is None:
        return prec, None
    tick_dec = Decimal(str(px_inc.as_decimal())) if hasattr(px_inc, "as_decimal") else _to_decimal(px_inc, default_inc)
    return prec, (tick_dec if tick_dec > Decimal(0) else None)


def resolve_tick_size_from_cache(
    cache_obj: Any | None,
    target_inst: InstrumentId,
    fallback_ref_px: Decimal,
) -> Decimal:
    """Resolve exchange tick increment from cache or SEC Rule-612 fallback."""
    meta = lookup_instrument_price_meta(cache_obj, target_inst, "0.01")
    if meta is not None and meta[1] is not None:
        return meta[1]
    return rule_612_tick_size(fallback_ref_px)


def format_quantity_from_cache(
    cache_obj: Any | None,
    raw_qty: Decimal | float,
    target_inst: InstrumentId,
) -> Quantity:
    """Format `raw_qty` into `Quantity` using instrument `size_precision` or integral fallback."""
    dec_qty = _to_decimal(raw_qty, "1")
    if cache_obj is not None:
        try:
            inst = cache_obj.instrument(target_inst)
            if inst is not None:
                prec = int(getattr(inst, "size_precision", 0) or 0)
                if prec <= 0:
                    return Quantity.from_int(max(1, int(round(float(dec_qty)))))
                return Quantity(float(dec_qty), prec)
        except (AttributeError, KeyError, RuntimeError, TypeError, ValueError) as exc:
            logger.debug("Instrument quantity precision lookup skipped (%s): %s", target_inst, exc)
    if dec_qty == dec_qty.to_integral_value():
        return Quantity.from_int(max(1, int(dec_qty)))
    return Quantity.from_str(str(dec_qty))


def format_price_from_cache(
    cache_obj: Any | None,
    raw_price: Decimal | float,
    target_inst: InstrumentId,
) -> Price:
    """Format `raw_price` to instrument tick size or SEC Rule-612 rounding."""
    val = float(raw_price)
    val_dec = Decimal(f"{max(0.0, val):.6f}")
    if (meta := lookup_instrument_price_meta(cache_obj, target_inst, "0")) is not None:
        prec, tick_dec = meta
        if tick_dec is not None:
            return Price.from_str(f"{quantize_price_rule_612(val_dec, tick_size=tick_dec):.{prec}f}")
        return Price(round(val, prec), prec)
    q_dec = quantize_price_rule_612(val_dec)
    prec = 4 if q_dec < Decimal("1.00") else 2
    return Price.from_str(f"{q_dec:.{prec}f}")


def collect_cached_bar_types(
    cache_obj: Any | None,
    inst_id: InstrumentId,
    primary_bar_types: tuple[BarType, ...] = (),
) -> List[Any]:
    """Collect deduplicated candidate `BarType` entries for `inst_id` from config and cache."""
    candidates: List[Any] = [bt for bt in primary_bar_types if bt is not None]
    if cache_obj is not None and hasattr(cache_obj, "bar_types"):
        for agg_src in (AggregationSource.EXTERNAL, AggregationSource.INTERNAL):
            try:
                candidates.extend(cache_obj.bar_types(agg_src, instrument_id=inst_id) or ())
            except Exception:
                continue
    return list(dict.fromkeys(bt for bt in candidates if bt is not None))


def resolve_latest_bar_ts_for_quote(
    cache_obj: Any | None,
    inst_id: InstrumentId,
    primary_bar_types: tuple[BarType, ...] = (),
    fallback_ts_ns: int = 0,
) -> int:
    """Resolve maximum known bar timestamp ns as freshness anchor for quote comparison."""
    latest_ts = max(0, int(fallback_ts_ns or 0))
    if cache_obj is None or not hasattr(cache_obj, "bar"):
        return latest_ts
    for bt in collect_cached_bar_types(cache_obj, inst_id, primary_bar_types):
        try:
            lb = cache_obj.bar(bt)
        except Exception:
            continue
        if lb is not None:
            lb_ts = int(getattr(lb, "ts_event", 0) or getattr(lb, "ts_init", 0) or 0)
            latest_ts = max(latest_ts, lb_ts)
    return latest_ts


def _read_cached_quote(cache_obj: Any | None, inst_id: InstrumentId) -> Any | None:
    if cache_obj is None or not hasattr(cache_obj, "quote"):
        return None
    try:
        return cache_obj.quote(inst_id)
    except Exception:
        return None


def _read_fresh_cached_quote(
    cache_obj: Any | None,
    instrument_id: InstrumentId,
    ctx: QuoteBreachContext,
    primary_bar_types: tuple[BarType, ...],
) -> Any | None:
    qt = _read_cached_quote(cache_obj, instrument_id)
    if qt is None:
        return None
    qt_ts = int(getattr(qt, "ts_event", 0) or getattr(qt, "ts_init", 0) or 0)
    anchor_ts = int(ctx.fill_ts_ns or 0) or resolve_latest_bar_ts_for_quote(
        cache_obj, instrument_id, primary_bar_types, ctx.fallback_bar_ts_ns
    )
    return qt if (min(qt_ts, anchor_ts) > 0 and qt_ts >= anchor_ts) else None


def check_fresh_quote_breach_from_cache(
    cache_obj: Any | None,
    instrument_id: InstrumentId,
    ctx: QuoteBreachContext,
    primary_bar_types: tuple[BarType, ...] = (),
) -> float:
    """Tighten `ctx.fill_px` only against strictly fresh live QuoteTick (`qt_ts >= anchor_ts`)."""
    eff_market_px = float(ctx.fill_px)
    qt = _read_fresh_cached_quote(cache_obj, instrument_id, ctx, primary_bar_types)
    if qt is None:
        return eff_market_px
    is_long = ctx.side == PlanSide.LONG
    live_px = extract_price_float(getattr(qt, "bid_price" if is_long else "ask_price", None))
    if live_px <= 0.0:
        return eff_market_px
    return min(eff_market_px, live_px) if is_long else max(eff_market_px, live_px)


def _read_cache_bar_candidate(
    cache_obj: Any, bar_type: BarType, target_inst: InstrumentId, scope: InstrumentScope
) -> tuple[float, int] | None:
    try:
        cb = cache_obj.bar(bar_type)
    except Exception:
        return None
    if cb is None:
        return None
    cb_bt = getattr(cb, "bar_type", None)
    cb_inst = getattr(cb_bt, "instrument_id", None) if cb_bt is not None else None
    if (cb_inst is not None and str(cb_inst) != str(target_inst)) or (
        cb_inst is None and scope is not InstrumentScope.PRIMARY
    ):
        return None
    bar_close = extract_price_float(getattr(cb, "close", None))
    return (bar_close, extract_cache_obj_ts_ns(cb)) if bar_close > 0.0 else None


def _is_fresher_cache_bar(best_close: float, best_ts: int, best_exec: bool, cand: tuple[float, int, bool]) -> bool:
    return best_close <= 0.0 or cand[1] > best_ts or (cand[1] == best_ts and cand[2] and not best_exec)


def _snapshot_cache_bars(
    cache_obj: Any,
    target_inst: InstrumentId,
    bar_pair: tuple[BarType, BarType | None],
    scope: InstrumentScope,
) -> tuple[float, int, bool]:
    if cache_obj is None or not hasattr(cache_obj, "bar"):
        return 0.0, 0, False
    primary_bt, exec_bt = bar_pair
    candidates: List[Tuple[BarType, bool]] = [(primary_bt, False)]
    if exec_bt is not None and exec_bt != primary_bt:
        candidates.append((exec_bt, True))
    best_close, best_ts, best_exec = 0.0, 0, False
    for bt, is_exec in candidates:
        parsed = _read_cache_bar_candidate(cache_obj, bt, target_inst, scope)
        if parsed is not None and _is_fresher_cache_bar(best_close, best_ts, best_exec, (parsed[0], parsed[1], is_exec)):
            best_close, best_ts, best_exec = parsed[0], parsed[1], is_exec
    return best_close, best_ts, best_exec


def _snapshot_cache_quote(cache_obj: Any, target_inst: InstrumentId, plan_side: PlanSide) -> tuple[float, float, int, float]:
    bid, ask, qts, pref_px = 0.0, 0.0, 0, 0.0
    if hasattr(cache_obj, "quote"):
        try:
            qt = cache_obj.quote(target_inst)
        except Exception:
            qt = None
        if qt is not None:
            qts = extract_cache_obj_ts_ns(qt)
            bid = extract_price_float(getattr(qt, "bid_price", None))
            ask = extract_price_float(getattr(qt, "ask_price", None))
    if hasattr(cache_obj, "price"):
        pref_pt = PriceType.BID if plan_side == PlanSide.LONG else PriceType.ASK
        try:
            pref_px = max(0.0, extract_price_float(cache_obj.price(target_inst, pref_pt)))
        except Exception:
            pref_px = 0.0
    return bid, ask, qts, pref_px


def _snapshot_cache_trade(cache_obj: Any, target_inst: InstrumentId) -> tuple[float, int]:
    trade_px, trade_ts = 0.0, 0
    for attr in ("trade_tick", "trade"):
        fn = getattr(cache_obj, attr, None)
        if not callable(fn):
            continue
        try:
            tt = fn(target_inst)
        except Exception:
            tt = None
        if tt is not None:
            trade_ts = extract_cache_obj_ts_ns(tt)
            break
    if hasattr(cache_obj, "price"):
        try:
            trade_px = max(0.0, extract_price_float(cache_obj.price(target_inst, PriceType.LAST)))
        except Exception:
            trade_px = 0.0
    return trade_px, trade_ts


def snapshot_cache_prices_from_cache(
    cache_obj: Any | None,
    target_inst: InstrumentId,
    bar_pair: tuple[BarType, BarType | None],
    scope: InstrumentScope,
    plan_side: PlanSide,
) -> LatestCachePriceSnapshot:
    """Read latest bar, quote, and trade tick price snapshot from `cache_obj`."""
    if cache_obj is None:
        return LatestCachePriceSnapshot()
    bc, bts, bex = _snapshot_cache_bars(cache_obj, target_inst, bar_pair, scope)
    bid, ask, qts, pref = _snapshot_cache_quote(cache_obj, target_inst, plan_side)
    lpx, tts = _snapshot_cache_trade(cache_obj, target_inst)
    return LatestCachePriceSnapshot(bc, bts, bex, bid, ask, qts, pref, lpx, tts)


def _extract_tob_fields(snap: Any) -> tuple[Any, Any, Any, Any, Any]:
    if snap is None:
        return (None, None, None, None, None)
    return (snap.bid_px, snap.ask_px, snap.mid_px, snap.spread_bps, snap.quote_ts_ns)


def record_exit_tca(tca_reg: OrderTcaContextRegistry | None, cache_obj: Any, ctx: ExitTcaRecordInput) -> None:
    """Best-effort TCA decision & arrival recording for market exit orders."""
    if tca_reg is None:
        return
    try:
        snap = capture_top_of_book(cache_obj, ctx.request.instrument_id, now_ns=ctx.now_ns)
        qty_dec = ctx.qty_obj.as_decimal() if hasattr(ctx.qty_obj, "as_decimal") else _to_decimal(ctx.qty_obj, "0")
        ref_dec = Decimal(f"{ctx.ref_px:.6f}") if ctx.ref_px > 0.0 else None
        bid, ask, mid, sp_bps, q_ts = _extract_tob_fields(snap)
        tca_reg.record_decision(
            ctx.cid,
            DecisionTcaContext(
                signal_ts_ns=ctx.now_ns if ctx.now_ns > 0 else None,
                decision_bid=bid, decision_ask=ask, decision_mid=mid,
                decision_spread_bps=sp_bps, decision_quote_ts_ns=q_ts, reference_price=ref_dec,
                intent="EXIT", plan_id=str(ctx.plan_id) if ctx.plan_id else None,
                plan_item_id=str(ctx.item_id) if ctx.item_id else None,
                archetype_id=ctx.archetype_id, parent_original_qty=qty_dec, order_type="MARKET",
            ),
        )
        tca_reg.record_arrival(
            ctx.cid,
            build_arrival_context_from_cache(cache_obj, ctx.request.instrument_id, now_ns=ctx.now_ns, side=ctx.request.order_side, order_type="MARKET"),
        )
    except Exception as exc:
        logger.warning("Best-effort exit TCA recording failed for %s (%s): %s", ctx.request.instrument_id, ctx.cid, exc)


def _build_entry_decision_tca(
    ctx: EntryTcaRecordInput,
    snap: Any,
    limit_dec: Decimal,
    eff_sig_ts: int | None,
) -> DecisionTcaContext:
    params = ctx.order_spec.exec_algorithm_params or {}
    ref_f = float(params.get("reference_price") or 0.0)
    bid, ask, mid, sp_bps, q_ts = _extract_tob_fields(snap)
    return DecisionTcaContext(
        signal_ts_ns=eff_sig_ts, armed_ts_ns=ctx.armed_ts_ns,
        decision_bid=bid, decision_ask=ask, decision_mid=mid, decision_spread_bps=sp_bps, decision_quote_ts_ns=q_ts,
        reference_price=Decimal(f"{ref_f:.6f}") if ref_f > 0.0 else None, intent="ENTRY",
        plan_id=str(params.get("plan_id") or "") or None, plan_item_id=str(params.get("item_id") or "") or None,
        archetype_id=ctx.archetype_id, exec_algorithm=ctx.exec_spec.exec_algorithm.value,
        trigger_policy=ctx.exec_spec.trigger_policy.value, parent_original_qty=ctx.order_spec.quantity,
        order_type="LIMIT", limit_price=limit_dec,
    )


def record_entry_tca(tca_reg: OrderTcaContextRegistry | None, cache_obj: Any, ctx: EntryTcaRecordInput) -> None:
    """Best-effort TCA decision & arrival recording for collared limit entry orders."""
    if tca_reg is None:
        return
    try:
        spec = ctx.order_spec
        snap = capture_top_of_book(cache_obj, spec.instrument_id, now_ns=ctx.now_ns)
        sig_ts = int(spec.exec_algorithm_params.get("signal_ts_ns", 0)) if spec.exec_algorithm_params else 0
        eff_sig_ts = sig_ts or ctx.now_ns or None
        limit_dec = ctx.limit_px_obj.as_decimal() if hasattr(ctx.limit_px_obj, "as_decimal") else Decimal(str(ctx.limit_px_obj))
        tca_reg.record_decision(ctx.cid, _build_entry_decision_tca(ctx, snap, limit_dec, eff_sig_ts))
        if spec.exec_algorithm_id is None:
            arr_ts = ctx.now_ns if ctx.now_ns else (sig_ts or 0)
            tca_reg.record_arrival(
                ctx.cid,
                build_arrival_context_from_cache(cache_obj, spec.instrument_id, now_ns=arr_ts, side=spec.order_side, order_type="LIMIT", limit_price=limit_dec),
            )
    except Exception as exc:
        logger.warning("Best-effort entry TCA recording failed for %s (%s): %s", ctx.order_spec.instrument_id, ctx.cid, exc)
