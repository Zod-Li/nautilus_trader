"""Single-source strict-freshness market price resolution for `CollaredTwapExecAlgorithm`."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Any

from nautilus_trader.model import AggregationSource
from nautilus_trader.model import OrderSide
from nautilus_trader.model import PriceType


class PricePurpose(StrEnum):
    """Pricing context distinguishing limit-collar anchor vs adverse-drop bid protection."""

    LIMIT_COLLAR = "LIMIT_COLLAR"
    ADVERSE_DROP_GUARD = "ADVERSE_DROP_GUARD"


@dataclass(frozen=True, slots=True)
class PriceProbeRequest:
    """Parameters for strict-freshness cache price resolution."""

    cache: Any
    instrument_id: Any
    side: Any
    now_ns: int
    max_age_ns: int
    purpose: PricePurpose = PricePurpose.LIMIT_COLLAR


def _to_dec(val: Any) -> Decimal:
    if val is None:
        return Decimal(0)
    try:
        return Decimal(str(val.as_double() if hasattr(val, "as_double") else val))
    except Exception:
        return Decimal(0)


def _is_buy(side: Any) -> bool:
    return side == OrderSide.BUY or str(side).strip().upper().endswith("BUY")


def event_timestamp_ns(obj: Any) -> int:
    """Return conservative event timestamp (`min(ts_event, ts_init)` when both positive, else positive one)."""
    if obj is None:
        return 0
    ev = int(getattr(obj, "ts_event", 0) or 0)
    init = int(getattr(obj, "ts_init", 0) or 0)
    if ev > 0 and init > 0:
        return min(ev, init)
    return ev if ev > 0 else (max(0, init))


def is_fresh_ns(ts_ns: int, now_ns: int, max_age_ns: int) -> bool:
    """Return True iff `now_ns > 0`, `ts_ns > 0`, and `0 <= (now_ns - ts_ns) <= max_age_ns`."""
    if now_ns <= 0 or ts_ns <= 0 or max_age_ns < 0:
        return False
    age = now_ns - ts_ns
    return 0 <= age <= max_age_ns


def _select_quote_price(bid: Decimal, ask: Decimal, is_buy: bool, purpose: PricePurpose) -> Decimal | None:
    if purpose is PricePurpose.ADVERSE_DROP_GUARD and is_buy:
        return bid if bid > Decimal(0) else None
    if bid > Decimal(0) and ask > Decimal(0):
        return (bid + ask) / Decimal(2)
    primary, alt = (ask, bid) if is_buy else (bid, ask)
    return primary if primary > Decimal(0) else (alt if alt > Decimal(0) else None)


def _resolve_quote_price(req: PriceProbeRequest) -> Decimal | None:
    try:
        quote = req.cache.quote(req.instrument_id)
    except Exception:
        return None
    if quote is None or not is_fresh_ns(event_timestamp_ns(quote), req.now_ns, req.max_age_ns):
        return None
    bid = _to_dec(getattr(quote, "bid_price", None))
    ask = _to_dec(getattr(quote, "ask_price", None))
    return _select_quote_price(bid, ask, _is_buy(req.side), req.purpose)


def _resolve_trade_price(req: PriceProbeRequest) -> Decimal | None:
    try:
        trade = req.cache.trade(req.instrument_id)
    except Exception:
        return None
    if trade is None or not is_fresh_ns(event_timestamp_ns(trade), req.now_ns, req.max_age_ns):
        return None
    px = _to_dec(getattr(trade, "price", None))
    return px if px > Decimal(0) else None


def _collect_bar_types(cache: Any, instrument_id: Any) -> list[Any]:
    out: list[Any] = []
    for agg_src in (AggregationSource.EXTERNAL, AggregationSource.INTERNAL):
        try:
            found = cache.bar_types(agg_src, instrument_id=instrument_id, price_type=PriceType.LAST)
            if not found:
                found = cache.bar_types(agg_src, instrument_id=instrument_id)
            if found:
                out.extend(found)
        except Exception:
            continue
    return out


def _resolve_bar_price(req: PriceProbeRequest) -> Decimal | None:
    latest_bar: Any = None
    latest_ts = 0
    for bt in _collect_bar_types(req.cache, req.instrument_id):
        try:
            bar = req.cache.bar(bt)
        except Exception:
            bar = None
        if bar is None:
            continue
        b_ts = event_timestamp_ns(bar)
        if is_fresh_ns(b_ts, req.now_ns, req.max_age_ns) and b_ts >= latest_ts:
            latest_ts = b_ts
            latest_bar = bar
    if latest_bar is None:
        return None
    close_px = _to_dec(getattr(latest_bar, "close", None))
    return close_px if close_px > Decimal(0) else None


def resolve_fresh_market_price(req: PriceProbeRequest) -> Decimal | None:
    """Resolve strictly fresh market price across quote -> trade -> bar (Fail-Closed `None` if all stale)."""
    if req.cache is None or req.now_ns <= 0:
        return None
    if (q_px := _resolve_quote_price(req)) is not None:
        return q_px
    if (t_px := _resolve_trade_price(req)) is not None:
        return t_px
    return _resolve_bar_price(req)
