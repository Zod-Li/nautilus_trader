"""
Zero-latency in-memory L1 TCA context capture (`Decision`, `Arrival`, `Stop` trigger).

Strictly reads local `cache.quote(instrument_id)` top-of-book quotes already delivered
by the market-data stream — zero synchronous REST/HTTP lookups on the hot path.
"""

from __future__ import annotations

import math
import threading
from collections import OrderedDict
from dataclasses import dataclass
from dataclasses import replace
from decimal import Decimal
from typing import Any


BPS_MULTIPLIER = Decimal(10000)
DEFAULT_TCA_REGISTRY_CAPACITY = 16384


def _safe_decimal(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        if hasattr(val, "as_decimal"):
            dec = val.as_decimal()
            if not isinstance(dec, Decimal):
                dec = Decimal(str(dec))
            return dec if dec.is_finite() else None
        if hasattr(val, "as_double"):
            num = float(val.as_double())
            if not math.isfinite(num):
                return None
            dec = Decimal(str(num))
            return dec if dec.is_finite() else None
        text = str(val).strip()
        if not text:
            return None
        dec = Decimal(text)
        return dec if dec.is_finite() else None
    except Exception:
        return None


@dataclass(frozen=True)
class QuoteSnapshot:
    """Validated L1 NBBO snapshot captured purely from local cache."""

    bid_px: Decimal
    ask_px: Decimal
    mid_px: Decimal
    spread_bps: Decimal
    quote_ts_ns: int
    bid_size: Decimal | None = None
    ask_size: Decimal | None = None


def capture_top_of_book(
    cache: Any,
    instrument_id: Any,
    *,
    now_ns: int = 0,
) -> QuoteSnapshot | None:
    """
    Reads `cache.quote(instrument_id)` with zero network I/O.

    NOTE: Nautilus PyO3 `PyCache` exposes `.quote(instrument_id)`, NOT `.quote_tick()`.
    Returns `None` if no valid two-sided quote is available in cache.
    """
    if cache is None or instrument_id is None:
        return None
    quote_fn = getattr(cache, "quote", None)
    if not callable(quote_fn):
        return None
    try:
        quote = quote_fn(instrument_id)
    except Exception:
        return None
    if quote is None:
        return None

    try:
        bid = _safe_decimal(getattr(quote, "bid_price", None))
        ask = _safe_decimal(getattr(quote, "ask_price", None))
        if bid is None or ask is None or bid <= Decimal(0) or ask <= Decimal(0) or ask < bid:
            return None

        mid = (bid + ask) / Decimal(2)
        if not mid.is_finite() or mid <= Decimal(0):
            return None
        spread_bps = ((ask - bid) / mid) * BPS_MULTIPLIER
        if not spread_bps.is_finite():
            return None

        raw_ts = getattr(quote, "ts_event", None)
        if raw_ts is None:
            raw_ts = getattr(quote, "ts_init", None)
        try:
            quote_ts_ns = int(raw_ts) if raw_ts is not None else int(now_ns or 0)
        except Exception:
            quote_ts_ns = int(now_ns or 0)

        bid_size = _safe_decimal(getattr(quote, "bid_size", None))
        ask_size = _safe_decimal(getattr(quote, "ask_size", None))
    except Exception:
        return None

    return QuoteSnapshot(
        bid_px=bid,
        ask_px=ask,
        mid_px=mid,
        spread_bps=spread_bps,
        quote_ts_ns=quote_ts_ns,
        bid_size=bid_size,
        ask_size=ask_size,
    )


@dataclass(frozen=True)
class DecisionTcaContext:
    """Decision-anchor metadata captured at signal evaluation / order generation time."""

    signal_ts_ns: int | None = None
    armed_ts_ns: int | None = None
    decision_bid: Decimal | None = None
    decision_ask: Decimal | None = None
    decision_mid: Decimal | None = None
    decision_spread_bps: Decimal | None = None
    decision_quote_ts_ns: int | None = None
    reference_price: Decimal | None = None
    intent: str = ""
    plan_id: str | None = None
    plan_item_id: str | None = None
    archetype_id: str | None = None
    exec_algorithm: str | None = None
    trigger_policy: str | None = None
    parent_original_qty: Decimal | None = None
    stop_trigger_price: Decimal | None = None
    order_type: str | None = None
    limit_price: Decimal | None = None
    parent_client_order_id: str | None = None
    slice_index: int | None = None


@dataclass(frozen=True)
class ArrivalTcaContext:
    """Arrival-anchor metadata captured at the instant an order is submitted to execution."""

    arrival_ts_ns: int | None = None
    arrival_bid: Decimal | None = None
    arrival_ask: Decimal | None = None
    arrival_mid: Decimal | None = None
    arrival_spread_bps: Decimal | None = None
    arrival_quote_ts_ns: int | None = None
    order_type: str | None = None
    limit_price: Decimal | None = None
    effective_liquidity_role: str | None = None


@dataclass(frozen=True)
class OrderTcaRecord:
    """Merged Decision + Arrival context for a single `client_order_id`."""

    client_order_id: str
    decision: DecisionTcaContext = DecisionTcaContext()
    arrival: ArrivalTcaContext = ArrivalTcaContext()


class OrderTcaContextRegistry:
    """Thread-safe bounded in-memory TCA context registry keyed by `client_order_id`."""

    def __init__(self, max_entries: int = DEFAULT_TCA_REGISTRY_CAPACITY) -> None:
        self._max_entries = max(256, int(max_entries))
        self._lock = threading.Lock()
        self._records: OrderedDict[str, OrderTcaRecord] = OrderedDict()

    def _evict_if_needed(self) -> None:
        while len(self._records) > self._max_entries:
            self._records.popitem(last=False)

    def record_decision(self, client_order_id: str, ctx: DecisionTcaContext) -> None:
        cid = str(client_order_id or "").strip()
        if not cid:
            return
        with self._lock:
            existing = self._records.get(cid)
            if existing is None:
                self._records[cid] = OrderTcaRecord(client_order_id=cid, decision=ctx)
            else:
                # Preserve non-None prior fields if incremental enrichment happens.
                merged = DecisionTcaContext(
                    signal_ts_ns=ctx.signal_ts_ns if ctx.signal_ts_ns is not None else existing.decision.signal_ts_ns,
                    armed_ts_ns=ctx.armed_ts_ns if ctx.armed_ts_ns is not None else existing.decision.armed_ts_ns,
                    decision_bid=ctx.decision_bid if ctx.decision_bid is not None else existing.decision.decision_bid,
                    decision_ask=ctx.decision_ask if ctx.decision_ask is not None else existing.decision.decision_ask,
                    decision_mid=ctx.decision_mid if ctx.decision_mid is not None else existing.decision.decision_mid,
                    decision_spread_bps=(
                        ctx.decision_spread_bps
                        if ctx.decision_spread_bps is not None
                        else existing.decision.decision_spread_bps
                    ),
                    decision_quote_ts_ns=(
                        ctx.decision_quote_ts_ns
                        if ctx.decision_quote_ts_ns is not None
                        else existing.decision.decision_quote_ts_ns
                    ),
                    reference_price=(
                        ctx.reference_price if ctx.reference_price is not None else existing.decision.reference_price
                    ),
                    intent=ctx.intent or existing.decision.intent,
                    plan_id=ctx.plan_id or existing.decision.plan_id,
                    plan_item_id=ctx.plan_item_id or existing.decision.plan_item_id,
                    archetype_id=ctx.archetype_id or existing.decision.archetype_id,
                    exec_algorithm=ctx.exec_algorithm or existing.decision.exec_algorithm,
                    trigger_policy=ctx.trigger_policy or existing.decision.trigger_policy,
                    parent_original_qty=(
                        ctx.parent_original_qty
                        if ctx.parent_original_qty is not None
                        else existing.decision.parent_original_qty
                    ),
                    stop_trigger_price=(
                        ctx.stop_trigger_price
                        if ctx.stop_trigger_price is not None
                        else existing.decision.stop_trigger_price
                    ),
                    order_type=ctx.order_type or existing.decision.order_type,
                    limit_price=ctx.limit_price if ctx.limit_price is not None else existing.decision.limit_price,
                    parent_client_order_id=(
                        ctx.parent_client_order_id or existing.decision.parent_client_order_id
                    ),
                    slice_index=ctx.slice_index if ctx.slice_index is not None else existing.decision.slice_index,
                )
                self._records[cid] = OrderTcaRecord(
                    client_order_id=cid,
                    decision=merged,
                    arrival=existing.arrival,
                )
            self._records.move_to_end(cid)
            self._evict_if_needed()

    def record_arrival(self, client_order_id: str, ctx: ArrivalTcaContext) -> None:
        cid = str(client_order_id or "").strip()
        if not cid:
            return
        with self._lock:
            existing = self._records.get(cid)
            if existing is None:
                self._records[cid] = OrderTcaRecord(client_order_id=cid, arrival=ctx)
            else:
                merged = ArrivalTcaContext(
                    arrival_ts_ns=ctx.arrival_ts_ns if ctx.arrival_ts_ns is not None else existing.arrival.arrival_ts_ns,
                    arrival_bid=ctx.arrival_bid if ctx.arrival_bid is not None else existing.arrival.arrival_bid,
                    arrival_ask=ctx.arrival_ask if ctx.arrival_ask is not None else existing.arrival.arrival_ask,
                    arrival_mid=ctx.arrival_mid if ctx.arrival_mid is not None else existing.arrival.arrival_mid,
                    arrival_spread_bps=(
                        ctx.arrival_spread_bps
                        if ctx.arrival_spread_bps is not None
                        else existing.arrival.arrival_spread_bps
                    ),
                    arrival_quote_ts_ns=(
                        ctx.arrival_quote_ts_ns
                        if ctx.arrival_quote_ts_ns is not None
                        else existing.arrival.arrival_quote_ts_ns
                    ),
                    order_type=ctx.order_type or existing.arrival.order_type,
                    limit_price=ctx.limit_price if ctx.limit_price is not None else existing.arrival.limit_price,
                    effective_liquidity_role=(
                        ctx.effective_liquidity_role or existing.arrival.effective_liquidity_role
                    ),
                )
                self._records[cid] = OrderTcaRecord(
                    client_order_id=cid,
                    decision=existing.decision,
                    arrival=merged,
                )
            self._records.move_to_end(cid)
            self._evict_if_needed()

    def propagate_parent_to_child(
        self,
        parent_cid: str,
        child_cid: str,
        *,
        slice_index: int | None = None,
        arrival_ctx: ArrivalTcaContext | None = None,
        child_limit_price: Decimal | None = None,
        child_order_type: str | None = None,
        parent_original_qty: Decimal | None = None,
    ) -> None:
        p_cid = str(parent_cid or "").strip()
        c_cid = str(child_cid or "").strip()
        if not c_cid:
            return
        with self._lock:
            parent_rec = self._records.get(p_cid) if p_cid else None
            base_dec = parent_rec.decision if parent_rec is not None else DecisionTcaContext()
            eff_orig_qty = (
                parent_original_qty
                if parent_original_qty is not None
                else base_dec.parent_original_qty
            )
            child_dec = replace(
                base_dec,
                parent_client_order_id=p_cid or base_dec.parent_client_order_id,
                slice_index=slice_index if slice_index is not None else base_dec.slice_index,
                limit_price=child_limit_price if child_limit_price is not None else base_dec.limit_price,
                order_type=child_order_type or base_dec.order_type,
                parent_original_qty=eff_orig_qty,
            )
            existing_child = self._records.get(c_cid)
            eff_arrival = (
                arrival_ctx
                if arrival_ctx is not None
                else (existing_child.arrival if existing_child is not None else ArrivalTcaContext())
            )
            self._records[c_cid] = OrderTcaRecord(
                client_order_id=c_cid,
                decision=child_dec,
                arrival=eff_arrival,
            )
            self._records.move_to_end(c_cid)
            self._evict_if_needed()

    def update_stop_trigger_price(self, client_order_id: str, new_trigger_px: Decimal) -> None:
        cid = str(client_order_id or "").strip()
        if not cid:
            return
        with self._lock:
            existing = self._records.get(cid)
            if existing is None:
                self._records[cid] = OrderTcaRecord(
                    client_order_id=cid,
                    decision=DecisionTcaContext(stop_trigger_price=new_trigger_px),
                )
            else:
                self._records[cid] = OrderTcaRecord(
                    client_order_id=cid,
                    decision=replace(existing.decision, stop_trigger_price=new_trigger_px),
                    arrival=existing.arrival,
                )
            self._records.move_to_end(cid)
            self._evict_if_needed()

    def get(self, client_order_id: str) -> OrderTcaRecord | None:
        cid = str(client_order_id or "").strip()
        if not cid:
            return None
        with self._lock:
            return self._records.get(cid)

    def clear(self) -> None:
        with self._lock:
            self._records.clear()


def _arrival_quote_context(
    snap: QuoteSnapshot | None,
    limit_price: Decimal | None,
    declared_liquidity_side: str | None,
) -> Any:
    from quant_kernel.contracts import ArrivalQuoteContext

    lim_px = limit_price if (limit_price is not None and limit_price > Decimal(0)) else None
    return ArrivalQuoteContext(
        limit_price=lim_px,
        arrival_bid=snap.bid_px if snap is not None else None,
        arrival_ask=snap.ask_px if snap is not None else None,
        declared_liquidity_side=declared_liquidity_side,
    )


def build_arrival_context_from_cache(
    cache: Any,
    instrument_id: Any,
    *,
    now_ns: int,
    side: Any,
    order_type: str,
    limit_price: Decimal | None = None,
    declared_liquidity_side: str | None = None,
) -> ArrivalTcaContext:
    """Captures top-of-book arrival quote from local cache and computes effective liquidity role."""
    from quant_kernel.contracts import classify_effective_liquidity_role

    snap = capture_top_of_book(cache, instrument_id, now_ns=now_ns)
    role = classify_effective_liquidity_role(
        order_type=order_type,
        side=side,
        arrival=_arrival_quote_context(snap, limit_price, declared_liquidity_side),
    ).value
    return ArrivalTcaContext(
        arrival_ts_ns=now_ns if now_ns > 0 else (snap.quote_ts_ns if snap is not None else None),
        arrival_bid=snap.bid_px if snap is not None else None,
        arrival_ask=snap.ask_px if snap is not None else None,
        arrival_mid=snap.mid_px if snap is not None else None,
        arrival_spread_bps=snap.spread_bps if snap is not None else None,
        arrival_quote_ts_ns=snap.quote_ts_ns if snap is not None else None,
        order_type=order_type,
        limit_price=limit_price,
        effective_liquidity_role=role,
    )
