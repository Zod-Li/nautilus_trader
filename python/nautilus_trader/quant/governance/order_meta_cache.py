"""Strongly typed, bounded, thread-safe order metadata and cumulative fill cache."""

from __future__ import annotations

import logging
import threading
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import replace
from decimal import Decimal
from decimal import InvalidOperation
from typing import Any

from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import OrderAccepted
from nautilus_trader.model import OrderInitialized
from nautilus_trader.model import OrderSubmitted
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoDict


logger = logging.getLogger(__name__)

TERMINAL_ORDER_STATUSES: frozenset[str] = frozenset({"FILLED", "CANCELED", "REJECTED", "EXPIRED", "DENIED"})
EXPLICIT_EXIT_INTENTS: frozenset[str] = frozenset({"EXIT", "FLATTEN", "CLOSE"})
_PROTECTIVE_STOP_TOKENS: tuple[str, ...] = ("STOP", "STOP_MARKET", "STOP_LIMIT")
_TRIGGERED_STOP_LIMIT_STATUSES: frozenset[str] = frozenset({"TRIGGERED", "STOPPED", "PARTIALLY_FILLED"})
_NON_WORKING_STOP_STATUSES: frozenset[str] = frozenset({"HELD", "PENDING_CANCEL"}) | TERMINAL_ORDER_STATUSES
_STOP_TAG_TOKENS: frozenset[str] = frozenset({"PROTECTIVE_STOP", "STOP_LOSS", "EXIT"})
_RECONCILIATION_TAG: str = "RECONCILIATION"


def to_decimal(value: Any, default: str = "0") -> Decimal:
    """Convert `value` (including `'100.5 USD'` strings) into a finite `Decimal`."""
    if value is None:
        return Decimal(default)
    if isinstance(value, Decimal):
        return value if value.is_finite() else Decimal(default)
    text = str(value).strip()
    if not text:
        return Decimal(default)
    token = text.split()[0]
    try:
        parsed = Decimal(token)
        return parsed if parsed.is_finite() else Decimal(default)
    except (InvalidOperation, ValueError):
        return Decimal(default)


def normalize_symbol(raw_symbol_or_instrument: Any) -> str:
    """Normalize an instrument ID or raw ticker into an uppercase base symbol."""
    text = str(raw_symbol_or_instrument or "").strip().upper()
    if not text:
        return ""
    return text.split(".", 1)[0].strip() if "." in text else text


def normalize_side_str(raw_side: Any) -> str:
    """Normalize Nautilus or broker order side representation to BUY/SELL/FLAT."""
    text = str(raw_side or "").strip().upper()
    if "." in text:
        text = text.rsplit(".", 1)[-1]
    if "BUY" in text or "LONG" in text:
        return "BUY"
    if "SELL" in text or "SHORT" in text:
        return "SELL"
    if "FLAT" in text:
        return "FLAT"
    return text or "BUY"


def normalize_order_type_str(raw_type: Any) -> str:
    """Normalize Nautilus or broker order type representation to uppercase string."""
    text = str(raw_type or "MARKET").strip().upper()
    if "." in text:
        text = text.rsplit(".", 1)[-1]
    return text or "MARKET"


def is_protective_stop_order_type(order_type_str: str) -> bool:
    """Return True when `order_type_str` denotes a hard stop order type (never trailing_stop)."""
    normalized = str(order_type_str or "").upper()
    if not normalized or "TRAILING" in normalized:
        return False
    return any(token in normalized for token in _PROTECTIVE_STOP_TOKENS)


def positive_ns(value: Any) -> int | None:
    """Return strictly positive nanosecond integer timestamp, or None."""
    if value is None or isinstance(value, bool):
        return None
    try:
        iv = int(value)
        return iv if iv > 0 else None
    except (TypeError, ValueError):
        return None


def _opt_decimal(raw: Any) -> Decimal | None:
    return to_decimal(raw, "0") if raw is not None else None


def _first_positive_ns(obj: Any) -> int | None:
    init_ns = positive_ns(getattr(obj, "ts_init", None))
    return init_ns if init_ns is not None else positive_ns(getattr(obj, "ts_event", None))


def _exec_param_text(exec_params: Any, *keys: str) -> str:
    if not isinstance(exec_params, Mapping):
        return ""
    for key in keys:
        text = str(exec_params.get(key) or "").strip()
        if text:
            return text
    return ""


def _exec_mapping_decimal(exec_params: Any, key: str) -> Decimal | None:
    if not isinstance(exec_params, Mapping):
        return None
    return _opt_decimal(exec_params.get(key))


def _extract_plan_ids(
    exec_params: Any, prev: OrderMetadataSnapshot | None
) -> tuple[str | None, str | None]:
    prev_pid = (prev.plan_id or "").strip() if prev is not None else ""
    prev_iid = (prev.plan_item_id or "").strip() if prev is not None else ""
    plan_id = _exec_param_text(exec_params, "plan_id") or prev_pid or None
    plan_item_id = _exec_param_text(exec_params, "plan_item_id", "item_id") or prev_iid or None
    return plan_id, plan_item_id


def has_reconciliation_tag(obj: Any) -> bool:
    """Return True when `obj.tags` contains Nautilus's synthetic `RECONCILIATION` order tag."""
    tags_raw = getattr(obj, "tags", None)
    if not tags_raw:
        return False
    if isinstance(tags_raw, str):
        return tags_raw.strip().upper() == _RECONCILIATION_TAG
    return any(str(tag).strip().upper() == _RECONCILIATION_TAG for tag in tags_raw)


def is_synthetic_reconciliation_event(event: object, cache: object | None = None) -> bool:
    """Return True when `event` (or its cached Nautilus `Order`) is tagged `RECONCILIATION`."""
    if has_reconciliation_tag(event):
        return True
    order_fn = getattr(cache, "order", None) if cache is not None else None
    if not callable(order_fn):
        return False
    cid = str(getattr(event, "client_order_id", "") or "").strip()
    if not cid:
        return False
    try:
        return has_reconciliation_tag(order_fn(ClientOrderId(cid)))
    except (AttributeError, KeyError, RuntimeError, TypeError, ValueError):
        return False


def _extract_order_intent(order: Any, exec_params: Any) -> str:
    intent = _exec_param_text(exec_params, "intent", "action").upper()
    if intent:
        return intent
    tags_raw = getattr(order, "tags", None) or []
    tags_upper = {str(tag).strip().upper() for tag in tags_raw}
    if tags_upper & _STOP_TAG_TOKENS:
        return "PROTECTIVE_STOP"
    return "ENTRY" if "ENTRY" in tags_upper else ""


def _extract_order_status(order: Any) -> str:
    raw = (
        order.status_string()
        if callable(getattr(order, "status_string", None))
        else getattr(order, "status", None)
    )
    if raw is None or not str(raw).strip():
        return ""
    return str(raw).rsplit(".", 1)[-1].strip().upper()


def _coalesce_stale_decimal(
    stale: bool, prev_val: Decimal | None, cur_val: Decimal | None
) -> Decimal | None:
    return prev_val if (stale and prev_val is not None) else cur_val


def _pick_stale_qty(stale: bool, prev: OrderMetadataSnapshot | None, qty: Decimal) -> Decimal:
    if stale and prev is not None and prev.quantity > Decimal(0):
        return prev.quantity
    return qty


def _pick_stale_status(stale: bool, order_status: str, prev_status: str) -> str:
    if stale:
        return prev_status or order_status or "INITIALIZED"
    return order_status or prev_status or "INITIALIZED"


def _resolve_stale_order_fields(
    order: Any, prev: OrderMetadataSnapshot | None
) -> tuple[str, Decimal, Decimal | None, Decimal | None, str]:
    order_vid = str(getattr(order, "venue_order_id", "") or "")
    prev_vid = prev.venue_order_id if prev is not None else ""
    stale = bool(prev_vid and not order_vid and prev is not None)
    eff_qty = _pick_stale_qty(stale, prev, to_decimal(getattr(order, "quantity", None), "0"))
    eff_limit = _coalesce_stale_decimal(stale, prev.limit_price if prev else None, _opt_decimal(getattr(order, "price", None)))
    eff_trigger = _coalesce_stale_decimal(stale, prev.trigger_price if prev else None, _opt_decimal(getattr(order, "trigger_price", None)))
    eff_status = _pick_stale_status(stale, _extract_order_status(order), prev.status if prev else "")
    return order_vid or prev_vid, eff_qty, eff_limit, eff_trigger, eff_status


def _pick_event_ts(
    cached_ts: int | None, is_target_event: bool, ev_ts: int | None
) -> int | None:
    if cached_ts is not None:
        return cached_ts
    return ev_ts if is_target_event else None


def _merge_event_timestamps(
    event: Any, exec_params: Any, cached: OrderMetadataSnapshot | None
) -> tuple[int | None, int | None, int | None]:
    ev_ts = _first_positive_ns(event)
    ep_signal = positive_ns(exec_params.get("signal_ts_ns")) if isinstance(exec_params, Mapping) else None
    cached_sig = cached.signal_ts_ns if cached is not None else None
    signal_ts = cached_sig or ep_signal or (ev_ts if isinstance(event, OrderInitialized) else None)
    gate_ts = _pick_event_ts(cached.gate_admitted_ts_ns if cached else None, isinstance(event, OrderSubmitted), ev_ts)
    ack_ts = _pick_event_ts(cached.broker_ack_ts_ns if cached else None, isinstance(event, OrderAccepted), ev_ts)
    return signal_ts, gate_ts, ack_ts


def _resolve_event_qty(event: Any, cached: OrderMetadataSnapshot | None) -> Decimal:
    qty_raw = getattr(event, "quantity", None)
    if qty_raw is not None:
        return to_decimal(qty_raw, "0")
    if cached is not None and cached.quantity > Decimal(0):
        return cached.quantity
    return to_decimal(getattr(event, "last_qty", None), "0")


def _resolve_event_vid(event: Any, cached: OrderMetadataSnapshot | None) -> str:
    vid_raw = getattr(event, "venue_order_id", None)
    if vid_raw is not None and str(vid_raw) != "None":
        return str(vid_raw)
    return cached.venue_order_id if cached is not None else ""


def _resolve_event_prices(
    event: Any, exec_params: Any, cached: OrderMetadataSnapshot | None
) -> tuple[Decimal | None, Decimal | None, Decimal | None]:
    px_raw = getattr(event, "price", None)
    trig_raw = getattr(event, "trigger_price", None)
    ev_stop = _exec_mapping_decimal(exec_params, "stop_loss_price")
    limit_px = to_decimal(px_raw, "0") if px_raw is not None else (cached.limit_price if cached else None)
    trigger_px = to_decimal(trig_raw, "0") if trig_raw is not None else (cached.trigger_price if cached else None)
    stop_loss_px = ev_stop if ev_stop is not None else (cached.stop_loss_price if cached else None)
    return limit_px, trigger_px, stop_loss_px


def _resolve_event_intent(exec_params: Any, cached: OrderMetadataSnapshot | None) -> str:
    cached_intent = cached.intent.strip().upper() if cached is not None else ""
    return cached_intent or _exec_param_text(exec_params, "intent", "action").upper()


def _ev_str(event: Any, cached: OrderMetadataSnapshot | None, attr: str) -> str:
    val = getattr(event, attr, None)
    if val is not None and str(val):
        return str(val)
    return str(getattr(cached, attr, "") or "") if cached is not None else ""


def _resolve_event_side_and_type(
    event: Any, cached: OrderMetadataSnapshot | None
) -> tuple[str, str]:
    side_raw = getattr(event, "order_side", None)
    if side_raw is None:
        side_raw = getattr(event, "side", None)
    side = normalize_side_str(side_raw) if side_raw is not None else (cached.side if cached else "BUY")
    type_raw = getattr(event, "order_type", None)
    if type_raw is None:
        type_raw = getattr(event, "type", None)
    otype = normalize_order_type_str(type_raw) if type_raw is not None else (cached.order_type if cached else "MARKET")
    return side, otype


def _resolve_event_reduce_only(event: Any, cached: OrderMetadataSnapshot | None) -> bool:
    ev_ro = getattr(event, "reduce_only", None)
    if ev_ro is not None:
        return bool(ev_ro)
    return cached.reduce_only_intent if cached is not None else False


def _resolve_cached_signal_ts(
    order: Any, exec_params: Any, prev: OrderMetadataSnapshot | None
) -> int | None:
    if prev is not None and prev.signal_ts_ns is not None:
        return prev.signal_ts_ns
    ep_sig = positive_ns(exec_params.get("signal_ts_ns")) if isinstance(exec_params, Mapping) else None
    return ep_sig if ep_sig is not None else positive_ns(getattr(order, "ts_init", None))


@dataclass(frozen=True, slots=True)
class OrderMetadataSnapshot:
    """Immutable, strongly typed order metadata snapshot replacing bare metadata dicts."""

    client_order_id: str
    venue_order_id: str
    strategy_id: str
    instrument_id: str
    symbol: str
    side: str
    order_type: str
    status: str
    quantity: Decimal
    filled_qty: Decimal
    leaves_qty: Decimal
    limit_price: Decimal | None
    trigger_price: Decimal | None
    stop_loss_price: Decimal | None
    reduce_only_intent: bool
    parent_order_id: str
    plan_id: str | None
    plan_item_id: str | None
    intent: str
    signal_ts_ns: int | None
    gate_admitted_ts_ns: int | None
    broker_ack_ts_ns: int | None
    is_synthetic_reconciliation: bool = False

    @property
    def is_terminal(self) -> bool:
        """Return True when the order has reached a terminal lifecycle status."""
        return self.status in TERMINAL_ORDER_STATUSES

    @property
    def is_protective_stop(self) -> bool:
        """Return True when this order represents working hard-stop coverage rather than an entry."""
        if not is_protective_stop_order_type(self.order_type):
            return False
        status_u = str(self.status or "").upper()
        if status_u in _NON_WORKING_STOP_STATUSES:
            return False
        if "STOP_LIMIT" in str(self.order_type or "").upper() and status_u not in _TRIGGERED_STOP_LIMIT_STATUSES:
            return False
        return not (self.intent == "ENTRY" and not self.reduce_only_intent)

    @property
    def is_explicit_exit(self) -> bool:
        """Return True when this order reduces or flattens an existing open position."""
        return self.reduce_only_intent or self.intent in EXPLICIT_EXIT_INTENTS

    @property
    def effective_stop_price(self) -> Decimal:
        """Return stop price following canonical trigger -> limit -> stop_loss fallback order."""
        for candidate in (self.trigger_price, self.limit_price, self.stop_loss_price):
            if candidate is not None and candidate > Decimal(0):
                return candidate
        return Decimal(0)


@dataclass(frozen=True, slots=True)
class CumulativeFillSummary:
    """Immutable cumulative fill quantity, notional, VWAP, and status summary."""

    cum_qty: Decimal
    cum_notional: Decimal
    avg_fill_price: Decimal
    order_status: str


def _build_cached_snapshot(
    cid: str, order: Any, prev: OrderMetadataSnapshot | None
) -> OrderMetadataSnapshot:
    exec_params = getattr(order, "exec_algorithm_params", None) or {}
    inst_id = str(getattr(order, "instrument_id", "") or "")
    eff_vid, eff_qty, eff_limit, eff_trigger, eff_status = _resolve_stale_order_fields(order, prev)
    prev_filled = prev.filled_qty if prev is not None else Decimal(0)
    eff_filled = max(to_decimal(getattr(order, "filled_qty", None), "0"), prev_filled)
    plan_id, plan_item_id = _extract_plan_ids(exec_params, prev)
    return OrderMetadataSnapshot(
        client_order_id=cid, venue_order_id=eff_vid,
        strategy_id=str(getattr(order, "strategy_id", "") or ""), instrument_id=inst_id,
        symbol=normalize_symbol(inst_id), side=normalize_side_str(getattr(order, "side", "BUY")),
        order_type=normalize_order_type_str(getattr(order, "order_type", "MARKET")), status=eff_status,
        quantity=eff_qty, filled_qty=eff_filled, leaves_qty=max(Decimal(0), eff_qty - eff_filled),
        limit_price=eff_limit, trigger_price=eff_trigger,
        stop_loss_price=_exec_mapping_decimal(exec_params, "stop_loss_price"),
        reduce_only_intent=bool(getattr(order, "is_reduce_only", False)),
        parent_order_id=str(getattr(order, "parent_order_id", "") or ""),
        plan_id=plan_id, plan_item_id=plan_item_id, intent=_extract_order_intent(order, exec_params),
        signal_ts_ns=_resolve_cached_signal_ts(order, exec_params, prev),
        gate_admitted_ts_ns=prev.gate_admitted_ts_ns if prev is not None else None,
        broker_ack_ts_ns=prev.broker_ack_ts_ns if prev is not None else None,
        is_synthetic_reconciliation=has_reconciliation_tag(order) or bool(prev and prev.is_synthetic_reconciliation),
    )


def _merge_event_snapshot(
    cid: str, event: Any, cached: OrderMetadataSnapshot | None
) -> OrderMetadataSnapshot:
    inst_id = _ev_str(event, cached, "instrument_id")
    side, order_type = _resolve_event_side_and_type(event, cached)
    ev_exec_params = getattr(event, "exec_algorithm_params", None) or {}
    qty = _resolve_event_qty(event, cached)
    filled_qty = cached.filled_qty if cached is not None else Decimal(0)
    limit_px, trigger_px, stop_loss_px = _resolve_event_prices(event, ev_exec_params, cached)
    plan_id, plan_item_id = _extract_plan_ids(ev_exec_params, cached)
    signal_ts, gate_ts, ack_ts = _merge_event_timestamps(event, ev_exec_params, cached)
    cached_status = cached.status.strip().upper() if cached is not None else ""
    sym_src = inst_id if inst_id else (cached.symbol if cached is not None else "")
    return OrderMetadataSnapshot(
        client_order_id=cid, venue_order_id=_resolve_event_vid(event, cached),
        strategy_id=_ev_str(event, cached, "strategy_id"), instrument_id=inst_id,
        symbol=normalize_symbol(sym_src), side=side, order_type=order_type,
        status=cached_status or "INITIALIZED",
        quantity=qty, filled_qty=filled_qty, leaves_qty=max(Decimal(0), qty - filled_qty),
        limit_price=limit_px, trigger_price=trigger_px, stop_loss_price=stop_loss_px,
        reduce_only_intent=_resolve_event_reduce_only(event, cached),
        parent_order_id=_ev_str(event, cached, "parent_order_id"),
        plan_id=plan_id, plan_item_id=plan_item_id, intent=_resolve_event_intent(ev_exec_params, cached),
        signal_ts_ns=signal_ts, gate_admitted_ts_ns=gate_ts, broker_ack_ts_ns=ack_ts,
        is_synthetic_reconciliation=has_reconciliation_tag(event) or bool(cached and cached.is_synthetic_reconciliation),
    )


class OrderMetadataCache:
    """Thread-safe bounded FIFO cache for order metadata snapshots and cumulative fills."""

    def __init__(self, capacity: int = 8192) -> None:
        bounded_cap = max(1, int(capacity))
        self._lock = threading.RLock()
        self._order_meta: _BoundedFifoDict = _BoundedFifoDict(
            bounded_cap,
            can_evict=lambda _k, snap: isinstance(snap, OrderMetadataSnapshot) and snap.is_terminal,
        )
        self._fills_by_cid: _BoundedFifoDict = _BoundedFifoDict(bounded_cap)

    def _hydrate_snapshot_from_cache(
        self, cid: str, cache: Any | None
    ) -> OrderMetadataSnapshot | None:
        cached = self._order_meta.get(cid)
        if cache is None or not cid:
            return cached
        try:
            order_obj = cache.order(ClientOrderId(cid))
            if order_obj is not None:
                return self.cache_order(order_obj) or cached
        except (AttributeError, KeyError, RuntimeError) as exc:
            logger.debug("Order metadata cache lookup skipped (%s): %s", cid, exc)
        return cached

    def cache_order(self, order: Any) -> OrderMetadataSnapshot | None:
        """Normalize and cache metadata from a Nautilus `Order` object."""
        cid = str(getattr(order, "client_order_id", "") or "")
        if not cid:
            return None
        with self._lock:
            snap = _build_cached_snapshot(cid, order, self._order_meta.get(cid))
            self._order_meta[cid] = snap
            return snap

    def resolve_event_metadata(
        self, event: Any, cache: Any | None = None
    ) -> OrderMetadataSnapshot:
        """Resolve complete order metadata by merging cache lookup, prior snapshot, and `event`."""
        cid = str(getattr(event, "client_order_id", "") or "")
        with self._lock:
            cached = self._hydrate_snapshot_from_cache(cid, cache)
            merged = _merge_event_snapshot(cid, event, cached)
            if cid:
                self._order_meta[cid] = merged
            return merged

    def record_fill(
        self, cid: str, fill_key: str, last_qty: Decimal, last_px: Decimal, total_qty: Decimal,
    ) -> CumulativeFillSummary:
        """Record an idempotent execution fill and return updated cumulative VWAP stats."""
        with self._lock:
            cid_fills = self._fills_by_cid.setdefault(cid, {})
            cid_fills[fill_key] = (last_qty, last_px)
            cum_qty = sum((qty for qty, _ in cid_fills.values()), Decimal(0))
            cum_notional = sum((qty * px for qty, px in cid_fills.values()), Decimal(0))
            avg_px = (cum_notional / cum_qty) if cum_qty > Decimal(0) else last_px
            order_status = "FILLED" if (total_qty > Decimal(0) and cum_qty >= total_qty) else "PARTIALLY_FILLED"
            if cid and (snap := self._order_meta.get(cid)) is not None:
                self._order_meta[cid] = replace(
                    snap, filled_qty=cum_qty, leaves_qty=max(Decimal(0), snap.quantity - cum_qty), status=order_status,
                )
            return CumulativeFillSummary(
                cum_qty=cum_qty, cum_notional=cum_notional, avg_fill_price=avg_px, order_status=order_status,
            )

    def update_status(self, cid: str, status: str) -> None:
        """Update cached order status when `cid` is currently tracked."""
        if not cid:
            return
        norm_st = str(status or "").strip().upper()
        with self._lock:
            if (snap := self._order_meta.get(cid)) is not None:
                self._order_meta[cid] = replace(snap, status=norm_st)

    def cumulative_filled_qty(self, cid: str) -> Decimal:
        """Return total recorded fill quantity for `cid` across all seen executions."""
        if not cid:
            return Decimal(0)
        with self._lock:
            cid_fills = self._fills_by_cid.get(cid, {})
            return sum((qty for qty, _ in cid_fills.values()), Decimal(0))

    def get_snapshot(self, cid: str) -> OrderMetadataSnapshot | None:
        """Return latest cached `OrderMetadataSnapshot` for `cid`, or None."""
        if not cid:
            return None
        with self._lock:
            return self._order_meta.get(cid)

    def is_synthetic_reconciliation_event(self, event: object, cache: object | None = None) -> bool:
        """Return True when `event`, its cached `Order`, or prior metadata snapshot is `RECONCILIATION`."""
        if is_synthetic_reconciliation_event(event, cache):
            return True
        cid = str(getattr(event, "client_order_id", "") or "").strip()
        if not cid:
            return False
        with self._lock:
            snap = self._order_meta.get(cid)
            return bool(snap is not None and snap.is_synthetic_reconciliation)

    def clear(self) -> None:
        """Clear both order metadata and fill caches."""
        with self._lock:
            self._order_meta.clear()
            self._fills_by_cid.clear()


def read_cached_order_status_and_vid(cache: Any | None, cid: str) -> tuple[str, str]:
    """Read `(status, venue_order_id)` for `cid` directly from a Nautilus `Cache`."""
    if cache is None or not cid:
        return "", ""
    try:
        cached_order = cache.order(ClientOrderId(cid))
        if cached_order is None:
            return "", ""
        cached_status = _extract_order_status(cached_order)
        raw_vid = getattr(cached_order, "venue_order_id", None)
        cached_vid = str(raw_vid) if raw_vid is not None and str(raw_vid) not in ("", "None") else ""
        return cached_status, cached_vid
    except Exception as exc:
        logger.warning("Failed reading cached order %s from Nautilus cache: %s", cid, exc, exc_info=True)
        return "", ""


__all__ = [
    "EXPLICIT_EXIT_INTENTS", "TERMINAL_ORDER_STATUSES",
    "CumulativeFillSummary", "OrderMetadataCache", "OrderMetadataSnapshot",
    "has_reconciliation_tag", "is_protective_stop_order_type",
    "is_synthetic_reconciliation_event", "normalize_order_type_str",
    "normalize_side_str", "normalize_symbol", "positive_ns",
    "read_cached_order_status_and_vid", "to_decimal",
]
