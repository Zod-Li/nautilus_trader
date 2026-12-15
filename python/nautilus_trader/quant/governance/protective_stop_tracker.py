"""Multi-leg protective stop-loss lifecycle tracker and Nautilus Cache synchronizer."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from nautilus_trader.quant.contracts.execution_seams import OcoRegistrationRequest
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoSet
from nautilus_trader.quant.governance.order_meta_cache import OrderMetadataCache
from nautilus_trader.quant.governance.order_meta_cache import OrderMetadataSnapshot
from nautilus_trader.quant.governance.order_meta_cache import normalize_symbol
from nautilus_trader.quant.governance.order_meta_cache import to_decimal
from nautilus_trader.quant.governance.plan_gate_backend import EXIT_INTENT_TAGS
from nautilus_trader.quant.governance.position_netting import signed_position_qty
from nautilus_trader.quant.governance.protective_oco_monitor import ProtectiveOcoMonitor


logger = logging.getLogger(__name__)

_DEFERRED_REPLACE_PREFIX: str = "deferred-replace-"
_PURE_CANCEL_SUPPRESS_BLOCKERS: tuple[str, ...] = ("REJECTED", "DENIED", "EXPIRED")
_CLOSED_STOP_STATUSES: frozenset[str] = frozenset({"CANCELED", "CANCELLED", "PENDING_CANCEL", "REJECTED", "EXPIRED", "DENIED", "FILLED", "CLOSED"})


def _strip_optional_status(status: str | None) -> str | None:
    if status is None:
        return None
    cleaned = str(status).strip().upper()
    return cleaned if cleaned else None


def _order_raw_status(order: Any) -> str:
    raw = str(getattr(order, "status", "") or "").upper()
    return raw.rsplit(".", 1)[-1] if "." in raw else raw


def _is_order_closed_or_inactive(order: Any) -> bool:
    return bool(getattr(order, "is_closed", False)) or _order_raw_status(order) in _CLOSED_STOP_STATUSES


def _is_pure_cancel_under_safe_exit(safe_exit: bool, reason_upper: str) -> bool:
    if not safe_exit or "CANCELED" not in reason_upper:
        return False
    return not any(tok in reason_upper for tok in _PURE_CANCEL_SUPPRESS_BLOCKERS)


def _pop_keys(mapping: dict[str, Any], *keys: str) -> None:
    for key in keys:
        if key:
            mapping.pop(key, None)


def _discard_keys(target: _BoundedFifoSet, *keys: str) -> None:
    for key in keys:
        if key:
            target.discard(key)


def _fetch_cache_orders(cache: Any | None, *attrs: str) -> list[Any]:
    if cache is None:
        return []
    for attr in attrs:
        if callable(fn := getattr(cache, attr, None)):
            try:
                return list(fn() or [])
            except Exception:
                return []
    return []


def _is_coverage_adequate(cov: Any, open_qty: Decimal) -> bool:
    if cov is None or cov.status not in ("ACTIVE", "REPLACING"):
        return False
    return bool(str(cov.broker_order_id or "").strip()) and cov.covered_qty >= open_qty and cov.stop_price > Decimal(0)


def _meta_symbol(meta: OrderMetadataSnapshot) -> str:
    return meta.symbol or normalize_symbol(meta.instrument_id)


def _is_fully_covered(remaining_cov: Decimal, pos_qty: Decimal) -> bool:
    return remaining_cov > Decimal(0) and (pos_qty == Decimal(0) or remaining_cov >= pos_qty)


@dataclass(frozen=True, slots=True)
class StopLegReplaceRequest:
    """Strongly typed request to retire a replaced stop leg and track its replacement."""

    symbol: str
    old_cid: str
    new_cid: str
    new_covered_qty: Decimal
    stop_price: Decimal | None = None
    status: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", normalize_symbol(self.symbol))
        object.__setattr__(self, "old_cid", str(self.old_cid or "").strip())
        object.__setattr__(self, "new_cid", str(self.new_cid or "").strip())
        object.__setattr__(self, "new_covered_qty", to_decimal(self.new_covered_qty, "0"))
        eff_px = to_decimal(self.stop_price, "0") if self.stop_price is not None else None
        object.__setattr__(self, "stop_price", eff_px)
        object.__setattr__(self, "status", _strip_optional_status(self.status))


class ProtectiveStopLegTracker:
    """Tracks active protective stop legs, deferred OCO verifications, and Nautilus cache state."""

    def __init__(self, oco_monitor: ProtectiveOcoMonitor, meta_cache: OrderMetadataCache, on_schedule_verify: Callable[[str, Decimal], bool] | None = None) -> None:
        self._oco_monitor = oco_monitor
        self._meta_cache = meta_cache
        self._on_schedule_verify = on_schedule_verify
        self._active_stop_legs_by_symbol: dict[str, dict[str, Decimal]] = {}
        self._active_stop_price_by_leg: dict[str, Decimal] = {}
        self._terminated_stop_cids: _BoundedFifoSet = _BoundedFifoSet(4096)
        self._replaced_stop_cids: _BoundedFifoSet = _BoundedFifoSet(4096)
        self._pending_oco_verify_qty: dict[str, Decimal] = {}
        self._pending_stop_invalidation: dict[str, tuple[str, str]] = {}

    def _is_terminated(self, cid: str, vid: str) -> bool:
        return bool((cid and cid in self._terminated_stop_cids) or (vid and vid in self._terminated_stop_cids))

    def _find_symbol_for_leg(self, old_cid: str) -> str:
        for cand_sym, legs in self._active_stop_legs_by_symbol.items():
            if old_cid in legs:
                return cand_sym
        return ""

    def _retire_old_replace_ids(self, norm_sym: str, old_cid: str) -> None:
        self._replaced_stop_cids.add(old_cid)
        self._terminated_stop_cids.add(old_cid)
        deferred_key = f"{_DEFERRED_REPLACE_PREFIX}{old_cid}"
        target_legs = self._active_stop_legs_by_symbol.get(norm_sym)
        if target_legs is not None:
            _pop_keys(target_legs, old_cid, deferred_key)
        else:
            for legs in self._active_stop_legs_by_symbol.values():
                _pop_keys(legs, old_cid, deferred_key)
        _pop_keys(self._active_stop_price_by_leg, old_cid, deferred_key)

    def _clear_deferred_placeholders(self, legs: dict[str, Decimal]) -> None:
        for key in [k for k in legs if str(k).startswith(_DEFERRED_REPLACE_PREFIX)]:
            legs.pop(key, None)
            self._active_stop_price_by_leg.pop(key, None)

    def _resolve_replace_stop_price(self, req_px: Decimal | None, prev_stop_px: Decimal, norm_sym: str) -> Decimal:
        if req_px is not None and req_px > Decimal(0):
            return req_px
        if prev_stop_px > Decimal(0):
            return prev_stop_px
        existing_cov = self._oco_monitor.get_coverage(norm_sym)
        return existing_cov.stop_price if existing_cov is not None else Decimal(0)

    def _resolve_leg_stop_price(self, active_leg_id: str, sym: str, fallback: Decimal) -> Decimal:
        if (cached_px := self._active_stop_price_by_leg.get(active_leg_id)) is not None and cached_px > Decimal(0):
            return cached_px
        existing_cov = self._oco_monitor.get_coverage(sym)
        return existing_cov.stop_price if existing_cov is not None and existing_cov.stop_price > Decimal(0) else fallback

    def _retire_invalidated_leg(self, sym: str, cid: str, vid: str) -> None:
        for oid in (cid, vid):
            if oid:
                self._terminated_stop_cids.add(oid)
        _pop_keys(self._active_stop_price_by_leg, cid, vid)
        if (legs := self._active_stop_legs_by_symbol.get(sym)) is not None:
            _pop_keys(legs, cid, vid)

    def _consume_replaced_flag(self, cid: str, vid: str) -> bool:
        was_replaced = bool((cid and cid in self._replaced_stop_cids) or (vid and vid in self._replaced_stop_cids))
        _discard_keys(self._replaced_stop_cids, cid, vid)
        return was_replaced

    def _is_safe_exit_active(self, sym: str, cache: Any | None) -> bool:
        if self._oco_monitor.is_safe_exit_active(sym):
            return True
        if cache is not None and callable(getattr(cache, "get", None)):
            try:
                return cache.get(f"__nautilus_safe_exit__{sym}") == b"1"
            except (AttributeError, KeyError, RuntimeError) as exc:
                logger.debug("Safe-exit cache read skipped for %s: %s", sym, exc)
        return False

    def _try_restore_replacing_or_active_cancel(self, sym: str, cid: str, vid: str, pos_qty: Decimal) -> bool:
        prev_cov = self._oco_monitor.get_coverage(sym)
        if prev_cov is None:
            return False
        if prev_cov.status == "REPLACING":
            return True
        if prev_cov.broker_order_id not in {cid, vid, ""} and prev_cov.broker_order_id not in self._terminated_stop_cids and _is_coverage_adequate(prev_cov, pos_qty):
            self._active_stop_legs_by_symbol.setdefault(sym, {})[prev_cov.broker_order_id] = prev_cov.covered_qty
            self._active_stop_price_by_leg[prev_cov.broker_order_id] = prev_cov.stop_price
            return True
        return False

    def _register_replacement_leg(self, norm_sym: str, request: StopLegReplaceRequest, prev_stop_px: Decimal) -> None:
        new_cid, qty_dec = request.new_cid, request.new_covered_qty
        _discard_keys(self._terminated_stop_cids, new_cid)
        _discard_keys(self._replaced_stop_cids, new_cid)
        legs = self._active_stop_legs_by_symbol.setdefault(norm_sym, {})
        is_deferred = new_cid.startswith(_DEFERRED_REPLACE_PREFIX)
        if not is_deferred:
            self._clear_deferred_placeholders(legs)
            legs[new_cid] = qty_dec
        stop_px_dec = self._resolve_replace_stop_price(request.stop_price, prev_stop_px, norm_sym)
        if stop_px_dec <= Decimal(0):
            return
        if not is_deferred:
            self._active_stop_price_by_leg[new_cid] = stop_px_dec
        real_cov = sum((q for k, q in legs.items() if not str(k).startswith(_DEFERRED_REPLACE_PREFIX)), Decimal(0))
        covered_qty = real_cov if real_cov > Decimal(0) else qty_dec
        self._oco_monitor.register_protective_order(OcoRegistrationRequest(symbol=norm_sym, covered_qty=covered_qty, stop_price=stop_px_dec, broker_order_id=new_cid, status=request.status or ("REPLACING" if is_deferred else "ACTIVE")))

    def mark_stop_leg_replaced(self, request: StopLegReplaceRequest) -> None:
        """Retire `request.old_cid` and register replacement coverage in `_oco_monitor`."""
        old_cid = request.old_cid
        prev_stop_px = self._active_stop_price_by_leg.get(old_cid, Decimal(0))
        norm_sym = request.symbol or (self._find_symbol_for_leg(old_cid) if old_cid else "")
        if old_cid:
            self._retire_old_replace_ids(norm_sym, old_cid)
        if norm_sym and request.new_cid and request.new_covered_qty > Decimal(0):
            self._register_replacement_leg(norm_sym, request, prev_stop_px)

    def _resolve_active_leg_id(self, sym: str, cid: str, vid: str, leaves_qty: Decimal, stop_dec: Decimal) -> str | None:
        leg_id = cid or vid
        if not sym or not leg_id or self._is_terminated(cid, vid):
            return None
        return leg_id if (leaves_qty > Decimal(0) and stop_dec > Decimal(0)) else None

    def register_from_meta(self, meta: OrderMetadataSnapshot, leaves_qty: Decimal, stop_px: Decimal) -> None:
        """Record an active protective stop leg from `meta` and update `_oco_monitor`."""
        sym, stop_dec = _meta_symbol(meta), to_decimal(stop_px, "0")
        cid, vid = meta.client_order_id, meta.venue_order_id
        leg_id = self._resolve_active_leg_id(sym, cid, vid, leaves_qty, stop_dec)
        if leg_id is None:
            return
        legs = self._active_stop_legs_by_symbol.setdefault(sym, {})
        _pop_keys(legs, cid, vid)
        legs[leg_id] = leaves_qty
        for oid in (leg_id, cid, vid):
            if oid:
                self._active_stop_price_by_leg[oid] = stop_dec
        self._oco_monitor.register_protective_order(OcoRegistrationRequest(symbol=sym, covered_qty=sum(legs.values(), Decimal(0)), stop_price=stop_dec, broker_order_id=vid or cid, status="ACTIVE"))

    def _register_remaining_sufficient(self, sym: str, meta: OrderMetadataSnapshot, remaining_cov: Decimal) -> bool:
        active_legs = self._active_stop_legs_by_symbol.get(sym, {})
        active_leg_id = next(iter(active_legs.keys()), meta.venue_order_id or meta.client_order_id)
        stop_px = self._resolve_leg_stop_price(active_leg_id, sym, meta.effective_stop_price)
        if stop_px <= Decimal(0):
            return False
        self._oco_monitor.register_protective_order(OcoRegistrationRequest(symbol=sym, covered_qty=remaining_cov, stop_price=stop_px, broker_order_id=active_leg_id, status="ACTIVE"))
        return True

    def _should_suppress_cancel(self, meta: OrderMetadataSnapshot, reason: str, remaining_cov: Decimal, pos_qty: Decimal, cache: Any | None) -> bool:
        sym, cid, vid = _meta_symbol(meta), meta.client_order_id, meta.venue_order_id
        if self._consume_replaced_flag(cid, vid) and remaining_cov >= pos_qty:
            return True
        reason_upper = reason.upper()
        if _is_pure_cancel_under_safe_exit(self._is_safe_exit_active(sym, cache), reason_upper):
            return True
        if remaining_cov < pos_qty and "CANCELED" in reason_upper:
            return self._try_restore_replacing_or_active_cancel(sym, cid, vid, pos_qty)
        return False

    def _handle_partial_remaining_coverage(self, sym: str, broker_oid: str, remaining_cov: Decimal, pos_qty: Decimal, reason: str) -> None:
        active_legs = self._active_stop_legs_by_symbol.get(sym, {})
        active_leg_id = next(iter(active_legs.keys()), broker_oid)
        active_stop_px = self._resolve_leg_stop_price(active_leg_id, sym, Decimal(0))
        reduced_cov = self._oco_monitor.reduce_coverage_qty(sym, remaining_cov, active_stop_px, active_leg_id)
        self._oco_monitor.verify_position_coverage(symbol=sym, pos_qty=pos_qty, item_id=reduced_cov.item_id if reduced_cov is not None else None, override_reason=reason)

    def _schedule_or_invalidate_stop(self, sym: str, broker_oid: str, pos_qty: Decimal, reason: str) -> None:
        if self._on_schedule_verify is not None:
            self._pending_stop_invalidation[sym] = (broker_oid, reason)
            if self._on_schedule_verify(sym, pos_qty):
                return
            self._pending_stop_invalidation.pop(sym, None)
        self._oco_monitor.invalidate_protective_order(symbol=sym, broker_order_id=broker_oid, reason=reason)

    def sync_from_meta(self, meta: OrderMetadataSnapshot, zero_leaves_reason: str, cache: Any | None) -> None:
        """Register active stop coverage or invalidate exposed position when leaves drop to zero."""
        if not meta.is_protective_stop:
            return
        leaves_qty = max(Decimal(0), meta.leaves_qty)
        stop_px = meta.effective_stop_price
        if leaves_qty > Decimal(0) and stop_px > Decimal(0):
            self.register_from_meta(meta, leaves_qty, stop_px)
        elif leaves_qty <= Decimal(0):
            self.invalidate_from_meta(meta, zero_leaves_reason, cache)

    def invalidate_from_meta(self, meta: OrderMetadataSnapshot, reason: str, cache: Any | None) -> None:
        """Retire a canceled/rejected/expired stop leg and trigger OCO verification if exposed."""
        sym, cid, vid = _meta_symbol(meta), meta.client_order_id, meta.venue_order_id
        self._retire_invalidated_leg(sym, cid, vid)
        if not sym:
            return
        self.sync_protective_orders_from_cache(cache, sym)
        pos_qty = self.sync_open_position_qty_from_cache(cache, sym)
        remaining_cov = sum(self._active_stop_legs_by_symbol.get(sym, {}).values(), Decimal(0))
        if _is_fully_covered(remaining_cov, pos_qty) and self._register_remaining_sufficient(sym, meta, remaining_cov):
            return
        if self._should_suppress_cancel(meta, reason, remaining_cov, pos_qty, cache):
            return
        if Decimal(0) < remaining_cov < pos_qty:
            self._handle_partial_remaining_coverage(sym, vid or cid, remaining_cov, pos_qty, reason)
            return
        self._schedule_or_invalidate_stop(sym, vid or cid, pos_qty, reason)

    def handle_stop_fill(self, meta: OrderMetadataSnapshot, last_qty: Decimal, cum_qty: Decimal, cache: Any | None = None) -> Decimal:
        """Apply protective stop fill against tracked legs and close or update `_oco_monitor`."""
        _ = cache
        sym, cid, vid = _meta_symbol(meta), meta.client_order_id, meta.venue_order_id
        new_pos_qty = self._oco_monitor.apply_stop_fill_reduction(sym, last_qty)
        leaves_qty = max(Decimal(0), max(meta.quantity, last_qty) - cum_qty)
        legs = self._active_stop_legs_by_symbol.setdefault(sym, {})
        _pop_keys(legs, cid, vid)
        if leaves_qty <= Decimal(0):
            _discard_keys(self._replaced_stop_cids, cid, vid)
        else:
            legs[cid or vid] = leaves_qty
        stop_px = meta.effective_stop_price
        if new_pos_qty == Decimal(0):
            legs.clear()
            self._oco_monitor.close_coverage_on_flat(sym, stop_px, vid or cid)
        else:
            self._oco_monitor.register_protective_order(OcoRegistrationRequest(symbol=sym, covered_qty=sum(legs.values(), Decimal(0)), stop_price=stop_px, broker_order_id=vid or cid, status="ACTIVE"))
        return new_pos_qty

    def sync_order_object(self, order: Any) -> OrderMetadataSnapshot | None:
        """Cache `order` metadata and register its active stop leg when open and priced."""
        meta = self._meta_cache.cache_order(order)
        if meta is None or not meta.is_protective_stop:
            return meta
        if self._is_terminated(meta.client_order_id, meta.venue_order_id) or _is_order_closed_or_inactive(order):
            return meta
        order_filled = max(meta.filled_qty, self._meta_cache.cumulative_filled_qty(meta.client_order_id))
        remaining = max(Decimal(0), meta.quantity - order_filled)
        leaves_attr = getattr(order, "leaves_qty", None)
        leaves_qty = min(to_decimal(leaves_attr, "0"), remaining) if leaves_attr is not None else remaining
        stop_dec = meta.effective_stop_price
        if leaves_qty > Decimal(0) and stop_dec > Decimal(0):
            self.register_from_meta(meta, leaves_qty, stop_dec)
        return meta

    def sync_protective_orders_from_cache(self, cache: Any | None, symbol: str | None = None) -> None:
        """Scan `cache.orders()` and register any open protective stop legs for `symbol`."""
        target_sym = normalize_symbol(symbol) if symbol else ""
        for order in _fetch_cache_orders(cache, "orders"):
            if target_sym and normalize_symbol(getattr(order, "instrument_id", "")) != target_sym:
                continue
            self.sync_order_object(order)

    def sync_open_position_qty_from_cache(self, cache: Any | None, symbol: str) -> Decimal:
        """Sync `_oco_monitor` position quantity with open positions for `symbol` in `cache`."""
        norm_sym = normalize_symbol(symbol)
        if not norm_sym:
            return Decimal(0)
        existing_qty = self._oco_monitor.get_position_qty(norm_sym)
        if cache is None:
            return existing_qty
        try:
            positions = cache.positions() or []
        except Exception:
            return existing_qty
        found_symbol, net_signed = False, Decimal(0)
        for pos in positions:
            if normalize_symbol(getattr(pos, "instrument_id", "") or getattr(pos, "symbol", "")) != norm_sym:
                continue
            found_symbol = True
            if not bool(getattr(pos, "is_closed", False)):
                net_signed += signed_position_qty(pos)
        if found_symbol:
            total_open = abs(net_signed)
            self._oco_monitor.record_position_qty_sync(norm_sym, total_open)
            self._oco_monitor.sync_position_qty(norm_sym, total_open)
            return total_open
        return existing_qty

    def _is_active_stop_order(self, order: Any, norm_sym: str) -> bool:
        if normalize_symbol(getattr(order, "instrument_id", "")) != norm_sym:
            return False
        meta = self._meta_cache.cache_order(order)
        if meta is None or not meta.is_protective_stop or self._is_terminated(meta.client_order_id, meta.venue_order_id):
            return False
        return not _is_order_closed_or_inactive(order)

    def has_open_protective_stop(self, cache: Any | None, symbol: str) -> bool:
        """Return True when `cache.orders()` holds an active protective stop for `symbol`."""
        norm_sym = normalize_symbol(symbol)
        if not norm_sym:
            return False
        return any(self._is_active_stop_order(o, norm_sym) for o in _fetch_cache_orders(cache, "orders"))

    def _is_open_exit_order(self, order: Any, norm_sym: str) -> bool:
        if normalize_symbol(getattr(order, "instrument_id", "")) != norm_sym or bool(getattr(order, "is_closed", False)):
            return False
        meta = self._meta_cache.cache_order(order)
        if meta is None or meta.is_protective_stop:
            return False
        return meta.reduce_only_intent or meta.intent in EXIT_INTENT_TAGS

    def has_open_reduce_only_exit(self, cache: Any | None, symbol: str) -> bool:
        """Return True when `cache` holds an open non-stop reduce-only/exit order for `symbol`."""
        norm_sym = normalize_symbol(symbol)
        if not norm_sym:
            return False
        return any(self._is_open_exit_order(o, norm_sym) for o in _fetch_cache_orders(cache, "orders_open", "orders"))

    def record_pending_verify(self, symbol: str, qty: Decimal) -> None:
        """Record deferred OCO verification target quantity for `symbol`."""
        if norm_sym := normalize_symbol(symbol):
            self._pending_oco_verify_qty[norm_sym] = qty

    def clear_pending_verify(self, symbol: str) -> None:
        """Clear deferred OCO verify marker only (preserving stop invalidation entry)."""
        if norm_sym := normalize_symbol(symbol):
            self._pending_oco_verify_qty.pop(norm_sym, None)

    def clear_pending(self) -> None:
        """Clear all deferred OCO verification and stop invalidation markers."""
        self._pending_oco_verify_qty.clear()
        self._pending_stop_invalidation.clear()

    def clear_pending_for_symbol(self, symbol: str) -> None:
        """Clear pending OCO verify quantity and stop invalidation markers for `symbol`."""
        if norm_sym := normalize_symbol(symbol):
            self._pending_oco_verify_qty.pop(norm_sym, None)
            self._pending_stop_invalidation.pop(norm_sym, None)

    def clear_active_legs_for_symbol(self, symbol: str) -> None:
        """Remove all tracked active protective stop legs for `symbol`."""
        if norm_sym := normalize_symbol(symbol):
            self._active_stop_legs_by_symbol.pop(norm_sym, None)

    def verify_all_pending_oco(self, cache: Any | None) -> bool:
        """Verify all symbols with pending deferred OCO checks or stop invalidations."""
        updated = False
        for sym in sorted(set(self._pending_oco_verify_qty.keys()) | set(self._pending_stop_invalidation.keys())):
            if self.verify_pending_oco(sym, cache):
                updated = True
        return updated

    def verify_pending_oco(self, symbol: str, cache: Any | None) -> bool:
        """Execute deferred OCO verification for `symbol`; return True when monitor state updated."""
        norm_sym = normalize_symbol(symbol)
        if not norm_sym:
            return False
        pending_qty = self._pending_oco_verify_qty.pop(norm_sym, None)
        pending_inv = self._pending_stop_invalidation.pop(norm_sym, None)
        if (pending_qty is None and pending_inv is None) or self._is_safe_exit_active(norm_sym, cache):
            return False
        open_qty = self.sync_open_position_qty_from_cache(cache, norm_sym)
        if open_qty <= Decimal(0):
            return False
        self.sync_protective_orders_from_cache(cache, norm_sym)
        if _is_coverage_adequate(self._oco_monitor.get_coverage(norm_sym), open_qty):
            self._oco_monitor.verify_position_coverage(symbol=norm_sym, pos_qty=open_qty)
            return True
        if self.has_open_reduce_only_exit(cache, norm_sym):
            return False
        if pending_inv is not None:
            self._oco_monitor.invalidate_protective_order(symbol=norm_sym, broker_order_id=pending_inv[0], reason=pending_inv[1])
        else:
            self._oco_monitor.verify_position_coverage(symbol=norm_sym, pos_qty=open_qty)
        return True

    def clear(self) -> None:
        """Clear all stop-leg tracking maps, terminated/replaced sets, and pending markers."""
        self._active_stop_legs_by_symbol.clear()
        self._active_stop_price_by_leg.clear()
        self._terminated_stop_cids.clear()
        self._replaced_stop_cids.clear()
        self._pending_oco_verify_qty.clear()
        self._pending_stop_invalidation.clear()


__all__ = ["ProtectiveStopLegTracker", "StopLegReplaceRequest"]
