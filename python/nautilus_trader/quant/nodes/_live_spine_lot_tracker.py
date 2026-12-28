"""Cumulative fill accumulator and live `LotLedger` tracker for `LiveSafetySpine`."""

from __future__ import annotations

import logging
import threading
from collections import deque
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StrategySleeveId

from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import InstrumentId
from nautilus_trader.quant.contracts.directive import canonical_entry_fill_token
from nautilus_trader.quant.contracts.directive import canonical_fill_timestamp_ns
from nautilus_trader.quant.contracts.directive import canonical_root_client_order_id
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.ports import EntryFillView
from nautilus_trader.quant.contracts.ports import FactorLinkageShare
from nautilus_trader.quant.contracts.ports import LotLedgerPort
from nautilus_trader.quant.contracts.position_book import LotView
from nautilus_trader.quant.governance.order_meta_cache import is_synthetic_reconciliation_event
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy


_log = logging.getLogger(__name__)
_ET_ZONE = ZoneInfo("America/New_York")
_MAX_SEEN_FILLS = 4096
_EXIT_STOP_TAGS = frozenset(
    {"PROTECTIVE_STOP", "STOP_LOSS", "SAFE_EXIT", "DISASTER_STOP", "EXIT_ROUTER"}
)

_root_cid = canonical_root_client_order_id
_fill_token = canonical_entry_fill_token
_event_ts_ns = canonical_fill_timestamp_ns


def _to_dec(raw: object) -> Decimal:
    if raw is None:
        return Decimal(0)
    if hasattr(raw, "as_decimal"):
        return max(Decimal(0), Decimal(str(raw.as_decimal())))
    return max(Decimal(0), Decimal(str(raw)))


def _to_px(raw: object) -> Decimal:
    if raw is None:
        return Decimal(0)
    if hasattr(raw, "as_double"):
        return max(Decimal(0), Decimal(str(raw.as_double())))
    return max(Decimal(0), Decimal(str(raw)))


def _lookup_cache_order(cache: object | None, cid: str) -> object | None:
    if cache is None or not cid or not hasattr(cache, "order"):
        return None
    try:
        return cache.order(ClientOrderId(cid))
    except (ValueError, TypeError):
        return None


def _is_fill_event(ev_name: str, event: object) -> bool:
    return "FILL" in ev_name or (hasattr(event, "last_qty") and event.last_qty is not None)


class OrderFillAccumulator:
    """Thread-safe bounded accumulator tracking cumulative `filled_qty` per `ClientOrderId`."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._cumulative_by_cid: dict[str, Decimal] = {}
        self._seen_keys: set[str] = set()
        self._seen_queue: deque[str] = deque()

    def _mark_seen(self, key: str) -> bool:
        if key in self._seen_keys:
            return False
        self._seen_keys.add(key)
        self._seen_queue.append(key)
        while len(self._seen_queue) > _MAX_SEEN_FILLS:
            self._seen_keys.discard(self._seen_queue.popleft())
        return True

    def _update_max(self, cid: str, val: Decimal) -> Decimal:
        cur = max(self._cumulative_by_cid.get(cid, Decimal(0)), val)
        self._cumulative_by_cid[cid] = cur
        return cur

    def _cache_order_filled(
        self,
        event: object,
        cache: object | None,
        cid: str,
        ev_name: str,
    ) -> Decimal | None:
        cache_ord = _lookup_cache_order(cache, cid)
        if cache_ord is None or not hasattr(cache_ord, "filled_qty"):
            return None
        c_qty = _to_dec(cache_ord.filled_qty)
        if c_qty > Decimal(0) or not _is_fill_event(ev_name, event):
            return self._update_max(cid, c_qty)
        return None

    def cumulative_filled_qty(
        self,
        event: object,
        cache: object | None,
        cid: str,
        ev_name: str,
    ) -> Decimal:
        """Resolve authoritative cumulative `filled_qty` across Nautilus fill and terminal events."""
        with self._lock:
            if (c_qty := self._cache_order_filled(event, cache, cid, ev_name)) is not None:
                return c_qty
            if hasattr(event, "filled_qty") and event.filled_qty is not None:
                return self._update_max(cid, _to_dec(event.filled_qty))
            if hasattr(event, "last_qty") and event.last_qty is not None:
                inc = _to_dec(event.last_qty)
                dedup = f"{cid}:{_fill_token(event, _event_ts_ns(event), inc)}"
                if inc > Decimal(0) and self._mark_seen(dedup):
                    self._cumulative_by_cid[cid] = (
                        self._cumulative_by_cid.get(cid, Decimal(0)) + inc
                    )
            return self._cumulative_by_cid.get(cid, Decimal(0))


def _tags_contain_exit(cache_ord: object) -> bool:
    tags = cache_ord.tags if hasattr(cache_ord, "tags") else ()
    return any(str(t).strip().upper() in _EXIT_STOP_TAGS for t in (tags or ()))


def _intent_is_exit(cache_ord: object) -> bool:
    params = cache_ord.exec_algorithm_params if hasattr(cache_ord, "exec_algorithm_params") else None
    return (
        isinstance(params, Mapping)
        and str(params.get("intent") or "").strip().upper().startswith("EXIT")
    )


def _has_exit_tag(cache_ord: object | None) -> bool:
    if cache_ord is None:
        return False
    if hasattr(cache_ord, "is_reduce_only") and cache_ord.is_reduce_only:
        return True
    return _tags_contain_exit(cache_ord) or _intent_is_exit(cache_ord)


def _is_entry_side(
    event: object,
    item: PlanItemContract | None,
    strat: BaseArchetypeStrategy | None,
) -> bool:
    if not hasattr(event, "order_side") or event.order_side is None:
        return True
    ev_side = str(event.order_side).strip().upper()
    if "BUY" in ev_side:
        expected = "LONG"
    elif "SELL" in ev_side:
        expected = "SHORT"
    else:
        return False
    if item is not None:
        return item.risk_envelope.side.value.upper() == expected
    if strat is not None:
        return strat.plan_side().value.upper() == expected
    return True


def _resolve_initial_stop(
    cache_ord: object | None,
    item: PlanItemContract | None,
    strat: BaseArchetypeStrategy | None,
) -> Decimal:
    params = (
        cache_ord.exec_algorithm_params
        if (cache_ord is not None and hasattr(cache_ord, "exec_algorithm_params"))
        else None
    )
    if isinstance(params, Mapping) and (raw_px := params.get("stop_loss_price")):
        if (px := Decimal(str(raw_px))) > Decimal(0):
            return px
    if strat is not None and (conf := strat.confirmed_stop_price()):
        if conf > 0.0:
            return Decimal(str(conf))
    if item is not None:
        return item.risk_envelope.initial_stop_price
    return Decimal(0)


def resolve_plan_item_sleeve_id_or_none(item: PlanItemContract | None) -> StrategySleeveId | None:
    """Resolve `StrategySleeveId` from `PlanItemContract.sizing_trace` or `strategy_id`."""
    if item is None:
        return None
    for raw in (item.sizing_trace.get("sleeve_id"), item.strategy_id):
        if not raw:
            continue
        try:
            return StrategySleeveId(str(raw).strip().upper())
        except ValueError:
            continue
    return None


def _resolve_horizon_sessions(
    item: PlanItemContract | None,
    strat: BaseArchetypeStrategy | None,
) -> int:
    if item is not None:
        raw = item.sizing_trace.get("holding_horizon_sessions")
        if raw is not None and int(str(raw)) >= 1:
            return int(str(raw))
        return max(1, int(item.strategy_config.slow_window))
    if strat is not None:
        return max(1, int(strat._archetype_config.slow_window))
    return 20


@dataclass(frozen=True, slots=True)
class EntryFillRecordDeps:
    """Collaborators passed into `LiveEntryLotTracker.record_fill_from_event` (`<= 5` params)."""

    environment: Environment
    lots: LotLedgerPort
    strategies_by_symbol: Mapping[str, BaseArchetypeStrategy]
    cache: object | None = None


def _extract_fill_ids(event: object) -> tuple[str, str]:
    raw_cid = getattr(event, "client_order_id", None)
    cid = str(raw_cid).strip() if raw_cid else ""
    raw_inst = getattr(event, "instrument_id", None)
    inst_s = str(raw_inst).strip() if raw_inst else ""
    return cid, inst_s.split(".", 1)[0].strip().upper()


class LiveEntryLotTracker:
    """Persists real UUID `position_lots` via `LotLedger.record_entry_fill` on entry fills."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._plan_by_sym: dict[str, PlanItemContract] = {}
        self._lot_by_cid: dict[str, LotId] = {}
        self._lots_by_sym: dict[str, set[LotId]] = {}
        self._ledger_observed_syms: set[str] = set()
        self._seen_fills: set[str] = set()
        self._seen_queue: deque[str] = deque()

    def register_plan_items(self, plan_items: Sequence[PlanItemContract]) -> None:
        """Index active `PlanItemContract` records by normalized uppercase symbol."""
        with self._lock:
            for item in plan_items:
                self._plan_by_sym[item.symbol.strip().upper()] = item

    def _remember_lot(self, cid: str, sym: str, dedup: str, lot: LotId) -> LotId:
        self._lot_by_cid[cid] = lot
        self._lot_by_cid[_root_cid(cid)] = lot
        self._lots_by_sym.setdefault(sym, set()).add(lot)
        self._seen_fills.add(dedup)
        self._seen_queue.append(dedup)
        while len(self._seen_queue) > _MAX_SEEN_FILLS:
            self._seen_fills.discard(self._seen_queue.popleft())
        return lot

    def _evict_closed_symbol_lots_locked(self, sym: str) -> None:
        closed_lots = self._lots_by_sym.pop(sym, None)
        if not closed_lots:
            return
        stale_cids = [k for k, v in self._lot_by_cid.items() if v in closed_lots]
        for k in stale_cids:
            self._lot_by_cid.pop(k, None)

    def _cached_lot(self, cid: str, sym: str) -> LotId | None:
        if (hit := self._lot_by_cid.get(cid) or self._lot_by_cid.get(_root_cid(cid))) is not None:
            return hit
        sym_lots = self._lots_by_sym.get(sym)
        return next(iter(sym_lots)) if sym_lots and len(sym_lots) == 1 else None

    @staticmethod
    def _parse_linkage_elem(elem: object) -> FactorLinkageShare | None:
        if not isinstance(elem, Mapping) or not elem.get("factor_id"):
            return None
        share_v = float(elem.get("share", 0.0) or 0.0)
        return FactorLinkageShare(str(elem["factor_id"]), min(1.0, share_v)) if share_v > 0.0 else None

    @staticmethod
    def _extract_factor_linkage(item: object | None) -> tuple[FactorLinkageShare, ...]:
        if item is None:
            return ()
        sizing_trace = getattr(item, "sizing_trace", None)
        raw_link = sizing_trace.get("factor_linkage") if isinstance(sizing_trace, Mapping) else None
        if isinstance(raw_link, Sequence) and not isinstance(raw_link, (str, bytes)):
            parsed = [
                x
                for elem in raw_link
                if (x := LiveEntryLotTracker._parse_linkage_elem(elem)) is not None
            ]
            return tuple(parsed)
        strat_id = str(getattr(item, "strategy_id", "") or "").strip()
        return (FactorLinkageShare(strat_id, 1.0),) if strat_id else ()

    def _build_entry_fill(
        self,
        event: object,
        cache_ord: object | None,
        sym: str,
        deps: EntryFillRecordDeps,
    ) -> tuple[EntryFillView, str] | None:
        item, strat = self._plan_by_sym.get(sym), deps.strategies_by_symbol.get(sym)
        qty = _to_dec(getattr(event, "last_qty", None))
        px = _to_px(getattr(event, "last_px", None))
        ts_ns = _event_ts_ns(event)
        stop_px = _resolve_initial_stop(cache_ord, item, strat)
        if qty <= Decimal(0) or px <= Decimal(0) or stop_px <= Decimal(0):
            return None
        arch = StrategyArchetypeId(
            item.strategy_config.archetype_id.value if item is not None else strat.ARCHETYPE_ID.value
        )
        token = _fill_token(event, ts_ns, qty)
        cid_str = str(getattr(event, "client_order_id", "") or "").strip() or None
        view = EntryFillView(
            position_key=PositionKey(broker=BrokerId.ALPACA, environment=deps.environment, symbol=sym),
            archetype=arch,
            opened_session=datetime.fromtimestamp(ts_ns / 1_000_000_000, tz=_ET_ZONE).date(),
            horizon_sessions=_resolve_horizon_sessions(item, strat),
            filled_qty=qty,
            fill_price=px,
            initial_stop=stop_px,
            factor_linkage=self._extract_factor_linkage(item),
            plan_item_id=str(item.item_id) if item is not None else None,
            entry_client_order_id=cid_str,
            entry_trade_id=token,
        )
        return view, token

    def _record_entry_locked(
        self,
        event: object,
        cid: str,
        sym: str,
        deps: EntryFillRecordDeps,
    ) -> LotId | None:
        if is_synthetic_reconciliation_event(event, deps.cache):
            return None
        item, strat = self._plan_by_sym.get(sym), deps.strategies_by_symbol.get(sym)
        if item is None and strat is None:
            return None
        cache_ord = _lookup_cache_order(deps.cache, cid)
        if _has_exit_tag(cache_ord) or not _is_entry_side(event, item, strat):
            return None
        built = self._build_entry_fill(event, cache_ord, sym, deps)
        if built is None:
            return None
        view, token = built
        dedup = f"{cid}:{token}"
        if dedup in self._seen_fills:
            return self._cached_lot(cid, sym)
        lot = deps.lots.record_entry_fill(view, sleeve_id=resolve_plan_item_sleeve_id_or_none(item))
        return self._remember_lot(cid, sym, dedup, lot)

    def record_fill_from_event(
        self,
        event: object,
        deps: EntryFillRecordDeps,
    ) -> LotId | None:
        """Idempotently record a live entry fill into `LotLedger` and return its UUID `LotId`."""
        if not _is_fill_event(type(event).__name__.upper(), event):
            return None
        cid, sym = _extract_fill_ids(event)
        if not cid or not sym:
            return None
        with self._lock:
            return self._record_entry_locked(event, cid, sym, deps)

    def _lookup_cid_lot_locked(self, cid: str) -> LotId | None:
        if not cid:
            return None
        return self._lot_by_cid.get(cid) or self._lot_by_cid.get(_root_cid(cid))

    def resolve_open_lot_views(
        self,
        inst: InstrumentId,
        cid: str,
        environment: Environment,
        lots: LotLedgerPort,
    ) -> tuple[LotView, ...]:
        """Resolve open managed `LotView`s (exact `cid` match if open, else all open lots in FIFO order)."""
        sym = str(inst).strip().upper().split(".", 1)[0]
        key = PositionKey(BrokerId.ALPACA, environment, sym)
        managed = tuple(lv for lv in lots.open_lots_for_key(key) if lv.open_qty > Decimal(0))
        with self._lock:
            if (hit := self._lookup_cid_lot_locked(cid)) is not None:
                if matched := tuple(lv for lv in managed if lv.lot == hit):
                    return matched
            if managed:
                self._ledger_observed_syms.add(sym)
                self._lots_by_sym[sym] = {lv.lot for lv in managed}
            elif sym in self._ledger_observed_syms:
                self._evict_closed_symbol_lots_locked(sym)
            return managed

    def resolve_open_lot_ids(
        self,
        inst: InstrumentId,
        cid: str,
        environment: Environment,
        lots: LotLedgerPort,
    ) -> tuple[LotId, ...]:
        """Resolve all open managed `LotId`s in FIFO order (never returns empty on multi-lot)."""
        if views := self.resolve_open_lot_views(inst, cid, environment, lots):
            return tuple(lv.lot for lv in views)
        sym = str(inst).strip().upper().split(".", 1)[0]
        with self._lock:
            if (hit := self._lookup_cid_lot_locked(cid)) is not None:
                return (hit,)
            return tuple(self._lots_by_sym.get(sym, ()))

    def resolve_open_lot_id(
        self,
        inst: InstrumentId,
        cid: str,
        environment: Environment,
        lots: LotLedgerPort,
    ) -> LotId | None:
        """Resolve real UUID `LotId` by exact CID or unambiguous single open lot (never guess on multi-lot)."""
        sym = str(inst).strip().upper().split(".", 1)[0]
        with self._lock:
            if (hit := self._lookup_cid_lot_locked(cid)) is not None:
                return hit
            open_lots = lots.open_lots_for_key(
                PositionKey(broker=BrokerId.ALPACA, environment=environment, symbol=sym)
            )
            if len(open_lots) == 1:
                self._ledger_observed_syms.add(sym)
                self._lots_by_sym[sym] = {open_lots[0].lot}
                return open_lots[0].lot
            if len(open_lots) > 1:
                _log.warning(
                    "Ambiguous multi-lot (%d) for %s with cid=%r; refusing to guess open_lots[0]",
                    len(open_lots),
                    sym,
                    cid,
                )
                return None
            if sym in self._ledger_observed_syms:
                self._evict_closed_symbol_lots_locked(sym)
            sym_lots = self._lots_by_sym.get(sym)
            return next(iter(sym_lots)) if sym_lots and len(sym_lots) == 1 else None


__all__ = [
    "EntryFillRecordDeps",
    "LiveEntryLotTracker",
    "OrderFillAccumulator",
    "resolve_plan_item_sleeve_id_or_none",
]
