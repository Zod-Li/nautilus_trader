"""Cumulative fill accumulator, live `LotLedger` tracker, and `ComposableSleeveStrategy` wiring."""

from __future__ import annotations

import logging
import threading
from collections import deque
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from functools import partial
from zoneinfo import ZoneInfo

from quant_kernel.contracts import AccountSettlementMode
from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitAndStopKind
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import LotId
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import SizingDecision
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StrategySleeveId

from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import InstrumentId
from nautilus_trader.quant.contracts.control_intent import ExecutionLeaseGuardPort
from nautilus_trader.quant.contracts.directive import ComposableSleeveConfig
from nautilus_trader.quant.contracts.directive import HoldCarryOver
from nautilus_trader.quant.contracts.directive import LockedEntryItem
from nautilus_trader.quant.contracts.directive import SleeveRebalanceDirective
from nautilus_trader.quant.contracts.directive import TightenStopCarryOver
from nautilus_trader.quant.contracts.directive import canonical_entry_fill_token
from nautilus_trader.quant.contracts.directive import canonical_fill_timestamp_ns
from nautilus_trader.quant.contracts.directive import canonical_root_client_order_id
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.ports import BrokerPositionProbe
from nautilus_trader.quant.contracts.ports import EntryFillView
from nautilus_trader.quant.contracts.ports import EntryWindow
from nautilus_trader.quant.contracts.ports import EntryWindowAnchor
from nautilus_trader.quant.contracts.ports import ExitStatus
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import FactorLinkageShare
from nautilus_trader.quant.contracts.ports import LotLedgerPort
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.position_book import LivePositionBookPort
from nautilus_trader.quant.nodes._live_spine_co_decisions import (
    build_phase_a_decisions as _build_phase_a_decisions,
)
from nautilus_trader.quant.strategies._composable_sleeve_helpers import PortfolioBuyingPowerLedger
from nautilus_trader.quant.strategies._composable_sleeve_helpers import (
    execute_phase_b_on_strategy as _execute_phase_b_on_strategy,
)
from nautilus_trader.quant.strategies._composable_sleeve_helpers import (
    phase_b_bp_reservation_usd as _phase_b_bp_reservation_usd,
)
from nautilus_trader.quant.strategies._sleeve_symbol_slots import SleeveSymbolSlot
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.composable_sleeve_executor import (
    ComposableSleeveArchetypeStrategy,
)
from nautilus_trader.quant.strategies.composable_sleeve_executor import ComposableSleeveDeps
from nautilus_trader.quant.strategies.composable_sleeve_executor import ComposableSleeveStrategy
from nautilus_trader.quant.strategies.composable_sleeve_executor import SleeveExitRouterPort


_log = logging.getLogger(__name__)
_ET_ZONE = ZoneInfo("America/New_York")
_MAX_SEEN_FILLS = 4096
_EXIT_STOP_TAGS = frozenset(
    {"PROTECTIVE_STOP", "STOP_LOSS", "SAFE_EXIT", "DISASTER_STOP", "EXIT_ROUTER"}
)
_SETTLED_EXIT_STATUSES = frozenset(
    {
        ExitStatus.FILLED,
        ExitStatus.NOOP_ALREADY_FLAT,
        ExitStatus.NOOP_BROKER_STOP_WORKING,
        ExitStatus.FAILED_TERMINAL,
    }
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
                    self._cumulative_by_cid[cid] = self._cumulative_by_cid.get(cid, Decimal(0)) + inc
            return self._cumulative_by_cid.get(cid, Decimal(0))


def _tags_contain_exit(cache_ord: object) -> bool:
    tags = cache_ord.tags if hasattr(cache_ord, "tags") else ()
    return any(str(t).strip().upper() in _EXIT_STOP_TAGS for t in (tags or ()))


def _intent_is_exit(cache_ord: object) -> bool:
    params = cache_ord.exec_algorithm_params if hasattr(cache_ord, "exec_algorithm_params") else None
    return isinstance(params, Mapping) and str(params.get("intent") or "").strip().upper().startswith("EXIT")


def _has_exit_tag(cache_ord: object | None) -> bool:
    if cache_ord is None:
        return False
    if hasattr(cache_ord, "is_reduce_only") and cache_ord.is_reduce_only:
        return True
    return _tags_contain_exit(cache_ord) or _intent_is_exit(cache_ord)


def _is_entry_side(event: object, item: PlanItemContract | None, strat: BaseArchetypeStrategy | None) -> bool:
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
    params = cache_ord.exec_algorithm_params if (cache_ord is not None and hasattr(cache_ord, "exec_algorithm_params")) else None
    if isinstance(params, Mapping) and (raw_px := params.get("stop_loss_price")):
        if (px := Decimal(str(raw_px))) > Decimal(0):
            return px
    if strat is not None and (conf := strat.confirmed_stop_price()):
        if conf > 0.0:
            return Decimal(str(conf))
    if item is not None:
        return item.risk_envelope.initial_stop_price
    return Decimal(0)


_DEFAULT_EXIT_KIND_BY_SLEEVE: dict[StrategySleeveId, ExitAndStopKind] = {
    StrategySleeveId.CROSS_SECTIONAL_CORE_1D: ExitAndStopKind.ALPHA_RANK_DECAY_PLUS_DISASTER_STOP,
    StrategySleeveId.EVENT_PEAD_CATALYST_1D: ExitAndStopKind.HORIZON_TIME_PLUS_CHANDELIER_STOP,
    StrategySleeveId.SHORT_HORIZON_REVERSAL_1D: ExitAndStopKind.EQUILIBRIUM_CROSS_PLUS_DISASTER_STOP,
    StrategySleeveId.INTRADAY_MICROSTRUCTURE_15M: ExitAndStopKind.ALPHA_RANK_DECAY_PLUS_DISASTER_STOP,
}


def _resolve_sleeve_id(item: PlanItemContract | None) -> StrategySleeveId | None:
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


def _resolve_sleeve_exit_kind(
    item: PlanItemContract,
    sid: StrategySleeveId,
) -> ExitAndStopKind:
    raw = item.sizing_trace.get("exit_kind")
    if raw:
        try:
            return ExitAndStopKind(str(raw).strip().upper())
        except ValueError:
            pass
    return _DEFAULT_EXIT_KIND_BY_SLEEVE.get(sid, ExitAndStopKind.ALPHA_RANK_DECAY_PLUS_DISASTER_STOP)


def _resolve_horizon_sessions(item: PlanItemContract | None, strat: BaseArchetypeStrategy | None) -> int:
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
    cid = str(event.client_order_id).strip() if hasattr(event, "client_order_id") and event.client_order_id else ""
    inst_s = str(event.instrument_id).strip() if hasattr(event, "instrument_id") and event.instrument_id else ""
    return cid, inst_s.split(".", 1)[0].strip().upper()


class LiveEntryLotTracker:
    """Persists real UUID `position_lots` via `LotLedger.record_entry_fill` on entry fills."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._plan_by_sym: dict[str, PlanItemContract] = {}
        self._lot_by_cid: dict[str, LotId] = {}
        self._lots_by_sym: dict[str, set[LotId]] = {}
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
        raw_link = item.sizing_trace.get("factor_linkage")  # type: ignore[attr-defined]
        if isinstance(raw_link, Sequence) and not isinstance(raw_link, (str, bytes)):
            return tuple(x for elem in raw_link if (x := LiveEntryLotTracker._parse_linkage_elem(elem)) is not None)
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
        lot = deps.lots.record_entry_fill(view, sleeve_id=_resolve_sleeve_id(item))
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

    def resolve_open_lot_id(
        self, inst: InstrumentId, cid: str, environment: Environment, lots: LotLedgerPort,
    ) -> LotId | None:
        """Resolve real UUID `LotId` by exact CID or unambiguous single open lot (never guess on multi-lot)."""
        sym = str(inst).strip().upper().split(".", 1)[0]
        with self._lock:
            if cid and (hit := self._lot_by_cid.get(cid) or self._lot_by_cid.get(_root_cid(cid))) is not None:
                return hit
            open_lots = lots.open_lots_for_key(PositionKey(broker=BrokerId.ALPACA, environment=environment, symbol=sym))
            if len(open_lots) == 1:
                self._lots_by_sym[sym] = {open_lots[0].lot}
                return open_lots[0].lot
            if len(open_lots) > 1:
                _log.warning("Ambiguous multi-lot (%d) for %s with cid=%r; refusing to guess open_lots[0]", len(open_lots), sym, cid)
                return None
            sym_lots = self._lots_by_sym.get(sym)
            return next(iter(sym_lots)) if sym_lots and len(sym_lots) == 1 else None


@dataclass(frozen=True, slots=True)
class SleeveWiringInput:
    """Bundled dependencies for `wire_composable_sleeves_for_runtime` (`<= 5` params)."""

    environment: Environment
    book: LivePositionBookPort
    lots: LotLedgerPort
    exit_router: SleeveExitRouterPort
    probe: BrokerPositionProbe
    lease_guard: ExecutionLeaseGuardPort
    now_instant: SessionInstant
    mode_decision: ModeDecision | None
    stop_tightener: object | None = None
    carry_over_decisions: Sequence[Mapping[str, object]] = ()
    free_cash_bp_usd: Decimal | None = None
    settlement_mode: AccountSettlementMode = AccountSettlementMode.ZERO_LEVERAGE_MARGIN_ACCOUNT


def _build_entry_window(item: PlanItemContract, now_instant: SessionInstant) -> EntryWindow:
    env = item.risk_envelope
    arch = StrategyArchetypeId(item.strategy_config.archetype_id.value)
    collar = (
        env.limit_collar_atr
        if env.limit_collar_atr > Decimal(0)
        else (Decimal("0.10") if arch is StrategyArchetypeId.MEAN_REVERSION else Decimal("0.25"))
    )
    expires_at = (
        env.valid_until.astimezone(_ET_ZONE)
        if env.valid_until.tzinfo is not None
        else env.valid_until.replace(tzinfo=_ET_ZONE)
    )
    return EntryWindow(
        anchor=EntryWindowAnchor.FIRST_SIGNAL_BAR_CLOSE,
        opens_at=now_instant.now_et,
        expires_at=expires_at,
        limit_collar_atr=collar,
    )


def _build_locked_entry_item(item: PlanItemContract, sleeve_id: StrategySleeveId, now_instant: SessionInstant) -> LockedEntryItem:
    env = item.risk_envelope
    floor_raw, rank_raw, worst_raw = item.sizing_trace.get("adverse_drop_floor_price"), item.sizing_trace.get("phase_b_release_rank"), item.sizing_trace.get("worst_limit_price")
    qty_f, notional_f = float(env.target_qty), float(item.reserved_notional_usd or env.target_notional_usd)
    limit_px = Decimal(str(worst_raw)) if (worst_raw is not None and str(worst_raw).strip()) else (env.target_notional_usd / env.target_qty if env.target_qty > Decimal(0) else Decimal(1))
    return LockedEntryItem(
        plan_item_id=str(item.item_id), symbol=item.symbol.upper(), archetype=StrategyArchetypeId(item.strategy_config.archetype_id.value),
        entry_window=_build_entry_window(item, now_instant), worst_limit_price=limit_px, stop_price=env.initial_stop_price,
        sizing=SizingDecision(approved=qty_f > 0.0 and notional_f > 0.0, qty=qty_f, notional_usd=notional_f),
        sleeve_id=sleeve_id, phase_b_release_rank=int(str(rank_raw)) if rank_raw is not None else None,
        adverse_drop_floor_price=Decimal(str(floor_raw)) if floor_raw is not None else None,
    )


def _resolve_sleeve_defaults(
    first_item: PlanItemContract | None,
    sid: StrategySleeveId,
    all_plan_items: Sequence[PlanItemContract],
) -> tuple[ExitAndStopKind, str, str]:
    if first_item is not None:
        return (
            _resolve_sleeve_exit_kind(first_item, sid),
            first_item.strategy_config.bar_timeframe,
            str(first_item.plan_id),
        )
    exit_kind = _DEFAULT_EXIT_KIND_BY_SLEEVE.get(sid, ExitAndStopKind.ALPHA_RANK_DECAY_PLUS_DISASTER_STOP)
    bar_tf = "15m" if sid is StrategySleeveId.INTRADAY_MICROSTRUCTURE_15M else "1d"
    bp_id = str(all_plan_items[0].plan_id) if all_plan_items else f"exit-only:{sid.value}"
    return exit_kind, bar_tf, bp_id


def _bind_sleeve_symbol_executors(
    sleeve_strat: ComposableSleeveStrategy,
    directive: SleeveRebalanceDirective,
    pairs: list[tuple[PlanItemContract, BaseArchetypeStrategy]],
) -> None:
    sleeve_strat.reset_symbol_executors()
    sleeve_strat.slot_manager.reset_slots()
    for item, sym_strat in pairs:
        sym_strat.bind_exit_and_stop_kind(directive.exit_kind)
        if isinstance(sym_strat, SleeveSymbolSlot):
            sleeve_strat.slot_manager.register_slot(sym_strat)
        elif isinstance(sym_strat, ComposableSleeveArchetypeStrategy):
            sym_strat.bind_sleeve_strategy(sleeve_strat)
            sym_strat._active_directive = directive
        else:
            sym_strat.bind_sleeve_coordinator(True)
            sleeve_strat.register_symbol_executor(item.symbol.upper(), partial(_execute_phase_b_on_strategy, sym_strat))


def _instantiate_sleeve_singleton(
    wiring: SleeveWiringInput,
    sid: StrategySleeveId,
    pairs: list[tuple[PlanItemContract, BaseArchetypeStrategy]],
    all_plan_items: Sequence[PlanItemContract],
    reuse_ctx: tuple[ComposableSleeveStrategy | None, PortfolioBuyingPowerLedger | None] = (None, None),
) -> ComposableSleeveStrategy:
    existing, shared_ledger = reuse_ctx
    exit_kind, bar_tf, blueprint_id = _resolve_sleeve_defaults(pairs[0][0] if pairs else None, sid, all_plan_items)
    sleeve_strat = existing or ComposableSleeveStrategy(
        ComposableSleeveConfig(sleeve_id=sid, broker=BrokerId.ALPACA, environment=wiring.environment, bar_timeframe=bar_tf),
        ComposableSleeveDeps(
            book=wiring.book, lots=wiring.lots, exit_router=wiring.exit_router, probe=wiring.probe,
            lease_guard=wiring.lease_guard, stop_tightener=wiring.stop_tightener,  # type: ignore[arg-type]
            settlement_mode=wiring.settlement_mode, buying_power_ledger=shared_ledger,
        ),
    )
    if wiring.mode_decision is not None:
        sleeve_strat.bind_mode_decision(wiring.mode_decision)
    sleeve_strat.bind_buying_power_ledger(shared_ledger)
    sleeve_strat.bind_settlement_mode(wiring.settlement_mode)
    phase_a_exits = _build_phase_a_decisions(sid, wiring.book, all_plan_items, wiring.now_instant, wiring.carry_over_decisions)
    entries_b = tuple(_build_locked_entry_item(it, sid, wiring.now_instant) for it, _ in pairs)
    directive = SleeveRebalanceDirective(
        sleeve_id=sid, blueprint_id=blueprint_id, exit_kind=exit_kind, phase_a_exits=phase_a_exits, phase_b_entries=entries_b,
    )
    has_pending_exits = any(not isinstance(dec, (HoldCarryOver, TightenStopCarryOver)) for dec in phase_a_exits)
    full_entry_bp = sum((_phase_b_bp_reservation_usd(it) for it in entries_b), Decimal(0))
    bp = Decimal(0) if (shared_ledger is not None or has_pending_exits) else full_entry_bp
    _bind_sleeve_symbol_executors(sleeve_strat, directive, pairs)
    sleeve_strat.apply_sleeve_directive(directive, wiring.now_instant, released_buying_power_usd=bp)
    return sleeve_strat


def _include_open_book_sleeves(
    wiring: SleeveWiringInput,
    grouped: dict[StrategySleeveId, list[tuple[PlanItemContract, BaseArchetypeStrategy]]],
) -> None:
    for pos in wiring.book.open_positions_now():
        if pos.key.environment != wiring.environment:
            continue
        for lot_view in pos.lots:
            if lot_view.sleeve_id is not None:
                grouped.setdefault(lot_view.sleeve_id, [])


def _retire_inactive_sleeves(
    prev: Mapping[StrategySleeveId, ComposableSleeveStrategy],
    active_ids: Mapping[StrategySleeveId, object],
) -> None:
    for old_sid, old_sleeve in prev.items():
        if old_sid not in active_ids:
            old_sleeve.clear_active_directive()
            old_sleeve.reset_symbol_executors()
            old_sleeve.slot_manager.reset_slots()


def _build_shared_bp_ledger(
    wiring: SleeveWiringInput,
    prev: Mapping[StrategySleeveId, ComposableSleeveStrategy],
) -> PortfolioBuyingPowerLedger | None:
    if wiring.free_cash_bp_usd is None:
        return None
    same_day = [
        sl._deps.buying_power_ledger.available_usd
        for sl in prev.values()
        if getattr(sl, "_active_session_date", None) == wiring.now_instant.trading_session
        and sl._deps.buying_power_ledger is not None
    ]
    eff_bp = min([wiring.free_cash_bp_usd, *same_day]) if same_day else wiring.free_cash_bp_usd
    return PortfolioBuyingPowerLedger(eff_bp, wiring.settlement_mode)


def wire_composable_sleeves_for_runtime(
    wiring: SleeveWiringInput,
    plan_items: Sequence[PlanItemContract],
    strategies: Sequence[BaseArchetypeStrategy],
    existing_sleeves: Mapping[StrategySleeveId, ComposableSleeveStrategy] | None = None,
) -> dict[StrategySleeveId, ComposableSleeveStrategy]:
    """Instantiate or reuse mounted singleton `ComposableSleeveStrategy` per active OR open-book sleeve."""
    by_sym = {item.symbol.upper(): item for item in plan_items}
    grouped: dict[StrategySleeveId, list[tuple[PlanItemContract, BaseArchetypeStrategy]]] = {}
    for strat in strategies:
        sym = str(strat.instrument_id).split(".", 1)[0].strip().upper()
        if (item := by_sym.get(sym)) is None:
            continue
        if isinstance(strat, SleeveSymbolSlot):
            grouped.setdefault(strat.sleeve_id, []).append((item, strat))  # type: ignore[arg-type]
            continue
        explicit_sid = _resolve_sleeve_id(item)
        if not isinstance(strat, ComposableSleeveArchetypeStrategy) and explicit_sid is None:
            continue
        grouped.setdefault(explicit_sid or StrategySleeveId.CROSS_SECTIONAL_CORE_1D, []).append((item, strat))
    _include_open_book_sleeves(wiring, grouped)
    prev = existing_sleeves or {}
    shared_ledger = _build_shared_bp_ledger(wiring, prev)
    _retire_inactive_sleeves(prev, grouped)
    return {
        sid: _instantiate_sleeve_singleton(wiring, sid, pairs, plan_items, (prev.get(sid), shared_ledger))
        for sid, pairs in grouped.items()
    }


def _fallback_estimate_ticket_proceeds(sleeve: ComposableSleeveStrategy, ticket: ExitTicket) -> Decimal:
    try:
        probe_res = sleeve._deps.probe.probe(ticket.position_key)
        if probe_res.last_or_bid_price is not None and probe_res.last_or_bid_price > Decimal(0):
            return ticket.requested_qty * probe_res.last_or_bid_price
    except Exception as exc:
        _log.debug("Probe estimate for exit proceeds fell back to entry price: %s", exc)
    for lot_id in ticket.lot_ids:
        entry = sleeve._lot_index.get(lot_id)
        lot_v = entry[1] if isinstance(entry, tuple) else entry
        if lot_v is not None and lot_v.avg_entry_price > Decimal(0):
            return ticket.requested_qty * lot_v.avg_entry_price
    return Decimal(0)


def _estimate_ticket_released_proceeds(
    sleeve: ComposableSleeveStrategy,
    ticket: ExitTicket,
) -> Decimal:
    """Return actual recorded fill proceeds from `ExitRouter` first; fallback to probe/entry only for stub routers."""
    rec_fn = getattr(sleeve._deps.exit_router, "recorded_fill_proceeds", None)
    if callable(rec_fn) and (actual := rec_fn(ticket.ticket_id)) is not None:
        return max(Decimal(0), Decimal(str(actual)))
    return _fallback_estimate_ticket_proceeds(sleeve, ticket) if ticket.requested_qty > Decimal(0) else Decimal(0)


def _sleeve_owns_ticket(sleeve: ComposableSleeveStrategy, ticket: ExitTicket) -> bool:
    if ticket.ticket_id in sleeve._pending_phase_a_tickets or any(lid in sleeve._lot_index for lid in ticket.lot_ids):
        return True
    return any(p.position_key == ticket.position_key for p in sleeve._pending_phase_a_tickets.values())


def _settle_ticket_on_sleeve(sleeve: ComposableSleeveStrategy, ticket: ExitTicket, is_planned_fill: bool, now: SessionInstant) -> None:
    proceeds = _estimate_ticket_released_proceeds(sleeve, ticket) if is_planned_fill else Decimal(0)
    key_or_id = ticket.ticket_id if ticket.ticket_id in sleeve._pending_phase_a_tickets else ticket.position_key
    sleeve.on_phase_a_exit_settled(key_or_id, released_proceeds_usd=proceeds, now=now)


def notify_sleeves_on_exit_tickets(
    sleeves: Mapping[StrategySleeveId, ComposableSleeveStrategy],
    tickets: Sequence[ExitTicket],
    now: SessionInstant,
) -> None:
    """Propagate terminal `ExitTicket` settlements and released proceeds exclusively to owning sleeves."""
    if not sleeves or not tickets:
        return
    for ticket in tickets:
        if ticket.status not in _SETTLED_EXIT_STATUSES:
            continue
        is_planned_fill = ticket.status == ExitStatus.FILLED and ticket.reason != ExitReason.STOP_BREACH
        for sleeve in sleeves.values():
            if _sleeve_owns_ticket(sleeve, ticket):
                _settle_ticket_on_sleeve(sleeve, ticket, is_planned_fill, now)
