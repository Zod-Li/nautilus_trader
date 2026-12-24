"""Composable sleeve runtime wiring for `LiveSafetySpine` (re-exports lot tracker helpers)."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from decimal import Decimal
from functools import partial
from zoneinfo import ZoneInfo

from quant_kernel.contracts import AccountSettlementMode
from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitAndStopKind
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import SizingDecision
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StrategySleeveId

from nautilus_trader.quant.contracts.control_intent import ExecutionLeaseGuardPort
from nautilus_trader.quant.contracts.directive import ComposableSleeveConfig
from nautilus_trader.quant.contracts.directive import HoldCarryOver
from nautilus_trader.quant.contracts.directive import LockedEntryItem
from nautilus_trader.quant.contracts.directive import SleeveRebalanceDirective
from nautilus_trader.quant.contracts.directive import TightenStopCarryOver
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.ports import BrokerPositionProbe
from nautilus_trader.quant.contracts.ports import EntryWindow
from nautilus_trader.quant.contracts.ports import EntryWindowAnchor
from nautilus_trader.quant.contracts.ports import ExitStatus
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import LotLedgerPort
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.position_book import LivePositionBookPort
from nautilus_trader.quant.nodes._live_spine_co_decisions import (
    build_phase_a_decisions as _build_phase_a_decisions,
)
from nautilus_trader.quant.nodes._live_spine_lot_tracker import (
    EntryFillRecordDeps as EntryFillRecordDeps,
)
from nautilus_trader.quant.nodes._live_spine_lot_tracker import (
    LiveEntryLotTracker as LiveEntryLotTracker,
)
from nautilus_trader.quant.nodes._live_spine_lot_tracker import (
    OrderFillAccumulator as OrderFillAccumulator,
)
from nautilus_trader.quant.nodes._live_spine_lot_tracker import (
    resolve_plan_item_sleeve_id_or_none as _resolve_sleeve_id,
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
_SETTLED_EXIT_STATUSES = frozenset(
    {
        ExitStatus.FILLED,
        ExitStatus.NOOP_ALREADY_FLAT,
        ExitStatus.NOOP_BROKER_STOP_WORKING,
        ExitStatus.FAILED_TERMINAL,
    }
)

_DEFAULT_EXIT_KIND_BY_SLEEVE: dict[StrategySleeveId, ExitAndStopKind] = {
    StrategySleeveId.CROSS_SECTIONAL_CORE_1D: ExitAndStopKind.ALPHA_RANK_DECAY_PLUS_DISASTER_STOP,
    StrategySleeveId.EVENT_PEAD_CATALYST_1D: ExitAndStopKind.HORIZON_TIME_PLUS_CHANDELIER_STOP,
    StrategySleeveId.SHORT_HORIZON_REVERSAL_1D: ExitAndStopKind.EQUILIBRIUM_CROSS_PLUS_DISASTER_STOP,
    StrategySleeveId.INTRADAY_MICROSTRUCTURE_15M: ExitAndStopKind.ALPHA_RANK_DECAY_PLUS_DISASTER_STOP,
}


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
    cash_reserve_pct: Decimal = Decimal("0.20")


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


def _build_locked_entry_item(
    item: PlanItemContract,
    sleeve_id: StrategySleeveId,
    now_instant: SessionInstant,
) -> LockedEntryItem:
    env = item.risk_envelope
    floor_raw = item.sizing_trace.get("adverse_drop_floor_price")
    rank_raw = item.sizing_trace.get("phase_b_release_rank")
    worst_raw = item.sizing_trace.get("worst_limit_price")
    qty_f = float(env.target_qty)
    notional_f = float(item.reserved_notional_usd or env.target_notional_usd)
    if worst_raw is not None and str(worst_raw).strip():
        limit_px = Decimal(str(worst_raw))
    elif env.target_qty > Decimal(0):
        limit_px = env.target_notional_usd / env.target_qty
    else:
        limit_px = Decimal(1)
    return LockedEntryItem(
        plan_item_id=str(item.item_id),
        symbol=item.symbol.upper(),
        archetype=StrategyArchetypeId(item.strategy_config.archetype_id.value),
        entry_window=_build_entry_window(item, now_instant),
        worst_limit_price=limit_px,
        stop_price=env.initial_stop_price,
        sizing=SizingDecision(approved=qty_f > 0.0 and notional_f > 0.0, qty=qty_f, notional_usd=notional_f),
        sleeve_id=sleeve_id,
        phase_b_release_rank=int(str(rank_raw)) if rank_raw is not None else None,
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
            cash_reserve_pct=wiring.cash_reserve_pct,
        ),
    )
    if wiring.mode_decision is not None:
        sleeve_strat.bind_mode_decision(wiring.mode_decision)
    sleeve_strat.bind_buying_power_ledger(shared_ledger)
    sleeve_strat.bind_settlement_mode(wiring.settlement_mode, cash_reserve_pct=wiring.cash_reserve_pct)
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


def _resolve_monotonic_settlement_mode(
    wiring: SleeveWiringInput,
    prev: Mapping[StrategySleeveId, ComposableSleeveStrategy],
) -> AccountSettlementMode:
    if wiring.settlement_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT:
        return AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
    for sl in prev.values():
        if getattr(sl, "_active_session_date", None) != wiring.now_instant.trading_session:
            continue
        ledger = sl._deps.buying_power_ledger
        if sl._deps.settlement_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT or (
            ledger is not None and ledger.settlement_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
        ):
            return AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
    return wiring.settlement_mode


def _build_shared_bp_ledger(
    wiring: SleeveWiringInput,
    prev: Mapping[StrategySleeveId, ComposableSleeveStrategy],
) -> PortfolioBuyingPowerLedger | None:
    if wiring.free_cash_bp_usd is None:
        return None
    same_day_ledgers = [
        sl._deps.buying_power_ledger
        for sl in prev.values()
        if getattr(sl, "_active_session_date", None) == wiring.now_instant.trading_session
        and sl._deps.buying_power_ledger is not None
    ]
    eff_bp = (
        min([wiring.free_cash_bp_usd, *(lg.available_usd for lg in same_day_ledgers)])
        if same_day_ledgers
        else wiring.free_cash_bp_usd
    )
    eff_mode = _resolve_monotonic_settlement_mode(wiring, prev)
    return PortfolioBuyingPowerLedger(eff_bp, eff_mode, cash_reserve_pct=wiring.cash_reserve_pct)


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
    eff_wiring = replace(wiring, settlement_mode=_resolve_monotonic_settlement_mode(wiring, prev))
    shared_ledger = _build_shared_bp_ledger(eff_wiring, prev)
    _retire_inactive_sleeves(prev, grouped)
    return {
        sid: _instantiate_sleeve_singleton(eff_wiring, sid, pairs, plan_items, (prev.get(sid), shared_ledger))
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


__all__ = [
    "EntryFillRecordDeps",
    "LiveEntryLotTracker",
    "OrderFillAccumulator",
    "SleeveWiringInput",
    "notify_sleeves_on_exit_tickets",
    "wire_composable_sleeves_for_runtime",
]
