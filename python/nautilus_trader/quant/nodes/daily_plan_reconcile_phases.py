"""Orthogonal 4+1 rollover lifecycle state-transition phase handlers for `DailyPlanReconciler`."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import date
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Any

from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import _to_decimal
from nautilus_trader.quant.nodes.live_node_runtime_helpers import emit_critical_instrument_alert
from nautilus_trader.quant.nodes.live_node_runtime_helpers import trip_critical_freeze
from nautilus_trader.quant.nodes.live_node_types import InstrumentCriticalAlert
from nautilus_trader.quant.nodes.live_node_types import LiveReconcileStopPolicy
from nautilus_trader.quant.nodes.live_node_types import OrderSubmissionPolicy
from nautilus_trader.quant.nodes.live_node_types import ReloadStopMode
from nautilus_trader.quant.nodes.live_node_types import ResolvedInstrumentEntry
from nautilus_trader.quant.nodes.live_node_types import RolloverLifecycleState
from nautilus_trader.quant.nodes.live_node_types import SymbolRolloverDecision
from nautilus_trader.quant.nodes.live_node_types import ThesisExitDispatchMode
from nautilus_trader.quant.strategies._sleeve_symbol_slots import SleeveSymbolSlot
from nautilus_trader.quant.strategies._sleeve_symbol_slots import (
    instantiate_execution_handle_from_contract,
)
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.base import OrderPricingMode
from nautilus_trader.quant.strategies.base import StrategyContractBuildOptions
from nautilus_trader.quant.strategies.base import StrategyProtectiveStopPolicy


if TYPE_CHECKING:
    from nautilus_trader.model import Bar
    from nautilus_trader.quant.contracts.execution_seams import PlanGateBackend
    from nautilus_trader.quant.governance.telemetry_actor import PostgresTelemetryActor


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ReconcileExecutionContext:
    """Shared read-only and collaborator execution context for the 4+1 rollover phases."""

    trading_date: date
    backend: PlanGateBackend | None
    telemetry_actor: PostgresTelemetryActor | None
    strategies_by_symbol: dict[str, BaseArchetypeStrategy]
    plan_items_by_symbol: dict[str, PlanItemContract]
    stopped_symbols: set[str]
    resolved_instruments: Mapping[str, ResolvedInstrumentEntry]
    warmup_loader: Callable[[str, BaseArchetypeStrategy, Mapping[str, Sequence[Bar]] | None], int]
    mount_strategy_fn: Callable[[BaseArchetypeStrategy], None]
    bind_warmup_fn: Callable[[BaseArchetypeStrategy], None]
    warmup_bars_by_symbol: Mapping[str, Sequence[Bar]] | None
    order_submission: OrderSubmissionPolicy
    protective_stop: LiveReconcileStopPolicy
    exit_dispatch_mode: ThesisExitDispatchMode
    reload_stop_mode: ReloadStopMode
    dsn: str | None
    stop_strategy_fn: Callable[[str, BaseArchetypeStrategy], None] | None = None


@dataclass(frozen=True, slots=True)
class PhaseSymbolInputs:
    """Normalized per-symbol inputs for orthogonal lifecycle state dispatch."""

    symbol: str
    position_qty: Decimal
    strategy: BaseArchetypeStrategy | None
    prior_item: PlanItemContract | None
    planned_item: PlanItemContract | None
    is_vetoed: bool


@dataclass(frozen=True, slots=True)
class PhaseTransitionOutcome:
    """Result emitted by a lifecycle phase handler."""

    decision: SymbolRolloverDecision | None
    newly_mounted: bool = False


def _build_contract_options(
    order_submission: OrderSubmissionPolicy,
    protective_stop: LiveReconcileStopPolicy,
) -> StrategyContractBuildOptions:
    pricing_mode = (
        OrderPricingMode.COLLARED_LIMIT
        if order_submission is OrderSubmissionPolicy.LIMIT_COLLARED
        else OrderPricingMode.MARKET_NO_COLLAR
    )
    stop_policy = (
        StrategyProtectiveStopPolicy.REQUIRED
        if protective_stop is LiveReconcileStopPolicy.SUBMIT_GTC_STOP
        else StrategyProtectiveStopPolicy.DISABLED
    )
    return StrategyContractBuildOptions(
        pricing_mode=pricing_mode,
        stop_policy=stop_policy,
        execution_delay_bars=0,
    )


def apply_instrument_degradation_flags(
    strategy: BaseArchetypeStrategy | None,
    inst_entry: ResolvedInstrumentEntry | None,
) -> None:
    """Apply resolved instrument degradation or halt protections onto a mounted strategy."""
    if strategy is None or inst_entry is None:
        return
    if inst_entry.status == "DEGRADED_CACHED_INSTRUMENT":
        strategy.enter_carry_over_exit_only_mode()
    elif inst_entry.status == "VENUE_HALTED_FROZEN":
        strategy.mark_instrument_halted()
        strategy.enter_carry_over_exit_only_mode()


def resolve_monotonic_stop_and_tp(
    side: PlanSide, prior_stop: Decimal, candidate_stop: Decimal, candidate_tp: Decimal | None,
) -> tuple[Decimal, Decimal | None]:
    """Enforce monotonic `STOP_DRIFT` stop tightening and clear any crossed take-profit target."""
    if prior_stop > Decimal(0):
        tightened = max(prior_stop, candidate_stop) if side == PlanSide.LONG else min(prior_stop, candidate_stop)
    else:
        tightened = candidate_stop
    return tightened, BaseArchetypeStrategy._clear_crossed_take_profit(side, tightened, candidate_tp)


def build_fallback_carry_over_contract(
    symbol: str, strategy: BaseArchetypeStrategy | None, pos_qty: Decimal,
) -> PlanItemContract:
    """Synthesize a carry-over `PlanItemContract` from an already-mounted strategy when PG history lacks one."""
    del pos_qty
    if strategy is None:
        raise ValueError(f"Cannot build carry-over contract for {symbol} without prior PlanItemContract or mounted Strategy")
    cfg, env = strategy.archetype_config, strategy.risk_envelope
    if env is None:
        raise ValueError(f"Cannot build carry-over contract for {symbol}: mounted Strategy has no PlanRiskEnvelope")
    inst_str = str(cfg.instrument_id)
    venue = inst_str.split(".", 1)[1].strip().upper() if "." in inst_str else "ALPACA"
    return PlanItemContract(
        item_id=uuid.uuid4(), plan_id=uuid.uuid4(), symbol=symbol, venue=venue, broker="alpaca",
        asset_class="US_EQUITY", strategy_id=f"{cfg.ARCHETYPE_ID.value}-{symbol[:8]}",
        strategy_config=cfg.archetype_contract, risk_envelope=env,
        sizing_trace={"source": "daily_plan_reconciler_carry_over"}, status="EXPIRED", filled_qty=env.approved_qty_cap,
    )


def _mount_carry_over_strategy(
    ctx: ReconcileExecutionContext,
    symbol: str,
    contract: PlanItemContract,
    pos_qty: Decimal,
) -> BaseArchetypeStrategy:
    options = _build_contract_options(ctx.order_submission, ctx.protective_stop)
    strat = instantiate_execution_handle_from_contract(contract, options=options)
    if ctx.telemetry_actor is not None and hasattr(strat, "bind_telemetry_actor"):
        strat.bind_telemetry_actor(ctx.telemetry_actor)
    strat.set_tracked_position_signed_qty(pos_qty)
    if not isinstance(strat, SleeveSymbolSlot):
        ctx.mount_strategy_fn(strat)
    elif ctx.backend is not None and hasattr(ctx.backend, "register_plan_sync_callback"):
        ctx.backend.register_plan_sync_callback(strat.on_plan_item_sync_delta)
    ctx.strategies_by_symbol[symbol] = strat  # type: ignore[assignment]
    ctx.stopped_symbols.discard(symbol)
    return strat  # type: ignore[return-value]


def _mount_new_entry_strategy(
    ctx: ReconcileExecutionContext,
    symbol: str,
    contract: PlanItemContract,
) -> BaseArchetypeStrategy:
    options = _build_contract_options(ctx.order_submission, ctx.protective_stop)
    strat = instantiate_execution_handle_from_contract(contract, options=options)
    if ctx.telemetry_actor is not None and hasattr(strat, "bind_telemetry_actor"):
        strat.bind_telemetry_actor(ctx.telemetry_actor)
    if hasattr(strat, "bind_warmup_loader"):
        ctx.bind_warmup_fn(strat)  # type: ignore[arg-type]
    if not isinstance(strat, SleeveSymbolSlot):
        ctx.mount_strategy_fn(strat)
    elif ctx.backend is not None and hasattr(ctx.backend, "register_plan_sync_callback"):
        ctx.backend.register_plan_sync_callback(strat.on_plan_item_sync_delta)
    ctx.strategies_by_symbol[symbol] = strat  # type: ignore[assignment]
    ctx.stopped_symbols.discard(symbol)
    return strat  # type: ignore[return-value]


def _upsert_runtime_plan_item(
    ctx: ReconcileExecutionContext,
    symbol: str,
    item: PlanItemContract,
    reserved_qty: Decimal,
) -> None:
    if ctx.backend is not None and hasattr(ctx.backend, "upsert_runtime_plan_item"):
        from nautilus_trader.quant.nodes._live_spine_co_decisions import resolve_strategy_owner_id

        owner_id = resolve_strategy_owner_id(ctx.strategies_by_symbol.get(symbol))
        ctx.backend.upsert_runtime_plan_item(item, reserved_qty=reserved_qty, owner_strategy_id=owner_id)
    ctx.plan_items_by_symbol[symbol] = item


def _matches_strategy_identity(
    ctx: ReconcileExecutionContext,
    symbol: str,
    strat: BaseArchetypeStrategy | None,
    new_item: PlanItemContract,
) -> bool:
    if strat is None or symbol in ctx.stopped_symbols:
        return False
    cfg = strat.archetype_config
    return (
        new_item.strategy_config.archetype_id == cfg.ARCHETYPE_ID
        and getattr(cfg, "bar_timeframe", None) == new_item.strategy_config.bar_timeframe
    )


def _can_reuse_open_strategy(
    ctx: ReconcileExecutionContext,
    inputs: PhaseSymbolInputs,
    new_item: PlanItemContract,
) -> bool:
    strat = inputs.strategy
    return (
        _matches_strategy_identity(ctx, inputs.symbol, strat, new_item)
        and strat is not None
        and strat.archetype_config.plan_side == new_item.risk_envelope.side
    )


def _resolve_renewed_envelope(inputs: PhaseSymbolInputs, new_item: PlanItemContract) -> PlanRiskEnvelope:
    strat_tightest = inputs.strategy.current_tightest_stop_price() if inputs.strategy is not None else None
    if strat_tightest is not None and strat_tightest > Decimal(0):
        prior_stop = strat_tightest
    elif inputs.prior_item is not None:
        prior_stop = inputs.prior_item.risk_envelope.initial_stop_price
    else:
        prior_stop = Decimal(0)

    cand_env = new_item.risk_envelope
    if prior_stop <= Decimal(0):
        return cand_env
    tightened_stop, renewed_tp = resolve_monotonic_stop_and_tp(
        cand_env.side, prior_stop, cand_env.initial_stop_price, cand_env.take_profit_price,
    )
    return replace(cand_env, initial_stop_price=tightened_stop, take_profit_price=renewed_tp)


def _resolve_carry_over_base_or_fail_exit(
    ctx: ReconcileExecutionContext, inputs: PhaseSymbolInputs, strat: BaseArchetypeStrategy | None,
) -> PlanItemContract | None:
    try:
        return inputs.prior_item or build_fallback_carry_over_contract(inputs.symbol, strat, inputs.position_qty)
    except ValueError as contract_exc:
        logger.critical(
            "Cannot isolate State-4 THESIS_INVALIDATED_EXIT carry-over for %s (missing contract and mounted strategy): %s",
            inputs.symbol, contract_exc,
        )
        trip_critical_freeze(
            ctx.backend, ctx.dsn or getattr(ctx.backend, "dsn", None),
            event_type="CARRY_OVER_CONTRACT_MISSING", symbol=inputs.symbol, reason=str(contract_exc),
        )
        if strat is not None:
            strat.trigger_thesis_invalidated_exit(
                execute_immediately=(ctx.exit_dispatch_mode is ThesisExitDispatchMode.EXECUTE_IMMEDIATELY),
                reason_tag="THESIS_INVALIDATED_EXIT",
            )
        return None


def _handle_missing_state3_contract(
    ctx: ReconcileExecutionContext, inputs: PhaseSymbolInputs, strat: BaseArchetypeStrategy | None, exc: ValueError,
) -> PhaseTransitionOutcome:
    sym, pos_qty = inputs.symbol, inputs.position_qty
    logger.critical("Cannot build State-3 CARRY_OVER_EXIT_ONLY contract for %s (missing contract and mounted strategy): %s", sym, exc)
    emit_critical_instrument_alert(
        ctx.dsn or getattr(ctx.backend, "dsn", None),
        InstrumentCriticalAlert(
            event_type="CARRY_OVER_CONTRACT_MISSING", symbol=sym,
            title=f"Missing State-3 carry-over contract for open position {sym}", body=str(exc),
            payload={"symbol": sym, "pos_qty": str(pos_qty), "trading_date": ctx.trading_date.isoformat(), "state": "CARRY_OVER_EXIT_ONLY"},
        ),
    )
    if strat is not None:
        strat.enter_carry_over_exit_only_mode()
    return PhaseTransitionOutcome(decision=None, newly_mounted=False)


def handle_thesis_invalidated_exit(
    ctx: ReconcileExecutionContext, inputs: PhaseSymbolInputs,
) -> PhaseTransitionOutcome:
    """Execute State-4 `THESIS_INVALIDATED_EXIT` (`ORPHAN_EXIT`) two-phase safe liquidation."""
    sym, pos_qty, strat, prior_item = inputs.symbol, inputs.position_qty, inputs.strategy, inputs.prior_item
    needs_mount = (strat is None or sym in ctx.stopped_symbols) and prior_item is not None
    if needs_mount and prior_item is not None and ctx.reload_stop_mode is not ReloadStopMode.DEFER_TO_OWNER_LOOP:
        strat = _mount_carry_over_strategy(ctx, sym, prior_item, pos_qty)

    apply_instrument_degradation_flags(strat, ctx.resolved_instruments.get(sym))
    base_contract = _resolve_carry_over_base_or_fail_exit(ctx, inputs, strat)
    if base_contract is None:
        return PhaseTransitionOutcome(decision=None, newly_mounted=needs_mount)

    invalidated_env = replace(base_contract.risk_envelope, approved_qty_cap=Decimal(0))
    invalidated_item = replace(base_contract, risk_envelope=invalidated_env, status="EXPIRED", filled_qty=abs(pos_qty))
    _upsert_runtime_plan_item(ctx, sym, invalidated_item, abs(pos_qty))

    exit_cid: str | None = None
    eff_stop: Decimal | None = invalidated_item.risk_envelope.initial_stop_price
    if strat is not None:
        eff_stop = strat.current_tightest_stop_price() or eff_stop
        exit_cid = strat.trigger_thesis_invalidated_exit(
            execute_immediately=(ctx.exit_dispatch_mode is ThesisExitDispatchMode.EXECUTE_IMMEDIATELY),
            reason_tag="THESIS_INVALIDATED_EXIT",
        )

    decision = SymbolRolloverDecision(
        symbol=sym, state=RolloverLifecycleState.THESIS_INVALIDATED_EXIT, previous_position_qty=pos_qty,
        plan_item=invalidated_item, effective_stop_price=eff_stop, warmup_bars_fed=0,
        safe_exit_triggered=(strat is not None), exit_order_id=exit_cid,
        rationale=(
            f"{sym} carries open position ({pos_qty}) and was VETOED/invalidated "
            f"on {ctx.trading_date.isoformat()} -> THESIS_INVALIDATED_EXIT (Two-Phase Safe Exit)"
        ),
    )
    return PhaseTransitionOutcome(decision=decision, newly_mounted=needs_mount)


def handle_renewed_active(ctx: ReconcileExecutionContext, inputs: PhaseSymbolInputs) -> PhaseTransitionOutcome:
    """Execute State-2 `RENEWED_ACTIVE` carry-over renewal with monotonic `STOP_DRIFT` tightening."""
    new_item = inputs.planned_item
    if new_item is None:
        raise ValueError(f"handle_renewed_active requires planned_item for {inputs.symbol}")
    sym, pos_qty, strat = inputs.symbol, inputs.position_qty, inputs.strategy
    if _can_reuse_open_strategy(ctx, inputs, new_item) and strat is not None:
        if strat.open_position_signed_qty() == Decimal(0):
            strat.set_tracked_position_signed_qty(pos_qty)
        renewed_env, newly_mounted = strat.apply_renewed_plan_item(new_item), False
    else:
        renewed_env, newly_mounted = _resolve_renewed_envelope(inputs, new_item), True
        if ctx.reload_stop_mode is not ReloadStopMode.DEFER_TO_OWNER_LOOP:
            strat = _mount_carry_over_strategy(ctx, sym, replace(new_item, risk_envelope=renewed_env), pos_qty)
    apply_instrument_degradation_flags(strat, ctx.resolved_instruments.get(sym))
    carried_reserved = max(new_item.filled_qty, abs(pos_qty))
    renewed_item = replace(new_item, risk_envelope=renewed_env, filled_qty=carried_reserved)
    effective_reserved_qty = carried_reserved if bool(renewed_item.sizing_trace.get("pyramid_enabled", False)) else max(carried_reserved, renewed_env.approved_qty_cap)
    _upsert_runtime_plan_item(ctx, sym, renewed_item, effective_reserved_qty)
    decision = SymbolRolloverDecision(
        symbol=sym, state=RolloverLifecycleState.RENEWED_ACTIVE, previous_position_qty=pos_qty,
        plan_item=renewed_item, effective_stop_price=renewed_env.initial_stop_price, warmup_bars_fed=0, safe_exit_triggered=False,
        rationale=f"{sym} carries open position ({pos_qty}) and is renewed in {ctx.trading_date.isoformat()} plan -> RENEWED_ACTIVE (monotonic stop={renewed_env.initial_stop_price})",
    )
    return PhaseTransitionOutcome(decision=decision, newly_mounted=newly_mounted)


def _mount_missing_carry_over_if_needed(ctx: ReconcileExecutionContext, inputs: PhaseSymbolInputs) -> BaseArchetypeStrategy | None:
    sym, strat, prior_item = inputs.symbol, inputs.strategy, inputs.prior_item
    if (strat is None or sym in ctx.stopped_symbols) and prior_item is not None and ctx.reload_stop_mode is not ReloadStopMode.DEFER_TO_OWNER_LOOP:
        return _mount_carry_over_strategy(ctx, sym, prior_item, inputs.position_qty)
    return strat


def handle_carry_over_exit_only(ctx: ReconcileExecutionContext, inputs: PhaseSymbolInputs) -> PhaseTransitionOutcome:
    """Execute State-3 `CARRY_OVER_EXIT_ONLY` exit-only transition (`approved_qty_cap=0`, monotonic stop)."""
    sym, pos_qty, prior_item = inputs.symbol, inputs.position_qty, inputs.prior_item
    strat = _mount_missing_carry_over_if_needed(ctx, inputs)
    apply_instrument_degradation_flags(strat, ctx.resolved_instruments.get(sym))
    try:
        base_contract = prior_item or build_fallback_carry_over_contract(sym, strat, pos_qty)
    except ValueError as contract_exc:
        return _handle_missing_state3_contract(ctx, inputs, strat, contract_exc)
    strat_tightest: Decimal | None = None
    if strat is not None:
        strat.enter_carry_over_exit_only_mode()
        strat_tightest = strat.current_tightest_stop_price()
    base_env = base_contract.risk_envelope
    eff_stop, carry_tp = resolve_monotonic_stop_and_tp(
        base_env.side, strat_tightest if strat_tightest is not None and strat_tightest > Decimal(0) else Decimal(0),
        base_env.initial_stop_price, base_env.take_profit_price,
    )
    carry_env = replace(base_env, initial_stop_price=eff_stop, take_profit_price=carry_tp, approved_qty_cap=Decimal(0))
    carry_over_item = replace(base_contract, risk_envelope=carry_env, status="EXPIRED", filled_qty=abs(pos_qty))
    _upsert_runtime_plan_item(ctx, sym, carry_over_item, abs(pos_qty))
    decision = SymbolRolloverDecision(
        symbol=sym, state=RolloverLifecycleState.CARRY_OVER_EXIT_ONLY, previous_position_qty=pos_qty,
        plan_item=carry_over_item, effective_stop_price=eff_stop, warmup_bars_fed=0, safe_exit_triggered=False,
        rationale=f"{sym} carries open position ({pos_qty}) and is absent from {ctx.trading_date.isoformat()} plan -> CARRY_OVER_EXIT_ONLY (new entries blocked, protective stop={eff_stop} active)",
    )
    return PhaseTransitionOutcome(decision=decision, newly_mounted=False)


def handle_new_active(ctx: ReconcileExecutionContext, inputs: PhaseSymbolInputs) -> PhaseTransitionOutcome:
    """Execute State-1 `NEW_ACTIVE` mount/reuse and historical warmup for a flat planned symbol."""
    new_item = inputs.planned_item
    if new_item is None:
        raise ValueError(f"handle_new_active requires planned_item for {inputs.symbol}")
    sym = inputs.symbol
    inst_entry = ctx.resolved_instruments.get(sym)
    if inst_entry is not None and inst_entry.status == "INSTRUMENT_UNRESOLVED":
        logger.warning("Isolating NEW_ENTRY %s during rollover: INSTRUMENT_UNRESOLVED (%s)", sym, inst_entry.reason)
        ctx.plan_items_by_symbol.pop(sym, None)
        return PhaseTransitionOutcome(decision=None, newly_mounted=False)
    can_reuse = _matches_strategy_identity(ctx, sym, inputs.strategy, new_item)
    newly_mounted, warmup_fed, strat = not can_reuse, 0, inputs.strategy
    if ctx.reload_stop_mode is not ReloadStopMode.DEFER_TO_OWNER_LOOP:
        if can_reuse and strat is not None:
            strat.apply_renewed_plan_item(new_item, enforce_monotonic_stop=False)
            if hasattr(strat, "reset_rolling_windows"):
                strat.reset_rolling_windows()
        else:
            strat = _mount_new_entry_strategy(ctx, sym, new_item)
        warmup_fed = ctx.warmup_loader(sym, strat, ctx.warmup_bars_by_symbol)
    _upsert_runtime_plan_item(ctx, sym, new_item, new_item.filled_qty)
    decision = SymbolRolloverDecision(
        symbol=sym, state=RolloverLifecycleState.NEW_ACTIVE, previous_position_qty=Decimal(0),
        plan_item=new_item, effective_stop_price=new_item.risk_envelope.initial_stop_price,
        warmup_bars_fed=warmup_fed, safe_exit_triggered=False,
        rationale=f"{sym} has 0 position and is newly active in {ctx.trading_date.isoformat()} plan -> NEW_ACTIVE (warmup_bars_fed={warmup_fed})",
    )
    return PhaseTransitionOutcome(decision=decision, newly_mounted=newly_mounted)


def handle_flat_retire(ctx: ReconcileExecutionContext, inputs: PhaseSymbolInputs) -> PhaseTransitionOutcome:
    """Retire and freeze any residual flat strategy absent or vetoed in today's plan."""
    sym, strat = inputs.symbol, inputs.strategy
    if strat is not None:
        strat.enter_carry_over_exit_only_mode()
        if ctx.stop_strategy_fn is not None:
            ctx.stop_strategy_fn(sym, strat)
        elif ctx.reload_stop_mode is ReloadStopMode.IMMEDIATE and hasattr(strat, "on_stop"):
            try:
                strat.on_stop()
                ctx.stopped_symbols.add(sym)
            except Exception as exc:
                logger.warning("Failed stopping retired flat strategy %s: %s", sym, exc)
    if ctx.backend is not None and hasattr(ctx.backend, "remove_runtime_plan_item"):
        ctx.backend.remove_runtime_plan_item(sym)
    ctx.plan_items_by_symbol.pop(sym, None)
    return PhaseTransitionOutcome(decision=None, newly_mounted=False)


def _is_side_flipped_open(position_qty: Decimal, planned_item: PlanItemContract | None) -> bool:
    if position_qty == Decimal(0) or planned_item is None:
        return False
    pside = planned_item.risk_envelope.side
    return (position_qty > Decimal(0) and pside == PlanSide.SHORT) or (position_qty < Decimal(0) and pside == PlanSide.LONG)


def reconcile_symbol_lifecycle(ctx: ReconcileExecutionContext, inputs: PhaseSymbolInputs) -> PhaseTransitionOutcome:
    """Route a single symbol cleanly through the orthogonal 4+1 rollover state machine."""
    has_open_pos = inputs.position_qty != Decimal(0)
    if has_open_pos and (inputs.is_vetoed or _is_side_flipped_open(inputs.position_qty, inputs.planned_item)):
        return handle_thesis_invalidated_exit(ctx, inputs)
    if has_open_pos and inputs.planned_item is not None:
        return handle_renewed_active(ctx, inputs)
    if has_open_pos:
        return handle_carry_over_exit_only(ctx, inputs)
    if inputs.planned_item is not None:
        return handle_new_active(ctx, inputs)
    return handle_flat_retire(ctx, inputs)


_OPEN_CARRY_STATES = (RolloverLifecycleState.RENEWED_ACTIVE, RolloverLifecycleState.CARRY_OVER_EXIT_ONLY, RolloverLifecycleState.THESIS_INVALIDATED_EXIT)
_RELOAD_TRIGGER_STATES = (RolloverLifecycleState.NEW_ACTIVE, RolloverLifecycleState.RENEWED_ACTIVE, RolloverLifecycleState.THESIS_INVALIDATED_EXIT)


def partition_vetoes_and_plan_items(
    resolved_items: Sequence[PlanItemContract], vetoed_symbols: Sequence[str],
) -> tuple[set[str], dict[str, PlanItemContract]]:
    """Partition resolved daily plan items into effective vetoes vs active symbol contracts."""
    vetoed_set = {str(s).strip().upper() for s in vetoed_symbols if str(s).strip()}
    new_items_by_symbol: dict[str, PlanItemContract] = {}
    for item in resolved_items:
        st = str(item.status or "").strip().upper()
        is_vetoed = (
            item.symbol in vetoed_set or st in ("VETOED", "INVALIDATED", "THESIS_INVALIDATED")
            or bool(item.sizing_trace.get("vetoed", False)) or bool(item.sizing_trace.get("thesis_invalidated", False))
        )
        if is_vetoed:
            vetoed_set.add(item.symbol)
        else:
            new_items_by_symbol[item.symbol] = item
    return vetoed_set, new_items_by_symbol


def prioritize_active_rollover_symbols(decisions: Sequence[SymbolRolloverDecision]) -> list[str]:
    """Order open/carry-over rollover symbols before flat newly-active entries for SIP sync."""
    return [d.symbol for d in decisions if d.state in _OPEN_CARRY_STATES] + [d.symbol for d in decisions if d.state not in _OPEN_CARRY_STATES]


def resolve_reconcile_reload_needed(
    prior_trading_date: date | None, trading_date: date,
    decisions: Sequence[SymbolRolloverDecision], newly_mounted: set[str],
) -> bool:
    """Return True when a trading date rollover or dynamic mount requires a LiveNode reload."""
    return (prior_trading_date is not None and trading_date != prior_trading_date) or any(
        d.state in _RELOAD_TRIGGER_STATES and d.symbol in newly_mounted for d in decisions
    )


def _apply_explicit_open_positions(
    strategies_by_symbol: Mapping[str, Any], pos_by_symbol: dict[str, Decimal], open_positions_by_symbol: Mapping[str, Any],
) -> None:
    for raw_sym, raw_qty in open_positions_by_symbol.items():
        norm_sym, qty_dec = str(raw_sym).strip().upper(), _to_decimal(raw_qty, "0")
        strat = strategies_by_symbol.get(norm_sym)
        if qty_dec != Decimal(0):
            pos_by_symbol[norm_sym] = qty_dec
            if strat is not None and strat.open_position_signed_qty() == Decimal(0):
                strat.set_tracked_position_signed_qty(qty_dec)
        else:
            pos_by_symbol.pop(norm_sym, None)
            if strat is not None:
                strat.set_tracked_position_signed_qty(Decimal(0))


def snapshot_prior_items_and_positions(
    strategies_by_symbol: Mapping[str, Any], plan_items_by_symbol: Mapping[str, PlanItemContract],
    backend: Any, vetoed_set: set[str], open_positions_by_symbol: Mapping[str, Any] | None,
) -> tuple[dict[str, PlanItemContract], dict[str, Decimal]]:
    """Snapshot prior plan items and signed open positions across strategies, backend, and overrides."""
    prior_items = dict(plan_items_by_symbol)
    if backend is not None and hasattr(backend, "get_plan_item"):
        for sym in set(strategies_by_symbol) | vetoed_set:
            if sym not in prior_items and (existing := backend.get_plan_item(sym)) is not None:
                prior_items[sym] = existing
    pos_by_symbol = {sym: qty for sym, strat in strategies_by_symbol.items() if (qty := strat.open_position_signed_qty()) != Decimal(0)}
    if open_positions_by_symbol is not None:
        _apply_explicit_open_positions(strategies_by_symbol, pos_by_symbol, open_positions_by_symbol)
    return prior_items, pos_by_symbol


__all__ = [
    "PhaseSymbolInputs", "PhaseTransitionOutcome", "ReconcileExecutionContext", "apply_instrument_degradation_flags",
    "build_fallback_carry_over_contract", "handle_carry_over_exit_only", "handle_flat_retire", "handle_new_active",
    "handle_renewed_active", "handle_thesis_invalidated_exit", "partition_vetoes_and_plan_items",
    "prioritize_active_rollover_symbols", "reconcile_symbol_lifecycle", "resolve_monotonic_stop_and_tp",
    "resolve_reconcile_reload_needed", "snapshot_prior_items_and_positions",
]
