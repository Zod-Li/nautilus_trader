"""Nautilus `BaseArchetypeStrategy` adapter for `StrategyArchetypeId.COMPOSABLE_SLEEVE`."""

from __future__ import annotations

from datetime import time
from decimal import Decimal
from typing import TYPE_CHECKING

from quant_kernel.contracts import ExitAndStopKind
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import OrderClass
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import join_mode_decisions
from quant_kernel.contracts import permits

from nautilus_trader.model import Bar
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.directive import LockedEntryItem
from nautilus_trader.quant.contracts.directive import SleeveRebalanceDirective
from nautilus_trader.quant.contracts.models import StrategyArchetypeId as ModelStrategyArchetypeId
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.strategies._composable_sleeve_helpers import AdverseDropStatus
from nautilus_trader.quant.strategies._composable_sleeve_helpers import PhaseBDispatchOutcome
from nautilus_trader.quant.strategies._composable_sleeve_helpers import clamp_wide_disaster_stop
from nautilus_trader.quant.strategies._composable_sleeve_helpers import evaluate_adverse_drop
from nautilus_trader.quant.strategies._composable_sleeve_helpers import execute_phase_b_on_strategy
from nautilus_trader.quant.strategies._composable_sleeve_helpers import phase_b_bp_reservation_usd
from nautilus_trader.quant.strategies._composable_sleeve_helpers import (
    session_instant_from_bar as _session_instant_from_bar,
)
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig
from nautilus_trader.quant.strategies.entry_models import EntrySignalRequest


if TYPE_CHECKING:
    from nautilus_trader.quant.strategies.composable_sleeve_executor import ComposableSleeveStrategy
    from nautilus_trader.quant.strategies.composable_sleeve_executor import PhaseBDispatchOrder
    from nautilus_trader.quant.strategies.composable_sleeve_executor import PhaseBWaterfillResult

_PHASE_B_RELEASE_ET = time(9, 45, 0)


class ComposableSleeveArchetypeConfig(BaseArchetypeStrategyConfig):
    """Nautilus `StrategyConfig` wrapper for `StrategyArchetypeId.COMPOSABLE_SLEEVE`."""

    ARCHETYPE_ID = ModelStrategyArchetypeId.COMPOSABLE_SLEEVE


class ComposableSleeveArchetypeStrategy(BaseArchetypeStrategy):
    """Nautilus `BaseArchetypeStrategy` adapter registered for `COMPOSABLE_SLEEVE`."""

    def __init__(self, config: ComposableSleeveArchetypeConfig) -> None:
        super().__init__(config)
        self.bind_exit_and_stop_kind(ExitAndStopKind.ALPHA_RANK_DECAY_PLUS_DISASTER_STOP)
        self._sleeve_strategy: ComposableSleeveStrategy | None = None
        self._active_directive: SleeveRebalanceDirective | None = None
        self._dispatched_item_ids: set[str] = set()
        self._standalone_mode_decision: ModeDecision | None = None
        self._standalone_bp_usd: Decimal | None = None

    def bind_mode_decision(self, decision: ModeDecision | None) -> None:
        """Bind `ModeDecision` on base entry dispatcher and standalone/bound sleeve strategy."""
        super().bind_mode_decision(decision)
        self._standalone_mode_decision = decision
        if self._sleeve_strategy is not None:
            self._sleeve_strategy.bind_mode_decision(decision)

    def bind_sleeve_strategy(self, sleeve: ComposableSleeveStrategy) -> None:
        """Bind underlying `ComposableSleeveStrategy` singleton with monotonic mode lattice join."""
        self._sleeve_strategy = sleeve
        if (merged := join_mode_decisions(self._standalone_mode_decision, getattr(sleeve, "_mode_decision", None))) is not None:
            self.bind_mode_decision(merged)
        if sym := self._symbol_from_instrument_id(self._archetype_config.instrument_id):
            sleeve.register_symbol_executor(sym, self.submit_phase_b_dispatch)

    def submit_phase_b_dispatch(
        self, dispatch: PhaseBDispatchOrder, _now: SessionInstant
    ) -> PhaseBDispatchOutcome:
        """Execute a Phase-B dispatch approved by the singleton `ComposableSleeveStrategy`."""
        return execute_phase_b_on_strategy(self, dispatch, _now)

    def apply_sleeve_directive(
        self, directive: SleeveRebalanceDirective, now: SessionInstant, released_buying_power_usd: Decimal = Decimal(0),
    ) -> tuple[ExitTicket, ...]:
        """Apply sleeve directive, enforce `exit_kind` Chandelier gating, and run Phase-A."""
        self._active_directive = directive
        self.bind_exit_and_stop_kind(directive.exit_kind)
        if self._sleeve_strategy is not None:
            return self._sleeve_strategy.apply_sleeve_directive(directive, now, released_buying_power_usd=released_buying_power_usd)
        self._standalone_bp_usd = max(Decimal(0), released_buying_power_usd)
        return ()

    def on_phase_a_exit_settled(
        self, key_or_ticket_id: PositionKey | str, released_proceeds_usd: Decimal = Decimal(0), now: SessionInstant | None = None,
    ) -> PhaseBWaterfillResult | None:
        """Forward Phase-A exit settlement to bound `ComposableSleeveStrategy`."""
        return self._sleeve_strategy.on_phase_a_exit_settled(key_or_ticket_id, released_proceeds_usd, now=now) if self._sleeve_strategy is not None else None

    def _dispatch_primary_bar_entry(self, bar: Bar, item: LockedEntryItem) -> bool:
        close_dec = Decimal(str(bar.close.as_double()))
        drop_status = evaluate_adverse_drop(close_dec, item.adverse_drop_floor_price)
        if drop_status is AdverseDropStatus.DATA_UNAVAILABLE:
            return False
        self._dispatched_item_ids.add(item.plan_item_id)
        if drop_status is AdverseDropStatus.BREACHED:
            self._entry_dispatcher.clear_armed_signal()
            return False
        eff_stop = clamp_wide_disaster_stop(item.worst_limit_price, item.stop_price)
        req = EntrySignalRequest(order_side=OrderSide.BUY, bar=bar, reference_price=float(close_dec), stop_loss_price=float(eff_stop), tags=("COMPOSABLE_SLEEVE",))
        return bool(self.dispatch_entry_signal(req))

    def _select_standalone_entry(self, directive: SleeveRebalanceDirective) -> tuple[LockedEntryItem, Decimal] | None:
        sym = self._symbol_from_instrument_id(self._archetype_config.instrument_id)
        if self._standalone_mode_decision is not None and not permits(self._standalone_mode_decision, sym, OrderClass.NEW_ENTRY):
            return None
        item = next((it for it in directive.phase_b_entries if it.symbol == sym), None)
        if item is None or item.plan_item_id in self._dispatched_item_ids or not item.sizing.approved:
            return None
        req_bp = phase_b_bp_reservation_usd(item)
        return None if (self._standalone_bp_usd is not None and req_bp > self._standalone_bp_usd) else (item, req_bp)

    def evaluate_primary_bar(self, bar: Bar) -> None:
        """Execute bound sleeve Phase-B waterfill and single-instrument disaster-stop entry signal."""
        if self._sleeve_strategy is not None:
            self._sleeve_strategy.on_bar(bar)
            return
        directive = self._active_directive
        if directive is None or self._in_warmup:
            return
        instant = _session_instant_from_bar(bar)
        if instant.now_et.time() < _PHASE_B_RELEASE_ET or not instant.is_rth_open:
            return
        if (selected := self._select_standalone_entry(directive)) is None:
            return
        item, req_bp = selected
        if self._dispatch_primary_bar_entry(bar, item) and self._standalone_bp_usd is not None:
            self._standalone_bp_usd = max(Decimal(0), self._standalone_bp_usd - req_bp)


__all__ = [
    "ComposableSleeveArchetypeConfig",
    "ComposableSleeveArchetypeStrategy",
]
