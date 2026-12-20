"""Entry fill protection protocol enforcing `T_naked <= 60s` partial-fill stop coverage."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum

from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ExitTiming
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import WashTradePolicy

from nautilus_trader.quant.contracts.ports import ArmStopAction
from nautilus_trader.quant.contracts.ports import CancelRemainingEntryAction
from nautilus_trader.quant.contracts.ports import NoProtectionAction
from nautilus_trader.quant.contracts.ports import ProtectionAction
from nautilus_trader.quant.contracts.ports import ProtectionActionKind


_DEFAULT_T_NAKED_SECS = 60.0
_NS_PER_SEC = 1_000_000_000


class StopCoverageState(StrEnum):
    """Current broker stop protection status for a newly filled entry lot."""

    UNARMED = "UNARMED"
    ARMED = "ARMED"
    REJECTED = "REJECTED"


class EntryRemainderState(StrEnum):
    """Remaining unfilled entry order status on the venue."""

    NONE = "NONE"
    OPEN = "OPEN"
    CANCEL_PENDING = "CANCEL_PENDING"


class EntryProtectionPhase(StrEnum):
    """Single-ownership FSM phase for an active/partially filled entry record."""

    WORKING_UNFILLED = "WORKING_UNFILLED"
    PARTIAL_OPEN = "PARTIAL_OPEN"
    CANCELING_REMAINDER = "CANCELING_REMAINDER"
    ARMING_PENDING_ACK = "ARMING_PENDING_ACK"
    UNRECOVERABLE_WAIT_CANCEL = "UNRECOVERABLE_WAIT_CANCEL"
    UNRECOVERABLE_EXIT_DISPATCHED = "UNRECOVERABLE_EXIT_DISPATCHED"


class UnrecoverableEscalation(StrEnum):
    """Deterministic escalation disposition when stop coverage is unrecoverable."""

    NONE = "NONE"
    CANCEL_FIRST_AWAIT_TERMINAL = "CANCEL_FIRST_AWAIT_TERMINAL"
    DISPATCH_EXIT_NOW = "DISPATCH_EXIT_NOW"


@dataclass(frozen=True, slots=True)
class EntryProtectionContext:
    """Snapshot evaluated by `EntryProtectionProtocol` on fills and clock ticks."""

    lot: LotId
    position_key: PositionKey
    filled_qty: Decimal
    stop_price: Decimal
    first_fill_ns: int
    now_ns: int
    issued_session: date
    stop_state: StopCoverageState
    remainder_state: EntryRemainderState


@dataclass(frozen=True, slots=True)
class EntryProtectionPlan:
    """Deterministic ordered actions plus optional unrecoverable-exit escalation."""

    actions: tuple[ProtectionAction, ...]
    unrecoverable_exit: ExitIntent | None = None
    unrecoverable_escalation: UnrecoverableEscalation = UnrecoverableEscalation.NONE


class EntryProtectionProtocol:
    """Enforces `T_naked <= 60s` remainder cancellation and immediate protective stop arming."""

    def __init__(
        self,
        t_naked_secs: float = _DEFAULT_T_NAKED_SECS,
        wash_trade_policy: WashTradePolicy = WashTradePolicy.REJECT_OPPOSITE_OPEN,
    ) -> None:
        if t_naked_secs <= 0.0 or t_naked_secs > _DEFAULT_T_NAKED_SECS:
            raise ValueError(f"t_naked_secs must be in (0, 60]: {t_naked_secs}")
        self._t_naked_secs = float(t_naked_secs)
        self._wash_trade_policy = wash_trade_policy

    def evaluate(self, ctx: EntryProtectionContext) -> ProtectionAction:
        """Return the primary `ProtectionAction` for the current entry protection tick."""
        plan = self.plan_actions(ctx)
        if plan.actions:
            return plan.actions[0]
        return NoProtectionAction(kind=ProtectionActionKind.NONE)

    def _can_arm_stop(self, ctx: EntryProtectionContext, elapsed_secs: float) -> bool:
        if self._wash_trade_policy == WashTradePolicy.REJECT_OPPOSITE_OPEN:
            return ctx.remainder_state == EntryRemainderState.NONE
        return ctx.remainder_state != EntryRemainderState.OPEN or elapsed_secs >= self._t_naked_secs

    def _plan_unrecoverable(self, ctx: EntryProtectionContext) -> EntryProtectionPlan:
        cancel_actions = self._cancel_only_if_open(ctx)
        if (
            self._wash_trade_policy == WashTradePolicy.REJECT_OPPOSITE_OPEN
            and ctx.remainder_state != EntryRemainderState.NONE
        ):
            return EntryProtectionPlan(
                actions=cancel_actions,
                unrecoverable_exit=None,
                unrecoverable_escalation=UnrecoverableEscalation.CANCEL_FIRST_AWAIT_TERMINAL,
            )
        return EntryProtectionPlan(
            actions=cancel_actions,
            unrecoverable_exit=ExitIntent(
                lot=ctx.lot,
                position_key=ctx.position_key,
                requested_qty=ctx.filled_qty,
                reason=ExitReason.PROTECTIVE_COVERAGE_UNRECOVERABLE,
                timing=ExitTiming.NOW_IF_RTH_ELSE_NEXT_OPEN,
                issued_session=ctx.issued_session,
                issued_at_ns=ctx.now_ns,
            ),
            unrecoverable_escalation=UnrecoverableEscalation.DISPATCH_EXIT_NOW,
        )

    def plan_actions(self, ctx: EntryProtectionContext) -> EntryProtectionPlan:
        """Compute cancel-remainder + arm-stop actions or unrecoverable exit intent."""
        if ctx.filled_qty <= Decimal(0) or ctx.stop_state == StopCoverageState.ARMED:
            return EntryProtectionPlan(actions=(NoProtectionAction(kind=ProtectionActionKind.NONE),))
        if ctx.stop_state == StopCoverageState.REJECTED or ctx.stop_price <= Decimal(0):
            return self._plan_unrecoverable(ctx)
        elapsed_secs = max(0.0, (ctx.now_ns - ctx.first_fill_ns) / _NS_PER_SEC)
        actions: list[ProtectionAction] = []
        if ctx.remainder_state == EntryRemainderState.OPEN and elapsed_secs >= self._t_naked_secs:
            actions.append(CancelRemainingEntryAction(lot=ctx.lot, kind=ProtectionActionKind.CANCEL_REMAINING_ENTRY))
        if self._can_arm_stop(ctx, elapsed_secs):
            actions.append(ArmStopAction(lot=ctx.lot, stop_price=ctx.stop_price, kind=ProtectionActionKind.ARM_STOP))
        return EntryProtectionPlan(actions=tuple(actions) or (NoProtectionAction(kind=ProtectionActionKind.NONE),))

    @staticmethod
    def _cancel_only_if_open(ctx: EntryProtectionContext) -> tuple[ProtectionAction, ...]:
        if ctx.remainder_state == EntryRemainderState.OPEN:
            return (
                CancelRemainingEntryAction(
                    lot=ctx.lot,
                    kind=ProtectionActionKind.CANCEL_REMAINING_ENTRY,
                ),
            )
        return (NoProtectionAction(kind=ProtectionActionKind.NONE),)
