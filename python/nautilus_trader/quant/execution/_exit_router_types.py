"""Internal broker adapter protocols and runtime tracking types for `ExitRouter`."""

from __future__ import annotations

from dataclasses import dataclass
from dataclasses import field
from decimal import ROUND_DOWN
from decimal import Decimal
from enum import StrEnum
from typing import Protocol

from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import PositionKey

from nautilus_trader.quant.contracts.ports import OrderEventView


class OrderCancelStatus(StrEnum):
    """Outcome of a cancel request sent to the broker adapter."""

    ACCEPTED = "ACCEPTED"
    TOO_LATE_TO_CANCEL = "TOO_LATE_TO_CANCEL"
    ALREADY_TERMINAL = "ALREADY_TERMINAL"
    REJECTED = "REJECTED"


class OrderSubmitStatus(StrEnum):
    """Outcome of an exit or protective-stop order submission."""

    ACCEPTED = "ACCEPTED"
    REJECTED_STOP_ABOVE_MARKET = "REJECTED_STOP_ABOVE_MARKET"
    REJECTED_INSUFFICIENT_QTY = "REJECTED_INSUFFICIENT_QTY"
    REJECTED_WASH_TRADE = "REJECTED_WASH_TRADE"
    REJECTED_OTHER = "REJECTED_OTHER"


@dataclass(frozen=True, slots=True)
class OrderCancelAck:
    """Broker response to an order cancellation request."""

    status: OrderCancelStatus
    detail: str = ""


@dataclass(frozen=True, slots=True)
class OrderSubmitResult:
    """Broker response to an exit or protective-stop order submission."""

    status: OrderSubmitStatus
    venue_order_id: str = ""
    client_order_id: str = ""
    detail: str = ""


class ExitBrokerAdapter(Protocol):
    """Execution port used by `ExitRouter` to cancel open orders and place exits/stops."""

    def cancel_order(
        self,
        key: PositionKey,
        venue_order_id: str,
        client_order_id: str,
    ) -> OrderCancelAck:
        """Cancel a specific working order on the venue."""
        ...

    def submit_market_sell(
        self,
        key: PositionKey,
        qty: Decimal,
        client_order_id: str,
    ) -> OrderSubmitResult:
        """Submit an RTH `DAY` market sell order."""
        ...

    def submit_moo_sell(
        self,
        key: PositionKey,
        qty: Decimal,
        client_order_id: str,
    ) -> OrderSubmitResult:
        """Submit an opening auction (`opg`) market sell order."""
        ...

    def submit_gtc_stop_sell(
        self,
        key: PositionKey,
        qty: Decimal,
        stop_price: Decimal,
        client_order_id: str,
    ) -> OrderSubmitResult:
        """Submit a GTC protective stop sell order."""
        ...

    def query_order_by_client_id(
        self,
        key: PositionKey,
        client_order_id: str,
    ) -> OrderEventView | None:
        """Query latest broker status for `client_order_id`, if supported."""
        ...


class CancelFollowup(StrEnum):
    """Action to take once pending open-order cancellations settle."""

    SUBMIT_RTH_MARKET = "SUBMIT_RTH_MARKET"
    SUBMIT_MOO = "SUBMIT_MOO"
    REARM_GTC_STOP = "REARM_GTC_STOP"


@dataclass
class TicketRuntimeState:
    """Per-ticket transient timers and retry tracking held in `ExitRouter`."""

    phase_started_ns: int
    last_action_ns: int
    naked_started_ns: int | None = None
    probe_error_started_ns: int | None = None
    moo_late_alert_sent: bool = False
    too_late_to_cancel: bool = False
    pending_cancel_cids: tuple[str, ...] = ()
    defective_stop_cancel_cids: tuple[str, ...] = ()
    cancel_followup: CancelFollowup = CancelFollowup.SUBMIT_RTH_MARKET
    active_client_order_id: str = ""
    active_stop_floor: Decimal | None = None
    clamped_emergency_stop_px: Decimal | None = None
    rearm_attempts: int = 0
    noop_recheck_deadline_ns: int | None = None
    noop_force_market: bool = False
    recorded_fills_by_cid: dict[str, Decimal] = field(default_factory=dict)
    total_recorded_fill_qty: Decimal = Decimal(0)
    total_recorded_fill_notional_usd: Decimal = Decimal(0)
    last_reject_open_cids: frozenset[str] = field(default_factory=frozenset)
    reject_cancel_retries: int = 0
    last_cancel_saw_already_terminal: bool = False


def tick_size_rule_612(price: Decimal) -> Decimal:
    """Return SEC Rule 612 minimum tick (`$0.01` >= `$1`, `$0.0001` < `$1`)."""
    return Decimal("0.01") if price >= Decimal("1.00") else Decimal("0.0001")


def quantize_rule_612(price: Decimal) -> Decimal:
    """Quantize a stop/limit price downward to the legal SEC Rule 612 tick."""
    tick = tick_size_rule_612(price)
    return price.quantize(tick, rounding=ROUND_DOWN)


def exit_reason_priority(reason: ExitReason) -> int:
    """Return deterministic priority rank (smaller number = higher urgency)."""
    order = {
        ExitReason.STOP_BREACH: 0,
        ExitReason.PROTECTIVE_COVERAGE_UNRECOVERABLE: 1,
        ExitReason.HUMAN_FLATTEN: 2,
        ExitReason.THESIS_INVALIDATED_SEVERE: 3,
        ExitReason.CIRCUIT_DEMOTED: 4,
        ExitReason.HORIZON_MATURITY: 5,
        ExitReason.ALPHA_RANK_DECAY: 6,
        ExitReason.PORTFOLIO_REBALANCE_TRIM: 7,
    }
    return order[reason]
