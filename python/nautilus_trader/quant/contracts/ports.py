"""Layer-2 LRC-A execution, probe, ledger, and entry-protection contracts."""

from __future__ import annotations

from dataclasses import dataclass
from dataclasses import field
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Literal
from typing import Protocol
from typing import runtime_checkable

from quant_kernel.contracts import BrokerExecutionProfile
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExecutionConfig
from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import HealthFactStore
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StrategyMechanismSpec


BrokerOrderSide = Literal["buy", "sell"]
BrokerOrderType = Literal["market", "limit", "stop", "stop_limit", "trailing_stop"]
BrokerOrderStatus = Literal[
    "new",
    "partially_filled",
    "filled",
    "done_for_day",
    "canceled",
    "expired",
    "replaced",
    "pending_cancel",
    "pending_replace",
    "accepted",
    "pending_new",
    "accepted_for_bidding",
    "stopped",
    "rejected",
    "suspended",
    "calculated",
    "held",
]

TERMINAL_BROKER_ORDER_STATUSES: frozenset[str] = frozenset(
    {"filled", "canceled", "expired", "replaced", "rejected", "done_for_day"}
)


class ExitStatus(StrEnum):
    """Deterministic `ExitRouter` ticket lifecycle states."""

    SCHEDULED_NEXT_OPEN = "SCHEDULED_NEXT_OPEN"
    CANCELING_OPEN_ORDERS = "CANCELING_OPEN_ORDERS"
    SUBMITTED_MOO = "SUBMITTED_MOO"
    SUBMITTED_MARKET = "SUBMITTED_MARKET"
    FILLED = "FILLED"
    NOOP_ALREADY_FLAT = "NOOP_ALREADY_FLAT"
    NOOP_BROKER_STOP_WORKING = "NOOP_BROKER_STOP_WORKING"
    REARMED_AFTER_FAILURE = "REARMED_AFTER_FAILURE"
    FAILED_TERMINAL = "FAILED_TERMINAL"


class TradingHaltState(StrEnum):
    """Exchange trading halt status for a symbol."""

    TRADING_NORMAL = "TRADING_NORMAL"
    HALTED_OR_PAUSED = "HALTED_OR_PAUSED"


@dataclass(frozen=True, slots=True)
class SessionInstant:
    """Point-in-time session clock snapshot."""

    trading_session: date
    now_et: datetime
    now_ns: int
    is_rth_open: bool


@runtime_checkable
class SessionCalendarView(Protocol):
    """Read-only calendar and halt status port."""

    def now_instant(self) -> SessionInstant:
        """Return current ET trading session instant."""
        ...

    def halt_state(self, symbol: str) -> TradingHaltState:
        """Return current trading halt state for `symbol`."""
        ...


@dataclass(frozen=True, slots=True)
class NoOrderPrice:
    """Market order with no stop or limit price."""


@dataclass(frozen=True, slots=True)
class StopOrderPrice:
    """Stop order trigger price."""

    stop_price: Decimal


@dataclass(frozen=True, slots=True)
class LimitOrderPrice:
    """Limit order price."""

    limit_price: Decimal


@dataclass(frozen=True, slots=True)
class StopLimitOrderPrice:
    """Stop-limit order trigger and limit prices."""

    stop_price: Decimal
    limit_price: Decimal


@dataclass(frozen=True, slots=True)
class TrailingStopOrderPrice:
    """Trailing stop order parameters (never qualifies as a fixed hard protective stop)."""

    hwm: Decimal | None = None
    trail_price: Decimal | None = None
    trail_percent: Decimal | None = None


OrderPriceSpec = (
    NoOrderPrice
    | StopOrderPrice
    | LimitOrderPrice
    | StopLimitOrderPrice
    | TrailingStopOrderPrice
)


@dataclass(frozen=True, slots=True)
class BrokerOpenOrderView:
    """Normalized broker open-order snapshot returned by `BrokerPositionProbe`."""

    venue_order_id: str
    side: BrokerOrderSide
    order_type: BrokerOrderType
    time_in_force: str
    status: BrokerOrderStatus
    remaining_qty: Decimal
    parent_venue_order_id: str = ""
    client_order_id: str = ""
    price_spec: OrderPriceSpec = field(default_factory=NoOrderPrice)

    @property
    def stop_price(self) -> Decimal | None:
        """Return stop price if order carries a stop trigger."""
        if isinstance(self.price_spec, (StopOrderPrice, StopLimitOrderPrice)):
            return self.price_spec.stop_price
        return None

    @property
    def limit_price(self) -> Decimal | None:
        """Return limit price if order carries a limit price."""
        if isinstance(self.price_spec, (LimitOrderPrice, StopLimitOrderPrice)):
            return self.price_spec.limit_price
        return None


@dataclass(frozen=True, slots=True)
class BrokerAccountSnapshot:
    """Fresh (<=2s RPC deadline, <=5s TTL) point-in-time broker account buying-power snapshot."""

    cash: Decimal
    equity: Decimal
    buying_power: Decimal
    settled_cash: Decimal
    account_type: Literal["CASH", "MARGIN"]
    observed_at_ns: int


@dataclass(frozen=True, slots=True)
class BrokerProbeResult:
    """Fresh (<=2s) point-in-time broker position and open-order probe snapshot."""

    key: PositionKey
    broker_qty: Decimal
    last_or_bid_price: Decimal | None
    halt_state: TradingHaltState
    open_orders: tuple[BrokerOpenOrderView, ...]
    observed_at_ns: int


class ProbeUnavailable(Exception):
    """Raised fail-closed when broker point probe times out or returns 5xx."""


@runtime_checkable
class BrokerPositionProbe(Protocol):
    """Direct broker REST point-probe port independent of Go projector and cache."""

    def probe(self, key: PositionKey) -> BrokerProbeResult:
        """Query live broker position and open orders for `key`."""
        ...

    def probe_account(self) -> BrokerAccountSnapshot | None:
        """Query live broker account snapshot (`None` for offline backtest probes)."""
        ...

    def invalidate_account_cache(self) -> None:
        """Invalidate any short-TTL cached account snapshot after settled proceeds change."""
        ...


@dataclass(frozen=True, slots=True)
class OrderEventView:
    """Normalized order status/fill update delivered to `ExitRouter`."""

    position_key: PositionKey
    client_order_id: str
    status: BrokerOrderStatus
    filled_qty: Decimal
    observed_at_ns: int
    venue_order_id: str = ""
    rejection_code: str = ""
    filled_avg_price: Decimal | None = None


class CancelFollowup(StrEnum):
    """Action to take once pending open-order cancellations settle."""

    SUBMIT_RTH_MARKET = "SUBMIT_RTH_MARKET"
    SUBMIT_MOO = "SUBMIT_MOO"
    REARM_GTC_STOP = "REARM_GTC_STOP"


@dataclass(frozen=True, slots=True)
class ExitTicket:
    """Persistent coalesced exit ticket tracked by `ExitTicketJournal`."""

    ticket_id: str
    dedup_key: str
    position_key: PositionKey
    lot_ids: tuple[LotId, ...]
    requested_qty: Decimal
    reason: ExitReason
    issued_session: date
    status: ExitStatus
    attempt: int
    broker_client_order_ids: tuple[str, ...]
    updated_at_ns: int
    cancel_followup: CancelFollowup | None = None
    phase_started_ns: int | None = None
    naked_started_ns: int | None = None
    clamped_emergency_stop_px: Decimal | None = None
    rearm_attempts: int | None = None
    noop_force_market: bool | None = None
    pending_cancel_cids: tuple[str, ...] = ()
    defective_stop_cancel_cids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class FactorLinkageShare:
    """Attribution linkage share of a lot to an alpha factor `(0, 1]`."""

    factor_id: str
    share: float


@dataclass(frozen=True, slots=True)
class EntryFillView:
    """Normalized entry execution fill delivered to `LotLedger` / `EntryProtectionProtocol`."""

    position_key: PositionKey
    archetype: StrategyArchetypeId
    opened_session: date
    horizon_sessions: int
    filled_qty: Decimal
    fill_price: Decimal
    initial_stop: Decimal
    factor_linkage: tuple[FactorLinkageShare, ...]
    plan_item_id: str | None
    entry_client_order_id: str | None = None
    entry_trade_id: str | None = None


@dataclass(frozen=True, slots=True)
class ExitFillView:
    """Normalized exit fill delivered to `LotLedger.record_exit_fill`."""

    lot: LotId
    filled_qty: Decimal
    fill_price: Decimal
    filled_at: datetime


class StopRatchetOutcome(StrEnum):
    """Outcome of a monotonic stop ratchet attempt."""

    RATCHETED = "RATCHETED"
    NOOP_NOT_HIGHER = "NOOP_NOT_HIGHER"


@dataclass(frozen=True, slots=True)
class StopRatchetResult:
    """Result of `LotLedger.ratchet_stop`."""

    lot: LotId
    outcome: StopRatchetOutcome
    effective_stop: Decimal
    stop_seq: int


@dataclass(frozen=True, slots=True)
class CorporateActionAdjustment:
    """Split / reverse-split adjustment bound to verified `corporate_actions.action_id`."""

    position_key: PositionKey
    corporate_action_id: int
    split_ratio: Decimal
    verified_broker_qty: Decimal


@runtime_checkable
class ExitTicketJournalPort(Protocol):
    """Persistence port for `ExitRouter` tickets."""

    def open_or_coalesce(self, intent: ExitIntent) -> ExitTicket:
        """Open a new ticket or coalesce into active `PositionKey` ticket."""
        ...

    def append_transition(self, ticket: ExitTicket) -> ExitTicket:
        """Append immutable state transition row for `ticket`."""
        ...

    def load_non_terminal(self, env: Environment) -> tuple[ExitTicket, ...]:
        """Load non-terminal tickets for startup recovery."""
        ...


@runtime_checkable
class LotLedgerPort(Protocol):
    """Authoritative position lot ledger port."""

    def record_entry_fill(self, fill: EntryFillView) -> LotId:
        """Create or append a managed lot from an entry fill."""
        ...

    def record_exit_fill(self, fill: ExitFillView) -> None:
        """Reduce open lot quantity from an exit fill."""
        ...

    def ratchet_stop(self, lot: LotId, new_stop: Decimal) -> StopRatchetResult:
        """Monotonically raise lot stop price."""
        ...

    def apply_corporate_action(self, adj: CorporateActionAdjustment) -> None:
        """Atomically adjust open lots and stops for a verified split action."""
        ...

    def declare_external(self, key: PositionKey, actor: str) -> None:
        """Mark an unmanaged position as explicitly external-declared."""
        ...


@dataclass(frozen=True, slots=True)
class ExitRouterDeps:
    """Bundled runtime dependencies for `ExitRouter` (keeps `__init__` <= 5 params)."""

    probe: BrokerPositionProbe
    journal: ExitTicketJournalPort
    lots: LotLedgerPort
    calendar: SessionCalendarView
    profile: BrokerExecutionProfile
    facts: HealthFactStore


class ProtectionActionKind(StrEnum):
    """Protective stop / partial-fill action returned by `EntryProtectionProtocol`."""

    NONE = "NONE"
    CANCEL_REMAINING_ENTRY = "CANCEL_REMAINING_ENTRY"
    ARM_STOP = "ARM_STOP"


@dataclass(frozen=True, slots=True)
class NoProtectionAction:
    """No protective action needed."""

    kind: ProtectionActionKind = ProtectionActionKind.NONE

    @property
    def lot(self) -> LotId | None:
        return None

    @property
    def stop_price(self) -> Decimal | None:
        return None


@dataclass(frozen=True, slots=True)
class CancelRemainingEntryAction:
    """Cancel remaining unfilled entry quantity within `T_naked`."""

    lot: LotId
    kind: ProtectionActionKind = ProtectionActionKind.CANCEL_REMAINING_ENTRY

    @property
    def stop_price(self) -> Decimal | None:
        return None


@dataclass(frozen=True, slots=True)
class ArmStopAction:
    """Arm GTC protective stop for accumulated filled shares."""

    lot: LotId
    stop_price: Decimal
    kind: ProtectionActionKind = ProtectionActionKind.ARM_STOP


ProtectionAction = NoProtectionAction | CancelRemainingEntryAction | ArmStopAction


class EntryWindowAnchor(StrEnum):
    """Anchor reference for intraday entry validity windows."""

    FIRST_SIGNAL_BAR_CLOSE = "FIRST_SIGNAL_BAR_CLOSE"


@dataclass(frozen=True, slots=True)
class EntryWindow:
    """Intraday entry validity window and collar ATR specification."""

    anchor: EntryWindowAnchor
    opens_at: datetime
    expires_at: datetime
    limit_collar_atr: Decimal

    @staticmethod
    def for_archetype(
        archetype: StrategyArchetypeId,
        session: SessionCalendarView,
        cfg: ExecutionConfig,
        *,
        spec: StrategyMechanismSpec | None = None,
    ) -> EntryWindow:
        """Construct `EntryWindow` anchored to RTH open + first bar (`09:45 ET`, `>= 10:15 ET` expiry)."""
        from zoneinfo import ZoneInfo

        inst = session.now_instant()
        resolved = StrategyArchetypeId(archetype)
        et_tz = inst.now_et.tzinfo or ZoneInfo("America/New_York")
        rth_open_et = datetime(
            inst.trading_session.year,
            inst.trading_session.month,
            inst.trading_session.day,
            9,
            30,
            tzinfo=et_tz,
        )
        bar_minutes = 15
        opens_at = max(inst.now_et, rth_open_et + timedelta(minutes=bar_minutes))
        ttl_bars = max(1, int(spec.entry_ttl_bars)) if spec is not None else max(1, int(cfg.entry_ttl_bars))
        min_expiry = rth_open_et + timedelta(minutes=45)
        expires_at = max(min_expiry, opens_at + timedelta(minutes=bar_minutes * ttl_bars))
        if spec is not None and float(spec.limit_collar_atr) > 0.0:
            collar = Decimal(str(spec.limit_collar_atr))
        else:
            collar = Decimal("0.10") if resolved is StrategyArchetypeId.MEAN_REVERSION else Decimal("0.25")
        return EntryWindow(
            anchor=EntryWindowAnchor.FIRST_SIGNAL_BAR_CLOSE,
            opens_at=opens_at,
            expires_at=expires_at,
            limit_collar_atr=collar,
        )


@runtime_checkable
class SafetySpineRuntimePort(Protocol):
    """Typed lifecycle hook interface for `LiveSafetySpineRuntime` consumed by `PostgresTelemetryActor`."""

    def start_timer(self, clock: object | None) -> None:
        """Register the periodic safety-spine clock timer."""
        ...

    def recover_on_startup(self, cache: object | None) -> None:
        """Execute startup recovery for exit tickets and lot ledger."""
        ...

    def on_clock_tick(self, now_ns: int | None = None) -> None:
        """Advance exit tickets, control intents, and lease renewal."""
        ...

    def on_nautilus_order_event(self, event: object) -> None:
        """Forward Nautilus order lifecycle events to `ExitRouter` and sleeves."""
        ...


__all__ = [
    "ArmStopAction",
    "BrokerAccountSnapshot",
    "BrokerOpenOrderView",
    "BrokerOrderSide",
    "BrokerOrderStatus",
    "BrokerOrderType",
    "BrokerPositionProbe",
    "BrokerProbeResult",
    "CancelFollowup",
    "CancelRemainingEntryAction",
    "CorporateActionAdjustment",
    "EntryFillView",
    "EntryWindow",
    "EntryWindowAnchor",
    "ExitFillView",
    "ExitRouterDeps",
    "ExitStatus",
    "ExitTicket",
    "ExitTicketJournalPort",
    "FactorLinkageShare",
    "LimitOrderPrice",
    "LotLedgerPort",
    "NoOrderPrice",
    "NoProtectionAction",
    "OrderEventView",
    "OrderPriceSpec",
    "ProbeUnavailable",
    "ProtectionAction",
    "ProtectionActionKind",
    "SafetySpineRuntimePort",
    "SessionCalendarView",
    "SessionInstant",
    "StopLimitOrderPrice",
    "StopOrderPrice",
    "StopRatchetOutcome",
    "StopRatchetResult",
    "TradingHaltState",
]
