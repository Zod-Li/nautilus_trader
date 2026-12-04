"""Public execution, strategy, and MCP seam contracts for `nautilus_trader.quant` (3.2.1-3.2.3)."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from nautilus_trader.quant.mcp.server import PortfolioState


class CancelDispatchOutcome(str, Enum):
    """Outcome of a safe live cancel-order dispatch attempt."""

    DISPATCHED = "DISPATCHED"
    QUEUED_CROSS_THREAD = "QUEUED_CROSS_THREAD"
    QUEUED_REENTRANT = "QUEUED_REENTRANT"
    ALREADY_TERMINAL = "ALREADY_TERMINAL"
    FAILED_FROZEN = "FAILED_FROZEN"


class CancelThreadContext(str, Enum):
    """Caller thread and submit-state context for cancel-order dispatch."""

    OWNER_READY = "OWNER_READY"
    OWNER_IN_SUBMIT = "OWNER_IN_SUBMIT"
    OFF_THREAD = "OFF_THREAD"


@dataclass(frozen=True, slots=True)
class CancelFailureContext:
    """Structured error context passed to `ENTRY_FREEZE` callbacks on cancel failure."""

    symbol: str
    client_order_id: str
    reason: str


CancelFailureCallback = Callable[[CancelFailureContext], None]


@dataclass(frozen=True, slots=True)
class HeldSessionQuery:
    """Query for hydrating open exchange sessions held since position entry."""

    symbol: str
    entry_fill_date: date
    current_trading_date: date
    market: str = "US_EQUITY"


@runtime_checkable
class HeldSessionHydrator(Protocol):
    """Port hydrating distinct held trading sessions for `h=20` swing maturity tracking."""

    def count_held_sessions_since_entry(self, query: HeldSessionQuery) -> set[date]:
        """Return distinct open trading dates held since `entry_fill_date`."""
        ...


class PlanSyncReservationPolicy(str, Enum):
    """Reservation reconciliation policy when syncing updated plan items from PG."""

    PRESERVE_HIGHER_RESERVATION = "PRESERVE_HIGHER_RESERVATION"
    REPLACE_AUTHORITATIVE = "REPLACE_AUTHORITATIVE"


@dataclass(frozen=True, slots=True)
class PlanItemSyncDelta:
    """Incremental plan item update dispatched to live strategies on `nautilus_plan_gate_sync`."""

    symbol: str
    item_id: str
    status: str
    current_stop_price: Decimal | None
    approved_qty_cap: Decimal


@runtime_checkable
class LiveStrategyPlanSyncListener(Protocol):
    """Observer port receiving live `PlanItemSyncDelta` updates on mounted strategies."""

    def on_plan_item_sync_delta(self, delta: PlanItemSyncDelta) -> None:
        """Apply an incremental plan item status, stop, or cap update to the live strategy."""
        ...


@dataclass(frozen=True, slots=True)
class McpServerSecurityConfig:
    """Fail-closed Bearer auth and HTTP payload ceiling configuration for `NautilusMcpServer`."""

    auth_token: str
    max_body_bytes: int = 1_048_576


@dataclass(frozen=True, slots=True)
class McpAuthDecision:
    """Result of constant-time MCP HTTP authentication inspection."""

    authenticated: bool
    http_status: int
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class CapitalSnapshotQuery:
    """Query parameters for fetching an authoritative capital snapshot."""

    trading_date: date
    market: str = "US_EQUITY"


@runtime_checkable
class CapitalSnapshotProvider(Protocol):
    """Port fetching the authoritative portfolio state snapshot prior to plan lock."""

    def fetch_authoritative_snapshot(self, query: CapitalSnapshotQuery) -> PortfolioState:
        """Fetch the authoritative portfolio state snapshot for `query.trading_date`."""
        ...


@dataclass(frozen=True, slots=True)
class ValidatedPortfolioExposure:
    """Validated venue and exposure metrics extracted from a complete `PortfolioState`."""

    equity_usd: float
    cash_usd: float
    open_buy_usd: float
    gross_exposure_usd: float
    symbol_exposure_usd: Mapping[str, float]
    sector_exposure_usd: Mapping[str, float]


@dataclass(frozen=True, slots=True)
class TrialCountQuery:
    """Parameters for resolving the monotonic DSR effective trial count floor."""

    timeframe: str = "1d"
    data_source: str = "ALPACA_SIP"
    session_trials: int = 0
    explicit_trials: int | None = None
    runner_base_trials: int = 2


__all__ = [
    "CancelDispatchOutcome",
    "CancelFailureCallback",
    "CancelFailureContext",
    "CancelThreadContext",
    "CapitalSnapshotProvider",
    "CapitalSnapshotQuery",
    "HeldSessionHydrator",
    "HeldSessionQuery",
    "LiveStrategyPlanSyncListener",
    "McpAuthDecision",
    "McpServerSecurityConfig",
    "PlanItemSyncDelta",
    "PlanSyncReservationPolicy",
    "TrialCountQuery",
    "ValidatedPortfolioExposure",
]
