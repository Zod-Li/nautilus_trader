"""Public execution, strategy, and MCP seam contracts for `nautilus_trader.quant` (3.2.1-3.2.3)."""

from __future__ import annotations

from collections.abc import Callable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING
from typing import Protocol
from typing import runtime_checkable


if TYPE_CHECKING:
    from datetime import date
    from decimal import Decimal
    from uuid import UUID

    from nautilus_trader.quant.governance.plan_gate_backend import PlanGateDecision
    from nautilus_trader.quant.governance.plan_gate_backend import PlanGateOrderRequest
    from nautilus_trader.quant.mcp.server import PortfolioState
    from nautilus_trader.quant.nodes.intraday_catalyst_defense import IntradayDefenseConfig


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


class BackendProbeStatus(str, Enum):
    """Availability state returned by backend freeze-state probes."""

    AVAILABLE = "AVAILABLE"
    UNAVAILABLE = "UNAVAILABLE"


class FreezeState(str, Enum):
    """Typed `ENTRY_FREEZE` state replacing bare boolean flags."""

    FROZEN = "FROZEN"
    UNFROZEN = "UNFROZEN"


class FreezeLatchState(str, Enum):
    """Typed monotonic freeze-latch state replacing raw strings/bools."""

    LATCHED = "LATCHED"
    UNLATCHED = "UNLATCHED"


@dataclass(frozen=True, slots=True)
class FreezeStateSnapshot:
    """Strongly-typed backend freeze snapshot replacing `(bool, str)` & private probes."""

    probe_status: BackendProbeStatus
    freeze_state: FreezeState
    reason: str = ""
    monotonic_latched: FreezeLatchState = FreezeLatchState.UNLATCHED
    config_reason: str = ""

    @property
    def is_frozen(self) -> bool:
        """Fail-closed: return True when probe is unavailable or gate is frozen."""
        return (
            self.probe_status is BackendProbeStatus.UNAVAILABLE
            or self.freeze_state is FreezeState.FROZEN
        )


@dataclass(frozen=True, slots=True)
class ReleaseReservationRequest:
    """Validated request object consolidating the 6-arg `release_reservation` seam."""

    symbol: str = ""
    quantity: Decimal | None = None
    plan_id: UUID | None = None
    item_id: UUID | None = None
    reason: str = ""

    def __post_init__(self) -> None:
        """Normalize symbol and enforce non-empty symbol or item_id."""
        object.__setattr__(self, "symbol", str(self.symbol or "").split(".", 1)[0].strip().upper())
        if not self.symbol and self.item_id is None:
            raise ValueError("ReleaseReservationRequest requires non-empty symbol or item_id")


@dataclass(frozen=True, slots=True)
class FreezeLatchRequest:
    """Immutable command monotonically latching `ENTRY_FREEZE`."""

    reason: str
    updated_by: str = "nautilus:plan_gate"
    alert_event_type: str = "PLAN_GATE_ENTRY_FREEZE"

    def __post_init__(self) -> None:
        """Validate non-empty reason and normalize metadata strings."""
        clean_reason = str(self.reason or "").strip()
        if not clean_reason:
            raise ValueError("FreezeLatchRequest.reason must be non-empty")
        object.__setattr__(self, "reason", clean_reason)
        object.__setattr__(self, "updated_by", str(self.updated_by or "nautilus:plan_gate").strip())
        evt = str(self.alert_event_type or "PLAN_GATE_ENTRY_FREEZE").strip()
        object.__setattr__(self, "alert_event_type", evt)


@dataclass(frozen=True, slots=True)
class FreezeClearRequest:
    """Explicit unfreeze request evaluated only after async DB write queue drains cleanly."""

    reason: str = "Manual operator unfreeze"
    updated_by: str = "operator"

    def __post_init__(self) -> None:
        """Normalize reason and operator attribution strings."""
        object.__setattr__(self, "reason", str(self.reason or "Manual operator unfreeze").strip())
        object.__setattr__(self, "updated_by", str(self.updated_by or "operator").strip())


@runtime_checkable
class FreezeControlPort(Protocol):
    """Minimal orthogonal freeze-control port consumed by defense coordinators & telemetry."""

    def latch_entry_freeze(self, request: FreezeLatchRequest) -> None:
        """Monotonically latch `ENTRY_FREEZE` and enqueue async DB persistence."""
        ...

    def clear_freeze_latch(self, request: FreezeClearRequest) -> None:
        """Clear freeze latch iff async DB writes have drained with zero failures."""
        ...

    def entry_freeze_state(self) -> FreezeStateSnapshot:
        """Return typed freeze state snapshot; callers treat UNAVAILABLE as Fail-Closed."""
        ...


@runtime_checkable
class PlanGateBackend(FreezeControlPort, Protocol):
    """Authoritative `PostgresPlanGateBackend` seam (zero `set_entry_freeze` boolean trap)."""

    def evaluate_and_reserve(self, request: PlanGateOrderRequest) -> PlanGateDecision:
        """O(1) pre-trade admission check and capacity reservation."""
        ...

    def release_reservation(self, request: ReleaseReservationRequest) -> None:
        """Release unfilled reserved entry capacity on order cancel or reject."""
        ...

    def set_config_freeze(self, reason: str | None) -> None:
        """Update in-memory config-driven entry freeze without mutating PG `system_flags`."""
        ...

    def register_close_callback(self, callback: Callable[[], None]) -> None:
        """Register cleanup callback executed on backend `close()`."""
        ...

    def register_external_freeze_guard(self, guard_fn: Callable[[], str | None] | None) -> None:
        """Register guard callback blocking `sync_from_db()` from clearing intraday freezes."""
        ...


@dataclass(frozen=True, slots=True)
class IntradayDefenseDeps:
    """Optional collaborator dependencies for `IntradayCatalystDefenseConsumer`."""

    strategy_lookup: Callable[[str], object] | None = None
    held_position_lookup: Callable[[str, object], Decimal] | None = None
    exit_executor: Callable[[object, str], str | None] | None = None
    alert_emitter: Callable[..., object] | None = None
    calendar_http_get: Callable[[str, float], object] | None = None
    health_http_get: Callable[[str, float], object] | None = None
    kafka_liveness_check_fn: Callable[[object], bool] | None = None
    timer_factory: Callable[[float, Callable[[], None]], object] | None = None
    consumer_factory: Callable[[IntradayDefenseConfig], object] | None = None
    message_iterator_factory: Callable[[], Iterator[object]] | None = None
    now_fn: Callable[[], float] | None = None


class DeferredPlanGateFreezeAdapter(FreezeControlPort):
    """Fail-closed deferred binding adapter over `backend_box` for live-node startup."""

    def __init__(self, backend_box: Sequence[PlanGateBackend | None]) -> None:
        """Initialize deferred adapter over mutable `backend_box` holder."""
        self._backend_box = backend_box

    def _require_backend(self) -> PlanGateBackend:
        backend = self._backend_box[0] if self._backend_box else None
        if backend is None:
            raise RuntimeError("PlanGateBackend not bound")
        return backend

    def latch_entry_freeze(self, request: FreezeLatchRequest) -> None:
        """Delegate `latch_entry_freeze` once `PlanGateBackend` is bound, else raise."""
        self._require_backend().latch_entry_freeze(request)

    def clear_freeze_latch(self, request: FreezeClearRequest) -> None:
        """Delegate `clear_freeze_latch` once `PlanGateBackend` is bound, else raise."""
        self._require_backend().clear_freeze_latch(request)

    def entry_freeze_state(self) -> FreezeStateSnapshot:
        """Return backend snapshot when bound, else Fail-Closed UNAVAILABLE + FROZEN."""
        backend = self._backend_box[0] if self._backend_box else None
        if backend is None:
            return FreezeStateSnapshot(
                probe_status=BackendProbeStatus.UNAVAILABLE,
                freeze_state=FreezeState.FROZEN,
                reason="PLAN_GATE_BACKEND_UNBOUND",
            )
        return backend.entry_freeze_state()


__all__ = [
    "BackendProbeStatus",
    "CancelDispatchOutcome",
    "CancelFailureCallback",
    "CancelFailureContext",
    "CancelThreadContext",
    "CapitalSnapshotProvider",
    "CapitalSnapshotQuery",
    "DeferredPlanGateFreezeAdapter",
    "FreezeClearRequest",
    "FreezeControlPort",
    "FreezeLatchRequest",
    "FreezeLatchState",
    "FreezeState",
    "FreezeStateSnapshot",
    "HeldSessionHydrator",
    "HeldSessionQuery",
    "IntradayDefenseDeps",
    "LiveStrategyPlanSyncListener",
    "McpAuthDecision",
    "McpServerSecurityConfig",
    "PlanGateBackend",
    "PlanItemSyncDelta",
    "PlanSyncReservationPolicy",
    "ReleaseReservationRequest",
    "TrialCountQuery",
    "ValidatedPortfolioExposure",
]
