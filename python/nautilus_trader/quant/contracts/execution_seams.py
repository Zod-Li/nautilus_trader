"""Public execution, strategy, and MCP seam contracts for `nautilus_trader.quant` (3.2.1-3.2.3)."""

from __future__ import annotations

from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from decimal import InvalidOperation
from enum import Enum
from typing import TYPE_CHECKING
from typing import Protocol
from typing import runtime_checkable


if TYPE_CHECKING:
    from datetime import date
    from uuid import UUID

    from nautilus_trader.quant.contracts.models import PlanItemContract
    from nautilus_trader.quant.governance.plan_gate_backend import PlanGateDecision
    from nautilus_trader.quant.governance.plan_gate_backend import PlanGateOrderRequest


from nautilus_trader._libnautilus.quant_execution import canonical_exit_intent_tags
from nautilus_trader._libnautilus.quant_execution import canonical_exit_order_tags
from nautilus_trader._libnautilus.quant_execution import default_quote_stale_secs
from nautilus_trader.quant.contracts.ports import ArmStopAction
from nautilus_trader.quant.contracts.ports import BrokerOpenOrderView
from nautilus_trader.quant.contracts.ports import BrokerOrderSide
from nautilus_trader.quant.contracts.ports import BrokerOrderStatus
from nautilus_trader.quant.contracts.ports import BrokerOrderType
from nautilus_trader.quant.contracts.ports import BrokerPositionProbe
from nautilus_trader.quant.contracts.ports import BrokerProbeResult
from nautilus_trader.quant.contracts.ports import CancelRemainingEntryAction
from nautilus_trader.quant.contracts.ports import CorporateActionAdjustment
from nautilus_trader.quant.contracts.ports import EntryFillView
from nautilus_trader.quant.contracts.ports import EntryWindow
from nautilus_trader.quant.contracts.ports import EntryWindowAnchor
from nautilus_trader.quant.contracts.ports import ExitFillView
from nautilus_trader.quant.contracts.ports import ExitRouterDeps
from nautilus_trader.quant.contracts.ports import ExitStatus
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import ExitTicketJournalPort
from nautilus_trader.quant.contracts.ports import FactorLinkageShare
from nautilus_trader.quant.contracts.ports import LimitOrderPrice
from nautilus_trader.quant.contracts.ports import LotLedgerPort
from nautilus_trader.quant.contracts.ports import NoOrderPrice
from nautilus_trader.quant.contracts.ports import NoProtectionAction
from nautilus_trader.quant.contracts.ports import OrderEventView
from nautilus_trader.quant.contracts.ports import OrderPriceSpec
from nautilus_trader.quant.contracts.ports import ProbeUnavailable
from nautilus_trader.quant.contracts.ports import ProtectionAction
from nautilus_trader.quant.contracts.ports import ProtectionActionKind
from nautilus_trader.quant.contracts.ports import SessionCalendarView
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.ports import StopLimitOrderPrice
from nautilus_trader.quant.contracts.ports import StopOrderPrice
from nautilus_trader.quant.contracts.ports import StopRatchetOutcome
from nautilus_trader.quant.contracts.ports import StopRatchetResult
from nautilus_trader.quant.contracts.ports import TradingHaltState
from nautilus_trader.quant.contracts.strategy_governance import FreezeLatchRequest
from nautilus_trader.quant.contracts.strategy_governance import OcoRegistrationRequest
from nautilus_trader.quant.contracts.strategy_governance import OcoStopLegStatus
from nautilus_trader.quant.contracts.strategy_governance import PersistenceMode
from nautilus_trader.quant.contracts.strategy_governance import PositionLifecycleKind
from nautilus_trader.quant.contracts.strategy_governance import ReentryLifecyclePolicy
from nautilus_trader.quant.contracts.strategy_governance import StopReplacementNotice
from nautilus_trader.quant.contracts.strategy_governance import StopTcaRecordRequest
from nautilus_trader.quant.contracts.strategy_governance import StrategyGovernancePort
from nautilus_trader.quant.contracts.strategy_governance import TelemetryActorGovernanceAdapter
from nautilus_trader.quant.contracts.strategy_governance import UnboundGovernanceAdapter
from nautilus_trader.quant.contracts.strategy_governance import _require_decimal
from nautilus_trader.quant.contracts.strategy_governance import _require_non_empty_text


EXIT_INTENT_TAGS: frozenset[str] = frozenset(canonical_exit_intent_tags())
EXIT_ORDER_TAGS: frozenset[str] = frozenset(canonical_exit_order_tags())
DEFAULT_QUOTE_STALE_SECS: float = float(default_quote_stale_secs())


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


PlanSyncCallback = Callable[[PlanItemSyncDelta], None]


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


@dataclass(frozen=True, slots=True)
class SymbolReservationReconcileRequest:
    """Strongly-typed startup reservation reconciliation request submitted to `PlanGateBackend`."""

    symbol: str
    reconciled_reserved_qty: Decimal
    persistence: PersistenceMode = PersistenceMode.PERSIST
    persist_filled_qty: Decimal | None = None

    def __post_init__(self) -> None:
        clean_sym = _require_non_empty_text(
            str(self.symbol or "").split(".", 1)[0].strip().upper(),
            "SymbolReservationReconcileRequest.symbol",
        )
        object.__setattr__(self, "symbol", clean_sym)
        object.__setattr__(
            self,
            "reconciled_reserved_qty",
            _require_decimal(
                self.reconciled_reserved_qty,
                "SymbolReservationReconcileRequest.reconciled_reserved_qty",
            ),
        )
        object.__setattr__(self, "persistence", PersistenceMode(self.persistence))
        if self.persist_filled_qty is not None:
            object.__setattr__(
                self,
                "persist_filled_qty",
                _require_decimal(
                    self.persist_filled_qty,
                    "SymbolReservationReconcileRequest.persist_filled_qty",
                ),
            )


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

    def register_plan_sync_callback(self, callback: PlanSyncCallback) -> None:
        """Register callback notified on `nautilus_plan_gate_sync` item deltas."""
        ...

    def unregister_plan_sync_callback(self, callback: PlanSyncCallback) -> None:
        """Unregister a previously attached `PlanSyncCallback`."""
        ...

    def plan_items_snapshot(self) -> Mapping[str, PlanItemContract]:
        """Return a thread-safe snapshot of managed `PlanItemContract` entries by symbol."""
        ...

    def reconcile_symbol_reservation(self, request: SymbolReservationReconcileRequest) -> Decimal:
        """Synchronize startup reservation watermark for one symbol in Rust memory and optional PG."""
        ...

    def mark_item_expired(self, symbol: str) -> PlanItemContract | None:
        """Mark `symbol` as `EXPIRED` in Rust $O(1)$ memory to block late entries."""
        ...

    def flush_rust_mutations(self, limit: int = 256) -> int:
        """Drain pending `RustPlanGateEngine` mutations and enqueue async PG persistence."""
        ...

    def has_admitted_reservation(self, client_order_id: str) -> bool:
        """Return True when `client_order_id` currently holds an admitted reservation in Rust."""
        ...


@dataclass(frozen=True, slots=True)
class IntradayDefenseDeps:
    """`IntradayCatalystDefenseConsumer` runtime boundary dependencies (zero test hooks)."""

    strategy_lookup: Callable[[str], object] | None = None
    held_position_lookup: Callable[[str, object], Decimal] | None = None
    exit_executor: Callable[[object, str], str | None] | None = None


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


DEFAULT_MAX_BUFFERED_ALERTS: int = 1024
DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS: float = 10.0
DEFAULT_MAX_SAFE_EXIT_CANCEL_RETRIES: int = 3
DEFAULT_TELEMETRY_RETRY_BUFFER_SIZE: int = 4096


class StopModifyAckOutcome(str, Enum):
    """止损改单 Broker ACK 核销结果枚举。"""

    COMMITTED_PENDING_MODIFY = "COMMITTED_PENDING_MODIFY"
    CONFIRMED_WITHOUT_PENDING = "CONFIRMED_WITHOUT_PENDING"
    STALE_OR_IGNORED = "STALE_OR_IGNORED"


class SafeExitCancelDisposition(str, Enum):
    """Safe-Exit 止损撤单被拒后的确定性处置决策枚举。"""

    ADVANCE_STOP_FILLED = "ADVANCE_STOP_FILLED"
    ADVANCE_STOP_ALREADY_GONE = "ADVANCE_STOP_ALREADY_GONE"
    AWAIT_PENDING_REPLACE = "AWAIT_PENDING_REPLACE"
    RETRY_CANCEL_PRESERVE_INTENT = "RETRY_CANCEL_PRESERVE_INTENT"
    ESCALATE_FREEZE_AND_FORCE_EXIT = "ESCALATE_FREEZE_AND_FORCE_EXIT"


class ProtectiveStopConfirmState(str, Enum):
    """本地缓存中的止损单确认态枚举。"""

    UNCONFIRMED_NEW = "UNCONFIRMED_NEW"
    CONFIRMED_ACTIVE = "CONFIRMED_ACTIVE"
    PENDING_MODIFY_ACK = "PENDING_MODIFY_ACK"


@dataclass(frozen=True, slots=True)
class PendingStopModify:
    """不可变挂起止损改单凭证，等待 `on_order_updated` Broker ACK 后方可提交 OCO/PlanGate。"""

    client_order_id: str
    instrument_id: str
    prior_qty: Decimal
    prior_stop_price: Decimal
    attempted_qty: Decimal
    attempted_stop_price: Decimal
    submitted_ts_ns: int
    timeout_timer_name: str

    def __post_init__(self) -> None:
        for attr in ("client_order_id", "instrument_id", "timeout_timer_name"):
            object.__setattr__(self, attr, _require_non_empty_text(getattr(self, attr), attr))
        object.__setattr__(self, "prior_qty", _require_decimal(self.prior_qty, "prior_qty"))
        object.__setattr__(self, "prior_stop_price", _require_decimal(self.prior_stop_price, "prior_stop_price"))
        object.__setattr__(self, "attempted_qty", _require_decimal(self.attempted_qty, "attempted_qty", strictly_positive=True))
        object.__setattr__(self, "attempted_stop_price", _require_decimal(self.attempted_stop_price, "attempted_stop_price", strictly_positive=True))
        ts_ns = int(self.submitted_ts_ns)
        if ts_ns < 0:
            raise ValueError(f"submitted_ts_ns must be >= 0: {ts_ns}")
        object.__setattr__(self, "submitted_ts_ns", ts_ns)


@dataclass(frozen=True, slots=True)
class StopModifyAckCommand:
    """提交至 `ProtectiveStopRegistry.commit_broker_ack` 的 Broker 更新事件值对象。"""

    client_order_id: str
    confirmed_qty: Decimal | None
    confirmed_stop_price: Decimal | None
    event_ts_ns: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "client_order_id", _require_non_empty_text(self.client_order_id, "client_order_id"))
        if self.confirmed_qty is not None:
            object.__setattr__(self, "confirmed_qty", _require_decimal(self.confirmed_qty, "confirmed_qty"))
        if self.confirmed_stop_price is not None:
            object.__setattr__(self, "confirmed_stop_price", _require_decimal(self.confirmed_stop_price, "confirmed_stop_price"))
        ts_ns = int(self.event_ts_ns)
        if ts_ns < 0:
            raise ValueError(f"event_ts_ns must be >= 0: {ts_ns}")
        object.__setattr__(self, "event_ts_ns", ts_ns)


@dataclass(frozen=True, slots=True)
class StopModifyAckResult:
    """`ProtectiveStopRegistry.commit_broker_ack` 返回的强类型核销结果。"""

    outcome: StopModifyAckOutcome
    client_order_id: str
    instrument_id: str
    committed_qty: Decimal
    committed_stop_price: Decimal
    timeout_timer_name: str | None


@dataclass(frozen=True, slots=True)
class StopModifyRollbackResult:
    """改单拒单或 ACK 超时回滚结果，用于零污染恢复先验止损基线。"""

    had_pending: bool
    client_order_id: str
    instrument_id: str
    restored_qty: Decimal
    restored_stop_price: Decimal
    attempted_stop_price: Decimal
    timeout_timer_name: str | None


@dataclass(frozen=True, slots=True)
class SafeExitCancelContext:
    """`SafeExitCancelRejectionPolicy.evaluate` 的无副作用输入快照。"""

    symbol: str
    instrument_id: str
    stop_cid: str
    cached_status: str
    venue_reason: str
    open_stop_count: int
    open_position_qty: Decimal
    prior_retry_count: int


@dataclass(frozen=True, slots=True)
class SafeExitCancelDecision:
    """`SafeExitCancelRejectionPolicy.evaluate` 产出的强类型恢复动作。"""

    disposition: SafeExitCancelDisposition
    next_retry_count: int
    freeze_reason: str | None
    alert_event_type: str | None


class LifecycleFaultSource(str, Enum):
    """触发生产 ENTRY_FREEZE 的底层适配器故障源枚举。"""

    DATAINFRA_KAFKA_STREAM = "DATAINFRA_KAFKA_STREAM"
    ALPACA_WS_AUTH_FAILED = "ALPACA_WS_AUTH_FAILED"
    ALPACA_WS_DISCONNECTED = "ALPACA_WS_DISCONNECTED"
    ALPACA_WS_RECONNECTING = "ALPACA_WS_RECONNECTING"


@dataclass(frozen=True, slots=True)
class LifecycleFaultEvent:
    """不可变底层传输故障事件，由 Rust 监听器通过非阻塞桥投递至 PlanGate 冻结门禁。"""

    source: LifecycleFaultSource
    endpoint: str
    reason: str
    alert_event_type: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "source", LifecycleFaultSource(self.source))
        for field_name in ("endpoint", "reason", "alert_event_type"):
            text = str(getattr(self, field_name) or "").strip()
            if not text:
                raise ValueError(f"LifecycleFaultEvent.{field_name} must be non-empty")
            object.__setattr__(self, field_name, text)


@dataclass(frozen=True, slots=True)
class BorrowEligibilityUpdate:
    """不可变标的可借券状态更新，替代裸 bool/dict 参数注入 RustPlanGateEngine。"""

    symbol: str
    shortable: bool
    easy_to_borrow: bool
    source: str

    def __post_init__(self) -> None:
        sym = str(self.symbol or "").split(".", 1)[0].strip().upper()
        src = str(self.source or "").strip()
        if not sym:
            raise ValueError("BorrowEligibilityUpdate.symbol must be non-empty")
        if not src:
            raise ValueError("BorrowEligibilityUpdate.source must be non-empty")
        object.__setattr__(self, "symbol", sym)
        object.__setattr__(self, "shortable", bool(self.shortable))
        object.__setattr__(self, "easy_to_borrow", bool(self.easy_to_borrow))
        object.__setattr__(self, "source", src)


@dataclass(frozen=True, slots=True)
class PdtAccountStateUpdate:
    """不可变账户 PDT 守卫状态更新，替代裸整型与布尔参数透传。"""

    is_pattern_day_trader: bool
    day_trade_count: int
    equity_above_pdt_floor: bool
    equity_usd: Decimal | None = None

    def __post_init__(self) -> None:
        if isinstance(self.day_trade_count, bool):
            raise ValueError("PdtAccountStateUpdate.day_trade_count must be an int >= 0")
        count = int(self.day_trade_count)
        if count < 0:
            raise ValueError(f"PdtAccountStateUpdate.day_trade_count must be >= 0, got {count}")
        object.__setattr__(self, "is_pattern_day_trader", bool(self.is_pattern_day_trader))
        object.__setattr__(self, "day_trade_count", count)
        object.__setattr__(self, "equity_above_pdt_floor", bool(self.equity_above_pdt_floor))
        if self.equity_usd is not None:
            try:
                eq_dec = Decimal(str(self.equity_usd))
            except (InvalidOperation, ValueError, TypeError) as exc:
                raise ValueError(f"PdtAccountStateUpdate.equity_usd invalid: {self.equity_usd!r}") from exc
            if not eq_dec.is_finite():
                raise ValueError("PdtAccountStateUpdate.equity_usd must be finite")
            object.__setattr__(self, "equity_usd", eq_dec)


@runtime_checkable
class EntryGuardSink(Protocol):
    """`PostgresPlanGateBackend` 对外提供的借券与 PDT Guard 强类型注入 Seam。"""

    def apply_borrow_eligibility(self, update: BorrowEligibilityUpdate) -> None:
        """Apply single-symbol short-borrowability state to the O(1) Rust engine."""
        ...

    def apply_pdt_account_state(self, update: PdtAccountStateUpdate) -> None:
        """Apply FINRA PDT day-trade guard state to the O(1) Rust engine."""
        ...


__all__ = [
    "DEFAULT_MAX_BUFFERED_ALERTS",
    "DEFAULT_MAX_SAFE_EXIT_CANCEL_RETRIES",
    "DEFAULT_QUOTE_STALE_SECS",
    "DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS",
    "DEFAULT_TELEMETRY_RETRY_BUFFER_SIZE",
    "EXIT_INTENT_TAGS",
    "EXIT_ORDER_TAGS",
    "ArmStopAction",
    "BackendProbeStatus",
    "BorrowEligibilityUpdate",
    "BrokerOpenOrderView",
    "BrokerOrderSide",
    "BrokerOrderStatus",
    "BrokerOrderType",
    "BrokerPositionProbe",
    "BrokerProbeResult",
    "CancelDispatchOutcome",
    "CancelFailureCallback",
    "CancelFailureContext",
    "CancelRemainingEntryAction",
    "CancelThreadContext",
    "CapitalSnapshotQuery",
    "CorporateActionAdjustment",
    "DeferredPlanGateFreezeAdapter",
    "EntryFillView",
    "EntryGuardSink",
    "EntryWindow",
    "EntryWindowAnchor",
    "ExitFillView",
    "ExitRouterDeps",
    "ExitStatus",
    "ExitTicket",
    "ExitTicketJournalPort",
    "FactorLinkageShare",
    "FreezeClearRequest",
    "FreezeControlPort",
    "FreezeLatchRequest",
    "FreezeLatchState",
    "FreezeState",
    "FreezeStateSnapshot",
    "HeldSessionHydrator",
    "HeldSessionQuery",
    "IntradayDefenseDeps",
    "LifecycleFaultEvent",
    "LifecycleFaultSource",
    "LimitOrderPrice",
    "LotLedgerPort",
    "McpAuthDecision",
    "McpServerSecurityConfig",
    "NoOrderPrice",
    "NoProtectionAction",
    "OcoRegistrationRequest",
    "OcoStopLegStatus",
    "OrderEventView",
    "OrderPriceSpec",
    "PdtAccountStateUpdate",
    "PendingStopModify",
    "PersistenceMode",
    "PlanGateBackend",
    "PlanItemSyncDelta",
    "PlanSyncCallback",
    "PlanSyncReservationPolicy",
    "PositionLifecycleKind",
    "ProbeUnavailable",
    "ProtectionAction",
    "ProtectionActionKind",
    "ProtectiveStopConfirmState",
    "ReentryLifecyclePolicy",
    "ReleaseReservationRequest",
    "SafeExitCancelContext",
    "SafeExitCancelDecision",
    "SafeExitCancelDisposition",
    "SessionCalendarView",
    "SessionInstant",
    "StopLimitOrderPrice",
    "StopModifyAckCommand",
    "StopModifyAckOutcome",
    "StopModifyAckResult",
    "StopModifyRollbackResult",
    "StopOrderPrice",
    "StopRatchetOutcome",
    "StopRatchetResult",
    "StopReplacementNotice",
    "StopTcaRecordRequest",
    "StrategyGovernancePort",
    "SymbolReservationReconcileRequest",
    "TelemetryActorGovernanceAdapter",
    "TradingHaltState",
    "TrialCountQuery",
    "UnboundGovernanceAdapter",
    "ValidatedPortfolioExposure",
]
