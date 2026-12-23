"""Strongly typed immutable value objects, enums, and configuration containers for `nautilus_trader.quant.nodes`."""

from __future__ import annotations

import math
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING
from typing import Any


if TYPE_CHECKING:
    from quant_kernel.contracts import IbkrProFeeSchedule
    from quant_kernel.contracts import SystemConfig

    from nautilus_trader.adapters.alpaca import AlpacaExecClientConfig
    from nautilus_trader.adapters.datainfra import DataInfraConfig
    from nautilus_trader.common import CacheConfig
    from nautilus_trader.common import Environment
    from nautilus_trader.live import LiveNode
    from nautilus_trader.model import Bar
    from nautilus_trader.model import Equity
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.quant.contracts.execution_seams import BorrowEligibilityUpdate
    from nautilus_trader.quant.contracts.execution_seams import PlanGateBackend
    from nautilus_trader.quant.contracts.models import PlanItemContract
    from nautilus_trader.quant.contracts.repository import PlanContractRepository
    from nautilus_trader.quant.execution_algorithms.collared_twap import CollaredTwapExecAlgorithm
    from nautilus_trader.quant.governance.plan_gate_backend import PostgresPlanGateBackend
    from nautilus_trader.quant.governance.telemetry_actor import PostgresTelemetryActor
    from nautilus_trader.quant.nodes.intraday_catalyst_defense import (
        IntradayCatalystDefenseConsumer,
    )
    from nautilus_trader.quant.nodes.live_guard_sync import LiveGuardCoordinator
    from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy


PLAN_LOCKED_NOTIFY_CHANNEL: str = "nautilus_plan_locked"


class RolloverLifecycleState(StrEnum):
    """Canonical 4-State position and plan rollover lifecycle matrix (`GLOSSARY §14`)."""

    NEW_ACTIVE = "NEW_ACTIVE"
    RENEWED_ACTIVE = "RENEWED_ACTIVE"
    CARRY_OVER_EXIT_ONLY = "CARRY_OVER_EXIT_ONLY"
    THESIS_INVALIDATED_EXIT = "THESIS_INVALIDATED_EXIT"


class ThesisExitDispatchMode(StrEnum):
    """State-4 `THESIS_INVALIDATED_EXIT` exit dispatch timing mode."""

    DEFER_TO_RTH_OPEN = "DEFER_TO_RTH_OPEN"
    EXECUTE_IMMEDIATELY = "EXECUTE_IMMEDIATELY"


class InstrumentPersistencePolicy(StrEnum):
    """Broker instrument resolution metadata persistence policy."""

    PERSIST_METADATA = "PERSIST_METADATA"
    READ_ONLY_MEMORY = "READ_ONLY_MEMORY"


class TelemetryPersistenceMode(StrEnum):
    """Live node assembly and reconciliation telemetry persistence mode."""

    PERSIST_TO_DB = "PERSIST_TO_DB"
    MEMORY_ONLY = "MEMORY_ONLY"


class ReloadStopMode(StrEnum):
    """Node reload stop scheduling policy upon dynamic mount failures."""

    IMMEDIATE = "IMMEDIATE"
    DEFER_TO_OWNER_LOOP = "DEFER_TO_OWNER_LOOP"


class FreezeErrorPolicy(StrEnum):
    """Freeze gate latch error handling policy."""

    LOG_AND_CONTINUE = "LOG_AND_CONTINUE"
    RAISE_ON_ERROR = "RAISE_ON_ERROR"


class SipFeederConfigPolicy(StrEnum):
    """Behavior when `SIP_FEEDER_URL` is unconfigured."""

    OPTIONAL = "OPTIONAL"
    REQUIRE_CONFIGURED = "REQUIRE_CONFIGURED"


class OrderSubmissionPolicy(StrEnum):
    """Entry order pricing policy during live node build and reconcile."""

    LIMIT_COLLARED = "LIMIT_COLLARED"
    MARKET_UNCOLLARED = "MARKET_UNCOLLARED"


class LiveReconcileStopPolicy(StrEnum):
    """Protective stop attachment policy during live build and reconcile."""

    SUBMIT_GTC_STOP = "SUBMIT_GTC_STOP"
    DISABLED = "DISABLED"


class InitialPlanSeedMode(StrEnum):
    """Initial `plan_id` seeding policy for `DailyPlanRolloverListener`."""

    EXPLICIT = "EXPLICIT"
    INFER_FROM_RECONCILER = "INFER_FROM_RECONCILER"


class OcoPositionEnforcementPolicy(StrEnum):
    """Protective OCO enforcement mode on position lifecycle events."""

    ENFORCE_FAIL_CLOSED = "ENFORCE_FAIL_CLOSED"
    OBSERVE_ONLY = "OBSERVE_ONLY"


ResolveInstrumentsFn = Callable[[Sequence["PlanItemContract"], InstrumentPersistencePolicy, date | None], Mapping[str, "ResolvedInstrumentEntry"]]


def _coerce_dec(raw: object, default: str) -> Decimal:
    if isinstance(raw, Decimal):
        return raw
    txt = str(raw).strip() if raw is not None else ""
    return Decimal(txt) if txt else Decimal(default)


def _clamp_precision(raw: object) -> int:
    return max(1, min(9, int(raw) if raw is not None else 2))  # type: ignore[arg-type]


@dataclass(frozen=True, slots=True)
class SymbolRolloverDecision:
    """Per-symbol reconciliation decision emitted by `DailyPlanReconciler`."""

    symbol: str
    state: RolloverLifecycleState
    previous_position_qty: Decimal
    plan_item: PlanItemContract | None = None
    effective_stop_price: Decimal | None = None
    warmup_bars_fed: int = 0
    safe_exit_triggered: bool = False
    exit_order_id: str | None = None
    rationale: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "symbol": self.symbol, "state": self.state.value, "previous_position_qty": str(self.previous_position_qty), "item_id": str(self.plan_item.item_id) if self.plan_item is not None else None,
            "effective_stop_price": str(self.effective_stop_price) if self.effective_stop_price is not None else None, "warmup_bars_fed": self.warmup_bars_fed, "safe_exit_triggered": self.safe_exit_triggered, "exit_order_id": self.exit_order_id, "rationale": self.rationale,
        }


@dataclass(frozen=True, slots=True)
class DailyPlanRolloverReport:
    """Summary report emitted when `DailyPlanReconciler` reconciles a daily `TradingPlan`."""

    trading_date: date
    decisions: tuple[SymbolRolloverDecision, ...]
    sip_feeder_subscriptions: Mapping[str, object] | None = None

    @property
    def decisions_by_symbol(self) -> dict[str, SymbolRolloverDecision]: return {d.symbol: d for d in self.decisions}
    @property
    def new_active_symbols(self) -> tuple[str, ...]: return tuple(d.symbol for d in self.decisions if d.state == RolloverLifecycleState.NEW_ACTIVE)
    @property
    def renewed_active_symbols(self) -> tuple[str, ...]: return tuple(d.symbol for d in self.decisions if d.state == RolloverLifecycleState.RENEWED_ACTIVE)
    @property
    def carry_over_exit_only_symbols(self) -> tuple[str, ...]: return tuple(d.symbol for d in self.decisions if d.state == RolloverLifecycleState.CARRY_OVER_EXIT_ONLY)
    @property
    def thesis_invalidated_exit_symbols(self) -> tuple[str, ...]: return tuple(d.symbol for d in self.decisions if d.state == RolloverLifecycleState.THESIS_INVALIDATED_EXIT)

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "trading_date": self.trading_date.isoformat(), "new_active_symbols": list(self.new_active_symbols), "renewed_active_symbols": list(self.renewed_active_symbols),
            "carry_over_exit_only_symbols": list(self.carry_over_exit_only_symbols), "thesis_invalidated_exit_symbols": list(self.thesis_invalidated_exit_symbols), "decisions": [d.to_dict() for d in self.decisions],
        }
        if self.sip_feeder_subscriptions is not None:
            payload["sip_feeder_subscriptions"] = dict(self.sip_feeder_subscriptions)
        return payload


@dataclass(frozen=True, slots=True)
class ExtraVenueClientSpec:
    """Optional secondary venue execution client specification."""

    name: str | None
    venue: str
    factory: Any
    config: Any


@dataclass(frozen=True, slots=True)
class ResolvedInstrumentEntry:
    """Result of resolving an Alpaca/cached `Equity` instrument for a plan item."""

    symbol: str
    instrument: Equity | None
    status: str
    reason: str = ""
    borrow_update: BorrowEligibilityUpdate | None = None


@dataclass(frozen=True, slots=True)
class AccountEquityMetadataRecord:
    """Strongly typed broker instrument metadata record."""

    symbol: str
    asset_class: str = "us_equity"
    status: str = "active"
    tradable: bool = True
    marginable: bool = True
    shortable: bool = True
    easy_to_borrow: bool = False
    fractionable: bool = False
    min_order_size: Decimal = Decimal(1)
    price_increment: Decimal = Decimal("0.01")
    price_precision: int = 2
    lot_size: Decimal = Decimal(1)

    def to_db_record(self) -> dict[str, object]:
        """Export dict at `PlanContractRepository.upsert_instrument_metadata_cache` boundary."""
        return {"symbol": self.symbol, "asset_class": self.asset_class, "status": self.status, "tradable": self.tradable, "marginable": self.marginable, "shortable": self.shortable, "easy_to_borrow": self.easy_to_borrow, "fractionable": self.fractionable, "min_order_size": self.min_order_size, "price_increment": self.price_increment, "price_precision": self.price_precision, "lot_size": self.lot_size}

    @classmethod
    def from_db_record(cls, rec: Mapping[str, object]) -> AccountEquityMetadataRecord:
        raw_lot = rec.get("lot_size") if rec.get("lot_size") is not None else rec.get("min_order_size")
        return cls(
            symbol=str(rec.get("symbol") or "").split(".", 1)[0].strip().upper(), asset_class=str(rec.get("asset_class") or "us_equity"), status=str(rec.get("status") or "active"),
            tradable=bool(rec.get("tradable", True)), marginable=bool(rec.get("marginable", True)), shortable=bool(rec.get("shortable", True)), easy_to_borrow=bool(rec.get("easy_to_borrow", False)), fractionable=bool(rec.get("fractionable", False)),
            min_order_size=_coerce_dec(rec.get("min_order_size"), "1"), price_increment=_coerce_dec(rec.get("price_increment"), "0.01"), price_precision=_clamp_precision(rec.get("price_precision")), lot_size=_coerce_dec(raw_lot, "1"),
        )


@dataclass(frozen=True, slots=True)
class WarmupBarQuerySpec:
    """Warmup bar query window specification."""

    instrument_id: str | InstrumentId
    bar_timeframe: str
    lookback_window: int


@dataclass(frozen=True, slots=True)
class InstrumentReadinessContext:
    """Context for `verify_plan_instruments_ready` fail-closed readiness verification."""

    pg_backend: PlanGateBackend | None = None
    dsn: str | None = None
    trading_date: date | None = None
    venue: str = "ALPACA"


@dataclass(frozen=True, slots=True)
class LiveNodeAlertRecord:
    """Strongly typed payload for critical `alert_outbox` writes."""

    event_type: str
    title: str
    body: str
    payload: Mapping[str, object]
    dedup_key: str


@dataclass(frozen=True, slots=True)
class InstrumentCriticalAlert:
    """Strongly typed symbol-scoped critical instrument alert."""

    event_type: str
    symbol: str
    title: str
    body: str
    payload: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class SipFeederSyncResult:
    """Strongly typed response from `SipFeederSubscriptionClient.sync_plan_subscriptions`."""

    status: str
    added: tuple[str, ...]
    removed: tuple[str, ...]
    added_view: Mapping[str, object] | None = None
    removed_view: Mapping[str, object] | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {"status": self.status, "added": list(self.added), "removed": list(self.removed)}
        for key, view in (("added_view", self.added_view), ("removed_view", self.removed_view)):
            if self.status == "SYNCED" or view is not None:
                payload[key] = dict(view) if view is not None else None
        if self.error is not None:
            payload["error"] = self.error
        return payload


@dataclass(frozen=True, slots=True)
class ReconcileOptions:
    """Immutable options bundle for `DailyPlanReconciler.reconcile`."""

    vetoed_symbols: tuple[str, ...] = ()
    open_positions_by_symbol: Mapping[str, Decimal] | None = None
    warmup_bars_by_symbol: Mapping[str, Sequence[Bar]] | None = None
    exit_dispatch_mode: ThesisExitDispatchMode = ThesisExitDispatchMode.DEFER_TO_RTH_OPEN
    pre_resolved_instruments: Mapping[str, ResolvedInstrumentEntry] | None = None


_INTERVAL_DISABLE_TOKENS: frozenset[str] = frozenset({"", "0", "false", "off", "none", "disabled"})


def _validate_finite_interval(val: float, source: str) -> float | None:
    if not math.isfinite(val):
        raise ValueError(f"{source} must be a finite number, got {val!r}")
    return val if val > 0.0 else None


def resolve_position_check_interval_secs(explicit: float | None, env_raw: str | None = None) -> float | None:
    """Resolve optional continuous position-check interval; defaults to None unless explicitly enabled."""
    if explicit is not None:
        return _validate_finite_interval(float(explicit), "position_check_interval_secs")
    raw = str(env_raw or "").strip()
    if raw.lower() in _INTERVAL_DISABLE_TOKENS:
        return None
    try:
        parsed = float(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid NAUTILUS_POSITION_CHECK_INTERVAL_SECS={raw!r}") from exc
    return _validate_finite_interval(parsed, "NAUTILUS_POSITION_CHECK_INTERVAL_SECS")


@dataclass(frozen=True, slots=True)
class LiveNodeAssemblerConfig:
    """Immutable infrastructure configuration bundle for `NautilusLiveNodeAssembler`."""

    dsn: str | None = None
    datainfra_config: DataInfraConfig | None = None
    alpaca_config: AlpacaExecClientConfig | None = None
    extra_exec_clients: tuple[ExtraVenueClientSpec, ...] = ()
    node_name: str = "nautilus-live-node"
    trader_id: str = "TRADER-LIVE-001"
    environment: Environment | None = None
    market: str = "US_EQUITY"
    reconciliation_enabled: bool = True
    reconciliation_lookback_mins: int = 1440
    open_check_interval_secs: float | None = None
    position_check_interval_secs: float | None = None
    cache_config: CacheConfig | None = None
    warmup_on_build: bool | None = None
    sip_feeder_url: str | None = None
    sip_config_policy: SipFeederConfigPolicy = SipFeederConfigPolicy.OPTIONAL
    resolve_instruments_via_alpaca: bool | None = None


@dataclass(frozen=True, slots=True)
class LiveNodeAssemblerDeps:
    """Optional runtime collaborator dependencies for `NautilusLiveNodeAssembler`."""

    historical_bar_loader: Callable[[str, str, int], Sequence[Bar]] | None = None
    sip_feeder_client: Any | None = None
    system_config: SystemConfig | None = None
    fee_schedule: IbkrProFeeSchedule | None = None
    instrument_loader: Callable[..., Sequence[Equity]] | None = None


@dataclass(frozen=True, slots=True)
class LiveNodeBuildOptions:
    """Immutable build options bundle for `NautilusLiveNodeAssembler.build_live_node`."""

    plan_items: Sequence[PlanItemContract] | None = None
    plan_gate_backend: PlanGateBackend | None = None
    telemetry_persistence: TelemetryPersistenceMode = TelemetryPersistenceMode.PERSIST_TO_DB
    listen_timeout_secs: float = 0.0
    order_submission: OrderSubmissionPolicy = OrderSubmissionPolicy.LIMIT_COLLARED
    protective_stop: LiveReconcileStopPolicy = LiveReconcileStopPolicy.SUBMIT_GTC_STOP
    oco_enforcement: OcoPositionEnforcementPolicy = OcoPositionEnforcementPolicy.ENFORCE_FAIL_CLOSED
    warmup_bars_by_symbol: Mapping[str, Sequence[Bar]] | None = None
    warmup_strategies: bool | None = None


@dataclass(frozen=True, slots=True)
class DailyPlanReconcilerConfig:
    """Immutable configuration bundle for `DailyPlanReconciler`."""

    market: str = "US_EQUITY"
    dsn: str | None = None
    order_submission: OrderSubmissionPolicy = OrderSubmissionPolicy.LIMIT_COLLARED
    protective_stop: LiveReconcileStopPolicy = LiveReconcileStopPolicy.SUBMIT_GTC_STOP
    sip_feeder_url: str | None = None


@dataclass(frozen=True, slots=True)
class DailyPlanReconcilerDeps:
    """Explicit dependency injection container for `DailyPlanReconciler`."""

    plan_gate_backend: PlanGateBackend | None = None
    telemetry_actor: PostgresTelemetryActor | None = None
    strategies_by_symbol: Mapping[str, BaseArchetypeStrategy] | Sequence[BaseArchetypeStrategy] | None = None
    plan_items_by_symbol: Mapping[str, PlanItemContract] | Sequence[PlanItemContract] | None = None
    node: LiveNode | None = None
    node_handle: object | None = None
    resolve_instruments_fn: ResolveInstrumentsFn | None = None
    repository: PlanContractRepository | None = None
    warmup_bar_loader: Callable[[str, str, int], Sequence[Bar]] | None = None
    datainfra_config: DataInfraConfig | None = None
    sip_feeder_client: Any | None = None


@dataclass(frozen=True, slots=True)
class PlanRolloverListenerConfig:
    """Immutable configuration bundle for `DailyPlanRolloverListener`."""

    dsn: str | None = None
    market: str = "US_EQUITY"
    channel: str = PLAN_LOCKED_NOTIFY_CHANNEL
    connect_timeout_secs: int = 5
    initial_plan_id: str | None = None
    initial_plan_seed_mode: InitialPlanSeedMode = InitialPlanSeedMode.INFER_FROM_RECONCILER


@dataclass(frozen=True, slots=True)
class AssembledLiveNodeBundle:
    """Container holding the built `LiveNode` and its attached isomorphic components."""

    node: LiveNode
    trading_date: date
    plan_items: tuple[PlanItemContract, ...]
    strategies: tuple[BaseArchetypeStrategy, ...]
    plan_gate_backend: PostgresPlanGateBackend
    telemetry_actor: PostgresTelemetryActor
    routed_venues: tuple[str, ...]
    exec_algorithm: CollaredTwapExecAlgorithm | None = None
    reconciler: Any | None = None
    instrument_statuses: Mapping[str, str] = field(default_factory=dict)
    intraday_catalyst_defense: IntradayCatalystDefenseConsumer | None = None
    guard_coordinator: LiveGuardCoordinator | None = None
    safety_spine: object | None = None
    loaded_plan_id: str | None = None

    @property
    def instruments(self) -> tuple[str, ...]:
        return tuple(item.strategy_config.instrument_id for item in self.plan_items)


__all__ = [
    "PLAN_LOCKED_NOTIFY_CHANNEL", "AccountEquityMetadataRecord", "AssembledLiveNodeBundle", "DailyPlanReconcilerConfig", "DailyPlanReconcilerDeps", "DailyPlanRolloverReport", "ExtraVenueClientSpec", "FreezeErrorPolicy", "InitialPlanSeedMode", "InstrumentCriticalAlert", "InstrumentPersistencePolicy",
    "InstrumentReadinessContext", "LiveNodeAlertRecord", "LiveNodeAssemblerConfig", "LiveNodeAssemblerDeps", "LiveNodeBuildOptions", "LiveReconcileStopPolicy", "OcoPositionEnforcementPolicy", "OrderSubmissionPolicy", "PlanRolloverListenerConfig", "ReconcileOptions",
    "ReloadStopMode", "ResolveInstrumentsFn", "ResolvedInstrumentEntry", "RolloverLifecycleState", "SipFeederConfigPolicy", "SipFeederSyncResult", "SymbolRolloverDecision", "TelemetryPersistenceMode", "ThesisExitDispatchMode", "WarmupBarQuerySpec", "resolve_position_check_interval_secs",
]
