"""Canonical Layer 2 public Seam for `nautilus_trader.quant.contracts` (`W1-07`)."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING

from quant_kernel.contracts import StrategySleeveId  # noqa: F401

from nautilus_trader.quant.contracts.models import BAR_TIMEFRAME_DELTAS  # noqa: F401
from nautilus_trader.quant.contracts.models import PENNY_TICK_RULE_612  # noqa: F401
from nautilus_trader.quant.contracts.models import RULE_612_THRESHOLD_USD  # noqa: F401
from nautilus_trader.quant.contracts.models import SUPPORTED_TIMEFRAMES  # noqa: F401
from nautilus_trader.quant.contracts.models import VALID_ITEM_STATUSES  # noqa: F401
from nautilus_trader.quant.contracts.models import ArchetypeStrategyConfig  # noqa: F401
from nautilus_trader.quant.contracts.models import ExecAlgorithm  # noqa: F401
from nautilus_trader.quant.contracts.models import ExecutionSpec  # noqa: F401
from nautilus_trader.quant.contracts.models import ManualPaperModeViolationError  # noqa: F401
from nautilus_trader.quant.contracts.models import MarketableLimitCollar  # noqa: F401
from nautilus_trader.quant.contracts.models import PlanContractValidationError  # noqa: F401
from nautilus_trader.quant.contracts.models import PlanItemContract  # noqa: F401
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope  # noqa: F401
from nautilus_trader.quant.contracts.models import PlanSide  # noqa: F401
from nautilus_trader.quant.contracts.models import StrategyArchetypeId  # noqa: F401
from nautilus_trader.quant.contracts.models import TriggerPolicy  # noqa: F401
from nautilus_trader.quant.contracts.models import assert_paper_mode_for_manual_item  # noqa: F401
from nautilus_trader.quant.contracts.models import compute_intraday_entry_valid_until  # noqa: F401
from nautilus_trader.quant.contracts.models import (
    default_limit_collar_atr_for_archetype,  # noqa: F401
)
from nautilus_trader.quant.contracts.models import quantize_price_rule_612  # noqa: F401
from nautilus_trader.quant.contracts.models import rule_612_tick_size  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import LIQ_BUCKET_MEDIAN_QUANTILE  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import (
    MAX_LIMIT_COLLAR_MISSED_FILL_RATE,  # noqa: F401
)
from nautilus_trader.quant.contracts.regime_table import (
    MIN_POOLED_REGIME_SAMPLE_TRADES,  # noqa: F401
)
from nautilus_trader.quant.contracts.regime_table import VOL_BUCKET_LOWER_TERTILE  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import VOL_BUCKET_UPPER_TERTILE  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import FrozenRegimeParamRecord  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import FrozenRegimeParamTable  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import LiqBucket  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import RegimeBucketAssignment  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import RegimeCellQuery  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import RegimeStressAuditSummary  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import RegimeTableReadScope  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import VolBucket  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import classify_3x2_regime_bucket  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import classify_liq_bucket  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import classify_vol_bucket  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import (
    compute_composite_vol_quantile,  # noqa: F401
)
from nautilus_trader.quant.contracts.regime_table import records_differ_from_active  # noqa: F401
from nautilus_trader.quant.contracts.regime_table import (
    resolve_archetype_for_dominant_style,  # noqa: F401
)
from nautilus_trader.quant.contracts.repository import PlanContractRepository  # noqa: F401


if TYPE_CHECKING:
    from nautilus_trader.adapters.datainfra import DataInfraCatalog  # noqa: F401
    from nautilus_trader.adapters.datainfra import DataInfraConfig  # noqa: F401
    from nautilus_trader.model import Bar  # noqa: F401
    from nautilus_trader.model import BarType  # noqa: F401
    from nautilus_trader.model import Price  # noqa: F401
    from nautilus_trader.model import Quantity  # noqa: F401
    from nautilus_trader.quant.backtest import *  # noqa: F403
    from nautilus_trader.quant.contracts.alpha_swing import *  # noqa: F403
    from nautilus_trader.quant.contracts.control_intent import (
        ControlIntentConsumerPort as ControlIntentConsumerPort,
    )
    from nautilus_trader.quant.contracts.control_intent import (
        ControlIntentEvent as ControlIntentEvent,
    )
    from nautilus_trader.quant.contracts.control_intent import (
        ControlIntentKind as ControlIntentKind,
    )
    from nautilus_trader.quant.contracts.control_intent import (
        ExecutionLeaseGuardPort as ExecutionLeaseGuardPort,
    )
    from nautilus_trader.quant.contracts.directive import CarryOverDecision as CarryOverDecision
    from nautilus_trader.quant.contracts.directive import CarryOverDirective as CarryOverDirective
    from nautilus_trader.quant.contracts.directive import (
        ComposableSleeveConfig as ComposableSleeveConfig,
    )
    from nautilus_trader.quant.contracts.directive import DailyDirective as DailyDirective
    from nautilus_trader.quant.contracts.directive import DirectiveProvenance as DirectiveProvenance
    from nautilus_trader.quant.contracts.directive import (
        ExitAlphaDecayCarryOver as ExitAlphaDecayCarryOver,
    )
    from nautilus_trader.quant.contracts.directive import (
        ExitCircuitCarryOver as ExitCircuitCarryOver,
    )
    from nautilus_trader.quant.contracts.directive import (
        ExitHorizonCarryOver as ExitHorizonCarryOver,
    )
    from nautilus_trader.quant.contracts.directive import (
        ExitThesisSevereCarryOver as ExitThesisSevereCarryOver,
    )
    from nautilus_trader.quant.contracts.directive import HoldCarryOver as HoldCarryOver
    from nautilus_trader.quant.contracts.directive import LockedEntryItem as LockedEntryItem
    from nautilus_trader.quant.contracts.directive import SessionContext as SessionContext
    from nautilus_trader.quant.contracts.directive import (
        SleeveRebalanceDirective as SleeveRebalanceDirective,
    )
    from nautilus_trader.quant.contracts.directive import (
        TightenStopCarryOver as TightenStopCarryOver,
    )
    from nautilus_trader.quant.contracts.directive import (
        TrimRebalanceCarryOver as TrimRebalanceCarryOver,
    )
    from nautilus_trader.quant.contracts.ports import ArmStopAction as ArmStopAction
    from nautilus_trader.quant.contracts.ports import BrokerOpenOrderView as BrokerOpenOrderView
    from nautilus_trader.quant.contracts.ports import BrokerOrderSide as BrokerOrderSide
    from nautilus_trader.quant.contracts.ports import BrokerOrderStatus as BrokerOrderStatus
    from nautilus_trader.quant.contracts.ports import BrokerOrderType as BrokerOrderType
    from nautilus_trader.quant.contracts.ports import BrokerPositionProbe as BrokerPositionProbe
    from nautilus_trader.quant.contracts.ports import BrokerProbeResult as BrokerProbeResult
    from nautilus_trader.quant.contracts.ports import CancelFollowup as CancelFollowup
    from nautilus_trader.quant.contracts.ports import (
        CancelRemainingEntryAction as CancelRemainingEntryAction,
    )
    from nautilus_trader.quant.contracts.ports import (
        CorporateActionAdjustment as CorporateActionAdjustment,
    )
    from nautilus_trader.quant.contracts.ports import EntryFillView as EntryFillView
    from nautilus_trader.quant.contracts.ports import EntryWindow as EntryWindow
    from nautilus_trader.quant.contracts.ports import EntryWindowAnchor as EntryWindowAnchor
    from nautilus_trader.quant.contracts.ports import ExitFillView as ExitFillView
    from nautilus_trader.quant.contracts.ports import ExitRouterDeps as ExitRouterDeps
    from nautilus_trader.quant.contracts.ports import ExitStatus as ExitStatus
    from nautilus_trader.quant.contracts.ports import ExitTicket as ExitTicket
    from nautilus_trader.quant.contracts.ports import ExitTicketJournalPort as ExitTicketJournalPort
    from nautilus_trader.quant.contracts.ports import FactorLinkageShare as FactorLinkageShare
    from nautilus_trader.quant.contracts.ports import LimitOrderPrice as LimitOrderPrice
    from nautilus_trader.quant.contracts.ports import LotLedgerPort as LotLedgerPort
    from nautilus_trader.quant.contracts.ports import NoOrderPrice as NoOrderPrice
    from nautilus_trader.quant.contracts.ports import NoProtectionAction as NoProtectionAction
    from nautilus_trader.quant.contracts.ports import OrderEventView as OrderEventView
    from nautilus_trader.quant.contracts.ports import OrderPriceSpec as OrderPriceSpec
    from nautilus_trader.quant.contracts.ports import ProbeUnavailable as ProbeUnavailable
    from nautilus_trader.quant.contracts.ports import ProtectionAction as ProtectionAction
    from nautilus_trader.quant.contracts.ports import ProtectionActionKind as ProtectionActionKind
    from nautilus_trader.quant.contracts.ports import SessionCalendarView as SessionCalendarView
    from nautilus_trader.quant.contracts.ports import SessionInstant as SessionInstant
    from nautilus_trader.quant.contracts.ports import StopLimitOrderPrice as StopLimitOrderPrice
    from nautilus_trader.quant.contracts.ports import StopOrderPrice as StopOrderPrice
    from nautilus_trader.quant.contracts.ports import StopRatchetOutcome as StopRatchetOutcome
    from nautilus_trader.quant.contracts.ports import StopRatchetResult as StopRatchetResult
    from nautilus_trader.quant.contracts.ports import TradingHaltState as TradingHaltState
    from nautilus_trader.quant.contracts.position_book import BookPosition as BookPosition
    from nautilus_trader.quant.contracts.position_book import LivePositionBook as LivePositionBook
    from nautilus_trader.quant.contracts.position_book import (
        LivePositionBookPort as LivePositionBookPort,
    )
    from nautilus_trader.quant.contracts.position_book import LotView as LotView
    from nautilus_trader.quant.mcp.schemas import ALLOWED_MCP_TOOL_NAMES  # noqa: F401
    from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError  # noqa: F401
    from nautilus_trader.quant.mcp.schemas import McpSecurityViolationError  # noqa: F401
    from nautilus_trader.quant.mcp.schemas import assert_no_code_injection  # noqa: F401
    from nautilus_trader.quant.nodes.live_node import resolve_trading_mode  # noqa: F401
    from nautilus_trader.quant.nodes.microstructure import (
        CausalMarketMicrostructureEstimator,  # noqa: F401
    )
    from nautilus_trader.quant.nodes.microstructure import (
        InsufficientMicrostructureDataError,  # noqa: F401
    )
    from nautilus_trader.quant.nodes.microstructure import (
        MicrostructureImpactEstimate,  # noqa: F401
    )
    from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig  # noqa: F401
    from nautilus_trader.quant.strategies.registry import get_archetype_descriptor  # noqa: F401

_LAZY_MODS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("nautilus_trader.quant.contracts.alpha_swing", (
        "ALPHA_SWING_CALIBRATION_LOOKBACK_BARS_15M", "ALPHA_SWING_CALIBRATION_LOOKBACK_SESSIONS",
        "MAX_VERIFIED_ALPHA_EXPECTANCY_PCT", "AlphaSwingDailyEvent", "AlphaSwingEventPlan",
        "AlphaSwingPanelHooks", "AlphaSwingPlanRequest", "AlphaSwingRunOptions", "AlphaSwingStressMetrics",
        "BucketTaskInput", "MaterializedSwingEvent", "SwingAggMetricsSummary", "SwingStressDecision",
        "assemble_quarterly_summary", "build_alpha_swing_audit_payload",
        "build_alpha_swing_candidate_grid", "build_alpha_swing_task_dict", "build_conditional_candidate_failures",
        "build_empty_cell_audit", "compute_session_clustered_benchmark_hurdle", "evaluate_h0_conditional_viability",
        "execute_corrupt_inactive_purge", "log_cell_calibration_outcome", "materialize_15m_swing_events",
        "normalize_equity_symbol", "persist_failed_cell_audit", "plan_causal_alpha_swing_events",
        "query_authoritative_1d_holdout_edge_pg", "resolve_event_window_plan_item",
        "resolve_panel_context_overrides", "run_alpha_swing_panel_calibration", "summarize_cell_calibration_outcome",
    )),
    ("nautilus_trader.quant.backtest.requests", (
        "BacktestBarInputs", "BacktestConfigurationError", "BacktestFrictionOverrides",
        "BacktestLatencyProfile", "BacktestProtectiveStopPolicy", "BacktestRunArtifacts",
        "BacktestRunRequest", "BacktestRunnerConfig", "BrokerFeeProfileConfig",
        "ConditionalEventWindow", "HistoricalDataLoadRequest", "IsomorphicBacktestMetrics",
        "LatencyMode", "LoadedHistoricalBundle", "MultiCycleReanchorMode", "OrderSubmissionMode",
        "StressExperimentResult", "StressFalsificationReport", "StressFalsificationRequest",
        "StressFalsifierConfig", "TradeCycleRecord", "WalkForwardRequest", "WalkForwardSummary",
    )),
    ("nautilus_trader.quant.backtest.bar_utils", (
        "BARS_PER_TRADING_YEAR", "BacktestHeldSessionHydrator", "TIMEFRAME_STEP_NS",
        "bar_step_ns", "compute_per_period_deflated_sharpe_ratio", "compute_rth_bar_close_ns",
        "create_default_equity", "select_pareto_frontier", "sort_bars_deterministic",
    )),
    ("nautilus_trader.quant.backtest.reanchor_adapter", (
        "BacktestMultiCycleReanchorAdapter", "build_backtest_plan_gate",
    )),
    ("nautilus_trader.quant.backtest.telemetry_bridge", ("BacktestTelemetryWiring",)),
    ("nautilus_trader.quant.backtest.metrics", (
        "BacktestMetricsExtractor", "EquityCurveBuilder", "MetricsExtractionContext",
    )),
    ("nautilus_trader.quant.backtest.runner", (
        "IsomorphicBacktestRunner", "build_datainfra_config_from_env",
    )),
    ("nautilus_trader.quant.backtest.gap_shock", (
        "LimitCollarMissedFillEvaluator", "TailAdverseGapInjector",
    )),
    ("nautilus_trader.quant.backtest.conditional_swing", ("ConditionalSwingWindowEvaluator",)),
    ("nautilus_trader.quant.backtest.stress_falsifier", ("StressFalsifier",)),
    (
        "nautilus_trader.quant.nodes.microstructure",
        ("CausalMarketMicrostructureEstimator", "InsufficientMicrostructureDataError", "MicrostructureImpactEstimate"),
    ),
    ("nautilus_trader.model", ("Bar", "BarType", "Price", "Quantity")),
    ("nautilus_trader.adapters.datainfra", ("DataInfraCatalog", "DataInfraConfig")),
    ("nautilus_trader.quant.mcp.schemas", ("ALLOWED_MCP_TOOL_NAMES", "McpPlanLockRejectedError", "McpSecurityViolationError", "assert_no_code_injection")),
    ("nautilus_trader.quant.strategies.registry", ("get_archetype_descriptor",)),
    ("nautilus_trader.quant.strategies.base", ("BaseArchetypeStrategyConfig",)),
    ("nautilus_trader.quant.contracts.ports", (
        "ArmStopAction", "BrokerOpenOrderView", "BrokerOrderSide", "BrokerOrderStatus", "BrokerOrderType",
        "BrokerPositionProbe", "BrokerProbeResult", "CancelFollowup", "CancelRemainingEntryAction", "CorporateActionAdjustment",
        "EntryFillView", "EntryWindow", "EntryWindowAnchor", "ExitFillView", "ExitRouterDeps", "ExitStatus",
        "ExitTicket", "ExitTicketJournalPort", "FactorLinkageShare", "LimitOrderPrice", "LotLedgerPort",
        "NoOrderPrice", "NoProtectionAction", "OrderEventView", "OrderPriceSpec", "ProbeUnavailable",
        "ProtectionAction", "ProtectionActionKind", "SessionCalendarView", "SessionInstant",
        "StopLimitOrderPrice", "StopOrderPrice", "StopRatchetOutcome", "StopRatchetResult", "TradingHaltState",
        "TrailingStopOrderPrice",
    )),
    ("nautilus_trader.quant.contracts.position_book", (
        "BookPosition", "LivePositionBook", "LivePositionBookPort", "LotView",
    )),
    ("nautilus_trader.quant.contracts.directive", (
        "NATIVE_SLEEVE_DIRECT_TAG", "CarryOverDecision", "CarryOverDirective", "ComposableSleeveConfig", "DailyDirective",
        "DirectiveProvenance", "ExitAlphaDecayCarryOver", "ExitCircuitCarryOver", "ExitHorizonCarryOver",
        "ExitThesisSevereCarryOver", "HoldCarryOver", "LockedEntryItem", "SessionContext",
        "SleeveRebalanceDirective", "TightenStopCarryOver", "TrimRebalanceCarryOver",
        "canonical_entry_fill_token", "canonical_fill_timestamp_ns", "canonical_root_client_order_id",
    )),
    ("nautilus_trader.quant.contracts.control_intent", (
        "ControlIntentConsumerPort", "ControlIntentEvent", "ControlIntentKind", "ExecutionLeaseGuardPort",
    )),
    ("nautilus_trader.quant.nodes.live_node", ("SipFeederSubscriptionClient", "resolve_trading_mode")),
    ("nautilus_trader.quant.mcp._plan_compiler_helpers", ("sync_plan_sip_feeder_or_abort",)),
)
_LAZY_SEAM_EXPORTS: dict[str, tuple[str, str]] = {sym: (mod, sym) for mod, syms in _LAZY_MODS for sym in syms}
_DIRECT_EXPORTS: tuple[str, ...] = (
    "ArchetypeStrategyConfig", "BAR_TIMEFRAME_DELTAS", "ExecAlgorithm", "ExecutionSpec", "FrozenRegimeParamRecord",
    "FrozenRegimeParamTable", "LIQ_BUCKET_MEDIAN_QUANTILE", "LiqBucket", "MAX_LIMIT_COLLAR_MISSED_FILL_RATE",
    "MIN_POOLED_REGIME_SAMPLE_TRADES", "ManualPaperModeViolationError", "MarketableLimitCollar",
    "PENNY_TICK_RULE_612", "PlanContractRepository", "PlanContractValidationError", "PlanItemContract",
    "PlanRiskEnvelope", "PlanSide", "RULE_612_THRESHOLD_USD", "RegimeBucketAssignment", "RegimeCellQuery",
    "RegimeStressAuditSummary", "RegimeTableReadScope", "SUPPORTED_TIMEFRAMES", "StrategyArchetypeId",
    "StrategySleeveId", "TriggerPolicy", "VALID_ITEM_STATUSES", "VOL_BUCKET_LOWER_TERTILE",
    "VOL_BUCKET_UPPER_TERTILE", "VolBucket",
    "assert_paper_mode_for_manual_item", "classify_3x2_regime_bucket", "classify_liq_bucket",
    "classify_vol_bucket", "compute_composite_vol_quantile", "compute_intraday_entry_valid_until",
    "default_limit_collar_atr_for_archetype", "quantize_price_rule_612", "records_differ_from_active",
    "resolve_archetype_for_dominant_style", "rule_612_tick_size",
)
__all__ = sorted([*_DIRECT_EXPORTS, *_LAZY_SEAM_EXPORTS.keys()])


def __getattr__(name: str) -> object:
    spec = _LAZY_SEAM_EXPORTS.get(name)
    if spec is not None:
        return getattr(import_module(spec[0]), spec[1])
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return list(__all__)
