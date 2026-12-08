"""Canonical Layer 2 public Seam for `nautilus_trader.quant.contracts` (`W1-07`)."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING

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
    ("nautilus_trader.quant.nodes.live_node", ("resolve_trading_mode",)),
)
_LAZY_SEAM_EXPORTS: dict[str, tuple[str, str]] = {sym: (mod, sym) for mod, syms in _LAZY_MODS for sym in syms}
_DIRECT_EXPORTS: tuple[str, ...] = (
    "ArchetypeStrategyConfig", "BAR_TIMEFRAME_DELTAS", "ExecAlgorithm", "ExecutionSpec", "FrozenRegimeParamRecord",
    "FrozenRegimeParamTable", "LIQ_BUCKET_MEDIAN_QUANTILE", "LiqBucket", "MAX_LIMIT_COLLAR_MISSED_FILL_RATE",
    "MIN_POOLED_REGIME_SAMPLE_TRADES", "ManualPaperModeViolationError", "MarketableLimitCollar",
    "PENNY_TICK_RULE_612", "PlanContractRepository", "PlanContractValidationError", "PlanItemContract",
    "PlanRiskEnvelope", "PlanSide", "RULE_612_THRESHOLD_USD", "RegimeBucketAssignment", "RegimeCellQuery",
    "RegimeStressAuditSummary", "RegimeTableReadScope", "SUPPORTED_TIMEFRAMES", "StrategyArchetypeId",
    "TriggerPolicy", "VALID_ITEM_STATUSES", "VOL_BUCKET_LOWER_TERTILE", "VOL_BUCKET_UPPER_TERTILE", "VolBucket",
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
