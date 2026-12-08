"""Isomorphic backtesting, multi-cycle re-anchoring, and counterfactual stress falsification (`W2-09`)."""

from __future__ import annotations

from nautilus_trader.quant.backtest.bar_utils import BARS_PER_TRADING_YEAR
from nautilus_trader.quant.backtest.bar_utils import TIMEFRAME_STEP_NS
from nautilus_trader.quant.backtest.bar_utils import BacktestHeldSessionHydrator
from nautilus_trader.quant.backtest.bar_utils import bar_step_ns
from nautilus_trader.quant.backtest.bar_utils import compute_per_period_deflated_sharpe_ratio
from nautilus_trader.quant.backtest.bar_utils import compute_rth_bar_close_ns
from nautilus_trader.quant.backtest.bar_utils import create_default_equity
from nautilus_trader.quant.backtest.bar_utils import select_pareto_frontier
from nautilus_trader.quant.backtest.bar_utils import sort_bars_deterministic
from nautilus_trader.quant.backtest.conditional_swing import ConditionalSwingWindowEvaluator
from nautilus_trader.quant.backtest.gap_shock import LimitCollarMissedFillEvaluator
from nautilus_trader.quant.backtest.gap_shock import TailAdverseGapInjector
from nautilus_trader.quant.backtest.metrics import BacktestMetricsExtractor
from nautilus_trader.quant.backtest.metrics import EquityCurveBuilder
from nautilus_trader.quant.backtest.metrics import MetricsExtractionContext
from nautilus_trader.quant.backtest.reanchor_adapter import BacktestMultiCycleReanchorAdapter
from nautilus_trader.quant.backtest.reanchor_adapter import build_backtest_plan_gate
from nautilus_trader.quant.backtest.requests import MAX_LIMIT_COLLAR_MISSED_FILL_RATE
from nautilus_trader.quant.backtest.requests import BacktestBarInputs
from nautilus_trader.quant.backtest.requests import BacktestConfigurationError
from nautilus_trader.quant.backtest.requests import BacktestFrictionOverrides
from nautilus_trader.quant.backtest.requests import BacktestLatencyProfile
from nautilus_trader.quant.backtest.requests import BacktestProtectiveStopPolicy
from nautilus_trader.quant.backtest.requests import BacktestRunArtifacts
from nautilus_trader.quant.backtest.requests import BacktestRunnerConfig
from nautilus_trader.quant.backtest.requests import BacktestRunRequest
from nautilus_trader.quant.backtest.requests import BrokerFeeProfileConfig
from nautilus_trader.quant.backtest.requests import ConditionalEventWindow
from nautilus_trader.quant.backtest.requests import HistoricalDataLoadRequest
from nautilus_trader.quant.backtest.requests import IsomorphicBacktestMetrics
from nautilus_trader.quant.backtest.requests import LatencyMode
from nautilus_trader.quant.backtest.requests import LoadedHistoricalBundle
from nautilus_trader.quant.backtest.requests import MultiCycleReanchorMode
from nautilus_trader.quant.backtest.requests import OrderSubmissionMode
from nautilus_trader.quant.backtest.requests import StressExperimentResult
from nautilus_trader.quant.backtest.requests import StressFalsificationReport
from nautilus_trader.quant.backtest.requests import StressFalsificationRequest
from nautilus_trader.quant.backtest.requests import StressFalsifierConfig
from nautilus_trader.quant.backtest.requests import TradeCycleRecord
from nautilus_trader.quant.backtest.requests import WalkForwardRequest
from nautilus_trader.quant.backtest.requests import WalkForwardSummary
from nautilus_trader.quant.backtest.runner import IsomorphicBacktestRunner
from nautilus_trader.quant.backtest.runner import build_datainfra_config_from_env
from nautilus_trader.quant.backtest.stress_falsifier import StressFalsifier
from nautilus_trader.quant.backtest.telemetry_bridge import BacktestTelemetryWiring


__all__ = [
    "BARS_PER_TRADING_YEAR", "MAX_LIMIT_COLLAR_MISSED_FILL_RATE", "TIMEFRAME_STEP_NS",
    "BacktestBarInputs", "BacktestConfigurationError", "BacktestFrictionOverrides",
    "BacktestHeldSessionHydrator", "BacktestLatencyProfile", "BacktestMetricsExtractor",
    "BacktestMultiCycleReanchorAdapter", "BacktestProtectiveStopPolicy", "BacktestRunArtifacts",
    "BacktestRunRequest", "BacktestRunnerConfig", "BacktestTelemetryWiring",
    "BrokerFeeProfileConfig", "ConditionalEventWindow", "ConditionalSwingWindowEvaluator",
    "EquityCurveBuilder", "HistoricalDataLoadRequest", "IsomorphicBacktestMetrics",
    "IsomorphicBacktestRunner", "LatencyMode", "LimitCollarMissedFillEvaluator",
    "LoadedHistoricalBundle", "MetricsExtractionContext", "MultiCycleReanchorMode",
    "OrderSubmissionMode", "StressExperimentResult", "StressFalsificationReport",
    "StressFalsificationRequest", "StressFalsifier", "StressFalsifierConfig",
    "TailAdverseGapInjector", "TradeCycleRecord", "WalkForwardRequest",
    "WalkForwardSummary", "bar_step_ns", "build_backtest_plan_gate",
    "build_datainfra_config_from_env", "compute_per_period_deflated_sharpe_ratio",
    "compute_rth_bar_close_ns", "create_default_equity", "select_pareto_frontier",
    "sort_bars_deterministic",
]
