"""Nautilus v2 backtest and live execution nodes (`nautilus_trader.quant.nodes`)."""

from importlib import import_module as _import_module
from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from nautilus_trader.quant.backtest.bar_utils import BARS_PER_TRADING_YEAR
    from nautilus_trader.quant.backtest.bar_utils import compute_per_period_deflated_sharpe_ratio
    from nautilus_trader.quant.backtest.bar_utils import select_pareto_frontier
    from nautilus_trader.quant.backtest.requests import MAX_LIMIT_COLLAR_MISSED_FILL_RATE
    from nautilus_trader.quant.backtest.requests import IsomorphicBacktestMetrics
    from nautilus_trader.quant.backtest.requests import StressExperimentResult
    from nautilus_trader.quant.backtest.requests import StressFalsificationReport
    from nautilus_trader.quant.backtest.requests import WalkForwardSummary
    from nautilus_trader.quant.backtest.runner import IsomorphicBacktestRunner
    from nautilus_trader.quant.backtest.stress_falsifier import StressFalsifier
    from nautilus_trader.quant.backtest.stress_falsifier import (
        StressFalsifier as StressFalsificationSuite,
    )

from nautilus_trader.quant.nodes.daily_plan_reconciler import DailyPlanReconciler
from nautilus_trader.quant.nodes.intraday_catalyst_defense import FreezeReasonCoordinator
from nautilus_trader.quant.nodes.intraday_catalyst_defense import IntradayCatalystClassifier
from nautilus_trader.quant.nodes.intraday_catalyst_defense import IntradayCatalystDefenseConsumer
from nautilus_trader.quant.nodes.intraday_catalyst_defense import IntradayDefenseConfig
from nautilus_trader.quant.nodes.intraday_catalyst_defense import MacroCalendarEvent
from nautilus_trader.quant.nodes.intraday_catalyst_defense import MacroCalendarWindowScheduler
from nautilus_trader.quant.nodes.live_node import NautilusLiveNodeAssembler
from nautilus_trader.quant.nodes.live_node import build_alpaca_config_from_env
from nautilus_trader.quant.nodes.live_node import build_intraday_catalyst_defense_for_bundle
from nautilus_trader.quant.nodes.live_node import resolve_trading_mode
from nautilus_trader.quant.nodes.live_node import validate_paper_live_isolation
from nautilus_trader.quant.nodes.live_node_types import PLAN_LOCKED_NOTIFY_CHANNEL
from nautilus_trader.quant.nodes.live_node_types import AssembledLiveNodeBundle
from nautilus_trader.quant.nodes.live_node_types import DailyPlanReconcilerConfig
from nautilus_trader.quant.nodes.live_node_types import DailyPlanReconcilerDeps
from nautilus_trader.quant.nodes.live_node_types import DailyPlanRolloverReport
from nautilus_trader.quant.nodes.live_node_types import ExtraVenueClientSpec
from nautilus_trader.quant.nodes.live_node_types import InstrumentPersistencePolicy
from nautilus_trader.quant.nodes.live_node_types import LiveNodeAssemblerConfig
from nautilus_trader.quant.nodes.live_node_types import LiveNodeAssemblerDeps
from nautilus_trader.quant.nodes.live_node_types import LiveNodeBuildOptions
from nautilus_trader.quant.nodes.live_node_types import PlanRolloverListenerConfig
from nautilus_trader.quant.nodes.live_node_types import RolloverLifecycleState
from nautilus_trader.quant.nodes.live_node_types import SymbolRolloverDecision
from nautilus_trader.quant.nodes.plan_rollover_listener import DailyPlanRolloverListener


_BACKTEST_REEXPORTS: dict[str, tuple[str, str]] = {
    "BARS_PER_TRADING_YEAR": ("nautilus_trader.quant.backtest.bar_utils", "BARS_PER_TRADING_YEAR"),
    "MAX_LIMIT_COLLAR_MISSED_FILL_RATE": ("nautilus_trader.quant.backtest.requests", "MAX_LIMIT_COLLAR_MISSED_FILL_RATE"),
    "IsomorphicBacktestMetrics": ("nautilus_trader.quant.backtest.requests", "IsomorphicBacktestMetrics"),
    "IsomorphicBacktestRunner": ("nautilus_trader.quant.backtest.runner", "IsomorphicBacktestRunner"),
    "StressExperimentResult": ("nautilus_trader.quant.backtest.requests", "StressExperimentResult"),
    "StressFalsificationReport": ("nautilus_trader.quant.backtest.requests", "StressFalsificationReport"),
    "StressFalsificationSuite": ("nautilus_trader.quant.backtest.stress_falsifier", "StressFalsifier"),
    "StressFalsifier": ("nautilus_trader.quant.backtest.stress_falsifier", "StressFalsifier"),
    "WalkForwardSummary": ("nautilus_trader.quant.backtest.requests", "WalkForwardSummary"),
    "compute_per_period_deflated_sharpe_ratio": (
        "nautilus_trader.quant.backtest.bar_utils",
        "compute_per_period_deflated_sharpe_ratio",
    ),
    "select_pareto_frontier": ("nautilus_trader.quant.backtest.bar_utils", "select_pareto_frontier"),
}


def __getattr__(name: str) -> object:
    spec = _BACKTEST_REEXPORTS.get(name)
    if spec is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return getattr(_import_module(spec[0]), spec[1])


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))


__all__ = [
    "BARS_PER_TRADING_YEAR",
    "MAX_LIMIT_COLLAR_MISSED_FILL_RATE",
    "PLAN_LOCKED_NOTIFY_CHANNEL",
    "AssembledLiveNodeBundle",
    "DailyPlanReconciler",
    "DailyPlanReconcilerConfig",
    "DailyPlanReconcilerDeps",
    "DailyPlanRolloverListener",
    "DailyPlanRolloverReport",
    "ExtraVenueClientSpec",
    "FreezeReasonCoordinator",
    "InstrumentPersistencePolicy",
    "IntradayCatalystClassifier",
    "IntradayCatalystDefenseConsumer",
    "IntradayDefenseConfig",
    "IsomorphicBacktestMetrics",
    "IsomorphicBacktestRunner",
    "LiveNodeAssemblerConfig",
    "LiveNodeAssemblerDeps",
    "LiveNodeBuildOptions",
    "MacroCalendarEvent",
    "MacroCalendarWindowScheduler",
    "NautilusLiveNodeAssembler",
    "PlanRolloverListenerConfig",
    "RolloverLifecycleState",
    "StressExperimentResult",
    "StressFalsificationReport",
    "StressFalsificationSuite",
    "StressFalsifier",
    "SymbolRolloverDecision",
    "WalkForwardSummary",
    "build_alpaca_config_from_env",
    "build_intraday_catalyst_defense_for_bundle",
    "compute_per_period_deflated_sharpe_ratio",
    "resolve_trading_mode",
    "select_pareto_frontier",
    "validate_paper_live_isolation",
]
