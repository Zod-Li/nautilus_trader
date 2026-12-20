"""
Registry and reflective schema catalog for pre-audited Nautilus v2 strategy archetypes.

Provides `STRATEGY_ARCHETYPE_REGISTRY`, parameter schema reflection, empirical
calibration bounds, and 1:1 isomorphic instantiation from `PlanItemContract`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from typing import Dict
from typing import List
from typing import Type

from nautilus_trader.quant.contracts.models import SUPPORTED_TIMEFRAMES
from nautilus_trader.quant.contracts.models import ExecAlgorithm
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.strategies.alpha_swing_execution import AlphaSwingExecutionConfig
from nautilus_trader.quant.strategies.alpha_swing_execution import AlphaSwingExecutionStrategy
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig
from nautilus_trader.quant.strategies.base import EntryPolicyConfig
from nautilus_trader.quant.strategies.base import StopRatchetConfig
from nautilus_trader.quant.strategies.base import StrategyContractBuildOptions
from nautilus_trader.quant.strategies.base import TelemetryStrategyConfig
from nautilus_trader.quant.strategies.composable_sleeve_executor import (
    ComposableSleeveArchetypeConfig,
)
from nautilus_trader.quant.strategies.composable_sleeve_executor import (
    ComposableSleeveArchetypeStrategy,
)
from nautilus_trader.quant.strategies.mean_reversion import MeanReversionConfig
from nautilus_trader.quant.strategies.mean_reversion import MeanReversionStrategy
from nautilus_trader.quant.strategies.trend_momentum import TrendMomentumConfig
from nautilus_trader.quant.strategies.trend_momentum import TrendMomentumStrategy
from nautilus_trader.quant.strategies.volatility_breakout import VolatilityBreakoutConfig
from nautilus_trader.quant.strategies.volatility_breakout import VolatilityBreakoutStrategy


ALLOWED_BAR_TIMEFRAMES = SUPPORTED_TIMEFRAMES
MIN_LOOKBACK_WINDOW = 5
MAX_LOOKBACK_WINDOW = 500
MIN_FAST_WINDOW = 2
MIN_SLOW_WINDOW = 3
MIN_ATR_STOP_MULTIPLIER = "0.5"
MAX_ATR_STOP_MULTIPLIER = "10.0"


def _default_parameter_bounds() -> Dict[str, Dict[str, Any]]:
    return {
        "bar_timeframe": {
            "type": "enum",
            "allowed": list(ALLOWED_BAR_TIMEFRAMES),
            "default": "15m",
            "description": "Canonical bar aggregation timeframe from DataInfra.",
        },
        "lookback_window": {
            "type": "integer",
            "min": MIN_LOOKBACK_WINDOW,
            "max": MAX_LOOKBACK_WINDOW,
            "default": 30,
            "description": "Rolling sample window for empirical rank quantiles and MAD Z-scores.",
        },
        "fast_window": {
            "type": "integer",
            "min": MIN_FAST_WINDOW,
            "max": MAX_LOOKBACK_WINDOW - 1,
            "default": 5,
            "description": "Fast rolling window for slope/channel/residual estimation (must be < slow_window).",
        },
        "slow_window": {
            "type": "integer",
            "min": MIN_SLOW_WINDOW,
            "max": MAX_LOOKBACK_WINDOW,
            "default": 20,
            "description": "Slow rolling window for baseline trend/volatility estimation (must be <= lookback_window).",
        },
        "entry_quantile_threshold": {
            "type": "decimal_quantile",
            "min_exclusive": "0.50",
            "max_exclusive": "1.00",
            "default": "0.80",
            "description": "Empirical CDF rank quantile required to trigger an entry signal (R9 zero magic numbers).",
        },
        "exit_quantile_threshold": {
            "type": "decimal_quantile",
            "min_exclusive": "0.00",
            "max_exclusive": "entry_quantile_threshold",
            "default": "0.35",
            "description": "Empirical CDF rank quantile filter threshold (confirmation gate on Trend/Breakout; shared config field unused for 15m oscillator exits under M3 Chandelier policy).",
        },
        "atr_stop_multiplier": {
            "type": "decimal",
            "min": str(MIN_ATR_STOP_MULTIPLIER),
            "max": str(MAX_ATR_STOP_MULTIPLIER),
            "default": "2.0",
            "description": "daily_atr_14 multiplier for initial stop placement and intraday 1m Chandelier ratchet.",
        },
    }


def _alpha_swing_parameter_bounds() -> Dict[str, Dict[str, Any]]:
    bounds = _default_parameter_bounds()
    bounds["lookback_window"] = {
        **bounds["lookback_window"],
        "default": 26,
        "description": "Minimum primary 15m warmup bar count (~1 RTH session) prior to opening-window execution.",
    }
    bounds["fast_window"] = {
        **bounds["fast_window"],
        "default": 2,
        "description": "Opening-window primary bar allowance per RTH session (bars 1..fast_window, aligned with entry_ttl_bars).",
    }
    bounds["slow_window"] = {
        **bounds["slow_window"],
        "default": 20,
        "description": "Target medium-horizon holding window in distinct NY trading sessions (HORIZON_MATURITY_EXIT).",
    }
    bounds["atr_stop_multiplier"] = {
        **bounds["atr_stop_multiplier"],
        "default": "3.0",
        "description": "Horizon-scaled daily_atr_14 multiplier for initial disaster stop and 1m Chandelier ratchet (ADR-0031/ADR-0033).",
    }
    return bounds


@dataclass(frozen=True)
class ArchetypeDescriptor:
    """Metadata and constructors for a pre-audited Nautilus `Strategy` archetype."""

    archetype_id: StrategyArchetypeId
    name: str
    description: str
    config_cls: Type[BaseArchetypeStrategyConfig]
    strategy_cls: Type[BaseArchetypeStrategy]
    parameter_bounds: Dict[str, Dict[str, Any]]

    def to_schema_dict(self) -> Dict[str, Any]:
        """Returns a JSON-serializable reflection schema for MCP discovery and validation."""
        default_spec = ExecutionSpec()
        default_exec_algo_id = (
            ExecAlgorithm.COLLARED_TWAP.value
            if default_spec.exec_algorithm == ExecAlgorithm.COLLARED_TWAP
            else None
        )
        return {
            "archetype_id": self.archetype_id.value,
            "name": self.name,
            "description": self.description,
            "config_class": f"{self.config_cls.__module__}.{self.config_cls.__qualname__}",
            "strategy_class": f"{self.strategy_cls.__module__}.{self.strategy_cls.__qualname__}",
            "exec_algorithm_id": default_exec_algo_id,
            "execution_spec_defaults": default_spec.to_dict(),
            "parameter_bounds": dict(self.parameter_bounds),
        }


STRATEGY_ARCHETYPE_REGISTRY: Dict[StrategyArchetypeId, ArchetypeDescriptor] = {
    StrategyArchetypeId.TREND_MOMENTUM: ArchetypeDescriptor(
        archetype_id=StrategyArchetypeId.TREND_MOMENTUM,
        name="Trend Momentum Strategy",
        description=(
            "Cross-window EMA slope quantile and volatility-standardized momentum "
            "MAD Z-score strategy with adaptive ATR trailing stop."
        ),
        config_cls=TrendMomentumConfig,
        strategy_cls=TrendMomentumStrategy,
        parameter_bounds=_default_parameter_bounds(),
    ),
    StrategyArchetypeId.VOLATILITY_BREAKOUT: ArchetypeDescriptor(
        archetype_id=StrategyArchetypeId.VOLATILITY_BREAKOUT,
        name="Volatility Breakout Strategy",
        description=(
            "Rolling range-expansion channel breakout combined with volume expansion "
            "empirical rank quantiles and volatility-scaled adaptive stops."
        ),
        config_cls=VolatilityBreakoutConfig,
        strategy_cls=VolatilityBreakoutStrategy,
        parameter_bounds=_default_parameter_bounds(),
    ),
    StrategyArchetypeId.MEAN_REVERSION: ArchetypeDescriptor(
        archetype_id=StrategyArchetypeId.MEAN_REVERSION,
        name="Mean Reversion Strategy",
        description=(
            "Rolling residual non-parametric MAD Z-score and volume-weighted price "
            "deviation quantile strategy reverting toward rolling equilibrium."
        ),
        config_cls=MeanReversionConfig,
        strategy_cls=MeanReversionStrategy,
        parameter_bounds=_default_parameter_bounds(),
    ),
    StrategyArchetypeId.ALPHA_SWING_EXECUTION: ArchetypeDescriptor(
        archetype_id=StrategyArchetypeId.ALPHA_SWING_EXECUTION,
        name="Alpha Swing Execution Strategy",
        description=(
            "Medium-horizon (1d / h>=20) cross-sectional alpha execution archetype: "
            "RTH opening-window COLLARED_TWAP entry with daily_atr_14 Chandelier ratchet "
            "and horizon-maturity holding lifecycle."
        ),
        config_cls=AlphaSwingExecutionConfig,
        strategy_cls=AlphaSwingExecutionStrategy,
        parameter_bounds=_alpha_swing_parameter_bounds(),
    ),
    StrategyArchetypeId.COMPOSABLE_SLEEVE: ArchetypeDescriptor(
        archetype_id=StrategyArchetypeId.COMPOSABLE_SLEEVE,
        name="Composable Sleeve Strategy",
        description=(
            "LRC-C composable sleeve singleton executing Phase-A exits/trims and "
            "09:45 ET Phase-B buying-power waterfilling with wide disaster stops."
        ),
        config_cls=ComposableSleeveArchetypeConfig,
        strategy_cls=ComposableSleeveArchetypeStrategy,
        parameter_bounds=_alpha_swing_parameter_bounds(),
    ),
}


def get_archetype_descriptor(
    archetype_id: str | StrategyArchetypeId,
) -> ArchetypeDescriptor:
    """Looks up an `ArchetypeDescriptor` by `StrategyArchetypeId` or string name."""
    resolved = (
        archetype_id
        if isinstance(archetype_id, StrategyArchetypeId)
        else StrategyArchetypeId(str(archetype_id).strip())
    )
    descriptor = STRATEGY_ARCHETYPE_REGISTRY.get(resolved)
    if descriptor is None:
        raise KeyError(f"Unknown strategy archetype_id: {archetype_id!r}")
    return descriptor


def list_strategy_archetype_schemas() -> List[Dict[str, Any]]:
    """Returns reflection schemas for all registered pre-audited strategy archetypes."""
    return [
        descriptor.to_schema_dict()
        for descriptor in STRATEGY_ARCHETYPE_REGISTRY.values()
    ]


def create_strategy_config_from_contract(
    plan_item: PlanItemContract,
    options: StrategyContractBuildOptions | None = None,
) -> BaseArchetypeStrategyConfig:
    """Creates a concrete `StrategyConfig` instance from a locked `PlanItemContract`."""
    descriptor = get_archetype_descriptor(plan_item.strategy_config.archetype_id)
    return descriptor.config_cls.from_plan_item(plan_item=plan_item, options=options)


def instantiate_strategy_from_contract(
    plan_item: PlanItemContract,
    options: StrategyContractBuildOptions | None = None,
) -> BaseArchetypeStrategy:
    """Instantiates the exact pre-audited `Strategy` bound to `plan_item` (1:1 isomorphic)."""
    descriptor = get_archetype_descriptor(plan_item.strategy_config.archetype_id)
    config = descriptor.config_cls.from_plan_item(plan_item=plan_item, options=options)
    return descriptor.strategy_cls(config)


def instantiate_strategy_by_archetype(
    archetype_id: str | StrategyArchetypeId,
    entry_policy: EntryPolicyConfig,
    stop_ratchet: StopRatchetConfig | None = None,
    telemetry: TelemetryStrategyConfig | None = None,
) -> BaseArchetypeStrategy:
    """Validates 3-VO config contracts and instantiates the `Strategy`."""
    descriptor = get_archetype_descriptor(archetype_id)
    config = descriptor.config_cls(
        entry_policy=entry_policy,
        stop_ratchet=stop_ratchet,
        telemetry=telemetry,
    )
    return descriptor.strategy_cls(config)
