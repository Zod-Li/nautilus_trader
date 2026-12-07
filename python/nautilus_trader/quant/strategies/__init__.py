"""Pre-audited Nautilus v2 strategy archetypes and registry (`nautilus_trader.quant.strategies`)."""

from nautilus_trader.quant.strategies.alpha_swing_execution import AlphaSwingExecutionConfig
from nautilus_trader.quant.strategies.alpha_swing_execution import AlphaSwingExecutionStrategy
from nautilus_trader.quant.strategies.base import TIMEFRAME_TO_BAR_SPEC
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig
from nautilus_trader.quant.strategies.base import ContingentOrderHandling
from nautilus_trader.quant.strategies.base import EntryPolicyConfig
from nautilus_trader.quant.strategies.base import OrderPricingMode
from nautilus_trader.quant.strategies.base import StopRatchetConfig
from nautilus_trader.quant.strategies.base import StrategyContractBuildOptions
from nautilus_trader.quant.strategies.base import StrategyLogVerbosity
from nautilus_trader.quant.strategies.base import StrategyProtectiveStopPolicy
from nautilus_trader.quant.strategies.base import TelemetryStrategyConfig
from nautilus_trader.quant.strategies.base import format_datainfra_bar_type
from nautilus_trader.quant.strategies.base import required_warmup_bars
from nautilus_trader.quant.strategies.entry_models import EntrySignalRequest
from nautilus_trader.quant.strategies.mean_reversion import MeanReversionConfig
from nautilus_trader.quant.strategies.mean_reversion import MeanReversionStrategy
from nautilus_trader.quant.strategies.registry import STRATEGY_ARCHETYPE_REGISTRY
from nautilus_trader.quant.strategies.registry import ArchetypeDescriptor
from nautilus_trader.quant.strategies.registry import create_strategy_config_from_contract
from nautilus_trader.quant.strategies.registry import get_archetype_descriptor
from nautilus_trader.quant.strategies.registry import instantiate_strategy_by_archetype
from nautilus_trader.quant.strategies.registry import instantiate_strategy_from_contract
from nautilus_trader.quant.strategies.registry import list_strategy_archetype_schemas
from nautilus_trader.quant.strategies.trend_momentum import TrendMomentumConfig
from nautilus_trader.quant.strategies.trend_momentum import TrendMomentumStrategy
from nautilus_trader.quant.strategies.volatility_breakout import VolatilityBreakoutConfig
from nautilus_trader.quant.strategies.volatility_breakout import VolatilityBreakoutStrategy


__all__ = [
    "STRATEGY_ARCHETYPE_REGISTRY",
    "TIMEFRAME_TO_BAR_SPEC",
    "AlphaSwingExecutionConfig",
    "AlphaSwingExecutionStrategy",
    "ArchetypeDescriptor",
    "BaseArchetypeStrategy",
    "BaseArchetypeStrategyConfig",
    "ContingentOrderHandling",
    "EntryPolicyConfig",
    "EntrySignalRequest",
    "MeanReversionConfig",
    "MeanReversionStrategy",
    "OrderPricingMode",
    "StopRatchetConfig",
    "StrategyContractBuildOptions",
    "StrategyLogVerbosity",
    "StrategyProtectiveStopPolicy",
    "TelemetryStrategyConfig",
    "TrendMomentumConfig",
    "TrendMomentumStrategy",
    "VolatilityBreakoutConfig",
    "VolatilityBreakoutStrategy",
    "create_strategy_config_from_contract",
    "format_datainfra_bar_type",
    "get_archetype_descriptor",
    "instantiate_strategy_by_archetype",
    "instantiate_strategy_from_contract",
    "list_strategy_archetype_schemas",
    "required_warmup_bars",
]
