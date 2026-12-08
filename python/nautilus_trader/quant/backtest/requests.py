"""Strongly typed request, configuration, and report contracts for `quant.backtest` (`W2-09`)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from dataclasses import field
from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import Mapping
from typing import Sequence

from quant_kernel.contracts import ConfigCenterPort
from quant_kernel.contracts import IbkrProFeeSchedule
from quant_kernel.contracts import MarketImpactSpec
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import resolve_fee_policy

from nautilus_trader.adapters.datainfra import DataInfraConfig
from nautilus_trader.execution import FillModel
from nautilus_trader.model import Bar
from nautilus_trader.model import Equity
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import QuoteTick
from nautilus_trader.quant.contracts.models import PlanItemContract


MAX_LIMIT_COLLAR_MISSED_FILL_RATE: float = 0.35


class BacktestConfigurationError(ValueError):
    """Raised fail-closed when backtest inputs violate financial or R9 invariants."""


class OrderSubmissionMode(StrEnum):
    """Entry order pricing mode for `IsomorphicBacktestRunner`."""

    COLLARED_LIMIT = "COLLARED_LIMIT"
    MARKET_ONLY = "MARKET_ONLY"


class BacktestProtectiveStopPolicy(StrEnum):
    """Protective stop attachment policy for backtest runs."""

    ATTACH_ON_ENTRY = "ATTACH_ON_ENTRY"
    DISABLED = "DISABLED"


class LatencyMode(StrEnum):
    """Venue execution latency profile mode."""

    CALIBRATED_ALPACA_REST = "CALIBRATED_ALPACA_REST"
    CUSTOM = "CUSTOM"


class MultiCycleReanchorMode(StrEnum):
    """Multi-cycle flat-position envelope re-anchoring mode."""

    AUTO_FROM_CONTRACT = "AUTO_FROM_CONTRACT"
    SINGLE_CYCLE_STRICT = "SINGLE_CYCLE_STRICT"
    MULTI_CYCLE_REANCHOR = "MULTI_CYCLE_REANCHOR"


def _require_finite_non_negative(val: float, name: str) -> float:
    fval = float(val)
    if not math.isfinite(fval) or fval < 0.0:
        raise BacktestConfigurationError(f"{name} must be finite and >= 0, got {val!r}")
    return fval


@dataclass(frozen=True, slots=True)
class BacktestLatencyProfile:
    """Validated latency model profile aligning backtest venue with live REST/WS execution."""

    mode: LatencyMode = LatencyMode.CALIBRATED_ALPACA_REST
    base_latency_nanos: int = 25_000_000
    insert_latency_nanos: int = 35_000_000
    update_latency_nanos: int = 40_000_000
    cancel_latency_nanos: int = 35_000_000

    def __post_init__(self) -> None:
        """Validate latency mode and non-negative nanosecond bounds fail-closed."""
        mode = LatencyMode(self.mode)
        object.__setattr__(self, "mode", mode)
        fields = (
            ("base_latency_nanos", self.base_latency_nanos),
            ("insert_latency_nanos", self.insert_latency_nanos),
            ("update_latency_nanos", self.update_latency_nanos),
            ("cancel_latency_nanos", self.cancel_latency_nanos),
        )
        for fname, raw_val in fields:
            val = int(raw_val)
            if val < 0:
                raise BacktestConfigurationError(f"{fname} must be >= 0, got {val}")
            if mode is LatencyMode.CALIBRATED_ALPACA_REST and val <= 0:
                raise BacktestConfigurationError(
                    f"{fname} must be > 0 in CALIBRATED_ALPACA_REST mode, got {val}"
                )
            object.__setattr__(self, fname, val)


@dataclass(frozen=True, slots=True)
class BrokerFeeProfileConfig:
    """Aligns backtest primary & shadow broker profiles 1:1 with `NautilusLiveNodeAssembler`."""

    broker_profile: str = "ALPACA_REG_ONLY"
    shadow_broker_profile: str = "IBKR_PRO_FIXED"
    fee_schedule: IbkrProFeeSchedule = field(default_factory=IbkrProFeeSchedule)

    def __post_init__(self) -> None:
        """Normalize profile identifiers and validate against Layer-0 `resolve_fee_policy`."""
        primary = str(self.broker_profile or "").strip().upper()
        shadow = str(self.shadow_broker_profile or "").strip().upper()
        if not primary or not shadow:
            raise BacktestConfigurationError("broker_profile and shadow_broker_profile must be non-empty")
        try:
            resolve_fee_policy(primary, self.fee_schedule)
            resolve_fee_policy(shadow, self.fee_schedule)
        except ValueError as exc:
            raise BacktestConfigurationError(str(exc)) from exc
        object.__setattr__(self, "broker_profile", primary)
        object.__setattr__(self, "shadow_broker_profile", shadow)


@dataclass(frozen=True, slots=True)
class BacktestRunnerConfig:
    """Immutable constructor configuration replacing the 13-parameter `IsomorphicBacktestRunner.__init__`."""

    starting_capital_usd: Decimal
    dsn: str | None = None
    datainfra_config: DataInfraConfig | None = None
    config_port: ConfigCenterPort | None = None
    system_config: SystemConfig | None = None
    venue_name: str = "ALPACA"
    effective_trials: int = 1
    fee_profile: BrokerFeeProfileConfig = field(default_factory=BrokerFeeProfileConfig)
    latency_profile: BacktestLatencyProfile = field(default_factory=BacktestLatencyProfile)
    market_impact_spec: MarketImpactSpec | None = None
    explicit_half_spread_bps: float | None = None
    explicit_impact_y: float | None = None

    def __post_init__(self) -> None:
        """Validate starting capital, venue, trial count, and optional impact overrides fail-closed."""
        cap = Decimal(str(self.starting_capital_usd))
        if not cap.is_finite() or cap <= Decimal(0):
            raise BacktestConfigurationError(
                f"starting_capital_usd must be finite and > 0, got {self.starting_capital_usd!r}"
            )
        object.__setattr__(self, "starting_capital_usd", cap)
        venue = str(self.venue_name or "").strip().upper()
        if not venue:
            raise BacktestConfigurationError("venue_name must be non-empty")
        object.__setattr__(self, "venue_name", venue)
        trials = int(self.effective_trials)
        if trials < 1:
            raise BacktestConfigurationError(f"effective_trials must be >= 1, got {trials}")
        object.__setattr__(self, "effective_trials", trials)
        if self.explicit_half_spread_bps is not None:
            object.__setattr__(
                self,
                "explicit_half_spread_bps",
                _require_finite_non_negative(self.explicit_half_spread_bps, "explicit_half_spread_bps"),
            )
        if self.explicit_impact_y is not None:
            object.__setattr__(
                self,
                "explicit_impact_y",
                _require_finite_non_negative(self.explicit_impact_y, "explicit_impact_y"),
            )


@dataclass(frozen=True, slots=True)
class HistoricalDataLoadRequest:
    """Declarative request for `IsomorphicBacktestRunner.load_historical_data`."""

    plan_item: PlanItemContract
    start_ns: int | None = None
    end_ns: int | None = None
    load_quotes: bool = False
    load_statuses: bool = False


@dataclass(frozen=True, slots=True)
class LoadedHistoricalBundle:
    """Strongly typed historical dataset returned by `load_historical_data`."""

    equities: tuple[Equity, ...]
    bars: tuple[Bar, ...]
    quotes: tuple[QuoteTick, ...]
    statuses: tuple[InstrumentStatus, ...]
    raw_high_by_key: Mapping[tuple[str, int], float] = field(default_factory=dict)
    raw_low_by_key: Mapping[tuple[str, int], float] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class TradeCycleRecord:
    """Strongly typed closed/open position lifecycle record."""

    instrument_id: str
    opening_order_id: str
    signal_ts_ns: int
    ts_opened: int
    ts_closed: int
    entry_px: float
    net_pnl_usd: float


@dataclass(frozen=True, slots=True)
class BacktestRunArtifacts:
    """Immutable run-artifact snapshot replacing mutable `_last_*` fields on `IsomorphicBacktestRunner`."""

    orders: tuple[object, ...] = ()
    period_returns: tuple[float, ...] = ()
    trade_cycles: tuple[TradeCycleRecord, ...] = ()
    first_entry_fill: tuple[int, float] | None = None


@dataclass(frozen=True, slots=True)
class WalkForwardSummary:
    """In-Sample (IS) and Out-of-Sample (OOS) Walk-Forward evaluation summary."""

    in_sample_bars: int
    out_of_sample_bars: int
    in_sample_sharpe: float
    out_of_sample_sharpe: float
    out_of_sample_dsr: float
    in_sample_net_pnl_usd: float
    out_of_sample_net_pnl_usd: float
    out_of_sample_max_drawdown_pct: float
    retention_ratio: float

    def to_dict(self) -> dict[str, object]:
        """Serialize Walk-Forward metrics into JSON-safe primitives."""
        return {
            "in_sample_bars": self.in_sample_bars,
            "out_of_sample_bars": self.out_of_sample_bars,
            "in_sample_sharpe": round(self.in_sample_sharpe, 6),
            "out_of_sample_sharpe": round(self.out_of_sample_sharpe, 6),
            "out_of_sample_dsr": round(self.out_of_sample_dsr, 6),
            "in_sample_net_pnl_usd": round(self.in_sample_net_pnl_usd, 4),
            "out_of_sample_net_pnl_usd": round(self.out_of_sample_net_pnl_usd, 4),
            "out_of_sample_max_drawdown_pct": round(self.out_of_sample_max_drawdown_pct, 6),
            "retention_ratio": round(self.retention_ratio, 6),
        }


@dataclass(frozen=True, slots=True)
class IsomorphicBacktestMetrics:
    """Structured performance and execution audit metrics from `IsomorphicBacktestRunner`."""

    symbol: str
    archetype_id: str
    bar_timeframe: str
    starting_capital_usd: float
    ending_capital_usd: float
    net_pnl_usd: float
    gross_pnl_usd: float
    total_return_pct: float
    sharpe_ratio: float
    per_period_dsr: float
    max_drawdown_pct: float
    max_single_trade_loss_usd: float
    turnover_ratio: float
    total_commissions_usd: float
    estimated_slippage_cost_usd: float
    total_orders: int
    filled_orders: int
    denied_orders: int
    total_positions: int
    win_rate: float
    profit_factor: float
    plan_gate_admitted_orders: int
    plan_gate_denied_orders: int
    walk_forward: WalkForwardSummary | None = None
    pareto_non_dominated: bool = True
    effective_trials: int = 1

    def to_dict(self) -> dict[str, object]:
        """Serialize backtest metrics into JSON-safe primitives (`inf` -> `None`)."""
        pf_val = round(self.profit_factor, 6) if math.isfinite(self.profit_factor) else None
        return {
            "symbol": self.symbol,
            "archetype_id": self.archetype_id,
            "bar_timeframe": self.bar_timeframe,
            "starting_capital_usd": round(self.starting_capital_usd, 2),
            "ending_capital_usd": round(self.ending_capital_usd, 2),
            "net_pnl_usd": round(self.net_pnl_usd, 4),
            "gross_pnl_usd": round(self.gross_pnl_usd, 4),
            "total_return_pct": round(self.total_return_pct, 6),
            "sharpe_ratio": round(self.sharpe_ratio, 6),
            "per_period_dsr": round(self.per_period_dsr, 6),
            "effective_trials": int(self.effective_trials),
            "max_drawdown_pct": round(self.max_drawdown_pct, 6),
            "max_single_trade_loss_usd": round(self.max_single_trade_loss_usd, 4),
            "turnover_ratio": round(self.turnover_ratio, 6),
            "total_commissions_usd": round(self.total_commissions_usd, 4),
            "estimated_slippage_cost_usd": round(self.estimated_slippage_cost_usd, 4),
            "total_orders": self.total_orders,
            "filled_orders": self.filled_orders,
            "denied_orders": self.denied_orders,
            "total_positions": self.total_positions,
            "win_rate": round(self.win_rate, 6),
            "profit_factor": pf_val,
            "plan_gate_admitted_orders": self.plan_gate_admitted_orders,
            "plan_gate_denied_orders": self.plan_gate_denied_orders,
            "walk_forward": self.walk_forward.to_dict() if self.walk_forward is not None else None,
            "pareto_non_dominated": self.pareto_non_dominated,
        }


@dataclass(frozen=True, slots=True)
class BacktestFrictionOverrides:
    """Optional counterfactual friction and delay overrides for a single run."""

    fee_multiplier: float = 1.0
    slippage_multiplier: float = 1.0
    execution_delay_bars: int = 0
    fill_model: FillModel | None = None


@dataclass(frozen=True, slots=True)
class BacktestBarInputs:
    """In-memory bar, quote, status, and dual-track extreme overrides for backtest execution."""

    bars: Sequence[Bar] | None = None
    warmup_bars: Sequence[Bar] | None = None
    raw_bars: Sequence[Bar] | None = None
    raw_low_by_ts_ns: Mapping[int | tuple[str, int], float] | None = None
    raw_high_by_ts_ns: Mapping[int | tuple[str, int], float] | None = None
    quotes: Sequence[QuoteTick] | None = None
    statuses: Sequence[InstrumentStatus] | None = None
    equities: Sequence[Equity] | None = None
    start_ns: int | None = None
    end_ns: int | None = None


@dataclass(frozen=True, slots=True)
class BacktestRunRequest:
    """Declarative request replacing the 20-parameter `IsomorphicBacktestRunner.run_backtest`."""

    plan_item: PlanItemContract
    inputs: BacktestBarInputs = field(default_factory=BacktestBarInputs)
    submission_mode: OrderSubmissionMode = OrderSubmissionMode.COLLARED_LIMIT
    stop_policy: BacktestProtectiveStopPolicy = BacktestProtectiveStopPolicy.ATTACH_ON_ENTRY
    reanchor_mode: MultiCycleReanchorMode = MultiCycleReanchorMode.AUTO_FROM_CONTRACT
    friction: BacktestFrictionOverrides = field(default_factory=BacktestFrictionOverrides)
    trading_date: date | None = None
    walk_forward: WalkForwardSummary | None = None
    effective_trials: int | None = None


@dataclass(frozen=True, slots=True)
class WalkForwardRequest:
    """Declarative request for Walk-Forward IS/OOS validation."""

    plan_item: PlanItemContract
    bars: Sequence[Bar] | None = None
    equities: Sequence[Equity] | None = None
    in_sample_ratio: float = 0.65
    submission_mode: OrderSubmissionMode = OrderSubmissionMode.COLLARED_LIMIT
    stop_policy: BacktestProtectiveStopPolicy = BacktestProtectiveStopPolicy.ATTACH_ON_ENTRY
    effective_trials: int | None = None


@dataclass(frozen=True, slots=True)
class StressFalsifierConfig:
    """Validated thresholds for `StressFalsifier`."""

    friction_multiplier: float = 2.0
    tail_quantile: Decimal = Decimal("0.95")
    tail_shock_multiplier: float = 1.5
    max_missed_fill_rate: float = MAX_LIMIT_COLLAR_MISSED_FILL_RATE

    def __post_init__(self) -> None:
        """Validate counterfactual stress multipliers and quantile thresholds fail-closed."""
        fric = float(self.friction_multiplier)
        tq = Decimal(str(self.tail_quantile))
        shock = float(self.tail_shock_multiplier)
        miss = float(self.max_missed_fill_rate)
        if not math.isfinite(fric) or fric < 1.5:
            raise BacktestConfigurationError(f"friction_multiplier must be >= 1.5, got {fric}")
        if not tq.is_finite() or not (Decimal(0) < tq < Decimal(1)):
            raise BacktestConfigurationError(f"tail_quantile must be in (0, 1), got {tq}")
        if not math.isfinite(shock) or shock < 1.0:
            raise BacktestConfigurationError(f"tail_shock_multiplier must be >= 1.0, got {shock}")
        if not math.isfinite(miss) or not (0.0 <= miss <= 1.0):
            raise BacktestConfigurationError(f"max_missed_fill_rate must be in [0, 1], got {miss}")
        object.__setattr__(self, "friction_multiplier", fric)
        object.__setattr__(self, "tail_quantile", tq)
        object.__setattr__(self, "tail_shock_multiplier", shock)
        object.__setattr__(self, "max_missed_fill_rate", miss)


@dataclass(frozen=True, slots=True)
class ConditionalEventWindow:
    """Single conditional Top-K swing event window `[start_ts_ns, end_ts_ns]` for one symbol."""

    symbol: str
    start_ts_ns: int
    end_ts_ns: int


@dataclass(frozen=True, slots=True)
class StressExperimentResult:
    """Result of a single counterfactual stress falsification experiment."""

    experiment_name: str
    passed: bool
    metrics: IsomorphicBacktestMetrics
    threshold_description: str
    observed_value: float
    reason: str

    def to_dict(self) -> dict[str, object]:
        """Serialize experiment result into JSON-safe primitives."""
        obs = round(self.observed_value, 6) if math.isfinite(self.observed_value) else None
        return {
            "experiment_name": self.experiment_name,
            "passed": self.passed,
            "threshold_description": self.threshold_description,
            "observed_value": obs,
            "reason": self.reason,
            "metrics": self.metrics.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class StressFalsificationReport:
    """Complete counterfactual falsification report across all 4 mandatory stress tests."""

    symbol: str
    archetype_id: str
    passed: bool
    baseline_metrics: IsomorphicBacktestMetrics
    double_friction_result: StressExperimentResult
    signal_delay_result: StressExperimentResult
    tail_gap_shock_result: StressExperimentResult
    limit_collar_missed_fill_result: StressExperimentResult | None = None
    failure_reasons: tuple[str, ...] = ()
    conditional_event_r_multiples: tuple[float, ...] = ()
    conditional_event_count: int = 0

    def to_dict(self) -> dict[str, object]:
        """Serialize complete falsification report into JSON-safe dictionary."""
        payload: dict[str, object] = {
            "symbol": self.symbol,
            "archetype_id": self.archetype_id,
            "passed": self.passed,
            "baseline_metrics": self.baseline_metrics.to_dict(),
            "double_friction_result": self.double_friction_result.to_dict(),
            "signal_delay_result": self.signal_delay_result.to_dict(),
            "tail_gap_shock_result": self.tail_gap_shock_result.to_dict(),
            "failure_reasons": list(self.failure_reasons),
        }
        if self.limit_collar_missed_fill_result is not None:
            payload["limit_collar_missed_fill_result"] = self.limit_collar_missed_fill_result.to_dict()
        if self.conditional_event_count > 0:
            payload["conditional_event_count"] = int(self.conditional_event_count)
            payload["conditional_event_r_multiples"] = [
                round(float(r), 6) for r in self.conditional_event_r_multiples
            ]
        return payload


@dataclass(frozen=True, slots=True)
class StressFalsificationRequest:
    """Unified declarative request replacing 14-param `run_falsification` & 20-param conditional falsification."""

    plan_item: PlanItemContract | None = None
    inputs: BacktestBarInputs = field(default_factory=BacktestBarInputs)
    bars_by_symbol: Mapping[str, Sequence[Bar]] | None = None
    conditional_windows: Sequence[ConditionalEventWindow] | None = None
    plan_items_by_symbol: Mapping[str, PlanItemContract] | None = None
    plan_items_by_window: Sequence[PlanItemContract] | None = None
    raw_low_by_symbol_ts_ns: Mapping[str, Mapping[int, float]] | None = None
    impact_spec: MarketImpactSpec | None = None
    verified_alpha_expectancy_pct: float | None = None
    submission_mode: OrderSubmissionMode = OrderSubmissionMode.COLLARED_LIMIT
    stop_policy: BacktestProtectiveStopPolicy = BacktestProtectiveStopPolicy.ATTACH_ON_ENTRY
    effective_trials: int | None = None
