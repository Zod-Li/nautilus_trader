"""Immutable configuration value objects, enums, and pure plan-renewal helpers for Nautilus v2 strategies."""

from __future__ import annotations

import math
from dataclasses import dataclass
from dataclasses import replace
from decimal import Decimal
from enum import Enum
from typing import Any
from typing import Dict
from typing import Mapping

from nautilus_trader.model import BarType
from nautilus_trader.model import ExecAlgorithmId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import StrategyId
from nautilus_trader.quant.contracts.execution_seams import ReentryLifecyclePolicy
from nautilus_trader.quant.contracts.models import ArchetypeStrategyConfig
from nautilus_trader.quant.contracts.models import ExecAlgorithm
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.execution_algorithms.collared_twap import COLLARED_TWAP_EXEC_ALGORITHM_ID
from nautilus_trader.quant.strategies.entry_models import format_entry_stop_price
from nautilus_trader.quant.strategies.safe_exit_machine import normalize_external_order_claims
from nautilus_trader.trading import StrategyConfig


TIMEFRAME_TO_BAR_SPEC: Dict[str, str] = {
    "1m": "1-MINUTE-LAST-EXTERNAL",
    "5m": "5-MINUTE-LAST-EXTERNAL",
    "15m": "15-MINUTE-LAST-EXTERNAL",
    "1h": "1-HOUR-LAST-EXTERNAL",
    "4h": "4-HOUR-LAST-EXTERNAL",
    "1d": "1-DAY-LAST-EXTERNAL",
    "1w": "1-WEEK-LAST-EXTERNAL",
}


def format_datainfra_bar_type(instrument_id: str | InstrumentId, bar_timeframe: str) -> BarType:
    """Formats a canonical Nautilus `BarType` for `instrument_id` and `bar_timeframe`."""
    inst_str = str(instrument_id).strip()
    tf = str(bar_timeframe).strip()
    spec = TIMEFRAME_TO_BAR_SPEC.get(tf)
    if spec is None:
        raise ValueError(
            f"Unsupported bar_timeframe '{bar_timeframe}', expected one of {tuple(TIMEFRAME_TO_BAR_SPEC)}"
        )
    return BarType.from_str(f"{inst_str}-{spec}")


def required_warmup_bars(lookback_window: int) -> int:
    """Computes the canonical historical warmup bar count `max(lookback_window * 3, 120)`."""
    if int(lookback_window) <= 0:
        raise ValueError(f"lookback_window must be > 0, got {lookback_window}")
    return max(int(lookback_window) * 3, 120)


def _to_decimal(val: Any, default: str = "0") -> Decimal:
    if val is None:
        return Decimal(default)
    if isinstance(val, Decimal):
        return val
    text = str(val).strip()
    if not text:
        return Decimal(default)
    return Decimal(text.split()[0])


class OrderPricingMode(str, Enum):
    """Order entry pricing mode replacing `use_limit_orders: bool`."""

    COLLARED_LIMIT = "COLLARED_LIMIT"
    MARKET_NO_COLLAR = "MARKET_NO_COLLAR"


class StrategyProtectiveStopPolicy(str, Enum):
    """Automatic protective stop submission policy replacing `submit_protective_stop: bool`."""

    REQUIRED = "REQUIRED"
    DISABLED = "DISABLED"


class ContingentOrderHandling(str, Enum):
    """Contingent order handling policy matching Nautilus `StrategyConfig.manage_contingent_orders`."""

    DISABLED = "DISABLED"
    MANAGED = "MANAGED"


class StrategyLogVerbosity(str, Enum):
    """Strategy engine event/command logging mode replacing `log_events/log_commands: bool`."""

    EVENTS_AND_COMMANDS = "EVENTS_AND_COMMANDS"
    EVENTS_ONLY = "EVENTS_ONLY"
    COMMANDS_ONLY = "COMMANDS_ONLY"
    QUIET = "QUIET"


def _coerce_plan_side(val: str | PlanSide) -> PlanSide:
    return val if isinstance(val, PlanSide) else PlanSide(str(val).strip().lower())


def _coerce_execution_spec(val: ExecutionSpec | Mapping[str, Any] | None, bar_timeframe: str) -> ExecutionSpec:
    if isinstance(val, ExecutionSpec):
        return val
    if val is None:
        return ExecutionSpec(bar_timeframe=bar_timeframe)
    return ExecutionSpec.from_dict(val, default_bar_timeframe=bar_timeframe)


def _coerce_exec_algo_id(val: str | ExecAlgorithmId | None) -> ExecAlgorithmId | None:
    if val is None or isinstance(val, ExecAlgorithmId):
        return val
    clean = str(val).strip()
    return ExecAlgorithmId(clean) if clean else None


def _coerce_positive_atr(val: Decimal | float | str | None) -> Decimal | None:
    if val is None or str(val).strip() == "":
        return None
    try:
        f_val = float(val)
    except (TypeError, ValueError):
        return None
    if not (math.isfinite(f_val) and f_val > 0.0):
        return None
    dec = _to_decimal(val, "0")
    return dec if dec > Decimal(0) else None


def _clean_opt_id(val: str | None) -> str | None:
    if val is None:
        return None
    clean = str(val).strip()
    return clean or None


@dataclass(frozen=True, slots=True)
class EntryPolicyConfig:
    """Immutable VO 1: instrument, timeframe, empirical window, entry side, and execution spec."""

    instrument_id: InstrumentId | str
    archetype_id: StrategyArchetypeId = StrategyArchetypeId.TREND_MOMENTUM
    bar_timeframe: str = "15m"
    lookback_window: int = 30
    fast_window: int = 5
    slow_window: int = 20
    entry_quantile_threshold: Decimal = Decimal("0.80")
    exit_quantile_threshold: Decimal = Decimal("0.35")
    trade_qty: Decimal = Decimal(100)
    plan_side: PlanSide = PlanSide.LONG
    pricing_mode: OrderPricingMode = OrderPricingMode.COLLARED_LIMIT
    execution_delay_bars: int = 0
    execution_spec: ExecutionSpec | None = None
    exec_algorithm_id: ExecAlgorithmId | None = COLLARED_TWAP_EXEC_ALGORITHM_ID

    def __post_init__(self) -> None:
        inst_str = str(self.instrument_id).strip()
        tf = str(self.bar_timeframe).strip()
        qty_dec = _to_decimal(self.trade_qty, "100")
        if not qty_dec.is_finite() or qty_dec <= Decimal(0):
            raise ValueError(f"trade_qty must be > 0, got {qty_dec}")
        arch = (
            self.archetype_id
            if isinstance(self.archetype_id, StrategyArchetypeId)
            else StrategyArchetypeId(str(self.archetype_id).strip())
        )
        eq = _to_decimal(self.entry_quantile_threshold, "0.80")
        xq = _to_decimal(self.exit_quantile_threshold, "0.35")
        ArchetypeStrategyConfig(
            archetype_id=arch, instrument_id=inst_str, bar_timeframe=tf,
            lookback_window=int(self.lookback_window), fast_window=int(self.fast_window), slow_window=int(self.slow_window),
            entry_quantile_threshold=eq, exit_quantile_threshold=xq, atr_stop_multiplier=Decimal("2.0"),
        )
        object.__setattr__(self, "instrument_id", InstrumentId.from_str(inst_str))
        object.__setattr__(self, "archetype_id", arch)
        object.__setattr__(self, "bar_timeframe", tf)
        object.__setattr__(self, "lookback_window", int(self.lookback_window))
        object.__setattr__(self, "fast_window", int(self.fast_window))
        object.__setattr__(self, "slow_window", int(self.slow_window))
        object.__setattr__(self, "entry_quantile_threshold", eq)
        object.__setattr__(self, "exit_quantile_threshold", xq)
        object.__setattr__(self, "trade_qty", qty_dec)
        object.__setattr__(self, "plan_side", _coerce_plan_side(self.plan_side))
        object.__setattr__(self, "pricing_mode", OrderPricingMode(self.pricing_mode))
        object.__setattr__(self, "execution_delay_bars", max(0, int(self.execution_delay_bars)))
        object.__setattr__(self, "execution_spec", _coerce_execution_spec(self.execution_spec, tf))
        object.__setattr__(self, "exec_algorithm_id", _coerce_exec_algo_id(self.exec_algorithm_id))

    @property
    def bar_type(self) -> BarType:
        return format_datainfra_bar_type(self.instrument_id, self.bar_timeframe)

    @property
    def execution_bar_timeframe(self) -> str:
        return "1m"

    @property
    def execution_bar_type(self) -> BarType:
        return format_datainfra_bar_type(self.instrument_id, "1m")

    @property
    def required_warmup_bars(self) -> int:
        return required_warmup_bars(self.lookback_window)

    @property
    def use_limit_orders(self) -> bool:
        return self.pricing_mode is OrderPricingMode.COLLARED_LIMIT

    @property
    def archetype_contract(self) -> ArchetypeStrategyConfig:
        return ArchetypeStrategyConfig(
            archetype_id=self.archetype_id, instrument_id=str(self.instrument_id), bar_timeframe=self.bar_timeframe,
            lookback_window=self.lookback_window, fast_window=self.fast_window, slow_window=self.slow_window,
            entry_quantile_threshold=self.entry_quantile_threshold, exit_quantile_threshold=self.exit_quantile_threshold,
            atr_stop_multiplier=Decimal("2.0"),
        )


@dataclass(frozen=True, slots=True)
class StopRatchetConfig:
    """Immutable VO 2: ATR stop multiplier, daily ATR anchor, plan envelope, stop & reentry policy."""

    atr_stop_multiplier: Decimal = Decimal("2.0")
    stop_policy: StrategyProtectiveStopPolicy = StrategyProtectiveStopPolicy.DISABLED
    reentry_policy: ReentryLifecyclePolicy = ReentryLifecyclePolicy.SINGLE_CYCLE_LOCKED
    daily_atr_14: Decimal | None = None
    plan_risk_envelope: PlanRiskEnvelope | None = None
    plan_item_id: str | None = None
    plan_id: str | None = None

    def __post_init__(self) -> None:
        mult = _to_decimal(self.atr_stop_multiplier, "2.0")
        if not mult.is_finite() or mult <= Decimal(0):
            raise ValueError(f"atr_stop_multiplier must be > 0, got {mult}")
        object.__setattr__(self, "atr_stop_multiplier", mult)
        object.__setattr__(self, "stop_policy", StrategyProtectiveStopPolicy(self.stop_policy))
        object.__setattr__(self, "reentry_policy", ReentryLifecyclePolicy(self.reentry_policy))
        object.__setattr__(self, "daily_atr_14", _coerce_positive_atr(self.daily_atr_14))
        object.__setattr__(self, "plan_item_id", _clean_opt_id(self.plan_item_id))
        object.__setattr__(self, "plan_id", _clean_opt_id(self.plan_id))

    @property
    def submit_protective_stop(self) -> bool:
        return self.stop_policy is StrategyProtectiveStopPolicy.REQUIRED

    @property
    def plan_initial_stop_price(self) -> Decimal | None:
        return self.plan_risk_envelope.initial_stop_price if self.plan_risk_envelope is not None else None

    @property
    def plan_max_risk_budget_usd(self) -> Decimal | None:
        return self.plan_risk_envelope.max_risk_budget_usd if self.plan_risk_envelope is not None else None


@dataclass(frozen=True, slots=True)
class TelemetryStrategyConfig:
    """Immutable VO 3: strategy identity, order tag, and engine logging verbosity."""

    strategy_id: StrategyId | str | None = None
    order_id_tag: str | None = None
    contingent_handling: ContingentOrderHandling = ContingentOrderHandling.DISABLED
    log_verbosity: StrategyLogVerbosity = StrategyLogVerbosity.EVENTS_AND_COMMANDS

    def __post_init__(self) -> None:
        object.__setattr__(self, "order_id_tag", _clean_opt_id(self.order_id_tag))
        object.__setattr__(self, "contingent_handling", ContingentOrderHandling(self.contingent_handling))
        object.__setattr__(self, "log_verbosity", StrategyLogVerbosity(self.log_verbosity))

    @classmethod
    def resolve_strategy_id(
        cls,
        archetype_id: StrategyArchetypeId,
        strategy_id: str | StrategyId | None,
        default_tag: str,
    ) -> StrategyId:
        if isinstance(strategy_id, StrategyId):
            return strategy_id
        raw_sid = str(strategy_id or "").strip()
        if not raw_sid:
            return StrategyId(f"{archetype_id.value}-{default_tag}")
        if "-" in raw_sid:
            return StrategyId(raw_sid)
        if "_" in raw_sid:
            head, tail = raw_sid.rsplit("_", 1)
            if head and tail:
                return StrategyId(f"{head}-{tail}")
        return StrategyId(f"{raw_sid}-{default_tag}")


@dataclass(frozen=True, slots=True)
class StrategyContractBuildOptions:
    """Contract-level build options for `from_plan_item` and `strategies/registry.py`."""

    pricing_mode: OrderPricingMode = OrderPricingMode.COLLARED_LIMIT
    stop_policy: StrategyProtectiveStopPolicy = StrategyProtectiveStopPolicy.REQUIRED
    execution_delay_bars: int = 0
    reentry_policy: ReentryLifecyclePolicy = ReentryLifecyclePolicy.SINGLE_CYCLE_LOCKED

    def __post_init__(self) -> None:
        object.__setattr__(self, "pricing_mode", OrderPricingMode(self.pricing_mode))
        object.__setattr__(self, "stop_policy", StrategyProtectiveStopPolicy(self.stop_policy))
        object.__setattr__(self, "execution_delay_bars", max(0, int(self.execution_delay_bars)))
        object.__setattr__(self, "reentry_policy", ReentryLifecyclePolicy(self.reentry_policy))


class BaseArchetypeStrategyConfig(StrategyConfig):
    """Base `StrategyConfig` for pre-audited empirical-distribution-driven strategies."""

    ARCHETYPE_ID: StrategyArchetypeId = StrategyArchetypeId.TREND_MOMENTUM

    @classmethod
    def resolve_strategy_id(cls, strategy_id: str | StrategyId | None, default_tag: str) -> StrategyId:
        """Resolve canonical Nautilus `StrategyId` for `cls.ARCHETYPE_ID`."""
        return TelemetryStrategyConfig.resolve_strategy_id(cls.ARCHETYPE_ID, strategy_id, default_tag)

    def __new__(
        cls,
        entry_policy: EntryPolicyConfig,
        stop_ratchet: StopRatchetConfig | None = None,
        telemetry: TelemetryStrategyConfig | None = None,
    ) -> BaseArchetypeStrategyConfig:
        _ = stop_ratchet
        tel = telemetry if telemetry is not None else TelemetryStrategyConfig()
        inst_str = str(entry_policy.instrument_id).strip()
        sym_clean = inst_str.split(".", 1)[0].replace("/", "")
        default_tag = str(tel.order_id_tag or sym_clean[:8] or "001")
        resolved_sid = cls.resolve_strategy_id(tel.strategy_id, default_tag)
        return super().__new__(
            cls,
            strategy_id=resolved_sid,
            order_id_tag=default_tag,
            external_order_instrument_ids=normalize_external_order_claims(inst_str),
            manage_contingent_orders=tel.contingent_handling is ContingentOrderHandling.MANAGED,
            log_events=tel.log_verbosity in (StrategyLogVerbosity.EVENTS_AND_COMMANDS, StrategyLogVerbosity.EVENTS_ONLY),
            log_commands=tel.log_verbosity in (StrategyLogVerbosity.EVENTS_AND_COMMANDS, StrategyLogVerbosity.COMMANDS_ONLY),
        )

    def __init__(
        self,
        entry_policy: EntryPolicyConfig,
        stop_ratchet: StopRatchetConfig | None = None,
        telemetry: TelemetryStrategyConfig | None = None,
    ) -> None:
        ep = replace(entry_policy, archetype_id=self.ARCHETYPE_ID) if entry_policy.archetype_id != self.ARCHETYPE_ID else entry_policy
        sr = stop_ratchet if stop_ratchet is not None else StopRatchetConfig()
        tel = telemetry if telemetry is not None else TelemetryStrategyConfig()
        self._archetype_contract = ArchetypeStrategyConfig(
            archetype_id=self.ARCHETYPE_ID, instrument_id=str(ep.instrument_id), bar_timeframe=ep.bar_timeframe,
            lookback_window=ep.lookback_window, fast_window=ep.fast_window, slow_window=ep.slow_window,
            entry_quantile_threshold=ep.entry_quantile_threshold, exit_quantile_threshold=ep.exit_quantile_threshold,
            atr_stop_multiplier=sr.atr_stop_multiplier,
        )
        self._entry_policy, self._stop_ratchet, self._telemetry = ep, sr, tel

    @property
    def entry_policy(self) -> EntryPolicyConfig:
        return self._entry_policy

    @property
    def stop_ratchet(self) -> StopRatchetConfig:
        return self._stop_ratchet

    @property
    def telemetry(self) -> TelemetryStrategyConfig:
        return self._telemetry

    @property
    def archetype_contract(self) -> ArchetypeStrategyConfig:
        return self._archetype_contract

    @property
    def instrument_id(self) -> InstrumentId:
        return self._entry_policy.instrument_id

    @property
    def bar_timeframe(self) -> str:
        return self._entry_policy.bar_timeframe

    @property
    def bar_type(self) -> BarType:
        return self._entry_policy.bar_type

    @property
    def execution_bar_timeframe(self) -> str:
        return self._entry_policy.execution_bar_timeframe

    @property
    def execution_bar_type(self) -> BarType:
        return self._entry_policy.execution_bar_type

    @property
    def lookback_window(self) -> int:
        return self._entry_policy.lookback_window

    @property
    def fast_window(self) -> int:
        return self._entry_policy.fast_window

    @property
    def slow_window(self) -> int:
        return self._entry_policy.slow_window

    @property
    def entry_quantile_threshold(self) -> Decimal:
        return self._entry_policy.entry_quantile_threshold

    @property
    def exit_quantile_threshold(self) -> Decimal:
        return self._entry_policy.exit_quantile_threshold

    @property
    def trade_qty(self) -> Decimal:
        return self._entry_policy.trade_qty

    @property
    def plan_side(self) -> PlanSide:
        return self._entry_policy.plan_side

    @property
    def use_limit_orders(self) -> bool:
        return self._entry_policy.use_limit_orders

    @property
    def execution_delay_bars(self) -> int:
        return self._entry_policy.execution_delay_bars

    @property
    def exec_algorithm_id(self) -> ExecAlgorithmId | None:
        return self._entry_policy.exec_algorithm_id

    @property
    def required_warmup_bars(self) -> int:
        return self._entry_policy.required_warmup_bars

    @property
    def atr_stop_multiplier(self) -> Decimal:
        return self._stop_ratchet.atr_stop_multiplier

    @property
    def submit_protective_stop(self) -> bool:
        return self._stop_ratchet.submit_protective_stop

    @property
    def reentry_policy(self) -> ReentryLifecyclePolicy:
        return self._stop_ratchet.reentry_policy

    @classmethod
    def from_plan_item(
        cls,
        plan_item: PlanItemContract,
        options: StrategyContractBuildOptions | None = None,
    ) -> BaseArchetypeStrategyConfig:
        opts = options if options is not None else StrategyContractBuildOptions()
        cfg = plan_item.strategy_config
        exec_spec = (
            plan_item.execution_spec
            or plan_item.risk_envelope.execution_spec
            or ExecutionSpec(bar_timeframe=cfg.bar_timeframe)
        )
        exec_algo_id: ExecAlgorithmId | None = (
            COLLARED_TWAP_EXEC_ALGORITHM_ID if exec_spec.exec_algorithm == ExecAlgorithm.COLLARED_TWAP else None
        )
        daily_atr = plan_item.daily_atr_14 or plan_item.risk_envelope.daily_atr_14
        ep = EntryPolicyConfig(
            instrument_id=cfg.instrument_id, archetype_id=cls.ARCHETYPE_ID, bar_timeframe=cfg.bar_timeframe,
            lookback_window=cfg.lookback_window, fast_window=cfg.fast_window, slow_window=cfg.slow_window,
            entry_quantile_threshold=cfg.entry_quantile_threshold, exit_quantile_threshold=cfg.exit_quantile_threshold,
            trade_qty=plan_item.risk_envelope.target_qty, plan_side=plan_item.risk_envelope.side,
            pricing_mode=opts.pricing_mode, execution_delay_bars=opts.execution_delay_bars,
            execution_spec=exec_spec, exec_algorithm_id=exec_algo_id,
        )
        sr = StopRatchetConfig(
            atr_stop_multiplier=cfg.atr_stop_multiplier, stop_policy=opts.stop_policy,
            reentry_policy=opts.reentry_policy, daily_atr_14=daily_atr,
            plan_risk_envelope=plan_item.risk_envelope, plan_item_id=str(plan_item.item_id), plan_id=str(plan_item.plan_id),
        )
        tel = TelemetryStrategyConfig(
            strategy_id=plan_item.strategy_id if getattr(plan_item, "strategy_id", None) else None,
            order_id_tag=plan_item.symbol[:8],
        )
        return cls(entry_policy=ep, stop_ratchet=sr, telemetry=tel)


def clear_crossed_take_profit(
    side: PlanSide,
    stop_price: Decimal,
    take_profit_price: Decimal | None,
) -> Decimal | None:
    """Return None when a tightened stop crosses `take_profit_price`, else keep `take_profit_price`."""
    if take_profit_price is None or stop_price <= Decimal(0):
        return take_profit_price
    if (side == PlanSide.LONG and stop_price >= take_profit_price) or (
        side == PlanSide.SHORT and stop_price <= take_profit_price
    ):
        return None
    return take_profit_price


def validate_renewed_plan_item_shape(
    cfg: BaseArchetypeStrategyConfig,
    new_item: PlanItemContract,
    has_open_exposure: bool,
) -> None:
    """Validate immutable timeframe and open-position side compatibility for `apply_renewed_plan_item`."""
    new_cfg, new_env = new_item.strategy_config, new_item.risk_envelope
    if str(cfg.bar_timeframe) != str(new_cfg.bar_timeframe):
        raise ValueError(
            f"Cannot apply renewed plan item with changed bar_timeframe ({cfg.bar_timeframe} -> {new_cfg.bar_timeframe}); instantiate fresh strategy"
        )
    if has_open_exposure and cfg.plan_side != new_env.side:
        raise ValueError(
            f"Cannot flip plan_side ({cfg.plan_side.value} -> {new_env.side.value}) on {cfg.instrument_id} while holding open exposure"
        )


def resolve_renewed_monotonic_stop_value(
    current_stop: Decimal | None,
    proposed_stop: Decimal,
    side: PlanSide,
) -> Decimal:
    """Return monotonically tightened stop price against `current_stop` when present."""
    if current_stop is None or current_stop <= Decimal(0):
        return proposed_stop
    return max(current_stop, proposed_stop) if side == PlanSide.LONG else min(current_stop, proposed_stop)


def build_renewed_strategy_config(
    cfg: BaseArchetypeStrategyConfig,
    new_item: PlanItemContract,
    renewed_env: PlanRiskEnvelope,
) -> BaseArchetypeStrategyConfig:
    """Construct a fresh immutable `BaseArchetypeStrategyConfig` from a renewed `PlanItemContract`."""
    new_cfg = new_item.strategy_config
    renewed_exec_spec = new_item.execution_spec or renewed_env.execution_spec
    eff_exec_algo_id = (
        COLLARED_TWAP_EXEC_ALGORITHM_ID if renewed_exec_spec.exec_algorithm == ExecAlgorithm.COLLARED_TWAP else None
    )
    new_ep = replace(
        cfg.entry_policy,
        bar_timeframe=new_cfg.bar_timeframe, lookback_window=new_cfg.lookback_window,
        fast_window=new_cfg.fast_window, slow_window=new_cfg.slow_window,
        entry_quantile_threshold=new_cfg.entry_quantile_threshold, exit_quantile_threshold=new_cfg.exit_quantile_threshold,
        trade_qty=renewed_env.target_qty, plan_side=renewed_env.side,
        execution_spec=renewed_exec_spec, exec_algorithm_id=eff_exec_algo_id,
    )
    new_sr = replace(
        cfg.stop_ratchet,
        atr_stop_multiplier=new_cfg.atr_stop_multiplier,
        daily_atr_14=new_item.daily_atr_14 or renewed_env.daily_atr_14,
        plan_risk_envelope=renewed_env, plan_item_id=str(new_item.item_id), plan_id=str(new_item.plan_id),
    )
    return type(cfg)(entry_policy=new_ep, stop_ratchet=new_sr, telemetry=cfg.telemetry)


def compute_plan_stop_bounds(env: PlanRiskEnvelope | None, fallback_init_stop: Decimal | None) -> tuple[float, float]:
    """Return `(plan_initial_stop, plan_reference_price)` derived from active risk envelope."""
    if env is not None and env.initial_stop_price > Decimal(0):
        plan_ref = (
            float(env.target_notional_usd / env.target_qty)
            if env.target_qty > Decimal(0) and env.target_notional_usd > Decimal(0)
            else 0.0
        )
        return float(env.initial_stop_price), plan_ref
    return (float(fallback_init_stop), 0.0) if (fallback_init_stop is not None and fallback_init_stop > Decimal(0)) else (0.0, 0.0)


def _bound_long_plan_stop(eff_ref: float, eff_raw: float, plan_stop: float, plan_ref: float) -> float:
    if eff_ref <= 0.0 or eff_ref > plan_stop:
        return max(eff_raw, plan_stop)
    if plan_ref > plan_stop:
        eff_floor = max(0.01, eff_ref - (plan_ref - plan_stop))
        if eff_floor < eff_ref:
            return max(eff_raw, eff_floor)
    return eff_raw


def _bound_short_plan_stop(eff_ref: float, eff_raw: float, plan_stop: float, plan_ref: float) -> float:
    if eff_ref <= 0.0 or eff_ref < plan_stop:
        return min(eff_raw, plan_stop)
    if 0.0 < plan_ref < plan_stop:
        eff_ceil = eff_ref + (plan_stop - plan_ref)
        if eff_ceil > eff_ref:
            return min(eff_raw, eff_ceil)
    return eff_raw


def compute_fallback_stop_distance(
    raw_stop_distance: float | None,
    plan_stop: float,
    plan_ref: float,
    atr_distance: float = 0.0,
) -> float:
    """Resolve fallback stop distance from explicit distance, plan envelope spread, or ATR distance."""
    dist = max(0.0, float(raw_stop_distance or 0.0))
    if dist <= 0.0 and plan_ref > 0.0 and plan_stop > 0.0:
        dist = abs(plan_ref - plan_stop)
    return dist if dist > 0.0 else max(0.0, float(atr_distance))


def compute_bounded_entry_stop_price(
    eff_ref: float,
    dist: float,
    side: OrderSide,
    plan_bounds: tuple[float, float],
) -> float:
    """Apply plan initial-stop bounds around `eff_ref` and format via Rule-612 stop rounding."""
    is_buy = side == OrderSide.BUY
    plan_stop, plan_ref = plan_bounds
    eff_raw = (max(0.01, eff_ref - dist) if is_buy else eff_ref + dist) if eff_ref > 0.0 else (0.0 - dist if is_buy else dist)
    if plan_stop > 0.0:
        eff_raw = _bound_long_plan_stop(eff_ref, eff_raw, plan_stop, plan_ref) if is_buy else _bound_short_plan_stop(eff_ref, eff_raw, plan_stop, plan_ref)
    return format_entry_stop_price(eff_raw)
