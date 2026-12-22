"""Strongly typed immutable domain models and protocol boundary codecs for `nautilus_trader.quant.mcp`."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import asdict
from dataclasses import dataclass
from dataclasses import field
from datetime import date
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING
from uuid import UUID

from quant_kernel.contracts import ConfigCenterPort
from quant_kernel.contracts import ExitAndStopKind
from quant_kernel.contracts import PaidExperimentBudget
from quant_kernel.contracts import PortfolioConstructRequest
from quant_kernel.contracts import PortfolioState
from quant_kernel.contracts import RampTier
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import TargetPortfolioPlan

from nautilus_trader.adapters.datainfra import DataInfraConfig
from nautilus_trader.model import Bar
from nautilus_trader.model import Equity
from nautilus_trader.quant.contracts.execution_seams import CapitalSnapshotQuery
from nautilus_trader.quant.contracts.models import ArchetypeStrategyConfig
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import MarketableLimitCollar
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.ports import FactorLinkageShare
from nautilus_trader.quant.mcp._target_book_codec import CandidateRiskBudgetInputs
from nautilus_trader.quant.mcp._target_book_codec import parse_candidate_risk_inputs
from nautilus_trader.quant.mcp._target_book_codec import parse_paid_experiment_budget
from nautilus_trader.quant.mcp._target_book_codec import parse_portfolio_construct_request
from nautilus_trader.quant.mcp._target_book_codec import parse_ramp_tier
from nautilus_trader.quant.mcp._target_book_codec import parse_strict_bool
from nautilus_trader.quant.mcp._target_book_codec import parse_target_portfolio_plan
from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError
from nautilus_trader.quant.nodes.backtest_runner import IsomorphicBacktestMetrics
from nautilus_trader.quant.nodes.backtest_runner import IsomorphicBacktestRunner
from nautilus_trader.quant.nodes.backtest_runner import StressFalsificationReport
from nautilus_trader.quant.nodes.backtest_runner import StressFalsifier
from nautilus_trader.quant.nodes.live_node import SipFeederSubscriptionClient


if TYPE_CHECKING:
    from nautilus_trader.quant.mcp.portfolio_loader import HttpControlPlaneCapitalProvider

REQUIRED_ATTESTATION_KEYS: tuple[str, ...] = (
    "macro_catalyst_summary",
    "quant_research_summary",
    "adversarial_risk_summary",
    "portfolio_chair_decision",
)


class BacktestExecutionMode(StrEnum):
    """Execution mode replacing `walk_forward: bool` on backtest tools."""

    SINGLE_PASS = "SINGLE_PASS"
    WALK_FORWARD = "WALK_FORWARD"


def _opt_str(raw: Mapping[str, object], key: str) -> str | None:
    val = raw.get(key)
    return str(val) if val is not None else None


def _opt_int(raw: Mapping[str, object], key: str) -> int | None:
    val = raw.get(key)
    if val is None:
        return None
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    if isinstance(val, (float, str)):
        return int(val)
    raise ValueError(f"Expected int for {key}, got {type(val).__name__}")


def _opt_float(raw: Mapping[str, object], key: str) -> float | None:
    val = raw.get(key)
    if val is None:
        return None
    if isinstance(val, bool):
        raise ValueError(f"Expected float for {key}, got bool")
    if isinstance(val, (int, float, str)):
        return float(val)
    raise ValueError(f"Expected float for {key}, got {type(val).__name__}")


def _require_mapping(val: object, field_name: str) -> Mapping[str, object]:
    if not isinstance(val, Mapping):
        raise McpPlanLockRejectedError(f"{field_name} must be a dictionary")
    return val


def _opt_dict(raw: Mapping[str, object], key: str) -> dict[str, object] | None:
    val = raw.get(key)
    return dict(val) if isinstance(val, Mapping) else None


def _opt_dec(raw: Mapping[str, object], key: str) -> Decimal | None:
    val = raw.get(key)
    return Decimal(str(val)) if val is not None and str(val).strip() else None


def _opt_pos_dec(raw: Mapping[str, object], key: str) -> Decimal | None:
    val = raw.get(key)
    if val is None or (isinstance(val, str) and not val.strip()):
        return None
    if isinstance(val, bool) or not (dec := Decimal(str(val))).is_finite() or dec <= Decimal(0):
        raise ValueError(f"{key} must be a finite positive decimal, got {val!r}")
    return dec


def _opt_pos_int(raw: Mapping[str, object], key: str) -> int | None:
    parsed = _opt_int(raw, key)
    if parsed is not None and parsed < 1:
        raise ValueError(f"{key} must be >= 1, got {parsed}")
    return parsed


def _parse_one_factor_linkage(elem: object) -> FactorLinkageShare:
    if isinstance(elem, FactorLinkageShare):
        if not elem.factor_id.strip() or not (0.0 < float(elem.share) <= 1.0):
            raise ValueError(f"Invalid FactorLinkageShare: {elem!r}")
        return elem
    if not isinstance(elem, Mapping):
        raise ValueError(f"factor_linkage element must be a mapping, got {type(elem).__name__}")
    fid, raw_share = str(elem.get("factor_id") or "").strip(), elem.get("share")
    if not fid or isinstance(raw_share, bool) or raw_share is None:
        raise ValueError(f"Invalid factor_linkage entry: {elem!r}")
    share_f = float(str(raw_share))
    if not (0.0 < share_f <= 1.0):
        raise ValueError(f"factor_linkage share must be in (0, 1], got {share_f}")
    return FactorLinkageShare(factor_id=fid, share=share_f)


def _parse_factor_linkage_input(raw: object) -> tuple[FactorLinkageShare, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        raise ValueError(f"factor_linkage must be a sequence, got {type(raw).__name__}")
    return tuple(_parse_one_factor_linkage(elem) for elem in raw)


def _opt_enum(raw: Mapping[str, object], key: str, enum_cls: type[StrategySleeveId | ExitAndStopKind]) -> object | None:
    val = raw.get(key)
    if val is None or (isinstance(val, str) and not val.strip()):
        return None
    return val if isinstance(val, enum_cls) else enum_cls(str(val).strip().upper())


def _clean_str(raw: Mapping[str, object], key: str) -> str:
    return str(raw.get(key, "") or "").strip()


def _extract_raw_envelope_mapping(risk_envelope: PlanRiskEnvelope | Mapping[str, object]) -> dict[str, object]:
    if isinstance(risk_envelope, PlanRiskEnvelope):
        raw: dict[str, object] = dict(risk_envelope.to_dict())
        for attr in ("limit_collar_pct", "limit_collar_atr"):
            if (val := getattr(risk_envelope, attr, None)) is not None:
                raw[attr] = val
        return raw
    if isinstance(risk_envelope, Mapping):
        return dict(risk_envelope)
    to_dict = getattr(risk_envelope, "to_dict", None)
    return dict(to_dict()) if callable(to_dict) else dict(risk_envelope)


def _canonicalize_collar(raw: Mapping[str, object]) -> dict[str, str] | None:
    collar = raw.get("collar")
    cmap: Mapping[str, object] = collar.to_dict() if isinstance(collar, MarketableLimitCollar) else (collar if isinstance(collar, Mapping) else {})
    pct_val = raw.get("limit_collar_pct", cmap.get("limit_collar_pct", raw.get("max_slippage_bps", cmap.get("max_slippage_bps"))))
    atr_val = raw.get("limit_collar_atr", cmap.get("limit_collar_atr", raw.get("max_atr_fraction", cmap.get("max_atr_fraction"))))
    if pct_val is None and atr_val is None and collar is None:
        return None
    return {"limit_collar_pct": str(Decimal(str(pct_val if pct_val is not None else "0"))), "limit_collar_atr": str(Decimal(str(atr_val if atr_val is not None else "0")))}


def _canonicalize_exec_spec(raw_exec_spec: object) -> dict[str, object] | None:
    if isinstance(raw_exec_spec, ExecutionSpec):
        return dict(raw_exec_spec.to_dict())
    if isinstance(raw_exec_spec, Mapping) and raw_exec_spec:
        return dict(ExecutionSpec.from_dict(raw_exec_spec).to_dict())
    return None


def canonicalize_risk_envelope(risk_envelope: PlanRiskEnvelope | Mapping[str, object]) -> dict[str, object]:
    """Canonicalize a `PlanRiskEnvelope` or mapping for stable SHA-256 fingerprinting."""
    raw = _extract_raw_envelope_mapping(risk_envelope)
    side_val = raw.get("side", "LONG")
    side_str = side_val.value if isinstance(side_val, PlanSide) else str(side_val).strip().upper()
    daily_atr, tp_val = _opt_dec(raw, "daily_atr_14"), raw.get("take_profit_price")
    return {
        "side": side_str, "target_qty": str(Decimal(str(raw.get("target_qty", "0")))), "approved_qty_cap": str(Decimal(str(raw.get("approved_qty_cap", "0")))),
        "target_notional_usd": str(Decimal(str(raw.get("target_notional_usd", "0")))), "max_risk_budget_usd": str(Decimal(str(raw.get("max_risk_budget_usd", "0")))),
        "initial_stop_price": str(Decimal(str(raw.get("initial_stop_price", "0")))), "take_profit_price": str(Decimal(str(tp_val))) if tp_val is not None else None,
        "collar": _canonicalize_collar(raw), "daily_atr_14": str(daily_atr) if daily_atr is not None else None, "execution_spec": _canonicalize_exec_spec(raw.get("execution_spec")),
    }


def compute_strategy_fingerprint(symbol: str, strategy_config: ArchetypeStrategyConfig, risk_envelope: PlanRiskEnvelope | Mapping[str, object] | None = None) -> str:
    """Compute a canonical SHA-256 fingerprint for `(symbol, strategy_config[, risk_envelope])`."""
    canonical: dict[str, object] = {"symbol": symbol.strip().upper(), "strategy_config": strategy_config.to_dict()}
    if risk_envelope is not None:
        canonical["risk_envelope"] = canonicalize_risk_envelope(risk_envelope)
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class McpServerConfig:
    """Immutable infrastructure configuration converging the 17-param `NautilusMcpServer.__init__`."""

    dsn: str | None = None
    datainfra_config: DataInfraConfig | None = None
    capital_basis_usd: Decimal | None = None
    venue_name: str = "ALPACA"
    environment: str | None = None
    auth_token: str | None = None
    sip_feeder_url: str | None = None
    live_healthz_url: str | None = None
    live_healthz_timeout_secs: float = 1.5
    max_verified_cache_entries: int = 1024


@dataclass(frozen=True, slots=True)
class McpServerDeps:
    """Optional runtime/test collaborator dependencies for `NautilusMcpServer`."""

    backtest_runner: IsomorphicBacktestRunner | None = None
    stress_falsifier: StressFalsifier | None = None
    system_config: SystemConfig | None = None
    bar_provider: Callable[[str, str, int], Sequence[Bar]] | None = None
    equity_provider: Callable[[str], Equity] | None = None
    portfolio_state_provider: HttpControlPlaneCapitalProvider | Callable[[CapitalSnapshotQuery], PortfolioState] | None = None
    sip_feeder_client: SipFeederSubscriptionClient | None = None
    intraday_defense_status_provider: Callable[[], Mapping[str, object]] | None = None
    config_port: ConfigCenterPort | None = None


@dataclass(frozen=True, slots=True)
class ControlPlaneSnapshotRequest:
    """Strongly typed `:8090/api/v1/capital/snapshot` request replacing `dsn_and_timeout` tuple."""

    base_url: str
    api_token: str
    trading_date_iso: str
    market: str = "US_EQUITY"
    dsn: str | None = None
    timeout_secs: float = 5.0


@dataclass(frozen=True, slots=True)
class PortfolioExposureQuery:
    trading_date: date | None = None
    market: str = "US_EQUITY"

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> PortfolioExposureQuery:
        raw_date = raw.get("plan_date") if raw.get("plan_date") is not None else raw.get("trading_date")
        if isinstance(raw_date, datetime):
            resolved_date: date | None = raw_date.date()
        elif isinstance(raw_date, date):
            resolved_date = raw_date
        elif raw_date is not None and str(raw_date).strip():
            resolved_date = date.fromisoformat(str(raw_date).strip()[:10])
        else:
            resolved_date = None
        resolved_market = str(raw.get("market") or "US_EQUITY").strip().upper() or "US_EQUITY"
        return cls(trading_date=resolved_date, market=resolved_market)


@dataclass(frozen=True, slots=True)
class PortfolioExposureSnapshot:
    complete: bool
    equity_usd: float
    cash_usd: float
    open_buy_usd: float
    gross_exposure_usd: float
    symbol_exposure_usd: Mapping[str, float]
    sector_exposure_usd: Mapping[str, float]
    venue_equity_usd: Mapping[str, float] = field(default_factory=dict)
    venue_cash_usd: Mapping[str, float] = field(default_factory=dict)
    venue_open_buy_usd: Mapping[str, float] = field(default_factory=dict)

    def to_portfolio_state(self, *, committed_by_symbol: Mapping[str, float] | None = None, committed_by_sector: Mapping[str, float] | None = None, committed_by_venue: Mapping[str, float] | None = None, new_risk_used_today_usd: float = 0.0) -> PortfolioState:
        return PortfolioState(
            complete=self.complete, equity_usd=self.equity_usd, gross_exposure_usd=self.gross_exposure_usd,
            venue_equity_usd=dict(self.venue_equity_usd) if self.venue_equity_usd else {"alpaca": self.equity_usd},
            venue_cash_usd=dict(self.venue_cash_usd) if self.venue_cash_usd else {"alpaca": self.cash_usd},
            venue_open_buy_usd=dict(self.venue_open_buy_usd) if self.venue_open_buy_usd else {"alpaca": self.open_buy_usd},
            symbol_exposure_usd=dict(self.symbol_exposure_usd), sector_exposure_usd=dict(self.sector_exposure_usd),
            committed_usd_by_symbol=dict(committed_by_symbol or {}), committed_usd_by_sector=dict(committed_by_sector or {}),
            committed_usd_by_venue=dict(committed_by_venue or {}), new_risk_used_today_usd=float(new_risk_used_today_usd),
        )

    def to_dict(self) -> dict[str, object]:
        d = asdict(self)
        for k in ("venue_equity_usd", "venue_cash_usd", "venue_open_buy_usd"):
            d.pop(k, None)
        return d


@dataclass(frozen=True, slots=True)
class BarsSummaryRequest:
    symbols: tuple[str, ...]
    lookback_days: int = 60
    bar_timeframe: str = "15m"

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> BarsSummaryRequest:
        raw_syms = raw.get("symbols")
        syms = tuple(str(s) for s in raw_syms) if isinstance(raw_syms, Sequence) and not isinstance(raw_syms, (str, bytes)) else ()
        return cls(symbols=syms, lookback_days=int(raw.get("lookback_days", 60)), bar_timeframe=str(raw.get("bar_timeframe", "15m")))


@dataclass(frozen=True, slots=True)
class SymbolBarsQuery:
    symbol: str
    bar_timeframe: str
    lookback_days: int = 60
    start_ns: int | None = None
    end_ns: int | None = None


@dataclass(frozen=True, slots=True)
class BacktestBarsRequest:
    strategy_config: ArchetypeStrategyConfig
    start_date: str | None = None
    end_date: str | None = None
    lookback_days: int = 60
    execution_spec: ExecutionSpec | None = None


@dataclass(frozen=True, slots=True)
class DailyAtrRequest:
    symbol: str
    raw_envelope: Mapping[str, object] | None = None
    raw_item: Mapping[str, object] | None = None
    lookback_days: int = 60
    end_ns: int | None = None


@dataclass(frozen=True, slots=True)
class SymbolBarsSummary:
    symbol: str
    status: str
    bar_count: int
    bar_timeframe: str = ""
    last_close: float = 0.0
    window_min_low: float = 0.0
    window_max_high: float = 0.0
    return_volatility: float = 0.0
    current_atr: float = 0.0
    daily_atr_14: float | None = None
    daily_atr_quantiles: Mapping[str, float] | None = None
    atr_quantiles: Mapping[str, float] = field(default_factory=dict)
    return_quantiles: Mapping[str, float] = field(default_factory=dict)
    abs_return_quantiles: Mapping[str, float] = field(default_factory=dict)
    return_autocorr_lag1: float = 0.0
    ou_half_life_days: float = 0.0
    variance_ratio_5d: float = 1.0
    empirical_half_life_bars: int = 5
    swing_mfe_atr_quantiles: Mapping[str, float] = field(default_factory=dict)
    swing_mae_atr_quantiles: Mapping[str, float] = field(default_factory=dict)
    estimated_spread_bps: float = 0.0
    median_bar_volume: float = 0.0
    median_dollar_volume_usd: float = 0.0
    first_ts_init_ns: int = 0
    last_ts_init_ns: int = 0

    def to_dict(self) -> dict[str, object]:
        if self.status != "OK":
            return {"symbol": self.symbol, "bar_count": self.bar_count, "status": self.status}
        d = asdict(self)
        d.update({"atr_timeframe": self.bar_timeframe, "empirical_autocorr_lag1": self.return_autocorr_lag1})
        for k, src, q in (("empirical_mae_q75_atr_mult", self.swing_mae_atr_quantiles, "p75"), ("empirical_mae_q90_atr_mult", self.swing_mae_atr_quantiles, "p90"), ("empirical_mfe_q75_atr_mult", self.swing_mfe_atr_quantiles, "p75"), ("empirical_mfe_q90_atr_mult", self.swing_mfe_atr_quantiles, "p90")):
            d[k] = float(src.get(q, 0.0))
        return d


@dataclass(frozen=True, slots=True)
class BarsSummaryResponse:
    lookback_days: int
    bar_timeframe: str
    summaries: Mapping[str, SymbolBarsSummary]

    def to_dict(self) -> dict[str, object]:
        return {"lookback_days": int(self.lookback_days), "bar_timeframe": self.bar_timeframe, "summaries": {s: i.to_dict() for s, i in self.summaries.items()}}


@dataclass(frozen=True, slots=True)
class BacktestToolRequest:
    symbol: str
    archetype_id: str
    params: Mapping[str, object]
    start_date: str | None = None
    end_date: str | None = None
    risk_envelope: Mapping[str, object] | None = None
    execution_spec: Mapping[str, object] | None = None
    execution_mode: BacktestExecutionMode = BacktestExecutionMode.SINGLE_PASS
    lookback_days: int = 60
    effective_trials: int | None = None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> BacktestToolRequest:
        wf = parse_strict_bool(raw.get("walk_forward"), field_name="walk_forward", default=False)
        mode = BacktestExecutionMode.WALK_FORWARD if wf else BacktestExecutionMode.SINGLE_PASS
        return cls(
            symbol=str(raw["symbol"]), archetype_id=str(raw["archetype_id"]), params=_opt_dict(raw, "params") or {},
            start_date=_opt_str(raw, "start_date"), end_date=_opt_str(raw, "end_date"),
            risk_envelope=_opt_dict(raw, "risk_envelope"), execution_spec=_opt_dict(raw, "execution_spec"),
            execution_mode=mode, lookback_days=_opt_int(raw, "lookback_days") or 60, effective_trials=_opt_int(raw, "effective_trials"),
        )


@dataclass(frozen=True, slots=True)
class BacktestToolResult:
    backtest_attestation_id: str
    strategy_fingerprint: str
    effective_trials: int
    metrics: IsomorphicBacktestMetrics

    def to_dict(self) -> dict[str, object]:
        return {"backtest_attestation_id": self.backtest_attestation_id, "strategy_fingerprint": self.strategy_fingerprint, "effective_trials": int(self.effective_trials), "metrics": self.metrics.to_dict()}


@dataclass(frozen=True, slots=True)
class StressFalsificationToolRequest:
    symbol: str
    archetype_id: str
    params: Mapping[str, object]
    risk_envelope: Mapping[str, object]
    execution_spec: Mapping[str, object] | None = None
    conditional_event_windows: Sequence[object] | None = None
    lookback_days: int = 60
    effective_trials: int | None = None
    calibrated_friction: Mapping[str, object] | None = None
    verified_alpha_expectancy_pct: float | str | None = None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> StressFalsificationToolRequest:
        cond = raw.get("conditional_event_windows")
        wins = list(cond) if isinstance(cond, Sequence) and not isinstance(cond, (str, bytes)) else None
        return cls(
            symbol=str(raw["symbol"]), archetype_id=str(raw["archetype_id"]),
            params=_opt_dict(raw, "params") or {}, risk_envelope=_opt_dict(raw, "risk_envelope") or {},
            execution_spec=_opt_dict(raw, "execution_spec"), conditional_event_windows=wins,
            lookback_days=_opt_int(raw, "lookback_days") or 60, effective_trials=_opt_int(raw, "effective_trials"),
            calibrated_friction=_opt_dict(raw, "calibrated_friction"), verified_alpha_expectancy_pct=_opt_float(raw, "verified_alpha_expectancy_pct"),
        )


@dataclass(frozen=True, slots=True)
class StressFalsificationToolResult:
    symbol: str
    archetype_id: str
    strategy_fingerprint: str
    backtest_attestation_id: str
    passed: bool
    falsification_token: str
    daily_atr_14: Decimal | None
    execution_spec: ExecutionSpec
    report: StressFalsificationReport

    def to_dict(self) -> dict[str, object]:
        return {"symbol": self.symbol, "archetype_id": self.archetype_id, "strategy_fingerprint": self.strategy_fingerprint, "backtest_attestation_id": self.backtest_attestation_id, "passed": self.passed, "falsification_token": self.falsification_token, "daily_atr_14": str(self.daily_atr_14) if self.daily_atr_14 is not None else None, "execution_spec": self.execution_spec.to_dict(), "report": self.report.to_dict()}


@dataclass(frozen=True, slots=True)
class ValidatedCandidateInput:
    symbol: str
    archetype_id: str
    params: Mapping[str, object]
    risk_envelope: Mapping[str, object]
    execution_spec: Mapping[str, object] | None = None
    daily_atr_14: Decimal | None = None
    conviction: float | None = None
    sector: str = ""
    falsification_token: str = ""
    backtest_metrics: Mapping[str, object] | None = None
    synthesis_rationale: str = ""
    calibration_rationale: str = ""
    red_team_rationale: str = ""
    macro_regime: str = ""
    m_regime: float | None = None
    circuit_multiplier: float | None = None
    alpha_diversification_scale: float | None = None
    scaled_by_m_regime: bool = False
    risk_inputs: CandidateRiskBudgetInputs | None = None
    sleeve_id: StrategySleeveId | None = None
    exit_kind: ExitAndStopKind | None = None
    holding_horizon_sessions: int | None = None
    adverse_drop_floor_price: Decimal | None = None
    phase_b_release_rank: int | None = None
    worst_limit_price: Decimal | None = None
    factor_linkage: tuple[FactorLinkageShare, ...] = ()

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> ValidatedCandidateInput:
        risk_env = _opt_dict(raw, "risk_envelope") or {}
        return cls(
            symbol=_clean_str(raw, "symbol").upper(), archetype_id=_clean_str(raw, "archetype_id"),
            params=_opt_dict(raw, "params") or {}, risk_envelope=risk_env,
            execution_spec=_opt_dict(raw, "execution_spec"), daily_atr_14=_opt_dec(raw, "daily_atr_14"),
            conviction=_opt_float(raw, "conviction"), sector=_clean_str(raw, "sector").upper(),
            falsification_token=_clean_str(raw, "falsification_token"), backtest_metrics=_opt_dict(raw, "backtest_metrics"),
            synthesis_rationale=_clean_str(raw, "synthesis_rationale"), calibration_rationale=_clean_str(raw, "calibration_rationale"),
            red_team_rationale=_clean_str(raw, "red_team_rationale"), macro_regime=_clean_str(raw, "macro_regime"),
            m_regime=_opt_float(raw, "m_regime"), circuit_multiplier=_opt_float(raw, "circuit_multiplier"),
            alpha_diversification_scale=_opt_float(raw, "alpha_diversification_scale"),
            scaled_by_m_regime=parse_strict_bool(raw.get("_env_already_scaled_by_m_regime", raw.get("scaled_by_m_regime")), field_name="scaled_by_m_regime", default=False),
            risk_inputs=parse_candidate_risk_inputs(raw, risk_env),
            sleeve_id=_opt_enum(raw, "sleeve_id", StrategySleeveId),  # type: ignore[arg-type]
            exit_kind=_opt_enum(raw, "exit_kind", ExitAndStopKind),  # type: ignore[arg-type]
            holding_horizon_sessions=_opt_pos_int(raw, "holding_horizon_sessions"),
            adverse_drop_floor_price=_opt_pos_dec(raw, "adverse_drop_floor_price"),
            phase_b_release_rank=_opt_pos_int(raw, "phase_b_release_rank"),
            worst_limit_price=_opt_pos_dec(raw, "worst_limit_price"),
            factor_linkage=_parse_factor_linkage_input(raw.get("factor_linkage")),
        )


@dataclass(frozen=True, slots=True)
class CommitteeAttestationInput:
    macro_catalyst_summary: str
    quant_research_summary: str
    adversarial_risk_summary: str
    portfolio_chair_decision: str
    all_candidates_vetoed: bool = False
    k_max: int | None = None
    m_regime: float | None = None
    macro_regime: str = ""
    zero_item_reason_code: str | None = None
    carry_over_decisions: tuple[Mapping[str, object], ...] = ()
    raw_payload: Mapping[str, object] = field(default_factory=dict)
    ramp_tier: RampTier | None = None
    paid_experiment_budget: PaidExperimentBudget | None = None

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> CommitteeAttestationInput:
        if not isinstance(raw, Mapping):
            raise McpPlanLockRejectedError("committee_attestation must be a dictionary")
        raw_co_in = raw.get("carry_over_decisions")
        if raw_co_in is not None and (isinstance(raw_co_in, (str, bytes)) or not isinstance(raw_co_in, Sequence) or not all(isinstance(d, Mapping) for d in raw_co_in)):
            raise McpPlanLockRejectedError("carry_over_decisions must be a sequence of dictionaries")
        raw_co = tuple(dict(d) for d in (raw_co_in or ()))
        raw_reason = _opt_str(raw, "zero_item_reason_code")
        return cls(
            macro_catalyst_summary=_clean_str(raw, "macro_catalyst_summary"), quant_research_summary=_clean_str(raw, "quant_research_summary"),
            adversarial_risk_summary=_clean_str(raw, "adversarial_risk_summary"), portfolio_chair_decision=_clean_str(raw, "portfolio_chair_decision"),
            all_candidates_vetoed=parse_strict_bool(raw.get("all_candidates_vetoed"), field_name="all_candidates_vetoed", default=False), k_max=_opt_int(raw, "k_max"), m_regime=_opt_float(raw, "m_regime"),
            macro_regime=_clean_str(raw, "macro_regime").upper(), zero_item_reason_code=str(raw_reason).strip() if raw_reason is not None else None,
            carry_over_decisions=raw_co, raw_payload=dict(raw),
            ramp_tier=parse_ramp_tier(raw.get("ramp_tier")),
            paid_experiment_budget=parse_paid_experiment_budget(raw.get("paid_experiment_budget")),
        )


@dataclass(frozen=True, slots=True)
class CompileAndLockPlanRequest:
    plan_date: date
    validated_items: tuple[ValidatedCandidateInput, ...]
    committee_attestation: CommitteeAttestationInput
    market: str = "US_EQUITY"
    plan_id: UUID | None = None
    target_book_plan: TargetPortfolioPlan | None = None
    portfolio_construct_request: PortfolioConstructRequest | None = None

    def __post_init__(self) -> None:
        if (self.target_book_plan is None) != (self.portfolio_construct_request is None):
            raise McpPlanLockRejectedError(
                "target_book_plan and portfolio_construct_request must either both be provided or both be None"
            )

    @classmethod
    def _parse_validated_items(cls, raw_items: object) -> tuple[ValidatedCandidateInput, ...]:
        items_src = raw_items or ()
        if not isinstance(items_src, Sequence) or isinstance(items_src, (str, bytes)):
            raise McpPlanLockRejectedError("validated_items must be a sequence")
        return tuple(
            item
            if isinstance(item, ValidatedCandidateInput)
            else ValidatedCandidateInput.from_mapping(_require_mapping(item, "validated_item"))
            for item in items_src
        )

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> CompileAndLockPlanRequest:
        raw_date, raw_pid, raw_att = raw["plan_date"], raw.get("plan_id"), raw["committee_attestation"]
        resolved_date = raw_date if isinstance(raw_date, date) else date.fromisoformat(str(raw_date).strip()[:10])
        resolved_pid = raw_pid if isinstance(raw_pid, UUID) else (UUID(str(raw_pid)) if raw_pid is not None else None)
        att = (
            raw_att
            if isinstance(raw_att, CommitteeAttestationInput)
            else CommitteeAttestationInput.from_mapping(_require_mapping(raw_att, "committee_attestation"))
        )
        return cls(
            plan_date=resolved_date,
            validated_items=cls._parse_validated_items(raw.get("validated_items")),
            committee_attestation=att,
            market=str(raw.get("market") or "US_EQUITY").strip().upper(),
            plan_id=resolved_pid,
            target_book_plan=parse_target_portfolio_plan(raw.get("target_book_plan")),
            portfolio_construct_request=parse_portfolio_construct_request(raw.get("portfolio_construct_request")),
        )


@dataclass(frozen=True, slots=True)
class SizingDecisionRecord:
    target_qty: Decimal
    approved_qty_cap: Decimal
    target_notional_usd: Decimal
    max_risk_budget_usd: Decimal
    binding_constraint: str | None
    sizing_trace: Mapping[str, object]

    def to_dict(self) -> dict[str, object]:
        return {"target_qty": str(self.target_qty), "approved_qty_cap": str(self.approved_qty_cap), "target_notional_usd": str(self.target_notional_usd), "max_risk_budget_usd": str(self.max_risk_budget_usd), "binding_constraint": self.binding_constraint, "sizing_trace": dict(self.sizing_trace)}


@dataclass(frozen=True, slots=True)
class CompiledTradingPlanResult:
    status: str
    plan_status: str
    all_candidates_vetoed: bool
    zero_item_reason_code: str | None
    carry_over_decisions: tuple[Mapping[str, object], ...]
    sip_feeder_subscriptions: Mapping[str, object]
    plan_id: UUID
    market: str
    trading_date: date
    capital_basis_usd: Decimal
    locked_items: tuple[PlanItemContract, ...]
    sizing_decisions: Mapping[str, SizingDecisionRecord]
    committee_attestation: Mapping[str, object]
    price_bias_lot_rejection_rate: float = 0.0

    def to_dict(self) -> dict[str, object]:
        return {
            "status": self.status, "plan_status": self.plan_status, "all_candidates_vetoed": self.all_candidates_vetoed, "zero_item_reason_code": self.zero_item_reason_code,
            "carry_over_decisions": [dict(d) for d in self.carry_over_decisions], "sip_feeder_subscriptions": dict(self.sip_feeder_subscriptions),
            "plan_id": str(self.plan_id), "market": self.market, "trading_date": self.trading_date.isoformat(), "capital_basis_usd": str(self.capital_basis_usd),
            "locked_item_count": len(self.locked_items), "items": [_serialize_plan_item(item, self.plan_id) for item in self.locked_items],
            "sizing_decisions": {sym: rec.to_dict() for sym, rec in self.sizing_decisions.items()}, "committee_attestation": dict(self.committee_attestation),
            "price_bias_lot_rejection_rate": round(float(self.price_bias_lot_rejection_rate), 6),
        }


def _serialize_plan_item(item: PlanItemContract, plan_id: UUID) -> dict[str, object]:
    env = item.risk_envelope
    return {
        "item_id": str(item.item_id), "plan_id": str(plan_id), "symbol": item.symbol, "venue": item.venue, "strategy_id": item.strategy_id,
        "strategy_config": item.strategy_config.to_dict(), "target_qty": str(env.target_qty), "approved_qty_cap": str(env.approved_qty_cap),
        "target_notional_usd": str(env.target_notional_usd), "max_risk_budget_usd": str(env.max_risk_budget_usd), "initial_stop_price": str(env.initial_stop_price),
        "take_profit_price": str(env.take_profit_price) if env.take_profit_price is not None else None,
        "daily_atr_14": str(item.daily_atr_14) if item.daily_atr_14 is not None else None,
        "execution_spec": item.execution_spec.to_dict() if item.execution_spec is not None else None,
    }


@dataclass(frozen=True, slots=True)
class IntradayDefenseTelemetry:
    online: bool = False
    kafka_connected: bool = False
    macro_windows_loaded: bool = False
    active_freeze_reasons: tuple[str, ...] = ()
    last_event_utc: str | None = None
    exits_triggered: int = 0
    errors_count: int = 0
    extra: Mapping[str, object] = field(default_factory=dict)

    @classmethod
    def offline(cls, *, last_error: str | None = None) -> IntradayDefenseTelemetry:
        extra: dict[str, object] = {"last_error": last_error} if last_error is not None else {}
        return cls(errors_count=1 if last_error is not None else 0, extra=extra)

    @classmethod
    def healthz_unreachable(cls, last_error: str) -> IntradayDefenseTelemetry:
        return cls(errors_count=1, extra={"live_healthz_reachable": False, "last_error": last_error})

    def to_dict(self) -> dict[str, object]:
        d = asdict(self)
        d.pop("extra", None)
        d["active_freeze_reasons"] = list(self.active_freeze_reasons)
        d.update(self.extra)
        return d
