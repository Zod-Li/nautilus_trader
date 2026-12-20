"""Typed deserializers for LRC-A / LRC-C risk-budget and target-book payloads in `mcp_models`."""

from __future__ import annotations

from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from uuid import UUID

import numpy as np
from quant_kernel.contracts import AccountSettlementMode
from quant_kernel.contracts import BetaExposureBand
from quant_kernel.contracts import BookConcentrationEnvelope
from quant_kernel.contracts import BookRiskScaling
from quant_kernel.contracts import EntryExecutionKind
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitAndStopKind
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ExperimentPositionCaps
from quant_kernel.contracts import GapRiskStats
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PaidExperimentBudget
from quant_kernel.contracts import PortfolioConstructionKind
from quant_kernel.contracts import PortfolioConstructRequest
from quant_kernel.contracts import RampTier
from quant_kernel.contracts import RankBufferRebalancePolicy
from quant_kernel.contracts import RebalanceBuyOrder
from quant_kernel.contracts import RebalanceSellOrder
from quant_kernel.contracts import SleeveHoldingLot
from quant_kernel.contracts import SleeveHoldingView
from quant_kernel.contracts import SparseEventCohortPolicy
from quant_kernel.contracts import SqrtImpactParams
from quant_kernel.contracts import StrategyMechanismSpec
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import StressCovarianceInputs
from quant_kernel.contracts import StressFailureCode
from quant_kernel.contracts import StressVerdict
from quant_kernel.contracts import SymbolAlphaInput
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import TargetPortfolioPlan
from quant_kernel.contracts import WashTradePolicy


def _as_mapping(val: object) -> Mapping[str, object] | None:
    return val if isinstance(val, Mapping) else None


def _opt_float(raw: Mapping[str, object], key: str) -> float | None:
    val = raw.get(key)
    if val is None:
        return None
    if isinstance(val, bool):
        raise ValueError(f"Expected numeric float for {key!r}, got bool")
    if isinstance(val, (int, float, str)):
        return float(val)
    return None


def _opt_bool(raw: Mapping[str, object], key: str) -> bool | None:
    val = raw.get(key)
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        norm = val.strip().lower()
        if norm in ("true", "1", "yes"):
            return True
        if norm in ("false", "0", "no"):
            return False
    return None


def _req_bool(raw: Mapping[str, object], key: str) -> bool:
    parsed = _opt_bool(raw, key)
    if parsed is None:
        raise ValueError(f"Expected strict boolean for {key!r}, got {raw.get(key)!r}")
    return parsed


def parse_strict_bool(raw: object, *, field_name: str = "flag", default: bool = False) -> bool:
    """Parse strict boolean or `'true'`/`'false'` string; fail-closed `ValueError` on invalid strings/types."""
    if raw is None:
        return default
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        norm = raw.strip().lower()
        if norm in ("true", "1", "yes"):
            return True
        if norm in ("false", "0", "no"):
            return False
    raise ValueError(f"Expected strict boolean for {field_name!r}, got {raw!r}")


def _opt_bool_default(raw: Mapping[str, object], key: str, default: bool) -> bool:
    if key not in raw or raw.get(key) is None:
        return default
    return parse_strict_bool(raw.get(key), field_name=key, default=default)


def parse_ramp_tier(raw: object) -> RampTier | None:
    """Parse `RampTier` from enum, int (`0..3`), or name (`SHADOW`/`MICRO`/`SMALL`/`FULL`)."""
    if isinstance(raw, RampTier):
        return raw
    if isinstance(raw, int) and not isinstance(raw, bool):
        return RampTier(raw)
    if isinstance(raw, str) and raw.strip():
        token = raw.strip().upper()
        if token in RampTier.__members__:
            return RampTier[token]
        return RampTier(int(token))
    return None


def parse_gap_risk_stats(raw: Mapping[str, object]) -> GapRiskStats | None:
    """Extract `GapRiskStats` from `gap_risk_stats`/`gap` sub-dict or top-level keys."""
    sub = _as_mapping(raw.get("gap_risk_stats")) or _as_mapping(raw.get("gap")) or raw
    q90 = _opt_float(sub, "gap_overshoot_q90_per_share")
    p99 = _opt_float(sub, "overnight_gap_p99_pct")
    earn = _opt_bool(sub, "earnings_within_horizon")
    if q90 is None or p99 is None or earn is None:
        return None
    return GapRiskStats(
        gap_overshoot_q90_per_share=q90,
        overnight_gap_p99_pct=p99,
        earnings_within_horizon=earn,
    )


def parse_experiment_caps(raw: object) -> ExperimentPositionCaps | None:
    """Parse `ExperimentPositionCaps` from dict or instance."""
    if isinstance(raw, ExperimentPositionCaps):
        return raw
    m = _as_mapping(raw)
    if m is None:
        return None
    max_r = _opt_float(m, "max_position_risk_pct")
    max_n = _opt_float(m, "max_position_notional_pct")
    if max_r is None or max_n is None:
        return None
    return ExperimentPositionCaps(max_position_risk_pct=max_r, max_position_notional_pct=max_n)


def parse_paid_experiment_budget(raw: object) -> PaidExperimentBudget | None:
    """Parse `PaidExperimentBudget` from dict or instance."""
    if isinstance(raw, PaidExperimentBudget):
        return raw
    m = _as_mapping(raw)
    if m is None:
        return None
    cd = m.get("cooldown_sessions", 90)
    return PaidExperimentBudget(
        max_factor_open_risk_pct=float(str(m["max_factor_open_risk_pct"])),
        max_single_position_risk_pct=float(str(m["max_single_position_risk_pct"])),
        max_factor_gross_exposure_pct=float(str(m["max_factor_gross_exposure_pct"])),
        max_single_name_notional_pct=float(str(m["max_single_name_notional_pct"])),
        factor_drawdown_budget_pct=float(str(m["factor_drawdown_budget_pct"])),
        unhedged_capital_stop_dd_pct=float(str(m["unhedged_capital_stop_dd_pct"])),
        cooldown_sessions=int(str(cd)),
    )


def parse_impact_params(raw: object) -> SqrtImpactParams | None:
    """Parse `SqrtImpactParams` from dict or instance."""
    if isinstance(raw, SqrtImpactParams):
        return raw
    m = _as_mapping(raw)
    if m is None:
        return None
    return SqrtImpactParams(
        spread_r=float(str(m["spread_r"])),
        eta=float(str(m["eta"])),
        daily_sigma=float(str(m["daily_sigma"])),
        adv_shares=float(str(m["adv_shares"])),
    )


def parse_stress_verdict(raw: object) -> StressVerdict | None:
    """Parse `StressVerdict` from dict or instance."""
    if isinstance(raw, StressVerdict):
        return raw
    m = _as_mapping(raw)
    if m is None:
        return None
    impact = parse_impact_params(m.get("impact_model"))
    if impact is None:
        return None
    raw_reasons = m.get("failure_reasons") or ()
    reasons = (
        tuple(StressFailureCode(str(r)) for r in raw_reasons)
        if isinstance(raw_reasons, Sequence) and not isinstance(raw_reasons, (str, bytes))
        else ()
    )
    return StressVerdict(
        passed=_req_bool(m, "passed"),
        reference_risk_usd=float(str(m["reference_risk_usd"])),
        failure_reasons=reasons,
        cost_r_at_reference=float(str(m["cost_r_at_reference"])),
        impact_model=impact,
        max_qty_liquidity=float(str(m["max_qty_liquidity"])),
    )


@dataclass(frozen=True, slots=True)
class StressImpactInputs:
    """Impact-model liquidity inputs used to construct a real `StressVerdict` from falsification."""

    impact_model: SqrtImpactParams
    max_qty_liquidity: float
    cost_r_at_reference: float = 0.0


@dataclass(frozen=True, slots=True)
class CandidateRiskBudgetInputs:
    """Cohesive LRC-A risk-budget inputs for `TradingPlanCompiler` (no sparse Option bags)."""

    gap_risk_stats: GapRiskStats
    stress_input: StressVerdict | StressImpactInputs
    ramp_tier: RampTier | None = None
    experiment_policy: ExperimentPositionCaps | PaidExperimentBudget | None = None
    target_breadth: int = 1
    used_open_risk_pct: float = 0.0
    used_gross_pct: float = 0.0


def _parse_stress_input(raw: Mapping[str, object]) -> StressVerdict | StressImpactInputs | None:
    verdict = parse_stress_verdict(raw.get("stress_verdict") or raw.get("stress"))
    if verdict is not None:
        return verdict
    impact = parse_impact_params(raw.get("impact_model"))
    max_liq = _opt_float(raw, "max_qty_liquidity")
    if impact is None or max_liq is None:
        return None
    return StressImpactInputs(
        impact_model=impact,
        max_qty_liquidity=max_liq,
        cost_r_at_reference=_opt_float(raw, "cost_r_at_reference") or 0.0,
    )


def parse_candidate_risk_inputs(
    raw: Mapping[str, object],
    risk_env: Mapping[str, object],
) -> CandidateRiskBudgetInputs | None:
    """Extract `CandidateRiskBudgetInputs` from candidate mapping when complete."""
    gap = parse_gap_risk_stats(raw) or parse_gap_risk_stats(risk_env)
    stress = _parse_stress_input(raw)
    if gap is None or stress is None:
        return None
    exp_pol: ExperimentPositionCaps | PaidExperimentBudget | None = (
        parse_experiment_caps(raw.get("experiment_caps"))
        or parse_paid_experiment_budget(raw.get("paid_experiment_budget"))
    )
    breadth = raw.get("target_breadth")
    return CandidateRiskBudgetInputs(
        gap_risk_stats=gap,
        stress_input=stress,
        ramp_tier=parse_ramp_tier(raw.get("ramp_tier")),
        experiment_policy=exp_pol,
        target_breadth=int(str(breadth)) if isinstance(breadth, (int, str)) else 1,
        used_open_risk_pct=_opt_float(raw, "used_open_risk_pct") or 0.0,
        used_gross_pct=_opt_float(raw, "used_gross_pct") or 0.0,
    )


def _parse_lot_id(raw: object) -> LotId:
    if isinstance(raw, LotId):
        return raw
    m = _as_mapping(raw)
    if m is not None:
        return LotId(str(UUID(str(m["value"]))))
    return LotId(str(UUID(str(raw))))


def parse_target_portfolio_plan(raw: object) -> TargetPortfolioPlan | None:
    """Parse `TargetPortfolioPlan` from mapping or return existing instance (fail-closed on garbage types)."""
    if raw is None or isinstance(raw, TargetPortfolioPlan):
        return raw
    m = _as_mapping(raw)
    if m is None:
        raise ValueError(f"Invalid target_portfolio_plan payload type: {type(raw).__name__}")
    sells = tuple(
        RebalanceSellOrder(
            lot=_parse_lot_id(s["lot"]),
            symbol=str(s["symbol"]).upper(),
            sell_whole_shares=int(str(s["sell_whole_shares"])),
            reason=ExitReason(str(s["reason"])),
        )
        for s in _seq_mappings(m.get("phase_a_sells"))
    )
    buys = tuple(
        RebalanceBuyOrder(
            symbol=str(b["symbol"]).upper(),
            target_whole_shares=int(str(b["target_whole_shares"])),
            phase_b_release_rank=int(str(b["phase_b_release_rank"])),
            worst_limit_price=float(str(b["worst_limit_price"])),
            adverse_drop_floor_price=float(str(b["adverse_drop_floor_price"])),
            disaster_stop_price=float(str(b["disaster_stop_price"])),
            expected_alpha_quantile=float(str(b["expected_alpha_quantile"])),
        )
        for b in _seq_mappings(m.get("phase_b_buys"))
    )
    return TargetPortfolioPlan(
        blueprint_id=str(m["blueprint_id"]),
        sleeve_id=StrategySleeveId(str(m["sleeve_id"])),
        effective_breadth=int(str(m["effective_breadth"])),
        phase_a_sells=sells,
        phase_b_buys=buys,
        ex_ante_annual_vol_pct=float(str(m["ex_ante_annual_vol_pct"])),
        ex_ante_stressed_risk_pct=float(str(m["ex_ante_stressed_risk_pct"])),
        estimated_one_way_turnover_pct=float(str(m["estimated_one_way_turnover_pct"])),
    )


def _seq_mappings(raw: object) -> list[Mapping[str, object]]:
    if raw is None:
        return []
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        raise ValueError(f"Expected sequence of mappings, got {type(raw).__name__}")
    out: list[Mapping[str, object]] = []
    for idx, item in enumerate(raw):
        if not isinstance(item, Mapping):
            raise ValueError(f"Expected mapping at sequence index {idx}, got {type(item).__name__}")
        out.append(item)
    return out


def _parse_rebalance_policy(
    kind: PortfolioConstructionKind,
    raw: Mapping[str, object],
) -> RankBufferRebalancePolicy | SparseEventCohortPolicy:
    if kind is PortfolioConstructionKind.CONVEX_RANK_BUFFER_REBALANCE:
        return RankBufferRebalancePolicy(
            target_breadth=int(str(raw["target_breadth"])),
            entry_top_quantile=float(str(raw["entry_top_quantile"])),
            hold_floor_quantile=float(str(raw["hold_floor_quantile"])),
            hard_exit_quantile=float(str(raw["hard_exit_quantile"])),
            max_holding_sessions=int(str(raw["max_holding_sessions"])),
            disaster_stop_atr_mult=float(str(raw["disaster_stop_atr_mult"])),
            max_disaster_stop_pct=float(str(raw.get("max_disaster_stop_pct", 0.15))),
        )
    return SparseEventCohortPolicy(
        max_cohort_positions=int(str(raw["max_cohort_positions"])),
        holding_horizon_sessions=int(str(raw["holding_horizon_sessions"])),
        chandelier_atr_mult=float(str(raw["chandelier_atr_mult"])),
        max_disaster_stop_pct=float(str(raw.get("max_disaster_stop_pct", 0.12))),
    )


def _parse_mechanism_spec(raw: Mapping[str, object]) -> StrategyMechanismSpec:
    kind = PortfolioConstructionKind(str(raw["construction_kind"]))
    pol_raw = _as_mapping(raw.get("rebalance_policy")) or {}
    beta_raw = _as_mapping(raw.get("target_market_beta_band"))
    beta = (
        BetaExposureBand(
            min_beta=float(str(beta_raw.get("min_beta", 0.70))),
            max_beta=float(str(beta_raw.get("max_beta", 1.15))),
        )
        if beta_raw is not None
        else BetaExposureBand()
    )
    raw_factors = raw.get("bound_factor_ids") or ()
    factors = (
        tuple(str(f) for f in raw_factors)
        if isinstance(raw_factors, Sequence) and not isinstance(raw_factors, (str, bytes))
        else ()
    )
    return StrategyMechanismSpec(
        blueprint_id=str(raw["blueprint_id"]),
        sleeve_id=StrategySleeveId(str(raw["sleeve_id"])),
        bound_factor_ids=factors,
        construction_kind=kind,
        rebalance_policy=_parse_rebalance_policy(kind, pol_raw),
        entry_kind=EntryExecutionKind(str(raw["entry_kind"])),
        exit_kind=ExitAndStopKind(str(raw["exit_kind"])),
        limit_collar_atr=float(str(raw["limit_collar_atr"])),
        entry_ttl_bars=int(str(raw["entry_ttl_bars"])),
        signal_half_life_sessions=float(str(raw["signal_half_life_sessions"])),
        max_sector_share_of_sleeve_gross_pct=float(str(raw.get("max_sector_share_of_sleeve_gross_pct", 25.0))),
        max_sector_active_deviation_of_sleeve_pct=float(str(raw.get("max_sector_active_deviation_of_sleeve_pct", 8.0))),
        target_market_beta_band=beta,
    )


def _parse_concentration_env(raw: Mapping[str, object] | None) -> BookConcentrationEnvelope:
    if raw is None:
        return BookConcentrationEnvelope()
    return BookConcentrationEnvelope(
        max_daily_new_positions_book=int(str(raw.get("max_daily_new_positions_book", 25))),
        max_book_sector_equity_pct=float(str(raw.get("max_book_sector_equity_pct", 25.0))),
        max_book_industry_group_equity_pct=float(str(raw.get("max_book_industry_group_equity_pct", 15.0))),
        max_book_corr_cluster_equity_pct=float(str(raw.get("max_book_corr_cluster_equity_pct", 20.0))),
        max_names_per_corr_cluster=int(str(raw.get("max_names_per_corr_cluster", 3))),
        max_book_weighted_beta=float(str(raw.get("max_book_weighted_beta", 1.15))),
    )


def _parse_signals_and_holdings(
    m: Mapping[str, object],
) -> tuple[tuple[SymbolAlphaInput, ...], tuple[SleeveHoldingView, ...]]:
    signals = tuple(
        SymbolAlphaInput(
            symbol=str(s["symbol"]).upper(),
            gics_sector=str(s["gics_sector"]),
            gics_industry_group=str(s["gics_industry_group"]),
            corr_cluster_id=str(s["corr_cluster_id"]),
            ref_close_price=float(str(s["ref_close_price"])),
            daily_atr_14=float(str(s["daily_atr_14"])),
            alpha_zscore=float(str(s["alpha_zscore"])),
            alpha_quantile=float(str(s["alpha_quantile"])),
            market_beta_60d=float(str(s["market_beta_60d"])),
            overnight_gap_p99_pct=float(str(s["overnight_gap_p99_pct"])),
            gap_overshoot_q90_per_share=float(str(s["gap_overshoot_q90_per_share"])),
        )
        for s in _seq_mappings(m.get("universe_signals"))
    )
    holdings = tuple(
        SleeveHoldingView(
            symbol=str(h["symbol"]).upper(),
            owner_sleeve=StrategySleeveId(str(h["owner_sleeve"])),
            gics_sector=str(h["gics_sector"]),
            gics_industry_group=str(h["gics_industry_group"]),
            corr_cluster_id=str(h["corr_cluster_id"]),
            total_open_shares=int(str(h["total_open_shares"])),
            lots=tuple(
                SleeveHoldingLot(
                    lot=_parse_lot_id(lot["lot"]),
                    open_whole_shares=int(str(lot["open_whole_shares"])),
                    current_stop_price=float(str(lot["current_stop_price"])),
                )
                for lot in _seq_mappings(h.get("lots"))
            ),
            is_halted=_opt_bool_default(h, "is_halted", False),
        )
        for h in _seq_mappings(m.get("current_holdings"))
    )
    return signals, holdings


def _parse_covariance(raw: Mapping[str, object]) -> StressCovarianceInputs:
    raw_syms = raw.get("symbols") or ()
    syms = (
        tuple(str(s).upper() for s in raw_syms)
        if isinstance(raw_syms, Sequence) and not isinstance(raw_syms, (str, bytes))
        else ()
    )
    cov = np.asarray(raw["rmt_lw_clean_cov"], dtype=float)
    return StressCovarianceInputs(
        symbols=syms,
        rmt_lw_clean_cov=cov,
        market_crash_p99_pct=float(str(raw["market_crash_p99_pct"])),
        sector_correlation_crisis=float(str(raw.get("sector_correlation_crisis", 0.65))),
    )


_RISK_SCALING_KEYS: frozenset[str] = frozenset(
    {"regime_scalar", "circuit_scalar", "diversification_scalar", "evidence_scalar"}
)


def _parse_risk_scaling(raw: object) -> BookRiskScaling:
    if raw is None:
        return BookRiskScaling()
    if isinstance(raw, BookRiskScaling):
        return raw
    m = _as_mapping(raw)
    if m is None:
        raise ValueError(f"risk_scaling must be a mapping or BookRiskScaling, got {type(raw).__name__}")
    unknown = set(m.keys()) - _RISK_SCALING_KEYS
    if unknown:
        raise ValueError(f"risk_scaling contains unknown keys: {sorted(unknown)}")
    vals: dict[str, float] = {}
    for fname in ("regime_scalar", "circuit_scalar", "diversification_scalar", "evidence_scalar"):
        v = m.get(fname, 1.0)
        if isinstance(v, bool):
            raise ValueError(f"risk_scaling.{fname} must be numeric, not bool")
        vals[fname] = float(str(v))
    return BookRiskScaling(**vals)


def parse_portfolio_construct_request(raw: object) -> PortfolioConstructRequest | None:
    """Parse `PortfolioConstructRequest` from mapping or return existing instance (fail-closed on garbage types)."""
    if raw is None or isinstance(raw, PortfolioConstructRequest):
        return raw
    m = _as_mapping(raw)
    if m is None:
        raise ValueError(f"Invalid portfolio_construct_request payload type: {type(raw).__name__}")
    tier = parse_ramp_tier(m["tier"])
    budget = parse_paid_experiment_budget(m["budget"])
    if tier is None or budget is None:
        raise ValueError("portfolio_construct_request missing valid tier or budget")
    signals, holdings = _parse_signals_and_holdings(m)
    raw_cfg = m.get("system_config")
    sys_cfg = (
        raw_cfg
        if isinstance(raw_cfg, SystemConfig)
        else (SystemConfig.model_validate(raw_cfg) if isinstance(raw_cfg, Mapping) else None)
    )
    return PortfolioConstructRequest(
        mechanism=_parse_mechanism_spec(_as_mapping(m["mechanism"]) or {}),
        environment=Environment(str(m["environment"])),
        tier=tier,
        budget=budget,
        current_active_drawdown_pct=float(str(m["current_active_drawdown_pct"])),
        settlement_mode=AccountSettlementMode(str(m["settlement_mode"])),
        wash_trade_policy=WashTradePolicy(str(m["wash_trade_policy"])),
        equity_usd=float(str(m["equity_usd"])),
        settled_cash_usd=float(str(m["settled_cash_usd"])),
        rolling_5d_day_trades=int(str(m["rolling_5d_day_trades"])),
        concentration_envelope=_parse_concentration_env(_as_mapping(m.get("concentration_envelope"))),
        universe_signals=signals,
        current_holdings=holdings,
        covariance=_parse_covariance(_as_mapping(m["covariance"]) or {}),
        system_config=sys_cfg,
        risk_scaling=_parse_risk_scaling(m.get("risk_scaling")),
    )
