"""RiskBudgetAllocator verification and PRICE_BIAS_LOT_REJECTION_RATE helpers for `TradingPlanCompiler`."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from decimal import ROUND_DOWN
from decimal import Decimal
from typing import TYPE_CHECKING

from quant_kernel.contracts import EVIDENCE_SCALAR_BY_TIER
from quant_kernel.contracts import AllocationRequest
from quant_kernel.contracts import BrokerProfile
from quant_kernel.contracts import ExperimentPositionCaps
from quant_kernel.contracts import FrozenPortfolioState
from quant_kernel.contracts import GapRiskStats
from quant_kernel.contracts import PaidExperimentBudget
from quant_kernel.contracts import PortfolioConstructRequest
from quant_kernel.contracts import PortfolioState
from quant_kernel.contracts import RampTier
from quant_kernel.contracts import RiskBudgetAllocator
from quant_kernel.contracts import RiskScalar
from quant_kernel.contracts import ScalarKind
from quant_kernel.contracts import ScalarProvenance
from quant_kernel.contracts import SizingDecision
from quant_kernel.contracts import SizingDigestMismatch
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StressFailureCode
from quant_kernel.contracts import StressVerdict
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import TargetPortfolioPlan
from quant_kernel.contracts import derive_experiment_position_caps
from quant_kernel.contracts import resolve_execution_profile

from nautilus_trader.quant.mcp._target_book_codec import CandidateRiskBudgetInputs
from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError


if TYPE_CHECKING:
    from nautilus_trader.quant.contracts.models import PlanRiskEnvelope


logger = logging.getLogger(__name__)

_EVIDENCE_BY_TIER = EVIDENCE_SCALAR_BY_TIER


@dataclass(frozen=True, slots=True)
class AllocationBuildInput:
    """Bounded input struct for building an L0 `AllocationRequest` (`<= 5` fn params)."""

    symbol: str
    sector: str
    archetype: StrategyArchetypeId
    entry_price: float
    stop_price: float
    scalars: tuple[RiskScalar, ...]
    gap: GapRiskStats
    stress: StressVerdict
    experiment_caps: ExperimentPositionCaps | None = None
    broker_profile: BrokerProfile = BrokerProfile.ALPACA_REG_ONLY


@dataclass(frozen=True, slots=True)
class RiskResolutionInput:
    """Inputs needed to fail-closed resolve real gap, stress, tier, and experiment caps."""

    symbol: str
    risk_inputs: CandidateRiskBudgetInputs | None
    attestation_ramp_tier: RampTier | None
    attestation_budget: PaidExperimentBudget | None
    reference_risk_usd: float
    falsification_passed: bool
    falsification_failure_reasons: tuple[str, ...]


def _resolve_experiment_caps(
    inp: RiskResolutionInput,
    risk_in: CandidateRiskBudgetInputs,
    eff_tier: RampTier,
) -> ExperimentPositionCaps | None:
    pol = risk_in.experiment_policy
    if isinstance(pol, ExperimentPositionCaps):
        return pol
    budget = pol if isinstance(pol, PaidExperimentBudget) else inp.attestation_budget
    if budget is not None:
        return derive_experiment_position_caps(
            budget,
            risk_in.target_breadth,
            risk_in.used_open_risk_pct,
            risk_in.used_gross_pct,
        )
    if eff_tier < RampTier.FULL:
        raise McpPlanLockRejectedError(
            f"ramp_tier={eff_tier.name} requires experiment_caps or paid_experiment_budget for {inp.symbol}"
        )
    return None


def _resolve_stress_verdict(inp: RiskResolutionInput, risk_in: CandidateRiskBudgetInputs) -> StressVerdict:
    if isinstance(risk_in.stress_input, StressVerdict):
        return risk_in.stress_input
    valid_codes = {code.value for code in StressFailureCode}
    reasons = tuple(
        StressFailureCode(r)
        for r in inp.falsification_failure_reasons
        if r in valid_codes
    )
    ref_risk = float(inp.reference_risk_usd)
    if not math.isfinite(ref_risk) or ref_risk <= 0.0:
        raise McpPlanLockRejectedError(f"Non-positive reference_risk_usd for {inp.symbol}: {ref_risk}")
    return StressVerdict(
        passed=inp.falsification_passed,
        reference_risk_usd=ref_risk,
        failure_reasons=reasons,
        cost_r_at_reference=risk_in.stress_input.cost_r_at_reference,
        impact_model=risk_in.stress_input.impact_model,
        max_qty_liquidity=risk_in.stress_input.max_qty_liquidity,
    )


def resolve_real_risk_parts(
    inp: RiskResolutionInput,
) -> tuple[RampTier, GapRiskStats, StressVerdict, ExperimentPositionCaps | None]:
    """Fail closed if any required LRC-A gap, liquidity/stress, or ramp-tier input is missing."""
    risk_in = inp.risk_inputs
    if risk_in is None:
        raise McpPlanLockRejectedError(
            f"Missing required LRC-A risk_inputs (gap_risk_stats, stress/impact_model) for {inp.symbol}"
        )
    eff_tier = risk_in.ramp_tier if risk_in.ramp_tier is not None else inp.attestation_ramp_tier
    if eff_tier is None:
        raise McpPlanLockRejectedError(f"Missing required ramp_tier for {inp.symbol}")
    exp_caps = _resolve_experiment_caps(inp, risk_in, eff_tier)
    stress = _resolve_stress_verdict(inp, risk_in)
    return eff_tier, risk_in.gap_risk_stats, stress, exp_caps


def build_allocation_request(inp: AllocationBuildInput) -> AllocationRequest:
    """Build a canonical 5-scalar L0 `AllocationRequest` from validated real risk inputs."""
    return AllocationRequest(
        symbol=inp.symbol,
        sector=inp.sector,
        archetype=inp.archetype,
        entry_price=inp.entry_price,
        stop_price=inp.stop_price,
        gap=inp.gap,
        stress=inp.stress,
        scalars=inp.scalars,
        experiment_caps=inp.experiment_caps,
        execution_profile=resolve_execution_profile(inp.broker_profile),
    )


def build_five_risk_scalars(
    *,
    m_regime: float,
    circuit_multiplier: float,
    alpha_diversification_scale: float,
    conviction: float,
    ramp_tier: RampTier,
) -> tuple[RiskScalar, ...]:
    """Build the 5 required `RiskScalar` instances covering every `ScalarKind`."""
    return (
        RiskScalar(
            kind=ScalarKind.REGIME,
            value=m_regime,
            provenance=ScalarProvenance.L0_HAZEN_REGIME,
        ),
        RiskScalar(
            kind=ScalarKind.CIRCUIT,
            value=circuit_multiplier,
            provenance=ScalarProvenance.STRATEGY_CIRCUIT_DEMOTER,
        ),
        RiskScalar(
            kind=ScalarKind.DIVERSIFICATION,
            value=1.0 if ramp_tier is RampTier.MICRO else alpha_diversification_scale,
            provenance=ScalarProvenance.CONFIRMED_INDEPENDENT_FACTOR_COUNT,
        ),
        RiskScalar(
            kind=ScalarKind.CONVICTION,
            value=conviction,
            provenance=ScalarProvenance.CROSS_SECTIONAL_QUANTILE,
        ),
        RiskScalar(
            kind=ScalarKind.EVIDENCE,
            value=_EVIDENCE_BY_TIER[ramp_tier],
            provenance=ScalarProvenance.RAMP_TIER,
        ),
    )


def allocate_sizing(
    req: AllocationRequest,
    portfolio_state: PortfolioState,
    cfg: SystemConfig,
    snapshot_version: str,
) -> SizingDecision:
    """Allocate deterministic sizing via `RiskBudgetAllocator.allocate`."""
    frozen_state = FrozenPortfolioState(state=portfolio_state, snapshot_version=snapshot_version)
    return RiskBudgetAllocator.allocate(req, frozen_state, cfg)


def _quantize_positive_risk_usd(sym: str, raw_budget: float, scaled_eff: float) -> tuple[Decimal, Decimal]:
    budget_cap = Decimal(str(raw_budget)).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    if budget_cap <= Decimal("0.00"):
        raise McpPlanLockRejectedError(f"Quantized risk_budget_usd for {sym} is non-positive: {raw_budget}")
    eff_dec = Decimal(f"{scaled_eff:.6f}").quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    if scaled_eff > 0.0 and eff_dec <= Decimal("0.00"):
        eff_dec = min(Decimal("0.01"), budget_cap)
    if eff_dec <= Decimal("0.00"):
        raise McpPlanLockRejectedError(f"Quantized effective_gap_risk_usd for {sym} is non-positive")
    return budget_cap, eff_dec


def _require_finite_float(sym: str, label: str, raw: object, *, allow_zero: bool = False) -> float:
    if raw is None:
        raise McpPlanLockRejectedError(f"Missing {label} on SizingDecision for {sym}")
    val = float(raw)
    if not math.isfinite(val) or (val < 0.0 if allow_zero else val <= 0.0):
        raise McpPlanLockRejectedError(f"Invalid {label} for {sym}: {val}")
    return val


def _resolve_scaled_gap_risk_bounds(
    sym: str,
    decision: SizingDecision,
    inc_qty: float | None,
) -> tuple[Decimal, Decimal]:
    if not decision.approved:
        raise McpPlanLockRejectedError(f"Unapproved SizingDecision for {sym}")
    raw_budget = _require_finite_float(sym, "risk_budget_usd", decision.risk_budget_usd)
    raw_eff = _require_finite_float(sym, "effective_gap_risk_usd", decision.effective_gap_risk_usd, allow_zero=True)
    eff_risk = raw_eff if raw_eff > 0.0 else _require_finite_float(sym, "risk_usd", decision.risk_usd)
    if eff_risk > raw_budget + 1e-6:
        raise McpPlanLockRejectedError(
            f"Invalid effective_gap_risk_usd ({eff_risk:.4f}) vs risk_budget_usd ({raw_budget:.4f}) for {sym}"
        )
    dec_qty = _require_finite_float(sym, "qty", decision.qty)
    if inc_qty is not None:
        eff_inc = _require_finite_float(sym, "incremental qty", inc_qty)
        eff_risk *= min(1.0, eff_inc / dec_qty)
    return _quantize_positive_risk_usd(sym, raw_budget, eff_risk)


def compute_approved_effective_gap_risk(
    sym: str,
    decision: SizingDecision,
    *,
    inc_qty: float | None = None,
    caps: tuple[Decimal, Decimal],
) -> Decimal:
    """Resolve and proportionally scale `effective_gap_risk_usd` capped by `(req_max, notional)`."""
    budget_cap, eff_dec = _resolve_scaled_gap_risk_bounds(sym, decision, inc_qty)
    req_max, approved_notional = caps
    expected = min(approved_notional, budget_cap, eff_dec)
    if req_max < expected:
        raise McpPlanLockRejectedError(
            f"Requested max_risk_budget_usd ({req_max}) is below effective_gap_risk_usd ({expected}) for {sym}"
        )
    return expected


def _verify_envelope_qty_and_notional(
    sized_env: PlanRiskEnvelope,
    decision: SizingDecision,
    co_filled_qty: Decimal,
    prior_exposure_usd: float,
) -> Decimal:
    if sized_env.target_qty > sized_env.approved_qty_cap:
        raise McpPlanLockRejectedError(
            f"Assembled target_qty ({sized_env.target_qty}) exceeds approved_qty_cap ({sized_env.approved_qty_cap})"
        )
    is_co = co_filled_qty > Decimal(0) and prior_exposure_usd > 0.0
    inc_qty = sized_env.approved_qty_cap - co_filled_qty if is_co else sized_env.approved_qty_cap
    if inc_qty <= Decimal(0) or float(inc_qty) > float(decision.qty) + 1e-6:
        raise McpPlanLockRejectedError(f"Assembled incremental qty ({inc_qty}) violates (0, {decision.qty}] bound")
    inc_notional = (
        max(0.0, float(sized_env.target_notional_usd) - prior_exposure_usd)
        if is_co
        else float(sized_env.target_notional_usd)
    )
    if inc_notional > float(decision.notional_usd) + 0.01 + 1e-6:
        raise McpPlanLockRejectedError(
            f"Assembled incremental notional ({inc_notional:.2f}) exceeds decision ({decision.notional_usd:.2f})"
        )
    return inc_qty


def verify_assembled_envelope_against_decision(
    sized_env: PlanRiskEnvelope,
    decision: SizingDecision,
    *,
    co_filled_qty: Decimal = Decimal(0),
    prior_exposure_usd: float = 0.0,
) -> None:
    """Enforce cross-boundary hard invariants on the final assembled `PlanRiskEnvelope`."""
    if not decision.approved:
        raise McpPlanLockRejectedError("Cannot assemble envelope for unapproved SizingDecision")
    inc_qty = _verify_envelope_qty_and_notional(sized_env, decision, co_filled_qty, prior_exposure_usd)
    if not (Decimal("0.00") < sized_env.max_risk_budget_usd <= sized_env.target_notional_usd):
        raise McpPlanLockRejectedError(
            f"Assembled max_risk_budget_usd ({sized_env.max_risk_budget_usd}) violates (0, notional] bound"
        )
    budget_cap, eff_dec = _resolve_scaled_gap_risk_bounds("envelope", decision, float(inc_qty))
    expected_floor = min(sized_env.target_notional_usd, budget_cap, eff_dec)
    if sized_env.max_risk_budget_usd < expected_floor or sized_env.max_risk_budget_usd > budget_cap:
        raise McpPlanLockRejectedError(
            f"Assembled risk ({sized_env.max_risk_budget_usd}) violates [{expected_floor}, {budget_cap}] bound"
        )


def verify_target_book_if_present(
    target_book_plan: TargetPortfolioPlan | None,
    construct_request: PortfolioConstructRequest | None,
    portfolio_state: PortfolioState,
    cfg: SystemConfig,
    snapshot_version: str,
) -> None:
    """Invoke `RiskBudgetAllocator.verify_target_book` when LRC-C target book inputs exist."""
    if (target_book_plan is None) != (construct_request is None):
        raise McpPlanLockRejectedError(
            "Incomplete target book inputs: target_book_plan and portfolio_construct_request must both be present"
        )
    if target_book_plan is None or construct_request is None:
        return
    frozen_state = FrozenPortfolioState(state=portfolio_state, snapshot_version=snapshot_version)
    try:
        RiskBudgetAllocator.verify_target_book(
            target_book_plan, construct_request, frozen_state, cfg
        )
    except (SizingDigestMismatch, ValueError) as exc:
        raise McpPlanLockRejectedError(f"RiskBudgetAllocator.verify_target_book failed: {exc}") from exc


def compute_and_emit_price_bias_rate(
    *,
    rejected_whole_share_count: int,
    total_attempted_count: int,
) -> float:
    """Compute and log `PRICE_BIAS_LOT_REJECTION_RATE` telemetry."""
    if total_attempted_count <= 0:
        rate = 0.0
    else:
        rate = float(rejected_whole_share_count) / float(total_attempted_count)
    logger.info(
        "PRICE_BIAS_LOT_REJECTION_RATE=%.6f rejected=%d total=%d",
        rate,
        rejected_whole_share_count,
        total_attempted_count,
    )
    return rate
