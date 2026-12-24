"""Fail-closed trading plan compiler, deterministic sizer, and PG atomic lock."""

from __future__ import annotations

import logging
import math
import uuid
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from decimal import ROUND_DOWN
from decimal import Decimal
from uuid import UUID

from market_data_service.contracts.security_master import get_gics_sector_map
from quant_kernel.contracts import ConfigCenterPort
from quant_kernel.contracts import RampTier
from quant_kernel.contracts import SizingDecision
from quant_kernel.contracts import StrategyArchetypeId as L0StrategyArchetypeId
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import load_envelope
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.backtest.requests import StressFalsificationReport
from nautilus_trader.quant.contracts.models import ArchetypeStrategyConfig
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.repository import PlanContractRepository
from nautilus_trader.quant.mcp._plan_compiler_helpers import attach_co_match_trace
from nautilus_trader.quant.mcp._plan_compiler_helpers import audit_sizing_trace
from nautilus_trader.quant.mcp._plan_compiler_helpers import collect_subscription_symbols
from nautilus_trader.quant.mcp._plan_compiler_helpers import compute_trace_atr
from nautilus_trader.quant.mcp._plan_compiler_helpers import sync_plan_sip_feeder_or_abort
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import AllocationBuildInput
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import RiskResolutionInput
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import allocate_sizing
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import build_allocation_request
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import build_five_risk_scalars
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import compute_and_emit_price_bias_rate
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import (
    compute_approved_effective_gap_risk,
)
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import resolve_real_risk_parts
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import (
    verify_assembled_envelope_against_decision,
)
from nautilus_trader.quant.mcp._risk_budget_compiler_helpers import verify_target_book_if_present
from nautilus_trader.quant.mcp._security_and_capital import CapitalSnapshotValidator
from nautilus_trader.quant.mcp._target_book_plan_builder import attach_sleeve_trace_fields
from nautilus_trader.quant.mcp._target_book_plan_builder import materialize_target_book_buys
from nautilus_trader.quant.mcp.bars_summary_service import DataInfraBarsSummaryService
from nautilus_trader.quant.mcp.mcp_models import REQUIRED_ATTESTATION_KEYS
from nautilus_trader.quant.mcp.mcp_models import CommitteeAttestationInput
from nautilus_trader.quant.mcp.mcp_models import CompileAndLockPlanRequest
from nautilus_trader.quant.mcp.mcp_models import CompiledTradingPlanResult
from nautilus_trader.quant.mcp.mcp_models import DailyAtrRequest
from nautilus_trader.quant.mcp.mcp_models import McpServerConfig
from nautilus_trader.quant.mcp.mcp_models import PortfolioExposureQuery
from nautilus_trader.quant.mcp.mcp_models import PortfolioExposureSnapshot
from nautilus_trader.quant.mcp.mcp_models import SizingDecisionRecord
from nautilus_trader.quant.mcp.mcp_models import ValidatedCandidateInput
from nautilus_trader.quant.mcp.mcp_models import compute_strategy_fingerprint
from nautilus_trader.quant.mcp.portfolio_loader import PortfolioExposureLoader
from nautilus_trader.quant.mcp.risk_envelope_builder import EnvelopeBuildRequest
from nautilus_trader.quant.mcp.risk_envelope_builder import RiskEnvelopeBuilder
from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError
from nautilus_trader.quant.nodes._config_center_wiring import mcp_active_config_scope
from nautilus_trader.quant.nodes._config_center_wiring import resolve_mcp_compile_config
from nautilus_trader.quant.nodes.live_node import SipFeederSubscriptionClient


logger = logging.getLogger(__name__)

FalsificationLookupFn = Callable[[str, str], tuple[tuple[str, StressFalsificationReport] | None, PlanRiskEnvelope | None]]

_INVALIDATED_CO_STATUSES = frozenset({"THESIS_INVALIDATED_EXIT", "EXIT_AT_OPEN", "VETO", "VETOED", "INVALIDATED", "FORCE_EXIT", "IMMEDIATE_EXIT"})
_HEADROOM_REJECT_REASONS = frozenset({"SINGLE_NAME_CAP", "SECTOR_CAP", "GROSS_EXPOSURE_CAP", "VENUE_CASH", "BELOW_MIN_LOT"})
_PARITY_EQ_FIELDS = ("side", "initial_stop_price", "take_profit_price", "collar", "execution_spec", "daily_atr_14")
_PARITY_LE_FIELDS = ("target_qty", "approved_qty_cap", "target_notional_usd", "max_risk_budget_usd")


@dataclass(frozen=True, slots=True)
class TradingPlanCompilerDeps:
    """Explicit collaborator dependencies for `TradingPlanCompiler`."""

    exposure_loader: PortfolioExposureLoader
    bars_service: DataInfraBarsSummaryService
    envelope_builder: RiskEnvelopeBuilder
    lookup_verified_falsification: FalsificationLookupFn
    sip_feeder_client: SipFeederSubscriptionClient
    config_port: ConfigCenterPort | None
    config_port_ownership: str
    fallback_system_config: SystemConfig


@dataclass
class _CompileLedgerState:
    exposure: PortfolioExposureSnapshot
    active_sys_cfg: SystemConfig
    plan_uuid: UUID
    co_dec_map: dict[str, Mapping[str, object]]
    committed_by_symbol: dict[str, float] = field(default_factory=dict)
    committed_by_sector: dict[str, float] = field(default_factory=dict)
    committed_by_venue: dict[str, float] = field(default_factory=lambda: {"ALPACA": 0.0})
    new_risk_used_today: float = 0.0
    locked_items: list[PlanItemContract] = field(default_factory=list)
    sizing_decisions: dict[str, SizingDecisionRecord] = field(default_factory=dict)
    scaled_to_zero_items: int = 0
    whole_share_rejected_items: int = 0
    total_attempted_items: int = 0


@dataclass(frozen=True, slots=True)
class _ValidatedItemContext:
    sym: str
    sector: str
    strat_cfg: ArchetypeStrategyConfig
    conviction: float
    req_env: PlanRiskEnvelope
    expected_token: str
    falsification_report: StressFalsificationReport
    eff_m_regime: float
    circuit_multiplier: float
    alpha_diversification_scale: float
    entry_ref: float


@dataclass(frozen=True, slots=True)
class _CarryOverContext:
    matched_co: Mapping[str, object] | None
    effective_stop_px: Decimal
    co_filled_qty: Decimal
    co_dec_status: str


@dataclass(frozen=True, slots=True)
class _ItemSizingBundle:
    item: ValidatedCandidateInput
    request: CompileAndLockPlanRequest
    ctx: _ValidatedItemContext
    co_ctx: _CarryOverContext
    decision: SizingDecision
    zero_inc_co: bool = False


@dataclass(frozen=True, slots=True)
class _SizedQuantities:
    target_qty: Decimal
    approved_qty_cap: Decimal
    approved_notional: Decimal
    approved_risk_budget: Decimal
    zero_incremental_co: bool
    co_notional_clamped: bool
    co_unclamped_notional: float | None
    effective_tp_px: Decimal | None
    tp_cleared: bool


def _check_unit_scale(raw_val: float | None, name: str) -> float:
    val = float(raw_val if raw_val is not None else 1.0)
    if not math.isfinite(val) or val < 0.0 or val > 1.0:
        raise McpPlanLockRejectedError(f"{name} must be in [0.0, 1.0], got {raw_val}")
    return val


def _check_downscale_parity(req_env: PlanRiskEnvelope, falsified_env: PlanRiskEnvelope) -> bool:
    """Verify monotonic risk-reduction invariant against the falsified envelope (no flag gates)."""
    for attr in _PARITY_EQ_FIELDS:
        if getattr(req_env, attr) != getattr(falsified_env, attr):
            return False
    zero = Decimal(0)
    return all(zero < getattr(req_env, attr) <= getattr(falsified_env, attr) for attr in _PARITY_LE_FIELDS)


def _extract_co_decision_status(matched_co: Mapping[str, object]) -> str:
    for key in ("decision", "lifecycle_state", "action", "status"):
        val = matched_co.get(key)
        if val is not None and str(val).strip():
            return str(val).strip().upper()
    return ""


def _parse_carry_over_context(sym: str, req_env: PlanRiskEnvelope, matched_co: Mapping[str, object] | None) -> _CarryOverContext:
    effective_stop, co_filled_qty = req_env.initial_stop_price, Decimal(0)
    if matched_co is None:
        return _CarryOverContext(None, effective_stop, co_filled_qty, "")
    co_status = _extract_co_decision_status(matched_co)
    if (raw_stop := matched_co.get("current_stop_price")) is not None and str(raw_stop).strip():
        try:
            co_stop = Decimal(str(raw_stop))
        except Exception as exc:
            raise McpPlanLockRejectedError(f"Unparseable carry-over current_stop_price for {sym}: {raw_stop!r}") from exc
        if co_stop <= Decimal(0):
            raise McpPlanLockRejectedError(f"Carry-over current_stop_price for {sym} must be > 0, got {co_stop}")
        effective_stop = max(effective_stop, co_stop) if req_env.side == PlanSide.LONG else min(effective_stop, co_stop)
    if (raw_qty := matched_co.get("qty")) is not None and str(raw_qty).strip():
        try:
            co_filled_qty = abs(Decimal(str(raw_qty)))
        except Exception as exc:
            raise McpPlanLockRejectedError(f"Unparseable carry-over qty for {sym}: {raw_qty!r}") from exc
    return _CarryOverContext(matched_co, effective_stop, co_filled_qty, co_status)


def _resolve_tp_on_stop_tighten(req_env: PlanRiskEnvelope, effective_stop_px: Decimal) -> tuple[Decimal | None, bool]:
    tp_px = req_env.take_profit_price
    if tp_px is None:
        return None, False
    crossed = (req_env.side == PlanSide.LONG and tp_px <= effective_stop_px) or (req_env.side == PlanSide.SHORT and tp_px >= effective_stop_px)
    return (None, True) if crossed else (tp_px, False)


def _compute_hard_notional_ceiling(active_sys_cfg: SystemConfig, equity_usd: float) -> tuple[Decimal, float]:
    safety_env = load_envelope()
    notional_bound = safety_env.require_numeric_bound("risk.max_order_notional_usd")
    single_name_bound = safety_env.require_numeric_bound("risk.max_single_name_pct")
    min_order_notional = Decimal(str(notional_bound.min_value))
    env_max_notional = float(notional_bound.max_value)
    sys_max_notional = float(active_sys_cfg.risk.max_order_notional_usd or env_max_notional)
    env_pct, sys_pct = float(single_name_bound.max_value), float(active_sys_cfg.risk.max_single_name_pct or single_name_bound.max_value)
    ceiling = max(float(min_order_notional), min(env_max_notional, sys_max_notional, equity_usd * (min(env_pct, sys_pct) / 100.0)))
    return min_order_notional, ceiling


class TradingPlanCompiler:
    """Fail-closed trading plan compiler, deterministic capital sizer, and PG atomic lock."""

    def __init__(self, config: McpServerConfig, deps: TradingPlanCompilerDeps) -> None:
        self._dsn = resolve_database_dsn(config.dsn) if config.dsn is not None else None
        self._venue_name = str(config.venue_name or "ALPACA").strip().upper()
        self._deps = deps
        self._config_port = deps.config_port
        self._config_port_ownership = deps.config_port_ownership
        self._validator = CapitalSnapshotValidator()

    def bind_config_port(self, config_port: ConfigCenterPort, port_ownership: str = "bound") -> None:
        """Update bound `ConfigCenterPort` after construction."""
        self._config_port = config_port
        self._config_port_ownership = port_ownership

    @staticmethod
    def _collect_cfg_raw_items(request: CompileAndLockPlanRequest) -> tuple[list[dict[str, str]], int]:
        buys = request.target_book_plan.phase_b_buys if request.target_book_plan is not None else ()
        raw = [{"symbol": item.symbol} for item in request.validated_items]
        raw.extend({"symbol": buy.symbol} for buy in buys)
        return raw, len(buys)

    def compile_and_lock(self, request: CompileAndLockPlanRequest) -> CompiledTradingPlanResult:
        """Validate attestation & falsification, size deterministically, sync sip-feeder, and lock in PG."""
        att = request.committee_attestation
        co_dec_map = self._build_co_decision_map(att)
        raw_items_for_cfg, buy_count = self._collect_cfg_raw_items(request)
        active_sys_cfg = resolve_mcp_compile_config(self._config_port, self._config_port_ownership, raw_items_for_cfg, co_dec_map, self._deps.fallback_system_config)
        items_to_compile, all_vetoed = self._validate_attestation_and_quota(
            request.validated_items, att, active_sys_cfg, phase_b_buy_count=buy_count,
        )
        exposure = self._deps.exposure_loader.load_exposure(PortfolioExposureQuery(trading_date=request.plan_date, market=request.market))
        ledger = _CompileLedgerState(
            exposure=exposure, active_sys_cfg=active_sys_cfg, plan_uuid=request.plan_id or uuid.uuid4(),
            co_dec_map=co_dec_map, total_attempted_items=len(items_to_compile) + buy_count,
        )
        pre_lock_state = ledger.exposure.to_portfolio_state(
            committed_by_symbol={}, committed_by_sector={}, committed_by_venue={}, new_risk_used_today_usd=0.0,
        )
        verify_target_book_if_present(request.target_book_plan, request.portfolio_construct_request, pre_lock_state, ledger.active_sys_cfg, str(ledger.plan_uuid))
        materialize_target_book_buys(request, items_to_compile, ledger, venue_name=self._venue_name)
        for item in items_to_compile:
            self._compile_single_item(item, request, ledger)
        all_scaled_to_zero = bool(items_to_compile) and buy_count == 0 and ledger.scaled_to_zero_items == len(items_to_compile)
        if not ledger.locked_items and not (all_vetoed or all_scaled_to_zero):
            min_notional = Decimal(str(load_envelope().require_numeric_bound("risk.max_order_notional_usd").min_value))
            raise McpPlanLockRejectedError(f"All validated_items were rejected due to sub-${min_notional:.2f} dust notional")
        return self._sync_and_persist_plan(request, ledger, all_vetoed, all_scaled_to_zero)

    @staticmethod
    def _build_co_decision_map(att: CommitteeAttestationInput) -> dict[str, Mapping[str, object]]:
        return {str(d.get("symbol", "")).strip().upper(): d for d in att.carry_over_decisions if isinstance(d, Mapping) and str(d.get("symbol", "")).strip()}

    @staticmethod
    def _validate_k_max_and_m_regime(att: CommitteeAttestationInput, active_sys_cfg: SystemConfig) -> None:
        env_k_max = int(load_envelope().require_numeric_bound("admission.max_new_positions_per_day").max_value)
        effective_cap = min(int(active_sys_cfg.admission.max_new_positions_per_day), env_k_max)
        if att.k_max is not None and (int(att.k_max) < 0 or int(att.k_max) > effective_cap):
            raise McpPlanLockRejectedError(f"k_max must be in [0, {effective_cap}], got {att.k_max}")
        if att.m_regime is not None and (float(att.m_regime) < 0.0 or float(att.m_regime) > 1.0):
            raise McpPlanLockRejectedError(f"m_regime must be in [0.0, 1.0], got {att.m_regime}")

    @staticmethod
    def _require_attestation_keys(att: CommitteeAttestationInput) -> None:
        for req_key in REQUIRED_ATTESTATION_KEYS:
            if not str(getattr(att, req_key, "") or "").strip():
                raise McpPlanLockRejectedError(f"committee_attestation missing required deliberation field: {req_key!r}")

    @staticmethod
    def _is_l0_zero_regime(att: CommitteeAttestationInput) -> bool:
        return (att.k_max == 0) or (att.m_regime == 0.0) or (att.macro_regime == "RISK_OFF_DEFENSIVE")

    @staticmethod
    def _validate_attestation_and_quota(
        validated_items: tuple[ValidatedCandidateInput, ...],
        att: CommitteeAttestationInput,
        active_sys_cfg: SystemConfig,
        *,
        phase_b_buy_count: int = 0,
    ) -> tuple[tuple[ValidatedCandidateInput, ...], bool]:
        TradingPlanCompiler._validate_k_max_and_m_regime(att, active_sys_cfg)
        l0_zero = TradingPlanCompiler._is_l0_zero_regime(att)
        if l0_zero and phase_b_buy_count > 0:
            raise McpPlanLockRejectedError("target_book_plan.phase_b_buys must be empty when L0 forces zero entries")
        all_vetoed = att.all_candidates_vetoed
        if not validated_items and phase_b_buy_count == 0 and not (all_vetoed or l0_zero):
            raise McpPlanLockRejectedError("validated_items cannot be empty")
        items: tuple[ValidatedCandidateInput, ...] = ()
        if l0_zero:
            all_vetoed = True
        else:
            items = validated_items[: int(att.k_max)] if (att.k_max is not None and int(att.k_max) > 0) else validated_items
        TradingPlanCompiler._require_attestation_keys(att)
        return items, all_vetoed

    def _compile_single_item(self, item: ValidatedCandidateInput, request: CompileAndLockPlanRequest, ledger: _CompileLedgerState) -> None:
        ctx = self._validate_and_prepare_item(item, request, ledger)
        portfolio_state = ledger.exposure.to_portfolio_state(
            committed_by_symbol=ledger.committed_by_symbol, committed_by_sector=ledger.committed_by_sector,
            committed_by_venue=ledger.committed_by_venue, new_risk_used_today_usd=ledger.new_risk_used_today,
        )
        self._validator.validate_and_extract(portfolio_state)
        co_ctx = _parse_carry_over_context(ctx.sym, ctx.req_env, ledger.co_dec_map.get(ctx.sym))
        stop_px = self._deps.envelope_builder.normalize_stop_for_sizing(entry_price=ctx.entry_ref, stop_loss_price=float(ctx.req_env.initial_stop_price), side=ctx.req_env.side)
        att = request.committee_attestation
        ramp_tier, gap_stats, stress_verdict, exp_caps = resolve_real_risk_parts(
            RiskResolutionInput(
                symbol=ctx.sym,
                risk_inputs=item.risk_inputs,
                attestation_ramp_tier=att.ramp_tier,
                attestation_budget=att.paid_experiment_budget,
                reference_risk_usd=float(ctx.req_env.max_risk_budget_usd),
                falsification_passed=ctx.falsification_report.passed,
                falsification_failure_reasons=ctx.falsification_report.failure_reasons,
            )
        )
        scalars = build_five_risk_scalars(
            m_regime=ctx.eff_m_regime,
            circuit_multiplier=ctx.circuit_multiplier,
            alpha_diversification_scale=ctx.alpha_diversification_scale,
            conviction=ctx.conviction,
            ramp_tier=ramp_tier,
        )
        alloc_req = build_allocation_request(
            AllocationBuildInput(
                symbol=ctx.sym, sector=ctx.sector, archetype=L0StrategyArchetypeId(ctx.strat_cfg.archetype_id.value),
                entry_price=ctx.entry_ref, stop_price=stop_px, scalars=scalars,
                gap=gap_stats, stress=stress_verdict, experiment_caps=exp_caps,
            )
        )
        decision = allocate_sizing(alloc_req, portfolio_state, ledger.active_sys_cfg, str(ledger.plan_uuid))
        if not decision.approved and str(decision.reject_reason or "").strip().upper() == "BELOW_MIN_LOT" and co_ctx.co_filled_qty <= Decimal(0):
            ledger.sizing_decisions[ctx.sym] = SizingDecisionRecord(Decimal(0), Decimal(0), Decimal("0.00"), Decimal("0.00"), "REJECTED_WHOLE_SHARE_BUDGET", audit_sizing_trace(decision))
            ledger.scaled_to_zero_items += 1
            ledger.whole_share_rejected_items += 1
            return
        eff_div = 1.0 if ramp_tier is RampTier.MICRO else ctx.alpha_diversification_scale
        zero_scaled = ramp_tier is RampTier.SHADOW or (ctx.eff_m_regime * ctx.circuit_multiplier * eff_div) <= 1e-12
        if zero_scaled and co_ctx.co_filled_qty <= Decimal(0):
            ledger.sizing_decisions[ctx.sym] = SizingDecisionRecord(Decimal(0), Decimal(0), Decimal("0.00"), Decimal("0.00"), "SCALED_TO_ZERO", audit_sizing_trace(decision))
            ledger.scaled_to_zero_items += 1
            return
        zero_inc_co = self._check_sizing_approval(ctx.sym, decision, co_ctx)
        bundle = _ItemSizingBundle(item, request, ctx, co_ctx, decision, zero_inc_co)
        sized = self._compute_sized_quantities(bundle, ledger)
        if sized is not None:
            self._record_locked_item(bundle, sized, ledger)

    def _validate_and_prepare_item(self, item: ValidatedCandidateInput, request: CompileAndLockPlanRequest, ledger: _CompileLedgerState) -> _ValidatedItemContext:
        sym = item.symbol.strip().upper()
        sector = str(item.sector or get_gics_sector_map([sym], dsn=self._dsn).get(sym, "UNCLASSIFIED") or "UNCLASSIFIED")
        if not sector or sector in ("UNCLASSIFIED", "UNKNOWN"):
            raise McpPlanLockRejectedError(f"Cannot lock plan for {sym} with unverified or missing GICS sector: {sector!r}")
        strat_cfg = self._deps.envelope_builder.build_strategy_config(sym, item.archetype_id, item.params)
        conviction = float(item.conviction if item.conviction is not None else strat_cfg.entry_quantile_threshold)
        exec_spec = self._deps.envelope_builder.resolve_execution_spec(execution_spec=item.execution_spec, params=item.params, raw_envelope=item.risk_envelope, bar_timeframe=strat_cfg.bar_timeframe)
        daily_atr = self._deps.bars_service.resolve_daily_atr_14(DailyAtrRequest(symbol=sym, raw_envelope=item.risk_envelope, raw_item={"daily_atr_14": str(item.daily_atr_14)} if item.daily_atr_14 is not None else None))
        with mcp_active_config_scope(ledger.active_sys_cfg):
            req_env = self._deps.envelope_builder.build_risk_envelope(EnvelopeBuildRequest(symbol=sym, raw_envelope=item.risk_envelope, trading_date=request.plan_date, bar_timeframe=strat_cfg.bar_timeframe, archetype_id=strat_cfg.archetype_id, atr_stop_multiplier=float(strat_cfg.atr_stop_multiplier), daily_atr_14=daily_atr, execution_spec=exec_spec))
        fp, base_fp = compute_strategy_fingerprint(sym, strat_cfg, risk_envelope=req_env), compute_strategy_fingerprint(sym, strat_cfg)
        fals_entry, fals_env = self._deps.lookup_verified_falsification(fp, base_fp)
        if fals_entry is None:
            raise McpPlanLockRejectedError(f"Candidate {sym} ({item.archetype_id}) has not been evaluated by run_stress_falsification (fingerprint={fp[:12]})")
        exp_token, fals_report = fals_entry
        if not fals_report.passed:
            raise McpPlanLockRejectedError(f"Candidate {sym} ({item.archetype_id}) FAILED run_stress_falsification: {list(fals_report.failure_reasons)}")
        eff_m = _check_unit_scale(item.m_regime if item.m_regime is not None else request.committee_attestation.m_regime, "m_regime")
        circ_mult = _check_unit_scale(item.circuit_multiplier, "circuit_multiplier")
        alpha_div = _check_unit_scale(item.alpha_diversification_scale, "alpha_diversification_scale")
        self._verify_envelope_and_token(item, strat_cfg, req_env, fals_env, (fp, exp_token))
        entry_ref = self._deps.envelope_builder.resolve_entry_reference_price(sym, req_env, item.risk_envelope)
        return _ValidatedItemContext(sym, sector, strat_cfg, conviction, req_env, exp_token, fals_report, eff_m, circ_mult, alpha_div, entry_ref)

    @staticmethod
    def _verify_envelope_and_token(
        item: ValidatedCandidateInput,
        strat_cfg: ArchetypeStrategyConfig,
        req_env: PlanRiskEnvelope,
        fals_env: PlanRiskEnvelope | None,
        token_meta: tuple[str, str],
    ) -> None:
        fp, exp_token = token_meta
        sym = item.symbol.strip().upper()
        if fals_env is not None:
            fals_fp = compute_strategy_fingerprint(sym, strat_cfg, risk_envelope=fals_env)
            if fp != fals_fp and not _check_downscale_parity(req_env, fals_env):
                raise McpPlanLockRejectedError(f"Candidate {sym} ({item.archetype_id}) risk_envelope does not match falsified risk_envelope (fingerprint={fp[:12]} vs {fals_fp[:12]})")
        if item.falsification_token and item.falsification_token != exp_token:
            raise McpPlanLockRejectedError(f"Invalid falsification_token for {sym}: {item.falsification_token!r}")

    @staticmethod
    def _check_sizing_approval(sym: str, decision: SizingDecision, co_ctx: _CarryOverContext) -> bool:
        if decision.approved and decision.qty > 0:
            return False
        reason_upper = str(decision.reject_reason or "").strip().upper()
        if co_ctx.co_filled_qty > Decimal(0) and reason_upper in _HEADROOM_REJECT_REASONS and co_ctx.co_dec_status not in _INVALIDATED_CO_STATUSES:
            return True
        raise McpPlanLockRejectedError(f"Deterministic capital sizing rejected {sym}: {decision.reject_reason or 'ZERO_QTY'}")

    def _compute_sized_quantities(self, bundle: _ItemSizingBundle, ledger: _CompileLedgerState) -> _SizedQuantities | None:
        ctx, co_ctx = bundle.ctx, bundle.co_ctx
        prior_exp = float(ledger.exposure.symbol_exposure_usd.get(ctx.sym, 0.0) or 0.0)
        dec_notional = float(bundle.decision.notional_usd)
        if bundle.zero_inc_co:
            target_qty, approved_cap = co_ctx.co_filled_qty, co_ctx.co_filled_qty
            raw_notional = min(float(ctx.req_env.target_notional_usd), float(target_qty) * ctx.entry_ref)
        else:
            qty_pair = self._scale_new_order_qtys(bundle, prior_exp, dec_notional, ledger)
            if qty_pair is None:
                return None
            target_qty, approved_cap, scaled_env_notional = qty_pair
            env_cap = scaled_env_notional if co_ctx.co_filled_qty <= Decimal(0) else float(ctx.req_env.target_notional_usd)
            dec_cap = dec_notional + (prior_exp if co_ctx.co_filled_qty > Decimal(0) else 0.0)
            raw_notional = min(env_cap, dec_cap, float(target_qty) * ctx.entry_ref)
        return self._apply_ceilings_and_dust_gate(bundle, target_qty, approved_cap, raw_notional, ledger)

    @staticmethod
    def _scale_new_order_qtys(bundle: _ItemSizingBundle, prior_exp: float, dec_notional: float, ledger: _CompileLedgerState) -> tuple[Decimal, Decimal, float] | None:
        ctx, co_ctx = bundle.ctx, bundle.co_ctx
        raw_dec_qty = int(math.floor(float(bundle.decision.qty) + 1e-9))
        raw_env_tgt = int(ctx.req_env.target_qty)
        raw_env_cap = int(ctx.req_env.approved_qty_cap)
        env_notional = float(ctx.req_env.target_notional_usd)
        eff_budget = min(dec_notional, env_notional)
        if co_ctx.co_filled_qty <= Decimal(0) and min(raw_dec_qty, raw_env_tgt, raw_env_cap) < 1:
            ledger.sizing_decisions[ctx.sym] = SizingDecisionRecord(Decimal(0), Decimal(0), Decimal(f"{eff_budget:.2f}"), Decimal("0.00"), "REJECTED_WHOLE_SHARE_BUDGET", audit_sizing_trace(bundle.decision))
            ledger.scaled_to_zero_items += 1
            ledger.whole_share_rejected_items += 1
            return None
        dec_qty = Decimal(str(raw_dec_qty))
        total_dec = (dec_qty + co_ctx.co_filled_qty) if (co_ctx.co_filled_qty > Decimal(0) and prior_exp > 0.0) else dec_qty
        s_tgt, s_cap = ctx.req_env.target_qty, ctx.req_env.approved_qty_cap
        approved_cap = max(min(s_cap, s_tgt, total_dec), co_ctx.co_filled_qty) if co_ctx.co_filled_qty > Decimal(0) else min(s_cap, s_tgt, total_dec)
        return max(co_ctx.co_filled_qty, min(s_tgt, approved_cap)), approved_cap, env_notional

    @staticmethod
    def _resolve_zero_inc_co_risk_budget(
        bundle: _ItemSizingBundle,
        approved_notional: Decimal,
        equity_usd: float | None,
    ) -> Decimal:
        ctx, co_ctx = bundle.ctx, bundle.co_ctx
        entry_dec, stop_px = Decimal(str(ctx.entry_ref)), co_ctx.effective_stop_px
        raw_dist = (stop_px - entry_dec) if ctx.req_env.side == PlanSide.SHORT else (entry_dec - stop_px)
        co_risk = (co_ctx.co_filled_qty * max(Decimal(0), raw_dist)).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
        hard_cap = min(ctx.req_env.max_risk_budget_usd, approved_notional)
        if equity_usd is not None and equity_usd > 0.0:
            env_risk_pct = Decimal(str(load_envelope().require_numeric_bound("risk.risk_per_trade_pct").max_value))
            eq_cap = (Decimal(str(equity_usd)) * env_risk_pct / Decimal(100)).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
            hard_cap = min(hard_cap, eq_cap)
        if hard_cap <= Decimal("0.00"):
            raise McpPlanLockRejectedError(f"Non-positive carry-over risk cap for {ctx.sym}: {hard_cap}")
        return min(hard_cap, co_risk) if co_risk > Decimal("0.00") else min(hard_cap, Decimal("0.01"))

    @staticmethod
    def _is_zero_incremental_co(bundle: _ItemSizingBundle, target_qty: Decimal, _prior_exp: float = 0.0) -> bool:
        co_qty = bundle.co_ctx.co_filled_qty
        return bundle.zero_inc_co or (co_qty > Decimal(0) and target_qty <= co_qty)

    @staticmethod
    def _resolve_approved_risk_budget(
        bundle: _ItemSizingBundle,
        approved_notional: Decimal,
        equity_usd: float | None = None,
        *,
        target_qty: Decimal | None = None,
        prior_exp: float = 0.0,
    ) -> Decimal:
        eff_zero = bundle.zero_inc_co or (
            target_qty is not None and TradingPlanCompiler._is_zero_incremental_co(bundle, target_qty, prior_exp)
        )
        if eff_zero:
            return TradingPlanCompiler._resolve_zero_inc_co_risk_budget(bundle, approved_notional, equity_usd)
        co_qty = bundle.co_ctx.co_filled_qty
        inc_qty: float | None = None
        if target_qty is not None:
            inc_qty = float(target_qty - co_qty) if (co_qty > Decimal(0) and prior_exp > 0.0) else float(target_qty)
        return compute_approved_effective_gap_risk(
            bundle.ctx.sym,
            bundle.decision,
            inc_qty=inc_qty,
            caps=(bundle.ctx.req_env.max_risk_budget_usd, approved_notional),
        )

    @staticmethod
    def _apply_ceilings_and_dust_gate(
        bundle: _ItemSizingBundle,
        target_qty: Decimal,
        approved_cap: Decimal,
        raw_notional: float,
        ledger: _CompileLedgerState,
    ) -> _SizedQuantities | None:
        ctx, co_ctx = bundle.ctx, bundle.co_ctx
        if approved_cap <= Decimal(0):
            raise McpPlanLockRejectedError(f"Approved quantity cap for {ctx.sym} is non-positive: {approved_cap}")
        eff_tp, tp_cleared = _resolve_tp_on_stop_tighten(ctx.req_env, co_ctx.effective_stop_px)
        min_notional, hard_ceiling = _compute_hard_notional_ceiling(ledger.active_sys_cfg, ledger.exposure.equity_usd)
        co_clamped, co_unclamped = False, None
        if co_ctx.co_filled_qty > Decimal(0) and ctx.entry_ref > 0.0:
            raw_notional = max(raw_notional, float(co_ctx.co_filled_qty) * ctx.entry_ref)
            if raw_notional > hard_ceiling:
                co_clamped, co_unclamped, raw_notional = True, raw_notional, hard_ceiling
                approved_cap, target_qty = co_ctx.co_filled_qty, co_ctx.co_filled_qty
        approved_notional = Decimal(f"{raw_notional:.2f}")
        prior_exp = float(ledger.exposure.symbol_exposure_usd.get(ctx.sym, 0.0) or 0.0)
        eff_zero = TradingPlanCompiler._is_zero_incremental_co(bundle, target_qty, prior_exp)
        if approved_notional < min_notional and not eff_zero:
            ledger.sizing_decisions[ctx.sym] = SizingDecisionRecord(Decimal(0), Decimal(0), approved_notional, Decimal("0.00"), "REJECTED_DUST_NOTIONAL", audit_sizing_trace(bundle.decision))
            return None
        approved_risk = TradingPlanCompiler._resolve_approved_risk_budget(
            bundle, approved_notional, ledger.exposure.equity_usd, target_qty=target_qty, prior_exp=prior_exp
        )
        return _SizedQuantities(
            target_qty, approved_cap, approved_notional, approved_risk,
            eff_zero, co_clamped, co_unclamped, eff_tp, tp_cleared,
        )

    def _record_locked_item(self, bundle: _ItemSizingBundle, sized: _SizedQuantities, ledger: _CompileLedgerState) -> None:
        ctx, co_ctx = bundle.ctx, bundle.co_ctx
        sized_env = PlanRiskEnvelope(side=ctx.req_env.side, target_qty=sized.target_qty, approved_qty_cap=sized.approved_qty_cap, target_notional_usd=sized.approved_notional, max_risk_budget_usd=sized.approved_risk_budget, initial_stop_price=co_ctx.effective_stop_px, take_profit_price=sized.effective_tp_px, collar=ctx.req_env.collar, valid_until=ctx.req_env.valid_until, daily_atr_14=ctx.req_env.daily_atr_14, execution_spec=ctx.req_env.execution_spec)
        prior_exp = float(ledger.exposure.symbol_exposure_usd.get(ctx.sym, 0.0) or 0.0)
        if not sized.zero_incremental_co:
            verify_assembled_envelope_against_decision(
                sized_env, bundle.decision, co_filled_qty=co_ctx.co_filled_qty, prior_exposure_usd=prior_exp
            )
        macro_reg = str(bundle.item.macro_regime or bundle.request.committee_attestation.macro_regime or "").strip()
        if not macro_reg:
            raise McpPlanLockRejectedError(f"Missing required macro_regime for {ctx.sym} in item or committee_attestation")
        trace = self._build_enriched_trace(bundle, sized, macro_reg)
        contract = self.make_plan_item_contract(symbol=ctx.sym, strategy_config=ctx.strat_cfg, risk_envelope=sized_env, plan_id=ledger.plan_uuid, sizing_trace=trace)
        if co_ctx.co_filled_qty > Decimal(0):
            contract = replace(contract, filled_qty=co_ctx.co_filled_qty)
        ledger.locked_items.append(contract)
        bc = bundle.decision.binding_constraint.value if bundle.decision.binding_constraint is not None else None
        ledger.sizing_decisions[ctx.sym] = SizingDecisionRecord(sized.target_qty, sized.approved_qty_cap, sized.approved_notional, sized.approved_risk_budget, bc, trace)
        from quant_kernel.contracts import norm_group

        inc_usd = max(0.0, float(sized.approved_notional) - prior_exp) if co_ctx.co_filled_qty > Decimal(0) else float(sized.approved_notional)
        ledger.committed_by_symbol[ctx.sym] = ledger.committed_by_symbol.get(ctx.sym, 0.0) + inc_usd
        sec_key = norm_group(ctx.sector)
        ledger.committed_by_sector[sec_key] = ledger.committed_by_sector.get(sec_key, 0.0) + inc_usd
        ledger.committed_by_venue["ALPACA"] = ledger.committed_by_venue.get("ALPACA", 0.0) + inc_usd
        if not sized.zero_incremental_co:
            ledger.new_risk_used_today += float(sized.approved_risk_budget)

    @staticmethod
    def _build_enriched_trace(bundle: _ItemSizingBundle, sized: _SizedQuantities, macro_reg: str) -> dict[str, object]:
        item, ctx, co_ctx = bundle.item, bundle.ctx, bundle.co_ctx
        trace: dict[str, object] = audit_sizing_trace(bundle.decision)
        trace.update({
            "sector": ctx.sector, "conviction": round(ctx.conviction, 4), "m_regime": round(ctx.eff_m_regime, 4), "macro_regime": macro_reg,
            "entry_reference_price": round(ctx.entry_ref, 4), "falsification_token": ctx.expected_token,
            "falsification_report": ctx.falsification_report.to_dict(),
            "backtest_metrics": dict(item.backtest_metrics) if item.backtest_metrics is not None else ctx.falsification_report.baseline_metrics.to_dict(),
            "synthesis_rationale": item.synthesis_rationale, "calibration_rationale": item.calibration_rationale, "red_team_rationale": item.red_team_rationale,
            "committee_attestation": dict(bundle.request.committee_attestation.raw_payload),
        })
        attach_sleeve_trace_fields(trace, item)
        if sized.tp_cleared:
            trace["take_profit_cleared_on_stop_tighten"] = True
        TradingPlanCompiler._attach_carry_over_trace(trace, co_ctx, bundle.decision, sized)
        if (atr := compute_trace_atr(ctx, co_ctx.effective_stop_px, float(ctx.strat_cfg.atr_stop_multiplier))) is not None:
            trace["atr"] = round(atr, 6)
        return trace

    @staticmethod
    def _attach_carry_over_trace(trace: dict[str, object], co_ctx: _CarryOverContext, decision: SizingDecision, sized: _SizedQuantities) -> None:
        if sized.zero_incremental_co:
            trace.update({"pyramid_enabled": False, "carry_over_zero_incremental": True})
            if decision.reject_reason:
                trace["carry_over_headroom_reject_reason"] = str(decision.reject_reason)
        if sized.co_notional_clamped and sized.co_unclamped_notional is not None:
            trace.update({"carry_over_notional_clamped": True, "carry_over_unclamped_notional_usd": round(sized.co_unclamped_notional, 2), "pyramid_enabled": False})
        attach_co_match_trace(trace, co_ctx.matched_co, co_ctx.co_dec_status)

    def make_plan_item_contract(
        self,
        *,
        symbol: str,
        strategy_config: ArchetypeStrategyConfig,
        risk_envelope: PlanRiskEnvelope,
        plan_id: UUID | None = None,
        sizing_trace: Mapping[str, object] | None = None,
    ) -> PlanItemContract:
        """Construct a `PlanItemContract` for backtest, falsification, or plan lock."""
        venue = strategy_config.instrument_id.split(".", 1)[1].strip().upper() if "." in strategy_config.instrument_id else self._venue_name
        return PlanItemContract(
            item_id=uuid.uuid4(), plan_id=plan_id or uuid.uuid4(), symbol=symbol, venue=venue, broker="alpaca",
            asset_class="US_EQUITY", strategy_id=f"{strategy_config.archetype_id.value}-{symbol[:8]}",
            strategy_config=strategy_config, risk_envelope=risk_envelope, sizing_trace=dict(sizing_trace) if sizing_trace else {"source": "nautilus_mcp"},
            daily_atr_14=risk_envelope.daily_atr_14, execution_spec=risk_envelope.execution_spec,
        )

    @staticmethod
    def _resolve_zero_item_reason(att: CommitteeAttestationInput, all_vetoed: bool, all_scaled_to_zero: bool) -> str | None:
        fallback = "ALL_CANDIDATES_VETOED" if (all_vetoed or all_scaled_to_zero) else ""
        return str(att.zero_item_reason_code or fallback).strip() or None

    def _sync_and_persist_plan(self, request: CompileAndLockPlanRequest, ledger: _CompileLedgerState, all_vetoed: bool, all_scaled_to_zero: bool) -> CompiledTradingPlanResult:
        att = request.committee_attestation
        co_list = [dict(d) for d in att.carry_over_decisions]
        zero_code = self._resolve_zero_item_reason(att, all_vetoed, all_scaled_to_zero)
        sub_syms = collect_subscription_symbols([item.symbol for item in ledger.locked_items], ledger.exposure, co_list)
        sip_subs = sync_plan_sip_feeder_or_abort(self._deps.sip_feeder_client, self._dsn, ledger.plan_uuid, sub_syms)
        equity_dec, mkt, plan_uuid = Decimal(f"{ledger.exposure.equity_usd:.2f}"), str(request.market or "US_EQUITY").strip().upper(), ledger.plan_uuid
        if self._dsn is not None:
            plan_uuid = PlanContractRepository(dsn=self._dsn).create_and_lock_trading_plan(
                trading_date=request.plan_date, items=list(ledger.locked_items), total_equity_usd=equity_dec,
                market=mkt, summary=att.portfolio_chair_decision or "LOCKED", plan_id=plan_uuid,
                actor="nautilus_mcp:epistemic_committee", carry_over_decisions=co_list, zero_item_reason_code=zero_code,
            )
        rejection_rate = compute_and_emit_price_bias_rate(
            rejected_whole_share_count=ledger.whole_share_rejected_items,
            total_attempted_count=ledger.total_attempted_items,
        )
        return CompiledTradingPlanResult(
            status="LOCKED", plan_status="LOCKED_NO_TRADE" if not ledger.locked_items else "LOCKED",
            all_candidates_vetoed=all_vetoed, zero_item_reason_code=zero_code, carry_over_decisions=tuple(co_list),
            sip_feeder_subscriptions=sip_subs, plan_id=plan_uuid, market=mkt, trading_date=request.plan_date,
            capital_basis_usd=equity_dec, locked_items=tuple(ledger.locked_items), sizing_decisions=ledger.sizing_decisions,
            committee_attestation=dict(att.raw_payload),
            price_bias_lot_rejection_rate=rejection_rate,
        )
