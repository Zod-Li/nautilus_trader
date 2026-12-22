"""TargetPortfolioPlan Phase-B buy materializer and sleeve trace serializer for `TradingPlanCompiler`."""

from __future__ import annotations

import math
import uuid
from collections.abc import Sequence
from decimal import ROUND_DOWN
from decimal import Decimal
from typing import Protocol
from uuid import UUID

from quant_kernel.contracts import EntryExecutionKind
from quant_kernel.contracts import PortfolioConstructRequest
from quant_kernel.contracts import RankBufferRebalancePolicy
from quant_kernel.contracts import RebalanceBuyOrder
from quant_kernel.contracts import SparseEventCohortPolicy
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StrategyMechanismSpec
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import SymbolAlphaInput
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import TargetPortfolioPlan
from quant_kernel.contracts import buy_per_share_risk_usd
from quant_kernel.contracts import norm_group

from nautilus_trader.quant.contracts.models import ArchetypeStrategyConfig
from nautilus_trader.quant.contracts.models import ExecAlgorithm
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import MarketableLimitCollar
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import TriggerPolicy
from nautilus_trader.quant.contracts.models import compute_intraday_entry_valid_until
from nautilus_trader.quant.contracts.models import quantize_price_rule_612
from nautilus_trader.quant.mcp.mcp_models import CompileAndLockPlanRequest
from nautilus_trader.quant.mcp.mcp_models import SizingDecisionRecord
from nautilus_trader.quant.mcp.mcp_models import ValidatedCandidateInput
from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError


class TargetBookLedgerTarget(Protocol):
    """Minimal mutable ledger surface updated when materializing `target_book_plan.phase_b_buys`."""

    active_sys_cfg: SystemConfig
    plan_uuid: UUID
    committed_by_symbol: dict[str, float]
    committed_by_sector: dict[str, float]
    committed_by_venue: dict[str, float]
    new_risk_used_today: float
    locked_items: list[PlanItemContract]
    sizing_decisions: dict[str, SizingDecisionRecord]


_ENTRY_KIND_TO_EXEC_SPEC: dict[EntryExecutionKind, tuple[TriggerPolicy, ExecAlgorithm]] = {
    EntryExecutionKind.OPENING_WINDOW_COLLARED_TWAP: (
        TriggerPolicy.FIRST_WINDOW_IMMEDIATE,
        ExecAlgorithm.COLLARED_TWAP,
    ),
    EntryExecutionKind.SPREAD_ADAPTIVE_AVWAP_TWAP: (
        TriggerPolicy.INTRADAY_AVWAP_PULLBACK,
        ExecAlgorithm.COLLARED_TWAP,
    ),
    EntryExecutionKind.PASSIVE_TOUCH_COLLARED_LIMIT: (
        TriggerPolicy.FIRST_WINDOW_IMMEDIATE,
        ExecAlgorithm.DIRECT_COLLARED_LIMIT,
    ),
}


def attach_sleeve_trace_fields(
    trace: dict[str, object],
    item: ValidatedCandidateInput,
) -> None:
    """Write all 7 optional LRC-C sleeve/Tier-3 fields into `sizing_trace` using `_live_spine_sleeve_wiring` exact keys."""
    if item.sleeve_id is not None:
        trace["sleeve_id"] = item.sleeve_id.value
    if item.exit_kind is not None:
        trace["exit_kind"] = item.exit_kind.value
    if item.holding_horizon_sessions is not None:
        trace["holding_horizon_sessions"] = int(item.holding_horizon_sessions)
    if item.adverse_drop_floor_price is not None:
        trace["adverse_drop_floor_price"] = str(item.adverse_drop_floor_price)
    if item.phase_b_release_rank is not None:
        trace["phase_b_release_rank"] = int(item.phase_b_release_rank)
    if item.worst_limit_price is not None:
        trace["worst_limit_price"] = str(item.worst_limit_price)
    if item.factor_linkage:
        trace["factor_linkage"] = [
            {"factor_id": fl.factor_id, "share": float(fl.share)}
            for fl in item.factor_linkage
        ]


def _extract_policy_params(mech: StrategyMechanismSpec) -> tuple[int, Decimal, Decimal, Decimal]:
    pol = mech.rebalance_policy
    if isinstance(pol, RankBufferRebalancePolicy):
        horizon = max(1, int(pol.max_holding_sessions))
        atr_mult = max(Decimal("0.5"), Decimal(str(pol.disaster_stop_atr_mult)))
        entry_q = min(Decimal("0.999"), max(Decimal("0.50"), Decimal(str(pol.entry_top_quantile))))
        exit_q = min(entry_q - Decimal("0.001"), max(Decimal("0.001"), Decimal(str(pol.hard_exit_quantile))))
        return horizon, atr_mult, entry_q, exit_q
    if isinstance(pol, SparseEventCohortPolicy):
        horizon = max(1, int(pol.holding_horizon_sessions))
        atr_mult = max(Decimal("0.5"), Decimal(str(pol.chandelier_atr_mult)))
        return horizon, atr_mult, Decimal("0.80"), Decimal("0.35")
    return 20, Decimal("3.0"), Decimal("0.80"), Decimal("0.35")


def _build_factor_linkage_payload(plan: TargetPortfolioPlan, mech: StrategyMechanismSpec) -> list[dict[str, object]]:
    factors = [str(f).strip() for f in mech.bound_factor_ids if str(f).strip()]
    if not factors:
        return [{"factor_id": plan.blueprint_id, "share": 1.0}]
    share = round(1.0 / float(len(factors)), 6)
    return [{"factor_id": fid, "share": share} for fid in factors]


def _validate_target_buy_fields(buy: RebalanceBuyOrder) -> None:
    if buy.target_whole_shares <= 0:
        raise McpPlanLockRejectedError(f"target_book_plan buy {buy.symbol} has non-positive shares: {buy.target_whole_shares}")
    for name, val in (
        ("worst_limit_price", buy.worst_limit_price),
        ("adverse_drop_floor_price", buy.adverse_drop_floor_price),
        ("disaster_stop_price", buy.disaster_stop_price),
    ):
        if not math.isfinite(float(val)) or float(val) <= 0.0:
            raise McpPlanLockRejectedError(f"target_book_plan buy {buy.symbol} invalid {name}: {val!r}")
    if buy.phase_b_release_rank < 1:
        raise McpPlanLockRejectedError(f"target_book_plan buy {buy.symbol} invalid phase_b_release_rank: {buy.phase_b_release_rank}")


def _build_buy_strategy_and_exec_spec(
    sym: str,
    venue_name: str,
    plan: TargetPortfolioPlan,
    mech: StrategyMechanismSpec,
) -> tuple[ArchetypeStrategyConfig, ExecutionSpec, int]:
    bar_tf = "15m" if plan.sleeve_id is StrategySleeveId.INTRADAY_MICROSTRUCTURE_15M else "1d"
    horizon, atr_mult, entry_q, exit_q = _extract_policy_params(mech)
    slow_win = max(3, min(500, horizon))
    fast_win = min(max(2, int(mech.entry_ttl_bars)), slow_win - 1)
    lookback = max(26, slow_win)
    strat_cfg = ArchetypeStrategyConfig(
        archetype_id=StrategyArchetypeId.COMPOSABLE_SLEEVE,
        instrument_id=f"{sym}.{venue_name}",
        bar_timeframe=bar_tf,
        lookback_window=lookback,
        fast_window=fast_win,
        slow_window=slow_win,
        entry_quantile_threshold=entry_q,
        exit_quantile_threshold=exit_q,
        atr_stop_multiplier=atr_mult,
    )
    trig, algo = _ENTRY_KIND_TO_EXEC_SPEC.get(
        mech.entry_kind,
        (TriggerPolicy.FIRST_WINDOW_IMMEDIATE, ExecAlgorithm.COLLARED_TWAP),
    )
    exec_spec = ExecutionSpec(trigger_policy=trig, exec_algorithm=algo, bar_timeframe=bar_tf)
    return strat_cfg, exec_spec, horizon


def _build_buy_envelope(
    buy: RebalanceBuyOrder,
    sig: SymbolAlphaInput,
    request: CompileAndLockPlanRequest,
    exec_spec: ExecutionSpec,
    active_sys_cfg: SystemConfig,
) -> tuple[PlanRiskEnvelope, float, float]:
    assert request.portfolio_construct_request is not None
    mech = request.portfolio_construct_request.mechanism
    qty_dec = Decimal(str(buy.target_whole_shares))
    ref_px = max(float(buy.worst_limit_price), float(sig.ref_close_price))
    notional_f = float(buy.target_whole_shares) * ref_px
    notional_dec = max(Decimal("0.01"), Decimal(f"{notional_f:.2f}"))
    stop_dec = quantize_price_rule_612(Decimal(str(buy.disaster_stop_price)), side=PlanSide.LONG)
    r_eff = max(
        0.0,
        buy_per_share_risk_usd(
            sig.ref_close_price,
            buy.worst_limit_price,
            buy.disaster_stop_price,
            sig.gap_overshoot_q90_per_share,
        ),
    )
    risk_usd_f = float(buy.target_whole_shares) * r_eff
    raw_risk_dec = Decimal(str(risk_usd_f)).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    if raw_risk_dec <= Decimal("0.00"):
        fallback_dist = max(Decimal("0.01"), Decimal(str(ref_px)) - stop_dec)
        raw_risk_dec = max(Decimal("0.01"), (qty_dec * fallback_dist).quantize(Decimal("0.01"), rounding=ROUND_DOWN))
    risk_budget_dec = min(notional_dec, raw_risk_dec)
    collar = MarketableLimitCollar(
        limit_collar_pct=Decimal(str(active_sys_cfg.execution.limit_collar_pct)),
        limit_collar_atr=Decimal(str(mech.limit_collar_atr)),
    )
    valid_until = compute_intraday_entry_valid_until(
        trading_date=request.plan_date,
        bar_timeframe=exec_spec.bar_timeframe,
        entry_ttl_bars=max(1, int(mech.entry_ttl_bars)),
    )
    daily_atr = Decimal(str(sig.daily_atr_14)) if sig.daily_atr_14 > 0.0 else None
    env = PlanRiskEnvelope(
        side=PlanSide.LONG,
        target_qty=qty_dec,
        approved_qty_cap=qty_dec,
        target_notional_usd=notional_dec,
        max_risk_budget_usd=risk_budget_dec,
        initial_stop_price=stop_dec,
        take_profit_price=None,
        collar=collar,
        valid_until=valid_until,
        daily_atr_14=daily_atr,
        execution_spec=exec_spec,
    )
    return env, notional_f, risk_usd_f


def _build_target_buy_trace(
    buy: RebalanceBuyOrder,
    sig: SymbolAlphaInput,
    horizon: int,
    request: CompileAndLockPlanRequest,
) -> dict[str, object]:
    plan = request.target_book_plan
    construct_req = request.portfolio_construct_request
    assert plan is not None and construct_req is not None
    mech = construct_req.mechanism
    trace: dict[str, object] = {
        "source": "target_book_plan",
        "blueprint_id": plan.blueprint_id,
        "sleeve_id": plan.sleeve_id.value,
        "exit_kind": mech.exit_kind.value,
        "holding_horizon_sessions": int(horizon),
        "adverse_drop_floor_price": str(Decimal(str(buy.adverse_drop_floor_price))),
        "phase_b_release_rank": int(buy.phase_b_release_rank),
        "worst_limit_price": str(Decimal(str(buy.worst_limit_price))),
        "factor_linkage": _build_factor_linkage_payload(plan, mech),
        "sector": sig.gics_sector,
        "entry_reference_price": round(float(sig.ref_close_price), 4),
        "expected_alpha_quantile": round(float(buy.expected_alpha_quantile), 6),
        "macro_regime": str(request.committee_attestation.macro_regime or "").strip(),
        "committee_attestation": dict(request.committee_attestation.raw_payload),
    }
    if sig.daily_atr_14 > 0.0:
        trace["atr"] = round(float(sig.daily_atr_14), 6)
    return trace


def _materialize_single_buy(
    buy: RebalanceBuyOrder,
    sig: SymbolAlphaInput,
    request: CompileAndLockPlanRequest,
    ledger: TargetBookLedgerTarget,
    venue_name: str,
) -> None:
    plan = request.target_book_plan
    construct_req = request.portfolio_construct_request
    assert plan is not None and construct_req is not None
    _validate_target_buy_fields(buy)
    sym = buy.symbol.strip().upper()
    mech = construct_req.mechanism
    strat_cfg, exec_spec, horizon = _build_buy_strategy_and_exec_spec(sym, venue_name, plan, mech)
    risk_env, notional_f, risk_usd_f = _build_buy_envelope(
        buy, sig, request, exec_spec, ledger.active_sys_cfg
    )
    trace = _build_target_buy_trace(buy, sig, horizon, request)
    contract = PlanItemContract(
        item_id=uuid.uuid4(),
        plan_id=ledger.plan_uuid,
        symbol=sym,
        venue=venue_name,
        broker="alpaca",
        asset_class="US_EQUITY",
        strategy_id=f"{plan.sleeve_id.value}-{sym[:8]}",
        strategy_config=strat_cfg,
        risk_envelope=risk_env,
        sizing_trace=trace,
        daily_atr_14=risk_env.daily_atr_14,
        execution_spec=risk_env.execution_spec,
    )
    ledger.locked_items.append(contract)
    ledger.sizing_decisions[sym] = SizingDecisionRecord(
        target_qty=risk_env.target_qty,
        approved_qty_cap=risk_env.approved_qty_cap,
        target_notional_usd=risk_env.target_notional_usd,
        max_risk_budget_usd=risk_env.max_risk_budget_usd,
        binding_constraint=None,
        sizing_trace=trace,
    )
    sec = norm_group(sig.gics_sector)
    ledger.committed_by_symbol[sym] = ledger.committed_by_symbol.get(sym, 0.0) + notional_f
    ledger.committed_by_sector[sec] = ledger.committed_by_sector.get(sec, 0.0) + notional_f
    ledger.committed_by_venue["ALPACA"] = ledger.committed_by_venue.get("ALPACA", 0.0) + notional_f
    ledger.new_risk_used_today += risk_usd_f


def _resolve_buy_signal(
    buy: RebalanceBuyOrder,
    item_syms: set[str],
    seen_buys: set[str],
    sig_by_sym: dict[str, SymbolAlphaInput],
) -> SymbolAlphaInput:
    sym = buy.symbol.strip().upper()
    if sym in item_syms:
        raise McpPlanLockRejectedError(f"Duplicate symbol {sym} present in both target_book_plan and validated_items")
    if sym in seen_buys:
        raise McpPlanLockRejectedError(f"Duplicate symbol {sym} inside target_book_plan.phase_b_buys")
    seen_buys.add(sym)
    sig = sig_by_sym.get(sym)
    if sig is None:
        raise McpPlanLockRejectedError(
            f"target_book_plan buy symbol {sym} missing from portfolio_construct_request.universe_signals"
        )
    return sig


def materialize_target_book_buys(
    request: CompileAndLockPlanRequest,
    items_to_compile: Sequence[ValidatedCandidateInput],
    ledger: TargetBookLedgerTarget,
    *,
    venue_name: str = "ALPACA",
) -> int:
    """Fail-closed materialize every `target_book_plan.phase_b_buy` into `PlanItemContract` + ledger headroom."""
    plan: TargetPortfolioPlan | None = request.target_book_plan
    construct_req: PortfolioConstructRequest | None = request.portfolio_construct_request
    if (plan is None) != (construct_req is None):
        raise McpPlanLockRejectedError("target_book_plan and portfolio_construct_request must both be present")
    if plan is None or construct_req is None or not plan.phase_b_buys:
        return 0
    item_syms = {str(it.symbol or "").strip().upper() for it in items_to_compile}
    sig_by_sym = {s.symbol.strip().upper(): s for s in construct_req.universe_signals}
    seen_buys: set[str] = set()
    for buy in plan.phase_b_buys:
        sig = _resolve_buy_signal(buy, item_syms, seen_buys, sig_by_sym)
        _materialize_single_buy(buy, sig, request, ledger, venue_name)
    return len(seen_buys)


__all__ = [
    "TargetBookLedgerTarget",
    "attach_sleeve_trace_fields",
    "materialize_target_book_buys",
]
