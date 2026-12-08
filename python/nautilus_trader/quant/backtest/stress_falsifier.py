"""4-experiment counterfactual stress falsifier (`2x` friction, `+1 bar` delay, tail gap shock, limit collar) (`W2-09`)."""

from __future__ import annotations

import math
import statistics
from datetime import date
from typing import Sequence

from nautilus_trader.model import Bar
from nautilus_trader.model import OrderStatus
from nautilus_trader.quant.backtest.bar_utils import ny_date_from_ts_ns
from nautilus_trader.quant.backtest.bar_utils import parse_money_float
from nautilus_trader.quant.backtest.bar_utils import resolve_trading_date_from_bars
from nautilus_trader.quant.backtest.bar_utils import sort_bars_deterministic
from nautilus_trader.quant.backtest.conditional_swing import ConditionalSwingWindowEvaluator
from nautilus_trader.quant.backtest.conditional_swing import resolve_verified_alpha_expectancy_pct
from nautilus_trader.quant.backtest.gap_shock import LimitCollarMissedFillEvaluator
from nautilus_trader.quant.backtest.gap_shock import TailAdverseGapInjector
from nautilus_trader.quant.backtest.requests import BacktestBarInputs
from nautilus_trader.quant.backtest.requests import BacktestConfigurationError
from nautilus_trader.quant.backtest.requests import BacktestFrictionOverrides
from nautilus_trader.quant.backtest.requests import BacktestRunRequest
from nautilus_trader.quant.backtest.requests import HistoricalDataLoadRequest
from nautilus_trader.quant.backtest.requests import IsomorphicBacktestMetrics
from nautilus_trader.quant.backtest.requests import StressExperimentResult
from nautilus_trader.quant.backtest.requests import StressFalsificationReport
from nautilus_trader.quant.backtest.requests import StressFalsificationRequest
from nautilus_trader.quant.backtest.requests import StressFalsifierConfig
from nautilus_trader.quant.backtest.runner import IsomorphicBacktestRunner
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId


def _order_fill_ts_ns(ord_obj: object) -> int:
    ts_last = int(getattr(ord_obj, "ts_last", 0) or 0)
    return ts_last if ts_last > 0 else int(getattr(ord_obj, "ts_init", 0) or 0)


def _filled_entry_qty_px(ord_obj: object, primary_inst: str) -> tuple[float, float, int] | None:
    if bool(getattr(ord_obj, "is_reduce_only", False)) or str(getattr(ord_obj, "instrument_id", "")) != primary_inst:
        return None
    fqty = parse_money_float(getattr(ord_obj, "filled_qty", 0))
    if getattr(ord_obj, "status", None) != OrderStatus.FILLED and fqty <= 0.0:
        return None
    qty_f = fqty if fqty > 0.0 else parse_money_float(getattr(ord_obj, "quantity", 0))
    avg_attr = getattr(ord_obj, "avg_px", None)
    px_f = parse_money_float(avg_attr if avg_attr is not None else getattr(ord_obj, "price", 0))
    if qty_f <= 0.0 or px_f <= 0.0:
        return None
    return qty_f, px_f, _order_fill_ts_ns(ord_obj)


def _extract_session_entry_prices(orders: Sequence[object], primary_inst: str) -> tuple[dict[date, float], float]:
    per_sess_notional: dict[date, float] = {}
    per_sess_qty: dict[date, float] = {}
    total_notional = total_qty = 0.0
    for ord_obj in orders:
        if (parsed := _filled_entry_qty_px(ord_obj, primary_inst)) is None:
            continue
        qty_f, px_f, ts_ns = parsed
        total_notional += qty_f * px_f
        total_qty += qty_f
        if ts_ns > 100_000_000_000_000_000:
            sess_d = ny_date_from_ts_ns(ts_ns)
            per_sess_notional[sess_d] = per_sess_notional.get(sess_d, 0.0) + (qty_f * px_f)
            per_sess_qty[sess_d] = per_sess_qty.get(sess_d, 0.0) + qty_f
    by_sess = {d: per_sess_notional[d] / per_sess_qty[d] for d in per_sess_notional if per_sess_qty.get(d, 0.0) > 0.0}
    return by_sess, (total_notional / total_qty) if total_qty > 0.0 else 0.0


def _compute_adverse_delay_drag_pct(
    baseline_orders: Sequence[object], delay_orders: Sequence[object], primary_inst: str, side: PlanSide,
) -> tuple[float, float, int]:
    base_by_sess, _ = _extract_session_entry_prices(baseline_orders, primary_inst)
    delay_by_sess, _ = _extract_session_entry_prices(delay_orders, primary_inst)
    matched = sorted(set(base_by_sess.keys()) & set(delay_by_sess.keys())) if base_by_sess else []
    if not matched:
        return float("inf"), 1.0, 0
    drags: list[float] = []
    for d in matched:
        b_px, d_px = base_by_sess[d], delay_by_sess[d]
        if b_px > 0.0 and d_px > 0.0:
            raw_drag = ((d_px - b_px) / b_px) if side == PlanSide.LONG else ((b_px - d_px) / b_px)
            drags.append(max(0.0, raw_drag))
    if not drags:
        return float("inf"), 1.0, 0
    return float(statistics.fmean(drags)), max(0.0, 1.0 - (float(len(drags)) / float(len(base_by_sess)))), len(drags)


def _is_valid_edge(edge: float | None) -> bool:
    return edge is not None and math.isfinite(edge) and edge > 0.0


def _evaluate_alpha_swing_friction(
    friction_metrics: IsomorphicBacktestMetrics, max_budget: float, eff_alpha_edge: float | None,
) -> StressExperimentResult:
    total_2x = max(0.0, float(friction_metrics.total_commissions_usd)) + max(0.0, float(friction_metrics.estimated_slippage_cost_usd))
    traded_notional = float(friction_metrics.turnover_ratio) * float(friction_metrics.starting_capital_usd)
    rt_2x_pct = ((2.0 * total_2x) / traded_notional) if traded_notional > 0.0 else float("inf")
    if not _is_valid_edge(eff_alpha_edge):
        return StressExperimentResult(
            "double_friction_stress", False, friction_metrics, "verified_alpha_expectancy_pct > 0",
            rt_2x_pct, "FAILED 2x friction stress: missing or non-positive verified_alpha_expectancy_pct for ALPHA_SWING_EXECUTION",
        )
    edge_val = float(eff_alpha_edge)  # type: ignore[arg-type]
    passed = friction_metrics.filled_orders > 0 and traded_notional > 0.0 and math.isfinite(rt_2x_pct) and rt_2x_pct < edge_val and total_2x <= max_budget
    edge_bps = edge_val * 10_000.0
    drag_bps = rt_2x_pct * 10_000.0 if math.isfinite(rt_2x_pct) else float("inf")
    desc = f"filled_orders > 0 and round_trip_2x_friction_bps < verified_alpha_edge ({edge_bps:.1f} bps) and total_2x_friction_usd <= {max_budget:.2f}"
    tag = "ALPHA_SWING 2x friction" if passed else "FAILED ALPHA_SWING 2x friction stress:"
    return StressExperimentResult(
        "double_friction_stress", passed, friction_metrics, desc, rt_2x_pct,
        f"{tag} drag={drag_bps:.1f} bps vs verified edge={edge_bps:.1f} bps, total_2x_friction=${total_2x:.2f} (filled_orders={friction_metrics.filled_orders}, max_budget={max_budget:.2f})",
    )


def _evaluate_standard_friction(
    baseline: IsomorphicBacktestMetrics, friction_metrics: IsomorphicBacktestMetrics, max_budget: float,
) -> StressExperimentResult:
    passed = baseline.net_pnl_usd > 0.0 and friction_metrics.filled_orders > 0 and friction_metrics.net_pnl_usd > 0.0
    reason = (
        f"2x friction net_pnl_usd={friction_metrics.net_pnl_usd:.2f} within risk envelope (max_budget={max_budget:.2f})"
        if passed
        else f"FAILED 2x friction stress: net_pnl_usd={friction_metrics.net_pnl_usd:.2f} (filled_orders={friction_metrics.filled_orders}, max_budget={max_budget:.2f})"
    )
    return StressExperimentResult("double_friction_stress", passed, friction_metrics, "net_pnl_usd > 0.0 under 2x fees + 2x slippage", friction_metrics.net_pnl_usd, reason)


def _evaluate_alpha_swing_delay(
    delay_metrics: IsomorphicBacktestMetrics, orders_pair: tuple[Sequence[object], Sequence[object]], plan_item: PlanItemContract,
    limits: tuple[float, float, float | None],
) -> StressExperimentResult:
    max_budget, max_missed_rate, eff_alpha_edge = limits
    has_edge = _is_valid_edge(eff_alpha_edge)
    adverse_drag, miss_rate, matched = _compute_adverse_delay_drag_pct(
        orders_pair[0], orders_pair[1], plan_item.strategy_config.instrument_id, plan_item.risk_envelope.side,
    )
    single_ok = abs(min(0.0, delay_metrics.max_single_trade_loss_usd)) <= max_budget
    ret_ok = matched > 0 and miss_rate <= max_missed_rate + 1e-9
    edge_val = float(eff_alpha_edge) if has_edge else 0.0
    passed = has_edge and delay_metrics.filled_orders > 0 and single_ok and ret_ok and math.isfinite(adverse_drag) and adverse_drag < edge_val
    edge_bps = edge_val * 10_000.0
    delay_bps = adverse_drag * 10_000.0 if math.isfinite(adverse_drag) else float("inf")
    desc = f"matched_sessions > 0 and delayed_miss_rate <= {max_missed_rate:.2f} and |max_single_trade_loss_usd| <= {max_budget:.2f} and adverse_delay_drag_bps < {edge_bps:.1f} bps"
    tag = "ALPHA_SWING +1 bar delay" if passed else "FAILED ALPHA_SWING +1 bar signal delay stress:"
    return StressExperimentResult(
        "plus_one_bar_delay_stress", passed, delay_metrics, desc, adverse_drag,
        f"{tag} delay_drag={delay_bps:.1f} bps vs edge={edge_bps:.1f} bps, matched={matched}, miss_rate={miss_rate:.2%}, filled={delay_metrics.filled_orders}",
    )


def _evaluate_standard_delay(delay_metrics: IsomorphicBacktestMetrics, max_budget: float) -> StressExperimentResult:
    passed = delay_metrics.filled_orders > 0 and delay_metrics.net_pnl_usd >= -max_budget and abs(min(0.0, delay_metrics.max_single_trade_loss_usd)) <= max_budget
    reason = (
        f"+1 bar delay net_pnl_usd={delay_metrics.net_pnl_usd:.2f} within budget"
        if passed
        else f"FAILED +1 bar signal delay stress: net_pnl_usd={delay_metrics.net_pnl_usd:.2f}, max_single_trade_loss_usd={delay_metrics.max_single_trade_loss_usd:.2f}"
    )
    desc = f"filled_orders > 0 and net_pnl_usd >= {-max_budget:.2f} and |max_single_trade_loss_usd| <= {max_budget:.2f}"
    return StressExperimentResult("plus_one_bar_delay_stress", passed, delay_metrics, desc, delay_metrics.net_pnl_usd, reason)


def _evaluate_gap_shock_result(gap_metrics: IsomorphicBacktestMetrics, is_alpha_swing: bool, max_budget: float) -> StressExperimentResult:
    worst_single = abs(min(0.0, gap_metrics.max_single_trade_loss_usd))
    worst_loss = worst_single if (is_alpha_swing and gap_metrics.total_positions > 1) else max(worst_single, abs(min(0.0, gap_metrics.net_pnl_usd)))
    passed = gap_metrics.filled_orders > 0 and worst_loss <= max_budget
    reason = (
        f"Tail gap shock worst loss ${worst_loss:.2f} <= max_risk_budget_usd ${max_budget:.2f}"
        if passed
        else f"FAILED tail gap shock stress: worst loss ${worst_loss:.2f} exceeds max_risk_budget_usd ${max_budget:.2f}"
    )
    return StressExperimentResult("tail_gap_shock_stress", passed, gap_metrics, f"max_loss_usd <= max_risk_budget_usd ({max_budget:.2f} USD)", worst_loss, reason)


class StressFalsifier:
    """Counterfactual stress falsifier executing 4 mandatory experiments in `BacktestEngine`."""

    def __init__(self, runner: IsomorphicBacktestRunner, config: StressFalsifierConfig | None = None) -> None:
        self._runner = runner
        self._config = config or StressFalsifierConfig()
        self._gap_injector = TailAdverseGapInjector(self._config)
        self._collar_eval = LimitCollarMissedFillEvaluator(self._config.max_missed_fill_rate)
        self._cond_eval = ConditionalSwingWindowEvaluator(self._runner, self._config)

    @property
    def config(self) -> StressFalsifierConfig:
        """Return immutable falsifier thresholds."""
        return self._config

    def _build_run_req(
        self, plan_item: PlanItemContract, bar_list: Sequence[Bar], request: StressFalsificationRequest,
        resolved_date: date, friction: BacktestFrictionOverrides,
    ) -> BacktestRunRequest:
        inp = request.inputs
        return BacktestRunRequest(
            plan_item=plan_item,
            inputs=BacktestBarInputs(
                bars=bar_list, raw_bars=inp.raw_bars, raw_low_by_ts_ns=inp.raw_low_by_ts_ns,
                raw_high_by_ts_ns=inp.raw_high_by_ts_ns, equities=inp.equities,
            ),
            submission_mode=request.submission_mode, stop_policy=request.stop_policy,
            friction=friction, trading_date=resolved_date, effective_trials=request.effective_trials,
        )

    def _resolve_horizon_inputs(self, request: StressFalsificationRequest, plan_item: PlanItemContract) -> tuple[list[Bar], StressFalsificationRequest]:
        if request.inputs.bars is not None:
            return sort_bars_deterministic(request.inputs.bars), request
        bundle = self._runner.load_historical_data(HistoricalDataLoadRequest(plan_item=plan_item))
        updated_inp = BacktestBarInputs(
            bars=bundle.bars, raw_bars=request.inputs.raw_bars, raw_low_by_ts_ns=request.inputs.raw_low_by_ts_ns,
            raw_high_by_ts_ns=request.inputs.raw_high_by_ts_ns, equities=bundle.equities,
        )
        return sort_bars_deterministic(bundle.bars), StressFalsificationRequest(
            plan_item=plan_item, inputs=updated_inp, submission_mode=request.submission_mode,
            stop_policy=request.stop_policy, effective_trials=request.effective_trials,
            verified_alpha_expectancy_pct=request.verified_alpha_expectancy_pct,
        )

    def run_falsification(self, request: StressFalsificationRequest) -> StressFalsificationReport:
        """Run baseline + 4 counterfactual stress experiments in `BacktestEngine`."""
        if request.conditional_windows is not None:
            return self._cond_eval.evaluate(request)
        if request.plan_item is None:
            raise BacktestConfigurationError("StressFalsificationRequest.plan_item is required for full-horizon falsification")
        plan_item = request.plan_item
        max_budget = float(plan_item.risk_envelope.max_risk_budget_usd)
        if not math.isfinite(max_budget) or max_budget <= 0.0:
            raise BacktestConfigurationError(f"max_risk_budget_usd must be finite and > 0, got {max_budget}")

        bar_list, eff_req = self._resolve_horizon_inputs(request, plan_item)
        is_swing = plan_item.strategy_config.archetype_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION
        eff_edge = resolve_verified_alpha_expectancy_pct(plan_item, request.verified_alpha_expectancy_pct)
        resolved_date = resolve_trading_date_from_bars(bar_list)

        baseline = self._runner.run_backtest(self._build_run_req(plan_item, bar_list, eff_req, resolved_date, BacktestFrictionOverrides()))
        base_art = self._runner.last_run_artifacts
        fric_ovr = BacktestFrictionOverrides(fee_multiplier=self._config.friction_multiplier, slippage_multiplier=self._config.friction_multiplier)
        fric_m = self._runner.run_backtest(self._build_run_req(plan_item, bar_list, eff_req, resolved_date, fric_ovr))
        fric_res = _evaluate_alpha_swing_friction(fric_m, max_budget, eff_edge) if is_swing else _evaluate_standard_friction(baseline, fric_m, max_budget)

        delay_m = self._runner.run_backtest(self._build_run_req(plan_item, bar_list, eff_req, resolved_date, BacktestFrictionOverrides(execution_delay_bars=1)))
        delay_orders = self._runner.last_run_artifacts.orders
        delay_res = (
            _evaluate_alpha_swing_delay(delay_m, (base_art.orders, delay_orders), plan_item, (max_budget, self._config.max_missed_fill_rate, eff_edge))
            if is_swing
            else _evaluate_standard_delay(delay_m, max_budget)
        )

        shocked_bars = self._gap_injector.inject(bar_list, plan_item, baseline_first_entry=base_art.first_entry_fill)
        gap_m = self._runner.run_backtest(self._build_run_req(plan_item, shocked_bars, eff_req, resolved_date, BacktestFrictionOverrides()))
        gap_res = _evaluate_gap_shock_result(gap_m, is_swing, max_budget)
        collar_res = (
            self._collar_eval.evaluate_alpha_swing(plan_item, bar_list, baseline, base_art.orders)
            if is_swing
            else self._collar_eval.evaluate_standard(plan_item, bar_list, baseline, base_art.trade_cycles, base_art.orders)
        )
        failures = tuple(r.reason for r in (fric_res, delay_res, gap_res, collar_res) if not r.passed)
        return StressFalsificationReport(
            symbol=plan_item.symbol, archetype_id=plan_item.strategy_config.archetype_id.value, passed=(not failures),
            baseline_metrics=baseline, double_friction_result=fric_res, signal_delay_result=delay_res,
            tail_gap_shock_result=gap_res, limit_collar_missed_fill_result=collar_res, failure_reasons=failures,
        )
