"""Conditional Top-K swing event window falsification evaluator (`W2-09`)."""

from __future__ import annotations

import math
import statistics
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Mapping
from typing import Sequence

from nautilus_trader.model import Bar
from nautilus_trader.model import Equity
from nautilus_trader.quant.backtest.bar_utils import bar_step_ns
from nautilus_trader.quant.backtest.bar_utils import compute_per_period_deflated_sharpe_ratio
from nautilus_trader.quant.backtest.bar_utils import filter_primary_bars
from nautilus_trader.quant.backtest.bar_utils import ny_date_from_ts_ns
from nautilus_trader.quant.backtest.bar_utils import resolve_trading_date_from_bars
from nautilus_trader.quant.backtest.bar_utils import sort_bars_deterministic
from nautilus_trader.quant.backtest.bar_utils import timeframe_step_ns
from nautilus_trader.quant.backtest.gap_shock import LimitCollarMissedFillEvaluator
from nautilus_trader.quant.backtest.gap_shock import TailAdverseGapInjector
from nautilus_trader.quant.backtest.requests import BacktestBarInputs
from nautilus_trader.quant.backtest.requests import BacktestConfigurationError
from nautilus_trader.quant.backtest.requests import BacktestFrictionOverrides
from nautilus_trader.quant.backtest.requests import BacktestRunRequest
from nautilus_trader.quant.backtest.requests import ConditionalEventWindow
from nautilus_trader.quant.backtest.requests import HistoricalDataLoadRequest
from nautilus_trader.quant.backtest.requests import IsomorphicBacktestMetrics
from nautilus_trader.quant.backtest.requests import OrderSubmissionMode
from nautilus_trader.quant.backtest.requests import StressExperimentResult
from nautilus_trader.quant.backtest.requests import StressFalsificationReport
from nautilus_trader.quant.backtest.requests import StressFalsificationRequest
from nautilus_trader.quant.backtest.requests import StressFalsifierConfig
from nautilus_trader.quant.backtest.requests import TradeCycleRecord
from nautilus_trader.quant.backtest.runner import IsomorphicBacktestRunner
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.nodes.alpha_swing_events import normalize_equity_symbol
from nautilus_trader.quant.nodes.alpha_swing_gates import AlphaSwingStressAccumulator
from nautilus_trader.quant.nodes.alpha_swing_gates import SwingAggMetricsSummary
from nautilus_trader.quant.nodes.alpha_swing_gates import SwingStressDecision
from nautilus_trader.quant.nodes.alpha_swing_gates import (
    build_conditional_friction_and_delay_results,
)


def normalize_event_ts_ns(raw_ts: object) -> int:
    """Normalize `datetime` or Unix epoch seconds/ms/us/ns integer into UTC nanoseconds."""
    if isinstance(raw_ts, datetime):
        dt = raw_ts if raw_ts.tzinfo is not None else raw_ts.replace(tzinfo=UTC)
        return int(round(dt.astimezone(UTC).timestamp() * 1_000_000_000))
    val = int(raw_ts)  # type: ignore[call-overload]
    if val <= 0:
        return val
    if val < 100_000_000_000:
        return val * 1_000_000_000
    if val < 100_000_000_000_000:
        return val * 1_000_000
    return val * 1_000 if val < 100_000_000_000_000_000 else val


def _to_swing_agg_summary(agg: IsomorphicBacktestMetrics) -> SwingAggMetricsSummary:
    return SwingAggMetricsSummary(
        net_pnl_usd=agg.net_pnl_usd, total_commissions_usd=agg.total_commissions_usd,
        estimated_slippage_cost_usd=agg.estimated_slippage_cost_usd, turnover_ratio=agg.turnover_ratio,
        starting_capital_usd=agg.starting_capital_usd, max_single_trade_loss_usd=agg.max_single_trade_loss_usd,
    )


def _materialize_stress_result(decision: SwingStressDecision, metrics: IsomorphicBacktestMetrics) -> StressExperimentResult:
    return StressExperimentResult(
        experiment_name=decision.experiment_name, passed=decision.passed, metrics=metrics,
        threshold_description=decision.threshold_description, observed_value=decision.observed_value, reason=decision.reason,
    )


def resolve_verified_alpha_expectancy_pct(plan_item: PlanItemContract, explicit_value: float | None) -> float | None:
    """Resolve positive finite verified alpha expectancy percentage from request or `sizing_trace`."""
    trace = getattr(plan_item, "sizing_trace", None)
    trace_val = trace.get("verified_alpha_expectancy_pct") if isinstance(trace, Mapping) else None
    for raw in (explicit_value, trace_val):
        if raw is None or str(raw).strip() == "":
            continue
        try:
            val = float(raw)
            if math.isfinite(val) and val > 0.0:
                return val
        except (TypeError, ValueError):
            continue
    return None


def _window_sharpe_and_dd(pnls: Sequence[float], start_cap: float, mean_horizon: float) -> tuple[list[float], float, float]:
    rets = [(p / start_cap) if start_cap > 0.0 else 0.0 for p in pnls]
    std_r = statistics.stdev(rets) if len(rets) >= 2 else 0.0
    sh = (statistics.fmean(rets) / std_r) * math.sqrt(252.0 / max(1.0, mean_horizon)) if std_r > 1e-12 else 0.0
    eq_curve = peak_eq = start_cap
    max_dd = 0.0
    for p in pnls:
        eq_curve = max(0.0, eq_curve + p)
        peak_eq = max(peak_eq, eq_curve)
        if peak_eq > 0.0:
            max_dd = max(max_dd, (peak_eq - eq_curve) / peak_eq)
    return rets, sh, max_dd


@dataclass(slots=True)
class _WindowAccumulator:
    pnls: list[float] = field(default_factory=list)
    gross_pnls: list[float] = field(default_factory=list)
    comms: list[float] = field(default_factory=list)
    slips: list[float] = field(default_factory=list)
    orders: int = 0
    fills: int = 0
    denied: int = 0
    positions: int = 0
    wins: int = 0
    losses: int = 0
    worst_loss: float = 0.0
    notional: float = 0.0
    admitted: int = 0
    gate_denied: int = 0
    gross_win_sum: float = 0.0
    gross_loss_sum: float = 0.0
    filled_events: int = 0

    def record_zero_event(self, metrics: IsomorphicBacktestMetrics | None = None) -> None:
        self.pnls.append(0.0)
        self.gross_pnls.append(0.0)
        self.comms.append(0.0)
        self.slips.append(0.0)
        if metrics is not None:
            self.orders += int(metrics.total_orders)
            self.denied += int(metrics.denied_orders)
            self.admitted += int(metrics.plan_gate_admitted_orders)
            self.gate_denied += int(metrics.plan_gate_denied_orders)

    def record_run(self, metrics: IsomorphicBacktestMetrics, cycles: Sequence[TradeCycleRecord], start_cap: float, *, include_net_in_worst: bool = False) -> None:
        if metrics.filled_orders > 0:
            self.filled_events += 1
            self.pnls.append(float(metrics.net_pnl_usd))
            self.gross_pnls.append(float(metrics.gross_pnl_usd))
            self.comms.append(float(metrics.total_commissions_usd))
            self.slips.append(float(metrics.estimated_slippage_cost_usd))
            self.worst_loss = min(self.worst_loss, float(metrics.max_single_trade_loss_usd), float(metrics.net_pnl_usd) if include_net_in_worst else 0.0)
            self.notional += float(metrics.turnover_ratio) * start_cap
            for cyc in cycles:
                if cyc.net_pnl_usd > 0.0:
                    self.wins += 1
                    self.gross_win_sum += cyc.net_pnl_usd
                elif cyc.net_pnl_usd < 0.0:
                    self.losses += 1
                    self.gross_loss_sum += abs(cyc.net_pnl_usd)
        else:
            self.pnls.append(0.0)
            self.gross_pnls.append(0.0)
            self.comms.append(0.0)
            self.slips.append(0.0)
        self.orders += int(metrics.total_orders)
        self.fills += int(metrics.filled_orders)
        self.denied += int(metrics.denied_orders)
        self.positions += int(metrics.total_positions)
        self.admitted += int(metrics.plan_gate_admitted_orders)
        self.gate_denied += int(metrics.plan_gate_denied_orders)

    def to_metrics(self, sym_label: str, seed_item: PlanItemContract, start_cap: float, eff_trials: int, mean_horizon: float) -> IsomorphicBacktestMetrics:
        net_pnl, gross_pnl = float(sum(self.pnls)), float(sum(self.gross_pnls))
        rets, sh, max_dd = _window_sharpe_and_dd(self.pnls, start_cap, mean_horizon)
        dsr_val = compute_per_period_deflated_sharpe_ratio(rets, effective_trials=eff_trials, horizon_periods=max(1, int(round(mean_horizon))))
        total_closed = self.wins + self.losses
        pf = (self.gross_win_sum / self.gross_loss_sum) if self.gross_loss_sum > 1e-9 else (math.inf if self.gross_win_sum > 0.0 else 0.0)
        return IsomorphicBacktestMetrics(
            symbol=sym_label, archetype_id=seed_item.strategy_config.archetype_id.value, bar_timeframe=seed_item.strategy_config.bar_timeframe,
            starting_capital_usd=start_cap, ending_capital_usd=start_cap + net_pnl, net_pnl_usd=net_pnl, gross_pnl_usd=gross_pnl,
            total_return_pct=(net_pnl / start_cap) if start_cap > 0.0 else 0.0, sharpe_ratio=sh, per_period_dsr=dsr_val,
            max_drawdown_pct=max_dd, max_single_trade_loss_usd=min(0.0, float(self.worst_loss)),
            turnover_ratio=(self.notional / start_cap) if start_cap > 0.0 else 0.0,
            total_commissions_usd=float(sum(self.comms)), estimated_slippage_cost_usd=float(sum(self.slips)),
            total_orders=self.orders, filled_orders=self.fills, denied_orders=self.denied, total_positions=self.positions,
            win_rate=(float(self.wins) / float(total_closed)) if total_closed > 0 else 0.0, profit_factor=pf,
            plan_gate_admitted_orders=self.admitted, plan_gate_denied_orders=self.gate_denied, effective_trials=eff_trials,
        )


def _resolve_target_symbol(request: StressFalsificationRequest) -> str:
    if request.plan_item is not None and request.plan_item.symbol:
        return normalize_equity_symbol(request.plan_item.symbol)
    if request.plan_items_by_symbol:
        return normalize_equity_symbol(next(iter(request.plan_items_by_symbol.keys())))
    if request.bars_by_symbol:
        return normalize_equity_symbol(next(iter(request.bars_by_symbol.keys())))
    if request.conditional_windows:
        return normalize_equity_symbol(request.conditional_windows[0].symbol)
    return ""


def _resolve_item_for_sym(sym_key: str, request: StressFalsificationRequest, default_venue: str) -> PlanItemContract:
    if request.plan_items_by_symbol and sym_key in request.plan_items_by_symbol:
        src_item = request.plan_items_by_symbol[sym_key]
    elif request.plan_item is not None:
        src_item = request.plan_item
    elif request.plan_items_by_window:
        src_item = request.plan_items_by_window[0]
    else:
        raise BacktestConfigurationError("StressFalsificationRequest requires plan_item, plan_items_by_symbol, or plan_items_by_window")
    venue_str = src_item.venue or default_venue
    eff_cfg = src_item.strategy_config if src_item.strategy_config.instrument_id == f"{sym_key}.{venue_str}" else replace(src_item.strategy_config, instrument_id=f"{sym_key}.{venue_str}")
    eff_trace = dict(src_item.sizing_trace or {})
    if request.impact_spec is not None:
        eff_trace["half_spread_bps"] = float(request.impact_spec.half_spread_bps)
        eff_trace["impact_coefficient_y"] = float(request.impact_spec.impact_coefficient_y)
    return replace(src_item, symbol=sym_key, strategy_config=eff_cfg, sizing_trace=eff_trace)


def _group_bars_by_symbol(bars: Sequence[Bar], default_sym: str) -> dict[str, list[Bar]]:
    grouped: dict[str, list[Bar]] = {}
    for b in bars:
        grouped.setdefault(normalize_equity_symbol(b.bar_type.instrument_id) or default_sym, []).append(b)
    return {k: sort_bars_deterministic(v) for k, v in grouped.items()}


def _resolve_bars_and_equities_map(
    request: StressFalsificationRequest, seed_item: PlanItemContract, runner: IsomorphicBacktestRunner,
) -> tuple[dict[str, list[Bar]], dict[str, list[Equity]]]:
    bars_map: dict[str, list[Bar]] = {}
    equities_map: dict[str, list[Equity]] = {}
    if request.bars_by_symbol is not None:
        bars_map = {normalize_equity_symbol(k): sort_bars_deterministic(seq) for k, seq in request.bars_by_symbol.items() if seq}
    elif request.inputs.bars is not None:
        bars_map = _group_bars_by_symbol(request.inputs.bars, seed_item.symbol)
    else:
        bundle = runner.load_historical_data(HistoricalDataLoadRequest(plan_item=seed_item))
        bars_map[seed_item.symbol] = sort_bars_deterministic(bundle.bars)
        equities_map[seed_item.symbol] = list(bundle.equities)
    for eq in request.inputs.equities or ():
        equities_map.setdefault(normalize_equity_symbol(eq.id), []).append(eq)
    return bars_map, equities_map


def _normalize_windows(windows: Sequence[ConditionalEventWindow] | None, bars_map: Mapping[str, Sequence[Bar]]) -> list[ConditionalEventWindow]:
    normalized: list[ConditionalEventWindow] = []
    for win in windows or ():
        w_sym = normalize_equity_symbol(win.symbol)
        s_ns, e_ns = normalize_event_ts_ns(win.start_ts_ns), normalize_event_ts_ns(win.end_ts_ns)
        if w_sym in bars_map and e_ns >= s_ns:
            normalized.append(ConditionalEventWindow(symbol=w_sym, start_ts_ns=s_ns, end_ts_ns=e_ns))
    return normalized


def _mean_horizon_sessions(windows: Sequence[ConditionalEventWindow], bars_map: Mapping[str, Sequence[Bar]]) -> float:
    horizons: list[float] = []
    for win in windows:
        sess_dates = {ny_date_from_ts_ns(int(b.ts_init)) for b in bars_map.get(win.symbol, ()) if win.start_ts_ns <= int(b.ts_init) <= win.end_ts_ns}
        horizons.append(float(len(sess_dates)) if sess_dates else max(1.0, ((win.end_ts_ns - win.start_ts_ns) / 86_400_000_000_000.0) + 1.0))
    return max(1.0, statistics.fmean(horizons) if horizons else 1.0)


def _clamp_window_item_validity(base_item: PlanItemContract, win: ConditionalEventWindow) -> PlanItemContract:
    env_valid_ns = int(round(base_item.risk_envelope.valid_until.timestamp() * 1_000_000_000))
    if env_valid_ns >= win.start_ts_ns:
        return base_item
    win_valid_dt = datetime.fromtimestamp(win.end_ts_ns / 1_000_000_000.0, tz=UTC) + timedelta(days=1)
    return replace(base_item, risk_envelope=replace(base_item.risk_envelope, valid_until=win_valid_dt))


def _slice_warmup_bars(sym_bars: Sequence[Bar], base_item: PlanItemContract, start_ts_ns: int) -> list[Bar]:
    primary_step_ns = timeframe_step_ns(base_item.strategy_config.bar_timeframe)
    max_warmup = max(int(base_item.strategy_config.lookback_window) * 3, 120)
    pre_bars = [b for b in sym_bars if int(b.ts_init) < start_ts_ns]
    pre_primary = [b for b in pre_bars if bar_step_ns(b) == primary_step_ns]
    if len(pre_primary) <= max_warmup:
        return pre_bars
    cutoff_ns = int(pre_primary[-max_warmup].ts_init)
    return [b for b in pre_bars if int(b.ts_init) >= cutoff_ns]


def _slice_window_bars(sym_bars: Sequence[Bar], base_item: PlanItemContract, win: ConditionalEventWindow) -> tuple[list[Bar], list[Bar], PlanItemContract]:
    warmup_slice = _slice_warmup_bars(sym_bars, base_item, win.start_ts_ns)
    window_slice = [b for b in sym_bars if win.start_ts_ns <= int(b.ts_init) <= win.end_ts_ns]
    return warmup_slice, window_slice, _clamp_window_item_validity(base_item, win)


def _empty_windows_report(seed_item: PlanItemContract, start_cap: float, eff_trials: int, max_missed_rate: float) -> StressFalsificationReport:
    empty_m = _WindowAccumulator().to_metrics(seed_item.symbol, seed_item, start_cap, eff_trials, 1.0)
    fail_reason = "NO_CONDITIONAL_EVENT_WINDOWS"
    return StressFalsificationReport(
        symbol=seed_item.symbol, archetype_id=seed_item.strategy_config.archetype_id.value, passed=False, baseline_metrics=empty_m,
        double_friction_result=StressExperimentResult("double_friction_stress", False, empty_m, "conditional_event_windows > 0", 0.0, fail_reason),
        signal_delay_result=StressExperimentResult("plus_one_bar_delay_stress", False, empty_m, "conditional_event_windows > 0", 0.0, fail_reason),
        tail_gap_shock_result=StressExperimentResult("tail_gap_shock_stress", False, empty_m, "conditional_event_windows > 0", 0.0, fail_reason),
        limit_collar_missed_fill_result=StressExperimentResult("limit_collar_missed_fill_stress", False, empty_m, f"winning_events > 0 and missed_fill_rate <= {max_missed_rate:.2f}", 1.0, fail_reason),
        failure_reasons=(fail_reason,),
    )


def _require_positive_budget(win_item: PlanItemContract) -> float:
    budget = float(win_item.risk_envelope.max_risk_budget_usd)
    if not math.isfinite(budget) or budget <= 0.0:
        raise BacktestConfigurationError(f"max_risk_budget_usd must be finite and > 0 for {win_item.symbol}, got {budget}")
    return budget


def _build_window_run_request(
    win_item: PlanItemContract, bars: Sequence[Bar], warmup: Sequence[Bar], request: StressFalsificationRequest,
    extra: tuple[Sequence[Equity] | None, Mapping[int | tuple[str, int], float] | None, BacktestFrictionOverrides, int],
) -> BacktestRunRequest:
    sym_equities, sym_raw_low, friction, eff_trials = extra
    return BacktestRunRequest(
        plan_item=win_item,
        inputs=BacktestBarInputs(
            bars=bars, warmup_bars=warmup, raw_bars=request.inputs.raw_bars,
            raw_low_by_ts_ns=sym_raw_low, raw_high_by_ts_ns=request.inputs.raw_high_by_ts_ns, equities=sym_equities,
        ),
        submission_mode=request.submission_mode, stop_policy=request.stop_policy,
        friction=friction, trading_date=resolve_trading_date_from_bars(bars), effective_trials=eff_trials,
    )


@dataclass(slots=True)
class _SwingEvalState:
    base: _WindowAccumulator = field(default_factory=_WindowAccumulator)
    fric: _WindowAccumulator = field(default_factory=_WindowAccumulator)
    delay: _WindowAccumulator = field(default_factory=_WindowAccumulator)
    gap: _WindowAccumulator = field(default_factory=_WindowAccumulator)
    event_r_multiples: list[float] = field(default_factory=list)
    missed_events: int = 0
    total_budget: float = 0.0
    max_single_budget: float = 0.0


class ConditionalSwingWindowEvaluator:
    """Evaluates 4 counterfactual stress experiments across Top-K conditional swing event windows."""

    def __init__(self, runner: IsomorphicBacktestRunner, config: StressFalsifierConfig) -> None:
        self._runner = runner
        self._config = config
        self._gap_injector = TailAdverseGapInjector(config)
        self._collar_eval = LimitCollarMissedFillEvaluator(config.max_missed_fill_rate)

    def _effective_runner(self, request: StressFalsificationRequest) -> IsomorphicBacktestRunner:
        if request.impact_spec is None:
            return self._runner
        return IsomorphicBacktestRunner(
            replace(
                self._runner.config,
                market_impact_spec=request.impact_spec,
                explicit_half_spread_bps=float(request.impact_spec.half_spread_bps),
                explicit_impact_y=float(request.impact_spec.impact_coefficient_y),
            )
        )

    def _run_single_window(
        self, eff_runner: IsomorphicBacktestRunner, win_item: PlanItemContract, slices: tuple[list[Bar], list[Bar]],
        extras: tuple[Sequence[Equity] | None, Mapping[int | tuple[str, int], float] | None, int, StressFalsificationRequest],
        acc: tuple[_SwingEvalState, AlphaSwingStressAccumulator | None, int],
    ) -> None:
        warmup_slice, window_slice = slices
        sym_equities, sym_raw_low, eff_trials, request = extras
        state, alpha_swing_acc, win_start_ns = acc
        win_budget = _require_positive_budget(win_item)
        state.total_budget += win_budget
        state.max_single_budget = max(state.max_single_budget, win_budget)
        if not filter_primary_bars(window_slice, win_item):
            for wacc in (state.base, state.fric, state.delay, state.gap):
                wacc.record_zero_event()
            state.event_r_multiples.append(0.0)
            state.missed_events += 1
            AlphaSwingStressAccumulator.maybe_record(alpha_swing_acc, ny_date_from_ts_ns(win_start_ns), win_item, (0.0, 0.0), (None, None))
            return

        start_cap = float(eff_runner.starting_capital_usd)
        b_m = eff_runner.run_backtest(_build_window_run_request(win_item, window_slice, warmup_slice, request, (sym_equities, sym_raw_low, BacktestFrictionOverrides(), eff_trials)))
        b_art = eff_runner.last_run_artifacts
        state.base.record_run(b_m, b_art.trade_cycles, start_cap)
        if b_m.filled_orders > 0:
            state.event_r_multiples.append(float(b_m.net_pnl_usd) / win_budget)
            if request.submission_mode is OrderSubmissionMode.MARKET_ONLY:
                chk = self._collar_eval.evaluate_standard(win_item, window_slice, b_m, b_art.trade_cycles, b_art.orders)
                if any(c.net_pnl_usd > 0.0 for c in b_art.trade_cycles) and chk.observed_value > 0.0:
                    state.missed_events += 1
        else:
            state.event_r_multiples.append(0.0)
            state.missed_events += 1

        fric_ovr = BacktestFrictionOverrides(fee_multiplier=self._config.friction_multiplier, slippage_multiplier=self._config.friction_multiplier)
        f_m = eff_runner.run_backtest(_build_window_run_request(win_item, window_slice, warmup_slice, request, (sym_equities, sym_raw_low, fric_ovr, eff_trials)))
        state.fric.record_run(f_m, eff_runner.last_run_artifacts.trade_cycles, start_cap)

        d_m = eff_runner.run_backtest(_build_window_run_request(win_item, window_slice, warmup_slice, request, (sym_equities, sym_raw_low, BacktestFrictionOverrides(execution_delay_bars=1), eff_trials)))
        d_art = eff_runner.last_run_artifacts
        state.delay.record_run(d_m, d_art.trade_cycles, start_cap)
        AlphaSwingStressAccumulator.maybe_record(
            alpha_swing_acc, ny_date_from_ts_ns(win_start_ns), win_item,
            (state.base.pnls[-1], state.fric.pnls[-1]), (b_art.first_entry_fill, d_art.first_entry_fill),
        )

        shocked = self._gap_injector.inject(window_slice, win_item, baseline_first_entry=b_art.first_entry_fill, empirical_range_bars=warmup_slice + window_slice)
        g_m = eff_runner.run_backtest(_build_window_run_request(win_item, shocked, warmup_slice, request, (sym_equities, sym_raw_low, BacktestFrictionOverrides(), eff_trials)))
        state.gap.record_run(g_m, eff_runner.last_run_artifacts.trade_cycles, start_cap, include_net_in_worst=True)

    def _assemble_report(
        self, sym_label: str, seed_item: PlanItemContract, state: _SwingEvalState, alpha_swing_acc: AlphaSwingStressAccumulator | None,
        ctx: tuple[float, int, float, int],
    ) -> StressFalsificationReport:
        start_cap, eff_trials, mean_horizon, total_ev = ctx
        base_m = state.base.to_metrics(sym_label, seed_item, start_cap, eff_trials, mean_horizon)
        fric_m = state.fric.to_metrics(sym_label, seed_item, start_cap, eff_trials, mean_horizon)
        delay_m = state.delay.to_metrics(sym_label, seed_item, start_cap, eff_trials, mean_horizon)
        gap_m = state.gap.to_metrics(sym_label, seed_item, start_cap, eff_trials, mean_horizon)
        fric_dec, delay_dec = build_conditional_friction_and_delay_results(
            alpha_swing_acc, _to_swing_agg_summary(base_m), (_to_swing_agg_summary(fric_m), _to_swing_agg_summary(delay_m)),
            (total_ev, state.fric.filled_events, state.delay.filled_events, state.total_budget, state.max_single_budget),
        )
        obs_gap = abs(min(0.0, state.gap.worst_loss))
        gap_ok = state.gap.filled_events > 0 and obs_gap <= state.max_single_budget
        gap_res = StressExperimentResult(
            "tail_gap_shock_stress", gap_ok, gap_m, f"worst_event_loss_usd <= max_risk_budget_usd ({state.max_single_budget:.2f} USD)", obs_gap,
            f"Conditional tail gap shock worst loss ${obs_gap:.2f} <= ${state.max_single_budget:.2f}" if gap_ok else f"FAILED conditional tail gap shock stress: worst loss ${obs_gap:.2f} > ${state.max_single_budget:.2f}",
        )
        missed_rate = (float(state.missed_events) / float(total_ev)) if (total_ev > 0 and state.base.filled_events > 0) else 1.0
        missed_ok = state.base.filled_events > 0 and missed_rate <= self._config.max_missed_fill_rate + 1e-9
        collar_reason = (
            f"Conditional missed_fill_rate={missed_rate:.4f} <= {self._config.max_missed_fill_rate:.2f} (missed={state.missed_events}/{total_ev})"
            if missed_ok
            else f"FAILED conditional missed-fill stress: missed_fill_rate={missed_rate:.4f} > {self._config.max_missed_fill_rate:.2f} (missed={state.missed_events}/{total_ev})"
        )
        collar_res = StressExperimentResult(
            "limit_collar_missed_fill_stress", missed_ok, base_m, f"filled_events > 0 and conditional missed_fill_rate <= {self._config.max_missed_fill_rate:.2f}",
            missed_rate, collar_reason,
        )
        fric_res, delay_res = _materialize_stress_result(fric_dec, fric_m), _materialize_stress_result(delay_dec, delay_m)
        failures = tuple(r.reason for r in (fric_res, delay_res, gap_res, collar_res) if not r.passed)
        return StressFalsificationReport(
            symbol=sym_label, archetype_id=seed_item.strategy_config.archetype_id.value, passed=(not failures),
            baseline_metrics=base_m, double_friction_result=fric_res, signal_delay_result=delay_res,
            tail_gap_shock_result=gap_res, limit_collar_missed_fill_result=collar_res, failure_reasons=failures,
            conditional_event_r_multiples=tuple(state.event_r_multiples), conditional_event_count=total_ev,
        )

    def evaluate(self, request: StressFalsificationRequest) -> StressFalsificationReport:
        """Execute conditional Top-K swing falsification over `request.conditional_windows`."""
        eff_runner = self._effective_runner(request)
        target_sym = _resolve_target_symbol(request)
        seed_item = _resolve_item_for_sym(target_sym or "SPY", request, eff_runner.config.venue_name)
        bars_map, equities_map = _resolve_bars_and_equities_map(request, seed_item, eff_runner)
        windows = _normalize_windows(request.conditional_windows, bars_map)
        start_cap = float(eff_runner.starting_capital_usd)
        eff_trials = max(1, int(request.effective_trials if request.effective_trials is not None else eff_runner.config.effective_trials))
        if not windows:
            return _empty_windows_report(seed_item, start_cap, eff_trials, self._config.max_missed_fill_rate)

        mean_horizon = _mean_horizon_sessions(windows, bars_map)
        state = _SwingEvalState()
        alpha_acc = AlphaSwingStressAccumulator.from_seed_item(
            seed_item, resolve_verified_alpha_expectancy_pct(seed_item, request.verified_alpha_expectancy_pct), self._config.max_missed_fill_rate,
        )
        items_cache: dict[str, PlanItemContract] = {}
        for idx, win in enumerate(windows):
            if request.plan_items_by_window is not None and idx < len(request.plan_items_by_window):
                base_item = items_cache[win.symbol] = request.plan_items_by_window[idx]
            else:
                base_item = items_cache.setdefault(win.symbol, _resolve_item_for_sym(win.symbol, request, eff_runner.config.venue_name))
            warmup_sl, win_sl, win_item = _slice_window_bars(bars_map[win.symbol], base_item, win)
            sym_raw_low = request.raw_low_by_symbol_ts_ns.get(win.symbol, request.inputs.raw_low_by_ts_ns) if request.raw_low_by_symbol_ts_ns is not None else request.inputs.raw_low_by_ts_ns
            self._run_single_window(
                eff_runner, win_item, (warmup_sl, win_sl), (equities_map.get(win.symbol), sym_raw_low, eff_trials, request),
                (state, alpha_acc, win.start_ts_ns),
            )
        sym_label = seed_item.symbol if len(items_cache) <= 1 else f"{seed_item.symbol}+POOLED({len(items_cache)})"
        return self._assemble_report(sym_label, seed_item, state, alpha_acc, (start_cap, eff_trials, mean_horizon, len(windows)))
