"""
Pure in-memory `ADR-0033` Decision #4 & benchmark-floor gating for `ALPHA_SWING_EXECUTION`.

Zero database or I/O dependencies (safe for top-level import by `backtest_runner.py`).
Encapsulates:
1. Session-clustered benchmark floor `min(0, mean_benchmark_r)` with strict `NaN`/`Inf` fail-closed.
2. Unconditional `ADR-0033` conditional stress accumulator wired into `StressFalsifier`.
3. `H0` viability & audit payload builders wired into `OfflineRegimePanelCalibrator`.
"""

from __future__ import annotations

import math
import statistics
from dataclasses import dataclass
from typing import TYPE_CHECKING
from typing import Protocol

from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.nodes.alpha_swing_events import BENCHMARK_RETURN_TRACE_KEY


if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Mapping
    from collections.abc import Sequence
    from datetime import date

    from nautilus_trader.quant.contracts.models import PlanItemContract


MAX_VERIFIED_ALPHA_EXPECTANCY_PCT: float = 0.50


class _AggMetricsLike(Protocol):
    net_pnl_usd: float
    total_commissions_usd: float
    estimated_slippage_cost_usd: float
    turnover_ratio: float
    starting_capital_usd: float
    max_single_trade_loss_usd: float


@dataclass(frozen=True, slots=True)
class AlphaSwingRunOptions:
    """Grouped runtime options for `calibrate_alpha_swing_from_1d_and_15m_panels`."""

    verified_alpha_expectancy_pct: float | None
    holding_horizon_sessions: int = 20
    target_buckets: tuple[tuple[str, str], ...] | None = None
    quarter_label: str | None = None
    as_of_date: date | None = None
    system_config: object | None = None
    persist_proposals: bool = True
    on_cell_complete: Callable[[object], None] | None = None


@dataclass(frozen=True, slots=True)
class AlphaSwingStressMetrics:
    """Actively computed `BacktestEngine` conditional stress summary for `ALPHA_SWING_EXECUTION`."""

    filled_events: int
    mean_r_2x_friction: float
    mean_benchmark_r: float
    rt_2x_friction_pct: float
    mean_2x_friction_per_event_usd: float
    max_single_budget_usd: float
    delay_filled_events: int
    delayed_miss_rate: float
    adverse_delay_drag_pct: float
    delay_worst_loss_usd: float


def _all_finite(*vals: float) -> bool:
    return all(math.isfinite(float(v)) for v in vals)


def _finite_worst_loss(raw_loss: float) -> float:
    val = float(raw_loss)
    if not math.isfinite(val):
        return float("inf")
    return abs(min(0.0, val))


def _finite_benchmark_hurdle(raw_bench_r: float) -> tuple[bool, float]:
    val = float(raw_bench_r)
    if not math.isfinite(val):
        return False, float("inf")
    return True, min(0.0, val)


def _is_valid_holdout_edge(raw_edge: float | None) -> bool:
    return (
        raw_edge is not None
        and math.isfinite(float(raw_edge))
        and 0.0 < float(raw_edge) <= MAX_VERIFIED_ALPHA_EXPECTANCY_PCT
    )


def compute_adverse_entry_delay_drag(
    baseline_first_entry: tuple[int, float] | None,
    delay_first_entry: tuple[int, float] | None,
    side: PlanSide,
) -> float | None:
    """Compute same-event adverse entry slippage drag (`>= 0`) under `+1 bar delay`."""
    if baseline_first_entry is None or delay_first_entry is None:
        return None
    b_px, d_px = float(baseline_first_entry[1]), float(delay_first_entry[1])
    if not (math.isfinite(b_px) and math.isfinite(d_px) and b_px > 0.0 and d_px > 0.0):
        return None
    raw = ((d_px - b_px) / b_px) if side == PlanSide.LONG else ((b_px - d_px) / b_px)
    return max(0.0, float(raw))


def _event_benchmark_r(
    ev: object, item: PlanItemContract, *, filled: bool,
) -> tuple[float, bool]:
    raw_b = getattr(ev, "benchmark_return_pct", None)
    if raw_b is None or not math.isfinite(float(raw_b)):
        return 0.0, False
    if not filled:
        return 0.0, True
    budget = max(1.0, float(item.risk_envelope.max_risk_budget_usd))
    notional = float(item.risk_envelope.target_notional_usd)
    signed_b = float(raw_b) if item.risk_envelope.side == PlanSide.LONG else -float(raw_b)
    return (notional * signed_b) / budget, True


def compute_session_clustered_benchmark_hurdle(
    oos_events: Sequence[object],
    oos_items: Sequence[PlanItemContract],
    oos_fills: Sequence[bool],
    ev_dates: Sequence[date],
) -> tuple[float, float, bool]:
    """Compute session-clustered `(effective_hurdle_r, mean_benchmark_r, has_benchmark)`."""
    bench_by_day: dict[date, list[float]] = {}
    has_bench = False
    for ev, item, filled, d_ev in zip(oos_events, oos_items, oos_fills, ev_dates, strict=False):
        bench_r, ev_has_b = _event_benchmark_r(ev, item, filled=filled)
        has_bench = has_bench or ev_has_b
        bench_by_day.setdefault(d_ev, []).append(bench_r)
    if not has_bench or not bench_by_day:
        return 0.0, 0.0, False
    daily_vals = [statistics.fmean(vals) for vals in bench_by_day.values() if vals]
    mean_b = float(statistics.fmean(daily_vals)) if daily_vals else 0.0
    if not math.isfinite(mean_b):
        return float("inf"), float("nan"), True
    return min(0.0, mean_b), mean_b, True


def build_alpha_swing_audit_payload(
    hurdle_info: tuple[float, float, bool],
    mean_r: float,
    verified_edge: float | None,
    bucket_universe_count: int | None,
) -> dict[str, object]:
    """Build structured `alpha_swing_audit` metadata for `stress_report_json`."""
    eff_hurdle_r, mean_bench_r, has_bench = hurdle_info
    excess_r = float(mean_r) - float(mean_bench_r)
    return {
        "has_bucket_benchmark": bool(has_bench),
        "mean_benchmark_r": round(float(mean_bench_r), 6) if math.isfinite(mean_bench_r) else None,
        "effective_hurdle_r": (
            round(float(eff_hurdle_r), 6) if math.isfinite(eff_hurdle_r) else None
        ),
        "mean_excess_r": round(excess_r, 6) if math.isfinite(excess_r) else None,
        "verified_alpha_expectancy_pct": (
            round(float(verified_edge), 6)
            if verified_edge is not None and math.isfinite(float(verified_edge))
            else None
        ),
        "single_entry_per_event": True,
        "causal_full_bucket_selection": bool(has_bench),
        "bucket_universe_symbol_count": (
            int(bucket_universe_count) if bucket_universe_count is not None else None
        ),
    }


def evaluate_h0_conditional_viability(
    h0_st: Mapping[str, object],
    h0_rep: object,
    hurdle_info: tuple[float, float, bool],
    limits: tuple[int, float, int, int],
) -> bool:
    """Return True when conservative baseline `H0` passes all OOS viability & stress gates."""
    eff_hurdle_r, _mean_bench_r, has_bench = hurdle_info
    min_trades, max_missed, indep_days, min_indep_days = limits
    lim_res = getattr(h0_rep, "limit_collar_missed_fill_result", None)
    h0_missed = (
        float(lim_res.observed_value) if lim_res is not None else float(h0_st["missed_rate"])
    )
    mean_r = float(h0_st["mean_r"])
    days_ok = (indep_days >= min_indep_days) if has_bench else True
    return (
        bool(getattr(h0_rep, "passed", False))
        and days_ok
        and int(h0_st["filled_count"]) >= min_trades
        and math.isfinite(mean_r)
        and math.isfinite(eff_hurdle_r)
        and mean_r > eff_hurdle_r
        and math.isfinite(h0_missed)
        and h0_missed <= max_missed + 1e-9
    )


def _build_double_friction_result[TResult](
    fric_agg: _AggMetricsLike,
    stats: AlphaSwingStressMetrics,
    edge_info: tuple[bool, float],
    result_cls: type[TResult],
) -> TResult:
    edge_ok, edge = edge_info
    edge_bps = edge * 10_000.0
    bench_ok, hurdle_r = _finite_benchmark_hurdle(stats.mean_benchmark_r)
    drag_bps = (
        stats.rt_2x_friction_pct * 10_000.0
        if math.isfinite(stats.rt_2x_friction_pct)
        else float("inf")
    )
    finite_ok = _all_finite(
        stats.rt_2x_friction_pct,
        stats.mean_2x_friction_per_event_usd,
        stats.max_single_budget_usd,
        stats.mean_r_2x_friction,
    )
    fric_ok = (
        edge_ok
        and bench_ok
        and finite_ok
        and stats.filled_events > 0
        and stats.rt_2x_friction_pct < edge
        and stats.mean_2x_friction_per_event_usd <= stats.max_single_budget_usd
        and stats.mean_r_2x_friction > hurdle_r
    )
    tag = "ALPHA_SWING 2x friction" if fric_ok else "FAILED ALPHA_SWING conditional 2x friction"
    reason = (
        f"{tag}: drag={drag_bps:.1f}bps vs edge={edge_bps:.1f}bps,"
        f" mean_r_2x={stats.mean_r_2x_friction:.4f} vs hurdle={hurdle_r:.4f}"
        f" (filled={stats.filled_events})"
    )
    obs = stats.rt_2x_friction_pct if math.isfinite(stats.rt_2x_friction_pct) else 1.0
    desc = f"rt_2x_friction_bps < {edge_bps:.1f}bps and mean_r_2x > {hurdle_r:.4f}"
    return result_cls(  # type: ignore[call-arg]
        experiment_name="double_friction_stress",
        passed=fric_ok,
        metrics=fric_agg,
        threshold_description=desc,
        observed_value=obs,
        reason=reason,
    )


def _build_signal_delay_result[TResult](
    delay_agg: _AggMetricsLike,
    stats: AlphaSwingStressMetrics,
    max_missed_fill_rate: float,
    edge_info: tuple[bool, float],
    result_cls: type[TResult],
) -> TResult:
    edge_ok, edge = edge_info
    edge_bps = edge * 10_000.0
    delay_bps = (
        stats.adverse_delay_drag_pct * 10_000.0
        if math.isfinite(stats.adverse_delay_drag_pct)
        else float("inf")
    )
    delay_loss = _finite_worst_loss(stats.delay_worst_loss_usd)
    finite_ok = _all_finite(
        stats.delayed_miss_rate, stats.max_single_budget_usd, stats.adverse_delay_drag_pct,
    )
    delay_ok = (
        edge_ok
        and finite_ok
        and stats.delay_filled_events > 0
        and stats.delayed_miss_rate <= max_missed_fill_rate + 1e-9
        and delay_loss <= stats.max_single_budget_usd
        and stats.adverse_delay_drag_pct < edge
    )
    tag = "ALPHA_SWING +1 bar delay" if delay_ok else "FAILED ALPHA_SWING conditional +1 bar delay"
    reason = (
        f"{tag}: drag={delay_bps:.1f}bps vs edge={edge_bps:.1f}bps,"
        f" miss={stats.delayed_miss_rate:.2%}, filled={stats.delay_filled_events}"
    )
    obs = stats.adverse_delay_drag_pct if math.isfinite(stats.adverse_delay_drag_pct) else 1.0
    return result_cls(  # type: ignore[call-arg]
        experiment_name="plus_one_bar_delay_stress",
        passed=delay_ok,
        metrics=delay_agg,
        threshold_description=(
            f"delay_drag_bps < {edge_bps:.1f}bps and miss <= {max_missed_fill_rate:.2f}"
        ),
        observed_value=obs,
        reason=reason,
    )


class AlphaSwingStressAccumulator:
    """Unconditional session-clustered `ADR-0033` stress accumulator for `ALPHA_SWING_EXECUTION`."""

    def __init__(self, verified_edge: float | None, max_missed_fill_rate: float) -> None:
        """Initialize accumulator with authoritative Holdout edge and miss-rate ceiling."""
        self._verified_edge = verified_edge
        self._max_missed_fill_rate = float(max_missed_fill_rate)
        self._fric_r_by_day: dict[date, list[float]] = {}
        self._bench_r_by_day: dict[date, list[float]] = {}
        self._delay_drags: list[float] = []
        self._base_entries: int = 0

    @classmethod
    def from_seed_item(
        cls,
        seed_item: PlanItemContract,
        verified_edge: float | None,
        max_missed_fill_rate: float,
    ) -> AlphaSwingStressAccumulator | None:
        """Activate unconditionally for every `ALPHA_SWING_EXECUTION` conditional stress run."""
        if seed_item.strategy_config.archetype_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION:
            return cls(verified_edge=verified_edge, max_missed_fill_rate=max_missed_fill_rate)
        return None

    @staticmethod
    def maybe_record(
        acc: AlphaSwingStressAccumulator | None,
        decision_date: date,
        win_item: PlanItemContract,
        pnl_pair: tuple[float, float],
        entry_pair: tuple[tuple[int, float] | None, tuple[int, float] | None],
    ) -> None:
        """Record one window when an accumulator is active (no-op for legacy archetypes)."""
        if acc is not None:
            acc.record_window(decision_date, win_item, pnl_pair, entry_pair)

    def record_window(
        self,
        decision_date: date,
        win_item: PlanItemContract,
        pnl_pair: tuple[float, float],
        entry_pair: tuple[tuple[int, float] | None, tuple[int, float] | None],
    ) -> None:
        """Record one conditional event window's 2x-friction, benchmark, and entry delay."""
        base_pnl, fric_pnl = pnl_pair
        b_entry, d_entry = entry_pair
        budget = max(1.0, float(win_item.risk_envelope.max_risk_budget_usd))
        notional = float(win_item.risk_envelope.target_notional_usd)
        raw_b = (win_item.sizing_trace or {}).get(BENCHMARK_RETURN_TRACE_KEY)
        filled = b_entry is not None or (math.isfinite(base_pnl) and abs(base_pnl) > 0.0)
        signed_b = (
            (float(raw_b) if win_item.risk_envelope.side == PlanSide.LONG else -float(raw_b))
            if (filled and raw_b is not None and math.isfinite(float(raw_b)))
            else 0.0
        )
        self._fric_r_by_day.setdefault(decision_date, []).append(float(fric_pnl) / budget)
        self._bench_r_by_day.setdefault(decision_date, []).append((notional * signed_b) / budget)
        if b_entry is not None:
            self._base_entries += 1
            drag = compute_adverse_entry_delay_drag(b_entry, d_entry, win_item.risk_envelope.side)
            if drag is not None:
                self._delay_drags.append(drag)

    @staticmethod
    def _mean_clustered(by_day: Mapping[date, list[float]]) -> float:
        vals = [statistics.fmean(v) for v in by_day.values() if v]
        return float(statistics.fmean(vals)) if vals else 0.0

    def build_stress_pair[TResult](
        self,
        fric_agg: _AggMetricsLike,
        delay_agg: _AggMetricsLike,
        counts: tuple[int, int, float],
        result_cls: type[TResult],
    ) -> tuple[TResult, TResult]:
        """Construct `ADR-0033` `double_friction_result` and `signal_delay_result`."""
        fric_filled, delay_filled, max_single_budget = counts
        comm = float(fric_agg.total_commissions_usd)
        slip = float(fric_agg.estimated_slippage_cost_usd)
        total_2x_fric = (
            (max(0.0, comm) + max(0.0, slip))
            if (math.isfinite(comm) and math.isfinite(slip))
            else float("inf")
        )
        traded_notional = float(fric_agg.turnover_ratio) * float(fric_agg.starting_capital_usd)
        rt_2x_pct = (
            (2.0 * total_2x_fric) / traded_notional
            if (math.isfinite(traded_notional) and traded_notional > 0.0)
            else float("inf")
        )
        mean_2x_per_ev = total_2x_fric / float(max(1, fric_filled))
        d_miss = (
            max(0.0, 1.0 - (float(len(self._delay_drags)) / float(self._base_entries)))
            if self._base_entries > 0
            else 1.0
        )
        d_drag = float(statistics.fmean(self._delay_drags)) if self._delay_drags else float("inf")
        stats = AlphaSwingStressMetrics(
            filled_events=fric_filled,
            mean_r_2x_friction=self._mean_clustered(self._fric_r_by_day),
            mean_benchmark_r=self._mean_clustered(self._bench_r_by_day),
            rt_2x_friction_pct=rt_2x_pct,
            mean_2x_friction_per_event_usd=mean_2x_per_ev,
            max_single_budget_usd=max_single_budget,
            delay_filled_events=delay_filled,
            delayed_miss_rate=d_miss,
            adverse_delay_drag_pct=d_drag,
            delay_worst_loss_usd=float(delay_agg.max_single_trade_loss_usd),
        )
        edge_ok = _is_valid_holdout_edge(self._verified_edge)
        edge_info = (edge_ok, float(self._verified_edge) if edge_ok else 0.0)
        return (
            _build_double_friction_result(fric_agg, stats, edge_info, result_cls),
            _build_signal_delay_result(
                delay_agg, stats, self._max_missed_fill_rate, edge_info, result_cls,
            ),
        )


def build_conditional_friction_and_delay_results[TResult](
    acc: AlphaSwingStressAccumulator | None,
    baseline_agg: _AggMetricsLike,
    stress_aggs: tuple[_AggMetricsLike, _AggMetricsLike],
    counts: tuple[int, int, int, float, float],
    result_cls: type[TResult],
) -> tuple[TResult, TResult]:
    """Dispatch conditional 2x-friction & `+1 bar delay` evaluation (`ADR-0033` vs legacy)."""
    fric_agg, delay_agg = stress_aggs
    total_ev, fric_filled, delay_filled, eff_total_budget, eff_single_budget = counts
    if acc is not None:
        return acc.build_stress_pair(
            fric_agg, delay_agg, (fric_filled, delay_filled, eff_single_budget), result_cls,
        )
    base_pnl, fric_pnl = float(baseline_agg.net_pnl_usd), float(fric_agg.net_pnl_usd)
    fric_ok = (
        _all_finite(base_pnl, fric_pnl) and base_pnl > 0.0 and fric_filled > 0 and fric_pnl > 0.0
    )
    fric_reason = (
        f"Conditional 2x friction net_pnl_usd={fric_pnl:.2f} passed across {total_ev} events"
        if fric_ok
        else f"FAILED conditional 2x friction stress: net_pnl_usd={fric_pnl:.2f}"
        f" (filled_events={fric_filled})"
    )
    double_friction = result_cls(  # type: ignore[call-arg]
        experiment_name="double_friction_stress",
        passed=fric_ok,
        metrics=fric_agg,
        threshold_description="conditional pooled net_pnl_usd > 0.0 under 2x fees + 2x slippage",
        observed_value=fric_pnl,
        reason=fric_reason,
    )
    delay_pnl = float(delay_agg.net_pnl_usd)
    delay_loss = _finite_worst_loss(delay_agg.max_single_trade_loss_usd)
    delay_ok = (
        delay_filled > 0
        and _all_finite(delay_pnl, eff_total_budget, eff_single_budget)
        and delay_pnl >= -eff_total_budget
        and delay_loss <= eff_single_budget
    )
    delay_reason = (
        f"Conditional +1 bar delay net_pnl_usd={delay_pnl:.2f} within budget"
        if delay_ok
        else f"FAILED conditional +1 bar delay stress: net_pnl_usd={delay_pnl:.2f}"
        f" (filled_events={delay_filled})"
    )
    signal_delay = result_cls(  # type: ignore[call-arg]
        experiment_name="plus_one_bar_delay_stress",
        passed=delay_ok,
        metrics=delay_agg,
        threshold_description=f"filled_events > 0 and net_pnl_usd >= {-eff_total_budget:.2f}",
        observed_value=delay_pnl,
        reason=delay_reason,
    )
    return double_friction, signal_delay
