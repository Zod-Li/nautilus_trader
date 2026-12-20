"""
Panel-level orchestrator for causal 252-session `ALPHA_SWING_EXECUTION` calibration (`ADR-0033`).

Uses dependency-inverted hooks (`AlphaSwingPanelHooks`) supplied by `OfflineRegimePanelCalibrator`
so the module graph remains strictly acyclic (`alpha_swing_events -> alpha_swing_gates ->
alpha_swing_panel -> regime_calibrator`) with zero private-member access.
"""

from __future__ import annotations

import concurrent.futures
import logging
import math
import multiprocessing
import os
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING
from typing import TypeVar

import psycopg2

from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.contracts.models import TriggerPolicy
from nautilus_trader.quant.nodes.alpha_swing_events import ALPHA_SWING_CALIBRATION_LOOKBACK_BARS_15M
from nautilus_trader.quant.nodes.alpha_swing_events import AlphaSwingEventPlan
from nautilus_trader.quant.nodes.alpha_swing_events import MaterializedSwingEvent
from nautilus_trader.quant.nodes.alpha_swing_events import materialize_15m_swing_events
from nautilus_trader.quant.nodes.alpha_swing_gates import MAX_VERIFIED_ALPHA_EXPECTANCY_PCT


if TYPE_CHECKING:
    from datetime import date

    from nautilus_trader.model import Bar
    from nautilus_trader.quant.nodes.alpha_swing_gates import AlphaSwingRunOptions


PanelSlice = tuple[Mapping[str, object], Sequence[str], Sequence[object]]

_MAX_WORKERS: int = 3
_BAR_TIMEFRAME: str = "15m"
_CORRUPT_SAMPLE_TRADES_CEILING: int = 50_000
_CORRUPT_ABS_SHARPE_CEILING: float = 25.0
_logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class BucketTaskInput:
    """Bundled per-bucket inputs for `AlphaSwingPanelHooks.build_task`."""

    vol_bucket_str: str
    liq_bucket_str: str
    symbol_bars: dict[str, list[Bar]]
    raw_low_by_symbol_ts_ns: dict[str, dict[object, float]]
    bars_1d_by_symbol: dict[str, list[Bar]] | None
    conditional_events: tuple[object, ...]
    bucket_universe_symbol_count: int | None


@dataclass(frozen=True, slots=True)
class AlphaSwingPanelHooks:
    """Dependency-inverted callbacks from `OfflineRegimePanelCalibrator`."""

    build_bars: Callable[
        [PanelSlice, Sequence[str], str, int | None],
        tuple[dict[str, list[Bar]], dict[str, dict[object, float]]],
    ]
    build_task: Callable[[BucketTaskInput, AlphaSwingRunOptions], dict[str, object]]
    run_serial: Callable[
        [dict[str, object], AlphaSwingRunOptions], tuple[object, dict[str, object]],
    ]
    worker_fn: Callable[[dict[str, object]], tuple[object, ...]]
    make_empty_result: Callable[[str, str, Mapping[str, object]], object]
    make_worker_result: Callable[[tuple[object, ...]], object]
    record_outcome: Callable[[object, Mapping[str, object], AlphaSwingRunOptions], object | None]
    finalize_summary: Callable[
        [list[object], list[object], AlphaSwingEventPlan, AlphaSwingRunOptions], object,
    ]
    all_bucket_keys: tuple[tuple[str, str], ...]
    can_parallelize: bool
    # Wave 4 cleanup: evolution_engine/ops/regime_calibration/panel_persistence.py passes event_cls=ConditionalSwingEvent.
    event_cls: Callable[..., object] = MaterializedSwingEvent


def build_empty_cell_audit(bar_timeframe: str, reason: str) -> dict[str, object]:
    """Build standard `0038` `CALIBRATION_FAILED` audit dict for an empty regime bucket."""
    return {
        "bar_timeframe": str(bar_timeframe or _BAR_TIMEFRAME).strip().lower(),
        "failure_reasons": [reason],
        "pooled_sample_trades": 0,
        "pooled_expectancy_r": 0.0,
        "pooled_sharpe": 0.0,
        "pooled_dsr": 0.0,
        "stress_missed_fill_rate": 1.0,
        "oos_event_count": 0,
        "representative_params": {},
        "evaluated_candidates_summary": [],
    }


def build_alpha_swing_candidate_grid(
    default_grid: Sequence[Mapping[str, object]],
    horizon_sessions: int,
) -> tuple[dict[str, object], ...]:
    """Expand `ALPHA_SWING_EXECUTION` candidate grid for target `horizon_sessions`."""
    eff_h = max(1, int(horizon_sessions))
    return tuple(
        {
            **cand,
            "bar_timeframe": _BAR_TIMEFRAME,
            "slow_window": max(int(cand["fast_window"]) + 1, eff_h),
            "lookback_window": max(
                int(cand["lookback_window"]), int(cand["fast_window"]) + 1, eff_h,
            ),
        }
        for cand in default_grid
    )


_TVal = TypeVar("_TVal")
_TSummary = TypeVar("_TSummary")


def _subset_mapping(
    mapping: Mapping[str, _TVal], keys: Sequence[str],
) -> dict[str, _TVal]:
    return {k: mapping[k] for k in keys if k in mapping}


def _materialize_panels(
    hooks: AlphaSwingPanelHooks,
    hit_symbols: Sequence[str],
    panel_15m: PanelSlice,
    panel_1d: PanelSlice | None,
) -> tuple[dict[str, list[Bar]], dict[str, dict[object, float]], dict[str, list[Bar]]]:
    if not hit_symbols:
        return {}, {}, {}
    bars_15m, raw_low_15m = hooks.build_bars(
        panel_15m, hit_symbols, _BAR_TIMEFRAME, ALPHA_SWING_CALIBRATION_LOOKBACK_BARS_15M,
    )
    bars_1d: dict[str, list[Bar]] = {}
    if panel_1d is not None:
        bars_1d, _ = hooks.build_bars(panel_1d, hit_symbols, "1d", None)
    return bars_15m, raw_low_15m, bars_1d


def _project_swing_events(
    events: Sequence[MaterializedSwingEvent], event_cls: Callable[..., object],
) -> tuple[object, ...]:
    if event_cls is MaterializedSwingEvent:
        return tuple(events)
    return tuple(
        event_cls(
            symbol=ev.symbol, start_ns=ev.start_ns, end_ns=ev.end_ns,
            horizon_sessions=ev.horizon_sessions, score=ev.score,
            benchmark_return_pct=ev.benchmark_return_pct,
        )
        for ev in events
    )


def _prepare_single_bucket_task(
    hooks: AlphaSwingPanelHooks, bucket_key: tuple[str, str], event_plan: AlphaSwingEventPlan,
    bar_bundle: tuple[dict[str, list[Bar]], dict[str, dict[object, float]], dict[str, list[Bar]]],
    options: AlphaSwingRunOptions,
) -> tuple[dict[str, object] | None, tuple[object, dict[str, object]] | None]:
    bars_15m, raw_low_15m, bars_1d = bar_bundle
    vb_s, lb_s = bucket_key
    daily_evs = event_plan.events_by_bucket.get((vb_s, lb_s), ())
    cond_evs = _project_swing_events(materialize_15m_swing_events(daily_evs, bars_15m), hooks.event_cls)
    b_syms = sorted({ev.symbol for ev in cond_evs if ev.symbol in bars_15m})
    if not b_syms or not cond_evs:
        reason = f"EMPTY_ALPHA_SWING_EVENTS: 0 materialized 15m events in ({vb_s}, {lb_s})"
        audit = build_empty_cell_audit(_BAR_TIMEFRAME, reason)
        audit["archetype_id"] = StrategyArchetypeId.ALPHA_SWING_EXECUTION.value
        return None, (hooks.make_empty_result(vb_s, lb_s, audit), audit)
    payload = BucketTaskInput(
        vol_bucket_str=vb_s, liq_bucket_str=lb_s, symbol_bars=_subset_mapping(bars_15m, b_syms),
        raw_low_by_symbol_ts_ns=_subset_mapping(raw_low_15m, b_syms),
        bars_1d_by_symbol=_subset_mapping(bars_1d, b_syms) or None,
        conditional_events=tuple(cond_evs),
        bucket_universe_symbol_count=event_plan.bucket_symbol_counts.get((vb_s, lb_s)),
    )
    return hooks.build_task(payload, options), None


def _prepare_cell_tasks(
    hooks: AlphaSwingPanelHooks,
    event_plan: AlphaSwingEventPlan,
    bar_bundle: tuple[dict[str, list[Bar]], dict[str, dict[object, float]], dict[str, list[Bar]]],
    options: AlphaSwingRunOptions,
) -> tuple[list[dict[str, object]], list[tuple[object, dict[str, object]]]]:
    target_keys = (
        list(options.target_buckets)
        if options.target_buckets is not None
        else list(hooks.all_bucket_keys)
    )
    tasks: list[dict[str, object]] = []
    empty_pairs: list[tuple[object, dict[str, object]]] = []
    for raw_vb, raw_lb in target_keys:
        bkey = (str(raw_vb).strip().upper(), str(raw_lb).strip().upper())
        task, empty_pair = _prepare_single_bucket_task(hooks, bkey, event_plan, bar_bundle, options)
        if task is not None:
            tasks.append(task)
        elif empty_pair is not None:
            empty_pairs.append(empty_pair)
    total_trials = sum(
        max(1, len(t["candidate_param_grid"])) * max(1, len(t["execution_spec_grid"]))
        for t in tasks
    )
    for task in tasks:
        task["total_family_trials"] = max(1, total_trials)
    return tasks, empty_pairs


def _record_completed_cell(
    hooks: AlphaSwingPanelHooks,
    cell_res: object,
    audit_sum: Mapping[str, object],
    options: AlphaSwingRunOptions,
    state: tuple[list[object], list[object]],
) -> None:
    collected, departing = state
    dep_rec = hooks.record_outcome(cell_res, audit_sum, options)
    if dep_rec is not None:
        departing.append(dep_rec)
    collected.append(cell_res)
    if options.on_cell_complete is not None:
        options.on_cell_complete(cell_res)


def _execute_parallel(
    hooks: AlphaSwingPanelHooks,
    tasks: Sequence[dict[str, object]],
    options: AlphaSwingRunOptions,
    state: tuple[list[object], list[object]],
    max_workers: int,
) -> None:
    mp_ctx = multiprocessing.get_context("spawn")
    with concurrent.futures.ProcessPoolExecutor(
        max_workers=max_workers,
        mp_context=mp_ctx,
    ) as executor:
        futures = [executor.submit(hooks.worker_fn, task) for task in tasks]
        try:
            for fut in concurrent.futures.as_completed(futures):
                raw = fut.result()
                cell_res = hooks.make_worker_result(raw)
                _record_completed_cell(hooks, cell_res, raw[5], options, state)
        except Exception:
            for pending in futures:
                pending.cancel()
            raise


def run_alpha_swing_panel_calibration(
    hooks: AlphaSwingPanelHooks,
    event_plan: AlphaSwingEventPlan,
    panel_15m: PanelSlice,
    panel_1d: PanelSlice | None,
    options: AlphaSwingRunOptions,
) -> object:
    """Execute full-bucket causal `ALPHA_SWING_EXECUTION` calibration on targeted `15m` bars."""
    bar_bundle = _materialize_panels(hooks, event_plan.hit_symbols, panel_15m, panel_1d)
    tasks, empty_pairs = _prepare_cell_tasks(hooks, event_plan, bar_bundle, options)
    collected: list[object] = []
    departing: list[object] = []
    for empty_res, empty_audit in empty_pairs:
        _record_completed_cell(hooks, empty_res, empty_audit, options, (collected, departing))
    max_workers = min(_MAX_WORKERS, os.cpu_count() or 1)
    if max_workers > 1 and len(tasks) > 1 and hooks.can_parallelize:
        _execute_parallel(hooks, tasks, options, (collected, departing), max_workers)
    else:
        for task in tasks:
            cell_res, audit_sum = hooks.run_serial(task, options)
            _record_completed_cell(hooks, cell_res, audit_sum, options, (collected, departing))
    return hooks.finalize_summary(collected, departing, event_plan, options)


def _check_non_h0_candidate_failures(
    st: Mapping[str, object],
    r_stats: object,
    sig_alpha: float,
) -> list[str]:
    fails: list[str] = []
    delta_r = float(st["mean_delta_r"])
    if not math.isfinite(delta_r) or delta_r <= 0.0:
        fails.append(f"delta_vs_H0={delta_r:.4f} <= 0.0")
    t_nw = float(st["t_nw"])
    t_crit = float(getattr(r_stats, "t_alpha_crit", 0.0))
    if not (math.isfinite(t_nw) and math.isfinite(t_crit)) or t_nw < t_crit:
        fails.append(f"t_clustered={t_nw:.3f} < t_crit({sig_alpha:.2f})={t_crit:.3f}")
    if not bool(st["by_passed"]):
        fails.append(f"BY-FDR q={float(st['by_q']):.4f} > {sig_alpha:.2f}")
    if not bool(st["cleared_h0_hysteresis"]):
        hurdle_tot = float(getattr(r_stats, "by_fdr_hurdle_delta_r", 0.0)) + float(
            getattr(r_stats, "h0_hysteresis_margin_r", 0.0),
        )
        fails.append(
            f"H0_HYSTERESIS_NOT_CLEARED: delta={delta_r:.4f}"
            f" <= hurdle+1SE={hurdle_tot:.4f}",
        )
    return fails


def _resolve_stress_failures(
    rep: object | None,
    st: Mapping[str, object],
    max_missed: float,
) -> tuple[list[str], float]:
    lim_res = getattr(rep, "limit_collar_missed_fill_result", None) if rep is not None else None
    eff_missed = float(lim_res.observed_value) if lim_res is not None else float(st["missed_rate"])
    fails: list[str] = []
    if not math.isfinite(eff_missed) or eff_missed > max_missed + 1e-9:
        fails.append(f"missed_fill_rate={eff_missed:.4f} > {max_missed:.2f}")
    if rep is not None and not bool(getattr(rep, "passed", False)):
        fails.extend(getattr(rep, "failure_reasons", ()))
    return fails, eff_missed


def build_conditional_candidate_failures(
    spec_pair: tuple[object, object],
    st: Mapping[str, object],
    rep: object | None,
    hurdle_info: tuple[float, float, bool],
    limits: tuple[int, float, int, int, float],
) -> tuple[list[str], float]:
    """Evaluate per-candidate failure list and effective missed-fill rate."""
    s_key, h0_key = spec_pair
    eff_hurdle_r, _mean_bench_r, has_bench = hurdle_info
    min_trades, max_missed, indep_days, min_indep_days, sig_alpha = limits
    filled_trades = int(st["filled_count"])
    fails: list[str] = []
    if filled_trades < min_trades:
        fails.append(f"Insufficient filled OOS trades={filled_trades} < {min_trades}")
    mean_r = float(st["mean_r"])
    if not (math.isfinite(mean_r) and math.isfinite(eff_hurdle_r)) or mean_r <= eff_hurdle_r:
        fails.append(f"OOS mean_r={mean_r:.4f} <= hurdle_r={eff_hurdle_r:.4f}")
    if indep_days < min_indep_days and (s_key != h0_key or has_bench):
        fails.append(f"INSUFFICIENT_INDEPENDENT_TRADING_DAYS: {indep_days} < {min_indep_days}")
    if s_key != h0_key:
        fails.extend(_check_non_h0_candidate_failures(st, st["delta_stats"], sig_alpha))
    stress_fails, eff_missed = _resolve_stress_failures(rep, st, max_missed)
    fails.extend(stress_fails)
    return fails, eff_missed


def resolve_panel_context_overrides(
    pending_ctx: object | None,
    explicit: Mapping[str, object],
    defaults: tuple[int, object],
) -> dict[str, object]:
    """Merge explicit `calibrate_regime_cell` kwargs with optional `_PanelCalibrationContext`."""
    default_horizon, default_sys_cfg = defaults
    out: dict[str, object] = {}
    for key in (
        "execution_spec_grid",
        "bars_1m_by_symbol",
        "bars_1d_by_symbol",
        "alpha_scores_by_symbol",
        "conditional_events",
        "total_family_trials",
        "quarter_label",
        "as_of_date",
    ):
        val = explicit.get(key)
        out[key] = val if val is not None else getattr(pending_ctx, key, None)
    exp_h = int(explicit.get("holding_horizon_sessions", default_horizon))
    out["holding_horizon_sessions"] = (
        int(getattr(pending_ctx, "holding_horizon_sessions", exp_h))
        if pending_ctx is not None and exp_h == default_horizon
        else exp_h
    )
    out["system_config"] = (
        explicit.get("system_config")
        or getattr(pending_ctx, "system_config", None)
        or default_sys_cfg
    )
    out["panel_staging_deferred"] = bool(getattr(pending_ctx, "panel_staging_deferred", False))
    return out


def build_alpha_swing_task_dict(
    bucket_in: BucketTaskInput,
    enums: tuple[type[object], type[object]],
    cal_meta: Mapping[str, object],
    grids: tuple[tuple[dict[str, object], ...], tuple[object, ...]],
    options: AlphaSwingRunOptions,
) -> dict[str, object]:
    """Construct picklable worker/serial cell-task dict for `ALPHA_SWING_EXECUTION`."""
    vol_cls, liq_cls = enums
    cand_grid, exec_grid = grids
    return {
        "vol_bucket": vol_cls(bucket_in.vol_bucket_str),
        "liq_bucket": liq_cls(bucket_in.liq_bucket_str),
        "arch_id": StrategyArchetypeId.ALPHA_SWING_EXECUTION,
        "symbol_bars": bucket_in.symbol_bars,
        "candidate_param_grid": cand_grid,
        "raw_low_by_symbol_ts_ns": bucket_in.raw_low_by_symbol_ts_ns,
        "execution_spec_grid": exec_grid,
        "bars_1m_by_symbol": None,
        "bars_1d_by_symbol": bucket_in.bars_1d_by_symbol,
        "alpha_scores_by_symbol": None,
        "conditional_events": bucket_in.conditional_events,
        "verified_alpha_expectancy_pct": options.verified_alpha_expectancy_pct,
        "bucket_universe_symbol_count": bucket_in.bucket_universe_symbol_count,
        "total_family_trials": len(exec_grid),
        "holding_horizon_sessions": max(1, int(options.holding_horizon_sessions)),
        **cal_meta,
    }


def assemble_quarterly_summary(
    summary_cls: type[_TSummary],
    quarter_date: tuple[str, date],
    final_res: Sequence[object],
    departing_len: int,
    staged_prop: object | None,
) -> _TSummary:
    """Assemble `QuarterlyPanelCalibrationSummary` from finalized cell results."""
    eff_quarter, eff_as_of = quarter_date
    return summary_cls(  # type: ignore[call-arg]
        quarter_label=eff_quarter,
        as_of_date=eff_as_of,
        cells_evaluated=len(final_res),
        cells_retained_h0=sum(1 for r in final_res if getattr(r, "retained_h0", True)),
        cells_departing_h0=sum(1 for r in final_res if not getattr(r, "retained_h0", True)),
        cells_departing_active=departing_len if staged_prop is not None else 0,
        staged_proposal=staged_prop,
        cell_results=tuple(final_res),
    )


def _dedup_failure_reasons(evals: Sequence[object], selected_record: object | None) -> list[str]:
    reasons: list[str] = []
    seen: set[str] = set()
    for ev in evals:
        for raw_r in getattr(ev, "failure_reasons", ()):
            rs = str(raw_r or "").strip()
            if rs and rs not in seen:
                seen.add(rs)
                reasons.append(rs)
    if not reasons and selected_record is None:
        reasons.append("CALIBRATION_GATE_FAILED")
    return reasons


def summarize_cell_calibration_outcome(
    res: object,
    *,
    bar_timeframe: str = _BAR_TIMEFRAME,
) -> dict[str, object]:
    """Build a compact, pickle-safe audit summary for logging & `is_active = FALSE` persistence."""
    evals = list(getattr(res, "evaluated_candidates", ()) or ())
    if not evals:
        return build_empty_cell_audit(bar_timeframe, "NO_CANDIDATES_EVALUATED")
    rep = max(
        evals,
        key=lambda ev: (
            1 if ev.execution_spec.trigger_policy == TriggerPolicy.FIRST_WINDOW_IMMEDIATE else 0,
            int(ev.pooled_sample_trades),
            float(ev.pooled_expectancy_r),
            float(ev.pooled_sharpe),
        ),
    )
    all_reasons = _dedup_failure_reasons(evals, getattr(res, "selected_record", None))
    ev_summaries = [
        {
            "execution_spec": ev.execution_spec.to_dict(),
            "passed": bool(ev.passed),
            "pooled_sample_trades": int(ev.pooled_sample_trades),
            "pooled_expectancy_r": round(float(ev.pooled_expectancy_r), 6),
            "pooled_sharpe": round(float(ev.pooled_sharpe), 6),
            "pooled_dsr": round(float(ev.pooled_dsr), 6),
            "stress_missed_fill_rate": round(float(ev.stress_missed_fill_rate), 6),
            "oos_event_count": int(ev.oos_event_count),
            "failure_reasons": list(ev.failure_reasons),
        }
        for ev in evals
    ]
    eff_tf = str(rep.params.get("bar_timeframe") or bar_timeframe or _BAR_TIMEFRAME)
    return {
        "bar_timeframe": eff_tf,
        "failure_reasons": all_reasons,
        "pooled_sample_trades": int(rep.pooled_sample_trades),
        "pooled_expectancy_r": float(rep.pooled_expectancy_r),
        "pooled_sharpe": float(rep.pooled_sharpe),
        "pooled_dsr": float(rep.pooled_dsr),
        "stress_missed_fill_rate": float(rep.stress_missed_fill_rate),
        "oos_event_count": int(rep.oos_event_count),
        "independent_trading_days": int(getattr(res, "independent_trading_days", 0)),
        "retained_h0": bool(getattr(res, "retained_h0", True)),
        "h0_retention_reason": str(getattr(res, "h0_retention_reason", "") or ""),
        "representative_params": dict(rep.params or {}),
        "evaluated_candidates_summary": ev_summaries,
    }


def persist_failed_cell_audit(
    param_table: object | None,
    *,
    vol_bucket: object,
    liq_bucket: object,
    dominant_style: str,
    audit_summary: Mapping[str, object],
) -> None:
    """Persist `is_active = FALSE` audit row if supported, falling back to `deactivate_cell`."""
    if param_table is None:
        return
    if hasattr(param_table, "upsert_failed_cell_audit"):
        param_table.upsert_failed_cell_audit(
            vol_bucket,
            liq_bucket,
            dominant_style,
            bar_timeframe=str(audit_summary.get("bar_timeframe") or _BAR_TIMEFRAME),
            failure_reasons=audit_summary.get("failure_reasons") or (),
            pooled_sample_trades=int(audit_summary.get("pooled_sample_trades", 0)),
            pooled_expectancy_r=float(audit_summary.get("pooled_expectancy_r", 0.0)),
            pooled_sharpe=float(audit_summary.get("pooled_sharpe", 0.0)),
            pooled_dsr=float(audit_summary.get("pooled_dsr", 0.0)),
            stress_missed_fill_rate=float(audit_summary.get("stress_missed_fill_rate", 1.0)),
            representative_params=audit_summary.get("representative_params"),
            audit_payload={
                "oos_event_count": int(audit_summary.get("oos_event_count", 0)),
                "evaluated_candidates_summary": list(
                    audit_summary.get("evaluated_candidates_summary") or (),
                ),
            },
        )
    elif hasattr(param_table, "deactivate_cell"):
        param_table.deactivate_cell(vol_bucket, liq_bucket, dominant_style)


def log_cell_calibration_outcome(
    *,
    vol_bucket: object,
    liq_bucket: object,
    dominant_style: str,
    selected_record: object | None,
    audit_summary: Mapping[str, object],
) -> None:
    """Emit structured pass/fail log entry for a calibrated `(vol, liq, style)` cell."""
    if selected_record is not None:
        _logger.info(
            "[RegimeCalibrator] PASSED (%s, %s, %s): trades=%d E[R]=%.4f"
            " sharpe=%.4f dsr=%.4f missed=%.4f",
            vol_bucket.value,
            liq_bucket.value,
            dominant_style,
            int(selected_record.pooled_sample_trades),
            float(selected_record.pooled_expectancy_r),
            float(selected_record.pooled_sharpe),
            float(selected_record.pooled_dsr),
            float(selected_record.stress_missed_fill_rate),
        )
    else:
        reasons = list(audit_summary.get("failure_reasons") or ("CALIBRATION_GATE_FAILED",))
        _logger.warning(
            "[RegimeCalibrator] FAILED (%s, %s, %s) -> is_active=FALSE: trades=%d"
            " E[R]=%.4f sharpe=%.4f missed=%.4f reasons=%s",
            vol_bucket.value,
            liq_bucket.value,
            dominant_style,
            int(audit_summary.get("pooled_sample_trades", 0)),
            float(audit_summary.get("pooled_expectancy_r", 0.0)),
            float(audit_summary.get("pooled_sharpe", 0.0)),
            float(audit_summary.get("stress_missed_fill_rate", 1.0)),
            "; ".join(str(r) for r in reasons),
        )


def execute_corrupt_inactive_purge(cur: object) -> int:
    """Delete pre-0038 corrupt `is_active = FALSE` non-staging, non-`CALIBRATION_FAILED` rows."""
    cur.execute(
        """
        DELETE FROM frozen_regime_param_table
        WHERE is_active = FALSE
          AND SPLIT_PART(dominant_style, ':', 1) NOT IN ('QCAL_PENDING', 'QCAL_SNAPSHOT')
          AND COALESCE(stress_report_json->>'audit_status', '') <> 'CALIBRATION_FAILED'
          AND (
              pooled_sample_trades > %s
              OR ABS(pooled_sharpe) > %s
              OR (
                  stress_report_json ? 'symbol_count'
                  AND (stress_report_json->>'symbol_count') ~ '^[0-9]+(\\.[0-9]+)?$'
                  AND (stress_report_json->>'symbol_count')::numeric <= 1
              )
          )
        """,
        (_CORRUPT_SAMPLE_TRADES_CEILING, _CORRUPT_ABS_SHARPE_CEILING),
    )
    return int(cur.rowcount or 0)


def _parse_holdout_row(row: tuple[object, object]) -> tuple[float, float] | None:
    raw_w, raw_exp = row
    if raw_exp is None:
        return None
    try:
        exp_f = float(raw_exp)
        w_f = abs(float(raw_w)) if raw_w is not None else 0.0
    except (TypeError, ValueError):
        return None
    return (w_f, exp_f) if (math.isfinite(exp_f) and math.isfinite(w_f)) else None


def _weighted_mean_edge(active: Sequence[tuple[float, float]]) -> float | None:
    total_w = 0.0
    weighted = 0.0
    for w_f, exp_f in active:
        total_w += w_f
        weighted += w_f * exp_f
    if total_w <= 0.0:
        return None
    avg_exp = weighted / total_w
    return (
        avg_exp
        if (math.isfinite(avg_exp) and 0.0 < avg_exp <= MAX_VERIFIED_ALPHA_EXPECTANCY_PCT)
        else None
    )


def _compute_weighted_edge(rows: Sequence[tuple[object, object]]) -> float | None:
    parsed = [item for row in rows if (item := _parse_holdout_row(row)) is not None]
    if not parsed:
        return None
    pos = [pair for pair in parsed if pair[0] > 0.0]
    active = pos if pos else [(1.0, exp_f) for _, exp_f in parsed]
    return _weighted_mean_edge(active)


def query_authoritative_1d_holdout_edge_pg(
    dsn: str | None,
    *,
    cusum_quarantine_r_h: float,
    min_horizon_bars: int,
) -> float | None:
    """Single canonical PG lookup of weighted `holdout_expectancy_top5` for active `1d/h>=20`."""
    dsn_str = str(dsn or "").strip()
    if not dsn_str.startswith(("postgresql://", "postgres://")):
        return None
    conn = psycopg2.connect(dsn_str, connect_timeout=5)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT ensemble_weight, holdout_expectancy_top5
                FROM alpha_factors
                WHERE lifecycle_state = 'ACTIVE'
                  AND COALESCE(status, 'ACTIVE') = 'ACTIVE'
                  AND passed_is = TRUE
                  AND COALESCE(holdout_contaminated, FALSE) = FALSE
                  AND COALESCE(cusum_neg_drift, 0.0) < %s
                  AND timeframe = '1d'
                  AND COALESCE(horizon_bars, 0) >= %s
                  AND data_source IN ('ALPACA_SIP', 'ALPACA_IEX')
                """,
                (float(cusum_quarantine_r_h), int(min_horizon_bars)),
            )
            rows = cur.fetchall() or []
    finally:
        conn.close()
    return _compute_weighted_edge(rows)
