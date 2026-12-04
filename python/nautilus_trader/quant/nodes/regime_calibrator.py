"""
Offline 3x2 Pooled Regime Panel Calibrator & FrozenRegimeParamTable Repository (SPEC-0006 §2.2).

Replaces pre-market single-stock parameter grid optimization with offline pooled
regime calibration across 3x2 volatility-liquidity buckets:
- Volatility Buckets (`VolBucket`):
  `LOW_VOL` ([0, 1/3)), `MID_VOL` ([1/3, 2/3)), `HIGH_VOL` ([2/3, 1.0])
  computed from 0.5 * Q_hist_252d(ATR_14 / Close) + 0.5 * Q_cross_sec(ATR_14 / Close).
- Liquidity Buckets (`LiqBucket`):
  `HIGH_LIQ_TIGHT_SPREAD` (ADV_60d >= median and spread_bps <= median),
  `LOW_LIQ_WIDE_SPREAD` (otherwise).
- Dominant Style (`dominant_style`):
  Mapped to the 4 pre-audited long-only swing archetypes (`TREND_MOMENTUM`,
  `VOLATILITY_BREAKOUT`, `MEAN_REVERSION`, `ALPHA_SWING_EXECUTION`).
  `STAT_ARB_PAIRS` is physically abolished.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import logging
import math
import multiprocessing
import os
import re
import statistics
import uuid
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from enum import Enum
from typing import Any
from typing import Callable
from typing import Dict
from typing import List
from typing import Mapping
from typing import Sequence
from typing import Tuple
from zoneinfo import ZoneInfo

import psycopg2
from evolution_engine.alpha.stats_gates import MEDIUM_HORIZON_FULL_HOLDOUT_MIN_BARS
from evolution_engine.alpha.stats_gates import apply_benjamini_yekutieli_fdr_gate
from evolution_engine.alpha.stats_gates import compute_by_harmonic_factor
from evolution_engine.alpha.stats_gates import compute_newey_west_long_run_std
from evolution_engine.common.rsi_kill_switches import FLAG_FREEZE_RSI_PROPOSALS
from evolution_engine.common.rsi_kill_switches import is_pg_kill_switch_active
from evolution_engine.config_center.envelope import load_envelope
from evolution_engine.config_center.schema import SystemConfig
from evolution_engine.db.dsn import resolve_database_dsn
from market_data_service.pipeline.us_equity_universe import get_gics_sector_map
from market_data_service.store.clickhouse_store import _MIN_TRADABLE_RAW_PRICE
from psycopg2.extras import Json
from scipy.stats import t as _student_t

from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.quant.contracts.models import PENNY_TICK_RULE_612
from nautilus_trader.quant.contracts.models import ArchetypeStrategyConfig
from nautilus_trader.quant.contracts.models import ExecAlgorithm
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import MarketableLimitCollar
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.contracts.models import TriggerPolicy
from nautilus_trader.quant.contracts.models import default_limit_collar_atr_for_archetype
from nautilus_trader.quant.contracts.models import rule_612_tick_size
from nautilus_trader.quant.nodes.alpha_swing_events import (
    ALPHA_SWING_CALIBRATION_LOOKBACK_BARS_15M as ALPHA_SWING_CALIBRATION_LOOKBACK_BARS_15M,
)
from nautilus_trader.quant.nodes.alpha_swing_events import (
    ALPHA_SWING_CALIBRATION_LOOKBACK_SESSIONS as ALPHA_SWING_CALIBRATION_LOOKBACK_SESSIONS,
)
from nautilus_trader.quant.nodes.alpha_swing_events import (
    AlphaSwingDailyEvent as AlphaSwingDailyEvent,
)
from nautilus_trader.quant.nodes.alpha_swing_events import (
    AlphaSwingEventPlan as AlphaSwingEventPlan,
)
from nautilus_trader.quant.nodes.alpha_swing_events import (
    AlphaSwingPlanRequest as AlphaSwingPlanRequest,
)
from nautilus_trader.quant.nodes.alpha_swing_events import (
    materialize_15m_swing_events as materialize_15m_swing_events,
)
from nautilus_trader.quant.nodes.alpha_swing_events import (
    normalize_equity_symbol as normalize_equity_symbol,
)
from nautilus_trader.quant.nodes.alpha_swing_events import (
    plan_causal_alpha_swing_events as plan_causal_alpha_swing_events,
)
from nautilus_trader.quant.nodes.alpha_swing_events import resolve_event_window_plan_item
from nautilus_trader.quant.nodes.alpha_swing_gates import (
    MAX_VERIFIED_ALPHA_EXPECTANCY_PCT as MAX_VERIFIED_ALPHA_EXPECTANCY_PCT,
)
from nautilus_trader.quant.nodes.alpha_swing_gates import (
    AlphaSwingRunOptions as AlphaSwingRunOptions,
)
from nautilus_trader.quant.nodes.alpha_swing_gates import (
    AlphaSwingStressMetrics as AlphaSwingStressMetrics,
)
from nautilus_trader.quant.nodes.alpha_swing_gates import build_alpha_swing_audit_payload
from nautilus_trader.quant.nodes.alpha_swing_gates import compute_session_clustered_benchmark_hurdle
from nautilus_trader.quant.nodes.alpha_swing_gates import evaluate_h0_conditional_viability
from nautilus_trader.quant.nodes.alpha_swing_panel import AlphaSwingPanelHooks
from nautilus_trader.quant.nodes.alpha_swing_panel import BucketTaskInput
from nautilus_trader.quant.nodes.alpha_swing_panel import assemble_quarterly_summary
from nautilus_trader.quant.nodes.alpha_swing_panel import build_alpha_swing_candidate_grid
from nautilus_trader.quant.nodes.alpha_swing_panel import build_alpha_swing_task_dict
from nautilus_trader.quant.nodes.alpha_swing_panel import build_conditional_candidate_failures
from nautilus_trader.quant.nodes.alpha_swing_panel import build_empty_cell_audit
from nautilus_trader.quant.nodes.alpha_swing_panel import execute_corrupt_inactive_purge
from nautilus_trader.quant.nodes.alpha_swing_panel import (
    log_cell_calibration_outcome as _log_cell_calibration_outcome,
)
from nautilus_trader.quant.nodes.alpha_swing_panel import (
    persist_failed_cell_audit as _persist_failed_cell_audit,
)
from nautilus_trader.quant.nodes.alpha_swing_panel import (
    query_authoritative_1d_holdout_edge_pg as query_authoritative_1d_holdout_edge_pg,
)
from nautilus_trader.quant.nodes.alpha_swing_panel import resolve_panel_context_overrides
from nautilus_trader.quant.nodes.alpha_swing_panel import run_alpha_swing_panel_calibration
from nautilus_trader.quant.nodes.alpha_swing_panel import (
    summarize_cell_calibration_outcome as _summarize_cell_calibration_outcome,
)
from nautilus_trader.quant.nodes.backtest_runner import MAX_LIMIT_COLLAR_MISSED_FILL_RATE
from nautilus_trader.quant.nodes.backtest_runner import IsomorphicBacktestRunner
from nautilus_trader.quant.nodes.backtest_runner import StressFalsificationReport
from nautilus_trader.quant.nodes.backtest_runner import StressFalsifier
from nautilus_trader.quant.nodes.backtest_runner import _bar_step_ns
from nautilus_trader.quant.nodes.backtest_runner import _normal_ppf
from nautilus_trader.quant.nodes.backtest_runner import _sort_bars_deterministic
from nautilus_trader.quant.nodes.backtest_runner import compute_per_period_deflated_sharpe_ratio
from nautilus_trader.quant.nodes.backtest_runner import compute_rth_bar_close_ns
from nautilus_trader.quant.strategies.empirical import empirical_rank_quantile
from nautilus_trader.quant.strategies.empirical import rolling_atr
from nautilus_trader.quant.strategies.empirical import rolling_linear_slope
from nautilus_trader.quant.strategies.empirical import rolling_mad_zscore
from nautilus_trader.quant.strategies.empirical import rolling_mean
from nautilus_trader.quant.strategies.empirical import rolling_std
from nautilus_trader.quant.strategies.empirical import rolling_vwap


ET_TZ = ZoneInfo("America/New_York")
logger = logging.getLogger(__name__)
MIN_POOLED_REGIME_SAMPLE_TRADES: int = 100
VOL_BUCKET_LOWER_TERTILE: float = 1.0 / 3.0
VOL_BUCKET_UPPER_TERTILE: float = 2.0 / 3.0
LIQ_BUCKET_MEDIAN_QUANTILE: float = 0.50
MIN_EQUITY_TICK_USD: float = float(PENNY_TICK_RULE_612)
MIN_TRADABLE_STOCK_PRICE_USD: float = float(_MIN_TRADABLE_RAW_PRICE)
DEFAULT_SWING_HORIZON_SESSIONS: int = 5
ONE_SIDED_ALPHA_005_CRITICAL_T: float = _normal_ppf(0.95)
TOTAL_3X2_REGIME_CELLS: int = 3 * 2 * len(StrategyArchetypeId)
MAX_QUARTERLY_CALIBRATOR_SPECS: int = 12
MIN_QUARTERLY_INDEPENDENT_TRADING_DAYS: int = 60
# 100 RTH sessions x 26 15m bars/session (= 2600 bars) retains >= 60 independent OOS trading days
# after indicator warmup (ceil(78/26) = 3 sessions), h=5 horizon tail (5 sessions), and 30%
# anchored walk-forward IS (ceil(60 / 0.70) + 3 + 5 = 94 <= 100 sessions).
QUARTERLY_REGIME_CALIBRATION_LOOKBACK_SESSIONS: int = 100
QUARTERLY_REGIME_CALIBRATION_LOOKBACK_BARS_15M: int = QUARTERLY_REGIME_CALIBRATION_LOOKBACK_SESSIONS * 26
QUARTERLY_REGIME_CALIBRATION_LOOKBACK_BARS_1M: int = QUARTERLY_REGIME_CALIBRATION_LOOKBACK_SESSIONS * 390

QUARTERLY_PROPOSAL_STATUS_PENDING: str = "PENDING_APPROVAL"
QUARTERLY_PROPOSAL_STATUS_APPROVED: str = "APPROVED"
QUARTERLY_PROPOSAL_STATUS_REJECTED: str = "REJECTED"
QUARTERLY_PROPOSAL_STATUS_ROLLED_BACK: str = "ROLLED_BACK"

_QCAL_PENDING_STYLE_PREFIX: str = "QCAL_PENDING:"
_QCAL_SNAPSHOT_STYLE_PREFIX: str = "QCAL_SNAPSHOT:"
_NON_HUMAN_APPROVER_RE = re.compile(
    r"^(system|bot|auto|ai|llm|agent|claude|gemini|codex|gpt|opencode|antigravity|operator:lan|rsi|flywheel)([:_\-\s].*)?$",
    re.IGNORECASE,
)
_ARCHETYPE_SHORT_CODE: Dict[StrategyArchetypeId, str] = {
    StrategyArchetypeId.TREND_MOMENTUM: "TM",
    StrategyArchetypeId.VOLATILITY_BREAKOUT: "VB",
    StrategyArchetypeId.MEAN_REVERSION: "MR",
    StrategyArchetypeId.ALPHA_SWING_EXECUTION: "AS",
}


class QuarterlyProposalBlockedError(RuntimeError):
    """Raised fail-closed when `FREEZE_RSI_PROPOSALS=TRUE` blocks staging a quarterly calibration proposal."""


class QuarterlyProposalStateError(ValueError):
    """Raised fail-closed on invalid L2 approval, rejection, or rollback transitions."""


def resolve_significance_alpha(system_config: SystemConfig | None = None) -> float:
    """Resolve explicit `learning.significance_alpha` (never derived from `1 - min_dsr`; `DQ4`/`S5`)."""
    cfg = system_config if system_config is not None else SystemConfig()
    alpha = float(cfg.learning.significance_alpha)
    if not math.isfinite(alpha) or alpha <= 0.0 or alpha > 0.05:
        raise ValueError(
            f"learning.significance_alpha must be finite in (0, 0.05], got {alpha!r}"
        )
    return alpha


def resolve_min_independent_trading_days(system_config: SystemConfig | None = None) -> int:
    """Resolve minimum independent trading days per regime cell before departing from `H0` (`>= 60`)."""
    cfg = system_config if system_config is not None else SystemConfig()
    return max(MIN_QUARTERLY_INDEPENDENT_TRADING_DAYS, int(cfg.validation.min_oos_sessions))


def resolve_calendar_quarter(as_of_date: date) -> Tuple[str, date]:
    """Return `(quarter_label, quarter_start_date)` (e.g. `('2026Q2', date(2026, 4, 1))`)."""
    q_num = ((int(as_of_date.month) - 1) // 3) + 1
    q_start_month = (q_num - 1) * 3 + 1
    return f"{as_of_date.year}Q{q_num}", date(as_of_date.year, q_start_month, 1)


def _default_limit_collar_pct() -> Decimal:
    return Decimal(str(SystemConfig().execution.limit_collar_pct)).quantize(Decimal("0.0001"))


H0_EXECUTION_SPEC: ExecutionSpec = ExecutionSpec(
    trigger_policy=TriggerPolicy.FIRST_WINDOW_IMMEDIATE,
    exec_algorithm=ExecAlgorithm.COLLARED_TWAP,
    window_quantile=None,
    bar_timeframe="15m",
)

DEFAULT_EXECUTION_SPEC_GRID: Tuple[ExecutionSpec, ...] = (
    H0_EXECUTION_SPEC,
    ExecutionSpec(
        trigger_policy=TriggerPolicy.HYBRID_15M_1M_BREAKOUT,
        exec_algorithm=ExecAlgorithm.DIRECT_COLLARED_LIMIT,
        window_quantile=Decimal("0.50"),
        bar_timeframe="15m",
    ),
    ExecutionSpec(
        trigger_policy=TriggerPolicy.HYBRID_15M_1M_BREAKOUT,
        exec_algorithm=ExecAlgorithm.DIRECT_COLLARED_LIMIT,
        window_quantile=Decimal("0.75"),
        bar_timeframe="15m",
    ),
    ExecutionSpec(
        trigger_policy=TriggerPolicy.HYBRID_15M_1M_BREAKOUT,
        exec_algorithm=ExecAlgorithm.COLLARED_TWAP,
        window_quantile=Decimal("0.50"),
        bar_timeframe="15m",
    ),
    ExecutionSpec(
        trigger_policy=TriggerPolicy.HYBRID_15M_1M_BREAKOUT,
        exec_algorithm=ExecAlgorithm.COLLARED_TWAP,
        window_quantile=Decimal("0.75"),
        bar_timeframe="15m",
    ),
    ExecutionSpec(
        trigger_policy=TriggerPolicy.INTRADAY_AVWAP_PULLBACK,
        exec_algorithm=ExecAlgorithm.DIRECT_COLLARED_LIMIT,
        window_quantile=None,
        bar_timeframe="15m",
    ),
)


def normalize_quarterly_spec_grid(
    raw_specs: Sequence[ExecutionSpec | Mapping[str, Any]] | None,
    *,
    bar_timeframe: str = "15m",
    default_specs: Sequence[ExecutionSpec] = DEFAULT_EXECUTION_SPEC_GRID,
    max_specs: int = MAX_QUARTERLY_CALIBRATOR_SPECS,
) -> Tuple[ExecutionSpec, ...]:
    """Normalize and bound the quarterly discrete spec grid to `<= 12` specs with `H0` strictly at index 0."""
    eff_cap = int(max_specs)
    if eff_cap < 1 or eff_cap > MAX_QUARTERLY_CALIBRATOR_SPECS:
        raise ValueError(
            f"max_specs must be in [1, {MAX_QUARTERLY_CALIBRATOR_SPECS}], got {max_specs!r}"
        )
    tf = str(bar_timeframe or "15m").strip() or "15m"
    h0_spec = ExecutionSpec(
        trigger_policy=TriggerPolicy.FIRST_WINDOW_IMMEDIATE,
        exec_algorithm=ExecAlgorithm.COLLARED_TWAP,
        window_quantile=None,
        bar_timeframe=tf,
    )
    out: List[ExecutionSpec] = [h0_spec]
    src = raw_specs if raw_specs is not None else default_specs
    for es in src:
        norm_es = (
            replace(es, bar_timeframe=tf)
            if isinstance(es, ExecutionSpec)
            else ExecutionSpec.from_dict(es, default_bar_timeframe=tf)
        )
        if norm_es not in out:
            out.append(norm_es)
    if len(out) > eff_cap:
        raise ValueError(
            f"Quarterly regime calibrator spec grid exceeds MAX_QUARTERLY_CALIBRATOR_SPECS={eff_cap}: "
            f"received {len(out)} unique specs including H0 anchor"
        )
    return tuple(out)


@dataclass(frozen=True)
class SessionClusteredDeltaStats:
    """Session-clustered and HAC-robust paired delta statistics vs `H0` with empirical 1-SE hysteresis (`I6.2`/`S5`)."""

    independent_trading_days: int
    mean_delta_r: float
    cluster_se: float
    hac_se: float
    effective_se: float
    t_stat: float
    p_value: float
    significance_alpha: float
    t_alpha_crit: float
    t_by_crit: float
    by_fdr_hurdle_delta_r: float
    h0_hysteresis_margin_r: float
    cleared_h0_hysteresis: bool


def compute_session_clustered_delta_stats(
    deltas_by_session: Mapping[date, Sequence[float]] | Sequence[Tuple[date, Sequence[float]]],
    *,
    horizon_sessions: int = 1,
    significance_alpha: float | None = None,
    family_trials: int = 1,
    rank_k: int = 1,
    min_independent_trading_days: int | None = None,
    system_config: SystemConfig | None = None,
) -> SessionClusteredDeltaStats:
    """
    Compute session-clustered SE + Bartlett HAC SE + empirical Breiman 1-SE `H0` hysteresis hurdle (`S5`/`R9`).

    Groups paired deltas `R_pi - R_H0` by NY session date (eliminating same-day cross-sectional
    pseudo-replication), takes `effective_se = max(cluster_se, hac_se)` across the `G` distinct
    trading days, evaluates one-sided Student-`t_{G-1}` significance at `learning.significance_alpha`,
    and requires outperformance strictly beyond `by_fdr_hurdle_delta_r + effective_se` (empirical
    1-SE hysteresis margin — zero hardcoded static thresholds).
    """
    eff_alpha = (
        float(significance_alpha)
        if significance_alpha is not None
        else resolve_significance_alpha(system_config)
    )
    if not math.isfinite(eff_alpha) or eff_alpha <= 0.0 or eff_alpha > 0.05:
        raise ValueError(f"significance_alpha must be in (0, 0.05], got {eff_alpha!r}")
    min_days = (
        max(1, int(min_independent_trading_days))
        if min_independent_trading_days is not None
        else resolve_min_independent_trading_days(system_config)
    )

    items = (
        sorted(deltas_by_session.items(), key=lambda kv: kv[0])
        if isinstance(deltas_by_session, Mapping)
        else sorted(deltas_by_session, key=lambda kv: kv[0])
    )
    session_means: List[float] = []
    for _d_key, raw_vals in items:
        clean = [float(v) for v in raw_vals if math.isfinite(float(v))]
        if clean:
            session_means.append(float(statistics.fmean(clean)))

    n_days = len(session_means)
    mean_delta = float(statistics.fmean(session_means)) if session_means else 0.0
    if n_days < 2:
        return SessionClusteredDeltaStats(
            independent_trading_days=n_days,
            mean_delta_r=mean_delta,
            cluster_se=float("inf"),
            hac_se=float("inf"),
            effective_se=float("inf"),
            t_stat=0.0,
            p_value=1.0,
            significance_alpha=eff_alpha,
            t_alpha_crit=float("inf"),
            t_by_crit=float("inf"),
            by_fdr_hurdle_delta_r=float("inf"),
            h0_hysteresis_margin_r=float("inf"),
            cleared_h0_hysteresis=False,
        )

    df = n_days - 1
    t_alpha_crit = float(_student_t.ppf(1.0 - eff_alpha, df))
    m_eff = max(1, int(family_trials))
    k_eff = max(1, min(m_eff, int(rank_k)))
    by_denom = float(m_eff) * float(compute_by_harmonic_factor(m_eff))
    alpha_by = max(1e-12, min(eff_alpha, (eff_alpha * float(k_eff)) / max(1.0, by_denom)))
    t_by_crit = float(_student_t.ppf(1.0 - alpha_by, df))

    cluster_std = float(statistics.stdev(session_means))
    cluster_se = cluster_std / math.sqrt(float(n_days))
    nw_lr_std = float(
        compute_newey_west_long_run_std(
            session_means,
            horizon_bars=max(1, int(horizon_sessions)),
        )
    )
    hac_se = nw_lr_std / math.sqrt(float(n_days))
    effective_se = max(cluster_se, hac_se)

    if not math.isfinite(effective_se) or effective_se <= 1e-18:
        return SessionClusteredDeltaStats(
            independent_trading_days=n_days,
            mean_delta_r=mean_delta,
            cluster_se=cluster_se,
            hac_se=hac_se,
            effective_se=0.0,
            t_stat=0.0,
            p_value=1.0,
            significance_alpha=eff_alpha,
            t_alpha_crit=t_alpha_crit,
            t_by_crit=t_by_crit,
            by_fdr_hurdle_delta_r=float("inf"),
            h0_hysteresis_margin_r=float("inf"),
            cleared_h0_hysteresis=False,
        )

    t_stat = mean_delta / effective_se
    p_value = float(max(0.0, min(1.0, float(_student_t.sf(t_stat, df)))))
    by_fdr_hurdle_delta_r = t_by_crit * effective_se
    # Breiman 1-SE empirical hysteresis band beyond the BY-FDR significance hurdle (zero R9 magic numbers).
    h0_hysteresis_margin_r = effective_se
    cleared_hyst = bool(
        n_days >= min_days
        and mean_delta > 0.0
        and t_stat >= t_alpha_crit
        and mean_delta > (by_fdr_hurdle_delta_r + h0_hysteresis_margin_r)
    )
    return SessionClusteredDeltaStats(
        independent_trading_days=n_days,
        mean_delta_r=mean_delta,
        cluster_se=cluster_se,
        hac_se=hac_se,
        effective_se=effective_se,
        t_stat=t_stat,
        p_value=p_value,
        significance_alpha=eff_alpha,
        t_alpha_crit=t_alpha_crit,
        t_by_crit=t_by_crit,
        by_fdr_hurdle_delta_r=by_fdr_hurdle_delta_r,
        h0_hysteresis_margin_r=h0_hysteresis_margin_r,
        cleared_h0_hysteresis=cleared_hyst,
    )


class VolBucket(str, Enum):
    """3-tier composite volatility regime bucket (`[0, 33%)`, `[33%, 67%)`, `[67%, 100%]`)."""

    LOW_VOL = "LOW_VOL"
    MID_VOL = "MID_VOL"
    HIGH_VOL = "HIGH_VOL"


class LiqBucket(str, Enum):
    """2-tier liquidity & microstructure spread regime bucket."""

    HIGH_LIQ_TIGHT_SPREAD = "HIGH_LIQ_TIGHT_SPREAD"
    LOW_LIQ_WIDE_SPREAD = "LOW_LIQ_WIDE_SPREAD"


_STYLE_TO_ARCHETYPE: Dict[str, StrategyArchetypeId] = {
    "TREND_MOMENTUM": StrategyArchetypeId.TREND_MOMENTUM,
    "MOMENTUM": StrategyArchetypeId.TREND_MOMENTUM,
    "TREND": StrategyArchetypeId.TREND_MOMENTUM,
    "VOLATILITY_BREAKOUT": StrategyArchetypeId.VOLATILITY_BREAKOUT,
    "VOL_BREAKOUT": StrategyArchetypeId.VOLATILITY_BREAKOUT,
    "BREAKOUT": StrategyArchetypeId.VOLATILITY_BREAKOUT,
    "VOLATILITY": StrategyArchetypeId.VOLATILITY_BREAKOUT,
    "MEAN_REVERSION": StrategyArchetypeId.MEAN_REVERSION,
    "REVERSAL": StrategyArchetypeId.MEAN_REVERSION,
    "MEAN_REV": StrategyArchetypeId.MEAN_REVERSION,
    "ALPHA_SWING_EXECUTION": StrategyArchetypeId.ALPHA_SWING_EXECUTION,
    "ALPHA_SWING": StrategyArchetypeId.ALPHA_SWING_EXECUTION,
}


def compute_composite_vol_quantile(
    hist_252d_vol_quantile: float | Decimal,
    cross_sec_vol_quantile: float | Decimal,
) -> float:
    r"""Computes $Q_{\text{vol}, i, t} = 0.5 \cdot Q_{\text{hist\_252d}}(\text{ATR}_{14}/C) + 0.5 \cdot Q_{\text{cross\_sec}}(\text{ATR}_{14}/C)$."""
    q_hist = min(1.0, max(0.0, float(hist_252d_vol_quantile)))
    q_cs = min(1.0, max(0.0, float(cross_sec_vol_quantile)))
    return 0.5 * q_hist + 0.5 * q_cs


def classify_vol_bucket(composite_vol_quantile: float | Decimal) -> VolBucket:
    """Maps a composite volatility quantile in `[0.0, 1.0]` to its tertile `VolBucket`."""
    q = min(1.0, max(0.0, float(composite_vol_quantile)))
    if q < VOL_BUCKET_LOWER_TERTILE:
        return VolBucket.LOW_VOL
    if q < VOL_BUCKET_UPPER_TERTILE:
        return VolBucket.MID_VOL
    return VolBucket.HIGH_VOL


def classify_liq_bucket(
    *,
    adv_60d_quantile: float | Decimal = 0.50,
    spread_bps_quantile: float | Decimal = 0.50,
) -> LiqBucket:
    """Maps 60d ADV quantile and spread_bps quantile to a 2-tier `LiqBucket`."""
    adv_q = min(1.0, max(0.0, float(adv_60d_quantile)))
    spread_q = min(1.0, max(0.0, float(spread_bps_quantile)))
    if adv_q >= LIQ_BUCKET_MEDIAN_QUANTILE and spread_q <= LIQ_BUCKET_MEDIAN_QUANTILE:
        return LiqBucket.HIGH_LIQ_TIGHT_SPREAD
    return LiqBucket.LOW_LIQ_WIDE_SPREAD


def resolve_archetype_for_dominant_style(
    dominant_style: str | StrategyArchetypeId,
) -> StrategyArchetypeId:
    """Resolves a dominant factor style label or archetype name to `StrategyArchetypeId`."""
    if isinstance(dominant_style, StrategyArchetypeId):
        return dominant_style
    norm = str(dominant_style or "").strip().upper()
    if norm in _STYLE_TO_ARCHETYPE:
        return _STYLE_TO_ARCHETYPE[norm]
    raise ValueError(
        f"Unsupported dominant_style {dominant_style!r}; expected one of "
        f"{sorted(_STYLE_TO_ARCHETYPE.keys())}"
    )


def classify_3x2_regime_bucket(
    *,
    hist_252d_vol_quantile: float | Decimal,
    cross_sec_vol_quantile: float | Decimal,
    adv_60d_quantile: float | Decimal,
    spread_bps_quantile: float | Decimal,
    dominant_style: str | StrategyArchetypeId,
) -> Tuple[VolBucket, LiqBucket, str, StrategyArchetypeId]:
    """Deterministically classifies a stock/day into `(VolBucket, LiqBucket, dominant_style, StrategyArchetypeId)`."""
    comp_vol_q = compute_composite_vol_quantile(
        hist_252d_vol_quantile,
        cross_sec_vol_quantile,
    )
    vol_b = classify_vol_bucket(comp_vol_q)
    liq_b = classify_liq_bucket(
        adv_60d_quantile=adv_60d_quantile,
        spread_bps_quantile=spread_bps_quantile,
    )
    arch_id = resolve_archetype_for_dominant_style(dominant_style)
    style_key = (
        dominant_style.value
        if isinstance(dominant_style, StrategyArchetypeId)
        else str(dominant_style).strip().upper()
    )
    return vol_b, liq_b, style_key, arch_id


_TF_BAR_SPECS: Dict[str, Tuple[str, int, int]] = {
    "1m": ("1-MINUTE-LAST-EXTERNAL", 390, 60_000_000_000),
    "5m": ("5-MINUTE-LAST-EXTERNAL", 78, 300_000_000_000),
    "15m": ("15-MINUTE-LAST-EXTERNAL", 26, 900_000_000_000),
    "1h": ("1-HOUR-LAST-EXTERNAL", 7, 3_600_000_000_000),
    "4h": ("4-HOUR-LAST-EXTERNAL", 2, 14_400_000_000_000),
    "1d": ("1-DAY-LAST-EXTERNAL", 1, 86_400_000_000_000),
}


def _scale_epoch_int(raw_num: int, fallback_ns: int) -> int:
    """Normalize positive epoch integer from s/ms/us/ns to UTC nanoseconds."""
    if raw_num <= 0:
        return fallback_ns
    if raw_num < 100_000_000_000:
        return raw_num * 1_000_000_000
    if raw_num < 100_000_000_000_000:
        return raw_num * 1_000_000
    if raw_num < 100_000_000_000_000_000:
        return raw_num * 1_000
    return raw_num


def _to_epoch_ns(raw_ts: Any, fallback_ns: int) -> int:
    """Convert numeric, datetime, or ISO timestamp to UTC epoch nanoseconds."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return fallback_ns
    if isinstance(raw_ts, datetime):
        dt = raw_ts if raw_ts.tzinfo is not None else raw_ts.replace(tzinfo=UTC)
        return int(round(dt.astimezone(UTC).timestamp() * 1_000_000_000))
    if hasattr(raw_ts, "__index__"):
        return _scale_epoch_int(int(raw_ts), fallback_ns)
    if isinstance(raw_ts, str):
        txt = raw_ts.strip()
        if not txt:
            return fallback_ns
        if txt.isdigit():
            return _scale_epoch_int(int(txt), fallback_ns)
        try:
            iso_txt = (txt[:-1] + "+00:00") if txt.endswith("Z") else txt
            dt = datetime.fromisoformat(iso_txt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return int(round(dt.astimezone(UTC).timestamp() * 1_000_000_000))
        except ValueError:
            try:
                raw_num = float(txt)
            except ValueError:
                return fallback_ns
    elif isinstance(raw_ts, float) or hasattr(raw_ts, "__float__"):
        try:
            raw_num = float(raw_ts)
        except (TypeError, ValueError):
            return fallback_ns
    else:
        return fallback_ns

    if not math.isfinite(raw_num) or raw_num <= 0.0:
        return fallback_ns
    if raw_num < 1e11:
        return int(round(raw_num * 1_000_000_000))
    if raw_num < 1e14:
        return int(round(raw_num * 1_000_000))
    if raw_num < 1e17:
        return int(round(raw_num * 1_000))
    return int(round(raw_num))


def _build_monotonic_ts_ns(raw_timestamps: Sequence[Any], step_ns: int) -> List[int]:
    """Convert raw bar-open timestamps into strictly increasing canonical NYSE RTH close nanoseconds."""
    base_ns = 1_700_000_000_000_000_000
    eff_step = max(1, int(step_ns))
    out: List[int] = []
    prev_ns = 0
    for idx, raw_ts in enumerate(raw_timestamps):
        fallback_ns = (prev_ns + eff_step) if prev_ns > 0 else (base_ns + idx * eff_step)
        open_ns = _to_epoch_ns(raw_ts, fallback_ns)
        ns = compute_rth_bar_close_ns(open_ns, eff_step)
        if prev_ns > 0 and ns <= prev_ns:
            ns = prev_ns + eff_step
        out.append(ns)
        prev_ns = ns
    return out


def _compute_vectorized_rolling_atr(rel_tr_hist: Any, window: int = 14) -> Any:
    """Compute rolling mean of relative true range `(T, N)` via vectorized `np.cumsum`."""
    import numpy as np

    w = max(1, int(window))
    finite_tr = np.isfinite(rel_tr_hist)
    tr_zero = np.where(finite_tr, rel_tr_hist, 0.0)
    csum_tr = np.cumsum(tr_zero, axis=0)
    csum_cnt = np.cumsum(finite_tr.astype(np.int32), axis=0)
    win_sum = np.empty_like(tr_zero, dtype=np.float64)
    win_cnt = np.empty_like(csum_cnt, dtype=np.int32)
    if tr_zero.shape[0] <= w:
        win_sum[:] = csum_tr
        win_cnt[:] = csum_cnt
    else:
        win_sum[:w] = csum_tr[:w]
        win_sum[w:] = csum_tr[w:] - csum_tr[:-w]
        win_cnt[:w] = csum_cnt[:w]
        win_cnt[w:] = csum_cnt[w:] - csum_cnt[:-w]
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(win_cnt > 0, win_sum / np.maximum(win_cnt, 1), np.nan)


def _select_sector_stratified_candidates(
    candidates: Sequence[Tuple[int, str, float, float, str]],
    max_count: int,
) -> List[Tuple[int, str]]:
    """Select up to `max_count` symbols via GICS-sector round-robin ordered by centroid proximity."""
    if not candidates or max_count <= 0:
        return []
    med_vol = statistics.median(c[2] for c in candidates)
    med_adv = statistics.median(c[3] for c in candidates)
    by_sector: Dict[str, List[Tuple[float, str, int]]] = {}
    for col_idx, sym, comp_vol_q, adv_q, sector in candidates:
        dist = abs(comp_vol_q - med_vol) + abs(adv_q - med_adv)
        by_sector.setdefault(sector, []).append((dist, sym, col_idx))

    for sec_entries in by_sector.values():
        sec_entries.sort(key=lambda item: (item[0], item[1]))

    sector_order = sorted(by_sector.keys(), key=lambda s: (s == "UNCLASSIFIED", s))
    cursors: Dict[str, int] = dict.fromkeys(sector_order, 0)
    selected: List[Tuple[int, str]] = []
    limit = min(len(candidates), max_count)

    while len(selected) < limit:
        progressed = False
        for sec in sector_order:
            pos = cursors[sec]
            sec_list = by_sector[sec]
            if pos >= len(sec_list):
                continue
            _, sym, col_idx = sec_list[pos]
            cursors[sec] = pos + 1
            selected.append((col_idx, sym))
            progressed = True
            if len(selected) >= limit:
                break
        if not progressed:
            break
    return selected


DEFAULT_REGIME_CANDIDATE_GRIDS: Dict[StrategyArchetypeId, Tuple[Dict[str, Any], ...]] = {
    StrategyArchetypeId.TREND_MOMENTUM: (
        {
            "bar_timeframe": "15m",
            "lookback_window": 20,
            "fast_window": 5,
            "slow_window": 15,
            "entry_quantile_threshold": Decimal("0.80"),
            "exit_quantile_threshold": Decimal("0.35"),
            "atr_stop_multiplier": Decimal("2.00"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 8,
            "fast_window": 3,
            "slow_window": 6,
            "entry_quantile_threshold": Decimal("0.70"),
            "exit_quantile_threshold": Decimal("0.25"),
            "atr_stop_multiplier": Decimal("1.80"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 52,
            "fast_window": 8,
            "slow_window": 26,
            "entry_quantile_threshold": Decimal("0.80"),
            "exit_quantile_threshold": Decimal("0.20"),
            "atr_stop_multiplier": Decimal("2.80"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 78,
            "fast_window": 13,
            "slow_window": 52,
            "entry_quantile_threshold": Decimal("0.85"),
            "exit_quantile_threshold": Decimal("0.15"),
            "atr_stop_multiplier": Decimal("3.20"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
    ),
    StrategyArchetypeId.VOLATILITY_BREAKOUT: (
        {
            "bar_timeframe": "15m",
            "lookback_window": 20,
            "fast_window": 5,
            "slow_window": 15,
            "entry_quantile_threshold": Decimal("0.82"),
            "exit_quantile_threshold": Decimal("0.35"),
            "atr_stop_multiplier": Decimal("2.00"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 5,
            "fast_window": 3,
            "slow_window": 4,
            "entry_quantile_threshold": Decimal("0.70"),
            "exit_quantile_threshold": Decimal("0.25"),
            "atr_stop_multiplier": Decimal("1.80"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 52,
            "fast_window": 8,
            "slow_window": 26,
            "entry_quantile_threshold": Decimal("0.80"),
            "exit_quantile_threshold": Decimal("0.20"),
            "atr_stop_multiplier": Decimal("2.80"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 78,
            "fast_window": 13,
            "slow_window": 52,
            "entry_quantile_threshold": Decimal("0.85"),
            "exit_quantile_threshold": Decimal("0.15"),
            "atr_stop_multiplier": Decimal("3.20"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
    ),
    StrategyArchetypeId.MEAN_REVERSION: (
        {
            "bar_timeframe": "15m",
            "lookback_window": 20,
            "fast_window": 5,
            "slow_window": 15,
            "entry_quantile_threshold": Decimal("0.80"),
            "exit_quantile_threshold": Decimal("0.40"),
            "atr_stop_multiplier": Decimal("1.80"),
            "limit_collar_atr_mult": Decimal("0.10"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 12,
            "fast_window": 3,
            "slow_window": 9,
            "entry_quantile_threshold": Decimal("0.76"),
            "exit_quantile_threshold": Decimal("0.40"),
            "atr_stop_multiplier": Decimal("1.80"),
            "limit_collar_atr_mult": Decimal("0.06"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 52,
            "fast_window": 8,
            "slow_window": 26,
            "entry_quantile_threshold": Decimal("0.82"),
            "exit_quantile_threshold": Decimal("0.20"),
            "atr_stop_multiplier": Decimal("2.80"),
            "limit_collar_atr_mult": Decimal("0.10"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 78,
            "fast_window": 13,
            "slow_window": 52,
            "entry_quantile_threshold": Decimal("0.85"),
            "exit_quantile_threshold": Decimal("0.15"),
            "atr_stop_multiplier": Decimal("3.20"),
            "limit_collar_atr_mult": Decimal("0.10"),
        },
    ),
    StrategyArchetypeId.ALPHA_SWING_EXECUTION: (
        {
            "bar_timeframe": "15m",
            "lookback_window": 26,
            "fast_window": 2,
            "slow_window": 20,
            "entry_quantile_threshold": Decimal("0.80"),
            "exit_quantile_threshold": Decimal("0.35"),
            "atr_stop_multiplier": Decimal("3.00"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 26,
            "fast_window": 2,
            "slow_window": 20,
            "entry_quantile_threshold": Decimal("0.80"),
            "exit_quantile_threshold": Decimal("0.35"),
            "atr_stop_multiplier": Decimal("2.50"),
            "limit_collar_atr_mult": Decimal("0.25"),
        },
        {
            "bar_timeframe": "15m",
            "lookback_window": 26,
            "fast_window": 2,
            "slow_window": 20,
            "entry_quantile_threshold": Decimal("0.80"),
            "exit_quantile_threshold": Decimal("0.35"),
            "atr_stop_multiplier": Decimal("3.50"),
            "limit_collar_atr_mult": Decimal("0.35"),
        },
    ),
}


@dataclass(frozen=True)
class FrozenRegimeParamRecord:
    """Frozen regime-calibrated parameter tuple persisted in `frozen_regime_param_table`."""

    vol_bucket: VolBucket
    liq_bucket: LiqBucket
    dominant_style: str
    archetype_id: StrategyArchetypeId
    bar_timeframe: str
    lookback_window: int
    fast_window: int
    slow_window: int
    entry_quantile_threshold: Decimal
    exit_quantile_threshold: Decimal
    atr_stop_multiplier: Decimal
    limit_collar_atr_mult: Decimal
    pooled_sample_trades: int
    pooled_sharpe: Decimal
    pooled_dsr: Decimal
    stress_passed: bool
    stress_missed_fill_rate: Decimal
    limit_collar_pct: Decimal = field(default_factory=_default_limit_collar_pct)
    pooled_expectancy_r: Decimal = Decimal("0.0000")
    is_active: bool = True
    stress_report_json: Dict[str, Any] = field(default_factory=dict)
    calibrated_at: datetime = field(
        default_factory=lambda: datetime.now(tz=UTC)
    )
    execution_spec: ExecutionSpec = field(default_factory=ExecutionSpec)
    h0_paired_delta_r: float = 0.0
    h0_paired_nw_t_stat: float = 0.0
    by_fdr_q_value: float = 1.0
    oos_event_count: int = 0

    def __post_init__(self) -> None:
        raw_spec = self.execution_spec
        if raw_spec is None:
            norm_spec = ExecutionSpec(bar_timeframe=str(self.bar_timeframe or "15m"))
        elif isinstance(raw_spec, Mapping):
            norm_spec = ExecutionSpec.from_dict(
                raw_spec,
                default_bar_timeframe=str(self.bar_timeframe or "15m"),
            )
        elif isinstance(raw_spec, ExecutionSpec):
            norm_spec = raw_spec
        else:
            raise ValueError(
                f"execution_spec must be ExecutionSpec or mapping, got {type(raw_spec).__name__}"
            )
        object.__setattr__(self, "execution_spec", norm_spec)

    def validate(self) -> None:
        if not isinstance(self.vol_bucket, VolBucket):
            raise ValueError(f"Invalid vol_bucket: {self.vol_bucket!r}")
        if not isinstance(self.liq_bucket, LiqBucket):
            raise ValueError(f"Invalid liq_bucket: {self.liq_bucket!r}")
        if not str(self.dominant_style or "").strip():
            raise ValueError("dominant_style must be non-empty")
        style_upper = str(self.dominant_style).strip().upper()
        if style_upper.startswith(_QCAL_PENDING_STYLE_PREFIX) or style_upper.startswith(
            _QCAL_SNAPSHOT_STYLE_PREFIX
        ):
            raise ValueError(
                f"dominant_style {self.dominant_style!r} uses a reserved quarterly staging prefix"
            )
        if not isinstance(self.archetype_id, StrategyArchetypeId):
            raise ValueError(f"Invalid archetype_id: {self.archetype_id!r}")
        if self.pooled_sample_trades < MIN_POOLED_REGIME_SAMPLE_TRADES:
            raise ValueError(
                f"pooled_sample_trades must be >= {MIN_POOLED_REGIME_SAMPLE_TRADES}, "
                f"got {self.pooled_sample_trades}"
            )
        if not self.stress_passed:
            raise ValueError("Cannot freeze regime parameters with stress_passed=False")
        if self.stress_missed_fill_rate < Decimal(0) or self.stress_missed_fill_rate > Decimal(
            str(MAX_LIMIT_COLLAR_MISSED_FILL_RATE)
        ):
            raise ValueError(
                f"stress_missed_fill_rate {self.stress_missed_fill_rate} exceeds "
                f"maximum {MAX_LIMIT_COLLAR_MISSED_FILL_RATE}"
            )
        if self.limit_collar_atr_mult <= Decimal(0) or self.limit_collar_atr_mult > Decimal("0.50"):
            raise ValueError(
                f"limit_collar_atr_mult must be in (0, 0.50], got {self.limit_collar_atr_mult}"
            )
        if not isinstance(self.execution_spec, ExecutionSpec):
            raise ValueError(f"Invalid execution_spec: {self.execution_spec!r}")
        for fname, fval in (
            ("h0_paired_delta_r", self.h0_paired_delta_r),
            ("h0_paired_nw_t_stat", self.h0_paired_nw_t_stat),
            ("by_fdr_q_value", self.by_fdr_q_value),
        ):
            if not math.isfinite(float(fval)):
                raise ValueError(f"{fname} must be finite, got {fval!r}")
        # Validate underlying strategy parameters via ArchetypeStrategyConfig
        self.to_strategy_config("SPY.ALPACA").validate()

    def to_strategy_config(
        self,
        instrument_id: str,
        *,
        bar_timeframe: str | None = None,
    ) -> ArchetypeStrategyConfig:
        return ArchetypeStrategyConfig(
            archetype_id=self.archetype_id,
            instrument_id=str(instrument_id).strip(),
            bar_timeframe=str(bar_timeframe or self.bar_timeframe),
            lookback_window=int(self.lookback_window),
            fast_window=int(self.fast_window),
            slow_window=int(self.slow_window),
            entry_quantile_threshold=Decimal(str(self.entry_quantile_threshold)),
            exit_quantile_threshold=Decimal(str(self.exit_quantile_threshold)),
            atr_stop_multiplier=Decimal(str(self.atr_stop_multiplier)),
        )

    def to_limit_collar(
        self,
        limit_collar_pct: Decimal | None = None,
    ) -> MarketableLimitCollar:
        eff_pct = (
            Decimal(str(limit_collar_pct))
            if limit_collar_pct is not None
            else Decimal(str(self.limit_collar_pct))
        )
        return MarketableLimitCollar(
            limit_collar_pct=eff_pct,
            limit_collar_atr=Decimal(str(self.limit_collar_atr_mult)),
        )

    def to_params_dict(self) -> Dict[str, Any]:
        return {
            "bar_timeframe": self.bar_timeframe,
            "lookback_window": int(self.lookback_window),
            "fast_window": int(self.fast_window),
            "slow_window": int(self.slow_window),
            "entry_quantile_threshold": str(self.entry_quantile_threshold),
            "exit_quantile_threshold": str(self.exit_quantile_threshold),
            "atr_stop_multiplier": str(self.atr_stop_multiplier),
            "limit_collar_atr_mult": str(self.limit_collar_atr_mult),
            "limit_collar_pct": str(self.limit_collar_pct),
            "execution_spec": self.execution_spec.to_dict(),
        }

    @property
    def strategy_archetype(self) -> str:
        return (
            self.archetype_id.value
            if isinstance(self.archetype_id, StrategyArchetypeId)
            else str(self.archetype_id)
        )

    @property
    def strategy_config_json(self) -> Dict[str, Any]:
        return self.to_params_dict()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "vol_bucket": self.vol_bucket.value,
            "liq_bucket": self.liq_bucket.value,
            "dominant_style": self.dominant_style,
            "archetype_id": self.archetype_id.value,
            "strategy_archetype": self.archetype_id.value,
            "bar_timeframe": self.bar_timeframe,
            "lookback_window": int(self.lookback_window),
            "fast_window": int(self.fast_window),
            "slow_window": int(self.slow_window),
            "entry_quantile_threshold": str(self.entry_quantile_threshold),
            "exit_quantile_threshold": str(self.exit_quantile_threshold),
            "atr_stop_multiplier": str(self.atr_stop_multiplier),
            "limit_collar_atr_mult": str(self.limit_collar_atr_mult),
            "limit_collar_pct": str(self.limit_collar_pct),
            "execution_spec": self.execution_spec.to_dict(),
            "h0_paired_delta_r": float(self.h0_paired_delta_r),
            "h0_paired_nw_t_stat": float(self.h0_paired_nw_t_stat),
            "by_fdr_q_value": float(self.by_fdr_q_value),
            "oos_event_count": int(self.oos_event_count),
            "pooled_sample_trades": int(self.pooled_sample_trades),
            "pooled_expectancy_r": str(self.pooled_expectancy_r),
            "pooled_sharpe": str(self.pooled_sharpe),
            "pooled_dsr": str(self.pooled_dsr),
            "stress_passed": bool(self.stress_passed),
            "stress_missed_fill_rate": str(self.stress_missed_fill_rate),
            "is_active": bool(self.is_active),
            "stress_report_json": dict(self.stress_report_json),
            "calibrated_at": self.calibrated_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> FrozenRegimeParamRecord:
        """Reconstruct a `FrozenRegimeParamRecord` from its serialized dictionary payload."""
        bar_tf = str(data.get("bar_timeframe") or "15m").strip() or "15m"
        raw_cal_at = data.get("calibrated_at")
        if isinstance(raw_cal_at, datetime):
            cal_at = raw_cal_at if raw_cal_at.tzinfo is not None else raw_cal_at.replace(tzinfo=UTC)
        elif isinstance(raw_cal_at, str) and raw_cal_at.strip():
            cal_at = datetime.fromisoformat(raw_cal_at.strip())
            if cal_at.tzinfo is None:
                cal_at = cal_at.replace(tzinfo=UTC)
        else:
            cal_at = datetime.now(tz=UTC)
        raw_exec = data.get("execution_spec")
        exec_spec = ExecutionSpec.from_dict(
            raw_exec if isinstance(raw_exec, Mapping) else None,
            default_bar_timeframe=bar_tf,
        )
        raw_report = data.get("stress_report_json")
        report_dict = dict(raw_report) if isinstance(raw_report, Mapping) else {}
        return cls(
            vol_bucket=VolBucket(str(data["vol_bucket"]).strip().upper()),
            liq_bucket=LiqBucket(str(data["liq_bucket"]).strip().upper()),
            dominant_style=str(data["dominant_style"]).strip().upper(),
            archetype_id=StrategyArchetypeId(
                str(data.get("archetype_id") or data.get("strategy_archetype")).strip().upper()
            ),
            bar_timeframe=bar_tf,
            lookback_window=int(data["lookback_window"]),
            fast_window=int(data["fast_window"]),
            slow_window=int(data["slow_window"]),
            entry_quantile_threshold=Decimal(str(data["entry_quantile_threshold"])),
            exit_quantile_threshold=Decimal(str(data["exit_quantile_threshold"])),
            atr_stop_multiplier=Decimal(str(data["atr_stop_multiplier"])),
            limit_collar_atr_mult=Decimal(str(data["limit_collar_atr_mult"])),
            limit_collar_pct=Decimal(str(data.get("limit_collar_pct", _default_limit_collar_pct()))),
            pooled_sample_trades=int(data["pooled_sample_trades"]),
            pooled_expectancy_r=Decimal(str(data.get("pooled_expectancy_r", "0.0000"))),
            pooled_sharpe=Decimal(str(data["pooled_sharpe"])),
            pooled_dsr=Decimal(str(data["pooled_dsr"])),
            stress_passed=bool(data["stress_passed"]),
            stress_missed_fill_rate=Decimal(str(data["stress_missed_fill_rate"])),
            is_active=bool(data.get("is_active", True)),
            stress_report_json=report_dict,
            calibrated_at=cal_at,
            execution_spec=exec_spec,
            h0_paired_delta_r=float(data.get("h0_paired_delta_r", 0.0) or 0.0),
            h0_paired_nw_t_stat=float(data.get("h0_paired_nw_t_stat", 0.0) or 0.0),
            by_fdr_q_value=float(
                data.get("by_fdr_q_value", 1.0)
                if data.get("by_fdr_q_value") is not None
                else 1.0
            ),
            oos_event_count=int(data.get("oos_event_count", 0) or 0),
        )


def records_differ_from_active(
    proposed: FrozenRegimeParamRecord,
    active: FrozenRegimeParamRecord | None,
) -> bool:
    """Return True when `proposed` departs from the currently active `frozen_regime_param_table` record."""
    if active is None:
        return True
    return (
        proposed.vol_bucket != active.vol_bucket
        or proposed.liq_bucket != active.liq_bucket
        or proposed.archetype_id != active.archetype_id
        or str(proposed.bar_timeframe).strip().lower() != str(active.bar_timeframe).strip().lower()
        or int(proposed.lookback_window) != int(active.lookback_window)
        or int(proposed.fast_window) != int(active.fast_window)
        or int(proposed.slow_window) != int(active.slow_window)
        or Decimal(str(proposed.entry_quantile_threshold)) != Decimal(str(active.entry_quantile_threshold))
        or Decimal(str(proposed.exit_quantile_threshold)) != Decimal(str(active.exit_quantile_threshold))
        or Decimal(str(proposed.atr_stop_multiplier)) != Decimal(str(active.atr_stop_multiplier))
        or Decimal(str(proposed.limit_collar_atr_mult)) != Decimal(str(active.limit_collar_atr_mult))
        or Decimal(str(proposed.limit_collar_pct)) != Decimal(str(active.limit_collar_pct))
        or proposed.execution_spec != active.execution_spec
    )


def is_rsi_proposals_frozen(
    dsn: str | None,
    *,
    cur: Any | None = None,
) -> bool:
    """Fail-closed check for `FREEZE_RSI_PROPOSALS` (env override OR PG `system_flags`)."""
    raw_env = os.environ.get(FLAG_FREEZE_RSI_PROPOSALS, "").strip().upper()
    if raw_env in ("1", "TRUE", "YES", "ON"):
        return True
    return is_pg_kill_switch_active(
        dsn,
        FLAG_FREEZE_RSI_PROPOSALS,
        cur=cur,
        fail_closed=True,
    )


def _validate_proposal_id(proposal_id: str | None, quarter_label: str) -> str:
    if proposal_id is None:
        q_slug = "".join(ch for ch in str(quarter_label or "q").lower() if ch.isalnum())[:8] or "q"
        return f"qcal-{q_slug}-{uuid.uuid4().hex[:12]}"
    clean = str(proposal_id).strip()
    if not clean or len(clean) > 40 or not all(ch.isalnum() or ch in ("-", "_") for ch in clean):
        raise ValueError(
            f"proposal_id must be 1..40 chars of [A-Za-z0-9_-], got {proposal_id!r}"
        )
    return clean


def _build_qcal_style_key(prefix: str, arch_id: StrategyArchetypeId, proposal_id: str) -> str:
    arch_code = _ARCHETYPE_SHORT_CODE[arch_id]
    key = f"{prefix}{arch_code}:{proposal_id}"
    if len(key) > 64:
        raise ValueError(f"Generated quarterly staging key exceeds 64 chars: {key!r}")
    return key


@dataclass(frozen=True)
class QuarterlyRegimeCalibrationProposal:
    """Staged quarterly regime calibration proposal awaiting/recording L2 human approval (`I6.2`)."""

    proposal_id: str
    status: str
    quarter_label: str
    as_of_date: date
    created_at: datetime
    proposed_records: Tuple[FrozenRegimeParamRecord, ...]
    previous_active_records: Tuple[FrozenRegimeParamRecord, ...] = ()
    approver: str | None = None
    approved_at: datetime | None = None
    rejected_by: str | None = None
    rejected_at: datetime | None = None
    rolled_back_by: str | None = None
    rolled_back_at: datetime | None = None
    decision_note: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "proposal_id": self.proposal_id,
            "status": self.status,
            "quarter_label": self.quarter_label,
            "as_of_date": self.as_of_date.isoformat(),
            "created_at": self.created_at.isoformat(),
            "proposed_records": [rec.to_dict() for rec in self.proposed_records],
            "previous_active_records": [rec.to_dict() for rec in self.previous_active_records],
            "approver": self.approver,
            "approved_at": self.approved_at.isoformat() if self.approved_at is not None else None,
            "rejected_by": self.rejected_by,
            "rejected_at": self.rejected_at.isoformat() if self.rejected_at is not None else None,
            "rolled_back_by": self.rolled_back_by,
            "rolled_back_at": (
                self.rolled_back_at.isoformat() if self.rolled_back_at is not None else None
            ),
            "decision_note": self.decision_note,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class QuarterlyPanelCalibrationSummary:
    """Structured summary returned by `OfflineRegimePanelCalibrator.calibrate_quarterly_panel`."""

    quarter_label: str
    as_of_date: date
    cells_evaluated: int
    cells_retained_h0: int
    cells_departing_h0: int
    cells_departing_active: int
    staged_proposal: QuarterlyRegimeCalibrationProposal | None
    cell_results: Tuple[RegimeCellCalibrationResult, ...] = ()


class FrozenRegimeParamTable:
    """PostgreSQL-backed repository for `frozen_regime_param_table` supporting O(1) lookup."""

    def __init__(self, dsn: str | None = None) -> None:
        self._dsn = resolve_database_dsn(dsn)

    @property
    def dsn(self) -> str:
        return self._dsn

    def _connect(self):
        return psycopg2.connect(self._dsn)

    @staticmethod
    def _upsert_record_cur(cur: Any, record: FrozenRegimeParamRecord) -> None:
        record.validate()
        eff_stress_json = dict(record.stress_report_json or {})
        eff_stress_json.setdefault("execution_spec", record.execution_spec.to_dict())
        eff_stress_json.setdefault("h0_paired_delta_r", float(record.h0_paired_delta_r))
        eff_stress_json.setdefault("h0_paired_nw_t_stat", float(record.h0_paired_nw_t_stat))
        eff_stress_json.setdefault("by_fdr_q_value", float(record.by_fdr_q_value))
        eff_stress_json.setdefault("oos_event_count", int(record.oos_event_count))

        style_upper = str(record.dominant_style).strip().upper()
        cur.execute(
            """
            INSERT INTO frozen_regime_param_table (
                vol_bucket,
                liq_bucket,
                dominant_style,
                archetype_id,
                strategy_archetype,
                bar_timeframe,
                strategy_config_json,
                lookback_window,
                fast_window,
                slow_window,
                entry_quantile_threshold,
                exit_quantile_threshold,
                atr_stop_multiplier,
                limit_collar_atr_mult,
                limit_collar_pct,
                pooled_sample_trades,
                pooled_expectancy_r,
                pooled_sharpe,
                pooled_dsr,
                stress_passed,
                stress_missed_fill_rate,
                stress_report_json,
                calibrated_at,
                is_active
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s
            )
            ON CONFLICT (vol_bucket, liq_bucket, dominant_style) DO UPDATE SET
                archetype_id = EXCLUDED.archetype_id,
                strategy_archetype = EXCLUDED.strategy_archetype,
                bar_timeframe = EXCLUDED.bar_timeframe,
                strategy_config_json = EXCLUDED.strategy_config_json,
                lookback_window = EXCLUDED.lookback_window,
                fast_window = EXCLUDED.fast_window,
                slow_window = EXCLUDED.slow_window,
                entry_quantile_threshold = EXCLUDED.entry_quantile_threshold,
                exit_quantile_threshold = EXCLUDED.exit_quantile_threshold,
                atr_stop_multiplier = EXCLUDED.atr_stop_multiplier,
                limit_collar_atr_mult = EXCLUDED.limit_collar_atr_mult,
                limit_collar_pct = EXCLUDED.limit_collar_pct,
                pooled_sample_trades = EXCLUDED.pooled_sample_trades,
                pooled_expectancy_r = EXCLUDED.pooled_expectancy_r,
                pooled_sharpe = EXCLUDED.pooled_sharpe,
                pooled_dsr = EXCLUDED.pooled_dsr,
                stress_passed = EXCLUDED.stress_passed,
                stress_missed_fill_rate = EXCLUDED.stress_missed_fill_rate,
                stress_report_json = EXCLUDED.stress_report_json,
                calibrated_at = EXCLUDED.calibrated_at,
                is_active = EXCLUDED.is_active
            """,
            (
                record.vol_bucket.value,
                record.liq_bucket.value,
                style_upper,
                record.archetype_id.value,
                record.archetype_id.value,
                record.bar_timeframe,
                Json(record.to_params_dict()),
                int(record.lookback_window),
                int(record.fast_window),
                int(record.slow_window),
                Decimal(str(record.entry_quantile_threshold)),
                Decimal(str(record.exit_quantile_threshold)),
                Decimal(str(record.atr_stop_multiplier)),
                Decimal(str(record.limit_collar_atr_mult)),
                Decimal(str(record.limit_collar_pct)),
                int(record.pooled_sample_trades),
                float(record.pooled_expectancy_r),
                float(record.pooled_sharpe),
                float(record.pooled_dsr),
                bool(record.stress_passed),
                float(record.stress_missed_fill_rate),
                Json(eff_stress_json),
                record.calibrated_at,
                bool(record.is_active),
            ),
        )
        cur.execute(
            """
            UPDATE frozen_regime_param_table
            SET is_active = FALSE
            WHERE vol_bucket = %s
              AND liq_bucket = %s
              AND archetype_id = %s
              AND dominant_style <> %s
              AND SPLIT_PART(dominant_style, ':', 1) NOT IN ('QCAL_PENDING', 'QCAL_SNAPSHOT')
              AND is_active = TRUE
            """,
            (
                record.vol_bucket.value,
                record.liq_bucket.value,
                record.archetype_id.value,
                style_upper,
            ),
        )

    def upsert_record(self, record: FrozenRegimeParamRecord) -> None:
        """Validates and atomically upserts a `FrozenRegimeParamRecord` into `frozen_regime_param_table`."""
        record.validate()
        conn = self._connect()
        try:
            with conn, conn.cursor() as cur:
                self._upsert_record_cur(cur, record)
        finally:
            conn.close()

    def upsert_many(self, records: Sequence[FrozenRegimeParamRecord]) -> int:
        count = 0
        for rec in records:
            self.upsert_record(rec)
            count += 1
        return count

    @staticmethod
    def _normalize_cell_lookup_keys(
        vol_bucket: VolBucket | str,
        liq_bucket: LiqBucket | str,
        dominant_style: str | StrategyArchetypeId,
    ) -> Tuple[str, str, str, StrategyArchetypeId]:
        vb = vol_bucket.value if isinstance(vol_bucket, VolBucket) else VolBucket(str(vol_bucket).strip().upper()).value
        lb = liq_bucket.value if isinstance(liq_bucket, LiqBucket) else LiqBucket(str(liq_bucket).strip().upper()).value
        style_str = (
            dominant_style.value
            if isinstance(dominant_style, StrategyArchetypeId)
            else str(dominant_style).strip().upper()
        )
        arch_id = resolve_archetype_for_dominant_style(dominant_style)
        return vb, lb, style_str, arch_id

    @classmethod
    def _deactivate_cell_cur(
        cls,
        cur: Any,
        vol_bucket: VolBucket | str,
        liq_bucket: LiqBucket | str,
        dominant_style: str | StrategyArchetypeId,
    ) -> int:
        vb, lb, style_str, arch_id = cls._normalize_cell_lookup_keys(
            vol_bucket,
            liq_bucket,
            dominant_style,
        )
        cur.execute(
            """
            UPDATE frozen_regime_param_table
            SET is_active = FALSE,
                calibrated_at = NOW()
            WHERE vol_bucket = %s
              AND liq_bucket = %s
              AND SPLIT_PART(dominant_style, ':', 1) NOT IN ('QCAL_PENDING', 'QCAL_SNAPSHOT')
              AND (dominant_style = %s OR dominant_style = %s OR archetype_id = %s)
            """,
            (vb, lb, style_str, arch_id.value, arch_id.value),
        )
        return int(cur.rowcount or 0)

    def deactivate_cell(
        self,
        vol_bucket: VolBucket | str,
        liq_bucket: LiqBucket | str,
        dominant_style: str | StrategyArchetypeId,
    ) -> int:
        """Mark records (canonical or alias style) for `(vol_bucket, liq_bucket, archetype)` inactive and stamp `calibrated_at = NOW()`."""
        conn = self._connect()
        try:
            with conn, conn.cursor() as cur:
                return self._deactivate_cell_cur(cur, vol_bucket, liq_bucket, dominant_style)
        finally:
            conn.close()

    def purge_corrupt_inactive_cells(self) -> int:
        """Idempotently delete pre-0038 corrupt legacy `is_active = FALSE` rows."""
        if not self._dsn or not str(self._dsn).strip().startswith(("postgresql://", "postgres://")):
            return 0
        conn = self._connect()
        try:
            with conn, conn.cursor() as cur:
                deleted = execute_corrupt_inactive_purge(cur)
        finally:
            conn.close()
        if deleted > 0:
            logger.info("[FrozenRegimeParamTable] Purged %d pre-0038 corrupt inactive rows", deleted)
        return deleted

    def upsert_failed_cell_audit(
        self,
        vol_bucket: VolBucket | str,
        liq_bucket: LiqBucket | str,
        dominant_style: str | StrategyArchetypeId,
        *,
        bar_timeframe: str = "15m",
        failure_reasons: Sequence[str] = (),
        pooled_sample_trades: int = 0,
        pooled_expectancy_r: float = 0.0,
        pooled_sharpe: float = 0.0,
        pooled_dsr: float = 0.0,
        stress_missed_fill_rate: float = 1.0,
        representative_params: Mapping[str, Any] | None = None,
        audit_payload: Mapping[str, Any] | None = None,
        calibrated_at: datetime | None = None,
    ) -> None:
        """Persist a fail-closed `is_active = FALSE` audit row with `failure_reasons` for a failed calibration cell."""
        vb, lb, style_str, arch_id = self._normalize_cell_lookup_keys(
            vol_bucket,
            liq_bucket,
            dominant_style,
        )
        default_cand = DEFAULT_REGIME_CANDIDATE_GRIDS[arch_id][0]
        src_params = dict(representative_params or default_cand)
        fast_w = max(2, int(src_params.get("fast_window", default_cand["fast_window"])))
        slow_w = max(fast_w + 1, int(src_params.get("slow_window", default_cand["slow_window"])))
        lookback_w = max(5, min(500, max(slow_w, int(src_params.get("lookback_window", default_cand["lookback_window"])))))
        slow_w = min(slow_w, lookback_w)
        if slow_w <= fast_w:
            fast_w = max(2, slow_w - 1)
        entry_q = Decimal(str(src_params.get("entry_quantile_threshold", default_cand["entry_quantile_threshold"]))).quantize(Decimal("0.0001"))
        entry_q = max(Decimal("0.7000"), min(Decimal("0.9950"), entry_q))
        exit_q = Decimal(str(src_params.get("exit_quantile_threshold", default_cand["exit_quantile_threshold"]))).quantize(Decimal("0.0001"))
        exit_q = max(Decimal("0.0500"), min(entry_q - Decimal("0.0100"), exit_q))
        atr_mult = Decimal(str(src_params.get("atr_stop_multiplier", default_cand["atr_stop_multiplier"]))).quantize(Decimal("0.0001"))
        atr_mult = max(Decimal("1.2000"), min(Decimal("3.5000"), atr_mult))
        collar_atr = Decimal(
            str(src_params.get("limit_collar_atr_mult", default_limit_collar_atr_for_archetype(arch_id)))
        ).quantize(Decimal("0.0001"))
        collar_atr = max(Decimal("0.0100"), min(Decimal("0.5000"), collar_atr))
        collar_pct = Decimal(
            str(src_params.get("limit_collar_pct", _default_limit_collar_pct()))
        ).quantize(Decimal("0.0001"))
        collar_pct = max(Decimal("0.0100"), min(Decimal("1.0000"), collar_pct))

        eff_trades = max(0, int(pooled_sample_trades))
        eff_exp_r = float(pooled_expectancy_r) if math.isfinite(float(pooled_expectancy_r)) else 0.0
        eff_sharpe = float(pooled_sharpe) if math.isfinite(float(pooled_sharpe)) else 0.0
        eff_dsr = float(pooled_dsr) if math.isfinite(float(pooled_dsr)) else 0.0
        eff_missed = float(stress_missed_fill_rate) if math.isfinite(float(stress_missed_fill_rate)) else 1.0
        eff_missed = max(0.0, min(1.0, eff_missed))
        eff_reasons = [str(r).strip() for r in failure_reasons if str(r or "").strip()]
        if not eff_reasons:
            eff_reasons = ["CALIBRATION_GATE_FAILED"]

        eff_tf = str(bar_timeframe or src_params.get("bar_timeframe") or "15m").strip()
        raw_exec = src_params.get("execution_spec")
        exec_spec = ExecutionSpec.from_dict(
            raw_exec if isinstance(raw_exec, Mapping) else None,
            default_bar_timeframe=eff_tf,
        )
        cfg_json = {
            "bar_timeframe": eff_tf,
            "lookback_window": lookback_w,
            "fast_window": fast_w,
            "slow_window": slow_w,
            "entry_quantile_threshold": str(entry_q),
            "exit_quantile_threshold": str(exit_q),
            "atr_stop_multiplier": str(atr_mult),
            "limit_collar_atr_mult": str(collar_atr),
            "limit_collar_pct": str(collar_pct),
            "execution_spec": exec_spec.to_dict(),
        }
        report_json: Dict[str, Any] = dict(audit_payload or {})
        report_json["audit_status"] = "CALIBRATION_FAILED"
        report_json["failure_reasons"] = eff_reasons
        report_json.setdefault("bar_timeframe", eff_tf)
        report_json.setdefault("execution_spec", exec_spec.to_dict())
        cal_ts = calibrated_at or datetime.now(tz=UTC)

        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO frozen_regime_param_table (
                            vol_bucket,
                            liq_bucket,
                            dominant_style,
                            archetype_id,
                            strategy_archetype,
                            bar_timeframe,
                            strategy_config_json,
                            lookback_window,
                            fast_window,
                            slow_window,
                            entry_quantile_threshold,
                            exit_quantile_threshold,
                            atr_stop_multiplier,
                            limit_collar_atr_mult,
                            limit_collar_pct,
                            pooled_sample_trades,
                            pooled_expectancy_r,
                            pooled_sharpe,
                            pooled_dsr,
                            stress_passed,
                            stress_missed_fill_rate,
                            stress_report_json,
                            calibrated_at,
                            is_active
                        ) VALUES (
                            %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, FALSE,
                            %s, %s, %s, FALSE
                        )
                        ON CONFLICT (vol_bucket, liq_bucket, dominant_style) DO UPDATE SET
                            archetype_id = EXCLUDED.archetype_id,
                            strategy_archetype = EXCLUDED.strategy_archetype,
                            bar_timeframe = EXCLUDED.bar_timeframe,
                            strategy_config_json = EXCLUDED.strategy_config_json,
                            lookback_window = EXCLUDED.lookback_window,
                            fast_window = EXCLUDED.fast_window,
                            slow_window = EXCLUDED.slow_window,
                            entry_quantile_threshold = EXCLUDED.entry_quantile_threshold,
                            exit_quantile_threshold = EXCLUDED.exit_quantile_threshold,
                            atr_stop_multiplier = EXCLUDED.atr_stop_multiplier,
                            limit_collar_atr_mult = EXCLUDED.limit_collar_atr_mult,
                            limit_collar_pct = EXCLUDED.limit_collar_pct,
                            pooled_sample_trades = EXCLUDED.pooled_sample_trades,
                            pooled_expectancy_r = EXCLUDED.pooled_expectancy_r,
                            pooled_sharpe = EXCLUDED.pooled_sharpe,
                            pooled_dsr = EXCLUDED.pooled_dsr,
                            stress_passed = FALSE,
                            stress_missed_fill_rate = EXCLUDED.stress_missed_fill_rate,
                            stress_report_json = EXCLUDED.stress_report_json,
                            calibrated_at = EXCLUDED.calibrated_at,
                            is_active = FALSE
                        """,
                        (
                            vb,
                            lb,
                            style_str,
                            arch_id.value,
                            arch_id.value,
                            eff_tf,
                            Json(cfg_json),
                            lookback_w,
                            fast_w,
                            slow_w,
                            entry_q,
                            exit_q,
                            atr_mult,
                            collar_atr,
                            collar_pct,
                            eff_trades,
                            eff_exp_r,
                            eff_sharpe,
                            eff_dsr,
                            eff_missed,
                            Json(report_json),
                            cal_ts,
                        ),
                    )
                    cur.execute(
                        """
                        UPDATE frozen_regime_param_table
                        SET is_active = FALSE,
                            calibrated_at = %s
                        WHERE vol_bucket = %s
                          AND liq_bucket = %s
                          AND archetype_id = %s
                          AND dominant_style <> %s
                          AND SPLIT_PART(dominant_style, ':', 1) NOT IN ('QCAL_PENDING', 'QCAL_SNAPSHOT')
                          AND is_active = TRUE
                        """,
                        (cal_ts, vb, lb, arch_id.value, style_str),
                    )
        finally:
            conn.close()

    @staticmethod
    def _row_to_record(row: Tuple[Any, ...]) -> FrozenRegimeParamRecord:
        raw_json = row[17]
        if isinstance(raw_json, str):
            report_dict = json.loads(raw_json) if raw_json.strip() else {}
        elif isinstance(raw_json, dict):
            report_dict = dict(raw_json)
        else:
            report_dict = {}
        cal_at = row[18]
        if not isinstance(cal_at, datetime):
            cal_at = datetime.now(tz=UTC)
        elif cal_at.tzinfo is None:
            cal_at = cal_at.replace(tzinfo=UTC)
        bar_tf = str(row[4])
        collar_pct = (
            Decimal(str(row[19]))
            if len(row) > 19 and row[19] is not None
            else _default_limit_collar_pct()
        )
        exp_r = Decimal(f"{float(row[20]):.4f}") if len(row) > 20 and row[20] is not None else Decimal("0.0000")
        is_act = bool(row[21]) if len(row) > 21 and row[21] is not None else True

        cfg_json: Dict[str, Any] = {}
        if len(row) > 22 and row[22] is not None:
            raw_cfg = row[22]
            if isinstance(raw_cfg, str):
                cfg_json = json.loads(raw_cfg) if raw_cfg.strip() else {}
            elif isinstance(raw_cfg, Mapping):
                cfg_json = dict(raw_cfg)

        raw_exec = cfg_json.get("execution_spec") or report_dict.get("execution_spec")
        exec_spec = ExecutionSpec.from_dict(
            raw_exec if isinstance(raw_exec, Mapping) else None,
            default_bar_timeframe=bar_tf,
        )
        h0_delta_r = float(report_dict.get("h0_paired_delta_r", 0.0) or 0.0)
        h0_nw_t = float(report_dict.get("h0_paired_nw_t_stat", 0.0) or 0.0)
        by_q = float(report_dict.get("by_fdr_q_value", 1.0) if report_dict.get("by_fdr_q_value") is not None else 1.0)
        oos_cnt = int(report_dict.get("oos_event_count", 0) or 0)

        return FrozenRegimeParamRecord(
            vol_bucket=VolBucket(str(row[0])),
            liq_bucket=LiqBucket(str(row[1])),
            dominant_style=str(row[2]),
            archetype_id=StrategyArchetypeId(str(row[3])),
            bar_timeframe=bar_tf,
            lookback_window=int(row[5]),
            fast_window=int(row[6]),
            slow_window=int(row[7]),
            entry_quantile_threshold=Decimal(str(row[8])),
            exit_quantile_threshold=Decimal(str(row[9])),
            atr_stop_multiplier=Decimal(str(row[10])),
            limit_collar_atr_mult=Decimal(str(row[11])),
            pooled_sample_trades=int(row[12]),
            pooled_sharpe=Decimal(f"{float(row[13]):.4f}"),
            pooled_dsr=Decimal(f"{float(row[14]):.6f}"),
            stress_passed=bool(row[15]),
            stress_missed_fill_rate=Decimal(f"{float(row[16]):.4f}"),
            stress_report_json=report_dict,
            calibrated_at=cal_at,
            limit_collar_pct=collar_pct,
            pooled_expectancy_r=exp_r,
            is_active=is_act,
            execution_spec=exec_spec,
            h0_paired_delta_r=h0_delta_r,
            h0_paired_nw_t_stat=h0_nw_t,
            by_fdr_q_value=by_q,
            oos_event_count=oos_cnt,
        )

    @classmethod
    def _get_frozen_params_cur(
        cls,
        cur: Any,
        vol_bucket: VolBucket | str,
        liq_bucket: LiqBucket | str,
        dominant_style: str | StrategyArchetypeId,
    ) -> FrozenRegimeParamRecord | None:
        vb, lb, style_str, arch_id = cls._normalize_cell_lookup_keys(
            vol_bucket,
            liq_bucket,
            dominant_style,
        )
        cur.execute(
            """
            SELECT
                vol_bucket,
                liq_bucket,
                dominant_style,
                archetype_id,
                bar_timeframe,
                lookback_window,
                fast_window,
                slow_window,
                entry_quantile_threshold,
                exit_quantile_threshold,
                atr_stop_multiplier,
                limit_collar_atr_mult,
                pooled_sample_trades,
                pooled_sharpe,
                pooled_dsr,
                stress_passed,
                stress_missed_fill_rate,
                stress_report_json,
                calibrated_at,
                limit_collar_pct,
                pooled_expectancy_r,
                is_active,
                strategy_config_json
            FROM frozen_regime_param_table
            WHERE vol_bucket = %s
              AND liq_bucket = %s
              AND is_active = TRUE
              AND stress_passed = TRUE
              AND SPLIT_PART(dominant_style, ':', 1) NOT IN ('QCAL_PENDING', 'QCAL_SNAPSHOT')
              AND (dominant_style = %s OR dominant_style = %s OR archetype_id = %s)
            ORDER BY CASE WHEN dominant_style = %s THEN 0 ELSE 1 END, calibrated_at DESC
            LIMIT 1
            """,
            (vb, lb, style_str, arch_id.value, arch_id.value, style_str),
        )
        row = cur.fetchone()
        return cls._row_to_record(row) if row is not None else None

    def get_frozen_params(
        self,
        vol_bucket: VolBucket | str,
        liq_bucket: LiqBucket | str,
        dominant_style: str | StrategyArchetypeId,
    ) -> FrozenRegimeParamRecord | None:
        """O(1) composite-PK lookup for `(vol_bucket, liq_bucket, dominant_style)`."""
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                return self._get_frozen_params_cur(cur, vol_bucket, liq_bucket, dominant_style)
        finally:
            conn.close()

    def list_all(self, *, active_only: bool = False) -> List[FrozenRegimeParamRecord]:
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                where_clause = (
                    "WHERE SPLIT_PART(dominant_style, ':', 1) NOT IN ('QCAL_PENDING', 'QCAL_SNAPSHOT') "
                    "AND is_active = TRUE"
                    if active_only
                    else "WHERE SPLIT_PART(dominant_style, ':', 1) NOT IN ('QCAL_PENDING', 'QCAL_SNAPSHOT')"
                )
                cur.execute(
                    f"""
                    SELECT
                        vol_bucket,
                        liq_bucket,
                        dominant_style,
                        archetype_id,
                        bar_timeframe,
                        lookback_window,
                        fast_window,
                        slow_window,
                        entry_quantile_threshold,
                        exit_quantile_threshold,
                        atr_stop_multiplier,
                        limit_collar_atr_mult,
                        pooled_sample_trades,
                        pooled_sharpe,
                        pooled_dsr,
                        stress_passed,
                        stress_missed_fill_rate,
                        stress_report_json,
                        calibrated_at,
                        limit_collar_pct,
                        pooled_expectancy_r,
                        is_active,
                        strategy_config_json
                    FROM frozen_regime_param_table
                    {where_clause}
                    ORDER BY vol_bucket, liq_bucket, dominant_style
                    """
                )
                return [self._row_to_record(r) for r in cur.fetchall()]
        finally:
            conn.close()

    @staticmethod
    def _parse_json_mapping(raw_val: Any) -> Dict[str, Any]:
        if isinstance(raw_val, str):
            return json.loads(raw_val) if raw_val.strip() else {}
        if isinstance(raw_val, Mapping):
            return dict(raw_val)
        return {}

    @staticmethod
    def _parse_optional_dt(raw_val: Any) -> datetime | None:
        if raw_val is None:
            return None
        if isinstance(raw_val, datetime):
            return raw_val if raw_val.tzinfo is not None else raw_val.replace(tzinfo=UTC)
        txt = str(raw_val).strip()
        if not txt:
            return None
        dt = datetime.fromisoformat(txt)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)

    @classmethod
    def _assemble_proposal_from_rows(
        cls,
        proposal_id: str,
        rows: Sequence[Tuple[Any, ...]],
    ) -> QuarterlyRegimeCalibrationProposal:
        proposed_records: List[FrozenRegimeParamRecord] = []
        previous_records: List[FrozenRegimeParamRecord] = []
        status = QUARTERLY_PROPOSAL_STATUS_PENDING
        quarter_label = ""
        as_of_dt = datetime.now(tz=UTC).date()
        created_at = datetime.now(tz=UTC)
        approver: str | None = None
        approved_at: datetime | None = None
        rejected_by: str | None = None
        rejected_at: datetime | None = None
        rolled_back_by: str | None = None
        rolled_back_at: datetime | None = None
        decision_note = ""
        metadata: Dict[str, Any] = {}

        for idx, row in enumerate(rows):
            report_dict = cls._parse_json_mapping(row[3])
            qmeta = cls._parse_json_mapping(report_dict.get("quarterly_proposal"))
            if not qmeta:
                raise QuarterlyProposalStateError(
                    f"Corrupt quarterly proposal row for proposal_id={proposal_id!r}"
                )
            if idx == 0:
                status = str(qmeta.get("status") or QUARTERLY_PROPOSAL_STATUS_PENDING)
                quarter_label = str(qmeta.get("quarter_label") or "")
                raw_as_of = qmeta.get("as_of_date")
                if isinstance(raw_as_of, date) and not isinstance(raw_as_of, datetime):
                    as_of_dt = raw_as_of
                elif isinstance(raw_as_of, str) and raw_as_of.strip():
                    as_of_dt = date.fromisoformat(raw_as_of.strip())
                created_at = cls._parse_optional_dt(qmeta.get("created_at")) or created_at
                approver = qmeta.get("approver")
                approved_at = cls._parse_optional_dt(qmeta.get("approved_at"))
                rejected_by = qmeta.get("rejected_by")
                rejected_at = cls._parse_optional_dt(qmeta.get("rejected_at"))
                rolled_back_by = qmeta.get("rolled_back_by")
                rolled_back_at = cls._parse_optional_dt(qmeta.get("rolled_back_at"))
                decision_note = str(qmeta.get("decision_note") or "")
                raw_meta = qmeta.get("metadata")
                metadata = dict(raw_meta) if isinstance(raw_meta, Mapping) else {}
            raw_prop = qmeta.get("proposed_record")
            if isinstance(raw_prop, Mapping):
                proposed_records.append(FrozenRegimeParamRecord.from_dict(raw_prop))
            raw_prev = qmeta.get("previous_record")
            if isinstance(raw_prev, Mapping):
                previous_records.append(FrozenRegimeParamRecord.from_dict(raw_prev))

        return QuarterlyRegimeCalibrationProposal(
            proposal_id=proposal_id,
            status=status,
            quarter_label=quarter_label,
            as_of_date=as_of_dt,
            created_at=created_at,
            proposed_records=tuple(proposed_records),
            previous_active_records=tuple(previous_records),
            approver=str(approver) if approver is not None else None,
            approved_at=approved_at,
            rejected_by=str(rejected_by) if rejected_by is not None else None,
            rejected_at=rejected_at,
            rolled_back_by=str(rolled_back_by) if rolled_back_by is not None else None,
            rolled_back_at=rolled_back_at,
            decision_note=decision_note,
            metadata=metadata,
        )

    @staticmethod
    def _upsert_staging_row_cur(
        cur: Any,
        *,
        vol_bucket: str,
        liq_bucket: str,
        staging_style_key: str,
        template_record: FrozenRegimeParamRecord,
        stress_report_json: Mapping[str, Any],
        pooled_sample_trades: int,
        stress_missed_fill_rate: float,
        stress_passed: bool,
        stamped_at: datetime,
    ) -> None:
        cur.execute(
            """
            INSERT INTO frozen_regime_param_table (
                vol_bucket,
                liq_bucket,
                dominant_style,
                archetype_id,
                strategy_archetype,
                bar_timeframe,
                strategy_config_json,
                lookback_window,
                fast_window,
                slow_window,
                entry_quantile_threshold,
                exit_quantile_threshold,
                atr_stop_multiplier,
                limit_collar_atr_mult,
                limit_collar_pct,
                pooled_sample_trades,
                pooled_expectancy_r,
                pooled_sharpe,
                pooled_dsr,
                stress_passed,
                stress_missed_fill_rate,
                stress_report_json,
                calibrated_at,
                is_active
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, FALSE
            )
            ON CONFLICT (vol_bucket, liq_bucket, dominant_style) DO UPDATE SET
                archetype_id = EXCLUDED.archetype_id,
                strategy_archetype = EXCLUDED.strategy_archetype,
                bar_timeframe = EXCLUDED.bar_timeframe,
                strategy_config_json = EXCLUDED.strategy_config_json,
                lookback_window = EXCLUDED.lookback_window,
                fast_window = EXCLUDED.fast_window,
                slow_window = EXCLUDED.slow_window,
                entry_quantile_threshold = EXCLUDED.entry_quantile_threshold,
                exit_quantile_threshold = EXCLUDED.exit_quantile_threshold,
                atr_stop_multiplier = EXCLUDED.atr_stop_multiplier,
                limit_collar_atr_mult = EXCLUDED.limit_collar_atr_mult,
                limit_collar_pct = EXCLUDED.limit_collar_pct,
                pooled_sample_trades = EXCLUDED.pooled_sample_trades,
                pooled_expectancy_r = EXCLUDED.pooled_expectancy_r,
                pooled_sharpe = EXCLUDED.pooled_sharpe,
                pooled_dsr = EXCLUDED.pooled_dsr,
                stress_passed = EXCLUDED.stress_passed,
                stress_missed_fill_rate = EXCLUDED.stress_missed_fill_rate,
                stress_report_json = EXCLUDED.stress_report_json,
                calibrated_at = EXCLUDED.calibrated_at,
                is_active = FALSE
            """,
            (
                vol_bucket,
                liq_bucket,
                staging_style_key,
                template_record.archetype_id.value,
                template_record.archetype_id.value,
                template_record.bar_timeframe,
                Json(template_record.to_params_dict()),
                int(template_record.lookback_window),
                int(template_record.fast_window),
                int(template_record.slow_window),
                Decimal(str(template_record.entry_quantile_threshold)),
                Decimal(str(template_record.exit_quantile_threshold)),
                Decimal(str(template_record.atr_stop_multiplier)),
                Decimal(str(template_record.limit_collar_atr_mult)),
                Decimal(str(template_record.limit_collar_pct)),
                max(0, int(pooled_sample_trades)),
                float(template_record.pooled_expectancy_r),
                float(template_record.pooled_sharpe),
                float(template_record.pooled_dsr),
                bool(stress_passed),
                max(0.0, min(1.0, float(stress_missed_fill_rate))),
                Json(dict(stress_report_json)),
                stamped_at,
            ),
        )

    def stage_quarterly_proposal(
        self,
        records: Sequence[FrozenRegimeParamRecord],
        *,
        quarter_label: str | None = None,
        as_of_date: date | str | None = None,
        proposal_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> QuarterlyRegimeCalibrationProposal:
        """
        Stage proposed regime cell updates as `PENDING_APPROVAL` without altering live active rows (`I6.2`).

        Fails closed with `QuarterlyProposalBlockedError` whenever `FREEZE_RSI_PROPOSALS` is active.
        """
        rec_list = list(records or ())
        if not rec_list:
            raise ValueError("Cannot stage quarterly regime calibration proposal with empty records")

        seen_cells: set[Tuple[str, str, str]] = set()
        for rec in rec_list:
            rec.validate()
            cell_key = (rec.vol_bucket.value, rec.liq_bucket.value, rec.archetype_id.value)
            if cell_key in seen_cells:
                raise ValueError(
                    f"Duplicate cell {cell_key!r} in quarterly regime calibration proposal"
                )
            seen_cells.add(cell_key)

        if isinstance(as_of_date, datetime):
            eff_as_of = as_of_date.date()
        elif isinstance(as_of_date, date):
            eff_as_of = as_of_date
        elif isinstance(as_of_date, str) and as_of_date.strip():
            eff_as_of = date.fromisoformat(as_of_date.strip())
        else:
            eff_as_of = datetime.now(tz=ET_TZ).date()

        eff_quarter = str(quarter_label or "").strip() or resolve_calendar_quarter(eff_as_of)[0]
        clean_id = _validate_proposal_id(proposal_id, eff_quarter)
        now_utc = datetime.now(tz=UTC)
        extra_meta = dict(metadata or {})

        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    if is_rsi_proposals_frozen(self._dsn, cur=cur):
                        raise QuarterlyProposalBlockedError(
                            f"Quarterly regime calibration staging blocked: {FLAG_FREEZE_RSI_PROPOSALS} is active"
                        )
                    cur.execute(
                        """
                        SELECT 1
                        FROM frozen_regime_param_table
                        WHERE SPLIT_PART(dominant_style, ':', 1) = 'QCAL_PENDING'
                          AND SPLIT_PART(dominant_style, ':', 3) = %s
                        LIMIT 1
                        """,
                        (clean_id,),
                    )
                    if cur.fetchone() is not None:
                        raise QuarterlyProposalStateError(
                            f"Quarterly regime calibration proposal_id={clean_id!r} already exists"
                        )

                    for rec in rec_list:
                        staging_key = _build_qcal_style_key(
                            _QCAL_PENDING_STYLE_PREFIX,
                            rec.archetype_id,
                            clean_id,
                        )
                        payload = dict(rec.stress_report_json or {})
                        payload["quarterly_proposal"] = {
                            "proposal_id": clean_id,
                            "status": QUARTERLY_PROPOSAL_STATUS_PENDING,
                            "quarter_label": eff_quarter,
                            "as_of_date": eff_as_of.isoformat(),
                            "created_at": now_utc.isoformat(),
                            "target_vol_bucket": rec.vol_bucket.value,
                            "target_liq_bucket": rec.liq_bucket.value,
                            "target_dominant_style": str(rec.dominant_style).strip().upper(),
                            "target_archetype_id": rec.archetype_id.value,
                            "proposed_record": replace(rec, is_active=True).to_dict(),
                            "previous_record": None,
                            "had_previous_active": None,
                            "approver": None,
                            "approved_at": None,
                            "rejected_by": None,
                            "rejected_at": None,
                            "rolled_back_by": None,
                            "rolled_back_at": None,
                            "decision_note": "",
                            "metadata": extra_meta,
                        }
                        self._upsert_staging_row_cur(
                            cur,
                            vol_bucket=rec.vol_bucket.value,
                            liq_bucket=rec.liq_bucket.value,
                            staging_style_key=staging_key,
                            template_record=rec,
                            stress_report_json=payload,
                            pooled_sample_trades=int(rec.pooled_sample_trades),
                            stress_missed_fill_rate=float(rec.stress_missed_fill_rate),
                            stress_passed=bool(rec.stress_passed),
                            stamped_at=now_utc,
                        )
        finally:
            conn.close()

        return QuarterlyRegimeCalibrationProposal(
            proposal_id=clean_id,
            status=QUARTERLY_PROPOSAL_STATUS_PENDING,
            quarter_label=eff_quarter,
            as_of_date=eff_as_of,
            created_at=now_utc,
            proposed_records=tuple(replace(r, is_active=True) for r in rec_list),
            previous_active_records=(),
            metadata=extra_meta,
        )

    def get_quarterly_proposal(
        self,
        proposal_id: str,
    ) -> QuarterlyRegimeCalibrationProposal | None:
        """Fetch a staged/decided quarterly regime calibration proposal by `proposal_id`."""
        clean_id = _validate_proposal_id(proposal_id, "q")
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT vol_bucket, liq_bucket, dominant_style, stress_report_json
                    FROM frozen_regime_param_table
                    WHERE SPLIT_PART(dominant_style, ':', 1) = 'QCAL_PENDING'
                      AND SPLIT_PART(dominant_style, ':', 3) = %s
                    ORDER BY vol_bucket, liq_bucket, dominant_style
                    """,
                    (clean_id,),
                )
                rows = cur.fetchall()
                if not rows:
                    return None
                return self._assemble_proposal_from_rows(clean_id, rows)
        finally:
            conn.close()

    def list_quarterly_proposals(
        self,
        *,
        status: str | None = None,
    ) -> List[QuarterlyRegimeCalibrationProposal]:
        """List quarterly regime calibration proposals ordered by `created_at DESC`."""
        target_status = str(status).strip().upper() if status is not None else None
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        SPLIT_PART(dominant_style, ':', 3) AS proposal_id,
                        vol_bucket,
                        liq_bucket,
                        dominant_style,
                        stress_report_json
                    FROM frozen_regime_param_table
                    WHERE SPLIT_PART(dominant_style, ':', 1) = 'QCAL_PENDING'
                    ORDER BY calibrated_at DESC, vol_bucket, liq_bucket, dominant_style
                    """
                )
                grouped: Dict[str, List[Tuple[Any, ...]]] = {}
                for row in cur.fetchall():
                    pid = str(row[0] or "").strip()
                    if not pid:
                        continue
                    grouped.setdefault(pid, []).append(row[1:])
        finally:
            conn.close()

        proposals: List[QuarterlyRegimeCalibrationProposal] = []
        for pid, p_rows in grouped.items():
            prop = self._assemble_proposal_from_rows(pid, p_rows)
            if target_status is None or prop.status.upper() == target_status:
                proposals.append(prop)
        proposals.sort(key=lambda p: p.created_at, reverse=True)
        return proposals

    def approve_quarterly_proposal(
        self,
        proposal_id: str,
        *,
        approver: str,
        decision_note: str = "",
    ) -> QuarterlyRegimeCalibrationProposal:
        """L2 human sign-off: atomically snapshot prior active cell(s) and promote staged proposal to live active table."""
        clean_id = _validate_proposal_id(proposal_id, "q")
        clean_approver = str(approver or "").strip()
        if not clean_approver or _NON_HUMAN_APPROVER_RE.match(clean_approver):
            raise QuarterlyProposalBlockedError(
                f"approver must be an explicit non-automated human identifier for L2 regime approval, got {approver!r}"
            )
        clean_note = str(decision_note or "").strip()
        now_utc = datetime.now(tz=UTC)

        if is_rsi_proposals_frozen(self._dsn):
            raise QuarterlyProposalBlockedError(
                f"Quarterly regime calibration approval blocked: {FLAG_FREEZE_RSI_PROPOSALS} is active"
            )

        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    if is_rsi_proposals_frozen(self._dsn, cur=cur):
                        raise QuarterlyProposalBlockedError(
                            f"Quarterly regime calibration approval blocked: {FLAG_FREEZE_RSI_PROPOSALS} is active"
                        )
                    cur.execute(
                        """
                        SELECT vol_bucket, liq_bucket, dominant_style, stress_report_json
                        FROM frozen_regime_param_table
                        WHERE SPLIT_PART(dominant_style, ':', 1) = 'QCAL_PENDING'
                          AND SPLIT_PART(dominant_style, ':', 3) = %s
                        ORDER BY vol_bucket, liq_bucket, dominant_style
                        FOR UPDATE
                        """,
                        (clean_id,),
                    )
                    rows = cur.fetchall()
                    if not rows:
                        raise QuarterlyProposalStateError(
                            f"Quarterly regime calibration proposal {clean_id!r} not found"
                        )

                    updated_rows: List[Tuple[Any, ...]] = []
                    for vb_s, lb_s, staging_key, raw_report in rows:
                        report_dict = self._parse_json_mapping(raw_report)
                        qmeta = self._parse_json_mapping(report_dict.get("quarterly_proposal"))
                        cur_status = str(qmeta.get("status") or "")
                        if cur_status != QUARTERLY_PROPOSAL_STATUS_PENDING:
                            raise QuarterlyProposalStateError(
                                f"Quarterly proposal {clean_id!r} cannot be approved from status={cur_status!r}"
                            )
                        raw_prop = qmeta.get("proposed_record")
                        if not isinstance(raw_prop, Mapping):
                            raise QuarterlyProposalStateError(
                                f"Quarterly proposal {clean_id!r} missing proposed_record payload"
                            )
                        proposed_rec = replace(
                            FrozenRegimeParamRecord.from_dict(raw_prop),
                            is_active=True,
                        )
                        proposed_rec.validate()

                        prev_active = self._get_frozen_params_cur(
                            cur,
                            proposed_rec.vol_bucket,
                            proposed_rec.liq_bucket,
                            proposed_rec.dominant_style,
                        )
                        snap_key = _build_qcal_style_key(
                            _QCAL_SNAPSHOT_STYLE_PREFIX,
                            proposed_rec.archetype_id,
                            clean_id,
                        )
                        snap_template = prev_active if prev_active is not None else proposed_rec
                        snap_payload = {
                            "quarterly_snapshot": {
                                "proposal_id": clean_id,
                                "captured_at": now_utc.isoformat(),
                                "captured_by": clean_approver,
                                "had_previous_active": prev_active is not None,
                                "target_vol_bucket": proposed_rec.vol_bucket.value,
                                "target_liq_bucket": proposed_rec.liq_bucket.value,
                                "target_dominant_style": str(proposed_rec.dominant_style).strip().upper(),
                                "target_archetype_id": proposed_rec.archetype_id.value,
                                "previous_record": (
                                    prev_active.to_dict() if prev_active is not None else None
                                ),
                            }
                        }
                        self._upsert_staging_row_cur(
                            cur,
                            vol_bucket=proposed_rec.vol_bucket.value,
                            liq_bucket=proposed_rec.liq_bucket.value,
                            staging_style_key=snap_key,
                            template_record=snap_template,
                            stress_report_json=snap_payload,
                            pooled_sample_trades=(
                                int(prev_active.pooled_sample_trades) if prev_active is not None else 0
                            ),
                            stress_missed_fill_rate=(
                                float(prev_active.stress_missed_fill_rate)
                                if prev_active is not None
                                else 0.0
                            ),
                            stress_passed=bool(prev_active.stress_passed) if prev_active is not None else False,
                            stamped_at=now_utc,
                        )

                        # Promote proposed record to live active table atomically inside the same TX
                        self._upsert_record_cur(cur, proposed_rec)

                        qmeta["status"] = QUARTERLY_PROPOSAL_STATUS_APPROVED
                        qmeta["approver"] = clean_approver
                        qmeta["approved_at"] = now_utc.isoformat()
                        qmeta["decision_note"] = clean_note
                        qmeta["had_previous_active"] = prev_active is not None
                        qmeta["previous_record"] = (
                            prev_active.to_dict() if prev_active is not None else None
                        )
                        report_dict["quarterly_proposal"] = qmeta
                        cur.execute(
                            """
                            UPDATE frozen_regime_param_table
                            SET stress_report_json = %s,
                                calibrated_at = %s,
                                is_active = FALSE
                            WHERE vol_bucket = %s
                              AND liq_bucket = %s
                              AND dominant_style = %s
                            """,
                            (Json(report_dict), now_utc, vb_s, lb_s, staging_key),
                        )
                        updated_rows.append((vb_s, lb_s, staging_key, report_dict))

                    return self._assemble_proposal_from_rows(clean_id, updated_rows)
        finally:
            conn.close()

    def reject_quarterly_proposal(
        self,
        proposal_id: str,
        *,
        reviewer: str,
        reason: str = "",
    ) -> QuarterlyRegimeCalibrationProposal:
        """Mark a `PENDING_APPROVAL` quarterly proposal `REJECTED` without modifying live active rows."""
        clean_id = _validate_proposal_id(proposal_id, "q")
        clean_reviewer = str(reviewer or "").strip()
        if not clean_reviewer:
            raise ValueError("reviewer must be a non-empty identifier")
        clean_reason = str(reason or "").strip()
        now_utc = datetime.now(tz=UTC)

        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT vol_bucket, liq_bucket, dominant_style, stress_report_json
                        FROM frozen_regime_param_table
                        WHERE SPLIT_PART(dominant_style, ':', 1) = 'QCAL_PENDING'
                          AND SPLIT_PART(dominant_style, ':', 3) = %s
                        ORDER BY vol_bucket, liq_bucket, dominant_style
                        FOR UPDATE
                        """,
                        (clean_id,),
                    )
                    rows = cur.fetchall()
                    if not rows:
                        raise QuarterlyProposalStateError(
                            f"Quarterly regime calibration proposal {clean_id!r} not found"
                        )
                    updated_rows: List[Tuple[Any, ...]] = []
                    for vb_s, lb_s, staging_key, raw_report in rows:
                        report_dict = self._parse_json_mapping(raw_report)
                        qmeta = self._parse_json_mapping(report_dict.get("quarterly_proposal"))
                        cur_status = str(qmeta.get("status") or "")
                        if cur_status != QUARTERLY_PROPOSAL_STATUS_PENDING:
                            raise QuarterlyProposalStateError(
                                f"Quarterly proposal {clean_id!r} cannot be rejected from status={cur_status!r}"
                            )
                        qmeta["status"] = QUARTERLY_PROPOSAL_STATUS_REJECTED
                        qmeta["rejected_by"] = clean_reviewer
                        qmeta["rejected_at"] = now_utc.isoformat()
                        qmeta["decision_note"] = clean_reason
                        report_dict["quarterly_proposal"] = qmeta
                        cur.execute(
                            """
                            UPDATE frozen_regime_param_table
                            SET stress_report_json = %s,
                                calibrated_at = %s,
                                is_active = FALSE
                            WHERE vol_bucket = %s
                              AND liq_bucket = %s
                              AND dominant_style = %s
                            """,
                            (Json(report_dict), now_utc, vb_s, lb_s, staging_key),
                        )
                        updated_rows.append((vb_s, lb_s, staging_key, report_dict))
                    return self._assemble_proposal_from_rows(clean_id, updated_rows)
        finally:
            conn.close()

    def rollback_quarterly_proposal(
        self,
        proposal_id: str,
        *,
        actor: str,
        reason: str = "",
    ) -> QuarterlyRegimeCalibrationProposal:
        """Atomically restore the prior `frozen_regime_param_table` snapshot captured at approval time."""
        clean_id = _validate_proposal_id(proposal_id, "q")
        clean_actor = str(actor or "").strip()
        if not clean_actor:
            raise ValueError("actor must be a non-empty identifier for quarterly regime rollback")
        clean_reason = str(reason or "").strip()
        now_utc = datetime.now(tz=UTC)

        conn = self._connect()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT vol_bucket, liq_bucket, dominant_style, stress_report_json
                        FROM frozen_regime_param_table
                        WHERE SPLIT_PART(dominant_style, ':', 1) = 'QCAL_PENDING'
                          AND SPLIT_PART(dominant_style, ':', 3) = %s
                        ORDER BY vol_bucket, liq_bucket, dominant_style
                        FOR UPDATE
                        """,
                        (clean_id,),
                    )
                    prop_rows = cur.fetchall()
                    if not prop_rows:
                        raise QuarterlyProposalStateError(
                            f"Quarterly regime calibration proposal {clean_id!r} not found"
                        )
                    cur.execute(
                        """
                        SELECT vol_bucket, liq_bucket, archetype_id, dominant_style, stress_report_json
                        FROM frozen_regime_param_table
                        WHERE SPLIT_PART(dominant_style, ':', 1) = 'QCAL_SNAPSHOT'
                          AND SPLIT_PART(dominant_style, ':', 3) = %s
                        ORDER BY vol_bucket, liq_bucket, dominant_style
                        FOR UPDATE
                        """,
                        (clean_id,),
                    )
                    snap_rows = cur.fetchall()
                    snap_by_cell: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
                    for s_vb, s_lb, s_arch, _s_style, s_raw in snap_rows:
                        s_report = self._parse_json_mapping(s_raw)
                        s_meta = self._parse_json_mapping(s_report.get("quarterly_snapshot"))
                        if s_meta:
                            snap_by_cell[(str(s_vb), str(s_lb), str(s_arch))] = s_meta

                    updated_rows: List[Tuple[Any, ...]] = []
                    for vb_s, lb_s, staging_key, raw_report in prop_rows:
                        report_dict = self._parse_json_mapping(raw_report)
                        qmeta = self._parse_json_mapping(report_dict.get("quarterly_proposal"))
                        cur_status = str(qmeta.get("status") or "")
                        if cur_status != QUARTERLY_PROPOSAL_STATUS_APPROVED:
                            raise QuarterlyProposalStateError(
                                f"Quarterly proposal {clean_id!r} cannot be rolled back from status={cur_status!r}"
                            )
                        target_arch = str(qmeta.get("target_archetype_id") or "")
                        target_style = str(qmeta.get("target_dominant_style") or target_arch)
                        snap_meta = snap_by_cell.get((str(vb_s), str(lb_s), target_arch))
                        if snap_meta is None:
                            raise QuarterlyProposalStateError(
                                f"Missing rollback snapshot for proposal {clean_id!r} cell=({vb_s}, {lb_s}, {target_arch})"
                            )

                        if snap_meta.get("had_previous_active") and isinstance(
                            snap_meta.get("previous_record"), Mapping
                        ):
                            prev_rec = replace(
                                FrozenRegimeParamRecord.from_dict(snap_meta["previous_record"]),
                                is_active=True,
                            )
                            self._upsert_record_cur(cur, prev_rec)
                        else:
                            self._deactivate_cell_cur(cur, str(vb_s), str(lb_s), target_style)

                        qmeta["status"] = QUARTERLY_PROPOSAL_STATUS_ROLLED_BACK
                        qmeta["rolled_back_by"] = clean_actor
                        qmeta["rolled_back_at"] = now_utc.isoformat()
                        qmeta["decision_note"] = clean_reason or str(qmeta.get("decision_note") or "")
                        report_dict["quarterly_proposal"] = qmeta
                        cur.execute(
                            """
                            UPDATE frozen_regime_param_table
                            SET stress_report_json = %s,
                                calibrated_at = %s,
                                is_active = FALSE
                            WHERE vol_bucket = %s
                              AND liq_bucket = %s
                              AND dominant_style = %s
                            """,
                            (Json(report_dict), now_utc, vb_s, lb_s, staging_key),
                        )
                        updated_rows.append((vb_s, lb_s, staging_key, report_dict))

                    return self._assemble_proposal_from_rows(clean_id, updated_rows)
        finally:
            conn.close()


def approve_quarterly_regime_calibration(
    proposal_id: str,
    *,
    approver: str,
    decision_note: str = "",
    dsn: str | None = None,
    param_table: FrozenRegimeParamTable | None = None,
) -> QuarterlyRegimeCalibrationProposal:
    """L2 human approval entrypoint promoting a staged quarterly calibration proposal to live active table."""
    table = param_table if param_table is not None else FrozenRegimeParamTable(dsn=dsn)
    return table.approve_quarterly_proposal(
        proposal_id,
        approver=approver,
        decision_note=decision_note,
    )


def reject_quarterly_regime_calibration(
    proposal_id: str,
    *,
    reviewer: str,
    reason: str = "",
    dsn: str | None = None,
    param_table: FrozenRegimeParamTable | None = None,
) -> QuarterlyRegimeCalibrationProposal:
    """Reject a staged `PENDING_APPROVAL` quarterly calibration proposal."""
    table = param_table if param_table is not None else FrozenRegimeParamTable(dsn=dsn)
    return table.reject_quarterly_proposal(
        proposal_id,
        reviewer=reviewer,
        reason=reason,
    )


def rollback_quarterly_regime_calibration(
    proposal_id: str,
    *,
    actor: str,
    reason: str = "",
    dsn: str | None = None,
    param_table: FrozenRegimeParamTable | None = None,
) -> QuarterlyRegimeCalibrationProposal:
    """Rollback an approved quarterly calibration proposal to its pre-approval snapshot."""
    table = param_table if param_table is not None else FrozenRegimeParamTable(dsn=dsn)
    return table.rollback_quarterly_proposal(
        proposal_id,
        actor=actor,
        reason=reason,
    )


@dataclass(frozen=True)
class RegimeCandidateEvaluation:
    """Evaluation outcome for a single candidate parameter tuple on a 3x2 regime bucket."""

    vol_bucket: VolBucket
    liq_bucket: LiqBucket
    dominant_style: str
    archetype_id: StrategyArchetypeId
    params: Dict[str, Any]
    passed: bool
    pooled_sample_trades: int
    pooled_sharpe: float
    pooled_dsr: float
    stress_missed_fill_rate: float
    failure_reasons: Tuple[str, ...]
    stress_reports: Tuple[StressFalsificationReport, ...]
    frozen_record: FrozenRegimeParamRecord | None = None
    execution_spec: ExecutionSpec = field(default_factory=ExecutionSpec)
    h0_paired_delta_r: float = 0.0
    h0_paired_nw_t_stat: float = 0.0
    by_fdr_q_value: float = 1.0
    oos_event_count: int = 0
    pooled_expectancy_r: float = 0.0
    independent_trading_days: int = 0
    session_clustered_se: float = 0.0
    by_fdr_hurdle_delta_r: float = 0.0
    h0_hysteresis_margin_r: float = 0.0
    cleared_h0_hysteresis: bool = False
    significance_alpha: float = 0.05


@dataclass(frozen=True)
class RegimeCellCalibrationResult:
    """Calibration outcome for one `(vol_bucket, liq_bucket, dominant_style)` cell."""

    vol_bucket: VolBucket
    liq_bucket: LiqBucket
    dominant_style: str
    archetype_id: StrategyArchetypeId
    selected_record: FrozenRegimeParamRecord | None
    evaluated_candidates: Tuple[RegimeCandidateEvaluation, ...]
    persisted: bool
    independent_trading_days: int = 0
    retained_h0: bool = True
    h0_retention_reason: str = ""
    staged_proposal_id: str | None = None
    staged_proposal: QuarterlyRegimeCalibrationProposal | None = None


@dataclass(frozen=True)
class ConditionalSwingEvent:
    """A single conditional Top-K swing event window `[tau, tau + h]`."""

    symbol: str
    start_ns: int
    end_ns: int
    horizon_sessions: int = DEFAULT_SWING_HORIZON_SESSIONS
    score: float = 0.0
    benchmark_return_pct: float | None = None


@dataclass(frozen=True)
class _PanelCalibrationContext:
    """Internal context forwarded from `calibrate_from_panel_matrices` without altering `calibrate_regime_cell` call signature."""

    execution_spec_grid: Tuple[ExecutionSpec, ...]
    bars_1m_by_symbol: Mapping[str, Sequence[Bar]] | None = None
    bars_1d_by_symbol: Mapping[str, Sequence[Bar]] | None = None
    alpha_scores_by_symbol: Mapping[str, Sequence[Tuple[int, float]]] | None = None
    conditional_events: Tuple[ConditionalSwingEvent, ...] | None = None
    verified_alpha_expectancy_pct: float | None = None
    bucket_universe_symbol_count: int | None = None
    total_family_trials: int | None = None
    holding_horizon_sessions: int = DEFAULT_SWING_HORIZON_SESSIONS
    panel_staging_deferred: bool = False
    quarter_label: str | None = None
    as_of_date: date | None = None
    system_config: SystemConfig | None = None

    @classmethod
    def from_task(
        cls,
        task: Mapping[str, Any],
        *,
        panel_staging_deferred: bool = False,
        quarter_label: str | None = None,
        as_of_date: date | None = None,
    ) -> _PanelCalibrationContext:
        return cls(
            execution_spec_grid=task["execution_spec_grid"],
            bars_1m_by_symbol=task.get("bars_1m_by_symbol"),
            bars_1d_by_symbol=task.get("bars_1d_by_symbol"),
            alpha_scores_by_symbol=task.get("alpha_scores_by_symbol"),
            conditional_events=task.get("conditional_events"),
            verified_alpha_expectancy_pct=task.get("verified_alpha_expectancy_pct"),
            bucket_universe_symbol_count=task.get("bucket_universe_symbol_count"),
            total_family_trials=task.get("total_family_trials"),
            holding_horizon_sessions=task.get("holding_horizon_sessions", DEFAULT_SWING_HORIZON_SESSIONS),
            panel_staging_deferred=panel_staging_deferred,
            quarter_label=quarter_label,
            as_of_date=as_of_date,
            system_config=task.get("system_config"),
        )


class CausalMarketMicrostructureEstimator:
    """Computes strictly causal `daily_atr_14` (from `1d` bars) and empirical `MarketImpactSpec`."""

    @staticmethod
    def _ny_date_from_ns(ts_ns: int) -> date:
        if ts_ns > 100_000_000_000_000_000:
            if ts_ns % 86_400_000_000_000 == 0:
                return datetime.fromtimestamp(ts_ns / 1e9, tz=UTC).date()
            return datetime.fromtimestamp(ts_ns / 1e9, tz=UTC).astimezone(ET_TZ).date()
        return datetime(1970, 1, 1, tzinfo=UTC).date()

    @classmethod
    def _aggregate_daily_ohlcv(
        cls,
        bars: Sequence[Bar],
        cutoff_ts_ns: int | None = None,
    ) -> List[Tuple[date, float, float, float, float, float]]:
        sorted_b = sorted(
            [
                b
                for b in bars
                if cutoff_ts_ns is None or int(b.ts_init) <= int(cutoff_ts_ns)
            ],
            key=lambda b: int(b.ts_init),
        )
        if not sorted_b:
            return []
        by_day: Dict[date, List[float]] = {}
        order_days: List[date] = []
        for b in sorted_b:
            d_key = cls._ny_date_from_ns(int(b.ts_init))
            o_px = float(b.open)
            h_px = float(b.high)
            l_px = float(b.low)
            c_px = float(b.close)
            v_qty = max(0.0, float(b.volume))
            if d_key not in by_day:
                order_days.append(d_key)
                by_day[d_key] = [o_px, h_px, l_px, c_px, v_qty]
            else:
                agg = by_day[d_key]
                agg[1] = max(agg[1], h_px)
                agg[2] = min(agg[2], l_px)
                agg[3] = c_px
                agg[4] += v_qty
        return [(d, *by_day[d]) for d in order_days]

    @classmethod
    def compute_daily_atr_14(
        cls,
        primary_bars: Sequence[Bar],
        *,
        bars_1d: Sequence[Bar] | None = None,
        cutoff_ts_ns: int | None = None,
    ) -> Decimal | None:
        """Computes `ATR_14` strictly from `1d` bars (or NY-session `1d` aggregates — NEVER `15m` bar ATR)."""
        if bars_1d:
            d_bars = sorted(
                [
                    b
                    for b in bars_1d
                    if cutoff_ts_ns is None or int(b.ts_init) <= int(cutoff_ts_ns)
                ],
                key=lambda b: int(b.ts_init),
            )
            if len(d_bars) >= 2:
                atr_val = rolling_atr(
                    [float(b.high) for b in d_bars],
                    [float(b.low) for b in d_bars],
                    [float(b.close) for b in d_bars],
                    min(14, len(d_bars)),
                )
                if math.isfinite(atr_val) and atr_val > 0.0:
                    return Decimal(f"{atr_val:.6f}")

        daily_ohlcv = cls._aggregate_daily_ohlcv(primary_bars, cutoff_ts_ns=cutoff_ts_ns)
        if len(daily_ohlcv) >= 2:
            atr_val = rolling_atr(
                [row[2] for row in daily_ohlcv],
                [row[3] for row in daily_ohlcv],
                [row[4] for row in daily_ohlcv],
                min(14, len(daily_ohlcv)),
            )
            if math.isfinite(atr_val) and atr_val > 0.0:
                return Decimal(f"{atr_val:.6f}")
        return None

    @classmethod
    def estimate_market_impact(
        cls,
        primary_bars: Sequence[Bar],
        *,
        bars_1d: Sequence[Bar] | None = None,
        cutoff_ts_ns: int | None = None,
        ref_px: float = 100.0,
        daily_atr_14: Decimal | None = None,
    ) -> Dict[str, float]:
        """Estimates empirical `(half_spread_bps, impact_coefficient_y, adv_20_shares, daily_sigma)` strictly causally."""
        causal_bars = sorted(
            [
                b
                for b in primary_bars
                if cutoff_ts_ns is None or int(b.ts_init) <= int(cutoff_ts_ns)
            ],
            key=lambda b: int(b.ts_init),
        )
        eff_ref = ref_px if (math.isfinite(ref_px) and ref_px > 0.0) else 100.0
        if causal_bars and eff_ref <= 0.0:
            eff_ref = float(causal_bars[-1].close)

        if bars_1d:
            d_bars = sorted(
                [
                    b
                    for b in bars_1d
                    if cutoff_ts_ns is None or int(b.ts_init) <= int(cutoff_ts_ns)
                ],
                key=lambda b: int(b.ts_init),
            )
            day_vols = [max(0.0, float(b.volume)) for b in d_bars if float(b.volume) > 0.0]
        else:
            daily_ohlcv = cls._aggregate_daily_ohlcv(causal_bars, cutoff_ts_ns=cutoff_ts_ns)
            day_vols = [row[5] for row in daily_ohlcv if row[5] > 0.0]

        if day_vols:
            adv_20_shares = max(1.0, float(statistics.fmean(day_vols[-20:])))
        elif causal_bars:
            bar_vols = [max(0.0, float(b.volume)) for b in causal_bars if float(b.volume) > 0.0]
            bars_per_day = max(
                1.0,
                (6.5 * 3600.0 * 1e9) / float(max(1, _bar_step_ns(causal_bars[0]))),
            )
            adv_20_shares = max(1.0, float(statistics.fmean(bar_vols)) * bars_per_day) if bar_vols else 100_000.0
        else:
            adv_20_shares = 100_000.0

        tick_sz = float(rule_612_tick_size(Decimal(f"{max(eff_ref, 0.0):.6f}")))
        tick_half_bps = (tick_sz / (2.0 * max(eff_ref, tick_sz))) * 10_000.0

        if daily_atr_14 is not None and float(daily_atr_14) > 0.0 and eff_ref > 0.0:
            daily_sigma = float(daily_atr_14) / eff_ref
        elif len(causal_bars) >= 3:
            rets = [
                (float(causal_bars[i].close) / float(causal_bars[i - 1].close)) - 1.0
                for i in range(1, len(causal_bars))
                if float(causal_bars[i - 1].close) > 0.0
            ]
            step_ns = _bar_step_ns(causal_bars[0])
            bars_per_day = 1.0 if step_ns >= 86_400_000_000_000 else max(1.0, (6.5 * 3600.0 * 1e9) / float(step_ns))
            range_sigma = (
                max(
                    tick_sz / max(eff_ref, tick_sz),
                    (float(causal_bars[-1].high) - float(causal_bars[-1].low)) / max(eff_ref, tick_sz),
                )
                if causal_bars
                else tick_sz / max(eff_ref, tick_sz)
            )
            daily_sigma = (
                max(tick_sz / max(eff_ref, tick_sz), statistics.stdev(rets) * math.sqrt(bars_per_day))
                if len(rets) >= 2
                else range_sigma
            )
        else:
            daily_sigma = (
                max(
                    tick_sz / max(eff_ref, tick_sz),
                    (float(causal_bars[-1].high) - float(causal_bars[-1].low)) / max(eff_ref, tick_sz),
                )
                if causal_bars
                else tick_sz / max(eff_ref, tick_sz)
            )

        if causal_bars:
            rel_ranges = [
                ((float(b.high) - float(b.low)) / float(b.close)) * 10_000.0
                for b in causal_bars[-min(len(causal_bars), 260) :]
                if float(b.close) > 0.0
            ]
            step_ns = _bar_step_ns(causal_bars[0])
            bars_per_day = 1.0 if step_ns >= 86_400_000_000_000 else max(1.0, (6.5 * 3600.0 * 1e9) / float(step_ns))
            emp_half_bps = (
                0.5 * float(statistics.median(rel_ranges)) / math.sqrt(bars_per_day)
                if rel_ranges
                else tick_half_bps
            )
            half_spread_bps = max(tick_half_bps, emp_half_bps)
        else:
            half_spread_bps = tick_half_bps

        kyle_ratios: List[float] = []
        if len(causal_bars) >= 3 and daily_sigma > 0.0 and adv_20_shares > 0.0:
            for idx in range(1, len(causal_bars)):
                prev_c = float(causal_bars[idx - 1].close)
                curr_c = float(causal_bars[idx].close)
                curr_v = max(1.0, float(causal_bars[idx].volume))
                if prev_c <= 0.0:
                    continue
                abs_ret = abs(curr_c / prev_c - 1.0)
                part_sqrt = math.sqrt(curr_v / adv_20_shares)
                denom = daily_sigma * part_sqrt
                if abs_ret > 0.0 and denom > 1e-12:
                    kyle_ratios.append(abs_ret / denom)
        if kyle_ratios:
            impact_y = max(tick_half_bps * 1e-4, float(statistics.median(kyle_ratios)))
        else:
            impact_y = max(tick_half_bps * 1e-4, 1.0)

        return {
            "half_spread_bps": round(float(half_spread_bps), 4),
            "impact_coefficient_y": round(float(impact_y), 4),
            "adv_20_shares": round(float(adv_20_shares), 2),
            "daily_sigma": round(float(daily_sigma), 6),
        }


class ConditionalSwingEventExtractor:
    """Extracts chronological conditional Top-K swing event windows `[tau, tau + h]` strictly causally."""

    @staticmethod
    def _causal_archetype_score(
        bars_before: Sequence[Bar],
        archetype_id: StrategyArchetypeId,
    ) -> float:
        if len(bars_before) < 6:
            return 0.0
        closes = [float(b.close) for b in bars_before[-60:]]
        highs = [float(b.high) for b in bars_before[-60:]]
        lows = [float(b.low) for b in bars_before[-60:]]
        vols = [float(b.volume) for b in bars_before[-60:]]
        if archetype_id == StrategyArchetypeId.TREND_MOMENTUM:
            fast_n = min(5, len(closes))
            slow_n = min(15, len(closes))
            scale = max(rolling_std(closes[-slow_n:]), 1e-6)
            slope_diff = rolling_linear_slope(closes[-fast_n:]) - rolling_linear_slope(closes[-slow_n:])
            return ((rolling_mean(closes[-fast_n:]) - rolling_mean(closes[-slow_n:])) + slope_diff * fast_n) / scale
        if archetype_id == StrategyArchetypeId.VOLATILITY_BREAKOUT:
            win_n = min(len(closes), len(vols), 20)
            q_px = empirical_rank_quantile(closes[-win_n:], closes[-1])
            q_vol = empirical_rank_quantile(vols[-win_n:], vols[-1])
            return q_px + q_vol
        if archetype_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION:
            slow_n = min(len(closes), 20)
            scale = max(rolling_std(closes[-slow_n:]), 1e-6)
            return (closes[-1] - closes[-slow_n]) / scale
        # MEAN_REVERSION: higher score for deeper oversold residual
        slow_n = min(15, len(closes))
        typ = [(h + lo + c) / 3.0 for h, lo, c in zip(highs[-slow_n:], lows[-slow_n:], closes[-slow_n:], strict=False)]
        anchor = rolling_vwap(typ, vols[-slow_n:], slow_n)
        res = [c - anchor for c in closes[-min(len(closes), 20) :]]
        mad_z = rolling_mad_zscore(res, closes[-1] - anchor)
        return -mad_z

    @classmethod
    def extract_events(
        cls,
        *,
        primary_bars_by_symbol: Mapping[str, Sequence[Bar]],
        archetype_id: StrategyArchetypeId,
        warmup_bars_min: int,
        horizon_sessions: int = DEFAULT_SWING_HORIZON_SESSIONS,
        alpha_scores_by_symbol: Mapping[str, Sequence[Tuple[int, float]]] | None = None,
        min_required_events: int = MIN_POOLED_REGIME_SAMPLE_TRADES,
    ) -> List[ConditionalSwingEvent]:
        if not primary_bars_by_symbol:
            return []

        # Partition each symbol's primary bars into chronological session buckets
        session_bars_by_sym: Dict[str, List[Tuple[int, int, List[Bar]]]] = {}
        all_session_keys: set[date] = set()
        for sym, seq in primary_bars_by_symbol.items():
            sorted_seq = sorted(seq, key=lambda b: int(b.ts_init))
            if not sorted_seq:
                continue
            by_date: Dict[date, List[Bar]] = {}
            for b in sorted_seq:
                d_key = CausalMarketMicrostructureEstimator._ny_date_from_ns(int(b.ts_init))
                by_date.setdefault(d_key, []).append(b)
                all_session_keys.add(d_key)
            if len(by_date) >= 4:
                sess_list = [
                    (int(by_date[d][0].ts_init), int(by_date[d][-1].ts_init), by_date[d])
                    for d in sorted(by_date.keys())
                ]
            else:
                step_b = max(4, min(26, max(4, len(sorted_seq) // 12)))
                sess_list = [
                    (int(sorted_seq[i].ts_init), int(sorted_seq[min(len(sorted_seq) - 1, i + step_b - 1)].ts_init), sorted_seq[i : i + step_b])
                    for i in range(0, len(sorted_seq), step_b)
                ]
            session_bars_by_sym[sym] = sess_list

        if not session_bars_by_sym:
            return []

        alpha_lookup: Dict[str, List[Tuple[int, float]]] = {}
        if alpha_scores_by_symbol:
            for sym, seq in alpha_scores_by_symbol.items():
                norm_s = normalize_equity_symbol(sym)
                alpha_lookup[norm_s] = sorted(
                    [(int(ts), float(sc)) for ts, sc in seq if math.isfinite(float(sc))],
                    key=lambda item: item[0],
                )

        # Align decision sessions on a common ordered timeline
        all_sess_starts: List[int] = sorted(
            {
                sess[0]
                for sess_list in session_bars_by_sym.values()
                for sess in sess_list
            }
        )
        if len(all_sess_starts) < 3:
            return []

        max_sess_len = max(len(v) for v in session_bars_by_sym.values())
        eff_h = min(max(1, int(horizon_sessions)), max(1, max_sess_len // 4))

        # Estimate warmup sessions needed before first event
        sample_sym_sess = next(iter(session_bars_by_sym.values()))
        avg_bars_per_sess = max(1, int(round(sum(len(s[2]) for s in sample_sym_sess) / max(1, len(sample_sym_sess)))))
        warmup_sess = min(
            max(1, len(all_sess_starts) // 4),
            max(1, math.ceil(max(2, int(warmup_bars_min)) / float(avg_bars_per_sess))),
        )

        # Index symbol bars up to each timestamp for causal scoring
        sym_all_bars: Dict[str, List[Bar]] = {
            sym: [b for _, _, bl in sess_list for b in bl]
            for sym, sess_list in session_bars_by_sym.items()
        }
        sym_ts_index: Dict[str, List[int]] = {
            sym: [int(b.ts_init) for b in bl]
            for sym, bl in sym_all_bars.items()
        }

        import bisect

        session_candidates: List[List[ConditionalSwingEvent]] = []
        for s_idx in range(warmup_sess, max(warmup_sess + 1, len(all_sess_starts) - eff_h)):
            tau_ns = all_sess_starts[s_idx]
            tau_ny_date = CausalMarketMicrostructureEstimator._ny_date_from_ns(tau_ns)
            day_scored: List[Tuple[float, str, int, int]] = []
            for sym, sess_list in session_bars_by_sym.items():
                # Find session with exact NY session date match for tau_ns
                sym_starts = [s[0] for s in sess_list]
                raw_pos = bisect.bisect_left(sym_starts, tau_ns)
                pos: int | None = None
                for cand in (raw_pos, raw_pos - 1):
                    if 0 <= cand < len(sess_list) and (
                        CausalMarketMicrostructureEstimator._ny_date_from_ns(sess_list[cand][0])
                        == tau_ny_date
                    ):
                        pos = cand
                        break
                if pos is None:
                    continue
                end_pos = min(len(sess_list) - 1, pos + eff_h - 1)
                if end_pos < pos:
                    continue
                win_start = sess_list[pos][0]
                win_end = sess_list[end_pos][1]

                bar_cut = bisect.bisect_left(sym_ts_index[sym], win_start)
                if bar_cut < 6:
                    continue
                if alpha_lookup.get(sym):
                    a_seq = alpha_lookup[sym]
                    a_pos = bisect.bisect_left([x[0] for x in a_seq], win_start) - 1
                    score = a_seq[a_pos][1] if a_pos >= 0 else 0.0
                else:
                    score = cls._causal_archetype_score(sym_all_bars[sym][:bar_cut], archetype_id)
                day_scored.append((score, sym, win_start, win_end))

            if not day_scored:
                continue
            day_scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
            session_candidates.append(
                [
                    ConditionalSwingEvent(
                        symbol=sym,
                        start_ns=ws,
                        end_ns=we,
                        horizon_sessions=eff_h,
                        score=sc,
                    )
                    for sc, sym, ws, we in day_scored
                ]
            )

        if not session_candidates:
            return []

        n_sessions = len(session_candidates)
        max_avail = max(len(day_list) for day_list in session_candidates)
        # Default Top-K = top quartile capped at 4 (matching L1 HARD_MAX_CANDIDATES)
        k_top = min(max_avail, max(1, min(4, math.ceil(max_avail * 0.25))))
        target_total_with_is = math.ceil(float(min_required_events) / 0.70)
        if k_top * n_sessions < target_total_with_is and max_avail > k_top:
            # Expand strictly within the top half of the cross-section if needed to meet OOS depth
            k_cap = max(k_top, max_avail // 2)
            k_top = min(k_cap, max(k_top, math.ceil(target_total_with_is / max(1, n_sessions))))

        extracted: List[ConditionalSwingEvent] = []
        for day_list in session_candidates:
            extracted.extend(day_list[:k_top])
        extracted.sort(key=lambda ev: (ev.start_ns, ev.symbol))
        return extracted


def _run_panel_cell_calibration_task(
    task: Mapping[str, Any],
) -> Tuple[VolBucket, LiqBucket, str, StrategyArchetypeId, FrozenRegimeParamRecord | None, Dict[str, Any]]:
    """Spawned worker entrypoint for parallel 3x2 `(vol_bucket, liq_bucket, archetype_id)` cell calibration."""
    runner_cfg = task["runner_config"]
    worker_runner = IsomorphicBacktestRunner(
        dsn=None,
        starting_capital_usd=runner_cfg["starting_capital_usd"],
        effective_trials=runner_cfg["effective_trials"],
        venue_name=task["venue_name"],
        fee_schedule=runner_cfg["fee_schedule"],
        market_impact_spec=runner_cfg["market_impact_spec"],
        half_spread_bps=runner_cfg["explicit_half_spread_bps"],
        impact_coefficient_y=runner_cfg["explicit_impact_y"],
        system_config=runner_cfg["system_config"],
    )
    worker_falsifier = StressFalsifier(
        worker_runner,
        max_missed_fill_rate=task["max_missed_fill_rate"],
    )
    worker_calibrator = OfflineRegimePanelCalibrator(
        dsn=None,
        runner=worker_runner,
        falsifier=worker_falsifier,
        param_table=None,
        min_pooled_sample_trades=task["min_pooled_sample_trades"],
        max_missed_fill_rate=task["max_missed_fill_rate"],
        venue_name=task["venue_name"],
        system_config=task.get("system_config"),
        min_independent_trading_days=task.get("min_independent_trading_days"),
    )
    worker_calibrator._pending_panel_context = _PanelCalibrationContext.from_task(task)
    try:
        res = worker_calibrator.calibrate_regime_cell(
            vol_bucket=task["vol_bucket"], liq_bucket=task["liq_bucket"],
            dominant_style=task["arch_id"], symbol_bars=task["symbol_bars"],
            candidate_param_grid=task["candidate_param_grid"],
            raw_low_by_symbol_ts_ns=task["raw_low_by_symbol_ts_ns"], persist=False,
        )
    finally:
        worker_calibrator._pending_panel_context = None
    bar_tf_hint = str(
        task["candidate_param_grid"][0].get("bar_timeframe", "15m")
        if task.get("candidate_param_grid")
        else "15m"
    )
    audit_summary = _summarize_cell_calibration_outcome(res, bar_timeframe=bar_tf_hint)
    return (
        res.vol_bucket,
        res.liq_bucket,
        res.dominant_style,
        res.archetype_id,
        res.selected_record,
        audit_summary,
    )


class OfflineRegimePanelCalibrator:
    """
    Stage 2.4 Offline 3x2 Pooled Regime Panel Calibrator.

    Evaluates archetype parameter candidates across pooled Top-5% swing windows
    within each `(VolBucket, LiqBucket, dominant_style)` cell using
    `IsomorphicBacktestRunner` and `StressFalsifier` (4 counterfactual stress gates
    including `missed_fill_rate <= 0.35` and `raw_low` stop triggers), persisting
    surviving frozen parameter sets to PostgreSQL `frozen_regime_param_table`.
    """

    def __init__(
        self,
        dsn: str | None = None,
        *,
        runner: IsomorphicBacktestRunner | None = None,
        falsifier: StressFalsifier | None = None,
        param_table: FrozenRegimeParamTable | None = None,
        min_pooled_sample_trades: int = MIN_POOLED_REGIME_SAMPLE_TRADES,
        max_missed_fill_rate: float = MAX_LIMIT_COLLAR_MISSED_FILL_RATE,
        venue_name: str = "ALPACA",
        system_config: SystemConfig | None = None,
        min_independent_trading_days: int | None = None,
    ) -> None:
        self._dsn = resolve_database_dsn(dsn) if dsn is not None else None
        self._system_config = system_config if system_config is not None else SystemConfig()
        self._min_independent_trading_days = (
            max(1, int(min_independent_trading_days))
            if min_independent_trading_days is not None
            else resolve_min_independent_trading_days(self._system_config)
        )
        self._runner = runner or IsomorphicBacktestRunner(
            dsn=self._dsn,
            venue_name=venue_name,
            system_config=self._system_config,
        )
        self._falsifier = falsifier or StressFalsifier(
            self._runner,
            max_missed_fill_rate=max_missed_fill_rate,
        )
        self._param_table = param_table or (
            FrozenRegimeParamTable(dsn=self._dsn) if self._dsn is not None else None
        )
        self._min_pooled_sample_trades = max(1, int(min_pooled_sample_trades))
        self._max_missed_fill_rate = min(1.0, max(0.0, float(max_missed_fill_rate)))
        self._venue_name = str(venue_name or "ALPACA").strip().upper()
        self._pending_panel_context: _PanelCalibrationContext | None = None
        self._last_staged_proposal: QuarterlyRegimeCalibrationProposal | None = None

    @property
    def param_table(self) -> FrozenRegimeParamTable | None:
        return self._param_table

    @property
    def last_staged_proposal(self) -> QuarterlyRegimeCalibrationProposal | None:
        return self._last_staged_proposal

    def _clear_runner_last_refs(self) -> None:
        """Clears retained disposed PyO3/actor references on `_runner` after calibration."""
        seen: set[int] = set()
        for runner_obj in (self._runner, getattr(self._falsifier, "_runner", None)):
            if runner_obj is None or id(runner_obj) in seen:
                continue
            seen.add(id(runner_obj))
            for attr in (
                "_last_plan_gate_backend",
                "_last_oco_monitor",
                "_last_telemetry_actor",
                "_last_strategy",
            ):
                if hasattr(runner_obj, attr):
                    setattr(runner_obj, attr, None)

    def _build_calibration_plan_item(
        self,
        *,
        symbol: str,
        archetype_id: StrategyArchetypeId,
        params: Mapping[str, Any],
        bars: Sequence[Bar],
        bars_1d: Sequence[Bar] | None = None,
        execution_spec: ExecutionSpec | Mapping[str, Any] | None = None,
        cutoff_ts_ns: int | None = None,
    ) -> Tuple[PlanItemContract, Decimal]:
        sym = normalize_equity_symbol(symbol)
        inst_id = str(params.get("instrument_id") or f"{sym}.{self._venue_name}").strip()
        bar_tf = str(params.get("bar_timeframe", "15m"))
        lookback_window = int(params.get("lookback_window", 20))
        fast_window = int(params.get("fast_window", 5))
        slow_window = int(params.get("slow_window", 15))
        entry_q = Decimal(str(params.get("entry_quantile_threshold", "0.80")))
        exit_q = Decimal(str(params.get("exit_quantile_threshold", "0.35")))
        atr_mult = Decimal(str(params.get("atr_stop_multiplier", "2.00")))
        collar_atr = Decimal(
            str(
                params.get(
                    "limit_collar_atr_mult",
                    params.get(
                        "limit_collar_atr",
                        default_limit_collar_atr_for_archetype(archetype_id),
                    ),
                )
            )
        )
        collar_pct = Decimal(str(params.get("limit_collar_pct", _default_limit_collar_pct())))

        if execution_spec is not None:
            resolved_exec_spec = (
                execution_spec
                if isinstance(execution_spec, ExecutionSpec)
                else ExecutionSpec.from_dict(execution_spec, default_bar_timeframe=bar_tf)
            )
        elif params.get("execution_spec") is not None:
            raw_es = params["execution_spec"]
            resolved_exec_spec = (
                raw_es
                if isinstance(raw_es, ExecutionSpec)
                else ExecutionSpec.from_dict(raw_es, default_bar_timeframe=bar_tf)
            )
        else:
            resolved_exec_spec = ExecutionSpec(bar_timeframe=bar_tf)

        strat_cfg = ArchetypeStrategyConfig(
            archetype_id=archetype_id,
            instrument_id=inst_id,
            bar_timeframe=bar_tf,
            lookback_window=lookback_window,
            fast_window=fast_window,
            slow_window=slow_window,
            entry_quantile_threshold=entry_q,
            exit_quantile_threshold=exit_q,
            atr_stop_multiplier=atr_mult,
        )

        primary_step_ns = _TF_BAR_SPECS.get(bar_tf.strip().lower(), _TF_BAR_SPECS["15m"])[2]
        sorted_all = sorted(bars, key=lambda b: int(b.ts_init))
        primary_all = [b for b in sorted_all if _bar_step_ns(b) == primary_step_ns] or sorted_all
        if cutoff_ts_ns is not None:
            causal_primary = [b for b in primary_all if int(b.ts_init) <= int(cutoff_ts_ns)]
            if not causal_primary:
                causal_primary = primary_all[:1]
            # Anchor on trailing causal slice right before event cutoff
            init_n = min(max(lookback_window, 14), len(causal_primary))
            anchor_slice = causal_primary[-init_n:]
            eff_cutoff_ts_ns: int | None = (
                int(cutoff_ts_ns)
                if any(int(b.ts_init) <= int(cutoff_ts_ns) for b in primary_all)
                else (int(anchor_slice[-1].ts_init) if anchor_slice else int(cutoff_ts_ns))
            )
            causal_est_bars = causal_primary
        else:
            causal_primary = primary_all
            # Anchor sizing and stop loss strictly on the initial causal warmup slice so later
            # prices never leak into the plan envelope and `initial_stop_price` cannot sit
            # artificially below the full-window low.
            init_n = min(max(lookback_window, 14), len(causal_primary))
            anchor_slice = causal_primary[:init_n]
            eff_cutoff_ts_ns = int(anchor_slice[-1].ts_init) if anchor_slice else None
            causal_est_bars = anchor_slice

        init_closes = [float(b.close) for b in anchor_slice]
        init_highs = [float(b.high) for b in anchor_slice]
        init_lows = [float(b.low) for b in anchor_slice]
        ref_px = init_closes[-1] if init_closes else 100.0
        tick_floor = float(rule_612_tick_size(Decimal(f"{max(ref_px, 0.0):.6f}")))
        px_prec = 4 if tick_floor < float(PENNY_TICK_RULE_612) else 2

        daily_atr_14 = CausalMarketMicrostructureEstimator.compute_daily_atr_14(
            causal_est_bars,
            bars_1d=bars_1d,
            cutoff_ts_ns=eff_cutoff_ts_ns,
        )
        if len(init_closes) >= 2:
            emp_atr = rolling_atr(init_highs, init_lows, init_closes, min(14, len(init_closes)))
        elif init_highs and init_lows:
            emp_atr = max(init_highs[0] - init_lows[0], tick_floor)
        else:
            emp_atr = tick_floor

        impact_meta = CausalMarketMicrostructureEstimator.estimate_market_impact(
            causal_est_bars,
            bars_1d=bars_1d,
            cutoff_ts_ns=eff_cutoff_ts_ns,
            ref_px=ref_px,
            daily_atr_14=daily_atr_14,
        )

        sys_cfg = SystemConfig()
        env_num = load_envelope().numeric
        notional_bounds = env_num["risk.max_order_notional_usd"]
        min_notional_usd = float(notional_bounds["min"])
        max_notional_usd = float(notional_bounds["max"])
        min_stop_frac = float(env_num["risk.risk_per_trade_pct"]["min"]) / 100.0
        risk_pct_cap = float(env_num["risk.risk_per_trade_pct"]["max"]) / 100.0
        single_name_pct_cap = float(env_num["risk.max_single_name_pct"]["max"]) / 100.0
        starting_equity = float(getattr(self._runner, "_starting_capital_usd", 100_000.0))

        use_daily_atr_for_sizing = (
            daily_atr_14 is not None
            and (
                bars_1d is not None
                or cutoff_ts_ns is not None
                or primary_step_ns >= 86_400_000_000_000
            )
        )
        eff_atr = max(
            float(daily_atr_14) if use_daily_atr_for_sizing else emp_atr,
            tick_floor,
        )
        stop_dist = max(float(atr_mult) * eff_atr, ref_px * min_stop_frac, tick_floor)
        stop_px = (
            max(tick_floor, min(ref_px - tick_floor, ref_px - stop_dist))
            if ref_px > 2.0 * tick_floor
            else tick_floor
        )

        max_pos_usd = min(max_notional_usd, starting_equity * single_name_pct_cap)
        target_pos_usd = min(
            max_pos_usd,
            float(sys_cfg.risk.max_order_notional_usd),
            starting_equity * (float(sys_cfg.risk.max_single_name_pct) / 100.0),
        )
        unit_risk_usd = min(
            target_pos_usd,
            starting_equity * (float(sys_cfg.risk.risk_per_trade_pct) / 100.0),
        )
        if params.get("max_risk_budget_usd") is not None:
            unit_risk_usd = min(unit_risk_usd, float(params["max_risk_budget_usd"]))

        if params.get("target_qty") is not None:
            target_qty = Decimal(str(params["target_qty"]))
        else:
            min_qty_for_notional = max(
                1,
                math.ceil(min_notional_usd / max(ref_px, tick_floor)),
            )
            max_qty_for_pos = max(
                1,
                int(max_pos_usd // max(ref_px, tick_floor)),
            )
            risk_sized_qty = int(
                min(
                    unit_risk_usd / max(stop_dist, tick_floor),
                    target_pos_usd / max(ref_px, tick_floor),
                )
            )
            target_qty = Decimal(
                str(max(1, min(max_qty_for_pos, max(min_qty_for_notional, risk_sized_qty))))
            )

        raw_notional = float(target_qty) * max(ref_px, tick_floor)
        bounded_notional = min(
            max_pos_usd,
            max(min_notional_usd, raw_notional),
        )
        target_notional = Decimal(f"{bounded_notional:.2f}")
        default_risk_cap = min(bounded_notional, starting_equity * risk_pct_cap)
        max_risk_budget = (
            Decimal(str(params["max_risk_budget_usd"]))
            if params.get("max_risk_budget_usd") is not None
            else min(target_notional, Decimal(f"{default_risk_cap:.2f}"))
        )
        take_profit_dec = (
            Decimal(str(params["take_profit_price"]))
            if params.get("take_profit_price") is not None
            else None
        )
        last_ts_ns = int(sorted_all[-1].ts_init) if sorted_all else 0
        valid_until = (
            datetime.fromtimestamp(last_ts_ns / 1e9, tz=UTC) + timedelta(days=5)
            if last_ts_ns > 100_000_000_000_000_000
            else datetime.now(tz=UTC) + timedelta(days=365)
        )
        env = PlanRiskEnvelope(
            side=PlanSide.LONG,
            target_qty=target_qty,
            approved_qty_cap=target_qty,
            target_notional_usd=target_notional,
            max_risk_budget_usd=max_risk_budget,
            initial_stop_price=Decimal(f"{stop_px:.{px_prec}f}"),
            take_profit_price=take_profit_dec,
            collar=MarketableLimitCollar(
                limit_collar_pct=collar_pct,
                limit_collar_atr=collar_atr,
            ),
            valid_until=valid_until,
            daily_atr_14=daily_atr_14,
            execution_spec=resolved_exec_spec,
        )
        item = PlanItemContract(
            item_id=uuid.uuid4(),
            plan_id=uuid.uuid4(),
            symbol=sym,
            venue=self._venue_name,
            broker="alpaca",
            asset_class="US_EQUITY",
            strategy_id=f"{archetype_id.value}-CAL-{sym}",
            strategy_config=strat_cfg,
            risk_envelope=env,
            sizing_trace={
                "calibration": "offline_3x2_regime_panel",
                **impact_meta,
            },
            daily_atr_14=daily_atr_14,
            execution_spec=resolved_exec_spec,
        )
        return item, collar_atr

    def calibrate_regime_cell(
        self,
        *,
        vol_bucket: VolBucket | str,
        liq_bucket: LiqBucket | str,
        dominant_style: str | StrategyArchetypeId,
        symbol_bars: Mapping[str, Sequence[Bar]] | Sequence[Bar],
        candidate_param_grid: Sequence[Mapping[str, Any]] | None = None,
        raw_low_by_symbol_ts_ns: Mapping[str, Mapping[int, float]] | None = None,
        persist: bool = True,
        execution_spec_grid: Sequence[ExecutionSpec | Mapping[str, Any]] | None = None,
        bars_1m_by_symbol: Mapping[str, Sequence[Bar]] | None = None,
        bars_1d_by_symbol: Mapping[str, Sequence[Bar]] | None = None,
        alpha_scores_by_symbol: Mapping[str, Sequence[Tuple[int, float]]] | None = None,
        conditional_events: Sequence[ConditionalSwingEvent | Tuple[Any, ...]] | None = None,
        total_family_trials: int | None = None,
        holding_horizon_sessions: int = DEFAULT_SWING_HORIZON_SESSIONS,
        quarter_label: str | None = None,
        as_of_date: date | None = None,
        system_config: SystemConfig | None = None,
    ) -> RegimeCellCalibrationResult:
        """Calibrates a single `(vol_bucket, liq_bucket, dominant_style)` cell and stages departing winners for L2 approval."""
        vb = (
            vol_bucket
            if isinstance(vol_bucket, VolBucket)
            else VolBucket(str(vol_bucket).strip().upper())
        )
        lb = (
            liq_bucket
            if isinstance(liq_bucket, LiqBucket)
            else LiqBucket(str(liq_bucket).strip().upper())
        )
        arch_id = resolve_archetype_for_dominant_style(dominant_style)
        style_key = (
            dominant_style.value
            if isinstance(dominant_style, StrategyArchetypeId)
            else str(dominant_style).strip().upper()
        )

        if isinstance(symbol_bars, Mapping):
            bars_by_symbol: Dict[str, List[Bar]] = {
                normalize_equity_symbol(sym): list(b_seq)
                for sym, b_seq in symbol_bars.items()
                if b_seq
            }
        else:
            bar_list = list(symbol_bars)
            inferred_sym = (
                normalize_equity_symbol(bar_list[0].bar_type.instrument_id)
                if bar_list
                else "SPY"
            )
            bars_by_symbol = {inferred_sym: bar_list} if bar_list else {}

        if not bars_by_symbol:
            raise ValueError(
                f"Cannot calibrate regime cell ({vb.value}, {lb.value}, {style_key}): empty symbol_bars"
            )

        grid = list(
            candidate_param_grid
            if candidate_param_grid is not None
            else DEFAULT_REGIME_CANDIDATE_GRIDS[arch_id]
        )
        if not grid:
            raise ValueError(f"Empty candidate_param_grid for {arch_id.value}")
        if len(grid) > MAX_QUARTERLY_CALIBRATOR_SPECS:
            raise ValueError(
                f"candidate_param_grid exceeds MAX_QUARTERLY_CALIBRATOR_SPECS="
                f"{MAX_QUARTERLY_CALIBRATOR_SPECS}: got {len(grid)}"
            )

        pending_ctx = self._pending_panel_context
        resolved = resolve_panel_context_overrides(
            pending_ctx,
            {
                "execution_spec_grid": execution_spec_grid, "bars_1m_by_symbol": bars_1m_by_symbol,
                "bars_1d_by_symbol": bars_1d_by_symbol, "alpha_scores_by_symbol": alpha_scores_by_symbol,
                "conditional_events": conditional_events, "total_family_trials": total_family_trials,
                "holding_horizon_sessions": holding_horizon_sessions, "quarter_label": quarter_label,
                "as_of_date": as_of_date, "system_config": system_config,
            },
            (DEFAULT_SWING_HORIZON_SESSIONS, self._system_config),
        )
        eff_exec_grid, eff_bars_1m, eff_bars_1d = resolved["execution_spec_grid"], resolved["bars_1m_by_symbol"], resolved["bars_1d_by_symbol"]
        eff_alpha, eff_cond_events = resolved["alpha_scores_by_symbol"], resolved["conditional_events"]
        eff_family_trials, eff_horizon_sess = resolved["total_family_trials"], resolved["holding_horizon_sessions"]
        eff_quarter_label, eff_as_of_date = resolved["quarter_label"], resolved["as_of_date"]
        eff_sys_cfg, panel_staging_deferred = resolved["system_config"], resolved["panel_staging_deferred"]

        has_custom_exec_in_grid = any("execution_spec" in cand for cand in grid)
        use_legacy_direct_grid = (
            not hasattr(self._falsifier, "run_conditional_swing_falsification")
            or (
                candidate_param_grid is not None
                and eff_exec_grid is None
                and eff_cond_events is None
                and eff_bars_1m is None
                and eff_bars_1d is None
                and eff_alpha is None
                and pending_ctx is None
                and not has_custom_exec_in_grid
            )
        )
        if not use_legacy_direct_grid:
            return self._calibrate_cell_walk_forward_counterfactual(
                vb=vb,
                lb=lb,
                style_key=style_key,
                arch_id=arch_id,
                bars_by_symbol=bars_by_symbol,
                grid=grid,
                raw_low_by_symbol_ts_ns=raw_low_by_symbol_ts_ns,
                persist=persist,
                execution_spec_grid=eff_exec_grid,
                bars_1m_by_symbol=eff_bars_1m,
                bars_1d_by_symbol=eff_bars_1d,
                alpha_scores_by_symbol=eff_alpha,
                conditional_events=eff_cond_events,
                total_family_trials=eff_family_trials,
                holding_horizon_sessions=eff_horizon_sess,
                quarter_label=eff_quarter_label,
                as_of_date=eff_as_of_date,
                system_config=eff_sys_cfg,
                panel_staging_deferred=panel_staging_deferred,
            )

        evaluations: List[RegimeCandidateEvaluation] = []
        effective_trials = max(1, len(grid))

        try:
            for raw_params in grid:
                params = dict(raw_params)
                reports: List[StressFalsificationReport] = []
                plan_items_by_sym: Dict[str, PlanItemContract] = {}
                raw_filled_trades = 0
                resolved_collar_atr = default_limit_collar_atr_for_archetype(arch_id)

                for sym, sym_bars in bars_by_symbol.items():
                    sym_1d = eff_bars_1d.get(sym) if eff_bars_1d is not None else None
                    plan_item, resolved_collar_atr = self._build_calibration_plan_item(
                        symbol=sym,
                        archetype_id=arch_id,
                        params=params,
                        bars=sym_bars,
                        bars_1d=sym_1d,
                    )
                    plan_items_by_sym[sym] = plan_item
                    sym_raw_lows = (
                        raw_low_by_symbol_ts_ns.get(sym)
                        if raw_low_by_symbol_ts_ns is not None
                        else None
                    )
                    report = self._falsifier.run_falsification(
                        plan_item,
                        bars=sym_bars,
                        raw_low_by_ts_ns=sym_raw_lows,
                        effective_trials=effective_trials,
                    )
                    reports.append(report)
                    raw_filled_trades += max(
                        int(report.baseline_metrics.total_positions),
                        int(report.baseline_metrics.filled_orders) // 2,
                        1 if report.baseline_metrics.filled_orders > 0 else 0,
                    )

                eff_pooled_trades = int(raw_filled_trades)
                failures, sharpes, dsrs, missed_rates, expectancies_r = self._evaluate_cell_reports(
                    sym_count=len(bars_by_symbol),
                    reports=reports,
                    plan_items_by_sym=plan_items_by_sym,
                )

                if eff_pooled_trades < self._min_pooled_sample_trades:
                    failures.append(
                        f"Insufficient pooled_sample_trades={eff_pooled_trades} < {self._min_pooled_sample_trades}"
                    )

                avg_missed_rate = (
                    statistics.fmean(missed_rates) if missed_rates else 1.0
                )
                if avg_missed_rate > self._max_missed_fill_rate + 1e-9:
                    failures.append(
                        f"Pooled missed_fill_rate={avg_missed_rate:.4f} > {self._max_missed_fill_rate:.2f}"
                    )

                avg_sharpe = statistics.fmean(sharpes) if sharpes else 0.0
                avg_dsr = statistics.fmean(dsrs) if dsrs else 0.0
                avg_expectancy_r = (
                    statistics.fmean(expectancies_r) if expectancies_r else 0.0
                )
                passed = len(failures) == 0

                frozen_rec: FrozenRegimeParamRecord | None = None
                if passed:
                    bar_tf = str(params.get("bar_timeframe", "15m"))
                    rec_exec_spec = ExecutionSpec(bar_timeframe=bar_tf)
                    frozen_rec = FrozenRegimeParamRecord(
                        vol_bucket=vb,
                        liq_bucket=lb,
                        dominant_style=style_key,
                        archetype_id=arch_id,
                        bar_timeframe=bar_tf,
                        lookback_window=int(params.get("lookback_window", 20)),
                        fast_window=int(params.get("fast_window", 5)),
                        slow_window=int(params.get("slow_window", 15)),
                        entry_quantile_threshold=Decimal(
                            str(params.get("entry_quantile_threshold", "0.80"))
                        ).quantize(Decimal("0.0001")),
                        exit_quantile_threshold=Decimal(
                            str(params.get("exit_quantile_threshold", "0.35"))
                        ).quantize(Decimal("0.0001")),
                        atr_stop_multiplier=Decimal(
                            str(params.get("atr_stop_multiplier", "2.00"))
                        ).quantize(Decimal("0.0001")),
                        limit_collar_atr_mult=Decimal(str(resolved_collar_atr)).quantize(
                            Decimal("0.0001")
                        ),
                        limit_collar_pct=Decimal(
                            str(params.get("limit_collar_pct", _default_limit_collar_pct()))
                        ).quantize(Decimal("0.0001")),
                        pooled_sample_trades=int(eff_pooled_trades),
                        pooled_expectancy_r=Decimal(f"{avg_expectancy_r:.4f}"),
                        pooled_sharpe=Decimal(f"{avg_sharpe:.4f}"),
                        pooled_dsr=Decimal(f"{avg_dsr:.6f}"),
                        stress_passed=True,
                        stress_missed_fill_rate=Decimal(f"{avg_missed_rate:.4f}"),
                        stress_report_json={
                            "symbol_count": len(bars_by_symbol),
                            "active_symbol_count": sum(
                                1 for r in reports if r.baseline_metrics.filled_orders > 0
                            ),
                            "bar_timeframe": bar_tf,
                            "execution_spec": rec_exec_spec.to_dict(),
                            "reports": [r.to_dict() for r in reports],
                        },
                        calibrated_at=datetime.now(tz=UTC),
                        execution_spec=rec_exec_spec,
                    )

                evaluations.append(
                    RegimeCandidateEvaluation(
                        vol_bucket=vb,
                        liq_bucket=lb,
                        dominant_style=style_key,
                        archetype_id=arch_id,
                        params=params,
                        passed=passed,
                        pooled_sample_trades=eff_pooled_trades,
                        pooled_sharpe=avg_sharpe,
                        pooled_dsr=avg_dsr,
                        stress_missed_fill_rate=avg_missed_rate,
                        failure_reasons=tuple(failures),
                        stress_reports=tuple(reports),
                        frozen_record=frozen_rec,
                    )
                )
        finally:
            self._clear_runner_last_refs()

        survivors = [ev for ev in evaluations if ev.passed and ev.frozen_record is not None]
        survivors.sort(
            key=lambda ev: (
                ev.pooled_dsr,
                ev.pooled_sharpe,
                -ev.stress_missed_fill_rate,
            ),
            reverse=True,
        )
        selected = survivors[0].frozen_record if survivors else None
        persisted = False
        staged_proposal: QuarterlyRegimeCalibrationProposal | None = None
        if persist and self._param_table is not None and not panel_staging_deferred:
            if selected is not None:
                existing_active = (
                    self._param_table.get_frozen_params(vb, lb, style_key)
                    if hasattr(self._param_table, "get_frozen_params")
                    else None
                )
                if records_differ_from_active(selected, existing_active):
                    staged_proposal = self._param_table.stage_quarterly_proposal(
                        [selected],
                        quarter_label=eff_quarter_label,
                        as_of_date=eff_as_of_date,
                        metadata={
                            "source": "calibrate_regime_cell",
                            "cell": f"{vb.value}:{lb.value}:{style_key}",
                        },
                    )
                    self._last_staged_proposal = staged_proposal
            elif hasattr(self._param_table, "deactivate_cell"):
                self._param_table.deactivate_cell(vb, lb, style_key)

        return RegimeCellCalibrationResult(
            vol_bucket=vb,
            liq_bucket=lb,
            dominant_style=style_key,
            archetype_id=arch_id,
            selected_record=selected,
            evaluated_candidates=tuple(evaluations),
            persisted=persisted,
            retained_h0=True,
            h0_retention_reason="H0_ONLY_SPEC_GRID",
            staged_proposal_id=(staged_proposal.proposal_id if staged_proposal is not None else None),
            staged_proposal=staged_proposal,
        )

    def _calibrate_cell_walk_forward_counterfactual(
        self,
        *,
        vb: VolBucket,
        lb: LiqBucket,
        style_key: str,
        arch_id: StrategyArchetypeId,
        bars_by_symbol: Mapping[str, Sequence[Bar]],
        grid: Sequence[Mapping[str, Any]],
        raw_low_by_symbol_ts_ns: Mapping[str, Mapping[int, float]] | None,
        persist: bool,
        execution_spec_grid: Sequence[ExecutionSpec | Mapping[str, Any]] | None,
        bars_1m_by_symbol: Mapping[str, Sequence[Bar]] | None,
        bars_1d_by_symbol: Mapping[str, Sequence[Bar]] | None,
        alpha_scores_by_symbol: Mapping[str, Sequence[Tuple[int, float]]] | None,
        conditional_events: Sequence[ConditionalSwingEvent | Tuple[Any, ...]] | None,
        total_family_trials: int | None,
        holding_horizon_sessions: int,
        quarter_label: str | None = None,
        as_of_date: date | None = None,
        system_config: SystemConfig | None = None,
        panel_staging_deferred: bool = False,
    ) -> RegimeCellCalibrationResult:
        """
        Executes 3x2 Walk-Forward counterfactual calibration on conditional Top-K swing events vs `H_0`.

        Enforces `I6.2` / `S5` statistical and governance gates:
        - Discrete candidate grid strictly bounded to `<= MAX_QUARTERLY_CALIBRATOR_SPECS` (12) with `H0` at index 0.
        - `>= 60` independent NY trading days required per cell before departing from conservative baseline `H0`.
        - Session-clustered SE + Bartlett HAC SE + Student-`t_{G-1}` BY-FDR at `learning.significance_alpha`.
        - Empirical Breiman 1-SE `H0` hysteresis (`mean_delta_r > by_fdr_hurdle_delta_r + effective_se`).
        - L2 human approval staging (`PENDING_APPROVAL`): never silently overwrites live active table.
        """
        p_ctx = self._pending_panel_context
        ctx_verified_edge = p_ctx.verified_alpha_expectancy_pct if p_ctx is not None else None
        ctx_univ_cnt = p_ctx.bucket_universe_symbol_count if p_ctx is not None else None
        eff_sys_cfg = system_config if system_config is not None else self._system_config
        sig_alpha = resolve_significance_alpha(eff_sys_cfg)
        min_indep_days = (
            self._min_independent_trading_days
            if system_config is None
            else resolve_min_independent_trading_days(eff_sys_cfg)
        )
        bar_tf = str(grid[0].get("bar_timeframe", "15m")).strip() or "15m"
        primary_step_ns = _TF_BAR_SPECS.get(bar_tf.lower(), _TF_BAR_SPECS["15m"])[2]

        # Build separated primary (15m), dual-stream (15m+1m), and daily (1d) bars per symbol
        primary_bars_map: Dict[str, List[Bar]] = {}
        dual_bars_map: Dict[str, List[Bar]] = {}
        daily_bars_map: Dict[str, List[Bar]] = {}

        for sym, seq in bars_by_symbol.items():
            norm_sym = normalize_equity_symbol(sym)
            all_b: List[Bar] = list(seq)
            if bars_1m_by_symbol and norm_sym in bars_1m_by_symbol:
                all_b.extend(bars_1m_by_symbol[norm_sym])
            prim = [b for b in all_b if _bar_step_ns(b) == primary_step_ns]
            if not prim:
                prim = [b for b in seq if _bar_step_ns(b) != 60_000_000_000] or list(seq)
            d_bars = [b for b in all_b if _bar_step_ns(b) == 86_400_000_000_000 and primary_step_ns != 86_400_000_000_000]
            if bars_1d_by_symbol and norm_sym in bars_1d_by_symbol:
                d_bars = list(bars_1d_by_symbol[norm_sym])
            if d_bars:
                daily_bars_map[norm_sym] = sorted(d_bars, key=lambda b: int(b.ts_init))
            primary_bars_map[norm_sym] = sorted(prim, key=lambda b: int(b.ts_init))
            dual_bars_map[norm_sym] = _sort_bars_deterministic(
                [b for b in all_b if _bar_step_ns(b) in (primary_step_ns, 60_000_000_000)] or prim
            )

        # Normalize & cap ExecutionSpec grid to <= 12 discrete specs anchored on H0 at index 0
        h0_anchor = ExecutionSpec(
            trigger_policy=TriggerPolicy.FIRST_WINDOW_IMMEDIATE,
            exec_algorithm=ExecAlgorithm.COLLARED_TWAP,
            window_quantile=None,
            bar_timeframe=bar_tf,
        )
        default_exec_grid: Sequence[ExecutionSpec] = (
            (h0_anchor,)
            if arch_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION
            else DEFAULT_EXECUTION_SPEC_GRID
        )
        raw_exec_list: List[ExecutionSpec] = list(
            normalize_quarterly_spec_grid(
                execution_spec_grid,
                bar_timeframe=bar_tf,
                default_specs=default_exec_grid,
                max_specs=MAX_QUARTERLY_CALIBRATOR_SPECS,
            )
        )
        h0_spec = raw_exec_list[0]

        # Extract or normalize conditional Top-K swing events [tau, tau + h]
        events: List[ConditionalSwingEvent] = []
        if conditional_events is not None:
            for item_ev in conditional_events:
                if isinstance(item_ev, ConditionalSwingEvent):
                    ev_sym = normalize_equity_symbol(item_ev.symbol)
                    if ev_sym in dual_bars_map and item_ev.end_ns >= item_ev.start_ns:
                        events.append(replace(item_ev, symbol=ev_sym))
                elif isinstance(item_ev, (tuple, list)):
                    if len(item_ev) == 3:
                        ev_sym = normalize_equity_symbol(item_ev[0])
                        s_ns = _to_epoch_ns(item_ev[1], 0)
                        e_ns = _to_epoch_ns(item_ev[2], 0)
                        if ev_sym in dual_bars_map and e_ns >= s_ns > 0:
                            events.append(
                                ConditionalSwingEvent(
                                    symbol=ev_sym,
                                    start_ns=s_ns,
                                    end_ns=e_ns,
                                    horizon_sessions=max(1, int(holding_horizon_sessions)),
                                )
                            )
                    elif len(item_ev) == 2:
                        s_ns = _to_epoch_ns(item_ev[0], 0)
                        e_ns = _to_epoch_ns(item_ev[1], 0)
                        if e_ns >= s_ns > 0:
                            for ev_sym in dual_bars_map:
                                events.append(
                                    ConditionalSwingEvent(
                                        symbol=ev_sym,
                                        start_ns=s_ns,
                                        end_ns=e_ns,
                                        horizon_sessions=max(1, int(holding_horizon_sessions)),
                                    )
                                )
            events.sort(key=lambda e: (e.start_ns, e.symbol))
        else:
            max_lookback = max(int(cand.get("lookback_window", 20)) for cand in grid)
            events = ConditionalSwingEventExtractor.extract_events(
                primary_bars_by_symbol=primary_bars_map,
                archetype_id=arch_id,
                warmup_bars_min=max_lookback,
                horizon_sessions=max(1, int(holding_horizon_sessions)),
                alpha_scores_by_symbol=alpha_scores_by_symbol,
                min_required_events=self._min_pooled_sample_trades,
            )

        if len(events) < self._min_pooled_sample_trades:
            raw_ev_days = len(
                {
                    datetime.fromtimestamp(ev.start_ns / 1_000_000_000.0, tz=UTC)
                    .astimezone(ET_TZ)
                    .date()
                    for ev in events
                }
            )
            fail_reason = (
                f"Insufficient conditional Top-K OOS events: {len(events)} < {self._min_pooled_sample_trades}"
            )
            ev_fail = RegimeCandidateEvaluation(
                vol_bucket=vb,
                liq_bucket=lb,
                dominant_style=style_key,
                archetype_id=arch_id,
                params={**dict(grid[0]), "execution_spec": h0_spec.to_dict()},
                passed=False,
                pooled_sample_trades=len(events),
                pooled_sharpe=0.0,
                pooled_dsr=0.0,
                stress_missed_fill_rate=1.0,
                failure_reasons=(fail_reason,),
                stress_reports=(),
                frozen_record=None,
                execution_spec=h0_spec,
                oos_event_count=len(events),
                independent_trading_days=raw_ev_days,
                significance_alpha=sig_alpha,
            )
            ev_fail_res = RegimeCellCalibrationResult(
                vol_bucket=vb,
                liq_bucket=lb,
                dominant_style=style_key,
                archetype_id=arch_id,
                selected_record=None,
                evaluated_candidates=(ev_fail,),
                persisted=False,
                independent_trading_days=raw_ev_days,
                retained_h0=True,
                h0_retention_reason="INSUFFICIENT_OOS_EVENTS",
            )
            audit_summary = _summarize_cell_calibration_outcome(ev_fail_res, bar_timeframe=bar_tf)
            if persist and self._param_table is not None and not panel_staging_deferred:
                existing_active = (
                    self._param_table.get_frozen_params(vb, lb, style_key)
                    if hasattr(self._param_table, "get_frozen_params")
                    else None
                )
                if existing_active is None:
                    _persist_failed_cell_audit(
                        self._param_table,
                        vol_bucket=vb,
                        liq_bucket=lb,
                        dominant_style=style_key,
                        audit_summary=audit_summary,
                    )
            if persist and not panel_staging_deferred:
                _log_cell_calibration_outcome(
                    vol_bucket=vb,
                    liq_bucket=lb,
                    dominant_style=style_key,
                    selected_record=None,
                    audit_summary=audit_summary,
                )
            return ev_fail_res

        # Anchored chronological Walk-Forward IS/OOS splits (preserve >= min_indep_days OOS dates whenever available)
        n_total = len(events)
        min_req = self._min_pooled_sample_trades
        all_ev_dates = [
            datetime.fromtimestamp(ev.start_ns / 1_000_000_000.0, tz=UTC)
            .astimezone(ET_TZ)
            .date()
            for ev in events
        ]
        if len(grid) <= 1 or n_total == min_req:
            is_init = 0
        else:
            is_init = min(n_total - min_req, max(4, int(round(n_total * 0.30))))
            if len(set(all_ev_dates)) >= min_indep_days:
                while is_init > 0 and len(set(all_ev_dates[is_init:])) < min_indep_days:
                    is_init -= 1
        oos_span = n_total - is_init
        n_folds = min(4, max(2 if is_init == 0 else 1, oos_span // max(5, min_req // 4)))
        fold_step = max(1, oos_span // n_folds)
        fold_ranges: List[Tuple[int, int]] = []
        for f_idx in range(n_folds):
            f_start = is_init + f_idx * fold_step
            f_end = n_total if f_idx == n_folds - 1 else min(n_total, is_init + (f_idx + 1) * fold_step)
            if f_start < f_end:
                fold_ranges.append((f_start, f_end))

        cell_searched_trials = max(1, len(grid)) * max(1, len(raw_exec_list))
        eff_family_trials = (
            max(int(total_family_trials), cell_searched_trials)
            if total_family_trials is not None
            else cell_searched_trials
        )

        def _spec_key(es: ExecutionSpec) -> Tuple[str, str, str | None, str]:
            return (
                es.trigger_policy.value,
                es.exec_algorithm.value,
                str(es.window_quantile) if es.window_quantile is not None else None,
                es.bar_timeframe,
            )

        def _run_single_event(
            ev: ConditionalSwingEvent,
            params_dict: Mapping[str, Any],
            es: ExecutionSpec,
        ) -> Tuple[PlanItemContract, float, bool]:
            sym_dual = dual_bars_map[ev.symbol]
            sym_prim = primary_bars_map[ev.symbol]
            sym_1d = daily_bars_map.get(ev.symbol)
            sym_raw_low = (
                raw_low_by_symbol_ts_ns.get(ev.symbol)
                if raw_low_by_symbol_ts_ns is not None
                else None
            )
            base_item, _ = self._build_calibration_plan_item(
                symbol=ev.symbol,
                archetype_id=arch_id,
                params=params_dict,
                bars=sym_prim,
                bars_1d=sym_1d,
                execution_spec=es,
                cutoff_ts_ns=max(0, int(ev.start_ns) - 1),
            )
            win_item = resolve_event_window_plan_item(
                base_item, ev, arch_id, primary_step_ns, verified_edge=ctx_verified_edge,
            )
            max_warmup_prim = max(int(win_item.strategy_config.lookback_window) * 3, 120)
            pre_prim = [b for b in sym_prim if int(b.ts_init) < ev.start_ns]
            if len(pre_prim) > max_warmup_prim:
                cutoff_warm_ns = int(pre_prim[-max_warmup_prim].ts_init)
                warmup_prim = [b for b in pre_prim if int(b.ts_init) >= cutoff_warm_ns]
            else:
                warmup_prim = pre_prim
            ev_start_date = CausalMarketMicrostructureEstimator._ny_date_from_ns(ev.start_ns)
            same_day_pre_1m = [
                b
                for b in sym_dual
                if _bar_step_ns(b) == 60_000_000_000
                and int(b.ts_init) < ev.start_ns
                and CausalMarketMicrostructureEstimator._ny_date_from_ns(int(b.ts_init)) == ev_start_date
            ]
            warmup_slice = _sort_bars_deterministic(warmup_prim + same_day_pre_1m)
            window_slice = [
                b for b in sym_dual if ev.start_ns <= int(b.ts_init) <= ev.end_ns
            ]
            if not any(_bar_step_ns(b) == primary_step_ns for b in window_slice):
                return win_item, 0.0, False
            m = self._runner.run_backtest(
                win_item,
                bars=window_slice,
                warmup_bars=warmup_slice,
                raw_low_by_ts_ns=sym_raw_low,
                effective_trials=eff_family_trials,
            )
            filled = m.filled_orders > 0
            budget = max(1.0, float(win_item.risk_envelope.max_risk_budget_usd))
            r_val = (float(m.net_pnl_usd) / budget) if filled else 0.0
            return win_item, r_val, filled

        oos_events_all: List[ConditionalSwingEvent] = []
        oos_r_by_spec: Dict[Tuple[str, str, str | None, str], List[float]] = {
            _spec_key(es): [] for es in raw_exec_list
        }
        oos_filled_by_spec: Dict[Tuple[str, str, str | None, str], List[bool]] = {
            _spec_key(es): [] for es in raw_exec_list
        }
        oos_items_by_spec: Dict[Tuple[str, str, str | None, str], List[PlanItemContract]] = {
            _spec_key(es): [] for es in raw_exec_list
        }
        fold_selected_params: List[Dict[str, Any]] = []

        try:
            for f_start, f_end in fold_ranges:
                oos_events = events[f_start:f_end]
                oos_first_start = oos_events[0].start_ns if oos_events else 0
                is_events = (
                    [ev for ev in events[:f_start] if ev.end_ns < oos_first_start]
                    if oos_events
                    else events[:f_start]
                )

                # Screen indicator parameter grid strictly on purged In-Sample events
                best_params = dict(grid[0])
                if is_events and len(grid) > 1:
                    is_sample = is_events
                    best_is_score: Tuple[float, float] | None = None
                    for cand_p in grid:
                        cand_dict = dict(cand_p)
                        is_rs = [_run_single_event(ev, cand_dict, h0_spec)[1] for ev in is_sample]
                        m_is = statistics.fmean(is_rs) if is_rs else 0.0
                        s_is = statistics.stdev(is_rs) if len(is_rs) >= 2 else 0.0
                        sh_is = (m_is / s_is) if s_is > 1e-12 else 0.0
                        sc_tuple = (m_is, sh_is)
                        if best_is_score is None or sc_tuple > best_is_score:
                            best_is_score = sc_tuple
                            best_params = cand_dict
                fold_selected_params.append(best_params)

                # Evaluate H0 and all candidate ExecutionSpecs strictly Out-Of-Sample
                for ev in oos_events:
                    oos_events_all.append(ev)
                    for es in raw_exec_list:
                        s_key = _spec_key(es)
                        w_item, r_val, filled = _run_single_event(ev, best_params, es)
                        oos_r_by_spec[s_key].append(r_val)
                        oos_filled_by_spec[s_key].append(filled)
                        oos_items_by_spec[s_key].append(w_item)

            n_oos = len(oos_events_all)
            ev_dates = [
                datetime.fromtimestamp(ev.start_ns / 1_000_000_000.0, tz=UTC)
                .astimezone(ET_TZ)
                .date()
                for ev in oos_events_all
            ]
            ordered_dates: List[date] = []
            seen_dates: set[date] = set()
            for d_ev in ev_dates:
                if d_ev not in seen_dates:
                    seen_dates.add(d_ev)
                    ordered_dates.append(d_ev)
            independent_trading_days = len(ordered_dates)
            use_daily_agg = independent_trading_days >= 2
            h_lags = max(
                1,
                int(round(holding_horizon_sessions))
                if use_daily_agg
                else (
                    int(round(statistics.fmean([e.horizon_sessions for e in oos_events_all])))
                    if oos_events_all
                    else 1
                ),
            )
            h0_key = _spec_key(h0_spec)
            h0_rs = oos_r_by_spec[h0_key]

            p_values_by_spec_name: Dict[str, float] = {}
            delta_series_by_spec_name: Dict[str, List[float]] = {}
            stats_by_spec_key: Dict[Tuple[str, str, str | None, str], Dict[str, Any]] = {}

            for es in raw_exec_list:
                s_key = _spec_key(es)
                s_name = (
                    f"{es.trigger_policy.value}:{es.exec_algorithm.value}"
                    f":{es.window_quantile if es.window_quantile is not None else 'NONE'}"
                )
                pi_rs = oos_r_by_spec[s_key]
                pi_fills = oos_filled_by_spec[s_key]
                deltas_raw = [pi_rs[i] - h0_rs[i] for i in range(n_oos)]
                delta_by_day: Dict[date, List[float]] = {}
                for i in range(n_oos):
                    delta_by_day.setdefault(ev_dates[i], []).append(deltas_raw[i])
                daily_deltas = [
                    statistics.fmean(delta_by_day[d_ev])
                    for d_ev in ordered_dates
                    if d_ev in delta_by_day
                ]
                base_delta_stats = compute_session_clustered_delta_stats(
                    delta_by_day,
                    horizon_sessions=h_lags,
                    significance_alpha=sig_alpha,
                    family_trials=eff_family_trials,
                    rank_k=1,
                    min_independent_trading_days=min_indep_days,
                    system_config=eff_sys_cfg,
                )
                if s_key != h0_key:
                    mean_delta = base_delta_stats.mean_delta_r
                    t_nw = base_delta_stats.t_stat
                    p_val = base_delta_stats.p_value
                    p_values_by_spec_name[s_name] = p_val
                    delta_series_by_spec_name[s_name] = daily_deltas
                else:
                    mean_delta = 0.0
                    t_nw = 0.0
                    p_val = 1.0

                filled_indices = [i for i, fl in enumerate(pi_fills) if fl]
                filled_count = len(filled_indices)
                active_sym_count = len({oos_events_all[i].symbol for i in filled_indices})
                all_by_day: Dict[date, List[float]] = {}
                for i in range(n_oos):
                    ev_ret = float(pi_rs[i]) if pi_fills[i] else 0.0
                    all_by_day.setdefault(ev_dates[i], []).append(ev_ret)
                if use_daily_agg:
                    eval_rs = [
                        statistics.fmean(all_by_day[d_ev])
                        for d_ev in ordered_dates
                        if d_ev in all_by_day
                    ]
                    sharpe_h_lags = max(1, int(round(holding_horizon_sessions)))
                else:
                    eval_rs = [
                        float(pi_rs[i]) if pi_fills[i] else 0.0
                        for i in range(n_oos)
                    ]
                    sharpe_h_lags = h_lags

                mean_r = statistics.fmean(eval_rs) if eval_rs else 0.0
                std_r = statistics.stdev(eval_rs) if len(eval_rs) >= 2 else 0.0
                sharpe_r = (
                    (mean_r / std_r) * math.sqrt(252.0 / float(sharpe_h_lags))
                    if std_r > 1e-12
                    else 0.0
                )
                dsr_r = (
                    compute_per_period_deflated_sharpe_ratio(
                        eval_rs,
                        effective_trials=eff_family_trials,
                        horizon_periods=sharpe_h_lags,
                    )
                    if eval_rs
                    else 0.0
                )
                missed_rate = (
                    1.0 - (float(filled_count) / float(n_oos))
                    if n_oos > 0
                    else 1.0
                )
                stats_by_spec_key[s_key] = {
                    "spec": es,
                    "spec_name": s_name,
                    "mean_r": mean_r,
                    "sharpe_r": sharpe_r,
                    "dsr_r": dsr_r,
                    "mean_delta_r": mean_delta,
                    "t_nw": t_nw,
                    "p_val": p_val,
                    "missed_rate": missed_rate,
                    "filled_count": filled_count,
                    "active_symbol_count": active_sym_count,
                    "delta_by_day": delta_by_day,
                    "delta_stats": base_delta_stats,
                }

            by_fdr_results = (
                apply_benjamini_yekutieli_fdr_gate(
                    p_values_by_spec_name,
                    q=sig_alpha,
                    alpha=sig_alpha,
                    total_family_trials=eff_family_trials,
                    candidate_series_map=delta_series_by_spec_name,
                )
                if p_values_by_spec_name
                else {}
            )

            # Assign exact rank-k BY-FDR hurdle + Breiman 1-SE H0 hysteresis per non-H0 spec
            non_h0_ranked_keys = sorted(
                [k for k in stats_by_spec_key if k != h0_key],
                key=lambda k: (stats_by_spec_key[k]["p_val"], stats_by_spec_key[k]["spec_name"]),
            )
            for rank_idx, s_key in enumerate(non_h0_ranked_keys, start=1):
                st = stats_by_spec_key[s_key]
                by_passed, by_q = by_fdr_results.get(st["spec_name"], (False, 1.0))
                rank_stats = compute_session_clustered_delta_stats(
                    st["delta_by_day"],
                    horizon_sessions=h_lags,
                    significance_alpha=sig_alpha,
                    family_trials=eff_family_trials,
                    rank_k=rank_idx,
                    min_independent_trading_days=min_indep_days,
                    system_config=eff_sys_cfg,
                )
                st["delta_stats"] = rank_stats
                st["by_passed"] = bool(by_passed)
                st["by_q"] = float(by_q)
                st["cleared_h0_hysteresis"] = bool(
                    rank_stats.cleared_h0_hysteresis and by_passed
                )

            h0_st_init = stats_by_spec_key[h0_key]
            h0_st_init["by_passed"] = True
            h0_st_init["by_q"] = 1.0
            h0_st_init["cleared_h0_hysteresis"] = True

            rep_params = fold_selected_params[-1] if fold_selected_params else dict(grid[0])
            collar_atr_val = Decimal(
                str(
                    rep_params.get(
                        "limit_collar_atr_mult",
                        default_limit_collar_atr_for_archetype(arch_id),
                    )
                )
            ).quantize(Decimal("0.0001"))
            collar_pct_val = Decimal(
                str(rep_params.get("limit_collar_pct", _default_limit_collar_pct()))
            ).quantize(Decimal("0.0001"))

            def _run_conditional_stress_for_spec(es: ExecutionSpec) -> StressFalsificationReport:
                s_key = _spec_key(es)
                return self._falsifier.run_conditional_swing_falsification(
                    symbol=oos_events_all[0].symbol,
                    bars_by_symbol=dual_bars_map,
                    conditional_event_windows=[
                        (e.symbol, e.start_ns, e.end_ns) for e in oos_events_all
                    ],
                    plan_items_by_window=oos_items_by_spec[s_key],
                    execution_spec=es,
                    raw_low_by_symbol_ts_ns=raw_low_by_symbol_ts_ns,
                    effective_trials=eff_family_trials,
                )

            hurdle_info = (
                compute_session_clustered_benchmark_hurdle(
                    oos_events_all, oos_items_by_spec[h0_key], oos_filled_by_spec[h0_key], ev_dates,
                )
                if arch_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION
                else (0.0, 0.0, False)
            )
            eff_hurdle_r = hurdle_info[0]
            # Identify statistically significant non-H0 timing candidates clearing >=60 days, BY-FDR & H0 hysteresis
            qualifying_non_h0: List[Dict[str, Any]] = []
            any_by_passed_blocked_by_hysteresis = False
            for es in raw_exec_list:
                s_key = _spec_key(es)
                if s_key == h0_key:
                    continue
                st = stats_by_spec_key[s_key]
                r_stats: SessionClusteredDeltaStats = st["delta_stats"]
                base_eligible = (
                    independent_trading_days >= min_indep_days
                    and st["filled_count"] >= self._min_pooled_sample_trades
                    and st["mean_r"] > eff_hurdle_r
                    and st["mean_delta_r"] > 0.0
                    and st["t_nw"] >= r_stats.t_alpha_crit
                    and st["by_passed"]
                    and st["missed_rate"] <= self._max_missed_fill_rate + 1e-9
                )
                if base_eligible and not st["cleared_h0_hysteresis"]:
                    any_by_passed_blocked_by_hysteresis = True
                if base_eligible and st["cleared_h0_hysteresis"]:
                    qualifying_non_h0.append(st)

            qualifying_non_h0.sort(
                key=lambda s: (s["dsr_r"], s["mean_delta_r"], s["t_nw"]),
                reverse=True,
            )

            chosen_stat: Dict[str, Any] | None = None
            chosen_stress_report: StressFalsificationReport | None = None
            stress_reports_by_key: Dict[Tuple[str, str, str | None, str], StressFalsificationReport] = {}

            for cand_st in qualifying_non_h0:
                es = cand_st["spec"]
                s_key = _spec_key(es)
                rep = _run_conditional_stress_for_spec(es)
                stress_reports_by_key[s_key] = rep
                rep_missed = (
                    float(rep.limit_collar_missed_fill_result.observed_value)
                    if rep.limit_collar_missed_fill_result is not None
                    else cand_st["missed_rate"]
                )
                if rep.passed and rep_missed <= self._max_missed_fill_rate + 1e-9:
                    chosen_stat = cand_st
                    chosen_stress_report = rep
                    break

            retained_h0 = chosen_stat is None
            if not retained_h0:
                h0_retention_reason = ""
            elif independent_trading_days < min_indep_days:
                h0_retention_reason = "INSUFFICIENT_INDEPENDENT_TRADING_DAYS"
            elif len(raw_exec_list) <= 1:
                h0_retention_reason = "H0_ONLY_SPEC_GRID"
            elif qualifying_non_h0:
                h0_retention_reason = "NON_H0_FAILED_STRESS_FALSIFICATION"
            elif any_by_passed_blocked_by_hysteresis:
                h0_retention_reason = "H0_HYSTERESIS_NOT_CLEARED"
            else:
                h0_retention_reason = "BY_FDR_NOT_SIGNIFICANT"

            # Retain conservative baseline H0 when no candidate decisively clears >=60d + BY-FDR + hysteresis + stress
            if chosen_stat is None:
                h0_st = stats_by_spec_key[h0_key]
                h0_rep = _run_conditional_stress_for_spec(h0_spec)
                stress_reports_by_key[h0_key] = h0_rep
                if evaluate_h0_conditional_viability(
                    h0_st,
                    h0_rep,
                    hurdle_info,
                    (self._min_pooled_sample_trades, self._max_missed_fill_rate, independent_trading_days, min_indep_days),
                ):
                    chosen_stat = h0_st
                    chosen_stress_report = h0_rep

            evaluations: List[RegimeCandidateEvaluation] = []
            selected_record: FrozenRegimeParamRecord | None = None
            for es in raw_exec_list:
                s_key = _spec_key(es)
                st = stats_by_spec_key[s_key]
                r_stats = st["delta_stats"]
                rep = stress_reports_by_key.get(s_key)
                is_chosen = chosen_stat is not None and _spec_key(chosen_stat["spec"]) == s_key
                filled_trades = int(st["filled_count"])
                fail_list, eff_missed = build_conditional_candidate_failures(
                    (s_key, h0_key),
                    st,
                    rep,
                    hurdle_info,
                    (self._min_pooled_sample_trades, self._max_missed_fill_rate, independent_trading_days, min_indep_days, sig_alpha),
                )

                eff_se_out = float(r_stats.effective_se) if math.isfinite(float(r_stats.effective_se)) else 0.0
                hurdle_out = (
                    float(r_stats.by_fdr_hurdle_delta_r)
                    if math.isfinite(float(r_stats.by_fdr_hurdle_delta_r))
                    else 0.0
                )
                hyst_out = (
                    float(r_stats.h0_hysteresis_margin_r)
                    if math.isfinite(float(r_stats.h0_hysteresis_margin_r))
                    else 0.0
                )

                frozen_rec: FrozenRegimeParamRecord | None = None
                if is_chosen and chosen_stress_report is not None:
                    frozen_rec = FrozenRegimeParamRecord(
                        vol_bucket=vb,
                        liq_bucket=lb,
                        dominant_style=style_key,
                        archetype_id=arch_id,
                        bar_timeframe=bar_tf,
                        lookback_window=int(rep_params.get("lookback_window", 20)),
                        fast_window=int(rep_params.get("fast_window", 5)),
                        slow_window=int(rep_params.get("slow_window", 15)),
                        entry_quantile_threshold=Decimal(
                            str(rep_params.get("entry_quantile_threshold", "0.80"))
                        ).quantize(Decimal("0.0001")),
                        exit_quantile_threshold=Decimal(
                            str(rep_params.get("exit_quantile_threshold", "0.35"))
                        ).quantize(Decimal("0.0001")),
                        atr_stop_multiplier=Decimal(
                            str(rep_params.get("atr_stop_multiplier", "2.00"))
                        ).quantize(Decimal("0.0001")),
                        limit_collar_atr_mult=collar_atr_val,
                        limit_collar_pct=collar_pct_val,
                        pooled_sample_trades=filled_trades,
                        pooled_expectancy_r=Decimal(f"{st['mean_r']:.4f}"),
                        pooled_sharpe=Decimal(f"{st['sharpe_r']:.4f}"),
                        pooled_dsr=Decimal(f"{st['dsr_r']:.6f}"),
                        stress_passed=True,
                        stress_missed_fill_rate=Decimal(f"{eff_missed:.4f}"),
                        stress_report_json={
                            "symbol_count": len(bars_by_symbol),
                            "active_symbol_count": int(st["active_symbol_count"]),
                            "bar_timeframe": bar_tf,
                            "execution_spec": es.to_dict(),
                            "h0_paired_delta_r": round(float(st["mean_delta_r"]), 6),
                            "h0_paired_nw_t_stat": round(float(st["t_nw"]), 6),
                            "by_fdr_q_value": round(float(st["by_q"]), 6),
                            "significance_alpha": round(float(sig_alpha), 6),
                            "independent_trading_days": int(independent_trading_days),
                            "min_independent_trading_days": int(min_indep_days),
                            "session_clustered_se": round(eff_se_out, 6),
                            "by_fdr_hurdle_delta_r": round(hurdle_out, 6),
                            "h0_hysteresis_margin_r": round(hyst_out, 6),
                            "cleared_h0_hysteresis": bool(st["cleared_h0_hysteresis"]),
                            "retained_h0": bool(retained_h0),
                            "h0_retention_reason": h0_retention_reason,
                            "oos_event_count": int(n_oos),
                            "effective_trials": int(eff_family_trials),
                            "spec_grid_size": len(raw_exec_list),
                            "reports": [chosen_stress_report.to_dict()],
                            **(
                                {
                                    "alpha_swing_audit": build_alpha_swing_audit_payload(
                                        hurdle_info, float(st["mean_r"]), ctx_verified_edge, ctx_univ_cnt,
                                    ),
                                }
                                if arch_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION
                                else {}
                            ),
                        },
                        calibrated_at=datetime.now(tz=UTC),
                        execution_spec=es,
                        h0_paired_delta_r=float(st["mean_delta_r"]),
                        h0_paired_nw_t_stat=float(st["t_nw"]),
                        by_fdr_q_value=float(st["by_q"]),
                        oos_event_count=int(n_oos),
                    )
                    selected_record = frozen_rec

                evaluations.append(
                    RegimeCandidateEvaluation(
                        vol_bucket=vb,
                        liq_bucket=lb,
                        dominant_style=style_key,
                        archetype_id=arch_id,
                        params={**dict(rep_params), "execution_spec": es.to_dict()},
                        passed=is_chosen,
                        pooled_sample_trades=filled_trades,
                        pooled_sharpe=float(st["sharpe_r"]),
                        pooled_dsr=float(st["dsr_r"]),
                        stress_missed_fill_rate=eff_missed,
                        failure_reasons=tuple(fail_list) if not is_chosen else (),
                        stress_reports=(rep,) if rep is not None else (),
                        frozen_record=frozen_rec,
                        execution_spec=es,
                        h0_paired_delta_r=float(st["mean_delta_r"]),
                        h0_paired_nw_t_stat=float(st["t_nw"]),
                        by_fdr_q_value=float(st["by_q"]),
                        oos_event_count=int(n_oos),
                        pooled_expectancy_r=float(st["mean_r"]),
                        independent_trading_days=independent_trading_days,
                        session_clustered_se=eff_se_out,
                        by_fdr_hurdle_delta_r=hurdle_out,
                        h0_hysteresis_margin_r=hyst_out,
                        cleared_h0_hysteresis=bool(st["cleared_h0_hysteresis"]),
                        significance_alpha=sig_alpha,
                    )
                )
        finally:
            self._clear_runner_last_refs()

        res_preview = RegimeCellCalibrationResult(
            vol_bucket=vb,
            liq_bucket=lb,
            dominant_style=style_key,
            archetype_id=arch_id,
            selected_record=selected_record,
            evaluated_candidates=tuple(evaluations),
            persisted=False,
            independent_trading_days=independent_trading_days,
            retained_h0=retained_h0,
            h0_retention_reason=h0_retention_reason,
        )
        audit_summary = _summarize_cell_calibration_outcome(res_preview, bar_timeframe=bar_tf)
        persisted = False
        staged_proposal: QuarterlyRegimeCalibrationProposal | None = None
        if persist and self._param_table is not None and not panel_staging_deferred:
            existing_active = (
                self._param_table.get_frozen_params(vb, lb, style_key)
                if hasattr(self._param_table, "get_frozen_params")
                else None
            )
            if selected_record is not None:
                if records_differ_from_active(selected_record, existing_active):
                    staged_proposal = self._param_table.stage_quarterly_proposal(
                        [selected_record],
                        quarter_label=quarter_label,
                        as_of_date=as_of_date,
                        metadata={
                            "source": "calibrate_regime_cell",
                            "cell": f"{vb.value}:{lb.value}:{style_key}",
                            "independent_trading_days": int(independent_trading_days),
                            "retained_h0": bool(retained_h0),
                            "h0_retention_reason": h0_retention_reason,
                            "significance_alpha": float(sig_alpha),
                        },
                    )
                    self._last_staged_proposal = staged_proposal
                    logger.info(
                        "[RegimeCalibrator] STAGED PENDING_APPROVAL proposal=%s (%s, %s, %s): "
                        "days=%d retained_h0=%s spec=%s (awaiting L2 human approval)",
                        staged_proposal.proposal_id,
                        vb.value,
                        lb.value,
                        style_key,
                        independent_trading_days,
                        retained_h0,
                        selected_record.execution_spec.to_dict(),
                    )
                else:
                    logger.info(
                        "[RegimeCalibrator] NO-OP (%s, %s, %s): selected record matches active table "
                        "(days=%d retained_h0=%s)",
                        vb.value,
                        lb.value,
                        style_key,
                        independent_trading_days,
                        retained_h0,
                    )
            elif existing_active is None:
                _persist_failed_cell_audit(
                    self._param_table,
                    vol_bucket=vb,
                    liq_bucket=lb,
                    dominant_style=style_key,
                    audit_summary=audit_summary,
                )
            else:
                logger.warning(
                    "[RegimeCalibrator] PRESERVED active cell (%s, %s, %s) despite calibration failure "
                    "(L2 human sign-off required to alter active table)",
                    vb.value,
                    lb.value,
                    style_key,
                )
        if persist and not panel_staging_deferred:
            _log_cell_calibration_outcome(
                vol_bucket=vb,
                liq_bucket=lb,
                dominant_style=style_key,
                selected_record=selected_record,
                audit_summary=audit_summary,
            )

        return RegimeCellCalibrationResult(
            vol_bucket=vb,
            liq_bucket=lb,
            dominant_style=style_key,
            archetype_id=arch_id,
            selected_record=selected_record,
            evaluated_candidates=tuple(evaluations),
            persisted=persisted,
            independent_trading_days=independent_trading_days,
            retained_h0=retained_h0,
            h0_retention_reason=h0_retention_reason,
            staged_proposal_id=(staged_proposal.proposal_id if staged_proposal is not None else None),
            staged_proposal=staged_proposal,
        )

    def calibrate_3x2_panel(
        self,
        cell_symbol_bars: Mapping[
            Tuple[VolBucket | str, LiqBucket | str, str | StrategyArchetypeId],
            Mapping[str, Sequence[Bar]] | Sequence[Bar],
        ],
        *,
        candidate_grids_by_style: Mapping[str | StrategyArchetypeId, Sequence[Mapping[str, Any]]] | None = None,
        raw_low_by_symbol_ts_ns: Mapping[str, Mapping[int, float]] | None = None,
        persist: bool = True,
    ) -> Dict[Tuple[str, str, str], RegimeCellCalibrationResult]:
        """Calibrates all provided `(vol_bucket, liq_bucket, dominant_style)` cells across the 3x2 panel."""
        results: Dict[Tuple[str, str, str], RegimeCellCalibrationResult] = {}
        for (vb_raw, lb_raw, style_raw), sym_bars in cell_symbol_bars.items():
            arch_id = resolve_archetype_for_dominant_style(style_raw)
            style_key = (
                style_raw.value
                if isinstance(style_raw, StrategyArchetypeId)
                else str(style_raw).strip().upper()
            )
            grid: Sequence[Mapping[str, Any]] | None = None
            if candidate_grids_by_style is not None:
                grid = (
                    candidate_grids_by_style.get(style_raw)
                    or candidate_grids_by_style.get(style_key)
                    or candidate_grids_by_style.get(arch_id)
                    or candidate_grids_by_style.get(arch_id.value)
                )
            res = self.calibrate_regime_cell(
                vol_bucket=vb_raw,
                liq_bucket=lb_raw,
                dominant_style=style_key,
                symbol_bars=sym_bars,
                candidate_param_grid=grid,
                raw_low_by_symbol_ts_ns=raw_low_by_symbol_ts_ns,
                persist=persist,
            )
            results[(res.vol_bucket.value, res.liq_bucket.value, res.dominant_style)] = res
        return results

    @staticmethod
    def _collect_finite_cell_metrics(
        reports: Sequence[StressFalsificationReport],
        failures: List[str],
    ) -> Tuple[List[float], List[float], List[float], List[float]]:
        """Extract finite metrics across `reports` and record any non-finite observations."""
        sharpes: List[float] = []
        dsrs: List[float] = []
        expectancies_r: List[float] = []
        missed_rates: List[float] = []
        for report in reports:
            bm = report.baseline_metrics
            sh = float(bm.sharpe_ratio)
            dsr = float(bm.per_period_dsr)
            ret = float(bm.total_return_pct)
            if not (math.isfinite(sh) and math.isfinite(dsr) and math.isfinite(ret)):
                failures.append(f"[{report.symbol}] Non-finite baseline backtest metrics")
            else:
                sharpes.append(sh)
                dsrs.append(dsr)
                expectancies_r.append(ret)
            if report.limit_collar_missed_fill_result is not None:
                mr = float(report.limit_collar_missed_fill_result.observed_value)
                if math.isfinite(mr):
                    missed_rates.append(mr)
                else:
                    failures.append(f"[{report.symbol}] Non-finite missed_fill_rate")
        return sharpes, dsrs, missed_rates, expectancies_r

    @staticmethod
    def _metrics_breach_budget(metrics: Any, max_risk_budget: float) -> bool:
        net_val = float(metrics.net_pnl_usd)
        worst_val = float(metrics.max_single_trade_loss_usd)
        cum_cap = max_risk_budget * float(max(1, int(metrics.total_positions)))
        return (
            not (math.isfinite(net_val) and math.isfinite(worst_val))
            or net_val < -cum_cap - 1e-6
            or abs(min(0.0, worst_val)) > max_risk_budget + 1e-6
        )

    @staticmethod
    def _evaluate_cell_reports(
        *,
        sym_count: int,
        reports: Sequence[StressFalsificationReport],
        plan_items_by_sym: Mapping[str, PlanItemContract],
    ) -> Tuple[List[str], List[float], List[float], List[float], List[float]]:
        """Evaluate per-symbol safety invariants and pooled bucket edge across reports."""
        failures: List[str] = []
        if sym_count <= 1:
            sharpes, dsrs, missed_rates, expectancies_r = OfflineRegimePanelCalibrator._collect_finite_cell_metrics(
                reports, failures
            )
            for report in reports:
                if not report.passed:
                    failures.extend(report.failure_reasons)
            return failures, sharpes, dsrs, missed_rates, expectancies_r

        # Hard per-symbol risk-envelope safety gate across every symbol in the bucket.
        for report in reports:
            sym_key = str(report.symbol).strip().upper()
            plan_item = plan_items_by_sym.get(report.symbol) or plan_items_by_sym.get(sym_key)
            if plan_item is None:
                failures.append(f"[{sym_key}] Missing plan_item contract during pooled evaluation")
                continue
            max_b = float(plan_item.risk_envelope.max_risk_budget_usd)

            bm = report.baseline_metrics
            if bm.filled_orders > 0 and OfflineRegimePanelCalibrator._metrics_breach_budget(bm, max_b):
                failures.append(
                    f"[{sym_key}] Baseline loss exceeds max_risk_budget_usd={max_b:.2f}"
                )

            for res_attr in ("signal_delay_result", "tail_gap_shock_result", "double_friction_result"):
                stress_res = getattr(report, res_attr, None)
                if (
                    stress_res is not None
                    and stress_res.metrics.filled_orders > 0
                    and OfflineRegimePanelCalibrator._metrics_breach_budget(stress_res.metrics, max_b)
                ):
                    failures.append(f"[{sym_key}] {stress_res.reason}")

        active_reports = [r for r in reports if r.baseline_metrics.filled_orders > 0]
        sharpes, dsrs, missed_rates, expectancies_r = OfflineRegimePanelCalibrator._collect_finite_cell_metrics(
            active_reports, failures
        )
        if not active_reports:
            failures.append("Pooled baseline backtests produced 0 filled orders")
            return failures, sharpes, dsrs, missed_rates, expectancies_r

        pooled_delay_fills = sum(
            int(r.signal_delay_result.metrics.filled_orders)
            for r in active_reports
            if r.signal_delay_result is not None
        )
        if pooled_delay_fills == 0:
            failures.append("Pooled +1 bar delay stress produced 0 filled orders")

        pooled_gap_fills = sum(
            int(r.tail_gap_shock_result.metrics.filled_orders)
            for r in active_reports
            if r.tail_gap_shock_result is not None
        )
        if pooled_gap_fills == 0:
            failures.append("Pooled tail gap shock stress produced 0 filled orders")

        pooled_base_pnl = sum(float(r.baseline_metrics.net_pnl_usd) for r in active_reports)
        pooled_fric_metrics = [
            r.double_friction_result.metrics
            for r in active_reports
            if (
                r.double_friction_result is not None
                and r.double_friction_result.metrics.filled_orders > 0
            )
        ]
        pooled_fric_pnl = sum(float(m.net_pnl_usd) for m in pooled_fric_metrics)
        pooled_fric_fills = sum(int(m.filled_orders) for m in pooled_fric_metrics)
        if pooled_fric_fills == 0:
            failures.append("Pooled 2x friction stress produced 0 filled orders")
        elif not math.isfinite(pooled_base_pnl) or pooled_base_pnl <= 0.0:
            failures.append(
                f"FAILED pooled baseline expectancy: baseline_net_pnl={pooled_base_pnl:.2f} <= 0.0"
            )
        elif not math.isfinite(pooled_fric_pnl) or pooled_fric_pnl <= 0.0:
            failures.append(
                f"FAILED pooled 2x friction stress: baseline_net_pnl={pooled_base_pnl:.2f}, "
                f"friction_net_pnl={pooled_fric_pnl:.2f} <= 0.0"
            )

        return failures, sharpes, dsrs, missed_rates, expectancies_r

    def _deactivate_all_cells(
        self,
        all_vol_buckets: Sequence[VolBucket],
        all_liq_buckets: Sequence[LiqBucket],
        target_archetypes: Sequence[StrategyArchetypeId] | None = None,
        allowed_cells: set[Tuple[VolBucket, LiqBucket, StrategyArchetypeId]] | None = None,
    ) -> None:
        if self._param_table is None or not hasattr(self._param_table, "deactivate_cell"):
            return
        archs = tuple(
            target_archetypes
            if target_archetypes is not None
            else (
                StrategyArchetypeId.TREND_MOMENTUM,
                StrategyArchetypeId.VOLATILITY_BREAKOUT,
                StrategyArchetypeId.MEAN_REVERSION,
            )
        )
        for vb in all_vol_buckets:
            for lb in all_liq_buckets:
                for arch_id in archs:
                    if allowed_cells is not None and (vb, lb, arch_id) not in allowed_cells:
                        continue
                    self._param_table.deactivate_cell(vb, lb, arch_id)

    def _build_symbol_bars_from_matrices(
        self,
        *,
        panel_matrices: Mapping[str, Any],
        symbols: Sequence[str],
        timestamps: Sequence[Any],
        target_symbols: Sequence[str],
        bar_timeframe: str,
        max_bars: int | None = None,
    ) -> Tuple[Dict[str, List[Bar]], Dict[str, Dict[int, float]]]:
        import numpy as np

        tf_norm = str(bar_timeframe or "15m").strip().lower()
        if tf_norm not in _TF_BAR_SPECS or "close" not in panel_matrices:
            return {}, {}
        bar_spec_str, _, step_ns = _TF_BAR_SPECS[tf_norm]
        closes_full = np.asarray(panel_matrices["close"], dtype=np.float64)
        if closes_full.ndim != 2 or closes_full.shape[0] == 0 or closes_full.shape[1] == 0:
            return {}, {}
        t_len, n_sym = closes_full.shape
        bar_slice = min(t_len, len(timestamps))
        if max_bars is not None and int(max_bars) > 0:
            bar_slice = min(bar_slice, int(max_bars))
        if bar_slice <= 0:
            return {}, {}

        closes = closes_full[-bar_slice:]
        opens = np.asarray(panel_matrices.get("open", closes_full), dtype=np.float64)[-bar_slice:]
        highs = np.asarray(panel_matrices.get("high", closes_full), dtype=np.float64)[-bar_slice:]
        lows = np.asarray(panel_matrices.get("low", closes_full), dtype=np.float64)[-bar_slice:]
        volumes = np.asarray(panel_matrices.get("volume", np.ones_like(closes_full)), dtype=np.float64)[-bar_slice:]
        raw_lows_mat = panel_matrices.get("raw_low")
        raw_lows = (
            np.asarray(raw_lows_mat, dtype=np.float64)[-bar_slice:]
            if raw_lows_mat is not None
            else lows
        )

        sym_to_col: Dict[str, int] = {}
        for idx, s in enumerate(symbols[:n_sym]):
            norm_s = normalize_equity_symbol(s)
            if norm_s and norm_s not in sym_to_col:
                sym_to_col[norm_s] = idx

        ts_ns_arr = _build_monotonic_ts_ns(list(timestamps)[-bar_slice:], step_ns=step_ns)
        bars_out: Dict[str, List[Bar]] = {}
        raw_low_out: Dict[str, Dict[int, float]] = {}

        for sym in target_symbols:
            norm_s = normalize_equity_symbol(sym)
            j = sym_to_col.get(norm_s)
            if j is None:
                continue
            bt = BarType.from_str(f"{norm_s}.{self._venue_name}-{bar_spec_str}")
            sym_bar_list: List[Bar] = []
            sym_raw_low_map: Dict[int, float] = {}
            for t_idx in range(bar_slice):
                c_px = float(closes[t_idx, j])
                if not np.isfinite(c_px) or c_px <= 0.0:
                    continue
                px_tick = float(rule_612_tick_size(Decimal(f"{c_px:.6f}")))
                px_prec = 4 if px_tick < float(PENNY_TICK_RULE_612) else 2
                o_raw = float(opens[t_idx, j])
                o_px = o_raw if (np.isfinite(o_raw) and o_raw > 0.0) else c_px
                h_raw = float(highs[t_idx, j])
                h_px = max(o_px, c_px, h_raw if (np.isfinite(h_raw) and h_raw > 0.0) else c_px)
                l_raw = float(lows[t_idx, j])
                l_px = max(px_tick, min(o_px, c_px, l_raw if (np.isfinite(l_raw) and l_raw > 0.0) else c_px))
                v_qty = max(1, int(round(float(volumes[t_idx, j])))) if np.isfinite(volumes[t_idx, j]) else 100
                ts_ns = ts_ns_arr[t_idx]
                sym_bar_list.append(
                    Bar(
                        bar_type=bt,
                        open=Price(o_px, px_prec),
                        high=Price(h_px, px_prec),
                        low=Price(l_px, px_prec),
                        close=Price(c_px, px_prec),
                        volume=Quantity.from_int(v_qty),
                        ts_event=ts_ns,
                        ts_init=ts_ns,
                    )
                )
                r_lo = float(raw_lows[t_idx, j]) if np.isfinite(raw_lows[t_idx, j]) else l_px
                sym_raw_low_map[(str(bt), ts_ns)] = min(l_px, max(px_tick, r_lo))
            if sym_bar_list:
                bars_out[norm_s] = sym_bar_list
                raw_low_out[norm_s] = sym_raw_low_map
        return bars_out, raw_low_out

    def _partition_panel_bucket_candidates(
        self,
        panel_matrices: Mapping[str, Any],
        symbols: Sequence[str],
        timestamps: Sequence[Any],
        *,
        bar_timeframe: str = "15m",
        sector_map: Mapping[str, str] | None = None,
        max_bars: int = 520,
    ) -> Tuple[Dict[Tuple[VolBucket, LiqBucket], List[Tuple[int, str, float, float, str]]], int, str, int, Any, Any, Any, Any, Any, Any] | None:
        """Classify eligible panel columns into `3x2` `(VolBucket, LiqBucket)` candidate lists."""
        if not symbols or not timestamps or "close" not in panel_matrices:
            return None
        import warnings

        import numpy as np

        all_vol_buckets = (VolBucket.LOW_VOL, VolBucket.MID_VOL, VolBucket.HIGH_VOL)
        all_liq_buckets = (LiqBucket.HIGH_LIQ_TIGHT_SPREAD, LiqBucket.LOW_LIQ_WIDE_SPREAD)

        closes_full = np.asarray(panel_matrices["close"], dtype=np.float64)
        if closes_full.ndim != 2 or closes_full.shape[0] < 30 or closes_full.shape[1] == 0:
            return None
        tf_norm = str(bar_timeframe or "15m").strip().lower()
        if tf_norm not in _TF_BAR_SPECS:
            raise ValueError(f"Unsupported bar_timeframe {bar_timeframe!r}; expected one of {sorted(_TF_BAR_SPECS)}")
        bar_spec_str, bars_per_day, step_ns = _TF_BAR_SPECS[tf_norm]

        t_len, n_sym = closes_full.shape
        bar_slice = min(t_len, len(timestamps), max(30, int(max_bars)))
        if bar_slice < 30:
            return None
        prefix_end = max(30, int(round(bar_slice * 0.30)))
        hist_end = max(prefix_end, t_len - bar_slice + prefix_end)
        hist_slice = min(hist_end, 252 * bars_per_day)
        hist_start = hist_end - hist_slice

        raw_c_hist = closes_full[hist_start:hist_end]
        closes_hist = np.where(raw_c_hist > 0.0, raw_c_hist, np.nan)
        raw_h_hist = np.asarray(panel_matrices.get("high", closes_full), dtype=np.float64)[hist_start:hist_end]
        highs_hist = np.where(raw_h_hist > 0.0, raw_h_hist, np.nan)
        raw_l_hist = np.asarray(panel_matrices.get("low", closes_full), dtype=np.float64)[hist_start:hist_end]
        lows_hist = np.where(raw_l_hist > 0.0, raw_l_hist, np.nan)
        prev_closes_hist = np.vstack([closes_hist[:1], closes_hist[:-1]])
        tr_hist = np.maximum(
            highs_hist - lows_hist,
            np.maximum(np.abs(highs_hist - prev_closes_hist), np.abs(lows_hist - prev_closes_hist)),
        )
        rel_tr_hist = tr_hist / closes_hist
        atr_14_series = _compute_vectorized_rolling_atr(rel_tr_hist, window=14)
        rel_vol = atr_14_series[-1]
        finite_mask = np.isfinite(atr_14_series) & np.isfinite(rel_vol[None, :])
        valid_counts = np.sum(finite_mask, axis=0)
        less_counts = np.sum(
            finite_mask & (atr_14_series < (rel_vol[None, :] - 1e-12)),
            axis=0,
        )
        eq_counts = np.sum(
            finite_mask & (np.abs(atr_14_series - rel_vol[None, :]) <= 1e-12),
            axis=0,
        )
        hist_vol_q = np.clip(
            np.where(
                valid_counts > 1,
                (less_counts + 0.5 * eq_counts) / np.maximum(valid_counts, 1.0),
                LIQ_BUCKET_MEDIAN_QUANTILE,
            ),
            0.0,
            1.0,
        )

        closes = closes_full[-bar_slice:]
        opens = np.asarray(panel_matrices.get("open", closes_full), dtype=np.float64)[-bar_slice:]
        highs = np.asarray(panel_matrices.get("high", closes_full), dtype=np.float64)[-bar_slice:]
        lows = np.asarray(panel_matrices.get("low", closes_full), dtype=np.float64)[-bar_slice:]
        volumes = np.asarray(panel_matrices.get("volume", np.ones_like(closes_full)), dtype=np.float64)[-bar_slice:]
        raw_lows_mat = panel_matrices.get("raw_low")
        raw_lows = (
            np.asarray(raw_lows_mat, dtype=np.float64)[-bar_slice:]
            if raw_lows_mat is not None
            else lows
        )

        norm_syms = [str(s).strip().upper() for s in symbols[:n_sym]]
        valid_bar_counts = np.sum(np.isfinite(closes[:prefix_end]) & (closes[:prefix_end] > 0.0), axis=0)
        eligible_indices = np.array(
            [j for j, sym in enumerate(norm_syms) if sym and int(valid_bar_counts[j]) >= 30],
            dtype=np.int64,
        )
        if eligible_indices.size == 0:
            return ({}, bar_slice, bar_spec_str, step_ns, closes, opens, highs, lows, volumes, raw_lows)

        closes_pre = closes[:prefix_end]
        highs_pre = highs[:prefix_end]
        lows_pre = lows[:prefix_end]
        volumes_pre = volumes[:prefix_end]
        adv_win = min(prefix_end, 60 * bars_per_day)
        spread_win = min(prefix_end, 14 * bars_per_day)
        closes_pos_pre = np.where(closes_pre > 0.0, closes_pre, np.nan)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", category=RuntimeWarning)
            median_closes = np.nanmedian(closes_pos_pre, axis=0)
            adv_60 = np.nanmean(
                closes_pos_pre[-adv_win:] * np.maximum(volumes_pre[-adv_win:], 0.0),
                axis=0,
            )
            rel_spread = np.nanmean(
                (highs_pre[-spread_win:] - lows_pre[-spread_win:]) / closes_pos_pre[-spread_win:],
                axis=0,
            )
            elig_adv = adv_60[eligible_indices]
            finite_adv = elig_adv[np.isfinite(elig_adv) & (elig_adv > 0.0)]
            if finite_adv.size > 0:
                med_adv = max(1.0, float(np.median(finite_adv)))
                liq_scale = np.sqrt(np.maximum(adv_60, 1.0) / med_adv)
                rel_spread = rel_spread / np.where(liq_scale > 0.0, liq_scale, 1.0)

        def _rank_eligible(values: Any) -> Any:
            out = np.zeros(n_sym, dtype=np.float64)
            sub = np.asarray(values[eligible_indices], dtype=np.float64)
            finite_sub = sub[np.isfinite(sub)]
            fill_val = float(np.median(finite_sub)) if finite_sub.size > 0 else 0.0
            clean_sub = np.where(np.isfinite(sub), sub, fill_val)
            m_elig = int(eligible_indices.size)
            denom = float(max(1, m_elig - 1))
            elig_ranks = np.zeros(m_elig, dtype=np.float64)
            elig_ranks[np.argsort(clean_sub)] = np.arange(m_elig, dtype=np.float64) / denom
            out[eligible_indices] = elig_ranks
            return out

        vol_ranks = _rank_eligible(rel_vol)
        const_hist_vol_mask = (valid_counts > 1) & (eq_counts >= valid_counts)
        hist_vol_q = np.where(const_hist_vol_mask, vol_ranks, hist_vol_q)
        adv_ranks = _rank_eligible(adv_60)
        spread_ranks = _rank_eligible(rel_spread)

        min_universe_for_micro = TOTAL_3X2_REGIME_CELLS * 2
        apply_micro_floor = int(eligible_indices.size) >= min_universe_for_micro
        liq_floor_quantile = 1.0 / float(len(all_vol_buckets) + len(all_liq_buckets))
        sys_collar_bps_cap = float(SystemConfig().execution.limit_collar_pct) * 100.0
        elig_tick_bps: List[float] = []
        for j_np in eligible_indices:
            med_px = float(median_closes[int(j_np)])
            if math.isfinite(med_px) and med_px >= MIN_TRADABLE_STOCK_PRICE_USD:
                tick_sz = float(rule_612_tick_size(Decimal(f"{med_px:.6f}")))
                elig_tick_bps.append((tick_sz / med_px) * 10_000.0)
        emp_tick_p95 = (
            float(np.quantile(np.asarray(elig_tick_bps, dtype=np.float64), 0.95))
            if elig_tick_bps
            else sys_collar_bps_cap
        )
        max_tick_spread_bps = min(emp_tick_p95, sys_collar_bps_cap)

        eligible_syms = [norm_syms[int(j)] for j in eligible_indices]
        if sector_map is not None:
            eff_sector_map = {
                str(k).strip().upper(): (str(v).strip().upper() or "UNCLASSIFIED")
                for k, v in sector_map.items()
            }
        else:
            eff_sector_map = get_gics_sector_map(symbols=eligible_syms, dsn=self._dsn)

        candidates_by_cell: Dict[Tuple[VolBucket, LiqBucket], List[Tuple[int, str, float, float, str]]] = {}
        for j_np in eligible_indices:
            j = int(j_np)
            sym = norm_syms[j]
            med_px = float(median_closes[j])
            if not math.isfinite(med_px) or med_px < MIN_TRADABLE_STOCK_PRICE_USD:
                continue
            if apply_micro_floor:
                tick_sz = float(rule_612_tick_size(Decimal(f"{med_px:.6f}")))
                tick_bps = (tick_sz / med_px) * 10_000.0
                if tick_bps > max_tick_spread_bps or float(adv_ranks[j]) < liq_floor_quantile:
                    continue
            comp_vol_q = compute_composite_vol_quantile(float(hist_vol_q[j]), float(vol_ranks[j]))
            vb = classify_vol_bucket(comp_vol_q)
            lb = classify_liq_bucket(
                adv_60d_quantile=adv_ranks[j],
                spread_bps_quantile=spread_ranks[j],
            )
            sector = str(eff_sector_map.get(sym, "UNCLASSIFIED") or "UNCLASSIFIED").strip().upper()
            candidates_by_cell.setdefault((vb, lb), []).append(
                (j, sym, comp_vol_q, float(adv_ranks[j]), sector)
            )
        return (
            candidates_by_cell,
            bar_slice,
            bar_spec_str,
            step_ns,
            closes,
            opens,
            highs,
            lows,
            volumes,
            raw_lows,
        )

    def select_stratified_bucket_symbols(
        self,
        panel_matrices: Mapping[str, Any],
        symbols: Sequence[str],
        timestamps: Sequence[Any],
        *,
        bar_timeframe: str = "15m",
        sector_map: Mapping[str, str] | None = None,
        max_symbols_per_bucket: int = 16,
        max_bars: int = 520,
    ) -> List[str]:
        """Return the exact sorted list of sector-stratified symbols selected across all 3x2 regime buckets."""
        partitioned = self._partition_panel_bucket_candidates(
            panel_matrices,
            symbols,
            timestamps,
            bar_timeframe=bar_timeframe,
            sector_map=sector_map,
            max_bars=max_bars,
        )
        if partitioned is None:
            return []
        candidates_by_cell = partitioned[0]
        selected: set[str] = set()
        cap = max(1, int(max_symbols_per_bucket))
        for cell_cands in candidates_by_cell.values():
            for _j, sym in _select_sector_stratified_candidates(cell_cands, cap):
                selected.add(sym)
        return sorted(selected)

    def calibrate_from_panel_matrices(
        self,
        panel_matrices: Mapping[str, Any],
        symbols: Sequence[str],
        timestamps: Sequence[Any],
        *,
        bar_timeframe: str = "15m",
        sector_map: Mapping[str, str] | None = None,
        max_symbols_per_bucket: int = 16,
        max_bars: int = 520,
        persist: bool = True,
        panel_matrices_1m: Mapping[str, Any] | None = None,
        timestamps_1m: Sequence[Any] | None = None,
        symbols_1m: Sequence[str] | None = None,
        panel_matrices_1d: Mapping[str, Any] | None = None,
        timestamps_1d: Sequence[Any] | None = None,
        symbols_1d: Sequence[str] | None = None,
        alpha_scores: Any | None = None,
        holding_horizon_sessions: int = DEFAULT_SWING_HORIZON_SESSIONS,
        only_cells: Sequence[Tuple[Any, Any, Any]] | None = None,
        on_cell_complete: Callable[[Any], None] | None = None,
        quarter_label: str | None = None,
        as_of_date: date | None = None,
        system_config: SystemConfig | None = None,
    ) -> int:
        """Partitions a 2D panel `(T, N)` into 3x2 `(VolBucket, LiqBucket)` buckets and stages departing winners for L2 approval."""
        import numpy as np

        self._last_staged_proposal = None
        self._last_panel_cell_results: Tuple[RegimeCellCalibrationResult, ...] = ()
        eff_sys_cfg = system_config if system_config is not None else self._system_config
        eff_min_days = (
            self._min_independent_trading_days
            if system_config is None
            else resolve_min_independent_trading_days(eff_sys_cfg)
        )
        eff_as_of = as_of_date if as_of_date is not None else datetime.now(tz=ET_TZ).date()
        eff_quarter = str(quarter_label or "").strip() or resolve_calendar_quarter(eff_as_of)[0]

        all_vol_buckets = (VolBucket.LOW_VOL, VolBucket.MID_VOL, VolBucket.HIGH_VOL)
        all_liq_buckets = (LiqBucket.HIGH_LIQ_TIGHT_SPREAD, LiqBucket.LOW_LIQ_WIDE_SPREAD)
        tf_norm = str(bar_timeframe or "15m").strip().lower()
        partitioned = self._partition_panel_bucket_candidates(
            panel_matrices,
            symbols,
            timestamps,
            bar_timeframe=bar_timeframe,
            sector_map=sector_map,
            max_bars=max_bars,
        )
        if partitioned is None:
            return 0
        candidates_by_cell, bar_slice, _, step_ns = partitioned[:4]
        eff_horizon_sessions = max(1, int(holding_horizon_sessions))
        allowed_cells: set[Tuple[VolBucket, LiqBucket, StrategyArchetypeId]] | None = None
        allowed_buckets: set[Tuple[VolBucket, LiqBucket]] | None = None
        if only_cells is not None:
            allowed_cells = set()
            allowed_buckets = set()
            for raw_vb, raw_lb, raw_arch in only_cells:
                c_vb = raw_vb if isinstance(raw_vb, VolBucket) else VolBucket(str(raw_vb).strip().upper())
                c_lb = raw_lb if isinstance(raw_lb, LiqBucket) else LiqBucket(str(raw_lb).strip().upper())
                c_arch = resolve_archetype_for_dominant_style(raw_arch)
                allowed_cells.add((c_vb, c_lb, c_arch))
                allowed_buckets.add((c_vb, c_lb))
            if not allowed_cells:
                return 0

        target_panel_archetypes: Tuple[StrategyArchetypeId, ...] = (
            (StrategyArchetypeId.ALPHA_SWING_EXECUTION,)
            if eff_horizon_sessions >= int(MEDIUM_HORIZON_FULL_HOLDOUT_MIN_BARS)
            and allowed_cells is None
            else (
                tuple(StrategyArchetypeId)
                if allowed_cells is not None
                else (
                    StrategyArchetypeId.TREND_MOMENTUM,
                    StrategyArchetypeId.VOLATILITY_BREAKOUT,
                    StrategyArchetypeId.MEAN_REVERSION,
                )
            )
        )

        if not candidates_by_cell:
            if persist and self._param_table is not None:
                for vb in all_vol_buckets:
                    for lb in all_liq_buckets:
                        for arch_id in target_panel_archetypes:
                            if allowed_cells is not None and (vb, lb, arch_id) not in allowed_cells:
                                continue
                            existing_active = (
                                self._param_table.get_frozen_params(vb, lb, arch_id)
                                if hasattr(self._param_table, "get_frozen_params")
                                else None
                            )
                            if existing_active is None and hasattr(self._param_table, "deactivate_cell"):
                                self._param_table.deactivate_cell(vb, lb, arch_id)
            return 0

        ts_ns_arr = _build_monotonic_ts_ns(list(timestamps)[-bar_slice:], step_ns=step_ns)
        chosen_by_bucket: Dict[Tuple[VolBucket, LiqBucket], List[str]] = {}
        all_chosen_syms: set[str] = set()
        for (vb, lb), cell_cands in candidates_by_cell.items():
            if allowed_buckets is not None and (vb, lb) not in allowed_buckets:
                continue
            syms_b = [
                sym for _j, sym in _select_sector_stratified_candidates(
                    cell_cands, max(1, int(max_symbols_per_bucket)),
                )
            ]
            chosen_by_bucket[(vb, lb)] = syms_b
            all_chosen_syms.update(syms_b)
        built_bars, built_raw = self._build_symbol_bars_from_matrices(
            panel_matrices=panel_matrices,
            symbols=symbols,
            timestamps=timestamps,
            target_symbols=sorted(all_chosen_syms),
            bar_timeframe=tf_norm,
            max_bars=bar_slice,
        )
        bucket_bars: Dict[Tuple[VolBucket, LiqBucket], Dict[str, List[Bar]]] = {}
        raw_low_by_sym: Dict[str, Dict[int, float]] = {}
        selected_syms_set: set[str] = set()
        for (vb, lb), syms_b in chosen_by_bucket.items():
            cell_map = bucket_bars.setdefault((vb, lb), {})
            for sym in syms_b:
                norm_s = normalize_equity_symbol(sym)
                if len(built_bars.get(norm_s, ())) >= 30:
                    cell_map[norm_s] = built_bars[norm_s]
                    raw_low_by_sym[norm_s] = built_raw[norm_s]
                    selected_syms_set.add(norm_s)

        selected_syms_list = sorted(selected_syms_set)
        bars_1m_by_sym: Dict[str, List[Bar]] | None = None
        if panel_matrices_1m is not None and timestamps_1m is not None and selected_syms_list:
            b1m, raw_low_1m = self._build_symbol_bars_from_matrices(
                panel_matrices=panel_matrices_1m,
                symbols=symbols_1m or symbols,
                timestamps=timestamps_1m,
                target_symbols=selected_syms_list,
                bar_timeframe="1m",
            )
            if b1m:
                bars_1m_by_sym = b1m
            if raw_low_1m:
                for sym_1m, r1m_map in raw_low_1m.items():
                    raw_low_by_sym.setdefault(sym_1m, {}).update(r1m_map)

        bars_1d_by_sym: Dict[str, List[Bar]] | None = None
        if panel_matrices_1d is not None and timestamps_1d is not None and selected_syms_list:
            b1d, _ = self._build_symbol_bars_from_matrices(
                panel_matrices=panel_matrices_1d,
                symbols=symbols_1d or symbols,
                timestamps=timestamps_1d,
                target_symbols=selected_syms_list,
                bar_timeframe="1d",
            )
            if b1d:
                bars_1d_by_sym = b1d

        alpha_scores_by_sym: Dict[str, List[Tuple[int, float]]] | None = None
        raw_alpha = alpha_scores if alpha_scores is not None else panel_matrices.get("alpha_score")
        if raw_alpha is not None and selected_syms_list:
            if isinstance(raw_alpha, Mapping):
                alpha_scores_by_sym = {}
                for sym, seq in raw_alpha.items():
                    norm_s = normalize_equity_symbol(sym)
                    if norm_s in selected_syms_set and seq:
                        alpha_scores_by_sym[norm_s] = [
                            (_to_epoch_ns(ts_v, ts_ns_arr[0]), float(sc_v))
                            for ts_v, sc_v in seq
                            if math.isfinite(float(sc_v))
                        ]
            else:
                alpha_arr = np.asarray(raw_alpha, dtype=np.float64)
                if alpha_arr.ndim == 2:
                    a_syms = list(symbols_1d or symbols)
                    a_ts_raw = list(timestamps_1d or timestamps)
                    a_t = min(alpha_arr.shape[0], len(a_ts_raw))
                    a_step = _TF_BAR_SPECS["1d"][2] if timestamps_1d is not None else step_ns
                    a_ts_ns = _build_monotonic_ts_ns(a_ts_raw[-a_t:], step_ns=a_step)
                    alpha_mat = alpha_arr[-a_t:]
                    sym_col_a = {
                        normalize_equity_symbol(s): idx
                        for idx, s in enumerate(a_syms[: alpha_mat.shape[1]])
                    }
                    alpha_scores_by_sym = {}
                    for norm_s in selected_syms_list:
                        col_i = sym_col_a.get(norm_s)
                        if col_i is None:
                            continue
                        pts = [
                            (a_ts_ns[ti], float(alpha_mat[ti, col_i]))
                            for ti in range(a_t)
                            if math.isfinite(float(alpha_mat[ti, col_i]))
                        ]
                        if pts:
                            alpha_scores_by_sym[norm_s] = pts

        persisted_count = 0
        runner_config = self._snapshot_runner_config()
        cell_tasks: List[Dict[str, Any]] = []

        for vb in all_vol_buckets:
            for lb in all_liq_buckets:
                if allowed_buckets is not None and (vb, lb) not in allowed_buckets:
                    continue
                sym_map = bucket_bars.get((vb, lb), {})
                if not sym_map:
                    for arch_id in target_panel_archetypes:
                        if allowed_cells is None or (vb, lb, arch_id) in allowed_cells:
                            empty_audit = build_empty_cell_audit(
                                tf_norm,
                                f"EMPTY_REGIME_BUCKET: 0 symbols classified into ({vb.value}, {lb.value})",
                            )
                            self._apply_panel_cell_persistence(
                                (vb, lb, arch_id.value), None, empty_audit, persist=persist,
                            )
                            _log_cell_calibration_outcome(
                                vol_bucket=vb, liq_bucket=lb, dominant_style=arch_id.value,
                                selected_record=None, audit_summary=empty_audit,
                            )
                    continue

                bucket_syms = set(sym_map.keys())
                bucket_raw_low = {
                    s: raw_low_by_sym[s]
                    for s in bucket_syms
                    if s in raw_low_by_sym
                }
                bucket_bars_1m = (
                    ({s: bars_1m_by_sym[s] for s in bucket_syms if s in bars_1m_by_sym} or None)
                    if bars_1m_by_sym is not None
                    else None
                )
                bucket_bars_1d = (
                    ({s: bars_1d_by_sym[s] for s in bucket_syms if s in bars_1d_by_sym} or None)
                    if bars_1d_by_sym is not None
                    else None
                )
                bucket_alpha_scores = (
                    ({s: alpha_scores_by_sym[s] for s in bucket_syms if s in alpha_scores_by_sym} or None)
                    if alpha_scores_by_sym is not None
                    else None
                )

                for arch_id in target_panel_archetypes:
                    if allowed_cells is not None and (vb, lb, arch_id) in allowed_cells:
                        pass
                    elif allowed_cells is not None:
                        continue
                    tf_grid = tuple(
                        {
                            **cand,
                            "bar_timeframe": tf_norm,
                            **(
                                {
                                    "slow_window": max(
                                        int(cand["fast_window"]) + 1,
                                        eff_horizon_sessions,
                                    ),
                                    "lookback_window": max(
                                        int(cand["lookback_window"]),
                                        int(cand["fast_window"]) + 1,
                                        eff_horizon_sessions,
                                    ),
                                }
                                if arch_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION
                                else {}
                            ),
                        }
                        for cand in DEFAULT_REGIME_CANDIDATE_GRIDS[arch_id]
                    )
                    exec_grid_for_arch = normalize_quarterly_spec_grid(
                        (H0_EXECUTION_SPEC,)
                        if arch_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION
                        else DEFAULT_EXECUTION_SPEC_GRID,
                        bar_timeframe=tf_norm,
                        max_specs=MAX_QUARTERLY_CALIBRATOR_SPECS,
                    )
                    total_trials_est = len(exec_grid_for_arch)
                    cell_tasks.append(
                        {
                            "vol_bucket": vb,
                            "liq_bucket": lb,
                            "arch_id": arch_id,
                            "symbol_bars": sym_map,
                            "candidate_param_grid": tf_grid,
                            "raw_low_by_symbol_ts_ns": bucket_raw_low,
                            "execution_spec_grid": exec_grid_for_arch,
                            "bars_1m_by_symbol": bucket_bars_1m,
                            "bars_1d_by_symbol": bucket_bars_1d,
                            "alpha_scores_by_symbol": bucket_alpha_scores,
                            "total_family_trials": total_trials_est,
                            "holding_horizon_sessions": eff_horizon_sessions,
                            "min_pooled_sample_trades": self._min_pooled_sample_trades,
                            "max_missed_fill_rate": self._max_missed_fill_rate,
                            "venue_name": self._venue_name,
                            "runner_config": runner_config,
                            "system_config": eff_sys_cfg,
                            "min_independent_trading_days": eff_min_days,
                        }
                    )

        if not cell_tasks:
            return 0

        total_panel_trials = sum(
            max(1, len(t["candidate_param_grid"])) * max(1, len(t["execution_spec_grid"]))
            for t in cell_tasks
        )
        for task in cell_tasks:
            task["total_family_trials"] = total_panel_trials

        is_default_cell_calibrator = (
            getattr(self.calibrate_regime_cell, "__func__", None)
            is OfflineRegimePanelCalibrator.calibrate_regime_cell
        )
        max_workers = min(3, os.cpu_count() or 1)
        can_parallelize_in_workers = self._can_parallelize_workers(is_default_cell_calibrator)

        collected_results: List[RegimeCellCalibrationResult] = []
        departing_records: List[FrozenRegimeParamRecord] = []

        if max_workers > 1 and len(cell_tasks) > 1 and can_parallelize_in_workers:
            mp_ctx = multiprocessing.get_context("spawn")
            with concurrent.futures.ProcessPoolExecutor(
                max_workers=max_workers,
                mp_context=mp_ctx,
            ) as executor:
                futures = [
                    executor.submit(_run_panel_cell_calibration_task, task)
                    for task in cell_tasks
                ]
                try:
                    for fut in concurrent.futures.as_completed(futures):
                        vb, lb, style_key, arch_id, selected_record, audit_summary = fut.result()
                        dep = self._apply_panel_cell_persistence(
                            (vb, lb, style_key), selected_record, audit_summary, persist=persist,
                        )
                        if dep is not None:
                            departing_records.append(dep)
                        _log_cell_calibration_outcome(
                            vol_bucket=vb, liq_bucket=lb, dominant_style=style_key,
                            selected_record=selected_record, audit_summary=audit_summary,
                        )
                        cell_res = self._build_worker_cell_result(
                            (vb, lb, style_key, arch_id, selected_record, audit_summary),
                        )
                        collected_results.append(cell_res)
                        if on_cell_complete is not None:
                            on_cell_complete(cell_res)
                except Exception:
                    for pending_fut in futures:
                        pending_fut.cancel()
                    raise
        else:
            for task in cell_tasks:
                self._pending_panel_context = _PanelCalibrationContext(
                    execution_spec_grid=task["execution_spec_grid"],
                    bars_1m_by_symbol=task["bars_1m_by_symbol"],
                    bars_1d_by_symbol=task["bars_1d_by_symbol"],
                    alpha_scores_by_symbol=task["alpha_scores_by_symbol"],
                    total_family_trials=task["total_family_trials"],
                    holding_horizon_sessions=task["holding_horizon_sessions"],
                    panel_staging_deferred=bool(is_default_cell_calibrator),
                    quarter_label=eff_quarter,
                    as_of_date=eff_as_of,
                    system_config=eff_sys_cfg,
                )
                try:
                    res = self.calibrate_regime_cell(
                        vol_bucket=task["vol_bucket"],
                        liq_bucket=task["liq_bucket"],
                        dominant_style=task["arch_id"],
                        symbol_bars=task["symbol_bars"],
                        candidate_param_grid=task["candidate_param_grid"],
                        raw_low_by_symbol_ts_ns=task["raw_low_by_symbol_ts_ns"],
                        persist=persist,
                    )
                finally:
                    self._pending_panel_context = None

                if is_default_cell_calibrator:
                    audit_summary = (
                        _summarize_cell_calibration_outcome(res, bar_timeframe=tf_norm)
                        if res.selected_record is None
                        else {}
                    )
                    dep = self._apply_panel_cell_persistence(
                        (res.vol_bucket, res.liq_bucket, res.dominant_style),
                        res.selected_record,
                        audit_summary,
                        persist=persist,
                    )
                    if dep is not None:
                        departing_records.append(dep)
                elif res.persisted:
                    persisted_count += 1
                collected_results.append(res)
                if on_cell_complete is not None:
                    on_cell_complete(res)

        if is_default_cell_calibrator and persist and departing_records:
            staged_meta = {
                "source": "calibrate_from_panel_matrices",
                "bar_timeframe": tf_norm,
                "cells_evaluated": len(collected_results),
                "cells_departing_active": len(departing_records),
                "significance_alpha": float(resolve_significance_alpha(eff_sys_cfg)),
                "min_independent_trading_days": int(eff_min_days),
            }
            staged_prop, collected_results = self._stage_panel_departures(
                departing_records, collected_results, (eff_quarter, eff_as_of), staged_meta,
            )
            if staged_prop is not None:
                persisted_count = len(departing_records)

        self._last_panel_cell_results = tuple(collected_results)
        return persisted_count

    def calibrate_quarterly_panel(
        self,
        panel_matrices: Mapping[str, Any],
        symbols: Sequence[str],
        timestamps: Sequence[Any],
        *,
        bar_timeframe: str = "15m",
        sector_map: Mapping[str, str] | None = None,
        max_symbols_per_bucket: int = 16,
        max_bars: int = QUARTERLY_REGIME_CALIBRATION_LOOKBACK_BARS_15M,
        persist: bool = True,
        panel_matrices_1m: Mapping[str, Any] | None = None,
        timestamps_1m: Sequence[Any] | None = None,
        symbols_1m: Sequence[str] | None = None,
        panel_matrices_1d: Mapping[str, Any] | None = None,
        timestamps_1d: Sequence[Any] | None = None,
        symbols_1d: Sequence[str] | None = None,
        alpha_scores: Any | None = None,
        holding_horizon_sessions: int = DEFAULT_SWING_HORIZON_SESSIONS,
        only_cells: Sequence[Tuple[Any, Any, Any]] | None = None,
        on_cell_complete: Callable[[Any], None] | None = None,
        quarter_label: str | None = None,
        as_of_date: date | None = None,
        system_config: SystemConfig | None = None,
    ) -> QuarterlyPanelCalibrationSummary:
        """
        Offline quarterly discrete regime panel calibration entrypoint (`I6.2` / `S5`).

        Runs bounded `<= 12`-spec calibration with `>= 60` independent trading days/cell,
        session-clustered BY-FDR (`learning.significance_alpha`), Breiman 1-SE `H0` hysteresis,
        and stages any departure from live `frozen_regime_param_table` as `PENDING_APPROVAL`.
        """
        eff_as_of = as_of_date if as_of_date is not None else datetime.now(tz=ET_TZ).date()
        eff_quarter = str(quarter_label or "").strip() or resolve_calendar_quarter(eff_as_of)[0]
        departing_count = self.calibrate_from_panel_matrices(
            panel_matrices,
            symbols,
            timestamps,
            bar_timeframe=bar_timeframe,
            sector_map=sector_map,
            max_symbols_per_bucket=max_symbols_per_bucket,
            max_bars=max_bars,
            persist=persist,
            panel_matrices_1m=panel_matrices_1m,
            timestamps_1m=timestamps_1m,
            symbols_1m=symbols_1m,
            panel_matrices_1d=panel_matrices_1d,
            timestamps_1d=timestamps_1d,
            symbols_1d=symbols_1d,
            alpha_scores=alpha_scores,
            holding_horizon_sessions=holding_horizon_sessions,
            only_cells=only_cells,
            on_cell_complete=on_cell_complete,
            quarter_label=eff_quarter,
            as_of_date=eff_as_of,
            system_config=system_config,
        )
        results = tuple(getattr(self, "_last_panel_cell_results", ()))
        retained_h0_cnt = sum(1 for r in results if r.retained_h0)
        departing_h0_cnt = sum(1 for r in results if not r.retained_h0)
        return QuarterlyPanelCalibrationSummary(
            quarter_label=eff_quarter,
            as_of_date=eff_as_of,
            cells_evaluated=len(results),
            cells_retained_h0=retained_h0_cnt,
            cells_departing_h0=departing_h0_cnt,
            cells_departing_active=int(departing_count),
            staged_proposal=self._last_staged_proposal,
            cell_results=results,
        )

    def _snapshot_runner_config(self) -> Dict[str, Any]:
        return {
            "starting_capital_usd": getattr(self._runner, "_starting_capital_usd", Decimal("100000.00")),
            "effective_trials": getattr(self._runner, "_effective_trials", 1),
            "fee_schedule": getattr(self._runner, "_fee_schedule", None),
            "market_impact_spec": getattr(self._runner, "_market_impact_spec", None),
            "explicit_half_spread_bps": getattr(self._runner, "_explicit_half_spread_bps", None),
            "explicit_impact_y": getattr(self._runner, "_explicit_impact_y", None),
            "system_config": getattr(self._runner, "_system_config", None),
        }

    def _can_parallelize_workers(self, is_default: bool) -> bool:
        return (
            type(self._runner) is IsomorphicBacktestRunner
            and type(self._falsifier) is StressFalsifier
            and is_default
            and getattr(self._runner.run_backtest, "__func__", None) is IsomorphicBacktestRunner.run_backtest
            and getattr(self._falsifier.run_falsification, "__func__", None) is StressFalsifier.run_falsification
            and getattr(self._falsifier.run_conditional_swing_falsification, "__func__", None)
            is StressFalsifier.run_conditional_swing_falsification
        )

    @staticmethod
    def _build_worker_cell_result(raw: Tuple[Any, ...]) -> RegimeCellCalibrationResult:
        vb, lb, style_key, arch_id, selected_record, audit_summary = raw
        return RegimeCellCalibrationResult(
            vol_bucket=vb,
            liq_bucket=lb,
            dominant_style=style_key,
            archetype_id=arch_id,
            selected_record=selected_record,
            evaluated_candidates=(),
            persisted=False,
            independent_trading_days=int(audit_summary.get("independent_trading_days", 0)),
            retained_h0=bool(audit_summary.get("retained_h0", True)),
            h0_retention_reason=str(audit_summary.get("h0_retention_reason", "")),
        )

    def _apply_panel_cell_persistence(
        self,
        cell_key: Tuple[VolBucket, LiqBucket, str],
        selected_record: FrozenRegimeParamRecord | None,
        audit_summary: Mapping[str, Any],
        *,
        persist: bool,
    ) -> FrozenRegimeParamRecord | None:
        if not persist or self._param_table is None:
            return None
        vb, lb, style_key = cell_key
        existing_active = (
            self._param_table.get_frozen_params(vb, lb, style_key)
            if hasattr(self._param_table, "get_frozen_params")
            else None
        )
        if selected_record is not None:
            return selected_record if records_differ_from_active(selected_record, existing_active) else None
        if existing_active is None:
            _persist_failed_cell_audit(
                self._param_table, vol_bucket=vb, liq_bucket=lb, dominant_style=style_key,
                audit_summary=audit_summary,
            )
        return None

    def _stage_panel_departures(
        self,
        departing_records: Sequence[FrozenRegimeParamRecord],
        collected_results: Sequence[RegimeCellCalibrationResult],
        quarter_as_of: Tuple[str, date],
        metadata: Mapping[str, Any],
    ) -> Tuple[QuarterlyRegimeCalibrationProposal | None, List[RegimeCellCalibrationResult]]:
        if self._param_table is None or not departing_records:
            return None, list(collected_results)
        eff_quarter, eff_as_of = quarter_as_of
        staged_prop = self._param_table.stage_quarterly_proposal(
            list(departing_records), quarter_label=eff_quarter, as_of_date=eff_as_of,
            metadata=dict(metadata),
        )
        self._last_staged_proposal = staged_prop
        dep_keys = {(r.vol_bucket, r.liq_bucket, r.archetype_id) for r in departing_records}
        tagged = [
            (
                replace(r, staged_proposal_id=staged_prop.proposal_id, staged_proposal=staged_prop)
                if (r.vol_bucket, r.liq_bucket, r.archetype_id) in dep_keys
                else r
            )
            for r in collected_results
        ]
        return staged_prop, tagged

    def _build_alpha_swing_task(
        self, bucket_in: BucketTaskInput, options: AlphaSwingRunOptions, eff_cfg_days: Tuple[SystemConfig, int],
    ) -> Dict[str, Any]:
        eff_sys_cfg, eff_min_days = eff_cfg_days
        arch_id = StrategyArchetypeId.ALPHA_SWING_EXECUTION
        exec_grid = normalize_quarterly_spec_grid((H0_EXECUTION_SPEC,), bar_timeframe="15m", max_specs=MAX_QUARTERLY_CALIBRATOR_SPECS)
        cand_grid = build_alpha_swing_candidate_grid(DEFAULT_REGIME_CANDIDATE_GRIDS[arch_id], options.holding_horizon_sessions)
        cal_meta = {
            "min_pooled_sample_trades": self._min_pooled_sample_trades, "max_missed_fill_rate": self._max_missed_fill_rate,
            "venue_name": self._venue_name, "runner_config": self._snapshot_runner_config(),
            "system_config": eff_sys_cfg, "min_independent_trading_days": eff_min_days,
        }
        return build_alpha_swing_task_dict(bucket_in, (VolBucket, LiqBucket), cal_meta, (cand_grid, exec_grid), options)

    def _run_alpha_swing_task_serial(
        self, task: Dict[str, Any], quarter_as_of_cfg: Tuple[str, date, SystemConfig], options: AlphaSwingRunOptions,
    ) -> Tuple[RegimeCellCalibrationResult, Dict[str, Any]]:
        eff_quarter, eff_as_of, _ = quarter_as_of_cfg
        self._pending_panel_context = _PanelCalibrationContext.from_task(
            task, panel_staging_deferred=True, quarter_label=eff_quarter, as_of_date=eff_as_of,
        )
        try:
            res = self.calibrate_regime_cell(
                vol_bucket=task["vol_bucket"], liq_bucket=task["liq_bucket"], dominant_style=task["arch_id"],
                symbol_bars=task["symbol_bars"], candidate_param_grid=task["candidate_param_grid"],
                raw_low_by_symbol_ts_ns=task["raw_low_by_symbol_ts_ns"], persist=options.persist_proposals,
            )
        finally:
            self._pending_panel_context = None
        return res, _summarize_cell_calibration_outcome(res, bar_timeframe="15m")

    def _finalize_alpha_swing_panel(
        self,
        res_pair: Tuple[List[Any], List[Any]],
        plan: AlphaSwingEventPlan,
        meta_bundle: Tuple[str, date, SystemConfig, int],
        options: AlphaSwingRunOptions,
    ) -> QuarterlyPanelCalibrationSummary:
        collected, departing = res_pair
        eff_quarter, eff_as_of, eff_sys_cfg, eff_min_days = meta_bundle
        meta = {
            "source": "calibrate_alpha_swing_from_1d_and_15m_panels", "bar_timeframe": "15m",
            "cells_evaluated": len(collected), "cells_departing_active": len(departing),
            "hit_symbol_count": len(plan.hit_symbols), "verified_alpha_expectancy_pct": options.verified_alpha_expectancy_pct,
            "significance_alpha": float(resolve_significance_alpha(eff_sys_cfg)), "min_independent_trading_days": int(eff_min_days),
        }
        staged_prop, final_res = (
            self._stage_panel_departures(departing, collected, (eff_quarter, eff_as_of), meta)
            if options.persist_proposals else (None, list(collected))
        )
        self._last_panel_cell_results = tuple(final_res)
        return assemble_quarterly_summary(
            QuarterlyPanelCalibrationSummary, (eff_quarter, eff_as_of), final_res, len(departing), staged_prop,
        )

    def calibrate_alpha_swing_from_1d_and_15m_panels(
        self,
        event_plan: AlphaSwingEventPlan,
        panel_15m: Tuple[Mapping[str, Any], Sequence[str], Sequence[Any]],
        panel_1d: Tuple[Mapping[str, Any], Sequence[str], Sequence[Any]] | None,
        options: AlphaSwingRunOptions,
    ) -> QuarterlyPanelCalibrationSummary:
        """Calibrate `ALPHA_SWING_EXECUTION` from causal full-bucket `1d` events + targeted `15m` bars."""
        self._last_staged_proposal = None
        self._last_panel_cell_results = ()
        eff_sys_cfg = options.system_config if options.system_config is not None else self._system_config
        eff_min_days = self._min_independent_trading_days if options.system_config is None else resolve_min_independent_trading_days(eff_sys_cfg)
        eff_as_of = options.as_of_date if options.as_of_date is not None else datetime.now(tz=ET_TZ).date()
        eff_quarter = str(options.quarter_label or "").strip() or resolve_calendar_quarter(eff_as_of)[0]
        is_default = getattr(self.calibrate_regime_cell, "__func__", None) is OfflineRegimePanelCalibrator.calibrate_regime_cell
        meta_bundle = (eff_quarter, eff_as_of, eff_sys_cfg, eff_min_days)
        hooks = AlphaSwingPanelHooks(
            build_bars=lambda p, syms, tf, mb: self._build_symbol_bars_from_matrices(
                panel_matrices=p[0], symbols=p[1], timestamps=p[2], target_symbols=syms, bar_timeframe=tf, max_bars=mb,
            ),
            build_task=lambda bi, opts: self._build_alpha_swing_task(bi, opts, (eff_sys_cfg, eff_min_days)),
            run_serial=lambda t, opts: self._run_alpha_swing_task_serial(t, (eff_quarter, eff_as_of, eff_sys_cfg), opts),
            worker_fn=_run_panel_cell_calibration_task,
            make_empty_result=lambda vb_s, lb_s, _a: RegimeCellCalibrationResult(
                vol_bucket=VolBucket(vb_s), liq_bucket=LiqBucket(lb_s),
                dominant_style=StrategyArchetypeId.ALPHA_SWING_EXECUTION.value,
                archetype_id=StrategyArchetypeId.ALPHA_SWING_EXECUTION,
                selected_record=None, evaluated_candidates=(), persisted=False,
                independent_trading_days=0, retained_h0=True, h0_retention_reason="EMPTY_ALPHA_SWING_EVENTS",
            ),
            make_worker_result=self._build_worker_cell_result,
            record_outcome=lambda cr, asum, opts: (
                _log_cell_calibration_outcome(
                    vol_bucket=cr.vol_bucket, liq_bucket=cr.liq_bucket, dominant_style=cr.dominant_style,
                    selected_record=cr.selected_record, audit_summary=asum,
                ) or self._apply_panel_cell_persistence(
                    (cr.vol_bucket, cr.liq_bucket, cr.dominant_style), cr.selected_record, asum, persist=opts.persist_proposals,
                )
            ),
            finalize_summary=lambda col, dep, pl, opts: self._finalize_alpha_swing_panel((col, dep), pl, meta_bundle, opts),
            event_cls=ConditionalSwingEvent,
            all_bucket_keys=tuple((vb.value, lb.value) for vb in VolBucket for lb in LiqBucket),
            can_parallelize=self._can_parallelize_workers(is_default),
        )
        return run_alpha_swing_panel_calibration(hooks, event_plan, panel_15m, panel_1d, options)


def main(argv: Sequence[str] | None = None) -> int:
    """Production operator CLI for reviewing and acting on staged quarterly regime calibration proposals."""
    parser = argparse.ArgumentParser(
        description="Quarterly Regime Calibration L2 Proposal Review CLI"
    )
    parser.add_argument(
        "--dsn",
        default=None,
        help="PostgreSQL DSN (defaults to resolve_database_dsn())",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    list_cmd = sub.add_parser("list", help="List staged/decided quarterly calibration proposals")
    list_cmd.add_argument(
        "--status",
        default=None,
        choices=[
            QUARTERLY_PROPOSAL_STATUS_PENDING,
            QUARTERLY_PROPOSAL_STATUS_APPROVED,
            QUARTERLY_PROPOSAL_STATUS_REJECTED,
            QUARTERLY_PROPOSAL_STATUS_ROLLED_BACK,
        ],
        help="Optional status filter",
    )

    approve_cmd = sub.add_parser("approve", help="Approve a PENDING_APPROVAL quarterly proposal")
    approve_cmd.add_argument("--proposal-id", required=True, help="Quarterly proposal ID")
    approve_cmd.add_argument("--approver", required=True, help="Human L2 approver identifier")
    approve_cmd.add_argument("--note", default="", help="Optional decision note")

    reject_cmd = sub.add_parser("reject", help="Reject a PENDING_APPROVAL quarterly proposal")
    reject_cmd.add_argument("--proposal-id", required=True, help="Quarterly proposal ID")
    reject_cmd.add_argument("--approver", required=True, help="Human L2 reviewer identifier")
    reject_cmd.add_argument("--reason", default="", help="Optional rejection reason")

    rollback_cmd = sub.add_parser("rollback", help="Rollback an APPROVED quarterly proposal")
    rollback_cmd.add_argument("--proposal-id", required=True, help="Quarterly proposal ID")
    rollback_cmd.add_argument("--approver", required=True, help="Human L2 operator identifier")
    rollback_cmd.add_argument("--reason", default="", help="Optional rollback reason")

    args = parser.parse_args(argv)
    resolved_dsn = resolve_database_dsn(args.dsn)
    if args.command == "list":
        table = FrozenRegimeParamTable(dsn=resolved_dsn)
        proposals = table.list_quarterly_proposals(status=args.status)
        print(json.dumps([p.to_dict() for p in proposals], indent=2))
        return 0
    if args.command == "approve":
        prop = approve_quarterly_regime_calibration(
            args.proposal_id,
            approver=args.approver,
            decision_note=args.note,
            dsn=resolved_dsn,
        )
        print(json.dumps(prop.to_dict(), indent=2))
        return 0
    if args.command == "reject":
        prop = reject_quarterly_regime_calibration(
            args.proposal_id,
            reviewer=args.approver,
            reason=args.reason,
            dsn=resolved_dsn,
        )
        print(json.dumps(prop.to_dict(), indent=2))
        return 0
    if args.command == "rollback":
        prop = rollback_quarterly_regime_calibration(
            args.proposal_id,
            actor=args.approver,
            reason=args.reason,
            dsn=resolved_dsn,
        )
        print(json.dumps(prop.to_dict(), indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
