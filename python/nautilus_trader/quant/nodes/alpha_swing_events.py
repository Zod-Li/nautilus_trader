"""
Causal 252-session `ALPHA_SWING_EXECUTION` event planner & Day-1 single-entry anchor (`ADR-0033`).

Encapsulates:
1. Strictly causal full-bucket `1d` `(VolBucket, LiqBucket)` classification and non-zero Top-K
   alpha event planning (zero centroid-16 sampling, zero lookahead, exact hit-symbol union for
   on-demand `15m` bar loading).
2. Materialization of `1d` decision/exit dates onto exact `15m` RTH bar timestamp bounds.
3. `Backtest == LiveNode` Day-1 opening-window `valid_until` anchoring and single-entry markers.
"""

from __future__ import annotations

import math
import statistics
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

import numpy as np

from nautilus_trader.quant.contracts.models import StrategyArchetypeId


if TYPE_CHECKING:
    from nautilus_trader.model import Bar
    from nautilus_trader.quant.contracts.models import PlanItemContract


ET_TZ = ZoneInfo("America/New_York")

ALPHA_SWING_CALIBRATION_LOOKBACK_SESSIONS: int = 252
ALPHA_SWING_CALIBRATION_WARMUP_SESSIONS: int = 10
ALPHA_SWING_CALIBRATION_LOOKBACK_BARS_15M: int = (
    ALPHA_SWING_CALIBRATION_LOOKBACK_SESSIONS + ALPHA_SWING_CALIBRATION_WARMUP_SESSIONS
) * 26
ALPHA_SWING_EVENTS_PER_SESSION: int = 2
ALPHA_SWING_MAX_EVENTS_PER_SESSION: int = 4

SINGLE_ENTRY_WINDOW_TRACE_KEY: str = "calibration_single_entry_window"
BENCHMARK_RETURN_TRACE_KEY: str = "benchmark_return_pct"
VERIFIED_EDGE_TRACE_KEY: str = "verified_alpha_expectancy_pct"

DEFAULT_MIN_TRADABLE_PRICE_USD: float = 5.0
_VOL_LOWER_TERTILE: float = 1.0 / 3.0
_VOL_UPPER_TERTILE: float = 2.0 / 3.0
_LIQ_MEDIAN_Q: float = 0.50
_RTH_CLOSE_HOUR_ET: int = 16
_TRADABLE_MASK_THRESHOLD: float = 0.5
_SCORE_EPSILON: float = 1e-12
_SEC_EPOCH_CEILING: float = 1e11
_MS_EPOCH_CEILING: float = 1e14
_US_EPOCH_CEILING: float = 1e17
_SECONDS_PER_DAY: int = 86_400
_ISO_DATE_LEN: int = 10
_MATRIX_2D_NDIM: int = 2
_OOS_RETENTION_FRAC: float = 0.70
_KNOWN_EQUITY_VENUES: frozenset[str] = frozenset(
    {
        "ALPACA",
        "SIM",
        "NASDAQ",
        "NYSE",
        "ARCA",
        "IEX",
        "XNAS",
        "XNYS",
        "AMEX",
        "BATS",
        "MEMX",
        "EDGX",
    },
)


@dataclass(frozen=True, slots=True)
class MaterializedSwingEvent:
    """Immutable 15m RTH-bounded swing event value object."""

    symbol: str
    start_ns: int
    end_ns: int
    horizon_sessions: int
    score: float = 0.0
    benchmark_return_pct: float | None = None


@dataclass(frozen=True, slots=True)
class AlphaSwingPlanRequest:
    """Validated parameters for causal full-bucket `1d` `ALPHA_SWING_EXECUTION` event planning."""

    holding_horizon_sessions: int = 20
    lookback_sessions: int = ALPHA_SWING_CALIBRATION_LOOKBACK_SESSIONS
    events_per_session: int = ALPHA_SWING_EVENTS_PER_SESSION
    min_required_events: int = 100
    min_tradable_price_usd: float = DEFAULT_MIN_TRADABLE_PRICE_USD
    target_buckets: tuple[tuple[str, str], ...] | None = None

    def __post_init__(self) -> None:
        """Validate positive window, price floor, and event density bounds fail-closed."""
        if self.holding_horizon_sessions < 1:
            raise ValueError("holding_horizon_sessions must be >= 1")
        if self.lookback_sessions < self.holding_horizon_sessions + 5:
            raise ValueError("lookback_sessions must exceed holding_horizon_sessions + 5")
        if not (1 <= self.events_per_session <= ALPHA_SWING_MAX_EVENTS_PER_SESSION):
            raise ValueError("events_per_session must be in [1, 4]")
        if self.min_required_events < 1:
            raise ValueError("min_required_events must be >= 1")
        if not math.isfinite(self.min_tradable_price_usd) or self.min_tradable_price_usd <= 0.0:
            raise ValueError("min_tradable_price_usd must be finite and > 0")


@dataclass(frozen=True, slots=True)
class AlphaSwingDailyEvent:
    """Single causal `1d` Top-K alpha event with exact equal-weight bucket benchmark return."""

    symbol: str
    decision_date: date
    end_date: date
    horizon_sessions: int
    score: float
    benchmark_return_pct: float


@dataclass(frozen=True, slots=True)
class AlphaSwingEventPlan:
    """Immutable full-bucket event schedule and exact hit-symbol union for on-demand `15m` fetch."""

    events_by_bucket: Mapping[tuple[str, str], tuple[AlphaSwingDailyEvent, ...]]
    hit_symbols: tuple[str, ...]
    bucket_symbol_counts: Mapping[tuple[str, str], int]
    decision_start_date: date | None = None
    decision_end_date: date | None = None


@dataclass(frozen=True, slots=True)
class _DailyFeatures:
    close: np.ndarray
    tradable: np.ndarray
    atr_rel: np.ndarray
    dvol: np.ndarray
    rel_rng: np.ndarray
    fwd_h: np.ndarray


def normalize_equity_symbol(raw_sym: object) -> str:
    """Normalize symbol preserving share-class dots (`BRK.B`, `BF.B`) while stripping venue."""
    txt = str(raw_sym or "").strip().upper()
    if "." in txt:
        head, tail = txt.rsplit(".", 1)
        if tail in _KNOWN_EQUITY_VENUES and head:
            return head
    return txt


def is_single_entry_window(plan_item: object) -> bool:
    """Return True when `plan_item` carries a single-entry calibration window marker."""
    trace = getattr(plan_item, "sizing_trace", None)
    return isinstance(trace, Mapping) and bool(trace.get(SINGLE_ENTRY_WINDOW_TRACE_KEY))


def attach_verified_edge_override(
    plan_item: PlanItemContract,
    verified_edge: float | None,
) -> PlanItemContract:
    """Attach explicit `verified_alpha_expectancy_pct` onto `plan_item.sizing_trace` if valid."""
    if verified_edge is None or not math.isfinite(float(verified_edge)):
        return plan_item
    new_trace = dict(plan_item.sizing_trace or {})
    new_trace[VERIFIED_EDGE_TRACE_KEY] = float(verified_edge)
    return replace(plan_item, sizing_trace=new_trace)


def _utc_datetime_to_session_date(dt: datetime) -> date:
    dt_utc = (dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)).astimezone(UTC)
    if dt_utc.hour == 0 and dt_utc.minute == 0 and dt_utc.second == 0 and dt_utc.microsecond == 0:
        return dt_utc.date()
    return dt_utc.astimezone(ET_TZ).date()


def _epoch_to_session_date(val: float) -> date:
    abs_v = abs(val)
    if abs_v >= _US_EPOCH_CEILING:
        secs = val / 1e9
    elif abs_v >= _MS_EPOCH_CEILING:
        secs = val / 1e6
    elif abs_v >= _SEC_EPOCH_CEILING:
        secs = val / 1e3
    else:
        secs = val
    return _utc_datetime_to_session_date(datetime.fromtimestamp(secs, tz=UTC))


def _coerce_session_date(raw_ts: object) -> date:
    if isinstance(raw_ts, datetime):
        return _utc_datetime_to_session_date(raw_ts)
    if isinstance(raw_ts, date):
        return raw_ts
    if not isinstance(raw_ts, bool) and isinstance(
        raw_ts, (int, float, np.integer, np.floating),
    ):
        return _epoch_to_session_date(float(raw_ts))
    txt = str(raw_ts).strip()
    if len(txt) == _ISO_DATE_LEN and txt[4] == "-" and txt[7] == "-":
        return date.fromisoformat(txt)
    try:
        return _epoch_to_session_date(float(txt))
    except ValueError:
        pass
    parsed = datetime.fromisoformat(txt[:-1] + "+00:00" if txt.endswith("Z") else txt)
    return _utc_datetime_to_session_date(parsed)


def _rolling_nanmean_axis0(arr: np.ndarray, window: int) -> np.ndarray:
    t_len = arr.shape[0]
    w = max(1, min(int(window), t_len))
    fin = np.isfinite(arr)
    csum = np.cumsum(np.where(fin, arr, 0.0), axis=0)
    ccnt = np.cumsum(fin.astype(np.int64), axis=0)
    w_sum, w_cnt = np.empty_like(csum), np.empty_like(ccnt)
    w_sum[:w], w_cnt[:w] = csum[:w], ccnt[:w]
    if w < t_len:
        w_sum[w:] = csum[w:] - csum[:-w]
        w_cnt[w:] = ccnt[w:] - ccnt[:-w]
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(w_cnt > 0, w_sum / np.maximum(w_cnt, 1), np.nan)


def _coalesce_panel_matrix(
    panel_1d: Mapping[str, object],
    key: str,
    default_arr: np.ndarray,
) -> np.ndarray:
    raw = panel_1d.get(key)
    if raw is None:
        return default_arr
    arr = np.asarray(raw, dtype=np.float64)
    if arr.shape != default_arr.shape:
        raise ValueError(
            f"panel_1d[{key!r}] shape {arr.shape} incompatible with close {default_arr.shape}",
        )
    return arr


def _compute_aligned_forward_return(
    c_pos: np.ndarray,
    o_raw: object | None,
    horizon: int,
) -> np.ndarray:
    n_rows = c_pos.shape[0]
    fwd_open = np.full_like(c_pos, np.nan)
    fwd_close = np.full_like(c_pos, np.nan)
    if horizon < n_rows:
        if o_raw is not None:
            o_arr = np.asarray(o_raw, dtype=np.float64)
            if o_arr.shape != c_pos.shape:
                raise ValueError(
                    f"panel_1d['open'] shape {o_arr.shape} incompatible with close {c_pos.shape}",
                )
            o_pos = np.where(o_arr > 0.0, o_arr, np.nan)
            fwd_open[:-horizon] = (o_pos[horizon:] - o_pos[:-horizon]) / o_pos[:-horizon]
        # Fallback spanning `[t_idx .. t_idx + h - 1]` via `close[t - 1] -> close[t + h - 1]`
        fwd_close[1 : n_rows - horizon + 1] = (
            c_pos[horizon:] - c_pos[: n_rows - horizon]
        ) / c_pos[: n_rows - horizon]
    return np.where(np.isfinite(fwd_open), fwd_open, fwd_close)


def _compute_daily_features(panel_1d: Mapping[str, object], horizon: int) -> _DailyFeatures:
    raw_close = panel_1d.get("close")
    if raw_close is None:
        raise ValueError("panel_1d must include non-None 'close' matrix")
    close = np.asarray(raw_close, dtype=np.float64)
    if close.ndim != _MATRIX_2D_NDIM or close.shape[0] == 0 or close.shape[1] == 0:
        raise ValueError(f"panel_1d['close'] must be non-empty 2D matrix, got {close.shape}")
    high = _coalesce_panel_matrix(panel_1d, "high", close)
    low = _coalesce_panel_matrix(panel_1d, "low", close)
    vol = _coalesce_panel_matrix(panel_1d, "volume", np.ones_like(close))
    trad = _coalesce_panel_matrix(panel_1d, "tradable_mask", np.ones_like(close))
    c_pos = np.where(close > 0.0, close, np.nan)
    prev_c = np.vstack([c_pos[:1], c_pos[:-1]])
    tr = np.maximum(high - low, np.maximum(np.abs(high - prev_c), np.abs(low - prev_c)))
    atr_rel = _rolling_nanmean_axis0(tr / c_pos, 14)
    dvol = np.where((close > 0.0) & (vol > 0.0), close * vol, np.nan)
    rel_rng = np.where(close > 0.0, np.maximum(high - low, 0.0) / c_pos, np.nan)
    fwd_h = _compute_aligned_forward_return(c_pos, panel_1d.get("open"), horizon)
    return _DailyFeatures(
        close=close, tradable=trad, atr_rel=atr_rel, dvol=dvol, rel_rng=rel_rng, fwd_h=fwd_h,
    )


def _rank_unit_interval(values: np.ndarray) -> np.ndarray:
    n = int(values.size)
    if n <= 1:
        return np.full(n, _LIQ_MEDIAN_Q, dtype=np.float64)
    fin = values[np.isfinite(values)]
    fill = float(np.median(fin)) if fin.size > 0 else 0.0
    clean = np.where(np.isfinite(values), values, fill)
    out = np.empty(n, dtype=np.float64)
    out[np.argsort(clean)] = np.arange(n, dtype=np.float64) / float(n - 1)
    return out


def _safe_col_mean(mat: np.ndarray, default_val: float) -> np.ndarray:
    fin = np.isfinite(mat)
    cnt = np.sum(fin, axis=0)
    tot = np.sum(np.where(fin, mat, 0.0), axis=0)
    return np.where(cnt > 0, tot / np.maximum(cnt, 1), default_val)


def _classify_causal_day_buckets(
    p_idx: int,
    feat: _DailyFeatures,
    min_price_usd: float = DEFAULT_MIN_TRADABLE_PRICE_USD,
) -> dict[tuple[str, str], list[int]]:
    valid = (
        (feat.tradable[p_idx] > _TRADABLE_MASK_THRESHOLD)
        & np.isfinite(feat.close[p_idx])
        & (feat.close[p_idx] >= float(min_price_usd))
        & np.isfinite(feat.atr_rel[p_idx])
    )
    elig = np.where(valid)[0]
    if elig.size == 0:
        return {}
    hist_a = feat.atr_rel[max(0, p_idx - 251) : p_idx + 1, elig]
    cur_a = feat.atr_rel[p_idx, elig]
    fin = np.isfinite(hist_a)
    vc = np.sum(fin, axis=0)
    lc = np.sum(fin & (hist_a < cur_a[None, :] - _SCORE_EPSILON), axis=0)
    ec = np.sum(fin & (np.abs(hist_a - cur_a[None, :]) <= _SCORE_EPSILON), axis=0)
    adv60 = np.maximum(1.0, _safe_col_mean(feat.dvol[max(0, p_idx - 59) : p_idx + 1, elig], 1.0))
    med_adv = max(1.0, float(np.median(adv60)))
    raw_sp = _safe_col_mean(feat.rel_rng[max(0, p_idx - 13) : p_idx + 1, elig], 0.0)
    sp14 = raw_sp / np.sqrt(adv60 / med_adv)
    vol_rk, adv_rk, sp_rk = (
        _rank_unit_interval(cur_a),
        _rank_unit_interval(adv60),
        _rank_unit_interval(sp14),
    )
    hist_q = np.clip(np.where(vc > 1, (lc + 0.5 * ec) / np.maximum(vc, 1.0), _LIQ_MEDIAN_Q), 0, 1)
    hist_q = np.where((vc > 1) & (ec >= vc), vol_rk, hist_q)
    buckets: dict[tuple[str, str], list[int]] = {}
    for k_i, col_i in enumerate(elig):
        comp_q = 0.5 * float(hist_q[k_i]) + 0.5 * float(vol_rk[k_i])
        vb = (
            "LOW_VOL"
            if comp_q < _VOL_LOWER_TERTILE
            else ("MID_VOL" if comp_q < _VOL_UPPER_TERTILE else "HIGH_VOL")
        )
        lb = (
            "HIGH_LIQ_TIGHT_SPREAD"
            if (float(adv_rk[k_i]) >= _LIQ_MEDIAN_Q and float(sp_rk[k_i]) <= _LIQ_MEDIAN_Q)
            else "LOW_LIQ_WIDE_SPREAD"
        )
        buckets.setdefault((vb, lb), []).append(int(col_i))
    return buckets


def _align_alpha_matrix(alpha_scores_1d: object, n_rows: int, n_cols: int) -> np.ndarray:
    arr = np.asarray(alpha_scores_1d, dtype=np.float64)
    if arr.ndim != _MATRIX_2D_NDIM or arr.shape[1] != n_cols:
        raise ValueError(f"alpha_scores_1d shape {arr.shape} incompatible with N={n_cols}")
    if arr.shape[0] == 0:
        return np.full((n_rows, n_cols), np.nan, dtype=np.float64)
    if arr.shape[0] >= n_rows:
        return arr[-n_rows:]
    padded = np.full((n_rows, n_cols), np.nan, dtype=np.float64)
    padded[-arr.shape[0] :] = arr
    return padded


def _select_day_bucket_events(
    cols: Sequence[int],
    scores_row: np.ndarray,
    fwd_row: np.ndarray,
    syms: Sequence[str],
    meta: tuple[date, date, int, int],
) -> list[AlphaSwingDailyEvent]:
    dec_date, end_date, horizon, k_top = meta
    valid_rets = [float(fwd_row[c]) for c in cols if math.isfinite(float(fwd_row[c]))]
    if not valid_rets:
        return []
    ew_bench = float(statistics.fmean(valid_rets))
    # Strictly causal selection at p_idx (zero peeking at fwd_row[c] for membership).
    scored = [
        (float(scores_row[c]), syms[c])
        for c in cols
        if math.isfinite(float(scores_row[c])) and abs(float(scores_row[c])) > _SCORE_EPSILON
    ]
    if not scored:
        return []
    scored.sort(reverse=True)
    return [
        AlphaSwingDailyEvent(sym, dec_date, end_date, horizon, sc, ew_bench)
        for sc, sym in scored[:k_top]
    ]


def _append_day_events(
    day_buckets: Mapping[tuple[str, str], list[int]],
    allowed: set[tuple[str, str]] | None,
    row_bundle: tuple[np.ndarray, np.ndarray, Sequence[str], tuple[date, date, int, int]],
    state: tuple[
        dict[tuple[str, str], list[AlphaSwingDailyEvent]],
        dict[tuple[str, str], list[int]],
        set[str],
    ],
) -> None:
    scores_row, fwd_row, syms, meta = row_bundle
    events_acc, bucket_sizes, hit_set = state
    for bkey, cols in day_buckets.items():
        if allowed is not None and bkey not in allowed:
            continue
        bucket_sizes.setdefault(bkey, []).append(len(cols))
        day_evs = _select_day_bucket_events(cols, scores_row, fwd_row, syms, meta)
        if day_evs:
            events_acc.setdefault(bkey, []).extend(day_evs)
            hit_set.update(ev.symbol for ev in day_evs)


def _prepare_daily_plan_inputs(
    panel_1d: Mapping[str, object],
    symbols_1d: Sequence[str],
    timestamps_1d: Sequence[object],
    alpha_scores_1d: object,
    horizon: int,
) -> tuple[_DailyFeatures, list[str], list[date], np.ndarray]:
    feat = _compute_daily_features(panel_1d, horizon)
    n_rows, n_cols = feat.close.shape
    if len(symbols_1d) < n_cols or len(timestamps_1d) < n_rows:
        raise ValueError(
            f"symbols_1d ({len(symbols_1d)}) or timestamps_1d ({len(timestamps_1d)})"
            f" shorter than panel shape ({n_rows}, {n_cols})",
        )
    syms = [normalize_equity_symbol(s) for s in symbols_1d[:n_cols]]
    dates = [_coerce_session_date(ts) for ts in timestamps_1d[:n_rows]]
    scores = _align_alpha_matrix(alpha_scores_1d, n_rows, n_cols)
    return feat, syms, dates, scores


def plan_causal_alpha_swing_events(
    panel_1d: Mapping[str, object],
    symbols_1d: Sequence[str],
    timestamps_1d: Sequence[object],
    alpha_scores_1d: object,
    request: AlphaSwingPlanRequest | None = None,
) -> AlphaSwingEventPlan:
    """Plan strictly causal full-bucket `ALPHA_SWING_EXECUTION` events from `1d` panel & scores."""
    req = request if request is not None else AlphaSwingPlanRequest()
    feat, syms, dates, scores = _prepare_daily_plan_inputs(
        panel_1d, symbols_1d, timestamps_1d, alpha_scores_1d, req.holding_horizon_sessions,
    )
    n_rows = feat.close.shape[0]
    allowed = set(req.target_buckets) if req.target_buckets is not None else None
    end_dec = n_rows - req.holding_horizon_sessions
    start_dec = max(1, n_rows - req.lookback_sessions)
    if end_dec <= start_dec:
        return AlphaSwingEventPlan(events_by_bucket={}, hit_symbols=(), bucket_symbol_counts={})
    needed_total = math.ceil(float(req.min_required_events) / _OOS_RETENTION_FRAC)
    k_top = min(
        ALPHA_SWING_MAX_EVENTS_PER_SESSION,
        max(req.events_per_session, math.ceil(needed_total / float(end_dec - start_dec))),
    )
    events_acc: dict[tuple[str, str], list[AlphaSwingDailyEvent]] = {}
    bucket_sizes: dict[tuple[str, str], list[int]] = {}
    hit_set: set[str] = set()
    for t_idx in range(start_dec, end_dec):
        p_idx = t_idx - 1
        # Day h+1 (`t_idx + h`) lets `AlphaSwingExecutionStrategy` fire `HORIZON_MATURITY_EXIT`
        # with real exit commission & slippage (`len(_distinct_held_sessions) > horizon_sessions`).
        end_idx = min(n_rows - 1, t_idx + req.holding_horizon_sessions)
        meta = (dates[t_idx], dates[end_idx], req.holding_horizon_sessions, k_top)
        _append_day_events(
            _classify_causal_day_buckets(p_idx, feat, req.min_tradable_price_usd),
            allowed,
            (scores[p_idx], feat.fwd_h[t_idx], syms, meta),
            (events_acc, bucket_sizes, hit_set),
        )
    return AlphaSwingEventPlan(
        events_by_bucket={k: tuple(v) for k, v in events_acc.items()},
        hit_symbols=tuple(sorted(hit_set)),
        bucket_symbol_counts={
            k: round(statistics.fmean(v)) for k, v in bucket_sizes.items() if v
        },
        decision_start_date=dates[start_dec],
        decision_end_date=dates[end_dec - 1],
    )


def _index_symbol_session_bounds(
    primary_bars_by_symbol: Mapping[str, Sequence[Bar]],
) -> dict[str, dict[date, tuple[int, int]]]:
    sym_bounds: dict[str, dict[date, tuple[int, int]]] = {}
    for sym, seq in primary_bars_by_symbol.items():
        norm_s = normalize_equity_symbol(sym)
        by_d: dict[date, tuple[int, int]] = {}
        for bar in sorted(seq, key=lambda x: int(x.ts_init)):
            ts_i = int(bar.ts_init)
            d_k = datetime.fromtimestamp(ts_i / 1e9, tz=UTC).astimezone(ET_TZ).date()
            by_d[d_k] = (ts_i, ts_i) if d_k not in by_d else (by_d[d_k][0], ts_i)
        if by_d:
            sym_bounds[norm_s] = by_d
    return sym_bounds


def _resolve_single_daily_event(
    ev: AlphaSwingDailyEvent,
    sym_bounds: Mapping[str, Mapping[date, tuple[int, int]]],
) -> MaterializedSwingEvent | None:
    d_map = sym_bounds.get(ev.symbol)
    if not d_map or ev.decision_date not in d_map:
        return None
    start_ns = d_map[ev.decision_date][0]
    end_dates = [d for d in d_map if ev.decision_date <= d <= ev.end_date]
    if not end_dates:
        return None
    end_ns = d_map[max(end_dates)][1]
    if end_ns < start_ns:
        return None
    return MaterializedSwingEvent(
        symbol=ev.symbol,
        start_ns=start_ns,
        end_ns=end_ns,
        horizon_sessions=ev.horizon_sessions,
        score=ev.score,
        benchmark_return_pct=ev.benchmark_return_pct,
    )


def materialize_15m_swing_events(
    daily_events: Sequence[AlphaSwingDailyEvent],
    primary_bars_by_symbol: Mapping[str, Sequence[Bar]],
) -> list[MaterializedSwingEvent]:
    """Resolve `AlphaSwingDailyEvent` NY session dates onto `MaterializedSwingEvent`."""
    sym_bounds = _index_symbol_session_bounds(primary_bars_by_symbol)
    resolved = [
        item
        for ev in daily_events
        if (item := _resolve_single_daily_event(ev, sym_bounds)) is not None
    ]
    resolved.sort(key=lambda item: (item.start_ns, item.symbol))
    return resolved


def anchor_single_entry_plan_item(
    base_item: PlanItemContract,
    event_start_ns: int,
    primary_step_ns: int,
    trace_overrides: Mapping[str, object] | None = None,
) -> PlanItemContract:
    """Anchor `valid_until` to Day-1 opening window and lock single-entry (`Backtest == Live`)."""
    fast_win = max(1, int(base_item.strategy_config.fast_window))
    step_secs = max(60.0, float(primary_step_ns) / 1e9)
    start_utc = datetime.fromtimestamp(int(event_start_ns) / 1e9, tz=UTC)
    rth_close_utc = (
        start_utc.astimezone(ET_TZ)
        .replace(hour=_RTH_CLOSE_HOUR_ET, minute=0, second=0, microsecond=0)
        .astimezone(UTC)
    )
    win_end = start_utc + timedelta(seconds=step_secs * float(fast_win + 2))
    capped_valid = min(win_end, rth_close_utc)
    if capped_valid <= start_utc:
        capped_valid = start_utc + timedelta(seconds=step_secs)
    new_trace = dict(base_item.sizing_trace or {})
    new_trace[SINGLE_ENTRY_WINDOW_TRACE_KEY] = True
    if trace_overrides:
        new_trace.update({str(k): v for k, v in trace_overrides.items() if v is not None})
    return replace(
        base_item,
        risk_envelope=replace(base_item.risk_envelope, valid_until=capped_valid),
        sizing_trace=new_trace,
    )


def resolve_event_window_plan_item(
    base_item: PlanItemContract,
    ev: MaterializedSwingEvent,
    arch_id: StrategyArchetypeId,
    primary_step_ns: int,
    verified_edge: float | None = None,
) -> PlanItemContract:
    """Resolve event `PlanItemContract` (`Day-1` anchor for `ALPHA_SWING`, full window else)."""
    if arch_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION:
        overrides: dict[str, object] = {}
        raw_b = getattr(ev, "benchmark_return_pct", None)
        if raw_b is not None and math.isfinite(float(raw_b)):
            overrides[BENCHMARK_RETURN_TRACE_KEY] = float(raw_b)
        if verified_edge is not None and math.isfinite(float(verified_edge)):
            overrides[VERIFIED_EDGE_TRACE_KEY] = float(verified_edge)
        return anchor_single_entry_plan_item(
            base_item, int(ev.start_ns), primary_step_ns, trace_overrides=overrides,
        )
    win_valid_dt = datetime.fromtimestamp(int(ev.end_ns) / 1e9, tz=UTC) + timedelta(days=1)
    return replace(
        base_item,
        risk_envelope=replace(base_item.risk_envelope, valid_until=win_valid_dt),
    )
