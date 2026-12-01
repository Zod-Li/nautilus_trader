"""Pure rolling empirical distribution and non-parametric statistical estimators for Nautilus strategies.

All signal thresholds in pre-audited strategies derive from rolling empirical quantiles,
non-parametric Median Absolute Deviation (MAD), volatility-normalized slopes, and rolling OLS
cointegration residuals (strictly enforcing Red Line R9: zero static retail magic numbers).
"""

from __future__ import annotations

from decimal import Decimal
import math
from typing import Sequence


def empirical_rank_quantile(window: Sequence[float], value: float) -> float:
    """Computes the empirical CDF rank quantile of `value` within `window` in [0.0, 1.0]."""
    if not math.isfinite(float(value)):
        return 0.5
    finite_vals = [float(item) for item in window if math.isfinite(float(item))]
    n = len(finite_vals)
    if n == 0:
        return 0.5
    less_count = 0
    equal_count = 0
    for item in finite_vals:
        if item < value:
            less_count += 1
        elif item == value:
            equal_count += 1
    # Mid-rank empirical CDF estimator: (less + 0.5 * equal) / n
    return (less_count + (equal_count / 2.0)) / float(n)


def empirical_quantile_value(window: Sequence[float], quantile: float) -> float:
    """Computes the value at empirical `quantile` in [0.0, 1.0] from `window`."""
    if not window:
        return 0.0
    sorted_vals = sorted(window)
    n = len(sorted_vals)
    if n == 1:
        return sorted_vals[0]
    clamped_q = min(1.0, max(0.0, float(quantile)))
    pos = clamped_q * (n - 1)
    lower_idx = int(math.floor(pos))
    upper_idx = int(math.ceil(pos))
    if lower_idx == upper_idx:
        return sorted_vals[lower_idx]
    weight = pos - lower_idx
    return sorted_vals[lower_idx] * (1.0 - weight) + sorted_vals[upper_idx] * weight


def rolling_mean(window: Sequence[float]) -> float:
    """Arithmetic mean of `window`."""
    if not window:
        return 0.0
    return sum(window) / float(len(window))


def rolling_std(window: Sequence[float]) -> float:
    """Sample standard deviation of `window`."""
    n = len(window)
    if n < 2:
        return 0.0
    mean_val = rolling_mean(window)
    variance = sum((x - mean_val) ** 2 for x in window) / float(n - 1)
    return math.sqrt(max(0.0, variance))


def rolling_mad_zscore(
    window: Sequence[float],
    value: float,
    *,
    mad_scale: float = 1.0,
) -> float:
    """Non-parametric robust Z-score using Median and Median Absolute Deviation (MAD)."""
    if len(window) < 2:
        return 0.0
    median_val = empirical_quantile_value(window, 0.5)
    abs_devs = [abs(x - median_val) for x in window]
    mad = empirical_quantile_value(abs_devs, 0.5)
    if mad <= 0.0:
        std_fallback = rolling_std(window)
        if std_fallback <= 0.0:
            return 0.0
        return (value - median_val) / std_fallback
    scaled_mad = mad * (float(mad_scale) if float(mad_scale) > 0.0 else 1.0)
    return (value - median_val) / scaled_mad


def compute_true_range(high: float, low: float, prev_close: float) -> float:
    """Computes Wilder True Range for a bar given `prev_close`."""
    return max(
        high - low,
        abs(high - prev_close),
        abs(low - prev_close),
    )


def rolling_atr(
    highs: Sequence[float],
    lows: Sequence[float],
    closes: Sequence[float],
    window: int,
) -> float:
    """Computes rolling Average True Range over the trailing `window` bars."""
    n = min(len(highs), len(lows), len(closes))
    if n == 0:
        return 0.0
    if n == 1:
        return max(0.0, highs[-1] - lows[-1])
    eff_window = max(1, min(int(window), n - 1))
    trs = []
    start_idx = n - eff_window
    for idx in range(start_idx, n):
        trs.append(compute_true_range(highs[idx], lows[idx], closes[idx - 1]))
    return rolling_mean(trs)


def rolling_linear_slope(window: Sequence[float]) -> float:
    """Ordinary least squares slope of `window` wrt time index `0..len(window)-1`."""
    n = len(window)
    if n < 2:
        return 0.0
    mean_x = (n - 1) / 2.0
    mean_y = rolling_mean(window)
    num = 0.0
    den = 0.0
    for idx, y_val in enumerate(window):
        dx = idx - mean_x
        num += dx * (y_val - mean_y)
        den += dx * dx
    if den <= 0.0:
        return 0.0
    return num / den


def quantile_to_float(val: Decimal | float) -> float:
    return float(val)


def rolling_vwap(
    prices: Sequence[float],
    volumes: Sequence[float],
    window: int,
) -> float:
    """Computes rolling Volume-Weighted Average Price over trailing `window` bars."""
    n = min(len(prices), len(volumes))
    if n == 0:
        return 0.0
    eff_win = max(1, min(int(window), n))
    px_slice = prices[-eff_win:]
    vol_slice = volumes[-eff_win:]
    tot_vol = sum(max(0.0, float(v)) for v in vol_slice)
    if tot_vol <= 0.0:
        return rolling_mean(px_slice)
    notional = sum(float(p) * max(0.0, float(v)) for p, v in zip(px_slice, vol_slice))
    return notional / tot_vol

