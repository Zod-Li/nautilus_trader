"""Causal market microstructure & daily ATR-14 estimator (`W1-07` Slice 7B)."""

from __future__ import annotations

import math
import statistics
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from quant_kernel.contracts import rolling_atr

from nautilus_trader.model import Bar
from nautilus_trader.quant.backtest.bar_utils import bar_step_ns
from nautilus_trader.quant.contracts.models import rule_612_tick_size


class InsufficientMicrostructureDataError(ValueError):
    """Raised fail-closed when positive reference prices or volume observations are unavailable."""


@dataclass(frozen=True, slots=True)
class MicrostructureImpactEstimate:
    """Strictly causal empirical microstructure estimate (replaces untyped `Dict[str, float]`)."""

    half_spread_bps: float
    impact_coefficient_y: float
    adv_20_shares: float
    daily_sigma: float


ET_TZ = ZoneInfo("America/New_York")
_NS_PER_DAY: int = 86_400_000_000_000
_RTH_DAY_NS: float = 6.5 * 3600.0 * 1e9
_MIN_EPOCH_NS: int = 100_000_000_000_000_000


def _filter_sort_bars(bars: Sequence[Bar], cutoff_ts_ns: int | None = None) -> list[Bar]:
    filtered = [
        b
        for b in bars
        if cutoff_ts_ns is None or int(b.ts_init) <= int(cutoff_ts_ns)
    ]
    return sorted(filtered, key=lambda b: int(b.ts_init))


def _positive_volumes(bars: Sequence[Bar]) -> list[float]:
    return [v for b in bars if (v := float(b.volume)) > 0.0]


def _bars_per_day(bar: Bar) -> float:
    step_ns = max(1, bar_step_ns(bar))
    return 1.0 if step_ns >= _NS_PER_DAY else max(1.0, _RTH_DAY_NS / float(step_ns))


def _atr_decimal_from_hlc(
    highs: list[float],
    lows: list[float],
    closes: list[float],
) -> Decimal | None:
    if len(highs) < 2:
        return None
    atr_val = rolling_atr(highs, lows, closes, min(14, len(highs)))
    if math.isfinite(atr_val) and atr_val > 0.0:
        return Decimal(f"{atr_val:.6f}")
    return None


class CausalMarketMicrostructureEstimator:
    """Computes strictly causal `daily_atr_14` (from `1d` bars) and empirical `MarketImpactSpec`."""

    @staticmethod
    def _ny_date_from_ns(ts_ns: int) -> date:
        if ts_ns > _MIN_EPOCH_NS:
            if ts_ns % _NS_PER_DAY == 0:
                return datetime.fromtimestamp(ts_ns / 1e9, tz=UTC).date()
            return datetime.fromtimestamp(ts_ns / 1e9, tz=UTC).astimezone(ET_TZ).date()
        return datetime(1970, 1, 1, tzinfo=UTC).date()

    @classmethod
    def _aggregate_daily_ohlcv(
        cls,
        bars: Sequence[Bar],
        cutoff_ts_ns: int | None = None,
    ) -> list[tuple[date, float, float, float, float, float]]:
        sorted_b = _filter_sort_bars(bars, cutoff_ts_ns)
        if not sorted_b:
            return []
        by_day: dict[date, list[float]] = {}
        order_days: list[date] = []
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
        """Compute `ATR_14` strictly from `1d` bars (or NY-session `1d` aggregates — NEVER `15m` bar ATR)."""
        if bars_1d:
            d_bars = _filter_sort_bars(bars_1d, cutoff_ts_ns)
            atr_dec = _atr_decimal_from_hlc(
                [float(b.high) for b in d_bars],
                [float(b.low) for b in d_bars],
                [float(b.close) for b in d_bars],
            )
            if atr_dec is not None:
                return atr_dec
        daily_ohlcv = cls._aggregate_daily_ohlcv(primary_bars, cutoff_ts_ns=cutoff_ts_ns)
        return _atr_decimal_from_hlc(
            [row[2] for row in daily_ohlcv],
            [row[3] for row in daily_ohlcv],
            [row[4] for row in daily_ohlcv],
        )

    @classmethod
    def _estimate_adv_20_shares(
        cls,
        causal_bars: list[Bar],
        bars_1d: Sequence[Bar] | None,
        cutoff_ts_ns: int | None,
    ) -> float:
        if bars_1d:
            d_bars = _filter_sort_bars(bars_1d, cutoff_ts_ns)
            day_vols = _positive_volumes(d_bars)
        else:
            daily_ohlcv = cls._aggregate_daily_ohlcv(causal_bars, cutoff_ts_ns=cutoff_ts_ns)
            day_vols = [row[5] for row in daily_ohlcv if row[5] > 0.0]
        if day_vols:
            return max(1.0, float(statistics.fmean(day_vols[-20:])))
        bar_vols = _positive_volumes(causal_bars)
        if not causal_bars or not bar_vols:
            raise InsufficientMicrostructureDataError(
                "Cannot estimate ADV-20 without positive volume observations (fail-closed)"
            )
        return max(1.0, float(statistics.fmean(bar_vols)) * _bars_per_day(causal_bars[0]))

    @staticmethod
    def _estimate_daily_sigma(
        causal_bars: list[Bar],
        eff_ref: float,
        tick_sz: float,
        daily_atr_14: Decimal | None,
    ) -> float:
        min_sigma = tick_sz / max(eff_ref, tick_sz)
        if daily_atr_14 is not None and float(daily_atr_14) > 0.0 and eff_ref > 0.0:
            return float(daily_atr_14) / eff_ref
        if not causal_bars:
            return min_sigma
        range_sigma = max(
            min_sigma,
            (float(causal_bars[-1].high) - float(causal_bars[-1].low)) / max(eff_ref, tick_sz),
        )
        if len(causal_bars) < 3:
            return range_sigma
        rets = [
            (float(causal_bars[i].close) / prev_c) - 1.0
            for i in range(1, len(causal_bars))
            if (prev_c := float(causal_bars[i - 1].close)) > 0.0
        ]
        if len(rets) < 2:
            return range_sigma
        return max(min_sigma, statistics.stdev(rets) * math.sqrt(_bars_per_day(causal_bars[0])))

    @staticmethod
    def _estimate_half_spread_bps(causal_bars: list[Bar], tick_half_bps: float) -> float:
        if not causal_bars:
            return tick_half_bps
        window = causal_bars[-min(len(causal_bars), 260) :]
        rel_ranges = [
            ((float(b.high) - float(b.low)) / c) * 10_000.0
            for b in window
            if (c := float(b.close)) > 0.0
        ]
        if not rel_ranges:
            return tick_half_bps
        emp_half_bps = (
            0.5 * float(statistics.median(rel_ranges)) / math.sqrt(_bars_per_day(causal_bars[0]))
        )
        return max(tick_half_bps, emp_half_bps)

    @staticmethod
    def _estimate_kyle_impact_y(
        causal_bars: list[Bar],
        daily_sigma: float,
        adv_20_shares: float,
        tick_half_bps: float,
    ) -> float:
        if len(causal_bars) < 3 or daily_sigma <= 0.0 or adv_20_shares <= 0.0:
            return max(tick_half_bps * 1e-4, 1.0)
        kyle_ratios: list[float] = []
        for idx in range(1, len(causal_bars)):
            prev_c = float(causal_bars[idx - 1].close)
            if prev_c <= 0.0:
                continue
            abs_ret = abs(float(causal_bars[idx].close) / prev_c - 1.0)
            curr_v = max(1.0, float(causal_bars[idx].volume))
            denom = daily_sigma * math.sqrt(curr_v / adv_20_shares)
            if abs_ret > 0.0 and denom > 1e-12:
                kyle_ratios.append(abs_ret / denom)
        base_y = float(statistics.median(kyle_ratios)) if kyle_ratios else 1.0
        return max(tick_half_bps * 1e-4, base_y)

    @staticmethod
    def _resolve_effective_ref_px(causal_bars: list[Bar], ref_px: float | None) -> float:
        if ref_px is not None:
            val = float(ref_px)
            if not math.isfinite(val) or val <= 0.0:
                raise InsufficientMicrostructureDataError(
                    f"Microstructure ref_px must be finite and > 0, got {ref_px!r}"
                )
            return val
        for b in reversed(causal_bars):
            close_val = float(b.close)
            if math.isfinite(close_val) and close_val > 0.0:
                return close_val
        raise InsufficientMicrostructureDataError(
            "Cannot derive positive reference price from causal bars (fail-closed)"
        )

    @classmethod
    def estimate_market_impact(
        cls,
        primary_bars: Sequence[Bar],
        *,
        bars_1d: Sequence[Bar] | None = None,
        cutoff_ts_ns: int | None = None,
        ref_px: float | None = None,
        daily_atr_14: Decimal | None = None,
    ) -> MicrostructureImpactEstimate:
        """Fail-closed: derives `ref_px` from `causal_bars[-1].close` if omitted; raises on missing price/volume."""
        causal_bars = _filter_sort_bars(primary_bars, cutoff_ts_ns)
        eff_ref = cls._resolve_effective_ref_px(causal_bars, ref_px)
        adv_20_shares = cls._estimate_adv_20_shares(causal_bars, bars_1d, cutoff_ts_ns)
        tick_sz = float(rule_612_tick_size(Decimal(f"{max(eff_ref, 0.0):.6f}")))
        tick_half_bps = (tick_sz / (2.0 * max(eff_ref, tick_sz))) * 10_000.0
        daily_sigma = cls._estimate_daily_sigma(causal_bars, eff_ref, tick_sz, daily_atr_14)
        half_spread_bps = cls._estimate_half_spread_bps(causal_bars, tick_half_bps)
        impact_y = cls._estimate_kyle_impact_y(
            causal_bars, daily_sigma, adv_20_shares, tick_half_bps
        )
        return MicrostructureImpactEstimate(
            half_spread_bps=round(float(half_spread_bps), 4),
            impact_coefficient_y=round(float(impact_y), 4),
            adv_20_shares=round(float(adv_20_shares), 2),
            daily_sigma=round(float(daily_sigma), 6),
        )
