"""
Pre-audited TrendMomentumStrategy and TrendMomentumConfig for Nautilus v2.

Computes fast/slow slope differentials and volatility-standardized momentum scores,
evaluates their rolling empirical rank quantiles over `lookback_window`, and routes
entry signals through `BaseArchetypeStrategy` (`ExecutionSpec` + `PreTradeRiskGate` +
`COLLARED_TWAP` / `DIRECT_COLLARED_LIMIT` + `daily_atr_14` Chandelier ratchet).
"""

from __future__ import annotations

from decimal import Decimal
from typing import List

from quant_kernel.contracts import empirical_rank_quantile
from quant_kernel.contracts import quantile_to_float
from quant_kernel.contracts import rolling_linear_slope
from quant_kernel.contracts import rolling_mean
from quant_kernel.contracts import rolling_std

from nautilus_trader.model import Bar
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig
from nautilus_trader.quant.strategies.entry_models import EntrySignalRequest


def _causal_rank_quantile(values: List[float], current: float) -> float:
    window = values[:-1] if len(values) >= 2 else values
    return empirical_rank_quantile(window, current)


class TrendMomentumConfig(BaseArchetypeStrategyConfig):
    """Configuration for `TrendMomentumStrategy`."""

    ARCHETYPE_ID = StrategyArchetypeId.TREND_MOMENTUM


class TrendMomentumStrategy(BaseArchetypeStrategy):
    """
    Empirical-distribution-driven Trend Momentum strategy (`TREND_MOMENTUM`).

    Signal construction (Zero Magic Numbers / Red Line R9 compliant):
    1. Rolling fast slope (`fast_window`) vs rolling slow slope (`slow_window`),
       standardized by rolling bar return volatility (`slow_window`) or `daily_atr_14`.
    2. Volatility-standardized momentum score:
       `mom_z = ((fast_mean - slow_mean) + (fast_slope - slow_slope)) / scale`.
    3. Rolling empirical quantile rank `q_mom = empirical_rank_quantile(mom_history[-lookback_window:], mom_z)`.
    4. Initial stop and `1m` Chandelier ratchet anchored strictly to `daily_atr_14`.
    """

    def __init__(self, config: TrendMomentumConfig) -> None:
        super().__init__(config)
        self._momentum_scores: List[float] = []
        self._slope_diffs: List[float] = []

    @property
    def momentum_scores(self) -> List[float]:
        return list(self._momentum_scores)

    def reset_rolling_windows(self) -> None:
        super().reset_rolling_windows()
        self._momentum_scores.clear()
        self._slope_diffs.clear()

    def _update_momentum_buffers(self) -> tuple[float, float, float, float] | None:
        cfg = self._archetype_config
        if len(self._closes) < cfg.slow_window:
            return None
        fast_slice = self._closes[-cfg.fast_window :]
        slow_slice = self._closes[-cfg.slow_window :]
        slope_diff = rolling_linear_slope(fast_slice) - rolling_linear_slope(slow_slice)
        fast_slope = rolling_linear_slope(fast_slice)
        daily_atr = self._resolve_daily_atr_14(self._closes[-1])
        scale = max(rolling_std(slow_slice), daily_atr)
        if scale <= 0.0:
            return None
        mom_score = ((rolling_mean(fast_slice) - rolling_mean(slow_slice)) + slope_diff * float(cfg.fast_window)) / scale
        self._momentum_scores.append(mom_score)
        self._slope_diffs.append(slope_diff)
        max_keep = max(cfg.lookback_window * 3, 120)
        if len(self._momentum_scores) > max_keep:
            del self._momentum_scores[:-max_keep]
            del self._slope_diffs[:-max_keep]
        return mom_score, slope_diff, fast_slope, daily_atr

    def _is_momentum_entry_signal(
        self,
        side: PlanSide,
        mom_score: float,
        slope_diff: float,
        fast_slope: float,
    ) -> bool:
        if side not in (PlanSide.LONG, PlanSide.SHORT):
            return False
        cfg = self._archetype_config
        history_len = min(len(self._momentum_scores), cfg.lookback_window)
        mom_q = _causal_rank_quantile(self._momentum_scores[-history_len:], mom_score)
        slope_q = _causal_rank_quantile(self._slope_diffs[-history_len:], slope_diff)
        entry_q = quantile_to_float(cfg.entry_quantile_threshold)
        exit_q = quantile_to_float(cfg.exit_quantile_threshold)
        eff_mom_q, eff_slope_q, sign = (
            (mom_q, slope_q, 1.0)
            if side == PlanSide.LONG
            else (1.0 - mom_q, 1.0 - slope_q, -1.0)
        )
        return all(
            (
                eff_mom_q >= entry_q,
                eff_slope_q >= exit_q,
                (sign * slope_diff) > 0.0,
                (sign * fast_slope) >= 0.0,
                (sign * mom_score) > 0.0,
            )
        )

    def _emit_entry_signal(self, bar: Bar, daily_atr: float) -> None:
        cfg = self._archetype_config
        is_long = cfg.plan_side == PlanSide.LONG
        close_px = self._closes[-1]
        peak_px = self._highs[-1] if is_long else self._lows[-1]
        atr_mult = quantile_to_float(cfg.atr_stop_multiplier)
        raw_stop = close_px - (atr_mult * daily_atr) if is_long else close_px + (atr_mult * daily_atr)
        stop_px = self._resolve_entry_stop_price(close_px, raw_stop)
        req = EntrySignalRequest(
            order_side=OrderSide.BUY if is_long else OrderSide.SELL,
            bar=bar,
            reference_price=close_px,
            stop_loss_price=stop_px,
            peak_favorable_price=peak_px,
            tags=("TREND_MOMENTUM_LONG_ENTRY" if is_long else "TREND_MOMENTUM_SHORT_ENTRY",),
            tod_volume_quantile=self._last_tod_volume_quantile,
        )
        self.dispatch_entry_signal(req)

    def evaluate_primary_bar(self, bar: Bar) -> None:
        if (metrics := self._update_momentum_buffers()) is None or self._in_warmup:
            return
        mom_score, slope_diff, fast_slope, daily_atr = metrics
        cfg = self._archetype_config
        if min(len(self._momentum_scores), cfg.lookback_window) < cfg.slow_window:
            return
        if (
            self.open_position_signed_qty() != Decimal(0)
            or self._exit_only_mode
            or len(self._closes) < cfg.lookback_window
            or self._has_inflight_or_open_entry_order()
            or daily_atr <= 0.0
        ):
            return
        if self._is_momentum_entry_signal(cfg.plan_side, mom_score, slope_diff, fast_slope):
            self._emit_entry_signal(bar, daily_atr)
