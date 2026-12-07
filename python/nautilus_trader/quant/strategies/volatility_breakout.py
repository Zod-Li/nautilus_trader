"""
Pre-audited VolatilityBreakoutStrategy and VolatilityBreakoutConfig for Nautilus v2.

Computes rolling price channel quantiles, rolling volume expansion empirical quantiles,
and `daily_atr_14`-anchored protective stops, routing entry signals through
`BaseArchetypeStrategy` (`ExecutionSpec` + `PreTradeRiskGate` + `COLLARED_TWAP` / `DIRECT_COLLARED_LIMIT`).
"""

from __future__ import annotations

from decimal import Decimal
from typing import List

from quant_kernel.contracts import empirical_quantile_value
from quant_kernel.contracts import empirical_rank_quantile
from quant_kernel.contracts import quantile_to_float
from quant_kernel.contracts import rolling_mean

from nautilus_trader.model import Bar
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig
from nautilus_trader.quant.strategies.entry_models import EntrySignalRequest


class VolatilityBreakoutConfig(BaseArchetypeStrategyConfig):
    """Configuration for `VolatilityBreakoutStrategy`."""

    ARCHETYPE_ID = StrategyArchetypeId.VOLATILITY_BREAKOUT


class VolatilityBreakoutStrategy(BaseArchetypeStrategy):
    """
    Empirical-distribution-driven Volatility Breakout strategy (`VOLATILITY_BREAKOUT`).

    Signal construction (Zero Magic Numbers / Red Line R9 compliant):
    1. Rolling channel breakout quantile `q_price` of current close against trailing
       `lookback_window` closes (`empirical_rank_quantile` & `empirical_quantile_value`).
    2. Rolling volume expansion ratio `vol_ratio = volume[-1] / rolling_mean(volume[-slow_window:])`,
       ranked as an empirical quantile `q_vol` over the trailing `lookback_window` volume ratios.
    3. Initial stop and `1m` Chandelier ratchet anchored strictly to `daily_atr_14`.
    """

    def __init__(self, config: VolatilityBreakoutConfig) -> None:
        super().__init__(config)
        self._vol_ratios: List[float] = []

    @property
    def volume_expansion_ratios(self) -> List[float]:
        return list(self._vol_ratios)

    def reset_rolling_windows(self) -> None:
        super().reset_rolling_windows()
        self._vol_ratios.clear()

    def _update_volume_ratio_buffer(self) -> float:
        cfg = self._archetype_config
        mean_vol = rolling_mean(self._volumes[-cfg.slow_window :])
        vol_ratio = self._volumes[-1] / mean_vol if mean_vol > 0.0 else 1.0
        self._vol_ratios.append(vol_ratio)
        max_keep = max(cfg.lookback_window * 3, 120)
        if len(self._vol_ratios) > max_keep:
            del self._vol_ratios[:-max_keep]
        return vol_ratio

    def _is_breakout_entry_signal(self, side: PlanSide, close_px: float, vol_ratio: float) -> bool:
        cfg = self._archetype_config
        close_window = self._closes[-min(len(self._closes), cfg.lookback_window) :]
        vol_w = self._vol_ratios[-min(len(self._vol_ratios), cfg.lookback_window) :]
        causal_closes = close_window[:-1] if len(close_window) >= 2 else close_window
        causal_vols = vol_w[:-1] if len(vol_w) >= 2 else vol_w
        price_q = empirical_rank_quantile(causal_closes, close_px)
        vol_q = empirical_rank_quantile(causal_vols, vol_ratio)
        entry_q = quantile_to_float(cfg.entry_quantile_threshold)
        exit_q = quantile_to_float(cfg.exit_quantile_threshold)
        ref_closes = close_window[:-1] or close_window
        if side == PlanSide.LONG:
            return (price_q >= entry_q or close_px >= empirical_quantile_value(ref_closes, entry_q)) and vol_q >= exit_q
        if side == PlanSide.SHORT:
            return ((1.0 - price_q) >= entry_q or close_px <= empirical_quantile_value(ref_closes, 1.0 - entry_q)) and vol_q >= exit_q
        return False

    def _emit_entry_signal(self, bar: Bar, close_px: float, daily_atr: float) -> None:
        cfg = self._archetype_config
        is_long = cfg.plan_side == PlanSide.LONG
        atr_mult = quantile_to_float(cfg.atr_stop_multiplier)
        raw_stop = close_px - (atr_mult * daily_atr) if is_long else close_px + (atr_mult * daily_atr)
        stop_px = self._resolve_entry_stop_price(close_px, raw_stop)
        req = EntrySignalRequest(
            order_side=OrderSide.BUY if is_long else OrderSide.SELL,
            bar=bar,
            reference_price=close_px,
            stop_loss_price=stop_px,
            tags=("VOLATILITY_BREAKOUT_LONG_ENTRY" if is_long else "VOLATILITY_BREAKOUT_SHORT_ENTRY",),
            tod_volume_quantile=self._last_tod_volume_quantile,
        )
        self.dispatch_entry_signal(req)

    def evaluate_primary_bar(self, bar: Bar) -> None:
        n = len(self._closes)
        cfg = self._archetype_config
        if n < cfg.slow_window:
            return
        vol_ratio = self._update_volume_ratio_buffer()
        if self._in_warmup or self.open_position_signed_qty() != Decimal(0):
            return
        close_px = self._closes[-1]
        daily_atr = self._resolve_daily_atr_14(close_px)
        if (
            daily_atr <= 0.0
            or self._exit_only_mode
            or n < cfg.lookback_window
            or self._has_inflight_or_open_entry_order()
        ):
            return
        if self._is_breakout_entry_signal(cfg.plan_side, close_px, vol_ratio):
            self._emit_entry_signal(bar, close_px, daily_atr)
