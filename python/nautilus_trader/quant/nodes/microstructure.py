"""Causal market microstructure & daily ATR-14 estimator (`W1-07` Slice 7B target)."""

from __future__ import annotations

from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from collections.abc import Sequence
    from decimal import Decimal

    from nautilus_trader.model import Bar


class CausalMarketMicrostructureEstimator:
    """Computes strictly causal `daily_atr_14` and empirical `MarketImpactSpec`."""

    @classmethod
    def compute_daily_atr_14(
        cls,
        primary_bars: Sequence[Bar],
        *,
        bars_1d: Sequence[Bar] | None = None,
        cutoff_ts_ns: int | None = None,
    ) -> Decimal | None:
        """Compute `ATR_14` strictly from `1d` bars or NY-session `1d` aggregates."""
        raise NotImplementedError(
            "CONTRACT_STUB: CausalMarketMicrostructureEstimator.compute_daily_atr_14"
        )

    @classmethod
    def estimate_market_impact(
        cls,
        primary_bars: Sequence[Bar],
        *,
        bars_1d: Sequence[Bar] | None = None,
        cutoff_ts_ns: int | None = None,
        ref_px: float = 100.0,
        daily_atr_14: Decimal | None = None,
    ) -> dict[str, float]:
        """Estimate empirical `(half_spread_bps, impact_coefficient_y, adv_20_shares, daily_sigma)`."""
        raise NotImplementedError(
            "CONTRACT_STUB: CausalMarketMicrostructureEstimator.estimate_market_impact"
        )
