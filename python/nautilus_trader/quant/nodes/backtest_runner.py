"""Backward-compatible public re-export facade for `nautilus_trader.quant.backtest` (`W2-09`)."""

from __future__ import annotations

from importlib import import_module

from nautilus_trader.quant import backtest as _backtest


_BACKTEST_EXPORTS: tuple[str, ...] = tuple(_backtest.__all__)
_COMPAT_SOURCES: dict[str, tuple[str, str]] = {
    "EULER_MASCHERONI": ("nautilus_trader.quant.backtest.bar_utils", "EULER_MASCHERONI"),
    "StressFalsificationSuite": ("nautilus_trader.quant.backtest.stress_falsifier", "StressFalsifier"),
    "_TIMEFRAME_STEP_NS": ("nautilus_trader.quant.backtest.bar_utils", "TIMEFRAME_STEP_NS"),
    "_bar_step_ns": ("nautilus_trader.quant.backtest.bar_utils", "bar_step_ns"),
    "_clone_bar_with_prices": ("nautilus_trader.quant.backtest.bar_utils", "clone_bar_with_prices"),
    "_create_default_equity": ("nautilus_trader.quant.backtest.bar_utils", "create_default_equity"),
    "_extract_dual_track_extremes": ("nautilus_trader.quant.backtest.bar_utils", "extract_dual_track_extremes"),
    "_filter_primary_bars": ("nautilus_trader.quant.backtest.bar_utils", "filter_primary_bars"),
    "_normalize_bars_for_parity": ("nautilus_trader.quant.backtest.bar_utils", "normalize_bars_for_parity"),
    "_normalize_event_ts_ns": ("nautilus_trader.quant.backtest.conditional_swing", "normalize_event_ts_ns"),
    "_ny_date_from_ts_ns": ("nautilus_trader.quant.backtest.bar_utils", "ny_date_from_ts_ns"),
    "_parse_money_float": ("nautilus_trader.quant.backtest.bar_utils", "parse_money_float"),
    "_resolve_trading_date_from_bars": ("nautilus_trader.quant.backtest.bar_utils", "resolve_trading_date_from_bars"),
    "_sort_bars_deterministic": ("nautilus_trader.quant.backtest.bar_utils", "sort_bars_deterministic"),
    "_timeframe_step_ns": ("nautilus_trader.quant.backtest.bar_utils", "timeframe_step_ns"),
}

__all__ = sorted([*_BACKTEST_EXPORTS, *_COMPAT_SOURCES.keys()])


def __getattr__(name: str) -> object:
    if name in _BACKTEST_EXPORTS:
        return getattr(_backtest, name)
    if (spec := _COMPAT_SOURCES.get(name)) is not None:
        return getattr(import_module(spec[0]), spec[1])
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return list(__all__)
