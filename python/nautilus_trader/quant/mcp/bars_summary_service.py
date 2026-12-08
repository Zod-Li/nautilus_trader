"""DataInfra bar loading, 15m/1m alignment, and empirical summary service."""

from __future__ import annotations

import logging
import math
import statistics
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal

from quant_kernel.contracts import rolling_atr

from nautilus_trader.adapters.datainfra import DataInfraCatalog
from nautilus_trader.model import Bar
from nautilus_trader.model import Equity
from nautilus_trader.quant.contracts.models import TriggerPolicy
from nautilus_trader.quant.mcp.mcp_models import BacktestBarsRequest
from nautilus_trader.quant.mcp.mcp_models import BarsSummaryRequest
from nautilus_trader.quant.mcp.mcp_models import BarsSummaryResponse
from nautilus_trader.quant.mcp.mcp_models import DailyAtrRequest
from nautilus_trader.quant.mcp.mcp_models import McpServerConfig
from nautilus_trader.quant.mcp.mcp_models import SymbolBarsQuery
from nautilus_trader.quant.mcp.mcp_models import SymbolBarsSummary
from nautilus_trader.quant.nodes.backtest_runner import BARS_PER_TRADING_YEAR
from nautilus_trader.quant.nodes.backtest_runner import _bar_step_ns
from nautilus_trader.quant.nodes.backtest_runner import _sort_bars_deterministic


logger = logging.getLogger(__name__)

_BARS_PER_DAY_MAP: dict[str, float] = {"1m": 390.0, "5m": 78.0, "15m": 26.0, "30m": 13.0, "1h": 6.5, "1d": 1.0}
_DEFAULT_STEP_NS: int = 900_000_000_000


def parse_date_to_ns(date_str: str | None, *, end_of_day: bool = False) -> int | None:
    """Parse an ISO date string into UTC epoch nanoseconds."""
    text = str(date_str or "").strip()
    if not text:
        return None
    parsed = date.fromisoformat(text[:10])
    hour, minute, second = (23, 59, 59) if end_of_day else (0, 0, 0)
    return int(datetime(parsed.year, parsed.month, parsed.day, hour, minute, second, tzinfo=UTC).timestamp() * 1_000_000_000)


def is_daily_bar(bar: Bar) -> bool:
    """Return True when `bar` represents a 1-day bar."""
    if _bar_step_ns(bar) == 86_400_000_000_000:
        return True
    bt = str(getattr(bar, "bar_type", "")).upper()
    return "1-DAY" in bt or "-DAY-" in bt or bt == "1D" or bt.endswith("-1D") or "-1D-" in bt


def is_minute_bar(bar: Bar) -> bool:
    """Return True when `bar` represents a 1-minute bar."""
    if _bar_step_ns(bar) == 60_000_000_000:
        return True
    bt = str(getattr(bar, "bar_type", "")).upper()
    return "1-MINUTE" in bt or "-1M-" in bt or bt.endswith("-1M")


def _sample_quantile(sorted_vals: Sequence[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    idx_q = int(round(max(0.0, min(1.0, q)) * (len(sorted_vals) - 1)))
    return float(sorted_vals[idx_q])


def _true_ranges(highs: Sequence[float], lows: Sequence[float], closes: Sequence[float]) -> list[float]:
    trs: list[float] = []
    for idx, (h, lo) in enumerate(zip(highs, lows, strict=True)):
        if idx > 0:
            prev_c = closes[idx - 1]
            trs.append(max(h - lo, abs(h - prev_c), abs(lo - prev_c)))
        else:
            trs.append(max(0.0, h - lo))
    return trs


def _returns_and_rel_ranges(highs: Sequence[float], lows: Sequence[float], closes: Sequence[float]) -> tuple[list[float], list[float]]:
    returns: list[float] = []
    rel_ranges_bps: list[float] = []
    for idx, (h, lo, c) in enumerate(zip(highs, lows, closes, strict=True)):
        if c > 0.0:
            rel_ranges_bps.append(((h - lo) / c) * 10_000.0)
        if idx > 0 and closes[idx - 1] > 0.0:
            returns.append((c - closes[idx - 1]) / closes[idx - 1])
    return returns, rel_ranges_bps


def _compute_autocorr_lag1(returns: Sequence[float]) -> float:
    if len(returns) < 3:
        return 0.0
    mean_ret = statistics.mean(returns)
    cov_lag1 = sum((returns[i] - mean_ret) * (returns[i - 1] - mean_ret) for i in range(1, len(returns)))
    var_ret = sum((r - mean_ret) ** 2 for r in returns)
    return (cov_lag1 / var_ret) if var_ret > 1e-12 else 0.0


def _compute_empirical_half_life(returns: Sequence[float], n_bars: int, autocorr_lag1: float) -> int:
    run_lengths: list[float] = []
    cur_run, prev_sign = 0, 0
    for r_val in returns:
        sign = 1 if r_val >= 0.0 else -1
        if sign == prev_sign or prev_sign == 0:
            cur_run += 1
        else:
            run_lengths.append(float(cur_run))
            cur_run = 1
        prev_sign = sign
    if cur_run > 0:
        run_lengths.append(float(cur_run))
    sorted_runs = sorted(run_lengths) if run_lengths else [5.0]
    q75_run_bars = int(round(_sample_quantile(sorted_runs, 0.75)))
    max_half_life = max(5, n_bars // 5)
    ar_hl = (-math.log(2.0) / math.log(abs(autocorr_lag1))) if (0.0 < abs(autocorr_lag1) < 1.0) else float(q75_run_bars)
    return max(5, min(max_half_life, int(round(max(float(q75_run_bars), ar_hl)))))


def _compute_swing_excursions(
    highs: Sequence[float],
    lows: Sequence[float],
    closes: Sequence[float],
    half_life_bars: int,
    atr_denom: float,
) -> tuple[dict[str, float], dict[str, float]]:
    mfe_atrs: list[float] = []
    mae_atrs: list[float] = []
    for idx in range(len(closes) - 1):
        end_idx = min(len(closes), idx + 1 + half_life_bars)
        entry_c = closes[idx]
        mfe_atrs.append(max(0.0, (max(highs[idx + 1 : end_idx]) - entry_c) / atr_denom))
        mae_atrs.append(max(0.0, (entry_c - min(lows[idx + 1 : end_idx])) / atr_denom))
    s_mfe, s_mae = sorted(mfe_atrs), sorted(mae_atrs)
    mfe_q = {k: round(_sample_quantile(s_mfe, q), 4) for k, q in (("p50", 0.50), ("p75", 0.75), ("p90", 0.90))}
    mae_q = {k: round(_sample_quantile(s_mae, q), 4) for k, q in (("p50", 0.50), ("p75", 0.75), ("p80", 0.80), ("p90", 0.90), ("p95", 0.95))}
    return mfe_q, mae_q


def _compute_variance_ratio_5d(closes: Sequence[float], returns: Sequence[float]) -> float:
    ret_5bar = [(closes[i] - closes[i - 5]) / closes[i - 5] for i in range(5, len(closes)) if closes[i - 5] > 0.0]
    if len(ret_5bar) < 2 or len(returns) < 2:
        return 1.0
    var_1 = statistics.variance(returns)
    return round(statistics.variance(ret_5bar) / (5.0 * var_1), 6) if var_1 > 1e-12 else 1.0


def _bars_ohlcv(bars: Sequence[Bar]) -> tuple[list[float], list[float], list[float], list[float]]:
    closes: list[float] = []
    highs: list[float] = []
    lows: list[float] = []
    volumes: list[float] = []
    for b in bars:
        closes.append(float(b.close))
        highs.append(float(b.high))
        lows.append(float(b.low))
        volumes.append(float(b.volume))
    return closes, highs, lows, volumes


def _build_quantile_dicts(returns: Sequence[float], sorted_tr: Sequence[float]) -> tuple[dict[str, float], dict[str, float], dict[str, float]]:
    s_ret = sorted(returns)
    s_abs = sorted(abs(r) for r in returns)
    atr_q = {k: round(_sample_quantile(sorted_tr, q), 4) for k, q in (("p50", 0.50), ("p80", 0.80), ("p95", 0.95))}
    ret_q = {k: round(_sample_quantile(s_ret, q), 6) for k, q in (("p10", 0.10), ("p25", 0.25), ("p50", 0.50), ("p75", 0.75), ("p90", 0.90))}
    abs_q = {k: round(_sample_quantile(s_abs, q), 6) for k, q in (("p50", 0.50), ("p75", 0.75), ("p90", 0.90), ("p95", 0.95))}
    return atr_q, ret_q, abs_q


def _compute_daily_atr_stats(bars_1d: Sequence[Bar]) -> tuple[float | None, dict[str, float] | None]:
    filtered = sorted((b for b in bars_1d if is_daily_bar(b)), key=lambda b: int(b.ts_init))
    if len(filtered) < 2:
        return None, None
    d_highs = [float(b.high) for b in filtered]
    d_lows = [float(b.low) for b in filtered]
    d_closes = [float(b.close) for b in filtered]
    d_atr = rolling_atr(d_highs, d_lows, d_closes, min(14, len(d_closes)))
    atr_val = round(d_atr, 6) if (d_atr > 0.0 and math.isfinite(d_atr)) else None
    sorted_tr = sorted(_true_ranges(d_highs, d_lows, d_closes))
    q_dict = {k: round(_sample_quantile(sorted_tr, q), 4) for k, q in (("p50", 0.50), ("p80", 0.80), ("p95", 0.95))}
    return atr_val, q_dict


class DataInfraBarsSummaryService:
    """DataInfra K-line loading, 15m/1m interval alignment, and empirical summary service."""

    def __init__(
        self,
        config: McpServerConfig,
        *,
        bar_provider: Callable[[str, str, int], Sequence[Bar]] | None = None,
        equity_provider: Callable[[str], Equity] | None = None,
    ) -> None:
        self._datainfra_config = config.datainfra_config
        self._venue_name = str(config.venue_name or "ALPACA").strip().upper()
        self._bar_provider = bar_provider
        self._equity_provider = equity_provider

    def summarize_bars(self, request: BarsSummaryRequest) -> BarsSummaryResponse:
        """Compute volatility, ATR quantiles, half-life, and liquidity summaries across symbols."""
        if not request.symbols:
            raise ValueError("symbols must be a non-empty list")
        if int(request.lookback_days) <= 0:
            raise ValueError(f"lookback_days must be > 0, got {request.lookback_days}")
        summaries: dict[str, SymbolBarsSummary] = {}
        for raw_sym in request.symbols:
            sym = str(raw_sym).strip().upper()
            if sym:
                summaries[sym] = self._summarize_single_symbol(sym, request)
        return BarsSummaryResponse(lookback_days=int(request.lookback_days), bar_timeframe=request.bar_timeframe, summaries=summaries)

    def _summarize_single_symbol(self, sym: str, request: BarsSummaryRequest) -> SymbolBarsSummary:
        bars = self.load_bars_for_symbol(SymbolBarsQuery(symbol=sym, bar_timeframe=request.bar_timeframe, lookback_days=int(request.lookback_days)))
        if not bars:
            return SymbolBarsSummary(symbol=sym, status="NO_DATA", bar_count=0)
        sorted_bars = sorted(bars, key=lambda b: b.ts_init)
        closes, highs, lows, volumes = _bars_ohlcv(sorted_bars)
        returns, rel_ranges = _returns_and_rel_ranges(highs, lows, closes)
        sorted_tr = sorted(_true_ranges(highs, lows, closes))
        atr_q, ret_q, abs_q = _build_quantile_dicts(returns, sorted_tr)
        cur_atr = rolling_atr(highs, lows, closes, min(14, len(sorted_bars)))
        autocorr = _compute_autocorr_lag1(returns)
        half_life_bars = _compute_empirical_half_life(returns, len(sorted_bars), autocorr)
        mfe_q, mae_q = _compute_swing_excursions(highs, lows, closes, half_life_bars, max(cur_atr, atr_q["p50"], 1e-6))
        tf_norm = str(request.bar_timeframe or "15m").strip().lower()
        daily_atr_val, daily_atr_q = self._resolve_summary_daily_atr(sym, tf_norm, int(request.lookback_days), cur_atr, atr_q)
        ar_hl = (-math.log(2.0) / math.log(abs(autocorr))) if (0.0 < abs(autocorr) < 1.0) else float(half_life_bars)
        median_vol, last_close = (statistics.median(volumes) if volumes else 0.0), closes[-1]
        return SymbolBarsSummary(
            symbol=sym, status="OK", bar_count=len(sorted_bars), bar_timeframe=request.bar_timeframe,
            last_close=round(last_close, 4), window_min_low=round(min(lows), 4), window_max_high=round(max(highs), 4),
            return_volatility=round(statistics.stdev(returns) if len(returns) >= 2 else 0.0, 6), current_atr=round(cur_atr, 4),
            daily_atr_14=daily_atr_val, daily_atr_quantiles=daily_atr_q, atr_quantiles=atr_q,
            return_quantiles=ret_q, abs_return_quantiles=abs_q,
            return_autocorr_lag1=round(autocorr, 6), ou_half_life_days=round(max(0.05, ar_hl / _BARS_PER_DAY_MAP.get(tf_norm, 26.0)), 4),
            variance_ratio_5d=_compute_variance_ratio_5d(closes, returns), empirical_half_life_bars=int(half_life_bars),
            swing_mfe_atr_quantiles=mfe_q, swing_mae_atr_quantiles=mae_q,
            estimated_spread_bps=round(_sample_quantile(sorted(rel_ranges), 0.05) if rel_ranges else 0.0, 4),
            median_bar_volume=round(median_vol, 2), median_dollar_volume_usd=round(median_vol * last_close, 2),
            first_ts_init_ns=int(sorted_bars[0].ts_init), last_ts_init_ns=int(sorted_bars[-1].ts_init),
        )

    def _resolve_summary_daily_atr(self, sym: str, tf_norm: str, lookback_days: int, cur_atr: float, atr_q: Mapping[str, float]) -> tuple[float | None, dict[str, float] | None]:
        if tf_norm == "1d":
            val = round(cur_atr, 6) if (cur_atr > 0.0 and math.isfinite(cur_atr)) else None
            return val, dict(atr_q)
        try:
            raw_1d = self.load_bars_for_symbol(SymbolBarsQuery(symbol=sym, bar_timeframe="1d", lookback_days=max(30, lookback_days)))
        except KeyError:
            if self._bar_provider is None:
                raise
            raw_1d = ()
        return _compute_daily_atr_stats(raw_1d)

    def load_bars_for_symbol(self, query: SymbolBarsQuery) -> tuple[Bar, ...]:
        """Load sorted historical bars from injected `bar_provider` or ClickHouse `DataInfraCatalog`."""
        if self._bar_provider is not None:
            bars = list(self._bar_provider(query.symbol, query.bar_timeframe, query.lookback_days))
            if query.start_ns is not None:
                bars = [b for b in bars if int(b.ts_init) >= int(query.start_ns)]
            if query.end_ns is not None:
                bars = [b for b in bars if int(b.ts_init) <= int(query.end_ns)]
            return tuple(sorted(bars, key=lambda b: b.ts_init))
        if self._datainfra_config is None:
            raise ValueError("Either DataInfraConfig or bar_provider must be configured on NautilusMcpServer")
        return self._query_catalog_bars(query)

    def _query_catalog_bars(self, query: SymbolBarsQuery) -> tuple[Bar, ...]:
        eff_start = query.start_ns
        if eff_start is None and query.end_ns is not None and query.lookback_days > 0:
            cal_days = max(int(query.lookback_days) * 2, int(query.lookback_days) + 30)
            eff_start = int(query.end_ns) - cal_days * 86_400_000_000_000
        catalog = DataInfraCatalog(self._datainfra_config)
        try:
            catalog.register_equity(query.symbol, venue=self._venue_name, lot_size=1)
            bars = sorted(catalog.query_bars([query.symbol], start_ts_ns=eff_start, end_ts_ns=query.end_ns, timeframe=query.bar_timeframe, adjustment="adjusted", market_session="REG", venue=self._venue_name), key=lambda b: b.ts_init)
        finally:
            del catalog
        if query.start_ns is None and query.lookback_days > 0:
            tf_norm = str(query.bar_timeframe or "15m").strip().lower()
            bpd = int(math.ceil(BARS_PER_TRADING_YEAR.get(tf_norm, 252.0 * 26.0) / 252.0))
            max_bars = max(120, int(query.lookback_days) * max(1, bpd))
            if len(bars) > max_bars:
                bars = bars[-max_bars:]
        return tuple(bars)

    def resolve_bars_and_equities(self, request: BacktestBarsRequest) -> tuple[tuple[Bar, ...], tuple[Equity, ...] | None]:
        """Resolve primary bars, optional 1m execution bars, and equity instruments."""
        start_ns = parse_date_to_ns(request.start_date, end_of_day=False)
        end_ns = parse_date_to_ns(request.end_date, end_of_day=True)
        sym = request.strategy_config.instrument_id.split(".", 1)[0].strip().upper()
        primary = self.load_bars_for_symbol(SymbolBarsQuery(symbol=sym, bar_timeframe=request.strategy_config.bar_timeframe, lookback_days=int(request.lookback_days), start_ns=start_ns, end_ns=end_ns))
        dedup: dict[tuple[str, int], Bar] = {(str(b.bar_type), int(b.ts_init)): b for b in primary}
        self._merge_execution_1m_bars(sym, request, primary, dedup)
        all_bars = tuple(_sort_bars_deterministic(list(dedup.values())))
        equities = self._resolve_equities(sym)
        return all_bars, (equities if equities else None)

    @staticmethod
    def _compute_1m_window(request: BacktestBarsRequest, primary: Sequence[Bar]) -> tuple[int | None, int | None, int, int, int]:
        start_ns = parse_date_to_ns(request.start_date, end_of_day=False)
        end_ns = parse_date_to_ns(request.end_date, end_of_day=True)
        if not primary:
            return start_ns, end_ns, _DEFAULT_STEP_NS, 0, 0
        raw_step = max(_bar_step_ns(b) for b in primary)
        step_ns = raw_step if raw_step > 0 else _DEFAULT_STEP_NS
        min_p = min(int(b.ts_init) for b in primary)
        max_p = max(int(b.ts_init) for b in primary)
        ex_start = start_ns if start_ns is not None else max(0, min_p - step_ns)
        ex_end = end_ns if end_ns is not None else (max_p + step_ns)
        return ex_start, ex_end, step_ns, min_p, max_p

    @staticmethod
    def _covers_primary_range(minute_bars: Sequence[Bar], step_ns: int, min_p: int, max_p: int) -> tuple[bool, int, int]:
        min_1m = min(int(b.ts_init) for b in minute_bars)
        max_1m = max(int(b.ts_init) for b in minute_bars)
        return (min_1m <= min_p + step_ns and max_1m >= max_p - step_ns), min_1m, max_1m

    def _merge_execution_1m_bars(
        self,
        sym: str,
        request: BacktestBarsRequest,
        primary: Sequence[Bar],
        dedup: dict[tuple[str, int], Bar],
    ) -> None:
        tf_norm = str(request.strategy_config.bar_timeframe or "15m").strip().lower()
        needs_1m = request.execution_spec is not None and request.execution_spec.trigger_policy in (TriggerPolicy.HYBRID_15M_1M_BREAKOUT, TriggerPolicy.INTRADAY_AVWAP_PULLBACK)
        if tf_norm == "1m" or not needs_1m:
            return
        ex_start, ex_end, step_ns, min_p, max_p = self._compute_1m_window(request, primary)
        minute_bars = self._load_minute_bars_safe(sym, int(request.lookback_days), ex_start, ex_end)
        if not minute_bars:
            return
        covers, min_1m, max_1m = self._covers_primary_range(minute_bars, step_ns, min_p, max_p)
        if not primary or covers:
            for b in minute_bars:
                dedup[(str(b.bar_type), int(b.ts_init))] = b
        else:
            logger.warning("Skipping partial 1m execution bars for %s: 1m range [%s, %s] does not cover %s range [%s, %s] (step_ns=%s)", sym, min_1m, max_1m, request.strategy_config.bar_timeframe, min_p, max_p, step_ns)

    def _load_minute_bars_safe(self, sym: str, lookback_days: int, start_ns: int | None, end_ns: int | None) -> list[Bar]:
        try:
            exec_bars = self.load_bars_for_symbol(SymbolBarsQuery(symbol=sym, bar_timeframe="1m", lookback_days=lookback_days, start_ns=start_ns, end_ns=end_ns))
        except KeyError:
            if self._bar_provider is None:
                raise
            return []
        return [b for b in exec_bars if is_minute_bar(b)]

    def _resolve_equities(self, sym: str) -> tuple[Equity, ...]:
        if self._equity_provider is not None:
            return (self._equity_provider(sym),)
        if self._datainfra_config is None:
            return ()
        catalog = DataInfraCatalog(self._datainfra_config)
        try:
            return (catalog.register_equity(sym, venue=self._venue_name, lot_size=1),)
        finally:
            del catalog

    def resolve_daily_atr_14(self, request: DailyAtrRequest) -> Decimal | None:
        """Resolve 1-day ATR-14 from explicit item/envelope inputs or 1d historical bars."""
        for src in (request.raw_item, request.raw_envelope):
            if isinstance(src, Mapping) and src.get("daily_atr_14") is not None and str(src["daily_atr_14"]).strip():
                atr_dec = Decimal(str(src["daily_atr_14"]))
                if atr_dec > Decimal(0):
                    return atr_dec
        if self._bar_provider is None and self._datainfra_config is None:
            return None
        try:
            daily_bars = self.load_bars_for_symbol(SymbolBarsQuery(symbol=request.symbol, bar_timeframe="1d", lookback_days=max(30, int(request.lookback_days)), end_ns=request.end_ns))
        except Exception as exc:
            logger.debug("Unable to load 1d bars for daily_atr_14 (%s): %s", request.symbol, exc)
            return None
        atr_val, _ = _compute_daily_atr_stats(daily_bars)
        return Decimal(f"{atr_val:.6f}") if atr_val is not None else None
