"""Deterministic bar ordering, RTH session close alignment, DSR, and Pareto helpers (`W2-09`)."""

from __future__ import annotations

import json
import math
import os
import statistics
import threading
import urllib.request
import uuid
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Mapping
from typing import Sequence
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from market_data_service.contracts import AlpacaCalendar
from market_data_service.contracts import CalendarServiceUnavailableError

from nautilus_trader.model import Bar
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.quant.backtest.requests import BacktestConfigurationError
from nautilus_trader.quant.backtest.requests import IsomorphicBacktestMetrics
from nautilus_trader.quant.contracts.execution_seams import HeldSessionHydrator
from nautilus_trader.quant.contracts.execution_seams import HeldSessionQuery
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import rule_612_tick_size


EULER_MASCHERONI: float = 0.5772156649015329
_STD_NORMAL = statistics.NormalDist()
_NY_TZ = ZoneInfo("America/New_York")
_NS_PER_SEC: int = 1_000_000_000
_NS_PER_DAY: int = 86_400_000_000_000
_MIN_EPOCH_NS: int = 100_000_000_000_000_000

BARS_PER_TRADING_YEAR: dict[str, float] = {
    "1m": 252.0 * 390.0, "5m": 252.0 * 78.0, "15m": 252.0 * 26.0,
    "1h": 252.0 * 6.5, "4h": 252.0 * 2.0, "1d": 252.0, "1w": 52.0,
}
TIMEFRAME_STEP_NS: dict[str, int] = {
    "1m": 60 * _NS_PER_SEC, "5m": 300 * _NS_PER_SEC, "15m": 900 * _NS_PER_SEC,
    "1h": 3600 * _NS_PER_SEC, "4h": 14400 * _NS_PER_SEC, "1d": _NS_PER_DAY, "1w": 7 * _NS_PER_DAY,
}
_AGG_STEP_MULTIPLIERS: tuple[tuple[str, int], ...] = (
    ("SECOND", _NS_PER_SEC), ("MINUTE", 60 * _NS_PER_SEC), ("HOUR", 3600 * _NS_PER_SEC), ("DAY", _NS_PER_DAY),
)
_RAW_BAR_STR_STEPS: tuple[tuple[str, int], ...] = (
    ("1-MINUTE", 60 * _NS_PER_SEC), ("5-MINUTE", 300 * _NS_PER_SEC), ("15-MINUTE", 900 * _NS_PER_SEC),
    ("1-HOUR", 3600 * _NS_PER_SEC), ("1-DAY", _NS_PER_DAY),
)
_TF_SUFFIX_MULTIPLIERS: dict[str, int] = {"s": _NS_PER_SEC, "m": 60 * _NS_PER_SEC, "h": 3600 * _NS_PER_SEC, "d": _NS_PER_DAY}

_RTH_CALENDAR_LOCK = threading.Lock()
_RTH_CALENDARS_BY_URL: dict[str, AlpacaCalendar] = {}


def _compute_bartlett_deattenuation_factor(horizon_periods: int, l_eff: int) -> float:
    h = max(1, int(horizon_periods))
    if h <= 1:
        return 1.0
    le = max(0, int(l_eff))
    k_max = min(h - 1, le)
    if k_max <= 0:
        return float(h)
    denom_k = float(le + 1)
    attenuated_sum = 1.0 + sum(2.0 * (1.0 - float(k) / float(h)) * (1.0 - float(k) / denom_k) for k in range(1, k_max + 1))
    return float(h) / max(1e-12, attenuated_sum)


def _compute_bartlett_hac_var_ratio(period_returns: Sequence[float], horizon_periods: int) -> float:
    n = len(period_returns)
    h_eff = max(1, int(horizon_periods))
    if n < 3 or h_eff <= 1:
        return 1.0
    mean_r = statistics.fmean(period_returns)
    u = [float(r) - mean_r for r in period_returns]
    gamma_0 = sum(x * x for x in u) / float(n)
    if gamma_0 <= 1e-24:
        return float(h_eff)
    l_eff = min(h_eff, n - 1)
    denom_w = float(l_eff + 1)
    v_nw = gamma_0 + sum(
        2.0 * max(0.0, 1.0 - float(k) / denom_w) * (sum(u[i] * u[i - k] for i in range(k, n)) / float(n))
        for k in range(1, l_eff + 1)
    )
    v_hat = max(v_nw, 0.5 * gamma_0) * _compute_bartlett_deattenuation_factor(h_eff, l_eff)
    sample_var = sum(x * x for x in u) / float(n - 1)
    return max(float(h_eff), v_hat / max(1e-24, sample_var))


def compute_per_period_deflated_sharpe_ratio(
    period_returns: Sequence[float],
    effective_trials: int = 1,
    horizon_periods: int = 1,
) -> float:
    """Compute non-annualized Per-Period Deflated Sharpe Ratio (Bailey & Lopez de Prado)."""
    n = len(period_returns)
    if n < 3:
        return 0.0
    mean_ret = statistics.fmean(period_returns)
    std_ret = statistics.stdev(period_returns)
    if std_ret <= 1e-12:
        return 1.0 if mean_ret > 0.0 else 0.0

    h_eff = max(1, int(round(horizon_periods)))
    var_ratio = _compute_bartlett_hac_var_ratio(period_returns, h_eff) if h_eff > 1 else 1.0
    eff_n_minus_1 = max(1.0, float(n - 1) / var_ratio)
    sr_hat = mean_ret / std_ret
    n_trials = max(1, int(effective_trials))
    if n_trials <= 1:
        sr_zero = 0.0
    else:
        p1 = min(max(1.0 - 1.0 / float(n_trials), 1e-12), 1.0 - 1e-12)
        p2 = min(max(1.0 - 1.0 / (float(n_trials) * math.e), 1e-12), 1.0 - 1e-12)
        sr_zero = ((1.0 - EULER_MASCHERONI) * _STD_NORMAL.inv_cdf(p1) + EULER_MASCHERONI * _STD_NORMAL.inv_cdf(p2)) / math.sqrt(eff_n_minus_1)

    centered = [(r - mean_ret) / std_ret for r in period_returns]
    skew = sum(z**3 for z in centered) / float(n)
    kurt = sum(z**4 for z in centered) / float(n)
    denom = math.sqrt(max(1.0 - skew * sr_hat + ((kurt - 1.0) / 4.0) * (sr_hat**2), 1e-9))
    z_stat = ((sr_hat - sr_zero) * math.sqrt(eff_n_minus_1)) / denom
    return float(_STD_NORMAL.cdf(z_stat))


def _is_pareto_dominated(cand_i: IsomorphicBacktestMetrics, cand_j: IsomorphicBacktestMetrics) -> bool:
    ge_all = (
        cand_j.sharpe_ratio >= cand_i.sharpe_ratio
        and cand_j.max_drawdown_pct <= cand_i.max_drawdown_pct
        and cand_j.turnover_ratio <= cand_i.turnover_ratio
    )
    gt_one = (
        cand_j.sharpe_ratio > cand_i.sharpe_ratio
        or cand_j.max_drawdown_pct < cand_i.max_drawdown_pct
        or cand_j.turnover_ratio < cand_i.turnover_ratio
    )
    return ge_all and gt_one


def select_pareto_frontier(candidates: Sequence[IsomorphicBacktestMetrics]) -> list[IsomorphicBacktestMetrics]:
    """Identify the Pareto-optimal non-dominated frontier across `(sharpe_ratio, -max_drawdown_pct, -turnover_ratio)`."""
    frontier: list[IsomorphicBacktestMetrics] = []
    for idx_i, cand_i in enumerate(candidates):
        dominated = any(idx_i != idx_j and _is_pareto_dominated(cand_i, cand_j) for idx_j, cand_j in enumerate(candidates))
        if not dominated:
            frontier.append(replace(cand_i, pareto_non_dominated=True))
    return frontier


def parse_money_float(val: object) -> float:
    """Parse a Nautilus `Money`, `Price`, `Quantity`, `Decimal`, or string into a float."""
    if val is None:
        return 0.0
    if isinstance(val, (int, float, Decimal)):
        return float(val)
    text = str(val).strip()
    if not text:
        return 0.0
    token = text.split()[0].replace("_", "").replace(",", "")
    try:
        return float(token)
    except ValueError:
        return 0.0


class BacktestHeldSessionHydrator(HeldSessionHydrator):
    """Deterministic `HeldSessionHydrator` backed by the backtest session date set."""

    def __init__(self, session_dates: Sequence[date]) -> None:
        self._session_dates = frozenset(session_dates)

    def count_held_sessions_since_entry(self, query: HeldSessionQuery) -> set[date]:
        """Return session dates between entry fill date and current trading date inclusive."""
        return {d for d in self._session_dates if query.entry_fill_date <= d <= query.current_trading_date}


def ny_date_from_ts_ns(ts_ns: int) -> date:
    """Convert Unix nanosecond timestamp to New York session calendar date."""
    if ts_ns > _MIN_EPOCH_NS:
        if ts_ns % _NS_PER_DAY == 0:
            return datetime.fromtimestamp(ts_ns / 1e9, tz=UTC).date()
        return datetime.fromtimestamp(ts_ns / 1e9, tz=UTC).astimezone(_NY_TZ).date()
    return datetime(1970, 1, 1, tzinfo=UTC).date()


def bind_held_session_hydrator_for_bars(strategy: object, engine_bar_list: Sequence[Bar]) -> None:
    """Bind deterministic session-date hydrator to `strategy` when supported."""
    if hasattr(strategy, "bind_held_session_hydrator"):
        dates = [ny_date_from_ts_ns(int(b.ts_init)) for b in engine_bar_list]
        strategy.bind_held_session_hydrator(BacktestHeldSessionHydrator(dates))  # type: ignore[attr-defined]


def bar_step_ns(bar: Bar) -> int:
    """Return bar duration in nanoseconds so `1m` bars sort ahead of `15m` bars at equal `ts_init`."""
    bar_type = getattr(bar, "bar_type", None)
    spec = getattr(bar_type, "spec", None)
    step = int(getattr(spec, "step", 1) or 1)
    agg = str(getattr(spec, "aggregation", "") or "").upper()
    for token, mult in _AGG_STEP_MULTIPLIERS:
        if token in agg:
            return step * mult
    raw = str(bar_type or "").upper()
    for token, val in _RAW_BAR_STR_STEPS:
        if token in raw:
            return val
    return 900 * _NS_PER_SEC


def timeframe_step_ns(bar_timeframe: str) -> int:
    """Parse timeframe string (`1m`, `15m`, `1h`, `1d`) into nanoseconds."""
    tf = (bar_timeframe or "").strip().lower()
    if len(tf) >= 2 and tf[:-1].isdigit() and tf[-1] in _TF_SUFFIX_MULTIPLIERS:
        return int(tf[:-1]) * _TF_SUFFIX_MULTIPLIERS[tf[-1]]
    return 900 * _NS_PER_SEC


def filter_primary_bars(bars: Sequence[Bar], plan_item: PlanItemContract) -> list[Bar]:
    """Filter bars matching `plan_item`'s primary instrument and timeframe."""
    primary_inst = plan_item.strategy_config.instrument_id
    inst_bars = [b for b in bars if str(b.bar_type.instrument_id) == primary_inst]
    target_step = timeframe_step_ns(plan_item.strategy_config.bar_timeframe)
    matched = [b for b in inst_bars if bar_step_ns(b) == target_step]
    return matched if matched else inst_bars


def sort_bars_deterministic(bars: Sequence[Bar]) -> list[Bar]:
    """Sort bars deterministically by `(ts_init, bar_step_ns, str(bar_type))`."""
    return sorted(list(bars), key=lambda b: (int(b.ts_init), bar_step_ns(b), str(b.bar_type)))


def create_default_equity(symbol: str, venue_str: str = "ALPACA", ref_price: float | None = None) -> Equity:
    """Create a Nautilus `Equity` instrument with SEC Rule 612 tick precision (fail-closed on missing `ref_price`)."""
    if ref_price is None or not math.isfinite(float(ref_price)) or float(ref_price) <= 0.0:
        raise BacktestConfigurationError(f"create_default_equity requires positive finite ref_price for {symbol}.{venue_str}, got {ref_price!r}")
    inst_id = InstrumentId.from_str(f"{symbol}.{venue_str}")
    tick = rule_612_tick_size(Decimal(str(ref_price)))
    tick_str = f"{tick:.4f}".rstrip("0").rstrip(".") if tick < Decimal("0.01") else "0.01"
    prec = 4 if tick_str == "0.0001" else 2
    if prec == 2:
        tick_str = "0.01"
    return Equity(
        instrument_id=inst_id, raw_symbol=inst_id.symbol, currency=Currency.from_str("USD"),
        price_precision=prec, price_increment=Price.from_str(tick_str),
        lot_size=Quantity.from_int(1), ts_event=0, ts_init=0,
    )


def _loopback_bypass_calendar_http_get(url: str, timeout: float = 1.5) -> object:
    host = (urlparse(url).hostname or "").strip().lower()
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({})) if host in ("127.0.0.1", "localhost", "::1") else urllib.request.build_opener()
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with opener.open(req, timeout=max(0.1, float(timeout))) as resp:
        getcode_fn = getattr(resp, "getcode", None)
        status = getattr(resp, "status", None) or (getcode_fn() if callable(getcode_fn) else 200)
        if status is not None and int(status) != 200:
            raise CalendarServiceUnavailableError(f"calendar-service returned HTTP {status} for {url}")
        return json.loads(resp.read().decode("utf-8"))


def get_shared_rth_calendar(calendar_service_url: str | None = None) -> AlpacaCalendar:
    """Return process-cached `:8012` `AlpacaCalendar` client bypassing proxy on loopback."""
    resolved_url = str(calendar_service_url or os.environ.get("DATAINFRA_CALENDAR_SERVICE_URL") or os.environ.get("CALENDAR_SERVICE_URL") or "http://127.0.0.1:8012").strip().rstrip("/")
    with _RTH_CALENDAR_LOCK:
        cal = _RTH_CALENDARS_BY_URL.get(resolved_url)
        if cal is None:
            cal = AlpacaCalendar(calendar_service_url=resolved_url, http_get=_loopback_bypass_calendar_http_get)
            _RTH_CALENDARS_BY_URL[resolved_url] = cal
        return cal


def compute_rth_bar_close_ns(
    raw_open_ns: int, step_ns: int, *, calendar_service_url: str | None = None, calendar: AlpacaCalendar | None = None,
) -> int:
    """Convert bar open timestamp to canonical NYSE RTH bar-close `ts_init` ns via `:8012`."""
    eff_step = max(1, int(step_ns))
    cal = calendar or get_shared_rth_calendar(calendar_service_url)
    if eff_step >= _NS_PER_DAY:
        ny_d = datetime.fromtimestamp(raw_open_ns / 1e9, tz=UTC).date() if raw_open_ns % _NS_PER_DAY == 0 else datetime.fromtimestamp(raw_open_ns / 1e9, tz=UTC).astimezone(_NY_TZ).date()
        _, close_dt = cal.session_bounds_utc(ny_d)
        return int(close_dt.astimezone(UTC).timestamp() * _NS_PER_SEC)
    ny_d = datetime.fromtimestamp(raw_open_ns / 1e9, tz=UTC).astimezone(_NY_TZ).date()
    open_dt, close_dt = cal.session_bounds_utc(ny_d)
    rth_open_ns = int(open_dt.astimezone(UTC).timestamp() * _NS_PER_SEC)
    rth_close_ns = int(close_dt.astimezone(UTC).timestamp() * _NS_PER_SEC)
    natural_close = raw_open_ns + eff_step
    return min(natural_close, rth_close_ns) if rth_open_ns <= raw_open_ns < rth_close_ns else natural_close


def clone_bar_with_prices(bar: Bar, ohlc: tuple[float, float, float, float], *, ts_pair: tuple[int, int] | None = None) -> Bar:
    """Clone `bar` with validated `(open, high, low, close)` prices and optional `(ts_event, ts_init)`."""
    open_px, high_px, low_px, close_px = ohlc
    precision = bar.close.precision
    lo = max(0.01, min(open_px, high_px, low_px, close_px))
    hi = max(lo, open_px, high_px, low_px, close_px)
    op = min(max(open_px, lo), hi)
    cl = min(max(close_px, lo), hi)
    ts_ev, ts_in = ts_pair if ts_pair is not None else (int(bar.ts_event), int(bar.ts_init))
    return Bar(bar_type=bar.bar_type, open=Price(op, precision), high=Price(hi, precision), low=Price(lo, precision), close=Price(cl, precision), volume=bar.volume, ts_event=int(ts_ev), ts_init=int(ts_in))


def _index_raw_bar_pairs(raw_bars: Sequence[Bar] | None) -> tuple[dict[tuple[str, int], tuple[float, float]], dict[int, tuple[float, float]]]:
    by_key: dict[tuple[str, int], tuple[float, float]] = {}
    by_ts: dict[int, tuple[float, float]] = {}
    for rb in raw_bars or ():
        rb_ts_ev = int(getattr(rb, "ts_event", 0) or 0)
        rb_ts = rb_ts_ev if rb_ts_ev > 0 else int(getattr(rb, "ts_init", 0) or 0)
        pair = (float(rb.high), float(rb.low))
        by_key[(str(rb.bar_type), rb_ts)] = pair
        by_ts[rb_ts] = pair
    return by_key, by_ts


def _lookup_extreme(mapping: Mapping[object, float] | None, key: tuple[str, int], ts_ns: int) -> float | None:
    if not mapping:
        return None
    if key in mapping:
        return float(mapping[key])
    return float(mapping[ts_ns]) if ts_ns in mapping else None


def _resolve_raw_bounds(
    bar: Bar,
    base: tuple[float, float],
    rb_pair: tuple[float, float] | None,
    extra_maps: tuple[Mapping[object, float] | None, Mapping[object, float] | None],
) -> tuple[float, float]:
    r_high, r_low = base
    b_ts_ev = int(getattr(bar, "ts_event", 0) or 0)
    b_ts = b_ts_ev if b_ts_ev > 0 else int(getattr(bar, "ts_init", 0) or 0)
    b_key = (str(bar.bar_type), b_ts)
    if rb_pair is not None:
        r_high, r_low = max(r_high, rb_pair[0]), min(r_low, rb_pair[1])
    if (attr_rh := getattr(bar, "raw_high", None)) is not None:
        r_high = max(r_high, float(attr_rh))
    if (attr_rl := getattr(bar, "raw_low", None)) is not None:
        r_low = min(r_low, float(attr_rl))
    if (extra_rh := _lookup_extreme(extra_maps[0], b_key, b_ts)) is not None:
        r_high = max(r_high, extra_rh)
    if (extra_rl := _lookup_extreme(extra_maps[1], b_key, b_ts)) is not None:
        r_low = min(r_low, extra_rl)
    return r_high, r_low


def extract_dual_track_extremes(
    bars: Sequence[Bar], *, raw_bars: Sequence[Bar] | None = None,
    raw_low_by_ts_ns: Mapping[object, float] | None = None, raw_high_by_ts_ns: Mapping[object, float] | None = None,
) -> tuple[dict[object, tuple[float, float]], dict[object, tuple[float, float]], bool]:
    """Extract `(cleaned_by_key, raw_by_key, has_divergence)` keyed by `(str(bar_type), ts_ns)`."""
    cleaned_by_key: dict[object, tuple[float, float]] = {}
    raw_by_key: dict[object, tuple[float, float]] = {}
    raw_bar_by_key, raw_bar_by_ts = _index_raw_bar_pairs(raw_bars)
    has_divergence = False
    for b in bars:
        b_ts = int(getattr(b, "ts_event", 0) or 0) or int(getattr(b, "ts_init", 0) or 0)
        b_key = (str(b.bar_type), b_ts)
        c_high = float(getattr(b, "cleaned_high", None) or b.high)
        c_low = float(getattr(b, "cleaned_low", None) or b.low)
        rb_pair = raw_bar_by_key.get(b_key) or raw_bar_by_ts.get(b_ts)
        r_high, r_low = _resolve_raw_bounds(b, (c_high, c_low), rb_pair, (raw_high_by_ts_ns, raw_low_by_ts_ns))
        if abs(r_high - c_high) > 1e-9 or abs(r_low - c_low) > 1e-9:
            has_divergence = True
            cleaned_by_key[b_key] = (c_high, c_low)
            raw_by_key[b_key] = (r_high, r_low)
    return cleaned_by_key, raw_by_key, has_divergence


def normalize_bars_for_parity(bars: Sequence[Bar]) -> list[Bar]:
    """Align `ts_event` and `ts_init` to bar close timestamp and sort deterministically."""
    normalized: list[Bar] = []
    for b in bars:
        b_close_ns = max(int(getattr(b, "ts_init", 0) or 0), int(getattr(b, "ts_event", 0) or 0))
        if int(b.ts_event) != b_close_ns or int(b.ts_init) != b_close_ns:
            normalized.append(clone_bar_with_prices(b, (float(b.open), float(b.high), float(b.low), float(b.close)), ts_pair=(b_close_ns, b_close_ns)))
        else:
            normalized.append(b)
    return sort_bars_deterministic(normalized)


def resolve_trading_date_from_bars(bars: Sequence[Bar], fallback: date | None = None) -> date:
    """Resolve effective New York trading date from bars or optional fallback."""
    if fallback is not None:
        return fallback
    if bars:
        max_ts = max(int(getattr(b, "ts_init", 0) or getattr(b, "ts_event", 0) or 0) for b in bars)
        if max_ts > _MIN_EPOCH_NS:
            return ny_date_from_ts_ns(max_ts)
    return datetime.now(tz=_NY_TZ).date()


def build_parity_plan_items(plan_item: PlanItemContract, venue_str: str) -> list[PlanItemContract]:
    """Build single-item ARMED reset clone of `plan_item` for isolated backtest runs."""
    return [
        replace(
            plan_item, item_id=plan_item.item_id or uuid.uuid4(), plan_id=plan_item.plan_id or uuid.uuid4(),
            venue=plan_item.venue or venue_str, status="ARMED", filled_qty=Decimal(0), reserved_notional_usd=Decimal(0),
        )
    ]
