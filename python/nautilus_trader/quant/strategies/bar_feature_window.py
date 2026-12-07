"""Rolling dual-track bar features, intraday AVWAP, RTH ToD volume quantile, and causal ATR-14 window."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import date
from datetime import datetime
from enum import Enum
from types import MappingProxyType
from typing import TYPE_CHECKING
from typing import Mapping
from typing import Sequence
from zoneinfo import ZoneInfo

from quant_kernel.contracts import empirical_rank_quantile
from quant_kernel.contracts import rolling_atr

from nautilus_trader.quant.governance.bounded_collections import MAX_TRACKED_ORDER_HISTORY
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoDict


if TYPE_CHECKING:
    from nautilus_trader.model import Bar
    from nautilus_trader.quant.strategies.base import EntryPolicyConfig
    from nautilus_trader.quant.strategies.base import StopRatchetConfig

logger = logging.getLogger(__name__)

_NY_TZ = ZoneInfo("America/New_York")
_NS_PER_SEC = 1_000_000_000.0
_EPOCH_NS_THRESHOLD = 100_000_000_000_000_000
_MAX_DAILY_OHLC_HISTORY = 60
_TOD_QUANTILE_LOOKBACK_DAYS = 20
_MAX_TOD_HISTORY_DAYS = 60
_DAILY_ATR_WINDOW = 14
_RTH_SESSION_SECS = 6.5 * 3600.0
_STEP_SECS_MAP: dict[str, float] = {
    "1m": 60.0,
    "5m": 300.0,
    "15m": 900.0,
    "1h": 3600.0,
    "4h": 14400.0,
}


@dataclass(frozen=True, slots=True)
class DualTrackBarExtremes:
    """Immutable dual-track cleaned vs raw high/low extremes keyed by `(bar_type_str, ts_ns)` or `ts_ns`."""

    cleaned_by_key: Mapping[tuple[str, int] | int, tuple[float, float]] = field(default_factory=dict)
    raw_by_key: Mapping[tuple[str, int] | int, tuple[float, float]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "cleaned_by_key", MappingProxyType(_normalize_dt_map(self.cleaned_by_key)))
        object.__setattr__(self, "raw_by_key", MappingProxyType(_normalize_dt_map(self.raw_by_key)))


@dataclass(frozen=True, slots=True)
class BarPriceSnapshot:
    """Latest primary and execution bar close/extremes snapshot for market price arbitration."""

    primary_close: float
    primary_ts_ns: int
    exec_close: float
    exec_high: float
    exec_low: float
    exec_ts_ns: int


class BarIngestionOutcome(str, Enum):
    """Outcome of ingesting a primary bar into `BarFeatureWindow`."""

    APPENDED = "APPENDED"
    CORRECTED_EXISTING = "CORRECTED_EXISTING"
    IGNORED_STALE = "IGNORED_STALE"
    IGNORED_MALFORMED = "IGNORED_MALFORMED"


class BarFeedPhase(str, Enum):
    """Bar feeding phase replacing raw `is_warmup: bool`."""

    WARMUP = "WARMUP"
    LIVE = "LIVE"


class BarStreamKind(str, Enum):
    """Bar stream selector replacing raw `is_primary: bool`."""

    PRIMARY = "PRIMARY"
    EXECUTION = "EXECUTION"


def _normalize_dt_key(raw_key: tuple[str, int] | int) -> tuple[str, int] | int:
    if isinstance(raw_key, tuple) and len(raw_key) == 2:
        return (str(raw_key[0]), int(raw_key[1]))
    return int(raw_key)


def _normalize_dt_map(
    raw_map: Mapping[tuple[str, int] | int, tuple[float, float]] | None,
) -> dict[tuple[str, int] | int, tuple[float, float]]:
    result: dict[tuple[str, int] | int, tuple[float, float]] = {}
    if not raw_map:
        return result
    for k, v in raw_map.items():
        result[_normalize_dt_key(k)] = (float(v[0]), float(v[1]))
    return result


def _lookup_dt_pair(
    mapping: Mapping[tuple[str, int] | int, tuple[float, float]],
    bar_type: object | None,
    bar_ts: int,
) -> tuple[float, float] | None:
    if bar_type is not None:
        pair = mapping.get((str(bar_type), bar_ts))
        if pair is not None:
            return pair
    return mapping.get(bar_ts)


def _bar_ts_ns(bar: Bar) -> int:
    raw_ts_event = int(getattr(bar, "ts_event", 0) or 0)
    if raw_ts_event > 0:
        return raw_ts_event
    return int(getattr(bar, "ts_init", 0) or 0)


def _ny_date_from_ns(ts_ns: int) -> date:
    return datetime.fromtimestamp(ts_ns / _NS_PER_SEC, tz=UTC).astimezone(_NY_TZ).date()


def _is_valid_ohlcv(values: tuple[float, ...], vol_px: float) -> bool:
    return (
        all(math.isfinite(p) and p > 0.0 for p in values)
        and math.isfinite(vol_px)
        and vol_px >= 0.0
    )


def _positive_finite(raw: object) -> float | None:
    if raw is None:
        return None
    val = float(raw)
    return val if (val > 0.0 and math.isfinite(val)) else None


def _merge_attr_raw(bar: Bar, base_hi: float, base_lo: float) -> tuple[float, float]:
    attr_rh = _positive_finite(getattr(bar, "raw_high", None))
    attr_rl = _positive_finite(getattr(bar, "raw_low", None))
    rh = max(base_hi, attr_rh) if attr_rh is not None else base_hi
    rl = (attr_rl if base_lo <= 0.0 else min(base_lo, attr_rl)) if attr_rl is not None else base_lo
    return rh, rl


def _base_atr_window(policy: EntryPolicyConfig, count: int) -> int:
    if policy.slow_window >= 2:
        return policy.slow_window
    if policy.fast_window >= 2:
        return policy.fast_window
    return count


class BarFeatureWindow:
    """Deep module owning dual-track bar windows, AVWAP, RTH ToD volume quantiles, and causal ATR-14."""

    def __init__(self, entry_policy: EntryPolicyConfig, stop_ratchet: StopRatchetConfig) -> None:
        self._entry_policy = entry_policy
        self._stop_ratchet = stop_ratchet
        self._highs: list[float] = []
        self._lows: list[float] = []
        self._raw_highs: list[float] = []
        self._raw_lows: list[float] = []
        self._closes: list[float] = []
        self._volumes: list[float] = []
        self._bar_ts_ns_window: list[int] = []
        self._cleaned_extremes: dict[tuple[str, int] | int, tuple[float, float]] = _BoundedFifoDict(MAX_TRACKED_ORDER_HISTORY)
        self._raw_extremes: dict[tuple[str, int] | int, tuple[float, float]] = _BoundedFifoDict(MAX_TRACKED_ORDER_HISTORY)
        self._last_bar_ts_ns: int = 0
        self._last_exec_bar_ts_ns: int = 0
        self._last_exec_close: float = 0.0
        self._last_exec_high: float = 0.0
        self._last_exec_low: float = 0.0
        self._avwap_session_date: date | None = None
        self._avwap_cum_pv: float = 0.0
        self._avwap_cum_vol: float = 0.0
        self._rth_cum_vol_date: date | None = None
        self._rth_cum_vol_today: float = 0.0
        self._rth_cum_vol_history_by_tod: dict[int, list[float]] = {}
        self._daily_ohlc_date: date | None = None
        self._daily_cur_high: float = 0.0
        self._daily_cur_low: float = 0.0
        self._daily_cur_close: float = 0.0
        self._completed_daily_highs: list[float] = []
        self._completed_daily_lows: list[float] = []
        self._completed_daily_closes: list[float] = []
        self._last_tod_volume_quantile: float | None = None
        self._warmup_bar_count: int = 0

    def update_policies(self, entry_policy: EntryPolicyConfig, stop_ratchet: StopRatchetConfig) -> None:
        """Refresh active policy and stop-ratchet configuration without clearing accumulated windows."""
        self._entry_policy = entry_policy
        self._stop_ratchet = stop_ratchet

    def bind_dual_track_extremes(self, extremes: DualTrackBarExtremes) -> None:
        """Bind full backtest dual-track bar extremes as non-evicting dict copies for 1:1 stop parity."""
        self._cleaned_extremes = _normalize_dt_map(extremes.cleaned_by_key)
        self._raw_extremes = _normalize_dt_map(extremes.raw_by_key)

    def reset(self) -> None:
        """Clear all rolling primary/execution bar windows, AVWAP, daily OHLC cache, and ToD quantile state."""
        for seq in (
            self._highs,
            self._lows,
            self._raw_highs,
            self._raw_lows,
            self._closes,
            self._volumes,
            self._bar_ts_ns_window,
            self._completed_daily_highs,
            self._completed_daily_lows,
            self._completed_daily_closes,
        ):
            seq.clear()
        self._last_bar_ts_ns, self._last_exec_bar_ts_ns = 0, 0
        self._last_exec_close, self._last_exec_high, self._last_exec_low = 0.0, 0.0, 0.0
        self._avwap_session_date = None
        self._avwap_cum_pv, self._avwap_cum_vol = 0.0, 0.0
        self._rth_cum_vol_date, self._rth_cum_vol_today = None, 0.0
        self._rth_cum_vol_history_by_tod.clear()
        self._daily_ohlc_date = None
        self._daily_cur_high, self._daily_cur_low, self._daily_cur_close = 0.0, 0.0, 0.0
        self._last_tod_volume_quantile = None
        self._warmup_bar_count = 0

    def _resolve_bar_extremes(
        self, bar: Bar, bar_ts: int, bar_high: float, bar_low: float
    ) -> tuple[float, float, float, float]:
        btype = bar.bar_type if hasattr(bar, "bar_type") else None
        c_pair = _lookup_dt_pair(self._cleaned_extremes, btype, bar_ts)
        if c_pair is not None:
            ch, cl = float(c_pair[0]), float(c_pair[1])
        else:
            attr_ch, attr_cl = getattr(bar, "cleaned_high", None), getattr(bar, "cleaned_low", None)
            ch = float(attr_ch) if attr_ch is not None else bar_high
            cl = float(attr_cl) if attr_cl is not None else bar_low
        r_pair = _lookup_dt_pair(self._raw_extremes, btype, bar_ts)
        if r_pair is not None:
            rh, rl = float(r_pair[0]), float(r_pair[1])
        else:
            rh, rl = _merge_attr_raw(bar, max(bar_high, ch), min(bar_low, cl))
        return ch, cl, rh, rl

    def _apply_corrected_bar(self, bar_ts: int, extremes: tuple[float, float, float, float], close_px: float, vol_px: float) -> bool:
        if len(self._bar_ts_ns_window) != len(self._closes) or bar_ts not in self._bar_ts_ns_window:
            return False
        rev_idx = len(self._bar_ts_ns_window) - 1 - self._bar_ts_ns_window[::-1].index(bar_ts)
        ch, cl, rh, rl = extremes
        self._highs[rev_idx], self._lows[rev_idx] = ch, cl
        self._raw_highs[rev_idx], self._raw_lows[rev_idx] = rh, rl
        self._closes[rev_idx], self._volumes[rev_idx] = close_px, vol_px
        return True

    def _advance_daily_ohlc(self, bar_ts: int, ch: float, cl: float, close_px: float) -> None:
        if bar_ts <= 0:
            return
        self._last_bar_ts_ns = bar_ts
        ny_date = _ny_date_from_ns(bar_ts)
        if self._daily_ohlc_date is None:
            self._daily_ohlc_date = ny_date
            self._daily_cur_high, self._daily_cur_low, self._daily_cur_close = ch, cl, close_px
            return
        if ny_date > self._daily_ohlc_date:
            if self._daily_cur_close > 0.0:
                self._completed_daily_highs.append(self._daily_cur_high)
                self._completed_daily_lows.append(self._daily_cur_low)
                self._completed_daily_closes.append(self._daily_cur_close)
                if len(self._completed_daily_closes) > _MAX_DAILY_OHLC_HISTORY:
                    del self._completed_daily_highs[:-_MAX_DAILY_OHLC_HISTORY]
                    del self._completed_daily_lows[:-_MAX_DAILY_OHLC_HISTORY]
                    del self._completed_daily_closes[:-_MAX_DAILY_OHLC_HISTORY]
            self._daily_ohlc_date = ny_date
            self._daily_cur_high, self._daily_cur_low, self._daily_cur_close = ch, cl, close_px
            return
        if ny_date == self._daily_ohlc_date:
            self._daily_cur_high = max(self._daily_cur_high, ch)
            self._daily_cur_low = min(self._daily_cur_low, cl)
            self._daily_cur_close = close_px

    def _update_rth_tod_volume(self, bar_ts: int, vol_px: float) -> float | None:
        if bar_ts <= _EPOCH_NS_THRESHOLD:
            return None
        ny_dt = datetime.fromtimestamp(bar_ts / _NS_PER_SEC, tz=UTC).astimezone(_NY_TZ)
        sess_date, tod_min = ny_dt.date(), ny_dt.hour * 60 + ny_dt.minute
        if self._rth_cum_vol_date != sess_date:
            self._rth_cum_vol_date, self._rth_cum_vol_today = sess_date, 0.0
        self._rth_cum_vol_today += max(0.0, float(vol_px))
        hist = self._rth_cum_vol_history_by_tod.setdefault(tod_min, [])
        q_val = empirical_rank_quantile(hist[-_TOD_QUANTILE_LOOKBACK_DAYS:], self._rth_cum_vol_today) if len(hist) >= 2 else None
        hist.append(self._rth_cum_vol_today)
        if len(hist) > _MAX_TOD_HISTORY_DAYS:
            del hist[:-_MAX_TOD_HISTORY_DAYS]
        return q_val

    def _update_intraday_avwap(self, bar_ts: int, bar_high: float, bar_low: float, close_px: float, vol_px: float) -> None:
        if bar_ts > _EPOCH_NS_THRESHOLD:
            sess_date = _ny_date_from_ns(bar_ts)
            if self._avwap_session_date != sess_date:
                self._avwap_session_date, self._avwap_cum_pv, self._avwap_cum_vol = sess_date, 0.0, 0.0
        typ_px = (bar_high + bar_low + close_px) / 3.0
        eff_vol = max(0.0, float(vol_px))
        if eff_vol > 0.0 and typ_px > 0.0:
            self._avwap_cum_pv += typ_px * eff_vol
            self._avwap_cum_vol += eff_vol

    def _append_primary_bar(
        self,
        bar_ts: int,
        extremes: tuple[float, float, float, float],
        close_px: float,
        vol_px: float,
        feed_phase: BarFeedPhase,
    ) -> None:
        ch, cl, rh, rl = extremes
        self._advance_daily_ohlc(bar_ts, ch, cl, close_px)
        self._highs.append(ch)
        self._lows.append(cl)
        self._raw_highs.append(rh)
        self._raw_lows.append(rl)
        self._closes.append(close_px)
        self._volumes.append(vol_px)
        self._bar_ts_ns_window.append(bar_ts)
        self._last_tod_volume_quantile = self._update_rth_tod_volume(bar_ts, vol_px)
        if feed_phase is BarFeedPhase.WARMUP:
            self._warmup_bar_count += 1
        max_keep = self._entry_policy.required_warmup_bars
        if len(self._closes) > max_keep:
            for buf in (self._highs, self._lows, self._raw_highs, self._raw_lows, self._closes, self._volumes, self._bar_ts_ns_window):
                del buf[:-max_keep]

    def _stale_ingestion_outcome(
        self,
        bar_ts: int,
        extremes: tuple[float, float, float, float],
        close_px: float,
        vol_px: float,
    ) -> BarIngestionOutcome:
        return (
            BarIngestionOutcome.CORRECTED_EXISTING
            if self._apply_corrected_bar(bar_ts, extremes, close_px, vol_px)
            else BarIngestionOutcome.IGNORED_STALE
        )

    def ingest_primary_bar(self, bar: Bar, *, feed_phase: BarFeedPhase) -> BarIngestionOutcome:
        """Ingest one primary bar into rolling dual-track windows and return the ingestion outcome."""
        bar_ts = _bar_ts_ns(bar)
        open_px, high_px, low_px = float(bar.open.as_double()), float(bar.high.as_double()), float(bar.low.as_double())
        close_px, vol_px = float(bar.close.as_double()), float(bar.volume.as_double())
        extremes = self._resolve_bar_extremes(bar, bar_ts, high_px, low_px)
        ch, cl, rh, rl = extremes
        if not _is_valid_ohlcv((open_px, high_px, low_px, close_px, ch, cl, rh, rl), vol_px) or high_px < low_px or ch < cl or rh < rl:
            logger.warning("Ignoring malformed primary bar for %s: OHLC=(%s, %s, %s, %s), vol=%s", bar.bar_type, open_px, high_px, low_px, close_px, vol_px)
            return BarIngestionOutcome.IGNORED_MALFORMED
        if bar_ts > 0 and self._last_bar_ts_ns > 0 and bar_ts <= self._last_bar_ts_ns:
            return self._stale_ingestion_outcome(bar_ts, extremes, close_px, vol_px)
        self._append_primary_bar(bar_ts, extremes, close_px, vol_px, feed_phase)
        if self._entry_policy.execution_bar_type == self._entry_policy.bar_type:
            self._update_intraday_avwap(bar_ts, high_px, low_px, close_px, vol_px)
        return BarIngestionOutcome.APPENDED

    def ingest_execution_bar(self, bar: Bar) -> bool:
        """Ingest one 1m execution bar, updating execution extremes and intraday AVWAP when valid."""
        bar_ts = _bar_ts_ns(bar)
        open_px, high_px, low_px = float(bar.open.as_double()), float(bar.high.as_double()), float(bar.low.as_double())
        close_px, vol_px = float(bar.close.as_double()), float(bar.volume.as_double())
        if not _is_valid_ohlcv((open_px, high_px, low_px, close_px), vol_px) or high_px < low_px:
            logger.warning("Ignoring malformed execution bar for %s: OHLC=(%s, %s, %s, %s), vol=%s", bar.bar_type, open_px, high_px, low_px, close_px, vol_px)
            return False
        if bar_ts > 0:
            self._last_exec_bar_ts_ns = bar_ts
        self._last_exec_close, self._last_exec_high, self._last_exec_low = close_px, high_px, low_px
        self._update_intraday_avwap(bar_ts, high_px, low_px, close_px, vol_px)
        return True

    def current_intraday_avwap(self) -> float:
        """Return session-anchored intraday AVWAP or `0.0` before positive volume arrives."""
        return (self._avwap_cum_pv / self._avwap_cum_vol) if self._avwap_cum_vol > 0.0 else 0.0

    def _explicit_plan_atr(self) -> float | None:
        env = self._stop_ratchet.plan_risk_envelope
        env_atr = _positive_finite(getattr(env, "daily_atr_14", None) if env is not None else None)
        return env_atr if env_atr is not None else _positive_finite(self._stop_ratchet.daily_atr_14)

    def has_explicit_plan_atr(self) -> bool:
        """Return True when the active envelope or ratchet config supplies positive finite `daily_atr_14`."""
        return self._explicit_plan_atr() is not None

    def _daily_tf_atr(self) -> float:
        n = len(self._closes)
        if n >= 2:
            val = rolling_atr(self._highs, self._lows, self._closes, max(2, min(_base_atr_window(self._entry_policy, n), n)))
        elif n == 1 and self._highs and self._lows:
            val = max(0.0, float(self._highs[0]) - float(self._lows[0]))
        else:
            return 0.0
        return val if (val > 0.0 and math.isfinite(val)) else 0.0

    def _causal_intraday_atr(self, bar_tf: str) -> float:
        step_secs = _STEP_SECS_MAP.get(bar_tf)
        if step_secs is None or step_secs <= 0.0:
            return 0.0
        scale = math.sqrt(max(1.0, _RTH_SESSION_SECS / step_secs))
        n = len(self._closes)
        if n >= 3:
            val = rolling_atr(self._highs[:-1], self._lows[:-1], self._closes[:-1], max(2, min(_base_atr_window(self._entry_policy, n), n - 1)))
        elif n == 2:
            val = rolling_atr(self._highs, self._lows, self._closes, 2)
        elif n == 1 and self._highs and self._lows:
            val = max(0.0, float(self._highs[0]) - float(self._lows[0]))
        else:
            return 0.0
        return (val * scale) if (val > 0.0 and math.isfinite(val)) else 0.0

    def resolve_daily_atr_14(self) -> float:
        """Resolve `daily_atr_14` from locked plan contract, completed daily OHLC, or causal intraday scaling."""
        if (explicit := self._explicit_plan_atr()) is not None:
            return explicit
        bar_tf = self._entry_policy.bar_timeframe.lower()
        if bar_tf in ("1d", "1w"):
            return self._daily_tf_atr()
        if len(self._completed_daily_closes) >= 2:
            val = rolling_atr(self._completed_daily_highs, self._completed_daily_lows, self._completed_daily_closes, min(_DAILY_ATR_WINDOW, len(self._completed_daily_closes)))
            if val > 0.0 and math.isfinite(val):
                return val
        return self._causal_intraday_atr(bar_tf)

    def _exec_raw_extremes(self, bar: Bar) -> tuple[float, float]:
        bar_ts = _bar_ts_ns(bar)
        if bar_ts > 0 and (r_pair := _lookup_dt_pair(self._raw_extremes, getattr(bar, "bar_type", None), bar_ts)) is not None:
            return float(r_pair[0]), float(r_pair[1])
        hi = float(bar.high.as_double()) if hasattr(bar, "high") else max(float(self._last_exec_high), 0.0)
        lo = float(bar.low.as_double()) if hasattr(bar, "low") else max(float(self._last_exec_low), 0.0)
        return _merge_attr_raw(bar, hi, lo)

    def _primary_raw_extremes(self, bar: Bar) -> tuple[float, float]:
        fb_hi = float(bar.high.as_double()) if hasattr(bar, "high") else (float(self._highs[-1]) if self._highs else 0.0)
        fb_lo = float(bar.low.as_double()) if hasattr(bar, "low") else (float(self._lows[-1]) if self._lows else 0.0)
        fb_hi, fb_lo = _merge_attr_raw(bar, fb_hi, fb_lo)
        hi = float(self._raw_highs[-1]) if self._raw_highs else fb_hi
        lo = float(self._raw_lows[-1]) if self._raw_lows else fb_lo
        return hi, lo

    def current_raw_extremes(self, bar: Bar, *, stream_kind: BarStreamKind) -> tuple[float, float]:
        """Return `(raw_high, raw_low)` for `bar` using raw dual-track mapping before falling back to OHLC."""
        return self._exec_raw_extremes(bar) if stream_kind is BarStreamKind.EXECUTION else self._primary_raw_extremes(bar)

    def latest_price_snapshot(self) -> BarPriceSnapshot:
        """Return immutable latest primary and execution bar snapshot for downstream price arbitration."""
        return BarPriceSnapshot(
            primary_close=float(self._closes[-1]) if self._closes else 0.0,
            primary_ts_ns=self._last_bar_ts_ns,
            exec_close=float(self._last_exec_close),
            exec_high=float(self._last_exec_high),
            exec_low=float(self._last_exec_low),
            exec_ts_ns=self._last_exec_bar_ts_ns,
        )

    @property
    def closes(self) -> Sequence[float]:
        return tuple(self._closes)

    @property
    def highs(self) -> Sequence[float]:
        return tuple(self._highs)

    @property
    def lows(self) -> Sequence[float]:
        return tuple(self._lows)

    @property
    def raw_highs(self) -> Sequence[float]:
        return tuple(self._raw_highs)

    @property
    def raw_lows(self) -> Sequence[float]:
        return tuple(self._raw_lows)

    @property
    def volumes(self) -> Sequence[float]:
        return tuple(self._volumes)

    @property
    def last_tod_volume_quantile(self) -> float | None:
        return self._last_tod_volume_quantile

    @property
    def last_bar_ts_ns(self) -> int:
        return self._last_bar_ts_ns

    @property
    def last_exec_bar_ts_ns(self) -> int:
        return self._last_exec_bar_ts_ns

    @property
    def last_exec_close(self) -> float:
        return self._last_exec_close

    @property
    def last_exec_high(self) -> float:
        return self._last_exec_high

    @property
    def last_exec_low(self) -> float:
        return self._last_exec_low

    @property
    def is_warmed_up(self) -> bool:
        return len(self._closes) >= self._entry_policy.lookback_window

    @property
    def warmup_bar_count(self) -> int:
        return self._warmup_bar_count


__all__ = [
    "BarFeatureWindow",
    "BarFeedPhase",
    "BarIngestionOutcome",
    "BarPriceSnapshot",
    "BarStreamKind",
    "DualTrackBarExtremes",
]
