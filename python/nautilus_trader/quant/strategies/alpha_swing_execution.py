"""
Pre-audited AlphaSwingExecutionStrategy and AlphaSwingExecutionConfig for Nautilus v2.

Medium-horizon (`1d / h >= 20`) cross-sectional alpha execution archetype (`ADR-0033`):
- Trusts the upstream Gate-1-verified L1 cross-sectional alpha selection (zero intraday
  technical-oscillator entry gating).
- Executes RTH opening-window entry on primary `15m` bars (`09:45 ET`, bounded by
  `fast_window` opening bars and `valid_until`) via `TriggerPolicy.FIRST_WINDOW_IMMEDIATE`
  x `ExecAlgorithm.COLLARED_TWAP` under strict `PlanGate` and `MarketableLimitCollar`.
- Protects positions with `daily_atr_14`-anchored initial protective stop and monotonic
  `1m` Chandelier trailing ratchet, and exits cleanly at horizon maturity (`slow_window`
  trading sessions elapsed in multi-session backtests; pre-market carry-over maturity in
  `LiveNode`, resetting cleanly on `apply_renewed_plan_item` / `on_position_closed`).
"""

from __future__ import annotations

import math
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Any
from typing import Set
from typing import Tuple
from zoneinfo import ZoneInfo

from nautilus_trader.model import Bar
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.execution_seams import HeldSessionHydrator
from nautilus_trader.quant.contracts.execution_seams import HeldSessionQuery
from nautilus_trader.quant.contracts.models import BAR_TIMEFRAME_DELTAS
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategyConfig
from nautilus_trader.quant.strategies.empirical import quantile_to_float


_NY_TZ = ZoneInfo("America/New_York")
_MIN_VALID_EPOCH_NS = 100_000_000_000_000_000
_RTH_OPEN_MINUTES_ET = 9 * 60 + 30


class AlphaSwingExecutionConfig(BaseArchetypeStrategyConfig):
    """Configuration for `AlphaSwingExecutionStrategy` (`ALPHA_SWING_EXECUTION`)."""

    ARCHETYPE_ID = StrategyArchetypeId.ALPHA_SWING_EXECUTION


class AlphaSwingExecutionStrategy(BaseArchetypeStrategy):
    """
    Isomorphic medium-horizon (`1d / h >= 20`) cross-sectional alpha execution strategy.

    Contract mapping (Zero Magic Numbers / Red Line R9 compliant):
    - `bar_timeframe = "15m"` (primary RTH execution cadence; `1m` execution bar for
      Chandelier stop ratcheting), matching `nautilus-datainfra` live SIP rollup and
      `ADR-0031` Option A `entry_vwap_15m -> h=20` labeling.
    - `fast_window` (default `2`): opening-window primary bar slot allowance per RTH session
      computed directly from NY wall-clock time since `09:30 ET` (bars `1..fast_window`,
      e.g., `09:45` and `10:00 ET`), preventing late-day entry after halts or intraday
      stop-outs while permitting `+1 bar` latency stress tests.
    - `slow_window` (default `20`): target holding horizon in distinct NY trading sessions
      (`HORIZON_MATURITY_EXIT` once `len(held_sessions) > slow_window`).
    - `atr_stop_multiplier` (default `3.0`): `daily_atr_14` multiplier for initial disaster
      stop and monotonic `1m` Chandelier ratchet (calibrated offline in
      `frozen_regime_param_table`, aligned with `ADR-0031` `h = 20` scaling).
    """

    def __init__(self, config: AlphaSwingExecutionConfig) -> None:
        super().__init__(config)
        self._last_attempted_session_date: date | None = None
        self._entry_session_date: date | None = None
        self._distinct_held_sessions: Set[date] = set()
        self._held_session_hydrator: HeldSessionHydrator | None = None

    def bind_held_session_hydrator(self, hydrator: HeldSessionHydrator | None) -> None:
        """Bind a `HeldSessionHydrator` for startup/carry-over `h=20` session hydration."""
        self._held_session_hydrator = hydrator

    def hydrate_held_sessions(
        self,
        *,
        entry_fill_date: date,
        current_trading_date: date,
        market: str = "US_EQUITY",
    ) -> Set[date]:
        """Hydrate `_entry_session_date` and `_distinct_held_sessions` from PG/calendar history."""
        if self._held_session_hydrator is not None:
            sessions = self._held_session_hydrator.count_held_sessions_since_entry(
                HeldSessionQuery(
                    symbol=self._symbol_from_instrument_id(),
                    entry_fill_date=entry_fill_date,
                    current_trading_date=current_trading_date,
                    market=market,
                )
            )
            self._distinct_held_sessions.update(sessions)
        self._distinct_held_sessions.add(entry_fill_date)
        self._entry_session_date = min(self._distinct_held_sessions)
        return set(self._distinct_held_sessions)

    @property
    def held_session_count(self) -> int:
        return len(self._distinct_held_sessions)

    def _clear_holding_cycle_state(self) -> None:
        self._entry_session_date = None
        self._distinct_held_sessions.clear()

    def reset_rolling_windows(self) -> None:
        super().reset_rolling_windows()
        self._last_attempted_session_date = None
        self._clear_holding_cycle_state()

    def on_reset(self) -> None:
        super().on_reset()
        self._last_attempted_session_date = None
        self._clear_holding_cycle_state()

    def on_position_closed(self, event: Any) -> None:
        super().on_position_closed(event)
        self._clear_holding_cycle_state()

    def apply_renewed_plan_item(
        self,
        new_item: PlanItemContract,
        *,
        enforce_monotonic_stop: bool = True,
    ) -> PlanRiskEnvelope:
        """Applies `RENEWED_ACTIVE` renewal and resets the in-memory horizon cycle clock."""
        updated = super().apply_renewed_plan_item(
            new_item,
            enforce_monotonic_stop=enforce_monotonic_stop,
        )
        self._clear_holding_cycle_state()
        return updated

    @staticmethod
    def _bar_ny_session_date_and_slot(
        bar: Bar,
        bar_timeframe: str,
    ) -> Tuple[date | None, int | None]:
        """
        Resolves `(ny_session_date, rth_bar_slot_1based)` from `bar` wall-clock timestamp.

        Returns `(None, None)` when the bar lacks a valid UTC epoch timestamp (fail-closed).
        `rth_bar_slot_1based` is `1` for the first closed bar after `09:30 ET` (e.g. `09:45 ET`
        on `15m` bars), `2` for `10:00 ET`, etc., independent of halts or mid-session restarts.
        """
        raw_ts = int(getattr(bar, "ts_event", 0) or getattr(bar, "ts_init", 0) or 0)
        if raw_ts <= _MIN_VALID_EPOCH_NS:
            return None, None
        ny_dt = datetime.fromtimestamp(
            raw_ts / 1_000_000_000.0, tz=UTC
        ).astimezone(_NY_TZ)
        sess_date = ny_dt.date()
        bar_delta = BAR_TIMEFRAME_DELTAS.get(str(bar_timeframe or "15m").strip().lower())
        bar_minutes = (
            max(1.0, bar_delta.total_seconds() / 60.0)
            if bar_delta is not None and bar_delta.total_seconds() > 0
            else 15.0
        )
        elapsed_min = (ny_dt.hour * 60 + ny_dt.minute) - _RTH_OPEN_MINUTES_ET
        if elapsed_min <= 0:
            return sess_date, 0
        slot = max(1, int(math.ceil(elapsed_min / bar_minutes)))
        return sess_date, slot

    def evaluate_primary_bar(self, bar: Bar) -> None:
        if self._in_warmup:
            return

        cfg = self._archetype_config
        sess_date, rth_slot = self._bar_ny_session_date_and_slot(bar, cfg.bar_timeframe)
        if sess_date is None or rth_slot is None:
            return

        target_inst = (
            bar.bar_type.instrument_id
            if hasattr(bar, "bar_type") and hasattr(bar.bar_type, "instrument_id")
            else cfg.instrument_id
        )
        inst_key = str(target_inst)
        signed_pos = self._open_position_signed_qty(target_inst)
        close_px = float(self._closes[-1]) if self._closes else float(bar.close.as_double())
        high_px = float(self._highs[-1]) if self._highs else float(bar.high.as_double())
        low_px = float(self._lows[-1]) if self._lows else float(bar.low.as_double())
        horizon_sessions = max(1, int(cfg.slow_window))

        if signed_pos != Decimal(0):
            if self._entry_session_date is None:
                self._entry_session_date = sess_date
            self._distinct_held_sessions.add(sess_date)
            horizon_matured = len(self._distinct_held_sessions) > horizon_sessions
            has_pending_delayed_exit = any(
                item.get("action") == "exit" for item in self._delayed_order_queue
            )
            if (
                horizon_matured
                and not self._active_exit_orders_by_inst.get(inst_key)
                and inst_key not in self._pending_safe_exits
                and not has_pending_delayed_exit
            ):
                exit_side = OrderSide.SELL if signed_pos > Decimal(0) else OrderSide.BUY
                # Prevent same-session wash re-entry right after a matured horizon exit
                # (also keeps `+1 bar` delayed exit runs phase-locked to baseline sessions).
                self._last_attempted_session_date = sess_date
                self._submit_plan_gated_exit(
                    exit_side=exit_side,
                    reference_price=close_px,
                    quantity=float(abs(signed_pos)),
                    instrument_id=target_inst,
                    reason_tag="HORIZON_MATURITY_EXIT",
                )
            return

        # Position is flat: clear holding counters from any completed prior cycle
        if self._distinct_held_sessions or self._entry_session_date is not None:
            self._clear_holding_cycle_state()

        daily_atr = self._resolve_daily_atr_14(close_px)
        n = len(self._closes)
        if (
            self._exit_only_mode
            or self._thesis_invalidated
            or n < cfg.lookback_window
            or self._has_inflight_or_open_entry_order()
            or daily_atr <= 0.0
            or close_px <= 0.0
        ):
            return

        opening_window_bars = max(1, int(cfg.fast_window))
        if rth_slot <= 0 or rth_slot > opening_window_bars:
            return
        if self._last_attempted_session_date == sess_date:
            return

        atr_mult = quantile_to_float(cfg.atr_stop_multiplier)
        tod_vol_q = self._last_tod_volume_quantile
        if cfg.plan_side == PlanSide.LONG:
            raw_stop = close_px - (atr_mult * daily_atr)
            if raw_stop <= 0.0:
                return
            stop_px = self._resolve_entry_stop_price(close_px, raw_stop)
            prev_stop = self._trailing_stop_price
            prev_peak = self._peak_favorable_price
            prev_attempt_date = self._last_attempted_session_date
            self._trailing_stop_price = stop_px
            self._peak_favorable_price = high_px
            self._last_attempted_session_date = sess_date
            cid = self._dispatch_entry_signal(
                order_side=OrderSide.BUY,
                bar=bar,
                reference_price=close_px,
                stop_loss_price=stop_px,
                tags=["ALPHA_SWING_EXECUTION_LONG_ENTRY"],
                tod_volume_quantile=tod_vol_q,
            )
            if not cid or self._is_order_denied_or_rejected(cid):
                self._trailing_stop_price = prev_stop
                self._peak_favorable_price = prev_peak
                self._last_attempted_session_date = prev_attempt_date
        elif cfg.plan_side == PlanSide.SHORT:
            raw_stop = close_px + (atr_mult * daily_atr)
            stop_px = self._resolve_entry_stop_price(close_px, raw_stop)
            prev_stop = self._trailing_stop_price
            prev_peak = self._peak_favorable_price
            prev_attempt_date = self._last_attempted_session_date
            self._trailing_stop_price = stop_px
            self._peak_favorable_price = low_px
            self._last_attempted_session_date = sess_date
            cid = self._dispatch_entry_signal(
                order_side=OrderSide.SELL,
                bar=bar,
                reference_price=close_px,
                stop_loss_price=stop_px,
                tags=["ALPHA_SWING_EXECUTION_SHORT_ENTRY"],
                tod_volume_quantile=tod_vol_q,
            )
            if not cid or self._is_order_denied_or_rejected(cid):
                self._trailing_stop_price = prev_stop
                self._peak_favorable_price = prev_peak
                self._last_attempted_session_date = prev_attempt_date
