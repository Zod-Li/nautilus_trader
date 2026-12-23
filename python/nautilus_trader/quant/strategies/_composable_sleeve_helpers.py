"""Internal helpers for `ComposableSleeveStrategy` Phase-B execution and single-ownership dispatch."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import as_completed
from datetime import datetime
from datetime import time
from decimal import ROUND_DOWN
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from quant_kernel.contracts import AccountSettlementMode
from quant_kernel.contracts import PositionKey

from nautilus_trader.model import Bar
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.directive import LockedEntryItem
from nautilus_trader.quant.contracts.ports import ProbeUnavailable
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.execution_algorithms._market_price_resolver import PriceProbeRequest
from nautilus_trader.quant.execution_algorithms._market_price_resolver import PricePurpose
from nautilus_trader.quant.execution_algorithms._market_price_resolver import (
    resolve_fresh_market_price,
)
from nautilus_trader.quant.strategies.entry_models import PlanGatedEntryRequest


if TYPE_CHECKING:
    from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
    from nautilus_trader.quant.strategies.composable_sleeve_executor import PhaseBDispatchOrder


_ET_ZONE = ZoneInfo("America/New_York")
_RTH_OPEN_ET = time(9, 30, 0)
_RTH_CLOSE_ET = time(16, 0, 0)
_MAX_DISASTER_STOP_PCT = Decimal("0.15")
_ADVERSE_DROP_MAX_AGE_NS = 15_000_000_000
_log = logging.getLogger(__name__)
_OUTER_PREFETCH_WORKERS = 8
_OUTER_PREFETCH_POOL = ThreadPoolExecutor(
    max_workers=_OUTER_PREFETCH_WORKERS, thread_name_prefix="phase-b-prefetch"
)
_OUTER_PREFETCH_SEM = threading.BoundedSemaphore(_OUTER_PREFETCH_WORKERS)


def _submit_prefetch_task(
    probe_fn: Callable[[PositionKey], object],
    key: PositionKey,
) -> object:
    if not _OUTER_PREFETCH_SEM.acquire(blocking=False):
        return ProbeUnavailable("phase-b prefetch bulkhead saturated")

    def _run() -> object:
        try:
            return probe_fn(key)
        finally:
            _OUTER_PREFETCH_SEM.release()

    try:
        return _OUTER_PREFETCH_POOL.submit(_run)
    except Exception:
        _OUTER_PREFETCH_SEM.release()
        raise


def prefetch_probes_concurrent(
    probe_fn: Callable[[PositionKey], object],
    keys: list[tuple[str, PositionKey]],
    max_budget_secs: float = 2.5,
) -> dict[str, object]:
    """Prefetch network probes via isolated outer bulkhead; timed-out symbols defer directly."""
    if len(keys) <= 1:
        return {}
    results: dict[str, object] = {}
    futs: dict[object, str] = {}
    for sym, key in keys:
        submitted = _submit_prefetch_task(probe_fn, key)
        if isinstance(submitted, ProbeUnavailable):
            results[sym] = submitted
        else:
            futs[submitted] = sym
    try:
        for fut in as_completed(futs, timeout=max_budget_secs):  # type: ignore[arg-type]
            sym = futs[fut]
            try:
                results[sym] = fut.result()  # type: ignore[attr-defined]
            except ProbeUnavailable as exc:
                results[sym] = exc
    except TimeoutError:
        timed_out = [sym for fut, sym in futs.items() if sym not in results]
        _log.warning("Phase-B probe prefetch timed out after %.2fs for symbols=%s; deferring directly", max_budget_secs, timed_out)
        for sym in timed_out:
            results[sym] = ProbeUnavailable(f"prefetch timeout for {sym}")
    return results


class PhaseBDispatchOutcome(StrEnum):
    """Typed outcome of a Phase-B dispatch distinguishing defer vs permanent abort."""

    SUBMITTED = "SUBMITTED"
    DEFERRED_NOT_READY = "DEFERRED_NOT_READY"
    ABORTED_ADVERSE_DROP = "ABORTED_ADVERSE_DROP"


def normalize_dispatch_outcome(raw: object) -> PhaseBDispatchOutcome:
    """Coerce a Phase-B executor return value into an explicit `PhaseBDispatchOutcome`."""
    if isinstance(raw, PhaseBDispatchOutcome):
        return raw
    if raw is None or bool(raw):
        return PhaseBDispatchOutcome.SUBMITTED
    return PhaseBDispatchOutcome.DEFERRED_NOT_READY


def session_instant_from_bar(bar: Bar) -> SessionInstant:
    """Construct a `SessionInstant` in `America/New_York` from a Nautilus `Bar`."""
    raw_ns = int(bar.ts_event) if hasattr(bar, "ts_event") and int(bar.ts_event) > 0 else int(bar.ts_init)
    now_et = datetime.fromtimestamp(raw_ns / 1_000_000_000, tz=_ET_ZONE)
    t_et = now_et.time()
    return SessionInstant(
        trading_session=now_et.date(),
        now_et=now_et,
        now_ns=raw_ns,
        is_rth_open=_RTH_OPEN_ET <= t_et < _RTH_CLOSE_ET,
    )


def quantize_stop_down(price: Decimal) -> Decimal:
    """Quantize a stop price downward to the US-equity tick grid."""
    tick = Decimal("0.01") if price >= Decimal("1.00") else Decimal("0.0001")
    return price.quantize(tick, rounding=ROUND_DOWN)


def clamp_wide_disaster_stop(entry_price: Decimal, stop_price: Decimal) -> Decimal:
    """Enforce wide disaster stop distance `<= 15%` below entry price."""
    if entry_price <= Decimal(0):
        return quantize_stop_down(stop_price)
    floor_stop = quantize_stop_down(entry_price * (Decimal(1) - _MAX_DISASTER_STOP_PCT))
    return max(stop_price, floor_stop)


class AdverseDropStatus(StrEnum):
    """Three-state adverse drop classification separating transient data gaps from real floor breaches."""

    CLEAR = "CLEAR"
    DATA_UNAVAILABLE = "DATA_UNAVAILABLE"
    BREACHED = "BREACHED"


def evaluate_adverse_drop(
    current_price: Decimal | None,
    floor_price: Decimal | None,
) -> AdverseDropStatus:
    """Classify `current_price` vs `floor_price` without conflating missing quotes with floor breaches."""
    if floor_price is None:
        return AdverseDropStatus.CLEAR
    if current_price is None or current_price <= Decimal(0):
        return AdverseDropStatus.DATA_UNAVAILABLE
    return AdverseDropStatus.BREACHED if current_price < floor_price else AdverseDropStatus.CLEAR


def is_adverse_drop_breached(
    current_price: Decimal | None,
    floor_price: Decimal | None,
) -> bool:
    """Check Tier-3 intraday adverse drop circuit (`INTRADAY_ADVERSE_DROP_ABORT`), fail-closed on missing price."""
    return evaluate_adverse_drop(current_price, floor_price) is not AdverseDropStatus.CLEAR


def phase_b_bp_reservation_usd(item: LockedEntryItem) -> Decimal:
    """Return conservative buying-power reservation using `max(notional_usd, qty * worst_limit_price)`."""
    base_notional = Decimal(str(item.sizing.notional_usd))
    worst_notional = Decimal(str(item.sizing.qty)) * item.worst_limit_price
    return max(base_notional, worst_notional)


class PortfolioBuyingPowerLedger:
    """Thread-safe account-level buying-power pool shared across all active sleeves (zero Kx double-spend)."""

    def __init__(
        self,
        free_cash_bp_usd: Decimal,
        settlement_mode: AccountSettlementMode = AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT,
    ) -> None:
        self._lock = threading.RLock()
        self._available_usd = max(Decimal(0), free_cash_bp_usd)
        self._settlement_mode = settlement_mode

    @property
    def available_usd(self) -> Decimal:
        with self._lock:
            return self._available_usd

    @property
    def settlement_mode(self) -> AccountSettlementMode:
        with self._lock:
            return self._settlement_mode

    def bind_settlement_mode(self, mode: AccountSettlementMode) -> None:
        with self._lock:
            self._settlement_mode = mode

    def try_reserve(self, amount_usd: Decimal) -> bool:
        req = max(Decimal(0), amount_usd)
        with self._lock:
            if req <= Decimal(0) or req > self._available_usd:
                return False
            self._available_usd -= req
            return True

    def refund(self, amount_usd: Decimal) -> None:
        with self._lock:
            self._available_usd += max(Decimal(0), amount_usd)

    def credit_settled(self, proceeds_usd: Decimal) -> None:
        with self._lock:
            if self._settlement_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT:
                return
            self._available_usd += max(Decimal(0), proceeds_usd)


def _resolve_strategy_adverse_drop_price(
    strategy: BaseArchetypeStrategy,
    now: SessionInstant,
) -> Decimal | None:
    inst = strategy._archetype_config.instrument_id
    cache = getattr(strategy, "cache", None)
    if cache is not None and now.now_ns > 0:
        return resolve_fresh_market_price(
            PriceProbeRequest(
                cache=cache,
                instrument_id=inst,
                side=OrderSide.BUY,
                now_ns=now.now_ns,
                max_age_ns=_ADVERSE_DROP_MAX_AGE_NS,
                purpose=PricePurpose.ADVERSE_DROP_GUARD,
            )
        )
    latest_px = strategy._entry_dispatcher.resolve_latest_market_price(inst)
    return Decimal(str(latest_px)) if latest_px > 0.0 else None


def execute_phase_b_on_strategy(
    strategy: BaseArchetypeStrategy,
    dispatch: PhaseBDispatchOrder,
    now: SessionInstant,
) -> PhaseBDispatchOutcome:
    """Execute a sleeve-approved Phase-B entry exclusively through the per-symbol strategy spine."""
    if strategy._in_warmup or not strategy.is_running():
        return PhaseBDispatchOutcome.DEFERRED_NOT_READY
    inst = strategy._archetype_config.instrument_id
    px_dec = _resolve_strategy_adverse_drop_price(strategy, now)
    drop_status = evaluate_adverse_drop(px_dec, dispatch.adverse_drop_floor_price)
    if drop_status is AdverseDropStatus.DATA_UNAVAILABLE:
        return PhaseBDispatchOutcome.DEFERRED_NOT_READY
    if drop_status is AdverseDropStatus.BREACHED:
        strategy._entry_dispatcher.clear_armed_signal()
        return PhaseBDispatchOutcome.ABORTED_ADVERSE_DROP
    if dispatch.adverse_drop_floor_price is not None:
        strategy._entry_dispatcher.set_exec_param(
            "adverse_drop_floor_price", str(dispatch.adverse_drop_floor_price), inst
        )
    ref_px = float(px_dec) if px_dec is not None and px_dec > Decimal(0) else float(dispatch.item.worst_limit_price)
    daily_atr = max(0.0, float(strategy.resolve_daily_atr_14()))
    cid = strategy._entry_dispatcher.submit_plan_gated_entry(
        PlanGatedEntryRequest(
            order_side=OrderSide.BUY,
            reference_price=ref_px,
            atr=daily_atr,
            limit_price=float(dispatch.item.worst_limit_price),
            quantity=dispatch.item.sizing.qty,
            instrument_id=inst,
            stop_loss_price=float(dispatch.effective_stop_price),
            tags=("COMPOSABLE_SLEEVE", "PHASE_B"),
        )
    )
    return PhaseBDispatchOutcome.SUBMITTED if cid else PhaseBDispatchOutcome.DEFERRED_NOT_READY
