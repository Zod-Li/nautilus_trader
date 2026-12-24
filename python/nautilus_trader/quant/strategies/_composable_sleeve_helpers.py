"""Internal helpers for `ComposableSleeveStrategy` Phase-B execution and single-ownership dispatch."""

from __future__ import annotations

import logging
import threading
import time as _time_mod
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
from nautilus_trader.quant.contracts.ports import BrokerAccountSnapshot
from nautilus_trader.quant.contracts.ports import BrokerPositionProbe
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
    from nautilus_trader.quant.strategies.composable_sleeve_executor import ComposableSleeveDeps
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
        *,
        cash_reserve_pct: Decimal = Decimal(0),
    ) -> None:
        self._lock = threading.RLock()
        self._available_usd = max(Decimal(0), free_cash_bp_usd)
        self._settlement_mode = settlement_mode
        self._cash_reserve_pct = max(Decimal(0), min(Decimal(1), cash_reserve_pct))
        self._live_ceiling_usd: Decimal | None = None
        self._settled_cash_ceiling_usd: Decimal | None = None
        self._last_credit_ns: int = 0

    @property
    def available_usd(self) -> Decimal:
        with self._lock:
            return self._available_usd

    @property
    def settlement_mode(self) -> AccountSettlementMode:
        with self._lock:
            return self._settlement_mode

    def bind_settlement_mode(
        self,
        mode: AccountSettlementMode,
        *,
        cash_reserve_pct: Decimal | None = None,
    ) -> None:
        with self._lock:
            if mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT:
                self._settlement_mode = mode
            if cash_reserve_pct is not None:
                self._cash_reserve_pct = max(Decimal(0), min(Decimal(1), cash_reserve_pct))

    def reconcile_live_ceiling(
        self,
        live_free_bp_usd: Decimal,
        *,
        settled_cash_usd: Decimal | None = None,
    ) -> Decimal:
        """Monotonically tighten (only-decrease) available BP against a live broker ceiling."""
        with self._lock:
            capped = max(Decimal(0), live_free_bp_usd)
            if self._settlement_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT and settled_cash_usd is not None:
                sc = max(Decimal(0), settled_cash_usd)
                self._settled_cash_ceiling_usd = (
                    sc if self._settled_cash_ceiling_usd is None else min(self._settled_cash_ceiling_usd, sc)
                )
                capped = min(capped, self._settled_cash_ceiling_usd)
            self._live_ceiling_usd = (
                capped if self._live_ceiling_usd is None else min(self._live_ceiling_usd, capped)
            )
            self._available_usd = min(self._available_usd, self._live_ceiling_usd)
            return self._available_usd

    def reconcile_account_snapshot(self, snap: BrokerAccountSnapshot) -> Decimal:
        """Tighten settlement mode and BP ceiling from a live `/v2/account` snapshot (only-decrease)."""
        with self._lock:
            if snap.account_type == "CASH":
                self._settlement_mode = AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
            is_cash = self._settlement_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
            if not is_cash and snap.observed_at_ns < self._last_credit_ns:
                return self._available_usd
            reserve = max(Decimal(0), snap.equity * self._cash_reserve_pct)
            eff_cash = min(snap.cash, snap.settled_cash) if is_cash else snap.cash
            live_free = max(Decimal(0), min(eff_cash, snap.buying_power) - reserve)
            settled_cap = max(Decimal(0), snap.settled_cash - reserve) if is_cash else None
            return self.reconcile_live_ceiling(live_free, settled_cash_usd=settled_cap)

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
            if self._live_ceiling_usd is not None:
                self._available_usd = min(self._available_usd, self._live_ceiling_usd)
            if (
                self._settlement_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
                and self._settled_cash_ceiling_usd is not None
            ):
                self._available_usd = min(self._available_usd, self._settled_cash_ceiling_usd)

    def credit_settled(self, proceeds_usd: Decimal) -> None:
        with self._lock:
            if self._settlement_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT:
                return
            delta = max(Decimal(0), proceeds_usd)
            if delta <= Decimal(0):
                return
            self._available_usd += delta
            if self._live_ceiling_usd is not None:
                self._live_ceiling_usd += delta
            self._last_credit_ns = _time_mod.time_ns()


def clamp_released_bp_from_account_snapshot(
    released_bp: Decimal,
    settlement_mode: AccountSettlementMode,
    snap: BrokerAccountSnapshot,
    *,
    cash_reserve_pct: Decimal = Decimal(0),
) -> tuple[Decimal, AccountSettlementMode]:
    """Clamp fallback sleeve BP and promote settlement mode monotonically from `/v2/account`."""
    next_mode = (
        AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
        if snap.account_type == "CASH"
        else settlement_mode
    )
    is_cash = next_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
    eff_cash = min(snap.cash, snap.settled_cash) if is_cash else snap.cash
    pct = max(Decimal(0), min(Decimal(1), cash_reserve_pct))
    reserve = max(Decimal(0), snap.equity * pct)
    live_cap = max(Decimal(0), min(eff_cash, snap.buying_power) - reserve)
    return min(released_bp, live_cap), next_mode


def credit_settled_proceeds_for_sleeve(
    probe: BrokerPositionProbe,
    settlement_mode: AccountSettlementMode,
    ledger: PortfolioBuyingPowerLedger | None,
    released_bp: Decimal,
    proceeds_usd: Decimal,
) -> tuple[Decimal, int | None]:
    """Credit settled Phase-A proceeds and invalidate cached `/v2/account` on non-cash proceeds."""
    delta = max(Decimal(0), proceeds_usd)
    is_cash = settlement_mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
    if ledger is not None:
        ledger.credit_settled(delta)
    elif not is_cash:
        released_bp += delta
    if delta > Decimal(0) and not is_cash:
        probe.invalidate_account_cache()
        return released_bp, _time_mod.time_ns()
    return released_bp, None


def apply_sleeve_live_account_bp_guard(
    deps: ComposableSleeveDeps,
    now: SessionInstant,
    release_et: time,
    sleeve_label: str,
    bp_and_credit: tuple[Decimal, int],
) -> tuple[bool, Decimal, AccountSettlementMode, Decimal]:
    """Run live `/v2/account` guard for a sleeve and return `(ok, next_bp, next_mode, avail_bp)`."""
    released_bp, last_credit_ns = bp_and_credit
    state = (released_bp, deps.settlement_mode, deps.buying_power_ledger, deps.cash_reserve_pct, last_credit_ns)
    ok, next_bp, next_mode = reconcile_phase_b_live_account_bp(deps.probe, now, release_et, sleeve_label, state)
    avail_bp = deps.buying_power_ledger.available_usd if deps.buying_power_ledger is not None else next_bp
    return ok, next_bp, next_mode, avail_bp


def reconcile_phase_b_live_account_bp(
    probe: BrokerPositionProbe,
    now: SessionInstant,
    release_et: time,
    sleeve_label: str,
    state: tuple[Decimal, AccountSettlementMode, PortfolioBuyingPowerLedger | None, Decimal, int],
) -> tuple[bool, Decimal, AccountSettlementMode]:
    """Probe `/v2/account` at `>= release_et` and tighten BP/mode monotonically (fail-closed defer)."""
    released_bp, mode, ledger, reserve_pct, last_credit_ns = state
    ok, snap = probe_phase_b_live_account(probe, now, release_et, sleeve_label)
    if not ok:
        return False, released_bp, mode
    if snap is None:
        return True, released_bp, mode
    next_mode = (
        AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
        if snap.account_type == "CASH"
        else mode
    )
    if ledger is not None:
        ledger.reconcile_account_snapshot(snap)
        return True, released_bp, next_mode
    if next_mode is not AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT and snap.observed_at_ns < last_credit_ns:
        return True, released_bp, next_mode
    clamped_bp, next_mode = clamp_released_bp_from_account_snapshot(
        released_bp, mode, snap, cash_reserve_pct=reserve_pct
    )
    return True, clamped_bp, next_mode


def probe_phase_b_live_account(
    probe: BrokerPositionProbe,
    now: SessionInstant,
    release_et: time,
    sleeve_label: str,
) -> tuple[bool, BrokerAccountSnapshot | None]:
    """Query `probe.probe_account()` at `>= release_et`; return `(ok, snap)` fail-closed."""
    if not (now.is_rth_open and now.now_et.time() >= release_et):
        return True, None
    try:
        snap = probe.probe_account()
    except (ProbeUnavailable, OSError, TimeoutError, RuntimeError) as exc:
        _log.warning(
            "ComposableSleeveStrategy(%s) Phase-B account probe failed (fail-closed defer): %s",
            sleeve_label,
            exc,
        )
        return False, None
    if snap is None:
        return True, None
    if not isinstance(snap, BrokerAccountSnapshot):
        _log.warning(
            "ComposableSleeveStrategy(%s) Phase-B account probe returned invalid type=%s (fail-closed defer)",
            sleeve_label,
            type(snap).__name__,
        )
        return False, None
    return True, snap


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
