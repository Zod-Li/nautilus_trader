"""Plan item `valid_until` expiry timer and pending entry cancellation coordinator."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from nautilus_trader.quant.contracts.execution_seams import FreezeLatchRequest
from nautilus_trader.quant.contracts.execution_seams import PlanGateBackend
from nautilus_trader.quant.contracts.repository import PlanContractRepository
from nautilus_trader.quant.contracts.time_semantics import compute_wall_clock_expiry_finalize_ns
from nautilus_trader.quant.governance.order_meta_cache import normalize_symbol
from nautilus_trader.quant.governance.order_meta_cache import to_decimal
from nautilus_trader.quant.governance.startup_reconciler import is_entry_order_obj
from nautilus_trader.quant.governance.telemetry_pg_store import TelemetryPgStore


logger = logging.getLogger(__name__)

_NS_PER_SECOND: int = 1_000_000_000
_RECONCILE_DELAY_NS: int = 1_000_000_000
_ITEM_TIMER_PREFIX = "plan_item_expired_"
_RECONCILE_TIMER_PREFIX = "plan_expiry_reconcile_"
_TERMINAL_ORDER_STATUSES: frozenset[str] = frozenset({"DENIED", "REJECTED", "CANCELED", "CANCELLED", "EXPIRED", "FILLED", "VOIDED"})
_SKIP_PLAN_STATUSES: frozenset[str] = frozenset({"EXPIRED", "CANCELLED", "CLOSED", "FILLED"})
_SKIP_CARRY_OVER_STATUSES: frozenset[str] = frozenset({"CARRY_OVER_EXIT_ONLY", "THESIS_INVALIDATED_EXIT"})


@dataclass(frozen=True)
class _ExpiryTarget:
    symbol: str
    item_id: UUID
    valid_until_ns: int


@dataclass(frozen=True)
class _PendingExpiry:
    item_id: UUID
    valid_until_ns: int


@dataclass(frozen=True)
class PlanExpiryHooks:
    """Optional host integration callbacks supplied by `PostgresTelemetryActor`."""

    session_date_resolver: Callable[[], date] | None = None
    on_before_reconcile: Callable[[], None] | None = None
    is_started_resolver: Callable[[], bool] | None = None


def _default_session_date() -> date:
    return datetime.now(UTC).astimezone(ZoneInfo("America/New_York")).date()


def _safe_clock_now_ns(clock: Any | None) -> int:
    if clock is None:
        return 0
    try:
        return int(clock.timestamp_ns())
    except Exception:
        return 0


def _read_clock_timer_names(clock: Any) -> set[str] | None:
    try:
        return set(clock.timer_names())
    except Exception:
        return None


def _cancel_timer_if_active(clock: Any, timer_name: str, active_timers: set[str] | None = None) -> None:
    try:
        known = _read_clock_timer_names(clock) if active_timers is None else active_timers
        if known is None or timer_name in known:
            clock.cancel_timer(timer_name)
    except (AttributeError, KeyError, RuntimeError, ValueError) as exc:
        logger.debug("Plan expiry timer cancel skipped (%s): %s", timer_name, exc)


def _extract_order_status(order: Any) -> str:
    status_str = str(getattr(order, "status", "") or "").upper()
    return status_str.rsplit(".", 1)[-1] if "." in status_str else status_str


def _is_primary_initialized_parent(order: Any) -> bool:
    if bool(getattr(order, "is_primary", False)):
        return True
    cid = str(getattr(order, "client_order_id", "") or "")
    ea_id = getattr(order, "exec_algorithm_id", None)
    spawn_id = getattr(order, "exec_spawn_id", None)
    return ea_id is not None and spawn_id is not None and bool(cid) and str(spawn_id) == cid


def _read_cache_order_bucket(cache: Any, fn_name: str) -> Any:
    fn = getattr(cache, fn_name, None)
    if not callable(fn):
        return ()
    try:
        return fn() or ()
    except Exception:
        return ()


def _collect_cache_orders(cache: Any) -> list[Any]:
    candidates: list[Any] = []
    seen_keys: set[str] = set()
    for fn_name in ("orders_open", "orders_inflight", "orders"):
        for ord_obj in _read_cache_order_bucket(cache, fn_name):
            cid = str(getattr(ord_obj, "client_order_id", "") or "")
            key = cid if cid else f"id:{id(ord_obj)}"
            if key not in seen_keys:
                seen_keys.add(key)
                candidates.append(ord_obj)
    return candidates


def _has_positive_open_entry_leaves(order: Any, norm_sym: str) -> bool:
    if normalize_symbol(getattr(order, "instrument_id", "")) != norm_sym:
        return False
    if not is_entry_order_obj(order) or bool(getattr(order, "is_closed", False)):
        return False
    status_str = _extract_order_status(order)
    if status_str in _TERMINAL_ORDER_STATUSES:
        return False
    if status_str == "INITIALIZED" and _is_primary_initialized_parent(order):
        return False
    return to_decimal(getattr(order, "leaves_qty", None), "0") > Decimal(0)


def count_open_entry_leaves(cache: Any | None, symbol: str) -> int:
    """Count open non-terminal entry orders with positive leaves for `symbol`."""
    norm_sym = normalize_symbol(symbol)
    if not norm_sym or cache is None:
        return 0
    return sum(1 for order in _collect_cache_orders(cache) if _has_positive_open_entry_leaves(order, norm_sym))


def _has_open_non_pending_entry(cache: Any | None, norm_sym: str) -> bool:
    if cache is None:
        return False
    try:
        for ord_obj in cache.orders_open() or ():
            if (
                normalize_symbol(getattr(ord_obj, "instrument_id", "")) == norm_sym
                and is_entry_order_obj(ord_obj)
                and not bool(getattr(ord_obj, "is_closed", False))
                and not bool(getattr(ord_obj, "is_pending_cancel", False))
            ):
                return True
    except Exception as exc:
        logger.warning("Failed inspecting open orders during pending expiry reconcile for %s: %s", norm_sym, exc, exc_info=True)
    return False


def _is_item_eligible_for_expiry_timer(item: Any) -> bool:
    status_str = str(getattr(item, "status", "") or "").strip().upper()
    if status_str in _SKIP_PLAN_STATUSES:
        return False
    trace = getattr(item, "sizing_trace", None)
    trace_co = trace.get("carry_over_status") if isinstance(trace, dict) else None
    co_status = str(getattr(item, "carry_over_status", None) or trace_co or "").strip().upper()
    return co_status not in _SKIP_CARRY_OVER_STATUSES


class PlanExpiryCoordinator:
    """Manages `valid_until` expiry timers and pending entry cancel retries via public snapshots."""

    def __init__(
        self,
        plan_gate: PlanGateBackend | None,
        pg_store: TelemetryPgStore,
        cancel_symbol_entries_callback: Callable[[str], Any] | None = None,
        *,
        plan_repo: PlanContractRepository | None = None,
        hooks: PlanExpiryHooks | None = None,
    ) -> None:
        self._plan_gate: PlanGateBackend | None = plan_gate
        self._pg_store: TelemetryPgStore = pg_store
        self._cancel_symbol_entries_callback: Callable[[str], Any] | None = cancel_symbol_entries_callback
        self._plan_repo: PlanContractRepository | None = plan_repo
        self._hooks: PlanExpiryHooks = hooks or PlanExpiryHooks()
        self._scheduled_expiry_item_ids: set[str] = set()
        self._expiry_targets_by_timer: dict[str, _ExpiryTarget] = {}
        self._pending_expiry_by_symbol: dict[str, _PendingExpiry] = {}

    @property
    def pending_expiry_symbols(self) -> frozenset[str]:
        """Symbols currently awaiting open entry leaves to reach zero before expiry finalization."""
        return frozenset(self._pending_expiry_by_symbol.keys())

    @property
    def scheduled_item_ids(self) -> frozenset[str]:
        """Plan item IDs for which expiry timers or immediate expiry have been scheduled."""
        return frozenset(self._scheduled_expiry_item_ids)

    def set_plan_gate(self, plan_gate: PlanGateBackend | None) -> None:
        """Bind or replace the active `PlanGateBackend`."""
        self._plan_gate = plan_gate

    def set_plan_repo(self, plan_repo: PlanContractRepository | None) -> None:
        """Bind or replace the `PlanContractRepository` used for status persistence."""
        self._plan_repo = plan_repo

    def set_cancel_callback(self, callback: Callable[[str], Any] | None) -> None:
        """Bind or clear the callback invoked to cancel open entries for an expired symbol."""
        self._cancel_symbol_entries_callback = callback

    def clear_state(self) -> None:
        """Clear scheduled item IDs, active expiry targets, and pending symbol retries."""
        self._scheduled_expiry_item_ids.clear()
        self._expiry_targets_by_timer.clear()
        self._pending_expiry_by_symbol.clear()

    def sync_expiry_timers(self, clock: Any | None, cache: Any | None = None) -> None:
        """Schedule `valid_until` expiry alerts for active plan items via `clock.set_time_alert_ns`."""
        if self._plan_gate is None or clock is None:
            return
        items_map = self._plan_gate.plan_items_snapshot() or {}
        now_ns = _safe_clock_now_ns(clock)
        for raw_sym, item in list(items_map.items()):
            sym = normalize_symbol(raw_sym)
            if not sym or not _is_item_eligible_for_expiry_timer(item):
                continue
            item_id_str = str(item.item_id)
            if item_id_str in self._scheduled_expiry_item_ids:
                continue
            self._schedule_or_expire_item(sym, item, now_ns, clock, cache)

    def _schedule_or_expire_item(self, sym: str, item: Any, now_ns: int, clock: Any, cache: Any | None) -> None:
        valid_until = item.risk_envelope.valid_until
        valid_until_ns = int(valid_until.timestamp() * _NS_PER_SECOND)
        finalize_at_ns = compute_wall_clock_expiry_finalize_ns(valid_until_ns)
        item_id_str = str(item.item_id)
        timer_name = f"{_ITEM_TIMER_PREFIX}{item_id_str}"
        target = _ExpiryTarget(symbol=sym, item_id=item.item_id, valid_until_ns=valid_until_ns)
        self._scheduled_expiry_item_ids.add(item_id_str)
        self._expiry_targets_by_timer[timer_name] = target
        if now_ns > 0 and now_ns >= finalize_at_ns:
            self._expiry_targets_by_timer.pop(timer_name, None)
            self._handle_item_expiry(target, cache, clock)
            return
        _cancel_timer_if_active(clock, timer_name)
        try:
            clock.set_time_alert_ns(name=timer_name, alert_time_ns=finalize_at_ns, allow_past=True)
        except Exception as exc:
            logger.warning("Failed to schedule expiry timer %s for %s: %s", timer_name, sym, exc)

    def handle_timer_event(self, timer_name: str, now_ns: int, cache: Any | None, clock: Any | None) -> None:
        """Process a Nautilus clock timer event for expiry triggers and pending retries."""
        if (direct_target := self._expiry_targets_by_timer.pop(timer_name, None)) is not None:
            self._handle_item_expiry(direct_target, cache, clock)
        if now_ns > 0 and self._expiry_targets_by_timer:
            for t_name, target in list(self._expiry_targets_by_timer.items()):
                if now_ns >= compute_wall_clock_expiry_finalize_ns(target.valid_until_ns):
                    self._expiry_targets_by_timer.pop(t_name, None)
                    self._handle_item_expiry(target, cache, clock)
        if self._hooks.on_before_reconcile is not None:
            self._hooks.on_before_reconcile()
        if timer_name.startswith(_RECONCILE_TIMER_PREFIX) or self._pending_expiry_by_symbol:
            self._reconcile_pending_symbols(cache, clock)

    def on_entry_order_terminal(self, symbol: str, cache: Any | None, clock: Any | None) -> None:
        """Finalize pending expiry once all open entry leaves for `symbol` have closed."""
        norm_sym = normalize_symbol(symbol)
        if not norm_sym or norm_sym not in self._pending_expiry_by_symbol:
            return
        if count_open_entry_leaves(cache, norm_sym) != 0:
            return
        pending = self._pending_expiry_by_symbol.pop(norm_sym)
        if clock is not None:
            _cancel_timer_if_active(clock, f"{_RECONCILE_TIMER_PREFIX}{norm_sym}")
        self._pg_store.submit_item_expired(pending.item_id, self._plan_repo, valid_until_ns=pending.valid_until_ns)

    def trigger_pending_cancel_for_entry(self, symbol: str, cache: Any | None, clock: Any | None) -> None:
        """Re-issue cancel callback when an entry order update arrives during pending expiry."""
        norm_sym = normalize_symbol(symbol)
        if not norm_sym or norm_sym not in self._pending_expiry_by_symbol:
            return
        self._invoke_cancel_callback(norm_sym, context="pending_expiry_event")
        self.on_entry_order_terminal(norm_sym, cache, clock)

    def cancel_all_timers(self, clock: Any | None) -> None:
        """Cancel all active item-expiry and pending-reconcile timers on `clock`."""
        if clock is None:
            return
        active_timers = _read_clock_timer_names(clock)
        timer_names = set(self._expiry_targets_by_timer.keys())
        for sym in list(self._pending_expiry_by_symbol.keys()):
            timer_names.add(f"{_RECONCILE_TIMER_PREFIX}{sym}")
        if active_timers is not None:
            for t_name in active_timers:
                if t_name.startswith("plan_expiry_") or t_name.startswith(_ITEM_TIMER_PREFIX):
                    timer_names.add(t_name)
        for timer_name in timer_names:
            _cancel_timer_if_active(clock, timer_name, active_timers=active_timers)

    def _handle_item_expiry(self, target: _ExpiryTarget, cache: Any | None, clock: Any | None) -> None:
        norm_sym = normalize_symbol(target.symbol)
        if not norm_sym:
            return
        if self._plan_gate is not None:
            mark_fn = getattr(self._plan_gate, "mark_item_expired", None)
            if callable(mark_fn):
                mark_fn(norm_sym)
        self._invoke_cancel_callback(norm_sym, context="plan_item_expiry")
        if count_open_entry_leaves(cache, norm_sym) > 0:
            self._pending_expiry_by_symbol[norm_sym] = _PendingExpiry(item_id=target.item_id, valid_until_ns=target.valid_until_ns)
            self._schedule_pending_reconcile(norm_sym, clock)
            return
        self._pending_expiry_by_symbol.pop(norm_sym, None)
        self._pg_store.submit_item_expired(target.item_id, self._plan_repo, valid_until_ns=target.valid_until_ns)

    def _reconcile_pending_symbols(self, cache: Any | None, clock: Any | None) -> None:
        for pend_sym in list(self._pending_expiry_by_symbol.keys()):
            self.on_entry_order_terminal(pend_sym, cache, clock)
            if (
                pend_sym in self._pending_expiry_by_symbol
                and _has_open_non_pending_entry(cache, pend_sym)
                and self._cancel_symbol_entries_callback is not None
            ):
                self._invoke_cancel_callback(pend_sym, context="pending_expiry_reconcile")
                self.on_entry_order_terminal(pend_sym, cache, clock)
            if pend_sym in self._pending_expiry_by_symbol:
                self._schedule_pending_reconcile(pend_sym, clock)

    def _schedule_pending_reconcile(self, norm_sym: str, clock: Any | None) -> None:
        is_started = bool(self._hooks.is_started_resolver()) if self._hooks.is_started_resolver is not None else True
        if not norm_sym or not is_started or norm_sym not in self._pending_expiry_by_symbol:
            return
        now_ns = _safe_clock_now_ns(clock)
        if clock is None or now_ns <= 0:
            return
        timer_name = f"{_RECONCILE_TIMER_PREFIX}{norm_sym}"
        _cancel_timer_if_active(clock, timer_name)
        try:
            clock.set_time_alert_ns(name=timer_name, alert_time_ns=now_ns + _RECONCILE_DELAY_NS, allow_past=True)
        except (AttributeError, RuntimeError, TypeError, ValueError) as exc:
            logger.warning("Expiry reconcile timer schedule failed (%s): %s", timer_name, exc)

    def _invoke_cancel_callback(self, norm_sym: str, context: str) -> None:
        if self._cancel_symbol_entries_callback is None:
            return
        try:
            self._cancel_symbol_entries_callback(norm_sym)
        except Exception as exc:
            logger.error("cancel_symbol_entries_callback failed for %s (%s): %s", norm_sym, context, exc, exc_info=True)
            self._escalate_cancel_failure(norm_sym, exc, context)

    def _escalate_cancel_failure(self, norm_sym: str, exc: Exception, context: str) -> None:
        reason = f"EXPIRY_CANCEL_CALLBACK_FAILED:{norm_sym}:{context}:{exc}"
        if self._plan_gate is not None:
            try:
                self._plan_gate.latch_entry_freeze(FreezeLatchRequest(reason=reason, updated_by=f"nautilus:telemetry_actor:{context}"))
            except Exception as freeze_exc:
                logger.error("Failed tripping ENTRY_FREEZE (expiry cancel failure for %s (%s)): %s", norm_sym, context, freeze_exc)
        session_date = self._hooks.session_date_resolver() if self._hooks.session_date_resolver is not None else _default_session_date()
        self._pg_store.submit_expiry_cancel_alert(norm_sym, context, reason, session_date, error_detail=str(exc))
