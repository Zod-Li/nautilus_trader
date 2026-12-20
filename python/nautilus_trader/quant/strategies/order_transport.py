"""Thread-safe Nautilus order transport, handle caching, clocks, and cancel safety."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from nautilus_trader.common import OrderFactory
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.quant.contracts.execution_seams import CancelDispatchOutcome
from nautilus_trader.quant.contracts.execution_seams import CancelFailureContext
from nautilus_trader.quant.contracts.execution_seams import CancelThreadContext
from nautilus_trader.quant.governance.bounded_collections import MAX_TRACKED_ORDER_HISTORY
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoDict
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoList
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoSet
from nautilus_trader.quant.strategies.cache_price_and_tca import normalized_order_status
from nautilus_trader.quant.strategies.cache_price_and_tca import query_cache_order_keys
from nautilus_trader.quant.strategies.cancel_tracker import SafeCancelOrderTracker
from nautilus_trader.quant.strategies.protective_stop_models import ModifyDispatchStatus
from nautilus_trader.quant.strategies.strategy_config import _to_decimal


logger = logging.getLogger(__name__)

_NY_TZ = ZoneInfo("America/New_York")
_MIN_VALID_EPOCH_NS = 100_000_000_000_000_000
_TERMINAL_FAILURE_STATUSES = frozenset({"CANCELED", "EXPIRED", "DENIED", "REJECTED"})
_NON_LIVE_MODIFY_STATUSES = frozenset({"DENIED", "REJECTED", "CANCELED", "EXPIRED", "FILLED"})


def _cid_str(obj: Any) -> str:
    return str(getattr(obj, "client_order_id", obj) or "")


def _epoch_ns_to_ny_datetime(ts_ns: int) -> datetime:
    dt_utc = datetime.fromtimestamp(ts_ns / 1e9, tz=UTC) if ts_ns > _MIN_VALID_EPOCH_NS else datetime.now(UTC)
    return dt_utc.astimezone(_NY_TZ)


def _is_open_sibling_order(sib: Any, cid: str, prefix: str) -> bool:
    sib_cid = str(getattr(sib, "client_order_id", "") or "")
    return (
        sib_cid != cid
        and sib_cid.startswith(prefix)
        and not bool(getattr(sib, "is_closed", False))
        and _to_decimal(getattr(sib, "leaves_qty", None), "0") > Decimal(0)
    )


def _resolve_cancel_order_arg(order_or_cid: Any, cid_s: str) -> Any:
    cid_val = getattr(order_or_cid, "client_order_id", order_or_cid)
    if isinstance(cid_val, ClientOrderId):
        return cid_val
    return ClientOrderId(cid_s) if cid_s else order_or_cid


@dataclass(frozen=True)
class OrderTransportCallbacks:
    """Explicit callbacks decoupling `StrategyOrderTransport` from strategy collaborators."""

    on_cancel_failure_freeze: Callable[[CancelFailureContext], None]
    on_order_canceled: Callable[[Any], None]
    is_tracked_stop: Callable[[str], bool]
    lookup_tracked_stop_order: Callable[[str], Any | None]
    before_cross_thread_flush: Callable[[], None]
    symbol_resolver: Callable[[], str]


class StrategyOrderTransport:
    """Thread-safe Nautilus transport for handles, timers, submit/modify/cancel, and cache lookups."""

    def __init__(
        self,
        strategy: Any,
        callbacks: OrderTransportCallbacks,
        max_history: int = MAX_TRACKED_ORDER_HISTORY,
    ) -> None:
        self._strategy = strategy
        self._callbacks = callbacks
        self._owner_tid: int = threading.get_ident()
        self._owner_loop: Any | None = None
        self._factory: OrderFactory | None = None
        self._clock: Any | None = None
        self._registered: bool = False
        self._in_submit: bool = False
        self._in_cancel: bool = False
        self._xthread_submits: list[Any] = []
        self._xthread_cancels: list[Any] = []
        self._reentrant_orders: list[Any] = []
        self._reentrant_cancels: list[Any] = []
        self._submitted_cids: list[str] = _BoundedFifoList(max_history)
        self._orders_by_cid: dict[str, Any] = _BoundedFifoDict(max_history)
        self._orders_audit: list[Any] = _BoundedFifoList(max_history)
        self._managed_cids: set[str] = _BoundedFifoSet(max_history)
        self._side_by_cid: dict[str, tuple[str, OrderSide]] = _BoundedFifoDict(max_history)
        self._modified_audit: list[dict[str, Any]] = _BoundedFifoList(max_history)
        self._filled_cids: set[str] = _BoundedFifoSet(max_history)
        self._denied_cids: set[str] = _BoundedFifoSet(max_history)
        self._rejected_cids: set[str] = _BoundedFifoSet(max_history)
        self._cancel_tracker = SafeCancelOrderTracker(on_cancel_failure=callbacks.on_cancel_failure_freeze)

    def bind_owner_thread(self, thread_id: int | None = None) -> None:
        self._owner_tid = threading.get_ident() if thread_id is None else int(thread_id)

    def is_owner_thread(self) -> bool:
        return threading.get_ident() == self._owner_tid

    def owner_loop(self) -> Any | None:
        return self._owner_loop

    @property
    def submitted_order_ids(self) -> list[str]:
        return list(self._submitted_cids)

    @property
    def submitted_orders(self) -> list[Any]:
        return [self._orders_by_cid[c] for c in self._submitted_cids if c in self._orders_by_cid]

    @property
    def canceled_order_ids_audit(self) -> list[str]:
        return self._cancel_tracker.terminal_canceled_audit

    @property
    def has_pending_cross_thread_work(self) -> bool:
        return bool(self._xthread_cancels or self._xthread_submits)

    def _safe_attr(self, attr: str) -> Any | None:
        try:
            return getattr(self._strategy, attr, None)
        except (AttributeError, RuntimeError) as exc:
            logger.debug("Skipping %s handle sync: %s", attr, exc)
            return None

    def sync_engine_handles(self) -> None:
        if not self.is_owner_thread():
            return
        if self._safe_attr("trader_id") is not None:
            self._registered = True
        if self._factory is None and (of := self._safe_attr("order_factory")) is not None:
            self._factory = of
        if (clk := self._safe_attr("clock")) is not None:
            self._clock = clk
        try:
            self._owner_loop = asyncio.get_running_loop()
        except RuntimeError as exc:
            logger.debug("No running loop during handle sync: %s", exc)

    def get_order_factory(self) -> OrderFactory:
        if self._factory is not None:
            return self._factory
        if self.is_owner_thread():
            try:
                of = self._strategy.order_factory
                if of is not None:
                    self._factory = of
                    if (clk := self._safe_attr("clock")) is not None:
                        self._clock = clk
                    return of
            except (AttributeError, RuntimeError) as exc:
                logger.debug("Order factory lookup failed: %s", exc)
        return self._strategy.order_factory

    def is_trader_registered(self) -> bool:
        if not self.is_owner_thread():
            return False
        try:
            if getattr(self._strategy, "trader_id", None) is not None:
                self._registered = True
                return True
        except RuntimeError as exc:
            if "already borrowed" in str(exc).lower():
                return self._registered
        except (AttributeError, TypeError) as exc:
            logger.debug("Trader probe skipped: %s", exc)
        return self._registered

    def owner_cache(self) -> Any | None:
        if not self.is_owner_thread():
            return None
        try:
            return getattr(self._strategy, "cache", None)
        except RuntimeError:
            return None

    def registered_owner_cache(self) -> Any | None:
        return self.owner_cache() if self.is_trader_registered() else None

    def release_runtime_handles(self) -> None:
        self._factory = None
        self._clock = None

    def resolve_timer_clock(self) -> Any | None:
        try:
            clk = getattr(self._strategy, "clock", None)
        except Exception:
            clk = None
        return self._clock if clk is None else clk

    def capture_clock_ns(self) -> int:
        if not self.is_owner_thread():
            return 0
        clk = self.resolve_timer_clock()
        if clk is None or not hasattr(clk, "timestamp_ns"):
            return 0
        try:
            return int(clk.timestamp_ns() or 0)
        except (AttributeError, RuntimeError, TypeError, ValueError) as exc:
            logger.debug("Clock capture skipped: %s", exc)
            return 0

    def current_clock_ns(self) -> int:
        clk = self.resolve_timer_clock()
        if clk is None or not hasattr(clk, "timestamp_ns"):
            return 0
        try:
            return max(0, int(clk.timestamp_ns() or 0))
        except Exception:
            return 0

    def cancel_named_timer(self, timer_name: str | None) -> None:
        if not timer_name or not self.is_owner_thread():
            return
        clk = self.resolve_timer_clock()
        if clk is None or not hasattr(clk, "cancel_timer"):
            return
        try:
            clk.cancel_timer(timer_name)
        except (AttributeError, KeyError, RuntimeError, ValueError) as exc:
            logger.debug("Timer cancel skipped (%s): %s", timer_name, exc)

    def _arm_clock_timer(
        self, timer_name: str, compute_ns: Callable[[Any], int | None], callback: Callable[[object], None], label: str
    ) -> None:
        if not timer_name or not self.is_owner_thread():
            return
        try:
            clk = self.resolve_timer_clock()
            if clk is None or not hasattr(clk, "set_time_alert_ns"):
                return
            alert_ns = compute_ns(clk)
            if alert_ns is None:
                return
            self.cancel_named_timer(timer_name)
            clk.set_time_alert_ns(name=timer_name, alert_time_ns=alert_ns, callback=callback)
        except Exception as exc:
            logger.debug("Skipping %s (%s): %s", label, timer_name, exc)

    def schedule_ttl_timer(self, alert_name: str, delay_ns: int, callback: Callable[[object], None]) -> None:
        def _target_ns(_clk: Any) -> int:
            now = self.capture_clock_ns()
            return (now if now > 0 else int(time.time() * 1_000_000_000)) + max(1, int(delay_ns))

        self._arm_clock_timer(alert_name, _target_ns, callback, "safe-exit TTL timer")

    def schedule_ack_timeout(self, timer_name: str, delay_secs: float, callback: Callable[[object], None]) -> None:
        def _target_ns(clk: Any) -> int:
            raw = clk.timestamp_ns() if hasattr(clk, "timestamp_ns") else None
            now = max(0, int(raw)) if raw is not None else int(time.time() * 1_000_000_000)
            return now + max(1, int(float(delay_secs) * 1_000_000_000))

        self._arm_clock_timer(timer_name, _target_ns, callback, "ACK timeout timer")

    def is_rth_open_ts(self, ts_ns: int | None = None, fallback_ts_ns: int = 0) -> bool:
        resolved_ns = int(ts_ns or 0)
        if resolved_ns <= 0 and self.is_owner_thread():
            resolved_ns = self.current_clock_ns()
        if resolved_ns <= 0:
            resolved_ns = int(fallback_ts_ns or 0)
        ny_dt = _epoch_ns_to_ny_datetime(resolved_ns)
        return ny_dt.weekday() < 5 and (9 * 60 + 30) <= (ny_dt.hour * 60 + ny_dt.minute) < (16 * 60)

    def schedule_rth_open_timer(self, alert_name: str, callback: Callable[[object], None]) -> None:
        def _target_ns(clk: Any) -> int | None:
            now_ns = int(clk.timestamp_ns() or 0) if hasattr(clk, "timestamp_ns") else 0
            ny_now = _epoch_ns_to_ny_datetime(now_ns)
            rth_ny = ny_now.replace(hour=9, minute=30, second=0, microsecond=0)
            return None if ny_now >= rth_ny else int(rth_ny.astimezone(UTC).timestamp() * 1_000_000_000)

        self._arm_clock_timer(alert_name, _target_ns, callback, "RTH open thesis exit timer")

    def record_submitted_order(self, cid: str, instrument_id: InstrumentId, order_side: OrderSide) -> None:
        self._side_by_cid[cid] = (str(instrument_id), order_side)
        self._submitted_cids.append(cid)

    def lookup_order_side(self, cid: str) -> tuple[str, OrderSide] | None:
        tracked = self._side_by_cid.get(cid)
        if tracked is None and "-E" in cid:
            tracked = self._side_by_cid.get(cid.rsplit("-E", 1)[0])
        return tracked

    def mark_order_filled(self, cid: str) -> None:
        if cid:
            self._filled_cids.add(cid)

    def is_order_filled(self, cid: str) -> bool:
        return bool(cid and cid in self._filled_cids)

    def mark_terminal_canceled(self, cid: str) -> None:
        self._cancel_tracker.mark_terminal_canceled(cid)

    def record_terminal_ids(self, cids: tuple[str, ...], norm_status: str) -> None:
        if norm_status == "DENIED":
            self._denied_cids.update(cids)
        elif norm_status == "REJECTED":
            self._rejected_cids.update(cids)

    def _drain_reentrant_after_submit(self) -> None:
        if self._reentrant_cancels:
            cancels = list(self._reentrant_cancels)
            self._reentrant_cancels.clear()
            for q_cancel in cancels:
                self.cancel_single_order_safely(q_cancel)
        if not self._in_cancel and self._reentrant_orders:
            orders = list(self._reentrant_orders)
            self._reentrant_orders.clear()
            for q_order in orders:
                self.submit_order_safely(q_order)

    def submit_order_safely(self, order: Any) -> None:
        cid = str(order.client_order_id)
        self._managed_cids.add(cid)
        self._orders_by_cid[cid] = order
        if order not in self._orders_audit:
            self._orders_audit.append(order)
        if not self.is_owner_thread():
            self._xthread_submits.append(order)
            return
        if self._in_cancel or self._in_submit:
            self._reentrant_orders.append(order)
            return
        self.sync_engine_handles()
        prev_in_submit, self._in_submit = self._in_submit, True
        try:
            self._strategy.submit_order(order)
        except RuntimeError as exc:
            msg = str(exc).lower()
            if "already borrowed" in msg:
                self._reentrant_orders.append(order)
                return
            if "not registered" not in msg:
                raise
        finally:
            self._in_submit = prev_in_submit
            if not self._in_submit:
                self._drain_reentrant_after_submit()

    def flush_cross_thread_orders(self) -> None:
        if not self.is_owner_thread():
            return
        if self.has_pending_cross_thread_work:
            self._callbacks.before_cross_thread_flush()
        while self._xthread_cancels:
            self.cancel_single_order_safely(self._xthread_cancels.pop(0))
        while self._xthread_submits:
            self.submit_order_safely(self._xthread_submits.pop(0))

    def modify_order_safely(
        self,
        order_or_cid: Any,
        *,
        quantity: Quantity | None = None,
        price: Price | None = None,
        trigger_price: Price | None = None,
    ) -> bool:
        cid_s = _cid_str(order_or_cid)
        self._modified_audit.append({
            "order": order_or_cid, "client_order_id": cid_s,
            "quantity": quantity, "price": price, "trigger_price": trigger_price, "params": None,
        })
        if not self.is_owner_thread() or not self.is_trader_registered():
            return False
        raw_cid = getattr(order_or_cid, "client_order_id", None)
        cid_obj = raw_cid if isinstance(raw_cid, ClientOrderId) else ClientOrderId(cid_s)
        try:
            return self._strategy.modify_order(cid_obj, quantity=quantity, price=price, trigger_price=trigger_price) is not False
        except TypeError:
            try:
                return self._strategy.modify_order(order_or_cid, quantity=quantity, price=price, trigger_price=trigger_price) is not False
            except Exception as exc:
                logger.warning("modify_order fallback failed for %s: %s", cid_s, exc)
                return False
        except Exception as exc:
            logger.warning("modify_order failed for %s: %s", cid_s, exc)
            return False

    def dispatch_modify_order(self, order_or_cid: object, quantity: Quantity, trigger_price: Price) -> ModifyDispatchStatus:
        cached = self.lookup_order_in_cache(order_or_cid)
        if cached is not None and (
            bool(getattr(cached, "is_closed", False)) or normalized_order_status(cached) in _NON_LIVE_MODIFY_STATUSES
        ):
            return ModifyDispatchStatus.ORDER_NOT_LIVE
        mod_res = self.modify_order_safely(order_or_cid, quantity=quantity, trigger_price=trigger_price)
        return ModifyDispatchStatus.DISPATCH_FAILED if mod_res is False else ModifyDispatchStatus.DISPATCHED

    def _should_skip_initialized_cancel(self, cid_s: str) -> bool:
        if not (self.is_trader_registered() and cid_s):
            return False
        tracked = self._orders_by_cid.get(cid_s) or self._callbacks.lookup_tracked_stop_order(cid_s)
        try:
            cached = self._strategy.cache.order(ClientOrderId(cid_s))
            return bool(
                cached is not None
                and normalized_order_status(cached) == "INITIALIZED"
                and (
                    self._callbacks.is_tracked_stop(cid_s)
                    or (tracked is not None and normalized_order_status(tracked) != "INITIALIZED")
                )
            )
        except (AttributeError, KeyError, RuntimeError) as exc:
            logger.debug("Cancel cache pre-check skipped (%s): %s", cid_s, exc)
            return False

    def _prepare_cancel_dispatch(self, order_or_cid: Any, cid_s: str) -> bool:
        if not self.is_owner_thread():
            self._cancel_tracker.request_cancel(cid_s, context=CancelThreadContext.OFF_THREAD)
            self._xthread_cancels.append(order_or_cid)
            return False
        if self._in_submit and self.is_trader_registered():
            self._cancel_tracker.request_cancel(cid_s, context=CancelThreadContext.OWNER_IN_SUBMIT)
            self._reentrant_cancels.append(order_or_cid)
            return False
        outcome = self._cancel_tracker.request_cancel(cid_s, context=CancelThreadContext.OWNER_READY)
        if outcome in (CancelDispatchOutcome.ALREADY_TERMINAL, CancelDispatchOutcome.FAILED_FROZEN):
            return False
        return not self._should_skip_initialized_cancel(cid_s)

    def _drain_after_cancel_call(self, cid_s: str) -> None:
        cache_obj = self.owner_cache() if (cid_s and self.is_trader_registered()) else None
        if cache_obj is not None:
            cached = cache_obj.order(ClientOrderId(cid_s))
            if cached is not None and normalized_order_status(cached) == "CANCELED":
                self._callbacks.on_order_canceled(cached)
        if self._reentrant_orders:
            pending = list(self._reentrant_orders)
            self._reentrant_orders.clear()
            for q_order in pending:
                self.submit_order_safely(q_order)

    def cancel_single_order_safely(self, order_or_cid: Any) -> None:
        cid_s = _cid_str(order_or_cid)
        if not self._prepare_cancel_dispatch(order_or_cid, cid_s):
            return
        prev_in_cancel, self._in_cancel = self._in_cancel, True
        reentrant_borrowed = False
        try:
            self._strategy.cancel_order(_resolve_cancel_order_arg(order_or_cid, cid_s))
        except RuntimeError as exc:
            if "already borrowed" in str(exc).lower():
                reentrant_borrowed = True
            else:
                self._cancel_tracker.record_failure(symbol=self._callbacks.symbol_resolver(), client_order_id=cid_s, reason=str(exc))
                raise
        except Exception as exc:
            self._cancel_tracker.record_failure(symbol=self._callbacks.symbol_resolver(), client_order_id=cid_s, reason=str(exc))
            raise
        finally:
            self._in_cancel = prev_in_cancel
            if reentrant_borrowed:
                self._reentrant_cancels.append(order_or_cid)
            elif not self._in_cancel:
                self._drain_after_cancel_call(cid_s)

    def lookup_order_in_cache(self, cid_or_order: Any) -> Any | None:
        if cid_or_order is None or not self.is_trader_registered():
            return None
        cid_s = _cid_str(cid_or_order)
        cache_obj = self.owner_cache() if cid_s else None
        return None if cache_obj is None else query_cache_order_keys(cache_obj, cid_or_order, cid_s)

    def lookup_order(self, cid_or_order: object) -> object | None:
        found = self.lookup_order_in_cache(cid_or_order)
        if found is not None or self.is_trader_registered() or cid_or_order is None:
            return found
        cid_s = _cid_str(cid_or_order)
        return self._orders_by_cid.get(cid_s) if cid_s else None

    def lookup_order_status(self, cid: str) -> tuple[str, Decimal]:
        clean = str(cid or "").strip()
        if not clean:
            return ("", Decimal(0))
        cached = self.lookup_order_in_cache(self._callbacks.lookup_tracked_stop_order(clean) or clean)
        if cached is None:
            return ("FILLED", Decimal(0)) if clean in self._filled_cids else ("", Decimal(0))
        status_s = normalized_order_status(cached)
        if clean in self._filled_cids and not status_s:
            status_s = "FILLED"
        return (status_s, _to_decimal(getattr(cached, "filled_qty", 0), "0"))

    def list_open_and_inflight_orders(self, instrument_id: InstrumentId) -> tuple[object, ...]:
        cache_obj = self.owner_cache()
        if cache_obj is None:
            return ()
        try:
            orders = list(cache_obj.orders_open(instrument_id=instrument_id) or []) + list(cache_obj.orders_inflight(instrument_id=instrument_id) or [])
        except Exception:
            return ()
        canceled = self._cancel_tracker.terminal_canceled_audit
        return tuple(o for o in orders if str(getattr(o, "client_order_id", "") or "") not in canceled)

    def _lookup_effective_order(self, cid: str) -> Any | None:
        order_obj = self._orders_by_cid.get(cid)
        cached = self.lookup_order_in_cache(cid if order_obj is None else order_obj)
        return cached if cached is not None else order_obj

    def is_order_denied_or_rejected(self, cid: str) -> bool:
        if not cid or cid in self._denied_cids or cid in self._rejected_cids:
            return True
        eff_obj = self._lookup_effective_order(cid)
        if eff_obj is not None:
            if normalized_order_status(eff_obj) in _TERMINAL_FAILURE_STATUSES:
                return True
            if "-E" in cid and not bool(getattr(eff_obj, "is_closed", False)):
                return False
        base_cid = cid.rsplit("-E", 1)[0] if "-E" in cid else cid
        return base_cid in self._denied_cids or base_cid in self._rejected_cids

    def _has_open_sibling_exec_order(self, cid: str, base_cid: str) -> bool:
        cache_obj = self.registered_owner_cache()
        if cache_obj is None:
            return False
        try:
            open_orders = list(cache_obj.orders_open() or ()) + list(cache_obj.orders_inflight() or ())
        except Exception:
            return False
        prefix = f"{base_cid}-E"
        return any(_is_open_sibling_order(sib, cid, prefix) for sib in open_orders)

    def is_parent_open_for_child_terminal(self, cid: str, base_cid: str, norm_status: str) -> bool:
        if "-E" not in cid or (norm_status not in _TERMINAL_FAILURE_STATUSES and norm_status != "FILLED"):
            return False
        parent = self.lookup_order_in_cache(base_cid)
        if parent is not None and not bool(getattr(parent, "is_closed", False)):
            if _to_decimal(getattr(parent, "leaves_qty", None), "0") > Decimal(0):
                return True
        return self._has_open_sibling_exec_order(cid, base_cid)

    def is_exit_order_closed(self, cid: str, leaves_dec: Decimal | None) -> bool:
        if leaves_dec is not None and leaves_dec <= Decimal(0):
            return True
        cached = self.lookup_order_in_cache(cid)
        if cached is None:
            return False
        if getattr(cached, "is_closed", False):
            return True
        if (raw_leaves := getattr(cached, "leaves_qty", None)) is not None:
            return _to_decimal(raw_leaves.as_decimal() if hasattr(raw_leaves, "as_decimal") else raw_leaves, "0") <= Decimal(0)
        if getattr(cached, "quantity", None) is not None:
            return max(Decimal(0), _to_decimal(getattr(cached, "quantity", 0), "0") - _to_decimal(getattr(cached, "filled_qty", 0), "0")) <= Decimal(0)
        return False
