"""Bounded PG connection pool, background safety-spine worker thread, and PyO3-safe node mount helpers."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from decimal import Decimal

from psycopg2.extensions import connection as PgConnection
from psycopg2.pool import ThreadedConnectionPool
from quant_kernel.contracts import MODE_RULES_V1
from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import SystemMode
from quant_kernel.contracts import join_mode_decisions

from nautilus_trader.quant.contracts.control_intent import ExecutionLeaseGuardPort
from nautilus_trader.quant.contracts.control_intent import FenceEpochMismatchError
from nautilus_trader.quant.contracts.ports import BrokerOrderStatus
from nautilus_trader.quant.contracts.ports import OrderEventView
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.governance.order_meta_cache import is_synthetic_reconciliation_event
from nautilus_trader.quant.nodes._live_spine_sleeve_wiring import OrderFillAccumulator


logger = logging.getLogger(__name__)

DEFAULT_POOL_MINCONN = 2
DEFAULT_POOL_MAXCONN = 8
DEFAULT_WORKER_INTERVAL_SECS = 2.0
DEFAULT_LEASE_RENEW_INTERVAL_SECS = 2.0
DEFAULT_HEARTBEAT_STALE_SECS = 15.0


class LeaseSyncGate:
    """Thread-safe throttle ensuring `renew_lease` runs at most once per interval while fast wakes verify fence epoch."""

    def __init__(self, renew_interval_secs: float = DEFAULT_LEASE_RENEW_INTERVAL_SECS) -> None:
        self._renew_interval_secs = max(0.1, float(renew_interval_secs))
        self._lock = threading.Lock()
        self._last_renew_mono: float | None = None

    def sync_or_verify(
        self,
        lease_guard: ExecutionLeaseGuardPort,
        eff: SessionInstant,
        expected_epoch: int,
    ) -> tuple[bool, bool, bool]:
        """Return `(lease_ok, isolated, fence_mismatched)`."""
        with self._lock:
            now_mono = time.monotonic()
            due_for_renew = (
                self._last_renew_mono is None
                or (now_mono - self._last_renew_mono) >= self._renew_interval_secs
            )
            action = "lease renewal" if due_for_renew else "fence epoch verification"
            try:
                if due_for_renew:
                    lease_guard.renew_lease(eff, expected_epoch=expected_epoch)
                    self._last_renew_mono = time.monotonic()
                else:
                    lease_guard.assert_fence_epoch_current(expected_epoch)
            except FenceEpochMismatchError:
                return False, True, True
            except Exception:
                logger.exception("SafetySpineRuntime %s failed; failing closed", action)
                return False, False, False
            else:
                return True, False, False


def start_safety_spine_timer(clock: object | None, spine: object | None) -> None:
    """Register the 1-second `safety_spine_tick` timer on a Nautilus clock."""
    if spine is None or clock is None or not hasattr(clock, "set_timer_ns"):
        return
    if hasattr(clock, "timer_exists") and clock.timer_exists("safety_spine_tick"):
        return
    try:
        clock.set_timer_ns(name="safety_spine_tick", interval_ns=1_000_000_000)
    except Exception as exc:
        logger.warning("Safety spine timer registration skipped: %s", exc)


class PgConnectionPool:
    """Thread-safe bounded PostgreSQL connection pool (`ThreadedConnectionPool(minconn=2, maxconn=8)`)."""

    def __init__(
        self,
        dsn: str,
        *,
        minconn: int = DEFAULT_POOL_MINCONN,
        maxconn: int = DEFAULT_POOL_MAXCONN,
        connect_timeout_secs: int = 3,
    ) -> None:
        if minconn < 1 or maxconn < minconn:
            raise ValueError(f"Invalid PG pool bounds: minconn={minconn}, maxconn={maxconn}")
        self._dsn = dsn
        self._minconn = int(minconn)
        self._maxconn = int(maxconn)
        self._connect_timeout_secs = max(1, int(connect_timeout_secs))
        self._lock = threading.Lock()
        self._pool: ThreadedConnectionPool | None = None
        self._closed = False

    @property
    def minconn(self) -> int:
        return self._minconn

    @property
    def maxconn(self) -> int:
        return self._maxconn

    def _ensure_pool(self) -> ThreadedConnectionPool:
        with self._lock:
            if self._closed:
                raise RuntimeError("PgConnectionPool is already closed")
            if self._pool is None:
                self._pool = ThreadedConnectionPool(
                    self._minconn,
                    self._maxconn,
                    dsn=self._dsn,
                    connect_timeout=self._connect_timeout_secs,
                )
            return self._pool

    def getconn(self) -> PgConnection:
        """Borrow a connection from the bounded pool (initializing pool lazily on first checkout)."""
        return self._ensure_pool().getconn()

    def putconn(self, conn: PgConnection, *, close: bool = False) -> None:
        """Return a borrowed connection to the pool (closing broken connections cleanly)."""
        with self._lock:
            pool = self._pool
            closed = self._closed
        if pool is None or closed:
            try:
                conn.close()
            except Exception as exc:
                logger.debug("Ignored connection close after pool shutdown: %s", exc)
            return
        pool.putconn(conn, close=close)

    def close(self) -> None:
        """Idempotently close all pooled connections."""
        with self._lock:
            self._closed = True
            pool = self._pool
            self._pool = None
        if pool is not None:
            pool.closeall()


class SafetySpineBackgroundWorker:
    """Daemon worker offloading blocking PG/HTTP safety-spine I/O from the Nautilus event loop."""

    def __init__(
        self,
        io_step: Callable[[], tuple[ModeDecision | None, bool]],
        *,
        interval_secs: float = DEFAULT_WORKER_INTERVAL_SECS,
        stale_timeout_secs: float = DEFAULT_HEARTBEAT_STALE_SECS,
    ) -> None:
        self._io_step = io_step
        self._interval_secs = max(0.1, float(interval_secs))
        self._stale_timeout_secs = max(1.0, float(stale_timeout_secs))
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._latest_mode: ModeDecision | None = None
        self._isolated = False
        self._last_heartbeat_mono: float = 0.0
        self._started = False

    @property
    def is_started(self) -> bool:
        with self._lock:
            return self._started

    @property
    def is_alive(self) -> bool:
        with self._lock:
            return self._thread is not None and self._thread.is_alive()

    @property
    def last_heartbeat_monotonic(self) -> float:
        with self._lock:
            return self._last_heartbeat_mono

    def seed_mode_decision(self, mode_dec: ModeDecision | None) -> None:
        """Seed initial evaluated `ModeDecision` snapshot without forging worker heartbeat."""
        if mode_dec is None:
            return
        with self._lock:
            self._latest_mode = mode_dec

    def start(self) -> None:
        """Start daemon worker thread idempotently."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._wake_event.clear()
            self._started = True
            self._last_heartbeat_mono = time.monotonic()
            self._thread = threading.Thread(
                target=self._run_loop,
                name="safety-spine-worker",
                daemon=True,
            )
            self._thread.start()

    def wake(self) -> None:
        """Trigger an immediate off-thread safety-spine cycle."""
        self._wake_event.set()

    def stop(self, timeout_secs: float = 3.0) -> None:
        """Signal worker stop and wait up to `timeout_secs` for clean exit."""
        self._stop_event.set()
        self._wake_event.set()
        with self._lock:
            thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=max(0.1, float(timeout_secs)))

    def run_once(self) -> tuple[ModeDecision | None, bool]:
        """Execute a single off-thread I/O cycle and update cached mode snapshot + heartbeat."""
        mode_dec, isolated = self._io_step()
        now_mono = time.monotonic()
        with self._lock:
            self._isolated = self._isolated or isolated
            if self._isolated:
                self._latest_mode = ModeDecision(
                    global_mode=SystemMode.EXIT_ONLY,
                    symbol_modes=(),
                    rules_version=MODE_RULES_V1.rules_version,
                )
            elif mode_dec is not None:
                self._latest_mode = mode_dec
            self._last_heartbeat_mono = now_mono
            return self._latest_mode, self._isolated

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.run_once()
            except Exception:
                logger.exception("SafetySpineBackgroundWorker cycle failed")
            self._wake_event.wait(timeout=self._interval_secs)
            self._wake_event.clear()

    def snapshot(self) -> tuple[ModeDecision | None, bool, bool]:
        """O(1) non-blocking read returning `(effective_mode, is_isolated, is_heartbeat_stale)`."""
        ref_mono = time.monotonic()
        with self._lock:
            if self._isolated:
                exit_only = ModeDecision(
                    global_mode=SystemMode.EXIT_ONLY,
                    symbol_modes=(),
                    rules_version=MODE_RULES_V1.rules_version,
                )
                return exit_only, True, False
            stale = (
                self._last_heartbeat_mono <= 0.0
                or (ref_mono - self._last_heartbeat_mono) > self._stale_timeout_secs
            )
            cached = self._latest_mode
        if stale:
            floor = ModeDecision(
                global_mode=SystemMode.NO_NEW_ENTRIES,
                symbol_modes=(),
                rules_version=MODE_RULES_V1.rules_version,
            )
            return join_mode_decisions(cached, floor), False, True
        return cached, False, False


def resolve_node_add_strategy(node: object) -> Callable[[object], object]:
    """Resolve `add_strategy` on `node.trader` or `node`, guarding PyO3 `RuntimeError` fail-closed."""
    try:
        trader = getattr(node, "trader", None)
    except (AttributeError, RuntimeError):
        trader = None
    for candidate in (trader, node):
        if candidate is None:
            continue
        try:
            add_fn = getattr(candidate, "add_strategy", None)
        except (AttributeError, RuntimeError):
            add_fn = None
        if callable(add_fn):
            return add_fn
    raise RuntimeError("LiveNode missing callable add_strategy; cannot mount ComposableSleeveStrategy")


def _obj_sym(obj: object) -> str:
    raw = obj.instrument_id if hasattr(obj, "instrument_id") else ""
    return str(raw).split(".", 1)[0].strip().upper()


def _sum_open_long_qty(cache: object, norm: str) -> Decimal | None:
    if not hasattr(cache, "positions_open") or not callable(cache.positions_open):
        return None
    long_qty = Decimal(0)
    for pos in cache.positions_open() or ():
        if _obj_sym(pos) != norm:
            continue
        raw_qty = pos.signed_qty if hasattr(pos, "signed_qty") else 0
        qty = Decimal(str(raw_qty or 0))
        if qty > Decimal(0):
            long_qty += qty
    return long_qty


def _extract_leaves_decimal(ord_obj: object) -> Decimal:
    if not hasattr(ord_obj, "leaves_qty") or ord_obj.leaves_qty is None:
        return Decimal(0)
    leaves = ord_obj.leaves_qty
    val = leaves.as_decimal() if hasattr(leaves, "as_decimal") and callable(leaves.as_decimal) else leaves
    return Decimal(str(val))


def _sum_open_sell_qty(cache: object, norm: str) -> Decimal:
    if not hasattr(cache, "orders_open") or not callable(cache.orders_open):
        return Decimal(0)
    open_sells = Decimal(0)
    for ord_obj in cache.orders_open() or ():
        side_str = str(ord_obj.side).upper() if hasattr(ord_obj, "side") else ""
        if _obj_sym(ord_obj) == norm and "SELL" in side_str:
            open_sells += _extract_leaves_decimal(ord_obj)
    return open_sells


def cache_available_sell_qty(cache: object | None, symbol: str) -> Decimal | None:
    """Compute net sellable long quantity for `symbol` directly from Nautilus `Cache`."""
    if cache is None:
        return None
    norm = symbol.strip().upper()
    long_qty = _sum_open_long_qty(cache, norm)
    if long_qty is None:
        return None
    return max(Decimal(0), long_qty - _sum_open_sell_qty(cache, norm))


_EVENT_NAME_STATUS_PAIRS: tuple[tuple[str, BrokerOrderStatus], ...] = (
    ("PARTIALLYFILLED", "partially_filled"),
    ("FILLED", "filled"),
    ("CANCELED", "canceled"),
    ("EXPIRED", "expired"),
    ("REJECTED", "rejected"),
    ("DENIED", "rejected"),
)


def _map_event_status(ev_name: str) -> BrokerOrderStatus | None:
    for token, status in _EVENT_NAME_STATUS_PAIRS:
        if token in ev_name:
            return status
    return None


def _extract_order_event_ids(event: object) -> tuple[str, str]:
    cid = str(event.client_order_id).strip() if hasattr(event, "client_order_id") and event.client_order_id else ""
    inst_str = str(event.instrument_id).strip() if hasattr(event, "instrument_id") and event.instrument_id else ""
    return cid, inst_str


def _extract_fill_avg_price(event: object) -> Decimal | None:
    raw_px = getattr(event, "last_px", None) or getattr(event, "avg_px", None)
    if raw_px is None:
        return None
    try:
        as_dec = getattr(raw_px, "as_decimal", None)
        px_dec = as_dec() if callable(as_dec) else Decimal(str(raw_px))
        return px_dec if px_dec > Decimal(0) else None
    except Exception:
        return None


def translate_order_event(
    event: object, env: Environment, accumulator: OrderFillAccumulator | None = None, cache: object | None = None,
) -> OrderEventView | None:
    if is_synthetic_reconciliation_event(event, cache):
        return None
    cid, inst_str = _extract_order_event_ids(event)
    if not cid or not inst_str or (status := _map_event_status(ev_name := type(event).__name__.upper())) is None:
        return None
    sym = inst_str.split(".", 1)[0].strip().upper()
    ts_ns = int(getattr(event, "ts_event", 0) or 0) or int(datetime.now(UTC).timestamp() * 1_000_000_000)
    filled_qty = (accumulator or OrderFillAccumulator()).cumulative_filled_qty(event, cache, cid, ev_name)
    return OrderEventView(
        position_key=PositionKey(broker=BrokerId.ALPACA, environment=env, symbol=sym),
        client_order_id=cid, status=status, filled_qty=filled_qty, observed_at_ns=ts_ns,
        venue_order_id=str(getattr(event, "venue_order_id", "") or ""), filled_avg_price=_extract_fill_avg_price(event),
    )


__all__ = [
    "DEFAULT_HEARTBEAT_STALE_SECS",
    "DEFAULT_LEASE_RENEW_INTERVAL_SECS",
    "DEFAULT_POOL_MAXCONN",
    "DEFAULT_POOL_MINCONN",
    "DEFAULT_WORKER_INTERVAL_SECS",
    "LeaseSyncGate",
    "PgConnectionPool",
    "SafetySpineBackgroundWorker",
    "cache_available_sell_qty",
    "resolve_node_add_strategy",
    "start_safety_spine_timer",
    "translate_order_event",
]
