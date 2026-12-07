"""Shared domain-agnostic asynchronous PostgreSQL write-behind worker."""

from __future__ import annotations

import logging
import queue
import threading
import time
import types
import weakref
from collections import deque
from dataclasses import dataclass
from typing import Any
from typing import Callable
from typing import Sequence

import psycopg2
from psycopg2.extras import RealDictCursor


logger = logging.getLogger(__name__)
AsyncPgTask = Callable[[Any], None]


@dataclass(frozen=True, slots=True)
class TaggedAsyncPgTask:
    """Write task paired with an optional semantic tag for flush/drain coordination."""

    task: AsyncPgTask
    tag: str = ""


@dataclass(frozen=True, slots=True)
class AsyncPgWorkerConfig:
    """Immutable configuration for [`AsyncPgWorker`]."""

    dsn: str
    worker_name: str = "nautilus-async-pg-writer"
    connect_timeout_secs: int = 3
    max_retry_buffer: int = 4096
    max_backoff_secs: float = 30.0

    def __post_init__(self) -> None:
        if not str(self.dsn or "").strip():
            raise ValueError("AsyncPgWorkerConfig.dsn must be non-empty")
        if int(self.connect_timeout_secs) < 1:
            raise ValueError("AsyncPgWorkerConfig.connect_timeout_secs must be >= 1")
        if int(self.max_retry_buffer) < 1:
            raise ValueError("AsyncPgWorkerConfig.max_retry_buffer must be >= 1")
        if float(self.max_backoff_secs) <= 0.0:
            raise ValueError("AsyncPgWorkerConfig.max_backoff_secs must be > 0")


@dataclass(frozen=True, slots=True)
class AsyncPgWorkerCallbacks:
    """Lifecycle callbacks invoked outside [`AsyncPgWorker`] internal locks."""

    on_batch_failure: Callable[[Exception], None] | None = None
    on_batch_committed: Callable[[tuple[str, ...]], None] | None = None


@dataclass(frozen=True, slots=True)
class AsyncPgWorkerSnapshot:
    """Thread-safe point-in-time status snapshot of [`AsyncPgWorker`]."""

    pending_count: int
    has_failed_writes: bool
    pending_tags: frozenset[str]
    consecutive_failures: int


@dataclass(frozen=True, slots=True)
class _FlushBarrier:
    event: threading.Event


class _WeakSafeCallback:
    """Stores bound methods via `WeakMethod` to prevent worker-owner reference cycles."""

    def __init__(self, callback: Callable[..., Any] | None) -> None:
        self._strong: Callable[..., Any] | None = None
        self._weak: weakref.WeakMethod[Any] | None = None
        if callback is None:
            return
        if isinstance(callback, types.MethodType):
            self._weak = weakref.WeakMethod(callback)
        else:
            self._strong = callback

    def invoke(self, *args: Any) -> None:
        fn = self._weak() if self._weak is not None else self._strong
        if fn is None:
            return
        try:
            fn(*args)
        except Exception as exc:
            logger.error("AsyncPgWorker callback raised exception: %s", exc)

    def clear(self) -> None:
        self._strong = None
        self._weak = None


class AsyncPgWorker:
    """Domain-agnostic single-thread PostgreSQL write-behind engine with bounded retry."""

    def __init__(
        self,
        config: AsyncPgWorkerConfig,
        callbacks: AsyncPgWorkerCallbacks | None = None,
    ) -> None:
        self._config = config
        cb_pack = callbacks or AsyncPgWorkerCallbacks()
        self._on_failure = _WeakSafeCallback(cb_pack.on_batch_failure)
        self._on_committed = _WeakSafeCallback(cb_pack.on_batch_committed)
        self._queue: queue.Queue[TaggedAsyncPgTask | _FlushBarrier | None] = queue.Queue()
        self._state_lock = threading.Lock()
        self._retry_buffer: deque[TaggedAsyncPgTask] = deque(maxlen=config.max_retry_buffer)
        self._queued_tag_counts: dict[str, int] = {}
        self._in_flight_count: int = 0
        self._has_failed_writes: bool = False
        self._consecutive_failures: int = 0
        self._next_retry_monotonic: float = 0.0
        self._conn: Any | None = None
        self._thread = threading.Thread(
            target=self._run_loop,
            name=config.worker_name,
            daemon=True,
        )
        self._thread.start()

    def _adjust_tag_counts_locked(self, items: Sequence[TaggedAsyncPgTask], delta: int) -> None:
        for item in items:
            if not item.tag:
                continue
            updated = self._queued_tag_counts.get(item.tag, 0) + delta
            if updated <= 0:
                self._queued_tag_counts.pop(item.tag, None)
            else:
                self._queued_tag_counts[item.tag] = updated

    def submit(self, task: AsyncPgTask) -> None:
        """Submits an untagged transaction task for asynchronous execution."""
        self.submit_tagged(TaggedAsyncPgTask(task=task))

    def submit_tagged(self, item: TaggedAsyncPgTask) -> None:
        """Submits a single tagged transaction task for asynchronous execution."""
        self.submit_batch((item,))

    def submit_batch(self, items: Sequence[TaggedAsyncPgTask]) -> None:
        """Atomically enqueues a batch of tagged transaction tasks."""
        if not items:
            return
        with self._state_lock:
            self._adjust_tag_counts_locked(items, 1)
            for item in items:
                self._queue.put_nowait(item)

    def snapshot(self) -> AsyncPgWorkerSnapshot:
        """Returns a thread-safe snapshot of queue depth, failure state, and active tags."""
        with self._state_lock:
            return AsyncPgWorkerSnapshot(
                pending_count=len(self._retry_buffer) + self._in_flight_count + self._queue.qsize(),
                has_failed_writes=self._has_failed_writes,
                pending_tags=frozenset(self._queued_tag_counts.keys()),
                consecutive_failures=self._consecutive_failures,
            )

    def flush(self, timeout_secs: float = 5.0) -> bool:
        """Waits for previously submitted tasks to complete one commit barrier pass."""
        if not self._thread.is_alive():
            return False
        done = threading.Event()
        self._queue.put(_FlushBarrier(event=done))
        return bool(done.wait(timeout=max(0.05, float(timeout_secs))))

    def close(self) -> None:
        """Stops the worker thread cleanly, closes the DB connection, and clears callbacks."""
        self._queue.put(None)
        if self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join(timeout=2.0)
        self._close_conn()
        self._on_failure.clear()
        self._on_committed.clear()
        with self._state_lock:
            self._retry_buffer.clear()
            self._queued_tag_counts.clear()
            self._in_flight_count = 0

    def _close_conn(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is None:
            return
        try:
            conn.close()
        except Exception as exc:
            logger.debug("Closing AsyncPgWorker DB connection skipped: %s", exc)

    def _ensure_conn(self) -> Any:
        if self._conn is None or getattr(self._conn, "closed", 1) != 0:
            self._conn = psycopg2.connect(
                self._config.dsn,
                cursor_factory=RealDictCursor,
                connect_timeout=self._config.connect_timeout_secs,
            )
        return self._conn

    def _collect_queue_entry(
        self,
        entry: TaggedAsyncPgTask | _FlushBarrier,
        tasks: list[TaggedAsyncPgTask],
        barriers: list[threading.Event],
    ) -> None:
        if isinstance(entry, _FlushBarrier):
            barriers.append(entry.event)
        else:
            tasks.append(entry)

    def _drain_pending_batch(
        self,
        first_item: TaggedAsyncPgTask | _FlushBarrier,
    ) -> tuple[list[TaggedAsyncPgTask], list[threading.Event], int, bool]:
        tasks: list[TaggedAsyncPgTask] = []
        barriers: list[threading.Event] = []
        slots = 1
        should_exit = False
        self._collect_queue_entry(first_item, tasks, barriers)
        while True:
            try:
                nxt = self._queue.get_nowait()
            except queue.Empty:
                break
            slots += 1
            if nxt is None:
                should_exit = True
                break
            self._collect_queue_entry(nxt, tasks, barriers)
        return tasks, barriers, slots, should_exit

    def _retry_if_due(self) -> None:
        now_mono = time.monotonic()
        with self._state_lock:
            has_retries = bool(self._retry_buffer)
            should_retry = has_retries and now_mono >= self._next_retry_monotonic
        if should_retry:
            self._execute_batch(())
        elif not has_retries:
            self._close_conn()

    def _record_batch_failure(self, combined: list[TaggedAsyncPgTask], exc: Exception) -> None:
        with self._state_lock:
            self._in_flight_count = 0
            self._has_failed_writes = True
            merged = combined + list(self._retry_buffer)
            overflow = max(0, len(merged) - self._config.max_retry_buffer)
            if overflow > 0:
                self._adjust_tag_counts_locked(merged[:overflow], -1)
                logger.error(
                    "AsyncPgWorker retry buffer overflowed; dropping %d oldest tasks (cap=%d)",
                    overflow,
                    self._config.max_retry_buffer,
                )
            self._retry_buffer = deque(merged[overflow:], maxlen=self._config.max_retry_buffer)
            self._consecutive_failures += 1
            backoff = min(self._config.max_backoff_secs, 0.5 * (2 ** min(self._consecutive_failures, 6)))
            self._next_retry_monotonic = time.monotonic() + backoff
        self._close_conn()
        self._on_failure.invoke(exc)

    def _record_batch_success(self, combined: Sequence[TaggedAsyncPgTask]) -> None:
        with self._state_lock:
            self._in_flight_count = 0
            self._consecutive_failures = 0
            self._next_retry_monotonic = 0.0
            self._adjust_tag_counts_locked(combined, -1)
            if not self._retry_buffer:
                self._has_failed_writes = False
            committed_tags = tuple(dict.fromkeys(item.tag for item in combined if item.tag))
        self._on_committed.invoke(committed_tags)

    def _execute_batch(self, tasks: Sequence[TaggedAsyncPgTask]) -> None:
        with self._state_lock:
            combined = list(self._retry_buffer) + list(tasks)
            self._retry_buffer.clear()
            self._in_flight_count = len(combined)
        if not combined:
            with self._state_lock:
                self._in_flight_count = 0
            return
        try:
            conn = self._ensure_conn()
            with conn, conn.cursor() as cur:
                for item in combined:
                    item.task(cur)
            self._record_batch_success(combined)
        except Exception as exc:
            logger.error("AsyncPgWorker write-behind batch failed: %s", exc)
            self._record_batch_failure(combined, exc)

    def _finalize_batch(self, barriers: Sequence[threading.Event], slots: int) -> None:
        for ev in barriers:
            ev.set()
        for _ in range(slots):
            self._queue.task_done()

    def _run_loop(self) -> None:
        try:
            while True:
                try:
                    first = self._queue.get(timeout=0.5)
                except queue.Empty:
                    self._retry_if_due()
                    continue
                if first is None:
                    self._queue.task_done()
                    break
                tasks, barriers, slots, should_exit = self._drain_pending_batch(first)
                try:
                    self._execute_batch(tasks)
                finally:
                    self._finalize_batch(barriers, slots)
                if should_exit:
                    break
        finally:
            self._close_conn()
