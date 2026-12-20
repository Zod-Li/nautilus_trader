"""
Non-blocking Kafka execution event publisher for Nautilus real-time UI streaming.

Publishes normalized execution lifecycle events (`order_submitted`, `order_accepted`,
`order_updated`, `order_canceled`, `order_rejected`, `order_denied`, `order_expired`,
`order_filled`, `position_opened`, `position_changed`, `position_closed`,
`account_updated`, `protective_order_updated`, `protective_order_missing`) to the
`exec.nautilus.events` Kafka topic from a dedicated daemon worker thread so Nautilus's
critical execution loop never blocks or raises when Kafka is unavailable.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections import deque
from dataclasses import dataclass
from dataclasses import field
from typing import Any
from typing import Dict

from quant_kernel.contracts import parse_environment


logger = logging.getLogger(__name__)

DEFAULT_EXECUTION_EVENT_TOPIC = "exec.nautilus.events"
DEFAULT_EXECUTION_EVENT_SCHEMA_VERSION = 1


def normalize_execution_event_type(raw: str) -> str:
    """Normalizes an uppercase/mixed plan event type to lowercase wire event name."""
    cleaned = str(raw or "").strip().lower()
    if cleaned in {"order_cancelled", "canceled", "cancelled"}:
        return "order_canceled"
    return cleaned or "order_update"


@dataclass(frozen=True)
class ExecutionEvent:
    """Immutable Kafka execution event payload shared with `control-plane`."""

    event_type: str
    symbol: str = ""
    broker: str = "alpaca"
    environment: str = ""
    market: str = "US_EQUITY"
    payload: Dict[str, Any] = field(default_factory=dict)
    event_id: str = ""
    ts_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    schema_version: int = DEFAULT_EXECUTION_EVENT_SCHEMA_VERSION

    def partition_key(self) -> bytes:
        sym = str(self.symbol or "").strip().upper()
        return sym.encode("utf-8") if sym else b"__ACCOUNT__"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema_version": int(self.schema_version),
            "event_id": str(self.event_id or ""),
            "event_type": normalize_execution_event_type(self.event_type),
            "ts_ms": int(self.ts_ms),
            "broker": str(self.broker or "alpaca").strip().lower(),
            "environment": parse_environment(self.environment).value,
            "market": str(self.market or "US_EQUITY").strip().upper(),
            "symbol": str(self.symbol or "").strip().upper(),
            "payload": dict(self.payload) if isinstance(self.payload, dict) else {},
        }

    def to_json_bytes(self) -> bytes:
        return json.dumps(
            self.to_dict(),
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")


def _close_kafka_producer(prod: Any) -> None:
    close_fn = getattr(prod, "close", None)
    if not callable(close_fn):
        return
    try:
        close_fn(timeout=1.0)
    except TypeError:
        try:
            close_fn()
        except Exception:
            pass
    except Exception:
        pass


class KafkaExecutionEventPublisher:
    """Event-driven Kafka execution event publisher backed by `threading.Condition` and bounded `deque`."""

    def __init__(
        self,
        brokers: str,
        topic: str = DEFAULT_EXECUTION_EVENT_TOPIC,
        max_queue_size: int = 4096,
    ) -> None:
        raw_brokers = str(brokers or "").strip()
        self._brokers = [b.strip() for b in raw_brokers.split(",") if b.strip()]
        self._topic = str(topic or DEFAULT_EXECUTION_EVENT_TOPIC).strip() or DEFAULT_EXECUTION_EVENT_TOPIC
        self._max_queue_size = max(16, int(max_queue_size))
        self._deque: deque[ExecutionEvent] = deque()
        self._stop_event = threading.Event()
        self._closed = False
        self._in_flight = False
        self._cond = threading.Condition()
        self._dropped_count = 0
        self._sent_count = 0
        self._error_count = 0
        self._last_warn_ts = 0.0
        self._producer: Any = None
        self._worker = threading.Thread(
            target=self._run_loop,
            name=f"nautilus-exec-kafka-{self._topic}",
            daemon=True,
        )
        self._worker.start()

    @property
    def topic(self) -> str:
        return self._topic

    @property
    def dropped_count(self) -> int:
        return self._dropped_count

    @property
    def sent_count(self) -> int:
        return self._sent_count

    def _warn_rate_limited(self, msg: str, *args: Any) -> None:
        now = time.monotonic()
        if now - self._last_warn_ts >= 10.0:
            self._last_warn_ts = now
            logger.warning(msg, *args)

    def publish(self, event: ExecutionEvent) -> bool:
        if event is None:
            return False
        warn_dropped: int | None = None
        with self._cond:
            if self._closed or self._stop_event.is_set():
                return False
            if len(self._deque) >= self._max_queue_size:
                self._deque.popleft()
                self._dropped_count += 1
                warn_dropped = self._dropped_count
            self._deque.append(event)
            self._cond.notify()
        if warn_dropped is not None:
            self._warn_rate_limited(
                "KafkaExecutionEventPublisher queue full (max=%d, dropped=%d); dropped oldest event",
                self._max_queue_size,
                warn_dropped,
            )
        return True

    def _ensure_producer(self) -> Any:
        if self._producer is not None:
            return self._producer
        if not self._brokers:
            return None
        from kafka import KafkaProducer  # type: ignore[import-untyped]

        self._producer = KafkaProducer(
            bootstrap_servers=self._brokers,
            acks=1,
            linger_ms=5,
            request_timeout_ms=5000,
            max_block_ms=3000,
            retries=1,
        )
        return self._producer

    def _reset_producer(self) -> None:
        prod = self._producer
        self._producer = None
        if prod is not None:
            _close_kafka_producer(prod)

    def _send_one(self, event: ExecutionEvent) -> None:
        backoff_secs = 0.5
        while not self._stop_event.is_set():
            try:
                prod = self._ensure_producer()
                if prod is None:
                    return
                key = event.partition_key()
                value = event.to_json_bytes()
                fut = prod.send(self._topic, value=value, key=key)
                if fut is not None and hasattr(fut, "get"):
                    fut.get(timeout=5.0)
                self._sent_count += 1
                return
            except Exception as exc:
                self._error_count += 1
                self._warn_rate_limited(
                    "KafkaExecutionEventPublisher send error (topic=%s errors=%d): %s",
                    self._topic,
                    self._error_count,
                    exc,
                )
                self._reset_producer()
                if self._stop_event.wait(timeout=backoff_secs):
                    return
                backoff_secs = min(10.0, backoff_secs * 2.0)

    def _next_event_or_stop(self) -> ExecutionEvent | None:
        with self._cond:
            while not self._deque and not self._stop_event.is_set():
                self._cond.wait()
            if not self._deque and self._stop_event.is_set():
                return None
            self._in_flight = True
            return self._deque.popleft()

    def _run_loop(self) -> None:
        try:
            while (item := self._next_event_or_stop()) is not None:
                try:
                    self._send_one(item)
                finally:
                    with self._cond:
                        self._in_flight = False
                        self._cond.notify_all()
        finally:
            self._reset_producer()

    def _flush_producer(self, remaining_secs: float) -> None:
        prod = self._producer
        flush_fn = getattr(prod, "flush", None) if prod is not None else None
        if not callable(flush_fn):
            return
        try:
            flush_fn(timeout=max(0.1, remaining_secs))
        except TypeError:
            try:
                flush_fn()
            except Exception:
                pass
        except Exception:
            pass

    def flush(self, timeout_secs: float = 2.0) -> bool:
        deadline = time.monotonic() + max(0.1, float(timeout_secs))
        with self._cond:
            while self._deque or self._in_flight:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    return False
                self._cond.wait(timeout=remaining)
        self._flush_producer(deadline - time.monotonic())
        with self._cond:
            return (not self._deque) and (not self._in_flight)

    def close(self, timeout_secs: float = 2.0) -> None:
        with self._cond:
            if self._closed:
                return
            self._closed = True
            self._cond.notify_all()
        self.flush(timeout_secs=min(1.0, max(0.1, float(timeout_secs) * 0.5)))
        with self._cond:
            self._stop_event.set()
            self._cond.notify_all()
        self._worker.join(timeout=max(0.2, float(timeout_secs)))
        self._reset_producer()


def build_execution_event_publisher(
    brokers: str | None = None,
    topic: str | None = None,
) -> KafkaExecutionEventPublisher | None:
    """Builds a `KafkaExecutionEventPublisher` when `brokers` is configured, else `None`."""
    resolved_brokers = str(
        brokers if brokers is not None else os.environ.get("KAFKA_BROKERS", "")
    ).strip()
    if not resolved_brokers:
        return None
    resolved_topic = str(
        topic
        if topic is not None
        else os.environ.get("KAFKA_EXECUTION_TOPIC", DEFAULT_EXECUTION_EVENT_TOPIC)
    ).strip() or DEFAULT_EXECUTION_EVENT_TOPIC
    return KafkaExecutionEventPublisher(brokers=resolved_brokers, topic=resolved_topic)
