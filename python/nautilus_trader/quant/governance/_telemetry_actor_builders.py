"""Factory helpers for `PostgresTelemetryActor` collaborator construction."""

from __future__ import annotations

from typing import TYPE_CHECKING
from typing import Protocol

from nautilus_trader.quant.contracts.execution_seams import PersistenceMode
from nautilus_trader.quant.governance.execution_event_bus import DEFAULT_EXECUTION_EVENT_TOPIC
from nautilus_trader.quant.governance.execution_event_bus import KafkaExecutionEventPublisher
from nautilus_trader.quant.governance.execution_event_bus import build_execution_event_publisher
from nautilus_trader.quant.governance.telemetry_pg_store import TelemetryPgStore
from nautilus_trader.quant.governance.telemetry_pg_store import TelemetryStoreConfig


if TYPE_CHECKING:
    from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorker


class TelemetryActorConfigView(Protocol):
    """Minimal typed view of `PostgresTelemetryActorConfig` needed by builders."""

    broker: str
    environment: str
    market: str
    connect_timeout_secs: int
    persist_to_db: bool


def build_default_pg_store(
    config: TelemetryActorConfigView,
    dsn: str,
    worker: AsyncPgWorker | None,
) -> TelemetryPgStore:
    """Build default `TelemetryPgStore` bound to `worker`."""
    mode = PersistenceMode.PERSIST if bool(config.persist_to_db) else PersistenceMode.MEMORY_ONLY
    return TelemetryPgStore(
        TelemetryStoreConfig(
            broker=config.broker,
            environment=config.environment,
            market=config.market,
            dsn=dsn,
            persistence=mode,
        ),
        worker=worker,
    )


def build_telemetry_execution_publisher(
    config: TelemetryActorConfigView,
    execution_publisher: KafkaExecutionEventPublisher | None,
) -> tuple[KafkaExecutionEventPublisher | None, bool]:
    """Resolve optional Kafka execution event publisher for telemetry actor."""
    if execution_publisher is not None:
        return execution_publisher, False
    if not bool(config.persist_to_db):
        return None, False
    brokers = config.kafka_brokers if hasattr(config, "kafka_brokers") else None
    topic = (
        config.kafka_execution_topic
        if hasattr(config, "kafka_execution_topic")
        else DEFAULT_EXECUTION_EVENT_TOPIC
    )
    publisher = build_execution_event_publisher(brokers=brokers, topic=topic)
    return publisher, publisher is not None
