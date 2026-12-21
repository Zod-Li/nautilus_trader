"""PostgreSQL store and row-mapping helpers for `ProtectiveOcoMonitor`."""

from __future__ import annotations

import contextlib
import json
import logging
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from decimal import Decimal
from decimal import InvalidOperation
from typing import Any
from uuid import UUID

import psycopg2
from psycopg2.extras import RealDictCursor
from quant_kernel.contracts import is_go_broker_truth_writer as _is_go_broker_truth_writer
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.execution_seams import DEFAULT_TELEMETRY_RETRY_BUFFER_SIZE
from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorker
from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorkerCallbacks
from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorkerConfig


logger = logging.getLogger(__name__)

_SELECT_PROTECTIVE_COLS = """
    SELECT broker, symbol, item_id, broker_order_id,
           qty, stop_price, take_profit_price, status
    FROM protective_orders
"""

_UPSERT_PROTECTIVE_SQL = """
    INSERT INTO protective_orders (
        broker, symbol, item_id, broker_order_id,
        qty, stop_price, take_profit_price, status, updated_at
    ) VALUES (
        %s, %s, %s, %s, %s, %s, %s, %s, NOW()
    )
    ON CONFLICT (broker, symbol) DO UPDATE SET
        item_id = COALESCE(EXCLUDED.item_id, protective_orders.item_id),
        broker_order_id = CASE
            WHEN EXCLUDED.broker_order_id <> '' THEN EXCLUDED.broker_order_id
            ELSE protective_orders.broker_order_id
        END,
        qty = EXCLUDED.qty,
        stop_price = EXCLUDED.stop_price,
        take_profit_price = COALESCE(EXCLUDED.take_profit_price, protective_orders.take_profit_price),
        status = EXCLUDED.status,
        updated_at = NOW()
"""


def _to_decimal(val: Any, default: str = "0") -> Decimal:
    if val is None or val == "":
        return Decimal(default)
    try:
        dec = Decimal(str(val))
        return dec if dec.is_finite() else Decimal(default)
    except (InvalidOperation, ValueError, TypeError):
        return Decimal(default)


def _normalize_symbol(symbol: Any) -> str:
    raw = str(symbol or "").strip().upper()
    if "." in raw:
        raw = raw.split(".", 1)[0].strip()
    return raw


def pg_table_exists(cur: Any, table_name: str) -> bool:
    """Return True when `public.<table_name>` exists in the connected PostgreSQL database."""
    cur.execute("SELECT to_regclass(%s) AS reg", (f"public.{table_name}",))
    row = cur.fetchone()
    if isinstance(row, Mapping):
        return row.get("reg") is not None
    if isinstance(row, (tuple, list)) and row:
        return row[0] is not None
    return False


@dataclass(frozen=True)
class ProtectiveOrderCoverage:
    """Tracked protective stop-loss / OCO coverage for a symbol."""

    symbol: str
    broker: str = "alpaca"
    broker_order_id: str = ""
    covered_qty: Decimal = Decimal(0)
    stop_price: Decimal = Decimal(0)
    take_profit_price: Decimal | None = None
    status: str = "ACTIVE"
    item_id: UUID | None = None

    def to_event_payload(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol, "broker_order_id": self.broker_order_id,
            "qty": float(self.covered_qty), "stop_price": float(self.stop_price),
            "take_profit_price": float(self.take_profit_price) if self.take_profit_price is not None else None,
            "status": self.status,
        }


@dataclass(frozen=True)
class OcoCheckResult:
    """Outcome of a `ProtectiveOcoMonitor` coverage verification."""

    symbol: str
    pos_qty: Decimal
    covered_qty: Decimal
    stop_price: Decimal
    status: str
    is_covered: bool
    triggered_entry_freeze: bool
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class ProtectiveOcoStoreConfig:
    """Immutable connection and broker/market configuration for `ProtectiveOcoPgStore`."""

    dsn: str | None = None
    broker: str = "alpaca"
    market: str = "US_EQUITY"
    connect_timeout_secs: int = 3

    def __post_init__(self) -> None:
        resolved = resolve_database_dsn(self.dsn)
        object.__setattr__(self, "dsn", resolved)
        object.__setattr__(self, "broker", str(self.broker or "alpaca").strip().lower() or "alpaca")
        object.__setattr__(self, "market", str(self.market or "US_EQUITY").strip().upper() or "US_EQUITY")
        object.__setattr__(self, "connect_timeout_secs", max(1, int(self.connect_timeout_secs)))


@dataclass(frozen=True, slots=True)
class MissingOcoBreachRecord:
    """Strongly-typed fail-closed audit payload persisted when OCO protection is missing."""

    coverage: ProtectiveOrderCoverage
    pos_qty: Decimal
    uncovered_qty: Decimal
    reason: str
    dedup_key: str


def _parse_optional_uuid(raw_val: Any) -> UUID | None:
    if not raw_val or isinstance(raw_val, UUID):
        return raw_val if isinstance(raw_val, UUID) else None
    try:
        return UUID(str(raw_val))
    except (TypeError, ValueError):
        return None


def _row_to_coverage(row: Mapping[str, Any], default_broker: str) -> ProtectiveOrderCoverage | None:
    norm_sym = _normalize_symbol(row.get("symbol"))
    if not norm_sym:
        return None
    raw_tp = row.get("take_profit_price")
    return ProtectiveOrderCoverage(
        symbol=norm_sym,
        broker=str(row.get("broker") or default_broker),
        broker_order_id=str(row.get("broker_order_id") or "").strip(),
        covered_qty=_to_decimal(row.get("qty"), "0"),
        stop_price=_to_decimal(row.get("stop_price"), "0"),
        take_profit_price=_to_decimal(raw_tp, "0") if raw_tp is not None else None,
        status=str(row.get("status") or "MISSING").strip().upper(),
        item_id=_parse_optional_uuid(row.get("item_id")),
    )


def _resolve_active_item_id(cur: Any, symbol: str, market: str, broker: str) -> str | None:
    cur.execute(
        """
        SELECT i.item_id
        FROM trading_plan_items i
        JOIN trading_plans p ON p.plan_id = i.plan_id
        WHERE i.symbol = %s
          AND p.status = 'LOCKED'
          AND UPPER(p.market) = UPPER(%s)
          AND LOWER(i.broker) = LOWER(%s)
        ORDER BY p.trading_date DESC, p.locked_at DESC NULLS LAST
        LIMIT 1
        """,
        (symbol, market, broker),
    )
    row = cur.fetchone()
    return str(row["item_id"]) if row and row.get("item_id") else None


def _upsert_coverage_row(
    cur: Any,
    coverage: ProtectiveOrderCoverage,
    market: str,
    status_override: str | None = None,
) -> None:
    if _is_go_broker_truth_writer(cur):
        cur.execute("SELECT pg_notify('broker_truth_refresh', 'protective_oco')")
        return
    item_id_val = (
        str(coverage.item_id)
        if coverage.item_id is not None
        else _resolve_active_item_id(cur, coverage.symbol, market, coverage.broker)
    )
    cur.execute(
        _UPSERT_PROTECTIVE_SQL,
        (coverage.broker, coverage.symbol, item_id_val, coverage.broker_order_id,
         coverage.covered_qty, coverage.stop_price, coverage.take_profit_price, status_override or coverage.status),
    )


def _upsert_exit_failed_fact(cur: Any, symbol: str) -> None:
    if not pg_table_exists(cur, "health_facts"):
        return
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from quant_kernel.contracts import ClearPolicyKind
    from quant_kernel.contracts import FactOwner
    from quant_kernel.contracts import HealthDetailCode
    from quant_kernel.contracts import HealthFactKind
    from quant_kernel.contracts import HealthFactWrite
    from quant_kernel.contracts import HealthScope
    from quant_kernel.contracts import ScopeKind
    from quant_kernel.contracts import raise_health_fact_in_tx

    now_dt = datetime.now(tz=UTC)
    ny_session = now_dt.astimezone(ZoneInfo("America/New_York")).date()
    raise_health_fact_in_tx(
        cur,
        HealthFactWrite(
            kind=HealthFactKind.EXIT_EXECUTION_FAILED,
            scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=symbol.strip().upper()),
            owner=FactOwner.NAUTILUS_EXIT,
            detail=HealthDetailCode.STOP_QTY_OR_PRICE_DEFICIT,
            clear_policy=ClearPolicyKind.HUMAN_ACK,
            observed_session=ny_session,
            observed_at_ns=int(now_dt.timestamp() * 1_000_000_000),
        ),
    )


def _insert_entry_freeze_and_alert(cur: Any, breach: MissingOcoBreachRecord) -> None:
    cov = breach.coverage
    _upsert_exit_failed_fact(cur, cov.symbol)
    cur.execute("SELECT pg_notify('nautilus_plan_gate_sync', 'protective_oco_exit_failed')")
    payload = {
        "broker": cov.broker,
        "symbol": cov.symbol,
        "pos_qty": str(breach.pos_qty),
        "covered_qty": str(cov.covered_qty),
        "uncovered_qty": str(breach.uncovered_qty),
        "stop_price": str(cov.stop_price),
        "status": "MISSING",
        "entry_freeze": True,
        "reason": breach.reason,
    }
    cur.execute(
        """
        INSERT INTO alert_outbox (
            event_type, severity, source, title, body, payload, dedup_key, status
        ) VALUES (
            'RECONCILIATION_MISMATCH', 'CRITICAL', 'nautilus:protective_oco_monitor',
            %s, %s, %s::jsonb, %s, 'PENDING'
        )
        ON CONFLICT (dedup_key)
            WHERE dedup_key IS NOT NULL AND status IN ('PENDING', 'FAILED')
        DO NOTHING
        """,
        (f"Protective OCO coverage missing for {cov.symbol}", breach.reason, json.dumps(payload), breach.dedup_key),
    )


class ProtectiveOcoPgStore:
    """Hydrates `protective_orders` at startup and persists OCO / fail-closed transitions asynchronously."""

    def __init__(self, config: ProtectiveOcoStoreConfig, worker: AsyncPgWorker) -> None:
        self._config = config
        self._worker: AsyncPgWorker | None = worker

    @property
    def dsn(self) -> str:
        return str(self._config.dsn or "")

    @property
    def broker(self) -> str:
        return self._config.broker

    @property
    def market(self) -> str:
        return self._config.market

    @property
    def worker(self) -> AsyncPgWorker | None:
        return self._worker

    def hydrate_all(self) -> tuple[dict[str, ProtectiveOrderCoverage], dict[str, ProtectiveOrderCoverage]]:
        """Load all persisted `protective_orders` rows keyed by symbol and broker_order_id."""
        by_sym: dict[str, ProtectiveOrderCoverage] = {}
        by_id: dict[str, ProtectiveOrderCoverage] = {}
        if not self.dsn:
            return by_sym, by_id
        try:
            with contextlib.closing(
                psycopg2.connect(self.dsn, cursor_factory=RealDictCursor, connect_timeout=self._config.connect_timeout_secs)
            ) as conn, conn.cursor() as cur:
                if not pg_table_exists(cur, "protective_orders"):
                    return by_sym, by_id
                cur.execute(f"{_SELECT_PROTECTIVE_COLS} WHERE LOWER(broker) = LOWER(%s)", (self._config.broker,))
                for row in cur.fetchall() or []:
                    cov = _row_to_coverage(row, self._config.broker)
                    if cov is None:
                        continue
                    by_sym[cov.symbol] = cov
                    if cov.broker_order_id:
                        by_id[cov.broker_order_id] = cov
                return by_sym, by_id
        except Exception as exc:
            logger.error("ProtectiveOcoMonitor failed to hydrate protective_orders on startup: %s", exc, exc_info=True)
            raise

    def refresh_symbol(self, symbol: str) -> ProtectiveOrderCoverage | None:
        """Reload latest `protective_orders` row for `symbol` using bounded timeout."""
        norm_sym = _normalize_symbol(symbol)
        if not norm_sym or not self.dsn:
            return None
        try:
            timeout_secs = max(1, min(self._config.connect_timeout_secs, 2))
            with contextlib.closing(
                psycopg2.connect(
                    self.dsn, cursor_factory=RealDictCursor, connect_timeout=timeout_secs, options="-c statement_timeout=1500",
                )
            ) as conn, conn.cursor() as cur:
                if not pg_table_exists(cur, "protective_orders"):
                    return None
                cur.execute(f"{_SELECT_PROTECTIVE_COLS} WHERE LOWER(broker) = LOWER(%s) AND symbol = %s", (self._config.broker, norm_sym))
                row = cur.fetchone()
                return _row_to_coverage(row, self._config.broker) if row else None
        except Exception as exc:
            logger.error("ProtectiveOcoMonitor failed to refresh protective_orders for %s: %s", norm_sym, exc, exc_info=True)
            raise

    def persist_coverage(self, coverage: ProtectiveOrderCoverage) -> None:
        """Enqueue async upsert of `coverage` into `protective_orders`."""
        worker = self._worker
        if worker is None:
            return
        market = self._config.market
        worker.submit(lambda cur: _upsert_coverage_row(cur, coverage, market))

    def persist_missing_breach(self, breach: MissingOcoBreachRecord) -> None:
        """Enqueue atomic fail-closed write (`protective_orders`, `system_flags`, `alert_outbox`)."""
        worker = self._worker
        if worker is None:
            return
        market = self._config.market

        def _task(cur: Any) -> None:
            _upsert_coverage_row(cur, breach.coverage, market, status_override="MISSING")
            _insert_entry_freeze_and_alert(cur, breach)

        worker.submit(_task)

    def flush(self, timeout_secs: float = 5.0) -> None:
        """Block until pending OCO persistence tasks drain or `timeout_secs` elapses."""
        if self._worker is not None:
            self._worker.flush(timeout_secs=timeout_secs)

    def close(self) -> None:
        """Stop the underlying `AsyncPgWorker` idempotently."""
        worker = self._worker
        self._worker = None
        if worker is None:
            return
        try:
            worker.close()
        except Exception as exc:
            logger.warning("Closing OCO monitor async writer failed: %s", exc)


def build_protective_oco_store(
    config: ProtectiveOcoStoreConfig,
    on_batch_failure: Callable[[Exception], None] | None = None,
) -> ProtectiveOcoPgStore:
    """Create a `ProtectiveOcoPgStore` backed by a dedicated bounded `AsyncPgWorker`."""
    worker = AsyncPgWorker(
        AsyncPgWorkerConfig(
            dsn=str(config.dsn or ""),
            worker_name="nautilus-telemetry-async-db-writer",
            connect_timeout_secs=config.connect_timeout_secs,
            max_retry_buffer=DEFAULT_TELEMETRY_RETRY_BUFFER_SIZE,
        ),
        AsyncPgWorkerCallbacks(on_batch_failure=on_batch_failure),
    )
    return ProtectiveOcoPgStore(config=config, worker=worker)


__all__ = [
    "MissingOcoBreachRecord",
    "OcoCheckResult",
    "ProtectiveOcoPgStore",
    "ProtectiveOcoStoreConfig",
    "ProtectiveOrderCoverage",
    "build_protective_oco_store",
    "pg_table_exists",
]
