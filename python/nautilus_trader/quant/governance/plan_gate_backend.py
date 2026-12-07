"""In-memory O(1) Rust `PlanGate` backend synchronized with PostgreSQL via `LISTEN/NOTIFY` and async write-behind persistence."""

from __future__ import annotations

import json
import logging
import os
import queue
import select
import threading
import time
import types
import weakref
from collections import deque
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Any
from typing import Callable
from typing import Dict
from typing import List
from typing import Mapping
from typing import Sequence
from typing import Tuple
from uuid import UUID
from uuid import uuid5

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
from psycopg2.extras import RealDictCursor
from psycopg2.extras import register_uuid
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader._libnautilus.quant_execution import RustPlanGateDecision
from nautilus_trader._libnautilus.quant_execution import RustPlanGateEngine
from nautilus_trader._libnautilus.quant_execution import RustPlanGateOrderRequest
from nautilus_trader._libnautilus.quant_execution import RustPlanItemEnvelope
from nautilus_trader._libnautilus.quant_execution import RustStopFloorPolicy
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderType
from nautilus_trader.quant.contracts.execution_seams import DEFAULT_MAX_BUFFERED_ALERTS
from nautilus_trader.quant.contracts.execution_seams import EXIT_INTENT_TAGS
from nautilus_trader.quant.contracts.execution_seams import EXIT_ORDER_TAGS
from nautilus_trader.quant.contracts.execution_seams import BackendProbeStatus
from nautilus_trader.quant.contracts.execution_seams import BorrowEligibilityUpdate
from nautilus_trader.quant.contracts.execution_seams import FreezeClearRequest
from nautilus_trader.quant.contracts.execution_seams import FreezeLatchRequest
from nautilus_trader.quant.contracts.execution_seams import FreezeLatchState
from nautilus_trader.quant.contracts.execution_seams import FreezeState
from nautilus_trader.quant.contracts.execution_seams import FreezeStateSnapshot
from nautilus_trader.quant.contracts.execution_seams import LiveStrategyPlanSyncListener
from nautilus_trader.quant.contracts.execution_seams import PdtAccountStateUpdate
from nautilus_trader.quant.contracts.execution_seams import PlanItemSyncDelta
from nautilus_trader.quant.contracts.execution_seams import ReleaseReservationRequest
from nautilus_trader.quant.contracts.models import ManualPaperModeViolationError
from nautilus_trader.quant.contracts.models import PlanContractValidationError
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import _to_decimal
from nautilus_trader.quant.contracts.models import assert_paper_mode_for_manual_item
from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorker
from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorkerCallbacks
from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorkerConfig
from nautilus_trader.quant.governance.async_pg_worker import TaggedAsyncPgTask


register_uuid()

logger = logging.getLogger(__name__)

ADMISSIBLE_ENTRY_ITEM_STATUSES = ("ARMED", "TRIGGERED", "PARTIALLY_FILLED")
NOTIFY_CHANNEL = "nautilus_plan_gate_sync"
_ = (EXIT_INTENT_TAGS, EXIT_ORDER_TAGS)


@dataclass(frozen=True)
class PlanGateOrderRequest:
    """Normalized pre-trade order admission request evaluated by a `PlanGateBackend`."""

    client_order_id: str
    strategy_id: str
    instrument_id: str
    symbol: str
    venue: str
    order_side: OrderSide
    order_type: OrderType
    quantity: Decimal
    is_reduce_only: bool
    evaluation_ts: datetime
    limit_price: Decimal | None = None
    reference_price: Decimal | None = None
    stop_loss_price: Decimal | None = None
    atr: Decimal | None = None
    collar_market_order: bool = True
    is_exit_intent: bool = False
    cache_open_entry_qty: Decimal = Decimal(0)
    cache_filled_entry_qty: Decimal = Decimal(0)

    def to_rust_request(
        self,
        stop_floor_policy: RustStopFloorPolicy = RustStopFloorPolicy.StrictPlanInitialStop,
    ) -> RustPlanGateOrderRequest:
        eval_ts = (
            self.evaluation_ts
            if self.evaluation_ts.tzinfo is not None
            else self.evaluation_ts.replace(tzinfo=UTC)
        )
        eval_ns = int(eval_ts.timestamp() * 1_000_000_000)
        return RustPlanGateOrderRequest(
            client_order_id=self.client_order_id,
            strategy_id=self.strategy_id,
            instrument_id=self.instrument_id,
            symbol=self.symbol,
            venue=self.venue,
            order_side=str(self.order_side),
            order_type=str(self.order_type),
            quantity=str(self.quantity),
            is_reduce_only=bool(self.is_reduce_only),
            evaluation_ts_ns=eval_ns,
            evaluation_ts_iso=eval_ts.isoformat(),
            limit_price=str(self.limit_price) if self.limit_price is not None else None,
            reference_price=(
                str(self.reference_price) if self.reference_price is not None else None
            ),
            atr=str(self.atr) if self.atr is not None else None,
            collar_market_order=bool(self.collar_market_order),
            is_exit_intent=bool(self.is_exit_intent),
            cache_open_entry_qty=str(self.cache_open_entry_qty),
            cache_filled_entry_qty=str(self.cache_filled_entry_qty),
            stop_loss_price=(
                str(self.stop_loss_price)
                if self.stop_loss_price is not None
                else None
            ),
        ).with_stop_floor_policy(stop_floor_policy)


@dataclass(frozen=True)
class PlanGateDecision:
    """Authoritative pre-trade admission decision returned by a `PlanGateBackend`."""

    allowed: bool
    reason: str | None = None
    is_exit_bypass: bool = False
    derived_limit_price: Decimal | None = None
    item_id: UUID | None = None
    plan_id: UUID | None = None

    @classmethod
    def from_rust_decision(cls, decision: RustPlanGateDecision) -> PlanGateDecision:
        return cls(
            allowed=bool(decision.allowed),
            reason=decision.reason,
            is_exit_bypass=bool(decision.is_exit_bypass),
            derived_limit_price=(
                Decimal(decision.derived_limit_price)
                if decision.derived_limit_price is not None
                else None
            ),
            item_id=UUID(decision.item_id) if decision.item_id is not None else None,
            plan_id=UUID(decision.plan_id) if decision.plan_id is not None else None,
        )


def _plan_item_to_rust_envelope(item: PlanItemContract) -> RustPlanItemEnvelope:
    valid_until = (
        item.risk_envelope.valid_until
        if item.risk_envelope.valid_until.tzinfo is not None
        else item.risk_envelope.valid_until.replace(tzinfo=UTC)
    )
    eff_daily_atr = (
        item.daily_atr_14
        if item.daily_atr_14 is not None and item.daily_atr_14 > Decimal(0)
        else (
            item.risk_envelope.daily_atr_14
            if item.risk_envelope.daily_atr_14 is not None
            and item.risk_envelope.daily_atr_14 > Decimal(0)
            else None
        )
    )
    return RustPlanItemEnvelope(
        item_id=str(item.item_id),
        plan_id=str(item.plan_id),
        symbol=item.symbol,
        side=item.risk_envelope.side.value,
        status=item.status,
        target_qty=str(item.risk_envelope.target_qty),
        approved_qty_cap=str(item.risk_envelope.approved_qty_cap),
        target_notional_usd=str(item.risk_envelope.target_notional_usd),
        filled_qty=str(item.filled_qty),
        valid_until_ns=int(valid_until.timestamp() * 1_000_000_000),
        valid_until_iso=valid_until.isoformat(),
        limit_collar_pct=str(item.risk_envelope.collar.limit_collar_pct),
        limit_collar_atr=str(item.risk_envelope.collar.limit_collar_atr),
        initial_stop_price=str(item.risk_envelope.initial_stop_price),
        max_risk_budget_usd=str(item.risk_envelope.max_risk_budget_usd),
        daily_atr_14=str(eff_daily_atr) if eff_daily_atr is not None else None,
    ).with_quote_stale_ns(item.risk_envelope.quote_stale_ns)


class ReentryPolicy(str, Enum):
    """Intraday same-symbol reentry policy after position close."""

    SINGLE_CYCLE = "SINGLE_CYCLE"
    MULTI_CYCLE = "MULTI_CYCLE"


class PlanGateMutationKind(str, Enum):
    """Typed mutation kinds drained from `RustPlanGateEngine` or control requests."""

    ORDER_ADMITTED = "ORDER_ADMITTED"
    ORDER_DENIED = "ORDER_DENIED"
    RELEASE_RESERVATION = "RELEASE_RESERVATION"
    RECONCILE_RESERVATION = "RECONCILE_RESERVATION"
    SET_ENTRY_FREEZE = "SET_ENTRY_FREEZE"


def _str_val(raw: Mapping[str, object], key: str, default: str = "") -> str:
    val = raw.get(key)
    return str(val) if val is not None and val != "" else default


def _opt_str(raw: Mapping[str, object], key: str) -> str | None:
    val = raw.get(key)
    return str(val) if val is not None else None


def _dec_val(raw: Mapping[str, object], key: str) -> Decimal:
    val = raw.get(key)
    return Decimal("0" if val is None else str(val))


@dataclass(frozen=True, slots=True)
class PlanGateMutationRecord:
    """Strongly-typed immutable write-behind mutation record for PostgreSQL."""

    kind: PlanGateMutationKind
    symbol: str = ""
    client_order_id: str = ""
    strategy_id: str = ""
    instrument_id: str = ""
    order_side: str = ""
    quantity: Decimal = Decimal(0)
    new_reserved_qty: Decimal = Decimal(0)
    added_notional_usd: Decimal = Decimal(0)
    released_notional_usd: Decimal = Decimal(0)
    new_reserved_notional_usd: Decimal = Decimal(0)
    item_id: str | None = None
    plan_id: str | None = None
    reason: str = ""
    severity: str = "WARN"
    freeze_state: FreezeState = FreezeState.FROZEN
    updated_by: str = "nautilus:plan_gate"
    alert_event_type: str = "PLAN_GATE_ENTRY_FREEZE"

    @classmethod
    def from_rust_payload(cls, raw: Mapping[str, object]) -> PlanGateMutationRecord:
        """Parses and validates a PyO3 mutation mapping into `PlanGateMutationRecord`."""
        kind = PlanGateMutationKind(_str_val(raw, "kind"))
        freeze_state = FreezeState.FROZEN if bool(raw.get("active", True)) else FreezeState.UNFROZEN
        return cls(
            kind=kind,
            symbol=_str_val(raw, "symbol"),
            client_order_id=_str_val(raw, "client_order_id"),
            strategy_id=_str_val(raw, "strategy_id"),
            instrument_id=_str_val(raw, "instrument_id"),
            order_side=_str_val(raw, "order_side"),
            quantity=_dec_val(raw, "quantity"),
            new_reserved_qty=_dec_val(raw, "new_reserved_qty"),
            added_notional_usd=_dec_val(raw, "added_notional_usd"),
            released_notional_usd=_dec_val(raw, "released_notional_usd"),
            new_reserved_notional_usd=_dec_val(raw, "new_reserved_notional_usd"),
            item_id=_opt_str(raw, "item_id"),
            plan_id=_opt_str(raw, "plan_id"),
            reason=_str_val(raw, "reason"),
            severity=_str_val(raw, "severity", "WARN"),
            freeze_state=freeze_state,
            updated_by=_str_val(raw, "updated_by", "nautilus:plan_gate"),
            alert_event_type=_str_val(raw, "alert_event_type", "PLAN_GATE_ENTRY_FREEZE"),
        )


@dataclass(frozen=True, slots=True)
class PlanGateConfig:
    """Immutable configuration for in-memory `InProcessPlanGate`."""

    trading_date: date | None = None
    market: str = "US_EQUITY"
    plan_items: tuple[PlanItemContract, ...] = ()
    initial_freeze_reason: str = ""
    reentry_policy: ReentryPolicy = ReentryPolicy.SINGLE_CYCLE


@dataclass(frozen=True, slots=True)
class PostgresPlanGateSyncConfig:
    """Immutable PostgreSQL sync configuration for `PostgresPlanGateSync`."""

    dsn: str
    market: str = "US_EQUITY"
    trading_date: date | None = None
    connect_timeout_secs: int = 3


class PlanGateMutationApplier:
    """Translates typed `PlanGateMutationRecord` values into `TaggedAsyncPgTask` SQL writers."""

    def __init__(self, market: str, trading_date: date | None = None) -> None:
        self._market = market
        self._state_lock = threading.Lock()
        self._trading_date = trading_date

    def set_trading_date(self, trading_date: date | None) -> None:
        with self._state_lock:
            self._trading_date = trading_date

    def build_tagged_task(self, record: PlanGateMutationRecord) -> TaggedAsyncPgTask:
        tag = ""
        if record.kind is PlanGateMutationKind.SET_ENTRY_FREEZE:
            tag = "SET_ENTRY_FREEZE_ACTIVE" if record.freeze_state is FreezeState.FROZEN else "SET_ENTRY_FREEZE_INACTIVE"
        return TaggedAsyncPgTask(task=lambda cur, rec=record: self._apply_record(cur, rec), tag=tag)

    def _apply_record(self, cur: Any, rec: PlanGateMutationRecord) -> None:
        handlers = {
            PlanGateMutationKind.ORDER_ADMITTED: self._apply_order_admitted,
            PlanGateMutationKind.ORDER_DENIED: self._apply_order_denied,
            PlanGateMutationKind.RELEASE_RESERVATION: self._apply_release_reservation,
            PlanGateMutationKind.RECONCILE_RESERVATION: self._apply_reconcile_reservation,
            PlanGateMutationKind.SET_ENTRY_FREEZE: self._apply_set_entry_freeze,
        }
        handlers[rec.kind](cur, rec)

    def _apply_order_admitted(self, cur: Any, rec: PlanGateMutationRecord) -> None:
        cur.execute(
            "UPDATE trading_plan_items SET filled_qty = %s, reserved_notional_usd = reserved_notional_usd + %s, "
            "status = CASE WHEN status = 'ARMED' THEN 'TRIGGERED' ELSE status END, updated_at = NOW() "
            "WHERE item_id = %s AND status NOT IN ('FILLED', 'EXPIRED', 'CANCELLED', 'CLOSED')",
            (rec.new_reserved_qty, rec.added_notional_usd, rec.item_id),
        )
        payload = json.dumps({
            "client_order_id": rec.client_order_id, "symbol": rec.symbol,
            "quantity": str(rec.quantity), "reserved_qty_after": str(rec.new_reserved_qty),
        })
        cur.execute(
            "INSERT INTO trading_plan_events (plan_id, item_id, event_type, actor, reason, payload) "
            "VALUES (%s, (SELECT item_id FROM trading_plan_items WHERE item_id = %s), 'ORDER_ADMITTED', %s, %s, %s::jsonb)",
            (rec.plan_id, rec.item_id, f"nautilus:plan_gate:{rec.strategy_id}", "Pre-trade PlanGate admission passed", payload),
        )

    def _apply_order_denied(self, cur: Any, rec: PlanGateMutationRecord) -> None:
        payload = json.dumps({
            "client_order_id": rec.client_order_id, "strategy_id": rec.strategy_id,
            "instrument_id": rec.instrument_id, "symbol": rec.symbol, "quantity": str(rec.quantity),
            "reason": rec.reason, "item_id": rec.item_id, "plan_id": rec.plan_id,
        })
        cur.execute(
            "INSERT INTO alert_outbox (event_type, severity, source, title, body, payload, dedup_key, status) "
            "VALUES ('PLAN_GATE_ORDER_DENIED', %s, 'nautilus:plan_gate', %s, %s, %s::jsonb, %s, 'PENDING')",
            (rec.severity, f"PlanGate denied {rec.order_side} {rec.symbol}", rec.reason or "PLAN_GATE_DENIED", payload, f"plan_gate_deny:{rec.client_order_id}"),
        )
        if rec.plan_id and rec.item_id:
            cur.execute(
                "INSERT INTO trading_plan_events (plan_id, item_id, event_type, actor, reason, payload) "
                "VALUES (%s, (SELECT item_id FROM trading_plan_items WHERE item_id = %s), 'ORDER_DENIED', %s, %s, %s::jsonb)",
                (rec.plan_id, rec.item_id, f"nautilus:plan_gate:{rec.strategy_id}", rec.reason or "PLAN_GATE_DENIED", payload),
            )

    def _apply_release_reservation(self, cur: Any, rec: PlanGateMutationRecord) -> None:
        with self._state_lock:
            td = self._trading_date
        if rec.item_id:
            cur.execute(
                "UPDATE trading_plan_items SET filled_qty = %s, "
                "reserved_notional_usd = CASE WHEN %s = 0 THEN 0 ELSE GREATEST(0, COALESCE(reserved_notional_usd, 0) - %s) END, "
                "status = CASE WHEN (GREATEST(0, COALESCE(filled_qty, 0) - %s) = 0 OR %s = 0) AND status = 'TRIGGERED' THEN 'ARMED' ELSE status END, "
                "updated_at = NOW() WHERE item_id = %s AND status NOT IN ('FILLED', 'EXPIRED', 'CANCELLED', 'CLOSED')",
                (rec.new_reserved_qty, rec.new_reserved_qty, rec.released_notional_usd, rec.quantity, rec.new_reserved_qty, rec.item_id),
            )
        elif td is not None:
            cur.execute(
                "UPDATE trading_plan_items i SET filled_qty = GREATEST(0, COALESCE(i.filled_qty, 0) - %s), "
                "reserved_notional_usd = CASE WHEN GREATEST(0, COALESCE(i.filled_qty, 0) - %s) = 0 OR %s = 0 THEN 0 "
                "ELSE GREATEST(0, COALESCE(i.reserved_notional_usd, 0) - %s) END, "
                "status = CASE WHEN GREATEST(0, COALESCE(i.filled_qty, 0) - %s) = 0 AND i.status = 'TRIGGERED' THEN 'ARMED' ELSE i.status END, "
                "updated_at = NOW() FROM trading_plans p WHERE p.plan_id = i.plan_id AND p.trading_date = %s "
                "AND p.market = %s AND p.status = 'LOCKED' AND i.symbol = %s AND i.status NOT IN ('FILLED', 'EXPIRED', 'CANCELLED', 'CLOSED')",
                (rec.quantity, rec.quantity, rec.new_reserved_qty, rec.released_notional_usd, rec.quantity, td, self._market, rec.symbol),
            )

    def _apply_reconcile_reservation(self, cur: Any, rec: PlanGateMutationRecord) -> None:
        if rec.item_id:
            cur.execute(
                "UPDATE trading_plan_items SET filled_qty = %s, reserved_notional_usd = %s, updated_at = NOW() "
                "WHERE item_id = %s AND status NOT IN ('FILLED', 'EXPIRED', 'CANCELLED', 'CLOSED')",
                (rec.new_reserved_qty, rec.new_reserved_notional_usd, rec.item_id),
            )

    def _apply_set_entry_freeze(self, cur: Any, rec: PlanGateMutationRecord) -> None:
        active_val = rec.freeze_state is FreezeState.FROZEN
        reason_val = rec.reason
        updated_by_val = rec.updated_by or "nautilus:plan_gate"
        alert_type = rec.alert_event_type or "PLAN_GATE_ENTRY_FREEZE"
        cur.execute(
            "INSERT INTO system_flags (flag, active, reason, set_by, updated_at) VALUES ('ENTRY_FREEZE', %s, %s, %s, NOW()) "
            "ON CONFLICT (flag) DO UPDATE SET active = EXCLUDED.active, reason = EXCLUDED.reason, set_by = EXCLUDED.set_by, updated_at = NOW()",
            (active_val, reason_val, updated_by_val),
        )
        cur.execute(
            "INSERT INTO system_flag_events (flag, active, reason, set_by, ts) VALUES ('ENTRY_FREEZE', %s, %s, %s, NOW())",
            (active_val, reason_val, updated_by_val),
        )
        if active_val:
            payload = json.dumps({"flag": "ENTRY_FREEZE", "active": True, "reason": reason_val, "updated_by": updated_by_val, "event_type": alert_type})
            cur.execute(
                "INSERT INTO alert_outbox (event_type, severity, source, title, body, payload, dedup_key, status) "
                "VALUES (%s, 'CRITICAL', %s, %s, %s, %s::jsonb, %s, 'PENDING')",
                (alert_type, updated_by_val, f"PlanGate ENTRY_FREEZE activated ({updated_by_val})", reason_val or "ENTRY_FREEZE activated", payload, f"plan_gate_freeze:{updated_by_val}:{reason_val[:64]}"),
            )


class _AsyncPlanGateDbWorker:
    """Dedicated background write-behind worker holding a persistent PostgreSQL connection."""

    def __init__(
        self,
        dsn: str,
        market: str,
        trading_date: date | None,
        connect_timeout_secs: int,
        rust_engine: RustPlanGateEngine,
        on_write_failure: Callable[[str], None] | None = None,
        on_freeze_persisted: Callable[[bool], None] | None = None,
    ) -> None:
        self._dsn = dsn
        self._market = market
        self._trading_date = trading_date
        self._connect_timeout_secs = connect_timeout_secs
        self._rust_engine: RustPlanGateEngine | None = rust_engine
        self._on_write_failure: Callable[[str], None] | None = None
        self._on_write_failure_weak: weakref.WeakMethod[Any] | None = None
        if on_write_failure is not None:
            if isinstance(on_write_failure, types.MethodType):
                self._on_write_failure_weak = weakref.WeakMethod(on_write_failure)
            else:
                self._on_write_failure = on_write_failure
        self._on_freeze_persisted: Callable[[bool], None] | None = None
        self._on_freeze_persisted_weak: weakref.WeakMethod[Any] | None = None
        if on_freeze_persisted is not None:
            if isinstance(on_freeze_persisted, types.MethodType):
                self._on_freeze_persisted_weak = weakref.WeakMethod(on_freeze_persisted)
            else:
                self._on_freeze_persisted = on_freeze_persisted
        self._state_lock = threading.Lock()
        self._retry_buffer: List[Dict[str, Any]] = []
        self._has_failed_writes: bool = False
        self._in_flight_count: int = 0
        self._consecutive_failures: int = 0
        self._next_retry_monotonic: float = 0.0
        self._queue: queue.Queue[Dict[str, Any] | None] = queue.Queue()
        self._applier = PlanGateMutationApplier(market, trading_date)
        self._write_conn: Any | None = None
        self._thread = threading.Thread(
            target=self._run_loop,
            name="nautilus-plangate-async-db-writer",
            daemon=True,
        )
        self._thread.start()

    @property
    def pending_count(self) -> int:
        with self._state_lock:
            return len(self._retry_buffer) + self._in_flight_count + self._queue.qsize()

    def set_trading_date(self, trading_date: date | None) -> None:
        with self._state_lock:
            self._trading_date = trading_date
        self._applier.set_trading_date(trading_date)

    @property
    def has_failed_writes(self) -> bool:
        with self._state_lock:
            return self._has_failed_writes

    @property
    def has_failed_or_pending_freeze(self) -> bool:
        with self._state_lock:
            if self._has_failed_writes:
                return True
            return any(
                m.get("kind") == "SET_ENTRY_FREEZE" and bool(m.get("active", True))
                for m in self._retry_buffer
            )

    def enqueue_mutations(self, raw_mutations: Sequence[Any]) -> None:
        for raw in raw_mutations:
            try:
                parsed = dict(raw) if isinstance(raw, Mapping) else json.loads(raw)
                self._queue.put_nowait(parsed)
            except Exception as exc:
                logger.error("Failed to enqueue PlanGate mutation: %s", exc)

    def flush(self, timeout_secs: float = 5.0) -> None:
        if not self._thread.is_alive():
            return
        done = threading.Event()
        self._queue.put({"kind": "__FLUSH__", "event": done})
        done.wait(timeout=max(0.05, float(timeout_secs)))

    def _resolve_write_failure_cb(self) -> Callable[[str], None] | None:
        if self._on_write_failure is not None:
            return self._on_write_failure
        if self._on_write_failure_weak is not None:
            return self._on_write_failure_weak()
        return None

    def _resolve_freeze_persisted_cb(self) -> Callable[[bool], None] | None:
        if self._on_freeze_persisted is not None:
            return self._on_freeze_persisted
        if self._on_freeze_persisted_weak is not None:
            return self._on_freeze_persisted_weak()
        return None

    def close(self) -> None:
        self._queue.put(None)
        if self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join(timeout=2.0)
        self._close_write_conn()
        self._on_write_failure = None
        self._on_write_failure_weak = None
        self._on_freeze_persisted = None
        self._on_freeze_persisted_weak = None
        self._rust_engine = None
        with self._state_lock:
            self._retry_buffer.clear()

    def _close_write_conn(self) -> None:
        conn = self._write_conn
        self._write_conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception as exc:
                logger.debug("Closing plan gate write connection failed: %s", exc)

    def _ensure_conn(self) -> Any:
        if self._write_conn is None or getattr(self._write_conn, "closed", 1) != 0:
            self._write_conn = psycopg2.connect(
                self._dsn,
                cursor_factory=RealDictCursor,
                connect_timeout=self._connect_timeout_secs,
            )
        return self._write_conn

    def _handle_batch_failure(
        self,
        failed_mutations: Sequence[Dict[str, Any]],
        exc: Exception,
    ) -> None:
        reason = f"ASYNC_DB_WRITER_FAILURE: {exc}"
        logger.error(
            "PlanGate async write-behind failed (triggering ENTRY_FREEZE): %s", exc
        )
        self._close_write_conn()
        freeze_mutation = {
            "kind": "SET_ENTRY_FREEZE",
            "active": True,
            "reason": reason,
            "updated_by": "nautilus:plan_gate:async_writer",
            "alert_event_type": "PLAN_GATE_ASYNC_DB_WRITE_FAILED",
        }
        with self._state_lock:
            existing_retry = [
                dict(m)
                for m in self._retry_buffer
                if m is not None and m.get("kind") != "__FLUSH__"
            ]
            for m in failed_mutations:
                if m is not None and m.get("kind") != "__FLUSH__":
                    existing_retry.append(dict(m))
            deduped: List[Dict[str, Any]] = [
                m
                for m in existing_retry
                if not (
                    m.get("kind") == "SET_ENTRY_FREEZE"
                    and bool(m.get("active", True))
                    and m.get("alert_event_type") == "PLAN_GATE_ASYNC_DB_WRITE_FAILED"
                )
            ]
            deduped.append(freeze_mutation)
            if len(deduped) > 4096:
                deduped = deduped[-4096:]
            self._retry_buffer = deduped
            self._has_failed_writes = True
            self._in_flight_count = 0
            self._consecutive_failures += 1
            backoff = min(30.0, 0.5 * (2 ** min(self._consecutive_failures, 6)))
            self._next_retry_monotonic = time.monotonic() + backoff

        write_failure_cb = self._resolve_write_failure_cb()
        if write_failure_cb is not None:
            try:
                write_failure_cb(reason)
            except Exception as cb_exc:
                logger.error("PlanGate write failure callback error: %s", cb_exc)
        rust_engine = self._rust_engine
        if rust_engine is not None:
            if write_failure_cb is None:
                rust_engine.set_entry_freeze(True, reason)
            rust_engine.set_backend_unavailable(
                True, f"ENTRY_FREEZE_ACTIVE: {reason}"
            )

    def _flush_batch(self, batch: Sequence[Dict[str, Any]]) -> bool:
        with self._state_lock:
            combined: List[Dict[str, Any]] = list(self._retry_buffer)
            self._retry_buffer.clear()
            for m in batch:
                if m is not None and m.get("kind") != "__FLUSH__":
                    combined.append(dict(m))
            self._in_flight_count = len(combined)

        if not combined:
            with self._state_lock:
                self._in_flight_count = 0
            return True

        try:
            conn = self._ensure_conn()
            with conn, conn.cursor() as cur:
                for mutation in combined:
                    self._applier.build_tagged_task(PlanGateMutationRecord.from_rust_payload(mutation)).task(cur)
            with self._state_lock:
                self._has_failed_writes = False
                self._in_flight_count = 0
                self._consecutive_failures = 0
                self._next_retry_monotonic = 0.0
            freeze_persisted_cb = self._resolve_freeze_persisted_cb()
            if freeze_persisted_cb is not None:
                for m in combined:
                    if m.get("kind") == "SET_ENTRY_FREEZE":
                        try:
                            freeze_persisted_cb(bool(m.get("active", True)))
                        except Exception as exc:
                            logger.warning("Freeze persisted callback failed: %s", exc)
            return True
        except Exception as exc:
            self._handle_batch_failure(combined, exc)
            return False

    def _run_loop(self) -> None:
        try:
            while True:
                try:
                    item = self._queue.get(timeout=0.5)
                except queue.Empty:
                    now_mono = time.monotonic()
                    with self._state_lock:
                        has_retries = bool(self._retry_buffer)
                        should_retry = (
                            has_retries and now_mono >= self._next_retry_monotonic
                        )
                    if should_retry:
                        try:
                            self._flush_batch([])
                        except Exception as exc:
                            self._handle_batch_failure([], exc)
                    elif not has_retries:
                        self._close_write_conn()
                    continue
                if item is None:
                    self._queue.task_done()
                    break
                if item.get("kind") == "__FLUSH__":
                    with self._state_lock:
                        has_retries = bool(self._retry_buffer)
                    if has_retries:
                        try:
                            self._flush_batch([])
                        except Exception as exc:
                            self._handle_batch_failure([], exc)
                    ev = item.get("event")
                    if ev is not None:
                        ev.set()
                    self._queue.task_done()
                    continue

                batch = [item]
                flush_events: List[threading.Event] = []
                should_exit = False
                while True:
                    try:
                        nxt = self._queue.get_nowait()
                        if nxt is None:
                            self._queue.task_done()
                            should_exit = True
                            break
                        if nxt.get("kind") == "__FLUSH__":
                            ev = nxt.get("event")
                            if ev is not None:
                                flush_events.append(ev)
                            self._queue.task_done()
                            continue
                        batch.append(nxt)
                    except queue.Empty:
                        break

                try:
                    self._flush_batch(batch)
                except Exception as exc:
                    self._handle_batch_failure(batch, exc)
                finally:
                    for _ in batch:
                        self._queue.task_done()
                    for ev in flush_events:
                        ev.set()
                if should_exit:
                    break
        finally:
            self._close_write_conn()



def _close_attr_handles(
    obj: Any,
    attrs: Tuple[str, ...],
    closer: Callable[[Any], Any],
    exc_types: Tuple[type[BaseException], ...],
) -> None:
    for attr in attrs:
        handle = getattr(obj, attr, None)
        setattr(obj, attr, None)
        if handle is not None:
            try:
                closer(handle)
            except exc_types as exc:
                logger.debug("Closing plan gate handle skipped (%s): %s", attr, exc)


def _run_close_callbacks(callbacks: List[Callable[[], None]]) -> None:
    pending = list(callbacks)
    callbacks.clear()
    for cb in pending:
        try:
            cb()
        except Exception as exc:
            logger.warning("Plan gate close callback failed: %s", exc)


def _first_non_empty(candidates: Sequence[str], fallback: str) -> str:
    return next((item for item in candidates if item), fallback)


def _resolve_freeze_reason(
    candidates: Sequence[str], pg_active: bool, backend_unavail: bool
) -> str:
    fallback = ""
    if pg_active:
        fallback = "PG_ENTRY_FREEZE_ACTIVE"
    elif backend_unavail:
        fallback = "PLAN_GATE_BACKEND_UNAVAILABLE"
    return _first_non_empty(candidates, fallback)


def _split_freeze_parts(reason: str) -> List[str]:
    parts: List[str] = []
    for raw in reason.split("|"):
        cleaned = raw.strip()
        if cleaned:
            parts.append(cleaned)
    return parts


def _merge_freeze_reasons(
    db_freeze_active: bool,
    db_freeze_reason: str,
    guard_reason: str,
    fallback_reason: str,
) -> Tuple[str, List[str]]:
    guard_parts = _split_freeze_parts(guard_reason)
    db_parts = _split_freeze_parts(db_freeze_reason)
    missing = [p for p in guard_parts if p not in db_parts]
    if db_freeze_active and guard_parts:
        return " | ".join(dict.fromkeys(db_parts + guard_parts)), missing
    if guard_parts:
        return " | ".join(dict.fromkeys(guard_parts)), missing
    eff = (db_freeze_reason if db_freeze_active else "") or fallback_reason or "ENTRY_FREEZE"
    return eff, missing


def _is_plan_item_delta(prev: PlanItemContract | None, item: PlanItemContract) -> bool:
    if prev is None:
        return True
    return (
        prev.item_id != item.item_id
        or str(prev.status) != str(item.status)
        or prev.risk_envelope.initial_stop_price != item.risk_envelope.initial_stop_price
        or prev.risk_envelope.approved_qty_cap != item.risk_envelope.approved_qty_cap
    )


def _collect_plan_sync_deltas(
    prior_items: Mapping[str, PlanItemContract],
    current_items: Mapping[str, PlanItemContract],
) -> List[PlanItemSyncDelta]:
    deltas = [
        PlanItemSyncDelta(
            symbol=sym,
            item_id=str(item.item_id),
            status=str(item.status),
            current_stop_price=item.risk_envelope.initial_stop_price,
            approved_qty_cap=item.risk_envelope.approved_qty_cap,
        )
        for sym, item in current_items.items()
        if _is_plan_item_delta(prior_items.get(sym), item)
    ]
    for sym, prev in prior_items.items():
        if sym not in current_items and str(prev.status or "").upper() not in ("CANCELLED", "EXPIRED", "CLOSED"):
            deltas.append(
                PlanItemSyncDelta(
                    symbol=sym,
                    item_id=str(prev.item_id),
                    status="CANCELLED",
                    current_stop_price=prev.risk_envelope.initial_stop_price,
                    approved_qty_cap=Decimal(0),
                )
            )
    return deltas


class PostgresPlanGateBackend:
    """In-memory O(1) Rust `PlanGate` backend synchronized with PostgreSQL via `LISTEN/NOTIFY` and async write-behind persistence."""

    def __init__(
        self,
        dsn: str | None = None,
        trading_date: date | None = None,
        market: str = "US_EQUITY",
        connect_timeout_secs: int = 3,
        *,
        plan_items: Sequence[PlanItemContract] = (),
        entry_freeze: bool = False,
        entry_freeze_reason: str = "",
        persist_to_db: bool = True,
        allow_multi_cycle_reentry: bool = False,
        oco_monitor: Any | None = None,
    ) -> None:
        self._persist_to_db = bool(persist_to_db)
        self._close_callbacks: List[Callable[[], None]] = []
        self._config_freeze_reason: str = ""
        self._pg_entry_freeze_active: bool = False
        self._allow_multi_cycle_reentry = bool(allow_multi_cycle_reentry)
        self._oco_monitor: Any | None = oco_monitor
        self._dsn = resolve_database_dsn(dsn) if (self._persist_to_db or dsn is not None) else ""
        self._trading_date = trading_date
        self._market = market
        self._connect_timeout_secs = max(1, int(connect_timeout_secs))
        init_freeze = bool(entry_freeze)
        init_reason = str(entry_freeze_reason or ("ENTRY_FREEZE" if init_freeze else ""))
        self._rust_engine = RustPlanGateEngine(init_freeze, init_reason)
        self._listen_conn: Any | None = None
        self._query_conn: Any | None = None
        self._listen_stop_event = threading.Event()
        self._listen_wake_r: int | None = None
        self._listen_wake_w: int | None = None
        self._listen_thread: threading.Thread | None = None
        self._listen_poll_lock = threading.Lock()
        self._db_query_lock = threading.Lock()
        self._sync_lock = threading.RLock()
        self._freeze_lock = threading.RLock()
        self._freeze_epoch: int = 0
        self._monotonic_freeze_latched: bool = init_freeze
        self._monotonic_freeze_reason: str = init_reason
        self._external_freeze_guard_fn: Callable[[], str | None] | None = None
        self._db_freeze_persisted: bool = False
        self._failure_freeze_enqueued: bool = False
        self._known_symbols: set[str] = set()
        self._symbol_by_item_id: Dict[str, str] = {}
        self._items_by_symbol: Dict[str, PlanItemContract] = {}
        self._baseline_items_by_symbol: Dict[str, PlanItemContract] = {}
        self._runtime_items_by_symbol: Dict[str, Tuple[PlanItemContract, Decimal | None]] = {}
        self._evicted_runtime_item_ids: set[str] = set()
        self._plan_sync_listeners: List[LiveStrategyPlanSyncListener] = []
        self._released_cap_by_symbol: Dict[str, Decimal] = {}
        self._reentry_cycle_counts: Dict[str, int] = {}
        self._closed_cycle_locked_symbols: set[str] = set()
        self._backend_unavailable_reason: str = ""
        self._alerts: deque[Dict[str, Any]] = deque(maxlen=DEFAULT_MAX_BUFFERED_ALERTS)
        for item in plan_items:
            self.upsert_runtime_plan_item(item, reserved_qty=item.filled_qty)
        self._mutation_applier: PlanGateMutationApplier | None = None
        self._async_writer: AsyncPgWorker | None = None
        if self._persist_to_db:
            self._init_async_persistence()

    def _init_async_persistence(self) -> None:
        self._mutation_applier = PlanGateMutationApplier(self._market, self._trading_date)
        self._async_writer = AsyncPgWorker(
            AsyncPgWorkerConfig(
                dsn=self._dsn,
                worker_name="nautilus-plangate-async-db-writer",
                connect_timeout_secs=self._connect_timeout_secs,
            ),
            AsyncPgWorkerCallbacks(
                on_batch_failure=self._on_async_pg_batch_failure,
                on_batch_committed=self._on_async_pg_batch_committed,
            ),
        )
        self._initialize_sync_and_triggers()

    def _on_async_pg_batch_failure(self, exc: Exception) -> None:
        reason = f"ASYNC_DB_WRITER_FAILURE: {exc}"
        unavail = f"ENTRY_FREEZE_ACTIVE: {reason}"
        self._on_async_write_failure(reason)
        with self._freeze_lock:
            self._backend_unavailable_reason = unavail
        self._rust_engine.set_backend_unavailable(True, unavail)
        writer, applier = self._async_writer, self._mutation_applier
        if writer is None or applier is None:
            return
        with self._freeze_lock:
            already_pending = self._failure_freeze_enqueued and "SET_ENTRY_FREEZE_ACTIVE" in writer.snapshot().pending_tags
            if already_pending:
                return
            self._failure_freeze_enqueued = True
        rec = PlanGateMutationRecord(
            kind=PlanGateMutationKind.SET_ENTRY_FREEZE, freeze_state=FreezeState.FROZEN,
            reason=reason, updated_by="nautilus:plan_gate:async_writer",
            alert_event_type="PLAN_GATE_ASYNC_DB_WRITE_FAILED",
        )
        writer.submit_tagged(applier.build_tagged_task(rec))

    def _on_async_pg_batch_committed(self, committed_tags: tuple[str, ...]) -> None:
        if "SET_ENTRY_FREEZE_ACTIVE" in committed_tags:
            with self._freeze_lock:
                self._failure_freeze_enqueued = False
            self._on_async_freeze_persisted(True)
        elif "SET_ENTRY_FREEZE_INACTIVE" in committed_tags:
            self._on_async_freeze_persisted(False)

    def _enqueue_writer_mutations(self, mutations: Sequence[Mapping[str, Any] | PlanGateMutationRecord]) -> None:
        writer, applier = self._async_writer, self._mutation_applier
        if writer is None or applier is None:
            return
        tasks = [
            applier.build_tagged_task(m if isinstance(m, PlanGateMutationRecord) else PlanGateMutationRecord.from_rust_payload(m))
            for m in mutations
        ]
        if tasks:
            writer.submit_batch(tasks)

    def _has_writer_failed_or_pending_freeze(self) -> bool:
        writer = self._async_writer
        if writer is None:
            return False
        snap = writer.snapshot()
        return bool(snap.has_failed_writes or "SET_ENTRY_FREEZE_ACTIVE" in snap.pending_tags)

    def _writer_is_idle_clean(self) -> bool:
        writer = self._async_writer
        if writer is None:
            return True
        snap = writer.snapshot()
        return not snap.has_failed_writes and snap.pending_count == 0 and "SET_ENTRY_FREEZE_ACTIVE" not in snap.pending_tags

    def _writer_has_pending_or_failed(self) -> bool:
        writer = self._async_writer
        if writer is None:
            return False
        snap = writer.snapshot()
        return bool(snap.pending_count > 0 or snap.has_failed_writes or "SET_ENTRY_FREEZE_ACTIVE" in snap.pending_tags)

    def _on_async_write_failure(self, reason: str) -> None:
        with self._freeze_lock:
            self._freeze_epoch += 1
            self._monotonic_freeze_latched = True
            self._monotonic_freeze_reason = str(reason or "ASYNC_DB_WRITER_FAILURE")
            self._db_freeze_persisted = False
            self._rust_engine.set_entry_freeze(True, self._monotonic_freeze_reason)

    def _on_async_freeze_persisted(self, active: bool) -> None:
        with self._freeze_lock:
            if active and self._monotonic_freeze_latched:
                self._db_freeze_persisted = True
            elif not active:
                self._pg_entry_freeze_active = False

    @property
    def dsn(self) -> str:
        return self._dsn

    @property
    def trading_date(self) -> date | None:
        return self._trading_date

    @property
    def alerts(self) -> List[Dict[str, Any]]:
        return list(self._alerts)

    @property
    def oco_monitor(self) -> Any | None:
        return self._oco_monitor

    def register_oco_monitor(self, monitor: Any | None) -> None:
        """Attaches a `ProtectiveOcoMonitor` so `sync_from_db` refreshes protective stop coverage."""
        self._oco_monitor = monitor

    attach_oco_monitor = register_oco_monitor

    def register_plan_sync_listener(self, listener: LiveStrategyPlanSyncListener) -> None:
        """Registers a `LiveStrategyPlanSyncListener` notified on `nautilus_plan_gate_sync` deltas."""
        with self._sync_lock:
            if listener not in self._plan_sync_listeners:
                self._plan_sync_listeners.append(listener)

    def unregister_plan_sync_listener(self, listener: LiveStrategyPlanSyncListener) -> None:
        """Unregisters a previously attached `LiveStrategyPlanSyncListener`."""
        with self._sync_lock:
            if listener in self._plan_sync_listeners:
                self._plan_sync_listeners.remove(listener)

    def set_symbol_borrow_eligibility(
        self, symbol: str, *, shortable: bool, easy_to_borrow: bool
    ) -> None:
        """Configures O(1) short-borrow eligibility directly in `RustPlanGateEngine`."""
        self._rust_engine.set_symbol_borrow_eligibility(
            str(symbol or "").split(".", 1)[0].strip().upper(),
            bool(shortable),
            bool(easy_to_borrow),
        )

    def apply_borrow_eligibility(self, update: BorrowEligibilityUpdate) -> None:
        """Applies a typed `BorrowEligibilityUpdate` via `EntryGuardSink`."""
        self.set_symbol_borrow_eligibility(
            update.symbol, shortable=update.shortable, easy_to_borrow=update.easy_to_borrow
        )

    def set_pdt_account_state(
        self,
        *,
        is_pattern_day_trader: bool = False,
        day_trade_count: int = 0,
        equity_above_pdt_floor: bool = True,
    ) -> None:
        """Configures O(1) FINRA PDT round-trip guard state directly in `RustPlanGateEngine`."""
        eff_count = max(3, int(day_trade_count)) if is_pattern_day_trader else int(day_trade_count)
        self._rust_engine.set_pdt_account_state(eff_count, bool(equity_above_pdt_floor))

    def apply_pdt_account_state(self, update: PdtAccountStateUpdate) -> None:
        """Applies a typed `PdtAccountStateUpdate` via `EntryGuardSink`."""
        self.set_pdt_account_state(
            is_pattern_day_trader=update.is_pattern_day_trader,
            day_trade_count=update.day_trade_count,
            equity_above_pdt_floor=update.equity_above_pdt_floor,
        )

    def as_pre_trade_risk_gate(self) -> Any:
        """Returns the PyO3 `PyPreTradeRiskGateHandle` wired into Nautilus `RiskEngine::execute`."""
        return self._rust_engine.as_pre_trade_risk_gate()

    def _drain_rust_mutations(self, limit: int = 64) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        for raw in self._rust_engine.drain_pending_mutations(limit) or []:
            if isinstance(raw, Mapping):
                out.append(dict(raw))
            elif isinstance(raw, str):
                out.append(json.loads(raw))
        return out

    def _mirror_rust_mutations_to_python_items(
        self, mutations: Sequence[Mapping[str, Any]]
    ) -> None:
        with self._sync_lock:
            for mutation in mutations:
                kind = str(mutation.get("kind") or "")
                norm_sym = str(mutation.get("symbol") or "").split(".", 1)[0].strip().upper()
                if not norm_sym:
                    continue
                if kind == "ORDER_ADMITTED":
                    new_res_raw = mutation.get("new_reserved_qty")
                    if new_res_raw is None:
                        continue
                    new_res_dec = Decimal(str(new_res_raw))
                    self._released_cap_by_symbol.pop(norm_sym, None)
                    if norm_sym in self._items_by_symbol:
                        cur_item = self._items_by_symbol[norm_sym]
                        new_status = (
                            "TRIGGERED" if str(cur_item.status) == "ARMED" else cur_item.status
                        )
                        self._items_by_symbol[norm_sym] = replace(
                            cur_item, filled_qty=new_res_dec, status=new_status
                        )
                    if norm_sym in self._runtime_items_by_symbol:
                        rt_item, _ = self._runtime_items_by_symbol[norm_sym]
                        new_status = (
                            "TRIGGERED" if str(rt_item.status) == "ARMED" else rt_item.status
                        )
                        self._runtime_items_by_symbol[norm_sym] = (
                            replace(rt_item, filled_qty=new_res_dec, status=new_status),
                            new_res_dec,
                        )
                elif kind == "RELEASE_RESERVATION":
                    new_res_raw = mutation.get("new_reserved_qty")
                    if new_res_raw is None:
                        continue
                    new_res_dec = Decimal(str(new_res_raw))
                    locked_syms: set[str] = getattr(self, "_closed_cycle_locked_symbols", set())
                    if norm_sym in locked_syms:
                        continue
                    self._released_cap_by_symbol[norm_sym] = new_res_dec
                    if norm_sym in self._items_by_symbol:
                        cur_item = self._items_by_symbol[norm_sym]
                        reverted_status = (
                            "ARMED"
                            if new_res_dec == Decimal(0) and str(cur_item.status) == "TRIGGERED"
                            else cur_item.status
                        )
                        self._items_by_symbol[norm_sym] = replace(
                            cur_item, filled_qty=new_res_dec, status=reverted_status
                        )
                    if norm_sym in self._runtime_items_by_symbol:
                        rt_item, _ = self._runtime_items_by_symbol[norm_sym]
                        reverted_status = (
                            "ARMED"
                            if new_res_dec == Decimal(0) and str(rt_item.status) == "TRIGGERED"
                            else rt_item.status
                        )
                        self._runtime_items_by_symbol[norm_sym] = (
                            replace(rt_item, filled_qty=new_res_dec, status=reverted_status),
                            new_res_dec,
                        )

    def flush_rust_mutations(self, limit: int = 256) -> int:
        """Drains pending `RustPlanGateEngine` mutations, mirrors state, and enqueues DB writes."""
        pending = self._drain_rust_mutations(limit)
        if not pending:
            return 0
        self._mirror_rust_mutations_to_python_items(pending)
        self._alerts.extend(pending)
        self._enqueue_writer_mutations(pending)
        return len(pending)

    def reconcile_terminal_order(
        self,
        client_order_id: str,
        symbol: str,
        filled_qty: Decimal | float | str,
    ) -> Decimal:
        """Idempotently reconciles a terminal entry order in `RustPlanGateEngine` and flushes mutations."""
        norm_sym = str(symbol or "").split(".", 1)[0].strip().upper()
        qty_dec = max(Decimal(0), _to_decimal(filled_qty, "filled_qty"))
        updated = Decimal(
            str(
                self._rust_engine.reconcile_terminal_order(
                    str(client_order_id), norm_sym, str(qty_dec)
                )
            )
        )
        self.flush_rust_mutations()
        return updated

    def reconcile_order_updated(
        self,
        client_order_id: str,
        symbol: str,
        new_qty: Decimal | float | str,
    ) -> Decimal:
        """Reconciles a venue-confirmed order quantity reduction in `RustPlanGateEngine`."""
        norm_sym = str(symbol or "").split(".", 1)[0].strip().upper()
        qty_dec = max(Decimal(0), _to_decimal(new_qty, "new_qty"))
        updated = Decimal(
            str(
                self._rust_engine.reconcile_order_updated(
                    str(client_order_id), norm_sym, str(qty_dec)
                )
            )
        )
        self.flush_rust_mutations()
        return updated

    def reconcile_symbol_reservation(
        self,
        symbol: str,
        reconciled_reserved_qty: Decimal | float | str,
        *,
        persist_db: bool = True,
        persist_filled_qty: Decimal | float | str | None = None,
    ) -> Decimal:
        """Sets the authoritative startup reservation watermark in `RustPlanGateEngine` (and optionally PG)."""
        norm_sym = str(symbol or "").split(".", 1)[0].strip().upper()
        qty_dec = max(Decimal(0), _to_decimal(reconciled_reserved_qty, "reconciled_reserved_qty"))
        persist_dec = (
            max(Decimal(0), _to_decimal(persist_filled_qty, "persist_filled_qty"))
            if persist_filled_qty is not None
            else qty_dec
        )
        if not norm_sym or norm_sym not in self._items_by_symbol:
            return Decimal(0)
        with self._sync_lock:
            item = self._items_by_symbol[norm_sym]
            updated_item = replace(item, filled_qty=qty_dec)
            self._rust_engine.upsert_plan_item(
                _plan_item_to_rust_envelope(updated_item),
                False,
            )
            self._items_by_symbol[norm_sym] = updated_item
            if norm_sym in self._runtime_items_by_symbol:
                self._runtime_items_by_symbol[norm_sym] = (updated_item, qty_dec)
            if qty_dec < item.filled_qty:
                self._released_cap_by_symbol[norm_sym] = qty_dec
            else:
                self._released_cap_by_symbol.pop(norm_sym, None)

        if (
            persist_db
            and self._async_writer is not None
            and str(item.status or "").strip().upper()
            not in ("FILLED", "EXPIRED", "CANCELLED", "CLOSED")
        ):
            ref_px = (
                item.risk_envelope.target_notional_usd / item.risk_envelope.target_qty
                if item.risk_envelope.target_qty > Decimal(0)
                else Decimal(0)
            )
            new_notional = (ref_px * persist_dec).quantize(Decimal("0.01"))
            self._enqueue_writer_mutations(
                [
                    {
                        "kind": "RECONCILE_RESERVATION",
                        "item_id": str(item.item_id),
                        "symbol": norm_sym,
                        "new_reserved_qty": str(persist_dec),
                        "new_reserved_notional_usd": str(new_notional),
                    }
                ]
            )
        return qty_dec

    def mark_item_expired(self, symbol: str) -> PlanItemContract | None:
        """Immediately marks `symbol` as `EXPIRED` in Rust $O(1)$ memory to block late entries."""
        norm_sym = str(symbol or "").split(".", 1)[0].strip().upper()
        if not norm_sym:
            return None
        with self._sync_lock:
            item = self._items_by_symbol.get(norm_sym)
            if item is None:
                return None
            if str(item.status or "").strip().upper() in ("EXPIRED", "CANCELLED", "CLOSED"):
                return item
            expired_item = replace(item, status="EXPIRED")
            self._items_by_symbol[norm_sym] = expired_item
            if norm_sym in self._runtime_items_by_symbol:
                _, rt_res = self._runtime_items_by_symbol[norm_sym]
                self._runtime_items_by_symbol[norm_sym] = (expired_item, rt_res)
            self._rust_engine.upsert_plan_item(
                _plan_item_to_rust_envelope(expired_item),
                True,
            )
            return expired_item

    def upsert_plan_item(self, item: PlanItemContract) -> None:
        self.upsert_runtime_plan_item(item, reserved_qty=item.filled_qty)

    def set_trading_date(
        self,
        trading_date: date,
        *,
        clear_runtime_items: bool = True,
        sync: bool = True,
    ) -> None:
        """Hot-reloads `trading_date` on `PostgresPlanGateBackend` during daily rollover."""
        self._trading_date = trading_date
        if self._mutation_applier is not None:
            self._mutation_applier.set_trading_date(trading_date)
        if clear_runtime_items:
            with self._sync_lock:
                self._runtime_items_by_symbol.clear()
                self._baseline_items_by_symbol.clear()
                self._evicted_runtime_item_ids.clear()
                self._released_cap_by_symbol.clear()
                self._closed_cycle_locked_symbols.clear()
                self._reentry_cycle_counts.clear()
        if sync and self._persist_to_db:
            self.sync_from_db(preserve_higher_reservation=False)

    def upsert_runtime_plan_item(
        self,
        item: PlanItemContract,
        *,
        reserved_qty: Decimal | None = None,
        preserve_higher_reservation: bool = False,
    ) -> None:
        """Upserts an in-memory runtime `PlanItemContract` into `RustPlanGateEngine`."""
        adjusted_item = (
            replace(item, filled_qty=reserved_qty)
            if reserved_qty is not None
            else item
        )
        norm_sym = adjusted_item.symbol
        with self._sync_lock:
            self._evicted_runtime_item_ids.discard(str(adjusted_item.item_id))
            self._released_cap_by_symbol.pop(norm_sym, None)
            self._runtime_items_by_symbol[norm_sym] = (adjusted_item, reserved_qty)
            self._rust_engine.upsert_plan_item(
                _plan_item_to_rust_envelope(adjusted_item),
                bool(preserve_higher_reservation),
            )
            self._known_symbols.add(norm_sym)
            self._symbol_by_item_id[str(adjusted_item.item_id)] = norm_sym
            self._items_by_symbol[norm_sym] = adjusted_item
            baseline_item = self._baseline_items_by_symbol.get(norm_sym)
            if baseline_item is None or baseline_item.item_id != adjusted_item.item_id:
                self._baseline_items_by_symbol[norm_sym] = adjusted_item

    def remove_runtime_plan_item(self, symbol: str) -> None:
        """Removes a runtime `PlanItemContract` overlay for `symbol` and evicts it from `RustPlanGateEngine`."""
        norm_sym = str(symbol or "").split(".", 1)[0].strip().upper()
        if not norm_sym:
            return
        with self._sync_lock:
            self._baseline_items_by_symbol.pop(norm_sym, None)
            removed_runtime = self._runtime_items_by_symbol.pop(norm_sym, None)
            removed_item = self._items_by_symbol.pop(norm_sym, None)
            self._known_symbols.discard(norm_sym)
            if removed_runtime is not None:
                rid = str(removed_runtime[0].item_id)
                self._evicted_runtime_item_ids.add(rid)
                self._symbol_by_item_id.pop(rid, None)
            if removed_item is not None:
                iid = str(removed_item.item_id)
                self._evicted_runtime_item_ids.add(iid)
                self._symbol_by_item_id.pop(iid, None)
            self._rust_engine.remove_plan_item(norm_sym)

    def get_plan_item(self, symbol: str) -> PlanItemContract | None:
        norm_sym = str(symbol or "").split(".", 1)[0].strip().upper()
        return self._items_by_symbol.get(norm_sym)

    get_plan_item_for_instrument = get_plan_item

    @property
    def rust_engine(self) -> RustPlanGateEngine:
        return self._rust_engine

    @property
    def entry_freeze(self) -> bool:
        with self._freeze_lock:
            return bool(
                self._rust_engine.entry_freeze
                or self._monotonic_freeze_latched
                or self._config_freeze_reason
                or self._pg_entry_freeze_active
            )

    def entry_freeze_state(self) -> FreezeStateSnapshot:
        """Aggregate Rust, monotonic, config, PG, and availability state into an immutable snapshot."""
        with self._freeze_lock:
            rust_frozen = bool(self._rust_engine.entry_freeze)
            rust_reason = str(self._rust_engine.entry_freeze_reason or "").strip()
            cfg_reason = self._config_freeze_reason.strip()
            mono_latched = bool(self._monotonic_freeze_latched)
            mono_reason = self._monotonic_freeze_reason.strip()
            pg_active = bool(self._pg_entry_freeze_active)
            backend_unavail = bool(self._rust_engine.backend_unavailable)
            unavail_reason = self._backend_unavailable_reason.strip()
        effective_frozen = any((rust_frozen, mono_latched, bool(cfg_reason), pg_active, backend_unavail))
        probe_status = BackendProbeStatus.UNAVAILABLE if backend_unavail else BackendProbeStatus.AVAILABLE
        reason = (
            _resolve_freeze_reason((mono_reason, cfg_reason, rust_reason, unavail_reason), pg_active, backend_unavail)
            if effective_frozen
            else ""
        )
        return FreezeStateSnapshot(
            probe_status=probe_status,
            freeze_state=FreezeState.FROZEN if effective_frozen else FreezeState.UNFROZEN,
            reason=reason,
            monotonic_latched=(
                FreezeLatchState.LATCHED if mono_latched else FreezeLatchState.UNLATCHED
            ),
            config_reason=cfg_reason,
        )

    def register_close_callback(self, callback: Callable[[], None]) -> None:
        """Register cleanup callback executed during `close()`."""
        if callable(callback):
            self._close_callbacks.append(callback)

    @property
    def monotonic_freeze_latched(self) -> bool:
        return self._monotonic_freeze_latched

    @property
    def monotonic_freeze_reason(self) -> str:
        return self._monotonic_freeze_reason

    @property
    def backend_unavailable(self) -> bool:
        return self._rust_engine.backend_unavailable

    def reserved_qty(self, symbol: str) -> Decimal:
        norm_sym = str(symbol or "").split(".", 1)[0].strip().upper()
        if not norm_sym:
            return Decimal(0)
        return Decimal(self._rust_engine.reserved_qty(norm_sym))

    def latch_entry_freeze(self, request: FreezeLatchRequest) -> None:
        """Monotonically latches `ENTRY_FREEZE` in O(1) Rust memory and enqueues DB persistence."""
        reason_str = request.reason
        with self._freeze_lock:
            self._freeze_epoch += 1
            self._monotonic_freeze_latched = True
            self._monotonic_freeze_reason = reason_str
            self._db_freeze_persisted = False
            self._rust_engine.set_entry_freeze(True, reason_str)
        mutation = {
            "kind": "SET_ENTRY_FREEZE",
            "active": True,
            "reason": reason_str,
            "updated_by": request.updated_by,
            "alert_event_type": request.alert_event_type,
        }
        self._alerts.append(mutation)
        self._enqueue_writer_mutations([mutation])

    def trigger_protective_oco_freeze(self, symbol: str, reason: str) -> None:
        """Triggered by `ProtectiveOcoMonitor` when an open position loses protective stop coverage."""
        norm_sym = str(symbol or "").strip().upper()
        self.latch_entry_freeze(
            FreezeLatchRequest(
                reason=str(reason or f"PROTECTIVE_OCO_BREACH for {norm_sym}"),
                updated_by=(
                    f"nautilus:protective_oco_monitor:{norm_sym}"
                    if norm_sym
                    else "nautilus:protective_oco_monitor"
                ),
                alert_event_type="PROTECTIVE_OCO_BREACH",
            )
        )

    def _drain_writer_before_unfreeze(self, writer: AsyncPgWorker) -> bool:
        timeout = min(float(self._connect_timeout_secs), 2.0)
        snap = writer.snapshot()
        if snap.has_failed_writes or snap.pending_count > 0:
            writer.flush(timeout_secs=timeout)
            snap = writer.snapshot()
        if snap.has_failed_writes or snap.pending_count > 0 or "SET_ENTRY_FREEZE_ACTIVE" in snap.pending_tags:
            with self._freeze_lock:
                self._latch_writer_failure_unlocked()
            return False
        return True

    def _clear_backend_unavailable(self) -> None:
        self._backend_unavailable_reason = ""
        self._rust_engine.set_backend_unavailable(False, "")

    def _clear_freeze_state_unlocked(self, reason: str) -> None:
        self._freeze_epoch += 1
        self._monotonic_freeze_latched = False
        self._monotonic_freeze_reason = ""
        self._pg_entry_freeze_active = False
        self._db_freeze_persisted = False
        self._sync_rust_freeze_unlocked(reason)
        self._clear_backend_unavailable()

    def clear_freeze_latch(self, request: FreezeClearRequest) -> None:
        """Explicitly clears the monotonic freeze latch when all async DB writes have succeeded."""
        writer = self._async_writer
        if writer is None:
            with self._freeze_lock:
                self._clear_freeze_state_unlocked(request.reason)
            return

        with self._freeze_lock:
            freeze_epoch_before = self._freeze_epoch

        if not self._drain_writer_before_unfreeze(writer):
            return

        self._enqueue_writer_mutations(
            [
                PlanGateMutationRecord(
                    kind=PlanGateMutationKind.SET_ENTRY_FREEZE,
                    freeze_state=FreezeState.UNFROZEN,
                    reason=request.reason,
                    updated_by=request.updated_by,
                )
            ]
        )
        snap = writer.snapshot()
        with self._freeze_lock:
            has_block = snap.has_failed_writes or "SET_ENTRY_FREEZE_ACTIVE" in snap.pending_tags
            if not has_block and self._freeze_epoch == freeze_epoch_before:
                self._clear_freeze_state_unlocked(request.reason)
            elif has_block:
                self._latch_writer_failure_unlocked()

    def register_external_freeze_guard(
        self,
        guard_fn: Callable[[], str | None] | None,
    ) -> None:
        """Registers a callback returning an active freeze reason that `sync_from_db()` must not clear."""
        with self._freeze_lock:
            self._external_freeze_guard_fn = guard_fn

    def _sync_rust_freeze_unlocked(self, unfreeze_reason: str = "") -> None:
        if self._config_freeze_reason:
            self._rust_engine.set_entry_freeze(True, self._config_freeze_reason)
        else:
            self._rust_engine.set_entry_freeze(False, unfreeze_reason)

    def _latch_writer_failure_unlocked(self) -> None:
        self._freeze_epoch += 1
        self._monotonic_freeze_latched = True
        self._db_freeze_persisted = False
        self._rust_engine.set_entry_freeze(
            True, self._monotonic_freeze_reason or "ASYNC_DB_WRITER_FAILURE"
        )

    def set_config_freeze(self, reason: str | None) -> None:
        """Updates config-driven `ENTRY_FREEZE` in Rust memory without mutating PG `system_flags`."""
        clean_reason = str(reason).strip() if reason is not None else ""
        if clean_reason:
            with self._freeze_lock:
                self._config_freeze_reason = clean_reason
                self._rust_engine.set_entry_freeze(True, clean_reason)
            return
        with self._freeze_lock:
            self._config_freeze_reason = ""
            if self._monotonic_freeze_latched:
                self._rust_engine.set_entry_freeze(True, self._monotonic_freeze_reason or "ENTRY_FREEZE")
                return
            should_sync = bool(self._persist_to_db and self._async_writer is not None)
        if should_sync:
            self.sync_from_db(preserve_higher_reservation=True)
            return
        with self._freeze_lock:
            if not self._config_freeze_reason and not self._monotonic_freeze_latched and not self._pg_entry_freeze_active:
                self._rust_engine.set_entry_freeze(False, "")

    def flush(self, timeout_secs: float = 5.0) -> None:
        """Waits for all queued asynchronous DB writes to complete."""
        self.flush_rust_mutations(1024)
        if self._async_writer is not None:
            self._async_writer.flush(timeout_secs=timeout_secs)

    def close(self) -> None:
        """Flushes pending writes and closes background DB, listener thread, pipe fds, and sockets."""
        if getattr(self, "_close_callbacks", None):
            _run_close_callbacks(self._close_callbacks)
        self._listen_stop_event.set()
        if self._listen_wake_w is not None:
            try:
                os.write(self._listen_wake_w, b"\x01")
            except OSError as exc:
                logger.debug("Listener wake pipe write skipped: %s", exc)
        listen_thread = self._listen_thread
        self._listen_thread = None
        if (
            listen_thread is not None
            and listen_thread.is_alive()
            and threading.current_thread() is not listen_thread
        ):
            listen_thread.join(timeout=2.0)
        _close_attr_handles(self, ("_listen_wake_w", "_listen_wake_r"), os.close, (OSError,))

        writer = self._async_writer
        if writer is not None:
            try:
                self.flush_rust_mutations(1024)
            except Exception as exc:
                logger.warning("Flushing rust mutations on close failed: %s", exc)
            try:
                writer.close()
            except Exception as exc:
                logger.warning("Closing async writer failed: %s", exc)
        self._async_writer = None
        self._mutation_applier = None
        self._oco_monitor = None
        if getattr(self, "_plan_sync_listeners", None):
            self._plan_sync_listeners.clear()
        _close_attr_handles(self, ("_listen_conn", "_query_conn"), lambda c: c.close(), (Exception,))

    def __del__(self) -> None:
        try:
            self.close()
        except Exception as exc:
            logger.debug("Plan gate cleanup in __del__ skipped: %s", exc)

    def _open_listen_conn(self) -> Any:
        conn = psycopg2.connect(
            self._dsn,
            cursor_factory=RealDictCursor,
            connect_timeout=self._connect_timeout_secs,
        )
        conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
        with conn.cursor() as cur:
            cur.execute(
                f"""
                LISTEN {NOTIFY_CHANNEL};
                LISTEN nautilus_plan_locked;
                LISTEN system_flags_changed;
                """
            )
        return conn

    @staticmethod
    def _close_listen_conn_safely(backend: PostgresPlanGateBackend, conn: Any | None = None) -> None:
        with backend._listen_poll_lock:
            target = backend._listen_conn if conn is None else conn
            try:
                if target is not None:
                    target.close()
            except Exception as exc:
                logger.debug("Closing listen connection skipped: %s", exc)
            backend._listen_conn = None

    @staticmethod
    def _latch_notify_listener_exit_if_unexpected(
        backend_ref: weakref.ReferenceType[PostgresPlanGateBackend],
        stop_event: threading.Event,
    ) -> None:
        if stop_event.is_set():
            return
        backend = backend_ref()
        if backend is None:
            return
        logger.critical("PostgreSQL LISTEN/NOTIFY listener exited unexpectedly; latching BACKEND_UNAVAILABLE")
        backend._backend_unavailable_reason = "PLAN_GATE_NOTIFY_LISTENER_EXITED"
        backend._rust_engine.set_backend_unavailable(True, "PLAN_GATE_NOTIFY_LISTENER_EXITED")

    @staticmethod
    def _notify_listener_loop_weak(
        backend_ref: weakref.ReferenceType[PostgresPlanGateBackend],
        stop_event: threading.Event,
    ) -> None:
        try:
            while not stop_event.is_set():
                backend = backend_ref()
                if backend is None:
                    break
                conn = backend._listen_conn
                if conn is None or getattr(conn, "closed", 1) != 0:
                    try:
                        with backend._listen_poll_lock:
                            conn = backend._open_listen_conn()
                            backend._listen_conn = conn
                        backend.sync_from_db(preserve_higher_reservation=True)
                    except Exception as exc:
                        backend._rust_engine.set_backend_unavailable(True, f"PostgreSQL LISTEN connection failed ({exc})")
                        backend = None
                        conn = None
                        if stop_event.wait(1.0):
                            break
                        continue
                r_fd = backend._listen_wake_r
                wait_fds: List[Any] = [conn] + ([r_fd] if r_fd is not None else [])
                backend = None
                try:
                    readable, _, _ = select.select(wait_fds, [], [], 5.0)
                except Exception as exc:
                    wait_fds = []
                    conn = None
                    if stop_event.is_set():
                        break
                    backend = backend_ref()
                    if backend is None:
                        break
                    backend._rust_engine.set_backend_unavailable(True, f"PostgreSQL notification wait failed ({exc})")
                    PostgresPlanGateBackend._close_listen_conn_safely(backend)
                    backend = None
                    if stop_event.wait(0.5):
                        break
                    continue
                if r_fd is not None and r_fd in readable:
                    try:
                        os.read(r_fd, 1024)
                    except OSError as exc:
                        logger.debug("Draining wake pipe skipped: %s", exc)
                    if stop_event.is_set():
                        wait_fds = []
                        conn = None
                        break
                if conn in readable and not stop_event.is_set():
                    backend = backend_ref()
                    if backend is None:
                        wait_fds = []
                        conn = None
                        break
                    try:
                        with backend._listen_poll_lock:
                            conn.poll()
                            had_notifies = bool(conn.notifies)
                            conn.notifies.clear()
                        if had_notifies and not stop_event.is_set():
                            backend.sync_from_db(preserve_higher_reservation=True)
                    except Exception as exc:
                        backend._rust_engine.set_backend_unavailable(True, f"PostgreSQL notification poll failed ({exc})")
                        PostgresPlanGateBackend._close_listen_conn_safely(backend, conn)
                        backend = None
                        wait_fds = []
                        conn = None
                        if stop_event.wait(0.5):
                            break
                        continue
                    backend = None
                wait_fds = []
                conn = None
        finally:
            PostgresPlanGateBackend._latch_notify_listener_exit_if_unexpected(backend_ref, stop_event)

    def _notify_listener_loop(self) -> None:
        self._notify_listener_loop_weak(weakref.ref(self), self._listen_stop_event)

    def _start_notify_listener(self) -> None:
        if not self._persist_to_db:
            return
        if self._listen_thread is not None and self._listen_thread.is_alive():
            return
        if self._listen_wake_r is None or self._listen_wake_w is None:
            self._listen_wake_r, self._listen_wake_w = os.pipe()
        self._listen_stop_event.clear()
        thread = threading.Thread(
            target=PostgresPlanGateBackend._notify_listener_loop_weak,
            args=(weakref.ref(self), self._listen_stop_event),
            name="plan-gate-notify-listener",
            daemon=True,
        )
        self._listen_thread = thread
        thread.start()

    def _initialize_sync_and_triggers(self) -> None:
        try:
            self._listen_conn = self._open_listen_conn()
            self.sync_from_db(preserve_higher_reservation=True)
        except Exception as exc:
            self._rust_engine.set_backend_unavailable(
                True, f"PostgreSQL connection failed ({exc})"
            )
        finally:
            self._start_notify_listener()

    def _read_external_freeze_guard(self) -> str:
        guard_fn = self._external_freeze_guard_fn
        if not callable(guard_fn):
            return ""
        try:
            return str(guard_fn() or "").strip()
        except Exception:
            return ""

    def _latch_or_clear_monotonic_freeze(
        self, freeze_epoch_before: int, can_clear_before_query: bool
    ) -> Tuple[bool, str]:
        can_clear = (
            self._freeze_epoch == freeze_epoch_before
            and can_clear_before_query
            and self._db_freeze_persisted
            and self._writer_is_idle_clean()
        )
        if can_clear:
            self._freeze_epoch += 1
            self._monotonic_freeze_latched = False
            self._monotonic_freeze_reason = ""
            self._db_freeze_persisted = False
            self._sync_rust_freeze_unlocked()
            return False, ""
        reason_to_keep = self._monotonic_freeze_reason or "ENTRY_FREEZE"
        self._rust_engine.set_entry_freeze(True, reason_to_keep)
        if not self._db_freeze_persisted:
            return True, reason_to_keep
        return False, ""

    def _latch_from_sync_unlocked(
        self, db_freeze_active: bool, db_freeze_reason: str, guard_reason: str
    ) -> Tuple[bool, str]:
        effective_reason, missing_parts = _merge_freeze_reasons(
            db_freeze_active, db_freeze_reason, guard_reason, self._monotonic_freeze_reason
        )
        self._monotonic_freeze_latched = True
        self._monotonic_freeze_reason = effective_reason
        self._db_freeze_persisted = bool(db_freeze_active and not missing_parts)
        self._rust_engine.set_entry_freeze(True, effective_reason)
        if (not db_freeze_active) or bool(missing_parts):
            return True, effective_reason
        return False, ""

    def _apply_freeze_sync_state(
        self,
        db_freeze_active: bool,
        db_freeze_reason: str,
        freeze_epoch_before: int,
        can_clear_before_query: bool,
    ) -> Tuple[bool, str]:
        with self._freeze_lock:
            self._pg_entry_freeze_active = bool(db_freeze_active)
            writer_pending = self._has_writer_failed_or_pending_freeze()
            guard_reason = self._read_external_freeze_guard()
            if db_freeze_active or writer_pending or guard_reason:
                return self._latch_from_sync_unlocked(db_freeze_active, db_freeze_reason, guard_reason)
            if self._monotonic_freeze_latched:
                return self._latch_or_clear_monotonic_freeze(freeze_epoch_before, can_clear_before_query)
            if self._freeze_epoch == freeze_epoch_before:
                self._sync_rust_freeze_unlocked()
        return False, ""

    def _dispatch_plan_sync_deltas(self, prior_items: Mapping[str, PlanItemContract]) -> None:
        with self._sync_lock:
            listeners = list(self._plan_sync_listeners)
            current_items = dict(self._items_by_symbol)
        if not listeners:
            return
        for delta in _collect_plan_sync_deltas(prior_items, current_items):
            for listener in listeners:
                try:
                    listener.on_plan_item_sync_delta(delta)
                except Exception as exc:
                    logger.error("PlanSyncListener failed for %s: %s", delta.symbol, exc)

    def sync_from_db(self, preserve_higher_reservation: bool = True) -> None:
        """Synchronizes `system_flags.ENTRY_FREEZE` and locked `trading_plan_items` into `RustPlanGateEngine`."""
        if not self._persist_to_db or self._async_writer is None:
            return
        with self._db_query_lock:
            self.flush_rust_mutations(1024)
            if self._writer_has_pending_or_failed():
                self._async_writer.flush(
                    timeout_secs=min(float(self._connect_timeout_secs), 1.0)
                )

            conn = self._query_conn
            if conn is None or getattr(conn, "closed", 1) != 0:
                try:
                    conn = psycopg2.connect(
                        self._dsn,
                        cursor_factory=RealDictCursor,
                        connect_timeout=self._connect_timeout_secs,
                    )
                    conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
                    self._query_conn = conn
                except Exception as exc:
                    self._rust_engine.set_backend_unavailable(
                        True, f"PostgreSQL connection failed ({exc})"
                    )
                    return

            with self._freeze_lock:
                freeze_epoch_before = self._freeze_epoch
                effective_preserve = bool(
                    preserve_higher_reservation
                    or self._monotonic_freeze_latched
                    or self._writer_has_pending_or_failed()
                )
                can_clear_before_query = self._db_freeze_persisted and self._writer_is_idle_clean()

            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT active, reason
                        FROM system_flags
                        WHERE flag = 'ENTRY_FREEZE'
                        """
                    )
                    flag_row = cur.fetchone()
                    db_freeze_active = bool(flag_row["active"]) if flag_row else False
                    db_freeze_reason = str(flag_row["reason"] or "") if flag_row else ""

                    need_persist_latch, reason_to_persist = self._apply_freeze_sync_state(
                        db_freeze_active,
                        db_freeze_reason,
                        freeze_epoch_before,
                        can_clear_before_query,
                    )

                    if need_persist_latch:
                        latch_source = "nautilus:plan_gate:monotonic_latch"
                        cur.execute(
                            "INSERT INTO system_flags (flag, active, reason, set_by, updated_at) "
                            "VALUES ('ENTRY_FREEZE', TRUE, %s, %s, NOW()) "
                            "ON CONFLICT (flag) DO UPDATE SET active = TRUE, reason = EXCLUDED.reason, "
                            "set_by = EXCLUDED.set_by, updated_at = NOW()",
                            (reason_to_persist, latch_source),
                        )
                        cur.execute(
                            "INSERT INTO system_flag_events (flag, active, reason, set_by, ts) "
                            "VALUES ('ENTRY_FREEZE', TRUE, %s, %s, NOW())",
                            (reason_to_persist, latch_source),
                        )
                        cur.execute(
                            "INSERT INTO alert_outbox (event_type, severity, source, title, body, payload, dedup_key, status) "
                            "VALUES ('PLAN_GATE_ENTRY_FREEZE', 'CRITICAL', %s, 'PlanGate monotonic ENTRY_FREEZE latch persisted', "
                            "%s, %s::jsonb, %s, 'PENDING')",
                            (
                                latch_source,
                                reason_to_persist,
                                json.dumps({"flag": "ENTRY_FREEZE", "active": True, "reason": reason_to_persist}),
                                f"plan_gate_latch:{reason_to_persist[:64]}",
                            ),
                        )
                        with self._freeze_lock:
                            if self._monotonic_freeze_latched:
                                self._db_freeze_persisted = True

                    with self._freeze_lock:
                        if self._async_writer.snapshot().has_failed_writes:
                            self._rust_engine.set_backend_unavailable(
                                True,
                                f"ENTRY_FREEZE_ACTIVE: {self._monotonic_freeze_reason or 'ASYNC_DB_WRITER_FAILURE'}",
                            )
                        else:
                            self._clear_backend_unavailable()

                    date_filter = "p.trading_date = %s AND " if self._trading_date is not None else ""
                    date_order = "" if self._trading_date is not None else "p.trading_date DESC, "
                    query_params = (
                        ((self._trading_date,) if self._trading_date is not None else ())
                        + (self._market, self._market)
                    )
                    if self._trading_date is not None:
                        cur.execute(
                            "SELECT UPPER(i.symbol) AS symbol, ARRAY_AGG(DISTINCT i.strategy_id ORDER BY i.strategy_id) AS strategy_ids "
                            "FROM trading_plan_items i JOIN trading_plans p ON p.plan_id = i.plan_id "
                            "WHERE p.trading_date = %s AND (p.market = %s OR (%s IN ('US', 'US_EQUITY') AND p.market IN ('US', 'US_EQUITY'))) "
                            "AND p.status = 'LOCKED' AND i.status NOT IN ('CANCELLED', 'EXPIRED', 'CLOSED') "
                            "GROUP BY UPPER(i.symbol) HAVING COUNT(DISTINCT i.strategy_id) > 1",
                            query_params,
                        )
                        conflicts = cur.fetchall() or []
                        if conflicts:
                            raise PlanContractValidationError(
                                f"Multiple active strategies for {conflicts[0]['symbol']}: {conflicts[0]['strategy_ids']}"
                            )
                    cur.execute(
                        f"SELECT DISTINCT ON (i.symbol) i.* FROM trading_plan_items i "
                        f"JOIN trading_plans p ON p.plan_id = i.plan_id "
                        f"WHERE {date_filter}(p.market = %s OR (%s IN ('US', 'US_EQUITY') AND p.market IN ('US', 'US_EQUITY'))) "
                        f"AND p.status = 'LOCKED' ORDER BY i.symbol, {date_order}"
                        f"CASE WHEN i.status IN ('ARMED', 'TRIGGERED', 'PARTIALLY_FILLED', 'FILLED') THEN 0 ELSE 1 END ASC, "
                        f"p.locked_at DESC NULLS LAST, i.updated_at DESC, i.item_id DESC",
                        query_params,
                    )
                    rows = cur.fetchall() or []
                    with self._sync_lock:
                        prior_items_snapshot = dict(self._items_by_symbol)
                        late_pending = self._drain_rust_mutations(1024)
                        if late_pending:
                            self._mirror_rust_mutations_to_python_items(late_pending)
                            self._alerts.extend(late_pending)
                            self._enqueue_writer_mutations(late_pending)
                        with self._freeze_lock:
                            effective_preserve = bool(
                                effective_preserve
                                or bool(late_pending)
                                or self._monotonic_freeze_latched
                                or self._writer_has_pending_or_failed()
                            )
                        prev_reserved: Dict[str, Decimal] = {}
                        if effective_preserve:
                            syms_to_check = set(self._known_symbols) | set(self._runtime_items_by_symbol)
                            for row in rows:
                                row_sym = str(row.get("symbol") or "").strip().upper()
                                if row_sym:
                                    syms_to_check.add(row_sym)
                            prev_reserved = {
                                sym: Decimal(self._rust_engine.reserved_qty(sym)) for sym in syms_to_check
                            }
                        prior_known_symbols = set(self._known_symbols)
                        self._known_symbols.clear()
                        self._symbol_by_item_id.clear()
                        self._items_by_symbol.clear()
                        loaded_by_symbol: Dict[str, Tuple[PlanItemContract, bool]] = {}
                        for row in rows:
                            try:
                                plan_item = PlanItemContract.from_db_row(row)
                                assert_paper_mode_for_manual_item(
                                    plan_item.sizing_trace.get("origin"),
                                    symbol=plan_item.symbol,
                                    item_id=plan_item.item_id,
                                )
                                norm_sym = plan_item.symbol
                                if str(plan_item.item_id) in self._evicted_runtime_item_ids:
                                    continue
                                released_cap = self._released_cap_by_symbol.get(norm_sym)
                                if released_cap is not None:
                                    capped_qty = min(plan_item.filled_qty, released_cap)
                                    capped_status = (
                                        "ARMED"
                                        if capped_qty == Decimal(0)
                                        and str(plan_item.status) == "TRIGGERED"
                                        else plan_item.status
                                    )
                                    plan_item = replace(
                                        plan_item,
                                        filled_qty=capped_qty,
                                        status=capped_status,
                                    )
                                    item_preserve = False
                                elif effective_preserve:
                                    prior_reserved = prev_reserved.get(
                                        norm_sym, Decimal(0)
                                    )
                                    if prior_reserved > plan_item.filled_qty:
                                        plan_item = replace(
                                            plan_item,
                                            filled_qty=prior_reserved,
                                        )
                                    item_preserve = True
                                else:
                                    item_preserve = False
                                loaded_by_symbol[norm_sym] = (plan_item, item_preserve)
                            except ManualPaperModeViolationError as paper_exc:
                                logger.critical(
                                    "Fail-closed PAPER isolation breach in PlanGate.sync_from_db: %s",
                                    paper_exc,
                                )
                                self.latch_entry_freeze(
                                    FreezeLatchRequest(
                                        reason=str(paper_exc),
                                        updated_by="nautilus:plan_gate:paper_isolation",
                                        alert_event_type="MANUAL_PAPER_ITEM_IN_LIVE_MODE",
                                    )
                                )
                                self._rust_engine.set_backend_unavailable(
                                    True, str(paper_exc)
                                )
                            except Exception as item_exc:
                                logger.warning(
                                    "Skipping invalid PlanItemContract row: %s", item_exc
                                )

                        final_upserts: Dict[str, Tuple[PlanItemContract, bool]] = {}
                        for norm_sym, (runtime_item, runtime_reserved) in list(
                            self._runtime_items_by_symbol.items()
                        ):
                            prior_res = prev_reserved.get(norm_sym, Decimal(0))
                            released_cap = self._released_cap_by_symbol.get(norm_sym)
                            if norm_sym in loaded_by_symbol:
                                db_item, _ = loaded_by_symbol.pop(norm_sym)
                                db_stop = db_item.risk_envelope.initial_stop_price
                                rt_stop = runtime_item.risk_envelope.initial_stop_price
                                if db_item.risk_envelope.side == PlanSide.LONG:
                                    merged_stop = max(db_stop, rt_stop)
                                elif db_stop > Decimal(0) and rt_stop > Decimal(0):
                                    merged_stop = min(db_stop, rt_stop)
                                else:
                                    merged_stop = max(db_stop, rt_stop)
                                merged_qty_cap = min(
                                    db_item.risk_envelope.approved_qty_cap,
                                    runtime_item.risk_envelope.approved_qty_cap,
                                )
                                merged_env = (
                                    replace(
                                        db_item.risk_envelope,
                                        initial_stop_price=merged_stop,
                                        approved_qty_cap=merged_qty_cap,
                                    )
                                    if (
                                        merged_stop != db_stop
                                        or merged_qty_cap
                                        != db_item.risk_envelope.approved_qty_cap
                                    )
                                    else db_item.risk_envelope
                                )
                                rt_res = (
                                    runtime_reserved
                                    if runtime_reserved is not None
                                    else Decimal(0)
                                )
                                effective_res = (
                                    max(prior_res, db_item.filled_qty, rt_res)
                                    if effective_preserve
                                    else max(db_item.filled_qty, rt_res)
                                )
                                if released_cap is not None:
                                    effective_res = min(effective_res, released_cap)
                                rt_status = str(runtime_item.status or "").strip().upper()
                                if rt_status in ("EXPIRED", "CANCELLED", "CLOSED"):
                                    merged_status = rt_status
                                elif effective_res == Decimal(0) and str(db_item.status) == "TRIGGERED":
                                    merged_status = "ARMED"
                                else:
                                    merged_status = db_item.status
                                overlaid_item = replace(
                                    db_item,
                                    risk_envelope=merged_env,
                                    filled_qty=effective_res,
                                    status=merged_status,
                                )
                                self._runtime_items_by_symbol[norm_sym] = (
                                    overlaid_item,
                                    effective_res,
                                )
                            else:
                                effective_res = (
                                    max(prior_res, runtime_reserved)
                                    if (effective_preserve and runtime_reserved is not None)
                                    else (
                                        runtime_reserved
                                        if runtime_reserved is not None
                                        else max(prior_res, runtime_item.filled_qty)
                                    )
                                )
                                if released_cap is not None:
                                    effective_res = min(effective_res, released_cap)
                                merged_status = (
                                    "ARMED"
                                    if effective_res == Decimal(0)
                                    and str(runtime_item.status) == "TRIGGERED"
                                    else runtime_item.status
                                )
                                overlaid_item = replace(
                                    runtime_item,
                                    filled_qty=effective_res,
                                    status=merged_status,
                                )
                            overlay_preserve = bool(effective_preserve and released_cap is None)
                            final_upserts[norm_sym] = (overlaid_item, overlay_preserve)

                        for norm_sym, (plan_item, item_preserve) in loaded_by_symbol.items():
                            final_upserts[norm_sym] = (plan_item, item_preserve)

                        for norm_sym, (final_item, final_preserve) in final_upserts.items():
                            self._rust_engine.upsert_plan_item(
                                _plan_item_to_rust_envelope(final_item),
                                final_preserve,
                            )
                            if final_preserve:
                                rust_res = Decimal(self._rust_engine.reserved_qty(norm_sym))
                                if rust_res > final_item.filled_qty:
                                    final_item = replace(final_item, filled_qty=rust_res)
                                    if norm_sym in self._runtime_items_by_symbol:
                                        self._runtime_items_by_symbol[norm_sym] = (
                                            final_item,
                                            rust_res,
                                        )
                            self._known_symbols.add(norm_sym)
                            self._symbol_by_item_id[str(final_item.item_id)] = norm_sym
                            self._items_by_symbol[norm_sym] = final_item

                        for stale_sym in prior_known_symbols - self._known_symbols:
                            self._rust_engine.remove_plan_item(stale_sym)

                    if self._oco_monitor is not None:
                        try:
                            refresh_fn = getattr(self._oco_monitor, "refresh_coverage_from_db", None) or getattr(self._oco_monitor, "_hydrate_coverage_from_db", None)
                            if callable(refresh_fn):
                                refresh_fn()
                            elif callable(refresh_sym_fn := getattr(self._oco_monitor, "refresh_symbol_coverage_from_db", None)):
                                for sym_k in list(self._known_symbols):
                                    refresh_sym_fn(sym_k)
                            if callable(get_cov := getattr(self._oco_monitor, "get_coverage", None)):
                                for sym_k, cur_item in list(self._items_by_symbol.items()):
                                    cov = get_cov(sym_k)
                                    cov_stop = getattr(cov, "stop_price", Decimal(0))
                                    if cov is not None and isinstance(cov_stop, Decimal) and cov_stop > Decimal(0):
                                        cur_stop = cur_item.risk_envelope.initial_stop_price
                                        tighter_stop = max(cur_stop, cov_stop) if cur_item.risk_envelope.side == PlanSide.LONG else (min(cur_stop, cov_stop) if cur_stop > Decimal(0) else cov_stop)
                                        if tighter_stop != cur_stop:
                                            tp_px = cur_item.risk_envelope.take_profit_price
                                            if tp_px is not None and ((cur_item.risk_envelope.side == PlanSide.LONG and tp_px <= tighter_stop) or (cur_item.risk_envelope.side == PlanSide.SHORT and tp_px >= tighter_stop)):
                                                tp_px = None
                                            updated_item = replace(cur_item, risk_envelope=replace(cur_item.risk_envelope, initial_stop_price=tighter_stop, take_profit_price=tp_px))
                                            self._items_by_symbol[sym_k] = updated_item
                                            if sym_k in self._runtime_items_by_symbol:
                                                self._runtime_items_by_symbol[sym_k] = (updated_item, self._runtime_items_by_symbol[sym_k][1])
                                            self._rust_engine.upsert_plan_item(_plan_item_to_rust_envelope(updated_item), True)
                        except Exception as oco_exc:
                            logger.error("Failed to refresh ProtectiveOcoMonitor during sync_from_db: %s", oco_exc, exc_info=True)
                            raise
                    self._dispatch_plan_sync_deltas(prior_items_snapshot)
            except Exception as exc:
                self._rust_engine.set_backend_unavailable(
                    True, f"PostgreSQL sync failed ({exc})"
                )

    def _maybe_reanchor_multi_cycle_envelope(self, request: PlanGateOrderRequest) -> None:
        """Re-anchor flat multi-day backtest envelope around current entry price while preserving risk budget."""
        if not (self._allow_multi_cycle_reentry and not self._persist_to_db):
            return
        if request.is_reduce_only or request.is_exit_intent:
            return
        norm_sym = str(request.symbol or "").strip().upper()
        if (
            not norm_sym
            or norm_sym not in self._items_by_symbol
            or self.reserved_qty(norm_sym) != Decimal(0)
            or request.cache_open_entry_qty != Decimal(0)
        ):
            return
        entry_ref = request.reference_price or request.limit_price or Decimal(0)
        cur_item = self._items_by_symbol[norm_sym]
        orig_item = self._baseline_items_by_symbol.get(norm_sym, cur_item)
        if entry_ref <= Decimal(0) or orig_item.risk_envelope.target_qty <= Decimal(0):
            return
        orig_ref_px = (
            orig_item.risk_envelope.target_notional_usd / orig_item.risk_envelope.target_qty
        )
        cur_ref_px = (
            cur_item.risk_envelope.target_notional_usd / cur_item.risk_envelope.target_qty
            if cur_item.risk_envelope.target_qty > Decimal(0)
            else orig_ref_px
        )
        if (
            abs(entry_ref - orig_ref_px) <= Decimal("0.01")
            and abs(entry_ref - cur_ref_px) <= Decimal("0.01")
        ):
            return
        new_notional = max(
            Decimal("0.01"),
            (entry_ref * orig_item.risk_envelope.target_qty).quantize(Decimal("0.01")),
        )
        new_max_budget = max(
            Decimal("0.01"),
            min(orig_item.risk_envelope.max_risk_budget_usd, new_notional),
        )
        orig_stop_dist = abs(orig_ref_px - orig_item.risk_envelope.initial_stop_price)
        if request.atr is not None and request.atr > Decimal(0):
            budget_dist = new_max_budget / max(Decimal(1), request.quantity)
            eff_stop_dist = max(Decimal("0.01"), orig_stop_dist, budget_dist)
        else:
            eff_stop_dist = max(Decimal("0.01"), orig_stop_dist)
        if orig_item.risk_envelope.side == PlanSide.LONG:
            new_stop = max(
                Decimal("0.01"), (entry_ref - eff_stop_dist).quantize(Decimal("0.01"))
            )
        else:
            new_stop = max(
                Decimal("0.02"), (entry_ref + eff_stop_dist).quantize(Decimal("0.01"))
            )
        new_tp: Decimal | None = None
        if orig_item.risk_envelope.take_profit_price is not None:
            orig_tp_dist = max(
                Decimal("0.01"),
                abs(orig_item.risk_envelope.take_profit_price - orig_ref_px),
            )
            if orig_item.risk_envelope.side == PlanSide.LONG:
                new_tp = max(
                    new_stop + Decimal("0.01"),
                    (entry_ref + orig_tp_dist).quantize(Decimal("0.01")),
                )
            else:
                new_tp = max(
                    Decimal("0.01"),
                    min(
                        new_stop - Decimal("0.01"),
                        (entry_ref - orig_tp_dist).quantize(Decimal("0.01")),
                    ),
                )
        reanchored = replace(
            cur_item,
            filled_qty=Decimal(0),
            risk_envelope=replace(
                cur_item.risk_envelope,
                initial_stop_price=new_stop,
                take_profit_price=new_tp,
                target_notional_usd=new_notional,
                max_risk_budget_usd=new_max_budget,
            ),
        )
        self.upsert_runtime_plan_item(
            reanchored,
            reserved_qty=Decimal(0),
            preserve_higher_reservation=False,
        )

    def evaluate_and_reserve(self, request: PlanGateOrderRequest) -> PlanGateDecision:
        if request.is_reduce_only or request.is_exit_intent:
            return PlanGateDecision(
                allowed=True,
                reason=None,
                is_exit_bypass=True,
            )

        self._maybe_reanchor_multi_cycle_envelope(request)
        stop_policy = (
            RustStopFloorPolicy.CollarTranslatedDistance
            if self._allow_multi_cycle_reentry
            else RustStopFloorPolicy.StrictPlanInitialStop
        )
        rust_decision = self._rust_engine.evaluate_and_reserve(
            request.to_rust_request(stop_floor_policy=stop_policy)
        )
        decision = PlanGateDecision.from_rust_decision(rust_decision)
        pending = self._drain_rust_mutations(64)
        if pending:
            self._mirror_rust_mutations_to_python_items(pending)
        if not decision.allowed and not pending:
            reason_str = decision.reason or "PLAN_GATE_DENIED"
            severity = "CRITICAL" if ("ENTRY_FREEZE" in reason_str or "BACKEND_UNAVAILABLE" in reason_str) else "WARN"
            pending.append({
                "kind": "ORDER_DENIED", "client_order_id": request.client_order_id, "strategy_id": request.strategy_id,
                "instrument_id": request.instrument_id, "symbol": request.symbol,
                "order_side": str(getattr(request.order_side, "value", request.order_side)),
                "quantity": str(request.quantity), "reason": reason_str, "severity": severity,
                "item_id": str(decision.item_id) if decision.item_id is not None else None,
                "plan_id": str(decision.plan_id) if decision.plan_id is not None else None,
            })
        if pending:
            self._alerts.extend(pending)
            self._enqueue_writer_mutations(pending)
        return decision

    def release_reservation(self, request: ReleaseReservationRequest) -> None:
        """Release unfilled reserved entry capacity identified by `ReleaseReservationRequest`."""
        _ = (request.plan_id, request.reason)
        if request.quantity is None:
            return
        qty_dec = _to_decimal(request.quantity, "quantity")
        if qty_dec <= Decimal(0):
            return
        pending: List[Dict[str, Any]] = []
        with self._sync_lock:
            resolved_symbol = request.symbol
            if not resolved_symbol and request.item_id is not None:
                resolved_symbol = self._symbol_by_item_id.get(str(request.item_id), "")
            if not resolved_symbol:
                return
            locked_syms: set[str] = getattr(self, "_closed_cycle_locked_symbols", set())
            was_cycle_locked = resolved_symbol in locked_syms
            prior_locked_qty = Decimal(0)
            if was_cycle_locked and resolved_symbol in self._items_by_symbol:
                cur_item_pre = self._items_by_symbol[resolved_symbol]
                prior_locked_qty = max(
                    self.reserved_qty(resolved_symbol),
                    cur_item_pre.risk_envelope.approved_qty_cap,
                )
                self._rust_engine.upsert_plan_item(
                    _plan_item_to_rust_envelope(cur_item_pre),
                    False,
                )
                self._rust_engine.drain_pending_mutations(64)
            new_res = Decimal(
                str(self._rust_engine.release_reservation(resolved_symbol, str(qty_dec)))
            )
            self._released_cap_by_symbol[resolved_symbol] = new_res
            if resolved_symbol in self._items_by_symbol:
                cur_item = self._items_by_symbol[resolved_symbol]
                reverted_status = (
                    "ARMED"
                    if new_res == Decimal(0) and str(cur_item.status) == "TRIGGERED"
                    else cur_item.status
                )
                self._items_by_symbol[resolved_symbol] = replace(
                    cur_item, filled_qty=new_res, status=reverted_status
                )
            if resolved_symbol in self._runtime_items_by_symbol:
                rt_item, _ = self._runtime_items_by_symbol[resolved_symbol]
                reverted_status = (
                    "ARMED"
                    if new_res == Decimal(0) and str(rt_item.status) == "TRIGGERED"
                    else rt_item.status
                )
                self._runtime_items_by_symbol[resolved_symbol] = (
                    replace(rt_item, filled_qty=new_res, status=reverted_status),
                    prior_locked_qty if was_cycle_locked else new_res,
                )
            pending = self._drain_rust_mutations(64)
            if was_cycle_locked and resolved_symbol in self._items_by_symbol:
                cur_item_post = self._items_by_symbol[resolved_symbol]
                relock_qty = max(
                    prior_locked_qty,
                    new_res,
                    cur_item_post.risk_envelope.approved_qty_cap,
                )
                self._rust_engine.upsert_plan_item(
                    _plan_item_to_rust_envelope(
                        replace(cur_item_post, filled_qty=relock_qty)
                    ),
                    True,
                )
                self._rust_engine.drain_pending_mutations(64)
        if pending:
            self._alerts.extend(pending)
            self._enqueue_writer_mutations(pending)

    def release_closed_position_capacity(
        self,
        symbol: UUID | str = "",
        *,
        item_id: UUID | str | None = None,
    ) -> None:
        """Releases closed-cycle entry reservation in multi-cycle backtest mode; locks single-cycle quota in live mode."""
        raw_sym = str(symbol or "").strip()
        norm_sym = raw_sym.split(".", 1)[0].strip().upper()
        with self._sync_lock:
            if norm_sym not in self._items_by_symbol and item_id is not None:
                norm_sym = self._symbol_by_item_id.get(str(item_id), norm_sym)
            if norm_sym not in self._items_by_symbol:
                norm_sym = self._symbol_by_item_id.get(raw_sym, norm_sym)
            item = self._items_by_symbol.get(norm_sym)
            if item is None:
                return
            if not self._allow_multi_cycle_reentry:
                if not hasattr(self, "_closed_cycle_locked_symbols"):
                    self._closed_cycle_locked_symbols: set[str] = set()
                self._closed_cycle_locked_symbols.add(norm_sym)
                locked_qty = max(
                    self.reserved_qty(norm_sym),
                    item.filled_qty,
                    item.risk_envelope.approved_qty_cap,
                )
                self.upsert_runtime_plan_item(
                    item,
                    reserved_qty=locked_qty,
                    preserve_higher_reservation=True,
                )
                self._items_by_symbol[norm_sym] = item
                self._rust_engine.drain_pending_mutations(64)
                return

            cur_res = self.reserved_qty(norm_sym)
            if cur_res > Decimal(0):
                self._rust_engine.release_reservation(norm_sym, str(cur_res))
                self._rust_engine.drain_pending_mutations(64)
            orig_baseline = self._baseline_items_by_symbol.get(norm_sym, item)
            cycle_idx = self._reentry_cycle_counts.get(norm_sym, 0) + 1
            self._reentry_cycle_counts[norm_sym] = cycle_idx
            next_item_id = uuid5(orig_baseline.item_id, f"reentry-cycle-{cycle_idx}")
            self._symbol_by_item_id.pop(str(item.item_id), None)
            reverted_status = "ARMED" if str(item.status) == "TRIGGERED" else item.status
            reset_item = replace(
                item,
                item_id=next_item_id,
                filled_qty=Decimal(0),
                status=reverted_status,
            )
            self.upsert_runtime_plan_item(
                reset_item,
                reserved_qty=Decimal(0),
                preserve_higher_reservation=False,
            )
            self._baseline_items_by_symbol[norm_sym] = replace(
                orig_baseline,
                item_id=next_item_id,
                filled_qty=Decimal(0),
                status=reverted_status,
            )
            self._rust_engine.drain_pending_mutations(64)
