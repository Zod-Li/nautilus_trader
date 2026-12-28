"""Control intent consumer, execution lease heartbeat, and `BROKER_FENCE_EPOCH` guard."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Iterator
from typing import Protocol

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor
from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import DsnResolutionMode
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ExitTiming
from quant_kernel.contracts import ManagementClass
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.control_intent import ControlIntentConsumerPort
from nautilus_trader.quant.contracts.control_intent import ControlIntentEvent
from nautilus_trader.quant.contracts.control_intent import ControlIntentKind
from nautilus_trader.quant.contracts.control_intent import ExecutionLeaseGuardPort
from nautilus_trader.quant.contracts.control_intent import FenceEpochMismatchError
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.position_book import BookPosition
from nautilus_trader.quant.contracts.position_book import LivePositionBookPort


_DEFAULT_LEASE_TTL_SECS = 60.0
_PG_CONNECT_TIMEOUT_SECS = 3


class ExitSubmissionPort(Protocol):
    """Minimal exit router port needed by `ControlIntentConsumer`."""

    def submit(self, intent: ExitIntent) -> ExitTicket:
        """Submit or coalesce an `ExitIntent`."""
        ...

    def flatten_orphan_position(
        self,
        key: PositionKey,
        orphan_qty: Decimal,
        now: SessionInstant,
    ) -> bool:
        """Flatten an unowned `ORPHAN` long residual without forging a `position_lots` row."""
        ...


class ControlIntentBrokerPort(Protocol):
    """Broker cancellation port for `CANCEL_REQUESTED` plan items."""

    def cancel_plan_item_orders(self, plan_item_id: str, symbol: str) -> None:
        """Cancel open entry orders associated with `plan_item_id`."""
        ...


def _extract_epoch(mode_payload: object, reason: object) -> int:
    if isinstance(mode_payload, dict) and "epoch" in mode_payload:
        return int(mode_payload["epoch"])
    if reason is not None and str(reason).strip().isdigit():
        return int(str(reason).strip())
    return 0


class ExecutionLeaseGuard(ExecutionLeaseGuardPort):
    """Fail-Closed PostgreSQL `NAUTILUS_EXECUTION_LEASE` and `BROKER_FENCE_EPOCH` guard."""

    def __init__(
        self,
        dsn: str | None = None,
        *,
        lease_ttl_secs: float = _DEFAULT_LEASE_TTL_SECS,
        pg_pool: object | None = None,
    ) -> None:
        if lease_ttl_secs <= 0.0:
            raise ValueError(f"lease_ttl_secs must be positive: {lease_ttl_secs}")
        self._dsn = resolve_database_dsn(dsn, mode=DsnResolutionMode.REQUIRED)
        self._lease_ttl_secs = float(lease_ttl_secs)
        self._pg_pool = pg_pool

    @contextmanager
    def _transaction(self) -> Iterator[tuple[PgConnection, PgCursor]]:
        conn = (
            self._pg_pool.getconn()  # type: ignore[attr-defined]
            if self._pg_pool is not None
            else psycopg2.connect(self._dsn, connect_timeout=_PG_CONNECT_TIMEOUT_SECS)
        )
        broken = False
        try:
            with conn.cursor() as cur:
                yield conn, cur
            conn.commit()
        except Exception:
            broken = True
            conn.rollback()
            raise
        finally:
            if self._pg_pool is not None:
                self._pg_pool.putconn(conn, close=broken)  # type: ignore[attr-defined]
            else:
                conn.close()

    def current_fence_epoch(self) -> int:
        """Read current `BROKER_FENCE_EPOCH` from `system_flags`."""
        with self._transaction() as (_, cur):
            cur.execute(
                """
                SELECT mode_payload, reason
                  FROM system_flags
                 WHERE flag = 'BROKER_FENCE_EPOCH'
                """
            )
            row = cur.fetchone()
            if row is None:
                raise RuntimeError("BROKER_FENCE_EPOCH row missing in system_flags")
            return _extract_epoch(row[0], row[1])

    def assert_fence_epoch_current(self, expected_epoch: int) -> None:
        """Verify live PostgreSQL `BROKER_FENCE_EPOCH` has not advanced past `expected_epoch`."""
        actual = self.current_fence_epoch()
        if actual != expected_epoch:
            raise FenceEpochMismatchError(
                f"BROKER_FENCE_EPOCH advanced: expected={expected_epoch} actual={actual}"
            )

    def renew_lease(self, now: SessionInstant, *, expected_epoch: int | None = None) -> int:
        """Atomically verify `BROKER_FENCE_EPOCH` (FOR SHARE) before renewing `NAUTILUS_EXECUTION_LEASE`."""
        lease_until = datetime.fromtimestamp(
            now.now_ns / 1_000_000_000, tz=UTC
        ) + timedelta(seconds=self._lease_ttl_secs)
        with self._transaction() as (_, cur):
            cur.execute(
                """
                SELECT mode_payload, reason
                  FROM system_flags
                 WHERE flag = 'BROKER_FENCE_EPOCH'
                   FOR SHARE
                """
            )
            row = cur.fetchone()
            if row is None:
                raise RuntimeError("BROKER_FENCE_EPOCH row missing in system_flags")
            actual = _extract_epoch(row[0], row[1])
            if expected_epoch is not None and actual != expected_epoch:
                raise FenceEpochMismatchError(
                    f"BROKER_FENCE_EPOCH advanced before lease renewal: expected={expected_epoch} actual={actual}"
                )
            cur.execute(
                """
                UPDATE system_flags
                   SET active = TRUE,
                       reason = 'HEARTBEAT',
                       set_by = 'nautilus_live',
                       lease_valid_until = %s,
                       updated_at = NOW()
                 WHERE flag = 'NAUTILUS_EXECUTION_LEASE'
                """,
                (lease_until,),
            )
            if cur.rowcount == 0:
                cur.execute(
                    """
                    INSERT INTO system_flags (
                        flag, active, reason, set_by, lease_valid_until, updated_at
                    )
                    VALUES (
                        'NAUTILUS_EXECUTION_LEASE', TRUE, 'HEARTBEAT', 'nautilus_live', %s, NOW()
                    )
                    ON CONFLICT (flag) DO UPDATE
                       SET active = TRUE,
                           reason = 'HEARTBEAT',
                           set_by = 'nautilus_live',
                           lease_valid_until = EXCLUDED.lease_valid_until,
                           updated_at = NOW()
                    """,
                    (lease_until,),
                )
            return actual


@dataclass(frozen=True, slots=True)
class ControlIntentConsumerDeps:
    """Collaborators injected into `ControlIntentConsumer`."""

    environment: Environment
    book: LivePositionBookPort
    exit_router: ExitSubmissionPort
    broker: BrokerId = BrokerId.ALPACA
    dsn: str | None = None
    cancel_adapter: ControlIntentBrokerPort | None = None
    lease_guard: ExecutionLeaseGuardPort | None = None
    pg_pool: object | None = None


class ControlIntentConsumer(ControlIntentConsumerPort):
    """Polls PG `KILL_SWITCH` and `CANCEL_REQUESTED` intents while guarding fence epoch."""

    def __init__(self, deps: ControlIntentConsumerDeps) -> None:
        self._deps = deps
        self._dsn = resolve_database_dsn(deps.dsn, mode=DsnResolutionMode.REQUIRED)
        self._lease_guard: ExecutionLeaseGuardPort = (
            deps.lease_guard if deps.lease_guard is not None else ExecutionLeaseGuard(self._dsn)
        )
        self._pinned_epoch = self._lease_guard.current_fence_epoch()
        self._isolated = False

    def is_isolated(self) -> bool:
        """Return whether this execution node has self-isolated due to fence advancement."""
        return self._isolated

    def assert_order_dispatch_allowed(self) -> None:
        """Fail closed before any broker order submission if fence epoch advanced."""
        if self._isolated:
            raise FenceEpochMismatchError("node self-isolated after BROKER_FENCE_EPOCH advance")
        try:
            self._lease_guard.assert_fence_epoch_current(self._pinned_epoch)
        except FenceEpochMismatchError:
            self._isolated = True
            raise

    def has_pending_intents(self) -> bool:
        """Pure PG read checking whether `KILL_SWITCH` or `CANCEL_REQUESTED` requires main-thread dispatch."""
        if self._isolated:
            return False
        if self._read_active_kill_switch() is not None:
            return True
        conn = self._acquire_conn()
        broken = False
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM trading_plan_items WHERE status = 'CANCEL_REQUESTED' LIMIT 1",
                )
                found = cur.fetchone() is not None
            conn.rollback()
            return found
        except Exception:
            broken = True
            raise
        finally:
            self._release_conn(conn, broken=broken)

    def poll_and_apply(self, now: SessionInstant) -> tuple[ControlIntentEvent, ...]:
        """Atomically verify fence epoch inside lease-renewal transaction, then apply intents."""
        if self._isolated:
            return (
                ControlIntentEvent(
                    kind=ControlIntentKind.FENCE_EPOCH_ADVANCED,
                    environment=self._deps.environment,
                    fence_epoch=self._pinned_epoch,
                    reason="NODE_SELF_ISOLATED_AFTER_FENCE_ADVANCE",
                    observed_at_ns=now.now_ns,
                ),
            )
        try:
            epoch = self._lease_guard.renew_lease(now, expected_epoch=self._pinned_epoch)
        except FenceEpochMismatchError:
            self._isolated = True
            cur_epoch = self._lease_guard.current_fence_epoch()
            return (
                ControlIntentEvent(
                    kind=ControlIntentKind.FENCE_EPOCH_ADVANCED,
                    environment=self._deps.environment,
                    fence_epoch=cur_epoch,
                    reason=f"BROKER_FENCE_EPOCH_ADVANCED:{self._pinned_epoch}->{cur_epoch}",
                    observed_at_ns=now.now_ns,
                ),
            )
        if epoch != self._pinned_epoch:
            self._isolated = True
            return (
                ControlIntentEvent(
                    kind=ControlIntentKind.FENCE_EPOCH_ADVANCED,
                    environment=self._deps.environment,
                    fence_epoch=epoch,
                    reason=f"BROKER_FENCE_EPOCH_ADVANCED:{self._pinned_epoch}->{epoch}",
                    observed_at_ns=now.now_ns,
                ),
            )
        events: list[ControlIntentEvent] = []
        kill_reason = self._read_active_kill_switch()
        if kill_reason is not None:
            events.append(self._handle_kill_switch(kill_reason, epoch, now))
        events.extend(self._handle_cancel_requests(epoch, now))
        return tuple(events)

    def _acquire_conn(self) -> PgConnection:
        if self._deps.pg_pool is not None:
            return self._deps.pg_pool.getconn()  # type: ignore[attr-defined]
        return psycopg2.connect(self._dsn, connect_timeout=_PG_CONNECT_TIMEOUT_SECS)

    def _release_conn(self, conn: PgConnection, *, broken: bool = False) -> None:
        if self._deps.pg_pool is not None:
            self._deps.pg_pool.putconn(conn, close=broken)  # type: ignore[attr-defined]
            return
        conn.close()

    def _read_active_kill_switch(self) -> str | None:
        conn = self._acquire_conn()
        broken = False
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT active, COALESCE(reason, '')
                      FROM system_flags
                     WHERE flag = 'KILL_SWITCH'
                    """
                )
                row = cur.fetchone()
                conn.rollback()
                if row is not None and bool(row[0]):
                    return str(row[1])
                return None
        except Exception:
            broken = True
            raise
        finally:
            self._release_conn(conn, broken=broken)

    def _flatten_single_book_position(self, pos: BookPosition, now: SessionInstant) -> None:
        if self._deps.cancel_adapter is not None:
            self.assert_order_dispatch_allowed()
            self._deps.cancel_adapter.cancel_plan_item_orders("", pos.key.symbol)
        if pos.broker_qty < Decimal(0):
            return
        if pos.managed_qty > Decimal(0):
            self._submit_position_flatten_intents(pos, now)
        orphan_residual = max(Decimal(0), pos.broker_qty - pos.managed_qty - pos.external_declared_qty)
        if pos.management == ManagementClass.ORPHAN and orphan_residual > Decimal(0):
            self.assert_order_dispatch_allowed()
            self._deps.exit_router.flatten_orphan_position(pos.key, orphan_residual, now)

    def _handle_kill_switch(
        self,
        reason: str,
        epoch: int,
        now: SessionInstant,
    ) -> ControlIntentEvent:
        for pos in self._deps.book.open_positions_now():
            if self._is_target_book_position(pos):
                self._flatten_single_book_position(pos, now)
        return ControlIntentEvent(
            kind=ControlIntentKind.KILL_SWITCH,
            environment=self._deps.environment,
            fence_epoch=epoch,
            reason=reason,
            observed_at_ns=now.now_ns,
        )

    def _is_target_book_position(self, pos: BookPosition) -> bool:
        return (
            pos.key.environment == self._deps.environment
            and pos.key.broker == self._deps.broker
        )

    def _submit_position_flatten_intents(
        self,
        pos: BookPosition,
        now: SessionInstant,
    ) -> None:
        for lot in pos.lots:
            if lot.open_qty <= Decimal(0):
                continue
            self.assert_order_dispatch_allowed()
            self._deps.exit_router.submit(
                ExitIntent(
                    lot=lot.lot,
                    position_key=pos.key,
                    requested_qty=lot.open_qty,
                    reason=ExitReason.HUMAN_FLATTEN,
                    timing=ExitTiming.NOW_IF_RTH_ELSE_NEXT_OPEN,
                    issued_session=now.trading_session,
                    issued_at_ns=now.now_ns,
                )
            )

    def _apply_single_cancel_request(
        self,
        cur: PgCursor,
        item_id: str,
        symbol: str,
        epoch: int,
        now: SessionInstant,
    ) -> ControlIntentEvent:
        self.assert_order_dispatch_allowed()
        if self._deps.cancel_adapter is not None:
            self._deps.cancel_adapter.cancel_plan_item_orders(item_id, symbol)
        cur.execute(
            """
            UPDATE trading_plan_items
               SET status = 'CANCELLED',
                   updated_at = NOW()
             WHERE item_id = %s::uuid
               AND status = 'CANCEL_REQUESTED'
            """,
            (item_id,),
        )
        return ControlIntentEvent(
            kind=ControlIntentKind.CANCEL_REQUESTED,
            environment=self._deps.environment,
            fence_epoch=epoch,
            reason="PLAN_ITEM_CANCEL_REQUESTED",
            observed_at_ns=now.now_ns,
            symbol=symbol,
            plan_item_id=item_id,
        )

    def _handle_cancel_requests(
        self,
        epoch: int,
        now: SessionInstant,
    ) -> tuple[ControlIntentEvent, ...]:
        conn = self._acquire_conn()
        broken = False
        emitted: list[ControlIntentEvent] = []
        env_val = self._deps.environment.value.upper()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT i.item_id::text, upper(i.symbol)
                      FROM trading_plan_items i
                      JOIN trading_plans p ON p.plan_id = i.plan_id
                     WHERE i.status = 'CANCEL_REQUESTED'
                       AND lower(i.broker) = %s
                       AND p.status IN ('DRAFT', 'LOCKED')
                       AND COALESCE(
                           NULLIF(upper(i.sizing_trace->>'environment'), ''),
                           NULLIF(upper(i.trigger_spec->>'environment'), ''),
                           %s
                       ) = %s
                     ORDER BY i.updated_at ASC
                    """,
                    (self._deps.broker.value.lower(), env_val, env_val),
                )
                for raw_id, raw_sym in cur.fetchall():
                    emitted.append(
                        self._apply_single_cancel_request(cur, str(raw_id), str(raw_sym), epoch, now)
                    )
            conn.commit()
            return tuple(emitted)
        except Exception:
            broken = True
            conn.rollback()
            raise
        finally:
            self._release_conn(conn, broken=broken)
