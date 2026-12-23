"""PostgreSQL Fail-Closed `ExitTicketJournal` implementing `ExitTicketJournalPort`."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date
from decimal import Decimal
from typing import Iterator

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor
from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import DsnResolutionMode
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ExitTiming
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.ports import CancelFollowup
from nautilus_trader.quant.contracts.ports import ExitStatus
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import ExitTicketJournalPort

from ._exit_router_types import exit_reason_priority


def _as_decimal(val: object) -> Decimal:
    return val if isinstance(val, Decimal) else Decimal(str(val))


def _opt_int(val: object) -> int | None:
    return None if val is None else int(str(val))


def _opt_dec(val: object) -> Decimal | None:
    return None if val is None else _as_decimal(val)


def _opt_followup(val: object) -> CancelFollowup | None:
    raw = str(val or "").strip()
    return CancelFollowup(raw) if raw else None


def _opt_ticket_runtime_kwargs(row: tuple[object, ...]) -> dict[str, object]:
    ext = row[13:21]
    def _at(i: int) -> object:
        return ext[i] if i < len(ext) else None
    raw_pending, raw_defective, raw_noop = _at(6), _at(7), _at(5)
    return {
        "cancel_followup": _opt_followup(_at(0)),
        "phase_started_ns": _opt_int(_at(1)),
        "naked_started_ns": _opt_int(_at(2)),
        "clamped_emergency_stop_px": _opt_dec(_at(3)),
        "rearm_attempts": _opt_int(_at(4)),
        "noop_force_market": None if raw_noop is None else bool(raw_noop),
        "pending_cancel_cids": tuple(str(cid) for cid in raw_pending) if isinstance(raw_pending, (list, tuple)) else (),
        "defective_stop_cancel_cids": tuple(str(cid) for cid in raw_defective) if isinstance(raw_defective, (list, tuple)) else (),
    }


def _row_to_ticket(row: tuple[object, ...]) -> ExitTicket:
    raw_lots = row[5] if isinstance(row[5], (list, tuple)) else ()
    raw_cids = row[10] if isinstance(row[10], (list, tuple)) else ()
    issued = row[8] if isinstance(row[8], date) else date.fromisoformat(str(row[8]))
    return ExitTicket(
        ticket_id=str(row[0]),
        dedup_key=str(row[1]).strip(),
        position_key=PositionKey(
            broker=BrokerId(str(row[2]).lower()),
            environment=Environment(str(row[3]).upper()),
            symbol=str(row[4]).upper(),
        ),
        lot_ids=tuple(LotId(value=str(item)) for item in raw_lots),
        requested_qty=_as_decimal(row[6]),
        reason=ExitReason(str(row[7])),
        issued_session=issued,
        status=ExitStatus(str(row[9])),
        attempt=int(str(row[11])),
        broker_client_order_ids=tuple(str(cid) for cid in raw_cids),
        updated_at_ns=int(str(row[12])),
        **_opt_ticket_runtime_kwargs(row),  # type: ignore[arg-type]
    )


def _coalesce_lot_ids_and_qty(
    existing: ExitTicket,
    intent: ExitIntent,
) -> tuple[tuple[LotId, ...], Decimal, ExitReason]:
    if intent.lot in existing.lot_ids:
        lot_ids = existing.lot_ids
        requested_qty = max(existing.requested_qty, intent.requested_qty)
    else:
        lot_ids = existing.lot_ids + (intent.lot,)
        requested_qty = existing.requested_qty + intent.requested_qty
    reason = (
        intent.reason
        if exit_reason_priority(intent.reason) < exit_reason_priority(existing.reason)
        else existing.reason
    )
    return lot_ids, requested_qty, reason


class ExitTicketJournal(ExitTicketJournalPort):
    """Fail-Closed PostgreSQL append-only journal for `ExitTicket` transitions."""

    def __init__(self, dsn: str | None = None, *, pg_pool: object | None = None) -> None:
        self._dsn = resolve_database_dsn(dsn, mode=DsnResolutionMode.REQUIRED)
        self._pg_pool = pg_pool

    @contextmanager
    def _transaction(self) -> Iterator[tuple[PgConnection, PgCursor]]:
        conn = (
            self._pg_pool.getconn()  # type: ignore[attr-defined]
            if self._pg_pool is not None
            else psycopg2.connect(self._dsn, connect_timeout=3)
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

    def open_or_coalesce(self, intent: ExitIntent) -> ExitTicket:
        """Open a new serialized ticket or coalesce `intent` into the active symbol ticket."""
        broker = intent.position_key.broker.value.lower()
        env = intent.position_key.environment.value
        symbol = intent.position_key.symbol.upper()
        with self._transaction() as (_, cur):
            cur.execute(
                """
                SELECT ticket_id, dedup_key, broker, environment, symbol,
                       lot_ids::text[], requested_qty, reason, issued_session,
                       status, broker_client_order_ids, attempt, updated_at_ns,
                       cancel_followup, phase_started_ns, naked_started_ns,
                       clamped_emergency_stop_px, rearm_attempts, noop_force_market,
                       pending_cancel_cids, defective_stop_cancel_cids, event_seq
                  FROM exit_tickets
                 WHERE broker = %s
                   AND environment = %s
                   AND symbol = %s
                   AND is_latest = TRUE
                   AND status NOT IN (
                       'FILLED', 'NOOP_ALREADY_FLAT', 'FAILED_TERMINAL'
                   )
                   FOR UPDATE
                """,
                (broker, env, symbol),
            )
            active_row = cur.fetchone()
            if active_row is not None:
                return self._coalesce_active_row(cur, active_row, intent)
            return self._insert_new_ticket(cur, intent)

    def append_transition(self, ticket: ExitTicket) -> ExitTicket:
        """Append a new state-transition row for `ticket` and mark the prior latest inactive."""
        with self._transaction() as (_, cur):
            cur.execute(
                """
                UPDATE exit_tickets
                   SET is_latest = FALSE
                 WHERE ticket_id = %s
                   AND is_latest = TRUE
                """,
                (ticket.ticket_id,),
            )
            self._insert_ticket_row(cur, ticket)
        return ticket

    def load_non_terminal(self, env: Environment) -> tuple[ExitTicket, ...]:
        """Load all non-terminal latest exit tickets for `env`."""
        with self._transaction() as (_, cur):
            cur.execute(
                """
                SELECT ticket_id, dedup_key, broker, environment, symbol,
                       lot_ids::text[], requested_qty, reason, issued_session,
                       status, broker_client_order_ids, attempt, updated_at_ns,
                       cancel_followup, phase_started_ns, naked_started_ns,
                       clamped_emergency_stop_px, rearm_attempts, noop_force_market,
                       pending_cancel_cids, defective_stop_cancel_cids
                  FROM exit_tickets
                 WHERE environment = %s
                   AND is_latest = TRUE
                   AND status NOT IN (
                       'FILLED', 'NOOP_ALREADY_FLAT', 'FAILED_TERMINAL'
                   )
                 ORDER BY event_seq ASC
                """,
                (env.value,),
            )
            return tuple(_row_to_ticket(row) for row in cur.fetchall())

    def _coalesce_active_row(
        self,
        cur: PgCursor,
        active_row: tuple[object, ...],
        intent: ExitIntent,
    ) -> ExitTicket:
        existing = _row_to_ticket(active_row[:21])
        prev_seq = int(str(active_row[21]))
        lot_ids, requested_qty, reason = _coalesce_lot_ids_and_qty(existing, intent)
        updated = ExitTicket(
            ticket_id=existing.ticket_id,
            dedup_key=existing.dedup_key,
            position_key=existing.position_key,
            lot_ids=lot_ids,
            requested_qty=requested_qty,
            reason=reason,
            issued_session=existing.issued_session,
            status=existing.status,
            attempt=existing.attempt,
            broker_client_order_ids=existing.broker_client_order_ids,
            updated_at_ns=max(existing.updated_at_ns, intent.issued_at_ns),
            cancel_followup=existing.cancel_followup,
            phase_started_ns=existing.phase_started_ns,
            naked_started_ns=existing.naked_started_ns,
            clamped_emergency_stop_px=existing.clamped_emergency_stop_px,
            rearm_attempts=existing.rearm_attempts,
            noop_force_market=existing.noop_force_market,
            pending_cancel_cids=existing.pending_cancel_cids,
            defective_stop_cancel_cids=existing.defective_stop_cancel_cids,
        )
        cur.execute("UPDATE exit_tickets SET is_latest = FALSE WHERE event_seq = %s", (prev_seq,))
        self._insert_ticket_row(cur, updated)
        return updated

    def _insert_new_ticket(self, cur: PgCursor, intent: ExitIntent) -> ExitTicket:
        cur.execute("SELECT nextval(pg_get_serial_sequence('exit_tickets', 'event_seq'))")
        seq_row = cur.fetchone()
        seq = int(str(seq_row[0])) if seq_row is not None else 1
        ticket_id = f"{intent.dedup_key[:20]}-{seq}"
        status = (
            ExitStatus.SCHEDULED_NEXT_OPEN
            if intent.timing == ExitTiming.NEXT_OPEN
            else ExitStatus.CANCELING_OPEN_ORDERS
        )
        ticket = ExitTicket(
            ticket_id=ticket_id,
            dedup_key=intent.dedup_key,
            position_key=intent.position_key,
            lot_ids=(intent.lot,),
            requested_qty=intent.requested_qty,
            reason=intent.reason,
            issued_session=intent.issued_session,
            status=status,
            attempt=1,
            broker_client_order_ids=(),
            updated_at_ns=intent.issued_at_ns,
        )
        self._insert_ticket_row(cur, ticket, explicit_seq=seq)
        return ticket

    @staticmethod
    def _insert_ticket_row(
        cur: PgCursor,
        ticket: ExitTicket,
        *,
        explicit_seq: int | None = None,
    ) -> None:
        cols = (
            "ticket_id, dedup_key, broker, environment, symbol, lot_ids, requested_qty, reason, "
            "issued_session, status, attempt, broker_client_order_ids, is_latest, updated_at_ns, "
            "cancel_followup, phase_started_ns, naked_started_ns, clamped_emergency_stop_px, "
            "rearm_attempts, noop_force_market, pending_cancel_cids, defective_stop_cancel_cids"
        )
        vals = "%s, %s, %s, %s, %s, %s::uuid[], %s, %s, %s, %s, %s, %s::text[], TRUE, %s, %s, %s, %s, %s, %s, %s, %s::text[], %s::text[]"
        params: tuple[object, ...] = (
            ticket.ticket_id, ticket.dedup_key, ticket.position_key.broker.value.lower(),
            ticket.position_key.environment.value, ticket.position_key.symbol.upper(),
            [lot.value for lot in ticket.lot_ids], ticket.requested_qty, ticket.reason.value,
            ticket.issued_session, ticket.status.value, ticket.attempt,
            list(ticket.broker_client_order_ids), ticket.updated_at_ns,
            ticket.cancel_followup.value if ticket.cancel_followup is not None else None,
            ticket.phase_started_ns, ticket.naked_started_ns, ticket.clamped_emergency_stop_px,
            ticket.rearm_attempts, ticket.noop_force_market, list(ticket.pending_cancel_cids),
            list(ticket.defective_stop_cancel_cids),
        )
        if explicit_seq is not None:
            cur.execute(f"INSERT INTO exit_tickets (event_seq, {cols}) VALUES (%s, {vals})", (explicit_seq,) + params)
            return
        cur.execute(f"INSERT INTO exit_tickets ({cols}) VALUES ({vals})", params)
