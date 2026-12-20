"""Backtest-only position lot and exit ticket tracker (never imported by live runtime)."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import ROUND_DOWN
from decimal import Decimal

from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ExitTiming
from quant_kernel.contracts import LotId
from quant_kernel.contracts import ManagementClass
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import SleeveAssignmentError
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import validate_human_actor

from nautilus_trader.quant.contracts.ports import CorporateActionAdjustment
from nautilus_trader.quant.contracts.ports import EntryFillView
from nautilus_trader.quant.contracts.ports import ExitFillView
from nautilus_trader.quant.contracts.ports import ExitStatus
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import ExitTicketJournalPort
from nautilus_trader.quant.contracts.ports import FactorLinkageShare
from nautilus_trader.quant.contracts.ports import LotLedgerPort
from nautilus_trader.quant.contracts.ports import StopRatchetOutcome
from nautilus_trader.quant.contracts.ports import StopRatchetResult
from nautilus_trader.quant.contracts.position_book import BookPosition
from nautilus_trader.quant.contracts.position_book import LotView


_TERMINAL_EXIT_STATUSES: frozenset[ExitStatus] = frozenset(
    {
        ExitStatus.FILLED,
        ExitStatus.NOOP_ALREADY_FLAT,
        ExitStatus.NOOP_BROKER_STOP_WORKING,
        ExitStatus.FAILED_TERMINAL,
    }
)
_QTY_TOLERANCE = Decimal("0.000001")


def _quantize_rule_612(price: Decimal) -> Decimal:
    tick = Decimal("0.01") if price >= Decimal("1.00") else Decimal("0.0001")
    return price.quantize(tick, rounding=ROUND_DOWN)


def _truncate_lot_reverse_split_excess(
    unapplied: list[_TrackedLot],
    target_qty: Decimal,
    split_ratio: Decimal,
) -> None:
    if split_ratio >= Decimal(1) or target_qty < Decimal(0):
        return
    total_qty = sum((rec.open_qty for rec in unapplied), Decimal(0))
    excess = total_qty - target_qty
    if excess <= _QTY_TOLERANCE:
        return
    max_cil = sum(
        (rec.open_qty - rec.open_qty.to_integral_value(rounding=ROUND_DOWN) for rec in unapplied),
        Decimal(0),
    )
    if excess > max_cil + _QTY_TOLERANCE:
        return
    rem = excess
    for rec in reversed(unapplied):
        if rem <= Decimal(0):
            break
        take = min(rec.open_qty, rem)
        rec.open_qty = rec.open_qty - take
        rem -= take


@dataclass
class _TrackedLot:
    lot: LotId
    key: PositionKey
    archetype: StrategyArchetypeId
    sleeve_id: StrategySleeveId | None
    management: ManagementClass
    opened_session: object
    horizon_sessions: int
    open_qty: Decimal
    avg_entry_price: Decimal
    initial_stop: Decimal
    current_stop: Decimal
    stop_seq: int
    factor_linkage: tuple[FactorLinkageShare, ...]
    plan_item_id: str | None
    last_corporate_action_id: int | None = None
    external_actor: str | None = None
    closed_at: datetime | None = None


def _lot_to_view(record: _TrackedLot) -> LotView:

    session = record.opened_session
    if not isinstance(session, date):
        raise ValueError(f"invalid opened_session on lot {record.lot.value}")
    return LotView(
        lot=record.lot,
        archetype=record.archetype,
        opened_session=session,
        horizon_sessions=record.horizon_sessions,
        open_qty=record.open_qty,
        avg_entry_price=record.avg_entry_price,
        current_stop=record.current_stop,
        factor_linkage=record.factor_linkage,
        sleeve_id=record.sleeve_id,
    )


class BacktestPositionLotTracker(LotLedgerPort, ExitTicketJournalPort):
    """Deterministic backtest tracker implementing `LotLedgerPort` and `ExitTicketJournalPort`."""

    def __init__(self) -> None:
        self._lots: dict[str, _TrackedLot] = {}
        self._lot_order: list[str] = []
        self._entry_fill_lot_ids: dict[tuple[PositionKey, str, str], LotId] = {}
        self._tickets: dict[str, ExitTicket] = {}
        self._active_by_key: dict[PositionKey, str] = {}
        self._external_keys: dict[PositionKey, str] = {}

    def record_entry_fill(
        self,
        fill: EntryFillView,
        *,
        sleeve_id: StrategySleeveId | None = None,
    ) -> LotId:
        """Record a filled entry into a new open backtest lot."""
        if fill.filled_qty <= Decimal(0):
            raise ValueError(f"entry fill qty must be positive: {fill.filled_qty}")
        if fill.initial_stop <= Decimal(0):
            raise ValueError(f"initial_stop must be positive: {fill.initial_stop}")
        self._enforce_sleeve_exclusivity(fill.position_key, sleeve_id)
        entry_cid = str(fill.entry_client_order_id or "").strip()
        entry_tid = str(fill.entry_trade_id or "").strip()
        if entry_cid and entry_tid:
            dedup_key = (fill.position_key, entry_cid, entry_tid)
            if (existing := self._entry_fill_lot_ids.get(dedup_key)) is not None:
                return existing
        lot_id = LotId(value=str(uuid.uuid4()))
        record = _TrackedLot(
            lot=lot_id,
            key=fill.position_key,
            archetype=fill.archetype,
            sleeve_id=sleeve_id,
            management=ManagementClass.MANAGED,
            opened_session=fill.opened_session,
            horizon_sessions=fill.horizon_sessions,
            open_qty=fill.filled_qty,
            avg_entry_price=fill.fill_price,
            initial_stop=fill.initial_stop,
            current_stop=fill.initial_stop,
            stop_seq=0,
            factor_linkage=fill.factor_linkage,
            plan_item_id=fill.plan_item_id,
        )
        self._lots[lot_id.value] = record
        self._lot_order.append(lot_id.value)
        if entry_cid and entry_tid:
            self._entry_fill_lot_ids[(fill.position_key, entry_cid, entry_tid)] = lot_id
        return lot_id

    def record_exit_fill(self, fill: ExitFillView) -> None:
        """Apply an exit fill to the target lot and FIFO across remaining open lots if needed."""
        if fill.filled_qty <= Decimal(0):
            raise ValueError(f"exit fill qty must be positive: {fill.filled_qty}")
        target = self._lots.get(fill.lot.value)
        if target is None:
            raise KeyError(f"unknown lot_id={fill.lot.value}")
        remaining = self._consume_lot_qty(target, fill.filled_qty, fill.filled_at)
        if remaining <= Decimal(0):
            return
        for lid in self._lot_order:
            candidate = self._lots[lid]
            if (
                candidate.key == target.key
                and candidate.open_qty > Decimal(0)
                and candidate.management == ManagementClass.MANAGED
            ):
                remaining = self._consume_lot_qty(candidate, remaining, fill.filled_at)
                if remaining <= Decimal(0):
                    return
        if remaining > _QTY_TOLERANCE:
            raise ValueError(
                f"exit fill qty={fill.filled_qty} exceeds open qty for {target.key.symbol}"
            )

    def ratchet_stop(self, lot: LotId, new_stop: Decimal) -> StopRatchetResult:
        """Monotonically tighten the stop price on an open lot."""
        record = self._lots.get(lot.value)
        if record is None or record.open_qty <= Decimal(0):
            raise KeyError(f"open lot not found: {lot.value}")
        if new_stop <= record.current_stop:
            return StopRatchetResult(
                lot=lot,
                outcome=StopRatchetOutcome.NOOP_NOT_HIGHER,
                effective_stop=record.current_stop,
                stop_seq=record.stop_seq,
            )
        record.current_stop = new_stop
        record.stop_seq += 1
        return StopRatchetResult(
            lot=lot,
            outcome=StopRatchetOutcome.RATCHETED,
            effective_stop=record.current_stop,
            stop_seq=record.stop_seq,
        )

    def apply_corporate_action(self, adj: CorporateActionAdjustment) -> None:
        """Idempotently adjust open lots for a split and verify total qty."""
        if adj.split_ratio <= Decimal(0):
            raise ValueError(f"split_ratio must be positive: {adj.split_ratio}")
        open_lots = [
            self._lots[lid]
            for lid in self._lot_order
            if self._lots[lid].key == adj.position_key
            and self._lots[lid].management == ManagementClass.MANAGED
            and self._lots[lid].open_qty > Decimal(0)
        ]
        already_qty = Decimal(0)
        unapplied: list[_TrackedLot] = []
        for rec in open_lots:
            if rec.last_corporate_action_id == adj.corporate_action_id:
                already_qty += rec.open_qty
                continue
            rec.open_qty = rec.open_qty * adj.split_ratio
            rec.avg_entry_price = rec.avg_entry_price / adj.split_ratio
            rec.initial_stop = _quantize_rule_612(rec.initial_stop / adj.split_ratio)
            rec.current_stop = _quantize_rule_612(rec.current_stop / adj.split_ratio)
            rec.last_corporate_action_id = adj.corporate_action_id
            rec.stop_seq += 1
            unapplied.append(rec)
        _truncate_lot_reverse_split_excess(
            unapplied, adj.verified_broker_qty - already_qty, adj.split_ratio
        )
        total_qty = sum((rec.open_qty for rec in open_lots), Decimal(0))
        if abs(total_qty - adj.verified_broker_qty) > _QTY_TOLERANCE:
            raise ValueError(
                f"post-split qty={total_qty} != broker_qty={adj.verified_broker_qty}"
            )

    def _open_records_for_key(self, key: PositionKey) -> list[_TrackedLot]:
        return [
            self._lots[lid]
            for lid in self._lot_order
            if self._lots[lid].key == key
            and self._lots[lid].open_qty > Decimal(0)
            and self._lots[lid].closed_at is None
        ]

    def _insert_external_lot(self, key: PositionKey, ext_qty: Decimal, clean_actor: str) -> None:
        lid = LotId(value=str(uuid.uuid4()))
        self._lots[lid.value] = _TrackedLot(
            lot=lid,
            key=key,
            archetype=StrategyArchetypeId.COMPOSABLE_SLEEVE,
            sleeve_id=None,
            management=ManagementClass.EXTERNAL_DECLARED,
            opened_session=datetime.now(tz=UTC).date(),
            horizon_sessions=0,
            open_qty=ext_qty,
            avg_entry_price=Decimal(0),
            initial_stop=Decimal(0),
            current_stop=Decimal(0),
            stop_seq=0,
            factor_linkage=(),
            plan_item_id=None,
            external_actor=clean_actor,
        )
        self._lot_order.append(lid.value)

    def declare_external(
        self,
        key: PositionKey,
        actor: str,
        *,
        declared_qty: Decimal | None = None,
    ) -> None:
        """Mark an unmanaged position as `EXTERNAL_DECLARED` (parity with `LotLedger`)."""
        clean_actor = validate_human_actor(actor, context="external declaration actor")
        open_for_key = self._open_records_for_key(key)
        if any(rec.management == ManagementClass.MANAGED for rec in open_for_key):
            raise ValueError(f"cannot declare_external for {key.symbol}: active MANAGED lots exist")
        ext_lots = [r for r in open_for_key if r.management == ManagementClass.EXTERNAL_DECLARED]
        ext_qty = (
            Decimal(str(declared_qty))
            if declared_qty is not None
            else sum((rec.open_qty for rec in ext_lots), Decimal(0))
        )
        if ext_qty <= Decimal(0):
            raise ValueError(f"declare_external requires positive qty for {key.symbol}: {ext_qty}")
        self._external_keys[key] = clean_actor
        if ext_lots:
            for rec in ext_lots:
                rec.open_qty = ext_qty
                rec.external_actor = clean_actor
            return
        self._insert_external_lot(key, ext_qty, clean_actor)

    def open_or_coalesce(self, intent: ExitIntent) -> ExitTicket:
        """Open a new serialized ticket for `intent.position_key` or coalesce into the active one."""
        active_id = self._active_by_key.get(intent.position_key)
        if active_id is not None:
            existing = self._tickets[active_id]
            lots = (
                existing.lot_ids
                if intent.lot in existing.lot_ids
                else existing.lot_ids + (intent.lot,)
            )
            updated_qty = max(existing.requested_qty, intent.requested_qty)
            if intent.lot not in existing.lot_ids:
                updated_qty = existing.requested_qty + intent.requested_qty
            updated = replace(
                existing,
                lot_ids=lots,
                requested_qty=updated_qty,
                reason=self._higher_priority_reason(existing.reason, intent.reason),
                updated_at_ns=max(existing.updated_at_ns, intent.issued_at_ns),
            )
            self._tickets[active_id] = updated
            return updated
        ticket_id = str(uuid.uuid4())
        initial_status = (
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
            status=initial_status,
            attempt=1,
            broker_client_order_ids=(),
            updated_at_ns=intent.issued_at_ns,
        )
        self._tickets[ticket_id] = ticket
        self._active_by_key[intent.position_key] = ticket_id
        return ticket

    def append_transition(self, ticket: ExitTicket) -> ExitTicket:
        """Persist a state transition on an existing exit ticket."""
        self._tickets[ticket.ticket_id] = ticket
        if ticket.status in _TERMINAL_EXIT_STATUSES:
            current = self._active_by_key.get(ticket.position_key)
            if current == ticket.ticket_id:
                del self._active_by_key[ticket.position_key]
        else:
            self._active_by_key[ticket.position_key] = ticket.ticket_id
        return ticket

    def load_non_terminal(self, env: Environment) -> tuple[ExitTicket, ...]:
        """Return all non-terminal exit tickets for `env`."""
        return tuple(
            ticket
            for ticket in self._tickets.values()
            if ticket.position_key.environment == env
            and ticket.status not in _TERMINAL_EXIT_STATUSES
        )

    def open_lots_for_key(self, key: PositionKey) -> tuple[LotView, ...]:
        """Return open `MANAGED` `LotView` entries for `key` in FIFO order (parity with `LotLedger`)."""
        return tuple(
            _lot_to_view(self._lots[lid])
            for lid in self._lot_order
            if self._lots[lid].key == key
            and self._lots[lid].management == ManagementClass.MANAGED
            and self._lots[lid].open_qty > Decimal(0)
        )

    def open_positions(self) -> tuple[BookPosition, ...]:
        """Return current backtest `BookPosition` snapshots across open lots."""
        grouped: dict[PositionKey, list[_TrackedLot]] = {}
        for lid in self._lot_order:
            rec = self._lots[lid]
            if rec.open_qty > Decimal(0):
                grouped.setdefault(rec.key, []).append(rec)
        result: list[BookPosition] = []
        for key, records in grouped.items():
            views = tuple(_lot_to_view(r) for r in records if r.management == ManagementClass.MANAGED)
            total_qty = sum((r.open_qty for r in records), Decimal(0))
            mgmt = (
                ManagementClass.EXTERNAL_DECLARED
                if any(r.management == ManagementClass.EXTERNAL_DECLARED for r in records)
                else ManagementClass.MANAGED
            )
            result.append(
                BookPosition(
                    key=key,
                    management=mgmt,
                    broker_qty=total_qty,
                    managed_qty=total_qty if mgmt == ManagementClass.MANAGED else Decimal(0),
                    lots=views,
                )
            )
        return tuple(result)

    @staticmethod
    def _check_sleeve_conflict(
        symbol: str,
        existing_sleeve: StrategySleeveId | None,
        incoming_sleeve: StrategySleeveId | None,
    ) -> None:
        if incoming_sleeve is None:
            if existing_sleeve is not None:
                raise SleeveAssignmentError(
                    f"symbol {symbol} already held by sleeve={existing_sleeve.value}; "
                    "cannot open unattributed lot (sleeve_id=None)"
                )
            return
        if existing_sleeve is None:
            raise SleeveAssignmentError(
                f"symbol {symbol} already held by unattributed lot (sleeve_id=NULL); "
                f"cannot open lot for sleeve={incoming_sleeve.value} (I-C6)"
            )
        if existing_sleeve != incoming_sleeve:
            raise SleeveAssignmentError(
                f"symbol {symbol} already held by sleeve={existing_sleeve.value}; "
                f"cannot open lot for sleeve={incoming_sleeve.value}"
            )

    def _enforce_sleeve_exclusivity(
        self,
        key: PositionKey,
        sleeve_id: StrategySleeveId | None,
    ) -> None:
        for rec in self._open_records_for_key(key):
            if rec.management == ManagementClass.EXTERNAL_DECLARED:
                raise SleeveAssignmentError(
                    f"symbol {key.symbol} already held as EXTERNAL_DECLARED; cannot open MANAGED lot (I-C6)"
                )
            self._check_sleeve_conflict(key.symbol, rec.sleeve_id, sleeve_id)

    @staticmethod
    def _consume_lot_qty(
        record: _TrackedLot,
        qty_to_close: Decimal,
        filled_at: datetime,
    ) -> Decimal:
        consumed = min(record.open_qty, qty_to_close)
        record.open_qty = record.open_qty - consumed
        if record.open_qty <= Decimal(0):
            record.open_qty = Decimal(0)
            record.closed_at = filled_at
        return qty_to_close - consumed

    @staticmethod
    def _higher_priority_reason(current: ExitReason, incoming: ExitReason) -> ExitReason:
        priority = {
            ExitReason.STOP_BREACH: 0,
            ExitReason.PROTECTIVE_COVERAGE_UNRECOVERABLE: 1,
            ExitReason.HUMAN_FLATTEN: 2,
            ExitReason.THESIS_INVALIDATED_SEVERE: 3,
            ExitReason.CIRCUIT_DEMOTED: 4,
            ExitReason.HORIZON_MATURITY: 5,
            ExitReason.ALPHA_RANK_DECAY: 6,
            ExitReason.PORTFOLIO_REBALANCE_TRIM: 7,
        }
        return incoming if priority[incoming] < priority[current] else current
