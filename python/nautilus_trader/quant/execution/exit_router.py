"""Serialized, PG-journaled `ExitRouter` enforcing LRC-A §3.3 safety invariants."""

from __future__ import annotations

import logging
import threading
from dataclasses import replace
from decimal import Decimal

from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ExitTiming
from quant_kernel.contracts import PositionKey

from nautilus_trader.quant.contracts.control_intent import ExecutionLeaseGuardPort
from nautilus_trader.quant.contracts.control_intent import FenceEpochMismatchError
from nautilus_trader.quant.contracts.ports import TERMINAL_BROKER_ORDER_STATUSES
from nautilus_trader.quant.contracts.ports import BrokerProbeResult
from nautilus_trader.quant.contracts.ports import ExitRouterDeps
from nautilus_trader.quant.contracts.ports import ExitStatus
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import OrderEventView
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.ports import TradingHaltState
from nautilus_trader.quant.contracts.position_book import LivePositionBookPort
from nautilus_trader.quant.contracts.position_book import LotView

from ._exit_router_helpers import compute_sellable_qty
from ._exit_router_helpers import execute_orphan_flatten
from ._exit_router_helpers import has_open_orders_to_cancel
from ._exit_router_helpers import is_broker_stop_stuck
from ._exit_router_helpers import is_next_trading_session_overdue
from ._exit_router_helpers import make_client_order_id
from ._exit_router_helpers import moo_window_flags
from ._exit_router_helpers import non_rth_blocking_sells
from ._exit_router_helpers import query_open_lots
from ._exit_router_helpers import raise_exit_failed_fact
from ._exit_router_helpers import retry_pending_cids_and_non_exit
from ._exit_router_helpers import verify_stop_breach_noop
from ._exit_router_rearm import TrackedCancelBrokerProxy
from ._exit_router_rearm import cancel_order_tracked
from ._exit_router_rearm import is_cancel_owned_by_router
from ._exit_router_transitions import ExitStateMachine
from ._exit_router_transitions import RouterEngineContext
from ._exit_router_transitions import ticket_batch_open_qty
from ._exit_router_types import CancelFollowup
from ._exit_router_types import ExitBrokerAdapter
from ._exit_router_types import OrderCancelStatus
from ._exit_router_types import OrderSubmitStatus
from ._exit_router_types import TicketRuntimeState
from ._exit_router_types import hydrate_ticket_runtime


_log = logging.getLogger(__name__)
_TERMINAL_STATUSES: frozenset[ExitStatus] = frozenset({ExitStatus.FILLED, ExitStatus.NOOP_ALREADY_FLAT, ExitStatus.FAILED_TERMINAL})
_TERMINAL_NONFILL_ORDER_STATUSES: frozenset[str] = frozenset({"canceled", "expired", "rejected", "done_for_day"})
_CANCEL_SLA_SECS = 15.0
_MAX_STUCK_SECS = 60.0
_RECHECK_INTERVAL_SECS = 2.0
_MOO_POLL_SECS = 5.0
_DAY_MARKET_LULD_SECS = 5.0
_NOOP_RECHECK_NS = 15_000_000_000


class ExitRouter:
    """Authoritative exit state machine serialized per `PositionKey`."""

    def __init__(
        self,
        deps: ExitRouterDeps,
        broker: ExitBrokerAdapter,
        lease_guard: ExecutionLeaseGuardPort | None = None,
        book: LivePositionBookPort | None = None,
    ) -> None:
        self._deps = deps
        self._broker = broker
        self._lease_guard = lease_guard
        self._book = book
        self._pinned_fence_epoch: int | None = (
            lease_guard.current_fence_epoch() if lease_guard is not None else None
        )
        self._fenced: bool = False
        self._guard_lock = threading.RLock()
        self._key_locks: dict[PositionKey, threading.RLock] = {}
        self._tickets: dict[str, ExitTicket] = {}
        self._runtime: dict[str, TicketRuntimeState] = {}
        ctx = RouterEngineContext(
            deps=deps, broker=broker, book=book, tickets=self._tickets,
            runtime=self._runtime, fence_check=self._assert_fence_current, guard_lock=self._guard_lock,
        )
        self._sm = ExitStateMachine(ctx)

    def _key_lock(self, key: PositionKey) -> threading.RLock:
        with self._guard_lock:
            lock = self._key_locks.get(key)
            if lock is None:
                lock = threading.RLock()
                self._key_locks[key] = lock
            return lock

    def _assert_fence_current(self) -> None:
        if self._fenced:
            raise FenceEpochMismatchError("ExitRouter self-isolated after BROKER_FENCE_EPOCH advance")
        if self._lease_guard is not None and self._pinned_fence_epoch is not None:
            try:
                self._lease_guard.assert_fence_epoch_current(self._pinned_fence_epoch)
            except FenceEpochMismatchError:
                self._fenced = True
                raise

    def non_terminal_ticket_keys(self, env: Environment) -> tuple[PositionKey, ...]:
        """Return unique `PositionKey`s for all non-terminal persisted tickets in `env`."""
        return tuple(dict.fromkeys(t.position_key for t in self._deps.journal.load_non_terminal(env)))

    def _ensure_runtime(self, ticket: ExitTicket, now_ns: int) -> TicketRuntimeState:
        with self._guard_lock:
            if (rt := self._runtime.get(ticket.ticket_id)) is None:
                rt = hydrate_ticket_runtime(ticket, now_ns)
                self._runtime[ticket.ticket_id] = rt
            return rt

    def has_active_ticket(self, position_key: PositionKey) -> bool:
        """Return True when any non-terminal `ExitTicket` is active on `position_key`."""
        with self._guard_lock:
            return any(t.position_key == position_key and t.status not in _TERMINAL_STATUSES for t in self._tickets.values())

    def has_active_execution_ticket(self, position_key: PositionKey) -> bool:
        """Return True only when an exit order is actively executing (excludes `SCHEDULED_NEXT_OPEN`)."""
        active_exec = (
            ExitStatus.CANCELING_OPEN_ORDERS,
            ExitStatus.SUBMITTED_MOO,
            ExitStatus.SUBMITTED_MARKET,
        )
        with self._guard_lock:
            return any(t.position_key == position_key and t.status in active_exec for t in self._tickets.values())

    def is_cancel_owned_by_router(self, position_key: PositionKey, client_order_id: str) -> bool:
        """Return True if `ExitRouter` owns the cancel of `client_order_id` or active exit phase on `position_key`."""
        with self._guard_lock:
            tickets_snap = tuple(self._tickets.values())
        return is_cancel_owned_by_router(tickets_snap, self._sm._ctx.intentional_cancels, position_key, client_order_id)

    def recorded_fill_proceeds(self, ticket_id: str) -> Decimal | None:
        """Return actual realized fill notional recorded for `ticket_id`, or `None` if unknown."""
        with self._guard_lock:
            rt = self._runtime.get(ticket_id)
        return rt.total_recorded_fill_notional_usd if rt is not None else None

    def ticket(self, ticket_id: str) -> ExitTicket:
        """Return latest state of `ticket_id`."""
        with self._guard_lock:
            cached = self._tickets.get(ticket_id)
        if cached is not None:
            return cached
        raise KeyError(f"unknown exit ticket_id={ticket_id}")

    def _finalize_if_flat(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket | None:
        if probe.broker_qty < Decimal(0):
            return self._sm.fail_unexpected_short(ticket, now)
        if probe.broker_qty == Decimal(0):
            return self._sm.finalize_ticket_terminal(ticket, probe, rt, now)
        open_lots = query_open_lots(self._deps.lots, self._book, ticket.position_key)
        if ticket.lot_ids and ticket_batch_open_qty(open_lots, ticket) <= Decimal(0):
            return self._sm.finalize_ticket_terminal(ticket, probe, rt, now)
        return None

    def _handle_inflight_coalesce(self, prev: ExitTicket, ticket: ExitTicket, rt: TicketRuntimeState, intent: ExitIntent, now: SessionInstant) -> ExitTicket:
        if (probe := self._sm.probe_safe(ticket, rt, now)) is not None:
            if (flat_ticket := self._finalize_if_flat(ticket, probe, rt, now)) is not None:
                return flat_ticket
        if ticket.requested_qty <= prev.requested_qty and ticket.lot_ids == prev.lot_ids:
            if now.is_rth_open or prev.status != ExitStatus.SUBMITTED_MARKET:
                return ticket
        followup = CancelFollowup.SUBMIT_MOO if (intent.timing == ExitTiming.NEXT_OPEN or not now.is_rth_open) else CancelFollowup.SUBMIT_RTH_MARKET
        return self._sm.cancel_inflight_for_coalesce(ticket, rt, now, followup)

    def _active_ticket_for_key(self, key: PositionKey) -> ExitTicket | None:
        with self._guard_lock:
            snap = tuple(self._tickets.values())
        return next((t for t in snap if t.position_key == key and t.status not in _TERMINAL_STATUSES), None)

    @staticmethod
    def _effective_submit_intent(intent: ExitIntent, prev: ExitTicket | None, now: SessionInstant) -> ExitIntent:
        if prev is None and not now.is_rth_open and intent.timing != ExitTiming.NEXT_OPEN:
            return replace(intent, timing=ExitTiming.NEXT_OPEN)
        return intent

    def _try_coalesce_existing(self, prev: ExitTicket | None, ticket: ExitTicket, rt: TicketRuntimeState, intent: ExitIntent, now: SessionInstant) -> ExitTicket | None:
        if prev is None or prev.ticket_id != ticket.ticket_id:
            return None
        if prev.status == ExitStatus.NOOP_BROKER_STOP_WORKING:
            if intent.reason == ExitReason.STOP_BREACH and ticket.requested_qty <= prev.requested_qty and ticket.lot_ids == prev.lot_ids:
                rt.noop_recheck_deadline_ns = rt.noop_recheck_deadline_ns or (prev.updated_at_ns + _NOOP_RECHECK_NS)
                return ticket
            rt.noop_recheck_deadline_ns = None
            return None
        if prev.status in (ExitStatus.SUBMITTED_MARKET, ExitStatus.SUBMITTED_MOO, ExitStatus.CANCELING_OPEN_ORDERS):
            return self._handle_inflight_coalesce(prev, ticket, rt, intent, now)
        return None

    def submit(self, intent: ExitIntent) -> ExitTicket:
        """Submit or coalesce an `ExitIntent` for its `PositionKey` without parallel double-selling."""
        with self._key_lock(intent.position_key):
            now = self._deps.calendar.now_instant()
            prev = self._active_ticket_for_key(intent.position_key)
            ticket = self._deps.journal.open_or_coalesce(self._effective_submit_intent(intent, prev, now))
            with self._guard_lock:
                self._tickets[ticket.ticket_id] = ticket
            rt = self._ensure_runtime(ticket, now.now_ns)
            if (coalesced := self._try_coalesce_existing(prev, ticket, rt, intent, now)) is not None:
                return coalesced
            if intent.timing == ExitTiming.NEXT_OPEN or not now.is_rth_open:
                if ticket.status != ExitStatus.SCHEDULED_NEXT_OPEN:
                    ticket = self._sm.persist(ticket, ExitStatus.SCHEDULED_NEXT_OPEN, now.now_ns)
                return self._advance_scheduled_next_open(ticket, rt, now) if moo_window_flags(now.now_et)[0] else ticket
            return self._step_rth(ticket, rt, now)

    def _recover_single_ticket(self, ticket: ExitTicket, now: SessionInstant) -> ExitTicket:
        with self._key_lock(ticket.position_key):
            with self._guard_lock:
                self._tickets[ticket.ticket_id] = ticket
            rt = self._ensure_runtime(ticket, now.now_ns)
            probe = self._sm.probe_safe(ticket, rt, now)
            if probe is None:
                with self._guard_lock:
                    return self._tickets[ticket.ticket_id]
            if probe.broker_qty < Decimal(0):
                return self._sm.fail_unexpected_short(ticket, now)
            self._sm.hydrate_recovered_fills(ticket, probe, rt)
            if (flat_ticket := self._finalize_if_flat(ticket, probe, rt, now)) is not None:
                return flat_ticket
            if ticket.status == ExitStatus.NOOP_BROKER_STOP_WORKING:
                rt.noop_recheck_deadline_ns = rt.noop_recheck_deadline_ns or (ticket.updated_at_ns + _NOOP_RECHECK_NS)
                self._check_noop_stop_timer(ticket, rt, now)
                with self._guard_lock:
                    return self._tickets[ticket.ticket_id]
            if ticket.status == ExitStatus.SCHEDULED_NEXT_OPEN and is_next_trading_session_overdue(self._deps.calendar, ticket.issued_session, now.trading_session, now_et=now.now_et):
                return self._sm.fail_terminal(ticket, now)
            return self._advance_ticket(ticket, rt, now)

    def recover_on_startup(self, env: Environment) -> tuple[ExitTicket, ...]:
        """Recover non-terminal exit tickets at process startup."""
        now = self._deps.calendar.now_instant()
        return tuple(self._recover_single_ticket(t, now) for t in self._deps.journal.load_non_terminal(env))

    def flatten_orphan_position(self, key: PositionKey, orphan_qty: Decimal, now: SessionInstant) -> bool:
        """Flatten an unowned `ORPHAN` long residual via deterministic CID without forging `position_lots`."""
        if orphan_qty <= Decimal(0):
            return True
        with self._key_lock(key):
            self._assert_fence_current()
            proxy = TrackedCancelBrokerProxy(self._broker, self._sm._ctx.intentional_cancels, fence_check=self._assert_fence_current)
            return execute_orphan_flatten(proxy, self._deps, key, orphan_qty, now)  # type: ignore[arg-type]

    def on_order_event(self, ev: OrderEventView) -> tuple[ExitTicket, ...]:
        """Process broker execution/cancel lifecycle events for active exit tickets."""
        with self._key_lock(ev.position_key):
            ticket = self._find_ticket_for_event(ev)
            if ticket is None:
                return ()
            rt = self._ensure_runtime(ticket, ev.observed_at_ns)
            now = self._deps.calendar.now_instant()
            if ev.status in ("filled", "partially_filled") and ev.filled_qty > Decimal(0):
                self._handle_order_filled(ticket, rt, ev, now)
            elif ev.status in _TERMINAL_NONFILL_ORDER_STATUSES and (
                ev.client_order_id == rt.active_client_order_id
                or ev.client_order_id in rt.pending_cancel_cids
            ):
                self._handle_terminal_nonfill(ticket, rt, ev, now)
            with self._guard_lock:
                after = self._tickets.get(ticket.ticket_id, ticket)
            if after != ticket or after.status in _TERMINAL_STATUSES:
                return (after,)
            return ()

    def _is_ticket_fulfilled(self, ticket: ExitTicket, rt: TicketRuntimeState, broker_qty: Decimal) -> bool:
        if broker_qty <= Decimal(0):
            return True
        if rt.total_recorded_fill_qty <= Decimal(0):
            return False
        return rt.total_recorded_fill_qty >= ticket.requested_qty

    def _sync_inactive_order_fills(self, ticket: ExitTicket, probe: object, rt: TicketRuntimeState) -> None:
        if not rt.active_client_order_id or not isinstance(probe, BrokerProbeResult):
            return
        queried = self._broker.query_order_by_client_id(ticket.position_key, rt.active_client_order_id)
        if queried is not None and queried.filled_qty > Decimal(0):
            self._sm.record_fill_event(ticket, rt, queried, probe.last_or_bid_price)

    def _rearm_and_schedule_if_non_rth(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant) -> None:
        from nautilus_trader.quant.execution._exit_router_rearm import commit_rearm_followup

        commit_rearm_followup(self._sm, ticket, probe, rt, now)

    def _dispatch_terminal_nonfill_followup(self, ticket: ExitTicket, rt: TicketRuntimeState, probe: BrokerProbeResult, now: SessionInstant) -> None:
        if rt.cancel_followup is CancelFollowup.REARM_GTC_STOP:
            if blocking := non_rth_blocking_sells(probe.open_orders, rt.active_client_order_id, rt.pending_cancel_cids, rt.defective_stop_cancel_cids):
                rt.pending_cancel_cids = tuple(dict.fromkeys(o.client_order_id for o in blocking))
                self._sm.persist(ticket, ticket.status, now.now_ns)
                return
            self._rearm_and_schedule_if_non_rth(ticket, probe, rt, now)
        elif not has_open_orders_to_cancel(ticket, rt.pending_cancel_cids, probe.open_orders):
            if rt.cancel_followup is CancelFollowup.SUBMIT_MOO:
                self._complete_canceling_for_moo(ticket, rt, probe, now)
            elif now.is_rth_open and probe.halt_state == TradingHaltState.TRADING_NORMAL:
                self._sm.submit_rth_market(ticket, probe, rt, now)
            else:
                self._rearm_and_schedule_if_non_rth(ticket, probe, rt, now)

    def _handle_terminal_nonfill(self, ticket: ExitTicket, rt: TicketRuntimeState, ev: OrderEventView, now: SessionInstant) -> None:
        if (probe := self._sm.probe_safe(ticket, rt, now)) is None:
            return
        if ev.filled_qty > Decimal(0):
            self._sm.record_fill_event(ticket, rt, ev, probe.last_or_bid_price)
        if self._finalize_if_flat(ticket, probe, rt, now) is not None:
            return
        if self._is_ticket_fulfilled(ticket, rt, probe.broker_qty):
            self._sm.finalize_ticket_terminal(ticket, probe, rt, now)
            return
        self._dispatch_terminal_nonfill_followup(ticket, rt, probe, now)

    def _clock_advance_one(self, t: ExitTicket, now: SessionInstant) -> ExitTicket | None:
        with self._key_lock(t.position_key):
            with self._guard_lock:
                current = self._tickets[t.ticket_id]
            rt = self._ensure_runtime(current, now.now_ns)
            if current.status == ExitStatus.NOOP_BROKER_STOP_WORKING:
                self._check_noop_stop_timer(current, rt, now)
                with self._guard_lock:
                    after = self._tickets[t.ticket_id]
                return after if after != current else None
            if current.status in _TERMINAL_STATUSES:
                return None
            self._advance_ticket(current, rt, now)
            with self._guard_lock:
                after = self._tickets[t.ticket_id]
            return after if (after != current or after.status in _TERMINAL_STATUSES) else None

    def on_clock(self, now: SessionInstant) -> tuple[ExitTicket, ...]:
        """Advance all active exit tickets and 15s stop-working rechecks; abort immediately on fence mismatch."""
        if self._fenced:
            return ()
        updated: list[ExitTicket] = []
        with self._guard_lock:
            tickets_snap = tuple(self._tickets.values())
        for t in tickets_snap:
            try:
                if (after := self._clock_advance_one(t, now)) is not None:
                    updated.append(after)
            except FenceEpochMismatchError:
                self._fenced = True
                _log.critical("ExitRouter.on_clock aborted on BROKER_FENCE_EPOCH mismatch; self-isolated")
                break
            except Exception:
                _log.exception("ExitRouter.on_clock isolated failure for ticket_id=%s (%s)", t.ticket_id, t.position_key.symbol)
        return tuple(updated)

    def _find_ticket_for_event(self, ev: OrderEventView) -> ExitTicket | None:
        with self._guard_lock:
            tickets_snap = tuple(self._tickets.values())
            rt_snap = dict(self._runtime)
        for ticket in tickets_snap:
            if ticket.position_key != ev.position_key or ticket.status in _TERMINAL_STATUSES:
                continue
            rt = rt_snap.get(ticket.ticket_id)
            pending = rt.pending_cancel_cids if rt is not None else ()
            if ev.client_order_id in ticket.broker_client_order_ids or ev.client_order_id in pending:
                return ticket
        return None

    def _handle_order_filled(self, ticket: ExitTicket, rt: TicketRuntimeState, ev: OrderEventView, now: SessionInstant) -> None:
        probe = self._sm.probe_safe(ticket, rt, now)
        if probe is None:
            return
        self._sm.record_fill_event(ticket, rt, ev, probe.last_or_bid_price)
        if self._is_ticket_fulfilled(ticket, rt, probe.broker_qty):
            self._sm.finalize_filled_with_ix3(ticket, probe, rt, now, Decimal(0))
            return
        if ev.status == "partially_filled":
            if ev.client_order_id == rt.active_client_order_id and not any(o.client_order_id == rt.active_client_order_id for o in probe.open_orders):
                self._sm.rearm_gtc_stop(ticket, probe, rt, now)
            return
        if ev.client_order_id == rt.active_client_order_id:
            self._sm.rearm_gtc_stop(ticket, probe, rt, now)

    def _advance_ticket(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        if ticket.status == ExitStatus.SCHEDULED_NEXT_OPEN:
            return self._advance_scheduled_next_open(ticket, rt, now)
        if ticket.status == ExitStatus.SUBMITTED_MOO:
            return self._advance_submitted_moo(ticket, rt, now)
        if ticket.status == ExitStatus.CANCELING_OPEN_ORDERS:
            return self._advance_canceling(ticket, rt, now)
        if ticket.status == ExitStatus.SUBMITTED_MARKET:
            return self._advance_submitted_market(ticket, rt, now)
        if ticket.status == ExitStatus.REARMED_AFTER_FAILURE:
            return self._advance_rearmed(ticket, rt, now)
        return ticket

    def _advance_moo_after_probe(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        if (flat_ticket := self._finalize_if_flat(ticket, probe, rt, now)) is not None:
            return flat_ticket
        if probe.halt_state == TradingHaltState.HALTED_OR_PAUSED:
            return ticket
        remaining, _ = self._sm.cancel_non_exit_orders(probe, ticket, rt)
        if remaining > 0:
            rt.cancel_followup = CancelFollowup.SUBMIT_MOO
            rt.phase_started_ns = rt.last_action_ns = now.now_ns
            return self._sm.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns)
        eff_probe = probe
        if rt.last_cancel_saw_already_terminal:
            fresh, early = self._sm.reprobe_after_terminal_cancel(ticket, rt, now)
            if fresh is None:
                return early if early is not None else ticket
            eff_probe = fresh
        return self._submit_moo(ticket, eff_probe, rt, now)

    def _advance_scheduled_next_open(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        if is_next_trading_session_overdue(self._deps.calendar, ticket.issued_session, now.trading_session, now_et=now.now_et):
            return self._sm.fail_terminal(ticket, now)
        if now.is_rth_open:
            if self._deps.calendar.halt_state(ticket.position_key.symbol) == TradingHaltState.HALTED_OR_PAUSED:
                return ticket
            return self._step_rth(ticket, rt, now)
        if not moo_window_flags(now.now_et)[0]:
            return ticket
        probe = self._sm.probe_safe(ticket, rt, now)
        return ticket if probe is None else self._advance_moo_after_probe(ticket, probe, rt, now)

    def _handle_zero_sellable_moo(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant, open_lots: tuple[LotView, ...]) -> ExitTicket:
        if rt.total_recorded_fill_qty > Decimal(0) and self._is_ticket_fulfilled(ticket, rt, probe.broker_qty):
            return self._sm.finalize_ticket_terminal(ticket, probe, rt, now)
        has_blocking = probe.broker_qty > Decimal(0) and any(
            o.side == "sell" and o.remaining_qty > Decimal(0) and str(o.status).strip().lower() not in TERMINAL_BROKER_ORDER_STATUSES
            for o in probe.open_orders
        )
        if ticket_batch_open_qty(open_lots, ticket) <= Decimal(0) or not has_blocking:
            return self._sm.finalize_ticket_terminal(ticket, probe, rt, now)
        self._sm.cancel_non_exit_orders(probe, ticket, rt)
        rt.cancel_followup = CancelFollowup.SUBMIT_MOO
        rt.phase_started_ns = rt.last_action_ns = now.now_ns
        return self._sm.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns)

    def _submit_moo(self, ticket: ExitTicket, probe: object, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        if not isinstance(probe, BrokerProbeResult):
            return ticket
        open_lots = query_open_lots(self._deps.lots, self._book, ticket.position_key)
        target_qty = compute_sellable_qty(ticket, probe, open_lots, recorded_fill_qty=rt.total_recorded_fill_qty)
        if target_qty <= Decimal(0):
            return self._handle_zero_sellable_moo(ticket, probe, rt, now, open_lots)
        self._assert_fence_current()
        attempt = ticket.attempt + 1
        cid = make_client_order_id(ticket.ticket_id, attempt)
        res = self._broker.submit_moo_sell(ticket.position_key, target_qty, cid)
        if res.status == OrderSubmitStatus.ACCEPTED:
            rt.active_client_order_id = cid
            rt.phase_started_ns = rt.last_action_ns = now.now_ns
            return self._sm.persist(ticket, ExitStatus.SUBMITTED_MOO, now.now_ns, attempt=attempt, new_cid=cid)
        bumped = self._sm.persist(ticket, ticket.status, now.now_ns, attempt=attempt)
        rt.cancel_followup = CancelFollowup.REARM_GTC_STOP
        return self._sm.rearm_gtc_stop(bumped, probe, rt, now)

    def _advance_submitted_moo(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        _, in_post_open, past_0931, _ = moo_window_flags(now.now_et)
        poll_interval = _RECHECK_INTERVAL_SECS if (rt.too_late_to_cancel or past_0931) else _MOO_POLL_SECS
        if not (in_post_open or past_0931) or (now.now_ns - rt.last_action_ns) / 1e9 < poll_interval:
            return ticket
        rt.last_action_ns = now.now_ns
        if (probe := self._sm.probe_safe(ticket, rt, now)) is None:
            return ticket
        if (flat_ticket := self._finalize_if_flat(ticket, probe, rt, now)) is not None:
            return flat_ticket
        return self._reconcile_open_moo_probe(ticket, probe, rt, now)

    def _handle_missing_moo_order(self, ticket: ExitTicket, probe: object, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        if not isinstance(probe, BrokerProbeResult):
            return ticket
        self._sync_inactive_order_fills(ticket, probe, rt)
        if self._is_ticket_fulfilled(ticket, rt, probe.broker_qty):
            return self._sm.finalize_filled_with_ix3(ticket, probe, rt, now, Decimal(0))
        if probe.halt_state == TradingHaltState.TRADING_NORMAL and now.is_rth_open:
            return self._sm.submit_rth_market(ticket, probe, rt, now)
        return self._sm.rearm_gtc_stop(ticket, probe, rt, now)

    def _reconcile_open_moo_probe(self, ticket: ExitTicket, probe: object, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        if not isinstance(probe, BrokerProbeResult):
            return ticket
        _, _, past_0931, past_0935 = moo_window_flags(now.now_et)
        if not any(o.client_order_id == rt.active_client_order_id for o in probe.open_orders):
            return self._handle_missing_moo_order(ticket, probe, rt, now)
        if past_0935 and not rt.moo_late_alert_sent:
            rt.moo_late_alert_sent = True
            raise_exit_failed_fact(self._deps, ticket.position_key, now.trading_session, now.now_ns)
        if past_0931 and not rt.too_late_to_cancel:
            return self._cancel_stalled_moo(ticket, probe, rt, now)
        return ticket

    def _finalize_terminal_moo_cancel(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant, probe: object) -> ExitTicket:
        if not isinstance(probe, BrokerProbeResult):
            return ticket
        self._sync_inactive_order_fills(ticket, probe, rt)
        if self._is_ticket_fulfilled(ticket, rt, probe.broker_qty):
            return self._sm.finalize_filled_with_ix3(ticket, probe, rt, now, Decimal(0))
        if probe.halt_state == TradingHaltState.TRADING_NORMAL and now.is_rth_open:
            return self._step_rth(ticket, rt, now)
        return self._sm.rearm_gtc_stop(ticket, probe, rt, now)

    def _reprobe_on_terminal_cancel(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant) -> tuple[BrokerProbeResult | None, ExitTicket | None]:
        if not rt.last_cancel_saw_already_terminal:
            return probe, None
        return self._sm.reprobe_after_terminal_cancel(ticket, rt, now)

    def _finalize_or_reprobe_moo_ack(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant, ack_pair: tuple[BrokerProbeResult, OrderCancelStatus, str]) -> ExitTicket:
        probe, ack_status, moo_cid = ack_pair
        if ack_status == OrderCancelStatus.TOO_LATE_TO_CANCEL:
            rt.too_late_to_cancel = True
            return ticket
        if ack_status == OrderCancelStatus.ACCEPTED:
            rt.pending_cancel_cids = (moo_cid,)
            rth_ok = probe.halt_state == TradingHaltState.TRADING_NORMAL and now.is_rth_open
            rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET if rth_ok else CancelFollowup.REARM_GTC_STOP
            rt.phase_started_ns = rt.last_action_ns = now.now_ns
            return self._sm.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns)
        if ack_status == OrderCancelStatus.ALREADY_TERMINAL:
            fresh, early = self._sm.reprobe_after_terminal_cancel(ticket, rt, now)
            return self._finalize_terminal_moo_cancel(ticket, rt, now, fresh) if fresh is not None else (early or ticket)
        return ticket

    def _apply_moo_cancel_ack(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant, probe: object) -> ExitTicket:
        if not isinstance(probe, BrokerProbeResult):
            return ticket
        moo_order = next((o for o in probe.open_orders if o.client_order_id == rt.active_client_order_id), None)
        if moo_order is None:
            return ticket
        ack = cancel_order_tracked(self._sm._ctx, ticket.position_key, moo_order.venue_order_id, moo_order.client_order_id)
        return self._finalize_or_reprobe_moo_ack(ticket, rt, now, (probe, ack.status, moo_order.client_order_id))

    def _cancel_stalled_moo(self, ticket: ExitTicket, probe: object, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        return self._apply_moo_cancel_ack(ticket, rt, now, probe)

    def _submit_rth_if_clear(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        if self._sm.cancel_non_exit_orders(probe, ticket, rt)[0] == 0:
            eff_probe, early = self._reprobe_on_terminal_cancel(ticket, probe, rt, now)
            if eff_probe is None:
                return early or ticket
            rt.naked_started_ns = rt.naked_started_ns or now.now_ns
            return self._sm.submit_rth_market(ticket, eff_probe, rt, now)
        rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
        rt.phase_started_ns = rt.last_action_ns = now.now_ns
        return self._sm.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns)

    def _step_rth(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        probe = self._sm.probe_safe(ticket, rt, now)
        if probe is None:
            return ticket
        if (flat_ticket := self._finalize_if_flat(ticket, probe, rt, now)) is not None:
            return flat_ticket
        open_lots = query_open_lots(self._deps.lots, self._book, ticket.position_key)
        if not rt.noop_force_market and verify_stop_breach_noop(probe, ticket, open_lots):
            rt.noop_recheck_deadline_ns = rt.noop_recheck_deadline_ns or (now.now_ns + _NOOP_RECHECK_NS)
            return self._sm.persist(ticket, ExitStatus.NOOP_BROKER_STOP_WORKING, now.now_ns)
        if probe.halt_state == TradingHaltState.HALTED_OR_PAUSED:
            return self._sm.rearm_gtc_stop(ticket, probe, rt, now)
        return self._submit_rth_if_clear(ticket, probe, rt, now)

    def _complete_canceling_for_moo(self, ticket: ExitTicket, rt: TicketRuntimeState, probe: BrokerProbeResult, now: SessionInstant) -> ExitTicket:
        rt.pending_cancel_cids = ()
        rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
        in_moo, _, _, _ = moo_window_flags(now.now_et)
        if in_moo and probe.halt_state != TradingHaltState.HALTED_OR_PAUSED:
            return self._submit_moo(ticket, probe, rt, now)
        if now.is_rth_open and probe.halt_state == TradingHaltState.TRADING_NORMAL:
            return self._sm.submit_rth_market(ticket, probe, rt, now)
        return self._sm.rearm_gtc_stop(ticket, probe, rt, now)

    def _finish_canceling_when_clear(self, ticket: ExitTicket, rt: TicketRuntimeState, probe: BrokerProbeResult, now: SessionInstant) -> ExitTicket:
        if rt.cancel_followup is CancelFollowup.SUBMIT_MOO:
            return self._complete_canceling_for_moo(ticket, rt, probe, now)
        return self._sm.complete_canceling_to_rth(ticket, rt, probe, now, (self._sync_inactive_order_fills, self._is_ticket_fulfilled))

    def _retry_canceling_if_sla(self, ticket: ExitTicket, rt: TicketRuntimeState, probe: BrokerProbeResult, elapsed: float, now: SessionInstant) -> None:
        if elapsed >= _CANCEL_SLA_SECS and ((now.now_ns - rt.last_action_ns) / 1e9) >= _RECHECK_INTERVAL_SECS:
            rt.last_action_ns = now.now_ns
            retry_pending_cids_and_non_exit(self._sm, self._broker, ticket, rt, probe)

    def _advance_canceling(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        elapsed = (now.now_ns - rt.phase_started_ns) / 1e9
        if (probe := self._sm.probe_safe(ticket, rt, now)) is None:
            return ticket
        if (flat_ticket := self._finalize_if_flat(ticket, probe, rt, now)) is not None:
            return flat_ticket
        if elapsed > _MAX_STUCK_SECS:
            return self._sm.fail_terminal(ticket, now)
        if rt.cancel_followup is CancelFollowup.REARM_GTC_STOP:
            return self._sm.advance_canceling_for_rearm(ticket, rt, probe, now, (self._sync_inactive_order_fills, self._is_ticket_fulfilled))
        if (naked := self._sm.track_and_enforce_naked_window(ticket, probe, rt, now)) is not None:
            return naked
        if not now.is_rth_open and not moo_window_flags(now.now_et)[0]:
            return self._sm.handle_non_rth_canceling(ticket, rt, probe, now)
        if not has_open_orders_to_cancel(ticket, rt.pending_cancel_cids, probe.open_orders):
            return self._finish_canceling_when_clear(ticket, rt, probe, now)
        self._retry_canceling_if_sla(ticket, rt, probe, elapsed, now)
        return ticket

    def _cancel_or_reprobe_active_market(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant) -> tuple[BrokerProbeResult | None, ExitTicket | None]:
        active = next((o for o in probe.open_orders if o.client_order_id == rt.active_client_order_id), None)
        if active is None:
            return probe, None
        ack = cancel_order_tracked(self._sm._ctx, ticket.position_key, active.venue_order_id, active.client_order_id)
        if ack.status != OrderCancelStatus.ALREADY_TERMINAL:
            rt.cancel_followup, rt.pending_cancel_cids = CancelFollowup.REARM_GTC_STOP, (active.client_order_id,)
            rt.phase_started_ns = rt.last_action_ns = now.now_ns
            return None, self._sm.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns)
        return self._sm.reprobe_after_terminal_cancel(ticket, rt, now)

    def _advance_submitted_market(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        if (probe := self._sm.probe_safe(ticket, rt, now)) is None:
            return ticket
        if (flat_ticket := self._finalize_if_flat(ticket, probe, rt, now)) is not None:
            return flat_ticket
        if (naked := self._sm.track_and_enforce_naked_window(ticket, probe, rt, now)) is not None:
            return naked
        if (now.now_ns - rt.phase_started_ns) / 1e9 < _DAY_MARKET_LULD_SECS:
            return ticket
        eff_probe, early = self._cancel_or_reprobe_active_market(ticket, probe, rt, now)
        if eff_probe is None:
            return early or ticket
        self._sync_inactive_order_fills(ticket, eff_probe, rt)
        if self._is_ticket_fulfilled(ticket, rt, eff_probe.broker_qty):
            return self._sm.finalize_filled_with_ix3(ticket, eff_probe, rt, now, Decimal(0))
        rt.cancel_followup = CancelFollowup.REARM_GTC_STOP
        return self._sm.rearm_gtc_stop(ticket, eff_probe, rt, now)

    def _advance_rearmed(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        if not now.is_rth_open:
            return ticket
        if self._deps.calendar.halt_state(ticket.position_key.symbol) == TradingHaltState.HALTED_OR_PAUSED:
            return ticket
        if (now.now_ns - rt.last_action_ns) / 1e9 < _MOO_POLL_SECS:
            return ticket
        return self._step_rth(ticket, rt, now)

    def _check_noop_stop_timer(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> None:
        if rt.noop_recheck_deadline_ns is None or now.now_ns < rt.noop_recheck_deadline_ns:
            return
        if (probe := self._sm.probe_safe(ticket, rt, now)) is None:
            rt.noop_recheck_deadline_ns = now.now_ns + _NOOP_RECHECK_NS
            return
        if self._finalize_if_flat(ticket, probe, rt, now) is not None:
            rt.noop_recheck_deadline_ns = None
            return
        open_lots = query_open_lots(self._deps.lots, self._book, ticket.position_key)
        if now.is_rth_open and probe.halt_state != TradingHaltState.HALTED_OR_PAUSED and is_broker_stop_stuck(probe, ticket, open_lots):
            rt.noop_recheck_deadline_ns = None
            rt.noop_force_market = True
            self._step_rth(ticket, rt, now)
            return
        if not verify_stop_breach_noop(probe, ticket, open_lots) and now.is_rth_open:
            rt.noop_recheck_deadline_ns = None
            self._step_rth(ticket, rt, now)
        else:
            rt.noop_recheck_deadline_ns = now.now_ns + _NOOP_RECHECK_NS
