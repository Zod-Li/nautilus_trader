"""State-transition helpers for `ExitRouter` (`MOO`, `RTH`, `422` clamp, and `I-X3`)."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Callable

from nautilus_trader.quant.contracts.ports import TERMINAL_BROKER_ORDER_STATUSES
from nautilus_trader.quant.contracts.ports import BrokerProbeResult
from nautilus_trader.quant.contracts.ports import ExitFillView
from nautilus_trader.quant.contracts.ports import ExitRouterDeps
from nautilus_trader.quant.contracts.ports import ExitStatus
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import OrderEventView
from nautilus_trader.quant.contracts.ports import ProbeUnavailable
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.ports import TradingHaltState
from nautilus_trader.quant.contracts.position_book import LivePositionBookPort
from nautilus_trader.quant.contracts.position_book import LotView

from ._exit_router_helpers import OpenLotsQueryable
from ._exit_router_helpers import compute_emergency_floor_stop
from ._exit_router_helpers import compute_sellable_qty
from ._exit_router_helpers import evaluate_hard_stop_coverage
from ._exit_router_helpers import make_client_order_id
from ._exit_router_helpers import moo_window_flags
from ._exit_router_helpers import non_rth_blocking_sells
from ._exit_router_helpers import query_open_lots
from ._exit_router_helpers import raise_exit_failed_fact
from ._exit_router_helpers import raise_reconciliation_mismatch_fact
from ._exit_router_helpers import raise_unexpected_short_fact
from ._exit_router_helpers import refresh_open_lots_after_fill
from ._exit_router_helpers import resolve_exit_fill_price
from ._exit_router_helpers import surviving_lot_stop_target
from ._exit_router_helpers import verify_stop_breach_noop
from ._exit_router_rearm import IntentionalCancelRegistry
from ._exit_router_rearm import cancel_order_tracked
from ._exit_router_rearm import commit_rearm_followup
from ._exit_router_rearm import effective_coverage_stop_px
from ._exit_router_rearm import evaluate_naked_window
from ._exit_router_rearm import merge_pending_cancel_cids
from ._exit_router_rearm import resolve_rearm_qty_and_stop
from ._exit_router_rearm import submit_uncovered_or_cancel_defective
from ._exit_router_types import CancelFollowup
from ._exit_router_types import ExitBrokerAdapter
from ._exit_router_types import OrderCancelStatus
from ._exit_router_types import OrderSubmitResult
from ._exit_router_types import OrderSubmitStatus
from ._exit_router_types import TicketRuntimeState
from ._exit_router_types import snapshot_ticket_runtime


_MAX_STUCK_SECS = 60.0
_NOOP_RECHECK_NS = 15_000_000_000
_MAX_REARM_ATTEMPTS = 3


@dataclass(frozen=True, slots=True)
class RouterEngineContext:
    """Shared state and collaborators bound into `ExitStateMachine`."""

    deps: ExitRouterDeps
    broker: ExitBrokerAdapter
    book: LivePositionBookPort | None
    tickets: dict[str, ExitTicket]
    runtime: dict[str, TicketRuntimeState]
    fence_check: Callable[[], None]
    intentional_cancels: IntentionalCancelRegistry = field(default_factory=IntentionalCancelRegistry)
    guard_lock: threading.RLock = field(default_factory=threading.RLock)


def ticket_batch_open_qty(open_lots: tuple[LotView, ...], ticket: ExitTicket) -> Decimal:
    """Return total open lot qty belonging to `ticket.lot_ids` (or `requested_qty` when untargeted)."""
    if not ticket.lot_ids:
        return ticket.requested_qty
    return sum((lv.open_qty for lv in open_lots if lv.lot in ticket.lot_ids), Decimal(0))


class ExitStateMachine:
    """Stateless transition routines operating on `RouterEngineContext` (`<= 5` params)."""

    def __init__(self, ctx: RouterEngineContext) -> None:
        self._ctx = ctx

    def persist(
        self,
        ticket: ExitTicket,
        new_status: ExitStatus,
        now_ns: int,
        *,
        attempt: int | None = None,
        new_cid: str | None = None,
    ) -> ExitTicket:
        """Persist and cache a state transition for `ticket`."""
        cids = (
            ticket.broker_client_order_ids + (new_cid,)
            if new_cid is not None
            else ticket.broker_client_order_ids
        )
        rt = self._ctx.runtime.get(ticket.ticket_id)
        updated = replace(
            ticket, status=new_status, attempt=attempt if attempt is not None else ticket.attempt,
            broker_client_order_ids=cids, updated_at_ns=now_ns,
            **snapshot_ticket_runtime(rt, ticket),  # type: ignore[arg-type]
        )
        saved = self._ctx.deps.journal.append_transition(updated)
        with self._ctx.guard_lock:
            self._ctx.tickets[saved.ticket_id] = saved
        return saved

    def fail_terminal(self, ticket: ExitTicket, now: SessionInstant) -> ExitTicket:
        """Transition ticket to `FAILED_TERMINAL` and raise `EXIT_EXECUTION_FAILED`."""
        saved = self.persist(ticket, ExitStatus.FAILED_TERMINAL, now.now_ns)
        raise_exit_failed_fact(self._ctx.deps, ticket.position_key, now.trading_session, now.now_ns)
        return saved

    def fail_unexpected_short(self, ticket: ExitTicket, now: SessionInstant) -> ExitTicket:
        """Fail closed on negative broker qty: raise `EXIT_EXECUTION_FAILED(NEGATIVE_BROKER_POSITION)` + terminal."""
        raise_unexpected_short_fact(self._ctx.deps, ticket.position_key, now.trading_session, now.now_ns)
        return self.persist(ticket, ExitStatus.FAILED_TERMINAL, now.now_ns)

    def probe_safe(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> BrokerProbeResult | None:
        """Probe broker truth; escalate to `FAILED_TERMINAL` if unavailable > 60s."""
        try:
            probe = self._ctx.deps.probe.probe(ticket.position_key)
            rt.probe_error_started_ns = None
            return probe
        except ProbeUnavailable:
            if rt.probe_error_started_ns is None:
                rt.probe_error_started_ns = now.now_ns
            elif (now.now_ns - rt.probe_error_started_ns) / 1e9 > _MAX_STUCK_SECS:
                self.fail_terminal(ticket, now)
            return None

    def reprobe_after_terminal_cancel(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant) -> tuple[BrokerProbeResult | None, ExitTicket | None]:
        """Re-probe after `ALREADY_TERMINAL` cancel ack; fail/finalize early if unavailable, short, or flat."""
        fresh = self.probe_safe(ticket, rt, now)
        if fresh is None:
            return None, ticket
        if fresh.broker_qty < Decimal(0):
            return None, self.fail_unexpected_short(ticket, now)
        if fresh.broker_qty == Decimal(0):
            return None, self.finalize_ticket_terminal(ticket, fresh, rt, now)
        open_lots = query_open_lots(self._ctx.deps.lots, self._ctx.book, ticket.position_key)
        if ticket.lot_ids and ticket_batch_open_qty(open_lots, ticket) <= Decimal(0):
            return None, self.finalize_ticket_terminal(ticket, fresh, rt, now)
        return fresh, None

    def cancel_non_exit_orders(self, probe: BrokerProbeResult, ticket: ExitTicket, rt: TicketRuntimeState) -> tuple[int, bool]:
        """Cancel all open conflicting orders on `ticket.position_key` unless `ticket.lot_ids` is already flat."""
        rt.last_cancel_saw_already_terminal = False
        open_lots = query_open_lots(self._ctx.deps.lots, self._ctx.book, ticket.position_key)
        if ticket.lot_ids and ticket_batch_open_qty(open_lots, ticket) <= Decimal(0):
            return 0, False
        targets = [o for o in probe.open_orders if o.remaining_qty > Decimal(0) and str(o.status).strip().lower() not in TERMINAL_BROKER_ORDER_STATUSES]
        remaining, too_late = 0, False
        for order in targets:
            ack = cancel_order_tracked(self._ctx, ticket.position_key, order.venue_order_id, order.client_order_id)
            if ack.status == OrderCancelStatus.TOO_LATE_TO_CANCEL:
                too_late, remaining = True, remaining + 1
            elif ack.status == OrderCancelStatus.ALREADY_TERMINAL:
                rt.last_cancel_saw_already_terminal = True
            else:
                remaining += 1
        rt.pending_cancel_cids = tuple(o.client_order_id for o in targets)
        return remaining, too_late

    def _hydrate_one_cid(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, state: tuple[tuple[LotView, ...], Decimal], cid: str) -> tuple[tuple[LotView, ...], Decimal]:
        open_lots, budget = state
        queried = self._ctx.broker.query_order_by_client_id(ticket.position_key, cid)
        if queried is None or queried.filled_qty <= Decimal(0):
            return open_lots, budget
        fill_px = resolve_exit_fill_price(queried.filled_avg_price, probe.last_or_bid_price, open_lots, ticket)
        apply_qty = min(queried.filled_qty, budget)
        if apply_qty > Decimal(0):
            obs_ns = queried.observed_at_ns if queried.observed_at_ns > 0 else self._ctx.deps.calendar.now_instant().now_ns
            self._record_fifo_exit_fill(ticket, open_lots, apply_qty, fill_px, datetime.fromtimestamp(obs_ns / 1e9, tz=UTC))
            budget -= apply_qty
            open_lots = refresh_open_lots_after_fill(self._ctx.deps.lots, self._ctx.book, open_lots, ticket, apply_qty)
        rt.recorded_fills_by_cid[cid] = queried.filled_qty
        rt.total_recorded_fill_qty += queried.filled_qty
        rt.total_recorded_fill_notional_usd += queried.filled_qty * fill_px
        return open_lots, budget

    def hydrate_recovered_fills(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState) -> None:
        """Reconstruct `recorded_fills_by_cid` on startup without double-deducting already-recorded lots."""
        open_lots = query_open_lots(self._ctx.deps.lots, self._ctx.book, ticket.position_key)
        budget = max(Decimal(0), sum((lv.open_qty for lv in open_lots), Decimal(0)) - max(Decimal(0), probe.broker_qty))
        for cid in dict.fromkeys(ticket.broker_client_order_ids):
            if cid not in rt.recorded_fills_by_cid:
                open_lots, budget = self._hydrate_one_cid(ticket, probe, rt, (open_lots, budget), cid)

    def _record_fifo_exit_fill(
        self,
        ticket: ExitTicket,
        open_lots: tuple[LotView, ...],
        qty: Decimal,
        fill_price: Decimal,
        filled_at: datetime,
    ) -> None:
        if qty <= Decimal(0) or not ticket.lot_ids:
            return
        matching = [lv for lv in open_lots if lv.lot in ticket.lot_ids and lv.open_qty > Decimal(0)]
        if not matching:
            return
        total_avail = sum((lv.open_qty for lv in matching), Decimal(0))
        rem = min(qty, total_avail)
        for lv in matching:
            if rem <= Decimal(0):
                break
            take = min(rem, lv.open_qty)
            self._ctx.deps.lots.record_exit_fill(
                ExitFillView(
                    lot=lv.lot,
                    filled_qty=take,
                    fill_price=fill_price,
                    filled_at=filled_at,
                )
            )
            rem -= take

    def _apply_lot_fill_delta(
        self,
        ticket: ExitTicket,
        open_lots: tuple[LotView, ...],
        delta: Decimal,
        ev: OrderEventView,
        fallback_price: Decimal | None,
    ) -> None:
        if delta <= Decimal(0) or not ticket.lot_ids:
            return
        obs_ns = ev.observed_at_ns if ev.observed_at_ns > 0 else self._ctx.deps.calendar.now_instant().now_ns
        fill_px = resolve_exit_fill_price(ev.filled_avg_price, fallback_price, open_lots, ticket)
        self._record_fifo_exit_fill(
            ticket,
            open_lots,
            delta,
            fill_px,
            datetime.fromtimestamp(obs_ns / 1e9, tz=UTC),
        )

    def _resolve_rearm_qty_and_stop(
        self,
        ticket: ExitTicket,
        probe: BrokerProbeResult,
    ) -> tuple[Decimal, Decimal, Decimal] | None:
        return resolve_rearm_qty_and_stop(self, ticket, probe)

    def rearm_gtc_stop(
        self,
        ticket: ExitTicket,
        probe: BrokerProbeResult,
        rt: TicketRuntimeState,
        now: SessionInstant,
    ) -> ExitTicket:
        """Re-arm GTC stop (`<= 10s`), canceling defective low stops instead of stacking duplicate qty."""
        self._ctx.fence_check()
        resolved = self._resolve_rearm_qty_and_stop(ticket, probe)
        if resolved is None:
            return self.fail_terminal(ticket, now)
        qty, coverage_stop_px, rearm_stop_px = resolved
        if qty <= Decimal(0):
            return self.finalize_ticket_terminal(ticket, probe, rt, now)
        eff_cov_px = effective_coverage_stop_px(rt, coverage_stop_px, probe.last_or_bid_price)
        if evaluate_hard_stop_coverage(probe.open_orders, qty, eff_cov_px):
            rt.active_stop_floor = eff_cov_px
            rt.naked_started_ns = None
            rt.phase_started_ns = rt.last_action_ns = now.now_ns
            return self.persist(ticket, ExitStatus.REARMED_AFTER_FAILURE, now.now_ns)
        ok, latest, new_cid = submit_uncovered_or_cancel_defective(
            self, (ticket, rt), (probe, now), (qty, eff_cov_px, rearm_stop_px),
        )
        if not ok:
            return latest if latest is not None else ticket
        rt.active_stop_floor = effective_coverage_stop_px(rt, coverage_stop_px, probe.last_or_bid_price)
        rt.naked_started_ns = None
        rt.phase_started_ns = rt.last_action_ns = now.now_ns
        eff_t = latest if latest is not None else ticket
        return self.persist(eff_t, ExitStatus.REARMED_AFTER_FAILURE, now.now_ns, attempt=eff_t.attempt, new_cid=new_cid)

    def _submit_stop_with_422_clamp(
        self,
        ticket: ExitTicket,
        rt: TicketRuntimeState,
        last_or_bid: Decimal | None,
        qty: Decimal,
        stop_px: Decimal,
    ) -> OrderSubmitResult:
        attempt = ticket.attempt + 1
        cid = make_client_order_id(ticket.ticket_id, attempt)
        res = self._ctx.broker.submit_gtc_stop_sell(ticket.position_key, qty, stop_px, cid)
        clamped_px: Decimal | None = None
        if res.status == OrderSubmitStatus.REJECTED_STOP_ABOVE_MARKET:
            floor_stop = compute_emergency_floor_stop(
                stop_px,
                last_or_bid,
                attempt=rt.rearm_attempts + 1,
            )
            attempt += 1
            cid = make_client_order_id(ticket.ticket_id, attempt)
            res = self._ctx.broker.submit_gtc_stop_sell(
                ticket.position_key, qty, floor_stop, cid
            )
            clamped_px = floor_stop
        bumped = replace(ticket, attempt=attempt)
        with self._ctx.guard_lock:
            self._ctx.tickets[ticket.ticket_id] = bumped
        if res.status == OrderSubmitStatus.ACCEPTED:
            rt.active_client_order_id = cid
            rt.clamped_emergency_stop_px = clamped_px
            return replace(res, client_order_id=cid)
        self.persist(bumped, bumped.status, self._ctx.deps.calendar.now_instant().now_ns, attempt=attempt)
        return res

    def record_fill_event(
        self,
        ticket: ExitTicket,
        rt: TicketRuntimeState,
        ev: OrderEventView,
        fallback_price: Decimal | None,
    ) -> Decimal:
        """Idempotently record incremental fill delta to `LotLedger` per `client_order_id`."""
        prev = rt.recorded_fills_by_cid.get(ev.client_order_id, Decimal(0))
        delta = max(Decimal(0), ev.filled_qty - prev)
        if delta <= Decimal(0) or not ticket.lot_ids:
            return Decimal(0)
        open_lots = query_open_lots(self._ctx.deps.lots, self._ctx.book, ticket.position_key)
        obs_ns = (
            ev.observed_at_ns
            if ev.observed_at_ns > 0
            else self._ctx.deps.calendar.now_instant().now_ns
        )
        fill_px = resolve_exit_fill_price(
            ev.filled_avg_price, fallback_price, open_lots, ticket
        )
        self._record_fifo_exit_fill(ticket, open_lots, delta, fill_px, datetime.fromtimestamp(obs_ns / 1e9, tz=UTC))
        rt.recorded_fills_by_cid[ev.client_order_id] = prev + delta
        rt.total_recorded_fill_qty += delta
        rt.total_recorded_fill_notional_usd += delta * fill_px
        return delta

    def _has_lot_visibility(self) -> bool:
        return isinstance(self._ctx.deps.lots, OpenLotsQueryable) or self._ctx.book is not None

    def _record_unrecorded_flat_fill(
        self,
        ticket: ExitTicket,
        open_lots: tuple[LotView, ...],
        probe: BrokerProbeResult,
        rt: TicketRuntimeState,
        now: SessionInstant,
    ) -> Decimal:
        if probe.broker_qty != Decimal(0) or not ticket.lot_ids:
            return Decimal(0)
        batch_open = ticket_batch_open_qty(open_lots, ticket)
        if batch_open <= Decimal(0):
            return Decimal(0)
        unrecorded = min(batch_open, max(Decimal(0), ticket.requested_qty - rt.total_recorded_fill_qty))
        if unrecorded <= Decimal(0):
            return Decimal(0)
        fill_price = resolve_exit_fill_price(None, probe.last_or_bid_price, open_lots, ticket)
        self._record_fifo_exit_fill(ticket, open_lots, unrecorded, fill_price, datetime.fromtimestamp(now.now_ns / 1e9, tz=UTC))
        rt.total_recorded_fill_qty += unrecorded
        rt.total_recorded_fill_notional_usd += unrecorded * fill_price
        return unrecorded

    def _ensure_surviving_protection(
        self,
        ticket: ExitTicket,
        open_lots: tuple[LotView, ...],
        probe: BrokerProbeResult,
        rt: TicketRuntimeState,
        now: SessionInstant,
    ) -> tuple[bool, ExitTicket | None, str | None]:
        target = surviving_lot_stop_target(ticket, open_lots, probe.broker_qty)
        if target is None:
            if self._has_lot_visibility():
                raise_reconciliation_mismatch_fact(
                    self._ctx.deps, ticket.position_key, now.trading_session, now.now_ns
                )
            return True, None, None
        qty_to_arm, stop_px = target
        eff_cov_px = effective_coverage_stop_px(rt, stop_px, probe.last_or_bid_price)
        if evaluate_hard_stop_coverage(probe.open_orders, qty_to_arm, eff_cov_px):
            return True, None, None
        self._ctx.fence_check()
        ok, latest, new_cid = submit_uncovered_or_cancel_defective(
            self, (ticket, rt), (probe, now), (qty_to_arm, eff_cov_px, stop_px),
        )
        if ok:
            if new_cid is not None:
                rt.active_client_order_id = new_cid
            return True, None, new_cid
        return False, latest, None

    def _terminal_protect_or_mismatch(
        self, ticket: ExitTicket, open_lots: tuple[LotView, ...], probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant,
    ) -> tuple[bool, ExitTicket | None, str | None]:
        if probe.broker_qty == Decimal(0):
            if any(lv.open_qty > Decimal(0) for lv in open_lots):
                raise_reconciliation_mismatch_fact(self._ctx.deps, ticket.position_key, now.trading_session, now.now_ns)
            return True, None, None
        return self._ensure_surviving_protection(ticket, open_lots, probe, rt, now)

    def finalize_ticket_terminal(
        self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant,
    ) -> ExitTicket:
        """Single terminal chokepoint: exact fill diff, unconditional I-X3 check, then terminal persist."""
        if probe.broker_qty < Decimal(0):
            return self.fail_unexpected_short(ticket, now)
        open_lots = query_open_lots(self._ctx.deps.lots, self._ctx.book, ticket.position_key)
        unrecorded = self._record_unrecorded_flat_fill(ticket, open_lots, probe, rt, now)
        if unrecorded > Decimal(0):
            open_lots = query_open_lots(self._ctx.deps.lots, self._ctx.book, ticket.position_key)
        ok, early, rearmed_cid = self._terminal_protect_or_mismatch(ticket, open_lots, probe, rt, now)
        if not ok:
            return early if early is not None else ticket
        filled = rt.total_recorded_fill_qty > Decimal(0) or unrecorded > Decimal(0)
        rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
        rt.pending_cancel_cids = ()
        rt.defective_stop_cancel_cids = ()
        with self._ctx.guard_lock:
            latest = self._ctx.tickets.get(ticket.ticket_id, ticket)
        return self.persist(latest, ExitStatus.FILLED if filled else ExitStatus.NOOP_ALREADY_FLAT, now.now_ns, new_cid=rearmed_cid)

    def finalize_filled_with_ix3(
        self,
        ticket: ExitTicket,
        probe: BrokerProbeResult,
        rt: TicketRuntimeState,
        now: SessionInstant,
        filled_qty: Decimal,
    ) -> ExitTicket:
        """Backward-compatible wrapper routing all terminal fills through `finalize_ticket_terminal`."""
        _ = filled_qty
        return self.finalize_ticket_terminal(ticket, probe, rt, now)

    def _cancel_non_rth_blocking_sells(
        self, ticket: ExitTicket, rt: TicketRuntimeState, probe: BrokerProbeResult,
    ) -> tuple[str, ...]:
        waiting: list[str] = []
        for order in non_rth_blocking_sells(probe.open_orders, rt.active_client_order_id, rt.pending_cancel_cids, rt.defective_stop_cancel_cids):
            if str(order.status).strip().lower() == "pending_cancel":
                waiting.append(order.client_order_id)
                continue
            ack = cancel_order_tracked(self._ctx, ticket.position_key, order.venue_order_id, order.client_order_id)
            if ack.status != OrderCancelStatus.ALREADY_TERMINAL:
                waiting.append(order.client_order_id)
        return tuple(dict.fromkeys(waiting))

    def handle_non_rth_canceling(
        self, ticket: ExitTicket, rt: TicketRuntimeState, probe: BrokerProbeResult, now: SessionInstant,
    ) -> ExitTicket:
        """Enforce `I-X1` outside RTH/MOO: never cancel GTC stops; await async cancels before stop re-arm."""
        waiting = self._cancel_non_rth_blocking_sells(ticket, rt, probe)
        if waiting:
            prev_followup = rt.cancel_followup
            rt.pending_cancel_cids = merge_pending_cancel_cids(rt, probe, waiting)
            rt.cancel_followup = CancelFollowup.REARM_GTC_STOP
            keep_ts = ticket.status == ExitStatus.CANCELING_OPEN_ORDERS and prev_followup is CancelFollowup.REARM_GTC_STOP
            rt.phase_started_ns = (rt.phase_started_ns or now.now_ns) if keep_ts else now.now_ns
            rt.last_action_ns = now.now_ns
            return self.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns)
        resolved = self._resolve_rearm_qty_and_stop(ticket, probe)
        if resolved is None:
            rt.pending_cancel_cids = rt.defective_stop_cancel_cids = ()
            rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
            return self.fail_terminal(ticket, now)
        qty, coverage_stop_px, _ = resolved
        if qty <= Decimal(0):
            rt.pending_cancel_cids = rt.defective_stop_cancel_cids = ()
            rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
            return self.finalize_ticket_terminal(ticket, probe, rt, now)
        eff_cov_px = effective_coverage_stop_px(rt, coverage_stop_px, probe.last_or_bid_price)
        if evaluate_hard_stop_coverage(probe.open_orders, qty, eff_cov_px):
            rt.pending_cancel_cids = rt.defective_stop_cancel_cids = ()
            rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
            return self.persist(ticket, ExitStatus.SCHEDULED_NEXT_OPEN, now.now_ns)
        return commit_rearm_followup(self, ticket, probe, rt, now)

    def _handle_rth_submit_reject(
        self,
        ticket: ExitTicket,
        probe: BrokerProbeResult,
        rt: TicketRuntimeState,
        now: SessionInstant,
        attempt: int,
    ) -> ExitTicket:
        _ = probe
        fresh, early = self.reprobe_after_terminal_cancel(ticket, rt, now)
        if fresh is None:
            return early if early is not None else ticket
        cur_open = frozenset(
            o.client_order_id for o in fresh.open_orders if o.remaining_qty > Decimal(0)
        )
        no_shrink = rt.reject_cancel_retries > 0 and (not cur_open or cur_open >= rt.last_reject_open_cids)
        if not cur_open or no_shrink:
            return self.rearm_gtc_stop(ticket, fresh, rt, now)
        self.cancel_non_exit_orders(fresh, ticket, rt)
        rt.last_reject_open_cids = cur_open
        rt.reject_cancel_retries += 1
        rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
        rt.phase_started_ns = now.now_ns
        rt.last_action_ns = now.now_ns
        return self.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns, attempt=attempt)

    def _handle_zero_sellable_rth(
        self,
        ticket: ExitTicket,
        probe: BrokerProbeResult,
        rt: TicketRuntimeState,
        now: SessionInstant,
        open_lots: tuple[LotView, ...],
    ) -> ExitTicket:
        if rt.total_recorded_fill_qty > Decimal(0):
            return self.finalize_ticket_terminal(ticket, probe, rt, now)
        batch_open = sum((lv.open_qty for lv in open_lots if lv.lot in ticket.lot_ids), Decimal(0)) if ticket.lot_ids else ticket.requested_qty
        has_blocking_sell = probe.broker_qty > Decimal(0) and any(
            o.side == "sell" and o.remaining_qty > Decimal(0) for o in probe.open_orders
        )
        if batch_open <= Decimal(0) or not has_blocking_sell:
            return self.finalize_ticket_terminal(ticket, probe, rt, now)
        self.cancel_non_exit_orders(probe, ticket, rt)
        rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
        rt.phase_started_ns = rt.last_action_ns = now.now_ns
        return self.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns)

    def track_and_enforce_naked_window(
        self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant,
    ) -> ExitTicket | None:
        """Track `rt.naked_started_ns` and enforce `T_naked_window = 15s` fail-closed re-arm or termination."""
        return evaluate_naked_window(self, ticket, probe, rt, now)

    def submit_rth_market(
        self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant,
    ) -> ExitTicket:
        """Re-verify net sellable shares and submit RTH `DAY` market sell order."""
        open_lots = query_open_lots(self._ctx.deps.lots, self._ctx.book, ticket.position_key)
        if not rt.noop_force_market and verify_stop_breach_noop(probe, ticket, open_lots):
            if rt.noop_recheck_deadline_ns is None:
                rt.noop_recheck_deadline_ns = now.now_ns + _NOOP_RECHECK_NS
            return self.persist(ticket, ExitStatus.NOOP_BROKER_STOP_WORKING, now.now_ns)
        qty = compute_sellable_qty(ticket, probe, open_lots, recorded_fill_qty=rt.total_recorded_fill_qty)
        if qty <= Decimal(0):
            return self._handle_zero_sellable_rth(ticket, probe, rt, now, open_lots)
        self._ctx.fence_check()
        attempt = ticket.attempt + 1
        cid = make_client_order_id(ticket.ticket_id, attempt)
        res = self._ctx.broker.submit_market_sell(ticket.position_key, qty, cid)
        if res.status == OrderSubmitStatus.ACCEPTED:
            rt.active_client_order_id = cid
            rt.phase_started_ns = rt.last_action_ns = now.now_ns
            return self.persist(ticket, ExitStatus.SUBMITTED_MARKET, now.now_ns, attempt=attempt, new_cid=cid)
        bumped = self.persist(ticket, ticket.status, now.now_ns, attempt=attempt)
        if res.status in {OrderSubmitStatus.REJECTED_INSUFFICIENT_QTY, OrderSubmitStatus.REJECTED_WASH_TRADE}:
            return self._handle_rth_submit_reject(bumped, probe, rt, now, attempt)
        rt.cancel_followup = CancelFollowup.REARM_GTC_STOP
        return self.rearm_gtc_stop(bumped, probe, rt, now)

    def _retry_blocking_non_stop_cancels(self, ticket: ExitTicket, blocking: tuple[object, ...], pending_cids: tuple[str, ...]) -> None:
        pending_set = set(pending_cids)
        for order in blocking:
            is_target = (order.client_order_id in pending_set) or (order.order_type not in ("stop", "stop_limit", "trailing_stop"))  # type: ignore[attr-defined]
            if str(order.status).strip().lower() != "pending_cancel" and is_target:  # type: ignore[attr-defined]
                cancel_order_tracked(self._ctx, ticket.position_key, order.venue_order_id, order.client_order_id)  # type: ignore[attr-defined]

    def advance_canceling_for_rearm(
        self, ticket: ExitTicket, rt: TicketRuntimeState, probe: BrokerProbeResult, now: SessionInstant,
        callbacks: tuple[Callable[[ExitTicket, BrokerProbeResult, TicketRuntimeState], None], Callable[[ExitTicket, TicketRuntimeState, Decimal], bool]],
    ) -> ExitTicket:
        """Advance canceling state when waiting for blocking sell orders to cancel before re-arming GTC stop."""
        sync_inactive_fn, is_fulfilled_fn = callbacks
        blocking = non_rth_blocking_sells(probe.open_orders, rt.active_client_order_id, rt.pending_cancel_cids, rt.defective_stop_cancel_cids)
        if not blocking:
            sync_inactive_fn(ticket, probe, rt)
            if is_fulfilled_fn(ticket, rt, probe.broker_qty):
                rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
                rt.pending_cancel_cids = rt.defective_stop_cancel_cids = ()
                return self.finalize_filled_with_ix3(ticket, probe, rt, now, Decimal(0))
            return commit_rearm_followup(self, ticket, probe, rt, now)
        elapsed = (now.now_ns - rt.phase_started_ns) / 1e9
        if elapsed > _MAX_STUCK_SECS:
            return self.fail_terminal(ticket, now)
        if elapsed >= 5.0 and ((now.now_ns - rt.last_action_ns) / 1e9) >= 5.0:
            rt.last_action_ns = now.now_ns
            self._retry_blocking_non_stop_cancels(ticket, blocking, rt.defective_stop_cancel_cids)
        return ticket

    def complete_canceling_to_rth(
        self,
        ticket: ExitTicket,
        rt: TicketRuntimeState,
        probe: BrokerProbeResult,
        now: SessionInstant,
        callbacks: tuple[
            Callable[[ExitTicket, BrokerProbeResult, TicketRuntimeState], None],
            Callable[[ExitTicket, TicketRuntimeState, Decimal], bool],
        ],
    ) -> ExitTicket:
        """Complete canceling phase before submitting RTH market sell (or re-arming if halted/closed)."""
        sync_inactive_fn, is_fulfilled_fn = callbacks
        if rt.pending_cancel_cids:
            sync_inactive_fn(ticket, probe, rt)
            rt.pending_cancel_cids = ()
            if is_fulfilled_fn(ticket, rt, probe.broker_qty):
                return self.finalize_filled_with_ix3(ticket, probe, rt, now, Decimal(0))
        if probe.halt_state == TradingHaltState.HALTED_OR_PAUSED or not now.is_rth_open:
            return self.rearm_gtc_stop(ticket, probe, rt, now)
        rt.naked_started_ns = rt.naked_started_ns or now.now_ns
        return self.submit_rth_market(ticket, probe, rt, now)

    def _submit_rth_after_coalesce(self, ticket: ExitTicket, probe: BrokerProbeResult, rt: TicketRuntimeState, now: SessionInstant) -> ExitTicket:
        eff_probe = probe
        if rt.last_cancel_saw_already_terminal:
            fresh, early = self.reprobe_after_terminal_cancel(ticket, rt, now)
            if fresh is None:
                return early if early is not None else ticket
            eff_probe = fresh
        return self.submit_rth_market(ticket, eff_probe, rt, now)

    def cancel_inflight_for_coalesce(self, ticket: ExitTicket, rt: TicketRuntimeState, now: SessionInstant, followup: CancelFollowup) -> ExitTicket:
        """Cancel existing in-flight orders on coalesced multi-lot submit before resubmitting."""
        probe = self.probe_safe(ticket, rt, now)
        if probe is None:
            return ticket
        if probe.broker_qty < Decimal(0):
            return self.fail_unexpected_short(ticket, now)
        open_lots = query_open_lots(self._ctx.deps.lots, self._ctx.book, ticket.position_key)
        if probe.broker_qty == Decimal(0) or (ticket.lot_ids and ticket_batch_open_qty(open_lots, ticket) <= Decimal(0)):
            return self.finalize_ticket_terminal(ticket, probe, rt, now)
        if followup is CancelFollowup.SUBMIT_MOO and not moo_window_flags(now.now_et)[0]:
            return self.handle_non_rth_canceling(ticket, rt, probe, now)
        remaining, _ = self.cancel_non_exit_orders(probe, ticket, rt)
        rt.cancel_followup = followup
        rt.phase_started_ns = rt.last_action_ns = now.now_ns
        if remaining > 0:
            return self.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns)
        return self._submit_rth_after_coalesce(ticket, probe, rt, now) if followup is CancelFollowup.SUBMIT_RTH_MARKET else self.persist(ticket, ExitStatus.SCHEDULED_NEXT_OPEN, now.now_ns)
