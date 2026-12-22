"""Single-source GTC protective stop re-arm helpers for `ExitRouter` (I-X1 / zero double-submit)."""

from __future__ import annotations

import threading
from collections import deque
from collections.abc import Callable
from collections.abc import Iterable
from decimal import Decimal
from typing import TYPE_CHECKING

from quant_kernel.contracts import PositionKey

from nautilus_trader.quant.contracts.ports import TERMINAL_BROKER_ORDER_STATUSES
from nautilus_trader.quant.contracts.ports import BrokerOpenOrderView
from nautilus_trader.quant.contracts.ports import BrokerProbeResult
from nautilus_trader.quant.contracts.ports import ExitStatus
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.execution._exit_router_helpers import _is_qualifying_working_stop
from nautilus_trader.quant.execution._exit_router_helpers import evaluate_hard_stop_coverage
from nautilus_trader.quant.execution._exit_router_helpers import extract_order_stop_price
from nautilus_trader.quant.execution._exit_router_helpers import moo_window_flags
from nautilus_trader.quant.execution._exit_router_helpers import qualifying_working_stop_qty
from nautilus_trader.quant.execution._exit_router_helpers import query_open_lots
from nautilus_trader.quant.execution._exit_router_types import CancelFollowup
from nautilus_trader.quant.execution._exit_router_types import OrderCancelAck
from nautilus_trader.quant.execution._exit_router_types import OrderCancelStatus
from nautilus_trader.quant.execution._exit_router_types import OrderSubmitResult
from nautilus_trader.quant.execution._exit_router_types import OrderSubmitStatus
from nautilus_trader.quant.execution._exit_router_types import TicketRuntimeState
from nautilus_trader.quant.execution._exit_router_types import quantize_rule_612
from nautilus_trader.quant.execution._exit_router_types import tick_size_rule_612


if TYPE_CHECKING:
    from nautilus_trader.quant.execution._exit_router_transitions import ExitStateMachine
    from nautilus_trader.quant.execution._exit_router_transitions import RouterEngineContext

_MAX_REARM_ATTEMPTS = 3
_NAKED_WINDOW_SECS = 15.0
_MAX_STUCK_SECS = 60.0
_INTENTIONAL_CANCEL_MAXLEN = 512
_TERMINAL_EXIT_STATES = frozenset(
    {
        ExitStatus.FILLED,
        ExitStatus.NOOP_ALREADY_FLAT,
        ExitStatus.FAILED_TERMINAL,
    }
)
_ROUTER_ACTIVE_CANCEL_STATES = frozenset(
    {
        ExitStatus.CANCELING_OPEN_ORDERS,
        ExitStatus.SUBMITTED_MARKET,
        ExitStatus.SUBMITTED_MOO,
    }
)


class IntentionalCancelRegistry:
    """Thread-safe bounded FIFO registry of client_order_ids canceled intentionally by `ExitRouter`."""

    def __init__(self, maxlen: int = _INTENTIONAL_CANCEL_MAXLEN) -> None:
        self._lock = threading.RLock()
        self._order: deque[str] = deque()
        self._set: set[str] = set()
        self._maxlen = max(1, maxlen)

    def record(self, client_order_id: str) -> None:
        """Record `client_order_id` before dispatching a broker cancel."""
        cid = str(client_order_id or "").strip()
        if not cid:
            return
        with self._lock:
            if cid in self._set:
                return
            if len(self._order) >= self._maxlen:
                evicted = self._order.popleft()
                self._set.discard(evicted)
            self._order.append(cid)
            self._set.add(cid)

    def contains(self, client_order_id: str) -> bool:
        """Return True when `client_order_id` was intentionally canceled by `ExitRouter`."""
        cid = str(client_order_id or "").strip()
        if not cid:
            return False
        with self._lock:
            return cid in self._set


class TrackedCancelBrokerProxy:
    """Broker proxy enforcing `fence_check` on all cancels/submits and recording intentional cancels."""

    def __init__(
        self,
        inner: object,
        registry: IntentionalCancelRegistry,
        fence_check: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._registry = registry
        self._fence_check = fence_check

    def _assert_fence(self) -> None:
        if self._fence_check is not None:
            self._fence_check()

    def cancel_order(self, key: PositionKey, venue_order_id: str, client_order_id: str) -> OrderCancelAck:
        self._assert_fence()
        self._registry.record(client_order_id)
        return self._inner.cancel_order(key, venue_order_id, client_order_id)  # type: ignore[attr-defined]

    def submit_market_sell(self, key: PositionKey, qty: Decimal, client_order_id: str) -> OrderSubmitResult:
        self._assert_fence()
        return self._inner.submit_market_sell(key, qty, client_order_id)  # type: ignore[attr-defined]

    def submit_moo_sell(self, key: PositionKey, qty: Decimal, client_order_id: str) -> OrderSubmitResult:
        self._assert_fence()
        return self._inner.submit_moo_sell(key, qty, client_order_id)  # type: ignore[attr-defined]

    def submit_gtc_stop_sell(
        self, key: PositionKey, qty: Decimal, stop_price: Decimal, client_order_id: str
    ) -> OrderSubmitResult:
        self._assert_fence()
        return self._inner.submit_gtc_stop_sell(key, qty, stop_price, client_order_id)  # type: ignore[attr-defined]

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


def cancel_order_tracked(
    ctx: RouterEngineContext,
    key: PositionKey,
    venue_order_id: str,
    client_order_id: str,
) -> OrderCancelAck:
    """Verify fence epoch FIRST, record intentional cancel ownership, then issue `broker.cancel_order`."""
    ctx.fence_check()
    ctx.intentional_cancels.record(client_order_id)
    return ctx.broker.cancel_order(key, venue_order_id, client_order_id)


def is_cancel_owned_by_router(
    tickets: Iterable[ExitTicket],
    registry: IntentionalCancelRegistry,
    position_key: PositionKey,
    client_order_id: str,
) -> bool:
    """Return True if `ExitRouter` owns the cancel of `client_order_id` or active exit phase on `position_key`."""
    if registry.contains(client_order_id):
        return True
    return any(
        t.position_key == position_key and t.status in _ROUTER_ACTIVE_CANCEL_STATES
        for t in tickets
    )


def resolve_rearm_qty_and_stop(
    engine: ExitStateMachine,
    ticket: ExitTicket,
    probe: BrokerProbeResult,
) -> tuple[Decimal, Decimal, Decimal] | None:
    """Resolve safe `(qty, coverage_stop_px, rearm_stop_px)` without tightening any surviving lot."""
    open_lots = query_open_lots(engine._ctx.deps.lots, engine._ctx.book, ticket.position_key)
    min_open_stop = min(
        (lv.current_stop for lv in open_lots if lv.current_stop > Decimal(0)),
        default=Decimal(0),
    )
    if min_open_stop <= Decimal(0):
        return None
    open_qty_sum = sum((lv.open_qty for lv in open_lots), Decimal(0))
    qty = min(probe.broker_qty, open_qty_sum) if open_qty_sum > Decimal(0) else probe.broker_qty
    safe_stop = quantize_rule_612(min_open_stop)
    return qty, safe_stop, safe_stop


def find_defective_low_stops(
    open_orders: tuple[BrokerOpenOrderView, ...],
    required_stop_px: Decimal,
) -> tuple[BrokerOpenOrderView, ...]:
    """Return active qualifying stop orders priced below `required_stop_px - 0.01`."""
    buy_parents = frozenset(
        o.venue_order_id for o in open_orders if o.side == "buy" and o.remaining_qty > Decimal(0)
    )
    tol_floor = required_stop_px - tick_size_rule_612(required_stop_px)
    out: list[BrokerOpenOrderView] = []
    for order in open_orders:
        if not _is_qualifying_working_stop(order, buy_parents):
            continue
        stop_px = extract_order_stop_price(order)
        if stop_px is not None and stop_px < tol_floor:
            out.append(order)
    return tuple(out)


def cancel_defective_stops_for_rearm(
    engine: ExitStateMachine,
    ticket: ExitTicket,
    rt: TicketRuntimeState,
    defective: tuple[BrokerOpenOrderView, ...],
    now: SessionInstant,
) -> tuple[str, ...]:
    """Cancel under-priced working stops before re-arming (never double-submit full-qty stop)."""
    waiting: list[str] = []
    for order in defective:
        ack = cancel_order_tracked(engine._ctx, ticket.position_key, order.venue_order_id, order.client_order_id)
        if ack.status != OrderCancelStatus.ALREADY_TERMINAL:
            waiting.append(order.client_order_id)
    waiting_t = tuple(dict.fromkeys(waiting))
    if waiting_t:
        already_rearming = (
            ticket.status == ExitStatus.CANCELING_OPEN_ORDERS
            and rt.cancel_followup is CancelFollowup.REARM_GTC_STOP
        )
        rt.pending_cancel_cids = tuple(dict.fromkeys((*rt.pending_cancel_cids, *waiting_t)))
        rt.defective_stop_cancel_cids = tuple(dict.fromkeys((*rt.defective_stop_cancel_cids, *waiting_t)))
        rt.cancel_followup = CancelFollowup.REARM_GTC_STOP
        if not already_rearming or rt.phase_started_ns <= 0:
            rt.phase_started_ns = now.now_ns
        rt.last_action_ns = now.now_ns
    return waiting_t


def commit_rearm_followup(
    engine: ExitStateMachine,
    ticket: ExitTicket,
    probe: BrokerProbeResult,
    rt: TicketRuntimeState,
    now: SessionInstant,
) -> ExitTicket:
    """Invoke `rearm_gtc_stop` and reset `cancel_followup` ONLY after verified re-arm or terminal state."""
    rearmed = engine.rearm_gtc_stop(ticket, probe, rt, now)
    if rearmed.status == ExitStatus.REARMED_AFTER_FAILURE:
        rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
        rt.pending_cancel_cids = ()
        rt.defective_stop_cancel_cids = ()
        if not now.is_rth_open and not moo_window_flags(now.now_et)[0]:
            return engine.persist(rearmed, ExitStatus.SCHEDULED_NEXT_OPEN, now.now_ns)
        return rearmed
    if rearmed.status == ExitStatus.SCHEDULED_NEXT_OPEN or rearmed.status in _TERMINAL_EXIT_STATES:
        rt.cancel_followup = CancelFollowup.SUBMIT_RTH_MARKET
        rt.pending_cancel_cids = ()
        rt.defective_stop_cancel_cids = ()
    return rearmed


def merge_pending_cancel_cids(
    rt: TicketRuntimeState,
    probe: BrokerProbeResult,
    waiting: tuple[str, ...],
) -> tuple[str, ...]:
    """Keep active non-terminal pending cancel CIDs merged with newly queued `waiting` CIDs."""
    from nautilus_trader.quant.contracts.ports import TERMINAL_BROKER_ORDER_STATUSES

    open_cids = {
        o.client_order_id
        for o in probe.open_orders
        if o.client_order_id and str(o.status).strip().lower() not in TERMINAL_BROKER_ORDER_STATUSES
    }
    rt.defective_stop_cancel_cids = tuple(c for c in rt.defective_stop_cancel_cids if c in open_cids)
    return tuple(dict.fromkeys((*(c for c in rt.pending_cancel_cids if c in open_cids), *waiting)))


def effective_coverage_stop_px(
    rt: TicketRuntimeState,
    coverage_stop_px: Decimal,
    last_or_bid: Decimal | None,
) -> Decimal:
    """Honor a 422-clamped emergency stop while market stays below ledger stop to prevent cancel-naked loops."""
    if rt.clamped_emergency_stop_px is None:
        return coverage_stop_px
    if last_or_bid is not None and last_or_bid >= coverage_stop_px + tick_size_rule_612(coverage_stop_px):
        rt.clamped_emergency_stop_px = None
        return coverage_stop_px
    return min(coverage_stop_px, rt.clamped_emergency_stop_px)


def _reprobe_after_defective_cancel(
    engine: ExitStateMachine,
    ticket: ExitTicket,
    rt: TicketRuntimeState,
    now: SessionInstant,
) -> tuple[bool, ExitTicket | None, tuple[BrokerProbeResult, Decimal, Decimal] | None]:
    fresh, early = engine.reprobe_after_terminal_cancel(ticket, rt, now)
    if fresh is None:
        return False, early if early is not None else ticket, None
    resolved = engine._resolve_rearm_qty_and_stop(ticket, fresh)
    if resolved is None:
        return False, engine.fail_terminal(ticket, now), None
    qty, new_cov_px, rearm_stop_px = resolved
    eff_cov_px = effective_coverage_stop_px(rt, new_cov_px, fresh.last_or_bid_price)
    if evaluate_hard_stop_coverage(fresh.open_orders, qty, eff_cov_px):
        return True, None, None
    return True, None, (fresh, max(Decimal(0), qty - qualifying_working_stop_qty(fresh.open_orders)), rearm_stop_px)


def submit_uncovered_or_cancel_defective(
    engine: ExitStateMachine,
    ticket_rt: tuple[ExitTicket, TicketRuntimeState],
    probe_now: tuple[BrokerProbeResult, SessionInstant],
    target: tuple[Decimal, Decimal, Decimal],
) -> tuple[bool, ExitTicket | None, str | None]:
    """Cancel defective low-price stops unconditionally first, then submit remaining uncovered stop qty."""
    ticket, rt = ticket_rt
    probe, now = probe_now
    qty, coverage_stop_px, rearm_stop_px = target
    defective = find_defective_low_stops(probe.open_orders, coverage_stop_px)
    if defective:
        if cancel_defective_stops_for_rearm(engine, ticket, rt, defective, now):
            return False, engine.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns), None
        ok_p, early_p, refreshed = _reprobe_after_defective_cancel(engine, ticket, rt, now)
        if not ok_p or refreshed is None:
            return ok_p, early_p, None
        probe, submit_qty, rearm_stop_px = refreshed
    else:
        submit_qty = max(Decimal(0), qty - qualifying_working_stop_qty(probe.open_orders))
    if submit_qty <= Decimal(0):
        return True, None, None
    res = engine._submit_stop_with_422_clamp(ticket, rt, probe.last_or_bid_price, submit_qty, rearm_stop_px)
    with engine._ctx.guard_lock:
        latest = engine._ctx.tickets.get(ticket.ticket_id, ticket)
    if res.status == OrderSubmitStatus.ACCEPTED:
        return True, latest, res.client_order_id
    rt.rearm_attempts += 1
    if rt.rearm_attempts >= _MAX_REARM_ATTEMPTS:
        return False, engine.fail_terminal(latest, now), None
    rt.cancel_followup = CancelFollowup.REARM_GTC_STOP
    if latest.status != ExitStatus.CANCELING_OPEN_ORDERS or rt.phase_started_ns <= 0:
        rt.phase_started_ns = now.now_ns
    rt.last_action_ns = now.now_ns
    return False, engine.persist(latest, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns), None


def _find_active_market_sell(
    open_orders: tuple[BrokerOpenOrderView, ...],
    active_cid: str,
) -> BrokerOpenOrderView | None:
    if not active_cid:
        return None
    for order in open_orders:
        if order.client_order_id != active_cid or order.remaining_qty <= Decimal(0):
            continue
        status_l = str(order.status).strip().lower()
        if status_l not in TERMINAL_BROKER_ORDER_STATUSES and order.order_type == "market":
            return order
    return None


def _cancel_active_mkt_or_reprobe(
    engine: ExitStateMachine,
    ticket: ExitTicket,
    active_mkt: BrokerOpenOrderView,
    rt: TicketRuntimeState,
    now: SessionInstant,
) -> tuple[BrokerProbeResult | None, ExitTicket | None]:
    ack = cancel_order_tracked(engine._ctx, ticket.position_key, active_mkt.venue_order_id, active_mkt.client_order_id)
    if ack.status != OrderCancelStatus.ALREADY_TERMINAL:
        rt.cancel_followup = CancelFollowup.REARM_GTC_STOP
        rt.pending_cancel_cids = tuple(dict.fromkeys((*rt.pending_cancel_cids, active_mkt.client_order_id)))
        if ticket.status != ExitStatus.CANCELING_OPEN_ORDERS or rt.phase_started_ns <= 0:
            rt.phase_started_ns = now.now_ns
        rt.last_action_ns = now.now_ns
        return None, engine.persist(ticket, ExitStatus.CANCELING_OPEN_ORDERS, now.now_ns)
    fresh, early = engine.reprobe_after_terminal_cancel(ticket, rt, now)
    return (fresh, None) if fresh is not None else (None, early if early is not None else ticket)


def enforce_naked_window_breach(
    engine: ExitStateMachine,
    ticket: ExitTicket,
    probe: BrokerProbeResult,
    rt: TicketRuntimeState,
    now: SessionInstant,
) -> ExitTicket:
    """Enforce `T_naked_window = 15s` breach: cancel active market sell, re-arm GTC stop, or fail terminal."""
    naked_elapsed = (now.now_ns - (rt.naked_started_ns or now.now_ns)) / 1e9
    if naked_elapsed > _MAX_STUCK_SECS or rt.rearm_attempts >= _MAX_REARM_ATTEMPTS:
        return engine.fail_terminal(ticket, now)
    active_mkt = _find_active_market_sell(probe.open_orders, rt.active_client_order_id)
    if active_mkt is not None:
        fresh, early = _cancel_active_mkt_or_reprobe(engine, ticket, active_mkt, rt, now)
        if fresh is None:
            return early if early is not None else ticket
        probe = fresh
    return commit_rearm_followup(engine, ticket, probe, rt, now)


def evaluate_naked_window(
    engine: ExitStateMachine,
    ticket: ExitTicket,
    probe: BrokerProbeResult,
    rt: TicketRuntimeState,
    now: SessionInstant,
) -> ExitTicket | None:
    """Track `rt.naked_started_ns` and enforce `T_naked_window = 15s` whenever position lacks stop coverage."""
    if probe.broker_qty <= Decimal(0):
        rt.naked_started_ns = None
        return None
    resolved = engine._resolve_rearm_qty_and_stop(ticket, probe)
    if resolved is not None:
        req_qty, cov_px, _ = resolved
        eff_px = effective_coverage_stop_px(rt, cov_px, probe.last_or_bid_price)
        if req_qty <= Decimal(0) or evaluate_hard_stop_coverage(probe.open_orders, req_qty, eff_px):
            rt.naked_started_ns = None
            return None
    if rt.naked_started_ns is None:
        rt.naked_started_ns = now.now_ns
        return None
    if (now.now_ns - rt.naked_started_ns) / 1e9 < _NAKED_WINDOW_SECS:
        return None
    return enforce_naked_window_breach(engine, ticket, probe, rt, now)
