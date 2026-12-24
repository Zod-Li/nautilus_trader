"""Pure domain helpers for `ExitRouter` state transitions and invariants."""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Sequence
from contextlib import closing
from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import Decimal
from typing import Protocol
from typing import runtime_checkable
from zoneinfo import ZoneInfo

import psycopg2
from quant_kernel.contracts import ClearPolicyKind
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import FactOwner
from quant_kernel.contracts import HealthDetailCode
from quant_kernel.contracts import HealthFactKind
from quant_kernel.contracts import HealthFactWrite
from quant_kernel.contracts import HealthScope
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import ScopeKind
from quant_kernel.contracts import nyse_holidays_for_year

from nautilus_trader.quant.contracts.ports import TERMINAL_BROKER_ORDER_STATUSES
from nautilus_trader.quant.contracts.ports import BrokerOpenOrderView
from nautilus_trader.quant.contracts.ports import BrokerProbeResult
from nautilus_trader.quant.contracts.ports import ExitRouterDeps
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import LotLedgerPort
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.ports import StopLimitOrderPrice
from nautilus_trader.quant.contracts.ports import StopOrderPrice
from nautilus_trader.quant.contracts.ports import TradingHaltState
from nautilus_trader.quant.contracts.position_book import LivePositionBookPort
from nautilus_trader.quant.contracts.position_book import LotView

from ._exit_router_types import ExitBrokerAdapter
from ._exit_router_types import OrderSubmitStatus
from ._exit_router_types import quantize_rule_612
from ._exit_router_types import tick_size_rule_612


_log = logging.getLogger(__name__)
_NY_TZ = ZoneInfo("America/New_York")
_TRIGGERED_STATUSES: frozenset[str] = frozenset({"stopped", "partially_filled"})
_TIME_0925 = time(9, 25, 0)
_TIME_0928 = time(9, 28, 0)
_TIME_0930 = time(9, 30, 0)
_TIME_093005 = time(9, 30, 5)
_TIME_093100 = time(9, 31, 0)
_TIME_093500 = time(9, 35, 0)
_TIME_160000 = time(16, 0, 0)


@runtime_checkable
class OpenLotsQueryable(Protocol):
    """Optional read capability on `LotLedger` / `BacktestPositionLotTracker`."""

    def open_lots_for_key(self, key: PositionKey) -> tuple[LotView, ...]:
        """Return currently open managed lots for `key` in FIFO order."""
        ...


def query_open_lots(
    lots: LotLedgerPort,
    book: LivePositionBookPort | None,
    key: PositionKey,
) -> tuple[LotView, ...]:
    """Read open lots for `key` from `lots` or `book` without fabricating defaults."""
    if isinstance(lots, OpenLotsQueryable):
        return lots.open_lots_for_key(key)
    if book is not None:
        for pos in book.open_positions_now():
            if pos.key == key:
                return pos.lots
    return ()


def extract_order_stop_price(order: BrokerOpenOrderView) -> Decimal | None:
    """Return explicit stop price from `order.price_spec`, or `None` if unavailable."""
    if isinstance(order.price_spec, StopOrderPrice):
        return order.price_spec.stop_price
    if isinstance(order.price_spec, StopLimitOrderPrice):
        return order.price_spec.stop_price
    return None


_WORKING_STOP_STATUSES: frozenset[str] = frozenset(
    {
        "new",
        "accepted",
        "pending_new",
        "accepted_for_bidding",
        "stopped",
        "calculated",
        "partially_filled",
        "pending_replace",
    }
)


def _is_gtc_order(order: BrokerOpenOrderView) -> bool:
    return str(getattr(order, "time_in_force", "") or "").strip().lower() == "gtc"


def _is_hard_stop_type(order_type: str, status_l: str) -> bool:
    return order_type == "stop" or (order_type == "stop_limit" and status_l in _TRIGGERED_STATUSES)


def _is_qualifying_working_stop(
    order: BrokerOpenOrderView,
    open_buy_parent_ids: frozenset[str] = frozenset(),
) -> bool:
    """Single-source hard protective stop predicate (matches `0045` `v_position_protection`)."""
    status_l = str(order.status).strip().lower()
    if (
        order.side != "sell"
        or order.remaining_qty <= Decimal(0)
        or not _is_gtc_order(order)
        or status_l not in _WORKING_STOP_STATUSES
    ):
        return False
    parent_id = getattr(order, "parent_venue_order_id", None)
    if parent_id and str(parent_id) in open_buy_parent_ids:
        return False
    stop_px = extract_order_stop_price(order)
    return stop_px is not None and stop_px > Decimal(0) and _is_hard_stop_type(order.order_type, status_l)


def _batch_open_qty_and_stop(
    open_lots: tuple[LotView, ...],
    ticket: ExitTicket,
) -> tuple[Decimal, Decimal]:
    batch_lots = [lv for lv in open_lots if lv.lot in ticket.lot_ids]
    if batch_lots:
        batch_open_qty = sum((lv.open_qty for lv in batch_lots), Decimal(0))
    else:
        batch_open_qty = Decimal(0) if ticket.lot_ids else ticket.requested_qty
    max_batch_stop = max((lv.current_stop for lv in batch_lots), default=Decimal(0))
    return batch_open_qty, max_batch_stop


def _qualifying_working_stops(
    open_orders: tuple[BrokerOpenOrderView, ...],
) -> tuple[Decimal, list[Decimal]]:
    buy_parents = frozenset(
        o.venue_order_id for o in open_orders if o.side == "buy" and o.remaining_qty > Decimal(0)
    )
    qualifying = [o for o in open_orders if _is_qualifying_working_stop(o, buy_parents)]
    working_qty = sum((o.remaining_qty for o in qualifying), Decimal(0))
    stop_prices: list[Decimal] = []
    for order in qualifying:
        stop_px = extract_order_stop_price(order)
        if stop_px is not None and stop_px > Decimal(0):
            stop_prices.append(stop_px)
    return working_qty, stop_prices


# Used ONLY to avoid canceling existing working stop orders outside RTH (I-X1);
# NEVER used to count hard stop coverage (`trailing_stop` is excluded by `_is_qualifying_working_stop`).
_NON_RTH_PRESERVED_STOP_TYPES: frozenset[str] = frozenset({"stop", "stop_limit", "trailing_stop"})


def _is_non_rth_blocking_sell(
    o: BrokerOpenOrderView,
    active_cid: str | None,
    pending_set: set[str],
    defective_set: set[str],
) -> bool:
    status_l = str(o.status).strip().lower()
    if o.side != "sell" or o.remaining_qty <= Decimal(0) or status_l in TERMINAL_BROKER_ORDER_STATUSES:
        return False
    cid = o.client_order_id
    if status_l == "pending_cancel" or cid in defective_set:
        return True
    if o.order_type in _NON_RTH_PRESERVED_STOP_TYPES and _is_gtc_order(o):
        return False
    return cid in pending_set or o.order_type in ("market", "moo") or cid == active_cid


def non_rth_blocking_sells(
    open_orders: tuple[BrokerOpenOrderView, ...],
    active_cid: str | None,
    pending_cids: tuple[str, ...],
    defective_stop_cids: tuple[str, ...] = (),
) -> tuple[BrokerOpenOrderView, ...]:
    """Return open sell orders blocking non-RTH stop re-arm (preserves healthy working GTC stops per I-X1)."""
    pending_set = {c for c in pending_cids if c}
    defective_set = {c for c in defective_stop_cids if c}
    return tuple(o for o in open_orders if _is_non_rth_blocking_sell(o, active_cid, pending_set, defective_set))


def qualifying_working_stop_qty(open_orders: tuple[BrokerOpenOrderView, ...]) -> Decimal:
    """Return total remaining shares covered by qualifying working hard protective stops."""
    working_qty, _ = _qualifying_working_stops(open_orders)
    return working_qty


def evaluate_hard_stop_coverage(
    open_orders: tuple[BrokerOpenOrderView, ...],
    required_qty: Decimal,
    required_min_stop: Decimal,
) -> bool:
    """Return True iff working hard stops cover `required_qty` at `>= required_min_stop - 1 tick`."""
    if required_qty <= Decimal(0) or required_min_stop <= Decimal(0):
        return False
    working_qty, stop_prices = _qualifying_working_stops(open_orders)
    if not stop_prices or working_qty < required_qty:
        return False
    tick = tick_size_rule_612(max(Decimal("0.0001"), required_min_stop - Decimal("0.0001")))
    return min(stop_prices) >= required_min_stop - tick


def verify_stop_breach_noop(
    probe: BrokerProbeResult,
    ticket: ExitTicket,
    open_lots: tuple[LotView, ...],
) -> bool:
    """Evaluate the 3 necessary & sufficient conditions for `NOOP_BROKER_STOP_WORKING`."""
    if ticket.reason != ExitReason.STOP_BREACH or probe.broker_qty <= Decimal(0):
        return False
    batch_open_qty, max_batch_stop = _batch_open_qty_and_stop(open_lots, ticket)
    return evaluate_hard_stop_coverage(
        probe.open_orders,
        min(batch_open_qty, probe.broker_qty),
        max_batch_stop,
    )


def is_broker_stop_stuck(
    probe: BrokerProbeResult,
    ticket: ExitTicket,
    open_lots: tuple[LotView, ...],
) -> bool:
    """Return True if price is at/below batch stop after grace period and no stop has triggered."""
    _, max_batch_stop = _batch_open_qty_and_stop(open_lots, ticket)
    if probe.last_or_bid_price is None or max_batch_stop <= Decimal(0):
        return False
    if probe.last_or_bid_price > max_batch_stop:
        return False
    return not any(
        o.side == "sell"
        and o.remaining_qty > Decimal(0)
        and str(o.status).strip().lower() in _TRIGGERED_STATUSES
        for o in probe.open_orders
    )


def compute_emergency_floor_stop(
    current_stop: Decimal,
    last_or_bid: Decimal | None,
    *,
    attempt: int = 1,
) -> Decimal:
    """Compute Rule-612 emergency disaster stop clamp without mutating `LotLedger`."""
    if last_or_bid is None or last_or_bid <= Decimal(0):
        factor = max(Decimal("0.85"), Decimal(1) - Decimal("0.01") * Decimal(max(1, int(attempt))))
        stepped = current_stop * factor
        tick = tick_size_rule_612(max(Decimal("0.0001"), stepped))
        return max(tick, quantize_rule_612(stepped))
    tick = tick_size_rule_612(last_or_bid)
    buffer = max(Decimal(2) * tick, Decimal("0.005") * last_or_bid)
    candidate = min(current_stop, last_or_bid - buffer)
    return max(tick, quantize_rule_612(candidate))


def compute_sellable_qty(
    ticket: ExitTicket,
    probe: BrokerProbeResult,
    open_lots: tuple[LotView, ...],
    recorded_fill_qty: Decimal = Decimal(0),
) -> Decimal:
    """Re-verify net sellable shares from live probe and open batch lots (never oversell unowned shares)."""
    batch_lots = [lv for lv in open_lots if lv.lot in ticket.lot_ids]
    if batch_lots:
        batch_open_qty = sum((lv.open_qty for lv in batch_lots), Decimal(0))
    else:
        batch_open_qty = Decimal(0) if ticket.lot_ids else ticket.requested_qty
    all_open_sells = sum(
        (
            o.remaining_qty
            for o in probe.open_orders
            if o.side == "sell"
            and o.remaining_qty > Decimal(0)
            and str(o.status).strip().lower() not in TERMINAL_BROKER_ORDER_STATUSES
        ),
        Decimal(0),
    )
    available_broker = max(Decimal(0), probe.broker_qty - all_open_sells)
    remaining_requested = max(Decimal(0), ticket.requested_qty - recorded_fill_qty)
    return max(Decimal(0), min(remaining_requested, batch_open_qty, available_broker))


def next_trading_weekday(session_date: date) -> date:
    """Return the next NYSE open trading session strictly after `session_date` (skipping holidays)."""
    cur = session_date + timedelta(days=1)
    while cur.weekday() >= 5 or cur in nyse_holidays_for_year(cur.year):
        cur += timedelta(days=1)
    return cur


@runtime_checkable
class NextTradingSessionQueryable(Protocol):
    """Optional NYSE holiday-aware next trading session lookup on `SessionCalendarView`."""

    def next_trading_session(self, session_date: date) -> date:
        """Return the next open exchange session strictly after `session_date`."""
        ...


def is_next_trading_session_overdue(
    calendar: object,
    issued_session: date,
    current_session: date,
    *,
    now_et: datetime | None = None,
) -> bool:
    """Return True when `current_session` is past the target opening session or after its RTH close (16:00 ET)."""
    expected_next = (
        calendar.next_trading_session(issued_session)
        if isinstance(calendar, NextTradingSessionQueryable)
        else next_trading_weekday(issued_session)
    )
    if current_session > expected_next:
        return True
    if now_et is None or current_session != expected_next:
        return False
    eff_et = now_et.astimezone(_NY_TZ) if now_et.tzinfo is not None else now_et.replace(tzinfo=_NY_TZ)
    return eff_et.time() >= _TIME_160000


def _first_positive_lot_price(open_lots: tuple[LotView, ...], lot_ids: frozenset[object]) -> Decimal | None:
    for lv in open_lots:
        if lv.lot not in lot_ids:
            continue
        if lv.avg_entry_price > Decimal(0):
            return lv.avg_entry_price
        if lv.current_stop > Decimal(0):
            return lv.current_stop
    return next((lv.avg_entry_price for lv in open_lots if lv.avg_entry_price > Decimal(0)), None)


def resolve_exit_fill_price(
    ev_price: Decimal | None,
    fallback_price: Decimal | None,
    open_lots: tuple[LotView, ...],
    ticket: ExitTicket,
) -> Decimal:
    """Resolve authoritative positive exit fill price without fabricating `$0.01`."""
    for cand in (ev_price, fallback_price):
        if cand is not None and cand > Decimal(0):
            return cand
    lot_px = _first_positive_lot_price(open_lots, frozenset(ticket.lot_ids))
    if lot_px is not None:
        return lot_px
    raise ValueError(f"Exit fill price unavailable for ticket={ticket.ticket_id} ({ticket.position_key.symbol})")


def make_client_order_id(ticket_id: str, attempt: int) -> str:
    """Build deterministic `x-{ticket_id}-{attempt}` client order id <= 36 ASCII chars."""
    suffix = f"-{attempt}"
    max_tid_len = 36 - 2 - len(suffix)
    return f"x-{ticket_id[:max_tid_len]}{suffix}"


def moo_window_flags(now_et: datetime) -> tuple[bool, bool, bool, bool]:
    """Return `(in_moo_window, in_post_open_recheck, past_0931, past_0935)` flags."""
    t = now_et.time()
    in_moo = _TIME_0925 <= t < _TIME_0928
    in_post_open = _TIME_093005 <= t < _TIME_093100
    past_0931 = t >= _TIME_093100
    past_0935 = t > _TIME_093500
    return in_moo, in_post_open, past_0931, past_0935


def raise_exit_failed_fact(
    deps: ExitRouterDeps,
    key: PositionKey,
    session_date: date,
    now_ns: int,
) -> None:
    """Publish `EXIT_EXECUTION_FAILED` (`HUMAN_ACK`, `EXIT_ONLY`) to `HealthFactStore`."""
    deps.facts.raise_fact(
        HealthFactWrite(
            kind=HealthFactKind.EXIT_EXECUTION_FAILED,
            scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=key.symbol),
            owner=FactOwner.NAUTILUS_EXIT,
            detail=HealthDetailCode.TICKET_TERMINAL_OR_CANCEL_STUCK,
            clear_policy=ClearPolicyKind.HUMAN_ACK,
            observed_session=session_date,
            observed_at_ns=now_ns,
        )
    )


def _notify_broker_truth_refresh_from_facts(facts: object, reason: str) -> None:
    raw_dsn = str(getattr(facts, "_dsn", "") or "").strip()
    if not raw_dsn.lower().startswith(("postgresql://", "postgres://")):
        return
    try:
        with closing(psycopg2.connect(raw_dsn, connect_timeout=2)) as conn, conn, conn.cursor() as cur:
            cur.execute("SELECT pg_notify('broker_truth_refresh', %s)", (reason,))
    except Exception as exc:
        _log.warning("Failed sending NOTIFY broker_truth_refresh (%s): %s", reason, exc)


def raise_unexpected_short_fact(
    deps: ExitRouterDeps,
    key: PositionKey,
    session_date: date,
    now_ns: int,
) -> None:
    """Publish `EXIT_EXECUTION_FAILED(NEGATIVE_BROKER_POSITION)` under `NAUTILUS_EXIT` (never overwrite `GO_PROJECTOR`)."""
    deps.facts.raise_fact(
        HealthFactWrite(
            kind=HealthFactKind.EXIT_EXECUTION_FAILED,
            scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=key.symbol),
            owner=FactOwner.NAUTILUS_EXIT,
            detail=HealthDetailCode.NEGATIVE_BROKER_POSITION,
            clear_policy=ClearPolicyKind.HUMAN_ACK,
            observed_session=session_date,
            observed_at_ns=now_ns,
        )
    )
    _notify_broker_truth_refresh_from_facts(deps.facts, f"exit_unexpected_short:{key.symbol}")


def raise_reconciliation_mismatch_fact(
    deps: ExitRouterDeps,
    key: PositionKey,
    session_date: date,
    now_ns: int,
) -> None:
    """Publish symbol-scoped `EXIT_EXECUTION_FAILED` under `NAUTILUS_EXIT` (never overwrite `GO_PROJECTOR`)."""
    deps.facts.raise_fact(
        HealthFactWrite(
            kind=HealthFactKind.EXIT_EXECUTION_FAILED,
            scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=key.symbol),
            owner=FactOwner.NAUTILUS_EXIT,
            detail=HealthDetailCode.SNAPSHOT_DIFF_PERSISTENT,
            clear_policy=ClearPolicyKind.HUMAN_ACK,
            observed_session=session_date,
            observed_at_ns=now_ns,
        )
    )


def surviving_lot_stop_target(
    ticket: ExitTicket,
    open_lots: tuple[LotView, ...],
    broker_qty: Decimal,
) -> tuple[Decimal, Decimal] | None:
    """Compute `(qty_to_protect, stop_price)` for surviving managed lots (I-X3)."""
    _ = ticket
    if broker_qty <= Decimal(0):
        return None
    surviving = [lv for lv in open_lots if lv.open_qty > Decimal(0)]
    if not surviving:
        return None
    remaining_qty = sum((lv.open_qty for lv in surviving), Decimal(0))
    if remaining_qty <= Decimal(0):
        return None
    qty_to_arm = min(broker_qty, remaining_qty)
    stop_price = min(lv.current_stop for lv in surviving)
    return qty_to_arm, quantize_rule_612(stop_price)


def _cancel_open_orders_for_key(
    broker: ExitBrokerAdapter,
    key: PositionKey,
    open_orders: Sequence[object],
) -> None:
    for open_ord in open_orders:
        if getattr(open_ord, "remaining_qty", Decimal(0)) > Decimal(0):
            broker.cancel_order(
                key,
                getattr(open_ord, "venue_order_id", ""),
                getattr(open_ord, "client_order_id", ""),
            )


def _resolve_orphan_flatten_window(now: SessionInstant, halt_state: TradingHaltState) -> str | None:
    if now.is_rth_open and halt_state == TradingHaltState.TRADING_NORMAL:
        return "RTH"
    if moo_window_flags(now.now_et)[0] and halt_state != TradingHaltState.HALTED_OR_PAUSED:
        return "MOO"
    return None


def _matches_orphan_mode(order: object, mode: str) -> bool:
    otype = str(getattr(order, "order_type", "") or "").strip().lower()
    tif = str(getattr(order, "time_in_force", "") or "").strip().lower()
    return (otype == "moo" or tif == "opg") if mode == "MOO" else (otype == "market" and tif != "opg")


def _is_own_inflight_orphan_sell(order: object, own_prefix: str, mode: str) -> bool:
    cid = str(getattr(order, "client_order_id", "") or "")
    side = str(getattr(order, "side", "") or "").strip().lower()
    status_l = str(getattr(order, "status", "") or "").strip().lower()
    if not cid.startswith(own_prefix) or side != "sell":
        return False
    if status_l in TERMINAL_BROKER_ORDER_STATUSES or status_l == "pending_cancel":
        return False
    return _matches_orphan_mode(order, mode)


def _active_orphan_orders(open_orders: Sequence[object]) -> list[object]:
    return [
        o for o in open_orders
        if getattr(o, "remaining_qty", Decimal(0)) > Decimal(0)
        and str(getattr(o, "status", "") or "").strip().lower() not in TERMINAL_BROKER_ORDER_STATUSES
    ]


def _resolve_existing_orphan_orders(
    broker: ExitBrokerAdapter,
    key: PositionKey,
    active_orders: Sequence[object],
    own_prefix: str,
    mode: str,
) -> bool | None:
    if not active_orders:
        return None
    own_inflight = [o for o in active_orders if _is_own_inflight_orphan_sell(o, own_prefix, mode)]
    if own_inflight:
        other_orders = [o for o in active_orders if o not in own_inflight]
        if not other_orders:
            return True
        _cancel_open_orders_for_key(broker, key, other_orders)
        return False
    _cancel_open_orders_for_key(broker, key, active_orders)
    return False


def execute_orphan_flatten(
    broker: ExitBrokerAdapter,
    deps: ExitRouterDeps,
    key: PositionKey,
    orphan_qty: Decimal,
    now: SessionInstant,
) -> bool:
    """Two-phase idempotent orphan flatten: preserve matching in-flight `of-*` sell, cancel conflicts, else submit."""
    probe = deps.probe.probe(key)
    if probe.broker_qty < Decimal(0):
        raise_unexpected_short_fact(deps, key, now.trading_session, now.now_ns)
        return False
    target_qty = min(orphan_qty, probe.broker_qty)
    if target_qty <= Decimal(0):
        return True
    mode = _resolve_orphan_flatten_window(now, probe.halt_state)
    if mode is None:
        return False
    sym_tag = key.symbol.upper()[:10]
    own_prefix = f"of-{sym_tag}-{now.trading_session.strftime('%y%m%d')}-"
    existing_verdict = _resolve_existing_orphan_orders(
        broker, key, _active_orphan_orders(probe.open_orders), own_prefix, mode
    )
    if existing_verdict is not None:
        return existing_verdict
    cid_hash = hashlib.sha256(f"{key.symbol.upper()}:{now.trading_session.isoformat()}:{now.now_ns}".encode()).hexdigest()[:12]
    cid = f"{own_prefix}{cid_hash}"
    submit_fn = broker.submit_market_sell if mode == "RTH" else broker.submit_moo_sell
    return submit_fn(key, target_qty, cid).status == OrderSubmitStatus.ACCEPTED


def _order_needs_cancel(order: BrokerOpenOrderView, own_cids: set[str], pending_cids: set[str]) -> bool:
    status_l = str(order.status).strip().lower()
    if status_l in TERMINAL_BROKER_ORDER_STATUSES:
        return False
    rem_dec = order.remaining_qty if isinstance(order.remaining_qty, Decimal) else Decimal(str(order.remaining_qty))
    if rem_dec <= Decimal(0):
        return False
    cid = str(order.client_order_id)
    return (not cid) or (cid in pending_cids) or (cid not in own_cids)


def has_open_orders_to_cancel(
    ticket: ExitTicket,
    pending_cancel_cids: tuple[str, ...],
    open_orders: tuple[BrokerOpenOrderView, ...],
) -> bool:
    """Return True if any open non-exit or pending-cancel order still has remaining qty."""
    own_cids = set(ticket.broker_client_order_ids)
    pending_cids = set(pending_cancel_cids)
    return any(_order_needs_cancel(order, own_cids, pending_cids) for order in open_orders)


def _batch_open_qty_for_ticket(sm: object, ticket: ExitTicket) -> Decimal | None:
    ctx = getattr(sm, "_ctx", None)
    if ctx is None or not ticket.lot_ids:
        return None
    open_lots = query_open_lots(ctx.deps.lots, ctx.book, ticket.position_key)
    lot_set = set(ticket.lot_ids)
    return sum((lv.open_qty for lv in open_lots if lv.lot in lot_set and lv.open_qty > Decimal(0)), Decimal(0))


def retry_pending_cids_and_non_exit(
    sm: object,
    broker: object,
    ticket: ExitTicket,
    rt: object,
    probe: object,
) -> None:
    """Retry cancel on pending `pending_cancel_cids` via `cancel_order_tracked` (fence-checked) and non-exit orders."""
    _ = broker
    if not isinstance(probe, BrokerProbeResult):
        return
    if (batch_open := _batch_open_qty_for_ticket(sm, ticket)) is not None and batch_open <= Decimal(0):
        return
    ctx = getattr(sm, "_ctx", None)
    if ctx is None:
        return
    from ._exit_router_rearm import cancel_order_tracked

    pending_set = set(rt.pending_cancel_cids)
    for order in probe.open_orders:
        if order.client_order_id in pending_set and order.remaining_qty > Decimal(0):
            cancel_order_tracked(ctx, ticket.position_key, order.venue_order_id, order.client_order_id)
    sm.cancel_non_exit_orders(probe, ticket, rt)


def decrement_lot_views(
    open_lots: tuple[LotView, ...],
    ticket: ExitTicket,
    qty: Decimal,
) -> tuple[LotView, ...]:
    """Decrement `open_qty` across `ticket.lot_ids` in FIFO order for non-queryable lot ledgers."""
    from dataclasses import replace

    if qty <= Decimal(0) or not ticket.lot_ids:
        return open_lots
    rem = qty
    out: list[LotView] = []
    for lv in open_lots:
        if rem > Decimal(0) and lv.lot in ticket.lot_ids and lv.open_qty > Decimal(0):
            take = min(rem, lv.open_qty)
            out.append(replace(lv, open_qty=lv.open_qty - take))
            rem -= take
        else:
            out.append(lv)
    return tuple(out)


def refresh_open_lots_after_fill(
    lots: LotLedgerPort,
    book: LivePositionBookPort | None,
    open_lots: tuple[LotView, ...],
    ticket: ExitTicket,
    apply_qty: Decimal,
) -> tuple[LotView, ...]:
    """Refresh `open_lots` from queryable ledger or decrement local snapshot after applying fill."""
    if isinstance(lots, OpenLotsQueryable):
        return query_open_lots(lots, book, ticket.position_key)
    return decrement_lot_views(open_lots, ticket, apply_qty)
