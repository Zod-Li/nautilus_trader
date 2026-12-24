"""LRC-A §3.3 rule-6 startup safety recovery sequence."""

from __future__ import annotations

import logging
from contextlib import closing
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Callable
from typing import Protocol

import psycopg2
from quant_kernel.contracts import ClearPolicyKind
from quant_kernel.contracts import Environment
from quant_kernel.contracts import FactOwner
from quant_kernel.contracts import HealthDetailCode
from quant_kernel.contracts import HealthFactKind
from quant_kernel.contracts import HealthFactStore
from quant_kernel.contracts import HealthFactWrite
from quant_kernel.contracts import HealthScope
from quant_kernel.contracts import ManagementClass
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import ScopeKind

from nautilus_trader.quant.contracts import BookPosition
from nautilus_trader.quant.contracts import BrokerPositionProbe
from nautilus_trader.quant.contracts import CorporateActionAdjustment
from nautilus_trader.quant.contracts import ExitStatus
from nautilus_trader.quant.contracts import ExitTicket
from nautilus_trader.quant.contracts import LivePositionBookPort
from nautilus_trader.quant.contracts import LotLedgerPort


logger = logging.getLogger(__name__)
_ACTIVE_EXECUTION_STATUSES: frozenset[ExitStatus] = frozenset(
    {
        ExitStatus.CANCELING_OPEN_ORDERS,
        ExitStatus.SUBMITTED_MOO,
        ExitStatus.SUBMITTED_MARKET,
    }
)


class StartupOrderSupersetMismatchError(RuntimeError):
    """Raised when Nautilus Cache open orders are NOT a superset of broker open orders."""


class StartupExitRecoveryPort(Protocol):
    """Minimal exit recovery interface on `ExitRouter`."""

    def recover_on_startup(self, env: Environment) -> tuple[ExitTicket, ...]:
        """Recover non-terminal exit tickets for `env`."""
        ...


@dataclass(frozen=True, slots=True)
class StartupSafetyRecoveryDeps:
    """Collaborators required for the ordered LRC-A startup safety recovery sequence."""

    environment: Environment
    book: LivePositionBookPort
    probe: BrokerPositionProbe
    lots: LotLedgerPort
    facts: HealthFactStore
    exit_router: StartupExitRecoveryPort | None = None
    ensure_stop_coverage: Callable[[BookPosition], None] | None = None
    replace_split_stops: Callable[[CorporateActionAdjustment], None] | None = None
    notify_broker_truth_refresh: Callable[[str], None] | None = None


@dataclass(frozen=True, slots=True)
class StartupSafetyRecoveryReport:
    """Structured outcome of `StartupSafetyRecoveryCoordinator.run`."""

    recovered_tickets: tuple[ExitTicket, ...]
    orphan_symbols: tuple[str, ...]
    unexpected_short_symbols: tuple[str, ...]
    applied_corporate_actions: int
    verified_managed_symbols: tuple[str, ...]


def _collect_order_ids_into(
    raw_orders: object,
    venue_ids: set[str],
    client_ids: set[str],
) -> None:
    if not isinstance(raw_orders, (list, tuple)):
        return
    for order in raw_orders:
        vid = order.venue_order_id if hasattr(order, "venue_order_id") else None
        cid = order.client_order_id if hasattr(order, "client_order_id") else None
        if vid is not None and str(vid).strip():
            venue_ids.add(str(vid).strip())
        if cid is not None and str(cid).strip():
            client_ids.add(str(cid).strip())


def _extract_cache_order_ids(cache: object | None) -> tuple[set[str], set[str]]:
    venue_ids: set[str] = set()
    client_ids: set[str] = set()
    if cache is None:
        return venue_ids, client_ids
    for method_name in ("orders_open", "orders_inflight"):
        fetch_fn = getattr(cache, method_name, None)
        if callable(fetch_fn):
            _collect_order_ids_into(fetch_fn(), venue_ids, client_ids)
    return venue_ids, client_ids


class StartupSafetyRecoveryCoordinator:
    """Executes the ordered startup recovery sequence from LRC-A §3.3 rule 6."""

    def __init__(self, deps: StartupSafetyRecoveryDeps) -> None:
        self._deps = deps

    def _managed_positions(self, positions: tuple[BookPosition, ...]) -> list[BookPosition]:
        return [p for p in positions if p.key.environment == self._deps.environment and p.managed_qty > Decimal(0)]

    def _non_terminal_exit_keys(self) -> tuple[PositionKey, ...]:
        router = self._deps.exit_router
        if router is None:
            return ()
        keys_fn = getattr(router, "non_terminal_ticket_keys", None)
        if callable(keys_fn):
            return tuple(keys_fn(self._deps.environment))
        journal = getattr(getattr(router, "_deps", None), "journal", None)
        load_fn = getattr(journal, "load_non_terminal", None)
        if callable(load_fn):
            return tuple(dict.fromkeys(t.position_key for t in load_fn(self._deps.environment)))
        return ()

    def _has_active_execution_ticket(
        self,
        key: PositionKey,
        recovered_active_keys: frozenset[PositionKey],
    ) -> bool:
        if key in recovered_active_keys:
            return True
        fn = getattr(self._deps.exit_router, "has_active_execution_ticket", None)
        return bool(fn(key)) if callable(fn) else False

    def _notify_broker_truth_refresh(self, symbol: str) -> None:
        if self._deps.notify_broker_truth_refresh is not None:
            self._deps.notify_broker_truth_refresh(symbol)
            return
        dsn = next(
            (
                str(raw).strip()
                for obj in (self._deps.facts, self._deps.book, self._deps.lots)
                if (raw := getattr(obj, "_dsn", None))
                and str(raw).strip().lower().startswith(("postgresql://", "postgres://"))
            ),
            "",
        )
        if not dsn:
            return
        try:
            with closing(psycopg2.connect(dsn, connect_timeout=2)) as conn, conn, conn.cursor() as cur:
                cur.execute("SELECT pg_notify('broker_truth_refresh', %s)", (f"startup_short:{symbol}",))
        except Exception as exc:
            logger.warning("Failed sending NOTIFY broker_truth_refresh for %s: %s", symbol, exc)

    @staticmethod
    def _extract_router_cids(recovered: tuple[ExitTicket, ...]) -> frozenset[str]:
        return frozenset(cid.strip() for t in recovered for cid in t.broker_client_order_ids if cid and cid.strip())

    def _ensure_managed_stop_coverage(self, managed: list[BookPosition], recovered: tuple[ExitTicket, ...]) -> None:
        if self._deps.ensure_stop_coverage is None:
            return
        active_exec_keys = frozenset(t.position_key for t in recovered if t.status in _ACTIVE_EXECUTION_STATUSES)
        for pos in managed:
            if not self._has_active_execution_ticket(pos.key, active_exec_keys):
                self._deps.ensure_stop_coverage(pos)

    def run(
        self,
        cache: object | None,
        session_date: date,
        now_ns: int,
        corporate_actions: tuple[CorporateActionAdjustment, ...] = (),
    ) -> StartupSafetyRecoveryReport:
        """Run startup recovery (LRC-A §3.3 rule 6): ExitTickets -> Superset -> CA -> Anomalies -> Stops -> CleanFeed."""
        recovered = self._deps.exit_router.recover_on_startup(self._deps.environment) if self._deps.exit_router is not None else ()
        positions = self._deps.book.open_positions_now()
        self._verify_cache_open_orders_superset(
            cache, self._managed_positions(positions), extra_keys=self._non_terminal_exit_keys(), router_cids=self._extract_router_cids(recovered),
        )
        applied_ca = self._apply_corporate_actions(corporate_actions)
        if applied_ca > 0:
            positions = self._deps.book.open_positions_now()
        orphan_syms, short_syms = self._report_anomalies(positions, session_date, now_ns)
        managed = self._managed_positions(positions)
        self._ensure_managed_stop_coverage(managed, recovered)
        self._deps.facts.reconcile_clean_on_startup(FactOwner.NAUTILUS_FEED, (HealthFactKind.LOCAL_FEED_DISCONNECT,))
        return StartupSafetyRecoveryReport(
            recovered_tickets=recovered, orphan_symbols=orphan_syms, unexpected_short_symbols=short_syms,
            applied_corporate_actions=applied_ca, verified_managed_symbols=tuple(p.key.symbol for p in managed),
        )

    def _report_anomalies(
        self,
        positions: tuple[BookPosition, ...],
        session_date: date,
        now_ns: int,
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        orphans: list[str] = []
        shorts: list[str] = []
        for pos in positions:
            if pos.key.environment != self._deps.environment:
                continue
            if pos.broker_qty < Decimal(0):
                shorts.append(pos.key.symbol)
                self._deps.facts.raise_fact(
                    HealthFactWrite(
                        kind=HealthFactKind.EXIT_EXECUTION_FAILED,
                        scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=pos.key.symbol),
                        owner=FactOwner.NAUTILUS_EXIT,
                        detail=HealthDetailCode.NEGATIVE_BROKER_POSITION,
                        clear_policy=ClearPolicyKind.HUMAN_ACK,
                        observed_session=session_date,
                        observed_at_ns=now_ns,
                    )
                )
                self._notify_broker_truth_refresh(pos.key.symbol)
            elif pos.management == ManagementClass.ORPHAN:
                orphans.append(pos.key.symbol)
                self._deps.facts.raise_fact(
                    HealthFactWrite(
                        kind=HealthFactKind.ORPHAN_POSITION,
                        scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=pos.key.symbol),
                        owner=FactOwner.NAUTILUS_EXIT,
                        detail=HealthDetailCode.UNDECLARED_BROKER_SURPLUS,
                        clear_policy=ClearPolicyKind.HUMAN_ACK,
                        observed_session=session_date,
                        observed_at_ns=now_ns,
                    )
                )
        return tuple(orphans), tuple(shorts)

    def _verify_cache_open_orders_superset(
        self,
        cache: object | None,
        managed_positions: list[BookPosition],
        extra_keys: tuple[PositionKey, ...] = (),
        router_cids: frozenset[str] = frozenset(),
    ) -> None:
        keys_to_verify = list(dict.fromkeys([*(p.key for p in managed_positions), *extra_keys]))
        if not keys_to_verify:
            return
        if cache is None:
            raise StartupOrderSupersetMismatchError(
                "Cache is required to verify open-order superset for managed positions and active exit tickets"
            )
        cache_vids, cache_cids = _extract_cache_order_ids(cache)
        allowed_cids = cache_cids | router_cids
        for key in keys_to_verify:
            self._verify_key_orders_in_cache(key, cache_vids, allowed_cids)

    def _verify_key_orders_in_cache(
        self,
        key: PositionKey,
        cache_vids: set[str],
        cache_cids: set[str],
    ) -> None:
        probe = self._deps.probe.probe(key)
        for order in probe.open_orders:
            if order.remaining_qty <= Decimal(0):
                continue
            vid = order.venue_order_id.strip()
            cid = order.client_order_id.strip()
            if (vid and vid in cache_vids) or (cid and cid in cache_cids):
                continue
            raise StartupOrderSupersetMismatchError(
                f"Nautilus Cache missing live broker open order for {key.symbol}: "
                f"venue_order_id={vid!r} client_order_id={cid!r}"
            )

    def _apply_corporate_actions(
        self,
        adjustments: tuple[CorporateActionAdjustment, ...],
    ) -> int:
        applied = 0
        for adj in adjustments:
            changed = self._deps.lots.apply_corporate_action(adj)
            if changed is False:
                continue
            if self._deps.replace_split_stops is not None:
                self._deps.replace_split_stops(adj)
            applied += 1
        return applied
