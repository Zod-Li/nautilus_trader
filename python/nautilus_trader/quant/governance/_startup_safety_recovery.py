"""LRC-A §3.3 rule-6 startup safety recovery sequence."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Callable
from typing import Protocol

from quant_kernel.contracts import ClearPolicyKind
from quant_kernel.contracts import Environment
from quant_kernel.contracts import FactOwner
from quant_kernel.contracts import HealthDetailCode
from quant_kernel.contracts import HealthFactKind
from quant_kernel.contracts import HealthFactStore
from quant_kernel.contracts import HealthFactWrite
from quant_kernel.contracts import HealthScope
from quant_kernel.contracts import ManagementClass
from quant_kernel.contracts import ScopeKind

from nautilus_trader.quant.contracts import BookPosition
from nautilus_trader.quant.contracts import BrokerPositionProbe
from nautilus_trader.quant.contracts import CorporateActionAdjustment
from nautilus_trader.quant.contracts import ExitTicket
from nautilus_trader.quant.contracts import LivePositionBookPort
from nautilus_trader.quant.contracts import LotLedgerPort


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


@dataclass(frozen=True, slots=True)
class StartupSafetyRecoveryReport:
    """Structured outcome of `StartupSafetyRecoveryCoordinator.run`."""

    recovered_tickets: tuple[ExitTicket, ...]
    orphan_symbols: tuple[str, ...]
    unexpected_short_symbols: tuple[str, ...]
    applied_corporate_actions: int
    verified_managed_symbols: tuple[str, ...]


def _extract_cache_order_ids(cache: object | None) -> tuple[set[str], set[str]]:
    venue_ids: set[str] = set()
    client_ids: set[str] = set()
    if cache is None:
        return venue_ids, client_ids
    orders_open_fn = getattr(cache, "orders_open", None)
    if not callable(orders_open_fn):
        return venue_ids, client_ids
    raw_orders = orders_open_fn()
    if not isinstance(raw_orders, (list, tuple)):
        return venue_ids, client_ids
    for order in raw_orders:
        vid = getattr(order, "venue_order_id", None)
        cid = getattr(order, "client_order_id", None)
        if vid is not None and str(vid).strip():
            venue_ids.add(str(vid).strip())
        if cid is not None and str(cid).strip():
            client_ids.add(str(cid).strip())
    return venue_ids, client_ids


class StartupSafetyRecoveryCoordinator:
    """Executes the ordered startup recovery sequence from LRC-A §3.3 rule 6."""

    def __init__(self, deps: StartupSafetyRecoveryDeps) -> None:
        self._deps = deps

    def _managed_positions(self, positions: tuple[BookPosition, ...]) -> list[BookPosition]:
        return [p for p in positions if p.key.environment == self._deps.environment and p.managed_qty > Decimal(0)]

    def run(
        self,
        cache: object | None,
        session_date: date,
        now_ns: int,
        corporate_actions: tuple[CorporateActionAdjustment, ...] = (),
    ) -> StartupSafetyRecoveryReport:
        """Run startup recovery: ExitTickets -> Superset -> CA -> Anomalies -> Stops."""
        recovered = self._deps.exit_router.recover_on_startup(self._deps.environment) if self._deps.exit_router is not None else ()
        positions = self._deps.book.open_positions_now()
        self._verify_cache_open_orders_superset(cache, self._managed_positions(positions))
        applied_ca = self._apply_corporate_actions(corporate_actions)
        if applied_ca > 0:
            positions = self._deps.book.open_positions_now()
        orphan_syms, short_syms = self._report_anomalies(positions, session_date, now_ns)
        managed = self._managed_positions(positions)
        if self._deps.ensure_stop_coverage is not None:
            for pos in managed:
                self._deps.ensure_stop_coverage(pos)
        self._deps.facts.reconcile_clean_on_startup(
            FactOwner.NAUTILUS_FEED,
            (HealthFactKind.LOCAL_FEED_DISCONNECT,),
        )
        return StartupSafetyRecoveryReport(
            recovered_tickets=recovered,
            orphan_symbols=orphan_syms,
            unexpected_short_symbols=short_syms,
            applied_corporate_actions=applied_ca,
            verified_managed_symbols=tuple(p.key.symbol for p in managed),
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
                        kind=HealthFactKind.UNEXPECTED_SHORT,
                        scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=pos.key.symbol),
                        owner=FactOwner.NAUTILUS_EXIT,
                        detail=HealthDetailCode.NEGATIVE_BROKER_POSITION,
                        clear_policy=ClearPolicyKind.HUMAN_ACK,
                        observed_session=session_date,
                        observed_at_ns=now_ns,
                    )
                )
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
    ) -> None:
        if not managed_positions:
            return
        if cache is None:
            raise StartupOrderSupersetMismatchError(
                "Cache is required to verify open-order superset for managed positions"
            )
        cache_vids, cache_cids = _extract_cache_order_ids(cache)
        for pos in managed_positions:
            self._verify_symbol_orders_in_cache(pos, cache_vids, cache_cids)

    def _verify_symbol_orders_in_cache(
        self,
        pos: BookPosition,
        cache_vids: set[str],
        cache_cids: set[str],
    ) -> None:
        probe = self._deps.probe.probe(pos.key)
        for order in probe.open_orders:
            if order.remaining_qty <= Decimal(0):
                continue
            vid = order.venue_order_id.strip()
            cid = order.client_order_id.strip()
            if (vid and vid in cache_vids) or (cid and cid in cache_cids):
                continue
            raise StartupOrderSupersetMismatchError(
                f"Nautilus Cache missing live broker open order for {pos.key.symbol}: "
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
