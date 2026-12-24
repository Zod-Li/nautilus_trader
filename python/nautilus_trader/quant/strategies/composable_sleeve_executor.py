"""Composable sleeve singleton strategy implementing LRC-C §3.3 Phase-A/Phase-B execution."""

from __future__ import annotations

import logging
import time as monotonic_time
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import replace
from datetime import time
from decimal import Decimal
from typing import Any
from typing import Protocol

from quant_kernel.contracts import AccountSettlementMode
from quant_kernel.contracts import ExitAndStopKind
from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ExitTiming
from quant_kernel.contracts import LotId
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import OrderClass
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import permits

from nautilus_trader.config import StrategyConfig
from nautilus_trader.model import Bar
from nautilus_trader.model import StrategyId
from nautilus_trader.quant.contracts.control_intent import ExecutionLeaseGuardPort
from nautilus_trader.quant.contracts.directive import CarryOverDecision
from nautilus_trader.quant.contracts.directive import ComposableSleeveConfig
from nautilus_trader.quant.contracts.directive import ExitAlphaDecayCarryOver
from nautilus_trader.quant.contracts.directive import ExitCircuitCarryOver
from nautilus_trader.quant.contracts.directive import ExitHorizonCarryOver
from nautilus_trader.quant.contracts.directive import ExitThesisSevereCarryOver
from nautilus_trader.quant.contracts.directive import HoldCarryOver
from nautilus_trader.quant.contracts.directive import LockedEntryItem
from nautilus_trader.quant.contracts.directive import SleeveRebalanceDirective
from nautilus_trader.quant.contracts.directive import TightenStopCarryOver
from nautilus_trader.quant.contracts.directive import TrimRebalanceCarryOver
from nautilus_trader.quant.contracts.ports import BrokerPositionProbe
from nautilus_trader.quant.contracts.ports import ExitStatus
from nautilus_trader.quant.contracts.ports import ExitTicket
from nautilus_trader.quant.contracts.ports import LotLedgerPort
from nautilus_trader.quant.contracts.ports import ProbeUnavailable
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.ports import TradingHaltState
from nautilus_trader.quant.contracts.position_book import BookPosition
from nautilus_trader.quant.contracts.position_book import LivePositionBookPort
from nautilus_trader.quant.contracts.position_book import LotView
from nautilus_trader.quant.strategies._composable_sleeve_helpers import AdverseDropStatus
from nautilus_trader.quant.strategies._composable_sleeve_helpers import PhaseBDispatchOutcome
from nautilus_trader.quant.strategies._composable_sleeve_helpers import PortfolioBuyingPowerLedger
from nautilus_trader.quant.strategies._composable_sleeve_helpers import (
    apply_sleeve_live_account_bp_guard,
)
from nautilus_trader.quant.strategies._composable_sleeve_helpers import clamp_wide_disaster_stop
from nautilus_trader.quant.strategies._composable_sleeve_helpers import (
    credit_settled_proceeds_for_sleeve,
)
from nautilus_trader.quant.strategies._composable_sleeve_helpers import evaluate_adverse_drop
from nautilus_trader.quant.strategies._composable_sleeve_helpers import normalize_dispatch_outcome
from nautilus_trader.quant.strategies._composable_sleeve_helpers import phase_b_bp_reservation_usd
from nautilus_trader.quant.strategies._composable_sleeve_helpers import (
    prefetch_probes_concurrent as _prefetch_probes_concurrent,
)
from nautilus_trader.quant.strategies._composable_sleeve_helpers import (
    session_instant_from_bar as _session_instant_from_bar,
)
from nautilus_trader.quant.strategies._sleeve_symbol_slots import SleeveSymbolSlotManager
from nautilus_trader.quant.strategies.composable_sleeve_archetype import (
    ComposableSleeveArchetypeConfig as ComposableSleeveArchetypeConfig,
)
from nautilus_trader.quant.strategies.composable_sleeve_archetype import (
    ComposableSleeveArchetypeStrategy as ComposableSleeveArchetypeStrategy,
)
from nautilus_trader.trading import Strategy


_log = logging.getLogger(__name__)
_PHASE_B_RELEASE_ET = time(9, 45, 0)
_CLOCK_DISPATCH_INTERVAL_NS = 5_000_000_000
_HALT_PROBE_TTL_SECS = 15.0
_TERMINAL_EXIT_STATUSES: frozenset[ExitStatus] = frozenset(
    {
        ExitStatus.FILLED,
        ExitStatus.NOOP_ALREADY_FLAT,
        ExitStatus.NOOP_BROKER_STOP_WORKING,
        ExitStatus.FAILED_TERMINAL,
    }
)


class SleeveExitRouterPort(Protocol):
    """Exit router interface used by `ComposableSleeveStrategy`."""

    def submit(self, intent: ExitIntent) -> ExitTicket:
        """Submit or coalesce an `ExitIntent`."""
        ...


@dataclass(frozen=True, slots=True)
class PhaseBDispatchOrder:
    """Approved Phase-B waterfilled entry dispatch ready for execution."""

    item: LockedEntryItem
    effective_stop_price: Decimal
    chandelier_enabled: bool
    adverse_drop_floor_price: Decimal | None


@dataclass(frozen=True, slots=True)
class PhaseBWaterfillResult:
    """Deterministic outcome of Phase-B buying-power waterfilling."""

    dispatches: tuple[PhaseBDispatchOrder, ...]
    aborted_adverse_drop_symbols: tuple[str, ...]
    deferred_symbols: tuple[str, ...]
    remaining_buying_power_usd: Decimal


@dataclass(frozen=True, slots=True)
class ComposableSleeveDeps:
    """Collaborators injected into `ComposableSleeveStrategy`."""

    book: LivePositionBookPort
    lots: LotLedgerPort
    exit_router: SleeveExitRouterPort
    probe: BrokerPositionProbe
    lease_guard: ExecutionLeaseGuardPort | None = None
    stop_tightener: Callable[[PositionKey, LotId, Decimal], bool | None] | None = None
    settlement_mode: AccountSettlementMode = AccountSettlementMode.ZERO_LEVERAGE_MARGIN_ACCOUNT
    buying_power_ledger: PortfolioBuyingPowerLedger | None = None
    cash_reserve_pct: Decimal = Decimal(0)


class ComposableSleeveStrategy(Strategy):
    """`1 Sleeve = 1 Strategy` singleton executing Phase-A exits and Phase-B waterfilling."""

    def __new__(
        cls,
        config: ComposableSleeveConfig,
        deps: ComposableSleeveDeps,
    ) -> ComposableSleeveStrategy:
        strat_cfg = StrategyConfig(strategy_id=StrategyId(f"SLEEVE-{config.sleeve_id.value}"))
        return super().__new__(cls, strat_cfg)

    def __init__(
        self,
        config: ComposableSleeveConfig,
        deps: ComposableSleeveDeps,
    ) -> None:
        super().__init__(StrategyConfig(strategy_id=StrategyId(f"SLEEVE-{config.sleeve_id.value}")))
        self._config = config
        self._deps = deps
        self._slot_manager = SleeveSymbolSlotManager(self)
        self._pinned_fence_epoch: int | None = (
            deps.lease_guard.current_fence_epoch() if deps.lease_guard is not None else None
        )
        self._warmed_positions: dict[PositionKey, BookPosition] = {}
        self._lot_index: dict[LotId, tuple[PositionKey, LotView]] = {}
        self._chandelier_enabled: bool = False
        self._active_directive: SleeveRebalanceDirective | None = None
        self._active_session_date: object | None = None
        self._pending_phase_a_tickets: dict[str, ExitTicket] = {}
        self._phase_a_ticket_to_pos: dict[str, str] = {}
        self._settled_phase_a_keys: set[str] = set()
        self._released_buying_power: Decimal = Decimal(0)
        self._mode_decision: ModeDecision | None = None
        self._dispatched_entry_ids: set[str] = set()
        self._entry_executor: Callable[[PhaseBDispatchOrder, SessionInstant], object] | None = None
        self._symbol_executors: dict[
            str, Callable[[PhaseBDispatchOrder, SessionInstant], PhaseBDispatchOutcome | bool]
        ] = {}
        self._last_clock_dispatch_ns: int = 0
        self._last_settled_credit_ns: int = 0
        self._deferred_phase_a_trims: list[tuple[PositionKey, LotView, Decimal]] = []
        self._halt_probe_cache: dict[str, tuple[float, bool]] = {}

    def bind_mode_decision(self, decision: ModeDecision | None) -> None:
        """Bind active `ModeDecision` controlling Phase-B entry admission."""
        self._mode_decision = decision

    def bind_entry_executor(
        self,
        executor: Callable[[PhaseBDispatchOrder, SessionInstant], object] | None,
    ) -> None:
        """Bind optional Phase-B order submission callback for non-kernel hosts."""
        self._entry_executor = executor

    def register_symbol_executor(
        self,
        symbol: str,
        executor: Callable[[PhaseBDispatchOrder, SessionInstant], PhaseBDispatchOutcome | bool],
    ) -> None:
        """Bind a per-symbol strategy executor (sole Phase-B entry authority)."""
        self._symbol_executors[symbol.strip().upper()] = executor

    def reset_symbol_executors(
        self,
        executors: Mapping[str, Callable[[PhaseBDispatchOrder, SessionInstant], PhaseBDispatchOutcome | bool]] | None = None,
    ) -> None:
        """Replace registered per-symbol executors cleanly across daily rollover."""
        self._symbol_executors.clear()
        if executors:
            for sym, fn in executors.items():
                self.register_symbol_executor(sym, fn)

    def clear_active_directive(self) -> None:
        """Retire active directive state without unmounting the sleeve singleton."""
        self._active_directive = None
        self._active_session_date = None
        self._pending_phase_a_tickets.clear()
        self._phase_a_ticket_to_pos.clear()
        self._settled_phase_a_keys.clear()
        self._dispatched_entry_ids.clear()
        self._released_buying_power = Decimal(0)
        self._last_clock_dispatch_ns = 0
        self._deferred_phase_a_trims.clear()

    def _retry_deferred_phase_a_trims(self, now: SessionInstant) -> None:
        if not self._deferred_phase_a_trims:
            return
        pending, self._deferred_phase_a_trims = list(self._deferred_phase_a_trims), []
        for key, lot_view, trim_qty in pending:
            if (ticket := self._submit_trim_fifo(key, lot_view, trim_qty, now)) is not None:
                self._phase_a_ticket_to_pos[ticket.ticket_id] = self._pos_key_str(ticket.position_key)
                if ticket.status not in _TERMINAL_EXIT_STATUSES:
                    self._pending_phase_a_tickets[ticket.ticket_id] = ticket

    def on_clock_tick(self, now: SessionInstant) -> PhaseBWaterfillResult | None:
        """Drive deferred Phase-A trim retries and Phase-B entry release (5s throttle, independent of bars)."""
        if self._active_directive is None:
            return None
        if self._deferred_phase_a_trims:
            self._retry_deferred_phase_a_trims(now)
        if self._has_blocking_phase_a_pending():
            return None
        if now.now_et.time() < _PHASE_B_RELEASE_ET or not now.is_rth_open:
            return None
        if self._last_clock_dispatch_ns > 0 and (now.now_ns - self._last_clock_dispatch_ns) < _CLOCK_DISPATCH_INTERVAL_NS:
            return None
        self._last_clock_dispatch_ns = now.now_ns
        return self._execute_phase_b_if_ready(now)

    def apply_sleeve_directive(
        self, directive: SleeveRebalanceDirective, now: SessionInstant, released_buying_power_usd: Decimal = Decimal(0),
    ) -> tuple[ExitTicket, ...]:
        """Execute Phase-A exits/trims atomically first, preserving same-session dispatched IDs on hot rebind."""
        if self._active_session_date != now.trading_session:
            self._dispatched_entry_ids.clear()
            self._settled_phase_a_keys.clear()
            self._active_session_date = now.trading_session
        self._deferred_phase_a_trims.clear()
        tickets = self.execute_phase_a(directive, now)
        self._phase_a_ticket_to_pos = {t.ticket_id: self._pos_key_str(t.position_key) for t in tickets}
        self._pending_phase_a_tickets = {t.ticket_id: t for t in tickets if t.status not in _TERMINAL_EXIT_STATUSES}
        self._released_buying_power = max(Decimal(0), released_buying_power_usd)
        self._active_directive = directive
        if not self._has_blocking_phase_a_pending():
            self._execute_phase_b_if_ready(now)
        return tickets

    @staticmethod
    def _pos_key_str(key: PositionKey) -> str:
        return f"{key.broker.value}:{key.environment.value}:{key.symbol.upper()}"

    def _related_phase_a_aliases(self, key_or_ticket_id: PositionKey | str, settle_key: str) -> set[str]:
        aliases = {settle_key}
        for tid, pos_k in self._phase_a_ticket_to_pos.items():
            if tid == settle_key or pos_k == settle_key:
                aliases.update((tid, pos_k))
        return aliases

    def bind_settlement_mode(self, mode: AccountSettlementMode, cash_reserve_pct: Decimal | None = None) -> None:
        """Update settlement mode (and optional cash reserve pct) on reused singleton sleeve."""
        pct = self._deps.cash_reserve_pct if cash_reserve_pct is None else cash_reserve_pct
        self._deps = replace(self._deps, settlement_mode=mode, cash_reserve_pct=pct)
        if self._deps.buying_power_ledger is not None:
            self._deps.buying_power_ledger.bind_settlement_mode(mode, cash_reserve_pct=pct)

    def bind_buying_power_ledger(self, ledger: PortfolioBuyingPowerLedger | None) -> None:
        """Bind account-wide shared `PortfolioBuyingPowerLedger` across active sleeves."""
        self._deps = replace(self._deps, buying_power_ledger=ledger)

    def _credit_settled_proceeds(self, released_proceeds_usd: Decimal) -> None:
        d = self._deps
        self._released_buying_power, credit_ns = credit_settled_proceeds_for_sleeve(
            d.probe, d.settlement_mode, d.buying_power_ledger, self._released_buying_power, released_proceeds_usd,
        )
        if credit_ns is not None:
            self._last_settled_credit_ns = credit_ns

    def _pop_settled_tickets(self, key_or_ticket_id: PositionKey | str, aliases: set[str]) -> bool:
        matched = [(tid, t) for tid, t in list(self._pending_phase_a_tickets.items()) if tid == key_or_ticket_id or t.position_key == key_or_ticket_id]
        for tid, ticket in matched:
            self._pending_phase_a_tickets.pop(tid, None)
            aliases.update((tid, self._pos_key_str(ticket.position_key)))
        return bool(matched)

    def _is_phase_a_ticket_halted(self, ticket: ExitTicket) -> bool:
        now_m = monotonic_time.monotonic()
        cached = self._halt_probe_cache.get(ticket.ticket_id)
        if cached is not None and (now_m - cached[0]) < _HALT_PROBE_TTL_SECS:
            return cached[1]
        try:
            probe_res = self._deps.probe.probe(ticket.position_key)
        except ProbeUnavailable:
            return False
        halted = probe_res.halt_state is TradingHaltState.HALTED_OR_PAUSED
        self._halt_probe_cache[ticket.ticket_id] = (now_m, halted)
        return halted

    def _has_blocking_phase_a_pending(self) -> bool:
        """
        Return True only when actionable (non-halted) Phase-A tickets or trims are still open.

        Per LRC-C §3.4 (`I-C7` / `D10`), a `HALTED_OR_PAUSED` Phase-A ticket receives ZERO credit
        for uncollected proceeds, but MUST NOT deadlock Phase-B waterfilling against already-available cash.
        """
        if self._deferred_phase_a_trims:
            return True
        return any(
            not self._is_phase_a_ticket_halted(t)
            for t in self._pending_phase_a_tickets.values()
        )

    def on_phase_a_exit_settled(
        self, key_or_ticket_id: PositionKey | str, released_proceeds_usd: Decimal = Decimal(0), now: SessionInstant | None = None,
    ) -> PhaseBWaterfillResult | None:
        """Idempotently record settled Phase-A proceeds across ticket_id & PositionKey (respecting T+1 GFV)."""
        settle_key = self._pos_key_str(key_or_ticket_id) if isinstance(key_or_ticket_id, PositionKey) else str(key_or_ticket_id)
        aliases = self._related_phase_a_aliases(key_or_ticket_id, settle_key)
        if self._pop_settled_tickets(key_or_ticket_id, aliases) or not (aliases & self._settled_phase_a_keys):
            self._settled_phase_a_keys.update(aliases)
            self._credit_settled_proceeds(released_proceeds_usd)
        ready = not self._has_blocking_phase_a_pending()
        return self._execute_phase_b_if_ready(now) if (ready and now is not None) else None

    def on_start(self) -> None:
        self._slot_manager.on_parent_start()

    def on_stop(self) -> None:
        self._slot_manager.on_parent_stop()

    def on_quote(self, tick: Any) -> None:
        self._slot_manager.on_parent_quote(tick)

    def on_order_filled(self, event: Any) -> None:
        self._slot_manager.on_parent_order_filled(event)

    def on_order_accepted(self, event: Any) -> None:
        self._slot_manager.on_parent_order_event("accepted", event)

    def on_order_updated(self, event: Any) -> None:
        self._slot_manager.on_parent_order_event("updated", event)

    def on_order_rejected(self, event: Any) -> None:
        self._slot_manager.on_parent_order_event("rejected", event)

    def on_order_denied(self, event: Any) -> None:
        self._slot_manager.on_parent_order_event("denied", event)

    def on_order_canceled(self, event: Any) -> None:
        self._slot_manager.on_parent_order_event("canceled", event)

    def on_order_expired(self, event: Any) -> None:
        self._slot_manager.on_parent_order_event("expired", event)

    def on_order_modify_rejected(self, event: Any) -> None:
        self._slot_manager.on_parent_order_event("modify_rejected", event)

    def on_order_cancel_rejected(self, event: Any) -> None:
        self._slot_manager.on_parent_order_event("cancel_rejected", event)

    def on_position_opened(self, event: Any) -> None:
        self._slot_manager.on_parent_position_opened(event)

    def on_position_closed(self, event: Any) -> None:
        self._slot_manager.on_parent_position_closed(event)

    def on_bar(self, bar: Bar) -> None:
        """Forward bar to owning symbol slot and drive Phase-A retries / Phase-B release."""
        self._slot_manager.on_parent_bar(bar)
        directive = self._active_directive
        if directive is None:
            return
        has_pending = any(it.plan_item_id not in self._dispatched_entry_ids for it in directive.phase_b_entries)
        if not has_pending and not self._deferred_phase_a_trims:
            return
        now = _session_instant_from_bar(bar)
        if self._deferred_phase_a_trims:
            self._retry_deferred_phase_a_trims(now)
        if self._has_blocking_phase_a_pending():
            return
        self._execute_phase_b_if_ready(now)

    def _record_aborted_items(self, pending_items: tuple[LockedEntryItem, ...], aborted_syms: tuple[str, ...]) -> None:
        if not aborted_syms:
            return
        sym_set = set(aborted_syms)
        for item in pending_items:
            if item.symbol in sym_set:
                self._dispatched_entry_ids.add(item.plan_item_id)

    def _dispatch_with_bp_ledger(self, dispatch: PhaseBDispatchOrder, now: SessionInstant) -> Decimal:
        notional = phase_b_bp_reservation_usd(dispatch.item)
        ledger = self._deps.buying_power_ledger
        if ledger is not None and not ledger.try_reserve(notional):
            return Decimal(0)
        outcome = self._submit_phase_b_dispatch(dispatch, now)
        if outcome is PhaseBDispatchOutcome.SUBMITTED:
            self._dispatched_entry_ids.add(dispatch.item.plan_item_id)
            return notional
        if ledger is not None:
            ledger.refund(notional)
        if outcome is PhaseBDispatchOutcome.ABORTED_ADVERSE_DROP:
            self._dispatched_entry_ids.add(dispatch.item.plan_item_id)
        return Decimal(0)

    def _apply_live_account_bp_guard(self, now: SessionInstant) -> tuple[bool, Decimal]:
        bp_ctx = (self._released_buying_power, self._last_settled_credit_ns)
        ok, next_bp, next_mode, avail_bp = apply_sleeve_live_account_bp_guard(
            self._deps, now, _PHASE_B_RELEASE_ET, self._config.sleeve_id.value, bp_ctx
        )
        if next_mode is not self._deps.settlement_mode:
            self.bind_settlement_mode(next_mode)
        self._released_buying_power = next_bp
        return ok, avail_bp

    def _execute_phase_b_if_ready(self, now: SessionInstant) -> PhaseBWaterfillResult | None:
        directive = self._active_directive
        if directive is None or self._has_blocking_phase_a_pending():
            return None
        pending = tuple(it for it in directive.phase_b_entries if it.plan_item_id not in self._dispatched_entry_ids)
        if not pending:
            return None
        ok, initial_bp = self._apply_live_account_bp_guard(now)
        if not ok:
            return PhaseBWaterfillResult((), (), tuple(it.symbol for it in pending), initial_bp)
        filtered = replace(directive, phase_a_exits=(), phase_b_entries=pending)
        result = self.plan_phase_b_entries(filtered, initial_bp, now, mode_decision=self._mode_decision)
        self._record_aborted_items(pending, result.aborted_adverse_drop_symbols)
        spent = sum((self._dispatch_with_bp_ledger(d, now) for d in result.dispatches), Decimal(0))
        if self._deps.buying_power_ledger is None:
            self._released_buying_power = max(Decimal(0), initial_bp - spent)
        return result

    def _submit_phase_b_dispatch(
        self, dispatch: PhaseBDispatchOrder, now: SessionInstant
    ) -> PhaseBDispatchOutcome:
        if self._deps.lease_guard is not None and self._pinned_fence_epoch is not None:
            self._deps.lease_guard.assert_fence_epoch_current(self._pinned_fence_epoch)
        if (sym_exec := self._symbol_executors.get(dispatch.item.symbol.upper())) is not None:
            return normalize_dispatch_outcome(sym_exec(dispatch, now))
        if self._entry_executor is not None:
            return normalize_dispatch_outcome(self._entry_executor(dispatch, now))
        _log.critical(
            "ComposableSleeveStrategy(%s) has no bound per-symbol executor for %s; refusing native direct bypass",
            self._config.sleeve_id.value,
            dispatch.item.symbol,
        )
        return PhaseBDispatchOutcome.DEFERRED_NOT_READY

    @property
    def sleeve_id(self) -> object:
        """Return configured `StrategySleeveId`."""
        return self._config.sleeve_id

    @property
    def slot_manager(self) -> SleeveSymbolSlotManager:
        """Return per-symbol slot manager owned by this sleeve singleton."""
        return self._slot_manager

    @property
    def chandelier_enabled(self) -> bool:
        """Return whether 1m Chandelier ratcheting is permitted for current directive."""
        return self._chandelier_enabled

    def warmup_from_book(self) -> tuple[BookPosition, ...]:
        """Hydrate active position and lot index strictly isolated to `self._config.sleeve_id`."""
        positions = self._deps.book.open_positions_now()
        self._warmed_positions.clear()
        self._lot_index.clear()
        matched: list[BookPosition] = []
        for pos in positions:
            if (
                pos.key.broker != self._config.broker
                or pos.key.environment != self._config.environment
            ):
                continue
            owned_lots = tuple(lv for lv in pos.lots if lv.sleeve_id == self._config.sleeve_id)
            if not owned_lots:
                continue
            sleeve_pos = replace(
                pos,
                managed_qty=sum((lv.open_qty for lv in owned_lots), Decimal(0)),
                lots=owned_lots,
            )
            self._warmed_positions[pos.key] = sleeve_pos
            for lot in owned_lots:
                self._lot_index[lot.lot] = (pos.key, lot)
            matched.append(sleeve_pos)
        return tuple(matched)

    def execute_phase_a(
        self,
        directive: SleeveRebalanceDirective,
        now: SessionInstant,
    ) -> tuple[ExitTicket, ...]:
        """Apply Phase-A exits, stop ratchets, and FIFO trims before Phase-B entries."""
        if directive.sleeve_id != self._config.sleeve_id:
            raise ValueError(
                f"directive sleeve={directive.sleeve_id.value} != strategy sleeve={self._config.sleeve_id.value}"
            )
        self._chandelier_enabled = (
            directive.exit_kind == ExitAndStopKind.HORIZON_TIME_PLUS_CHANDELIER_STOP
        )
        self.warmup_from_book()
        tickets: list[ExitTicket] = []
        for decision in directive.phase_a_exits:
            ticket = self._apply_carry_over_decision(decision, now)
            if ticket is not None:
                tickets.append(ticket)
        return tuple(tickets)

    def plan_phase_b_entries(
        self, directive: SleeveRebalanceDirective, released_buying_power_usd: Decimal,
        now: SessionInstant, *, mode_decision: ModeDecision | None = None,
    ) -> PhaseBWaterfillResult:
        """Waterfill released buying power at/after `09:45 ET` across ranked Phase-B entries."""
        if directive.sleeve_id != self._config.sleeve_id:
            raise ValueError(f"directive sleeve={directive.sleeve_id.value} != strategy sleeve={self._config.sleeve_id.value}")
        if now.now_et.time() < _PHASE_B_RELEASE_ET or not now.is_rth_open:
            return PhaseBWaterfillResult((), (), tuple(it.symbol for it in directive.phase_b_entries), released_buying_power_usd)
        self._chandelier_enabled = directive.exit_kind == ExitAndStopKind.HORIZON_TIME_PLUS_CHANDELIER_STOP
        ranked = sorted(directive.phase_b_entries, key=lambda it: (it.phase_b_release_rank if it.phase_b_release_rank is not None else 10**9, it.plan_item_id))
        return self._waterfill_ranked_entries(ranked, released_buying_power_usd, mode_decision)

    def _resolve_entry_probe(self, symbol: str, prefetched: Mapping[str, object]) -> object | None:
        if symbol in prefetched:
            cached = prefetched[symbol]
            return None if isinstance(cached, ProbeUnavailable) else cached
        key = PositionKey(broker=self._config.broker, environment=self._config.environment, symbol=symbol)
        try:
            return self._deps.probe.probe(key)
        except ProbeUnavailable:
            return None

    def _prefetch_phase_b_candidates(
        self,
        ranked: list[LockedEntryItem],
        remaining_bp: Decimal,
        mode_decision: ModeDecision | None,
    ) -> dict[str, object]:
        if not getattr(self._deps.probe, "supports_concurrent_prefetch", False):
            return {}
        cands = [it for it in ranked if self._entry_mode_and_size_ok(it, remaining_bp, mode_decision)]
        if len(cands) <= 1:
            return {}
        keys = [(it.symbol, PositionKey(self._config.broker, self._config.environment, it.symbol)) for it in cands]
        return _prefetch_probes_concurrent(self._deps.probe.probe, keys)

    def _waterfill_ranked_entries(
        self, ranked: list[LockedEntryItem], released_buying_power_usd: Decimal, mode_decision: ModeDecision | None,
    ) -> PhaseBWaterfillResult:
        remaining_bp = max(Decimal(0), released_buying_power_usd)
        dispatches: list[PhaseBDispatchOrder] = []
        adverse_aborts: list[str] = []
        deferred: list[str] = []
        prefetched = self._prefetch_phase_b_candidates(ranked, remaining_bp, mode_decision)
        for item in ranked:
            if not self._entry_mode_and_size_ok(item, remaining_bp, mode_decision):
                deferred.append(item.symbol)
                continue
            probe = self._resolve_entry_probe(item.symbol, prefetched)
            if probe is None:
                deferred.append(item.symbol)
                continue
            drop_status = evaluate_adverse_drop(probe.last_or_bid_price, item.adverse_drop_floor_price)  # type: ignore[attr-defined]
            if drop_status is AdverseDropStatus.DATA_UNAVAILABLE:
                deferred.append(item.symbol)
                continue
            if drop_status is AdverseDropStatus.BREACHED:
                adverse_aborts.append(item.symbol)
                continue
            remaining_bp -= phase_b_bp_reservation_usd(item)
            eff_stop = clamp_wide_disaster_stop(item.worst_limit_price, item.stop_price)
            dispatches.append(PhaseBDispatchOrder(item, eff_stop, self._chandelier_enabled, item.adverse_drop_floor_price))
        return PhaseBWaterfillResult(tuple(dispatches), tuple(adverse_aborts), tuple(deferred), remaining_bp)

    @staticmethod
    def _entry_mode_and_size_ok(
        item: LockedEntryItem,
        remaining_bp: Decimal,
        mode_decision: ModeDecision | None,
    ) -> bool:
        if not item.sizing.approved:
            return False
        if mode_decision is not None and not permits(
            mode_decision, item.symbol.upper(), OrderClass.NEW_ENTRY
        ):
            return False
        notional = phase_b_bp_reservation_usd(item)
        return notional > Decimal(0) and notional <= remaining_bp

    def _apply_carry_over_decision(
        self,
        decision: CarryOverDecision,
        now: SessionInstant,
    ) -> ExitTicket | None:
        if isinstance(decision, HoldCarryOver):
            return None
        entry = self._lot_index.get(decision.lot)
        if entry is None:
            return None
        key, lot_view = entry
        if isinstance(decision, TightenStopCarryOver):
            try:
                if self._deps.stop_tightener is not None and self._deps.stop_tightener(key, decision.lot, decision.tightened_stop) is False:
                    return None
                self._deps.lots.ratchet_stop(decision.lot, decision.tightened_stop)
            except Exception as exc:
                _log.error("Phase-A TightenStopCarryOver isolated failure for %s (lot=%s): %s", key.symbol, decision.lot.value, exc)
            return None
        if isinstance(decision, TrimRebalanceCarryOver):
            return self._submit_trim_fifo(key, lot_view, decision.trim_qty, now)
        reason = self._map_exit_reason(decision)
        if reason is None:
            return None
        return self._deps.exit_router.submit(
            ExitIntent(
                lot=lot_view.lot,
                position_key=key,
                requested_qty=lot_view.open_qty,
                reason=reason,
                timing=ExitTiming.NOW_IF_RTH_ELSE_NEXT_OPEN,
                issued_session=now.trading_session,
                issued_at_ns=now.now_ns,
            )
        )

    def _submit_trim_fifo(
        self, key: PositionKey, lot_view: LotView, trim_qty: Decimal, now: SessionInstant,
    ) -> ExitTicket | None:
        if trim_qty <= Decimal(0):
            return None
        try:
            probe = self._deps.probe.probe(key)
        except ProbeUnavailable:
            _log.warning("Phase-A trim probe unavailable for %s (lot=%s); deferring retry & holding Phase-B", key.symbol, lot_view.lot.value)
            self._deferred_phase_a_trims.append((key, lot_view, trim_qty))
            return None
        capped_qty = min(trim_qty, lot_view.open_qty, max(Decimal(0), probe.broker_qty))
        if capped_qty <= Decimal(0):
            return None
        return self._deps.exit_router.submit(
            ExitIntent(
                lot=lot_view.lot, position_key=key, requested_qty=capped_qty,
                reason=ExitReason.PORTFOLIO_REBALANCE_TRIM, timing=ExitTiming.NOW_IF_RTH_ELSE_NEXT_OPEN,
                issued_session=now.trading_session, issued_at_ns=now.now_ns,
            )
        )

    @staticmethod
    def _map_exit_reason(decision: CarryOverDecision) -> ExitReason | None:
        return {
            ExitAlphaDecayCarryOver: ExitReason.ALPHA_RANK_DECAY,
            ExitCircuitCarryOver: ExitReason.CIRCUIT_DEMOTED,
            ExitHorizonCarryOver: ExitReason.HORIZON_MATURITY,
            ExitThesisSevereCarryOver: ExitReason.THESIS_INVALIDATED_SEVERE,
        }.get(type(decision))
