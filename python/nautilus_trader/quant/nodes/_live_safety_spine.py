"""End-to-end LRC-A Live Safety Spine assembly and encapsulated runtime hooks."""

from __future__ import annotations

import logging
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal

from quant_kernel.contracts import MODE_RULES_V1
from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import BrokerProfile
from quant_kernel.contracts import Environment
from quant_kernel.contracts import HealthFactStore
from quant_kernel.contracts import LotId
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import SystemMode
from quant_kernel.contracts import resolve_execution_profile

from nautilus_trader.model import InstrumentId
from nautilus_trader.quant.contracts.control_intent import ControlIntentConsumerPort
from nautilus_trader.quant.contracts.control_intent import ControlIntentKind
from nautilus_trader.quant.contracts.control_intent import ExecutionLeaseGuardPort
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.ports import BrokerOrderStatus
from nautilus_trader.quant.contracts.ports import CorporateActionAdjustment
from nautilus_trader.quant.contracts.ports import ExitRouterDeps
from nautilus_trader.quant.contracts.ports import OrderEventView
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.ports import TradingHaltState
from nautilus_trader.quant.contracts.position_book import BookPosition
from nautilus_trader.quant.contracts.position_book import LivePositionBook
from nautilus_trader.quant.execution._exit_router_journal import ExitTicketJournal
from nautilus_trader.quant.execution.broker_probe import AlpacaProbeConfig
from nautilus_trader.quant.execution.broker_probe import AlpacaRestPositionProbe
from nautilus_trader.quant.execution.exit_router import ExitRouter
from nautilus_trader.quant.governance._plan_gate_lrc_helpers import PlanGateSafetyTarget
from nautilus_trader.quant.governance._plan_gate_lrc_helpers import bind_plan_gate_safety_controls
from nautilus_trader.quant.governance._plan_gate_lrc_helpers import query_pg_available_sell_qty
from nautilus_trader.quant.governance._startup_safety_recovery import StartupSafetyRecoveryDeps
from nautilus_trader.quant.governance.control_intent_consumer import ControlIntentConsumer
from nautilus_trader.quant.governance.control_intent_consumer import ControlIntentConsumerDeps
from nautilus_trader.quant.governance.control_intent_consumer import ExecutionLeaseGuard
from nautilus_trader.quant.governance.lot_ledger import LotLedger
from nautilus_trader.quant.governance.startup_reconciler import StartupReservationReconciler
from nautilus_trader.quant.nodes._alpaca_exit_adapter import AlpacaRestExitBrokerAdapter
from nautilus_trader.quant.nodes._alpaca_exit_adapter import NyseSessionCalendarView
from nautilus_trader.quant.nodes._alpaca_exit_adapter import StrategyControlIntentBroker
from nautilus_trader.quant.nodes._live_spine_co_decisions import (
    load_account_buying_power_and_settlement,
)
from nautilus_trader.quant.nodes._live_spine_co_decisions import (
    load_locked_carry_over_decisions_for_session,
)
from nautilus_trader.quant.nodes._live_spine_co_decisions import (
    load_pending_corporate_actions_for_session,
)
from nautilus_trader.quant.nodes._live_spine_co_decisions import resolve_strategy_owner_id
from nautilus_trader.quant.nodes._live_spine_sleeve_wiring import EntryFillRecordDeps
from nautilus_trader.quant.nodes._live_spine_sleeve_wiring import LiveEntryLotTracker
from nautilus_trader.quant.nodes._live_spine_sleeve_wiring import OrderFillAccumulator
from nautilus_trader.quant.nodes._live_spine_sleeve_wiring import SleeveWiringInput
from nautilus_trader.quant.nodes._live_spine_sleeve_wiring import notify_sleeves_on_exit_tickets
from nautilus_trader.quant.nodes._live_spine_sleeve_wiring import (
    wire_composable_sleeves_for_runtime,
)
from nautilus_trader.quant.strategies._protective_stop_lrc_helpers import (
    StrategySafetySpineBindings,
)
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.composable_sleeve_executor import ComposableSleeveStrategy


logger = logging.getLogger(__name__)
_EVENT_NAME_STATUS_PAIRS: tuple[tuple[str, BrokerOrderStatus], ...] = (
    ("PARTIALLYFILLED", "partially_filled"),
    ("FILLED", "filled"),
    ("CANCELED", "canceled"),
    ("EXPIRED", "expired"),
    ("REJECTED", "rejected"),
    ("DENIED", "rejected"),
)


@dataclass(frozen=True, slots=True)
class LiveSafetySpineRuntimeDeps:
    """Immutable dependency bundle injected into `LiveSafetySpineRuntime`."""

    environment: Environment
    dsn: str
    lots: LotLedger
    book: LivePositionBook
    probe: AlpacaRestPositionProbe
    facts: HealthFactStore
    lease_guard: ExecutionLeaseGuardPort
    exit_router: ExitRouter
    control_consumer: ControlIntentConsumerPort
    calendar: NyseSessionCalendarView
    pg_backend: PlanGateSafetyTarget
    strategies_by_symbol: dict[str, BaseArchetypeStrategy]


class LiveSafetySpineRuntime:
    """Encapsulated LRC-A Live Safety Spine runtime attached to `AssembledLiveNodeBundle`."""

    def __init__(self, deps: LiveSafetySpineRuntimeDeps, mode_evaluator: Callable[[date, int], ModeDecision] | None = None) -> None:
        self._deps, self._strategies_by_symbol = deps, deps.strategies_by_symbol
        self._sleeves_by_id: dict[StrategySleeveId, ComposableSleeveStrategy] = {}
        self._mounted_sleeves: dict[StrategySleeveId, ComposableSleeveStrategy] = {}
        self._mode_evaluator, self._cache, self._recovered = mode_evaluator, None, False
        self._fill_accumulator, self._lot_tracker = OrderFillAccumulator(), LiveEntryLotTracker()

    @property
    def environment(self) -> Environment:
        return self._deps.environment

    @property
    def dsn(self) -> str:
        return self._deps.dsn

    @property
    def lots(self) -> LotLedger:
        return self._deps.lots

    @property
    def book(self) -> LivePositionBook:
        return self._deps.book

    @property
    def probe(self) -> AlpacaRestPositionProbe:
        return self._deps.probe

    @property
    def facts(self) -> HealthFactStore:
        return self._deps.facts

    @property
    def lease_guard(self) -> ExecutionLeaseGuardPort:
        return self._deps.lease_guard

    @property
    def exit_router(self) -> ExitRouter:
        return self._deps.exit_router

    @property
    def control_consumer(self) -> ControlIntentConsumerPort:
        return self._deps.control_consumer

    @property
    def calendar(self) -> NyseSessionCalendarView:
        return self._deps.calendar

    @property
    def pg_backend(self) -> PlanGateSafetyTarget:
        return self._deps.pg_backend

    @property
    def strategies_by_symbol(self) -> dict[str, BaseArchetypeStrategy]:
        return self._strategies_by_symbol

    @property
    def sleeve_strategies(self) -> dict[StrategySleeveId, ComposableSleeveStrategy]:
        return dict(self._sleeves_by_id)

    @property
    def mode_evaluator(self) -> Callable[[date, int], ModeDecision] | None:
        return self._mode_evaluator

    def _eval_mode_at(self, session: date, now_ns: int) -> ModeDecision | None:
        if self._mode_evaluator is None:
            return None
        return self._mode_evaluator(session, now_ns)

    def bind_cache(self, cache: object | None) -> None:
        """Bind Nautilus `Cache` for order-fill lookups and cumulative qty resolution."""
        self._cache = cache

    def record_entry_fill_from_event(self, event: object) -> LotId | None:
        """Idempotently record a live entry fill into `LotLedger` and return its UUID `LotId`."""
        return self._lot_tracker.record_fill_from_event(
            event,
            EntryFillRecordDeps(
                environment=self._deps.environment,
                lots=self._deps.lots,
                strategies_by_symbol=self._strategies_by_symbol,
                cache=self._cache,
            ),
        )

    def resolve_open_lot_id(self, inst: InstrumentId, cid: str = "") -> LotId | None:
        """Resolve real open UUID `LotId` from `LiveEntryLotTracker` or `LotLedger`."""
        sym = str(inst).strip().upper().split(".", 1)[0]
        if not sym and not cid:
            return None
        return self._lot_tracker.resolve_open_lot_id(
            inst, cid, self._deps.environment, self._deps.lots
        )

    def bind_plan_gate_controls(
        self,
        cache: object | None,
        mode_evaluator: Callable[[date, int], ModeDecision] | None,
    ) -> None:
        """Bind joined `ModeDecision` and live Cache+PG `available_sell_qty_fn` onto `PlanGate`."""
        self._cache = cache
        self._mode_evaluator = mode_evaluator
        now = self._deps.calendar.now_instant()
        mode_dec = self._eval_mode_at(now.trading_session, now.now_ns)
        for strat in self._strategies_by_symbol.values():
            strat.bind_mode_decision(mode_dec)
        for sleeve in self._sleeves_by_id.values():
            sleeve.bind_mode_decision(mode_dec)

        def _resolve_avail(sym: str) -> Decimal | None:
            cache_qty = _cache_available_sell_qty(cache, sym)
            if cache_qty is not None:
                return cache_qty
            return query_pg_available_sell_qty(self._deps.dsn, sym, self._deps.environment.value)

        bind_plan_gate_safety_controls(
            self._deps.pg_backend,
            mode_decision=mode_dec,
            available_sell_qty_resolver=_resolve_avail,
        )

    @staticmethod
    def _escalate_tighten_failure(mgr: object, strat: object, key: PositionKey, pos_qty: Decimal, stop_px: Decimal) -> None:
        logger.critical("TightenStopCarryOver broker stop update FAILED for %s (qty=%s, stop=%s); escalating fail-closed", key.symbol, pos_qty, stop_px)
        if hasattr(mgr, "_trigger_fail_closed_exit"):
            mgr._trigger_fail_closed_exit(strat.instrument_id, f"TIGHTEN_STOP_FAILED:{key.symbol}", pos_qty, float(stop_px))

    @staticmethod
    def _has_working_stop_at_or_above(mgr: object, strat: object, target_stop: Decimal) -> bool:
        if not hasattr(mgr, "get_open_protective_stop_orders"):
            return False
        open_stops = mgr.get_open_protective_stop_orders(strat.instrument_id) or ()
        if not open_stops:
            return False
        tick = Decimal("0.01") if target_stop >= Decimal("1.00") else Decimal("0.0001")
        for ord_obj in open_stops:
            raw_px = getattr(ord_obj, "trigger_price", None) or getattr(ord_obj, "stop_price", None)
            if raw_px is None:
                continue
            px = Decimal(str(raw_px.as_double() if hasattr(raw_px, "as_double") else raw_px))
            if px >= target_stop - tick:
                return True
        return False

    @classmethod
    def _dispatch_stop_tighten(cls, mgr: object, strat: object, pos_qty: Decimal, tightened_stop: Decimal) -> str:
        if hasattr(mgr, "replace_stop_price_detailed"):
            status, _ = mgr.replace_stop_price_detailed(float(tightened_stop), strat.instrument_id)
            if status == "DISPATCHED":
                return "APPLIED"
            if status in ("SAFE_EXIT_ACTIVE", "NO_POSITION"):
                return "NOOP_SKIP"
            if status == "UNCHANGED_NOOP":
                return "APPLIED" if cls._has_working_stop_at_or_above(mgr, strat, tightened_stop) else "NOOP_SKIP"
            return "FAILED"
        if hasattr(mgr, "replace_stop_price"):
            return "APPLIED" if mgr.replace_stop_price(float(tightened_stop), strat.instrument_id) is not None else "FAILED"
        if hasattr(mgr, "replace_stops_after_corporate_action"):
            return "APPLIED" if mgr.replace_stops_after_corporate_action(strat.instrument_id, pos_qty, tightened_stop) is not None else "FAILED"
        return "FAILED"

    def _tighten_live_broker_stop(self, key: PositionKey, lot_id: LotId, tightened_stop: Decimal) -> bool:
        """Atomically tighten broker protective stop via PATCH; returns False if skipped (no ledger ratchet)."""
        _ = lot_id
        strat = self._strategies_by_symbol.get(key.symbol.upper())
        mgr = (getattr(strat, "_stop_manager", None) or getattr(strat, "protective_stop_manager", None)) if strat is not None else None
        if strat is None or mgr is None:
            logger.critical("TightenStopCarryOver missing live strategy/_stop_manager for %s (stop=%s)", key.symbol, tightened_stop)
            raise RuntimeError(f"TightenStopCarryOver missing live strategy/_stop_manager for {key.symbol}")
        pos_qty = abs(strat.open_position_signed_qty()) if hasattr(strat, "open_position_signed_qty") else Decimal(0)
        if pos_qty <= Decimal(0):
            return False
        outcome = self._dispatch_stop_tighten(mgr, strat, pos_qty, tightened_stop)
        if outcome == "NOOP_SKIP":
            return False
        if outcome != "APPLIED":
            self._escalate_tighten_failure(mgr, strat, key, pos_qty, tightened_stop)
            raise RuntimeError(f"TightenStopCarryOver broker stop replace failed for {key.symbol}")
        return True

    def _mount_one_sleeve(self, add_fn: Callable[[object], object], sid: StrategySleeveId, sleeve: ComposableSleeveStrategy) -> None:
        try:
            add_fn(sleeve)
            self._mounted_sleeves[sid] = sleeve
        except Exception as exc:
            err_l = str(exc).lower()
            if "already" in err_l or "duplicate" in err_l:
                self._mounted_sleeves[sid] = sleeve
            else:
                logger.warning("Failed mounting ComposableSleeveStrategy %s onto node: %s", sleeve.sleeve_id, exc)

    def _mount_sleeves_on_node(self, node: object | None, sleeves: Mapping[StrategySleeveId, ComposableSleeveStrategy]) -> None:
        if node is None or not sleeves:
            return
        target = getattr(node, "trader", None) or node
        add_fn = getattr(target, "add_strategy", None)
        if not callable(add_fn):
            return
        for sid, sleeve in sleeves.items():
            if sid not in self._mounted_sleeves:
                self._mount_one_sleeve(add_fn, sid, sleeve)

    def bind_strategies(
        self,
        plan_items: Sequence[PlanItemContract],
        strategies: Sequence[BaseArchetypeStrategy],
        *,
        node: object | None = None,
        carry_over_decisions: Sequence[Mapping[str, object]] = (),
    ) -> None:
        """Bind `ExitRouter`, real `LotLedger` lifecycle, and mounted `ComposableSleeveStrategy` singletons."""
        self._lot_tracker.register_plan_items(plan_items)
        for strat in strategies:
            sym = str(strat.instrument_id).split(".", 1)[0].strip().upper()
            self._strategies_by_symbol[sym] = strat
            if hasattr(self._deps.pg_backend, "bind_symbol_owner_strategy") and (sid_str := resolve_strategy_owner_id(strat)):
                self._deps.pg_backend.bind_symbol_owner_strategy(sym, sid_str)
            pinned_epoch = self._deps.lease_guard.current_fence_epoch()
            strat.bind_safety_spine(
                StrategySafetySpineBindings(
                    fact_store=self._deps.facts, exit_router=self._deps.exit_router,
                    position_key=PositionKey(broker=BrokerId.ALPACA, environment=self._deps.environment, symbol=sym),
                    lot_id=self.resolve_open_lot_id(strat.instrument_id), environment=self._deps.environment,
                    broker=BrokerId.ALPACA, resolve_lot_fn=self.resolve_open_lot_id,
                    record_entry_fill_fn=self.record_entry_fill_from_event,
                    ratchet_lot_stop_fn=self._ratchet_open_lot_stop,
                    lease_guard=self._deps.lease_guard, pinned_fence_epoch=pinned_epoch,
                )
            )
        if hasattr(self._deps.pg_backend, "register_system_flags_sync_callback"):
            self._deps.pg_backend.register_system_flags_sync_callback(self._sync_mode_on_flags_notify)
        now = self._deps.calendar.now_instant()
        eff_co = carry_over_decisions or load_locked_carry_over_decisions_for_session(self._deps.dsn, now.trading_session)
        free_bp, settle_mode = load_account_buying_power_and_settlement(self._deps.dsn, self._deps.environment)
        mode_dec = self._eval_mode_at(now.trading_session, now.now_ns)
        if mode_dec is not None:
            self._broadcast_mode_decision(mode_dec)
        self._sleeves_by_id = wire_composable_sleeves_for_runtime(
            SleeveWiringInput(
                environment=self._deps.environment, book=self._deps.book, lots=self._deps.lots,
                exit_router=self._deps.exit_router, probe=self._deps.probe, lease_guard=self._deps.lease_guard,
                now_instant=now, mode_decision=mode_dec, stop_tightener=self._tighten_live_broker_stop,
                carry_over_decisions=eff_co, free_cash_bp_usd=free_bp, settlement_mode=settle_mode,
            ),
            plan_items, strategies, existing_sleeves={**self._sleeves_by_id, **self._mounted_sleeves},
        )
        self._mount_sleeves_on_node(node, self._sleeves_by_id)

    def _ratchet_open_lot_stop(self, instrument_id: InstrumentId, target_stop: Decimal) -> None:
        if (lot_id := self.resolve_open_lot_id(instrument_id)) is not None:
            try:
                self._deps.lots.ratchet_stop(lot_id, target_stop)
            except Exception as exc:
                logger.warning("LotLedger.ratchet_stop failed on plan_gate_sync (%s): %s", instrument_id, exc)

    def _sync_mode_on_flags_notify(self) -> None:
        now = self._deps.calendar.now_instant()
        if (mode_dec := self._eval_mode_at(now.trading_session, now.now_ns)) is not None:
            self._broadcast_mode_decision(mode_dec)

    def recover_on_startup(self, cache: object | None) -> None:
        """Run `StartupReservationReconciler.recover_safety_spine` idempotently on startup."""
        self._cache = cache
        if self._recovered:
            return
        now = self._deps.calendar.now_instant()
        open_positions = self._deps.book.open_positions_now()
        pending_ca = load_pending_corporate_actions_for_session(
            self._deps.dsn, self._deps.environment, now.trading_session, open_positions, self._deps.probe,
        )
        deps = StartupSafetyRecoveryDeps(
            environment=self._deps.environment, book=self._deps.book, probe=self._deps.probe,
            lots=self._deps.lots, facts=self._deps.facts, exit_router=self._deps.exit_router,
            ensure_stop_coverage=self._ensure_position_stop_coverage, replace_split_stops=self._replace_split_stops,
        )
        StartupReservationReconciler.recover_safety_spine(
            deps, cache, now.trading_session, now.now_ns, corporate_actions=pending_ca,
        )
        self._recovered = True

    def _ensure_position_stop_coverage(self, pos: BookPosition) -> None:
        strat = self._strategies_by_symbol.get(pos.key.symbol.upper())
        if strat is not None:
            strat._stop_manager.ensure_coverage_on_start(strat.instrument_id)

    def _replace_split_stops(self, adj: CorporateActionAdjustment) -> None:
        strat = self._strategies_by_symbol.get(adj.position_key.symbol.upper())
        if strat is None:
            return
        pos = next((p for p in self._deps.book.open_positions_now() if p.key == adj.position_key), None)
        if pos is None or not pos.lots:
            return
        open_stops = [
            lv.current_stop for lv in pos.lots if lv.open_qty > Decimal(0) and lv.current_stop > Decimal(0)
        ]
        if open_stops:
            strat._stop_manager.replace_stops_after_corporate_action(
                strat.instrument_id, adj.verified_broker_qty, min(open_stops)
            )

    def _broadcast_mode_decision(self, mode_dec: ModeDecision) -> None:
        bind_plan_gate_safety_controls(self._deps.pg_backend, mode_decision=mode_dec)
        for strat in self._strategies_by_symbol.values():
            strat.bind_mode_decision(mode_dec)
        for sleeve in self._sleeves_by_id.values():
            sleeve.bind_mode_decision(mode_dec)

    def _is_lease_isolated(self, ctrl_events: Sequence[object]) -> bool:
        return self._deps.control_consumer.is_isolated() or any(
            getattr(ev, "kind", None) == ControlIntentKind.FENCE_EPOCH_ADVANCED for ev in ctrl_events
        )

    def _tick_mode_and_exits(self, eff_instant: SessionInstant, eff_ns: int) -> None:
        try:
            mode_dec = self._eval_mode_at(eff_instant.trading_session, eff_ns)
            if mode_dec is not None:
                self._broadcast_mode_decision(mode_dec)
        except Exception:
            logger.exception("SafetySpineRuntime mode evaluation/broadcast failed; continuing safety tick")
        try:
            tickets = self._deps.exit_router.on_clock(eff_instant)
            notify_sleeves_on_exit_tickets(self._sleeves_by_id, tickets, eff_instant)
        except Exception:
            logger.exception("SafetySpineRuntime exit_router.on_clock failed; continuing T_naked checks")

    def on_clock_tick(self, now_ns: int | None = None) -> None:
        """Periodic safety tick: lease renewal, control intents, mode sync, ExitRouter, T_naked."""
        now = self._deps.calendar.now_instant()
        eff_ns = now_ns if (now_ns is not None and now_ns > 0) else now.now_ns
        eff_instant = SessionInstant(
            trading_session=now.trading_session,
            now_et=now.now_et,
            now_ns=eff_ns,
            is_rth_open=now.is_rth_open,
        )
        try:
            ctrl_events = self._deps.control_consumer.poll_and_apply(eff_instant)
        except Exception:
            logger.exception("SafetySpineRuntime control_consumer.poll_and_apply failed; continuing safety tick")
            ctrl_events = ()
        if self._is_lease_isolated(ctrl_events):
            self._broadcast_mode_decision(
                ModeDecision(
                    global_mode=SystemMode.EXIT_ONLY,
                    symbol_modes=(),
                    rules_version=MODE_RULES_V1.rules_version,
                )
            )
            return
        self._tick_mode_and_exits(eff_instant, eff_ns)
        for sleeve in self._sleeves_by_id.values():
            try:
                sleeve.on_clock_tick(eff_instant)
            except Exception:
                logger.exception("SafetySpineRuntime sleeve.on_clock_tick failed for %s", sleeve.sleeve_id)
        for strat in self._strategies_by_symbol.values():
            try:
                strat.evaluate_entry_protection_at(eff_ns)
            except Exception:
                logger.exception("SafetySpineRuntime evaluate_entry_protection_at failed for %s", strat.instrument_id)

    def on_nautilus_order_event(self, event: object) -> None:
        """Record real entry lots, resolve cumulative `filled_qty`, and update `ExitRouter`."""
        self.record_entry_fill_from_event(event)
        ev = _translate_order_event(
            event, self._deps.environment, self._fill_accumulator, self._cache
        )
        if ev is not None:
            tickets = self._deps.exit_router.on_order_event(ev)
            notify_sleeves_on_exit_tickets(
                self._sleeves_by_id, tickets, self._deps.calendar.now_instant()
            )

    def start_timer(self, clock: object | None) -> None:
        """Register the 1-second `safety_spine_tick` timer on `clock`."""
        start_safety_spine_timer(clock, self)


def _obj_sym(obj: object) -> str:
    raw = obj.instrument_id if hasattr(obj, "instrument_id") else ""
    return str(raw).split(".", 1)[0].strip().upper()


def _sum_open_long_qty(cache: object, norm: str) -> Decimal | None:
    if not hasattr(cache, "positions_open") or not callable(cache.positions_open):
        return None
    long_qty = Decimal(0)
    for pos in cache.positions_open() or ():
        if _obj_sym(pos) != norm:
            continue
        raw_qty = pos.signed_qty if hasattr(pos, "signed_qty") else 0
        qty = Decimal(str(raw_qty or 0))
        if qty > Decimal(0):
            long_qty += qty
    return long_qty


def _extract_leaves_decimal(ord_obj: object) -> Decimal:
    if not hasattr(ord_obj, "leaves_qty") or ord_obj.leaves_qty is None:
        return Decimal(0)
    leaves = ord_obj.leaves_qty
    val = leaves.as_decimal() if hasattr(leaves, "as_decimal") and callable(leaves.as_decimal) else leaves
    return Decimal(str(val))


def _sum_open_sell_qty(cache: object, norm: str) -> Decimal:
    if not hasattr(cache, "orders_open") or not callable(cache.orders_open):
        return Decimal(0)
    open_sells = Decimal(0)
    for ord_obj in cache.orders_open() or ():
        side_str = str(ord_obj.side).upper() if hasattr(ord_obj, "side") else ""
        if _obj_sym(ord_obj) == norm and "SELL" in side_str:
            open_sells += _extract_leaves_decimal(ord_obj)
    return open_sells


def _cache_available_sell_qty(cache: object | None, symbol: str) -> Decimal | None:
    if cache is None:
        return None
    norm = symbol.strip().upper()
    long_qty = _sum_open_long_qty(cache, norm)
    if long_qty is None:
        return None
    return max(Decimal(0), long_qty - _sum_open_sell_qty(cache, norm))


def _map_event_status(ev_name: str) -> BrokerOrderStatus | None:
    for token, status in _EVENT_NAME_STATUS_PAIRS:
        if token in ev_name:
            return status
    return None


def _extract_order_event_ids(event: object) -> tuple[str, str]:
    cid = str(event.client_order_id).strip() if hasattr(event, "client_order_id") and event.client_order_id else ""
    inst_str = str(event.instrument_id).strip() if hasattr(event, "instrument_id") and event.instrument_id else ""
    return cid, inst_str


def _extract_fill_avg_price(event: object) -> Decimal | None:
    raw_px = getattr(event, "last_px", None) or getattr(event, "avg_px", None)
    if raw_px is None:
        return None
    try:
        as_dec = getattr(raw_px, "as_decimal", None)
        px_dec = as_dec() if callable(as_dec) else Decimal(str(raw_px))
        return px_dec if px_dec > Decimal(0) else None
    except Exception:
        return None


def _translate_order_event(
    event: object, env: Environment, accumulator: OrderFillAccumulator | None = None, cache: object | None = None,
) -> OrderEventView | None:
    cid, inst_str = _extract_order_event_ids(event)
    if not cid or not inst_str or (status := _map_event_status(ev_name := type(event).__name__.upper())) is None:
        return None
    sym = inst_str.split(".", 1)[0].strip().upper()
    ts_ns = int(getattr(event, "ts_event", 0) or 0) or int(datetime.now(UTC).timestamp() * 1_000_000_000)
    filled_qty = (accumulator or OrderFillAccumulator()).cumulative_filled_qty(event, cache, cid, ev_name)
    return OrderEventView(
        position_key=PositionKey(broker=BrokerId.ALPACA, environment=env, symbol=sym),
        client_order_id=cid, status=status, filled_qty=filled_qty, observed_at_ns=ts_ns,
        venue_order_id=str(getattr(event, "venue_order_id", "") or ""), filled_avg_price=_extract_fill_avg_price(event),
    )


def build_live_safety_spine(
    *, dsn: str, environment: Environment, pg_backend: PlanGateSafetyTarget, cancel_callback: Callable[[str], None] | None = None,
) -> LiveSafetySpineRuntime:
    """Instantiate and wire the complete LRC-A Live Safety Spine runtime."""
    strategies_by_symbol: dict[str, BaseArchetypeStrategy] = {}

    def _halt_lookup(sym: str) -> TradingHaltState:
        strat = strategies_by_symbol.get(sym.upper())
        if strat is not None and strat._is_instrument_halted(InstrumentId.from_str(str(strat.instrument_id))):
            return TradingHaltState.HALTED_OR_PAUSED
        return TradingHaltState.TRADING_NORMAL

    calendar, probe_cfg = NyseSessionCalendarView(halt_lookup=_halt_lookup), AlpacaProbeConfig.from_env(environment)
    probe, broker = AlpacaRestPositionProbe(probe_cfg, calendar=calendar), AlpacaRestExitBrokerAdapter(probe_cfg)
    lots, book, facts = LotLedger(dsn), LivePositionBook(dsn, environment=environment), HealthFactStore(dsn)
    lease_guard = ExecutionLeaseGuard(dsn)
    exit_router = ExitRouter(
        ExitRouterDeps(probe=probe, journal=ExitTicketJournal(dsn), lots=lots, calendar=calendar, profile=resolve_execution_profile(BrokerProfile.ALPACA_REG_ONLY), facts=facts),
        broker, lease_guard=lease_guard, book=book,
    )
    control_consumer = ControlIntentConsumer(
        ControlIntentConsumerDeps(environment=environment, book=book, exit_router=exit_router, broker=BrokerId.ALPACA, dsn=dsn, cancel_adapter=StrategyControlIntentBroker(strategies_by_symbol, cancel_callback), lease_guard=lease_guard)
    )
    return LiveSafetySpineRuntime(
        LiveSafetySpineRuntimeDeps(
            environment=environment, dsn=dsn, lots=lots, book=book, probe=probe, facts=facts,
            lease_guard=lease_guard, exit_router=exit_router, control_consumer=control_consumer,
            calendar=calendar, pg_backend=pg_backend, strategies_by_symbol=strategies_by_symbol,
        )
    )


def start_safety_spine_timer(clock: object | None, spine: object | None) -> None:
    """Register the 1-second `safety_spine_tick` timer on a Nautilus clock."""
    if spine is None or clock is None or not hasattr(clock, "set_timer_ns"):
        return
    if hasattr(clock, "timer_exists") and clock.timer_exists("safety_spine_tick"):
        return
    try:
        clock.set_timer_ns(name="safety_spine_tick", interval_ns=1_000_000_000)
    except Exception as exc:
        logger.warning("Safety spine timer registration skipped: %s", exc)


@dataclass(frozen=True, slots=True)
class SafetySpineAttachRequest:
    """Bundled collaborators for `attach_live_safety_spine` (`<= 5` params)."""

    dsn: str
    environment: Environment
    pg_backend: PlanGateSafetyTarget
    telemetry_actor: object
    cache: object | None
    plan_items: Sequence[PlanItemContract]
    strategies: Sequence[BaseArchetypeStrategy]
    mode_evaluator: Callable[[date, int], ModeDecision] | None
    node: object | None = None
    carry_over_decisions: Sequence[Mapping[str, object]] = ()


def attach_live_safety_spine(req: SafetySpineAttachRequest) -> LiveSafetySpineRuntime | None:
    """Build and attach `LiveSafetySpineRuntime` to telemetry, strategies, and `PlanGate`."""
    if not req.dsn:
        return None
    cancel_cb = req.telemetry_actor.cancel_symbol_entries if hasattr(req.telemetry_actor, "cancel_symbol_entries") else None
    spine = build_live_safety_spine(
        dsn=req.dsn, environment=req.environment, pg_backend=req.pg_backend,
        cancel_callback=cancel_cb if callable(cancel_cb) else None,
    )
    if hasattr(req.telemetry_actor, "bind_safety_spine_runtime") and callable(req.telemetry_actor.bind_safety_spine_runtime):
        req.telemetry_actor.bind_safety_spine_runtime(spine)
    spine.bind_plan_gate_controls(req.cache, req.mode_evaluator)
    spine.bind_strategies(req.plan_items, req.strategies, node=req.node, carry_over_decisions=req.carry_over_decisions)
    return spine


__all__ = [
    "AlpacaRestExitBrokerAdapter",
    "LiveSafetySpineRuntime",
    "LiveSafetySpineRuntimeDeps",
    "NyseSessionCalendarView",
    "SafetySpineAttachRequest",
    "StrategyControlIntentBroker",
    "attach_live_safety_spine",
    "build_live_safety_spine",
    "start_safety_spine_timer",
]
