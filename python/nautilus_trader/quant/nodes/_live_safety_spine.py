"""End-to-end LRC-A Live Safety Spine assembly and encapsulated runtime hooks."""

from __future__ import annotations

import logging
import queue
import threading
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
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
from nautilus_trader.quant.contracts.control_intent import FenceEpochMismatchError
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.ports import CorporateActionAdjustment
from nautilus_trader.quant.contracts.ports import ExitRouterDeps
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.ports import TradingHaltState
from nautilus_trader.quant.contracts.position_book import BookPosition
from nautilus_trader.quant.contracts.position_book import LivePositionBook
from nautilus_trader.quant.contracts.position_book import LotView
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
from nautilus_trader.quant.nodes._live_safety_spine_worker import DEFAULT_HEARTBEAT_STALE_SECS
from nautilus_trader.quant.nodes._live_safety_spine_worker import DEFAULT_POOL_MAXCONN
from nautilus_trader.quant.nodes._live_safety_spine_worker import DEFAULT_POOL_MINCONN
from nautilus_trader.quant.nodes._live_safety_spine_worker import DEFAULT_WORKER_INTERVAL_SECS
from nautilus_trader.quant.nodes._live_safety_spine_worker import PgConnectionPool
from nautilus_trader.quant.nodes._live_safety_spine_worker import SafetySpineBackgroundWorker
from nautilus_trader.quant.nodes._live_safety_spine_worker import (
    cache_available_sell_qty as _cache_available_sell_qty,
)
from nautilus_trader.quant.nodes._live_safety_spine_worker import resolve_node_add_strategy
from nautilus_trader.quant.nodes._live_safety_spine_worker import (
    translate_order_event as _translate_order_event,
)
from nautilus_trader.quant.nodes._live_spine_co_decisions import (
    load_account_buying_power_and_settlement,
)
from nautilus_trader.quant.nodes._live_spine_co_decisions import load_active_cash_reserve_pct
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
    pg_pool: PgConnectionPool | None = None


class LiveSafetySpineRuntime:
    """Encapsulated LRC-A Live Safety Spine runtime attached to `AssembledLiveNodeBundle`."""

    def __init__(self, deps: LiveSafetySpineRuntimeDeps, mode_evaluator: Callable[[date, int], ModeDecision] | None = None) -> None:
        self._deps, self._strategies_by_symbol = deps, deps.strategies_by_symbol
        self._pinned_fence_epoch: int = deps.lease_guard.current_fence_epoch()
        self._pending_settled_tickets: queue.Queue[tuple[tuple[object, ...], SessionInstant]] = queue.Queue()
        self._pending_control_intent = threading.Event()
        self._sleeves_by_id: dict[StrategySleeveId, ComposableSleeveStrategy] = {}
        self._mounted_sleeves: dict[StrategySleeveId, ComposableSleeveStrategy] = {}
        self._mode_evaluator, self._cache, self._recovered = mode_evaluator, None, False
        self._fill_accumulator, self._lot_tracker = OrderFillAccumulator(), LiveEntryLotTracker()
        self._worker = SafetySpineBackgroundWorker(
            self._run_background_io_cycle,
            interval_secs=DEFAULT_WORKER_INTERVAL_SECS,
            stale_timeout_secs=DEFAULT_HEARTBEAT_STALE_SECS,
        )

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

    @property
    def pg_pool(self) -> PgConnectionPool | None:
        return self._deps.pg_pool

    @property
    def background_worker(self) -> SafetySpineBackgroundWorker:
        return self._worker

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
            event, EntryFillRecordDeps(self._deps.environment, self._deps.lots, self._strategies_by_symbol, self._cache),
        )

    def resolve_open_lot_views(self, inst: InstrumentId, cid: str = "") -> tuple[LotView, ...]:
        """Resolve all open managed `LotView`s in FIFO order from `LiveEntryLotTracker` / `LotLedger`."""
        sym = str(inst).strip().upper().split(".", 1)[0]
        return self._lot_tracker.resolve_open_lot_views(inst, cid, self._deps.environment, self._deps.lots) if (sym or cid) else ()

    def resolve_open_lot_ids(self, inst: InstrumentId, cid: str = "") -> tuple[LotId, ...]:
        """Resolve all open managed `LotId`s in FIFO order (never returns empty on multi-lot)."""
        sym = str(inst).strip().upper().split(".", 1)[0]
        return self._lot_tracker.resolve_open_lot_ids(inst, cid, self._deps.environment, self._deps.lots) if (sym or cid) else ()

    def resolve_open_lot_id(self, inst: InstrumentId, cid: str = "") -> LotId | None:
        """Resolve real open UUID `LotId` from `LiveEntryLotTracker` or `LotLedger`."""
        sym = str(inst).strip().upper().split(".", 1)[0]
        return self._lot_tracker.resolve_open_lot_id(inst, cid, self._deps.environment, self._deps.lots) if (sym or cid) else None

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
        self._worker.seed_mode_decision(mode_dec)
        for target in (*self._strategies_by_symbol.values(), *self._sleeves_by_id.values()):
            target.bind_mode_decision(mode_dec)

        def _resolve_avail(sym: str) -> Decimal | None:
            cached_qty = _cache_available_sell_qty(cache, sym)
            if cached_qty is not None:
                return cached_qty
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
                return
            logger.critical("Failed mounting ComposableSleeveStrategy %s onto node: %s", sleeve.sleeve_id, exc, exc_info=True)
            raise

    def _mount_sleeves_on_node(self, node: object | None, sleeves: Mapping[StrategySleeveId, ComposableSleeveStrategy]) -> None:
        if node is None or not sleeves:
            return
        add_fn = resolve_node_add_strategy(node)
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
        if self._deps.control_consumer.is_isolated():
            raise FenceEpochMismatchError("node self-isolated; refusing strategy rebind after fence advance")
        self._deps.lease_guard.assert_fence_epoch_current(self._pinned_fence_epoch)
        self._lot_tracker.register_plan_items(plan_items)
        for strat in strategies:
            sym = str(strat.instrument_id).split(".", 1)[0].strip().upper()
            self._strategies_by_symbol[sym] = strat
            if hasattr(self._deps.pg_backend, "bind_symbol_owner_strategy") and (sid_str := resolve_strategy_owner_id(strat)):
                self._deps.pg_backend.bind_symbol_owner_strategy(sym, sid_str)
            strat.bind_safety_spine(
                StrategySafetySpineBindings(
                    fact_store=self._deps.facts, exit_router=self._deps.exit_router,
                    position_key=PositionKey(broker=BrokerId.ALPACA, environment=self._deps.environment, symbol=sym),
                    lot_id=self.resolve_open_lot_id(strat.instrument_id), environment=self._deps.environment, broker=BrokerId.ALPACA,
                    resolve_lot_fn=self.resolve_open_lot_id, record_entry_fill_fn=self.record_entry_fill_from_event,
                    ratchet_lot_stop_fn=self._ratchet_open_lot_stop, lease_guard=self._deps.lease_guard, pinned_fence_epoch=self._pinned_fence_epoch,
                    resolve_lots_fn=self.resolve_open_lot_ids, resolve_lot_views_fn=self.resolve_open_lot_views, now_instant_fn=self._deps.calendar.now_instant,
                )
            )
        if hasattr(self._deps.pg_backend, "register_system_flags_sync_callback"):
            self._deps.pg_backend.register_system_flags_sync_callback(self._sync_mode_on_flags_notify)
        now = self._deps.calendar.now_instant()
        eff_co = carry_over_decisions or load_locked_carry_over_decisions_for_session(self._deps.dsn, now.trading_session)
        free_bp, settle_mode = load_account_buying_power_and_settlement(self._deps.dsn, self._deps.environment)
        reserve_pct = load_active_cash_reserve_pct(self._deps.dsn)
        mode_dec = self._eval_mode_at(now.trading_session, now.now_ns)
        if mode_dec is not None:
            self._broadcast_mode_decision(mode_dec)
        self._sleeves_by_id = wire_composable_sleeves_for_runtime(
            SleeveWiringInput(
                environment=self._deps.environment, book=self._deps.book, lots=self._deps.lots,
                exit_router=self._deps.exit_router, probe=self._deps.probe, lease_guard=self._deps.lease_guard,
                now_instant=now, mode_decision=mode_dec, stop_tightener=self._tighten_live_broker_stop,
                carry_over_decisions=eff_co, free_cash_bp_usd=free_bp, settlement_mode=settle_mode,
                cash_reserve_pct=reserve_pct,
            ),
            plan_items, strategies, existing_sleeves={**self._sleeves_by_id, **self._mounted_sleeves},
        )
        self._mount_sleeves_on_node(node, self._sleeves_by_id)

    def _ratchet_open_lot_stop(self, instrument_id: InstrumentId, target_stop: Decimal) -> None:
        for lot_id in self.resolve_open_lot_ids(instrument_id):
            try:
                self._deps.lots.ratchet_stop(lot_id, target_stop)
            except Exception as exc:
                logger.warning("LotLedger.ratchet_stop failed on plan_gate_sync (%s lot=%s): %s", instrument_id, lot_id.value, exc)

    def _sync_mode_on_flags_notify(self) -> None:
        if self._worker.is_alive:
            self._worker.wake()
            return
        now = self._deps.calendar.now_instant()
        if (mode_dec := self._eval_mode_at(now.trading_session, now.now_ns)) is not None:
            self._worker.seed_mode_decision(mode_dec)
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

    def _run_background_io_cycle(self) -> tuple[ModeDecision | None, bool]:
        """Pure PG/HTTP background cycle — NEVER mutates single-threaded Nautilus strategies."""
        eff = self._deps.calendar.now_instant()
        if self._deps.control_consumer.is_isolated():
            return ModeDecision(global_mode=SystemMode.EXIT_ONLY, symbol_modes=(), rules_version=MODE_RULES_V1.rules_version), True
        lease_ok = True
        try:
            self._deps.lease_guard.renew_lease(eff, expected_epoch=self._pinned_fence_epoch)
        except FenceEpochMismatchError:
            self._pending_control_intent.set()
            return ModeDecision(global_mode=SystemMode.EXIT_ONLY, symbol_modes=(), rules_version=MODE_RULES_V1.rules_version), True
        except Exception:
            lease_ok = False
            logger.exception("SafetySpineRuntime lease renewal failed; failing closed")
        self._probe_pending_control_intents()
        mode_dec = self._eval_mode_fail_closed(eff)
        if not lease_ok and (mode_dec is None or mode_dec.global_mode is SystemMode.NORMAL):
            syms = mode_dec.symbol_modes if mode_dec is not None else ()
            rver = mode_dec.rules_version if mode_dec is not None else MODE_RULES_V1.rules_version
            mode_dec = ModeDecision(
                global_mode=SystemMode.NO_NEW_ENTRIES, symbol_modes=syms, rules_version=rver,
            )
        self._poll_exit_router_background(eff)
        return mode_dec, False

    def _probe_pending_control_intents(self) -> None:
        probe_fn = getattr(self._deps.control_consumer, "has_pending_intents", None)
        if not callable(probe_fn):
            self._pending_control_intent.set()
            return
        try:
            if probe_fn():
                self._pending_control_intent.set()
        except Exception:
            logger.exception("SafetySpineRuntime has_pending_intents probe failed")

    def _poll_exit_router_background(self, eff: SessionInstant) -> None:
        try:
            tickets = tuple(self._deps.exit_router.on_clock(eff))
            if tickets:
                self._pending_settled_tickets.put((tickets, eff))
        except Exception:
            logger.exception("SafetySpineRuntime exit_router.on_clock failed; continuing worker cycle")

    def _eval_mode_fail_closed(self, eff: SessionInstant) -> ModeDecision | None:
        try:
            return self._eval_mode_at(eff.trading_session, eff.now_ns)
        except Exception:
            logger.exception("SafetySpineRuntime mode evaluation failed; failing closed to NO_NEW_ENTRIES")
            return ModeDecision(global_mode=SystemMode.NO_NEW_ENTRIES, symbol_modes=(), rules_version=MODE_RULES_V1.rules_version)

    def _drain_main_thread_actions(self, eff: SessionInstant) -> bool:
        if self._pending_control_intent.is_set():
            self._pending_control_intent.clear()
            try:
                if self._is_lease_isolated(self._deps.control_consumer.poll_and_apply(eff)):
                    return True
            except Exception:
                logger.exception("SafetySpineRuntime main-thread control_consumer.poll_and_apply failed")
        while True:
            try:
                tickets, tick_eff = self._pending_settled_tickets.get_nowait()
            except queue.Empty:
                break
            notify_sleeves_on_exit_tickets(self._sleeves_by_id, tickets, tick_eff)
        for sleeve in tuple(self._sleeves_by_id.values()):
            try:
                sleeve.on_clock_tick(eff)
            except Exception:
                logger.exception("SafetySpineRuntime sleeve.on_clock_tick failed for %s", sleeve.sleeve_id)
        return False

    def _evaluate_entry_protection_all(self, eff_ns: int) -> None:
        targets: list[object] = list(self._strategies_by_symbol.values())
        seen_ids = {id(t) for t in targets}
        for sleeve in tuple(self._sleeves_by_id.values()):
            for slot in sleeve.slot_manager.all_slots():
                if id(slot) not in seen_ids:
                    seen_ids.add(id(slot))
                    targets.append(slot)
        for target in targets:
            try:
                target.evaluate_entry_protection_at(eff_ns)  # type: ignore[attr-defined]
            except Exception:
                logger.exception("SafetySpineRuntime evaluate_entry_protection_at failed for %s", getattr(target, "instrument_id", target))

    def on_clock_tick(self, now_ns: int | None = None) -> None:
        """Main-loop tick: O(1) mode broadcast + main-thread sleeve/control/T_naked execution."""
        now_inst = self._deps.calendar.now_instant()
        eff_ns = now_ns if (now_ns is not None and now_ns > 0) else now_inst.now_ns
        mode_dec, isolated, stale = self._worker.snapshot()
        if stale:
            logger.warning("SafetySpineRuntime worker heartbeat stale (>%.1fs); enforcing NO_NEW_ENTRIES", DEFAULT_HEARTBEAT_STALE_SECS)
        if mode_dec is not None:
            self._broadcast_mode_decision(mode_dec)
        if isolated or self._drain_main_thread_actions(now_inst):
            return
        self._evaluate_entry_protection_all(eff_ns)

    def on_nautilus_order_event(self, event: object) -> None:
        """Record real entry lots, resolve cumulative `filled_qty`, and update `ExitRouter`."""
        self.record_entry_fill_from_event(event)
        if (ev := _translate_order_event(event, self._deps.environment, self._fill_accumulator, self._cache)) is not None:
            notify_sleeves_on_exit_tickets(self._sleeves_by_id, self._deps.exit_router.on_order_event(ev), self._deps.calendar.now_instant())

    def start_timer(self, clock: object | None) -> None:
        """Start background I/O worker and register the 1-second `safety_spine_tick` timer on `clock`."""
        self._worker.start()
        start_safety_spine_timer(clock, self)

    def close(self) -> None:
        """Stop background worker thread and release bounded PG connection pool."""
        self._worker.stop()
        if self._deps.pg_pool is not None:
            self._deps.pg_pool.close()


def build_live_safety_spine(
    *, dsn: str, environment: Environment, pg_backend: PlanGateSafetyTarget, cancel_callback: Callable[[str], None] | None = None,
) -> LiveSafetySpineRuntime:
    """Instantiate and wire the complete LRC-A Live Safety Spine runtime."""
    strategies_by_symbol: dict[str, BaseArchetypeStrategy] = {}
    runtime_ref: list[LiveSafetySpineRuntime] = []

    def _halt_lookup(sym: str) -> TradingHaltState:
        sym_u = sym.upper()
        if (strat := strategies_by_symbol.get(sym_u)) is not None and strat._is_instrument_halted(InstrumentId.from_str(str(strat.instrument_id))):
            return TradingHaltState.HALTED_OR_PAUSED
        for sleeve in (runtime_ref[0].sleeve_strategies.values() if runtime_ref else ()):
            if (slot := sleeve.slot_manager.slot_for(sym_u)) is not None and slot._is_instrument_halted(slot.instrument_id):
                return TradingHaltState.HALTED_OR_PAUSED
        return TradingHaltState.TRADING_NORMAL

    calendar, probe_cfg = NyseSessionCalendarView(halt_lookup=_halt_lookup), AlpacaProbeConfig.from_env(environment)
    probe, broker = AlpacaRestPositionProbe(probe_cfg, calendar=calendar), AlpacaRestExitBrokerAdapter(probe_cfg)
    pg_pool = PgConnectionPool(dsn, minconn=DEFAULT_POOL_MINCONN, maxconn=DEFAULT_POOL_MAXCONN)
    lots, book, facts = LotLedger(dsn), LivePositionBook(dsn, environment=environment, pg_pool=pg_pool), HealthFactStore(dsn)
    lease_guard = ExecutionLeaseGuard(dsn, pg_pool=pg_pool)
    exit_router = ExitRouter(
        ExitRouterDeps(probe=probe, journal=ExitTicketJournal(dsn, pg_pool=pg_pool), lots=lots, calendar=calendar, profile=resolve_execution_profile(BrokerProfile.ALPACA_REG_ONLY), facts=facts),
        broker, lease_guard=lease_guard, book=book,
    )
    control_consumer = ControlIntentConsumer(
        ControlIntentConsumerDeps(environment=environment, book=book, exit_router=exit_router, broker=BrokerId.ALPACA, dsn=dsn, cancel_adapter=StrategyControlIntentBroker(strategies_by_symbol, cancel_callback), lease_guard=lease_guard, pg_pool=pg_pool)
    )
    runtime = LiveSafetySpineRuntime(
        LiveSafetySpineRuntimeDeps(
            environment=environment, dsn=dsn, lots=lots, book=book, probe=probe, facts=facts,
            lease_guard=lease_guard, exit_router=exit_router, control_consumer=control_consumer,
            calendar=calendar, pg_backend=pg_backend, strategies_by_symbol=strategies_by_symbol, pg_pool=pg_pool,
        )
    )
    runtime_ref.append(runtime)
    return runtime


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
    eval_owner = getattr(req.mode_evaluator, "__self__", None)
    if eval_owner is not None and callable(getattr(eval_owner, "bind_pg_pool", None)):
        eval_owner.bind_pg_pool(spine.pg_pool)
    if callable(getattr(req.pg_backend, "register_close_callback", None)):
        req.pg_backend.register_close_callback(spine.close)  # type: ignore[attr-defined]
    spine.bind_plan_gate_controls(req.cache, req.mode_evaluator)
    spine.bind_strategies(req.plan_items, req.strategies, node=req.node, carry_over_decisions=req.carry_over_decisions)
    return spine


__all__ = [
    "AlpacaRestExitBrokerAdapter",
    "LiveSafetySpineRuntime",
    "LiveSafetySpineRuntimeDeps",
    "NyseSessionCalendarView",
    "PgConnectionPool",
    "SafetySpineAttachRequest",
    "SafetySpineBackgroundWorker",
    "StrategyControlIntentBroker",
    "attach_live_safety_spine",
    "build_live_safety_spine",
    "start_safety_spine_timer",
]
