"""Stateful cross-session `DailyPlanReconciler` with event-loop marshaling and fail-closed reload."""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import threading
import weakref
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import replace
from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING
from typing import Any

from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import _to_decimal
from nautilus_trader.quant.nodes import daily_plan_reconcile_phases as _phases
from nautilus_trader.quant.nodes import live_node_runtime_helpers as _helpers
from nautilus_trader.quant.nodes import live_node_types as _types
from nautilus_trader.quant.nodes.live_guard_sync import hydrate_plan_guards


if TYPE_CHECKING:
    from nautilus_trader.adapters.alpaca import AlpacaExecClientConfig
    from nautilus_trader.model import Bar
    from nautilus_trader.quant.nodes.live_guard_sync import LiveGuardCoordinator
    from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy


logger = logging.getLogger(__name__)


class _SipSyncSchedule(StrEnum):
    INLINE = "INLINE"
    DEFER_TO_CALLER = "DEFER_TO_CALLER"


def _normalize_symbol_map(raw: Any, key_fn: Callable[[Any], str]) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        return {str(k).strip().upper(): v for k, v in raw.items()}
    return {key_fn(v): v for v in raw} if raw is not None else {}


def _bind_assembler_resolver(assembler: Any) -> _types.ResolveInstrumentsFn | None:
    resolver = getattr(assembler, "resolve_instruments_for_items", None)
    if not callable(resolver):
        return None

    def _resolve(
        items: Sequence[PlanItemContract], policy: _types.InstrumentPersistencePolicy, trading_date: date | None,
    ) -> Mapping[str, _types.ResolvedInstrumentEntry]:
        return resolver(items, persistence=policy, trading_date=trading_date)

    return _resolve


def _is_obj_running(obj: Any) -> bool:
    try:
        val = getattr(obj, "is_running", False)
        return bool(val() if callable(val) else val)
    except RuntimeError:
        return False


class DailyPlanReconciler:
    """Cross-session `TradingPlan` rollover reconciler (`reconcile` `Cog <= 10`, `params <= 3`)."""

    def __init__(self, deps: _types.DailyPlanReconcilerDeps, *, config: _types.DailyPlanReconcilerConfig | None = None) -> None:
        cfg = config or _types.DailyPlanReconcilerConfig()
        self._backend, self._telemetry_actor = deps.plan_gate_backend, deps.telemetry_actor
        self._node, self._node_handle = deps.node, deps.node_handle
        self._node_has_trader, self._node_cache = False, None
        self._init_node_handles()
        self._resolve_instruments_fn, self._repository = deps.resolve_instruments_fn, deps.repository
        self._warmup_bar_loader, self._datainfra_config = deps.warmup_bar_loader, deps.datainfra_config
        self._market, self._dsn = str(cfg.market or "US_EQUITY").strip().upper(), cfg.dsn
        self._order_submission, self._protective_stop = cfg.order_submission, cfg.protective_stop
        self._sip_feeder_client = deps.sip_feeder_client or _helpers.SipFeederSubscriptionClient(base_url=cfg.sip_feeder_url)
        self._strategies_by_symbol: dict[str, BaseArchetypeStrategy] = _normalize_symbol_map(
            deps.strategies_by_symbol, lambda s: str(s.archetype_config.instrument_id).split(".", 1)[0].strip().upper(),
        )
        self._plan_items_by_symbol: dict[str, PlanItemContract] = _normalize_symbol_map(deps.plan_items_by_symbol, lambda it: it.symbol)
        self._subscribed_symbols = set(_helpers.SipFeederSubscriptionClient.normalize_symbols(list(self._plan_items_by_symbol) + list(self._strategies_by_symbol)))
        self._trading_date: date | None = getattr(self._backend, "trading_date", None)
        self._last_report: _types.DailyPlanRolloverReport | None = None
        self._guard_coordinator: LiveGuardCoordinator | None = None
        self._routed_alpaca_config: AlpacaExecClientConfig | None = None
        self._owner_thread_id, self._event_loop = threading.get_ident(), None
        self._pending_node_strategies: list[BaseArchetypeStrategy] = []
        self._pending_cache_instruments: list[tuple[Sequence[PlanItemContract], Mapping[str, _types.ResolvedInstrumentEntry], date]] = []
        self._deferred_sip_sync_args: tuple[list[str], list[str]] | None = None
        self._deferred_reload_stop = self._defer_reload_stop_during_reconcile = self._node_reload_required = False
        self._stopped_symbols: set[str] = set()
        self._intraday_defense_ref: weakref.ref[object] | None = None
        self._safety_spine: Any = None
        self.sync_owner_thread_state()

    def _get_node_handle_fn(self) -> Callable[[], object] | None:
        if self._node is None:
            return None
        try:
            handle_fn = getattr(self._node, "handle", None)
        except (AttributeError, RuntimeError) as exc:
            logger.debug("Deferring node.handle inspection: %s", exc)
            return None
        return handle_fn if callable(handle_fn) else None

    def _init_node_handles(self) -> None:
        if self._node is None:
            return
        try:
            self._node_has_trader = hasattr(self._node, "trader")
        except RuntimeError as exc:
            logger.debug("Deferring node.trader inspection: %s", exc)
            self._node_has_trader = False
        if self._node_cache is None:
            try:
                self._node_cache = getattr(self._node, "cache", None)
            except (AttributeError, RuntimeError) as exc:
                logger.debug("Deferring node.cache inspection: %s", exc)
        if self._node_handle is None and not self._node_has_trader:
            handle_fn = self._get_node_handle_fn()
            if handle_fn is not None:
                try:
                    self._node_handle = handle_fn()
                except (AttributeError, RuntimeError) as exc:
                    logger.debug("Deferring node.handle inspection: %s", exc)
                    self._node_handle = None

    @classmethod
    def from_bundle(
        cls, bundle: _types.AssembledLiveNodeBundle, *, assembler: Any | None = None,
        warmup_bar_loader: Callable[[str, str, int], Sequence[Bar]] | None = None,
    ) -> DailyPlanReconciler:
        """Build or reuse a `DailyPlanReconciler` from an assembled `LiveNode` bundle."""
        if bundle.reconciler is not None and assembler is None and warmup_bar_loader is None:
            return bundle.reconciler
        deps = _types.DailyPlanReconcilerDeps(
            plan_gate_backend=bundle.plan_gate_backend, telemetry_actor=bundle.telemetry_actor,
            strategies_by_symbol=bundle.strategies, plan_items_by_symbol=bundle.plan_items,
            node=bundle.node, resolve_instruments_fn=_bind_assembler_resolver(assembler),
            repository=getattr(assembler, "repository", None),
            warmup_bar_loader=warmup_bar_loader or getattr(assembler, "historical_bar_loader", None),
            datainfra_config=getattr(assembler, "datainfra_config", None),
            sip_feeder_client=getattr(assembler, "sip_feeder_client", None),
        )
        cfg = _types.DailyPlanReconcilerConfig(market=getattr(assembler, "market", "US_EQUITY"), dsn=getattr(assembler, "dsn", None))
        reconciler = cls(deps, config=cfg)
        if bundle.guard_coordinator is not None:
            reconciler.bind_live_guard_coordinator(bundle.guard_coordinator, routed_alpaca_config=getattr(assembler, "routed_alpaca_config", None))
        return reconciler

    @property
    def node_reload_required(self) -> bool:
        return self._node_reload_required

    @property
    def trading_date(self) -> date | None:
        return self._trading_date

    @property
    def strategies_by_symbol(self) -> dict[str, BaseArchetypeStrategy]:
        return dict(self._strategies_by_symbol)

    @property
    def plan_items_by_symbol(self) -> dict[str, PlanItemContract]:
        return dict(self._plan_items_by_symbol)

    @property
    def last_report(self) -> _types.DailyPlanRolloverReport | None:
        return self._last_report

    def bind_safety_spine(self, safety_spine: Any) -> None:
        """Bind `LiveSafetySpine` so rollover reconciliations rebind sleeves and mount them."""
        self._safety_spine = safety_spine

    def bind_intraday_defense(self, defense: object | None) -> None:
        """Bind a weak reference to `IntradayCatalystDefenseConsumer`."""
        self._intraday_defense_ref = weakref.ref(defense) if defense is not None else None

    def bind_live_guard_coordinator(
        self, coordinator: LiveGuardCoordinator | None, *, routed_alpaca_config: AlpacaExecClientConfig | None = None,
    ) -> None:
        """Attach a `LiveGuardCoordinator` to refresh borrow and PDT guards during rollover."""
        self._guard_coordinator, self._routed_alpaca_config = coordinator, routed_alpaca_config

    def bind_event_loop(self, loop: asyncio.AbstractEventLoop | None) -> None:
        """Bind the owner asyncio event loop for thread-safe off-thread rollover marshaling."""
        self._event_loop = loop
        if loop is None:
            return
        if self._is_owner_thread():
            self._init_node_handles()
        self._owner_thread_id = threading.get_ident()

    def register_strategy(self, symbol: str, strategy: BaseArchetypeStrategy, plan_item: PlanItemContract | None = None) -> None:
        """Register a strategy on the reconciler and synchronize owner-thread state."""
        norm_sym = str(symbol or "").strip().upper()
        self._strategies_by_symbol[norm_sym] = strategy
        if plan_item is not None:
            self._plan_items_by_symbol[norm_sym] = plan_item
        self.sync_owner_thread_state()

    def resolve_instruments(self, items: Sequence[PlanItemContract], trading_date: date | None = None) -> dict[str, _types.ResolvedInstrumentEntry]:
        """Resolve broker equities via the injected `ResolveInstrumentsFn` seam."""
        if self._resolve_instruments_fn is None or not items:
            return {}
        return dict(self._resolve_instruments_fn(items, _types.InstrumentPersistencePolicy.PERSIST_METADATA, trading_date))

    def close(self) -> None:
        """Release references to LiveNode, telemetry actor, strategies, and collaborators."""
        self._node = self._node_handle = self._node_cache = self._telemetry_actor = None
        self._resolve_instruments_fn = self._event_loop = self._deferred_sip_sync_args = None
        self._intraday_defense_ref = self._guard_coordinator = self._routed_alpaca_config = self._safety_spine = None
        self._deferred_reload_stop = self._defer_reload_stop_during_reconcile = False
        for coll in (self._strategies_by_symbol, self._stopped_symbols, self._pending_node_strategies, self._pending_cache_instruments):
            coll.clear()

    def _is_owner_thread(self) -> bool:
        return threading.get_ident() == getattr(self, "_owner_thread_id", threading.get_ident())

    def _mount_or_queue_strategy(self, strat: BaseArchetypeStrategy) -> None:
        if self._node is None:
            return
        if self._is_owner_thread():
            self._mount_strategy_on_node(strat)
        else:
            self._pending_node_strategies.append(strat)

    def _start_strategy_if_running(self, trader: Any, strat: BaseArchetypeStrategy, sym: str) -> None:
        if not (_is_obj_running(trader) or _is_obj_running(self._node)) or not hasattr(strat, "start") or _is_obj_running(strat):
            return
        try:
            strat.start()
        except Exception as exc:
            _helpers.trip_critical_freeze(self._backend, self._dsn, event_type="LIVE_NODE_STRATEGY_START_FAILED", symbol=sym, reason=str(exc))
            raise

    def _mount_on_trader(self, trader: Any, strat: BaseArchetypeStrategy, sym: str) -> None:
        if hasattr(trader, "add_strategy"):
            try:
                trader.add_strategy(strat)
            except Exception as exc:
                if "already" not in str(exc).lower() and "duplicate" not in str(exc).lower():
                    _helpers.trip_critical_freeze(self._backend, self._dsn, event_type="LIVE_NODE_ADD_STRATEGY_FAILED", symbol=sym, reason=str(exc))
                    raise
        self._start_strategy_if_running(trader, strat, sym)

    def _handle_dynamic_mount_failure(self, strat: BaseArchetypeStrategy, exc: Exception) -> None:
        self._node_reload_required = True
        logger.warning("LiveNode cannot mount strategy %s dynamically (%s); requesting reload for %s", getattr(strat, "id", strat), exc, self._trading_date)
        if self._defer_reload_stop_during_reconcile:
            self._deferred_reload_stop = True
            return
        self._request_node_reload_stop()

    def _mount_strategy_on_node(self, strat: BaseArchetypeStrategy) -> None:
        strat.bind_owner_thread()
        if self._node is None:
            return
        sym = strat.symbol_root() if hasattr(strat, "symbol_root") else str(getattr(strat, "id", strat))
        trader_exc: RuntimeError | None = None
        try:
            trader = getattr(self._node, "trader", None)
        except RuntimeError as exc:
            trader = None
            trader_exc = exc
        if trader is not None:
            self._mount_on_trader(trader, strat, sym)
        elif hasattr(self._node, "add_strategy"):
            try:
                self._node.add_strategy(strat)
            except Exception as exc:
                self._handle_dynamic_mount_failure(strat, exc)
        elif trader_exc is not None:
            self._handle_dynamic_mount_failure(strat, trader_exc)
        if self._backend is not None:
            self._backend.register_plan_sync_callback(strat.on_plan_item_sync_delta)

    def _flush_pending_owner_node_work(self) -> None:
        if not self._is_owner_thread() or self._node is None:
            return
        while self._pending_cache_instruments:
            p_items, p_resolved, p_td = self._pending_cache_instruments.pop(0)
            cache_obj = self._node_cache or _helpers.verify_rust_live_node_contract(self._node)
            if cache_obj is not None:
                self._node_cache = cache_obj
            _helpers.verify_plan_instruments_ready(cache_obj, p_items, p_resolved, readiness_context=_types.InstrumentReadinessContext(pg_backend=self._backend, dsn=self._dsn, trading_date=p_td))
        while self._pending_node_strategies:
            self._mount_strategy_on_node(self._pending_node_strategies.pop(0))

    def sync_owner_thread_state(self) -> None:
        """Flush queued cross-thread strategy orders, pending instruments, and dynamic mounts on the owner thread."""
        for sym, strat in list(self._strategies_by_symbol.items()):
            if self._is_owner_thread():
                strat.bind_owner_thread()
            if hasattr(strat, "is_owner_thread") and strat.is_owner_thread():
                try:
                    strat.flush_cross_thread_orders()
                    strat.open_position_signed_qty()
                    strat.get_open_protective_stop_orders()
                except Exception as exc:
                    _helpers.trip_critical_freeze(self._backend, self._dsn, event_type="LIVE_NODE_FLUSH_CROSS_THREAD_FAILED", symbol=sym, reason=str(exc))
                    raise
        self._flush_pending_owner_node_work()

    def _sync_rollover_guards(self, items: Sequence[PlanItemContract], resolved_inst_map: Mapping[str, _types.ResolvedInstrumentEntry]) -> None:
        if self._guard_coordinator is not None:
            hydrate_plan_guards(self._guard_coordinator, items, resolved_inst_map, self._routed_alpaca_config)

    def _stop_retired_strategy(self, sym: str, strat: BaseArchetypeStrategy) -> None:
        if self._is_owner_thread() and hasattr(strat, "on_stop"):
            try:
                strat.on_stop()
                self._stopped_symbols.add(sym)
            except Exception as exc:
                logger.warning("Failed stopping retired flat strategy %s: %s", sym, exc)

    def _bind_strategy_warmup_loader(self, strat: BaseArchetypeStrategy) -> None:
        strat.bind_warmup_loader(
            lambda s=strat: _helpers.load_warmup_bars_for_strategy_with_sources(s, historical_bar_loader=self._warmup_bar_loader, datainfra_config=self._datainfra_config)
        )

    def _warmup_new_strategy(self, symbol: str, strategy: BaseArchetypeStrategy, warmup_bars_by_symbol: Mapping[str, Sequence[Bar]] | None = None) -> int:
        bars_override = warmup_bars_by_symbol.get(symbol) if warmup_bars_by_symbol else None
        bars = _helpers.load_warmup_bars_for_strategy_with_sources(
            strategy, bars_override=bars_override, historical_bar_loader=self._warmup_bar_loader, datainfra_config=self._datainfra_config,
        )
        return strategy.warmup_historical_bars(bars)

    def reconcile(
        self, trading_date: date, new_plan_items: Sequence[PlanItemContract] | None = None, *, options: _types.ReconcileOptions | None = None,
    ) -> _types.DailyPlanRolloverReport:
        """Reconcile Day `T-1` open positions against Day `T` locked `PlanItemContract`s."""
        opts = options or _types.ReconcileOptions()
        if not self._is_owner_thread() and self._is_event_loop_active():
            return self._reconcile_offthread_to_owner_loop(trading_date, new_plan_items, opts)
        return self._reconcile_on_current_thread(trading_date, new_plan_items, opts, _SipSyncSchedule.INLINE)

    def _needs_warmup_offthread(self, item: PlanItemContract, open_positions_by_symbol: Mapping[str, Decimal] | None) -> bool:
        strat = self._strategies_by_symbol.get(item.symbol)
        if strat is None or item.symbol in self._stopped_symbols:
            return True
        cfg = strat.archetype_config
        if item.strategy_config.archetype_id != cfg.ARCHETYPE_ID or getattr(cfg, "bar_timeframe", None) != item.strategy_config.bar_timeframe:
            return True
        if open_positions_by_symbol is not None and item.symbol in open_positions_by_symbol:
            return _to_decimal(open_positions_by_symbol.get(item.symbol), "0") == Decimal(0)
        return strat.open_position_signed_qty() == Decimal(0)

    def _should_preload_warmup_item(
        self, item: PlanItemContract, vetoed_upper: set[str], offthread_resolved: Mapping[str, _types.ResolvedInstrumentEntry] | None, opts: _types.ReconcileOptions,
    ) -> bool:
        if item.symbol in vetoed_upper or (opts.warmup_bars_by_symbol and item.symbol in opts.warmup_bars_by_symbol):
            return False
        entry = offthread_resolved.get(item.symbol) if offthread_resolved else None
        if entry is not None and entry.status == "INSTRUMENT_UNRESOLVED":
            return False
        return self._needs_warmup_offthread(item, opts.open_positions_by_symbol)

    def _preload_offthread_warmup(
        self, offthread_items: Sequence[PlanItemContract] | None, offthread_resolved: Mapping[str, _types.ResolvedInstrumentEntry] | None, opts: _types.ReconcileOptions,
    ) -> dict[str, Sequence[Bar]] | None:
        warmup_map = dict(opts.warmup_bars_by_symbol) if opts.warmup_bars_by_symbol is not None else None
        if not offthread_items:
            return warmup_map
        vetoed_upper = {str(s).strip().upper() for s in opts.vetoed_symbols if str(s).strip()}
        for it in offthread_items:
            if not self._should_preload_warmup_item(it, vetoed_upper, offthread_resolved, opts):
                continue
            warmup_map = {} if warmup_map is None else warmup_map
            spec = _types.WarmupBarQuerySpec(it.strategy_config.instrument_id, it.strategy_config.bar_timeframe, it.strategy_config.lookback_window)
            warmup_map[it.symbol] = _helpers.load_warmup_bars_for_spec(spec, historical_bar_loader=self._warmup_bar_loader, datainfra_config=self._datainfra_config)
        return warmup_map

    def _load_plan_items(self, trading_date: date, new_plan_items: Sequence[PlanItemContract] | None) -> list[PlanItemContract]:
        if new_plan_items is not None:
            return list(new_plan_items)
        return self._repository.load_locked_plan_items(trading_date=trading_date, market=self._market) if self._repository is not None else []

    def _reconcile_offthread_to_owner_loop(
        self, trading_date: date, new_plan_items: Sequence[PlanItemContract] | None, opts: _types.ReconcileOptions,
    ) -> _types.DailyPlanRolloverReport:
        offthread_items = self._load_plan_items(trading_date, new_plan_items) if (new_plan_items is not None or self._repository is not None) else None
        offthread_resolved = opts.pre_resolved_instruments or (self.resolve_instruments(offthread_items, trading_date) if offthread_items else None)
        owner_opts = replace(opts, warmup_bars_by_symbol=self._preload_offthread_warmup(offthread_items, offthread_resolved, opts), pre_resolved_instruments=offthread_resolved)
        fut: concurrent.futures.Future[_types.DailyPlanRolloverReport] = concurrent.futures.Future()

        def _run_on_owner_loop() -> None:
            try:
                fut.set_result(self._reconcile_on_current_thread(trading_date, offthread_items, owner_opts, _SipSyncSchedule.DEFER_TO_CALLER))
            except Exception as exc:
                fut.set_exception(exc)

        self._deferred_reload_stop = False
        if self._event_loop is None:
            raise RuntimeError("Event loop unbound during off-thread reconcile")
        self._event_loop.call_soon_threadsafe(_run_on_owner_loop)
        res = fut.result(timeout=30.0)
        pending_sip, self._deferred_sip_sync_args = self._deferred_sip_sync_args, None
        if pending_sip is not None:
            res = replace(res, sip_feeder_subscriptions=self._sync_sip_feeder_for_reconcile(pending_sip[0], pending_sip[1]))
            self._last_report = res
        if self._deferred_reload_stop:
            self._deferred_reload_stop = False
            self._request_node_reload_stop()
        return res

    def _verify_or_queue_cache(
        self, trading_date: date, verifiable_items: Sequence[PlanItemContract], resolved_inst_map: Mapping[str, _types.ResolvedInstrumentEntry],
    ) -> None:
        if self._node is None or not (resolved_inst_map or (verifiable_items and self._resolve_instruments_fn is not None)):
            return
        if not self._is_owner_thread():
            self._pending_cache_instruments.append((list(verifiable_items), dict(resolved_inst_map), trading_date))
            return
        cache_obj = self._node_cache or _helpers.verify_rust_live_node_contract(self._node)
        if cache_obj is not None:
            self._node_cache = cache_obj
        _helpers.verify_plan_instruments_ready(cache_obj, verifiable_items, resolved_inst_map, readiness_context=_types.InstrumentReadinessContext(pg_backend=self._backend, dsn=self._dsn, trading_date=trading_date))

    def _load_and_verify_instruments(
        self, trading_date: date, new_plan_items: Sequence[PlanItemContract] | None, pre_resolved: Mapping[str, _types.ResolvedInstrumentEntry] | None,
    ) -> tuple[list[PlanItemContract], dict[str, _types.ResolvedInstrumentEntry]]:
        resolved_items = self._load_plan_items(trading_date, new_plan_items)
        resolved_inst_map: dict[str, _types.ResolvedInstrumentEntry] = dict(pre_resolved or {})
        if not resolved_inst_map and resolved_items:
            resolved_inst_map = self.resolve_instruments(resolved_items, trading_date)
        verifiable = [it for it in resolved_items if (e := resolved_inst_map.get(it.symbol)) is None or e.status != "INSTRUMENT_UNRESOLVED"]
        self._verify_or_queue_cache(trading_date, verifiable, resolved_inst_map)
        self._sync_rollover_guards(verifiable, resolved_inst_map)
        return resolved_items, resolved_inst_map

    def _build_phase_context(
        self, trading_date: date, resolved_inst_map: Mapping[str, _types.ResolvedInstrumentEntry], opts: _types.ReconcileOptions,
    ) -> _phases.ReconcileExecutionContext:
        defer_mount = not self._is_owner_thread() and self._node is not None and not self._node_has_trader
        return _phases.ReconcileExecutionContext(
            trading_date=trading_date, backend=self._backend, telemetry_actor=self._telemetry_actor,
            strategies_by_symbol=self._strategies_by_symbol, plan_items_by_symbol=self._plan_items_by_symbol,
            stopped_symbols=self._stopped_symbols, resolved_instruments=resolved_inst_map,
            warmup_loader=self._warmup_new_strategy, mount_strategy_fn=self._mount_or_queue_strategy,
            bind_warmup_fn=self._bind_strategy_warmup_loader, warmup_bars_by_symbol=opts.warmup_bars_by_symbol,
            order_submission=self._order_submission, protective_stop=self._protective_stop, exit_dispatch_mode=opts.exit_dispatch_mode,
            reload_stop_mode=_types.ReloadStopMode.DEFER_TO_OWNER_LOOP if defer_mount else _types.ReloadStopMode.IMMEDIATE,
            dsn=self._dsn, stop_strategy_fn=self._stop_retired_strategy,
        )

    def _refresh_intraday_defense_calendar(self, trading_date: date, prior_trading_date: date | None) -> None:
        if prior_trading_date is None or trading_date == prior_trading_date or self._intraday_defense_ref is None:
            return
        defense = self._intraday_defense_ref()
        if defense is None or bool(getattr(defense, "is_stopped", False)) or not hasattr(defense, "refresh_macro_calendar_for_date"):
            return
        try:
            defense.refresh_macro_calendar_for_date(trading_date)
        except Exception as macro_exc:
            logger.warning("Intraday macro calendar rollover refresh failed for %s: %s", trading_date.isoformat(), macro_exc)

    def _refresh_post_reconcile_collaborators(self, trading_date: date, prior_trading_date: date | None) -> None:
        if self._telemetry_actor is not None and hasattr(self._telemetry_actor, "set_trading_date"):
            self._telemetry_actor.set_trading_date(trading_date)
        self._refresh_intraday_defense_calendar(trading_date, prior_trading_date)
        if self._safety_spine is not None and hasattr(self._safety_spine, "bind_strategies"):
            from nautilus_trader.quant.nodes._live_spine_co_decisions import (
                load_locked_carry_over_decisions_for_session,
            )

            locked_co = load_locked_carry_over_decisions_for_session(self._dsn, trading_date, self._market)
            self._safety_spine.bind_strategies(
                list(self._plan_items_by_symbol.values()), list(self._strategies_by_symbol.values()),
                node=self._node, carry_over_decisions=locked_co,
            )
        if self._is_owner_thread():
            self.sync_owner_thread_state()

    def _run_symbol_phases(
        self, phase_ctx: _phases.ReconcileExecutionContext, prior_items: Mapping[str, PlanItemContract],
        pos_by_symbol: Mapping[str, Decimal], new_items: Mapping[str, PlanItemContract], vetoed_set: set[str],
    ) -> tuple[list[_types.SymbolRolloverDecision], set[str]]:
        decisions: list[_types.SymbolRolloverDecision] = []
        newly_mounted: set[str] = set()
        for sym in sorted(set(self._strategies_by_symbol) | set(pos_by_symbol) | set(new_items) | vetoed_set):
            inputs = _phases.PhaseSymbolInputs(sym, pos_by_symbol.get(sym, Decimal(0)), self._strategies_by_symbol.get(sym), prior_items.get(sym), new_items.get(sym), sym in vetoed_set)
            outcome = _phases.reconcile_symbol_lifecycle(phase_ctx, inputs)
            if outcome.newly_mounted:
                newly_mounted.add(sym)
            if outcome.decision is not None:
                decisions.append(outcome.decision)
        return decisions, newly_mounted

    def _apply_sip_and_reload(
        self, report: _types.DailyPlanRolloverReport, prior_tracked: set[str], reload_triggered: bool, sip_schedule: _SipSyncSchedule,
    ) -> _types.DailyPlanRolloverReport:
        active_syms = _phases.prioritize_active_rollover_symbols(report.decisions)
        stale_flat_syms = sorted(prior_tracked - set(_helpers.SipFeederSubscriptionClient.normalize_symbols(active_syms)))
        if sip_schedule is _SipSyncSchedule.DEFER_TO_CALLER:
            self._deferred_sip_sync_args, final_report = (active_syms, stale_flat_syms), report
        else:
            self._deferred_sip_sync_args = None
            final_report = replace(report, sip_feeder_subscriptions=self._sync_sip_feeder_for_reconcile(active_syms, stale_flat_syms))
        self._last_report = final_report
        if self._can_request_node_reload() and (self._deferred_reload_stop or reload_triggered):
            if sip_schedule is _SipSyncSchedule.DEFER_TO_CALLER:
                self._deferred_reload_stop = True
            else:
                self._deferred_reload_stop = False
                self._request_node_reload_stop()
        elif sip_schedule is _SipSyncSchedule.INLINE:
            self._deferred_reload_stop = False
        return final_report

    def _reconcile_on_current_thread(
        self, trading_date: date, new_plan_items: Sequence[PlanItemContract] | None, opts: _types.ReconcileOptions, sip_schedule: _SipSyncSchedule,
    ) -> _types.DailyPlanRolloverReport:
        prev_defer_stop, self._defer_reload_stop_during_reconcile = self._defer_reload_stop_during_reconcile, True
        try:
            if self._is_owner_thread():
                self.sync_owner_thread_state()
            resolved_items, resolved_inst_map = self._load_and_verify_instruments(trading_date, new_plan_items, opts.pre_resolved_instruments)
            vetoed_set, new_items = _phases.partition_vetoes_and_plan_items(resolved_items, opts.vetoed_symbols)
            prior_trading_date = self._trading_date
            prior_items, pos_by_symbol = _phases.snapshot_prior_items_and_positions(
                self._strategies_by_symbol, self._plan_items_by_symbol, self._backend, vetoed_set, opts.open_positions_by_symbol,
            )
            self._trading_date = trading_date
            if self._backend is not None and hasattr(self._backend, "set_trading_date"):
                self._backend.set_trading_date(trading_date, clear_runtime_items=True, sync=hasattr(self._backend, "sync_from_db") and new_plan_items is None)
            decisions, newly_mounted = self._run_symbol_phases(
                self._build_phase_context(trading_date, resolved_inst_map, opts), prior_items, pos_by_symbol, new_items, vetoed_set,
            )
            self._refresh_post_reconcile_collaborators(trading_date, prior_trading_date)
            reload_triggered = _phases.resolve_reconcile_reload_needed(prior_trading_date, trading_date, decisions, newly_mounted)
            report = _types.DailyPlanRolloverReport(trading_date=trading_date, decisions=tuple(decisions), sip_feeder_subscriptions=None)
            return self._apply_sip_and_reload(report, set(prior_items) | set(self._subscribed_symbols), reload_triggered, sip_schedule)
        finally:
            self._defer_reload_stop_during_reconcile = prev_defer_stop

    def _sync_sip_feeder_for_reconcile(self, active_syms: list[str], stale_flat_syms: list[str]) -> dict[str, object]:
        readiness_ctx = _types.InstrumentReadinessContext(pg_backend=self._backend, dsn=self._dsn, trading_date=self._trading_date)
        result = _helpers.sync_sip_feeder_with_alert(self._sip_feeder_client, active_syms, stale_flat_syms, readiness_ctx)
        if result.get("status") != "ERROR":
            self._subscribed_symbols = set(_helpers.SipFeederSubscriptionClient.normalize_symbols(active_syms))
        return result

    def _is_event_loop_active(self) -> bool:
        return self._event_loop is not None and not self._event_loop.is_closed() and self._event_loop.is_running()

    def _can_request_node_reload(self) -> bool:
        if self._node is None or self._node_has_trader:
            return False
        if self._node_handle is not None or (self._is_owner_thread() and self._get_node_handle_fn() is not None):
            return True
        return self._is_event_loop_active()

    def _resolve_node_handle_safe(self) -> object | None:
        if self._node_handle is not None or not self._is_owner_thread() or self._node is None:
            return self._node_handle
        handle_fn = self._get_node_handle_fn()
        if handle_fn is None:
            return None
        try:
            self._node_handle = handle_fn()
        except Exception as exc:
            logger.debug("LiveNode handle() failed during rollover reload request: %s", exc)
            return None
        return self._node_handle

    def _stop_handle_safe(self, handle: Any) -> None:
        try:
            handle.stop()
        except Exception as stop_exc:
            logger.debug("LiveNode handle.stop() failed during rollover reload request: %s", stop_exc)

    def _request_node_reload_stop(self) -> None:
        self._node_reload_required = True
        handle = self._resolve_node_handle_safe()
        loop_ready = self._is_event_loop_active()
        if handle is not None and callable(getattr(handle, "stop", None)):
            if not self._is_owner_thread() and loop_ready and self._event_loop is not None:
                self._event_loop.call_soon_threadsafe(handle.stop)
            else:
                self._stop_handle_safe(handle)
        elif not self._is_owner_thread() and self._node is not None and loop_ready and self._event_loop is not None:
            def _stop_on_main_loop() -> None:
                try:
                    handle_fn = self._get_node_handle_fn()
                    h = self._node_handle or (handle_fn() if handle_fn is not None else None)
                except Exception as exc:
                    logger.debug("LiveNode handle() failed on main loop: %s", exc)
                    return
                if h is not None and callable(getattr(h, "stop", None)):
                    self._stop_handle_safe(h)

            self._event_loop.call_soon_threadsafe(_stop_on_main_loop)


__all__ = ["DailyPlanReconciler"]
