"""
Multi-venue `nautilus-live-node` assembler and PG `LISTEN/NOTIFY` plan loader.

Implements SPEC-0007 live node assembly and rollover:
- Loads `LOCKED` `PlanItemContract` items from PostgreSQL via `PlanContractRepository`
  (or awaits `LISTEN nautilus_plan_locked` via event-driven reactive wakeup, zero blind polling `D6.4`).
- Resolves live Alpaca equity metadata via `load_alpaca_equity_instruments` + PG `instrument_metadata_cache`
  before `run_async()` and off-thread prior to `call_soon_threadsafe` rollover.
- Assembles a production `LiveNode` with `DataInfraDataClientFactory`, `AlpacaExecutionClientFactory`,
  Rust `PreTradeRiskGate` (`PostgresPlanGateBackend.as_pre_trade_risk_gate()`),
  `CollaredTwapExecAlgorithm`, `PostgresTelemetryActor`, and `Strategy(StrategyConfig)` instances.
"""

from __future__ import annotations

import concurrent.futures
import json
import logging
import os
import select
import time
import urllib.parse
import urllib.request
import weakref
from dataclasses import replace
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Any
from typing import Callable
from typing import Dict
from typing import Iterable
from typing import List
from typing import Mapping
from typing import Sequence
from typing import Set
from typing import Tuple
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
from quant_kernel.contracts import ConfigCenterPort
from quant_kernel.contracts import ConfigState
from quant_kernel.contracts import ConfigUnavailableError
from quant_kernel.contracts import IbkrProFeeSchedule
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import create_config_center_loader
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.adapters.alpaca import AlpacaExecClientConfig
from nautilus_trader.adapters.datainfra import DataInfraConfig
from nautilus_trader.common import CacheConfig
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveDataEngineConfig
from nautilus_trader.live import LiveExecutionEngineConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.live import LiveRiskEngineConfig
from nautilus_trader.model import Bar
from nautilus_trader.model import Equity
from nautilus_trader.model import TraderId
from nautilus_trader.quant.contracts.execution_seams import DEFAULT_QUOTE_STALE_SECS
from nautilus_trader.quant.contracts.execution_seams import BorrowEligibilityUpdate
from nautilus_trader.quant.contracts.execution_seams import DeferredPlanGateFreezeAdapter
from nautilus_trader.quant.contracts.execution_seams import FreezeLatchRequest
from nautilus_trader.quant.contracts.execution_seams import HeldSessionQuery
from nautilus_trader.quant.contracts.execution_seams import IntradayDefenseDeps
from nautilus_trader.quant.contracts.execution_seams import PersistenceMode
from nautilus_trader.quant.contracts.models import MarketableLimitCollar
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import _to_decimal
from nautilus_trader.quant.contracts.repository import PlanContractRepository
from nautilus_trader.quant.execution_algorithms.collared_twap import COLLARED_TWAP_EXEC_ALGORITHM_ID
from nautilus_trader.quant.execution_algorithms.collared_twap import CollaredTwapExecAlgorithm
from nautilus_trader.quant.execution_algorithms.collared_twap import CollaredTwapExecAlgorithmConfig
from nautilus_trader.quant.governance.plan_gate_backend import PostgresPlanGateBackend
from nautilus_trader.quant.governance.protective_oco_monitor import OcoMonitorConfig
from nautilus_trader.quant.governance.protective_oco_monitor import ProtectiveOcoStoreConfig
from nautilus_trader.quant.governance.protective_oco_monitor import build_protective_oco_monitor
from nautilus_trader.quant.governance.tca_context import OrderTcaContextRegistry
from nautilus_trader.quant.governance.telemetry_actor import PostgresTelemetryActor
from nautilus_trader.quant.governance.telemetry_actor import PostgresTelemetryActorConfig
from nautilus_trader.quant.nodes._config_center_wiring import bind_plan_gate_to_config_port
from nautilus_trader.quant.nodes._config_center_wiring import resolve_live_system_config
from nautilus_trader.quant.nodes._config_center_wiring import should_route_broker_exec
from nautilus_trader.quant.nodes.backtest_runner import _create_default_equity
from nautilus_trader.quant.nodes.daily_plan_reconciler import DailyPlanReconciler
from nautilus_trader.quant.nodes.intraday_catalyst_defense import IntradayCatalystDefenseConsumer
from nautilus_trader.quant.nodes.intraday_catalyst_defense import IntradayDefenseConfig
from nautilus_trader.quant.nodes.live_guard_sync import LiveGuardCoordinator
from nautilus_trader.quant.nodes.live_guard_sync import borrow_update_from_cache_row
from nautilus_trader.quant.nodes.live_guard_sync import cleanup_failed_live_node_build
from nautilus_trader.quant.nodes.live_guard_sync import extract_catalog_entry_parts
from nautilus_trader.quant.nodes.live_guard_sync import hydrate_plan_guards
from nautilus_trader.quant.nodes.live_guard_sync import load_alpaca_catalog_entries_for_live_node
from nautilus_trader.quant.nodes.live_guard_sync import record_live_catalog_item
from nautilus_trader.quant.nodes.live_guard_sync import wire_and_build_node_clients
from nautilus_trader.quant.nodes.live_node_runtime_helpers import SipFeederSubscriptionClient
from nautilus_trader.quant.nodes.live_node_runtime_helpers import emit_critical_instrument_alert
from nautilus_trader.quant.nodes.live_node_runtime_helpers import equity_from_metadata_record
from nautilus_trader.quant.nodes.live_node_runtime_helpers import is_carry_over_item
from nautilus_trader.quant.nodes.live_node_runtime_helpers import (
    load_warmup_bars_for_strategy_with_sources,
)
from nautilus_trader.quant.nodes.live_node_runtime_helpers import sync_sip_feeder_with_alert
from nautilus_trader.quant.nodes.live_node_runtime_helpers import trip_critical_freeze
from nautilus_trader.quant.nodes.live_node_runtime_helpers import verify_plan_instruments_ready
from nautilus_trader.quant.nodes.live_node_runtime_helpers import verify_rust_live_node_contract
from nautilus_trader.quant.nodes.live_node_types import PLAN_LOCKED_NOTIFY_CHANNEL
from nautilus_trader.quant.nodes.live_node_types import AssembledLiveNodeBundle
from nautilus_trader.quant.nodes.live_node_types import DailyPlanReconcilerConfig
from nautilus_trader.quant.nodes.live_node_types import DailyPlanReconcilerDeps
from nautilus_trader.quant.nodes.live_node_types import DailyPlanRolloverReport
from nautilus_trader.quant.nodes.live_node_types import ExtraVenueClientSpec
from nautilus_trader.quant.nodes.live_node_types import InstrumentCriticalAlert
from nautilus_trader.quant.nodes.live_node_types import InstrumentPersistencePolicy
from nautilus_trader.quant.nodes.live_node_types import InstrumentReadinessContext
from nautilus_trader.quant.nodes.live_node_types import LiveNodeAssemblerConfig
from nautilus_trader.quant.nodes.live_node_types import LiveNodeAssemblerDeps
from nautilus_trader.quant.nodes.live_node_types import LiveNodeBuildOptions
from nautilus_trader.quant.nodes.live_node_types import LiveReconcileStopPolicy
from nautilus_trader.quant.nodes.live_node_types import OcoPositionEnforcementPolicy
from nautilus_trader.quant.nodes.live_node_types import OrderSubmissionPolicy
from nautilus_trader.quant.nodes.live_node_types import PlanRolloverListenerConfig
from nautilus_trader.quant.nodes.live_node_types import ResolvedInstrumentEntry
from nautilus_trader.quant.nodes.live_node_types import RolloverLifecycleState
from nautilus_trader.quant.nodes.live_node_types import SipFeederConfigPolicy
from nautilus_trader.quant.nodes.live_node_types import SymbolRolloverDecision
from nautilus_trader.quant.nodes.live_node_types import TelemetryPersistenceMode
from nautilus_trader.quant.nodes.plan_rollover_listener import DailyPlanRolloverListener
from nautilus_trader.quant.strategies.alpha_swing_execution import AlphaSwingExecutionStrategy
from nautilus_trader.quant.strategies.base import BaseArchetypeStrategy
from nautilus_trader.quant.strategies.base import OrderPricingMode
from nautilus_trader.quant.strategies.base import StrategyContractBuildOptions
from nautilus_trader.quant.strategies.base import StrategyProtectiveStopPolicy
from nautilus_trader.quant.strategies.registry import instantiate_strategy_from_contract


def _build_contract_options(
    use_limit_orders: bool,
    submit_protective_stop: bool,
    execution_delay_bars: int = 0,
) -> StrategyContractBuildOptions:
    return StrategyContractBuildOptions(
        pricing_mode=OrderPricingMode.COLLARED_LIMIT if use_limit_orders else OrderPricingMode.MARKET_NO_COLLAR,
        stop_policy=StrategyProtectiveStopPolicy.REQUIRED if submit_protective_stop else StrategyProtectiveStopPolicy.DISABLED,
        execution_delay_bars=execution_delay_bars,
    )


logger = logging.getLogger(__name__)


class EmptyPlanStartupError(RuntimeError, ValueError):
    """Raised when no LOCKED TradingPlan exists in PostgreSQL at startup."""


class PlanWaitTimeoutError(EmptyPlanStartupError, TimeoutError):
    """Raised when waiting on LISTEN nautilus_plan_locked times out without a LOCKED plan."""

TRADING_MODE_ENV_VARS: Tuple[str, ...] = (
    "TRADING_MODE",
    "TRADING_ENVIRONMENT",
    "ALPACA_ENVIRONMENT",
)


def _normalize_mode_token(raw_mode: str, source_name: str = "TRADING_MODE") -> str:
    norm = str(raw_mode or "").strip().upper()
    if norm in ("PAPER", "LIVE"):
        return norm
    raise ValueError(
        f"Invalid trading mode {raw_mode!r} in {source_name}: must be 'PAPER' or 'LIVE' (fail-closed)"
    )


def resolve_trading_mode(explicit_mode: str | None = None) -> str:
    """
    Resolves the canonical trading mode (`"PAPER"` or `"LIVE"`) from `TRADING_MODE`
    (with legacy fallback to `TRADING_ENVIRONMENT` / `ALPACA_ENVIRONMENT`), failing closed
    with `ValueError` if any set mode environment variables conflict or contain an invalid token.
    """
    configured: Dict[str, str] = {}
    for env_key in TRADING_MODE_ENV_VARS:
        raw_val = os.environ.get(env_key, "").strip()
        if not raw_val:
            continue
        configured[env_key] = _normalize_mode_token(raw_val, source_name=env_key)

    distinct_modes = set(configured.values())
    if len(distinct_modes) > 1:
        conflict_desc = ", ".join(f"{k}={v}" for k, v in configured.items())
        raise ValueError(
            f"Conflicting trading mode environment variables detected ({conflict_desc}); "
            "unify on TRADING_MODE=PAPER|LIVE (fail-closed)"
        )

    if explicit_mode is not None and str(explicit_mode).strip() != "":
        norm_explicit = _normalize_mode_token(str(explicit_mode), source_name="explicit_mode")
        if configured and any(v != norm_explicit for v in configured.values()):
            conflict_desc = ", ".join(f"{k}={v}" for k, v in configured.items())
            raise ValueError(
                f"Explicit trading_mode={norm_explicit} conflicts with environment ({conflict_desc}) (fail-closed)"
            )
        return norm_explicit

    if configured:
        for env_key in TRADING_MODE_ENV_VARS:
            if env_key in configured:
                return configured[env_key]

    return "PAPER"


def validate_paper_live_isolation(
    trading_mode: str,
    api_key: str,
    api_secret: str,
    base_url: str = "",
) -> None:
    """Enforces strict fail-closed credential and endpoint isolation between PAPER and LIVE modes."""
    mode = _normalize_mode_token(trading_mode, source_name="trading_mode")
    trimmed_key = str(api_key or "").strip()
    upper_key = trimmed_key.upper()
    trimmed_secret = str(api_secret or "").strip()
    upper_secret = trimmed_secret.upper()
    clean_url = str(base_url or "").strip().rstrip("/").lower()
    clean_url = clean_url.removesuffix("/v2")

    if mode == "LIVE":
        if not trimmed_key:
            raise ValueError("LIVE trading mode requires a non-empty API key (fail-closed)")
        if upper_key.startswith("PK") or "PAPER" in upper_key:
            raise ValueError(
                f"LIVE trading mode cannot use paper API key {trimmed_key!r} (fail-closed)"
            )
        if "PAPER" in upper_secret:
            raise ValueError("LIVE trading mode cannot use paper API secret (fail-closed)")
        if "paper" in clean_url:
            raise ValueError(
                f"LIVE trading mode cannot use paper base URL {base_url!r} (fail-closed)"
            )
    else:
        if upper_key.startswith("AK") or "LIVE" in upper_key:
            raise ValueError(
                f"PAPER trading mode cannot use live API key {trimmed_key!r} (fail-closed)"
            )
        if "LIVE" in upper_secret:
            raise ValueError("PAPER trading mode cannot use live API secret (fail-closed)")
        if "api.alpaca.markets" in clean_url and "paper" not in clean_url:
            raise ValueError(
                f"PAPER trading mode cannot use live Alpaca base URL {base_url!r} (fail-closed)"
            )


def _first_env_val(names: tuple[str, ...], default: str = "") -> str:
    for name in names:
        val = os.environ.get(name, "").strip()
        if val:
            return val
    return default


def _resolve_alpaca_env_tuple(trading_mode: str) -> tuple[str, str, str]:
    prefix = "APCA_LIVE_" if trading_mode == "LIVE" else "APCA_PAPER_"
    default_url = "https://api.alpaca.markets" if trading_mode == "LIVE" else "https://paper-api.alpaca.markets"
    return (
        _first_env_val((f"{prefix}API_KEY_ID", "APCA_API_KEY_ID", "ALPACA_API_KEY")),
        _first_env_val((f"{prefix}API_SECRET_KEY", "APCA_API_SECRET_KEY", "ALPACA_API_SECRET")),
        _first_env_val((f"{prefix}BASE_URL", "APCA_API_BASE_URL", "ALPACA_BASE_URL"), default_url),
    )


def build_alpaca_config_from_env(explicit_mode: str | None = None) -> AlpacaExecClientConfig:
    trading_mode = resolve_trading_mode(explicit_mode)
    is_live = trading_mode == "LIVE"
    api_key, api_secret, base_url = _resolve_alpaca_env_tuple(trading_mode)
    if not api_key or not api_secret:
        raise RuntimeError(f"Alpaca {trading_mode} credentials missing (fail-closed): API key and secret are required")
    validate_paper_live_isolation(trading_mode=trading_mode, api_key=api_key, api_secret=api_secret, base_url=base_url)
    return AlpacaExecClientConfig(api_key=api_key, api_secret=api_secret, environment="live" if is_live else "paper", http_base_url=base_url)


class PgCalendarHeldSessionHydrator:
    """Hydrates held open exchange sessions from PG `orders`/`trading_positions` + `:8012`/`market_calendar`."""

    def __init__(self, dsn: str, calendar_service_url: str | None = None) -> None:
        self._dsn = resolve_database_dsn(dsn)
        self._calendar_service_url = (calendar_service_url or os.environ.get("CALENDAR_SERVICE_URL", "")).strip().rstrip("/")

    def resolve_entry_fill_date(self, symbol: str) -> date | None:
        norm_sym = str(symbol or "").split(".", 1)[0].strip().upper()
        if not norm_sym:
            return None
        conn = psycopg2.connect(self._dsn)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COALESCE("
                    "(SELECT (created_at AT TIME ZONE 'America/New_York')::date FROM orders "
                    "WHERE UPPER(symbol) = %s AND UPPER(status) IN ('FILLED', 'PARTIALLY_FILLED') AND filled_qty > 0 ORDER BY created_at DESC LIMIT 1), "
                    "(SELECT (updated_at AT TIME ZONE 'America/New_York')::date FROM trading_positions "
                    "WHERE UPPER(symbol) = %s AND ABS(qty) > 1e-9 ORDER BY updated_at DESC LIMIT 1))",
                    (norm_sym, norm_sym),
                )
                row = cur.fetchone()
                return row[0] if row and row[0] is not None else None
        finally:
            conn.close()

    def _fetch_open_sessions_http(self, query: HeldSessionQuery) -> Set[date]:
        params = urllib.parse.urlencode({"market": query.market, "start": query.entry_fill_date.isoformat(), "end": query.current_trading_date.isoformat()})
        req = urllib.request.Request(f"{self._calendar_service_url}/v1/calendar/days?{params}")
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        days = payload.get("days", payload) if isinstance(payload, Mapping) else payload
        return {date.fromisoformat(str(d["trading_date"])[:10]) for d in (days or ()) if isinstance(d, Mapping) and bool(d.get("is_open", True)) and d.get("trading_date")}

    def _fetch_open_sessions_pg(self, query: HeldSessionQuery) -> Set[date]:
        conn = psycopg2.connect(self._dsn)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT trading_date FROM market_calendar WHERE market = %s AND trading_date BETWEEN %s AND %s AND is_open = TRUE",
                    (query.market, query.entry_fill_date, query.current_trading_date),
                )
                return {r[0] for r in (cur.fetchall() or ()) if r and r[0] is not None}
        finally:
            conn.close()

    def count_held_sessions_since_entry(self, query: HeldSessionQuery) -> Set[date]:
        if query.current_trading_date < query.entry_fill_date:
            return set()
        return self._fetch_open_sessions_http(query) if self._calendar_service_url else self._fetch_open_sessions_pg(query)


def _resolve_initial_collar(active_items: Sequence[PlanItemContract], system_config: SystemConfig | None) -> MarketableLimitCollar:
    if active_items:
        return active_items[0].risk_envelope.collar
    exec_cfg = system_config.execution if system_config is not None else SystemConfig().execution
    return MarketableLimitCollar(limit_collar_pct=Decimal(str(exec_cfg.limit_collar_pct)), limit_collar_atr=Decimal(str(exec_cfg.limit_collar_atr)))


def create_live_config_loader(dsn: str) -> ConfigCenterPort:
    """Create a `ConfigCenterPort` loader for `nautilus-live` from the canonical PG DSN."""
    return create_config_center_loader(resolve_database_dsn(dsn))


def build_live_node_from_config_port(dsn: str, config_port: ConfigCenterPort) -> AssembledLiveNodeBundle:
    """Refresh `config_port` fail-closed, build `LiveNode`, and subscribe PlanGate reload."""
    snap = config_port.refresh()
    if snap.state is not ConfigState.OK or snap.config is None:
        raise ConfigUnavailableError(snap.error or "LiveNode startup aborted: config unavailable")
    trading_mode = resolve_trading_mode()
    env_mode = Environment.LIVE if trading_mode == "LIVE" else Environment.SANDBOX
    raw_td = os.environ.get("TRADING_DATE", "").strip()
    td = date.fromisoformat(raw_td[:10]) if raw_td else datetime.now(ZoneInfo("America/New_York")).date()
    assembler = NautilusLiveNodeAssembler(
        dsn=dsn, alpaca_config=build_alpaca_config_from_env(trading_mode), environment=env_mode,
        market=os.environ.get("TRADING_MARKET", "US_EQUITY"), system_config=snap.config,
        require_sip_feeder_configured=trading_mode in ("LIVE", "PAPER"),
    )
    assembler.bind_config_port(config_port)
    return assembler.build_live_node(trading_date=td, submit_protective_stop=True)


def _build_live_risk_engine_config(items: Sequence[PlanItemContract], *, system_config: SystemConfig | None = None) -> LiveRiskEngineConfig:
    sys_cfg = system_config or SystemConfig()
    max_slices = max([int(getattr(it.execution_spec, "num_slices", 4) or 4) for it in items], default=4)
    max_positions = max(1, int(getattr(sys_cfg.admission, "max_new_positions_per_day", 2) or 2))
    submit_limit = max(30, len(items) * max_slices * max_positions * 2)
    modify_limit = max(submit_limit, len(items) * max_slices * max_positions * 4)
    return LiveRiskEngineConfig(max_notional_per_order=None, max_order_submit_rate=f"{submit_limit}/00:01:00", max_order_modify_rate=f"{modify_limit}/00:01:00")


class NautilusLiveNodeAssembler:
    """Builds and wires a production `LiveNode` from PostgreSQL `LOCKED` `PlanItemContract` items."""

    def __init__(
        self,
        dsn: str | None = None,
        datainfra_config: DataInfraConfig | None = None,
        alpaca_config: AlpacaExecClientConfig | None = None,
        extra_exec_clients: Sequence[ExtraVenueClientSpec] | None = None,
        node_name: str = "nautilus-live-node",
        trader_id: str = "TRADER-LIVE-001",
        environment: Environment | None = None,
        market: str = "US_EQUITY",
        reconciliation_enabled: bool = True,
        reconciliation_lookback_mins: int = 1440,
        open_check_interval_secs: float | None = None,
        position_check_interval_secs: float | None = None,
        cache_config: CacheConfig | None = None,
        historical_bar_loader: Callable[[str, str, int], Sequence[Bar]] | None = None,
        warmup_on_build: bool | None = None,
        sip_feeder_url: str | None = None,
        sip_feeder_client: SipFeederSubscriptionClient | None = None,
        system_config: SystemConfig | None = None,
        fee_schedule: IbkrProFeeSchedule | None = None,
        instrument_loader: Callable[..., List[Equity]] | None = None,
        resolve_instruments_via_alpaca: bool | None = None,
        require_sip_feeder_configured: bool | None = None,
    ) -> None:
        resolved_mode = resolve_trading_mode()
        self._dsn = resolve_database_dsn(dsn)
        self._explicit_datainfra_config = datainfra_config
        self._datainfra_config = datainfra_config or self._build_default_datainfra_config()
        self._alpaca_config = alpaca_config
        self._extra_exec_clients = tuple(extra_exec_clients or ())
        self._node_name = str(node_name or "nautilus-live-node").strip()
        self._trader_id = str(trader_id or "TRADER-LIVE-001").strip()
        self._environment = (
            environment
            if environment is not None
            else (
                Environment.LIVE
                if resolved_mode == "LIVE"
                else Environment.SANDBOX
            )
        )
        self._market = str(market or "US_EQUITY").strip().upper()
        self._reconciliation_enabled = bool(reconciliation_enabled)
        self._reconciliation_lookback_mins = max(60, int(reconciliation_lookback_mins))
        default_reconcile_secs = float(
            os.environ.get("NAUTILUS_RECONCILE_INTERVAL_SECS", "30.0") or 30.0
        )
        self._open_check_interval_secs = (
            float(open_check_interval_secs)
            if open_check_interval_secs is not None
            else default_reconcile_secs
        )
        self._position_check_interval_secs = (
            float(position_check_interval_secs)
            if position_check_interval_secs is not None
            else default_reconcile_secs
        )
        self._cache_config = cache_config
        self._historical_bar_loader = historical_bar_loader
        self._warmup_on_build = (
            bool(warmup_on_build)
            if warmup_on_build is not None
            else bool(historical_bar_loader is not None)
        )
        self._sip_feeder_client = sip_feeder_client or SipFeederSubscriptionClient(
            base_url=sip_feeder_url,
            config_policy=(
                SipFeederConfigPolicy.REQUIRE_CONFIGURED
                if require_sip_feeder_configured
                else SipFeederConfigPolicy.OPTIONAL
            ),
        )
        self._system_config = system_config
        self._config_port: ConfigCenterPort | None = None
        self._fee_schedule = fee_schedule or IbkrProFeeSchedule()
        self._instrument_loader = instrument_loader
        self._resolve_instruments_via_alpaca = resolve_instruments_via_alpaca
        self._repo = PlanContractRepository(dsn=self._dsn)

    def bind_config_port(self, config_port: ConfigCenterPort) -> ConfigCenterPort:
        """Bind a `ConfigCenterPort` for live reload and fail-closed entry gating."""
        self._config_port = config_port
        self._system_config = resolve_live_system_config(config_port, self._system_config)
        return config_port

    def resolve_instruments_for_items(
        self,
        items: Sequence[PlanItemContract],
        persistence: InstrumentPersistencePolicy = InstrumentPersistencePolicy.PERSIST_METADATA,
        trading_date: date | None = None,
    ) -> Dict[str, ResolvedInstrumentEntry]:
        """
        Resolves Alpaca `Equity` instruments (plus `instrument_metadata_cache` persistence/fallback).

        - `NEW_ENTRY` failure/untradable -> status=`INSTRUMENT_UNRESOLVED`, `CANCELLED` in PG + `CRITICAL` alert,
          isolated so valid symbols proceed.
        - `CARRY_OVER` transient API error -> restore from `instrument_metadata_cache`, status=`DEGRADED_CACHED_INSTRUMENT`.
        - `CARRY_OVER` confirmed venue halt/untradable (`ValueError`) -> status=`VENUE_HALTED_FROZEN` + `CRITICAL` alert,
          preserving reconciliation `Equity` in cache while freezing auto-modifies.
        """
        if not items:
            return {}
        persist_to_db = persistence is InstrumentPersistencePolicy.PERSIST_METADATA
        items_by_sym: Dict[str, PlanItemContract] = {item.symbol: item for item in items}

        if self._instrument_loader is not None:
            use_alpaca = True
        elif self._resolve_instruments_via_alpaca is not None:
            use_alpaca = bool(self._resolve_instruments_via_alpaca)
        else:
            api_key = str(getattr(self._alpaca_config, "api_key", "") or "")
            masked_key_id = str(getattr(self._alpaca_config, "masked_key_id", "") or "")
            use_alpaca = self._alpaca_config is not None and bool(api_key or masked_key_id)

        syms = sorted(items_by_sym.keys())
        cached_rows: Dict[str, Dict[str, Any]] = {}
        if persist_to_db and self._repo is not None:
            try:
                cached_rows = self._repo.load_instrument_metadata_cache(syms)
            except Exception as exc:
                logger.warning("Failed loading instrument_metadata_cache: %s", exc)

        resolved: Dict[str, ResolvedInstrumentEntry] = {}
        if not use_alpaca:
            for sym in syms:
                item = items_by_sym[sym]
                venue_str = (
                    item.strategy_config.instrument_id.split(".", 1)[1].strip().upper()
                    if "." in item.strategy_config.instrument_id
                    else (item.venue or "ALPACA")
                )
                ref_px = float(item.risk_envelope.reference_price or 0.0)
                if sym in cached_rows:
                    eq = equity_from_metadata_record(
                        cached_rows[sym],
                        venue_str,
                        ref_price=ref_px if ref_px > 0.0 else None,
                    )
                    borrow_up = borrow_update_from_cache_row(sym, cached_rows[sym])
                else:
                    eq = _create_default_equity(
                        sym,
                        venue_str,
                        ref_price=ref_px if ref_px > 0.0 else None,
                    )
                    borrow_up = None
                resolved[sym] = ResolvedInstrumentEntry(
                    symbol=sym,
                    instrument=eq,
                    status="RESOLVED_OFFLINE",
                    borrow_update=borrow_up,
                )
            return resolved

        loader = self._instrument_loader or load_alpaca_catalog_entries_for_live_node
        ref_prices = {
            sym: float(items_by_sym[sym].risk_envelope.reference_price)
            for sym in syms
            if items_by_sym[sym].risk_envelope.reference_price > Decimal(0)
        }
        venue_default = items_by_sym[syms[0]].venue or "ALPACA"
        live_map: Dict[str, tuple[Equity, BorrowEligibilityUpdate | None, Dict[str, Any] | None]] = {}
        try:
            batch_eqs = loader(
                syms,
                config=self._alpaca_config,
                ref_prices=ref_prices,
                venue=venue_default,
            )
            for raw_obj in batch_eqs or ():
                eq, borrow_up, meta = extract_catalog_entry_parts(raw_obj)
                eq_sym = str(eq.id.symbol).split(".", 1)[0].strip().upper()
                if eq_sym:
                    live_map[eq_sym] = (eq, borrow_up, meta)
        except Exception as batch_exc:
            logger.warning(
                "Batch Alpaca instrument resolution failed (%s); isolating per symbol",
                batch_exc,
            )

        upserts: List[Dict[str, Any]] = []
        for sym in syms:
            item = items_by_sym[sym]
            venue_str = (
                item.strategy_config.instrument_id.split(".", 1)[1].strip().upper()
                if "." in item.strategy_config.instrument_id
                else (item.venue or venue_default)
            )
            ref_px = float(item.risk_envelope.reference_price or 0.0)
            if sym in live_map:
                record_live_catalog_item(sym, live_map[sym], upserts, resolved, ResolvedInstrumentEntry)
                continue

            try:
                single_eqs = loader(
                    [sym], config=self._alpaca_config, ref_prices=({sym: ref_px} if ref_px > 0.0 else {}), venue=venue_str,
                )
                if not single_eqs:
                    raise ValueError(f"Alpaca returned empty instrument list for {sym}")
                record_live_catalog_item(sym, extract_catalog_entry_parts(single_eqs[0]), upserts, resolved, ResolvedInstrumentEntry)
            except Exception as exc:
                is_confirmed_untradable = isinstance(exc, ValueError)
                if is_carry_over_item(item):
                    if sym in cached_rows:
                        eq = equity_from_metadata_record(
                            cached_rows[sym],
                            venue_str,
                            ref_price=ref_px if ref_px > 0.0 else None,
                        )
                    else:
                        eq = _create_default_equity(
                            sym,
                            venue_str,
                            ref_price=ref_px if ref_px > 0.0 else None,
                        )
                    if is_confirmed_untradable:
                        if persist_to_db:
                            emit_critical_instrument_alert(
                                self._dsn,
                                InstrumentCriticalAlert(
                                    event_type="VENUE_HALTED_FROZEN",
                                    symbol=sym,
                                    title=f"Carry-over instrument {sym} untradable/halted at venue",
                                    body=str(exc),
                                    payload={
                                        "symbol": sym,
                                        "item_id": str(item.item_id),
                                        "trading_date": str(trading_date or ""),
                                        "reason": str(exc),
                                    },
                                ),
                            )
                        resolved[sym] = ResolvedInstrumentEntry(
                            symbol=sym,
                            instrument=eq,
                            status="VENUE_HALTED_FROZEN",
                            reason=str(exc),
                        )
                    else:
                        logger.warning(
                            "Carry-over %s using DEGRADED_CACHED_INSTRUMENT after transient API error: %s",
                            sym,
                            exc,
                        )
                        resolved[sym] = ResolvedInstrumentEntry(
                            symbol=sym,
                            instrument=eq,
                            status="DEGRADED_CACHED_INSTRUMENT",
                            reason=str(exc),
                        )
                else:
                    if persist_to_db and self._repo is not None:
                        try:
                            self._repo.update_item_status(
                                item.item_id,
                                "CANCELLED",
                                actor="nautilus:live_node",
                                reason=f"INSTRUMENT_UNRESOLVED: {exc}",
                            )
                        except Exception as status_exc:
                            logger.warning(
                                "Failed updating %s status to CANCELLED: %s",
                                sym,
                                status_exc,
                            )
                    if persist_to_db:
                        emit_critical_instrument_alert(
                            self._dsn,
                            InstrumentCriticalAlert(
                                event_type="INSTRUMENT_UNRESOLVED",
                                symbol=sym,
                                title=f"NEW_ENTRY instrument {sym} failed Alpaca resolution",
                                body=str(exc),
                                payload={
                                    "symbol": sym,
                                    "item_id": str(item.item_id),
                                    "trading_date": str(trading_date or ""),
                                    "reason": str(exc),
                                },
                            ),
                        )
                    resolved[sym] = ResolvedInstrumentEntry(
                        symbol=sym,
                        instrument=None,
                        status="INSTRUMENT_UNRESOLVED",
                        reason=str(exc),
                    )

        if upserts and persist_to_db and self._repo is not None:
            try:
                self._repo.upsert_instrument_metadata_cache(upserts)
            except Exception as cache_exc:
                logger.warning("Failed upserting instrument_metadata_cache: %s", cache_exc)
        return resolved

    @staticmethod
    def _build_default_datainfra_config() -> DataInfraConfig:
        from urllib.parse import quote

        ch_url = (
            os.environ.get("DATAINFRA_CLICKHOUSE_URL")
            or os.environ.get("CLICKHOUSE_URL")
            or os.environ.get("CLICKHOUSE_HTTP_URL")
            or ""
        ).strip()
        ch_user = (
            os.environ.get("DATAINFRA_CLICKHOUSE_USER")
            or os.environ.get("CLICKHOUSE_USER")
            or os.environ.get("CH_USER")
            or ""
        ).strip()
        ch_pw = (
            os.environ.get("DATAINFRA_CLICKHOUSE_PASSWORD")
            or os.environ.get("CLICKHOUSE_PASSWORD")
            or os.environ.get("CH_PASSWORD")
            or ""
        ).strip()
        if not ch_url:
            ch_host = os.environ.get("CH_HOST", "127.0.0.1").strip()
            ch_port = (os.environ.get("CH_HTTP_PORT") or os.environ.get("CH_PORT") or "8123").strip()
            if ch_user:
                ch_url = f"http://{ch_host}:{ch_port}/?user={quote(ch_user)}&password={quote(ch_pw)}"
            else:
                ch_url = f"http://{ch_host}:{ch_port}"
        elif ch_user and "user=" not in ch_url and "@" not in ch_url:
            sep = "&" if "?" in ch_url else "?"
            ch_url = f"{ch_url}{sep}user={quote(ch_user)}&password={quote(ch_pw)}"
        ch_db = (
            os.environ.get("DATAINFRA_CLICKHOUSE_DATABASE")
            or os.environ.get("CLICKHOUSE_DATABASE")
            or os.environ.get("CH_DB")
            or "quant_market_data"
        ).strip()
        brokers_raw = (
            os.environ.get("DATAINFRA_KAFKA_BROKERS")
            or os.environ.get("KAFKA_BROKERS")
            or "127.0.0.1:9092"
        )
        brokers = [b.strip() for b in brokers_raw.split(",") if b.strip()]
        cal_url = (
            os.environ.get("DATAINFRA_CALENDAR_SERVICE_URL")
            or os.environ.get("CALENDAR_SERVICE_URL")
            or "http://127.0.0.1:8012"
        ).strip()
        venue = (
            os.environ.get("DATAINFRA_DEFAULT_VENUE")
            or os.environ.get("DEFAULT_VENUE")
            or "ALPACA"
        ).strip().upper()
        return DataInfraConfig(
            clickhouse_url=ch_url,
            clickhouse_database=ch_db,
            kafka_brokers=brokers,
            kafka_group_id=os.environ.get("KAFKA_GROUP_ID", "nautilus-datainfra-live"),
            calendar_service_url=cal_url,
            default_venue=venue,
        )

    @property
    def sip_feeder_client(self) -> SipFeederSubscriptionClient:
        return self._sip_feeder_client

    @property
    def market(self) -> str:
        return self._market

    @property
    def datainfra_config(self) -> DataInfraConfig:
        return self._datainfra_config

    @property
    def historical_bar_loader(self) -> Callable[[str, str, int], Sequence[Bar]] | None:
        return self._historical_bar_loader

    @property
    def routed_alpaca_config(self) -> AlpacaExecClientConfig | None:
        return self._alpaca_config if should_route_broker_exec(self._alpaca_config, self._system_config, "alpaca") else None

    def _sync_sip_feeder_subscriptions(
        self,
        active_symbols: Iterable[str],
        *,
        remove_symbols: Iterable[str] = (),
        pg_backend: Any | None = None,
    ) -> Dict[str, Any]:
        return sync_sip_feeder_with_alert(
            self._sip_feeder_client,
            list(active_symbols),
            list(remove_symbols),
            readiness_context=InstrumentReadinessContext(pg_backend=pg_backend, dsn=self._dsn),
        )

    @property
    def dsn(self) -> str:
        return self._dsn

    @property
    def repository(self) -> PlanContractRepository:
        return self._repo

    def _has_locked_plan(self, trading_date: date) -> bool:
        has_locked_fn = getattr(self._repo, "has_locked_plan", None)
        if not callable(has_locked_fn):
            return False
        try:
            return bool(has_locked_fn(trading_date=trading_date, market=self._market))
        except TypeError:
            return bool(has_locked_fn(trading_date, self._market))

    def _hydrate_carry_over_items(
        self,
        trading_date: date,
        locked_items: Sequence[PlanItemContract],
        *,
        allow_db_query: bool = True,
    ) -> List[PlanItemContract]:
        combined = list(locked_items)
        if not allow_db_query:
            return combined
        load_co_fn = getattr(
            self._repo, "load_carry_over_items_for_open_positions", None
        )
        if not callable(load_co_fn):
            return combined
        existing_idx_by_sym = {it.symbol: idx for idx, it in enumerate(combined)}
        existing_syms = set(existing_idx_by_sym.keys())
        resolved_env = "LIVE" if self._environment == Environment.LIVE else "PAPER"
        try:
            carry_over = load_co_fn(
                trading_date=trading_date,
                market=self._market,
                excluded_symbols=set(),
                broker="alpaca",
                environment=resolved_env,
            )
        except TypeError:
            try:
                carry_over = load_co_fn(
                    trading_date=trading_date,
                    market=self._market,
                    excluded_symbols=set(),
                )
            except TypeError:
                carry_over = load_co_fn(trading_date, self._market, set())
        for co_item in carry_over or ():
            if co_item.symbol not in existing_syms:
                combined.append(co_item)
                existing_syms.add(co_item.symbol)
            else:
                idx = existing_idx_by_sym[co_item.symbol]
                existing_it = combined[idx]
                co_st = str(
                    getattr(co_item, "carry_over_status", None)
                    or co_item.sizing_trace.get("carry_over_status")
                    or ""
                ).strip().upper()
                if (
                    co_item.risk_envelope.side != existing_it.risk_envelope.side
                    or co_st == "THESIS_INVALIDATED_EXIT"
                ):
                    inv_trace = dict(co_item.sizing_trace)
                    inv_trace["carry_over_status"] = "THESIS_INVALIDATED_EXIT"
                    combined[idx] = replace(
                        co_item,
                        risk_envelope=replace(
                            co_item.risk_envelope,
                            approved_qty_cap=Decimal(0),
                        ),
                        status="EXPIRED",
                        carry_over_status="THESIS_INVALIDATED_EXIT",
                        sizing_trace=inv_trace,
                    )
                    continue
                co_stop = co_item.risk_envelope.initial_stop_price
                cur_stop = existing_it.risk_envelope.initial_stop_price
                if co_stop > Decimal(0):
                    if existing_it.risk_envelope.side == PlanSide.LONG:
                        tight_stop = max(cur_stop, co_stop)
                    else:
                        tight_stop = min(cur_stop, co_stop) if cur_stop > Decimal(0) else co_stop
                else:
                    tight_stop = cur_stop
                merged_trace = dict(existing_it.sizing_trace)
                merged_trace.setdefault("carry_over_status", "RENEWED_ACTIVE")
                if "carry_over_position_qty" not in merged_trace:
                    raw_co_q = co_item.sizing_trace.get("carry_over_position_qty")
                    merged_trace["carry_over_position_qty"] = (
                        str(raw_co_q) if raw_co_q is not None else str(co_item.filled_qty)
                    )
                tightened_tp = BaseArchetypeStrategy._clear_crossed_take_profit(
                    existing_it.risk_envelope.side,
                    tight_stop,
                    existing_it.risk_envelope.take_profit_price,
                )
                combined[idx] = replace(
                    existing_it,
                    risk_envelope=replace(
                        existing_it.risk_envelope,
                        initial_stop_price=tight_stop,
                        take_profit_price=tightened_tp,
                    ),
                    sizing_trace=merged_trace,
                    filled_qty=max(existing_it.filled_qty, co_item.filled_qty),
                )
        return combined

    def load_warmup_bars_for_strategy(
        self,
        strategy: BaseArchetypeStrategy,
        *,
        bars_override: Sequence[Bar] | None = None,
    ) -> List[Bar]:
        """
        Queries ClickHouse `DataInfraCatalog` (or `historical_bar_loader`) for the trailing
        `max(lookback_window * 3, 120)` bars required to warm up `strategy`.
        """
        return load_warmup_bars_for_strategy_with_sources(
            strategy,
            bars_override=bars_override,
            historical_bar_loader=self._historical_bar_loader,
            datainfra_config=self._datainfra_config,
        )

    def warmup_strategy_from_catalog(
        self,
        strategy: BaseArchetypeStrategy,
        bars: Sequence[Bar] | None = None,
    ) -> int:
        """
        Populates `strategy`'s rolling indicator windows using historical bars (`max(lookback_window * 3, 120)`)
        under `_in_warmup=True` without emitting any orders.
        """
        resolved_bars = self.load_warmup_bars_for_strategy(
            strategy,
            bars_override=bars,
        )
        return strategy.warmup_historical_bars(resolved_bars)

    def load_locked_plan_items_or_wait(
        self,
        trading_date: date | str,
        listen_timeout_secs: float = 0.0,
    ) -> List[PlanItemContract]:
        """
        Loads today's `LOCKED` `PlanItemContract` list (plus any open overnight carry-over positions)
        or waits via PG `LISTEN nautilus_plan_locked`. Returns immediately (including `[]`) when a
        `LOCKED` 0-item `LOCKED_NO_TRADE` plan is present in `trading_plans`.
        """
        td = (
            date.fromisoformat(str(trading_date)[:10])
            if isinstance(trading_date, str)
            else trading_date
        )
        existing = self._repo.load_locked_plan_items(
            trading_date=td,
            market=self._market,
        )
        if existing or self._has_locked_plan(td):
            return self._hydrate_carry_over_items(td, existing, allow_db_query=True)

        if listen_timeout_secs <= 0.0:
            raise EmptyPlanStartupError(
                f"No LOCKED TradingPlan items found in PostgreSQL for market={self._market} "
                f"trading_date={td.isoformat()} (fail-closed)"
            )

        conn = psycopg2.connect(self._dsn, connect_timeout=5)
        try:
            conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            with conn.cursor() as cur:
                cur.execute(f"LISTEN {PLAN_LOCKED_NOTIFY_CHANNEL};")
                rechecked = self._repo.load_locked_plan_items(
                    trading_date=td,
                    market=self._market,
                )
                if rechecked or self._has_locked_plan(td):
                    return self._hydrate_carry_over_items(
                        td, rechecked, allow_db_query=True
                    )

                deadline = time.monotonic() + float(listen_timeout_secs)
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.0:
                        break
                    ready, _, _ = select.select([conn], [], [], remaining)
                    if not ready:
                        break
                    conn.poll()
                    while conn.notifies:
                        _ = conn.notifies.pop(0)
                    notified_items = self._repo.load_locked_plan_items(
                        trading_date=td,
                        market=self._market,
                    )
                    if notified_items or self._has_locked_plan(td):
                        return self._hydrate_carry_over_items(
                            td, notified_items, allow_db_query=True
                        )
        finally:
            conn.close()

        raise PlanWaitTimeoutError(
            f"Timed out waiting ({listen_timeout_secs:.1f}s) on LISTEN {PLAN_LOCKED_NOTIFY_CHANNEL} "
            f"for LOCKED TradingPlan on {td.isoformat()} (fail-closed)"
        )

    def _hydrate_swing_strategy(self, strategy: Any, symbol: str, td: date) -> None:
        if isinstance(strategy, AlphaSwingExecutionStrategy):
            hydrator = PgCalendarHeldSessionHydrator(self._dsn)
            strategy.bind_held_session_hydrator(hydrator)
            fill_dt = hydrator.resolve_entry_fill_date(symbol) or td
            strategy.hydrate_held_sessions(entry_fill_date=fill_dt, current_trading_date=td, market=self._market)

    def _mount_built_strategy(self, node: Any, strategy: Any, symbol: str, pg_backend: Any) -> None:
        try:
            node.add_strategy(strategy)
            trader = getattr(node, "trader", None)
            if trader is not None and hasattr(trader, "add_strategy"):
                try:
                    trader.add_strategy(strategy)
                except Exception as trader_exc:
                    if "already" not in str(trader_exc).lower() and "duplicate" not in str(trader_exc).lower():
                        raise
        except Exception as add_exc:
            trip_critical_freeze(pg_backend, self._dsn, event_type="LIVE_NODE_ADD_STRATEGY_FAILED", symbol=symbol, reason=str(add_exc))
            raise
        if pg_backend is not None:
            pg_backend.register_plan_sync_callback(strategy.on_plan_item_sync_delta)

    def build_live_node(
        self,
        trading_date: date | str,
        *,
        plan_items: Sequence[PlanItemContract] | None = None,
        plan_gate_backend: Any | None = None,
        persist_telemetry_to_db: bool = True,
        listen_timeout_secs: float = 0.0,
        use_limit_orders: bool = True,
        submit_protective_stop: bool = True,
        enforce_protective_oco_on_position_events: bool = True,
        warmup_bars_by_symbol: Mapping[str, Sequence[Bar]] | None = None,
        warmup_strategies: bool | None = None,
        perform_warmup: bool | None = None,
    ) -> AssembledLiveNodeBundle:
        """Constructs a `LiveNode` wired with `DataInfra`, `Alpaca`, Rust `PreTradeRiskGate`, `CollaredTwapExecAlgorithm`, `TelemetryActor`, and `Strategy`s."""
        td = (
            date.fromisoformat(str(trading_date)[:10])
            if isinstance(trading_date, str)
            else trading_date
        )
        if plan_items is not None:
            locked_items = list(plan_items)
            if not locked_items and not self._has_locked_plan(td):
                raise EmptyPlanStartupError(
                    "LiveNode cannot start with an empty PlanItemContract list"
                )
        else:
            locked_items = self.load_locked_plan_items_or_wait(
                trading_date=td,
                listen_timeout_secs=listen_timeout_secs,
            )

        resolved_instruments = self.resolve_instruments_for_items(
            locked_items,
            persistence=(InstrumentPersistencePolicy.PERSIST_METADATA if persist_telemetry_to_db else InstrumentPersistencePolicy.READ_ONLY_MEMORY),
            trading_date=td,
        )
        instrument_statuses = {
            sym: entry.status for sym, entry in resolved_instruments.items()
        }
        active_items = [
            item
            for item in locked_items
            if (
                resolved_instruments.get(item.symbol) is None
                or resolved_instruments[item.symbol].status != "INSTRUMENT_UNRESOLVED"
            )
        ]

        builder = LiveNode.builder(
            self._node_name,
            TraderId(self._trader_id),
            self._environment,
        )
        builder.with_data_engine_config(LiveDataEngineConfig())
        builder.with_exec_engine_config(
            LiveExecutionEngineConfig(
                open_check_interval_secs=self._open_check_interval_secs,
                position_check_interval_secs=self._position_check_interval_secs,
            )
        )
        self._system_config = resolve_live_system_config(self._config_port, self._system_config)
        builder.with_risk_engine_config(
            _build_live_risk_engine_config(
                active_items,
                system_config=self._system_config,
            )
        )
        builder.with_reconciliation(self._reconciliation_enabled)
        builder.with_reconciliation_lookback_mins(self._reconciliation_lookback_mins)
        if self._cache_config is not None:
            builder.with_cache_config(self._cache_config)

        pg_backend: PostgresPlanGateBackend | None = (
            plan_gate_backend
            if plan_gate_backend is not None
            else PostgresPlanGateBackend(dsn=self._dsn, trading_date=td, market=self._market)
        )
        guard_coordinator = LiveGuardCoordinator(
            guard_sink=pg_backend, freeze_port=pg_backend, dsn=self._dsn if persist_telemetry_to_db else None,
        )
        route_alpaca = should_route_broker_exec(self._alpaca_config, self._system_config, "alpaca")
        node = None
        collared_twap: CollaredTwapExecAlgorithm | None = None
        telemetry_actor: PostgresTelemetryActor | None = None
        try:
            node, routed_venues = wire_and_build_node_clients(
                builder, self._datainfra_config, self._alpaca_config if route_alpaca else None,
                self._extra_exec_clients, guard_coordinator,
            )
            node_handle = (
                node.handle() if not hasattr(node, "trader") and hasattr(node, "handle") and callable(node.handle) else None
            )
            env_label = "LIVE" if self._environment == Environment.LIVE else "PAPER"
            cache_obj = verify_rust_live_node_contract(node)
            verify_plan_instruments_ready(
                cache_obj, active_items, resolved_instruments,
                readiness_context=InstrumentReadinessContext(
                    pg_backend=pg_backend,
                    dsn=self._dsn,
                    trading_date=td,
                    venue=str(getattr(self._datainfra_config, "default_venue", "ALPACA") or "ALPACA"),
                ),
            )
            node.set_pre_trade_risk_gate(pg_backend.as_pre_trade_risk_gate())
            hydrate_plan_guards(
                guard_coordinator, active_items, resolved_instruments,
                self._alpaca_config if "ALPACA" in routed_venues else None,
            )

            oco_monitor = build_protective_oco_monitor(
                OcoMonitorConfig(
                    broker="alpaca",
                    persistence=(
                        PersistenceMode.PERSIST
                        if persist_telemetry_to_db
                        else PersistenceMode.MEMORY_ONLY
                    ),
                ),
                store_config=(
                    ProtectiveOcoStoreConfig(dsn=self._dsn, broker="alpaca")
                    if persist_telemetry_to_db
                    else None
                ),
                on_entry_freeze_callback=lambda sym, reason: pg_backend.latch_entry_freeze(
                    FreezeLatchRequest(
                        reason=str(reason or "").strip() or f"PROTECTIVE_OCO_BREACH for {sym}",
                        updated_by=f"nautilus:protective_oco_monitor:{sym}",
                    )
                ),
            )
            if hasattr(pg_backend, "register_oco_monitor"):
                try:
                    pg_backend.register_oco_monitor(oco_monitor)
                except Exception:
                    pass
            first_spec = getattr(active_items[0], "execution_spec", None) if active_items else None
            first_collar = _resolve_initial_collar(
                active_items,
                self._system_config,
            )
            tca_registry = OrderTcaContextRegistry()
            twap_config = CollaredTwapExecAlgorithmConfig(
                exec_algorithm_id=COLLARED_TWAP_EXEC_ALGORITHM_ID,
                horizon_secs=float(getattr(first_spec, "twap_horizon_secs", 900) or 900.0),
                interval_secs=float(getattr(first_spec, "twap_interval_secs", 60) or 60.0),
                quote_stale_secs=float(
                    getattr(first_spec, "quote_stale_secs", DEFAULT_QUOTE_STALE_SECS)
                    or DEFAULT_QUOTE_STALE_SECS
                ),
                default_collar_pct=Decimal(str(first_collar.limit_collar_pct)),
                default_collar_atr=Decimal(str(first_collar.limit_collar_atr)),
                fee_schedule=self._fee_schedule,
                tca_registry=tca_registry,
                log_events=True,
                log_commands=True,
            )
            collared_twap = CollaredTwapExecAlgorithm(config=twap_config)
            telemetry_actor = PostgresTelemetryActor(
                PostgresTelemetryActorConfig(
                    dsn=self._dsn if persist_telemetry_to_db else None,
                    market=self._market,
                    trading_date=td,
                    environment=env_label,
                    broker_profile=os.getenv("EXECUTION_BROKER_PROFILE", "ALPACA_REG_ONLY"),
                    shadow_broker_profile="IBKR_PRO_FIXED",
                    quote_stale_ms=max(1, int(round(twap_config.quote_stale_secs * 1000.0))),
                    persist_to_db=bool(persist_telemetry_to_db),
                    enforce_protective_oco_on_position_events=bool(
                        enforce_protective_oco_on_position_events
                    ),
                    kafka_brokers=os.environ.get("KAFKA_BROKERS", "").strip() or None,
                    kafka_execution_topic=os.environ.get(
                        "KAFKA_EXECUTION_TOPIC", "exec.nautilus.events"
                    ),
                ),
                oco_monitor=oco_monitor,
                plan_gate_backend=pg_backend,
                plan_repo=self._repo,
                cancel_symbol_entries_callback=collared_twap.cancel_symbol_entries,
                tca_registry=tca_registry,
            )
            telemetry_actor.bind_live_guard_coordinator(guard_coordinator)
            node.add_exec_algorithm(collared_twap)
            node.add_actor(telemetry_actor)
            if hasattr(node, "trader") and getattr(node, "trader", None) is not None:
                if hasattr(node.trader, "add_exec_algorithm"):
                    try:
                        node.trader.add_exec_algorithm(collared_twap)
                    except Exception:
                        pass
                if hasattr(node.trader, "add_actor"):
                    try:
                        node.trader.add_actor(telemetry_actor)
                    except Exception:
                        pass

            should_warmup = (
                bool(warmup_strategies)
                if warmup_strategies is not None
                else (
                    bool(perform_warmup)
                    if perform_warmup is not None
                    else self._warmup_on_build
                )
            )
            strategies: List[BaseArchetypeStrategy] = []
            for item in active_items:
                co_status = str(
                    getattr(item, "carry_over_status", None)
                    or item.sizing_trace.get("carry_over_status")
                    or ""
                ).strip().upper()
                raw_co_qty = item.sizing_trace.get("carry_over_position_qty")
                raw_co_side = str(
                    item.sizing_trace.get("carry_over_position_side") or ""
                ).strip().upper()
                has_carry_over_pos = (
                    co_status in ("RENEWED_ACTIVE", "CARRY_OVER_EXIT_ONLY", "THESIS_INVALIDATED_EXIT")
                    or raw_co_qty is not None
                    or item.filled_qty > Decimal(0)
                )
                signed_co_qty = Decimal(0)
                if has_carry_over_pos:
                    if raw_co_qty is not None:
                        signed_co_qty = _to_decimal(
                            raw_co_qty, "carry_over_position_qty"
                        )
                        if raw_co_side == "SHORT":
                            signed_co_qty = -abs(signed_co_qty)
                        elif raw_co_side == "LONG":
                            signed_co_qty = abs(signed_co_qty)
                        elif signed_co_qty > Decimal(0) and item.risk_envelope.side == PlanSide.SHORT:
                            signed_co_qty = -abs(signed_co_qty)
                    elif co_status in ("CARRY_OVER_EXIT_ONLY", "THESIS_INVALIDATED_EXIT"):
                        abs_co_qty = max(
                            item.filled_qty, item.risk_envelope.target_qty
                        )
                        signed_co_qty = (
                            abs_co_qty
                            if item.risk_envelope.side == PlanSide.LONG
                            else -abs_co_qty
                        )
                    else:
                        signed_co_qty = (
                            item.filled_qty
                            if item.risk_envelope.side == PlanSide.LONG
                            else -item.filled_qty
                        )
                abs_pos_qty = abs(signed_co_qty)
                if hasattr(pg_backend, "upsert_runtime_plan_item"):
                    if (
                        co_status == "RENEWED_ACTIVE"
                        and abs_pos_qty > Decimal(0)
                        and not bool(item.sizing_trace.get("pyramid_enabled", False))
                    ):
                        init_reserved = max(
                            item.filled_qty,
                            abs_pos_qty,
                            item.risk_envelope.approved_qty_cap,
                        )
                    else:
                        init_reserved = max(item.filled_qty, abs_pos_qty)
                    pg_backend.upsert_runtime_plan_item(
                        item,
                        reserved_qty=init_reserved,
                    )
                strategy = instantiate_strategy_from_contract(
                    item,
                    options=_build_contract_options(use_limit_orders, submit_protective_stop),
                )
                if hasattr(strategy, "bind_telemetry_actor"):
                    strategy.bind_telemetry_actor(telemetry_actor)
                if hasattr(strategy, "bind_warmup_loader") and (
                    should_warmup
                    or self._historical_bar_loader is not None
                    or self._explicit_datainfra_config is not None
                    or bool(warmup_bars_by_symbol)
                ):
                    weak_strat = weakref.ref(strategy)
                    weak_self = weakref.ref(self)
                    strategy.bind_warmup_loader(
                        lambda ws=weak_strat, wa=weak_self: (
                            wa().load_warmup_bars_for_strategy(ws())
                            if wa() is not None and ws() is not None
                            else []
                        )
                    )
                if warmup_bars_by_symbol and item.symbol in warmup_bars_by_symbol:
                    self.warmup_strategy_from_catalog(
                        strategy,
                        bars=warmup_bars_by_symbol[item.symbol],
                    )
                elif should_warmup:
                    self.warmup_strategy_from_catalog(strategy)

                if has_carry_over_pos and signed_co_qty != Decimal(0):
                    strategy.set_tracked_position_signed_qty(signed_co_qty)
                    if abs_pos_qty > Decimal(0):
                        oco_monitor.record_position_qty_sync(item.symbol, abs_pos_qty)
                    self._hydrate_swing_strategy(strategy, item.symbol, td)
                if co_status in ("CARRY_OVER_EXIT_ONLY", "THESIS_INVALIDATED_EXIT"):
                    if co_status == "THESIS_INVALIDATED_EXIT":
                        strategy.trigger_thesis_invalidated_exit(execute_immediately=False, reason_tag="THESIS_INVALIDATED_EXIT")
                    else:
                        strategy.enter_carry_over_exit_only_mode()
                inst_status = instrument_statuses.get(item.symbol, "")
                if inst_status == "DEGRADED_CACHED_INSTRUMENT" and co_status != "THESIS_INVALIDATED_EXIT":
                    strategy.enter_carry_over_exit_only_mode()
                elif inst_status == "VENUE_HALTED_FROZEN":
                    strategy.mark_instrument_halted()
                    if co_status != "THESIS_INVALIDATED_EXIT":
                        strategy.enter_carry_over_exit_only_mode()
                self._mount_built_strategy(node, strategy, item.symbol, pg_backend)
                strategies.append(strategy)

            co_statuses = ("RENEWED_ACTIVE", "CARRY_OVER_EXIT_ONLY", "THESIS_INVALIDATED_EXIT")

            def _is_co(it: PlanItemContract) -> bool:
                co_tok = str(
                    getattr(it, "carry_over_status", None)
                    or it.sizing_trace.get("carry_over_status")
                    or ""
                ).strip().upper()
                return (
                    co_tok in co_statuses
                    or it.sizing_trace.get("carry_over_position_qty") is not None
                    or it.filled_qty > Decimal(0)
                )

            prioritized_active_syms = [it.symbol for it in active_items if _is_co(it)] + [
                it.symbol for it in active_items if not _is_co(it)
            ]
            self._sync_sip_feeder_subscriptions(
                active_symbols=prioritized_active_syms,
                pg_backend=pg_backend,
            )

            reconciler = DailyPlanReconciler(
                DailyPlanReconcilerDeps(
                    plan_gate_backend=pg_backend, telemetry_actor=telemetry_actor, node=node, node_handle=node_handle,
                    strategies_by_symbol={it.symbol: s for it, s in zip(active_items, strategies, strict=False)},
                    plan_items_by_symbol={it.symbol: it for it in active_items}, resolve_instruments_fn=self.resolve_instruments_for_items,
                    repository=self._repo, warmup_bar_loader=self._historical_bar_loader, datainfra_config=self._datainfra_config, sip_feeder_client=self._sip_feeder_client,
                ),
                config=DailyPlanReconcilerConfig(
                    market=self._market, dsn=self._dsn,
                    order_submission=OrderSubmissionPolicy.LIMIT_COLLARED if use_limit_orders else OrderSubmissionPolicy.MARKET_UNCOLLARED,
                    protective_stop=LiveReconcileStopPolicy.SUBMIT_GTC_STOP if submit_protective_stop else LiveReconcileStopPolicy.DISABLED,
                ),
            )
            reconciler.bind_live_guard_coordinator(guard_coordinator, routed_alpaca_config=self.routed_alpaca_config)
            weak_rec = weakref.ref(reconciler)
            pg_backend.register_close_callback(lambda: weak_rec().close() if weak_rec() is not None else None)

            bundle = AssembledLiveNodeBundle(
                node=node, trading_date=td, plan_items=tuple(active_items), strategies=tuple(strategies),
                plan_gate_backend=pg_backend, telemetry_actor=telemetry_actor, routed_venues=tuple(routed_venues),
                exec_algorithm=collared_twap, reconciler=reconciler, instrument_statuses=instrument_statuses,
                guard_coordinator=guard_coordinator,
            )
            intraday_defense = self.build_intraday_catalyst_defense(bundle, persist_alerts_to_db=bool(persist_telemetry_to_db))
            reconciler.bind_intraday_defense(intraday_defense)
            if self._config_port is not None:
                bind_plan_gate_to_config_port(pg_backend, self._config_port)
            return replace(bundle, intraday_catalyst_defense=intraday_defense)
        except Exception:
            cleanup_failed_live_node_build(pg_backend, telemetry_actor, collared_twap, node, plan_gate_backend is None)
            node = None  # type: ignore[assignment]
            raise

    def build_intraday_catalyst_defense(
        self,
        bundle: AssembledLiveNodeBundle,
        *,
        persist_alerts_to_db: bool = True,
        config: IntradayDefenseConfig | None = None,
    ) -> IntradayCatalystDefenseConsumer:
        """Builds an exit-only `IntradayCatalystDefenseConsumer` wired to `bundle`."""
        return build_intraday_catalyst_defense_for_bundle(
            bundle,
            reconciler=bundle.reconciler,
            dsn=self._dsn if persist_alerts_to_db else None,
            config=config,
        )


def build_intraday_catalyst_defense_for_bundle(
    bundle: AssembledLiveNodeBundle,
    *,
    reconciler: DailyPlanReconciler | None = None,
    dsn: str | None = None,
    config: IntradayDefenseConfig | None = None,
) -> IntradayCatalystDefenseConsumer:
    """
    Wires `IntradayCatalystDefenseConsumer` & `MacroCalendarWindowScheduler` to a `LiveNode` bundle.

    Uses weak references for `reconciler`, `node`, `plan_gate_backend`, and initial
    strategies so cycle teardown & `gc.collect()` never retain `LiveNode` singletons.
    """
    eff_reconciler = reconciler or bundle.reconciler
    weak_reconciler = weakref.ref(eff_reconciler) if eff_reconciler is not None else None
    node_box: List[Any] = [bundle.node]
    backend_box: List[Any] = [bundle.plan_gate_backend]
    fallback_strategies: Dict[str, Any] = {}
    for strat in bundle.strategies:
        cfg = getattr(strat, "archetype_config", None)
        inst_id = getattr(cfg, "instrument_id", None)
        if inst_id is not None:
            sym = str(inst_id).split(".", 1)[0].strip().upper()
            if sym:
                fallback_strategies[sym] = strat

    def _lookup_strategy(symbol: str) -> BaseArchetypeStrategy | None:
        norm_sym = str(symbol or "").strip().upper()
        if not norm_sym:
            return None
        rec = weak_reconciler() if weak_reconciler is not None else None
        if rec is not None:
            strat_map = getattr(rec, "_strategies_by_symbol", None)
            if isinstance(strat_map, Mapping) and norm_sym in strat_map:
                return strat_map[norm_sym]
        return fallback_strategies.get(norm_sym)

    def _resolve_live_cache_position_qty(
        inst_id: Any,
        strategy: Any,
    ) -> Decimal | None:
        rec = weak_reconciler() if weak_reconciler is not None else None
        node_obj = node_box[0] if node_box else None
        candidates = (
            getattr(rec, "_node_cache", None) if rec is not None else None,
            getattr(node_obj, "cache", None) if node_obj is not None else None,
            getattr(strategy, "cache", None) if strategy is not None else None,
        )
        for cache_obj in candidates:
            if cache_obj is None:
                continue
            pos_open_fn = getattr(cache_obj, "positions_open", None)
            if not callable(pos_open_fn):
                continue
            try:
                open_positions = list(pos_open_fn(instrument_id=inst_id) or [])
            except (AttributeError, RuntimeError):
                continue
            if open_positions:
                total = Decimal(0)
                for pos in open_positions:
                    qty = _to_decimal(getattr(pos, "quantity", 0), "0")
                    side_str = str(getattr(pos, "side", "LONG")).upper()
                    if "SHORT" in side_str:
                        total -= qty
                    else:
                        total += qty
                if total != Decimal(0):
                    return total
            all_pos_fn = getattr(cache_obj, "positions", None)
            if callable(all_pos_fn):
                try:
                    if list(all_pos_fn(instrument_id=inst_id) or []):
                        return Decimal(0)
                except (AttributeError, RuntimeError):
                    pass

        for owner in (node_obj, strategy):
            if owner is None:
                continue
            try:
                portfolio = getattr(owner, "portfolio", None)
            except (AttributeError, RuntimeError):
                portfolio = None
            net_pos_fn = getattr(portfolio, "net_position", None) if portfolio is not None else None
            if callable(net_pos_fn):
                try:
                    net_val = net_pos_fn(inst_id)
                    if net_val is not None:
                        return _to_decimal(net_val, "0")
                except (AttributeError, RuntimeError):
                    continue
        return None

    def _resolve_strategy_owner_loop(rec_obj: Any, strategy: Any) -> Any:
        rec_loop = getattr(rec_obj, "_event_loop", None) if rec_obj is not None else None
        if rec_loop is not None:
            return rec_loop
        loop_fn = getattr(strategy, "owner_loop", None)
        return loop_fn() if callable(loop_fn) else None

    def _run_on_owner_thread(
        strategy: Any,
        owner_fn: Callable[[], Any],
        timeout_secs: float = 2.0,
    ) -> Tuple[bool, Any]:
        rec = weak_reconciler() if weak_reconciler is not None else None
        is_owner_fn = getattr(strategy, "is_owner_thread", None)
        is_owner = (
            bool(is_owner_fn())
            if callable(is_owner_fn)
            else (rec is not None and rec._is_owner_thread())
        )
        if is_owner:
            return True, owner_fn()
        owner_loop = _resolve_strategy_owner_loop(rec, strategy)
        if (
            owner_loop is not None
            and not owner_loop.is_closed()
            and owner_loop.is_running()
        ):
            fut: concurrent.futures.Future[Any] = concurrent.futures.Future()

            def _eval_owner() -> None:
                try:
                    fut.set_result(owner_fn())
                except Exception as exc:
                    fut.set_exception(exc)

            owner_loop.call_soon_threadsafe(_eval_owner)
            return True, fut.result(timeout=float(timeout_secs))
        return False, None

    def _lookup_held_position_qty(symbol: str, strategy: Any) -> Decimal:
        if strategy is None:
            return Decimal(0)
        cfg = getattr(strategy, "archetype_config", None)
        inst_id = getattr(cfg, "instrument_id", None)

        def _read_on_owner_thread() -> Decimal:
            if inst_id is not None:
                try:
                    cache_qty = _resolve_live_cache_position_qty(inst_id, strategy)
                except Exception:
                    cache_qty = None
                if cache_qty is not None:
                    return cache_qty
            open_qty_fn = getattr(strategy, "open_position_signed_qty", None)
            return _to_decimal(open_qty_fn(), "0") if callable(open_qty_fn) else Decimal(0)

        try:
            executed, result = _run_on_owner_thread(strategy, _read_on_owner_thread, timeout_secs=1.0)
            if executed:
                return result
        except Exception:
            pass

        open_qty_fn = getattr(strategy, "open_position_signed_qty", None)
        return _to_decimal(open_qty_fn(), "0") if callable(open_qty_fn) else Decimal(0)

    def _trigger_exit_on_owner_thread(strategy: Any, reason_tag: str) -> str | None:
        trigger_fn = getattr(strategy, "trigger_thesis_invalidated_exit", None)
        if not callable(trigger_fn):
            return None

        def _invoke() -> str | None:
            res = trigger_fn(execute_immediately=True, reason_tag=reason_tag)
            return str(res) if res is not None else None

        executed, result = _run_on_owner_thread(strategy, _invoke, timeout_secs=2.0)
        if executed:
            return result
        return _invoke()

    consumer = IntradayCatalystDefenseConsumer(
        config=config or IntradayDefenseConfig.from_env(),
        freeze_port=DeferredPlanGateFreezeAdapter(backend_box),
        dsn=dsn,
        deps=IntradayDefenseDeps(
            strategy_lookup=_lookup_strategy,
            held_position_lookup=_lookup_held_position_qty,
            exit_executor=_trigger_exit_on_owner_thread,
        ),
    )

    backend = backend_box[0] if backend_box else None
    if backend is not None:
        backend.register_external_freeze_guard(
            consumer.freeze_coordinator.active_managed_reason
        )

    def _clear_refs() -> None:
        b_obj = backend_box[0] if backend_box else None
        if b_obj is not None:
            b_obj.register_external_freeze_guard(None)
        node_box.clear()
        backend_box.clear()
        fallback_strategies.clear()

    consumer.register_cleanup_callback(_clear_refs)
    return consumer


__all__ = [
    "PLAN_LOCKED_NOTIFY_CHANNEL",
    "TRADING_MODE_ENV_VARS",
    "AssembledLiveNodeBundle",
    "DailyPlanReconciler",
    "DailyPlanReconcilerConfig",
    "DailyPlanReconcilerDeps",
    "DailyPlanRolloverListener",
    "DailyPlanRolloverReport",
    "EmptyPlanStartupError",
    "ExtraVenueClientSpec",
    "InstrumentPersistencePolicy",
    "LiveNodeAssemblerConfig",
    "LiveNodeAssemblerDeps",
    "LiveNodeBuildOptions",
    "NautilusLiveNodeAssembler",
    "OcoPositionEnforcementPolicy",
    "PgCalendarHeldSessionHydrator",
    "PlanRolloverListenerConfig",
    "PlanWaitTimeoutError",
    "ResolvedInstrumentEntry",
    "RolloverLifecycleState",
    "SipFeederSubscriptionClient",
    "SymbolRolloverDecision",
    "TelemetryPersistenceMode",
    "build_alpaca_config_from_env",
    "build_intraday_catalyst_defense_for_bundle",
    "build_live_node_from_config_port",
    "create_live_config_loader",
    "resolve_trading_mode",
    "validate_paper_live_isolation",
    "verify_plan_instruments_ready",
    "verify_rust_live_node_contract",
]
