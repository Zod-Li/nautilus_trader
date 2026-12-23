"""Controlled `NautilusMcpServer` thin JSON-RPC/HTTP protocol host exposing the 6 isomorphic tools."""

from __future__ import annotations

import concurrent.futures
import json
import logging
import math
import os
import queue
import threading
import urllib.request
import uuid
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from decimal import Decimal
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
from typing import Any

from quant_kernel.contracts import CUSUM_QUARANTINE_R_H
from quant_kernel.contracts import MEDIUM_HORIZON_FULL_HOLDOUT_MIN_BARS
from quant_kernel.contracts import ConfigCenterPort
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import assert_db_environment_isolated
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.model import Bar
from nautilus_trader.model import Equity
from nautilus_trader.quant.backtest.conditional_swing import normalize_event_ts_ns
from nautilus_trader.quant.contracts import BacktestBarInputs
from nautilus_trader.quant.contracts import BacktestRunnerConfig
from nautilus_trader.quant.contracts import BacktestRunRequest
from nautilus_trader.quant.contracts import ConditionalEventWindow
from nautilus_trader.quant.contracts import IsomorphicBacktestMetrics
from nautilus_trader.quant.contracts import IsomorphicBacktestRunner
from nautilus_trader.quant.contracts import StressFalsificationReport
from nautilus_trader.quant.contracts import StressFalsificationRequest
from nautilus_trader.quant.contracts import StressFalsifier
from nautilus_trader.quant.contracts import WalkForwardRequest
from nautilus_trader.quant.contracts import build_datainfra_config_from_env
from nautilus_trader.quant.contracts.execution_seams import McpServerSecurityConfig
from nautilus_trader.quant.contracts.execution_seams import TrialCountQuery
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.mcp._security_and_capital import McpBadContentLengthError
from nautilus_trader.quant.mcp._security_and_capital import McpPayloadTooLargeError
from nautilus_trader.quant.mcp._security_and_capital import McpRequestAuthenticator
from nautilus_trader.quant.mcp._security_and_capital import TrialCountLedger
from nautilus_trader.quant.mcp.bars_summary_service import DataInfraBarsSummaryService
from nautilus_trader.quant.mcp.bars_summary_service import parse_date_to_ns
from nautilus_trader.quant.mcp.mcp_models import REQUIRED_ATTESTATION_KEYS
from nautilus_trader.quant.mcp.mcp_models import BacktestBarsRequest
from nautilus_trader.quant.mcp.mcp_models import BacktestExecutionMode
from nautilus_trader.quant.mcp.mcp_models import BacktestToolRequest
from nautilus_trader.quant.mcp.mcp_models import BacktestToolResult
from nautilus_trader.quant.mcp.mcp_models import BarsSummaryRequest
from nautilus_trader.quant.mcp.mcp_models import BarsSummaryResponse
from nautilus_trader.quant.mcp.mcp_models import CompileAndLockPlanRequest
from nautilus_trader.quant.mcp.mcp_models import CompiledTradingPlanResult
from nautilus_trader.quant.mcp.mcp_models import DailyAtrRequest
from nautilus_trader.quant.mcp.mcp_models import IntradayDefenseTelemetry
from nautilus_trader.quant.mcp.mcp_models import McpServerConfig
from nautilus_trader.quant.mcp.mcp_models import McpServerDeps
from nautilus_trader.quant.mcp.mcp_models import PortfolioExposureQuery
from nautilus_trader.quant.mcp.mcp_models import StressFalsificationToolRequest
from nautilus_trader.quant.mcp.mcp_models import StressFalsificationToolResult
from nautilus_trader.quant.mcp.mcp_models import compute_strategy_fingerprint
from nautilus_trader.quant.mcp.plan_compiler import TradingPlanCompiler
from nautilus_trader.quant.mcp.plan_compiler import TradingPlanCompilerDeps
from nautilus_trader.quant.mcp.portfolio_loader import PortfolioExposureLoader
from nautilus_trader.quant.mcp.risk_envelope_builder import EnvelopeBuildRequest
from nautilus_trader.quant.mcp.risk_envelope_builder import RiskEnvelopeBuilder
from nautilus_trader.quant.mcp.schemas import ALLOWED_MCP_TOOL_NAMES
from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError
from nautilus_trader.quant.mcp.schemas import McpSecurityViolationError
from nautilus_trader.quant.mcp.schemas import assert_no_code_injection
from nautilus_trader.quant.mcp.schemas import get_mcp_tool_input_schemas
from nautilus_trader.quant.nodes._config_center_wiring import create_mcp_config_port
from nautilus_trader.quant.nodes._config_center_wiring import validate_mcp_falsification_config
from nautilus_trader.quant.nodes.alpha_swing_events import attach_verified_edge_override
from nautilus_trader.quant.nodes.alpha_swing_gates import MAX_VERIFIED_ALPHA_EXPECTANCY_PCT
from nautilus_trader.quant.nodes.alpha_swing_panel import query_authoritative_1d_holdout_edge_pg
from nautilus_trader.quant.nodes.live_node import SipFeederSubscriptionClient
from nautilus_trader.quant.nodes.live_node import resolve_trading_mode
from nautilus_trader.quant.strategies.registry import list_strategy_archetype_schemas


logger = logging.getLogger(__name__)

__all__ = [
    "REQUIRED_ATTESTATION_KEYS",
    "NautilusMcpServer",
    "build_datainfra_config_from_env",
    "compute_strategy_fingerprint",
    "create_production_mcp_server",
]

_RUNNER_REF_ATTRS = ("_last_plan_gate_backend", "_last_strategy", "_last_telemetry_actor", "_last_oco_monitor")


class _AffinityWorker:
    """Single persistent daemon worker thread keeping PyO3 backtest objects thread-affine."""

    def __init__(self) -> None:
        self._queue: queue.Queue[tuple[Callable[[], Any], concurrent.futures.Future[Any]] | None] = queue.Queue()
        self._closed = False
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._run, name="nautilus-mcp-affinity-worker", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while (item := self._queue.get()) is not None:
            fn, fut = item
            try:
                fut.set_result(fn())
            except BaseException as exc:
                fut.set_exception(exc)
            finally:
                self._queue.task_done()
        self._queue.task_done()

    def submit(self, fn: Callable[[], Any]) -> Any:
        with self._lock:
            if self._closed:
                return fn()
            fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
            self._queue.put((fn, fut))
        return fut.result()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._queue.put(None)
        if self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join(timeout=2.0)


class _AffinityMcpHttpServer(ThreadingHTTPServer):
    """`ThreadingHTTPServer` owning `NautilusMcpServer` HTTP dispatch state and worker lifecycle."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        mcp_server: NautilusMcpServer,
        authenticator: McpRequestAuthenticator,
    ) -> None:
        self.mcp_server = mcp_server
        self.authenticator = authenticator
        self.affinity_worker = _AffinityWorker()
        super().__init__(server_address, _McpHttpHandler)

    def server_close(self) -> None:
        try:
            self.affinity_worker.close()
        finally:
            super().server_close()


class _McpHttpHandler(BaseHTTPRequestHandler):
    """HTTP JSON-RPC 2.0 handler for `POST /mcp` and `GET /healthz`."""

    server: _AffinityMcpHttpServer  # type: ignore[assignment]

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_GET(self) -> None:
        if self.path not in ("/healthz", "/health"):
            self.send_response(404)
            self.end_headers()
            return
        defense_status = self.server.mcp_server.get_intraday_defense_status()
        payload = {
            "status": "ok",
            "service": "nautilus-mcp",
            "git_sha": os.environ.get("GIT_SHA", "unknown"),
            "tools": self.server.mcp_server.allowed_tools,
            "intraday_catalyst_defense_online": bool(defense_status.get("online", False)),
            "intraday_catalyst_defense": defense_status,
        }
        self._write_json(200, payload)

    def _write_json(self, status_code: int, obj: Mapping[str, object], extra_headers: Mapping[str, str] | None = None) -> None:
        payload = json.dumps(obj).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_POST(self) -> None:
        auth = self.server.authenticator.authenticate_headers(
            authorization_header=self.headers.get("Authorization"),
            mcp_token_header=self.headers.get("X-MCP-Auth-Token"),
        )
        if not auth.authenticated:
            hdrs = {"WWW-Authenticate": "Bearer"} if auth.http_status == 401 else None
            self._write_json(auth.http_status, {"jsonrpc": "2.0", "id": None, "error": {"code": -32001, "message": auth.error_message or "Unauthorized", "data": {"exception_type": "McpSecurityViolationError"}}}, extra_headers=hdrs)
            return
        length = self._read_content_length()
        if length is None:
            return
        raw_body = self.rfile.read(length) if length > 0 else b"{}"
        try:
            req_obj = json.loads(raw_body.decode("utf-8"))
            resp_obj: Mapping[str, object] = self.server.affinity_worker.submit(lambda: self.server.mcp_server.handle_jsonrpc_request(req_obj))
            status_code = 200
        except Exception as exc:
            resp_obj = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(exc)}}
            status_code = 400
        self._write_json(status_code, resp_obj)

    def _read_content_length(self) -> int | None:
        try:
            return self.server.authenticator.validate_content_length(self.headers.get("Content-Length"))
        except McpPayloadTooLargeError as exc:
            self._write_json(413, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": str(exc)}})
        except McpBadContentLengthError as exc:
            self._write_json(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": str(exc)}})
        return None


def _pos_finite_float(raw_val: object) -> float:
    try:
        if raw_val is not None and math.isfinite(val := float(raw_val)) and val > 0.0:  # type: ignore[arg-type]
            return val
    except (TypeError, ValueError):
        pass
    return 0.0


def _extract_calibrated_friction_trace(calibrated_friction: Mapping[str, object] | None) -> dict[str, object]:
    trace: dict[str, object] = {}
    if not isinstance(calibrated_friction, Mapping):
        return trace
    hs_val = _pos_finite_float(calibrated_friction.get("half_spread_bps"))
    p85_val = _pos_finite_float(calibrated_friction.get("p85_slippage_bps"))
    y_val = _pos_finite_float(calibrated_friction.get("impact_coefficient_y"))
    if y_val > 0.0:
        spread_floor_bps = hs_val
        trace["calibrated_impact_coefficient_y"] = y_val
    else:
        spread_floor_bps = max(hs_val, p85_val)
    if spread_floor_bps > 0.0:
        trace["calibrated_half_spread_bps"] = spread_floor_bps
    return trace


def _first_non_empty(mapping: Mapping[str, object], keys: tuple[str, ...]) -> object:
    return next((mapping[k] for k in keys if mapping.get(k) is not None), None)


def _to_conditional_event_window(w: object, default_symbol: str) -> ConditionalEventWindow:
    if isinstance(w, ConditionalEventWindow):
        return w
    if isinstance(w, Mapping):
        w_sym = str(w.get("symbol") or default_symbol).strip().upper()
        s_raw = _first_non_empty(w, ("start_ts_ns", "start_ts", "start", "tau"))
        e_raw = _first_non_empty(w, ("end_ts_ns", "end_ts", "end", "tau_end"))
        return ConditionalEventWindow(symbol=w_sym, start_ts_ns=normalize_event_ts_ns(s_raw), end_ts_ns=normalize_event_ts_ns(e_raw))
    seq = tuple(w) if isinstance(w, (list, tuple)) else ()
    sym = str(seq[0] or default_symbol).strip().upper() if len(seq) >= 3 else default_symbol
    s_idx, e_idx = (1, 2) if len(seq) >= 3 else (0, 1)
    return ConditionalEventWindow(symbol=sym, start_ts_ns=normalize_event_ts_ns(seq[s_idx]), end_ts_ns=normalize_event_ts_ns(seq[e_idx]))


def _normalize_event_windows(windows: Sequence[object], default_symbol: str) -> tuple[ConditionalEventWindow, ...]:
    return tuple(_to_conditional_event_window(w, default_symbol) for w in windows)


class NautilusMcpServer:
    """Session-attested thin MCP protocol host exposing strictly 6 controlled Nautilus tools."""

    _MAX_VERIFIED_ALPHA_EXPECTANCY_PCT: float = MAX_VERIFIED_ALPHA_EXPECTANCY_PCT

    def __init__(self, config: McpServerConfig | None = None, *, deps: McpServerDeps | None = None) -> None:
        cfg, rt = config or McpServerConfig(), deps or McpServerDeps()
        self._init_core_config(cfg, rt)
        self._init_runtime_state(cfg, rt)
        self._init_collaborators(cfg, rt)

    @staticmethod
    def _clean_opt_str(val: str | None) -> str | None:
        text = str(val).strip() if val is not None else ""
        return text or None

    def _init_core_config(self, cfg: McpServerConfig, rt: McpServerDeps) -> None:
        self._dsn = resolve_database_dsn(cfg.dsn) if cfg.dsn is not None else None
        self._datainfra_config = cfg.datainfra_config
        self._venue_name = str(cfg.venue_name or "ALPACA").strip().upper()
        env_clean = self._clean_opt_str(cfg.environment)
        self._environment = env_clean.upper() if env_clean else None
        self._capital_basis_usd = Decimal(str(cfg.capital_basis_usd)) if cfg.capital_basis_usd is not None else None
        self._system_config = rt.system_config or SystemConfig()
        self._config_port, self._config_port_ownership = (rt.config_port, "bound") if rt.config_port is not None else create_mcp_config_port(self._dsn)
        self._auth_token = self._clean_opt_str(cfg.auth_token)
        raw_url = os.environ.get("NAUTILUS_LIVE_HEALTHZ_URL", "") if cfg.live_healthz_url is None else cfg.live_healthz_url
        self._live_healthz_url = self._clean_opt_str(raw_url)
        self._live_healthz_timeout_secs = max(0.1, float(cfg.live_healthz_timeout_secs))
        self._max_verified_cache_entries = max(1, int(cfg.max_verified_cache_entries))

    def _init_runtime_state(self, cfg: McpServerConfig, rt: McpServerDeps) -> None:
        self._custom_runner_injected = rt.backtest_runner is not None
        self._custom_falsifier_injected = rt.stress_falsifier is not None
        self._runner = rt.backtest_runner or self._create_isolated_runner()
        self._falsifier = rt.stress_falsifier or StressFalsifier(runner=self._runner)
        self._intraday_defense_status_provider = rt.intraday_defense_status_provider
        self._lock, self._runner_lock = threading.Lock(), threading.RLock()
        self._cumulative_trials = 0
        self._verified_backtests: dict[str, IsomorphicBacktestMetrics] = {}
        self._verified_falsifications: dict[str, tuple[str, StressFalsificationReport]] = {}
        self._verified_falsification_envelopes: dict[str, PlanRiskEnvelope] = {}

    def _init_collaborators(self, cfg: McpServerConfig, rt: McpServerDeps) -> None:
        norm_cfg = McpServerConfig(dsn=self._dsn, datainfra_config=self._datainfra_config, capital_basis_usd=self._capital_basis_usd, venue_name=self._venue_name, environment=self._environment, auth_token=self._auth_token, sip_feeder_url=cfg.sip_feeder_url, live_healthz_url=self._live_healthz_url, live_healthz_timeout_secs=self._live_healthz_timeout_secs, max_verified_cache_entries=self._max_verified_cache_entries)
        self._exposure_loader = PortfolioExposureLoader(norm_cfg, capital_provider=rt.portfolio_state_provider)
        self._bars_service = DataInfraBarsSummaryService(norm_cfg, bar_provider=rt.bar_provider, equity_provider=rt.equity_provider)
        self._envelope_builder = RiskEnvelopeBuilder(self._config_port, self._config_port_ownership, self._system_config, self._capital_basis_usd, venue_name=self._venue_name)
        sip_client = rt.sip_feeder_client or SipFeederSubscriptionClient(base_url=cfg.sip_feeder_url)
        compiler_deps = TradingPlanCompilerDeps(exposure_loader=self._exposure_loader, bars_service=self._bars_service, envelope_builder=self._envelope_builder, lookup_verified_falsification=self._lookup_verified_falsification, sip_feeder_client=sip_client, config_port=self._config_port, config_port_ownership=self._config_port_ownership, fallback_system_config=self._system_config)
        self._plan_compiler = TradingPlanCompiler(norm_cfg, compiler_deps)

    def bind_config_port(self, config_port: ConfigCenterPort) -> ConfigCenterPort:
        """Bind an explicit `ConfigCenterPort` without changing `__init__` arity."""
        self._config_port = config_port
        self._config_port_ownership = "bound"
        self._envelope_builder.bind_config_port(config_port, "bound")
        self._plan_compiler.bind_config_port(config_port, "bound")
        return config_port

    def _lookup_verified_falsification(self, fp: str, base_fp: str) -> tuple[tuple[str, StressFalsificationReport] | None, PlanRiskEnvelope | None]:
        with self._lock:
            entry = self._verified_falsifications.get(fp) or self._verified_falsifications.get(base_fp)
            env = self._verified_falsification_envelopes.get(fp) or self._verified_falsification_envelopes.get(base_fp)
        return entry, env

    def query_portfolio_exposure(self, request: PortfolioExposureQuery | None = None) -> dict[str, object]:
        """Read-only dispatch to `PortfolioExposureLoader.load_exposure(...)` returning JSON dict."""
        return self._exposure_loader.load_exposure(request or PortfolioExposureQuery()).to_dict()

    @staticmethod
    def _clear_runner_last_refs(runner: Any | None) -> None:
        if runner is None:
            return
        for attr in _RUNNER_REF_ATTRS:
            if hasattr(runner, attr):
                setattr(runner, attr, None)

    def _create_isolated_runner(self) -> IsomorphicBacktestRunner:
        return IsomorphicBacktestRunner(
            BacktestRunnerConfig(
                starting_capital_usd=self._capital_basis_usd or Decimal("100000.00"),
                dsn=None,
                datainfra_config=self._datainfra_config,
                effective_trials=2,
                venue_name=self._venue_name,
            )
        )

    def _prune_verified_caches_locked(self) -> None:
        for cache in (self._verified_backtests, self._verified_falsifications, self._verified_falsification_envelopes):
            while len(cache) > self._max_verified_cache_entries:
                oldest = next(iter(cache))
                cache.pop(oldest, None)
                if cache is self._verified_falsifications:
                    self._verified_falsification_envelopes.pop(oldest, None)

    @property
    def allowed_tools(self) -> list[str]:
        """Return sorted names of allowed MCP tools."""
        return sorted(ALLOWED_MCP_TOOL_NAMES)

    def _fetch_intraday_defense_from_live_healthz(self, url: str) -> dict[str, object]:
        req = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(req, timeout=self._live_healthz_timeout_secs) as resp:
                if getattr(resp, "status", 200) != 200:
                    raise RuntimeError(f"nautilus-live healthz returned HTTP {getattr(resp, 'status', 0)}")
                payload = json.loads(resp.read().decode("utf-8"))
            if not isinstance(payload, Mapping):
                raise ValueError("nautilus-live healthz payload must be a JSON object")
            defense_raw = payload.get("intraday_defense") or payload.get("intraday_catalyst_defense")
            return dict(defense_raw) if isinstance(defense_raw, Mapping) else IntradayDefenseTelemetry.offline().to_dict()
        except Exception as exc:
            return IntradayDefenseTelemetry.healthz_unreachable(str(exc)).to_dict()

    def get_intraday_defense_status(self) -> dict[str, object]:
        """Return intraday catalyst defense status from injected provider or `nautilus-live` `/healthz`."""
        with self._lock:
            provider, live_url = self._intraday_defense_status_provider, self._live_healthz_url
        if provider is not None:
            try:
                raw = provider()
                return dict(raw) if isinstance(raw, Mapping) else {"online": False}
            except Exception as exc:
                return IntradayDefenseTelemetry.offline(last_error=str(exc)).to_dict()
        return self._fetch_intraday_defense_from_live_healthz(live_url) if live_url else IntradayDefenseTelemetry.offline().to_dict()

    def list_tools(self) -> list[dict[str, Any]]:
        """Return the 6 MCP tool JSON schemas."""
        return get_mcp_tool_input_schemas()

    def call_tool(self, tool_name: str, arguments: Mapping[str, object] | None = None) -> dict[str, Any]:
        """Dispatch a controlled MCP tool call after security validation and schema decoding."""
        name = str(tool_name or "").strip()
        if name not in ALLOWED_MCP_TOOL_NAMES:
            raise McpSecurityViolationError(f"Tool {name!r} is not permitted on NautilusMcpServer. Allowed tools: {sorted(ALLOWED_MCP_TOOL_NAMES)}")
        args = dict(arguments or {})
        assert_no_code_injection(args, path=name)
        return self._dispatch_tool(name, args)

    def _dispatch_tool(self, name: str, args: Mapping[str, object]) -> dict[str, Any]:
        if name == "list_strategy_archetypes":
            return self.list_strategy_archetypes()
        if name == "query_datainfra_bars_summary":
            return self.query_datainfra_bars_summary(BarsSummaryRequest.from_mapping(args)).to_dict()
        if name == "query_portfolio_exposure":
            return self.query_portfolio_exposure(PortfolioExposureQuery.from_mapping(args))
        if name == "run_archetype_backtest":
            return self.run_archetype_backtest(BacktestToolRequest.from_mapping(args)).to_dict()
        if name == "run_stress_falsification":
            return self.run_stress_falsification(StressFalsificationToolRequest.from_mapping(args)).to_dict()
        if name == "compile_and_lock_trading_plan":
            return self.compile_and_lock_trading_plan(CompileAndLockPlanRequest.from_mapping(args)).to_dict()
        raise McpSecurityViolationError(f"Unhandled tool: {name!r}")

    def list_strategy_archetypes(self) -> dict[str, Any]:
        """Return all registered pre-audited strategy archetypes and parameter bounds."""
        schemas = list_strategy_archetype_schemas()
        return {"count": len(schemas), "archetypes": schemas}

    def query_datainfra_bars_summary(self, request: BarsSummaryRequest) -> BarsSummaryResponse:
        """Read historical bars and compute volatility, ATR quantiles, and liquidity summaries."""
        return self._bars_service.summarize_bars(request)

    def run_archetype_backtest(self, request: BacktestToolRequest) -> BacktestToolResult:
        """Run `IsomorphicBacktestRunner` for `(symbol, archetype_id, params)` and attest metrics."""
        sym = str(request.symbol).strip().upper()
        strat_cfg = self._envelope_builder.build_strategy_config(sym, request.archetype_id, request.params)
        exec_spec = self._envelope_builder.resolve_execution_spec(execution_spec=request.execution_spec, params=request.params, raw_envelope=request.risk_envelope, bar_timeframe=strat_cfg.bar_timeframe)
        bars, equities = self._bars_service.resolve_bars_and_equities(BacktestBarsRequest(strategy_config=strat_cfg, start_date=request.start_date, end_date=request.end_date, lookback_days=int(request.lookback_days), execution_spec=exec_spec))
        pit_end_ns = parse_date_to_ns(request.end_date, end_of_day=True) or (max(int(b.ts_init) for b in bars) if bars else None)
        daily_atr = self._bars_service.resolve_daily_atr_14(DailyAtrRequest(symbol=sym, raw_envelope=request.risk_envelope, lookback_days=max(60, int(request.lookback_days)), end_ns=pit_end_ns))
        env = self._envelope_builder.build_risk_envelope(EnvelopeBuildRequest(symbol=sym, raw_envelope=request.risk_envelope, bars=bars, bar_timeframe=strat_cfg.bar_timeframe, archetype_id=strat_cfg.archetype_id, atr_stop_multiplier=float(strat_cfg.atr_stop_multiplier), daily_atr_14=daily_atr, execution_spec=exec_spec))
        plan_item = self._plan_compiler.make_plan_item_contract(symbol=sym, strategy_config=strat_cfg, risk_envelope=env)
        is_wf = request.execution_mode is BacktestExecutionMode.WALK_FORWARD
        eff_trials = self._resolve_effective_trials(increment=(2 if is_wf else 1), explicit_trials=request.effective_trials)
        metrics = self._execute_backtest(plan_item, bars, equities, eff_trials, request.execution_mode)
        fp = compute_strategy_fingerprint(sym, strat_cfg)
        with self._lock:
            self._verified_backtests[fp] = metrics
            self._prune_verified_caches_locked()
        return BacktestToolResult(backtest_attestation_id=f"bt-{fp[:16]}", strategy_fingerprint=fp, effective_trials=int(eff_trials), metrics=metrics)

    def _execute_backtest(
        self,
        plan_item: PlanItemContract,
        bars: Sequence[Bar],
        equities: Sequence[Equity] | None,
        eff_trials: int,
        mode: BacktestExecutionMode,
    ) -> IsomorphicBacktestMetrics:
        data = (bars, equities)
        if self._custom_runner_injected:
            with self._runner_lock:
                try:
                    return self._run_on_runner(self._runner, plan_item, data, eff_trials, mode)
                finally:
                    self._clear_runner_last_refs(self._runner)
        runner = self._create_isolated_runner()
        try:
            return self._run_on_runner(runner, plan_item, data, eff_trials, mode)
        finally:
            self._clear_runner_last_refs(runner)
            del runner

    @staticmethod
    def _run_on_runner(
        runner: IsomorphicBacktestRunner, plan_item: PlanItemContract, data: tuple[Sequence[Bar], Sequence[Equity] | None], eff_trials: int, mode: BacktestExecutionMode,
    ) -> IsomorphicBacktestMetrics:
        bars, equities = data
        if mode is BacktestExecutionMode.WALK_FORWARD:
            return runner.run_walk_forward(WalkForwardRequest(plan_item=plan_item, bars=bars, equities=equities, effective_trials=eff_trials))
        return runner.run_backtest(BacktestRunRequest(plan_item=plan_item, inputs=BacktestBarInputs(bars=bars, equities=equities), effective_trials=eff_trials))

    def run_stress_falsification(self, request: StressFalsificationToolRequest) -> StressFalsificationToolResult:
        """Execute `StressFalsifier` (`2x` friction, `+1 bar` delay, tail gap shock) on candidate."""
        validate_mcp_falsification_config(self._config_port, self._config_port_ownership)
        sym = str(request.symbol).strip().upper()
        strat_cfg = self._envelope_builder.build_strategy_config(sym, request.archetype_id, request.params)
        exec_spec = self._envelope_builder.resolve_execution_spec(execution_spec=request.execution_spec, params=request.params, raw_envelope=request.risk_envelope, bar_timeframe=strat_cfg.bar_timeframe)
        bars, equities = self._bars_service.resolve_bars_and_equities(BacktestBarsRequest(strategy_config=strat_cfg, lookback_days=int(request.lookback_days), execution_spec=exec_spec))
        pit_end_ns = max(int(b.ts_init) for b in bars) if bars else None
        daily_atr = self._bars_service.resolve_daily_atr_14(DailyAtrRequest(symbol=sym, raw_envelope=request.risk_envelope, lookback_days=max(60, int(request.lookback_days)), end_ns=pit_end_ns))
        env = self._envelope_builder.build_risk_envelope(EnvelopeBuildRequest(symbol=sym, raw_envelope=request.risk_envelope, bars=bars, bar_timeframe=strat_cfg.bar_timeframe, archetype_id=strat_cfg.archetype_id, atr_stop_multiplier=float(strat_cfg.atr_stop_multiplier), daily_atr_14=daily_atr, execution_spec=exec_spec))
        edge_pct = self._resolve_verified_alpha_expectancy_pct(archetype_id=strat_cfg.archetype_id, caller_value=request.verified_alpha_expectancy_pct)
        sizing_trace: dict[str, object] = {"source": "nautilus_mcp", **_extract_calibrated_friction_trace(request.calibrated_friction)}
        if edge_pct is not None:
            sizing_trace["verified_alpha_expectancy_pct"] = edge_pct
        plan_item = self._plan_compiler.make_plan_item_contract(symbol=sym, strategy_config=strat_cfg, risk_envelope=env, sizing_trace=sizing_trace)
        eff_trials = self._resolve_effective_trials(increment=1, explicit_trials=request.effective_trials)
        payload = (sym, strat_cfg, env, plan_item, bars, equities, eff_trials, request.conditional_event_windows, exec_spec, edge_pct)
        report = self._execute_falsification(payload)
        fp, base_fp = compute_strategy_fingerprint(sym, strat_cfg, risk_envelope=env), compute_strategy_fingerprint(sym, strat_cfg)
        token = self._record_falsification_cache(fp, base_fp, env, report)
        return StressFalsificationToolResult(symbol=sym, archetype_id=strat_cfg.archetype_id.value, strategy_fingerprint=fp, backtest_attestation_id=f"bt-{fp[:16]}", passed=report.passed, falsification_token=token, daily_atr_14=env.daily_atr_14, execution_spec=env.execution_spec, report=report)

    def _execute_falsification(self, payload: tuple[Any, ...]) -> StressFalsificationReport:
        if self._custom_falsifier_injected or self._custom_runner_injected:
            with self._runner_lock:
                try:
                    return self._invoke_stress_falsifier(self._falsifier, payload)
                finally:
                    self._clear_runner_last_refs(self._runner)
                    self._clear_runner_last_refs(getattr(self._falsifier, "_runner", None))
        runner = self._create_isolated_runner()
        falsifier = StressFalsifier(runner=runner)
        try:
            return self._invoke_stress_falsifier(falsifier, payload)
        finally:
            self._clear_runner_last_refs(runner)
            del falsifier, runner

    @staticmethod
    def _invoke_stress_falsifier(falsifier: Any, payload: tuple[Any, ...]) -> StressFalsificationReport:
        sym, _strat_cfg, _env, plan_item, bars, equities, eff_trials, cond_wins, _exec_spec, edge_pct = payload
        bar_inputs = BacktestBarInputs(bars=list(bars), equities=list(equities) if equities is not None else None)
        if cond_wins:
            eff_plan = attach_verified_edge_override(plan_item, edge_pct)
            return falsifier.run_falsification(StressFalsificationRequest(
                plan_item=eff_plan, inputs=bar_inputs, bars_by_symbol={sym: list(bars)},
                conditional_windows=_normalize_event_windows(cond_wins, sym), effective_trials=int(eff_trials), verified_alpha_expectancy_pct=edge_pct,
            ))
        return falsifier.run_falsification(StressFalsificationRequest(
            plan_item=plan_item, inputs=bar_inputs, effective_trials=int(eff_trials), verified_alpha_expectancy_pct=edge_pct,
        ))

    def _record_falsification_cache(self, fp: str, base_fp: str, env: PlanRiskEnvelope, report: StressFalsificationReport) -> str:
        with self._lock:
            prev = self._verified_falsifications.get(fp)
            if report.passed:
                prev_tok = prev[0] if (prev is not None and prev[1].passed and prev[0]) else ""
                token = prev_tok or f"falsified-{fp[:16]}-{uuid.uuid4().hex[:8]}"
            else:
                token = ""
            for key in (fp, base_fp):
                self._verified_backtests[key] = report.baseline_metrics
                self._verified_falsifications[key] = (token, report)
                self._verified_falsification_envelopes[key] = env
            self._prune_verified_caches_locked()
        return token

    def compile_and_lock_trading_plan(self, request: CompileAndLockPlanRequest) -> CompiledTradingPlanResult:
        """Validate falsification gate, size deterministically, and atomically lock `TradingPlan`."""
        result = self._plan_compiler.compile_and_lock(request)
        logger.info(
            "MCP compile_and_lock_trading_plan plan_id=%s PRICE_BIAS_LOT_REJECTION_RATE=%.6f",
            result.plan_id,
            result.price_bias_lot_rejection_rate,
        )
        return result

    def handle_jsonrpc_request(self, request: Mapping[str, object]) -> dict[str, Any]:
        """Handle a JSON-RPC 2.0 MCP request (`initialize`, `tools/list`, `tools/call`)."""
        req_id = request.get("id")
        method = str(request.get("method", "")).strip()
        params_raw = request.get("params")
        params = dict(params_raw) if isinstance(params_raw, Mapping) else {}
        try:
            result = self._route_jsonrpc_method(method, params)
            if result is None:
                return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method!r}"}}
            return {"jsonrpc": "2.0", "id": req_id, "result": result}
        except (McpSecurityViolationError, McpPlanLockRejectedError, ValueError, KeyError, RuntimeError) as exc:
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": str(exc), "data": {"exception_type": type(exc).__name__}}}
        except Exception as exc:
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32603, "message": f"{type(exc).__name__}: {exc}", "data": {"exception_type": type(exc).__name__}}}

    def _route_jsonrpc_method(self, method: str, params: Mapping[str, object]) -> dict[str, object] | None:
        if method == "initialize":
            return {"protocolVersion": "2024-11-05", "serverInfo": {"name": "nautilus-mcp", "version": "2.0.0"}, "capabilities": {"tools": {"listChanged": False}}}
        if method == "tools/list":
            return {"tools": self.list_tools()}
        if method == "tools/call":
            tool_args = params.get("arguments")
            payload = self.call_tool(str(params.get("name", "")), tool_args if isinstance(tool_args, Mapping) else {})
            return {"content": [{"type": "text", "text": json.dumps(payload, sort_keys=True)}], "structuredContent": payload, "isError": False}
        return None

    def _resolve_auth_token(self, explicit_token: str | None = None) -> str:
        if explicit_token is not None:
            return str(explicit_token).strip()
        if self._auth_token is not None:
            return self._auth_token
        return str(os.environ.get("NAUTILUS_MCP_AUTH_TOKEN", "") or "").strip()

    def create_http_server(self, host: str = "127.0.0.1", port: int = 0, auth_token: str | None = None, max_body_bytes: int = 1_048_576) -> ThreadingHTTPServer:
        """Create a `ThreadingHTTPServer` serving JSON-RPC MCP over HTTP POST `/mcp` and GET `/healthz`."""
        authenticator = McpRequestAuthenticator(McpServerSecurityConfig(auth_token=self._resolve_auth_token(auth_token), max_body_bytes=max_body_bytes))
        return _AffinityMcpHttpServer((host, port), self, authenticator)

    def _query_authoritative_pg_alpha_expectancy_pct(self) -> float | None:
        if not self._dsn:
            return None
        return query_authoritative_1d_holdout_edge_pg(self._dsn, cusum_quarantine_r_h=float(CUSUM_QUARANTINE_R_H), min_horizon_bars=int(MEDIUM_HORIZON_FULL_HOLDOUT_MIN_BARS))

    def _resolve_verified_alpha_expectancy_pct(self, *, archetype_id: StrategyArchetypeId, caller_value: float | str | None) -> float | None:
        caller_edge = self._parse_caller_alpha_edge(caller_value)
        if archetype_id != StrategyArchetypeId.ALPHA_SWING_EXECUTION or not self._dsn:
            return caller_edge
        pg_auth_edge = self._query_authoritative_pg_alpha_expectancy_pct()
        if pg_auth_edge is None:
            return None
        return min(caller_edge, pg_auth_edge) if caller_edge is not None else pg_auth_edge

    def _parse_caller_alpha_edge(self, caller_value: float | str | None) -> float | None:
        if caller_value is None or not str(caller_value).strip():
            return None
        try:
            parsed = float(caller_value)
        except (TypeError, ValueError) as exc:
            raise McpSecurityViolationError(f"verified_alpha_expectancy_pct must be a finite number in (0, {self._MAX_VERIFIED_ALPHA_EXPECTANCY_PCT}], got {caller_value!r}") from exc
        if not math.isfinite(parsed) or not (0.0 < parsed <= self._MAX_VERIFIED_ALPHA_EXPECTANCY_PCT):
            raise McpSecurityViolationError(f"verified_alpha_expectancy_pct must be in (0, {self._MAX_VERIFIED_ALPHA_EXPECTANCY_PCT}], got {caller_value!r}")
        return parsed

    def _resolve_effective_trials(self, *, increment: int = 1, explicit_trials: int | None = None) -> int:
        with self._lock:
            self._cumulative_trials += max(1, int(increment))
            session_trials = self._cumulative_trials
        runner_cfg = getattr(self._runner, "config", None)
        runner_base = int(getattr(runner_cfg, "effective_trials", None) or getattr(self._runner, "_effective_trials", 2) or 2)
        if self._dsn:
            return TrialCountLedger(self._dsn).resolve_effective_trials(
                TrialCountQuery(session_trials=session_trials, explicit_trials=explicit_trials, runner_base_trials=runner_base)
            )
        return max(2, int(explicit_trials or 0), session_trials, runner_base)

    def _query_db_trial_count(self) -> int:
        return TrialCountLedger(self._dsn)._query_db_trial_floor(TrialCountQuery()) if self._dsn else 0


def create_production_mcp_server(dsn: str | None = None, environment: str | None = None, live_healthz_url: str | None = None) -> NautilusMcpServer:
    """Instantiate `NautilusMcpServer` backed by PostgreSQL and `DataInfraConfig`."""
    resolved_dsn = resolve_database_dsn(dsn)
    datainfra_cfg = build_datainfra_config_from_env()
    raw_cap = os.environ.get("CAPITAL_BASIS_USD", "").strip()
    capital_basis = Decimal(raw_cap) if raw_cap else None
    resolved_env = str(environment or resolve_trading_mode()).strip().upper()
    assert_db_environment_isolated(resolved_dsn, resolved_env)
    cfg = McpServerConfig(
        dsn=resolved_dsn, datainfra_config=datainfra_cfg, capital_basis_usd=capital_basis,
        venue_name=os.environ.get("DEFAULT_VENUE", "ALPACA"), environment=resolved_env, live_healthz_url=live_healthz_url,
    )
    return NautilusMcpServer(cfg)
