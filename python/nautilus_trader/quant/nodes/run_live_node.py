"""
Production daemon entrypoint for the isolated `nautilus-live` execution container.

Loads or awaits today's `LOCKED` `TradingPlanContract` from PostgreSQL via
`LISTEN nautilus_plan_locked`, assembles `LiveNode` (`TRADER-LIVE-001`) with
`DataInfra`, `Alpaca`, Rust `PreTradeRiskGate` (`PostgresPlanGateBackend`),
`CollaredTwapExecAlgorithm`, `PostgresTelemetryActor`, and pre-audited `Strategy`s,
and runs the live execution event loop alongside a lightweight read-only localhost
HTTP health server (`:8017/healthz`).

The heavy backtesting / stress-falsification MCP proxy (`:8015`) is physically
isolated in the standalone `nautilus-mcp` container (`run_mcp_server.py`, DQ8 / I2.1)
and reads intraday defense telemetry from `nautilus-live` over read-only localhost
HTTP (`NAUTILUS_LIVE_HEALTHZ_URL`) with zero in-process callback coupling.
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import logging
import os
import sys
import threading
import time
from datetime import date
from datetime import datetime
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
from typing import Any
from typing import Callable
from typing import Dict
from typing import Mapping
from typing import Sequence
from zoneinfo import ZoneInfo

from quant_kernel.contracts import ConfigCenterPort
from quant_kernel.contracts import ConfigSnapshot
from quant_kernel.contracts import ConfigState
from quant_kernel.contracts import ConfigUnavailableError
from quant_kernel.contracts import apply_migrations
from quant_kernel.contracts import assert_db_environment_isolated
from quant_kernel.contracts import init_telemetry
from quant_kernel.contracts import require_runtime_environment
from quant_kernel.contracts import resolve_database_dsn
from quant_kernel.contracts import trace_span

from nautilus_trader.common import Environment
from nautilus_trader.quant.contracts import build_datainfra_config_from_env
from nautilus_trader.quant.nodes.daily_plan_reconciler import DailyPlanReconciler
from nautilus_trader.quant.nodes.live_node import TRADING_MODE_ENV_VARS
from nautilus_trader.quant.nodes.live_node import NautilusLiveNodeAssembler
from nautilus_trader.quant.nodes.live_node import build_alpaca_config_from_env
from nautilus_trader.quant.nodes.live_node import build_intraday_catalyst_defense_for_bundle
from nautilus_trader.quant.nodes.live_node import build_live_node_from_config_port
from nautilus_trader.quant.nodes.live_node import create_live_config_loader
from nautilus_trader.quant.nodes.live_node import resolve_trading_mode
from nautilus_trader.quant.nodes.live_node import validate_paper_live_isolation
from nautilus_trader.quant.nodes.live_node_types import InitialPlanSeedMode
from nautilus_trader.quant.nodes.live_node_types import LiveNodeAssemblerConfig
from nautilus_trader.quant.nodes.live_node_types import LiveNodeAssemblerDeps
from nautilus_trader.quant.nodes.live_node_types import LiveNodeBuildOptions
from nautilus_trader.quant.nodes.live_node_types import LiveReconcileStopPolicy
from nautilus_trader.quant.nodes.live_node_types import PlanRolloverListenerConfig
from nautilus_trader.quant.nodes.live_node_types import SipFeederConfigPolicy
from nautilus_trader.quant.nodes.plan_rollover_listener import DailyPlanRolloverListener


logger = logging.getLogger("nautilus.live_node")
NY_TZ = ZoneInfo("America/New_York")

__all__ = [
    "NY_TZ",
    "TRADING_MODE_ENV_VARS",
    "DailyPlanReconciler",
    "DailyPlanRolloverListener",
    "LiveHealthState",
    "NautilusLiveNodeAssembler",
    "build_alpaca_config_from_env",
    "build_live_node_from_config_port",
    "create_live_config_loader",
    "create_live_healthz_http_server",
    "main",
    "resolve_trading_date",
    "resolve_trading_mode",
    "validate_paper_live_isolation",
]


def _default_offline_defense_snapshot() -> Dict[str, Any]:
    return {
        "online": False,
        "kafka_connected": False,
        "macro_windows_loaded": False,
        "active_freeze_reasons": [],
        "last_event_utc": None,
        "exits_triggered": 0,
        "errors_count": 0,
    }


DEFAULT_BOOT_GRACE_SECS = 45.0
DEFAULT_SPINE_HEARTBEAT_STALE_SECS = 30.0


def _evaluate_defense_payload(provider: Callable[[], Mapping[str, Any]] | None) -> Dict[str, Any]:
    if provider is None:
        return _default_offline_defense_snapshot()
    try:
        raw = provider()
        return dict(raw) if isinstance(raw, Mapping) else _default_offline_defense_snapshot()
    except Exception as exc:
        return {**_default_offline_defense_snapshot(), "errors_count": 1, "last_error": str(exc)}


def _evaluate_spine_health(spine: object | None, stale_secs: float) -> tuple[bool, str | None, Dict[str, Any]]:
    worker = getattr(spine, "background_worker", None) if spine is not None else None
    if worker is None:
        return True, None, {"attached": False, "started": False, "alive": False, "isolated": False}
    _, is_isolated, _ = worker.snapshot()
    started, alive = bool(worker.is_started), bool(worker.is_alive)
    hb_mono = float(worker.last_heartbeat_monotonic)
    hb_age = (time.monotonic() - hb_mono) if hb_mono > 0.0 else None
    summary: Dict[str, Any] = {
        "attached": True, "started": started, "alive": alive, "isolated": bool(is_isolated),
        "heartbeat_age_secs": round(hb_age, 2) if hb_age is not None else None,
    }
    if is_isolated:
        return False, "safety_spine_isolated", summary
    if started and (not alive or hb_age is None or hb_age > stale_secs):
        return False, "safety_spine_worker_stale", summary
    return True, None, summary


class LiveHealthState:
    """Thread-safe read-only health snapshot coordinator for `nautilus-live`."""

    def __init__(
        self,
        *,
        git_sha: str | None = None,
        trading_mode: str = "",
        trading_date: date | None = None,
        boot_grace_secs: float = DEFAULT_BOOT_GRACE_SECS,
        spine_stale_secs: float = DEFAULT_SPINE_HEARTBEAT_STALE_SECS,
    ) -> None:
        self._lock = threading.Lock()
        resolved_sha = git_sha if git_sha is not None else os.environ.get("GIT_SHA", "unknown")
        self._git_sha = str(resolved_sha or "unknown").strip() or "unknown"
        self._trading_mode = require_runtime_environment(trading_mode or None).value
        self._trading_date: date | None = trading_date
        self._intraday_defense_provider: Callable[[], Mapping[str, Any]] | None = None
        self._safety_spine: object | None = None
        self._cycle_bound = False
        self._started_mono = time.monotonic()
        self._boot_grace_secs = max(1.0, float(boot_grace_secs))
        self._spine_stale_secs = max(1.0, float(spine_stale_secs))

    def bind_cycle(
        self,
        *,
        trading_date: date,
        intraday_defense_provider: Callable[[], Mapping[str, Any]] | None,
        safety_spine: object | None = None,
    ) -> None:
        with self._lock:
            self._trading_date = trading_date
            self._intraday_defense_provider = intraday_defense_provider
            self._safety_spine = safety_spine
            self._cycle_bound = True

    def clear_defense_provider(self) -> None:
        with self._lock:
            self._intraday_defense_provider = None
            self._safety_spine = None

    def evaluate_liveness(self) -> tuple[int, Dict[str, Any]]:
        """Evaluate `/healthz` liveness (HTTP 503 if boot stuck >45s, spine stale >30s, or isolated)."""
        with self._lock:
            git_sha, trading_mode, trading_date = self._git_sha, self._trading_mode, self._trading_date
            provider, spine, cycle_bound = self._intraday_defense_provider, self._safety_spine, self._cycle_bound
            boot_age = time.monotonic() - self._started_mono
        spine_ok, spine_reason, spine_summary = _evaluate_spine_health(spine, self._spine_stale_secs)
        status_code, status_txt, reason = 200, "ok", None
        if not cycle_bound and boot_age > self._boot_grace_secs:
            status_code, status_txt, reason = 503, "unhealthy", "boot_timeout"
        elif not spine_ok:
            status_code, status_txt, reason = 503, "unhealthy", spine_reason
        payload: Dict[str, Any] = {
            "status": status_txt,
            "service": "nautilus-live",
            "git_sha": git_sha,
            "trading_mode": trading_mode,
            "trading_date": trading_date.isoformat() if trading_date is not None else None,
            "phase": "running" if cycle_bound else "booting",
            "intraday_defense": _evaluate_defense_payload(provider),
            "safety_spine": spine_summary,
        }
        if reason is not None:
            payload["reason"] = reason
        return status_code, payload

    def evaluate_readiness(self) -> tuple[int, Dict[str, Any]]:
        """Evaluate `/readyz` readiness (HTTP 200 once cycle bound and safety spine healthy)."""
        code, payload = self.evaluate_liveness()
        with self._lock:
            cycle_bound = self._cycle_bound
        if code != 200:
            return 503, payload
        if not cycle_bound:
            return 503, {**payload, "status": "not_ready", "reason": "booting"}
        return 200, payload

    def snapshot(self) -> Dict[str, Any]:
        return self.evaluate_liveness()[1]


def create_live_healthz_http_server(
    state: LiveHealthState,
    *,
    host: str = "127.0.0.1",
    port: int = 8017,
) -> ThreadingHTTPServer:
    """Creates a lightweight read-only localhost HTTP server exposing `GET /healthz` and `GET /readyz`."""

    class _LiveHealthzHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            _ = (format, args)

        def do_GET(self) -> None:  # noqa: N802
            hdr_map = {str(k): str(v) for k, v in self.headers.items()}
            with trace_span(f"GET {self.path}", attributes={"http.request.method": "GET", "url.path": self.path}, kind="SERVER", parent_headers=hdr_map) as span:
                if self.path in ("/healthz", "/health"):
                    code, payload = state.evaluate_liveness()
                elif self.path == "/readyz":
                    code, payload = state.evaluate_readiness()
                else:
                    span.set_attribute("http.response.status_code", 404)
                    logger.info("nautilus-live HTTP GET %s status=404", self.path)
                    self.send_response(404)
                    self.end_headers()
                    return
                span.set_attribute("http.response.status_code", code)
                logger.info("nautilus-live HTTP GET %s status=%d", self.path, code)
                body = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

    class _LiveHealthzHttpServer(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    return _LiveHealthzHttpServer((host, port), _LiveHealthzHandler)


def resolve_trading_date(explicit_date: str | None = None) -> date:
    if explicit_date:
        return date.fromisoformat(explicit_date.strip()[:10])
    env_date = os.environ.get("TRADING_DATE", "").strip()
    if env_date:
        return date.fromisoformat(env_date[:10])
    return datetime.now(NY_TZ).date()


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Nautilus Trader Isolated Live Execution Daemon (`nautilus-live`)"
    )
    parser.add_argument(
        "--trading-date",
        default=None,
        help="Trading date in YYYY-MM-DD (defaults to America/New_York current date)",
    )
    parser.add_argument(
        "--listen-timeout-secs",
        type=float,
        default=float(os.environ.get("PLAN_LISTEN_TIMEOUT_SECS", "0")),
        help="Seconds to wait on LISTEN nautilus_plan_locked if plan is not yet locked (0 = start immediately and await rollover)",
    )
    parser.add_argument(
        "--healthz-host",
        default=os.environ.get("NAUTILUS_LIVE_HEALTHZ_HOST", "127.0.0.1"),
        help="Bind host for read-only local HTTP health endpoint",
    )
    parser.add_argument(
        "--healthz-port",
        type=int,
        default=int(os.environ.get("NAUTILUS_LIVE_HEALTHZ_PORT", "8017")),
        help="Bind port for read-only local HTTP health endpoint",
    )
    parser.add_argument(
        "--dry-run-build",
        action="store_true",
        help="Build and verify LiveNode wiring from LOCKED plan, then dispose and exit 0",
    )
    return parser


def _drive_cycle_execution(
    bundle: Any,
    reconciler: DailyPlanReconciler,
    rollover_listener: DailyPlanRolloverListener,
    intraday_defense: Any,
) -> None:
    if hasattr(bundle.node, "run_async") and callable(bundle.node.run_async):
        async def _drive_live_node(
            _reconciler: DailyPlanReconciler = reconciler,
            _listener: DailyPlanRolloverListener = rollover_listener,
            _defense: object = intraday_defense,
            _td: date = bundle.trading_date,
            _node: object = bundle.node,
        ) -> None:
            _reconciler.bind_event_loop(asyncio.get_running_loop())
            _defense.start(trading_date=_td)
            _listener.start_background_listener()
            await _node.run_async()  # type: ignore[attr-defined]

        asyncio.run(_drive_live_node())
    else:
        intraday_defense.start(trading_date=bundle.trading_date)
        rollover_listener.start_background_listener()
        bundle.node.run()


def _cleanup_cycle_resources(
    bundle: Any,
    reconciler: DailyPlanReconciler,
    rollover_listener: DailyPlanRolloverListener,
    intraday_defense: Any,
    health_state: LiveHealthState | None,
) -> None:
    if health_state is not None:
        health_state.clear_defense_provider()
    rollover_listener.stop()
    reconciler.bind_intraday_defense(None)
    intraday_defense.stop()
    if hasattr(bundle.plan_gate_backend, "register_external_freeze_guard"):
        bundle.plan_gate_backend.register_external_freeze_guard(None)  # type: ignore[attr-defined]
    reconciler.close()
    bundle.plan_gate_backend.close()
    bundle.telemetry_actor.close()
    bundle.node.dispose()


def _run_live_node_cycle(
    *,
    assembler: NautilusLiveNodeAssembler,
    active_trading_date: date,
    listen_timeout_secs: float,
    dry_run_build: bool,
    health_state: LiveHealthState | None = None,
) -> tuple[bool, date | None]:
    dsn = assembler.dsn
    bundle = assembler.build_live_node(
        active_trading_date,
        options=LiveNodeBuildOptions(
            listen_timeout_secs=listen_timeout_secs,
            protective_stop=LiveReconcileStopPolicy.SUBMIT_GTC_STOP,
        ),
    )
    logger.info(
        "Built LiveNode for trading_date=%s items=%d strategies=%d venues=%s",
        bundle.trading_date.isoformat(), len(bundle.plan_items), len(bundle.strategies), bundle.routed_venues,
    )
    market_name = os.environ.get("TRADING_MARKET", "US_EQUITY")
    reconciler = bundle.reconciler or DailyPlanReconciler.from_bundle(bundle, assembler=assembler)
    intraday_defense = getattr(bundle, "intraday_catalyst_defense", None) or build_intraday_catalyst_defense_for_bundle(
        bundle, reconciler=reconciler, dsn=dsn,
    )
    reconciler.bind_intraday_defense(intraday_defense)
    rollover_listener = DailyPlanRolloverListener(
        reconciler,
        config=PlanRolloverListenerConfig(
            dsn=dsn,
            market=market_name,
            initial_plan_id=getattr(bundle, "loaded_plan_id", None),
            initial_plan_seed_mode=InitialPlanSeedMode.EXPLICIT,
        ),
        repository=assembler.repository,
        on_rollover_callback=lambda report: logger.info(
            "Completed daily TradingPlan rollover for %s: new=%s renewed=%s carry_over=%s invalidated=%s",
            report.trading_date.isoformat(), report.new_active_symbols, report.renewed_active_symbols,
            report.carry_over_exit_only_symbols, report.thesis_invalidated_exit_symbols,
        ),
    )
    try:
        if dry_run_build:
            return False, None
        if health_state is not None:
            health_state.bind_cycle(
                trading_date=bundle.trading_date,
                intraday_defense_provider=intraday_defense.status_snapshot,
                safety_spine=getattr(bundle, "safety_spine", None),
            )
        _drive_cycle_execution(bundle, reconciler, rollover_listener, intraday_defense)
        return bool(getattr(reconciler, "node_reload_required", False)), reconciler.trading_date or active_trading_date
    finally:
        _cleanup_cycle_resources(bundle, reconciler, rollover_listener, intraday_defense, health_state)


def _start_live_config_port(dsn: str) -> tuple[ConfigCenterPort, ConfigSnapshot]:
    """Create, fail-closed refresh, and start the live ConfigCenterPort."""
    port = create_live_config_loader(dsn)
    snap = port.refresh()
    if snap.state is not ConfigState.OK or snap.config is None:
        raise ConfigUnavailableError(snap.error or "nautilus-live startup aborted: config unavailable")
    port.start()
    return port, snap


def _start_healthz_server(args: argparse.Namespace, health_state: LiveHealthState) -> ThreadingHTTPServer | None:
    if args.dry_run_build:
        return None
    srv = create_live_healthz_http_server(health_state, host=args.healthz_host, port=args.healthz_port)
    host, port = srv.server_address[:2]
    threading.Thread(target=srv.serve_forever, name="nautilus-live-healthz", daemon=True).start()
    logger.info("nautilus-live healthz listening on http://%s:%s/healthz", host, port)
    return srv


def _run_live_node_loop(
    assembler: NautilusLiveNodeAssembler,
    trading_date: date,
    args: argparse.Namespace,
    health_state: LiveHealthState,
) -> None:
    active_trading_date = trading_date
    while True:
        reload_required, next_trading_date = _run_live_node_cycle(
            assembler=assembler,
            active_trading_date=active_trading_date,
            listen_timeout_secs=args.listen_timeout_secs,
            dry_run_build=args.dry_run_build,
            health_state=health_state,
        )
        if not reload_required:
            return
        active_trading_date = next_trading_date or active_trading_date
        gc.collect()
        logger.info(
            "Reloading LiveNode bundle for trading_date=%s after dynamic strategy rollover",
            active_trading_date.isoformat(),
        )


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    init_telemetry("nautilus-live")
    trading_mode = resolve_trading_mode()
    alpaca_config = build_alpaca_config_from_env(trading_mode)
    env_mode = Environment.LIVE if trading_mode == "LIVE" else Environment.SANDBOX

    dsn = resolve_database_dsn()
    assert_db_environment_isolated(dsn, trading_mode)
    apply_migrations(dsn)
    trading_date = resolve_trading_date(args.trading_date)

    health_state = LiveHealthState(git_sha=os.environ.get("GIT_SHA", "unknown"), trading_mode=trading_mode, trading_date=trading_date)
    healthz_http_server: ThreadingHTTPServer | None = None
    config_port: ConfigCenterPort | None = None
    try:
        config_port, initial_snap = _start_live_config_port(dsn)
        healthz_http_server = _start_healthz_server(args, health_state)

        sip_policy = (
            SipFeederConfigPolicy.REQUIRE_CONFIGURED
            if trading_mode in ("LIVE", "PAPER")
            else SipFeederConfigPolicy.OPTIONAL
        )
        assembler = NautilusLiveNodeAssembler(
            LiveNodeAssemblerConfig(
                dsn=dsn,
                datainfra_config=build_datainfra_config_from_env(),
                alpaca_config=alpaca_config,
                environment=env_mode,
                market=os.environ.get("TRADING_MARKET", "US_EQUITY"),
                warmup_on_build=not args.dry_run_build,
                sip_feeder_url=os.environ.get("SIP_FEEDER_URL", ""),
                sip_config_policy=sip_policy,
                resolve_instruments_via_alpaca=True,
            ),
            deps=LiveNodeAssemblerDeps(system_config=initial_snap.config),
        )
        assembler.bind_config_port(config_port)
        _run_live_node_loop(assembler, trading_date, args, health_state)
    finally:
        if config_port is not None:
            config_port.stop()
        if healthz_http_server is not None:
            healthz_http_server.shutdown()
            healthz_http_server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
