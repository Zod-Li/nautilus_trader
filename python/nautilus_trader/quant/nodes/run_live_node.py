"""Production daemon entrypoint for the isolated `nautilus-live` execution container.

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
from datetime import date, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, Mapping, Optional, Sequence
from zoneinfo import ZoneInfo

from evolution_engine.db.dsn import resolve_database_dsn
from evolution_engine.db_migrate import apply_migrations
from nautilus_trader.common import Environment
from nautilus_trader.quant.nodes.backtest_runner import build_datainfra_config_from_env
from nautilus_trader.quant.nodes.live_node import (
    TRADING_MODE_ENV_VARS,
    DailyPlanReconciler,
    DailyPlanRolloverListener,
    NautilusLiveNodeAssembler,
    build_alpaca_config_from_env,
    build_intraday_catalyst_defense_for_bundle,
    resolve_trading_mode,
    validate_paper_live_isolation,
)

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


class LiveHealthState:
    """Thread-safe read-only health snapshot coordinator for `nautilus-live`."""

    def __init__(
        self,
        *,
        git_sha: Optional[str] = None,
        trading_mode: str = "PAPER",
        trading_date: Optional[date] = None,
    ) -> None:
        self._lock = threading.Lock()
        resolved_sha = (
            git_sha if git_sha is not None else os.environ.get("GIT_SHA", "unknown")
        )
        self._git_sha = str(resolved_sha or "unknown").strip() or "unknown"
        self._trading_mode = str(trading_mode or "PAPER").strip().upper()
        self._trading_date: Optional[date] = trading_date
        self._intraday_defense_provider: Optional[
            Callable[[], Mapping[str, Any]]
        ] = None

    def bind_cycle(
        self,
        *,
        trading_date: date,
        intraday_defense_provider: Optional[Callable[[], Mapping[str, Any]]],
    ) -> None:
        with self._lock:
            self._trading_date = trading_date
            self._intraday_defense_provider = intraday_defense_provider

    def clear_defense_provider(self) -> None:
        with self._lock:
            self._intraday_defense_provider = None

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            git_sha = self._git_sha
            trading_mode = self._trading_mode
            trading_date = self._trading_date
            provider = self._intraday_defense_provider

        if provider is None:
            defense_payload = _default_offline_defense_snapshot()
        else:
            try:
                raw = provider()
                defense_payload = (
                    dict(raw)
                    if isinstance(raw, Mapping)
                    else _default_offline_defense_snapshot()
                )
            except Exception as exc:
                defense_payload = {
                    **_default_offline_defense_snapshot(),
                    "errors_count": 1,
                    "last_error": str(exc),
                }

        return {
            "status": "ok",
            "service": "nautilus-live",
            "git_sha": git_sha,
            "trading_mode": trading_mode,
            "trading_date": (
                trading_date.isoformat() if trading_date is not None else None
            ),
            "intraday_defense": defense_payload,
        }


def create_live_healthz_http_server(
    state: LiveHealthState,
    *,
    host: str = "127.0.0.1",
    port: int = 8017,
) -> ThreadingHTTPServer:
    """Creates a lightweight read-only localhost HTTP server exposing `GET /healthz`."""

    class _LiveHealthzHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            _ = (format, args)

        def do_GET(self) -> None:  # noqa: N802
            if self.path in ("/healthz", "/health"):
                body = json.dumps(state.snapshot()).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()

    class _LiveHealthzHttpServer(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    return _LiveHealthzHttpServer((host, port), _LiveHealthzHandler)


def _embedded_mcp_enabled_by_env() -> bool:
    raw = str(os.environ.get("NAUTILUS_EMBEDDED_MCP", "") or "").strip().lower()
    return raw in ("1", "true", "yes", "on")


def resolve_trading_date(explicit_date: Optional[str] = None) -> date:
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
        default=float(os.environ.get("PLAN_LISTEN_TIMEOUT_SECS", "86400")),
        help="Seconds to wait on LISTEN nautilus_plan_locked if plan is not yet locked",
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
        "--mcp-host",
        default=os.environ.get("NAUTILUS_MCP_HOST", "127.0.0.1"),
        help="Legacy bind host when NAUTILUS_EMBEDDED_MCP=1 is explicitly enabled",
    )
    parser.add_argument(
        "--mcp-port",
        type=int,
        default=int(os.environ.get("NAUTILUS_MCP_PORT", "8015")),
        help="Legacy bind port when NAUTILUS_EMBEDDED_MCP=1 is explicitly enabled",
    )
    parser.add_argument(
        "--no-mcp",
        action="store_true",
        default=not _embedded_mcp_enabled_by_env(),
        help="Disable starting the embedded MCP HTTP proxy (default unless NAUTILUS_EMBEDDED_MCP=1)",
    )
    parser.add_argument(
        "--dry-run-build",
        action="store_true",
        help="Build and verify LiveNode wiring from LOCKED plan, then dispose and exit 0",
    )
    return parser


def _run_live_node_cycle(
    *,
    assembler: NautilusLiveNodeAssembler,
    dsn: str,
    active_trading_date: date,
    listen_timeout_secs: float,
    dry_run_build: bool,
    health_state: Optional[LiveHealthState] = None,
) -> tuple[bool, Optional[date]]:
    bundle = assembler.build_live_node(
        trading_date=active_trading_date,
        listen_timeout_secs=listen_timeout_secs,
        submit_protective_stop=True,
    )
    logger.info(
        "Built LiveNode for trading_date=%s items=%d strategies=%d venues=%s",
        bundle.trading_date.isoformat(),
        len(bundle.plan_items),
        len(bundle.strategies),
        bundle.routed_venues,
    )
    market_name = os.environ.get("TRADING_MARKET", "US_EQUITY")
    reconciler = bundle.reconciler or DailyPlanReconciler.from_bundle(
        bundle,
        assembler=assembler,
    )
    intraday_defense = getattr(bundle, "intraday_catalyst_defense", None)
    if intraday_defense is None:
        intraday_defense = build_intraday_catalyst_defense_for_bundle(
            bundle,
            reconciler=reconciler,
            dsn=dsn,
        )
    reconciler.bind_intraday_defense(intraday_defense)
    rollover_listener = DailyPlanRolloverListener(
        dsn=dsn,
        reconciler=reconciler,
        repository=assembler.repository,
        market=market_name,
        on_rollover_callback=lambda report: logger.info(
            "Completed daily TradingPlan rollover for %s: new=%s renewed=%s carry_over=%s invalidated=%s",
            report.trading_date.isoformat(),
            report.new_active_symbols,
            report.renewed_active_symbols,
            report.carry_over_exit_only_symbols,
            report.thesis_invalidated_exit_symbols,
        ),
    )
    try:
        if dry_run_build:
            return False, None
        if health_state is not None:
            health_state.bind_cycle(
                trading_date=bundle.trading_date,
                intraday_defense_provider=intraday_defense.status_snapshot,
            )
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
        reload_required = bool(getattr(reconciler, "node_reload_required", False))
        next_trading_date = reconciler.trading_date or active_trading_date
        return reload_required, next_trading_date
    finally:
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


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    trading_mode = resolve_trading_mode()
    alpaca_config = build_alpaca_config_from_env(trading_mode)
    env_mode = Environment.LIVE if trading_mode == "LIVE" else Environment.SANDBOX

    dsn = resolve_database_dsn()
    apply_migrations(dsn)
    trading_date = resolve_trading_date(args.trading_date)

    health_state = LiveHealthState(
        git_sha=os.environ.get("GIT_SHA", "unknown"),
        trading_mode=trading_mode,
        trading_date=trading_date,
    )
    healthz_http_server: Optional[ThreadingHTTPServer] = None
    mcp_http_server: Optional[ThreadingHTTPServer] = None
    live_healthz_url: Optional[str] = None
    try:
        if not args.dry_run_build:
            healthz_http_server = create_live_healthz_http_server(
                health_state,
                host=args.healthz_host,
                port=args.healthz_port,
            )
            bound_hz_host, bound_hz_port = healthz_http_server.server_address[:2]
            live_healthz_url = f"http://{bound_hz_host}:{bound_hz_port}/healthz"
            healthz_thread = threading.Thread(
                target=healthz_http_server.serve_forever,
                name="nautilus-live-healthz",
                daemon=True,
            )
            healthz_thread.start()
            logger.info("nautilus-live healthz listening on %s", live_healthz_url)

        if not args.no_mcp and not args.dry_run_build:
            from nautilus_trader.quant.mcp.server import create_production_mcp_server

            mcp_server = create_production_mcp_server(
                dsn=dsn,
                environment=trading_mode,
                live_healthz_url=live_healthz_url,
            )
            mcp_http_server = mcp_server.create_http_server(
                host=args.mcp_host,
                port=args.mcp_port,
            )
            mcp_thread = threading.Thread(
                target=mcp_http_server.serve_forever,
                name="nautilus-mcp-http",
                daemon=True,
            )
            mcp_thread.start()
            logger.info(
                "nautilus-live legacy embedded MCP proxy listening on http://%s:%d (tools=%s)",
                args.mcp_host,
                args.mcp_port,
                mcp_server.allowed_tools,
            )

        assembler = NautilusLiveNodeAssembler(
            dsn=dsn,
            datainfra_config=build_datainfra_config_from_env(),
            alpaca_config=alpaca_config,
            environment=env_mode,
            market=os.environ.get("TRADING_MARKET", "US_EQUITY"),
            warmup_on_build=not args.dry_run_build,
            sip_feeder_url=os.environ.get("SIP_FEEDER_URL", ""),
            require_sip_feeder_configured=trading_mode in ("LIVE", "PAPER"),
            resolve_instruments_via_alpaca=True,
        )
        active_trading_date = trading_date
        while True:
            reload_required, next_trading_date = _run_live_node_cycle(
                assembler=assembler,
                dsn=dsn,
                active_trading_date=active_trading_date,
                listen_timeout_secs=args.listen_timeout_secs,
                dry_run_build=args.dry_run_build,
                health_state=health_state,
            )
            if reload_required:
                active_trading_date = next_trading_date or active_trading_date
                gc.collect()
                logger.info(
                    "Reloading LiveNode bundle for trading_date=%s after dynamic strategy rollover",
                    active_trading_date.isoformat(),
                )
                continue
            break
    finally:
        if mcp_http_server is not None:
            mcp_http_server.shutdown()
            mcp_http_server.server_close()
        if healthz_http_server is not None:
            healthz_http_server.shutdown()
            healthz_http_server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
