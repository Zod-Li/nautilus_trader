"""
Standalone production daemon entrypoint for the `nautilus-mcp` container (`:8015`).

Runs `NautilusMcpServer` HTTP JSON-RPC 2.0 (`POST /mcp`, `GET /healthz`) in its
own physically isolated process/container (DQ8 / I2.1), completely decoupled from
`nautilus-live` (`LiveNode`) so heavy backtesting / stress-falsification CPU or
memory pressure can never disrupt live execution or protective OCO management.
Intraday defense status is read over read-only localhost HTTP from
`NAUTILUS_LIVE_HEALTHZ_URL` (default `http://127.0.0.1:8017/healthz`).
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
from typing import Any
from typing import Sequence

from quant_kernel.contracts import apply_migrations
from quant_kernel.contracts import init_telemetry
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.mcp.server import create_production_mcp_server
from nautilus_trader.quant.nodes.live_node import resolve_trading_mode


logger = logging.getLogger("nautilus.mcp_server")

__all__ = ["_build_arg_parser", "main"]


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Nautilus Trader Standalone MCP Proxy Daemon (`nautilus-mcp`)"
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("NAUTILUS_MCP_HOST", "127.0.0.1"),
        help="Bind host for standalone Agent-facing MCP HTTP proxy",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("NAUTILUS_MCP_PORT", "8015")),
        help="Bind port for standalone Agent-facing MCP HTTP proxy",
    )
    parser.add_argument(
        "--live-healthz-url",
        default=os.environ.get(
            "NAUTILUS_LIVE_HEALTHZ_URL",
            "http://127.0.0.1:8017/healthz",
        ),
        help="Read-only localhost URL of `nautilus-live` /healthz endpoint",
    )
    parser.add_argument(
        "--skip-migrations",
        action="store_true",
        help="Skip running idempotent PostgreSQL migrations at startup",
    )
    return parser


def _serve_mcp_http_until_stopped(
    http_server: Any,
    trading_mode: str,
    live_healthz_url: str,
    allowed_tools: Sequence[str],
) -> None:
    bound_host, bound_port = http_server.server_address[:2]
    stop_event = threading.Event()
    server_thread = threading.Thread(
        target=http_server.serve_forever,
        kwargs={"poll_interval": 0.2},
        name="nautilus-mcp-http",
        daemon=True,
    )
    prev_handlers: dict[int, Any] = {}
    if threading.current_thread() is threading.main_thread():
        def _handle_shutdown(signum: int, _frame: Any) -> None:
            logger.info("Received signal %d; shutting down nautilus-mcp gracefully...", signum)
            stop_event.set()

        for sig in (signal.SIGTERM, signal.SIGINT):
            prev_handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, _handle_shutdown)

    try:
        server_thread.start()
        logger.info(
            "nautilus-mcp listening on http://%s:%d (mode=%s, live_healthz=%s, tools=%s)",
            bound_host, bound_port, trading_mode, live_healthz_url, list(allowed_tools),
        )
        while not stop_event.is_set() and server_thread.is_alive():
            stop_event.wait(timeout=0.5)
    except KeyboardInterrupt:
        stop_event.set()
    finally:
        for sig, prev in prev_handlers.items():
            signal.signal(sig, prev)
        if server_thread.is_alive():
            http_server.shutdown()
            server_thread.join(timeout=5.0)
        http_server.server_close()
        logger.info("nautilus-mcp shutdown complete")


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    init_telemetry("nautilus-mcp")

    auth_token = str(os.environ.get("NAUTILUS_MCP_AUTH_TOKEN") or "").strip()
    if not auth_token:
        logger.critical(
            "NAUTILUS_MCP_AUTH_TOKEN is missing or empty; refusing to start unauthenticated nautilus-mcp (fail-closed)"
        )
        return 2

    trading_mode = resolve_trading_mode()
    dsn = resolve_database_dsn()
    if not args.skip_migrations:
        apply_migrations(dsn)

    mcp_server = create_production_mcp_server(dsn=dsn, environment=trading_mode, live_healthz_url=args.live_healthz_url)
    http_server = mcp_server.create_http_server(host=args.host, port=args.port, auth_token=auth_token)
    _serve_mcp_http_until_stopped(http_server, trading_mode, args.live_healthz_url, mcp_server.allowed_tools)
    return 0


if __name__ == "__main__":
    sys.exit(main())
