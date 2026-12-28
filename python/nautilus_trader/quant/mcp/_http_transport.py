"""Thread-affine JSON-RPC 2.0 HTTP transport and OpenTelemetry handler for `NautilusMcpServer`."""

from __future__ import annotations

import concurrent.futures
import json
import logging
import os
import queue
import threading
import time
from collections.abc import Callable
from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
from typing import TYPE_CHECKING
from typing import Any

from quant_kernel.contracts import get_meter
from quant_kernel.contracts import trace_span

from nautilus_trader.quant.mcp._security_and_capital import McpBadContentLengthError
from nautilus_trader.quant.mcp._security_and_capital import McpPayloadTooLargeError
from nautilus_trader.quant.mcp._security_and_capital import McpRequestAuthenticator


if TYPE_CHECKING:
    from nautilus_trader.quant.mcp.server import NautilusMcpServer


_HTTP_UNAUTHORIZED = 401
_MCP_METRICS_CACHE: dict[str, Any] = {}
_logger = logging.getLogger("nautilus.mcp_http")


def _record_mcp_telemetry(
    rpc_method: str,
    status_code: int,
    elapsed_sec: float | None = None,
) -> None:
    meter = get_meter("quant.nautilus_mcp")
    if _MCP_METRICS_CACHE.get("meter_id") != id(meter):
        _MCP_METRICS_CACHE["meter_id"] = id(meter)
        _MCP_METRICS_CACHE["calls"] = meter.create_counter(
            "quant.mcp.requests",
            unit="{request}",
            description="Total JSON-RPC requests handled by NautilusMcpServer",
        )
        _MCP_METRICS_CACHE["dur"] = meter.create_histogram(
            "quant.mcp.request.duration",
            unit="s",
            description="Latency of JSON-RPC requests handled by NautilusMcpServer",
        )
    _MCP_METRICS_CACHE["calls"].add(1, {"method": rpc_method, "status": str(status_code)})
    if elapsed_sec is not None:
        _MCP_METRICS_CACHE["dur"].record(max(0.0, elapsed_sec), {"method": rpc_method})


class _AffinityWorker:
    """Single persistent daemon worker thread keeping PyO3 backtest objects thread-affine."""

    def __init__(self) -> None:
        self._queue: queue.Queue[
            tuple[Callable[[], Any], concurrent.futures.Future[Any]] | None
        ] = queue.Queue()
        self._closed = False
        self._lock = threading.Lock()
        self._thread = threading.Thread(
            target=self._run,
            name="nautilus-mcp-affinity-worker",
            daemon=True,
        )
        self._thread.start()

    def _run(self) -> None:
        while (item := self._queue.get()) is not None:
            fn, fut = item
            try:
                fut.set_result(fn())
            except BaseException as exc:  # noqa: BLE001
                fut.set_exception(exc)
            finally:
                self._queue.task_done()
        self._queue.task_done()

    def submit(self, fn: Callable[[], Any]) -> Any:  # noqa: ANN401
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

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002, ARG002
        return

    def do_GET(self) -> None:  # noqa: N802
        hdr_map = {str(k): str(v) for k, v in self.headers.items()}
        with trace_span(
            f"GET {self.path}",
            attributes={"http.request.method": "GET", "url.path": self.path},
            kind="SERVER",
            parent_headers=hdr_map,
        ) as span:
            if self.path not in ("/healthz", "/health"):
                span.set_attribute("http.response.status_code", 404)
                _logger.info("nautilus-mcp HTTP GET %s status=404", self.path)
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
            span.set_attribute("http.response.status_code", 200)
            _logger.info("nautilus-mcp HTTP GET %s status=200", self.path)
            self._write_json(200, payload)

    def _write_json(
        self,
        status_code: int,
        obj: Mapping[str, object],
        extra_headers: Mapping[str, str] | None = None,
    ) -> None:
        payload = json.dumps(obj).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _authenticate_post(self, span: Any) -> bool:  # noqa: ANN401
        auth = self.server.authenticator.authenticate_headers(
            authorization_header=self.headers.get("Authorization"),
            mcp_token_header=self.headers.get("X-MCP-Auth-Token"),
        )
        if auth.authenticated:
            return True
        span.set_attribute("http.response.status_code", auth.http_status)
        _record_mcp_telemetry("unauthenticated", auth.http_status)
        _logger.warning("nautilus-mcp unauthorized POST %s status=%d", self.path, auth.http_status)
        hdrs = {"WWW-Authenticate": "Bearer"} if auth.http_status == _HTTP_UNAUTHORIZED else None
        err = {
            "code": -32001,
            "message": auth.error_message or "Unauthorized",
            "data": {"exception_type": "McpSecurityViolationError"},
        }
        self._write_json(
            auth.http_status,
            {"jsonrpc": "2.0", "id": None, "error": err},
            extra_headers=hdrs,
        )
        return False

    def _execute_jsonrpc_body(
        self,
        raw_body: bytes,
        span: Any,  # noqa: ANN401
    ) -> tuple[str, int, Mapping[str, object]]:
        rpc_method = "unknown"
        try:
            req_obj = json.loads(raw_body.decode("utf-8"))
            if isinstance(req_obj, Mapping):
                rpc_method = str(req_obj.get("method") or "unknown")
                params = req_obj.get("params")
                if isinstance(params, Mapping) and params.get("name"):
                    span.set_attribute("mcp.tool.name", str(params["name"]))
            span.set_attribute("rpc.method", rpc_method)
            resp_obj: Mapping[str, object] = self.server.affinity_worker.submit(
                lambda: self.server.mcp_server.handle_jsonrpc_request(req_obj),
            )
        except Exception as exc:  # noqa: BLE001
            err_obj = {"code": -32700, "message": str(exc)}
            return rpc_method, 400, {"jsonrpc": "2.0", "id": None, "error": err_obj}
        else:
            return rpc_method, 200, resp_obj

    def do_POST(self) -> None:  # noqa: N802
        t0 = time.perf_counter()
        hdr_map = {str(k): str(v) for k, v in self.headers.items()}
        with trace_span(
            "POST /mcp",
            attributes={"rpc.system": "jsonrpc", "url.path": self.path},
            kind="SERVER",
            parent_headers=hdr_map,
        ) as span:
            if not self._authenticate_post(span):
                return
            length = self._read_content_length()
            if length is None:
                return
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            rpc_method, status_code, resp_obj = self._execute_jsonrpc_body(raw_body, span)
            span.set_attribute("http.response.status_code", status_code)
            _record_mcp_telemetry(rpc_method, status_code, time.perf_counter() - t0)
            _logger.info("nautilus-mcp JSON-RPC method=%s status=%d", rpc_method, status_code)
            self._write_json(status_code, resp_obj)

    def _read_content_length(self) -> int | None:
        try:
            return self.server.authenticator.validate_content_length(
                self.headers.get("Content-Length"),
            )
        except McpPayloadTooLargeError as exc:
            self._write_json(
                413,
                {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": str(exc)}},
            )
        except McpBadContentLengthError as exc:
            self._write_json(
                400,
                {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": str(exc)}},
            )
        return None
