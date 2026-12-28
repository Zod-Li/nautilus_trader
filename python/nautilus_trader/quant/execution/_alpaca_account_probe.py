"""Bounded Alpaca `/v2/account` REST point-probe parsing and 5s short-TTL helper."""

from __future__ import annotations

import base64
import http.client
import math
import os
import threading
import time
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FuturesTimeoutError
from decimal import Decimal
from decimal import InvalidOperation
from typing import TYPE_CHECKING
from typing import Literal
from urllib.parse import ParseResult
from urllib.parse import unquote
from urllib.parse import urlparse

from nautilus_trader.quant.contracts.ports import BrokerAccountSnapshot
from nautilus_trader.quant.contracts.ports import ProbeUnavailable


if TYPE_CHECKING:
    from collections.abc import Callable


ACCOUNT_PROBE_TTL_SECS = 5.0
_MIN_TIMEOUT_SECS = 0.05


def _strict_optional_decimal(value: object, field_name: str) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ProbeUnavailable(f"invalid boolean decimal for {field_name}: {value!r}")
    text = str(value).strip()
    if not text:
        return None
    try:
        dec = Decimal(text)
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ProbeUnavailable(f"invalid decimal for {field_name}: {value!r}") from exc
    if not dec.is_finite():
        raise ProbeUnavailable(f"non-finite decimal for {field_name}: {value!r}")
    return dec


def _required_nonneg_decimal(value: object, field_name: str) -> Decimal:
    dec = _strict_optional_decimal(value, field_name)
    if dec is None or dec < Decimal(0):
        raise ProbeUnavailable(f"invalid decimal for {field_name}: {value!r}")
    return dec


def derive_account_settlement_meta(
    payload: dict[str, object],
    cash: Decimal,
) -> tuple[Literal["CASH", "MARGIN"], Decimal]:
    """Derive `(account_type, settled_cash)` isomorphically with Go `deriveAccountSettlementMeta`."""
    mult = str(payload.get("multiplier") or "").strip()
    regt = _strict_optional_decimal(payload.get("regt_buying_power"), "regt_buying_power")
    dtbp = _strict_optional_decimal(payload.get("daytrading_buying_power"), "daytrading_buying_power")
    is_cash = mult == "1" and regt is not None and regt == Decimal(0) and dtbp is not None and dtbp == Decimal(0)
    acct_type: Literal["CASH", "MARGIN"] = "CASH" if is_cash else "MARGIN"
    settled = cash
    nmbp = _strict_optional_decimal(payload.get("non_marginable_buying_power"), "non_marginable_buying_power")
    if nmbp is not None:
        settled = min(settled, nmbp)
    withdrawable = _strict_optional_decimal(payload.get("cash_withdrawable"), "cash_withdrawable")
    if withdrawable is not None:
        settled = min(settled, withdrawable)
    return acct_type, max(Decimal(0), settled)


def parse_account_snapshot(payload: object) -> BrokerAccountSnapshot:
    """Validate and parse an Alpaca `/v2/account` JSON object fail-closed."""
    if not isinstance(payload, dict):
        raise ProbeUnavailable("invalid Alpaca /v2/account payload")
    cash = _required_nonneg_decimal(payload.get("cash"), "cash")
    equity = _required_nonneg_decimal(payload.get("equity"), "equity")
    buying_power = _required_nonneg_decimal(payload.get("buying_power"), "buying_power")
    acct_type, settled_cash = derive_account_settlement_meta(payload, cash)
    return BrokerAccountSnapshot(
        cash=cash,
        equity=equity,
        buying_power=buying_power,
        settled_cash=settled_cash,
        account_type=acct_type,
        observed_at_ns=time.time_ns(),
    )


class AccountSnapshotTtlCache:
    """Thread-safe 5s monotonic TTL cache for `/v2/account` point probes."""

    def __init__(self, ttl_secs: float = ACCOUNT_PROBE_TTL_SECS) -> None:
        self._lock = threading.Lock()
        self._ttl_secs = ttl_secs
        self._entry: tuple[float, BrokerAccountSnapshot] | None = None
        self._generation: int = 0

    def invalidate(self) -> None:
        """Clear cached snapshot so the next call fetches fresh broker state."""
        with self._lock:
            self._entry = None
            self._generation += 1

    def get_or_fetch(
        self,
        deadline: float,
        submit_fn: Callable[[float], Future[object]],
    ) -> BrokerAccountSnapshot:
        """Return cached snapshot within TTL or execute bounded `submit_fn(deadline)`."""
        started_m = time.monotonic()
        with self._lock:
            cached = self._entry
            gen = self._generation
        if cached is not None and (started_m - cached[0]) < self._ttl_secs:
            return cached[1]
        fut = submit_fn(deadline)
        try:
            rem = max(_MIN_TIMEOUT_SECS, deadline - time.monotonic())
            snap = fut.result(timeout=rem)
        except FuturesTimeoutError as exc:
            raise ProbeUnavailable("Alpaca account probe exceeded deadline") from exc
        if not isinstance(snap, BrokerAccountSnapshot):
            raise ProbeUnavailable("Alpaca account probe returned unexpected payload")
        with self._lock:
            if self._generation == gen and (
                self._entry is None or snap.observed_at_ns >= self._entry[1].observed_at_ns
            ):
                self._entry = (started_m, snap)
        return snap


def resolve_probe_timeout_secs(default_secs: float) -> float:
    """Resolve `ALPACA_PROBE_TIMEOUT_SECS` fail-closed, falling back to `default_secs` when unset."""
    raw = os.environ.get("ALPACA_PROBE_TIMEOUT_SECS", "").strip()
    if not raw:
        return default_secs
    try:
        parsed = float(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid ALPACA_PROBE_TIMEOUT_SECS={raw!r}: expected finite float") from exc
    if not math.isfinite(parsed) or parsed <= 0.0:
        raise ValueError(f"Invalid ALPACA_PROBE_TIMEOUT_SECS={raw!r}: must be positive finite")
    return max(0.5, parsed)


def _extract_no_proxy_host(token: str) -> str:
    if token.startswith("["):
        return token[1:].split("]", 1)[0]
    if token.count(":") > 1:
        return token
    return token.split(":", 1)[0]


def _entry_matches_host(norm_host: str, raw_entry: str) -> bool:
    entry_host = _extract_no_proxy_host(raw_entry.strip().lower()).rstrip(".")
    if not entry_host:
        return False
    if entry_host == "*" or norm_host == entry_host:
        return True
    has_alpha = ":" not in entry_host and any("a" <= ch <= "z" for ch in entry_host)
    is_domain = entry_host.startswith(".") or has_alpha
    suffix = entry_host.lstrip(".")
    return bool(is_domain and suffix and norm_host.endswith(f".{suffix}"))


def _host_bypasses_no_proxy(host: str) -> bool:
    norm = _extract_no_proxy_host(host.strip().lower()).rstrip(".")
    if norm in ("127.0.0.1", "localhost", "::1"):
        return True
    raw_np = os.environ.get("NO_PROXY", "").strip() or os.environ.get("no_proxy", "").strip()
    return any(_entry_matches_host(norm, entry) for entry in raw_np.split(","))


def _resolve_probe_proxy_url(scheme: str, host: str) -> str | None:
    if _host_bypasses_no_proxy(host):
        return None
    keys = (
        ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy")
        if scheme == "https"
        else ("HTTP_PROXY", "http_proxy")
    )
    for key in keys:
        if val := os.environ.get(key, "").strip():
            return val
    return None


def _build_proxy_auth_header(username: str | None, password: str | None) -> str | None:
    if username is None and password is None:
        return None
    raw_creds = f"{unquote(username or '')}:{unquote(password or '')}".encode()
    return f"Basic {base64.b64encode(raw_creds).decode('ascii')}"


def _validate_url_port(raw_port: int | None, default_port: int, label: str) -> int:
    if raw_port is None:
        return default_port
    if raw_port <= 0:
        raise ProbeUnavailable(f"invalid {label} port for Alpaca probe")
    return raw_port


def _safe_urlparse_with_port(raw_url: str, err_msg: str) -> tuple[ParseResult, int | None]:
    parsed: ParseResult | None = None
    raw_port: int | None = None
    failed = False
    try:
        parsed = urlparse(raw_url)
        raw_port = parsed.port
    except ValueError:
        failed = True
    if failed or parsed is None:
        raise ProbeUnavailable(err_msg)
    return parsed, raw_port


def _parse_http_proxy_target(proxy_url: str) -> tuple[str, int, str | None]:
    p_parsed, raw_port = _safe_urlparse_with_port(
        proxy_url, "malformed HTTP proxy URL for Alpaca probe"
    )
    p_scheme = (p_parsed.scheme or "").lower()
    if p_scheme != "http" or not p_parsed.hostname:
        raise ProbeUnavailable(
            f"unsupported or invalid proxy URL scheme for Alpaca probe: {p_scheme!r}"
        )
    auth_hdr = _build_proxy_auth_header(p_parsed.username, p_parsed.password)
    return p_parsed.hostname, _validate_url_port(raw_port, 80, "proxy"), auth_hdr


def _parse_target_url(url: str) -> tuple[str, str, int, str]:
    parsed, raw_port = _safe_urlparse_with_port(url, "malformed target URL for Alpaca probe")
    scheme = (parsed.scheme or "").lower()
    host = parsed.hostname or ""
    if scheme not in ("http", "https") or not host:
        raise ProbeUnavailable("invalid target URL scheme or host for Alpaca probe")
    port = _validate_url_port(raw_port, 443 if scheme == "https" else 80, "target URL")
    rel_path = (parsed.path or "/") + (f"?{parsed.query}" if parsed.query else "")
    return scheme, host, port, rel_path


def _open_proxied_connection(
    url: str,
    proxy_url: str,
    req_headers: dict[str, str],
    timeout_secs: float,
) -> tuple[http.client.HTTPConnection, str, dict[str, str]]:
    scheme, host, port, rel_path = _parse_target_url(url)
    p_host, p_port, auth_hdr = _parse_http_proxy_target(proxy_url)
    conn: http.client.HTTPConnection | None = None
    try:
        if scheme == "https":
            conn = http.client.HTTPSConnection(p_host, p_port, timeout=timeout_secs)
            host_hdr = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
            tunnel_headers = {"Host": host_hdr}
            if auth_hdr:
                tunnel_headers["Proxy-Authorization"] = auth_hdr
            conn.set_tunnel(host, port, headers=tunnel_headers)
        else:
            if auth_hdr:
                req_headers["Proxy-Authorization"] = auth_hdr
            conn = http.client.HTTPConnection(p_host, p_port, timeout=timeout_secs)
    except (ValueError, http.client.HTTPException, OSError):
        conn = None
    if conn is None:
        raise ProbeUnavailable("invalid proxy connection target for Alpaca probe")
    return conn, (rel_path if scheme == "https" else url), req_headers


def open_deadline_http_connection(
    url: str,
    headers: dict[str, str],
    timeout_secs: float,
) -> tuple[http.client.HTTPConnection, str, dict[str, str]]:
    """Open an `http.client` connection honoring HTTP `CONNECT` proxy env vars fail-closed."""
    scheme, host, port, rel_path = _parse_target_url(url)
    proxy_url = _resolve_probe_proxy_url(scheme, host)
    req_headers = dict(headers)
    if not proxy_url:
        cls = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
        conn: http.client.HTTPConnection | None = None
        try:
            conn = cls(host, port, timeout=timeout_secs)
        except (ValueError, http.client.HTTPException, OSError):
            conn = None
        if conn is None:
            raise ProbeUnavailable("invalid connection target for Alpaca probe")
        return conn, rel_path, req_headers
    return _open_proxied_connection(url, proxy_url, req_headers, timeout_secs)
