"""Independent broker truth probes (`AlpacaRestPositionProbe`, `BacktestCachePositionProbe`)."""

from __future__ import annotations

import http.client
import json
import logging
import os
import threading
import time
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeoutError
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Protocol
from urllib.parse import quote as url_quote
from urllib.parse import urlparse

from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import PositionKey

from nautilus_trader.quant.contracts.ports import TERMINAL_BROKER_ORDER_STATUSES
from nautilus_trader.quant.contracts.ports import BrokerAccountSnapshot
from nautilus_trader.quant.contracts.ports import BrokerOpenOrderView
from nautilus_trader.quant.contracts.ports import BrokerOrderSide
from nautilus_trader.quant.contracts.ports import BrokerOrderStatus
from nautilus_trader.quant.contracts.ports import BrokerOrderType
from nautilus_trader.quant.contracts.ports import BrokerPositionProbe
from nautilus_trader.quant.contracts.ports import BrokerProbeResult
from nautilus_trader.quant.contracts.ports import LimitOrderPrice
from nautilus_trader.quant.contracts.ports import NoOrderPrice
from nautilus_trader.quant.contracts.ports import OrderPriceSpec
from nautilus_trader.quant.contracts.ports import ProbeUnavailable
from nautilus_trader.quant.contracts.ports import SessionCalendarView
from nautilus_trader.quant.contracts.ports import StopLimitOrderPrice
from nautilus_trader.quant.contracts.ports import StopOrderPrice
from nautilus_trader.quant.contracts.ports import TradingHaltState
from nautilus_trader.quant.contracts.ports import TrailingStopOrderPrice
from nautilus_trader.quant.execution._alpaca_account_probe import AccountSnapshotTtlCache
from nautilus_trader.quant.execution._alpaca_account_probe import open_deadline_http_connection
from nautilus_trader.quant.execution._alpaca_account_probe import parse_account_snapshot
from nautilus_trader.quant.execution._alpaca_account_probe import resolve_probe_timeout_secs


_DEFAULT_TIMEOUT_SECS = 2.0
_RTH_QUOTE_MAX_AGE_NS = 15_000_000_000
_OFF_HOURS_QUOTE_MAX_AGE_NS = 30_000_000_000
_FUTURE_QUOTE_SKEW_TOLERANCE_NS = 5_000_000_000
_PAPER_TRADING_URL = "https://paper-api.alpaca.markets"
_LIVE_TRADING_URL = "https://api.alpaca.markets"
_DEFAULT_DATA_URL = "https://data.alpaca.markets"

_SIDE_MAP: dict[str, BrokerOrderSide] = {
    "buy": "buy",
    "sell": "sell",
}
_TYPE_MAP: dict[str, BrokerOrderType] = {
    "market": "market",
    "limit": "limit",
    "stop": "stop",
    "stop_limit": "stop_limit",
    "trailing_stop": "trailing_stop",
}
_STATUS_MAP: dict[str, BrokerOrderStatus] = {
    "new": "new",
    "partially_filled": "partially_filled",
    "filled": "filled",
    "done_for_day": "done_for_day",
    "canceled": "canceled",
    "expired": "expired",
    "replaced": "replaced",
    "pending_cancel": "pending_cancel",
    "pending_replace": "pending_replace",
    "accepted": "accepted",
    "pending_new": "pending_new",
    "accepted_for_bidding": "accepted_for_bidding",
    "stopped": "stopped",
    "rejected": "rejected",
    "suspended": "suspended",
    "calculated": "calculated",
    "held": "held",
}


@dataclass(frozen=True)
class AlpacaProbeConfig:
    """Configuration for direct Alpaca REST truth probing."""

    trading_base_url: str
    data_base_url: str
    api_key: str
    api_secret: str
    timeout_secs: float = _DEFAULT_TIMEOUT_SECS
    data_feed: str = ""

    @staticmethod
    def _first_env(keys: tuple[str, ...], default: str = "") -> str:
        for key in keys:
            if val := os.environ.get(key, "").strip():
                return val
        return default

    @staticmethod
    def _validate_url_scheme_and_host(raw_url: str, label: str) -> str:
        parsed = urlparse(raw_url)
        scheme = (parsed.scheme or "").strip().lower()
        host = (parsed.hostname or "").strip().lower().rstrip(".")
        if scheme not in ("http", "https") or not host:
            raise ValueError(f"Fail-closed invalid {label}: {raw_url!r}")
        if (host == "alpaca.markets" or host.endswith(".alpaca.markets")) and scheme != "https":
            raise ValueError(f"Fail-closed non-HTTPS Alpaca {label}: {raw_url!r}")
        return host

    @classmethod
    def _validate_env_url_isolation(cls, environment: Environment, trading_url: str) -> None:
        host = cls._validate_url_scheme_and_host(trading_url, "probe URL")
        if environment == Environment.LIVE and host == "paper-api.alpaca.markets":
            raise ValueError(
                f"Fail-closed PAPER/LIVE isolation breach: LIVE probe configured with paper URL {trading_url!r}"
            )
        if environment != Environment.LIVE and host == "api.alpaca.markets":
            raise ValueError(
                f"Fail-closed PAPER/LIVE isolation breach: PAPER probe configured with live URL {trading_url!r}"
            )

    @classmethod
    def from_env(cls, environment: Environment) -> AlpacaProbeConfig:
        """Build probe configuration honoring LIVE/PAPER credential isolation fail-closed."""
        prefix = "APCA_LIVE" if environment == Environment.LIVE else "APCA_PAPER"
        default_url = _LIVE_TRADING_URL if environment == Environment.LIVE else _PAPER_TRADING_URL
        trading_url = cls._first_env((f"{prefix}_BASE_URL", "APCA_API_BASE_URL"), default_url).rstrip("/")
        cls._validate_env_url_isolation(environment, trading_url)
        api_key = cls._first_env((f"{prefix}_API_KEY_ID", "APCA_API_KEY_ID"))
        api_secret = cls._first_env((f"{prefix}_API_SECRET_KEY", "APCA_API_SECRET_KEY"))
        data_url = os.environ.get("APCA_DATA_BASE_URL", _DEFAULT_DATA_URL).strip().rstrip("/")
        cls._validate_url_scheme_and_host(data_url, "data URL")
        data_feed = os.environ.get("APCA_DATA_FEED", "").strip()
        return cls(
            trading_base_url=trading_url,
            data_base_url=data_url,
            api_key=api_key,
            api_secret=api_secret,
            timeout_secs=resolve_probe_timeout_secs(_DEFAULT_TIMEOUT_SECS),
            data_feed=data_feed,
        )


_log = logging.getLogger(__name__)
_OPEN_ORDERS_PAGE_LIMIT = 500
_TRADING_PROBE_MAX_CONCURRENT = 24
_TRADING_PROBE_MAX_WORKERS = _TRADING_PROBE_MAX_CONCURRENT * 2
_QUOTE_PROBE_MAX_WORKERS = 16
_TRADING_PROBE_POOL = ThreadPoolExecutor(
    max_workers=_TRADING_PROBE_MAX_WORKERS, thread_name_prefix="alpaca-trading-probe"
)
_QUOTE_PROBE_POOL = ThreadPoolExecutor(
    max_workers=_QUOTE_PROBE_MAX_WORKERS, thread_name_prefix="alpaca-quote-probe"
)
_TRADING_PROBE_BULKHEAD = threading.BoundedSemaphore(_TRADING_PROBE_MAX_CONCURRENT)
_QUOTE_BULKHEAD = threading.BoundedSemaphore(_QUOTE_PROBE_MAX_WORKERS)
_TRADING_BULKHEAD_MAX_WAIT_SECS = 0.50
_TRADING_BULKHEAD_RESERVE_SECS = 0.30
_MIN_SOCKET_TIMEOUT_SECS = 0.05
_MIN_TRADE_FALLBACK_BUDGET_SECS = 0.20
_HTTP_STATUS_OK_MIN = 200
_HTTP_STATUS_OK_MAX = 300


def _submit_trading_pair(
    deadline: float,
    pos_call: tuple[object, tuple[object, ...]],
    ord_call: tuple[object, tuple[object, ...]],
) -> tuple[Future[object], Future[object]]:
    """Acquire one atomic trading permit per probe and release it once both futures complete."""
    wait_secs = min(
        _TRADING_BULKHEAD_MAX_WAIT_SECS,
        max(0.0, deadline - time.monotonic() - _TRADING_BULKHEAD_RESERVE_SECS),
    )
    if not _TRADING_PROBE_BULKHEAD.acquire(timeout=wait_secs):
        raise ProbeUnavailable("Alpaca trading probe bulkhead saturated")

    lock = threading.Lock()
    remaining = [2]

    def _release_one(_fut: object = None) -> None:
        with lock:
            remaining[0] -= 1
            done = remaining[0] == 0
        if done:
            _TRADING_PROBE_BULKHEAD.release()

    submitted = 0
    try:
        pos_fn, pos_args = pos_call
        ord_fn, ord_args = ord_call
        pos_fut: Future[object] = _TRADING_PROBE_POOL.submit(pos_fn, *pos_args)  # type: ignore[arg-type]
        submitted += 1
        pos_fut.add_done_callback(_release_one)
        ord_fut: Future[object] = _TRADING_PROBE_POOL.submit(ord_fn, *ord_args)  # type: ignore[arg-type]
        submitted += 1
        ord_fut.add_done_callback(_release_one)
        return pos_fut, ord_fut
    except Exception:
        for _ in range(2 - submitted):
            _release_one()
        raise


def _submit_bulkhead(
    pool: ThreadPoolExecutor,
    sem: threading.BoundedSemaphore,
    fn: object,
    *args: object,
    label: str,
) -> Future[object]:
    if not sem.acquire(blocking=False):
        raise ProbeUnavailable(f"Alpaca {label} probe bulkhead saturated")

    def _run() -> object:
        try:
            return fn(*args)  # type: ignore[operator]
        finally:
            sem.release()

    try:
        return pool.submit(_run)
    except Exception:
        sem.release()
        raise


def _remaining_secs(deadline: float, label: str) -> float:
    rem = deadline - time.monotonic()
    if rem <= _MIN_SOCKET_TIMEOUT_SECS:
        raise ProbeUnavailable(f"Alpaca probe wall-clock deadline exceeded ({label})")
    return rem


def _read_http_response_bytes(
    conn: http.client.HTTPConnection,
    url: str,
    deadline: float,
    allow_404: bool,
) -> bytes | None:
    if conn.sock is not None:
        conn.sock.settimeout(_remaining_secs(deadline, "response"))
    resp = conn.getresponse()
    if resp.status == 404 and allow_404:
        return None
    if not (_HTTP_STATUS_OK_MIN <= resp.status < _HTTP_STATUS_OK_MAX):
        raise ProbeUnavailable(f"Alpaca HTTP error code={resp.status} for {url}")
    if conn.sock is not None:
        conn.sock.settimeout(_remaining_secs(deadline, "read"))
    return resp.read()


def _http_get_with_deadline(
    url: str, headers: dict[str, str], deadline: float, *, allow_404: bool,
) -> object | None:
    conn: http.client.HTTPConnection | None = None
    try:
        conn, req_target, req_headers = open_deadline_http_connection(
            url, headers, _remaining_secs(deadline, "connect")
        )
        conn.request("GET", req_target, headers=req_headers)
        raw_bytes = _read_http_response_bytes(conn, url, deadline, allow_404)
    except ProbeUnavailable:
        raise
    except (http.client.HTTPException, TimeoutError, OSError) as exc:
        raise ProbeUnavailable(f"Alpaca request failed for {url}: {exc}") from exc
    finally:
        if conn is not None:
            conn.close()
    if raw_bytes is None:
        return None
    try:
        return json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProbeUnavailable(f"invalid JSON from {url}: {exc}") from exc


def _to_decimal(value: object, field_name: str) -> Decimal:
    if isinstance(value, bool) or value is None:
        raise ProbeUnavailable(f"invalid decimal for {field_name}: {value!r}")
    text = str(value).strip()
    if not text:
        raise ProbeUnavailable(f"empty decimal for {field_name}: {value!r}")
    try:
        dec = Decimal(text)
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ProbeUnavailable(f"invalid decimal for {field_name}: {value!r}") from exc
    if not dec.is_finite():
        raise ProbeUnavailable(f"non-finite decimal for {field_name}: {value!r}")
    return dec


def _optional_trading_decimal(value: object, field_name: str) -> Decimal | None:
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    return _to_decimal(value, field_name)


def _optional_positive_price(value: object) -> Decimal | None:
    if isinstance(value, bool) or value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        dec = Decimal(text)
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not dec.is_finite() or dec <= Decimal(0):
        return None
    return dec


def _coerce_side(raw: object) -> BrokerOrderSide:
    text = str(raw or "").strip().lower()
    mapped = _SIDE_MAP.get(text)
    if mapped is None:
        raise ProbeUnavailable(f"unsupported broker order side: {raw!r}")
    return mapped


def _coerce_order_type(raw: object) -> BrokerOrderType:
    text = str(raw or "").strip().lower()
    mapped = _TYPE_MAP.get(text)
    if mapped is None:
        raise ProbeUnavailable(f"unsupported broker order type: {raw!r}")
    return mapped


def _coerce_status(raw: object) -> BrokerOrderStatus:
    text = str(raw or "").strip().lower()
    mapped = _STATUS_MAP.get(text)
    if mapped is None:
        raise ProbeUnavailable(f"unsupported broker order status: {raw!r}")
    return mapped


def _build_price_spec(
    order_type: BrokerOrderType,
    raw: dict[str, object],
) -> OrderPriceSpec:
    stop_price = _optional_trading_decimal(raw.get("stop_price"), "stop_price")
    limit_price = _optional_trading_decimal(raw.get("limit_price"), "limit_price")
    if order_type == "stop" and stop_price is not None:
        return StopOrderPrice(stop_price=stop_price)
    if order_type == "limit" and limit_price is not None:
        return LimitOrderPrice(limit_price=limit_price)
    if order_type == "stop_limit" and stop_price is not None and limit_price is not None:
        return StopLimitOrderPrice(stop_price=stop_price, limit_price=limit_price)
    if order_type == "trailing_stop":
        return TrailingStopOrderPrice(
            hwm=_optional_trading_decimal(raw.get("hwm"), "hwm"),
            trail_price=_optional_trading_decimal(raw.get("trail_price"), "trail_price"),
            trail_percent=_optional_trading_decimal(raw.get("trail_percent"), "trail_percent"),
        )
    return NoOrderPrice()


def _parse_open_order(
    raw: dict[str, object],
    parent_venue_order_id: str,
) -> BrokerOpenOrderView:
    venue_id = str(raw.get("id") or "")
    side = _coerce_side(raw.get("side"))
    order_type = _coerce_order_type(raw.get("type") or raw.get("order_type"))
    status = _coerce_status(raw.get("status"))
    qty = _optional_trading_decimal(raw.get("qty"), "qty")
    if qty is None:
        qty = Decimal(0)
    if qty < Decimal(0):
        raise ProbeUnavailable(f"negative order qty={qty}")
    filled_qty = _optional_trading_decimal(raw.get("filled_qty"), "filled_qty")
    if filled_qty is None:
        filled_qty = Decimal(0)
    if filled_qty < Decimal(0):
        raise ProbeUnavailable(f"negative order filled_qty={filled_qty}")
    remaining = max(Decimal(0), qty - filled_qty)
    return BrokerOpenOrderView(
        venue_order_id=venue_id,
        side=side,
        order_type=order_type,
        time_in_force=str(raw.get("time_in_force") or "").lower(),
        status=status,
        remaining_qty=remaining,
        parent_venue_order_id=parent_venue_order_id,
        client_order_id=str(raw.get("client_order_id") or ""),
        price_spec=_build_price_spec(order_type, raw),
    )


def _append_order_with_legs(
    views: list[BrokerOpenOrderView],
    item: dict[str, object],
) -> None:
    parent_id = str(item.get("id") or "")
    parent = _parse_open_order(item, "")
    if parent.status not in TERMINAL_BROKER_ORDER_STATUSES and parent.remaining_qty > Decimal(0):
        views.append(parent)
    legs = item.get("legs")
    if not isinstance(legs, list):
        return
    for leg in legs:
        if isinstance(leg, dict):
            child = _parse_open_order(leg, parent_id)
            if child.status not in TERMINAL_BROKER_ORDER_STATUSES and child.remaining_qty > Decimal(0):
                views.append(child)


def _flatten_open_orders(payload: object) -> tuple[BrokerOpenOrderView, ...]:
    if not isinstance(payload, list):
        raise ProbeUnavailable("unexpected Alpaca open orders payload type")
    if len(payload) >= _OPEN_ORDERS_PAGE_LIMIT:
        raise ProbeUnavailable(
            f"Alpaca open orders reached page limit={_OPEN_ORDERS_PAGE_LIMIT}; refusing truncated open-order view"
        )
    views: list[BrokerOpenOrderView] = []
    for item in payload:
        if isinstance(item, dict):
            _append_order_with_legs(views, item)
    return tuple(views)


class AlpacaRestPositionProbe(BrokerPositionProbe):
    """Independent Alpaca REST probe bypassing Go projector and Nautilus cache."""

    supports_concurrent_prefetch: bool = True

    def __init__(
        self,
        config: AlpacaProbeConfig,
        calendar: SessionCalendarView | None = None,
    ) -> None:
        self._config = config
        self._calendar = calendar
        self._account_cache = AccountSnapshotTtlCache()

    def probe_account(self) -> BrokerAccountSnapshot:
        """Query live Alpaca `/v2/account` with bounded deadline and 5s short-TTL dedup."""
        deadline_secs = max(0.5, float(self._config.timeout_secs))
        deadline = time.monotonic() + deadline_secs
        return self._account_cache.get_or_fetch(
            deadline,
            lambda dl: _submit_bulkhead(
                _TRADING_PROBE_POOL, _TRADING_PROBE_BULKHEAD, self._fetch_account_snapshot, dl, label="account"
            ),
        )

    def _fetch_account_snapshot(self, deadline: float) -> BrokerAccountSnapshot:
        url = f"{self._config.trading_base_url}/v2/account"
        return parse_account_snapshot(self._get_json(url, allow_404=False, deadline=deadline))

    def invalidate_account_cache(self) -> None:
        """Invalidate the 5s `/v2/account` snapshot cache."""
        self._account_cache.invalidate()

    def probe(self, key: PositionKey) -> BrokerProbeResult:
        """Query live Alpaca position, open nested orders, and quote via isolated bounded bulkheads."""
        if key.broker != BrokerId.ALPACA:
            raise ProbeUnavailable(f"Alpaca probe cannot query broker={key.broker.value}")
        sym = key.symbol.upper()
        deadline_secs = max(0.5, float(self._config.timeout_secs))
        deadline = time.monotonic() + deadline_secs
        pos_fut, ord_fut = _submit_trading_pair(
            deadline,
            (self._fetch_position, (sym, deadline)),
            (self._fetch_open_orders, (sym, deadline)),
        )
        qt_fut = self._try_submit_quote(sym, deadline)
        broker_qty, pos_price, open_orders = self._await_trading_futures(sym, pos_fut, ord_fut, deadline)
        quote_price = self._await_quote_future(sym, qt_fut, deadline)
        last_or_bid = quote_price if quote_price is not None else pos_price
        halt_state = (
            self._calendar.halt_state(sym)
            if self._calendar is not None
            else TradingHaltState.TRADING_NORMAL
        )
        return BrokerProbeResult(
            key=key,
            broker_qty=broker_qty,
            last_or_bid_price=last_or_bid,
            halt_state=halt_state,
            open_orders=open_orders,
            observed_at_ns=time.time_ns(),
        )

    def _try_submit_quote(self, sym: str, deadline: float) -> Future[object] | None:
        try:
            return _submit_bulkhead(_QUOTE_PROBE_POOL, _QUOTE_BULKHEAD, self._fetch_latest_quote_price, sym, deadline, label="quote")
        except ProbeUnavailable as exc:
            _log.warning("Alpaca quote bulkhead saturated for %s (trading probe preserved): %s", sym, exc)
            return None

    @staticmethod
    def _await_trading_futures(
        sym: str,
        pos_fut: Future[object],
        ord_fut: Future[object],
        deadline: float,
    ) -> tuple[Decimal, Decimal | None, tuple[BrokerOpenOrderView, ...]]:
        try:
            rem1 = max(_MIN_SOCKET_TIMEOUT_SECS, deadline - time.monotonic())
            broker_qty, pos_price = pos_fut.result(timeout=rem1)  # type: ignore[misc]
            rem2 = max(_MIN_SOCKET_TIMEOUT_SECS, deadline - time.monotonic())
            open_orders = ord_fut.result(timeout=rem2)
        except FuturesTimeoutError as exc:
            raise ProbeUnavailable(f"Alpaca trading probe exceeded deadline for {sym}") from exc
        return broker_qty, pos_price, open_orders  # type: ignore[return-value]

    @staticmethod
    def _await_quote_future(sym: str, qt_fut: Future[object] | None, deadline: float) -> Decimal | None:
        if qt_fut is None:
            return None
        rem = deadline - time.monotonic()
        if rem <= _MIN_SOCKET_TIMEOUT_SECS:
            return None
        try:
            return qt_fut.result(timeout=rem)  # type: ignore[return-value]
        except Exception as exc:
            _log.warning("Alpaca quote probe degraded for %s (trading probe preserved): %s", sym, exc)
            return None

    def _fetch_position(self, symbol: str, deadline: float | None = None) -> tuple[Decimal, Decimal | None]:
        eff_dl = deadline if deadline is not None else (time.monotonic() + max(0.5, float(self._config.timeout_secs)))
        url = f"{self._config.trading_base_url}/v2/positions/{url_quote(symbol, safe='')}"
        payload = self._get_json(url, allow_404=True, deadline=eff_dl)
        if payload is None:
            return Decimal(0), None
        if not isinstance(payload, dict):
            raise ProbeUnavailable(f"invalid position response for {symbol}")
        qty = _to_decimal(payload.get("qty"), "qty")
        if str(payload.get("side") or "").strip().lower() == "short" and qty > Decimal(0):
            qty = -qty
        cur_price = _optional_positive_price(payload.get("current_price"))
        return qty, cur_price

    def _fetch_open_orders(self, symbol: str, deadline: float | None = None) -> tuple[BrokerOpenOrderView, ...]:
        eff_dl = deadline if deadline is not None else (time.monotonic() + max(0.5, float(self._config.timeout_secs)))
        encoded_sym = url_quote(symbol, safe="")
        url = (
            f"{self._config.trading_base_url}/v2/orders"
            f"?status=open&symbols={encoded_sym}&nested=true&limit={_OPEN_ORDERS_PAGE_LIMIT}"
        )
        payload = self._get_json(url, allow_404=False, deadline=eff_dl)
        return _flatten_open_orders(payload)

    def _quote_is_fresh(self, quote_obj: dict[str, object]) -> bool:
        raw_t = quote_obj.get("t")
        if not isinstance(raw_t, str) or not raw_t.strip():
            return False
        try:
            ts_dt = datetime.fromisoformat(raw_t.strip().replace("Z", "+00:00"))
        except ValueError:
            return False
        if ts_dt.tzinfo is None:
            ts_dt = ts_dt.replace(tzinfo=UTC)
        q_ns = int(ts_dt.timestamp() * 1_000_000_000)
        if self._calendar is not None:
            inst = self._calendar.now_instant()
            now_ns = inst.now_ns
            max_age_ns = _RTH_QUOTE_MAX_AGE_NS if inst.is_rth_open else _OFF_HOURS_QUOTE_MAX_AGE_NS
        else:
            now_ns = time.time_ns()
            max_age_ns = _RTH_QUOTE_MAX_AGE_NS
        age_ns = now_ns - q_ns
        return -_FUTURE_QUOTE_SKEW_TOLERANCE_NS <= age_ns <= max_age_ns

    def _fetch_latest_trade_price(self, symbol: str, deadline: float | None = None) -> Decimal | None:
        eff_dl = deadline if deadline is not None else (time.monotonic() + max(0.5, float(self._config.timeout_secs)))
        if (eff_dl - time.monotonic()) < _MIN_TRADE_FALLBACK_BUDGET_SECS:
            return None
        encoded_sym = url_quote(symbol, safe="")
        suffix = f"?feed={url_quote(self._config.data_feed, safe='')}" if self._config.data_feed else ""
        url = f"{self._config.data_base_url}/v2/stocks/{encoded_sym}/trades/latest{suffix}"
        try:
            payload = self._get_json(url, allow_404=True, deadline=eff_dl)
        except ProbeUnavailable:
            return None
        if not isinstance(payload, dict):
            return None
        trade_obj = payload.get("trade")
        if not isinstance(trade_obj, dict) or not self._quote_is_fresh(trade_obj):
            return None
        return _optional_positive_price(trade_obj.get("p"))

    def _fetch_latest_quote_price(self, symbol: str, deadline: float | None = None) -> Decimal | None:
        eff_dl = deadline if deadline is not None else (time.monotonic() + max(0.5, float(self._config.timeout_secs)))
        encoded_sym = url_quote(symbol, safe="")
        suffix = f"?feed={url_quote(self._config.data_feed, safe='')}" if self._config.data_feed else ""
        url = f"{self._config.data_base_url}/v2/stocks/{encoded_sym}/quotes/latest{suffix}"
        try:
            payload = self._get_json(url, allow_404=True, deadline=eff_dl)
        except ProbeUnavailable as exc:
            _log.warning("Alpaca quote probe degraded for %s (trading probe preserved): %s", symbol, exc)
            return None
        if not isinstance(payload, dict):
            return None
        quote_obj = payload.get("quote")
        if not isinstance(quote_obj, dict) or not self._quote_is_fresh(quote_obj):
            return None
        bid = _optional_positive_price(quote_obj.get("bp"))
        if bid is not None:
            return bid
        ask = _optional_positive_price(quote_obj.get("ap"))
        if ask is not None:
            return ask
        return self._fetch_latest_trade_price(symbol, deadline=eff_dl)

    def _get_json(self, url: str, *, allow_404: bool, deadline: float | None = None) -> object | None:
        eff_dl = deadline if deadline is not None else (time.monotonic() + max(0.5, float(self._config.timeout_secs)))
        headers = {
            "APCA-API-KEY-ID": self._config.api_key,
            "APCA-API-SECRET-KEY": self._config.api_secret,
            "Accept": "application/json",
        }
        return _http_get_with_deadline(url, headers, eff_dl, allow_404=allow_404)


class BacktestCachePort(Protocol):
    """Minimal read-only cache contract consumed by `BacktestCachePositionProbe`."""

    def position_qty(self, key: PositionKey) -> Decimal:
        """Return signed net position quantity for `key`."""
        ...

    def open_orders(self, key: PositionKey) -> tuple[BrokerOpenOrderView, ...]:
        """Return active broker open orders for `key`."""
        ...

    def last_or_bid_price(self, key: PositionKey) -> Decimal | None:
        """Return latest bid or last trade price for `key`."""
        ...


class BacktestCachePositionProbe(BrokerPositionProbe):
    """`BrokerPositionProbe` implementation backed by a Nautilus backtest cache port."""

    def __init__(
        self,
        cache: BacktestCachePort,
        calendar: SessionCalendarView,
    ) -> None:
        self._cache = cache
        self._calendar = calendar

    def probe_account(self) -> BrokerAccountSnapshot | None:
        """Backtest probe performs zero network calls; return None to keep offline BP ledger."""
        return None

    def invalidate_account_cache(self) -> None:
        """Backtest probe has no account cache to invalidate."""

    def probe(self, key: PositionKey) -> BrokerProbeResult:
        """Snapshot backtest position, open orders, and price from cache."""
        instant = self._calendar.now_instant()
        halt_state = self._calendar.halt_state(key.symbol)
        return BrokerProbeResult(
            key=key,
            broker_qty=self._cache.position_qty(key),
            last_or_bid_price=self._cache.last_or_bid_price(key),
            halt_state=halt_state,
            open_orders=self._cache.open_orders(key),
            observed_at_ns=instant.now_ns,
        )
