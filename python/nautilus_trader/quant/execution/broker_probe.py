"""Independent broker truth probes (`AlpacaRestPositionProbe`, `BacktestCachePositionProbe`)."""

from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Protocol
from urllib.error import HTTPError
from urllib.error import URLError
from urllib.parse import quote as url_quote
from urllib.parse import urlparse
from urllib.request import Request
from urllib.request import urlopen

from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import PositionKey

from nautilus_trader.quant.contracts.ports import TERMINAL_BROKER_ORDER_STATUSES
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
            timeout_secs=_DEFAULT_TIMEOUT_SECS,
            data_feed=data_feed,
        )


_log = logging.getLogger(__name__)
_OPEN_ORDERS_PAGE_LIMIT = 500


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

    def __init__(
        self,
        config: AlpacaProbeConfig,
        calendar: SessionCalendarView | None = None,
    ) -> None:
        self._config = config
        self._calendar = calendar

    def probe(self, key: PositionKey) -> BrokerProbeResult:
        """Query live Alpaca position, open nested orders, and latest quote."""
        if key.broker != BrokerId.ALPACA:
            raise ProbeUnavailable(f"Alpaca probe cannot query broker={key.broker.value}")
        sym = key.symbol.upper()
        broker_qty, pos_price = self._fetch_position(sym)
        open_orders = self._fetch_open_orders(sym)
        quote_price = self._fetch_latest_quote_price(sym)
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

    def _fetch_position(self, symbol: str) -> tuple[Decimal, Decimal | None]:
        url = f"{self._config.trading_base_url}/v2/positions/{url_quote(symbol, safe='')}"
        payload = self._get_json(url, allow_404=True)
        if payload is None:
            return Decimal(0), None
        if not isinstance(payload, dict):
            raise ProbeUnavailable(f"invalid position response for {symbol}")
        qty = _to_decimal(payload.get("qty"), "qty")
        if str(payload.get("side") or "").strip().lower() == "short" and qty > Decimal(0):
            qty = -qty
        cur_price = _optional_positive_price(payload.get("current_price"))
        return qty, cur_price

    def _fetch_open_orders(self, symbol: str) -> tuple[BrokerOpenOrderView, ...]:
        encoded_sym = url_quote(symbol, safe="")
        url = (
            f"{self._config.trading_base_url}/v2/orders"
            f"?status=open&symbols={encoded_sym}&nested=true&limit={_OPEN_ORDERS_PAGE_LIMIT}"
        )
        payload = self._get_json(url, allow_404=False)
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

    def _fetch_latest_quote_price(self, symbol: str) -> Decimal | None:
        encoded_sym = url_quote(symbol, safe="")
        suffix = f"?feed={url_quote(self._config.data_feed, safe='')}" if self._config.data_feed else ""
        url = f"{self._config.data_base_url}/v2/stocks/{encoded_sym}/quotes/latest{suffix}"
        try:
            payload = self._get_json(url, allow_404=True)
        except ProbeUnavailable as exc:
            _log.warning("Alpaca quote probe degraded for %s (trading probe preserved): %s", symbol, exc)
            return None
        if not isinstance(payload, dict):
            return None
        quote_obj = payload.get("quote")
        if not isinstance(quote_obj, dict) or not self._quote_is_fresh(quote_obj):
            return None
        return _optional_positive_price(quote_obj.get("bp"))

    def _get_json(self, url: str, *, allow_404: bool) -> object | None:
        headers = {
            "APCA-API-KEY-ID": self._config.api_key,
            "APCA-API-SECRET-KEY": self._config.api_secret,
            "Accept": "application/json",
        }
        req = Request(url, headers=headers, method="GET")
        try:
            with urlopen(req, timeout=self._config.timeout_secs) as resp:
                if resp.status >= 500:
                    raise ProbeUnavailable(f"Alpaca 5xx status={resp.status} for {url}")
                raw_bytes = resp.read()
        except HTTPError as exc:
            if allow_404 and exc.code == 404:
                return None
            raise ProbeUnavailable(f"Alpaca HTTP error code={exc.code} for {url}") from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise ProbeUnavailable(f"Alpaca request failed for {url}: {exc}") from exc
        try:
            return json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProbeUnavailable(f"invalid JSON from {url}: {exc}") from exc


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
