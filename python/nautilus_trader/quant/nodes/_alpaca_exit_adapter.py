"""Alpaca REST `ExitBrokerAdapter`, NYSE calendar view, and control-intent broker adapter."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import Decimal
from urllib.error import HTTPError
from urllib.error import URLError
from urllib.parse import quote as url_quote
from urllib.request import Request
from urllib.request import urlopen
from zoneinfo import ZoneInfo

from quant_kernel.contracts import PositionKey

from nautilus_trader.quant.contracts.ports import BrokerOrderStatus
from nautilus_trader.quant.contracts.ports import OrderEventView
from nautilus_trader.quant.contracts.ports import ProbeUnavailable
from nautilus_trader.quant.contracts.ports import SessionCalendarView
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.ports import TradingHaltState
from nautilus_trader.quant.execution._exit_router_types import ExitBrokerAdapter
from nautilus_trader.quant.execution._exit_router_types import OrderCancelAck
from nautilus_trader.quant.execution._exit_router_types import OrderCancelStatus
from nautilus_trader.quant.execution._exit_router_types import OrderSubmitResult
from nautilus_trader.quant.execution._exit_router_types import OrderSubmitStatus
from nautilus_trader.quant.execution._exit_router_types import quantize_rule_612
from nautilus_trader.quant.execution.broker_probe import AlpacaProbeConfig
from nautilus_trader.quant.governance.control_intent_consumer import ControlIntentBrokerPort


_ET_ZONE = ZoneInfo("America/New_York")
_RTH_OPEN_ET = time(9, 30, 0)
_RTH_CLOSE_ET = time(16, 0, 0)
_STATUS_TO_PORT: dict[str, BrokerOrderStatus] = {
    "NEW": "new",
    "PARTIALLY_FILLED": "partially_filled",
    "FILLED": "filled",
    "DONE_FOR_DAY": "done_for_day",
    "CANCELED": "canceled",
    "EXPIRED": "expired",
    "REPLACED": "replaced",
    "PENDING_CANCEL": "pending_cancel",
    "PENDING_REPLACE": "pending_replace",
    "ACCEPTED": "accepted",
    "PENDING_NEW": "pending_new",
    "REJECTED": "rejected",
    "DENIED": "rejected",
}


def _easter_sunday(year: int) -> date:
    """Anonymous Gregorian (Meeus/Jones/Butcher) algorithm for Easter Sunday."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l_val = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l_val) // 451
    month = (h + l_val - 7 * m + 114) // 31
    day = ((h + l_val - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _observed_fixed_holiday(year: int, month: int, day: int) -> date:
    raw = date(year, month, day)
    if raw.weekday() == 5:
        return raw - timedelta(days=1)
    if raw.weekday() == 6:
        return raw + timedelta(days=1)
    return raw


def _nth_weekday(year: int, month: int, weekday: int, nth: int) -> date:
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + (nth - 1) * 7)


def _last_weekday(year: int, month: int, weekday: int) -> date:
    next_month = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    last = next_month - timedelta(days=1)
    offset = (last.weekday() - weekday) % 7
    return last - timedelta(days=offset)


def nyse_holidays_for_year(year: int) -> frozenset[date]:
    """Deterministic NYSE full-day holiday calendar (incl. Good Friday & observed dates)."""
    holidays = {
        _observed_fixed_holiday(year, 1, 1),
        _nth_weekday(year, 1, 0, 3),  # MLK Day
        _nth_weekday(year, 2, 0, 3),  # Presidents' Day
        _easter_sunday(year) - timedelta(days=2),  # Good Friday
        _last_weekday(year, 5, 0),  # Memorial Day
        _observed_fixed_holiday(year, 6, 19),  # Juneteenth
        _observed_fixed_holiday(year, 7, 4),  # Independence Day
        _nth_weekday(year, 9, 0, 1),  # Labor Day
        _nth_weekday(year, 11, 3, 4),  # Thanksgiving
        _observed_fixed_holiday(year, 12, 25),  # Christmas
    }
    if date(year + 1, 1, 1).weekday() == 5:
        holidays.add(date(year, 12, 31))
    return frozenset(holidays)


def nyse_early_closes_for_year(year: int) -> frozenset[date]:
    """Deterministic NYSE 13:00 ET early-close days (day after Thanksgiving, July 3, Dec 24)."""
    thanksgiving = _nth_weekday(year, 11, 3, 4)
    early = {thanksgiving + timedelta(days=1)}
    for month, day in ((7, 3), (12, 24)):
        cand = date(year, month, day)
        if cand.weekday() < 5 and cand not in nyse_holidays_for_year(year):
            early.add(cand)
    return frozenset(early)


def _parse_hhmm(raw: object, default: time) -> time:
    txt = str(raw or "").strip()
    if ":" not in txt:
        return default
    parts = txt.split(":")
    try:
        return time(int(parts[0]), int(parts[1]), int(parts[2]) if len(parts) > 2 else 0)
    except (TypeError, ValueError):
        return default


class NyseSessionCalendarView(SessionCalendarView):
    """NYSE holiday- & half-day-aware calendar backed by `:8012 calendar-service` + deterministic rules."""

    def __init__(
        self,
        halt_lookup: Callable[[str], TradingHaltState] | None = None,
        *,
        calendar_service_url: str | None = None,
        timeout_secs: float = 1.5,
    ) -> None:
        self._halt_lookup = halt_lookup
        raw_url = calendar_service_url if calendar_service_url is not None else os.environ.get("CALENDAR_SERVICE_URL", "")
        self._calendar_url = str(raw_url or "").strip().rstrip("/")
        self._timeout_secs = max(0.2, float(timeout_secs))
        self._session_cache: dict[date, tuple[bool, time, time]] = {}

    def _query_calendar_service(self, session_date: date) -> tuple[bool, time, time] | None:
        if not self._calendar_url:
            return None
        url = f"{self._calendar_url}/v1/calendar/session?market=US_EQUITY&date={session_date.isoformat()}"
        req = Request(url, headers={"Accept": "application/json"}, method="GET")
        try:
            with urlopen(req, timeout=self._timeout_secs) as resp:
                if resp.status != 200:
                    return None
                body = json.loads(resp.read().decode("utf-8"))
        except (HTTPError, URLError, TimeoutError, OSError, json.JSONDecodeError, UnicodeDecodeError):
            return None
        if not isinstance(body, dict) or "is_trading_day" not in body:
            return None
        is_open_day = bool(body.get("is_trading_day"))
        open_t = _parse_hhmm(body.get("open_time_et") or body.get("market_open"), _RTH_OPEN_ET)
        close_t = _parse_hhmm(body.get("close_time_et") or body.get("market_close"), _RTH_CLOSE_ET)
        return is_open_day, open_t, close_t

    def session_schedule(self, session_date: date) -> tuple[bool, time, time]:
        """Return `(is_trading_day, open_time_et, close_time_et)` for `session_date`."""
        cached = self._session_cache.get(session_date)
        if cached is not None:
            return cached
        remote = self._query_calendar_service(session_date)
        if remote is not None:
            self._session_cache[session_date] = remote
            return remote
        is_open = session_date.weekday() < 5 and session_date not in nyse_holidays_for_year(session_date.year)
        close_t = time(13, 0, 0) if (is_open and session_date in nyse_early_closes_for_year(session_date.year)) else _RTH_CLOSE_ET
        sched = (is_open, _RTH_OPEN_ET, close_t)
        self._session_cache[session_date] = sched
        return sched

    def is_trading_day(self, session_date: date) -> bool:
        """Return True iff `session_date` is an open NYSE trading session."""
        return self.session_schedule(session_date)[0]

    def next_trading_session(self, session_date: date) -> date:
        """Return the next open NYSE trading session strictly after `session_date`."""
        cand = session_date + timedelta(days=1)
        for _ in range(15):
            if self.is_trading_day(cand):
                return cand
            cand += timedelta(days=1)
        return cand

    def now_instant(self) -> SessionInstant:
        now_utc = datetime.now(UTC)
        now_et = now_utc.astimezone(_ET_ZONE)
        is_open_day, open_t, close_t = self.session_schedule(now_et.date())
        t_et = now_et.time()
        return SessionInstant(
            trading_session=now_et.date(),
            now_et=now_et,
            now_ns=int(now_utc.timestamp() * 1_000_000_000),
            is_rth_open=is_open_day and (open_t <= t_et < close_t),
        )

    def halt_state(self, symbol: str) -> TradingHaltState:
        if self._halt_lookup is not None:
            return self._halt_lookup(symbol.upper())
        return TradingHaltState.TRADING_NORMAL


def _parse_http_error(exc: HTTPError) -> tuple[int, dict[str, object]]:
    err_raw = exc.read().decode("utf-8", errors="ignore")
    try:
        parsed_err = json.loads(err_raw) if err_raw.strip() else {}
    except json.JSONDecodeError:
        return exc.code, {"message": err_raw}
    return exc.code, parsed_err if isinstance(parsed_err, dict) else {"message": err_raw}


def _extract_alpaca_error_fields(msg_or_body: object) -> tuple[str, int | None]:
    if isinstance(msg_or_body, dict):
        msg = str(msg_or_body.get("message") or "").lower()
        raw_code = msg_or_body.get("code")
        try:
            err_code = int(raw_code) if raw_code is not None and not isinstance(raw_code, bool) else None
        except (TypeError, ValueError):
            err_code = None
        return msg, err_code
    return str(msg_or_body or "").lower(), None


_CANCEL_TOO_LATE_TOKENS: tuple[str, ...] = (
    "too late", "cannot be cancel", "can not be cancel", "not cancelable", "unable to cancel",
)
_CANCEL_TERMINAL_TOKENS: tuple[str, ...] = (
    "not found", "already filled", "already canceled", "already cancelled",
    "already expired", "already replaced", "order is filled", "order is canceled",
    "order is cancelled", "status is filled", "status is canceled", "status is cancelled",
    "terminal state", "in a terminal",
)


def _classify_422_cancel_error(msg: str) -> OrderCancelStatus:
    if "pending_cancel" in msg or "pending cancel" in msg:
        return OrderCancelStatus.ACCEPTED
    if any(tok in msg for tok in _CANCEL_TOO_LATE_TOKENS):
        return OrderCancelStatus.TOO_LATE_TO_CANCEL
    if "pending" not in msg and any(tok in msg for tok in _CANCEL_TERMINAL_TOKENS):
        return OrderCancelStatus.ALREADY_TERMINAL
    return OrderCancelStatus.REJECTED


def _classify_cancel_error(code: int, msg_or_body: object) -> OrderCancelAck:
    msg, _ = _extract_alpaca_error_fields(msg_or_body)
    if code == 404:
        return OrderCancelAck(status=OrderCancelStatus.ALREADY_TERMINAL, detail=msg)
    if code == 422:
        return OrderCancelAck(status=_classify_422_cancel_error(msg), detail=msg or "HTTP_422")
    return OrderCancelAck(status=OrderCancelStatus.REJECTED, detail=msg or f"HTTP_{code}")


def _is_stop_above_market_error(code: int, msg: str, alpaca_code: int | None) -> bool:
    if "stop" not in msg and "base price" not in msg:
        return False
    if alpaca_code == 42210000 or code == 422:
        if any(tok in msg for tok in ("base price", "stop price", "above", "market", "trigger", "must be less", "must be lower")):
            return True
    return "stop" in msg and any(tok in msg for tok in ("above", "market", "trigger", "base price"))


def _classify_submit_rejection(code: int, msg_or_body: object) -> OrderSubmitResult:
    msg, alpaca_code = _extract_alpaca_error_fields(msg_or_body)
    if "insufficient" in msg or "available" in msg:
        st = OrderSubmitStatus.REJECTED_INSUFFICIENT_QTY
    elif "wash" in msg or "opposite" in msg:
        st = OrderSubmitStatus.REJECTED_WASH_TRADE
    elif _is_stop_above_market_error(code, msg, alpaca_code):
        st = OrderSubmitStatus.REJECTED_STOP_ABOVE_MARKET
    else:
        st = OrderSubmitStatus.REJECTED_OTHER
    return OrderSubmitResult(status=st, detail=msg or f"HTTP_{code}")


class AlpacaRestExitBrokerAdapter(ExitBrokerAdapter):
    """Direct Alpaca v2 REST `ExitBrokerAdapter` used by live `ExitRouter`."""

    def __init__(self, config: AlpacaProbeConfig) -> None:
        self._cfg = config

    def _headers(self) -> dict[str, str]:
        return {
            "APCA-API-KEY-ID": self._cfg.api_key,
            "APCA-API-SECRET-KEY": self._cfg.api_secret,
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

    def _request_json(
        self,
        method: str,
        path: str,
        payload: dict[str, object] | None = None,
    ) -> tuple[int, dict[str, object]]:
        if not self._cfg.api_key or not self._cfg.api_secret:
            return 401, {"message": "missing Alpaca API credentials"}
        url = f"{self._cfg.trading_base_url}{path}"
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = Request(url, data=body, headers=self._headers(), method=method)
        try:
            with urlopen(req, timeout=self._cfg.timeout_secs) as resp:
                raw = resp.read().decode("utf-8")
                parsed = json.loads(raw) if raw.strip() else {}
                return resp.status, parsed if isinstance(parsed, dict) else {}
        except HTTPError as exc:
            return _parse_http_error(exc)
        except (URLError, TimeoutError, OSError) as exc:
            return 503, {"message": str(exc)}

    def _lookup_venue_order_id(self, client_order_id: str) -> str:
        if not client_order_id:
            return ""
        status_q, body_q = self._request_json(
            "GET", f"/v2/orders:by_client_order_id?client_order_id={url_quote(client_order_id, safe='')}"
        )
        return str(body_q.get("id") or "") if status_q == 200 else ""

    def cancel_order(
        self,
        key: PositionKey,
        venue_order_id: str,
        client_order_id: str,
    ) -> OrderCancelAck:
        _ = key
        oid = venue_order_id.strip() or self._lookup_venue_order_id(client_order_id)
        if not oid:
            return OrderCancelAck(status=OrderCancelStatus.ALREADY_TERMINAL, detail="missing venue_order_id")
        code, body = self._request_json("DELETE", f"/v2/orders/{url_quote(oid, safe='')}")
        if code in (200, 204):
            return OrderCancelAck(status=OrderCancelStatus.ACCEPTED)
        return _classify_cancel_error(code, body)

    def _submit_sell(self, payload: dict[str, object]) -> OrderSubmitResult:
        code, body = self._request_json("POST", "/v2/orders", payload)
        if 200 <= code < 300:
            return OrderSubmitResult(
                status=OrderSubmitStatus.ACCEPTED,
                venue_order_id=str(body.get("id") or ""),
                client_order_id=str(body.get("client_order_id") or payload.get("client_order_id") or ""),
            )
        return _classify_submit_rejection(code, body)

    def submit_market_sell(self, key: PositionKey, qty: Decimal, client_order_id: str) -> OrderSubmitResult:
        return self._submit_sell(
            {
                "symbol": key.symbol.upper(),
                "qty": str(qty),
                "side": "sell",
                "type": "market",
                "time_in_force": "day",
                "client_order_id": client_order_id,
            }
        )

    def submit_moo_sell(self, key: PositionKey, qty: Decimal, client_order_id: str) -> OrderSubmitResult:
        return self._submit_sell(
            {
                "symbol": key.symbol.upper(),
                "qty": str(qty),
                "side": "sell",
                "type": "market",
                "time_in_force": "opg",
                "client_order_id": client_order_id,
            }
        )

    def submit_gtc_stop_sell(
        self,
        key: PositionKey,
        qty: Decimal,
        stop_price: Decimal,
        client_order_id: str,
    ) -> OrderSubmitResult:
        return self._submit_sell(
            {
                "symbol": key.symbol.upper(),
                "qty": str(qty),
                "side": "sell",
                "type": "stop",
                "time_in_force": "gtc",
                "stop_price": str(quantize_rule_612(stop_price)),
                "client_order_id": client_order_id,
            }
        )

    def query_order_by_client_id(self, key: PositionKey, client_order_id: str) -> OrderEventView | None:
        code, body = self._request_json(
            "GET", f"/v2/orders:by_client_order_id?client_order_id={url_quote(client_order_id, safe='')}"
        )
        if code == 404:
            return None
        if code != 200:
            raise ProbeUnavailable(
                f"Alpaca query_order_by_client_id({client_order_id}) failed with HTTP {code}"
            )
        raw_status = str(body.get("status") or "new").upper()
        status = _STATUS_TO_PORT.get(raw_status, "new")
        filled_qty = Decimal(str(body.get("filled_qty") or "0"))
        raw_avg = body.get("filled_avg_price")
        filled_avg_price = Decimal(str(raw_avg)) if raw_avg not in (None, "") else None
        return OrderEventView(
            position_key=key,
            client_order_id=client_order_id,
            status=status,
            filled_qty=filled_qty,
            observed_at_ns=int(datetime.now(UTC).timestamp() * 1_000_000_000),
            venue_order_id=str(body.get("id") or ""),
            filled_avg_price=filled_avg_price,
        )


class StrategyControlIntentBroker(ControlIntentBrokerPort):
    """Routes `CANCEL_REQUESTED` plan-item cancels to active strategies and telemetry actor."""

    def __init__(
        self,
        strategies_by_symbol: dict[str, object],
        cancel_callback: Callable[[str], None] | None,
    ) -> None:
        self._strategies = strategies_by_symbol
        self._cancel_callback = cancel_callback

    def cancel_plan_item_orders(self, plan_item_id: str, symbol: str) -> None:
        _ = plan_item_id
        sym = symbol.strip().upper()
        if not sym:
            return
        if (strat := self._strategies.get(sym)) is not None:
            dispatcher = getattr(strat, "_entry_dispatcher", None)
            if dispatcher is not None and hasattr(strat, "instrument_id"):
                dispatcher.cancel_open_entries(strat.instrument_id)
        if self._cancel_callback is not None:
            self._cancel_callback(sym)
