"""Bounded Alpaca `/v2/account` REST point-probe parsing and 5s short-TTL helper."""

from __future__ import annotations

import threading
import time
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FuturesTimeoutError
from decimal import Decimal
from decimal import InvalidOperation
from typing import TYPE_CHECKING
from typing import Literal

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
