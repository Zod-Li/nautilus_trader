"""In-memory protective stop-loss / OCO coverage state machine and fail-closed invariant checker."""

from __future__ import annotations

import logging
import types
import weakref
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from decimal import InvalidOperation
from typing import Any
from uuid import UUID

from nautilus_trader.quant.contracts.execution_seams import OcoRegistrationRequest
from nautilus_trader.quant.contracts.execution_seams import PersistenceMode
from nautilus_trader.quant.governance.async_pg_worker import AsyncPgWorker
from nautilus_trader.quant.governance.protective_oco_store import MissingOcoBreachRecord
from nautilus_trader.quant.governance.protective_oco_store import OcoCheckResult
from nautilus_trader.quant.governance.protective_oco_store import ProtectiveOcoPgStore
from nautilus_trader.quant.governance.protective_oco_store import ProtectiveOcoStoreConfig
from nautilus_trader.quant.governance.protective_oco_store import ProtectiveOrderCoverage
from nautilus_trader.quant.governance.protective_oco_store import build_protective_oco_store
from nautilus_trader.quant.governance.protective_oco_store import pg_table_exists


logger = logging.getLogger(__name__)


def _to_decimal(val: Any, default: str = "0") -> Decimal:
    if val is None or val == "":
        return Decimal(default)
    try:
        dec = Decimal(str(val))
        return dec if dec.is_finite() else Decimal(default)
    except (InvalidOperation, ValueError, TypeError):
        return Decimal(default)


def _normalize_symbol(symbol: Any) -> str:
    raw = str(symbol or "").strip().upper()
    if "." in raw:
        raw = raw.split(".", 1)[0].strip()
    return raw


def _wrap_callback(cb: Callable[[str, str], None]) -> Any:
    return weakref.WeakMethod(cb) if isinstance(cb, types.MethodType) else cb


def _resolve_callback(entry: Any) -> Callable[[str, str], None] | None:
    return entry() if isinstance(entry, weakref.WeakMethod) else entry


def _is_active_coverage(cov: ProtectiveOrderCoverage | None) -> bool:
    return cov is not None and cov.status in ("ACTIVE", "REPLACING") and bool(str(cov.broker_order_id or "").strip())

def _is_cancel_suppressed_by_lifecycle(
    safe_exit_active: bool, existing: ProtectiveOrderCoverage | None,
    current_sym_cov: ProtectiveOrderCoverage | None, reason_upper: str,
) -> bool:
    if "CANCELED" not in reason_upper:
        return False
    if safe_exit_active and all(tok not in reason_upper for tok in ("REJECTED", "DENIED", "EXPIRED")):
        return True
    return (existing is not None and existing.status == "REPLACING") or (
        current_sym_cov is not None and current_sym_cov.status == "REPLACING"
    )


@dataclass(frozen=True, slots=True)
class OcoMonitorConfig:
    """Immutable configuration for `ProtectiveOcoMonitor`."""

    broker: str = "alpaca"
    market: str = "US_EQUITY"
    persistence: PersistenceMode = PersistenceMode.PERSIST

    def __post_init__(self) -> None:
        object.__setattr__(self, "broker", str(self.broker or "alpaca").strip().lower() or "alpaca")
        object.__setattr__(self, "market", str(self.market or "US_EQUITY").strip().upper() or "US_EQUITY")
        object.__setattr__(self, "persistence", PersistenceMode(self.persistence))


class ProtectiveOcoMonitor:
    """Monitors open positions for protective stop/OCO coverage and fails closed to `ENTRY_FREEZE`."""

    def __init__(
        self, config: OcoMonitorConfig, store: ProtectiveOcoPgStore | None = None,
        on_entry_freeze_callback: Callable[[str, str], None] | None = None,
        on_protective_event: Callable[[ProtectiveOrderCoverage, str], None] | None = None,
    ) -> None:
        self._config, self._store = config, store
        self._on_entry_freeze_callback: Any = _wrap_callback(on_entry_freeze_callback) if on_entry_freeze_callback is not None else None
        self._on_protective_event: Callable[[ProtectiveOrderCoverage, str], None] | None = on_protective_event
        self._entry_freeze_callbacks: list[Any] = []
        self._positions_qty: dict[str, Decimal] = {}
        self._unapplied_pos_reduction_by_symbol: dict[str, Decimal] = {}
        self._coverage_by_symbol: dict[str, ProtectiveOrderCoverage] = {}
        self._protective_orders_by_id: dict[str, ProtectiveOrderCoverage] = {}
        self._safe_exit_symbols: set[str] = set()
        if self._config.persistence is PersistenceMode.PERSIST and self._store is not None and self._store.dsn:
            self.refresh_coverage_from_db()

    @property
    def dsn(self) -> str:
        return self._store.dsn if self._store is not None else ""

    @property
    def broker(self) -> str:
        return self._config.broker

    @property
    def market(self) -> str:
        return self._config.market

    @property
    def persistence(self) -> PersistenceMode:
        return self._config.persistence

    @property
    def async_writer(self) -> AsyncPgWorker | None:
        return self._store.worker if self._store is not None else None

    def begin_safe_exit(self, symbol: str, reason: str = "TWO_PHASE_SAFE_EXIT") -> None:
        """Mark `symbol` as holding an authorized in-flight Two-Phase Safe Exit."""
        _ = reason
        if norm := _normalize_symbol(symbol):
            self._safe_exit_symbols.add(norm)

    def end_safe_exit(self, symbol: str) -> None:
        """Clear active Two-Phase Safe Exit state for `symbol`."""
        if norm := _normalize_symbol(symbol):
            self._safe_exit_symbols.discard(norm)

    def is_safe_exit_active(self, symbol: str) -> bool:
        """Return True when `symbol` is currently in Two-Phase Safe Exit."""
        norm = _normalize_symbol(symbol)
        return bool(norm and norm in self._safe_exit_symbols)

    def is_safe_exit_in_flight(self, symbol: str) -> bool:
        """Alias queried by `PlanGateBackend` during PG `sync_from_db()` checks."""
        return self.is_safe_exit_active(symbol)

    def add_entry_freeze_callback(self, callback: Callable[[str, str], None]) -> None:
        """Register an `ENTRY_FREEZE` listener deduplicated via weak method refs."""
        if callback is None:
            return
        primary = _resolve_callback(self._on_entry_freeze_callback)
        if callback is primary or callback == primary:
            return
        alive: list[Any] = []
        seen = False
        for entry in self._entry_freeze_callbacks:
            if (resolved := _resolve_callback(entry)) is None:
                continue
            alive.append(entry)
            if resolved is callback or resolved == callback:
                seen = True
        if not seen:
            alive.append(_wrap_callback(callback))
        self._entry_freeze_callbacks = alive

    def remove_entry_freeze_callback(self, callback: Callable[[str, str], None] | None) -> None:
        """Unregister a previously registered `ENTRY_FREEZE` callback."""
        if callback is None:
            return
        primary = _resolve_callback(self._on_entry_freeze_callback)
        if primary is callback or primary == callback:
            self._on_entry_freeze_callback = None
        kept: list[Any] = []
        for entry in self._entry_freeze_callbacks:
            resolved = _resolve_callback(entry)
            if resolved is not None and resolved is not callback and resolved != callback:
                kept.append(entry)
        self._entry_freeze_callbacks = kept

    def clear_callbacks(self) -> None:
        """Release all primary, secondary, and protective-event callbacks on teardown."""
        self._on_entry_freeze_callback = None
        self._on_protective_event = None
        self._entry_freeze_callbacks.clear()

    def set_protective_event_callback(self, callback: Callable[[ProtectiveOrderCoverage, str], None] | None) -> None:
        """Attach an optional observer notified on OCO coverage updates or missing alerts."""
        self._on_protective_event = callback

    def on_async_pg_batch_failure(self, exc: Exception) -> None:
        """Fail closed to `ENTRY_FREEZE` when the backing `AsyncPgWorker` batch write fails."""
        self._notify_entry_freeze("POSTGRES_TELEMETRY", f"TELEMETRY_DB_WRITE_FAILED: {exc}")

    def attach_store(self, store: ProtectiveOcoPgStore | None) -> None:
        """Attach a `ProtectiveOcoPgStore` and hydrate active OCO rows when persistence is enabled."""
        prev = self._store
        if prev is not None and prev is not store:
            prev.close()
        self._store = store
        if self._config.persistence is PersistenceMode.PERSIST and self._store is not None and self._store.dsn:
            try:
                self.refresh_coverage_from_db()
            except Exception:
                self._store = None
                raise

    def _notify_entry_freeze(self, symbol: str, reason: str) -> None:
        primary = _resolve_callback(self._on_entry_freeze_callback)
        if primary is not None:
            try:
                primary(symbol, reason)
            except Exception as exc:
                logger.error("Primary entry freeze callback failed: %s", exc)
        for entry in list(self._entry_freeze_callbacks):
            cb = _resolve_callback(entry)
            if cb is None or cb is primary or cb == primary:
                continue
            try:
                cb(symbol, reason)
            except Exception as exc:
                logger.error("Secondary entry freeze callback failed: %s", exc)

    def _emit_protective_event(self, coverage: ProtectiveOrderCoverage, event_type: str) -> None:
        if callable(cb := self._on_protective_event):
            try:
                cb(coverage, event_type)
            except Exception as exc:
                logger.warning("ProtectiveOcoMonitor event callback failed: %s", exc)

    def _persist_protective_order(self, coverage: ProtectiveOrderCoverage) -> None:
        self._emit_protective_event(coverage, "protective_order_updated")
        if self._config.persistence is PersistenceMode.PERSIST and self._store is not None:
            self._store.persist_coverage(coverage)

    def _trigger_missing_oco_fail_closed(
        self, coverage: ProtectiveOrderCoverage, pos_qty: Decimal, uncovered_qty: Decimal, reason: str
    ) -> None:
        self._emit_protective_event(coverage, "protective_order_missing")
        if self._config.persistence is not PersistenceMode.PERSIST or self._store is None:
            return
        dedup_key = f"oco_mismatch:{coverage.broker}:{coverage.symbol}:{pos_qty}:{coverage.covered_qty}"
        self._store.persist_missing_breach(
            MissingOcoBreachRecord(coverage=coverage, pos_qty=pos_qty, uncovered_qty=uncovered_qty, reason=reason, dedup_key=dedup_key)
        )

    def get_coverage(self, symbol: str) -> ProtectiveOrderCoverage | None:
        """Return in-memory protective OCO coverage snapshot for `symbol`."""
        return self._coverage_by_symbol.get(_normalize_symbol(symbol))

    def has_adequate_coverage(self, symbol: str, qty: Decimal) -> bool:
        """Return True when active protective coverage meets `qty` with a positive stop price."""
        cov = self.get_coverage(symbol)
        return cov is not None and _is_active_coverage(cov) and cov.covered_qty >= qty and cov.stop_price > Decimal(0)

    def get_position_qty(self, symbol: str) -> Decimal:
        """Return last recorded unsigned open position quantity for `symbol`."""
        return self._positions_qty.get(_normalize_symbol(symbol), Decimal(0))

    def sync_position_qty(self, symbol: str, new_qty: Decimal) -> None:
        """Set unsigned position quantity directly during non-fill cache synchronization."""
        if norm_sym := _normalize_symbol(symbol):
            self._positions_qty[norm_sym] = max(Decimal(0), _to_decimal(new_qty, "0"))

    def record_position_qty_sync(self, symbol: str, new_qty: Decimal) -> None:
        """Update tracked position quantity while recording unapplied reductions across fill orderings."""
        norm_sym = _normalize_symbol(symbol)
        if not norm_sym:
            return
        prev_qty = self._positions_qty.get(norm_sym, Decimal(0))
        qty_dec = max(Decimal(0), _to_decimal(new_qty, "0"))
        if qty_dec <= Decimal(0) or qty_dec > prev_qty:
            self._unapplied_pos_reduction_by_symbol[norm_sym] = Decimal(0)
        elif prev_qty > qty_dec:
            prev_unapplied = self._unapplied_pos_reduction_by_symbol.get(norm_sym, Decimal(0))
            self._unapplied_pos_reduction_by_symbol[norm_sym] = prev_unapplied + (prev_qty - qty_dec)
        self._positions_qty[norm_sym] = qty_dec

    def apply_stop_fill_reduction(self, symbol: str, fill_qty: Decimal) -> Decimal:
        """Apply protective stop fill quantity against position exposure and return remaining qty."""
        norm_sym = _normalize_symbol(symbol)
        if not norm_sym:
            return Decimal(0)
        fill_dec = max(Decimal(0), _to_decimal(fill_qty, "0"))
        cur_pos_qty = self._positions_qty.get(norm_sym, Decimal(0))
        unapplied = self._unapplied_pos_reduction_by_symbol.get(norm_sym, Decimal(0))
        already_reduced = min(fill_dec, unapplied)
        if already_reduced > Decimal(0):
            self._unapplied_pos_reduction_by_symbol[norm_sym] = unapplied - already_reduced
        new_pos_qty = max(Decimal(0), cur_pos_qty - max(Decimal(0), fill_dec - already_reduced))
        self._positions_qty[norm_sym] = new_pos_qty
        return new_pos_qty

    def apply_exit_fill_reduction(self, symbol: str, fill_qty: Decimal) -> None:
        """Consume matching unapplied position reductions when an explicit exit order fills."""
        norm_sym = _normalize_symbol(symbol)
        if not norm_sym:
            return
        fill_dec = max(Decimal(0), _to_decimal(fill_qty, "0"))
        unapplied = self._unapplied_pos_reduction_by_symbol.get(norm_sym, Decimal(0))
        if unapplied > Decimal(0):
            self._unapplied_pos_reduction_by_symbol[norm_sym] = max(Decimal(0), unapplied - fill_dec)

    def refresh_coverage_from_db(self, symbol: str | None = None) -> None:
        """Reload all active rows or one `symbol` from `ProtectiveOcoPgStore`."""
        if symbol:
            self.refresh_symbol_coverage_from_db(symbol)
            return
        if self._config.persistence is not PersistenceMode.PERSIST or self._store is None:
            return
        by_sym, by_id = self._store.hydrate_all()
        self._coverage_by_symbol.update(by_sym)
        self._protective_orders_by_id.update(by_id)

    sync_from_db = refresh_coverage_from_db

    def refresh_symbol_coverage_from_db(self, symbol: str) -> ProtectiveOrderCoverage | None:
        """Reload the latest `protective_orders` row for `symbol` into memory."""
        if self._config.persistence is not PersistenceMode.PERSIST or self._store is None:
            return None
        if (cov := self._store.refresh_symbol(symbol)) is None:
            return None
        self._coverage_by_symbol[cov.symbol] = cov
        if cov.broker_order_id:
            self._protective_orders_by_id[cov.broker_order_id] = cov
        return cov

    def register_protective_order(self, request: OcoRegistrationRequest) -> ProtectiveOrderCoverage:
        """Register or update active protective stop-loss / OCO coverage for `request.symbol`."""
        coverage = ProtectiveOrderCoverage(
            symbol=request.symbol,
            broker=self._config.broker,
            broker_order_id=request.broker_order_id,
            covered_qty=max(Decimal(0), abs(request.covered_qty)),
            stop_price=max(Decimal(0), request.stop_price),
            take_profit_price=request.take_profit_price,
            status=request.status,
            item_id=request.item_id,
        )
        prev_cov = self._coverage_by_symbol.get(request.symbol)
        if prev_cov is not None and prev_cov.broker_order_id and prev_cov.broker_order_id != coverage.broker_order_id:
            self._protective_orders_by_id.pop(prev_cov.broker_order_id, None)
        self._coverage_by_symbol[request.symbol] = coverage
        if coverage.broker_order_id:
            self._protective_orders_by_id[coverage.broker_order_id] = coverage
        if request.persistence is PersistenceMode.PERSIST:
            self._persist_protective_order(coverage)
        pos_qty = self._positions_qty.get(request.symbol, Decimal(0))
        if pos_qty > Decimal(0):
            self.verify_position_coverage(symbol=request.symbol, pos_qty=pos_qty, item_id=request.item_id)
        return coverage

    def update_stop_price(self, symbol: str, stop_price: Decimal) -> None:
        """Update stop price without overwriting `MISSING` or zero-coverage tombstones."""
        norm_sym = _normalize_symbol(symbol)
        if not norm_sym or stop_price <= Decimal(0):
            return
        cov = self._coverage_by_symbol.get(norm_sym)
        if cov is None or cov.status == "MISSING" or cov.covered_qty <= Decimal(0) or cov.stop_price == stop_price:
            return
        self.register_protective_order(OcoRegistrationRequest(
            symbol=norm_sym, covered_qty=cov.covered_qty, stop_price=stop_price,
            take_profit_price=cov.take_profit_price, broker_order_id=cov.broker_order_id,
            item_id=cov.item_id, status=cov.status, persistence=self._config.persistence,
        ))

    def close_coverage_on_flat(self, symbol: str, stop_price: Decimal, broker_order_id: str) -> None:
        """Close protective OCO coverage when a stop fill flattens exposure to zero."""
        norm_sym = _normalize_symbol(symbol)
        if not norm_sym:
            return
        cid_or_vid = str(broker_order_id or "").strip()
        closed_cov = ProtectiveOrderCoverage(
            symbol=norm_sym, broker=self._config.broker, broker_order_id=cid_or_vid,
            covered_qty=Decimal(0), stop_price=max(Decimal(0), _to_decimal(stop_price, "0")), status="CLOSED",
        )
        self._coverage_by_symbol[norm_sym] = closed_cov
        if cid_or_vid:
            self._protective_orders_by_id.pop(cid_or_vid, None)
        self._persist_protective_order(closed_cov)

    def reduce_coverage_qty(
        self, symbol: str, remaining_qty: Decimal, stop_price: Decimal, broker_order_id: str
    ) -> ProtectiveOrderCoverage | None:
        """Update remaining active multi-leg stop coverage without clobbering `take_profit_price` or `item_id`."""
        norm_sym = _normalize_symbol(symbol)
        if not norm_sym:
            return None
        existing = self._coverage_by_symbol.get(norm_sym)
        reduced_cov = ProtectiveOrderCoverage(
            symbol=norm_sym, broker=self._config.broker, broker_order_id=str(broker_order_id or ""),
            covered_qty=max(Decimal(0), _to_decimal(remaining_qty, "0")),
            stop_price=max(Decimal(0), _to_decimal(stop_price, "0")),
            take_profit_price=existing.take_profit_price if existing is not None else None,
            status="ACTIVE", item_id=existing.item_id if existing is not None else None,
        )
        self._coverage_by_symbol[norm_sym] = reduced_cov
        return reduced_cov

    def _build_lost_coverage(
        self, target_sym: str, broker_order_id: str | None, existing: ProtectiveOrderCoverage | None
    ) -> ProtectiveOrderCoverage:
        for oid in [oid for oid, cov in self._protective_orders_by_id.items() if cov.symbol == target_sym]:
            self._protective_orders_by_id.pop(oid, None)
        cid = str(broker_order_id or (existing.broker_order_id if existing is not None else ""))
        return ProtectiveOrderCoverage(
            symbol=target_sym, broker=self._config.broker, broker_order_id=cid, covered_qty=Decimal(0),
            stop_price=existing.stop_price if existing is not None else Decimal(0),
            take_profit_price=existing.take_profit_price if existing is not None else None,
            status="MISSING", item_id=existing.item_id if existing is not None else None,
        )

    def invalidate_protective_order(
        self, symbol: str | None = None, broker_order_id: str | None = None,
        *, reason: str = "Protective OCO order canceled/rejected/expired",
    ) -> OcoCheckResult | None:
        """Mark lost protective coverage (`MISSING`) and trigger fail-closed verification if exposed."""
        target_sym = _normalize_symbol(symbol) if symbol else ""
        existing = self._protective_orders_by_id.pop(broker_order_id, None) if broker_order_id else None
        target_sym = target_sym or (existing.symbol if existing is not None else "")
        if not target_sym:
            return None
        current_cov = self.get_coverage(target_sym)
        if _is_cancel_suppressed_by_lifecycle(self.is_safe_exit_active(target_sym), existing or current_cov, current_cov, reason.upper()):
            return None
        lost_cov = self._build_lost_coverage(target_sym, broker_order_id, existing or current_cov)
        self._coverage_by_symbol[target_sym] = lost_cov
        if (pos_qty := self._positions_qty.get(target_sym, Decimal(0))) > Decimal(0):
            return self.verify_position_coverage(symbol=target_sym, pos_qty=pos_qty, item_id=lost_cov.item_id, override_reason=reason)
        self._persist_protective_order(lost_cov)
        return None

    def _close_flat_coverage(self, norm_sym: str, coverage: ProtectiveOrderCoverage | None, item_id: UUID | None) -> OcoCheckResult:
        closed_cov = ProtectiveOrderCoverage(
            symbol=norm_sym, broker=self._config.broker, broker_order_id=coverage.broker_order_id if coverage else "",
            covered_qty=Decimal(0), stop_price=coverage.stop_price if coverage else Decimal(0),
            take_profit_price=coverage.take_profit_price if coverage else None, status="CLOSED",
            item_id=item_id or (coverage.item_id if coverage else None),
        )
        self._coverage_by_symbol[norm_sym] = closed_cov
        self._persist_protective_order(closed_cov)
        return OcoCheckResult(symbol=norm_sym, pos_qty=Decimal(0), covered_qty=Decimal(0), stop_price=closed_cov.stop_price, status="CLOSED", is_covered=True, triggered_entry_freeze=False)

    def _record_missing_breach(
        self, norm_sym: str, abs_pos_qty: Decimal, coverage: ProtectiveOrderCoverage | None,
        item_id: UUID | None, override_reason: str | None,
    ) -> OcoCheckResult:
        covered_qty = coverage.covered_qty if _is_active_coverage(coverage) and coverage is not None else Decimal(0)
        stop_price = coverage.stop_price if coverage is not None else Decimal(0)
        uncovered_qty = max(Decimal(0), abs_pos_qty - covered_qty)
        reason = override_reason or (
            f"RECONCILIATION_MISMATCH: naked/under-protected position for {norm_sym} "
            f"(pos_qty={abs_pos_qty}, covered_qty={covered_qty}, uncovered_qty={uncovered_qty}, stop_price={stop_price})"
        )
        missing_cov = ProtectiveOrderCoverage(
            symbol=norm_sym, broker=self._config.broker, broker_order_id=coverage.broker_order_id if coverage else "",
            covered_qty=covered_qty, stop_price=stop_price, take_profit_price=coverage.take_profit_price if coverage else None,
            status="MISSING", item_id=item_id or (coverage.item_id if coverage is not None else None),
        )
        self._coverage_by_symbol[norm_sym] = missing_cov
        self._trigger_missing_oco_fail_closed(missing_cov, abs_pos_qty, uncovered_qty, reason)
        self._notify_entry_freeze(norm_sym, reason)
        return OcoCheckResult(symbol=norm_sym, pos_qty=abs_pos_qty, covered_qty=covered_qty, stop_price=stop_price, status="MISSING", is_covered=False, triggered_entry_freeze=True, reason=reason)

    def verify_position_coverage(
        self, symbol: str, pos_qty: Decimal, item_id: UUID | None = None, override_reason: str | None = None,
    ) -> OcoCheckResult:
        """Verify active protective stop coverage for `symbol` and fail-close on any gap."""
        norm_sym, abs_pos_qty = _normalize_symbol(symbol), abs(_to_decimal(pos_qty, "0"))
        self.record_position_qty_sync(norm_sym, abs_pos_qty)
        self._positions_qty[norm_sym] = abs_pos_qty
        coverage = self.get_coverage(norm_sym)
        if abs_pos_qty == Decimal(0):
            return self._close_flat_coverage(norm_sym, coverage, item_id)
        if _is_active_coverage(coverage) and coverage is not None and coverage.covered_qty >= abs_pos_qty and coverage.stop_price > Decimal(0):
            self._persist_protective_order(coverage)
            return OcoCheckResult(symbol=norm_sym, pos_qty=abs_pos_qty, covered_qty=coverage.covered_qty, stop_price=coverage.stop_price, status=coverage.status, is_covered=True, triggered_entry_freeze=False)
        return self._record_missing_breach(norm_sym, abs_pos_qty, coverage, item_id, override_reason)

    def flush(self, timeout_secs: float = 5.0) -> None:
        """Flush buffered OCO persistence tasks in the backing `ProtectiveOcoPgStore`."""
        if self._store is not None:
            self._store.flush(timeout_secs=timeout_secs)

    def close(self) -> None:
        """Release callbacks and close the backing `ProtectiveOcoPgStore`."""
        self.clear_callbacks()
        if self._store is not None:
            self._store.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception as exc:
            logger.debug("OCO monitor cleanup in __del__ skipped: %s", exc)


def build_protective_oco_monitor(
    config: OcoMonitorConfig,
    store_config: ProtectiveOcoStoreConfig | None = None,
    on_entry_freeze_callback: Callable[[str, str], None] | None = None,
    on_protective_event: Callable[[ProtectiveOrderCoverage, str], None] | None = None,
) -> ProtectiveOcoMonitor:
    """Construct a `ProtectiveOcoMonitor` with fail-closed `AsyncPgWorker` batch-failure wiring."""
    monitor = ProtectiveOcoMonitor(
        config=config,
        store=None,
        on_entry_freeze_callback=on_entry_freeze_callback,
        on_protective_event=on_protective_event,
    )
    if config.persistence is PersistenceMode.PERSIST and store_config is not None:
        store = build_protective_oco_store(
            store_config,
            on_batch_failure=monitor.on_async_pg_batch_failure,
        )
        try:
            monitor.attach_store(store)
        except Exception:
            store.close()
            monitor.clear_callbacks()
            raise
    return monitor


__all__ = [
    "MissingOcoBreachRecord",
    "OcoCheckResult",
    "OcoMonitorConfig",
    "ProtectiveOcoMonitor",
    "ProtectiveOcoPgStore",
    "ProtectiveOcoStoreConfig",
    "ProtectiveOrderCoverage",
    "build_protective_oco_monitor",
    "build_protective_oco_store",
    "pg_table_exists",
]
