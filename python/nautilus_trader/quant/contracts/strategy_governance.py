"""Strategy governance seam contracts and dual fail-closed adapters (`W2-04`)."""

from __future__ import annotations

import logging
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from decimal import InvalidOperation
from enum import Enum
from typing import TYPE_CHECKING
from typing import Protocol
from typing import runtime_checkable


if TYPE_CHECKING:
    from uuid import UUID


_logger = logging.getLogger(__name__)


def _normalize_symbol(symbol: str) -> str:
    return str(symbol or "").split(".", 1)[0].strip().upper()


def _require_non_empty_text(value: str, field_name: str) -> str:
    cleaned = str(value or "").strip()
    if not cleaned:
        raise ValueError(f"{field_name} must be a non-empty string")
    return cleaned


def _require_decimal(value: Decimal, field_name: str, *, strictly_positive: bool = False) -> Decimal:
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"{field_name} must be a valid Decimal: {value!r}") from exc
    if not dec.is_finite():
        raise ValueError(f"{field_name} must be finite: {value!r}")
    if strictly_positive and dec <= Decimal(0):
        raise ValueError(f"{field_name} must be > 0: {dec}")
    if not strictly_positive and dec < Decimal(0):
        raise ValueError(f"{field_name} must be >= 0: {dec}")
    return dec


@dataclass(frozen=True, slots=True)
class FreezeLatchRequest:
    """Immutable command monotonically latching `ENTRY_FREEZE`."""

    reason: str
    updated_by: str = "nautilus:plan_gate"
    alert_event_type: str = "PLAN_GATE_ENTRY_FREEZE"

    def __post_init__(self) -> None:
        """Validate non-empty reason and normalize metadata strings."""
        object.__setattr__(self, "reason", _require_non_empty_text(self.reason, "FreezeLatchRequest.reason"))
        object.__setattr__(self, "updated_by", str(self.updated_by or "nautilus:plan_gate").strip() or "nautilus:plan_gate")
        object.__setattr__(self, "alert_event_type", str(self.alert_event_type or "PLAN_GATE_ENTRY_FREEZE").strip() or "PLAN_GATE_ENTRY_FREEZE")


def _invoke_cache_flag_writer(
    writer: Callable[[str, bytes], None] | None,
    sym: str,
    payload: bytes,
    freeze_fn: Callable[[FreezeLatchRequest], None],
) -> None:
    if writer is None:
        return
    try:
        writer(sym, payload)
    except Exception as exc:
        _logger.error("Failed persisting safe-exit cache flag for %s: %s", sym, exc)
        freeze_fn(
            FreezeLatchRequest(
                reason=f"SAFE_EXIT_CACHE_SYNC_FAILED:{sym}:{exc}",
                updated_by=f"nautilus:strategy:{sym}",
                alert_event_type="SAFE_EXIT_SYNC_FAILED",
            )
        )


def _is_cancel_suppressed(oco_mon: object, sym: str, reason: str) -> bool:
    reason_up = reason.upper()
    if "CANCELED" not in reason_up:
        return False
    safe_exit_fn = getattr(oco_mon, "is_safe_exit_active", None)
    if callable(safe_exit_fn) and safe_exit_fn(sym) and not any(tag in reason_up for tag in ("REJECTED", "DENIED", "EXPIRED")):
        return True
    cov_fn = getattr(oco_mon, "get_coverage", None)
    cov = cov_fn(sym) if callable(cov_fn) else None
    return cov is not None and str(getattr(cov, "status", "")).upper() == "REPLACING"


class OcoStopLegStatus(str, Enum):
    """OCO 保护性止损腿状态枚举（取代裸字符串与 bool 状态）。"""

    REPLACING = "REPLACING"
    ACTIVE = "ACTIVE"


class PersistenceMode(str, Enum):
    """控制状态机结果是否异步持久化至 PostgreSQL（跨 W2-04/W2-06 共享，取代 persist: bool）。"""

    PERSIST = "PERSIST"
    MEMORY_ONLY = "MEMORY_ONLY"


class ReentryLifecyclePolicy(str, Enum):
    """平仓归零后的计划重入生命周期策略（彻底解耦 PostgresPlanGateBackend._allow_multi_cycle_reentry）。"""

    SINGLE_CYCLE_LOCKED = "SINGLE_CYCLE_LOCKED"
    MULTI_CYCLE_REANCHOR = "MULTI_CYCLE_REANCHOR"


class PositionLifecycleKind(str, Enum):
    """持仓生命周期回调类型枚举。"""

    OPENED = "OPENED"
    CHANGED = "CHANGED"
    CLOSED = "CLOSED"


_POSITION_EVENT_HANDLERS: Mapping[PositionLifecycleKind, str] = {
    PositionLifecycleKind.OPENED: "on_position_opened",
    PositionLifecycleKind.CHANGED: "on_position_changed",
    PositionLifecycleKind.CLOSED: "on_position_closed",
}


@dataclass(frozen=True, slots=True)
class StopReplacementNotice:
    """止损腿替换通知值对象（收敛 6 参数为单一对象）。"""

    symbol: str
    old_cid: str
    new_cid: str
    covered_qty: Decimal
    stop_price: Decimal
    status: OcoStopLegStatus = OcoStopLegStatus.ACTIVE

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", _require_non_empty_text(_normalize_symbol(self.symbol), "StopReplacementNotice.symbol"))
        object.__setattr__(self, "old_cid", str(self.old_cid or "").strip())
        object.__setattr__(self, "new_cid", str(self.new_cid or "").strip())
        object.__setattr__(self, "covered_qty", _require_decimal(self.covered_qty, "StopReplacementNotice.covered_qty"))
        object.__setattr__(self, "stop_price", _require_decimal(self.stop_price, "StopReplacementNotice.stop_price"))
        object.__setattr__(self, "status", OcoStopLegStatus(self.status))


@dataclass(frozen=True, slots=True)
class OcoRegistrationRequest:
    """跨 `W2-04`（`StrategyGovernancePort`）与 `W2-06`（`ProtectiveOcoMonitor`）统一的强类型 OCO 登记请求。"""

    symbol: str
    covered_qty: Decimal
    stop_price: Decimal
    take_profit_price: Decimal | None = None
    broker_order_id: str = ""
    item_id: UUID | None = None
    status: str = "ACTIVE"
    persistence: PersistenceMode = PersistenceMode.PERSIST

    def __post_init__(self) -> None:
        object.__setattr__(self, "symbol", _require_non_empty_text(_normalize_symbol(self.symbol), "OcoRegistrationRequest.symbol"))
        object.__setattr__(self, "covered_qty", _require_decimal(self.covered_qty, "OcoRegistrationRequest.covered_qty"))
        object.__setattr__(self, "stop_price", _require_decimal(self.stop_price, "OcoRegistrationRequest.stop_price"))
        if self.take_profit_price is not None:
            object.__setattr__(self, "take_profit_price", _require_decimal(self.take_profit_price, "OcoRegistrationRequest.take_profit_price"))
        object.__setattr__(self, "broker_order_id", str(self.broker_order_id or "").strip())
        object.__setattr__(self, "status", str(self.status or "ACTIVE").strip().upper() or "ACTIVE")
        object.__setattr__(self, "persistence", PersistenceMode(self.persistence))


@dataclass(frozen=True, slots=True)
class StopTcaRecordRequest:
    """止损单决策与到达 TCA 登记请求（零裸字典）。"""

    client_order_id: str
    instrument_id: str
    qty: Decimal
    stop_price: Decimal | None
    plan_id: str | None = None
    plan_item_id: str | None = None
    archetype_id: str = ""
    signal_ts_ns: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "client_order_id", _require_non_empty_text(self.client_order_id, "StopTcaRecordRequest.client_order_id"))
        object.__setattr__(self, "instrument_id", _require_non_empty_text(self.instrument_id, "StopTcaRecordRequest.instrument_id"))
        object.__setattr__(self, "qty", _require_decimal(self.qty, "StopTcaRecordRequest.qty"))
        if self.stop_price is not None:
            object.__setattr__(self, "stop_price", _require_decimal(self.stop_price, "StopTcaRecordRequest.stop_price"))
        object.__setattr__(self, "plan_id", str(self.plan_id or "").strip() or None)
        object.__setattr__(self, "plan_item_id", str(self.plan_item_id or "").strip() or None)
        object.__setattr__(self, "archetype_id", str(self.archetype_id or "").strip())
        if isinstance(self.signal_ts_ns, bool) or int(self.signal_ts_ns) < 0:
            raise ValueError(f"StopTcaRecordRequest.signal_ts_ns must be >= 0: {self.signal_ts_ns!r}")
        object.__setattr__(self, "signal_ts_ns", int(self.signal_ts_ns))


@runtime_checkable
class StrategyGovernancePort(Protocol):
    """策略层与 TelemetryActor / OCO / PlanGate 交互的唯一窄端口（零私有穿透、零后端重入开关耦合）。"""

    def begin_safe_exit(self, symbol: str) -> None: ...
    def end_safe_exit(self, symbol: str) -> None: ...
    def notify_stop_leg_replaced(self, notice: StopReplacementNotice) -> None: ...
    def register_protective_oco(self, request: OcoRegistrationRequest) -> None: ...
    def invalidate_protective_oco(self, symbol: str, broker_order_id: str | None = None, *, reason: str) -> None: ...
    def update_stop_price(self, symbol: str, stop_price: Decimal) -> None: ...
    def latch_entry_freeze(self, request: FreezeLatchRequest) -> None: ...
    def lookup_plan_ids(self, symbol: str) -> tuple[str | None, str | None]: ...
    def cancel_symbol_entries(self, symbol: str) -> None: ...
    def record_stop_tca(self, request: StopTcaRecordRequest) -> None: ...
    def update_stop_tca_trigger(self, client_order_id: str, stop_price: Decimal) -> None: ...
    def forward_position_event(self, kind: PositionLifecycleKind, event: object) -> None: ...


class TelemetryActorGovernanceAdapter(StrategyGovernancePort):
    """Fail-Closed governance adapter delegating exclusively through public `PostgresTelemetryActor` seams."""

    def __init__(self, actor: object, *, cache_flag_writer: Callable[[str, bytes], None] | None = None) -> None:
        self._actor = actor
        self._cache_flag_writer = cache_flag_writer

    @property
    def oco_monitor(self) -> object | None:
        """Expose public `oco_monitor` seam when attached."""
        return getattr(self._actor, "oco_monitor", None)

    def _latch_freeze(self, reason: str, sym: str, alert_event_type: str) -> None:
        self.latch_entry_freeze(FreezeLatchRequest(reason=reason, updated_by=f"nautilus:strategy:{sym}", alert_event_type=alert_event_type))

    def _sync_safe_exit(self, symbol: str, method_name: str, payload: bytes) -> None:
        norm_sym = _normalize_symbol(symbol)
        if not norm_sym:
            return
        fn = getattr(self._actor, method_name, None)
        if callable(fn):
            try:
                fn(norm_sym)
            except Exception as exc:
                _logger.error("Failed %s for %s: %s", method_name, norm_sym, exc)
                self._latch_freeze(f"SAFE_EXIT_ACTOR_SYNC_FAILED:{norm_sym}:{exc}", norm_sym, "SAFE_EXIT_SYNC_FAILED")
        _invoke_cache_flag_writer(self._cache_flag_writer, norm_sym, payload, self.latch_entry_freeze)

    def begin_safe_exit(self, symbol: str) -> None:
        """Mark `symbol` as entering Two-Phase Safe Exit and mirror local cache flag."""
        self._sync_safe_exit(symbol, "begin_safe_exit", b"1")

    def end_safe_exit(self, symbol: str) -> None:
        """Clear Two-Phase Safe Exit window for `symbol` and mirror local cache flag."""
        self._sync_safe_exit(symbol, "end_safe_exit", b"0")

    def notify_stop_leg_replaced(self, notice: StopReplacementNotice) -> None:
        """Notify actor/OCO that a protective stop leg is replacing or active."""
        sym, old_cid, new_cid = notice.symbol, notice.old_cid, notice.new_cid
        mark_fn = getattr(self._actor, "mark_stop_leg_replaced", None)
        try:
            if callable(mark_fn):
                mark_fn(sym, old_cid, new_cid, new_covered_qty=notice.covered_qty, stop_price=notice.stop_price, status=notice.status.value)
            elif notice.covered_qty > Decimal(0) and notice.stop_price > Decimal(0):
                self.register_protective_oco(OcoRegistrationRequest(symbol=sym, covered_qty=notice.covered_qty, stop_price=notice.stop_price, broker_order_id=new_cid or old_cid, status=notice.status.value))
        except Exception as exc:
            _logger.error("Failed syncing stop leg replacement %s->%s for %s: %s", old_cid, new_cid, sym, exc)
            self._latch_freeze(f"STOP_LEG_SYNC_FAILED:{sym}:{new_cid or old_cid}:{exc}", sym, "STOP_LEG_SYNC_FAILED")

    def register_protective_oco(self, request: OcoRegistrationRequest) -> None:
        """Register protective OCO coverage fail-closed via public `oco_monitor`."""
        oco_mon = self.oco_monitor
        reg_fn = getattr(oco_mon, "register_protective_order", None) if oco_mon is not None else None
        if not callable(reg_fn):
            self._latch_freeze(f"OCO_MONITOR_UNAVAILABLE_REGISTER:{request.symbol}", request.symbol, "OCO_SYNC_FAILED")
            return
        try:
            reg_fn(
                symbol=request.symbol,
                covered_qty=request.covered_qty,
                stop_price=request.stop_price,
                take_profit_price=request.take_profit_price,
                broker_order_id=request.broker_order_id,
                item_id=request.item_id,
                status=request.status,
                persist=(request.persistence is PersistenceMode.PERSIST),
            )
        except Exception as exc:
            _logger.error("Failed registering protective OCO for %s: %s", request.symbol, exc)
            self._latch_freeze(f"OCO_REGISTER_FAILED:{request.symbol}:{exc}", request.symbol, "OCO_SYNC_FAILED")

    def _verify_oco_if_unfrozen(self, oco_mon: object, sym: str, res: object, reason: str) -> None:
        if (res is not None and getattr(res, "triggered_entry_freeze", False)) or _is_cancel_suppressed(oco_mon, sym, reason):
            return
        qty_fn = getattr(oco_mon, "get_position_qty", None)
        ver_fn = getattr(oco_mon, "verify_position_coverage", None)
        if callable(qty_fn) and callable(ver_fn):
            pos_qty = qty_fn(sym)
            if pos_qty > Decimal(0):
                ver_fn(symbol=sym, pos_qty=pos_qty, override_reason=reason)

    def invalidate_protective_oco(self, symbol: str, broker_order_id: str | None = None, *, reason: str) -> None:
        """Invalidate protective OCO and verify remaining position coverage fail-closed."""
        sym = _normalize_symbol(symbol)
        clean_reason = _require_non_empty_text(reason, "reason")
        oco_mon = self.oco_monitor
        inv_fn = getattr(oco_mon, "invalidate_protective_order", None) if oco_mon is not None else None
        if not sym or not callable(inv_fn):
            if sym:
                self._latch_freeze(f"OCO_INVALIDATE_UNAVAILABLE:{sym}:{clean_reason}", sym, "EMERGENCY_OCO_INVALIDATE_FAILED")
            return
        try:
            res = inv_fn(symbol=sym, broker_order_id=broker_order_id or None, reason=clean_reason)
            self._verify_oco_if_unfrozen(oco_mon, sym, res, clean_reason)
        except Exception as exc:
            _logger.error("Emergency OCO invalidation failed for %s (%s): %s", sym, broker_order_id, exc)
            self._latch_freeze(f"EMERGENCY_OCO_INVALIDATE_FAILED:{sym}:{broker_order_id or ''}:{exc}", sym, "EMERGENCY_OCO_INVALIDATE_FAILED")

    def update_stop_price(self, symbol: str, stop_price: Decimal) -> None:
        """Synchronize latest protective stop price onto `oco_monitor`."""
        sym = _normalize_symbol(symbol)
        if not sym or stop_price <= Decimal(0):
            return
        oco_mon = self.oco_monitor
        upd_fn = getattr(oco_mon, "update_stop_price", None) if oco_mon is not None else None
        if callable(upd_fn):
            try:
                upd_fn(sym, stop_price)
            except Exception as exc:
                _logger.warning("OCO stop price sync failed for %s: %s", sym, exc)

    def latch_entry_freeze(self, request: FreezeLatchRequest) -> None:
        """Monotonically latch `ENTRY_FREEZE` through `actor.plan_gate_backend`."""
        _logger.critical(request.reason)
        backend = getattr(self._actor, "plan_gate_backend", None)
        if backend is not None and callable(getattr(backend, "latch_entry_freeze", None)):
            backend.latch_entry_freeze(request)

    def lookup_plan_ids(self, symbol: str) -> tuple[str | None, str | None]:
        """Resolve `(plan_id, item_id)` from `actor.plan_gate_backend.get_plan_item`."""
        sym = _normalize_symbol(symbol)
        backend = getattr(self._actor, "plan_gate_backend", None) if sym else None
        get_fn = getattr(backend, "get_plan_item", None) if backend is not None else None
        item = get_fn(sym) if callable(get_fn) else None
        if item is None:
            return (None, None)
        p_id = str(getattr(item, "plan_id", "") or "").strip() or None
        i_id = str(getattr(item, "item_id", "") or "").strip() or None
        return (p_id, i_id)

    def cancel_symbol_entries(self, symbol: str) -> None:
        """Invoke public `actor.cancel_symbol_entries(symbol)` callback when attached."""
        sym = _normalize_symbol(symbol)
        cancel_fn = getattr(self._actor, "cancel_symbol_entries", None) if sym else None
        if callable(cancel_fn):
            cancel_fn(sym)

    def record_stop_tca(self, request: StopTcaRecordRequest) -> None:
        """Best-effort record protective stop decision + arrival TCA context via public actor seam."""
        rec_fn = getattr(self._actor, "record_stop_tca", None)
        if not callable(rec_fn):
            return
        try:
            rec_fn(request)
        except Exception as exc:
            _logger.warning("Best-effort stop TCA recording failed for %s (%s): %s", request.instrument_id, request.client_order_id, exc)

    def update_stop_tca_trigger(self, client_order_id: str, stop_price: Decimal) -> None:
        """Best-effort update protective stop TCA trigger price via public actor/registry seam."""
        cid = str(client_order_id or "").strip()
        if not cid or stop_price <= Decimal(0):
            return
        upd_fn = getattr(self._actor, "update_stop_tca_trigger", None)
        tca_reg = getattr(self._actor, "tca_registry", None)
        try:
            if callable(upd_fn):
                upd_fn(cid, stop_price)
            elif tca_reg is not None and callable(getattr(tca_reg, "update_stop_trigger_price", None)):
                tca_reg.update_stop_trigger_price(cid, stop_price)
        except Exception as exc:
            _logger.warning("Best-effort stop TCA trigger update failed for %s: %s", cid, exc)

    def forward_position_event(self, kind: PositionLifecycleKind, event: object) -> None:
        """Forward Nautilus position lifecycle event to `PostgresTelemetryActor`."""
        if event is None:
            return
        handler = getattr(self._actor, _POSITION_EVENT_HANDLERS[kind], None)
        if callable(handler):
            handler(event)


class UnboundGovernanceAdapter(StrategyGovernancePort):
    """Fail-Closed standalone governance adapter when no `PostgresTelemetryActor` is bound."""

    def __init__(self, *, cache_flag_writer: Callable[[str, bytes], None] | None = None) -> None:
        self._cache_flag_writer = cache_flag_writer
        self._last_freeze_request: FreezeLatchRequest | None = None

    @property
    def last_freeze_request(self) -> FreezeLatchRequest | None:
        """Return latest freeze request recorded in unbound mode."""
        return self._last_freeze_request

    def begin_safe_exit(self, symbol: str) -> None:
        """Write local safe-exit begin cache flag when actor is unbound."""
        sym = _normalize_symbol(symbol)
        if sym:
            _invoke_cache_flag_writer(self._cache_flag_writer, sym, b"1", self.latch_entry_freeze)

    def end_safe_exit(self, symbol: str) -> None:
        """Write local safe-exit clear cache flag when actor is unbound."""
        sym = _normalize_symbol(symbol)
        if sym:
            _invoke_cache_flag_writer(self._cache_flag_writer, sym, b"0", self.latch_entry_freeze)

    def notify_stop_leg_replaced(self, notice: StopReplacementNotice) -> None:
        """Log stop leg replacement notice in unbound standalone mode."""
        _logger.debug("Unbound governance ignoring stop leg replacement %s->%s for %s", notice.old_cid, notice.new_cid, notice.symbol)

    def register_protective_oco(self, request: OcoRegistrationRequest) -> None:
        """Log OCO registration attempt in unbound standalone mode."""
        _logger.debug("Unbound governance skipping OCO registration for %s (%s)", request.symbol, request.broker_order_id)

    def invalidate_protective_oco(self, symbol: str, broker_order_id: str | None = None, *, reason: str) -> None:
        """Fail-closed latch local freeze signal on OCO invalidation even when unbound."""
        sym = _normalize_symbol(symbol)
        clean_reason = _require_non_empty_text(reason, "reason")
        if sym:
            self.latch_entry_freeze(FreezeLatchRequest(reason=f"UNBOUND_OCO_INVALIDATED:{sym}:{broker_order_id or ''}:{clean_reason}", updated_by=f"nautilus:strategy:{sym}", alert_event_type="UNBOUND_OCO_INVALIDATED"))

    def update_stop_price(self, symbol: str, stop_price: Decimal) -> None:
        """Log stop price update in unbound standalone mode."""
        sym = _normalize_symbol(symbol)
        _logger.debug("Unbound governance skipping OCO stop price %s for %s", stop_price, sym)

    def latch_entry_freeze(self, request: FreezeLatchRequest) -> None:
        """Record critical freeze latch locally when actor/backend are unbound."""
        _logger.critical("Unbound governance entry freeze latched: %s", request.reason)
        self._last_freeze_request = request

    def lookup_plan_ids(self, symbol: str) -> tuple[str | None, str | None]:
        """Return empty plan IDs when actor/backend are unbound."""
        _ = _normalize_symbol(symbol)
        return (None, None)

    def cancel_symbol_entries(self, symbol: str) -> None:
        """No-op external symbol entry cancel when unbound."""
        sym = _normalize_symbol(symbol)
        _logger.debug("Unbound governance skipping cancel_symbol_entries for %s", sym)

    def record_stop_tca(self, request: StopTcaRecordRequest) -> None:
        """Skip TCA recording when actor is unbound."""
        _logger.debug("Unbound governance skipping stop TCA record for %s", request.client_order_id)

    def update_stop_tca_trigger(self, client_order_id: str, stop_price: Decimal) -> None:
        """Skip TCA trigger update when actor is unbound."""
        cid = str(client_order_id or "").strip()
        _logger.debug("Unbound governance skipping TCA trigger update %s -> %s", cid, stop_price)

    def forward_position_event(self, kind: PositionLifecycleKind, event: object) -> None:
        """Skip telemetry position forwarding when actor is unbound."""
        if event is not None:
            _logger.debug("Unbound governance skipping position lifecycle %s", kind.value)


__all__ = [
    "FreezeLatchRequest",
    "OcoRegistrationRequest",
    "OcoStopLegStatus",
    "PersistenceMode",
    "PositionLifecycleKind",
    "ReentryLifecyclePolicy",
    "StopReplacementNotice",
    "StopTcaRecordRequest",
    "StrategyGovernancePort",
    "TelemetryActorGovernanceAdapter",
    "UnboundGovernanceAdapter",
]
