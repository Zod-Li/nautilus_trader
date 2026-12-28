"""Order and position lifecycle event routing, position ledger tracking, and halt parsing."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.execution_seams import PositionLifecycleKind
from nautilus_trader.quant.contracts.execution_seams import ReentryLifecyclePolicy
from nautilus_trader.quant.contracts.execution_seams import StrategyGovernancePort
from nautilus_trader.quant.governance.bounded_collections import MAX_TRACKED_ORDER_HISTORY
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoSet
from nautilus_trader.quant.governance.order_meta_cache import is_synthetic_reconciliation_event
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryCancelRejectEvent
from nautilus_trader.quant.strategies._entry_dispatcher_helpers import EntryFillUpdate
from nautilus_trader.quant.strategies.bar_feature_window import BarFeatureWindow
from nautilus_trader.quant.strategies.cache_price_and_tca import event_get
from nautilus_trader.quant.strategies.cache_price_and_tca import extract_event_price_and_ts
from nautilus_trader.quant.strategies.cache_price_and_tca import is_cached_order_fully_filled
from nautilus_trader.quant.strategies.cache_price_and_tca import sum_position_signed_qty
from nautilus_trader.quant.strategies.chandelier_ratchet import ChandelierTrailingRatchet
from nautilus_trader.quant.strategies.entry_dispatcher import PlanGatedEntryDispatcher
from nautilus_trader.quant.strategies.order_transport import StrategyOrderTransport
from nautilus_trader.quant.strategies.protective_stop_manager import ProtectiveStopLifecycleManager
from nautilus_trader.quant.strategies.protective_stop_models import EntryFillStopSyncRequest
from nautilus_trader.quant.strategies.protective_stop_models import FillCompleteness
from nautilus_trader.quant.strategies.protective_stop_models import ProtectiveStopHostPort
from nautilus_trader.quant.strategies.safe_exit_machine import ExitOrderCompletionState
from nautilus_trader.quant.strategies.safe_exit_machine import StopEventDisposition
from nautilus_trader.quant.strategies.safe_exit_machine import StrategyExitUrgency
from nautilus_trader.quant.strategies.safe_exit_machine import TwoPhaseSafeExitMachine
from nautilus_trader.quant.strategies.strategy_config import _to_decimal


_HALT_ACTION_NAMES = frozenset({
    "HALT", "HALTED", "PAUSE", "PAUSED", "SUSPEND", "SUSPENDED",
    "NOT_AVAILABLE_FOR_TRADING", "NOT_AVAILABLE", "TRADING_HALT", "CLOSE", "CLOSED",
})
_RESUME_ACTION_NAMES = frozenset({"TRADING", "OPEN", "RESUME", "RESUMED", "NORMAL", "ACTIVE"})
_HALT_ACTION_INTS = frozenset({8, 9, 10, 12, 15})
_RESUME_ACTION_INT = 7
_TERMINAL_FAILURE_STATUSES = frozenset({"CANCELED", "EXPIRED", "DENIED", "REJECTED"})


def _parse_action_name_and_int(raw_action: Any) -> tuple[str, int | None]:
    if raw_action is None:
        return "", None
    action_int: int | None = None
    if isinstance(raw_action, int) and not isinstance(raw_action, bool):
        action_int = int(raw_action)
    else:
        try:
            action_int = int(raw_action)
        except Exception:
            action_int = None
    name_attr = getattr(raw_action, "name", None)
    if name_attr is not None:
        return str(name_attr).strip().upper(), action_int
    text = str(raw_action).strip().upper()
    return (text.rsplit(".", 1)[-1] if "." in text else text), action_int


def parse_instrument_halt_state(raw_action: Any, is_trading_flag: Any) -> bool | None:
    """Resolve instrument halt boolean (`True`/`False`/`None`) from venue status action and trading flag."""
    action_name, action_int = _parse_action_name_and_int(raw_action)
    halted: bool | None = None
    if action_name in _HALT_ACTION_NAMES or action_int in _HALT_ACTION_INTS:
        halted = True
    elif action_name in _RESUME_ACTION_NAMES or action_int == _RESUME_ACTION_INT:
        halted = False
    if isinstance(is_trading_flag, bool):
        if not is_trading_flag:
            return True
        if halted is None:
            return False
    return halted


def _build_fill_dedup_key(cid: str, event_id: Any, trade_id: Any, ts_ctx: tuple[int, str, str]) -> str | None:
    trade_str = str(trade_id).strip() if trade_id is not None else ""
    if trade_str:
        return f"trade:{cid}:{trade_str}"
    ev_str = str(event_id).strip() if event_id is not None else ""
    if ev_str:
        return f"id:{ev_str}"
    ev_ts_ns, ev_qty_s, ev_px_s = ts_ctx
    return f"ts:{cid}:{ev_ts_ns}:{ev_qty_s}:{ev_px_s}" if ev_ts_ns > 0 else None


@dataclass(frozen=True)
class OrderEventRouterDeps:
    """Collaborator references injected into `StrategyOrderEventRouter`."""

    primary_instrument_id: InstrumentId
    transport: StrategyOrderTransport
    stop_manager: ProtectiveStopLifecycleManager
    safe_exit_machine: TwoPhaseSafeExitMachine
    entry_dispatcher: PlanGatedEntryDispatcher
    ratchet: ChandelierTrailingRatchet
    feature_window: BarFeatureWindow
    stop_host: ProtectiveStopHostPort


@dataclass(frozen=True)
class OrderEventRouterHooks:
    """State callbacks linking `StrategyOrderEventRouter` back to strategy mode flags."""

    should_submit_protective_stop: Callable[[], bool]
    is_forced_exit_urgency: Callable[[], bool]
    reentry_policy: Callable[[], ReentryLifecyclePolicy]
    enter_exit_only_mode: Callable[[], None]
    clear_pending_thesis_exit: Callable[[], None]


class StrategyOrderEventRouter:
    """Routes order fills, terminal events, and position lifecycle updates with fallback qty ledger."""

    def __init__(
        self,
        deps: OrderEventRouterDeps,
        hooks: OrderEventRouterHooks,
        governance: StrategyGovernancePort,
        max_history: int = MAX_TRACKED_ORDER_HISTORY,
    ) -> None:
        self._deps = deps
        self._hooks = hooks
        self._governance = governance
        self._prim_id = deps.primary_instrument_id
        self._transport = deps.transport
        self._stop_mgr = deps.stop_manager
        self._safe_exit = deps.safe_exit_machine
        self._entry = deps.entry_dispatcher
        self._ratchet = deps.ratchet
        self._tracked_qty_by_inst: dict[str, Decimal] = {}
        self._entry_filled_qty: float = 0.0
        self._last_stop_exit_ts_ns: int = 0
        self._processed_fill_keys: set[str] = _BoundedFifoSet(max_history)
        self._processed_terminal_events: set[tuple[str, str]] = _BoundedFifoSet(max_history)

    def rebind_governance(self, governance: StrategyGovernancePort) -> None:
        self._governance = governance

    @property
    def tracked_signed_qty_by_inst(self) -> dict[str, Decimal]:
        return self._tracked_qty_by_inst

    def set_tracked_position_signed_qty(
        self, signed_qty: Decimal | float | str, instrument_id: InstrumentId | None = None
    ) -> None:
        target_inst = instrument_id or self._prim_id
        inst_key = str(target_inst)
        qty_dec = _to_decimal(signed_qty, "0")
        if qty_dec == Decimal(0):
            self._tracked_qty_by_inst.pop(inst_key, None)
        else:
            self._tracked_qty_by_inst[inst_key] = qty_dec
        if inst_key == str(self._prim_id):
            self._entry_filled_qty = float(abs(qty_dec))

    def _cache_positions_list(self, method_name: str, target_inst: InstrumentId) -> list[Any]:
        cache_obj = self._transport.owner_cache()
        if cache_obj is None:
            return []
        try:
            return list(getattr(cache_obj, method_name)(instrument_id=target_inst) or [])
        except Exception:
            return []

    def open_position_signed_qty(self, instrument_id: InstrumentId | None = None) -> Decimal:
        target_inst = instrument_id or self._prim_id
        inst_key = str(target_inst)
        if not self._transport.is_owner_thread():
            return self._tracked_qty_by_inst.get(inst_key, Decimal(0))
        if positions := self._cache_positions_list("positions_open", target_inst):
            total = sum_position_signed_qty(positions)
            if total == Decimal(0):
                self._tracked_qty_by_inst.pop(inst_key, None)
            else:
                self._tracked_qty_by_inst[inst_key] = total
            return total
        if self._cache_positions_list("positions", target_inst):
            self._tracked_qty_by_inst.pop(inst_key, None)
            return Decimal(0)
        return self._tracked_qty_by_inst.get(inst_key, Decimal(0))

    def current_position_qty(self, instrument_id: InstrumentId | None = None) -> float:
        target_inst = instrument_id or self._prim_id
        signed_qty = abs(self.open_position_signed_qty(target_inst))
        if signed_qty > Decimal(0):
            return float(signed_qty)
        if (instrument_id is None or str(instrument_id) == str(self._prim_id)) and self._entry_filled_qty > 0.0:
            return float(self._entry_filled_qty)
        return 0.0

    def entry_filled_qty(self, instrument_id: InstrumentId | None = None) -> Decimal:
        target_inst = instrument_id or self._prim_id
        if str(target_inst) == str(self._prim_id) and self._entry_filled_qty > 0.0:
            return Decimal(f"{self._entry_filled_qty:.6f}")
        return Decimal(0)

    def record_entry_filled_qty(self, filled_qty: float) -> None:
        self._entry_filled_qty = max(self._entry_filled_qty, float(filled_qty))

    def clear_entry_filled_qty(self) -> None:
        self._entry_filled_qty = 0.0

    def has_same_or_pre_entry_open_position(self, instrument_id: InstrumentId, bar_ts_ns: int, step_ns: int) -> bool:
        open_positions = self._cache_positions_list("positions_open", instrument_id)
        bar_start_ts = bar_ts_ns - step_ns if step_ns > 0 else bar_ts_ns
        has_multi_min = step_ns > 60_000_000_000
        return any(
            int(getattr(pos, "ts_opened", 0) or 0) >= bar_ts_ns
            or (has_multi_min and int(getattr(pos, "ts_opened", 0) or 0) > bar_start_ts)
            for pos in open_positions
        )

    def on_stop_cleared_when_flat(self, instrument_id: InstrumentId) -> None:
        self._ratchet.clear_on_flat()
        inst_key = str(instrument_id)
        if inst_key == str(self._prim_id):
            self._tracked_qty_by_inst.pop(inst_key, None)
            self._entry_filled_qty = 0.0

    def is_same_bar_stop_exit_blocked(self, last_bar_ts_ns: int) -> bool:
        return bool(self._last_stop_exit_ts_ns > 0 and last_bar_ts_ns > 0 and last_bar_ts_ns <= self._last_stop_exit_ts_ns)

    def has_processed_terminal_event(self, cid: str, statuses: tuple[str, ...]) -> bool:
        return any((cid, st) in self._processed_terminal_events for st in statuses)

    def reset_position_ledger(self) -> None:
        self._tracked_qty_by_inst.clear()
        self._entry_filled_qty = 0.0

    def on_order_accepted(self, event: Any) -> None:
        self._stop_mgr.on_order_accepted(event)
        cid = str(event_get(event, "client_order_id", "") or "")
        if cid and self._stop_mgr.is_tracked_stop(cid):
            ev_ts = int(event_get(event, "ts_event", 0) or event_get(event, "ts_init", 0) or 0)
            self._entry.on_stop_accepted(cid, event_ts_ns=ev_ts)

    def on_order_updated(self, event: Any) -> None:
        self._stop_mgr.on_order_updated(event)
        cid = str(event_get(event, "client_order_id", "") or "")
        if cid and self._stop_mgr.is_tracked_stop(cid):
            ev_ts = int(event_get(event, "ts_event", 0) or event_get(event, "ts_init", 0) or 0)
            self._entry.on_stop_accepted(cid, event_ts_ns=ev_ts)

    def on_order_modify_rejected(self, event: Any) -> None:
        self._stop_mgr.on_order_modify_rejected(event)
        cid = str(event_get(event, "client_order_id", "") or "")
        if cid and self._stop_mgr.is_tracked_stop(cid):
            ev_ts = int(event_get(event, "ts_event", 0) or event_get(event, "ts_init", 0) or 0)
            self._entry.evaluate_entry_protection_now(ev_ts)

    def _deduplicate_fill_event(self, cid: str, event: Any) -> bool:
        ev_id = event_get(event, "event_id", None) or event_get(event, "id", None)
        ts_ctx = (
            int(event_get(event, "ts_event", 0) or 0),
            str(event_get(event, "last_qty", "") or ""),
            str(event_get(event, "last_px", "") or ""),
        )
        fill_key = _build_fill_dedup_key(cid, ev_id, event_get(event, "trade_id", None), ts_ctx)
        if fill_key is None:
            return False
        if fill_key in self._processed_fill_keys:
            return True
        self._processed_fill_keys.add(fill_key)
        return False

    def _resolve_fill_completeness(self, cid: str, event: Any, is_partial_call: bool) -> tuple[FillCompleteness, Decimal | None]:
        leaves_obj = getattr(event, "leaves_qty", None)
        leaves_dec = _to_decimal(leaves_obj.as_decimal() if hasattr(leaves_obj, "as_decimal") else leaves_obj, "0") if leaves_obj is not None else None
        if leaves_dec is not None:
            is_full = leaves_dec <= Decimal(0)
        elif (cached := self._transport.lookup_order_in_cache(cid)) is not None:
            is_full = is_cached_order_fully_filled(cached)
        else:
            ev_status = str(event_get(event, "status", "") or "").strip().upper()
            is_full = not (is_partial_call or bool(event_get(event, "is_partial", False)) or ev_status == "PARTIALLY_FILLED")
        if is_full:
            self._transport.mark_order_filled(cid)
        return (FillCompleteness.FULL if is_full else FillCompleteness.PARTIAL), leaves_dec

    def _resolve_fill_meta(self, cid: str, event: Any) -> tuple[str, OrderSide | None]:
        if (tracked := self._transport.lookup_order_side(cid)) is not None:
            return tracked
        ev_inst = event_get(event, "instrument_id", None) or self._prim_id
        ev_side_u = str(event_get(event, "order_side", "") or "").upper()
        t_side = OrderSide.BUY if "BUY" in ev_side_u else (OrderSide.SELL if "SELL" in ev_side_u else None)
        return str(ev_inst), t_side

    def _apply_fill_position_delta(self, cid: str, event: Any) -> Decimal:
        last_qty = event_get(event, "last_qty", None) or event_get(event, "fill_qty", None) or event_get(event, "quantity", None)
        fill_qty_dec = _to_decimal(last_qty.as_decimal() if hasattr(last_qty, "as_decimal") else last_qty, "0")
        if fill_qty_dec <= Decimal(0):
            return fill_qty_dec
        t_inst_key, t_side = self._resolve_fill_meta(cid, event)
        if t_side is None:
            return fill_qty_dec
        prev_signed = self._tracked_qty_by_inst.get(t_inst_key, Decimal(0))
        next_signed = (prev_signed + fill_qty_dec) if t_side == OrderSide.BUY else (prev_signed - fill_qty_dec)
        is_primary = t_inst_key == str(self._prim_id)
        if next_signed == Decimal(0):
            self._tracked_qty_by_inst.pop(t_inst_key, None)
            if is_primary:
                self._entry_filled_qty = 0.0
        else:
            self._tracked_qty_by_inst[t_inst_key] = next_signed
            if is_primary:
                self._entry_filled_qty = float(abs(next_signed))
        return fill_qty_dec

    def _clear_flat_stop_fill_state(self, inst_key: str) -> None:
        self._ratchet.clear_on_flat()
        if inst_key == str(self._prim_id):
            self._tracked_qty_by_inst.pop(inst_key, None)
            self._entry_filled_qty = 0.0

    def _find_active_exit_inst(self, cid: str) -> InstrumentId | None:
        for inst_key, active_cid in self._safe_exit.active_exit_orders_view.items():
            if active_cid == cid:
                return InstrumentId.from_str(inst_key)
        return None

    def _handle_active_exit_fill(self, cid: str, event: Any, leaves_dec: Decimal | None) -> None:
        matched_inst = self._find_active_exit_inst(cid)
        if matched_inst is None:
            return
        exit_closed = self._transport.is_exit_order_closed(cid, leaves_dec)
        completion = ExitOrderCompletionState.CLOSED_OR_EXHAUSTED if exit_closed else ExitOrderCompletionState.OPEN_PARTIAL
        urgency = StrategyExitUrgency.FAIL_CLOSED_FORCED if self._hooks.is_forced_exit_urgency() else StrategyExitUrgency.NORMAL
        self._safe_exit.on_exit_order_fill(cid, completion, urgency)
        if urgency is not StrategyExitUrgency.NORMAL or not exit_closed or not self._hooks.should_submit_protective_stop():
            return
        rem_signed = self.open_position_signed_qty(matched_inst)
        if rem_signed != Decimal(0):
            ev_px, ev_ts = extract_event_price_and_ts(event)
            self._stop_mgr.on_exit_residual_uncovered(matched_inst, rem_signed, ev_px, ev_ts)

    def _route_fill_to_exit_or_stop(self, cid: str, fill_qty: Decimal, completeness: FillCompleteness, leaves_dec: Decimal | None, event: Any) -> bool:
        if self._safe_exit.on_stop_event(cid, StopEventDisposition.STOP_FILLED, fill_qty=fill_qty):
            return True
        ev_ts = int(event_get(event, "ts_event", 0) or event_get(event, "ts_init", 0) or 0)
        was_tracked = self._stop_mgr.is_tracked_stop(cid)
        self._stop_mgr.on_stop_filled(cid, fill_qty, completeness, ev_ts)
        if was_tracked:
            self._last_stop_exit_ts_ns = max(self._last_stop_exit_ts_ns, ev_ts, self._deps.feature_window.last_bar_ts_ns)
            if not self._stop_mgr.is_tracked_stop(cid):
                inst_key, _ = self._resolve_fill_meta(cid, event)
                if abs(self.open_position_signed_qty(InstrumentId.from_str(inst_key))) <= Decimal(0):
                    self._clear_flat_stop_fill_state(inst_key)
        if self._safe_exit.is_active_exit_cid(cid):
            self._handle_active_exit_fill(cid, event, leaves_dec)
        return False

    def _should_defer_partial_stop_for_wash_trade(self, cid: str, completeness: FillCompleteness) -> bool:
        policy = str(getattr(self._entry, "wash_trade_policy", "REJECT_OPPOSITE_OPEN")).upper()
        if not policy.endswith("REJECT_OPPOSITE_OPEN"):
            return False
        if completeness is FillCompleteness.PARTIAL:
            return True
        base_cid = cid.rsplit("-E", 1)[0] if "-E" in cid else cid
        return cid != base_cid and self._transport.is_parent_open_for_child_terminal(cid, base_cid, "FILLED")

    @staticmethod
    def _resolve_effective_fill_qty(spec: Any, fill_qty: Decimal, completeness: FillCompleteness) -> Decimal:
        uncovered = max(Decimal(0), spec.target_qty_dec - spec.covered_qty_dec)
        eff_fill = fill_qty if fill_qty > Decimal(0) else max(uncovered, spec.target_qty_dec)
        if completeness is FillCompleteness.FULL and spec.target_qty_dec > Decimal(0):
            return max(eff_fill, uncovered)
        return eff_fill

    def _sync_pending_entry_stop_fill(
        self, cid: str, fill_qty: Decimal, completeness: FillCompleteness, fill_ctx: tuple[float | None, int], *, tracked: bool,
    ) -> None:
        found = self._stop_mgr.registry.lookup_pending_entry_stop(cid)
        if found is None or not self._hooks.should_submit_protective_stop():
            return
        spec = found[1]
        eff_fill = self._resolve_effective_fill_qty(spec, fill_qty, completeness)
        raw_cov = spec.covered_qty_dec + max(Decimal(0), eff_fill)
        new_cov = min(spec.target_qty_dec, raw_cov) if spec.target_qty_dec > Decimal(0) else raw_cov
        if new_cov > spec.covered_qty_dec or spec.target_qty_dec <= Decimal(0):
            self.record_entry_filled_qty(float(new_cov if new_cov > Decimal(0) else spec.target_qty_dec))
        if not tracked and not self._should_defer_partial_stop_for_wash_trade(cid, completeness):
            self._stop_mgr.on_entry_fill(EntryFillStopSyncRequest(fill_cid=cid, fill_qty=eff_fill, fill_price=fill_ctx[0], fill_ts_ns=fill_ctx[1], completeness=completeness))

    def _route_fill_to_entry_sync(self, cid: str, fill_qty: Decimal, completeness: FillCompleteness, event: Any) -> None:
        ev_fill_px, ev_ts = extract_event_price_and_ts(event)
        self._entry.record_entry_fill_from_event(event, cid)
        found = self._stop_mgr.registry.lookup_pending_entry_stop(cid)
        stop_hint = Decimal(str(found[1].stop_loss_price)) if (found is not None and found[1].stop_loss_price > 0) else None
        tracked = self._entry.record_entry_fill_update(
            EntryFillUpdate(cid=cid, fill_qty=fill_qty, is_full=(completeness is FillCompleteness.FULL), event_ts_ns=ev_ts, fill_price=ev_fill_px, stop_price_hint=stop_hint)
        )
        self._sync_pending_entry_stop_fill(cid, fill_qty, completeness, (ev_fill_px, ev_ts), tracked=tracked)
        if tracked:
            self._entry.evaluate_entry_protection_now(ev_ts)

    def _handle_order_fill(self, event: Any, *, is_partial_call: bool) -> None:
        if is_synthetic_reconciliation_event(event, self._transport.owner_cache()):
            return
        cid = str(event_get(event, "client_order_id", "") or "")
        if not cid or self._deduplicate_fill_event(cid, event):
            return
        completeness, leaves_dec = self._resolve_fill_completeness(cid, event, is_partial_call)
        fill_qty = self._apply_fill_position_delta(cid, event)
        if not self._route_fill_to_exit_or_stop(cid, fill_qty, completeness, leaves_dec, event):
            self._route_fill_to_entry_sync(cid, fill_qty, completeness, event)

    def on_order_filled(self, event: Any) -> None:
        self._handle_order_fill(event, is_partial_call=False)

    def on_order_partially_filled(self, event: Any) -> None:
        self._handle_order_fill(event, is_partial_call=True)

    def _clear_ratchet_if_flat_after_terminal(
        self, cid: str, base_cid: str, norm_status: str, removed_keys: tuple[str, ...]
    ) -> None:
        if norm_status not in _TERMINAL_FAILURE_STATUSES or self._safe_exit.is_active_exit_cid(cid):
            return
        t_meta = self._transport.lookup_order_side(cid) or self._transport.lookup_order_side(base_cid)
        term_inst = InstrumentId.from_str(t_meta[0]) if t_meta is not None else (
            InstrumentId.from_str(removed_keys[0]) if removed_keys else self._prim_id
        )
        if (
            not self._entry.has_tracked_entry(term_inst)
            and abs(self.open_position_signed_qty(term_inst)) <= Decimal(0)
            and self.current_position_qty(term_inst) <= 0.0
            and not self._stop_mgr.registry.has_pending_entry_stops()
        ):
            self._ratchet.clear_on_flat()

    @staticmethod
    def _resolve_terminal_meta(event: Any, status_str: str) -> tuple[str, str, str]:
        cid = str(event_get(event, "client_order_id", "") or "")
        base_cid = cid.rsplit("-E", 1)[0] if "-E" in cid else cid
        return cid, base_cid, str(status_str or "").strip().upper()

    def _retire_terminal_entry_tracking(
        self, cid: str, norm_status: str, parent_open: bool, was_stop_flag: bool,
    ) -> tuple[str, ...]:
        if parent_open or was_stop_flag:
            return ()
        base_cid = cid.rsplit("-E", 1)[0] if "-E" in cid else cid
        _, cid_filled = self._transport.lookup_order_status(cid)
        _, base_filled = self._transport.lookup_order_status(base_cid) if base_cid != cid else ("", Decimal(0))
        cached_filled = max(cid_filled, base_filled)
        removed = self._entry.on_entry_terminal(
            cid,
            preserve_partial_fill=(norm_status in _TERMINAL_FAILURE_STATUSES),
            cached_filled_qty=cached_filled,
        )
        if not self._entry.has_partial_fill_for_cid(cid):
            self._stop_mgr.clear_pending_entry_stop(cid)
        return removed

    def _notify_terminal_protection(self, cid: str, event: Any, *, was_stop_flag: bool, was_safe_exit_stop: bool) -> None:
        ev_ts = int(event_get(event, "ts_event", 0) or event_get(event, "ts_init", 0) or 0)
        if was_stop_flag and not was_safe_exit_stop:
            self._entry.on_stop_rejected(cid, event_ts_ns=ev_ts)
        elif not was_stop_flag and self._entry.has_partial_fill_for_cid(cid):
            self._entry.evaluate_entry_protection_now(ev_ts)

    def _on_order_terminal(
        self, event: Any, status_str: str, *, was_stop: bool | None = None, suppress_stop_reject: bool = False
    ) -> None:
        cid, base_cid, norm_status = self._resolve_terminal_meta(event, status_str)
        if not cid:
            return
        parent_open = self._transport.is_parent_open_for_child_terminal(cid, base_cid, norm_status)
        self._transport.record_terminal_ids((cid,) if parent_open else (cid, base_cid), norm_status)
        if (dedup_key := (cid, norm_status)) in self._processed_terminal_events:
            return
        self._processed_terminal_events.add(dedup_key)
        was_stop_flag = self._stop_mgr.is_tracked_stop(cid) if was_stop is None else was_stop
        removed_keys = self._retire_terminal_entry_tracking(cid, norm_status, parent_open, was_stop_flag)
        self._stop_mgr.registry.remove_tracked_stop(cid, None, self._deps.stop_host)
        was_safe_exit_stop = self._safe_exit.is_pending_stop_cid(cid) or suppress_stop_reject
        self._safe_exit.on_stop_event(cid, StopEventDisposition.STOP_CANCELED_OR_GONE)
        self._safe_exit.on_exit_order_terminal_failure(cid, status_str)
        self._notify_terminal_protection(cid, event, was_stop_flag=was_stop_flag, was_safe_exit_stop=was_safe_exit_stop)
        if not parent_open and not was_stop_flag:
            self._clear_ratchet_if_flat_after_terminal(cid, base_cid, norm_status, removed_keys)

    def _handle_terminal_order_event(self, event: Any, status_str: str) -> None:
        cid = str(event_get(event, "client_order_id", "") or "")
        norm_status = str(status_str or "").strip().upper()
        was_stop = self._stop_mgr.is_tracked_stop(cid)
        if not (norm_status == "EXPIRED" and self._safe_exit.is_pending_stop_cid(cid)):
            self._stop_mgr.on_order_terminal_failure(event, norm_status)
        self._on_order_terminal(event, norm_status, was_stop=was_stop)

    def on_order_denied(self, event: Any) -> None:
        self._handle_terminal_order_event(event, "DENIED")

    def on_order_rejected(self, event: Any) -> None:
        self._handle_terminal_order_event(event, "REJECTED")

    def _maybe_rebind_replaced_stop(self, old_cid: str, outcome: object, event: Any) -> None:
        if not isinstance(outcome, str) or outcome in ("DEFERRED_HANDLED", "DEFERRED_EXIT", "EXPECTED_CANCEL") or outcome.startswith("EXIT_ROUTER:"):
            return
        ev_ts = int(event_get(event, "ts_event", 0) or event_get(event, "ts_init", 0) or 0)
        inst_key, _ = self._resolve_fill_meta(old_cid, event)
        self._entry.rebind_armed_stop_cid(old_cid, outcome, event_ts_ns=ev_ts, inst_key=inst_key)

    def on_order_canceled(self, event: Any) -> None:
        cid = str(event_get(event, "client_order_id", "") or "")
        self._transport.mark_terminal_canceled(cid)
        was_stop = self._stop_mgr.is_tracked_stop(cid)
        outcome = self._stop_mgr.on_order_canceled(event)
        if was_stop:
            self._maybe_rebind_replaced_stop(cid, outcome, event)
        self._on_order_terminal(event, "CANCELED", was_stop=was_stop, suppress_stop_reject=(outcome is not None))

    def on_order_cancel_rejected(self, event: Any) -> None:
        cid = str(event_get(event, "client_order_id", "") or "")
        if not cid:
            return
        reason_str = str(event_get(event, "reason", "") or "")
        cached_status, filled_qty = self._transport.lookup_order_status(cid)
        eff_status = "FILLED" if self._transport.is_order_filled(cid) else cached_status
        if self._safe_exit.is_pending_stop_cid(cid):
            self._safe_exit.on_stop_cancel_rejected(cid, reason_str, eff_status, filled_qty)
            return
        was_stop = self._stop_mgr.is_tracked_stop(cid)
        outcome = self._stop_mgr.on_order_cancel_rejected(event)
        if was_stop:
            self._maybe_rebind_replaced_stop(cid, outcome, event)
            return
        ev_ts = int(event_get(event, "ts_event", 0) or event_get(event, "ts_init", 0) or 0)
        self._entry.on_entry_cancel_rejected(
            EntryCancelRejectEvent(cid=cid, reason=reason_str, order_status=eff_status, filled_qty=filled_qty, event_ts_ns=ev_ts)
        )

    def on_order_expired(self, event: Any) -> None:
        cid = str(event_get(event, "client_order_id", "") or "")
        self._transport.mark_terminal_canceled(cid)
        self._handle_terminal_order_event(event, "EXPIRED")

    def _sync_tracked_position_from_event(self, event: Any) -> None:
        target_inst = event_get(event, "instrument_id", None) or self._prim_id
        inst_key = str(target_inst)
        if self._transport.is_owner_thread() and self.open_position_signed_qty(target_inst) != Decimal(0):
            return
        if (signed_raw := event_get(event, "signed_qty", None)) is not None:
            if (qty_dec := _to_decimal(signed_raw, "0")) != Decimal(0):
                self._tracked_qty_by_inst[inst_key] = qty_dec
                return
        qty = _to_decimal(event_get(event, "quantity", 0), "0")
        if qty > Decimal(0):
            side_str = str(event_get(event, "side", event_get(event, "entry", "LONG"))).upper()
            self._tracked_qty_by_inst[inst_key] = -qty if ("SHORT" in side_str or "SELL" in side_str) else qty

    def on_position_opened(self, event: Any) -> None:
        self._sync_tracked_position_from_event(event)
        self._governance.forward_position_event(PositionLifecycleKind.OPENED, event)

    def on_position_changed(self, event: Any) -> None:
        self._sync_tracked_position_from_event(event)
        self._governance.forward_position_event(PositionLifecycleKind.CHANGED, event)

    def on_position_closed(self, event: Any) -> None:
        inst_id = event_get(event, "instrument_id", None)
        target_inst = inst_id or self._prim_id
        self._tracked_qty_by_inst.pop(str(target_inst), None)
        self._safe_exit.on_position_closed(target_inst)
        self._entry.on_position_closed(target_inst)
        self._governance.forward_position_event(PositionLifecycleKind.CLOSED, event)
        is_primary = inst_id is None or str(inst_id) == str(self._prim_id)
        if is_primary and self.open_position_signed_qty(target_inst) == Decimal(0):
            if self._hooks.reentry_policy() is ReentryLifecyclePolicy.SINGLE_CYCLE_LOCKED:
                self._hooks.enter_exit_only_mode()
            self._stop_mgr.on_position_closed(target_inst)
        if is_primary:
            self._ratchet.clear_on_flat()
            self._hooks.clear_pending_thesis_exit()
            self._entry_filled_qty = 0.0
