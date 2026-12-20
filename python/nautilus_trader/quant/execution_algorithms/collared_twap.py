"""
Event-driven, fee-aware `CollaredTwapExecAlgorithm` (`ExecAlgorithmId("COLLARED_TWAP")`).

Implements SPEC-0007 §2.2:
- Fails closed on uncollared `MarketOrder` entries (`self.deny_order`).
- Enforces IBKR Pro Fixed breakeven slice guard (`N_eff = max(1, min(N_target, floor(Q_total / breakeven_slice_shares)))`),
  collapsing `< 2 * breakeven_slice_shares` (`< 400` shares) or `DIRECT_COLLARED_LIMIT` to a single collared `LimitOrder`.
- Computes dynamic slice limit prices from non-stale `cache.quote(instrument_id)` (`mid_price` aligning with
  `RustPlanGateEngine`'s `PriceType.MID`, falling back to `ask_price`/`bid_price` if one-sided) with isomorphic
  fallback to latest closed `cache.bar(...)` `close`, clamped strictly by `primary.price` (`worst_limit_price`)
  and quantized per Reg NMS Rule 612 / `instrument.price_increment`.
- Never chases when market `ref_px` exceeds `worst_limit_price` (waits for next interval).
- Strictly event-driven reslicing: on slice TTL `TimeEvent`, cancels any open child via `cancel_order(child)`
  and awaits `on_order_canceled` / `on_order_filled` before spawning the next slice.
"""

from __future__ import annotations

import logging
import threading
from decimal import ROUND_FLOOR
from decimal import Decimal
from decimal import InvalidOperation
from typing import Any
from typing import Dict
from typing import List
from typing import Set

from quant_kernel.contracts import IbkrProFeeSchedule

from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import ExecAlgorithmId
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import OrderType
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce
from nautilus_trader.quant.contracts.execution_seams import DEFAULT_QUOTE_STALE_SECS
from nautilus_trader.quant.contracts.execution_seams import EXIT_INTENT_TAGS
from nautilus_trader.quant.contracts.execution_seams import EXIT_ORDER_TAGS
from nautilus_trader.quant.contracts.models import ExecAlgorithm
from nautilus_trader.quant.contracts.models import rule_612_tick_size
from nautilus_trader.quant.execution_algorithms._collared_twap_state import (
    SliceSchedulePhase as SliceSchedulePhase,
)
from nautilus_trader.quant.execution_algorithms._collared_twap_state import (
    SliceScheduleState as SliceScheduleState,
)
from nautilus_trader.quant.execution_algorithms._collared_twap_state import (
    is_buy_order_side as _is_buy_side,
)
from nautilus_trader.quant.governance.tca_context import DecisionTcaContext
from nautilus_trader.quant.governance.tca_context import build_arrival_context_from_cache
from nautilus_trader.trading import ExecutionAlgorithm
from nautilus_trader.trading import ExecutionAlgorithmConfig


logger = logging.getLogger(__name__)

COLLARED_TWAP_EXEC_ALGORITHM_ID = ExecAlgorithmId("COLLARED_TWAP")
_MAX_ABORT_CANCEL_RETRIES = 3
_ABORT_WATCHDOG_MAX_NS = 5_000_000_000


def _to_dec(value: Any, default: str = "0") -> Decimal:
    if value is None:
        return Decimal(default)
    if hasattr(value, "as_decimal"):
        return value.as_decimal()
    if isinstance(value, Decimal):
        return value
    text = str(value).strip()
    if not text:
        return Decimal(default)
    return Decimal(text.split()[0])


def _normalize_symbol(instrument_id: Any) -> str:
    text = str(instrument_id or "").strip().upper()
    if "." in text:
        return text.split(".", 1)[0].strip()
    return text


def _is_market_order(order: Any) -> bool:
    otype = getattr(order, "order_type", None)
    if otype == OrderType.MARKET:
        return True
    otype_str = str(otype or "").strip().upper()
    if "." in otype_str:
        otype_str = otype_str.rsplit(".", 1)[-1]
    return otype_str == "MARKET"


def _parse_adverse_floor(exec_params: dict[str, object]) -> Decimal | None:
    raw = exec_params.get("adverse_drop_floor_price")
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return None
    if isinstance(raw, bool):
        raise ValueError(f"Invalid boolean adverse_drop_floor_price: {raw!r}")
    try:
        val = Decimal(str(raw).strip())
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"Invalid adverse_drop_floor_price: {raw!r}") from exc
    if not val.is_finite() or val <= Decimal(0):
        raise ValueError(f"Non-finite or non-positive adverse_drop_floor_price: {raw!r}")
    return val


def _is_entry_order_for_cancel(order: Any) -> bool:
    if bool(getattr(order, "is_reduce_only", False)):
        return False
    otype = str(getattr(order, "order_type", "") or "").strip().upper()
    if "." in otype:
        otype = otype.rsplit(".", 1)[-1]
    if any(tok in otype for tok in ("STOP", "STOP_MARKET", "STOP_LIMIT", "TRAILING_STOP")):
        return False
    exec_params = getattr(order, "exec_algorithm_params", None) or {}
    if isinstance(exec_params, dict):
        intent = str(
            exec_params.get("intent") or exec_params.get("action") or ""
        ).strip().upper()
        if intent in EXIT_INTENT_TAGS:
            return False
    tags = getattr(order, "tags", None) or ()
    for tag in tags:
        if str(tag).strip().upper() in EXIT_ORDER_TAGS:
            return False
    return True


def _format_price(px: Decimal, precision: int) -> Price:
    return Price.from_str(f"{px:.{max(0, int(precision))}f}")


def _format_quantity(qty: Decimal, precision: int) -> Quantity:
    prec = max(0, int(precision))
    if prec == 0:
        return Quantity.from_str(str(int(qty.to_integral_value(rounding=ROUND_FLOOR))))
    return Quantity.from_str(f"{qty:.{prec}f}")


class CollaredTwapExecAlgorithmConfig(ExecutionAlgorithmConfig):
    """Configuration for `CollaredTwapExecAlgorithm`."""

    def __new__(
        cls,
        exec_algorithm_id: str | ExecAlgorithmId | None = None,
        horizon_secs: float = 900.0,
        interval_secs: float = 60.0,
        quote_stale_secs: float = DEFAULT_QUOTE_STALE_SECS,
        default_collar_pct: Decimal | float | str | None = None,
        default_collar_atr: Decimal | float | str | None = None,
        fee_schedule: IbkrProFeeSchedule | None = None,
        tca_registry: Any | None = None,
        log_events: bool = True,
        log_commands: bool = True,
    ):
        _ = (horizon_secs, interval_secs, quote_stale_secs, default_collar_pct, default_collar_atr, fee_schedule, tca_registry)
        resolved_id = exec_algorithm_id if isinstance(exec_algorithm_id, ExecAlgorithmId) else ExecAlgorithmId(str(exec_algorithm_id or COLLARED_TWAP_EXEC_ALGORITHM_ID))
        return super().__new__(cls, exec_algorithm_id=resolved_id, log_events=log_events, log_commands=log_commands)

    def __init__(
        self,
        exec_algorithm_id: str | ExecAlgorithmId | None = None,
        horizon_secs: float = 900.0,
        interval_secs: float = 60.0,
        quote_stale_secs: float = DEFAULT_QUOTE_STALE_SECS,
        default_collar_pct: Decimal | float | str | None = None,
        default_collar_atr: Decimal | float | str | None = None,
        fee_schedule: IbkrProFeeSchedule | None = None,
        tca_registry: Any | None = None,
        log_events: bool = True,
        log_commands: bool = True,
    ) -> None:
        _ = exec_algorithm_id, log_events, log_commands
        self.horizon_secs = max(1.0, float(horizon_secs))
        self.interval_secs = max(1.0, float(interval_secs))
        self.quote_stale_secs = max(0.1, float(quote_stale_secs))
        needs_pct_default = (
            default_collar_pct is None or str(default_collar_pct).strip() == ""
        )
        needs_atr_default = (
            default_collar_atr is None or str(default_collar_atr).strip() == ""
        )
        if needs_pct_default or needs_atr_default:
            from quant_kernel.contracts import SystemConfig

            exec_cfg = SystemConfig().execution
        else:
            exec_cfg = None
        self.default_collar_pct = (
            Decimal(str(exec_cfg.limit_collar_pct))
            if needs_pct_default
            else _to_dec(default_collar_pct, "0")
        )
        self.default_collar_atr = (
            Decimal(str(exec_cfg.limit_collar_atr))
            if needs_atr_default
            else _to_dec(default_collar_atr, "0")
        )
        self._explicit_fee_schedule = fee_schedule is not None
        self.fee_schedule = fee_schedule or IbkrProFeeSchedule()
        self.tca_registry = tca_registry


class CollaredTwapExecAlgorithm(ExecutionAlgorithm):
    """Event-driven, fee-aware collared TWAP execution algorithm (`ExecAlgorithmId("COLLARED_TWAP")`)."""

    def __new__(
        cls,
        config: CollaredTwapExecAlgorithmConfig | None = None,
    ) -> CollaredTwapExecAlgorithm:
        effective_config = config or CollaredTwapExecAlgorithmConfig()
        return super().__new__(cls, effective_config)

    def __init__(
        self,
        config: CollaredTwapExecAlgorithmConfig | None = None,
    ) -> None:
        effective_config = config or CollaredTwapExecAlgorithmConfig()
        super().__init__(effective_config)
        self._algo_config = effective_config
        self._fee_schedule: IbkrProFeeSchedule = effective_config.fee_schedule
        self._tca_registry = getattr(effective_config, "tca_registry", None)
        self._schedules_by_primary: Dict[str, SliceScheduleState] = {}
        self._primary_by_child: Dict[str, str] = {}
        self._primary_by_timer: Dict[str, str] = {}
        self._primaries_by_symbol: Dict[str, Set[str]] = {}
        self._owner_thread_id: int = threading.get_ident()
        self._cached_clock: Any | None = None

    @property
    def fee_schedule(self) -> IbkrProFeeSchedule:
        return self._fee_schedule

    def _is_owner_thread(self) -> bool:
        return threading.get_ident() == getattr(
            self, "_owner_thread_id", threading.get_ident()
        )

    def _safe_clock(self) -> Any | None:
        if not self._is_owner_thread():
            return None
        try:
            clk = getattr(self, "clock", None)
            if clk is not None:
                self._cached_clock = clk
                return clk
        except Exception:
            pass
        return self._cached_clock

    def on_start(self) -> None:
        self._safe_clock()

    def on_stop(self) -> None:
        self._cancel_all_timers()

    def on_reset(self) -> None:
        self._cancel_all_timers()
        self._schedules_by_primary.clear()
        self._primary_by_child.clear()
        self._primary_by_timer.clear()
        self._primaries_by_symbol.clear()

    def on_dispose(self) -> None:
        if self._is_owner_thread():
            self._cancel_all_timers()
            self._cached_clock = None
        self._schedules_by_primary.clear()
        self._primary_by_child.clear()
        self._primary_by_timer.clear()
        self._primaries_by_symbol.clear()

    def _cancel_all_timers(self) -> None:
        clk = self._safe_clock()
        if clk is None:
            return
        for timer_name in list(self._primary_by_timer.keys()):
            self._cancel_timer_safe(timer_name)

    def _cancel_timer_safe(self, timer_name: str) -> None:
        if not timer_name:
            return
        clk = self._safe_clock()
        if clk is None:
            return
        try:
            timer_names_fn = getattr(clk, "timer_names", None)
            if callable(timer_names_fn):
                if timer_name in set(timer_names_fn()):
                    clk.cancel_timer(timer_name)
            elif hasattr(clk, "cancel_timer"):
                clk.cancel_timer(timer_name)
        except Exception:
            pass

    def _resolve_reference_price(
        self,
        state: SliceScheduleState,
        *,
        for_adverse_drop: bool = False,
    ) -> Decimal | None:
        from nautilus_trader.quant.execution_algorithms._market_price_resolver import (
            PriceProbeRequest,
        )
        from nautilus_trader.quant.execution_algorithms._market_price_resolver import PricePurpose
        from nautilus_trader.quant.execution_algorithms._market_price_resolver import (
            resolve_fresh_market_price,
        )

        cache = getattr(self, "cache", None)
        clock = getattr(self, "clock", None)
        if cache is None:
            return None
        now_ns = int(clock.timestamp_ns()) if clock is not None else 0
        purpose = PricePurpose.ADVERSE_DROP_GUARD if for_adverse_drop else PricePurpose.LIMIT_COLLAR
        return resolve_fresh_market_price(
            PriceProbeRequest(
                cache=cache,
                instrument_id=state.instrument_id,
                side=state.side,
                now_ns=now_ns,
                max_age_ns=state.quote_stale_ns,
                purpose=purpose,
            )
        )

    def _resolve_min_slice_shares(self, instrument_id: Any) -> int:
        venue_str = str(getattr(instrument_id, "venue", "") or "").strip().upper()
        if not venue_str and "." in str(instrument_id):
            venue_str = str(instrument_id).rsplit(".", 1)[-1].strip().upper()
        is_zero_comm = (
            not getattr(self._algo_config, "_explicit_fee_schedule", False)
            and venue_str == "ALPACA"
        ) or self._fee_schedule.min_order_fee_usd <= Decimal(0)
        return 1 if is_zero_comm else self._fee_schedule.breakeven_slice_shares

    def _build_schedule_state(self, order: Any) -> SliceScheduleState:
        exec_params = getattr(order, "exec_algorithm_params", None) or {}
        if not isinstance(exec_params, dict):
            exec_params = {}

        order_limit = _to_dec(getattr(order, "price", None), "0")
        worst_override = exec_params.get("worst_limit_price")
        if worst_override is not None and str(worst_override).strip() != "":
            cand_worst = _to_dec(worst_override, "0")
            if cand_worst > Decimal(0):
                worst_limit_px = (
                    min(order_limit, cand_worst)
                    if _is_buy_side(order.side) and order_limit > Decimal(0)
                    else (
                        max(order_limit, cand_worst)
                        if not _is_buy_side(order.side) and order_limit > Decimal(0)
                        else cand_worst
                    )
                )
            else:
                worst_limit_px = order_limit
        else:
            worst_limit_px = order_limit

        cache = getattr(self, "cache", None)
        instrument = None
        if cache is not None:
            try:
                instrument = cache.instrument(order.instrument_id)
            except Exception:
                instrument = None

        if instrument is not None:
            inst_tick = _to_dec(getattr(instrument, "price_increment", None), "0")
            tick_size: Decimal | None = inst_tick if inst_tick > Decimal(0) else None
            price_precision = int(getattr(instrument, "price_precision", 2) or 2)
            size_precision = int(getattr(instrument, "size_precision", 0) or 0)
        else:
            tick_size = rule_612_tick_size(worst_limit_px)
            price_precision = 4 if worst_limit_px < Decimal("1.00") else 2
            size_precision = 0

        horizon_secs = max(1.0, float(exec_params.get("horizon_secs") or self._algo_config.horizon_secs))
        interval_secs = max(1.0, float(exec_params.get("interval_secs") or self._algo_config.interval_secs))
        quote_stale_secs = max(0.1, float(exec_params.get("quote_stale_secs") or self._algo_config.quote_stale_secs))
        raw_collar_pct = exec_params.get("limit_collar_pct") or exec_params.get("collar_pct")
        collar_pct = _to_dec(raw_collar_pct, str(self._algo_config.default_collar_pct))
        raw_collar_atr = exec_params.get("limit_collar_atr") or exec_params.get("collar_atr")
        collar_atr = _to_dec(raw_collar_atr, str(self._algo_config.default_collar_atr))
        raw_atr = exec_params.get("atr")
        atr_dec = (
            _to_dec(raw_atr, "0")
            if raw_atr is not None and str(raw_atr).strip() != ""
            else None
        )
        raw_daily_atr = exec_params.get("daily_atr_14")
        daily_atr_dec = (
            _to_dec(raw_daily_atr, "0")
            if raw_daily_atr is not None and str(raw_daily_atr).strip() != ""
            else None
        )
        daily_atr_14 = (
            atr_dec
            if atr_dec is not None and atr_dec > Decimal(0)
            else (
                daily_atr_dec
                if daily_atr_dec is not None and daily_atr_dec > Decimal(0)
                else None
            )
        )

        total_qty = _to_dec(getattr(order, "quantity", None), "0")
        min_slice = self._resolve_min_slice_shares(order.instrument_id)
        exec_mode = str(
            exec_params.get("exec_algorithm") or ExecAlgorithm.COLLARED_TWAP.value
        ).strip().upper()
        n_target = max(1, int(round(horizon_secs / interval_secs)))
        if (
            exec_mode == ExecAlgorithm.DIRECT_COLLARED_LIMIT.value
            or total_qty < Decimal(str(2 * min_slice))
        ):
            n_eff = 1
        else:
            n_eff = max(1, min(n_target, int(total_qty // Decimal(str(min_slice)))))

        clk = self._safe_clock()
        horizon_end_ns: int | None = (
            int(clk.timestamp_ns()) + int(round(horizon_secs * 1_000_000_000))
            if clk is not None and horizon_secs > 0
            else None
        )
        primary_cid = str(order.client_order_id)
        sym = _normalize_symbol(order.instrument_id)
        return SliceScheduleState(
            primary_cid=primary_cid,
            instrument_id=order.instrument_id,
            symbol=sym,
            side=order.side,
            total_qty=total_qty,
            worst_limit_price=worst_limit_px,
            tick_size=tick_size,
            price_precision=price_precision,
            size_precision=size_precision,
            min_slice_shares=min_slice,
            target_slices=n_eff,
            interval_ns=int(round(interval_secs * 1_000_000_000)),
            collar_pct=collar_pct,
            collar_atr=collar_atr,
            daily_atr_14=daily_atr_14,
            quote_stale_ns=int(round(quote_stale_secs * 1_000_000_000)),
            horizon_end_ns=horizon_end_ns,
            timer_name=f"collared_twap_{primary_cid}",
            adverse_drop_floor_price=_parse_adverse_floor(exec_params),
        )

    def _schedule_next_interval(self, state: SliceScheduleState) -> None:
        clk = self._safe_clock()
        if clk is None or state.is_terminal:
            return
        self._cancel_timer_safe(state.timer_name)
        now_ns = int(clk.timestamp_ns())
        alert_ns = now_ns + state.interval_ns
        self._primary_by_timer[state.timer_name] = state.primary_cid
        clk.set_time_alert_ns(
            name=state.timer_name,
            alert_time_ns=alert_ns,
            allow_past=True,
        )

    def _cleanup_schedule(self, primary_cid: str) -> None:
        state = self._schedules_by_primary.pop(primary_cid, None)
        if state is None:
            return
        self._primary_by_timer.pop(state.timer_name, None)
        self._cancel_timer_safe(state.timer_name)
        for ch_cid in state.child_cids:
            self._primary_by_child.pop(ch_cid, None)
        sym_set = self._primaries_by_symbol.get(state.symbol)
        if sym_set is not None:
            sym_set.discard(primary_cid)
            if not sym_set:
                self._primaries_by_symbol.pop(state.symbol, None)

    def _resolve_gate_reference_price(self, state: SliceScheduleState) -> Decimal | None:
        """Strict-freshness gate reference price (`Mid` -> `Trade` -> `Bar`), fail-closed on stale ticks."""
        return self._resolve_reference_price(state, for_adverse_drop=False)

    def _resolve_bounded_primary_price(
        self,
        state: SliceScheduleState,
        *,
        cur_px: Decimal,
        dyn_px: Decimal | None,
    ) -> Decimal | None:
        """Returns the collar-bounded price for direct `primary` submission, or `None` if unchanged."""
        is_buy = _is_buy_side(state.side)
        candidate: Decimal | None = dyn_px

        quantized_worst = state._quantize_for_side(state.worst_limit_price)
        if candidate is None and quantized_worst > Decimal(0):
            if (is_buy and cur_px > quantized_worst) or (not is_buy and (cur_px <= Decimal(0) or cur_px < quantized_worst)):
                candidate = quantized_worst

        gate_ref_px = self._resolve_gate_reference_price(state)
        if gate_ref_px is not None and gate_ref_px > Decimal(0):
            gate_px = state.compute_slice_limit_price(gate_ref_px)
            if gate_px is not None and gate_px > Decimal(0):
                effective = candidate if candidate is not None else cur_px
                if (is_buy and (effective <= Decimal(0) or gate_px < effective)) or (not is_buy and (effective <= Decimal(0) or gate_px > effective)):
                    candidate = gate_px

        if candidate is not None and cur_px > Decimal(0):
            candidate = min(candidate, cur_px) if is_buy else max(candidate, cur_px)
            candidate = state._quantize_for_side(candidate)
        elif candidate is None and cur_px >= Decimal("1.00"):
            q_cur = state._quantize_for_side(cur_px)
            if q_cur != cur_px:
                candidate = q_cur

        return candidate

    def _log_tca_warning(self, message: str) -> None:
        try:
            self.log.warning(message)
        except Exception:
            logger.warning("%s", message)

    def _record_primary_arrival_tca(self, state: SliceScheduleState, primary: Any, limit_px: Decimal) -> None:
        if self._tca_registry is None:
            return
        try:
            clk = self._safe_clock()
            now_ns = int(clk.timestamp_ns()) if clk is not None and hasattr(clk, "timestamp_ns") else 0
            self._tca_registry.record_decision(
                state.primary_cid,
                DecisionTcaContext(
                    parent_original_qty=state.total_qty,
                    order_type="LIMIT",
                    limit_price=limit_px if limit_px > Decimal(0) else None,
                    slice_index=state.slice_index + 1,
                ),
            )
            arrival_ctx = build_arrival_context_from_cache(
                getattr(self, "cache", None),
                state.instrument_id,
                now_ns=now_ns,
                side=state.side,
                order_type="LIMIT",
                limit_price=limit_px if limit_px > Decimal(0) else None,
            )
            self._tca_registry.record_arrival(state.primary_cid, arrival_ctx)
        except Exception as exc:
            self._log_tca_warning(
                f"Best-effort primary TCA recording failed for {state.primary_cid}: {exc}"
            )

    def _cancel_order_if_open(self, ord_obj: object | None) -> None:
        if ord_obj is not None and not getattr(ord_obj, "is_closed", False):
            self.cancel_order(ord_obj)

    def _deny_or_cancel_primary(self, primary: object, reason: str) -> None:
        if primary is None or bool(getattr(primary, "is_closed", False)):
            return
        status = getattr(primary, "status", None)
        if status in (OrderStatus.INITIALIZED, OrderStatus.RELEASED):
            self.deny_order(primary, reason)
        elif self._is_cancelable_order(primary):
            self.cancel_order(primary)

    def _schedule_abort_cancel_watchdog(self, state: SliceScheduleState) -> None:
        clk = self._safe_clock()
        if clk is None or not state.cancel_requested:
            return
        self._cancel_timer_safe(state.timer_name)
        now_ns = int(clk.timestamp_ns())
        delay_ns = min(max(1_000_000_000, state.interval_ns), _ABORT_WATCHDOG_MAX_NS)
        self._primary_by_timer[state.timer_name] = state.primary_cid
        clk.set_time_alert_ns(
            name=state.timer_name,
            alert_time_ns=now_ns + delay_ns,
            allow_past=True,
        )

    def _drive_abort_child_cancel(self, state: SliceScheduleState, child_cid: str) -> None:
        cache = getattr(self, "cache", None)
        child = cache.order(ClientOrderId(child_cid)) if (child_cid and cache is not None) else None
        if child is None or bool(getattr(child, "is_closed", False)):
            self._primary_by_child.pop(child_cid, None)
            if state.active_child_cid == child_cid:
                state.clear_active_child()
            self._cleanup_schedule(state.primary_cid)
            self._deny_held_primary_if_open(
                state.primary_cid,
                f"CollaredTwap aborted schedule after child {child_cid} closed",
            )
            return
        retries = state.record_abort_cancel_retry()
        if retries <= _MAX_ABORT_CANCEL_RETRIES:
            self._log_tca_warning(
                f"CollaredTwap abort watchdog retrying cancel for child {child_cid} "
                f"(attempt {retries}/{_MAX_ABORT_CANCEL_RETRIES})"
            )
            if not bool(getattr(child, "is_pending_cancel", False)):
                self.cancel_order(child)
            self._schedule_abort_cancel_watchdog(state)
            return
        self._log_tca_warning(
            f"CRITICAL ABORT_CHILD_CANCEL_RETRIES_EXHAUSTED for {state.symbol} "
            f"child={child_cid} primary={state.primary_cid}; denying held primary fail-closed"
        )
        self._cleanup_schedule(state.primary_cid)
        self._deny_held_primary_if_open(
            state.primary_cid,
            f"CollaredTwap child {child_cid} cancel retries exhausted during abort",
        )

    def _adverse_drop_verdict(self, state: SliceScheduleState) -> tuple[str, str | None]:
        if state.adverse_drop_floor_price is None or not _is_buy_side(state.side):
            return "CLEAR", None
        ref_px = self._resolve_reference_price(state, for_adverse_drop=True)
        if ref_px is not None and ref_px > Decimal(0):
            if ref_px >= state.adverse_drop_floor_price:
                return "CLEAR", None
            return "BREACHED", f"INTRADAY_ADVERSE_DROP_ABORT[BREACHED] {state.symbol}: ref_px={ref_px} < floor={state.adverse_drop_floor_price}"
        return "DATA_UNAVAILABLE", f"INTRADAY_ADVERSE_DROP_ABORT[DATA_UNAVAILABLE] {state.symbol}: ref_px={ref_px} < floor={state.adverse_drop_floor_price}"

    def _abort_if_adverse_drop(self, state: SliceScheduleState, primary: object, *, allow_defer: bool = False) -> bool:
        status, reason = self._adverse_drop_verdict(state)
        if status == "CLEAR" or reason is None:
            return False
        if status == "DATA_UNAVAILABLE" and allow_defer:
            self._log_tca_warning(f"CollaredTwap deferring slice on transient missing quote: {reason}")
            self._schedule_next_interval(state)
            return True
        self._log_tca_warning(reason)
        active_child_cid = state.active_child_cid
        state.mark_canceled()
        self._primary_by_timer.pop(state.timer_name, None)
        self._cancel_timer_safe(state.timer_name)
        cache = getattr(self, "cache", None)
        child = cache.order(ClientOrderId(active_child_cid)) if (active_child_cid and cache is not None) else None
        if child is not None and not bool(getattr(child, "is_closed", False)):
            self._cancel_order_if_open(child)
            self._schedule_abort_cancel_watchdog(state)
            return True
        self._cleanup_schedule(state.primary_cid)
        self._deny_or_cancel_primary(primary, reason)
        return True

    def _is_slice_aborted_or_done(self, state: SliceScheduleState, primary: object, *, allow_defer: bool = False) -> bool:
        return state.is_terminal or self._abort_if_adverse_drop(state, primary, allow_defer=allow_defer)

    def _refresh_primary_from_cache(self, primary: object, primary_cid: str) -> object:
        if (cache := getattr(self, "cache", None)) is None:
            return primary
        refreshed = cache.order(getattr(primary, "client_order_id", None) or ClientOrderId(primary_cid))
        return refreshed if refreshed is not None else primary

    def _apply_final_primary_price(self, state: SliceScheduleState, primary: object) -> tuple[object, Decimal]:
        final_limit_px = _to_dec(getattr(primary, "price", None), "0")
        if not hasattr(primary, "price"):
            return primary, final_limit_px
        cur_price_obj = getattr(primary, "price", None)
        cur_px = _to_dec(cur_price_obj, "0")
        target_px = self._resolve_bounded_primary_price(state, cur_px=cur_px, dyn_px=state.compute_slice_limit_price(self._resolve_reference_price(state)))
        if target_px is not None and target_px > Decimal(0) and getattr(primary, "status", None) in (OrderStatus.INITIALIZED, OrderStatus.RELEASED):
            new_price = _format_price(target_px, state.price_precision)
            if cur_price_obj is None or new_price != cur_price_obj:
                self.modify_order_in_place(primary, price=new_price)
                primary = self._refresh_primary_from_cache(primary, state.primary_cid)
            final_limit_px = _to_dec(getattr(primary, "price", None), str(target_px))
        return primary, final_limit_px

    def _submit_final_primary(self, state: SliceScheduleState, primary: Any) -> None:
        if self._abort_if_adverse_drop(state, primary):
            return
        primary, final_limit_px = self._apply_final_primary_price(state, primary)
        self._record_primary_arrival_tca(state, primary, final_limit_px)
        state.mark_completed()
        self._primary_by_timer.pop(state.timer_name, None)
        self._cancel_timer_safe(state.timer_name)
        self.submit_order(primary)

    def _is_final_slice(self, state: SliceScheduleState, rem_qty: Decimal) -> bool:
        clk = self._safe_clock()
        horizon_expired = state.horizon_end_ns is not None and clk is not None and int(clk.timestamp_ns()) >= state.horizon_end_ns
        return horizon_expired or state.slice_index >= (state.target_slices - 1) or rem_qty < Decimal(str(2 * state.min_slice_shares))

    def _spawn_or_advance_slice(self, state: SliceScheduleState, primary: Any) -> None:
        if state.is_terminal:
            return
        if primary is None or getattr(primary, "is_closed", False) or (rem_qty := _to_dec(getattr(primary, "leaves_qty", None), "0")) <= Decimal(0):
            state.mark_completed()
            self._cleanup_schedule(state.primary_cid)
            return
        is_final = self._is_final_slice(state, rem_qty)
        if self._abort_if_adverse_drop(state, primary, allow_defer=not is_final):
            return
        if is_final:
            self._submit_final_primary(state, primary)
            return
        ref_px = self._resolve_reference_price(state)
        dyn_px = None if (ref_px is None or ref_px <= Decimal(0)) else state.compute_slice_limit_price(ref_px)
        if dyn_px is None:
            self._schedule_next_interval(state)
            return
        clk = self._safe_clock()

        gate_ref_px = self._resolve_gate_reference_price(state)
        if gate_ref_px is not None and gate_ref_px > Decimal(0):
            gate_px = state.compute_slice_limit_price(gate_ref_px)
            if gate_px is not None and gate_px > Decimal(0):
                dyn_px = (
                    min(dyn_px, gate_px)
                    if _is_buy_side(state.side)
                    else max(dyn_px, gate_px)
                )

        slice_qty = state.compute_next_slice_qty(rem_qty, is_final=False)
        if slice_qty >= rem_qty:
            self._submit_final_primary(state, primary)
            return

        child = self.spawn_limit(
            primary,
            quantity=_format_quantity(slice_qty, state.size_precision),
            price=_format_price(dyn_px, state.price_precision),
            time_in_force=TimeInForce.DAY,
            reduce_only=bool(getattr(primary, "is_reduce_only", False)),
            tags=getattr(primary, "tags", None),
            reduce_primary=True,
        )
        child_cid = str(child.client_order_id)
        state.record_spawned_child(child_cid)
        self._primary_by_child[child_cid] = state.primary_cid
        if self._tca_registry is not None:
            try:
                now_ns = int(clk.timestamp_ns()) if clk is not None and hasattr(clk, "timestamp_ns") else 0
                child_arrival = build_arrival_context_from_cache(
                    getattr(self, "cache", None),
                    state.instrument_id,
                    now_ns=now_ns,
                    side=state.side,
                    order_type="LIMIT",
                    limit_price=dyn_px,
                )
                self._tca_registry.propagate_parent_to_child(
                    state.primary_cid,
                    child_cid,
                    slice_index=state.slice_index + 1,
                    arrival_ctx=child_arrival,
                    child_limit_price=dyn_px,
                    child_order_type="LIMIT",
                    parent_original_qty=state.total_qty,
                )
            except Exception as exc:
                self._log_tca_warning(
                    f"Best-effort child slice TCA recording failed for {child_cid} "
                    f"(parent={state.primary_cid}): {exc}"
                )
        self.submit_order(child)
        self._schedule_next_interval(state)

    def on_order(self, order: Any) -> None:
        if order is None:
            return
        if _is_market_order(order):
            self.deny_order(
                order,
                "UNCOLLARED_MARKET_ENTRY_DENIED: CollaredTwapExecAlgorithm requires a collared LimitOrder",
            )
            return

        state = self._build_schedule_state(order)
        if state.worst_limit_price <= Decimal(0):
            self.deny_order(
                order,
                "INVALID_LIMIT_PRICE: CollaredTwapExecAlgorithm requires positive limit price",
            )
            return

        if self._tca_registry is not None:
            try:
                self._tca_registry.record_decision(
                    state.primary_cid,
                    DecisionTcaContext(parent_original_qty=state.total_qty),
                )
            except Exception as exc:
                self._log_tca_warning(
                    f"Best-effort parent TCA decision recording failed for {state.primary_cid}: {exc}"
                )

        if state.target_slices <= 1:
            self._submit_final_primary(state, order)
            return

        self._schedules_by_primary[state.primary_cid] = state
        self._primaries_by_symbol.setdefault(state.symbol, set()).add(state.primary_cid)
        self._spawn_or_advance_slice(state, order)

    def _handle_active_child_on_timer(self, state: Any, cache: Any) -> bool:
        """Inspect active child on timer tick; return True if timer handled (no new slice yet)."""
        if state.active_child_cid is None:
            return False
        child = cache.order(ClientOrderId(state.active_child_cid)) if cache is not None else None
        if child is not None:
            is_open = bool(getattr(child, "is_open", False))
            if bool(getattr(child, "is_pending_cancel", False)) or (
                bool(getattr(child, "is_inflight", False)) and not is_open
            ):
                self._schedule_next_interval(state)
                return True
            if is_open:
                state.mark_waiting_for_cancel()
                self.cancel_order(child)
                return True
            if not bool(getattr(child, "is_closed", False)):
                self._schedule_next_interval(state)
                return True
        self._primary_by_child.pop(state.active_child_cid, None)
        state.clear_active_child()
        return False

    def on_time_event(self, event: Any) -> None:
        timer_name = str(getattr(event, "name", "") or "")
        primary_cid = self._primary_by_timer.pop(timer_name, None)
        state = self._schedules_by_primary.get(primary_cid) if primary_cid else None
        if not primary_cid or state is None:
            return
        if state.cancel_requested:
            if state.active_child_cid is not None:
                self._drive_abort_child_cancel(state, state.active_child_cid)
            else:
                self._cleanup_schedule(primary_cid)
                self._deny_held_primary_if_open(primary_cid, "CollaredTwap abort watchdog finalizing primary")
            return
        if state.is_terminal:
            return
        cache = getattr(self, "cache", None)
        primary = cache.order(ClientOrderId(primary_cid)) if cache is not None else None
        if primary is None or getattr(primary, "is_closed", False):
            self._cleanup_schedule(primary_cid)
            return
        if self._handle_active_child_on_timer(state, cache):
            return
        self._spawn_or_advance_slice(state, primary)

    def _deny_held_primary_if_open(self, primary_cid: str, reason: str) -> None:
        cache = getattr(self, "cache", None)
        if cache is None or not primary_cid:
            return
        primary = cache.order(ClientOrderId(primary_cid))
        if primary is None or bool(getattr(primary, "is_closed", False)):
            return
        status = getattr(primary, "status", None)
        if status in (OrderStatus.INITIALIZED, OrderStatus.RELEASED):
            self.deny_order(primary, reason)
        elif self._is_cancelable_order(primary):
            self.cancel_order(primary)

    def on_order_canceled(self, event: Any) -> None:
        cid = str(getattr(event, "client_order_id", "") or "")
        if not cid:
            return

        if cid in self._schedules_by_primary:
            state = self._schedules_by_primary[cid]
            state.mark_canceled()
            self._cancel_active_child(state)
            self._cleanup_schedule(cid)
            return

        primary_cid = self._primary_by_child.pop(cid, None)
        if not primary_cid:
            return
        state = self._schedules_by_primary.get(primary_cid)
        if state is None:
            return
        if state.active_child_cid == cid:
            state.clear_active_child()
        if state.is_terminal:
            self._deny_held_primary_if_open(
                primary_cid,
                f"CollaredTwap child slice {cid} canceled during aborted schedule",
            )
            self._cleanup_schedule(primary_cid)
            return

        cache = getattr(self, "cache", None)
        primary = cache.order(ClientOrderId(primary_cid)) if cache is not None else None
        if primary is None or getattr(primary, "is_closed", False):
            self._cleanup_schedule(primary_cid)
            return

        state.advance_slice()
        self._spawn_or_advance_slice(state, primary)

    def on_order_cancel_rejected(self, event: Any) -> None:
        cid = str(getattr(event, "client_order_id", "") or "")
        if not cid:
            return

        if cid in self._schedules_by_primary:
            state = self._schedules_by_primary[cid]
            state.clear_waiting_for_cancel()
            if state.is_terminal:
                cache = getattr(self, "cache", None)
                primary = cache.order(ClientOrderId(cid)) if cache is not None else None
                if primary is None or bool(getattr(primary, "is_closed", False)):
                    self._cleanup_schedule(cid)
            return

        primary_cid = self._primary_by_child.get(cid)
        if not primary_cid:
            return
        state = self._schedules_by_primary.get(primary_cid)
        if state is None:
            return
        if state.active_child_cid == cid:
            state.clear_waiting_for_cancel()

        cache = getattr(self, "cache", None)
        primary = cache.order(ClientOrderId(primary_cid)) if cache is not None else None
        if primary is None or bool(getattr(primary, "is_closed", False)):
            self._cleanup_schedule(primary_cid)
            return

        child = cache.order(ClientOrderId(cid)) if cache is not None else None
        if state.is_terminal:
            self._drive_abort_child_cancel(state, cid)
            return

        if child is not None and not bool(getattr(child, "is_closed", False)):
            # Child is still open/working on the venue after cancel rejection; reschedule next check.
            self._schedule_next_interval(state)
            return

        self._primary_by_child.pop(cid, None)
        if state.active_child_cid == cid:
            state.clear_active_child()
        if _to_dec(getattr(primary, "leaves_qty", None), "0") <= Decimal(0):
            self._cleanup_schedule(primary_cid)
            return
        state.advance_slice()
        self._spawn_or_advance_slice(state, primary)

    def on_order_filled(self, event: Any) -> None:
        cid = str(getattr(event, "client_order_id", "") or "")
        if not cid:
            return

        if cid in self._schedules_by_primary:
            cache = getattr(self, "cache", None)
            primary = cache.order(ClientOrderId(cid)) if cache is not None else None
            if primary is None or _to_dec(getattr(primary, "leaves_qty", None), "0") <= Decimal(0):
                self._cleanup_schedule(cid)
            return

        primary_cid = self._primary_by_child.get(cid)
        if not primary_cid:
            return
        state = self._schedules_by_primary.get(primary_cid)
        if state is None:
            return
        cache = getattr(self, "cache", None)
        child = cache.order(ClientOrderId(cid)) if cache is not None else None
        child_leaves = (
            _to_dec(getattr(child, "leaves_qty", None), "0")
            if child is not None
            else Decimal(0)
        )
        if child_leaves > Decimal(0) and bool(getattr(child, "is_open", False)):
            return

        was_waiting = False
        self._primary_by_child.pop(cid, None)
        if state.active_child_cid == cid:
            was_waiting = state.clear_active_child()
        if state.is_terminal:
            self._deny_held_primary_if_open(
                primary_cid,
                f"CollaredTwap child slice {cid} filled on completed/canceled schedule",
            )
            self._cleanup_schedule(primary_cid)
            return

        primary = cache.order(ClientOrderId(primary_cid)) if cache is not None else None
        if primary is None or _to_dec(getattr(primary, "leaves_qty", None), "0") <= Decimal(0):
            self._cleanup_schedule(primary_cid)
            return

        state.advance_slice()
        if was_waiting:
            self._spawn_or_advance_slice(state, primary)
        elif state.timer_name not in self._primary_by_timer:
            self._schedule_next_interval(state)

    def on_order_denied(self, event: Any) -> None:
        self._handle_child_or_parent_failure(event, terminal_abort=True)

    def on_order_rejected(self, event: Any) -> None:
        self._handle_child_or_parent_failure(event, terminal_abort=True)

    def on_order_expired(self, event: Any) -> None:
        self._handle_child_or_parent_failure(event, terminal_abort=False)

    def _handle_child_or_parent_failure(
        self,
        event: Any,
        *,
        terminal_abort: bool,
    ) -> None:
        cid = str(getattr(event, "client_order_id", "") or "")
        if not cid:
            return
        if cid in self._schedules_by_primary:
            state = self._schedules_by_primary[cid]
            state.mark_canceled()
            self._cancel_active_child(state)
            self._cleanup_schedule(cid)
            return

        primary_cid = self._primary_by_child.pop(cid, None)
        if not primary_cid:
            return
        state = self._schedules_by_primary.get(primary_cid)
        if state is None:
            return
        if state.active_child_cid == cid:
            state.clear_active_child()

        if terminal_abort or state.is_terminal:
            state.mark_canceled()
            self._cleanup_schedule(primary_cid)
            self._deny_held_primary_if_open(
                primary_cid,
                f"CollaredTwap child slice {cid} aborted ({'terminal' if terminal_abort else 'canceled'})",
            )
            return

        cache = getattr(self, "cache", None)
        primary = cache.order(ClientOrderId(primary_cid)) if cache is not None else None
        if primary is None or getattr(primary, "is_closed", False):
            self._cleanup_schedule(primary_cid)
            return
        state.advance_slice()
        self._spawn_or_advance_slice(state, primary)

    @staticmethod
    def _is_cancelable_order(order_obj: Any) -> bool:
        if order_obj is None:
            return False
        if bool(getattr(order_obj, "is_closed", False)):
            return False
        if bool(getattr(order_obj, "is_pending_cancel", False)):
            return False
        status = getattr(order_obj, "status", None)
        if status == OrderStatus.INITIALIZED:
            return False
        status_str = str(status or "").upper()
        if "." in status_str:
            status_str = status_str.rsplit(".", 1)[-1]
        if status_str in {
            "INITIALIZED",
            "PENDING_CANCEL",
            "DENIED",
            "REJECTED",
            "CANCELED",
            "CANCELLED",
            "EXPIRED",
            "FILLED",
            "VOIDED",
        }:
            return False
        return bool(
            getattr(order_obj, "is_open", False)
            or getattr(order_obj, "is_inflight", False)
            or status_str in {"SUBMITTED", "ACCEPTED", "TRIGGERED", "PENDING_UPDATE", "PARTIALLY_FILLED"}
        )

    def _cancel_active_child(self, state: SliceScheduleState) -> None:
        cache = getattr(self, "cache", None)
        if cache is None:
            return
        sent_cids: Set[str] = set()
        if state.active_child_cid:
            child = cache.order(ClientOrderId(state.active_child_cid))
            if self._is_cancelable_order(child):
                sent_cids.add(state.active_child_cid)
                self.cancel_order(child)
        try:
            spawned = cache.orders_for_exec_spawn(ClientOrderId(state.primary_cid)) or ()
        except Exception:
            spawned = ()
        for order_obj in spawned:
            cid = str(getattr(order_obj, "client_order_id", "") or "")
            if cid == state.primary_cid or cid in sent_cids:
                continue
            if self._is_cancelable_order(order_obj):
                if cid:
                    sent_cids.add(cid)
                self.cancel_order(order_obj)

    def cancel_symbol_entries(self, symbol: str) -> int:
        """Cascade-cancels active slice timers and all open/in-flight entry orders for `symbol`."""
        norm_sym = _normalize_symbol(symbol)
        if not norm_sym:
            return 0
        primary_cids = list(self._primaries_by_symbol.get(norm_sym, ()))
        canceled = 0
        canceled_cids: Set[str] = set()
        cache = getattr(self, "cache", None)

        for primary_cid in primary_cids:
            state = self._schedules_by_primary.get(primary_cid)
            if state is not None:
                state.mark_canceled()
                self._cancel_timer_safe(state.timer_name)
                self._primary_by_timer.pop(state.timer_name, None)
                self._cancel_active_child(state)
                if state.active_child_cid:
                    canceled_cids.add(state.active_child_cid)
                canceled += 1
            if cache is not None:
                primary = cache.order(ClientOrderId(primary_cid))
                if self._is_cancelable_order(primary):
                    self.cancel_order(primary)
                    canceled_cids.add(primary_cid)
                    canceled += 1
                elif (
                    primary is not None
                    and not bool(getattr(primary, "is_closed", False))
                    and getattr(primary, "status", None)
                    in (OrderStatus.INITIALIZED, OrderStatus.RELEASED)
                ):
                    self.deny_order(
                        primary,
                        f"CollaredTwap symbol entry canceled for {norm_sym}",
                    )
                    canceled_cids.add(primary_cid)
                    canceled += 1
            self._cleanup_schedule(primary_cid)

        # Cancel all open and in-flight non-reduce_only entry orders for `symbol` regardless of
        # `exec_algorithm_id` (covering both `COLLARED_TWAP` and `DIRECT_COLLARED_LIMIT`).
        if cache is not None:
            candidates: List[Any] = []
            seen_keys: Set[str] = set()
            for fn_name in ("orders_open", "orders_inflight", "orders"):
                fn = getattr(cache, fn_name, None)
                if not callable(fn):
                    continue
                try:
                    ord_seq = fn() or ()
                except Exception:
                    continue
                for ord_obj in ord_seq:
                    cid = str(getattr(ord_obj, "client_order_id", "") or "")
                    key = cid if cid else f"id:{id(ord_obj)}"
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)
                    candidates.append(ord_obj)

            for ord_obj in candidates:
                if _normalize_symbol(getattr(ord_obj, "instrument_id", "")) != norm_sym:
                    continue
                if not _is_entry_order_for_cancel(ord_obj):
                    continue
                cid = str(getattr(ord_obj, "client_order_id", "") or "")
                if cid and cid in canceled_cids:
                    continue
                if self._is_cancelable_order(ord_obj):
                    self.cancel_order(ord_obj)
                    if cid:
                        canceled_cids.add(cid)
                    canceled += 1

        return canceled
