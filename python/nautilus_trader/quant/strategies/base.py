"""Shared base classes and CollaredTwap / PreTradeRiskGate order routing helpers for pre-audited Nautilus v2 strategies."""

from __future__ import annotations

import logging
import math
import threading
import time
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import ROUND_CEILING
from decimal import ROUND_FLOOR
from decimal import Decimal
from typing import Any
from typing import Callable
from typing import Dict
from typing import List
from typing import Mapping
from typing import Sequence
from typing import Tuple
from zoneinfo import ZoneInfo

from quant_kernel.contracts import empirical_rank_quantile
from quant_kernel.contracts import rolling_atr

from nautilus_trader.common import OrderFactory
from nautilus_trader.model import AggregationSource
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import ExecAlgorithmId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import PriceType
from nautilus_trader.model import Quantity
from nautilus_trader.model import StrategyId
from nautilus_trader.model import TimeInForce
from nautilus_trader.quant.contracts.execution_seams import CancelDispatchOutcome
from nautilus_trader.quant.contracts.execution_seams import CancelFailureContext
from nautilus_trader.quant.contracts.execution_seams import CancelThreadContext
from nautilus_trader.quant.contracts.execution_seams import FreezeLatchRequest
from nautilus_trader.quant.contracts.execution_seams import PendingStopModify
from nautilus_trader.quant.contracts.execution_seams import PlanItemSyncDelta
from nautilus_trader.quant.contracts.execution_seams import ReentryLifecyclePolicy
from nautilus_trader.quant.contracts.execution_seams import StopModifyAckOutcome
from nautilus_trader.quant.contracts.execution_seams import StopModifyAckResult
from nautilus_trader.quant.contracts.execution_seams import StopModifyRollbackResult
from nautilus_trader.quant.contracts.execution_seams import StrategyGovernancePort
from nautilus_trader.quant.contracts.execution_seams import TelemetryActorGovernanceAdapter
from nautilus_trader.quant.contracts.execution_seams import UnboundGovernanceAdapter
from nautilus_trader.quant.contracts.models import ArchetypeStrategyConfig
from nautilus_trader.quant.contracts.models import ExecAlgorithm
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.contracts.models import TriggerPolicy
from nautilus_trader.quant.contracts.models import default_limit_collar_for_archetype
from nautilus_trader.quant.contracts.models import quantize_price_rule_612
from nautilus_trader.quant.contracts.models import rule_612_tick_size
from nautilus_trader.quant.execution_algorithms.collared_twap import COLLARED_TWAP_EXEC_ALGORITHM_ID
from nautilus_trader.quant.governance.bounded_collections import MAX_TRACKED_ORDER_HISTORY
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoDict
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoList
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoSet
from nautilus_trader.quant.governance.plan_gate_backend import ReentryPolicy
from nautilus_trader.quant.governance.tca_context import ArrivalTcaContext
from nautilus_trader.quant.governance.tca_context import DecisionTcaContext
from nautilus_trader.quant.governance.tca_context import OrderTcaContextRegistry
from nautilus_trader.quant.governance.tca_context import build_arrival_context_from_cache
from nautilus_trader.quant.governance.tca_context import capture_top_of_book
from nautilus_trader.quant.strategies.cancel_tracker import SafeCancelOrderTracker
from nautilus_trader.quant.strategies.protective_stop_manager import ProtectiveStopLifecycleManager
from nautilus_trader.quant.strategies.protective_stop_models import ModifyDispatchStatus
from nautilus_trader.quant.strategies.protective_stop_models import StopOrderSubmitReceipt
from nautilus_trader.quant.strategies.protective_stop_models import StopOrderSubmitSpec
from nautilus_trader.quant.strategies.safe_exit_machine import ExitOrderCompletionState
from nautilus_trader.quant.strategies.safe_exit_machine import MarketExitOrderRequest
from nautilus_trader.quant.strategies.safe_exit_machine import SafeExitInitiationRequest
from nautilus_trader.quant.strategies.safe_exit_machine import SafeExitSpec
from nautilus_trader.quant.strategies.safe_exit_machine import StopEventDisposition
from nautilus_trader.quant.strategies.safe_exit_machine import StrategyExitUrgency
from nautilus_trader.quant.strategies.safe_exit_machine import TwoPhaseSafeExitMachine
from nautilus_trader.quant.strategies.safe_exit_machine import normalize_external_order_claims
from nautilus_trader.quant.strategies.stop_modify_ack import PendingStopModifyTracker
from nautilus_trader.quant.strategies.stop_modify_ack import build_stop_modify_ack_command
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


logger = logging.getLogger(__name__)

TIMEFRAME_TO_BAR_SPEC: Dict[str, str] = {
    "1m": "1-MINUTE-LAST-EXTERNAL",
    "5m": "5-MINUTE-LAST-EXTERNAL",
    "15m": "15-MINUTE-LAST-EXTERNAL",
    "1h": "1-HOUR-LAST-EXTERNAL",
    "4h": "4-HOUR-LAST-EXTERNAL",
    "1d": "1-DAY-LAST-EXTERNAL",
    "1w": "1-WEEK-LAST-EXTERNAL",
}


def format_datainfra_bar_type(instrument_id: str | InstrumentId, bar_timeframe: str) -> BarType:
    """Formats a canonical Nautilus `BarType` for `instrument_id` and `bar_timeframe`."""
    inst_str = str(instrument_id).strip()
    tf = str(bar_timeframe).strip()
    spec = TIMEFRAME_TO_BAR_SPEC.get(tf)
    if spec is None:
        raise ValueError(
            f"Unsupported bar_timeframe '{bar_timeframe}', expected one of {tuple(TIMEFRAME_TO_BAR_SPEC)}"
        )
    return BarType.from_str(f"{inst_str}-{spec}")


def required_warmup_bars(lookback_window: int) -> int:
    """Computes the canonical historical warmup bar count `max(lookback_window * 3, 120)`."""
    if int(lookback_window) <= 0:
        raise ValueError(f"lookback_window must be > 0, got {lookback_window}")
    return max(int(lookback_window) * 3, 120)


def _to_decimal(val: Any, default: str = "0") -> Decimal:
    if val is None:
        return Decimal(default)
    if isinstance(val, Decimal):
        return val
    text = str(val).strip()
    if not text:
        return Decimal(default)
    token = text.split()[0]
    return Decimal(token)


class BaseArchetypeStrategyConfig(StrategyConfig):
    """Base `StrategyConfig` for pre-audited empirical-distribution-driven strategies."""

    ARCHETYPE_ID: StrategyArchetypeId = StrategyArchetypeId.TREND_MOMENTUM

    @classmethod
    def _resolve_strategy_id(
        cls,
        strategy_id: str | StrategyId | None,
        default_tag: str,
    ) -> StrategyId:
        if isinstance(strategy_id, StrategyId):
            return strategy_id
        if strategy_id:
            raw_sid = str(strategy_id).strip()
            if "-" not in raw_sid:
                if "_" in raw_sid:
                    head, tail = raw_sid.rsplit("_", 1)
                    raw_sid = f"{head}-{tail}" if head and tail else f"{raw_sid}-{default_tag}"
                else:
                    raw_sid = f"{raw_sid}-{default_tag}"
            return StrategyId(raw_sid)
        return StrategyId(f"{cls.ARCHETYPE_ID.value}-{default_tag}")

    def __new__(
        cls,
        instrument_id: str | InstrumentId,
        bar_timeframe: str = "15m",
        lookback_window: int = 30,
        fast_window: int = 5,
        slow_window: int = 20,
        entry_quantile_threshold: Decimal | float | str = Decimal("0.80"),
        exit_quantile_threshold: Decimal | float | str = Decimal("0.35"),
        atr_stop_multiplier: Decimal | float | str = Decimal("2.0"),
        trade_qty: Decimal | float | str = Decimal(100),
        plan_side: str | PlanSide = PlanSide.LONG,
        use_limit_orders: bool = True,
        submit_protective_stop: bool = False,
        execution_delay_bars: int = 0,
        exec_algorithm_id: str | ExecAlgorithmId | None = COLLARED_TWAP_EXEC_ALGORITHM_ID,
        execution_spec: ExecutionSpec | Mapping[str, Any] | None = None,
        daily_atr_14: Decimal | float | str | None = None,
        strategy_id: str | StrategyId | None = None,
        order_id_tag: str | None = None,
        manage_contingent_orders: bool = False,
        log_events: bool = True,
        log_commands: bool = True,
    ):
        _ = (
            execution_delay_bars,
            exec_algorithm_id,
            execution_spec,
            daily_atr_14,
        )
        inst_str = str(instrument_id).strip()
        sym_clean = inst_str.split(".", 1)[0].replace("/", "")
        default_tag = str(order_id_tag or sym_clean[:8] or "001")
        resolved_strategy_id = cls._resolve_strategy_id(strategy_id, default_tag)
        return super().__new__(
            cls,
            strategy_id=resolved_strategy_id,
            order_id_tag=default_tag,
            external_order_instrument_ids=normalize_external_order_claims(inst_str),
            manage_contingent_orders=manage_contingent_orders,
            log_events=log_events,
            log_commands=log_commands,
        )

    def __init__(
        self,
        instrument_id: str | InstrumentId,
        bar_timeframe: str = "15m",
        lookback_window: int = 30,
        fast_window: int = 5,
        slow_window: int = 20,
        entry_quantile_threshold: Decimal | float | str = Decimal("0.80"),
        exit_quantile_threshold: Decimal | float | str = Decimal("0.35"),
        atr_stop_multiplier: Decimal | float | str = Decimal("2.0"),
        trade_qty: Decimal | float | str = Decimal(100),
        plan_side: str | PlanSide = PlanSide.LONG,
        use_limit_orders: bool = True,
        submit_protective_stop: bool = False,
        execution_delay_bars: int = 0,
        exec_algorithm_id: str | ExecAlgorithmId | None = COLLARED_TWAP_EXEC_ALGORITHM_ID,
        execution_spec: ExecutionSpec | Mapping[str, Any] | None = None,
        daily_atr_14: Decimal | float | str | None = None,
        strategy_id: str | StrategyId | None = None,
        order_id_tag: str | None = None,
        manage_contingent_orders: bool = False,
        log_events: bool = True,
        log_commands: bool = True,
    ) -> None:
        inst_str = str(instrument_id).strip()
        self.archetype_contract = ArchetypeStrategyConfig(
            archetype_id=self.ARCHETYPE_ID,
            instrument_id=inst_str,
            bar_timeframe=str(bar_timeframe).strip(),
            lookback_window=int(lookback_window),
            fast_window=int(fast_window),
            slow_window=int(slow_window),
            entry_quantile_threshold=_to_decimal(entry_quantile_threshold),
            exit_quantile_threshold=_to_decimal(exit_quantile_threshold),
            atr_stop_multiplier=_to_decimal(atr_stop_multiplier),
        )
        self.instrument_id = InstrumentId.from_str(inst_str)
        self.bar_timeframe = self.archetype_contract.bar_timeframe
        self.bar_type = format_datainfra_bar_type(inst_str, self.bar_timeframe)
        self.execution_bar_timeframe = "1m"
        self.execution_bar_type = format_datainfra_bar_type(inst_str, "1m")
        self.lookback_window = self.archetype_contract.lookback_window
        self.fast_window = self.archetype_contract.fast_window
        self.slow_window = self.archetype_contract.slow_window
        self.entry_quantile_threshold = (
            self.archetype_contract.entry_quantile_threshold
        )
        self.exit_quantile_threshold = self.archetype_contract.exit_quantile_threshold
        self.atr_stop_multiplier = self.archetype_contract.atr_stop_multiplier
        self.trade_qty = _to_decimal(trade_qty, "100")
        if self.trade_qty <= Decimal(0):
            raise ValueError(f"trade_qty must be > 0, got {self.trade_qty}")
        self.plan_side = (
            plan_side
            if isinstance(plan_side, PlanSide)
            else PlanSide(str(plan_side).strip().lower())
        )
        self.use_limit_orders = bool(use_limit_orders)
        self.submit_protective_stop = bool(submit_protective_stop)
        self.execution_delay_bars = max(0, int(execution_delay_bars))
        if execution_spec is None:
            resolved_spec = ExecutionSpec(bar_timeframe=self.bar_timeframe)
        elif isinstance(execution_spec, ExecutionSpec):
            resolved_spec = execution_spec
        else:
            resolved_spec = ExecutionSpec.from_dict(
                execution_spec, default_bar_timeframe=self.bar_timeframe
            )
        self._execution_spec, self.reentry_lifecycle_policy = resolved_spec, ReentryLifecyclePolicy.SINGLE_CYCLE_LOCKED

        if exec_algorithm_id is None:
            self.exec_algorithm_id: ExecAlgorithmId | None = None
        elif isinstance(exec_algorithm_id, ExecAlgorithmId):
            self.exec_algorithm_id = exec_algorithm_id
        else:
            raw_ea = str(exec_algorithm_id).strip()
            self.exec_algorithm_id = ExecAlgorithmId(raw_ea) if raw_ea else None

        sym_clean = inst_str.split(".", 1)[0].replace("/", "")
        default_tag = str(order_id_tag or sym_clean[:8] or "001")
        self._resolved_order_id_tag: str = default_tag
        self._resolved_strategy_id: StrategyId = self._resolve_strategy_id(
            strategy_id,
            default_tag,
        )
        self._plan_risk_envelope: PlanRiskEnvelope | None = None
        self._plan_initial_stop_price: Decimal | None = None
        self._plan_max_risk_budget_usd: Decimal | None = None
        self._plan_item_id: str | None = None
        self._plan_id: str | None = None
        if daily_atr_14 is not None and str(daily_atr_14).strip() != "":
            try:
                d_atr_f = float(daily_atr_14)
            except (TypeError, ValueError):
                d_atr_f = 0.0
            if math.isfinite(d_atr_f) and d_atr_f > 0.0:
                d_atr = _to_decimal(daily_atr_14, "0")
                self._plan_daily_atr_14: Decimal | None = (
                    d_atr if d_atr > Decimal(0) else None
                )
            else:
                self._plan_daily_atr_14 = None
        else:
            self._plan_daily_atr_14 = None

    @property
    def required_warmup_bars(self) -> int:
        return required_warmup_bars(self.lookback_window)

    @classmethod
    def from_plan_item(
        cls,
        plan_item: PlanItemContract,
        use_limit_orders: bool = True,
        submit_protective_stop: bool = True,
        execution_delay_bars: int = 0,
    ) -> BaseArchetypeStrategyConfig:
        cfg = plan_item.strategy_config
        exec_spec = (
            plan_item.execution_spec
            or plan_item.risk_envelope.execution_spec
            or ExecutionSpec(bar_timeframe=cfg.bar_timeframe)
        )
        exec_algo_id: ExecAlgorithmId | None = (
            COLLARED_TWAP_EXEC_ALGORITHM_ID
            if exec_spec.exec_algorithm == ExecAlgorithm.COLLARED_TWAP
            else None
        )
        daily_atr = plan_item.daily_atr_14 or plan_item.risk_envelope.daily_atr_14
        instance = cls(
            instrument_id=cfg.instrument_id,
            bar_timeframe=cfg.bar_timeframe,
            lookback_window=cfg.lookback_window,
            fast_window=cfg.fast_window,
            slow_window=cfg.slow_window,
            entry_quantile_threshold=cfg.entry_quantile_threshold,
            exit_quantile_threshold=cfg.exit_quantile_threshold,
            atr_stop_multiplier=cfg.atr_stop_multiplier,
            trade_qty=plan_item.risk_envelope.target_qty,
            plan_side=plan_item.risk_envelope.side,
            use_limit_orders=use_limit_orders,
            submit_protective_stop=submit_protective_stop,
            execution_delay_bars=execution_delay_bars,
            exec_algorithm_id=exec_algo_id,
            execution_spec=exec_spec,
            daily_atr_14=daily_atr,
            strategy_id=plan_item.strategy_id if getattr(plan_item, "strategy_id", None) else None,
            order_id_tag=plan_item.symbol[:8],
        )
        instance._plan_risk_envelope = plan_item.risk_envelope
        instance._plan_initial_stop_price = plan_item.risk_envelope.initial_stop_price
        instance._plan_max_risk_budget_usd = plan_item.risk_envelope.max_risk_budget_usd
        instance._plan_daily_atr_14 = daily_atr
        instance._execution_spec = exec_spec
        instance._plan_item_id = str(plan_item.item_id)
        instance._plan_id = str(plan_item.plan_id)
        return instance


class BaseArchetypeStrategy(Strategy):
    """Base pre-audited Nautilus `Strategy` routing entries through `CollaredTwap` / `PreTradeRiskGate`."""

    def __new__(cls, config: BaseArchetypeStrategyConfig) -> BaseArchetypeStrategy:
        return super().__new__(cls, config)

    def __init__(self, config: BaseArchetypeStrategyConfig) -> None:
        super().__init__(config)
        self._owner_thread_id: int = threading.get_ident()
        self._archetype_config = config
        self._risk_envelope: PlanRiskEnvelope | None = getattr(config, "_plan_risk_envelope", None)
        self._highs: List[float] = []
        self._lows: List[float] = []
        self._raw_highs: List[float] = []
        self._raw_lows: List[float] = []
        self._cleaned_bar_extremes_by_ts_ns: Dict[int, Tuple[float, float]] = _BoundedFifoDict(MAX_TRACKED_ORDER_HISTORY)
        self._raw_bar_extremes_by_ts_ns: Dict[int, Tuple[float, float]] = _BoundedFifoDict(MAX_TRACKED_ORDER_HISTORY)
        self._closes: List[float] = []
        self._volumes: List[float] = []
        self._bar_ts_ns_window: List[int] = []
        self._trailing_stop_price: float | None = None
        self._submitted_order_ids: List[str] = _BoundedFifoList(MAX_TRACKED_ORDER_HISTORY)
        self._protective_stop_order_ids: List[str] = _BoundedFifoList(MAX_TRACKED_ORDER_HISTORY)
        self._pending_protective_stops: Dict[str, Dict[str, Any]] = {}
        self._active_protective_stops_by_inst: Dict[str, List[str]] = {}
        self._stop_orders_by_cid: Dict[str, Any] = {}
        self._stop_qty_by_cid: Dict[str, Decimal] = {}
        self._active_entry_orders_by_inst: Dict[str, Dict[str, Any]] = {}
        self._telemetry_actor_ref: Any | None = None
        self._last_bar_ts_ns: int = 0
        self._last_exec_bar_ts_ns: int = 0
        self._last_exec_close: float = 0.0
        self._last_exec_high: float = 0.0
        self._last_exec_low: float = 0.0
        self._peak_favorable_price: float | None = None
        self._armed_entry_signal: Dict[str, Any] | None = None
        self._avwap_session_date: date | None = None
        self._avwap_cum_pv: float = 0.0
        self._avwap_cum_vol: float = 0.0
        self._rth_cum_vol_date: date | None = None
        self._rth_cum_vol_today: float = 0.0
        self._rth_cum_vol_history_by_tod: Dict[int, List[float]] = {}
        self._daily_ohlc_date: date | None = None
        self._daily_cur_high: float = 0.0
        self._daily_cur_low: float = 0.0
        self._daily_cur_close: float = 0.0
        self._completed_daily_highs: List[float] = []
        self._completed_daily_lows: List[float] = []
        self._completed_daily_closes: List[float] = []
        self._last_tod_volume_quantile: float | None = None
        self._in_warmup: bool = False
        self._warmup_bar_count: int = 0
        self._warmup_loader: Callable[[], Sequence[Bar]] | None = None
        self._exit_only_mode: bool = False
        self._thesis_invalidated: bool = False
        self._pending_thesis_exit: bool = False
        self._pending_thesis_exit_reason: str = "THESIS_INVALIDATED_EXIT"
        self._tracked_signed_qty_by_inst: Dict[str, Decimal] = {}
        self._order_side_by_cid: Dict[str, Tuple[str, OrderSide]] = _BoundedFifoDict(MAX_TRACKED_ORDER_HISTORY)
        self._submitted_orders_by_cid: Dict[str, Any] = _BoundedFifoDict(MAX_TRACKED_ORDER_HISTORY)
        self._submitted_orders_audit: List[Any] = _BoundedFifoList(MAX_TRACKED_ORDER_HISTORY)
        self._cancel_tracker = SafeCancelOrderTracker(on_cancel_failure=self._on_cancel_failure_freeze)
        self._canceled_order_ids_audit: List[str] = self._cancel_tracker.terminal_canceled_audit
        self._audit_trail: List[Any] = _BoundedFifoList(MAX_TRACKED_ORDER_HISTORY)
        self._decision_traces: List[Any] = _BoundedFifoList(MAX_TRACKED_ORDER_HISTORY)
        self._managed_client_order_ids: set[str] = _BoundedFifoSet(MAX_TRACKED_ORDER_HISTORY)
        self._filled_order_ids: set[str] = _BoundedFifoSet(MAX_TRACKED_ORDER_HISTORY)
        self._processed_fill_keys: set[str] = _BoundedFifoSet(MAX_TRACKED_ORDER_HISTORY)
        self._pending_cross_thread_submits: List[Any] = []
        self._pending_cross_thread_cancels: List[Any] = []
        self._in_cancel_order_call, self._in_submit_order_call = False, False
        self._pending_reentrant_orders: List[Any] = []
        self._pending_reentrant_cancels: List[Any] = []
        self._last_stop_exit_ts_ns, self._post_warmup_bar_seq = 0, 0
        self._delayed_order_queue: List[Dict[str, Any]] = []
        self._flushing_delayed_orders = False
        self._cached_order_factory: OrderFactory | None = None
        self._cached_clock: Any | None = None
        self._cached_trader_registered, self._standalone_order_seq = False, 0
        self._denied_order_ids: set[str] = _BoundedFifoSet(MAX_TRACKED_ORDER_HISTORY)
        self._rejected_order_ids: set[str] = _BoundedFifoSet(MAX_TRACKED_ORDER_HISTORY)
        self._processed_terminal_events: set[Tuple[str, str]] = _BoundedFifoSet(MAX_TRACKED_ORDER_HISTORY)
        self._protective_stop_order_id: str | None = None
        self._protective_stop_qty: float = 0.0
        self._stop_price: float | None = (
            float(self._risk_envelope.initial_stop_price)
            if self._risk_envelope is not None and self._risk_envelope.initial_stop_price > Decimal(0)
            else None
        )
        self._entry_filled_qty: float = 0.0
        self._pending_protective_stop_sync: Tuple[float, float] | None = None
        self._deferred_protective_stop_submission: Tuple[float, float] | None = None
        self._deferred_protective_stop_by_cid: Dict[str, Dict[str, Any]] = {}
        self._deferred_protective_stop_groups: Dict[str, Dict[str, Any]] = {}
        self._replaced_protective_stop_cids: set[str] = _BoundedFifoSet(MAX_TRACKED_ORDER_HISTORY)
        self._instrument_halted: bool = False
        self._halted_by_inst: Dict[str, bool] = {}
        self._accepted_order_ids: set[str] = _BoundedFifoSet(MAX_TRACKED_ORDER_HISTORY)
        self._unconfirmed_stop_cids: set[str] = _BoundedFifoSet(MAX_TRACKED_ORDER_HISTORY)
        self._stop_submitted_bar_seq_by_cid: Dict[str, int] = _BoundedFifoDict(MAX_TRACKED_ORDER_HISTORY)
        self._venue_order_id_by_cid: Dict[str, Any] = _BoundedFifoDict(MAX_TRACKED_ORDER_HISTORY)
        self._stop_price_by_cid: Dict[str, float] = {}
        self._pending_stop_modify_tracker = PendingStopModifyTracker()
        self._governance: StrategyGovernancePort = UnboundGovernanceAdapter(
            cache_flag_writer=self._write_safe_exit_cache_flag
        )
        self._safe_exit_machine: TwoPhaseSafeExitMachine = TwoPhaseSafeExitMachine(
            host=self, governance=self._governance
        )
        self._stop_manager: ProtectiveStopLifecycleManager = ProtectiveStopLifecycleManager(host=self, governance=self._governance, safe_exit=self._safe_exit_machine)
        if self._stop_price is not None:
            self._stop_manager.registry.confirmed_stop_price = self._stop_price
        self._modified_orders_audit: List[Dict[str, Any]] = _BoundedFifoList(MAX_TRACKED_ORDER_HISTORY)
        self._reentry_lifecycle_policy: ReentryLifecyclePolicy = ReentryLifecyclePolicy(getattr(config, "reentry_lifecycle_policy", ReentryLifecyclePolicy.SINGLE_CYCLE_LOCKED))

    @property
    def _pending_safe_exits(self) -> Mapping[str, SafeExitSpec]:
        # W2-05 cleanup: retained read-only view for alpha_swing_execution.py:205
        return self._safe_exit_machine.pending_safe_exits_view

    @property
    def _active_exit_orders_by_inst(self) -> Mapping[str, str]:
        # W2-05 cleanup: retained read-only view for alpha_swing_execution.py:204
        return self._safe_exit_machine.active_exit_orders_view

    @property
    def instrument_id(self) -> InstrumentId:
        return self._archetype_config.instrument_id

    @property
    def _modified_orders(self) -> List[Dict[str, Any]]:
        return self._modified_orders_audit

    @property
    def _submitted_orders(self) -> List[Any]:
        return self._submitted_orders_audit

    @property
    def _canceled_orders(self) -> List[str]:
        return self._canceled_order_ids_audit

    @property
    def _canceled_order_ids(self) -> List[str]:
        return self._canceled_order_ids_audit

    @staticmethod
    def _event_get(event: Any, key: str, default: Any = None) -> Any:
        if isinstance(event, dict):
            return event.get(key, default)
        return getattr(event, key, default)

    def _is_owner_thread(self) -> bool:
        return threading.get_ident() == getattr(
            self, "_owner_thread_id", threading.get_ident()
        )

    @property
    def archetype_config(self) -> BaseArchetypeStrategyConfig:
        return self._archetype_config

    @property
    def risk_envelope(self) -> PlanRiskEnvelope | None:
        return self._risk_envelope

    @property
    def is_warmed_up(self) -> bool:
        return len(self._closes) >= self._archetype_config.lookback_window

    @property
    def warmup_bar_count(self) -> int:
        return self._warmup_bar_count

    @property
    def exit_only_mode(self) -> bool:
        return self._exit_only_mode

    @property
    def thesis_invalidated(self) -> bool:
        return self._thesis_invalidated

    def bind_warmup_loader(self, loader: Callable[[], Sequence[Bar]]) -> None:
        """Binds a zero-argument historical bar loader invoked automatically on `on_start()`."""
        self._warmup_loader = loader

    def warmup_historical_bars(self, bars: Sequence[Bar]) -> int:
        """
        Feeds historical bars chronologically into rolling indicator windows under `_in_warmup=True`
        without emitting any entry or exit orders.
        """
        if not bars:
            return 0
        sorted_bars = sorted(
            bars,
            key=lambda b: (
                int(getattr(b, "ts_event", 0) or getattr(b, "ts_init", 0) or 0),
                1 if b.bar_type == self._archetype_config.bar_type else 0,
            ),
        )
        fed_primary = 0
        prev_warmup = self._in_warmup
        self._in_warmup = True
        try:
            for b in sorted_bars:
                prev_last_ts = self._last_bar_ts_ns
                prev_len = len(self._closes)
                self.on_bar(b)
                if b.bar_type == self._archetype_config.bar_type and (
                    self._last_bar_ts_ns > prev_last_ts or len(self._closes) > prev_len
                ):
                    fed_primary += 1
                    self._warmup_bar_count += 1
        finally:
            self._in_warmup = prev_warmup
        return fed_primary

    def on_historical_data(self, data: Any) -> None:
        """Handles historical `Bar` callbacks from `request_bars` by routing through `warmup_historical_bars`."""
        if isinstance(data, Bar) or (
            hasattr(data, "bar_type") and hasattr(data, "close")
        ):
            self.warmup_historical_bars([data])

    def reset_rolling_windows(self) -> None:
        """Clears rolling bar and indicator windows when a flat strategy is re-warmed up."""
        self._highs.clear()
        self._lows.clear()
        self._raw_highs.clear()
        self._raw_lows.clear()
        self._closes.clear()
        self._volumes.clear()
        self._bar_ts_ns_window.clear()
        self._last_bar_ts_ns = 0
        self._last_exec_bar_ts_ns = 0
        self._last_exec_close = 0.0
        self._last_exec_high = 0.0
        self._last_exec_low = 0.0
        self._peak_favorable_price = None
        self._armed_entry_signal = None
        self._warmup_bar_count = 0
        self._daily_ohlc_date = None
        self._daily_cur_high = 0.0
        self._daily_cur_low = 0.0
        self._daily_cur_close = 0.0
        self._completed_daily_highs.clear()
        self._completed_daily_lows.clear()
        self._completed_daily_closes.clear()
        self._last_tod_volume_quantile = None

    def bind_dual_track_bar_extremes(
        self,
        *,
        cleaned_by_ts_ns: Mapping[Any, Tuple[float, float]] | None = None,
        raw_by_ts_ns: Mapping[Any, Tuple[float, float]] | None = None,
    ) -> None:
        """
        Binds dual-track bar extremes keyed by `(bar_type_str, ts_ns)` or `ts_ns`.

        Rolling indicators (`rolling_atr`, `vwap_anchor`) consume cleaned `(high, low)`,
        while stop-loss triggers inspect un-smoothed `(raw_high, raw_low)` to preserve
        1:1 backtest-to-live isomorphism with broker `STOP_MARKET` execution.
        """
        def _normalize_dt_key(raw_key: Any) -> Any:
            if isinstance(raw_key, tuple) and len(raw_key) == 2:
                return (str(raw_key[0]), int(raw_key[1]))
            return int(raw_key)

        cleaned_dict: Dict[Any, Tuple[float, float]] = {}
        if cleaned_by_ts_ns:
            for k, v in cleaned_by_ts_ns.items():
                cleaned_dict[_normalize_dt_key(k)] = (float(v[0]), float(v[1]))
        raw_dict: Dict[Any, Tuple[float, float]] = {}
        if raw_by_ts_ns:
            for k, v in raw_by_ts_ns.items():
                raw_dict[_normalize_dt_key(k)] = (float(v[0]), float(v[1]))
        self._cleaned_bar_extremes_by_ts_ns = cleaned_dict
        self._raw_bar_extremes_by_ts_ns = raw_dict

    def _current_bar_raw_low(
        self,
        fallback: float | None = None,
        *,
        is_primary: bool = True,
        bar_ts_ns: int | None = None,
        bar_type: Any | None = None,
    ) -> float:
        if not is_primary:
            if bar_ts_ns is not None and int(bar_ts_ns) > 0:
                raw_pair = (
                    self._raw_bar_extremes_by_ts_ns.get((str(bar_type), int(bar_ts_ns)))
                    if bar_type is not None
                    else None
                )
                if raw_pair is None:
                    raw_pair = self._raw_bar_extremes_by_ts_ns.get(int(bar_ts_ns))
                if raw_pair is not None:
                    return float(raw_pair[1])
            if fallback is not None:
                return float(fallback)
            return float(self._last_exec_low) if self._last_exec_low > 0.0 else 0.0
        if self._raw_lows:
            return float(self._raw_lows[-1])
        if fallback is not None:
            return float(fallback)
        return float(self._lows[-1]) if self._lows else 0.0

    def _current_bar_raw_high(
        self,
        fallback: float | None = None,
        *,
        is_primary: bool = True,
        bar_ts_ns: int | None = None,
        bar_type: Any | None = None,
    ) -> float:
        if not is_primary:
            if bar_ts_ns is not None and int(bar_ts_ns) > 0:
                raw_pair = (
                    self._raw_bar_extremes_by_ts_ns.get((str(bar_type), int(bar_ts_ns)))
                    if bar_type is not None
                    else None
                )
                if raw_pair is None:
                    raw_pair = self._raw_bar_extremes_by_ts_ns.get(int(bar_ts_ns))
                if raw_pair is not None:
                    return float(raw_pair[0])
            if fallback is not None:
                return float(fallback)
            return float(self._last_exec_high) if self._last_exec_high > 0.0 else 0.0
        if self._raw_highs:
            return float(self._raw_highs[-1])
        if fallback is not None:
            return float(fallback)
        return float(self._highs[-1]) if self._highs else 0.0

    def set_tracked_position_signed_qty(
        self,
        signed_qty: Decimal | float | str,
        instrument_id: InstrumentId | None = None,
    ) -> None:
        """Sets the fallback tracked signed position quantity for `instrument_id`."""
        target_inst = instrument_id or self._archetype_config.instrument_id
        inst_key = str(target_inst)
        qty_dec = _to_decimal(signed_qty, "0")
        if qty_dec == Decimal(0):
            self._tracked_signed_qty_by_inst.pop(inst_key, None)
        else:
            self._tracked_signed_qty_by_inst[inst_key] = qty_dec
        if inst_key == str(self._archetype_config.instrument_id):
            self._entry_filled_qty = float(abs(qty_dec))

    @property
    def trailing_stop_price(self) -> float | None:
        return self._trailing_stop_price

    @property
    def submitted_order_ids(self) -> List[str]:
        return list(self._submitted_order_ids)

    @property
    def submitted_orders(self) -> List[Any]:
        return [
            self._submitted_orders_by_cid[cid]
            for cid in self._submitted_order_ids
            if cid in self._submitted_orders_by_cid
        ]

    def _resolve_strategy_id_str(self) -> str:
        if self._is_owner_thread():
            try:
                sid = getattr(self, "id", None)
                if sid is not None:
                    return str(sid)
            except (AttributeError, RuntimeError, TypeError) as exc:
                logger.debug("Strategy id lookup skipped: %s", exc)
        resolved_sid = getattr(self._archetype_config, "_resolved_strategy_id", None)
        if resolved_sid is not None:
            return str(resolved_sid)
        return f"{self._archetype_config.ARCHETYPE_ID.value}-001"

    def _sync_engine_handles(self) -> None:
        if not self._is_owner_thread():
            return
        try:
            if getattr(self, "trader_id", None) is not None:
                self._cached_trader_registered = True
        except (AttributeError, RuntimeError) as exc:
            logger.debug("Skipping trader_id handle sync: %s", exc)
        try:
            of = getattr(self, "order_factory", None)
            if of is not None and self._cached_order_factory is None:
                self._cached_order_factory = of
        except (AttributeError, RuntimeError) as exc:
            logger.debug("Skipping order_factory handle sync: %s", exc)
        try:
            clk = getattr(self, "clock", None)
            if clk is not None:
                self._cached_clock = clk
        except (AttributeError, RuntimeError) as exc:
            logger.debug("Skipping clock handle sync: %s", exc)
        try:
            import asyncio

            self._owner_loop = asyncio.get_running_loop()
        except RuntimeError as exc:
            logger.debug("No running event loop during handle sync: %s", exc)

    def _get_order_factory(self) -> OrderFactory:
        if self._cached_order_factory is not None:
            return self._cached_order_factory
        if self._is_owner_thread():
            try:
                of = self.order_factory
                if of is not None:
                    self._cached_order_factory = of
                    try:
                        clk = getattr(self, "clock", None)
                        if clk is not None:
                            self._cached_clock = clk
                    except (AttributeError, RuntimeError) as exc:
                        logger.debug("Skipping clock cache during factory lookup: %s", exc)
                    return of
            except (AttributeError, RuntimeError) as exc:
                logger.debug("Order factory handle lookup failed: %s", exc)
        return self.order_factory

    _resolve_order_factory = _get_order_factory

    def _submit_order_safely(self, order: Any) -> None:
        cid = str(order.client_order_id)
        self._managed_client_order_ids.add(cid)
        self._submitted_orders_by_cid[cid] = order
        if order not in self._submitted_orders_audit:
            self._submitted_orders_audit.append(order)
        if not self._is_owner_thread():
            self._pending_cross_thread_submits.append(order)
            return
        if self._in_cancel_order_call or self._in_submit_order_call:
            self._pending_reentrant_orders.append(order)
            return
        self._sync_engine_handles()
        prev_in_submit = self._in_submit_order_call
        self._in_submit_order_call = True
        try:
            self.submit_order(order)
        except RuntimeError as exc:
            msg = str(exc).lower()
            if "already borrowed" in msg:
                self._pending_reentrant_orders.append(order)
                return
            if "not registered" not in msg:
                raise
        finally:
            self._in_submit_order_call = prev_in_submit
            if not self._in_submit_order_call:
                if self._pending_reentrant_cancels:
                    pending_cancels = list(self._pending_reentrant_cancels)
                    self._pending_reentrant_cancels.clear()
                    for queued_cancel in pending_cancels:
                        self._cancel_single_order_safely(queued_cancel)
                if not self._in_cancel_order_call and self._pending_reentrant_orders:
                    pending_orders = list(self._pending_reentrant_orders)
                    self._pending_reentrant_orders.clear()
                    for queued_order in pending_orders:
                        self._submit_order_safely(queued_order)

    def _flush_cross_thread_orders(self) -> None:
        if not self._is_owner_thread():
            return
        if (
            self._pending_cross_thread_cancels
            or self._pending_cross_thread_submits
        ) and (
            self._thesis_invalidated
            or self._safe_exit_machine.has_any_active
        ):
            sym = self._symbol_from_instrument_id(
                self._archetype_config.instrument_id
            )
            self._governance.begin_safe_exit(sym)
        while self._pending_cross_thread_cancels:
            order_or_cid = self._pending_cross_thread_cancels.pop(0)
            self._cancel_single_order_safely(order_or_cid)
        while self._pending_cross_thread_submits:
            order = self._pending_cross_thread_submits.pop(0)
            self._submit_order_safely(order)

    @property
    def protective_stop_order_ids(self) -> List[str]:
        return list(self._protective_stop_order_ids)

    def bind_telemetry_actor(self, telemetry_actor: Any) -> None:
        """Optionally binds a `PostgresTelemetryActor` reference for direct safe-exit / resize coordination."""
        self._telemetry_actor_ref = telemetry_actor
        self._governance = (
            TelemetryActorGovernanceAdapter(
                telemetry_actor, cache_flag_writer=self._write_safe_exit_cache_flag
            )
            if telemetry_actor is not None
            else UnboundGovernanceAdapter(cache_flag_writer=self._write_safe_exit_cache_flag)
        )
        self._safe_exit_machine.rebind_governance(self._governance)
        self._stop_manager.rebind_governance(self._governance)

    def _resolve_telemetry_actor(self) -> Any | None:
        return self._telemetry_actor_ref

    def _resolve_tca_registry(self) -> OrderTcaContextRegistry | None:
        actor = self._resolve_telemetry_actor()
        reg = getattr(actor, "tca_registry", None) if actor is not None else None
        return reg if isinstance(reg, OrderTcaContextRegistry) else None

    def _capture_clock_ns(self) -> int:
        if self._is_owner_thread():
            try:
                clk = getattr(self, "clock", None) or self._cached_clock
                if clk is not None and hasattr(clk, "timestamp_ns"):
                    return int(clk.timestamp_ns() or 0)
            except (AttributeError, RuntimeError, TypeError, ValueError) as exc:
                logger.debug("Clock timestamp capture skipped: %s", exc)
        return 0

    def _resolve_execution_spec(self) -> ExecutionSpec:
        env = self._risk_envelope or getattr(
            self._archetype_config, "_plan_risk_envelope", None
        )
        if env is not None and getattr(env, "execution_spec", None) is not None:
            return env.execution_spec
        cfg_spec = getattr(self._archetype_config, "_execution_spec", None)
        if isinstance(cfg_spec, ExecutionSpec):
            return cfg_spec
        return ExecutionSpec(bar_timeframe=self._archetype_config.bar_timeframe)

    def _resolve_daily_atr_14(self, reference_price: float | None = None) -> float:
        """Resolves `daily_atr_14` from the locked plan contract, falling back causally only when bars are daily/weekly."""
        _ = reference_price
        env = self._risk_envelope or getattr(
            self._archetype_config, "_plan_risk_envelope", None
        )
        if env is not None and getattr(env, "daily_atr_14", None) is not None:
            val = float(env.daily_atr_14)
            if val > 0.0 and math.isfinite(val):
                return val
        cfg_atr = getattr(self._archetype_config, "_plan_daily_atr_14", None)
        if cfg_atr is not None:
            val = float(cfg_atr)
            if val > 0.0 and math.isfinite(val):
                return val
        bar_tf = str(getattr(self._archetype_config, "bar_timeframe", "") or "").strip().lower()
        n = len(self._closes)
        if bar_tf in ("1d", "1w"):
            if n >= 2:
                slow_w = int(getattr(self._archetype_config, "slow_window", 0) or 0)
                fast_w = int(getattr(self._archetype_config, "fast_window", 0) or 0)
                base_w = slow_w if slow_w >= 2 else (fast_w if fast_w >= 2 else n)
                atr_win = max(2, min(base_w, n))
                causal_atr = rolling_atr(self._highs, self._lows, self._closes, atr_win)
                if causal_atr > 0.0 and math.isfinite(causal_atr):
                    return causal_atr
            elif n == 1 and len(self._highs) >= 1 and len(self._lows) >= 1:
                bar_range = max(0.0, float(self._highs[0]) - float(self._lows[0]))
                if bar_range > 0.0 and math.isfinite(bar_range):
                    return bar_range
            return 0.0

        # Priority 3a: Completed prior-day OHLC bars built causally as dates advance.
        if len(self._completed_daily_closes) >= 2:
            d_win = min(14, len(self._completed_daily_closes))
            daily_causal = rolling_atr(
                self._completed_daily_highs,
                self._completed_daily_lows,
                self._completed_daily_closes,
                d_win,
            )
            if daily_causal > 0.0 and math.isfinite(daily_causal):
                return daily_causal

        # Priority 3b: Intraday causal ATR scaled by sqrt(RTH bars per trading day)
        # derived strictly from bar_timeframe (e.g., for short <2-day backtests).
        step_secs_map = {
            "1m": 60.0,
            "5m": 300.0,
            "15m": 900.0,
            "1h": 3600.0,
            "4h": 14400.0,
        }
        step_secs = step_secs_map.get(bar_tf)
        if step_secs is None or step_secs <= 0.0:
            return 0.0
        rth_bars_per_day = max(1.0, (6.5 * 3600.0) / step_secs)
        scale = math.sqrt(rth_bars_per_day)
        if n >= 3:
            slow_w = int(getattr(self._archetype_config, "slow_window", 0) or 0)
            fast_w = int(getattr(self._archetype_config, "fast_window", 0) or 0)
            base_w = slow_w if slow_w >= 2 else (fast_w if fast_w >= 2 else n)
            causal_atr = rolling_atr(
                self._highs[:-1],
                self._lows[:-1],
                self._closes[:-1],
                max(2, min(base_w, n - 1)),
            )
            if causal_atr > 0.0 and math.isfinite(causal_atr):
                return causal_atr * scale
        elif n == 2:
            causal_atr = rolling_atr(self._highs, self._lows, self._closes, 2)
            if causal_atr > 0.0 and math.isfinite(causal_atr):
                return causal_atr * scale
        elif n == 1 and len(self._highs) >= 1 and len(self._lows) >= 1:
            bar_range = max(0.0, float(self._highs[0]) - float(self._lows[0]))
            if bar_range > 0.0 and math.isfinite(bar_range):
                return bar_range * scale
        return 0.0

    def _is_entry_past_valid_until(self, now_ts_ns: int | None = None) -> bool:
        env = self._risk_envelope or getattr(
            self._archetype_config, "_plan_risk_envelope", None
        )
        vu = getattr(env, "valid_until", None) if env is not None else None
        if vu is None:
            return False
        if isinstance(vu, datetime):
            vu_utc = vu if vu.tzinfo is not None else vu.replace(tzinfo=UTC)
            valid_until_ns = int(vu_utc.timestamp() * 1_000_000_000)
        elif isinstance(vu, (int, float)):
            valid_until_ns = int(vu)
        else:
            return False
        if valid_until_ns <= 0:
            return False

        eff_now_ns = int(now_ts_ns or 0)
        if eff_now_ns <= 0:
            eff_now_ns = max(self._last_exec_bar_ts_ns, self._last_bar_ts_ns)
        if eff_now_ns <= 0 and self._is_owner_thread():
            try:
                clk = getattr(self, "clock", None) or self._cached_clock
                if clk is not None and hasattr(clk, "timestamp_ns"):
                    eff_now_ns = int(clk.timestamp_ns() or 0)
            except Exception:
                eff_now_ns = 0
        return eff_now_ns > valid_until_ns

    def _cancel_open_entry_orders_for_symbol(
        self, instrument_id: InstrumentId | None = None
    ) -> None:
        target_inst = instrument_id or self._archetype_config.instrument_id
        inst_key = str(target_inst)
        sym = self._symbol_from_instrument_id(target_inst)
        self._armed_entry_signal = None
        self._delayed_order_queue = [
            item
            for item in self._delayed_order_queue
            if item.get("action") != "entry"
        ]
        tracked = self._active_entry_orders_by_inst.pop(inst_key, None)
        if tracked is not None and tracked.get("order") is not None:
            self._cancel_single_order_safely(tracked["order"])
        if self._is_owner_thread():
            try:
                open_orders = list(self.cache.orders_open(instrument_id=target_inst) or [])
                inflight_orders = list(self.cache.orders_inflight(instrument_id=target_inst) or [])
            except Exception:
                open_orders = []
                inflight_orders = []
            for order in open_orders + inflight_orders:
                if bool(getattr(order, "is_reduce_only", False)):
                    continue
                if self._is_protective_stop_order(order):
                    continue
                cid = str(getattr(order, "client_order_id", "") or "")
                if cid and cid not in self._canceled_order_ids_audit:
                    self._cancel_single_order_safely(order)
        if sym:
            self._governance.cancel_symbol_entries(sym)

    def _symbol_from_instrument_id(
        self, instrument_id: InstrumentId | None = None
    ) -> str:
        target_inst = instrument_id or self._archetype_config.instrument_id
        return str(target_inst).strip().upper().split(".", 1)[0]

    def _resolve_tick_size(
        self, instrument_id: InstrumentId | None = None
    ) -> Decimal:
        target_inst = instrument_id or self._archetype_config.instrument_id
        if self._is_owner_thread():
            try:
                inst = self.cache.instrument(target_inst)
                if inst is not None:
                    px_inc = getattr(inst, "price_increment", None)
                    if px_inc is not None:
                        inc_dec = (
                            Decimal(str(px_inc.as_decimal()))
                            if hasattr(px_inc, "as_decimal")
                            else _to_decimal(px_inc, "0.01")
                        )
                        if inc_dec > Decimal(0):
                            return inc_dec
            except (AttributeError, KeyError, RuntimeError, TypeError, ValueError) as exc:
                logger.debug("Instrument tick lookup skipped for %s: %s", target_inst, exc)
        ref_px = (
            self._risk_envelope.reference_price
            if self._risk_envelope is not None and self._risk_envelope.reference_price > Decimal(0)
            else (Decimal(f"{self._closes[-1]:.6f}") if self._closes else Decimal("1.00"))
        )
        return rule_612_tick_size(ref_px)

    def _resolve_entry_stop_price(
        self,
        reference_price: float,
        raw_stop_price: float,
        quantity: Decimal | None = None,
        instrument_id: InstrumentId | None = None,
    ) -> float:
        """Formats the strategy's ATR-derived stop-loss price without clamping, delegating floor/budget enforcement to `PlanGate`."""
        _ = (reference_price, quantity, instrument_id)
        val = float(raw_stop_price)
        if not math.isfinite(val) or val <= 0.0:
            raise ValueError(f"raw_stop_price must be positive finite, got {raw_stop_price!r}")
        return float(Decimal(f"{val:.4f}"))

    def _resolve_protective_stop_price(
        self,
        reference_price: float | None = None,
        raw_stop_price: float | None = None,
        *,
        side: OrderSide | None = None,
        entry_price: float | None = None,
        raw_stop_distance: float | None = None,
        quantity: Decimal | None = None,
        instrument_id: InstrumentId | None = None,
    ) -> float:
        """Resolves protective stop-loss price bounded by the locked `PlanRiskEnvelope`."""
        eff_ref = float(
            reference_price
            if reference_price is not None
            else (entry_price if entry_price is not None else 0.0)
        )
        is_buy = (
            side == OrderSide.BUY
            if side is not None
            else self._archetype_config.plan_side == PlanSide.LONG
        )
        env = self._risk_envelope or getattr(
            self._archetype_config, "_plan_risk_envelope", None
        )
        plan_stop = 0.0
        plan_ref = 0.0
        if env is not None and env.initial_stop_price > Decimal(0):
            plan_stop = float(env.initial_stop_price)
            if env.target_qty > Decimal(0) and env.target_notional_usd > Decimal(0):
                plan_ref = float(env.target_notional_usd / env.target_qty)
        elif (
            getattr(self._archetype_config, "_plan_initial_stop_price", None) is not None
            and self._archetype_config._plan_initial_stop_price > Decimal(0)
        ):
            plan_stop = float(self._archetype_config._plan_initial_stop_price)

        def _fallback_dist() -> float:
            d = max(0.0, float(raw_stop_distance or 0.0))
            if d <= 0.0 and plan_ref > 0.0 and plan_stop > 0.0 and abs(plan_ref - plan_stop) > 0.0:
                d = abs(plan_ref - plan_stop)
            if d <= 0.0 and eff_ref > 0.0:
                daily_atr = self._resolve_daily_atr_14(eff_ref)
                if daily_atr > 0.0:
                    atr_mult = float(
                        _to_decimal(
                            getattr(self._archetype_config, "atr_stop_multiplier", None),
                            "2.0",
                        )
                    )
                    d = max(0.0, atr_mult * daily_atr)
            return d

        if raw_stop_price is not None:
            eff_raw_stop = float(raw_stop_price)
            if eff_ref > 0.0 and (
                (is_buy and eff_raw_stop >= eff_ref)
                or (not is_buy and eff_raw_stop <= eff_ref)
            ):
                dist = _fallback_dist()
                if dist > 0.0:
                    eff_raw_stop = max(0.01, eff_ref - dist) if is_buy else eff_ref + dist
        else:
            dist = _fallback_dist()
            eff_raw_stop = (
                (max(0.01, eff_ref - dist) if is_buy else eff_ref + dist)
                if eff_ref > 0.0
                else (0.0 - dist if is_buy else dist)
            )

        if plan_stop > 0.0:
            if is_buy:
                if eff_ref <= 0.0 or eff_ref > plan_stop:
                    eff_raw_stop = max(eff_raw_stop, plan_stop)
                else:
                    if eff_raw_stop >= eff_ref:
                        dist = _fallback_dist()
                        if dist > 0.0:
                            eff_raw_stop = max(0.01, eff_ref - dist)
                    if plan_ref > plan_stop:
                        eff_floor = max(0.01, eff_ref - (plan_ref - plan_stop))
                        if eff_floor < eff_ref:
                            eff_raw_stop = max(eff_raw_stop, eff_floor)
            elif eff_ref <= 0.0 or eff_ref < plan_stop:
                eff_raw_stop = min(eff_raw_stop, plan_stop)
            else:
                if eff_raw_stop <= eff_ref:
                    dist = _fallback_dist()
                    if dist > 0.0:
                        eff_raw_stop = eff_ref + dist
                if 0.0 < plan_ref < plan_stop:
                    eff_ceil = eff_ref + (plan_stop - plan_ref)
                    if eff_ceil > eff_ref:
                        eff_raw_stop = min(eff_raw_stop, eff_ceil)

        return self._resolve_entry_stop_price(
            eff_ref,
            eff_raw_stop,
            quantity=quantity,
            instrument_id=instrument_id,
        )

    def _latch_strategy_entry_freeze(
        self, *, symbol: str, reason: str, alert_event_type: str,
    ) -> None:
        self._governance.latch_entry_freeze(
            FreezeLatchRequest(
                reason=reason,
                updated_by=f"nautilus:strategy:{symbol}",
                alert_event_type=alert_event_type,
            )
        )

    def _write_safe_exit_cache_flag(self, norm_sym: str, payload: bytes) -> None:
        if not self._is_owner_thread() or not self._is_trader_registered():
            return
        try:
            cache_obj = self.cache
        except RuntimeError as exc:
            logger.debug("Skipping safe-exit cache write for %s (unregistered cache): %s", norm_sym, exc)
            return
        if cache_obj is None or not hasattr(cache_obj, "add"):
            return
        try:
            cache_obj.add(f"__nautilus_safe_exit__{norm_sym}", payload)
        except Exception as exc:
            logger.error("Failed persisting safe-exit cache flag for %s: %s", norm_sym, exc)
            self._latch_strategy_entry_freeze(symbol=norm_sym, reason=f"SAFE_EXIT_CACHE_SYNC_FAILED:{norm_sym}:{exc}", alert_event_type="SAFE_EXIT_SYNC_FAILED")

    def _infer_entry_side_for_position(self, signed_pos: Decimal) -> OrderSide:
        """Infers the original entry OrderSide from signed position quantity, falling back to plan_side when flat."""
        if signed_pos > Decimal(0):
            return OrderSide.BUY
        if signed_pos < Decimal(0):
            return OrderSide.SELL
        return (
            OrderSide.BUY
            if self._archetype_config.plan_side == PlanSide.LONG
            else OrderSide.SELL
        )

    @staticmethod
    def _clear_crossed_take_profit(
        side: PlanSide,
        stop_price: Decimal,
        take_profit_price: Decimal | None,
    ) -> Decimal | None:
        if take_profit_price is None or stop_price <= Decimal(0):
            return take_profit_price
        if (side == PlanSide.LONG and stop_price >= take_profit_price) or (
            side == PlanSide.SHORT and stop_price <= take_profit_price
        ):
            return None
        return take_profit_price

    def _resolve_timer_clock(self) -> Any | None:
        clock_obj: Any | None = None
        try:
            clock_obj = getattr(self, "clock", None)
        except Exception:
            clock_obj = None
        if clock_obj is None:
            clock_obj = self._cached_clock
        return clock_obj

    def open_position_signed_qty(self, instrument_id: InstrumentId | None = None) -> Decimal:
        """`SafeExitHostPort`: return signed open position quantity in cache or ledger."""
        return self._open_position_signed_qty(instrument_id)

    def symbol_root(self, instrument_id: InstrumentId | None = None) -> str:
        """Return uppercase root symbol for `instrument_id` or strategy primary instrument."""
        return self._symbol_from_instrument_id(instrument_id)

    def mark_instrument_halted(self, instrument_id: InstrumentId | None = None) -> None:
        """Mark the strategy (and optional `instrument_id`) halted against new entries."""
        self._instrument_halted = True
        if instrument_id is not None:
            self._halted_by_inst[str(instrument_id)] = True

    def bind_owner_thread(self, thread_id: int | None = None) -> None:
        """Bind strategy owner thread identifier to current or explicit thread ID."""
        self._owner_thread_id = threading.get_ident() if thread_id is None else int(thread_id)

    def is_owner_thread(self) -> bool:
        """Return True when called on the bound strategy owner thread."""
        return self._is_owner_thread()

    def owner_loop(self) -> Any | None:
        """Return cached asyncio event loop captured during `on_start`, if any."""
        return getattr(self, "_owner_loop", None)

    def flush_cross_thread_orders(self) -> None:
        """Flush queued cross-thread submit and cancel commands on the owner thread."""
        self._flush_cross_thread_orders()

    def get_open_protective_stop_orders(self, instrument_id: InstrumentId | None = None) -> tuple[Any, ...]:
        """Return currently open/in-flight protective stop orders for `instrument_id`."""
        return tuple(self._get_open_protective_stop_orders(instrument_id))

    def current_tightest_stop_price(self, instrument_id: InstrumentId | None = None) -> Decimal | None:
        """Return tightest active/planned protective stop price for `instrument_id`."""
        return self._current_tightest_stop_price(instrument_id)

    def reentry_lifecycle_policy(self) -> ReentryLifecyclePolicy:
        """Return configured post-flat reentry lifecycle policy (`ProtectiveStopHostPort`)."""
        return self._reentry_lifecycle_policy

    def set_reentry_lifecycle_policy(self, policy: ReentryLifecyclePolicy) -> None:
        """Update configured post-flat reentry lifecycle policy."""
        self._reentry_lifecycle_policy = ReentryLifecyclePolicy(policy)

    def release_runtime_handles(self) -> None:
        """Release external actor, order-factory, clock, and warmup-loader references on teardown."""
        self.bind_telemetry_actor(None)
        self._cached_order_factory = None
        self._cached_clock = None
        self._warmup_loader = None

    def lookup_order_status(self, cid: str) -> tuple[str, Decimal]:
        """`SafeExitHostPort`: return `(normalized_status, filled_qty)` from cache."""
        clean_cid = str(cid or "").strip()
        if not clean_cid:
            return ("", Decimal(0))
        cached = self._lookup_order_in_cache(self._stop_orders_by_cid.get(clean_cid) or clean_cid)
        if cached is None:
            return ("FILLED", Decimal(0)) if clean_cid in self._filled_order_ids else ("", Decimal(0))
        status_str = self._normalized_order_status(cached)
        if clean_cid in self._filled_order_ids and not status_str:
            status_str = "FILLED"
        filled_dec = _to_decimal(getattr(cached, "filled_qty", 0), "0")
        return (status_str, filled_dec)

    def submit_market_exit(self, request: MarketExitOrderRequest) -> str:
        """`SafeExitHostPort`: submit a reduce-only market exit order."""
        reason_tag = request.tags[0] if request.tags else "SAFE_EXIT"
        sig_tags = list(request.tags[1:]) or None
        ref_px = float(request.reference_price)
        if ref_px <= 0.0 and self._closes:
            ref_px = float(self._closes[-1])
        return self._execute_exit_order_submission(
            instrument_id=request.instrument_id, exit_side=request.order_side,
            quantity=request.quantity, reference_price=ref_px,
            reason_tag=reason_tag, signal_tags=sig_tags,
        )

    def cancel_stop_by_cid(self, cid: str) -> None:
        """`SafeExitHostPort`: safely cancel a tracked or cached protective stop order."""
        clean_cid = str(cid or "").strip()
        if not clean_cid:
            return
        order_obj = self._stop_orders_by_cid.get(clean_cid) or ClientOrderId(clean_cid)
        self._cancel_single_order_safely(order_obj)

    def remove_tracked_stop(self, cid: str, instrument_id: InstrumentId) -> None:
        """`SafeExitHostPort`: remove `cid` from internal protective stop ledgers."""
        clean_cid = str(cid or "").strip()
        if clean_cid:
            self._remove_tracked_stop_cid(clean_cid, instrument_id)

    def get_stop_order_qty(self, cid: str) -> Decimal:
        """`SafeExitHostPort`: return tracked protective stop quantity for `cid`."""
        clean_cid = str(cid or "").strip()
        if not clean_cid:
            return Decimal(0)
        qty_dec = self._stop_qty_by_cid.get(clean_cid, Decimal(0))
        if qty_dec > Decimal(0):
            return qty_dec
        cached = self._stop_orders_by_cid.get(clean_cid) or self._lookup_order_in_cache(clean_cid)
        return _to_decimal(getattr(cached, "quantity", 0), "0") if cached is not None else Decimal(0)

    def enter_exit_only_mode(self) -> None:
        """`SafeExitHostPort`: latch fail-closed exit-only mode blocking new entries."""
        self._exit_only_mode = True

    def clear_trailing_stop_on_flat(self, instrument_id: InstrumentId) -> None:
        """`SafeExitHostPort`: clear trailing stop anchor when flat."""
        _ = instrument_id
        self._trailing_stop_price = None

    def schedule_ttl_timer(self, alert_name: str, delay_ns: int, callback: Callable[[object], None]) -> None:
        """`SafeExitHostPort`: register Safe-Exit TTL timer on strategy clock."""
        if not alert_name or not self._is_owner_thread():
            return
        clock_obj = self._resolve_timer_clock()
        if clock_obj is None or not hasattr(clock_obj, "set_time_alert_ns"):
            return
        try:
            now_ns = self._capture_clock_ns()
            if now_ns <= 0:
                now_ns = int(time.time() * 1_000_000_000)
            self._cancel_named_timer(alert_name)
            clock_obj.set_time_alert_ns(name=alert_name, alert_time_ns=now_ns + max(1, int(delay_ns)), callback=callback)
        except Exception as exc:
            logger.debug("Skipping safe-exit TTL timer registration: %s", exc)

    def cancel_ttl_timer(self, alert_name: str) -> None:
        """`SafeExitHostPort`: cancel Safe-Exit TTL timer if present."""
        self._cancel_named_timer(alert_name)

    def has_open_protective_stops(self, instrument_id: InstrumentId) -> bool:
        """`SafeExitHostPort`: return True when open protective stop orders exist."""
        return bool(self._get_open_protective_stop_orders(instrument_id))

    def count_open_protective_stops(self, instrument_id: InstrumentId) -> int:
        """`SafeExitHostPort`: return number of open protective stop orders."""
        return len(self._get_open_protective_stop_orders(instrument_id))

    def clear_pending_entry_stops_for(self, instrument_id: InstrumentId) -> None:
        """`SafeExitHostPort`: drop staged entry stop specs for `instrument_id`."""
        inst_key = str(instrument_id)
        for p_cid, p_spec in list(self._pending_protective_stops.items()):
            if str(p_spec.get("instrument_id")) == inst_key:
                self._pending_protective_stops.pop(p_cid, None)

    def primary_instrument_id(self) -> InstrumentId:
        """`ProtectiveStopHostPort`: return primary configured instrument ID."""
        return self._archetype_config.instrument_id

    def plan_side(self) -> PlanSide:
        """`ProtectiveStopHostPort`: return configured plan direction."""
        return self._archetype_config.plan_side

    def plan_initial_stop_price(self) -> Decimal | None:
        """`ProtectiveStopHostPort`: return initial plan envelope stop price if present."""
        return self._risk_envelope.initial_stop_price if self._risk_envelope is not None else None

    def should_submit_protective_stop(self) -> bool:
        """`ProtectiveStopHostPort`: return True when automatic stop submission is enabled."""
        return self._should_submit_protective_stop()

    def is_trader_registered(self) -> bool:
        """`ProtectiveStopHostPort`: return True when bound to a live/backtest Trader."""
        return self._is_trader_registered()

    def post_warmup_bar_seq(self) -> int:
        """`ProtectiveStopHostPort`: return monotonically increasing post-warmup bar sequence."""
        return int(self._post_warmup_bar_seq)

    def current_clock_ns(self) -> int:
        """`ProtectiveStopHostPort`: return current engine clock timestamp in nanoseconds."""
        clock_obj = self._resolve_timer_clock()
        if clock_obj is None or not hasattr(clock_obj, "timestamp_ns"):
            return 0
        try:
            return max(0, int(clock_obj.timestamp_ns() or 0))
        except Exception:
            return 0

    def current_position_qty(self, instrument_id: InstrumentId) -> float:
        """`ProtectiveStopHostPort`: return unsigned current position quantity."""
        return self._current_position_qty(instrument_id)

    def resolve_tick_size(self, instrument_id: InstrumentId) -> Decimal:
        """`ProtectiveStopHostPort`: return minimum price increment for `instrument_id`."""
        return self._resolve_tick_size(instrument_id)

    def resolve_latest_market_price(self, instrument_id: InstrumentId) -> float:
        """`ProtectiveStopHostPort`: return freshest observed quote/bar market price."""
        return self._resolve_latest_market_price(instrument_id)

    def latest_bar_close_price(self) -> float:
        """`ProtectiveStopHostPort`: return latest recorded primary bar close price."""
        return float(self._closes[-1]) if self._closes else 0.0

    def current_trailing_stop_price(self) -> float | None:
        """`ProtectiveStopHostPort`: return current chandelier/trailing stop floor."""
        return self._trailing_stop_price

    def entry_filled_qty(self, instrument_id: InstrumentId) -> Decimal:
        """`ProtectiveStopHostPort`: return tracked entry filled quantity for `instrument_id`."""
        if str(instrument_id) == str(self._archetype_config.instrument_id) and self._entry_filled_qty > 0.0:
            return Decimal(f"{self._entry_filled_qty:.6f}")
        return Decimal(0)

    def is_order_filled(self, cid: str) -> bool:
        """`ProtectiveStopHostPort`: return True if `cid` has already been marked fully filled."""
        return bool(cid and cid in self._filled_order_ids)

    def is_thesis_exit_pending(self) -> bool:
        """`ProtectiveStopHostPort`: return True when thesis invalidation exit is pending."""
        return bool(self._thesis_invalidated or self._pending_thesis_exit)

    def _collect_cached_bar_types(self, inst_id: InstrumentId) -> List[Any]:
        candidates: List[Any] = []
        if inst_id == self._archetype_config.instrument_id:
            candidates.extend((self._archetype_config.bar_type, getattr(self._archetype_config, "execution_bar_type", None)))
        if hasattr(self.cache, "bar_types"):
            for agg_src in (AggregationSource.EXTERNAL, AggregationSource.INTERNAL):
                try:
                    candidates.extend(self.cache.bar_types(agg_src, instrument_id=inst_id) or ())
                except Exception:
                    continue
        return list(dict.fromkeys(bt for bt in candidates if bt is not None))

    def _resolve_latest_bar_ts_for_quote(self, inst_id: InstrumentId) -> int:
        latest_ts = max(int(self._last_exec_bar_ts_ns or 0), int(self._last_bar_ts_ns or 0)) if inst_id == self._archetype_config.instrument_id else 0
        if not hasattr(self.cache, "bar"):
            return latest_ts
        for bt in self._collect_cached_bar_types(inst_id):
            try:
                lb = self.cache.bar(bt)
            except Exception:
                continue
            if lb is not None:
                lb_ts = int(getattr(lb, "ts_event", 0) or getattr(lb, "ts_init", 0) or 0)
                latest_ts = max(latest_ts, lb_ts)
        return latest_ts

    def _cached_quote(self, inst_id: InstrumentId) -> Any | None:
        if not (self._is_owner_thread() and self._is_trader_registered()):
            return None
        try:
            return self.cache.quote(inst_id) if hasattr(self.cache, "quote") else None
        except Exception:
            return None

    def _read_fresh_cached_quote(self, inst_id: InstrumentId, fill_ts_ns: int) -> Any | None:
        qt = self._cached_quote(inst_id)
        if qt is None:
            return None
        qt_ts = int(getattr(qt, "ts_event", 0) or getattr(qt, "ts_init", 0) or 0)
        anchor_ts = int(fill_ts_ns or 0) or self._resolve_latest_bar_ts_for_quote(inst_id)
        return qt if min(qt_ts, anchor_ts) > 0 and qt_ts >= anchor_ts else None

    def check_fresh_quote_breach(self, instrument_id: InstrumentId, fill_px: float, fill_ts_ns: int, side: PlanSide) -> float:
        """`ProtectiveStopHostPort`: tighten `fill_px` only against strictly fresh live QuoteTick."""
        eff_market_px = float(fill_px)
        qt = self._read_fresh_cached_quote(instrument_id, fill_ts_ns)
        if qt is None:
            return eff_market_px
        is_long = side == PlanSide.LONG
        live_px = self._extract_price_float(getattr(qt, "bid_price" if is_long else "ask_price", None))
        if live_px <= 0.0:
            return eff_market_px
        return min(eff_market_px, live_px) if is_long else max(eff_market_px, live_px)

    def format_price(self, raw_price: float, instrument_id: InstrumentId) -> Price:
        """`ProtectiveStopHostPort`: format price to instrument precision & Rule 612."""
        clamped_px = max(0.0, float(raw_price))
        return self._format_price(clamped_px, instrument_id)

    def format_quantity(self, raw_qty: Decimal | float, instrument_id: InstrumentId) -> Quantity:
        """`ProtectiveStopHostPort`: format quantity to instrument lot precision."""
        target_inst = instrument_id or self._archetype_config.instrument_id
        return self._format_quantity(raw_qty, target_inst)

    def _build_stop_market_params(self, spec: StopOrderSubmitSpec) -> dict[str, str]:
        stop_params = {
            "intent": "STOP_LOSS",
            "reduce_only": "true",
            "reference_price": f"{float(spec.trigger_price):.6f}",
            "stop_loss_price": f"{float(spec.trigger_price):.6f}",
            "parent_entry_order_id": spec.parent_entry_cid,
            "archetype_id": self._archetype_config.ARCHETYPE_ID.value,
        }
        gov_plan_id, gov_item_id = self._governance.lookup_plan_ids(self._symbol_from_instrument_id(spec.instrument_id))
        active_item_id = gov_item_id or getattr(self._archetype_config, "_plan_item_id", None)
        active_plan_id = gov_plan_id or getattr(self._archetype_config, "_plan_id", None)
        if active_item_id:
            stop_params["item_id"] = str(active_item_id)
        if active_plan_id:
            stop_params["plan_id"] = str(active_plan_id)
        return stop_params

    def build_and_submit_stop_market(self, spec: StopOrderSubmitSpec) -> StopOrderSubmitReceipt | None:
        """`ProtectiveStopHostPort`: construct, track, and submit a GTC STOP_MARKET order."""
        if spec.trigger_price <= 0.0 or spec.quantity <= Decimal(0):
            return None
        qty_obj = self.format_quantity(spec.quantity, spec.instrument_id)
        trig_px = self.format_price(spec.trigger_price, spec.instrument_id)
        stop_order = self._get_order_factory().stop_market(
            instrument_id=spec.instrument_id,
            order_side=spec.order_side,
            quantity=qty_obj,
            trigger_price=trig_px,
            time_in_force=TimeInForce.GTC,
            reduce_only=True,
            exec_algorithm_id=None,
            exec_algorithm_params=self._build_stop_market_params(spec),
            tags=list(spec.tags or ("PROTECTIVE_STOP", "STOP_LOSS")),
        )
        stop_cid = str(stop_order.client_order_id)
        qty_dec = Decimal(str(qty_obj.as_decimal())) if hasattr(qty_obj, "as_decimal") else _to_decimal(qty_obj, "0")
        px_dec = Decimal(str(trig_px.as_decimal())) if hasattr(trig_px, "as_decimal") else _to_decimal(trig_px, "0")
        receipt = StopOrderSubmitReceipt(client_order_id=stop_cid, formatted_qty=qty_dec, formatted_stop_price=px_dec, order=stop_order)
        self._submitted_order_ids.append(stop_cid)
        self._order_side_by_cid[stop_cid] = (str(spec.instrument_id), spec.order_side)
        if spec.on_built is not None:
            spec.on_built(receipt)
        self._submit_order_safely(stop_order)
        if self._is_order_denied_or_rejected(stop_cid):
            return None
        return receipt

    def dispatch_modify_order(self, order_or_cid: object, quantity: Quantity, trigger_price: Price) -> ModifyDispatchStatus:
        """`ProtectiveStopHostPort`: dispatch broker modify request if order is live."""
        cached = self._lookup_order_in_cache(order_or_cid)
        if cached is not None and (
            bool(getattr(cached, "is_closed", False))
            or self._normalized_order_status(cached) in ("DENIED", "REJECTED", "CANCELED", "EXPIRED", "FILLED")
        ):
            return ModifyDispatchStatus.ORDER_NOT_LIVE
        mod_res = self.modify_order(order_or_cid, quantity=quantity, trigger_price=trigger_price)
        return ModifyDispatchStatus.DISPATCH_FAILED if mod_res is False else ModifyDispatchStatus.DISPATCHED

    def dispatch_cancel_order(self, order_or_cid: object) -> None:
        """`ProtectiveStopHostPort`: safely enqueue or submit cancel for `order_or_cid`."""
        self._cancel_single_order_safely(order_or_cid)

    def schedule_ack_timeout(self, timer_name: str, delay_secs: float, callback: Callable[[object], None]) -> None:
        """`ProtectiveStopHostPort`: schedule Broker-ACK modify timeout timer on strategy clock."""
        if not timer_name or not self._is_owner_thread():
            return
        clock_obj = self._resolve_timer_clock()
        if clock_obj is None or not hasattr(clock_obj, "set_time_alert_ns"):
            return
        try:
            raw_now = clock_obj.timestamp_ns() if hasattr(clock_obj, "timestamp_ns") else None
            now_ns = max(0, int(raw_now)) if raw_now is not None else int(time.time() * 1_000_000_000)
            self._cancel_named_timer(timer_name)
            clock_obj.set_time_alert_ns(name=timer_name, alert_time_ns=now_ns + max(1, int(float(delay_secs) * 1_000_000_000)), callback=callback)
        except Exception as exc:
            logger.debug("Skipping stop modify ACK timeout timer (%s): %s", timer_name, exc)

    def cancel_ack_timeout(self, timer_name: str) -> None:
        """`ProtectiveStopHostPort`: cancel Broker-ACK modify timeout timer if present."""
        self._cancel_named_timer(timer_name)

    def list_open_and_inflight_orders(self, instrument_id: InstrumentId) -> tuple[object, ...]:
        """`ProtectiveStopHostPort`: return non-canceled open and inflight orders from cache."""
        if not self._is_owner_thread():
            return ()
        target_inst = instrument_id or self._archetype_config.instrument_id
        try:
            open_orders = list(self.cache.orders_open(instrument_id=target_inst) or [])
            inflight_orders = list(self.cache.orders_inflight(instrument_id=target_inst) or [])
        except Exception:
            return ()
        return tuple(o for o in open_orders + inflight_orders if str(getattr(o, "client_order_id", "") or "") not in self._canceled_order_ids_audit)

    def lookup_order(self, cid_or_order: object) -> object | None:
        """`ProtectiveStopHostPort`: look up live order object in Nautilus cache."""
        return self._lookup_order_in_cache(cid_or_order)

    def cancel_open_entries_and_freeze_mode(self, instrument_id: InstrumentId) -> None:
        """`ProtectiveStopHostPort`: latch exit-only mode and cancel pending entry orders."""
        self._exit_only_mode = True
        self._cancel_open_entry_orders_for_symbol(instrument_id)

    def on_stop_cleared_when_flat(self, instrument_id: InstrumentId) -> None:
        """`ProtectiveStopHostPort`: clear strategy-owned anchors after stop clears on flat."""
        self._trailing_stop_price = None
        self._peak_favorable_price = None
        if hasattr(self, "_anchor_target"):
            self._anchor_target = None
        if hasattr(self, "_entry_reference_price"):
            self._entry_reference_price = None
        inst_key = str(instrument_id)
        if inst_key == str(self._archetype_config.instrument_id):
            self._tracked_signed_qty_by_inst.pop(inst_key, None)
            self._entry_filled_qty = 0.0

    def _sync_trailing_from_confirmed_stop(self) -> None:
        conf_px = self._stop_manager.confirmed_stop_price
        if conf_px is None or conf_px <= 0.0:
            return
        plan_side = getattr(self._archetype_config, "plan_side", PlanSide.LONG)
        if self._trailing_stop_price is None or self._trailing_stop_price <= 0.0 or (plan_side == PlanSide.LONG and conf_px > self._trailing_stop_price) or (
            plan_side == PlanSide.SHORT and conf_px < self._trailing_stop_price
        ):
            self._trailing_stop_price = conf_px

    def _current_clock_ts_ns(self) -> int:
        clock_obj = self._resolve_timer_clock()
        if clock_obj is None or not hasattr(clock_obj, "timestamp_ns"):
            return 0
        try:
            return max(0, int(clock_obj.timestamp_ns() or 0))
        except (AttributeError, TypeError, ValueError) as exc:
            logger.debug("Clock timestamp_ns read failed: %s", exc)
            return 0

    def _cancel_named_timer(self, timer_name: str | None) -> None:
        if not timer_name or not self._is_owner_thread():
            return
        clock_obj = self._resolve_timer_clock()
        if clock_obj is None or not hasattr(clock_obj, "cancel_timer"):
            return
        try:
            clock_obj.cancel_timer(timer_name)
        except (AttributeError, KeyError, RuntimeError, ValueError) as exc:
            logger.debug("Timer cancel skipped for %s: %s", timer_name, exc)

    def _clear_pending_stop_timers(self, instrument_id: str = "") -> None:
        for timer_name in self._pending_stop_modify_tracker.clear_instrument(instrument_id):
            self._cancel_named_timer(timer_name)

    def _schedule_stop_modify_ack_timer(self, timer_name: str, submitted_ts_ns: int) -> None:
        if not self._is_owner_thread():
            return
        clock_obj = self._resolve_timer_clock()
        if clock_obj is None or not hasattr(clock_obj, "set_time_alert_ns"):
            return
        self._cancel_named_timer(timer_name)
        alert_ns = max(0, int(submitted_ts_ns)) + self._pending_stop_modify_tracker.ack_timeout_ns
        try:
            clock_obj.set_time_alert_ns(name=timer_name, alert_time_ns=alert_ns, callback=self._on_stop_modify_ack_timeout)
        except (AttributeError, RuntimeError, TypeError, ValueError) as exc:
            logger.warning("Failed scheduling stop modify ACK timer %s: %s", timer_name, exc)

    def _register_pending_stop_modify(
        self, existing_stop: Any, existing_cid: str, target_inst: InstrumentId, qty_dec: Decimal, rounded_stop_px: float
    ) -> None:
        prior_qty = max(Decimal(0), self._stop_qty_by_cid.get(existing_cid, Decimal(0)))
        prior_px_raw = self._stop_price_by_cid.get(existing_cid) or self._stop_price or 0.0
        submitted_ts_ns = self._current_clock_ts_ns()
        timer_name = f"stop_modify_ack_{existing_cid}"
        self._stop_orders_by_cid[existing_cid] = existing_stop
        if getattr(self._protective_stop_order_id, "value", None) != existing_cid:
            self._protective_stop_order_id = getattr(existing_stop, "client_order_id", ClientOrderId(existing_cid))
        pending = PendingStopModify(
            client_order_id=existing_cid,
            instrument_id=str(target_inst),
            prior_qty=prior_qty,
            prior_stop_price=Decimal(f"{max(0.0, float(prior_px_raw)):.6f}"),
            attempted_qty=qty_dec,
            attempted_stop_price=Decimal(f"{rounded_stop_px:.6f}"),
            submitted_ts_ns=submitted_ts_ns,
            timeout_timer_name=timer_name,
        )
        self._pending_stop_modify_tracker.register_pending(pending)
        self._schedule_stop_modify_ack_timer(timer_name, submitted_ts_ns)

    def _apply_stop_rollback_baseline(self, cid: str, rollback: StopModifyRollbackResult) -> tuple[bool, float]:
        if rollback.restored_qty > Decimal(0):
            self._stop_qty_by_cid[cid] = rollback.restored_qty
            self._protective_stop_qty = float(rollback.restored_qty)
        has_prior_px = rollback.restored_stop_price > Decimal(0)
        if has_prior_px:
            restored_px_f = float(rollback.restored_stop_price)
            self._stop_price_by_cid[cid] = restored_px_f
            self._stop_price = restored_px_f
            tca_reg = self._resolve_tca_registry()
            if tca_reg is not None:
                tca_reg.update_stop_trigger_price(cid, rollback.restored_stop_price)
        return (has_prior_px, float(rollback.attempted_stop_price))

    def _is_price_breached_for_pos(self, signed_pos: Decimal, stop_px: float, latest_px: float) -> bool:
        if signed_pos == Decimal(0) or stop_px <= 0.0 or latest_px <= 0.0:
            return False
        return latest_px <= stop_px if signed_pos > Decimal(0) else latest_px >= stop_px

    def _on_stop_modify_ack_timeout(self, event: Any = None) -> None:
        timer_name = str(self._event_get(event, "name", "") or "")
        rb = self._pending_stop_modify_tracker.rollback_on_timeout(timer_name)
        if not rb.had_pending:
            return
        self._apply_stop_rollback_baseline(rb.client_order_id, rb)
        logger.warning("Stop modify ACK timeout (%s) for %s; rolled back to prior baseline", timer_name, rb.client_order_id)
        target_inst = InstrumentId.from_str(rb.instrument_id) if rb.instrument_id else self._archetype_config.instrument_id
        signed_pos = self._open_position_signed_qty(target_inst)
        live_px = float(rb.restored_stop_price) if rb.restored_stop_price > Decimal(0) else float(self._stop_price or 0.0)
        latest_px = self._resolve_latest_market_price(target_inst)
        if self._is_price_breached_for_pos(signed_pos, live_px, latest_px):
            self._fail_closed_unprotected_position(
                target_inst=target_inst,
                cid=rb.client_order_id,
                reason=f"STOP_MODIFY_ACK_TIMEOUT_BREACHED:{rb.client_order_id}",
                pos_qty=abs(signed_pos),
                reference_price=latest_px,
            )

    def _commit_stop_modify_ack(self, cid: str, event: Any) -> StopModifyAckResult:
        res = self._pending_stop_modify_tracker.commit_broker_ack(build_stop_modify_ack_command(cid, event))
        if res.outcome == StopModifyAckOutcome.STALE_OR_IGNORED:
            return res
        if res.timeout_timer_name:
            self._cancel_named_timer(res.timeout_timer_name)
        if res.committed_qty > Decimal(0):
            self._stop_qty_by_cid[cid] = res.committed_qty
            self._protective_stop_qty = float(res.committed_qty)
        if res.committed_stop_price > Decimal(0):
            px_f = float(res.committed_stop_price)
            self._stop_price_by_cid[cid] = px_f
            self._stop_price = px_f
            tca_reg = self._resolve_tca_registry()
            if tca_reg is not None:
                tca_reg.update_stop_trigger_price(cid, res.committed_stop_price)
        return res

    def _notify_stop_leg_replaced(
        self, symbol: str, old_cid: str, new_cid: str,
        new_covered_qty: Any = None, stop_price: Any = None, status: str | None = None,
    ) -> None:
        old_cid_str, new_cid_str = str(old_cid or "").strip(), str(new_cid or "").strip()
        if old_cid_str and new_cid_str and new_cid_str != old_cid_str and not new_cid_str.startswith("deferred-replace-"):
            self._replaced_protective_stop_cids.add(old_cid_str)
        if new_cid_str and not new_cid_str.startswith("deferred-replace-"):
            self._replaced_protective_stop_cids.discard(new_cid_str)
        actor = self._resolve_telemetry_actor()
        qty_dec, px_dec = _to_decimal(new_covered_qty, "0"), _to_decimal(stop_price, "0")
        target_status = str(status).strip().upper() if status else ("REPLACING" if new_cid_str.startswith("deferred-replace-") else "ACTIVE")
        oco_mon = (
            getattr(actor, "oco_monitor", None) or getattr(actor, "_oco_monitor", None)
            or (actor if hasattr(actor, "register_protective_order") or hasattr(actor, "on_stop_leg_replaced") else None)
        )
        try:
            if oco_mon is not None and hasattr(oco_mon, "on_stop_leg_replaced") and qty_dec > Decimal(0) and px_dec > Decimal(0):
                oco_mon.on_stop_leg_replaced(
                    symbol=symbol, old_broker_order_id=old_cid_str, new_broker_order_id=new_cid_str or old_cid_str,
                    new_covered_qty=qty_dec, stop_price=Decimal(f"{float(px_dec):.4f}"), status=target_status,
                )
            if actor is not None and hasattr(actor, "mark_stop_leg_replaced"):
                actor.mark_stop_leg_replaced(symbol, old_cid, new_cid, new_covered_qty=new_covered_qty, stop_price=stop_price, status=target_status)
                return
            if oco_mon is not None and hasattr(oco_mon, "register_protective_order") and qty_dec > Decimal(0) and px_dec > Decimal(0):
                oco_mon.register_protective_order(
                    symbol=symbol, covered_qty=qty_dec, stop_price=px_dec,
                    broker_order_id=new_cid_str or old_cid_str, status=target_status, persist=bool(getattr(oco_mon, "_persist_to_db", False)),
                )
        except Exception as exc:
            logger.error("Failed syncing stop leg replacement %s->%s for %s: %s", old_cid_str, new_cid_str, symbol, exc)
            self._latch_strategy_entry_freeze(symbol=symbol, reason=f"STOP_LEG_SYNC_FAILED:{symbol}:{new_cid_str or old_cid_str}:{exc}", alert_event_type="STOP_LEG_SYNC_FAILED")

    def _should_submit_protective_stop(self) -> bool:
        if bool(getattr(self._archetype_config, "submit_protective_stop", False)):
            return True
        if self._is_owner_thread():
            try:
                cfg_obj = getattr(self, "config", None)
                if cfg_obj is not None and bool(getattr(cfg_obj, "submit_protective_stop", False)):
                    return True
            except (AttributeError, RuntimeError, TypeError) as exc:
                logger.debug("Config submit_protective_stop check skipped: %s", exc)
        return False

    def _is_trader_registered(self) -> bool:
        if not self._is_owner_thread():
            return False
        try:
            if getattr(self, "trader_id", None) is not None:
                self._cached_trader_registered = True
                return True
        except RuntimeError as exc:
            if "already borrowed" in str(exc).lower():
                return self._cached_trader_registered
        except (AttributeError, TypeError) as exc:
            logger.debug("Trader registration probe skipped: %s", exc)
        return self._cached_trader_registered

    def on_start(self) -> None:
        self._sync_engine_handles()
        if (
            self._warmup_loader is not None
            and self._warmup_bar_count == 0
            and len(self._closes) < self._archetype_config.lookback_window
        ):
            loaded_bars = self._warmup_loader()
            if loaded_bars:
                self.warmup_historical_bars(loaded_bars)
        if self._is_owner_thread():
            try:
                self.subscribe_bars(self._archetype_config.bar_type)
            except Exception as exc:
                logger.debug(
                    "Skipping subscribe_bars on_start for %s (unattached harness): %s",
                    self._archetype_config.bar_type,
                    exc,
                )
            exec_bar_type = getattr(self._archetype_config, "execution_bar_type", None)
            if exec_bar_type is not None and exec_bar_type != self._archetype_config.bar_type:
                try:
                    self.subscribe_bars(exec_bar_type)
                except Exception as exc:
                    logger.debug(
                        "Skipping subscribe_bars on_start for %s (unattached harness): %s",
                        exec_bar_type,
                        exc,
                    )
            try:
                self.subscribe_quotes(self.instrument_id)
            except Exception as exc:
                if self._is_trader_registered():
                    logger.warning(
                        "Failed to subscribe_quotes on_start for %s: %s",
                        self.instrument_id,
                        exc,
                    )
                else:
                    logger.debug(
                        "Skipping subscribe_quotes on_start for %s (unattached harness): %s",
                        self.instrument_id,
                        exc,
                    )
            if hasattr(self, "subscribe_instrument_status"):
                try:
                    self.subscribe_instrument_status(self.instrument_id)
                except Exception as exc:
                    logger.debug(
                        "Skipping subscribe_instrument_status on_start for %s (unattached harness): %s",
                        self.instrument_id,
                        exc,
                    )
            self._ensure_protective_stop_coverage_on_start()
            if self._thesis_invalidated and self._pending_thesis_exit:
                if self._is_rth_open_ts():
                    self._check_and_execute_pending_thesis_exit_at_price(0.0)
                else:
                    self._schedule_rth_open_thesis_exit_timer()

    def _is_rth_open_ts(self, ts_ns: int | None = None) -> bool:
        resolved_ns = int(ts_ns or 0)
        if resolved_ns <= 0 and self._is_owner_thread():
            try:
                clock_obj = getattr(self, "clock", None) or self._cached_clock
                if clock_obj is not None and hasattr(clock_obj, "timestamp_ns"):
                    resolved_ns = int(clock_obj.timestamp_ns() or 0)
            except Exception:
                resolved_ns = 0
        if resolved_ns <= 0:
            resolved_ns = int(self._last_bar_ts_ns or 0)
        if resolved_ns > 100_000_000_000_000_000:
            dt_utc = datetime.fromtimestamp(resolved_ns / 1_000_000_000.0, tz=UTC)
        else:
            dt_utc = datetime.now(UTC)
        ny_dt = dt_utc.astimezone(ZoneInfo("America/New_York"))
        if ny_dt.weekday() >= 5:
            return False
        minutes_of_day = ny_dt.hour * 60 + ny_dt.minute
        return (9 * 60 + 30) <= minutes_of_day < (16 * 60)

    def _schedule_rth_open_thesis_exit_timer(self) -> None:
        if not self._is_owner_thread():
            return
        try:
            clock_obj = getattr(self, "clock", None) or self._cached_clock
            if clock_obj is None or not hasattr(clock_obj, "set_time_alert_ns"):
                return
            now_ns = int(clock_obj.timestamp_ns() or 0) if hasattr(clock_obj, "timestamp_ns") else 0
            if now_ns > 100_000_000_000_000_000:
                now_utc = datetime.fromtimestamp(now_ns / 1_000_000_000.0, tz=UTC)
            else:
                now_utc = datetime.now(UTC)
            ny_tz = ZoneInfo("America/New_York")
            ny_now = now_utc.astimezone(ny_tz)
            rth_open_ny = ny_now.replace(hour=9, minute=30, second=0, microsecond=0)
            if ny_now >= rth_open_ny:
                return
            alert_ns = int(rth_open_ny.astimezone(UTC).timestamp() * 1_000_000_000)
            alert_name = f"thesis_exit_rth_open_{self._symbol_from_instrument_id(self._archetype_config.instrument_id)}"
            try:
                clock_obj.cancel_timer(alert_name)
            except (AttributeError, KeyError, RuntimeError, ValueError) as exc:
                logger.debug("Prior thesis-exit timer cancel skipped (%s): %s", alert_name, exc)
            clock_obj.set_time_alert_ns(
                name=alert_name,
                alert_time_ns=alert_ns,
                callback=self._on_rth_open_thesis_exit_timer,
            )
        except Exception as exc:
            logger.debug("Skipping RTH open thesis exit timer registration: %s", exc)

    def _on_rth_open_thesis_exit_timer(self, _event: Any = None) -> None:
        if self._thesis_invalidated and self._pending_thesis_exit:
            self._check_and_execute_pending_thesis_exit_at_price(0.0)

    def _register_carry_over_oco(
        self, sym: str, covered_qty: Decimal, stop_price: float, broker_order_id: str | None
    ) -> None:
        actor = self._resolve_telemetry_actor()
        oco_mon = getattr(actor, "oco_monitor", None) or getattr(actor, "_oco_monitor", None)
        if oco_mon is None or not hasattr(oco_mon, "register_protective_order"):
            return
        try:
            oco_mon.register_protective_order(
                symbol=sym,
                covered_qty=covered_qty,
                stop_price=Decimal(f"{float(stop_price):.4f}"),
                broker_order_id=broker_order_id,
                status="ACTIVE",
                persist=bool(getattr(oco_mon, "_persist_to_db", False)),
            )
        except Exception as exc:
            logger.error("Carry-over OCO register failed for %s (%s): %s", sym, broker_order_id, exc)
            self._latch_strategy_entry_freeze(symbol=sym, reason=f"CARRY_OVER_OCO_REGISTER_FAILED:{sym}:{exc}", alert_event_type="CARRY_OVER_OCO_REGISTER_FAILED")

    def ensure_carry_over_protective_stop(self) -> str | None:
        return self._ensure_protective_stop_coverage_on_start()

    def _ensure_protective_stop_coverage_on_start(self) -> str | None:
        if (
            not self._is_owner_thread()
            or self._thesis_invalidated
            or self._pending_thesis_exit
        ):
            return None
        target_inst = self._archetype_config.instrument_id
        signed_pos = self._open_position_signed_qty(target_inst)
        if signed_pos == Decimal(0):
            return None
        abs_pos = abs(signed_pos)
        sym = self._symbol_from_instrument_id(target_inst)
        open_stops = self._get_open_protective_stop_orders(target_inst)
        if open_stops:
            adopted = open_stops[0]
            cid = str(getattr(adopted, "client_order_id", "") or "")
            venue_oid = str(getattr(adopted, "venue_order_id", "") or "") or None
            stop_px = float(self._stop_price_by_cid.get(cid) or self._stop_price or 0.0)
            if stop_px > 0.0:
                self._sync_plan_gate_stop_price(
                    stop_px,
                    instrument_id=target_inst,
                    covered_qty=abs_pos,
                )
                self._register_carry_over_oco(sym, abs_pos, stop_px, venue_oid or cid or None)
            return cid
        if not self._should_submit_protective_stop() or not self._is_trader_registered():
            return None
        eff_stop = self._current_tightest_stop_price()
        if (eff_stop is None or eff_stop <= Decimal(0)) and self._risk_envelope is not None:
            eff_stop = self._risk_envelope.initial_stop_price
        if eff_stop is None or eff_stop <= Decimal(0):
            return None
        entry_side = OrderSide.BUY if signed_pos > Decimal(0) else OrderSide.SELL
        is_long_pos = signed_pos > Decimal(0)
        breached, eff_market_px = self._check_protective_stop_already_breached(
            target_inst,
            float(eff_stop),
            is_long=is_long_pos,
        )
        if breached:
            return self._submit_breached_stop_immediate_exit(
                inst_id=target_inst,
                is_long=is_long_pos,
                quantity=abs_pos,
                reference_price=eff_market_px,
                reason_tag="CARRY_OVER_STOP_BREACHED_IMMEDIATE_EXIT",
            )
        qty_obj = self._format_quantity(abs_pos, target_inst)
        new_cid = self._create_and_submit_protective_stop(
            instrument_id=target_inst,
            entry_side=entry_side,
            quantity=qty_obj,
            stop_loss_price=float(eff_stop),
            parent_entry_cid=f"carry-over-{sym}",
        )
        if new_cid:
            self._register_carry_over_oco(sym, abs_pos, float(eff_stop), new_cid)
        elif pos_qty_fallback := (abs_pos if abs_pos > Decimal(0) else None):
            self._fail_closed_unprotected_position(
                target_inst=target_inst,
                cid=None,
                reason=f"CARRY_OVER_PROTECTIVE_STOP_SUBMISSION_FAILED:{sym}",
                pos_qty=pos_qty_fallback,
            )
        return new_cid

    def on_stop(self) -> None:
        if self._is_owner_thread():
            if hasattr(self, "unsubscribe_bars"):
                try:
                    self.unsubscribe_bars(self._archetype_config.bar_type)
                except Exception as exc:
                    logger.debug(
                        "Skipping unsubscribe_bars on_stop for %s: %s",
                        self._archetype_config.bar_type,
                        exc,
                    )
                exec_bar_type = getattr(self._archetype_config, "execution_bar_type", None)
                if exec_bar_type is not None and exec_bar_type != self._archetype_config.bar_type:
                    try:
                        self.unsubscribe_bars(exec_bar_type)
                    except Exception as exc:
                        logger.debug(
                            "Skipping unsubscribe_bars on_stop for %s: %s",
                            exec_bar_type,
                            exc,
                        )
            try:
                self.unsubscribe_quotes(self.instrument_id)
            except Exception as exc:
                logger.debug(
                    "Skipping unsubscribe_quotes on_stop for %s: %s",
                    self.instrument_id,
                    exc,
                )
            if hasattr(self, "unsubscribe_instrument_status"):
                try:
                    self.unsubscribe_instrument_status(self.instrument_id)
                except Exception as exc:
                    logger.debug(
                        "Skipping unsubscribe_instrument_status on_stop for %s: %s",
                        self.instrument_id,
                        exc,
                    )

    def on_reset(self) -> None:
        parent_reset = getattr(super(), "on_reset", None)
        if callable(parent_reset):
            parent_reset()
        self._deferred_protective_stop_groups.clear()
        self._deferred_protective_stop_by_cid.clear()
        self._deferred_protective_stop_submission = None
        self._pending_protective_stop_sync = None
        self._clear_pending_stop_timers()
        self._active_protective_stops_by_inst.clear()
        self._stop_orders_by_cid.clear()
        self._stop_qty_by_cid.clear()
        self._stop_price_by_cid.clear()
        self._unconfirmed_stop_cids.clear()
        self._stop_submitted_bar_seq_by_cid.clear()
        self._active_entry_orders_by_inst.clear()
        self._pending_protective_stops.clear()
        self._safe_exit_machine.reset_all()
        self._tracked_signed_qty_by_inst.clear()
        self._entry_filled_qty = 0.0
        self._trailing_stop_price = None
        self._stop_price = None
        self._peak_favorable_price = None
        self._armed_entry_signal = None
        self._pending_thesis_exit = False

    def on_dispose(self) -> None:
        if self._is_owner_thread():
            alert_name = (
                f"thesis_exit_rth_open_{self._symbol_from_instrument_id(self._archetype_config.instrument_id)}"
            )
            clock_obj: Any | None = None
            try:
                clock_obj = getattr(self, "clock", None)
            except Exception:
                clock_obj = None
            if clock_obj is None:
                clock_obj = self._cached_clock
            if clock_obj is not None and hasattr(clock_obj, "cancel_timer"):
                try:
                    clock_obj.cancel_timer(alert_name)
                except (AttributeError, KeyError, RuntimeError, ValueError) as exc:
                    logger.debug("Dispose timer cancel skipped (%s): %s", alert_name, exc)
            self._safe_exit_machine.reset_all()
            self._cached_order_factory = None
            self._cached_clock = None
            self.bind_telemetry_actor(None)
            self._warmup_loader = None

    def on_quote(self, tick: Any) -> None:
        if tick is None or self._in_warmup:
            return
        if self._thesis_invalidated and self._pending_thesis_exit:
            tick_ts = int(
                getattr(tick, "ts_event", 0) or getattr(tick, "ts_init", 0) or 0
            )
            if tick_ts == 0 or self._is_rth_open_ts(tick_ts):
                bid_px = self._extract_price_float(getattr(tick, "bid_price", None))
                ask_px = self._extract_price_float(getattr(tick, "ask_price", None))
                if bid_px > 0.0 and ask_px > 0.0:
                    ref_px = 0.5 * (bid_px + ask_px)
                else:
                    ref_px = max(bid_px, ask_px, 0.0)
                self._check_and_execute_pending_thesis_exit_at_price(ref_px)

    @staticmethod
    def _extract_price_float(raw_px: Any) -> float:
        if raw_px is None:
            return 0.0
        if hasattr(raw_px, "as_double"):
            try:
                return float(raw_px.as_double())
            except (AttributeError, TypeError, ValueError) as exc:
                logger.debug("Price as_double conversion failed: %s", exc)
        try:
            return float(raw_px)
        except Exception:
            return 0.0

    def _is_instrument_halted(
        self, instrument_id: InstrumentId | None = None
    ) -> bool:
        if (
            instrument_id is None
            or str(instrument_id) == str(self._archetype_config.instrument_id)
        ):
            if self._instrument_halted:
                return True
        inst_key = str(instrument_id or self._archetype_config.instrument_id)
        return bool(self._halted_by_inst.get(inst_key, self._instrument_halted))

    def on_instrument_status(self, data: Any) -> None:
        if data is None:
            return
        inst_id = self._event_get(data, "instrument_id", None)
        if inst_id is not None:
            inst_str = str(inst_id)
            prim_str = str(self._archetype_config.instrument_id)
            prim_sym = self._symbol_from_instrument_id(
                self._archetype_config.instrument_id
            )
            inst_sym = self._symbol_from_instrument_id(inst_id)
            is_primary = inst_str == prim_str or inst_sym == prim_sym
        else:
            inst_str = str(self._archetype_config.instrument_id)
            is_primary = True

        raw_action = self._event_get(data, "action", None)
        if raw_action is None:
            raw_action = self._event_get(data, "status", None)

        action_name = ""
        action_int: int | None = None
        if raw_action is not None:
            if isinstance(raw_action, int) and not isinstance(raw_action, bool):
                action_int = int(raw_action)
            else:
                try:
                    action_int = int(raw_action)
                except Exception:
                    action_int = None
            name_attr = getattr(raw_action, "name", None)
            if name_attr is not None:
                action_name = str(name_attr).strip().upper()
            else:
                s = str(raw_action).strip().upper()
                if "." in s:
                    s = s.rsplit(".", 1)[-1]
                action_name = s

        is_trading_flag = self._event_get(data, "is_trading", None)

        halted: bool | None = None
        if action_name in (
            "HALT",
            "HALTED",
            "PAUSE",
            "PAUSED",
            "SUSPEND",
            "SUSPENDED",
            "NOT_AVAILABLE_FOR_TRADING",
            "NOT_AVAILABLE",
            "TRADING_HALT",
            "CLOSE",
            "CLOSED",
        ) or action_int in (8, 9, 10, 12, 15):
            halted = True
        elif action_name in (
            "TRADING",
            "OPEN",
            "RESUME",
            "RESUMED",
            "NORMAL",
            "ACTIVE",
        ) or action_int == 7:
            halted = False

        if isinstance(is_trading_flag, bool):
            if not is_trading_flag:
                halted = True
            elif halted is None and is_trading_flag:
                halted = False

        if halted is not None:
            self._halted_by_inst[inst_str] = halted
            if is_primary:
                self._instrument_halted = halted

    def _default_stop_reason_tag(self) -> str:
        archetype_id = getattr(self._archetype_config, "ARCHETYPE_ID", None)
        if archetype_id == StrategyArchetypeId.VOLATILITY_BREAKOUT:
            return "VOL_ADAPTIVE_STOP"
        if archetype_id == StrategyArchetypeId.MEAN_REVERSION:
            return "MEAN_REV_DISASTER_STOP"
        if archetype_id == StrategyArchetypeId.ALPHA_SWING_EXECUTION:
            return "ALPHA_SWING_CHANDELIER_STOP"
        return "ATR_TRAILING_STOP"

    def _check_and_execute_take_profit_or_corrected_stop(
        self,
        bar: Bar,
        *,
        include_stop_check: bool = False,
        stop_reason_tag: str | None = None,
    ) -> bool:
        if self._in_warmup:
            return False
        target_inst = (
            bar.bar_type.instrument_id
            if hasattr(bar, "bar_type") and hasattr(bar.bar_type, "instrument_id")
            else self._archetype_config.instrument_id
        )
        signed_pos = self._open_position_signed_qty(target_inst)
        pos_qty = float(abs(signed_pos)) if signed_pos != Decimal(0) else self._current_position_qty(target_inst)
        if pos_qty <= 0.0:
            return False
        is_long = signed_pos > Decimal(0) if signed_pos != Decimal(0) else (self._archetype_config.plan_side == PlanSide.LONG)
        is_primary_bar = (
            not hasattr(bar, "bar_type")
            or bar.bar_type == self._archetype_config.bar_type
        )
        raw_ts_event = int(getattr(bar, "ts_event", 0) or 0)
        raw_ts_init = int(getattr(bar, "ts_init", 0) or 0)
        bar_ts = raw_ts_event if raw_ts_event > 0 else raw_ts_init
        bar_open_val = float(bar.open.as_double()) if hasattr(bar, "open") else float(bar.close.as_double())
        bar_high_val = float(bar.high.as_double())
        bar_low_val = float(bar.low.as_double())
        close_px = float(bar.close.as_double())
        if (
            not all(
                math.isfinite(p) and p > 0.0
                for p in (bar_open_val, bar_high_val, bar_low_val, close_px)
            )
            or bar_high_val < bar_low_val
        ):
            logger.warning(
                "Skipping malformed bar in stop/take-profit check for %s: OHLC=(%s, %s, %s, %s)",
                target_inst,
                bar_open_val,
                bar_high_val,
                bar_low_val,
                close_px,
            )
            return False
        attr_rh = getattr(bar, "raw_high", None)
        attr_rl = getattr(bar, "raw_low", None)
        if attr_rh is not None:
            rh_f = float(attr_rh)
            if math.isfinite(rh_f) and rh_f > 0.0:
                bar_high_val = max(bar_high_val, rh_f)
        if attr_rl is not None:
            rl_f = float(attr_rl)
            if math.isfinite(rl_f) and rl_f > 0.0:
                bar_low_val = min(bar_low_val, rl_f)
        raw_high_px = self._current_bar_raw_high(
            bar_high_val,
            is_primary=is_primary_bar,
            bar_ts_ns=bar_ts,
            bar_type=getattr(bar, "bar_type", None),
        )
        raw_low_px = self._current_bar_raw_low(
            bar_low_val,
            is_primary=is_primary_bar,
            bar_ts_ns=bar_ts,
            bar_type=getattr(bar, "bar_type", None),
        )

        if bar_ts > 0 and self._is_owner_thread():
            try:
                open_positions = list(
                    self.cache.positions_open(instrument_id=target_inst) or []
                )
            except Exception:
                open_positions = []
            bar_bt = getattr(bar, "bar_type", None)
            step_ns = 0
            bar_spec = getattr(bar_bt, "spec", None)
            if bar_spec is not None:
                try:
                    raw_step = int(getattr(bar_spec, "step", 0) or 0)
                    agg_str = str(getattr(bar_spec, "aggregation", "") or "").upper()
                    if raw_step > 0:
                        if "MINUTE" in agg_str:
                            step_ns = raw_step * 60_000_000_000
                        elif "HOUR" in agg_str:
                            step_ns = raw_step * 3_600_000_000_000
                        elif "DAY" in agg_str:
                            step_ns = raw_step * 86_400_000_000_000
                except (TypeError, ValueError):
                    step_ns = 0
            if step_ns <= 0 and is_primary_bar:
                tf_key = str(getattr(self._archetype_config, "bar_timeframe", "") or "").strip().lower()
                step_ns = {
                    "1m": 60_000_000_000,
                    "5m": 300_000_000_000,
                    "15m": 900_000_000_000,
                    "30m": 1_800_000_000_000,
                    "1h": 3_600_000_000_000,
                    "4h": 14_400_000_000_000,
                    "1d": 86_400_000_000_000,
                }.get(tf_key, 0)
            bar_start_ts = bar_ts - step_ns if step_ns > 0 else bar_ts
            exec_bt = getattr(self._archetype_config, "execution_bar_type", None)
            has_multi_min_exec_sub = (
                is_primary_bar
                and exec_bt is not None
                and exec_bt != self._archetype_config.bar_type
                and step_ns > 60_000_000_000
            )
            has_same_or_pre_entry_open = any(
                (
                    int(getattr(pos, "ts_opened", 0) or 0) >= bar_ts
                    or (
                        has_multi_min_exec_sub
                        and int(getattr(pos, "ts_opened", 0) or 0) > bar_start_ts
                    )
                )
                for pos in open_positions
            )
            if has_same_or_pre_entry_open:
                return False

        if include_stop_check and self._trailing_stop_price is not None and self._trailing_stop_price > 0.0:
            stop_hit = (raw_low_px <= self._trailing_stop_price) if is_long else (raw_high_px >= self._trailing_stop_price)
            if stop_hit:
                exit_side = OrderSide.SELL if is_long else OrderSide.BUY
                resolved_stop_tag = (
                    stop_reason_tag
                    if stop_reason_tag is not None and str(stop_reason_tag).strip() != ""
                    else self._default_stop_reason_tag()
                )
                self._submit_plan_gated_exit(
                    exit_side=exit_side,
                    reference_price=close_px,
                    quantity=pos_qty,
                    instrument_id=target_inst,
                    reason_tag=resolved_stop_tag,
                )
                return True

        env = self._risk_envelope or getattr(self._archetype_config, "_plan_risk_envelope", None)
        tp_dec = getattr(env, "take_profit_price", None) if env is not None else None
        if tp_dec is not None and Decimal(str(tp_dec)) > Decimal(0):
            tp_px = float(tp_dec)
            tp_hit = (raw_high_px >= tp_px) if is_long else (raw_low_px <= tp_px)
            if tp_hit:
                exit_side = OrderSide.SELL if is_long else OrderSide.BUY
                self._submit_plan_gated_exit(
                    exit_side=exit_side,
                    reference_price=close_px,
                    quantity=pos_qty,
                    instrument_id=target_inst,
                    reason_tag="TAKE_PROFIT_REACHED",
                )
                return True
        return False

    def _update_intraday_avwap(
        self,
        bar_ts_ns: int,
        high_px: float,
        low_px: float,
        close_px: float,
        vol_px: float,
    ) -> None:
        if bar_ts_ns > 100_000_000_000_000_000:
            ny_dt = datetime.fromtimestamp(
                bar_ts_ns / 1_000_000_000.0, tz=UTC
            ).astimezone(ZoneInfo("America/New_York"))
            sess_date = ny_dt.date()
            if self._avwap_session_date != sess_date:
                self._avwap_session_date = sess_date
                self._avwap_cum_pv = 0.0
                self._avwap_cum_vol = 0.0
        typ_px = (high_px + low_px + close_px) / 3.0
        eff_vol = max(0.0, float(vol_px))
        if eff_vol > 0.0 and typ_px > 0.0:
            self._avwap_cum_pv += typ_px * eff_vol
            self._avwap_cum_vol += eff_vol

    def _current_intraday_avwap(self) -> float:
        if self._avwap_cum_vol > 0.0:
            return self._avwap_cum_pv / self._avwap_cum_vol
        return 0.0

    def _update_rth_tod_volume(self, bar_ts_ns: int, vol_px: float) -> float | None:
        """Tracks rolling 20-day RTH cumulative volume at the same NY time-of-day and returns empirical quantile."""
        if bar_ts_ns <= 100_000_000_000_000_000:
            return None
        ny_dt = datetime.fromtimestamp(
            bar_ts_ns / 1_000_000_000.0, tz=UTC
        ).astimezone(ZoneInfo("America/New_York"))
        sess_date = ny_dt.date()
        tod_min = ny_dt.hour * 60 + ny_dt.minute
        if self._rth_cum_vol_date != sess_date:
            self._rth_cum_vol_date = sess_date
            self._rth_cum_vol_today = 0.0
        self._rth_cum_vol_today += max(0.0, float(vol_px))
        hist = self._rth_cum_vol_history_by_tod.setdefault(tod_min, [])
        q_val: float | None = None
        if len(hist) >= 2:
            q_val = empirical_rank_quantile(hist[-20:], self._rth_cum_vol_today)
        hist.append(self._rth_cum_vol_today)
        if len(hist) > 60:
            del hist[:-60]
        return q_val

    def _update_daily_atr_chandelier_ratchet(self, bar: Bar) -> None:
        """Ratchets protective stop strictly monotonically using `daily_atr_14` and throttled by `c_collar_atr * daily_atr_14`."""
        if self._in_warmup:
            return
        target_inst = (
            bar.bar_type.instrument_id
            if hasattr(bar, "bar_type") and hasattr(bar.bar_type, "instrument_id")
            else self._archetype_config.instrument_id
        )
        if self._safe_exit_machine.is_active_for(target_inst):
            return
        signed_pos = self._open_position_signed_qty(target_inst)
        if signed_pos == Decimal(0):
            return

        close_px = float(bar.close.as_double())
        high_px = float(bar.high.as_double())
        low_px = float(bar.low.as_double())
        daily_atr = self._resolve_daily_atr_14(close_px)
        if daily_atr <= 0.0:
            return

        cfg = self._archetype_config
        atr_mult = float(cfg.atr_stop_multiplier)
        env = self._risk_envelope or getattr(cfg, "_plan_risk_envelope", None)
        c_collar_atr = (
            float(env.collar.limit_collar_atr)
            if env is not None and getattr(env, "collar", None) is not None
            else float(default_limit_collar_for_archetype(cfg.ARCHETYPE_ID).limit_collar_atr)
        )
        tick_dec = self._resolve_tick_size(target_inst)
        tick_f = float(tick_dec)
        min_step = max(tick_f, c_collar_atr * daily_atr)

        open_stops = self._get_open_protective_stop_orders(target_inst)
        open_stop_prices = [
            float(
                self._stop_price_by_cid.get(str(getattr(s, "client_order_id", "") or ""), 0.0)
                or 0.0
            )
            for s in open_stops
        ]
        pos_open_stop_prices = [p for p in open_stop_prices if p > 0.0]
        latest_px = self._resolve_latest_market_price(target_inst)

        if signed_pos > Decimal(0):
            active_venue_stop = max(pos_open_stop_prices) if pos_open_stop_prices else 0.0
            active_stop = float(
                self._trailing_stop_price
                or active_venue_stop
                or (
                    self._stop_price
                    if self._stop_price is not None and 0.0 < float(self._stop_price) < close_px
                    else 0.0
                )
                or 0.0
            )
            if self._trailing_stop_price is None and active_stop > 0.0:
                self._trailing_stop_price = active_stop
            self._peak_favorable_price = (
                high_px
                if self._peak_favorable_price is None
                else max(self._peak_favorable_price, high_px)
            )
            plan_floor = (
                float(env.initial_stop_price)
                if env is not None and env.initial_stop_price > Decimal(0)
                else 0.0
            )
            floor_stop = (
                active_stop
                if active_stop > 0.0
                else (
                    plan_floor
                    if plan_floor > 0.0 and plan_floor < min(close_px, low_px)
                    else 0.0
                )
            )
            raw_cand = self._peak_favorable_price - (atr_mult * daily_atr)
            bounded_cand = max(raw_cand, floor_stop) if floor_stop > 0.0 else raw_cand
            if bounded_cand <= 0.0:
                return
            cand_q = float(
                quantize_price_rule_612(
                    Decimal(f"{bounded_cand:.6f}"),
                    side=PlanSide.LONG,
                    tick_size=tick_dec,
                )
            )
            market_ceil = min(close_px, latest_px) if latest_px > 0.0 else close_px
            if market_ceil > tick_f and cand_q >= market_ceil - (tick_f * 0.5):
                max_admissible = float(
                    quantize_price_rule_612(
                        Decimal(f"{max(tick_f, market_ceil - tick_f):.6f}"),
                        side=PlanSide.LONG,
                        tick_size=tick_dec,
                    )
                )
                if max_admissible <= 0.0 or max_admissible >= market_ceil - (tick_f * 0.5):
                    return
                cand_q = max_admissible
            cur_stop = active_stop
            if (cur_stop <= 0.0 or cand_q >= cur_stop + min_step) and cand_q < market_ceil - (
                tick_f * 0.5
            ):
                replaced_cid = self._replace_protective_stop_price(cand_q, target_inst)
                if replaced_cid is not None or not open_stops:
                    self._trailing_stop_price = cand_q
        else:
            active_venue_stop = min(pos_open_stop_prices) if pos_open_stop_prices else 0.0
            active_stop = float(
                self._trailing_stop_price
                or active_venue_stop
                or (
                    self._stop_price
                    if self._stop_price is not None and float(self._stop_price) > close_px
                    else 0.0
                )
                or 0.0
            )
            if self._trailing_stop_price is None and active_stop > 0.0:
                self._trailing_stop_price = active_stop
            self._peak_favorable_price = (
                low_px
                if self._peak_favorable_price is None
                else min(self._peak_favorable_price, low_px)
            )
            plan_ceil = (
                float(env.initial_stop_price)
                if env is not None and env.initial_stop_price > Decimal(0)
                else 0.0
            )
            ceil_stop = (
                active_stop
                if active_stop > 0.0
                else (
                    plan_ceil
                    if plan_ceil > 0.0 and plan_ceil > max(close_px, high_px)
                    else 0.0
                )
            )
            raw_cand = self._peak_favorable_price + (atr_mult * daily_atr)
            bounded_cand = min(raw_cand, ceil_stop) if ceil_stop > 0.0 else raw_cand
            if bounded_cand <= 0.0:
                return
            cand_q = float(
                quantize_price_rule_612(
                    Decimal(f"{bounded_cand:.6f}"),
                    side=PlanSide.SHORT,
                    tick_size=tick_dec,
                )
            )
            market_floor = max(close_px, latest_px) if latest_px > 0.0 else close_px
            if market_floor > 0.0 and cand_q <= market_floor + (tick_f * 0.5):
                min_admissible = float(
                    quantize_price_rule_612(
                        Decimal(f"{market_floor + tick_f:.6f}"),
                        side=PlanSide.SHORT,
                        tick_size=tick_dec,
                    )
                )
                if min_admissible <= market_floor + (tick_f * 0.5):
                    return
                cand_q = min_admissible
            cur_stop = active_stop
            if (cur_stop <= 0.0 or cand_q <= cur_stop - min_step) and cand_q > market_floor + (
                tick_f * 0.5
            ):
                replaced_cid = self._replace_protective_stop_price(cand_q, target_inst)
                if replaced_cid is not None or not open_stops:
                    self._trailing_stop_price = cand_q

    def _dispatch_entry_signal(
        self,
        *,
        order_side: OrderSide,
        bar: Bar,
        reference_price: float,
        stop_loss_price: float,
        tags: List[str] | None = None,
        tod_volume_quantile: float | None = None,
    ) -> str:
        """Dispatches or arms an entry signal according to `ExecutionSpec.trigger_policy`."""
        bar_ts = int(getattr(bar, "ts_event", 0) or getattr(bar, "ts_init", 0) or 0)
        if self._is_entry_past_valid_until(bar_ts):
            self._armed_entry_signal = None
            return ""
        exec_spec = self._resolve_execution_spec()
        use_implicit_atr = (
            bool(self._archetype_config.use_limit_orders)
            or self._has_explicit_plan_atr()
        )
        daily_atr = (
            self._resolve_daily_atr_14(reference_price) if use_implicit_atr else 0.0
        )
        if (
            exec_spec.trigger_policy == TriggerPolicy.FIRST_WINDOW_IMMEDIATE
            or self._archetype_config.execution_bar_type == self._archetype_config.bar_type
        ):
            return self._submit_plan_gated_entry(
                order_side=order_side,
                reference_price=reference_price,
                atr=daily_atr,
                limit_price=reference_price,
                stop_loss_price=stop_loss_price,
                tags=tags,
            )

        if exec_spec.trigger_policy == TriggerPolicy.HYBRID_15M_1M_BREAKOUT:
            if (
                exec_spec.window_quantile is not None
                and tod_volume_quantile is not None
                and tod_volume_quantile < float(exec_spec.window_quantile)
            ):
                return ""

        self._armed_entry_signal = {
            "order_side": order_side,
            "breakout_level": (
                float(bar.high.as_double())
                if order_side == OrderSide.BUY
                else float(bar.low.as_double())
            ),
            "reference_price": float(reference_price),
            "stop_loss_price": float(stop_loss_price),
            "tags": list(tags or []),
            "armed_ts_ns": bar_ts,
            "trigger_policy": exec_spec.trigger_policy,
        }
        return ""

    def evaluate_primary_bar(self, bar: Bar) -> None:
        """Evaluates primary `15m` bars (implemented by concrete strategy archetypes)."""
        _ = bar

    def evaluate_execution_bar(self, bar: Bar) -> None:
        """Evaluates `1m` execution bars for armed `HYBRID_15M_1M_BREAKOUT` / `INTRADAY_AVWAP_PULLBACK` entries."""
        armed = self._armed_entry_signal
        if not armed:
            return
        if (
            self._exit_only_mode
            or self._thesis_invalidated
            or self._has_inflight_or_open_entry_order()
            or self._open_position_signed_qty() != Decimal(0)
        ):
            self._armed_entry_signal = None
            return
        bar_ts = int(getattr(bar, "ts_event", 0) or getattr(bar, "ts_init", 0) or 0)
        if self._is_entry_past_valid_until(bar_ts):
            self._armed_entry_signal = None
            return

        order_side: OrderSide = armed["order_side"]
        close_px = float(bar.close.as_double())
        high_px = float(bar.high.as_double())
        low_px = float(bar.low.as_double())
        policy: TriggerPolicy = armed.get("trigger_policy", TriggerPolicy.HYBRID_15M_1M_BREAKOUT)
        triggered = False
        if policy == TriggerPolicy.HYBRID_15M_1M_BREAKOUT:
            level = float(armed["breakout_level"])
            if order_side == OrderSide.BUY:
                triggered = close_px >= level or high_px > level
            else:
                triggered = close_px <= level or low_px < level
        elif policy == TriggerPolicy.INTRADAY_AVWAP_PULLBACK:
            avwap = self._current_intraday_avwap()
            if avwap > 0.0:
                if order_side == OrderSide.BUY:
                    triggered = low_px <= avwap <= close_px
                else:
                    triggered = high_px >= avwap >= close_px

        if not triggered:
            return

        self._armed_entry_signal = None
        stop_atr = self._resolve_daily_atr_14(close_px)
        atr_mult = float(self._archetype_config.atr_stop_multiplier)
        raw_stop = (
            close_px - (atr_mult * stop_atr)
            if order_side == OrderSide.BUY
            else close_px + (atr_mult * stop_atr)
        )
        stop_px = self._resolve_entry_stop_price(close_px, raw_stop)
        prev_stop = self._trailing_stop_price
        prev_peak = self._peak_favorable_price
        self._trailing_stop_price = stop_px
        self._peak_favorable_price = high_px if order_side == OrderSide.BUY else low_px
        use_implicit_atr = (
            bool(self._archetype_config.use_limit_orders)
            or self._has_explicit_plan_atr()
        )
        daily_atr = stop_atr if use_implicit_atr else 0.0
        entry_cid = self._submit_plan_gated_entry(
            order_side=order_side,
            reference_price=close_px,
            atr=daily_atr,
            limit_price=close_px,
            stop_loss_price=stop_px,
            tags=armed.get("tags"),
        )
        if not entry_cid or self._is_order_denied_or_rejected(entry_cid):
            self._trailing_stop_price = prev_stop
            self._peak_favorable_price = prev_peak

    def on_bar(self, bar: Bar) -> None:
        if not hasattr(bar, "bar_type"):
            return
        exec_bar_type = getattr(self._archetype_config, "execution_bar_type", None)
        if bar.bar_type == self._archetype_config.bar_type:
            if hasattr(bar, "high") and hasattr(bar, "low") and hasattr(bar, "close"):
                if not self._record_primary_bar(bar):
                    raw_ts_event = int(getattr(bar, "ts_event", 0) or 0)
                    raw_ts_init = int(getattr(bar, "ts_init", 0) or 0)
                    bar_ts = raw_ts_event if raw_ts_event > 0 else raw_ts_init
                    if (
                        not self._in_warmup
                        and bar_ts > 0
                        and bar_ts == self._last_bar_ts_ns
                    ):
                        self._check_and_execute_take_profit_or_corrected_stop(
                            bar,
                            include_stop_check=True,
                            stop_reason_tag="CORRECTED_BAR_STOP_EXIT",
                        )
                    return
                bar_ts = int(getattr(bar, "ts_event", 0) or getattr(bar, "ts_init", 0) or 0)
                if exec_bar_type == self._archetype_config.bar_type:
                    self._update_intraday_avwap(
                        bar_ts,
                        float(bar.high.as_double()),
                        float(bar.low.as_double()),
                        float(bar.close.as_double()),
                        float(bar.volume.as_double()),
                    )
                if self._in_warmup:
                    self.evaluate_primary_bar(bar)
                    return
                if self._check_and_execute_pending_thesis_exit(bar):
                    return
                if self._check_and_execute_take_profit_or_corrected_stop(
                    bar,
                    include_stop_check=True,
                    stop_reason_tag=None,
                ):
                    return
                self._update_daily_atr_chandelier_ratchet(bar)
            target_inst = (
                bar.bar_type.instrument_id
                if hasattr(bar.bar_type, "instrument_id")
                else self._archetype_config.instrument_id
            )
            if (
                self._is_instrument_halted(target_inst)
                and self._open_position_signed_qty(target_inst) == Decimal(0)
                and self._current_position_qty(target_inst) <= 0.0
            ):
                return
            bar_ts = int(getattr(bar, "ts_event", 0) or getattr(bar, "ts_init", 0) or 0)
            if self._is_entry_past_valid_until(bar_ts):
                self._armed_entry_signal = None
            self.evaluate_primary_bar(bar)
            return

        if exec_bar_type is not None and bar.bar_type == exec_bar_type:
            raw_ts_event = int(getattr(bar, "ts_event", 0) or 0)
            raw_ts_init = int(getattr(bar, "ts_init", 0) or 0)
            bar_ts = raw_ts_event if raw_ts_event > 0 else raw_ts_init
            open_px = float(bar.open.as_double())
            high_px = float(bar.high.as_double())
            low_px = float(bar.low.as_double())
            close_px = float(bar.close.as_double())
            vol_px = float(bar.volume.as_double())
            if (
                not all(
                    math.isfinite(p) and p > 0.0
                    for p in (open_px, high_px, low_px, close_px)
                )
                or not (math.isfinite(vol_px) and vol_px >= 0.0)
                or high_px < low_px
            ):
                logger.warning(
                    "Ignoring malformed execution bar for %s: OHLC=(%s, %s, %s, %s), vol=%s",
                    bar.bar_type,
                    open_px,
                    high_px,
                    low_px,
                    close_px,
                    vol_px,
                )
                return
            if bar_ts > 0:
                self._last_exec_bar_ts_ns = bar_ts
            self._last_exec_close = close_px
            self._last_exec_high = high_px
            self._last_exec_low = low_px
            self._update_intraday_avwap(bar_ts, high_px, low_px, close_px, vol_px)
            if self._in_warmup:
                return
            if self._is_owner_thread():
                self._flush_cross_thread_orders()
            self._expire_stale_unfilled_entry_orders(now_ts_ns=bar_ts)
            if self._check_and_execute_pending_thesis_exit(bar):
                return
            if self._check_and_execute_take_profit_or_corrected_stop(
                bar, include_stop_check=True, stop_reason_tag=None
            ):
                return
            self._update_daily_atr_chandelier_ratchet(bar)
            target_inst = (
                bar.bar_type.instrument_id
                if hasattr(bar.bar_type, "instrument_id")
                else self._archetype_config.instrument_id
            )
            if (
                self._is_instrument_halted(target_inst)
                and self._open_position_signed_qty(target_inst) == Decimal(0)
                and self._current_position_qty(target_inst) <= 0.0
            ):
                return
            if self._is_entry_past_valid_until(bar_ts):
                self._armed_entry_signal = None
                return
            self.evaluate_execution_bar(bar)

    def _has_explicit_plan_atr(self) -> bool:
        cfg = self._archetype_config
        env = self._risk_envelope or getattr(cfg, "_plan_risk_envelope", None)
        env_atr = getattr(env, "daily_atr_14", None) if env is not None else None
        if env_atr is not None and float(env_atr) > 0.0 and math.isfinite(float(env_atr)):
            return True
        cfg_atr = getattr(cfg, "_plan_daily_atr_14", None)
        if cfg_atr is not None and float(cfg_atr) > 0.0 and math.isfinite(float(cfg_atr)):
            return True
        return False

    def _resolve_entry_limit_price(
        self,
        order_side: OrderSide,
        reference_price: float,
        atr: float,
        limit_price: float | None = None,
        instrument_id: InstrumentId | None = None,
    ) -> float:
        """Resolves the marketable limit entry price bounded by `MarketableLimitCollar` (Rule 612)."""
        if reference_price <= 0.0:
            return float(limit_price or 0.0)
        cfg = self._archetype_config
        env = self._risk_envelope or getattr(cfg, "_plan_risk_envelope", None)
        plan_side = (
            PlanSide.LONG
            if "BUY" in str(order_side).upper()
            else PlanSide.SHORT
        )
        ref_dec = Decimal(f"{float(reference_price):.6f}")
        use_atr_collar = (
            (float(atr) > 0.0)
            or bool(cfg.use_limit_orders)
            or self._has_explicit_plan_atr()
        )
        if use_atr_collar:
            eff_atr = float(atr) if float(atr) > 0.0 else self._resolve_daily_atr_14(reference_price)
            atr_dec: Decimal | None = Decimal(f"{max(0.0, eff_atr):.6f}")
            daily_atr_arg: Decimal | None = env.daily_atr_14 if env is not None else None
        else:
            atr_dec = None
            daily_atr_arg = None
        collar = (
            env.collar
            if env is not None and getattr(env, "collar", None) is not None
            else default_limit_collar_for_archetype(self._archetype_config.ARCHETYPE_ID)
        )
        tick_dec = (
            self._resolve_tick_size(instrument_id)
            if instrument_id is not None
            else rule_612_tick_size(ref_dec)
        )
        worst_limit_dec = collar.compute_worst_limit_price(
            plan_side,
            ref_dec,
            atr_dec,
            daily_atr_14=daily_atr_arg,
            tick_size=tick_dec,
        )
        worst_limit = float(worst_limit_dec)
        if (
            limit_price is not None
            and float(limit_price) > 0.0
            and abs(float(limit_price) - float(reference_price)) > 1e-9
        ):
            req_limit = float(
                quantize_price_rule_612(
                    Decimal(f"{float(limit_price):.6f}"),
                    side=plan_side,
                    tick_size=tick_dec,
                )
            )
            if plan_side == PlanSide.LONG:
                return min(req_limit, worst_limit)
            return max(req_limit, worst_limit)
        return worst_limit

    def _flush_delayed_orders(self, current_bar: Bar) -> None:
        if not self._delayed_order_queue or self._in_warmup:
            return
        due = [
            item
            for item in self._delayed_order_queue
            if int(item.get("due_bar_seq", 0)) <= self._post_warmup_bar_seq
        ]
        if not due:
            return
        self._delayed_order_queue = [
            item
            for item in self._delayed_order_queue
            if int(item.get("due_bar_seq", 0)) > self._post_warmup_bar_seq
        ]
        prev_flushing = self._flushing_delayed_orders
        self._flushing_delayed_orders = True
        try:
            for item in due:
                action = item.get("action")
                kwargs = dict(item.get("kwargs", {}))
                target_inst = kwargs.get("instrument_id") or self._archetype_config.instrument_id
                cur_px = float(current_bar.close.as_double())
                if action == "entry":
                    bar_ts_cur = int(
                        getattr(current_bar, "ts_event", 0)
                        or getattr(current_bar, "ts_init", 0)
                        or 0
                    )
                    if self._is_entry_past_valid_until(bar_ts_cur):
                        continue
                    orig_ref = float(kwargs.get("reference_price") or cur_px)
                    orig_stop = kwargs.get("stop_loss_price")
                    if cur_px > 0.0:
                        kwargs["reference_price"] = cur_px
                        kwargs["limit_price"] = cur_px
                        if orig_stop is not None and float(orig_stop) > 0.0:
                            stop_dist = abs(orig_ref - float(orig_stop))
                            order_side = kwargs.get("order_side", OrderSide.BUY)
                            is_buy = "BUY" in str(order_side).upper()
                            raw_stop = (
                                max(0.01, cur_px - stop_dist)
                                if is_buy
                                else cur_px + stop_dist
                            )
                            kwargs["stop_loss_price"] = self._resolve_entry_stop_price(
                                cur_px,
                                raw_stop,
                                quantity=kwargs.get("quantity"),
                                instrument_id=target_inst,
                            )
                    self._submit_plan_gated_entry(**kwargs)
                elif action == "exit":
                    if cur_px > 0.0:
                        kwargs["reference_price"] = cur_px
                    self._submit_plan_gated_exit(**kwargs)
        finally:
            self._flushing_delayed_orders = prev_flushing

    def _record_primary_bar(self, bar: Bar) -> bool:
        self._sync_engine_handles()
        if not self._in_warmup and self._is_owner_thread():
            self._flush_cross_thread_orders()
        raw_ts_event = int(getattr(bar, "ts_event", 0) or 0)
        raw_ts_init = int(getattr(bar, "ts_init", 0) or 0)
        bar_ts = raw_ts_event if raw_ts_event > 0 else raw_ts_init
        bar_high = float(bar.high.as_double())
        bar_low = float(bar.low.as_double())
        dt_key = (str(bar.bar_type), bar_ts) if hasattr(bar, "bar_type") else None
        cleaned_pair = (
            self._cleaned_bar_extremes_by_ts_ns.get(dt_key)
            if dt_key is not None
            else None
        )
        if cleaned_pair is None:
            cleaned_pair = self._cleaned_bar_extremes_by_ts_ns.get(bar_ts)
        if cleaned_pair is not None:
            cleaned_high, cleaned_low = float(cleaned_pair[0]), float(cleaned_pair[1])
        else:
            attr_ch = getattr(bar, "cleaned_high", None)
            attr_cl = getattr(bar, "cleaned_low", None)
            cleaned_high = float(attr_ch) if attr_ch is not None else bar_high
            cleaned_low = float(attr_cl) if attr_cl is not None else bar_low

        raw_pair = (
            self._raw_bar_extremes_by_ts_ns.get(dt_key)
            if dt_key is not None
            else None
        )
        if raw_pair is None:
            raw_pair = self._raw_bar_extremes_by_ts_ns.get(bar_ts)
        if raw_pair is not None:
            raw_high, raw_low = float(raw_pair[0]), float(raw_pair[1])
        else:
            attr_rh = getattr(bar, "raw_high", None)
            attr_rl = getattr(bar, "raw_low", None)
            raw_high = (
                max(bar_high, float(attr_rh))
                if attr_rh is not None
                else max(bar_high, cleaned_high)
            )
            raw_low = (
                min(bar_low, float(attr_rl))
                if attr_rl is not None
                else min(bar_low, cleaned_low)
            )

        bar_open = float(bar.open.as_double())
        close_val = float(bar.close.as_double())
        vol_val = float(bar.volume.as_double())
        if (
            not all(
                math.isfinite(p) and p > 0.0
                for p in (
                    bar_open,
                    bar_high,
                    bar_low,
                    close_val,
                    cleaned_high,
                    cleaned_low,
                    raw_high,
                    raw_low,
                )
            )
            or not (math.isfinite(vol_val) and vol_val >= 0.0)
            or bar_high < bar_low
            or cleaned_high < cleaned_low
            or raw_high < raw_low
        ):
            logger.warning(
                "Ignoring malformed primary bar for %s: OHLC=(%s, %s, %s, %s), vol=%s",
                bar.bar_type,
                bar_open,
                bar_high,
                bar_low,
                close_val,
                vol_val,
            )
            return False

        if bar_ts > 0 and self._last_bar_ts_ns > 0 and bar_ts <= self._last_bar_ts_ns:
            if (
                len(self._bar_ts_ns_window) == len(self._closes)
                and bar_ts in self._bar_ts_ns_window
            ):
                rev_idx = (
                    len(self._bar_ts_ns_window)
                    - 1
                    - self._bar_ts_ns_window[::-1].index(bar_ts)
                )
                self._highs[rev_idx] = cleaned_high
                self._lows[rev_idx] = cleaned_low
                self._raw_highs[rev_idx] = raw_high
                self._raw_lows[rev_idx] = raw_low
                self._closes[rev_idx] = close_val
                self._volumes[rev_idx] = vol_val
            return False
        if bar_ts > 0:
            self._last_bar_ts_ns = bar_ts
            bar_ny_date = (
                datetime.fromtimestamp(bar_ts / 1_000_000_000.0, tz=UTC)
                .astimezone(ZoneInfo("America/New_York"))
                .date()
            )
            if self._daily_ohlc_date is None:
                self._daily_ohlc_date = bar_ny_date
                self._daily_cur_high = cleaned_high
                self._daily_cur_low = cleaned_low
                self._daily_cur_close = close_val
            elif bar_ny_date > self._daily_ohlc_date:
                if self._daily_cur_close > 0.0:
                    self._completed_daily_highs.append(self._daily_cur_high)
                    self._completed_daily_lows.append(self._daily_cur_low)
                    self._completed_daily_closes.append(self._daily_cur_close)
                    if len(self._completed_daily_closes) > 60:
                        del self._completed_daily_highs[:-60]
                        del self._completed_daily_lows[:-60]
                        del self._completed_daily_closes[:-60]
                self._daily_ohlc_date = bar_ny_date
                self._daily_cur_high = cleaned_high
                self._daily_cur_low = cleaned_low
                self._daily_cur_close = close_val
            elif bar_ny_date == self._daily_ohlc_date:
                self._daily_cur_high = max(self._daily_cur_high, cleaned_high)
                self._daily_cur_low = min(self._daily_cur_low, cleaned_low)
                self._daily_cur_close = close_val

        self._highs.append(cleaned_high)
        self._lows.append(cleaned_low)
        self._raw_highs.append(raw_high)
        self._raw_lows.append(raw_low)
        self._closes.append(close_val)
        self._volumes.append(vol_val)
        self._bar_ts_ns_window.append(bar_ts)
        self._last_tod_volume_quantile = self._update_rth_tod_volume(bar_ts, vol_val)
        max_keep = max(self._archetype_config.lookback_window * 3, 120)
        if len(self._closes) > max_keep:
            del self._highs[:-max_keep]
            del self._lows[:-max_keep]
            del self._raw_highs[:-max_keep]
            del self._raw_lows[:-max_keep]
            del self._closes[:-max_keep]
            del self._volumes[:-max_keep]
            del self._bar_ts_ns_window[:-max_keep]
        if not self._in_warmup:
            self._post_warmup_bar_seq += 1
            self._expire_stale_unfilled_entry_orders()
            self._flush_delayed_orders(bar)
        return True

    def _expire_stale_unfilled_entry_orders(
        self, now_ts_ns: int | None = None
    ) -> None:
        if not self._active_entry_orders_by_inst:
            return
        valid_until_ns: int | None = None
        if (
            self._risk_envelope is not None
            and getattr(self._risk_envelope, "valid_until", None) is not None
        ):
            vu = self._risk_envelope.valid_until
            if isinstance(vu, datetime):
                vu_utc = vu if vu.tzinfo is not None else vu.replace(tzinfo=UTC)
                valid_until_ns = int(vu_utc.timestamp() * 1_000_000_000)
            elif isinstance(vu, (int, float)):
                valid_until_ns = int(vu)
        eff_now_ns = (
            int(now_ts_ns)
            if now_ts_ns is not None and int(now_ts_ns) > 0
            else max(self._last_exec_bar_ts_ns, self._last_bar_ts_ns)
        )

        for inst_key, entry_spec in list(self._active_entry_orders_by_inst.items()):
            if entry_spec.get("canceling"):
                continue
            order_obj = entry_spec.get("order")
            cid = str(entry_spec.get("cid", "") or "")
            if self._is_trader_registered() and cid:
                try:
                    cached = self.cache.order(
                        getattr(order_obj, "client_order_id", cid)
                    )
                    if cached is not None:
                        order_obj = cached
                except (AttributeError, KeyError, RuntimeError) as exc:
                    logger.debug("Entry order cache lookup skipped (%s): %s", cid, exc)
            if order_obj is None:
                self._active_entry_orders_by_inst.pop(inst_key, None)
                continue
            status_str = self._normalized_order_status(order_obj)
            if status_str in ("DENIED", "REJECTED", "CANCELED", "EXPIRED", "FILLED"):
                self._active_entry_orders_by_inst.pop(inst_key, None)
                continue

            raw_leaves = getattr(order_obj, "leaves_qty", None)
            total_qty_dec = _to_decimal(getattr(order_obj, "quantity", 0), "0")
            filled_qty_dec = _to_decimal(getattr(order_obj, "filled_qty", 0), "0")
            if raw_leaves is not None:
                leaves_qty_dec = _to_decimal(
                    raw_leaves.as_decimal()
                    if hasattr(raw_leaves, "as_decimal")
                    else raw_leaves,
                    "0",
                )
            elif total_qty_dec > Decimal(0):
                leaves_qty_dec = max(Decimal(0), total_qty_dec - filled_qty_dec)
            else:
                leaves_qty_dec = Decimal(0)

            if leaves_qty_dec <= Decimal(0) and (
                raw_leaves is not None
                or total_qty_dec > Decimal(0)
                or filled_qty_dec > Decimal(0)
            ):
                self._active_entry_orders_by_inst.pop(inst_key, None)
                continue

            expired_by_valid_until = (
                valid_until_ns is not None
                and valid_until_ns > 0
                and eff_now_ns > valid_until_ns
            )
            if not expired_by_valid_until:
                continue

            target_inst = entry_spec.get("instrument_id") or self._archetype_config.instrument_id
            self._cancel_open_entry_orders_for_symbol(target_inst)

    def _open_position_signed_qty(
        self, instrument_id: InstrumentId | None = None
    ) -> Decimal:
        target_inst = instrument_id or self._archetype_config.instrument_id
        inst_key = str(target_inst)
        if not self._is_owner_thread():
            return self._tracked_signed_qty_by_inst.get(inst_key, Decimal(0))
        total = Decimal(0)
        try:
            positions = list(self.cache.positions_open(instrument_id=target_inst) or [])
        except Exception:
            positions = []
        if positions:
            for pos in positions:
                qty = _to_decimal(getattr(pos, "quantity", 0))
                side_str = str(getattr(pos, "side", "LONG")).upper()
                if "SHORT" in side_str:
                    total -= qty
                elif "LONG" in side_str:
                    total += qty
            if total == Decimal(0):
                self._tracked_signed_qty_by_inst.pop(inst_key, None)
            else:
                self._tracked_signed_qty_by_inst[inst_key] = total
            return total
        try:
            all_positions = list(self.cache.positions(instrument_id=target_inst) or [])
        except Exception:
            all_positions = []
        if all_positions:
            self._tracked_signed_qty_by_inst.pop(inst_key, None)
            return Decimal(0)
        return self._tracked_signed_qty_by_inst.get(inst_key, Decimal(0))

    def _has_inflight_or_open_entry_order(
        self, instrument_id: InstrumentId | None = None
    ) -> bool:
        target_inst = instrument_id or self._archetype_config.instrument_id
        inst_key = str(target_inst)
        for item in self._delayed_order_queue:
            if item.get("action") == "entry":
                queued_inst = (
                    item.get("kwargs", {}).get("instrument_id")
                    or self._archetype_config.instrument_id
                )
                if str(queued_inst) == inst_key:
                    return True
        tracked_entry = self._active_entry_orders_by_inst.get(inst_key)
        if tracked_entry is not None:
            order_obj = tracked_entry.get("order")
            status_str = (
                self._normalized_order_status(order_obj)
                if order_obj is not None
                else ""
            )
            if status_str not in ("DENIED", "REJECTED", "CANCELED", "EXPIRED", "FILLED"):
                return True
            self._active_entry_orders_by_inst.pop(inst_key, None)
        if not self._is_owner_thread():
            return False
        try:
            open_orders = self.cache.orders_open(instrument_id=target_inst)
            inflight_orders = self.cache.orders_inflight(instrument_id=target_inst)
        except Exception:
            open_orders = []
            inflight_orders = []
        for order in list(open_orders or []) + list(inflight_orders or []):
            cid = str(getattr(order, "client_order_id", "") or "")
            if cid in self._canceled_order_ids_audit or self._is_order_denied_or_rejected(cid):
                continue
            if not bool(getattr(order, "is_reduce_only", False)):
                return True
        return False

    def _format_quantity(
        self, raw_qty: Decimal | float, instrument_id: InstrumentId | None = None
    ) -> Quantity:
        target_inst = instrument_id or self._archetype_config.instrument_id
        dec_qty = _to_decimal(raw_qty, "1")
        if self._is_owner_thread():
            try:
                inst = self.cache.instrument(target_inst)
                if inst is not None:
                    prec = int(getattr(inst, "size_precision", 0) or 0)
                    if prec <= 0:
                        return Quantity.from_int(max(1, int(round(float(dec_qty)))))
                    return Quantity(float(dec_qty), prec)
            except (AttributeError, KeyError, RuntimeError, TypeError, ValueError) as exc:
                logger.debug("Instrument quantity precision lookup skipped (%s): %s", target_inst, exc)
        if dec_qty == dec_qty.to_integral_value():
            return Quantity.from_int(max(1, int(dec_qty)))
        return Quantity.from_str(str(dec_qty))

    def _format_order_qty(
        self, raw_qty: Decimal | float, instrument_id: InstrumentId | None = None
    ) -> str:
        qty_obj = self._format_quantity(raw_qty, instrument_id)
        return str(qty_obj)

    def _current_position_qty(
        self, instrument_id: InstrumentId | None = None
    ) -> float:
        target_inst = instrument_id or self._archetype_config.instrument_id
        signed_qty = abs(self._open_position_signed_qty(target_inst))
        if signed_qty > Decimal(0):
            return float(signed_qty)
        if (
            instrument_id is None
            or str(instrument_id) == str(self._archetype_config.instrument_id)
        ) and self._entry_filled_qty > 0.0:
            return float(self._entry_filled_qty)
        return 0.0

    def _sync_plan_gate_stop_price(
        self,
        stop_price: float,
        instrument_id: InstrumentId | None = None,
        covered_qty: Decimal | float | None = None,
    ) -> None:
        if stop_price <= 0.0:
            return
        target_inst = instrument_id or self._archetype_config.instrument_id
        sym = self._symbol_from_instrument_id(target_inst)
        actor = self._resolve_telemetry_actor()
        if actor is not None and hasattr(actor, "oco_monitor"):
            try:
                if hasattr(actor.oco_monitor, "update_stop_price"):
                    actor.oco_monitor.update_stop_price(
                        symbol=sym, stop_price=Decimal(f"{float(stop_price):.4f}")
                    )
                elif hasattr(actor.oco_monitor, "on_stop_leg_replaced"):
                    cid_str = str(getattr(self._protective_stop_order_id, "value", self._protective_stop_order_id) or "")
                    qty_dec = (
                        _to_decimal(covered_qty, "0")
                        if covered_qty is not None
                        else Decimal(f"{max(0.0, float(self._protective_stop_qty)):.6f}")
                    )
                    if cid_str and qty_dec > Decimal(0):
                        actor.oco_monitor.on_stop_leg_replaced(
                            symbol=sym,
                            old_broker_order_id=cid_str,
                            new_broker_order_id=cid_str,
                            new_covered_qty=qty_dec,
                            stop_price=Decimal(f"{float(stop_price):.4f}"),
                        )
            except Exception as exc:
                logger.debug("OCO stop price sync failed for %s: %s", sym, exc)

    def _format_price(
        self, raw_price: Decimal | float, instrument_id: InstrumentId | None = None
    ) -> Price:
        target_inst = instrument_id or self._archetype_config.instrument_id
        val = float(raw_price)
        val_dec = Decimal(f"{max(0.0, val):.6f}")
        if self._is_owner_thread():
            try:
                inst = self.cache.instrument(target_inst)
                if inst is not None:
                    prec = int(getattr(inst, "price_precision", 2) or 2)
                    px_inc = getattr(inst, "price_increment", None)
                    tick_dec = (
                        Decimal(str(px_inc.as_decimal()))
                        if px_inc is not None and hasattr(px_inc, "as_decimal")
                        else (_to_decimal(px_inc, "0") if px_inc is not None else None)
                    )
                    if tick_dec is not None and tick_dec > Decimal(0):
                        q_dec = quantize_price_rule_612(val_dec, tick_size=tick_dec)
                        return Price.from_str(f"{q_dec:.{prec}f}")
                    return Price(round(val, prec), prec)
            except (AttributeError, KeyError, RuntimeError, TypeError, ValueError) as exc:
                logger.debug("Instrument price precision lookup skipped (%s): %s", target_inst, exc)
        q_dec = quantize_price_rule_612(val_dec)
        prec = 4 if q_dec < Decimal("1.00") else 2
        return Price.from_str(f"{q_dec:.{prec}f}")

    @staticmethod
    def _normalized_order_status(order: Any) -> str:
        status_str = str(getattr(order, "status", "") or "").upper()
        if "." in status_str:
            status_str = status_str.rsplit(".", 1)[-1]
        return status_str

    def _lookup_order_in_cache(self, cid_or_order: Any) -> Any | None:
        if cid_or_order is None or not self._is_trader_registered():
            return None
        cid_str = str(getattr(cid_or_order, "client_order_id", cid_or_order) or "")
        if not cid_str:
            return None
        try:
            cache_obj = self.cache
        except RuntimeError:
            cache_obj = None
        if cache_obj is not None and hasattr(cache_obj, "order"):
            for key in (
                getattr(cid_or_order, "client_order_id", None),
                ClientOrderId(cid_str),
                cid_str,
            ):
                if key is None:
                    continue
                try:
                    found = cache_obj.order(key)
                    if found is not None:
                        return found
                except Exception:
                    continue
        return None

    def _is_stop_order_unconfirmed_submitted(self, order: Any) -> bool:
        if order is None:
            return False
        cid = str(getattr(order, "client_order_id", "") or "")
        status_str = self._normalized_order_status(order)
        venue_id = getattr(order, "venue_order_id", None) or self._venue_order_id_by_cid.get(cid)
        if status_str in ("PENDING_CANCEL", "PENDING_UPDATE"):
            return True
        if status_str == "SUBMITTED":
            return True
        if (
            status_str == "INITIALIZED"
            and venue_id is None
            and cid not in self._accepted_order_ids
        ):
            if self._is_trader_registered():
                return True
            if (
                cid in self._unconfirmed_stop_cids
                and self._stop_submitted_bar_seq_by_cid.get(cid) == self._post_warmup_bar_seq
            ):
                return True
        return False

    def modify_order(
        self,
        order_or_client_order_id: Any,
        quantity: Quantity | None = None,
        price: Price | None = None,
        trigger_price: Price | None = None,
        client_id: Any | None = None,
        params: Dict[str, Any] | None = None,
    ) -> bool:
        cid_str = str(
            getattr(
                order_or_client_order_id,
                "client_order_id",
                order_or_client_order_id,
            )
            or ""
        )
        self._modified_orders_audit.append(
            {
                "order": order_or_client_order_id,
                "client_order_id": cid_str,
                "quantity": quantity,
                "price": price,
                "trigger_price": trigger_price,
                "params": params,
            }
        )
        if not self._is_owner_thread() or not self._is_trader_registered():
            return False
        cid_obj = (
            order_or_client_order_id.client_order_id
            if hasattr(order_or_client_order_id, "client_order_id")
            and isinstance(
                getattr(order_or_client_order_id, "client_order_id", None),
                ClientOrderId,
            )
            else ClientOrderId(cid_str)
        )
        try:
            super().modify_order(
                cid_obj,
                quantity=quantity,
                price=price,
                trigger_price=trigger_price,
                client_id=client_id,
                params=params,
            )
            return True
        except TypeError:
            try:
                super().modify_order(
                    order_or_client_order_id,
                    quantity=quantity,
                    price=price,
                    trigger_price=trigger_price,
                )
                return True
            except Exception as exc:
                logger.warning("modify_order fallback failed for %s: %s", cid_str, exc)
                return False
        except Exception as exc:
            logger.warning("modify_order failed for %s: %s", cid_str, exc)
            return False

    def _apply_atomic_protective_stop_modify(
        self,
        existing_stop: Any,
        *,
        target_qty: Decimal | float,
        target_stop_px: float,
        instrument_id: InstrumentId | None = None,
    ) -> str:
        target_inst = instrument_id or self._archetype_config.instrument_id
        existing_cid = str(
            getattr(
                existing_stop,
                "client_order_id",
                self._protective_stop_order_id or "",
            )
            or ""
        )
        qty_str = self._format_order_qty(target_qty, target_inst)
        qty_obj = Quantity.from_str(qty_str)
        tick_dec = self._resolve_tick_size(target_inst)
        tick_f = float(tick_dec)
        q_stop_dec = quantize_price_rule_612(
            Decimal(f"{max(0.0, float(target_stop_px)):.6f}"),
            side=self._archetype_config.plan_side,
            tick_size=tick_dec,
        )
        rounded_stop_px = float(q_stop_dec)
        trig_obj = self._format_price(rounded_stop_px, target_inst)
        qty_dec = _to_decimal(qty_str, "0")
        if (
            existing_cid
            and self._pending_stop_modify_tracker.pending_for_order(existing_cid) is None
            and existing_cid in self._stop_price_by_cid
            and abs(rounded_stop_px - float(self._stop_price_by_cid[existing_cid])) < (tick_f * 0.5)
            and abs(float(qty_dec) - float(self._stop_qty_by_cid.get(existing_cid, Decimal(0)))) <= 1e-6
        ):
            self._protective_stop_qty = float(target_qty)
            self._stop_price = rounded_stop_px
            sym = self._symbol_from_instrument_id(target_inst)
            self._notify_stop_leg_replaced(
                sym,
                "",
                existing_cid,
                new_covered_qty=qty_dec,
                stop_price=rounded_stop_px,
                status="ACTIVE",
            )
            return existing_cid
        mod_result = self.modify_order(
            existing_stop,
            quantity=qty_obj,
            trigger_price=trig_obj,
        )
        if mod_result is False:
            pos_qty = self._current_position_qty(target_inst)
            if pos_qty > 0.0:
                self._fail_closed_unprotected_position(
                    target_inst=target_inst,
                    cid=existing_cid or None,
                    reason=f"ATOMIC_STOP_MODIFY_FAILED:{existing_cid}",
                    pos_qty=Decimal(f"{pos_qty:.6f}"),
                    reference_price=rounded_stop_px,
                )
            return ""
        if existing_cid:
            self._register_pending_stop_modify(existing_stop, existing_cid, target_inst, qty_dec, rounded_stop_px)
        return existing_cid

    def _is_protective_stop_order(
        self, order: Any, active_set: set[str] | None = None
    ) -> bool:
        cid = str(getattr(order, "client_order_id", "") or "")
        if active_set and cid in active_set:
            return True
        if cid.startswith("prot_"):
            return True
        if self._protective_stop_order_id is not None and cid == str(
            getattr(self._protective_stop_order_id, "value", self._protective_stop_order_id)
        ):
            return True
        tags_raw = getattr(order, "tags", None) or []
        tags_upper = {str(t).strip().upper() for t in tags_raw}
        if "PROTECTIVE_STOP" in tags_upper or "STOP_LOSS" in tags_upper:
            return True
        exec_params = getattr(order, "exec_algorithm_params", None) or {}
        intent = str(exec_params.get("intent", "") or "").strip().upper()
        if intent in ("STOP", "STOP_LOSS", "PROTECTIVE_STOP", "OCO_STOP"):
            return True
        order_type_str = str(getattr(order, "order_type", "") or "").upper()
        if "STOP" in order_type_str:
            if bool(getattr(order, "is_reduce_only", False)):
                return True
            order_side_str = str(
                getattr(order, "side", getattr(order, "order_side", "")) or ""
            ).upper()
            order_inst = (
                getattr(order, "instrument_id", None)
                or self._archetype_config.instrument_id
            )
            pos_signed = self._open_position_signed_qty(order_inst)
            if pos_signed > Decimal(0) and "SELL" in order_side_str:
                return True
            if pos_signed < Decimal(0) and "BUY" in order_side_str:
                return True
            plan_side = getattr(self._archetype_config, "plan_side", PlanSide.LONG)
            if plan_side == PlanSide.LONG and "SELL" in order_side_str:
                return True
            if plan_side == PlanSide.SHORT and "BUY" in order_side_str:
                return True
        return False

    def _get_open_protective_stop_orders(
        self, instrument_id: InstrumentId | None = None
    ) -> List[Any]:
        target_inst = instrument_id or self._archetype_config.instrument_id
        inst_key = str(target_inst)
        active_cids = list(self._active_protective_stops_by_inst.get(inst_key, []))
        if (
            instrument_id is None
            or str(instrument_id) == str(self._archetype_config.instrument_id)
        ) and self._protective_stop_order_id is not None:
            primary_stop_cid = str(
                getattr(
                    self._protective_stop_order_id,
                    "value",
                    self._protective_stop_order_id,
                )
                or ""
            )
            if primary_stop_cid and primary_stop_cid not in active_cids:
                active_cids.append(primary_stop_cid)
        active_set = set(active_cids)
        open_orders: List[Any] = []
        inflight_orders: List[Any] = []
        if self._is_owner_thread():
            try:
                open_orders = list(self.cache.orders_open(instrument_id=target_inst) or [])
            except Exception:
                open_orders = []
            try:
                inflight_orders = list(
                    self.cache.orders_inflight(instrument_id=target_inst) or []
                )
            except Exception:
                inflight_orders = []

        seen_cids: set[str] = set()
        result: List[Any] = []
        for order in open_orders + inflight_orders:
            cid = str(getattr(order, "client_order_id", "") or "")
            if not cid or cid in seen_cids or cid in self._canceled_order_ids_audit:
                continue
            status_str = self._normalized_order_status(order)
            if status_str in ("DENIED", "REJECTED", "CANCELED", "EXPIRED", "FILLED"):
                continue
            if self._is_protective_stop_order(order, active_set):
                seen_cids.add(cid)
                result.append(order)
                self._stop_orders_by_cid[cid] = order
                tracked_list = self._active_protective_stops_by_inst.setdefault(
                    inst_key, []
                )
                if cid not in tracked_list:
                    tracked_list.append(cid)
                raw_trig = getattr(order, "trigger_price", None)
                trig_px = self._extract_price_float(raw_trig)
                if trig_px > 0.0:
                    self._stop_price_by_cid[cid] = trig_px
                    if self._stop_price is None or self._stop_price <= 0.0:
                        self._stop_price = trig_px
                    plan_side = getattr(self._archetype_config, "plan_side", PlanSide.LONG)
                    if self._trailing_stop_price is not None and self._trailing_stop_price > 0.0:
                        if (plan_side == PlanSide.LONG and trig_px > self._trailing_stop_price) or (plan_side == PlanSide.SHORT and trig_px < self._trailing_stop_price):
                            self._trailing_stop_price = trig_px
                            self._stop_price = trig_px
                    else:
                        self._trailing_stop_price = trig_px
                raw_leaves = getattr(order, "leaves_qty", None) or getattr(order, "quantity", None)
                if raw_leaves is not None and cid not in self._stop_qty_by_cid:
                    qty_dec = _to_decimal(
                        raw_leaves.as_decimal()
                        if hasattr(raw_leaves, "as_decimal")
                        else raw_leaves,
                        "0",
                    )
                    if qty_dec > Decimal(0):
                        self._stop_qty_by_cid[cid] = qty_dec
                        if self._protective_stop_qty <= 0.0:
                            self._protective_stop_qty = float(qty_dec)
                if self._protective_stop_order_id is None:
                    self._protective_stop_order_id = getattr(
                        order, "client_order_id", ClientOrderId(cid)
                    )

        for cid in active_cids:
            if cid in seen_cids or cid in self._canceled_order_ids_audit:
                continue
            cached_order = self._lookup_order_in_cache(
                self._stop_orders_by_cid.get(cid) or cid
            )
            order_obj = cached_order if cached_order is not None else self._stop_orders_by_cid.get(cid)
            if order_obj is None:
                continue
            status_str = self._normalized_order_status(order_obj)
            if status_str in ("DENIED", "REJECTED", "CANCELED", "EXPIRED", "FILLED"):
                continue
            if cached_order is not None and (open_orders or inflight_orders):
                # Already checked live open/inflight sets above
                continue
            seen_cids.add(cid)
            result.append(order_obj)

        return result

    def _invalidate_oco_emergency(
        self, *, sym: str, cid: str, reason: str, alert_event_type: str,
    ) -> None:
        actor = self._resolve_telemetry_actor()
        if actor is not None and hasattr(actor, "oco_monitor"):
            try:
                actor.oco_monitor.invalidate_protective_order(symbol=sym, broker_order_id=cid, reason=reason)
            except Exception as exc:
                logger.error("Emergency OCO invalidation failed for %s (%s): %s", sym, cid, exc)
                self._latch_strategy_entry_freeze(
                    symbol=sym, reason=f"EMERGENCY_OCO_INVALIDATE_FAILED:{sym}:{cid}:{exc}", alert_event_type=alert_event_type,
                )

    def _on_cancel_failure_freeze(self, ctx: CancelFailureContext) -> None:
        self._latch_strategy_entry_freeze(
            symbol=ctx.symbol,
            reason=f"CANCEL_ORDER_FAILED:{ctx.symbol}:{ctx.client_order_id}:{ctx.reason}",
            alert_event_type="CANCEL_ORDER_FAILURE",
        )

    def _cancel_single_order_safely(self, order_or_cid: Any) -> None:
        cid_str = str(getattr(order_or_cid, "client_order_id", order_or_cid) or "")
        if not self._is_owner_thread():
            self._cancel_tracker.request_cancel(cid_str, context=CancelThreadContext.OFF_THREAD)
            self._pending_cross_thread_cancels.append(order_or_cid)
            return
        if self._in_submit_order_call and self._is_trader_registered():
            self._cancel_tracker.request_cancel(cid_str, context=CancelThreadContext.OWNER_IN_SUBMIT)
            self._pending_reentrant_cancels.append(order_or_cid)
            return
        outcome = self._cancel_tracker.request_cancel(cid_str, context=CancelThreadContext.OWNER_READY)
        if outcome in (CancelDispatchOutcome.ALREADY_TERMINAL, CancelDispatchOutcome.FAILED_FROZEN):
            return
        tracked_ord = self._submitted_orders_by_cid.get(cid_str) or self._stop_orders_by_cid.get(cid_str)
        if self._is_trader_registered() and cid_str:
            try:
                cached_ord = self.cache.order(ClientOrderId(cid_str))
                if cached_ord is not None and self._normalized_order_status(cached_ord) == "INITIALIZED" and (
                    cid_str in self._stop_orders_by_cid or (tracked_ord is not None and self._normalized_order_status(tracked_ord) != "INITIALIZED")
                ):
                    return
            except (AttributeError, KeyError, RuntimeError) as exc:
                logger.debug("Cancel order cache pre-check skipped (%s): %s", cid_str, exc)
        prev_in_cancel = self._in_cancel_order_call
        self._in_cancel_order_call = True
        cid_val = getattr(order_or_cid, "client_order_id", order_or_cid)
        order_arg = cid_val if isinstance(cid_val, ClientOrderId) else (ClientOrderId(cid_str) if cid_str else order_or_cid)
        reentrant_borrowed = False
        try:
            self.cancel_order(order_arg)
        except RuntimeError as exc:
            if "already borrowed" in str(exc).lower():
                reentrant_borrowed = True
            else:
                self._cancel_tracker.record_failure(symbol=self._symbol_from_instrument_id(), client_order_id=cid_str, reason=str(exc))
                raise
        except Exception as exc:
            self._cancel_tracker.record_failure(symbol=self._symbol_from_instrument_id(), client_order_id=cid_str, reason=str(exc))
            raise
        finally:
            self._in_cancel_order_call = prev_in_cancel
            if reentrant_borrowed:
                self._pending_reentrant_cancels.append(order_or_cid)
            elif not self._in_cancel_order_call:
                if cid_str and self._is_trader_registered() and self.cache is not None:
                    cached = self.cache.order(ClientOrderId(cid_str))
                    if cached is not None and self._normalized_order_status(cached) == "CANCELED":
                        self.on_order_canceled(cached)
                if self._pending_reentrant_orders:
                    pending = list(self._pending_reentrant_orders)
                    self._pending_reentrant_orders.clear()
                    for queued_order in pending:
                        self._submit_order_safely(queued_order)

    def _remove_tracked_stop_cid(
        self, cid: str, instrument_id: InstrumentId | None = None
    ) -> None:
        self._stop_orders_by_cid.pop(cid, None)
        self._stop_qty_by_cid.pop(cid, None)
        self._stop_price_by_cid.pop(cid, None)
        self._unconfirmed_stop_cids.discard(cid)
        self._stop_submitted_bar_seq_by_cid.pop(cid, None)
        if self._protective_stop_order_id is not None and cid == str(
            getattr(self._protective_stop_order_id, "value", self._protective_stop_order_id)
        ):
            self._protective_stop_order_id = None
            self._protective_stop_qty = 0.0
        affected_primary = False
        primary_inst = self._archetype_config.instrument_id
        primary_key = str(primary_inst)
        if instrument_id is not None:
            inst_key = str(instrument_id)
            cids = self._active_protective_stops_by_inst.get(inst_key)
            if cids and cid in cids:
                cids.remove(cid)
            if inst_key == primary_key:
                affected_primary = True
        else:
            for inst_key, cids in list(self._active_protective_stops_by_inst.items()):
                if cid in cids:
                    cids.remove(cid)
                    if inst_key == primary_key:
                        affected_primary = True
        if (
            affected_primary
            and not self._active_protective_stops_by_inst.get(primary_key)
            and self._open_position_signed_qty(primary_inst) == Decimal(0)
        ):
            self._stop_price = None
            self._trailing_stop_price = None

    def _build_protective_stop_order(
        self,
        *,
        instrument_id: InstrumentId,
        entry_side: OrderSide,
        quantity: Quantity,
        stop_loss_price: float,
        parent_entry_cid: str,
    ) -> Any | None:
        if stop_loss_price <= 0.0:
            return None
        stop_side = OrderSide.SELL if entry_side == OrderSide.BUY else OrderSide.BUY
        trigger_px = self._format_price(stop_loss_price, instrument_id)
        stop_params = {
            "intent": "STOP_LOSS",
            "reduce_only": "true",
            "reference_price": f"{stop_loss_price:.6f}",
            "stop_loss_price": f"{stop_loss_price:.6f}",
            "parent_entry_order_id": parent_entry_cid,
            "archetype_id": self._archetype_config.ARCHETYPE_ID.value,
        }
        active_item_id: str | None = getattr(self._archetype_config, "_plan_item_id", None)
        active_plan_id: str | None = getattr(self._archetype_config, "_plan_id", None)
        gov_plan_id, gov_item_id = self._governance.lookup_plan_ids(
            self._symbol_from_instrument_id(instrument_id)
        )
        if gov_item_id:
            active_item_id = gov_item_id
        if gov_plan_id:
            active_plan_id = gov_plan_id
        if active_item_id:
            stop_params["item_id"] = str(active_item_id)
        if active_plan_id:
            stop_params["plan_id"] = str(active_plan_id)
        return self._get_order_factory().stop_market(
            instrument_id=instrument_id,
            order_side=stop_side,
            quantity=quantity,
            trigger_price=trigger_px,
            time_in_force=TimeInForce.GTC,
            reduce_only=True,
            exec_algorithm_id=None,
            exec_algorithm_params=stop_params,
            tags=["PROTECTIVE_STOP", "STOP_LOSS"],
        )

    def _register_and_submit_protective_stop_order(
        self,
        stop_order: Any,
        instrument_id: InstrumentId,
        quantity: Quantity,
        stop_loss_price: float | None = None,
    ) -> str:
        stop_cid = str(stop_order.client_order_id)
        stop_side = stop_order.side
        qty_dec = (
            Decimal(str(quantity.as_decimal()))
            if hasattr(quantity, "as_decimal")
            else _to_decimal(quantity, "0")
        )
        trig_px = getattr(stop_order, "trigger_price", None)
        resolved_stop_px = (
            float(stop_loss_price)
            if stop_loss_price is not None and float(stop_loss_price) > 0.0
            else (
                float(trig_px.as_double())
                if trig_px is not None and hasattr(trig_px, "as_double")
                else float(_to_decimal(trig_px, "0"))
            )
        )
        self._submitted_order_ids.append(stop_cid)
        self._protective_stop_order_ids.append(stop_cid)
        self._stop_orders_by_cid[stop_cid] = stop_order
        self._stop_qty_by_cid[stop_cid] = qty_dec
        if resolved_stop_px > 0.0:
            self._stop_price_by_cid[stop_cid] = resolved_stop_px
            self._stop_price = resolved_stop_px
        self._protective_stop_order_id = getattr(
            stop_order, "client_order_id", ClientOrderId(stop_cid)
        )
        self._protective_stop_qty = float(qty_dec)
        self._unconfirmed_stop_cids.add(stop_cid)
        self._stop_submitted_bar_seq_by_cid[stop_cid] = self._post_warmup_bar_seq
        inst_key = str(instrument_id)
        self._order_side_by_cid[stop_cid] = (inst_key, stop_side)
        active_list = self._active_protective_stops_by_inst.setdefault(inst_key, [])
        if stop_cid not in active_list:
            active_list.append(stop_cid)
        tca_reg = self._resolve_tca_registry()
        if tca_reg is not None:
            try:
                now_ns = self._capture_clock_ns()
                stop_dec = Decimal(f"{resolved_stop_px:.6f}") if resolved_stop_px > 0.0 else None
                stop_exec_params = getattr(stop_order, "exec_algorithm_params", None)
                stop_plan_id: str | None = (
                    str(stop_exec_params.get("plan_id") or "").strip() or None
                    if isinstance(stop_exec_params, Mapping)
                    else None
                )
                stop_item_id: str | None = (
                    str(
                        stop_exec_params.get("plan_item_id")
                        or stop_exec_params.get("item_id")
                        or ""
                    ).strip()
                    or None
                    if isinstance(stop_exec_params, Mapping)
                    else None
                )
                if not stop_plan_id or not stop_item_id:
                    actor = self._resolve_telemetry_actor()
                    backend = (
                        getattr(actor, "_plan_gate_backend", None)
                        if actor is not None
                        else None
                    )
                    if backend is not None and hasattr(backend, "get_plan_item"):
                        active_item = backend.get_plan_item(
                            self._symbol_from_instrument_id(instrument_id)
                        )
                        if active_item is not None:
                            if not stop_plan_id and getattr(active_item, "plan_id", None):
                                stop_plan_id = str(active_item.plan_id)
                            if not stop_item_id and getattr(active_item, "item_id", None):
                                stop_item_id = str(active_item.item_id)
                if not stop_plan_id:
                    stop_plan_id = (
                        str(getattr(self._archetype_config, "_plan_id", "") or "").strip()
                        or None
                    )
                if not stop_item_id:
                    stop_item_id = (
                        str(getattr(self._archetype_config, "_plan_item_id", "") or "").strip()
                        or None
                    )
                # Do NOT record entry-time quote as arrival_mid on a deferred STOP_MARKET protective order;
                # trigger fill TCA anchors against stop_trigger_price when triggered days later.
                tca_reg.record_decision(
                    stop_cid,
                    DecisionTcaContext(
                        signal_ts_ns=now_ns if now_ns > 0 else None,
                        intent="PROTECTIVE_STOP",
                        plan_id=stop_plan_id,
                        plan_item_id=stop_item_id,
                        archetype_id=self._archetype_config.ARCHETYPE_ID.value,
                        parent_original_qty=qty_dec,
                        stop_trigger_price=stop_dec,
                        order_type="STOP_MARKET",
                    ),
                )
                tca_reg.record_arrival(
                    stop_cid,
                    ArrivalTcaContext(
                        order_type="STOP_MARKET",
                        effective_liquidity_role="EFFECTIVE_TAKER",
                    ),
                )
            except Exception as exc:
                logger.warning(
                    "Best-effort protective stop TCA recording failed for %s (%s): %s",
                    instrument_id,
                    stop_cid,
                    exc,
                )
        self._submit_order_safely(stop_order)
        cached_stop = self._lookup_order_in_cache(stop_order) or stop_order
        post_status = self._normalized_order_status(cached_stop)
        active_for_inst = self._active_protective_stops_by_inst.get(inst_key, [])
        if (
            post_status in ("DENIED", "REJECTED", "CANCELED", "EXPIRED")
            or stop_cid in self._denied_order_ids
            or stop_cid in self._rejected_order_ids
            or stop_cid not in active_for_inst
        ):
            self._remove_tracked_stop_cid(stop_cid, instrument_id)
            return None
        if resolved_stop_px > 0.0:
            self._sync_plan_gate_stop_price(
                resolved_stop_px,
                instrument_id=instrument_id,
                covered_qty=qty_dec,
            )
        return stop_cid

    def _create_and_submit_protective_stop(
        self,
        *,
        instrument_id: InstrumentId,
        entry_side: OrderSide,
        quantity: Quantity,
        stop_loss_price: float,
        parent_entry_cid: str,
    ) -> str | None:
        stop_order = self._build_protective_stop_order(
            instrument_id=instrument_id,
            entry_side=entry_side,
            quantity=quantity,
            stop_loss_price=stop_loss_price,
            parent_entry_cid=parent_entry_cid,
        )
        if stop_order is None:
            return None
        return self._register_and_submit_protective_stop_order(
            stop_order,
            instrument_id,
            quantity,
            stop_loss_price=stop_loss_price,
        )

    def _is_order_open_in_cache(self, cid: str, order: Any = None) -> bool:
        cached = (
            self._lookup_order_in_cache(order)
            if order is not None and not isinstance(order, ClientOrderId)
            else None
        ) or (self._lookup_order_in_cache(cid) if cid else None)
        if cached is None:
            return False
        return not bool(getattr(cached, "is_closed", True))

    def _collect_still_open_stop_cids(
        self,
        inst_key: str,
        old_cids_for_replace: Sequence[str],
        old_stop_by_cid: Mapping[str, Any],
    ) -> List[str]:
        existing_group = self._deferred_protective_stop_groups.get(inst_key)
        pending_group_cids = (
            [
                str(pcid)
                for pcid in existing_group.get("pending_cids", set())
                if pcid and self._is_order_open_in_cache(str(pcid))
            ]
            if existing_group
            else []
        )
        new_open_cids = [
            old_cid
            for old_cid in old_cids_for_replace
            if self._is_order_open_in_cache(old_cid, old_stop_by_cid.get(old_cid))
        ]
        return list(dict.fromkeys(pending_group_cids + new_open_cids))

    def _register_deferred_protective_stop_group(
        self,
        *,
        target_inst: InstrumentId,
        still_open_cids: Sequence[str],
        target_qty: Decimal,
        target_stop_px: float,
        planned_new_cid: str,
        parent_entry_cid: str,
    ) -> str:
        inst_key = str(target_inst)
        sym = self._symbol_from_instrument_id(target_inst)
        anchor_cid = str(still_open_cids[-1])
        first_cid = str(still_open_cids[0])
        if planned_new_cid:
            self._notify_stop_leg_replaced(
                sym,
                planned_new_cid,
                f"deferred-replace-{first_cid}",
                new_covered_qty=target_qty,
                stop_price=float(target_stop_px),
                status="REPLACING",
            )
        prior_group = self._deferred_protective_stop_groups.pop(inst_key, None)
        if prior_group is not None:
            for stale_cid in prior_group.get("pending_cids", set()):
                self._deferred_protective_stop_by_cid.pop(stale_cid, None)
        group_meta: Dict[str, Any] = {
            "instrument_id": target_inst,
            "target_qty": float(target_qty),
            "target_stop_px": float(target_stop_px),
            "pending_cids": {str(c) for c in still_open_cids if str(c)},
            "parent_entry_cid": parent_entry_cid,
            "anchor_cid": anchor_cid,
        }
        self._deferred_protective_stop_groups[inst_key] = group_meta
        self._deferred_protective_stop_submission = (
            float(target_qty),
            float(target_stop_px),
        )
        for o_cid in group_meta["pending_cids"]:
            self._deferred_protective_stop_by_cid[o_cid] = group_meta
        self._stop_price = float(target_stop_px)
        self._protective_stop_qty = float(target_qty)
        self._active_protective_stops_by_inst[inst_key] = []
        return anchor_cid

    def _consume_deferred_protective_stop_event(
        self,
        *,
        cid: str,
        deferred_meta: Dict[str, Any] | None,
        deferred_tuple: Tuple[float, float] | None,
    ) -> Tuple[InstrumentId, float, float, str] | None:
        if deferred_meta is not None and isinstance(deferred_meta.get("pending_cids"), set):
            pending_cids: set[str] = deferred_meta["pending_cids"]
            if cid:
                pending_cids.discard(cid)
            if pending_cids:
                return None
            target_inst = deferred_meta["instrument_id"]
            self._deferred_protective_stop_groups.pop(str(target_inst), None)
            if not self._deferred_protective_stop_groups:
                self._deferred_protective_stop_submission = None
            target_qty = float(deferred_meta["target_qty"])
            target_stop_px = float(deferred_meta["target_stop_px"])
            sym = self._symbol_from_instrument_id(target_inst)
            parent_entry_cid = str(
                deferred_meta.get("parent_entry_cid") or f"cancel-replace-{sym}"
            )
            return target_inst, target_qty, target_stop_px, parent_entry_cid
        self._deferred_protective_stop_submission = None
        target_inst = (
            deferred_meta["instrument_id"]
            if deferred_meta is not None
            else self._archetype_config.instrument_id
        )
        if deferred_tuple is not None:
            target_qty, target_stop_px = deferred_tuple
        elif deferred_meta is not None:
            target_qty = float(deferred_meta["target_qty"])
            target_stop_px = float(deferred_meta["target_stop_px"])
        else:
            return None
        sym = self._symbol_from_instrument_id(target_inst)
        return target_inst, target_qty, target_stop_px, f"cancel-replace-{sym}"

    def _check_protective_stop_already_breached(
        self,
        inst_id: InstrumentId,
        stop_px: float,
        *,
        is_long: bool,
        fill_price: float | None = None,
        fill_ts_ns: int | None = None,
    ) -> Tuple[bool, float]:
        """Return `(already_breached, effective_market_px)` without mixing stale quotes/bars into fresh fills."""
        if stop_px <= 0.0 or not math.isfinite(float(stop_px)):
            return False, 0.0
        fill_px = self._extract_price_float(fill_price) if fill_price is not None else 0.0
        eff_fill_ts = int(fill_ts_ns or 0) if fill_ts_ns is not None else 0
        if fill_px > 0.0:
            eff_market_px = fill_px
            # Only tighten against a live venue QuoteTick strictly at/after the fill timestamp
            # (never against a stale prior-session cached quote on a healthy gap-up/down entry).
            if self._is_owner_thread() and self._is_trader_registered():
                try:
                    qt = self.cache.quote(inst_id) if hasattr(self.cache, "quote") else None
                except Exception:
                    qt = None
                if qt is not None:
                    # Prefer venue event timestamp over local ingest ts_init so late-arriving
                    # or reconnect-replayed pre-fill quotes cannot defeat the freshness guard.
                    qt_ts = int(getattr(qt, "ts_event", 0) or 0) or int(
                        getattr(qt, "ts_init", 0) or 0
                    )
                    quote_is_fresh = False
                    if qt_ts > 0:
                        if eff_fill_ts > 0:
                            quote_is_fresh = qt_ts >= eff_fill_ts
                        else:
                            latest_bar_ts = 0
                            if inst_id == self._archetype_config.instrument_id:
                                latest_bar_ts = max(
                                    int(getattr(self, "_last_exec_bar_ts_ns", 0) or 0),
                                    int(getattr(self, "_last_bar_ts_ns", 0) or 0),
                                )
                            bar_types_to_check: List[Any] = []
                            if inst_id == self._archetype_config.instrument_id:
                                for cfg_bt in (
                                    getattr(self._archetype_config, "bar_type", None),
                                    getattr(self._archetype_config, "execution_bar_type", None),
                                ):
                                    if cfg_bt is not None and cfg_bt not in bar_types_to_check:
                                        bar_types_to_check.append(cfg_bt)
                            if hasattr(self.cache, "bar_types"):
                                for agg_src in (
                                    AggregationSource.EXTERNAL,
                                    AggregationSource.INTERNAL,
                                ):
                                    try:
                                        found_bts = self.cache.bar_types(
                                            agg_src,
                                            instrument_id=inst_id,
                                        )
                                        for fbt in found_bts or ():
                                            if fbt not in bar_types_to_check:
                                                bar_types_to_check.append(fbt)
                                    except Exception:
                                        continue
                            if hasattr(self.cache, "bar"):
                                for bt in bar_types_to_check:
                                    try:
                                        lb = self.cache.bar(bt)
                                    except Exception:
                                        lb = None
                                    if lb is not None:
                                        lb_ts = int(getattr(lb, "ts_event", 0) or 0) or int(
                                            getattr(lb, "ts_init", 0) or 0
                                        )
                                        latest_bar_ts = max(latest_bar_ts, lb_ts)
                            # Fail-safe to fill_px when no bar timestamp anchor exists rather than
                            # trusting an unanchored cached quote.
                            quote_is_fresh = latest_bar_ts > 0 and qt_ts >= latest_bar_ts
                    if quote_is_fresh:
                        live_quote_px = self._extract_price_float(
                            getattr(qt, "bid_price" if is_long else "ask_price", None)
                        )
                        if live_quote_px > 0.0:
                            eff_market_px = (
                                min(eff_market_px, live_quote_px)
                                if is_long
                                else max(eff_market_px, live_quote_px)
                            )
        else:
            eff_market_px = self._resolve_latest_market_price(inst_id)
        if eff_market_px <= 0.0:
            return False, 0.0
        fmt_stop_px = float(self._format_price(float(stop_px), inst_id).as_double())
        already_breached = (
            (is_long and fmt_stop_px >= eff_market_px - 1e-9)
            or (not is_long and fmt_stop_px <= eff_market_px + 1e-9)
        )
        return already_breached, eff_market_px

    def _submit_breached_stop_immediate_exit(
        self,
        *,
        inst_id: InstrumentId,
        is_long: bool,
        quantity: Decimal | float,
        reference_price: float,
        reason_tag: str,
    ) -> str | None:
        """Fail-closed immediate exit when protective stop is already in-market; cancels open entries first."""
        sym = self._symbol_from_instrument_id(inst_id)
        logger.warning(
            "Protective stop already breached/in-market for %s (is_long=%s, ref_px=%.4f, qty=%s, reason=%s); "
            "canceling open entries and submitting immediate fail-closed exit instead of rejected STOP_MARKET",
            inst_id,
            is_long,
            float(reference_price),
            quantity,
            reason_tag,
        )
        self._cancel_open_entry_orders_for_symbol(inst_id)
        self._governance.begin_safe_exit(sym)
        exit_side = OrderSide.SELL if is_long else OrderSide.BUY
        exit_cid = self._submit_plan_gated_exit(
            exit_side=exit_side,
            quantity=quantity,
            reference_price=reference_price,
            reason_tag=reason_tag,
            instrument_id=inst_id,
            reason=reason_tag,
            signal_tags=["STOP_LOSS", "PROTECTIVE_STOP"],
        )
        if not exit_cid and not self._safe_exit_machine.is_active_for(inst_id):
            self._governance.end_safe_exit(sym)
            self._fail_closed_unprotected_position(
                target_inst=inst_id,
                cid=None,
                reason=f"{reason_tag}_EXIT_SUPPRESSED",
                pos_qty=_to_decimal(quantity, "0"),
                reference_price=float(reference_price),
            )
            return None
        return exit_cid or reason_tag

    def _submit_deferred_replacement_stop(
        self,
        *,
        target_inst: InstrumentId,
        trigger_cid: str,
        target_stop_px: float,
        parent_entry_cid: str,
        fail_reason_prefix: str,
        fill_price: float | None = None,
        fill_ts_ns: int | None = None,
    ) -> None:
        pos_qty = self._current_position_qty(target_inst)
        if pos_qty <= 0.0 or target_stop_px <= 0.0:
            return
        eff_qty = pos_qty
        signed_pos = self._open_position_signed_qty(target_inst)
        entry_side = self._infer_entry_side_for_position(signed_pos)
        is_long_pos = entry_side == OrderSide.BUY
        breached, eff_market_px = self._check_protective_stop_already_breached(
            target_inst,
            float(target_stop_px),
            is_long=is_long_pos,
            fill_price=fill_price,
            fill_ts_ns=fill_ts_ns,
        )
        if breached:
            self._submit_breached_stop_immediate_exit(
                inst_id=target_inst,
                is_long=is_long_pos,
                quantity=Decimal(f"{eff_qty:.6f}"),
                reference_price=eff_market_px,
                reason_tag="DEFERRED_STOP_BREACHED_IMMEDIATE_EXIT",
            )
            return
        sym = self._symbol_from_instrument_id(target_inst)
        new_stop_cid: str | None = None
        try:
            stop_qty_obj = self._format_quantity(eff_qty, target_inst)
            replacement_stop = self._build_protective_stop_order(
                instrument_id=target_inst,
                entry_side=entry_side,
                quantity=stop_qty_obj,
                stop_loss_price=float(target_stop_px),
                parent_entry_cid=parent_entry_cid,
            )
            if replacement_stop is not None:
                new_stop_cid = self._register_and_submit_protective_stop_order(
                    replacement_stop,
                    target_inst,
                    stop_qty_obj,
                    stop_loss_price=float(target_stop_px),
                )
        except Exception as exc:
            logger.error(
                "Deferred stop replacement submission failed for %s (%s): %s",
                target_inst,
                trigger_cid,
                exc,
            )
            new_stop_cid = None
        if new_stop_cid:
            self._notify_stop_leg_replaced(
                sym,
                trigger_cid or f"deferred-replace-{sym}",
                new_stop_cid,
                new_covered_qty=Decimal(f"{eff_qty:.6f}"),
                stop_price=float(target_stop_px),
            )
            self._active_protective_stops_by_inst[str(target_inst)] = [new_stop_cid]
        else:
            self._active_protective_stops_by_inst[str(target_inst)] = []
            self._fail_closed_unprotected_position(
                target_inst=target_inst,
                cid=trigger_cid or None,
                reason=f"{fail_reason_prefix}:{trigger_cid}",
                pos_qty=Decimal(f"{eff_qty:.6f}"),
                reference_price=float(target_stop_px),
            )

    def _sync_protective_stop_for_entry_fill(
        self,
        *,
        spec: Dict[str, Any],
        new_covered_dec: Decimal,
        fill_price: float | None = None,
        fill_ts_ns: int | None = None,
    ) -> str | None:
        """Synchronizes protective `STOP_MARKET` (`GTC`, `reduce_only=True`) to full open position."""
        inst_id: InstrumentId = spec["instrument_id"]
        inst_key = str(inst_id)
        sym = self._symbol_from_instrument_id(inst_id)
        initial_pos_qty_dec = _to_decimal(spec.get("initial_pos_qty_dec"), "0")
        abs_net_pos_qty = abs(self._open_position_signed_qty(inst_id))
        expected_from_order = initial_pos_qty_dec + max(Decimal(0), new_covered_dec)
        if abs_net_pos_qty <= initial_pos_qty_dec:
            desired_stop_qty = max(abs_net_pos_qty, expected_from_order)
        else:
            desired_stop_qty = max(abs_net_pos_qty, new_covered_dec)
        if desired_stop_qty <= Decimal(0):
            return None

        target_stop_px = float(spec.get("stop_loss_price") or self._stop_price or 0.0)
        if self._trailing_stop_price is not None and self._trailing_stop_price > 0.0:
            if self._archetype_config.plan_side == PlanSide.LONG:
                target_stop_px = max(target_stop_px, float(self._trailing_stop_price))
            else:
                target_stop_px = (
                    min(target_stop_px, float(self._trailing_stop_price))
                    if target_stop_px > 0.0
                    else float(self._trailing_stop_price)
                )

        if target_stop_px > 0.0:
            entry_side = spec.get("entry_side")
            is_long_entry = (
                entry_side == OrderSide.BUY
                if entry_side is not None
                else self._archetype_config.plan_side == PlanSide.LONG
            )
            already_breached, eff_market_px = self._check_protective_stop_already_breached(
                inst_id,
                target_stop_px,
                is_long=is_long_entry,
                fill_price=fill_price,
                fill_ts_ns=fill_ts_ns,
            )
            if already_breached:
                return self._submit_breached_stop_immediate_exit(
                    inst_id=inst_id,
                    is_long=is_long_entry,
                    quantity=desired_stop_qty,
                    reference_price=eff_market_px,
                    reason_tag="FILL_BAR_STOP_BREACHED_IMMEDIATE_EXIT",
                )

        open_stops = self._get_open_protective_stop_orders(inst_id)
        if len(open_stops) == 1:
            existing_stop = open_stops[0]
            existing_cid = str(getattr(existing_stop, "client_order_id", "") or "")
            existing_qty_dec = self._stop_qty_by_cid.get(
                existing_cid,
                _to_decimal(getattr(existing_stop, "quantity", 0), "0"),
            )
            existing_px = self._stop_price_by_cid.get(existing_cid, 0.0)
            if existing_px <= 0.0:
                trig_px = getattr(existing_stop, "trigger_price", None)
                if trig_px is not None:
                    existing_px = (
                        float(trig_px.as_double())
                        if hasattr(trig_px, "as_double")
                        else float(_to_decimal(trig_px, "0"))
                    )
            if existing_qty_dec >= desired_stop_qty and (
                target_stop_px <= 0.0
                or existing_px <= 0.0
                or abs(existing_px - target_stop_px) < 1e-6
            ):
                return existing_cid

            eff_stop_px = target_stop_px if target_stop_px > 0.0 else existing_px
            if self._is_stop_order_unconfirmed_submitted(existing_stop):
                pending_qty = (
                    max(
                        float(desired_stop_qty),
                        float(self._pending_protective_stop_sync[0]),
                    )
                    if self._pending_protective_stop_sync is not None
                    else float(desired_stop_qty)
                )
                self._pending_protective_stop_sync = (
                    pending_qty,
                    float(eff_stop_px),
                )
                if eff_stop_px > 0.0:
                    self._stop_price = float(eff_stop_px)
                    if existing_cid:
                        self._notify_stop_leg_replaced(
                            sym,
                            existing_cid,
                            f"deferred-replace-{existing_cid}",
                            new_covered_qty=Decimal(f"{pending_qty:.6f}"),
                            stop_price=float(eff_stop_px),
                            status="REPLACING",
                        )
                return existing_cid

            return self._apply_atomic_protective_stop_modify(
                existing_stop,
                target_qty=desired_stop_qty,
                target_stop_px=eff_stop_px,
                instrument_id=inst_id,
            )

        new_stop_cid: str | None = None
        try:
            stop_qty_obj = self._format_quantity(desired_stop_qty, inst_id)
            replacement_stop = self._build_protective_stop_order(
                instrument_id=inst_id,
                entry_side=spec["entry_side"],
                quantity=stop_qty_obj,
                stop_loss_price=target_stop_px,
                parent_entry_cid=spec["parent_entry_cid"],
            )
            if replacement_stop is None:
                new_stop_cid = None
            else:
                planned_new_cid = str(replacement_stop.client_order_id or "").strip()
                old_stop_by_cid: Dict[str, Any] = {}
                for old_stop in open_stops:
                    old_cid = str(getattr(old_stop, "client_order_id", "") or "")
                    if old_cid and old_cid != planned_new_cid:
                        old_stop_by_cid[old_cid] = old_stop
                for prev_cid in list(self._active_protective_stops_by_inst.get(inst_key, [])):
                    if prev_cid and prev_cid != planned_new_cid and prev_cid not in old_stop_by_cid:
                        old_stop_by_cid[prev_cid] = self._stop_orders_by_cid.get(prev_cid) or ClientOrderId(prev_cid)
                old_cids_for_replace: List[str] = []
                for old_cid, old_stop in old_stop_by_cid.items():
                    old_cids_for_replace.append(old_cid)
                    self._notify_stop_leg_replaced(
                        sym,
                        old_cid,
                        planned_new_cid,
                        new_covered_qty=desired_stop_qty,
                        stop_price=target_stop_px,
                        status="REPLACING",
                    )
                    self._remove_tracked_stop_cid(old_cid, inst_id)
                    cached_old = (
                        self._lookup_order_in_cache(old_stop)
                        if not isinstance(old_stop, ClientOrderId)
                        else None
                    ) or self._lookup_order_in_cache(old_cid)
                    if cached_old is None or (
                        not bool(getattr(cached_old, "is_closed", True))
                        and self._normalized_order_status(cached_old) != "PENDING_CANCEL"
                    ):
                        self._cancel_single_order_safely(old_stop)

                still_open_old_cids = self._collect_still_open_stop_cids(
                    inst_key, old_cids_for_replace, old_stop_by_cid
                )
                if still_open_old_cids:
                    return self._register_deferred_protective_stop_group(
                        target_inst=inst_id,
                        still_open_cids=still_open_old_cids,
                        target_qty=desired_stop_qty,
                        target_stop_px=target_stop_px,
                        planned_new_cid=planned_new_cid,
                        parent_entry_cid=str(spec.get("parent_entry_cid") or f"cancel-replace-{sym}"),
                    )

                new_stop_cid = self._register_and_submit_protective_stop_order(
                    replacement_stop,
                    inst_id,
                    stop_qty_obj,
                    stop_loss_price=target_stop_px,
                )
                if new_stop_cid:
                    ref_old_cid = old_cids_for_replace[-1] if old_cids_for_replace else new_stop_cid
                    self._notify_stop_leg_replaced(
                        sym,
                        ref_old_cid,
                        new_stop_cid,
                        new_covered_qty=desired_stop_qty,
                        stop_price=target_stop_px,
                        status="ACTIVE",
                    )
        except Exception as exc:
            logger.error(
                "Protective stop submission failed for %s (parent=%s): %s",
                inst_id,
                spec.get("parent_entry_cid"),
                exc,
            )
            new_stop_cid = None

        if not new_stop_cid:
            self._active_protective_stops_by_inst[inst_key] = []
            if desired_stop_qty > Decimal(0):
                self._fail_closed_unprotected_position(
                    target_inst=inst_id,
                    cid=None,
                    reason=f"PROTECTIVE_STOP_SUBMISSION_FAILED:{spec.get('parent_entry_cid')}",
                    pos_qty=desired_stop_qty,
                    reference_price=target_stop_px,
                )
            return None

        self._active_protective_stops_by_inst[inst_key] = [new_stop_cid]
        return new_stop_cid

    def _cancel_protective_stops_for(
        self, instrument_id: InstrumentId | None = None
    ) -> None:
        target_inst = instrument_id or self._archetype_config.instrument_id
        inst_key = str(target_inst)
        for pending_cid, spec in list(self._pending_protective_stops.items()):
            if str(spec.get("instrument_id")) == inst_key:
                self._pending_protective_stops.pop(pending_cid, None)

        open_stops = self._get_open_protective_stop_orders(target_inst)
        tracked_cids = list(self._active_protective_stops_by_inst.pop(inst_key, []))
        for tracked_cid in tracked_cids:
            self._remove_tracked_stop_cid(tracked_cid, target_inst)
        for stop_order in open_stops:
            old_cid = str(getattr(stop_order, "client_order_id", "") or "")
            if old_cid:
                self._remove_tracked_stop_cid(old_cid, target_inst)
            self._cancel_single_order_safely(stop_order)

    def on_order_accepted(self, event: Any) -> None:
        cid = str(self._event_get(event, "client_order_id", "") or "")
        if not cid:
            return
        self._accepted_order_ids.add(cid)
        self._unconfirmed_stop_cids.discard(cid)
        venue_id = self._event_get(event, "venue_order_id", None)
        if venue_id is not None:
            self._venue_order_id_by_cid[cid] = venue_id
            tracked_stop = self._stop_orders_by_cid.get(cid)
            if tracked_stop is not None and getattr(tracked_stop, "venue_order_id", None) is None:
                try:
                    tracked_stop.venue_order_id = venue_id
                except (AttributeError, TypeError) as exc:
                    logger.debug("Skipping venue_order_id accept backfill (%s): %s", cid, exc)

        primary_stop_cid = (
            str(
                getattr(
                    self._protective_stop_order_id,
                    "value",
                    self._protective_stop_order_id,
                )
                or ""
            )
            if self._protective_stop_order_id is not None
            else ""
        )
        is_protective_stop = (
            cid == primary_stop_cid
            or cid in self._stop_orders_by_cid
            or any(
                cid in cids
                for cids in self._active_protective_stops_by_inst.values()
            )
        )
        if not is_protective_stop:
            return

        order_obj = (
            self._lookup_order_in_cache(self._stop_orders_by_cid.get(cid) or cid)
            or self._stop_orders_by_cid.get(cid)
        )
        t_meta = self._order_side_by_cid.get(cid)
        target_inst = (
            InstrumentId.from_str(t_meta[0])
            if t_meta is not None
            else self._archetype_config.instrument_id
        )

        pending_sync = self._pending_protective_stop_sync
        self._pending_protective_stop_sync = None
        if pending_sync is not None:
            target_qty, target_stop_px = pending_sync
        else:
            pos_qty = self._current_position_qty(target_inst)
            stop_qty = float(
                self._stop_qty_by_cid.get(cid, Decimal(f"{self._protective_stop_qty:.6f}"))
            )
            fallback_stop = (
                float(self._stop_price)
                if self._stop_price is not None and self._stop_price > 0.0
                else 0.0
            )
            stop_px = float(self._stop_price_by_cid.get(cid, fallback_stop) or 0.0)
            desired_px = fallback_stop if fallback_stop > 0.0 else stop_px
            if self._trailing_stop_price is not None and self._trailing_stop_price > 0.0:
                if self._archetype_config.plan_side == PlanSide.LONG:
                    desired_px = max(desired_px, float(self._trailing_stop_price))
                else:
                    desired_px = (
                        min(desired_px, float(self._trailing_stop_price))
                        if desired_px > 0.0
                        else float(self._trailing_stop_price)
                    )
            qty_differs = pos_qty > 0.0 and abs(pos_qty - stop_qty) > 1e-6
            tick_f = float(self._resolve_tick_size(target_inst))
            px_differs = (
                desired_px > 0.0
                and stop_px > 0.0
                and abs(desired_px - stop_px) >= (tick_f * 0.5)
            )
            if not qty_differs and not px_differs:
                return
            target_qty = pos_qty if pos_qty > 0.0 else stop_qty
            target_stop_px = desired_px if desired_px > 0.0 else stop_px

        if target_qty > 0.0 and target_stop_px > 0.0 and order_obj is not None:
            self._apply_atomic_protective_stop_modify(
                order_obj,
                target_qty=target_qty,
                target_stop_px=target_stop_px,
                instrument_id=target_inst,
            )

    def on_order_updated(self, event: Any) -> None:
        cid = str(self._event_get(event, "client_order_id", "") or "")
        if not cid:
            return
        self._unconfirmed_stop_cids.discard(cid)
        venue_id = self._event_get(event, "venue_order_id", None)
        if venue_id is not None:
            self._venue_order_id_by_cid[cid] = venue_id
            tracked_stop = self._stop_orders_by_cid.get(cid)
            if tracked_stop is not None and getattr(tracked_stop, "venue_order_id", None) is None:
                try:
                    tracked_stop.venue_order_id = venue_id
                except (AttributeError, TypeError) as exc:
                    logger.debug("Skipping venue_order_id backfill for %s: %s", cid, exc)

        primary_stop_cid = str(getattr(self._protective_stop_order_id, "value", self._protective_stop_order_id) or "") if self._protective_stop_order_id is not None else ""
        pending_ack = self._pending_stop_modify_tracker.pending_for_order(cid)
        is_protective_stop = (
            cid == primary_stop_cid
            or cid in self._stop_orders_by_cid
            or cid in self._stop_qty_by_cid
            or pending_ack is not None
            or any(cid in cids for cids in self._active_protective_stops_by_inst.values())
        )
        if not is_protective_stop:
            return

        t_meta = self._order_side_by_cid.get(cid)
        target_inst = (
            InstrumentId.from_str(pending_ack.instrument_id)
            if pending_ack is not None and pending_ack.instrument_id
            else (InstrumentId.from_str(t_meta[0]) if t_meta is not None else self._archetype_config.instrument_id)
        )
        ack_res = self._commit_stop_modify_ack(cid, event)
        if pending_ack is not None and ack_res.outcome == StopModifyAckOutcome.STALE_OR_IGNORED:
            return
        confirmed_qty = self._stop_qty_by_cid.get(cid, Decimal(0))
        confirmed_px = float(self._stop_price_by_cid.get(cid, self._stop_price or 0.0) or 0.0)

        order_obj = (
            self._lookup_order_in_cache(self._stop_orders_by_cid.get(cid) or cid)
            or self._stop_orders_by_cid.get(cid)
        )
        if self._safe_exit_machine.is_pending_stop_cid(cid):
            self._cancel_single_order_safely(order_obj if order_obj is not None else ClientOrderId(cid))
            return

        if order_obj is not None and self._is_stop_order_unconfirmed_submitted(order_obj):
            if confirmed_px > 0.0 and confirmed_qty > Decimal(0):
                if ack_res.outcome == StopModifyAckOutcome.COMMITTED_PENDING_MODIFY and self._pending_protective_stop_sync is None:
                    self._notify_stop_leg_replaced(self._symbol_from_instrument_id(target_inst), cid, cid, new_covered_qty=confirmed_qty, stop_price=Decimal(f"{confirmed_px:.4f}"), status="ACTIVE")
                self._sync_plan_gate_stop_price(
                    confirmed_px,
                    instrument_id=target_inst,
                    covered_qty=confirmed_qty,
                )
            return

        pending_sync = self._pending_protective_stop_sync
        self._pending_protective_stop_sync = None
        if pending_sync is not None:
            target_qty, target_stop_px = pending_sync
        else:
            pos_qty = self._current_position_qty(target_inst)
            stop_qty = float(
                self._stop_qty_by_cid.get(cid, Decimal(f"{self._protective_stop_qty:.6f}"))
            )
            fallback_stop = (
                float(self._stop_price)
                if self._stop_price is not None and self._stop_price > 0.0
                else 0.0
            )
            stop_px = float(self._stop_price_by_cid.get(cid, fallback_stop) or 0.0)
            desired_px = fallback_stop if fallback_stop > 0.0 else stop_px
            if self._trailing_stop_price is not None and self._trailing_stop_price > 0.0:
                if self._archetype_config.plan_side == PlanSide.LONG:
                    desired_px = max(desired_px, float(self._trailing_stop_price))
                else:
                    desired_px = (
                        min(desired_px, float(self._trailing_stop_price))
                        if desired_px > 0.0
                        else float(self._trailing_stop_price)
                    )
            qty_differs = pos_qty > 0.0 and abs(pos_qty - stop_qty) > 1e-6
            tick_f = float(self._resolve_tick_size(target_inst))
            px_differs = (
                desired_px > 0.0
                and stop_px > 0.0
                and abs(desired_px - stop_px) >= (tick_f * 0.5)
            )
            if not qty_differs and not px_differs:
                if confirmed_px > 0.0 and confirmed_qty > Decimal(0):
                    sym = self._symbol_from_instrument_id(target_inst)
                    self._notify_stop_leg_replaced(
                        sym,
                        cid,
                        cid,
                        new_covered_qty=confirmed_qty,
                        stop_price=Decimal(f"{confirmed_px:.4f}"),
                        status="ACTIVE",
                    )
                    self._sync_plan_gate_stop_price(
                        confirmed_px,
                        instrument_id=target_inst,
                        covered_qty=confirmed_qty,
                    )
                return
            target_qty = pos_qty if pos_qty > 0.0 else stop_qty
            target_stop_px = desired_px if desired_px > 0.0 else stop_px

        current_stop_qty = float(self._stop_qty_by_cid.get(cid, Decimal(0)))
        current_stop_px = float(self._stop_price_by_cid.get(cid, 0.0) or 0.0)
        tick_f = float(self._resolve_tick_size(target_inst))
        if (
            target_qty > 0.0
            and target_stop_px > 0.0
            and order_obj is not None
            and (
                abs(target_qty - current_stop_qty) > 1e-6
                or (current_stop_px > 0.0 and abs(target_stop_px - current_stop_px) >= (tick_f * 0.5))
            )
        ):
            self._apply_atomic_protective_stop_modify(
                order_obj,
                target_qty=target_qty,
                target_stop_px=target_stop_px,
                instrument_id=target_inst,
            )
        elif confirmed_px > 0.0 and confirmed_qty > Decimal(0):
            sym = self._symbol_from_instrument_id(target_inst)
            self._notify_stop_leg_replaced(
                sym,
                cid,
                cid,
                new_covered_qty=confirmed_qty,
                stop_price=Decimal(f"{confirmed_px:.4f}"),
                status="ACTIVE",
            )
            self._sync_plan_gate_stop_price(
                confirmed_px,
                instrument_id=target_inst,
                covered_qty=confirmed_qty,
            )

    def _resolve_latest_market_price(
        self, instrument_id: InstrumentId | None = None
    ) -> float:
        target_inst = instrument_id or self._archetype_config.instrument_id
        is_primary_inst = str(target_inst) == str(self._archetype_config.instrument_id)

        def _extract_ts_ns(obj: Any) -> int:
            if obj is None:
                return 0
            try:
                raw_ts_init = int(getattr(obj, "ts_init", 0) or 0)
            except (TypeError, ValueError):
                raw_ts_init = 0
            try:
                raw_ts_event = int(getattr(obj, "ts_event", 0) or 0)
            except (TypeError, ValueError):
                raw_ts_event = 0
            return max(0, raw_ts_init, raw_ts_event)

        cache_obj = None
        if self._is_owner_thread() and self._is_trader_registered():
            try:
                cache_obj = self.cache
            except RuntimeError:
                cache_obj = None

        best_bar_close = 0.0
        best_bar_ts = 0
        best_is_exec = False

        if cache_obj is not None and hasattr(cache_obj, "bar"):
            primary_bt = self._archetype_config.bar_type
            exec_bt = getattr(self._archetype_config, "execution_bar_type", None)
            candidates: List[Tuple[BarType, bool]] = [(primary_bt, False)]
            if exec_bt is not None and exec_bt != primary_bt:
                candidates.append((exec_bt, True))
            for bt, is_exec in candidates:
                try:
                    cb = cache_obj.bar(bt)
                except Exception:
                    continue
                if cb is None:
                    continue
                cb_bt = getattr(cb, "bar_type", None)
                cb_inst = (
                    getattr(cb_bt, "instrument_id", None)
                    if cb_bt is not None
                    else None
                )
                if cb_inst is not None and str(cb_inst) != str(target_inst):
                    continue
                if cb_inst is None and not is_primary_inst:
                    continue
                bar_close = self._extract_price_float(getattr(cb, "close", None))
                if bar_close <= 0.0:
                    continue
                cb_ts = _extract_ts_ns(cb)
                if (
                    best_bar_close <= 0.0
                    or cb_ts > best_bar_ts
                    or (cb_ts == best_bar_ts and is_exec and not best_is_exec)
                ):
                    best_bar_close = bar_close
                    best_bar_ts = cb_ts
                    best_is_exec = is_exec

        if is_primary_inst:
            exec_ts = max(0, int(getattr(self, "_last_exec_bar_ts_ns", 0) or 0))
            exec_close = float(getattr(self, "_last_exec_close", 0.0) or 0.0)
            if exec_close > 0.0 and (
                best_bar_close <= 0.0
                or exec_ts > best_bar_ts
                or (exec_ts == best_bar_ts and not best_is_exec)
            ):
                best_bar_close = exec_close
                best_bar_ts = exec_ts
                best_is_exec = True

            prim_ts = max(0, int(getattr(self, "_last_bar_ts_ns", 0) or 0))
            prim_close = float(self._closes[-1]) if getattr(self, "_closes", None) else 0.0
            if prim_close > 0.0 and (best_bar_close <= 0.0 or prim_ts > best_bar_ts):
                best_bar_close = prim_close
                best_bar_ts = prim_ts
                best_is_exec = False

        if cache_obj is not None:
            qt = None
            qt_ts = 0
            if hasattr(cache_obj, "quote"):
                try:
                    qt = cache_obj.quote(target_inst)
                except Exception:
                    qt = None
                if qt is not None:
                    qt_ts = _extract_ts_ns(qt)
                    if best_bar_ts <= 0 or qt_ts >= best_bar_ts:
                        try:
                            bid_val = self._extract_price_float(
                                getattr(qt, "bid_price", None)
                            )
                            ask_val = self._extract_price_float(
                                getattr(qt, "ask_price", None)
                            )
                            if (
                                self._archetype_config.plan_side == PlanSide.LONG
                                and bid_val > 0.0
                            ):
                                return bid_val
                            if (
                                self._archetype_config.plan_side == PlanSide.SHORT
                                and ask_val > 0.0
                            ):
                                return ask_val
                            if bid_val > 0.0 and ask_val > 0.0:
                                return 0.5 * (bid_val + ask_val)
                        except (AttributeError, TypeError, ValueError) as exc:
                            logger.debug("Quote tick market price read skipped (%s): %s", target_inst, exc)

            if hasattr(cache_obj, "price"):
                quote_price_fresh = best_bar_ts <= 0 or (
                    qt is not None and qt_ts >= best_bar_ts
                )
                if quote_price_fresh:
                    try:
                        pref_pt = (
                            PriceType.BID
                            if self._archetype_config.plan_side == PlanSide.LONG
                            else PriceType.ASK
                        )
                        px_obj = cache_obj.price(target_inst, pref_pt)
                        if px_obj is not None:
                            px_val = self._extract_price_float(px_obj)
                            if px_val > 0.0:
                                return px_val
                    except (AttributeError, KeyError, RuntimeError, TypeError, ValueError) as exc:
                        logger.debug("Quote cache price read skipped (%s): %s", target_inst, exc)

                tt = None
                tt_ts = 0
                for trade_attr in ("trade_tick", "trade"):
                    trade_fn = getattr(cache_obj, trade_attr, None)
                    if callable(trade_fn):
                        try:
                            tt = trade_fn(target_inst)
                        except Exception:
                            tt = None
                        if tt is not None:
                            tt_ts = _extract_ts_ns(tt)
                            break

                last_price_fresh = best_bar_ts <= 0 or (
                    tt is not None and tt_ts >= best_bar_ts
                )
                if last_price_fresh:
                    try:
                        px_obj = cache_obj.price(target_inst, PriceType.LAST)
                        if px_obj is not None:
                            px_val = self._extract_price_float(px_obj)
                            if px_val > 0.0:
                                return px_val
                    except (AttributeError, KeyError, RuntimeError, TypeError, ValueError) as exc:
                        logger.debug("Last cache price read skipped (%s): %s", target_inst, exc)

        if best_bar_close > 0.0:
            return float(best_bar_close)
        return 0.0

    def on_order_modify_rejected(self, event: Any) -> None:
        cid = str(self._event_get(event, "client_order_id", "") or "")
        primary_stop_cid = (
            str(
                getattr(
                    self._protective_stop_order_id,
                    "value",
                    self._protective_stop_order_id,
                )
                or ""
            )
            if self._protective_stop_order_id is not None
            else ""
        )
        is_protective_stop = (
            (cid and cid == primary_stop_cid)
            or cid in self._stop_orders_by_cid
            or (cid and self._pending_stop_modify_tracker.pending_for_order(cid) is not None)
            or any(
                cid in cids
                for cids in self._active_protective_stops_by_inst.values()
            )
        )
        if not is_protective_stop:
            return

        if cid and cid in self._filled_order_ids:
            return

        t_meta = self._order_side_by_cid.get(cid)
        target_inst = (
            InstrumentId.from_str(t_meta[0])
            if t_meta is not None
            else self._archetype_config.instrument_id
        )
        existing_stop = (
            self._lookup_order_in_cache(self._stop_orders_by_cid.get(cid) or cid)
            or self._stop_orders_by_cid.get(cid)
        )
        if existing_stop is not None and self._normalized_order_status(existing_stop) == "FILLED":
            return

        rb = self._pending_stop_modify_tracker.rollback_on_rejection(cid)
        if rb.timeout_timer_name:
            self._cancel_named_timer(rb.timeout_timer_name)
        has_prior_stop_px, attempted_stop_px = self._apply_stop_rollback_baseline(cid, rb) if rb.had_pending else (False, 0.0)

        if self._safe_exit_machine.is_pending_stop_cid(cid):
            self._cancel_single_order_safely(
                existing_stop if existing_stop is not None else ClientOrderId(cid)
            )
            return

        pos_qty = self._current_position_qty(target_inst)
        target_qty = (
            pos_qty
            if pos_qty > 0.0
            else float(
                self._stop_qty_by_cid.get(
                    cid, Decimal(f"{max(0.0, self._protective_stop_qty):.6f}")
                )
            )
        )
        if target_qty <= 0.0:
            return

        live_stop_px = float(
            self._stop_price
            if self._stop_price is not None and self._stop_price > 0.0
            else (self._stop_price_by_cid.get(cid, 0.0) or 0.0)
        )
        if not has_prior_stop_px and self._trailing_stop_price is not None and self._trailing_stop_price > 0.0:
            if self._archetype_config.plan_side == PlanSide.LONG:
                live_stop_px = max(live_stop_px, float(self._trailing_stop_price))
            else:
                live_stop_px = (
                    min(live_stop_px, float(self._trailing_stop_price))
                    if live_stop_px > 0.0
                    else float(self._trailing_stop_price)
                )
        if live_stop_px <= 0.0 and self._risk_envelope is not None:
            live_stop_px = float(self._risk_envelope.initial_stop_price)
        if live_stop_px <= 0.0:
            return

        target_stop_px = attempted_stop_px if attempted_stop_px > 0.0 else live_stop_px
        if self._trailing_stop_price is not None and self._trailing_stop_price > 0.0:
            if self._archetype_config.plan_side == PlanSide.LONG:
                target_stop_px = max(target_stop_px, float(self._trailing_stop_price))
            else:
                target_stop_px = min(target_stop_px, float(self._trailing_stop_price))

        latest_px = self._resolve_latest_market_price(target_inst)
        fmt_live_stop_px = float(self._format_price(live_stop_px, target_inst).as_double())
        reason_str = str(self._event_get(event, "reason", "") or "").lower()
        signed_pos = self._open_position_signed_qty(target_inst)
        is_long_pos = (
            signed_pos > Decimal(0)
            if signed_pos != Decimal(0)
            else self._archetype_config.plan_side == PlanSide.LONG
        )
        price_breached = (
            (is_long_pos and latest_px > 0.0 and latest_px <= fmt_live_stop_px)
            or (not is_long_pos and latest_px > 0.0 and latest_px >= fmt_live_stop_px)
            or "in the market" in reason_str
            or "stop price" in reason_str
            or "stop px" in reason_str
            or "stop_price" in reason_str
            or "below market" in reason_str
            or "above market" in reason_str
        )
        if price_breached and (pos_qty > 0.0 or signed_pos != Decimal(0)):
            sym = self._symbol_from_instrument_id(target_inst)
            logger.warning(
                "Protective stop modify rejected for %s (%s) with stop_px=%.4f breached by market_px=%.4f (reason=%s); "
                "canceling open entries and triggering fail-closed safe exit",
                target_inst,
                cid,
                target_stop_px,
                latest_px,
                reason_str,
            )
            self._cancel_open_entry_orders_for_symbol(target_inst)
            self._governance.begin_safe_exit(sym)
            exit_cid = self._submit_exit(
                reason="PROTECTIVE_STOP_MODIFY_BREACHED_FAIL_CLOSED",
                reference_price=latest_px if latest_px > 0.0 else target_stop_px,
                instrument_id=target_inst,
            )
            if not exit_cid and not self._safe_exit_machine.is_active_for(target_inst):
                self._governance.end_safe_exit(sym)
                self._invalidate_oco_emergency(
                    sym=sym,
                    cid=cid,
                    reason=f"EMERGENCY_EXIT_FAILED_ON_STOP_MODIFY_REJECT:{cid}:{reason_str}",
                    alert_event_type="EMERGENCY_OCO_INVALIDATE_FAILED",
                )
            return

        sym = self._symbol_from_instrument_id(target_inst)
        if cid:
            self._notify_stop_leg_replaced(
                sym,
                cid,
                f"deferred-replace-{cid}",
                new_covered_qty=Decimal(f"{target_qty:.6f}"),
                stop_price=live_stop_px,
                status="REPLACING",
            )

        self._deferred_protective_stop_submission = (
            float(target_qty),
            float(target_stop_px),
        )
        if cid:
            self._deferred_protective_stop_by_cid[cid] = {
                "instrument_id": target_inst,
                "target_qty": float(target_qty),
                "target_stop_px": float(target_stop_px),
            }

        if existing_stop is not None:
            self._cancel_single_order_safely(existing_stop)
        elif cid:
            self._cancel_single_order_safely(ClientOrderId(cid))

    def on_order_filled(self, event: Any, *, _is_partial_call: bool = False) -> None:
        cid = str(self._event_get(event, "client_order_id", "") or "")
        if not cid:
            return
        event_id = self._event_get(event, "event_id", None) or self._event_get(event, "id", None)
        trade_id = self._event_get(event, "trade_id", None)
        trade_id_str = (
            str(trade_id).strip()
            if trade_id is not None and str(trade_id).strip()
            else ""
        )
        event_id_str = (
            str(event_id).strip()
            if event_id is not None and str(event_id).strip()
            else ""
        )
        if trade_id_str:
            fill_key: str | None = f"trade:{cid}:{trade_id_str}"
        elif event_id_str:
            fill_key = f"id:{event_id_str}"
        else:
            ev_ts_ns = int(self._event_get(event, "ts_event", 0) or 0)
            if ev_ts_ns > 0:
                ev_qty_s = str(self._event_get(event, "last_qty", "") or "")
                ev_px_s = str(self._event_get(event, "last_px", "") or "")
                fill_key = f"ts:{cid}:{ev_ts_ns}:{ev_qty_s}:{ev_px_s}"
            else:
                fill_key = None
        if fill_key is not None:
            if fill_key in self._processed_fill_keys:
                return
            self._processed_fill_keys.add(fill_key)

        leaves_obj = getattr(event, "leaves_qty", None)
        leaves_dec = (
            _to_decimal(
                leaves_obj.as_decimal() if hasattr(leaves_obj, "as_decimal") else leaves_obj,
                "0",
            )
            if leaves_obj is not None
            else None
        )
        cached_order_for_fill = self._lookup_order_in_cache(cid)
        is_explicit_partial = (
            _is_partial_call
            or bool(self._event_get(event, "is_partial", False))
            or str(self._event_get(event, "status", "") or "").strip().upper()
            == "PARTIALLY_FILLED"
        )
        if leaves_dec is not None:
            is_fully_filled = leaves_dec <= Decimal(0)
        elif cached_order_for_fill is not None:
            co_qty = _to_decimal(getattr(cached_order_for_fill, "quantity", None), "0")
            co_filled = _to_decimal(getattr(cached_order_for_fill, "filled_qty", None), "0")
            co_leaves_raw = getattr(cached_order_for_fill, "leaves_qty", None)
            co_leaves = (
                _to_decimal(
                    co_leaves_raw.as_decimal()
                    if hasattr(co_leaves_raw, "as_decimal")
                    else co_leaves_raw,
                    "1",
                )
                if co_leaves_raw is not None
                else max(Decimal(0), co_qty - co_filled)
            )
            is_fully_filled = bool(getattr(cached_order_for_fill, "is_closed", False)) or (
                co_qty > Decimal(0) and (co_leaves <= Decimal(0) or co_filled >= co_qty)
            )
        elif is_explicit_partial:
            is_fully_filled = False
        else:
            is_fully_filled = True
        if is_fully_filled:
            self._filled_order_ids.add(cid)

        last_qty = self._event_get(event, "last_qty", None)
        if last_qty is None:
            last_qty = self._event_get(event, "fill_qty", None) or self._event_get(
                event, "quantity", None
            )
        fill_qty_dec = Decimal(0)
        if last_qty is not None:
            try:
                fill_qty_dec = Decimal(str(last_qty.as_decimal()))
            except Exception:
                fill_qty_dec = _to_decimal(last_qty, "0")

        if fill_qty_dec > Decimal(0):
            tracked_meta = self._order_side_by_cid.get(cid)
            if tracked_meta is None and "-E" in cid:
                tracked_meta = self._order_side_by_cid.get(cid.rsplit("-E", 1)[0])
            if tracked_meta is not None:
                t_inst_key, t_side = tracked_meta
            else:
                ev_inst = self._event_get(event, "instrument_id", None) or self._archetype_config.instrument_id
                t_inst_key = str(ev_inst)
                ev_side = self._event_get(event, "order_side", None)
                t_side = (
                    OrderSide.BUY
                    if "BUY" in str(ev_side or "").upper()
                    else (
                        OrderSide.SELL
                        if "SELL" in str(ev_side or "").upper()
                        else None
                    )
                )
            if t_side is not None:
                prev_signed = self._tracked_signed_qty_by_inst.get(t_inst_key, Decimal(0))
                next_signed = (
                    prev_signed + fill_qty_dec
                    if t_side == OrderSide.BUY
                    else prev_signed - fill_qty_dec
                )
                if next_signed == Decimal(0):
                    self._tracked_signed_qty_by_inst.pop(t_inst_key, None)
                    if t_inst_key == str(self._archetype_config.instrument_id):
                        self._entry_filled_qty = 0.0
                else:
                    self._tracked_signed_qty_by_inst[t_inst_key] = next_signed
                    if t_inst_key == str(self._archetype_config.instrument_id):
                        self._entry_filled_qty = float(abs(next_signed))

        # 1. Check if this fill belongs to a pending Two-Phase Safe Exit stop order
        if self._safe_exit_machine.on_stop_event(cid, StopEventDisposition.STOP_FILLED, fill_qty=fill_qty_dec):
            return

        # 2. Check if this fill is an active protective stop or exit order completing
        for inst_key, stop_cids in list(self._active_protective_stops_by_inst.items()):
            if cid in stop_cids:
                ev_ts = int(getattr(event, "ts_event", 0) or getattr(event, "ts_init", 0) or 0)
                self._last_stop_exit_ts_ns = max(self._last_stop_exit_ts_ns, ev_ts, self._last_bar_ts_ns)
                stop_total = self._stop_qty_by_cid.get(cid, Decimal(0))
                if stop_total <= Decimal(0) and cached_order_for_fill is not None:
                    stop_total = _to_decimal(getattr(cached_order_for_fill, "quantity", None), "0")
                stop_is_terminal = (
                    is_fully_filled
                    and (leaves_dec is None or leaves_dec <= Decimal(0))
                    and (stop_total <= Decimal(0) or fill_qty_dec >= stop_total)
                )
                if stop_is_terminal:
                    target_stop_inst = InstrumentId.from_str(inst_key)
                    self._remove_tracked_stop_cid(cid, target_stop_inst)
                    if abs(self._open_position_signed_qty(target_stop_inst)) <= Decimal(0):
                        self._trailing_stop_price = None
                        self._stop_price = None
                        self._peak_favorable_price = None
                        if inst_key == str(self._archetype_config.instrument_id):
                            self._tracked_signed_qty_by_inst.pop(inst_key, None)
                            self._entry_filled_qty = 0.0
                        if hasattr(self, "_anchor_target"):
                            self._anchor_target = None
                        if hasattr(self, "_entry_reference_price"):
                            self._entry_reference_price = None
                elif leaves_dec is not None and leaves_dec > Decimal(0):
                    self._stop_qty_by_cid[cid] = leaves_dec
                elif stop_total > Decimal(0):
                    self._stop_qty_by_cid[cid] = max(
                        Decimal(0), stop_total - fill_qty_dec
                    )

        if cid and cid in self._deferred_protective_stop_by_cid:
            def_fill_meta = self._deferred_protective_stop_by_cid.pop(cid, None)
            consumed = self._consume_deferred_protective_stop_event(
                cid=cid,
                deferred_meta=def_fill_meta,
                deferred_tuple=self._deferred_protective_stop_submission,
            )
            if consumed is not None:
                t_inst, _t_qty, t_stop_px, p_entry_cid = consumed
                if self._current_position_qty(t_inst) > 0.0 and not self._get_open_protective_stop_orders(t_inst):
                    ev_def_fill_px = self._extract_price_float(
                        self._event_get(event, "last_px", None)
                    )
                    ev_def_ts_ns = int(
                        self._event_get(event, "ts_event", None)
                        or self._event_get(event, "ts_init", None)
                        or 0
                    )
                    self._submit_deferred_replacement_stop(
                        target_inst=t_inst,
                        trigger_cid=cid,
                        target_stop_px=t_stop_px,
                        parent_entry_cid=p_entry_cid,
                        fail_reason_prefix="DEFERRED_STOP_FILL_REPLACE_FAILED",
                        fill_price=ev_def_fill_px if ev_def_fill_px > 0.0 else None,
                        fill_ts_ns=ev_def_ts_ns if ev_def_ts_ns > 0 else None,
                    )

        leaves_obj = getattr(event, "leaves_qty", None)
        leaves_dec = (
            _to_decimal(
                leaves_obj.as_decimal() if hasattr(leaves_obj, "as_decimal") else leaves_obj,
                "0",
            )
            if leaves_obj is not None
            else None
        )
        if self._safe_exit_machine.is_active_exit_cid(cid):
            self._handle_active_exit_fill(cid, event, leaves_dec)

        # 3. Position-driven protective stop synchronization for entry partial/full fills
        lookup_cid = cid
        if "-E" in cid:
            lookup_cid = cid.rsplit("-E", 1)[0]
        spec = self._pending_protective_stops.get(cid)
        if spec is None and "-E" in cid:
            spec = self._pending_protective_stops.get(lookup_cid)
        target_qty_dec = (
            _to_decimal(spec.get("target_qty_dec"), "0")
            if spec is not None
            else Decimal(0)
        )
        prev_covered_dec = (
            _to_decimal(spec.get("covered_qty_dec"), "0")
            if spec is not None
            else Decimal(0)
        )
        projected_covered_dec = prev_covered_dec + max(Decimal(0), fill_qty_dec)
        if spec is not None and target_qty_dec > Decimal(0):
            projected_covered_dec = min(target_qty_dec, projected_covered_dec)

        for e_inst_key, e_spec in list(self._active_entry_orders_by_inst.items()):
            if e_spec.get("cid") not in (cid, lookup_cid):
                continue
            prev_e_filled = _to_decimal(e_spec.get("filled_qty_dec"), "0")
            new_e_filled = prev_e_filled + max(Decimal(0), fill_qty_dec)
            e_spec["filled_qty_dec"] = new_e_filled
            e_target_dec = _to_decimal(e_spec.get("target_qty_dec"), "0")
            eff_target_dec = target_qty_dec if target_qty_dec > Decimal(0) else e_target_dec
            eff_covered_dec = projected_covered_dec if spec is not None else new_e_filled
            if eff_target_dec > Decimal(0):
                entry_complete = eff_covered_dec >= eff_target_dec
            elif cid == lookup_cid:
                entry_complete = leaves_dec is not None and leaves_dec <= Decimal(0)
            else:
                parent_order = self._lookup_order_in_cache(lookup_cid)
                parent_leaves = (
                    _to_decimal(getattr(parent_order, "leaves_qty", None), "0")
                    if parent_order is not None
                    else Decimal(0)
                )
                entry_complete = parent_order is not None and parent_leaves <= Decimal(0)
            if entry_complete:
                self._active_entry_orders_by_inst.pop(e_inst_key, None)
        if spec is not None and self._should_submit_protective_stop():
            target_qty_dec = _to_decimal(spec.get("target_qty_dec"), "0")
            prev_covered_dec = _to_decimal(spec.get("covered_qty_dec"), "0")
            if fill_qty_dec <= Decimal(0):
                fill_qty_dec = max(target_qty_dec - prev_covered_dec, target_qty_dec)
            new_covered_dec = prev_covered_dec + max(Decimal(0), fill_qty_dec)
            if target_qty_dec > Decimal(0):
                new_covered_dec = min(target_qty_dec, new_covered_dec)
            delta_qty_dec = max(Decimal(0), new_covered_dec - prev_covered_dec)
            if delta_qty_dec > Decimal(0) or target_qty_dec <= Decimal(0):
                self._entry_filled_qty = float(
                    new_covered_dec if new_covered_dec > Decimal(0) else target_qty_dec
                )
                ev_fill_px = self._extract_price_float(self._event_get(event, "last_px", None))
                ev_entry_ts_ns = int(
                    self._event_get(event, "ts_event", None)
                    or self._event_get(event, "ts_init", None)
                    or 0
                )
                synced_stop_cid = self._sync_protective_stop_for_entry_fill(
                    spec=spec,
                    new_covered_dec=new_covered_dec
                    if new_covered_dec > Decimal(0)
                    else target_qty_dec,
                    fill_price=ev_fill_px if ev_fill_px > 0.0 else None,
                    fill_ts_ns=ev_entry_ts_ns if ev_entry_ts_ns > 0 else None,
                )
                if synced_stop_cid is not None:
                    spec["covered_qty_dec"] = new_covered_dec
                    if target_qty_dec <= Decimal(0) or new_covered_dec >= target_qty_dec:
                        self._pending_protective_stops.pop(lookup_cid, None)
            elif target_qty_dec > Decimal(0) and new_covered_dec >= target_qty_dec:
                if self._active_protective_stops_by_inst.get(str(spec["instrument_id"])):
                    self._pending_protective_stops.pop(lookup_cid, None)

    def on_order_partially_filled(self, event: Any) -> None:
        self.on_order_filled(event, _is_partial_call=True)

    def _is_order_denied_or_rejected(self, cid: str) -> bool:
        if not cid:
            return True
        base_cid = cid.rsplit("-E", 1)[0] if "-E" in cid else cid
        if (
            cid in self._denied_order_ids
            or base_cid in self._denied_order_ids
            or cid in self._rejected_order_ids
            or base_cid in self._rejected_order_ids
        ):
            return True
        order_obj = self._submitted_orders_by_cid.get(cid)
        if self._is_trader_registered():
            try:
                cached = self.cache.order(
                    getattr(order_obj, "client_order_id", cid)
                    if order_obj is not None
                    else cid
                )
                if cached is not None:
                    order_obj = cached
            except (AttributeError, KeyError, RuntimeError) as exc:
                logger.debug("Order status cache lookup skipped (%s): %s", cid, exc)
        if order_obj is not None:
            status_str = self._normalized_order_status(order_obj)
            if status_str in ("DENIED", "REJECTED", "CANCELED", "EXPIRED"):
                return True
        return False

    def _is_tracked_protective_stop(self, cid: str) -> bool:
        if not cid:
            return False
        primary_stop_cid = (
            str(
                getattr(
                    self._protective_stop_order_id,
                    "value",
                    self._protective_stop_order_id,
                )
                or ""
            )
            if self._protective_stop_order_id is not None
            else ""
        )
        return (
            cid == primary_stop_cid
            or cid in self._stop_orders_by_cid
            or any(
                cid in cids
                for cids in self._active_protective_stops_by_inst.values()
            )
        )

    def _on_order_terminal(self, event: Any, status_str: str) -> None:
        cid = str(self._event_get(event, "client_order_id", "") or "")
        if not cid:
            return
        base_cid = cid.rsplit("-E", 1)[0] if "-E" in cid else cid
        norm_status = str(status_str or "").strip().upper()
        parent_still_open = False
        if "-E" in cid and norm_status in ("CANCELED", "EXPIRED", "DENIED", "REJECTED"):
            parent_order = self._lookup_order_in_cache(base_cid)
            if parent_order is not None and not bool(
                getattr(parent_order, "is_closed", False)
            ):
                p_leaves = _to_decimal(getattr(parent_order, "leaves_qty", None), "0")
                parent_still_open = p_leaves > Decimal(0)
            if not parent_still_open and self._is_trader_registered():
                try:
                    cache_obj = self.cache
                except RuntimeError:
                    cache_obj = None
                if cache_obj is not None and hasattr(cache_obj, "orders_open"):
                    try:
                        open_orders = cache_obj.orders_open() or ()
                    except Exception:
                        open_orders = ()
                    sibling_prefix = f"{base_cid}-E"
                    for sib in open_orders:
                        sib_cid = str(getattr(sib, "client_order_id", "") or "")
                        if (
                            sib_cid != cid
                            and sib_cid.startswith(sibling_prefix)
                            and not bool(getattr(sib, "is_closed", False))
                            and _to_decimal(getattr(sib, "leaves_qty", None), "0") > Decimal(0)
                        ):
                            parent_still_open = True
                            break
        if norm_status == "DENIED":
            self._denied_order_ids.add(cid)
            if not parent_still_open:
                self._denied_order_ids.add(base_cid)
        elif norm_status == "REJECTED":
            self._rejected_order_ids.add(cid)
            if not parent_still_open:
                self._rejected_order_ids.add(base_cid)
        dedup_key = (cid, norm_status)
        if dedup_key in self._processed_terminal_events:
            return
        self._processed_terminal_events.add(dedup_key)
        was_protective_stop = self._is_tracked_protective_stop(cid)
        removed_entry_inst_keys: List[str] = []
        if not parent_still_open:
            for e_inst_key, e_spec in list(self._active_entry_orders_by_inst.items()):
                if e_spec.get("cid") in (cid, base_cid):
                    self._active_entry_orders_by_inst.pop(e_inst_key, None)
                    removed_entry_inst_keys.append(e_inst_key)
            self._pending_protective_stops.pop(cid, None)
            if "-E" in cid:
                self._pending_protective_stops.pop(base_cid, None)
        self._remove_tracked_stop_cid(cid)
        self._safe_exit_machine.on_stop_event(cid, StopEventDisposition.STOP_CANCELED_OR_GONE)
        self._safe_exit_machine.on_exit_order_terminal_failure(cid, status_str)
        if (
            not parent_still_open
            and not was_protective_stop
            and norm_status in ("CANCELED", "EXPIRED", "DENIED", "REJECTED")
            and not self._safe_exit_machine.is_active_exit_cid(cid)
        ):
            t_meta = self._order_side_by_cid.get(cid) or self._order_side_by_cid.get(base_cid)
            term_inst = (
                InstrumentId.from_str(t_meta[0])
                if t_meta is not None
                else (
                    InstrumentId.from_str(removed_entry_inst_keys[0])
                    if removed_entry_inst_keys
                    else self._archetype_config.instrument_id
                )
            )
            term_inst_key = str(term_inst)
            if (
                term_inst_key not in self._active_entry_orders_by_inst
                and abs(self._open_position_signed_qty(term_inst)) <= Decimal(0)
                and self._current_position_qty(term_inst) <= 0.0
                and not self._pending_protective_stops
            ):
                self._trailing_stop_price = None
                self._peak_favorable_price = None
                if hasattr(self, "_anchor_target"):
                    self._anchor_target = None
                if hasattr(self, "_entry_reference_price"):
                    self._entry_reference_price = None

    def _fail_closed_unprotected_position(
        self,
        *,
        target_inst: InstrumentId | None = None,
        cid: str | None = None,
        reason: str,
        pos_qty: Decimal | None = None,
        reference_price: float | None = None,
    ) -> str | None:
        """
        Transitions an unprotected live position fail-closed: invalidates OCO coverage,
        blocks new entries (`_exit_only_mode=True`), cancels open entries, and triggers Safe Exit.
        """
        inst = target_inst or self._archetype_config.instrument_id
        sym = self._symbol_from_instrument_id(inst)
        eff_qty = (
            float(pos_qty)
            if pos_qty is not None and pos_qty > Decimal(0)
            else max(self._current_position_qty(inst), self._entry_filled_qty)
        )
        if eff_qty <= 0.0:
            return None
        self._exit_only_mode = True
        self._cancel_open_entry_orders_for_symbol(inst)
        actor = self._resolve_telemetry_actor()
        oco_mon = (
            getattr(actor, "oco_monitor", None)
            or getattr(actor, "_oco_monitor", None)
            if actor is not None
            else None
        )
        if oco_mon is not None:
            try:
                if hasattr(oco_mon, "invalidate_protective_order"):
                    if cid:
                        oco_mon.invalidate_protective_order(
                            symbol=sym,
                            broker_order_id=cid,
                            reason=reason,
                        )
                    else:
                        oco_mon.invalidate_protective_order(
                            symbol=sym,
                            reason=reason,
                        )
                if hasattr(oco_mon, "verify_position_coverage"):
                    oco_mon.verify_position_coverage(
                        symbol=sym,
                        pos_qty=Decimal(f"{eff_qty:.6f}"),
                        override_reason=reason,
                    )
            except Exception as oco_exc:
                logger.error(
                    "Failed to trigger protective OCO verification for %s (%s): %s",
                    sym,
                    reason,
                    oco_exc,
                )
        self._governance.begin_safe_exit(sym)
        exit_cid = self._submit_exit(
            reason=reason,
            reference_price=float(reference_price or 0.0),
            instrument_id=inst,
        )
        if not exit_cid and not self._safe_exit_machine.is_active_for(inst):
            self._governance.end_safe_exit(sym)
        return exit_cid

    def _handle_protective_stop_terminal_failure(self, event: Any, status_str: str) -> None:
        cid = str(self._event_get(event, "client_order_id", "") or "")
        t_meta = self._order_side_by_cid.get(cid)
        target_inst = (
            InstrumentId.from_str(t_meta[0])
            if t_meta is not None
            else self._archetype_config.instrument_id
        )
        is_protective_stop = self._is_tracked_protective_stop(cid)
        norm_status = str(status_str or "").strip().upper()
        self._on_order_terminal(event, norm_status)
        if is_protective_stop:
            pos_qty = self._current_position_qty(target_inst)
            if pos_qty > 0.0 or self._entry_filled_qty > 0.0:
                self._exit_only_mode = True
                sym = self._symbol_from_instrument_id(target_inst)
                reason_msg = str(self._event_get(event, "reason", "UNKNOWN") or "UNKNOWN")
                logger.error(
                    "Protective stop order %s %s for %s while holding position (qty=%s, reason=%s); "
                    "canceling open entries and triggering emergency fail-closed safe exit",
                    cid,
                    norm_status.lower(),
                    target_inst,
                    pos_qty or self._entry_filled_qty,
                    reason_msg,
                )
                self._cancel_open_entry_orders_for_symbol(target_inst)
                self._governance.begin_safe_exit(sym)
                exit_cid = self._submit_exit(
                    reason=f"PROTECTIVE_STOP_{norm_status}_FAIL_CLOSED",
                    instrument_id=target_inst,
                )
                if not exit_cid and not self._safe_exit_machine.is_active_for(target_inst):
                    self._governance.end_safe_exit(sym)
                    self._invalidate_oco_emergency(
                        sym=sym,
                        cid=cid,
                        reason=f"EMERGENCY_EXIT_FAILED_ON_STOP_{norm_status}:{cid}:{reason_msg}",
                        alert_event_type="EMERGENCY_OCO_INVALIDATE_FAILED",
                    )

    def on_order_denied(self, event: Any) -> None:
        self._handle_protective_stop_terminal_failure(event, "DENIED")

    def on_order_rejected(self, event: Any) -> None:
        self._handle_protective_stop_terminal_failure(event, "REJECTED")

    def on_order_canceled(self, event: Any) -> None:
        cid = str(self._event_get(event, "client_order_id", "") or "")
        self._cancel_tracker.mark_terminal_canceled(cid)
        deferred_meta = self._deferred_protective_stop_by_cid.pop(cid, None) if cid else None
        deferred_tuple = self._deferred_protective_stop_submission
        primary_stop_cid = str(getattr(self._protective_stop_order_id, "value", self._protective_stop_order_id) or "") if self._protective_stop_order_id is not None else ""
        is_deferred_stop_cancel = deferred_meta is not None or (
            deferred_tuple is not None
            and (not cid or cid == primary_stop_cid or cid in self._stop_orders_by_cid or any(cid in cids for cids in self._active_protective_stops_by_inst.values()))
        )
        is_pending_safe_exit_stop = self._safe_exit_machine.is_pending_stop_cid(cid)
        is_replaced_stop_cancel = False
        if cid and cid in self._replaced_protective_stop_cids:
            self._replaced_protective_stop_cids.discard(cid)
            t_meta = self._order_side_by_cid.get(cid)
            cancel_inst = (
                InstrumentId.from_str(t_meta[0])
                if t_meta is not None
                else self._archetype_config.instrument_id
            )
            pos_flat = (
                abs(self._open_position_signed_qty(cancel_inst)) <= Decimal(0)
                and self._entry_filled_qty <= 0.0
            )
            has_live_replacement = any(
                str(getattr(s, "client_order_id", "") or "") != cid
                for s in self._get_open_protective_stop_orders(cancel_inst)
            )
            is_replaced_stop_cancel = pos_flat or has_live_replacement
        is_unexpected_stop_cancel = (
            bool(cid)
            and not is_deferred_stop_cancel
            and not is_pending_safe_exit_stop
            and not is_replaced_stop_cancel
            and self._is_tracked_protective_stop(cid)
        )
        if is_unexpected_stop_cancel:
            self._handle_protective_stop_terminal_failure(event, "CANCELED")
        else:
            self._on_order_terminal(event, "CANCELED")
        if is_deferred_stop_cancel:
            consumed = self._consume_deferred_protective_stop_event(
                cid=cid,
                deferred_meta=deferred_meta,
                deferred_tuple=deferred_tuple,
            )
            if consumed is not None:
                target_inst, _target_qty, target_stop_px, parent_entry_cid = consumed
                self._submit_deferred_replacement_stop(
                    target_inst=target_inst,
                    trigger_cid=cid,
                    target_stop_px=target_stop_px,
                    parent_entry_cid=parent_entry_cid,
                    fail_reason_prefix="DEFERRED_STOP_REPLACE_SUBMISSION_FAILED",
                )

    def _is_exit_order_closed(self, cid: str, leaves_dec: Decimal | None) -> bool:
        if leaves_dec is not None and leaves_dec <= Decimal(0):
            return True
        cached = self._lookup_order_in_cache(cid)
        if cached is None:
            return False
        if getattr(cached, "is_closed", False):
            return True
        raw_leaves = getattr(cached, "leaves_qty", None)
        if raw_leaves is not None:
            return _to_decimal(raw_leaves.as_decimal() if hasattr(raw_leaves, "as_decimal") else raw_leaves, "0") <= Decimal(0)
        if getattr(cached, "quantity", None) is not None:
            ex_qty = _to_decimal(getattr(cached, "quantity", 0), "0")
            ex_fill = _to_decimal(getattr(cached, "filled_qty", 0), "0")
            return max(Decimal(0), ex_qty - ex_fill) <= Decimal(0)
        return False

    def _resolve_residual_stop_price(self, target_inst: InstrumentId, rem_signed: Decimal) -> float:
        tightest = self._current_tightest_stop_price(target_inst)
        stop_px = float(tightest) if tightest is not None and tightest > Decimal(0) else float(self._stop_price or 0.0)
        if self._trailing_stop_price is not None and float(self._trailing_stop_price) > 0.0:
            t_px = float(self._trailing_stop_price)
            return max(stop_px, t_px) if rem_signed > Decimal(0) else (t_px if stop_px <= 0.0 else min(stop_px, t_px))
        return stop_px

    def _cover_residual_after_normal_exit(self, cid: str, target_inst: InstrumentId, rem_signed: Decimal, event: Any) -> None:
        rem_abs = abs(rem_signed)
        active_cids = list(self._active_protective_stops_by_inst.get(str(target_inst), []))
        if sum((self._stop_qty_by_cid.get(sc, Decimal(0)) for sc in active_cids), Decimal(0)) >= rem_abs:
            return
        stop_px = self._resolve_residual_stop_price(target_inst, rem_signed)
        if stop_px <= 0.0:
            return
        entry_side = self._infer_entry_side_for_position(rem_signed)
        is_long_rem = entry_side == OrderSide.BUY
        ev_fill_px = self._extract_price_float(self._event_get(event, "last_px", None))
        ev_fill_ts = int(self._event_get(event, "ts_event", None) or self._event_get(event, "ts_init", None) or 0)
        breached, eff_px = self._check_protective_stop_already_breached(
            target_inst, stop_px, is_long=is_long_rem,
            fill_price=ev_fill_px if ev_fill_px > 0.0 else None,
            fill_ts_ns=ev_fill_ts if ev_fill_ts > 0 else None,
        )
        if breached:
            self._submit_breached_stop_immediate_exit(inst_id=target_inst, is_long=is_long_rem, quantity=rem_abs, reference_price=eff_px, reason_tag="RESIDUAL_STOP_BREACHED_IMMEDIATE_EXIT")
            return
        stop_qty_obj = self._format_quantity(float(rem_abs), target_inst)
        rep_stop = self._build_protective_stop_order(instrument_id=target_inst, entry_side=entry_side, quantity=stop_qty_obj, stop_loss_price=stop_px, parent_entry_cid=f"residual-{cid}")
        if rep_stop is not None:
            self._register_and_submit_protective_stop_order(rep_stop, target_inst, stop_qty_obj, stop_loss_price=stop_px)

    def _find_active_exit_inst(self, cid: str) -> InstrumentId | None:
        for inst_key, active_cid in self._active_exit_orders_by_inst.items():
            if active_cid == cid:
                return InstrumentId.from_str(inst_key)
        return None

    def _handle_active_exit_fill(self, cid: str, event: Any, leaves_dec: Decimal | None) -> None:
        matched_inst = self._find_active_exit_inst(cid)
        if matched_inst is None:
            return
        exit_closed = self._is_exit_order_closed(cid, leaves_dec)
        completion = ExitOrderCompletionState.CLOSED_OR_EXHAUSTED if exit_closed else ExitOrderCompletionState.OPEN_PARTIAL
        urgency = StrategyExitUrgency.FAIL_CLOSED_FORCED if (self._thesis_invalidated or self._exit_only_mode) else StrategyExitUrgency.NORMAL
        self._safe_exit_machine.on_exit_order_fill(cid, completion, urgency)
        if urgency is StrategyExitUrgency.NORMAL and exit_closed and self._should_submit_protective_stop():
            rem_signed = self._open_position_signed_qty(matched_inst)
            if rem_signed != Decimal(0):
                self._cover_residual_after_normal_exit(cid, matched_inst, rem_signed, event)

    def on_order_cancel_rejected(self, event: Any) -> None:
        cid = str(self._event_get(event, "client_order_id", "") or "")
        if not cid:
            return
        reason_str = str(self._event_get(event, "reason", "") or "")
        existing_stop = (
            self._lookup_order_in_cache(self._stop_orders_by_cid.get(cid) or cid)
            or self._stop_orders_by_cid.get(cid)
        )
        cached_status = (
            self._normalized_order_status(existing_stop) if existing_stop is not None else ""
        )
        effective_status = "FILLED" if cid in self._filled_order_ids else cached_status
        if self._safe_exit_machine.is_pending_stop_cid(cid):
            fill_qty = _to_decimal(getattr(existing_stop, "filled_qty", 0), "0") if existing_stop is not None else Decimal(0)
            self._safe_exit_machine.on_stop_cancel_rejected(cid, reason_str, effective_status, fill_qty)
            return

        reason_lower = reason_str.lower()
        is_filled = (
            effective_status == "FILLED"
            or "already filled" in reason_lower
            or ("filled" in reason_lower and "not" not in reason_lower and "partial" not in reason_lower)
        )
        is_already_gone = (
            effective_status in ("CANCELED", "EXPIRED", "REJECTED", "DENIED")
            or any(
                marker in reason_lower
                for marker in (
                    "without venueorderid", "not found", "404",
                    "already cancel", "already expired", "already rejected",
                )
            )
        )
        deferred_meta = self._deferred_protective_stop_by_cid.pop(cid, None) if cid else None
        deferred_tuple = self._deferred_protective_stop_submission
        if deferred_meta is not None or (
            deferred_tuple is not None and self._is_tracked_protective_stop(cid)
        ):
            target_inst = (
                deferred_meta["instrument_id"]
                if deferred_meta is not None
                else self._archetype_config.instrument_id
            )
            if deferred_tuple is not None:
                target_qty, target_stop_px = deferred_tuple
            else:
                target_qty = float(deferred_meta["target_qty"])
                target_stop_px = float(deferred_meta["target_stop_px"])
            sym = self._symbol_from_instrument_id(target_inst)
            if is_already_gone and not is_filled:
                self._remove_tracked_stop_cid(cid, target_inst)
                consumed = self._consume_deferred_protective_stop_event(
                    cid=cid,
                    deferred_meta=deferred_meta,
                    deferred_tuple=deferred_tuple,
                )
                if consumed is not None:
                    c_inst, _c_qty, c_stop_px, c_parent_cid = consumed
                    self._submit_deferred_replacement_stop(
                        target_inst=c_inst,
                        trigger_cid=cid,
                        target_stop_px=c_stop_px,
                        parent_entry_cid=c_parent_cid,
                        fail_reason_prefix="DEFERRED_STOP_CANCEL_REJECTED_REPLACE_FAILED",
                    )
            elif not is_filled:
                if deferred_meta is not None and isinstance(deferred_meta.get("pending_cids"), set):
                    deferred_meta["pending_cids"].discard(cid)
                    if not deferred_meta["pending_cids"]:
                        self._deferred_protective_stop_groups.pop(str(target_inst), None)
                        if not self._deferred_protective_stop_groups:
                            self._deferred_protective_stop_submission = None
                else:
                    self._deferred_protective_stop_submission = None
                # Cancel of the live protective stop was transiently rejected: order remains alive.
                inst_key = str(target_inst)
                active_list = self._active_protective_stops_by_inst.setdefault(inst_key, [])
                if cid not in active_list:
                    active_list.append(cid)
                if existing_stop is not None:
                    self._stop_orders_by_cid[cid] = existing_stop
                pos_qty = self._current_position_qty(target_inst)
                existing_qty = self._stop_qty_by_cid.get(
                    cid,
                    _to_decimal(getattr(existing_stop, "quantity", 0), "0")
                    if existing_stop is not None
                    else Decimal(f"{max(pos_qty, target_qty):.6f}"),
                )
                existing_px = self._stop_price_by_cid.get(cid, 0.0)
                if existing_px <= 0.0 and existing_stop is not None:
                    existing_px = self._extract_price_float(
                        getattr(existing_stop, "trigger_price", None)
                    )
                if existing_px <= 0.0:
                    existing_px = float(target_stop_px or self._stop_price or 0.0)
                if existing_qty > Decimal(0) and existing_px > 0.0:
                    self._notify_stop_leg_replaced(
                        sym,
                        cid,
                        cid,
                        new_covered_qty=existing_qty,
                        stop_price=float(existing_px),
                        status="ACTIVE",
                    )
                tick_f = float(self._resolve_tick_size(target_inst))
                needs_resync = pos_qty > 0.0 and target_stop_px > 0.0 and (
                    abs(float(existing_qty) - pos_qty) > 1e-6
                    or abs(float(existing_px) - float(target_stop_px)) >= (tick_f * 0.5)
                )
                if needs_resync:
                    if (
                        existing_stop is not None
                        and not self._is_stop_order_unconfirmed_submitted(existing_stop)
                    ):
                        mod_cid = self._apply_atomic_protective_stop_modify(
                            existing_stop,
                            target_qty=float(pos_qty),
                            target_stop_px=float(target_stop_px),
                            instrument_id=target_inst,
                        )
                        if not mod_cid:
                            self._pending_protective_stop_sync = (
                                float(pos_qty),
                                float(target_stop_px),
                            )
                    else:
                        self._pending_protective_stop_sync = (
                            float(pos_qty),
                            float(target_stop_px),
                        )

    def on_order_expired(self, event: Any) -> None:
        cid = str(self._event_get(event, "client_order_id", "") or "")
        self._cancel_tracker.mark_terminal_canceled(cid)
        is_pending_safe_exit_stop = self._safe_exit_machine.is_pending_stop_cid(cid)
        if is_pending_safe_exit_stop:
            self._on_order_terminal(event, "EXPIRED")
            return
        self._handle_protective_stop_terminal_failure(event, "EXPIRED")

    def _sync_tracked_position_from_event(self, event: Any) -> None:
        inst_id = self._event_get(event, "instrument_id", None)
        target_inst = inst_id or self._archetype_config.instrument_id
        inst_key = str(target_inst)
        if self._is_owner_thread():
            signed_qty = self._open_position_signed_qty(target_inst)
            if signed_qty != Decimal(0):
                return
        signed_raw = self._event_get(event, "signed_qty", None)
        if signed_raw is not None:
            qty_dec = _to_decimal(signed_raw, "0")
            if qty_dec != Decimal(0):
                self._tracked_signed_qty_by_inst[inst_key] = qty_dec
                return
        qty = _to_decimal(self._event_get(event, "quantity", 0), "0")
        if qty > Decimal(0):
            side_str = str(
                self._event_get(event, "side", self._event_get(event, "entry", "LONG"))
            ).upper()
            self._tracked_signed_qty_by_inst[inst_key] = (
                -qty if ("SHORT" in side_str or "SELL" in side_str) else qty
            )

    def on_position_opened(self, event: Any) -> None:
        self._sync_tracked_position_from_event(event)
        actor = self._resolve_telemetry_actor()
        if actor is not None and event is not None and hasattr(actor, "on_position_opened"):
            actor.on_position_opened(event)

    def on_position_changed(self, event: Any) -> None:
        self._sync_tracked_position_from_event(event)
        actor = self._resolve_telemetry_actor()
        if actor is not None and event is not None and hasattr(actor, "on_position_changed"):
            actor.on_position_changed(event)

    def on_position_closed(self, event: Any) -> None:
        inst_id = self._event_get(event, "instrument_id", None)
        target_inst = inst_id or self._archetype_config.instrument_id
        inst_key = str(target_inst)
        self._tracked_signed_qty_by_inst.pop(inst_key, None)
        self._safe_exit_machine.on_position_closed(target_inst)
        self._active_entry_orders_by_inst.pop(inst_key, None)
        actor = self._resolve_telemetry_actor()
        if actor is not None and event is not None and hasattr(actor, "on_position_closed"):
            actor.on_position_closed(event)
        backend = getattr(actor, "_plan_gate_backend", None) if actor is not None else None
        if (
            backend is not None
            and getattr(backend, "reentry_policy", None) is ReentryPolicy.SINGLE_CYCLE
            and (inst_id is None or str(inst_id) == str(self._archetype_config.instrument_id))
            and self._open_position_signed_qty(target_inst) == Decimal(0)
        ):
            self._exit_only_mode = True
        if inst_id is None or str(inst_id) == str(self._archetype_config.instrument_id):
            if self._open_position_signed_qty(target_inst) == Decimal(0):
                self._stop_price = None
                inst_cids = list(self._active_protective_stops_by_inst.pop(str(target_inst), ()))
                for old_scid in inst_cids:
                    self._stop_orders_by_cid.pop(old_scid, None)
                    self._stop_qty_by_cid.pop(old_scid, None)
                    self._stop_price_by_cid.pop(old_scid, None)
                    self._unconfirmed_stop_cids.discard(old_scid)
                    self._stop_submitted_bar_seq_by_cid.pop(old_scid, None)
            self._trailing_stop_price = None
            self._peak_favorable_price = None
            self._armed_entry_signal = None
            self._pending_thesis_exit = False
            self._entry_filled_qty = 0.0
            self._pending_protective_stop_sync = None
            self._deferred_protective_stop_submission = None
            self._deferred_protective_stop_groups.clear()
            self._deferred_protective_stop_by_cid.clear()
            self._clear_pending_stop_timers(inst_key)

    def _current_tightest_stop_price(
        self, instrument_id: InstrumentId | None = None
    ) -> Decimal | None:
        target_inst = instrument_id or self._archetype_config.instrument_id
        candidates: List[Decimal] = []
        if (
            self._risk_envelope is not None
            and self._risk_envelope.initial_stop_price > Decimal(0)
        ):
            candidates.append(self._risk_envelope.initial_stop_price)
        elif (
            getattr(self._archetype_config, "_plan_initial_stop_price", None) is not None
            and self._archetype_config._plan_initial_stop_price > Decimal(0)
        ):
            candidates.append(self._archetype_config._plan_initial_stop_price)
        if self._trailing_stop_price is not None and self._trailing_stop_price > 0.0:
            candidates.append(Decimal(f"{self._trailing_stop_price:.4f}"))
        if self._stop_price is not None and self._stop_price > 0.0:
            candidates.append(Decimal(f"{self._stop_price:.4f}"))
        for stop_order in self._get_open_protective_stop_orders(target_inst):
            cid = str(getattr(stop_order, "client_order_id", "") or "")
            tracked_px = self._stop_price_by_cid.get(cid, 0.0)
            if tracked_px > 0.0:
                candidates.append(Decimal(f"{tracked_px:.4f}"))
            trig_px = getattr(stop_order, "trigger_price", None)
            if trig_px is not None:
                trig_dec = (
                    Decimal(str(trig_px.as_decimal()))
                    if hasattr(trig_px, "as_decimal")
                    else _to_decimal(trig_px, "0")
                )
                if trig_dec > Decimal(0):
                    candidates.append(trig_dec)
        if not candidates:
            return None
        if self._archetype_config.plan_side == PlanSide.LONG:
            return max(candidates)
        return min(candidates)

    def _replace_protective_stop_price(
        self,
        new_stop_price: float,
        instrument_id: InstrumentId | None = None,
    ) -> str | None:
        target_inst = instrument_id or self._archetype_config.instrument_id
        inst_key = str(target_inst)
        if self._safe_exit_machine.is_active_for(target_inst):
            return None
        sym = self._symbol_from_instrument_id(target_inst)
        open_stops = self._get_open_protective_stop_orders(target_inst)
        signed_pos = self._open_position_signed_qty(target_inst)
        abs_pos = abs(signed_pos)
        if (
            abs_pos <= Decimal(0)
            and (
                instrument_id is None
                or str(instrument_id) == str(self._archetype_config.instrument_id)
            )
            and self._entry_filled_qty > 0.0
        ):
            abs_pos = Decimal(f"{self._entry_filled_qty:.6f}")
        if not open_stops and (abs_pos <= Decimal(0) or not self._should_submit_protective_stop()):
            return None

        desired_qty = abs_pos
        if desired_qty <= Decimal(0) and open_stops:
            first_cid = str(getattr(open_stops[0], "client_order_id", "") or "")
            desired_qty = self._stop_qty_by_cid.get(
                first_cid,
                _to_decimal(getattr(open_stops[0], "quantity", 0), "0"),
            )
        if desired_qty <= Decimal(0) and self._protective_stop_qty > 0.0:
            desired_qty = Decimal(f"{self._protective_stop_qty:.6f}")
        if desired_qty <= Decimal(0):
            return None

        # Keep trailing stop ratchets strictly outside the current market to avoid in-the-market modify rejections.
        latest_px = self._resolve_latest_market_price(target_inst)
        if self._last_exec_bar_ts_ns >= self._last_bar_ts_ns and self._last_exec_close > 0.0:
            bar_close_px = float(self._last_exec_close)
        elif self._closes:
            bar_close_px = float(self._closes[-1])
        else:
            bar_close_px = float(self._last_exec_close or 0.0)
        tick = float(self._resolve_tick_size(target_inst))
        fmt_new_stop = float(self._format_price(new_stop_price, target_inst).as_double())
        is_long_pos = (
            signed_pos > Decimal(0)
            if signed_pos != Decimal(0)
            else self._archetype_config.plan_side == PlanSide.LONG
        )
        if latest_px > 0.0 and bar_close_px > 0.0:
            market_px = min(latest_px, bar_close_px) if is_long_pos else max(latest_px, bar_close_px)
        else:
            market_px = max(latest_px, bar_close_px)
        existing_stop_prices = [
            float(self._stop_price_by_cid.get(str(getattr(s, "client_order_id", "") or ""), 0.0) or 0.0)
            for s in open_stops
        ]
        if self._stop_price is not None and self._stop_price > 0.0:
            existing_stop_prices.append(float(self._stop_price))
        pos_stop_prices = [p for p in existing_stop_prices if p > 0.0]
        if market_px > tick:
            if is_long_pos and fmt_new_stop >= market_px - 1e-9:
                max_admissible = float(self._format_price(market_px - tick, target_inst).as_double())
                cur_venue_stop = max(pos_stop_prices) if pos_stop_prices else 0.0
                if max_admissible <= 0.0 or (cur_venue_stop > 0.0 and max_admissible <= cur_venue_stop + 1e-9):
                    return None
                new_stop_price = max_admissible
            elif not is_long_pos and fmt_new_stop <= market_px + 1e-9:
                min_admissible = float(self._format_price(market_px + tick, target_inst).as_double())
                cur_venue_stop = min(pos_stop_prices) if pos_stop_prices else 0.0
                if cur_venue_stop > 0.0 and min_admissible >= cur_venue_stop - 1e-9:
                    return None
                new_stop_price = min_admissible

        if len(open_stops) == 1:
            existing_stop = open_stops[0]
            existing_cid = str(getattr(existing_stop, "client_order_id", "") or "")
            if self._is_stop_order_unconfirmed_submitted(existing_stop):
                pending_qty = (
                    max(
                        float(desired_qty),
                        float(self._pending_protective_stop_sync[0]),
                    )
                    if self._pending_protective_stop_sync is not None
                    else float(desired_qty)
                )
                self._pending_protective_stop_sync = (
                    pending_qty,
                    float(new_stop_price),
                )
                self._stop_price = float(new_stop_price)
                if existing_cid:
                    self._notify_stop_leg_replaced(
                        sym,
                        existing_cid,
                        f"deferred-replace-{existing_cid}",
                        new_covered_qty=Decimal(f"{pending_qty:.6f}"),
                        stop_price=float(new_stop_price),
                        status="REPLACING",
                    )
                return existing_cid
            return self._apply_atomic_protective_stop_modify(
                existing_stop,
                target_qty=desired_qty,
                target_stop_px=float(new_stop_price),
                instrument_id=target_inst,
            )

        entry_side = self._infer_entry_side_for_position(signed_pos)
        replacement_stop = None
        stop_qty_obj = None
        try:
            stop_qty_obj = self._format_quantity(desired_qty, target_inst)
            replacement_stop = self._build_protective_stop_order(
                instrument_id=target_inst,
                entry_side=entry_side,
                quantity=stop_qty_obj,
                stop_loss_price=float(new_stop_price),
                parent_entry_cid=f"rollover-{sym}",
            )
        except Exception as exc:
            logger.error(
                "Protective stop replacement construction failed for %s: %s",
                target_inst,
                exc,
            )
            replacement_stop = None
        if replacement_stop is None or stop_qty_obj is None:
            if open_stops:
                logger.error(
                    "Protective stop replacement build returned None for %s while %d live stop(s) remain active; preserving existing protection",
                    target_inst,
                    len(open_stops),
                )
                return None
            self._active_protective_stops_by_inst[inst_key] = []
            if desired_qty > Decimal(0):
                self._fail_closed_unprotected_position(
                    target_inst=target_inst,
                    cid=None,
                    reason="PROTECTIVE_STOP_REPLACE_BUILD_FAILED",
                    pos_qty=desired_qty,
                    reference_price=float(new_stop_price),
                )
            return None

        planned_new_cid = str(replacement_stop.client_order_id)
        old_cids_for_replace: List[str] = []
        old_stop_by_cid: Dict[str, Any] = {}
        for old_stop in open_stops:
            old_cid = str(getattr(old_stop, "client_order_id", "") or "")
            if not old_cid or old_cid == planned_new_cid:
                continue
            old_cids_for_replace.append(old_cid)
            old_stop_by_cid[old_cid] = old_stop
            self._notify_stop_leg_replaced(
                sym,
                old_cid,
                planned_new_cid,
                new_covered_qty=desired_qty,
                stop_price=float(new_stop_price),
                status="REPLACING",
            )
            self._remove_tracked_stop_cid(old_cid, target_inst)
            cached_old = self._lookup_order_in_cache(old_stop) or self._lookup_order_in_cache(old_cid)
            if cached_old is None or (
                not bool(getattr(cached_old, "is_closed", True))
                and self._normalized_order_status(cached_old) != "PENDING_CANCEL"
            ):
                self._cancel_single_order_safely(old_stop)

        still_open_old_cids = self._collect_still_open_stop_cids(
            inst_key, old_cids_for_replace, old_stop_by_cid
        )
        if still_open_old_cids:
            return self._register_deferred_protective_stop_group(
                target_inst=target_inst,
                still_open_cids=still_open_old_cids,
                target_qty=desired_qty,
                target_stop_px=float(new_stop_price),
                planned_new_cid=planned_new_cid,
                parent_entry_cid=f"rollover-{sym}",
            )

        new_stop_cid: str | None = None
        try:
            new_stop_cid = self._register_and_submit_protective_stop_order(
                replacement_stop,
                target_inst,
                stop_qty_obj,
                stop_loss_price=float(new_stop_price),
            )
        except Exception as exc:
            logger.error(
                "Protective stop replacement submission failed for %s: %s",
                target_inst,
                exc,
            )
            new_stop_cid = None

        if not new_stop_cid:
            self._active_protective_stops_by_inst[inst_key] = []
            if desired_qty > Decimal(0):
                self._fail_closed_unprotected_position(
                    target_inst=target_inst,
                    cid=old_cids_for_replace[-1] if old_cids_for_replace else None,
                    reason="PROTECTIVE_STOP_REPLACE_SUBMISSION_FAILED",
                    pos_qty=desired_qty,
                    reference_price=float(new_stop_price),
                )
            return None

        ref_old_cid = old_cids_for_replace[-1] if old_cids_for_replace else new_stop_cid
        self._notify_stop_leg_replaced(
            sym,
            ref_old_cid,
            new_stop_cid,
            new_covered_qty=desired_qty,
            stop_price=float(new_stop_price),
            status="ACTIVE",
        )
        self._active_protective_stops_by_inst[inst_key] = [new_stop_cid]
        return new_stop_cid

    def apply_renewed_plan_item(
        self,
        new_item: PlanItemContract,
        *,
        enforce_monotonic_stop: bool = True,
    ) -> PlanRiskEnvelope:
        """
        Applies a `RENEWED_ACTIVE` `PlanItemContract` in-place while enforcing monotonic
        stop-loss tightening when holding open exposure or preserving prior active stops
        (`new_stop >= current_stop` for LONG, `new_stop <= current_stop` for SHORT),
        and resets stale stops when flat (`enforce_monotonic_stop=False`).
        """
        cfg = self._archetype_config
        new_cfg = new_item.strategy_config
        new_env = new_item.risk_envelope

        if str(cfg.bar_timeframe) != str(new_cfg.bar_timeframe):
            raise ValueError(
                f"Cannot apply renewed plan item with changed bar_timeframe "
                f"({cfg.bar_timeframe} -> {new_cfg.bar_timeframe}); instantiate fresh strategy"
            )

        has_open_exposure = (
            self._open_position_signed_qty(cfg.instrument_id) != Decimal(0)
        ) or bool(self._get_open_protective_stop_orders(cfg.instrument_id))
        if has_open_exposure and cfg.plan_side != new_env.side:
            raise ValueError(
                f"Cannot flip plan_side ({cfg.plan_side.value} -> {new_env.side.value}) "
                f"on {cfg.instrument_id} while holding open exposure"
            )
        proposed_stop_dec = new_env.initial_stop_price
        if enforce_monotonic_stop or has_open_exposure:
            current_stop_dec = self._current_tightest_stop_price(cfg.instrument_id)
            if current_stop_dec is not None and current_stop_dec > Decimal(0):
                if new_env.side == PlanSide.LONG:
                    tightened_stop_dec = max(current_stop_dec, proposed_stop_dec)
                else:
                    tightened_stop_dec = min(current_stop_dec, proposed_stop_dec)
            else:
                tightened_stop_dec = proposed_stop_dec
        else:
            current_stop_dec = None
            tightened_stop_dec = proposed_stop_dec
            self._stop_price = None
            self._trailing_stop_price = None
            self._peak_favorable_price = None

        renewed_tp = self._clear_crossed_take_profit(
            new_env.side, tightened_stop_dec, new_env.take_profit_price
        )
        renewed_env = replace(
            new_env,
            initial_stop_price=tightened_stop_dec,
            take_profit_price=renewed_tp,
        )

        cfg.archetype_contract = new_cfg
        cfg.lookback_window = new_cfg.lookback_window
        cfg.fast_window = new_cfg.fast_window
        cfg.slow_window = new_cfg.slow_window
        cfg.entry_quantile_threshold = new_cfg.entry_quantile_threshold
        cfg.exit_quantile_threshold = new_cfg.exit_quantile_threshold
        cfg.atr_stop_multiplier = new_cfg.atr_stop_multiplier
        cfg.trade_qty = renewed_env.target_qty
        cfg.plan_side = renewed_env.side
        cfg._plan_risk_envelope = renewed_env
        cfg._plan_initial_stop_price = tightened_stop_dec
        cfg._plan_max_risk_budget_usd = renewed_env.max_risk_budget_usd
        cfg._plan_daily_atr_14 = new_item.daily_atr_14 or renewed_env.daily_atr_14
        cfg._plan_item_id = str(new_item.item_id)
        cfg._plan_id = str(new_item.plan_id)
        if hasattr(self, "_plan_item_id"):
            self._plan_item_id = str(new_item.item_id)
        if hasattr(self, "_plan_id"):
            self._plan_id = str(new_item.plan_id)
        renewed_exec_spec = new_item.execution_spec or renewed_env.execution_spec
        cfg._execution_spec = renewed_exec_spec
        cfg.exec_algorithm_id = COLLARED_TWAP_EXEC_ALGORITHM_ID if renewed_exec_spec.exec_algorithm == ExecAlgorithm.COLLARED_TWAP else None

        self._risk_envelope = renewed_env
        self._exit_only_mode = False
        self._thesis_invalidated = False
        self._pending_thesis_exit = False
        if not has_open_exposure:
            self._entry_filled_qty = 0.0
            self._pending_protective_stop_sync = None
            self._deferred_protective_stop_submission = None
            self._deferred_protective_stop_groups.clear()
            self._deferred_protective_stop_by_cid.clear()
            self._clear_pending_stop_timers(str(cfg.instrument_id))
            self._safe_exit_machine.reset_cancel_retries(self._symbol_from_instrument_id(cfg.instrument_id))
            self._active_protective_stops_by_inst.pop(str(cfg.instrument_id), None)

        tightened_float = float(tightened_stop_dec)
        if self._trailing_stop_price is not None:
            if cfg.plan_side == PlanSide.LONG:
                self._trailing_stop_price = max(self._trailing_stop_price, tightened_float)
            else:
                self._trailing_stop_price = min(self._trailing_stop_price, tightened_float)
        elif self._open_position_signed_qty(cfg.instrument_id) != Decimal(0):
            self._trailing_stop_price = tightened_float

        if (
            current_stop_dec is None
            or (cfg.plan_side == PlanSide.LONG and tightened_stop_dec > current_stop_dec)
            or (cfg.plan_side == PlanSide.SHORT and tightened_stop_dec < current_stop_dec)
        ):
            if self._get_open_protective_stop_orders(cfg.instrument_id):
                self._replace_protective_stop_price(tightened_float, cfg.instrument_id)

        return renewed_env

    def enter_carry_over_exit_only_mode(self) -> None:
        """
        Transitions the strategy into `CARRY_OVER_EXIT_ONLY` mode: blocks new entries
        while keeping protective stops, trailing stop ratchets, and exit signals active.
        """
        self._exit_only_mode = True
        self._thesis_invalidated = False
        self._pending_thesis_exit = False

    def _apply_plan_sync_stop_delta(self, target_stop: Decimal) -> None:
        cfg = self._archetype_config
        cur_stop = self._current_tightest_stop_price(cfg.instrument_id)
        is_tighter = cur_stop is None or (
            target_stop > cur_stop if cfg.plan_side == PlanSide.LONG else target_stop < cur_stop
        )
        if not is_tighter:
            return
        stop_f = float(target_stop)
        self._stop_price = stop_f
        self._trailing_stop_price = stop_f
        if self._risk_envelope is not None:
            self._risk_envelope = replace(self._risk_envelope, initial_stop_price=target_stop)
        if self._get_open_protective_stop_orders(cfg.instrument_id):
            self._replace_protective_stop_price(stop_f, cfg.instrument_id)

    def _apply_plan_sync_delta_on_owner_thread(self, delta: PlanItemSyncDelta) -> None:
        status_norm = str(delta.status or "").strip().upper()
        if status_norm in ("CANCELLED", "EXPIRED", "CLOSED") or delta.approved_qty_cap <= Decimal(0):
            self._exit_only_mode = True
            self._armed_entry_signal = None
            self._cancel_open_entry_orders_for_symbol(self._archetype_config.instrument_id)
        stop_px = delta.current_stop_price
        if stop_px is not None and stop_px > Decimal(0):
            self._apply_plan_sync_stop_delta(stop_px)

    def on_plan_item_sync_delta(self, delta: PlanItemSyncDelta) -> None:
        """Apply incremental `nautilus_plan_gate_sync` cancel or stop-ratchet deltas on the owner thread."""
        if delta.symbol.strip().upper() != self._symbol_from_instrument_id():
            return
        owner_loop = getattr(self, "_owner_loop", None)
        if not self._is_owner_thread() and owner_loop is not None and not owner_loop.is_closed():
            owner_loop.call_soon_threadsafe(self._apply_plan_sync_delta_on_owner_thread, delta)
            return
        self._apply_plan_sync_delta_on_owner_thread(delta)

    def trigger_thesis_invalidated_exit(
        self,
        reference_price: float | None = None,
        *,
        execute_immediately: bool = True,
        reason_tag: str = "THESIS_INVALIDATED_EXIT",
    ) -> str | None:
        """
        Transitions the strategy into `THESIS_INVALIDATED_EXIT` mode and triggers
        Two-Phase Safe Exit (`begin_safe_exit` -> cancel old stop leg -> submit `reduce_only=True` exit).
        """
        self._exit_only_mode = True
        self._thesis_invalidated = True
        self._pending_thesis_exit = True
        self._pending_thesis_exit_reason = str(reason_tag or "THESIS_INVALIDATED_EXIT")
        target_inst = self._archetype_config.instrument_id
        sym = self._symbol_from_instrument_id(target_inst)

        if not execute_immediately or not self._is_owner_thread():
            if self._is_owner_thread():
                self._schedule_rth_open_thesis_exit_timer()
            else:
                owner_loop = getattr(self, "_owner_loop", None)
                if owner_loop is not None and not owner_loop.is_closed():
                    try:
                        owner_loop.call_soon_threadsafe(
                            lambda: self.trigger_thesis_invalidated_exit(
                                reference_price=reference_price,
                                execute_immediately=execute_immediately,
                                reason_tag=reason_tag,
                            )
                        )
                    except Exception as exc:
                        logger.error("Failed dispatching thesis-invalidated exit for %s: %s", sym, exc)
                        self._latch_strategy_entry_freeze(symbol=sym, reason=f"THESIS_EXIT_DISPATCH_FAILED:{sym}:{exc}", alert_event_type="THESIS_EXIT_DISPATCH_FAILED")
            return None

        signed_pos = self._open_position_signed_qty(target_inst)
        open_stops = self._get_open_protective_stop_orders(target_inst)
        if signed_pos == Decimal(0) and not open_stops:
            return None

        self._governance.begin_safe_exit(sym)

        eff_ref = (
            float(reference_price)
            if reference_price is not None and float(reference_price) > 0.0
            else (float(self._closes[-1]) if self._closes else 0.0)
        )
        if eff_ref <= 0.0 and self._risk_envelope is not None:
            env_ref = _to_decimal(getattr(self._risk_envelope, "reference_price", None), "0")
            if env_ref > Decimal(0):
                eff_ref = float(env_ref)
            elif self._risk_envelope.target_qty > Decimal(0):
                eff_ref = float(
                    self._risk_envelope.target_notional_usd / self._risk_envelope.target_qty
                )

        exit_cid = self._submit_plan_gated_exit(
            reference_price=eff_ref,
            reason_tag=self._pending_thesis_exit_reason,
            instrument_id=target_inst,
            signal_tags=["THESIS_INVALIDATED_EXIT"],
        )
        if exit_cid:
            self._pending_thesis_exit = False
        return exit_cid

    def _check_and_execute_pending_thesis_exit_at_price(
        self, reference_price: float = 0.0
    ) -> bool:
        if self._is_owner_thread():
            self._flush_cross_thread_orders()
        if not self._thesis_invalidated:
            return False
        target_inst = self._archetype_config.instrument_id
        if (
            self._pending_thesis_exit
            and not self._safe_exit_machine.is_active_for(target_inst)
        ):
            signed_pos = self._open_position_signed_qty(target_inst)
            open_stops = self._get_open_protective_stop_orders(target_inst)
            if signed_pos != Decimal(0) or open_stops:
                self.trigger_thesis_invalidated_exit(
                    reference_price=reference_price if reference_price > 0.0 else None,
                    execute_immediately=True,
                    reason_tag=self._pending_thesis_exit_reason,
                )
        return True

    def _check_and_execute_pending_thesis_exit(self, bar: Bar) -> bool:
        """Executes any pending `THESIS_INVALIDATED_EXIT` on the incoming RTH bar if not already exited."""
        close_px = float(bar.close.as_double()) if hasattr(bar, "close") else 0.0
        return self._check_and_execute_pending_thesis_exit_at_price(close_px)

    def _submit_plan_gated_entry(
        self,
        order_side: OrderSide,
        reference_price: float,
        atr: float,
        limit_price: float | None = None,
        quantity: Decimal | float | None = None,
        instrument_id: InstrumentId | None = None,
        stop_loss_price: float | None = None,
        tags: List[str] | None = None,
    ) -> str:
        """Creates and submits a collared `LimitOrder` entry routed via `CollaredTwap` / `PreTradeRiskGate`."""
        target_inst = instrument_id or self._archetype_config.instrument_id
        try:
            ref_val = float(reference_price)
            atr_val = float(atr)
        except (TypeError, ValueError):
            return ""
        if not math.isfinite(ref_val) or ref_val <= 0.0:
            return ""
        if not math.isfinite(atr_val) or atr_val < 0.0:
            atr = 0.0
        if limit_price is not None:
            try:
                lp_val = float(limit_price)
                if not math.isfinite(lp_val) or lp_val <= 0.0:
                    limit_price = None
            except (TypeError, ValueError):
                limit_price = None
        if stop_loss_price is not None:
            try:
                sp_val = float(stop_loss_price)
                if not math.isfinite(sp_val) or sp_val <= 0.0:
                    stop_loss_price = None
            except (TypeError, ValueError):
                stop_loss_price = None
        if (
            self._in_warmup
            or self._exit_only_mode
            or self._thesis_invalidated
            or self._is_instrument_halted(target_inst)
            or self._is_entry_past_valid_until()
        ):
            return ""
        if (
            self._last_stop_exit_ts_ns > 0
            and self._last_bar_ts_ns > 0
            and self._last_bar_ts_ns <= self._last_stop_exit_ts_ns
        ):
            return ""
        delay_bars = int(getattr(self._archetype_config, "execution_delay_bars", 0) or 0)
        if delay_bars > 0 and not self._flushing_delayed_orders:
            self._delayed_order_queue.append(
                {
                    "due_bar_seq": self._post_warmup_bar_seq + delay_bars,
                    "action": "entry",
                    "kwargs": {
                        "order_side": order_side,
                        "reference_price": reference_price,
                        "atr": atr,
                        "limit_price": limit_price,
                        "quantity": quantity,
                        "instrument_id": instrument_id,
                        "stop_loss_price": stop_loss_price,
                        "tags": list(tags) if tags is not None else None,
                    },
                }
            )
            return f"DELAYED-ENTRY-{self._post_warmup_bar_seq + delay_bars}"
        raw_qty_val = (
            quantity if quantity is not None else self._archetype_config.trade_qty
        )
        if self._has_explicit_plan_atr():
            eff_daily_atr = self._resolve_daily_atr_14(reference_price)
        elif float(atr) > 0.0:
            eff_daily_atr = float(atr)
        elif bool(self._archetype_config.use_limit_orders):
            eff_daily_atr = self._resolve_daily_atr_14(reference_price)
        else:
            eff_daily_atr = 0.0
        if (
            stop_loss_price is None
            and self._should_submit_protective_stop()
            and self._risk_envelope is not None
            and self._risk_envelope.initial_stop_price > Decimal(0)
        ):
            atr_mult = float(
                _to_decimal(
                    getattr(self._archetype_config, "atr_stop_multiplier", None),
                    "2.0",
                )
            )
            derived_stop = self._resolve_protective_stop_price(
                reference_price=reference_price,
                raw_stop_price=None,
                side=order_side,
                raw_stop_distance=(eff_daily_atr * atr_mult if eff_daily_atr > 0.0 else None),
                instrument_id=target_inst,
            )
            if math.isfinite(derived_stop) and derived_stop > 0.0:
                stop_loss_price = float(derived_stop)
        if self._risk_envelope is not None and reference_price > 0.0:
            plan_ref_dec = (
                self._risk_envelope.target_notional_usd
                / self._risk_envelope.target_qty
                if self._risk_envelope.target_qty > Decimal(0)
                and self._risk_envelope.target_notional_usd > Decimal(0)
                else self._risk_envelope.reference_price
            )
            plan_ref_px = float(plan_ref_dec)
            plan_stop_px = float(self._risk_envelope.initial_stop_price)
            if (
                stop_loss_price is not None
                and plan_stop_px > 0.0
                and abs(float(stop_loss_price) - plan_stop_px) <= 1e-4
                and (
                    (order_side == OrderSide.BUY and float(stop_loss_price) >= reference_price)
                    or (order_side == OrderSide.SELL and float(stop_loss_price) <= reference_price)
                )
            ):
                atr_mult = float(
                    _to_decimal(
                        getattr(self._archetype_config, "atr_stop_multiplier", None),
                        "2",
                    )
                )
                atr_dist = eff_daily_atr * max(atr_mult, 1.0)
                plan_dist = (
                    abs(plan_ref_px - plan_stop_px)
                    if plan_ref_px > 0.0 and abs(plan_ref_px - plan_stop_px) > 0.0
                    else atr_dist
                )
                eff_dist = (
                    min(atr_dist, plan_dist)
                    if (atr_dist > 0.0 and plan_dist > 0.0)
                    else max(atr_dist, plan_dist)
                )
                if eff_dist > 0.0:
                    stop_loss_price = (
                        max(0.0001, reference_price - eff_dist)
                        if order_side == OrderSide.BUY
                        else reference_price + eff_dist
                    )
            raw_qty_dec = _to_decimal(raw_qty_val, "0")
            max_risk_usd = float(self._risk_envelope.max_risk_budget_usd)
            if (
                plan_stop_px > 0.0
                and stop_loss_price is not None
                and float(stop_loss_price) > 0.0
            ):
                ref_dec = Decimal(f"{reference_price:.6f}")
                plan_stop_dec = self._risk_envelope.initial_stop_price
                if order_side == OrderSide.BUY:
                    raw_floor_dec: Decimal | None = None
                    if ref_dec > plan_stop_dec:
                        raw_floor_dec = plan_stop_dec
                    elif plan_ref_dec > plan_stop_dec:
                        raw_floor_dec = max(
                            Decimal("0.01"),
                            ref_dec - (plan_ref_dec - plan_stop_dec),
                        )
                    if raw_floor_dec is not None:
                        eff_floor_dec = raw_floor_dec.quantize(
                            Decimal("0.000001"), rounding=ROUND_CEILING
                        )
                        eff_floor = float(eff_floor_dec)
                        if float(stop_loss_price) < eff_floor < reference_price:
                            stop_loss_price = eff_floor
                            if (
                                self._trailing_stop_price is not None
                                and self._trailing_stop_price < float(stop_loss_price)
                            ):
                                self._trailing_stop_price = float(stop_loss_price)
                elif order_side == OrderSide.SELL:
                    raw_ceil_dec: Decimal | None = None
                    if ref_dec < plan_stop_dec:
                        raw_ceil_dec = plan_stop_dec
                    elif Decimal(0) < plan_ref_dec < plan_stop_dec:
                        raw_ceil_dec = ref_dec + (plan_stop_dec - plan_ref_dec)
                    if raw_ceil_dec is not None:
                        eff_ceil_dec = raw_ceil_dec.quantize(
                            Decimal("0.000001"), rounding=ROUND_FLOOR
                        )
                        eff_ceil = float(eff_ceil_dec)
                        if float(stop_loss_price) > eff_ceil > reference_price:
                            stop_loss_price = eff_ceil
                            if (
                                self._trailing_stop_price is not None
                                and self._trailing_stop_price > float(stop_loss_price)
                            ):
                                self._trailing_stop_price = float(stop_loss_price)
            is_coherent_plan_env = (
                plan_ref_px > 0.0
                and plan_stop_px > 0.0
                and (
                    (order_side == OrderSide.BUY and plan_ref_px > plan_stop_px)
                    or (order_side == OrderSide.SELL and plan_stop_px > plan_ref_px)
                )
                and float(self._risk_envelope.target_qty) * abs(plan_ref_px - plan_stop_px)
                <= max_risk_usd + 1.0
            )
            if (
                is_coherent_plan_env
                and plan_ref_px > 0.0
                and raw_qty_dec > Decimal(0)
                and raw_qty_dec <= self._risk_envelope.approved_qty_cap
                and abs(reference_price - plan_ref_px) > 1e-6
            ):
                scaled_qty_int = int(raw_qty_dec)
                max_notional_usd = float(self._risk_envelope.target_notional_usd)
                if (
                    max_notional_usd > 0.0
                    and float(scaled_qty_int) * reference_price > max_notional_usd + 1e-6
                ):
                    notional_capped = int(
                        math.floor((max_notional_usd + 1e-6) / reference_price)
                    )
                    if notional_capped >= 1:
                        scaled_qty_int = min(scaled_qty_int, notional_capped)
                if (
                    stop_loss_price is not None
                    and float(stop_loss_price) > 0.0
                    and max_risk_usd > 0.0
                ):
                    stop_dist_now = abs(reference_price - float(stop_loss_price))
                    if (
                        stop_dist_now > 0.0
                        and float(scaled_qty_int) * stop_dist_now > max_risk_usd + 1e-6
                    ):
                        risk_capped = int(
                            math.floor((max_risk_usd + 1e-6) / stop_dist_now)
                        )
                        if risk_capped >= 1:
                            scaled_qty_int = min(scaled_qty_int, risk_capped)
                if scaled_qty_int < int(raw_qty_dec):
                    raw_qty_val = Decimal(str(scaled_qty_int))
        qty_obj = self._format_quantity(
            raw_qty_val,
            target_inst,
        )
        use_atr_collar = eff_daily_atr > 0.0
        eff_limit = self._resolve_entry_limit_price(
            order_side=order_side,
            reference_price=reference_price,
            atr=eff_daily_atr if use_atr_collar else 0.0,
            limit_price=limit_price,
            instrument_id=target_inst,
        )
        if eff_limit <= 0.0:
            return ""
        limit_px_obj = self._format_price(eff_limit, target_inst)
        env = self._risk_envelope or getattr(
            self._archetype_config, "_plan_risk_envelope", None
        )
        collar = (
            env.collar
            if env is not None and getattr(env, "collar", None) is not None
            else default_limit_collar_for_archetype(self._archetype_config.ARCHETYPE_ID)
        )
        exec_spec = self._resolve_execution_spec()
        signal_ts_ns = max(self._last_exec_bar_ts_ns, self._last_bar_ts_ns)
        if signal_ts_ns <= 0 and self._is_owner_thread():
            try:
                clk = getattr(self, "clock", None) or self._cached_clock
                if clk is not None and hasattr(clk, "timestamp_ns"):
                    signal_ts_ns = int(clk.timestamp_ns() or 0)
            except Exception:
                signal_ts_ns = 0

        twap_horizon = getattr(exec_spec, "twap_horizon_secs", 900) or 900.0
        twap_interval = getattr(exec_spec, "twap_interval_secs", 60) or 60.0
        exec_params: Dict[str, str] = {
            "intent": "ENTRY",
            "reference_price": f"{reference_price:.6f}",
            "worst_limit_price": str(limit_px_obj),
            "limit_collar_pct": str(collar.limit_collar_pct),
            "limit_collar_atr": str(collar.limit_collar_atr),
            "exec_algorithm": exec_spec.exec_algorithm.value,
            "trigger_policy": exec_spec.trigger_policy.value,
            "archetype_id": self._archetype_config.ARCHETYPE_ID.value,
            "horizon_secs": str(float(twap_horizon)),
            "interval_secs": str(float(twap_interval)),
        }
        if use_atr_collar:
            exec_params["daily_atr_14"] = f"{eff_daily_atr:.6f}"
            exec_params["atr"] = f"{eff_daily_atr:.6f}"
        if signal_ts_ns > 0:
            exec_params["signal_ts_ns"] = str(signal_ts_ns)
        if signal_ts_ns > 100_000_000_000_000_000:
            exec_params["evaluation_ts"] = datetime.fromtimestamp(
                signal_ts_ns / 1e9, tz=UTC
            ).isoformat()
        if stop_loss_price is not None:
            exec_params["stop_loss_price"] = f"{float(stop_loss_price):.6f}"
        active_item_id: str | None = getattr(self._archetype_config, "_plan_item_id", None)
        active_plan_id: str | None = getattr(self._archetype_config, "_plan_id", None)
        actor = self._resolve_telemetry_actor()
        backend = getattr(actor, "_plan_gate_backend", None) if actor is not None else None
        if backend is not None and hasattr(backend, "get_plan_item"):
            active_item = backend.get_plan_item(
                self._symbol_from_instrument_id(target_inst)
            )
            if active_item is not None:
                active_item_id = str(active_item.item_id)
                active_plan_id = str(active_item.plan_id)
        if active_item_id:
            exec_params["item_id"] = str(active_item_id)
        if active_plan_id:
            exec_params["plan_id"] = str(active_plan_id)

        if self._should_submit_protective_stop() and (
            stop_loss_price is None
            or not math.isfinite(float(stop_loss_price))
            or float(stop_loss_price) <= 0.0
        ):
            logger.error(
                "Refusing unprotected entry order for %s: missing/non-positive protective stop_loss_price=%r",
                target_inst,
                stop_loss_price,
            )
            return ""
        eff_exec_algo_id = (
            COLLARED_TWAP_EXEC_ALGORITHM_ID
            if exec_spec.exec_algorithm == ExecAlgorithm.COLLARED_TWAP
            and self._archetype_config.exec_algorithm_id is not None
            else (
                None
                if exec_spec.exec_algorithm == ExecAlgorithm.DIRECT_COLLARED_LIMIT
                else self._archetype_config.exec_algorithm_id
            )
        )
        order_factory = self._get_order_factory()
        order = order_factory.limit(
            instrument_id=target_inst,
            order_side=order_side,
            quantity=qty_obj,
            price=limit_px_obj,
            time_in_force=TimeInForce.DAY,
            reduce_only=False,
            exec_algorithm_id=eff_exec_algo_id,
            exec_algorithm_params=exec_params,
            tags=tags,
        )

        cid = str(order.client_order_id)
        initial_pos_qty_dec = abs(self._open_position_signed_qty(target_inst))
        target_qty_dec = (
            Decimal(str(qty_obj.as_decimal()))
            if hasattr(qty_obj, "as_decimal")
            else _to_decimal(qty_obj, "0")
        )
        if (
            self._should_submit_protective_stop()
            and stop_loss_price is not None
            and stop_loss_price > 0.0
        ):
            self._pending_protective_stops[cid] = {
                "instrument_id": target_inst,
                "entry_side": order_side,
                "quantity": qty_obj,
                "target_qty_dec": target_qty_dec,
                "covered_qty_dec": Decimal(0),
                "initial_pos_qty_dec": initial_pos_qty_dec,
                "stop_loss_price": float(stop_loss_price),
                "parent_entry_cid": cid,
            }

        self._order_side_by_cid[cid] = (str(target_inst), order_side)
        self._active_entry_orders_by_inst[str(target_inst)] = {
            "cid": cid,
            "order": order,
            "instrument_id": target_inst,
            "submitted_bar_seq": self._post_warmup_bar_seq,
            "target_qty_dec": target_qty_dec,
            "filled_qty_dec": Decimal(0),
        }
        self._submitted_order_ids.append(cid)
        tca_reg = self._resolve_tca_registry()
        if tca_reg is not None:
            try:
                now_ns = self._capture_clock_ns()
                cache = getattr(self, "cache", None)
                snap = capture_top_of_book(cache, target_inst, now_ns=now_ns)
                armed_raw = getattr(self, "_armed_entry_signal", None)
                armed_ts_ns = (
                    int(armed_raw["armed_ts_ns"])
                    if isinstance(armed_raw, Mapping) and armed_raw.get("armed_ts_ns")
                    else None
                )
                limit_dec = (
                    limit_px_obj.as_decimal()
                    if hasattr(limit_px_obj, "as_decimal")
                    else Decimal(str(limit_px_obj))
                )
                ref_dec = Decimal(f"{reference_price:.6f}") if reference_price > 0.0 else None
                tca_reg.record_decision(
                    cid,
                    DecisionTcaContext(
                        signal_ts_ns=signal_ts_ns if signal_ts_ns > 0 else (now_ns or None),
                        armed_ts_ns=armed_ts_ns,
                        decision_bid=snap.bid_px if snap is not None else None,
                        decision_ask=snap.ask_px if snap is not None else None,
                        decision_mid=snap.mid_px if snap is not None else None,
                        decision_spread_bps=snap.spread_bps if snap is not None else None,
                        decision_quote_ts_ns=snap.quote_ts_ns if snap is not None else None,
                        reference_price=ref_dec,
                        intent="ENTRY",
                        plan_id=str(active_plan_id) if active_plan_id else None,
                        plan_item_id=str(active_item_id) if active_item_id else None,
                        archetype_id=self._archetype_config.ARCHETYPE_ID.value,
                        exec_algorithm=exec_spec.exec_algorithm.value,
                        trigger_policy=exec_spec.trigger_policy.value,
                        parent_original_qty=target_qty_dec,
                        order_type="LIMIT",
                        limit_price=limit_dec,
                    ),
                )
                if eff_exec_algo_id is None:
                    tca_reg.record_arrival(
                        cid,
                        build_arrival_context_from_cache(
                            cache,
                            target_inst,
                            now_ns=now_ns or signal_ts_ns,
                            side=order_side,
                            order_type="LIMIT",
                            limit_price=limit_dec,
                        ),
                    )
            except Exception as exc:
                logger.warning(
                    "Best-effort entry TCA recording failed for %s (%s): %s",
                    target_inst,
                    cid,
                    exc,
                )
        self._submit_order_safely(order)

        live_order = order
        if self._is_trader_registered():
            try:
                cached = self.cache.order(order.client_order_id)
                if cached is not None:
                    live_order = cached
            except (AttributeError, KeyError, RuntimeError) as exc:
                logger.debug("Entry order post-submit cache lookup skipped (%s): %s", cid, exc)
        status_str = self._normalized_order_status(live_order)
        is_denied_or_rejected = self._is_order_denied_or_rejected(cid)
        if is_denied_or_rejected or status_str in (
            "DENIED",
            "REJECTED",
            "CANCELED",
            "EXPIRED",
            "FILLED",
        ):
            self._active_entry_orders_by_inst.pop(str(target_inst), None)
        if is_denied_or_rejected and (cid, "DENIED") not in self._processed_terminal_events and (cid, "REJECTED") not in self._processed_terminal_events:
            self.on_order_denied(live_order)

        if cid in self._pending_protective_stops:
            if is_denied_or_rejected or status_str in (
                "DENIED",
                "REJECTED",
                "CANCELED",
                "EXPIRED",
            ):
                self._pending_protective_stops.pop(cid, None)
            else:
                spec = self._pending_protective_stops.get(cid)
                covered_qty_dec = (
                    _to_decimal(spec.get("covered_qty_dec"), "0")
                    if spec is not None
                    else Decimal(0)
                )
                order_filled_qty = _to_decimal(
                    getattr(live_order, "filled_qty", 0), "0"
                )
                current_pos_qty_dec = abs(self._open_position_signed_qty(target_inst))
                pos_delta_dec = max(
                    Decimal(0), current_pos_qty_dec - initial_pos_qty_dec
                )
                if spec is not None and covered_qty_dec == Decimal(0) and (
                    status_str == "FILLED"
                    or order_filled_qty > Decimal(0)
                    or pos_delta_dec > Decimal(0)
                ):
                    target_qty_dec = _to_decimal(spec.get("target_qty_dec"), "0")
                    effective_fill_dec = (
                        order_filled_qty
                        if order_filled_qty > Decimal(0)
                        else (
                            pos_delta_dec
                            if pos_delta_dec > Decimal(0)
                            else target_qty_dec
                        )
                    )
                    sync_fill_px = self._extract_price_float(
                        getattr(live_order, "avg_px", None)
                    )
                    sync_fill_ts_ns = int(
                        getattr(live_order, "ts_last", 0)
                        or getattr(live_order, "ts_init", 0)
                        or 0
                    )
                    synced_stop_cid = self._sync_protective_stop_for_entry_fill(
                        spec=spec,
                        new_covered_dec=effective_fill_dec,
                        fill_price=sync_fill_px if sync_fill_px > 0.0 else None,
                        fill_ts_ns=sync_fill_ts_ns if sync_fill_ts_ns > 0 else None,
                    )
                    if synced_stop_cid is not None:
                        spec["covered_qty_dec"] = effective_fill_dec
                        if (
                            status_str == "FILLED"
                            or target_qty_dec <= Decimal(0)
                            or effective_fill_dec >= target_qty_dec
                        ):
                            self._pending_protective_stops.pop(cid, None)

        return cid

    def _submit_entry(
        self,
        order_side: OrderSide | None = None,
        reference_price: float | None = None,
        atr: float | None = None,
        limit_price: float | None = None,
        quantity: Decimal | float | None = None,
        instrument_id: InstrumentId | None = None,
        stop_loss_price: float | None = None,
        tags: List[str] | None = None,
        **kwargs: Any,
    ) -> str:
        target_inst = instrument_id or self._archetype_config.instrument_id
        if self._is_instrument_halted(target_inst):
            return ""
        resolved_side = order_side or (
            OrderSide.BUY
            if self._archetype_config.plan_side == PlanSide.LONG
            else OrderSide.SELL
        )
        raw_ref = (
            reference_price
            if reference_price is not None
            else (
                kwargs.get("price")
                if kwargs.get("price") is not None
                else (
                    kwargs.get("entry_price")
                    if kwargs.get("entry_price") is not None
                    else (self._closes[-1] if self._closes else None)
                )
            )
        )
        if raw_ref is None and self._risk_envelope is not None:
            env_ref = _to_decimal(
                getattr(self._risk_envelope, "reference_price", None), "0"
            )
            if env_ref > Decimal(0):
                raw_ref = float(env_ref)
            elif (
                getattr(self._risk_envelope, "target_qty", Decimal(0)) > Decimal(0)
                and getattr(self._risk_envelope, "target_notional_usd", Decimal(0))
                > Decimal(0)
            ):
                raw_ref = float(
                    self._risk_envelope.target_notional_usd
                    / self._risk_envelope.target_qty
                )
        if raw_ref is None:
            return ""
        try:
            resolved_ref = float(raw_ref)
        except (TypeError, ValueError):
            return ""
        if not math.isfinite(resolved_ref) or resolved_ref <= 0.0:
            return ""

        if atr is not None:
            raw_atr = atr
        elif (
            bool(self._archetype_config.use_limit_orders)
            or self._has_explicit_plan_atr()
        ):
            raw_atr = self._resolve_daily_atr_14(resolved_ref)
        else:
            raw_atr = 0.0
        try:
            raw_atr_f = float(raw_atr) if raw_atr is not None else 0.0
        except (TypeError, ValueError):
            raw_atr_f = 0.0
        if not math.isfinite(raw_atr_f) or raw_atr_f <= 0.0:
            atr_mult_cfg = float(
                _to_decimal(
                    getattr(self._archetype_config, "atr_stop_multiplier", None), "1"
                )
            )
            env_stop = (
                float(self._stop_price)
                if self._stop_price is not None and math.isfinite(float(self._stop_price)) and self._stop_price > 0.0
                else (
                    float(self._risk_envelope.initial_stop_price)
                    if self._risk_envelope is not None
                    and self._risk_envelope.initial_stop_price > Decimal(0)
                    else 0.0
                )
            )
            if env_stop > 0.0 and abs(resolved_ref - env_stop) > 0.0 and atr_mult_cfg > 0.0:
                raw_atr_f = abs(resolved_ref - env_stop) / atr_mult_cfg
        if not math.isfinite(raw_atr_f) or raw_atr_f <= 0.0:
            return ""
        resolved_atr = raw_atr_f

        resolved_stop = (
            stop_loss_price
            if stop_loss_price is not None
            else kwargs.get("stop_price")
        )
        if resolved_stop is not None:
            try:
                if not math.isfinite(float(resolved_stop)) or float(resolved_stop) <= 0.0:
                    resolved_stop = None
            except (TypeError, ValueError):
                resolved_stop = None
        if limit_price is not None:
            try:
                if not math.isfinite(float(limit_price)) or float(limit_price) <= 0.0:
                    limit_price = None
            except (TypeError, ValueError):
                limit_price = None
        if resolved_stop is None:
            if (
                self._stop_price is not None
                and self._stop_price > 0.0
                and (
                    (resolved_side == OrderSide.BUY and float(self._stop_price) < resolved_ref)
                    or (resolved_side == OrderSide.SELL and float(self._stop_price) > resolved_ref)
                )
            ):
                resolved_stop = float(self._stop_price)
            elif (
                self._risk_envelope is not None
                and self._risk_envelope.initial_stop_price > Decimal(0)
                and (
                    (resolved_side == OrderSide.BUY and float(self._risk_envelope.initial_stop_price) < resolved_ref)
                    or (resolved_side == OrderSide.SELL and float(self._risk_envelope.initial_stop_price) > resolved_ref)
                )
            ):
                resolved_stop = float(self._risk_envelope.initial_stop_price)
            else:
                atr_mult = float(
                    _to_decimal(
                        getattr(self._archetype_config, "atr_stop_multiplier", None),
                        "1",
                    )
                )
                resolved_stop = self._resolve_protective_stop_price(
                    reference_price=resolved_ref,
                    side=resolved_side,
                    raw_stop_distance=atr_mult * resolved_atr,
                    instrument_id=target_inst,
                )
            if (
                resolved_stop is not None
                and self._risk_envelope is not None
                and self._risk_envelope.target_qty > Decimal(0)
                and self._risk_envelope.target_notional_usd > Decimal(0)
                and self._risk_envelope.initial_stop_price > Decimal(0)
            ):
                plan_ref_px = float(
                    self._risk_envelope.target_notional_usd
                    / self._risk_envelope.target_qty
                )
                plan_stop_px = float(self._risk_envelope.initial_stop_price)
                if (
                    resolved_side == OrderSide.BUY
                    and plan_ref_px > plan_stop_px
                ):
                    plan_dist = plan_ref_px - plan_stop_px
                    eff_floor = (
                        plan_stop_px
                        if resolved_ref > plan_stop_px
                        else max(0.01, resolved_ref - plan_dist)
                    )
                    if float(resolved_stop) < eff_floor < resolved_ref:
                        resolved_stop = eff_floor
                elif (
                    resolved_side == OrderSide.SELL
                    and plan_stop_px > plan_ref_px
                ):
                    plan_dist = plan_stop_px - plan_ref_px
                    eff_ceil = (
                        plan_stop_px
                        if resolved_ref < plan_stop_px
                        else resolved_ref + plan_dist
                    )
                    if float(resolved_stop) > eff_ceil > resolved_ref:
                        resolved_stop = eff_ceil
        return self._submit_plan_gated_entry(
            order_side=resolved_side,
            reference_price=resolved_ref,
            atr=resolved_atr,
            limit_price=limit_price,
            quantity=quantity,
            instrument_id=target_inst,
            stop_loss_price=float(resolved_stop) if resolved_stop is not None else None,
            tags=tags,
        )

    def _execute_exit_order_submission(
        self,
        *,
        instrument_id: InstrumentId,
        exit_side: OrderSide,
        quantity: Decimal | float,
        reference_price: float,
        reason_tag: str,
        signal_tags: List[str] | None = None,
    ) -> str:
        qty_obj = self._format_quantity(abs(float(quantity)), instrument_id)
        exec_params = {
            "intent": "EXIT",
            "reduce_only": "true",
            "reference_price": f"{reference_price:.6f}",
            "exit_reason": reason_tag,
            "archetype_id": self._archetype_config.ARCHETYPE_ID.value,
        }
        active_item_id: str | None = getattr(self._archetype_config, "_plan_item_id", None)
        active_plan_id: str | None = getattr(self._archetype_config, "_plan_id", None)
        gov_plan_id, gov_item_id = self._governance.lookup_plan_ids(
            self._symbol_from_instrument_id(instrument_id)
        )
        if gov_item_id:
            active_item_id = gov_item_id
        if gov_plan_id:
            active_plan_id = gov_plan_id
        if active_item_id:
            exec_params["item_id"] = str(active_item_id)
        if active_plan_id:
            exec_params["plan_id"] = str(active_plan_id)
        order_tags = [reason_tag]
        if signal_tags:
            for tag in signal_tags:
                if tag and tag not in order_tags:
                    order_tags.append(str(tag))
        order = self._get_order_factory().market(
            instrument_id=instrument_id,
            order_side=exit_side,
            quantity=qty_obj,
            time_in_force=TimeInForce.DAY,
            reduce_only=True,
            exec_algorithm_id=None,
            exec_algorithm_params=exec_params,
            tags=order_tags,
        )
        cid = str(order.client_order_id)
        inst_key = str(instrument_id)
        self._safe_exit_machine.register_in_flight_exit_cid(instrument_id, cid)
        self._order_side_by_cid[cid] = (inst_key, exit_side)
        self._submitted_order_ids.append(cid)
        tca_reg = self._resolve_tca_registry()
        if tca_reg is not None:
            try:
                now_ns = self._capture_clock_ns()
                cache = getattr(self, "cache", None)
                snap = capture_top_of_book(cache, instrument_id, now_ns=now_ns)
                qty_dec = (
                    qty_obj.as_decimal()
                    if hasattr(qty_obj, "as_decimal")
                    else _to_decimal(qty_obj, "0")
                )
                ref_dec = Decimal(f"{reference_price:.6f}") if reference_price > 0.0 else None
                tca_reg.record_decision(
                    cid,
                    DecisionTcaContext(
                        signal_ts_ns=now_ns if now_ns > 0 else None,
                        decision_bid=snap.bid_px if snap is not None else None,
                        decision_ask=snap.ask_px if snap is not None else None,
                        decision_mid=snap.mid_px if snap is not None else None,
                        decision_spread_bps=snap.spread_bps if snap is not None else None,
                        decision_quote_ts_ns=snap.quote_ts_ns if snap is not None else None,
                        reference_price=ref_dec,
                        intent="EXIT",
                        plan_id=str(active_plan_id) if active_plan_id else None,
                        plan_item_id=str(active_item_id) if active_item_id else None,
                        archetype_id=self._archetype_config.ARCHETYPE_ID.value,
                        parent_original_qty=qty_dec,
                        order_type="MARKET",
                    ),
                )
                tca_reg.record_arrival(
                    cid,
                    build_arrival_context_from_cache(
                        cache,
                        instrument_id,
                        now_ns=now_ns,
                        side=exit_side,
                        order_type="MARKET",
                    ),
                )
            except Exception as exc:
                logger.warning(
                    "Best-effort exit TCA recording failed for %s (%s): %s",
                    instrument_id,
                    cid,
                    exc,
                )
        self._submit_order_safely(order)
        return cid

    def _submit_plan_gated_exit(
        self,
        exit_side: OrderSide | None = None,
        quantity: Decimal | float | None = None,
        reference_price: float = 0.0,
        reason_tag: str = "SIGNAL_EXIT",
        instrument_id: InstrumentId | None = None,
        *,
        reason: str | None = None,
        signal_tags: List[str] | None = None,
    ) -> str | None:
        """Executes Two-Phase Safe Exit (or direct exit when no stop is open) via `PLAN_GATE`."""
        resolved_reason = str(reason or reason_tag or "SIGNAL_EXIT")
        is_emergency_exit = (
            "FAIL_CLOSED" in resolved_reason
            or "EMERGENCY" in resolved_reason
            or "STOP_BREACHED" in resolved_reason
        )
        if self._in_warmup and not is_emergency_exit:
            return ""
        delay_bars = int(getattr(self._archetype_config, "execution_delay_bars", 0) or 0)
        if (
            delay_bars > 0
            and not self._flushing_delayed_orders
            and not self._thesis_invalidated
            and not is_emergency_exit
        ):
            self._delayed_order_queue.append(
                {
                    "due_bar_seq": self._post_warmup_bar_seq + delay_bars,
                    "action": "exit",
                    "kwargs": {
                        "exit_side": exit_side,
                        "quantity": quantity,
                        "reference_price": reference_price,
                        "reason_tag": reason_tag,
                        "instrument_id": instrument_id,
                        "reason": reason,
                        "signal_tags": list(signal_tags) if signal_tags is not None else None,
                    },
                }
            )
            return f"DELAYED-EXIT-{self._post_warmup_bar_seq + delay_bars}"
        target_inst = instrument_id or self._archetype_config.instrument_id

        signed_pos = self._open_position_signed_qty(target_inst)
        if exit_side is None:
            if signed_pos < Decimal(0):
                resolved_exit_side = OrderSide.BUY
            elif signed_pos > Decimal(0):
                resolved_exit_side = OrderSide.SELL
            else:
                resolved_exit_side = (
                    OrderSide.BUY
                    if self._archetype_config.plan_side == PlanSide.SHORT
                    else OrderSide.SELL
                )
        else:
            resolved_exit_side = exit_side

        if quantity is not None:
            resolved_qty_dec = abs(_to_decimal(quantity, "0"))
        elif signed_pos != Decimal(0):
            resolved_qty_dec = abs(signed_pos)
        elif (
            instrument_id is None
            or str(instrument_id) == str(self._archetype_config.instrument_id)
        ) and self._entry_filled_qty > 0.0:
            resolved_qty_dec = Decimal(f"{self._entry_filled_qty:.6f}")
        else:
            resolved_qty_dec = abs(_to_decimal(self._archetype_config.trade_qty, "1"))

        if reference_price <= 0.0 and self._closes:
            reference_price = float(self._closes[-1])

        if resolved_qty_dec <= Decimal(0):
            return ""

        open_stops = self._get_open_protective_stop_orders(target_inst)
        stop_cids = tuple(str(o.client_order_id) for o in open_stops if str(getattr(o, "client_order_id", "") or "").strip())
        return self._safe_exit_machine.initiate_safe_exit(
            SafeExitInitiationRequest(
                instrument_id=target_inst,
                exit_side=resolved_exit_side,
                quantity=resolved_qty_dec,
                reference_price=float(reference_price),
                reason_tag=resolved_reason,
                signal_tags=tuple(str(t) for t in (signal_tags or []) if t),
                open_stop_cids=stop_cids,
            )
        )

    def _submit_exit(
        self,
        reason: str = "SIGNAL_EXIT",
        exit_side: OrderSide | None = None,
        quantity: Decimal | float | None = None,
        reference_price: float = 0.0,
        instrument_id: InstrumentId | None = None,
        signal_tags: List[str] | None = None,
    ) -> str | None:
        return self._submit_plan_gated_exit(
            exit_side=exit_side,
            quantity=quantity,
            reference_price=reference_price,
            reason_tag=reason,
            instrument_id=instrument_id,
            reason=reason,
            signal_tags=signal_tags,
        )
