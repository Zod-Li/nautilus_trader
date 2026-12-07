"""Domain value objects, host seam protocol, and pure stop calculations."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal
from decimal import InvalidOperation
from enum import Enum
from typing import Callable
from typing import Protocol
from typing import runtime_checkable

from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.quant.contracts.execution_seams import DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS
from nautilus_trader.quant.contracts.execution_seams import FreezeLatchRequest
from nautilus_trader.quant.contracts.execution_seams import OcoRegistrationRequest
from nautilus_trader.quant.contracts.execution_seams import OcoStopLegStatus
from nautilus_trader.quant.contracts.execution_seams import PendingStopModify
from nautilus_trader.quant.contracts.execution_seams import PersistenceMode
from nautilus_trader.quant.contracts.execution_seams import ReentryLifecyclePolicy
from nautilus_trader.quant.contracts.execution_seams import StopModifyAckCommand
from nautilus_trader.quant.contracts.execution_seams import StopModifyAckOutcome
from nautilus_trader.quant.contracts.execution_seams import StopModifyAckResult
from nautilus_trader.quant.contracts.execution_seams import StopModifyRollbackResult
from nautilus_trader.quant.contracts.execution_seams import StopReplacementNotice
from nautilus_trader.quant.contracts.execution_seams import StopTcaRecordRequest
from nautilus_trader.quant.contracts.models import PlanSide


class StopSideDisposition(str, Enum):
    """Direction of open position covered by a protective stop."""

    LONG = "LONG"
    SHORT = "SHORT"


class StopModifyAckState(str, Enum):
    """Explicit Broker-ACK state gating protective stop modifications."""

    CONFIRMED = "CONFIRMED"
    PENDING_ACK = "PENDING_ACK"


class ModifyDispatchStatus(str, Enum):
    """Strongly typed result returned by `ProtectiveStopHostPort.dispatch_modify_order`."""

    DISPATCHED = "DISPATCHED"
    UNCHANGED_NOOP = "UNCHANGED_NOOP"
    ORDER_NOT_LIVE = "ORDER_NOT_LIVE"
    DISPATCH_FAILED = "DISPATCH_FAILED"


class FillCompleteness(str, Enum):
    """Fill completion state replacing boolean flags."""

    PARTIAL = "PARTIAL"
    FULL = "FULL"


class CancelRejectionKind(str, Enum):
    """Classification of cancel-rejection status or venue text."""

    FILLED = "FILLED"
    ALREADY_GONE = "ALREADY_GONE"
    LIVE_OR_TRANSIENT = "LIVE_OR_TRANSIENT"


@dataclass(frozen=True, slots=True)
class StopOrderSubmitSpec:
    """Strongly typed specification for building and submitting a protective stop."""

    instrument_id: InstrumentId
    order_side: OrderSide
    quantity: Decimal
    trigger_price: float
    tags: tuple[str, ...] = ()
    parent_entry_cid: str = ""
    on_built: Callable[[StopOrderSubmitReceipt], None] | None = None


@dataclass(frozen=True, slots=True)
class StopOrderSubmitReceipt:
    """Normalized receipt returned after submitting a protective stop order."""

    client_order_id: str
    formatted_qty: Decimal
    formatted_stop_price: Decimal
    order: object | None = None


@dataclass(slots=True)
class PendingEntryStopSpec:
    """Entry-order protective stop synchronization tracking spec."""

    instrument_id: InstrumentId
    entry_side: OrderSide
    target_qty_dec: Decimal
    stop_loss_price: float
    parent_entry_cid: str
    initial_pos_qty_dec: Decimal = Decimal(0)
    covered_qty_dec: Decimal = Decimal(0)


@dataclass(slots=True)
class DeferredReplaceGroup:
    """Multi-leg cancel barrier gating replacement stop submission."""

    instrument_id: InstrumentId
    pending_cids: set[str]
    target_qty: Decimal
    target_stop_px: float
    parent_entry_cid: str
    anchor_cid: str


@dataclass(frozen=True, slots=True)
class EntryFillStopSyncRequest:
    """Entry-fill protective stop synchronization request."""

    fill_cid: str
    fill_qty: Decimal
    fill_price: float | None = None
    fill_ts_ns: int | None = None
    completeness: FillCompleteness = FillCompleteness.PARTIAL


@runtime_checkable
class ProtectiveStopHostPort(Protocol):
    """Minimal strategy host seam required by `ProtectiveStopLifecycleManager`."""

    def primary_instrument_id(self) -> InstrumentId: ...
    def plan_side(self) -> PlanSide: ...
    def plan_initial_stop_price(self) -> Decimal | None: ...
    def reentry_lifecycle_policy(self) -> ReentryLifecyclePolicy: ...
    def should_submit_protective_stop(self) -> bool: ...
    def is_trader_registered(self) -> bool: ...
    def is_owner_thread(self) -> bool: ...
    def post_warmup_bar_seq(self) -> int: ...
    def current_clock_ns(self) -> int: ...
    def open_position_signed_qty(self, instrument_id: InstrumentId) -> Decimal: ...
    def current_position_qty(self, instrument_id: InstrumentId) -> float: ...
    def resolve_tick_size(self, instrument_id: InstrumentId) -> Decimal: ...
    def resolve_latest_market_price(self, instrument_id: InstrumentId) -> float: ...
    def latest_bar_close_price(self) -> float: ...
    def check_fresh_quote_breach(self, instrument_id: InstrumentId, fill_px: float, fill_ts_ns: int, side: PlanSide) -> float: ...
    def format_price(self, raw_price: float, instrument_id: InstrumentId) -> Price: ...
    def format_quantity(self, raw_qty: Decimal | float, instrument_id: InstrumentId) -> Quantity: ...
    def build_and_submit_stop_market(self, spec: StopOrderSubmitSpec) -> StopOrderSubmitReceipt | None: ...
    def dispatch_modify_order(self, order_or_cid: object, quantity: Quantity, trigger_price: Price) -> ModifyDispatchStatus: ...
    def dispatch_cancel_order(self, order_or_cid: object) -> None: ...
    def schedule_ack_timeout(
        self, timer_name: str, delay_secs: float, callback: Callable[[object], None]
    ) -> None: ...
    def cancel_ack_timeout(self, timer_name: str) -> None: ...
    def list_open_and_inflight_orders(self, instrument_id: InstrumentId) -> tuple[object, ...]: ...
    def lookup_order(self, cid_or_order: object) -> object | None: ...
    def cancel_open_entries_and_freeze_mode(self, instrument_id: InstrumentId) -> None: ...
    def on_stop_cleared_when_flat(self, instrument_id: InstrumentId) -> None: ...
    def current_trailing_stop_price(self) -> float | None: ...
    def sync_trailing_stop_price(self, price: float | None) -> None: ...
    def entry_filled_qty(self, instrument_id: InstrumentId) -> Decimal: ...
    def is_order_filled(self, cid: str) -> bool: ...
    def is_thesis_exit_pending(self) -> bool: ...


def normalize_symbol(symbol: object) -> str:
    """Normalize an instrument or symbol identifier into uppercase ticker root."""
    return str(symbol or "").strip().upper().split(".", 1)[0]


def normalize_order_status(order: object) -> str:
    """Normalize an order object's `.status` attribute to an uppercase leaf token."""
    status_str = str(getattr(order, "status", "") or "").upper()
    return status_str.rsplit(".", 1)[-1] if "." in status_str else status_str


def coerce_decimal(value: object, default: str = "0") -> Decimal:
    """Convert raw numeric, Money, Price, Quantity, or string objects into `Decimal`."""
    if value is None:
        return Decimal(default)
    if isinstance(value, Decimal):
        return value if value.is_finite() else Decimal(default)
    if hasattr(value, "as_decimal"):
        return Decimal(str(value.as_decimal()))
    text = str(value).strip()
    if not text:
        return Decimal(default)
    try:
        dec = Decimal(text.split()[0])
        return dec if dec.is_finite() else Decimal(default)
    except (InvalidOperation, ValueError):
        return Decimal(default)


def coerce_event_decimal(raw: object) -> Decimal | None:
    """Convert an optional order event field to `Decimal`, returning `None` when absent/invalid."""
    if raw is None:
        return None
    if hasattr(raw, "as_decimal"):
        return Decimal(str(raw.as_decimal()))
    if isinstance(raw, Decimal):
        return raw if raw.is_finite() else None
    text = str(raw).strip()
    if not text:
        return None
    try:
        dec = Decimal(text.split()[0])
        return dec if dec.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def extract_event_field(event: object, name: str, default: object = None) -> object:
    """Read a field uniformly from either a mapping event or attribute-bearing event."""
    if isinstance(event, dict):
        return event.get(name, default)
    return getattr(event, name, default)


def extract_price_float(raw: object) -> float:
    """Extract a finite positive-or-zero float from a price field."""
    if raw is None:
        return 0.0
    try:
        if hasattr(raw, "as_double"):
            val = float(raw.as_double())
        elif hasattr(raw, "as_decimal"):
            val = float(raw.as_decimal())
        else:
            val = float(coerce_decimal(raw, "0"))
        return val if math.isfinite(val) else 0.0
    except (TypeError, ValueError):
        return 0.0


def build_stop_modify_ack_command(client_order_id: str, event: object) -> StopModifyAckCommand:
    """Build a strongly typed `StopModifyAckCommand` from a Nautilus `OrderUpdated` event."""
    qty_raw = extract_event_field(event, "quantity", None)
    trig_raw = extract_event_field(event, "trigger_price", None)
    ts_raw = extract_event_field(event, "ts_event", None) or extract_event_field(event, "ts_init", None) or 0
    return StopModifyAckCommand(
        client_order_id=client_order_id,
        confirmed_qty=coerce_event_decimal(qty_raw),
        confirmed_stop_price=coerce_event_decimal(trig_raw),
        event_ts_ns=max(0, int(ts_raw or 0)),
    )


def stop_disposition_from_side(signed_pos: Decimal, plan_side: PlanSide) -> StopSideDisposition:
    """Resolve `LONG` vs `SHORT` stop orientation from signed position or plan side."""
    if signed_pos > Decimal(0):
        return StopSideDisposition.LONG
    if signed_pos < Decimal(0):
        return StopSideDisposition.SHORT
    return StopSideDisposition.LONG if plan_side == PlanSide.LONG else StopSideDisposition.SHORT


def tighten_stop_price(base_px: float, trailing_px: float | None, disposition: StopSideDisposition) -> float:
    """Compute the tighter protective stop price between `base_px` and `trailing_px`."""
    if trailing_px is None or float(trailing_px) <= 0.0:
        return float(base_px)
    t_val = float(trailing_px)
    if float(base_px) <= 0.0:
        return t_val
    return max(float(base_px), t_val) if disposition is StopSideDisposition.LONG else min(float(base_px), t_val)


def is_stop_price_breached(stop_px: float, market_px: float, disposition: StopSideDisposition) -> bool:
    """Return True when `stop_px` is already at or beyond `market_px` (in-the-market)."""
    if stop_px <= 0.0 or market_px <= 0.0:
        return False
    return (stop_px >= market_px - 1e-9) if disposition is StopSideDisposition.LONG else (stop_px <= market_px + 1e-9)


def tightens_venue_stop(candidate: float, cur_venue_stop: float, disposition: StopSideDisposition) -> bool:
    """Return True when `candidate` strictly tightens `cur_venue_stop` (or no live stop exists)."""
    if candidate <= 0.0:
        return False
    if cur_venue_stop <= 0.0:
        return True
    return (candidate > cur_venue_stop + 1e-9) if disposition is StopSideDisposition.LONG else (candidate < cur_venue_stop - 1e-9)


def clamp_stop_outside_market(
    raw_stop_px: float, market_px: float, tick: float, cur_venue_stop: float, disposition: StopSideDisposition
) -> float | None:
    """Clamp a trailing stop ratchet at least one tick outside `market_px`, or return `None` if no tightening."""
    if raw_stop_px <= 0.0:
        return None
    if market_px <= tick or not is_stop_price_breached(raw_stop_px, market_px, disposition):
        return raw_stop_px
    admissible = (market_px - tick) if disposition is StopSideDisposition.LONG else (market_px + tick)
    return admissible if tightens_venue_stop(admissible, cur_venue_stop, disposition) else None


def is_modify_rejection_breached(reason_lower: str, live_stop_px: float, latest_px: float, disposition: StopSideDisposition) -> bool:
    """Determine if a stop-modify rejection implies the live stop or market is already breached."""
    if is_stop_price_breached(live_stop_px, latest_px, disposition):
        return True
    markers = ("in the market", "stop price", "stop px", "stop_price", "below market", "above market")
    return any(m in reason_lower for m in markers)


def classify_cancel_rejection_status(cached_status: str, reason_lower: str) -> CancelRejectionKind:
    """Classify cancel rejection into `FILLED`, `ALREADY_GONE`, or `LIVE_OR_TRANSIENT`."""
    if cached_status == "FILLED" or "already filled" in reason_lower:
        return CancelRejectionKind.FILLED
    if "filled" in reason_lower and "not" not in reason_lower and "partial" not in reason_lower:
        return CancelRejectionKind.FILLED
    gone_markers = ("without venueorderid", "not found", "404", "already cancel", "already expired", "already rejected")
    if cached_status in ("CANCELED", "EXPIRED", "REJECTED", "DENIED") or any(m in reason_lower for m in gone_markers):
        return CancelRejectionKind.ALREADY_GONE
    return CancelRejectionKind.LIVE_OR_TRANSIENT


def resync_needed(pos_f: float, stop_f: float, desired_px: float, cur_px: float, tick_f: float) -> bool:
    """Return True when tracked stop qty or price materially diverges from target."""
    if pos_f > 0.0 and abs(pos_f - stop_f) > 1e-6:
        return True
    return desired_px > 0.0 and cur_px > 0.0 and abs(desired_px - cur_px) >= tick_f * 0.5


def order_qty_or_default(order_obj: object | None, fallback: Decimal) -> Decimal:
    """Extract order quantity as `Decimal` or return `fallback` when absent or zero."""
    if order_obj is None:
        return fallback
    return coerce_decimal(getattr(order_obj, "quantity", 0), "0") or fallback


def advance_entry_coverage(spec: PendingEntryStopSpec, fill_qty: Decimal) -> Decimal:
    """Compute cumulative entry quantity covered after a fill event."""
    delta = fill_qty if fill_qty > Decimal(0) else max(spec.target_qty_dec - spec.covered_qty_dec, spec.target_qty_dec)
    new_cov = spec.covered_qty_dec + max(Decimal(0), delta)
    return min(spec.target_qty_dec, new_cov) if spec.target_qty_dec > Decimal(0) else new_cov


def remaining_stop_qty(order_obj: object | None, stop_total: Decimal, fill_qty: Decimal) -> Decimal:
    """Compute remaining uncovered stop quantity after a partial stop fill."""
    rem_leaves = coerce_decimal(getattr(order_obj, "leaves_qty", None), "0") if order_obj is not None else Decimal(0)
    return rem_leaves if rem_leaves > Decimal(0) else max(Decimal(0), stop_total - fill_qty)


_STOP_INTENTS = frozenset(("STOP", "STOP_LOSS", "PROTECTIVE_STOP", "OCO_STOP"))


def order_cid(order: object | None) -> str:
    """Extract string client order ID from an order object."""
    return str(getattr(order, "client_order_id", "") or "")


def event_cid(event: object) -> str:
    """Extract string client order ID from a dict or object order event."""
    return str(extract_event_field(event, "client_order_id", "") or "")


def exit_side(disp: StopSideDisposition) -> OrderSide:
    """Return protective exit order side (`SELL` for long, `BUY` for short)."""
    return OrderSide.SELL if disp is StopSideDisposition.LONG else OrderSide.BUY


def append_positive_dec(targets: list[Decimal], raw: float | Decimal | None) -> None:
    """Append `raw` as a positive `Decimal` to `targets` when > 0."""
    if isinstance(raw, Decimal):
        if raw > Decimal(0):
            targets.append(raw)
    elif raw is not None and float(raw) > 0.0:
        targets.append(Decimal(f"{float(raw):.4f}"))


def matches_stop_tags_or_intent(order: object) -> bool:
    """Return True if an order's tags or exec intent mark it as a protective stop."""
    for tag in getattr(order, "tags", None) or ():
        if str(tag).strip().upper() in ("PROTECTIVE_STOP", "STOP_LOSS"):
            return True
    ep = getattr(order, "exec_algorithm_params", None) or {}
    return str(ep.get("intent", "") or "").strip().upper() in _STOP_INTENTS


def is_stale_stop_ack(cmd: StopModifyAckCommand, pending: PendingStopModify) -> bool:
    """Return True when an update event timestamp predates the pending modify."""
    return cmd.event_ts_ns > 0 and pending.submitted_ts_ns > 0 and cmd.event_ts_ns < pending.submitted_ts_ns


__all__ = [
    "DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS",
    "CancelRejectionKind",
    "DeferredReplaceGroup",
    "EntryFillStopSyncRequest",
    "FillCompleteness",
    "FreezeLatchRequest",
    "ModifyDispatchStatus",
    "OcoRegistrationRequest",
    "OcoStopLegStatus",
    "PendingEntryStopSpec",
    "PendingStopModify",
    "PersistenceMode",
    "ProtectiveStopHostPort",
    "ReentryLifecyclePolicy",
    "StopModifyAckCommand",
    "StopModifyAckOutcome",
    "StopModifyAckResult",
    "StopModifyAckState",
    "StopModifyRollbackResult",
    "StopOrderSubmitReceipt",
    "StopOrderSubmitSpec",
    "StopReplacementNotice",
    "StopSideDisposition",
    "StopTcaRecordRequest",
    "advance_entry_coverage",
    "append_positive_dec",
    "build_stop_modify_ack_command",
    "clamp_stop_outside_market",
    "classify_cancel_rejection_status",
    "coerce_decimal",
    "coerce_event_decimal",
    "event_cid",
    "exit_side",
    "extract_event_field",
    "extract_price_float",
    "is_modify_rejection_breached",
    "is_stale_stop_ack",
    "is_stop_price_breached",
    "matches_stop_tags_or_intent",
    "normalize_order_status",
    "normalize_symbol",
    "order_cid",
    "order_qty_or_default",
    "remaining_stop_qty",
    "resync_needed",
    "stop_disposition_from_side",
    "tighten_stop_price",
    "tightens_venue_stop",
]
