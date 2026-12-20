"""Immutable slice-schedule configuration and encapsulated lifecycle state for `CollaredTwapExecAlgorithm`."""

from __future__ import annotations

from dataclasses import dataclass
from dataclasses import field
from decimal import ROUND_FLOOR
from decimal import Decimal
from enum import StrEnum
from typing import Protocol

from nautilus_trader.model import OrderSide
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import quantize_price_rule_612
from nautilus_trader.quant.contracts.models import rule_612_tick_size


class SliceInstrumentId(Protocol):
    """Structural instrument identifier view."""

    def __str__(self) -> str:
        ...


def is_buy_order_side(side: object) -> bool:
    """Return True when `side` represents a BUY / LONG order side."""
    if side == OrderSide.BUY:
        return True
    text = str(side or "").strip().upper()
    if "." in text:
        text = text.rsplit(".", 1)[-1]
    return text in ("BUY", "LONG")


class SliceSchedulePhase(StrEnum):
    """Explicit lifecycle phase replacing boolean flag combinations on `SliceScheduleState`."""

    ACTIVE = "ACTIVE"
    WAITING_FOR_CANCEL = "WAITING_FOR_CANCEL"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    COMPLETED = "COMPLETED"


@dataclass(slots=True)
class _SliceScheduleRuntime:
    phase: SliceSchedulePhase = SliceSchedulePhase.ACTIVE
    slice_index: int = 0
    active_child_cid: str | None = None
    child_cids: list[str] = field(default_factory=list)
    abort_cancel_retries: int = 0


@dataclass(frozen=True)
class SliceScheduleState:
    """Collaborator encapsulating slicing & collar state for one parent order."""

    primary_cid: str
    instrument_id: SliceInstrumentId
    symbol: str
    side: OrderSide
    total_qty: Decimal
    worst_limit_price: Decimal
    tick_size: Decimal | None
    price_precision: int
    size_precision: int
    min_slice_shares: int
    target_slices: int
    interval_ns: int
    collar_pct: Decimal
    collar_atr: Decimal
    daily_atr_14: Decimal | None
    quote_stale_ns: int
    horizon_end_ns: int | None = None
    timer_name: str = ""
    adverse_drop_floor_price: Decimal | None = None
    _rt: _SliceScheduleRuntime = field(default_factory=_SliceScheduleRuntime, repr=False)

    @property
    def phase(self) -> SliceSchedulePhase:
        return self._rt.phase

    @property
    def slice_index(self) -> int:
        return self._rt.slice_index

    @property
    def active_child_cid(self) -> str | None:
        return self._rt.active_child_cid

    @property
    def child_cids(self) -> tuple[str, ...]:
        return tuple(self._rt.child_cids)

    @property
    def waiting_for_cancel(self) -> bool:
        return self._rt.phase is SliceSchedulePhase.WAITING_FOR_CANCEL

    @property
    def cancel_requested(self) -> bool:
        return self._rt.phase is SliceSchedulePhase.CANCEL_REQUESTED

    @property
    def completed(self) -> bool:
        return self._rt.phase in (SliceSchedulePhase.COMPLETED, SliceSchedulePhase.CANCEL_REQUESTED)

    @property
    def is_terminal(self) -> bool:
        return self._rt.phase in (SliceSchedulePhase.COMPLETED, SliceSchedulePhase.CANCEL_REQUESTED)

    def mark_waiting_for_cancel(self) -> None:
        if not self.is_terminal:
            self._rt.phase = SliceSchedulePhase.WAITING_FOR_CANCEL

    def clear_waiting_for_cancel(self) -> None:
        if self._rt.phase is SliceSchedulePhase.WAITING_FOR_CANCEL:
            self._rt.phase = SliceSchedulePhase.ACTIVE

    def mark_canceled(self) -> None:
        self._rt.phase = SliceSchedulePhase.CANCEL_REQUESTED

    def mark_completed(self) -> None:
        if self._rt.phase is not SliceSchedulePhase.CANCEL_REQUESTED:
            self._rt.phase = SliceSchedulePhase.COMPLETED

    def record_spawned_child(self, child_cid: str) -> None:
        self._rt.active_child_cid = child_cid
        self._rt.child_cids.append(child_cid)
        self.clear_waiting_for_cancel()

    def clear_active_child(self) -> bool:
        was_waiting = self.waiting_for_cancel
        self._rt.active_child_cid = None
        self.clear_waiting_for_cancel()
        return was_waiting

    @property
    def abort_cancel_retries(self) -> int:
        return self._rt.abort_cancel_retries

    def record_abort_cancel_retry(self) -> int:
        self._rt.abort_cancel_retries += 1
        return self._rt.abort_cancel_retries

    def advance_slice(self) -> None:
        self._rt.slice_index += 1

    def _effective_tick_size(self, price: Decimal) -> Decimal | None:
        """Enforce Reg NMS Rule 612 floor (`$0.01` at or above `$1.00`) over sub-penny ticks."""
        if self.tick_size is None:
            return None
        return max(self.tick_size, rule_612_tick_size(price))

    def _quantize_for_side(self, price: Decimal) -> Decimal:
        if price <= Decimal(0):
            return price
        side = PlanSide.LONG if is_buy_order_side(self.side) else PlanSide.SHORT
        return quantize_price_rule_612(
            price,
            side=side,
            tick_size=self._effective_tick_size(price),
        )

    def _allowed_collar_offset(self, ref_px: Decimal) -> Decimal:
        pct_offset = ref_px * (self.collar_pct / Decimal(100))
        if self.daily_atr_14 is None or self.daily_atr_14 <= Decimal(0) or self.collar_atr <= Decimal(0):
            return pct_offset
        return min(pct_offset, self.daily_atr_14 * self.collar_atr)

    def compute_slice_limit_price(self, ref_px: Decimal | None) -> Decimal | None:
        """Compute dynamic collared limit price from `ref_px`; `None` if market exceeds worst."""
        quantized_worst = self._quantize_for_side(self.worst_limit_price)
        if ref_px is None or ref_px <= Decimal(0):
            return quantized_worst
        is_buy = is_buy_order_side(self.side)
        if (is_buy and ref_px > quantized_worst) or (not is_buy and ref_px < quantized_worst):
            return None
        allowed_offset = self._allowed_collar_offset(ref_px)
        if is_buy:
            raw_px = min(quantized_worst, ref_px + allowed_offset)
            q_px = quantize_price_rule_612(raw_px, side=PlanSide.LONG, tick_size=self._effective_tick_size(raw_px))
            return min(quantized_worst, q_px)
        raw_px = max(quantized_worst, ref_px - allowed_offset)
        q_px = quantize_price_rule_612(raw_px, side=PlanSide.SHORT, tick_size=self._effective_tick_size(raw_px))
        return max(quantized_worst, q_px)

    def compute_next_slice_qty(self, remaining_qty: Decimal, *, is_final: bool) -> Decimal:
        """Compute next slice size respecting `min_slice_shares` without sub-floor dust."""
        if remaining_qty <= Decimal(0):
            return Decimal(0)
        min_multi = Decimal(str(2 * self.min_slice_shares))
        remaining_slices = max(1, self.target_slices - self.slice_index)
        if is_final or remaining_slices <= 1 or remaining_qty < min_multi:
            return remaining_qty
        raw_slice = int((remaining_qty / Decimal(str(remaining_slices))).to_integral_value(rounding=ROUND_FLOOR))
        slice_dec = Decimal(str(max(self.min_slice_shares, raw_slice)))
        return remaining_qty if (remaining_qty - slice_dec) < Decimal(str(self.min_slice_shares)) else slice_dec
