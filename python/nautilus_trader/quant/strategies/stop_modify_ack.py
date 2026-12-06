"""Two-phase broker ACK state machine for protective stop modifies and Safe-Exit cancel recovery."""

from __future__ import annotations

import math
from decimal import Decimal
from decimal import InvalidOperation

from nautilus_trader.quant.contracts.execution_seams import DEFAULT_MAX_SAFE_EXIT_CANCEL_RETRIES
from nautilus_trader.quant.contracts.execution_seams import DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS
from nautilus_trader.quant.contracts.execution_seams import PendingStopModify
from nautilus_trader.quant.contracts.execution_seams import SafeExitCancelContext
from nautilus_trader.quant.contracts.execution_seams import SafeExitCancelDecision
from nautilus_trader.quant.contracts.execution_seams import SafeExitCancelDisposition
from nautilus_trader.quant.contracts.execution_seams import StopModifyAckCommand
from nautilus_trader.quant.contracts.execution_seams import StopModifyAckOutcome
from nautilus_trader.quant.contracts.execution_seams import StopModifyAckResult
from nautilus_trader.quant.contracts.execution_seams import StopModifyRollbackResult


def _normalize_symbol(symbol: str) -> str:
    return str(symbol or "").strip().upper().split(".", 1)[0]


def _is_filled_cancel_rejection(cached_status: str, reason_lower: str) -> bool:
    if cached_status == "FILLED" or "already filled" in reason_lower:
        return True
    return (
        "filled" in reason_lower
        and "not" not in reason_lower
        and "partial" not in reason_lower
    )


def _is_already_gone_cancel_rejection(cached_status: str, reason_lower: str) -> bool:
    if cached_status in ("CANCELED", "EXPIRED", "REJECTED", "DENIED"):
        return True
    gone_markers = (
        "without venueorderid",
        "not found",
        "404",
        "already cancel",
        "already expired",
        "already rejected",
    )
    return any(marker in reason_lower for marker in gone_markers)


def _is_pending_replace_rejection(cached_status: str, reason_lower: str) -> bool:
    if cached_status == "PENDING_UPDATE":
        return True
    return any(
        marker in reason_lower
        for marker in ("pending_replace", "pending_update", "replace")
    )


def _is_positive_decimal(value: Decimal | None) -> bool:
    return value is not None and value > Decimal(0)


def _is_stale_ack(command: StopModifyAckCommand, pending: PendingStopModify) -> bool:
    return (
        command.event_ts_ns > 0
        and pending.submitted_ts_ns > 0
        and command.event_ts_ns < pending.submitted_ts_ns
    )


def _coerce_event_decimal(raw: object) -> Decimal | None:
    if raw is None:
        return None
    if hasattr(raw, "as_decimal"):
        return Decimal(str(raw.as_decimal()))
    if isinstance(raw, Decimal):
        return raw
    text = str(raw).strip()
    if not text:
        return None
    try:
        return Decimal(text.split()[0])
    except (InvalidOperation, ValueError):
        return None


def build_stop_modify_ack_command(client_order_id: str, event: object) -> StopModifyAckCommand:
    """Build a strongly-typed `StopModifyAckCommand` from a Nautilus `OrderUpdated` event."""
    if isinstance(event, dict):
        qty_raw = event.get("quantity")
        trig_raw = event.get("trigger_price")
        ts_raw = event.get("ts_event") or event.get("ts_init") or 0
    else:
        qty_raw = getattr(event, "quantity", None)
        trig_raw = getattr(event, "trigger_price", None)
        ts_raw = getattr(event, "ts_event", None) or getattr(event, "ts_init", None) or 0
    return StopModifyAckCommand(
        client_order_id=client_order_id,
        confirmed_qty=_coerce_event_decimal(qty_raw),
        confirmed_stop_price=_coerce_event_decimal(trig_raw),
        event_ts_ns=max(0, int(ts_raw or 0)),
    )


class PendingStopModifyTracker:
    """Tracks unacknowledged protective stop modifications until broker ACK or rollback."""

    def __init__(
        self,
        ack_timeout_secs: float = DEFAULT_STOP_MODIFY_ACK_TIMEOUT_SECS,
    ) -> None:
        """Initialize the pending stop-modify tracker with positive ACK timeout."""
        timeout = float(ack_timeout_secs)
        if not math.isfinite(timeout) or timeout <= 0.0:
            raise ValueError(f"ack_timeout_secs must be finite and > 0: {ack_timeout_secs!r}")
        self._ack_timeout_secs: float = timeout
        self._pending_by_cid: dict[str, PendingStopModify] = {}
        self._timer_to_cid: dict[str, str] = {}

    @property
    def ack_timeout_secs(self) -> float:
        """Return configured ACK timeout in seconds."""
        return self._ack_timeout_secs

    @property
    def ack_timeout_ns(self) -> int:
        """Return configured ACK timeout in nanoseconds."""
        return int(self._ack_timeout_secs * 1_000_000_000)

    def register_pending(self, pending: PendingStopModify) -> None:
        """Register an in-flight stop modification awaiting `on_order_updated` ACK."""
        existing = self._pending_by_cid.get(pending.client_order_id)
        if existing is not None:
            self._timer_to_cid.pop(existing.timeout_timer_name, None)
        self._pending_by_cid[pending.client_order_id] = pending
        self._timer_to_cid[pending.timeout_timer_name] = pending.client_order_id

    def pending_for_order(self, client_order_id: str) -> PendingStopModify | None:
        """Return the active pending modification for `client_order_id`, if any."""
        cid = str(client_order_id or "").strip()
        if not cid:
            return None
        return self._pending_by_cid.get(cid)

    def _commit_with_pending(
        self, command: StopModifyAckCommand, pending: PendingStopModify
    ) -> StopModifyAckResult:
        if _is_stale_ack(command, pending):
            return StopModifyAckResult(
                outcome=StopModifyAckOutcome.STALE_OR_IGNORED,
                client_order_id=command.client_order_id,
                instrument_id=pending.instrument_id,
                committed_qty=pending.prior_qty,
                committed_stop_price=pending.prior_stop_price,
                timeout_timer_name=None,
            )
        self._pending_by_cid.pop(command.client_order_id, None)
        self._timer_to_cid.pop(pending.timeout_timer_name, None)
        committed_qty = (
            command.confirmed_qty
            if command.confirmed_qty is not None and command.confirmed_qty > Decimal(0)
            else pending.attempted_qty
        )
        committed_px = (
            command.confirmed_stop_price
            if command.confirmed_stop_price is not None
            and command.confirmed_stop_price > Decimal(0)
            else pending.attempted_stop_price
        )
        return StopModifyAckResult(
            outcome=StopModifyAckOutcome.COMMITTED_PENDING_MODIFY,
            client_order_id=command.client_order_id,
            instrument_id=pending.instrument_id,
            committed_qty=committed_qty,
            committed_stop_price=committed_px,
            timeout_timer_name=pending.timeout_timer_name,
        )

    def commit_broker_ack(self, command: StopModifyAckCommand) -> StopModifyAckResult:
        """Commit an acknowledged stop update or classify unpending/stale updates."""
        pending = self._pending_by_cid.get(command.client_order_id)
        if pending is not None:
            return self._commit_with_pending(command, pending)

        qty_ok = _is_positive_decimal(command.confirmed_qty)
        px_ok = _is_positive_decimal(command.confirmed_stop_price)
        if qty_ok or px_ok:
            return StopModifyAckResult(
                outcome=StopModifyAckOutcome.CONFIRMED_WITHOUT_PENDING,
                client_order_id=command.client_order_id,
                instrument_id="",
                committed_qty=command.confirmed_qty if qty_ok else Decimal(0),
                committed_stop_price=command.confirmed_stop_price if px_ok else Decimal(0),
                timeout_timer_name=None,
            )
        return StopModifyAckResult(
            outcome=StopModifyAckOutcome.STALE_OR_IGNORED,
            client_order_id=command.client_order_id,
            instrument_id="",
            committed_qty=Decimal(0),
            committed_stop_price=Decimal(0),
            timeout_timer_name=None,
        )

    def rollback_on_rejection(self, client_order_id: str) -> StopModifyRollbackResult:
        """Roll back pending state on `on_order_modify_rejected` and return prior baseline."""
        cid = str(client_order_id or "").strip()
        pending = self._pending_by_cid.pop(cid, None) if cid else None
        if pending is None:
            return StopModifyRollbackResult(
                had_pending=False,
                client_order_id=cid,
                instrument_id="",
                restored_qty=Decimal(0),
                restored_stop_price=Decimal(0),
                attempted_stop_price=Decimal(0),
                timeout_timer_name=None,
            )
        self._timer_to_cid.pop(pending.timeout_timer_name, None)
        return StopModifyRollbackResult(
            had_pending=True,
            client_order_id=pending.client_order_id,
            instrument_id=pending.instrument_id,
            restored_qty=pending.prior_qty,
            restored_stop_price=pending.prior_stop_price,
            attempted_stop_price=pending.attempted_stop_price,
            timeout_timer_name=pending.timeout_timer_name,
        )

    def rollback_on_timeout(self, timer_name: str) -> StopModifyRollbackResult:
        """Roll back pending state when the ACK timeout timer expires before ACK."""
        clean_timer = str(timer_name or "").strip()
        cid = self._timer_to_cid.pop(clean_timer, "") if clean_timer else ""
        if not cid:
            return StopModifyRollbackResult(
                had_pending=False,
                client_order_id="",
                instrument_id="",
                restored_qty=Decimal(0),
                restored_stop_price=Decimal(0),
                attempted_stop_price=Decimal(0),
                timeout_timer_name=clean_timer or None,
            )
        return self.rollback_on_rejection(cid)

    def clear_instrument(self, instrument_id: str) -> tuple[str, ...]:
        """Clear pending stop modifications for `instrument_id` (or all if empty)."""
        inst = str(instrument_id or "").strip()
        matched_cids = [
            cid
            for cid, pending in self._pending_by_cid.items()
            if not inst or pending.instrument_id == inst
        ]
        timers: list[str] = []
        for cid in matched_cids:
            pending = self._pending_by_cid.pop(cid, None)
            if pending is not None:
                self._timer_to_cid.pop(pending.timeout_timer_name, None)
                timers.append(pending.timeout_timer_name)
        return tuple(timers)


class SafeExitCancelRejectionPolicy:
    """Evaluates Safe-Exit stop-cancel rejections without silently dropping exit intent."""

    def __init__(
        self,
        max_cancel_retries: int = DEFAULT_MAX_SAFE_EXIT_CANCEL_RETRIES,
    ) -> None:
        """Initialize the Safe-Exit cancel rejection recovery policy."""
        retries = int(max_cancel_retries)
        if retries < 0:
            raise ValueError(f"max_cancel_retries must be >= 0: {retries}")
        self._max_cancel_retries: int = retries
        self._retries_by_symbol: dict[str, int] = {}

    def evaluate(self, context: SafeExitCancelContext) -> SafeExitCancelDecision:
        """Classify a Safe-Exit stop cancel rejection into a deterministic recovery action."""
        sym = _normalize_symbol(context.symbol)
        cached = str(context.cached_status or "").strip().upper()
        reason_lower = str(context.venue_reason or "").strip().lower()

        if _is_filled_cancel_rejection(cached, reason_lower):
            self.reset_symbol(sym)
            return SafeExitCancelDecision(
                disposition=SafeExitCancelDisposition.ADVANCE_STOP_FILLED,
                next_retry_count=0,
                freeze_reason=None,
                alert_event_type=None,
            )
        if _is_already_gone_cancel_rejection(cached, reason_lower):
            self.reset_symbol(sym)
            return SafeExitCancelDecision(
                disposition=SafeExitCancelDisposition.ADVANCE_STOP_ALREADY_GONE,
                next_retry_count=0,
                freeze_reason=None,
                alert_event_type=None,
            )
        effective_prior = max(int(context.prior_retry_count), self._retries_by_symbol.get(sym, 0))
        if _is_pending_replace_rejection(cached, reason_lower):
            return SafeExitCancelDecision(
                disposition=SafeExitCancelDisposition.AWAIT_PENDING_REPLACE,
                next_retry_count=effective_prior,
                freeze_reason=None,
                alert_event_type=None,
            )
        if effective_prior < self._max_cancel_retries:
            next_retry = effective_prior + 1
            if sym:
                self._retries_by_symbol[sym] = next_retry
            return SafeExitCancelDecision(
                disposition=SafeExitCancelDisposition.RETRY_CANCEL_PRESERVE_INTENT,
                next_retry_count=next_retry,
                freeze_reason=None,
                alert_event_type=None,
            )
        reason_tag = str(context.venue_reason or "UNKNOWN").strip() or "UNKNOWN"
        return SafeExitCancelDecision(
            disposition=SafeExitCancelDisposition.ESCALATE_FREEZE_AND_FORCE_EXIT,
            next_retry_count=effective_prior,
            freeze_reason=f"SAFE_EXIT_CANCEL_REJECTED_EXHAUSTED:{sym}:{context.stop_cid}:{reason_tag}",
            alert_event_type="SAFE_EXIT_CANCEL_REJECTED_EXHAUSTED",
        )

    def reset_symbol(self, symbol: str) -> None:
        """Reset cancel-retry state for `symbol` after terminal exit completion."""
        sym = _normalize_symbol(symbol)
        if sym:
            self._retries_by_symbol.pop(sym, None)


__all__ = [
    "PendingStopModifyTracker",
    "SafeExitCancelRejectionPolicy",
    "build_stop_modify_ack_command",
]
