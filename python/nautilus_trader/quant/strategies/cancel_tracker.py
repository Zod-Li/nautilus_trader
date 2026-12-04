"""Safe live cancel-order tracking and terminal-only cancel audit state."""

from __future__ import annotations

from typing import List
from typing import Sequence

from nautilus_trader.quant.contracts.execution_seams import CancelDispatchOutcome
from nautilus_trader.quant.contracts.execution_seams import CancelFailureCallback
from nautilus_trader.quant.contracts.execution_seams import CancelFailureContext
from nautilus_trader.quant.contracts.execution_seams import CancelThreadContext
from nautilus_trader.quant.governance.bounded_collections import MAX_TRACKED_ORDER_HISTORY
from nautilus_trader.quant.governance.bounded_collections import _BoundedFifoList


_DEFERRED_OUTCOMES = {
    CancelThreadContext.OFF_THREAD: CancelDispatchOutcome.QUEUED_CROSS_THREAD,
    CancelThreadContext.OWNER_IN_SUBMIT: CancelDispatchOutcome.QUEUED_REENTRANT,
}


class SafeCancelOrderTracker:
    """SRP collaborator owning live cancel-order dispatch and terminal-only cancel audit state."""

    def __init__(self, on_cancel_failure: CancelFailureCallback) -> None:
        self._on_cancel_failure = on_cancel_failure
        self._terminal_canceled_audit: List[str] = _BoundedFifoList(
            MAX_TRACKED_ORDER_HISTORY
        )
        self._queued_cancels: List[str] = []
        self._inflight_cancels: set[str] = set()
        self._frozen: bool = False

    @property
    def terminal_canceled_audit(self) -> List[str]:
        """Return the bounded terminal-only canceled order audit list."""
        return self._terminal_canceled_audit

    def request_cancel(
        self,
        client_order_id: str,
        *,
        context: CancelThreadContext,
    ) -> CancelDispatchOutcome:
        """Record a cancel request without marking the order terminally canceled."""
        cid = str(client_order_id or "").strip()
        if self._frozen:
            return CancelDispatchOutcome.FAILED_FROZEN
        if self.is_terminally_canceled(cid):
            return CancelDispatchOutcome.ALREADY_TERMINAL
        deferred = _DEFERRED_OUTCOMES.get(context)
        if deferred is not None:
            if cid and cid not in self._queued_cancels:
                self._queued_cancels.append(cid)
            return deferred
        if cid:
            self._inflight_cancels.add(cid)
        return CancelDispatchOutcome.DISPATCHED

    def mark_terminal_canceled(self, client_order_id: str) -> None:
        """Record terminal cancellation strictly upon `on_order_canceled` / `on_order_expired`."""
        cid = str(client_order_id or "").strip()
        if not cid:
            return
        self._inflight_cancels.discard(cid)
        if cid not in self._terminal_canceled_audit:
            self._terminal_canceled_audit.append(cid)

    def is_terminally_canceled(self, client_order_id: str) -> bool:
        """Return True iff `client_order_id` has been confirmed terminally canceled/expired."""
        cid = str(client_order_id or "").strip()
        return bool(cid and cid in self._terminal_canceled_audit)

    def drain_queued_cancels(self) -> Sequence[str]:
        """Drain and return queued off-thread or reentrant cancel `client_order_id`s."""
        drained = tuple(self._queued_cancels)
        self._queued_cancels.clear()
        return drained

    def record_failure(
        self,
        *,
        symbol: str,
        client_order_id: str,
        reason: str,
    ) -> None:
        """Freeze cancel dispatch and escalate cancel failure via `on_cancel_failure`."""
        cid = str(client_order_id or "").strip()
        self._inflight_cancels.discard(cid)
        self._frozen = True
        self._on_cancel_failure(
            CancelFailureContext(
                symbol=symbol,
                client_order_id=cid,
                reason=reason,
            )
        )


__all__ = ["SafeCancelOrderTracker"]
