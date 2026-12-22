"""Layer-2 control-intent consumer and execution lease/fence guard contracts."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol
from typing import runtime_checkable

from quant_kernel.contracts import Environment

from nautilus_trader.quant.contracts.ports import SessionInstant


class FenceEpochMismatchError(RuntimeError):
    """Raised when `BROKER_FENCE_EPOCH` in PostgreSQL exceeds the local pinned epoch."""


class ControlIntentKind(StrEnum):
    """Control-plane intents consumed by Nautilus via PG NOTIFY / polling."""

    KILL_SWITCH = "KILL_SWITCH"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    FENCE_EPOCH_ADVANCED = "FENCE_EPOCH_ADVANCED"


@dataclass(frozen=True, slots=True)
class ControlIntentEvent:
    """Immutable control-intent notification payload."""

    kind: ControlIntentKind
    environment: Environment
    fence_epoch: int
    reason: str
    observed_at_ns: int
    symbol: str = ""
    plan_item_id: str = ""


@runtime_checkable
class ControlIntentConsumerPort(Protocol):
    """Port consuming PG control-plane kill-switch and cancel intents."""

    def poll_and_apply(self, now: SessionInstant) -> tuple[ControlIntentEvent, ...]:
        """Poll pending control intents and route them to `ExitRouter` / cancel."""
        ...


@runtime_checkable
class ExecutionLeaseGuardPort(Protocol):
    """Port renewing `NAUTILUS_EXECUTION_LEASE` and verifying `BROKER_FENCE_EPOCH`."""

    def renew_lease(self, now: SessionInstant, *, expected_epoch: int | None = None) -> int:
        """Atomically verify optional `expected_epoch` then renew `NAUTILUS_EXECUTION_LEASE`."""
        ...

    def current_fence_epoch(self) -> int:
        """Return latest observed `BROKER_FENCE_EPOCH`."""
        ...

    def assert_fence_epoch_current(self, expected_epoch: int) -> None:
        """Fail-closed check before order submission when fence epoch advanced."""
        ...


__all__ = [
    "ControlIntentConsumerPort",
    "ControlIntentEvent",
    "ControlIntentKind",
    "ExecutionLeaseGuardPort",
    "FenceEpochMismatchError",
]
