"""Layer-2 daily trading directive and composable sleeve directive contracts."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import ExitAndStopKind
from quant_kernel.contracts import LotId
from quant_kernel.contracts import Market
from quant_kernel.contracts import SizingDecision
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import VerifiedSevereEvent

from nautilus_trader.quant.contracts import BookPosition
from nautilus_trader.quant.contracts.ports import EntryWindow


NATIVE_SLEEVE_DIRECT_TAG: str = "NATIVE_SLEEVE_DIRECT"
_SPAWN_SUFFIX_RE = re.compile(r"-E\d+$")


def canonical_root_client_order_id(cid: str) -> str:
    """Strip trailing ExecAlgorithm spawn suffix (`-E<digits>$`) without truncating `-ENTRY` tokens."""
    return _SPAWN_SUFFIX_RE.sub("", str(cid or ""))


def canonical_fill_timestamp_ns(event: object, fallback_now_ns: int = 0) -> int:
    """Resolve fill timestamp ns (`ts_event` -> `ts_init` -> `fallback_now_ns` -> UTC now; never 1970-01-01)."""
    ev_ts = int(event.ts_event) if hasattr(event, "ts_event") and event.ts_event else 0
    if ev_ts > 0:
        return ev_ts
    init_ts = int(event.ts_init) if hasattr(event, "ts_init") and event.ts_init else 0
    if init_ts > 0:
        return init_ts
    if fallback_now_ns > 0:
        return int(fallback_now_ns)
    return int(datetime.now(UTC).timestamp() * 1_000_000_000)


def canonical_entry_fill_token(event: object, ts_ns: int, qty: Decimal) -> str:
    """Single-source idempotency token (`trade_id` -> `event_id` -> `f'{ts_ns}:{qty}'`)."""
    if hasattr(event, "trade_id") and event.trade_id:
        return str(event.trade_id)
    if hasattr(event, "event_id") and event.event_id:
        return str(event.event_id)
    return f"{ts_ns}:{qty}"


class CarryOverDirective(StrEnum):
    """Authoritative daily carry-over directives for open managed lots."""

    HOLD = "HOLD"
    TIGHTEN_STOP = "TIGHTEN_STOP"
    EXIT_HORIZON = "EXIT_HORIZON"
    EXIT_THESIS_SEVERE = "EXIT_THESIS_SEVERE"
    EXIT_CIRCUIT = "EXIT_CIRCUIT"
    EXIT_ALPHA_DECAY = "EXIT_ALPHA_DECAY"
    TRIM_REBALANCE = "TRIM_REBALANCE"


class DirectiveProvenance(StrEnum):
    """Source authority of a compiled `DailyDirective`."""

    COMMITTEE = "COMMITTEE"
    DETERMINISTIC_FALLBACK = "DETERMINISTIC_FALLBACK"


@dataclass(frozen=True, slots=True)
class LockedEntryItem:
    """Locked daily entry item with single-source sizing and adverse-drop abort floor."""

    plan_item_id: str
    symbol: str
    archetype: StrategyArchetypeId
    entry_window: EntryWindow
    worst_limit_price: Decimal
    stop_price: Decimal
    sizing: SizingDecision
    sleeve_id: StrategySleeveId | None = None
    phase_b_release_rank: int | None = None
    adverse_drop_floor_price: Decimal | None = None


@dataclass(frozen=True, slots=True)
class HoldCarryOver:
    """Hold existing lot unchanged."""

    lot: LotId
    directive: CarryOverDirective = CarryOverDirective.HOLD


@dataclass(frozen=True, slots=True)
class TightenStopCarryOver:
    """Monotonically tighten lot protective stop."""

    lot: LotId
    tightened_stop: Decimal
    directive: CarryOverDirective = CarryOverDirective.TIGHTEN_STOP

    def __post_init__(self) -> None:
        if not self.tightened_stop.is_finite() or self.tightened_stop <= Decimal(0):
            raise ValueError(f"TightenStopCarryOver.tightened_stop must be finite > 0, got {self.tightened_stop!r}")


@dataclass(frozen=True, slots=True)
class ExitHorizonCarryOver:
    """Exit lot at horizon maturity."""

    lot: LotId
    directive: CarryOverDirective = CarryOverDirective.EXIT_HORIZON


@dataclass(frozen=True, slots=True)
class ExitThesisSevereCarryOver:
    """Exit lot due to verified severe catalyst invalidation."""

    lot: LotId
    severe_event: VerifiedSevereEvent
    directive: CarryOverDirective = CarryOverDirective.EXIT_THESIS_SEVERE


@dataclass(frozen=True, slots=True)
class ExitCircuitCarryOver:
    """Exit lot due to circuit breaker demotion."""

    lot: LotId
    directive: CarryOverDirective = CarryOverDirective.EXIT_CIRCUIT


@dataclass(frozen=True, slots=True)
class ExitAlphaDecayCarryOver:
    """Exit lot due to alpha rank decay."""

    lot: LotId
    directive: CarryOverDirective = CarryOverDirective.EXIT_ALPHA_DECAY


@dataclass(frozen=True, slots=True)
class TrimRebalanceCarryOver:
    """Partial rebalance trim for an open lot."""

    lot: LotId
    trim_qty: Decimal
    directive: CarryOverDirective = CarryOverDirective.TRIM_REBALANCE

    def __post_init__(self) -> None:
        if self.trim_qty <= Decimal(0):
            raise ValueError(f"TrimRebalanceCarryOver.trim_qty must be > 0, got {self.trim_qty}")


CarryOverDecision = (
    HoldCarryOver
    | TightenStopCarryOver
    | ExitHorizonCarryOver
    | ExitThesisSevereCarryOver
    | ExitCircuitCarryOver
    | ExitAlphaDecayCarryOver
    | TrimRebalanceCarryOver
)


@dataclass(frozen=True, slots=True)
class ComposableSleeveConfig:
    """Configuration for a `1 Sleeve = 1 Strategy` singleton executor."""

    sleeve_id: StrategySleeveId
    broker: BrokerId
    environment: Environment
    bar_timeframe: str


@dataclass(frozen=True, slots=True)
class SleeveRebalanceDirective:
    """Per-sleeve Phase-A exits and Phase-B waterfilling entries."""

    sleeve_id: StrategySleeveId
    blueprint_id: str
    exit_kind: ExitAndStopKind
    phase_a_exits: tuple[CarryOverDecision, ...]
    phase_b_entries: tuple[LockedEntryItem, ...]


@dataclass(frozen=True, slots=True)
class DailyDirective:
    """Atomic session directive consumed by live trading nodes."""

    trading_date: date
    market: Market
    entries: tuple[LockedEntryItem, ...]
    carry_over: tuple[CarryOverDecision, ...]
    provenance: DirectiveProvenance
    sleeve_directives: tuple[SleeveRebalanceDirective, ...] = ()


@dataclass(frozen=True, slots=True)
class SessionContext:
    """Pre-market session input context passed to `DirectiveCompiler`."""

    trading_date: date
    market: Market
    deadline_et: datetime
    book: tuple[BookPosition, ...]


__all__ = [
    "CarryOverDecision",
    "CarryOverDirective",
    "ComposableSleeveConfig",
    "DailyDirective",
    "DirectiveProvenance",
    "ExitAlphaDecayCarryOver",
    "ExitCircuitCarryOver",
    "ExitHorizonCarryOver",
    "ExitThesisSevereCarryOver",
    "HoldCarryOver",
    "LockedEntryItem",
    "SessionContext",
    "SleeveRebalanceDirective",
    "TightenStopCarryOver",
    "TrimRebalanceCarryOver",
]
