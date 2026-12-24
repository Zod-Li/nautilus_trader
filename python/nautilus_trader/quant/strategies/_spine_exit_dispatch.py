"""Cohesive Spine Exit Dispatch and FIFO lot-target allocation for bound `ExitRouter` strategies."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from quant_kernel.contracts import ClearPolicyKind
from quant_kernel.contracts import ExitIntent
from quant_kernel.contracts import ExitReason
from quant_kernel.contracts import ExitTiming
from quant_kernel.contracts import FactOwner
from quant_kernel.contracts import HealthDetailCode
from quant_kernel.contracts import HealthFactKind
from quant_kernel.contracts import HealthFactWrite
from quant_kernel.contracts import HealthScope
from quant_kernel.contracts import LotId
from quant_kernel.contracts import ScopeKind

from nautilus_trader.model import InstrumentId
from nautilus_trader.quant.contracts.execution_seams import StrategyGovernancePort
from nautilus_trader.quant.contracts.position_book import LotView
from nautilus_trader.quant.strategies import protective_stop_models as _m


_log = logging.getLogger(__name__)
_ET_ZONE = ZoneInfo("America/New_York")

_REASON_TAG_RULES: tuple[tuple[tuple[str, ...], ExitReason], ...] = (
    (
        ("UNRECOVERABLE", "T_NAKED", "PROTECTION", "PROTECTIVE_STOP"),
        ExitReason.PROTECTIVE_COVERAGE_UNRECOVERABLE,
    ),
    (("CIRCUIT",), ExitReason.CIRCUIT_DEMOTED),
    (("HORIZON",), ExitReason.HORIZON_MATURITY),
    (("ALPHA", "RANK"), ExitReason.ALPHA_RANK_DECAY),
    (("STOP_BREACH", "STOP_LOSS", "CORRECTED_BAR_STOP"), ExitReason.STOP_BREACH),
)


@dataclass(frozen=True, slots=True)
class BoundSpineExitSpec:
    """Named exit specification dispatched through a bound `ExitRouter`."""

    instrument_id: InstrumentId
    quantity: Decimal
    reason_tag: str
    timing: ExitTiming = ExitTiming.NOW_IF_RTH_ELSE_NEXT_OPEN


def map_reason_tag_to_exit_reason(reason_tag: str) -> ExitReason:
    """Map strategy/slot exit reason tags to exact `ExitReason` enum values."""
    tag_u = str(reason_tag or "").strip().upper()
    for tokens, exit_reason in _REASON_TAG_RULES:
        if any(tok in tag_u for tok in tokens):
            return exit_reason
    return ExitReason.THESIS_INVALIDATED_SEVERE


def allocate_fifo_lot_views(
    views: Sequence[LotView],
    total_qty: Decimal,
) -> tuple[tuple[LotId, Decimal], ...]:
    """Allocate `total_qty` across open `LotView`s in FIFO order (never double-counting sums)."""
    remaining = total_qty
    targets: list[tuple[LotId, Decimal]] = []
    for lv in views:
        if lv.open_qty <= Decimal(0) or remaining <= Decimal(0):
            continue
        alloc = min(lv.open_qty, remaining)
        targets.append((lv.lot, alloc))
        remaining -= alloc
    return tuple(targets)


def _resolve_fallback_lot_id(bindings: object, inst: InstrumentId) -> LotId | None:
    lots_fn = getattr(bindings, "resolve_lots_fn", None)
    if callable(lots_fn):
        lot_ids = lots_fn(inst, "")
        if len(lot_ids) == 1:
            return lot_ids[0]
    lot_fn = getattr(bindings, "resolve_lot_fn", None)
    if callable(lot_fn) and (resolved := lot_fn(inst, "")) is not None:
        return resolved
    return getattr(bindings, "lot_id", None)


def resolve_spine_lot_targets(
    bindings: object,
    inst: InstrumentId,
    total_qty: Decimal,
) -> tuple[tuple[LotId, Decimal], ...]:
    """Resolve `(LotId, per_lot_qty)` targets in FIFO order for `ProtectiveCoverage` or `StrategySafety` bindings."""
    if bindings is None or total_qty <= Decimal(0):
        return ()
    views_fn = getattr(bindings, "resolve_lot_views_fn", None)
    if callable(views_fn):
        views = views_fn(inst, "")
        if views and (targets := allocate_fifo_lot_views(views, total_qty)):
            return targets
    eff_lot = _resolve_fallback_lot_id(bindings, inst)
    return ((eff_lot, total_qty),) if eff_lot is not None else ()


def resolve_spine_session_and_ns(bindings: object, now_ns: int = 0) -> tuple[date, int]:
    """Resolve authoritative ET trading session and nanosecond timestamp from spine calendar or `now_ns`."""
    now_fn = getattr(bindings, "now_instant_fn", None)
    if callable(now_fn):
        inst_now = now_fn()
        return inst_now.trading_session, (now_ns if now_ns > 0 else inst_now.now_ns)
    if now_ns > 0:
        return datetime.fromtimestamp(now_ns / 1_000_000_000, tz=_ET_ZONE).date(), now_ns
    now_et = datetime.now(_ET_ZONE)
    return now_et.date(), int(now_et.timestamp() * 1_000_000_000)


def _submit_exit_spec_intents(
    bindings: object,
    exit_spec: BoundSpineExitSpec,
    reason: ExitReason,
    now_ns: int = 0,
) -> tuple[ExitIntent, ...]:
    exit_router = getattr(bindings, "exit_router", None)
    pos_key = getattr(bindings, "position_key", None)
    if exit_router is None or pos_key is None:
        return ()
    targets = resolve_spine_lot_targets(bindings, exit_spec.instrument_id, exit_spec.quantity)
    if not targets:
        return ()
    session_date, eff_ns = resolve_spine_session_and_ns(bindings, now_ns)
    submitted: list[ExitIntent] = []
    for lot_id, lot_qty in targets:
        intent = ExitIntent(
            lot=lot_id,
            position_key=pos_key,
            requested_qty=lot_qty,
            reason=reason,
            timing=exit_spec.timing,
            issued_session=session_date,
            issued_at_ns=eff_ns,
        )
        exit_router.submit(intent)
        submitted.append(intent)
    return tuple(submitted)


def submit_spine_exit_intents(
    bindings: object,
    inst: InstrumentId,
    total_qty: Decimal,
    reason: ExitReason,
    now_ns: int = 0,
) -> tuple[ExitIntent, ...]:
    """Submit per-lot `ExitIntent`s to `ExitRouter` with `NOW_IF_RTH_ELSE_NEXT_OPEN` timing."""
    spec = BoundSpineExitSpec(
        instrument_id=inst,
        quantity=total_qty,
        reason_tag=reason.value,
        timing=ExitTiming.NOW_IF_RTH_ELSE_NEXT_OPEN,
    )
    return _submit_exit_spec_intents(bindings, spec, reason, now_ns)


def raise_missing_lot_exit_failed_fact(
    fact_store: object | None,
    symbol: str,
    session_date: date,
    now_ns: int,
) -> None:
    """Raise `EXIT_EXECUTION_FAILED (HUMAN_ACK)` when an exit cannot resolve any live `LotId`."""
    if fact_store is None or not callable(getattr(fact_store, "raise_fact", None)):
        return
    fact_store.raise_fact(
        HealthFactWrite(
            kind=HealthFactKind.EXIT_EXECUTION_FAILED,
            scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=symbol.upper()),
            owner=FactOwner.NAUTILUS_EXIT,
            detail=HealthDetailCode.TICKET_TERMINAL_OR_CANCEL_STUCK,
            clear_policy=ClearPolicyKind.HUMAN_ACK,
            observed_session=session_date,
            observed_at_ns=now_ns,
        )
    )


def dispatch_bound_spine_exit(
    bindings: object,
    governance: StrategyGovernancePort | None,
    exit_spec: BoundSpineExitSpec,
    now_ns: int = 0,
) -> str:
    """Route a strategy or slot exit exclusively through bound `ExitRouter` (raises `EXIT_EXECUTION_FAILED` if no lot)."""
    reason = map_reason_tag_to_exit_reason(exit_spec.reason_tag)
    intents = _submit_exit_spec_intents(bindings, exit_spec, reason, now_ns)
    sym = _m.normalize_symbol(exit_spec.instrument_id)
    if intents:
        if governance is not None:
            governance.begin_safe_exit(sym)
        return f"EXIT_ROUTER:{sym}:{intents[0].lot.value}"
    session_date, eff_ns = resolve_spine_session_and_ns(bindings, now_ns)
    raise_missing_lot_exit_failed_fact(
        getattr(bindings, "fact_store", None),
        sym,
        session_date,
        eff_ns,
    )
    _log.critical(
        "ExitRouter bound for %s (reason=%s, qty=%s) but exit_router/pos_key/LotId unavailable; raised EXIT_EXECUTION_FAILED",
        exit_spec.instrument_id,
        exit_spec.reason_tag,
        exit_spec.quantity,
    )
    return ""


def emit_protection_coverage_gap(
    bindings: object | None,
    symbol: str,
    abs_pos: Decimal,
    now_ns: int,
    inst: InstrumentId | None = None,
) -> ExitIntent | None:
    """Raise `EXIT_EXECUTION_FAILED` (`NAUTILUS_EXIT`, `HUMAN_ACK`) and emit per-lot unrecoverable exit intents."""
    if bindings is None:
        return None
    session_date, eff_ns = resolve_spine_session_and_ns(bindings, now_ns)
    fact_store = getattr(bindings, "fact_store", None)
    if fact_store is not None and callable(getattr(fact_store, "raise_fact", None)):
        fact_store.raise_fact(
            HealthFactWrite(
                kind=HealthFactKind.EXIT_EXECUTION_FAILED,
                scope=HealthScope(kind=ScopeKind.SYMBOL, symbol=symbol.upper()),
                owner=FactOwner.NAUTILUS_EXIT,
                detail=HealthDetailCode.STOP_QTY_OR_PRICE_DEFICIT,
                clear_policy=ClearPolicyKind.HUMAN_ACK,
                observed_session=session_date,
                observed_at_ns=eff_ns,
            )
        )
    if abs_pos <= Decimal(0):
        return None
    eff_inst = inst or InstrumentId.from_str(f"{symbol.upper()}.ALPACA")
    intents = submit_spine_exit_intents(
        bindings,
        eff_inst,
        abs_pos,
        ExitReason.PROTECTIVE_COVERAGE_UNRECOVERABLE,
        eff_ns,
    )
    if not intents:
        _log.error(
            "Cannot submit ExitRouter exit for %s: no live UUID LotId in LotLedger",
            symbol,
        )
        return None
    return intents[0]


__all__ = [
    "BoundSpineExitSpec",
    "allocate_fifo_lot_views",
    "dispatch_bound_spine_exit",
    "emit_protection_coverage_gap",
    "map_reason_tag_to_exit_reason",
    "raise_missing_lot_exit_failed_fact",
    "resolve_spine_lot_targets",
    "resolve_spine_session_and_ns",
    "submit_spine_exit_intents",
]
