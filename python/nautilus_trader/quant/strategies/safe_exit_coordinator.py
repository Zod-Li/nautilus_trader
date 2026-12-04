"""Safe-exit TTL coordination, external order claim normalization, and deduplicated OCO alerts."""

from __future__ import annotations

import logging
from decimal import Decimal
from typing import Any

from nautilus_trader.model import InstrumentId


logger = logging.getLogger(__name__)

TERMINAL_STOP_STATUSES: frozenset[str] = frozenset(
    {"CANCELED", "EXPIRED", "REJECTED", "DENIED", "FILLED"}
)


def _safe_decimal(val: Any, default: str = "0") -> Decimal:
    if val is None:
        return Decimal(default)
    if isinstance(val, Decimal):
        return val
    text = str(val).strip()
    if not text:
        return Decimal(default)
    return Decimal(text.split()[0])


def normalize_external_order_claims(instrument_id: str | InstrumentId) -> list[InstrumentId]:
    """Builds the strategy's `external_order_instrument_ids` claim list from `instrument_id`."""
    if isinstance(instrument_id, InstrumentId):
        return [instrument_id]
    text = str(instrument_id or "").strip()
    if not text:
        return []
    try:
        return [InstrumentId.from_str(text)]
    except Exception:
        return []


def notify_oco_fail_closed(
    actor: Any,
    *,
    symbol: str,
    broker_order_id: str,
    pos_qty: Decimal,
    reason: str,
) -> None:
    """Marks a protective OCO stop lost and triggers at most one fail-closed coverage alert."""
    oco_mon = getattr(actor, "oco_monitor", None) if actor is not None else None
    if oco_mon is None:
        return
    try:
        already_froze = False
        if broker_order_id and hasattr(oco_mon, "invalidate_protective_order"):
            res = oco_mon.invalidate_protective_order(
                symbol=symbol,
                broker_order_id=broker_order_id,
                reason=reason,
            )
            already_froze = bool(
                res is not None and getattr(res, "triggered_entry_freeze", False)
            )
        if not already_froze and hasattr(oco_mon, "verify_position_coverage"):
            oco_mon.verify_position_coverage(
                symbol=symbol,
                pos_qty=pos_qty,
                override_reason=reason,
            )
    except Exception as exc:
        logger.error(
            "Failed triggering fail-closed OCO alert for %s (%s): %s",
            symbol,
            reason,
            exc,
        )


def _partition_pending_stops_by_cache(
    strategy: Any, pending_cids: list[str]
) -> tuple[list[tuple[str, str, Any]], list[str]]:
    terminal_stops: list[tuple[str, str, Any]] = []
    still_open_cids: list[str] = []
    for cid in pending_cids:
        cached = strategy._lookup_order_in_cache(
            strategy._stop_orders_by_cid.get(cid) or cid
        )
        status_str = (
            strategy._normalized_order_status(cached) if cached is not None else ""
        )
        if status_str in TERMINAL_STOP_STATUSES:
            terminal_stops.append((cid, status_str, cached))
        else:
            still_open_cids.append(cid)
    return terminal_stops, still_open_cids


def _advance_terminal_stops_from_cache(
    strategy: Any, terminal_stops: list[tuple[str, str, Any]]
) -> None:
    for cid, status_str, cached in terminal_stops:
        if status_str == "FILLED":
            fill_qty = (
                _safe_decimal(getattr(cached, "filled_qty", 0), "0")
                if cached is not None
                else Decimal(0)
            )
            strategy._advance_pending_safe_exit_for_stop_event(
                cid,
                stop_filled=True,
                stop_fill_qty_dec=fill_qty,
            )
        else:
            strategy._advance_pending_safe_exit_for_stop_event(cid, stop_filled=False)


def _resolve_fail_closed_exit_qty(
    strategy: Any, target_inst: InstrumentId, spec: dict[str, Any]
) -> tuple[Decimal, Decimal]:
    current_abs_pos = abs(strategy._open_position_signed_qty(target_inst))
    had_cache_pos = bool(spec.get("had_open_position_in_cache", False))
    requested_qty = _safe_decimal(spec.get("quantity"), "0")
    if current_abs_pos > Decimal(0):
        remaining_qty = current_abs_pos
    elif not had_cache_pos:
        remaining_qty = requested_qty
    else:
        remaining_qty = Decimal(0)
    exit_qty = (
        min(requested_qty, remaining_qty)
        if requested_qty > Decimal(0) and remaining_qty > Decimal(0)
        else remaining_qty
    )
    return current_abs_pos, exit_qty


def _force_fail_closed_ttl_exit(
    strategy: Any,
    spec: dict[str, Any],
    terminal_stops: list[tuple[str, str, Any]],
    pending_cids: list[str],
    still_open_cids: list[str],
) -> None:
    sym: str = spec["symbol"]
    target_inst: InstrumentId = spec["instrument_id"]
    for cid, _st, _cached in terminal_stops:
        strategy._remove_tracked_stop_cid(cid, target_inst)

    unresolved_cids = still_open_cids or pending_cids
    logger.error(
        "Safe-exit TTL (15s) expired for %s while awaiting protective stop cancel %s; forcing fail-closed exit & freeze",
        sym,
        unresolved_cids,
    )
    strategy._exit_only_mode = True
    current_abs_pos, exit_qty = _resolve_fail_closed_exit_qty(strategy, target_inst, spec)
    strategy._notify_safe_exit_end(sym)
    if exit_qty > Decimal(0):
        exit_cid = strategy._execute_exit_order_submission(
            instrument_id=target_inst,
            exit_side=spec["exit_side"],
            quantity=exit_qty,
            reference_price=spec["reference_price"],
            reason_tag=f"{spec['reason_tag']}_TTL_TIMEOUT",
            signal_tags=spec.get("signal_tags"),
        )
        spec["submitted_exit_cid"] = exit_cid

    notify_oco_fail_closed(
        strategy._resolve_telemetry_actor(),
        symbol=sym,
        broker_order_id=unresolved_cids[0] if unresolved_cids else "",
        pos_qty=max(current_abs_pos, exit_qty),
        reason=f"SAFE_EXIT_TTL_TIMEOUT:{','.join(unresolved_cids)}",
    )


def _process_single_ttl_expiry(strategy: Any, inst_key: str) -> None:
    spec = strategy._pending_safe_exits.get(inst_key)
    strategy._safe_exit_ttl_alert_names.pop(inst_key, None)
    if spec is None:
        return

    pending_cids = sorted(spec.get("pending_stop_cids", set()))
    terminal_stops, still_open_cids = _partition_pending_stops_by_cache(
        strategy, pending_cids
    )
    if terminal_stops and not still_open_cids:
        statuses_summary = ", ".join(f"{cid}:{st}" for cid, st, _ in terminal_stops)
        logger.warning(
            "Safe-exit TTL timer fired for %s, but pending protective stop(s) %s "
            "are already terminal in cache (%s); advancing Phase-2 exit without false-positive ENTRY_FREEZE",
            spec["symbol"],
            [cid for cid, _, _ in terminal_stops],
            statuses_summary,
        )
        _advance_terminal_stops_from_cache(strategy, terminal_stops)
        return

    popped_spec = strategy._pending_safe_exits.pop(inst_key, None)
    if popped_spec is not None:
        _force_fail_closed_ttl_exit(
            strategy, popped_spec, terminal_stops, pending_cids, still_open_cids
        )


def handle_safe_exit_ttl_expiry(strategy: Any, event: Any = None) -> None:
    """Processes Safe-Exit 15s TTL timer expiry, verifying cache terminal status before freezing."""
    ev_name = str(getattr(event, "name", "") or "")
    matched_keys = [
        inst_key
        for inst_key, alert_name in list(strategy._safe_exit_ttl_alert_names.items())
        if (not ev_name or alert_name == ev_name) and inst_key in strategy._pending_safe_exits
    ]
    for inst_key in matched_keys:
        _process_single_ttl_expiry(strategy, inst_key)
