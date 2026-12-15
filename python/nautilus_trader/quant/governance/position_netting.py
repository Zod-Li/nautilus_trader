"""Broker-symbol net open position aggregation over Nautilus Cache positions."""

from __future__ import annotations

import logging
from dataclasses import replace
from decimal import Decimal
from typing import Any

from nautilus_trader.quant.governance.order_meta_cache import normalize_symbol
from nautilus_trader.quant.governance.order_meta_cache import to_decimal
from nautilus_trader.quant.governance.telemetry_pg_store import PositionUpsertRequest


logger = logging.getLogger(__name__)


def _try_cache_list(cache: Any, attr: str) -> list[Any] | None:
    fn = getattr(cache, attr, None)
    if not callable(fn):
        return None
    try:
        return list(fn() or [])
    except Exception as exc:
        logger.warning("Failed reading cache.%s(): %s", attr, exc)
        return None


def safe_cache_list(cache: Any, attr: str) -> list[Any]:
    """Safely invoke a list-returning accessor on a Nautilus Cache object."""
    items = _try_cache_list(cache, attr)
    return items if items is not None else []


def _position_symbol(pos: Any) -> str:
    raw = getattr(pos, "instrument_id", "") or getattr(pos, "symbol", "")
    return normalize_symbol(raw)


def iter_open_positions_for_symbol(cache: Any | None, symbol: str) -> list[Any] | None:
    """Return open Nautilus Cache positions matching `symbol`, or None if cache lookup failed/unavailable."""
    norm_sym = normalize_symbol(symbol)
    if cache is None or not norm_sym:
        return None
    raw = _try_cache_list(cache, "positions_open")
    if raw is None:
        raw = _try_cache_list(cache, "positions")
    if raw is None:
        return None
    return [pos for pos in raw if not bool(getattr(pos, "is_closed", False)) and _position_symbol(pos) == norm_sym]


def signed_position_qty(pos: Any) -> Decimal:
    """Return signed open quantity (`+qty` for long, `-qty` for short)."""
    qty = abs(to_decimal(getattr(pos, "quantity", None), "0"))
    side_raw = str(getattr(pos, "side", "") or "").upper()
    return -qty if "SHORT" in side_raw else qty


def net_open_qty_from_positions(positions: list[Any], symbol: str) -> Decimal:
    """Return absolute net open quantity for `symbol` across an arbitrary list of position objects."""
    norm_sym = normalize_symbol(symbol)
    if not norm_sym:
        return Decimal(0)
    net_signed = Decimal(0)
    for pos in positions:
        if bool(getattr(pos, "is_closed", False)) or _position_symbol(pos) != norm_sym:
            continue
        net_signed += signed_position_qty(pos)
    return abs(net_signed)


def _extract_strategy_id(pos: Any) -> str:
    return str(getattr(pos, "strategy_id", "") or "").strip()


def _pick_preferred_strategy(positions: list[Any], fallback: str) -> str:
    sids = sorted({sid for pos in positions if (sid := _extract_strategy_id(pos))})
    non_external = [sid for sid in sids if sid.upper() != "EXTERNAL"]
    clean_fallback = str(fallback or "").strip()
    if clean_fallback in non_external:
        return clean_fallback
    if non_external:
        return non_external[0]
    return sids[0] if sids else fallback


def _weighted_avg_entry_price(positions: list[Any], fallback: Decimal) -> Decimal:
    total_qty = Decimal(0)
    weighted_notional = Decimal(0)
    for pos in positions:
        qty = abs(to_decimal(getattr(pos, "quantity", None), "0"))
        px = to_decimal(getattr(pos, "avg_px_open", None), "0")
        total_qty += qty
        weighted_notional += qty * px
    return (weighted_notional / total_qty) if total_qty > Decimal(0) else fallback


def _sum_symbol_realized_pnl(cache: Any | None, open_positions: list[Any], req: PositionUpsertRequest) -> Decimal:
    norm_sym = normalize_symbol(req.symbol)
    all_positions = _try_cache_list(cache, "positions") if cache is not None else None
    if all_positions is not None:
        matching = [pos for pos in all_positions if _position_symbol(pos) == norm_sym]
        if matching:
            return sum((to_decimal(getattr(pos, "realized_pnl", None), "0") for pos in matching), Decimal(0))
    open_rpnl = sum((to_decimal(getattr(pos, "realized_pnl", None), "0") for pos in open_positions), Decimal(0))
    closed_rpnl = req.realized_pnl if req.event_type == "POSITION_CLOSED" else Decimal(0)
    return open_rpnl + closed_rpnl


def _same_side_positions(open_positions: list[Any], is_short: bool) -> list[Any]:
    return [
        pos for pos in open_positions
        if (signed_position_qty(pos) < Decimal(0) if is_short else signed_position_qty(pos) > Decimal(0))
    ]


def aggregate_symbol_position_row(cache: Any | None, req: PositionUpsertRequest) -> PositionUpsertRequest:
    """Aggregate all currently open Nautilus Cache positions for `req.symbol` into one net `(broker, symbol)` row."""
    open_positions = iter_open_positions_for_symbol(cache, req.symbol)
    if open_positions is None:
        return req
    if not open_positions:
        if req.event_type == "POSITION_CLOSED" or req.qty <= Decimal(0):
            return replace(req, realized_pnl=_sum_symbol_realized_pnl(cache, [], req))
        return req
    net_signed = sum((signed_position_qty(pos) for pos in open_positions), Decimal(0))
    ts_last = max([req.last_bar_ts] + [int(getattr(pos, "ts_last", 0) or 0) for pos in open_positions])
    total_rpnl = _sum_symbol_realized_pnl(cache, open_positions, req)
    if net_signed == Decimal(0):
        return replace(req, qty=Decimal(0), realized_pnl=total_rpnl, last_bar_ts=ts_last)
    is_short = net_signed < Decimal(0)
    same_side = _same_side_positions(open_positions, is_short)
    return replace(
        req,
        qty=abs(net_signed),
        side="short" if is_short else "long",
        avg_entry_price=_weighted_avg_entry_price(same_side, req.avg_entry_price),
        strategy_id=_pick_preferred_strategy(same_side, req.strategy_id),
        realized_pnl=total_rpnl,
        last_bar_ts=ts_last,
    )


__all__ = [
    "aggregate_symbol_position_row",
    "iter_open_positions_for_symbol",
    "net_open_qty_from_positions",
    "safe_cache_list",
    "signed_position_qty",
]
