"""Layer-2 read-only live position book contract (`LotView`, `BookPosition`, `LivePositionBookPort`)."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Protocol
from typing import runtime_checkable

import psycopg2
from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import DsnResolutionMode
from quant_kernel.contracts import Environment
from quant_kernel.contracts import LotId
from quant_kernel.contracts import ManagementClass
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.ports import FactorLinkageShare


@dataclass(frozen=True, slots=True)
class LotView:
    """Read-only view of a single open managed lot."""

    lot: LotId
    archetype: StrategyArchetypeId
    opened_session: date
    horizon_sessions: int
    open_qty: Decimal
    avg_entry_price: Decimal
    current_stop: Decimal
    factor_linkage: tuple[FactorLinkageShare, ...]
    sleeve_id: StrategySleeveId | None = None


@dataclass(frozen=True, slots=True)
class BookPosition:
    """Read-only consolidated position linking broker truth and managed lots."""

    key: PositionKey
    management: ManagementClass
    broker_qty: Decimal
    managed_qty: Decimal
    lots: tuple[LotView, ...]


@runtime_checkable
class LivePositionBookPort(Protocol):
    """Strictly read-only query port returning current open book positions (no `as_of`)."""

    def open_positions_now(self) -> tuple[BookPosition, ...]:
        """Return current open positions across broker and lot ledger."""
        ...


_QTY_TOLERANCE = Decimal("0.000001")


def _as_decimal(val: object) -> Decimal:
    return val if isinstance(val, Decimal) else Decimal(str(val))


def _decode_factors(raw: object) -> tuple[FactorLinkageShare, ...]:
    if isinstance(raw, str):
        parsed = json.loads(raw) if raw else []
    elif isinstance(raw, list):
        parsed = raw
    else:
        return ()
    out: list[FactorLinkageShare] = []
    for item in parsed:
        if isinstance(item, dict) and "factor_id" in item and "share" in item:
            out.append(
                FactorLinkageShare(
                    factor_id=str(item["factor_id"]),
                    share=float(item["share"]),
                )
            )
    return tuple(out)


def _classify_management(
    broker_qty: Decimal,
    managed_qty: Decimal,
    has_managed_lots: bool,
    has_external_decl: bool,
) -> ManagementClass:
    if broker_qty < Decimal(0):
        return ManagementClass.ORPHAN
    if has_external_decl:
        return ManagementClass.EXTERNAL_DECLARED
    if broker_qty > managed_qty + _QTY_TOLERANCE:
        return ManagementClass.ORPHAN
    if broker_qty > Decimal(0) and not has_managed_lots:
        return ManagementClass.ORPHAN
    return ManagementClass.MANAGED


def _fetch_broker_positions(
    dsn: str,
    environment: Environment | None,
) -> dict[tuple[str, str, str], Decimal]:
    conn = psycopg2.connect(dsn, connect_timeout=3)
    try:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            if environment is not None:
                cur.execute(
                    """
                    SELECT lower(broker), upper(environment), upper(symbol),
                           CASE WHEN lower(side) = 'short' OR qty < 0 THEN -ABS(qty) ELSE ABS(qty) END
                      FROM trading_positions
                     WHERE upper(environment) = %s
                       AND ABS(qty) > 0
                    """,
                    (environment.value,),
                )
            else:
                cur.execute(
                    """
                    SELECT lower(broker), upper(environment), upper(symbol),
                           CASE WHEN lower(side) = 'short' OR qty < 0 THEN -ABS(qty) ELSE ABS(qty) END
                      FROM trading_positions
                     WHERE upper(environment) IN ('PAPER', 'LIVE')
                       AND ABS(qty) > 0
                    """
                )
            rows: dict[tuple[str, str, str], Decimal] = {}
            for broker_s, env_s, sym_s, qty_v in cur.fetchall():
                key_t = (str(broker_s), str(env_s), str(sym_s))
                rows[key_t] = rows.get(key_t, Decimal(0)) + _as_decimal(qty_v)
            return rows
    finally:
        conn.close()


def _fetch_lot_rows(
    dsn: str,
    environment: Environment | None,
) -> dict[tuple[str, str, str], list[tuple[str, str, LotView | None]]]:
    conn = psycopg2.connect(dsn, connect_timeout=3)
    try:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            if environment is not None:
                cur.execute(
                    """
                    SELECT broker, environment, symbol, lot_id::text, management,
                           archetype, opened_session, horizon_sessions, open_qty,
                           avg_entry_price, current_stop, factor_linkage, sleeve_id
                      FROM position_lots
                     WHERE closed_at IS NULL
                       AND (open_qty > 0 OR management = 'EXTERNAL_DECLARED')
                       AND environment = %s
                     ORDER BY opened_session ASC, created_at ASC, lot_id ASC
                    """,
                    (environment.value,),
                )
            else:
                cur.execute(
                    """
                    SELECT broker, environment, symbol, lot_id::text, management,
                           archetype, opened_session, horizon_sessions, open_qty,
                           avg_entry_price, current_stop, factor_linkage, sleeve_id
                      FROM position_lots
                     WHERE closed_at IS NULL
                       AND (open_qty > 0 OR management = 'EXTERNAL_DECLARED')
                       AND environment IN ('PAPER', 'LIVE')
                     ORDER BY opened_session ASC, created_at ASC, lot_id ASC
                    """
                )
            return _group_lot_rows(cur.fetchall())
    finally:
        conn.close()


def _parse_optional_sleeve_id(raw: object) -> StrategySleeveId | None:
    text = str(raw).strip().upper() if raw is not None else ""
    if not text:
        return None
    try:
        return StrategySleeveId(text)
    except ValueError:
        return None


def _group_lot_rows(
    raw_rows: list[tuple[object, ...]],
) -> dict[tuple[str, str, str], list[tuple[str, str, LotView | None]]]:
    grouped: dict[tuple[str, str, str], list[tuple[str, str, LotView | None]]] = {}
    for row in raw_rows:
        key_t = (str(row[0]).lower(), str(row[1]).upper(), str(row[2]).upper())
        mgmt = str(row[4])
        open_qty = _as_decimal(row[8])
        lot_view: LotView | None = None
        if open_qty > Decimal(0):
            opened = row[6] if isinstance(row[6], date) else date.fromisoformat(str(row[6]))
            raw_sleeve = row[12] if len(row) > 12 else None
            lot_view = LotView(
                lot=LotId(value=str(row[3])),
                archetype=StrategyArchetypeId(str(row[5])),
                opened_session=opened,
                horizon_sessions=int(str(row[7])),
                open_qty=open_qty,
                avg_entry_price=_as_decimal(row[9]),
                current_stop=_as_decimal(row[10]),
                factor_linkage=_decode_factors(row[11]),
                sleeve_id=_parse_optional_sleeve_id(raw_sleeve),
            )
        grouped.setdefault(key_t, []).append((mgmt, str(row[3]), lot_view))
    return grouped


class LivePositionBook(LivePositionBookPort):
    """Fail-Closed read-only live position book consolidating broker truth and `position_lots`."""

    def __init__(
        self,
        dsn: str | None = None,
        *,
        environment: Environment | None = None,
    ) -> None:
        from quant_kernel.contracts import require_runtime_environment

        self._dsn = resolve_database_dsn(dsn, mode=DsnResolutionMode.REQUIRED)
        self._environment = require_runtime_environment(environment)

    def open_positions_now(self) -> tuple[BookPosition, ...]:
        """Query current open positions read-only across `trading_positions` and `position_lots`."""
        broker_map = _fetch_broker_positions(self._dsn, self._environment)
        lot_map = _fetch_lot_rows(self._dsn, self._environment)
        all_keys = sorted(set(broker_map.keys()) | set(lot_map.keys()))
        positions: list[BookPosition] = []
        for broker_s, env_s, sym_s in all_keys:
            key = PositionKey(
                broker=BrokerId(broker_s),
                environment=Environment(env_s),
                symbol=sym_s,
            )
            broker_qty = broker_map.get((broker_s, env_s, sym_s), Decimal(0))
            raw_lots = lot_map.get((broker_s, env_s, sym_s), [])
            managed_views = tuple(
                view for mgmt, _, view in raw_lots if mgmt == "MANAGED" and view is not None
            )
            has_external = any(mgmt == "EXTERNAL_DECLARED" for mgmt, _, _ in raw_lots)
            managed_qty = sum((lv.open_qty for lv in managed_views), Decimal(0))
            if broker_qty == Decimal(0) and managed_qty == Decimal(0) and not has_external:
                continue
            mgmt_class = _classify_management(
                broker_qty,
                managed_qty,
                bool(managed_views),
                has_external,
            )
            positions.append(
                BookPosition(
                    key=key,
                    management=mgmt_class,
                    broker_qty=broker_qty,
                    managed_qty=managed_qty,
                    lots=managed_views,
                )
            )
        return tuple(positions)


__all__ = [
    "BookPosition",
    "LivePositionBook",
    "LivePositionBookPort",
    "LotView",
]
