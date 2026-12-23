"""PostgreSQL Fail-Closed `LotLedger` enforcing lot-level stops, FIFO exits, and I-C6 exclusivity."""

from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from datetime import date
from datetime import datetime
from decimal import ROUND_DOWN
from decimal import Decimal
from typing import Iterator

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor
from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import DsnResolutionMode
from quant_kernel.contracts import Environment
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import SleeveAssignmentError
from quant_kernel.contracts import StrategyArchetypeId
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.ports import CorporateActionAdjustment
from nautilus_trader.quant.contracts.ports import EntryFillView
from nautilus_trader.quant.contracts.ports import ExitFillView
from nautilus_trader.quant.contracts.ports import FactorLinkageShare
from nautilus_trader.quant.contracts.ports import LotLedgerPort
from nautilus_trader.quant.contracts.ports import StopRatchetOutcome
from nautilus_trader.quant.contracts.ports import StopRatchetResult
from nautilus_trader.quant.contracts.position_book import LotView


_QTY_TOLERANCE = Decimal("0.000001")


def _quantize_rule_612(price: Decimal) -> Decimal:
    tick = Decimal("0.01") if price >= Decimal("1.00") else Decimal("0.0001")
    return price.quantize(tick, rounding=ROUND_DOWN)


def _is_lot_exempt_from_split(
    row: tuple[object, ...],
    adj: CorporateActionAdjustment,
    ex_date: date | None,
) -> bool:
    last_ca_id = int(str(row[5])) if row[5] is not None else None
    if last_ca_id == adj.corporate_action_id:
        return True
    if ex_date is not None and len(row) > 6 and row[6] is not None:
        opened = row[6]
        if isinstance(opened, date) and opened >= ex_date:
            return True
    return False


def _build_corporate_action_updates(
    rows: list[tuple[object, ...]],
    adj: CorporateActionAdjustment,
    ex_date: date | None = None,
) -> tuple[Decimal, list[tuple[str, Decimal, Decimal, Decimal, Decimal]]]:
    already_qty = Decimal(0)
    updates: list[tuple[str, Decimal, Decimal, Decimal, Decimal]] = []
    for row in rows:
        qty = _as_decimal(row[1])
        if _is_lot_exempt_from_split(row, adj, ex_date):
            already_qty += qty
            continue
        updates.append((
            str(row[0]),
            qty * adj.split_ratio,
            _as_decimal(row[2]) / adj.split_ratio,
            _quantize_rule_612(_as_decimal(row[3]) / adj.split_ratio),
            _quantize_rule_612(_as_decimal(row[4]) / adj.split_ratio),
        ))
    _truncate_reverse_split_excess(
        updates, adj.verified_broker_qty - already_qty, adj.split_ratio
    )
    total_qty = already_qty + sum((item[1] for item in updates), Decimal(0))
    if abs(total_qty - adj.verified_broker_qty) > _QTY_TOLERANCE:
        symbol = adj.position_key.symbol.upper()
        raise ValueError(
            f"post-split qty={total_qty} != broker_qty={adj.verified_broker_qty} for {symbol}"
        )
    return total_qty, updates


def _persist_corporate_action_updates(
    cur: PgCursor,
    corporate_action_id: int,
    updates: list[tuple[str, Decimal, Decimal, Decimal, Decimal]],
    split_ratio: Decimal = Decimal(1),
) -> None:
    for lid, new_qty, new_entry, new_init, new_cur in updates:
        cur.execute(
            """
            UPDATE position_lots
               SET open_qty = %s,
                   initial_qty = CASE WHEN initial_qty IS NOT NULL THEN initial_qty * %s ELSE NULL END,
                   avg_entry_price = %s,
                   initial_stop = %s,
                   current_stop = %s,
                   last_corporate_action_id = %s,
                   stop_seq = stop_seq + 1,
                   closed_at = CASE WHEN %s <= 0 THEN COALESCE(closed_at, NOW()) ELSE NULL END,
                   updated_at = NOW()
             WHERE lot_id = %s::uuid
            """,
            (new_qty, split_ratio, new_entry, new_init, new_cur, corporate_action_id, new_qty, lid),
        )


def _truncate_reverse_split_excess(
    updates: list[tuple[str, Decimal, Decimal, Decimal, Decimal]],
    verified_broker_qty: Decimal,
    split_ratio: Decimal,
) -> None:
    if split_ratio >= Decimal(1) or verified_broker_qty < Decimal(0):
        return
    total_qty = sum((item[1] for item in updates), Decimal(0))
    excess = total_qty - verified_broker_qty
    if excess <= _QTY_TOLERANCE:
        return
    max_cil = sum(
        (item[1] - item[1].to_integral_value(rounding=ROUND_DOWN) for item in updates),
        Decimal(0),
    )
    if excess > max_cil + _QTY_TOLERANCE:
        return
    rem = excess
    for idx in range(len(updates) - 1, -1, -1):
        if rem <= Decimal(0):
            break
        lid, qty, entry_px, init_s, cur_s = updates[idx]
        take = min(qty, rem)
        updates[idx] = (lid, qty - take, entry_px, init_s, cur_s)
        rem -= take


def _encode_factor_linkage(items: tuple[FactorLinkageShare, ...]) -> str:
    payload = [{"factor_id": item.factor_id, "share": float(item.share)} for item in items]
    return json.dumps(payload)


def _decode_factor_linkage(raw: object) -> tuple[FactorLinkageShare, ...]:
    if isinstance(raw, str):
        parsed = json.loads(raw) if raw else []
    elif isinstance(raw, list):
        parsed = raw
    else:
        return ()
    items: list[FactorLinkageShare] = []
    for entry in parsed:
        if isinstance(entry, dict) and "factor_id" in entry and "share" in entry:
            items.append(
                FactorLinkageShare(
                    factor_id=str(entry["factor_id"]),
                    share=float(entry["share"]),
                )
            )
    return tuple(items)


def _as_decimal(val: object) -> Decimal:
    return val if isinstance(val, Decimal) else Decimal(str(val))


def _consume_lot_row(
    cur: PgCursor,
    lot_id_str: str,
    available_qty: Decimal,
    qty_to_close: Decimal,
    filled_at: datetime,
) -> Decimal:
    consumed = min(available_qty, qty_to_close)
    new_qty = max(Decimal(0), available_qty - consumed)
    if new_qty <= Decimal(0):
        cur.execute(
            """
            UPDATE position_lots
               SET open_qty = 0,
                   closed_at = %s,
                   updated_at = NOW()
             WHERE lot_id = %s::uuid
            """,
            (filled_at, lot_id_str),
        )
    else:
        cur.execute(
            """
            UPDATE position_lots
               SET open_qty = %s,
                   updated_at = NOW()
             WHERE lot_id = %s::uuid
            """,
            (new_qty, lot_id_str),
        )
    return qty_to_close - consumed


class LotLedger(LotLedgerPort):
    """Fail-Closed PostgreSQL implementation of `LotLedgerPort`."""

    def __init__(self, dsn: str | None = None) -> None:
        self._dsn = resolve_database_dsn(dsn, mode=DsnResolutionMode.REQUIRED)

    @contextmanager
    def _transaction(self) -> Iterator[tuple[PgConnection, PgCursor]]:
        conn = psycopg2.connect(self._dsn, connect_timeout=3)
        try:
            with conn.cursor() as cur:
                yield conn, cur
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _find_existing_entry_lot(cur: PgCursor, broker: str, env: str, entry_cid: str | None, entry_tid: str | None) -> LotId | None:
        if not entry_cid or not entry_tid:
            return None
        cur.execute(
            "SELECT lot_id::text FROM position_lots WHERE broker = %s AND environment = %s AND entry_client_order_id = %s AND entry_trade_id = %s LIMIT 1",
            (broker, env, entry_cid, entry_tid),
        )
        row = cur.fetchone()
        return LotId(value=str(row[0])) if row and row[0] else None

    @staticmethod
    def _insert_entry_lot_row(
        cur: PgCursor, lot_uuid: str, fill: EntryFillView, sleeve_id: StrategySleeveId | None, idemp: tuple[str | None, str | None],
    ) -> LotId:
        broker, env, symbol = fill.position_key.broker.value.lower(), fill.position_key.environment.value, fill.position_key.symbol.upper()
        entry_cid, entry_tid = idemp
        if (existing := LotLedger._find_existing_entry_lot(cur, broker, env, entry_cid, entry_tid)) is not None:
            return existing
        cur.execute(
            "INSERT INTO position_lots (lot_id, broker, environment, symbol, sleeve_id, archetype, management, opened_session, horizon_sessions, open_qty, initial_qty, avg_entry_price, initial_stop, current_stop, stop_seq, factor_linkage, plan_item_id, entry_client_order_id, entry_trade_id) "
            "VALUES (%s::uuid, %s, %s, %s, %s, %s, 'MANAGED', %s, %s, %s, %s, %s, %s, %s, 0, %s::jsonb, %s::uuid, %s, %s) "
            "ON CONFLICT (broker, environment, entry_client_order_id, entry_trade_id) WHERE entry_client_order_id IS NOT NULL AND entry_trade_id IS NOT NULL DO NOTHING",
            (
                lot_uuid, broker, env, symbol, sleeve_id.value if sleeve_id is not None else None, fill.archetype.value,
                fill.opened_session, fill.horizon_sessions, fill.filled_qty, fill.filled_qty, fill.fill_price, fill.initial_stop, fill.initial_stop,
                _encode_factor_linkage(fill.factor_linkage), fill.plan_item_id, entry_cid, entry_tid,
            ),
        )
        if cur.rowcount == 0 and (dup := LotLedger._find_existing_entry_lot(cur, broker, env, entry_cid, entry_tid)) is not None:
            return dup
        return LotId(value=lot_uuid)

    def record_entry_fill(self, fill: EntryFillView, *, sleeve_id: StrategySleeveId | None = None) -> LotId:
        """Idempotently insert a new open lot row, enforcing I-C6 symbol-sleeve & management exclusivity."""
        if fill.filled_qty <= Decimal(0):
            raise ValueError(f"entry fill qty must be positive: {fill.filled_qty}")
        if fill.initial_stop <= Decimal(0):
            raise ValueError(f"initial_stop must be positive: {fill.initial_stop}")
        broker, env, symbol = fill.position_key.broker.value.lower(), fill.position_key.environment.value, fill.position_key.symbol.upper()
        idemp = (str(fill.entry_client_order_id or "").strip() or None, str(fill.entry_trade_id or "").strip() or None)
        with self._transaction() as (_, cur):
            self._enforce_sleeve_exclusivity(cur, broker, env, symbol, sleeve_id)
            return self._insert_entry_lot_row(cur, str(uuid.uuid4()), fill, sleeve_id, idemp)

    def record_exit_fill(self, fill: ExitFillView) -> None:
        """Apply an exit fill to `fill.lot` and overflow FIFO across open lots of that symbol."""
        if fill.filled_qty <= Decimal(0):
            raise ValueError(f"exit fill qty must be positive: {fill.filled_qty}")
        with self._transaction() as (_, cur):
            cur.execute(
                """
                SELECT broker, environment, symbol, open_qty
                  FROM position_lots
                 WHERE lot_id = %s::uuid
                   FOR UPDATE
                """,
                (fill.lot.value,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"unknown lot_id={fill.lot.value}")
            broker, env, symbol, open_qty = str(row[0]), str(row[1]), str(row[2]), _as_decimal(row[3])
            remaining = _consume_lot_row(cur, fill.lot.value, open_qty, fill.filled_qty, fill.filled_at)
            if remaining <= Decimal(0):
                return
            key = PositionKey(
                broker=BrokerId(broker.lower()),
                environment=Environment(env.upper()),
                symbol=symbol.upper(),
            )
            remaining = self._consume_fifo_rows(cur, key, remaining, fill.filled_at)
            if remaining > _QTY_TOLERANCE:
                raise ValueError(
                    f"exit fill qty={fill.filled_qty} exceeds open qty for {symbol}"
                )

    def record_fifo_exit_fill(
        self,
        key: PositionKey,
        filled_qty: Decimal,
        filled_at: datetime,
    ) -> tuple[LotId, ...]:
        """Close shares across open `MANAGED` lots for `key` in strict FIFO order."""
        if filled_qty <= Decimal(0):
            raise ValueError(f"exit fill qty must be positive: {filled_qty}")
        broker = key.broker.value.lower()
        env = key.environment.value
        symbol = key.symbol.upper()
        touched: list[LotId] = []
        with self._transaction() as (_, cur):
            cur.execute(
                """
                SELECT lot_id::text, open_qty
                  FROM position_lots
                 WHERE broker = %s
                   AND environment = %s
                   AND symbol = %s
                   AND management = 'MANAGED'
                   AND open_qty > 0
                   AND closed_at IS NULL
                 ORDER BY opened_session ASC, created_at ASC, lot_id ASC
                   FOR UPDATE
                """,
                (broker, env, symbol),
            )
            remaining = filled_qty
            for lot_id_str, raw_qty in cur.fetchall():
                if remaining <= Decimal(0):
                    break
                touched.append(LotId(value=str(lot_id_str)))
                remaining = _consume_lot_row(
                    cur, str(lot_id_str), _as_decimal(raw_qty), remaining, filled_at
                )
            if remaining > _QTY_TOLERANCE:
                raise ValueError(f"FIFO exit qty={filled_qty} exceeds open qty for {symbol}")
        return tuple(touched)

    def ratchet_stop(self, lot: LotId, new_stop: Decimal) -> StopRatchetResult:
        """Monotonically tighten `current_stop` on an open lot."""
        with self._transaction() as (_, cur):
            cur.execute(
                """
                SELECT current_stop, stop_seq
                  FROM position_lots
                 WHERE lot_id = %s::uuid
                   AND open_qty > 0
                   AND closed_at IS NULL
                   FOR UPDATE
                """,
                (lot.value,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"open lot not found: {lot.value}")
            old_stop = _as_decimal(row[0])
            old_seq = int(row[1])
            if new_stop <= old_stop:
                return StopRatchetResult(
                    lot=lot,
                    outcome=StopRatchetOutcome.NOOP_NOT_HIGHER,
                    effective_stop=old_stop,
                    stop_seq=old_seq,
                )
            cur.execute(
                """
                UPDATE position_lots
                   SET current_stop = %s,
                       stop_seq = stop_seq + 1,
                       updated_at = NOW()
                 WHERE lot_id = %s::uuid
                RETURNING current_stop, stop_seq
                """,
                (new_stop, lot.value),
            )
            updated = cur.fetchone()
            if updated is None:
                raise RuntimeError(f"failed to update stop for lot_id={lot.value}")
            return StopRatchetResult(
                lot=lot,
                outcome=StopRatchetOutcome.RATCHETED,
                effective_stop=_as_decimal(updated[0]),
                stop_seq=int(updated[1]),
            )

    def apply_corporate_action(self, adj: CorporateActionAdjustment) -> bool:
        """Idempotently adjust pre-ex_date open lots for a split and verify `verified_broker_qty`."""
        if adj.split_ratio <= Decimal(0):
            raise ValueError(f"split_ratio must be positive: {adj.split_ratio}")
        broker = adj.position_key.broker.value.lower()
        env = adj.position_key.environment.value
        symbol = adj.position_key.symbol.upper()
        with self._transaction() as (_, cur):
            ex_date = self._verify_corporate_action_symbol(cur, adj.corporate_action_id, symbol, expected_ratio=adj.split_ratio)
            cur.execute(
                """
                SELECT lot_id::text, open_qty, avg_entry_price, initial_stop,
                       current_stop, last_corporate_action_id, opened_session
                  FROM position_lots
                 WHERE broker = %s
                   AND environment = %s
                   AND symbol = %s
                   AND management = 'MANAGED'
                   AND open_qty > 0
                   AND closed_at IS NULL
                 ORDER BY opened_session ASC, created_at ASC, lot_id ASC
                   FOR UPDATE
                """,
                (broker, env, symbol),
            )
            rows = cur.fetchall()
            _, updates = _build_corporate_action_updates(rows, adj, ex_date=ex_date)
            if not updates:
                return False
            _persist_corporate_action_updates(cur, adj.corporate_action_id, updates, adj.split_ratio)
            return True

    @staticmethod
    def _resolve_external_qty(
        cur: PgCursor, broker: str, env: str, symbol: str, declared_qty: Decimal | None,
    ) -> Decimal:
        if declared_qty is not None:
            return _as_decimal(declared_qty)
        cur.execute(
            """
            SELECT ABS(qty) FROM trading_positions
             WHERE LOWER(broker) = %s AND UPPER(environment) = %s AND UPPER(symbol) = %s
             LIMIT 1
            """,
            (broker, env, symbol),
        )
        row = cur.fetchone()
        return _as_decimal(row[0]) if row and row[0] is not None else Decimal(0)

    def declare_external(self, key: PositionKey, actor: str, *, declared_qty: Decimal | None = None) -> None:
        """Mark an unmanaged symbol position as `EXTERNAL_DECLARED` with strict human actor & qty provenance."""
        from quant_kernel.contracts import validate_human_actor

        clean_actor = validate_human_actor(actor, context="external declaration actor")
        broker, env, symbol = key.broker.value.lower(), key.environment.value, key.symbol.upper()
        with self._transaction() as (_, cur):
            cur.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s))",
                (f"{broker}:{env}:{symbol}",),
            )
            cur.execute(
                """
                SELECT COUNT(*) FROM position_lots
                 WHERE broker = %s AND environment = %s AND symbol = %s
                   AND management = 'MANAGED' AND open_qty > 0 AND closed_at IS NULL
                """,
                (broker, env, symbol),
            )
            if int((cur.fetchone() or (0,))[0]) > 0:
                raise ValueError(f"cannot declare_external for {symbol}: active MANAGED lots exist")
            ext_qty = self._resolve_external_qty(cur, broker, env, symbol, declared_qty)
            if ext_qty <= Decimal(0):
                raise ValueError(f"declare_external requires positive position qty for {symbol}, got {ext_qty}")
            cur.execute(
                """
                UPDATE position_lots SET open_qty = %s, external_actor = %s, updated_at = NOW()
                 WHERE broker = %s AND environment = %s AND symbol = %s
                   AND management = 'EXTERNAL_DECLARED' AND closed_at IS NULL
                """,
                (ext_qty, clean_actor, broker, env, symbol),
            )
            if cur.rowcount == 0:
                cur.execute(
                    """
                    INSERT INTO position_lots (
                        lot_id, broker, environment, symbol, sleeve_id, archetype,
                        management, opened_session, horizon_sessions, open_qty, initial_qty,
                        avg_entry_price, initial_stop, current_stop, stop_seq,
                        factor_linkage, external_actor
                    )
                    VALUES (
                        %s::uuid, %s, %s, %s, NULL, 'EXTERNAL',
                        'EXTERNAL_DECLARED', (NOW() AT TIME ZONE 'America/New_York')::date, 0, %s, %s,
                        0, 0, 0, 0, '[]'::jsonb, %s
                    )
                    """,
                    (str(uuid.uuid4()), broker, env, symbol, ext_qty, ext_qty, clean_actor),
                )

    def open_lots_for_key(self, key: PositionKey) -> tuple[LotView, ...]:
        """Query open `LotView` records for `key` ordered FIFO."""
        broker = key.broker.value.lower()
        env = key.environment.value
        symbol = key.symbol.upper()
        with self._transaction() as (_, cur):
            cur.execute(
                """
                SELECT lot_id::text, archetype, opened_session, horizon_sessions,
                       open_qty, avg_entry_price, current_stop, factor_linkage, sleeve_id
                  FROM position_lots
                 WHERE broker = %s
                   AND environment = %s
                   AND symbol = %s
                   AND management = 'MANAGED'
                   AND open_qty > 0
                   AND closed_at IS NULL
                 ORDER BY opened_session ASC, created_at ASC, lot_id ASC
                """,
                (broker, env, symbol),
            )
            views: list[LotView] = []
            for row in cur.fetchall():
                opened = row[2] if isinstance(row[2], date) else date.fromisoformat(str(row[2]))
                raw_sid = row[8] if len(row) > 8 else None
                sid_text = str(raw_sid).strip().upper() if raw_sid is not None else ""
                try:
                    parsed_sid = StrategySleeveId(sid_text) if sid_text else None
                except ValueError:
                    parsed_sid = None
                views.append(
                    LotView(
                        lot=LotId(value=str(row[0])),
                        archetype=StrategyArchetypeId(str(row[1])),
                        opened_session=opened,
                        horizon_sessions=int(row[3]),
                        open_qty=_as_decimal(row[4]),
                        avg_entry_price=_as_decimal(row[5]),
                        current_stop=_as_decimal(row[6]),
                        factor_linkage=_decode_factor_linkage(row[7]),
                        sleeve_id=parsed_sid,
                    )
                )
            return tuple(views)

    @staticmethod
    def _check_existing_sleeve_conflict(
        symbol: str,
        existing_sleeve: object,
        sleeve_id: StrategySleeveId | None,
    ) -> None:
        existing_str = str(existing_sleeve).strip() if existing_sleeve is not None else ""
        if sleeve_id is None:
            if existing_str:
                raise SleeveAssignmentError(
                    f"symbol {symbol} already held by sleeve={existing_str}; "
                    "cannot open unattributed (sleeve_id=None) lot (I-C6)"
                )
            return
        if not existing_str:
            raise SleeveAssignmentError(
                f"symbol {symbol} already held by unattributed lot (sleeve_id=NULL); "
                f"cannot open lot for sleeve={sleeve_id.value} (I-C6)"
            )
        if existing_str != sleeve_id.value:
            raise SleeveAssignmentError(
                f"symbol {symbol} already held by sleeve={existing_str}; "
                f"cannot open lot for sleeve={sleeve_id.value}"
            )

    @staticmethod
    def _enforce_sleeve_exclusivity(cur: PgCursor, broker: str, env: str, symbol: str, sleeve_id: StrategySleeveId | None) -> None:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"{broker}:{env}:{symbol}",))
        cur.execute(
            "SELECT management, sleeve_id FROM position_lots WHERE broker = %s AND environment = %s AND symbol = %s AND open_qty > 0 AND closed_at IS NULL FOR UPDATE",
            (broker, env, symbol),
        )
        seen_sleeves: set[str | None] = set()
        for row in cur.fetchall() or ():
            mgmt = str(row[0] or "").strip().upper() if len(row) >= 2 else "MANAGED"
            existing_sleeve = row[1] if len(row) >= 2 else row[0]
            if mgmt == "EXTERNAL_DECLARED":
                raise SleeveAssignmentError(f"symbol {symbol} already held as EXTERNAL_DECLARED; cannot open MANAGED lot (I-C6)")
            key = str(existing_sleeve) if existing_sleeve is not None else None
            if key not in seen_sleeves:
                seen_sleeves.add(key)
                LotLedger._check_existing_sleeve_conflict(symbol, key, sleeve_id)

    @staticmethod
    def _consume_fifo_rows(
        cur: PgCursor,
        key: PositionKey,
        remaining: Decimal,
        filled_at: datetime,
    ) -> Decimal:
        cur.execute(
            """
            SELECT lot_id::text, open_qty
              FROM position_lots
             WHERE broker = %s
               AND environment = %s
               AND symbol = %s
               AND management = 'MANAGED'
               AND open_qty > 0
               AND closed_at IS NULL
             ORDER BY opened_session ASC, created_at ASC, lot_id ASC
               FOR UPDATE
            """,
            (key.broker.value.lower(), key.environment.value, key.symbol.upper()),
        )
        left = remaining
        for lot_id_str, raw_qty in cur.fetchall():
            if left <= Decimal(0):
                break
            left = _consume_lot_row(cur, str(lot_id_str), _as_decimal(raw_qty), left, filled_at)
        return left

    @staticmethod
    def _normalize_ca_ratio(action_type: str, raw_ratio: object) -> Decimal:
        db_ratio = _as_decimal(raw_ratio)
        if action_type == "DIVIDEND_STOCK" and Decimal(0) < db_ratio < Decimal(1):
            return Decimal(1) + db_ratio
        return db_ratio

    @staticmethod
    def _verify_corporate_action_symbol(
        cur: PgCursor,
        corporate_action_id: int,
        symbol: str,
        *,
        expected_ratio: Decimal | None = None,
    ) -> date | None:
        cur.execute(
            "SELECT symbol, ex_date, UPPER(action_type), ratio FROM corporate_actions WHERE action_id = %s",
            (corporate_action_id,),
        )
        row = cur.fetchone()
        if row is None:
            raise ValueError(f"corporate_action_id={corporate_action_id} not found for {symbol}")
        if str(row[0]).upper() != symbol:
            raise ValueError(f"corporate_action_id={corporate_action_id} belongs to {row[0]}, not {symbol}")
        action_type = str(row[2] or "").upper()
        if action_type and action_type not in ("SPLIT", "DIVIDEND_STOCK"):
            raise ValueError(f"corporate_action_id={corporate_action_id} action_type={action_type!r} not supported for ratio adjustment")
        if expected_ratio is not None and row[3] is not None:
            eff_db_ratio = LotLedger._normalize_ca_ratio(action_type, row[3])
            if abs(eff_db_ratio - expected_ratio) > Decimal("0.0001"):
                raise ValueError(f"corporate_action_id={corporate_action_id} ratio mismatch: expected={expected_ratio}, db_eff={eff_db_ratio}")
        return row[1] if isinstance(row[1], date) else None
