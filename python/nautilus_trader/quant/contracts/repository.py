"""PostgreSQL repository for atomic locking and loading of Isomorphic `PlanItemContract` items."""

from __future__ import annotations

import json
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import date
from decimal import Decimal
from typing import Any
from typing import Dict
from typing import Iterable
from typing import List
from typing import Mapping
from typing import Sequence
from typing import Tuple
from uuid import UUID
from uuid import uuid4

import psycopg2
from psycopg2.extras import RealDictCursor
from psycopg2.extras import register_uuid
from quant_kernel.contracts import Envelope
from quant_kernel.contracts import load_envelope
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.carry_over_policy import (
    CarryOverDecisionAccumulator as _DecisionAccumulator,
)
from nautilus_trader.quant.contracts.carry_over_policy import (
    apply_tightened_stop as _apply_tightened_stop,
)
from nautilus_trader.quant.contracts.carry_over_policy import extract_symbol_token
from nautilus_trader.quant.contracts.carry_over_policy import filter_effective_rollover_vetoes
from nautilus_trader.quant.contracts.carry_over_policy import ingest_carry_over_decisions
from nautilus_trader.quant.contracts.carry_over_policy import ingest_carry_over_details
from nautilus_trader.quant.contracts.carry_over_policy import (
    ingest_plan_row_decisions as _ingest_plan_decisions,
)
from nautilus_trader.quant.contracts.carry_over_policy import resolve_carry_over_status
from nautilus_trader.quant.contracts.models import VALID_ITEM_STATUSES
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import PlanContractValidationError
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import _to_decimal
from nautilus_trader.quant.contracts.models import assert_paper_mode_for_manual_item


register_uuid()


def _item_remaining_risk_usd(item: PlanItemContract) -> Decimal:
    return item.risk_envelope.max_risk_budget_usd if item.filled_qty < item.risk_envelope.approved_qty_cap else Decimal(0)


def _validate_single_active_strategy_per_symbol(items: Sequence[PlanItemContract]) -> None:
    """Enforce Decision A2: at most one active strategy per `(trading_date, symbol)`."""
    active_by_symbol: Dict[str, str] = {}
    for item in items:
        if str(item.status or "").strip().upper() in ("CANCELLED", "EXPIRED", "CLOSED"):
            continue
        sym = item.symbol.strip().upper()
        prev_strategy = active_by_symbol.get(sym)
        if prev_strategy is not None and prev_strategy != item.strategy_id:
            raise PlanContractValidationError(
                f"Multiple active strategies for symbol {sym}: {prev_strategy!r} vs {item.strategy_id!r}"
            )
        active_by_symbol[sym] = item.strategy_id


@dataclass(frozen=True)
class _CarryOverBatchContext:
    """Pre-fetched batch data for carry-over hydration."""

    today_plan_id: UUID | None
    decisions: Dict[str, str]
    vetoes: set[str]
    hist_map: Dict[str, Mapping[str, Any]]
    fallback_map: Dict[str, Mapping[str, Any]]
    prot_map: Dict[str, List[Mapping[str, Any]]]
    broker: str | None
    details: Dict[str, Dict[str, str]] = field(default_factory=dict)


def _decode_json(raw: Any, fallback: Any) -> Any:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return fallback
    return raw if isinstance(raw, type(fallback)) else fallback


def _normalize_pos_side_qty(pos_row: Mapping[str, Any]) -> Tuple[PlanSide, Decimal, Decimal]:
    raw_qty = _to_decimal(pos_row["qty"], "qty")
    abs_qty, side_s = abs(raw_qty), str(pos_row.get("side") or "").strip().lower()
    if side_s in ("short", "sell"):
        return PlanSide.SHORT, -abs_qty, abs_qty
    if side_s in ("long", "buy"):
        return PlanSide.LONG, abs_qty, abs_qty
    return (PlanSide.LONG if raw_qty > Decimal(0) else PlanSide.SHORT), raw_qty, abs_qty


def _resolve_co_stop(
    pos_row: Mapping[str, Any], prot_row: Mapping[str, Any] | None, hist_row: Mapping[str, Any], row_side: PlanSide,
) -> Decimal | None:
    p_stop = prot_row.get("stop_price") if prot_row is not None else None
    raws = (pos_row.get("stop_loss_price"), p_stop, hist_row.get("current_stop_price"), hist_row.get("initial_stop_price"))
    stops = [d for r in raws if r is not None and str(r).strip() != "" and (d := _to_decimal(r, "stop_price")) > Decimal(0)]
    if not stops:
        return None
    return max(stops) if row_side == PlanSide.LONG else min(stops)


def _pick_prot_row(
    prot_rows: Sequence[Mapping[str, Any]], caller_broker: str | None, pos_row: Mapping[str, Any],
) -> Mapping[str, Any] | None:
    if not prot_rows:
        return None
    prot_broker = str(caller_broker or pos_row.get("broker") or "").strip().lower()
    if not prot_broker:
        return prot_rows[0]
    return next((r for r in prot_rows if str(r.get("broker") or "").strip().lower() == prot_broker), None)


def _assemble_carry_over_contract(pos: Mapping[str, Any], ctx: _CarryOverBatchContext) -> PlanItemContract:
    sym = str(pos["symbol"]).strip().upper()
    pos_side, pos_qty, abs_qty = _normalize_pos_side_qty(pos)
    co_st = resolve_carry_over_status(sym, ctx.decisions, ctx.vetoes)
    hist = ctx.hist_map.get(sym) or (ctx.fallback_map.get(str(pos["plan_item_id"]).strip().lower()) if pos.get("plan_item_id") is not None else None)
    if hist is None:
        raise RuntimeError(f"Open carry-over position for {sym} has no historical LOCKED trading_plan_items contract in PostgreSQL (fail-closed)")
    prot, rd = _pick_prot_row(ctx.prot_map.get(sym, ()), ctx.broker, pos), dict(hist)
    hist_pid = str(rd.get("plan_id") or "")
    if ctx.today_plan_id is not None:
        rd["plan_id"] = ctx.today_plan_id
    rside, detail = PlanSide(str(rd.get("side") or pos_side.value).lower()), ctx.details.get(sym, {})
    if (stop := _apply_tightened_stop(_resolve_co_stop(pos, prot, hist, rside), detail, rside.value)) is not None:
        rd["current_stop_price"] = stop
    rd.update({"approved_qty_cap": Decimal(0), "status": "EXPIRED", "filled_qty": abs_qty, "carry_over_status": co_st})
    tr = dict(_decode_json(rd.get("sizing_trace"), {}))
    tr.update({"carry_over_status": co_st, "carry_over_position_qty": str(pos_qty), "carry_over_position_side": pos_side.value, "carry_over_from_plan_id": hist_pid, "max_new_orders": 0})
    for src_k, dst_k in (("directive", "carry_over_directive"), ("tightened_stop", "tightened_stop"), ("trim_qty", "trim_qty"), ("severe_class", "severe_class"), ("lot", "lot"), ("evidence_source", "evidence_source"), ("evidence_source_id", "evidence_source_id")):
        if detail.get(src_k):
            tr[dst_k] = detail[src_k]
    rd["sizing_trace"] = tr
    return PlanItemContract.from_db_row(rd)


class PlanContractRepository:
    """Authoritative PostgreSQL persistence adapter for `PlanItemContract` (`trading_plans` & `trading_plan_items`)."""

    def __init__(
        self,
        dsn: str | None = None,
        safety_envelope: Envelope | None = None,
    ) -> None:
        self._dsn = resolve_database_dsn(dsn)
        self._safety_envelope = safety_envelope or load_envelope()

    @property
    def dsn(self) -> str:
        return self._dsn

    def create_and_lock_trading_plan(
        self,
        trading_date: date,
        items: Sequence[PlanItemContract],
        total_equity_usd: Decimal,
        market: str = "US_EQUITY",
        config_version_id: int = 1,
        capital_snapshot_id: UUID | None = None,
        summary: str = "",
        plan_id: UUID | None = None,
        actor: str = "system:epistemic-committee",
        carry_over_decisions: Sequence[Mapping[str, Any]] | None = None,
        zero_item_reason_code: str | None = None,
    ) -> UUID:
        """
        Validate all candidate `PlanItemContract` items against `config/risk_envelope.json` and
        atomically persist + lock the daily `TradingPlan` in a single PostgreSQL transaction.
        """
        eq_dec = _to_decimal(total_equity_usd, "total_equity_usd")
        if eq_dec <= Decimal(0):
            raise PlanContractValidationError(f"total_equity_usd must be > 0, got {eq_dec}")

        max_new_pos_bounds = self._safety_envelope.require_numeric_bound(
            "admission.max_new_positions_per_day"
        )
        max_new_positions = int(max_new_pos_bounds.max_value)
        if len(items) > max_new_positions:
            raise PlanContractValidationError(
                f"Candidate count ({len(items)}) exceeds admission.max_new_positions_per_day ({max_new_positions})"
            )
        _validate_single_active_strategy_per_symbol(items)

        total_new_risk_usd = Decimal(0)
        for item in items:
            item.validate(
                safety_envelope=self._safety_envelope,
                total_equity_usd=eq_dec,
            )
            total_new_risk_usd += _item_remaining_risk_usd(item)

        max_daily_risk_bounds = self._safety_envelope.require_numeric_bound(
            "risk.max_daily_new_risk_pct"
        )
        max_daily_risk_usd = eq_dec * (
            Decimal(str(max_daily_risk_bounds.max_value)) / Decimal(100)
        )
        if total_new_risk_usd > max_daily_risk_usd:
            raise PlanContractValidationError(
                f"Aggregate daily risk budget ({total_new_risk_usd}) exceeds risk.max_daily_new_risk_pct cap ({max_daily_risk_usd})"
            )

        resolved_plan_id = plan_id or (items[0].plan_id if items else uuid4())
        rebound_items: List[PlanItemContract] = list(items)
        serialized_carry_over = [dict(c) for c in (carry_over_decisions or ())]
        vetoed_carry_over_symbols: List[str] = []
        for entry in serialized_carry_over:
            sym = str(entry.get("symbol") or "").strip().upper()
            dec_state = str(
                entry.get("decision")
                or entry.get("lifecycle_state")
                or entry.get("action")
                or ""
            ).strip().upper()
            if sym and dec_state == "THESIS_INVALIDATED_EXIT" and sym not in vetoed_carry_over_symbols:
                vetoed_carry_over_symbols.append(sym)

        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT plan_id, status
                        FROM trading_plans
                        WHERE trading_date = %s AND market = %s
                        FOR UPDATE
                        """,
                        (trading_date, market),
                    )
                    existing_plan = cur.fetchone()
                    if existing_plan is not None:
                        existing_id = UUID(str(existing_plan["plan_id"]))
                        existing_status = str(existing_plan["status"] or "").strip().upper()
                        if existing_status in ("LOCKED", "CLOSED"):
                            if not items:
                                return existing_id
                            raise PlanContractValidationError(
                                f"Trading plan {existing_id} for {trading_date.isoformat()} ({market}) "
                                f"is already {existing_status} and immutable"
                            )
                        if existing_status == "DRAFT":
                            if plan_id is None or (items and items[0].plan_id == resolved_plan_id):
                                resolved_plan_id = existing_id
                                rebound_items = [
                                    replace(it, plan_id=resolved_plan_id)
                                    if it.plan_id != resolved_plan_id
                                    else it
                                    for it in items
                                ]
                            cur.execute(
                                "DELETE FROM trading_plan_items WHERE plan_id = %s",
                                (existing_id,),
                            )
                            cur.execute(
                                """
                                UPDATE trading_plans
                                SET plan_id = %s,
                                    config_version_id = %s,
                                    capital_snapshot_id = %s,
                                    candidate_pool = %s::jsonb,
                                    rejections = %s::jsonb,
                                    summary = %s
                                WHERE plan_id = %s
                                """,
                                (
                                    resolved_plan_id,
                                    config_version_id,
                                    capital_snapshot_id,
                                    json.dumps([item.symbol for item in rebound_items]),
                                    json.dumps(vetoed_carry_over_symbols),
                                    summary,
                                    existing_id,
                                ),
                            )
                        else:
                            raise PlanContractValidationError(
                                f"Unsupported existing trading plan status {existing_status!r} for {trading_date.isoformat()} ({market})"
                            )
                    else:
                        cur.execute(
                            """
                            INSERT INTO trading_plans (
                                plan_id, trading_date, market, status, config_version_id,
                                capital_snapshot_id, candidate_pool, rejections, summary
                            ) VALUES (
                                %s, %s, %s, 'DRAFT', %s, %s, %s::jsonb, %s::jsonb, %s
                            )
                            """,
                            (
                                resolved_plan_id,
                                trading_date,
                                market,
                                config_version_id,
                                capital_snapshot_id,
                                json.dumps([item.symbol for item in rebound_items]),
                                json.dumps(vetoed_carry_over_symbols),
                                summary,
                            ),
                        )

                    for item in rebound_items:
                        if item.plan_id != resolved_plan_id:
                            raise PlanContractValidationError(
                                f"Item {item.item_id} plan_id ({item.plan_id}) != resolved_plan_id ({resolved_plan_id})"
                            )
                        exec_spec_obj = (
                            item.execution_spec
                            if item.execution_spec is not None
                            else ExecutionSpec(bar_timeframe=item.strategy_config.bar_timeframe)
                        )
                        cur.execute(
                            "INSERT INTO trading_plan_items (item_id, plan_id, kind, symbol, broker, asset_class, "
                            "strategy_id, archetype, side, trigger_spec, execution_spec, daily_atr_14, "
                            "target_qty, target_notional_usd, risk_budget_usd, initial_stop_price, take_profit_price, "
                            "valid_until, sizing_trace, status, reserved_notional_usd, filled_qty, current_stop_price, approved_qty_cap) "
                            "VALUES (%s, %s, 'NEW_ENTRY', %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, "
                            "%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s)",
                            (
                                item.item_id, resolved_plan_id, item.symbol, item.broker, item.asset_class,
                                item.strategy_id, item.strategy_config.archetype_id.value, item.risk_envelope.side.value,
                                json.dumps(item.to_trigger_spec_dict()), json.dumps(exec_spec_obj.to_dict()), item.daily_atr_14,
                                item.risk_envelope.target_qty, item.risk_envelope.target_notional_usd,
                                item.risk_envelope.max_risk_budget_usd, item.risk_envelope.initial_stop_price,
                                item.risk_envelope.take_profit_price, item.risk_envelope.valid_until,
                                json.dumps(dict(item.sizing_trace)), item.status, item.reserved_notional_usd,
                                item.filled_qty, item.risk_envelope.initial_stop_price, item.risk_envelope.approved_qty_cap,
                            ),
                        )
                        cur.execute(
                            "INSERT INTO trading_plan_tranches (item_id, tranche_index, weight, qty, trigger_atr, status, filled_qty) "
                            "VALUES (%s, 0, 1.0, %s, NULL, 'PENDING', 0)",
                            (item.item_id, item.risk_envelope.target_qty),
                        )

                    cur.execute(
                        """
                        UPDATE trading_plans
                        SET status = 'LOCKED', locked_at = NOW()
                        WHERE plan_id = %s
                        """,
                        (resolved_plan_id,),
                    )

                    event_payload: Dict[str, Any] = {
                        "trading_date": trading_date.isoformat(),
                        "market": market,
                        "item_count": len(rebound_items),
                        "carry_over_decisions": serialized_carry_over,
                        "vetoed_symbols": vetoed_carry_over_symbols,
                    }
                    if not rebound_items:
                        event_payload["zero_item_reason_code"] = (
                            zero_item_reason_code or "ALL_CANDIDATES_VETOED"
                        )

                    cur.execute(
                        """
                        INSERT INTO trading_plan_events (
                            plan_id, item_id, event_type, actor, reason, payload
                        ) VALUES (
                            %s, NULL, 'PLAN_LOCKED', %s, %s, %s::jsonb
                        )
                        """,
                        (
                            resolved_plan_id,
                            actor,
                            summary or "Isomorphic trading plan locked",
                            json.dumps(event_payload),
                        ),
                    )

                    notify_payload: Dict[str, Any] = {
                        "plan_id": str(resolved_plan_id), "trading_date": trading_date.isoformat(),
                        "market": market, "carry_over_count": len(serialized_carry_over), "vetoed_count": len(vetoed_carry_over_symbols),
                    }
                    if not rebound_items:
                        notify_payload["zero_item_reason_code"] = zero_item_reason_code or "ALL_CANDIDATES_VETOED"
                    notify_raw = json.dumps(notify_payload, separators=(",", ":"))
                    if len(notify_raw.encode("utf-8")) > 4096:
                        raise ValueError(f"nautilus_plan_locked pointer payload oversized: {len(notify_raw)} bytes")
                    cur.execute("SELECT pg_notify('nautilus_plan_locked', %s)", (notify_raw,))
        finally:
            conn.close()

        return resolved_plan_id

    @staticmethod
    def _table_exists(cur: Any, table_name: str) -> bool:
        cur.execute("SELECT to_regclass(%s) AS reg", (f"public.{table_name}",))
        row = cur.fetchone()
        if isinstance(row, Mapping):
            return row.get("reg") is not None
        if isinstance(row, (tuple, list)) and row:
            return row[0] is not None
        return False

    def has_locked_plan(
        self,
        trading_date: date | str,
        market: str = "US_EQUITY",
    ) -> bool:
        """
        Return True if a `LOCKED` trading plan exists in `trading_plans` for `(trading_date, market)`
        (including 0-item `LOCKED_NO_TRADE` plans).
        """
        td = (
            date.fromisoformat(str(trading_date)[:10])
            if isinstance(trading_date, str)
            else trading_date
        )
        mkt = str(market or "US_EQUITY").strip()
        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn.cursor() as cur:
                if not self._table_exists(cur, "trading_plans"):
                    return False
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM trading_plans
                        WHERE trading_date = %s::date
                          AND (market = %s OR (%s IN ('US', 'US_EQUITY') AND market IN ('US', 'US_EQUITY')))
                          AND status = 'LOCKED'
                    ) AS has_locked
                    """,
                    (td, mkt, mkt),
                )
                row = cur.fetchone()
                if isinstance(row, Mapping):
                    return bool(row.get("has_locked", row.get("exists", False)))
                if isinstance(row, (tuple, list)) and row:
                    return bool(row[0])
                return False
        finally:
            conn.close()

    def load_locked_plan_metadata(
        self,
        trading_date: date | str,
        market: str = "US_EQUITY",
    ) -> Tuple[str, str | None] | None:
        """Return `(plan_id, locked_at_str)` for the active `LOCKED` plan on `(trading_date, market)`."""
        td = (
            date.fromisoformat(str(trading_date)[:10])
            if isinstance(trading_date, str)
            else trading_date
        )
        mkt = str(market or "US_EQUITY").strip()
        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn.cursor() as cur:
                if not self._table_exists(cur, "trading_plans"):
                    return None
                cur.execute(
                    """
                    SELECT plan_id, locked_at
                    FROM trading_plans
                    WHERE trading_date = %s::date
                      AND (market = %s OR (%s IN ('US', 'US_EQUITY') AND market IN ('US', 'US_EQUITY')))
                      AND status = 'LOCKED'
                    ORDER BY locked_at DESC NULLS LAST, created_at DESC NULLS LAST
                    LIMIT 1
                    """,
                    (td, mkt, mkt),
                )
                row = cur.fetchone()
                if not row:
                    return None
                if isinstance(row, Mapping):
                    pid = row.get("plan_id")
                    locked_at = row.get("locked_at")
                else:
                    pid = row[0]
                    locked_at = row[1] if len(row) > 1 else None
                if pid is None:
                    return None
                return (str(pid), str(locked_at) if locked_at is not None else None)
        finally:
            conn.close()

    def load_latest_plan_lock_event_payload(
        self,
        trading_date: date | str,
        market: str = "US_EQUITY",
    ) -> Dict[str, Any]:
        """Loads the latest `PLAN_LOCKED` event payload for `(trading_date, market)`."""
        td = (
            date.fromisoformat(str(trading_date)[:10])
            if isinstance(trading_date, str)
            else trading_date
        )
        mkt = str(market or "US_EQUITY").strip()
        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn.cursor() as cur:
                if not self._table_exists(cur, "trading_plans"):
                    return {}
                cur.execute(
                    """
                    SELECT p.plan_id, e.payload, p.rejections
                    FROM trading_plans p
                    LEFT JOIN trading_plan_events e
                      ON e.plan_id = p.plan_id AND e.event_type = 'PLAN_LOCKED'
                    WHERE p.trading_date = %s
                      AND (p.market = %s OR (%s IN ('US', 'US_EQUITY') AND p.market IN ('US', 'US_EQUITY')))
                    ORDER BY e.ts DESC NULLS LAST, e.event_id DESC NULLS LAST, p.locked_at DESC NULLS LAST
                    LIMIT 1
                    """,
                    (td, mkt, mkt),
                )
                row = cur.fetchone()
                if row is None:
                    return {}
                raw_payload = row.get("payload")
                if isinstance(raw_payload, str):
                    try:
                        parsed = json.loads(raw_payload)
                    except (TypeError, ValueError):
                        parsed = {}
                elif isinstance(raw_payload, Mapping):
                    parsed = dict(raw_payload)
                else:
                    parsed = {}
                raw_rej = row.get("rejections")
                if isinstance(raw_rej, str):
                    try:
                        rej_list = json.loads(raw_rej)
                    except (TypeError, ValueError):
                        rej_list = []
                elif isinstance(raw_rej, list):
                    rej_list = list(raw_rej)
                else:
                    rej_list = []

                active_plan_symbols: set[str] = set()
                plan_id_val = row.get("plan_id")
                if plan_id_val is not None and self._table_exists(cur, "trading_plan_items"):
                    cur.execute(
                        """
                        SELECT DISTINCT UPPER(symbol) AS symbol
                        FROM trading_plan_items
                        WHERE plan_id = %s
                          AND UPPER(status) NOT IN ('CANCELLED', 'EXPIRED', 'CLOSED')
                        """,
                        (plan_id_val,),
                    )
                    for active_row in cur.fetchall() or ():
                        sym_val = str(active_row.get("symbol") or "").strip().upper()
                        if sym_val:
                            active_plan_symbols.add(sym_val)

                manual_added = {
                    extract_symbol_token(s)
                    for s in (parsed.get("manual_added_symbols") or ())
                    if extract_symbol_token(s)
                }
                protected_symbols = manual_added | active_plan_symbols
                raw_veto_candidates = parsed.get("vetoed_symbols") or rej_list
                if (
                    raw_veto_candidates
                    or "vetoed_symbols" in parsed
                    or parsed.get("carry_over_decisions") is not None
                ):
                    parsed["vetoed_symbols"] = filter_effective_rollover_vetoes(
                        raw_veto_candidates or (),
                        carry_over_decisions=parsed.get("carry_over_decisions"),
                        protected_symbols=protected_symbols,
                    )
                return parsed
        finally:
            conn.close()

    def load_locked_plan_items(
        self,
        trading_date: date | str,
        market: str = "US_EQUITY",
    ) -> List[PlanItemContract]:
        """Load all `PlanItemContract` records belonging to the `LOCKED` plan for `(trading_date, market)`."""
        td = (
            date.fromisoformat(str(trading_date)[:10])
            if isinstance(trading_date, str)
            else trading_date
        )
        mkt = str(market or "US_EQUITY").strip()
        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT UPPER(i.symbol) AS symbol, ARRAY_AGG(DISTINCT i.strategy_id ORDER BY i.strategy_id) AS strategy_ids "
                    "FROM trading_plan_items i JOIN trading_plans p ON p.plan_id = i.plan_id "
                    "WHERE p.trading_date = %s AND (p.market = %s OR (%s IN ('US', 'US_EQUITY') AND p.market IN ('US', 'US_EQUITY'))) "
                    "AND p.status = 'LOCKED' AND i.status NOT IN ('CANCELLED', 'EXPIRED', 'CLOSED') "
                    "GROUP BY UPPER(i.symbol) HAVING COUNT(DISTINCT i.strategy_id) > 1",
                    (td, mkt, mkt),
                )
                conflicts = cur.fetchall() or []
                if conflicts:
                    first = conflicts[0]
                    raise PlanContractValidationError(
                        f"Multiple active strategies for ({td.isoformat()}, {first['symbol']}): {first['strategy_ids']}"
                    )
                cur.execute(
                    "SELECT DISTINCT ON (i.symbol) i.* "
                    "FROM trading_plan_items i JOIN trading_plans p ON p.plan_id = i.plan_id "
                    "WHERE p.trading_date = %s AND (p.market = %s OR (%s IN ('US', 'US_EQUITY') AND p.market IN ('US', 'US_EQUITY'))) "
                    "AND p.status = 'LOCKED' "
                    "ORDER BY i.symbol ASC, "
                    "CASE WHEN i.status IN ('ARMED', 'TRIGGERED', 'PARTIALLY_FILLED', 'FILLED') THEN 0 ELSE 1 END ASC, "
                    "p.locked_at DESC NULLS LAST, i.updated_at DESC, i.item_id DESC",
                    (td, mkt, mkt),
                )
                rows = cur.fetchall()
        finally:
            conn.close()

        contracts: List[PlanItemContract] = []
        for row in rows:
            contract = PlanItemContract.from_db_row(row)
            # Fail-closed PAPER-only allowlist guard across all 5 mode env vars & Alpaca URLs
            assert_paper_mode_for_manual_item(
                contract.sizing_trace.get("origin"),
                symbol=contract.symbol,
                item_id=contract.item_id,
            )
            contract.validate(safety_envelope=self._safety_envelope)
            contracts.append(contract)
        return contracts

    def _query_open_positions(
        self, cur: Any, excluded: set[str], broker: str | None, env: str | None,
    ) -> List[Mapping[str, Any]]:
        if not self._table_exists(cur, "trading_positions"):
            return []
        eff_env = self._resolve_repo_env(env)
        filters, params = ["ABS(qty) > 1e-9", "UPPER(environment) = %s"], [eff_env]
        if broker is not None and str(broker).strip():
            filters.append("LOWER(broker) = LOWER(%s)")
            params.append(str(broker).strip())
        cur.execute(
            f"SELECT * FROM trading_positions WHERE {' AND '.join(filters)} ORDER BY symbol ASC",
            tuple(params),
        )
        out: List[Mapping[str, Any]] = []
        for row in cur.fetchall() or ():
            sym = str(row.get("symbol") or "").strip().upper()
            if sym and sym not in excluded:
                out.append(row)
        return out

    def _load_today_plan_decisions(self, cur: Any, td: date, mkt: str, acc: _DecisionAccumulator) -> UUID | None:
        if not self._table_exists(cur, "trading_plans"):
            return None
        cur.execute(
            "SELECT * FROM trading_plans WHERE trading_date = %s::date AND (market = %s OR (%s IN ('US', 'US_EQUITY') AND market IN ('US', 'US_EQUITY'))) ORDER BY locked_at DESC NULLS LAST, created_at DESC NULLS LAST LIMIT 1",
            (td, mkt, mkt),
        )
        if (plan_row := cur.fetchone()) is None:
            return None
        plan_id = UUID(str(plan_row["plan_id"])) if plan_row.get("plan_id") is not None else None
        _ingest_plan_decisions(plan_row, acc)
        if plan_id is not None and self._table_exists(cur, "trading_plan_events"):
            cur.execute("SELECT payload FROM trading_plan_events WHERE plan_id = %s AND event_type = 'PLAN_LOCKED' ORDER BY ts DESC NULLS LAST LIMIT 1", (plan_id,))
            if (ev := cur.fetchone()) is not None and ev.get("payload") is not None:
                ingest_carry_over_decisions(ev.get("payload"), acc.decisions, acc.vetoes)
                ingest_carry_over_details(ev.get("payload"), acc.details)
        return plan_id

    def _load_deliberation_decisions(
        self, cur: Any, td: date, acc: _DecisionAccumulator,
    ) -> None:
        if not self._table_exists(cur, "committee_deliberation_runs"):
            return
        cur.execute(
            "SELECT carry_over_decisions, vetoed_symbols FROM committee_deliberation_runs "
            "WHERE trading_date = %s::date ORDER BY COALESCE(completed_at, started_at) DESC NULLS LAST LIMIT 1",
            (td,),
        )
        row = cur.fetchone()
        if row is None:
            return
        ingest_carry_over_decisions(row.get("carry_over_decisions"), acc.decisions, acc.vetoes)
        ingest_carry_over_details(row.get("carry_over_decisions"), acc.details)
        for vs in _decode_json(row.get("vetoed_symbols"), []):
            if str(vs).strip():
                acc.vetoes.add(str(vs).strip().upper())

    def _fetch_hist_items(self, cur: Any, td: date, mkt: str, symbols: Sequence[str]) -> Dict[str, Mapping[str, Any]]:
        if not symbols:
            return {}
        cur.execute(
            "SELECT DISTINCT ON (UPPER(i.symbol)) i.* FROM trading_plan_items i "
            "JOIN trading_plans p ON p.plan_id = i.plan_id WHERE p.trading_date < %s::date "
            "AND (p.market = %s OR (%s IN ('US', 'US_EQUITY') AND p.market IN ('US', 'US_EQUITY'))) "
            "AND p.status IN ('LOCKED', 'CLOSED') AND UPPER(i.symbol) = ANY(%s) "
            "ORDER BY UPPER(i.symbol) ASC, p.trading_date DESC, i.updated_at DESC NULLS LAST",
            (td, mkt, mkt, list(symbols)),
        )
        out: Dict[str, Mapping[str, Any]] = {}
        for row in cur.fetchall() or ():
            sym = str(row.get("symbol") or "").strip().upper()
            if sym and sym not in out:
                out[sym] = row
        return out

    def _fetch_items_by_ids(self, cur: Any, item_ids: Sequence[Any]) -> Dict[str, Mapping[str, Any]]:
        norm: List[Any] = []
        for pid in dict.fromkeys(item_ids):
            try:
                norm.append(pid if isinstance(pid, UUID) else UUID(str(pid)))
            except (TypeError, ValueError):
                norm.append(pid)
        if not norm:
            return {}
        cur.execute("SELECT * FROM trading_plan_items WHERE item_id = ANY(%s)", (norm,))
        return {str(r["item_id"]).strip().lower(): r for r in (cur.fetchall() or ()) if r.get("item_id") is not None}

    @staticmethod
    def _resolve_repo_env(env: str | None) -> str:
        from quant_kernel.contracts import require_runtime_environment

        return require_runtime_environment(env).value

    def _exec_prot_stops_query(self, cur: Any, norm_syms: list[str], eff_env: str) -> bool:
        if self._table_exists(cur, "v_active_protective_stops"):
            cur.execute("SELECT symbol, broker, stop_price, status FROM v_active_protective_stops WHERE symbol = ANY(%s) AND environment = %s ORDER BY symbol ASC", (norm_syms, eff_env))
            return True
        if self._table_exists(cur, "broker_open_orders"):
            cur.execute(
                "SELECT o.symbol, o.broker, o.stop_price, o.status FROM broker_open_orders o "
                "WHERE UPPER(o.symbol) = ANY(%s) AND UPPER(o.environment) = %s AND LOWER(o.side) = 'sell' AND (o.qty - o.filled_qty) > 0 "
                "AND LOWER(o.status) IN ('new', 'accepted', 'pending_new', 'accepted_for_bidding', 'stopped', 'calculated', 'partially_filled', 'pending_replace') "
                "AND ((LOWER(o.order_type) = 'stop') OR (LOWER(o.order_type) = 'stop_limit' AND LOWER(o.status) IN ('stopped', 'partially_filled'))) "
                "AND COALESCE(o.stop_price, 0) > 0 AND (o.parent_venue_order_id IS NULL OR NOT EXISTS ("
                "SELECT 1 FROM broker_open_orders p_buy WHERE LOWER(p_buy.broker) = LOWER(o.broker) AND UPPER(p_buy.environment) = UPPER(o.environment) "
                "AND p_buy.venue_order_id = o.parent_venue_order_id AND LOWER(p_buy.side) = 'buy')) ORDER BY UPPER(o.symbol) ASC, o.taken_at DESC NULLS LAST",
                (norm_syms, eff_env),
            )
            return True
        if self._table_exists(cur, "protective_orders"):
            cur.execute("SELECT symbol, broker, stop_price, status FROM protective_orders WHERE UPPER(symbol) = ANY(%s) AND status IN ('ACTIVE', 'WORKING', 'PENDING_NEW', 'REPLACING') ORDER BY UPPER(symbol) ASC, updated_at DESC NULLS LAST", (norm_syms,))
            return True
        return False

    def _fetch_prot_stops(self, cur: Any, syms: Sequence[str], env: str | None = None) -> Dict[str, List[Mapping[str, Any]]]:
        if not syms or not self._exec_prot_stops_query(cur, [str(s).upper() for s in syms], self._resolve_repo_env(env)):
            return {}
        out: Dict[str, List[Mapping[str, Any]]] = {}
        for row in cur.fetchall() or ():
            if s := str(row.get("symbol") or "").strip().upper():
                out.setdefault(s, []).append(row)
        return out

    def _load_batch_ctx(self, cur: Any, open_pos: Sequence[Mapping[str, Any]], td: date, mkt: str, scope: tuple[str | None, str | None]) -> _CarryOverBatchContext:
        broker, env = scope
        acc = _DecisionAccumulator()
        plan_id = self._load_today_plan_decisions(cur, td, mkt, acc)
        self._load_deliberation_decisions(cur, td, acc)
        syms = sorted({str(r["symbol"]).strip().upper() for r in open_pos})
        hist_map, fallback_map = {}, {}
        if self._table_exists(cur, "trading_plan_items"):
            hist_map = self._fetch_hist_items(cur, td, mkt, syms)
            missing = [p["plan_item_id"] for p in open_pos if str(p["symbol"]).strip().upper() not in hist_map and p.get("plan_item_id") is not None]
            if missing:
                fallback_map = self._fetch_items_by_ids(cur, missing)
        prot_map = self._fetch_prot_stops(cur, syms, env=env)
        return _CarryOverBatchContext(plan_id, acc.decisions, acc.vetoes, hist_map, fallback_map, prot_map, broker, acc.details)

    def load_carry_over_items_for_open_positions(
        self, trading_date: date | str, market: str = "US_EQUITY", excluded_symbols: Iterable[str] | None = None, broker: str | None = None, environment: str | None = None,
    ) -> List[PlanItemContract]:
        """Hydrate exit-only `PlanItemContract` items for open overnight positions in batch SQL."""
        td = date.fromisoformat(str(trading_date)[:10]) if isinstance(trading_date, str) else trading_date
        mkt = str(market or "US_EQUITY").strip()
        excluded = {str(s).strip().upper() for s in (excluded_symbols or ()) if str(s).strip()}
        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn.cursor() as cur:
                open_pos = self._query_open_positions(cur, excluded, broker, environment)
                if not open_pos:
                    return []
                ctx = self._load_batch_ctx(cur, open_pos, td, mkt, (broker, environment))
                return [_assemble_carry_over_contract(p, ctx) for p in open_pos]
        finally:
            conn.close()

    def get_plan_item(self, item_id: UUID) -> PlanItemContract:
        """Fetch a single `PlanItemContract` by `item_id`."""
        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM trading_plan_items WHERE item_id = %s",
                    (item_id,),
                )
                row = cur.fetchone()
                if row is None:
                    raise PlanContractValidationError(f"PlanItem {item_id} not found")
                return PlanItemContract.from_db_row(row)
        finally:
            conn.close()

    def reduce_approved_qty_cap(
        self,
        item_id: UUID,
        new_cap: Decimal,
        actor: str = "operator:127.0.0.1",
        reason: str = "Operator risk reduction",
    ) -> PlanItemContract:
        """Monotonically reduce `approved_qty_cap` on an existing locked plan item."""
        cap_dec = _to_decimal(new_cap, "new_cap")
        if cap_dec < Decimal(0):
            raise PlanContractValidationError(f"new_cap cannot be negative: {cap_dec}")

        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM trading_plan_items WHERE item_id = %s FOR UPDATE",
                    (item_id,),
                )
                row = cur.fetchone()
                if row is None:
                    raise PlanContractValidationError(f"PlanItem {item_id} not found")

                current_contract = PlanItemContract.from_db_row(row)
                updated_contract = current_contract.with_reduced_qty_cap(cap_dec)

                cur.execute(
                    """
                        UPDATE trading_plan_items
                        SET approved_qty_cap = %s,
                            updated_at = NOW()
                        WHERE item_id = %s
                        """,
                    (updated_contract.risk_envelope.approved_qty_cap, item_id),
                )

                cur.execute(
                    """
                        INSERT INTO trading_plan_events (
                            plan_id, item_id, event_type, actor, reason, payload
                        ) VALUES (
                            %s, %s, 'QTY_CAP_REDUCED', %s, %s, %s::jsonb
                        )
                        """,
                    (
                        updated_contract.plan_id,
                        item_id,
                        actor,
                        reason,
                        json.dumps(
                            {
                                "old_cap": str(current_contract.risk_envelope.approved_qty_cap),
                                "new_cap": str(updated_contract.risk_envelope.approved_qty_cap),
                            }
                        ),
                    ),
                )
                return updated_contract
        finally:
            conn.close()

    @staticmethod
    def update_item_status_in_tx(
        cur: Any,
        item_id: UUID | str,
        new_status: str,
        *,
        actor: str = "system:telemetry_actor",
        reason: str = "",
        extra_payload: Mapping[str, Any] | None = None,
    ) -> PlanItemContract | None:
        """
        Atomically transition a `trading_plan_items.status` inside an active transaction.

        Idempotently preserves terminal states (`EXPIRED`, `CANCELLED`, `CLOSED`), records a
        `trading_plan_events` audit entry, and notifies `nautilus_plan_gate_sync`.
        """
        norm_status = str(new_status or "").strip().upper()
        if norm_status not in VALID_ITEM_STATUSES:
            raise PlanContractValidationError(
                f"Invalid plan item status {new_status!r}; expected one of {VALID_ITEM_STATUSES}"
            )
        item_uuid = item_id if isinstance(item_id, UUID) else UUID(str(item_id))

        cur.execute(
            "SELECT * FROM trading_plan_items WHERE item_id = %s FOR UPDATE",
            (item_uuid,),
        )
        row = cur.fetchone()
        if row is None:
            return None

        current_contract = PlanItemContract.from_db_row(row)
        cur_status = str(current_contract.status or "").strip().upper()
        if cur_status in ("EXPIRED", "CANCELLED", "CLOSED") or (
            cur_status == "FILLED" and norm_status == "EXPIRED"
        ):
            return current_contract
        if cur_status == norm_status:
            return current_contract

        cur.execute(
            """
            UPDATE trading_plan_items
            SET status = %s,
                updated_at = NOW()
            WHERE item_id = %s
            """,
            (norm_status, item_uuid),
        )
        cur.execute(
            """
            INSERT INTO trading_plan_events (
                plan_id, item_id, event_type, actor, reason, payload
            ) VALUES (
                %s, %s, %s, %s, %s, %s::jsonb
            )
            """,
            (
                current_contract.plan_id,
                item_uuid,
                f"ITEM_{norm_status}",
                actor,
                reason or f"Plan item status transitioned {cur_status} -> {norm_status}",
                json.dumps(
                    {
                        "symbol": current_contract.symbol,
                        "old_status": cur_status,
                        "new_status": norm_status,
                        **(dict(extra_payload) if extra_payload else {}),
                    }
                ),
            ),
        )
        cur.execute("SELECT pg_notify('nautilus_plan_gate_sync', 'trading_plan_items')")
        return replace(current_contract, status=norm_status)

    def update_item_status(
        self,
        item_id: UUID | str,
        new_status: str,
        *,
        actor: str = "system:telemetry_actor",
        reason: str = "",
    ) -> PlanItemContract | None:
        """Atomically update `trading_plan_items.status` with row-level lock and `pg_notify`."""
        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn, conn.cursor() as cur:
                return self.update_item_status_in_tx(
                    cur,
                    item_id,
                    new_status,
                    actor=actor,
                    reason=reason,
                )
        finally:
            conn.close()

    def upsert_instrument_metadata_cache(
        self,
        records: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    ) -> int:
        """Upsert authoritative Alpaca `/v2/assets/{symbol}` metadata into `instrument_metadata_cache`."""
        items: List[Mapping[str, Any]] = (
            [records] if isinstance(records, Mapping) else list(records)
        )
        if not items:
            return 0

        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        upserted = 0
        try:
            with conn, conn.cursor() as cur:
                if not self._table_exists(cur, "instrument_metadata_cache"):
                    return 0
                for rec in items:
                    sym = str(rec.get("symbol") or "").split(".", 1)[0].strip().upper()
                    if not sym:
                        raise PlanContractValidationError(
                            "instrument_metadata_cache record missing symbol"
                        )
                    price_increment = _to_decimal(
                        rec.get("price_increment", "0.01"), "price_increment"
                    )
                    if price_increment <= Decimal(0):
                        raise PlanContractValidationError(
                            f"price_increment must be > 0 for {sym}, got {price_increment}"
                        )
                    price_precision = int(rec.get("price_precision", 2))
                    if not (1 <= price_precision <= 9):
                        raise PlanContractValidationError(
                            f"price_precision must be in [1, 9] for {sym}, got {price_precision}"
                        )
                    min_order_size = _to_decimal(
                        rec.get("min_order_size", "1"), "min_order_size"
                    )
                    if min_order_size <= Decimal(0):
                        raise PlanContractValidationError(
                            f"min_order_size must be > 0 for {sym}, got {min_order_size}"
                        )
                    lot_size = _to_decimal(rec.get("lot_size", "1"), "lot_size")
                    if lot_size <= Decimal(0):
                        raise PlanContractValidationError(
                            f"lot_size must be > 0 for {sym}, got {lot_size}"
                        )
                    raw_payload = rec.get("raw_payload")
                    if raw_payload is None:
                        raw_payload = dict(rec)
                    cur.execute(
                        """
                            INSERT INTO instrument_metadata_cache (
                                symbol, asset_id, exchange, asset_class, name,
                                status, tradable, marginable, shortable,
                                easy_to_borrow, fractionable, min_order_size,
                                price_increment, price_precision, lot_size,
                                raw_payload, fetched_at, updated_at
                            ) VALUES (
                                %s, %s, %s, %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s,
                                %s, %s, %s,
                                %s::jsonb, NOW(), NOW()
                            )
                            ON CONFLICT (symbol) DO UPDATE SET
                                asset_id = EXCLUDED.asset_id,
                                exchange = EXCLUDED.exchange,
                                asset_class = EXCLUDED.asset_class,
                                name = EXCLUDED.name,
                                status = EXCLUDED.status,
                                tradable = EXCLUDED.tradable,
                                marginable = EXCLUDED.marginable,
                                shortable = EXCLUDED.shortable,
                                easy_to_borrow = EXCLUDED.easy_to_borrow,
                                fractionable = EXCLUDED.fractionable,
                                min_order_size = EXCLUDED.min_order_size,
                                price_increment = EXCLUDED.price_increment,
                                price_precision = EXCLUDED.price_precision,
                                lot_size = EXCLUDED.lot_size,
                                raw_payload = EXCLUDED.raw_payload,
                                fetched_at = NOW(),
                                updated_at = NOW()
                            """,
                        (
                            sym,
                            str(rec.get("asset_id") or ""),
                            str(rec.get("exchange") or ""),
                            str(rec.get("asset_class") or "us_equity"),
                            str(rec.get("name") or ""),
                            str(rec.get("status") or "active"),
                            bool(rec.get("tradable", True)),
                            bool(rec.get("marginable", False)),
                            bool(rec.get("shortable", False)),
                            bool(rec.get("easy_to_borrow", False)),
                            bool(rec.get("fractionable", False)),
                            min_order_size,
                            price_increment,
                            price_precision,
                            lot_size,
                            json.dumps(raw_payload, default=str),
                        ),
                    )
                    upserted += 1
        finally:
            conn.close()
        return upserted

    def load_instrument_metadata_cache(
        self,
        symbols: Sequence[str] | None = None,
    ) -> Dict[str, Dict[str, Any]]:
        """Load cached Alpaca instrument metadata from `instrument_metadata_cache` keyed by uppercase symbol."""
        norm_symbols: List[str] | None = None
        if symbols is not None:
            norm_symbols = [
                str(s).split(".", 1)[0].strip().upper()
                for s in symbols
                if str(s).strip()
            ]
            if not norm_symbols:
                return {}

        conn = psycopg2.connect(self._dsn, cursor_factory=RealDictCursor)
        try:
            with conn.cursor() as cur:
                if not self._table_exists(cur, "instrument_metadata_cache"):
                    return {}
                if norm_symbols is not None:
                    cur.execute(
                        """
                        SELECT *
                        FROM instrument_metadata_cache
                        WHERE symbol = ANY(%s)
                        ORDER BY symbol ASC
                        """,
                        (norm_symbols,),
                    )
                else:
                    cur.execute(
                        """
                        SELECT *
                        FROM instrument_metadata_cache
                        ORDER BY symbol ASC
                        """
                    )
                rows = cur.fetchall() or []
                out: Dict[str, Dict[str, Any]] = {}
                for row in rows:
                    sym = str(row.get("symbol") or "").strip().upper()
                    if sym:
                        out[sym] = dict(row)
                return out
        finally:
            conn.close()
