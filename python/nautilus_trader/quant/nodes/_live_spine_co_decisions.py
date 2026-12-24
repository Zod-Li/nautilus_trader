"""Phase-A carry-over decision mapping helpers for `LiveSafetySpine` sleeve wiring."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from decimal import Decimal
from decimal import InvalidOperation

import psycopg2
from quant_kernel.contracts import AccountSettlementMode
from quant_kernel.contracts import BrokerId
from quant_kernel.contracts import Environment
from quant_kernel.contracts import EvidenceRef
from quant_kernel.contracts import EvidenceSource
from quant_kernel.contracts import LotId
from quant_kernel.contracts import PositionKey
from quant_kernel.contracts import SevereCatalystClass
from quant_kernel.contracts import StrategySleeveId
from quant_kernel.contracts import VerifiedSevereEvent

from nautilus_trader.quant.contracts.directive import CarryOverDecision
from nautilus_trader.quant.contracts.directive import ExitAlphaDecayCarryOver
from nautilus_trader.quant.contracts.directive import ExitCircuitCarryOver
from nautilus_trader.quant.contracts.directive import ExitHorizonCarryOver
from nautilus_trader.quant.contracts.directive import ExitThesisSevereCarryOver
from nautilus_trader.quant.contracts.directive import HoldCarryOver
from nautilus_trader.quant.contracts.directive import TightenStopCarryOver
from nautilus_trader.quant.contracts.directive import TrimRebalanceCarryOver
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.ports import BrokerPositionProbe
from nautilus_trader.quant.contracts.ports import CorporateActionAdjustment
from nautilus_trader.quant.contracts.ports import SessionInstant
from nautilus_trader.quant.contracts.position_book import BookPosition
from nautilus_trader.quant.contracts.position_book import LivePositionBookPort


_log = logging.getLogger(__name__)
_SIMPLE_CO_DECISION_MAP: dict[str, type[CarryOverDecision]] = {
    "EXIT_CIRCUIT": ExitCircuitCarryOver,
    "CIRCUIT_DEMOTED": ExitCircuitCarryOver,
    "EXIT_HORIZON": ExitHorizonCarryOver,
    "HORIZON_MATURITY": ExitHorizonCarryOver,
    "EXIT_AT_OPEN": ExitHorizonCarryOver,
    "FORCE_EXIT": ExitHorizonCarryOver,
    "EXIT_ALPHA_DECAY": ExitAlphaDecayCarryOver,
    "ALPHA_RANK_DECAY": ExitAlphaDecayCarryOver,
}


def resolve_strategy_owner_id(strategy: object) -> str | None:
    """Resolve authoritative Nautilus `StrategyId` string (`strategy_id` first, fallback `id`)."""
    if strategy is None:
        return None
    raw = getattr(strategy, "strategy_id", None) or getattr(strategy, "id", None)
    clean = str(raw or "").strip()
    return clean or None


_PDT_EQUITY_THRESHOLD_USD = Decimal(30000)
_DEFAULT_CASH_RESERVE_PCT = Decimal("0.20")


def _resolve_settlement_mode(equity: Decimal, account_type: object = None) -> AccountSettlementMode:
    env_override = str(os.environ.get("ACCOUNT_SETTLEMENT_MODE", "")).strip().upper()
    if env_override == AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT.value:
        return AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
    if env_override == AccountSettlementMode.ZERO_LEVERAGE_MARGIN_ACCOUNT.value:
        return AccountSettlementMode.ZERO_LEVERAGE_MARGIN_ACCOUNT
    acct_norm = str(account_type or "").strip().upper()
    if acct_norm == "CASH":
        return AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
    if acct_norm == "MARGIN":
        return AccountSettlementMode.ZERO_LEVERAGE_MARGIN_ACCOUNT
    return (
        AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
        if equity < _PDT_EQUITY_THRESHOLD_USD
        else AccountSettlementMode.ZERO_LEVERAGE_MARGIN_ACCOUNT
    )


def _fetch_account_row_with_settlement(
    cur: psycopg2.extensions.cursor,
    environment: Environment,
) -> tuple[object, ...] | None:
    cur.execute(
        "SELECT equity, cash_balance, buying_power, account_type, settled_cash "
        "FROM trading_accounts WHERE UPPER(environment) = UPPER(%s) "
        "ORDER BY updated_at DESC LIMIT 1",
        (environment.value,),
    )
    return cur.fetchone()


def _parse_nonneg_decimal(raw: object) -> Decimal | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        dec = Decimal(str(raw))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not dec.is_finite() or dec < Decimal(0):
        return None
    return dec


def _query_open_buy_notional_usd(cur: object, environment: Environment) -> Decimal:
    cur.execute("SELECT to_regclass('public.broker_open_orders') IS NOT NULL")  # type: ignore[attr-defined]
    if not bool((cur.fetchone() or (False,))[0]):  # type: ignore[attr-defined]
        return Decimal(0)
    cur.execute(  # type: ignore[attr-defined]
        """
        SELECT COALESCE(SUM(
            GREATEST(0, COALESCE(qty, 0) - COALESCE(filled_qty, 0))
            * COALESCE(NULLIF(limit_price, 0), NULLIF(stop_price, 0), 0)
        ), 0)
        FROM broker_open_orders
        WHERE UPPER(environment) = UPPER(%s)
          AND LOWER(side) = 'buy'
          AND LOWER(status) NOT IN ('filled', 'canceled', 'cancelled', 'expired', 'rejected', 'done_for_day', 'replaced')
        """,
        (environment.value,),
    )
    row = cur.fetchone()  # type: ignore[attr-defined]
    return max(Decimal(0), Decimal(str(row[0] if row and row[0] is not None else 0)))


def _normalize_approved_reserve_pct(raw_val: object) -> Decimal:
    raw = Decimal(str(raw_val))
    frac = raw / Decimal(100) if raw > Decimal(1) else raw
    if frac > Decimal(1):
        return Decimal(1)
    if frac < Decimal(0):
        return _DEFAULT_CASH_RESERVE_PCT
    return max(Decimal("0.05"), frac)


def _query_active_cash_reserve_pct(cur: object, explicit_pct: Decimal | None) -> Decimal:
    if explicit_pct is not None:
        if explicit_pct < Decimal(0):
            return _DEFAULT_CASH_RESERVE_PCT
        efrac = explicit_pct / Decimal(100) if explicit_pct > Decimal(1) else explicit_pct
        return min(Decimal(1), efrac)
    cur.execute("SELECT to_regclass('public.config_versions') IS NOT NULL")  # type: ignore[attr-defined]
    if not bool((cur.fetchone() or (False,))[0]):  # type: ignore[attr-defined]
        return _DEFAULT_CASH_RESERVE_PCT
    cur.execute(  # type: ignore[attr-defined]
        "SELECT config->'capital'->>'cash_reserve_pct' FROM config_versions "
        "WHERE state = 'APPROVED' AND (effective_at IS NULL OR effective_at <= NOW()) "
        "ORDER BY effective_at DESC NULLS LAST, version_id DESC LIMIT 1"
    )
    row = cur.fetchone()  # type: ignore[attr-defined]
    return _normalize_approved_reserve_pct(row[0]) if (row and row[0] is not None) else _DEFAULT_CASH_RESERVE_PCT


def _compute_free_bp_from_account_row(
    row: tuple[object, ...],
    open_buy_usd: Decimal,
    eff_reserve_pct: Decimal,
) -> tuple[Decimal, AccountSettlementMode]:
    eq = _parse_nonneg_decimal(row[0])
    cash = _parse_nonneg_decimal(row[1])
    bp = _parse_nonneg_decimal(row[2]) if row[2] is not None else cash
    if eq is None or cash is None or bp is None:
        return Decimal(0), AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
    mode = _resolve_settlement_mode(eq, row[3])
    eff_cash = cash
    if mode is AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT:
        settled_dec = _parse_nonneg_decimal(row[4])
        if settled_dec is None:
            return Decimal(0), mode
        eff_cash = min(cash, settled_dec)
    reserve = max(Decimal(0), eq * eff_reserve_pct)
    free_bp = max(Decimal(0), min(max(Decimal(0), eff_cash - open_buy_usd), bp) - reserve)
    return free_bp, mode


def load_active_cash_reserve_pct(
    dsn: str,
    cash_reserve_pct: Decimal | None = None,
) -> Decimal:
    """Load effective cash reserve fraction from approved config (fail-safe to 20%)."""
    dsn_str = str(dsn or "").strip()
    if not dsn_str.lower().startswith(("postgresql://", "postgres://")):
        return _DEFAULT_CASH_RESERVE_PCT
    try:
        with closing(psycopg2.connect(dsn_str, connect_timeout=3)) as conn, conn.cursor() as cur:
            return _query_active_cash_reserve_pct(cur, cash_reserve_pct)
    except (psycopg2.Error, OSError, ValueError, TypeError, InvalidOperation) as exc:
        _log.warning("load_active_cash_reserve_pct failed (using default 20%%): %s", exc)
        return _DEFAULT_CASH_RESERVE_PCT


def load_account_buying_power_and_settlement(
    dsn: str,
    environment: Environment,
    cash_reserve_pct: Decimal | None = None,
) -> tuple[Decimal, AccountSettlementMode]:
    """Load deployable free BP (`min(eff_cash - open_buys, bp) - equity*reserve`) & settlement mode (Fail-Closed)."""
    dsn_str = str(dsn or "").strip()
    if not dsn_str.lower().startswith(("postgresql://", "postgres://")):
        return Decimal(0), AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
    try:
        with closing(psycopg2.connect(dsn_str, connect_timeout=3)) as conn, conn.cursor() as cur:
            row = _fetch_account_row_with_settlement(cur, environment)
            if not row:
                return Decimal(0), AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT
            open_buy_usd = _query_open_buy_notional_usd(cur, environment)
            eff_reserve_pct = _query_active_cash_reserve_pct(cur, cash_reserve_pct)
            return _compute_free_bp_from_account_row(row, open_buy_usd, eff_reserve_pct)
    except Exception as exc:
        _log.warning("load_account_buying_power_and_settlement(%s) failed (fail-closed): %s", environment.value, exc)
        return Decimal(0), AccountSettlementMode.T_PLUS_1_CASH_ACCOUNT


def _query_pending_split_rows(
    dsn_str: str,
    environment: Environment,
    symbols: list[str],
    session_date: date,
) -> list[tuple[object, ...]]:
    with closing(psycopg2.connect(dsn_str, connect_timeout=3)) as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.corporate_actions') IS NOT NULL")
        if not bool((cur.fetchone() or (False,))[0]):
            return []
        cur.execute("SELECT to_regclass('public.position_lots') IS NOT NULL")
        has_lots = bool((cur.fetchone() or (False,))[0])
        lot_filter = (
            "AND EXISTS (SELECT 1 FROM position_lots pl "
            "WHERE LOWER(pl.broker) = 'alpaca' AND UPPER(pl.environment) = UPPER(%s) "
            "AND UPPER(pl.symbol) = UPPER(ca.symbol) AND pl.management = 'MANAGED' "
            "AND pl.open_qty > 0 AND pl.closed_at IS NULL AND pl.opened_session < ca.ex_date "
            "AND COALESCE(pl.last_corporate_action_id, -1) <> ca.action_id) "
            if has_lots else ""
        )
        params: tuple[object, ...] = (
            (symbols, session_date, session_date, environment.value)
            if has_lots
            else (symbols, session_date, session_date)
        )
        cur.execute(
            f"""
            SELECT ca.action_id, UPPER(ca.symbol), ca.ratio, UPPER(ca.action_type)
            FROM corporate_actions ca
            WHERE UPPER(ca.symbol) = ANY(%s)
              AND ca.action_type IN ('SPLIT', 'DIVIDEND_STOCK')
              AND ca.ex_date <= %s
              AND ca.ex_date >= (%s::date - INTERVAL '7 days')
              AND ca.ratio > 0 AND ca.ratio <> 1.0
              {lot_filter}
            ORDER BY ca.ex_date ASC, ca.action_id ASC
            """,
            params,
        )
        return list(cur.fetchall() or ())


def _build_ca_adjustment(
    row: tuple[object, ...],
    environment: Environment,
    probe: BrokerPositionProbe,
) -> CorporateActionAdjustment | None:
    aid, sym_r, ratio_r, action_type_r = row[0], row[1], row[2], (str(row[3]).upper() if len(row) > 3 else "SPLIT")
    raw_ratio = Decimal(str(ratio_r))
    eff_ratio = (Decimal(1) + raw_ratio) if (action_type_r == "DIVIDEND_STOCK" and Decimal(0) < raw_ratio < Decimal(1)) else raw_ratio
    key = PositionKey(broker=BrokerId.ALPACA, environment=environment, symbol=str(sym_r).upper())
    try:
        broker_qty = probe.probe(key).broker_qty
    except Exception as exc:
        _log.warning("Skipping corporate_action_id=%s for %s: probe failed: %s", aid, sym_r, exc)
        return None
    return CorporateActionAdjustment(key, int(aid), eff_ratio, broker_qty) if broker_qty > Decimal(0) else None


def load_pending_corporate_actions_for_session(
    dsn: str,
    environment: Environment,
    session_date: date,
    positions: Sequence[BookPosition],
    probe: BrokerPositionProbe,
) -> tuple[CorporateActionAdjustment, ...]:
    """Load unapplied PG split/stock-dividend corporate actions for open positions on `session_date`."""
    dsn_str = str(dsn or "").strip()
    syms = sorted({p.key.symbol.upper() for p in positions if p.key.environment == environment and p.managed_qty > Decimal(0)})
    if not syms or not dsn_str.lower().startswith(("postgresql://", "postgres://")):
        return ()
    try:
        rows = _query_pending_split_rows(dsn_str, environment, syms, session_date)
    except Exception as exc:
        _log.warning("load_pending_corporate_actions_for_session(%s) failed: %s", session_date, exc)
        return ()
    return tuple(adj for r in rows if (adj := _build_ca_adjustment(r, environment, probe)) is not None)


def _parse_carry_over_json_cell(cell: object) -> tuple[Mapping[str, object], ...]:
    if cell is None:
        return ()
    raw = json.loads(cell) if isinstance(cell, str) else cell
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return ()
    return tuple(dict(rec) for rec in raw if isinstance(rec, Mapping))


def load_locked_carry_over_decisions_for_session(
    dsn: str,
    trading_date: date | None = None,
    market: str = "US_EQUITY",
) -> tuple[Mapping[str, object], ...]:
    """Load `trading_plans.carry_over_decisions` for the active `LOCKED` session plan."""
    dsn_str = str(dsn or "").strip()
    if not dsn_str.lower().startswith(("postgresql://", "postgres://")):
        return ()
    mkt = str(market or "US_EQUITY").strip().upper()
    date_clause = "AND trading_date = %s " if trading_date is not None else ""
    params: tuple[object, ...] = (mkt, mkt, trading_date) if trading_date is not None else (mkt, mkt)
    try:
        with closing(psycopg2.connect(dsn_str, connect_timeout=3)) as conn, conn.cursor() as cur:
            cur.execute(
                f"SELECT carry_over_decisions FROM trading_plans WHERE status = 'LOCKED' "
                f"AND (market = %s OR (%s IN ('US', 'US_EQUITY') AND market IN ('US', 'US_EQUITY'))) "
                f"{date_clause}ORDER BY trading_date DESC, locked_at DESC NULLS LAST LIMIT 1",
                params,
            )
            row = cur.fetchone()
    except Exception as exc:
        _log.warning("load_locked_carry_over_decisions_for_session(%s) failed: %s", trading_date, exc)
        return ()
    return _parse_carry_over_json_cell(row[0] if row else None)


def _parse_severe_class_strict(raw: object) -> SevereCatalystClass | None:
    if not raw:
        return None
    text = str(raw).strip().upper()
    try:
        return SevereCatalystClass(text)
    except ValueError:
        _log.error("Invalid severe_class=%r in carry-over decision; failing closed to HOLD", raw)
        return None


def _parse_evidence_source_strict(raw: object) -> EvidenceSource | None:
    if not raw:
        return None
    text = str(raw).strip().upper()
    try:
        return EvidenceSource(text)
    except ValueError:
        _log.error("Invalid evidence_source=%r in carry-over decision; failing closed to HOLD", raw)
        return None


def _severe_co_decision(
    sym: str,
    lot_id: LotId,
    meta: Mapping[str, object],
    now_instant: SessionInstant,
) -> CarryOverDecision:
    severe_cls = _parse_severe_class_strict(meta.get("severe_class"))
    ev_src = _parse_evidence_source_strict(meta.get("evidence_source"))
    source_id = str(meta.get("evidence_source_id") or meta.get("source_id") or "").strip()
    if severe_cls is None or ev_src is None or not source_id:
        _log.error(
            "Missing verified severe evidence for %s (lot=%s); refusing fabricated HALT_FEED and failing closed to HOLD",
            sym,
            lot_id.value,
        )
        return HoldCarryOver(lot=lot_id)
    ev = VerifiedSevereEvent(
        symbol=sym,
        cls=severe_cls,
        evidence=EvidenceRef(
            source=ev_src,
            source_id=source_id,
            published_at=now_instant.now_et.astimezone(UTC),
        ),
    )
    return ExitThesisSevereCarryOver(lot=lot_id, severe_event=ev)


def _positive_decimal_meta(meta: Mapping[str, object], key: str) -> Decimal | None:
    raw = meta.get(key)
    if raw is None:
        return None
    val = Decimal(str(raw))
    return val if val > Decimal(0) else None


def _param_co_decision(eff: str, lot_id: LotId, meta: Mapping[str, object]) -> CarryOverDecision | None:
    if eff in ("TRIM", "TRIM_REBALANCE") and (trim_q := _positive_decimal_meta(meta, "trim_qty")) is not None:
        return TrimRebalanceCarryOver(lot=lot_id, trim_qty=trim_q)
    if eff in ("TIGHTEN_STOP", "RENEWED_ACTIVE") and (tight_s := _positive_decimal_meta(meta, "tightened_stop")) is not None:
        return TightenStopCarryOver(lot=lot_id, tightened_stop=tight_s)
    return None


def decision_from_status_and_meta(
    sym: str,
    lot_id: LotId,
    status: str,
    meta: Mapping[str, object],
    now_instant: SessionInstant,
) -> CarryOverDecision:
    """Translate carry-over directive status and lossless metadata into a typed `CarryOverDecision`."""
    eff = str(meta.get("carry_over_directive") or meta.get("directive") or status or "").strip().upper()
    if (cls := _SIMPLE_CO_DECISION_MAP.get(eff)) is not None:
        return cls(lot=lot_id)  # type: ignore[call-arg]
    if eff in ("EXIT_THESIS_SEVERE", "THESIS_INVALIDATED_EXIT"):
        return _severe_co_decision(sym, lot_id, meta, now_instant)
    return _param_co_decision(eff, lot_id, meta) or HoldCarryOver(lot=lot_id)


def _index_raw_co_decisions(
    raw_co_decisions: Sequence[Mapping[str, object]],
) -> tuple[dict[str, Mapping[str, object]], dict[str, Mapping[str, object]]]:
    by_lot: dict[str, Mapping[str, object]] = {}
    by_sym: dict[str, Mapping[str, object]] = {}
    for rec in raw_co_decisions:
        if not isinstance(rec, Mapping):
            continue
        if lot_v := str(rec.get("lot") or "").strip():
            by_lot[lot_v] = rec
        if sym_v := str(rec.get("symbol") or "").strip().upper():
            by_sym[sym_v] = rec
    return by_lot, by_sym


def _phase_a_for_lot(
    sym: str,
    lot_id: LotId,
    item: PlanItemContract | None,
    raw_rec: Mapping[str, object] | None,
    now_instant: SessionInstant,
) -> CarryOverDecision | None:
    if raw_rec is not None:
        st = str(raw_rec.get("directive") or raw_rec.get("decision") or raw_rec.get("lifecycle_state") or "").strip().upper()
        return decision_from_status_and_meta(sym, lot_id, st, raw_rec, now_instant)
    if item is not None:
        status = str(item.carry_over_status or "").strip().upper()
        meta = {**dict(item.sizing_trace), "source_id": f"plan_co:{item.item_id}"}
        return decision_from_status_and_meta(sym, lot_id, status, meta, now_instant)
    return None


def build_phase_a_decisions(
    sleeve_id: StrategySleeveId,
    book: LivePositionBookPort,
    items: Sequence[PlanItemContract],
    now_instant: SessionInstant,
    raw_co_decisions: Sequence[Mapping[str, object]] = (),
) -> tuple[CarryOverDecision, ...]:
    """Assemble typed Phase-A carry-over decisions for all open lots belonging to `sleeve_id`."""
    item_by_sym = {it.symbol.upper(): it for it in items}
    co_by_lot, co_by_sym = _index_raw_co_decisions(raw_co_decisions)
    decisions: list[CarryOverDecision] = []
    for pos in book.open_positions_now():
        sym = pos.key.symbol.upper()
        item = item_by_sym.get(sym)
        for lot_view in pos.lots:
            if lot_view.sleeve_id != sleeve_id:
                continue
            raw_rec = co_by_lot.get(lot_view.lot.value) or co_by_sym.get(sym)
            if (dec := _phase_a_for_lot(sym, lot_view.lot, item, raw_rec, now_instant)) is not None:
                decisions.append(dec)
    return tuple(decisions)


_SEVERE_CO_STATUSES = frozenset({"THESIS_INVALIDATED_EXIT", "EXIT_THESIS_SEVERE", "EXIT_CIRCUIT"})
_EXIT_ONLY_CO_STATUSES = frozenset({
    "CARRY_OVER_EXIT_ONLY",
    "EXIT_HORIZON",
    "EXIT_ALPHA_DECAY",
    "TRIM_REBALANCE",
    "TIGHTEN_STOP",
})


@dataclass(frozen=True, slots=True)
class PendingCarryOverState:
    """Typed two-phase carry-over state carried across `attach_live_safety_spine`."""

    strategy: object
    symbol: str
    co_status: str
    signed_co_qty: Decimal
    inst_status: str


def apply_pre_spine_carry_over_guards(state: PendingCarryOverState) -> bool:
    """
    Apply halt and exit-only carry-over guards BEFORE `attach_live_safety_spine`.

    Returns ``True`` when the strategy also requires post-spine severe exit escalation
    once `ExitRouter` is bound by `attach_live_safety_spine`.
    """
    if state.inst_status == "VENUE_HALTED_FROZEN":
        mark_halted = getattr(state.strategy, "mark_instrument_halted", None)
        if callable(mark_halted):
            mark_halted()
    is_severe = state.co_status in _SEVERE_CO_STATUSES
    if (
        is_severe
        or state.co_status in _EXIT_ONLY_CO_STATUSES
        or state.inst_status in ("DEGRADED_CACHED_INSTRUMENT", "VENUE_HALTED_FROZEN")
    ):
        enter_exit_only = getattr(state.strategy, "enter_carry_over_exit_only_mode", None)
        if callable(enter_exit_only):
            enter_exit_only()
    return is_severe


def hydrate_and_guard_carry_over(
    state: PendingCarryOverState,
    hydrate_swing_fn: Callable[[object, str, date], None],
    trading_date: date,
    pending_severe: list[PendingCarryOverState],
) -> None:
    """Hydrate carry-over position qty/swing state and apply pre-spine halt/exit-only guards."""
    if state.signed_co_qty != Decimal(0):
        set_qty = getattr(state.strategy, "set_tracked_position_signed_qty", None)
        if callable(set_qty):
            set_qty(state.signed_co_qty)
        hydrate_swing_fn(state.strategy, state.symbol, trading_date)
    if apply_pre_spine_carry_over_guards(state):
        pending_severe.append(state)


def trigger_post_spine_severe_exits(pending: Sequence[PendingCarryOverState]) -> None:
    """Escalate severe carry-over statuses AFTER `attach_live_safety_spine` binds `ExitRouter`."""
    for state in pending:
        if state.co_status not in _SEVERE_CO_STATUSES:
            continue
        trigger = getattr(state.strategy, "trigger_thesis_invalidated_exit", None)
        if callable(trigger):
            trigger(execute_immediately=False, reason_tag=state.co_status)


__all__ = [
    "PendingCarryOverState",
    "apply_pre_spine_carry_over_guards",
    "build_phase_a_decisions",
    "decision_from_status_and_meta",
    "hydrate_and_guard_carry_over",
    "load_account_buying_power_and_settlement",
    "load_active_cash_reserve_pct",
    "load_locked_carry_over_decisions_for_session",
    "resolve_strategy_owner_id",
    "trigger_post_spine_severe_exits",
]
