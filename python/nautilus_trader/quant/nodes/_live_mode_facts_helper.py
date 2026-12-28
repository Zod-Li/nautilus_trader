"""Shared LRC-A HealthFactStore publishers and `max(PG, local)` ModeDecision joiner."""

from __future__ import annotations

import json
import logging
import time
from datetime import date
from datetime import datetime

import psycopg2
from quant_kernel.contracts import MODE_RULES_V1
from quant_kernel.contracts import ClearPolicyKind
from quant_kernel.contracts import FactOwner
from quant_kernel.contracts import HealthDetailCode
from quant_kernel.contracts import HealthFact
from quant_kernel.contracts import HealthFactKind
from quant_kernel.contracts import HealthFactStore
from quant_kernel.contracts import HealthFactWrite
from quant_kernel.contracts import HealthScope
from quant_kernel.contracts import ModeDecision
from quant_kernel.contracts import ModeEvalContext
from quant_kernel.contracts import ModeEvalHistory
from quant_kernel.contracts import ScopeKind
from quant_kernel.contracts import SymbolModeOverride
from quant_kernel.contracts import SystemMode
from quant_kernel.contracts import clear_health_fact_in_tx
from quant_kernel.contracts import evaluate_mode


logger = logging.getLogger(__name__)


def emit_directive_fallback_fact(dsn: str, session_date: date) -> None:
    """Best-effort publish `DIRECTIVE_FALLBACK_ACTIVE` when LOCKED plan is unavailable."""
    try:
        HealthFactStore(dsn).raise_fact(
            HealthFactWrite(
                kind=HealthFactKind.DIRECTIVE_FALLBACK_ACTIVE,
                scope=HealthScope(kind=ScopeKind.GLOBAL, symbol=""),
                owner=FactOwner.COMMITTEE,
                detail=HealthDetailCode.COMMITTEE_DEADLINE_OR_STEP3_DOWN,
                clear_policy=ClearPolicyKind.AUTO_NEXT_SESSION,
                observed_session=session_date,
                observed_at_ns=time.time_ns(),
            )
        )
    except Exception as exc:
        logger.warning("Failed raising DIRECTIVE_FALLBACK_ACTIVE fact: %s", exc)


def emit_feed_disconnect_fact(dsn: str, session_date: date, now_ns: int) -> None:
    """Publish `LOCAL_FEED_DISCONNECT` (`NAUTILUS_FEED`) to `HealthFactStore`."""
    HealthFactStore(dsn).raise_fact(
        HealthFactWrite(
            kind=HealthFactKind.LOCAL_FEED_DISCONNECT,
            scope=HealthScope(kind=ScopeKind.GLOBAL, symbol=""),
            owner=FactOwner.NAUTILUS_FEED,
            detail=HealthDetailCode.DATA_WS_DISCONNECTED,
            clear_policy=ClearPolicyKind.AUTO_AFTER_CLEAN_OBSERVATIONS,
            observed_session=session_date,
            observed_at_ns=now_ns,
        )
    )


def clear_feed_disconnect_fact(dsn: str) -> None:
    """Clear `LOCAL_FEED_DISCONNECT` (`NAUTILUS_FEED`) from `HealthFactStore`."""
    HealthFactStore(dsn).clear_fact(
        HealthFactKind.LOCAL_FEED_DISCONNECT,
        HealthScope(kind=ScopeKind.GLOBAL, symbol=""),
        FactOwner.NAUTILUS_FEED,
    )


def emit_intraday_catalyst_defense_fact(
    dsn: str,
    session_date: date,
    now_ns: int,
) -> None:
    """Publish `INTRADAY_CATALYST_DEFENSE` (`NAUTILUS_DEFENSE`) to `HealthFactStore`."""
    HealthFactStore(dsn).raise_fact(
        HealthFactWrite(
            kind=HealthFactKind.INTRADAY_CATALYST_DEFENSE,
            scope=HealthScope(kind=ScopeKind.GLOBAL, symbol=""),
            owner=FactOwner.NAUTILUS_DEFENSE,
            detail=HealthDetailCode.INTRADAY_SEVERE_CATALYST,
            clear_policy=ClearPolicyKind.AUTO_NEXT_SESSION,
            observed_session=session_date,
            observed_at_ns=now_ns,
        )
    )


def clear_phantom_intraday_catalyst_defense_fact(dsn: str | None) -> None:
    """Delete `INTRADAY_CATALYST_DEFENSE` rows lacking any backing intraday defense alert."""
    if not dsn:
        return
    try:
        conn = psycopg2.connect(dsn, connect_timeout=3, options="-c statement_timeout=3000")
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT to_regclass('public.health_facts') IS NOT NULL, "
                    "to_regclass('public.alert_outbox') IS NOT NULL"
                )
                row = cur.fetchone()
                if not row or not row[0] or not row[1]:
                    return
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM health_facts hf
                        WHERE hf.kind = 'INTRADAY_CATALYST_DEFENSE'
                          AND hf.scope_kind = 'GLOBAL'
                          AND hf.symbol = ''
                          AND hf.owner = 'NAUTILUS_DEFENSE'
                          AND NOT EXISTS (
                              SELECT 1
                              FROM alert_outbox ao
                              WHERE ao.created_at >= (hf.observed_session::timestamp AT TIME ZONE 'America/New_York')
                                AND ao.event_type IN (
                                    'INTRADAY_CATALYST_EXIT_TRIGGERED',
                                    'INTRADAY_NEWS_FEEDER_UNAVAILABLE',
                                    'INTRADAY_NEWS_CONSUMER_DEGRADED',
                                    'INTRADAY_MACRO_CALENDAR_UNAVAILABLE'
                                )
                          )
                    )
                    """
                )
                exists_row = cur.fetchone()
                if exists_row and exists_row[0]:
                    clear_health_fact_in_tx(
                        cur,
                        HealthFactKind.INTRADAY_CATALYST_DEFENSE,
                        HealthScope(kind=ScopeKind.GLOBAL, symbol=""),
                        FactOwner.NAUTILUS_DEFENSE,
                    )
        finally:
            conn.close()
    except Exception as exc:
        logger.warning("Failed clearing phantom INTRADAY_CATALYST_DEFENSE fact: %s", exc)


def _parse_system_mode(raw: object) -> SystemMode:
    if isinstance(raw, bool):
        return SystemMode.NO_NEW_ENTRIES
    if isinstance(raw, int):
        try:
            return SystemMode(raw)
        except ValueError:
            return SystemMode.NO_NEW_ENTRIES
    text = str(raw or "").strip().upper()
    if text in SystemMode.__members__:
        return SystemMode[text]
    return SystemMode.NO_NEW_ENTRIES


def _parse_symbol_modes(raw_syms: object) -> tuple[SymbolModeOverride, ...]:
    overrides: list[SymbolModeOverride] = []
    if isinstance(raw_syms, list):
        for item in raw_syms:
            if isinstance(item, dict) and item.get("symbol"):
                overrides.append(
                    SymbolModeOverride(
                        symbol=str(item["symbol"]).upper(),
                        mode=_parse_system_mode(item.get("mode")),
                    )
                )
    elif isinstance(raw_syms, dict):
        for sym, mode_val in raw_syms.items():
            overrides.append(
                SymbolModeOverride(
                    symbol=str(sym).upper(),
                    mode=_parse_system_mode(mode_val),
                )
            )
    return tuple(overrides)


def _is_lease_expired(lease_valid_until: object, db_now: object) -> bool:
    if isinstance(lease_valid_until, datetime) and isinstance(db_now, datetime):
        return lease_valid_until <= db_now
    return True


def _fail_closed_pg_mode_decision() -> ModeDecision:
    return ModeDecision(
        global_mode=SystemMode.NO_NEW_ENTRIES,
        symbol_modes=(),
        rules_version=MODE_RULES_V1.rules_version,
    )


def _decode_pg_mode_row(row: tuple[object, ...]) -> ModeDecision:
    if row[0] is None:
        return _fail_closed_pg_mode_decision()
    raw_payload = row[0]
    payload = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
    if not isinstance(payload, dict):
        return _fail_closed_pg_mode_decision()
    lease_until = row[1] if len(row) > 1 else None
    db_now = row[2] if len(row) > 2 else None
    rules_version = int(payload.get("rules_version") or 1)
    global_mode = _parse_system_mode(payload.get("global_mode"))
    if _is_lease_expired(lease_until, db_now) or rules_version != MODE_RULES_V1.rules_version:
        global_mode = SystemMode(max(global_mode, SystemMode.NO_NEW_ENTRIES))
    return ModeDecision(
        global_mode=global_mode,
        symbol_modes=_parse_symbol_modes(payload.get("symbol_modes")),
        rules_version=rules_version,
    )


def load_pg_mode_decision(dsn: str, *, pg_pool: object | None = None) -> ModeDecision:
    """Read latest `SYSTEM_MODE` snapshot published by Go ModeController (fail-closed on missing/expired lease)."""
    conn = (
        pg_pool.getconn()  # type: ignore[attr-defined]
        if pg_pool is not None
        else psycopg2.connect(dsn, connect_timeout=3)
    )
    broken = False
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT mode_payload, lease_valid_until, NOW() "
                "FROM system_flags WHERE flag = 'SYSTEM_MODE'"
            )
            row = cur.fetchone()
            return _fail_closed_pg_mode_decision() if row is None else _decode_pg_mode_row(row)
    except Exception:
        broken = True
        raise
    finally:
        if not getattr(conn, "closed", 0):
            conn.rollback()
        if pg_pool is not None:
            pg_pool.putconn(conn, close=broken)  # type: ignore[attr-defined]
        else:
            conn.close()


def join_mode_decisions(
    pg_decision: ModeDecision | None,
    local_decision: ModeDecision,
) -> ModeDecision:
    """Compute monotone lattice join `max(PG, local)` (fail-closed on missing PG or rules_version drift)."""
    effective_pg = pg_decision if pg_decision is not None else _fail_closed_pg_mode_decision()
    joined_global = SystemMode(max(effective_pg.global_mode, local_decision.global_mode))
    eff_rules_ver = min(effective_pg.rules_version, local_decision.rules_version)
    if (
        effective_pg.rules_version != MODE_RULES_V1.rules_version
        or local_decision.rules_version != MODE_RULES_V1.rules_version
    ):
        joined_global = SystemMode(max(joined_global, SystemMode.NO_NEW_ENTRIES))
    sym_map: dict[str, SystemMode] = {}
    for entry in effective_pg.symbol_modes + local_decision.symbol_modes:
        prev = sym_map.get(entry.symbol, joined_global)
        sym_map[entry.symbol] = SystemMode(max(prev, entry.mode, joined_global))
    overrides = tuple(
        SymbolModeOverride(symbol=sym, mode=mode)
        for sym, mode in sorted(sym_map.items())
        if mode > joined_global
    )
    return ModeDecision(
        global_mode=joined_global,
        symbol_modes=overrides,
        rules_version=eff_rules_ver,
    )


class LocalModeJoinEvaluator:
    """Evaluates local `HealthFact`s with `MODE_RULES_V1` and joins `max(PG, local)`."""

    def __init__(self, dsn: str | None = None, *, pg_pool: object | None = None) -> None:
        self._dsn = dsn
        self._pg_pool = pg_pool
        self._history = ModeEvalHistory()
        self._active_local_facts: dict[tuple[HealthFactKind, ScopeKind, str | None], HealthFact] = {}

    def bind_pg_pool(self, pg_pool: object | None) -> None:
        """Bind a shared bounded PG connection pool for `SYSTEM_MODE` reads."""
        self._pg_pool = pg_pool

    def record_local_fact(self, fact: HealthFact) -> None:
        """Register or refresh an active local health fact while preserving `first_observed_ns`."""
        key = (fact.kind, fact.scope.kind, fact.scope.symbol)
        existing = self._active_local_facts.get(key)
        if existing is not None:
            self._active_local_facts[key] = HealthFact(
                kind=fact.kind,
                scope=fact.scope,
                owner=fact.owner,
                detail=fact.detail,
                observed_session=fact.observed_session,
                first_observed_ns=min(existing.first_observed_ns, fact.first_observed_ns),
                last_observed_ns=max(existing.last_observed_ns, fact.last_observed_ns),
            )
            return
        self._active_local_facts[key] = fact

    def clear_local_fact(
        self,
        kind: HealthFactKind,
        scope: HealthScope,
    ) -> None:
        """Remove a cleared local fact from active evaluation."""
        self._active_local_facts.pop((kind, scope.kind, scope.symbol), None)

    def evaluate_joined(
        self,
        current_session: date,
        now_ns: int,
        *,
        pg_decision: ModeDecision | None = None,
    ) -> ModeDecision:
        """Evaluate local facts via `evaluate_mode` and return `max(PG, local)`."""
        out = evaluate_mode(
            tuple(self._active_local_facts.values()),
            MODE_RULES_V1,
            self._history,
            ModeEvalContext(current_session=current_session, now_ns=now_ns),
        )
        self._history = out.next_history
        effective_pg = pg_decision
        if effective_pg is None and self._dsn:
            try:
                effective_pg = load_pg_mode_decision(self._dsn, pg_pool=self._pg_pool)
            except Exception as exc:
                logger.warning("PG SYSTEM_MODE read failed; using NO_NEW_ENTRIES floor: %s", exc)
                effective_pg = ModeDecision(
                    global_mode=SystemMode.NO_NEW_ENTRIES,
                    symbol_modes=(),
                    rules_version=out.decision.rules_version,
                )
        return join_mode_decisions(effective_pg, out.decision)


def record_intraday_defense_fact(
    evaluator: LocalModeJoinEvaluator,
    dsn: str | None,
) -> None:
    """Record `INTRADAY_CATALYST_DEFENSE` locally and publish to `HealthFactStore`."""
    from zoneinfo import ZoneInfo

    now_ns = time.time_ns()
    session_date = datetime.now(ZoneInfo("America/New_York")).date()
    evaluator.record_local_fact(
        HealthFact(
            kind=HealthFactKind.INTRADAY_CATALYST_DEFENSE,
            scope=HealthScope(kind=ScopeKind.GLOBAL, symbol=None),
            owner=FactOwner.NAUTILUS_DEFENSE,
            detail=HealthDetailCode.INTRADAY_SEVERE_CATALYST,
            observed_session=session_date,
            first_observed_ns=now_ns,
            last_observed_ns=now_ns,
        )
    )
    if dsn:
        try:
            emit_intraday_catalyst_defense_fact(dsn, session_date, now_ns)
        except Exception as exc:
            logger.warning("Failed publishing INTRADAY_CATALYST_DEFENSE fact: %s", exc)
