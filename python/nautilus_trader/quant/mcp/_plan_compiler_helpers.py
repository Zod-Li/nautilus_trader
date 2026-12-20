"""Trace, sip-feeder sync, and alert helpers extracted from `plan_compiler`."""

from __future__ import annotations

import json
import logging
import math
import uuid
from collections.abc import Mapping
from collections.abc import Sequence
from contextlib import closing
from decimal import Decimal
from typing import Protocol
from uuid import UUID

import psycopg2
from quant_kernel.contracts import SizingDecision

from nautilus_trader.quant.backtest.requests import StressFalsificationReport
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.mcp.mcp_models import PortfolioExposureSnapshot
from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError
from nautilus_trader.quant.nodes.live_node import SipFeederSubscriptionClient


logger = logging.getLogger(__name__)


class TraceContextView(Protocol):
    """Minimal read-only structural view of validated item context."""

    @property
    def sym(self) -> str: ...
    @property
    def sector(self) -> str: ...
    @property
    def conviction(self) -> float: ...
    @property
    def eff_m_regime(self) -> float: ...
    @property
    def entry_ref(self) -> float: ...
    @property
    def expected_token(self) -> str: ...
    @property
    def falsification_report(self) -> StressFalsificationReport: ...
    @property
    def req_env(self) -> PlanRiskEnvelope: ...


def audit_sizing_trace(decision: SizingDecision) -> dict[str, object]:
    """Extract audit trace dict from L0 `SizingDecision`."""
    return dict(decision.trace.to_audit_dict()) if decision.trace is not None else {}


def attach_co_match_trace(trace: dict[str, object], matched_co: Mapping[str, object] | None, co_dec_status: str) -> None:
    """Attach carry-over position metadata to sizing trace."""
    if matched_co is None:
        return
    trace["carry_over_status"] = str(matched_co.get("lifecycle_state") or (co_dec_status or "RENEWED_ACTIVE"))
    for dst, src in (("carry_over_position_qty", "qty"), ("carry_over_avg_entry_price", "avg_entry_price")):
        if matched_co.get(src) is not None:
            trace[dst] = str(matched_co.get(src))


def collect_subscription_symbols(
    locked_symbols: Sequence[str],
    exposure: PortfolioExposureSnapshot,
    co_list: Sequence[Mapping[str, object]],
) -> list[str]:
    """Collect active plan, carry-over, and exposed symbols for sip-feeder subscription."""
    syms = list(locked_symbols)
    syms.extend(str(d.get("symbol", "")).strip().upper() for d in co_list if str(d.get("symbol", "")).strip())
    syms.extend(sym for sym, mv in exposure.symbol_exposure_usd.items() if float(mv or 0.0) > 0.0)
    return syms


def emit_critical_alert(
    dsn: str | None,
    event_type: str,
    title: str,
    body: str,
    payload: Mapping[str, object],
) -> None:
    """Insert a CRITICAL alert into `alert_outbox` when PG is configured."""
    if not dsn:
        return
    try:
        with closing(psycopg2.connect(dsn)) as conn, conn, conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.alert_outbox')")
            row = cur.fetchone()
            if row and row[0] is not None:
                cur.execute(
                    "INSERT INTO alert_outbox (event_type, severity, source, title, body, payload, dedup_key, status) "
                    "VALUES (%s, 'CRITICAL', 'nautilus:mcp', %s, %s, %s::jsonb, %s, 'PENDING') "
                    "ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL AND status IN ('PENDING', 'FAILED') DO NOTHING",
                    (event_type, title, body, json.dumps(dict(payload)), f"{event_type}:{uuid.uuid4().hex[:12]}"),
                )
    except Exception as exc:
        logger.error("Failed inserting CRITICAL alert %s: %s", event_type, exc)


def _extract_sip_payload(res: object) -> Mapping[str, object] | None:
    if isinstance(res, Mapping):
        return res
    to_dict = res.to_dict if hasattr(res, "to_dict") else None
    if callable(to_dict):
        raw = to_dict()
        if isinstance(raw, Mapping):
            return raw
    return None


def _decode_sip_sync_response(res: object) -> dict[str, object]:
    payload = _extract_sip_payload(res)
    if payload is not None:
        if str(payload.get("status", "")).upper() == "ERROR":
            raise RuntimeError(str(payload.get("error") or "sip-feeder sync error"))
        return dict(payload)
    status_val = res.status if hasattr(res, "status") else ""
    if str(status_val).upper() == "ERROR":
        err_msg = res.error if hasattr(res, "error") else None
        raise RuntimeError(str(err_msg or "sip-feeder sync error"))
    return {}


def sync_plan_sip_feeder_or_abort(
    client: SipFeederSubscriptionClient,
    dsn: str | None,
    plan_uuid: UUID,
    active_sub_symbols: Sequence[str],
) -> dict[str, object]:
    """Sync sip-feeder subscriptions or emit CRITICAL alert and abort plan lock."""
    try:
        return _decode_sip_sync_response(
            client.sync_plan_subscriptions(active_symbols=list(active_sub_symbols))
        )
    except Exception as exc:
        logger.critical("Aborted plan lock for %s: sip-feeder sync failed: %s", plan_uuid, exc)
        emit_critical_alert(
            dsn,
            "SIP_FEEDER_PLAN_SYNC_FAILED",
            "Aborted plan lock: sip-feeder subscription sync failed",
            str(exc),
            {"plan_id": str(plan_uuid), "symbols": list(active_sub_symbols), "error": str(exc)},
        )
        raise McpPlanLockRejectedError(f"sip-feeder subscription sync failed (plan lock aborted): {exc}") from exc


def compute_trace_atr(
    ctx: TraceContextView,
    effective_stop_px: Decimal,
    atr_stop_multiplier: float,
) -> float | None:
    """Resolve ATR value recorded in sizing trace metadata."""
    if ctx.req_env.daily_atr_14 is not None:
        return float(ctx.req_env.daily_atr_14)
    stop_f = float(effective_stop_px)
    if ctx.entry_ref <= 0.0 or stop_f <= 0.0 or abs(ctx.entry_ref - stop_f) <= 0.0:
        return None
    atr = abs(ctx.entry_ref - stop_f) / max(1.0, float(atr_stop_multiplier))
    return atr if atr > 0.0 and math.isfinite(atr) else None
