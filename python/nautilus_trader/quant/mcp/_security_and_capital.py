"""MCP HTTP security authenticator, capital snapshot validation, and monotonic trial ledger."""

from __future__ import annotations

import hmac
import json
import logging
import math
import urllib.parse
import urllib.request
from contextlib import closing
from typing import Any
from typing import Dict
from typing import List
from typing import Mapping

import psycopg2
from market_data_service.contracts import get_gics_sector_map
from psycopg2.extras import RealDictCursor
from quant_kernel.contracts import PortfolioState
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.execution_seams import McpAuthDecision
from nautilus_trader.quant.contracts.execution_seams import McpServerSecurityConfig
from nautilus_trader.quant.contracts.execution_seams import TrialCountQuery
from nautilus_trader.quant.contracts.execution_seams import ValidatedPortfolioExposure
from nautilus_trader.quant.mcp.mcp_models import ControlPlaneSnapshotRequest
from nautilus_trader.quant.mcp.mcp_models import PortfolioExposureSnapshot
from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError
from nautilus_trader.quant.mcp.schemas import McpSecurityViolationError


logger = logging.getLogger(__name__)


class McpPayloadTooLargeError(McpSecurityViolationError):
    """Raised when an HTTP request Content-Length exceeds `max_body_bytes`."""


class McpBadContentLengthError(ValueError):
    """Raised when an HTTP request Content-Length header is malformed or negative."""


class McpRequestAuthenticator:
    """Enforces non-empty Bearer token, pre-read Content-Length cap, and constant-time auth."""

    def __init__(self, config: McpServerSecurityConfig) -> None:
        token = str(config.auth_token or "").strip()
        if not token:
            raise McpSecurityViolationError(
                "NautilusMcpServer requires non-empty NAUTILUS_MCP_AUTH_TOKEN (fail-closed)"
            )
        if int(config.max_body_bytes) <= 0:
            raise McpSecurityViolationError("max_body_bytes must be > 0")
        self._config = McpServerSecurityConfig(
            auth_token=token,
            max_body_bytes=int(config.max_body_bytes),
        )

    @property
    def max_body_bytes(self) -> int:
        return self._config.max_body_bytes

    def validate_content_length(self, raw_header: str | None) -> int:
        """Validate `Content-Length` strictly before calling `rfile.read()`."""
        if raw_header is None or not str(raw_header).strip():
            return 0
        try:
            length = int(str(raw_header).strip())
        except ValueError as exc:
            raise McpBadContentLengthError(f"Invalid Content-Length header: {raw_header!r}") from exc
        if length < 0:
            raise McpBadContentLengthError(f"Negative Content-Length header: {length}")
        if length > self._config.max_body_bytes:
            raise McpPayloadTooLargeError(
                f"Request body {length} bytes exceeds max_body_bytes={self._config.max_body_bytes}"
            )
        return length

    def authenticate_headers(
        self,
        *,
        authorization_header: str | None,
        mcp_token_header: str | None,
    ) -> McpAuthDecision:
        """Perform constant-time Bearer / X-MCP-Auth-Token header validation."""
        auth_hdr = str(authorization_header or "").strip()
        alt_hdr = str(mcp_token_header or "").strip()
        if not auth_hdr and not alt_hdr:
            return McpAuthDecision(
                authenticated=False,
                http_status=401,
                error_message="Unauthorized: missing MCP authentication token",
            )
        candidate = (
            auth_hdr[7:].strip()
            if auth_hdr.lower().startswith("bearer ")
            else (alt_hdr if alt_hdr else "")
        )
        expected_bytes = self._config.auth_token.encode("utf-8")
        if not candidate or not hmac.compare_digest(candidate.encode("utf-8"), expected_bytes):
            return McpAuthDecision(
                authenticated=False,
                http_status=403,
                error_message="Forbidden: invalid MCP authentication token",
            )
        return McpAuthDecision(authenticated=True, http_status=200)


def _require_non_negative_finite(value: Any, field_name: str) -> float:
    num = float(value)
    if not math.isfinite(num) or num < 0.0:
        raise McpPlanLockRejectedError(f"Authoritative capital snapshot has invalid {field_name}={value!r}")
    return num


class CapitalSnapshotValidator:
    """Fail-closed validator ensuring `snapshot.complete == True` and finite venue capital metrics."""

    def validate_and_extract(self, snapshot: PortfolioState) -> ValidatedPortfolioExposure:
        """Validate completeness and finite positive equity on `PortfolioState`."""
        if not isinstance(snapshot, PortfolioState):
            raise McpPlanLockRejectedError(f"Expected PortfolioState snapshot, got {type(snapshot).__name__}")
        if not bool(snapshot.complete):
            raise McpPlanLockRejectedError(
                "Authoritative capital snapshot is incomplete (`complete=False`, fail-closed)"
            )
        equity_usd = _require_non_negative_finite(snapshot.equity_usd, "equity_usd")
        if equity_usd <= 0.0:
            raise McpPlanLockRejectedError(f"Authoritative capital snapshot has equity_usd={equity_usd}")
        gross_usd = _require_non_negative_finite(snapshot.gross_exposure_usd, "gross_exposure_usd")
        cash_usd = _require_non_negative_finite(sum(float(v) for v in snapshot.venue_cash_usd.values()), "venue_cash_usd")
        open_buy_usd = _require_non_negative_finite(sum(float(v) for v in snapshot.venue_open_buy_usd.values()), "venue_open_buy_usd")
        return ValidatedPortfolioExposure(
            equity_usd=equity_usd,
            cash_usd=cash_usd,
            open_buy_usd=open_buy_usd,
            gross_exposure_usd=gross_usd,
            symbol_exposure_usd=dict(snapshot.symbol_exposure_usd),
            sector_exposure_usd=dict(snapshot.sector_exposure_usd),
        )


def _open_buy_order_notional(ord_row: Any, fx_rate: float) -> float:
    if not isinstance(ord_row, Mapping):
        return 0.0
    if str(ord_row.get("side") or "").strip().lower() not in ("buy", "long"):
        return 0.0
    rem = max(0.0, float(ord_row.get("qty") or 0.0) - float(ord_row.get("filled_qty") or 0.0))
    px = float(ord_row.get("limit_price") or ord_row.get("stop_price") or 0.0)
    return rem * px * fx_rate if (rem > 0.0 and px > 0.0) else 0.0


def _compute_venue_open_buy_usd(venue: Mapping[str, Any], fx_rate: float) -> float:
    return sum(_open_buy_order_notional(row, fx_rate) for row in (venue.get("open_orders") or ()))


def _accumulate_venue_symbol_exposures(venue: Mapping[str, Any], out: Dict[str, float]) -> None:
    fx_rate = float(venue.get("fx_rate_to_usd") or 1.0)
    for pos in venue.get("positions") or ():
        if not isinstance(pos, Mapping):
            continue
        sym = str(pos.get("symbol") or "").strip().upper()
        mv = abs(float(pos.get("market_value") or 0.0)) * fx_rate
        if sym and mv > 0.0:
            out[sym] = out.get(sym, 0.0) + mv


def _parse_venue_balances(venues: List[Mapping[str, Any]]) -> tuple[Dict[str, float], Dict[str, float], Dict[str, float]]:
    venue_eq: Dict[str, float] = {}
    venue_cash: Dict[str, float] = {}
    venue_open_buy: Dict[str, float] = {}
    for v in venues:
        broker = str(v.get("broker") or "alpaca").strip().lower() or "alpaca"
        fx = float(v.get("fx_rate_to_usd") or 1.0)
        venue_eq[broker] = float(v.get("equity") or 0.0) * fx
        venue_cash[broker] = max(0.0, float(v.get("cash") or 0.0) * fx)
        venue_open_buy[broker] = _compute_venue_open_buy_usd(v, fx)
    return venue_eq, venue_cash, venue_open_buy


def _fetch_control_plane_json(
    base_url: str,
    api_token: str,
    trading_date_iso: str,
    market: str,
    timeout_secs: float,
) -> Mapping[str, Any]:
    if not base_url:
        raise McpPlanLockRejectedError("CONTROL_PLANE_URL is required for authoritative capital snapshot")
    qs = urllib.parse.urlencode({"trading_date": trading_date_iso, "market": market})
    headers = {"Accept": "application/json"}
    if api_token:
        headers["Authorization"] = f"Bearer {api_token}"
    req = urllib.request.Request(f"{base_url}/api/v1/capital/snapshot?{qs}", headers=headers)
    with urllib.request.urlopen(req, timeout=timeout_secs) as resp:
        if getattr(resp, "status", 200) != 200:
            raise McpPlanLockRejectedError(f"Control-plane capital snapshot HTTP {resp.status}")
        return json.loads(resp.read().decode("utf-8"))


def normalize_control_plane_snapshot(payload: Mapping[str, object], dsn: str | None) -> PortfolioExposureSnapshot:
    """Normalize `/api/v1/capital/snapshot` JSON into `PortfolioExposureSnapshot`."""
    venues = [v for v in (payload.get("venues") or ()) if isinstance(v, Mapping)]
    totals = payload.get("totals") if isinstance(payload.get("totals"), Mapping) else {}
    venue_eq, venue_cash, venue_open_buy = _parse_venue_balances(venues)
    sym_exp: Dict[str, float] = {}
    for venue in venues:
        _accumulate_venue_symbol_exposures(venue, sym_exp)
    sec_map = get_gics_sector_map(list(sym_exp), dsn=dsn) if sym_exp else {}
    sec_exp: Dict[str, float] = {}
    for sym, mv in sym_exp.items():
        sec = sec_map.get(sym, "UNCLASSIFIED")
        sec_exp[sec] = sec_exp.get(sec, 0.0) + mv
    return PortfolioExposureSnapshot(
        complete=bool(payload.get("complete", False)),
        equity_usd=float(totals.get("equity_usd") or sum(venue_eq.values())),
        cash_usd=sum(venue_cash.values()),
        open_buy_usd=sum(venue_open_buy.values()),
        gross_exposure_usd=float(totals.get("gross_exposure_usd") or sum(sym_exp.values())),
        symbol_exposure_usd=sym_exp,
        sector_exposure_usd=sec_exp,
        venue_equity_usd=venue_eq,
        venue_cash_usd=venue_cash,
        venue_open_buy_usd=venue_open_buy,
    )


def fetch_and_parse_control_plane_snapshot(request: ControlPlaneSnapshotRequest) -> PortfolioExposureSnapshot:
    """Query `:8090/api/v1/capital/snapshot` and return normalized `PortfolioExposureSnapshot`."""
    payload = _fetch_control_plane_json(
        request.base_url,
        request.api_token,
        request.trading_date_iso,
        request.market,
        request.timeout_secs,
    )
    return normalize_control_plane_snapshot(payload, request.dsn)


class TrialCountLedger:
    """Concrete PG ledger resolving monotonic DSR trial floor from `alpha_trial_hwm_ledger` + registry tables."""

    def __init__(self, dsn: str) -> None:
        self._dsn = resolve_database_dsn(dsn)

    def _query_db_trial_floor(self, query: TrialCountQuery) -> int:
        with closing(psycopg2.connect(self._dsn)) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT to_regclass('public.alpha_trial_hwm_ledger') AS hwm_reg, "
                "to_regclass('public.factor_zoo_registry') AS zoo_reg, "
                "to_regclass('public.alpha_factors') AS af_reg, "
                "to_regclass('public.alpha_mining_runs') AS amr_reg"
            )
            reg = cur.fetchone() or {}
            hwm_trials = 0
            if reg.get("hwm_reg") is not None:
                cur.execute(
                    "SELECT COALESCE(MAX(cumulative_raw_trials), 0) AS total "
                    "FROM alpha_trial_hwm_ledger WHERE timeframe = %s AND UPPER(BTRIM(data_source)) = %s",
                    (str(query.timeframe), str(query.data_source).strip().upper()),
                )
                hwm_trials = int((cur.fetchone() or {}).get("total") or 0)
            zoo_trials = self._scalar_count(cur, reg.get("zoo_reg"), "SELECT COUNT(*) AS total FROM factor_zoo_registry")
            af_trials = self._scalar_count(cur, reg.get("af_reg"), "SELECT COALESCE(SUM(GREATEST(COALESCE(eval_count, 1), 1)), 0) AS total FROM alpha_factors")
            amr_trials = self._scalar_count(cur, reg.get("amr_reg"), "SELECT COALESCE(SUM(GREATEST(COALESCE(candidates_generated, 1), 1)), 0) AS total FROM alpha_mining_runs")
            return max(hwm_trials, zoo_trials, af_trials, amr_trials, zoo_trials + af_trials)

    @staticmethod
    def _scalar_count(cur: Any, reg_val: Any, sql: str) -> int:
        if reg_val is None:
            return 0
        cur.execute(sql)
        return int((cur.fetchone() or {}).get("total") or 0)

    def resolve_effective_trials(self, query: TrialCountQuery) -> int:
        """Compute monotonic DSR trial floor never deflated by `explicit_trials`."""
        db_trials = self._query_db_trial_floor(query)
        explicit_floor = int(query.explicit_trials) if query.explicit_trials is not None else 0
        return max(2, explicit_floor, int(query.session_trials) + db_trials, int(query.runner_base_trials))


__all__ = [
    "CapitalSnapshotValidator",
    "McpBadContentLengthError",
    "McpPayloadTooLargeError",
    "McpRequestAuthenticator",
    "TrialCountLedger",
    "fetch_and_parse_control_plane_snapshot",
]
