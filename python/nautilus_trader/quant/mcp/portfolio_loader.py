"""Authoritative fail-closed portfolio exposure loader and `:8090` control-plane adapter."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Callable
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass
from dataclasses import field
from datetime import date
from typing import Any

import psycopg2
from market_data_service.contracts import get_gics_sector_map
from psycopg2.extras import RealDictCursor
from quant_kernel.contracts import PortfolioState
from quant_kernel.contracts import SectorResolver
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.execution_seams import CapitalSnapshotQuery
from nautilus_trader.quant.mcp._security_and_capital import CapitalSnapshotValidator
from nautilus_trader.quant.mcp._security_and_capital import fetch_and_parse_control_plane_snapshot
from nautilus_trader.quant.mcp.mcp_models import ControlPlaneSnapshotRequest
from nautilus_trader.quant.mcp.mcp_models import McpServerConfig
from nautilus_trader.quant.mcp.mcp_models import PortfolioExposureQuery
from nautilus_trader.quant.mcp.mcp_models import PortfolioExposureSnapshot
from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError


logger = logging.getLogger(__name__)

_FLAT_STATUSES = frozenset({"CLOSED", "FLAT", "CANCELED", "CANCELLED", "EXPIRED"})
_OPEN_ORDER_STATUSES = frozenset({"SUBMITTED", "ACCEPTED", "PARTIALLY_FILLED", "NEW", "OPEN", "PENDING", "WORKING"})


def _first_present(row: Mapping[str, object], keys: tuple[str, ...]) -> object | None:
    for key in keys:
        if row.get(key) is not None:
            return row.get(key)
    return None


@dataclass
class _PgAccumState:
    symbol_exposure: dict[str, float] = field(default_factory=dict)
    explicit_sectors: dict[str, str] = field(default_factory=dict)
    unresolved_symbols: list[str] = field(default_factory=list)
    seen_pos_symbols: set[str] = field(default_factory=set)
    known_flat_symbols: set[str] = field(default_factory=set)
    equity_usd: float = 0.0
    cash_usd: float = 0.0
    has_eq: bool = False
    has_cash: bool = False
    open_buy_usd: float = 0.0


def _record_symbol_sector(sym: str, raw_sector: str, state: _PgAccumState) -> None:
    sec = raw_sector.strip().upper()
    if sec and sec not in ("UNCLASSIFIED", "UNKNOWN"):
        state.explicit_sectors[sym] = sec
    else:
        state.unresolved_symbols.append(sym)


class MarketDataSectorResolver(SectorResolver):
    """Fail-closed `SectorResolver` adapter delegating to `get_gics_sector_map`."""

    def __init__(self, dsn: str | None = None) -> None:
        self._dsn = dsn

    def resolve_sector(self, symbol: str) -> str:
        norm = str(symbol or "").strip().upper()
        return str(get_gics_sector_map([norm], dsn=self._dsn).get(norm, "UNCLASSIFIED")) if norm else "UNCLASSIFIED"


class HttpControlPlaneCapitalProvider:
    """Production capital snapshot client querying `:8090/api/v1/capital/snapshot`."""

    def __init__(
        self,
        base_url: str | None = None,
        api_token: str | None = None,
        dsn: str | None = None,
        timeout_secs: float = 5.0,
    ) -> None:
        raw_url = base_url if base_url is not None else os.environ.get("CONTROL_PLANE_URL", "")
        raw_tok = api_token if api_token is not None else os.environ.get("CONTROL_PLANE_API_TOKEN", "")
        self._base_url = str(raw_url or "").strip().rstrip("/")
        self._api_token = str(raw_tok or "").strip()
        self._dsn = resolve_database_dsn(dsn) if dsn is not None else None
        self._timeout_secs = max(0.5, float(timeout_secs))

    def fetch_authoritative_snapshot(self, query: CapitalSnapshotQuery) -> PortfolioState:
        """Query `:8090/api/v1/capital/snapshot` and return `PortfolioState` fail-closed."""
        snap = fetch_and_parse_control_plane_snapshot(
            ControlPlaneSnapshotRequest(
                base_url=self._base_url,
                api_token=self._api_token,
                trading_date_iso=query.trading_date.isoformat(),
                market=query.market,
                dsn=self._dsn,
                timeout_secs=self._timeout_secs,
            )
        )
        return snap.to_portfolio_state()


class PortfolioExposureLoader:
    """Authoritative fail-closed portfolio exposure loader (zero `positions` table, zero `dsn=None` fabrication)."""

    def __init__(
        self,
        config: McpServerConfig,
        *,
        capital_provider: HttpControlPlaneCapitalProvider | Callable[..., object] | None = None,
    ) -> None:
        self._dsn = resolve_database_dsn(config.dsn) if config.dsn is not None else None
        self._venue_name = str(config.venue_name or "ALPACA").strip().upper()
        self._environment = str(config.environment).strip().upper() if config.environment and str(config.environment).strip() else None
        self._capital_basis_usd = config.capital_basis_usd
        self._capital_provider = capital_provider
        self._validator = CapitalSnapshotValidator()

    def load_exposure(self, query: PortfolioExposureQuery) -> PortfolioExposureSnapshot:
        """Resolve authoritative exposure: injected provider -> `:8090` HTTP -> PostgreSQL -> Fail-Closed."""
        preloaded = self._load_provider_or_remote(query)
        if preloaded is not None:
            return preloaded
        if not self._dsn:
            raise McpPlanLockRejectedError(
                "Authoritative portfolio exposure source required: configure portfolio_state_provider, CONTROL_PLANE_URL, or PostgreSQL dsn (fail-closed)"
            )
        return self._load_from_postgres(query)

    def _call_provider(self, query: PortfolioExposureQuery) -> object:
        assert self._capital_provider is not None
        if isinstance(self._capital_provider, HttpControlPlaneCapitalProvider):
            return self._capital_provider.fetch_authoritative_snapshot(
                CapitalSnapshotQuery(trading_date=query.trading_date or date.today(), market=query.market)
            )
        try:
            return self._capital_provider(trading_date=query.trading_date, market=query.market)
        except TypeError:
            return self._capital_provider()

    def _load_provider_or_remote(self, query: PortfolioExposureQuery) -> PortfolioExposureSnapshot | None:
        if self._capital_provider is not None:
            provided = self._call_provider(query)
            if isinstance(provided, PortfolioState):
                return self._from_portfolio_state(provided)
            if isinstance(provided, Mapping):
                return self._from_mapping(provided)
        if os.environ.get("CONTROL_PLANE_URL", "").strip():
            snap = HttpControlPlaneCapitalProvider(dsn=self._dsn).fetch_authoritative_snapshot(
                CapitalSnapshotQuery(trading_date=query.trading_date or date.today(), market=query.market)
            )
            return self._from_portfolio_state(snap)
        return None

    def _from_portfolio_state(self, snapshot: PortfolioState) -> PortfolioExposureSnapshot:
        v = self._validator.validate_and_extract(snapshot)
        return PortfolioExposureSnapshot(
            complete=True,
            equity_usd=v.equity_usd,
            cash_usd=v.cash_usd,
            open_buy_usd=v.open_buy_usd,
            gross_exposure_usd=v.gross_exposure_usd,
            symbol_exposure_usd=dict(v.symbol_exposure_usd),
            sector_exposure_usd=dict(v.sector_exposure_usd),
            venue_equity_usd=dict(snapshot.venue_equity_usd),
            venue_cash_usd=dict(snapshot.venue_cash_usd),
            venue_open_buy_usd=dict(snapshot.venue_open_buy_usd),
        )

    def _from_mapping(self, provided: Mapping[str, object]) -> PortfolioExposureSnapshot:
        eq = float(provided.get("equity_usd") or 0.0)
        gross = float(provided.get("gross_exposure_usd") or 0.0)
        cash = float(provided["cash_usd"]) if provided.get("cash_usd") is not None else max(0.0, eq - gross)
        snap = PortfolioState(
            complete=bool(provided.get("complete", False)),
            equity_usd=eq,
            venue_equity_usd={"alpaca": eq},
            venue_cash_usd={"alpaca": max(0.0, cash)},
            venue_open_buy_usd={"alpaca": float(provided.get("open_buy_usd") or 0.0)},
            gross_exposure_usd=gross,
            symbol_exposure_usd=dict(provided.get("symbol_exposure_usd") or {}),  # type: ignore[arg-type]
            sector_exposure_usd=dict(provided.get("sector_exposure_usd") or {}),  # type: ignore[arg-type]
            committed_usd_by_symbol={},
            committed_usd_by_sector={},
            committed_usd_by_venue={},
            new_risk_used_today_usd=0.0,
        )
        return self._from_portfolio_state(snap)

    def _load_from_postgres(self, query: PortfolioExposureQuery) -> PortfolioExposureSnapshot:
        try:
            assert self._dsn is not None
            broker_filter = self._venue_name.lower()
            has_basis = self._capital_basis_usd is not None and self._capital_basis_usd > 0
            basis = float(self._capital_basis_usd) if has_basis else 0.0
            state = _PgAccumState(equity_usd=basis, cash_usd=basis, has_eq=has_basis)
            with closing(psycopg2.connect(self._dsn)) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
                reg = self._query_regclasses(cur)
                self._load_account_balances(cur, reg, broker_filter, state)
                self._load_trading_positions(cur, reg, broker_filter, state)
                self._load_plan_item_fills(cur, reg, broker_filter, query, state)
                state.open_buy_usd = self._load_open_buy_orders(cur, reg, broker_filter)
            sector_exposure = self._resolve_sectors(state)
            return self._finalize_pg_snapshot(state, sector_exposure)
        except Exception as exc:
            logger.error("Failed to load current portfolio exposure from PostgreSQL (trading_date=%s, market=%s): %s", query.trading_date, query.market, exc, exc_info=True)
            raise

    @staticmethod
    def _query_regclasses(cur: Any) -> dict[str, object]:
        cur.execute(
            "SELECT to_regclass('public.trading_positions') AS tp_reg, "
            "to_regclass('public.orders') AS ord_reg, "
            "to_regclass('public.trading_accounts') AS acct_reg, "
            "to_regclass('public.trading_plan_items') AS tpi_reg, "
            "to_regclass('public.trading_plans') AS tpl_reg"
        )
        return dict(cur.fetchone() or {})

    def _load_account_balances(self, cur: Any, reg: Mapping[str, object], broker_filter: str, state: _PgAccumState) -> None:
        if reg.get("acct_reg") is None:
            return
        params: list[object] = [broker_filter]
        env_clause = ""
        if self._environment is not None:
            env_clause = " AND UPPER(environment) = %s"
            params.append(self._environment)
        cur.execute(f"SELECT * FROM trading_accounts WHERE LOWER(broker) = %s{env_clause} ORDER BY updated_at DESC NULLS LAST LIMIT 1", tuple(params))
        acct_row = cur.fetchone()
        if acct_row:
            self._apply_account_row(acct_row, state)

    @staticmethod
    def _apply_account_row(acct_row: Mapping[str, object], state: _PgAccumState) -> None:
        eq_val = _first_present(acct_row, ("equity", "equity_usd"))
        cash_val = _first_present(acct_row, ("cash_balance", "cash", "cash_usd"))
        if eq_val is not None and float(eq_val) > 0.0:
            state.equity_usd, state.has_eq = float(eq_val), True
        if cash_val is not None:
            state.cash_usd, state.has_cash = max(0.0, float(cash_val)), True
        elif state.has_eq:
            state.cash_usd = state.equity_usd

    def _load_trading_positions(self, cur: Any, reg: Mapping[str, object], broker_filter: str, state: _PgAccumState) -> None:
        if reg.get("tp_reg") is None:
            return
        params: list[object] = [broker_filter]
        env_clause = ""
        if self._environment is not None:
            env_clause = " AND UPPER(environment) = %s"
            params.append(self._environment)
        cur.execute(f"SELECT * FROM trading_positions WHERE LOWER(broker) = %s{env_clause}", tuple(params))
        for row in cur.fetchall() or ():
            self._process_position_row(row, broker_filter, state)
        state.known_flat_symbols -= state.seen_pos_symbols

    def _process_position_row(self, row: Mapping[str, object], broker_filter: str, state: _PgAccumState) -> None:
        if not self._row_matches_scope(row, broker_filter):
            return
        sym = str(row.get("symbol") or "").strip().upper()
        if not sym or sym in state.seen_pos_symbols:
            return
        if str(row.get("status") or "OPEN").strip().upper() in _FLAT_STATUSES:
            state.known_flat_symbols.add(sym)
            return
        mv_f = self._compute_position_mv(row)
        if mv_f <= 0.0:
            state.known_flat_symbols.add(sym)
            return
        state.seen_pos_symbols.add(sym)
        state.symbol_exposure[sym] = state.symbol_exposure.get(sym, 0.0) + mv_f
        _record_symbol_sector(sym, str(_first_present(row, ("sector", "gics_sector")) or ""), state)

    def _row_matches_scope(self, row: Mapping[str, object], broker_filter: str) -> bool:
        row_broker = str(row.get("broker") or "").strip().lower()
        if row_broker and row_broker != broker_filter:
            return False
        row_env = str(row.get("environment") or "").strip().upper()
        return not (self._environment is not None and row_env and row_env != self._environment)

    @staticmethod
    def _compute_position_mv(row: Mapping[str, object]) -> float:
        qty_raw = _first_present(row, ("qty", "quantity"))
        mv_raw = _first_present(row, ("market_value_usd", "market_value", "notional_usd"))
        px_raw = _first_present(row, ("current_price", "avg_entry_price", "entry_price", "cost_basis"))
        qty_f = float(qty_raw or 0.0)
        if mv_raw is not None and abs(float(mv_raw)) > 0.0:
            return 0.0 if (qty_raw is not None and abs(qty_f) <= 1e-9) else abs(float(mv_raw))
        if abs(qty_f) <= 1e-9:
            return 0.0
        px_f = max(0.0, float(px_raw or 0.0))
        return abs(qty_f) * px_f if px_f > 0.0 else abs(qty_f)

    def _load_plan_item_fills(self, cur: Any, reg: Mapping[str, object], broker_filter: str, query: PortfolioExposureQuery, state: _PgAccumState) -> None:
        if reg.get("tpi_reg") is None or reg.get("tpl_reg") is None:
            return
        mkt_norm = str(query.market or "US_EQUITY").strip()
        sql = (
            "SELECT i.* FROM trading_plan_items i JOIN trading_plans p ON p.plan_id = i.plan_id "
            "WHERE COALESCE(i.filled_qty, 0) > 0 AND UPPER(COALESCE(p.status, '')) = 'LOCKED' "
            "AND (p.market = %s OR (%s IN ('US', 'US_EQUITY') AND p.market IN ('US', 'US_EQUITY'))) "
            "AND LOWER(COALESCE(i.broker, %s)) = %s "
            "AND UPPER(COALESCE(i.status, '')) NOT IN ('CLOSED', 'EXPIRED', 'CANCELED', 'CANCELLED', 'SUPERSEDED')"
        )
        params: list[object] = [mkt_norm, mkt_norm, broker_filter, broker_filter]
        if query.trading_date is not None:
            sql += " AND p.trading_date = %s::date"
            params.append(query.trading_date)
        cur.execute(sql, tuple(params))
        for item_row in cur.fetchall() or ():
            self._accumulate_plan_item_fill(item_row, state)

    @staticmethod
    def _plan_item_mv(item_row: Mapping[str, object]) -> float:
        f_qty = abs(float(item_row.get("filled_qty") or 0.0))
        if f_qty <= 1e-9:
            return 0.0
        t_qty, t_notional = float(item_row.get("target_qty") or 0.0), float(item_row.get("target_notional_usd") or 0.0)
        ref_px = (t_notional / t_qty) if t_qty > 0.0 else 0.0
        return f_qty * ref_px if ref_px > 0.0 else float(item_row.get("reserved_notional_usd") or 0.0)

    @staticmethod
    def _accumulate_plan_item_fill(item_row: Mapping[str, object], state: _PgAccumState) -> None:
        sym = str(item_row.get("symbol") or "").strip().upper()
        if not sym or sym in state.seen_pos_symbols or sym in state.known_flat_symbols:
            return
        mv_f = PortfolioExposureLoader._plan_item_mv(item_row)
        if mv_f <= 0.0:
            return
        state.seen_pos_symbols.add(sym)
        state.symbol_exposure[sym] = state.symbol_exposure.get(sym, 0.0) + mv_f
        _record_symbol_sector(sym, PortfolioExposureLoader._extract_trace_sector(item_row.get("sizing_trace")), state)

    @staticmethod
    def _extract_trace_sector(trace_obj: object) -> str:
        if isinstance(trace_obj, str):
            try:
                trace_obj = json.loads(trace_obj)
            except Exception:
                return ""
        return str(trace_obj.get("sector") or "").strip().upper() if isinstance(trace_obj, Mapping) else ""

    def _load_open_buy_orders(self, cur: Any, reg: Mapping[str, object], broker_filter: str) -> float:
        if reg.get("ord_reg") is None:
            return 0.0
        params: list[object] = [broker_filter, broker_filter]
        env_clause = ""
        if self._environment is not None:
            env_clause = " AND UPPER(COALESCE(environment, %s)) = %s"
            params.extend([self._environment, self._environment])
        cur.execute(
            f"SELECT * FROM orders WHERE UPPER(COALESCE(status, '')) IN ('SUBMITTED', 'ACCEPTED', 'PARTIALLY_FILLED', 'NEW', 'OPEN', 'PENDING', 'WORKING') AND LOWER(COALESCE(broker, %s)) = %s{env_clause}",
            tuple(params),
        )
        return sum(self._open_order_notional(row) for row in (cur.fetchall() or ()))

    @staticmethod
    def _is_eligible_open_buy(ord_row: Mapping[str, object]) -> bool:
        status = str(ord_row.get("status") or "").strip().upper()
        if status not in _OPEN_ORDER_STATUSES:
            return False
        if ord_row.get("is_reduce_only") or ord_row.get("reduce_only"):
            return False
        return str(_first_present(ord_row, ("side", "action")) or "").strip().upper() in ("BUY", "LONG")

    @staticmethod
    def _open_order_notional(ord_row: Mapping[str, object]) -> float:
        if not PortfolioExposureLoader._is_eligible_open_buy(ord_row):
            return 0.0
        qty_val = _first_present(ord_row, ("qty", "quantity"))
        rem_qty = max(0.0, float(qty_val or 0.0) - float(ord_row.get("filled_qty") or 0.0))
        o_px = float(_first_present(ord_row, ("limit_price", "price", "avg_fill_price")) or 0.0)
        return rem_qty * o_px if (rem_qty > 0.0 and o_px > 0.0) else float(ord_row.get("notional_usd") or 0.0)

    def _resolve_sectors(self, state: _PgAccumState) -> dict[str, float]:
        resolved_map = get_gics_sector_map(state.unresolved_symbols, dsn=self._dsn) if state.unresolved_symbols else {}
        sector_exposure: dict[str, float] = {}
        for sym, sym_mv in state.symbol_exposure.items():
            sec = state.explicit_sectors.get(sym) or resolved_map.get(sym, "UNCLASSIFIED")
            sector_exposure[sec] = sector_exposure.get(sec, 0.0) + sym_mv
        return sector_exposure

    def _finalize_pg_snapshot(self, state: _PgAccumState, sector_exposure: Mapping[str, float]) -> PortfolioExposureSnapshot:
        gross_usd = sum(state.symbol_exposure.values())
        if not state.has_eq or state.equity_usd <= 0.0:
            raise McpPlanLockRejectedError("Authoritative trading_accounts equity missing or <= 0 (fail-closed)")
        cash_usd = state.cash_usd
        if not state.has_cash:
            cash_usd = max(0.0, state.equity_usd - gross_usd)
        elif gross_usd > 0.0 and (cash_usd + gross_usd) > (state.equity_usd + 1.0):
            cash_usd = max(0.0, min(cash_usd, state.equity_usd - gross_usd))
        snap = PortfolioState(
            complete=True, equity_usd=state.equity_usd, venue_equity_usd={"alpaca": state.equity_usd},
            venue_cash_usd={"alpaca": cash_usd}, venue_open_buy_usd={"alpaca": state.open_buy_usd},
            gross_exposure_usd=gross_usd, symbol_exposure_usd=dict(state.symbol_exposure),
            sector_exposure_usd=dict(sector_exposure), committed_usd_by_symbol={},
            committed_usd_by_sector={}, committed_usd_by_venue={}, new_risk_used_today_usd=0.0,
        )
        return self._from_portfolio_state(snap)
