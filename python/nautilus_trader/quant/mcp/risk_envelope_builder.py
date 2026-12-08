"""Strategy configuration and Rule 612 risk envelope builder."""

from __future__ import annotations

from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from quant_kernel.contracts import ConfigCenterPort
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import rolling_atr

from nautilus_trader.model import Bar
from nautilus_trader.quant.contracts.models import ArchetypeStrategyConfig
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import MarketableLimitCollar
from nautilus_trader.quant.contracts.models import PlanRiskEnvelope
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.contracts.models import compute_intraday_entry_valid_until
from nautilus_trader.quant.contracts.models import default_limit_collar_atr_for_archetype
from nautilus_trader.quant.contracts.models import quantize_price_rule_612
from nautilus_trader.quant.contracts.models import rule_612_tick_size
from nautilus_trader.quant.mcp.schemas import McpPlanLockRejectedError
from nautilus_trader.quant.nodes._config_center_wiring import resolve_mcp_active_config
from nautilus_trader.quant.strategies.registry import get_archetype_descriptor


_NY_TZ = ZoneInfo("America/New_York")


@dataclass(frozen=True, slots=True)
class EnvelopeBuildRequest:
    """Strongly typed input for `RiskEnvelopeBuilder.build_risk_envelope`."""

    symbol: str
    raw_envelope: Mapping[str, object] | None
    bars: Sequence[Bar] | None = None
    trading_date: date | None = None
    bar_timeframe: str = "15m"
    archetype_id: StrategyArchetypeId | str | None = None
    atr_stop_multiplier: float | None = None
    daily_atr_14: Decimal | None = None
    execution_spec: ExecutionSpec | None = None


@dataclass(frozen=True, slots=True)
class _EnvelopeContext:
    default_collar_pct: Decimal
    default_collar_atr: Decimal
    risk_per_trade_frac: Decimal
    max_single_name_frac: Decimal
    default_valid_until: datetime
    emp_last_px: float
    stop_atr: float
    eff_daily_atr_14: Decimal | None
    eff_exec_spec: ExecutionSpec
    min_atr_mult: float
    eff_atr_mult: float


def _resolve_default_valid_until(
    trading_date: date | None,
    bars: Sequence[Bar] | None,
    bar_timeframe: str,
    ttl_bars: int,
) -> datetime:
    if trading_date is not None:
        return compute_intraday_entry_valid_until(trading_date=trading_date, bar_timeframe=bar_timeframe, entry_ttl_bars=ttl_bars)
    if bars:
        max_ts_ns = max(int(b.ts_init) for b in bars)
        last_bar_dt = datetime.fromtimestamp(max_ts_ns / 1_000_000_000.0, tz=UTC)
        inferred_date = last_bar_dt.astimezone(_NY_TZ).date()
        return max(
            last_bar_dt,
            compute_intraday_entry_valid_until(trading_date=inferred_date, bar_timeframe=bar_timeframe, entry_ttl_bars=ttl_bars, anchor_ts_utc=last_bar_dt),
        )
    inferred_date = datetime.now(UTC).astimezone(_NY_TZ).date()
    return compute_intraday_entry_valid_until(trading_date=inferred_date, bar_timeframe=bar_timeframe, entry_ttl_bars=ttl_bars)


def _extract_empirical_price_atr(symbol: str, bars: Sequence[Bar] | None) -> tuple[float, float]:
    closes, highs, lows = [], [], []
    if bars:
        for b in bars:
            if str(b.bar_type.instrument_id).startswith(symbol):
                closes.append(float(b.close))
                highs.append(float(b.high))
                lows.append(float(b.low))
    emp_last_px = closes[-1] if closes else 0.0
    emp_atr = rolling_atr(highs, lows, closes, min(14, len(closes))) if len(closes) >= 2 else 0.0
    return emp_last_px, emp_atr


def _resolve_eff_daily_atr(daily_atr_14: Decimal | None, raw_envelope: Mapping[str, object] | None) -> Decimal | None:
    if daily_atr_14 is not None:
        return daily_atr_14
    if isinstance(raw_envelope, Mapping) and raw_envelope.get("daily_atr_14") is not None:
        raw_d = str(raw_envelope["daily_atr_14"]).strip()
        if raw_d and (cand := Decimal(raw_d)) > Decimal(0):
            return cand
    return None


def _resolve_atr_mult_bounds(archetype_id: StrategyArchetypeId | str | None, atr_stop_multiplier: float | None) -> tuple[float, float]:
    arch_desc = get_archetype_descriptor(archetype_id or StrategyArchetypeId.TREND_MOMENTUM)
    atr_bounds = dict(arch_desc.parameter_bounds.get("atr_stop_multiplier") or {})
    min_atr_mult = float(atr_bounds.get("min_inclusive", atr_bounds.get("min", "0.5")))
    default_atr_mult = float(atr_bounds.get("default", min_atr_mult))
    eff_atr_mult = max(float(atr_stop_multiplier if atr_stop_multiplier is not None else default_atr_mult), min_atr_mult)
    return eff_atr_mult, min_atr_mult


def _quantize_stop(ref_px: float, stop_dist: float, side: PlanSide) -> Decimal:
    tick_floor = float(rule_612_tick_size(Decimal(f"{ref_px:.4f}")))
    raw_stop = max(tick_floor, ref_px - stop_dist if side == PlanSide.LONG else ref_px + stop_dist)
    return quantize_price_rule_612(Decimal(f"{raw_stop:.6f}"), side=side)


def _resolve_raw_collar(raw_envelope: Mapping[str, object], default_pct: Decimal, default_atr: Decimal) -> MarketableLimitCollar:
    collar_raw = raw_envelope.get("collar")
    if collar_raw is None:
        pct = raw_envelope.get("limit_collar_pct", raw_envelope.get("max_slippage_bps", default_pct))
        atr = raw_envelope.get("limit_collar_atr", raw_envelope.get("max_atr_fraction", default_atr))
        return MarketableLimitCollar(limit_collar_pct=Decimal(str(pct)), limit_collar_atr=Decimal(str(atr)))
    if isinstance(collar_raw, MarketableLimitCollar):
        return collar_raw
    return MarketableLimitCollar.from_dict(collar_raw)  # type: ignore[arg-type]


def _resolve_valid_until(raw_envelope: Mapping[str, object], default_valid_until: datetime) -> datetime:
    vu_raw = raw_envelope.get("valid_until")
    if isinstance(vu_raw, datetime):
        return vu_raw if vu_raw.tzinfo else vu_raw.replace(tzinfo=UTC)
    if isinstance(vu_raw, str) and vu_raw.strip():
        parsed = datetime.fromisoformat(vu_raw.strip())
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return default_valid_until


def _resolve_ref_price_for_widening(raw_envelope: Mapping[str, object], target_qty: Decimal, target_notional: Decimal) -> float:
    for ref_k in ("reference_price", "entry_price"):
        if raw_envelope.get(ref_k) is not None:
            return float(raw_envelope[ref_k])
    if target_qty > Decimal(0) and target_notional > Decimal(0):
        return float(target_notional / target_qty)
    return 0.0


class RiskEnvelopeBuilder:
    """Strategy config and Rule 612 risk envelope builder."""

    def __init__(
        self,
        config_port: ConfigCenterPort | None,
        port_ownership: str,
        fallback_config: SystemConfig,
        capital_basis_usd: Decimal | None = None,
        *,
        venue_name: str = "ALPACA",
    ) -> None:
        self._config_port = config_port
        self._port_ownership = port_ownership
        self._fallback_config = fallback_config
        self._capital_basis_usd = capital_basis_usd
        self._venue_name = str(venue_name or "ALPACA").strip().upper()

    def bind_config_port(self, config_port: ConfigCenterPort, port_ownership: str = "bound") -> None:
        """Update bound `ConfigCenterPort` after construction."""
        self._config_port = config_port
        self._port_ownership = port_ownership

    def build_strategy_config(self, symbol: str, archetype_id: str, params: Mapping[str, object]) -> ArchetypeStrategyConfig:
        """Build a validated `ArchetypeStrategyConfig` from archetype defaults and tool params."""
        arch_enum = StrategyArchetypeId(str(archetype_id).strip())
        bounds = get_archetype_descriptor(arch_enum).parameter_bounds
        inst_id = str(params.get("instrument_id") or f"{symbol}.{self._venue_name}").strip()
        return ArchetypeStrategyConfig(
            archetype_id=arch_enum,
            instrument_id=inst_id,
            bar_timeframe=str(params.get("bar_timeframe", bounds["bar_timeframe"]["default"])),
            lookback_window=int(params.get("lookback_window", bounds["lookback_window"]["default"])),  # type: ignore[arg-type]
            fast_window=int(params.get("fast_window", bounds["fast_window"]["default"])),  # type: ignore[arg-type]
            slow_window=int(params.get("slow_window", bounds["slow_window"]["default"])),  # type: ignore[arg-type]
            entry_quantile_threshold=Decimal(str(params.get("entry_quantile_threshold", bounds["entry_quantile_threshold"]["default"]))),
            exit_quantile_threshold=Decimal(str(params.get("exit_quantile_threshold", bounds["exit_quantile_threshold"]["default"]))),
            atr_stop_multiplier=Decimal(str(params.get("atr_stop_multiplier", bounds["atr_stop_multiplier"]["default"]))),
        )

    def resolve_execution_spec(
        self,
        *,
        execution_spec: Mapping[str, object] | None = None,
        params: Mapping[str, object] | None = None,
        raw_envelope: Mapping[str, object] | None = None,
        bar_timeframe: str = "15m",
    ) -> ExecutionSpec:
        """Resolve `ExecutionSpec` by precedence: explicit arg -> raw_envelope -> params."""
        raw: Mapping[str, object] | None = None
        for candidate in (
            execution_spec,
            raw_envelope.get("execution_spec") if isinstance(raw_envelope, Mapping) else None,
            params.get("execution_spec") if isinstance(params, Mapping) else None,
        ):
            if isinstance(candidate, ExecutionSpec):
                return candidate
            if isinstance(candidate, Mapping) and candidate:
                raw = candidate  # type: ignore[assignment]
                break
        return ExecutionSpec.from_dict(raw, default_bar_timeframe=bar_timeframe)

    def build_risk_envelope(self, request: EnvelopeBuildRequest) -> PlanRiskEnvelope:
        """Build or normalize `PlanRiskEnvelope` with Rule 612 quantization and daily ATR widening."""
        ctx = self._build_context(request)
        if request.raw_envelope is not None:
            return self._build_from_raw_envelope(request, ctx)
        return self._derive_empirical_envelope(request.symbol, ctx)

    def _build_context(self, request: EnvelopeBuildRequest) -> _EnvelopeContext:
        active_cfg = resolve_mcp_active_config(self._config_port, self._port_ownership, self._fallback_config)
        risk_cfg, exec_cfg = active_cfg.risk, active_cfg.execution
        default_collar_atr = default_limit_collar_atr_for_archetype(request.archetype_id) if request.archetype_id is not None else Decimal(str(exec_cfg.limit_collar_atr))
        default_valid_until = _resolve_default_valid_until(request.trading_date, request.bars, request.bar_timeframe, max(1, int(exec_cfg.entry_ttl_bars)))
        emp_last_px, emp_atr = _extract_empirical_price_atr(request.symbol, request.bars)
        eff_daily_atr = _resolve_eff_daily_atr(request.daily_atr_14, request.raw_envelope)
        eff_exec_spec = request.execution_spec or self.resolve_execution_spec(raw_envelope=request.raw_envelope, bar_timeframe=request.bar_timeframe)
        eff_atr_mult, min_atr_mult = _resolve_atr_mult_bounds(request.archetype_id, request.atr_stop_multiplier)
        return _EnvelopeContext(
            default_collar_pct=Decimal(str(exec_cfg.limit_collar_pct)),
            default_collar_atr=default_collar_atr,
            risk_per_trade_frac=Decimal(str(risk_cfg.risk_per_trade_pct)) / Decimal(100),
            max_single_name_frac=Decimal(str(risk_cfg.max_single_name_pct)) / Decimal(100),
            default_valid_until=default_valid_until,
            emp_last_px=emp_last_px,
            stop_atr=float(eff_daily_atr) if eff_daily_atr is not None else emp_atr,
            eff_daily_atr_14=eff_daily_atr,
            eff_exec_spec=eff_exec_spec,
            min_atr_mult=min_atr_mult,
            eff_atr_mult=eff_atr_mult,
        )

    def _build_from_raw_envelope(self, request: EnvelopeBuildRequest, ctx: _EnvelopeContext) -> PlanRiskEnvelope:
        raw_env = request.raw_envelope
        assert raw_env is not None
        side = PlanSide(str(raw_env.get("side", "long")).strip().lower())
        raw_target_qty = raw_env.get("target_qty")
        if raw_target_qty is None:
            raise ValueError(f"risk_envelope for {request.symbol} missing required 'target_qty'")
        target_qty = Decimal(str(raw_target_qty))
        approved_qty_cap = Decimal(str(raw_env.get("approved_qty_cap", target_qty)))
        target_notional = self._resolve_raw_notional(request.symbol, raw_env, target_qty, ctx.emp_last_px)
        raw_risk_budget = raw_env.get("max_risk_budget_usd")
        if raw_risk_budget is not None:
            max_risk_budget = Decimal(str(raw_risk_budget))
        else:
            assert self._capital_basis_usd is not None
            max_risk_budget = (self._capital_basis_usd * ctx.risk_per_trade_frac).quantize(Decimal("0.01"))
        initial_stop = self._resolve_raw_stop(request, side, target_qty, target_notional, ctx)
        tp_raw = raw_env.get("take_profit_price")
        return PlanRiskEnvelope(
            side=side, target_qty=target_qty, approved_qty_cap=approved_qty_cap,
            target_notional_usd=target_notional, max_risk_budget_usd=max_risk_budget,
            initial_stop_price=initial_stop, take_profit_price=Decimal(str(tp_raw)) if tp_raw is not None else None,
            collar=_resolve_raw_collar(raw_env, ctx.default_collar_pct, ctx.default_collar_atr),
            valid_until=_resolve_valid_until(raw_env, ctx.default_valid_until),
            daily_atr_14=ctx.eff_daily_atr_14, execution_spec=ctx.eff_exec_spec,
        )

    @staticmethod
    def _resolve_raw_notional(symbol: str, raw_env: Mapping[str, object], target_qty: Decimal, emp_last_px: float) -> Decimal:
        raw_notional = raw_env.get("target_notional_usd", raw_env.get("max_notional_usd"))
        if raw_notional is not None:
            return Decimal(str(raw_notional))
        if emp_last_px <= 0.0:
            raise ValueError(f"risk_envelope for {symbol} missing 'target_notional_usd' and no bars available")
        return Decimal(f"{float(target_qty) * emp_last_px:.2f}")

    @staticmethod
    def _widen_stop_if_needed(
        raw_env: Mapping[str, object],
        initial_stop: Decimal,
        ref_px: float,
        side: PlanSide,
        ctx: _EnvelopeContext,
    ) -> Decimal:
        if ctx.eff_daily_atr_14 is None or raw_env.get("daily_atr_14") is not None or ref_px <= 0.0:
            return initial_stop
        is_15m = str(raw_env.get("atr_timeframe") or "").strip().lower() == "15m"
        too_narrow = abs(ref_px - float(initial_stop)) < float(ctx.eff_daily_atr_14) * ctx.min_atr_mult
        if is_15m or too_narrow:
            widened_dist = max(float(ctx.eff_daily_atr_14) * ctx.eff_atr_mult, ref_px * float(ctx.risk_per_trade_frac))
            return _quantize_stop(ref_px, widened_dist, side)
        return initial_stop

    @staticmethod
    def _resolve_raw_stop(
        request: EnvelopeBuildRequest,
        side: PlanSide,
        target_qty: Decimal,
        target_notional: Decimal,
        ctx: _EnvelopeContext,
    ) -> Decimal:
        raw_env = request.raw_envelope or {}
        raw_stop = raw_env.get("initial_stop_price", raw_env.get("stop_loss_price"))
        if raw_stop is None:
            if ctx.emp_last_px <= 0.0 or ctx.stop_atr <= 0.0:
                raise ValueError(f"risk_envelope for {request.symbol} missing 'initial_stop_price' and no empirical ATR available")
            emp_stop_dist = max(ctx.stop_atr * ctx.eff_atr_mult, ctx.emp_last_px * float(ctx.risk_per_trade_frac))
            return _quantize_stop(ctx.emp_last_px, emp_stop_dist, side)
        initial_stop = Decimal(str(raw_stop))
        ref_px = _resolve_ref_price_for_widening(raw_env, target_qty, target_notional)
        return RiskEnvelopeBuilder._widen_stop_if_needed(raw_env, initial_stop, ref_px, side, ctx)

    def _derive_empirical_envelope(self, symbol: str, ctx: _EnvelopeContext) -> PlanRiskEnvelope:
        if ctx.emp_last_px <= 0.0:
            raise ValueError(f"Cannot derive empirical PlanRiskEnvelope for {symbol} without raw_envelope or historical bars")
        assert self._capital_basis_usd is not None
        stop_dist = max(ctx.stop_atr * ctx.eff_atr_mult, ctx.emp_last_px * float(ctx.risk_per_trade_frac))
        stop_px_dec = _quantize_stop(ctx.emp_last_px, stop_dist, PlanSide.LONG)
        max_risk_usd = float(self._capital_basis_usd * ctx.risk_per_trade_frac)
        max_pos_usd = float(self._capital_basis_usd * ctx.max_single_name_frac)
        derived_qty = max(1, int(min(max_risk_usd / max(stop_dist, 1e-6), max_pos_usd / ctx.emp_last_px)))
        notional = float(derived_qty) * ctx.emp_last_px
        return PlanRiskEnvelope(
            side=PlanSide.LONG, target_qty=Decimal(str(derived_qty)), approved_qty_cap=Decimal(str(derived_qty)),
            target_notional_usd=Decimal(f"{notional:.2f}"), max_risk_budget_usd=Decimal(f"{max_risk_usd:.2f}"),
            initial_stop_price=stop_px_dec, take_profit_price=Decimal(f"{ctx.emp_last_px + stop_dist:.2f}"),
            collar=MarketableLimitCollar(limit_collar_pct=ctx.default_collar_pct, limit_collar_atr=ctx.default_collar_atr),
            valid_until=ctx.default_valid_until, daily_atr_14=ctx.eff_daily_atr_14, execution_spec=ctx.eff_exec_spec,
        )

    @staticmethod
    def resolve_entry_reference_price(symbol: str, req_env: PlanRiskEnvelope, raw_env: Mapping[str, object]) -> float:
        """Resolve entry reference price from explicit price, band midpoint, implied notional, or stop/TP midpoint."""
        for key in ("entry_price", "reference_price"):
            if key in raw_env and raw_env[key] is not None:
                return float(raw_env[key])
        lo, hi = raw_env.get("entry_price_band_low"), raw_env.get("entry_price_band_high")
        if lo is not None and hi is not None:
            return 0.5 * (float(lo) + float(hi))
        if req_env.target_qty > Decimal(0) and (implied := float(req_env.target_notional_usd / req_env.target_qty)) > 0.0:
            return implied
        if req_env.take_profit_price is not None and req_env.take_profit_price > Decimal(0):
            return 0.5 * (float(req_env.initial_stop_price) + float(req_env.take_profit_price))
        raise McpPlanLockRejectedError(f"Cannot resolve entry reference price for {symbol}: missing reference_price and target_notional_usd")

    @staticmethod
    def normalize_stop_for_sizing(*, entry_price: float, stop_loss_price: float, side: PlanSide) -> float:
        """Normalize short-side stop distance below `entry_price` for `size_position`."""
        if side == PlanSide.LONG:
            return stop_loss_price
        if stop_loss_price <= entry_price:
            return entry_price
        return entry_price - (stop_loss_price - entry_price)
