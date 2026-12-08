"""Backtest equity curve, causal slippage, and performance metrics extraction (`W2-09`)."""

from __future__ import annotations

import logging
import math
import statistics
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Mapping
from typing import Sequence

from quant_kernel.contracts import MarketImpactSpec
from quant_kernel.contracts import compute_half_spread_and_sqrt_impact

from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.execution import OneTickSlippageFillModel
from nautilus_trader.model import Bar
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import Price
from nautilus_trader.model import QuoteTick
from nautilus_trader.quant.backtest.bar_utils import BARS_PER_TRADING_YEAR
from nautilus_trader.quant.backtest.bar_utils import compute_per_period_deflated_sharpe_ratio
from nautilus_trader.quant.backtest.bar_utils import filter_primary_bars
from nautilus_trader.quant.backtest.bar_utils import ny_date_from_ts_ns
from nautilus_trader.quant.backtest.bar_utils import parse_money_float
from nautilus_trader.quant.backtest.bar_utils import sort_bars_deterministic
from nautilus_trader.quant.backtest.reanchor_adapter import BacktestMultiCycleReanchorAdapter
from nautilus_trader.quant.backtest.requests import BacktestConfigurationError
from nautilus_trader.quant.backtest.requests import BacktestRunArtifacts
from nautilus_trader.quant.backtest.requests import IsomorphicBacktestMetrics
from nautilus_trader.quant.backtest.requests import TradeCycleRecord
from nautilus_trader.quant.backtest.requests import WalkForwardSummary
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import rule_612_tick_size
from nautilus_trader.quant.governance.plan_gate_backend import InProcessPlanGate


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class MetricsExtractionContext:
    """Immutable parameter bundle passed into `BacktestMetricsExtractor.extract`."""

    plan_item: PlanItemContract
    bars: tuple[Bar, ...]
    quotes: tuple[QuoteTick, ...]
    starting_capital_usd: float
    slippage_multiplier: float = 1.0
    effective_trials: int = 1
    engine_slippage_active: bool = False
    market_impact_spec: MarketImpactSpec | None = None
    explicit_half_spread_bps: float | None = None
    explicit_impact_y: float | None = None
    walk_forward: WalkForwardSummary | None = None


@dataclass(frozen=True, slots=True)
class _OrderFillSummary:
    filled_orders: int
    denied_orders: int
    traded_notional: float
    filled_fills: tuple[tuple[int, float, float], ...]
    first_entry_fill: tuple[int, float] | None


@dataclass(frozen=True, slots=True)
class _PositionCycleSummary:
    net_pnl: float
    total_commissions: float
    trade_pnls: list[float]
    pos_notionals: list[float]
    trade_cycles: list[TradeCycleRecord]


def _order_ts_ns(ord_obj: object) -> int:
    ts_last = int(getattr(ord_obj, "ts_last", 0) or 0)
    return ts_last if ts_last > 0 else int(getattr(ord_obj, "ts_init", 0) or 0)


def _is_filled_order(ord_obj: object) -> bool:
    if getattr(ord_obj, "status", None) == OrderStatus.FILLED:
        return True
    return parse_money_float(getattr(ord_obj, "filled_qty", 0)) > 0.0


def _order_fill_qty_px(ord_obj: object) -> tuple[float, float]:
    raw_fqty = parse_money_float(getattr(ord_obj, "filled_qty", 0))
    qty = raw_fqty if raw_fqty > 0.0 else parse_money_float(getattr(ord_obj, "quantity", 0))
    avg_px = getattr(ord_obj, "avg_px", None)
    px = parse_money_float(avg_px if avg_px is not None else getattr(ord_obj, "price", 0))
    return qty, px


def _extract_raw_fills(orders: Sequence[object]) -> tuple[list[tuple[int, str, float, float, float]], float]:
    total_notional = 0.0
    raw_fills: list[tuple[int, str, float, float, float]] = []
    for o in orders:
        if not _is_filled_order(o):
            continue
        qty, px = _order_fill_qty_px(o)
        signed_qty = qty if "BUY" in str(getattr(o, "side", "")).upper() else -qty
        notional = abs(qty * px)
        total_notional += notional
        raw_fills.append((_order_ts_ns(o), str(getattr(o, "instrument_id", "")), signed_qty, px, notional))
    raw_fills.sort(key=lambda item: item[0])
    return raw_fills, total_notional


def _compute_returns_and_drawdown(equity_series: Sequence[float]) -> tuple[tuple[float, ...], float]:
    returns: list[float] = []
    peak = equity_series[0]
    max_dd = 0.0
    for idx in range(1, len(equity_series)):
        prev_eq, curr_eq = equity_series[idx - 1], equity_series[idx]
        returns.append((curr_eq - prev_eq) / prev_eq if prev_eq > 0.0 else 0.0)
        peak = max(peak, curr_eq)
        if peak > 0.0:
            max_dd = max(max_dd, (peak - curr_eq) / peak)
    return tuple(returns), max_dd


@dataclass(slots=True)
class _EquitySimState:
    cash: float
    pos_qty: dict[str, float]
    last_close: dict[str, float]
    bar_idx: int = 0
    fill_idx: int = 0


def _step_equity_bar(
    state: _EquitySimState,
    p_bar: Bar,
    bar_universe: Sequence[Bar],
    raw_fills: Sequence[tuple[int, str, float, float, float]],
    fric_ratio_denom: tuple[float, float],
) -> float:
    bar_ts = int(p_bar.ts_init)
    eff_friction, total_notional = fric_ratio_denom
    while state.bar_idx < len(bar_universe) and int(bar_universe[state.bar_idx].ts_init) <= bar_ts:
        b_obj = bar_universe[state.bar_idx]
        state.last_close[str(b_obj.bar_type.instrument_id)] = float(b_obj.close)
        state.bar_idx += 1
    while state.fill_idx < len(raw_fills) and raw_fills[state.fill_idx][0] <= bar_ts:
        _, inst_key, s_qty, fill_px, notional = raw_fills[state.fill_idx]
        eff_px = fill_px if fill_px > 0.0 else state.last_close.get(inst_key, float(p_bar.close))
        fill_fric = eff_friction * (notional / total_notional) if total_notional > 0.0 else 0.0
        state.cash -= (s_qty * eff_px) + fill_fric
        new_qty = state.pos_qty.get(inst_key, 0.0) + s_qty
        if abs(new_qty) <= 1e-9:
            state.pos_qty.pop(inst_key, None)
        else:
            state.pos_qty[inst_key] = new_qty
        state.fill_idx += 1
    mtm = sum(qty * state.last_close.get(ik, float(p_bar.close)) for ik, qty in state.pos_qty.items())
    return max(0.0, state.cash + mtm)


class EquityCurveBuilder:
    """Computes mark-to-market bar period returns and maximum drawdown from fills and multi-stream bars."""

    @staticmethod
    def build_returns(
        primary_bars: Sequence[Bar],
        orders: Sequence[object],
        start_cap: float,
        *,
        all_bars: Sequence[Bar] | None = None,
        total_friction: float = 0.0,
    ) -> tuple[tuple[float, ...], float]:
        """Return `(period_returns, max_drawdown_pct)` across `primary_bars`."""
        if len(primary_bars) < 2:
            return (), 0.0
        bar_universe = sort_bars_deterministic(list(all_bars if all_bars is not None else primary_bars))
        raw_fills, total_notional = _extract_raw_fills(orders)
        state = _EquitySimState(cash=start_cap, pos_qty={}, last_close={})
        denom = (max(0.0, float(total_friction)), total_notional)
        equity_series = [start_cap] + [_step_equity_bar(state, p_bar, bar_universe, raw_fills, denom) for p_bar in primary_bars]
        return _compute_returns_and_drawdown(equity_series)


def _dedup_positions(engine: BacktestEngine) -> list[object]:
    raw_positions = list(engine.cache.position_snapshots() or []) + list(engine.cache.positions() or [])
    seen: set[tuple[str, int]] = set()
    positions: list[object] = []
    for pos in raw_positions:
        key = (str(getattr(pos, "id", "")), int(getattr(pos, "ts_opened", 0) or 0))
        if key not in seen:
            seen.add(key)
            positions.append(pos)
    return positions


def _is_primary_entry_order(ord_obj: object, primary_inst: str) -> bool:
    return not bool(getattr(ord_obj, "is_reduce_only", False)) and str(getattr(ord_obj, "instrument_id", "")) == primary_inst


def _is_denied_order(ord_obj: object) -> bool:
    return getattr(ord_obj, "status", None) in (OrderStatus.DENIED, OrderStatus.REJECTED)


def _resolve_fill_entry(
    ord_obj: object, last_close_by_inst: Mapping[str, float],
) -> tuple[int, float, float]:
    fill_ts = _order_ts_ns(ord_obj)
    qty_f, px_f = _order_fill_qty_px(ord_obj)
    eff_px = px_f if px_f > 0.0 else last_close_by_inst.get(str(getattr(ord_obj, "instrument_id", "")), 0.0)
    return fill_ts, eff_px, qty_f


def _partition_orders(orders: Sequence[object]) -> tuple[list[object], int]:
    filled = [o for o in orders if _is_filled_order(o)]
    denied = sum(1 for o in orders if _is_denied_order(o))
    return sorted(filled, key=_order_ts_ns), denied


def _collect_order_fill_stats(
    orders: Sequence[object],
    last_close_by_inst: Mapping[str, float],
    primary_inst: str,
) -> _OrderFillSummary:
    filled_sorted, denied_orders = _partition_orders(orders)
    traded_notional = 0.0
    filled_fills: list[tuple[int, float, float]] = []
    first_entry: tuple[int, float] | None = None
    for o in filled_sorted:
        fill_ts, eff_px, qty_f = _resolve_fill_entry(o, last_close_by_inst)
        traded_notional += abs(qty_f * eff_px)
        if qty_f > 0.0 and eff_px > 0.0:
            filled_fills.append((fill_ts, eff_px, qty_f))
        if first_entry is None and _is_primary_entry_order(o, primary_inst):
            first_entry = (fill_ts, eff_px)
    return _OrderFillSummary(len(filled_sorted), denied_orders, traded_notional, tuple(filled_fills), first_entry)


def _compute_unrealized_pnl(engine: BacktestEngine, pos: object, last_px: float, primary_inst: str) -> float:
    if not getattr(pos, "is_open", False) or last_px <= 0.0:
        return 0.0
    inst_id = getattr(pos, "instrument_id", primary_inst)
    inst_obj = engine.cache.instrument(inst_id)
    inst_prec = getattr(inst_obj, "price_precision", None) if inst_obj is not None else None
    px_prec = int(inst_prec) if inst_prec is not None else (4 if rule_612_tick_size(Decimal(str(last_px))) < Decimal("0.01") else 2)
    try:
        return parse_money_float(pos.unrealized_pnl(Price.from_str(f"{last_px:.{px_prec}f}")))  # type: ignore[attr-defined]
    except (AttributeError, TypeError, ValueError) as exc:
        logger.warning("Failed computing unrealized PnL for %s at %.4f: %s", inst_id, last_px, exc)
        return 0.0


def _build_trade_cycle(
    pos: object,
    inst_key: str,
    pos_total: float,
    order_init_ts: Mapping[str, int],
    order_spawn: Mapping[str, str],
) -> tuple[TradeCycleRecord, float]:
    opening_ord_id = str(getattr(pos, "opening_order_id", "") or "")
    spawn_id = order_spawn.get(opening_ord_id, "")
    sig_ts = order_init_ts.get(spawn_id or opening_ord_id, order_init_ts.get(opening_ord_id, 0))
    entry_px = parse_money_float(getattr(pos, "avg_px_open", 0.0))
    peak_or_qty = getattr(pos, "peak_qty", None)
    qty_abs = abs(parse_money_float(peak_or_qty if peak_or_qty is not None else getattr(pos, "quantity", 0.0)))
    record = TradeCycleRecord(
        instrument_id=inst_key, opening_order_id=opening_ord_id, signal_ts_ns=sig_ts,
        ts_opened=int(getattr(pos, "ts_opened", 0) or 0), ts_closed=int(getattr(pos, "ts_closed", 0) or 0),
        entry_px=entry_px, net_pnl_usd=pos_total,
    )
    return record, max(0.0, qty_abs * entry_px)


def _collect_position_cycles(
    engine: BacktestEngine,
    positions: Sequence[object],
    orders: Sequence[object],
    last_close_by_inst: Mapping[str, float],
    primary_inst: str,
) -> _PositionCycleSummary:
    order_init_ts: dict[str, int] = {}
    order_spawn: dict[str, str] = {}
    for o in orders:
        if cid := str(getattr(o, "client_order_id", "")):
            order_init_ts[cid] = int(getattr(o, "ts_init", 0) or 0)
            order_spawn[cid] = str(getattr(o, "exec_spawn_id", "") or "")
    net_pnl = total_comms = 0.0
    trade_pnls: list[float] = []
    pos_notionals: list[float] = []
    trade_cycles: list[TradeCycleRecord] = []
    for pos in positions:
        inst_key = str(getattr(pos, "instrument_id", primary_inst))
        realized = parse_money_float(getattr(pos, "realized_pnl", 0.0))
        unrealized = _compute_unrealized_pnl(engine, pos, last_close_by_inst.get(inst_key, 0.0), primary_inst)
        pos_comms = sum(parse_money_float(c) for c in (getattr(pos, "commissions", list)() or []))
        total_comms += abs(pos_comms)
        pos_total = realized + unrealized
        net_pnl += pos_total
        trade_pnls.append(pos_total)
        rec, notional = _build_trade_cycle(pos, inst_key, pos_total, order_init_ts, order_spawn)
        pos_notionals.append(notional)
        trade_cycles.append(rec)
    return _PositionCycleSummary(net_pnl, total_comms, trade_pnls, pos_notionals, trade_cycles)


def _estimate_daily_sigma(primary_bars: Sequence[Bar], plan_item: PlanItemContract, ref_px: float) -> float:
    daily_atr = float(getattr(plan_item.risk_envelope, "daily_atr_14", 0.0) or 0.0)
    if daily_atr > 0.0 and ref_px > 0.0:
        return daily_atr / ref_px
    if len(primary_bars) < 3:
        return 0.0
    bar_rets = [(float(primary_bars[i].close) / prev_c) - 1.0 for i in range(1, len(primary_bars)) if (prev_c := float(primary_bars[i - 1].close)) > 0.0]
    if len(bar_rets) < 2:
        return 0.0
    bars_per_day = max(1.0, BARS_PER_TRADING_YEAR.get(plan_item.strategy_config.bar_timeframe, 252.0) / 252.0)
    return statistics.stdev(bar_rets) * math.sqrt(bars_per_day)


def _positive_finite_override(raw_val: object) -> float | None:
    if raw_val is None:
        return None
    try:
        val = float(raw_val)  # type: ignore[arg-type]
        return val if math.isfinite(val) and val > 0.0 else None
    except (TypeError, ValueError):
        return None


def _estimate_causal_microstructure(primary_bars: Sequence[Bar], plan_item: PlanItemContract, ref_px: float) -> tuple[float, float] | None:
    if len(primary_bars) < 3:
        return None
    from nautilus_trader.quant.nodes.microstructure import CausalMarketMicrostructureEstimator

    lookback_n = min(len(primary_bars), max(3, int(plan_item.strategy_config.lookback_window)))
    est = CausalMarketMicrostructureEstimator.estimate_market_impact(
        primary_bars[:lookback_n], ref_px=ref_px, daily_atr_14=plan_item.risk_envelope.daily_atr_14,
    )
    if isinstance(est, Mapping):
        return float(est.get("half_spread_bps", 0.0)), float(est.get("impact_coefficient_y", 0.0))
    return float(getattr(est, "half_spread_bps", 0.0)), float(getattr(est, "impact_coefficient_y", 0.0))


def _resolve_initial_half_spread_bps(
    quotes: Sequence[QuoteTick],
    sizing_trace: Mapping[str, object],
    context: MetricsExtractionContext,
    causal_est: tuple[float, float] | None,
    ref_px: float,
) -> float:
    if context.explicit_half_spread_bps is not None:
        return context.explicit_half_spread_bps
    if quotes:
        spreads = [((float(q.ask_price) - float(q.bid_price)) / (float(q.bid_price) + float(q.ask_price))) * 10_000.0 for q in quotes if float(q.bid_price) + float(q.ask_price) > 0.0 and float(q.ask_price) >= float(q.bid_price)]
        if spreads:
            return statistics.median(spreads)
    if sizing_trace.get("half_spread_bps") is not None:
        return max(0.0, float(sizing_trace["half_spread_bps"]))  # type: ignore[arg-type]
    if context.market_impact_spec is not None:
        return max(0.0, float(context.market_impact_spec.half_spread_bps))
    if causal_est is not None:
        return max(0.0, causal_est[0])
    return (float(rule_612_tick_size(Decimal(str(ref_px)))) / (2.0 * ref_px)) * 10_000.0


def _resolve_initial_impact_y(
    sizing_trace: Mapping[str, object],
    context: MetricsExtractionContext,
    causal_est: tuple[float, float] | None,
) -> float:
    if context.explicit_impact_y is not None:
        return context.explicit_impact_y
    if sizing_trace.get("impact_coefficient_y") is not None:
        return max(0.0, float(sizing_trace["impact_coefficient_y"]))  # type: ignore[arg-type]
    if context.market_impact_spec is None and causal_est is not None:
        return max(0.0, causal_est[1])
    if context.market_impact_spec is not None:
        return float(context.market_impact_spec.impact_coefficient_y)
    return 0.0


def _resolve_impact_spec(primary_bars: Sequence[Bar], context: MetricsExtractionContext, ref_px: float) -> MarketImpactSpec:
    sizing_trace = dict(getattr(context.plan_item, "sizing_trace", {}) or {})
    explicit_spec = context.market_impact_spec is not None
    causal_est = None if explicit_spec else _estimate_causal_microstructure(primary_bars, context.plan_item, ref_px)
    eff_half = _resolve_initial_half_spread_bps(context.quotes, sizing_trace, context, causal_est, ref_px)
    eff_y = _resolve_initial_impact_y(sizing_trace, context, causal_est)
    if (cal_hs := _positive_finite_override(sizing_trace.get("calibrated_half_spread_bps"))) is not None:
        eff_half = max(eff_half, cal_hs)
    if (cal_y := _positive_finite_override(sizing_trace.get("calibrated_impact_coefficient_y"))) is not None:
        eff_y = max(eff_y, cal_y)
    min_adv = context.market_impact_spec.min_adv_shares if context.market_impact_spec is not None else 1.0
    return MarketImpactSpec(half_spread_bps=max(0.0, eff_half), impact_coefficient_y=max(0.0, eff_y), min_adv_shares=min_adv)


def _ordered_daily_volumes(primary_bars: Sequence[Bar]) -> list[tuple[date, float]]:
    vols_by_day: dict[date, float] = {}
    for pb in primary_bars:
        pb_dt = ny_date_from_ts_ns(int(pb.ts_init))
        vols_by_day[pb_dt] = vols_by_day.get(pb_dt, 0.0) + float(pb.volume)
    return sorted(((d, v) for d, v in vols_by_day.items() if v > 0.0), key=lambda pair: pair[0])


def _causal_adv_20(
    fill_ts_ns: int, fill_qty: float, explicit_adv: float | None, day_vols: Sequence[tuple[date, float]], primary_bars: Sequence[Bar],
) -> float:
    if explicit_adv is not None:
        return explicit_adv
    if fill_ts_ns <= 0:
        return max(1.0, float(fill_qty))
    if day_vols:
        fill_d = ny_date_from_ts_ns(fill_ts_ns)
        if prior_vols := [v for d, v in day_vols if d < fill_d]:
            return float(statistics.fmean(prior_vols[-20:]))
    prior_vol = sum(float(pb.volume) for pb in primary_bars if int(pb.ts_init) < fill_ts_ns and float(pb.volume) > 0.0)
    return max(prior_vol, float(fill_qty), 1.0)


def _allocate_slippage_across_cycles(
    trade_pnls: list[float], pos_notionals: Sequence[float], trade_cycles: list[TradeCycleRecord], deducted_slippage: float,
) -> None:
    if deducted_slippage <= 0.0 or not trade_pnls:
        return
    total_pos_notional = sum(pos_notionals)
    for idx in range(len(trade_pnls)):
        share = pos_notionals[idx] / total_pos_notional if total_pos_notional > 0.0 else (1.0 / float(len(trade_pnls)))
        trade_pnls[idx] -= deducted_slippage * share
        if idx < len(trade_cycles):
            cyc = trade_cycles[idx]
            trade_cycles[idx] = TradeCycleRecord(
                instrument_id=cyc.instrument_id, opening_order_id=cyc.opening_order_id, signal_ts_ns=cyc.signal_ts_ns,
                ts_opened=cyc.ts_opened, ts_closed=cyc.ts_closed, entry_px=cyc.entry_px, net_pnl_usd=trade_pnls[idx],
            )


def _compute_gate_counts(
    gate: InProcessPlanGate | BacktestMultiCycleReanchorAdapter | None, orders: Sequence[object], filled_orders: int, denied_orders: int,
) -> tuple[int, int]:
    if gate is None:
        return filled_orders, denied_orders
    gate_denied = sum(1 for a in gate.alerts if str(a.get("kind") or "") == "ORDER_DENIED")
    denied_cnt = max(gate_denied, sum(1 for o in orders if getattr(o, "status", None) == OrderStatus.DENIED))
    admitted_cnt = sum(1 for o in orders if getattr(o, "status", None) not in (OrderStatus.DENIED, OrderStatus.INITIALIZED))
    return admitted_cnt, denied_cnt


def _compute_slippage_breakdown(
    primary_bars: Sequence[Bar], fills: Sequence[tuple[int, float, float]], context: MetricsExtractionContext, ref_px: float,
) -> tuple[float, float]:
    impact_spec = _resolve_impact_spec(primary_bars, context, ref_px)
    daily_sigma = _estimate_daily_sigma(primary_bars, context.plan_item, ref_px)
    adv_raw = (getattr(context.plan_item, "sizing_trace", None) or {}).get("adv_20_shares")
    explicit_adv = float(adv_raw) if adv_raw is not None and float(adv_raw) > 0.0 else None
    day_vols = [] if explicit_adv is not None else _ordered_daily_volumes(primary_bars)
    modeled = sum(
        compute_half_spread_and_sqrt_impact(
            price=px_f, quantity=qty_f, daily_sigma=daily_sigma,
            adv_20_shares=_causal_adv_20(ts_ns, qty_f, explicit_adv, day_vols, primary_bars), spec=impact_spec,
        ).total_slippage_usd
        for ts_ns, px_f, qty_f in fills
    ) * max(0.0, float(context.slippage_multiplier))
    engine_applied = sum(float(rule_612_tick_size(Decimal(str(px_f)))) * qty_f for _, px_f, qty_f in fills) if context.engine_slippage_active else 0.0
    return max(0.0, modeled - engine_applied), max(modeled, engine_applied)


def is_engine_slippage_active(fill_model: object) -> bool:
    """Return True if the Nautilus `FillModel` already applies per-fill slippage."""
    return isinstance(fill_model, OneTickSlippageFillModel) or float(getattr(fill_model, "prob_slippage", 0.0) or 0.0) > 0.0


def _resolve_ref_px(plan_item: PlanItemContract, primary_bars: Sequence[Bar]) -> float:
    ref_px = float(plan_item.risk_envelope.reference_price or 0.0)
    if ref_px <= 0.0 and primary_bars:
        ref_px = float(primary_bars[-1].close)
    if ref_px <= 0.0:
        raise BacktestConfigurationError(f"Cannot resolve positive reference price for {plan_item.symbol}")
    return ref_px


def _compute_sharpe_and_profit_factor(
    period_returns: Sequence[float], bar_timeframe: str, trade_pnls: Sequence[float],
) -> tuple[float, float, list[float], list[float]]:
    ann = math.sqrt(BARS_PER_TRADING_YEAR.get(bar_timeframe, 252.0))
    std_r = statistics.stdev(period_returns) if len(period_returns) >= 2 else 0.0
    sharpe = (statistics.fmean(period_returns) / std_r) * ann if std_r > 1e-12 else 0.0
    wins = [p for p in trade_pnls if p > 0.0]
    losses = [p for p in trade_pnls if p < 0.0]
    gross_wins, gross_losses = sum(wins), abs(sum(losses))
    pf = (gross_wins / gross_losses) if gross_losses > 1e-9 else (math.inf if gross_wins > 0.0 else 0.0)
    return sharpe, pf, wins, losses


class BacktestMetricsExtractor:
    """Extracts `IsomorphicBacktestMetrics` and `BacktestRunArtifacts` from a completed `BacktestEngine` run."""

    def extract(
        self, engine: BacktestEngine, gate: InProcessPlanGate | BacktestMultiCycleReanchorAdapter | None, context: MetricsExtractionContext,
    ) -> tuple[IsomorphicBacktestMetrics, BacktestRunArtifacts]:
        """Extract immutable metrics and run artifacts from `engine`."""
        orders = list(engine.cache.orders() or [])
        positions = _dedup_positions(engine)
        primary_inst = context.plan_item.strategy_config.instrument_id
        primary_bars = sort_bars_deterministic(filter_primary_bars(context.bars, context.plan_item))
        last_close = {str(b.bar_type.instrument_id): float(b.close) for b in context.bars}
        fill_sum = _collect_order_fill_stats(orders, last_close, primary_inst)
        pos_sum = _collect_position_cycles(engine, positions, orders, last_close, primary_inst)
        ref_px = _resolve_ref_px(context.plan_item, primary_bars)

        deducted_slip, est_slip = _compute_slippage_breakdown(primary_bars, fill_sum.filled_fills, context, ref_px)
        net_pnl = pos_sum.net_pnl - deducted_slip
        _allocate_slippage_across_cycles(pos_sum.trade_pnls, pos_sum.pos_notionals, pos_sum.trade_cycles, deducted_slip)
        start_cap = context.starting_capital_usd
        period_returns, max_dd_pct = EquityCurveBuilder.build_returns(
            primary_bars=primary_bars, orders=orders, start_cap=start_cap,
            all_bars=context.bars, total_friction=pos_sum.total_commissions + deducted_slip,
        )
        eff_trials = max(1, int(context.effective_trials))
        sharpe, pf, wins, losses = _compute_sharpe_and_profit_factor(period_returns, context.plan_item.strategy_config.bar_timeframe, pos_sum.trade_pnls)
        dsr = compute_per_period_deflated_sharpe_ratio(period_returns, effective_trials=eff_trials)
        admitted_cnt, denied_cnt = _compute_gate_counts(gate, orders, fill_sum.filled_orders, fill_sum.denied_orders)
        metrics = IsomorphicBacktestMetrics(
            symbol=context.plan_item.symbol, archetype_id=context.plan_item.strategy_config.archetype_id.value,
            bar_timeframe=context.plan_item.strategy_config.bar_timeframe, starting_capital_usd=start_cap,
            ending_capital_usd=start_cap + net_pnl, net_pnl_usd=net_pnl,
            gross_pnl_usd=net_pnl + pos_sum.total_commissions + deducted_slip,
            total_return_pct=(net_pnl / start_cap) if start_cap > 0.0 else 0.0, sharpe_ratio=sharpe, per_period_dsr=dsr,
            max_drawdown_pct=max_dd_pct, max_single_trade_loss_usd=min(losses) if losses else min(0.0, net_pnl),
            turnover_ratio=(fill_sum.traded_notional / start_cap) if start_cap > 0.0 else 0.0,
            total_commissions_usd=pos_sum.total_commissions, estimated_slippage_cost_usd=est_slip,
            total_orders=len(orders), filled_orders=fill_sum.filled_orders, denied_orders=fill_sum.denied_orders,
            total_positions=len(positions), win_rate=(len(wins) / len(pos_sum.trade_pnls)) if pos_sum.trade_pnls else 0.0,
            profit_factor=pf, plan_gate_admitted_orders=admitted_cnt, plan_gate_denied_orders=denied_cnt,
            walk_forward=context.walk_forward, effective_trials=eff_trials,
        )
        artifacts = BacktestRunArtifacts(
            orders=tuple(orders), period_returns=period_returns,
            trade_cycles=tuple(pos_sum.trade_cycles), first_entry_fill=fill_sum.first_entry_fill,
        )
        return metrics, artifacts
