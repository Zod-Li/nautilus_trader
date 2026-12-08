"""Tail adverse gap shock injector and Limit Collar missed-fill stress evaluator (`W2-09`)."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Sequence

from quant_kernel.contracts import rolling_atr

from nautilus_trader.model import Bar
from nautilus_trader.model import OrderStatus
from nautilus_trader.quant.backtest.bar_utils import clone_bar_with_prices
from nautilus_trader.quant.backtest.bar_utils import filter_primary_bars
from nautilus_trader.quant.backtest.bar_utils import parse_money_float
from nautilus_trader.quant.backtest.bar_utils import sort_bars_deterministic
from nautilus_trader.quant.backtest.requests import IsomorphicBacktestMetrics
from nautilus_trader.quant.backtest.requests import StressExperimentResult
from nautilus_trader.quant.backtest.requests import StressFalsifierConfig
from nautilus_trader.quant.backtest.requests import TradeCycleRecord
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.contracts.models import PlanSide
from nautilus_trader.quant.contracts.models import rule_612_tick_size


def _is_filled(o: object) -> bool:
    return getattr(o, "status", None) == OrderStatus.FILLED or parse_money_float(getattr(o, "filled_qty", 0)) > 0.0


def _is_denied(o: object) -> bool:
    return getattr(o, "status", None) in (OrderStatus.DENIED, OrderStatus.REJECTED)


def _breaches_side(side: PlanSide, px: float, bound: float) -> bool:
    return (px > bound + 1e-9) if side == PlanSide.LONG else (px < bound - 1e-9)


def _spawn_key(ord_obj: object) -> str:
    return str(getattr(ord_obj, "exec_spawn_id", "") or getattr(ord_obj, "client_order_id", "") or "")


def _empirical_tail_shock_distance(range_source: Sequence[Bar], config: StressFalsifierConfig) -> float:
    abs_ranges = [
        max(float(range_source[i].high) - float(range_source[i].low), abs(float(range_source[i].high) - float(range_source[i - 1].close)), abs(float(range_source[i].low) - float(range_source[i - 1].close)))
        for i in range(1, len(range_source))
    ]
    if not abs_ranges:
        return 0.0
    sorted_ranges = sorted(abs_ranges)
    q_idx = min(len(sorted_ranges) - 1, max(0, int(round(float(config.tail_quantile) * float(len(sorted_ranges) - 1)))))
    return sorted_ranges[q_idx] * config.tail_shock_multiplier


def _resolve_shock_bar_index(primary_bars: Sequence[Bar], plan_item: PlanItemContract, baseline_first_entry: tuple[int, float] | None) -> tuple[int, float]:
    shock_idx: int | None = None
    entry_px = 0.0
    if baseline_first_entry is not None:
        entry_ts_ns, entry_px = baseline_first_entry
        shock_idx = next((idx for idx, b in enumerate(primary_bars) if int(b.ts_init) > int(entry_ts_ns)), len(primary_bars) - 1)
    if shock_idx is None:
        shock_idx = min(len(primary_bars) - 1, plan_item.strategy_config.lookback_window + 2)
    prev_close = float(primary_bars[shock_idx - 1].close) if shock_idx > 0 else float(primary_bars[shock_idx].close)
    return shock_idx, (entry_px if (baseline_first_entry is not None and entry_px > 0.0) else prev_close)


def _shock_primary_and_bounds(primary_bars: Sequence[Bar], shock_idx: int, shocked_close: float) -> tuple[list[Bar], tuple[int, int, int], bool]:
    shocked_primary = list(primary_bars)
    ref_bar = primary_bars[shock_idx]
    shock_bar_ts = int(ref_bar.ts_init)
    shock_start_ns = int(primary_bars[shock_idx - 1].ts_init) if shock_idx > 0 else (shock_bar_ts - 1)
    has_next = shock_idx + 1 < len(primary_bars)
    shock_end_ns = int(primary_bars[shock_idx + 1].ts_init) if has_next else shock_bar_ts
    shocked_primary[shock_idx] = clone_bar_with_prices(ref_bar, (shocked_close, shocked_close, shocked_close, shocked_close))
    if has_next:
        nxt = shocked_primary[shock_idx + 1]
        shocked_primary[shock_idx + 1] = clone_bar_with_prices(nxt, (shocked_close, max(float(nxt.high), shocked_close), min(float(nxt.low), shocked_close), float(nxt.close)))
    return shocked_primary, (shock_start_ns, shock_bar_ts, shock_end_ns), has_next


def _shock_other_bars(other_bars: Sequence[Bar], bounds: tuple[int, int, int], shocked_close: float, has_next: bool) -> list[Bar]:
    min_1m_ts, shock_bar_ts, shock_end_ns = bounds
    out: list[Bar] = []
    for ob in other_bars:
        ob_ts = int(ob.ts_init)
        if min_1m_ts < ob_ts <= shock_bar_ts:
            out.append(clone_bar_with_prices(ob, (shocked_close, shocked_close, shocked_close, shocked_close)))
        elif has_next and shock_bar_ts < ob_ts <= shock_end_ns:
            out.append(clone_bar_with_prices(ob, (float(ob.open), max(float(ob.high), shocked_close), min(float(ob.low), shocked_close), float(ob.close))))
        else:
            out.append(ob)
    return out


def _has_insufficient_bars(primary_bars: Sequence[Bar], empirical_range_bars: Sequence[Bar] | None, range_src: Sequence[Bar]) -> bool:
    return not primary_bars or (empirical_range_bars is None and len(primary_bars) < 5) or len(range_src) < 2


class TailAdverseGapInjector:
    """Injects empirical tail adverse opening gap shocks into dual-stream `(primary + 1m)` bars."""

    def __init__(self, config: StressFalsifierConfig | None = None) -> None:
        self._config = config or StressFalsifierConfig()

    def inject(self, bars: Sequence[Bar], plan_item: PlanItemContract, *, baseline_first_entry: tuple[int, float] | None = None, empirical_range_bars: Sequence[Bar] | None = None) -> list[Bar]:
        """Inject an empirical `q`-quantile adverse gap shock immediately following entry."""
        primary_bars = sort_bars_deterministic(filter_primary_bars(bars, plan_item))
        other_bars = [b for b in bars if id(b) not in {id(p) for p in primary_bars}]
        range_src = sort_bars_deterministic(filter_primary_bars(empirical_range_bars if empirical_range_bars is not None else bars, plan_item))
        if _has_insufficient_bars(primary_bars, empirical_range_bars, range_src):
            return list(bars)
        shock_dist = _empirical_tail_shock_distance(range_src, self._config)
        shock_idx, anchor_px = _resolve_shock_bar_index(primary_bars, plan_item, baseline_first_entry)
        tick_floor = float(rule_612_tick_size(Decimal(f"{max(anchor_px, 0.0):.6f}")))
        shocked_close = max(tick_floor, anchor_px - shock_dist) if plan_item.risk_envelope.side == PlanSide.LONG else (anchor_px + shock_dist)
        shocked_primary, bounds, has_next = _shock_primary_and_bounds(primary_bars, shock_idx, shocked_close)
        min_1m_ts = max(bounds[0], int(baseline_first_entry[0])) if baseline_first_entry is not None else bounds[0]
        return sort_bars_deterministic(shocked_primary + _shock_other_bars(other_bars, (min_1m_ts, bounds[1], bounds[2]), shocked_close, has_next))


def _compute_collar_worst_limit(plan_item: PlanItemContract, ref_px: float, fallback_atr: float) -> float:
    collar, side = plan_item.risk_envelope.collar, plan_item.risk_envelope.side
    plan_daily_atr = getattr(plan_item.risk_envelope, "daily_atr_14", None)
    init_stop = float(getattr(plan_item.risk_envelope, "initial_stop_price", 0.0) or 0.0)
    atr_mult = max(1.0, float(plan_item.strategy_config.atr_stop_multiplier))
    has_plan_atr = plan_daily_atr is not None and float(plan_daily_atr) > 0.0
    if has_plan_atr:
        atr_val = float(plan_daily_atr)
    elif init_stop > 0.0 and ref_px > 0.0 and abs(ref_px - init_stop) > 0.0:
        atr_val = abs(ref_px - init_stop) / atr_mult
    else:
        atr_val = max(fallback_atr, 1e-6)
    return float(collar.compute_worst_limit_price(
        side, Decimal(f"{ref_px:.4f}"), Decimal(f"{max(atr_val, 1e-6):.4f}"),
        daily_atr_14=Decimal(f"{float(plan_daily_atr):.4f}") if has_plan_atr else None,
    ))


def _lookup_bar_at_or_before(primary_bars: Sequence[Bar], primary_bar_by_ts: dict[int, Bar], ord_ts: int) -> Bar:
    if (hit := primary_bar_by_ts.get(ord_ts)) is not None:
        return hit
    ref_bar = primary_bars[0]
    for b in primary_bars:
        if int(b.ts_init) > ord_ts:
            break
        ref_bar = b
    return ref_bar


def _is_order_collar_breached(ord_obj: object, plan_item: PlanItemContract, primary_bars: Sequence[Bar], bar_by_ts: dict[int, Bar]) -> bool:
    side = plan_item.risk_envelope.side
    avg_attr = getattr(ord_obj, "avg_px", None)
    fill_px = parse_money_float(avg_attr if avg_attr is not None else getattr(ord_obj, "price", 0))
    if fill_px <= 0.0:
        return False
    limit_px = parse_money_float(getattr(ord_obj, "price", None))
    if "LIMIT" in str(getattr(ord_obj, "order_type", "") or "").upper() and limit_px > 0.0:
        return _breaches_side(side, fill_px, limit_px)
    if not primary_bars:
        return False
    ref_bar = _lookup_bar_at_or_before(primary_bars, bar_by_ts, int(getattr(ord_obj, "ts_init", 0) or 0))
    return _breaches_side(side, fill_px, _compute_collar_worst_limit(plan_item, float(ref_bar.close), float(ref_bar.high) - float(ref_bar.low)))


def _leaf_orders(spawn_orders: Sequence[object]) -> list[object]:
    if len(spawn_orders) <= 1:
        return list(spawn_orders)
    spawn_ids = {sid for o in spawn_orders if (sid := str(getattr(o, "exec_spawn_id", "") or ""))}
    return [o for o in spawn_orders if str(getattr(o, "client_order_id", "") or "") not in spawn_ids] or list(spawn_orders)


def _valid_order_qty(ord_obj: object, plan_item: PlanItemContract, primary_bars: Sequence[Bar], bar_by_ts: dict[int, Bar]) -> float:
    if _is_denied(ord_obj) or not _is_filled(ord_obj):
        return 0.0
    fqty = parse_money_float(getattr(ord_obj, "filled_qty", 0))
    qty_f = fqty if fqty > 0.0 else parse_money_float(getattr(ord_obj, "quantity", 0))
    return qty_f if (qty_f > 0.0 and not _is_order_collar_breached(ord_obj, plan_item, primary_bars, bar_by_ts)) else 0.0


def _spawn_valid_fill_ratio(spawn_orders: Sequence[object], plan_qty: float, plan_item: PlanItemContract, primary_bars: Sequence[Bar], bar_by_ts: dict[int, Bar]) -> float:
    leaves = _leaf_orders(spawn_orders)
    eff_target = max(plan_qty, sum(max(0.0, parse_money_float(getattr(o, "quantity", 0))) for o in leaves))
    if eff_target <= 0.0:
        return 0.0
    valid_qty = sum(_valid_order_qty(o, plan_item, primary_bars, bar_by_ts) for o in leaves)
    return min(1.0, max(0.0, valid_qty / eff_target))


@dataclass(frozen=True, slots=True)
class _BarSeriesContext:
    primary_bars: list[Bar]
    inst_bar_by_ts: dict[int, Bar]
    opens: list[float]
    highs: list[float]
    lows: list[float]
    closes: list[float]


def _build_bar_series_context(bars: Sequence[Bar], plan_item: PlanItemContract) -> _BarSeriesContext:
    primary_inst = plan_item.strategy_config.instrument_id
    inst_bars = sort_bars_deterministic([b for b in bars if str(b.bar_type.instrument_id) == primary_inst]) or sort_bars_deterministic(bars)
    primary_bars = sort_bars_deterministic(filter_primary_bars(bars, plan_item)) or inst_bars
    return _BarSeriesContext(primary_bars, {int(b.ts_init): b for b in inst_bars}, [float(b.open) for b in primary_bars], [float(b.high) for b in primary_bars], [float(b.low) for b in primary_bars], [float(b.close) for b in primary_bars])


def _locate_cycle_indices(primary_bars: Sequence[Bar], anchor_ts: int, ts_opened: int) -> tuple[int, int]:
    bar_idx = 0
    for idx, b in enumerate(primary_bars):
        if int(b.ts_init) > anchor_ts:
            break
        bar_idx = idx
    next_idx = min(len(primary_bars) - 1, bar_idx + 1)
    if ts_opened > anchor_ts:
        next_idx = next((idx for idx in range(bar_idx + 1, len(primary_bars)) if int(primary_bars[idx].ts_init) >= ts_opened), next_idx)
    return bar_idx, next_idx


def _is_filled_limit_within_price(opening_ord: object | None, entry_px: float, side: PlanSide) -> bool:
    if opening_ord is None or entry_px <= 0.0 or not _is_filled(opening_ord):
        return False
    limit_px = parse_money_float(getattr(opening_ord, "price", None))
    return "LIMIT" in str(getattr(opening_ord, "order_type", "") or "").upper() and limit_px > 0.0 and not _breaches_side(side, entry_px, limit_px)


def _cycle_fallback_atr(series: _BarSeriesContext, plan_item: PlanItemContract, bar_idx: int, ref_px: float) -> float:
    slow_win = max(max(2, int(plan_item.strategy_config.fast_window)) + 1, int(plan_item.strategy_config.slow_window))
    tick_floor = float(rule_612_tick_size(Decimal(f"{ref_px:.4f}")))
    if bar_idx >= 1:
        return rolling_atr(series.highs[: bar_idx + 1], series.lows[: bar_idx + 1], series.closes[: bar_idx + 1], min(slow_win, bar_idx + 1))
    return max(series.highs[bar_idx] - series.lows[bar_idx], tick_floor)


def _resolve_cycle_exec_breach(cyc: TradeCycleRecord, series: _BarSeriesContext, indices: tuple[int, int], side: PlanSide, worst_px: float) -> bool:
    bar_idx, next_idx = indices
    exec_bar = series.inst_bar_by_ts.get(cyc.ts_opened) if cyc.ts_opened > 0 else None
    has_next = exec_bar is not None or next_idx != bar_idx
    if exec_bar is not None:
        exec_open, exec_ext = float(exec_bar.open), float(exec_bar.low if side == PlanSide.LONG else exec_bar.high)
    else:
        exec_open, exec_ext = series.opens[next_idx], (series.lows[next_idx] if side == PlanSide.LONG else series.highs[next_idx])
    breached = _breaches_side(side, cyc.entry_px, worst_px) if cyc.entry_px > 0.0 else (has_next and _breaches_side(side, exec_open, worst_px))
    return breached or (has_next and _breaches_side(side, exec_ext, worst_px))


def _is_winning_cycle_missed(cyc: TradeCycleRecord, plan_item: PlanItemContract, series: _BarSeriesContext, orders_by_cid: dict[str, object]) -> bool:
    side = plan_item.risk_envelope.side
    if _is_filled_limit_within_price(orders_by_cid.get(cyc.opening_order_id), cyc.entry_px, side):
        return False
    anchor_ts = cyc.signal_ts_ns if cyc.signal_ts_ns > 0 else cyc.ts_opened
    bar_idx, next_idx = _locate_cycle_indices(series.primary_bars, anchor_ts, cyc.ts_opened)
    sig_bar = series.inst_bar_by_ts.get(anchor_ts)
    ref_px = float(sig_bar.close) if sig_bar is not None else series.closes[bar_idx]
    worst_px = _compute_collar_worst_limit(plan_item, ref_px, _cycle_fallback_atr(series, plan_item, bar_idx, ref_px))
    return _resolve_cycle_exec_breach(cyc, series, (bar_idx, next_idx), side, worst_px)


def _unfilled_spawn_key(ord_obj: object, filled_spawns: set[str], seen_unfilled: set[str]) -> str | None:
    if _is_filled(ord_obj) or _is_denied(ord_obj) or bool(getattr(ord_obj, "is_reduce_only", False)):
        return None
    skey = _spawn_key(ord_obj)
    if skey and (skey in filled_spawns or skey in seen_unfilled):
        return None
    if skey:
        seen_unfilled.add(skey)
    return skey or "__anon__"


def _count_unfilled_winning_spawns(orders: Sequence[object], plan_item: PlanItemContract, series: _BarSeriesContext, filled_spawns: set[str]) -> int:
    seen_unfilled: set[str] = set()
    fast_win, side = max(2, int(plan_item.strategy_config.fast_window)), plan_item.risk_envelope.side
    extra_missed = 0
    for o in orders:
        if _unfilled_spawn_key(o, filled_spawns, seen_unfilled) is None:
            continue
        ord_ts = int(getattr(o, "ts_init", 0) or 0)
        ord_idx, _ = _locate_cycle_indices(series.primary_bars, ord_ts, 0)
        horizon_idx = min(len(series.primary_bars) - 1, ord_idx + fast_win)
        ord_bar = series.inst_bar_by_ts.get(ord_ts)
        entry_ref = float(ord_bar.close) if ord_bar is not None else series.closes[ord_idx]
        if ((series.closes[horizon_idx] - entry_ref) if side == PlanSide.LONG else (entry_ref - series.closes[horizon_idx])) > 0.0:
            extra_missed += 1
    return extra_missed


def _group_primary_spawns(orders: Sequence[object], primary_inst: str) -> dict[str, list[object]]:
    spawns: dict[str, list[object]] = {}
    for o in orders:
        if not bool(getattr(o, "is_reduce_only", False)) and str(getattr(o, "instrument_id", "")) == primary_inst:
            if skey := _spawn_key(o):
                spawns.setdefault(skey, []).append(o)
    return spawns


def _build_missed_fill_result(baseline_metrics: IsomorphicBacktestMetrics, counts: tuple[float, float], positive_gate: bool, max_rate: float, meta: tuple[Decimal, str, str]) -> StressExperimentResult:
    missed, total = counts
    missed_rate = (float(missed) / float(total)) if total > 0.0 else 1.0
    passed = positive_gate and missed_rate <= max_rate + 1e-9
    collar_atr, label, thresh_desc = meta
    m_str = f"{int(missed)}" if float(missed).is_integer() else f"{missed:.2f}"
    t_str = f"{int(total)}" if float(total).is_integer() else f"{total:.2f}"
    prefix = f"{label} missed_fill_rate={missed_rate:.4f} <= {max_rate:.2f}" if passed else f"FAILED {label.lower()} missed-fill stress: missed_fill_rate={missed_rate:.4f} > {max_rate:.2f}"
    return StressExperimentResult(
        experiment_name="limit_collar_missed_fill_stress", passed=passed, metrics=baseline_metrics, threshold_description=thresh_desc,
        observed_value=missed_rate, reason=f"{prefix} (missed={m_str}/{t_str}, collar_atr={collar_atr})",
    )


def _collect_filled_spawns(orders: Sequence[object]) -> set[str]:
    out: set[str] = set()
    for o in orders:
        if not bool(getattr(o, "is_reduce_only", False)) and _is_filled(o):
            for attr in ("exec_spawn_id", "client_order_id"):
                if val := str(getattr(o, attr, "") or ""):
                    out.add(val)
    return out


class LimitCollarMissedFillEvaluator:
    """Evaluates Marketable Limit Collar missed-fill rate against `max_missed_fill_rate`."""

    def __init__(self, max_missed_fill_rate: float) -> None:
        self._max_missed_fill_rate = float(max_missed_fill_rate)

    def evaluate_alpha_swing(self, plan_item: PlanItemContract, bars: Sequence[Bar], baseline_metrics: IsomorphicBacktestMetrics, orders: Sequence[object]) -> StressExperimentResult:
        """Evaluate opening entry fill reliability for `ALPHA_SWING_EXECUTION`."""
        primary_inst = plan_item.strategy_config.instrument_id
        primary_bars = sort_bars_deterministic(filter_primary_bars(bars, plan_item))
        bar_by_ts = {int(b.ts_init): b for b in primary_bars if str(b.bar_type.instrument_id) == primary_inst}
        spawns = _group_primary_spawns(orders, primary_inst)
        plan_qty = max(0.0, float(plan_item.risk_envelope.target_qty))
        ratios = [_spawn_valid_fill_ratio(so, plan_qty, plan_item, primary_bars, bar_by_ts) for so in spawns.values()]
        filled_weight, missed_weight = sum(ratios), sum(1.0 - r for r in ratios)
        return _build_missed_fill_result(baseline_metrics, (missed_weight, float(len(spawns))), filled_weight > 0.0, self._max_missed_fill_rate, (plan_item.risk_envelope.collar.limit_collar_atr, "ALPHA_SWING limit collar", f"filled_weight > 0 and opening_entry_missed_fill_rate <= {self._max_missed_fill_rate:.2f}"))

    def evaluate_standard(self, plan_item: PlanItemContract, bars: Sequence[Bar], baseline_metrics: IsomorphicBacktestMetrics, trade_cycles: Sequence[TradeCycleRecord], orders: Sequence[object]) -> StressExperimentResult:
        """Evaluate whether `plan_item.risk_envelope.collar` misses <= threshold of winning signals."""
        series = _build_bar_series_context(bars, plan_item)
        orders_by_cid = {cid: o for o in orders if (cid := str(getattr(o, "client_order_id", "") or ""))}
        winning_cycles = [c for c in trade_cycles if c.net_pnl_usd > 0.0]
        missed = sum(1 for c in winning_cycles if _is_winning_cycle_missed(c, plan_item, series, orders_by_cid))
        extra = _count_unfilled_winning_spawns(orders, plan_item, series, _collect_filled_spawns(orders))
        total_winners = len(winning_cycles) + extra
        return _build_missed_fill_result(baseline_metrics, (float(missed + extra), float(total_winners)), total_winners > 0, self._max_missed_fill_rate, (plan_item.risk_envelope.collar.limit_collar_atr, "Limit collar", f"winning_signals > 0 and missed_fill_rate <= {self._max_missed_fill_rate:.2f}"))
