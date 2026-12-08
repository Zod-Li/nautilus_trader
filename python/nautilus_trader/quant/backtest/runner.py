"""Isomorphic `BacktestEngine` runner and Walk-Forward evaluator (`W2-09`)."""

from __future__ import annotations

import json
import math
import os
from datetime import date
from typing import Mapping
from typing import Sequence
from urllib.error import URLError
from urllib.parse import quote
from urllib.parse import urlencode
from urllib.request import urlopen

from market_data_service.contracts import CalendarServiceUnavailableError
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import resolve_fee_policy

from nautilus_trader.adapters.datainfra import DataInfraCatalog
from nautilus_trader.adapters.datainfra import DataInfraConfig
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.common import LoggerConfig
from nautilus_trader.common import LogLevel
from nautilus_trader.execution import DefaultFillModel
from nautilus_trader.execution import FillModel
from nautilus_trader.execution import StaticLatencyModel
from nautilus_trader.model import AccountType
from nautilus_trader.model import Bar
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import Venue
from nautilus_trader.quant.backtest.bar_utils import TIMEFRAME_STEP_NS
from nautilus_trader.quant.backtest.bar_utils import bar_step_ns
from nautilus_trader.quant.backtest.bar_utils import bind_held_session_hydrator_for_bars
from nautilus_trader.quant.backtest.bar_utils import build_parity_plan_items
from nautilus_trader.quant.backtest.bar_utils import clone_bar_with_prices
from nautilus_trader.quant.backtest.bar_utils import compute_rth_bar_close_ns
from nautilus_trader.quant.backtest.bar_utils import create_default_equity
from nautilus_trader.quant.backtest.bar_utils import extract_dual_track_extremes
from nautilus_trader.quant.backtest.bar_utils import filter_primary_bars
from nautilus_trader.quant.backtest.bar_utils import get_shared_rth_calendar
from nautilus_trader.quant.backtest.bar_utils import normalize_bars_for_parity
from nautilus_trader.quant.backtest.bar_utils import ny_date_from_ts_ns
from nautilus_trader.quant.backtest.bar_utils import resolve_trading_date_from_bars
from nautilus_trader.quant.backtest.bar_utils import sort_bars_deterministic
from nautilus_trader.quant.backtest.metrics import BacktestMetricsExtractor
from nautilus_trader.quant.backtest.metrics import MetricsExtractionContext
from nautilus_trader.quant.backtest.metrics import is_engine_slippage_active
from nautilus_trader.quant.backtest.reanchor_adapter import build_backtest_plan_gate
from nautilus_trader.quant.backtest.reanchor_adapter import resolve_reanchor_mode
from nautilus_trader.quant.backtest.requests import BacktestBarInputs
from nautilus_trader.quant.backtest.requests import BacktestConfigurationError
from nautilus_trader.quant.backtest.requests import BacktestProtectiveStopPolicy
from nautilus_trader.quant.backtest.requests import BacktestRunArtifacts
from nautilus_trader.quant.backtest.requests import BacktestRunnerConfig
from nautilus_trader.quant.backtest.requests import BacktestRunRequest
from nautilus_trader.quant.backtest.requests import HistoricalDataLoadRequest
from nautilus_trader.quant.backtest.requests import IsomorphicBacktestMetrics
from nautilus_trader.quant.backtest.requests import LoadedHistoricalBundle
from nautilus_trader.quant.backtest.requests import MultiCycleReanchorMode
from nautilus_trader.quant.backtest.requests import OrderSubmissionMode
from nautilus_trader.quant.backtest.requests import WalkForwardRequest
from nautilus_trader.quant.backtest.requests import WalkForwardSummary
from nautilus_trader.quant.backtest.telemetry_bridge import BacktestTelemetryWiring
from nautilus_trader.quant.contracts.execution_seams import ReentryLifecyclePolicy
from nautilus_trader.quant.contracts.models import PlanItemContract
from nautilus_trader.quant.execution_algorithms.friction import BrokerProfileFeeModel
from nautilus_trader.quant.strategies.base import OrderPricingMode
from nautilus_trader.quant.strategies.base import StrategyContractBuildOptions
from nautilus_trader.quant.strategies.base import StrategyProtectiveStopPolicy
from nautilus_trader.quant.strategies.base import format_datainfra_bar_type
from nautilus_trader.quant.strategies.registry import instantiate_strategy_from_contract
from nautilus_trader.risk import RiskEngineConfig


def _first_env(*keys: str, default: str = "") -> str:
    for key in keys:
        if val := os.environ.get(key, "").strip():
            return val
    return default


def _build_contract_options(request: BacktestRunRequest, cloned_primary: PlanItemContract) -> StrategyContractBuildOptions:
    resolved_reanchor = resolve_reanchor_mode(request.reanchor_mode, cloned_primary)
    reentry_pol = (
        ReentryLifecyclePolicy.SINGLE_CYCLE_LOCKED
        if resolved_reanchor is MultiCycleReanchorMode.SINGLE_CYCLE_STRICT
        else ReentryLifecyclePolicy.MULTI_CYCLE_REANCHOR
    )
    return StrategyContractBuildOptions(
        pricing_mode=(OrderPricingMode.COLLARED_LIMIT if request.submission_mode is OrderSubmissionMode.COLLARED_LIMIT else OrderPricingMode.MARKET_NO_COLLAR),
        stop_policy=(StrategyProtectiveStopPolicy.REQUIRED if request.stop_policy is BacktestProtectiveStopPolicy.ATTACH_ON_ENTRY else StrategyProtectiveStopPolicy.DISABLED),
        execution_delay_bars=request.friction.execution_delay_bars,
        reentry_policy=reentry_pol,
    )


def _resolve_venue(plan_item: PlanItemContract, default_venue: str) -> str:
    inst_id = plan_item.strategy_config.instrument_id
    return inst_id.rsplit(".", 1)[1].strip().upper() if "." in inst_id else default_venue


def _apply_dual_track_bar_overrides(
    bar_list: list[Bar], raw_by_key: Mapping[object, tuple[float, float]], has_raw_divergence: bool,
) -> list[Bar]:
    if not has_raw_divergence:
        return bar_list
    out: list[Bar] = []
    for b in bar_list:
        b_ts = int(b.ts_init)
        b_key = (str(b.bar_type), b_ts)
        r_pair = raw_by_key.get(b_key) or raw_by_key.get(b_ts)
        out.append(
            b if r_pair is None else clone_bar_with_prices(
                b, (float(b.open), max(float(b.high), r_pair[0]), min(float(b.low), r_pair[1]), float(b.close)), ts_pair=(b_ts, b_ts),
            )
        )
    return sort_bars_deterministic(out)


def _build_engine(items_to_lock: Sequence[PlanItemContract], system_config: SystemConfig | None) -> BacktestEngine:
    sys_cfg = system_config or SystemConfig()
    max_slices = max(1, max(int(getattr(it.execution_spec, "num_slices", 4) or 4) for it in items_to_lock))
    max_pos = max(1, int(getattr(sys_cfg.admission, "max_new_positions_per_day", 2) or 2))
    submit_limit = max(30, len(items_to_lock) * max_slices * max_pos * 2)
    modify_limit = max(submit_limit, len(items_to_lock) * max_slices * max_pos * 4)
    risk_cfg = RiskEngineConfig(
        max_notional_per_order=None, max_order_submit_rate=f"{submit_limit}/00:01:00", max_order_modify_rate=f"{modify_limit}/00:01:00",
    )
    return BacktestEngine(
        BacktestEngineConfig(
            bypass_logging=True, run_analysis=False,
            logging=LoggerConfig(stdout_level=LogLevel.ERROR, bypass_logging=True, print_config=False),
            risk_engine=risk_cfg,
        )
    )


def _parse_clickhouse_raw_rows(raw_text: str) -> tuple[list[tuple[str, int, int, float, float]], list[date]]:
    parsed: list[tuple[str, int, int, float, float]] = []
    row_dates: list[date] = []
    for raw_line in raw_text.splitlines():
        if not (line := raw_line.strip()):
            continue
        row = json.loads(line)
        tf_val = str(row.get("timeframe") or "").strip().lower()
        step_ns = TIMEFRAME_STEP_NS.get(tf_val)
        open_ns = int(row.get("ts_ns") or 0)
        if step_ns is None or open_ns <= 0:
            continue
        parsed.append((tf_val, step_ns, open_ns, float(row.get("raw_h") or 0.0), float(row.get("raw_l") or 0.0)))
        row_dates.append(ny_date_from_ts_ns(open_ns))
    return parsed, row_dates


def _build_ch_raw_url(ch_url: str, sym_clean: str, clean_tfs: Sequence[str], bounds: tuple[int | None, int | None]) -> str:
    clauses = ["symbol = {sym:String}", "has(splitByChar(',', {tfs_csv:String}), timeframe)", "market_session = 'REG'"]
    ch_params: dict[str, str] = {"param_sym": sym_clean, "param_tfs_csv": ",".join(clean_tfs)}
    for param_key, col_op, raw_ts in (("param_start_ns", ">=", bounds[0]), ("param_end_ns", "<=", bounds[1])):
        if raw_ts is not None and int(raw_ts) > 0:
            clauses.append(f"bar_start_time {col_op} fromUnixTimestamp64Nano(toInt64({{{param_key[6:]}:Int64}}))")
            ch_params[param_key] = str(int(raw_ts))
    sql = (
        "SELECT timeframe, toUnixTimestamp64Nano(toDateTime64(bar_start_time, 9, 'UTC')) AS ts_ns, "
        f"toFloat64(adj_unclipped_high) AS raw_h, toFloat64(adj_unclipped_low) AS raw_l FROM v_quant_bars WHERE {' AND '.join(clauses)} FORMAT JSONEachRow"
    )
    return f"{ch_url.rstrip('/')}{'&' if '?' in ch_url else '?'}query={quote(sql)}&{urlencode(ch_params)}"


def _collect_ch_raw_maps(
    parsed: Sequence[tuple[str, int, int, float, float]], sym_clean: str, venue: str, cal: object,
) -> tuple[dict[tuple[str, int], float], dict[tuple[str, int], float]]:
    raw_hi: dict[tuple[str, int], float] = {}
    raw_lo: dict[tuple[str, int], float] = {}
    for tf_val, step_ns, open_ns, rh_val, rl_val in parsed:
        close_ns = compute_rth_bar_close_ns(open_ns, step_ns, calendar=cal)  # type: ignore[arg-type]
        bt_key = str(format_datainfra_bar_type(f"{sym_clean}.{venue}", tf_val))
        if math.isfinite(rh_val) and rh_val > 0.0:
            raw_hi[(bt_key, close_ns)] = rh_val
        if math.isfinite(rl_val) and rl_val > 0.0:
            raw_lo[(bt_key, close_ns)] = rl_val
    return raw_hi, raw_lo


def _resolve_ch_query_inputs(
    datainfra_config: DataInfraConfig, symbol: str, timeframes: Sequence[str],
) -> tuple[str, str, list[str], str | None] | None:
    ch_url = str(getattr(datainfra_config, "clickhouse_url", "") or "").strip()
    sym_clean = str(symbol).strip().upper()
    clean_tfs = [str(t).strip().lower() for t in timeframes if str(t).strip()]
    if not ch_url.startswith(("http://", "https://")) or not sym_clean or not clean_tfs:
        return None
    cal_url = str(getattr(datainfra_config, "calendar_service_url", "") or "").strip() or None
    return ch_url, sym_clean, clean_tfs, cal_url


def _load_clickhouse_raw_extremes(
    datainfra_config: DataInfraConfig, symbol: str, venue: str, timeframes: Sequence[str], bounds: tuple[int | None, int | None],
) -> tuple[dict[tuple[str, int], float], dict[tuple[str, int], float]]:
    if (inputs := _resolve_ch_query_inputs(datainfra_config, symbol, timeframes)) is None:
        return {}, {}
    ch_url, sym_clean, clean_tfs, cal_url = inputs
    url = _build_ch_raw_url(ch_url, sym_clean, clean_tfs, bounds)
    cal = get_shared_rth_calendar(cal_url)
    try:
        with urlopen(url, timeout=2.0) as resp:
            parsed, row_dates = _parse_clickhouse_raw_rows(resp.read().decode("utf-8", errors="ignore"))
        if row_dates:
            cal.prefetch_window(min(row_dates), max(row_dates))
        return _collect_ch_raw_maps(parsed, sym_clean, venue, cal)
    except (URLError, OSError, ValueError, TypeError, CalendarServiceUnavailableError):
        return {}, {}


def _query_dual_bars(
    catalog: DataInfraCatalog, plan_item: PlanItemContract, venue: str, bounds: tuple[int | None, int | None],
) -> tuple[tuple[Bar, ...], list[str]]:
    symbols = [plan_item.symbol]
    tf_norm = (plan_item.strategy_config.bar_timeframe or "15m").strip().lower()
    dedup: dict[tuple[str, int], Bar] = {}
    for b in catalog.query_bars(symbols, start_ts_ns=bounds[0], end_ts_ns=bounds[1], timeframe=plan_item.strategy_config.bar_timeframe, adjustment="adjusted", market_session="REG", venue=venue) or ():
        dedup[(str(b.bar_type), int(b.ts_init))] = b
    if tf_norm != "1m":
        for b in catalog.query_bars(symbols, start_ts_ns=bounds[0], end_ts_ns=bounds[1], timeframe="1m", adjustment="adjusted", market_session="REG", venue=venue) or ():
            if bar_step_ns(b) == 60_000_000_000:
                dedup[(str(b.bar_type), int(b.ts_init))] = b
    return tuple(sort_bars_deterministic(list(dedup.values()))), ([tf_norm] if tf_norm == "1m" else [tf_norm, "1m"])


def _merge_override_map(
    base_map: Mapping[tuple[str, int], float],
    override_map: Mapping[int | tuple[str, int], float] | None,
) -> Mapping[object, float]:
    if not override_map:
        return dict(base_map)
    return {**base_map, **dict(override_map)}


def _resolve_in_memory_equities(request: BacktestRunRequest, bar_list: Sequence[Bar], venue_str: str) -> list[Equity]:
    if request.inputs.equities is not None:
        return list(request.inputs.equities)
    ref_px = float(request.plan_item.risk_envelope.reference_price or 0.0)
    if ref_px <= 0.0 and bar_list:
        ref_px = float(bar_list[0].close)
    return [create_default_equity(request.plan_item.symbol, venue_str, ref_price=ref_px)]


def _populate_engine_data(
    engine: BacktestEngine,
    strategy: object,
    quotes: Sequence[QuoteTick],
    statuses: Sequence[InstrumentStatus],
    engine_bars: Sequence[Bar],
) -> None:
    engine.add_strategy(strategy)  # type: ignore[arg-type]
    if statuses:
        engine.add_data(sorted(statuses, key=lambda s: s.ts_init))
    if quotes:
        engine.add_data(sorted(quotes, key=lambda q: q.ts_init))
    engine.add_data(list(engine_bars))


class IsomorphicBacktestRunner:
    """5-axis isomorphic `BacktestEngine` runner (`<= 480 LOC`)."""

    def __init__(self, config: BacktestRunnerConfig) -> None:
        self._config = config
        self._last_run_artifacts = BacktestRunArtifacts()
        self._metrics_extractor = BacktestMetricsExtractor()

    @property
    def config(self) -> BacktestRunnerConfig:
        """Return immutable runner configuration."""
        return self._config

    @property
    def starting_capital_usd(self) -> object:
        """Return configured starting capital in USD."""
        return self._config.starting_capital_usd

    @property
    def last_run_artifacts(self) -> BacktestRunArtifacts:
        """Return immutable run artifacts from the most recent `run_backtest` execution."""
        return self._last_run_artifacts

    def load_historical_data(self, request: HistoricalDataLoadRequest) -> LoadedHistoricalBundle:
        """Load instruments, dual-stream bars (`15m` + `1m`), quotes, and statuses from `DataInfraCatalog`."""
        if self._config.datainfra_config is None:
            raise BacktestConfigurationError("DataInfraConfig is required to load historical data from DataInfraCatalog")
        catalog: DataInfraCatalog | None = DataInfraCatalog(self._config.datainfra_config)
        try:
            plan_item = request.plan_item
            symbols = [plan_item.symbol]
            venue = plan_item.venue or self._config.venue_name
            equities = tuple(catalog.register_equity(sym, venue=venue, lot_size=1) for sym in symbols)
            bounds = (request.start_ns, request.end_ns)
            bars, tfs = _query_dual_bars(catalog, plan_item, venue, bounds)
            hi_map, lo_map = _load_clickhouse_raw_extremes(self._config.datainfra_config, plan_item.symbol, venue, tfs, bounds)
            quotes = tuple(catalog.query_quotes(symbols, start_ts_ns=bounds[0], end_ts_ns=bounds[1], venue=venue)) if request.load_quotes else ()
            statuses = tuple(catalog.query_statuses(symbols, start_ts_ns=bounds[0], end_ts_ns=bounds[1], venue=venue)) if request.load_statuses else ()
            return LoadedHistoricalBundle(equities=equities, bars=bars, quotes=quotes, statuses=statuses, raw_high_by_key=hi_map, raw_low_by_key=lo_map)
        finally:
            catalog = None

    def _resolve_inputs(
        self, request: BacktestRunRequest, venue_str: str,
    ) -> tuple[list[Equity], list[Bar], list[QuoteTick], list[InstrumentStatus], Mapping[object, float] | None, Mapping[object, float] | None]:
        inp = request.inputs
        if inp.bars is not None:
            bar_list = list(inp.bars)
            return _resolve_in_memory_equities(request, bar_list, venue_str), bar_list, list(inp.quotes or ()), list(inp.statuses or ()), inp.raw_high_by_ts_ns, inp.raw_low_by_ts_ns
        bundle = self.load_historical_data(HistoricalDataLoadRequest(plan_item=request.plan_item, start_ns=inp.start_ns, end_ns=inp.end_ns))
        return (
            list(bundle.equities if inp.equities is None else inp.equities),
            list(bundle.bars),
            list(bundle.quotes if inp.quotes is None else inp.quotes),
            list(bundle.statuses if inp.statuses is None else inp.statuses),
            _merge_override_map(bundle.raw_high_by_key, inp.raw_high_by_ts_ns),
            _merge_override_map(bundle.raw_low_by_key, inp.raw_low_by_ts_ns),
        )

    def _add_venue_and_instruments(
        self, engine: BacktestEngine, venue_str: str, equities: Sequence[Equity], fill_model: FillModel, fee_multiplier: float,
    ) -> None:
        fee_policy = resolve_fee_policy(self._config.fee_profile.broker_profile, self._config.fee_profile.fee_schedule)
        fee_model = BrokerProfileFeeModel(fee_policy, fee_multiplier=max(0.0, float(fee_multiplier)))
        lp = self._config.latency_profile
        latency_model = StaticLatencyModel(
            base_latency_nanos=lp.base_latency_nanos, insert_latency_nanos=lp.insert_latency_nanos,
            update_latency_nanos=lp.update_latency_nanos, cancel_latency_nanos=lp.cancel_latency_nanos,
        )
        engine.add_venue(
            venue=Venue(venue_str), oms_type=OmsType.NETTING, account_type=AccountType.MARGIN,
            starting_balances=[Money.from_str(f"{self._config.starting_capital_usd:.2f} USD")],
            base_currency=Currency.from_str("USD"), fill_model=fill_model, fee_model=fee_model,
            latency_model=latency_model, reject_stop_orders=True,
        )
        for eq in equities:
            engine.add_instrument(eq)

    def _wire_strategy(
        self, request: BacktestRunRequest, cloned_primary: PlanItemContract, telemetry_actor: object,
        engine_bars: Sequence[Bar], dual_track: tuple[Mapping[object, tuple[float, float]], Mapping[object, tuple[float, float]], bool],
    ) -> object:
        opts = _build_contract_options(request, cloned_primary)
        strategy = instantiate_strategy_from_contract(cloned_primary, options=opts)
        strategy.bind_telemetry_actor(telemetry_actor)  # type: ignore[attr-defined]
        strategy.set_reentry_lifecycle_policy(opts.reentry_policy)  # type: ignore[attr-defined]
        bind_held_session_hydrator_for_bars(strategy, engine_bars)
        if dual_track[2] and hasattr(strategy, "bind_dual_track_bar_extremes"):
            strategy.bind_dual_track_bar_extremes(cleaned_by_ts_ns=dual_track[0], raw_by_ts_ns=dual_track[1])  # type: ignore[attr-defined]
        if request.inputs.warmup_bars:
            strategy.warmup_historical_bars(normalize_bars_for_parity(list(request.inputs.warmup_bars)))  # type: ignore[attr-defined]
        return strategy

    def run_backtest(self, request: BacktestRunRequest) -> IsomorphicBacktestMetrics:
        """Execute a 5-axis isomorphic backtest in `BacktestEngine`."""
        venue_str = _resolve_venue(request.plan_item, self._config.venue_name)
        equities, bar_list, quotes, statuses, eff_hi, eff_lo = self._resolve_inputs(request, venue_str)
        if not bar_list:
            raise BacktestConfigurationError(f"Cannot run backtest for {request.plan_item.symbol}: bar list is empty")
        cleaned_map, raw_map, has_div = extract_dual_track_extremes(bar_list, raw_bars=request.inputs.raw_bars, raw_low_by_ts_ns=eff_lo, raw_high_by_ts_ns=eff_hi)
        bar_list = normalize_bars_for_parity(bar_list)
        engine_bars = _apply_dual_track_bar_overrides(bar_list, raw_map, has_div)
        items_to_lock = build_parity_plan_items(request.plan_item, venue_str)
        cloned_primary = items_to_lock[0]
        engine = _build_engine(items_to_lock, self._config.system_config)
        wiring: BacktestTelemetryWiring | None = None
        strategy: object | None = None
        try:
            fill_model = request.friction.fill_model or DefaultFillModel(prob_fill_on_limit=1.0, prob_slippage=0.0)
            self._add_venue_and_instruments(engine, venue_str, equities, fill_model, request.friction.fee_multiplier)
            gate = build_backtest_plan_gate(resolve_trading_date_from_bars(bar_list, fallback=request.trading_date), items_to_lock, request.reanchor_mode, cloned_primary)
            wiring = BacktestTelemetryWiring.attach_to_engine(engine, gate, cloned_primary, self._config, request.stop_policy)
            strategy = self._wire_strategy(request, cloned_primary, wiring.telemetry_actor, engine_bars, (cleaned_map, raw_map, has_div))
            _populate_engine_data(engine, strategy, quotes, statuses, engine_bars)
            engine.run()
            gate.flush_rust_mutations(1024)
            eff_trials = request.effective_trials if request.effective_trials is not None else self._config.effective_trials
            ctx = MetricsExtractionContext(
                plan_item=cloned_primary, bars=tuple(bar_list), quotes=tuple(quotes), starting_capital_usd=float(self._config.starting_capital_usd),
                slippage_multiplier=request.friction.slippage_multiplier, effective_trials=eff_trials, engine_slippage_active=is_engine_slippage_active(fill_model),
                market_impact_spec=self._config.market_impact_spec, explicit_half_spread_bps=self._config.explicit_half_spread_bps,
                explicit_impact_y=self._config.explicit_impact_y, walk_forward=request.walk_forward,
            )
            metrics, artifacts = self._metrics_extractor.extract(engine, gate, ctx)
            self._last_run_artifacts = artifacts
            return metrics
        finally:
            if strategy is not None and hasattr(strategy, "release_runtime_handles"):
                strategy.release_runtime_handles()  # type: ignore[attr-defined]
            if wiring is not None:
                wiring.release()
            engine.dispose()

    def _resolve_wf_bars(self, request: WalkForwardRequest) -> tuple[list[Bar], Sequence[Equity] | None]:
        if request.bars is not None:
            return sort_bars_deterministic(request.bars), (list(request.equities) if request.equities is not None else None)
        bundle = self.load_historical_data(HistoricalDataLoadRequest(plan_item=request.plan_item))
        return sort_bars_deterministic(bundle.bars), bundle.equities

    def _split_wf_windows(
        self, request: WalkForwardRequest, bar_list: Sequence[Bar], primary_bars: Sequence[Bar],
    ) -> tuple[int, list[Bar], list[Bar], list[Bar]]:
        min_req = request.plan_item.strategy_config.lookback_window + 2
        if len(primary_bars) < min_req + 4:
            raise BacktestConfigurationError(f"Walk-forward requires at least {min_req + 4} primary bars, got {len(primary_bars)}")
        split_idx = max(min_req, min(len(primary_bars) - 2, int(round(len(primary_bars) * request.in_sample_ratio))))
        split_ts = primary_bars[split_idx].ts_init
        warmup_n = int(request.plan_item.strategy_config.lookback_window) + int(request.plan_item.strategy_config.slow_window)
        warmup_ts = primary_bars[max(0, split_idx - warmup_n)].ts_init
        return (
            split_idx,
            [b for b in bar_list if b.ts_init < split_ts],
            [b for b in bar_list if warmup_ts <= b.ts_init < split_ts],
            [b for b in bar_list if b.ts_init >= split_ts],
        )

    def run_walk_forward(self, request: WalkForwardRequest) -> IsomorphicBacktestMetrics:
        """Run Walk-Forward In-Sample (IS) and Out-of-Sample (OOS) validation plus full-window backtest."""
        if not (0.20 <= request.in_sample_ratio <= 0.90):
            raise BacktestConfigurationError(f"in_sample_ratio must be in [0.20, 0.90], got {request.in_sample_ratio}")
        bar_list, equity_list = self._resolve_wf_bars(request)
        primary_bars = filter_primary_bars(bar_list, request.plan_item)
        split_idx, is_bars, oos_warmup, oos_bars = self._split_wf_windows(request, bar_list, primary_bars)
        is_m = self.run_backtest(BacktestRunRequest(plan_item=request.plan_item, inputs=BacktestBarInputs(bars=is_bars, equities=equity_list), submission_mode=request.submission_mode, stop_policy=request.stop_policy, trading_date=resolve_trading_date_from_bars(is_bars), effective_trials=request.effective_trials))
        oos_m = self.run_backtest(BacktestRunRequest(plan_item=request.plan_item, inputs=BacktestBarInputs(bars=oos_bars, warmup_bars=oos_warmup, equities=equity_list), submission_mode=request.submission_mode, stop_policy=request.stop_policy, trading_date=resolve_trading_date_from_bars(oos_bars), effective_trials=request.effective_trials))
        retention = oos_m.sharpe_ratio / is_m.sharpe_ratio if abs(is_m.sharpe_ratio) > 1e-6 else (1.0 if oos_m.sharpe_ratio >= 0.0 else 0.0)
        wf_summary = WalkForwardSummary(
            in_sample_bars=split_idx, out_of_sample_bars=len(primary_bars) - split_idx,
            in_sample_sharpe=is_m.sharpe_ratio, out_of_sample_sharpe=oos_m.sharpe_ratio,
            out_of_sample_dsr=oos_m.per_period_dsr, in_sample_net_pnl_usd=is_m.net_pnl_usd,
            out_of_sample_net_pnl_usd=oos_m.net_pnl_usd, out_of_sample_max_drawdown_pct=oos_m.max_drawdown_pct, retention_ratio=retention,
        )
        return self.run_backtest(BacktestRunRequest(plan_item=request.plan_item, inputs=BacktestBarInputs(bars=bar_list, equities=equity_list), submission_mode=request.submission_mode, stop_policy=request.stop_policy, trading_date=resolve_trading_date_from_bars(bar_list), walk_forward=wf_summary, effective_trials=request.effective_trials))


def build_datainfra_config_from_env() -> DataInfraConfig:
    """Construct `DataInfraConfig` from container environment variables."""
    ch_url = _first_env("DATAINFRA_CLICKHOUSE_URL", "CLICKHOUSE_URL", "CLICKHOUSE_HTTP_URL")
    ch_user = _first_env("DATAINFRA_CLICKHOUSE_USER", "CLICKHOUSE_USER", "CH_USER")
    ch_pw = _first_env("DATAINFRA_CLICKHOUSE_PASSWORD", "CLICKHOUSE_PASSWORD", "CH_PASSWORD")
    if not ch_url:
        ch_host = os.environ.get("CH_HOST", "127.0.0.1").strip()
        ch_port = _first_env("CH_HTTP_PORT", "CH_PORT", default="8123")
        ch_url = f"http://{ch_host}:{ch_port}/?user={quote(ch_user)}&password={quote(ch_pw)}" if ch_user else f"http://{ch_host}:{ch_port}"
    elif ch_user and "user=" not in ch_url and "@" not in ch_url:
        ch_url = f"{ch_url}{'&' if '?' in ch_url else '?'}user={quote(ch_user)}&password={quote(ch_pw)}"
    ch_db = _first_env("DATAINFRA_CLICKHOUSE_DATABASE", "CLICKHOUSE_DATABASE", "CH_DB", default="quant_market_data")
    brokers_raw = _first_env("DATAINFRA_KAFKA_BROKERS", "KAFKA_BROKERS", default="127.0.0.1:9092")
    return DataInfraConfig(
        clickhouse_url=ch_url, clickhouse_database=ch_db,
        kafka_brokers=[b.strip() for b in brokers_raw.split(",") if b.strip()],
        kafka_group_id=os.environ.get("KAFKA_GROUP_ID", "nautilus-mcp-service"),
        calendar_service_url=_first_env("DATAINFRA_CALENDAR_SERVICE_URL", "CALENDAR_SERVICE_URL", default="http://127.0.0.1:8012"),
        default_venue=_first_env("DATAINFRA_DEFAULT_VENUE", "DEFAULT_VENUE", default="ALPACA").upper(),
    )
