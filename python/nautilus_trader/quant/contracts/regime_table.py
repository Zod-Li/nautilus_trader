"""Read-only Layer 2 regime parameter table & 3x2 bucket classification contracts (`W1-07`)."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

import psycopg2
from quant_kernel.contracts import SystemConfig
from quant_kernel.contracts import resolve_database_dsn

from nautilus_trader.quant.contracts.models import ArchetypeStrategyConfig
from nautilus_trader.quant.contracts.models import ExecutionSpec
from nautilus_trader.quant.contracts.models import MarketableLimitCollar
from nautilus_trader.quant.contracts.models import StrategyArchetypeId


MIN_POOLED_REGIME_SAMPLE_TRADES: int = 100
VOL_BUCKET_LOWER_TERTILE: float = 1.0 / 3.0
VOL_BUCKET_UPPER_TERTILE: float = 2.0 / 3.0
LIQ_BUCKET_MEDIAN_QUANTILE: float = 0.50
MAX_LIMIT_COLLAR_MISSED_FILL_RATE: float = 0.35
_QCAL_PENDING_STYLE_PREFIX: str = "QCAL_PENDING:"
_QCAL_SNAPSHOT_STYLE_PREFIX: str = "QCAL_SNAPSHOT:"

REGIME_TABLE_SELECT_SQL_COLS: str = (
    "vol_bucket, liq_bucket, dominant_style, archetype_id, bar_timeframe, "
    "lookback_window, fast_window, slow_window, entry_quantile_threshold, "
    "exit_quantile_threshold, atr_stop_multiplier, limit_collar_atr_mult, "
    "pooled_sample_trades, pooled_sharpe, pooled_dsr, stress_passed, "
    "stress_missed_fill_rate, stress_report_json, calibrated_at, "
    "limit_collar_pct, pooled_expectancy_r, is_active, strategy_config_json"
)


class VolBucket(StrEnum):
    """3-tier composite volatility regime bucket."""

    LOW_VOL = "LOW_VOL"
    MID_VOL = "MID_VOL"
    HIGH_VOL = "HIGH_VOL"


class LiqBucket(StrEnum):
    """2-tier liquidity & microstructure spread regime bucket."""

    HIGH_LIQ_TIGHT_SPREAD = "HIGH_LIQ_TIGHT_SPREAD"
    LOW_LIQ_WIDE_SPREAD = "LOW_LIQ_WIDE_SPREAD"


class RegimeTableReadScope(StrEnum):
    """Read scope selector for `FrozenRegimeParamTable.list_records`."""

    ACTIVE_ONLY = "ACTIVE_ONLY"
    ALL_NON_STAGING = "ALL_NON_STAGING"


_STYLE_TO_ARCHETYPE: dict[str, StrategyArchetypeId] = {
    "TREND_MOMENTUM": StrategyArchetypeId.TREND_MOMENTUM,
    "MOMENTUM": StrategyArchetypeId.TREND_MOMENTUM,
    "TREND": StrategyArchetypeId.TREND_MOMENTUM,
    "VOLATILITY_BREAKOUT": StrategyArchetypeId.VOLATILITY_BREAKOUT,
    "VOL_BREAKOUT": StrategyArchetypeId.VOLATILITY_BREAKOUT,
    "BREAKOUT": StrategyArchetypeId.VOLATILITY_BREAKOUT,
    "VOLATILITY": StrategyArchetypeId.VOLATILITY_BREAKOUT,
    "MEAN_REVERSION": StrategyArchetypeId.MEAN_REVERSION,
    "REVERSAL": StrategyArchetypeId.MEAN_REVERSION,
    "MEAN_REV": StrategyArchetypeId.MEAN_REVERSION,
    "ALPHA_SWING_EXECUTION": StrategyArchetypeId.ALPHA_SWING_EXECUTION,
    "ALPHA_SWING": StrategyArchetypeId.ALPHA_SWING_EXECUTION,
}


def _default_limit_collar_pct() -> Decimal:
    return Decimal(str(SystemConfig().execution.limit_collar_pct)).quantize(Decimal("0.0001"))


def _parse_json_mapping(raw_val: Any) -> dict[str, Any]:
    if isinstance(raw_val, str):
        return json.loads(raw_val) if raw_val.strip() else {}
    return dict(raw_val) if isinstance(raw_val, Mapping) else {}


def _parse_utc_dt(raw_val: Any) -> datetime:
    if isinstance(raw_val, datetime):
        return raw_val if raw_val.tzinfo is not None else raw_val.replace(tzinfo=UTC)
    if isinstance(raw_val, str) and raw_val.strip():
        dt = datetime.fromisoformat(raw_val.strip())
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    return datetime.now(tz=UTC)


def _coerce_exec_spec(raw_exec: Any, bar_tf: str, fallback: ExecutionSpec | None = None) -> ExecutionSpec:
    if isinstance(raw_exec, ExecutionSpec):
        return raw_exec
    if isinstance(raw_exec, Mapping):
        return ExecutionSpec.from_dict(raw_exec, default_bar_timeframe=bar_tf)
    return fallback if fallback is not None else ExecutionSpec(bar_timeframe=bar_tf)


def _coerce_opt_decimal(row: tuple[Any, ...], idx: int, default_val: Decimal) -> Decimal:
    return Decimal(str(row[idx])) if len(row) > idx and row[idx] is not None else default_val


def _coerce_opt_bool(row: tuple[Any, ...], idx: int, default_val: bool) -> bool:
    return bool(row[idx]) if len(row) > idx and row[idx] is not None else default_val


def _map_decimal(data: Mapping[str, Any], key: str, default_val: Decimal) -> Decimal:
    raw = data.get(key)
    return Decimal(str(raw)) if raw is not None else default_val


@dataclass(frozen=True, slots=True)
class RegimeCellQuery:
    """Strongly-typed 3x2 cell lookup key."""

    vol_bucket: VolBucket
    liq_bucket: LiqBucket
    dominant_style: str | StrategyArchetypeId


@dataclass(frozen=True, slots=True)
class RegimeBucketAssignment:
    """Structured 3x2 regime classification result."""

    vol_bucket: VolBucket
    liq_bucket: LiqBucket
    archetype_id: StrategyArchetypeId
    composite_vol_quantile: float


def _coerce_reasons(raw_reasons: Any) -> tuple[str, ...]:
    if not isinstance(raw_reasons, (list, tuple)):
        return ()
    return tuple(str(r).strip() for r in raw_reasons if str(r or "").strip())


@dataclass(frozen=True, slots=True)
class RegimeStressAuditSummary:
    """Strongly-typed stress audit summary persisted alongside `frozen_regime_param_table`."""

    symbol_count: int
    bar_timeframe: str
    execution_spec: ExecutionSpec
    audit_status: str = "PASSED"
    failure_reasons: tuple[str, ...] = ()

    @classmethod
    def from_mapping(
        cls,
        raw: Mapping[str, Any] | None,
        *,
        default_bar_timeframe: str = "15m",
        default_exec_spec: ExecutionSpec | None = None,
    ) -> RegimeStressAuditSummary:
        """Build `RegimeStressAuditSummary` from a DB JSONB payload or mapping."""
        data = dict(raw) if isinstance(raw, Mapping) else {}
        tf = str(data.get("bar_timeframe") or default_bar_timeframe or "15m").strip() or "15m"
        exec_spec = _coerce_exec_spec(data.get("execution_spec"), tf, default_exec_spec)
        return cls(
            symbol_count=max(0, int(data.get("symbol_count") or 0)),
            bar_timeframe=tf,
            execution_spec=exec_spec,
            audit_status=str(data.get("audit_status") or "PASSED").strip() or "PASSED",
            failure_reasons=_coerce_reasons(data.get("failure_reasons")),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize to JSON-compatible dictionary."""
        return {
            "symbol_count": int(self.symbol_count),
            "bar_timeframe": str(self.bar_timeframe),
            "execution_spec": self.execution_spec.to_dict(),
            "audit_status": str(self.audit_status),
            "failure_reasons": list(self.failure_reasons),
        }


def _default_stress_summary() -> RegimeStressAuditSummary:
    return RegimeStressAuditSummary(symbol_count=0, bar_timeframe="15m", execution_spec=ExecutionSpec())


@dataclass(frozen=True, slots=True)
class FrozenRegimeParamRecord:
    """Immutable frozen regime parameter tuple persisted in `frozen_regime_param_table`."""

    vol_bucket: VolBucket
    liq_bucket: LiqBucket
    dominant_style: str
    archetype_id: StrategyArchetypeId
    bar_timeframe: str
    lookback_window: int
    fast_window: int
    slow_window: int
    entry_quantile_threshold: Decimal
    exit_quantile_threshold: Decimal
    atr_stop_multiplier: Decimal
    limit_collar_atr_mult: Decimal
    pooled_sample_trades: int
    pooled_sharpe: Decimal
    pooled_dsr: Decimal
    stress_passed: bool
    stress_missed_fill_rate: Decimal
    limit_collar_pct: Decimal = field(default_factory=_default_limit_collar_pct)
    pooled_expectancy_r: Decimal = Decimal("0.0000")
    is_active: bool = True
    stress_report: RegimeStressAuditSummary = field(default_factory=_default_stress_summary)
    calibrated_at: datetime = field(default_factory=lambda: datetime.now(tz=UTC))
    execution_spec: ExecutionSpec = field(default_factory=ExecutionSpec)
    h0_paired_delta_r: float = 0.0
    h0_paired_nw_t_stat: float = 0.0
    by_fdr_q_value: float = 1.0
    oos_event_count: int = 0

    def __post_init__(self) -> None:
        tf = str(self.bar_timeframe or "15m").strip() or "15m"
        raw_spec = self.execution_spec
        if raw_spec is not None and not isinstance(raw_spec, (Mapping, ExecutionSpec)):
            raise ValueError(f"execution_spec must be ExecutionSpec or mapping, got {type(raw_spec).__name__}")
        norm_spec = _coerce_exec_spec(raw_spec, tf)
        object.__setattr__(self, "execution_spec", norm_spec)
        if isinstance(self.stress_report, Mapping):
            norm_rep = RegimeStressAuditSummary.from_mapping(self.stress_report, default_bar_timeframe=tf, default_exec_spec=norm_spec)
            object.__setattr__(self, "stress_report", norm_rep)

    def _validate_buckets_and_trades(self) -> None:
        if not isinstance(self.vol_bucket, VolBucket):
            raise ValueError(f"Invalid vol_bucket: {self.vol_bucket!r}")
        if not isinstance(self.liq_bucket, LiqBucket):
            raise ValueError(f"Invalid liq_bucket: {self.liq_bucket!r}")
        style_upper = str(self.dominant_style or "").strip().upper()
        if not style_upper:
            raise ValueError("dominant_style must be non-empty")
        if style_upper.startswith((_QCAL_PENDING_STYLE_PREFIX, _QCAL_SNAPSHOT_STYLE_PREFIX)):
            raise ValueError(f"dominant_style {self.dominant_style!r} uses a reserved quarterly staging prefix")
        if not isinstance(self.archetype_id, StrategyArchetypeId):
            raise ValueError(f"Invalid archetype_id: {self.archetype_id!r}")
        if self.pooled_sample_trades < MIN_POOLED_REGIME_SAMPLE_TRADES:
            raise ValueError(f"pooled_sample_trades must be >= {MIN_POOLED_REGIME_SAMPLE_TRADES}, got {self.pooled_sample_trades}")

    def validate(self) -> None:
        """Fail-closed validation of regime invariants and strategy config bounds."""
        self._validate_buckets_and_trades()
        if not self.stress_passed:
            raise ValueError("Cannot freeze regime parameters with stress_passed=False")
        if self.stress_missed_fill_rate < Decimal(0) or self.stress_missed_fill_rate > Decimal(str(MAX_LIMIT_COLLAR_MISSED_FILL_RATE)):
            raise ValueError(f"stress_missed_fill_rate {self.stress_missed_fill_rate} exceeds maximum {MAX_LIMIT_COLLAR_MISSED_FILL_RATE}")
        if self.limit_collar_atr_mult <= Decimal(0) or self.limit_collar_atr_mult > Decimal("0.50"):
            raise ValueError(f"limit_collar_atr_mult must be in (0, 0.50], got {self.limit_collar_atr_mult}")
        if not isinstance(self.execution_spec, ExecutionSpec):
            raise ValueError(f"Invalid execution_spec: {self.execution_spec!r}")
        for fname, fval in (("h0_paired_delta_r", self.h0_paired_delta_r), ("h0_paired_nw_t_stat", self.h0_paired_nw_t_stat), ("by_fdr_q_value", self.by_fdr_q_value)):
            if not math.isfinite(float(fval)):
                raise ValueError(f"{fname} must be finite, got {fval!r}")
        self.to_strategy_config("SPY.ALPACA").validate()

    def to_strategy_config(self, instrument_id: str, *, bar_timeframe: str | None = None) -> ArchetypeStrategyConfig:
        """Convert to executable `ArchetypeStrategyConfig`."""
        return ArchetypeStrategyConfig(
            archetype_id=self.archetype_id, instrument_id=str(instrument_id).strip(),
            bar_timeframe=str(bar_timeframe or self.bar_timeframe), lookback_window=int(self.lookback_window),
            fast_window=int(self.fast_window), slow_window=int(self.slow_window),
            entry_quantile_threshold=Decimal(str(self.entry_quantile_threshold)),
            exit_quantile_threshold=Decimal(str(self.exit_quantile_threshold)),
            atr_stop_multiplier=Decimal(str(self.atr_stop_multiplier)),
        )

    def to_limit_collar(self, limit_collar_pct: Decimal | None = None) -> MarketableLimitCollar:
        """Build execution marketable limit collar from frozen bounds."""
        eff_pct = Decimal(str(limit_collar_pct)) if limit_collar_pct is not None else Decimal(str(self.limit_collar_pct))
        return MarketableLimitCollar(limit_collar_pct=eff_pct, limit_collar_atr=Decimal(str(self.limit_collar_atr_mult)))

    def to_params_dict(self) -> dict[str, Any]:
        """Serialize core strategy parameter subset."""
        return {
            "bar_timeframe": self.bar_timeframe, "lookback_window": int(self.lookback_window),
            "fast_window": int(self.fast_window), "slow_window": int(self.slow_window),
            "entry_quantile_threshold": str(self.entry_quantile_threshold), "exit_quantile_threshold": str(self.exit_quantile_threshold),
            "atr_stop_multiplier": str(self.atr_stop_multiplier), "limit_collar_atr_mult": str(self.limit_collar_atr_mult),
            "limit_collar_pct": str(self.limit_collar_pct), "execution_spec": self.execution_spec.to_dict(),
        }

    @property
    def strategy_archetype(self) -> str:
        return self.archetype_id.value if isinstance(self.archetype_id, StrategyArchetypeId) else str(self.archetype_id)

    @property
    def strategy_config_json(self) -> dict[str, Any]:
        return self.to_params_dict()

    def to_dict(self) -> dict[str, Any]:
        """Serialize full record to JSON-safe dictionary."""
        return {
            **self.to_params_dict(),
            "vol_bucket": self.vol_bucket.value, "liq_bucket": self.liq_bucket.value,
            "dominant_style": self.dominant_style, "archetype_id": self.archetype_id.value,
            "strategy_archetype": self.archetype_id.value, "h0_paired_delta_r": float(self.h0_paired_delta_r),
            "h0_paired_nw_t_stat": float(self.h0_paired_nw_t_stat), "by_fdr_q_value": float(self.by_fdr_q_value),
            "oos_event_count": int(self.oos_event_count), "pooled_sample_trades": int(self.pooled_sample_trades),
            "pooled_expectancy_r": str(self.pooled_expectancy_r), "pooled_sharpe": str(self.pooled_sharpe),
            "pooled_dsr": str(self.pooled_dsr), "stress_passed": bool(self.stress_passed),
            "stress_missed_fill_rate": str(self.stress_missed_fill_rate), "is_active": bool(self.is_active),
            "stress_report": self.stress_report.to_dict(), "calibrated_at": self.calibrated_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> FrozenRegimeParamRecord:
        """Reconstruct `FrozenRegimeParamRecord` from a serialized dictionary payload."""
        bar_tf = str(data.get("bar_timeframe") or "15m").strip() or "15m"
        exec_spec = _coerce_exec_spec(data.get("execution_spec"), bar_tf)
        raw_rep = data.get("stress_report")
        summary = raw_rep if isinstance(raw_rep, RegimeStressAuditSummary) else RegimeStressAuditSummary.from_mapping(
            raw_rep if isinstance(raw_rep, Mapping) else data.get("stress_report_json"),
            default_bar_timeframe=bar_tf,
            default_exec_spec=exec_spec,
        )
        raw_fdr = data.get("by_fdr_q_value")
        return cls(
            vol_bucket=VolBucket(str(data["vol_bucket"]).strip().upper()),
            liq_bucket=LiqBucket(str(data["liq_bucket"]).strip().upper()),
            dominant_style=str(data["dominant_style"]).strip().upper(),
            archetype_id=StrategyArchetypeId(str(data.get("archetype_id") or data.get("strategy_archetype")).strip().upper()),
            bar_timeframe=bar_tf, lookback_window=int(data["lookback_window"]),
            fast_window=int(data["fast_window"]), slow_window=int(data["slow_window"]),
            entry_quantile_threshold=Decimal(str(data["entry_quantile_threshold"])),
            exit_quantile_threshold=Decimal(str(data["exit_quantile_threshold"])),
            atr_stop_multiplier=Decimal(str(data["atr_stop_multiplier"])),
            limit_collar_atr_mult=Decimal(str(data["limit_collar_atr_mult"])),
            limit_collar_pct=_map_decimal(data, "limit_collar_pct", _default_limit_collar_pct()),
            pooled_sample_trades=int(data["pooled_sample_trades"]),
            pooled_expectancy_r=_map_decimal(data, "pooled_expectancy_r", Decimal("0.0000")),
            pooled_sharpe=Decimal(str(data["pooled_sharpe"])), pooled_dsr=Decimal(str(data["pooled_dsr"])),
            stress_passed=bool(data["stress_passed"]),
            stress_missed_fill_rate=Decimal(str(data["stress_missed_fill_rate"])),
            is_active=bool(data.get("is_active", True)),
            stress_report=summary, calibrated_at=_parse_utc_dt(data.get("calibrated_at")),
            execution_spec=exec_spec,
            h0_paired_delta_r=float(data.get("h0_paired_delta_r") or 0.0),
            h0_paired_nw_t_stat=float(data.get("h0_paired_nw_t_stat") or 0.0),
            by_fdr_q_value=float(1.0 if raw_fdr is None else raw_fdr),
            oos_event_count=int(data.get("oos_event_count") or 0),
        )


class FrozenRegimeParamTable:
    """Layer 2 read-only PostgreSQL repository for `frozen_regime_param_table`."""

    def __init__(self, dsn: str | None = None) -> None:
        self._dsn = resolve_database_dsn(dsn)

    @property
    def dsn(self) -> str:
        return self._dsn

    def _connect(self):
        return psycopg2.connect(self._dsn, connect_timeout=5)

    @staticmethod
    def _normalize_cell_lookup_keys(
        vol_bucket: VolBucket | str,
        liq_bucket: LiqBucket | str,
        dominant_style: str | StrategyArchetypeId,
    ) -> tuple[str, str, str, StrategyArchetypeId]:
        vb = vol_bucket.value if isinstance(vol_bucket, VolBucket) else VolBucket(str(vol_bucket).strip().upper()).value
        lb = liq_bucket.value if isinstance(liq_bucket, LiqBucket) else LiqBucket(str(liq_bucket).strip().upper()).value
        style_str = dominant_style.value if isinstance(dominant_style, StrategyArchetypeId) else str(dominant_style).strip().upper()
        return vb, lb, style_str, resolve_archetype_for_dominant_style(dominant_style)

    @staticmethod
    def _row_to_record(row: tuple[Any, ...]) -> FrozenRegimeParamRecord:
        report_dict = _parse_json_mapping(row[17])
        cfg_json = _parse_json_mapping(row[22]) if len(row) > 22 else {}
        bar_tf = str(row[4])
        exec_spec = _coerce_exec_spec(cfg_json.get("execution_spec") or report_dict.get("execution_spec"), bar_tf)
        summary = RegimeStressAuditSummary.from_mapping(report_dict, default_bar_timeframe=bar_tf, default_exec_spec=exec_spec)
        exp_r = _coerce_opt_decimal(row, 20, Decimal("0.0000"))
        raw_fdr = report_dict.get("by_fdr_q_value")
        return FrozenRegimeParamRecord(
            vol_bucket=VolBucket(str(row[0])), liq_bucket=LiqBucket(str(row[1])),
            dominant_style=str(row[2]), archetype_id=StrategyArchetypeId(str(row[3])),
            bar_timeframe=bar_tf, lookback_window=int(row[5]),
            fast_window=int(row[6]), slow_window=int(row[7]),
            entry_quantile_threshold=Decimal(str(row[8])), exit_quantile_threshold=Decimal(str(row[9])),
            atr_stop_multiplier=Decimal(str(row[10])), limit_collar_atr_mult=Decimal(str(row[11])),
            pooled_sample_trades=int(row[12]), pooled_sharpe=Decimal(f"{float(row[13]):.4f}"),
            pooled_dsr=Decimal(f"{float(row[14]):.6f}"), stress_passed=bool(row[15]),
            stress_missed_fill_rate=Decimal(f"{float(row[16]):.4f}"), stress_report=summary,
            calibrated_at=_parse_utc_dt(row[18]),
            limit_collar_pct=_coerce_opt_decimal(row, 19, _default_limit_collar_pct()),
            pooled_expectancy_r=Decimal(f"{float(exp_r):.4f}"),
            is_active=_coerce_opt_bool(row, 21, True), execution_spec=exec_spec,
            h0_paired_delta_r=float(report_dict.get("h0_paired_delta_r") or 0.0),
            h0_paired_nw_t_stat=float(report_dict.get("h0_paired_nw_t_stat") or 0.0),
            by_fdr_q_value=float(1.0 if raw_fdr is None else raw_fdr),
            oos_event_count=int(report_dict.get("oos_event_count") or 0),
        )

    @classmethod
    def _lookup_cur(cls, cur: Any, query: RegimeCellQuery) -> FrozenRegimeParamRecord | None:
        vb, lb, style_str, arch_id = cls._normalize_cell_lookup_keys(
            query.vol_bucket, query.liq_bucket, query.dominant_style,
        )
        cur.execute(
            f"SELECT {REGIME_TABLE_SELECT_SQL_COLS} FROM frozen_regime_param_table "
            "WHERE vol_bucket = %s AND liq_bucket = %s AND is_active = TRUE AND stress_passed = TRUE "
            "AND SPLIT_PART(dominant_style, ':', 1) NOT IN ('QCAL_PENDING', 'QCAL_SNAPSHOT') "
            "AND (dominant_style = %s OR dominant_style = %s OR archetype_id = %s) "
            "ORDER BY CASE WHEN dominant_style = %s THEN 0 ELSE 1 END, calibrated_at DESC LIMIT 1",
            (vb, lb, style_str, arch_id.value, arch_id.value, style_str),
        )
        row = cur.fetchone()
        return cls._row_to_record(row) if row is not None else None

    def lookup(self, query: RegimeCellQuery) -> FrozenRegimeParamRecord | None:
        """O(1) read-only composite-PK lookup for `RegimeCellQuery`."""
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                return self._lookup_cur(cur, query)
        finally:
            conn.close()

    def list_records(self, scope: RegimeTableReadScope = RegimeTableReadScope.ACTIVE_ONLY) -> tuple[FrozenRegimeParamRecord, ...]:
        """List persisted non-staging records filtered by `RegimeTableReadScope`."""
        active_filter = "AND is_active = TRUE" if scope is RegimeTableReadScope.ACTIVE_ONLY else ""
        conn = self._connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT {REGIME_TABLE_SELECT_SQL_COLS} FROM frozen_regime_param_table "
                    f"WHERE SPLIT_PART(dominant_style, ':', 1) NOT IN ('QCAL_PENDING', 'QCAL_SNAPSHOT') {active_filter} "
                    "ORDER BY vol_bucket, liq_bucket, dominant_style"
                )
                return tuple(self._row_to_record(r) for r in cur.fetchall())
        finally:
            conn.close()


def compute_composite_vol_quantile(
    hist_252d_vol_quantile: float | Decimal,
    cross_sec_vol_quantile: float | Decimal,
) -> float:
    """Compute equal-weight composite volatility quantile in `[0.0, 1.0]`."""
    q_hist = min(1.0, max(0.0, float(hist_252d_vol_quantile)))
    q_cs = min(1.0, max(0.0, float(cross_sec_vol_quantile)))
    return 0.5 * q_hist + 0.5 * q_cs


def classify_vol_bucket(composite_vol_quantile: float | Decimal) -> VolBucket:
    """Map composite volatility quantile in `[0.0, 1.0]` to its tertile `VolBucket`."""
    q = min(1.0, max(0.0, float(composite_vol_quantile)))
    if q < VOL_BUCKET_LOWER_TERTILE:
        return VolBucket.LOW_VOL
    if q < VOL_BUCKET_UPPER_TERTILE:
        return VolBucket.MID_VOL
    return VolBucket.HIGH_VOL


def classify_liq_bucket(
    adv_60d_quantile: float | Decimal = 0.50,
    spread_bps_quantile: float | Decimal = 0.50,
) -> LiqBucket:
    """Map 60d ADV quantile and spread_bps quantile to a 2-tier `LiqBucket`."""
    adv_q = min(1.0, max(0.0, float(adv_60d_quantile)))
    spread_q = min(1.0, max(0.0, float(spread_bps_quantile)))
    if adv_q >= LIQ_BUCKET_MEDIAN_QUANTILE and spread_q <= LIQ_BUCKET_MEDIAN_QUANTILE:
        return LiqBucket.HIGH_LIQ_TIGHT_SPREAD
    return LiqBucket.LOW_LIQ_WIDE_SPREAD


def resolve_archetype_for_dominant_style(dominant_style: str | StrategyArchetypeId) -> StrategyArchetypeId:
    """Resolve dominant factor style label or archetype name to `StrategyArchetypeId`."""
    if isinstance(dominant_style, StrategyArchetypeId):
        return dominant_style
    norm = str(dominant_style or "").strip().upper()
    if norm in _STYLE_TO_ARCHETYPE:
        return _STYLE_TO_ARCHETYPE[norm]
    raise ValueError(f"Unsupported dominant_style {dominant_style!r}; expected one of {sorted(_STYLE_TO_ARCHETYPE.keys())}")


def classify_3x2_regime_bucket(
    hist_252d_vol_quantile: float | Decimal,
    cross_sec_vol_quantile: float | Decimal,
    adv_60d_quantile: float | Decimal,
    spread_bps_quantile: float | Decimal,
    dominant_style: str | StrategyArchetypeId = StrategyArchetypeId.TREND_MOMENTUM,
) -> RegimeBucketAssignment:
    """Deterministically classify a stock/day into a typed `RegimeBucketAssignment`."""
    comp_vol_q = compute_composite_vol_quantile(hist_252d_vol_quantile, cross_sec_vol_quantile)
    return RegimeBucketAssignment(
        vol_bucket=classify_vol_bucket(comp_vol_q),
        liq_bucket=classify_liq_bucket(adv_60d_quantile=adv_60d_quantile, spread_bps_quantile=spread_bps_quantile),
        archetype_id=resolve_archetype_for_dominant_style(dominant_style),
        composite_vol_quantile=comp_vol_q,
    )


def _material_record_key(rec: FrozenRegimeParamRecord) -> tuple[Any, ...]:
    return (
        rec.vol_bucket, rec.liq_bucket, rec.archetype_id, str(rec.bar_timeframe).strip().lower(),
        int(rec.lookback_window), int(rec.fast_window), int(rec.slow_window),
        Decimal(str(rec.entry_quantile_threshold)), Decimal(str(rec.exit_quantile_threshold)),
        Decimal(str(rec.atr_stop_multiplier)), Decimal(str(rec.limit_collar_atr_mult)),
        Decimal(str(rec.limit_collar_pct)), rec.execution_spec,
    )


def records_differ_from_active(proposed: FrozenRegimeParamRecord, active: FrozenRegimeParamRecord | None) -> bool:
    """Return True when `proposed` materially departs from the active record."""
    return True if active is None else (_material_record_key(proposed) != _material_record_key(active))
