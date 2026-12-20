"""JSON Schema definitions and security validators for the 6 controlled `nautilus-mcp` tools."""

from __future__ import annotations

import re
from typing import Any
from typing import Dict
from typing import FrozenSet
from typing import List
from typing import Tuple

from nautilus_trader.quant.contracts.models import SUPPORTED_TIMEFRAMES
from nautilus_trader.quant.contracts.models import ExecAlgorithm
from nautilus_trader.quant.contracts.models import StrategyArchetypeId
from nautilus_trader.quant.contracts.models import TriggerPolicy


ALLOWED_BAR_TIMEFRAMES = SUPPORTED_TIMEFRAMES

ALLOWED_MCP_TOOL_NAMES: FrozenSet[str] = frozenset(
    {
        "list_strategy_archetypes",
        "query_datainfra_bars_summary",
        "query_portfolio_exposure",
        "run_archetype_backtest",
        "run_stress_falsification",
        "compile_and_lock_trading_plan",
    }
)

FORBIDDEN_CODE_TOKENS: Tuple[str, ...] = (
    "__import__",
    "eval(",
    "exec(",
    "compile(",
    "subprocess",
    "os.system",
    "import os",
    "import sys",
    "def on_bar",
)

FORBIDDEN_CLASS_DEF_RE: re.Pattern[str] = re.compile(
    r"(?m)^\s*class\s+[A-Za-z_]\w*\s*[:(]"
)


class McpSecurityViolationError(PermissionError):
    """Raised when an caller attempts to invoke an unauthorized tool or inject code."""


class McpPlanLockRejectedError(ValueError):
    """Raised when `compile_and_lock_trading_plan` rejects an unverified or failed candidate."""


def assert_no_code_injection(payload: Any, path: str = "root") -> None:
    """Recursively scans tool arguments to block dynamic code strings."""
    if isinstance(payload, str):
        lowered = payload.lower()
        for token in FORBIDDEN_CODE_TOKENS:
            if token in lowered:
                raise McpSecurityViolationError(
                    f"Forbidden code token {token!r} detected in MCP argument at {path}"
                )
        if FORBIDDEN_CLASS_DEF_RE.search(payload):
            raise McpSecurityViolationError(
                f"Forbidden class definition detected in MCP argument at {path}"
            )
    elif isinstance(payload, dict):
        for k, v in payload.items():
            assert_no_code_injection(k, f"{path}.{k}")
            assert_no_code_injection(v, f"{path}.{k}")
    elif isinstance(payload, (list, tuple)):
        for idx, item in enumerate(payload):
            assert_no_code_injection(item, f"{path}[{idx}]")


def _build_validated_item_schema(
    archetype_enum: list[str],
    strategy_params_schema: dict[str, object],
    risk_envelope_schema: dict[str, object],
    execution_spec_schema: dict[str, object],
) -> dict[str, object]:
    return {
        "type": "object",
        "required": ["symbol", "archetype_id", "params", "risk_envelope"],
        "properties": {
            "item_id": {"type": "string"}, "plan_id": {"type": "string"},
            "symbol": {"type": "string"}, "archetype_id": {"type": "string", "enum": archetype_enum},
            "params": strategy_params_schema, "risk_envelope": risk_envelope_schema,
            "execution_spec": execution_spec_schema,
            "daily_atr_14": {"type": ["number", "string", "null"]},
            "conviction": {"type": "number", "minimum": 0.0, "maximum": 1.0},
            "sector": {"type": "string"}, "falsification_token": {"type": "string"},
            "backtest_attestation_id": {"type": "string"},
            "backtest_metrics": {"type": "object"}, "falsification_report": {"type": "object"},
            "synthesis_rationale": {"type": "string"}, "calibration_rationale": {"type": "string"},
            "red_team_rationale": {"type": "string"}, "macro_regime": {"type": "string"},
            "m_regime": {"type": ["number", "string"]}, "circuit_multiplier": {"type": ["number", "string"]},
            "alpha_diversification_scale": {"type": "number", "minimum": 0.0, "maximum": 1.0},
            "_env_already_scaled_by_m_regime": {"type": "boolean"},
            "scaled_by_m_regime": {"type": "boolean"},
            "gap_risk_stats": {"type": ["object", "null"], "additionalProperties": True},
            "stress_verdict": {"type": ["object", "null"], "additionalProperties": True},
            "impact_model": {"type": ["object", "null"], "additionalProperties": True},
            "max_qty_liquidity": {"type": ["number", "string", "null"]},
            "cost_r_at_reference": {"type": ["number", "string", "null"]},
            "ramp_tier": {"type": ["string", "integer", "null"]},
            "experiment_caps": {"type": ["object", "null"], "additionalProperties": True},
            "paid_experiment_budget": {"type": ["object", "null"], "additionalProperties": True},
            "target_breadth": {"type": ["integer", "null"]},
            "used_open_risk_pct": {"type": ["number", "string", "null"]},
            "used_gross_pct": {"type": ["number", "string", "null"]},
        },
    }


def _build_committee_attestation_schema() -> dict[str, object]:
    return {
        "type": "object",
        "required": ["macro_catalyst_summary", "quant_research_summary", "adversarial_risk_summary", "portfolio_chair_decision"],
        "properties": {
            "macro_catalyst_summary": {"type": "string"}, "quant_research_summary": {"type": "string"},
            "adversarial_risk_summary": {"type": "string"}, "portfolio_chair_decision": {"type": "string"},
            "all_candidates_vetoed": {"type": "boolean"}, "zero_item_reason_code": {"type": "string"},
            "carry_over_decisions": {"type": "array"}, "sdk_agent_specs": {"type": "array"},
            "agent_tool_audit_log": {"type": "object"},
            "k_max": {"type": ["integer", "null"]},
            "m_regime": {"type": ["number", "string", "null"]},
            "macro_regime": {"type": "string"},
            "ramp_tier": {"type": ["string", "integer", "null"]},
            "paid_experiment_budget": {"type": ["object", "null"], "additionalProperties": True},
        },
    }


def _build_compile_and_lock_schema(
    archetype_enum: List[str],
    strategy_params_schema: Dict[str, Any],
    risk_envelope_schema: Dict[str, Any],
    execution_spec_schema: Dict[str, Any],
) -> Dict[str, Any]:
    return {
        "name": "compile_and_lock_trading_plan",
        "description": (
            "Verify all candidate items passed backtest and stress falsification, "
            "apply deterministic capital sizing, and atomically lock the TradingPlan "
            "in PostgreSQL trading_plans (status=LOCKED)."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["plan_date", "validated_items", "committee_attestation"],
            "properties": {
                "plan_date": {"type": "string"},
                "plan_id": {"type": ["string", "null"]},
                "market": {"type": "string"},
                "target_book_plan": {"type": ["object", "null"], "additionalProperties": True},
                "portfolio_construct_request": {"type": ["object", "null"], "additionalProperties": True},
                "validated_items": {
                    "type": "array",
                    "minItems": 0,
                    "items": _build_validated_item_schema(
                        archetype_enum, strategy_params_schema, risk_envelope_schema, execution_spec_schema,
                    ),
                },
                "committee_attestation": _build_committee_attestation_schema(),
            },
        },
    }


def get_mcp_tool_input_schemas() -> List[Dict[str, Any]]:
    """Returns MCP-compliant tool descriptors for the 6 controlled tools."""
    archetype_enum = [a.value for a in StrategyArchetypeId]
    timeframe_enum = list(ALLOWED_BAR_TIMEFRAMES)
    trigger_policy_enum = [p.value for p in TriggerPolicy]
    exec_algorithm_enum = [a.value for a in ExecAlgorithm]

    execution_spec_schema: Dict[str, Any] = {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "trigger_policy": {"type": "string", "enum": trigger_policy_enum},
            "exec_algorithm": {"type": "string", "enum": exec_algorithm_enum},
            "window_quantile": {"type": ["number", "string", "null"]},
            "bar_timeframe": {"type": "string", "enum": timeframe_enum},
        },
    }

    strategy_params_schema: Dict[str, Any] = {
        "type": "object",
        "additionalProperties": False,
        "required": [
            "bar_timeframe",
            "lookback_window",
            "fast_window",
            "slow_window",
            "entry_quantile_threshold",
            "exit_quantile_threshold",
            "atr_stop_multiplier",
        ],
        "properties": {
            "instrument_id": {"type": "string"},
            "bar_timeframe": {"type": "string", "enum": timeframe_enum},
            "lookback_window": {"type": "integer", "minimum": 5, "maximum": 500},
            "fast_window": {"type": "integer", "minimum": 2, "maximum": 499},
            "slow_window": {"type": "integer", "minimum": 5, "maximum": 500},
            "entry_quantile_threshold": {"type": ["number", "string"]},
            "exit_quantile_threshold": {"type": ["number", "string"]},
            "atr_stop_multiplier": {"type": ["number", "string"]},
            "execution_spec": execution_spec_schema,
        },
    }

    risk_envelope_schema: Dict[str, Any] = {
        "type": "object",
        "additionalProperties": False,
        "required": [
            "side",
            "target_qty",
            "max_risk_budget_usd",
        ],
        "properties": {
            "symbol": {"type": "string"},
            "side": {"type": "string", "enum": ["long", "short"]},
            "target_qty": {"type": ["number", "string"]},
            "approved_qty_cap": {"type": ["number", "string"]},
            "target_notional_usd": {"type": ["number", "string"]},
            "max_notional_usd": {"type": ["number", "string"]},
            "entry_price": {"type": ["number", "string"]},
            "entry_price_band_low": {"type": ["number", "string"]},
            "entry_price_band_high": {"type": ["number", "string"]},
            "initial_stop_price": {"type": ["number", "string"]},
            "stop_loss_price": {"type": ["number", "string"]},
            "take_profit_price": {"type": ["number", "string", "null"]},
            "reference_price": {"type": ["number", "string"]},
            "max_risk_budget_usd": {"type": ["number", "string"]},
            "daily_atr_14": {"type": ["number", "string", "null"]},
            "atr_timeframe": {"type": "string"},
            "execution_spec": execution_spec_schema,
            "collar": {
                "type": "object",
                "properties": {
                    "limit_collar_pct": {"type": ["number", "string"]},
                    "limit_collar_atr": {"type": ["number", "string"]},
                    "max_slippage_bps": {"type": ["number", "string"]},
                    "max_atr_fraction": {"type": ["number", "string"]},
                },
            },
            "limit_collar_pct": {"type": ["number", "string"]},
            "limit_collar_atr": {"type": ["number", "string"]},
            "max_slippage_bps": {"type": ["number", "string"]},
            "max_atr_fraction": {"type": ["number", "string"]},
            "macro_regime": {"type": "string"},
            "m_regime": {"type": ["number", "string"]},
            "circuit_multiplier": {"type": ["number", "string"]},
            "_env_already_scaled_by_m_regime": {"type": "boolean"},
            "valid_until": {"type": "string"},
            "replace_allowed": {"type": "boolean"},
        },
    }

    return [
        {
            "name": "list_strategy_archetypes",
            "description": (
                "List all pre-audited Nautilus v2 Strategy archetypes in "
                "STRATEGY_ARCHETYPE_REGISTRY and their empirical parameter bounds."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "properties": {},
            },
        },
        {
            "name": "query_datainfra_bars_summary",
            "description": (
                "Query DataInfraCatalog for recent volatility, ATR quantiles, "
                "spread estimates, and liquidity summaries across candidate symbols."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "required": ["symbols"],
                "properties": {
                    "symbols": {
                        "type": "array",
                        "items": {"type": "string"},
                        "minItems": 1,
                    },
                    "lookback_days": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 365,
                        "default": 60,
                    },
                    "bar_timeframe": {
                        "type": "string",
                        "enum": timeframe_enum,
                        "default": "15m",
                    },
                },
            },
        },
        {
            "name": "query_portfolio_exposure",
            "description": (
                "Read-only query returning authoritative PortfolioExposureSnapshot "
                "(equity, cash, open_buy, gross/symbol/sector exposure) without side effects."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "plan_date": {"type": ["string", "null"]},
                    "market": {"type": "string", "default": "US_EQUITY"},
                },
            },
        },
        {
            "name": "run_archetype_backtest",
            "description": (
                "Run a 1:1 isomorphic backtest in Nautilus BacktestEngine with "
                "Strategy(StrategyConfig) + PreTradeRiskGate + CollaredTwapExecAlgorithm "
                "and return structured metrics."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "required": ["symbol", "archetype_id", "params"],
                "properties": {
                    "symbol": {"type": "string"},
                    "archetype_id": {"type": "string", "enum": archetype_enum},
                    "params": strategy_params_schema,
                    "start_date": {"type": ["string", "null"]},
                    "end_date": {"type": ["string", "null"]},
                    "lookback_days": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 365,
                        "default": 60,
                    },
                    "effective_trials": {
                        "type": "integer",
                        "minimum": 1,
                    },
                    "risk_envelope": risk_envelope_schema,
                    "execution_spec": execution_spec_schema,
                    "walk_forward": {"type": "boolean", "default": False},
                },
            },
        },
        {
            "name": "run_stress_falsification",
            "description": (
                "Run the 3 mandatory counterfactual stress falsification experiments "
                "(2x friction, +1 bar delay, tail gap shock) on a candidate PlanItem."
            ),
            "inputSchema": {
                "type": "object",
                "additionalProperties": False,
                "required": ["symbol", "archetype_id", "params", "risk_envelope"],
                "properties": {
                    "symbol": {"type": "string"},
                    "archetype_id": {"type": "string", "enum": archetype_enum},
                    "params": strategy_params_schema,
                    "risk_envelope": risk_envelope_schema,
                    "execution_spec": execution_spec_schema,
                    "conditional_event_windows": {
                        "type": ["array", "null"],
                        "items": {"type": ["object", "array"]},
                    },
                    "lookback_days": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 365,
                        "default": 60,
                    },
                    "effective_trials": {
                        "type": "integer",
                        "minimum": 1,
                    },
                    "calibrated_friction": {
                        "type": ["object", "null"],
                        "additionalProperties": True,
                    },
                    "verified_alpha_expectancy_pct": {
                        "type": ["number", "null"],
                        "exclusiveMinimum": 0.0,
                        "maximum": 0.5,
                    },
                },
            },
        },
        _build_compile_and_lock_schema(
            archetype_enum, strategy_params_schema, risk_envelope_schema, execution_spec_schema,
        ),
    ]
