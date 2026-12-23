// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! Domain models for the `nautilus-quant-execution` in-memory `PlanGate` engine.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Authoritative exit intent values shared across Rust `PreTradeRiskGate` and Python execution layers.
pub const CANONICAL_EXIT_INTENTS: [&str; 12] = [
    "EXIT",
    "CLOSE",
    "REDUCE",
    "REDUCE_ONLY",
    "STOP",
    "STOP_LOSS",
    "PROTECTIVE_STOP",
    "OCO_STOP",
    "PROTECTIVE_OCO",
    "TAKE_PROFIT",
    "TP",
    "FLATTEN",
];

/// Authoritative order tags identifying non-entry exit/protective legs.
pub const CANONICAL_EXIT_TAGS: [&str; 12] = [
    "EXIT",
    "CLOSE",
    "STOP",
    "STOP_LOSS",
    "PROTECTIVE_STOP",
    "PROTECTIVE_OCO",
    "OCO_STOP",
    "TAKE_PROFIT",
    "TP",
    "SAFE_EXIT",
    "THESIS_INVALIDATED_EXIT",
    "CARRY_OVER_EXIT",
];

/// Canonical default L1 quote staleness ceiling (15 seconds), matching `ExecutionSpec`.
pub const DEFAULT_QUOTE_STALE_SECS: u64 = 15;
/// Canonical default L1 quote staleness ceiling in nanoseconds (`15_000_000_000`).
pub const DEFAULT_MAX_QUOTE_AGE_NS: u64 = 15_000_000_000;

/// Stop-loss floor validation policy eliminating Python sentinel-price hacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        module = "nautilus_trader.core.nautilus_pyo3.quant_execution",
        eq,
        eq_int,
        from_py_object
    )
)]
pub enum RustStopFloorPolicy {
    /// Live single-cycle invariant: LONG `stop_px >= initial_stop_price`; SHORT `stop_px <= initial_stop_price`.
    #[default]
    StrictPlanInitialStop = 0,
    /// Multi-cycle gap-translated distance invariant preserving `|plan_ref - initial_stop|` when gapped past stop.
    CollarTranslatedDistance = 1,
}

/// In-memory representation of a locked `PlanItemContract` risk envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.core.nautilus_pyo3.quant_execution", from_py_object)
)]
pub struct RustPlanItemEnvelope {
    pub item_id: String,
    pub plan_id: String,
    pub symbol: String,
    pub side: String,
    pub status: String,
    pub target_qty: Decimal,
    pub approved_qty_cap: Decimal,
    pub target_notional_usd: Decimal,
    pub filled_qty: Decimal,
    pub valid_until_ns: i64,
    pub valid_until_iso: String,
    pub limit_collar_pct: Decimal,
    pub limit_collar_atr: Decimal,
    #[serde(default)]
    pub initial_stop_price: Decimal,
    #[serde(default)]
    pub max_risk_budget_usd: Decimal,
    #[serde(default)]
    pub daily_atr_14: Option<Decimal>,
    #[serde(default)]
    pub quote_stale_ns: u64,
}

impl RustPlanItemEnvelope {
    /// Computes the worst permissible limit price for an entry order given reference price and optional ATR,
    /// adhering to Reg NMS Rule 612 tick increments (`$0.0001` below `$1.00`, `$0.01` at or above `$1.00`).
    #[must_use]
    pub fn compute_worst_limit_price(
        &self,
        reference_price: Decimal,
        atr: Option<Decimal>,
    ) -> Decimal {
        let hundred = Decimal::from(100);
        let pct_offset = reference_price * (self.limit_collar_pct.max(Decimal::ZERO) / hundred);
        let eff_atr = atr
            .filter(|a| *a > Decimal::ZERO)
            .or_else(|| self.daily_atr_14.filter(|a| *a > Decimal::ZERO));
        let allowed_offset = match eff_atr {
            Some(atr_val) if self.limit_collar_atr > Decimal::ZERO => {
                let atr_offset = atr_val * self.limit_collar_atr;
                pct_offset.min(atr_offset)
            }
            _ => pct_offset,
        };

        let is_long = self.side.eq_ignore_ascii_case("LONG");
        let raw = if is_long {
            reference_price + allowed_offset
        } else {
            reference_price - allowed_offset
        };
        crate::guards::round_directional_price(raw, is_long)
    }

    /// Returns a clone with an explicit per-item quote staleness ceiling (`0` keeps `DEFAULT_MAX_QUOTE_AGE_NS`).
    #[must_use]
    pub fn with_quote_stale_ns(mut self, quote_stale_ns: u64) -> Self {
        self.quote_stale_ns = quote_stale_ns;
        self
    }
}

/// Authoritative order admission intent replacing 3 orthogonal raw booleans (`is_reduce_only`,
/// `is_exit_intent`, `collar_market_order`) with a strict 5-state bijection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum RustOrderIntentMode {
    /// Explicit limit entry (`is_reduce_only: false, is_exit_intent: false, collar_market_order: false`).
    #[default]
    EntryExplicitLimit,
    /// Market entry collared at `worst_limit_price` (`is_reduce_only: false, is_exit_intent: false, collar_market_order: true`).
    EntryCollarMarket,
    /// Non-reduce-only verified exit (`is_reduce_only: false, is_exit_intent: true, collar_market_order: false`).
    ExitIntent,
    /// Reduce-only non-exit order (`is_reduce_only: true, is_exit_intent: false, collar_market_order: false`).
    ReduceOnlyOrder,
    /// Reduce-only verified exit (`is_reduce_only: true, is_exit_intent: true, collar_market_order: false`).
    ReduceOnlyExit,
}

impl RustOrderIntentMode {
    /// Parses a canonical string label into `RustOrderIntentMode`.
    ///
    /// # Errors
    ///
    /// Returns an error if `raw` does not match one of the five canonical intent mode strings.
    pub fn parse_str(raw: &str) -> Result<Self, String> {
        match raw.trim() {
            "ENTRY_EXPLICIT_LIMIT" => Ok(Self::EntryExplicitLimit),
            "ENTRY_COLLAR_MARKET" => Ok(Self::EntryCollarMarket),
            "EXIT_INTENT" => Ok(Self::ExitIntent),
            "REDUCE_ONLY_ORDER" => Ok(Self::ReduceOnlyOrder),
            "REDUCE_ONLY_EXIT" => Ok(Self::ReduceOnlyExit),
            _ => Err(format!(
                "Invalid intent_mode '{raw}': expected one of ENTRY_EXPLICIT_LIMIT, ENTRY_COLLAR_MARKET, EXIT_INTENT, REDUCE_ONLY_ORDER, REDUCE_ONLY_EXIT"
            )),
        }
    }

    /// Returns the canonical uppercase string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::EntryExplicitLimit => "ENTRY_EXPLICIT_LIMIT",
            Self::EntryCollarMarket => "ENTRY_COLLAR_MARKET",
            Self::ExitIntent => "EXIT_INTENT",
            Self::ReduceOnlyOrder => "REDUCE_ONLY_ORDER",
            Self::ReduceOnlyExit => "REDUCE_ONLY_EXIT",
        }
    }

    /// Maps `(is_reduce_only, is_exit_intent, collar_market_order)` fail-closed into `RustOrderIntentMode`.
    ///
    /// # Errors
    ///
    /// Rejects contradictory flags where `collar_market_order` is combined with `is_reduce_only` or `is_exit_intent`.
    pub fn from_flags(
        is_reduce_only: bool,
        is_exit_intent: bool,
        collar_market_order: bool,
    ) -> Result<Self, String> {
        if collar_market_order && (is_reduce_only || is_exit_intent) {
            return Err(format!(
                "CONTRADICTORY_ORDER_INTENT: collar_market_order=true is incompatible with is_reduce_only={is_reduce_only}, is_exit_intent={is_exit_intent}"
            ));
        }
        match (is_reduce_only, is_exit_intent, collar_market_order) {
            (false, false, false) => Ok(Self::EntryExplicitLimit),
            (false, false, true) => Ok(Self::EntryCollarMarket),
            (false, true, false) => Ok(Self::ExitIntent),
            (true, false, false) => Ok(Self::ReduceOnlyOrder),
            (true, true, false) => Ok(Self::ReduceOnlyExit),
            _ => Err("CONTRADICTORY_ORDER_INTENT: invalid flag combination".to_string()),
        }
    }

    /// Returns `true` when the order represents an exit or reduce-only intent.
    #[must_use]
    pub const fn is_exit_or_reduce_only(self) -> bool {
        matches!(
            self,
            Self::ExitIntent | Self::ReduceOnlyOrder | Self::ReduceOnlyExit
        )
    }

    /// Returns `true` when an unpriced market entry may be collared at `worst_limit_price`.
    #[must_use]
    pub const fn allows_collar_market_entry(self) -> bool {
        matches!(self, Self::EntryCollarMarket)
    }

    /// Returns `true` for reduce-only modes.
    #[must_use]
    pub const fn is_reduce_only(self) -> bool {
        matches!(self, Self::ReduceOnlyOrder | Self::ReduceOnlyExit)
    }

    /// Returns `true` for verified exit intent modes.
    #[must_use]
    pub const fn is_exit_intent(self) -> bool {
        matches!(self, Self::ExitIntent | Self::ReduceOnlyExit)
    }
}

/// Quantity and price deltas for an entry order modification request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModifyOrderDeltas {
    pub new_qty: Option<Decimal>,
    pub current_qty: Decimal,
    pub new_limit_price: Option<Decimal>,
    pub current_limit_price: Option<Decimal>,
    pub new_trigger_price: Option<Decimal>,
}

/// Market reference context evaluated during an entry order modification check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModifyMarketContext {
    pub stop_loss_price: Option<Decimal>,
    pub reference_price: Option<Decimal>,
    pub atr: Option<Decimal>,
    pub evaluation_ts_ns: i64,
    pub evaluation_ts_iso: String,
}

/// Grouped request parameter object for [`crate::engine::RustPlanGateEngine::validate_entry_modify`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryModifyRequest {
    pub symbol: String,
    pub deltas: ModifyOrderDeltas,
    pub market_ctx: ModifyMarketContext,
}

/// Verified position capacity context required for any `exit_or_reduce_only` admission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.core.nautilus_pyo3.quant_execution", from_py_object)
)]
pub struct ReduceOnlyVerificationContext {
    pub open_position_qty: Decimal,
    pub reserved_same_side_qty: Decimal,
    #[serde(default)]
    pub batch_exclusion_group: Option<String>,
}

/// Normalized pre-trade order admission request evaluated in $O(1)$ memory by `RustPlanGateEngine`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.core.nautilus_pyo3.quant_execution", from_py_object)
)]
pub struct RustPlanGateOrderRequest {
    pub client_order_id: String,
    pub strategy_id: String,
    pub instrument_id: String,
    pub symbol: String,
    pub venue: String,
    pub order_side: String,
    pub order_type: String,
    pub quantity: Decimal,
    pub intent_mode: RustOrderIntentMode,
    pub evaluation_ts_ns: i64,
    pub evaluation_ts_iso: String,
    pub limit_price: Option<Decimal>,
    pub reference_price: Option<Decimal>,
    pub atr: Option<Decimal>,
    pub cache_open_entry_qty: Decimal,
    pub cache_filled_entry_qty: Decimal,
    #[serde(default)]
    pub stop_loss_price: Option<Decimal>,
    #[serde(default)]
    pub stop_floor_policy: RustStopFloorPolicy,
    #[serde(default)]
    pub reduce_only_ctx: Option<ReduceOnlyVerificationContext>,
}

impl RustPlanGateOrderRequest {
    /// Returns a clone with an explicit stop-loss floor validation policy.
    #[must_use]
    pub fn with_stop_floor_policy(mut self, policy: RustStopFloorPolicy) -> Self {
        self.stop_floor_policy = policy;
        self
    }

    /// Returns a clone with verified reduce-only position capacity context.
    #[must_use]
    pub fn with_reduce_only_ctx(mut self, ctx: ReduceOnlyVerificationContext) -> Self {
        self.reduce_only_ctx = Some(ctx);
        self
    }
}

/// Authoritative pre-trade admission decision returned in $O(1)$ by `RustPlanGateEngine`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.core.nautilus_pyo3.quant_execution", from_py_object)
)]
pub struct RustPlanGateDecision {
    pub allowed: bool,
    pub reason: Option<String>,
    pub is_exit_bypass: bool,
    pub derived_limit_price: Option<String>,
    pub item_id: Option<String>,
    pub plan_id: Option<String>,
    pub new_reserved_qty: Option<String>,
    pub added_notional_usd: Option<String>,
}
