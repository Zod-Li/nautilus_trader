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
    pub is_reduce_only: bool,
    pub evaluation_ts_ns: i64,
    pub evaluation_ts_iso: String,
    pub limit_price: Option<Decimal>,
    pub reference_price: Option<Decimal>,
    pub atr: Option<Decimal>,
    pub collar_market_order: bool,
    pub is_exit_intent: bool,
    pub cache_open_entry_qty: Decimal,
    pub cache_filled_entry_qty: Decimal,
    #[serde(default)]
    pub stop_loss_price: Option<Decimal>,
    #[serde(default)]
    pub stop_floor_policy: RustStopFloorPolicy,
}

impl RustPlanGateOrderRequest {
    /// Returns a clone with an explicit stop-loss floor validation policy.
    #[must_use]
    pub fn with_stop_floor_policy(mut self, policy: RustStopFloorPolicy) -> Self {
        self.stop_floor_policy = policy;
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
