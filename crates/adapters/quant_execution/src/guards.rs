// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
// -------------------------------------------------------------------------------------------------

//! Domain value types, directional tick rounding, and optional $O(1)$ pre-trade guards.

use ahash::AHashMap;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};

use crate::models::RustStopFloorPolicy;

/// Canonical directional side for a `PlanGate` item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlanSide {
    /// Long opening exposure (`BUY` entry, `ToZero` ceiling rounding).
    Long,
    /// Short opening exposure (`SELL` entry, `AwayFromZero` floor rounding).
    Short,
}

impl PlanSide {
    /// Parses a plan side string (`"LONG"` / `"SHORT"`), case-insensitively.
    #[must_use]
    pub fn from_str_insensitive(raw: &str) -> Option<Self> {
        if raw.eq_ignore_ascii_case("LONG") {
            Some(Self::Long)
        } else if raw.eq_ignore_ascii_case("SHORT") {
            Some(Self::Short)
        } else {
            None
        }
    }
}

/// Optional broker short-sale borrowability state for $O(1)$ `PlanGate` checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SecurityBorrowEligibility {
    /// Whether the asset is marked shortable at the broker.
    pub shortable: bool,
    /// Whether the asset is marked easy-to-borrow (`ETB`) at the broker.
    pub easy_to_borrow: bool,
}

impl SecurityBorrowEligibility {
    /// Returns `true` only when a `SHORT` opening entry is both shortable and easy-to-borrow.
    #[must_use]
    pub const fn allows_short_entry(&self) -> bool {
        self.shortable && self.easy_to_borrow
    }
}

/// Optional FINRA Pattern Day Trader (PDT) guard state for $O(1)$ `PlanGate` checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PdtAccountGuardState {
    /// Trailing 5-business-day round-trip day-trade count reported by the broker account.
    pub day_trade_count: u32,
    /// Whether account equity meets or exceeds the $25,000 FINRA PDT floor.
    pub equity_above_pdt_floor: bool,
}

impl PdtAccountGuardState {
    /// Returns `true` when opening entries must be blocked (`day_trade_count >= 3 && !equity_above_pdt_floor`).
    #[must_use]
    pub const fn blocks_opening_entry(&self) -> bool {
        self.day_trade_count >= 3 && !self.equity_above_pdt_floor
    }
}

/// Rounds a collar price directionally (`ToZero` for `LONG`, `AwayFromZero` for `SHORT`)
/// across sub-penny (`< $1.00`, 4dp) and penny (`>= $1.00`, 2dp) tick regimes.
#[must_use]
pub fn round_directional_price(raw: Decimal, is_long: bool) -> Decimal {
    let strategy = if is_long {
        RoundingStrategy::ToZero
    } else {
        RoundingStrategy::AwayFromZero
    };
    let sub_penny_tick = Decimal::new(1, 4);
    let penny_tick = Decimal::new(1, 2);
    if raw >= Decimal::ONE {
        return raw.round_dp_with_strategy(2, strategy).max(penny_tick);
    }
    let rounded = raw
        .round_dp_with_strategy(4, strategy)
        .max(sub_penny_tick);
    if rounded >= Decimal::ONE {
        raw.round_dp_with_strategy(2, strategy).max(penny_tick)
    } else {
        rounded
    }
}

/// Validates optional short-borrowability and FINRA PDT guards for opening entry orders.
pub(crate) fn check_optional_entry_guards(
    symbol: &str,
    plan_side: &str,
    borrow_by_symbol: &AHashMap<String, SecurityBorrowEligibility>,
    pdt_state: Option<PdtAccountGuardState>,
) -> Result<(), String> {
    if PlanSide::from_str_insensitive(plan_side) == Some(PlanSide::Short)
        && let Some(borrow) = borrow_by_symbol.get(symbol)
        && !borrow.allows_short_entry()
    {
        return Err(format!(
            "SHORT_NOT_BORROWABLE: symbol {symbol} failed shortable/ETB gate (shortable={}, easy_to_borrow={})",
            borrow.shortable, borrow.easy_to_borrow
        ));
    }
    if let Some(pdt) = pdt_state
        && pdt.blocks_opening_entry()
    {
        return Err(format!(
            "PDT_LIMIT_GUARD: opening entry blocked (day_trade_count={}, equity_above_pdt_floor={})",
            pdt.day_trade_count, pdt.equity_above_pdt_floor
        ));
    }
    Ok(())
}

/// Inputs for checking single-trade USD risk budget on opening entry admission.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EntryRiskBudgetInput {
    pub request_stop_px: Option<Decimal>,
    pub initial_stop_price: Decimal,
    pub max_risk_budget_usd: Decimal,
    pub entry_ref_price: Decimal,
    pub implied_plan_ref_price: Decimal,
    pub worst_limit_px: Decimal,
    pub ref_price: Decimal,
    pub projected_total_qty: Decimal,
}

/// Validates single-trade USD risk budget against effective stop price and reference collar.
pub(crate) fn check_entry_risk_budget(input: EntryRiskBudgetInput) -> Result<(), String> {
    let effective_stop_px = input
        .request_stop_px
        .or((input.initial_stop_price > Decimal::ZERO).then_some(input.initial_stop_price));
    let Some(stop_px) = effective_stop_px.filter(|_| input.max_risk_budget_usd > Decimal::ZERO) else {
        return Ok(());
    };
    let collar_allowance = (input.worst_limit_px - input.ref_price).abs() + Decimal::new(1, 2);
    let budget_ref_price = if input.implied_plan_ref_price > Decimal::ZERO
        && input.entry_ref_price > Decimal::ZERO
        && (input.implied_plan_ref_price - input.entry_ref_price).abs() <= collar_allowance
    {
        input.implied_plan_ref_price
    } else if input.entry_ref_price > Decimal::ZERO {
        input.entry_ref_price
    } else {
        input.implied_plan_ref_price
    };
    let trade_risk_usd = (budget_ref_price - stop_px).abs() * input.projected_total_qty;
    if trade_risk_usd > input.max_risk_budget_usd {
        return Err(format!(
            "RISK_BUDGET_EXCEEDED: single-trade risk (|{budget_ref_price} - {stop_px}| * {} = {trade_risk_usd}) exceeds max_risk_budget_usd ({})",
            input.projected_total_qty, input.max_risk_budget_usd
        ));
    }
    Ok(())
}

/// Inputs for validating an entry order's protective stop-loss price against plan bounds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StopLossCheckInput<'a> {
    pub side: &'a str,
    pub stop_px: Decimal,
    pub entry_ref_price: Decimal,
    pub implied_plan_ref_price: Decimal,
    pub initial_stop_price: Decimal,
    pub policy: RustStopFloorPolicy,
}

fn effective_long_stop_floor(input: StopLossCheckInput<'_>) -> Decimal {
    if input.policy == RustStopFloorPolicy::CollarTranslatedDistance
        && input.implied_plan_ref_price > input.initial_stop_price
        && input.entry_ref_price > Decimal::ZERO
        && input.entry_ref_price <= input.initial_stop_price
    {
        let max_plan_stop_dist = input.implied_plan_ref_price - input.initial_stop_price;
        return (input.entry_ref_price - max_plan_stop_dist).max(Decimal::new(1, 2));
    }
    input.initial_stop_price
}

fn effective_short_stop_ceiling(input: StopLossCheckInput<'_>) -> Decimal {
    if input.policy == RustStopFloorPolicy::CollarTranslatedDistance
        && input.implied_plan_ref_price > Decimal::ZERO
        && input.implied_plan_ref_price < input.initial_stop_price
        && input.entry_ref_price >= input.initial_stop_price
    {
        let max_plan_stop_dist = input.initial_stop_price - input.implied_plan_ref_price;
        return input.entry_ref_price + max_plan_stop_dist;
    }
    input.initial_stop_price
}

/// Validates protective stop-loss ordering and floor/ceiling policy for an entry or modify.
pub(crate) fn validate_entry_stop_loss_price(input: StopLossCheckInput<'_>) -> Result<(), String> {
    if input.stop_px <= Decimal::ZERO {
        return Err(format!(
            "INVALID_STOP_LOSS_PRICE: stop_loss_price ({}) must be > 0",
            input.stop_px
        ));
    }
    if PlanSide::from_str_insensitive(input.side) == Some(PlanSide::Long) {
        if input.stop_px >= input.entry_ref_price {
            return Err(format!(
                "INVALID_STOP_LOSS_PRICE: LONG stop_loss_price ({}) must be < entry_ref_price ({})",
                input.stop_px, input.entry_ref_price
            ));
        }
        let effective_stop_floor = effective_long_stop_floor(input);
        if input.initial_stop_price > Decimal::ZERO && input.stop_px < effective_stop_floor {
            return Err(format!(
                "STOP_LOSS_FLOOR_VIOLATION (STOP_LOSS_BELOW_PLAN_FLOOR): LONG stop_loss_price ({}) < initial_stop_price ({effective_stop_floor})",
                input.stop_px
            ));
        }
        return Ok(());
    }
    if input.stop_px <= input.entry_ref_price {
        return Err(format!(
            "INVALID_STOP_LOSS_PRICE: SHORT stop_loss_price ({}) must be > entry_ref_price ({})",
            input.stop_px, input.entry_ref_price
        ));
    }
    let effective_stop_ceiling = effective_short_stop_ceiling(input);
    if input.initial_stop_price > Decimal::ZERO && input.stop_px > effective_stop_ceiling {
        return Err(format!(
            "STOP_LOSS_FLOOR_VIOLATION (STOP_LOSS_ABOVE_PLAN_CEILING): SHORT stop_loss_price ({}) > initial_stop_price ({effective_stop_ceiling})",
            input.stop_px
        ));
    }
    Ok(())
}
