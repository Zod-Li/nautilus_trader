// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Position sizing calculation functions.
use nautilus_core::correctness::{
    CorrectnessError, CorrectnessResult, check_positive_decimal, check_positive_usize,
    check_predicate_true,
};
use nautilus_model::{
    instruments::{Instrument, InstrumentAny},
    types::{Money, Price, Quantity},
};
use rust_decimal::{Decimal, prelude::FromPrimitive};

const OVERFLOW_MESSAGE: &str = "arithmetic overflow calculating fixed-risk position size";

/// Calculates the position size based on fixed risk parameters.
///
/// # Errors
///
/// Returns an error if an input is invalid, decimal arithmetic overflows, or
/// the final size cannot be represented as a [`Quantity`].
#[expect(
    clippy::too_many_arguments,
    reason = "position sizing API mirrors fixed-risk inputs used by callers"
)]
pub fn calculate_fixed_risk_position_size(
    instrument: &InstrumentAny,
    entry: Price,
    stop_loss: Price,
    equity: Money,
    risk: Decimal,
    commission_rate: Decimal,
    exchange_rate: Decimal,
    hard_limit: Option<Decimal>,
    unit_batch_size: Decimal,
    units: usize,
) -> CorrectnessResult<Quantity> {
    check_positive_decimal(risk, "risk")?;
    check_predicate_true(
        exchange_rate >= Decimal::ZERO,
        "exchange_rate must be non-negative",
    )?;
    check_predicate_true(
        commission_rate >= Decimal::ZERO,
        "commission_rate must be non-negative",
    )?;

    if let Some(hard_limit) = hard_limit {
        check_positive_decimal(hard_limit, "hard_limit")?;
    }
    check_predicate_true(
        unit_batch_size >= Decimal::ZERO,
        "unit_batch_size must be non-negative",
    )?;
    check_positive_usize(units, "units")?;

    if exchange_rate.is_zero() {
        return Ok(Quantity::zero(instrument.size_precision()));
    }

    let risk_points = calculate_risk_ticks(entry, stop_loss, instrument)?;
    let risk_money = calculate_riskable_money(equity.as_decimal(), risk, commission_rate)?;

    if risk_points <= Decimal::ZERO {
        return Ok(Quantity::zero(instrument.size_precision()));
    }

    let mut position_size = risk_money
        .checked_div(exchange_rate)
        .and_then(|value| value.checked_div(risk_points))
        .and_then(|value| value.checked_div(instrument.price_increment().as_decimal()))
        .and_then(|value| value.checked_div(instrument.multiplier().as_decimal()))
        .ok_or_else(position_size_overflow)?;

    if let Some(hard_limit) = hard_limit {
        position_size = position_size.min(hard_limit);
    }

    let units_decimal = Decimal::from_usize(units).ok_or_else(position_size_overflow)?;
    let mut position_size_batched = position_size
        .checked_div(units_decimal)
        .map(|value| value.max(Decimal::ZERO))
        .ok_or_else(position_size_overflow)?;

    if unit_batch_size > Decimal::ZERO {
        position_size_batched = position_size_batched
            .checked_div(unit_batch_size)
            .map(|value| value.floor())
            .and_then(|value| value.checked_mul(unit_batch_size))
            .ok_or_else(position_size_overflow)?;
    }

    let final_size = instrument
        .max_quantity()
        .map_or(position_size_batched, |max_quantity| {
            position_size_batched.min(max_quantity.as_decimal())
        });

    instrument
        .try_make_qty_from_decimal(final_size, None)
        .map_err(|e| CorrectnessError::PredicateViolation {
            message: e.to_string(),
        })
}

fn calculate_risk_ticks(
    entry: Price,
    stop_loss: Price,
    instrument: &InstrumentAny,
) -> CorrectnessResult<Decimal> {
    entry
        .as_decimal()
        .checked_sub(stop_loss.as_decimal())
        .map(|value| value.abs())
        .and_then(|value| value.checked_div(instrument.price_increment().as_decimal()))
        .ok_or_else(position_size_overflow)
}

fn calculate_riskable_money(
    equity: Decimal,
    risk: Decimal,
    commission_rate: Decimal,
) -> CorrectnessResult<Decimal> {
    if equity <= Decimal::ZERO {
        return Ok(Decimal::ZERO);
    }

    let risk_money = equity
        .checked_mul(risk)
        .ok_or_else(position_size_overflow)?;
    let commission = risk_money
        .checked_mul(commission_rate)
        .and_then(|value| value.checked_mul(Decimal::TWO))
        .ok_or_else(position_size_overflow)?;

    risk_money
        .checked_sub(commission)
        .ok_or_else(position_size_overflow)
}

fn position_size_overflow() -> CorrectnessError {
    CorrectnessError::PredicateViolation {
        message: OVERFLOW_MESSAGE.to_string(),
    }
}
