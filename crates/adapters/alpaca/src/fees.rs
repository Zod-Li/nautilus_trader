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

//! Statutory regulatory fee schedule (`ALPACA_REG_ONLY`: sell-side SEC Section 31 + FINRA TAF)
//! for Alpaca US equity execution fills.

use nautilus_model::{
    enums::OrderSide,
    types::{Currency, Money},
};
use rust_decimal::{Decimal, RoundingStrategy};

use crate::error::{AlpacaError, AlpacaResult};

/// Statutory regulatory fee schedule for Alpaca US equities (`ALPACA_REG_ONLY`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlpacaRegFeeSchedule {
    /// SEC Section 31 fee rate per dollar of sell notional (default `0.0000278`).
    pub sec_section_31_rate: Decimal,
    /// FINRA Trading Activity Fee per sold share in USD (default `0.000166`).
    pub finra_taf_per_share_usd: Decimal,
    /// FINRA TAF per-order cap in USD (default `$8.30`).
    pub finra_taf_max_per_order_usd: Decimal,
}

impl Default for AlpacaRegFeeSchedule {
    fn default() -> Self {
        Self {
            sec_section_31_rate: Decimal::new(278, 7),
            finra_taf_per_share_usd: Decimal::new(166, 6),
            finra_taf_max_per_order_usd: Decimal::new(830, 2),
        }
    }
}

/// Inputs for computing incremental regulatory fees across cumulative partial fills of an order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncrementalFillFeeInput {
    /// Order side (`OrderSide::Buy` incurs zero regulatory fees; `OrderSide::Sell` incurs SEC + FINRA TAF).
    pub side: OrderSide,
    /// Incremental share quantity of this fill slice.
    pub fill_qty: Decimal,
    /// Execution price of this fill slice.
    pub fill_px: Decimal,
    /// Cumulative filled quantity previously reported for this order before this fill slice.
    pub prior_cum_qty: Decimal,
    /// Cumulative filled notional previously reported for this order before this fill slice.
    pub prior_cum_notional: Decimal,
}

/// Breakdown of incremental Alpaca regulatory fees in USD for a single fill slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncrementalFillFeeBreakdown {
    /// Broker execution commission (`0.00` under `ALPACA_REG_ONLY`).
    pub commission_usd: Decimal,
    /// Incremental SEC Section 31 regulatory fee in USD.
    pub sec_fee_usd: Decimal,
    /// Incremental FINRA Trading Activity Fee in USD.
    pub finra_taf_usd: Decimal,
    /// Sum of `commission_usd + sec_fee_usd + finra_taf_usd`.
    pub total_fee_usd: Decimal,
}

impl IncrementalFillFeeBreakdown {
    #[must_use]
    const fn zero() -> Self {
        let z = Decimal::ZERO;
        Self {
            commission_usd: z,
            sec_fee_usd: z,
            finra_taf_usd: z,
            total_fee_usd: z,
        }
    }
}

#[must_use]
fn ceil_cent(val: Decimal) -> Decimal {
    if val <= Decimal::ZERO {
        Decimal::new(0, 2)
    } else {
        val.round_dp_with_strategy(2, RoundingStrategy::ToPositiveInfinity)
    }
}

impl AlpacaRegFeeSchedule {
    /// Computes incremental sell-side SEC Section 31 and FINRA TAF regulatory fees.
    ///
    /// Buy-side fills and non-positive fill slices always return zero fees.
    #[must_use]
    pub fn compute_incremental_fee(
        &self,
        input: IncrementalFillFeeInput,
    ) -> IncrementalFillFeeBreakdown {
        if input.side != OrderSide::Sell
            || input.fill_qty <= Decimal::ZERO
            || input.fill_px <= Decimal::ZERO
        {
            return IncrementalFillFeeBreakdown::zero();
        }

        let prior_qty = input.prior_cum_qty.max(Decimal::ZERO);
        let prior_notional = input.prior_cum_notional.max(Decimal::ZERO);
        let cum_qty_after = prior_qty + input.fill_qty;
        let cum_notional_after = prior_notional + (input.fill_qty * input.fill_px);

        let sec_before = if prior_qty > Decimal::ZERO {
            ceil_cent(prior_notional * self.sec_section_31_rate)
        } else {
            Decimal::new(0, 2)
        };
        let sec_after = ceil_cent(cum_notional_after * self.sec_section_31_rate);
        let sec_fee_usd = (sec_after - sec_before).max(Decimal::new(0, 2));

        let taf_before = if prior_qty > Decimal::ZERO {
            self.finra_taf_max_per_order_usd
                .min(ceil_cent(self.finra_taf_per_share_usd * prior_qty))
        } else {
            Decimal::new(0, 2)
        };
        let taf_after = self
            .finra_taf_max_per_order_usd
            .min(ceil_cent(self.finra_taf_per_share_usd * cum_qty_after));
        let finra_taf_usd = (taf_after - taf_before).max(Decimal::new(0, 2));

        let commission_usd = Decimal::new(0, 2);
        let total_fee_usd = sec_fee_usd + finra_taf_usd;
        IncrementalFillFeeBreakdown {
            commission_usd,
            sec_fee_usd,
            finra_taf_usd,
            total_fee_usd,
        }
    }

    /// Converts [`Self::compute_incremental_fee`] total USD fee into a Nautilus [`Money`].
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::AlpacaError::Parse`] if the decimal fee cannot be represented as `Money`.
    pub fn compute_fill_money(&self, input: IncrementalFillFeeInput) -> AlpacaResult<Money> {
        let breakdown = self.compute_incremental_fee(input);
        Money::from_decimal(breakdown.total_fee_usd, Currency::USD()).map_err(|e| {
            AlpacaError::Parse(format!(
                "invalid regulatory fee Money '{}': {e}",
                breakdown.total_fee_usd
            ))
        })
    }
}
