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

//! Balance-checking and unpriced reduce-only helpers for [`AccountRisk`].

use nautilus_model::{
    accounts::{Account, AccountAny},
    enums::{OrderSide, PriceType},
    events::OrderDeniedReason,
    instruments::Instrument,
    orders::{Order, OrderAny},
    types::{Currency, Money, Price, Quantity, quantity::QuantityRaw},
};
use rust_decimal::Decimal;

use super::{AccountRisk, RiskCheck};

impl AccountRisk<'_> {
    pub(super) fn can_bypass_no_market_price(&self, order: &OrderAny) -> bool {
        if !order.is_reduce_only()
            || order.is_quote_quantity()
            || matches!(self.account, AccountAny::Wallet(_))
        {
            return false;
        }
        let qty_raw = if matches!(self.check, RiskCheck::Modify(_)) {
            order.leaves_qty().raw()
        } else {
            order.quantity().raw()
        };
        match order.order_side() {
            OrderSide::Sell => {
                self.available_long_qty_raw > 0
                    && self.cum_sell_qty_raw + qty_raw <= self.available_long_qty_raw
            }
            OrderSide::Buy => {
                self.available_short_qty_raw > 0
                    && self.cum_buy_qty_raw + qty_raw <= self.available_short_qty_raw
            }
        }
    }

    pub(super) fn maybe_check_unpriced_spot_sell(&mut self, order: &OrderAny) -> Result<(), ()> {
        if order.is_quote_quantity() || !order.is_sell() || self.is_unpriced_sell_reducing(order) {
            return Ok(());
        }
        if let Some(unleveraged) = cash_or_wallet_account(&self.account)
            && unleveraged.base_currency().is_none()
            && let Some(base_currency) = self.instrument.base_currency()
        {
            let base_free = self.balance_free(order, base_currency)?;
            self.engine.check_cash_sell_balance(
                self.check,
                unleveraged,
                self.allow_borrowing,
                order,
                order.quantity(),
                base_free,
                &mut self.cum_notional_sell,
            )?;
        }
        Ok(())
    }

    fn is_unpriced_sell_reducing(&self, order: &OrderAny) -> bool {
        !matches!(self.account, AccountAny::Wallet(_))
            && (order.is_reduce_only()
                || (self.available_long_qty_raw > 0
                    && self.cum_sell_qty_raw + order.quantity().raw()
                        <= self.available_long_qty_raw))
    }

    pub(super) fn check_balance(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        price: Option<Price>,
        original: Option<(Price, Quantity, bool)>,
        reserved_quantity: QuantityRaw,
    ) -> bool {
        let Some(price) = price else {
            return self.check_unpriced_balance_bypass(order, quantity, reserved_quantity);
        };

        let Ok((notional, impact)) = self.balance_impact(order, quantity, price) else {
            return false;
        };

        if self.engine.config.debug {
            log::debug!("Balance impact: {impact}");
        }

        if self.reserve_position(order, quantity, reserved_quantity) {
            if self.engine.config.debug {
                log::debug!("Position-reducing order skips balance check");
            }
            return true;
        }

        self.check_funded_balance(order, quantity, notional, impact, original)
    }

    fn check_unpriced_balance_bypass(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        reserved_quantity: QuantityRaw,
    ) -> bool {
        if self.can_bypass_no_market_price(order)
            && self.reserve_position(order, quantity, reserved_quantity)
        {
            if self.engine.config.debug {
                log::debug!("Position-reducing order skips balance check");
            }
            return true;
        }
        self.engine
            .deny_no_market_price(self.instrument.id(), order, self.check);
        false
    }

    fn check_funded_balance(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        notional: Money,
        impact: Money,
        original: Option<(Price, Quantity, bool)>,
    ) -> bool {
        let Ok(impact) = self.balance_increase(order, impact, original) else {
            return false;
        };

        let is_debit = order.is_buy() || matches!(self.account, AccountAny::Betting(_));
        if self.is_zero_impact_modify(impact, is_debit) {
            return true;
        }

        let Ok(impact) = self.account_currency_amount(order, impact) else {
            return false;
        };

        if !self.check_single_order_free_balance(order, notional, impact) {
            return false;
        }

        self.apply_balance_impact(order, quantity, impact, is_debit, original)
    }

    fn is_zero_impact_modify(&self, impact: Money, is_debit: bool) -> bool {
        matches!(self.check, RiskCheck::Modify(_))
            && impact.is_zero()
            && (is_debit || self.account.base_currency().is_some())
    }

    fn check_single_order_free_balance(
        &self,
        order: &OrderAny,
        notional: Money,
        impact: Money,
    ) -> bool {
        let Ok(free) = self.balance_free(order, impact.currency) else {
            return false;
        };

        if !self.allow_borrowing && free.as_decimal() + impact.as_decimal() < Decimal::ZERO {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::NotionalExceedsFreeBalance {
                    free_balance: free,
                    notional,
                }
                .to_string(),
            );
            return false;
        }

        true
    }

    fn apply_balance_impact(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        impact: Money,
        is_debit: bool,
        original: Option<(Price, Quantity, bool)>,
    ) -> bool {
        if is_debit {
            return self.check_cumulative_balance(order, -impact);
        }

        // Without an instrument base currency there is no asset to check, so fall through to
        // `check_asset_balance` rather than comparing sale proceeds against free collateral.
        if self.instrument.base_currency().is_some() && self.account.base_currency().is_some() {
            return self.check_cumulative_balance(order, impact);
        }

        self.check_asset_balance(order, quantity, original)
    }

    pub(super) fn reserve_position(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        reserved: QuantityRaw,
    ) -> bool {
        let (cumulative, available) = match order.order_side() {
            OrderSide::Buy => (&mut self.cum_buy_qty_raw, self.available_short_qty_raw),
            OrderSide::Sell => (&mut self.cum_sell_qty_raw, self.available_long_qty_raw),
        };

        let reducing = self.full_position_exit
            || (order.is_reduce_only()
                && (matches!(self.account, AccountAny::Margin(_)) || order.is_sell()))
            || *cumulative + quantity.raw() <= available;
        *cumulative += reserved;
        reducing && !matches!(self.account, AccountAny::Wallet(_))
    }

    fn calculate_notional(
        &self,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
    ) -> Result<Money, ()> {
        self.instrument
            .try_calculate_notional_value(quantity, price, None)
            .map_err(|e| {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::NotionalCalculationFailed {
                        detail: e.to_string(),
                    }
                    .to_string(),
                );
            })
    }

    fn balance_impact(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
    ) -> Result<(Money, Money), ()> {
        let notional = self.calculate_notional(order, quantity, price)?;

        let impact = if let AccountAny::Betting(betting) = &mut self.account {
            -betting
                .calculate_balance_locked(
                    self.instrument,
                    order.order_side(),
                    quantity,
                    price,
                    None,
                )
                .map_err(|e| {
                    self.check.reject(
                        self.engine,
                        order,
                        &OrderDeniedReason::BettingBalanceLockedCalculationFailed {
                            detail: e.to_string(),
                        }
                        .to_string(),
                    );
                })?
        } else if let Some(funding) =
            self.wallet_buy_funding(order, quantity, price, notional.currency)
        {
            let funding = funding.map_err(|detail| {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::NotionalCalculationFailed { detail }.to_string(),
                );
            })?;

            // Denials report the amount checked against free balance
            return Ok((funding, -funding));
        } else {
            match order.order_side() {
                OrderSide::Buy => -notional,
                OrderSide::Sell => notional,
            }
        };

        Ok((notional, impact))
    }

    // A wallet locks the quote amount of a quote-quantity buy, and the notional of any other buy
    // rounded up at the observed balance precision, so that amount is checked and reserved.
    // Without an observed balance in the funding currency, the buy is checked against zero free
    // balance
    fn wallet_buy_funding(
        &self,
        order: &OrderAny,
        quantity: Quantity,
        price: Price,
        notional_currency: Currency,
    ) -> Option<Result<Money, String>> {
        let AccountAny::Wallet(wallet) = &self.account else {
            return None;
        };

        if !order.is_buy() {
            return None;
        }

        if order.is_quote_quantity() {
            let quote_currency = self.instrument.quote_currency();
            let currency = wallet
                .balance_total(Some(quote_currency))
                .map_or(quote_currency, |observed| observed.currency);
            return Some(
                Money::from_quantity(order.leaves_qty(), currency).map_err(|e| e.to_string()),
            );
        }

        wallet.balance_total(Some(notional_currency))?;
        Some(
            wallet
                .calculate_balance_locked(self.instrument, OrderSide::Buy, quantity, price, None)
                .map_err(|e| e.to_string()),
        )
    }

    fn previous_balance_exposure(
        &mut self,
        order: &OrderAny,
        price: Price,
        quantity: Quantity,
        currency: Currency,
    ) -> Result<Money, String> {
        if let AccountAny::Betting(betting) = &mut self.account {
            return betting
                .calculate_balance_locked(
                    self.instrument,
                    order.order_side(),
                    quantity,
                    price,
                    None,
                )
                .map_err(|e| e.to_string());
        }
        if let Some(funding) = self
            .check
            .original(order)
            .and_then(|orig| self.wallet_buy_funding(orig, quantity, price, currency))
        {
            return funding;
        }
        self.instrument
            .try_calculate_notional_value(quantity, price, None)
            .map_err(|e| e.to_string())
    }

    fn balance_increase(
        &mut self,
        order: &OrderAny,
        impact: Money,
        original: Option<(Price, Quantity, bool)>,
    ) -> Result<Money, ()> {
        let Some((price, quantity, was_reducing)) = original else {
            return Ok(impact);
        };

        let previous = if was_reducing {
            Ok(Money::zero(impact.currency))
        } else {
            self.previous_balance_exposure(order, price, quantity, impact.currency)
        }
        .map_err(|detail| {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::NotionalCalculationFailed { detail }.to_string(),
            );
        })?;

        let is_debit = order.is_buy() || matches!(self.account, AccountAny::Betting(_));
        let current = if is_debit { -impact } else { impact };
        let increase = self
            .engine
            .check_risk_increase(self.check, order, current, previous)
            .ok_or(())?;
        Ok(if is_debit { -increase } else { increase })
    }

    fn check_cumulative_balance(&mut self, order: &OrderAny, required: Money) -> bool {
        let cumulative = match order.order_side() {
            OrderSide::Buy => &mut self.cum_notional_buy,
            OrderSide::Sell => &mut self.cum_notional_sell,
        };

        if !self
            .engine
            .accumulate_notional(self.check, order, cumulative, required)
        {
            return false;
        }

        if self.engine.config.debug {
            log::debug!(
                "Cumulative balance required for {}: {cumulative:?}",
                order.order_side()
            );
        }

        let cumulative = *cumulative;
        let Ok(free) = self.balance_free(order, required.currency) else {
            return false;
        };

        if !self.allow_borrowing
            && let Some(total) = cumulative
            && total > free
        {
            self.check.reject(
                self.engine,
                order,
                &OrderDeniedReason::CumulativeNotionalExceedsFreeBalance {
                    free_balance: free,
                    cumulative_notional: total,
                }
                .to_string(),
            );

            return false;
        }

        self.reserve_balance(order, required);
        true
    }

    pub(super) fn account_currency_amount(
        &self,
        order: &OrderAny,
        amount: Money,
    ) -> Result<Money, ()> {
        let Some(currency) = self.account.base_currency() else {
            return Ok(amount);
        };

        if amount.currency == currency {
            return Ok(amount);
        }

        if amount.is_zero() {
            return Ok(Money::zero(currency));
        }

        // Match the portfolio's order-funding conversion convention
        let price_type = match order.order_side() {
            OrderSide::Buy => PriceType::Bid,
            OrderSide::Sell => PriceType::Ask,
        };

        let xrate = self.engine.cache.borrow().try_get_xrate(
            self.instrument.id().venue,
            amount.currency,
            currency,
            price_type,
        );
        xrate
            .map_err(|e| e.to_string())
            .and_then(|xrate| {
                let xrate = xrate.ok_or_else(|| {
                    format!("No exchange rate from {} to {currency}", amount.currency)
                })?;

                let value = amount.as_decimal().checked_mul(xrate).ok_or_else(|| {
                    "Account currency conversion exceeds Decimal bounds".to_string()
                })?;

                Money::from_decimal(value, currency).map_err(|e| e.to_string())
            })
            .map_err(|e| {
                self.check.reject(
                    self.engine,
                    order,
                    &OrderDeniedReason::ValidationFailed {
                        detail: format!("Account currency conversion failed: {e}"),
                    }
                    .to_string(),
                );
            })
    }

    fn check_asset_balance(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        original: Option<(Price, Quantity, bool)>,
    ) -> bool {
        let Some(base_currency) = self.instrument.base_currency() else {
            return true;
        };

        let Ok(base_free) = self.balance_free(order, base_currency) else {
            return false;
        };

        let Some(account) = cash_or_wallet_account(&self.account) else {
            unreachable!()
        };

        let quantity = match original {
            Some((_, previous, false)) => quantity.saturating_sub(previous),
            _ => quantity,
        };

        let Ok(cash_value) = self.engine.check_cash_sell_balance(
            self.check,
            account,
            self.allow_borrowing,
            order,
            quantity,
            base_free,
            &mut self.cum_notional_sell,
        ) else {
            return false;
        };

        self.reserve_balance(order, cash_value);
        true
    }
}

// Returns cash and wallet accounts for sell-balance checks; margin and betting accounts
// follow their own sell paths.
fn cash_or_wallet_account(account: &AccountAny) -> Option<&dyn Account> {
    match account {
        AccountAny::Cash(cash) => Some(cash),
        AccountAny::Wallet(wallet) => Some(wallet),
        AccountAny::Margin(_) | AccountAny::Betting(_) => None,
    }
}
