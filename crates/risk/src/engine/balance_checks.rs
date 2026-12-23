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

use ahash::AHashMap;
use nautilus_model::{
    accounts::{Account, AccountAny},
    enums::{ContingencyType, OrderSide, PriceType},
    events::OrderDeniedReason,
    identifiers::ClientOrderId,
    instruments::Instrument,
    orders::{Order, OrderAny},
    types::{Currency, Money, Price, Quantity, quantity::QuantityRaw},
};
use rust_decimal::Decimal;

use super::{AccountRisk, RiskCheck};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PositionReservation {
    Reducing,
    NotReducing,
    Rejected,
}

pub(super) fn is_mutually_shared_contingency(a: &OrderAny, b: &OrderAny) -> bool {
    if a.client_order_id() == b.client_order_id() {
        return false;
    }
    let both_shared = matches!(
        (a.contingency_type(), b.contingency_type()),
        (Some(ContingencyType::Oco), Some(ContingencyType::Oco))
            | (Some(ContingencyType::Ouo), Some(ContingencyType::Ouo))
    );
    both_shared
        && a.linked_order_ids()
            .is_some_and(|ids| ids.contains(&b.client_order_id()))
        && b.linked_order_ids()
            .is_some_and(|ids| ids.contains(&a.client_order_id()))
}

fn clique_exposure_raw<T>(items: &[(&OrderAny, QuantityRaw, T)]) -> QuantityRaw {
    let mut cliques: Vec<(Vec<&OrderAny>, QuantityRaw)> = Vec::new();
    for &(order, qty, _) in items {
        if let Some((members, max_qty)) = cliques
            .iter_mut()
            .find(|(members, _)| members.iter().all(|m| is_mutually_shared_contingency(order, m)))
        {
            members.push(order);
            *max_qty = (*max_qty).max(qty);
        } else {
            cliques.push((vec![order], qty));
        }
    }
    cliques
        .into_iter()
        .fold(0, |acc, (_, max_q)| acc.saturating_add(max_q))
}

pub(super) fn pending_clique_exposure_with_parents_raw(
    orders: &[(&OrderAny, QuantityRaw, Option<(ClientOrderId, QuantityRaw)>)],
) -> QuantityRaw {
    let mut cliques: Vec<(Vec<&OrderAny>, QuantityRaw, AHashMap<ClientOrderId, QuantityRaw>)> =
        Vec::new();
    for &(order, qty, parent_opt) in orders {
        if let Some((members, max_qty, parent_caps)) = cliques
            .iter_mut()
            .find(|(members, _, _)| members.iter().all(|m| is_mutually_shared_contingency(order, m)))
        {
            members.push(order);
            *max_qty = (*max_qty).max(qty);
            if let Some((pid, cap)) = parent_opt {
                parent_caps
                    .entry(pid)
                    .and_modify(|c| *c = (*c).max(cap))
                    .or_insert(cap);
            }
        } else {
            let mut parent_caps = AHashMap::new();
            if let Some((pid, cap)) = parent_opt {
                parent_caps.insert(pid, cap);
            }
            cliques.push((vec![order], qty, parent_caps));
        }
    }
    let mut parent_remaining: AHashMap<ClientOrderId, QuantityRaw> = AHashMap::new();
    cliques.into_iter().fold(0, |acc, (_, max_qty, parent_caps)| {
        let mut eff = max_qty;
        for (pid, cap) in parent_caps {
            let rem = parent_remaining.entry(pid).or_insert(cap);
            let used = eff.min(*rem);
            *rem = rem.saturating_sub(used);
            eff = eff.saturating_sub(used);
        }
        acc.saturating_add(eff)
    })
}

pub(super) fn is_valid_opposite_oto_parent(child: &OrderAny, parent: &OrderAny) -> bool {
    child.parent_order_id() == Some(parent.client_order_id())
        && parent.contingency_type() == Some(ContingencyType::Oto)
        && parent
            .linked_order_ids()
            .is_some_and(|ids| ids.contains(&child.client_order_id()))
        && !parent.is_reduce_only()
        && parent.instrument_id() == child.instrument_id()
        && parent.order_side() != child.order_side()
}

impl AccountRisk<'_> {
    pub(super) fn fits_available_reduce_only(&self, order: &OrderAny) -> bool {
        if !order.is_reduce_only() || matches!(self.account, AccountAny::Wallet(_)) {
            return false;
        }
        let qty_raw = if matches!(self.check, RiskCheck::Modify(_)) {
            order.leaves_qty().raw()
        } else {
            order.quantity().raw()
        };
        let (cumulative, available) = match order.order_side() {
            OrderSide::Sell => (self.cum_sell_qty_raw, self.available_long_qty_raw),
            OrderSide::Buy => (self.cum_buy_qty_raw, self.available_short_qty_raw),
        };
        let effective_available = available.saturating_add(self.linked_oto_entry_capacity_raw(order));
        let effective_cum = cumulative.saturating_sub(self.shared_batch_overlap_raw(order, qty_raw));
        effective_available > 0
            && effective_cum
                .checked_add(qty_raw)
                .is_some_and(|total| total <= effective_available)
    }

    pub(super) fn can_bypass_no_market_price(&self, order: &OrderAny) -> bool {
        !order.is_quote_quantity() && self.fits_available_reduce_only(order)
    }

    pub(super) fn is_verified_reducing_order(&self, order: &OrderAny) -> bool {
        self.fits_available_reduce_only(order)
    }

    fn linked_oto_entry_capacity_raw(&self, order: &OrderAny) -> QuantityRaw {
        let Some(parent_cid) = order.parent_order_id() else {
            return 0;
        };
        if let Some(&parent) = self
            .batch_orders
            .iter()
            .find(|o| o.client_order_id() == parent_cid)
        {
            return if is_valid_opposite_oto_parent(order, parent) {
                parent.quantity().raw()
            } else {
                0
            };
        }
        let cache = self.engine.cache.borrow();
        let Some(parent) = cache.order(&parent_cid) else {
            return 0;
        };
        if (parent.is_open() || parent.is_inflight()) && is_valid_opposite_oto_parent(order, &parent)
        {
            parent.leaves_qty().raw()
        } else {
            0
        }
    }

    fn shared_batch_overlap_raw(&self, order: &OrderAny, candidate_qty: QuantityRaw) -> QuantityRaw {
        let mut prior: Vec<(&OrderAny, QuantityRaw, ())> = self
            .reserved_batch
            .iter()
            .filter_map(|&(idx, reserved)| {
                let prev = *self.batch_orders.get(idx)?;
                (prev.order_side() == order.order_side()).then_some((prev, reserved, ()))
            })
            .collect();
        if prior.is_empty() {
            return 0;
        }
        let before = clique_exposure_raw(&prior);
        prior.push((order, candidate_qty, ()));
        let after = clique_exposure_raw(&prior);
        let delta = after.saturating_sub(before);
        candidate_qty.saturating_sub(delta)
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
            && self.available_long_qty_raw > 0
            && self
                .cum_sell_qty_raw
                .checked_add(order.quantity().raw())
                .is_some_and(|total| total <= self.available_long_qty_raw)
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

        match self.reserve_position(order, quantity, reserved_quantity) {
            PositionReservation::Reducing => {
                if self.engine.config.debug {
                    log::debug!("Position-reducing order skips balance check");
                }
                return true;
            }
            PositionReservation::Rejected => return false,
            PositionReservation::NotReducing => {}
        }

        self.check_funded_balance(order, quantity, notional, impact, original)
    }

    fn check_unpriced_balance_bypass(
        &mut self,
        order: &OrderAny,
        quantity: Quantity,
        reserved_quantity: QuantityRaw,
    ) -> bool {
        if self.can_bypass_no_market_price(order) {
            match self.reserve_position(order, quantity, reserved_quantity) {
                PositionReservation::Reducing => {
                    if self.engine.config.debug {
                        log::debug!("Position-reducing order skips balance check");
                    }
                    return true;
                }
                PositionReservation::Rejected => return false,
                PositionReservation::NotReducing => {}
            }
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
    ) -> PositionReservation {
        let oto_capacity = self.linked_oto_entry_capacity_raw(order);
        let shared_overlap = self.shared_batch_overlap_raw(order, quantity.raw());
        let (cumulative, available) = match order.order_side() {
            OrderSide::Buy => (&mut self.cum_buy_qty_raw, self.available_short_qty_raw),
            OrderSide::Sell => (&mut self.cum_sell_qty_raw, self.available_long_qty_raw),
        };

        let effective_available = available.saturating_add(oto_capacity);
        let effective_cum = cumulative.saturating_sub(shared_overlap);
        let fits_available = effective_available > 0
            && effective_cum
                .checked_add(quantity.raw())
                .is_some_and(|total| total <= effective_available);

        if order.is_reduce_only()
            && !matches!(self.account, AccountAny::Wallet(_))
            && !self.full_position_exit
            && !fits_available
        {
            let precision = self.instrument.size_precision();
            self.check.reject(
                self.engine,
                order,
                &format!(
                    "REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION: side={}, quantity={}, cumulative={}, available={}",
                    order.order_side(),
                    quantity,
                    Quantity::from_raw(effective_cum, precision),
                    Quantity::from_raw(effective_available, precision),
                ),
            );
            return PositionReservation::Rejected;
        }

        let reducing = self.full_position_exit || fits_available;
        *cumulative = cumulative.saturating_add(reserved.saturating_sub(shared_overlap));
        if let Some(batch_idx) = self
            .batch_orders
            .iter()
            .position(|candidate| candidate.client_order_id() == order.client_order_id())
        {
            self.reserved_batch.push((batch_idx, reserved));
        }

        let cash_buy_unmarked =
            matches!(self.account, AccountAny::Cash(_)) && order.is_buy() && !order.is_reduce_only();
        if reducing && !matches!(self.account, AccountAny::Wallet(_)) && !cash_buy_unmarked {
            PositionReservation::Reducing
        } else {
            PositionReservation::NotReducing
        }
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
