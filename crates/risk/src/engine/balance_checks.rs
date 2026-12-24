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

use super::{AccountRisk, PositionQtyReservation, RiskCheck};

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

pub(super) fn pending_clique_exposure_with_parents_raw(
    orders: &[(&OrderAny, QuantityRaw, Option<(ClientOrderId, QuantityRaw)>)],
) -> QuantityRaw {
    let mut cliques: Vec<(Vec<&OrderAny>, QuantityRaw, Option<(ClientOrderId, QuantityRaw)>)> =
        Vec::new();
    for &(order, qty, parent_opt) in orders {
        if let Some((members, max_qty, shared_parent)) = cliques
            .iter_mut()
            .find(|(members, _, _)| members.iter().all(|m| is_mutually_shared_contingency(order, m)))
        {
            members.push(order);
            *max_qty = (*max_qty).max(qty);
            *shared_parent = match (*shared_parent, parent_opt) {
                (Some((pid1, cap1)), Some((pid2, cap2))) if pid1 == pid2 => {
                    Some((pid1, cap1.min(cap2)))
                }
                _ => None,
            };
        } else {
            cliques.push((vec![order], qty, parent_opt));
        }
    }
    let mut parent_remaining: AHashMap<ClientOrderId, QuantityRaw> = AHashMap::new();
    cliques.into_iter().fold(0, |acc, (_, max_qty, shared_parent)| {
        let mut eff = max_qty;
        if let Some((pid, cap)) = shared_parent {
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
    pub(super) fn cached_oto_parent_cap(
        &self,
        order: &OrderAny,
    ) -> Option<(ClientOrderId, QuantityRaw)> {
        let parent_cid = order.parent_order_id()?;
        let cache = self.engine.cache.borrow();
        cache
            .order(&parent_cid)
            .filter(|parent| {
                (parent.is_open() || parent.is_inflight())
                    && is_valid_opposite_oto_parent(order, parent)
            })
            .map(|parent| (parent_cid, parent.leaves_qty().raw()))
    }

    fn candidate_oto_parent_cap(&self, order: &OrderAny) -> Option<(ClientOrderId, QuantityRaw)> {
        let parent_cid = order.parent_order_id()?;
        if let Some(&parent) = self
            .batch_orders
            .iter()
            .find(|o| o.client_order_id() == parent_cid)
        {
            let cap = if matches!(self.check, RiskCheck::Modify(_)) {
                parent.leaves_qty().raw()
            } else {
                parent.quantity().raw()
            };
            return is_valid_opposite_oto_parent(order, parent).then_some((parent_cid, cap));
        }
        if matches!(self.check, RiskCheck::Modify(_)) {
            return self.cached_oto_parent_cap(order);
        }
        None
    }

    fn evaluate_sequential_reducing(
        &self,
        order: &OrderAny,
        candidate_qty_raw: QuantityRaw,
    ) -> (bool, Option<(ClientOrderId, QuantityRaw)>) {
        let (position_qty_raw, unmodified) = match order.order_side() {
            OrderSide::Sell => (self.long_position_qty_raw, &self.unmodified_sell_pending),
            OrderSide::Buy => (self.short_position_qty_raw, &self.unmodified_buy_pending),
        };
        let parent_opt = self.candidate_oto_parent_cap(order);
        let mut combined: Vec<(&OrderAny, QuantityRaw, Option<(ClientOrderId, QuantityRaw)>)> =
            Vec::with_capacity(unmodified.len() + self.reserved_batch.len() + 1);
        for (pending, qty, p_opt) in unmodified {
            combined.push((pending, *qty, *p_opt));
        }
        for &(idx, reserved, p_opt) in &self.reserved_batch {
            if let Some(&prev) = self.batch_orders.get(idx)
                && prev.order_side() == order.order_side()
            {
                combined.push((prev, reserved, p_opt));
            }
        }
        combined.push((order, candidate_qty_raw, parent_opt));
        let total_required = pending_clique_exposure_with_parents_raw(&combined);
        let fits = (position_qty_raw > 0 || parent_opt.is_some())
            && total_required <= position_qty_raw;
        (fits, parent_opt)
    }

    fn evaluate_reduce_only_exposure(
        &self,
        order: &OrderAny,
        candidate_qty_raw: QuantityRaw,
    ) -> (bool, QuantityRaw, QuantityRaw, Option<(ClientOrderId, QuantityRaw)>) {
        let (position_qty_raw, unmodified, available_before_batch) = match order.order_side() {
            OrderSide::Sell => (
                self.long_position_qty_raw,
                &self.unmodified_sell_pending,
                self.available_long_qty_raw,
            ),
            OrderSide::Buy => (
                self.short_position_qty_raw,
                &self.unmodified_buy_pending,
                self.available_short_qty_raw,
            ),
        };
        let parent_opt = self.candidate_oto_parent_cap(order);
        let mut combined: Vec<(&OrderAny, QuantityRaw, Option<(ClientOrderId, QuantityRaw)>)> =
            Vec::with_capacity(unmodified.len() + self.batch_orders.len() + 1);
        for (pending, qty, p_opt) in unmodified {
            combined.push((pending, *qty, *p_opt));
        }
        for &(idx, reserved, p_opt) in &self.reserved_batch {
            if let Some(&prev) = self.batch_orders.get(idx)
                && prev.order_side() == order.order_side()
            {
                combined.push((prev, reserved, p_opt));
            }
        }
        if let RiskCheck::Modify(originals) = self.check {
            for orig in originals {
                let cid = orig.client_order_id();
                if orig.order_side() != order.order_side() || cid == order.client_order_id() {
                    continue;
                }
                let already_reserved = self.reserved_batch.iter().any(|&(idx, _, _)| {
                    self.batch_orders
                        .get(idx)
                        .is_some_and(|b| b.client_order_id() == cid)
                });
                if !already_reserved {
                    let mod_qty = self.engine.pending_modify_qty_raw(
                        self.account.id(),
                        self.instrument.id(),
                        order.order_side(),
                        orig,
                    );
                    let proj_qty = self
                        .batch_orders
                        .iter()
                        .find(|b| b.client_order_id() == cid)
                        .map_or(0, |b| b.leaves_qty().raw());
                    let hold_qty = orig.leaves_qty().raw().max(proj_qty).max(mod_qty);
                    combined.push((orig, hold_qty, self.cached_oto_parent_cap(orig)));
                }
            }
        }
        let prior_required = pending_clique_exposure_with_parents_raw(&combined);
        let unmodified_exposure = position_qty_raw.saturating_sub(available_before_batch);
        let prior_batch_cum = prior_required.saturating_sub(unmodified_exposure);
        combined.push((order, candidate_qty_raw, parent_opt));
        let total_required = pending_clique_exposure_with_parents_raw(&combined);
        let fits = (position_qty_raw > 0 || parent_opt.is_some())
            && total_required <= position_qty_raw;
        (fits, prior_batch_cum, available_before_batch, parent_opt)
    }

    pub(super) fn evaluate_original_reducing(
        &self,
        original: &OrderAny,
        qty_raw: QuantityRaw,
    ) -> bool {
        let (position_qty_raw, unmodified) = match original.order_side() {
            OrderSide::Sell => (self.long_position_qty_raw, &self.unmodified_sell_pending),
            OrderSide::Buy => (self.short_position_qty_raw, &self.unmodified_buy_pending),
        };
        let orig_parent = self.cached_oto_parent_cap(original);
        if position_qty_raw == 0 && orig_parent.is_none() {
            return false;
        }
        let mut combined: Vec<(&OrderAny, QuantityRaw, Option<(ClientOrderId, QuantityRaw)>)> =
            Vec::with_capacity(unmodified.len() + self.checked_originals.len() + 1);
        for (pending, qty, p_opt) in unmodified {
            combined.push((pending, *qty, *p_opt));
        }
        for &(prev_orig, prev_qty, prev_parent) in &self.checked_originals {
            if prev_orig.order_side() == original.order_side() {
                combined.push((prev_orig, prev_qty, prev_parent));
            }
        }
        combined.push((original, qty_raw, orig_parent));
        pending_clique_exposure_with_parents_raw(&combined) <= position_qty_raw
    }

    pub(super) fn fits_available_reduce_only(&self, order: &OrderAny) -> bool {
        if !order.is_reduce_only() || matches!(self.account, AccountAny::Wallet(_)) {
            return false;
        }
        let qty_raw = if matches!(self.check, RiskCheck::Modify(_)) {
            order.leaves_qty().raw()
        } else {
            order.quantity().raw()
        };
        self.evaluate_reduce_only_exposure(order, qty_raw).0
    }

    pub(super) fn can_bypass_no_market_price(&self, order: &OrderAny) -> bool {
        !order.is_quote_quantity() && self.fits_available_reduce_only(order)
    }

    pub(super) fn is_verified_reducing_order(&self, order: &OrderAny) -> bool {
        self.fits_available_reduce_only(order)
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
            && self.evaluate_sequential_reducing(order, order.quantity().raw()).0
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
        let (seq_fits, parent_opt) = self.evaluate_sequential_reducing(order, quantity.raw());

        if order.is_reduce_only() && !matches!(self.account, AccountAny::Wallet(_)) && !self.full_position_exit {
            let (ro_fits, prior_batch_cum, available_qty_raw, _) =
                self.evaluate_reduce_only_exposure(order, quantity.raw());
            if !ro_fits {
                let precision = self.instrument.size_precision();
                self.check.reject(
                    self.engine,
                    order,
                    &format!(
                        "REDUCE_ONLY_EXCEEDS_AVAILABLE_POSITION: side={}, quantity={}, cumulative={}, available={}",
                        order.order_side(),
                        quantity,
                        Quantity::from_raw(prior_batch_cum, precision),
                        Quantity::from_raw(available_qty_raw, precision),
                    ),
                );
                return PositionReservation::Rejected;
            }
        }

        let reducing = self.full_position_exit || seq_fits;
        match order.order_side() {
            OrderSide::Buy => self.cum_buy_qty_raw = self.cum_buy_qty_raw.saturating_add(reserved),
            OrderSide::Sell => {
                self.cum_sell_qty_raw = self.cum_sell_qty_raw.saturating_add(reserved);
            }
        }
        if let Some(batch_idx) = self
            .batch_orders
            .iter()
            .position(|candidate| candidate.client_order_id() == order.client_order_id())
        {
            self.reserved_batch.push((batch_idx, reserved, parent_opt));
        }

        let cash_buy_unmarked =
            matches!(self.account, AccountAny::Cash(_)) && order.is_buy() && !order.is_reduce_only();
        if !matches!(self.account, AccountAny::Wallet(_)) && !cash_buy_unmarked && reserved > 0 {
            let is_modify = matches!(self.check, RiskCheck::Modify(_));
            let orig_leaves_raw = self
                .check
                .original(order)
                .map_or(0, |orig| orig.leaves_qty().raw());
            let persist_qty = if is_modify {
                (quantity.raw() > orig_leaves_raw).then_some(quantity.raw())
            } else {
                Some(reserved)
            };
            if let Some(quantity_raw) = persist_qty {
                self.position_reservations.push(PositionQtyReservation {
                    client_order_id: order.client_order_id(),
                    account_id: self.account.id(),
                    instrument_id: self.instrument.id(),
                    order_side: order.order_side(),
                    quantity_raw,
                    is_modify,
                    command_id: None,
                    oto_parent: parent_opt,
                });
            }
        }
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
