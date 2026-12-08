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

//! Idempotent fill deduplication and cumulative watermark tracking across Alpaca
//! WebSocket `trade_updates` and REST reconciliation fills.

use indexmap::{IndexMap, IndexSet};
use nautilus_model::{
    identifiers::{ClientOrderId, TradeId, VenueOrderId},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

use crate::{
    error::AlpacaResult,
    http::parse::{
        DEFAULT_EQUITY_PRICE_PRECISION, decimal_to_price, decimal_to_quantity,
        derive_deterministic_fill_trade_id,
    },
};

const MAX_FILL_DEDUP_CAPACITY: usize = 50_000;

/// Inputs for deduplicating and claiming an incremental WebSocket fill slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WsFillClaimInput {
    /// Venue order identifier.
    pub venue_order_id: VenueOrderId,
    /// Canonical client order identifier.
    pub client_order_id: ClientOrderId,
    /// Optional execution trade identifier from WebSocket frame.
    pub trade_id: Option<TradeId>,
    /// Incremental fill quantity from WebSocket frame.
    pub last_qty: Option<Quantity>,
    /// Incremental fill price from WebSocket frame.
    pub last_px: Option<Price>,
    /// Reported cumulative filled quantity.
    pub cum_qty: Quantity,
    /// Total order quantity.
    pub order_qty: Quantity,
    /// Target share size precision.
    pub size_precision: u8,
}

/// Claimed incremental WebSocket fill with prior cumulative baseline for fee calculation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimedWsFill {
    /// Resolved deduplicated trade identifier.
    pub trade_id: TradeId,
    /// Incremental fill quantity to emit.
    pub emit_qty: Quantity,
    /// Prior cumulative filled quantity before this slice.
    pub prior_cum_qty: Decimal,
    /// Prior cumulative filled notional before this slice.
    pub prior_cum_notional: Decimal,
}

/// Inputs for claiming an incremental fill from REST order reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestFillClaimInput {
    /// Venue order identifier.
    pub venue_order_id: VenueOrderId,
    /// Optional canonical client order identifier.
    pub client_order_id: Option<ClientOrderId>,
    /// Reported cumulative filled quantity.
    pub filled_qty: Decimal,
    /// Reported cumulative average fill price.
    pub filled_avg_price: Decimal,
    /// Target price precision.
    pub price_precision: u8,
    /// Target share size precision.
    pub size_precision: u8,
}

/// Claimed incremental REST fill with prior cumulative baseline for fee calculation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimedRestFill {
    /// Deterministic deduplicated trade identifier.
    pub trade_id: TradeId,
    /// Incremental fill quantity to emit.
    pub delta_qty: Quantity,
    /// Implied incremental fill price.
    pub delta_px: Price,
    /// Prior cumulative filled quantity before this slice.
    pub prior_cum_qty: Decimal,
    /// Prior cumulative filled notional before this slice.
    pub prior_cum_notional: Decimal,
}

#[derive(Debug, Default)]
struct DualKeyWatermarks {
    qty_by_venue: IndexMap<VenueOrderId, Decimal>,
    qty_by_client: IndexMap<ClientOrderId, Decimal>,
    notional_by_venue: IndexMap<VenueOrderId, Decimal>,
    notional_by_client: IndexMap<ClientOrderId, Decimal>,
}

impl DualKeyWatermarks {
    fn max_qty(&self, vid: VenueOrderId, cid: Option<ClientOrderId>) -> Decimal {
        max_dual_key(&self.qty_by_venue, &self.qty_by_client, vid, cid)
    }

    fn max_notional(&self, vid: VenueOrderId, cid: Option<ClientOrderId>) -> Decimal {
        max_dual_key(&self.notional_by_venue, &self.notional_by_client, vid, cid)
    }

    fn record(&mut self, vid: VenueOrderId, cid: Option<ClientOrderId>, qty: Decimal, notional: Decimal) {
        self.prune();
        update_dual_key_max(&mut self.qty_by_venue, &mut self.qty_by_client, vid, cid, qty);
        update_dual_key_max(&mut self.notional_by_venue, &mut self.notional_by_client, vid, cid, notional);
    }

    fn seed_client(&mut self, cid: ClientOrderId, qty: Decimal, notional: Decimal) {
        let prev_qty = self.qty_by_client.get(&cid).copied().unwrap_or(Decimal::ZERO);
        self.qty_by_client.insert(cid, prev_qty.max(qty));
        if notional > Decimal::ZERO {
            let prev_notional = self.notional_by_client.get(&cid).copied().unwrap_or(Decimal::ZERO);
            self.notional_by_client.insert(cid, prev_notional.max(notional));
        }
    }

    fn prune(&mut self) {
        prune_map(&mut self.qty_by_venue);
        prune_map(&mut self.qty_by_client);
        prune_map(&mut self.notional_by_venue);
        prune_map(&mut self.notional_by_client);
    }

    fn clear(&mut self) {
        self.qty_by_venue.clear();
        self.qty_by_client.clear();
        self.notional_by_venue.clear();
        self.notional_by_client.clear();
    }
}

/// Tracks seen trade IDs and dual-key (`VenueOrderId` + `ClientOrderId`) cumulative fill watermarks.
#[derive(Debug, Default)]
pub struct OrderFillDedupState {
    seen_trade_ids: IndexSet<TradeId>,
    emitted: DualKeyWatermarks,
    rest_reported: DualKeyWatermarks,
}

fn prune_map<K: std::hash::Hash + Eq>(map: &mut IndexMap<K, Decimal>) {
    if map.len() >= MAX_FILL_DEDUP_CAPACITY {
        let drain_count = map.len() / 2;
        map.drain(..drain_count);
    }
}

fn max_dual_key(
    by_venue: &IndexMap<VenueOrderId, Decimal>,
    by_client: &IndexMap<ClientOrderId, Decimal>,
    venue_order_id: VenueOrderId,
    client_order_id: Option<ClientOrderId>,
) -> Decimal {
    let venue_val = by_venue.get(&venue_order_id).copied().unwrap_or(Decimal::ZERO);
    let client_val = client_order_id.and_then(|cid| by_client.get(&cid).copied()).unwrap_or(Decimal::ZERO);
    venue_val.max(client_val)
}

fn update_dual_key_max(
    by_venue: &mut IndexMap<VenueOrderId, Decimal>,
    by_client: &mut IndexMap<ClientOrderId, Decimal>,
    venue_order_id: VenueOrderId,
    client_order_id: Option<ClientOrderId>,
    value: Decimal,
) {
    let prev_venue = by_venue.get(&venue_order_id).copied().unwrap_or(Decimal::ZERO);
    by_venue.insert(venue_order_id, prev_venue.max(value));
    if let Some(cid) = client_order_id {
        let prev_client = by_client.get(&cid).copied().unwrap_or(Decimal::ZERO);
        by_client.insert(cid, prev_client.max(value));
    }
}

fn resolve_ws_trade_id(
    venue_order_id: VenueOrderId,
    trade_id: Option<TradeId>,
    target_cum: Decimal,
    is_delta: bool,
) -> Option<TradeId> {
    match trade_id {
        Some(tid) => {
            let base_tid = derive_deterministic_fill_trade_id(venue_order_id.as_str(), target_cum, false).ok();
            if is_delta && base_tid == Some(tid) {
                derive_deterministic_fill_trade_id(venue_order_id.as_str(), target_cum, true).ok()
            } else {
                Some(tid)
            }
        }
        None => derive_deterministic_fill_trade_id(venue_order_id.as_str(), target_cum, is_delta).ok(),
    }
}

fn compute_ws_emit_qty_dec(
    order_cum_dec: Decimal,
    already_reported: Decimal,
    last_qty_dec: Decimal,
    order_qty: Quantity,
) -> Decimal {
    let max_unreported = if order_cum_dec > already_reported {
        order_cum_dec - already_reported
    } else if order_cum_dec == Decimal::ZERO && already_reported > Decimal::ZERO {
        (order_qty.as_decimal() - already_reported).max(Decimal::ZERO)
    } else {
        last_qty_dec
    };
    last_qty_dec.min(max_unreported)
}

impl OrderFillDedupState {
    fn effective_cum(&self, vid: VenueOrderId, cid: Option<ClientOrderId>) -> (Decimal, Decimal) {
        let qty = self.emitted.max_qty(vid, cid).max(self.rest_reported.max_qty(vid, cid));
        let notional = self.emitted.max_notional(vid, cid).max(self.rest_reported.max_notional(vid, cid));
        (qty, notional)
    }

    fn prune_if_needed(&mut self) {
        if self.seen_trade_ids.len() >= MAX_FILL_DEDUP_CAPACITY {
            let drain_count = self.seen_trade_ids.len() / 2;
            self.seen_trade_ids.drain(..drain_count);
        }
        self.emitted.prune();
        self.rest_reported.prune();
    }

    fn record_emitted_fill(&mut self, vid: VenueOrderId, cid: Option<ClientOrderId>, qty: Decimal, notional: Decimal) {
        self.prune_if_needed();
        self.emitted.record(vid, cid, qty, notional);
        self.rest_reported.record(vid, cid, qty, notional);
    }

    fn record_deterministic_trade_ids(&mut self, venue_order_id: VenueOrderId, cum_qty: Decimal) {
        for is_delta in [false, true] {
            if let Ok(tid) = derive_deterministic_fill_trade_id(venue_order_id.as_str(), cum_qty, is_delta) {
                self.seen_trade_ids.insert(tid);
            }
        }
    }

    /// Seeds initial cumulative fill baseline from a cached order so subsequent partial/REST
    /// reports do not re-emit already-known shares.
    pub fn seed_order_baseline(
        &mut self,
        client_order_id: ClientOrderId,
        venue_order_id: Option<VenueOrderId>,
        filled_qty: Decimal,
        filled_notional: Decimal,
    ) {
        if filled_qty <= Decimal::ZERO {
            return;
        }
        self.prune_if_needed();
        self.emitted.seed_client(client_order_id, filled_qty, filled_notional);
        if let Some(vid) = venue_order_id {
            self.record_emitted_fill(vid, Some(client_order_id), filled_qty, filled_notional);
        }
    }

    /// Claims an incremental WebSocket fill if not previously reported.
    pub fn claim_ws_fill(&mut self, input: WsFillClaimInput) -> Option<ClaimedWsFill> {
        self.prune_if_needed();
        let cid_opt = Some(input.client_order_id);
        let (already_reported, already_notional) = self.effective_cum(input.venue_order_id, cid_opt);
        let order_cum_dec = input.cum_qty.as_decimal();
        let last_qty_dec = input.last_qty.map_or(order_cum_dec, |q| q.as_decimal()).max(Decimal::ZERO);
        let slice_px_dec = input.last_px.map_or(Decimal::ZERO, |p| p.as_decimal()).max(Decimal::ZERO);

        let is_delta = already_reported > Decimal::ZERO;
        let target_cum = order_cum_dec.max(already_reported + last_qty_dec);
        let resolved_trade_id = resolve_ws_trade_id(input.venue_order_id, input.trade_id, target_cum, is_delta)?;
        if self.seen_trade_ids.contains(&resolved_trade_id) {
            return None;
        }
        if order_cum_dec > Decimal::ZERO && order_cum_dec <= already_reported {
            self.seen_trade_ids.insert(resolved_trade_id);
            return None;
        }

        let emit_qty_dec = compute_ws_emit_qty_dec(order_cum_dec, already_reported, last_qty_dec, input.order_qty);
        if emit_qty_dec <= Decimal::ZERO {
            self.seen_trade_ids.insert(resolved_trade_id);
            return None;
        }

        let emit_qty = decimal_to_quantity(emit_qty_dec, input.size_precision).ok()?;
        let new_cum_qty = already_reported + emit_qty_dec;
        let new_cum_notional = already_notional + (emit_qty_dec * slice_px_dec);
        self.seen_trade_ids.insert(resolved_trade_id);
        self.record_emitted_fill(input.venue_order_id, cid_opt, new_cum_qty, new_cum_notional);
        self.record_deterministic_trade_ids(input.venue_order_id, new_cum_qty);

        Some(ClaimedWsFill {
            trade_id: resolved_trade_id,
            emit_qty,
            prior_cum_qty: already_reported,
            prior_cum_notional: already_notional,
        })
    }

    fn claim_cumulative_fill(
        &mut self,
        input: RestFillClaimInput,
        already_reported: Decimal,
        already_notional: Decimal,
    ) -> AlpacaResult<Option<ClaimedRestFill>> {
        if input.filled_qty <= already_reported {
            return Ok(None);
        }
        let delta_dec = input.filled_qty - already_reported;
        let total_notional = input.filled_qty * input.filled_avg_price;
        let delta_notional = total_notional - already_notional;
        let is_delta = already_reported > Decimal::ZERO;
        let trade_id = derive_deterministic_fill_trade_id(input.venue_order_id.as_str(), input.filled_qty, is_delta)?;
        if self.seen_trade_ids.contains(&trade_id) {
            self.record_emitted_fill(input.venue_order_id, input.client_order_id, input.filled_qty, total_notional);
            return Ok(None);
        }

        let delta_px_dec = if is_delta && delta_notional > Decimal::ZERO && delta_dec > Decimal::ZERO {
            let dp = u32::from(input.price_precision.max(DEFAULT_EQUITY_PRICE_PRECISION).min(9));
            (delta_notional / delta_dec).round_dp(dp)
        } else {
            input.filled_avg_price
        };
        let delta_qty = decimal_to_quantity(delta_dec, input.size_precision)?;
        let delta_px = decimal_to_price(delta_px_dec, input.price_precision)?;
        self.seen_trade_ids.insert(trade_id);
        self.record_emitted_fill(input.venue_order_id, input.client_order_id, input.filled_qty, total_notional);
        self.record_deterministic_trade_ids(input.venue_order_id, input.filled_qty);

        Ok(Some(ClaimedRestFill {
            trade_id,
            delta_qty,
            delta_px,
            prior_cum_qty: already_reported,
            prior_cum_notional: already_notional,
        }))
    }

    /// Claims an incremental fill observed on a submitted/cancel HTTP order response.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::AlpacaError::Parse`] if deterministic trade ID or decimal conversion fails.
    pub fn claim_submitted_order_fill(&mut self, input: RestFillClaimInput) -> AlpacaResult<Option<ClaimedRestFill>> {
        if input.filled_qty <= Decimal::ZERO || input.filled_avg_price <= Decimal::ZERO {
            return Ok(None);
        }
        self.prune_if_needed();
        let (already_known, already_notional) = self.effective_cum(input.venue_order_id, input.client_order_id);
        self.claim_cumulative_fill(input, already_known, already_notional)
    }

    /// Claims an incremental fill during `generate_fill_reports` REST reconciliation.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::AlpacaError::Parse`] if deterministic trade ID or decimal conversion fails.
    pub fn claim_rest_fill(&mut self, input: RestFillClaimInput) -> AlpacaResult<Option<ClaimedRestFill>> {
        if input.filled_qty <= Decimal::ZERO || input.filled_avg_price <= Decimal::ZERO {
            return Ok(None);
        }
        self.prune_if_needed();
        let already_emitted = self.emitted.max_qty(input.venue_order_id, input.client_order_id);
        let already_notional = self.emitted.max_notional(input.venue_order_id, input.client_order_id);
        self.claim_cumulative_fill(input, already_emitted, already_notional)
    }

    /// Clears all deduplication state and cumulative fill watermarks.
    pub fn clear(&mut self) {
        self.seen_trade_ids.clear();
        self.emitted.clear();
        self.rest_reported.clear();
    }
}
