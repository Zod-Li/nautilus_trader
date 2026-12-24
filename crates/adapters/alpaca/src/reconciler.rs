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

//! WebSocket `trade_updates` dispatcher, replace-chain follower, and REST order reconciler
//! for `AlpacaExecutionClient`.

use std::{collections::HashSet, sync::Arc};

use ahash::{AHashMap, AHashSet};

use nautilus_common::messages::execution::GenerateFillReports;
use nautilus_core::{UnixNanos, time::AtomicTime};
use nautilus_execution::client::core::ExecutionClientCore;
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderStatus, OrderType},
    identifiers::{ClientOrderId, InstrumentId, OrderListId, StrategyId, VenueOrderId},
    orders::{Order, OrderAny},
    reports::FillReport,
    types::{Currency, Money},
};
use rust_decimal::Decimal;

use crate::{
    common::enums::AlpacaOrderStatus,
    error::AlpacaError,
    fees::{AlpacaRegFeeSchedule, IncrementalFillFeeInput},
    fill_dedup::{RestFillClaimInput, WsFillClaimInput},
    http::client::AlpacaHttpClient,
    http::models::{AlpacaOrderRequest, AlpacaOrderResponse, AlpacaReplaceOrderRequest},
    http::parse::{DEFAULT_EQUITY_PRICE_PRECISION, DEFAULT_EQUITY_SIZE_PRECISION, build_fill_report_with_qty, decimal_to_price, decimal_to_quantity, parse_instrument_id, parse_rfc3339_to_unix_nanos},
    order_builder::match_order_list_child_leg_index,
    tracking::{PendingModifySpec, SharedExecutionTracking},
    websocket::{messages::AlpacaTradeEventKind, parse::AlpacaExecutionUpdate},
};

/// Target identity for cancel-attempt reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelOrderTarget {
    /// Strategy identifier owning the order.
    pub strategy_id: StrategyId,
    /// Instrument identifier.
    pub instrument_id: InstrumentId,
    /// Canonical client order identifier.
    pub client_order_id: ClientOrderId,
    /// Active venue order identifier targeted for cancellation.
    pub venue_order_id: VenueOrderId,
}

/// Bundled order replacement parameters for async modify execution.
#[derive(Debug, Clone)]
pub(crate) struct ModifyTaskSpec {
    pub venue_order_id: Option<VenueOrderId>,
    pub replace_req: AlpacaReplaceOrderRequest,
    pub fallback: PendingModifySpec,
}

#[derive(Debug, Clone, Copy)]
enum WsTerminalKind { Canceled, Expired, Rejected }

/// Reconciles Alpaca WebSocket `trade_updates`, replace chains, and REST order snapshots.
#[derive(Debug, Clone)]
pub struct AlpacaOrderReconciler {
    pub(crate) emitter: ExecutionEventEmitter,
    pub(crate) tracking: SharedExecutionTracking,
    pub(crate) clock: &'static AtomicTime,
}

impl AlpacaOrderReconciler {
    /// Creates a new [`AlpacaOrderReconciler`].
    #[must_use]
    pub const fn new(emitter: ExecutionEventEmitter, tracking: SharedExecutionTracking, clock: &'static AtomicTime) -> Self {
        Self { emitter, tracking, clock }
    }

    /// Flattens nested `legs` inside [`AlpacaOrderResponse`] items iteratively across all
    /// nesting depths, deduplicating by trimmed `order.id`.
    #[must_use]
    pub fn flatten_order_responses(orders: Vec<AlpacaOrderResponse>) -> Vec<AlpacaOrderResponse> {
        let mut flat = Vec::with_capacity(orders.len());
        let mut seen_ids = AHashSet::with_capacity(orders.len());
        let mut stack: Vec<AlpacaOrderResponse> = orders.into_iter().rev().collect();
        while let Some(order) = stack.pop() {
            let child_legs = order.legs.clone();
            let id_key = order.id.trim();
            if id_key.is_empty() || seen_ids.insert(id_key.to_string()) {
                flat.push(order);
            }
            if let Some(legs) = child_legs {
                for leg in legs.into_iter().rev() {
                    stack.push(leg);
                }
            }
        }
        flat
    }

    /// Flattens `status=all` and `status=open` order responses across all nesting depths,
    /// deduplicating by trimmed `order.id` and preferring the `open` entry (latest live state)
    /// on ID collision.
    #[must_use]
    pub fn merge_all_and_open_order_responses(
        all_orders: Vec<AlpacaOrderResponse>,
        open_orders: Vec<AlpacaOrderResponse>,
    ) -> Vec<AlpacaOrderResponse> {
        let flat_all = Self::flatten_order_responses(all_orders);
        let flat_open = Self::flatten_order_responses(open_orders);
        let mut merged = Vec::with_capacity(flat_all.len() + flat_open.len());
        let mut idx_by_id: AHashMap<String, usize> =
            AHashMap::with_capacity(flat_all.len() + flat_open.len());

        for order in flat_all {
            let id_key = order.id.trim();
            if !id_key.is_empty() {
                idx_by_id.insert(id_key.to_string(), merged.len());
            }
            merged.push(order);
        }

        for open_order in flat_open {
            let id_key = open_order.id.trim();
            if !id_key.is_empty()
                && let Some(&existing_idx) = idx_by_id.get(id_key)
            {
                merged[existing_idx] = open_order;
                continue;
            }
            if !id_key.is_empty() {
                idx_by_id.insert(id_key.to_string(), merged.len());
            }
            merged.push(open_order);
        }

        merged
    }

    fn resolve_ws_update_lineage(&self, update: &mut AlpacaExecutionUpdate) {
        let resolved_cid = update.replaces.and_then(|r| self.tracking.client_order_id_for_venue(&r))
            .or_else(|| self.tracking.client_order_id_for_venue(&update.venue_order_id))
            .or_else(|| { let m = self.tracking.resolve_client_order_id(update.client_order_id); (m != update.client_order_id).then_some(m) });
        let target_cid = if let Some(canonical_cid) = resolved_cid {
            self.tracking.record_client_order_id_alias(update.client_order_id, canonical_cid);
            update.client_order_id = canonical_cid;
            update.order_report.client_order_id = Some(canonical_cid);
            if let Some(ref mut fill) = update.fill_report { fill.client_order_id = Some(canonical_cid); }
            canonical_cid
        } else { update.client_order_id };
        if let Some(replaces_vid) = update.replaces {
            self.tracking.record_venue_order_id(target_cid, replaces_vid);
            if self.tracking.is_child_leg_venue_id(&replaces_vid) {
                self.tracking.record_child_leg_venue_id(update.venue_order_id);
            }
        }
        self.tracking.record_venue_order_id(target_cid, update.venue_order_id);
    }

    /// Processes a single WebSocket [`AlpacaExecutionUpdate`], deduplicating and emitting events.
    pub fn dispatch_ws_update(&self, mut update: AlpacaExecutionUpdate) {
        self.resolve_ws_update_lineage(&mut update);
        let cached = self.tracking.cached_order(&update.client_order_id);
        match update.event_kind {
            AlpacaTradeEventKind::New | AlpacaTradeEventKind::Calculated | AlpacaTradeEventKind::Stopped => self.handle_ws_new(update, cached.as_ref()),
            AlpacaTradeEventKind::Fill | AlpacaTradeEventKind::PartialFill => self.handle_ws_fill(update, cached.as_ref()),
            AlpacaTradeEventKind::Canceled | AlpacaTradeEventKind::DoneForDay => self.handle_ws_terminal(update, cached.as_ref(), WsTerminalKind::Canceled),
            AlpacaTradeEventKind::Expired => self.handle_ws_terminal(update, cached.as_ref(), WsTerminalKind::Expired),
            AlpacaTradeEventKind::Rejected | AlpacaTradeEventKind::Suspended => self.handle_ws_terminal(update, cached.as_ref(), WsTerminalKind::Rejected),
            AlpacaTradeEventKind::Replaced => self.handle_ws_replaced(update, cached.as_ref()),
            AlpacaTradeEventKind::OrderCancelRejected => self.handle_ws_reject_event(update, cached.as_ref(), true),
            AlpacaTradeEventKind::OrderReplaceRejected => self.handle_ws_reject_event(update, cached.as_ref(), false),
            AlpacaTradeEventKind::PendingNew | AlpacaTradeEventKind::PendingCancel | AlpacaTradeEventKind::PendingReplace => {}
        }
    }

    fn is_replace_preserving_state(&self, update: &AlpacaExecutionUpdate, cached: Option<&OrderAny>) -> bool {
        update.replaces.is_some()
            && (self.tracking.has_emitted_update(&update.venue_order_id)
                || cached.is_some_and(|o| {
                    !o.filled_qty().is_zero()
                        || o.status() == OrderStatus::PartiallyFilled
                        || (o.status() == OrderStatus::PendingUpdate && o.previous_status() == Some(OrderStatus::PartiallyFilled))
                }))
    }

    fn handle_ws_new(&self, update: AlpacaExecutionUpdate, cached: Option<&OrderAny>) {
        if self.is_replace_preserving_state(&update, cached) {
            self.tracking.add_terminal_event(update.venue_order_id, AlpacaTradeEventKind::New);
            if self.tracking.claim_order_updated(update.venue_order_id, update.order_qty, update.order_report.price, update.order_report.trigger_price) {
                match cached {
                    Some(order) => self.emitter.emit_order_updated(order, update.venue_order_id, update.order_qty, update.order_report.price, update.order_report.trigger_price, None, update.ts_event),
                    None => self.emitter.send_order_status_report(update.order_report),
                }
            }
            return;
        }
        if !self.tracking.insert_terminal_event(update.venue_order_id, AlpacaTradeEventKind::New) {
            return;
        }
        match cached {
            Some(order) => self.emitter.emit_order_accepted(order, update.venue_order_id, update.ts_event),
            None => self.emitter.send_order_status_report(update.order_report),
        }
    }

    fn handle_ws_fill(&self, update: AlpacaExecutionUpdate, cached: Option<&OrderAny>) {
        let Some(claimed) = self.tracking.claim_ws_fill(WsFillClaimInput {
            venue_order_id: update.venue_order_id, client_order_id: update.client_order_id, trade_id: update.trade_id,
            last_qty: update.last_qty, last_px: update.last_px, cum_qty: update.cum_qty, order_qty: update.order_qty,
            size_precision: DEFAULT_EQUITY_SIZE_PRECISION,
        }) else { return; };
        self.tracking.add_terminal_event(update.venue_order_id, AlpacaTradeEventKind::New);
        if update.event_kind == AlpacaTradeEventKind::Fill {
            self.tracking.record_and_notify_terminal(update.venue_order_id, AlpacaTradeEventKind::Fill);
        }
        if let (Some(order), Some(last_px)) = (cached, update.last_px) {
            let fee = compute_incremental_fee(update.order_side, claimed.emit_qty.as_decimal(), last_px.as_decimal(), claimed.prior_cum_qty, claimed.prior_cum_notional);
            self.emitter.emit_order_filled(order, update.venue_order_id, None, claimed.trade_id, claimed.emit_qty, last_px, Currency::USD(), fee, LiquiditySide::Taker, update.ts_event);
        } else if let Some(mut fill_report) = update.fill_report {
            fill_report.trade_id = claimed.trade_id;
            fill_report.last_qty = claimed.emit_qty;
            if let Some(fee) = compute_incremental_fee(update.order_side, claimed.emit_qty.as_decimal(), fill_report.last_px.as_decimal(), claimed.prior_cum_qty, claimed.prior_cum_notional) {
                fill_report.commission = fee;
            }
            self.emitter.send_order_with_fills(update.order_report, vec![fill_report]);
        } else {
            self.emitter.send_order_status_report(update.order_report);
        }
    }

    fn handle_ws_terminal(&self, update: AlpacaExecutionUpdate, cached: Option<&OrderAny>, kind: WsTerminalKind) {
        let ev_kind = match kind {
            WsTerminalKind::Canceled => AlpacaTradeEventKind::Canceled,
            WsTerminalKind::Expired => AlpacaTradeEventKind::Expired,
            WsTerminalKind::Rejected => AlpacaTradeEventKind::Rejected,
        };
        let need_accept_before_expire = matches!(kind, WsTerminalKind::Expired)
            && cached.is_some_and(|o| {
                matches!(
                    o.status(),
                    OrderStatus::Initialized | OrderStatus::Released | OrderStatus::Submitted
                )
            })
            && !self.tracking.has_emitted_update(&update.venue_order_id);
        let inserted_new = self
            .tracking
            .insert_terminal_event(update.venue_order_id, AlpacaTradeEventKind::New);
        let inserted = self.tracking.insert_terminal_event(update.venue_order_id, ev_kind);
        self.tracking.notify_terminal(update.venue_order_id);
        if !inserted { return; }
        match (kind, cached) {
            (WsTerminalKind::Canceled, Some(o)) => self.emitter.emit_order_canceled(o, Some(update.venue_order_id), update.ts_event),
            (WsTerminalKind::Expired, Some(o)) => {
                if need_accept_before_expire && inserted_new {
                    self.emitter.emit_order_accepted(o, update.venue_order_id, update.ts_event);
                }
                self.emitter.emit_order_expired(o, Some(update.venue_order_id), update.ts_event);
            }
            (WsTerminalKind::Rejected, Some(o)) => self.emitter.emit_order_rejected(o, "alpaca_ws_rejected", update.ts_event, false),
            (WsTerminalKind::Rejected, None) => match self.tracking.order_context(&update.client_order_id) {
                Some(ctx) => self.emitter.emit_order_rejected_event(ctx.identity.strategy_id, ctx.identity.instrument_id, ctx.identity.client_order_id, "alpaca_ws_rejected", update.ts_event, false),
                None => self.emitter.send_order_status_report(update.order_report),
            },
            _ => self.emitter.send_order_status_report(update.order_report),
        }
    }

    fn handle_ws_replaced(&self, mut update: AlpacaExecutionUpdate, cached: Option<&OrderAny>) {
        if let Some(replaces_vid) = update.replaces {
            self.tracking.record_and_notify_terminal(replaces_vid, AlpacaTradeEventKind::Canceled);
        }
        if self.tracking.has_emitted_update(&update.venue_order_id) { return; }
        let (eff_qty, eff_price, eff_trigger) = match self.tracking.remove_pending_modify(&update.client_order_id) {
            Some((q, p, t)) => (q.unwrap_or(update.order_qty), p.or(update.order_report.price), t.or(update.order_report.trigger_price)),
            None => (update.order_qty, update.order_report.price, update.order_report.trigger_price),
        };
        if !self.tracking.claim_order_updated(update.venue_order_id, eff_qty, eff_price, eff_trigger) { return; }
        if let Some(order) = cached {
            self.emitter.emit_order_updated(order, update.venue_order_id, eff_qty, eff_price, eff_trigger, None, update.ts_event);
        } else {
            (update.order_report.quantity, update.order_report.price, update.order_report.trigger_price) = (eff_qty, eff_price, eff_trigger);
            self.emitter.send_order_status_report(update.order_report);
        }
    }

    fn handle_ws_reject_event(&self, update: AlpacaExecutionUpdate, cached: Option<&OrderAny>, is_cancel: bool) {
        let reason = if is_cancel { "alpaca_ws_order_cancel_rejected" } else { "alpaca_ws_order_replace_rejected" };
        match (cached, is_cancel) {
            (Some(order), true) => self.emitter.emit_order_cancel_rejected(order, Some(update.venue_order_id), reason, update.ts_event),
            (Some(order), false) => self.emitter.emit_order_modify_rejected(order, Some(update.venue_order_id), reason, update.ts_event),
            (None, _) => match self.tracking.order_context(&update.client_order_id) {
                Some(ctx) if is_cancel => self.emitter.emit_order_cancel_rejected_event(ctx.identity.strategy_id, ctx.identity.instrument_id, ctx.identity.client_order_id, Some(update.venue_order_id), reason, update.ts_event),
                Some(ctx) => self.emitter.emit_order_modify_rejected_event(ctx.identity.strategy_id, ctx.identity.instrument_id, ctx.identity.client_order_id, Some(update.venue_order_id), reason, update.ts_event),
                None => self.emitter.send_order_status_report(update.order_report),
            },
        }
    }

    fn emit_terminal_if_inserted(&self, vid: VenueOrderId, cached: Option<&OrderAny>, kind: AlpacaTradeEventKind, ts_done: UnixNanos) -> bool {
        if self.tracking.insert_terminal_event(vid, kind) && let Some(order) = cached {
            match kind {
                AlpacaTradeEventKind::Canceled => self.emitter.emit_order_canceled(order, Some(vid), ts_done),
                AlpacaTradeEventKind::Expired => {
                    if matches!(
                        order.status(),
                        OrderStatus::Initialized | OrderStatus::Released | OrderStatus::Submitted
                    ) && !self.tracking.has_emitted_update(&vid)
                        && self.tracking.insert_terminal_event(vid, AlpacaTradeEventKind::New)
                    {
                        self.emitter.emit_order_accepted(order, vid, ts_done);
                    }
                    self.emitter.emit_order_expired(order, Some(vid), ts_done);
                }
                _ => {}
            }
        }
        self.tracking.notify_terminal(vid);
        true
    }

    /// Reconciles an HTTP [`AlpacaOrderResponse`] retrieved after a cancel attempt.
    #[must_use]
    pub fn apply_order_response_after_cancel_attempt(&self, target: &CancelOrderTarget, cached: Option<&OrderAny>, resp: &AlpacaOrderResponse) -> bool {
        let ts_done = self.clock.get_time_ns();
        self.emit_response_fill_if_claimed(resp, target.venue_order_id, target.client_order_id, cached, ts_done);
        let status = resp.status.trim().to_ascii_lowercase();
        match status.as_str() {
            "canceled" | "cancelled" | "done_for_day" => self.emit_terminal_if_inserted(target.venue_order_id, cached, AlpacaTradeEventKind::Canceled, ts_done),
            "expired" => self.emit_terminal_if_inserted(target.venue_order_id, cached, AlpacaTradeEventKind::Expired, ts_done),
            "filled" | "rejected" | "suspended" => self.emit_cancel_reject_terminal(target, status == "filled", ts_done),
            _ => false,
        }
    }

    fn emit_cancel_reject_terminal(&self, target: &CancelOrderTarget, is_filled: bool, ts_done: UnixNanos) -> bool {
        let (kind, msg) = if is_filled {
            (AlpacaTradeEventKind::Fill, "order already filled on venue before cancel completed")
        } else {
            (AlpacaTradeEventKind::Rejected, "order already rejected or suspended on venue")
        };
        self.tracking.record_and_notify_terminal(target.venue_order_id, kind);
        self.emitter.emit_order_cancel_rejected_event(target.strategy_id, target.instrument_id, target.client_order_id, Some(target.venue_order_id), msg, ts_done);
        true
    }

    fn emit_response_fill_if_claimed(&self, resp: &AlpacaOrderResponse, vid: VenueOrderId, cid: ClientOrderId, cached: Option<&OrderAny>, ts_now: UnixNanos) {
        if resp.filled_qty <= Decimal::ZERO { return; }
        let Some(avg_px) = resolve_response_avg_px(resp, cached) else { return };
        let Ok(Some(claimed)) = self.tracking.claim_submitted_order_fill(RestFillClaimInput {
            venue_order_id: vid, client_order_id: Some(cid), filled_qty: resp.filled_qty, filled_avg_price: avg_px,
            price_precision: DEFAULT_EQUITY_PRICE_PRECISION, size_precision: DEFAULT_EQUITY_SIZE_PRECISION,
        }) else { return; };
        let Some(order) = cached else { return };
        let fee = compute_incremental_fee(order.order_side(), claimed.delta_qty.as_decimal(), claimed.delta_px.as_decimal(), claimed.prior_cum_qty, claimed.prior_cum_notional);
        let liq = if order.order_type() == OrderType::Limit { LiquiditySide::Maker } else { LiquiditySide::Taker };
        self.emitter.emit_order_filled(order, vid, None, claimed.trade_id, claimed.delta_qty, claimed.delta_px, Currency::USD(), fee, liq, ts_now);
    }

    async fn fetch_next_replace_hop(&self, http: &Arc<AlpacaHttpClient>, client_order_id: Option<ClientOrderId>, next_vid: VenueOrderId) -> Option<AlpacaOrderResponse> {
        match http.get_order(next_vid.as_str()).await {
            Ok(next_resp) => {
                if let (Some(cid), Ok(resp_cid)) = (client_order_id, ClientOrderId::new_checked(next_resp.client_order_id.trim()))
                    && !next_resp.client_order_id.trim().is_empty()
                {
                    self.tracking.record_client_order_id_alias(resp_cid, cid);
                }
                Some(next_resp)
            }
            Err(err) => { log::warn!("Alpaca follow_replaced_order_chain get_order({next_vid}) failed: {err}"); None }
        }
    }

    /// Follows multi-hop `replaced_by` chains up to 8 hops with cycle detection.
    pub async fn follow_replaced_order_chain(
        &self, http: &Arc<AlpacaHttpClient>, client_order_id: Option<ClientOrderId>, start_vid: VenueOrderId, initial_resp: AlpacaOrderResponse,
    ) -> (VenueOrderId, AlpacaOrderResponse, bool) {
        const MAX_REPLACE_HOPS: usize = 8;
        let (mut cur_vid, mut cur_resp) = (start_vid, initial_resp);
        let mut matches_vid = cur_resp.id.trim() == cur_vid.as_str();
        let mut visited: HashSet<VenueOrderId> = HashSet::from([start_vid]);
        for _ in 0..MAX_REPLACE_HOPS {
            let Some(next_vid) = extract_replaced_by(&cur_resp) else { break };
            if !visited.insert(next_vid) { log::warn!("Detected cycle in Alpaca replaced_by chain at {start_vid}: {next_vid}"); break; }
            self.tracking.record_and_notify_terminal(cur_vid, AlpacaTradeEventKind::Canceled);
            if let Some(cid) = client_order_id { self.tracking.record_venue_order_id(cid, next_vid); }
            cur_vid = next_vid;
            match self.fetch_next_replace_hop(http, client_order_id, cur_vid).await {
                Some(next_resp) => { cur_resp = next_resp; matches_vid = true; }
                None => { matches_vid = false; break; }
            }
        }
        (cur_vid, cur_resp, matches_vid)
    }

    /// Emits a deduplicated `OrderUpdated` event for a replaced order.
    pub fn emit_replaced_order_update(
        &self, order: &OrderAny, new_vid: VenueOrderId, fetched_resp: Option<&AlpacaOrderResponse>, fallback: PendingModifySpec, ts_now: UnixNanos,
    ) {
        let new_qty = fetched_resp.and_then(|r| r.qty).and_then(|d| decimal_to_quantity(d, DEFAULT_EQUITY_SIZE_PRECISION).ok())
            .or(fallback.0).unwrap_or_else(|| order.quantity());
        let new_px = fetched_resp.and_then(|r| r.limit_price).and_then(|d| decimal_to_price(d, DEFAULT_EQUITY_PRICE_PRECISION).ok())
            .or(fallback.1).or_else(|| order.price());
        let new_trigger = fetched_resp.and_then(|r| r.stop_price).and_then(|d| decimal_to_price(d, DEFAULT_EQUITY_PRICE_PRECISION).ok())
            .or(fallback.2).or_else(|| order.trigger_price());
        let _ = self.tracking.insert_terminal_event(new_vid, AlpacaTradeEventKind::New);
        if self.tracking.claim_order_updated(new_vid, new_qty, new_px, new_trigger) {
            self.emitter.emit_order_updated(order, new_vid, new_qty, new_px, new_trigger, None, ts_now);
        }
    }

    async fn reconcile_if_replaced_chain(
        &self, http: &Arc<AlpacaHttpClient>, order: &OrderAny, start_vid: VenueOrderId,
        (resp, fallback, ts_now): (AlpacaOrderResponse, PendingModifySpec, UnixNanos),
    ) {
        let (final_vid, final_resp, final_fetched) = self.follow_replaced_order_chain(http, Some(order.client_order_id()), start_vid, resp).await;
        if final_vid != start_vid {
            self.emit_replaced_order_update(order, final_vid, final_fetched.then_some(&final_resp), fallback, ts_now);
        }
        if final_fetched { self.reconcile_submitted_order_response_with(order, &final_resp, ts_now); }
    }

    async fn reconcile_single_tracked_order(&self, http: &Arc<AlpacaHttpClient>, cid: ClientOrderId, order: OrderAny) {
        let Some(vid) = self.tracking.current_venue_order_id(&cid) else { return };
        if self.tracking.has_terminal_order_event(vid) { return; }
        let Ok(resp) = http.get_order(vid.as_str()).await else { return };
        let ts_now = self.clock.get_time_ns();
        if extract_replaced_by(&resp).is_some() {
            self.reconcile_if_replaced_chain(http, &order, vid, (resp, (None, None, None), ts_now)).await;
        } else {
            self.reconcile_submitted_order_response_with(&order, &resp, ts_now);
        }
    }

    /// Reconciles all non-terminal tracked orders once via REST `/v2/orders/{id}`.
    pub async fn reconcile_tracked_orders_once(&self, http: &Arc<AlpacaHttpClient>) {
        for (cid, order) in self.tracking.cached_orders_snapshot() { self.reconcile_single_tracked_order(http, cid, order).await; }
    }

    fn emit_submitted_terminal(&self, order: &OrderAny, vid: VenueOrderId, resp: &AlpacaOrderResponse, ts_now: UnixNanos) {
        let status = resp
            .status
            .parse::<AlpacaOrderStatus>()
            .ok()
            .map_or(OrderStatus::Submitted, AlpacaOrderStatus::to_order_status);
        match status {
            OrderStatus::Filled => self.tracking.record_and_notify_terminal(vid, AlpacaTradeEventKind::Fill),
            OrderStatus::Canceled => { self.emit_terminal_if_inserted(vid, Some(order), AlpacaTradeEventKind::Canceled, resp_ts(resp.canceled_at.as_deref(), resp.updated_at.as_deref(), ts_now)); }
            OrderStatus::Expired => { self.emit_terminal_if_inserted(vid, Some(order), AlpacaTradeEventKind::Expired, resp_ts(resp.expired_at.as_deref(), resp.updated_at.as_deref(), ts_now)); }
            _ => {}
        }
    }

    fn should_emit_rest_accepted(
        &self,
        order: &OrderAny,
        vid: VenueOrderId,
        raw_status: Option<AlpacaOrderStatus>,
        status: OrderStatus,
    ) -> bool {
        !self.tracking.has_emitted_update(&vid)
            && raw_status.is_some()
            && raw_status != Some(AlpacaOrderStatus::Held)
            && !matches!(status, OrderStatus::Canceled | OrderStatus::Expired)
            && order.status() != OrderStatus::PartiallyFilled
            && order.filled_qty().is_zero()
            && self.tracking.insert_terminal_event(vid, AlpacaTradeEventKind::New)
    }

    /// Reconciles an HTTP [`AlpacaOrderResponse`] against local tracked order state.
    pub fn reconcile_submitted_order_response_with(&self, order: &OrderAny, resp: &AlpacaOrderResponse, ts_now: UnixNanos) {
        let (cid, vid) = (order.client_order_id(), VenueOrderId::new(resp.id.trim()));
        self.tracking.record_venue_order_id(cid, vid);
        let ts_accepted = resp_ts(resp.submitted_at.as_deref(), Some(resp.created_at.as_str()), ts_now);
        let raw_status = resp.status.parse::<AlpacaOrderStatus>().ok();
        if raw_status.is_none() {
            log::warn!(
                "Unrecognized Alpaca order status '{}' for {}; defaulting fail-closed to Submitted",
                resp.status,
                resp.id.trim()
            );
        }
        let status = raw_status.map_or(OrderStatus::Submitted, AlpacaOrderStatus::to_order_status);
        if status == OrderStatus::Rejected {
            if self.tracking.insert_terminal_event(vid, AlpacaTradeEventKind::Rejected) {
                self.emitter.emit_order_rejected(order, &format!("Broker order {} status is rejected", resp.id.trim()), ts_accepted, false);
            }
            self.tracking.notify_terminal(vid);
            return;
        }
        if self.should_emit_rest_accepted(order, vid, raw_status, status) {
            self.emitter.emit_order_accepted(order, vid, ts_accepted);
        }
        let ts_filled = resp.filled_at.as_deref().or(resp.updated_at.as_deref()).or(Some(resp.created_at.as_str()))
            .and_then(|s| parse_rfc3339_to_unix_nanos(s).ok()).unwrap_or(ts_now);
        self.emit_response_fill_if_claimed(resp, vid, cid, Some(order), ts_filled);
        self.emit_submitted_terminal(order, vid, resp, ts_now);
    }

    /// Submits a single order via HTTP and reconciles broker response or deterministic reject.
    pub(crate) async fn submit_single_order_and_reconcile(&self, http: &Arc<AlpacaHttpClient>, order: OrderAny, req: AlpacaOrderRequest) {
        let result = http.submit_order(&req).await;
        let ts_now = self.clock.get_time_ns();
        match result {
            Ok(resp) => self.reconcile_submitted_order_response_with(&order, &resp, ts_now),
            Err(AlpacaError::DeterministicReject { message, .. }) => self.emitter.emit_order_rejected(&order, &message, ts_now, false),
            Err(err) => log::error!("Alpaca submit_order transport error for {}: {err}", order.client_order_id()),
        }
    }

    async fn probe_order_list_legs(&self, http: &Arc<AlpacaHttpClient>, expected_children: usize, resp: &AlpacaOrderResponse) -> Vec<AlpacaOrderResponse> {
        let initial = resp.legs.clone().unwrap_or_default();
        if initial.len() < expected_children && !resp.id.trim().is_empty()
            && let Ok(probed) = http.get_order(resp.id.trim()).await
            && let Some(legs) = probed.legs && legs.len() > initial.len()
        {
            return legs;
        }
        initial
    }

    /// Submits a multi-leg order list via HTTP and reconciles parent + child responses.
    pub(crate) async fn submit_order_list_and_reconcile(&self, http: &Arc<AlpacaHttpClient>, orders: Vec<OrderAny>, req: AlpacaOrderRequest, order_list_id: OrderListId) {
        let result = http.submit_order(&req).await;
        let ts_now = self.clock.get_time_ns();
        match result {
            Ok(resp) => {
                let is_oco = orders.len() == 2 && orders[0].order_side() == orders[1].order_side();
                let top_idx = usize::from(is_oco && orders[1].order_type() == OrderType::Limit);
                let resp_legs = self.probe_order_list_legs(http, orders.len().saturating_sub(1), &resp).await;
                self.reconcile_submitted_order_response_with(&orders[top_idx], &resp, ts_now);
                self.reconcile_list_child_legs(&orders, top_idx, &resp_legs, &resp);
            }
            Err(AlpacaError::DeterministicReject { message, .. }) => for order in &orders { self.emitter.emit_order_rejected(order, &message, ts_now, false); },
            Err(err) => log::error!("Alpaca submit_order_list transport error for {order_list_id}: {err}"),
        }
    }

    fn reconcile_list_child_legs(&self, orders: &[OrderAny], top_idx: usize, resp_legs: &[AlpacaOrderResponse], parent_resp: &AlpacaOrderResponse) {
        let ts_now = self.clock.get_time_ns();
        let mut used = vec![false; resp_legs.len()];
        for (idx, child) in orders.iter().enumerate() {
            if idx == top_idx { continue; }
            if let Some(leg_idx) = match_order_list_child_leg_index(child, idx, top_idx, resp_legs, &used) {
                used[leg_idx] = true;
                self.tracking.record_venue_order_id(child.client_order_id(), VenueOrderId::new(resp_legs[leg_idx].id.trim()));
                self.reconcile_submitted_order_response_with(child, &resp_legs[leg_idx], ts_now);
            } else {
                log::warn!("Alpaca submit_order_list parent {} missing child leg {} (cid={})", parent_resp.id.trim(), idx, child.client_order_id());
            }
        }
    }

    /// Executes `PATCH /v2/orders/{id}` and reconciles success, replace-chain, or error states.
    pub(crate) async fn modify_order_and_reconcile(&self, http: &Arc<AlpacaHttpClient>, order: OrderAny, spec: ModifyTaskSpec) {
        let cid = order.client_order_id();
        let Some(active_vid) = self.tracking.current_venue_order_id(&cid).or(spec.venue_order_id) else {
            let _ = self.tracking.remove_pending_modify(&cid);
            self.emitter.emit_order_modify_rejected(&order, None, "cannot modify order without VenueOrderId", self.clock.get_time_ns());
            return;
        };
        let result = http.replace_order(active_vid.as_str(), &spec.replace_req).await;
        let _ = self.tracking.remove_pending_modify(&cid);
        match result {
            Ok(resp) => self.reconcile_modify_ok(http, &order, active_vid, (resp, spec.fallback)).await,
            Err(err) => self.reconcile_modify_err(http, &order, active_vid, (&err, spec.fallback)).await,
        }
    }

    async fn reconcile_modify_ok(&self, http: &Arc<AlpacaHttpClient>, order: &OrderAny, active_vid: VenueOrderId, (resp, fallback): (AlpacaOrderResponse, PendingModifySpec)) {
        let (cid, ts_done, new_vid) = (order.client_order_id(), self.clock.get_time_ns(), VenueOrderId::new(resp.id.trim()));
        self.tracking.add_terminal_event(active_vid, AlpacaTradeEventKind::Canceled);
        if let Some(prev_raw) = resp.replaces.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let prev_vid = VenueOrderId::new(prev_raw);
            self.tracking.add_terminal_event(prev_vid, AlpacaTradeEventKind::Canceled);
            self.tracking.record_venue_order_id(cid, prev_vid);
        }
        self.tracking.record_venue_order_id(cid, new_vid);
        if let Ok(resp_cid) = ClientOrderId::new_checked(resp.client_order_id.trim()) && !resp.client_order_id.trim().is_empty() {
            self.tracking.record_client_order_id_alias(resp_cid, cid);
        }
        let (final_vid, final_resp, final_fetched) = if extract_replaced_by(&resp).is_some() {
            self.follow_replaced_order_chain(http, Some(cid), new_vid, resp).await
        } else { (new_vid, resp, true) };
        self.emit_replaced_order_update(order, final_vid, final_fetched.then_some(&final_resp), fallback, ts_done);
        if final_fetched && !final_resp.status.trim().eq_ignore_ascii_case("replaced") {
            self.reconcile_submitted_order_response_with(order, &final_resp, ts_done);
        }
    }

    async fn reconcile_modify_err(&self, http: &Arc<AlpacaHttpClient>, order: &OrderAny, active_vid: VenueOrderId, (err, fallback): (&AlpacaError, PendingModifySpec)) {
        let ts_done = self.clock.get_time_ns();
        if let Ok(resp) = http.get_order(active_vid.as_str()).await {
            if extract_replaced_by(&resp).is_some() { self.reconcile_if_replaced_chain(http, order, active_vid, (resp, fallback, ts_done)).await; return; }
            if matches!(resp.status.trim().to_ascii_lowercase().as_str(), "filled" | "canceled" | "cancelled" | "expired" | "done_for_day" | "rejected") {
                self.reconcile_submitted_order_response_with(order, &resp, ts_done);
            }
        }
        self.emitter.emit_order_modify_rejected(order, Some(active_vid), &err.to_string(), ts_done);
    }

    /// Converts and deduplicates a REST order snapshot into an incremental [`FillReport`].
    ///
    /// # Errors
    ///
    /// Returns an error if instrument parsing, venue ID parsing, timestamp parsing,
    /// fill claim math, or fee computation fails.
    pub(crate) fn build_rest_fill_report(
        &self, core: &ExecutionClientCore, cmd: &GenerateFillReports, mut resp: AlpacaOrderResponse, (venue, ts_init): (&str, UnixNanos),
    ) -> anyhow::Result<Option<FillReport>> {
        let resolved_cid = self.tracking.resolve_order_response_lineage(core, &mut resp);
        let Some(avg_px_dec) = (resp.filled_qty > Decimal::ZERO).then(|| resolve_response_avg_px(&resp, None)).flatten() else { return Ok(None) };
        let instrument_id = parse_instrument_id(&resp.symbol, venue)?;
        let venue_order_id = VenueOrderId::new_checked(resp.id.trim())?;
        if cmd.instrument_id.is_some_and(|i| i != instrument_id) || cmd.venue_order_id.is_some_and(|v| v != venue_order_id) { return Ok(None); }
        let ts_event_ns = parse_rfc3339_to_unix_nanos(resp.filled_at.as_deref().or(resp.updated_at.as_deref()).unwrap_or(&resp.created_at))?;
        if cmd.start.is_some_and(|s| ts_event_ns < s) || cmd.end.is_some_and(|e| ts_event_ns > e) { return Ok(None); }
        let client_order_id = resolved_cid.or_else(|| (!resp.client_order_id.trim().is_empty()).then(|| ClientOrderId::new_checked(resp.client_order_id.trim()).ok()).flatten());
        let Some(claimed) = self.tracking.claim_rest_fill(RestFillClaimInput {
            venue_order_id, client_order_id, filled_qty: resp.filled_qty, filled_avg_price: avg_px_dec,
            price_precision: DEFAULT_EQUITY_PRICE_PRECISION, size_precision: DEFAULT_EQUITY_SIZE_PRECISION,
        })? else { return Ok(None); };
        let Some(mut report) = build_fill_report_with_qty(
            &resp, core.account_id, instrument_id, DEFAULT_EQUITY_PRICE_PRECISION, DEFAULT_EQUITY_SIZE_PRECISION,
            ts_init, claimed.delta_qty.as_decimal(), Some(claimed.trade_id), Some(claimed.delta_px),
        )? else { return Ok(None); };
        report.commission = AlpacaRegFeeSchedule::default().compute_fill_money(IncrementalFillFeeInput {
            side: OrderSide::from(resp.side), fill_qty: claimed.delta_qty.as_decimal(),
            fill_px: claimed.delta_px.as_decimal(), prior_cum_qty: claimed.prior_cum_qty, prior_cum_notional: claimed.prior_cum_notional,
        })?;
        Ok(Some(report))
    }
}

fn compute_incremental_fee(side: OrderSide, fill_qty: Decimal, fill_px: Decimal, prior_cum_qty: Decimal, prior_cum_notional: Decimal) -> Option<Money> {
    AlpacaRegFeeSchedule::default().compute_fill_money(IncrementalFillFeeInput { side, fill_qty, fill_px, prior_cum_qty, prior_cum_notional }).ok()
}

fn extract_replaced_by(resp: &AlpacaOrderResponse) -> Option<VenueOrderId> {
    resp.status.trim().eq_ignore_ascii_case("replaced")
        .then(|| resp.replaced_by.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(VenueOrderId::new))
        .flatten()
}

fn resp_ts(primary: Option<&str>, secondary: Option<&str>, fallback: UnixNanos) -> UnixNanos {
    primary.or(secondary).and_then(|s| parse_rfc3339_to_unix_nanos(s).ok()).unwrap_or(fallback)
}

fn resolve_response_avg_px(resp: &AlpacaOrderResponse, cached: Option<&OrderAny>) -> Option<Decimal> {
    resp.filled_avg_price.filter(|p| *p > Decimal::ZERO)
        .or_else(|| resp.limit_price.filter(|p| *p > Decimal::ZERO))
        .or_else(|| resp.stop_price.filter(|p| *p > Decimal::ZERO))
        .or_else(|| cached.and_then(|o| o.price().map(|p| p.as_decimal())).filter(|p| *p > Decimal::ZERO))
        .or_else(|| cached.and_then(|o| o.trigger_price().map(|p| p.as_decimal())).filter(|p| *p > Decimal::ZERO))
}
