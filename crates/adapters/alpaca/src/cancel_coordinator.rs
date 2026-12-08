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

//! Unified single/batch order cancellation coordinator and structured event-driven
//! post-cancel confirmation tracker for `AlpacaExecutionClient`.

use std::{collections::HashSet, sync::Arc, time::Duration};

use ahash::AHashMap;
use nautilus_common::live::runtime::get_runtime;
use nautilus_model::{
    enums::{OrderSide, OrderStatus},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, VenueOrderId},
    orders::{Order, OrderAny},
};
use parking_lot::Mutex;
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
};

use crate::{
    error::AlpacaError,
    http::{client::AlpacaHttpClient, models::AlpacaOrderResponse},
    reconciler::{AlpacaOrderReconciler, CancelOrderTarget},
};

const MAX_POST_CANCEL_POLLS: usize = 10;
const POST_CANCEL_SAFETY_WAIT: Duration = Duration::from_millis(50);

/// Local order candidate captured before `cancel_all_orders` REST reconciliation.
#[derive(Debug, Clone)]
pub struct FallbackCancelOrder {
    /// Strategy identifier of the local order.
    pub strategy_id: StrategyId,
    /// Client order identifier.
    pub client_order_id: ClientOrderId,
    /// Known venue order identifier, if any.
    pub venue_order_id: Option<VenueOrderId>,
    /// Current local order status.
    pub status: OrderStatus,
}

/// Context passed into [`PostCancelConfirmationTracker::schedule_confirmation`].
#[derive(Debug, Clone)]
pub struct CancelReconcileContext {
    /// HTTP client used for bounded safety-net REST confirmation queries.
    pub http: Arc<AlpacaHttpClient>,
    /// Reconciler emitting fill/cancel/reject events.
    pub reconciler: AlpacaOrderReconciler,
    /// Strategy identifier owning the order.
    pub strategy_id: StrategyId,
    /// Instrument identifier of the order.
    pub instrument_id: InstrumentId,
    /// Cached order snapshot, if tracked.
    pub cached_order: Option<OrderAny>,
}

/// Tracks structured post-cancel confirmation tasks woken immediately by WebSocket terminal events
/// or shutdown signals, with clean `shutdown_all` cancellation on `stop()` / `dispose()` / `Drop`.
#[derive(Debug)]
pub struct PostCancelConfirmationTracker {
    shutdown_tx: watch::Sender<bool>,
    notifiers: Arc<Mutex<AHashMap<VenueOrderId, Arc<Notify>>>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl Default for PostCancelConfirmationTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl PostCancelConfirmationTracker {
    /// Creates a new [`PostCancelConfirmationTracker`].
    #[must_use]
    pub fn new() -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        Self { shutdown_tx, notifiers: Arc::new(Mutex::new(AHashMap::new())), tasks: Mutex::new(Vec::new()) }
    }

    /// Wakes any confirmation task awaiting terminal confirmation for `venue_order_id`.
    pub fn notify_terminal(&self, venue_order_id: VenueOrderId) {
        if let Some(notify) = self.notifiers.lock().remove(&venue_order_id) {
            notify.notify_waiters();
        }
    }

    /// Spawns a structured confirmation task for an order left in `pending_cancel`.
    pub fn schedule_confirmation(
        &self,
        ctx: CancelReconcileContext,
        client_order_id: ClientOrderId,
        active_vid: VenueOrderId,
    ) {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        if *shutdown_rx.borrow() {
            return;
        }
        let local_notify = Arc::clone(
            self.notifiers.lock().entry(active_vid).or_insert_with(|| Arc::new(Notify::new())),
        );
        let tracking_notify = ctx.reconciler.tracking.subscribe_terminal_notify(active_vid);
        let notifiers = Arc::clone(&self.notifiers);
        let target = CancelOrderTarget {
            strategy_id: ctx.strategy_id,
            instrument_id: ctx.instrument_id,
            client_order_id,
            venue_order_id: active_vid,
        };
        let handle = get_runtime().spawn(async move {
            run_post_cancel_confirmation_loop(&ctx, target, &mut shutdown_rx, &local_notify, &tracking_notify).await;
            notifiers.lock().remove(&active_vid);
            ctx.reconciler.tracking.remove_terminal_notify(&active_vid);
        });
        let mut tasks = self.tasks.lock();
        tasks.retain(|h| !h.is_finished());
        tasks.push(handle);
    }

    /// Signals shutdown, wakes all pending confirmation waiters, and aborts active tasks.
    pub fn shutdown_all(&self) {
        let _ = self.shutdown_tx.send(true);
        for (_, notify) in self.notifiers.lock().drain() {
            notify.notify_waiters();
        }
        for handle in self.tasks.lock().drain(..) {
            handle.abort();
        }
    }
}

async fn run_post_cancel_confirmation_loop(
    ctx: &CancelReconcileContext,
    target: CancelOrderTarget,
    shutdown_rx: &mut watch::Receiver<bool>,
    local_notify: &Notify,
    tracking_notify: &Notify,
) {
    let vid_str = target.venue_order_id.as_str().to_string();
    for _ in 0..MAX_POST_CANCEL_POLLS {
        if *shutdown_rx.borrow() || ctx.reconciler.tracking.has_terminal_order_event(target.venue_order_id) {
            return;
        }
        let woken = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => true,
            () = local_notify.notified() => true,
            () = tracking_notify.notified() => true,
            () = tokio::time::sleep(POST_CANCEL_SAFETY_WAIT) => false,
        };
        if woken || ctx.reconciler.tracking.has_terminal_order_event(target.venue_order_id) {
            return;
        }
        if let Ok(poll_resp) = ctx.http.get_order(&vid_str).await
            && ctx.reconciler.apply_order_response_after_cancel_attempt(&target, ctx.cached_order.as_ref(), &poll_resp)
        {
            return;
        }
    }
}

/// Coordinates single-order and instrument-wide order cancellation and post-cancel reconciliation.
#[derive(Debug, Clone)]
pub struct AlpacaCancelCoordinator {
    http_client: Arc<AlpacaHttpClient>,
    reconciler: AlpacaOrderReconciler,
    confirmation_tracker: Arc<PostCancelConfirmationTracker>,
}

impl AlpacaCancelCoordinator {
    /// Creates a new [`AlpacaCancelCoordinator`].
    #[must_use]
    pub fn new(http_client: Arc<AlpacaHttpClient>, reconciler: AlpacaOrderReconciler) -> Self {
        Self { http_client, reconciler, confirmation_tracker: Arc::new(PostCancelConfirmationTracker::new()) }
    }

    /// Cancels all tracked post-cancel confirmation tasks on client shutdown.
    pub fn shutdown(&self) {
        self.confirmation_tracker.shutdown_all();
    }

    /// Cancels a single order by `target.venue_order_id` and reconciles `pending_cancel` or errors.
    pub async fn cancel_single(&self, target: CancelOrderTarget, cached_order: Option<OrderAny>) {
        match self.http_client.cancel_order(target.venue_order_id.as_str()).await {
            Ok(()) => self.reconcile_post_cancel_order(target, cached_order).await,
            Err(AlpacaError::DeterministicReject { message, .. }) => {
                self.handle_cancel_failure(target, cached_order.as_ref(), &message).await;
            }
            Err(other_err) => {
                log::error!("Alpaca cancel_order transport error for {} (vid={}): {other_err}", target.client_order_id, target.venue_order_id);
                self.handle_cancel_failure(target, cached_order.as_ref(), &format!("cancel_order transport error: {other_err}")).await;
            }
        }
    }

    async fn handle_cancel_failure(&self, target: CancelOrderTarget, cached: Option<&OrderAny>, error_msg: &str) {
        if self.resolve_failed_cancel_or_replaced(target, cached).await {
            return;
        }
        let report_vid = self.reconciler.tracking.current_venue_order_id(&target.client_order_id).unwrap_or(target.venue_order_id);
        self.reconciler.emitter.emit_order_cancel_rejected_event(
            target.strategy_id, target.instrument_id, target.client_order_id, Some(report_vid), error_msg, self.reconciler.clock.get_time_ns(),
        );
    }

    async fn reconcile_post_cancel_order(&self, target: CancelOrderTarget, cached: Option<OrderAny>) {
        if self.reconciler.tracking.has_terminal_order_event(target.venue_order_id) {
            return;
        }
        match self.http_client.get_order(target.venue_order_id.as_str()).await {
            Ok(resp) => {
                if self.reconciler.apply_order_response_after_cancel_attempt(&target, cached.as_ref(), &resp) {
                    return;
                }
            }
            Err(e) => log::warn!("Alpaca post-cancel get_order({}) failed for {}: {e}; scheduling bounded confirmation", target.venue_order_id, target.client_order_id),
        }
        let ctx = CancelReconcileContext {
            http: Arc::clone(&self.http_client), reconciler: self.reconciler.clone(),
            strategy_id: target.strategy_id, instrument_id: target.instrument_id, cached_order: cached,
        };
        self.confirmation_tracker.schedule_confirmation(ctx, target.client_order_id, target.venue_order_id);
    }

    async fn follow_and_reconcile_chain(
        &self,
        target: CancelOrderTarget,
        cached: Option<&OrderAny>,
        resp: AlpacaOrderResponse,
    ) -> (VenueOrderId, AlpacaOrderResponse, bool) {
        let (final_vid, final_resp, final_fetched) = self
            .reconciler
            .follow_replaced_order_chain(&self.http_client, Some(target.client_order_id), target.venue_order_id, resp)
            .await;
        if let Some(order) = cached && final_vid != target.venue_order_id {
            self.reconciler.emit_replaced_order_update(
                order, final_vid, final_fetched.then_some(&final_resp), (None, None, None), self.reconciler.clock.get_time_ns(),
            );
        }
        (final_vid, final_resp, final_fetched)
    }

    async fn fetch_and_apply_after_cancel(&self, target: &CancelOrderTarget, cached: Option<&OrderAny>) -> bool {
        self.http_client
            .get_order(target.venue_order_id.as_str())
            .await
            .is_ok_and(|post_resp| self.reconciler.apply_order_response_after_cancel_attempt(target, cached, &post_resp))
    }

    async fn resolve_failed_cancel_or_replaced(&self, target: CancelOrderTarget, cached: Option<&OrderAny>) -> bool {
        let Ok(resp) = self.http_client.get_order(target.venue_order_id.as_str()).await else {
            return false;
        };
        let (final_vid, final_resp, final_fetched) = self.follow_and_reconcile_chain(target, cached, resp).await;
        if final_vid != target.venue_order_id {
            let final_target = CancelOrderTarget { venue_order_id: final_vid, ..target };
            if final_fetched && self.reconciler.apply_order_response_after_cancel_attempt(&final_target, cached, &final_resp) {
                return true;
            }
            return self.cancel_final_vid_and_reconcile(final_target, cached).await;
        }
        self.reconciler.apply_order_response_after_cancel_attempt(&target, cached, &final_resp)
    }

    async fn cancel_final_vid_and_reconcile(&self, target: CancelOrderTarget, cached: Option<&OrderAny>) -> bool {
        match self.http_client.cancel_order(target.venue_order_id.as_str()).await {
            Ok(()) => {
                self.reconcile_post_cancel_order(target, cached.cloned()).await;
                true
            }
            Err(_) => self.fetch_and_apply_after_cancel(&target, cached).await,
        }
    }

    /// Cancels all open venue orders and reconciles unmatched local orders for an instrument.
    pub async fn cancel_all_for_instrument(
        &self,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        side_filter: Option<OrderSide>,
        fallback_orders: Vec<FallbackCancelOrder>,
    ) {
        let open_orders = match self.http_client.list_open_orders().await {
            Ok(orders) => orders,
            Err(e) => {
                log::error!("Alpaca cancel_all_orders list_open_orders failed: {e}");
                self.emit_list_open_orders_rejected(instrument_id, &fallback_orders, &e);
                return;
            }
        };
        let target_symbol = instrument_id.symbol.as_str();
        let mut matched_cids: HashSet<ClientOrderId> = HashSet::new();
        let mut matched_vids: HashSet<VenueOrderId> = HashSet::new();
        for open_order in open_orders {
            if open_order.symbol.trim() != target_symbol || side_filter.is_some_and(|f| OrderSide::from(open_order.side) != f) {
                continue;
            }
            self.cancel_open_venue_order(strategy_id, instrument_id, &open_order, &mut matched_cids, &mut matched_vids).await;
        }
        for fallback in fallback_orders {
            if matched_cids.contains(&fallback.client_order_id) || fallback.venue_order_id.as_ref().is_some_and(|v| matched_vids.contains(v)) {
                continue;
            }
            self.reconcile_and_cancel_unmatched_order(instrument_id, &fallback, &mut matched_vids).await;
        }
    }

    fn emit_list_open_orders_rejected(&self, instrument_id: InstrumentId, fallback_orders: &[FallbackCancelOrder], err: &AlpacaError) {
        let ts_done = self.reconciler.clock.get_time_ns();
        let msg = format!("cancel_all_orders list_open_orders failed: {err}");
        for item in fallback_orders {
            let resolved_vid = self.reconciler.tracking.current_venue_order_id(&item.client_order_id).or(item.venue_order_id);
            self.reconciler.emitter.emit_order_cancel_rejected_event(
                item.strategy_id, instrument_id, item.client_order_id, resolved_vid, &msg, ts_done,
            );
        }
    }

    async fn cancel_open_venue_order(
        &self,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        open_order: &AlpacaOrderResponse,
        matched_cids: &mut HashSet<ClientOrderId>,
        matched_vids: &mut HashSet<VenueOrderId>,
    ) {
        let vid = VenueOrderId::new(open_order.id.trim());
        matched_vids.insert(vid);
        let mut resolved_cid = self.reconciler.tracking.resolve_tracked_client_id(&vid, open_order.replaces.as_deref(), &open_order.client_order_id);
        if let Some(cid) = resolved_cid {
            matched_cids.insert(cid);
        }
        match self.http_client.cancel_order(vid.as_str()).await {
            Ok(()) => {
                let fetched = self.fetch_missing_cid(&vid, &mut resolved_cid).await;
                if let Some(cid) = resolved_cid {
                    matched_cids.insert(cid);
                    self.finish_open_order_cancel(self.build_open_target(strategy_id, instrument_id, cid, vid), fetched).await;
                }
            }
            Err(err) => {
                log::error!("Alpaca cancel_all_orders cancel_order({vid}) failed: {err}");
                let chain_res = self.fetch_chain_on_cancel_err(vid, &mut resolved_cid, matched_vids).await;
                if let Some(cid) = resolved_cid {
                    matched_cids.insert(cid);
                    self.finish_open_order_cancel_error(self.build_open_target(strategy_id, instrument_id, cid, vid), chain_res, &err).await;
                }
            }
        }
    }

    fn build_open_target(&self, strategy_id: StrategyId, instrument_id: InstrumentId, cid: ClientOrderId, vid: VenueOrderId) -> CancelOrderTarget {
        let eff_strategy_id = self.reconciler.tracking.cached_order(&cid).as_ref().map_or(strategy_id, Order::strategy_id);
        CancelOrderTarget { strategy_id: eff_strategy_id, instrument_id, client_order_id: cid, venue_order_id: vid }
    }

    async fn fetch_missing_cid(&self, vid: &VenueOrderId, resolved_cid: &mut Option<ClientOrderId>) -> Option<AlpacaOrderResponse> {
        if resolved_cid.is_some() {
            return None;
        }
        let resp = self.http_client.get_order(vid.as_str()).await.ok()?;
        *resolved_cid = self.reconciler.tracking.resolve_tracked_client_id(vid, resp.replaces.as_deref(), &resp.client_order_id);
        Some(resp)
    }

    async fn finish_open_order_cancel(&self, target: CancelOrderTarget, fetched_resp: Option<AlpacaOrderResponse>) {
        let cached = self.reconciler.tracking.cached_order(&target.client_order_id);
        if let Some(resp) = fetched_resp
            && self.reconciler.apply_order_response_after_cancel_attempt(&target, cached.as_ref(), &resp)
        {
            return;
        }
        self.reconcile_post_cancel_order(target, cached).await;
    }

    async fn fetch_chain_on_cancel_err(
        &self,
        vid: VenueOrderId,
        resolved_cid: &mut Option<ClientOrderId>,
        matched_vids: &mut HashSet<VenueOrderId>,
    ) -> Option<(VenueOrderId, AlpacaOrderResponse, bool)> {
        let resp = self.http_client.get_order(vid.as_str()).await.ok()?;
        if resolved_cid.is_none() {
            *resolved_cid = self.reconciler.tracking.resolve_tracked_client_id(&vid, resp.replaces.as_deref(), &resp.client_order_id);
        }
        let followed = self.reconciler.follow_replaced_order_chain(&self.http_client, *resolved_cid, vid, resp).await;
        matched_vids.insert(followed.0);
        Some(followed)
    }

    async fn finish_open_order_cancel_error(
        &self,
        target: CancelOrderTarget,
        chain_res: Option<(VenueOrderId, AlpacaOrderResponse, bool)>,
        err: &AlpacaError,
    ) {
        let cached = self.reconciler.tracking.cached_order(&target.client_order_id);
        if let Some(failed_vid) = self.try_reconcile_chain_after_error(target, cached.as_ref(), chain_res).await {
            self.reconciler.emitter.emit_order_cancel_rejected_event(
                target.strategy_id, target.instrument_id, target.client_order_id, Some(failed_vid),
                &format!("cancel_all_orders cancel_order failed: {err}"), self.reconciler.clock.get_time_ns(),
            );
        }
    }

    async fn try_reconcile_chain_after_error(
        &self,
        target: CancelOrderTarget,
        cached: Option<&OrderAny>,
        chain_res: Option<(VenueOrderId, AlpacaOrderResponse, bool)>,
    ) -> Option<VenueOrderId> {
        let Some((final_vid, final_resp, final_fetched)) = chain_res else {
            return Some(target.venue_order_id);
        };
        if let Some(ord) = cached && final_vid != target.venue_order_id {
            self.reconciler.emit_replaced_order_update(
                ord, final_vid, final_fetched.then_some(&final_resp), (None, None, None), self.reconciler.clock.get_time_ns(),
            );
        }
        let final_target = CancelOrderTarget { venue_order_id: final_vid, ..target };
        if final_fetched && self.reconciler.apply_order_response_after_cancel_attempt(&final_target, cached, &final_resp) {
            return None;
        }
        if final_vid != target.venue_order_id && self.cancel_final_vid_and_reconcile(final_target, cached).await {
            return None;
        }
        Some(final_vid)
    }

    async fn resolve_unmatched_order(
        &self,
        instrument_id: InstrumentId,
        fallback: &FallbackCancelOrder,
        matched_vids: &HashSet<VenueOrderId>,
    ) -> Option<(CancelOrderTarget, AlpacaOrderResponse)> {
        let cid = fallback.client_order_id;
        let resolved_vid = self.reconciler.tracking.current_venue_order_id(&cid).or(fallback.venue_order_id);
        if (resolved_vid.is_none() && fallback.status == OrderStatus::Initialized)
            || resolved_vid.as_ref().is_some_and(|v| matched_vids.contains(v))
        {
            return None;
        }
        let resp = match self.fetch_unmatched_order(cid, resolved_vid).await {
            Ok(resp) => resp,
            Err(err) => {
                self.reconciler.emitter.emit_order_cancel_rejected_event(
                    fallback.strategy_id, instrument_id, cid, resolved_vid,
                    &format!("cancel_all_orders unmatched local order reconciliation failed: {err}"),
                    self.reconciler.clock.get_time_ns(),
                );
                return None;
            }
        };
        let Some(active_vid) = resolve_active_vid(&resp, resolved_vid) else {
            self.reconciler.emitter.emit_order_cancel_rejected_event(
                fallback.strategy_id, instrument_id, cid, None,
                "cancel_all_orders unmatched local order missing venue order id", self.reconciler.clock.get_time_ns(),
            );
            return None;
        };
        Some((CancelOrderTarget { strategy_id: fallback.strategy_id, instrument_id, client_order_id: cid, venue_order_id: active_vid }, resp))
    }

    async fn reconcile_and_cancel_unmatched_order(
        &self,
        instrument_id: InstrumentId,
        fallback: &FallbackCancelOrder,
        matched_vids: &mut HashSet<VenueOrderId>,
    ) {
        let Some((target, resp)) = self.resolve_unmatched_order(instrument_id, fallback, matched_vids).await else {
            return;
        };
        let cached = self.reconciler.tracking.cached_order(&target.client_order_id);
        let (final_vid, final_resp, final_fetched) = self.follow_and_reconcile_chain(target, cached.as_ref(), resp).await;
        let final_target = CancelOrderTarget { venue_order_id: final_vid, ..target };
        let already_matched = final_vid != target.venue_order_id && matched_vids.contains(&final_vid);
        matched_vids.insert(final_vid);
        if final_fetched && self.reconciler.apply_order_response_after_cancel_attempt(&final_target, cached.as_ref(), &final_resp) {
            return;
        }
        if !already_matched {
            self.cancel_unmatched_final(final_target, cached).await;
        }
    }

    async fn fetch_unmatched_order(&self, cid: ClientOrderId, resolved_vid: Option<VenueOrderId>) -> Result<AlpacaOrderResponse, AlpacaError> {
        if let Some(ref v) = resolved_vid {
            self.http_client.get_order(v.as_str()).await
        } else {
            self.http_client.get_order_by_client_order_id(cid.as_str()).await
        }
    }

    async fn cancel_unmatched_final(&self, target: CancelOrderTarget, cached: Option<OrderAny>) {
        match self.http_client.cancel_order(target.venue_order_id.as_str()).await {
            Ok(()) => self.reconcile_post_cancel_order(target, cached).await,
            Err(err) if !self.fetch_and_apply_after_cancel(&target, cached.as_ref()).await => {
                self.reconciler.emitter.emit_order_cancel_rejected_event(
                    target.strategy_id, target.instrument_id, target.client_order_id, Some(target.venue_order_id),
                    &format!("cancel_all_orders unmatched order cancel failed: {err}"), self.reconciler.clock.get_time_ns(),
                );
            }
            Err(_) => {}
        }
    }
}

fn resolve_active_vid(resp: &AlpacaOrderResponse, fallback_vid: Option<VenueOrderId>) -> Option<VenueOrderId> {
    let trimmed = resp.id.trim();
    if !trimmed.is_empty() { Some(VenueOrderId::new(trimmed)) } else { fallback_vid }
}
