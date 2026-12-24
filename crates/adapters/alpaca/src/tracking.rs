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

//! Shared execution tracking, client/venue order lineage resolution, per-instrument sequential
//! task dispatch, and deduplication state for `AlpacaExecutionClient`.

use std::{future::Future, pin::Pin, sync::Arc};

use ahash::AHashSet;
use indexmap::IndexMap;
use nautilus_common::{
    cache::fifo::{FifoCache, FifoCacheMap},
    live::runtime::get_runtime,
};
use nautilus_execution::client::core::ExecutionClientCore;
use nautilus_live::execution::context::OrderContext;
use nautilus_model::{
    enums::PositionSide,
    identifiers::{ClientOrderId, InstrumentId, VenueOrderId},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use parking_lot::Mutex;
use rust_decimal::Decimal;

use crate::{
    common::enums::AlpacaOrderSide,
    error::AlpacaResult,
    fill_dedup::{
        ClaimedRestFill, ClaimedWsFill, OrderFillDedupState, RestFillClaimInput, WsFillClaimInput,
    },
    http::{models::AlpacaOrderResponse, parse::infer_cold_start_reduce_only},
    websocket::{messages::AlpacaTradeEventKind, parse::AlpacaExecutionUpdate},
};

const DEDUP_CACHE_CAPACITY: usize = 10_000;
const MAX_VENUE_ORDER_ID_CAPACITY: usize = 16_384;

/// Pending order modification tuple `(qty, limit_price, trigger_price)`.
pub type PendingModifySpec = (Option<Quantity>, Option<Price>, Option<Price>);

struct QueuedOrderTask(Pin<Box<dyn Future<Output = ()> + Send + 'static>>);

impl std::fmt::Debug for QueuedOrderTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("QueuedOrderTask(..)")
    }
}

/// Spawns an asynchronous order execution task onto the global Nautilus Tokio runtime.
pub(crate) fn spawn_alpaca_order_task<F>(fut: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    get_runtime().spawn(fut);
}

/// Runs a `Future` to completion from synchronous code without panicking whether or not
/// the current thread is already inside a Tokio runtime.
pub(crate) fn block_on_alpaca_future<F, T>(fut: F) -> T
where
    F: Future<Output = T> + Send,
    T: Send,
{
    if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::scope(|scope| {
            scope
                .spawn(move || get_runtime().block_on(fut))
                .join()
                .unwrap_or_else(|payload| std::panic::resume_unwind(payload))
        })
    } else {
        get_runtime().block_on(fut)
    }
}

type EmittedUpdateSnapshot = (Quantity, Option<Price>, Option<Price>);

/// Thread-safe shared tracking state across `AlpacaExecutionClient`, WS dispatch, and reconcilers.
#[derive(Debug, Clone)]
pub struct SharedExecutionTracking {
    cached_orders: Arc<Mutex<FifoCacheMap<ClientOrderId, OrderAny, DEDUP_CACHE_CAPACITY>>>,
    order_contexts: Arc<Mutex<FifoCacheMap<ClientOrderId, OrderContext, DEDUP_CACHE_CAPACITY>>>,
    venue_order_ids: Arc<Mutex<IndexMap<ClientOrderId, Vec<VenueOrderId>>>>,
    client_order_id_by_venue: Arc<Mutex<IndexMap<VenueOrderId, ClientOrderId>>>,
    canonical_client_order_ids: Arc<Mutex<IndexMap<ClientOrderId, ClientOrderId>>>,
    submitted_orders: Arc<Mutex<FifoCache<ClientOrderId, DEDUP_CACHE_CAPACITY>>>,
    pending_modifies: Arc<Mutex<IndexMap<ClientOrderId, PendingModifySpec>>>,
    emitted_updates: Arc<Mutex<IndexMap<VenueOrderId, EmittedUpdateSnapshot>>>,
    fill_dedup: Arc<Mutex<OrderFillDedupState>>,
    pub(crate) terminal_events:
        Arc<Mutex<FifoCache<(VenueOrderId, AlpacaTradeEventKind), DEDUP_CACHE_CAPACITY>>>,
    child_leg_venue_ids: Arc<Mutex<FifoCache<VenueOrderId, DEDUP_CACHE_CAPACITY>>>,
    terminal_notifiers: Arc<Mutex<ahash::AHashMap<VenueOrderId, Arc<tokio::sync::Notify>>>>,
    instrument_locks: Arc<Mutex<IndexMap<InstrumentId, Arc<tokio::sync::Mutex<()>>>>>,
    instrument_queues:
        Arc<Mutex<IndexMap<InstrumentId, tokio::sync::mpsc::UnboundedSender<QueuedOrderTask>>>>,
}

impl Default for SharedExecutionTracking {
    fn default() -> Self {
        Self {
            cached_orders: Arc::new(Mutex::new(FifoCacheMap::new())),
            order_contexts: Arc::new(Mutex::new(FifoCacheMap::new())),
            venue_order_ids: Arc::new(Mutex::new(IndexMap::new())),
            client_order_id_by_venue: Arc::new(Mutex::new(IndexMap::new())),
            canonical_client_order_ids: Arc::new(Mutex::new(IndexMap::new())),
            submitted_orders: Arc::new(Mutex::new(FifoCache::new())),
            pending_modifies: Arc::new(Mutex::new(IndexMap::new())),
            emitted_updates: Arc::new(Mutex::new(IndexMap::new())),
            fill_dedup: Arc::new(Mutex::new(OrderFillDedupState::default())),
            terminal_events: Arc::new(Mutex::new(FifoCache::new())),
            child_leg_venue_ids: Arc::new(Mutex::new(FifoCache::new())),
            terminal_notifiers: Arc::new(Mutex::new(ahash::AHashMap::new())),
            instrument_locks: Arc::new(Mutex::new(IndexMap::new())),
            instrument_queues: Arc::new(Mutex::new(IndexMap::new())),
        }
    }
}

fn cap_index_map<K: Eq + std::hash::Hash, V>(map: &mut IndexMap<K, V>, key: &K) {
    if !map.contains_key(key) && map.len() >= MAX_VENUE_ORDER_ID_CAPACITY {
        let drain_count = map.len() / 2;
        map.drain(..drain_count);
    }
}

fn trimmed_venue_id(opt: Option<&str>) -> Option<VenueOrderId> {
    opt.map(str::trim).filter(|s| !s.is_empty()).map(VenueOrderId::new)
}

fn trimmed_client_id(raw: &str) -> Option<ClientOrderId> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| ClientOrderId::new_checked(trimmed).ok()).flatten()
}

impl SharedExecutionTracking {
    /// Caches an order snapshot, its execution context, and seeds any pre-existing fill baseline.
    pub fn track_order(&self, order: &OrderAny) {
        let cid = order.client_order_id();
        self.cached_orders.lock().insert(cid, order.clone());
        self.order_contexts.lock().insert(cid, OrderContext::from(order));
        let filled_dec = order.filled_qty().as_decimal();
        if let Some(vid) = order.venue_order_id() {
            self.record_venue_order_id(cid, vid);
        }
        if filled_dec > Decimal::ZERO {
            let avg_px_dec = order.avg_px().unwrap_or(Decimal::ZERO);
            let filled_notional = if avg_px_dec > Decimal::ZERO { filled_dec * avg_px_dec } else { Decimal::ZERO };
            self.fill_dedup.lock().seed_order_baseline(cid, order.venue_order_id(), filled_dec, filled_notional);
        }
    }

    /// Associates an alias [`ClientOrderId`] with a canonical root [`ClientOrderId`].
    pub fn record_client_order_id_alias(&self, alias: ClientOrderId, canonical: ClientOrderId) {
        if alias == canonical {
            return;
        }
        let mut guard = self.canonical_client_order_ids.lock();
        cap_index_map(&mut guard, &alias);
        let root = guard.get(&canonical).copied().unwrap_or(canonical);
        guard.insert(alias, root);
    }

    /// Resolves any recorded alias back to the canonical root [`ClientOrderId`].
    #[must_use]
    pub fn resolve_client_order_id(&self, client_order_id: ClientOrderId) -> ClientOrderId {
        self.canonical_client_order_ids.lock().get(&client_order_id).copied().unwrap_or(client_order_id)
    }

    fn instrument_lock(&self, instrument_id: InstrumentId) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self.instrument_locks.lock();
        Arc::clone(guard.entry(instrument_id).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))))
    }

    /// Enqueues an async execution task onto a per-instrument sequential worker queue.
    pub fn spawn_instrument_order_task<F>(&self, instrument_id: InstrumentId, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut task = QueuedOrderTask(Box::pin(fut));
        let mut queues = self.instrument_queues.lock();
        if let Some(tx) = queues.get(&instrument_id) {
            match tx.send(task) {
                Ok(()) => return,
                Err(err) => {
                    task = err.0;
                    queues.shift_remove(&instrument_id);
                }
            }
        }
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<QueuedOrderTask>();
        let _ = tx.send(task);
        queues.insert(instrument_id, tx);
        drop(queues);

        let inst_lock = self.instrument_lock(instrument_id);
        spawn_alpaca_order_task(async move {
            while let Some(QueuedOrderTask(next_task)) = rx.recv().await {
                let _guard = inst_lock.lock().await;
                next_task.await;
            }
        });
    }

    fn is_known_nautilus_order(&self, cid: &ClientOrderId) -> bool {
        self.cached_orders.lock().contains_key(cid) || self.submitted_orders.lock().contains(cid)
    }

    fn insert_venue_id_for_client(&self, cid: ClientOrderId, vid: VenueOrderId) {
        let mut guard = self.venue_order_ids.lock();
        cap_index_map(&mut guard, &cid);
        let entry = guard.entry(cid).or_default();
        if !entry.contains(&vid) {
            entry.push(vid);
        }
    }

    fn should_replace_venue_client_mapping(
        &self,
        existing: &ClientOrderId,
        candidate: &ClientOrderId,
        venue_order_id: &VenueOrderId,
    ) -> bool {
        if *existing == *candidate {
            return false;
        }
        if self.is_known_nautilus_order(existing) && !self.is_known_nautilus_order(candidate) {
            return false;
        }
        if existing.as_str() != venue_order_id.as_str() {
            return candidate.as_str() != venue_order_id.as_str();
        }
        true
    }

    fn insert_client_id_for_venue(&self, cid: ClientOrderId, vid: VenueOrderId) {
        let mut by_venue = self.client_order_id_by_venue.lock();
        cap_index_map(&mut by_venue, &vid);
        if by_venue.get(&vid).is_none_or(|ex| self.should_replace_venue_client_mapping(ex, &cid, &vid)) {
            by_venue.insert(vid, cid);
        }
    }

    /// Records bidirectional lineage between a canonical [`ClientOrderId`] and [`VenueOrderId`].
    pub fn record_venue_order_id(&self, cid: ClientOrderId, vid: VenueOrderId) {
        let resolved_cid = self.resolve_client_order_id(cid);
        self.insert_venue_id_for_client(resolved_cid, vid);
        self.insert_client_id_for_venue(resolved_cid, vid);
    }

    /// Returns the most recently observed [`VenueOrderId`] for `client_order_id`.
    #[must_use]
    pub fn current_venue_order_id(&self, client_order_id: &ClientOrderId) -> Option<VenueOrderId> {
        let resolved = self.resolve_client_order_id(*client_order_id);
        self.venue_order_ids.lock().get(&resolved).and_then(|ids| ids.last().copied())
    }

    /// Returns the canonical [`ClientOrderId`] mapped to `venue_order_id`, if known.
    #[must_use]
    pub fn client_order_id_for_venue(&self, venue_order_id: &VenueOrderId) -> Option<ClientOrderId> {
        self.client_order_id_by_venue.lock().get(venue_order_id).copied().map(|cid| self.resolve_client_order_id(cid))
    }

    /// Claims an incremental WebSocket fill if not previously reported.
    #[must_use]
    pub fn claim_ws_fill(&self, input: WsFillClaimInput) -> Option<ClaimedWsFill> {
        self.fill_dedup.lock().claim_ws_fill(input)
    }

    /// Claims an incremental fill from an HTTP submitted/cancel order response.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::AlpacaError::Parse`] if deterministic trade ID or decimal conversion fails.
    pub fn claim_submitted_order_fill(&self, input: RestFillClaimInput) -> AlpacaResult<Option<ClaimedRestFill>> {
        self.fill_dedup.lock().claim_submitted_order_fill(input)
    }

    /// Claims an incremental fill during `generate_fill_reports` REST reconciliation.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::AlpacaError::Parse`] if deterministic trade ID or decimal conversion fails.
    pub fn claim_rest_fill(&self, input: RestFillClaimInput) -> AlpacaResult<Option<ClaimedRestFill>> {
        self.fill_dedup.lock().claim_rest_fill(input)
    }

    /// Returns `true` if a terminal event (`Canceled`, `Fill`, `Expired`, `Rejected`) was seen for `venue_order_id`.
    #[must_use]
    pub fn has_terminal_order_event(&self, venue_order_id: VenueOrderId) -> bool {
        let term = self.terminal_events.lock();
        term.contains(&(venue_order_id, AlpacaTradeEventKind::Canceled))
            || term.contains(&(venue_order_id, AlpacaTradeEventKind::Fill))
            || term.contains(&(venue_order_id, AlpacaTradeEventKind::Expired))
            || term.contains(&(venue_order_id, AlpacaTradeEventKind::Rejected))
    }

    /// Registers or returns a [`tokio::sync::Notify`] woken when `venue_order_id` hits terminal state.
    #[must_use]
    pub fn subscribe_terminal_notify(&self, venue_order_id: VenueOrderId) -> Arc<tokio::sync::Notify> {
        let mut guard = self.terminal_notifiers.lock();
        Arc::clone(guard.entry(venue_order_id).or_insert_with(|| Arc::new(tokio::sync::Notify::new())))
    }

    /// Removes any registered terminal notifier for `venue_order_id`.
    pub fn remove_terminal_notify(&self, venue_order_id: &VenueOrderId) {
        self.terminal_notifiers.lock().remove(venue_order_id);
    }

    /// Wakes any task awaiting terminal confirmation for `venue_order_id`.
    pub fn notify_terminal(&self, venue_order_id: VenueOrderId) {
        if let Some(notify) = self.terminal_notifiers.lock().remove(&venue_order_id) {
            notify.notify_waiters();
        }
    }

    /// Inserts `(venue_order_id, kind)` into the terminal-events deduplication cache, returning `true` if new.
    #[must_use]
    pub fn insert_terminal_event(&self, vid: VenueOrderId, kind: AlpacaTradeEventKind) -> bool {
        self.terminal_events.lock().insert((vid, kind))
    }

    /// Unconditionally records `(venue_order_id, kind)` in the terminal-events deduplication cache.
    pub fn add_terminal_event(&self, vid: VenueOrderId, kind: AlpacaTradeEventKind) {
        self.terminal_events.lock().add((vid, kind));
    }

    /// Unconditionally records `(venue_order_id, kind)` and wakes any terminal confirmation waiters.
    pub fn record_and_notify_terminal(&self, vid: VenueOrderId, kind: AlpacaTradeEventKind) {
        self.add_terminal_event(vid, kind);
        self.notify_terminal(vid);
    }

    /// Deduplicates an `OrderUpdated` emission by `(qty, price, trigger_price)` per [`VenueOrderId`].
    #[must_use]
    pub fn claim_order_updated(&self, vid: VenueOrderId, qty: Quantity, price: Option<Price>, trigger: Option<Price>) -> bool {
        let mut guard = self.emitted_updates.lock();
        cap_index_map(&mut guard, &vid);
        let target = (qty, price, trigger);
        if guard.get(&vid) == Some(&target) {
            return false;
        }
        guard.insert(vid, target);
        true
    }

    /// Returns `true` if an `OrderUpdated` event was already emitted for `venue_order_id`.
    #[must_use]
    pub fn has_emitted_update(&self, venue_order_id: &VenueOrderId) -> bool {
        self.emitted_updates.lock().contains_key(venue_order_id)
    }

    /// Returns a cloned cached [`OrderAny`] for `client_order_id`, if present.
    #[must_use]
    pub fn cached_order(&self, client_order_id: &ClientOrderId) -> Option<OrderAny> {
        self.cached_orders.lock().get(client_order_id).cloned()
    }

    /// Returns a point-in-time snapshot of all tracked `(ClientOrderId, OrderAny)` entries.
    #[must_use]
    pub fn cached_orders_snapshot(&self) -> Vec<(ClientOrderId, OrderAny)> {
        self.cached_orders.lock().iter().map(|(cid, order)| (*cid, order.clone())).collect()
    }

    /// Returns the stored [`OrderContext`] for `client_order_id`, if present.
    #[must_use]
    pub fn order_context(&self, client_order_id: &ClientOrderId) -> Option<OrderContext> {
        self.order_contexts.lock().get(client_order_id).copied()
    }

    /// Records pending modify parameters for `client_order_id`.
    pub fn insert_pending_modify(&self, cid: ClientOrderId, spec: PendingModifySpec) {
        self.pending_modifies.lock().insert(cid, spec);
    }

    /// Removes and returns pending modify parameters for `client_order_id`.
    #[must_use]
    pub fn remove_pending_modify(&self, cid: &ClientOrderId) -> Option<PendingModifySpec> {
        self.pending_modifies.lock().shift_remove(cid)
    }

    /// Marks `cid` as submitted, returning `false` if already present.
    #[must_use]
    pub fn mark_submitted(&self, cid: ClientOrderId) -> bool {
        self.submitted_orders.lock().insert(cid)
    }

    /// Returns `true` if `cid` was previously marked submitted.
    #[must_use]
    pub fn is_submitted(&self, cid: &ClientOrderId) -> bool {
        self.submitted_orders.lock().contains(cid)
    }

    /// Returns all client orders that have accumulated `>= 2` venue order IDs (e.g., via replace chains).
    #[must_use]
    pub fn multi_venue_order_ids(&self) -> Option<IndexMap<ClientOrderId, Vec<VenueOrderId>>> {
        let guard = self.venue_order_ids.lock();
        let multi: IndexMap<ClientOrderId, Vec<VenueOrderId>> =
            guard.iter().filter(|(_, ids)| ids.len() >= 2).map(|(cid, ids)| (*cid, ids.clone())).collect();
        (!multi.is_empty()).then_some(multi)
    }

    /// Resolves a tracked [`ClientOrderId`] from `vid`, optional `replaces`, or raw `client_order_id`.
    #[must_use]
    pub fn resolve_tracked_client_id(&self, vid: &VenueOrderId, replaces: Option<&str>, raw_cid: &str) -> Option<ClientOrderId> {
        self.client_order_id_for_venue(vid)
            .or_else(|| trimmed_venue_id(replaces).and_then(|r| self.client_order_id_for_venue(&r)))
            .or_else(|| trimmed_client_id(raw_cid).map(|cid| self.resolve_client_order_id(cid)))
    }

    fn hydrate_venue_id_from_cache(&self, core: &ExecutionClientCore, vid: VenueOrderId, scan_all_orders: bool) {
        if self.client_order_id_for_venue(&vid).is_some() {
            return;
        }
        if let Some(cid) = core.cache().client_order_id(&vid).copied() {
            self.record_venue_order_id(cid, vid);
            if let Ok(order) = core.get_order(&cid) {
                self.track_order(&order);
            }
            return;
        }
        if scan_all_orders
            && let Some(order) = core.cache().orders(None, None, None, None, None).into_iter().find(|o| o.venue_order_id() == Some(vid))
        {
            let cid = order.client_order_id();
            self.track_order(&order);
            self.record_venue_order_id(cid, vid);
        }
    }

    /// Hydrates tracking maps from `core.cache()` for an inbound [`AlpacaExecutionUpdate`].
    pub fn hydrate_update_from_cache(&self, core: &ExecutionClientCore, update: &AlpacaExecutionUpdate) {
        if let Some(replaces_vid) = update.replaces {
            self.hydrate_venue_id_from_cache(core, replaces_vid, true);
        }
        self.hydrate_venue_id_from_cache(core, update.venue_order_id, false);
        let lookup_cid = update.replaces.and_then(|r_vid| self.client_order_id_for_venue(&r_vid))
            .or_else(|| self.client_order_id_for_venue(&update.venue_order_id))
            .unwrap_or_else(|| self.resolve_client_order_id(update.client_order_id));
        if let Ok(order) = core.get_order(&lookup_cid) {
            self.track_order(&order);
        }
    }

    fn lookup_cached_or_tracked_cid(&self, core: &ExecutionClientCore, vid: &VenueOrderId) -> Option<ClientOrderId> {
        self.client_order_id_for_venue(vid).or_else(|| core.cache().client_order_id(vid).copied())
    }

    /// Resolves and normalizes lineage on an [`AlpacaOrderResponse`] against tracking and `core.cache()`.
    pub fn resolve_order_response_lineage(&self, core: &ExecutionClientCore, resp: &mut AlpacaOrderResponse) -> Option<ClientOrderId> {
        let vid = VenueOrderId::new(resp.id.trim());
        let replaces_vid = trimmed_venue_id(resp.replaces.as_deref());
        let canonical_cid = replaces_vid.and_then(|r_vid| self.lookup_cached_or_tracked_cid(core, &r_vid))
            .or_else(|| self.lookup_cached_or_tracked_cid(core, &vid))
            .or_else(|| trimmed_client_id(&resp.client_order_id).map(|cid| self.resolve_client_order_id(cid)));
        if let Some(cid) = canonical_cid {
            if let Some(alias_cid) = trimmed_client_id(&resp.client_order_id) {
                self.record_client_order_id_alias(alias_cid, cid);
            }
            if let Some(r_vid) = replaces_vid {
                self.record_venue_order_id(cid, r_vid);
            }
            self.record_venue_order_id(cid, vid);
            resp.client_order_id = cid.as_str().to_string();
        }
        canonical_cid
    }

    fn seed_initial_response_lineage(&self, core: &ExecutionClientCore, resp: &AlpacaOrderResponse) {
        if resp.replaces.is_some() {
            return;
        }
        if let Some(cid) = trimmed_client_id(&resp.client_order_id) {
            self.record_venue_order_id(cid, VenueOrderId::new(resp.id.trim()));
            if let Ok(order) = core.get_order(&cid) {
                self.track_order(&order);
            }
        }
    }

    fn seed_replaced_response_lineage(&self, core: &ExecutionClientCore, resp: &AlpacaOrderResponse) {
        let Some(prev_vid) = trimmed_venue_id(resp.replaces.as_deref()) else {
            return;
        };
        let vid = VenueOrderId::new(resp.id.trim());
        if self.is_child_leg_venue_id(&prev_vid) {
            self.record_child_leg_venue_id(vid);
        }
        let parsed_cid = trimmed_client_id(&resp.client_order_id);
        let Some(cid) = self.lookup_cached_or_tracked_cid(core, &prev_vid).or(parsed_cid) else {
            return;
        };
        self.record_venue_order_id(cid, prev_vid);
        self.record_venue_order_id(cid, vid);
        if let Ok(order) = core.get_order(&cid) {
            self.track_order(&order);
        }
        if let Some(alias_cid) = parsed_cid {
            self.record_client_order_id_alias(alias_cid, cid);
        }
    }

    /// Records a [`VenueOrderId`] discovered as a nested child leg of an OTO/Bracket/OCO order.
    pub fn record_child_leg_venue_id(&self, venue_order_id: VenueOrderId) {
        self.child_leg_venue_ids.lock().add(venue_order_id);
    }

    /// Returns `true` when `venue_order_id` was observed as a nested child leg.
    #[must_use]
    pub fn is_child_leg_venue_id(&self, venue_order_id: &VenueOrderId) -> bool {
        self.child_leg_venue_ids.lock().contains(venue_order_id)
    }

    /// Resolves `reduce_only` for an order report using cache/tracking or cold-start inference.
    #[must_use]
    pub fn resolve_report_reduce_only(
        &self,
        core: &ExecutionClientCore,
        resp: &AlpacaOrderResponse,
        report: &OrderStatusReport,
        cold_short_symbols: Option<&AHashSet<String>>,
    ) -> bool {
        if let Some(cid) = report.client_order_id
            && let Some(existing) = core.get_order(&cid).ok().or_else(|| self.cached_order(&cid))
        {
            return existing.is_reduce_only();
        }
        let sym_upper = report.instrument_id.symbol.as_str().trim().to_ascii_uppercase();
        let has_short = cold_short_symbols.is_some_and(|s| s.contains(&sym_upper))
            || !core
                .cache()
                .positions_open(
                    None,
                    Some(&report.instrument_id),
                    None,
                    Some(&core.account_id),
                    Some(PositionSide::Short),
                )
                .is_empty();
        let is_child_leg = self.is_child_leg_venue_id(&report.venue_order_id);
        let long_only_sell = resp.side == AlpacaOrderSide::Sell && !has_short;
        infer_cold_start_reduce_only(resp, is_child_leg, long_only_sell)
            || (has_short && resp.side == AlpacaOrderSide::Buy)
    }

    fn seed_nested_child_leg_ids(&self, flat_orders: &[AlpacaOrderResponse]) {
        for resp in flat_orders {
            for leg in resp.legs.iter().flatten() {
                if let Some(vid) = trimmed_venue_id(Some(&leg.id)) {
                    self.record_child_leg_venue_id(vid);
                }
            }
        }
    }

    fn propagate_replaced_child_leg_ids(&self, flat_orders: &[AlpacaOrderResponse]) {
        let max_passes = flat_orders.len().clamp(1, 16);
        for _ in 0..max_passes {
            let mut propagated = false;
            for resp in flat_orders {
                if let Some(prev_vid) = trimmed_venue_id(resp.replaces.as_deref())
                    && let Some(vid) = trimmed_venue_id(Some(&resp.id))
                    && self.is_child_leg_venue_id(&prev_vid)
                    && !self.is_child_leg_venue_id(&vid)
                {
                    self.record_child_leg_venue_id(vid);
                    propagated = true;
                }
            }
            if !propagated {
                break;
            }
        }
    }

    /// Seeds initial and replaced order lineage from flattened REST order responses.
    pub fn seed_order_responses_lineage(
        &self,
        core: &ExecutionClientCore,
        flat_orders: &[AlpacaOrderResponse],
    ) {
        self.seed_nested_child_leg_ids(flat_orders);
        self.propagate_replaced_child_leg_ids(flat_orders);
        for resp in flat_orders.iter().rev() {
            self.seed_initial_response_lineage(core, resp);
        }
        for resp in flat_orders.iter().rev() {
            self.seed_replaced_response_lineage(core, resp);
        }
    }

    /// Clears all tracked orders, lineage maps, and deduplication caches.
    pub fn clear(&self) {
        self.cached_orders.lock().clear();
        self.order_contexts.lock().clear();
        self.venue_order_ids.lock().clear();
        self.client_order_id_by_venue.lock().clear();
        self.canonical_client_order_ids.lock().clear();
        self.submitted_orders.lock().clear();
        self.pending_modifies.lock().clear();
        self.emitted_updates.lock().clear();
        self.fill_dedup.lock().clear();
        self.terminal_events.lock().clear();
        self.child_leg_venue_ids.lock().clear();
        for (_, notify) in self.terminal_notifiers.lock().drain() {
            notify.notify_waiters();
        }
        self.instrument_queues.lock().clear();
    }
}
