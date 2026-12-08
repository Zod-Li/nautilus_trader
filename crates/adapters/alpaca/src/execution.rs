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

//! `AlpacaExecutionClient` implementation of [`ExecutionClient`] for Alpaca Markets REST v2
//! and `trade_updates` WebSocket streaming.
//!
//! Supports single-leg orders (`Market`, `Limit`, `StopMarket`, `StopLimit`, `TrailingStopMarket`),
//! multi-leg `OrderList` submissions mapped to Alpaca `order_class: "bracket" | "oco" | "oto"`,
//! order modification (`PATCH /v2/orders/{id}`), order cancellation (`DELETE /v2/orders/{id}`),
//! `FifoCache` event deduplication, and startup/periodic reconciliation reports
//! (`OrderStatusReport`, `FillReport`, `PositionStatusReport`).

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use async_trait::async_trait;
use indexmap::IndexMap;
use nautilus_common::{
    cache::CacheView,
    clients::ExecutionClient,
    live::{runner::try_get_exec_event_sender, runtime::get_runtime, sender::EventSender},
    messages::{
        ExecutionEvent,
        execution::{
            BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
            GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
            ModifyOrder, QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
        },
    },
};
use nautilus_core::{
    Params, UnixNanos,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_execution::client::core::ExecutionClientCore;
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    accounts::AccountAny,
    enums::{AccountType, OmsType},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue,
        VenueOrderId,
    },
    orders::Order,
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance},
};
use tokio::task::JoinHandle;

use crate::{
    cancel_coordinator::{AlpacaCancelCoordinator, FallbackCancelOrder},
    common::consts::ALPACA_VENUE,
    config::{AlpacaConfig, AlpacaWsFaultCallback},
    error::{AlpacaError, AlpacaResult},
    http::{
        client::AlpacaHttpClient,
        models::AlpacaOrderResponse,
        parse::{
            DEFAULT_EQUITY_PRICE_PRECISION, DEFAULT_EQUITY_SIZE_PRECISION, parse_account_state,
            parse_order_status_report, parse_position_status_report,
        },
    },
    order_builder::{
        build_order_list_request, build_replace_order_request, build_single_order_request,
        validate_naked_reduce_only_exit,
    },
    reconciler::{AlpacaOrderReconciler, CancelOrderTarget, ModifyTaskSpec},
    tracking::{SharedExecutionTracking, spawn_alpaca_order_task},
    websocket::{
        client::{AlpacaWsClient, AlpacaWsLifecycleObserver},
        parse::AlpacaExecutionUpdate,
    },
};
pub(crate) use crate::tracking::block_on_alpaca_future;
#[cfg(test)]
use crate::websocket::messages::AlpacaTradeEventKind;

/// WebSocket lifecycle observer triggering non-blocking fault callbacks and reconnect reconciliation.
#[derive(Debug)]
pub struct AlpacaExecutionWsObserver {
    pub(crate) http_client: Arc<AlpacaHttpClient>,
    pub(crate) emitter: ExecutionEventEmitter,
    pub(crate) tracking: SharedExecutionTracking,
    pub(crate) clock: &'static AtomicTime,
    pub(crate) reconnecting: AtomicBool,
    pub(crate) ws_fault_callback: Option<AlpacaWsFaultCallback>,
}

impl AlpacaWsLifecycleObserver for AlpacaExecutionWsObserver {
    fn on_ws_authenticated(&self) {}

    fn on_ws_listening(&self, _streams: &[String]) {
        if self.reconnecting.swap(false, Ordering::AcqRel) {
            let http = Arc::clone(&self.http_client);
            let reconciler = AlpacaOrderReconciler::new(self.emitter.clone(), self.tracking.clone(), self.clock);
            spawn_alpaca_order_task(async move {
                reconciler.reconcile_tracked_orders_once(&http).await;
            });
        }
    }

    fn on_ws_reconnecting(&self, reconnect_count: u32) {
        self.reconnecting.store(true, Ordering::Release);
        if let Some(ref cb) = self.ws_fault_callback {
            cb.dispatch("ALPACA_WS_RECONNECTING", &format!("Alpaca trade_updates reconnecting attempt {reconnect_count}"));
        }
    }

    fn on_ws_auth_failed(&self, reason: &str) {
        log::error!("Alpaca trade_updates WebSocket authentication failed: {reason}");
        if let Some(ref cb) = self.ws_fault_callback {
            cb.dispatch("ALPACA_WS_AUTH_FAILED", reason);
        }
    }

    fn on_ws_disconnected(&self, reason: &str) {
        log::error!("Alpaca trade_updates WebSocket disconnected: {reason}");
        if let Some(ref cb) = self.ws_fault_callback {
            cb.dispatch("ALPACA_WS_DISCONNECTED", reason);
        }
    }
}

/// Alpaca Markets execution client implementing [`ExecutionClient`].
#[derive(Debug)]
pub struct AlpacaExecutionClient {
    core: ExecutionClientCore,
    config: AlpacaConfig,
    http_client: Arc<AlpacaHttpClient>,
    ws_client: Option<AlpacaWsClient>,
    ws_dispatch_task: Option<JoinHandle<()>>,
    emitter: ExecutionEventEmitter,
    clock: &'static AtomicTime,
    tracking: SharedExecutionTracking,
    reconciler: AlpacaOrderReconciler,
    cancel_coordinator: AlpacaCancelCoordinator,
    connect_ws_on_connect: bool,
}

impl Drop for AlpacaExecutionClient {
    fn drop(&mut self) { self.stop_background_tasks(); }
}

impl AlpacaExecutionClient {
    /// Creates a new [`AlpacaExecutionClient`] from a validated [`AlpacaConfig`].
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaError`] if configuration validation or HTTP/WS client construction fails.
    pub fn new(
        trader_id: TraderId,
        client_id: ClientId,
        account_id: AccountId,
        config: AlpacaConfig,
        cache: impl Into<CacheView>,
    ) -> AlpacaResult<Self> {
        config.validate()?;
        let http_client = Arc::new(AlpacaHttpClient::new(config.clone())?);
        let venue = Venue::from(config.venue.as_str());
        let clock = get_atomic_clock_realtime();
        let core = ExecutionClientCore::new(
            trader_id, client_id, venue, OmsType::Netting, account_id,
            AccountType::Margin, Some(Currency::USD()), cache,
        );
        let mut emitter = ExecutionEventEmitter::new(
            clock, trader_id, account_id, AccountType::Margin, Some(Currency::USD()),
        );
        if let Some(sender) = try_get_exec_event_sender() {
            emitter.set_sender(sender);
        }
        let tracking = SharedExecutionTracking::default();
        let reconciler = AlpacaOrderReconciler::new(emitter.clone(), tracking.clone(), clock);
        let cancel_coordinator = AlpacaCancelCoordinator::new(Arc::clone(&http_client), reconciler.clone());
        let ws_observer: Arc<dyn AlpacaWsLifecycleObserver> = Arc::new(AlpacaExecutionWsObserver {
            http_client: Arc::clone(&http_client),
            emitter: emitter.clone(),
            tracking: tracking.clone(),
            clock,
            reconnecting: AtomicBool::new(false),
            ws_fault_callback: config.ws_fault_callback.clone(),
        });
        let ws_client = AlpacaWsClient::new(
            config.clone(), account_id, DEFAULT_EQUITY_PRICE_PRECISION,
            DEFAULT_EQUITY_SIZE_PRECISION, Some(ws_observer),
        )?;
        Ok(Self {
            core, config, http_client, ws_client: Some(ws_client), ws_dispatch_task: None,
            emitter, clock, tracking, reconciler, cancel_coordinator, connect_ws_on_connect: true,
        })
    }

    /// Installs or replaces the execution event sender on the client's [`ExecutionEventEmitter`].
    pub fn set_sender(&mut self, sender: impl Into<EventSender<ExecutionEvent>>) {
        self.emitter.set_sender(sender);
    }

    /// Configures whether `connect()` dials the WebSocket `trade_updates` stream in addition
    /// to verifying the REST `/v2/account` endpoint.
    #[must_use]
    pub const fn with_ws_enabled(mut self, enabled: bool) -> Self {
        self.connect_ws_on_connect = enabled;
        self
    }

    /// Returns a reference to the underlying [`AlpacaHttpClient`].
    #[must_use]
    pub fn http_client(&self) -> &AlpacaHttpClient {
        &self.http_client
    }

    /// Returns a reference to the [`ExecutionEventEmitter`].
    #[must_use]
    pub const fn emitter(&self) -> &ExecutionEventEmitter {
        &self.emitter
    }

    /// Returns the canonical [`ClientOrderId`] mapped to `venue_order_id`, if known.
    #[must_use]
    pub fn client_order_id_for_venue(&self, venue_order_id: &VenueOrderId) -> Option<ClientOrderId> {
        self.tracking.client_order_id_for_venue(venue_order_id)
    }

    /// Records a [`VenueOrderId`] mapping for a canonical [`ClientOrderId`].
    pub fn record_venue_order_id(&self, client_order_id: ClientOrderId, venue_order_id: VenueOrderId) {
        self.tracking.record_venue_order_id(client_order_id, venue_order_id);
    }

    /// Processes a decoded [`AlpacaExecutionUpdate`] (from `trade_updates` WebSocket or DST harness),
    /// applying `FifoCache` deduplication and emitting normalized order/fill events.
    pub fn ingest_execution_update(&self, update: AlpacaExecutionUpdate) {
        self.tracking.hydrate_update_from_cache(&self.core, &update);
        self.reconciler.dispatch_ws_update(update);
    }

    /// Reconciles all tracked non-terminal open orders once via REST.
    pub async fn reconcile_open_orders(&self) {
        self.reconciler.reconcile_tracked_orders_once(&self.http_client).await;
    }

    fn stop_background_tasks(&mut self) {
        self.cancel_coordinator.shutdown();
        if let Some(task) = self.ws_dispatch_task.take() { task.abort(); }
    }

    fn parse_order_status_from_resp(&self, mut resp: AlpacaOrderResponse, ts_init: UnixNanos) -> anyhow::Result<OrderStatusReport> {
        self.tracking.resolve_order_response_lineage(&self.core, &mut resp);
        Ok(parse_order_status_report(&resp, self.core.account_id, &self.config.venue, ts_init)?)
    }
}

#[async_trait(?Send)]
impl ExecutionClient for AlpacaExecutionClient {
    fn is_connected(&self) -> bool { self.core.is_connected() }
    fn client_id(&self) -> ClientId { self.core.client_id }
    fn account_id(&self) -> AccountId { self.core.account_id }
    fn venue(&self) -> Venue { self.core.venue }
    fn oms_type(&self) -> OmsType { self.core.oms_type }
    fn get_account(&self) -> Option<AccountAny> { self.core.cache().account(&self.core.account_id).map(|a| (*a).clone()) }
    fn retain_unresolved_submissions(&self) -> bool { true }
    fn venue_order_ids(&self, _: &ExecutionMassStatus) -> Option<IndexMap<ClientOrderId, Vec<VenueOrderId>>> { self.tracking.multi_venue_order_ids() }
    fn handles_order_venue(&self, venue: Venue) -> bool {
        venue == self.core.venue || matches!(venue.as_str(), "XNAS" | "XNYS" | "ARCX") || venue.as_str() == ALPACA_VENUE
    }
    fn generate_account_state(&self, balances: Vec<AccountBalance>, margins: Vec<MarginBalance>, reported: bool, ts_event: UnixNanos, info: Option<Params>) -> anyhow::Result<()> {
        self.emitter.emit_account_state(balances, margins, reported, ts_event, info);
        Ok(())
    }

    fn start(&mut self) -> anyhow::Result<()> {
        if self.core.is_started() { return Ok(()); }
        if let Some(sender) = try_get_exec_event_sender() { self.emitter.set_sender(sender); }
        self.core.set_started();
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        if self.core.is_stopped() { return Ok(()); }
        self.stop_background_tasks();
        self.core.set_disconnected();
        self.core.set_stopped();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.cancel_coordinator.shutdown();
        self.tracking.clear();
        self.core.set_disconnected();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        self.tracking.clear();
        Ok(())
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.core.is_connected() { return Ok(()); }
        let acct_resp = self.http_client.get_account().await?;
        let mut account_state = parse_account_state(&acct_resp, &self.config.venue, self.clock.get_time_ns())?;
        account_state.account_id = self.core.account_id;
        self.emitter.send_account_state(account_state);
        for order in self.core.cache().orders(None, None, None, None, None) { self.tracking.track_order(&order); }
        if self.connect_ws_on_connect && let Some(ref mut ws) = self.ws_client {
            let mut rx = ws.connect().await?;
            let reconciler = self.reconciler.clone();
            self.ws_dispatch_task = Some(get_runtime().spawn(async move {
                while let Some(update) = rx.recv().await { reconciler.dispatch_ws_update(update); }
            }));
        }
        self.core.set_connected();
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop_background_tasks();
        if let Some(ref mut ws) = self.ws_client { ws.disconnect().await; }
        self.core.set_disconnected();
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        let (cid, instrument_id) = (order.client_order_id(), order.instrument_id());
        self.tracking.track_order(&order);
        if let Err(reason) = validate_naked_reduce_only_exit(&self.core.cache(), &order) {
            self.emitter.emit_order_denied(&order, reason);
            return Ok(());
        }
        if !self.tracking.mark_submitted(cid) {
            log::warn!("Ignoring duplicate submit_order for client_order_id={cid}");
            return Ok(());
        }
        let req = match build_single_order_request(&order) {
            Ok(r) => r,
            Err(e) => { self.emitter.emit_order_denied(&order, &e.to_string()); return Ok(()); }
        };
        self.emitter.emit_order_submitted(&order);
        let (http, reconciler, order_clone) = (Arc::clone(&self.http_client), self.reconciler.clone(), order.clone());
        self.tracking.spawn_instrument_order_task(instrument_id, async move {
            reconciler.submit_single_order_and_reconcile(&http, order_clone, req).await;
        });
        Ok(())
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let orders = self.core.get_orders_for_list(&cmd.order_list)?;
        if orders.is_empty() { return Ok(()); }
        let instrument_id = orders[0].instrument_id();
        for order in &orders {
            let cid = order.client_order_id();
            self.tracking.track_order(order);
            if !self.tracking.mark_submitted(cid) { anyhow::bail!("Duplicate client_order_id {cid} in order list"); }
        }
        let req = match build_order_list_request(&orders) {
            Ok(r) => r,
            Err(e) => {
                let reason = e.to_string();
                for order in &orders { self.emitter.emit_order_denied(order, &reason); }
                return Ok(());
            }
        };
        for order in &orders { self.emitter.emit_order_submitted(order); }
        let (http, reconciler, order_list_id) = (Arc::clone(&self.http_client), self.reconciler.clone(), cmd.order_list.id);
        self.tracking.spawn_instrument_order_task(instrument_id, async move {
            reconciler.submit_order_list_and_reconcile(&http, orders, req, order_list_id).await;
        });
        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        let ts_now = self.clock.get_time_ns();
        self.tracking.track_order(&order);
        let venue_order_id = cmd.venue_order_id.or_else(|| order.venue_order_id()).or_else(|| self.tracking.current_venue_order_id(&cmd.client_order_id));
        if let Some(vid) = venue_order_id {
            self.tracking.record_venue_order_id(cmd.client_order_id, vid);
        } else if !self.tracking.is_submitted(&cmd.client_order_id) {
            self.emitter.emit_order_modify_rejected(&order, None, "cannot modify order without VenueOrderId", ts_now);
            return Ok(());
        }
        let fallback = (cmd.quantity, cmd.price, cmd.trigger_price);
        let spec = ModifyTaskSpec { venue_order_id, replace_req: build_replace_order_request(&cmd), fallback };
        self.tracking.insert_pending_modify(cmd.client_order_id, fallback);
        let (http, reconciler, instrument_id) = (Arc::clone(&self.http_client), self.reconciler.clone(), order.instrument_id());
        self.tracking.spawn_instrument_order_task(instrument_id, async move {
            reconciler.modify_order_and_reconcile(&http, order, spec).await;
        });
        Ok(())
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let cached_order = self.core.get_order(&cmd.client_order_id).ok().or_else(|| self.tracking.cached_order(&cmd.client_order_id));
        if let Some(ref order) = cached_order {
            self.tracking.track_order(order);
        }
        let venue_order_id = cmd.venue_order_id
            .or_else(|| cached_order.as_ref().and_then(Order::venue_order_id))
            .or_else(|| self.tracking.current_venue_order_id(&cmd.client_order_id));
        if let Some(vid) = venue_order_id {
            self.tracking.record_venue_order_id(cmd.client_order_id, vid);
        } else if !self.tracking.is_submitted(&cmd.client_order_id) {
            self.emitter.emit_order_cancel_rejected_event(
                cmd.strategy_id, cmd.instrument_id, cmd.client_order_id, None,
                "cannot cancel order without VenueOrderId", self.clock.get_time_ns(),
            );
            return Ok(());
        }
        let (coordinator, tracking, reconciler) = (self.cancel_coordinator.clone(), self.tracking.clone(), self.reconciler.clone());
        self.tracking.spawn_instrument_order_task(cmd.instrument_id, async move {
            let Some(active_vid) = tracking.current_venue_order_id(&cmd.client_order_id).or(venue_order_id) else {
                reconciler.emitter.emit_order_cancel_rejected_event(
                    cmd.strategy_id, cmd.instrument_id, cmd.client_order_id, None,
                    "cannot cancel order without VenueOrderId", reconciler.clock.get_time_ns(),
                );
                return;
            };
            let target = CancelOrderTarget { strategy_id: cmd.strategy_id, instrument_id: cmd.instrument_id, client_order_id: cmd.client_order_id, venue_order_id: active_vid };
            coordinator.cancel_single(target, cached_order).await;
        });
        Ok(())
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let mut fallback_orders = Vec::new();
        for order in self.core.cache().orders(None, Some(&cmd.instrument_id), None, None, None) {
            self.tracking.track_order(&order);
            if !order.is_closed() && cmd.order_side.is_none_or(|filter| order.order_side() == filter) {
                fallback_orders.push(FallbackCancelOrder {
                    strategy_id: order.strategy_id(), client_order_id: order.client_order_id(),
                    venue_order_id: order.venue_order_id(), status: order.status(),
                });
            }
        }
        let coordinator = self.cancel_coordinator.clone();
        self.tracking.spawn_instrument_order_task(cmd.instrument_id, async move {
            coordinator.cancel_all_for_instrument(cmd.strategy_id, cmd.instrument_id, cmd.order_side, fallback_orders).await;
        });
        Ok(())
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        for cancel in cmd.cancels { self.cancel_order(cancel)?; }
        Ok(())
    }

    fn query_account(&self, _cmd: QueryAccount) -> anyhow::Result<()> {
        let http = Arc::clone(&self.http_client);
        let acct_resp = block_on_alpaca_future(async move { http.get_account().await })?;
        let mut state = parse_account_state(&acct_resp, &self.config.venue, self.clock.get_time_ns())?;
        state.account_id = self.core.account_id;
        self.emitter.send_account_state(state);
        Ok(())
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        let http = Arc::clone(&self.http_client);
        let cid_str = cmd.client_order_id.as_str().to_string();
        let tracked_vid = cmd.venue_order_id.or_else(|| self.tracking.current_venue_order_id(&cmd.client_order_id)).map(|v| v.as_str().to_string());
        let resp = block_on_alpaca_future(async move {
            if let Some(ref vid_str) = tracked_vid && let Ok(r) = http.get_order(vid_str).await {
                return Ok(r);
            }
            http.get_order_by_client_order_id(&cid_str).await
        })?;
        self.emitter.send_order_status_report(self.parse_order_status_from_resp(resp, self.clock.get_time_ns())?);
        Ok(())
    }

    async fn generate_order_status_report(&self, cmd: &GenerateOrderStatusReport) -> anyhow::Result<Option<OrderStatusReport>> {
        let ts_init = self.clock.get_time_ns();
        if let Some(cid) = cmd.client_order_id {
            match self.http_client.get_order_by_client_order_id(cid.as_str()).await {
                Ok(resp) => return Ok(Some(self.parse_order_status_from_resp(resp, ts_init)?)),
                Err(AlpacaError::DeterministicReject { status: 404, .. })
                    if cmd.venue_order_id.is_none() && self.tracking.current_venue_order_id(&cid).is_none() => return Ok(None),
                Err(AlpacaError::DeterministicReject { status: 404, .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        let target_vid = cmd.venue_order_id.or_else(|| cmd.client_order_id.and_then(|cid| self.tracking.current_venue_order_id(&cid)));
        let Some(vid) = target_vid else { return Ok(None) };
        match self.http_client.get_order(vid.as_str()).await {
            Ok(resp) => Ok(Some(self.parse_order_status_from_resp(resp, ts_init)?)),
            Err(AlpacaError::DeterministicReject { status: 404, .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn generate_order_status_reports(&self, cmd: &GenerateOrderStatusReports) -> anyhow::Result<Vec<OrderStatusReport>> {
        let status_filter = if cmd.open_only { Some("open") } else { Some("all") };
        let flat_orders = AlpacaOrderReconciler::flatten_order_responses(self.http_client.list_orders(status_filter).await?);
        self.tracking.seed_order_responses_lineage(&self.core, &flat_orders);
        let ts_init = self.clock.get_time_ns();
        let mut reports = Vec::with_capacity(flat_orders.len());
        for resp in flat_orders {
            let report = self.parse_order_status_from_resp(resp, ts_init)?;
            let keep = cmd.instrument_id.is_none_or(|i| report.instrument_id == i)
                && cmd.start.is_none_or(|s| report.ts_last >= s)
                && cmd.end.is_none_or(|e| report.ts_accepted <= e);
            if keep { reports.push(report); }
        }
        Ok(reports)
    }

    async fn generate_fill_reports(&self, cmd: GenerateFillReports) -> anyhow::Result<Vec<FillReport>> {
        let raw_orders = if let Some(vid) = cmd.venue_order_id {
            match self.http_client.get_order(vid.as_str()).await {
                Ok(order) => vec![order],
                Err(AlpacaError::DeterministicReject { status: 404, .. }) => Vec::new(),
                Err(e) => return Err(e.into()),
            }
        } else {
            self.http_client.list_orders(Some("all")).await?
        };
        let flat_orders = AlpacaOrderReconciler::flatten_order_responses(raw_orders);
        self.tracking.seed_order_responses_lineage(&self.core, &flat_orders);
        let ts_init = self.clock.get_time_ns();
        let mut fills = Vec::new();
        for resp in flat_orders {
            if let Some(report) = self.reconciler.build_rest_fill_report(&self.core, &cmd, resp, (&self.config.venue, ts_init))? {
                fills.push(report);
            }
        }
        Ok(fills)
    }

    async fn generate_position_status_reports(&self, cmd: &GeneratePositionStatusReports) -> anyhow::Result<Vec<PositionStatusReport>> {
        let raw_positions = self.http_client.list_positions().await?;
        let ts_init = self.clock.get_time_ns();
        let mut reports = Vec::with_capacity(raw_positions.len());
        for pos in raw_positions {
            let report = parse_position_status_report(&pos, self.core.account_id, &self.config.venue, ts_init)?;
            if cmd.instrument_id.is_none_or(|inst| report.instrument_id == inst) { reports.push(report); }
        }
        Ok(reports)
    }

    fn register_external_order(&self, cid: ClientOrderId, vid: VenueOrderId, _: InstrumentId, _: StrategyId, _: UnixNanos) {
        self.tracking.record_venue_order_id(cid, vid);
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc, time::Duration};

    use nautilus_common::{
        cache::Cache,
        clients::ExecutionClient,
        live::runner::replace_exec_event_sender,
        messages::{
            ExecutionEvent,
            execution::{CancelOrder, ModifyOrder, SubmitOrder},
        },
    };
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        enums::{
            LiquiditySide, OmsType, OrderSide, OrderType, TimeInForce, TriggerType,
        },
        events::{OrderEventAny, OrderFilled},
        identifiers::{
            AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, Symbol,
            TradeId, TraderId, VenueOrderId,
        },
        instruments::{Equity, InstrumentAny},
        orders::{LimitOrder, MarketOrder, OrderAny, StopMarketOrder},
        position::Position,
        types::{Currency, Money, Price, Quantity},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::mpsc::UnboundedReceiver,
    };

    use super::*;
    use crate::{
        common::{ALPACA_VENUE, AlpacaCredential, AlpacaEnvironment},
        websocket::{
            AlpacaWsFrameClassification, classify_alpaca_ws_frame, parse_trade_update_payload,
        },
    };

    async fn read_test_http_request(stream: &mut TcpStream) -> (String, String) {
        let mut buf = Vec::with_capacity(2048);
        let mut tmp = [0u8; 512];
        loop {
            let n = stream.read(&mut tmp).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let raw = String::from_utf8_lossy(&buf);
        let first_line = raw.lines().next().unwrap_or("");
        let mut parts = first_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let path = parts.next().unwrap_or("").to_string();
        (method, path)
    }

    async fn write_test_http_response(stream: &mut TcpStream, status_line: &str, body: &str) {
        let resp = format!(
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(resp.as_bytes()).await.unwrap();
        let _ = stream.shutdown().await;
    }

    fn build_test_stop_order(cid: &str, symbol: &str, qty: &str, trigger_px: &str) -> OrderAny {
        OrderAny::StopMarket(
            StopMarketOrder::new_checked(
                TraderId::from("TRADER-001"),
                StrategyId::from("STRAT-001"),
                InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
                ClientOrderId::from(cid),
                OrderSide::Sell,
                Quantity::from(qty),
                Price::from(trigger_px),
                TriggerType::Default,
                TimeInForce::Gtc,
                None,
                false,
                true,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
            )
            .expect("valid StopMarketOrder"),
        )
    }

    fn build_test_client(
        http_base_url: &str,
        cache: Rc<RefCell<Cache>>,
    ) -> (AlpacaExecutionClient, UnboundedReceiver<ExecutionEvent>) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        replace_exec_event_sender(tx.clone());
        let cred = AlpacaCredential::new_checked("PKTESTKEY12345678", "SKTESTSECRET87654321")
            .expect("valid test credential");
        let cfg = AlpacaConfig::new_checked(
            AlpacaEnvironment::Paper,
            http_base_url,
            "ws://127.0.0.1:9/stream",
            cred,
            5,
            1,
            10,
            50,
            100,
            ALPACA_VENUE,
        )
        .expect("valid AlpacaConfig");
        let mut client = AlpacaExecutionClient::new(
            TraderId::from("TRADER-001"),
            ClientId::from(ALPACA_VENUE),
            AccountId::from("ALPACA-001"),
            cfg,
            cache,
        )
        .expect("valid AlpacaExecutionClient")
        .with_ws_enabled(false);
        client.set_sender(tx);
        (client, rx)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_cancel_order_204_pending_cancel_does_not_emit_premature_canceled_and_reconciles_fill() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let (pending_seen_tx, pending_seen_rx) = tokio::sync::oneshot::channel::<()>();
        let (allow_fill_tx, allow_fill_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            // 1. DELETE /v2/orders/VEN-PEND-FILL-1 -> 204 No Content
            let (mut s1, _) = listener.accept().await.unwrap();
            let (m1, p1) = read_test_http_request(&mut s1).await;
            assert_eq!((m1.as_str(), p1.as_str()), ("DELETE", "/v2/orders/VEN-PEND-FILL-1"));
            write_test_http_response(&mut s1, "204 No Content", "").await;

            // 2. Immediate GET /v2/orders/VEN-PEND-FILL-1?nested=true -> status: "pending_cancel"
            let (mut s2, _) = listener.accept().await.unwrap();
            let (m2, p2) = read_test_http_request(&mut s2).await;
            assert_eq!(
                (m2.as_str(), p2.as_str()),
                ("GET", "/v2/orders/VEN-PEND-FILL-1?nested=true")
            );
            write_test_http_response(
                &mut s2,
                "200 OK",
                r#"{"id":"VEN-PEND-FILL-1","client_order_id":"CID-PEND-FILL-1","created_at":"2026-03-31T14:40:00Z","symbol":"AAPL","qty":"50","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"pending_cancel"}"#,
            )
            .await;
            let _ = pending_seen_tx.send(());

            // Wait until test asserts zero premature events were emitted during pending_cancel
            let _ = allow_fill_rx.await;

            // 3. Follow-up GET /v2/orders/VEN-PEND-FILL-1?nested=true -> status: "filled" (stop triggered before cancel took effect)
            let (mut s3, _) = listener.accept().await.unwrap();
            let (m3, p3) = read_test_http_request(&mut s3).await;
            assert_eq!(
                (m3.as_str(), p3.as_str()),
                ("GET", "/v2/orders/VEN-PEND-FILL-1?nested=true")
            );
            write_test_http_response(
                &mut s3,
                "200 OK",
                r#"{"id":"VEN-PEND-FILL-1","client_order_id":"CID-PEND-FILL-1","created_at":"2026-03-31T14:40:00Z","filled_at":"2026-03-31T14:40:01Z","symbol":"AAPL","qty":"50","filled_qty":"50","filled_avg_price":"189.80","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"filled"}"#,
            )
            .await;
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client(&base_url, cache.clone());
        let stop_order = build_test_stop_order("CID-PEND-FILL-1", "AAPL", "50", "190.00");
        cache
            .borrow_mut()
            .add_order(stop_order, None, Some(ClientId::from(ALPACA_VENUE)), false)
            .unwrap();
        client.record_venue_order_id(
            ClientOrderId::from("CID-PEND-FILL-1"),
            VenueOrderId::from("VEN-PEND-FILL-1"),
        );

        let cancel_cmd = CancelOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-PEND-FILL-1"),
            Some(VenueOrderId::from("VEN-PEND-FILL-1")),
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        );
        client.cancel_order(cancel_cmd).unwrap();

        tokio::time::timeout(Duration::from_secs(2), pending_seen_rx)
            .await
            .expect("timed out waiting for initial pending_cancel GET")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(
            rx.try_recv().is_err(),
            "Must NOT emit OrderCanceled while order status is pending_cancel"
        );

        let _ = allow_fill_tx.send(());

        let ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderFilled event")
            .unwrap();
        let ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderCancelRejected event")
            .unwrap();

        match ev1 {
            ExecutionEvent::Order(OrderEventAny::Filled(f)) => {
                assert_eq!(f.client_order_id, ClientOrderId::from("CID-PEND-FILL-1"));
                assert_eq!(f.venue_order_id, VenueOrderId::from("VEN-PEND-FILL-1"));
                assert_eq!(f.last_qty, Quantity::from("50"));
                assert_eq!(f.last_px, Price::from("189.80"));
            }
            other => panic!("expected OrderFilled, got {other:?}"),
        }
        match ev2 {
            ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => {
                assert_eq!(r.client_order_id, ClientOrderId::from("CID-PEND-FILL-1"));
                assert_eq!(r.venue_order_id, Some(VenueOrderId::from("VEN-PEND-FILL-1")));
                assert!(
                    r.reason.as_str().contains("already filled"),
                    "unexpected cancel reject reason: {}",
                    r.reason
                );
            }
            other => panic!("expected OrderCancelRejected, got {other:?}"),
        }
        assert!(
            rx.try_recv().is_err(),
            "Must never emit OrderCanceled after order filled during pending_cancel"
        );

        server.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_cancel_order_204_pending_cancel_then_canceled_and_422_reject_reconciliation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let server = tokio::spawn(async move {
            // Case A: DELETE -> 204, first GET -> pending_cancel, second GET -> canceled (with partial fill)
            let (mut s1, _) = listener.accept().await.unwrap();
            let (m1, p1) = read_test_http_request(&mut s1).await;
            assert_eq!((m1.as_str(), p1.as_str()), ("DELETE", "/v2/orders/VEN-PEND-CANC-1"));
            write_test_http_response(&mut s1, "204 No Content", "").await;

            let (mut s2, _) = listener.accept().await.unwrap();
            let (m2, p2) = read_test_http_request(&mut s2).await;
            assert_eq!(
                (m2.as_str(), p2.as_str()),
                ("GET", "/v2/orders/VEN-PEND-CANC-1?nested=true")
            );
            write_test_http_response(
                &mut s2,
                "200 OK",
                r#"{"id":"VEN-PEND-CANC-1","client_order_id":"CID-PEND-CANC-1","created_at":"2026-03-31T14:40:00Z","symbol":"AAPL","qty":"50","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"pending_cancel"}"#,
            )
            .await;

            let (mut s3, _) = listener.accept().await.unwrap();
            let (m3, p3) = read_test_http_request(&mut s3).await;
            assert_eq!(
                (m3.as_str(), p3.as_str()),
                ("GET", "/v2/orders/VEN-PEND-CANC-1?nested=true")
            );
            write_test_http_response(
                &mut s3,
                "200 OK",
                r#"{"id":"VEN-PEND-CANC-1","client_order_id":"CID-PEND-CANC-1","created_at":"2026-03-31T14:40:00Z","canceled_at":"2026-03-31T14:40:01Z","symbol":"AAPL","qty":"50","filled_qty":"20","filled_avg_price":"190.00","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"canceled"}"#,
            )
            .await;

            // Case B: DELETE -> 422 DeterministicReject, followed by GET -> filled
            let (mut s4, _) = listener.accept().await.unwrap();
            let (m4, p4) = read_test_http_request(&mut s4).await;
            assert_eq!((m4.as_str(), p4.as_str()), ("DELETE", "/v2/orders/VEN-422-FILL-1"));
            write_test_http_response(
                &mut s4,
                "422 Unprocessable Entity",
                r#"{"code":42210000,"message":"order is already in filled state"}"#,
            )
            .await;

            let (mut s5, _) = listener.accept().await.unwrap();
            let (m5, p5) = read_test_http_request(&mut s5).await;
            assert_eq!(
                (m5.as_str(), p5.as_str()),
                ("GET", "/v2/orders/VEN-422-FILL-1?nested=true")
            );
            write_test_http_response(
                &mut s5,
                "200 OK",
                r#"{"id":"VEN-422-FILL-1","client_order_id":"CID-422-FILL-1","created_at":"2026-03-31T14:41:00Z","filled_at":"2026-03-31T14:41:01Z","symbol":"MSFT","qty":"30","filled_qty":"30","filled_avg_price":"410.25","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"410.50","status":"filled"}"#,
            )
            .await;
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client(&base_url, cache.clone());
        let order_a = build_test_stop_order("CID-PEND-CANC-1", "AAPL", "50", "190.00");
        let order_b = build_test_stop_order("CID-422-FILL-1", "MSFT", "30", "410.50");
        {
            let mut c = cache.borrow_mut();
            c.add_order(order_a, None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
            c.add_order(order_b, None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
        }
        client.record_venue_order_id(
            ClientOrderId::from("CID-PEND-CANC-1"),
            VenueOrderId::from("VEN-PEND-CANC-1"),
        );
        client.record_venue_order_id(
            ClientOrderId::from("CID-422-FILL-1"),
            VenueOrderId::from("VEN-422-FILL-1"),
        );

        // Execute Case A
        client
            .cancel_order(CancelOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from(ALPACA_VENUE)),
                StrategyId::from("STRAT-001"),
                InstrumentId::from("AAPL.ALPACA"),
                ClientOrderId::from("CID-PEND-CANC-1"),
                Some(VenueOrderId::from("VEN-PEND-CANC-1")),
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                None,
                None,
            ))
            .unwrap();

        let a_ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected partial OrderFilled before cancel")
            .unwrap();
        let a_ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderCanceled after pending_cancel resolved")
            .unwrap();
        match a_ev1 {
            ExecutionEvent::Order(OrderEventAny::Filled(f)) => {
                assert_eq!(f.client_order_id, ClientOrderId::from("CID-PEND-CANC-1"));
                assert_eq!(f.last_qty, Quantity::from("20"));
                assert_eq!(f.last_px, Price::from("190.00"));
            }
            other => panic!("expected partial OrderFilled, got {other:?}"),
        }
        match a_ev2 {
            ExecutionEvent::Order(OrderEventAny::Canceled(c)) => {
                assert_eq!(c.client_order_id, ClientOrderId::from("CID-PEND-CANC-1"));
                assert_eq!(c.venue_order_id, Some(VenueOrderId::from("VEN-PEND-CANC-1")));
            }
            other => panic!("expected OrderCanceled, got {other:?}"),
        }

        // Execute Case B
        client
            .cancel_order(CancelOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from(ALPACA_VENUE)),
                StrategyId::from("STRAT-001"),
                InstrumentId::from("MSFT.ALPACA"),
                ClientOrderId::from("CID-422-FILL-1"),
                Some(VenueOrderId::from("VEN-422-FILL-1")),
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                None,
                None,
            ))
            .unwrap();

        let b_ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderFilled on 422 cancel reconciliation")
            .unwrap();
        let b_ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderCancelRejected on 422 cancel reconciliation")
            .unwrap();
        match b_ev1 {
            ExecutionEvent::Order(OrderEventAny::Filled(f)) => {
                assert_eq!(f.client_order_id, ClientOrderId::from("CID-422-FILL-1"));
                assert_eq!(f.last_qty, Quantity::from("30"));
                assert_eq!(f.last_px, Price::from("410.25"));
            }
            other => panic!("expected OrderFilled, got {other:?}"),
        }
        match b_ev2 {
            ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => {
                assert_eq!(r.client_order_id, ClientOrderId::from("CID-422-FILL-1"));
                assert_eq!(r.venue_order_id, Some(VenueOrderId::from("VEN-422-FILL-1")));
            }
            other => panic!("expected OrderCancelRejected, got {other:?}"),
        }

        server.await.unwrap();
    }

    fn decode_test_ws_trade_update(raw_json: &str) -> AlpacaExecutionUpdate {
        let classified = classify_alpaca_ws_frame(raw_json.as_bytes())
            .expect("valid Alpaca WS trade_updates JSON frame");
        match classified {
            AlpacaWsFrameClassification::TradeUpdate(payload) => parse_trade_update_payload(
                &payload,
                AccountId::from("ALPACA-001"),
                ALPACA_VENUE,
                DEFAULT_EQUITY_PRICE_PRECISION,
                DEFAULT_EQUITY_SIZE_PRECISION,
                UnixNanos::from(1_700_000_000_000_000_000u64),
            )
            .expect("valid AlpacaExecutionUpdate"),
            other => panic!("expected TradeUpdate frame, got {other:?}"),
        }
    }

    fn build_test_market_order(
        cid: &str,
        symbol: &str,
        side: OrderSide,
        qty: &str,
        reduce_only: bool,
    ) -> OrderAny {
        OrderAny::Market(
            MarketOrder::new_checked(
                TraderId::from("TRADER-001"),
                StrategyId::from("STRAT-001"),
                InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
                ClientOrderId::from(cid),
                side,
                Quantity::from(qty),
                TimeInForce::Day,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                reduce_only,
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            )
            .expect("valid MarketOrder"),
        )
    }

    fn build_test_limit_order(
        cid: &str,
        symbol: &str,
        side: OrderSide,
        qty: &str,
        price: &str,
        reduce_only: bool,
    ) -> OrderAny {
        OrderAny::Limit(
            LimitOrder::new_checked(
                TraderId::from("TRADER-001"),
                StrategyId::from("STRAT-001"),
                InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
                ClientOrderId::from(cid),
                side,
                Quantity::from(qty),
                Price::from(price),
                TimeInForce::Day,
                None,
                false,
                reduce_only,
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
            )
            .expect("valid LimitOrder"),
        )
    }

    fn build_test_equity_instrument(symbol: &str) -> InstrumentAny {
        InstrumentAny::Equity(
            Equity::builder()
                .instrument_id(InstrumentId::from(format!("{symbol}.ALPACA").as_str()))
                .raw_symbol(Symbol::from(symbol))
                .currency(Currency::USD())
                .price_precision(2)
                .price_increment(Price::from("0.01"))
                .lot_size(Quantity::from("1"))
                .min_quantity(Quantity::from("1"))
                .ts_event(UnixNanos::from(1_700_000_000_000_000_000u64))
                .ts_init(UnixNanos::from(1_700_000_000_000_000_000u64))
                .build()
                .expect("valid Equity instrument"),
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn build_test_fill_event(
        symbol: &str,
        cid: &str,
        vid: &str,
        trade_id: &str,
        pos_id: &str,
        side: OrderSide,
        qty: &str,
        px: &str,
    ) -> OrderFilled {
        OrderFilled::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
            ClientOrderId::from(cid),
            VenueOrderId::from(vid),
            AccountId::from("ALPACA-001"),
            TradeId::from(trade_id),
            side,
            OrderType::Market,
            Quantity::from(qty),
            Price::from(px),
            Currency::USD(),
            LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            false,
            Some(PositionId::new(pos_id)),
            Some(Money::from("0.00 USD")),
            None,
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_modify_order_patch_then_ws_replaced_does_not_rollback_and_marks_old_vid_canceled() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await.unwrap();
            let (m1, p1) = read_test_http_request(&mut s1).await;
            assert_eq!(
                (m1.as_str(), p1.as_str()),
                ("PATCH", "/v2/orders/VEN-PATCH-OLD-1")
            );
            write_test_http_response(
                &mut s1,
                "200 OK",
                r#"{"id":"VEN-PATCH-NEW-1","replaces":"VEN-PATCH-OLD-1","client_order_id":"alpaca-auto-cid-1","created_at":"2026-03-31T15:00:00Z","submitted_at":"2026-03-31T15:00:00Z","symbol":"AAPL","qty":"50","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"195.00","status":"replaced"}"#,
            )
            .await;
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client(&base_url, cache.clone());
        let stop_order = build_test_stop_order("CID-PATCH-1", "AAPL", "50", "190.00");
        cache
            .borrow_mut()
            .add_order(stop_order, None, Some(ClientId::from(ALPACA_VENUE)), false)
            .unwrap();
        client.record_venue_order_id(
            ClientOrderId::from("CID-PATCH-1"),
            VenueOrderId::from("VEN-PATCH-OLD-1"),
        );

        let mod_cmd = ModifyOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-PATCH-1"),
            Some(VenueOrderId::from("VEN-PATCH-OLD-1")),
            Some(Quantity::from("50")),
            None,
            Some(Price::from("195.00")),
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        );
        client.modify_order(mod_cmd).unwrap();

        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderUpdated from HTTP PATCH")
            .unwrap();
        match ev {
            ExecutionEvent::Order(OrderEventAny::Updated(u)) => {
                assert_eq!(u.client_order_id, ClientOrderId::from("CID-PATCH-1"));
                assert_eq!(u.venue_order_id, Some(VenueOrderId::from("VEN-PATCH-NEW-1")));
                assert_eq!(u.quantity, Quantity::from("50"));
                assert_eq!(u.trigger_price, Some(Price::from("195.00")));
            }
            other => panic!("expected OrderUpdated, got {other:?}"),
        }

        // Now Alpaca's `trade_updates` WebSocket sends `"event": "replaced"` carrying the OLD order
        // (`id = VEN-PATCH-OLD-1`, `replaced_by = VEN-PATCH-NEW-1`, old `stop_price = 190.00`).
        let ws_replaced_frame = r#"{
            "stream": "trade_updates",
            "data": {
                "event": "replaced",
                "timestamp": "2026-03-31T15:00:00.050Z",
                "order": {
                    "id": "VEN-PATCH-OLD-1",
                    "replaced_by": "VEN-PATCH-NEW-1",
                    "client_order_id": "CID-PATCH-1",
                    "created_at": "2026-03-31T14:55:00Z",
                    "updated_at": "2026-03-31T15:00:00.050Z",
                    "symbol": "AAPL",
                    "qty": "50",
                    "filled_qty": "0",
                    "type": "stop",
                    "side": "sell",
                    "time_in_force": "gtc",
                    "stop_price": "190.00",
                    "status": "replaced"
                }
            }
        }"#;
        client.ingest_execution_update(decode_test_ws_trade_update(ws_replaced_frame));

        assert!(
            rx.try_recv().is_err(),
            "Subsequent WS Replaced frame carrying old stop_price must NOT emit a rollback OrderUpdated"
        );
        assert!(
            client
                .tracking
                .has_terminal_order_event(VenueOrderId::from("VEN-PATCH-OLD-1")),
            "Old replaced venue_order_id must be marked Canceled in terminal_events"
        );

        server.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_ws_replaced_before_modify_order_patch_uses_pending_modifies_and_deduplicates_http_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let (patch_arrived_tx, patch_arrived_rx) = tokio::sync::oneshot::channel::<()>();
        let (patch_release_tx, patch_release_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await.unwrap();
            let (m1, p1) = read_test_http_request(&mut s1).await;
            assert_eq!(
                (m1.as_str(), p1.as_str()),
                ("PATCH", "/v2/orders/VEN-RACE-OLD-1")
            );
            let _ = patch_arrived_tx.send(());
            let _ = patch_release_rx.await;
            write_test_http_response(
                &mut s1,
                "200 OK",
                r#"{"id":"VEN-RACE-NEW-1","replaces":"VEN-RACE-OLD-1","client_order_id":"alpaca-auto-cid-race","created_at":"2026-03-31T15:01:00Z","submitted_at":"2026-03-31T15:01:00Z","symbol":"AAPL","qty":"40","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"196.50","status":"replaced"}"#,
            )
            .await;
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client(&base_url, cache.clone());
        let stop_order = build_test_stop_order("CID-RACE-1", "AAPL", "50", "190.00");
        cache
            .borrow_mut()
            .add_order(stop_order, None, Some(ClientId::from(ALPACA_VENUE)), false)
            .unwrap();
        client.record_venue_order_id(
            ClientOrderId::from("CID-RACE-1"),
            VenueOrderId::from("VEN-RACE-OLD-1"),
        );

        let mod_cmd = ModifyOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-RACE-1"),
            Some(VenueOrderId::from("VEN-RACE-OLD-1")),
            Some(Quantity::from("40")),
            None,
            Some(Price::from("196.50")),
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
            None,
        );
        client.modify_order(mod_cmd).unwrap();

        tokio::time::timeout(Duration::from_secs(2), patch_arrived_rx)
            .await
            .expect("timed out waiting for PATCH request")
            .unwrap();

        // WS `Replaced` arrives BEFORE HTTP `PATCH` returns; `payload.order` carries the OLD
        // `qty: "50"` and `stop_price: "190.00"`, so `pending_modifies` must supply `40` and `196.50`.
        let ws_replaced_frame = r#"{
            "stream": "trade_updates",
            "data": {
                "event": "replaced",
                "timestamp": "2026-03-31T15:01:00.010Z",
                "order": {
                    "id": "VEN-RACE-OLD-1",
                    "replaced_by": "VEN-RACE-NEW-1",
                    "client_order_id": "CID-RACE-1",
                    "created_at": "2026-03-31T14:55:00Z",
                    "updated_at": "2026-03-31T15:01:00.010Z",
                    "symbol": "AAPL",
                    "qty": "50",
                    "filled_qty": "0",
                    "type": "stop",
                    "side": "sell",
                    "time_in_force": "gtc",
                    "stop_price": "190.00",
                    "status": "replaced"
                }
            }
        }"#;
        client.ingest_execution_update(decode_test_ws_trade_update(ws_replaced_frame));

        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderUpdated from WS Replaced + pending_modifies")
            .unwrap();
        match ev {
            ExecutionEvent::Order(OrderEventAny::Updated(u)) => {
                assert_eq!(u.client_order_id, ClientOrderId::from("CID-RACE-1"));
                assert_eq!(u.venue_order_id, Some(VenueOrderId::from("VEN-RACE-NEW-1")));
                assert_eq!(u.quantity, Quantity::from("40"));
                assert_eq!(u.trigger_price, Some(Price::from("196.50")));
            }
            other => panic!("expected OrderUpdated with pending_modifies params, got {other:?}"),
        }
        assert!(
            client
                .tracking
                .has_terminal_order_event(VenueOrderId::from("VEN-RACE-OLD-1"))
        );

        // Now allow HTTP PATCH to complete; `claim_order_updated` must deduplicate it.
        let _ = patch_release_tx.send(());
        server.await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            rx.try_recv().is_err(),
            "HTTP PATCH completion after WS Replaced must be deduplicated via claim_order_updated"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_external_ws_replaced_then_ws_new_with_replaces_emits_updated_parameters() {
        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client("http://127.0.0.1:9", cache.clone());
        let stop_order = build_test_stop_order("CID-EXT-1", "AAPL", "50", "190.00");
        cache
            .borrow_mut()
            .add_order(stop_order, None, Some(ClientId::from(ALPACA_VENUE)), false)
            .unwrap();
        client.record_venue_order_id(
            ClientOrderId::from("CID-EXT-1"),
            VenueOrderId::from("VEN-EXT-OLD-1"),
        );

        // 1. External replace (no local `pending_modifies`): WS `Replaced` arrives first with old params
        let ws_replaced_frame = r#"{
            "stream": "trade_updates",
            "data": {
                "event": "replaced",
                "timestamp": "2026-03-31T15:02:00.010Z",
                "order": {
                    "id": "VEN-EXT-OLD-1",
                    "replaced_by": "VEN-EXT-NEW-1",
                    "client_order_id": "CID-EXT-1",
                    "created_at": "2026-03-31T14:55:00Z",
                    "updated_at": "2026-03-31T15:02:00.010Z",
                    "symbol": "AAPL",
                    "qty": "50",
                    "filled_qty": "0",
                    "type": "stop",
                    "side": "sell",
                    "time_in_force": "gtc",
                    "stop_price": "190.00",
                    "status": "replaced"
                }
            }
        }"#;
        client.ingest_execution_update(decode_test_ws_trade_update(ws_replaced_frame));

        let ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected initial OrderUpdated from external WS Replaced")
            .unwrap();
        match ev1 {
            ExecutionEvent::Order(OrderEventAny::Updated(u)) => {
                assert_eq!(u.client_order_id, ClientOrderId::from("CID-EXT-1"));
                assert_eq!(u.venue_order_id, Some(VenueOrderId::from("VEN-EXT-NEW-1")));
                assert_eq!(u.quantity, Quantity::from("50"));
                assert_eq!(u.trigger_price, Some(Price::from("190.00")));
            }
            other => panic!("expected OrderUpdated, got {other:?}"),
        }

        // 2. Subsequent WS `New` frame arrives with `replaces: "VEN-EXT-OLD-1"` and updated parameters
        let ws_new_frame = r#"{
            "stream": "trade_updates",
            "data": {
                "event": "new",
                "timestamp": "2026-03-31T15:02:00.020Z",
                "order": {
                    "id": "VEN-EXT-NEW-1",
                    "replaces": "VEN-EXT-OLD-1",
                    "client_order_id": "alpaca-ext-cid-2",
                    "created_at": "2026-03-31T15:02:00Z",
                    "updated_at": "2026-03-31T15:02:00.020Z",
                    "symbol": "AAPL",
                    "qty": "60",
                    "filled_qty": "0",
                    "type": "stop",
                    "side": "sell",
                    "time_in_force": "gtc",
                    "stop_price": "194.25",
                    "status": "new"
                }
            }
        }"#;
        client.ingest_execution_update(decode_test_ws_trade_update(ws_new_frame));

        let ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected second OrderUpdated with updated external parameters")
            .unwrap();
        match ev2 {
            ExecutionEvent::Order(OrderEventAny::Updated(u)) => {
                assert_eq!(u.client_order_id, ClientOrderId::from("CID-EXT-1"));
                assert_eq!(u.venue_order_id, Some(VenueOrderId::from("VEN-EXT-NEW-1")));
                assert_eq!(u.quantity, Quantity::from("60"));
                assert_eq!(u.trigger_price, Some(Price::from("194.25")));
            }
            other => panic!("expected OrderUpdated with updated parameters, got {other:?}"),
        }
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_ws_observer_reconnect_and_reconcile_open_orders_emits_missed_fill_cancel_and_replace() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let server = tokio::spawn(async move {
            // 5 HTTP GET requests in total (4 during reconnect reconciliation + 1 during follow-up `reconcile_open_orders()`):
            for _ in 0..5 {
                let (mut s, _) = listener.accept().await.unwrap();
                let (m, p) = read_test_http_request(&mut s).await;
                assert_eq!(m, "GET");
                match p.as_str() {
                    "/v2/orders/VEN-REC-FILL-1?nested=true" => {
                        write_test_http_response(
                            &mut s,
                            "200 OK",
                            r#"{"id":"VEN-REC-FILL-1","client_order_id":"CID-REC-FILL-1","created_at":"2026-03-31T15:05:00Z","filled_at":"2026-03-31T15:05:02Z","symbol":"AAPL","qty":"50","filled_qty":"50","filled_avg_price":"189.90","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"filled"}"#,
                        )
                        .await;
                    }
                    "/v2/orders/VEN-REC-CANC-1?nested=true" => {
                        write_test_http_response(
                            &mut s,
                            "200 OK",
                            r#"{"id":"VEN-REC-CANC-1","client_order_id":"CID-REC-CANC-1","created_at":"2026-03-31T15:05:00Z","canceled_at":"2026-03-31T15:05:03Z","symbol":"MSFT","qty":"30","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"410.00","status":"canceled"}"#,
                        )
                        .await;
                    }
                    "/v2/orders/VEN-REC-REPL-OLD?nested=true" => {
                        write_test_http_response(
                            &mut s,
                            "200 OK",
                            r#"{"id":"VEN-REC-REPL-OLD","replaced_by":"VEN-REC-REPL-NEW","client_order_id":"CID-REC-REPL-1","created_at":"2026-03-31T15:05:00Z","symbol":"NVDA","qty":"25","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"120.00","status":"replaced"}"#,
                        )
                        .await;
                    }
                    "/v2/orders/VEN-REC-REPL-NEW?nested=true" => {
                        write_test_http_response(
                            &mut s,
                            "200 OK",
                            r#"{"id":"VEN-REC-REPL-NEW","replaces":"VEN-REC-REPL-OLD","client_order_id":"alpaca-repl-cid","created_at":"2026-03-31T15:05:04Z","submitted_at":"2026-03-31T15:05:04Z","symbol":"NVDA","qty":"25","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"125.50","status":"accepted"}"#,
                        )
                        .await;
                    }
                    other => panic!("unexpected GET path during reconciliation: {other}"),
                }
            }
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client(&base_url, cache.clone());

        let o_fill = build_test_stop_order("CID-REC-FILL-1", "AAPL", "50", "190.00");
        let o_canc = build_test_stop_order("CID-REC-CANC-1", "MSFT", "30", "410.00");
        let o_repl = build_test_stop_order("CID-REC-REPL-1", "NVDA", "25", "120.00");

        client.tracking.track_order(&o_fill);
        client.tracking.track_order(&o_canc);
        client.tracking.track_order(&o_repl);

        client.record_venue_order_id(
            ClientOrderId::from("CID-REC-FILL-1"),
            VenueOrderId::from("VEN-REC-FILL-1"),
        );
        client.record_venue_order_id(
            ClientOrderId::from("CID-REC-CANC-1"),
            VenueOrderId::from("VEN-REC-CANC-1"),
        );
        client.record_venue_order_id(
            ClientOrderId::from("CID-REC-REPL-1"),
            VenueOrderId::from("VEN-REC-REPL-OLD"),
        );

        // Pre-mark `New` accepted so reconciliation only emits the missed delta transitions
        {
            let mut term = client.tracking.terminal_events.lock();
            term.add((VenueOrderId::from("VEN-REC-FILL-1"), AlpacaTradeEventKind::New));
            term.add((VenueOrderId::from("VEN-REC-CANC-1"), AlpacaTradeEventKind::New));
            term.add((VenueOrderId::from("VEN-REC-REPL-OLD"), AlpacaTradeEventKind::New));
        }

        let observer = AlpacaExecutionWsObserver {
            http_client: Arc::clone(&client.http_client),
            emitter: client.emitter.clone(),
            tracking: client.tracking.clone(),
            clock: client.clock,
            reconnecting: AtomicBool::new(false),
            ws_fault_callback: None,
        };

        // Initial `on_ws_listening` without prior `on_ws_reconnecting` must not trigger reconciliation
        observer.on_ws_listening(&["trade_updates".to_string()]);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(rx.try_recv().is_err());

        // Simulate WebSocket disconnect -> reconnect -> listening
        observer.on_ws_reconnecting(1);
        observer.on_ws_listening(&["trade_updates".to_string()]);

        // Expect:
        // 1. OrderFilled for CID-REC-FILL-1
        // 2. OrderCanceled for CID-REC-CANC-1
        // 3. OrderUpdated for CID-REC-REPL-1 (VEN-REC-REPL-NEW @ 125.50)
        // (No spurious duplicate OrderAccepted after OrderUpdated)
        let mut events = Vec::new();
        for _ in 0..3 {
            let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("expected reconciliation event after WS reconnect")
                .unwrap();
            events.push(ev);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err());

        assert!(events.iter().any(|ev| matches!(
            ev,
            ExecutionEvent::Order(OrderEventAny::Filled(f))
                if f.client_order_id == ClientOrderId::from("CID-REC-FILL-1")
                    && f.venue_order_id == VenueOrderId::from("VEN-REC-FILL-1")
                    && f.last_qty == Quantity::from("50")
                    && f.last_px == Price::from("189.90")
        )));
        assert!(events.iter().any(|ev| matches!(
            ev,
            ExecutionEvent::Order(OrderEventAny::Canceled(c))
                if c.client_order_id == ClientOrderId::from("CID-REC-CANC-1")
                    && c.venue_order_id == Some(VenueOrderId::from("VEN-REC-CANC-1"))
        )));
        assert!(events.iter().any(|ev| matches!(
            ev,
            ExecutionEvent::Order(OrderEventAny::Updated(u))
                if u.client_order_id == ClientOrderId::from("CID-REC-REPL-1")
                    && u.venue_order_id == Some(VenueOrderId::from("VEN-REC-REPL-NEW"))
                    && u.quantity == Quantity::from("25")
                    && u.trigger_price == Some(Price::from("125.50"))
        )));

        // Direct call to `reconcile_open_orders()` must skip terminal orders and deduplicate already-updated VEN-REC-REPL-NEW
        client.reconcile_open_orders().await;
        assert!(rx.try_recv().is_err());

        server.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_submit_order_naked_reduce_only_exit_guard_denies_closed_or_mismatched_and_allows_valid() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let server = tokio::spawn(async move {
            // Only 2 orders should reach the HTTP server:
            // 1. Standalone reduce_only order on NVDA (no position history in cache)
            let (mut s1, _) = listener.accept().await.unwrap();
            let (m1, p1) = read_test_http_request(&mut s1).await;
            assert_eq!((m1.as_str(), p1.as_str()), ("POST", "/v2/orders"));
            write_test_http_response(
                &mut s1,
                "200 OK",
                r#"{"id":"VEN-RO-NVDA-1","client_order_id":"CID-RO-NVDA-1","created_at":"2026-03-31T15:10:00Z","submitted_at":"2026-03-31T15:10:00Z","symbol":"NVDA","qty":"10","filled_qty":"0","type":"market","side":"sell","time_in_force":"day","status":"accepted"}"#,
            )
            .await;

            // 2. Valid reduce_only Sell 50 on MSFT (against open Long 50 position)
            let (mut s2, _) = listener.accept().await.unwrap();
            let (m2, p2) = read_test_http_request(&mut s2).await;
            assert_eq!((m2.as_str(), p2.as_str()), ("POST", "/v2/orders"));
            write_test_http_response(
                &mut s2,
                "200 OK",
                r#"{"id":"VEN-RO-MSFT-OK","client_order_id":"CID-RO-MSFT-OK","created_at":"2026-03-31T15:10:01Z","submitted_at":"2026-03-31T15:10:01Z","symbol":"MSFT","qty":"50","filled_qty":"0","type":"market","side":"sell","time_in_force":"day","status":"accepted"}"#,
            )
            .await;
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client(&base_url, cache.clone());

        // Seed cache with:
        // - Closed position for AAPL.ALPACA (Long 50 opened then closed by stop fill)
        // - Open Long position of 50 shares for MSFT.ALPACA
        // - Zero position history for NVDA.ALPACA
        {
            let mut c = cache.borrow_mut();
            let aapl_inst = build_test_equity_instrument("AAPL");
            let msft_inst = build_test_equity_instrument("MSFT");
            c.add_instrument(aapl_inst.clone()).unwrap();
            c.add_instrument(msft_inst.clone()).unwrap();

            let aapl_open_fill = build_test_fill_event(
                "AAPL",
                "CID-AAPL-ENTRY",
                "VEN-AAPL-ENTRY",
                "TRD-AAPL-1",
                "P-AAPL-1",
                OrderSide::Buy,
                "50",
                "195.00",
            );
            let mut aapl_pos = Position::new(&aapl_inst, aapl_open_fill);
            c.add_position_without_order(&aapl_pos, OmsType::Netting)
                .unwrap();
            let aapl_close_fill = build_test_fill_event(
                "AAPL",
                "CID-AAPL-STOP",
                "VEN-AAPL-STOP",
                "TRD-AAPL-2",
                "P-AAPL-1",
                OrderSide::Sell,
                "50",
                "190.00",
            );
            aapl_pos.apply(&aapl_close_fill);
            c.update_position(&aapl_pos).unwrap();

            let msft_open_fill = build_test_fill_event(
                "MSFT",
                "CID-MSFT-ENTRY",
                "VEN-MSFT-ENTRY",
                "TRD-MSFT-1",
                "P-MSFT-1",
                OrderSide::Buy,
                "50",
                "415.00",
            );
            let msft_pos = Position::new(&msft_inst, msft_open_fill);
            c.add_position_without_order(&msft_pos, OmsType::Netting)
                .unwrap();
        }

        let make_submit = |order: &OrderAny| -> SubmitOrder {
            SubmitOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from(ALPACA_VENUE)),
                StrategyId::from("STRAT-001"),
                order.instrument_id(),
                order.client_order_id(),
                order.init_event().clone(),
                None,
                None,
                None,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                None,
            )
        };

        // 1. Standalone reduce_only order when cache has NO position history at all -> ALLOWED
        let nvda_order = build_test_market_order("CID-RO-NVDA-1", "NVDA", OrderSide::Sell, "10", true);
        cache
            .borrow_mut()
            .add_order(
                nvda_order.clone(),
                None,
                Some(ClientId::from(ALPACA_VENUE)),
                false,
            )
            .unwrap();
        client.submit_order(make_submit(&nvda_order)).unwrap();
        let nvda_ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let nvda_ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            nvda_ev1,
            ExecutionEvent::Order(OrderEventAny::Submitted(s))
                if s.client_order_id == ClientOrderId::from("CID-RO-NVDA-1")
        ));
        assert!(matches!(
            nvda_ev2,
            ExecutionEvent::Order(OrderEventAny::Accepted(a))
                if a.client_order_id == ClientOrderId::from("CID-RO-NVDA-1")
        ));

        // 2. Reduce_only order on AAPL where position was ALREADY CLOSED -> DENIED (REDUCE_ONLY_POSITION_CLOSED)
        let aapl_exit = build_test_market_order("CID-RO-AAPL-CLOSED", "AAPL", OrderSide::Sell, "50", true);
        cache
            .borrow_mut()
            .add_order(
                aapl_exit.clone(),
                None,
                Some(ClientId::from(ALPACA_VENUE)),
                false,
            )
            .unwrap();
        client.submit_order(make_submit(&aapl_exit)).unwrap();
        let aapl_ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        match aapl_ev {
            ExecutionEvent::Order(OrderEventAny::Denied(d)) => {
                assert_eq!(d.client_order_id, ClientOrderId::from("CID-RO-AAPL-CLOSED"));
                assert!(
                    d.reason.as_str().contains("REDUCE_ONLY_POSITION_CLOSED"),
                    "expected REDUCE_ONLY_POSITION_CLOSED, got {}",
                    d.reason
                );
            }
            other => panic!("expected OrderDenied for closed position, got {other:?}"),
        }

        // 3a. Reduce_only Limit Sell 60 on MSFT (exceeds open Long 50) -> DENIED (REDUCE_ONLY_POSITION_MISMATCH)
        let msft_exceed =
            build_test_limit_order("CID-RO-MSFT-EXCEED", "MSFT", OrderSide::Sell, "60", "420.00", true);
        cache
            .borrow_mut()
            .add_order(
                msft_exceed.clone(),
                None,
                Some(ClientId::from(ALPACA_VENUE)),
                false,
            )
            .unwrap();
        client.submit_order(make_submit(&msft_exceed)).unwrap();
        let msft_ex_ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        match msft_ex_ev {
            ExecutionEvent::Order(OrderEventAny::Denied(d)) => {
                assert_eq!(d.client_order_id, ClientOrderId::from("CID-RO-MSFT-EXCEED"));
                assert!(
                    d.reason.as_str().contains("REDUCE_ONLY_POSITION_MISMATCH"),
                    "expected REDUCE_ONLY_POSITION_MISMATCH, got {}",
                    d.reason
                );
            }
            other => panic!("expected OrderDenied for excess qty, got {other:?}"),
        }

        // 3b. Reduce_only Market Buy 10 on MSFT (opposes open Long 50) -> DENIED (REDUCE_ONLY_POSITION_MISMATCH)
        let msft_oppose =
            build_test_market_order("CID-RO-MSFT-OPPOSE", "MSFT", OrderSide::Buy, "10", true);
        cache
            .borrow_mut()
            .add_order(
                msft_oppose.clone(),
                None,
                Some(ClientId::from(ALPACA_VENUE)),
                false,
            )
            .unwrap();
        client.submit_order(make_submit(&msft_oppose)).unwrap();
        let msft_op_ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        match msft_op_ev {
            ExecutionEvent::Order(OrderEventAny::Denied(d)) => {
                assert_eq!(d.client_order_id, ClientOrderId::from("CID-RO-MSFT-OPPOSE"));
                assert!(
                    d.reason.as_str().contains("REDUCE_ONLY_POSITION_MISMATCH"),
                    "expected REDUCE_ONLY_POSITION_MISMATCH, got {}",
                    d.reason
                );
            }
            other => panic!("expected OrderDenied for opposing side, got {other:?}"),
        }

        // 3c. Valid reduce_only Market Sell 50 on MSFT -> ALLOWED
        let msft_valid =
            build_test_market_order("CID-RO-MSFT-OK", "MSFT", OrderSide::Sell, "50", true);
        cache
            .borrow_mut()
            .add_order(
                msft_valid.clone(),
                None,
                Some(ClientId::from(ALPACA_VENUE)),
                false,
            )
            .unwrap();
        client.submit_order(make_submit(&msft_valid)).unwrap();
        let msft_ok_ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let msft_ok_ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            msft_ok_ev1,
            ExecutionEvent::Order(OrderEventAny::Submitted(s))
                if s.client_order_id == ClientOrderId::from("CID-RO-MSFT-OK")
        ));
        assert!(matches!(
            msft_ok_ev2,
            ExecutionEvent::Order(OrderEventAny::Accepted(a))
                if a.client_order_id == ClientOrderId::from("CID-RO-MSFT-OK")
        ));

        server.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_modify_order_and_cancel_order_transport_error_reconciliation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let server = tokio::spawn(async move {
            // Part A: `modify_order` (`PATCH /v2/orders/VEN-MOD-ERR-OLD`) fails on transport error
            // (`max_retries = 1` means initial attempt + 1 retry = 2 connections closed without response).
            for _ in 0..2 {
                let (mut s_patch, _) = listener.accept().await.unwrap();
                let (m, p) = read_test_http_request(&mut s_patch).await;
                assert_eq!(
                    (m.as_str(), p.as_str()),
                    ("PATCH", "/v2/orders/VEN-MOD-ERR-OLD")
                );
                drop(s_patch);
            }

            // Reconciliation GET /v2/orders/VEN-MOD-ERR-OLD -> status: "replaced", replaced_by: "VEN-MOD-ERR-NEW"
            let (mut s_get_old, _) = listener.accept().await.unwrap();
            let (m_old, p_old) = read_test_http_request(&mut s_get_old).await;
            assert_eq!(
                (m_old.as_str(), p_old.as_str()),
                ("GET", "/v2/orders/VEN-MOD-ERR-OLD?nested=true")
            );
            write_test_http_response(
                &mut s_get_old,
                "200 OK",
                r#"{"id":"VEN-MOD-ERR-OLD","replaced_by":"VEN-MOD-ERR-NEW","client_order_id":"CID-MOD-ERR-1","created_at":"2026-03-31T15:15:00Z","symbol":"AAPL","qty":"50","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"replaced"}"#,
            )
            .await;

            // Reconciliation GET /v2/orders/VEN-MOD-ERR-NEW?nested=true -> status: "accepted", stop_price: "194.00"
            let (mut s_get_new, _) = listener.accept().await.unwrap();
            let (m_new, p_new) = read_test_http_request(&mut s_get_new).await;
            assert_eq!(
                (m_new.as_str(), p_new.as_str()),
                ("GET", "/v2/orders/VEN-MOD-ERR-NEW?nested=true")
            );
            write_test_http_response(
                &mut s_get_new,
                "200 OK",
                r#"{"id":"VEN-MOD-ERR-NEW","replaces":"VEN-MOD-ERR-OLD","client_order_id":"alpaca-mod-err-new","created_at":"2026-03-31T15:15:01Z","submitted_at":"2026-03-31T15:15:01Z","symbol":"AAPL","qty":"50","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"194.00","status":"accepted"}"#,
            )
            .await;

            // Part B1: `cancel_order` (`DELETE /v2/orders/VEN-CANC-ERR-1`) fails on transport error
            // (2 attempts dropped), and `GET /v2/orders/VEN-CANC-ERR-1?nested=true` returns `status: "accepted"` (still open).
            for _ in 0..2 {
                let (mut s_del, _) = listener.accept().await.unwrap();
                let (m, p) = read_test_http_request(&mut s_del).await;
                assert_eq!(
                    (m.as_str(), p.as_str()),
                    ("DELETE", "/v2/orders/VEN-CANC-ERR-1")
                );
                drop(s_del);
            }
            let (mut s_get_canc1, _) = listener.accept().await.unwrap();
            let (m_c1, p_c1) = read_test_http_request(&mut s_get_canc1).await;
            assert_eq!(
                (m_c1.as_str(), p_c1.as_str()),
                ("GET", "/v2/orders/VEN-CANC-ERR-1?nested=true")
            );
            write_test_http_response(
                &mut s_get_canc1,
                "200 OK",
                r#"{"id":"VEN-CANC-ERR-1","client_order_id":"CID-CANC-ERR-1","created_at":"2026-03-31T15:16:00Z","symbol":"MSFT","qty":"30","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"410.00","status":"accepted"}"#,
            )
            .await;

            // Part B2: `cancel_order` (`DELETE /v2/orders/VEN-CANC-422-OPEN`) fails with 422 DeterministicReject
            // while order is still open (`status: "accepted"`).
            let (mut s_del_422, _) = listener.accept().await.unwrap();
            let (m_d422, p_d422) = read_test_http_request(&mut s_del_422).await;
            assert_eq!(
                (m_d422.as_str(), p_d422.as_str()),
                ("DELETE", "/v2/orders/VEN-CANC-422-OPEN")
            );
            write_test_http_response(
                &mut s_del_422,
                "422 Unprocessable Entity",
                r#"{"code":42210000,"message":"order cannot be canceled right now"}"#,
            )
            .await;

            let (mut s_get_422, _) = listener.accept().await.unwrap();
            let (m_g422, p_g422) = read_test_http_request(&mut s_get_422).await;
            assert_eq!(
                (m_g422.as_str(), p_g422.as_str()),
                ("GET", "/v2/orders/VEN-CANC-422-OPEN?nested=true")
            );
            write_test_http_response(
                &mut s_get_422,
                "200 OK",
                r#"{"id":"VEN-CANC-422-OPEN","client_order_id":"CID-CANC-422-OPEN","created_at":"2026-03-31T15:16:05Z","symbol":"NVDA","qty":"20","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"120.00","status":"accepted"}"#,
            )
            .await;
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client(&base_url, cache.clone());

        let mod_order = build_test_stop_order("CID-MOD-ERR-1", "AAPL", "50", "190.00");
        let canc_order_1 = build_test_stop_order("CID-CANC-ERR-1", "MSFT", "30", "410.00");
        let canc_order_2 = build_test_stop_order("CID-CANC-422-OPEN", "NVDA", "20", "120.00");
        {
            let mut c = cache.borrow_mut();
            c.add_order(mod_order, None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
            c.add_order(canc_order_1, None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
            c.add_order(canc_order_2, None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
        }
        client.record_venue_order_id(
            ClientOrderId::from("CID-MOD-ERR-1"),
            VenueOrderId::from("VEN-MOD-ERR-OLD"),
        );
        client.record_venue_order_id(
            ClientOrderId::from("CID-CANC-ERR-1"),
            VenueOrderId::from("VEN-CANC-ERR-1"),
        );
        client.record_venue_order_id(
            ClientOrderId::from("CID-CANC-422-OPEN"),
            VenueOrderId::from("VEN-CANC-422-OPEN"),
        );

        // Execute Part A: `modify_order` transport error where venue already replaced the order
        client
            .modify_order(ModifyOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from(ALPACA_VENUE)),
                StrategyId::from("STRAT-001"),
                InstrumentId::from("AAPL.ALPACA"),
                ClientOrderId::from("CID-MOD-ERR-1"),
                Some(VenueOrderId::from("VEN-MOD-ERR-OLD")),
                Some(Quantity::from("50")),
                None,
                Some(Price::from("194.00")),
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                None,
                None,
            ))
            .unwrap();

        let mod_ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderUpdated after modify_order transport error reconciliation")
            .unwrap();
        match mod_ev1 {
            ExecutionEvent::Order(OrderEventAny::Updated(u)) => {
                assert_eq!(u.client_order_id, ClientOrderId::from("CID-MOD-ERR-1"));
                assert_eq!(
                    u.venue_order_id,
                    Some(VenueOrderId::from("VEN-MOD-ERR-NEW"))
                );
                assert_eq!(u.quantity, Quantity::from("50"));
                assert_eq!(u.trigger_price, Some(Price::from("194.00")));
            }
            other => panic!("expected OrderUpdated, got {other:?}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            rx.try_recv().is_err(),
            "Must NOT emit OrderModifyRejected or redundant OrderAccepted when order was already replaced"
        );
        assert_eq!(
            client
                .tracking
                .current_venue_order_id(&ClientOrderId::from("CID-MOD-ERR-1")),
            Some(VenueOrderId::from("VEN-MOD-ERR-NEW"))
        );

        // Execute Part B1: `cancel_order` transport error where order is still open on venue
        client
            .cancel_order(CancelOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from(ALPACA_VENUE)),
                StrategyId::from("STRAT-001"),
                InstrumentId::from("MSFT.ALPACA"),
                ClientOrderId::from("CID-CANC-ERR-1"),
                Some(VenueOrderId::from("VEN-CANC-ERR-1")),
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                None,
                None,
            ))
            .unwrap();

        let canc_ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderCancelRejected on cancel_order transport error")
            .unwrap();
        match canc_ev1 {
            ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => {
                assert_eq!(r.client_order_id, ClientOrderId::from("CID-CANC-ERR-1"));
                assert_eq!(r.venue_order_id, Some(VenueOrderId::from("VEN-CANC-ERR-1")));
                assert!(
                    r.reason.as_str().contains("cancel_order transport error"),
                    "unexpected cancel reject reason: {}",
                    r.reason
                );
            }
            other => panic!("expected OrderCancelRejected, got {other:?}"),
        }

        // Execute Part B2: `cancel_order` 422 DeterministicReject where order is still open on venue
        client
            .cancel_order(CancelOrder::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from(ALPACA_VENUE)),
                StrategyId::from("STRAT-001"),
                InstrumentId::from("NVDA.ALPACA"),
                ClientOrderId::from("CID-CANC-422-OPEN"),
                Some(VenueOrderId::from("VEN-CANC-422-OPEN")),
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                None,
                None,
            ))
            .unwrap();

        let canc_ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderCancelRejected on 422 cancel error")
            .unwrap();
        match canc_ev2 {
            ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => {
                assert_eq!(r.client_order_id, ClientOrderId::from("CID-CANC-422-OPEN"));
                assert_eq!(
                    r.venue_order_id,
                    Some(VenueOrderId::from("VEN-CANC-422-OPEN"))
                );
                assert!(
                    r.reason.as_str().contains("cannot be canceled"),
                    "unexpected cancel reject reason: {}",
                    r.reason
                );
            }
            other => panic!("expected OrderCancelRejected, got {other:?}"),
        }

        server.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_round2_cancel_all_orders_emits_cancel_rejected_on_list_open_orders_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let list_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let list_calls_srv = list_calls.clone();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    accept_res = listener.accept() => {
                        let Ok((mut s, _)) = accept_res else { break; };
                        let (m, p) = read_test_http_request(&mut s).await;
                        assert_eq!(m, "GET");
                        assert!(p.starts_with("/v2/orders"), "unexpected path {p}");
                        list_calls_srv.fetch_add(1, Ordering::SeqCst);
                        write_test_http_response(
                            &mut s,
                            "502 Bad Gateway",
                            r#"{"message":"upstream alpaca outage"}"#,
                        )
                        .await;
                    }
                }
            }
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client(&base_url, cache.clone());

        let aapl_buy = OrderAny::Limit(
            LimitOrder::new_checked(
                TraderId::from("TRADER-001"),
                StrategyId::from("STRAT-BUY"),
                InstrumentId::from("AAPL.ALPACA"),
                ClientOrderId::from("CID-CA-ERR-BUY"),
                OrderSide::Buy,
                Quantity::from("15"),
                Price::from("210.00"),
                TimeInForce::Day,
                None,
                false,
                false,
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
            )
            .expect("valid buy LimitOrder"),
        );
        let aapl_sell = build_test_stop_order("CID-CA-ERR-SELL", "AAPL", "25", "195.00");
        let msft_buy = OrderAny::Limit(
            LimitOrder::new_checked(
                TraderId::from("TRADER-001"),
                StrategyId::from("STRAT-OTHER"),
                InstrumentId::from("MSFT.ALPACA"),
                ClientOrderId::from("CID-CA-ERR-MSFT"),
                OrderSide::Buy,
                Quantity::from("10"),
                Price::from("400.00"),
                TimeInForce::Day,
                None,
                false,
                false,
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
            )
            .expect("valid msft LimitOrder"),
        );
        {
            let mut c = cache.borrow_mut();
            c.add_order(aapl_buy, None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
            c.add_order(aapl_sell, None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
            c.add_order(msft_buy, None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
        }
        client.record_venue_order_id(
            ClientOrderId::from("CID-CA-ERR-BUY"),
            VenueOrderId::from("VEN-CA-ERR-BUY"),
        );
        client.record_venue_order_id(
            ClientOrderId::from("CID-CA-ERR-SELL"),
            VenueOrderId::from("VEN-CA-ERR-SELL"),
        );
        client.record_venue_order_id(
            ClientOrderId::from("CID-CA-ERR-MSFT"),
            VenueOrderId::from("VEN-CA-ERR-MSFT"),
        );

        // 1. CancelAllOrders filtered to AAPL Buy -> emits OrderCancelRejected ONLY for CID-CA-ERR-BUY
        client
            .cancel_all_orders(CancelAllOrders::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from(ALPACA_VENUE)),
                StrategyId::from("STRAT-BUY"),
                InstrumentId::from("AAPL.ALPACA"),
                Some(OrderSide::Buy),
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                None,
                None,
            ))
            .unwrap();

        let ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected OrderCancelRejected for AAPL Buy")
            .unwrap();
        match ev1 {
            ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => {
                assert_eq!(r.client_order_id, ClientOrderId::from("CID-CA-ERR-BUY"));
                assert_eq!(r.venue_order_id, Some(VenueOrderId::from("VEN-CA-ERR-BUY")));
                assert!(
                    r.reason
                        .as_str()
                        .contains("cancel_all_orders list_open_orders failed"),
                    "unexpected reason: {}",
                    r.reason
                );
            }
            other => panic!("expected OrderCancelRejected, got {other:?}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            rx.try_recv().is_err(),
            "side-filtered cancel_all_orders must not emit events for SELL or MSFT orders"
        );

        // 2. CancelAllOrders for AAPL with order_side=None -> emits OrderCancelRejected for BOTH AAPL Buy & Sell
        client
            .cancel_all_orders(CancelAllOrders::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from(ALPACA_VENUE)),
                StrategyId::from("STRAT-BUY"),
                InstrumentId::from("AAPL.ALPACA"),
                None,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                None,
                None,
            ))
            .unwrap();

        let mut rejected_cids = Vec::new();
        for _ in 0..2 {
            let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("expected OrderCancelRejected for unfiltered AAPL")
                .unwrap();
            match ev {
                ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => {
                    assert!(
                        r.reason
                            .as_str()
                            .contains("cancel_all_orders list_open_orders failed"),
                        "unexpected reason: {}",
                        r.reason
                    );
                    rejected_cids.push(r.client_order_id.to_string());
                }
                other => panic!("expected OrderCancelRejected, got {other:?}"),
            }
        }
        rejected_cids.sort();
        assert_eq!(
            rejected_cids,
            vec!["CID-CA-ERR-BUY".to_string(), "CID-CA-ERR-SELL".to_string()]
        );
        assert!(list_calls.load(Ordering::SeqCst) >= 2);

        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_round2_cancel_all_orders_reconciles_per_order_cancel_error_via_get_order() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let msft_touched = Arc::new(AtomicBool::new(false));
        let msft_touched_srv = msft_touched.clone();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    accept_res = listener.accept() => {
                        let Ok((mut s, _)) = accept_res else { break; };
                        let (m, p) = read_test_http_request(&mut s).await;
                        match (m.as_str(), p.as_str()) {
                            ("GET", path) if path.starts_with("/v2/orders?") => {
                                write_test_http_response(
                                    &mut s,
                                    "200 OK",
                                    r#"[
                                        {"id":"VEN-CA-CANC","client_order_id":"CID-CA-CANC","created_at":"2026-03-31T15:00:00Z","symbol":"AAPL","qty":"10","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"accepted"},
                                        {"id":"VEN-CA-FILL","client_order_id":"CID-CA-FILL","created_at":"2026-03-31T15:00:01Z","symbol":"AAPL","qty":"10","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"191.00","status":"accepted"},
                                        {"id":"VEN-CA-OPEN","client_order_id":"CID-CA-OPEN","created_at":"2026-03-31T15:00:02Z","symbol":"AAPL","qty":"10","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"192.00","status":"accepted"},
                                        {"id":"VEN-CA-GETERR","client_order_id":"CID-CA-GETERR","created_at":"2026-03-31T15:00:03Z","symbol":"AAPL","qty":"10","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"193.00","status":"accepted"},
                                        {"id":"VEN-CA-MSFT","client_order_id":"CID-CA-MSFT","created_at":"2026-03-31T15:00:04Z","symbol":"MSFT","qty":"5","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"410.00","status":"accepted"}
                                    ]"#,
                                ).await;
                            }
                            ("DELETE", "/v2/orders/VEN-CA-CANC")
                            | ("DELETE", "/v2/orders/VEN-CA-FILL")
                            | ("DELETE", "/v2/orders/VEN-CA-OPEN")
                            | ("DELETE", "/v2/orders/VEN-CA-GETERR") => {
                                write_test_http_response(
                                    &mut s,
                                    "422 Unprocessable Entity",
                                    r#"{"code":42210000,"message":"order not cancelable"}"#,
                                ).await;
                            }
                            ("GET", "/v2/orders/VEN-CA-CANC?nested=true") => {
                                write_test_http_response(
                                    &mut s,
                                    "200 OK",
                                    r#"{"id":"VEN-CA-CANC","client_order_id":"CID-CA-CANC","created_at":"2026-03-31T15:00:00Z","canceled_at":"2026-03-31T15:00:10Z","symbol":"AAPL","qty":"10","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"canceled"}"#,
                                ).await;
                            }
                            ("GET", "/v2/orders/VEN-CA-FILL?nested=true") => {
                                write_test_http_response(
                                    &mut s,
                                    "200 OK",
                                    r#"{"id":"VEN-CA-FILL","client_order_id":"CID-CA-FILL","created_at":"2026-03-31T15:00:01Z","filled_at":"2026-03-31T15:00:10Z","symbol":"AAPL","qty":"10","filled_qty":"10","filled_avg_price":"191.25","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"191.00","status":"filled"}"#,
                                ).await;
                            }
                            ("GET", "/v2/orders/VEN-CA-OPEN?nested=true") => {
                                write_test_http_response(
                                    &mut s,
                                    "200 OK",
                                    r#"{"id":"VEN-CA-OPEN","client_order_id":"CID-CA-OPEN","created_at":"2026-03-31T15:00:02Z","symbol":"AAPL","qty":"10","filled_qty":"0","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"192.00","status":"accepted"}"#,
                                ).await;
                            }
                            ("GET", "/v2/orders/VEN-CA-GETERR?nested=true") => {
                                write_test_http_response(
                                    &mut s,
                                    "404 Not Found",
                                    r#"{"message":"order not found"}"#,
                                ).await;
                            }
                            (_, path) if path.contains("MSFT") => {
                                msft_touched_srv.store(true, Ordering::SeqCst);
                                write_test_http_response(&mut s, "404 Not Found", r#"{"message":"unexpected"}"#).await;
                            }
                            (other_m, other_p) => {
                                panic!("unexpected HTTP call {other_m} {other_p}");
                            }
                        }
                    }
                }
            }
        });

        let cache = Rc::new(RefCell::new(Cache::default()));
        let (client, mut rx) = build_test_client(&base_url, cache.clone());

        for (cid, vid, px) in [
            ("CID-CA-CANC", "VEN-CA-CANC", "190.00"),
            ("CID-CA-FILL", "VEN-CA-FILL", "191.00"),
            ("CID-CA-OPEN", "VEN-CA-OPEN", "192.00"),
            ("CID-CA-GETERR", "VEN-CA-GETERR", "193.00"),
        ] {
            let ord = build_test_stop_order(cid, "AAPL", "10", px);
            cache
                .borrow_mut()
                .add_order(ord, None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
            client.record_venue_order_id(ClientOrderId::from(cid), VenueOrderId::from(vid));
        }

        client
            .cancel_all_orders(CancelAllOrders::new(
                TraderId::from("TRADER-001"),
                Some(ClientId::from(ALPACA_VENUE)),
                StrategyId::from("STRAT-001"),
                InstrumentId::from("AAPL.ALPACA"),
                None,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                None,
                None,
            ))
            .unwrap();

        // Expect 5 events:
        // - CID-CA-CANC -> OrderCanceled
        // - CID-CA-FILL -> OrderFilled + OrderCancelRejected("order already filled on venue before cancel completed")
        // - CID-CA-OPEN -> OrderCancelRejected("cancel_all_orders cancel_order failed: ...")
        // - CID-CA-GETERR -> OrderCancelRejected("cancel_all_orders cancel_order failed: ...")
        let mut canceled_cids = Vec::new();
        let mut filled_cids = Vec::new();
        let mut cancel_rejected: Vec<(String, String)> = Vec::new();

        for _ in 0..5 {
            let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("timed out waiting for cancel_all_orders reconciliation events")
                .unwrap();
            match ev {
                ExecutionEvent::Order(OrderEventAny::Canceled(c)) => {
                    canceled_cids.push(c.client_order_id.to_string());
                }
                ExecutionEvent::Order(OrderEventAny::Filled(f)) => {
                    filled_cids.push(f.client_order_id.to_string());
                }
                ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => {
                    cancel_rejected.push((r.client_order_id.to_string(), r.reason.to_string()));
                }
                other => panic!("unexpected ExecutionEvent: {other:?}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err(), "unexpected extra events");
        assert!(!msft_touched.load(Ordering::SeqCst), "MSFT order must not be touched");

        assert_eq!(canceled_cids, vec!["CID-CA-CANC".to_string()]);
        assert_eq!(filled_cids, vec!["CID-CA-FILL".to_string()]);

        cancel_rejected.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(cancel_rejected.len(), 3);
        assert_eq!(cancel_rejected[0].0, "CID-CA-FILL");
        assert!(
            cancel_rejected[0]
                .1
                .contains("order already filled on venue before cancel completed"),
            "unexpected fill reject reason: {}",
            cancel_rejected[0].1
        );
        assert_eq!(cancel_rejected[1].0, "CID-CA-GETERR");
        assert!(
            cancel_rejected[1]
                .1
                .contains("cancel_all_orders cancel_order failed"),
            "unexpected geterr reject reason: {}",
            cancel_rejected[1].1
        );
        assert_eq!(cancel_rejected[2].0, "CID-CA-OPEN");
        assert!(
            cancel_rejected[2]
                .1
                .contains("cancel_all_orders cancel_order failed"),
            "unexpected open reject reason: {}",
            cancel_rejected[2].1
        );

        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    #[test]
    fn test_alpaca_ws_fault_callback_dispatches_outside_tokio_runtime() {
        use std::sync::mpsc;

        let (tx, rx) = mpsc::channel::<(String, String)>();
        let cb = crate::config::AlpacaWsFaultCallback(Arc::new(move |kind, reason| {
            let _ = tx.send((kind.to_string(), reason.to_string()));
        }));

        cb.dispatch("ALPACA_WS_DISCONNECTED", "outside tokio runtime");
        let (kind, reason) = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("expected fault callback on std::thread outside Tokio runtime");
        assert_eq!(kind, "ALPACA_WS_DISCONNECTED");
        assert_eq!(reason, "outside tokio runtime");
    }

    #[tokio::test]
    async fn test_alpaca_execution_ws_observer_dispatches_all_fault_kinds_nonblocking() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let recorded: Arc<parking_lot::Mutex<Vec<(String, String)>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));
        let notify = Arc::new(tokio::sync::Notify::new());
        let recorded_cb = Arc::clone(&recorded);
        let notify_cb = Arc::clone(&notify);

        let cb = crate::config::AlpacaWsFaultCallback(Arc::new(move |kind, reason| {
            recorded_cb.lock().push((kind.to_string(), reason.to_string()));
            notify_cb.notify_waiters();
        }));

        let cred = AlpacaCredential::new_checked("PKTEST1234567890", "SKTEST9876543210").unwrap();
        let cfg = AlpacaConfig::new_checked(
            AlpacaEnvironment::Paper,
            format!("http://{addr}"),
            format!("ws://{addr}/v2/test"),
            cred,
            5,
            1,
            50,
            200,
            20,
            ALPACA_VENUE,
        )
        .unwrap()
        .with_ws_fault_callback(Some(cb));
        assert!(cfg.ws_fault_callback.is_some());

        let observer = {
            let cache = Rc::new(RefCell::new(Cache::default()));
            let (client, _rx) = build_test_client(&format!("http://{addr}"), cache);
            AlpacaExecutionWsObserver {
                http_client: Arc::clone(&client.http_client),
                emitter: client.emitter.clone(),
                tracking: client.tracking.clone(),
                clock: client.clock,
                reconnecting: AtomicBool::new(false),
                ws_fault_callback: cfg.ws_fault_callback.clone(),
            }
        };

        observer.on_ws_reconnecting(2);
        observer.on_ws_auth_failed("invalid credentials");
        observer.on_ws_disconnected("stream closed unexpectedly");

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if recorded.lock().len() >= 3 {
                    break;
                }
                notify.notified().await;
            }
        })
        .await
        .expect("timed out waiting for non-blocking AlpacaWsFaultCallback dispatches");

        let mut events = recorded.lock().clone();
        events.sort();
        assert_eq!(
            events,
            vec![
                (
                    "ALPACA_WS_AUTH_FAILED".to_string(),
                    "invalid credentials".to_string()
                ),
                (
                    "ALPACA_WS_DISCONNECTED".to_string(),
                    "stream closed unexpectedly".to_string()
                ),
                (
                    "ALPACA_WS_RECONNECTING".to_string(),
                    "Alpaca trade_updates reconnecting attempt 2".to_string()
                ),
            ]
        );
    }
}
