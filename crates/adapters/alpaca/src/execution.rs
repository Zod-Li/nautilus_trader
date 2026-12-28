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

use ahash::AHashSet;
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
    config::{AlpacaConfig, AlpacaWsFaultCallback, AlpacaWsRecoveryCallback},
    error::{AlpacaError, AlpacaResult},
    http::{
        client::{ALPACA_ORDERS_PAGE_LIMIT, AlpacaHttpClient},
        models::AlpacaOrderResponse,
        parse::{
            DEFAULT_EQUITY_PRICE_PRECISION, DEFAULT_EQUITY_SIZE_PRECISION,
            collect_open_short_symbols, parse_account_state, parse_order_status_report,
            parse_position_status_report,
        },
    },
    order_builder::{
        build_order_list_request, build_replace_order_request, build_single_order_request,
        validate_naked_reduce_only_exit, validate_order_list_reduce_only_exits,
    },
    reconciler::{AlpacaOrderReconciler, CancelOrderTarget, ModifyTaskSpec},
    tracking::{SharedExecutionTracking, spawn_alpaca_order_task},
    websocket::{
        client::{AlpacaWsClient, AlpacaWsLifecycleObserver},
        parse::AlpacaExecutionUpdate,
    },
};
pub(crate) use crate::tracking::block_on_alpaca_future;

/// Default lookback window (95 days) for bounded `status=all` order/fill reconciliation
/// when `cmd.start` is unspecified (covers Alpaca 90-day GTC lifetime + 5-day buffer).
pub const DEFAULT_RECON_LOOKBACK_SECS: u64 = 95 * 86_400;

/// Safety buffer (95 days) subtracted from `cmd.start` when querying Alpaca `status=all`
/// so multi-month GTC stops filled within `[cmd.start, cmd.end]` are not excluded by
/// Alpaca's submission-timestamp `after` filter.
pub const GTC_SUBMIT_SAFETY_BUFFER_SECS: u64 = 95 * 86_400;

const NANOS_PER_SEC: u64 = 1_000_000_000;

/// WebSocket lifecycle observer triggering non-blocking fault callbacks and reconnect reconciliation.
#[derive(Debug)]
pub struct AlpacaExecutionWsObserver {
    pub(crate) http_client: Arc<AlpacaHttpClient>,
    pub(crate) emitter: ExecutionEventEmitter,
    pub(crate) tracking: SharedExecutionTracking,
    pub(crate) clock: &'static AtomicTime,
    pub(crate) reconnecting: AtomicBool,
    pub(crate) ws_fault_callback: Option<AlpacaWsFaultCallback>,
    pub(crate) ws_recovery_callback: Option<AlpacaWsRecoveryCallback>,
}

impl AlpacaWsLifecycleObserver for AlpacaExecutionWsObserver {
    fn on_ws_authenticated(&self) {}

    fn on_ws_listening(&self, streams: &[String]) {
        if !streams.is_empty() && !streams.iter().any(|s| s == "trade_updates") {
            return;
        }
        if self.reconnecting.swap(false, Ordering::AcqRel) {
            if let Some(ref cb) = self.ws_recovery_callback {
                cb.dispatch("Alpaca trade_updates WebSocket reconnected and listening");
            }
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
        self.reconnecting.store(true, Ordering::Release);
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
            ws_recovery_callback: config.ws_recovery_callback.clone(),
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

    fn parse_order_status_from_resp_with_shorts(
        &self, mut resp: AlpacaOrderResponse, ts_init: UnixNanos, cold_short_symbols: Option<&AHashSet<String>>,
    ) -> anyhow::Result<OrderStatusReport> {
        self.tracking.resolve_order_response_lineage(&self.core, &mut resp);
        let mut report = parse_order_status_report(&resp, self.core.account_id, &self.config.venue, ts_init)?;
        report.reduce_only = self.tracking.resolve_report_reduce_only(&self.core, &resp, &report, cold_short_symbols);
        Ok(report)
    }

    fn parse_order_status_from_resp(
        &self, resp: AlpacaOrderResponse, ts_init: UnixNanos,
    ) -> anyhow::Result<OrderStatusReport> {
        self.parse_order_status_from_resp_with_shorts(resp, ts_init, None)
    }

    fn deny_order_list(&self, orders: &[nautilus_model::orders::OrderAny], reason: &str) {
        for order in orders {
            self.emitter.emit_order_denied(order, reason);
        }
    }

    fn mark_list_submitted(&self, orders: &[nautilus_model::orders::OrderAny]) -> anyhow::Result<()> {
        for order in orders {
            let cid = order.client_order_id();
            if !self.tracking.mark_submitted(cid) {
                anyhow::bail!("Duplicate client_order_id {cid} in order list");
            }
        }
        Ok(())
    }

    fn bounded_recon_window(
        &self,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
    ) -> (String, Option<String>) {
        let after_ns = match start {
            Some(s) => s
                .as_u64()
                .saturating_sub(GTC_SUBMIT_SAFETY_BUFFER_SECS.saturating_mul(NANOS_PER_SEC)),
            None => self
                .clock
                .get_time_ns()
                .as_u64()
                .saturating_sub(DEFAULT_RECON_LOOKBACK_SECS.saturating_mul(NANOS_PER_SEC)),
        };
        let after_rfc3339 = UnixNanos::from(after_ns).to_rfc3339();
        let until_rfc3339 =
            end.map(|e| UnixNanos::from(e.as_u64().saturating_add(NANOS_PER_SEC)).to_rfc3339());
        (after_rfc3339, until_rfc3339)
    }

    async fn list_bounded_all_union_open(
        &self,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
    ) -> AlpacaResult<Vec<AlpacaOrderResponse>> {
        let (after_rfc3339, until_rfc3339) = self.bounded_recon_window(start, end);
        let all_orders = self
            .http_client
            .list_orders_paginated(
                Some("all"),
                Some(&after_rfc3339),
                until_rfc3339.as_deref(),
                ALPACA_ORDERS_PAGE_LIMIT,
            )
            .await?;
        let open_orders = self.http_client.list_orders(Some("open")).await?;
        Ok(AlpacaOrderReconciler::merge_all_and_open_order_responses(
            all_orders,
            open_orders,
        ))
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
        let acct_cfg = self.http_client.get_account_configurations().await?;
        if acct_resp.shorting_enabled != Some(false) {
            anyhow::bail!("INV-G1 fail-closed: Alpaca account shorting_enabled={:?} (expected Some(false))", acct_resp.shorting_enabled);
        }
        if acct_cfg.no_shorting != Some(true) {
            anyhow::bail!("INV-G1 fail-closed: Alpaca account configuration no_shorting={:?} (expected Some(true))", acct_cfg.no_shorting);
        }
        if acct_cfg.suspend_trade != Some(false) {
            anyhow::bail!("INV-G1 fail-closed: Alpaca account configuration suspend_trade={:?} (expected Some(false))", acct_cfg.suspend_trade);
        }
        log::info!(
            "Alpaca INV-G1 verified: no_shorting=true shorting_enabled=false suspend_trade=false dtbp_check={}",
            acct_cfg.dtbp_check
        );
        let mut account_state = parse_account_state(&acct_resp, &self.config.venue, self.clock.get_time_ns())?;
        account_state.account_id = self.core.account_id;
        let mut info_map = account_state.info.take().unwrap_or_default().to_shared_map();
        info_map.insert("dtbp_check".to_string(), std::sync::Arc::new(serde_json::Value::String(acct_cfg.dtbp_check)));
        info_map.insert("no_shorting".to_string(), std::sync::Arc::new(serde_json::json!(acct_cfg.no_shorting)));
        info_map.insert("suspend_trade".to_string(), std::sync::Arc::new(serde_json::json!(acct_cfg.suspend_trade)));
        info_map.insert("shorting_enabled".to_string(), std::sync::Arc::new(serde_json::json!(acct_resp.shorting_enabled)));
        account_state.info = Some(nautilus_core::Params::from_shared(info_map));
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
        if let Err(reason) = validate_naked_reduce_only_exit(&self.core.cache(), &order, self.core.account_id) {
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
        let (http, reconciler) = (Arc::clone(&self.http_client), self.reconciler.clone());
        self.tracking.spawn_instrument_order_task(instrument_id, async move {
            reconciler.submit_single_order_and_reconcile(&http, order, req).await;
        });
        Ok(())
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        let orders = self.core.get_orders_for_list(&cmd.order_list)?;
        if orders.is_empty() { return Ok(()); }
        let instrument_id = orders[0].instrument_id();
        for order in &orders { self.tracking.track_order(order); }
        if let Err(reason) = validate_order_list_reduce_only_exits(&self.core.cache(), &orders, self.core.account_id) {
            self.deny_order_list(&orders, reason);
            return Ok(());
        }
        self.mark_list_submitted(&orders)?;
        let req = match build_order_list_request(&orders) {
            Ok(r) => r,
            Err(e) => {
                self.deny_order_list(&orders, &e.to_string());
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
        let flat_orders = if cmd.open_only {
            let raw_orders = self.http_client.list_orders(Some("open")).await?;
            AlpacaOrderReconciler::flatten_order_responses(raw_orders)
        } else {
            self.list_bounded_all_union_open(cmd.start, cmd.end).await?
        };
        self.tracking.seed_order_responses_lineage(&self.core, &flat_orders);
        let acct = self.core.account_id;
        let has_cached_positions = !self.core.cache().positions_open(None, None, None, Some(&acct), None).is_empty();
        let cold_shorts = if !has_cached_positions {
            let positions = self.http_client.list_positions().await.inspect_err(|err| {
                log::warn!("Alpaca cold-start list_positions failed during order reconciliation: {err}");
            })?;
            Some(collect_open_short_symbols(&positions))
        } else {
            None
        };
        let ts_init = self.clock.get_time_ns();
        let mut reports = Vec::with_capacity(flat_orders.len());
        for resp in flat_orders {
            reports.push(self.parse_order_status_from_resp_with_shorts(resp, ts_init, cold_shorts.as_ref())?);
        }
        Ok(retain_order_status_reports(reports, cmd))
    }

    async fn generate_fill_reports(&self, cmd: GenerateFillReports) -> anyhow::Result<Vec<FillReport>> {
        let flat_orders = if let Some(vid) = cmd.venue_order_id {
            let raw_orders = match self.http_client.get_order(vid.as_str()).await {
                Ok(order) => vec![order],
                Err(AlpacaError::DeterministicReject { status: 404, .. }) => Vec::new(),
                Err(e) => return Err(e.into()),
            };
            AlpacaOrderReconciler::flatten_order_responses(raw_orders)
        } else {
            self.list_bounded_all_union_open(cmd.start, cmd.end).await?
        };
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

/// Retains order status reports matching `cmd` while preserving open/in-flight orders
/// (such as `>24h` open GTC stops) across `cmd.start` lookback windows.
#[must_use]
pub fn retain_order_status_reports(
    reports: Vec<OrderStatusReport>,
    cmd: &GenerateOrderStatusReports,
) -> Vec<OrderStatusReport> {
    reports
        .into_iter()
        .filter(|report| {
            let is_working = report.order_status.is_open() || report.order_status.is_inflight();
            let matches_instrument = cmd.instrument_id.is_none_or(|i| report.instrument_id == i);
            let matches_open_only = !cmd.open_only || is_working;
            let matches_start = is_working || cmd.start.is_none_or(|s| report.ts_last >= s);
            let matches_end = is_working || cmd.end.is_none_or(|e| report.ts_last <= e);
            matches_instrument && matches_open_only && matches_start && matches_end
        })
        .collect()
}
