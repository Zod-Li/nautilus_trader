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

//! `DataInfraDataClient` implementation of [`DataClient`] for real-time Kafka stream
//! subscriptions (`Bar`, `QuoteTick`, `InstrumentStatus`), `CalendarSessionGate` RTH
//! session validation, and ClickHouse historical `RequestBars` / `RequestInstrument` backfill.

use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use async_trait::async_trait;
use indexmap::{IndexMap, IndexSet};
use nautilus_common::{
    clients::{DataClient, execute_bar_subscriptions, execute_instrument_subscriptions},
    live::{runtime::get_runtime, sender::EventSender},
    messages::{
        DataEvent, DataResponse,
        data::{
            BarsResponse, InstrumentResponse, InstrumentsResponse, QuotesResponse, RequestBars,
            RequestInstrument, RequestInstruments, RequestQuotes, SubscribeBars,
            SubscribeInstrument, SubscribeInstrumentStatus, SubscribeInstruments, SubscribeQuotes,
            UnsubscribeBars, UnsubscribeInstrument, UnsubscribeInstrumentStatus,
            UnsubscribeInstruments, UnsubscribeQuotes,
        },
    },
};
use nautilus_core::{datetime::datetime_to_unix_nanos, nanos::UnixNanos, time::{AtomicTime, get_atomic_clock_realtime}};
use nautilus_model::{data::{Bar, BarType}, identifiers::{ClientId, InstrumentId, Venue}, instruments::{Instrument, InstrumentAny}};
use parking_lot::RwLock;

use crate::{
    arrow_decoder::PriceAdjustmentMode, builder::DataInfraClientBuilder,
    calendar::CalendarSessionGate, calendar_refresh::CalendarRefreshDispatcher,
    catalog::block_on_catalog_future,
    clickhouse::{BarsQueryRequest, ClickHouseArrowTransport, QuotesQueryRequest},
    config::DataInfraConfig,
    consumer::{
        ConsumerLoopContext, ConsumerRunnerState, ConsumerTaskHandle, StreamDispatchTarget,
        SubscriptionRegistry, dispatch_stream_event, send_event_via_shared_sender,
    },
    error::{DataInfraError, DataInfraResult}, instrument::DataInfraEquityMetadata,
    kafka::KafkaPayloadSource,
    mapping::{DataInfraTimeframe, compute_rth_bar_open_ns, compute_rth_bar_open_ns_with_bounds, from_bar_type, from_instrument_id},
    rollup::compute_bucket_bounds_ns_with_bounds,
    stream::{DataInfraStreamEvent, KafkaStreamSessionCoordinator},
};

/// Canonical client name for the `DataInfra` market data adapter.
pub const DATAINFRA: &str = "DATAINFRA";

/// Completeness state for mid-bucket ClickHouse `1m` pre-warming during `subscribe_bars`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarmupCompleteness {
    /// All required mid-bucket `1m` bars were queried without ClickHouse transport errors.
    Complete,
    /// ClickHouse failed while querying mid-bucket `1m` bars; rollup state is degraded.
    IncompleteClickHouseError,
}

/// Internal assembly bundle passed from [`DataInfraClientBuilder`] to [`DataInfraDataClient`].
#[derive(Debug)]
pub(crate) struct DataInfraClientParts {
    pub client_id: ClientId,
    pub venue: Venue,
    pub config: DataInfraConfig,
    pub clickhouse_transport: Arc<dyn ClickHouseArrowTransport>,
    pub calendar_gate: CalendarSessionGate,
    pub calendar_refresh: CalendarRefreshDispatcher,
    pub kafka_source: Arc<dyn KafkaPayloadSource>,
    pub coordinator: Arc<KafkaStreamSessionCoordinator>,
    pub data_sender: Option<EventSender<DataEvent>>,
    pub shared_sender: Arc<RwLock<Option<EventSender<DataEvent>>>>,
}

/// Real-time and historical [`DataClient`] for `DataInfra` (ClickHouse + Kafka + `calendar-service`).
#[derive(Debug)]
pub struct DataInfraDataClient {
    client_id: ClientId,
    venue: Venue,
    config: DataInfraConfig,
    clickhouse_transport: Arc<dyn ClickHouseArrowTransport>,
    calendar_gate: CalendarSessionGate,
    calendar_refresh: CalendarRefreshDispatcher,
    kafka_source: Arc<dyn KafkaPayloadSource>,
    coordinator: Arc<KafkaStreamSessionCoordinator>,
    is_connected: Arc<AtomicBool>,
    subscribed_bars: IndexSet<BarType>,
    subscribed_quotes: IndexSet<InstrumentId>,
    subscribed_statuses: IndexSet<InstrumentId>,
    subscriptions: Arc<SubscriptionRegistry>,
    instruments: IndexMap<InstrumentId, InstrumentAny>,
    data_sender: Option<EventSender<DataEvent>>,
    shared_sender: Arc<RwLock<Option<EventSender<DataEvent>>>>,
    consumer_task: Option<ConsumerTaskHandle>,
    warmup_completeness: RwLock<IndexMap<BarType, WarmupCompleteness>>,
    warmup_degraded: AtomicBool,
    clock: &'static AtomicTime,
}

impl Drop for DataInfraDataClient {
    fn drop(&mut self) {
        self.calendar_refresh.shutdown();
        if let Some(ref handle) = self.consumer_task {
            handle.signal_and_abort();
        }
    }
}

impl DataInfraDataClient {
    /// Creates a production [`DataInfraDataClient`] from [`DataInfraConfig`].
    ///
    /// # Errors
    ///
    /// Returns [`DataInfraError`] if configuration validation or HTTP transport construction fails.
    pub fn new(client_id: ClientId, config: DataInfraConfig) -> DataInfraResult<Self> {
        Self::builder(client_id, config).build()
    }

    /// Returns a [`DataInfraClientBuilder`] for customizing transports while preserving fail-closed
    /// calendar validation on `connect()`.
    #[must_use]
    pub fn builder(client_id: ClientId, config: DataInfraConfig) -> DataInfraClientBuilder {
        DataInfraClientBuilder::new(client_id, config)
    }

    pub(crate) fn from_builder_parts(parts: DataInfraClientParts) -> Self {
        Self {
            client_id: parts.client_id,
            venue: parts.venue,
            config: parts.config,
            clickhouse_transport: parts.clickhouse_transport,
            calendar_gate: parts.calendar_gate,
            calendar_refresh: parts.calendar_refresh,
            kafka_source: parts.kafka_source,
            coordinator: parts.coordinator,
            is_connected: Arc::new(AtomicBool::new(false)),
            subscribed_bars: IndexSet::new(),
            subscribed_quotes: IndexSet::new(),
            subscribed_statuses: IndexSet::new(),
            subscriptions: Arc::new(SubscriptionRegistry::default()),
            instruments: IndexMap::new(),
            data_sender: parts.data_sender,
            shared_sender: parts.shared_sender,
            consumer_task: None,
            warmup_completeness: RwLock::new(IndexMap::new()),
            warmup_degraded: AtomicBool::new(false),
            clock: get_atomic_clock_realtime(),
        }
    }

    /// Binds or replaces the `DataEvent` channel sender toward `DataEngine`.
    pub fn set_data_sender(&mut self, sender: EventSender<DataEvent>) {
        *self.shared_sender.write() = Some(sender.clone());
        self.data_sender = Some(sender);
    }

    /// Returns whether the background Tokio Kafka consumer loop is currently active.
    #[must_use]
    pub fn is_consumer_task_running(&self) -> bool {
        self.consumer_task.as_ref().is_some_and(ConsumerTaskHandle::is_running)
    }

    /// Returns overall mid-bucket ClickHouse warmup completeness across subscribed bars.
    #[must_use]
    pub fn warmup_completeness(&self) -> WarmupCompleteness {
        if self.warmup_degraded.load(Ordering::Acquire) { WarmupCompleteness::IncompleteClickHouseError } else { WarmupCompleteness::Complete }
    }

    /// Returns mid-bucket ClickHouse warmup completeness for `bar_type`.
    #[must_use]
    pub fn bar_warmup_completeness(&self, bar_type: &BarType) -> WarmupCompleteness {
        self.warmup_completeness.read().get(bar_type).copied().unwrap_or(WarmupCompleteness::Complete)
    }

    /// Returns `true` if any mid-bucket ClickHouse `1m` pre-warm query failed.
    #[must_use]
    pub fn is_warmup_degraded(&self) -> bool { self.warmup_degraded.load(Ordering::Acquire) }

    /// Returns a reference to the [`CalendarSessionGate`].
    #[must_use]
    pub const fn calendar_gate(&self) -> &CalendarSessionGate { &self.calendar_gate }

    /// Returns a reference to the active [`BarType`] subscriptions.
    #[must_use]
    pub const fn subscribed_bars(&self) -> &IndexSet<BarType> { &self.subscribed_bars }

    /// Returns a reference to the active [`QuoteTick`](nautilus_model::data::QuoteTick) subscriptions.
    #[must_use]
    pub const fn subscribed_quotes(&self) -> &IndexSet<InstrumentId> { &self.subscribed_quotes }

    /// Returns a reference to the active [`InstrumentStatus`](nautilus_model::data::InstrumentStatus) subscriptions.
    #[must_use]
    pub const fn subscribed_statuses(&self) -> &IndexSet<InstrumentId> { &self.subscribed_statuses }

    /// Registers an [`InstrumentAny`] into the client's local instrument cache and optionally
    /// forwards it to `DataEngine` if a sender is bound.
    pub fn register_instrument(&mut self, instrument: InstrumentAny) {
        self.instruments.insert(instrument.id(), instrument.clone());
        if let Some(ref sender) = self.data_sender {
            let _ = sender.send(DataEvent::Instrument(instrument));
        }
    }

    fn authoritative_session_bounds(&self) -> Option<(u64, u64)> {
        self.calendar_gate.cached_status().and_then(|s| s.rth_open_ns().zip(s.rth_close_ns())).map(|(o, c)| (o.as_u64(), c.as_u64()))
    }

    /// Forwards a pre-decoded [`DataInfraStreamEvent`] into `DataEngine` if its instrument or
    /// bar type is currently subscribed.
    ///
    /// Returns `Ok(true)` if forwarded to `DataEngine`, or `Ok(false)` if not subscribed.
    ///
    /// # Errors
    ///
    /// Returns [`DataInfraError::Transport`] if no `DataEvent` sender is bound or the channel is closed,
    /// or [`DataInfraError::CalendarGate`] if a bar falls outside the cached RTH session window.
    pub fn forward_stream_event(&self, event: &DataInfraStreamEvent) -> DataInfraResult<bool> {
        let session_bounds = self.authoritative_session_bounds();
        if let DataInfraStreamEvent::Bar(bar) | DataInfraStreamEvent::UpdatedBar { bar, .. } = event {
            let bar_open_ns = UnixNanos::from(compute_rth_bar_open_ns_with_bounds(&bar.bar_type, bar.ts_event.as_u64(), session_bounds));
            if self.calendar_gate.should_refresh_for_bar_open(bar_open_ns) {
                let _ = self.calendar_refresh.try_schedule_refresh(Some((bar_open_ns.as_u64() / 1_000_000_000) as i64));
            }
            if !self.calendar_gate.is_within_cached_rth(bar_open_ns)? {
                return Err(DataInfraError::CalendarGate(format!(
                    "live bar {} at bar_open_ns={bar_open_ns} (ts_event={}) is outside cached RTH session window",
                    bar.bar_type, bar.ts_event
                )));
            }
        }
        let target = StreamDispatchTarget { subscriptions: &self.subscriptions, shared_sender: &self.shared_sender, buffer_if_unsubscribed: false, session_bounds };
        dispatch_stream_event(event, &target)
    }

    fn drain_and_forward_events(&self, events: Vec<DataInfraStreamEvent>) {
        for ev in &events { let _ = self.forward_stream_event(ev); }
    }

    fn send_data_event(&self, event: DataEvent) -> DataInfraResult<()> {
        send_event_via_shared_sender(&self.shared_sender, event)
    }

    fn spawn_consumer_task(&mut self) {
        self.abort_consumer_task();
        let ctx = ConsumerLoopContext::new(
            Arc::clone(&self.coordinator),
            Arc::clone(&self.subscriptions),
            Arc::clone(&self.shared_sender),
            self.calendar_gate.clone(),
        );
        let handle = tokio::runtime::Handle::try_current().unwrap_or_else(|_| get_runtime().handle().clone());
        self.consumer_task = Some(ConsumerRunnerState::spawn(Arc::clone(&self.kafka_source), ctx, &handle));
    }

    fn abort_consumer_task(&mut self) {
        if let Some(handle) = self.consumer_task.take() { handle.signal_and_abort(); }
    }

    async fn stop_consumer_task(&mut self) {
        if let Some(handle) = self.consumer_task.take() { handle.stop_and_await().await; }
        let _ = self.kafka_source.close().await;
    }

    fn resolve_or_create_instrument(&mut self, instrument_id: InstrumentId, ts_init: UnixNanos) -> anyhow::Result<InstrumentAny> {
        if let Some(existing) = self.instruments.get(&instrument_id) { return Ok(existing.clone()); }
        let (symbol, venue) = from_instrument_id(instrument_id);
        let inst = InstrumentAny::Equity(DataInfraEquityMetadata::new(symbol, venue).to_equity_any(ts_init)?);
        self.instruments.insert(instrument_id, inst.clone());
        Ok(inst)
    }

    fn prewarm_mid_bucket_1m(&self, bar_type: BarType, session_bounds: Option<(u64, u64)>, now_ns: UnixNanos) -> WarmupCompleteness {
        let Ok((symbol, venue, tf)) = from_bar_type(&bar_type) else { return WarmupCompleteness::Complete; };
        let Some((rth_open_ns, rth_close_ns)) = session_bounds else { return WarmupCompleteness::Complete; };
        if tf == DataInfraTimeframe::M1 || now_ns.as_u64() <= rth_open_ns || now_ns.as_u64() >= rth_close_ns {
            return WarmupCompleteness::Complete;
        }
        let (bucket_open_ns, flush_close_ns) = compute_bucket_bounds_ns_with_bounds(bar_type, now_ns.as_u64(), session_bounds);
        if now_ns.as_u64() <= bucket_open_ns || now_ns.as_u64() >= flush_close_ns {
            return WarmupCompleteness::Complete;
        }
        let req = BarsQueryRequest::new(vec![symbol], DataInfraTimeframe::M1, venue, PriceAdjustmentMode::Adjusted)
            .with_time_range(Some(UnixNanos::from(bucket_open_ns)), Some(UnixNanos::from(now_ns.as_u64().saturating_sub(1))));
        let transport = Arc::clone(&self.clickhouse_transport);
        match block_on_catalog_future(async move { transport.fetch_bars(&req).await }) {
            Ok(hist_1m) => {
                if !hist_1m.is_empty() { self.subscriptions.seed_rollup_1m_bars(bar_type, &hist_1m, session_bounds); }
                self.warmup_completeness.write().insert(bar_type, WarmupCompleteness::Complete);
                WarmupCompleteness::Complete
            }
            Err(err) => {
                log::error!("DataInfra mid-bucket 1m pre-warm failed for {bar_type}: {err}");
                self.warmup_degraded.store(true, Ordering::Release);
                self.warmup_completeness.write().insert(bar_type, WarmupCompleteness::IncompleteClickHouseError);
                WarmupCompleteness::IncompleteClickHouseError
            }
        }
    }

    fn trim_and_filter_bars(bars: &mut Vec<Bar>, end_ns: Option<UnixNanos>, limit_u32: Option<u32>, ts_init: UnixNanos) {
        if end_ns.is_none() {
            let now_u64 = ts_init.as_u64();
            bars.retain(|b| {
                let close_ns = b.ts_event.as_u64();
                let open_ns = compute_rth_bar_open_ns(&b.bar_type, close_ns);
                !(open_ns < now_u64 && now_u64 < close_ns)
            });
        }
        bars.sort_by_key(|b| b.ts_init);
        if let Some(lim) = limit_u32 && bars.len() > lim as usize {
            bars.drain(0..(bars.len() - lim as usize));
        }
    }

    fn fetch_bars_for_type(&self, bar_type: &BarType, bounds: (Option<UnixNanos>, Option<UnixNanos>), limit_u32: Option<u32>, ts_init: UnixNanos) -> anyhow::Result<Vec<Bar>> {
        let (start_ns, end_ns) = bounds;
        let (symbol, venue, tf) = from_bar_type(bar_type)?;
        let mut req = BarsQueryRequest::new(vec![symbol], tf, venue, PriceAdjustmentMode::Adjusted).with_time_range(start_ns, end_ns);
        if let Some(lim) = limit_u32 {
            req = req.with_limit_per_symbol(if end_ns.is_none() { lim.saturating_add(2) } else { lim });
        }
        let transport = Arc::clone(&self.clickhouse_transport);
        let mut bars = block_on_catalog_future(async move { transport.fetch_bars(&req).await })?;
        Self::trim_and_filter_bars(&mut bars, end_ns, limit_u32, ts_init);
        Ok(bars)
    }
}

#[async_trait(?Send)]
impl DataClient for DataInfraDataClient {
    fn client_id(&self) -> ClientId { self.client_id }

    fn venue(&self) -> Option<Venue> { Some(self.venue) }

    fn start(&mut self) -> anyhow::Result<()> { Ok(()) }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.abort_consumer_task();
        self.is_connected.store(false, Ordering::Release);
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.abort_consumer_task();
        self.subscribed_bars.clear();
        self.subscribed_quotes.clear();
        self.subscribed_statuses.clear();
        self.subscriptions.clear_all();
        self.warmup_completeness.write().clear();
        self.warmup_degraded.store(false, Ordering::Release);
        self.coordinator.notify_disconnected("client reset");
        self.is_connected.store(false, Ordering::Release);
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> { self.reset() }

    fn is_connected(&self) -> bool { self.is_connected.load(Ordering::Acquire) }

    fn is_disconnected(&self) -> bool { !self.is_connected() }

    async fn connect(&mut self) -> anyhow::Result<()> {
        self.calendar_gate.refresh_session_status(None).await?;
        self.stop_consumer_task().await;
        self.coordinator.notify_connected();
        self.is_connected.store(true, Ordering::Release);
        self.spawn_consumer_task();
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop_consumer_task().await;
        self.subscriptions.clear_pending_events();
        if self.coordinator.is_connected() || self.is_connected.load(Ordering::Acquire) {
            self.coordinator.notify_disconnected("client disconnect");
        }
        self.is_connected.store(false, Ordering::Release);
        Ok(())
    }

    fn subscribe_instruments(&mut self, _cmd: SubscribeInstruments) -> anyhow::Result<()> { Ok(()) }

    fn subscribe_instrument(&mut self, cmd: SubscribeInstrument) -> anyhow::Result<()> {
        let ts_init = self.clock.get_time_ns();
        let mut resolved = Vec::new();
        execute_instrument_subscriptions(&cmd.instrument_ids, |inst_id| {
            resolved.push(self.resolve_or_create_instrument(inst_id, ts_init)?);
            Ok(())
        })?;
        for inst in resolved {
            if let Some(ref sender) = self.data_sender {
                let _ = sender.send(DataEvent::Instrument(inst));
            }
        }
        Ok(())
    }

    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        let session_bounds = self.authoritative_session_bounds();
        let now_ns = self.clock.get_time_ns();
        execute_bar_subscriptions(&cmd.bar_types, |bar_type| {
            let _ = from_bar_type(&bar_type)?;
            let inst_id = bar_type.instrument_id();
            self.subscribed_bars.insert(bar_type);
            self.subscriptions.subscribe_bar(bar_type);
            self.subscribed_statuses.insert(inst_id);
            self.subscriptions.subscribe_status(inst_id);
            let _ = self.prewarm_mid_bucket_1m(bar_type, session_bounds, now_ns);
            self.drain_and_forward_events(self.subscriptions.drain_matching_bar(&bar_type));
            self.drain_and_forward_events(self.subscriptions.drain_matching_status(&inst_id));
            Ok(())
        })
    }

    fn unsubscribe_bars(&mut self, cmd: &UnsubscribeBars) -> anyhow::Result<()> {
        execute_bar_subscriptions(&cmd.bar_types, |bar_type| {
            self.subscribed_bars.shift_remove(&bar_type);
            self.subscriptions.unsubscribe_bar(&bar_type);
            Ok(())
        })
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |inst_id| {
            let _ = from_instrument_id(inst_id);
            self.subscribed_quotes.insert(inst_id);
            self.subscriptions.subscribe_quote(inst_id);
            self.subscribed_statuses.insert(inst_id);
            self.subscriptions.subscribe_status(inst_id);
            self.drain_and_forward_events(self.subscriptions.drain_matching_quote(&inst_id));
            self.drain_and_forward_events(self.subscriptions.drain_matching_status(&inst_id));
            Ok(())
        })
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |inst_id| {
            self.subscribed_quotes.shift_remove(&inst_id);
            self.subscriptions.unsubscribe_quote(&inst_id);
            Ok(())
        })
    }

    fn subscribe_instrument_status(&mut self, cmd: SubscribeInstrumentStatus) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |inst_id| {
            let _ = from_instrument_id(inst_id);
            self.subscribed_statuses.insert(inst_id);
            self.subscriptions.subscribe_status(inst_id);
            self.drain_and_forward_events(self.subscriptions.drain_matching_status(&inst_id));
            Ok(())
        })
    }

    fn unsubscribe_instrument_status(&mut self, cmd: &UnsubscribeInstrumentStatus) -> anyhow::Result<()> {
        execute_instrument_subscriptions(&cmd.instrument_ids, |inst_id| {
            self.subscribed_statuses.shift_remove(&inst_id);
            self.subscriptions.unsubscribe_status(&inst_id);
            Ok(())
        })
    }

    fn unsubscribe_instruments(&mut self, _cmd: &UnsubscribeInstruments) -> anyhow::Result<()> { Ok(()) }

    fn unsubscribe_instrument(&mut self, _cmd: &UnsubscribeInstrument) -> anyhow::Result<()> { Ok(()) }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let (ts_init, start_ns, end_ns) = (self.clock.get_time_ns(), datetime_to_unix_nanos(request.start), datetime_to_unix_nanos(request.end));
        for inst_id in &request.instrument_ids {
            let inst = match self.instruments.get(inst_id) {
                Some(existing) => existing.clone(),
                None => {
                    let (symbol, venue) = from_instrument_id(*inst_id);
                    InstrumentAny::Equity(DataInfraEquityMetadata::new(symbol, venue).to_equity_any(ts_init)?)
                }
            };
            let resp = InstrumentResponse::new(request.request_id, self.client_id, *inst_id, inst, start_ns, end_ns, ts_init, request.params.clone());
            self.send_data_event(DataEvent::Response(DataResponse::Instrument(Box::new(resp))))?;
        }
        Ok(())
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        let (ts_init, start_ns, end_ns) = (self.clock.get_time_ns(), datetime_to_unix_nanos(request.start), datetime_to_unix_nanos(request.end));
        let venue = request.venue.unwrap_or(self.venue);
        let instruments: Vec<InstrumentAny> = self.instruments.values().filter(|i| i.id().venue == venue).cloned().collect();
        let resp = InstrumentsResponse::new(request.request_id, self.client_id, venue, instruments, start_ns, end_ns, ts_init, request.params);
        self.send_data_event(DataEvent::Response(DataResponse::Instruments(resp)))?;
        Ok(())
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        let (ts_init, start_ns, end_ns) = (self.clock.get_time_ns(), datetime_to_unix_nanos(request.start), datetime_to_unix_nanos(request.end));
        let limit_u32 = request.limit.map(|n| n.get() as u32);
        for bar_type in &request.bar_types {
            let bars = self.fetch_bars_for_type(bar_type, (start_ns, end_ns), limit_u32, ts_init)?;
            let resp = BarsResponse::new(request.request_id, self.client_id, *bar_type, bars, start_ns, end_ns, ts_init, request.params.clone());
            self.send_data_event(DataEvent::Response(DataResponse::Bars(resp)))?;
        }
        Ok(())
    }

    fn request_quotes(&self, request: RequestQuotes) -> anyhow::Result<()> {
        let (ts_init, start_ns, end_ns) = (self.clock.get_time_ns(), datetime_to_unix_nanos(request.start), datetime_to_unix_nanos(request.end));
        let limit_u32 = request.limit.map(|n| n.get() as u32);
        let mut symbols = Vec::with_capacity(request.instrument_ids.len());
        let mut venue = self.config.default_venue.clone();
        for inst_id in &request.instrument_ids {
            let (sym, ven) = from_instrument_id(*inst_id);
            symbols.push(sym);
            venue = ven;
        }
        let mut req = QuotesQueryRequest::new(symbols, venue);
        (req.start_ts_ns, req.end_ts_ns, req.limit) = (start_ns, end_ns, limit_u32);
        let transport = Arc::clone(&self.clickhouse_transport);
        let mut quotes = block_on_catalog_future(async move { transport.fetch_quotes(&req).await })?;
        quotes.sort_by_key(|q| q.ts_init);
        if let Some(lim) = limit_u32 && quotes.len() > lim as usize {
            quotes.drain(0..(quotes.len() - lim as usize));
        }
        let resp = QuotesResponse::new(request.request_id, self.client_id, request.instrument_ids, quotes, start_ns, end_ns, ts_init, request.params);
        self.send_data_event(DataEvent::Response(DataResponse::Quotes(resp)))?;
        Ok(())
    }
}
