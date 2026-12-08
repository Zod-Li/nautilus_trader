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

//! Background Kafka stream consumer, subscription registry, and reconnect backoff state machine.

use std::{sync::Arc, time::{Duration, Instant}};

use indexmap::{IndexMap, IndexSet};
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::nanos::UnixNanos;
use nautilus_model::{
    data::{Bar, BarType, Data, InstrumentStatus, QuoteTick},
    identifiers::InstrumentId,
};
use parking_lot::{Mutex, RwLock};
use tokio::{sync::watch, task::JoinHandle};

use crate::{
    arrow_decoder::normalize_epoch_to_unix_nanos,
    calendar::CalendarSessionGate,
    error::{DataInfraError, DataInfraResult},
    kafka::{KafkaPayloadFrame, KafkaPayloadSource},
    mapping::{compute_rth_bar_open_ns_with_bounds, timeframe_step_ns},
    rollup::{LiveBarRollupBucket, M1_STEP_NS, can_rollup_from_1m},
    stream::{
        DataInfraStreamEvent, KafkaStreamSessionCoordinator, StreamDecodeOutcome,
        StreamLifecycleListener,
    },
};

const MAX_PENDING_STREAM_EVENTS: usize = 256;

/// Default [`StreamLifecycleListener`] for [`crate::data::DataInfraDataClient`] that logs stream transitions.
#[derive(Debug, Default)]
pub struct TracingStreamLifecycleListener;

impl StreamLifecycleListener for TracingStreamLifecycleListener {
    fn on_stream_connected(&self, endpoint: &str) {
        log::info!("DataInfra Kafka stream connected: {endpoint}");
    }

    fn on_stream_disconnected(&self, endpoint: &str, reason: &str) {
        log::warn!("DataInfra Kafka stream disconnected ({endpoint}): {reason}");
    }

    fn on_stream_reconnected(&self, endpoint: &str, attempt: u32) {
        log::info!("DataInfra Kafka stream reconnected ({endpoint}) on attempt {attempt}");
    }

    fn on_stream_fault(&self, endpoint: &str, reason: &str) {
        log::error!("DataInfra Kafka stream fault ({endpoint}): {reason}");
    }
}

/// Deterministic jittered exponential backoff for Kafka stream reconnects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JitteredReconnectBackoff {
    /// Initial reconnect delay in milliseconds.
    pub base_ms: u64,
    /// Maximum reconnect delay ceiling in milliseconds.
    pub max_ms: u64,
}

impl Default for JitteredReconnectBackoff {
    fn default() -> Self {
        Self { base_ms: 50, max_ms: 5_000 }
    }
}

impl JitteredReconnectBackoff {
    /// Computes a deterministic jittered backoff duration for `attempt` (`0`-indexed).
    #[must_use]
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let base = self.base_ms.max(1);
        let ceiling = self.max_ms.max(base);
        let exp = base.saturating_mul(1_u64 << attempt.min(10)).min(ceiling);
        let hash = (u64::from(attempt).wrapping_mul(0x9E37_79B9_7F4A_7C15)) >> 32;
        let span = (exp / 2).max(1);
        let jittered = (exp / 2).saturating_add(hash % span);
        Duration::from_millis(jittered.clamp(base, ceiling))
    }
}

/// Thread-safe registry of active market-data subscriptions, rollup buckets, and pending stream events.
#[derive(Debug, Default)]
pub struct SubscriptionRegistry {
    bars: RwLock<IndexSet<BarType>>,
    rollups: Mutex<IndexMap<BarType, LiveBarRollupBucket>>,
    quotes: RwLock<IndexSet<InstrumentId>>,
    statuses: RwLock<IndexSet<InstrumentId>>,
    pending_events: Mutex<Vec<DataInfraStreamEvent>>,
}

impl SubscriptionRegistry {
    pub(crate) fn subscribe_bar(&self, bar_type: BarType) { self.bars.write().insert(bar_type); }

    pub(crate) fn unsubscribe_bar(&self, bar_type: &BarType) {
        self.bars.write().shift_remove(bar_type);
        self.rollups.lock().shift_remove(bar_type);
    }

    pub(crate) fn subscribe_quote(&self, instrument_id: InstrumentId) {
        self.quotes.write().insert(instrument_id);
    }

    pub(crate) fn unsubscribe_quote(&self, instrument_id: &InstrumentId) {
        self.quotes.write().shift_remove(instrument_id);
    }

    pub(crate) fn subscribe_status(&self, instrument_id: InstrumentId) {
        self.statuses.write().insert(instrument_id);
    }

    pub(crate) fn unsubscribe_status(&self, instrument_id: &InstrumentId) {
        self.statuses.write().shift_remove(instrument_id);
    }

    pub(crate) fn clear_pending_events(&self) { self.pending_events.lock().clear(); }

    pub(crate) fn contains_bar(&self, bar_type: &BarType) -> bool { self.bars.read().contains(bar_type) }

    pub(crate) fn contains_quote(&self, id: &InstrumentId) -> bool { self.quotes.read().contains(id) }

    pub(crate) fn contains_status(&self, id: &InstrumentId) -> bool { self.statuses.read().contains(id) }

    pub(crate) fn matching_rollup_targets(&self, source_bar_type: &BarType) -> Vec<BarType> {
        self.bars.read().iter().copied().filter(|t| can_rollup_from_1m(source_bar_type, t)).collect()
    }

    pub(crate) fn ingest_rollup_bar(
        &self,
        target_bar_type: BarType,
        bar: &Bar,
        session_bounds: Option<(u64, u64)>,
    ) -> DataInfraResult<Vec<Bar>> {
        self.rollups.lock().entry(target_bar_type).or_default().ingest_1m_bar(target_bar_type, bar, session_bounds)
    }

    pub(crate) fn seed_rollup_1m_bars(
        &self,
        target_bar_type: BarType,
        bars: &[Bar],
        session_bounds: Option<(u64, u64)>,
    ) {
        if bars.is_empty() { return; }
        let mut guard = self.rollups.lock();
        let bucket = guard.entry(target_bar_type).or_default();
        for bar in bars { bucket.seed_historical_1m_bar(target_bar_type, bar, session_bounds); }
    }

    pub(crate) fn advance_synthetic_watermarks(
        &self,
        symbol: &str,
        watermark_close_ns: u64,
    ) -> DataInfraResult<Vec<Bar>> {
        let targets: Vec<BarType> = self.bars.read().iter().copied()
            .filter(|bt| bt.instrument_id().symbol.as_str().eq_ignore_ascii_case(symbol) && timeframe_step_ns(bt) > M1_STEP_NS)
            .collect();
        let mut emitted = Vec::new();
        let mut guard = self.rollups.lock();
        for target_bt in targets {
            if let Some(bucket) = guard.get_mut(&target_bt)
                && let Some(agg_bar) = bucket.advance_watermark_ts(target_bt, watermark_close_ns)?
            {
                emitted.push(agg_bar);
            }
        }
        Ok(emitted)
    }

    pub(crate) fn buffer_unsubscribed_event(&self, event: DataInfraStreamEvent) {
        let mut guard = self.pending_events.lock();
        if guard.len() >= MAX_PENDING_STREAM_EVENTS { guard.remove(0); }
        guard.push(event);
    }

    fn drain_where(&self, mut pred: impl FnMut(&DataInfraStreamEvent) -> bool) -> Vec<DataInfraStreamEvent> {
        let mut guard = self.pending_events.lock();
        let mut matched = Vec::new();
        guard.retain(|ev| if pred(ev) { matched.push(ev.clone()); false } else { true });
        matched
    }

    pub(crate) fn drain_matching_bar(&self, bar_type: &BarType) -> Vec<DataInfraStreamEvent> {
        self.drain_where(|ev| {
            matches!(ev, DataInfraStreamEvent::Bar(b) | DataInfraStreamEvent::UpdatedBar { bar: b, .. }
                if &b.bar_type == bar_type || can_rollup_from_1m(&b.bar_type, bar_type))
        })
    }

    pub(crate) fn drain_matching_quote(&self, id: &InstrumentId) -> Vec<DataInfraStreamEvent> {
        self.drain_where(|ev| matches!(ev, DataInfraStreamEvent::Quote(q) if &q.instrument_id == id))
    }

    pub(crate) fn drain_matching_status(&self, id: &InstrumentId) -> Vec<DataInfraStreamEvent> {
        self.drain_where(|ev| matches!(ev, DataInfraStreamEvent::TradingStatus(s) if &s.instrument_id == id))
    }

    pub(crate) fn clear_all(&self) {
        self.bars.write().clear();
        self.rollups.lock().clear();
        self.quotes.write().clear();
        self.statuses.write().clear();
        self.pending_events.lock().clear();
    }
}

#[derive(Debug)]
pub(crate) struct ConsumerTaskHandle {
    shutdown_tx: watch::Sender<bool>,
    join_handle: JoinHandle<()>,
}

impl ConsumerTaskHandle {
    pub(crate) fn signal_and_abort(&self) {
        let _ = self.shutdown_tx.send(true);
        self.join_handle.abort();
    }

    pub(crate) fn is_running(&self) -> bool { !self.join_handle.is_finished() }

    pub(crate) async fn stop_and_await(self) {
        let _ = self.shutdown_tx.send(true);
        self.join_handle.abort();
        let _ = self.join_handle.await;
    }
}

pub(crate) fn send_event_via_shared_sender(
    shared_sender: &RwLock<Option<EventSender<DataEvent>>>,
    event: DataEvent,
) -> DataInfraResult<()> {
    let guard = shared_sender.read();
    let Some(ref sender) = *guard else {
        return Err(DataInfraError::Transport("DataInfraDataClient has no bound DataEvent sender".to_string()));
    };
    sender.send(event).map_err(|e| DataInfraError::Transport(format!("Failed to send DataEvent to DataEngine: {e}")))
}

#[derive(Debug)]
pub(crate) struct StreamDispatchTarget<'a> {
    pub subscriptions: &'a SubscriptionRegistry,
    pub shared_sender: &'a RwLock<Option<EventSender<DataEvent>>>,
    pub buffer_if_unsubscribed: bool,
    pub session_bounds: Option<(u64, u64)>,
}

fn dispatch_bar_event(event: &DataInfraStreamEvent, bar: &Bar, target: &StreamDispatchTarget<'_>) -> DataInfraResult<bool> {
    let direct_match = target.subscriptions.contains_bar(&bar.bar_type);
    let rollup_targets = target.subscriptions.matching_rollup_targets(&bar.bar_type);
    if !direct_match && rollup_targets.is_empty() {
        if target.buffer_if_unsubscribed { target.subscriptions.buffer_unsubscribed_event(event.clone()); }
        return Ok(false);
    }
    let mut dispatched = false;
    if direct_match {
        send_event_via_shared_sender(target.shared_sender, DataEvent::Data(Data::Bar(*bar)))?;
        dispatched = true;
    }
    for target_bar_type in rollup_targets {
        for agg_bar in target.subscriptions.ingest_rollup_bar(target_bar_type, bar, target.session_bounds)? {
            send_event_via_shared_sender(target.shared_sender, DataEvent::Data(Data::Bar(agg_bar)))?;
            dispatched = true;
        }
    }
    Ok(dispatched)
}

fn dispatch_quote_event(event: &DataInfraStreamEvent, quote: &QuoteTick, target: &StreamDispatchTarget<'_>) -> DataInfraResult<bool> {
    if !target.subscriptions.contains_quote(&quote.instrument_id) {
        if target.buffer_if_unsubscribed { target.subscriptions.buffer_unsubscribed_event(event.clone()); }
        return Ok(false);
    }
    send_event_via_shared_sender(target.shared_sender, DataEvent::Data(Data::Quote(*quote)))?;
    Ok(true)
}

fn dispatch_status_event(event: &DataInfraStreamEvent, status: &InstrumentStatus, target: &StreamDispatchTarget<'_>) -> DataInfraResult<bool> {
    if !target.subscriptions.contains_status(&status.instrument_id) {
        if target.buffer_if_unsubscribed { target.subscriptions.buffer_unsubscribed_event(event.clone()); }
        return Ok(false);
    }
    send_event_via_shared_sender(target.shared_sender, DataEvent::InstrumentStatus(*status))?;
    Ok(true)
}

pub(crate) fn dispatch_stream_event(event: &DataInfraStreamEvent, target: &StreamDispatchTarget<'_>) -> DataInfraResult<bool> {
    match event {
        DataInfraStreamEvent::Bar(bar) | DataInfraStreamEvent::UpdatedBar { bar, .. } => dispatch_bar_event(event, bar, target),
        DataInfraStreamEvent::Quote(quote) => dispatch_quote_event(event, quote, target),
        DataInfraStreamEvent::TradingStatus(status) => dispatch_status_event(event, status, target),
    }
}

/// Shared execution context passed to the background Kafka consumer loop.
#[derive(Debug)]
pub struct ConsumerLoopContext {
    coordinator: Arc<KafkaStreamSessionCoordinator>,
    subscriptions: Arc<SubscriptionRegistry>,
    shared_sender: Arc<RwLock<Option<EventSender<DataEvent>>>>,
    calendar_gate: CalendarSessionGate,
}

impl ConsumerLoopContext {
    pub(crate) fn new(
        coordinator: Arc<KafkaStreamSessionCoordinator>,
        subscriptions: Arc<SubscriptionRegistry>,
        shared_sender: Arc<RwLock<Option<EventSender<DataEvent>>>>,
        calendar_gate: CalendarSessionGate,
    ) -> Self {
        Self { coordinator, subscriptions, shared_sender, calendar_gate }
    }

    fn cached_session_bounds(&self) -> Option<(u64, u64)> {
        self.calendar_gate.cached_status()
            .and_then(|s| s.rth_open_ns().zip(s.rth_close_ns()))
            .map(|(o, c)| (o.as_u64(), c.as_u64()))
    }

    async fn validate_bar_rth(&self, bar: &Bar) -> bool {
        let bounds = self.cached_session_bounds();
        let bar_open_ns = UnixNanos::from(compute_rth_bar_open_ns_with_bounds(&bar.bar_type, bar.ts_event.as_u64(), bounds));
        if self.calendar_gate.should_refresh_for_bar_open(bar_open_ns) {
            let at_ts = Some((bar_open_ns.as_u64() / 1_000_000_000) as i64);
            if let Err(e) = self.calendar_gate.refresh_session_status(at_ts).await {
                log::warn!("DataInfra consumer calendar refresh failed for {}: {e}", bar.bar_type);
                return false;
            }
        }
        match self.calendar_gate.is_within_cached_rth(bar_open_ns) {
            Ok(true) => true,
            Ok(false) => { log::warn!("DataInfra consumer dropped non-RTH bar {} at {bar_open_ns}", bar.bar_type); false }
            Err(e) => { log::warn!("DataInfra consumer calendar gate rejected {}: {e}", bar.bar_type); false }
        }
    }

    fn process_synthetic(&self, symbol: &str, bar_ts: i64) {
        let Ok(open_ns) = normalize_epoch_to_unix_nanos(bar_ts, "bar_ts") else { return };
        let Ok(bars) = self.subscriptions.advance_synthetic_watermarks(symbol, open_ns.as_u64().saturating_add(M1_STEP_NS)) else { return };
        for agg_bar in bars {
            let _ = send_event_via_shared_sender(&self.shared_sender, DataEvent::Data(Data::Bar(agg_bar)));
        }
    }

    async fn process_frame(&self, topic: &str, payload: &[u8]) {
        let Ok(outcome) = self.coordinator.process_kafka_message(topic, payload) else {
            log::warn!("DataInfra consumer dropped invalid frame on '{topic}'");
            return;
        };
        match outcome {
            StreamDecodeOutcome::Emitted(ref event) => {
                if let DataInfraStreamEvent::Bar(bar) | DataInfraStreamEvent::UpdatedBar { bar, .. } = event
                    && !self.validate_bar_rth(bar).await
                {
                    return;
                }
                let target = StreamDispatchTarget {
                    subscriptions: &self.subscriptions,
                    shared_sender: &self.shared_sender,
                    buffer_if_unsubscribed: true,
                    session_bounds: self.cached_session_bounds(),
                };
                if let Err(e) = dispatch_stream_event(event, &target) {
                    log::error!("DataInfra consumer failed to dispatch DataEvent: {e}");
                }
            }
            StreamDecodeOutcome::FilteredSynthetic { ref symbol, bar_ts } => self.process_synthetic(symbol, bar_ts),
            _ => {}
        }
    }
}

/// Asynchronous state machine driving Kafka frame polling, RTH gating, and jittered reconnect backoff.
#[derive(Debug)]
pub struct ConsumerRunnerState {
    kafka_source: Arc<dyn KafkaPayloadSource>,
    ctx: ConsumerLoopContext,
    shutdown_rx: watch::Receiver<bool>,
    faulted: bool,
    reconnect_attempt: u32,
    empty_streak: u32,
    reconnect_backoff: JitteredReconnectBackoff,
    idle_yield: JitteredReconnectBackoff,
}

impl ConsumerRunnerState {
    pub(crate) fn spawn(
        kafka_source: Arc<dyn KafkaPayloadSource>,
        ctx: ConsumerLoopContext,
        runtime_handle: &tokio::runtime::Handle,
    ) -> ConsumerTaskHandle {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut runner = Self {
            kafka_source,
            ctx,
            shutdown_rx,
            faulted: false,
            reconnect_attempt: 0,
            empty_streak: 0,
            reconnect_backoff: JitteredReconnectBackoff::default(),
            idle_yield: JitteredReconnectBackoff { base_ms: 5, max_ms: 250 },
        };
        let join_handle = runtime_handle.spawn(async move { runner.run_loop().await; });
        ConsumerTaskHandle { shutdown_tx, join_handle }
    }

    /// Runs the consumer loop until shutdown is signaled.
    pub async fn run_loop(&mut self) {
        while !*self.shutdown_rx.borrow() {
            let started = Instant::now();
            let Some(frame_res) = self.poll_next_or_shutdown().await else { break };
            if !self.handle_frame_result(frame_res, started).await { break; }
        }
        let _ = self.kafka_source.close().await;
    }

    async fn poll_next_or_shutdown(&mut self) -> Option<DataInfraResult<Option<KafkaPayloadFrame>>> {
        let kafka_source = Arc::clone(&self.kafka_source);
        tokio::select! {
            biased;
            _ = self.shutdown_rx.changed() => None,
            res = kafka_source.next_frame() => Some(res),
        }
    }

    async fn handle_frame_result(&mut self, frame_res: DataInfraResult<Option<KafkaPayloadFrame>>, started: Instant) -> bool {
        match frame_res {
            Ok(Some(frame)) => {
                (self.reconnect_attempt, self.empty_streak) = (0, 0);
                if self.faulted { self.ctx.coordinator.notify_connected(); self.faulted = false; }
                self.ctx.process_frame(&frame.topic, &frame.payload).await;
                true
            }
            Ok(None) => self.handle_empty_poll(started).await,
            Err(e) => self.wait_for_reconnect_backoff(&e.to_string()).await,
        }
    }

    async fn handle_empty_poll(&mut self, started: Instant) -> bool {
        self.reconnect_attempt = 0;
        if self.faulted { self.ctx.coordinator.notify_connected(); self.faulted = false; }
        if started.elapsed() >= Duration::from_millis(1) {
            self.empty_streak = 0;
            return true;
        }
        if self.empty_streak == 0 {
            tokio::task::yield_now().await;
            self.empty_streak = 1;
            return true;
        }
        let delay = self.idle_yield.delay_for_attempt(self.empty_streak - 1);
        self.empty_streak = self.empty_streak.saturating_add(1);
        !self.wait_for_shutdown_or_delay(delay).await
    }

    async fn wait_for_reconnect_backoff(&mut self, err_reason: &str) -> bool {
        self.empty_streak = 0;
        if !self.faulted {
            self.ctx.coordinator.notify_fault(err_reason);
            self.faulted = true;
        }
        let delay = self.reconnect_backoff.delay_for_attempt(self.reconnect_attempt);
        self.reconnect_attempt = self.reconnect_attempt.saturating_add(1);
        !self.wait_for_shutdown_or_delay(delay).await
    }

    async fn wait_for_shutdown_or_delay(&mut self, delay: Duration) -> bool {
        tokio::select! {
            _ = self.shutdown_rx.changed() => true,
            () = tokio::time::sleep(delay) => false,
        }
    }
}
