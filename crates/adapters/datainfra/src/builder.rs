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

//! Fail-Closed builder for [`DataInfraDataClient`].
//!
//! Preserves unconditional calendar validation on `connect()` with zero bypass switches.

use std::sync::Arc;

use nautilus_common::{
    live::{runner::try_get_data_event_sender, runtime::get_runtime, sender::EventSender},
    messages::DataEvent,
};
use nautilus_model::identifiers::{ClientId, Venue};
use parking_lot::RwLock;

use crate::{
    calendar::CalendarSessionGate,
    calendar_refresh::CalendarRefreshDispatcher,
    clickhouse::{ClickHouseArrowTransport, HttpClickHouseArrowTransport},
    config::{DataInfraConfig, StreamFaultCallback},
    consumer::TracingStreamLifecycleListener,
    data::{DataInfraClientParts, DataInfraDataClient},
    error::DataInfraResult,
    kafka::{KafkaPayloadSource, TcpKafkaPayloadSource},
    stream::{
        CanonicalStreamDecoder, DEFAULT_DECODER_PRICE_PRECISION, DEFAULT_DECODER_SIZE_PRECISION,
        DEFAULT_VERSION_TRACKER_CAPACITY, FaultEscalatingStreamListener,
        KafkaStreamSessionCoordinator, StreamLifecycleListener,
    },
};

/// Builder for assembling a [`DataInfraDataClient`] with optional transport overrides.
///
/// Calendar session validation on `connect()` is unconditional and fail-closed.
#[derive(Debug)]
pub struct DataInfraClientBuilder {
    client_id: ClientId,
    config: DataInfraConfig,
    clickhouse_transport: Option<Arc<dyn ClickHouseArrowTransport>>,
    calendar_gate: Option<CalendarSessionGate>,
    kafka_source: Option<Arc<dyn KafkaPayloadSource>>,
    data_sender: Option<EventSender<DataEvent>>,
    lifecycle_listener: Option<Arc<dyn StreamLifecycleListener>>,
}

impl DataInfraClientBuilder {
    /// Creates a new [`DataInfraClientBuilder`] for `client_id` and `config`.
    #[must_use]
    pub fn new(client_id: ClientId, config: DataInfraConfig) -> Self {
        Self {
            client_id,
            config,
            clickhouse_transport: None,
            calendar_gate: None,
            kafka_source: None,
            data_sender: None,
            lifecycle_listener: None,
        }
    }

    /// Overrides the ClickHouse Arrow HTTP transport.
    #[must_use]
    pub fn clickhouse_transport(mut self, transport: Arc<dyn ClickHouseArrowTransport>) -> Self {
        self.clickhouse_transport = Some(transport);
        self
    }

    /// Overrides the [`CalendarSessionGate`] used for RTH session validation.
    #[must_use]
    pub fn calendar_gate(mut self, gate: CalendarSessionGate) -> Self {
        self.calendar_gate = Some(gate);
        self
    }

    /// Overrides the [`KafkaPayloadSource`] consumed by the background stream task.
    #[must_use]
    pub fn kafka_source(mut self, source: Arc<dyn KafkaPayloadSource>) -> Self {
        self.kafka_source = Some(source);
        self
    }

    /// Overrides the `DataEvent` channel sender toward `DataEngine`.
    #[must_use]
    pub fn data_sender(mut self, sender: EventSender<DataEvent>) -> Self {
        self.data_sender = Some(sender);
        self
    }

    /// Overrides the [`StreamLifecycleListener`] notified on Kafka stream transitions.
    #[must_use]
    pub fn lifecycle_listener(mut self, listener: Arc<dyn StreamLifecycleListener>) -> Self {
        self.lifecycle_listener = Some(listener);
        self
    }

    /// Validates configuration and constructs a [`DataInfraDataClient`].
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::DataInfraError`] if `config.validate()` or default transport
    /// initialization fails.
    pub fn build(self) -> DataInfraResult<DataInfraDataClient> {
        self.config.validate()?;
        let clickhouse_transport = match self.clickhouse_transport {
            Some(t) => t,
            None => Arc::new(HttpClickHouseArrowTransport::new(self.config.clone())?),
        };
        let calendar_gate = match self.calendar_gate {
            Some(g) => g,
            None => CalendarSessionGate::from_config(&self.config)?,
        };
        let kafka_source = match self.kafka_source {
            Some(s) => s,
            None => Arc::new(TcpKafkaPayloadSource::from_config(&self.config)?),
        };
        let lifecycle_listener = self
            .lifecycle_listener
            .unwrap_or_else(|| default_lifecycle_listener(&self.config));
        let data_sender = self.data_sender.or_else(try_get_data_event_sender);

        let venue = Venue::from(self.config.default_venue.as_str());
        let decoder = CanonicalStreamDecoder::new(
            &self.config.default_venue,
            DEFAULT_DECODER_PRICE_PRECISION,
            DEFAULT_DECODER_SIZE_PRECISION,
            DEFAULT_VERSION_TRACKER_CAPACITY,
        );
        let coordinator = Arc::new(KafkaStreamSessionCoordinator::new(
            self.config.kafka_brokers.join(","),
            decoder,
            lifecycle_listener,
        ));
        let runtime_handle =
            tokio::runtime::Handle::try_current().unwrap_or_else(|_| get_runtime().handle().clone());
        let calendar_refresh =
            CalendarRefreshDispatcher::spawn(calendar_gate.clone(), runtime_handle);
        let shared_sender = Arc::new(RwLock::new(data_sender.clone()));

        Ok(DataInfraDataClient::from_builder_parts(DataInfraClientParts {
            client_id: self.client_id,
            venue,
            config: self.config,
            clickhouse_transport,
            calendar_gate,
            calendar_refresh,
            kafka_source,
            coordinator,
            data_sender,
            shared_sender,
        }))
    }
}

fn default_lifecycle_listener(config: &DataInfraConfig) -> Arc<dyn StreamLifecycleListener> {
    if config.stream_fault_callback.is_none() && config.stream_recovery_callback.is_none() {
        return Arc::new(TracingStreamLifecycleListener);
    }
    let fault_cb = config
        .stream_fault_callback
        .clone()
        .unwrap_or_else(StreamFaultCallback::noop);
    let mut listener = FaultEscalatingStreamListener::new(fault_cb);
    if let Some(ref recovery_cb) = config.stream_recovery_callback {
        listener = listener.with_recovery(recovery_cb.clone());
    }
    Arc::new(listener)
}
