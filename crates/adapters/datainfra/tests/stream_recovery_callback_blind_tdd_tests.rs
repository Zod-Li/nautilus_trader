// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
// -------------------------------------------------------------------------------------------------

//! Blind TDD contract verification for Defect A in `nautilus-datainfra`:
//! - `DataInfraConfig.stream_recovery_callback: Option<StreamRecoveryCallback>`
//! - `StreamRecoveryCallback::noop()`, `StreamRecoveryCallback::dispatch(&self, endpoint)`
//! - `StreamFaultCallback::noop()`
//! - `FaultEscalatingStreamListener::new(fault_callback).with_recovery(recovery_callback)`:
//!   `on_stream_fault(endpoint, reason)` invokes `fault_callback`;
//!   `on_stream_reconnected(endpoint, attempt)` invokes `recovery_callback` passing `endpoint`.

#![allow(linker_messages)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use nautilus_common::{clients::DataClient, live::sender::EventSender, messages::DataEvent};
use nautilus_datainfra::{
    CalendarSessionGate, CalendarSessionStatus, CalendarTransport, DATAINFRA,
    DEFAULT_CALENDAR_MARKET, DataInfraConfig, DataInfraDataClient, DataInfraError, DataInfraResult,
    HttpClickHouseArrowTransport, KafkaPayloadFrame, KafkaPayloadSource, StreamLifecycleListener,
    TOPIC_SIP_BARS_1M,
    config::{StreamFaultCallback, StreamRecoveryCallback},
    stream::FaultEscalatingStreamListener,
};
use nautilus_model::identifiers::ClientId;
use parking_lot::Mutex;

#[test]
fn test_defect_a_stream_recovery_and_fault_callback_noop_and_config_field() {
    let fault_noop = StreamFaultCallback::noop();
    (fault_noop.0)("127.0.0.1:9092", "simulated fault");

    let rec_noop = StreamRecoveryCallback::noop();
    rec_noop.dispatch("127.0.0.1:9092");

    let mut cfg = DataInfraConfig::new_checked(
        "http://127.0.0.1:8123",
        "market_data",
        2_000,
        1,
        vec!["127.0.0.1:9092".to_string()],
        "nautilus-datainfra-defecta-cfg",
        "http://127.0.0.1:8012",
        "ALPACA",
    )
    .expect("valid DataInfraConfig");
    assert!(
        cfg.stream_recovery_callback.is_none(),
        "stream_recovery_callback must default to None"
    );

    let (tx_ep, rx_ep) = std::sync::mpsc::channel::<String>();
    let rec_cb = StreamRecoveryCallback(Arc::new(move |ep: &str| {
        let _ = tx_ep.send(ep.to_string());
    }));
    rec_cb.dispatch("kafka-broker-1:9092");
    assert_eq!(
        rx_ep
            .recv_timeout(Duration::from_secs(2))
            .expect("StreamRecoveryCallback::dispatch must deliver endpoint"),
        "kafka-broker-1:9092"
    );

    cfg.stream_recovery_callback = Some(rec_cb);
    assert!(cfg.stream_recovery_callback.is_some());
    cfg.stream_recovery_callback
        .as_ref()
        .unwrap()
        .dispatch("kafka-broker-2:9092");
    assert_eq!(
        rx_ep
            .recv_timeout(Duration::from_secs(2))
            .expect("second dispatch must deliver endpoint"),
        "kafka-broker-2:9092"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_defect_a_fault_escalating_stream_listener_with_recovery_dispatches_fault_and_reconnected()
{
    let faults: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let recoveries: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let fault_notify = Arc::new(tokio::sync::Notify::new());
    let rec_notify = Arc::new(tokio::sync::Notify::new());

    let faults_cb = Arc::clone(&faults);
    let fault_notify_cb = Arc::clone(&fault_notify);
    let fault_cb = StreamFaultCallback(Arc::new(move |ep, rsn| {
        faults_cb.lock().push((ep.to_string(), rsn.to_string()));
        fault_notify_cb.notify_waiters();
    }));

    let recoveries_cb = Arc::clone(&recoveries);
    let rec_notify_cb = Arc::clone(&rec_notify);
    let rec_cb = StreamRecoveryCallback(Arc::new(move |ep| {
        recoveries_cb.lock().push(ep.to_string());
        rec_notify_cb.notify_waiters();
    }));

    let listener = FaultEscalatingStreamListener::new(fault_cb).with_recovery(rec_cb);

    // 1. Cold connect & clean disconnect do NOT trigger either fault or recovery callbacks.
    listener.on_stream_connected("10.0.0.12:9092");
    listener.on_stream_disconnected("10.0.0.12:9092", "clean shutdown");
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(faults.lock().is_empty());
    assert!(recoveries.lock().is_empty());

    // 2. on_stream_fault triggers fault_callback ONLY.
    listener.on_stream_fault("10.0.0.12:9092", "broker connection reset");
    tokio::time::timeout(Duration::from_secs(2), async {
        while faults.lock().is_empty() {
            fault_notify.notified().await;
        }
    })
    .await
    .expect("fault_callback must fire on on_stream_fault");
    assert_eq!(
        faults.lock().as_slice(),
        &[(
            "10.0.0.12:9092".to_string(),
            "broker connection reset".to_string()
        )]
    );
    assert!(
        recoveries.lock().is_empty(),
        "on_stream_fault must not trigger recovery_callback"
    );

    // 3. on_stream_reconnected triggers recovery_callback with exact endpoint ONLY.
    listener.on_stream_reconnected("10.0.0.12:9092", 2);
    tokio::time::timeout(Duration::from_secs(2), async {
        while recoveries.lock().is_empty() {
            rec_notify.notified().await;
        }
    })
    .await
    .expect("recovery_callback must fire on on_stream_reconnected");
    assert_eq!(
        recoveries.lock().as_slice(),
        &["10.0.0.12:9092".to_string()]
    );
    assert_eq!(
        faults.lock().len(),
        1,
        "on_stream_reconnected must not emit an extra fault_callback"
    );
}

#[derive(Debug)]
struct StaticOpenRthCalendar;

#[async_trait]
impl CalendarTransport for StaticOpenRthCalendar {
    async fn fetch_session_status(
        &self,
        _market: &str,
        _at_ts_utc: Option<i64>,
    ) -> DataInfraResult<CalendarSessionStatus> {
        Ok(CalendarSessionStatus {
            market: DEFAULT_CALENDAR_MARKET.to_string(),
            queried_at_utc: 1_777_900_000,
            trading_date: "2026-05-04".to_string(),
            is_trading_day: true,
            is_rth_open: true,
            rth_open_utc: 1_777_896_600,
            rth_close_utc: 1_777_920_000,
            is_early_close: false,
            next_rth_open_utc: Some(1_777_983_000),
            source: "ALPACA".to_string(),
        })
    }
}

#[derive(Debug)]
struct FaultThenRecoverKafkaSource {
    polls: AtomicUsize,
}

#[async_trait]
impl KafkaPayloadSource for FaultThenRecoverKafkaSource {
    async fn next_frame(&self) -> DataInfraResult<Option<KafkaPayloadFrame>> {
        let idx = self.polls.fetch_add(1, Ordering::SeqCst);
        match idx {
            0 => Err(DataInfraError::Transport(
                "simulated transient kafka broker EOF".to_string(),
            )),
            1 => Ok(Some(KafkaPayloadFrame {
                topic: TOPIC_SIP_BARS_1M.to_string(),
                payload: br#"{"schema_version":1,"symbol":"AAPL","timeframe":"1m","bar_ts":1777900020,"open":200.0,"high":201.0,"low":199.5,"close":200.5,"volume":1200.0,"vwap":200.25,"trade_count":15,"version":1,"is_synthetic":false,"is_correction":false,"is_suspect_spike":false,"session":"REGULAR","provider":"alpaca_sip","source_ts_ms":1777900080000,"ingest_ts_ms":1777900080000}"#.to_vec(),
            })),
            _ => std::future::pending().await,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_defect_a_datainfra_client_builder_wires_stream_recovery_callback_end_to_end() {
    let mut cfg = DataInfraConfig::new_checked(
        "http://127.0.0.1:9",
        "market_data",
        2_000,
        0,
        vec!["127.0.0.1:19092".to_string()],
        "nautilus-datainfra-defecta-e2e",
        "http://127.0.0.1:8012",
        "ALPACA",
    )
    .expect("valid DataInfraConfig");

    let fault_events: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let recovery_events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let rec_notify = Arc::new(tokio::sync::Notify::new());

    let fault_events_cb = Arc::clone(&fault_events);
    cfg.stream_fault_callback = Some(StreamFaultCallback(Arc::new(move |ep, rsn| {
        fault_events_cb
            .lock()
            .push((ep.to_string(), rsn.to_string()));
    })));

    let recovery_events_cb = Arc::clone(&recovery_events);
    let rec_notify_cb = Arc::clone(&rec_notify);
    cfg.stream_recovery_callback = Some(StreamRecoveryCallback(Arc::new(move |ep| {
        recovery_events_cb.lock().push(ep.to_string());
        rec_notify_cb.notify_waiters();
    })));

    let transport = Arc::new(HttpClickHouseArrowTransport::new(cfg.clone()).unwrap());
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
    let cal_gate = CalendarSessionGate::new(DEFAULT_CALENDAR_MARKET, Arc::new(StaticOpenRthCalendar));

    let mut client = DataInfraDataClient::builder(ClientId::from(DATAINFRA), cfg)
        .clickhouse_transport(transport)
        .calendar_gate(cal_gate)
        .kafka_source(Arc::new(FaultThenRecoverKafkaSource {
            polls: AtomicUsize::new(0),
        }))
        .data_sender(EventSender::from(tx))
        .build()
        .expect("build DataInfraDataClient with default FaultEscalatingStreamListener");

    client.connect().await.expect("connect DataInfraDataClient");

    tokio::time::timeout(Duration::from_secs(5), async {
        while recovery_events.lock().is_empty() {
            rec_notify.notified().await;
        }
    })
    .await
    .expect("stream_recovery_callback must fire after transient Kafka fault recovers");

    client.disconnect().await.expect("disconnect");

    assert_eq!(
        fault_events.lock().len(),
        1,
        "expected 1 fault callback before recovery"
    );
    assert_eq!(fault_events.lock()[0].0, "127.0.0.1:19092");
    assert_eq!(
        recovery_events.lock().as_slice(),
        &["127.0.0.1:19092".to_string()],
        "stream_recovery_callback must receive exact Kafka endpoint on reconnect"
    );
}
