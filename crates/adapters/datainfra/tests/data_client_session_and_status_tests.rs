//! External black-box integration tests for `DataInfraDataClient` RTH `1h`/`4h`/`1d` anchoring,
//! automatic status subscription + drain, mid-bucket warmup, fail-closed calendar checks & Kafka reconnect.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use nautilus_common::{
    clients::DataClient,
    live::sender::EventSender,
    messages::{
        DataEvent,
        data::{SubscribeBars, SubscribeQuotes},
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_datainfra::{
    CalendarSessionGate, CalendarSessionStatus, CalendarTransport, ClickHouseArrowTransport,
    DATAINFRA, DEFAULT_CALENDAR_MARKET, DataInfraConfig, DataInfraDataClient, DataInfraError,
    DataInfraResult, DataInfraStreamEvent, KafkaPayloadFrame, KafkaPayloadSource,
    StreamLifecycleListener, TOPIC_SIP_BARS_1M, TOPIC_SIP_STATUSES,
    data::WarmupCompleteness, parse_datainfra_bar_type, to_instrument_id,
};
use nautilus_model::{
    data::{Bar, Data},
    enums::MarketStatusAction,
    identifiers::{ClientId, Venue},
    types::{Price, Quantity},
};
use tokio::sync::{Mutex, Notify, mpsc};

#[derive(Debug)]
struct DynamicCalendarTransport {
    fail_connect: AtomicBool,
    status: Mutex<CalendarSessionStatus>,
}

impl DynamicCalendarTransport {
    fn rth_2026_05_04() -> Arc<Self> {
        Arc::new(Self {
            fail_connect: AtomicBool::new(false),
            status: Mutex::new(CalendarSessionStatus {
                market: DEFAULT_CALENDAR_MARKET.to_string(),
                queried_at_utc: 1_777_901_400,
                trading_date: "2026-05-04".to_string(),
                is_trading_day: true,
                is_rth_open: true,
                rth_open_utc: 1_777_901_400,
                rth_close_utc: 1_777_924_800,
                is_early_close: false,
                next_rth_open_utc: None,
                source: "ALPACA".to_string(),
            }),
        })
    }

    fn current_mid_rth_today() -> Arc<Self> {
        let now = jiff::Timestamp::now();
        let now_secs = now.as_second();
        let ny_date = now
            .in_tz("America/New_York")
            .expect("NY tz")
            .date()
            .to_string();
        Arc::new(Self {
            fail_connect: AtomicBool::new(false),
            status: Mutex::new(CalendarSessionStatus {
                market: DEFAULT_CALENDAR_MARKET.to_string(),
                queried_at_utc: now_secs,
                trading_date: ny_date,
                is_trading_day: true,
                is_rth_open: true,
                rth_open_utc: now_secs - 600,
                rth_close_utc: now_secs + 3_000,
                is_early_close: false,
                next_rth_open_utc: None,
                source: "ALPACA".to_string(),
            }),
        })
    }
}

#[async_trait]
impl CalendarTransport for DynamicCalendarTransport {
    async fn fetch_session_status(
        &self,
        _market: &str,
        _at_ts_utc: Option<i64>,
    ) -> DataInfraResult<CalendarSessionStatus> {
        if self.fail_connect.load(Ordering::Acquire) {
            return Err(DataInfraError::CalendarGate(
                "calendar-service unavailable".to_string(),
            ));
        }
        Ok(self.status.lock().await.clone())
    }
}

#[derive(Debug)]
struct StubClickHouseTransport {
    fail_queries: AtomicBool,
    calls: AtomicUsize,
}

impl StubClickHouseTransport {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            fail_queries: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl ClickHouseArrowTransport for StubClickHouseTransport {
    async fn query_arrow_stream(
        &self,
        _sql: &str,
        _params: &[(String, String)],
    ) -> DataInfraResult<Bytes> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_queries.load(Ordering::Acquire) {
            return Err(DataInfraError::Transport(
                "clickhouse warmup failed".to_string(),
            ));
        }
        Ok(Bytes::new())
    }

    async fn fetch_bars(&self, _req: &nautilus_datainfra::BarsQueryRequest) -> DataInfraResult<Vec<Bar>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_queries.load(Ordering::Acquire) {
            return Err(DataInfraError::Transport(
                "clickhouse warmup failed".to_string(),
            ));
        }
        Ok(Vec::new())
    }

    fn database(&self) -> &str {
        "quant"
    }
}

#[derive(Debug, Default)]
struct RecordingListener {
    connected: AtomicUsize,
    reconnected: AtomicUsize,
    faults: AtomicUsize,
}

impl StreamLifecycleListener for RecordingListener {
    fn on_stream_connected(&self, _endpoint: &str) {
        self.connected.fetch_add(1, Ordering::SeqCst);
    }
    fn on_stream_disconnected(&self, _endpoint: &str, _reason: &str) {}
    fn on_stream_reconnected(&self, _endpoint: &str, _attempt: u32) {
        self.reconnected.fetch_add(1, Ordering::SeqCst);
    }
    fn on_stream_fault(&self, _endpoint: &str, _reason: &str) {
        self.faults.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct DeterministicKafkaSource {
    tx: mpsc::UnboundedSender<DataInfraResult<KafkaPayloadFrame>>,
    rx: Mutex<mpsc::UnboundedReceiver<DataInfraResult<KafkaPayloadFrame>>>,
    in_flight: AtomicBool,
    pushed: AtomicUsize,
    processed: AtomicUsize,
    idle_notify: Notify,
}

impl DeterministicKafkaSource {
    fn new() -> Arc<Self> {
        let (tx, rx) = mpsc::unbounded_channel();
        Arc::new(Self {
            tx,
            rx: Mutex::new(rx),
            in_flight: AtomicBool::new(false),
            pushed: AtomicUsize::new(0),
            processed: AtomicUsize::new(0),
            idle_notify: Notify::new(),
        })
    }

    async fn push_and_wait(&self, item: DataInfraResult<KafkaPayloadFrame>) {
        let target = self.pushed.fetch_add(1, Ordering::SeqCst) + 1;
        self.tx.send(item).expect("send item to deterministic kafka source");
        tokio::time::timeout(Duration::from_secs(3), async {
            while self.processed.load(Ordering::Acquire) < target {
                self.idle_notify.notified().await;
            }
        })
        .await
        .expect("timed out waiting for consumer_loop step");
    }

    async fn push_frame(&self, topic: &str, payload: Vec<u8>) {
        self.push_and_wait(Ok(KafkaPayloadFrame {
            topic: topic.to_string(),
            payload,
        }))
        .await;
    }
}

#[async_trait]
impl KafkaPayloadSource for DeterministicKafkaSource {
    async fn next_frame(&self) -> DataInfraResult<Option<KafkaPayloadFrame>> {
        if self.in_flight.swap(false, Ordering::AcqRel) {
            self.processed.fetch_add(1, Ordering::Release);
            self.idle_notify.notify_waiters();
        }
        let mut guard = self.rx.lock().await;
        match guard.recv().await {
            Some(Ok(frame)) => {
                self.in_flight.store(true, Ordering::Release);
                Ok(Some(frame))
            }
            Some(Err(err)) => {
                self.in_flight.store(true, Ordering::Release);
                Err(err)
            }
            None => std::future::pending().await,
        }
    }
}

fn make_1m_json(bar_ts: i64, open: f64, high: f64, low: f64, close: f64, vol: f64) -> Vec<u8> {
    format!(
        r#"{{"schema_version":1,"symbol":"AAPL","timeframe":"1m","bar_ts":{bar_ts},"open":{open:.2},"high":{high:.2},"low":{low:.2},"close":{close:.2},"volume":{vol:.1},"version":1,"is_synthetic":false,"is_correction":false,"is_suspect_spike":false,"session":"REGULAR","provider":"alpaca_sip","source_ts_ms":{0},"ingest_ts_ms":{0}}}"#,
        (bar_ts + 60) * 1000
    )
    .into_bytes()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_live_bar_rollup_1h_4h_1d_rth_0930_et_session_anchoring_via_kafka_stream() {
    // 2026-05-04 (EDT): 09:30=1_777_901_400, 10:30=1_777_905_000, 13:30=1_777_915_800, 16:00=1_777_924_800
    let kafka_source = DeterministicKafkaSource::new();
    let (tx, mut rx) = mpsc::unbounded_channel::<DataEvent>();
    let mut client = DataInfraDataClient::builder(
        ClientId::from(DATAINFRA),
        DataInfraConfig {
            default_venue: "ALPACA".to_string(),
            ..DataInfraConfig::default()
        },
    )
    .clickhouse_transport(StubClickHouseTransport::new())
    .calendar_gate(CalendarSessionGate::new(
        DEFAULT_CALENDAR_MARKET,
        DynamicCalendarTransport::rth_2026_05_04(),
    ))
    .kafka_source(Arc::clone(&kafka_source) as Arc<dyn KafkaPayloadSource>)
    .data_sender(EventSender::from(tx))
    .lifecycle_listener(Arc::new(RecordingListener::default()))
    .build()
    .expect("create DataInfraDataClient");
    client.connect().await.expect("connect with RTH calendar");

    let aapl_1h = parse_datainfra_bar_type("AAPL", "ALPACA", "1h").unwrap();
    let aapl_4h = parse_datainfra_bar_type("AAPL", "ALPACA", "4h").unwrap();
    let aapl_1d = parse_datainfra_bar_type("AAPL", "ALPACA", "1d").unwrap();
    client
        .subscribe_bars(SubscribeBars::new(
            vec![aapl_1h, aapl_4h, aapl_1d],
            Some(ClientId::from(DATAINFRA)),
            Some(Venue::from("ALPACA")),
            UUID4::new(),
            UnixNanos::from(1_u64),
            None,
            None,
        ))
        .unwrap();

    // 09:30 ET & 09:59 ET (close 10:00 ET): must NOT flush 1h bar at 10:00 ET
    kafka_source
        .push_frame(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_901_400, 180.00, 181.00, 179.50, 180.50, 5_000.0),
        )
        .await;
    kafka_source
        .push_frame(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_903_140, 180.50, 182.00, 180.20, 181.75, 6_000.0),
        )
        .await;
    assert!(
        rx.try_recv().is_err(),
        "1h bar anchored to 09:30 ET must NOT flush at 10:00 ET"
    );

    // 10:29 ET (`1_777_904_940`, close = 10:30 ET = `1_777_905_000`): flushes `09:30..10:30 ET` 1h bar
    kafka_source
        .push_frame(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_904_940, 181.75, 183.00, 181.50, 182.50, 7_000.0),
        )
        .await;
    let DataEvent::Data(Data::Bar(bar_1h)) =
        rx.try_recv().expect("expected 09:30..10:30 ET 1h bar")
    else {
        panic!("expected 1h Bar");
    };
    assert_eq!(bar_1h.bar_type, aapl_1h);
    assert_eq!(bar_1h.open, Price::new(180.00, 2));
    assert_eq!(bar_1h.high, Price::new(183.00, 2));
    assert_eq!(bar_1h.low, Price::new(179.50, 2));
    assert_eq!(bar_1h.close, Price::new(182.50, 2));
    assert_eq!(bar_1h.volume, Quantity::new(18_000.0, 0));
    assert_eq!(bar_1h.ts_event, UnixNanos::from(1_777_905_000_000_000_000_u64));
    assert!(rx.try_recv().is_err());

    // 13:29 ET (`1_777_915_740`, close = 13:30 ET): flushes `12:30..13:30 ET` 1h & `09:30..13:30 ET` 4h
    kafka_source
        .push_frame(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_915_740, 182.50, 184.00, 182.00, 183.90, 10_000.0),
        )
        .await;
    let mut emitted_at_1330 = Vec::new();
    while let Ok(DataEvent::Data(Data::Bar(b))) = rx.try_recv() {
        emitted_at_1330.push(b);
    }
    assert_eq!(emitted_at_1330.len(), 2);
    let bar_4h = emitted_at_1330
        .iter()
        .find(|b| b.bar_type == aapl_4h)
        .expect("09:30..13:30 ET 4h bar emitted at 13:30 ET");
    assert_eq!(bar_4h.open, Price::new(180.00, 2));
    assert_eq!(bar_4h.high, Price::new(184.00, 2));
    assert_eq!(bar_4h.low, Price::new(179.50, 2));
    assert_eq!(bar_4h.close, Price::new(183.90, 2));
    assert_eq!(bar_4h.volume, Quantity::new(28_000.0, 0));
    assert_eq!(bar_4h.ts_event, UnixNanos::from(1_777_915_800_000_000_000_u64));

    // 15:59 ET (`1_777_924_740`, close = 16:00 ET): flushes final `15:30..16:00` 1h, `13:30..16:00` 4h & `09:30..16:00` 1d!
    kafka_source
        .push_frame(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_924_740, 183.90, 185.20, 183.50, 185.00, 12_000.0),
        )
        .await;
    let mut emitted_at_1600 = Vec::new();
    while let Ok(DataEvent::Data(Data::Bar(b))) = rx.try_recv() {
        emitted_at_1600.push(b);
    }
    assert_eq!(emitted_at_1600.len(), 3);
    let bar_1d = emitted_at_1600
        .iter()
        .find(|b| b.bar_type == aapl_1d)
        .expect("09:30..16:00 ET 1d bar emitted at 16:00 ET");
    assert_eq!(bar_1d.open, Price::new(180.00, 2));
    assert_eq!(bar_1d.high, Price::new(185.20, 2));
    assert_eq!(bar_1d.low, Price::new(179.50, 2));
    assert_eq!(bar_1d.close, Price::new(185.00, 2));
    assert_eq!(bar_1d.volume, Quantity::new(40_000.0, 0));
    assert_eq!(bar_1d.ts_event, UnixNanos::from(1_777_924_800_000_000_000_u64));

    client.disconnect().await.expect("disconnect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_subscribe_bars_and_subscribe_quotes_automatically_register_instrument_status_via_stream() {
    let kafka_source = DeterministicKafkaSource::new();
    let (tx, mut rx) = mpsc::unbounded_channel::<DataEvent>();
    let mut client = DataInfraDataClient::builder(
        ClientId::from(DATAINFRA),
        DataInfraConfig {
            default_venue: "ALPACA".to_string(),
            ..DataInfraConfig::default()
        },
    )
    .clickhouse_transport(StubClickHouseTransport::new())
    .calendar_gate(CalendarSessionGate::new(
        DEFAULT_CALENDAR_MARKET,
        DynamicCalendarTransport::rth_2026_05_04(),
    ))
    .kafka_source(Arc::clone(&kafka_source) as Arc<dyn KafkaPayloadSource>)
    .data_sender(EventSender::from(tx))
    .lifecycle_listener(Arc::new(RecordingListener::default()))
    .build()
    .expect("create DataInfraDataClient");
    client.connect().await.expect("connect with RTH calendar");

    let aapl_id = to_instrument_id("AAPL", "ALPACA").unwrap();
    let nvda_id = to_instrument_id("NVDA", "ALPACA").unwrap();
    let aapl_15m = parse_datainfra_bar_type("AAPL", "ALPACA", "15m").unwrap();
    assert!(client.subscribed_statuses().is_empty());

    // 1. `subscribe_bars` auto-registers `AAPL.ALPACA` status & delivers halt status from Kafka stream
    client
        .subscribe_bars(SubscribeBars::new(
            vec![aapl_15m],
            Some(ClientId::from(DATAINFRA)),
            Some(Venue::from("ALPACA")),
            UUID4::new(),
            UnixNanos::from(1_u64),
            None,
            None,
        ))
        .expect("subscribe_bars AAPL");
    assert!(client.subscribed_statuses().contains(&aapl_id));

    kafka_source
        .push_frame(
            TOPIC_SIP_STATUSES,
            br#"{"schema_version":1,"symbol":"AAPL","status_ts_ms":1777903200000,"ingest_ts_ms":1777903200005,"state":"HALTED","reason_code":"LULD_PAUSE","provider":"alpaca_sip"}"#.to_vec(),
        )
        .await;

    let evt_aapl = rx
        .try_recv()
        .expect("AAPL halt status must be emitted after subscribe_bars");
    let DataEvent::InstrumentStatus(status_aapl) = evt_aapl else {
        panic!("expected DataEvent::InstrumentStatus, got {evt_aapl:?}");
    };
    assert_eq!(status_aapl.instrument_id, aapl_id);
    assert_eq!(status_aapl.action, MarketStatusAction::Halt);
    assert_eq!(status_aapl.is_trading, Some(false));

    // 2. Receive NVDA status BEFORE `subscribe_quotes`: consumer_loop buffers it; `subscribe_quotes` drains it!
    kafka_source
        .push_frame(
            TOPIC_SIP_STATUSES,
            br#"{"schema_version":1,"symbol":"NVDA","status_ts_ms":1777903205000,"ingest_ts_ms":1777903205005,"state":"LULD_PAUSE","reason_code":"LULD_T5","provider":"alpaca_sip"}"#.to_vec(),
        )
        .await;
    assert!(rx.try_recv().is_err());

    client
        .subscribe_quotes(SubscribeQuotes::new(
            vec![nvda_id],
            Some(ClientId::from(DATAINFRA)),
            Some(Venue::from("ALPACA")),
            UUID4::new(),
            UnixNanos::from(2_u64),
            None,
            None,
        ))
        .expect("subscribe_quotes NVDA");
    assert!(client.subscribed_statuses().contains(&nvda_id));

    let evt_nvda = rx
        .try_recv()
        .expect("buffered NVDA halt status must be drained upon subscribe_quotes");
    let DataEvent::InstrumentStatus(status_nvda) = evt_nvda else {
        panic!("expected DataEvent::InstrumentStatus, got {evt_nvda:?}");
    };
    assert_eq!(status_nvda.instrument_id, nvda_id);
    assert_eq!(status_nvda.action, MarketStatusAction::Pause);

    client.disconnect().await.expect("disconnect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_connect_fail_closed_on_calendar_error_rth_rejection_mid_bucket_warmup_and_kafka_reconnect() {
    // 1. `DataInfraDataClient::new(...)` fails closed when :8012 calendar-service is unreachable
    let mut cfg_bad = DataInfraConfig::default();
    cfg_bad.calendar_service_url = "http://127.0.0.1:9".to_string();
    let mut bad_client =
        DataInfraDataClient::new(ClientId::from(DATAINFRA), cfg_bad).expect("create client");
    assert!(bad_client.connect().await.is_err());
    assert!(!bad_client.is_connected());
    assert!(!bad_client.is_consumer_task_running());

    // 2. Non-RTH live bar rejection on `forward_stream_event` + consumer_loop drop + Kafka reconnect
    let kafka_source = DeterministicKafkaSource::new();
    let cal_transport = DynamicCalendarTransport::rth_2026_05_04();
    let listener = Arc::new(RecordingListener::default());
    let (tx, mut rx) = mpsc::unbounded_channel::<DataEvent>();
    let mut client = DataInfraDataClient::builder(
        ClientId::from(DATAINFRA),
        DataInfraConfig {
            default_venue: "ALPACA".to_string(),
            ..DataInfraConfig::default()
        },
    )
    .clickhouse_transport(StubClickHouseTransport::new())
    .calendar_gate(CalendarSessionGate::new(
        DEFAULT_CALENDAR_MARKET,
        Arc::clone(&cal_transport) as Arc<dyn CalendarTransport>,
    ))
    .kafka_source(Arc::clone(&kafka_source) as Arc<dyn KafkaPayloadSource>)
    .data_sender(EventSender::from(tx))
    .lifecycle_listener(Arc::clone(&listener) as Arc<dyn StreamLifecycleListener>)
    .build()
    .expect("create DataInfraDataClient");
    client.connect().await.expect("connect");

    let aapl_1m = parse_datainfra_bar_type("AAPL", "ALPACA", "1m").unwrap();
    client
        .subscribe_bars(SubscribeBars::new(
            vec![aapl_1m],
            Some(ClientId::from(DATAINFRA)),
            Some(Venue::from("ALPACA")),
            UUID4::new(),
            UnixNanos::from(1_u64),
            None,
            None,
        ))
        .unwrap();

    // 08:00 ET (`1_777_896_000`, close `1_777_896_060`) is pre-market -> rejected by `forward_stream_event`
    let non_rth_bar = Bar::new(
        aapl_1m,
        Price::new(180.0, 2),
        Price::new(181.0, 2),
        Price::new(179.5, 2),
        Price::new(180.5, 2),
        Quantity::new(1_000.0, 0),
        UnixNanos::from(1_777_896_060_000_000_000_u64),
        UnixNanos::from(1_777_896_060_000_000_000_u64),
    );
    let err = client
        .forward_stream_event(&DataInfraStreamEvent::Bar(non_rth_bar))
        .expect_err("non-RTH bar must fail CalendarGate");
    assert!(matches!(err, DataInfraError::CalendarGate(_)));

    // Kafka stream fault triggers `on_stream_fault`, then recovers on subsequent valid RTH bar
    assert!(listener.connected.load(Ordering::Acquire) >= 1);
    kafka_source
        .push_and_wait(Err(DataInfraError::Transport("simulated broker EOF".to_string())))
        .await;
    assert!(listener.faults.load(Ordering::Acquire) >= 1);
    kafka_source
        .push_frame(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_903_200, 185.00, 185.50, 184.90, 185.20, 5_000.0),
        )
        .await;
    let recovered_evt = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for recovered bar")
        .expect("recovered DataEvent");
    assert!(matches!(recovered_evt, DataEvent::Data(Data::Bar(_))));
    assert!(listener.reconnected.load(Ordering::Acquire) >= 1);
    client.disconnect().await.expect("disconnect");

    // 3. Mid-bucket ClickHouse 1m warmup completeness (`Complete` vs `IncompleteClickHouseError`)
    let ch = StubClickHouseTransport::new();
    let (tx2, _rx2) = mpsc::unbounded_channel::<DataEvent>();
    let mut warmup_client = DataInfraDataClient::builder(
        ClientId::from(DATAINFRA),
        DataInfraConfig {
            default_venue: "ALPACA".to_string(),
            ..DataInfraConfig::default()
        },
    )
    .clickhouse_transport(Arc::clone(&ch) as Arc<dyn ClickHouseArrowTransport>)
    .calendar_gate(CalendarSessionGate::new(
        DEFAULT_CALENDAR_MARKET,
        DynamicCalendarTransport::current_mid_rth_today(),
    ))
    .kafka_source(DeterministicKafkaSource::new())
    .data_sender(EventSender::from(tx2))
    .lifecycle_listener(Arc::new(RecordingListener::default()))
    .build()
    .expect("create warmup client");
    warmup_client.connect().await.expect("connect warmup client");

    let aapl_1d = parse_datainfra_bar_type("AAPL", "ALPACA", "1d").unwrap();
    warmup_client
        .subscribe_bars(SubscribeBars::new(
            vec![aapl_1d],
            Some(ClientId::from(DATAINFRA)),
            Some(Venue::from("ALPACA")),
            UUID4::new(),
            UnixNanos::from(1_u64),
            None,
            None,
        ))
        .expect("subscribe 1d ok");
    assert_eq!(warmup_client.warmup_completeness(), WarmupCompleteness::Complete);
    assert!(!warmup_client.is_warmup_degraded());
    assert!(ch.calls.load(Ordering::Acquire) >= 1);

    ch.fail_queries.store(true, Ordering::Release);
    let nvda_1d = parse_datainfra_bar_type("NVDA", "ALPACA", "1d").unwrap();
    warmup_client
        .subscribe_bars(SubscribeBars::new(
            vec![nvda_1d],
            Some(ClientId::from(DATAINFRA)),
            Some(Venue::from("ALPACA")),
            UUID4::new(),
            UnixNanos::from(2_u64),
            None,
            None,
        ))
        .expect("subscribe 1d degraded");
    assert_eq!(
        warmup_client.bar_warmup_completeness(&nvda_1d),
        WarmupCompleteness::IncompleteClickHouseError
    );
    assert_eq!(
        warmup_client.warmup_completeness(),
        WarmupCompleteness::IncompleteClickHouseError
    );
    assert!(warmup_client.is_warmup_degraded());
    warmup_client.disconnect().await.expect("disconnect warmup");
}
