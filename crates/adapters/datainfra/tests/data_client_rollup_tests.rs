//! External black-box integration tests for `DataInfraDataClient` live `1m -> N` bar rollup,
//! synthetic watermark flushing, and `UpdatedBar` revision propagation via public traits.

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
    messages::{DataEvent, data::SubscribeBars},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_datainfra::{
    CalendarSessionGate, CalendarSessionStatus, CalendarTransport, ClickHouseArrowTransport,
    DATAINFRA, DEFAULT_CALENDAR_MARKET, DataInfraConfig, DataInfraDataClient, DataInfraResult,
    KafkaPayloadFrame, KafkaPayloadSource, StreamLifecycleListener, TOPIC_SIP_BARS_1M,
    parse_datainfra_bar_type,
};
use nautilus_model::{
    data::Data,
    identifiers::{ClientId, Venue},
    types::{Price, Quantity},
};
use tokio::sync::{Mutex, Notify, mpsc};

#[derive(Debug)]
struct StaticRthCalendarTransport {
    status: CalendarSessionStatus,
}

impl StaticRthCalendarTransport {
    fn rth_2026_05_04() -> Self {
        Self {
            status: CalendarSessionStatus {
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
            },
        }
    }
}

#[async_trait]
impl CalendarTransport for StaticRthCalendarTransport {
    async fn fetch_session_status(
        &self,
        _market: &str,
        _at_ts_utc: Option<i64>,
    ) -> DataInfraResult<CalendarSessionStatus> {
        Ok(self.status.clone())
    }
}

#[derive(Debug)]
struct NoopClickHouseTransport;

#[async_trait]
impl ClickHouseArrowTransport for NoopClickHouseTransport {
    async fn query_arrow_stream(
        &self,
        _sql: &str,
        _params: &[(String, String)],
    ) -> DataInfraResult<Bytes> {
        Ok(Bytes::new())
    }

    fn database(&self) -> &str {
        "quant"
    }
}

#[derive(Debug)]
struct NoopLifecycleListener;

impl StreamLifecycleListener for NoopLifecycleListener {
    fn on_stream_connected(&self, _endpoint: &str) {}
    fn on_stream_disconnected(&self, _endpoint: &str, _reason: &str) {}
    fn on_stream_reconnected(&self, _endpoint: &str, _attempt: u32) {}
    fn on_stream_fault(&self, _endpoint: &str, _reason: &str) {}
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

    async fn push_and_wait(&self, topic: &str, payload: Vec<u8>) {
        let target = self.pushed.fetch_add(1, Ordering::SeqCst) + 1;
        self.tx
            .send(Ok(KafkaPayloadFrame {
                topic: topic.to_string(),
                payload,
            }))
            .expect("send frame to deterministic kafka source");
        tokio::time::timeout(Duration::from_secs(2), async {
            while self.processed.load(Ordering::Acquire) < target {
                self.idle_notify.notified().await;
            }
        })
        .await
        .expect("timed out waiting for consumer_loop to finish frame");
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

fn make_1m_json(
    bar_ts: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    vol: f64,
    ver: u32,
    is_synthetic: bool,
) -> Vec<u8> {
    let is_corr = ver > 1;
    format!(
        r#"{{"schema_version":1,"symbol":"AAPL","timeframe":"1m","bar_ts":{bar_ts},"open":{open:.2},"high":{high:.2},"low":{low:.2},"close":{close:.2},"volume":{vol:.1},"version":{ver},"is_synthetic":{is_synthetic},"is_correction":{is_corr},"is_suspect_spike":false,"session":"REGULAR","provider":"alpaca_sip","source_ts_ms":{0},"ingest_ts_ms":{0}}}"#,
        (bar_ts + 60) * 1000 + i64::from(ver)
    )
    .into_bytes()
}

fn build_connected_client(
    kafka_source: Arc<DeterministicKafkaSource>,
) -> (DataInfraDataClient, mpsc::UnboundedReceiver<DataEvent>) {
    let config = DataInfraConfig {
        default_venue: "ALPACA".to_string(),
        ..DataInfraConfig::default()
    };
    let (tx, rx) = mpsc::unbounded_channel::<DataEvent>();
    let client = DataInfraDataClient::builder(ClientId::from(DATAINFRA), config)
        .clickhouse_transport(Arc::new(NoopClickHouseTransport))
        .calendar_gate(CalendarSessionGate::new(
            DEFAULT_CALENDAR_MARKET,
            Arc::new(StaticRthCalendarTransport::rth_2026_05_04()),
        ))
        .kafka_source(kafka_source)
        .data_sender(EventSender::from(tx))
        .lifecycle_listener(Arc::new(NoopLifecycleListener))
        .build()
        .expect("create DataInfraDataClient");
    (client, rx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_datainfra_data_client_rolls_up_1m_kafka_bars_into_subscribed_15m_bars() {
    let kafka_source = DeterministicKafkaSource::new();
    let (mut client, mut rx) = build_connected_client(Arc::clone(&kafka_source));
    client.connect().await.expect("connect with RTH calendar");

    let aapl_15m = parse_datainfra_bar_type("AAPL", "ALPACA", "15m").expect("AAPL 15m BarType");
    assert_eq!(aapl_15m.to_string(), "AAPL.ALPACA-15-MINUTE-LAST-EXTERNAL");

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
        .expect("subscribe 15m bars");

    // Bucket 1: [1777903200 (10:00 ET), 1777904100 (10:15 ET))
    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_903_200, 185.00, 185.80, 184.90, 185.50, 10_000.0, 1, false),
        )
        .await;
    assert!(rx.try_recv().is_err());

    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_903_500, 185.50, 186.40, 184.70, 186.10, 15_000.0, 1, false),
        )
        .await;
    assert!(rx.try_recv().is_err());

    // 10:14 ET (bar_ts=1777904040, ts_event=1777904100 == 10:15 ET) closes Bucket 1 immediately.
    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_904_040, 186.10, 186.20, 185.90, 186.05, 12_000.0, 1, false),
        )
        .await;

    let evt1 = rx.try_recv().expect("expected closed 10:00..10:15 15m bar");
    let DataEvent::Data(Data::Bar(bar1)) = evt1 else {
        panic!("expected DataEvent::Data(Data::Bar), got {evt1:?}");
    };
    assert_eq!(bar1.bar_type, aapl_15m);
    assert_eq!(bar1.open, Price::new(185.00, 2));
    assert_eq!(bar1.high, Price::new(186.40, 2));
    assert_eq!(bar1.low, Price::new(184.70, 2));
    assert_eq!(bar1.close, Price::new(186.05, 2));
    assert_eq!(bar1.volume, Quantity::new(37_000.0, 0));
    assert_eq!(bar1.ts_event, UnixNanos::from(1_777_904_100_000_000_000_u64));
    assert!(rx.try_recv().is_err());

    // Bucket 2: [1777904100 (10:15 ET), 1777905000 (10:30 ET)) missing :29, closed on 10:30 rollover.
    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_904_100, 186.05, 186.50, 185.80, 186.30, 8_000.0, 1, false),
        )
        .await;
    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_904_400, 186.30, 186.90, 186.10, 186.75, 11_000.0, 1, false),
        )
        .await;
    assert!(rx.try_recv().is_err());

    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_905_000, 186.75, 187.00, 186.60, 186.90, 9_000.0, 1, false),
        )
        .await;

    let evt2 = rx.try_recv().expect("expected rollover-flushed 10:15..10:30 15m bar");
    let DataEvent::Data(Data::Bar(bar2)) = evt2 else {
        panic!("expected DataEvent::Data(Data::Bar), got {evt2:?}");
    };
    assert_eq!(bar2.bar_type, aapl_15m);
    assert_eq!(bar2.open, Price::new(186.05, 2));
    assert_eq!(bar2.high, Price::new(186.90, 2));
    assert_eq!(bar2.low, Price::new(185.80, 2));
    assert_eq!(bar2.close, Price::new(186.75, 2));
    assert_eq!(bar2.volume, Quantity::new(19_000.0, 0));
    assert_eq!(bar2.ts_event, UnixNanos::from(1_777_905_000_000_000_000_u64));
    assert!(rx.try_recv().is_err());

    client.disconnect().await.expect("disconnect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_live_bar_rollup_synthetic_end_of_bucket_flush_and_all_synthetic_window_suppression() {
    let kafka_source = DeterministicKafkaSource::new();
    let (mut client, mut rx) = build_connected_client(Arc::clone(&kafka_source));
    client.connect().await.expect("connect with RTH calendar");

    let aapl_1m = parse_datainfra_bar_type("AAPL", "ALPACA", "1m").expect("AAPL 1m BarType");
    let aapl_15m = parse_datainfra_bar_type("AAPL", "ALPACA", "15m").expect("AAPL 15m BarType");

    client
        .subscribe_bars(SubscribeBars::new(
            vec![aapl_1m, aapl_15m],
            Some(ClientId::from(DATAINFRA)),
            Some(Venue::from("ALPACA")),
            UUID4::new(),
            UnixNanos::from(1_u64),
            None,
            None,
        ))
        .expect("subscribe 1m and 15m bars");

    // 1. All-synthetic 15m window [10:00 ET (1777903200), 10:15 ET (1777904100)):
    //    must emit ZERO 1m bars and ZERO 15m bars.
    for i in 0..15_i64 {
        let bar_ts = 1_777_903_200 + i * 60;
        kafka_source
            .push_and_wait(
                TOPIC_SIP_BARS_1M,
                make_1m_json(bar_ts, 185.00, 185.00, 185.00, 185.00, 0.0, 1, true),
            )
            .await;
        assert!(
            rx.try_recv().is_err(),
            "all-synthetic window must not emit 1m or 15m bars at minute offset {i}"
        );
    }

    // 2. Final RTH 15m bucket [15:45 ET (1777923900), 16:00 ET (1777924800)):
    //    minutes :45..:58 real, minute :59 (1777924740) synthetic watermark.
    for i in 0..14_i64 {
        let bar_ts = 1_777_923_900 + i * 60;
        let open: f64 = if i == 0 { 190.00 } else { 191.00 };
        let close: f64 = if i == 13 { 193.80 } else { 191.50 };
        let high: f64 = if i == 5 { 194.50 } else { open.max(close) + 0.50 };
        let low: f64 = if i == 2 { 189.25 } else { open.min(close) - 0.25 };
        kafka_source
            .push_and_wait(
                TOPIC_SIP_BARS_1M,
                make_1m_json(bar_ts, open, high, low, close, 1_000.0, 1, false),
            )
            .await;
        let evt = rx.try_recv().expect("expected 1m bar");
        let DataEvent::Data(Data::Bar(b1m)) = evt else {
            panic!("expected 1m bar, got {evt:?}");
        };
        assert_eq!(b1m.bar_type, aapl_1m);
        assert!(rx.try_recv().is_err(), "15m bar must not emit before minute :59");
    }

    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_924_740, 193.80, 193.80, 193.80, 193.80, 0.0, 1, true),
        )
        .await;

    let flushed_evt = rx
        .try_recv()
        .expect("synthetic watermark at :59 must immediately flush the 15:45..16:00 15m bar");
    let DataEvent::Data(Data::Bar(flushed_15m)) = flushed_evt else {
        panic!("expected flushed 15m Bar, got {flushed_evt:?}");
    };
    assert_eq!(flushed_15m.bar_type, aapl_15m);
    assert_eq!(flushed_15m.open, Price::new(190.00, 2));
    assert_eq!(flushed_15m.high, Price::new(194.50, 2));
    assert_eq!(flushed_15m.low, Price::new(189.25, 2));
    assert_eq!(flushed_15m.close, Price::new(193.80, 2));
    assert_eq!(flushed_15m.volume, Quantity::new(14_000.0, 0));
    assert_eq!(flushed_15m.ts_event, UnixNanos::from(1_777_924_800_000_000_000_u64));
    assert!(
        rx.try_recv().is_err(),
        "1m synthetic bar must NOT be emitted to 1m subscribers"
    );

    client.disconnect().await.expect("disconnect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_live_bar_rollup_updated_bar_revisions_in_current_and_previous_bucket() {
    let kafka_source = DeterministicKafkaSource::new();
    let (mut client, mut rx) = build_connected_client(Arc::clone(&kafka_source));
    client.connect().await.expect("connect with RTH calendar");

    let aapl_15m = parse_datainfra_bar_type("AAPL", "ALPACA", "15m").expect("AAPL 15m BarType");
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
        .expect("subscribe 15m bars");

    // Bucket 1: [1777903200 (10:00 ET), 1777904100 (10:15 ET))
    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_903_200, 185.00, 185.80, 184.90, 185.50, 10_000.0, 1, false),
        )
        .await;
    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_904_040, 185.50, 186.20, 185.10, 186.00, 12_000.0, 1, false),
        )
        .await;

    let DataEvent::Data(Data::Bar(initial_15m)) = rx.try_recv().expect("initial 15m bar") else {
        panic!("expected initial 15m bar");
    };
    assert_eq!(initial_15m.high, Price::new(186.20, 2));
    assert_eq!(initial_15m.close, Price::new(186.00, 2));
    assert_eq!(initial_15m.volume, Quantity::new(22_000.0, 0));

    // Case A: Late correction (`version = 2`) for 10:14 (`1_777_904_040`) BEFORE 10:15 rollover
    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_904_040, 185.50, 187.40, 185.10, 187.10, 15_000.0, 2, false),
        )
        .await;

    let DataEvent::Data(Data::Bar(revised_same_bucket)) = rx
        .try_recv()
        .expect("UpdatedBar in current emitted bucket must re-emit revised 15m bar")
    else {
        panic!("expected revised 15m bar");
    };
    assert_eq!(revised_same_bucket.open, Price::new(185.00, 2));
    assert_eq!(revised_same_bucket.high, Price::new(187.40, 2));
    assert_eq!(revised_same_bucket.close, Price::new(187.10, 2));
    assert_eq!(revised_same_bucket.volume, Quantity::new(25_000.0, 0));
    assert_eq!(
        revised_same_bucket.ts_event,
        UnixNanos::from(1_777_904_100_000_000_000_u64)
    );

    // Case B: Roll over to Bucket 2 (`1_777_904_100` = 10:15 ET), then v2 correction for 10:00 ET
    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_904_100, 187.10, 187.50, 186.90, 187.30, 8_000.0, 1, false),
        )
        .await;
    assert!(rx.try_recv().is_err());

    kafka_source
        .push_and_wait(
            TOPIC_SIP_BARS_1M,
            make_1m_json(1_777_903_200, 184.50, 188.00, 184.20, 185.50, 13_000.0, 2, false),
        )
        .await;

    let DataEvent::Data(Data::Bar(revised_prev_bucket)) = rx
        .try_recv()
        .expect("UpdatedBar for previous bucket must re-emit revised previous 15m bar")
    else {
        panic!("expected revised previous 15m bar");
    };
    assert_eq!(revised_prev_bucket.open, Price::new(184.50, 2));
    assert_eq!(revised_prev_bucket.high, Price::new(188.00, 2));
    assert_eq!(revised_prev_bucket.low, Price::new(184.20, 2));
    assert_eq!(revised_prev_bucket.close, Price::new(187.10, 2));
    assert_eq!(revised_prev_bucket.volume, Quantity::new(28_000.0, 0));
    assert_eq!(
        revised_prev_bucket.ts_event,
        UnixNanos::from(1_777_904_100_000_000_000_u64)
    );

    client.disconnect().await.expect("disconnect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_w2_10_datainfra_client_builder_and_fail_closed_contracts() {
    use nautilus_datainfra::{TracingStreamLifecycleListener, consumer};

    // 1. TracingStreamLifecycleListener is exposed at both crate root and `consumer` module.
    let listener_root: Arc<dyn StreamLifecycleListener> = Arc::new(TracingStreamLifecycleListener);
    let _listener_consumer: Arc<dyn StreamLifecycleListener> =
        Arc::new(consumer::TracingStreamLifecycleListener);

    // 2. Minimal builder assembly (only ClickHouse transport + CalendarSessionGate + optional listener) succeeds.
    let cfg = DataInfraConfig {
        default_venue: "ALPACA".to_string(),
        ..DataInfraConfig::default()
    };
    let minimal_client = DataInfraDataClient::builder(ClientId::from("DATAINFRA-W210-MIN"), cfg)
        .clickhouse_transport(Arc::new(NoopClickHouseTransport))
        .calendar_gate(CalendarSessionGate::new(
            DEFAULT_CALENDAR_MARKET,
            Arc::new(StaticRthCalendarTransport::rth_2026_05_04()),
        ))
        .lifecycle_listener(listener_root)
        .build()
        .expect("minimal DataInfraClientBuilder must build cleanly");
    assert!(!minimal_client.is_connected());

    // 3. `DataInfraDataClient::new` / `.builder(...).build()` fails closed on invalid DataInfraConfig.
    let bad_cfg = DataInfraConfig {
        clickhouse_url: String::new(),
        ..DataInfraConfig::default()
    };
    assert!(DataInfraDataClient::new(ClientId::from("DATAINFRA-W210-BAD"), bad_cfg.clone()).is_err());
    assert!(
        DataInfraDataClient::builder(ClientId::from("DATAINFRA-W210-BAD-BUILDER"), bad_cfg)
            .build()
            .is_err()
    );
}
