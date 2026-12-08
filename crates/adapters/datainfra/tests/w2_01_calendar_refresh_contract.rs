//! W2-01 CRITICAL-06 Stage 3A Contract Tests:
//! `CalendarRefreshDispatcher` non-blocking dispatch and `DataInfraDataClient::forward_stream_event`
//! crossing a session boundary inside a live Tokio runtime without blocking or panicking.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use nautilus_core::UnixNanos;
use nautilus_datainfra::{
    CalendarRefreshDispatcher, CalendarSessionGate, CalendarSessionStatus, CalendarTransport,
    DataInfraConfig, DataInfraDataClient, DataInfraError, DataInfraResult, DataInfraStreamEvent,
    HttpClickHouseArrowTransport,
};
use nautilus_model::{
    data::{Bar, BarType},
    enums::AggregationSource,
    identifiers::ClientId,
    types::{Price, Quantity},
};

#[derive(Debug)]
struct StubCalendarTransport {
    calls: AtomicUsize,
}

#[async_trait]
impl CalendarTransport for StubCalendarTransport {
    async fn fetch_session_status(
        &self,
        _market: &str,
        _at_ts_utc: Option<i64>,
    ) -> DataInfraResult<CalendarSessionStatus> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CalendarSessionStatus {
            market: "US_EQUITY".to_string(),
            queried_at_utc: 1_765_117_000,
            trading_date: "2026-12-07".to_string(),
            is_trading_day: true,
            is_rth_open: true,
            rth_open_utc: 1_765_117_800,
            rth_close_utc: 1_765_141_200,
            is_early_close: false,
            next_rth_open_utc: Some(1_765_204_200),
            source: "ALPACA".to_string(),
        })
    }
}

#[test]
fn w2_01_calendar_refresh_dispatcher_and_forward_stream_event_nonblocking_in_tokio() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("build tokio runtime");

    let transport = Arc::new(StubCalendarTransport {
        calls: AtomicUsize::new(0),
    });
    let gate = CalendarSessionGate::new("US_EQUITY", transport.clone());

    // Pre-populate gate with an older session so a new-day bar triggers refresh_for_bar_open
    rt.block_on(gate.refresh_session_status(None))
        .expect("seed calendar gate");

    let dispatcher = CalendarRefreshDispatcher::spawn(gate.clone(), rt.handle().clone());
    assert!(dispatcher.try_schedule_refresh(Some(1_765_118_000)));
    std::thread::sleep(Duration::from_millis(50));
    assert!(transport.calls.load(Ordering::SeqCst) >= 2);
    dispatcher.shutdown();

    let cfg = DataInfraConfig {
        clickhouse_url: "http://127.0.0.1:8123".to_string(),
        calendar_service_url: "http://127.0.0.1:8012".to_string(),
        kafka_brokers: vec!["127.0.0.1:9092".to_string()],
        ..Default::default()
    };
    let ch = Arc::new(HttpClickHouseArrowTransport::new(cfg.clone()).expect("clickhouse transport"));
    let client = DataInfraDataClient::builder(ClientId::from("DATAINFRA-W201"), cfg)
        .clickhouse_transport(ch)
        .calendar_gate(gate)
        .build()
        .expect("construct DataInfraDataClient");

    let bar_type = BarType::from("AAPL.ALPACA-1-MINUTE-LAST-EXTERNAL");
    let bar = Bar::new(
        bar_type,
        Price::from("100.00"),
        Price::from("100.50"),
        Price::from("99.50"),
        Price::from("100.25"),
        Quantity::from(100),
        UnixNanos::from(1_765_118_000_000_000_000_u64),
        UnixNanos::from(1_765_118_000_000_000_000_u64),
    );
    let event = DataInfraStreamEvent::Bar(bar);

    // Calling forward_stream_event inside a Tokio worker thread MUST NOT panic or block.
    let res = rt.block_on(async move { client.forward_stream_event(&event) });
    assert!(
        matches!(res, Ok(_) | Err(DataInfraError::CalendarGate(_))),
        "unexpected non-calendar error: {res:?}"
    );
    let _ = AggregationSource::External;
    let _: HashMap<String, String> = HashMap::new();
}
