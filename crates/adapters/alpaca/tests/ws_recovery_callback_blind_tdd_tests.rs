// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
// -------------------------------------------------------------------------------------------------

//! Blind TDD contract verification for Defect A in `nautilus-alpaca`:
//! - `AlpacaConfig.ws_recovery_callback: Option<AlpacaWsRecoveryCallback>`
//!   (`AlpacaWsRecoveryCallback(pub Arc<WsRecoveryCallbackFn>)`, `dispatch(&self, detail: &str)`).
//! - `AlpacaExecutionWsObserver` (wired inside `AlpacaExecutionClient`):
//!   - Cold-start `on_ws_listening()` (no prior `on_ws_disconnected` or `on_ws_reconnecting`)
//!     MUST NOT falsely fire `ws_recovery_callback`.
//!   - After `on_ws_reconnecting(attempt)` or `on_ws_disconnected(reason)`, a subsequent
//!     `on_ws_listening()` MUST asynchronously dispatch `ws_recovery_callback` AND trigger
//!     open-order HTTP reconciliation (`/v2/orders?status=open...`).

#![allow(linker_messages)]

use std::{
    cell::RefCell,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use nautilus_alpaca::{
    ALPACA_VENUE, AlpacaConfig, AlpacaCredential, AlpacaEnvironment, AlpacaExecClientConfig,
    AlpacaExecutionClient,
    config::{AlpacaWsFaultCallback, AlpacaWsRecoveryCallback},
};
use nautilus_common::{
    cache::Cache, clients::ExecutionClient, live::runner::replace_exec_event_sender,
    messages::ExecutionEvent,
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    events::{OrderAccepted, OrderEventAny, OrderSubmitted},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId,
    },
    orders::{LimitOrder, Order, OrderAny},
    types::{Price, Quantity},
};
use parking_lot::Mutex;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_tungstenite::{accept_async, tungstenite::Message as WsMessage};

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> (String, String) {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 1024];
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

async fn write_http_response(stream: &mut tokio::net::TcpStream, status: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.shutdown().await;
}

fn build_accepted_limit_order(cid: &str, vid: &str, symbol: &str) -> OrderAny {
    let mut ord = OrderAny::Limit(
        LimitOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
            ClientOrderId::from(cid),
            OrderSide::Buy,
            Quantity::from("10"),
            Price::from("200.00"),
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
        .expect("valid LimitOrder"),
    );
    ord.apply(OrderEventAny::Submitted(OrderSubmitted::new(
        ord.trader_id(),
        ord.strategy_id(),
        ord.instrument_id(),
        ord.client_order_id(),
        AccountId::from("ALPACA-001"),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_001u64),
        UnixNanos::from(1_700_000_000_000_000_001u64),
    )))
    .unwrap();
    ord.apply(OrderEventAny::Accepted(OrderAccepted::new(
        ord.trader_id(),
        ord.strategy_id(),
        ord.instrument_id(),
        ord.client_order_id(),
        VenueOrderId::from(vid),
        AccountId::from("ALPACA-001"),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_002u64),
        UnixNanos::from(1_700_000_000_000_000_002u64),
        false,
    )))
    .unwrap();
    ord
}

#[test]
fn test_defect_a_alpaca_config_ws_recovery_callback_field_and_dispatch() {
    let cred = AlpacaCredential::new_checked("PKDEFECTA1234567", "SKDEFECTA7654321").unwrap();
    let mut cfg = AlpacaConfig::new_checked(
        AlpacaEnvironment::Paper,
        "http://127.0.0.1:18080",
        "ws://127.0.0.1:18081/stream",
        cred,
        5,
        2,
        20,
        100,
        100,
        ALPACA_VENUE,
    )
    .expect("valid AlpacaConfig");

    assert!(
        cfg.ws_recovery_callback.is_none(),
        "AlpacaConfig.ws_recovery_callback must default to None"
    );

    let (tx_rec, rx_rec) = std::sync::mpsc::channel::<String>();
    let rec_cb = AlpacaWsRecoveryCallback(Arc::new(move |detail: &str| {
        let _ = tx_rec.send(detail.to_string());
    }));
    rec_cb.dispatch("trade_updates_recovered");
    assert_eq!(
        rx_rec
            .recv_timeout(Duration::from_secs(2))
            .expect("AlpacaWsRecoveryCallback::dispatch must deliver detail"),
        "trade_updates_recovered"
    );

    cfg.ws_recovery_callback = Some(rec_cb);
    assert!(cfg.ws_recovery_callback.is_some());
    cfg.ws_recovery_callback
        .as_ref()
        .unwrap()
        .dispatch("second_recovery");
    assert_eq!(
        rx_rec
            .recv_timeout(Duration::from_secs(2))
            .expect("second dispatch must deliver detail"),
        "second_recovery"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_defect_a_ws_observer_no_cold_start_recovery_and_dispatches_recovery_plus_open_order_reconcile_after_reconnect()
{
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_base_url = format!("http://{}", http_listener.local_addr().unwrap());

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}/stream", ws_listener.local_addr().unwrap());

    let orders_queries = Arc::new(AtomicUsize::new(0));
    let orders_queries_srv = Arc::clone(&orders_queries);
    let order_notify = Arc::new(tokio::sync::Notify::new());
    let order_notify_srv = Arc::clone(&order_notify);
    let (http_stop_tx, mut http_stop_rx) = tokio::sync::oneshot::channel::<()>();

    let http_srv = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut http_stop_rx => break,
                res = http_listener.accept() => {
                    let Ok((mut s, _)) = res else { break; };
                    let (method, path) = read_http_request(&mut s).await;
                    let route = path.split('?').next().unwrap_or(path.as_str());
                    match (method.as_str(), route) {
                        ("GET", "/v2/account") => {
                            write_http_response(
                                &mut s,
                                "200 OK",
                                r#"{"id":"acc-defa-1","account_number":"PADEFA1","status":"ACTIVE","currency":"USD","cash":"100000","equity":"100000","buying_power":"200000","shorting_enabled":false}"#,
                            ).await;
                        }
                        ("GET", "/v2/account/configurations") => {
                            write_http_response(
                                &mut s,
                                "200 OK",
                                r#"{"no_shorting":true,"suspend_trade":false,"dtbp_check":"both"}"#,
                            ).await;
                        }
                        ("GET", "/v2/orders") => {
                            orders_queries_srv.fetch_add(1, Ordering::SeqCst);
                            order_notify_srv.notify_waiters();
                            write_http_response(
                                &mut s,
                                "200 OK",
                                r#"[{"id":"VEN-RECON-1","client_order_id":"CID-RECON-1","created_at":"2026-03-31T15:00:00Z","updated_at":"2026-03-31T15:01:00Z","symbol":"AAPL","qty":"10","filled_qty":"4","filled_avg_price":"200.00","type":"limit","side":"buy","time_in_force":"day","limit_price":"200.00","status":"partially_filled"}]"#,
                            ).await;
                        }
                        ("GET", "/v2/orders/VEN-RECON-1") => {
                            orders_queries_srv.fetch_add(1, Ordering::SeqCst);
                            order_notify_srv.notify_waiters();
                            write_http_response(
                                &mut s,
                                "200 OK",
                                r#"{"id":"VEN-RECON-1","client_order_id":"CID-RECON-1","created_at":"2026-03-31T15:00:00Z","updated_at":"2026-03-31T15:01:00Z","symbol":"AAPL","qty":"10","filled_qty":"4","filled_avg_price":"200.00","type":"limit","side":"buy","time_in_force":"day","limit_price":"200.00","status":"partially_filled"}"#,
                            ).await;
                        }
                        _ => {
                            write_http_response(&mut s, "200 OK", "[]").await;
                        }
                    }
                }
            }
        }
    });

    let (drop_ws1_tx, drop_ws1_rx) = tokio::sync::oneshot::channel::<()>();
    let (non_trade_listening_sent_tx, non_trade_listening_sent_rx) =
        tokio::sync::oneshot::channel::<()>();
    let (proceed_trade_listening_tx, proceed_trade_listening_rx) =
        tokio::sync::oneshot::channel::<()>();
    let (ws_stop_tx, mut ws_stop_rx) = tokio::sync::oneshot::channel::<()>();

    let ws_srv = tokio::spawn(async move {
        // Session #1: cold-start handshake, stay alive until `drop_ws1_rx`, then drop TCP connection.
        let (tcp1, _) = ws_listener.accept().await.expect("accept ws #1");
        let mut ws1 = accept_async(tcp1).await.expect("handshake ws #1");
        let _ = ws1.next().await;
        ws1.send(WsMessage::Text(
            r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws1.next().await;
        ws1.send(WsMessage::Text(
            r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#.into(),
        ))
        .await
        .unwrap();

        let _ = drop_ws1_rx.await;
        let _ = ws1.close(None).await;
        drop(ws1);

        // Session #2: automatic reconnect handshake.
        // First emit a `listening` frame for a NON-`trade_updates` stream (`["other_stream"]`),
        // which MUST NOT trigger recovery callback or open-order reconciliation; then upon signal
        // emit `listening` containing `"trade_updates"`, which MUST trigger both!
        let (tcp2, _) = ws_listener.accept().await.expect("accept ws #2");
        let mut ws2 = accept_async(tcp2).await.expect("handshake ws #2");
        let _ = ws2.next().await;
        ws2.send(WsMessage::Text(
            r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws2.next().await;
        ws2.send(WsMessage::Text(
            r#"{"stream":"listening","data":{"streams":["other_stream"]}}"#.into(),
        ))
        .await
        .unwrap();
        let _ = non_trade_listening_sent_tx.send(());

        let _ = proceed_trade_listening_rx.await;
        ws2.send(WsMessage::Text(
            r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#.into(),
        ))
        .await
        .unwrap();

        let _ = (&mut ws_stop_rx).await;
    });

    let fault_events: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let recovery_details: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let recovery_notify = Arc::new(tokio::sync::Notify::new());

    let fault_events_cb = Arc::clone(&fault_events);
    let recovery_details_cb = Arc::clone(&recovery_details);
    let recovery_notify_cb = Arc::clone(&recovery_notify);

    let cred = AlpacaCredential::new_checked("PKDEFECTAWS12345", "SKDEFECTAWS54321").unwrap();
    let mut cfg = AlpacaExecClientConfig::new_checked(
        AlpacaEnvironment::Paper,
        &http_base_url,
        &ws_url,
        cred,
        5,
        3,
        20,
        60,
        100,
        ALPACA_VENUE,
    )
    .unwrap();
    cfg.ws_fault_callback = Some(AlpacaWsFaultCallback(Arc::new(move |kind, rsn| {
        fault_events_cb
            .lock()
            .push((kind.to_string(), rsn.to_string()));
    })));
    cfg.ws_recovery_callback = Some(AlpacaWsRecoveryCallback(Arc::new(move |detail| {
        recovery_details_cb.lock().push(detail.to_string());
        recovery_notify_cb.notify_waiters();
    })));

    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx.clone());
    let cache = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_order(
            build_accepted_limit_order("CID-RECON-1", "VEN-RECON-1", "AAPL"),
            None,
            Some(ClientId::from(ALPACA_VENUE)),
            false,
        )
        .unwrap();

    let mut client = AlpacaExecutionClient::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        AccountId::from("ALPACA-001"),
        cfg,
        cache,
    )
    .unwrap()
    .with_ws_enabled(true);
    client.set_sender(tx);

    // 1. Cold-start connect() -> initial `on_ws_listening()` MUST NOT trigger ws_recovery_callback!
    client.connect().await.expect("cold-start connect()");
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        recovery_details.lock().is_empty(),
        "cold-start on_ws_listening() MUST NOT spuriously fire ws_recovery_callback, got {:?}",
        *recovery_details.lock()
    );
    let orders_before_drop = orders_queries.load(Ordering::SeqCst);

    // 2. Drop WS session #1 -> session #2 first sends `listening` for `["other_stream"]`
    //    -> MUST NOT trigger ws_recovery_callback or open-order HTTP reconciliation yet!
    let _ = drop_ws1_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), non_trade_listening_sent_rx)
        .await
        .expect("session #2 must reach non-trade_updates listening frame")
        .expect("oneshot sender alive");
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        recovery_details.lock().is_empty(),
        "on_ws_listening([\"other_stream\"]) without trade_updates MUST NOT fire ws_recovery_callback, got {:?}",
        *recovery_details.lock()
    );
    assert_eq!(
        orders_queries.load(Ordering::SeqCst),
        orders_before_drop,
        "on_ws_listening([\"other_stream\"]) without trade_updates MUST NOT trigger open-order HTTP reconciliation"
    );

    // 3. Now emit `listening` containing `"trade_updates"` -> MUST dispatch recovery + open-order HTTP reconciliation!
    let _ = proceed_trade_listening_tx.send(());

    tokio::time::timeout(Duration::from_secs(5), async {
        while recovery_details.lock().is_empty() {
            recovery_notify.notified().await;
        }
    })
    .await
    .expect("ws_recovery_callback MUST fire asynchronously when WS reconnect reaches on_ws_listening");

    tokio::time::timeout(Duration::from_secs(5), async {
        while orders_queries.load(Ordering::SeqCst) <= orders_before_drop {
            order_notify.notified().await;
        }
    })
    .await
    .expect("open-order HTTP reconciliation MUST trigger upon WS reconnect on_ws_listening");

    assert_eq!(
        recovery_details.lock().len(),
        1,
        "expected exactly 1 ws_recovery_callback dispatch after single reconnect cycle"
    );
    assert!(
        fault_events
            .lock()
            .iter()
            .any(|(k, _)| k == "ALPACA_WS_RECONNECTING" || k == "ALPACA_WS_DISCONNECTED"),
        "expected reconnect/disconnect fault callback before recovery, got {:?}",
        *fault_events.lock()
    );

    let _ = client.disconnect().await;
    let _ = ws_stop_tx.send(());
    let _ = http_stop_tx.send(());
    let _ = ws_srv.await;
    let _ = http_srv.await;
}
