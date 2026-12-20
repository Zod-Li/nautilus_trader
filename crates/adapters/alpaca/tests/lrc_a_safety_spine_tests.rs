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

//! Blind-TDD integration and property tests for `LRC-A` safety spine invariants in `nautilus-alpaca`:
//! - `INV-G1`: `connect()` fails closed unless `shorting_enabled=false`, `no_shorting=true`, `suspend_trade=false`.
//! - `D1`: `retain_order_status_reports` preserves >24h open/inflight GTC stop orders.
//! - Pagination guard: `generate_order_status_reports` errors on `MAX_ORDER_PAGINATION_PAGES`.
//! - `R-3`: Unparented `reduce_only` orders without position history are denied before HTTP submission.

#![allow(linker_messages)]

use std::{cell::RefCell, rc::Rc, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use nautilus_alpaca::{
    ALPACA_VENUE, AlpacaCredential, AlpacaEnvironment, AlpacaExecClientConfig,
    AlpacaExecutionClient,
    http::{AlpacaOrderResponse, parse_order_status_report},
    retain_order_status_reports,
};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    messages::{
        ExecutionEvent,
        execution::{GenerateOrderStatusReportsBuilder, SubmitOrder},
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, OrderStatus, TimeInForce, TriggerType},
    events::OrderEventAny,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, Symbol, TraderId,
    },
    instruments::{Equity, InstrumentAny},
    orders::{MarketOrder, OrderAny, StopMarketOrder},
    reports::OrderStatusReport,
    types::{Currency, Price, Quantity},
};
use parking_lot::Mutex;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_tungstenite::{accept_async, tungstenite::Message as WsMessage};

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> (String, String, String) {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 1024];
    let mut expected_total_len: Option<usize> = None;

    loop {
        let n = stream.read(&mut tmp).await.unwrap_or(0);
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if expected_total_len.is_none()
            && let Some(hdr_end) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            let body_start = hdr_end + 4;
            let headers_str = String::from_utf8_lossy(&buf[..hdr_end]);
            let content_len = headers_str
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    if k.trim().eq_ignore_ascii_case("content-length") {
                        v.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            expected_total_len = Some(body_start + content_len);
        }
        if let Some(total) = expected_total_len
            && buf.len() >= total
        {
            break;
        }
    }

    let raw = String::from_utf8_lossy(&buf);
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let first_line = head.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    (method, path, body.to_string())
}

async fn write_http_response(stream: &mut tokio::net::TcpStream, status: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.shutdown().await;
}

fn make_exec_config(http_url: &str, ws_url: &str) -> AlpacaExecClientConfig {
    let cred = AlpacaCredential::new_checked("PKTEST12345678", "SKTEST12345678").unwrap();
    AlpacaExecClientConfig::new_checked(
        AlpacaEnvironment::Paper,
        http_url,
        ws_url,
        cred,
        5,
        0,
        100,
        100,
        100,
        ALPACA_VENUE,
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_connect_inv_g1_fail_closed_on_shorting_or_suspend() {
    let cases = [
        ("shorting_enabled=true", true, true, false, false),
        ("no_shorting=false", false, false, false, false),
        ("suspend_trade=true", false, true, true, false),
        ("long_only_clean", false, true, false, true),
    ];

    for (label, shorting_enabled, no_shorting, suspend_trade, expect_ok) in cases {
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_base_url = format!("http://{}", http_listener.local_addr().unwrap());

        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_url = format!("ws://{}/stream", ws_listener.local_addr().unwrap());

        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let http_srv = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    res = http_listener.accept() => {
                        let Ok((mut s, _)) = res else { break; };
                        let (_m, path, _) = read_http_request(&mut s).await;
                        if path == "/v2/account" {
                            let body = format!(
                                r#"{{"id":"acc-1","account_number":"PA1","status":"ACTIVE","currency":"USD","cash":"100000","equity":"100000","buying_power":"200000","shorting_enabled":{shorting_enabled}}}"#
                            );
                            write_http_response(&mut s, "200 OK", &body).await;
                        } else if path == "/v2/account/configurations" {
                            let body = format!(
                                r#"{{"no_shorting":{no_shorting},"suspend_trade":{suspend_trade},"dtbp_check":"both"}}"#
                            );
                            write_http_response(&mut s, "200 OK", &body).await;
                        } else {
                            write_http_response(&mut s, "404 Not Found", "{}").await;
                        }
                    }
                }
            }
        });

        let ws_srv = tokio::spawn(async move {
            if expect_ok
                && let Ok((tcp, _)) = ws_listener.accept().await
                && let Ok(mut ws) = accept_async(tcp).await
            {
                let _ = ws.next().await;
                let _ = ws
                    .send(WsMessage::Text(
                        r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#.into(),
                    ))
                    .await;
                let _ = ws.next().await;
                let _ = ws
                    .send(WsMessage::Text(
                        r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#.into(),
                    ))
                    .await;
            }
        });

        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let cache = Rc::new(RefCell::new(Cache::default()));
        let mut client = AlpacaExecutionClient::new(
            TraderId::from("TRADER-001"),
            ClientId::from(ALPACA_VENUE),
            AccountId::from("ALPACA-001"),
            make_exec_config(&http_base_url, &ws_url),
            cache,
        )
        .unwrap()
        .with_ws_enabled(expect_ok);
        client.set_sender(tx);

        let res = client.connect().await;
        if expect_ok {
            assert!(res.is_ok(), "{label}: expected connect() Ok, got {res:?}");
            assert!(client.is_connected());
        } else {
            assert!(res.is_err(), "{label}: expected connect() Err (INV-G1), got Ok");
            assert!(!client.is_connected());
        }

        let _ = stop_tx.send(());
        let _ = http_srv.await;
        let _ = ws_srv.await;
    }
}

fn make_status_report(
    venue_order_id: &str,
    symbol: &str,
    status_str: &str,
    tif: &str,
    ts_last: UnixNanos,
) -> OrderStatusReport {
    let json = format!(
        r#"{{"id":"{venue_order_id}","client_order_id":"CID-{venue_order_id}","created_at":"2026-03-30T14:00:00Z","submitted_at":"2026-03-30T14:00:00Z","symbol":"{symbol}","qty":"10","filled_qty":"0","order_class":"simple","type":"stop","side":"sell","time_in_force":"{tif}","stop_price":"190.00","status":"{status_str}"}}"#
    );
    let dto: AlpacaOrderResponse = serde_json::from_str(&json).unwrap();
    let mut rep =
        parse_order_status_report(&dto, AccountId::from("ALPACA-001"), ALPACA_VENUE, ts_last)
            .unwrap();
    rep.ts_last = ts_last;
    rep
}

#[test]
fn test_retain_order_status_reports_preserves_gt_24h_gtc_stops_d1_and_pbt() {
    let now_ns = 1_750_000_000_000_000_000u64;
    let day_ns = 86_400_000_000_000u64;
    let start = UnixNanos::from(now_ns - day_ns);
    let old_36h = UnixNanos::from(now_ns - day_ns - day_ns / 2);
    let recent_1h = UnixNanos::from(now_ns - 3_600_000_000_000u64);

    let old_working_gtc_stop =
        make_status_report("VEN-META-GTC", "META", "accepted", "gtc", old_36h);
    let old_inflight_gtc_stop =
        make_status_report("VEN-META-INFLIGHT", "META", "pending_cancel", "gtc", old_36h);
    let old_terminal_filled =
        make_status_report("VEN-META-OLD-FILL", "META", "filled", "day", old_36h);
    let recent_terminal_filled =
        make_status_report("VEN-AAPL-NEW-FILL", "AAPL", "filled", "day", recent_1h);

    let cmd = GenerateOrderStatusReportsBuilder::default()
        .ts_init(UnixNanos::from(now_ns))
        .open_only(false)
        .start(Some(start))
        .build()
        .unwrap();

    let retained = retain_order_status_reports(
        vec![
            old_working_gtc_stop,
            old_inflight_gtc_stop,
            old_terminal_filled,
            recent_terminal_filled,
        ],
        &cmd,
    );
    let retained_ids: Vec<String> = retained
        .iter()
        .map(|r| r.venue_order_id.as_str().to_string())
        .collect();
    assert_eq!(
        retained_ids,
        vec![
            "VEN-META-GTC".to_string(),
            "VEN-META-INFLIGHT".to_string(),
            "VEN-AAPL-NEW-FILL".to_string(),
        ]
    );

    // Seeded SplitMix64 PBT across 80 randomized report/filter combinations.
    let mut rng: u64 = 0xD1_2026_1217;
    let mut next_u64 = || -> u64 {
        rng = rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    let statuses = [
        ("accepted", OrderStatus::Accepted),
        ("pending_replace", OrderStatus::PendingUpdate),
        ("pending_cancel", OrderStatus::PendingCancel),
        ("partially_filled", OrderStatus::PartiallyFilled),
        ("filled", OrderStatus::Filled),
        ("canceled", OrderStatus::Canceled),
        ("expired", OrderStatus::Expired),
    ];
    for i in 0..80 {
        let (st_str, st) = statuses[(next_u64() as usize) % statuses.len()];
        let age_hours = (next_u64() % 72) + 1;
        let ts = UnixNanos::from(now_ns - age_hours * 3_600_000_000_000u64);
        let rep = make_status_report(&format!("VEN-PBT-{i}"), "META", st_str, "gtc", ts);
        let open_only = (next_u64() & 1) == 1;
        let cmd_p = GenerateOrderStatusReportsBuilder::default()
            .ts_init(UnixNanos::from(now_ns))
            .open_only(open_only)
            .start(Some(start))
            .end(Some(UnixNanos::from(now_ns)))
            .build()
            .unwrap();
        let out = retain_order_status_reports(vec![rep], &cmd_p);
        let is_working = st.is_open() || st.is_inflight();
        let expected = if is_working {
            true
        } else {
            !open_only && ts >= start
        };
        assert_eq!(
            !out.is_empty(),
            expected,
            "PBT mismatch at i={i} st={st:?} age={age_hours}h open_only={open_only}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_generate_order_status_reports_errors_on_max_pagination_pages() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_base_url = format!("http://{}", http_listener.local_addr().unwrap());

    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(async move {
        let mut page_idx = 0usize;
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = http_listener.accept() => {
                    let Ok((mut s, _)) = res else { break; };
                    let (_m, path, _) = read_http_request(&mut s).await;
                    if path.starts_with("/v2/orders") {
                        page_idx += 1;
                        let mut items = Vec::with_capacity(500);
                        for j in 0..500 {
                            let sec = 59 - (j % 60);
                            let min = 59 - ((j / 60) % 60);
                            let hour = 10 + (page_idx % 10);
                            items.push(format!(
                                r#"{{"id":"VEN-P{page_idx}-{j}","client_order_id":"CID-P{page_idx}-{j}","created_at":"2026-03-31T{hour:02}:{min:02}:{sec:02}Z","submitted_at":"2026-03-31T{hour:02}:{min:02}:{sec:02}Z","symbol":"AAPL","qty":"1","filled_qty":"0","order_class":"simple","type":"limit","side":"buy","time_in_force":"day","limit_price":"100.00","status":"canceled"}}"#
                            ));
                        }
                        let body = format!("[{}]", items.join(","));
                        write_http_response(&mut s, "200 OK", &body).await;
                    } else {
                        write_http_response(&mut s, "404 Not Found", "{}").await;
                    }
                }
            }
        }
    });

    let cache = Rc::new(RefCell::new(Cache::default()));
    let client = AlpacaExecutionClient::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        AccountId::from("ALPACA-001"),
        make_exec_config(&http_base_url, "ws://127.0.0.1:9/stream"),
        cache,
    )
    .unwrap()
    .with_ws_enabled(false);

    let cmd = GenerateOrderStatusReportsBuilder::default()
        .ts_init(UnixNanos::from(1_750_000_000_000_000_000u64))
        .open_only(false)
        .build()
        .unwrap();
    let err = client
        .generate_order_status_reports(&cmd)
        .await
        .expect_err("exceeding MAX_ORDER_PAGINATION_PAGES must fail closed");
    let msg = err.to_string();
    assert!(
        msg.contains("MAX_ORDER_PAGINATION_PAGES") || msg.contains("reconciliation truncated"),
        "unexpected pagination error message: {msg}"
    );

    let _ = stop_tx.send(());
    let _ = srv.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_submit_bare_reduce_only_without_position_history_denied_r3() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_base_url = format!("http://{}", http_listener.local_addr().unwrap());

    let post_hits = Arc::new(Mutex::new(0usize));
    let post_hits_srv = Arc::clone(&post_hits);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = http_listener.accept() => {
                    let Ok((mut s, _)) = res else { break; };
                    let (_m, _p, _) = read_http_request(&mut s).await;
                    *post_hits_srv.lock() += 1;
                    write_http_response(&mut s, "500 Internal Server Error", "{}").await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    {
        let mut c = cache.borrow_mut();
        let nvda = InstrumentAny::Equity(
            Equity::builder()
                .instrument_id(InstrumentId::from("NVDA.ALPACA"))
                .raw_symbol(Symbol::from("NVDA"))
                .currency(Currency::USD())
                .price_precision(2)
                .price_increment(Price::from("0.01"))
                .lot_size(Quantity::from("1"))
                .min_quantity(Quantity::from("1"))
                .ts_event(UnixNanos::from(1_700_000_000_000_000_000u64))
                .ts_init(UnixNanos::from(1_700_000_000_000_000_000u64))
                .build()
                .unwrap(),
        );
        c.add_instrument(nvda).unwrap();
    }

    let mut client = AlpacaExecutionClient::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        AccountId::from("ALPACA-001"),
        make_exec_config(&http_base_url, "ws://127.0.0.1:9/stream"),
        cache.clone(),
    )
    .unwrap()
    .with_ws_enabled(false);
    client.set_sender(tx);

    // 1. Bare reduce-only StopMarket with ZERO position history in Cache -> OrderDenied before HTTP
    let stop_order = OrderAny::StopMarket(
        StopMarketOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("NVDA.ALPACA"),
            ClientOrderId::from("CID-BARE-RO-STOP"),
            OrderSide::Sell,
            Quantity::from("10"),
            Price::from("120.00"),
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            true,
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
        .unwrap(),
    );
    cache
        .borrow_mut()
        .add_order(stop_order.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
        .unwrap();
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("NVDA.ALPACA"),
            ClientOrderId::from("CID-BARE-RO-STOP"),
            stop_order.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
        ))
        .unwrap();

    let ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(ev1, ExecutionEvent::Order(OrderEventAny::Denied(ref d)) if d.client_order_id == ClientOrderId::from("CID-BARE-RO-STOP")),
        "expected OrderDenied for bare reduce-only stop without position history, got {ev1:?}"
    );

    // 2. Bare reduce-only Market order with ZERO position history in Cache -> OrderDenied before HTTP
    let mkt_order = OrderAny::Market(
        MarketOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("NVDA.ALPACA"),
            ClientOrderId::from("CID-BARE-RO-MKT"),
            OrderSide::Sell,
            Quantity::from("5"),
            TimeInForce::Day,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            true,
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
        .unwrap(),
    );
    cache
        .borrow_mut()
        .add_order(mkt_order.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
        .unwrap();
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("NVDA.ALPACA"),
            ClientOrderId::from("CID-BARE-RO-MKT"),
            mkt_order.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
        ))
        .unwrap();

    let ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(ev2, ExecutionEvent::Order(OrderEventAny::Denied(ref d)) if d.client_order_id == ClientOrderId::from("CID-BARE-RO-MKT")),
        "expected OrderDenied for bare reduce-only market order without position history, got {ev2:?}"
    );
    assert_eq!(*post_hits.lock(), 0, "R-3 must deny bare reduce-only orders locally without calling HTTP");

    let _ = stop_tx.send(());
    let _ = srv.await;
}
