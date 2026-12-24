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
        execution::{GenerateOrderStatusReportsBuilder, SubmitOrder, SubmitOrderList},
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{
        ContingencyType, LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, TimeInForce,
        TriggerType,
    },
    events::{OrderAccepted, OrderEventAny, OrderFilled, OrderSubmitted},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, PositionId, StrategyId,
        Symbol, TradeId, TraderId, VenueOrderId,
    },
    instruments::{Equity, InstrumentAny},
    orders::{LimitOrder, MarketOrder, Order, OrderAny, OrderList, StopMarketOrder},
    position::Position,
    reports::OrderStatusReport,
    types::{Currency, Money, Price, Quantity},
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
                        // Strictly monotonic timestamps matching the requested direction across pages
                        // so pagination genuinely advances until hitting MAX_ORDER_PAGINATION_PAGES
                        // (not a stall guard).
                        let ascending = path.contains("direction=asc");
                        for j in 0..500 {
                            let total = if ascending {
                                (page_idx - 1) * 500 + j
                            } else {
                                (23 * 3600 + 59 * 60 + 59 - (page_idx * 500)).saturating_sub(j)
                            };
                            let hour = (total / 3600) % 24;
                            let min = (total / 60) % 60;
                            let sec = total % 60;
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

fn seed_long_equity_position(cache: &Rc<RefCell<Cache>>, symbol: &str, qty: &str, price: &str) {
    let mut c = cache.borrow_mut();
    let inst_id = InstrumentId::from(format!("{symbol}.ALPACA").as_str());
    let inst = InstrumentAny::Equity(
        Equity::builder()
            .instrument_id(inst_id)
            .raw_symbol(Symbol::from(symbol))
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
    if c.instrument(&inst_id).is_none() {
        c.add_instrument(inst.clone()).unwrap();
    }
    let fill = OrderFilled::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("STRAT-001"),
        inst_id,
        ClientOrderId::from(format!("CID-OPEN-{symbol}").as_str()),
        VenueOrderId::from(format!("VEN-OPEN-{symbol}").as_str()),
        AccountId::from("ALPACA-001"),
        TradeId::from(format!("TRD-OPEN-{symbol}").as_str()),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from(qty),
        Price::from(price),
        Currency::USD(),
        LiquiditySide::Taker,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        false,
        Some(PositionId::new(format!("POS-{symbol}").as_str())),
        Some(Money::from("0.00 USD")),
        None,
    );
    let pos = Position::new(&inst, fill);
    c.add_position_without_order(&pos, OmsType::Netting).unwrap();
}

fn seed_accepted_open_order(cache: &mut Cache, order: OrderAny, vid: &str) {
    let sub_ev = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        AccountId::from("ALPACA-001"),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_001u64),
        UnixNanos::from(1_700_000_000_000_000_001u64),
    ));
    let acc_ev = OrderEventAny::Accepted(OrderAccepted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        VenueOrderId::from(vid),
        AccountId::from("ALPACA-001"),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_002u64),
        UnixNanos::from(1_700_000_000_000_000_002u64),
        false,
    ));
    cache
        .add_order(order, None, Some(ClientId::from(ALPACA_VENUE)), false)
        .unwrap();
    cache.update_order(&sub_ev).unwrap();
    cache.update_order(&acc_ev).unwrap();
}

fn make_reduce_only_stop(
    symbol: &str,
    cid: &str,
    qty: &str,
    stop_px: &str,
    contingency: Option<ContingencyType>,
    order_list_id: Option<OrderListId>,
    linked: Option<Vec<ClientOrderId>>,
) -> OrderAny {
    OrderAny::StopMarket(
        StopMarketOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
            ClientOrderId::from(cid),
            OrderSide::Sell,
            Quantity::from(qty),
            Price::from(stop_px),
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            true,
            false,
            None,
            None,
            None,
            contingency,
            order_list_id,
            linked,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
        )
        .unwrap(),
    )
}

fn make_reduce_only_limit(
    symbol: &str,
    cid: &str,
    qty: &str,
    limit_px: &str,
    contingency: Option<ContingencyType>,
    order_list_id: Option<OrderListId>,
    linked: Option<Vec<ClientOrderId>>,
) -> OrderAny {
    OrderAny::Limit(
        LimitOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
            ClientOrderId::from(cid),
            OrderSide::Sell,
            Quantity::from(qty),
            Price::from(limit_px),
            TimeInForce::Gtc,
            None,
            false,
            true,
            false,
            None,
            None,
            None,
            contingency,
            order_list_id,
            linked,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
        )
        .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_r2_reduce_only_exit_deducts_open_standalone_and_oco_max_prevents_short_flip() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_base_url = format!("http://{}", http_listener.local_addr().unwrap());

    let post_cids: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let post_cids_srv = Arc::clone(&post_cids);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(async move {
        let mut seq = 0usize;
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = http_listener.accept() => {
                    let Ok((mut s, _)) = res else { break; };
                    let (_m, _p, body) = read_http_request(&mut s).await;
                    seq += 1;
                    let v: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
                    let cid = v["client_order_id"].as_str().unwrap_or("").to_string();
                    let qty = v["qty"].as_str().unwrap_or("1").to_string();
                    post_cids_srv.lock().push(cid.clone());
                    let resp = format!(
                        r#"{{"id":"VEN-R2-{seq}","client_order_id":"{cid}","created_at":"2026-03-31T15:00:00Z","submitted_at":"2026-03-31T15:00:00Z","symbol":"AAPL","qty":"{qty}","filled_qty":"0","order_class":"simple","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"accepted"}}"#
                    );
                    write_http_response(&mut s, "200 OK", &resp).await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    // Long 100 AAPL
    seed_long_equity_position(&cache, "AAPL", "100", "200.00");

    // Seed an active OCO pair sharing OrderListId("OL-OCO-1"): SL 60 + TP 40 -> mutually exclusive max = 60
    let oco_id = OrderListId::from("OL-OCO-1");
    let open_oco_sl = make_reduce_only_stop(
        "AAPL",
        "CID-OPEN-OCO-SL",
        "60",
        "185.00",
        Some(ContingencyType::Oco),
        Some(oco_id),
        Some(vec![ClientOrderId::from("CID-OPEN-OCO-TP")]),
    );
    let open_oco_tp = make_reduce_only_limit(
        "AAPL",
        "CID-OPEN-OCO-TP",
        "40",
        "230.00",
        Some(ContingencyType::Oco),
        Some(oco_id),
        Some(vec![ClientOrderId::from("CID-OPEN-OCO-SL")]),
    );

    // Seed an independent open standalone reduce-only SELL of 30 -> total committed = max(60,40) + 30 = 90
    let open_standalone =
        make_reduce_only_stop("AAPL", "CID-OPEN-STANDALONE", "30", "188.00", None, None, None);

    {
        let mut c = cache.borrow_mut();
        seed_accepted_open_order(&mut c, open_oco_sl, "VEN-OPEN-OCO-SL");
        seed_accepted_open_order(&mut c, open_oco_tp, "VEN-OPEN-OCO-TP");
        seed_accepted_open_order(&mut c, open_standalone, "VEN-OPEN-STANDALONE");
        let open_cnt = c
            .orders_open(None, Some(&InstrumentId::from("AAPL.ALPACA")), None, None, None)
            .len();
        let pos_cnt = c
            .positions_open(None, Some(&InstrumentId::from("AAPL.ALPACA")), None, None, None)
            .len();
        assert_eq!(open_cnt, 3, "seeded 3 open orders in cache");
        assert_eq!(pos_cnt, 1, "seeded 1 open position in cache");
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

    // 1. Remaining capacity is 100 - (max(60, 40) + 30) = 10.
    //    Submitting 11 MUST be denied locally before HTTP (would flip short to -1!).
    let excess = make_reduce_only_stop("AAPL", "CID-EXCESS-11", "11", "190.00", None, None, None);
    cache
        .borrow_mut()
        .add_order(excess.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
        .unwrap();
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-EXCESS-11"),
            excess.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_003u64),
            None,
        ))
        .unwrap();

    let ev_excess = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(ev_excess, ExecutionEvent::Order(OrderEventAny::Denied(ref d)) if d.client_order_id == ClientOrderId::from("CID-EXCESS-11")),
        "expected OrderDenied for excess qty=11 (committed=90 on pos=100), got {ev_excess:?}"
    );
    assert!(
        post_cids.lock().is_empty(),
        "denied oversell must NEVER hit HTTP POST /v2/orders"
    );

    // 2. Submitting exact remaining capacity 10 MUST succeed (proves OCO legs used max(60,40)=60, not sum=100!).
    let exact = make_reduce_only_stop("AAPL", "CID-EXACT-10", "10", "190.00", None, None, None);
    cache
        .borrow_mut()
        .add_order(exact.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
        .unwrap();
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-EXACT-10"),
            exact.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_004u64),
            None,
        ))
        .unwrap();

    let mut saw_accepted = false;
    for _ in 0..3 {
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        if matches!(ev, ExecutionEvent::Order(OrderEventAny::Accepted(ref a)) if a.client_order_id == ClientOrderId::from("CID-EXACT-10"))
        {
            saw_accepted = true;
            break;
        }
        assert!(
            !matches!(ev, ExecutionEvent::Order(OrderEventAny::Denied(_))),
            "exact remaining qty=10 must not be denied: {ev:?}"
        );
    }
    assert!(saw_accepted, "expected OrderAccepted for exact remaining qty=10");
    assert_eq!(*post_cids.lock(), vec!["CID-EXACT-10".to_string()]);

    let _ = stop_tx.send(());
    let _ = srv.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_r2_submit_order_list_reduce_only_exits_deducts_committed_and_oco_max() {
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
                    let (_m, _p, _body) = read_http_request(&mut s).await;
                    *post_hits_srv.lock() += 1;
                    write_http_response(
                        &mut s,
                        "200 OK",
                        r#"{
                            "id":"VEN-LIST-TP",
                            "client_order_id":"CID-OK-TP",
                            "created_at":"2026-03-31T15:00:00Z",
                            "submitted_at":"2026-03-31T15:00:00Z",
                            "symbol":"MSFT",
                            "qty":"60",
                            "filled_qty":"0",
                            "order_class":"oco",
                            "type":"limit",
                            "side":"sell",
                            "time_in_force":"gtc",
                            "limit_price":"450.00",
                            "status":"accepted",
                            "legs":[{
                                "id":"VEN-LIST-SL",
                                "client_order_id":"CID-OK-SL",
                                "created_at":"2026-03-31T15:00:00Z",
                                "submitted_at":"2026-03-31T15:00:00Z",
                                "symbol":"MSFT",
                                "qty":"60",
                                "filled_qty":"0",
                                "order_class":"oco",
                                "type":"stop",
                                "side":"sell",
                                "time_in_force":"gtc",
                                "stop_price":"390.00",
                                "status":"accepted"
                            }]
                        }"#,
                    )
                    .await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    // Long 100 MSFT, plus an existing open standalone reduce-only SELL of 40 -> remaining capacity = 60.
    seed_long_equity_position(&cache, "MSFT", "100", "420.00");
    let open_sell =
        make_reduce_only_stop("MSFT", "CID-MSFT-EXISTING-40", "40", "385.00", None, None, None);
    {
        let mut c = cache.borrow_mut();
        seed_accepted_open_order(&mut c, open_sell, "VEN-MSFT-EXISTING-40");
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

    // 1. Reduce-only OCO order list of 61 (TP 61 + SL 61): 40 + max(61,61) = 101 > 100 -> MUST deny both legs locally with 0 HTTP hits!
    let bad_ol_id = OrderListId::from("OL-MSFT-EXCESS");
    let bad_tp = make_reduce_only_limit(
        "MSFT",
        "CID-BAD-TP",
        "61",
        "450.00",
        Some(ContingencyType::Oco),
        Some(bad_ol_id),
        Some(vec![ClientOrderId::from("CID-BAD-SL")]),
    );
    let bad_sl = make_reduce_only_stop(
        "MSFT",
        "CID-BAD-SL",
        "61",
        "390.00",
        Some(ContingencyType::Oco),
        Some(bad_ol_id),
        Some(vec![ClientOrderId::from("CID-BAD-TP")]),
    );
    let bad_list = OrderList::new(
        bad_ol_id,
        InstrumentId::from("MSFT.ALPACA"),
        StrategyId::from("STRAT-001"),
        vec![bad_tp.client_order_id(), bad_sl.client_order_id()],
        UnixNanos::from(1_700_000_000_000_000_005u64),
    );
    {
        let mut c = cache.borrow_mut();
        c.add_order(bad_tp.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
            .unwrap();
        c.add_order(bad_sl.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
            .unwrap();
        c.add_order_list(bad_list.clone()).unwrap();
    }
    client
        .submit_order_list(SubmitOrderList::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            bad_list,
            vec![bad_tp.init_event().clone(), bad_sl.init_event().clone()],
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_005u64),
            None,
        ))
        .unwrap();

    let mut denied_ids = Vec::new();
    for _ in 0..2 {
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        if let ExecutionEvent::Order(OrderEventAny::Denied(d)) = ev {
            denied_ids.push(d.client_order_id.as_str().to_string());
        } else {
            panic!("expected OrderDenied for excess reduce-only OCO order list, got {ev:?}");
        }
    }
    denied_ids.sort();
    assert_eq!(denied_ids, vec!["CID-BAD-SL", "CID-BAD-TP"]);
    assert_eq!(
        *post_hits.lock(),
        0,
        "denied reduce-only OCO order list must NOT hit HTTP POST /v2/orders"
    );

    // 2. Reduce-only OCO order list of 60 (TP 60 + SL 60): 40 + max(60,60) = 100 <= 100 -> MUST succeed!
    let ok_ol_id = OrderListId::from("OL-MSFT-OK");
    let ok_tp = make_reduce_only_limit(
        "MSFT",
        "CID-OK-TP",
        "60",
        "450.00",
        Some(ContingencyType::Oco),
        Some(ok_ol_id),
        Some(vec![ClientOrderId::from("CID-OK-SL")]),
    );
    let ok_sl = make_reduce_only_stop(
        "MSFT",
        "CID-OK-SL",
        "60",
        "390.00",
        Some(ContingencyType::Oco),
        Some(ok_ol_id),
        Some(vec![ClientOrderId::from("CID-OK-TP")]),
    );
    let ok_list = OrderList::new(
        ok_ol_id,
        InstrumentId::from("MSFT.ALPACA"),
        StrategyId::from("STRAT-001"),
        vec![ok_tp.client_order_id(), ok_sl.client_order_id()],
        UnixNanos::from(1_700_000_000_000_000_006u64),
    );
    {
        let mut c = cache.borrow_mut();
        c.add_order(ok_tp.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
            .unwrap();
        c.add_order(ok_sl.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
            .unwrap();
        c.add_order_list(ok_list.clone()).unwrap();
    }
    client
        .submit_order_list(SubmitOrderList::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            ok_list,
            vec![ok_tp.init_event().clone(), ok_sl.init_event().clone()],
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_006u64),
            None,
        ))
        .unwrap();

    let mut accepted_ids = Vec::new();
    for _ in 0..4 {
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        match ev {
            ExecutionEvent::Order(OrderEventAny::Accepted(a)) => {
                accepted_ids.push(a.client_order_id.as_str().to_string());
                if accepted_ids.len() == 2 {
                    break;
                }
            }
            ExecutionEvent::Order(OrderEventAny::Submitted(_)) => {}
            other => panic!("unexpected event for valid reduce-only OCO order list: {other:?}"),
        }
    }
    accepted_ids.sort();
    assert_eq!(accepted_ids, vec!["CID-OK-SL", "CID-OK-TP"]);
    assert_eq!(*post_hits.lock(), 1);

    let _ = stop_tx.send(());
    let _ = srv.await;
}

#[test]
fn test_wave_r1_retain_order_status_reports_matches_end_retains_working_orders() {
    let now_ns = 1_750_000_000_000_000_000u64;
    let hour_ns = 3_600_000_000_000u64;
    let start = UnixNanos::from(now_ns - 24 * hour_ns);
    let end = UnixNanos::from(now_ns - 2 * hour_ns);
    let after_end = UnixNanos::from(now_ns - hour_ns);

    let working_after_end =
        make_status_report("VEN-END-OPEN", "META", "accepted", "gtc", after_end);
    let inflight_after_end =
        make_status_report("VEN-END-INFLIGHT", "META", "pending_cancel", "gtc", after_end);
    let terminal_after_end =
        make_status_report("VEN-END-FILLED", "META", "filled", "day", after_end);

    let cmd = GenerateOrderStatusReportsBuilder::default()
        .ts_init(UnixNanos::from(now_ns))
        .open_only(false)
        .start(Some(start))
        .end(Some(end))
        .build()
        .unwrap();

    let retained = retain_order_status_reports(
        vec![working_after_end, inflight_after_end, terminal_after_end],
        &cmd,
    );
    let ids: Vec<&str> = retained.iter().map(|r| r.venue_order_id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["VEN-END-OPEN", "VEN-END-INFLIGHT"],
        "matches_end must symmetrically preserve working/inflight orders while filtering terminal orders past end"
    );
}
