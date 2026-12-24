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

//! Blind-TDD integration tests for Knife #3B `K3-S3` (`P1-09` & `P2-08`) in `nautilus-alpaca`:
//! 1. `DEFAULT_RECON_LOOKBACK_SECS == 95 * 86_400` and `GTC_SUBMIT_SAFETY_BUFFER_SECS == 95 * 86_400`.
//! 2. Cold-start `reduce_only` inference (`infer_cold_start_reduce_only` & `generate_order_status_reports`):
//!    - `Stop`/`StopLimit`/`TrailingStop`, `AlpacaOrderClass::Oco`, nested child legs seeded via
//!      `seed_order_responses_lineage`, `client_order_id` starting with `"x-"`, and `Sell` with
//!      `!has_open_short_position` all recover `reduce_only == true`.
//!    - When the order already exists in local `Cache`, `existing.is_reduce_only()` takes precedence.
//! 3. `AlpacaOrderStatus::Held.to_order_status() == OrderStatus::Submitted` (`is_open() == true`),
//!    `reconciler` does NOT prematurely emit `OrderAccepted` or record `(vid, New)` for `"held"` legs,
//!    and a subsequent WS `"new"` update after parent fill cleanly emits `OrderAccepted`.

#![allow(linker_messages)]

use std::{cell::RefCell, rc::Rc};

use nautilus_alpaca::{
    ALPACA_VENUE, AlpacaConfig, AlpacaCredential, AlpacaEnvironment, AlpacaExecClientConfig,
    AlpacaExecutionClient, AlpacaExecutionUpdate, SharedExecutionTracking,
    common::enums::{AlpacaOrderStatus, parse_alpaca_order_status},
    execution::{DEFAULT_RECON_LOOKBACK_SECS, GTC_SUBMIT_SAFETY_BUFFER_SECS},
    http::{models::AlpacaOrderResponse, parse::infer_cold_start_reduce_only},
    websocket::{AlpacaWsFrameClassification, classify_alpaca_ws_frame, parse_trade_update_payload},
};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    live::runner::replace_exec_event_sender,
    messages::{
        ExecutionEvent,
        execution::{
            GenerateOrderStatusReportsBuilder, SubmitOrder, SubmitOrderList,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{ContingencyType, LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, TimeInForce},
    events::{OrderEventAny, OrderFilled},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, PositionId, StrategyId,
        Symbol, TradeId, TraderId, VenueOrderId,
    },
    instruments::{Equity, Instrument, InstrumentAny},
    orders::{LimitOrder, Order, OrderAny, OrderList, StopMarketOrder},
    position::Position,
    types::{Currency, Money, Price, Quantity},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> (String, String) {
    let mut buf = vec![0u8; 4096];
    let n = stream.read(&mut buf).await.unwrap_or(0);
    let raw = String::from_utf8_lossy(&buf[..n]);
    let first_line = raw.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    (method, path)
}

async fn write_http_response(stream: &mut tokio::net::TcpStream, status_line: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(resp.as_bytes()).await.unwrap();
    let _ = stream.shutdown().await;
}

fn make_config(base_url: &str) -> AlpacaExecClientConfig {
    let cred = AlpacaCredential::new_checked("PKK3S3KEY1234567", "SKK3S3SECRET8901").unwrap();
    AlpacaConfig::new_checked(
        AlpacaEnvironment::Paper,
        base_url,
        "ws://127.0.0.1:9/stream",
        cred,
        5,
        0,
        25,
        200,
        100,
        ALPACA_VENUE,
    )
    .unwrap()
}

fn decode_ws_frame(raw: &str) -> AlpacaExecutionUpdate {
    match classify_alpaca_ws_frame(raw.as_bytes()).expect("valid ws frame") {
        AlpacaWsFrameClassification::TradeUpdate(payload) => parse_trade_update_payload(
            &payload,
            AccountId::from("ALPACA-001"),
            ALPACA_VENUE,
            2,
            0,
            UnixNanos::from(1_700_000_000_000_000_000u64),
        )
        .expect("valid trade update"),
        other => panic!("expected TradeUpdate frame, got {other:?}"),
    }
}

fn make_order_resp_json(
    id: &str,
    cid: &str,
    symbol: &str,
    order_class: &str,
    order_type: &str,
    side: &str,
    status: &str,
    legs: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut v = serde_json::json!({
        "id": id,
        "client_order_id": cid,
        "created_at": "2026-12-20T14:30:00Z",
        "submitted_at": "2026-12-20T14:30:01Z",
        "updated_at": "2026-12-20T14:30:02Z",
        "symbol": symbol,
        "qty": "20",
        "filled_qty": "0",
        "order_class": order_class,
        "type": order_type,
        "side": side,
        "time_in_force": "gtc",
        "status": status,
    });
    match order_type {
        "limit" => {
            v["limit_price"] = serde_json::json!("150.00");
        }
        "stop" => {
            v["stop_price"] = serde_json::json!("140.00");
        }
        "stop_limit" => {
            v["stop_price"] = serde_json::json!("140.00");
            v["limit_price"] = serde_json::json!("139.50");
        }
        "trailing_stop" => {
            v["trail_percent"] = serde_json::json!("3.0");
            v["stop_price"] = serde_json::json!("145.00");
        }
        _ => {}
    }
    if let Some(l) = legs {
        v["legs"] = l;
    }
    v
}

#[test]
fn test_k3_s3_recon_lookback_and_gtc_buffer_are_95_days() {
    assert_eq!(DEFAULT_RECON_LOOKBACK_SECS, 95 * 86_400);
    assert_eq!(GTC_SUBMIT_SAFETY_BUFFER_SECS, 95 * 86_400);
}

#[test]
fn test_k3_s3_held_status_maps_to_submitted_and_is_open() {
    assert_eq!(AlpacaOrderStatus::Held.to_order_status(), OrderStatus::Submitted);
    assert!(AlpacaOrderStatus::Held.is_open());
    assert_eq!(
        parse_alpaca_order_status("held").expect("held parses"),
        OrderStatus::Submitted
    );
}

#[test]
fn test_k3_s3_infer_cold_start_reduce_only_matrix_and_lineage_seeding() {
    let parse_resp = |v: serde_json::Value| -> AlpacaOrderResponse {
        serde_json::from_value(v).expect("valid AlpacaOrderResponse")
    };

    // 1. Stop / StopLimit / TrailingStop -> always true
    for ot in ["stop", "stop_limit", "trailing_stop"] {
        let buy_stop = parse_resp(make_order_resp_json(
            "V-STOP",
            "CID-NORMAL",
            "AAPL",
            "simple",
            ot,
            "buy",
            "new",
            None,
        ));
        assert!(
            infer_cold_start_reduce_only(&buy_stop, false, false),
            "order_type={ot} must infer reduce_only=true"
        );
    }

    // 2. AlpacaOrderClass::Oco -> always true
    let oco_buy = parse_resp(make_order_resp_json(
        "V-OCO",
        "CID-OCO",
        "AAPL",
        "oco",
        "limit",
        "buy",
        "new",
        None,
    ));
    assert!(infer_cold_start_reduce_only(&oco_buy, false, false));

    // 3. Nested child leg seeded via seed_order_responses_lineage -> is_child_leg_venue_id == true
    let child_json = make_order_resp_json(
        "V-CHILD-TP",
        "CID-CHILD-TP",
        "AAPL",
        "bracket",
        "limit",
        "buy",
        "held",
        None,
    );
    let parent_json = make_order_resp_json(
        "V-PARENT-BRK",
        "CID-PARENT-BRK",
        "AAPL",
        "bracket",
        "limit",
        "buy",
        "accepted",
        Some(serde_json::json!([child_json.clone()])),
    );
    let parent_resp = parse_resp(parent_json);
    let child_resp = parse_resp(child_json);

    let tracking = SharedExecutionTracking::default();
    let cache = Rc::new(RefCell::new(Cache::default()));
    let client_core = nautilus_execution::client::core::ExecutionClientCore::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        nautilus_model::identifiers::Venue::from(ALPACA_VENUE),
        OmsType::Netting,
        AccountId::from("ALPACA-001"),
        nautilus_model::enums::AccountType::Cash,
        None,
        cache,
    );
    tracking.seed_order_responses_lineage(&client_core, &[parent_resp]);
    assert!(tracking.is_child_leg_venue_id(&VenueOrderId::from("V-CHILD-TP")));
    assert!(!tracking.is_child_leg_venue_id(&VenueOrderId::from("V-PARENT-BRK")));
    assert!(infer_cold_start_reduce_only(
        &child_resp,
        tracking.is_child_leg_venue_id(&VenueOrderId::from("V-CHILD-TP")),
        false
    ));

    // 4. client_order_id starting with "x-" -> always true
    let x_prefixed = parse_resp(make_order_resp_json(
        "V-X",
        "x-exit-123",
        "AAPL",
        "simple",
        "limit",
        "buy",
        "new",
        None,
    ));
    assert!(infer_cold_start_reduce_only(&x_prefixed, false, false));

    // 5. Sell with long_only_sell (!has_open_short_position) -> true; with open short -> false
    let plain_sell = parse_resp(make_order_resp_json(
        "V-SELL",
        "CID-SELL-PLAIN",
        "AAPL",
        "simple",
        "limit",
        "sell",
        "new",
        None,
    ));
    assert!(infer_cold_start_reduce_only(&plain_sell, false, true));
    assert!(!infer_cold_start_reduce_only(&plain_sell, false, false));

    // 6. Plain Buy Limit -> false
    let plain_buy = parse_resp(make_order_resp_json(
        "V-BUY",
        "CID-BUY-PLAIN",
        "AAPL",
        "simple",
        "limit",
        "buy",
        "new",
        None,
    ));
    assert!(!infer_cold_start_reduce_only(&plain_buy, false, true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_k3_s3_cold_start_report_reduce_only_and_cache_precedence_dst() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let http_base_url = format!("http://{http_addr}");

    let orders_payload = serde_json::json!([
        // 1. Plain Buy Limit (not reduce-only)
        make_order_resp_json("V-BUY-1", "CID-BUY-1", "AAPL", "simple", "limit", "buy", "new", None),
        // 2. Stop Sell (cold-start reduce_only = true)
        make_order_resp_json("V-STOP-1", "CID-STOP-1", "AAPL", "simple", "stop", "sell", "new", None),
        // 3. OCO Buy Limit (cold-start reduce_only = true)
        make_order_resp_json("V-OCO-1", "CID-OCO-1", "AAPL", "oco", "limit", "buy", "new", None),
        // 4. "x-" prefixed Buy Limit (cold-start reduce_only = true)
        make_order_resp_json("V-X-1", "x-close-aapl", "AAPL", "simple", "limit", "buy", "new", None),
        // 5. Plain Sell Limit on AAPL (no open short -> cold-start reduce_only = true)
        make_order_resp_json("V-SELL-LONG", "CID-SELL-LONG", "AAPL", "simple", "limit", "sell", "new", None),
        // 6. Plain Sell Limit on TSLA (has open short in Cache -> cold-start reduce_only = false)
        make_order_resp_json("V-SELL-SHORT", "CID-SELL-SHORT", "TSLA", "simple", "limit", "sell", "new", None),
        // 7. Bracket parent + nested Buy Limit child leg -> child leg reduce_only = true
        make_order_resp_json(
            "V-BRK-P",
            "CID-BRK-P",
            "MSFT",
            "bracket",
            "limit",
            "buy",
            "accepted",
            Some(serde_json::json!([
                make_order_resp_json("V-BRK-CHILD", "CID-BRK-CHILD", "MSFT", "bracket", "limit", "buy", "held", None)
            ])),
        ),
        // 8. Stop order already in local Cache with reduce_only = false -> MUST inherit false!
        make_order_resp_json("V-CACHED-STOP", "CID-CACHED-STOP", "AAPL", "simple", "stop", "sell", "new", None),
    ])
    .to_string();

    let server = tokio::spawn(async move {
        // generate_order_status_reports unions status=all + status=open (2 requests)
        for _ in 0..2 {
            let (mut sock, _) = http_listener.accept().await.unwrap();
            let (_method, path) = read_http_request(&mut sock).await;
            if path.contains("status=open") {
                write_http_response(&mut sock, "200 OK", "[]").await;
            } else {
                write_http_response(&mut sock, "200 OK", &orders_payload).await;
            }
        }
    });

    let cache = Rc::new(RefCell::new(Cache::default()));
    // Seed an open SHORT position on TSLA.ALPACA and an existing non-reduce-only Stop order in Cache
    {
        let mut c = cache.borrow_mut();
        let tsla_inst = InstrumentAny::Equity(
            Equity::builder()
                .instrument_id(InstrumentId::from("TSLA.ALPACA"))
                .raw_symbol(Symbol::from("TSLA"))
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
        c.add_instrument(tsla_inst.clone()).unwrap();
        let short_fill = OrderFilled::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            tsla_inst.id(),
            ClientOrderId::from("CID-TSLA-SHORT-OPEN"),
            VenueOrderId::from("VEN-TSLA-SHORT-OPEN"),
            AccountId::from("ALPACA-001"),
            TradeId::from("TRD-TSLA-SHORT"),
            OrderSide::Sell,
            OrderType::Market,
            Quantity::from("10"),
            Price::from("250.00"),
            Currency::USD(),
            LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            false,
            Some(PositionId::from("POS-TSLA-SHORT")),
            Some(Money::from("0.00 USD")),
            None,
        );
        c.add_position(&Position::new(&tsla_inst, short_fill), OmsType::Netting)
            .unwrap();

        let cached_stop = OrderAny::StopMarket(
            StopMarketOrder::new_checked(
                TraderId::from("TRADER-001"),
                StrategyId::from("STRAT-001"),
                InstrumentId::from("AAPL.ALPACA"),
                ClientOrderId::from("CID-CACHED-STOP"),
                OrderSide::Sell,
                Quantity::from("20"),
                Price::from("140.00"),
                nautilus_model::enums::TriggerType::Default,
                TimeInForce::Gtc,
                None,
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
            .unwrap(),
        );
        c.add_order(cached_stop, None, Some(ClientId::from(ALPACA_VENUE)), false)
            .unwrap();
    }

    let client = AlpacaExecutionClient::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        AccountId::from("ALPACA-001"),
        make_config(&http_base_url),
        cache,
    )
    .unwrap()
    .with_ws_enabled(false);

    let cmd = GenerateOrderStatusReportsBuilder::default()
        .ts_init(UnixNanos::from(1_700_000_000_000_000_000u64))
        .open_only(false)
        .build()
        .unwrap();
    let reports = client
        .generate_order_status_reports(&cmd)
        .await
        .expect("generate_order_status_reports");
    server.await.unwrap();

    let by_vid = |vid: &str| {
        reports
            .iter()
            .find(|r| r.venue_order_id == VenueOrderId::from(vid))
            .unwrap_or_else(|| panic!("missing report for {vid}"))
    };

    assert!(!by_vid("V-BUY-1").reduce_only, "plain buy limit must be reduce_only=false");
    assert!(by_vid("V-STOP-1").reduce_only, "cold-start stop must be reduce_only=true");
    assert!(by_vid("V-OCO-1").reduce_only, "cold-start OCO must be reduce_only=true");
    assert!(by_vid("V-X-1").reduce_only, "cold-start x- cid must be reduce_only=true");
    assert!(by_vid("V-SELL-LONG").reduce_only, "cold-start sell without open short must be reduce_only=true");
    assert!(!by_vid("V-SELL-SHORT").reduce_only, "cold-start sell with open short must be reduce_only=false");
    assert!(by_vid("V-BRK-CHILD").reduce_only, "cold-start nested child leg must be reduce_only=true");
    assert_eq!(by_vid("V-BRK-CHILD").order_status, OrderStatus::Submitted, "held leg report must have OrderStatus::Submitted");
    assert!(
        !by_vid("V-CACHED-STOP").reduce_only,
        "order already in local Cache must inherit existing.is_reduce_only()=false"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_k3_s3_held_leg_defers_accepted_until_ws_new_after_parent_fill_dst() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let http_base_url = format!("http://{http_addr}");

    let server = tokio::spawn(async move {
        let (mut sock, _) = http_listener.accept().await.unwrap();
        let (_method, path) = read_http_request(&mut sock).await;
        assert_eq!(path, "/v2/orders");
        let resp = serde_json::json!({
            "id": "VEN-HELD-P",
            "client_order_id": "CID-HELD-P",
            "created_at": "2026-12-24T14:30:00Z",
            "submitted_at": "2026-12-24T14:30:00.100Z",
            "symbol": "AAPL",
            "qty": "50",
            "filled_qty": "0",
            "order_class": "oto",
            "type": "limit",
            "side": "buy",
            "time_in_force": "gtc",
            "limit_price": "200.00",
            "status": "accepted",
            "legs": [
                {
                    "id": "VEN-HELD-SL",
                    "client_order_id": "CID-HELD-SL",
                    "created_at": "2026-12-24T14:30:00Z",
                    "symbol": "AAPL",
                    "qty": "50",
                    "filled_qty": "0",
                    "order_class": "oto",
                    "type": "stop",
                    "side": "sell",
                    "time_in_force": "gtc",
                    "stop_price": "190.00",
                    "status": "held"
                }
            ]
        })
        .to_string();
        write_http_response(&mut sock, "200 OK", &resp).await;
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx.clone());

    let cache = Rc::new(RefCell::new(Cache::default()));
    let mut client = AlpacaExecutionClient::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        AccountId::from("ALPACA-001"),
        make_config(&http_base_url),
        cache.clone(),
    )
    .unwrap()
    .with_ws_enabled(false);
    client.set_sender(tx);

    let list_id = OrderListId::from("OL-K3S3-HELD");
    let parent = OrderAny::Limit(
        LimitOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-HELD-P"),
            OrderSide::Buy,
            Quantity::from("50"),
            Price::from("200.00"),
            TimeInForce::Gtc,
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            Some(ContingencyType::Oto),
            Some(list_id),
            Some(vec![ClientOrderId::from("CID-HELD-SL")]),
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
    let sl = OrderAny::StopMarket(
        StopMarketOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-HELD-SL"),
            OrderSide::Sell,
            Quantity::from("50"),
            Price::from("190.00"),
            nautilus_model::enums::TriggerType::Default,
            TimeInForce::Gtc,
            None,
            true,
            false,
            None,
            None,
            None,
            None,
            Some(list_id),
            None,
            Some(ClientOrderId::from("CID-HELD-P")),
            None,
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
        )
        .unwrap(),
    );
    let orders = vec![parent, sl];
    let order_list = OrderList::new(
        list_id,
        InstrumentId::from("AAPL.ALPACA"),
        StrategyId::from("STRAT-001"),
        vec![
            ClientOrderId::from("CID-HELD-P"),
            ClientOrderId::from("CID-HELD-SL"),
        ],
        UnixNanos::from(1_700_000_000_000_000_000u64),
    );
    {
        let mut c = cache.borrow_mut();
        for o in &orders {
            c.add_order(o.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
        }
        c.add_order_list(order_list.clone()).unwrap();
    }
    let cmd = SubmitOrderList::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from(ALPACA_VENUE)),
        StrategyId::from("STRAT-001"),
        order_list,
        orders.iter().map(|o| o.init_event().clone()).collect(),
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_000u64),
        None,
    );
    client.submit_order_list(cmd).unwrap();

    // Expect ONLY 3 events: 2 Submitted (parent + child) + 1 Accepted (parent ONLY). Held child MUST NOT emit Accepted!
    let mut initial_events = Vec::new();
    for _ in 0..3 {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .expect("expected 3 events")
            .expect("channel open");
        initial_events.push(ev);
    }
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    while let Ok(extra) = rx.try_recv() {
        initial_events.push(extra);
    }
    server.await.unwrap();

    assert_eq!(
        initial_events.len(),
        3,
        "held child leg must NOT prematurely emit OrderAccepted; got {initial_events:?}"
    );
    assert!(matches!(
        initial_events[2],
        ExecutionEvent::Order(OrderEventAny::Accepted(ref a))
            if a.client_order_id == ClientOrderId::from("CID-HELD-P")
                && a.venue_order_id == VenueOrderId::from("VEN-HELD-P")
    ));

    // Now parent fills and Alpaca WS sends `new` for the activated child stop leg -> MUST emit OrderAccepted!
    let ws_child_new = serde_json::json!({
        "stream": "trade_updates",
        "data": {
            "event": "new",
            "timestamp": "2026-12-24T14:31:00Z",
            "order": {
                "id": "VEN-HELD-SL",
                "client_order_id": "CID-HELD-SL",
                "created_at": "2026-12-24T14:30:00Z",
                "updated_at": "2026-12-24T14:31:00Z",
                "submitted_at": "2026-12-24T14:31:00Z",
                "symbol": "AAPL",
                "asset_class": "us_equity",
                "qty": "50",
                "filled_qty": "0",
                "order_class": "oto",
                "type": "stop",
                "side": "sell",
                "time_in_force": "gtc",
                "stop_price": "190.00",
                "status": "new",
                "extended_hours": false
            }
        }
    })
    .to_string();

    client.ingest_execution_update(decode_ws_frame(&ws_child_new));

    let ws_ev = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .expect("WS new for previously-held child must emit OrderAccepted (not dedup-suppressed)")
        .expect("channel open");
    assert!(
        matches!(
            ws_ev,
            ExecutionEvent::Order(OrderEventAny::Accepted(ref a))
                if a.client_order_id == ClientOrderId::from("CID-HELD-SL")
                    && a.venue_order_id == VenueOrderId::from("VEN-HELD-SL")
        ),
        "expected OrderAccepted for CID-HELD-SL on WS new, got {ws_ev:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_k3_s3_pending_new_still_emits_accepted_unlike_held_dst() {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let http_base_url = format!("http://{http_addr}");

    let server = tokio::spawn(async move {
        let (mut sock, _) = http_listener.accept().await.unwrap();
        let (_method, path) = read_http_request(&mut sock).await;
        assert_eq!(path, "/v2/orders");
        let resp = serde_json::json!({
            "id": "VEN-PNEW-1",
            "client_order_id": "CID-PNEW-1",
            "created_at": "2026-12-24T14:30:00Z",
            "submitted_at": "2026-12-24T14:30:00.100Z",
            "symbol": "AAPL",
            "qty": "10",
            "filled_qty": "0",
            "order_class": "simple",
            "type": "limit",
            "side": "buy",
            "time_in_force": "day",
            "limit_price": "200.00",
            "status": "pending_new"
        })
        .to_string();
        write_http_response(&mut sock, "200 OK", &resp).await;
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx.clone());

    let cache = Rc::new(RefCell::new(Cache::default()));
    let mut client = AlpacaExecutionClient::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        AccountId::from("ALPACA-001"),
        make_config(&http_base_url),
        cache.clone(),
    )
    .unwrap()
    .with_ws_enabled(false);
    client.set_sender(tx);

    let ord = OrderAny::Limit(
        LimitOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-PNEW-1"),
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
        .unwrap(),
    );
    cache
        .borrow_mut()
        .add_order(ord.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
        .unwrap();
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            ord.instrument_id(),
            ord.client_order_id(),
            ord.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
        ))
        .unwrap();

    let ev0 = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .expect("expected OrderSubmitted")
        .unwrap();
    let ev1 = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .expect("pending_new POST response must still emit OrderAccepted binding venue_order_id")
        .unwrap();
    server.await.unwrap();

    assert!(matches!(ev0, ExecutionEvent::Order(OrderEventAny::Submitted(_))));
    assert!(matches!(
        ev1,
        ExecutionEvent::Order(OrderEventAny::Accepted(ref a))
            if a.client_order_id == ClientOrderId::from("CID-PNEW-1")
                && a.venue_order_id == VenueOrderId::from("VEN-PNEW-1")
    ));
}


// =================================================================================================
// Round-2 Hunt-and-Vote Regression Tests (K3-S3 nautilus-alpaca)
// =================================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_k3_s3_r2_held_leg_expired_synthesizes_accepted_first_and_unknown_status_fails_closed_dst() {
    // 1. Unknown broker status fails closed to OrderStatus::Submitted in report parsing & POST reconciliation
    let mystery_resp: AlpacaOrderResponse = serde_json::from_value(make_order_resp_json(
        "V-MYSTERY-PARSE",
        "CID-MYSTERY-PARSE",
        "MSFT",
        "simple",
        "limit",
        "buy",
        "mystery_status",
        None,
    ))
    .expect("AlpacaOrderResponse deserializes arbitrary status string");
    let mystery_report = nautilus_alpaca::http::parse::parse_order_status_report(
        &mystery_resp,
        AccountId::from("ALPACA-001"),
        ALPACA_VENUE,
        UnixNanos::from(1_700_000_000_000_000_000u64),
    );
    // Either fails closed via OrderStatus::Submitted or explicit parse error; wire check below enforces no OrderAccepted
    if let Ok(rep) = mystery_report {
        assert_eq!(rep.order_status, OrderStatus::Submitted);
    }

    // 2. Held leg transitioning directly to `expired` via WS MUST emit OrderAccepted BEFORE OrderExpired;
    //    unknown status in POST response MUST stay Submitted (no premature OrderAccepted).
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let http_base_url = format!("http://{http_addr}");

    let server = tokio::spawn(async move {
        // Req 1: OTO order list with held stop child
        let (mut s1, _) = http_listener.accept().await.unwrap();
        let (_m1, p1) = read_http_request(&mut s1).await;
        assert_eq!(p1, "/v2/orders");
        let resp1 = serde_json::json!({
            "id": "VEN-EXP-P",
            "client_order_id": "CID-EXP-P",
            "created_at": "2026-12-24T14:30:00Z",
            "submitted_at": "2026-12-24T14:30:00.100Z",
            "symbol": "AAPL",
            "qty": "50",
            "filled_qty": "0",
            "order_class": "oto",
            "type": "limit",
            "side": "buy",
            "time_in_force": "gtc",
            "limit_price": "200.00",
            "status": "accepted",
            "legs": [
                {
                    "id": "VEN-EXP-SL",
                    "client_order_id": "CID-EXP-SL",
                    "created_at": "2026-12-24T14:30:00Z",
                    "symbol": "AAPL",
                    "qty": "50",
                    "filled_qty": "0",
                    "order_class": "oto",
                    "type": "stop",
                    "side": "sell",
                    "time_in_force": "gtc",
                    "stop_price": "190.00",
                    "status": "held"
                }
            ]
        })
        .to_string();
        write_http_response(&mut s1, "200 OK", &resp1).await;

        // Req 2: Single order returning unknown status "mystery_status"
        let (mut s2, _) = http_listener.accept().await.unwrap();
        let (_m2, p2) = read_http_request(&mut s2).await;
        assert_eq!(p2, "/v2/orders");
        let resp2 = serde_json::json!({
            "id": "VEN-MYSTERY-1",
            "client_order_id": "CID-MYSTERY-1",
            "created_at": "2026-12-24T14:31:00Z",
            "submitted_at": "2026-12-24T14:31:00.100Z",
            "symbol": "MSFT",
            "qty": "10",
            "filled_qty": "0",
            "order_class": "simple",
            "type": "limit",
            "side": "buy",
            "time_in_force": "day",
            "limit_price": "400.00",
            "status": "mystery_status"
        })
        .to_string();
        write_http_response(&mut s2, "200 OK", &resp2).await;
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx.clone());

    let cache = Rc::new(RefCell::new(Cache::default()));
    let mut client = AlpacaExecutionClient::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        AccountId::from("ALPACA-001"),
        make_config(&http_base_url),
        cache.clone(),
    )
    .unwrap()
    .with_ws_enabled(false);
    client.set_sender(tx);

    let list_id = OrderListId::from("OL-K3S3-R2-EXP");
    let parent = OrderAny::Limit(
        LimitOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-EXP-P"),
            OrderSide::Buy,
            Quantity::from("50"),
            Price::from("200.00"),
            TimeInForce::Gtc,
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            Some(ContingencyType::Oto),
            Some(list_id),
            Some(vec![ClientOrderId::from("CID-EXP-SL")]),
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
    let sl = OrderAny::StopMarket(
        StopMarketOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("AAPL.ALPACA"),
            ClientOrderId::from("CID-EXP-SL"),
            OrderSide::Sell,
            Quantity::from("50"),
            Price::from("190.00"),
            nautilus_model::enums::TriggerType::Default,
            TimeInForce::Gtc,
            None,
            true,
            false,
            None,
            None,
            None,
            None,
            Some(list_id),
            None,
            Some(ClientOrderId::from("CID-EXP-P")),
            None,
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
        )
        .unwrap(),
    );
    let orders = vec![parent, sl];
    let order_list = OrderList::new(
        list_id,
        InstrumentId::from("AAPL.ALPACA"),
        StrategyId::from("STRAT-001"),
        vec![
            ClientOrderId::from("CID-EXP-P"),
            ClientOrderId::from("CID-EXP-SL"),
        ],
        UnixNanos::from(1_700_000_000_000_000_000u64),
    );
    {
        let mut c = cache.borrow_mut();
        for o in &orders {
            c.add_order(o.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
        }
        c.add_order_list(order_list.clone()).unwrap();
    }
    client
        .submit_order_list(SubmitOrderList::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            order_list,
            orders.iter().map(|o| o.init_event().clone()).collect(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
        ))
        .unwrap();

    // Drain initial 3 events (Submitted P, Submitted SL, Accepted P) and apply Submitted to SL in Cache
    for _ in 0..3 {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .expect("expected initial OTO event")
            .unwrap();
        if let ExecutionEvent::Order(oe) = ev {
            cache.borrow_mut().update_order(&oe).unwrap();
        }
    }

    // Held child SL expires directly via WS `expired` -> MUST synthesize OrderAccepted BEFORE OrderExpired!
    let ws_expired = serde_json::json!({
        "stream": "trade_updates",
        "data": {
            "event": "expired",
            "timestamp": "2026-12-24T20:00:00Z",
            "order": {
                "id": "VEN-EXP-SL",
                "client_order_id": "CID-EXP-SL",
                "created_at": "2026-12-24T14:30:00Z",
                "updated_at": "2026-12-24T20:00:00Z",
                "expired_at": "2026-12-24T20:00:00Z",
                "symbol": "AAPL",
                "asset_class": "us_equity",
                "qty": "50",
                "filled_qty": "0",
                "order_class": "oto",
                "type": "stop",
                "side": "sell",
                "time_in_force": "gtc",
                "stop_price": "190.00",
                "status": "expired",
                "extended_hours": false
            }
        }
    })
    .to_string();
    client.ingest_execution_update(decode_ws_frame(&ws_expired));

    let ev_a = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .expect("held->expired must first emit synthesized OrderAccepted")
        .unwrap();
    let ev_e = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .expect("held->expired must then emit OrderExpired")
        .unwrap();

    assert!(
        matches!(
            &ev_a,
            ExecutionEvent::Order(OrderEventAny::Accepted(a))
                if a.client_order_id == ClientOrderId::from("CID-EXP-SL")
                    && a.venue_order_id == VenueOrderId::from("VEN-EXP-SL")
        ),
        "first event must be synthesized OrderAccepted, got {ev_a:?}"
    );
    assert!(
        matches!(
            &ev_e,
            ExecutionEvent::Order(OrderEventAny::Expired(e))
                if e.client_order_id == ClientOrderId::from("CID-EXP-SL")
        ),
        "second event must be OrderExpired, got {ev_e:?}"
    );
    // Applying both events in order legally transitions SL in Cache to OrderStatus::Expired!
    if let ExecutionEvent::Order(oe) = ev_a {
        cache.borrow_mut().update_order(&oe).unwrap();
    }
    if let ExecutionEvent::Order(oe) = ev_e {
        cache.borrow_mut().update_order(&oe).unwrap();
    }
    assert_eq!(
        cache.borrow().order(&ClientOrderId::from("CID-EXP-SL")).unwrap().status(),
        OrderStatus::Expired
    );

    // 3. Submit order returning unknown status "mystery_status" -> emits OrderSubmitted ONLY (no OrderAccepted)
    let mystery_ord = OrderAny::Limit(
        LimitOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from("MSFT.ALPACA"),
            ClientOrderId::from("CID-MYSTERY-1"),
            OrderSide::Buy,
            Quantity::from("10"),
            Price::from("400.00"),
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
        .unwrap(),
    );
    cache
        .borrow_mut()
        .add_order(mystery_ord.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
        .unwrap();
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            mystery_ord.instrument_id(),
            mystery_ord.client_order_id(),
            mystery_ord.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            None,
        ))
        .unwrap();

    let ev_sub = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .expect("expected OrderSubmitted for mystery_status")
        .unwrap();
    assert!(matches!(ev_sub, ExecutionEvent::Order(OrderEventAny::Submitted(_))));
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert!(
        rx.try_recv().is_err(),
        "unknown broker status must fail closed without emitting OrderAccepted"
    );
    server.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_k3_s3_r2_multihop_child_leg_lineage_and_cold_start_positions_short_inference_dst() {
    // Part 1: Multi-hop replaced child leg chain L1 -> L2 -> L3 preserves is_child_leg_venue_id == true
    let parse_resp = |v: serde_json::Value| -> AlpacaOrderResponse {
        serde_json::from_value(v).expect("valid AlpacaOrderResponse")
    };
    let l1_json = make_order_resp_json("VEN-L1", "CID-L1", "AAPL", "bracket", "limit", "buy", "replaced", None);
    let parent_json = make_order_resp_json(
        "VEN-P1",
        "CID-P1",
        "AAPL",
        "bracket",
        "limit",
        "buy",
        "filled",
        Some(serde_json::json!([l1_json])),
    );
    let mut l2_json = make_order_resp_json("VEN-L2", "CID-L2", "AAPL", "simple", "limit", "buy", "replaced", None);
    l2_json["replaces"] = serde_json::json!("VEN-L1");
    let mut l3_json = make_order_resp_json("VEN-L3", "CID-L3", "AAPL", "simple", "limit", "buy", "new", None);
    l3_json["replaces"] = serde_json::json!("VEN-L2");

    let tracking = SharedExecutionTracking::default();
    let empty_cache = Rc::new(RefCell::new(Cache::default()));
    let core = nautilus_execution::client::core::ExecutionClientCore::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        nautilus_model::identifiers::Venue::from(ALPACA_VENUE),
        OmsType::Netting,
        AccountId::from("ALPACA-001"),
        nautilus_model::enums::AccountType::Cash,
        None,
        empty_cache,
    );
    // Deliberately pass out-of-order [L3, L2, Parent(L1)] to prove multi-hop propagation
    let flat_orders = vec![parse_resp(l3_json), parse_resp(l2_json), parse_resp(parent_json)];
    tracking.seed_order_responses_lineage(&core, &flat_orders);
    assert!(tracking.is_child_leg_venue_id(&VenueOrderId::from("VEN-L1")));
    assert!(tracking.is_child_leg_venue_id(&VenueOrderId::from("VEN-L2")));
    assert!(tracking.is_child_leg_venue_id(&VenueOrderId::from("VEN-L3")));
    assert!(!tracking.is_child_leg_venue_id(&VenueOrderId::from("VEN-P1")));

    // Part 2: Cold-start empty Cache generate_order_status_reports queries /v2/positions for short positions:
    //   - Short symbol TSLA: Sell Limit -> reduce_only=false; Buy Limit (cover short) -> reduce_only=true!
    //   - Multi-hop child leg L3 (plain Buy Limit) -> reduce_only=true!
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let http_base_url = format!("http://{http_addr}");

    let mut l2_wire = make_order_resp_json("VEN-M-L2", "CID-M-L2", "MSFT", "simple", "limit", "buy", "replaced", None);
    l2_wire["replaces"] = serde_json::json!("VEN-M-L1");
    let mut l3_wire = make_order_resp_json("VEN-M-L3", "CID-M-L3", "MSFT", "simple", "limit", "buy", "new", None);
    l3_wire["replaces"] = serde_json::json!("VEN-M-L2");

    let orders_payload = serde_json::json!([
        make_order_resp_json("VEN-TSLA-SELL", "CID-TSLA-SELL", "TSLA", "simple", "limit", "sell", "new", None),
        make_order_resp_json("VEN-TSLA-BUY-COVER", "CID-TSLA-BUY-COVER", "TSLA", "simple", "limit", "buy", "new", None),
        make_order_resp_json(
            "VEN-M-P",
            "CID-M-P",
            "MSFT",
            "bracket",
            "limit",
            "buy",
            "filled",
            Some(serde_json::json!([
                make_order_resp_json("VEN-M-L1", "CID-M-L1", "MSFT", "bracket", "limit", "buy", "replaced", None)
            ])),
        ),
        l2_wire,
        l3_wire,
    ])
    .to_string();

    let positions_payload = serde_json::json!([
        {
            "asset_id": "asset-tsla",
            "symbol": "TSLA",
            "exchange": "NASDAQ",
            "asset_class": "us_equity",
            "avg_entry_price": "255.00",
            "qty": "-15",
            "qty_available": "-15",
            "side": "short",
            "market_value": "-3750.00",
            "cost_basis": "-3825.00",
            "unrealized_pl": "75.00",
            "current_price": "250.00"
        }
    ])
    .to_string();

    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = http_listener.accept() => {
                    let Ok((mut sock, _)) = res else { break; };
                    let (_method, path) = read_http_request(&mut sock).await;
                    if path.starts_with("/v2/positions") {
                        write_http_response(&mut sock, "200 OK", &positions_payload).await;
                    } else if path.starts_with("/v2/orders") {
                        if path.contains("status=open") {
                            write_http_response(&mut sock, "200 OK", "[]").await;
                        } else {
                            write_http_response(&mut sock, "200 OK", &orders_payload).await;
                        }
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "{}").await;
                    }
                }
            }
        }
    });

    // Cold-start with completely EMPTY Cache!
    let cold_cache = Rc::new(RefCell::new(Cache::default()));
    let client = AlpacaExecutionClient::new(
        TraderId::from("TRADER-001"),
        ClientId::from(ALPACA_VENUE),
        AccountId::from("ALPACA-001"),
        make_config(&http_base_url),
        cold_cache,
    )
    .unwrap()
    .with_ws_enabled(false);

    let cmd = GenerateOrderStatusReportsBuilder::default()
        .ts_init(UnixNanos::from(1_700_000_000_000_000_000u64))
        .open_only(false)
        .build()
        .unwrap();
    let reports = client
        .generate_order_status_reports(&cmd)
        .await
        .expect("cold-start generate_order_status_reports");
    let _ = stop_tx.send(());
    server.await.unwrap();

    let by_vid = |vid: &str| {
        reports
            .iter()
            .find(|r| r.venue_order_id == VenueOrderId::from(vid))
            .unwrap_or_else(|| panic!("missing report for {vid}"))
    };

    assert!(
        !by_vid("VEN-TSLA-SELL").reduce_only,
        "cold-start Sell Limit on short TSLA position (via /v2/positions) must NOT be reduce_only"
    );
    assert!(
        by_vid("VEN-TSLA-BUY-COVER").reduce_only,
        "cold-start Buy Limit covering short TSLA position (via /v2/positions) MUST be reduce_only=true"
    );
    assert!(
        by_vid("VEN-M-L3").reduce_only,
        "multi-hop replaced child leg L3 (L1->L2->L3) MUST retain reduce_only=true"
    );
}


// =================================================================================================
// Round-3 Hunt-and-Vote Regression Tests (K3-S3 nautilus-alpaca)
// =================================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_k3_s3_r3_cold_start_positions_5xx_or_transport_error_fails_closed_dst() {
    // Subcase A: Cold-start empty Cache + GET /v2/positions returns HTTP 500 -> generate_order_status_reports MUST return Err
    {
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let http_base_url = format!("http://{http_addr}");

        let orders_payload = serde_json::json!([
            make_order_resp_json("VEN-FC-1", "CID-FC-1", "AAPL", "simple", "limit", "sell", "new", None),
        ])
        .to_string();

        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    res = http_listener.accept() => {
                        let Ok((mut sock, _)) = res else { break; };
                        let (_method, path) = read_http_request(&mut sock).await;
                        if path.starts_with("/v2/positions") {
                            write_http_response(&mut sock, "500 Internal Server Error", r#"{"message":"upstream down"}"#).await;
                        } else if path.starts_with("/v2/orders") {
                            if path.contains("status=open") {
                                write_http_response(&mut sock, "200 OK", "[]").await;
                            } else {
                                write_http_response(&mut sock, "200 OK", &orders_payload).await;
                            }
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "{}").await;
                        }
                    }
                }
            }
        });

        let cold_cache = Rc::new(RefCell::new(Cache::default()));
        let client = AlpacaExecutionClient::new(
            TraderId::from("TRADER-001"),
            ClientId::from(ALPACA_VENUE),
            AccountId::from("ALPACA-001"),
            make_config(&http_base_url),
            cold_cache,
        )
        .unwrap()
        .with_ws_enabled(false);

        let cmd = GenerateOrderStatusReportsBuilder::default()
            .ts_init(UnixNanos::from(1_700_000_000_000_000_000u64))
            .open_only(false)
            .build()
            .unwrap();
        let res = client.generate_order_status_reports(&cmd).await;
        let _ = stop_tx.send(());
        server.await.unwrap();

        assert!(
            res.is_err(),
            "cold-start generate_order_status_reports MUST fail closed (Err) when GET /v2/positions returns 500"
        );
    }

    // Subcase B: Cold-start empty Cache + GET /v2/positions drops TCP connection (transport error) -> MUST return Err
    {
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let http_base_url = format!("http://{http_addr}");

        let orders_payload = serde_json::json!([
            make_order_resp_json("VEN-FC-2", "CID-FC-2", "AAPL", "simple", "limit", "sell", "new", None),
        ])
        .to_string();

        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    res = http_listener.accept() => {
                        let Ok((mut sock, _)) = res else { break; };
                        let (_method, path) = read_http_request(&mut sock).await;
                        if path.starts_with("/v2/positions") {
                            // Drop socket immediately without writing any HTTP response -> transport failure
                            drop(sock);
                        } else if path.starts_with("/v2/orders") {
                            if path.contains("status=open") {
                                write_http_response(&mut sock, "200 OK", "[]").await;
                            } else {
                                write_http_response(&mut sock, "200 OK", &orders_payload).await;
                            }
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "{}").await;
                        }
                    }
                }
            }
        });

        let cold_cache = Rc::new(RefCell::new(Cache::default()));
        let client = AlpacaExecutionClient::new(
            TraderId::from("TRADER-001"),
            ClientId::from(ALPACA_VENUE),
            AccountId::from("ALPACA-001"),
            make_config(&http_base_url),
            cold_cache,
        )
        .unwrap()
        .with_ws_enabled(false);

        let cmd = GenerateOrderStatusReportsBuilder::default()
            .ts_init(UnixNanos::from(1_700_000_000_000_000_000u64))
            .open_only(false)
            .build()
            .unwrap();
        let res = client.generate_order_status_reports(&cmd).await;
        let _ = stop_tx.send(());
        server.await.unwrap();

        assert!(
            res.is_err(),
            "cold-start generate_order_status_reports MUST fail closed (Err) on GET /v2/positions transport failure"
        );
    }
}
