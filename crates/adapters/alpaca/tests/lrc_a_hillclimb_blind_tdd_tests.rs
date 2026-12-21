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

//! Blind-TDD integration tests for `nautilus-alpaca` LRC-A Hillclimb contracts:
//! 1. `AlpacaAccountResponse.shorting_enabled`, `AlpacaAccountConfigurationsResponse.no_shorting`,
//!    and `suspend_trade` are `Option<bool>` without Fail-Open defaults; `connect()` fails closed
//!    on missing (`None`), `null`, or unsafe values.
//! 2. Single `submit_order` has ZERO `parent_order_id` exemption for `reduce_only` orders.
//! 3. Multi-leg `submit_order_list` enforces strict 4-condition OTO/Bracket child exemption
//!    (`orders.len() in (2, 3)`, non-`reduce_only` parent, matching `parent_order_id`, opposite
//!    side & same instrument, exact equal quantity) and strictly validates 2-leg OCO (never
//!    exempted; requires same side, same instrument, and equal quantity).
//! 4. `orders_open ∪ orders_inflight` deduplication by `ClientOrderId`, `account_id` isolation,
//!    and `ContingencyType::Oco | ContingencyType::Ouo` max-grouping prevent double-counting or
//!    under-counting reserved exit quantity.

#![allow(linker_messages)]

use std::{cell::RefCell, rc::Rc, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use nautilus_alpaca::{
    ALPACA_VENUE, AlpacaCredential, AlpacaEnvironment, AlpacaError, AlpacaExecClientConfig,
    AlpacaExecutionClient, AlpacaOrderClass, build_order_list_request,
    http::{AlpacaAccountConfigurationsResponse, AlpacaAccountResponse},
};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    messages::{
        ExecutionEvent,
        execution::{SubmitOrder, SubmitOrderList},
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{ContingencyType, LiquiditySide, OmsType, OrderSide, OrderType, TimeInForce, TriggerType},
    events::{
        OrderAccepted, OrderEventAny, OrderFilled, OrderPendingCancel, OrderPendingUpdate,
        OrderSubmitted,
    },
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, PositionId, StrategyId,
        Symbol, TradeId, TraderId, VenueOrderId,
    },
    instruments::{Equity, InstrumentAny},
    orders::{LimitOrder, MarketOrder, Order, OrderAny, OrderList, StopMarketOrder},
    position::Position,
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

fn ensure_equity_instrument(cache: &Rc<RefCell<Cache>>, symbol: &str) -> InstrumentAny {
    let mut c = cache.borrow_mut();
    let inst_id = InstrumentId::from(format!("{symbol}.ALPACA").as_str());
    if let Some(existing) = c.instrument(&inst_id) {
        return existing.clone();
    }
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
    c.add_instrument(inst.clone()).unwrap();
    inst
}

fn seed_long_equity_position_for_account(
    cache: &Rc<RefCell<Cache>>,
    account_id: &str,
    symbol: &str,
    qty: &str,
    price: &str,
) {
    let inst = ensure_equity_instrument(cache, symbol);
    let inst_id = InstrumentId::from(format!("{symbol}.ALPACA").as_str());
    let fill = OrderFilled::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("STRAT-001"),
        inst_id,
        ClientOrderId::from(format!("CID-OPEN-{account_id}-{symbol}").as_str()),
        VenueOrderId::from(format!("VEN-OPEN-{account_id}-{symbol}").as_str()),
        AccountId::from(account_id),
        TradeId::from(format!("TRD-OPEN-{account_id}-{symbol}").as_str()),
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
        Some(PositionId::new(format!("POS-{account_id}-{symbol}").as_str())),
        Some(Money::from("0.00 USD")),
        None,
    );
    let pos = Position::new(&inst, fill);
    cache
        .borrow_mut()
        .add_position_without_order(&pos, OmsType::Netting)
        .unwrap();
}

#[allow(clippy::too_many_arguments)]
fn make_limit_order(
    symbol: &str,
    cid: &str,
    side: OrderSide,
    qty: &str,
    limit_px: &str,
    reduce_only: bool,
    contingency: Option<ContingencyType>,
    order_list_id: Option<OrderListId>,
    linked: Option<Vec<ClientOrderId>>,
    parent_order_id: Option<ClientOrderId>,
) -> OrderAny {
    OrderAny::Limit(
        LimitOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
            ClientOrderId::from(cid),
            side,
            Quantity::from(qty),
            Price::from(limit_px),
            TimeInForce::Gtc,
            None,
            false,
            reduce_only,
            false,
            None,
            None,
            None,
            contingency,
            order_list_id,
            linked,
            parent_order_id,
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

#[allow(clippy::too_many_arguments)]
fn make_stop_market_order(
    symbol: &str,
    cid: &str,
    side: OrderSide,
    qty: &str,
    stop_px: &str,
    reduce_only: bool,
    contingency: Option<ContingencyType>,
    order_list_id: Option<OrderListId>,
    linked: Option<Vec<ClientOrderId>>,
    parent_order_id: Option<ClientOrderId>,
) -> OrderAny {
    OrderAny::StopMarket(
        StopMarketOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
            ClientOrderId::from(cid),
            side,
            Quantity::from(qty),
            Price::from(stop_px),
            TriggerType::Default,
            TimeInForce::Gtc,
            None,
            reduce_only,
            false,
            None,
            None,
            None,
            contingency,
            order_list_id,
            linked,
            parent_order_id,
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

fn make_market_order(
    symbol: &str,
    cid: &str,
    side: OrderSide,
    qty: &str,
    reduce_only: bool,
    parent_order_id: Option<ClientOrderId>,
) -> OrderAny {
    OrderAny::Market(
        MarketOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("STRAT-001"),
            InstrumentId::from(format!("{symbol}.ALPACA").as_str()),
            ClientOrderId::from(cid),
            side,
            Quantity::from(qty),
            TimeInForce::Day,
            UUID4::new(),
            UnixNanos::from(1_700_000_000_000_000_000u64),
            reduce_only,
            false,
            None,
            None,
            None,
            parent_order_id,
            None,
            None,
            None,
            None,
        )
        .unwrap(),
    )
}

fn seed_submitted_order(cache: &mut Cache, account_id: &str, order: OrderAny) {
    let sub_ev = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        AccountId::from(account_id),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_001u64),
        UnixNanos::from(1_700_000_000_000_000_001u64),
    ));
    cache
        .add_order(order, None, Some(ClientId::from(ALPACA_VENUE)), false)
        .unwrap();
    cache.update_order(&sub_ev).unwrap();
}

fn seed_accepted_order(cache: &mut Cache, account_id: &str, order: OrderAny, vid: &str) {
    let acc_ev = OrderEventAny::Accepted(OrderAccepted::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        VenueOrderId::from(vid),
        AccountId::from(account_id),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_002u64),
        UnixNanos::from(1_700_000_000_000_000_002u64),
        false,
    ));
    seed_submitted_order(cache, account_id, order);
    cache.update_order(&acc_ev).unwrap();
}

fn seed_pending_update_order(cache: &mut Cache, account_id: &str, order: OrderAny, vid: &str) {
    let pu_ev = OrderEventAny::PendingUpdate(OrderPendingUpdate::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        Some(AccountId::from(account_id)),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_003u64),
        UnixNanos::from(1_700_000_000_000_000_003u64),
        false,
        Some(VenueOrderId::from(vid)),
    ));
    seed_accepted_order(cache, account_id, order, vid);
    cache.update_order(&pu_ev).unwrap();
}

fn seed_pending_cancel_order(cache: &mut Cache, account_id: &str, order: OrderAny, vid: &str) {
    let pc_ev = OrderEventAny::PendingCancel(OrderPendingCancel::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        Some(AccountId::from(account_id)),
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_003u64),
        UnixNanos::from(1_700_000_000_000_000_003u64),
        false,
        Some(VenueOrderId::from(vid)),
    ));
    seed_accepted_order(cache, account_id, order, vid);
    cache.update_order(&pc_ev).unwrap();
}

fn submit_single(
    client: &mut AlpacaExecutionClient,
    cache: &Rc<RefCell<Cache>>,
    order: &OrderAny,
    ts: u64,
) {
    cache
        .borrow_mut()
        .add_order(order.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
        .unwrap();
    client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            order.instrument_id(),
            order.client_order_id(),
            order.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(ts),
            None,
        ))
        .unwrap();
}

fn submit_list(
    client: &mut AlpacaExecutionClient,
    cache: &Rc<RefCell<Cache>>,
    list_id: OrderListId,
    instrument_id: InstrumentId,
    orders: &[OrderAny],
    ts: u64,
) {
    let ol = OrderList::new(
        list_id,
        instrument_id,
        StrategyId::from("STRAT-001"),
        orders.iter().map(Order::client_order_id).collect(),
        UnixNanos::from(ts),
    );
    {
        let mut c = cache.borrow_mut();
        for o in orders {
            c.add_order(o.clone(), None, Some(ClientId::from(ALPACA_VENUE)), false)
                .unwrap();
        }
        c.add_order_list(ol.clone()).unwrap();
    }
    client
        .submit_order_list(SubmitOrderList::new(
            TraderId::from("TRADER-001"),
            Some(ClientId::from(ALPACA_VENUE)),
            StrategyId::from("STRAT-001"),
            ol,
            orders.iter().map(|o| o.init_event().clone()).collect(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(ts),
            None,
        ))
        .unwrap();
}

async fn expect_all_denied(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    expected_cids: &[&str],
    context: &str,
) {
    let mut denied_ids = Vec::with_capacity(expected_cids.len());
    for _ in 0..expected_cids.len() {
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap_or_else(|_| panic!("{context}: timed out waiting for OrderDenied"))
            .unwrap_or_else(|| panic!("{context}: channel closed before OrderDenied"));
        match ev {
            ExecutionEvent::Order(OrderEventAny::Denied(d)) => {
                denied_ids.push(d.client_order_id.as_str().to_string());
            }
            other => panic!("{context}: expected OrderDenied, got {other:?}"),
        }
    }
    denied_ids.sort();
    let mut expected: Vec<String> = expected_cids.iter().map(|s| (*s).to_string()).collect();
    expected.sort();
    assert_eq!(denied_ids, expected, "{context}: denied CIDs mismatch");
}

async fn expect_all_accepted(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    expected_cids: &[&str],
    context: &str,
) {
    let mut accepted_ids = Vec::with_capacity(expected_cids.len());
    for _ in 0..(expected_cids.len() * 3) {
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap_or_else(|_| panic!("{context}: timed out waiting for OrderAccepted"))
            .unwrap_or_else(|| panic!("{context}: channel closed before OrderAccepted"));
        match ev {
            ExecutionEvent::Order(OrderEventAny::Accepted(a)) => {
                accepted_ids.push(a.client_order_id.as_str().to_string());
                if accepted_ids.len() == expected_cids.len() {
                    break;
                }
            }
            ExecutionEvent::Order(OrderEventAny::Submitted(_)) => {}
            other => panic!("{context}: unexpected event while awaiting Accepted: {other:?}"),
        }
    }
    accepted_ids.sort();
    let mut expected: Vec<String> = expected_cids.iter().map(|s| (*s).to_string()).collect();
    expected.sort();
    assert_eq!(accepted_ids, expected, "{context}: accepted CIDs mismatch");
}

// =================================================================================================
// 1. DTO Option<bool> Deserialization & Fail-Closed connect() Matrix
// =================================================================================================

#[test]
fn test_account_and_config_dtos_deserialize_missing_or_null_flags_as_none() {
    let acct_missing: AlpacaAccountResponse = serde_json::from_str(
        r#"{"id":"acc-1","account_number":"PA1","status":"ACTIVE","currency":"USD","cash":"1000","equity":"1000","buying_power":"2000"}"#,
    )
    .unwrap();
    assert_eq!(
        acct_missing.shorting_enabled, None,
        "omitted shorting_enabled MUST deserialize to None (no Fail-Open default)"
    );

    let acct_null: AlpacaAccountResponse = serde_json::from_str(
        r#"{"id":"acc-1","account_number":"PA1","status":"ACTIVE","currency":"USD","cash":"1000","equity":"1000","buying_power":"2000","shorting_enabled":null}"#,
    )
    .unwrap();
    assert_eq!(acct_null.shorting_enabled, None);

    let acct_false: AlpacaAccountResponse = serde_json::from_str(
        r#"{"id":"acc-1","account_number":"PA1","status":"ACTIVE","currency":"USD","cash":"1000","equity":"1000","buying_power":"2000","shorting_enabled":false}"#,
    )
    .unwrap();
    assert_eq!(acct_false.shorting_enabled, Some(false));

    let acct_true: AlpacaAccountResponse = serde_json::from_str(
        r#"{"id":"acc-1","account_number":"PA1","status":"ACTIVE","currency":"USD","cash":"1000","equity":"1000","buying_power":"2000","shorting_enabled":true}"#,
    )
    .unwrap();
    assert_eq!(acct_true.shorting_enabled, Some(true));

    let cfg_empty: AlpacaAccountConfigurationsResponse = serde_json::from_str("{}").unwrap();
    assert_eq!(
        cfg_empty.no_shorting, None,
        "omitted no_shorting MUST deserialize to None"
    );
    assert_eq!(
        cfg_empty.suspend_trade, None,
        "omitted suspend_trade MUST deserialize to None"
    );

    let cfg_nulls: AlpacaAccountConfigurationsResponse =
        serde_json::from_str(r#"{"no_shorting":null,"suspend_trade":null}"#).unwrap();
    assert_eq!(cfg_nulls.no_shorting, None);
    assert_eq!(cfg_nulls.suspend_trade, None);

    let cfg_safe: AlpacaAccountConfigurationsResponse =
        serde_json::from_str(r#"{"no_shorting":true,"suspend_trade":false}"#).unwrap();
    assert_eq!(cfg_safe.no_shorting, Some(true));
    assert_eq!(cfg_safe.suspend_trade, Some(false));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_connect_fail_closed_on_missing_null_or_unsafe_shorting_and_suspend_flags() {
    let safe_acct = r#"{"id":"acc-1","account_number":"PA1","status":"ACTIVE","currency":"USD","cash":"100000","equity":"100000","buying_power":"200000","shorting_enabled":false}"#;
    let safe_cfg = r#"{"no_shorting":true,"suspend_trade":false,"dtbp_check":"both"}"#;

    let cases = [
        (
            "shorting_enabled omitted",
            r#"{"id":"acc-1","account_number":"PA1","status":"ACTIVE","currency":"USD","cash":"100000","equity":"100000","buying_power":"200000"}"#,
            safe_cfg,
            false,
        ),
        (
            "shorting_enabled null",
            r#"{"id":"acc-1","account_number":"PA1","status":"ACTIVE","currency":"USD","cash":"100000","equity":"100000","buying_power":"200000","shorting_enabled":null}"#,
            safe_cfg,
            false,
        ),
        (
            "shorting_enabled true",
            r#"{"id":"acc-1","account_number":"PA1","status":"ACTIVE","currency":"USD","cash":"100000","equity":"100000","buying_power":"200000","shorting_enabled":true}"#,
            safe_cfg,
            false,
        ),
        (
            "no_shorting omitted",
            safe_acct,
            r#"{"suspend_trade":false,"dtbp_check":"both"}"#,
            false,
        ),
        (
            "no_shorting null",
            safe_acct,
            r#"{"no_shorting":null,"suspend_trade":false,"dtbp_check":"both"}"#,
            false,
        ),
        (
            "no_shorting false",
            safe_acct,
            r#"{"no_shorting":false,"suspend_trade":false,"dtbp_check":"both"}"#,
            false,
        ),
        (
            "suspend_trade omitted",
            safe_acct,
            r#"{"no_shorting":true,"dtbp_check":"both"}"#,
            false,
        ),
        (
            "suspend_trade null",
            safe_acct,
            r#"{"no_shorting":true,"suspend_trade":null,"dtbp_check":"both"}"#,
            false,
        ),
        (
            "suspend_trade true",
            safe_acct,
            r#"{"no_shorting":true,"suspend_trade":true,"dtbp_check":"both"}"#,
            false,
        ),
        ("all config flags omitted", safe_acct, r#"{}"#, false),
        ("all flags explicitly safe", safe_acct, safe_cfg, true),
    ];

    for (label, acct_body, cfg_body, expect_ok) in cases {
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_base_url = format!("http://{}", http_listener.local_addr().unwrap());

        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_url = format!("ws://{}/stream", ws_listener.local_addr().unwrap());

        let acct_owned = acct_body.to_string();
        let cfg_owned = cfg_body.to_string();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let http_srv = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    res = http_listener.accept() => {
                        let Ok((mut s, _)) = res else { break; };
                        let (_m, path, _) = read_http_request(&mut s).await;
                        if path == "/v2/account" {
                            write_http_response(&mut s, "200 OK", &acct_owned).await;
                        } else if path == "/v2/account/configurations" {
                            write_http_response(&mut s, "200 OK", &cfg_owned).await;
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
            assert!(client.is_connected(), "{label}: expected connected=true");
        } else {
            assert!(
                res.is_err(),
                "{label}: expected connect() Err (Fail-Closed), got Ok"
            );
            assert!(
                !client.is_connected(),
                "{label}: failed connect() must leave client disconnected"
            );
        }

        let _ = stop_tx.send(());
        let _ = http_srv.await;
        let _ = ws_srv.await;
    }
}

// =================================================================================================
// 2. Single submit_order: ZERO parent_order_id Exemption
// =================================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_single_submit_order_has_zero_parent_order_id_exemption() {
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
                    let sym = v["symbol"].as_str().unwrap_or("AAPL").to_string();
                    post_cids_srv.lock().push(cid.clone());
                    let resp = format!(
                        r#"{{"id":"VEN-SINGLE-{seq}","client_order_id":"{cid}","created_at":"2026-03-31T15:00:00Z","submitted_at":"2026-03-31T15:00:00Z","symbol":"{sym}","qty":"{qty}","filled_qty":"0","order_class":"simple","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"accepted"}}"#
                    );
                    write_http_response(&mut s, "200 OK", &resp).await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    ensure_equity_instrument(&cache, "NVDA");

    // Seed an actual open BUY order in cache so we prove even referencing an existing parent
    // order in single submit_order grants ZERO exemption without a covering open position.
    let open_parent_buy = make_limit_order(
        "NVDA",
        "CID-REAL-OPEN-BUY",
        OrderSide::Buy,
        "25",
        "130.00",
        false,
        None,
        None,
        None,
        None,
    );
    {
        let mut c = cache.borrow_mut();
        seed_accepted_order(&mut c, "ALPACA-001", open_parent_buy, "VEN-REAL-OPEN-BUY");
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

    // Case A: Standalone reduce_only StopMarket with fake parent_order_id and 0 position -> Denied
    let ro_stop_fake_parent = make_stop_market_order(
        "NVDA",
        "CID-RO-STOP-FAKE-PARENT",
        OrderSide::Sell,
        "10",
        "120.00",
        true,
        None,
        None,
        None,
        Some(ClientOrderId::from("CID-NONEXISTENT-PARENT")),
    );
    submit_single(&mut client, &cache, &ro_stop_fake_parent, 1_700_000_000_000_000_010);
    expect_all_denied(&mut rx, &["CID-RO-STOP-FAKE-PARENT"], "Case A fake parent").await;

    // Case B: Standalone reduce_only Limit referencing REAL open BUY parent with 0 position -> Denied
    let ro_limit_real_parent = make_limit_order(
        "NVDA",
        "CID-RO-LIMIT-REAL-PARENT",
        OrderSide::Sell,
        "25",
        "150.00",
        true,
        None,
        None,
        None,
        Some(ClientOrderId::from("CID-REAL-OPEN-BUY")),
    );
    submit_single(&mut client, &cache, &ro_limit_real_parent, 1_700_000_000_000_000_011);
    expect_all_denied(&mut rx, &["CID-RO-LIMIT-REAL-PARENT"], "Case B real open parent").await;

    // Case C: Standalone reduce_only Market referencing REAL open BUY parent with 0 position -> Denied
    let ro_mkt_real_parent = make_market_order(
        "NVDA",
        "CID-RO-MKT-REAL-PARENT",
        OrderSide::Sell,
        "10",
        true,
        Some(ClientOrderId::from("CID-REAL-OPEN-BUY")),
    );
    submit_single(&mut client, &cache, &ro_mkt_real_parent, 1_700_000_000_000_000_012);
    expect_all_denied(&mut rx, &["CID-RO-MKT-REAL-PARENT"], "Case C market with parent").await;
    assert!(
        post_cids.lock().is_empty(),
        "none of the uncovered single reduce_only orders with parent_order_id may reach HTTP"
    );

    // Case D: With Long 50 AAPL + existing committed Sell 30 -> remaining 20.
    // Qty 21 with parent_order_id -> Denied; Qty 20 with parent_order_id -> Accepted.
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "AAPL", "50", "200.00");
    let existing_30 = make_stop_market_order(
        "AAPL",
        "CID-AAPL-COMMITTED-30",
        OrderSide::Sell,
        "30",
        "185.00",
        true,
        None,
        None,
        None,
        None,
    );
    {
        let mut c = cache.borrow_mut();
        seed_accepted_order(&mut c, "ALPACA-001", existing_30, "VEN-AAPL-COMMITTED-30");
    }

    let over_21 = make_stop_market_order(
        "AAPL",
        "CID-AAPL-PARENTED-OVER-21",
        OrderSide::Sell,
        "21",
        "190.00",
        true,
        None,
        None,
        None,
        Some(ClientOrderId::from("CID-REAL-OPEN-BUY")),
    );
    submit_single(&mut client, &cache, &over_21, 1_700_000_000_000_000_013);
    expect_all_denied(&mut rx, &["CID-AAPL-PARENTED-OVER-21"], "Case D over capacity").await;
    assert!(post_cids.lock().is_empty());

    let exact_20 = make_stop_market_order(
        "AAPL",
        "CID-AAPL-PARENTED-EXACT-20",
        OrderSide::Sell,
        "20",
        "190.00",
        true,
        None,
        None,
        None,
        Some(ClientOrderId::from("CID-REAL-OPEN-BUY")),
    );
    submit_single(&mut client, &cache, &exact_20, 1_700_000_000_000_000_014);
    expect_all_accepted(&mut rx, &["CID-AAPL-PARENTED-EXACT-20"], "Case D exact capacity").await;
    assert_eq!(*post_cids.lock(), vec!["CID-AAPL-PARENTED-EXACT-20".to_string()]);

    let _ = stop_tx.send(());
    let _ = srv.await;
}

// =================================================================================================
// 3. Multi-leg submit_order_list: Valid OTO/Bracket Child Exemption & Forged Child Rejection
// =================================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_submit_order_list_valid_2leg_oto_and_3leg_bracket_reduce_only_children_exempted() {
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
                    let (_m, _p, body) = read_http_request(&mut s).await;
                    *post_hits_srv.lock() += 1;
                    let v: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
                    let order_class = v["order_class"].as_str().unwrap_or("");
                    if order_class == "oto" {
                        write_http_response(
                            &mut s,
                            "200 OK",
                            r#"{
                                "id":"VEN-OTO-PARENT",
                                "client_order_id":"CID-OTO-PARENT",
                                "created_at":"2026-03-31T15:00:00Z",
                                "submitted_at":"2026-03-31T15:00:00Z",
                                "symbol":"AAPL",
                                "qty":"25",
                                "filled_qty":"0",
                                "order_class":"oto",
                                "type":"limit",
                                "side":"buy",
                                "time_in_force":"gtc",
                                "limit_price":"200.00",
                                "status":"accepted",
                                "legs":[{
                                    "id":"VEN-OTO-SL",
                                    "client_order_id":"CID-OTO-SL",
                                    "created_at":"2026-03-31T15:00:00Z",
                                    "submitted_at":"2026-03-31T15:00:00Z",
                                    "symbol":"AAPL",
                                    "qty":"25",
                                    "filled_qty":"0",
                                    "order_class":"oto",
                                    "type":"stop",
                                    "side":"sell",
                                    "time_in_force":"gtc",
                                    "stop_price":"190.00",
                                    "status":"held"
                                }]
                            }"#,
                        )
                        .await;
                    } else if order_class == "bracket" {
                        write_http_response(
                            &mut s,
                            "200 OK",
                            r#"{
                                "id":"VEN-BRK-PARENT",
                                "client_order_id":"CID-BRK-PARENT",
                                "created_at":"2026-03-31T15:00:00Z",
                                "submitted_at":"2026-03-31T15:00:00Z",
                                "symbol":"TSLA",
                                "qty":"30",
                                "filled_qty":"0",
                                "order_class":"bracket",
                                "type":"limit",
                                "side":"buy",
                                "time_in_force":"gtc",
                                "limit_price":"250.00",
                                "status":"accepted",
                                "legs":[
                                    {
                                        "id":"VEN-BRK-TP",
                                        "client_order_id":"CID-BRK-TP",
                                        "created_at":"2026-03-31T15:00:00Z",
                                        "submitted_at":"2026-03-31T15:00:00Z",
                                        "symbol":"TSLA",
                                        "qty":"30",
                                        "filled_qty":"0",
                                        "order_class":"bracket",
                                        "type":"limit",
                                        "side":"sell",
                                        "time_in_force":"gtc",
                                        "limit_price":"280.00",
                                        "status":"held"
                                    },
                                    {
                                        "id":"VEN-BRK-SL",
                                        "client_order_id":"CID-BRK-SL",
                                        "created_at":"2026-03-31T15:00:00Z",
                                        "submitted_at":"2026-03-31T15:00:00Z",
                                        "symbol":"TSLA",
                                        "qty":"30",
                                        "filled_qty":"0",
                                        "order_class":"bracket",
                                        "type":"stop",
                                        "side":"sell",
                                        "time_in_force":"gtc",
                                        "stop_price":"235.00",
                                        "status":"held"
                                    }
                                ]
                            }"#,
                        )
                        .await;
                    } else {
                        write_http_response(&mut s, "422 Unprocessable Entity", "{}").await;
                    }
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    // ZERO open positions seeded — valid OTO/Bracket children must be exempted!
    ensure_equity_instrument(&cache, "AAPL");
    ensure_equity_instrument(&cache, "TSLA");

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

    // 1. Valid 2-leg OTO: non-reduce_only Buy parent + reduce_only Sell child (matching parent_order_id, instrument, qty)
    let oto_id = OrderListId::from("OL-VALID-OTO");
    let oto_parent = make_limit_order(
        "AAPL",
        "CID-OTO-PARENT",
        OrderSide::Buy,
        "25",
        "200.00",
        false,
        Some(ContingencyType::Oto),
        Some(oto_id),
        Some(vec![ClientOrderId::from("CID-OTO-SL")]),
        None,
    );
    let oto_sl = make_stop_market_order(
        "AAPL",
        "CID-OTO-SL",
        OrderSide::Sell,
        "25",
        "190.00",
        true,
        None,
        Some(oto_id),
        None,
        Some(ClientOrderId::from("CID-OTO-PARENT")),
    );
    submit_list(
        &mut client,
        &cache,
        oto_id,
        InstrumentId::from("AAPL.ALPACA"),
        &[oto_parent, oto_sl],
        1_700_000_000_000_000_020,
    );
    expect_all_accepted(&mut rx, &["CID-OTO-PARENT", "CID-OTO-SL"], "valid 2-leg OTO").await;

    // 2. Valid 3-leg Bracket: non-reduce_only Buy parent + reduce_only Sell TP & SL children
    let brk_id = OrderListId::from("OL-VALID-BRACKET");
    let brk_parent = make_limit_order(
        "TSLA",
        "CID-BRK-PARENT",
        OrderSide::Buy,
        "30",
        "250.00",
        false,
        Some(ContingencyType::Oto),
        Some(brk_id),
        Some(vec![
            ClientOrderId::from("CID-BRK-TP"),
            ClientOrderId::from("CID-BRK-SL"),
        ]),
        None,
    );
    let brk_tp = make_limit_order(
        "TSLA",
        "CID-BRK-TP",
        OrderSide::Sell,
        "30",
        "280.00",
        true,
        Some(ContingencyType::Oco),
        Some(brk_id),
        Some(vec![ClientOrderId::from("CID-BRK-SL")]),
        Some(ClientOrderId::from("CID-BRK-PARENT")),
    );
    let brk_sl = make_stop_market_order(
        "TSLA",
        "CID-BRK-SL",
        OrderSide::Sell,
        "30",
        "235.00",
        true,
        Some(ContingencyType::Oco),
        Some(brk_id),
        Some(vec![ClientOrderId::from("CID-BRK-TP")]),
        Some(ClientOrderId::from("CID-BRK-PARENT")),
    );
    submit_list(
        &mut client,
        &cache,
        brk_id,
        InstrumentId::from("TSLA.ALPACA"),
        &[brk_parent, brk_tp, brk_sl],
        1_700_000_000_000_000_021,
    );
    expect_all_accepted(
        &mut rx,
        &["CID-BRK-PARENT", "CID-BRK-TP", "CID-BRK-SL"],
        "valid 3-leg Bracket",
    )
    .await;
    assert_eq!(*post_hits.lock(), 2);

    let _ = stop_tx.send(());
    let _ = srv.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_submit_order_list_forged_oto_bracket_children_rejected_fail_closed() {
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
                    write_http_response(&mut s, "500 Internal Server Error", "{}").await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    // ZERO open positions seeded.
    ensure_equity_instrument(&cache, "AAPL");
    ensure_equity_instrument(&cache, "MSFT");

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

    // 1. Parent itself is reduce_only=true -> NOT a valid entry parent -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-PARENT-RO");
        let p = make_limit_order(
            "AAPL",
            "CID-F1-P",
            OrderSide::Buy,
            "20",
            "200.00",
            true,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F1-C")]),
            None,
        );
        let c = make_stop_market_order(
            "AAPL",
            "CID-F1-C",
            OrderSide::Sell,
            "20",
            "190.00",
            true,
            None,
            Some(ol_id),
            None,
            Some(ClientOrderId::from("CID-F1-P")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, c],
            1_700_000_000_000_000_030,
        );
        expect_all_denied(&mut rx, &["CID-F1-P", "CID-F1-C"], "parent reduce_only=true").await;
    }

    // 2. Child missing parent_order_id (None) -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-NO-PID");
        let p = make_limit_order(
            "AAPL",
            "CID-F2-P",
            OrderSide::Buy,
            "20",
            "200.00",
            false,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F2-C")]),
            None,
        );
        let c = make_stop_market_order(
            "AAPL",
            "CID-F2-C",
            OrderSide::Sell,
            "20",
            "190.00",
            true,
            None,
            Some(ol_id),
            None,
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, c],
            1_700_000_000_000_000_031,
        );
        expect_all_denied(&mut rx, &["CID-F2-P", "CID-F2-C"], "child parent_order_id=None").await;
    }

    // 3. Child parent_order_id points to wrong CID -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-WRONG-PID");
        let p = make_limit_order(
            "AAPL",
            "CID-F3-P",
            OrderSide::Buy,
            "20",
            "200.00",
            false,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F3-C")]),
            None,
        );
        let c = make_stop_market_order(
            "AAPL",
            "CID-F3-C",
            OrderSide::Sell,
            "20",
            "190.00",
            true,
            None,
            Some(ol_id),
            None,
            Some(ClientOrderId::from("CID-OTHER-PARENT")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, c],
            1_700_000_000_000_000_032,
        );
        expect_all_denied(&mut rx, &["CID-F3-P", "CID-F3-C"], "wrong parent_order_id").await;
    }

    // 4. Child same side as parent (Buy + Buy) -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-SAME-SIDE");
        let p = make_limit_order(
            "AAPL",
            "CID-F4-P",
            OrderSide::Buy,
            "20",
            "200.00",
            false,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F4-C")]),
            None,
        );
        let c = make_stop_market_order(
            "AAPL",
            "CID-F4-C",
            OrderSide::Buy,
            "20",
            "210.00",
            true,
            None,
            Some(ol_id),
            None,
            Some(ClientOrderId::from("CID-F4-P")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, c],
            1_700_000_000_000_000_033,
        );
        expect_all_denied(&mut rx, &["CID-F4-P", "CID-F4-C"], "same side as parent").await;
    }

    // 5. Child different instrument from parent (AAPL vs MSFT) -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-DIFF-INST");
        let p = make_limit_order(
            "AAPL",
            "CID-F5-P",
            OrderSide::Buy,
            "20",
            "200.00",
            false,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F5-C")]),
            None,
        );
        let c = make_stop_market_order(
            "MSFT",
            "CID-F5-C",
            OrderSide::Sell,
            "20",
            "390.00",
            true,
            None,
            Some(ol_id),
            None,
            Some(ClientOrderId::from("CID-F5-P")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, c],
            1_700_000_000_000_000_034,
        );
        expect_all_denied(&mut rx, &["CID-F5-P", "CID-F5-C"], "different instrument").await;
    }

    // 6. Child quantity larger than parent (21 vs 20) -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-QTY-LARGER");
        let p = make_limit_order(
            "AAPL",
            "CID-F6-P",
            OrderSide::Buy,
            "20",
            "200.00",
            false,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F6-C")]),
            None,
        );
        let c = make_stop_market_order(
            "AAPL",
            "CID-F6-C",
            OrderSide::Sell,
            "21",
            "190.00",
            true,
            None,
            Some(ol_id),
            None,
            Some(ClientOrderId::from("CID-F6-P")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, c],
            1_700_000_000_000_000_035,
        );
        expect_all_denied(&mut rx, &["CID-F6-P", "CID-F6-C"], "child qty larger").await;
    }

    // 7. Child quantity smaller than parent (15 vs 20; exact equal required) -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-QTY-SMALLER");
        let p = make_limit_order(
            "AAPL",
            "CID-F7-P",
            OrderSide::Buy,
            "20",
            "200.00",
            false,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F7-C")]),
            None,
        );
        let c = make_stop_market_order(
            "AAPL",
            "CID-F7-C",
            OrderSide::Sell,
            "15",
            "190.00",
            true,
            None,
            Some(ol_id),
            None,
            Some(ClientOrderId::from("CID-F7-P")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, c],
            1_700_000_000_000_000_036,
        );
        expect_all_denied(&mut rx, &["CID-F7-P", "CID-F7-C"], "child qty smaller").await;
    }

    // 8. 3-leg Bracket where TP matches qty=20 but SL has qty=25 -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-BRK-MISMATCH");
        let p = make_limit_order(
            "AAPL",
            "CID-F8-P",
            OrderSide::Buy,
            "20",
            "200.00",
            false,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![
                ClientOrderId::from("CID-F8-TP"),
                ClientOrderId::from("CID-F8-SL"),
            ]),
            None,
        );
        let tp = make_limit_order(
            "AAPL",
            "CID-F8-TP",
            OrderSide::Sell,
            "20",
            "220.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F8-SL")]),
            Some(ClientOrderId::from("CID-F8-P")),
        );
        let sl = make_stop_market_order(
            "AAPL",
            "CID-F8-SL",
            OrderSide::Sell,
            "25",
            "190.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F8-TP")]),
            Some(ClientOrderId::from("CID-F8-P")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, tp, sl],
            1_700_000_000_000_000_037,
        );
        expect_all_denied(
            &mut rx,
            &["CID-F8-P", "CID-F8-TP", "CID-F8-SL"],
            "3-leg bracket mismatched SL qty",
        )
        .await;
    }

    // 9. 4-leg list (orders.len() == 4, outside (2, 3)) -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-4LEG");
        let p = make_limit_order(
            "AAPL",
            "CID-F9-P",
            OrderSide::Buy,
            "20",
            "200.00",
            false,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![
                ClientOrderId::from("CID-F9-C1"),
                ClientOrderId::from("CID-F9-C2"),
                ClientOrderId::from("CID-F9-C3"),
            ]),
            None,
        );
        let c1 = make_limit_order(
            "AAPL",
            "CID-F9-C1",
            OrderSide::Sell,
            "20",
            "220.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![
                ClientOrderId::from("CID-F9-C2"),
                ClientOrderId::from("CID-F9-C3"),
            ]),
            Some(ClientOrderId::from("CID-F9-P")),
        );
        let c2 = make_stop_market_order(
            "AAPL",
            "CID-F9-C2",
            OrderSide::Sell,
            "20",
            "190.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![
                ClientOrderId::from("CID-F9-C1"),
                ClientOrderId::from("CID-F9-C3"),
            ]),
            Some(ClientOrderId::from("CID-F9-P")),
        );
        let c3 = make_stop_market_order(
            "AAPL",
            "CID-F9-C3",
            OrderSide::Sell,
            "20",
            "185.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![
                ClientOrderId::from("CID-F9-C1"),
                ClientOrderId::from("CID-F9-C2"),
            ]),
            Some(ClientOrderId::from("CID-F9-P")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, c1, c2, c3],
            1_700_000_000_000_000_038,
        );
        expect_all_denied(
            &mut rx,
            &["CID-F9-P", "CID-F9-C1", "CID-F9-C2", "CID-F9-C3"],
            "4-leg list must not be exempted",
        )
        .await;
    }

    // 10. 3-leg Bracket where child 2 points parent_order_id to sibling child 1 instead of orders[0] -> Denied
    {
        let ol_id = OrderListId::from("OL-FORGE-BRK-SIBLING-PID");
        let p = make_limit_order(
            "AAPL",
            "CID-F10-P",
            OrderSide::Buy,
            "20",
            "200.00",
            false,
            Some(ContingencyType::Oto),
            Some(ol_id),
            Some(vec![
                ClientOrderId::from("CID-F10-TP"),
                ClientOrderId::from("CID-F10-SL"),
            ]),
            None,
        );
        let tp = make_limit_order(
            "AAPL",
            "CID-F10-TP",
            OrderSide::Sell,
            "20",
            "220.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F10-SL")]),
            Some(ClientOrderId::from("CID-F10-P")),
        );
        let sl = make_stop_market_order(
            "AAPL",
            "CID-F10-SL",
            OrderSide::Sell,
            "20",
            "190.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-F10-TP")]),
            Some(ClientOrderId::from("CID-F10-TP")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[p, tp, sl],
            1_700_000_000_000_000_039,
        );
        expect_all_denied(
            &mut rx,
            &["CID-F10-P", "CID-F10-TP", "CID-F10-SL"],
            "3-leg bracket child pointing to sibling instead of orders[0]",
        )
        .await;
    }

    assert_eq!(
        *post_hits.lock(),
        0,
        "all forged/invalid OTO/Bracket lists MUST be denied locally with 0 HTTP POSTs"
    );

    let _ = stop_tx.send(());
    let _ = srv.await;
}

// =================================================================================================
// 4. 2-leg OCO Validation: Never Exempted; Same Side, Same Instrument, Equal Quantity Required
// =================================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_submit_order_list_2leg_oco_never_exempted_and_validates_side_instrument_qty() {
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
                            "id":"VEN-OCO-VALID-TP",
                            "client_order_id":"CID-OCO-VALID-TP",
                            "created_at":"2026-03-31T15:00:00Z",
                            "submitted_at":"2026-03-31T15:00:00Z",
                            "symbol":"AAPL",
                            "qty":"40",
                            "filled_qty":"0",
                            "order_class":"oco",
                            "type":"limit",
                            "side":"sell",
                            "time_in_force":"gtc",
                            "limit_price":"230.00",
                            "status":"accepted",
                            "legs":[{
                                "id":"VEN-OCO-VALID-SL",
                                "client_order_id":"CID-OCO-VALID-SL",
                                "created_at":"2026-03-31T15:00:00Z",
                                "submitted_at":"2026-03-31T15:00:00Z",
                                "symbol":"AAPL",
                                "qty":"40",
                                "filled_qty":"0",
                                "order_class":"oco",
                                "type":"stop",
                                "side":"sell",
                                "time_in_force":"gtc",
                                "stop_price":"185.00",
                                "status":"held"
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
    ensure_equity_instrument(&cache, "NVDA");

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

    // 1. 2-leg OCO on NVDA with ZERO open position (even if leg 1 sets parent_order_id=Some(leg 0))
    //    MUST NOT be exempted -> Denied with 0 HTTP hits!
    {
        let ol_id = OrderListId::from("OL-OCO-NO-POS");
        let tp = make_limit_order(
            "NVDA",
            "CID-OCO-NOPOS-TP",
            OrderSide::Sell,
            "20",
            "150.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-NOPOS-SL")]),
            None,
        );
        let sl = make_stop_market_order(
            "NVDA",
            "CID-OCO-NOPOS-SL",
            OrderSide::Sell,
            "20",
            "120.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-NOPOS-TP")]),
            Some(ClientOrderId::from("CID-OCO-NOPOS-TP")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("NVDA.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_040,
        );
        expect_all_denied(
            &mut rx,
            &["CID-OCO-NOPOS-TP", "CID-OCO-NOPOS-SL"],
            "2-leg OCO with 0 position must never be exempted",
        )
        .await;
    }

    // Also test 2-leg OCO disguised with non-reduce_only leg0 Buy + reduce_only leg1 Sell + parent_order_id,
    // when ContingencyType::Oco is declared on legs -> MUST NOT be exempted as OTO -> Denied!
    {
        let ol_id = OrderListId::from("OL-OCO-DISGUISED");
        let leg0 = make_limit_order(
            "NVDA",
            "CID-OCO-DISG-0",
            OrderSide::Buy,
            "20",
            "130.00",
            false,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-DISG-1")]),
            None,
        );
        let leg1 = make_stop_market_order(
            "NVDA",
            "CID-OCO-DISG-1",
            OrderSide::Sell,
            "20",
            "120.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-DISG-0")]),
            Some(ClientOrderId::from("CID-OCO-DISG-0")),
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("NVDA.ALPACA"),
            &[leg0, leg1],
            1_700_000_000_000_000_041,
        );
        expect_all_denied(
            &mut rx,
            &["CID-OCO-DISG-0", "CID-OCO-DISG-1"],
            "2-leg OCO disguised with opposite sides must be denied",
        )
        .await;
    }

    // Seed Long 100 AAPL and Long 100 MSFT so position capacity is NOT the reason for rejection below.
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "AAPL", "100", "200.00");
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "MSFT", "100", "400.00");

    // 2. 2-leg OCO with unequal quantities (reduce_only=true: TP=40, SL=50) -> Denied!
    {
        let ol_id = OrderListId::from("OL-OCO-UNEQ-RO");
        let tp = make_limit_order(
            "AAPL",
            "CID-OCO-UNEQ-RO-TP",
            OrderSide::Sell,
            "40",
            "230.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-UNEQ-RO-SL")]),
            None,
        );
        let sl = make_stop_market_order(
            "AAPL",
            "CID-OCO-UNEQ-RO-SL",
            OrderSide::Sell,
            "50",
            "185.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-UNEQ-RO-TP")]),
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_042,
        );
        expect_all_denied(
            &mut rx,
            &["CID-OCO-UNEQ-RO-TP", "CID-OCO-UNEQ-RO-SL"],
            "2-leg OCO unequal qty (reduce_only=true)",
        )
        .await;
    }

    // 3. 2-leg OCO with unequal quantities (reduce_only=false: TP=40, SL=50) -> Denied!
    {
        let ol_id = OrderListId::from("OL-OCO-UNEQ-NONRO");
        let tp = make_limit_order(
            "AAPL",
            "CID-OCO-UNEQ-NONRO-TP",
            OrderSide::Sell,
            "40",
            "230.00",
            false,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-UNEQ-NONRO-SL")]),
            None,
        );
        let sl = make_stop_market_order(
            "AAPL",
            "CID-OCO-UNEQ-NONRO-SL",
            OrderSide::Sell,
            "50",
            "185.00",
            false,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-UNEQ-NONRO-TP")]),
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_043,
        );
        expect_all_denied(
            &mut rx,
            &["CID-OCO-UNEQ-NONRO-TP", "CID-OCO-UNEQ-NONRO-SL"],
            "2-leg OCO unequal qty (reduce_only=false)",
        )
        .await;
    }

    // 4. 2-leg OCO with mismatched sides (Buy 40 + Sell 40) -> Denied!
    {
        let ol_id = OrderListId::from("OL-OCO-DIFF-SIDE");
        let tp = make_limit_order(
            "AAPL",
            "CID-OCO-SIDE-TP",
            OrderSide::Buy,
            "40",
            "195.00",
            false,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-SIDE-SL")]),
            None,
        );
        let sl = make_stop_market_order(
            "AAPL",
            "CID-OCO-SIDE-SL",
            OrderSide::Sell,
            "40",
            "185.00",
            false,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-SIDE-TP")]),
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_044,
        );
        expect_all_denied(
            &mut rx,
            &["CID-OCO-SIDE-TP", "CID-OCO-SIDE-SL"],
            "2-leg OCO mismatched sides",
        )
        .await;
    }

    // 5. 2-leg OCO with mismatched instruments (AAPL + MSFT, both Sell 40) -> Denied!
    {
        let ol_id = OrderListId::from("OL-OCO-DIFF-INST");
        let tp = make_limit_order(
            "AAPL",
            "CID-OCO-INST-TP",
            OrderSide::Sell,
            "40",
            "230.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-INST-SL")]),
            None,
        );
        let sl = make_stop_market_order(
            "MSFT",
            "CID-OCO-INST-SL",
            OrderSide::Sell,
            "40",
            "385.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-INST-TP")]),
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_045,
        );
        expect_all_denied(
            &mut rx,
            &["CID-OCO-INST-TP", "CID-OCO-INST-SL"],
            "2-leg OCO mismatched instruments",
        )
        .await;
    }

    assert_eq!(
        *post_hits.lock(),
        0,
        "all invalid 2-leg OCO lists MUST be denied locally before HTTP"
    );

    // 6. Valid 2-leg OCO (same side=Sell, same instrument=AAPL, equal qty=40, covered by Long 100) -> Accepted!
    {
        let ol_id = OrderListId::from("OL-OCO-VALID");
        let tp = make_limit_order(
            "AAPL",
            "CID-OCO-VALID-TP",
            OrderSide::Sell,
            "40",
            "230.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-VALID-SL")]),
            None,
        );
        let sl = make_stop_market_order(
            "AAPL",
            "CID-OCO-VALID-SL",
            OrderSide::Sell,
            "40",
            "185.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_id),
            Some(vec![ClientOrderId::from("CID-OCO-VALID-TP")]),
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_046,
        );
        expect_all_accepted(
            &mut rx,
            &["CID-OCO-VALID-TP", "CID-OCO-VALID-SL"],
            "valid 2-leg OCO",
        )
        .await;
    }
    assert_eq!(*post_hits.lock(), 1);

    let _ = stop_tx.send(());
    let _ = srv.await;
}

// =================================================================================================
// 5. orders_open ∪ orders_inflight Dedup, Oco/Ouo Max-Grouping, and account_id Isolation
// =================================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_reduce_only_open_union_inflight_dedup_and_oco_ouo_max_grouping() {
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
                    let sym = v["symbol"].as_str().unwrap_or("AAPL").to_string();
                    let order_class = v["order_class"].as_str().unwrap_or("simple");
                    post_cids_srv.lock().push(cid.clone());
                    let resp = if order_class == "oco" {
                        format!(
                            r#"{{"id":"VEN-DEDUP-TP-{seq}","client_order_id":"{cid}","created_at":"2026-03-31T15:00:00Z","submitted_at":"2026-03-31T15:00:00Z","symbol":"{sym}","qty":"{qty}","filled_qty":"0","order_class":"oco","type":"limit","side":"sell","time_in_force":"gtc","limit_price":"230.00","status":"accepted","legs":[{{"id":"VEN-DEDUP-SL-{seq}","client_order_id":"CID-AMD-OCO-OK-SL","created_at":"2026-03-31T15:00:00Z","submitted_at":"2026-03-31T15:00:00Z","symbol":"{sym}","qty":"{qty}","filled_qty":"0","order_class":"oco","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"135.00","status":"held"}}]}}"#
                        )
                    } else {
                        format!(
                            r#"{{"id":"VEN-DEDUP-{seq}","client_order_id":"{cid}","created_at":"2026-03-31T15:00:00Z","submitted_at":"2026-03-31T15:00:00Z","symbol":"{sym}","qty":"{qty}","filled_qty":"0","order_class":"simple","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"accepted"}}"#
                        )
                    };
                    write_http_response(&mut s, "200 OK", &resp).await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));

    // --- Scenario A: Overlap dedup (PendingUpdate & PendingCancel are in BOTH orders_open and orders_inflight) ---
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "AAPL", "100", "200.00");
    {
        let mut c = cache.borrow_mut();
        let pu_ord = make_stop_market_order(
            "AAPL",
            "CID-AAPL-PU-35",
            OrderSide::Sell,
            "35",
            "185.00",
            true,
            None,
            None,
            None,
            None,
        );
        let pc_ord = make_stop_market_order(
            "AAPL",
            "CID-AAPL-PC-25",
            OrderSide::Sell,
            "25",
            "186.00",
            true,
            None,
            None,
            None,
            None,
        );
        seed_pending_update_order(&mut c, "ALPACA-001", pu_ord, "VEN-AAPL-PU-35");
        seed_pending_cancel_order(&mut c, "ALPACA-001", pc_ord, "VEN-AAPL-PC-25");

        let aapl = InstrumentId::from("AAPL.ALPACA");
        assert_eq!(
            c.orders_open(None, Some(&aapl), None, None, None).len(),
            2,
            "PendingUpdate and PendingCancel orders must both be in orders_open"
        );
        assert_eq!(
            c.orders_inflight(None, Some(&aapl), None, None, None).len(),
            2,
            "PendingUpdate and PendingCancel orders must also both be in orders_inflight"
        );
    }

    // --- Scenario B: Pure inflight (Submitted only, not in orders_open) is counted ---
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "MSFT", "100", "400.00");
    {
        let mut c = cache.borrow_mut();
        let inflight_only = make_stop_market_order(
            "MSFT",
            "CID-MSFT-SUB-65",
            OrderSide::Sell,
            "65",
            "380.00",
            true,
            None,
            None,
            None,
            None,
        );
        seed_submitted_order(&mut c, "ALPACA-001", inflight_only);

        let msft = InstrumentId::from("MSFT.ALPACA");
        assert_eq!(
            c.orders_open(None, Some(&msft), None, None, None).len(),
            0,
            "Submitted-only order must NOT be in orders_open"
        );
        assert_eq!(
            c.orders_inflight(None, Some(&msft), None, None, None).len(),
            1,
            "Submitted-only order must be in orders_inflight"
        );
    }

    // --- Scenario C: ContingencyType::Ouo & ContingencyType::Oco max-grouping across open ∪ inflight ---
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "NVDA", "100", "140.00");
    {
        let mut c = cache.borrow_mut();
        let ouo_id = OrderListId::from("OL-NVDA-OUO");
        let ouo_open = make_stop_market_order(
            "NVDA",
            "CID-NVDA-OUO-OPEN-50",
            OrderSide::Sell,
            "50",
            "125.00",
            true,
            Some(ContingencyType::Ouo),
            Some(ouo_id),
            Some(vec![ClientOrderId::from("CID-NVDA-OUO-INFLIGHT-35")]),
            None,
        );
        let ouo_inflight = make_limit_order(
            "NVDA",
            "CID-NVDA-OUO-INFLIGHT-35",
            OrderSide::Sell,
            "35",
            "165.00",
            true,
            Some(ContingencyType::Ouo),
            Some(ouo_id),
            Some(vec![ClientOrderId::from("CID-NVDA-OUO-OPEN-50")]),
            None,
        );
        seed_accepted_order(&mut c, "ALPACA-001", ouo_open, "VEN-NVDA-OUO-50");
        seed_submitted_order(&mut c, "ALPACA-001", ouo_inflight);

        let oco_id = OrderListId::from("OL-NVDA-OCO-MIX");
        let oco_overlap = make_stop_market_order(
            "NVDA",
            "CID-NVDA-OCO-PU-30",
            OrderSide::Sell,
            "30",
            "120.00",
            true,
            Some(ContingencyType::Oco),
            Some(oco_id),
            Some(vec![ClientOrderId::from("CID-NVDA-OCO-SUB-20")]),
            None,
        );
        let oco_inflight = make_limit_order(
            "NVDA",
            "CID-NVDA-OCO-SUB-20",
            OrderSide::Sell,
            "20",
            "170.00",
            true,
            Some(ContingencyType::Oco),
            Some(oco_id),
            Some(vec![ClientOrderId::from("CID-NVDA-OCO-PU-30")]),
            None,
        );
        seed_pending_update_order(&mut c, "ALPACA-001", oco_overlap, "VEN-NVDA-OCO-PU-30");
        seed_submitted_order(&mut c, "ALPACA-001", oco_inflight);
    }

    // --- Scenario D: submit_order_list (2-leg OCO) with open ∩ inflight overlap + OUO max ---
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "AMD", "100", "150.00");
    {
        let mut c = cache.borrow_mut();
        let ouo_id = OrderListId::from("OL-AMD-OUO");
        let ouo_pu = make_stop_market_order(
            "AMD",
            "CID-AMD-OUO-PU-45",
            OrderSide::Sell,
            "45",
            "135.00",
            true,
            Some(ContingencyType::Ouo),
            Some(ouo_id),
            Some(vec![ClientOrderId::from("CID-AMD-OUO-SUB-30")]),
            None,
        );
        let ouo_sub = make_limit_order(
            "AMD",
            "CID-AMD-OUO-SUB-30",
            OrderSide::Sell,
            "30",
            "175.00",
            true,
            Some(ContingencyType::Ouo),
            Some(ouo_id),
            Some(vec![ClientOrderId::from("CID-AMD-OUO-PU-45")]),
            None,
        );
        seed_pending_update_order(&mut c, "ALPACA-001", ouo_pu, "VEN-AMD-OUO-PU-45");
        seed_submitted_order(&mut c, "ALPACA-001", ouo_sub);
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

    // Verify Scenario A (AAPL: committed = 35 + 25 = 60, remaining = 40)
    let aapl_41 = make_stop_market_order(
        "AAPL",
        "CID-AAPL-41",
        OrderSide::Sell,
        "41",
        "190.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &aapl_41, 1_700_000_000_000_000_050);
    expect_all_denied(&mut rx, &["CID-AAPL-41"], "Scenario A AAPL excess 41").await;

    let aapl_40 = make_stop_market_order(
        "AAPL",
        "CID-AAPL-40",
        OrderSide::Sell,
        "40",
        "190.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &aapl_40, 1_700_000_000_000_000_051);
    expect_all_accepted(&mut rx, &["CID-AAPL-40"], "Scenario A AAPL exact 40 (no double-count)").await;

    // Verify Scenario B (MSFT: inflight-only committed = 65, remaining = 35)
    let msft_36 = make_stop_market_order(
        "MSFT",
        "CID-MSFT-36",
        OrderSide::Sell,
        "36",
        "385.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &msft_36, 1_700_000_000_000_000_052);
    expect_all_denied(&mut rx, &["CID-MSFT-36"], "Scenario B MSFT excess 36 (inflight counted)").await;

    let msft_35 = make_stop_market_order(
        "MSFT",
        "CID-MSFT-35",
        OrderSide::Sell,
        "35",
        "385.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &msft_35, 1_700_000_000_000_000_053);
    expect_all_accepted(&mut rx, &["CID-MSFT-35"], "Scenario B MSFT exact 35").await;

    // Verify Scenario C (NVDA: max(50,35) OUO + max(30,20) OCO = 80, remaining = 20)
    let nvda_21 = make_stop_market_order(
        "NVDA",
        "CID-NVDA-21",
        OrderSide::Sell,
        "21",
        "128.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &nvda_21, 1_700_000_000_000_000_054);
    expect_all_denied(&mut rx, &["CID-NVDA-21"], "Scenario C NVDA excess 21 (OUO+OCO max)").await;

    let nvda_20 = make_stop_market_order(
        "NVDA",
        "CID-NVDA-20",
        OrderSide::Sell,
        "20",
        "128.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &nvda_20, 1_700_000_000_000_000_055);
    expect_all_accepted(&mut rx, &["CID-NVDA-20"], "Scenario C NVDA exact 20 (OUO+OCO max)").await;

    // Verify Scenario D (AMD: committed = max(45, 30) = 45, remaining = 55)
    // 2-leg OCO of 56 -> Denied; 2-leg OCO of 55 -> Accepted!
    {
        let ol_bad = OrderListId::from("OL-AMD-OCO-BAD");
        let tp = make_limit_order(
            "AMD",
            "CID-AMD-OCO-BAD-TP",
            OrderSide::Sell,
            "56",
            "180.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_bad),
            Some(vec![ClientOrderId::from("CID-AMD-OCO-BAD-SL")]),
            None,
        );
        let sl = make_stop_market_order(
            "AMD",
            "CID-AMD-OCO-BAD-SL",
            OrderSide::Sell,
            "56",
            "135.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_bad),
            Some(vec![ClientOrderId::from("CID-AMD-OCO-BAD-TP")]),
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_bad,
            InstrumentId::from("AMD.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_056,
        );
        expect_all_denied(
            &mut rx,
            &["CID-AMD-OCO-BAD-TP", "CID-AMD-OCO-BAD-SL"],
            "Scenario D AMD OCO excess 56",
        )
        .await;
    }
    {
        let ol_ok = OrderListId::from("OL-AMD-OCO-OK");
        let tp = make_limit_order(
            "AMD",
            "CID-AMD-OCO-OK-TP",
            OrderSide::Sell,
            "55",
            "180.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_ok),
            Some(vec![ClientOrderId::from("CID-AMD-OCO-OK-SL")]),
            None,
        );
        let sl = make_stop_market_order(
            "AMD",
            "CID-AMD-OCO-OK-SL",
            OrderSide::Sell,
            "55",
            "135.00",
            true,
            Some(ContingencyType::Oco),
            Some(ol_ok),
            Some(vec![ClientOrderId::from("CID-AMD-OCO-OK-TP")]),
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_ok,
            InstrumentId::from("AMD.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_057,
        );
        expect_all_accepted(
            &mut rx,
            &["CID-AMD-OCO-OK-TP", "CID-AMD-OCO-OK-SL"],
            "Scenario D AMD OCO exact 55",
        )
        .await;
    }

    assert_eq!(
        *post_cids.lock(),
        vec![
            "CID-AAPL-40".to_string(),
            "CID-MSFT-35".to_string(),
            "CID-NVDA-20".to_string(),
            "CID-AMD-OCO-OK-TP".to_string(),
        ]
    );

    let _ = stop_tx.send(());
    let _ = srv.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_reduce_only_account_id_isolation_for_open_orders() {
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
                    let sym = v["symbol"].as_str().unwrap_or("GOOG").to_string();
                    post_cids_srv.lock().push(cid.clone());
                    let resp = format!(
                        r#"{{"id":"VEN-ACCT-OPEN-{seq}","client_order_id":"{cid}","created_at":"2026-03-31T15:00:00Z","submitted_at":"2026-03-31T15:00:00Z","symbol":"{sym}","qty":"{qty}","filled_qty":"0","order_class":"simple","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"165.00","status":"accepted"}}"#
                    );
                    write_http_response(&mut s, "200 OK", &resp).await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "GOOG", "100", "180.00");
    {
        let mut c = cache.borrow_mut();
        let other_open = make_stop_market_order(
            "GOOG",
            "CID-GOOG-OTHER-OPEN-80",
            OrderSide::Sell,
            "80",
            "160.00",
            true,
            None,
            None,
            None,
            None,
        );
        seed_accepted_order(&mut c, "ALPACA-OTHER", other_open, "VEN-GOOG-OTHER-80");
        assert_eq!(
            c.order(&ClientOrderId::from("CID-GOOG-OTHER-OPEN-80"))
                .unwrap()
                .account_id(),
            Some(AccountId::from("ALPACA-OTHER"))
        );

        let own_open = make_stop_market_order(
            "GOOG",
            "CID-GOOG-OWN-OPEN-30",
            OrderSide::Sell,
            "30",
            "161.00",
            true,
            None,
            None,
            None,
            None,
        );
        seed_accepted_order(&mut c, "ALPACA-001", own_open, "VEN-GOOG-OWN-30");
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

    let goog_71 = make_stop_market_order(
        "GOOG",
        "CID-GOOG-71",
        OrderSide::Sell,
        "71",
        "165.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &goog_71, 1_700_000_000_000_000_060);
    expect_all_denied(&mut rx, &["CID-GOOG-71"], "GOOG excess 71").await;

    let goog_70 = make_stop_market_order(
        "GOOG",
        "CID-GOOG-70",
        OrderSide::Sell,
        "70",
        "165.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &goog_70, 1_700_000_000_000_000_061);
    expect_all_accepted(
        &mut rx,
        &["CID-GOOG-70"],
        "GOOG exact 70 (other account open order must be ignored)",
    )
    .await;
    assert_eq!(*post_cids.lock(), vec!["CID-GOOG-70".to_string()]);

    let _ = stop_tx.send(());
    let _ = srv.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_reduce_only_account_id_isolation_for_inflight_orders() {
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
                    let sym = v["symbol"].as_str().unwrap_or("AMZN").to_string();
                    post_cids_srv.lock().push(cid.clone());
                    let resp = format!(
                        r#"{{"id":"VEN-ACCT-INF-{seq}","client_order_id":"{cid}","created_at":"2026-03-31T15:00:00Z","submitted_at":"2026-03-31T15:00:00Z","symbol":"{sym}","qty":"{qty}","filled_qty":"0","order_class":"simple","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"195.00","status":"accepted"}}"#
                    );
                    write_http_response(&mut s, "200 OK", &resp).await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "AMZN", "100", "210.00");
    {
        let mut c = cache.borrow_mut();
        let other_inflight = make_stop_market_order(
            "AMZN",
            "CID-AMZN-OTHER-SUB-80",
            OrderSide::Sell,
            "80",
            "190.00",
            true,
            None,
            None,
            None,
            None,
        );
        seed_submitted_order(&mut c, "ALPACA-OTHER", other_inflight);
        assert_eq!(
            c.order(&ClientOrderId::from("CID-AMZN-OTHER-SUB-80"))
                .unwrap()
                .account_id(),
            Some(AccountId::from("ALPACA-OTHER"))
        );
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

    let amzn_100 = make_stop_market_order(
        "AMZN",
        "CID-AMZN-100",
        OrderSide::Sell,
        "100",
        "195.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &amzn_100, 1_700_000_000_000_000_062);
    expect_all_accepted(
        &mut rx,
        &["CID-AMZN-100"],
        "AMZN exact 100 (other account inflight order must be ignored)",
    )
    .await;
    assert_eq!(*post_cids.lock(), vec!["CID-AMZN-100".to_string()]);

    let _ = stop_tx.send(());
    let _ = srv.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_reduce_only_account_id_isolation_for_positions() {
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
                    write_http_response(&mut s, "500 Internal Server Error", "{}").await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    // Position ONLY exists on ALPACA-OTHER; ALPACA-001 has ZERO position on META.
    seed_long_equity_position_for_account(&cache, "ALPACA-OTHER", "META", "100", "500.00");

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

    let meta_10 = make_stop_market_order(
        "META",
        "CID-META-10",
        OrderSide::Sell,
        "10",
        "480.00",
        true,
        None,
        None,
        None,
        None,
    );
    submit_single(&mut client, &cache, &meta_10, 1_700_000_000_000_000_063);
    expect_all_denied(
        &mut rx,
        &["CID-META-10"],
        "META (other account position must not authorize reduce_only on ALPACA-001)",
    )
    .await;
    assert_eq!(*post_hits.lock(), 0);

    let _ = stop_tx.send(());
    let _ = srv.await;
}

// =================================================================================================
// 6. Empty (&[]) and Single-Leg OrderList Safe Handling Without Panic
// =================================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_empty_and_single_leg_order_list_reduce_only_fail_closed_without_panic() {
    // 1. Pure order_builder contract: empty order slice must return Err cleanly without panicking.
    assert!(
        build_order_list_request(&[]).is_err(),
        "build_order_list_request(&[]) must return Err without panicking"
    );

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
                    let sym = v["symbol"].as_str().unwrap_or("AAPL").to_string();
                    post_cids_srv.lock().push(cid.clone());
                    let resp = format!(
                        r#"{{"id":"VEN-1LEG-{seq}","client_order_id":"{cid}","created_at":"2026-03-31T15:00:00Z","submitted_at":"2026-03-31T15:00:00Z","symbol":"{sym}","qty":"{qty}","filled_qty":"0","order_class":"simple","type":"stop","side":"sell","time_in_force":"gtc","stop_price":"190.00","status":"accepted"}}"#
                    );
                    write_http_response(&mut s, "200 OK", &resp).await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    ensure_equity_instrument(&cache, "NVDA");
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "AAPL", "50", "200.00");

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

    // 2. Empty OrderList (&[]) via submit_order_list must NEVER panic and must NEVER hit HTTP.
    let empty_ol_id = OrderListId::from("OL-EMPTY-SAFE");
    let empty_ol = OrderList::new(
        empty_ol_id,
        InstrumentId::from("NVDA.ALPACA"),
        StrategyId::from("STRAT-001"),
        Vec::new(),
        UnixNanos::from(1_700_000_000_000_000_070),
    );
    let _empty_res = client.submit_order_list(SubmitOrderList::new(
        TraderId::from("TRADER-001"),
        Some(ClientId::from(ALPACA_VENUE)),
        StrategyId::from("STRAT-001"),
        empty_ol,
        Vec::new(),
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1_700_000_000_000_000_070),
        None,
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        post_cids.lock().is_empty(),
        "empty OrderList must never hit HTTP"
    );

    // 3. 1-leg OrderList with naked reduce_only Sell on flat NVDA -> locally Denied (0 HTTP).
    let flat_1leg_id = OrderListId::from("OL-1LEG-FLAT-RO");
    let flat_ro = make_stop_market_order(
        "NVDA",
        "CID-1LEG-FLAT-RO",
        OrderSide::Sell,
        "10",
        "120.00",
        true,
        None,
        Some(flat_1leg_id),
        None,
        Some(ClientOrderId::from("CID-FAKE-PARENT")),
    );
    submit_list(
        &mut client,
        &cache,
        flat_1leg_id,
        InstrumentId::from("NVDA.ALPACA"),
        &[flat_ro],
        1_700_000_000_000_000_071,
    );
    expect_all_denied(
        &mut rx,
        &["CID-1LEG-FLAT-RO"],
        "1-leg reduce_only OrderList with 0 position must be denied",
    )
    .await;
    assert!(post_cids.lock().is_empty());

    // 4. 1-leg OrderList with covered reduce_only Sell on Long 50 AAPL -> Accepted (1 HTTP).
    let ok_1leg_id = OrderListId::from("OL-1LEG-COVERED-RO");
    let ok_ro = make_stop_market_order(
        "AAPL",
        "CID-1LEG-COVERED-RO",
        OrderSide::Sell,
        "25",
        "190.00",
        true,
        None,
        Some(ok_1leg_id),
        None,
        None,
    );
    submit_list(
        &mut client,
        &cache,
        ok_1leg_id,
        InstrumentId::from("AAPL.ALPACA"),
        &[ok_ro],
        1_700_000_000_000_000_072,
    );
    expect_all_accepted(
        &mut rx,
        &["CID-1LEG-COVERED-RO"],
        "1-leg reduce_only OrderList covered by Long 50 AAPL",
    )
    .await;
    assert_eq!(*post_cids.lock(), vec!["CID-1LEG-COVERED-RO".to_string()]);

    let _ = stop_tx.send(());
    let _ = srv.await;
}

// =================================================================================================
// 7. Round 3: Unannotated 2-leg Same-Side OrderList OCO Contract Validation
// =================================================================================================

#[test]
fn test_build_order_list_request_unannotated_2leg_same_side_rejects_instrument_or_qty_mismatch() {
    let ol_id = OrderListId::from("OL-UNANNOTATED-OCO");

    // 1. Mismatched instrument_id (AAPL vs MSFT), same side (Sell), equal qty, NO ContingencyType::Oco
    let tp_inst = make_limit_order(
        "AAPL",
        "CID-R3-INST-TP",
        OrderSide::Sell,
        "20",
        "230.00",
        false,
        None,
        Some(ol_id),
        None,
        None,
    );
    let sl_inst = make_stop_market_order(
        "MSFT",
        "CID-R3-INST-SL",
        OrderSide::Sell,
        "20",
        "385.00",
        false,
        None,
        Some(ol_id),
        None,
        None,
    );
    let res_inst = build_order_list_request(&[tp_inst.clone(), sl_inst.clone()]);
    assert!(
        matches!(res_inst, Err(AlpacaError::Parse(_))),
        "unannotated 2-leg same-side list with mismatched instrument_id must return Err(AlpacaError::Parse(_)), got {res_inst:?}"
    );
    let res_inst_rev = build_order_list_request(&[sl_inst, tp_inst]);
    assert!(
        matches!(res_inst_rev, Err(AlpacaError::Parse(_))),
        "reversed [SL, TP] unannotated 2-leg same-side list with mismatched instrument_id must return Err(AlpacaError::Parse(_)), got {res_inst_rev:?}"
    );

    // 2. Mismatched quantity (20 vs 25), same side (Sell), same instrument (AAPL), NO ContingencyType::Oco
    let tp_qty = make_limit_order(
        "AAPL",
        "CID-R3-QTY-TP",
        OrderSide::Sell,
        "20",
        "230.00",
        false,
        None,
        Some(ol_id),
        None,
        None,
    );
    let sl_qty = make_stop_market_order(
        "AAPL",
        "CID-R3-QTY-SL",
        OrderSide::Sell,
        "25",
        "185.00",
        false,
        None,
        Some(ol_id),
        None,
        None,
    );
    let res_qty = build_order_list_request(&[tp_qty.clone(), sl_qty.clone()]);
    assert!(
        matches!(res_qty, Err(AlpacaError::Parse(_))),
        "unannotated 2-leg same-side list with mismatched quantity must return Err(AlpacaError::Parse(_)), got {res_qty:?}"
    );
    let res_qty_rev = build_order_list_request(&[sl_qty, tp_qty]);
    assert!(
        matches!(res_qty_rev, Err(AlpacaError::Parse(_))),
        "reversed [SL, TP] unannotated 2-leg same-side list with mismatched quantity must return Err(AlpacaError::Parse(_)), got {res_qty_rev:?}"
    );

    // 3. Same-side Buy + Buy unannotated list with mismatched qty and mismatched instrument -> Err(AlpacaError::Parse(_))
    let buy_tp_a = make_limit_order(
        "AAPL",
        "CID-R3-BUY-TP",
        OrderSide::Buy,
        "15",
        "190.00",
        false,
        None,
        Some(ol_id),
        None,
        None,
    );
    let buy_sl_qty = make_stop_market_order(
        "AAPL",
        "CID-R3-BUY-SL-QTY",
        OrderSide::Buy,
        "16",
        "210.00",
        false,
        None,
        Some(ol_id),
        None,
        None,
    );
    let res_buy_qty = build_order_list_request(&[buy_tp_a.clone(), buy_sl_qty]);
    assert!(
        matches!(res_buy_qty, Err(AlpacaError::Parse(_))),
        "unannotated Buy+Buy 2-leg list with mismatched qty must return Err(AlpacaError::Parse(_)), got {res_buy_qty:?}"
    );
    let buy_sl_inst = make_stop_market_order(
        "NVDA",
        "CID-R3-BUY-SL-INST",
        OrderSide::Buy,
        "15",
        "140.00",
        false,
        None,
        Some(ol_id),
        None,
        None,
    );
    let res_buy_inst = build_order_list_request(&[buy_tp_a, buy_sl_inst]);
    assert!(
        matches!(res_buy_inst, Err(AlpacaError::Parse(_))),
        "unannotated Buy+Buy 2-leg list with mismatched instrument must return Err(AlpacaError::Parse(_)), got {res_buy_inst:?}"
    );

    // 4. Positive control: unannotated 2-leg same-side list with matching instrument, side, and exact equal qty -> Ok(Oco)
    let tp_ok = make_limit_order(
        "AAPL",
        "CID-R3-OK-TP",
        OrderSide::Sell,
        "20",
        "230.00",
        false,
        None,
        Some(ol_id),
        None,
        None,
    );
    let sl_ok = make_stop_market_order(
        "AAPL",
        "CID-R3-OK-SL",
        OrderSide::Sell,
        "20",
        "185.00",
        false,
        None,
        Some(ol_id),
        None,
        None,
    );
    let req_ok = build_order_list_request(&[tp_ok, sl_ok])
        .expect("matching unannotated 2-leg same-side list must build valid OCO request");
    assert_eq!(req_ok.order_class, Some(AlpacaOrderClass::Oco));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_submit_order_list_unannotated_2leg_same_side_mismatch_denied_without_http() {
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
                    write_http_response(&mut s, "500 Internal Server Error", "{}").await;
                }
            }
        }
    });

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
    let cache = Rc::new(RefCell::new(Cache::default()));
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "AAPL", "100", "200.00");
    seed_long_equity_position_for_account(&cache, "ALPACA-001", "MSFT", "100", "400.00");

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

    // 1. Unannotated 2-leg same-side Sell list with mismatched qty (reduce_only=false) -> Denied, 0 HTTP
    {
        let ol_id = OrderListId::from("OL-R3-E2E-QTY");
        let tp = make_limit_order(
            "AAPL",
            "CID-R3-E2E-QTY-TP",
            OrderSide::Sell,
            "20",
            "230.00",
            false,
            None,
            Some(ol_id),
            None,
            None,
        );
        let sl = make_stop_market_order(
            "AAPL",
            "CID-R3-E2E-QTY-SL",
            OrderSide::Sell,
            "25",
            "185.00",
            false,
            None,
            Some(ol_id),
            None,
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_080,
        );
        expect_all_denied(
            &mut rx,
            &["CID-R3-E2E-QTY-TP", "CID-R3-E2E-QTY-SL"],
            "unannotated 2-leg same-side E2E qty mismatch",
        )
        .await;
    }

    // 2. Unannotated 2-leg same-side Sell list with mismatched instrument (AAPL vs MSFT) -> Denied, 0 HTTP
    {
        let ol_id = OrderListId::from("OL-R3-E2E-INST");
        let tp = make_limit_order(
            "AAPL",
            "CID-R3-E2E-INST-TP",
            OrderSide::Sell,
            "20",
            "230.00",
            false,
            None,
            Some(ol_id),
            None,
            None,
        );
        let sl = make_stop_market_order(
            "MSFT",
            "CID-R3-E2E-INST-SL",
            OrderSide::Sell,
            "20",
            "385.00",
            false,
            None,
            Some(ol_id),
            None,
            None,
        );
        submit_list(
            &mut client,
            &cache,
            ol_id,
            InstrumentId::from("AAPL.ALPACA"),
            &[tp, sl],
            1_700_000_000_000_000_081,
        );
        expect_all_denied(
            &mut rx,
            &["CID-R3-E2E-INST-TP", "CID-R3-E2E-INST-SL"],
            "unannotated 2-leg same-side E2E instrument mismatch",
        )
        .await;
    }

    assert_eq!(
        *post_hits.lock(),
        0,
        "unannotated mismatched 2-leg same-side lists must never hit HTTP"
    );

    let _ = stop_tx.send(());
    let _ = srv.await;
}
