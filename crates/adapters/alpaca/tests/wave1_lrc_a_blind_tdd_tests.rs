// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
// -------------------------------------------------------------------------------------------------

//! Blind TDD verification tests for Wave 1 `LRC-A` (`A-P0-3`) in `nautilus-alpaca`:
//! 1. Bounded `status=all` window (`cmd.start - 14d` or default `30d`) is ALWAYS unioned with
//!    unbounded `status=open` for both `generate_order_status_reports(open_only=false)` and
//!    `generate_fill_reports(venue_order_id=None)`.
//! 2. Recursive iterative flattening of deeply nested `legs` across arbitrary depths + dedup
//!    by trimmed `order.id` preferring the live `open` entry on collision.
//! 3. Bounded descending pagination terminates cleanly with `PageCursorStep::Exhausted` when
//!    initial `until <= after` (zero HTTP requests) or when a full page reaches `after`.

#![allow(linker_messages)]

use std::{cell::RefCell, rc::Rc, sync::Arc};

use nautilus_alpaca::{
    ALPACA_VENUE, AlpacaConfig, AlpacaCredential, AlpacaEnvironment, AlpacaExecClientConfig,
    AlpacaExecutionClient, AlpacaHttpClient, AlpacaOrderReconciler,
    execution::{DEFAULT_RECON_LOOKBACK_SECS, GTC_SUBMIT_SAFETY_BUFFER_SECS},
    http::models::AlpacaOrderResponse,
};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    messages::execution::{GenerateFillReportsBuilder, GenerateOrderStatusReportsBuilder},
};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderStatus,
    identifiers::{AccountId, ClientId, TraderId, VenueOrderId},
    types::Quantity,
};
use parking_lot::Mutex;
use rust_decimal_macros::dec;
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
    let cred = AlpacaCredential::new_checked("PKWAVE1KEY123456", "SKWAVE1SECRET7890").unwrap();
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

fn make_order_resp(
    id: &str,
    cid: &str,
    status: &str,
    filled_qty: &str,
    legs: Option<Vec<AlpacaOrderResponse>>,
) -> AlpacaOrderResponse {
    let mut v = serde_json::json!({
        "id": id,
        "client_order_id": cid,
        "created_at": "2026-11-01T14:30:00Z",
        "submitted_at": "2026-11-01T14:30:01Z",
        "updated_at": "2026-12-15T15:00:00Z",
        "symbol": "AAPL",
        "qty": "10",
        "filled_qty": filled_qty,
        "filled_avg_price": if filled_qty == "0" { serde_json::Value::Null } else { serde_json::json!("152.50") },
        "order_class": "bracket",
        "type": "limit",
        "side": "sell",
        "time_in_force": "gtc",
        "limit_price": "155.00",
        "status": status,
    });
    if let Some(children) = legs {
        v["legs"] = serde_json::to_value(children).unwrap();
    }
    serde_json::from_value(v).expect("valid AlpacaOrderResponse")
}

#[test]
fn test_wave1_a_p0_3_recursive_nested_legs_flatten_and_merge_prefers_live_open() {
    // 4-level deep nested leg tree + trimmed ID collision + empty ID preservation
    let great_grandchild = make_order_resp("ORD-L3", "CID-L3", "accepted", "0", None);
    let grandchild = make_order_resp(
        "ORD-L2",
        "CID-L2",
        "held",
        "0",
        Some(vec![great_grandchild]),
    );
    let child_dup = make_order_resp(" ORD-L1 ", "CID-L1-DUP", "accepted", "0", None);
    let child = make_order_resp(
        "ORD-L1",
        "CID-L1",
        "accepted",
        "0",
        Some(vec![grandchild, child_dup]),
    );
    let root = make_order_resp("ORD-L0", "CID-L0", "filled", "10", Some(vec![child]));
    let empty_a = make_order_resp("  ", "CID-EMPTY-1", "accepted", "0", None);
    let empty_b = make_order_resp("", "CID-EMPTY-2", "accepted", "0", None);

    let flat = AlpacaOrderReconciler::flatten_order_responses(vec![root.clone(), empty_a, empty_b]);
    let flat_ids: Vec<&str> = flat.iter().map(|o| o.id.trim()).collect();
    assert_eq!(
        flat_ids,
        vec!["ORD-L0", "ORD-L1", "ORD-L2", "ORD-L3", "", ""],
        "flatten_order_responses must flatten all depths in pre-order, dedup trimmed IDs, and keep empty IDs"
    );

    // Merge status=all (stale nested ORD-L1 accepted/filled=0) with status=open
    // (live nested ORD-L1 partially_filled/filled=7, plus open-only ORD-OLD-OPEN + nested leg)
    let live_child_in_open = make_order_resp(" ORD-L1 ", "CID-L1", "partially_filled", "7", None);
    let old_open_leg = make_order_resp("ORD-OLD-LEG", "CID-OLD-LEG", "held", "0", None);
    let old_open_parent = make_order_resp(
        "ORD-OLD-OPEN",
        "CID-OLD-OPEN",
        "accepted",
        "0",
        Some(vec![live_child_in_open, old_open_leg]),
    );

    let merged = AlpacaOrderReconciler::merge_all_and_open_order_responses(
        vec![root],
        vec![old_open_parent],
    );
    let merged_ids: Vec<&str> = merged.iter().map(|o| o.id.trim()).collect();
    assert_eq!(
        merged_ids,
        vec![
            "ORD-L0",
            "ORD-L1",
            "ORD-L2",
            "ORD-L3",
            "ORD-OLD-OPEN",
            "ORD-OLD-LEG",
        ]
    );
    let collided = merged
        .iter()
        .find(|o| o.id.trim() == "ORD-L1")
        .expect("ORD-L1 must exist");
    assert_eq!(
        collided.status, "partially_filled",
        "merge_all_and_open_order_responses MUST prefer live status=open entry on ID collision"
    );
    assert_eq!(collided.filled_qty, dec!(7));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_wave1_a_p0_3_bounded_all_window_always_unioned_with_unbounded_open_on_wire() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());

    let captured_paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_srv = Arc::clone(&captured_paths);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    // `status=all` contains a recent closed order + a stale snapshot of nested child `VEN-COLLIDE`
    let all_payload = r#"[
        {
            "id":"VEN-RECENT-PARENT",
            "client_order_id":"CID-RECENT-PARENT",
            "created_at":"2026-12-18T14:30:00Z",
            "submitted_at":"2026-12-18T14:30:01Z",
            "updated_at":"2026-12-18T14:31:00Z",
            "filled_at":"2026-12-18T14:31:00Z",
            "symbol":"AAPL",
            "qty":"10",
            "filled_qty":"10",
            "filled_avg_price":"210.00",
            "order_class":"bracket",
            "type":"limit",
            "side":"buy",
            "time_in_force":"day",
            "limit_price":"210.00",
            "status":"filled",
            "legs":[
                {
                    "id":"VEN-COLLIDE",
                    "client_order_id":"CID-COLLIDE",
                    "created_at":"2026-12-18T14:30:00Z",
                    "submitted_at":"2026-12-18T14:30:01Z",
                    "updated_at":"2026-12-18T14:31:00Z",
                    "symbol":"AAPL",
                    "qty":"10",
                    "filled_qty":"0",
                    "order_class":"bracket",
                    "type":"limit",
                    "side":"sell",
                    "time_in_force":"gtc",
                    "limit_price":"225.00",
                    "status":"accepted",
                    "legs":[
                        {
                            "id":"VEN-GRANDCHILD",
                            "client_order_id":"CID-GRANDCHILD",
                            "created_at":"2026-12-18T14:30:00Z",
                            "submitted_at":"2026-12-18T14:30:01Z",
                            "updated_at":"2026-12-18T14:31:00Z",
                            "symbol":"AAPL",
                            "qty":"10",
                            "filled_qty":"0",
                            "order_class":"bracket",
                            "type":"stop",
                            "side":"sell",
                            "time_in_force":"gtc",
                            "stop_price":"195.00",
                            "status":"held"
                        }
                    ]
                }
            ]
        }
    ]"#;

    // `status=open` contains a 60-day-old open GTC stop (outside status=all window) AND
    // the fresher live state of `VEN-COLLIDE` (partially_filled, filled_qty=4 @ 225.00).
    let open_payload = r#"[
        {
            "id":"VEN-OLD-60D-GTC",
            "client_order_id":"CID-OLD-60D-GTC",
            "created_at":"2026-10-15T14:30:00Z",
            "submitted_at":"2026-10-15T14:30:01Z",
            "updated_at":"2026-12-18T15:00:00Z",
            "symbol":"MSFT",
            "qty":"20",
            "filled_qty":"5",
            "filled_avg_price":"420.00",
            "order_class":"simple",
            "type":"stop",
            "side":"sell",
            "time_in_force":"gtc",
            "stop_price":"415.00",
            "status":"partially_filled"
        },
        {
            "id":"VEN-COLLIDE",
            "client_order_id":"CID-COLLIDE",
            "created_at":"2026-12-18T14:30:00Z",
            "submitted_at":"2026-12-18T14:30:01Z",
            "updated_at":"2026-12-18T15:05:00Z",
            "symbol":"AAPL",
            "qty":"10",
            "filled_qty":"4",
            "filled_avg_price":"225.00",
            "order_class":"bracket",
            "type":"limit",
            "side":"sell",
            "time_in_force":"gtc",
            "limit_price":"225.00",
            "status":"partially_filled"
        }
    ]"#;

    let server = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => {
                    let Ok((mut s, _)) = res else { break; };
                    let (_m, path) = read_http_request(&mut s).await;
                    captured_srv.lock().push(path.clone());
                    if path.contains("status=open") {
                        write_http_response(&mut s, "200 OK", open_payload).await;
                    } else if path.contains("status=all") {
                        write_http_response(&mut s, "200 OK", all_payload).await;
                    } else if path.starts_with("/v2/positions") {
                        write_http_response(&mut s, "200 OK", "[]").await;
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
        make_config(&base_url),
        cache,
    )
    .unwrap()
    .with_ws_enabled(false);

    // 1) Explicit bounded window `[start, end]`:
    //    start = 2026-12-18T00:00:00Z (1797552000s), end = 2026-12-19T00:00:00Z (1797638400s)
    let start_secs: u64 = 1_797_552_000;
    let end_secs: u64 = 1_797_638_400;
    let start_ns = UnixNanos::from(start_secs * 1_000_000_000);
    let end_ns = UnixNanos::from(end_secs * 1_000_000_000);

    let cmd = GenerateOrderStatusReportsBuilder::default()
        .ts_init(end_ns)
        .open_only(false)
        .start(Some(start_ns))
        .end(Some(end_ns))
        .build()
        .unwrap();
    let reports = client
        .generate_order_status_reports(&cmd)
        .await
        .expect("generate_order_status_reports must succeed");

    // Must include: VEN-RECENT-PARENT, VEN-COLLIDE (live open state!), VEN-GRANDCHILD (depth-2 leg!), VEN-OLD-60D-GTC (from open union!)
    assert_eq!(reports.len(), 4, "got reports: {reports:?}");
    let by_vid = |vid: &str| {
        reports
            .iter()
            .find(|r| r.venue_order_id == VenueOrderId::from(vid))
            .unwrap_or_else(|| panic!("missing report for {vid}"))
    };
    assert_eq!(by_vid("VEN-RECENT-PARENT").order_status, OrderStatus::Filled);
    assert_eq!(
        by_vid("VEN-COLLIDE").order_status,
        OrderStatus::PartiallyFilled,
        "status=open collision MUST win over stale status=all entry"
    );
    assert_eq!(by_vid("VEN-COLLIDE").filled_qty, Quantity::from("4"));
    assert_eq!(by_vid("VEN-GRANDCHILD").order_status, OrderStatus::Submitted);
    assert_eq!(
        by_vid("VEN-OLD-60D-GTC").order_status,
        OrderStatus::PartiallyFilled,
        "60-day-old open GTC order MUST be preserved via unbounded status=open union"
    );

    // Inspect wire requests for call #1:
    // req[0] = bounded status=all with after=(start - 14d), until=(end + 1s), direction=desc
    // req[1] = unbounded status=open (no after=, no until=)
    let expected_after = UnixNanos::from(
        (start_secs - GTC_SUBMIT_SAFETY_BUFFER_SECS) * 1_000_000_000,
    )
    .to_rfc3339();
    let expected_until = UnixNanos::from((end_secs + 1) * 1_000_000_000).to_rfc3339();
    let encoded_after = expected_after.replace(':', "%3A").replace('+', "%2B");
    let encoded_until = expected_until.replace(':', "%3A").replace('+', "%2B");
    {
        let paths = captured_paths.lock();
        let order_paths: Vec<&String> = paths.iter().filter(|p| p.starts_with("/v2/orders")).collect();
        assert_eq!(order_paths.len(), 2, "expected status=all + status=open, got {paths:?}");
        assert!(
            order_paths[0].contains("status=all")
                && (order_paths[0].contains(&expected_after) || order_paths[0].contains(&encoded_after))
                && (order_paths[0].contains(&expected_until) || order_paths[0].contains(&encoded_until))
                && order_paths[0].contains("direction=desc"),
            "bounded status=all wire query mismatch: {}",
            order_paths[0]
        );
        assert!(
            order_paths[1].contains("status=open")
                && !order_paths[1].contains("after=")
                && !order_paths[1].contains("until="),
            "status=open union request MUST be unbounded, got {}",
            order_paths[1]
        );
    }

    // 2) Unspecified `start=None, end=None` -> status=all MUST STILL be bounded by default 95d lookback!
    assert_eq!(DEFAULT_RECON_LOOKBACK_SECS, 95 * 86_400);
    assert_eq!(GTC_SUBMIT_SAFETY_BUFFER_SECS, 95 * 86_400);
    let default_cmd = GenerateOrderStatusReportsBuilder::default()
        .ts_init(end_ns)
        .open_only(false)
        .build()
        .unwrap();
    let _ = client
        .generate_order_status_reports(&default_cmd)
        .await
        .expect("default lookback generate_order_status_reports must succeed");
    {
        let paths = captured_paths.lock();
        let order_paths: Vec<&String> = paths.iter().filter(|p| p.starts_with("/v2/orders")).collect();
        assert_eq!(order_paths.len(), 4);
        assert!(
            order_paths[2].contains("status=all")
                && order_paths[2].contains("after=")
                && !order_paths[2].contains("until=")
                && order_paths[2].contains("direction=asc"),
            "default start=None status=all MUST apply bounded 95d after= lookback, got {}",
            order_paths[2]
        );
        assert!(
            order_paths[3].contains("status=open")
                && !order_paths[3].contains("after=")
                && !order_paths[3].contains("until="),
            "default sweep MUST still union unbounded status=open, got {}",
            order_paths[3]
        );
    }

    // 3) `generate_fill_reports` with `[start, end]` also unions bounded `status=all` + unbounded `status=open`
    //    and surfaces fills from both recent `status=all` AND the 60d-old partially-filled open GTC order!
    let fill_cmd = GenerateFillReportsBuilder::default()
        .ts_init(end_ns)
        .start(Some(start_ns))
        .end(Some(end_ns))
        .build()
        .unwrap();
    let fills = client
        .generate_fill_reports(fill_cmd)
        .await
        .expect("generate_fill_reports must succeed");
    let fill_vids: Vec<VenueOrderId> = fills.iter().map(|f| f.venue_order_id).collect();
    assert!(
        fill_vids.contains(&VenueOrderId::from("VEN-RECENT-PARENT"))
            && fill_vids.contains(&VenueOrderId::from("VEN-COLLIDE"))
            && fill_vids.contains(&VenueOrderId::from("VEN-OLD-60D-GTC")),
        "generate_fill_reports must include fills from both status=all and live status=open union, got {fill_vids:?}"
    );
    {
        let paths = captured_paths.lock();
        let order_paths: Vec<&String> = paths.iter().filter(|p| p.starts_with("/v2/orders")).collect();
        assert_eq!(order_paths.len(), 6);
        assert!(order_paths[4].contains("status=all") && order_paths[4].contains("after="));
        assert!(
            order_paths[5].contains("status=open")
                && !order_paths[5].contains("after=")
                && !order_paths[5].contains("until=")
        );
    }

    let _ = stop_tx.send(());
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_wave1_a_p0_3_http_bounded_desc_pagination_exhausted_terminates_cleanly() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());

    let request_count = Arc::new(Mutex::new(0usize));
    let request_count_srv = Arc::clone(&request_count);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    let page1 = r#"[
        {"id":"EX-1","client_order_id":"CID-EX-1","created_at":"2026-12-05T00:00:00Z","submitted_at":"2026-12-05T00:00:00Z","symbol":"AAPL","qty":"1","filled_qty":"0","type":"limit","side":"buy","time_in_force":"day","limit_price":"150.00","status":"canceled"},
        {"id":"EX-2","client_order_id":"CID-EX-2","created_at":"2026-12-02T00:00:00Z","submitted_at":"2026-12-02T00:00:00Z","symbol":"AAPL","qty":"1","filled_qty":"0","type":"limit","side":"buy","time_in_force":"day","limit_price":"150.00","status":"canceled"}
    ]"#;
    // Full page (2 == limit) whose last order is at `after - 1us` => `next_dt <= after_dt` => PageCursorStep::Exhausted!
    let page2 = r#"[
        {"id":"EX-3","client_order_id":"CID-EX-3","created_at":"2026-12-01T12:00:00Z","submitted_at":"2026-12-01T12:00:00Z","symbol":"AAPL","qty":"1","filled_qty":"0","type":"limit","side":"buy","time_in_force":"day","limit_price":"150.00","status":"canceled"},
        {"id":"EX-4","client_order_id":"CID-EX-4","created_at":"2026-11-30T23:59:59.999999Z","submitted_at":"2026-11-30T23:59:59.999999Z","symbol":"AAPL","qty":"1","filled_qty":"0","type":"limit","side":"buy","time_in_force":"day","limit_price":"150.00","status":"canceled"}
    ]"#;

    let server = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => {
                    let Ok((mut s, _)) = res else { break; };
                    let _ = read_http_request(&mut s).await;
                    let idx = {
                        let mut c = request_count_srv.lock();
                        *c += 1;
                        *c
                    };
                    match idx {
                        1 => write_http_response(&mut s, "200 OK", page1).await,
                        2 => write_http_response(&mut s, "200 OK", page2).await,
                        _ => panic!("pagination must stop on PageCursorStep::Exhausted after page 2"),
                    }
                }
            }
        }
    });

    let http = AlpacaHttpClient::new(make_config(&base_url)).unwrap();

    // Case 1: initial until <= after -> immediate Ok(empty) with ZERO HTTP requests!
    let empty = http
        .list_orders_paginated(
            Some("all"),
            Some("2026-12-05T00:00:00Z"),
            Some("2026-12-01T00:00:00Z"),
            2,
        )
        .await
        .expect("inverted bounds must terminate cleanly as empty");
    assert!(empty.is_empty());
    assert_eq!(*request_count.lock(), 0);

    // Case 2: full page reaches `after` bound -> terminates cleanly as Ok with all 4 orders and 2 requests
    let orders = http
        .list_orders_paginated(
            Some("all"),
            Some("2026-12-01T00:00:00Z"),
            Some("2026-12-10T00:00:00Z"),
            2,
        )
        .await
        .expect("bounded desc pagination reaching after bound must return Ok via PageCursorStep::Exhausted");
    assert_eq!(orders.len(), 4);
    assert_eq!(*request_count.lock(), 2);

    let _ = stop_tx.send(());
    let _ = server.await;
}
