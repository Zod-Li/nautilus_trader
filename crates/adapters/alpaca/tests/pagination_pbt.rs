use std::sync::{Arc, Mutex};

use nautilus_alpaca::{
    common::{credential::AlpacaCredential, enums::AlpacaEnvironment},
    config::AlpacaConfig,
    http::client::AlpacaHttpClient,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn order_json(id: &str, created_at: &str) -> String {
    format!(
        r#"{{"id":"{id}","client_order_id":"cid-{id}","created_at":"{created_at}","symbol":"AAPL","qty":"10","filled_qty":"0","type":"market","side":"buy","time_in_force":"day","status":"accepted"}}"#
    )
}

fn order_json_with_submitted(id: &str, created_at: &str, submitted_at: &str) -> String {
    format!(
        r#"{{"id":"{id}","client_order_id":"cid-{id}","created_at":"{created_at}","submitted_at":"{submitted_at}","symbol":"AAPL","qty":"10","filled_qty":"0","type":"market","side":"buy","time_in_force":"day","status":"accepted"}}"#
    )
}

async fn spawn_mock_orders_server(
    pages: Vec<String>,
) -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback mock server");
    let addr = listener.local_addr().expect("local_addr");
    let captured_queries = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured_queries);

    let handle = tokio::spawn(async move {
        let mut idx = 0usize;
        while idx < pages.len() {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 4096];
            let n = stream.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or("").to_string();
            captured_clone.lock().expect("lock").push(first_line);

            let body = &pages[idx];
            idx += 1;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });

    (format!("http://{addr}"), captured_queries, handle)
}

fn make_client(base_url: &str) -> AlpacaHttpClient {
    let cfg = AlpacaConfig::new_checked(
        AlpacaEnvironment::Paper,
        base_url,
        "wss://paper-api.alpaca.markets/stream",
        AlpacaCredential::new_checked("PKTEST123456", "SECRET123456").expect("valid cred"),
        5,
        0,
        10,
        50,
        100,
        "ALPACA",
    )
    .expect("valid AlpacaConfig");
    AlpacaHttpClient::new(cfg).expect("valid AlpacaHttpClient")
}

/// Verifies Round 10 P1-1 Rust `pagination.rs` + `client.rs`:
/// 1. Exclusive-bound inward `±1us` overlap offset (`desc`: `until = last_dt + 1us`; `asc`: `after = last_dt - 1us`)
///    ensures tied boundary timestamps are NEVER dropped on Alpaca's strict `< until` / `> after` filter,
///    while `append_unique_orders` deduplicates overlapped IDs cleanly.
/// 2. `order_cursor_timestamp` prefers `submitted_at` over `created_at` (with fallback to `created_at`).
/// 3. Full-page stall (identical timestamps, zero unique additions, or non-advancing `last_boundary`) fails closed.
#[tokio::test]
async fn test_round10_alpaca_pagination_1us_overlap_submitted_at_and_strict_boundary_pbt() {
    // 1. Descending pagination with `submitted_at` preferred over `created_at` + +1us inward overlap
    let mut seed: u64 = 2026_1219_10;
    for trial in 0..10u64 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let base_us = 100_000 + ((seed % 500_000) as u32);
        let sub0 = format!("2026-12-18T14:30:00.{:06}Z", base_us + 20);
        let sub1 = format!("2026-12-18T14:30:00.{:06}Z", base_us + 10);
        let sub2 = format!("2026-12-18T14:30:00.{:06}Z", base_us + 2);
        // Descending shift: last_dt + 1us = base_us + 11!
        let expected_until_us = format!("{:06}", base_us + 11);

        // Give distinct created_at values so cursor MUST be derived from submitted_at, not created_at!
        let page1 = format!(
            "[{},{}]",
            order_json_with_submitted(&format!("o-{trial}-0"), "2026-12-18T14:00:00Z", &sub0),
            order_json_with_submitted(&format!("o-{trial}-1"), "2026-12-18T14:00:01Z", &sub1)
        );
        // Page 2 overlaps o-1 at sub1 AND includes tied-timestamp order o-1b at sub1 + older order o-2 at sub2
        let page2 = format!(
            "[{},{},{}]",
            order_json_with_submitted(&format!("o-{trial}-1"), "2026-12-18T14:00:01Z", &sub1),
            order_json_with_submitted(&format!("o-{trial}-1b"), "2026-12-18T14:00:02Z", &sub1),
            order_json_with_submitted(&format!("o-{trial}-2"), "2026-12-18T14:00:03Z", &sub2)
        );
        let page3 = "[]".to_string();

        let (base_url, queries, handle) = spawn_mock_orders_server(vec![page1, page2, page3]).await;
        let orders = make_client(&base_url)
            .list_orders_paginated(Some("open"), None, None, 2)
            .await
            .expect("valid 1us-overlap submitted_at desc pagination must succeed");
        handle.await.expect("mock server task");

        assert_eq!(orders.len(), 4, "trial {trial}: must preserve tied-timestamp order and deduplicate overlap");
        let qs = queries.lock().expect("lock");
        assert!(
            qs.len() >= 2 && qs[1].contains(&expected_until_us),
            "trial {trial}: expected +1us inward until cursor containing {expected_until_us}, got {:?}",
            qs.get(1)
        );
    }

    // 2. Non-advancing `last_boundary` across consecutive full pages fails closed with Err
    //    (Page 1 ends at 14:30:05Z; Page 2 has unique IDs but ends at 14:30:05Z again -> last_dt < prev is FALSE!)
    let p_stall_1 = format!(
        "[{},{}]",
        order_json("st-0", "2026-12-18T14:30:10Z"),
        order_json("st-1", "2026-12-18T14:30:05Z")
    );
    let p_stall_2 = format!(
        "[{},{}]",
        order_json("st-2", "2026-12-18T14:30:08Z"),
        order_json("st-3", "2026-12-18T14:30:05Z")
    );
    let (u_st, _, h_st) = spawn_mock_orders_server(vec![p_stall_1, p_stall_2]).await;
    let err_st = make_client(&u_st)
        .list_orders_paginated(Some("open"), None, None, 2)
        .await;
    h_st.await.expect("mock task");
    assert!(
        err_st.is_err(),
        "non-advancing last_boundary across full pages MUST fail closed with Err"
    );

    // 3. Full-page stall: identical timestamps (first_ts == last_ts) -> Err
    let same_ts = "2026-12-18T14:30:00.123456Z";
    let stall_same_ts = format!("[{},{}]", order_json("same-0", same_ts), order_json("same-1", same_ts));
    let (base_url_s1, _, handle_s1) = spawn_mock_orders_server(vec![stall_same_ts]).await;
    assert!(make_client(&base_url_s1).list_orders_paginated(Some("open"), None, None, 2).await.is_err());
    handle_s1.await.expect("mock task");

    // 4. Full-page stall: duplicate IDs only (added == 0) -> Err
    let dup_page = format!(
        "[{},{}]",
        order_json("dup-0", "2026-12-18T14:30:00.200005Z"),
        order_json("dup-1", "2026-12-18T14:30:00.200001Z")
    );
    let (base_url_s2, _, handle_s2) = spawn_mock_orders_server(vec![dup_page.clone(), dup_page]).await;
    assert!(make_client(&base_url_s2).list_orders_paginated(Some("open"), None, None, 2).await.is_err());
    handle_s2.await.expect("mock task");
}

/// Verifies anchored direction, ascending `-1us` inward overlap, opposite bound preservation,
/// RFC3339 timezone offset comparison, and unparseable timestamp Fail-Closed.
#[tokio::test]
async fn test_round10_alpaca_pagination_asc_overlap_opposite_bound_and_direction_fail_closed_pbt() {
    // 1. Ascending anchored (`after=Some, until=None`) -> `-1us` inward shift (`14:00:00.5Z` -> `14:00:00.499999Z`)
    let p_asc_1 = format!(
        "[{},{}]",
        order_json("asc-0", "2026-12-18T14:00:00Z"),
        order_json("asc-1", "2026-12-18T14:00:00.5Z")
    );
    let p_asc_2 = format!("[{}]", order_json("asc-2", "2026-12-18T14:00:01Z"));
    let (u_asc, q_asc, h_asc) = spawn_mock_orders_server(vec![p_asc_1, p_asc_2]).await;
    let res_asc = make_client(&u_asc)
        .list_orders_paginated(Some("open"), Some("2026-12-18T13:59:00Z"), None, 2)
        .await
        .expect("anchored ascending fractional RFC3339 pagination must succeed");
    h_asc.await.expect("mock task");
    assert_eq!(res_asc.len(), 3);
    let qa = q_asc.lock().expect("lock");
    assert!(qa[0].contains("direction=asc"), "page 1 must send direction=asc, got {}", qa[0]);
    assert!(
        qa[1].contains("after=2026-12-18T14%3A00%3A00.499999Z")
            || qa[1].contains("after=2026-12-18T14:00:00.499999Z"),
        "expected -1us inward after=14:00:00.499999Z, got {}",
        qa[1]
    );
    assert!(qa[1].contains("direction=asc"), "page 2 must remain direction=asc, got {}", qa[1]);

    // 2. Descending with BOTH `after` and `until` bounds -> preserves caller's `after` across pages + tz offsets
    let mut seed: u64 = 2026_1219_11;
    let lower_bound = "2026-12-18T13:00:00Z";
    for trial in 0..10u64 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let sec = 10 + (seed % 40);
        let ts_a = format!("2026-12-18T16:00:{:02}+02:00", sec + 1);
        let ts_b = format!("2026-12-18T14:00:{:02}.25Z", sec);
        let page_a = format!(
            "[{},{}]",
            order_json(&format!("tz-{trial}-a"), &ts_a),
            order_json(&format!("tz-{trial}-b"), &ts_b)
        );
        let (u, q, h) = spawn_mock_orders_server(vec![page_a, "[]".to_string()]).await;
        let res = make_client(&u)
            .list_orders_paginated(Some("open"), Some(lower_bound), Some("2026-12-18T15:00:00Z"), 2)
            .await
            .expect("tz-offset desc page with both bounds must succeed");
        h.await.expect("mock task");
        assert_eq!(res.len(), 2);
        let ql = q.lock().expect("lock");
        assert!(ql[1].contains("direction=desc") && ql[1].contains("until="), "trial {trial}: got {}", ql[1]);
        assert!(
            ql[1].contains("after=2026-12-18T13%3A00%3A00Z") || ql[1].contains("after=2026-12-18T13:00:00Z"),
            "trial {trial}: descending pagination MUST preserve caller's opposite `after` bound, got {}",
            ql[1]
        );
    }

    // 3. Anchored direction mismatches & invalid timestamps fail closed
    for (after_opt, first_ts, last_ts) in [
        (None, "2026-12-18T14:00:00Z", "2026-12-18T14:00:05Z"),
        (Some("2026-12-18T13:00:00Z"), "2026-12-18T14:00:05Z", "2026-12-18T14:00:00Z"),
        (None, "not-a-timestamp", "2026-12-18T14:00:00Z"),
    ] {
        let p = format!("[{},{}]", order_json("err-0", first_ts), order_json("err-1", last_ts));
        let (u, _, h) = spawn_mock_orders_server(vec![p]).await;
        let res = make_client(&u).list_orders_paginated(Some("open"), after_opt, None, 2).await;
        h.await.expect("mock task");
        assert!(res.is_err(), "invalid page order/timestamp MUST fail closed");
    }
}
