// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
// -------------------------------------------------------------------------------------------------

//! Blind TDD contract verification for Contract C (`AlpacaWsClient` HTTP `CONNECT` proxy tunnel
//! and loopback / `NO_PROXY` / `no_proxy` bypass):
//! 1. When `HTTP_PROXY` (or `HTTPS_PROXY`) is configured and the target WebSocket URL uses a
//!    non-loopback hostname (`ws://trade-updates.alpaca.test:80/stream`), `AlpacaWsClient::connect`
//!    tunnels through the HTTP proxy via `CONNECT trade-updates.alpaca.test:80` and completes
//!    `authenticate` + `listen(trade_updates)` handshake + live frame delivery.
//! 2. When the target WebSocket URL is a loopback host (`127.0.0.1`, `localhost`, `[::1]`) OR
//!    matches `NO_PROXY` / `no_proxy` (exact match, `.suffix` suffix match, or `*` wildcard),
//!    `AlpacaWsClient::connect` bypasses even a dead proxy (`HTTP_PROXY=http://127.0.0.1:1`) and
//!    connects directly to the local WebSocket server.

#![allow(linker_messages)]

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use nautilus_alpaca::{
    ALPACA_PAPER_HTTP_URL, ALPACA_VENUE, AlpacaConfig, AlpacaCredential, AlpacaEnvironment,
    AlpacaTradeEventKind, AlpacaWsClient, AlpacaWsLifecycleObserver, AlpacaWsSessionState,
    websocket::TRADE_UPDATES_STREAM,
};
use nautilus_model::{
    enums::OrderStatus,
    identifiers::{AccountId, ClientOrderId},
};
use parking_lot::Mutex;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional},
    net::{TcpListener, TcpStream},
    sync::Mutex as AsyncMutex,
};
use tokio_tungstenite::{accept_async, tungstenite::Message as WsMessage};

static ENV_PROXY_LOCK: AsyncMutex<()> = AsyncMutex::const_new(());

const PROXY_ENV_KEYS: &[&str] = &[
    "HTTP_PROXY",
    "http_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
];

struct ProxyEnvGuard {
    saved: Vec<(&'static str, Option<String>)>,
}

impl ProxyEnvGuard {
    fn capture_and_clear() -> Self {
        let mut saved = Vec::with_capacity(PROXY_ENV_KEYS.len());
        for &key in PROXY_ENV_KEYS {
            saved.push((key, std::env::var(key).ok()));
            // SAFETY: serialized within this integration test process by `ENV_PROXY_LOCK`.
            unsafe {
                std::env::remove_var(key);
            }
        }
        Self { saved }
    }

    fn set(&self, key: &'static str, val: &str) {
        // SAFETY: serialized within this integration test process by `ENV_PROXY_LOCK`.
        unsafe {
            std::env::set_var(key, val);
        }
    }

    fn remove(&self, key: &'static str) {
        // SAFETY: serialized within this integration test process by `ENV_PROXY_LOCK`.
        unsafe {
            std::env::remove_var(key);
        }
    }
}

impl Drop for ProxyEnvGuard {
    fn drop(&mut self) {
        for (key, val) in self.saved.drain(..) {
            // SAFETY: serialized within this integration test process by `ENV_PROXY_LOCK`.
            unsafe {
                match val {
                    Some(v) => std::env::set_var(key, v),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}

#[derive(Debug, Default)]
struct RecordingObserver {
    authenticated: AtomicU32,
    listening: Mutex<Vec<Vec<String>>>,
}

impl AlpacaWsLifecycleObserver for RecordingObserver {
    fn on_ws_authenticated(&self) {
        self.authenticated.fetch_add(1, Ordering::SeqCst);
    }

    fn on_ws_listening(&self, streams: &[String]) {
        self.listening.lock().push(streams.to_vec());
    }

    fn on_ws_reconnecting(&self, _reconnect_count: u32) {}

    fn on_ws_auth_failed(&self, _reason: &str) {}

    fn on_ws_disconnected(&self, _reason: &str) {}
}

fn make_ws_config(ws_url: &str) -> AlpacaConfig {
    let cred = AlpacaCredential::new_checked("PKPROXYKEY123456", "SKPROXYSEC654321")
        .expect("valid test credential");
    AlpacaConfig::new_checked(
        AlpacaEnvironment::Paper,
        ALPACA_PAPER_HTTP_URL,
        ws_url,
        cred,
        5,
        1,
        50,
        200,
        20,
        ALPACA_VENUE,
    )
    .expect("valid AlpacaConfig")
}

fn sample_new_order_frame(cid: &str) -> String {
    serde_json::json!({
        "stream": "trade_updates",
        "data": {
            "event": "new",
            "timestamp": "2026-12-28T14:30:00Z",
            "position_qty": "0",
            "order": {
                "id": format!("v-{cid}"),
                "client_order_id": cid,
                "created_at": "2026-12-28T14:29:59Z",
                "submitted_at": "2026-12-28T14:29:59.100Z",
                "updated_at": "2026-12-28T14:30:00Z",
                "symbol": "NVDA",
                "qty": "10",
                "filled_qty": "0",
                "type": "limit",
                "side": "buy",
                "time_in_force": "day",
                "limit_price": "140.00",
                "status": "new"
            }
        }
    })
    .to_string()
}

async fn spawn_mock_alpaca_ws_server(
    bind_addr: &str,
    expected_cid: &'static str,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(bind_addr)
        .await
        .expect("bind local mock WS listener");
    let local_addr = listener.local_addr().expect("mock WS local_addr");
    let handle = tokio::spawn(async move {
        let (tcp_stream, _) = listener.accept().await.expect("accept WS TCP client");
        let mut ws = accept_async(tcp_stream)
            .await
            .expect("complete WebSocket upgrade");

        // 1. Verify outbound `authenticate` frame
        let auth_msg = ws
            .next()
            .await
            .expect("client must send authenticate frame")
            .expect("valid WS frame");
        let auth_json: serde_json::Value =
            serde_json::from_str(auth_msg.to_text().expect("text authenticate frame"))
                .expect("valid authenticate JSON");
        assert_eq!(auth_json["action"], "authenticate");
        assert_eq!(auth_json["data"]["key_id"], "PKPROXYKEY123456");
        assert_eq!(auth_json["data"]["secret_key"], "SKPROXYSEC654321");

        ws.send(WsMessage::Text(
            r#"[{"T":"success","msg":"connected"}]"#.into(),
        ))
        .await
        .expect("send connected greeting");
        ws.send(WsMessage::Text(
            r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#
                .into(),
        ))
        .await
        .expect("send authorized frame");

        // 2. Verify outbound `listen` frame for `trade_updates`
        let listen_msg = ws
            .next()
            .await
            .expect("client must send listen frame")
            .expect("valid WS frame");
        let listen_json: serde_json::Value =
            serde_json::from_str(listen_msg.to_text().expect("text listen frame"))
                .expect("valid listen JSON");
        assert_eq!(listen_json["action"], "listen");
        assert_eq!(
            listen_json["data"]["streams"],
            serde_json::json!(["trade_updates"])
        );

        ws.send(WsMessage::Text(
            r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#.into(),
        ))
        .await
        .expect("send listening confirmation");

        // 3. Emit one live `trade_updates` order event
        ws.send(WsMessage::Text(sample_new_order_frame(expected_cid).into()))
            .await
            .expect("send trade_updates frame");

        let _ = ws.next().await;
    });
    (local_addr, handle)
}

async fn spawn_mock_http_connect_proxy(
    target_ws_addr: SocketAddr,
    connect_requests: Arc<Mutex<Vec<String>>>,
    connect_count: Arc<AtomicUsize>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let proxy_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind local mock HTTP CONNECT proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy local_addr");
    let handle = tokio::spawn(async move {
        let (mut client_stream, _) = proxy_listener
            .accept()
            .await
            .expect("accept proxy client connection");

        let mut buf = Vec::with_capacity(2048);
        let mut tmp = [0u8; 512];
        let header_end = loop {
            let n = client_stream
                .read(&mut tmp)
                .await
                .expect("read CONNECT request headers");
            assert!(n > 0, "unexpected EOF before CONNECT headers completed");
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };

        let header_text = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let request_line = header_text.lines().next().unwrap_or("").to_string();
        connect_count.fetch_add(1, Ordering::SeqCst);
        connect_requests.lock().push(request_line);

        client_stream
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .expect("write 200 Connection Established");
        client_stream.flush().await.expect("flush CONNECT response");

        let mut upstream = TcpStream::connect(target_ws_addr)
            .await
            .expect("proxy dial local mock WS server");
        if header_end < buf.len() {
            upstream
                .write_all(&buf[header_end..])
                .await
                .expect("forward pipelined bytes after CONNECT");
        }
        let _ = copy_bidirectional(&mut client_stream, &mut upstream).await;
    });
    (proxy_addr, handle)
}

async fn assert_ws_connect_and_handshake_succeeds(ws_url: &str, expected_cid: &str) {
    let observer = Arc::new(RecordingObserver::default());
    let obs_dyn: Arc<dyn AlpacaWsLifecycleObserver> = observer.clone();
    let mut client = AlpacaWsClient::new(
        make_ws_config(ws_url),
        AccountId::new("ALPACA-PROXY-001"),
        2,
        0,
        Some(obs_dyn),
    )
    .expect("construct AlpacaWsClient");

    let mut rx = tokio::time::timeout(Duration::from_secs(5), client.connect())
        .await
        .expect("AlpacaWsClient::connect timed out")
        .unwrap_or_else(|err| panic!("AlpacaWsClient::connect({ws_url}) failed: {err}"));

    assert_eq!(client.session_state(), AlpacaWsSessionState::Listening);
    assert_eq!(observer.authenticated.load(Ordering::SeqCst), 1);
    assert_eq!(
        *observer.listening.lock(),
        vec![vec![TRADE_UPDATES_STREAM.to_string()]]
    );

    let update = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("timed out waiting for trade_updates event")
        .expect("update channel closed unexpectedly");
    assert_eq!(update.event_kind, AlpacaTradeEventKind::New);
    assert_eq!(update.order_status, OrderStatus::Accepted);
    assert_eq!(update.client_order_id, ClientOrderId::new(expected_cid));

    client.disconnect().await;
    assert_eq!(client.session_state(), AlpacaWsSessionState::Disconnected);
}

#[tokio::test]
async fn test_contract_c1_ws_client_tunnels_non_loopback_host_via_env_http_connect_proxy() {
    let _serial = ENV_PROXY_LOCK.lock().await;
    let env_guard = ProxyEnvGuard::capture_and_clear();

    let (ws_addr, ws_task) = spawn_mock_alpaca_ws_server("127.0.0.1:0", "cid-proxy-tunnel-1").await;
    let connect_requests = Arc::new(Mutex::new(Vec::new()));
    let connect_count = Arc::new(AtomicUsize::new(0));
    let (proxy_addr, proxy_task) =
        spawn_mock_http_connect_proxy(ws_addr, connect_requests.clone(), connect_count.clone())
            .await;

    let proxy_url = format!("http://{proxy_addr}");
    env_guard.set("HTTP_PROXY", &proxy_url);

    // `trade-updates.alpaca.test` is unresolvable without the proxy; succeeding proves
    // `AlpacaWsClient::connect` issued `CONNECT trade-updates.alpaca.test:80` via `HTTP_PROXY`.
    assert_ws_connect_and_handshake_succeeds(
        "ws://trade-updates.alpaca.test:80/stream",
        "cid-proxy-tunnel-1",
    )
    .await;

    assert_eq!(connect_count.load(Ordering::SeqCst), 1);
    let recorded = connect_requests.lock().clone();
    assert_eq!(recorded.len(), 1);
    assert!(
        recorded[0].starts_with("CONNECT trade-updates.alpaca.test:80 HTTP/1."),
        "expected HTTP CONNECT tunnel for trade-updates.alpaca.test:80, got {:?}",
        recorded[0]
    );

    let _ = ws_task.await;
    let _ = proxy_task.await;
}

#[tokio::test]
async fn test_contract_c2_ws_client_bypasses_dead_env_proxy_for_loopback_and_no_proxy_rules() {
    let _serial = ENV_PROXY_LOCK.lock().await;
    let env_guard = ProxyEnvGuard::capture_and_clear();

    // Dead proxy port (`127.0.0.1:1`) — any attempt to use the proxy fails immediately.
    env_guard.set("HTTP_PROXY", "http://127.0.0.1:1");
    env_guard.set("HTTPS_PROXY", "http://127.0.0.1:1");

    // 1. Loopback IPv4 `127.0.0.1` bypasses dead proxy even with NO_PROXY unset
    {
        let (ws_addr, ws_task) =
            spawn_mock_alpaca_ws_server("127.0.0.1:0", "cid-loopback-v4").await;
        let url = format!("ws://127.0.0.1:{}/stream", ws_addr.port());
        assert_ws_connect_and_handshake_succeeds(&url, "cid-loopback-v4").await;
        let _ = ws_task.await;
    }

    // 2. Loopback `localhost` bypasses dead proxy even with NO_PROXY unset
    {
        let (ws_addr, ws_task) =
            spawn_mock_alpaca_ws_server("127.0.0.1:0", "cid-loopback-localhost").await;
        let url = format!("ws://localhost:{}/stream", ws_addr.port());
        assert_ws_connect_and_handshake_succeeds(&url, "cid-loopback-localhost").await;
        let _ = ws_task.await;
    }

    // 3. Loopback IPv6 `[::1]` bypasses dead proxy even with NO_PROXY unset
    if let Ok(v6_probe) = TcpListener::bind("[::1]:0").await {
        drop(v6_probe);
        let (ws_addr_v6, ws_task_v6) =
            spawn_mock_alpaca_ws_server("[::1]:0", "cid-loopback-v6").await;
        let url_v6 = format!("ws://[::1]:{}/stream", ws_addr_v6.port());
        assert_ws_connect_and_handshake_succeeds(&url_v6, "cid-loopback-v6").await;
        let _ = ws_task_v6.await;
    }

    // 4. `NO_PROXY` / `no_proxy` bypass rules (exact match, `.suffix` suffix match, and `*`)
    //    Use a non-loopback hostname that resolves locally via /etc/hosts (`kubernetes.docker.internal`)
    //    so zero external DNS/network calls occur.
    let local_alias = "kubernetes.docker.internal";
    let alias_resolves_locally = tokio::net::lookup_host((local_alias, 80)).await.is_ok();
    assert!(
        alias_resolves_locally,
        "expected {local_alias} in /etc/hosts to resolve locally for offline NO_PROXY verification"
    );

    // Control check: with NO_PROXY empty and dead HTTP_PROXY=127.0.0.1:1, non-loopback hostname MUST fail!
    {
        env_guard.remove("NO_PROXY");
        env_guard.remove("no_proxy");
        let mut failing_client = AlpacaWsClient::new(
            make_ws_config(&format!("ws://{local_alias}:19999/stream")),
            AccountId::new("ALPACA-PROXY-FAIL"),
            2,
            0,
            None,
        )
        .expect("construct AlpacaWsClient");
        let res = tokio::time::timeout(Duration::from_secs(3), failing_client.connect()).await;
        assert!(
            matches!(res, Ok(Err(_))),
            "non-loopback host without NO_PROXY must attempt dead HTTP_PROXY and fail, got {res:?}"
        );
    }

    // 4a. Exact hostname match in `NO_PROXY`
    {
        env_guard.remove("no_proxy");
        env_guard.set("NO_PROXY", "other.example, kubernetes.docker.internal");
        let (ws_addr, ws_task) =
            spawn_mock_alpaca_ws_server("127.0.0.1:0", "cid-noproxy-exact").await;
        let url = format!("ws://{local_alias}:{}/stream", ws_addr.port());
        assert_ws_connect_and_handshake_succeeds(&url, "cid-noproxy-exact").await;
        let _ = ws_task.await;
    }

    // 4b. `.suffix` match in lowercase `no_proxy`
    {
        env_guard.remove("NO_PROXY");
        env_guard.set("no_proxy", ".docker.internal");
        let (ws_addr, ws_task) =
            spawn_mock_alpaca_ws_server("127.0.0.1:0", "cid-noproxy-suffix").await;
        let url = format!("ws://{local_alias}:{}/stream", ws_addr.port());
        assert_ws_connect_and_handshake_succeeds(&url, "cid-noproxy-suffix").await;
        let _ = ws_task.await;
    }

    // 4c. Wildcard `*` in `NO_PROXY`
    {
        env_guard.remove("no_proxy");
        env_guard.set("NO_PROXY", "*");
        let (ws_addr, ws_task) =
            spawn_mock_alpaca_ws_server("127.0.0.1:0", "cid-noproxy-star").await;
        let url = format!("ws://{local_alias}:{}/stream", ws_addr.port());
        assert_ws_connect_and_handshake_succeeds(&url, "cid-noproxy-star").await;
        let _ = ws_task.await;
    }

    // 4d. `NO_PROXY=""` empty string MUST NOT short-circuit non-empty lowercase `no_proxy`
    {
        env_guard.set("NO_PROXY", "");
        env_guard.set("no_proxy", ".docker.internal");
        let (ws_addr, ws_task) =
            spawn_mock_alpaca_ws_server("127.0.0.1:0", "cid-empty-upper-noproxy").await;
        let url = format!("ws://{local_alias}:{}/stream", ws_addr.port());
        assert_ws_connect_and_handshake_succeeds(&url, "cid-empty-upper-noproxy").await;
        let _ = ws_task.await;
    }

    // 4e. IPv6 `NO_PROXY` entries (`[::1]:8080`, `fd00::1`) parsed properly alongside host rules
    {
        env_guard.remove("no_proxy");
        env_guard.set(
            "NO_PROXY",
            "[::1]:8080, fd00::1, [fe80::1]:9000, kubernetes.docker.internal",
        );
        let (ws_addr, ws_task) =
            spawn_mock_alpaca_ws_server("127.0.0.1:0", "cid-ipv6-noproxy-list").await;
        let url = format!("ws://{local_alias}:{}/stream", ws_addr.port());
        assert_ws_connect_and_handshake_succeeds(&url, "cid-ipv6-noproxy-list").await;
        let _ = ws_task.await;
    }
}
