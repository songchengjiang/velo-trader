use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::{
    data_dir::intent_db_path_in,
    protocol::{Environment, ExchangeResult, RecoveryState, Reply},
};

use super::{
    MockOpenOrder, SpawnedVelod, TEST_ACCOUNT_ADDR, has_marker, next_ns, read_paused_from_sqlite,
};

struct Round1MockState {
    open_orders: Mutex<Vec<MockOpenOrder>>,
    positions: Mutex<HashMap<String, Decimal>>,
    quotes: Mutex<HashMap<String, (String, String)>>,
    quote_time_override_ms: AtomicU64,
    fail_frontend_after_first: AtomicBool,
    frontend_calls: AtomicUsize,
    fail_all_perp_metas: AtomicBool,
    all_perp_metas_calls: AtomicUsize,
    native_twap_submits: AtomicUsize,
    next_twap_id: AtomicU64,
}

impl Round1MockState {
    fn new() -> Arc<Self> {
        let mut quotes = HashMap::new();
        quotes.insert(
            "BTC".to_owned(),
            ("49999.0".to_owned(), "50001.0".to_owned()),
        );
        Arc::new(Self {
            open_orders: Mutex::new(Vec::new()),
            positions: Mutex::new(HashMap::new()),
            quotes: Mutex::new(quotes),
            quote_time_override_ms: AtomicU64::new(0),
            fail_frontend_after_first: AtomicBool::new(false),
            frontend_calls: AtomicUsize::new(0),
            fail_all_perp_metas: AtomicBool::new(false),
            all_perp_metas_calls: AtomicUsize::new(0),
            native_twap_submits: AtomicUsize::new(0),
            next_twap_id: AtomicU64::new(85_000),
        })
    }

    fn set_quote(&self, coin: &str, bid: &str, ask: &str) {
        self.quotes
            .lock()
            .unwrap()
            .insert(coin.to_owned(), (bid.to_owned(), ask.to_owned()));
    }

    fn quote_for(&self, coin: &str) -> (String, String) {
        self.quotes
            .lock()
            .unwrap()
            .get(coin)
            .cloned()
            .unwrap_or_else(|| ("49999.0".to_owned(), "50001.0".to_owned()))
    }

    fn set_position(&self, coin: &str, qty: Decimal) {
        self.positions.lock().unwrap().insert(coin.to_owned(), qty);
    }

    fn book_time_ms(&self) -> u64 {
        let override_ms = self.quote_time_override_ms.load(Ordering::SeqCst);
        if override_ms > 0 {
            override_ms
        } else {
            now_ms()
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

async fn spawn_round1_http(
    state: Arc<Round1MockState>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65_536];
                let mut total = 0usize;
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let Ok(n) = socket.read(&mut buf[total..]).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    total += n;
                    if header_end.is_none()
                        && let Some(pos) = buf[..total].windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let headers = String::from_utf8_lossy(&buf[..pos]);
                        for line in headers.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && total >= end + content_len
                    {
                        break;
                    }
                }
                let end = header_end.unwrap_or(0);
                let req_json: Value =
                    serde_json::from_slice(&buf[end..total.min(end + content_len)])
                        .unwrap_or(Value::Null);
                let req_type = req_json.get("type").and_then(Value::as_str).unwrap_or("");
                let ts_now = now_ms();
                let mut status_line = "HTTP/1.1 200 OK";

                let resp_json = match req_type {
                    "allPerpMetas" => {
                        state.all_perp_metas_calls.fetch_add(1, Ordering::SeqCst);
                        if state.fail_all_perp_metas.load(Ordering::SeqCst) {
                            status_line = "HTTP/1.1 503 Service Unavailable";
                            json!({"error": "allPerpMetas unavailable"})
                        } else {
                            json!([{
                                "universe": [{
                                    "name": "BTC",
                                    "szDecimals": 4,
                                    "maxLeverage": 50,
                                    "onlyIsolated": false
                                }],
                                "collateralToken": 0
                            }])
                        }
                    }
                    "meta" => json!({
                        "universe": [{
                            "name": "BTC",
                            "szDecimals": 4,
                            "maxLeverage": 50,
                            "onlyIsolated": false
                        }],
                        "collateralToken": 0
                    }),
                    "metaAndAssetCtxs" => json!([
                        {
                            "universe": [{
                                "name": "BTC",
                                "szDecimals": 4,
                                "maxLeverage": 50,
                                "onlyIsolated": false
                            }]
                        },
                        [{
                            "funding": "0.0001",
                            "openInterest": "100.0",
                            "prevDayPx": "50000.0",
                            "dayNtlVlm": "1000000.0",
                            "premium": "0.0",
                            "oraclePx": "50000.0",
                            "markPx": "50000.0",
                            "midPx": "50000.0",
                            "impactPxs": ["49999.0", "50001.0"]
                        }]
                    ]),
                    "spotMeta" => json!({
                        "tokens": [{
                            "name": "USDC",
                            "szDecimals": 8,
                            "weiDecimals": 8,
                            "index": 0,
                            "tokenId": "0x00000000000000000000000000000000",
                            "isCanonical": true
                        }],
                        "universe": []
                    }),
                    "perpDexs" => json!([null]),
                    "clearinghouseState" => {
                        let positions = state.positions.lock().unwrap();
                        let asset_positions: Vec<Value> = positions
                            .iter()
                            .filter(|(_, qty)| !qty.is_zero())
                            .map(|(coin, qty)| {
                                let px = Decimal::from(50_000);
                                let pos_val = (qty.abs() * px).normalize().to_string();
                                json!({
                                    "type": "oneWay",
                                    "position": {
                                        "coin": coin,
                                        "cumFunding": {
                                            "allTime": "0.0",
                                            "sinceChange": "0.0",
                                            "sinceOpen": "0.0"
                                        },
                                        "entryPx": px.to_string(),
                                        "leverage": { "type": "cross", "value": 10 },
                                        "liquidationPx": "1000.0",
                                        "marginUsed": "500.0",
                                        "maxLeverage": 50,
                                        "positionValue": pos_val,
                                        "returnOnEquity": "0.0",
                                        "szi": qty.normalize().to_string(),
                                        "unrealizedPnl": "0.0"
                                    }
                                })
                            })
                            .collect();
                        json!({
                            "assetPositions": asset_positions,
                            "crossMaintenanceMarginUsed": "0.0",
                            "crossMarginSummary": {
                                "accountValue": "100000.0",
                                "totalMarginUsed": "0.0",
                                "totalNtlPos": "0.0",
                                "totalRawUsd": "100000.0"
                            },
                            "marginSummary": {
                                "accountValue": "100000.0",
                                "totalMarginUsed": "0.0",
                                "totalNtlPos": "0.0",
                                "totalRawUsd": "100000.0"
                            },
                            "time": ts_now,
                            "withdrawable": "100000.0"
                        })
                    }
                    "frontendOpenOrders" | "openOrders" => {
                        let call_idx = state.frontend_calls.fetch_add(1, Ordering::SeqCst);
                        if state.fail_frontend_after_first.load(Ordering::SeqCst) && call_idx >= 1 {
                            json!({"unexpected": "no authoritative open-order result"})
                        } else {
                            let orders = state.open_orders.lock().unwrap();
                            let arr: Vec<Value> = orders
                                .iter()
                                .map(|o| {
                                    json!({
                                        "coin": o.coin,
                                        "side": o.side,
                                        "limitPx": o.limit_px,
                                        "sz": o.sz,
                                        "oid": o.oid,
                                        "timestamp": ts_now,
                                        "origSz": o.sz,
                                        "cloid": o.cloid,
                                        "orderType": "Limit",
                                        "tif": "Gtc",
                                        "isTrigger": false,
                                        "isPositionTpsl": false,
                                        "reduceOnly": false,
                                        "triggerPx": "0.0",
                                        "triggerCondition": "N/A",
                                        "children": []
                                    })
                                })
                                .collect();
                            Value::Array(arr)
                        }
                    }
                    "orderStatus" => json!({ "status": "unknownOid" }),
                    "spotClearinghouseState" => json!({ "balances": [] }),
                    "userAbstraction" => json!("disabled"),
                    "userFills" | "userFillsByTime" | "historicalOrders" | "userFunding"
                    | "twapHistory" => json!([]),
                    "l2Book" => {
                        let coin = req_json
                            .get("coin")
                            .and_then(Value::as_str)
                            .unwrap_or("BTC");
                        let (bid, ask) = state.quote_for(coin);
                        json!({
                            "coin": coin,
                            "time": state.book_time_ms(),
                            "levels": [
                                [{ "px": bid, "sz": "2.0", "n": 1 }],
                                [{ "px": ask, "sz": "2.0", "n": 1 }]
                            ]
                        })
                    }
                    "activeAssetData" => json!({
                        "user": TEST_ACCOUNT_ADDR,
                        "coin": "BTC",
                        "leverage": { "type": "cross", "value": 10 },
                        "maxTradeSzs": ["10.0", "10.0"],
                        "availableToTrade": ["100000.0", "100000.0"],
                        "markPx": "50000.0"
                    }),
                    _ => json!({}),
                };

                let body = serde_json::to_vec(&resp_json).unwrap();
                let header = format!(
                    "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = socket.write_all(header.as_bytes()).await;
                let _ = socket.write_all(&body).await;
            });
        }
    });
    (addr, handle)
}

async fn spawn_round1_ws(state: Arc<Round1MockState>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                while let Some(Ok(msg)) = ws.next().await {
                    let Message::Text(text) = msg else {
                        continue;
                    };
                    let Ok(parsed) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };
                    let method = parsed.get("method").and_then(Value::as_str).unwrap_or("");
                    if method == "ping" {
                        let _ = ws
                            .send(Message::Text(json!({"channel": "pong"}).to_string().into()))
                            .await;
                        continue;
                    }
                    if method == "subscribe" {
                        let sub = parsed.get("subscription").cloned().unwrap_or(Value::Null);
                        let _ = ws
                            .send(Message::Text(
                                json!({
                                    "channel": "subscriptionResponse",
                                    "data": { "method": "subscribe", "subscription": sub }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                        let sub_type = sub.get("type").and_then(Value::as_str).unwrap_or("");
                        let coin = sub.get("coin").and_then(Value::as_str).unwrap_or("BTC");
                        let (bid, ask) = state.quote_for(coin);
                        let ts_book = state.book_time_ms();
                        if sub_type == "bbo" {
                            let _ = ws
                                .send(Message::Text(
                                    json!({
                                        "channel": "bbo",
                                        "data": {
                                            "coin": coin,
                                            "time": ts_book,
                                            "bbo": [
                                                { "px": bid, "sz": "2.0", "n": 1 },
                                                { "px": ask, "sz": "2.0", "n": 1 }
                                            ]
                                        }
                                    })
                                    .to_string()
                                    .into(),
                                ))
                                .await;
                        } else if sub_type == "l2Book" {
                            let _ = ws
                                .send(Message::Text(
                                    json!({
                                        "channel": "l2Book",
                                        "data": {
                                            "coin": coin,
                                            "time": ts_book,
                                            "levels": [
                                                [{ "px": bid, "sz": "2.0", "n": 1 }],
                                                [{ "px": ask, "sz": "2.0", "n": 1 }]
                                            ]
                                        }
                                    })
                                    .to_string()
                                    .into(),
                                ))
                                .await;
                        }
                        continue;
                    }
                    if method == "post" {
                        let id = parsed.get("id").and_then(Value::as_u64).unwrap_or(1);
                        let req = parsed.get("request").cloned().unwrap_or(Value::Null);
                        let action_type = req
                            .pointer("/payload/action/type")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let response_payload = match action_type {
                            "twapOrder" => {
                                state.native_twap_submits.fetch_add(1, Ordering::SeqCst);
                                let tid = state.next_twap_id.fetch_add(1, Ordering::SeqCst);
                                json!({
                                    "status": "ok",
                                    "response": {
                                        "type": "twapOrder",
                                        "data": { "status": { "running": { "twapId": tid } } }
                                    }
                                })
                            }
                            _ => json!({ "status": "ok", "response": { "type": action_type } }),
                        };
                        let _ = ws
                            .send(Message::Text(
                                json!({
                                    "channel": "post",
                                    "data": {
                                        "id": id,
                                        "response": {
                                            "type": "action",
                                            "payload": response_payload
                                        }
                                    }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                    }
                }
            });
        }
    });
    (addr, handle)
}

/// Finding #1 [P1]: `halt` -> `paused = true` -> incomplete open-order reconciliation
/// (`WaitingForReconciliation`, `orphan_open_order_count = 0`) -> `resume` rejected with
/// `reconciliation_required` and SQLite `paused == true` preserved immediately and after exit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_resume_rejected_while_orphan_reconcile_incomplete_preserves_sqlite_paused() {
    let mock = Round1MockState::new();
    mock.fail_frontend_after_first.store(true, Ordering::SeqCst);
    let (http_addr, _h) = spawn_round1_http(Arc::clone(&mock)).await;
    let (ws_addr, _w) = spawn_round1_ws(Arc::clone(&mock)).await;
    let dir = TempDir::new().unwrap();
    let ns = next_ns("r1-resume-incomplete");
    let db_path = intent_db_path_in(dir.path(), Environment::Testnet, Some(&ns)).unwrap();

    let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    assert!(matches!(
        daemon.send_cmd("connect").await,
        Reply::CommandResult { .. }
    ));

    let Reply::CommandResult { result, .. } = daemon.send_cmd("query status").await else {
        panic!("expected recovery status");
    };
    let Some(ExchangeResult::RecoveryStatus(rec)) = result.exchange else {
        panic!("expected RecoveryStatus");
    };
    assert_eq!(rec.state, RecoveryState::WaitingForReconciliation);
    assert_eq!(rec.orphan_open_order_count, 0);

    assert!(matches!(
        daemon.send_cmd("halt").await,
        Reply::CommandResult { .. }
    ));
    assert!(read_paused_from_sqlite(&db_path));

    let resume = daemon.send_cmd("resume").await;
    let Reply::CommandError { error } = resume else {
        panic!("resume must be rejected while orphan reconciliation is incomplete: {resume:?}");
    };
    assert_eq!(error.code, "reconciliation_required");
    assert!(
        read_paused_from_sqlite(&db_path),
        "SQLite paused must remain true immediately after rejected resume"
    );

    daemon.shutdown().await;
    assert!(
        read_paused_from_sqlite(&db_path),
        "SQLite paused must remain true after daemon exit"
    );
}

/// Finding #2(a) [P1]: When `allPerpMetas` fails and startup falls back to default-DEX `meta`,
/// open-order reconciliation MUST fail closed instead of clearing the orphan latch on an empty
/// default-DEX `frontendOpenOrders` response.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_fallback_dex_metadata_fails_closed_without_clearing_orphan_latch() {
    let mock = Round1MockState::new();
    mock.fail_all_perp_metas.store(true, Ordering::SeqCst);
    let (http_addr, _h) = spawn_round1_http(Arc::clone(&mock)).await;
    let (ws_addr, _w) = spawn_round1_ws(Arc::clone(&mock)).await;
    let dir = TempDir::new().unwrap();
    let ns = next_ns("r1-dex-fallback");

    let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    assert!(matches!(
        daemon.send_cmd("connect").await,
        Reply::CommandResult { .. }
    ));

    let Reply::CommandResult { result, .. } = daemon.send_cmd("query status").await else {
        panic!("expected status");
    };
    let Some(ExchangeResult::RecoveryStatus(rec)) = result.exchange else {
        panic!("expected RecoveryStatus");
    };
    assert_eq!(
        rec.state,
        RecoveryState::WaitingForReconciliation,
        "fallback default-DEX metadata must NEVER promote to Ready: {rec:?}"
    );
    assert!(
        mock.all_perp_metas_calls.load(Ordering::SeqCst) >= 2,
        "query_open_orders must independently attempt authoritative allPerpMetas"
    );

    let open = daemon.send_cmd("limit buy 0.01 at 50000 for BTC").await;
    assert!(
        matches!(&open, Reply::CommandError { error } if error.code == "reconciliation_required"),
        "opening must stay blocked under fallback DEX coverage: {open:?}"
    );

    // Once authoritative DEX discovery recovers, daemon promotes cleanly to Ready on retry.
    mock.fail_all_perp_metas.store(false, Ordering::SeqCst);
    timeout(Duration::from_secs(10), async {
        loop {
            let _ = daemon.send_cmd("resume").await;
            if let Reply::CommandResult { result, .. } = daemon.send_cmd("query status").await
                && let Some(ExchangeResult::RecoveryStatus(r)) = result.exchange
                && r.state == RecoveryState::Ready
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("daemon must promote to Ready once authoritative allPerpMetas recovers");

    daemon.shutdown().await;
}

/// Finding #2(b) [P1]: A persisted native TWAP `twapId` (e.g. `85000`) MUST NEVER claim an
/// unrelated external regular open order whose `oid` is numerically equal (`85000`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_native_twap_id_never_claims_external_regular_open_order_oid() {
    let mock = Round1MockState::new();
    let (http_addr, _h) = spawn_round1_http(Arc::clone(&mock)).await;
    let (ws_addr, _w) = spawn_round1_ws(Arc::clone(&mock)).await;
    let dir = TempDir::new().unwrap();
    let ns = next_ns("r1-twap-oid-collision");

    // Session 1: submit a native TWAP that receives `twapId = 85000` (persisted in SQLite
    // `native_order_attempts.venue_order_id = '85000'`).
    let daemon1 = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    assert!(matches!(
        daemon1.send_cmd("connect").await,
        Reply::CommandResult { .. }
    ));
    let twap_reply = daemon1.send_cmd("twap buy 0.01 over 5 for BTC").await;
    assert!(
        matches!(
            &twap_reply,
            Reply::CommandResult { result, .. }
                if matches!(result.exchange, Some(ExchangeResult::TwapPlaced(ref t)) if t.twap_id == 85_000)
        ),
        "expected native TWAP twap_id=85000, got: {twap_reply:?}"
    );
    daemon1.shutdown().await;

    // Seed an external regular open order with numeric `oid == 85000` (same integer as `twapId`!).
    mock.open_orders.lock().unwrap().push(MockOpenOrder {
        oid: 85_000,
        cloid: Some("0x0000000000000000000000000000dead".to_owned()),
        coin: "BTC".to_owned(),
        side: "B".to_owned(),
        limit_px: "48000.0".to_owned(),
        sz: "0.02".to_owned(),
    });

    // Session 2: connect against the same SQLite DB -> external regular order oid=85000 MUST still
    // be detected as an unattributed orphan (`orphan_open_order_count == 1`).
    let daemon2 = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    assert!(matches!(
        daemon2.send_cmd("connect").await,
        Reply::CommandResult { .. }
    ));
    let Reply::CommandResult { result, .. } = daemon2.send_cmd("query status").await else {
        panic!("expected recovery status");
    };
    let Some(ExchangeResult::RecoveryStatus(rec)) = result.exchange else {
        panic!("expected RecoveryStatus");
    };
    assert_eq!(rec.state, RecoveryState::WaitingForReconciliation);
    assert_eq!(
        rec.orphan_open_order_count, 1,
        "native TWAP twapId=85000 must NEVER claim regular open order oid=85000: {rec:?}"
    );
    assert!(
        rec.last_error
            .as_deref()
            .is_some_and(|e| has_marker(e, "reason=orphan_open_orders")),
        "expected reason=orphan_open_orders in last_error: {:?}",
        rec.last_error
    );

    let open_reply = daemon2.send_cmd("limit buy 0.01 at 50000 for BTC").await;
    assert!(
        matches!(&open_reply, Reply::CommandError { error } if error.code == "reconciliation_required" && has_marker(&error.message, "reason=orphan_open_orders")),
        "opening must stay blocked with orphan_open_orders: {open_reply:?}"
    );
    daemon2.shutdown().await;
}

/// Finding #4 [P1]: Opening native TWAP must enforce fresh two-sided orderbook & wide-spread
/// protection (0 venue submits on 400 bps wide spread or 60s-stale book), while confirmed
/// non-reversing `reduce_only` native TWAP remains allowed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_opening_native_twap_enforces_spread_and_freshness_while_reduce_only_allowed() {
    let mock = Round1MockState::new();
    // Seed a tight spread with 60s-stale venue `book.time` AND an open long 0.05 BTC position so
    // we can verify stale-book rejection, wide-spread rejection, and confirmed non-reversing
    // reduce_only exemption cleanly in one session.
    mock.set_quote("BTC", "49999.0", "50001.0");
    mock.quote_time_override_ms
        .store(now_ms().saturating_sub(60_000), Ordering::SeqCst);
    mock.set_position("BTC", Decimal::new(5, 2));
    let (http_addr, _h) = spawn_round1_http(Arc::clone(&mock)).await;
    let (ws_addr, _w) = spawn_round1_ws(Arc::clone(&mock)).await;
    let dir = TempDir::new().unwrap();
    let ns = next_ns("r1-twap-spread");

    let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    assert!(matches!(
        daemon.send_cmd("connect").await,
        Reply::CommandResult { .. }
    ));

    // 1. Opening native TWAP with tight spread but 60s-stale venue `book.time` -> rejected with
    //    `risk_price_guard` + `reason=stale_quote` and 0 venue submits.
    let stale_twap = daemon.send_cmd("twap buy 0.01 over 5 for BTC").await;
    assert!(
        matches!(&stale_twap, Reply::CommandError { error } if error.code == "risk_price_guard" && has_marker(&error.message, "reason=stale_quote")),
        "opening native TWAP with 60s-stale book must be rejected: {stale_twap:?}"
    );
    assert_eq!(mock.native_twap_submits.load(Ordering::SeqCst), 0);

    // 2. Refresh venue book to current time with a 400 bps wide spread -> cached stale quote
    //    forces a fresh venue fetch, and opening native TWAP is rejected with `reason=wide_spread`
    //    and 0 venue submits.
    mock.quote_time_override_ms.store(0, Ordering::SeqCst);
    mock.set_quote("BTC", "49000.0", "51000.0");
    let wide_twap = daemon.send_cmd("twap buy 0.01 over 5 for BTC").await;
    assert!(
        matches!(&wide_twap, Reply::CommandError { error } if error.code == "risk_price_guard" && has_marker(&error.message, "reason=wide_spread")),
        "opening native TWAP under wide spread must be rejected: {wide_twap:?}"
    );
    assert_eq!(mock.native_twap_submits.load(Ordering::SeqCst), 0);

    // 3. Confirmed non-reversing `reduce_only` native TWAP under 400 bps wide spread -> ALLOWED!
    let reduce_twap = daemon
        .send_cmd("twap sell 0.01 over 5 reduce for BTC")
        .await;
    assert!(
        matches!(
            &reduce_twap,
            Reply::CommandResult { result, .. }
                if matches!(result.exchange, Some(ExchangeResult::TwapPlaced(ref t)) if t.reduce_only)
        ),
        "confirmed non-reversing reduce_only native TWAP must remain allowed: {reduce_twap:?}"
    );
    assert_eq!(mock.native_twap_submits.load(Ordering::SeqCst), 1);

    daemon.shutdown().await;
}
