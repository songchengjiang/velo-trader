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
    protocol::{Environment, ExchangeResult, NukeTaskState, Reply},
};

use super::{MockOpenOrder, SpawnedVelod, TEST_ACCOUNT_ADDR, has_marker, next_ns};

struct Round2MockState {
    open_orders: Mutex<Vec<MockOpenOrder>>,
    quotes: Mutex<HashMap<String, (String, String)>>,
    quote_time_override_ms: AtomicU64,
    l2_requests: AtomicUsize,
    fail_all_perp_metas: AtomicBool,
    native_twap_submits: AtomicUsize,
    cancel_oids: Mutex<Vec<u64>>,
    next_twap_id: AtomicU64,
}

impl Round2MockState {
    fn new() -> Arc<Self> {
        let mut quotes = HashMap::new();
        quotes.insert(
            "BTC".to_owned(),
            ("49999.0".to_owned(), "50001.0".to_owned()),
        );
        Arc::new(Self {
            open_orders: Mutex::new(Vec::new()),
            quotes: Mutex::new(quotes),
            quote_time_override_ms: AtomicU64::new(0),
            l2_requests: AtomicUsize::new(0),
            fail_all_perp_metas: AtomicBool::new(false),
            native_twap_submits: AtomicUsize::new(0),
            cancel_oids: Mutex::new(Vec::new()),
            next_twap_id: AtomicU64::new(95_000),
        })
    }

    fn quote_for(&self, coin: &str) -> (String, String) {
        self.quotes
            .lock()
            .unwrap()
            .get(coin)
            .cloned()
            .unwrap_or_else(|| ("49999.0".to_owned(), "50001.0".to_owned()))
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
        .unwrap_or_default()
        .as_millis() as u64
}

async fn spawn_round2_http(
    state: Arc<Round2MockState>,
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
                        let header_str = String::from_utf8_lossy(&buf[..pos]);
                        for line in header_str.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse::<usize>().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && total >= end + content_len
                    {
                        break;
                    }
                }
                let end = header_end.unwrap();
                let body = &buf[end..end + content_len];
                let req_json: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
                let req_type = req_json.get("type").and_then(Value::as_str).unwrap_or("");
                let (status_line, resp_body) = match req_type {
                    "meta" => (
                        "HTTP/1.1 200 OK",
                        json!({
                            "universe": [
                                {"name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false}
                            ],
                            "collateralToken": 0
                        }),
                    ),
                    "allPerpMetas" => {
                        if state.fail_all_perp_metas.load(Ordering::SeqCst) {
                            (
                                "HTTP/1.1 503 Service Unavailable",
                                json!({"error": "allPerpMetas unavailable"}),
                            )
                        } else {
                            (
                                "HTTP/1.1 200 OK",
                                json!([{
                                    "universe": [
                                        {"name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false}
                                    ],
                                    "collateralToken": 0
                                }]),
                            )
                        }
                    }
                    "perpDexs" => ("HTTP/1.1 200 OK", json!([null])),
                    "metaAndAssetCtxs" => (
                        "HTTP/1.1 200 OK",
                        json!([
                            {"universe": [{"name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false}]},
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
                    ),
                    "spotMeta" => (
                        "HTTP/1.1 200 OK",
                        json!({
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
                    ),
                    "spotMetaAndAssetCtxs" => (
                        "HTTP/1.1 200 OK",
                        json!([{"universe": [], "tokens": []}, []]),
                    ),
                    "clearinghouseState" => (
                        "HTTP/1.1 200 OK",
                        json!({
                            "assetPositions": [],
                            "crossMaintenanceMarginUsed": "0.0",
                            "marginSummary": {
                                "accountValue": "100000.0",
                                "totalNtlPos": "0.0",
                                "totalRawUsd": "100000.0",
                                "totalMarginUsed": "0.0"
                            },
                            "crossMarginSummary": {
                                "accountValue": "100000.0",
                                "totalNtlPos": "0.0",
                                "totalRawUsd": "100000.0",
                                "totalMarginUsed": "0.0"
                            },
                            "withdrawable": "100000.0",
                            "time": now_ms()
                        }),
                    ),
                    "orderStatus" => ("HTTP/1.1 200 OK", json!({"status": "unknownOid"})),
                    "spotClearinghouseState" => ("HTTP/1.1 200 OK", json!({"balances": []})),
                    "userAbstraction" => ("HTTP/1.1 200 OK", json!("disabled")),
                    "frontendOpenOrders" | "openOrders" => {
                        let orders: Vec<Value> = state
                            .open_orders
                            .lock()
                            .unwrap()
                            .iter()
                            .map(|o| {
                                json!({
                                    "coin": o.coin,
                                    "side": o.side,
                                    "limitPx": o.limit_px,
                                    "sz": o.sz,
                                    "origSz": o.sz,
                                    "oid": o.oid,
                                    "cloid": o.cloid,
                                    "timestamp": now_ms(),
                                    "reduceOnly": false,
                                    "orderType": "Limit",
                                    "tif": "Gtc",
                                    "isTrigger": false,
                                    "isPositionTpsl": false,
                                    "triggerPx": "0.0",
                                    "triggerCondition": "N/A",
                                    "children": []
                                })
                            })
                            .collect();
                        ("HTTP/1.1 200 OK", Value::Array(orders))
                    }
                    "userFills" | "userFillsByTime" | "historicalOrders" | "userFunding"
                    | "twapHistory" => ("HTTP/1.1 200 OK", json!([])),
                    "l2Book" => {
                        state.l2_requests.fetch_add(1, Ordering::SeqCst);
                        let coin = req_json
                            .get("coin")
                            .and_then(Value::as_str)
                            .unwrap_or("BTC");
                        let (bid, ask) = state.quote_for(coin);
                        (
                            "HTTP/1.1 200 OK",
                            json!({
                                "coin": coin,
                                "time": state.book_time_ms(),
                                "levels": [
                                    [{"px": bid, "sz": "10.0", "n": 1}],
                                    [{"px": ask, "sz": "10.0", "n": 1}]
                                ]
                            }),
                        )
                    }
                    "activeAssetData" => (
                        "HTTP/1.1 200 OK",
                        json!({
                            "user": TEST_ACCOUNT_ADDR,
                            "coin": "BTC",
                            "leverage": {"type": "cross", "value": 10},
                            "maxTradeSzs": ["100.0", "100.0"],
                            "availableToTrade": ["100000.0", "100000.0"],
                            "markPx": "50000.0"
                        }),
                    ),
                    _ => ("HTTP/1.1 200 OK", json!({})),
                };
                let body_str = serde_json::to_string(&resp_body).unwrap();
                let resp = format!(
                    "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
                    body_str.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });
    (addr, handle)
}

async fn spawn_round2_ws(state: Arc<Round2MockState>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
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
                    let Ok(req) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };
                    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
                    if method == "ping" {
                        let _ = ws
                            .send(Message::Text(json!({"channel": "pong"}).to_string().into()))
                            .await;
                        continue;
                    }
                    if method == "subscribe" {
                        let sub = req.get("subscription").cloned().unwrap_or(Value::Null);
                        let sub_type = sub.get("type").and_then(Value::as_str).unwrap_or("");
                        let ack = json!({
                            "channel": "subscriptionResponse",
                            "data": {"method": "subscribe", "subscription": sub}
                        });
                        let _ = ws.send(Message::Text(ack.to_string().into())).await;
                        if sub_type == "allDexsClearinghouseState" {
                            let snap = json!({
                                "channel": "allDexsClearinghouseState",
                                "data": {
                                    "user": TEST_ACCOUNT_ADDR,
                                    "clearinghouseStates": [["", {
                                        "assetPositions": [],
                                        "marginSummary": {
                                            "accountValue": "100000.0",
                                            "totalNtlPos": "0.0",
                                            "totalRawUsd": "100000.0",
                                            "totalMarginUsed": "0.0"
                                        },
                                        "crossMarginSummary": {
                                            "accountValue": "100000.0",
                                            "totalNtlPos": "0.0",
                                            "totalRawUsd": "100000.0",
                                            "totalMarginUsed": "0.0"
                                        },
                                        "withdrawable": "100000.0",
                                        "time": now_ms()
                                    }]]
                                }
                            });
                            let _ = ws.send(Message::Text(snap.to_string().into())).await;
                        }
                    } else if method == "post" {
                        let id = req.get("id").and_then(Value::as_u64).unwrap_or(1);
                        let action_type = req
                            .pointer("/request/payload/action/type")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let response_payload = match action_type {
                            "cancel" => {
                                let cancels = req
                                    .pointer("/request/payload/action/cancels")
                                    .and_then(Value::as_array)
                                    .unwrap();
                                for order in cancels {
                                    let oid = order["o"].as_u64().unwrap();
                                    state.cancel_oids.lock().unwrap().push(oid);
                                    state.open_orders.lock().unwrap().retain(|o| o.oid != oid);
                                }
                                json!({
                                    "status": "ok",
                                    "response": {"type": "cancel", "data": {"statuses": ["success"]}}
                                })
                            }
                            "twapOrder" => {
                                state.native_twap_submits.fetch_add(1, Ordering::SeqCst);
                                let tid = state.next_twap_id.fetch_add(1, Ordering::SeqCst);
                                json!({
                                    "status": "ok",
                                    "response": {
                                        "type": "twapOrder",
                                        "data": {"status": {"running": {"twapId": tid}}}
                                    }
                                })
                            }
                            _ => json!({
                                "status": "ok",
                                "response": {"type": "default"}
                            }),
                        };
                        let resp = json!({
                            "channel": "post",
                            "data": {
                                "id": id,
                                "response": {
                                    "type": "action",
                                    "payload": response_payload
                                }
                            }
                        });
                        let _ = ws.send(Message::Text(resp.to_string().into())).await;
                    }
                }
            });
        }
    });
    (addr, handle)
}

/// R2 P1 Fix 1 permanent regression: an opening native TWAP whose 8s-old tight quote ages past the
/// 10s freshness budget while blocked behind a real SQLite write lock MUST be rejected after
/// unlock with `risk_price_guard` (`reason=stale_quote`), ZERO `twapOrder` venue sends, a cleanly
/// resolved SQLite native attempt row, and a released risk reservation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2_p1_opening_native_twap_stale_after_sqlite_lock_zero_sends_and_clean_rollback() {
    let mock = Round2MockState::new();
    let (http_addr, _h) = spawn_round2_http(Arc::clone(&mock)).await;
    let (ws_addr, _w) = spawn_round2_ws(Arc::clone(&mock)).await;
    let dir = TempDir::new().unwrap();
    let ns = next_ns("r2-p1-twap-wal-rollback");
    let path = intent_db_path_in(dir.path(), Environment::Testnet, Some(&ns)).unwrap();
    let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    // Connect with a 600 USD account exposure cap so a 0.01 BTC @ 50000 (= 500 USD) opening TWAP
    // fits once; if the rejected pre-send TWAP leaked its risk reservation, a subsequent 0.01 BTC
    // TWAP would fail with `risk_account_limit`.
    assert!(matches!(
        daemon.send_cmd("connect max-account-exposure 600").await,
        Reply::CommandResult { .. }
    ));

    let writer = rusqlite::Connection::open(&path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE;").unwrap();
    let event_ms = now_ms() - 8_000;
    let prior_requests = mock.l2_requests.load(Ordering::SeqCst);
    mock.quote_time_override_ms
        .store(event_ms, Ordering::SeqCst);

    let send = daemon.send_cmd("twap buy 0.01 over 5 for BTC");
    let release = async {
        timeout(Duration::from_secs(2), async {
            while mock.l2_requests.load(Ordering::SeqCst) == prior_requests {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("admission quote must be fetched while SQLite WAL write lock is held");
        assert!(now_ms() - event_ms < 10_000);
        while now_ms() - event_ms <= 10_150 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(mock.native_twap_submits.load(Ordering::SeqCst), 0);
        writer.execute_batch("ROLLBACK;").unwrap();
    };
    let (reply, ()) = tokio::join!(send, release);
    drop(writer);

    let Reply::CommandError { error } = reply else {
        panic!("stale opening native TWAP after SQLite unlock must be rejected: {reply:?}");
    };
    assert_eq!(error.code, "risk_price_guard");
    assert!(
        has_marker(&error.message, "reason=stale_quote"),
        "expected reason=stale_quote, got: {}",
        error.message
    );
    assert_eq!(
        mock.native_twap_submits.load(Ordering::SeqCst),
        0,
        "stale opening native TWAP must perform ZERO venue sends"
    );

    // Verify SQLite native_order_attempts has ZERO unresolved pending rows.
    let reader = rusqlite::Connection::open(&path).unwrap();
    let pending_count: i64 = reader
        .query_row(
            "SELECT COUNT(*) FROM native_order_attempts WHERE venue_order_id IS NULL AND rejection IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        pending_count, 0,
        "pre-send rejected native TWAP must not leave an unresolved row in SQLite"
    );
    drop(reader);

    // Verify risk reservation was cleanly released: restoring a fresh quote lets a fresh 0.01 BTC
    // opening TWAP succeed under the 600 USD max-account limit.
    mock.quote_time_override_ms.store(0, Ordering::SeqCst);
    let fresh_reply = daemon.send_cmd("twap buy 0.01 over 5 for BTC").await;
    assert!(
        matches!(fresh_reply, Reply::CommandResult { .. }),
        "released risk reservation must allow a fresh opening TWAP: {fresh_reply:?}"
    );
    assert_eq!(mock.native_twap_submits.load(Ordering::SeqCst), 1);

    daemon.shutdown().await;
}

/// R2 P1 Fix 3 permanent regression: when `allPerpMetas` returns HTTP 503 during emergency `nuke`,
/// reachable default-DEX resting orders (e.g. uncached OID `9200`) MUST STILL BE CANCELED on the
/// venue, AND `nuke` MUST still finish in `HaltedForManualReview` with the incomplete DEX coverage
/// error recorded (NEVER `CompletedLatched`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2_p1_nuke_cancels_reachable_default_dex_order_when_all_perp_metas_fails() {
    let mock = Round2MockState::new();
    let (http_addr, _h) = spawn_round2_http(Arc::clone(&mock)).await;
    let (ws_addr, _w) = spawn_round2_ws(Arc::clone(&mock)).await;
    let dir = TempDir::new().unwrap();
    let ns = next_ns("r2-p1-nuke-partial-dex");
    let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    assert!(matches!(
        daemon.send_cmd("connect").await,
        Reply::CommandResult { .. }
    ));

    mock.open_orders.lock().unwrap().push(MockOpenOrder {
        oid: 9200,
        cloid: None,
        coin: "BTC".to_owned(),
        side: "B".to_owned(),
        limit_px: "48000.0".to_owned(),
        sz: "0.0100".to_owned(),
    });
    mock.fail_all_perp_metas.store(true, Ordering::SeqCst);

    let reply = daemon.send_cmd("nuke --all --force-close-all").await;
    daemon.shutdown().await;

    let cancels = mock.cancel_oids.lock().unwrap().clone();
    assert_eq!(
        cancels,
        vec![9200],
        "emergency nuke must cancel reachable default-DEX OID 9200 even when allPerpMetas returns 503: {reply:?}"
    );

    let Reply::CommandResult { result, .. } = reply else {
        panic!("expected CommandResult with NukeReport, got: {reply:?}");
    };
    let Some(ExchangeResult::Nuke(report)) = result.exchange else {
        panic!("expected ExchangeResult::Nuke, got: {:?}", result.exchange);
    };
    assert_eq!(
        report.state,
        NukeTaskState::HaltedForManualReview,
        "incomplete DEX coverage must NEVER complete as CompletedLatched: {report:?}"
    );
    assert!(report.latched);
    assert!(report.verified_at_ms.is_none());
    assert!(
        report
            .failure_reasons
            .iter()
            .any(|r| r.contains("503") || r.contains("DEX discovery")),
        "failure_reasons must record incomplete DEX coverage: {:?}",
        report.failure_reasons
    );
}
