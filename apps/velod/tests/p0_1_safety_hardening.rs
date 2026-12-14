//! v5 P0-1 end-to-end loopback integration tests (`item:158`, Architect tracking `item:142`):
//! 1. Pillar 1 — Single clean SQLite DDL, no 0-byte pre-creation in `velod`, locked read-only
//!    WAL-consistent precheck with exact error codes + standalone `key=value` tags and 3-point
//!    (before startup, after rejection, after daemon exit) byte & SHA-256 invariance of BOTH DB
//!    and `-wal` (including legacy v2 WAL, empty 0-byte DB, WAL-only missing table `nuke_tasks`,
//!    and WAL-only missing column `account_risk_settings.paused`).
//! 2. Pillar 2 — Independent external orphan open-order latch (fresh DB, `max_market_exposure = None`):
//!    single `query recovery` reports `WaitingForReconciliation`, `execution_connected = true`,
//!    `orphan_open_order_count = 1`, `last_error` containing `reason=orphan_open_orders`; opening
//!    order rejected while `paused = false`; `halt` persists `paused = true` in IPC + SQLite;
//!    `resume` rejected with `code = "reconciliation_required"` + `reason=orphan_open_orders`
//!    preserving `paused = true` across IPC & SQLite before rejection, after rejection, and post-exit;
//!    0/0 venue submits and original external order untouched; authoritative zero-orphan reconciliation
//!    unlocks cleanly.
//! 3. Pillar 3 — Opening adverse-direction price protection (`500 bps` default) & abnormal wide-spread
//!    guard (`200 bps` default) + explicit overrides, fail-closed invalid override rejection, and
//!    confirmed non-reversing `reduce_only` exemption.
//! 4. Pillar 4 — Account-level serial total exposure limit (`max_account_exposure`): persisted in
//!    SQLite, visible in `query risk`, cross-symbol non-netting (`long BTC + short ETH`), and
//!    conservative enforcement across markets.

use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures_util::{SinkExt, StreamExt};
use rusqlite::{Connection, OpenFlags};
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
    ipc::{Endpoint, connect, read_frame, write_frame},
    protocol::{
        ControlRequest, Environment, ExchangeResult, IpcRequest, RecoveryState, Reply, Request,
    },
};
use velo_storage::{CURRENT_FORMAT_VERSION, VeloIntentDatabase};

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

const TEST_PRIVATE_KEY: &str = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TEST_ACCOUNT_ADDR: &str = "0x0000000000000000000000000000000000000001";
const IPC_TIMEOUT: Duration = Duration::from_secs(20);

static NEXT_NS: AtomicUsize = AtomicUsize::new(0);

fn next_ns(prefix: &str) -> String {
    format!(
        "p01-{prefix}-{}-{}",
        std::process::id(),
        NEXT_NS.fetch_add(1, Ordering::Relaxed)
    )
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn has_marker(message: &str, marker: &str) -> bool {
    message
        .split(|c: char| c.is_ascii_whitespace() || ",;[](){}|".contains(c))
        .any(|token| token == marker)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FileDigest {
    exists: bool,
    len: u64,
    bytes: Vec<u8>,
}

fn digest_of(path: &Path) -> FileDigest {
    match fs::read(path) {
        Ok(bytes) => FileDigest {
            exists: true,
            len: bytes.len() as u64,
            bytes,
        },
        Err(_) => FileDigest {
            exists: false,
            len: 0,
            bytes: Vec::new(),
        },
    }
}

fn wal_of(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push("-wal");
    PathBuf::from(s)
}

#[cfg(windows)]
fn apply_no_window(cmd: &mut Command) {
    use std::os::windows::process::CommandExt;
    cmd.creation_flags(CREATE_NO_WINDOW);
}

#[cfg(not(windows))]
fn apply_no_window(_: &mut Command) {}

#[derive(Clone, Debug)]
struct MockOpenOrder {
    oid: u64,
    cloid: Option<String>,
    coin: String,
    side: String,
    limit_px: String,
    sz: String,
}

struct MockVenueState {
    open_orders: Mutex<Vec<MockOpenOrder>>,
    positions: Mutex<HashMap<String, Decimal>>,
    quotes: Mutex<HashMap<String, (String, String)>>,
    order_submits: AtomicUsize,
    accepted_orders: AtomicUsize,
    next_oid: AtomicU64,
    next_tid: AtomicU64,
}

impl MockVenueState {
    fn new() -> Arc<Self> {
        let mut quotes = HashMap::new();
        quotes.insert(
            "BTC".to_owned(),
            ("49999.0".to_owned(), "50001.0".to_owned()),
        );
        quotes.insert("ETH".to_owned(), ("2999.0".to_owned(), "3001.0".to_owned()));
        Arc::new(Self {
            open_orders: Mutex::new(Vec::new()),
            positions: Mutex::new(HashMap::new()),
            quotes: Mutex::new(quotes),
            order_submits: AtomicUsize::new(0),
            accepted_orders: AtomicUsize::new(0),
            next_oid: AtomicU64::new(10_000),
            next_tid: AtomicU64::new(50_000),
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

    fn set_position(&self, coin: &str, szi: Decimal) {
        self.positions.lock().unwrap().insert(coin.to_owned(), szi);
    }

    fn apply_fill(&self, coin: &str, side: &str, sz: Decimal) {
        let mut pos = self.positions.lock().unwrap();
        let entry = pos.entry(coin.to_owned()).or_insert(Decimal::ZERO);
        if side == "B" {
            *entry += sz;
        } else {
            *entry -= sz;
        }
    }

    fn coin_szi(&self, coin: &str) -> Decimal {
        self.positions
            .lock()
            .unwrap()
            .get(coin)
            .copied()
            .unwrap_or(Decimal::ZERO)
    }
}

async fn read_http_request_body(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 2048];
    let mut header_end = None;
    let mut content_len = 0usize;
    while let Ok(n) = stream.read(&mut chunk).await {
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if header_end.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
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
            && buf.len() >= end + content_len
        {
            return buf[end..end + content_len].to_vec();
        }
    }
    Vec::new()
}

async fn spawn_mock_http(state: Arc<MockVenueState>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let body_bytes = read_http_request_body(&mut stream).await;
                let req_json: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
                let req_type = req_json.get("type").and_then(Value::as_str).unwrap_or("");
                let ts_now = now_ms();

                let resp_json = match req_type {
                    "allPerpMetas" => json!([{
                        "universe": [
                            { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false },
                            { "name": "ETH", "szDecimals": 3, "maxLeverage": 25, "onlyIsolated": false }
                        ]
                    }]),
                    "meta" => json!({
                        "universe": [
                            { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false },
                            { "name": "ETH", "szDecimals": 3, "maxLeverage": 25, "onlyIsolated": false }
                        ]
                    }),
                    "metaAndAssetCtxs" => {
                        let (btc_bid, btc_ask) = state.quote_for("BTC");
                        let (eth_bid, eth_ask) = state.quote_for("ETH");
                        json!([
                            {
                                "universe": [
                                    { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false },
                                    { "name": "ETH", "szDecimals": 3, "maxLeverage": 25, "onlyIsolated": false }
                                ]
                            },
                            [
                                {
                                    "funding": "0.0001",
                                    "openInterest": "1000.0",
                                    "prevDayPx": "50000.0",
                                    "dayNtlVlm": "10000000.0",
                                    "premium": "0.0001",
                                    "oraclePx": "50000.0",
                                    "markPx": "50000.0",
                                    "midPx": "50000.0",
                                    "impactPxs": [btc_bid, btc_ask]
                                },
                                {
                                    "funding": "0.0001",
                                    "openInterest": "5000.0",
                                    "prevDayPx": "3000.0",
                                    "dayNtlVlm": "5000000.0",
                                    "premium": "0.0001",
                                    "oraclePx": "3000.0",
                                    "markPx": "3000.0",
                                    "midPx": "3000.0",
                                    "impactPxs": [eth_bid, eth_ask]
                                }
                            ]
                        ])
                    }
                    "spotMeta" => json!({
                        "tokens": [
                            { "name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0x00000000000000000000000000000000", "isCanonical": true }
                        ],
                        "universe": []
                    }),
                    "perpDexs" => json!([null]),
                    "clearinghouseState" => {
                        let positions_snapshot: Vec<(String, Decimal)> = state
                            .positions
                            .lock()
                            .unwrap()
                            .iter()
                            .filter(|(_, szi)| !szi.is_zero())
                            .map(|(c, q)| (c.clone(), *q))
                            .collect();
                        let asset_positions: Vec<Value> = positions_snapshot
                            .into_iter()
                            .map(|(coin, szi)| {
                                let (entry_px, liq_px, mult) = if coin == "ETH" {
                                    ("3000.0", "1500.0", Decimal::from(3_000))
                                } else {
                                    ("50000.0", "25000.0", Decimal::from(50_000))
                                };
                                let pos_val = (szi.abs() * mult).normalize().to_string();
                                json!({
                                    "type": "oneWay",
                                    "position": {
                                        "coin": coin,
                                        "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                        "entryPx": entry_px,
                                        "leverage": { "type": "cross", "value": 5 },
                                        "liquidationPx": liq_px,
                                        "marginUsed": "500.0",
                                        "maxLeverage": 50,
                                        "positionValue": pos_val,
                                        "returnOnEquity": "0.0",
                                        "szi": szi.normalize().to_string(),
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
                            "time": ts_now,
                            "levels": [
                                [{ "px": bid, "sz": "2.0", "n": 1 }],
                                [{ "px": ask, "sz": "2.0", "n": 1 }]
                            ]
                        })
                    }
                    "activeAssetData" => {
                        let coin = req_json
                            .get("coin")
                            .and_then(Value::as_str)
                            .unwrap_or("BTC");
                        let mark_px = if coin == "ETH" { "3000.0" } else { "50000.0" };
                        json!({
                            "user": TEST_ACCOUNT_ADDR,
                            "coin": coin,
                            "leverage": { "type": "cross", "value": 5 },
                            "maxTradeSzs": ["10.0", "10.0"],
                            "availableToTrade": ["100000.0", "100000.0"],
                            "markPx": mark_px
                        })
                    }
                    _ => json!({}),
                };

                let body = serde_json::to_vec(&resp_json).unwrap();
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(header.as_bytes()).await;
                let _ = stream.write_all(&body).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (addr, handle)
}

async fn spawn_mock_ws(state: Arc<MockVenueState>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                while let Some(Ok(msg)) = ws.next().await {
                    let Message::Text(text) = msg else {
                        if let Message::Ping(p) = msg {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        continue;
                    };
                    let Ok(val) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };
                    let method = val.get("method").and_then(Value::as_str).unwrap_or("");
                    match method {
                        "ping" => {
                            let _ = ws
                                .send(Message::Text(json!({"channel": "pong"}).to_string().into()))
                                .await;
                        }
                        "subscribe" => {
                            let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                            let ack = json!({
                                "channel": "subscriptionResponse",
                                "data": { "method": "subscribe", "subscription": sub }
                            });
                            let _ = ws.send(Message::Text(ack.to_string().into())).await;

                            let sub_type = sub.get("type").and_then(Value::as_str).unwrap_or("");
                            let coin = sub.get("coin").and_then(Value::as_str).unwrap_or("BTC");
                            let (bid, ask) = state.quote_for(coin);
                            let ts_now = now_ms();
                            if sub_type == "bbo" {
                                let tick = json!({
                                    "channel": "bbo",
                                    "data": {
                                        "coin": coin,
                                        "time": ts_now,
                                        "bbo": [
                                            { "px": bid, "sz": "2.0", "n": 1 },
                                            { "px": ask, "sz": "2.0", "n": 1 }
                                        ]
                                    }
                                });
                                let _ = ws.send(Message::Text(tick.to_string().into())).await;
                            } else if sub_type == "l2Book" {
                                let book = json!({
                                    "channel": "l2Book",
                                    "data": {
                                        "coin": coin,
                                        "time": ts_now,
                                        "levels": [
                                            [{ "px": bid, "sz": "2.0", "n": 1 }],
                                            [{ "px": ask, "sz": "2.0", "n": 1 }]
                                        ]
                                    }
                                });
                                let _ = ws.send(Message::Text(book.to_string().into())).await;
                            }
                        }
                        "post" => {
                            let req_id = val.get("id").and_then(Value::as_u64).unwrap_or(1);
                            let action = val
                                .pointer("/request/payload/action")
                                .cloned()
                                .unwrap_or(Value::Null);
                            let action_type =
                                action.get("type").and_then(Value::as_str).unwrap_or("");
                            let ts_now = now_ms();
                            let mut ws_pushes: Vec<Value> = Vec::new();

                            let response_payload = match action_type {
                                "order" => {
                                    state.order_submits.fetch_add(1, Ordering::SeqCst);
                                    let orders = action
                                        .get("orders")
                                        .and_then(Value::as_array)
                                        .cloned()
                                        .unwrap_or_default();
                                    let mut statuses = Vec::with_capacity(orders.len());
                                    let mut updates = Vec::with_capacity(orders.len());
                                    for o in &orders {
                                        state.accepted_orders.fetch_add(1, Ordering::SeqCst);
                                        let oid = state.next_oid.fetch_add(1, Ordering::Relaxed);
                                        let coin = match o.get("a").and_then(Value::as_u64) {
                                            Some(1) => "ETH",
                                            _ => "BTC",
                                        };
                                        let cloid = o
                                            .get("c")
                                            .and_then(Value::as_str)
                                            .map(ToOwned::to_owned);
                                        let side_str = if o
                                            .get("b")
                                            .and_then(Value::as_bool)
                                            .unwrap_or(true)
                                        {
                                            "B"
                                        } else {
                                            "A"
                                        };
                                        let limit_px = o
                                            .get("p")
                                            .and_then(Value::as_str)
                                            .unwrap_or("50000.0")
                                            .to_owned();
                                        let sz = o
                                            .get("s")
                                            .and_then(Value::as_str)
                                            .unwrap_or("0.01")
                                            .to_owned();
                                        let sz_dec =
                                            Decimal::from_str_exact(&sz).unwrap_or(Decimal::ZERO);
                                        let is_ioc =
                                            o.pointer("/t/limit/tif").and_then(Value::as_str)
                                                == Some("Ioc");

                                        if is_ioc {
                                            let tid =
                                                state.next_tid.fetch_add(1, Ordering::Relaxed);
                                            let start_pos =
                                                state.coin_szi(coin).normalize().to_string();
                                            state.apply_fill(coin, side_str, sz_dec);
                                            let mut filled = json!({
                                                "totalSz": sz,
                                                "avgPx": limit_px,
                                                "oid": oid,
                                            });
                                            if let Some(ref c) = cloid {
                                                filled["cloid"] = json!(c);
                                            }
                                            statuses.push(json!({ "filled": filled }));
                                            let mut order_obj = json!({
                                                "coin": coin,
                                                "side": side_str,
                                                "limitPx": limit_px,
                                                "sz": "0.0",
                                                "oid": oid,
                                                "timestamp": ts_now,
                                                "origSz": sz,
                                            });
                                            if let Some(ref c) = cloid {
                                                order_obj["cloid"] = json!(c);
                                            }
                                            updates.push(json!({
                                                "order": order_obj,
                                                "status": "filled",
                                                "statusTimestamp": ts_now
                                            }));
                                            let mut fill_obj = json!({
                                                "coin": coin,
                                                "px": limit_px,
                                                "sz": sz,
                                                "side": side_str,
                                                "time": ts_now,
                                                "startPosition": start_pos,
                                                "dir": if side_str == "B" { "Open Long" } else { "Close Long" },
                                                "closedPnl": "0.0",
                                                "hash": format!("0x{tid:016x}"),
                                                "oid": oid,
                                                "crossed": true,
                                                "fee": "0.0",
                                                "tid": tid,
                                                "feeToken": "USDC",
                                            });
                                            if let Some(ref c) = cloid {
                                                fill_obj["cloid"] = json!(c);
                                            }
                                            ws_pushes.push(json!({
                                                "channel": "userEvents",
                                                "data": { "fills": [fill_obj] }
                                            }));
                                        } else {
                                            state.open_orders.lock().unwrap().push(MockOpenOrder {
                                                oid,
                                                cloid: cloid.clone(),
                                                coin: coin.to_owned(),
                                                side: side_str.to_owned(),
                                                limit_px: limit_px.clone(),
                                                sz: sz.clone(),
                                            });
                                            let mut resting = json!({ "oid": oid });
                                            if let Some(ref c) = cloid {
                                                resting["cloid"] = json!(c);
                                            }
                                            statuses.push(json!({ "resting": resting }));
                                            let mut order_obj = json!({
                                                "coin": coin,
                                                "side": side_str,
                                                "limitPx": limit_px,
                                                "sz": sz,
                                                "oid": oid,
                                                "timestamp": ts_now,
                                                "origSz": sz,
                                            });
                                            if let Some(ref c) = cloid {
                                                order_obj["cloid"] = json!(c);
                                            }
                                            updates.push(json!({
                                                "order": order_obj,
                                                "status": "open",
                                                "statusTimestamp": ts_now
                                            }));
                                        }
                                    }
                                    if !updates.is_empty() {
                                        ws_pushes.push(json!({
                                            "channel": "orderUpdates",
                                            "data": updates
                                        }));
                                    }
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "order",
                                            "data": { "statuses": statuses }
                                        }
                                    })
                                }
                                _ => json!({
                                    "status": "ok",
                                    "response": { "type": "default" }
                                }),
                            };
                            let post_resp = json!({
                                "channel": "post",
                                "data": {
                                    "id": req_id,
                                    "response": {
                                        "type": "action",
                                        "payload": response_payload
                                    }
                                }
                            });
                            let _ = ws.send(Message::Text(post_resp.to_string().into())).await;
                            for push in ws_pushes {
                                let _ = ws.send(Message::Text(push.to_string().into())).await;
                            }
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    (addr, handle)
}

struct SpawnedVelod {
    child: Child,
    endpoint: Endpoint,
}

impl SpawnedVelod {
    async fn spawn(
        data_dir: &Path,
        ns: &str,
        http_addr: SocketAddr,
        ws_addr: SocketAddr,
        extra_args: &[&str],
    ) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_velod"));
        apply_no_window(&mut cmd);
        cmd.arg("--environment")
            .arg("testnet")
            .args(extra_args)
            .env("VELO_DATA_DIR", data_dir)
            .env("VELO_IPC_NAMESPACE", ns)
            .env("VELO_STRATEGY_DIR", data_dir)
            .env("VELO_TESTNET_HTTP_URL", format!("http://{http_addr}"))
            .env("VELO_TESTNET_WS_URL", format!("ws://{ws_addr}/ws"))
            .env("HYPERLIQUID_TESTNET_PK", TEST_PRIVATE_KEY)
            .env("HYPERLIQUID_ACCOUNT_ADDRESS", TEST_ACCOUNT_ADDR)
            .env("NO_PROXY", "127.0.0.1,localhost,::1")
            .env("VELO_CI_LOOPBACK_ONLY", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let child = cmd.spawn().expect("spawn velod");
        let endpoint = Endpoint::with_namespace(Environment::Testnet, ns).unwrap();

        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(Ok(mut stream)) =
                timeout(Duration::from_millis(500), connect(&endpoint)).await
                && write_frame(
                    &mut stream,
                    &IpcRequest::Control(ControlRequest::DaemonInfo),
                )
                .await
                .is_ok()
                && let Ok(Ok(Some(Reply::DaemonInfo { .. }))) =
                    timeout(Duration::from_secs(2), read_frame::<_, Reply>(&mut stream)).await
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for velod IPC readiness"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Self { child, endpoint }
    }

    async fn send_cmd(&self, expression: &str) -> Reply {
        let mut stream = timeout(IPC_TIMEOUT, connect(&self.endpoint))
            .await
            .unwrap()
            .unwrap();
        let req = IpcRequest::Command(Request {
            expression: expression.to_owned(),
            instrument: None,
            workdir: None,
        });
        write_frame(&mut stream, &req).await.unwrap();
        timeout(IPC_TIMEOUT, read_frame::<_, Reply>(&mut stream))
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    async fn shutdown(mut self) {
        if let Ok(Ok(mut stream)) = timeout(Duration::from_secs(2), connect(&self.endpoint)).await {
            let _ = write_frame(&mut stream, &IpcRequest::Control(ControlRequest::Shutdown)).await;
            let _ = timeout(Duration::from_secs(2), read_frame::<_, Reply>(&mut stream)).await;
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Drop for SpawnedVelod {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read_paused_from_sqlite(db_path: &Path) -> bool {
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .expect("open sqlite read-only");
    let raw: i64 = conn
        .query_row(
            "SELECT paused FROM account_risk_settings WHERE account_id = 'HYPERLIQUID-001'",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    raw != 0
}

#[path = "p0_1_safety_hardening/round1_regressions.rs"]
mod round1_regressions;
#[path = "p0_1_safety_hardening/round2_regressions.rs"]
mod round2_regressions;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pillar1_velod_connect_precheck_preserves_db_and_wal_bytes_across_3_checkpoints() {
    let mock = MockVenueState::new();
    let (http_addr, _h) = spawn_mock_http(Arc::clone(&mock)).await;
    let (ws_addr, _w) = spawn_mock_ws(Arc::clone(&mock)).await;

    let expected_tag = format!("expected={CURRENT_FORMAT_VERSION}");

    // Case A: Legacy v2 DB with WAL-only state -> db_schema_version_unsupported + reason=legacy_schema actual=2
    {
        let dir = TempDir::new().unwrap();
        let ns = next_ns("p1-v2");
        let db_path = intent_db_path_in(dir.path(), Environment::Testnet, Some(&ns)).unwrap();
        fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        let live_src = dir.path().join("v2-live.sqlite3");
        {
            let conn = Connection::open(&live_src).unwrap();
            conn.pragma_update(None, "journal_mode", "WAL").unwrap();
            conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
            conn.execute_batch(
                "CREATE TABLE db_meta (id INTEGER PRIMARY KEY CHECK (id = 1), owner_epoch INTEGER NOT NULL, restored_requires_reconcile INTEGER NOT NULL DEFAULT 0);
                 CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, applied_at_ms INTEGER NOT NULL);
                 INSERT INTO db_meta (id, owner_epoch, restored_requires_reconcile) VALUES (1, 1, 0);
                 INSERT INTO schema_migrations (version, checksum, applied_at_ms) VALUES (1, 'v1', 1000), (2, 'v2', 2000);",
            )
            .unwrap();
            fs::copy(&live_src, &db_path).unwrap();
            fs::copy(wal_of(&live_src), wal_of(&db_path)).unwrap();
        }
        let d0_db = digest_of(&db_path);
        let d0_wal = digest_of(&wal_of(&db_path));
        assert!(d0_wal.exists && d0_wal.len > 0);

        let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
        let reply = daemon.send_cmd("connect").await;
        let Reply::CommandError { error } = reply else {
            panic!("expected connect failure on legacy v2 DB, got {reply:?}");
        };
        assert_eq!(error.code, "db_schema_version_unsupported");
        assert!(
            has_marker(&error.message, "reason=legacy_schema"),
            "{}",
            error.message
        );
        assert!(has_marker(&error.message, "actual=2"), "{}", error.message);
        assert!(
            has_marker(&error.message, &expected_tag),
            "{}",
            error.message
        );

        // Checkpoint 2: immediately after rejection.
        assert_eq!(digest_of(&db_path), d0_db);
        assert_eq!(digest_of(&wal_of(&db_path)), d0_wal);

        daemon.shutdown().await;
        // Checkpoint 3: after daemon exit.
        assert_eq!(digest_of(&db_path), d0_db);
        assert_eq!(digest_of(&wal_of(&db_path)), d0_wal);
        assert_eq!(mock.order_submits.load(Ordering::SeqCst), 0);
    }

    // Case B: WAL-only missing column (`account_risk_settings.paused`) -> db_schema_incomplete + exact tags, 3-point invariance.
    {
        let dir = TempDir::new().unwrap();
        let ns = next_ns("p1-walcol");
        let db_path = intent_db_path_in(dir.path(), Environment::Testnet, Some(&ns)).unwrap();
        fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        let live_src = dir.path().join("walcol-live.sqlite3");
        drop(
            VeloIntentDatabase::open(
                &live_src,
                Environment::Testnet,
                nautilus_model::identifiers::AccountId::from("HYPERLIQUID-001"),
            )
            .unwrap(),
        );
        {
            let conn = Connection::open(&live_src).unwrap();
            conn.pragma_update(None, "journal_mode", "WAL").unwrap();
            conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
            conn.execute_batch(
                "ALTER TABLE account_risk_settings RENAME COLUMN paused TO paused_old;",
            )
            .unwrap();
            fs::copy(&live_src, &db_path).unwrap();
            fs::copy(wal_of(&live_src), wal_of(&db_path)).unwrap();
        }
        let d0_db = digest_of(&db_path);
        let d0_wal = digest_of(&wal_of(&db_path));

        let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
        let reply = daemon.send_cmd("connect").await;
        let Reply::CommandError { error } = reply else {
            panic!("expected connect failure on WAL-only missing column, got {reply:?}");
        };
        assert_eq!(error.code, "db_schema_incomplete");
        assert!(
            has_marker(&error.message, "reason=missing_column"),
            "{}",
            error.message
        );
        assert!(
            has_marker(&error.message, "column=account_risk_settings.paused"),
            "{}",
            error.message
        );
        assert_eq!(digest_of(&db_path), d0_db);
        assert_eq!(digest_of(&wal_of(&db_path)), d0_wal);

        daemon.shutdown().await;
        assert_eq!(digest_of(&db_path), d0_db);
        assert_eq!(digest_of(&wal_of(&db_path)), d0_wal);
    }

    // Case C: Existing 0-byte DB file -> db_integrity_check_failed + reason=unexpected_empty_file, unchanged.
    {
        let dir = TempDir::new().unwrap();
        let ns = next_ns("p1-zero");
        let db_path = intent_db_path_in(dir.path(), Environment::Testnet, Some(&ns)).unwrap();
        fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        fs::write(&db_path, b"").unwrap();
        let d0_db = digest_of(&db_path);

        let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
        let reply = daemon.send_cmd("connect").await;
        let Reply::CommandError { error } = reply else {
            panic!("expected connect failure on 0-byte DB, got {reply:?}");
        };
        assert_eq!(error.code, "db_integrity_check_failed");
        assert!(
            has_marker(&error.message, "reason=unexpected_empty_file"),
            "{}",
            error.message
        );
        assert_eq!(digest_of(&db_path), d0_db);
        assert!(!wal_of(&db_path).exists());

        daemon.shutdown().await;
        assert_eq!(digest_of(&db_path), d0_db);
        assert!(!wal_of(&db_path).exists());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pillar2_orphan_open_order_gate_preserves_paused_and_unlocks_only_on_zero_orphans() {
    let mock = MockVenueState::new();
    mock.open_orders.lock().unwrap().push(MockOpenOrder {
        oid: 9000,
        cloid: Some("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned()),
        coin: "BTC".to_owned(),
        side: "B".to_owned(),
        limit_px: "48000.0".to_owned(),
        sz: "0.0100".to_owned(),
    });
    let (http_addr, _h) = spawn_mock_http(Arc::clone(&mock)).await;
    let (ws_addr, _w) = spawn_mock_ws(Arc::clone(&mock)).await;

    let dir = TempDir::new().unwrap();
    let ns = next_ns("p2-orphan");
    let db_path = intent_db_path_in(dir.path(), Environment::Testnet, Some(&ns)).unwrap();

    // Fresh DB, NO max_market_exposure, NO max_account_exposure!
    let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    let connect_reply = daemon.send_cmd("connect").await;
    assert!(
        matches!(connect_reply, Reply::CommandResult { .. }),
        "connect must succeed into WaitingForReconciliation with orphan latch: {connect_reply:?}"
    );

    // 1. Single `query status` (recovery) simultaneously reports WaitingForReconciliation,
    //    execution_connected=true, orphan_open_order_count=1, last_error containing reason=orphan_open_orders.
    let status_reply = daemon.send_cmd("query status").await;
    let Reply::CommandResult { result, .. } = status_reply else {
        panic!("expected query status result: {status_reply:?}");
    };
    let Some(ExchangeResult::RecoveryStatus(rec)) = result.exchange else {
        panic!("expected RecoveryStatus");
    };
    assert_eq!(rec.state, RecoveryState::WaitingForReconciliation);
    assert!(rec.execution_connected);
    assert_eq!(rec.orphan_open_order_count, 1);
    assert!(
        rec.last_error
            .as_deref()
            .is_some_and(|e| has_marker(e, "reason=orphan_open_orders")),
        "last_error missing reason=orphan_open_orders: {:?}",
        rec.last_error
    );

    // 2. `query orders` sees OID 9000; `query pending` does NOT claim it.
    let orders_reply = daemon.send_cmd("query orders for BTC").await;
    let Reply::CommandResult {
        result: orders_res, ..
    } = orders_reply
    else {
        panic!("expected query orders result: {orders_reply:?}");
    };
    let Some(ExchangeResult::Orders(orders)) = orders_res.exchange else {
        panic!("expected Orders");
    };
    assert!(orders.iter().any(|o| o.venue_order_id.as_str() == "9000"));

    let pending_reply = daemon.send_cmd("query pending").await;
    let Reply::CommandResult {
        result: pending_res,
        ..
    } = pending_reply
    else {
        panic!("expected query pending result: {pending_reply:?}");
    };
    let Some(ExchangeResult::PendingOrders(pending)) = pending_res.exchange else {
        panic!("expected PendingOrders");
    };
    assert_eq!(pending.total, 0);

    // 3. Valid opening BUY rejected with reconciliation_required + reason=orphan_open_orders; paused stays false.
    let buy_reply = daemon.send_cmd("limit buy 0.01 at 49000 for BTC").await;
    let Reply::CommandError { error } = buy_reply else {
        panic!("opening order under orphan latch must be rejected: {buy_reply:?}");
    };
    assert_eq!(error.code, "reconciliation_required");
    assert!(
        has_marker(&error.message, "reason=orphan_open_orders"),
        "{}",
        error.message
    );

    let risk_reply = daemon.send_cmd("query risk").await;
    let Reply::CommandResult {
        result: risk_res, ..
    } = risk_reply
    else {
        panic!("expected query risk");
    };
    let Some(ExchangeResult::RiskStatus(risk)) = risk_res.exchange else {
        panic!("expected RiskStatus");
    };
    assert!(!risk.paused);
    assert!(!read_paused_from_sqlite(&db_path));

    // 4. Real `halt` persists paused=true; `resume` rejected with reconciliation_required + reason=orphan_open_orders
    //    AND paused stays true in IPC + SQLite before, after, and post-exit!
    let halt_reply = daemon.send_cmd("halt").await;
    assert!(
        matches!(halt_reply, Reply::CommandResult { .. }),
        "{halt_reply:?}"
    );
    assert!(read_paused_from_sqlite(&db_path));

    let resume_reply = daemon.send_cmd("resume").await;
    let Reply::CommandError { error } = resume_reply else {
        panic!("resume under orphan latch must be rejected: {resume_reply:?}");
    };
    assert_eq!(error.code, "reconciliation_required");
    assert!(
        has_marker(&error.message, "reason=orphan_open_orders"),
        "{}",
        error.message
    );

    let risk_after = daemon.send_cmd("query risk").await;
    let Reply::CommandResult {
        result: risk_after_res,
        ..
    } = risk_after
    else {
        panic!("expected query risk");
    };
    let Some(ExchangeResult::RiskStatus(risk_after_st)) = risk_after_res.exchange else {
        panic!("expected RiskStatus");
    };
    assert!(risk_after_st.paused);
    assert!(read_paused_from_sqlite(&db_path));

    daemon.shutdown().await;
    // Post-exit checks: paused still true in SQLite, 0/0 venue submits, OID 9000 still open!
    assert!(read_paused_from_sqlite(&db_path));
    assert_eq!(mock.order_submits.load(Ordering::SeqCst), 0);
    assert_eq!(mock.accepted_orders.load(Ordering::SeqCst), 0);
    assert_eq!(mock.open_orders.lock().unwrap().len(), 1);
    assert_eq!(mock.open_orders.lock().unwrap()[0].oid, 9000);

    // 5. External order disappears on venue -> restart + connect reconciles authoritatively to 0 orphans -> resume & opening order succeed!
    mock.open_orders.lock().unwrap().clear();
    let daemon2 = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    assert!(matches!(
        daemon2.send_cmd("connect").await,
        Reply::CommandResult { .. }
    ));
    let status2 = daemon2.send_cmd("query status").await;
    let Reply::CommandResult { result: s2, .. } = status2 else {
        panic!("expected status2");
    };
    let Some(ExchangeResult::RecoveryStatus(rec2)) = s2.exchange else {
        panic!("expected RecoveryStatus");
    };
    assert_eq!(rec2.state, RecoveryState::Ready);
    assert_eq!(rec2.orphan_open_order_count, 0);

    assert!(matches!(
        daemon2.send_cmd("resume").await,
        Reply::CommandResult { .. }
    ));
    assert!(matches!(
        daemon2.send_cmd("limit buy 0.01 at 49000 for BTC").await,
        Reply::CommandResult { .. }
    ));
    assert_eq!(mock.accepted_orders.load(Ordering::SeqCst), 1);
    daemon2.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pillar3_and_pillar4_price_guard_and_account_exposure_non_netting_end_to_end() {
    let mock = MockVenueState::new();
    let (http_addr, _h) = spawn_mock_http(Arc::clone(&mock)).await;
    let (ws_addr, _w) = spawn_mock_ws(Arc::clone(&mock)).await;

    let dir = TempDir::new().unwrap();
    let ns = next_ns("p3-p4");
    let db_path = intent_db_path_in(dir.path(), Environment::Testnet, Some(&ns)).unwrap();

    // Verify invalid CLI override fails closed at startup!
    let mut bad_cmd = Command::new(env!("CARGO_BIN_EXE_velod"));
    apply_no_window(&mut bad_cmd);
    let bad_out = bad_cmd
        .args(["--environment", "testnet", "--max-adverse-price-bps", "0"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!bad_out.status.success());

    let daemon = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    let connect_reply = daemon
        .send_cmd("connect max-account-exposure 10000 max-adverse-bps 500 max-spread-bps 200")
        .await;
    assert!(
        matches!(connect_reply, Reply::CommandResult { .. }),
        "connect with account exposure + price guard flags must succeed: {connect_reply:?}"
    );

    // Verify `query risk` and SQLite persistence for max_account_exposure + bps overrides.
    let risk_reply = daemon.send_cmd("query risk").await;
    let Reply::CommandResult {
        result: risk_res, ..
    } = risk_reply
    else {
        panic!("expected query risk");
    };
    let Some(ExchangeResult::RiskStatus(risk)) = risk_res.exchange else {
        panic!("expected RiskStatus");
    };
    assert_eq!(risk.max_account_exposure, Some(Decimal::from(10_000)));
    assert_eq!(risk.max_adverse_price_bps, Some(500));
    assert_eq!(risk.max_spread_bps, Some(200));

    // Pillar 3a: Adverse buy limit > 500 bps above best ask (50001 * 1.05 = 52501.05 -> 53000 rejected!)
    let adverse_reply = daemon.send_cmd("limit buy 0.01 at 53000 for BTC").await;
    let Reply::CommandError { error } = adverse_reply else {
        panic!("adverse buy > 500 bps must be rejected: {adverse_reply:?}");
    };
    assert_eq!(error.code, "risk_price_guard");
    assert!(
        has_marker(&error.message, "reason=adverse_price_deviation"),
        "{}",
        error.message
    );
    assert_eq!(mock.order_submits.load(Ordering::SeqCst), 0);

    // Pillar 4: Cross-symbol NON-NETTING account exposure check:
    // Buy 0.12 BTC @ 50000 (~$6,000 long) -> admitted!
    let btc_buy = daemon.send_cmd("limit buy 0.12 at 50000 for BTC").await;
    assert!(
        matches!(btc_buy, Reply::CommandResult { .. }),
        "6000 BTC buy under 10000 account limit must pass: {btc_buy:?}"
    );

    // Short 1.7 ETH @ 3000 ($5,100 short) -> 6000 + 5100 = 11100 > 10000 (NO cross-symbol netting!) -> rejected!
    let eth_sell_over = daemon.send_cmd("limit sell 1.7 at 3000 for ETH").await;
    let Reply::CommandError { error } = eth_sell_over else {
        panic!("non-netting account exposure > 10000 must be rejected: {eth_sell_over:?}");
    };
    assert_eq!(error.code, "risk_account_limit");

    // Short 1.0 ETH @ 3000 ($3,000 short) -> 6000 + 3000 = 9000 <= 10000 -> admitted!
    let eth_sell_ok = daemon.send_cmd("limit sell 1.0 at 3000 for ETH").await;
    assert!(
        matches!(eth_sell_ok, Reply::CommandResult { .. }),
        "9000 total exposure under 10000 account limit must pass: {eth_sell_ok:?}"
    );

    // Pillar 3b: Wide spread (> 200 bps) rejects opening order even at ask price!
    mock.set_quote("BTC", "49000.0", "51000.0"); // 2000/50000 = 400 bps > 200 bps
    // Wait briefly or query quote so cache/fresh quote reflects wide spread (l2Book / quote refresh).
    // Restart daemon against wide book to ensure WS/HTTP quotes immediately reflect wide spread.
    daemon.shutdown().await;

    // Verify max_account_exposure persisted in SQLite across restart.
    {
        let conn = Connection::open_with_flags(
            &db_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .unwrap();
        let saved: String = conn
            .query_row(
                "SELECT max_account_exposure FROM account_risk_settings WHERE account_id = 'HYPERLIQUID-001'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(saved, "10000");
    }

    // Clear open orders and seed an open long BTC position of 0.1 so we can verify:
    // - opening order under wide spread (400 bps > 200 bps) is REJECTED (`reason=wide_spread`)
    // - confirmed non-reversing `reduce_only` sell of 0.05 BTC IS EXEMPT and ACCEPTED!
    mock.open_orders.lock().unwrap().clear();
    mock.set_position("BTC", Decimal::new(1, 1));
    let daemon2 = SpawnedVelod::spawn(dir.path(), &ns, http_addr, ws_addr, &[]).await;
    assert!(matches!(
        daemon2.send_cmd("connect").await,
        Reply::CommandResult { .. }
    ));

    let wide_open = daemon2.send_cmd("limit buy 0.01 at 51000 for BTC").await;
    let Reply::CommandError { error } = wide_open else {
        panic!("opening order under 400 bps wide spread must be rejected: {wide_open:?}");
    };
    assert_eq!(error.code, "risk_price_guard");
    assert!(
        has_marker(&error.message, "reason=wide_spread"),
        "{}",
        error.message
    );

    let reduce_ok = daemon2
        .send_cmd("limit sell 0.05 at 49000 reduce for BTC")
        .await;
    assert!(
        matches!(reduce_ok, Reply::CommandResult { .. }),
        "confirmed non-reversing reduce_only must be exempt from wide-spread guard: {reduce_ok:?}"
    );
    daemon2.shutdown().await;
}

#[tokio::test]
async fn btc_eth_live_form_a_loopback_uses_two_bindings_on_one_account() {
    let mock = MockVenueState::new();
    let (http, h) = spawn_mock_http(mock.clone()).await;
    let (ws, w) = spawn_mock_ws(mock.clone()).await;
    let dir = TempDir::new().unwrap();
    std::fs::write(
        dir.path().join("dual.ts"),
        r#"export default {
        on_start(ctx){void ctx.trade.market({side:"BUY",amount:"0.01"});}
    };"#,
    )
    .unwrap();
    let daemon = SpawnedVelod::spawn(dir.path(), &next_ns("dual"), http, ws, &[]).await;
    let reply = daemon.send_cmd("connect max-account-exposure 10000").await;
    assert!(matches!(reply, Reply::CommandResult { .. }), "{reply:?}");
    for binding in ["for BTC", "--bind ETH"] {
        let reply = daemon
            .send_cmd(&format!("strat start dual {binding}"))
            .await;
        assert!(matches!(reply, Reply::CommandResult { .. }), "{reply:?}");
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while mock.accepted_orders.load(Ordering::SeqCst) < 2 {
        assert!(
            Instant::now() < deadline,
            "{:?}",
            daemon.send_cmd("strat status").await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for asset in ["BTC", "ETH"] {
        assert_eq!(mock.coin_szi(asset), Decimal::new(1, 2));
    }
    daemon.shutdown().await;
    h.abort();
    w.abort();
}
