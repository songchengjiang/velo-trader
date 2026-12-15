//! Phase 1 Track 1 Wave 3 (PR T1-1) integration tests for `crates/smart-orders` and
//! `SmartOrderManager` across Paper, deterministic Replay, and Mock Live modes.

use std::{
    collections::BTreeMap,
    fs::File,
    net::SocketAddr,
    path::Path,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use futures_util::{SinkExt, StreamExt};
use nautilus_common::msgbus::{self, switchboard::get_quotes_topic};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::QuoteTick,
    identifiers::{AccountId, InstrumentId, TraderId, Venue},
    orders::Order,
    types::{Currency, Money, Price, Quantity},
};
use parquet::arrow::ArrowWriter;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::LocalSet,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::{
    dsl::compile as parse_command,
    protocol::{ExchangeResult, NukeTaskState, ReplayState},
};
use velo_engine_core::{
    backtest_host::{BacktestRunConfig, BacktestRunMode},
    risk_gate::RiskAdmissionGate,
};
use velo_storage::VeloIntentDatabase;
use velo_venues::{VenueCredentials, VenueEnvironment, VenueLiveOptions, VenueRegistry};
use velod::{
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeContext, LiveNodeHost, LiveNodeHostConfig},
    smart_order_manager::SmartOrderManager,
};

const TEST_PRIVATE_KEY: &str = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TEST_ACCOUNT_ADDR: &str = "0x0000000000000000000000000000000000000001";

fn test_credentials() -> VenueCredentials {
    VenueCredentials {
        api_key: None,
        api_secret: TEST_PRIVATE_KEY.to_owned(),
        account_address: Some(TEST_ACCOUNT_ADDR.to_owned()),
        vault_address: None,
    }
}

fn dec(s: &str) -> Decimal {
    Decimal::from_str_exact(s).unwrap()
}

fn write_replay_l2_parquet(path: &Path, frames: &[(i64, &str, &str)]) {
    let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
        vec![
            Field::new("px", DataType::Utf8, false),
            Field::new("sz", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ],
        frames.len() * 2,
    )));
    let mut times = Vec::with_capacity(frames.len());
    for &(ts, bid, ask) in frames {
        times.push(ts);
        for price in [bid, ask] {
            let side = levels.values();
            let level = side.values();
            level
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(price);
            level
                .field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value("5.0000");
            level
                .field_builder::<Int32Builder>(2)
                .unwrap()
                .append_value(1);
            level.append(true);
            side.append(true);
        }
        levels.append(true);
    }
    let batch = RecordBatch::try_from_iter([
        ("time", Arc::new(Int64Array::from(times)) as _),
        ("levels", Arc::new(levels.finish()) as _),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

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
    next_oid: AtomicU64,
    next_tid: AtomicU64,
    open_orders: Mutex<Vec<MockOpenOrder>>,
    positions: Mutex<BTreeMap<String, Decimal>>,
    received_actions: Mutex<Vec<Value>>,
    received_subscriptions: Mutex<Vec<Value>>,
    mid_cancel_partial_fill_qty: Mutex<Option<Decimal>>,
    cancel_before_fill_delay_ms: Mutex<Option<u64>>,
    current_bid_ask: Mutex<(String, String)>,
    bbo_tx: tokio::sync::broadcast::Sender<Value>,
    twap_seen: std::sync::atomic::AtomicBool,
    fail_twap_history: std::sync::atomic::AtomicBool,
    twap_bad_request_delay: Mutex<Option<Duration>>,
    hold_twap: std::sync::atomic::AtomicBool,
    twap_waiting: tokio::sync::Notify,
    release_twap: tokio::sync::Notify,
    hold_post_twap_ch: std::sync::atomic::AtomicBool,
    release_ch: tokio::sync::Notify,
}

impl MockVenueState {
    fn new(bid: &str, ask: &str) -> Arc<Self> {
        let (bbo_tx, _) = tokio::sync::broadcast::channel(32);
        Arc::new(Self {
            next_oid: AtomicU64::new(92_000),
            next_tid: AtomicU64::new(600_000),
            open_orders: Mutex::new(Vec::new()),
            positions: Mutex::new(BTreeMap::new()),
            received_actions: Mutex::new(Vec::new()),
            received_subscriptions: Mutex::new(Vec::new()),
            mid_cancel_partial_fill_qty: Mutex::new(None),
            cancel_before_fill_delay_ms: Mutex::new(None),
            current_bid_ask: Mutex::new((bid.to_owned(), ask.to_owned())),
            bbo_tx,
            twap_seen: std::sync::atomic::AtomicBool::new(false),
            fail_twap_history: std::sync::atomic::AtomicBool::new(false),
            twap_bad_request_delay: Mutex::new(None),
            hold_twap: std::sync::atomic::AtomicBool::new(false),
            twap_waiting: tokio::sync::Notify::new(),
            release_twap: tokio::sync::Notify::new(),
            hold_post_twap_ch: std::sync::atomic::AtomicBool::new(false),
            release_ch: tokio::sync::Notify::new(),
        })
    }

    fn push_bbo(&self, coin: &str, bid: &str, ask: &str, _time_ms: u64) {
        let live_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        *self.current_bid_ask.lock().unwrap() = (bid.to_owned(), ask.to_owned());
        let msg = json!({
            "channel": "bbo",
            "data": {
                "coin": coin,
                "time": live_ms,
                "bbo": [
                    { "px": bid, "sz": "5.0", "n": 1 },
                    { "px": ask, "sz": "5.0", "n": 1 }
                ]
            }
        });
        let _ = self.bbo_tx.send(msg);
    }

    fn apply_fill(&self, coin: &str, side: &str, qty: Decimal) {
        let mut positions = self.positions.lock().unwrap();
        let entry = positions.entry(coin.to_owned()).or_insert(Decimal::ZERO);
        if side == "B" {
            *entry += qty;
        } else {
            *entry -= qty;
        }
        if entry.is_zero() {
            positions.remove(coin);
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

async fn spawn_mock_http_server(
    state: Arc<MockVenueState>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut tmp = [0u8; 2048];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let headers = String::from_utf8_lossy(&buf[..pos]);
                        for line in headers.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && buf.len() >= end + content_len
                    {
                        break;
                    }
                }
                let end = header_end.unwrap_or(0);
                let body_bytes = &buf[end..buf.len().min(end + content_len)];
                let req_json: Value = serde_json::from_slice(body_bytes).unwrap_or(Value::Null);
                let req_type = req_json.get("type").and_then(Value::as_str).unwrap_or("");
                let (bid, ask) = state.current_bid_ask.lock().unwrap().clone();

                let resp_json = match req_type {
                    "allPerpMetas" => json!([{
                        "universe": [
                            { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false }
                        ]
                    }]),
                    "meta" => json!({
                        "universe": [
                            { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false }
                        ]
                    }),
                    "metaAndAssetCtxs" => json!([
                        {
                            "universe": [
                                { "name": "BTC", "szDecimals": 4, "maxLeverage": 50, "onlyIsolated": false }
                            ]
                        },
                        [{
                            "funding": "0.0001",
                            "openInterest": "1000.0",
                            "prevDayPx": bid,
                            "dayNtlVlm": "10000000.0",
                            "premium": "0.0001",
                            "oraclePx": bid,
                            "markPx": bid,
                            "midPx": bid,
                            "impactPxs": [bid, ask]
                        }]
                    ]),
                    "spotMeta" => json!({
                        "tokens": [
                            { "name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0x00000000000000000000000000000000", "isCanonical": true }
                        ],
                        "universe": []
                    }),
                    "spotMetaAndAssetCtxs" => json!([{
                        "tokens": [
                            { "name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0x00000000000000000000000000000000", "isCanonical": true }
                        ],
                        "universe": []
                    }, []]),
                    "perpDexs" => json!([null]),
                    "userAbstraction" => json!("disabled"),
                    "activeAssetData" => json!({
                        "user": TEST_ACCOUNT_ADDR,
                        "coin": "BTC",
                        "leverage": { "type": "cross", "value": 10 },
                        "maxTradeSzs": ["10.0", "10.0"],
                        "availableToTrade": ["100000.0", "100000.0"],
                        "markPx": bid
                    }),
                    "l2Book" => json!({
                        "coin": "BTC",
                        "time": std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_millis() as u64,
                        "levels": [
                            [{ "px": bid, "sz": "5.0", "n": 1 }],
                            [{ "px": ask, "sz": "5.0", "n": 1 }]
                        ]
                    }),
                    "clearinghouseState" => {
                        if state.twap_seen.load(Ordering::SeqCst) {
                            while state.hold_post_twap_ch.load(Ordering::SeqCst) {
                                state.release_ch.notified().await;
                            }
                        }
                        let szi = state.coin_szi("BTC");
                        let asset_positions = if szi.is_zero() {
                            vec![]
                        } else {
                            vec![json!({
                                "type": "oneWay",
                                "position": {
                                    "coin": "BTC",
                                    "szi": szi.normalize().to_string(),
                                    "entryPx": "50000.0",
                                    "positionValue": (szi.abs() * dec("50000")).normalize().to_string(),
                                    "unrealizedPnl": "0.0",
                                    "returnOnEquity": "0.0",
                                    "liquidationPx": "10000.0",
                                    "marginUsed": "100.0",
                                    "maxLeverage": 50,
                                    "leverage": { "type": "cross", "value": 10 },
                                    "cumFunding": { "allTime": "0.0", "sinceOpen": "0.0", "sinceChange": "0.0" }
                                }
                            })]
                        };
                        json!({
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
                            "crossMaintenanceMarginUsed": "0.0",
                            "withdrawable": "100000.0",
                            "assetPositions": asset_positions,
                            "time": nautilus_core::time::get_atomic_clock_realtime().get_time_ns().as_millis()
                        })
                    }
                    "spotClearinghouseState" => json!({ "balances": [] }),
                    "frontendOpenOrders" | "openOrders" => {
                        let orders = state.open_orders.lock().unwrap();
                        let list: Vec<Value> = orders
                            .iter()
                            .map(|o| {
                                let mut obj = json!({
                                    "coin": o.coin,
                                    "side": o.side,
                                    "limitPx": o.limit_px,
                                    "sz": o.sz,
                                    "oid": o.oid,
                                    "timestamp": nautilus_core::time::get_atomic_clock_realtime().get_time_ns().as_millis(),
                                    "origSz": o.sz,
                                    "reduceOnly": false,
                                    "isTrigger": false,
                                    "orderType": "Limit",
                                    "tif": "Gtc"
                                });
                                if let Some(ref c) = o.cloid {
                                    obj["cloid"] = json!(c);
                                }
                                obj
                            })
                            .collect();
                        json!(list)
                    }
                    "twapHistory" => {
                        if state.hold_twap.load(Ordering::SeqCst) {
                            state.twap_waiting.notify_one();
                            state.release_twap.notified().await;
                        }
                        if state.fail_twap_history.load(Ordering::SeqCst) {
                            let body = r#"{"error":"simulated twapHistory outage"}"#;
                            let delay = *state.twap_bad_request_delay.lock().unwrap();
                            let status = if let Some(delay) = delay {
                                // Real HTTP latency even with the retry clock stopped.
                                if !delay.is_zero() {
                                    tokio::task::spawn_blocking(move || std::thread::sleep(delay))
                                        .await
                                        .unwrap();
                                }
                                "400 Bad Request"
                            } else {
                                "500 Internal Server Error"
                            };
                            let resp = format!(
                                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = stream.write_all(resp.as_bytes()).await;
                            return;
                        }
                        state.twap_seen.store(true, Ordering::SeqCst);
                        json!([])
                    }
                    "historicalOrders" | "userFills" | "userFillsByTime" | "userFunding" => {
                        json!([])
                    }
                    _ => json!({}),
                };

                let body = resp_json.to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    (addr, handle)
}

async fn spawn_mock_ws_server(
    state: Arc<MockVenueState>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                let mut bbo_rx = state.bbo_tx.subscribe();
                let mut subscribed_bbo = false;
                let (delayed_tx, mut delayed_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
                loop {
                    let msg = tokio::select! {
                        incoming = ws.next() => {
                            match incoming {
                                Some(Ok(m)) => m,
                                _ => break,
                            }
                        }
                        Ok(bbo_msg) = bbo_rx.recv(), if subscribed_bbo => {
                            let _ = ws.send(Message::Text(bbo_msg.to_string().into())).await;
                            continue;
                        }
                        Some(delayed_msg) = delayed_rx.recv() => {
                            let _ = ws.send(Message::Text(delayed_msg.to_string().into())).await;
                            continue;
                        }
                    };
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
                            state
                                .received_subscriptions
                                .lock()
                                .unwrap()
                                .push(sub.clone());
                            if sub.get("type").and_then(Value::as_str) == Some("bbo") {
                                subscribed_bbo = true;
                            }
                            let ack = json!({
                                "channel": "subscriptionResponse",
                                "data": {
                                    "method": "subscribe",
                                    "subscription": sub
                                }
                            });
                            let _ = ws.send(Message::Text(ack.to_string().into())).await;
                        }
                        "post" => {
                            let req_id = val.get("id").and_then(Value::as_u64).unwrap_or(1);
                            let action = val
                                .pointer("/request/payload/action")
                                .cloned()
                                .unwrap_or(Value::Null);
                            state.received_actions.lock().unwrap().push(action.clone());
                            let action_type =
                                action.get("type").and_then(Value::as_str).unwrap_or("");

                            let mut ws_pushes: Vec<Value> = Vec::new();
                            let mut delayed_pushes: Vec<(u64, Value)> = Vec::new();
                            let response_payload = match action_type {
                                "order" => {
                                    let orders = action
                                        .get("orders")
                                        .and_then(Value::as_array)
                                        .cloned()
                                        .unwrap_or_default();
                                    let mut statuses = Vec::new();
                                    let mut updates = Vec::new();
                                    for o in &orders {
                                        let oid = state.next_oid.fetch_add(1, Ordering::Relaxed);
                                        let coin = "BTC";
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
                                                "timestamp": 1_700_000_000_020u64,
                                                "origSz": sz,
                                            });
                                            if let Some(ref c) = cloid {
                                                order_obj["cloid"] = json!(c);
                                            }
                                            updates.push(json!({
                                                "order": order_obj,
                                                "status": "filled",
                                                "statusTimestamp": 1_700_000_000_020u64
                                            }));
                                            let mut fill_obj = json!({
                                                "coin": coin,
                                                "px": limit_px,
                                                "sz": sz,
                                                "side": side_str,
                                                "time": 1_700_000_000_020u64,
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
                                            continue;
                                        }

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
                                            "timestamp": nautilus_core::time::get_atomic_clock_realtime().get_time_ns().as_millis(),
                                            "origSz": sz,
                                        });
                                        if let Some(ref c) = cloid {
                                            order_obj["cloid"] = json!(c);
                                        }
                                        updates.push(json!({
                                            "order": order_obj,
                                            "status": "open",
                                            "statusTimestamp": nautilus_core::time::get_atomic_clock_realtime().get_time_ns().as_millis()
                                        }));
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
                                "cancel" | "cancelByCloid" => {
                                    let mut orders = state.open_orders.lock().unwrap();
                                    let mut statuses = Vec::new();
                                    let mut updates = Vec::new();
                                    for cancel in action["cancels"].as_array().unwrap() {
                                        let index = orders.iter().position(|order| {
                                            cancel["o"].as_u64() == Some(order.oid)
                                                || order.cloid.as_deref().is_some_and(|cloid| {
                                                    cancel["cloid"].as_str() == Some(cloid)
                                                })
                                        });
                                        let Some(index) = index else {
                                            statuses.push(json!({ "error": "order not found" }));
                                            continue;
                                        };
                                        let canceled = orders.remove(index);
                                        statuses.push(json!("success"));

                                        let orig_sz_dec = Decimal::from_str_exact(&canceled.sz)
                                            .unwrap_or(Decimal::ZERO);
                                        let mut rem_sz_str = canceled.sz.clone();

                                        if let Some(partial_qty) =
                                            state.mid_cancel_partial_fill_qty.lock().unwrap().take()
                                        {
                                            let rem =
                                                (orig_sz_dec - partial_qty).max(Decimal::ZERO);
                                            rem_sz_str = rem.normalize().to_string();
                                            let tid =
                                                state.next_tid.fetch_add(1, Ordering::Relaxed);
                                            let start_pos = state
                                                .coin_szi(&canceled.coin)
                                                .normalize()
                                                .to_string();
                                            state.apply_fill(
                                                &canceled.coin,
                                                &canceled.side,
                                                partial_qty,
                                            );
                                            let mut fill_obj = json!({
                                                "coin": canceled.coin,
                                                "px": canceled.limit_px,
                                                "sz": partial_qty.normalize().to_string(),
                                                "side": canceled.side,
                                                "time": 1_700_000_000_050u64,
                                                "startPosition": start_pos,
                                                "dir": "Open Long",
                                                "closedPnl": "0.0",
                                                "hash": format!("0x{tid:016x}"),
                                                "oid": canceled.oid,
                                                "crossed": false,
                                                "fee": "0.0",
                                                "tid": tid,
                                                "feeToken": "USDC",
                                            });
                                            if let Some(ref c) = canceled.cloid {
                                                fill_obj["cloid"] = json!(c);
                                            }
                                            let fill_msg = json!({
                                                "channel": "userEvents",
                                                "data": { "fills": [fill_obj] }
                                            });
                                            if let Some(delay_ms) = state
                                                .cancel_before_fill_delay_ms
                                                .lock()
                                                .unwrap()
                                                .take()
                                            {
                                                delayed_pushes.push((delay_ms, fill_msg));
                                            } else {
                                                ws_pushes.push(fill_msg);
                                            }
                                        }

                                        let mut cancel_obj = json!({
                                            "coin": canceled.coin,
                                            "side": canceled.side,
                                            "limitPx": canceled.limit_px,
                                            "sz": rem_sz_str,
                                            "oid": canceled.oid,
                                            "timestamp": 1_700_000_000_060u64,
                                            "origSz": canceled.sz,
                                        });
                                        if let Some(ref c) = canceled.cloid {
                                            cancel_obj["cloid"] = json!(c);
                                        }
                                        updates.push(json!({
                                            "order": cancel_obj,
                                            "status": "canceled",
                                            "statusTimestamp": 1_700_000_000_060u64
                                        }));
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
                                            "type": "cancel",
                                            "data": { "statuses": statuses }
                                        }
                                    })
                                }
                                _ => json!({ "status": "ok" }),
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
                            for (delay_ms, push) in delayed_pushes {
                                let tx = delayed_tx.clone();
                                tokio::spawn(async move {
                                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                                    let _ = tx.send(push);
                                });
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

#[test]
fn paper_e2e_chase_swarm_local_twap_query_cancel_and_halt() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let registry = VenueRegistry::with_defaults();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-PAPER-ALGO"),
            Venue::from("HYPERLIQUID"),
            Money::new(100_000.0, Currency::USDC()),
            true,
            None,
            None,
            None,
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5))
                .await
                .unwrap();
            let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            timeout(Duration::from_secs(3), async {
                while ctx.cache.borrow().quote(&btc_id).is_none() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .unwrap();

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);

            // 1. Irregular Swarm with fixed seed completes all 3 slices with exact sum 0.010.
            let swarm_cmd =
                parse_command("swarm buy 0.010 into 3 irregular seed 42 over 0 for BTC").unwrap();
            let swarm_res = ctx
                .execute_manual_command(&swarm_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(swarm)) = swarm_res.exchange else {
                panic!("expected SmartOrder for swarm");
            };
            let swarm_id = swarm.parent_id.clone();

            timeout(Duration::from_secs(5), async {
                loop {
                    let algos = mgr.query_parents(Some("BTC")).unwrap();
                    if algos
                        .iter()
                        .any(|a| a.parent_id == swarm_id && a.status == "completed")
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("swarm did not complete");

            let swarm_final = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|a| a.parent_id == swarm_id)
                .unwrap();
            assert_eq!(swarm_final.filled_qty, dec("0.010"));
            assert_eq!(swarm_final.remaining_qty, Decimal::ZERO);

            // Verify every child order carried the VELO-ALGO- prefix!
            {
                let cache = ctx.cache.borrow();
                let algo_orders: Vec<_> = cache
                    .orders(None, Some(&btc_id), None, None, None)
                    .into_iter()
                    .filter(|o| o.client_order_id().as_str().starts_with("VELO-ALGO-"))
                    .collect();
                assert_eq!(algo_orders.len(), 3, "expected 3 VELO-ALGO- child orders");
            }

            // 2. Local TWAP executes 2 slices cleanly.
            let twap_cmd = parse_command("twap buy 0.006 into 2 over 0.2 for BTC").unwrap();
            let twap_res = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(twap)) = twap_res.exchange else {
                panic!("expected SmartOrder for local twap");
            };
            let twap_id = twap.parent_id.clone();
            timeout(Duration::from_secs(5), async {
                loop {
                    let algos = mgr.query_parents(Some("BTC")).unwrap();
                    if algos
                        .iter()
                        .any(|a| a.parent_id == twap_id && a.status == "completed")
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("local twap did not complete");

            // 3. Chase clamped below bid stays active -> `query algos` -> `halt` pauses opening ->
            //    `reduce_only` swarm still works -> `cancel algo <id>` cancels cleanly!
            let chase_cmd = parse_command("chase buy 0.010 to 40000 for BTC").unwrap();
            let chase_res = ctx
                .execute_manual_command(&chase_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(chase)) = chase_res.exchange else {
                panic!("expected SmartOrder for chase");
            };
            assert_eq!(chase.status, "active");
            let chase_id = chase.parent_id.clone();

            // Wait for chase child order to rest open in Cache before testing `halt`.
            timeout(Duration::from_secs(3), async {
                loop {
                    let has_open = ctx
                        .cache
                        .borrow()
                        .orders_open(None, Some(&btc_id), None, None, None)
                        .into_iter()
                        .any(|o| o.client_order_id().as_str().starts_with("VELO-ALGO-"));
                    if has_open {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("chase child order did not open in Cache");

            let q_cmd = parse_command("query algos for BTC").unwrap();
            let q_res = ctx
                .execute_manual_command(&q_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrders(all_algos)) = q_res.exchange else {
                panic!("expected SmartOrders");
            };
            assert!(all_algos.iter().any(|a| a.parent_id == chase_id));

            // Halt pauses opening chase; reduce-only sell swarm still succeeds!
            let halt_cmd = parse_command("halt").unwrap();
            ctx.execute_manual_command(&halt_cmd, None).await.unwrap();
            let paused_chase = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|a| a.parent_id == chase_id)
                .unwrap();
            assert_eq!(paused_chase.status, "paused");

            let reduce_swarm =
                parse_command("swarm sell 0.004 into 2 over 0 reduce for BTC").unwrap();
            let red_res = ctx
                .execute_manual_command(&reduce_swarm, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(red_summary)) = red_res.exchange else {
                panic!("expected SmartOrder for reduce-only swarm");
            };
            timeout(Duration::from_secs(5), async {
                loop {
                    let algos = mgr.query_parents(Some("BTC")).unwrap();
                    if algos
                        .iter()
                        .any(|a| a.parent_id == red_summary.parent_id && a.status == "completed")
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("reduce-only swarm should complete even while halted");

            // Cancel the paused chase cleanly.
            let cancel_cmd = parse_command(&format!("cancel algo {chase_id}")).unwrap();
            let cancel_res = ctx.execute_manual_command(&cancel_cmd, None).await.unwrap();
            let Some(ExchangeResult::SmartOrder(canceled)) = cancel_res.exchange else {
                panic!("expected SmartOrder cancel receipt");
            };
            assert_eq!(canceled.status, "canceled");

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn replay_e2e_chase_swarm_and_local_twap_run_on_deterministic_replay_clock() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let dir = TempDir::new().unwrap();
        let parquet = dir.path().join("replay_algos.parquet");
        // 8 frames spanning 0..7000ms of simulation time with shifting quotes!
        write_replay_l2_parquet(
            &parquet,
            &[
                (1_000, "50000.0", "50002.0"),
                (2_000, "50005.0", "50007.0"),
                (3_000, "50010.0", "50012.0"),
                (4_000, "50020.0", "50022.0"),
                (5_000, "50030.0", "50032.0"),
                (6_000, "50040.0", "50042.0"),
                (7_000, "50050.0", "50052.0"),
                (8_000, "50060.0", "50062.0"),
            ],
        );

        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let decoder = velo_replay::default_decoder_for_venue(venue).unwrap();
        let handle = velod::engine_adapters::spawn_backtest_host(
            &registry,
            decoder,
            BacktestRunConfig {
                job_id: 1,
                trader_id: TraderId::from("TRADER-REPLAY-ALGO"),
                venue,
                parquet_path: parquet,
                from_ms: 1_000,
                to_ms: 9_000,
                initial_balance: Money::from("100000 USDC"),
                latency_ms: 0,
                mode: BacktestRunMode::Replay {
                    // Slow speed initially so we can pause after frame 1 and submit algos cleanly.
                    speed: dec("10"),
                },
                risk_gate: RiskAdmissionGate::in_memory(Some(Decimal::from(1_000)), None),
                strategies: vec![],
            },
        )
        .unwrap();

        // Wait for at least 1 frame so quote is populated, then pause to submit commands cleanly!
        timeout(Duration::from_secs(5), async {
            while handle.backtest_status().frames < 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        handle.pause().await.unwrap();

        // Replay Chase upfront `max_order_notional` parity: oversized Chase ($2,500 > $1,000) MUST
        // reject upfront with `risk_order_limit` rather than inserting a failed parent.
        let oversized_chase_err = handle
            .execute_manual_command(
                parse_command("chase buy 0.050 to 50015 for BTC").unwrap(),
                Some("BTC".into()),
            )
            .await
            .expect_err("oversized Replay Chase must reject upfront with risk_order_limit");
        assert_eq!(oversized_chase_err.code, "risk_order_limit");
        assert!(
            handle.snapshot().smart_orders.is_empty(),
            "rejected oversized Replay Chase must not leave a failed parent behind"
        );

        // Submit irregular Swarm (3 slices over 2s of sim time), LocalTwap (3 slices over 3s of sim time),
        // and Chase (buy 0.010 to 50015 -> will clamp at 50015 when bid rises past 50020!).
        let swarm_res = handle
            .execute_manual_command(
                parse_command("swarm buy 0.010 into 3 irregular seed 7 over 2 for BTC").unwrap(),
                Some("BTC".into()),
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(swarm)) = swarm_res.exchange else {
            panic!("expected SmartOrder for replay swarm");
        };

        let twap_res = handle
            .execute_manual_command(
                parse_command("twap buy 0.009 into 3 over 3 for BTC").unwrap(),
                Some("BTC".into()),
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(twap)) = twap_res.exchange else {
            panic!("expected SmartOrder for replay twap");
        };

        let chase_res = handle
            .execute_manual_command(
                parse_command("chase buy 0.010 to 50015 for BTC").unwrap(),
                Some("BTC".into()),
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(chase)) = chase_res.exchange else {
            panic!("expected SmartOrder for replay chase");
        };

        // Cancel chase deterministically before resuming, or verify snapshot sees all 3 algos!
        let snap_paused = handle.snapshot();
        assert_eq!(snap_paused.smart_orders.len(), 3);

        let cancel_chase = handle
            .execute_manual_command(
                parse_command(&format!("cancel algo {}", chase.parent_id)).unwrap(),
                None,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::SmartOrder(chase_canceled)) = cancel_chase.exchange else {
            panic!("expected SmartOrder cancel in replay");
        };
        assert_eq!(chase_canceled.status, "canceled");

        // Resume replay and wait for deterministic completion across remaining frames.
        handle.resume().await.unwrap();
        timeout(Duration::from_secs(5), async {
            while handle.backtest_status().state != ReplayState::Completed {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("replay did not complete");

        let final_snap = handle.snapshot();
        let swarm_final = final_snap
            .smart_orders
            .iter()
            .find(|s| s.parent_id == swarm.parent_id)
            .unwrap();
        let twap_final = final_snap
            .smart_orders
            .iter()
            .find(|s| s.parent_id == twap.parent_id)
            .unwrap();
        assert_eq!(swarm_final.status, "completed");
        assert_eq!(swarm_final.filled_qty, dec("0.010"));
        assert_eq!(twap_final.status, "completed");
        assert_eq!(twap_final.filled_qty, dec("0.009"));
    });
}

#[test]
fn mock_live_chase_cancel_confirm_partial_fill_during_cancel_and_strict_price_bound() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("mock-live-chase.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");

        let host = LiveNodeHost::build(
            &registry,
            LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-MOCK-CHASE"),
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    base_url_http: Some(format!("http://{http_addr}")),
                    base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                    ..VenueLiveOptions::default()
                },
                credentials: Some(test_credentials()),
                intent_db_path: Some(db_path.clone()),
                preopened_intent_db: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                defer_risk_limit_commit: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            },
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("recovery_gate did not open after startup reconciliation");

            let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let initial_quote = QuoteTick::new(
                btc_id,
                Price::from("50000.0"),
                Price::from("50002.0"),
                Quantity::from("5.0000"),
                Quantity::from("5.0000"),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                UnixNanos::from(1_700_000_000_000_000_000u64),
            );
            ctx.cache.borrow_mut().add_quote(initial_quote).unwrap();

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);

            // 1. Submit Chase BUY 0.010 with strict worst-price bound 50050 (initial bid = 50000).
            let chase_cmd = parse_command("chase buy 0.010 to 50050 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&chase_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let parent_id = summary.parent_id.clone();

            // Wait for Child 0 to be resting on the mock venue at 50000 for 0.010.
            timeout(Duration::from_secs(5), async {
                while state.open_orders.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("Child 0 did not rest on mock venue");
            {
                let open = state.open_orders.lock().unwrap();
                assert_eq!(open.len(), 1);
                assert_eq!(dec(&open[0].limit_px), dec("50000"));
                assert_eq!(dec(&open[0].sz), dec("0.010"));
            }

            // 2. Arm mid-cancel partial fill of 0.004, then publish quote jumping bid to 50080
            //    (STRICTLY ABOVE price_bound = 50050!).
            *state.mid_cancel_partial_fill_qty.lock().unwrap() = Some(dec("0.004"));
            *state.current_bid_ask.lock().unwrap() = ("50080.0".into(), "50082.0".into());

            let now_ns = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
            let next_quote = QuoteTick::new(
                btc_id,
                Price::from("50080.0"),
                Price::from("50082.0"),
                Quantity::from("5.0000"),
                Quantity::from("5.0000"),
                now_ns,
                now_ns,
            );
            ctx.cache.borrow_mut().add_quote(next_quote).unwrap();
            msgbus::publish_quote(get_quotes_topic(btc_id), &next_quote);

            // Wait for cancel-confirm + fill-reconcile + replacement Child 1 at clamped 50050 for 0.006!
            timeout(Duration::from_secs(5), async {
                loop {
                    let ready = {
                        let open = state.open_orders.lock().unwrap();
                        open.len() == 1 && dec(&open[0].limit_px) == dec("50050")
                    };
                    if ready {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("replacement Child 1 did not rest at clamped 50050");

            {
                let open = state.open_orders.lock().unwrap();
                assert_eq!(open.len(), 1, "must never have 2 concurrent child orders");
                assert_eq!(
                    dec(&open[0].limit_px),
                    dec("50050"),
                    "replacement price must be strictly clamped at price_bound 50050, not 50080"
                );
                assert_eq!(
                    dec(&open[0].sz),
                    dec("0.006"),
                    "replacement qty must equal exact remaining_qty (0.010 - 0.004)"
                );
            }

            let updated = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|a| a.parent_id == parent_id)
                .unwrap();
            assert_eq!(updated.filled_qty, dec("0.004"));
            assert_eq!(updated.remaining_qty, dec("0.006"));
            assert_eq!(updated.status, "active");

            // Verify cancel action preceded replacement order action on the wire!
            let actions = state.received_actions.lock().unwrap().clone();
            let action_types: Vec<&str> = actions
                .iter()
                .filter_map(|a| a.get("type").and_then(Value::as_str))
                .collect();
            let first_order_idx = action_types.iter().position(|&t| t == "order").unwrap();
            let cancel_idx = action_types
                .iter()
                .position(|&t| t == "cancel" || t == "cancelByCloid")
                .unwrap();
            let second_order_idx = action_types.iter().rposition(|&t| t == "order").unwrap();
            assert!(
                first_order_idx < cancel_idx && cancel_idx < second_order_idx,
                "expected order -> cancel -> replacement order sequence, got {action_types:?}"
            );

            // Clean cancel before shutdown.
            let _ = mgr.cancel_parent(&parent_id).await.unwrap();
            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    });
}

#[test]
fn live_local_twap_crash_restart_has_zero_burst_catchup_and_expires_past_deadline() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("twap-restart.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // Phase 1: Start live host at t = 100_000ms, submit 4-slice LocalTwap over 40s (deadline = 140_000ms).
        // Slice 0 (0.003) fills immediately; slices 1..3 are scheduled at 110k, 120k, 130k.
        let parent_id = {
            let host = LiveNodeHost::build_offline_live_for_test(
                &registry,
                TraderId::from("TRADER-TWAP-1"),
                venue,
                account_id,
                true,
                Some(&db_path),
                None,
                None,
                None,
                false,
                false,
                None,
                None,
            )
            .unwrap();
            let pid_slot = Rc::new(std::cell::RefCell::new(String::new()));
            let pid_clone = Rc::clone(&pid_slot);
            host.run_hosted(|ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5))
                    .await
                    .unwrap();
                timeout(Duration::from_secs(3), async {
                    while ctx.cache.borrow().quote(&btc_id).is_none() {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .unwrap();

                let mgr = Rc::new(SmartOrderManager::new());
                mgr.set_test_clock_ms(Some(100_000));
                mgr.attach_context(&ctx);

                let cmd = parse_command("twap buy 0.010 into 4 over 40 for BTC").unwrap();
                let res = ctx.execute_manual_command(&cmd, Some("BTC")).await.unwrap();
                let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                    panic!("expected SmartOrder");
                };
                *pid_clone.borrow_mut() = summary.parent_id.clone();

                // Wait for slice 0 (0.0025 at 0.00001 step) to fill and clear active_child_id.
                timeout(Duration::from_secs(3), async {
                    loop {
                        let p = mgr
                            .query_parents(Some("BTC"))
                            .unwrap()
                            .into_iter()
                            .find(|a| a.parent_id == summary.parent_id)
                            .unwrap();
                        if p.filled_qty == dec("0.0025") && p.active_child_id.is_none() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("slice 0 did not fill");

                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
            pid_slot.borrow().clone()
        };

        // Phase 2: Restart at t = 131_000ms (all 3 remaining slices were missed during downtime,
        // 9_000ms remain until deadline 140_000ms). MUST emit ONLY 1 slice at t=131_000 (ZERO burst!).
        {
            let host = LiveNodeHost::build_offline_live_for_test(
                &registry,
                TraderId::from("TRADER-TWAP-2"),
                venue,
                account_id,
                true,
                Some(&db_path),
                None,
                None,
                None,
                false,
                false,
                None,
                None,
            )
            .unwrap();
            let pid = parent_id.clone();
            host.run_hosted(|ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5))
                    .await
                    .unwrap();
                timeout(Duration::from_secs(3), async {
                    while ctx.cache.borrow().quote(&btc_id).is_none() {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .unwrap();

                let mgr = Rc::new(SmartOrderManager::new());
                mgr.set_test_clock_ms(Some(131_000));
                mgr.attach_context(&ctx);
                mgr.recover_from_db().await.unwrap();

                // Wait for the single rescheduled slice at t=131_000 to fill (0.0025 -> cum 0.0050).
                timeout(Duration::from_secs(3), async {
                    loop {
                        let p = mgr
                            .query_parents(Some("BTC"))
                            .unwrap()
                            .into_iter()
                            .find(|a| a.parent_id == pid)
                            .unwrap();
                        if p.filled_qty == dec("0.0050") && p.active_child_id.is_none() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("first restarted slice did not fill");

                // Hold clock at t=131_000 for 150ms -> ZERO additional burst slices may fire!
                tokio::time::sleep(Duration::from_millis(150)).await;
                let after_hold = mgr
                    .query_parents(Some("BTC"))
                    .unwrap()
                    .into_iter()
                    .find(|a| a.parent_id == pid)
                    .unwrap();
                assert_eq!(
                    after_hold.filled_qty,
                    dec("0.0050"),
                    "LocalTwap restart must NOT burst-emit missed historical slices"
                );
                assert_eq!(after_hold.remaining_qty, dec("0.0050"));
                assert_eq!(after_hold.status, "active");

                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
        }

        // Phase 3: Restart PAST deadline at t = 150_000ms -> transitions cleanly to `expired`
        // with ZERO catch-up orders!
        {
            let host = LiveNodeHost::build_offline_live_for_test(
                &registry,
                TraderId::from("TRADER-TWAP-3"),
                venue,
                account_id,
                true,
                Some(&db_path),
                None,
                None,
                None,
                false,
                false,
                None,
                None,
            )
            .unwrap();
            let pid = parent_id.clone();
            host.run_hosted(|ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5))
                    .await
                    .unwrap();
                timeout(Duration::from_secs(3), async {
                    while ctx.cache.borrow().quote(&btc_id).is_none() {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .unwrap();

                let mgr = Rc::new(SmartOrderManager::new());
                mgr.set_test_clock_ms(Some(150_000));
                mgr.attach_context(&ctx);
                mgr.recover_from_db().await.unwrap();

                let expired = mgr
                    .query_parents(Some("BTC"))
                    .unwrap()
                    .into_iter()
                    .find(|a| a.parent_id == pid)
                    .unwrap();
                assert_eq!(expired.status, "expired");
                assert_eq!(expired.filled_qty, dec("0.0050"));
                assert!(
                    ctx.cache
                        .borrow()
                        .orders(None, Some(&btc_id), None, None, None)
                        .is_empty(),
                    "past-deadline restart must emit ZERO catch-up orders"
                );

                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
        }
    });
}

#[test]
fn live_owner_epoch_bump_on_restore_halts_recovered_smart_orders_fail_closed() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("epoch-restore.sqlite3");
        let backup_path = dir.path().join("backup.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // 1. Seed an active LocalTwap at owner_epoch = 1 and take an online backup.
        let parent_id = {
            let db = VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id)
                .unwrap();
            assert_eq!(db.owner_epoch(), 1);
            let parent = smart_orders::SmartOrderParent::new_local_twap(
                smart_orders::SmartOrderParams {
                    parent_id: "ALGO-EPOCH-1".into(),
                    account_id: account_id.to_string(),
                    instrument_id: btc_id.to_string(),
                    side: nautilus_model::enums::OrderSide::Buy,
                    reduce_only: false,
                    total_qty: dec("0.010"),
                    size_increment: dec("0.001"),
                    price_increment: dec("1"),
                    deadline_ms: Some(9_999_999_999_999),
                    price_bound: None,
                    owner_epoch: 1,
                    run_epoch: 1,
                    seed: 11,
                    now_ms: 1_700_000_000_000,
                },
                4,
                60_000,
            )
            .unwrap();
            let row = velo_storage::parent_to_persisted(&parent).unwrap();
            db.upsert_smart_order_parent(&row).unwrap();
            db.backup_to(&backup_path).unwrap();
            parent.parent_id
        };

        // 2. Restore backup -> increments owner_epoch from 1 -> 2!
        let restore_receipt =
            VeloIntentDatabase::restore_from_backup(&backup_path, &db_path).unwrap();
        assert_eq!(restore_receipt.new_owner_epoch, 2);

        // 3. Boot new live host on restored DB + recover_from_db() -> MUST halt fail-closed with 0 orders!
        let host = LiveNodeHost::build_offline_live_for_test(
            &registry,
            TraderId::from("TRADER-EPOCH-2"),
            venue,
            account_id,
            true,
            Some(&db_path),
            None,
            None,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(ctx.owner_epoch(), 2);

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            mgr.recover_from_db().await.unwrap();

            let halted = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|a| a.parent_id == parent_id)
                .unwrap();
            assert_eq!(halted.status, "halted");
            assert!(
                halted
                    .last_error
                    .as_deref()
                    .unwrap_or("")
                    .contains("owner_epoch"),
                "expected owner_epoch halt reason, got {:?}",
                halted.last_error
            );
            assert!(
                ctx.cache
                    .borrow()
                    .orders(None, Some(&btc_id), None, None, None)
                    .is_empty(),
                "restored owner_epoch bump must emit ZERO child orders"
            );

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn live_nuke_all_freezes_smart_order_manager_via_emergency_stop_participant() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("nuke-smart-order.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let host = LiveNodeHost::build_offline_live_for_test(
            &registry,
            TraderId::from("TRADER-NUKE-ALGO"),
            venue,
            account_id,
            true,
            Some(&db_path),
            None,
            None,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5))
                .await
                .unwrap();
            timeout(Duration::from_secs(3), async {
                while ctx.cache.borrow().quote(&btc_id).is_none() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .unwrap();

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);

            // Start passive Chase resting at 40000 with active VELO-ALGO-... child order.
            let chase_cmd = parse_command("chase buy 0.010 to 40000 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&chase_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let parent_id = summary.parent_id.clone();
            assert!(mgr.has_active_parents());

            // Wait for VELO-ALGO-... child order to appear open in Cache.
            timeout(Duration::from_secs(3), async {
                loop {
                    let has_open = ctx
                        .cache
                        .borrow()
                        .orders_open(None, Some(&btc_id), None, None, None)
                        .into_iter()
                        .any(|o| o.client_order_id().as_str().starts_with("VELO-ALGO-"));
                    if has_open {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("VELO-ALGO- child did not appear open in Cache");

            // Execute `nuke --all` -> must freeze SmartOrderManager via EmergencyStopParticipant,
            // persist Halted state, cancel VELO-ALGO- child order (recognized as Velo-owned!),
            // and finish in CompletedLatched!
            let nuke_cmd = parse_command("nuke --all").unwrap();
            let nuke_res = ctx.execute_manual_command(&nuke_cmd, None).await.unwrap();
            let Some(ExchangeResult::Nuke(report)) = nuke_res.exchange else {
                panic!("expected NukeReport");
            };
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert!(report.latched);
            assert!(report.external_orders_untouched.is_empty());

            let participant = report
                .frozen_participants
                .iter()
                .find(|p| p.participant == "smart_order_manager")
                .expect("expected smart_order_manager in NukeReport::frozen_participants");
            assert_eq!(participant.frozen_count, 1);
            assert_eq!(participant.frozen_ids, vec![parent_id.clone()]);
            assert_eq!(participant.canceled_pending_count, 1);
            assert!(!mgr.has_active_parents());

            // Verify durable `halted` state in SQLite `smart_order_parents`.
            let db = ctx.intent_db.as_ref().unwrap();
            let persisted = db.load_smart_order_parents(10).unwrap();
            let row = persisted.iter().find(|r| r.parent_id == parent_id).unwrap();
            assert_eq!(row.status, "halted");

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn live_recovery_reconciles_open_chase_partial_fill_at_tight_exposure_and_halts_on_missing_price() {
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        enums::{LiquiditySide, OrderSide, OrderType, TimeInForce},
        events::{OrderAccepted, OrderEventAny, OrderFilled},
        identifiers::{PositionId, StrategyId, TradeId, VenueOrderId},
        orders::{LimitOrder, OrderAny},
        position::Position,
    };

    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("recovery-tight-exposure.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let sol_id = InstrumentId::from("SOL-USD-PERP.HYPERLIQUID");

        let chase_cid_str = smart_orders::child_client_order_id("ALGO-RECOVER-CHASE", 0, 0);
        {
            let db = VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id).unwrap();

            // 1. Active Chase parent (total_qty = 0.020 at $50,000 = $1,000 == exact max_market_exposure!)
            //    whose child is already open on the venue and received an offline 0.005 partial fill.
            let mut chase = smart_orders::SmartOrderParent::new_chase(
                smart_orders::SmartOrderParams {
                    parent_id: "ALGO-RECOVER-CHASE".into(),
                    account_id: account_id.to_string(),
                    instrument_id: btc_id.to_string(),
                    side: OrderSide::Buy,
                    reduce_only: false,
                    total_qty: dec("0.020"),
                    size_increment: dec("0.001"),
                    price_increment: dec("1"),
                    deadline_ms: None,
                    price_bound: Some(dec("50000")),
                    owner_epoch: db.owner_epoch(),
                    run_epoch: 1,
                    seed: 1,
                    now_ms: 1_700_000_000_000,
                },
                1,
            )
            .unwrap();
            let actions = chase.on_tick(
                1_700_000_000_000,
                Some(smart_orders::MarketQuote {
                    bid: dec("50000"),
                    ask: dec("50001"),
                }),
            );
            assert_eq!(actions.len(), 1);
            assert_eq!(chase.active_child_id.as_deref(), Some(chase_cid_str.as_str()));
            db.upsert_smart_order_parent(
                &velo_storage::parent_to_persisted(&chase).unwrap(),
            )
            .unwrap();

            // 2. Active LocalTwap with NO `price_bound` on an instrument with NO cached quote ->
            //    MUST halt fail-closed under `max_market_exposure` (never using a `$1` fallback!).
            let twap_no_px = smart_orders::SmartOrderParent::new_local_twap(
                smart_orders::SmartOrderParams {
                    parent_id: "ALGO-RECOVER-NOPX".into(),
                    account_id: account_id.to_string(),
                    instrument_id: sol_id.to_string(),
                    side: OrderSide::Buy,
                    reduce_only: false,
                    total_qty: dec("0.10"),
                    size_increment: dec("0.01"),
                    price_increment: dec("0.01"),
                    deadline_ms: Some(9_999_999_999_999),
                    price_bound: None,
                    owner_epoch: db.owner_epoch(),
                    run_epoch: 1,
                    seed: 2,
                    now_ms: 1_700_000_000_000,
                },
                2,
                60_000,
            )
            .unwrap();
            db.upsert_smart_order_parent(
                &velo_storage::parent_to_persisted(&twap_no_px).unwrap(),
            )
            .unwrap();
        }

        // Boot live host with exact tight `max_market_exposure = $1,000` and 1/60s submit rate limit.
        let host = LiveNodeHost::build_offline_live_for_test(
            &registry,
            TraderId::from("TRADER-RECOVER-TIGHT"),
            venue,
            account_id,
            true,
            Some(&db_path),
            None,
            None,
            Some(Decimal::from(1_000)),
            false,
            true, // defer watcher auto-recovery so we seed Cache before invoking recover_from_db
            Some("1/00:01:00"),
            None,
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5))
                .await
                .unwrap();
            // `build_offline_live_for_test` has no remote venue extension, so its startup
            // watcher sets `twap_reconcile_required = true` once; wait for the watcher pass
            // and clear the offline TWAP flag before testing local smart-order recovery.
            let _ = timeout(Duration::from_millis(250), async {
                while !ctx.risk_gate.needs_account_twap_reconcile() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            ctx.risk_gate.set_twap_reconcile_required(false);
            assert_eq!(
                ctx.risk_gate.settings().max_market_exposure,
                Some(Decimal::from(1_000))
            );

            // Seed BTC open child order (0.020 total, 0.005 offline filled, 0.015 leaves at $50,000)
            // + matching 0.005 position -> observed exposure = $250 + $750 = $1,000 (exact cap!).
            let btc_inst = ctx.cache.borrow().instrument(&btc_id).unwrap().clone();
            let cid = nautilus_model::identifiers::ClientOrderId::from(chase_cid_str.as_str());
            let mut order = OrderAny::Limit(LimitOrder::new(
                ctx.trader_id,
                StrategyId::from("VELO-MANUAL-001"),
                btc_id,
                cid,
                OrderSide::Buy,
                Quantity::from("0.02000"),
                Price::from("50000.0"),
                TimeInForce::Gtc,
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
                UnixNanos::from(10u64),
            ));
            order
                .apply(OrderEventAny::Accepted(OrderAccepted::new(
                    ctx.trader_id,
                    StrategyId::from("VELO-MANUAL-001"),
                    btc_id,
                    cid,
                    VenueOrderId::from("V-RECOVER-1"),
                    account_id,
                    UUID4::new(),
                    UnixNanos::from(11u64),
                    UnixNanos::from(11u64),
                    false,
                )))
                .unwrap();
            let partial_fill = OrderFilled::new(
                ctx.trader_id,
                StrategyId::from("VELO-MANUAL-001"),
                btc_id,
                cid,
                VenueOrderId::from("V-RECOVER-1"),
                account_id,
                TradeId::from("T-OFFLINE-1"),
                OrderSide::Buy,
                OrderType::Limit,
                Quantity::from("0.00500"),
                Price::from("50000.0"),
                Currency::USDC(),
                LiquiditySide::Maker,
                UUID4::new(),
                UnixNanos::from(12u64),
                UnixNanos::from(12u64),
                false,
                Some(PositionId::from("POS-OFFLINE-1")),
                Some(Money::new(0.0, Currency::USDC())),
                None,
            );
            order
                .apply(OrderEventAny::Filled(partial_fill.clone()))
                .unwrap();
            let pos = Position::new(&btc_inst, partial_fill);
            {
                let mut cache = ctx.cache.borrow_mut();
                cache.add_order(order, None, None, false).unwrap();
                cache
                    .add_position(&pos, nautilus_model::enums::OmsType::Netting)
                    .unwrap();
                cache
                    .add_quote(QuoteTick::new(
                        btc_id,
                        Price::from("50000.0"),
                        Price::from("50000.0"),
                        Quantity::from("5.00000"),
                        Quantity::from("5.00000"),
                        UnixNanos::from(15u64),
                        UnixNanos::from(15u64),
                    ))
                    .unwrap();
            }

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            mgr.recover_from_db().await.unwrap();

            // Verify Part A: Chase stayed ACTIVE (zero double-counting false halt!), reconciled the
            // offline 0.005 partial fill (remaining = 0.015), did NOT submit a second child, and
            // preserved the 1/60s submit rate-limit token!
            let all = mgr.query_parents(None).unwrap();
            let chase_rec = all
                .iter()
                .find(|a| a.parent_id == "ALGO-RECOVER-CHASE")
                .unwrap();
            assert_eq!(
                chase_rec.status, "active",
                "open Chase at exact max_market_exposure must NOT double-count or halt: {chase_rec:?}"
            );
            assert_eq!(chase_rec.filled_qty, dec("0.005"));
            assert_eq!(chase_rec.remaining_qty, dec("0.015"));
            assert_eq!(
                chase_rec.active_child_id.as_deref(),
                Some(chase_cid_str.as_str())
            );
            assert_eq!(
                ctx.cache
                    .borrow()
                    .orders(None, Some(&btc_id), None, None, None)
                    .len(),
                1,
                "must NOT double-submit a second child order during recovery"
            );
            ctx.risk_gate
                .check_submit_rate_limit(1)
                .expect("recovery of already-open child must NOT consume submit rate-limit tokens");

            // Verify Part B: LocalTwap without `price_bound` or quote under `max_market_exposure`
            // halted fail-closed with an explicit missing-price error (no `$1` fallback!).
            let nopx_rec = all
                .iter()
                .find(|a| a.parent_id == "ALGO-RECOVER-NOPX")
                .unwrap();
            assert_eq!(nopx_rec.status, "halted", "{nopx_rec:?}");
            assert!(
                nopx_rec
                    .last_error
                    .as_deref()
                    .unwrap_or("")
                    .contains("missing authoritative price"),
                "expected missing authoritative price error, got {:?}",
                nopx_rec.last_error
            );

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn mock_live_chase_cancel_before_late_fill_waits_and_submits_exact_remaining() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("mock-live-cancel-before-fill.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");

        let host = LiveNodeHost::build(
            &registry,
            LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-MOCK-CBF"),
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    base_url_http: Some(format!("http://{http_addr}")),
                    base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                    ..VenueLiveOptions::default()
                },
                credentials: Some(test_credentials()),
                intent_db_path: Some(db_path),
                preopened_intent_db: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                defer_risk_limit_commit: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            },
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("recovery_gate did not open");

            let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let initial_quote = QuoteTick::new(
                btc_id,
                Price::from("50000.0"),
                Price::from("50002.0"),
                Quantity::from("5.0000"),
                Quantity::from("5.0000"),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                UnixNanos::from(1_700_000_000_000_000_000u64),
            );
            ctx.cache.borrow_mut().add_quote(initial_quote).unwrap();

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);

            let chase_cmd = parse_command("chase buy 0.010 to 50050 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&chase_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let parent_id = summary.parent_id.clone();

            timeout(Duration::from_secs(5), async {
                while state.open_orders.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("Child 0 did not rest on mock venue");

            // Deliver `orderUpdates(canceled, leaves=0.006, orig=0.010)` 150ms BEFORE `userEvents(fills: 0.004)`!
            *state.mid_cancel_partial_fill_qty.lock().unwrap() = Some(dec("0.004"));
            *state.cancel_before_fill_delay_ms.lock().unwrap() = Some(150);
            *state.current_bid_ask.lock().unwrap() = ("50020.0".into(), "50022.0".into());

            let now_ns = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
            let moved_quote = QuoteTick::new(
                btc_id,
                Price::from("50020.0"),
                Price::from("50022.0"),
                Quantity::from("5.0000"),
                Quantity::from("5.0000"),
                now_ns,
                now_ns,
            );
            ctx.cache.borrow_mut().add_quote(moved_quote).unwrap();
            msgbus::publish_quote(get_quotes_topic(btc_id), &moved_quote);

            // Wait for the late fill (150ms) to arrive, release the parked cancel, and emit Child 1 at 50020.
            timeout(Duration::from_secs(5), async {
                loop {
                    let ready = {
                        let open = state.open_orders.lock().unwrap();
                        open.len() == 1 && dec(&open[0].limit_px) == dec("50020")
                    };
                    if ready {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("replacement Child 1 did not rest at 50020 after late fill");

            {
                let open = state.open_orders.lock().unwrap();
                assert_eq!(open.len(), 1);
                assert_eq!(
                    dec(&open[0].sz),
                    dec("0.006"),
                    "replacement qty must be exact remaining 0.006, never over-ordered 0.010"
                );
            }

            // Confirm across ALL recorded order submissions that exactly 2 orders were sent:
            // Child 0 (0.010 @ 50000) and Child 1 (0.006 @ 50020) — NEVER a 0.010 replacement!
            let submitted_sizes: Vec<Decimal> = state
                .received_actions
                .lock()
                .unwrap()
                .iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .flat_map(|a| a["orders"].as_array().cloned().unwrap_or_default())
                .map(|o| dec(o["s"].as_str().unwrap()))
                .collect();
            assert_eq!(
                submitted_sizes,
                vec![dec("0.010"), dec("0.006")],
                "expected exact [0.010, 0.006] order submissions, got {submitted_sizes:?}"
            );

            let _ = mgr.cancel_parent(&parent_id).await.unwrap();
            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    });
}

#[test]
fn mock_live_market_buy_smart_order_respects_admitted_budget_price_cap_after_quote_jump() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("mock-live-cap.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");

        let host = LiveNodeHost::build(
            &registry,
            LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-MOCK-CAP"),
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    base_url_http: Some(format!("http://{http_addr}")),
                    base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                    ..VenueLiveOptions::default()
                },
                credentials: Some(test_credentials()),
                intent_db_path: Some(db_path),
                preopened_intent_db: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                defer_risk_limit_commit: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            },
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("recovery_gate did not open");

            let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let btc_inst = ctx.cache.borrow().instrument(&btc_id).unwrap().clone();
            let initial_quote = QuoteTick::new(
                btc_id,
                Price::from("50000.0"),
                Price::from("50002.0"),
                Quantity::from("5.0000"),
                Quantity::from("5.0000"),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                UnixNanos::from(1_700_000_000_000_000_000u64),
            );
            ctx.cache.borrow_mut().add_quote(initial_quote).unwrap();

            let (_, cap_params, _) = velo_engine_core::smart_order_planner::build_child_order(
                ctx.trader_id,
                nautilus_model::identifiers::StrategyId::from("VELO-MANUAL-001"),
                &btc_inst,
                &smart_orders::SmartOrderAction::SubmitChild {
                    client_order_id: "VELO-ALGO-CAP-PROBE".into(),
                    side: nautilus_model::enums::OrderSide::Buy,
                    qty: dec("0.002"),
                    order_type: smart_orders::ChildOrderType::Market,
                    reduce_only: false,
                },
                Some(initial_quote),
                UnixNanos::from(1_700_000_000_000_000_000u64),
            )
            .unwrap();
            let expected_cap = dec(cap_params
                .as_ref()
                .unwrap()
                .get("velo_order_limit_price_cap")
                .unwrap()
                .as_object()
                .unwrap()
                .get("VELO-ALGO-CAP-PROBE")
                .unwrap()
                .as_str()
                .unwrap());

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.set_test_clock_ms(Some(100_000));
            mgr.attach_context(&ctx);

            // Submit 2-slice market-buy LocalTwap over 2s (slice 0 at 100_000, slice 1 at 101_000).
            let twap_cmd = parse_command("twap buy 0.004 into 2 over 2 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let parent_id = summary.parent_id.clone();

            // Wait for slice 0 to fill cleanly.
            timeout(Duration::from_secs(5), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|a| a.parent_id == parent_id)
                        .unwrap();
                    if p.filled_qty == dec("0.002") && p.active_child_id.is_none() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("slice 0 did not fill");

            // Jump the venue quote in Cache to 58000 / 58002 (WITHOUT publishing via msgbus) so
            // slice 1 is planned at the admitted 50002 quote while HyperliquidExecutionClient
            // reads the jumped 58002 quote from Cache and MUST clamp `limit_px` to `budget_px`!
            let jumped_quote = QuoteTick::new(
                btc_id,
                Price::from("58000.0"),
                Price::from("58002.0"),
                Quantity::from("5.0000"),
                Quantity::from("5.0000"),
                UnixNanos::from(1_700_000_001_000_000_000u64),
                UnixNanos::from(1_700_000_001_000_000_000u64),
            );
            ctx.cache.borrow_mut().add_quote(jumped_quote).unwrap();

            mgr.set_test_clock_ms(Some(101_000));
            timeout(Duration::from_secs(5), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|a| a.parent_id == parent_id)
                        .unwrap();
                    if p.status == "completed" {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("slice 1 did not complete");

            let order_prices: Vec<Decimal> = state
                .received_actions
                .lock()
                .unwrap()
                .iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .flat_map(|a| a["orders"].as_array().cloned().unwrap_or_default())
                .map(|o| dec(o["p"].as_str().unwrap()))
                .collect();
            assert_eq!(order_prices.len(), 2, "expected 2 outbound market orders");
            let slice1_px = order_prices[1];
            assert!(
                slice1_px <= expected_cap && slice1_px < dec("51000"),
                "outbound slice 1 limit_px ({slice1_px}) must respect admitted budget_px cap ({expected_cap}) despite Cache quote jump to 58002"
            );

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    });
}

#[test]
fn mock_live_standalone_chase_subscribes_upstream_quotes_and_repegs_from_ws_bbo() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("mock-live-bbo-sub.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");

        let host = LiveNodeHost::build(
            &registry,
            LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-MOCK-BBO"),
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    base_url_http: Some(format!("http://{http_addr}")),
                    base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                    ..VenueLiveOptions::default()
                },
                credentials: Some(test_credentials()),
                intent_db_path: Some(db_path),
                preopened_intent_db: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                defer_risk_limit_commit: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            },
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("recovery_gate did not open");

            // Notice: ZERO manual `cache.add_quote` or `msgbus::publish_quote`!
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);

            let chase_cmd = parse_command("chase buy 0.010 to 50050 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&chase_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let parent_id = summary.parent_id.clone();

            // 1. Assert upstream WS `bbo` subscription was requested by VeloManualDesk / DataEngine!
            timeout(Duration::from_secs(5), async {
                loop {
                    let has_bbo_sub =
                        state
                            .received_subscriptions
                            .lock()
                            .unwrap()
                            .iter()
                            .any(|s| {
                                s.get("type").and_then(Value::as_str) == Some("bbo")
                                    && s.get("coin").and_then(Value::as_str) == Some("BTC")
                            });
                    let has_open = !state.open_orders.lock().unwrap().is_empty();
                    if has_bbo_sub && has_open {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("standalone Live Chase did not subscribe upstream WS bbo quotes");

            // Give the WS subscription ack a brief moment to settle, then push WS BBO update!
            tokio::time::sleep(Duration::from_millis(50)).await;
            state.push_bbo("BTC", "50020.0", "50022.0", 1_700_000_002_000);

            timeout(Duration::from_secs(5), async {
                loop {
                    let repegged = {
                        let open = state.open_orders.lock().unwrap();
                        open.len() == 1 && dec(&open[0].limit_px) == dec("50020")
                    };
                    if repegged {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("standalone Live Chase did not re-peg from upstream WS BBO update");

            // 2. Verify recovery also re-subscribes upstream quotes on a fresh SmartOrderManager!
            mgr.detach_context();
            state.received_subscriptions.lock().unwrap().clear();

            let mgr2 = Rc::new(SmartOrderManager::new());
            mgr2.attach_context(&ctx);
            mgr2.recover_from_db().await.unwrap();

            timeout(Duration::from_secs(5), async {
                loop {
                    let has_bbo_sub =
                        state
                            .received_subscriptions
                            .lock()
                            .unwrap()
                            .iter()
                            .any(|s| {
                                s.get("type").and_then(Value::as_str) == Some("bbo")
                                    && s.get("coin").and_then(Value::as_str) == Some("BTC")
                            });
                    if has_bbo_sub {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("recovered Live Chase did not re-subscribe upstream WS bbo quotes");

            tokio::time::sleep(Duration::from_millis(50)).await;
            state.push_bbo("BTC", "50030.0", "50032.0", 1_700_000_003_000);

            timeout(Duration::from_secs(5), async {
                loop {
                    let repegged = {
                        let open = state.open_orders.lock().unwrap();
                        open.len() == 1 && dec(&open[0].limit_px) == dec("50030")
                    };
                    if repegged {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("recovered Live Chase did not re-peg from upstream WS BBO update");

            let _ = mgr2.cancel_parent(&parent_id).await.unwrap();
            mgr2.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    });
}

#[test]
fn live_recovery_reconciles_closed_twap_slice_0_and_submits_rescheduled_slice_1() {
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        enums::{LiquiditySide, OrderSide, OrderType, TimeInForce},
        events::{OrderAccepted, OrderEventAny, OrderFilled},
        identifiers::{ClientOrderId, PositionId, StrategyId, TradeId, VenueOrderId},
        orders::{MarketOrder, OrderAny},
    };

    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("recovery-closed-slice0.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // Seed 3-slice LocalTwap (0.009 total over 30s -> slices at 100k, 110k, 120k; deadline 130k)
        // with slice 0 (0.003) still recorded as active in SQLite.
        let slice0_cid_str = {
            let db = VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id)
                .unwrap();
            let mut twap = smart_orders::SmartOrderParent::new_local_twap(
                smart_orders::SmartOrderParams {
                    parent_id: "ALGO-REC-SLICE0".into(),
                    account_id: account_id.to_string(),
                    instrument_id: btc_id.to_string(),
                    side: OrderSide::Buy,
                    reduce_only: false,
                    total_qty: dec("0.009"),
                    size_increment: dec("0.001"),
                    price_increment: dec("1"),
                    deadline_ms: Some(130_000),
                    price_bound: None,
                    owner_epoch: db.owner_epoch(),
                    run_epoch: 1,
                    seed: 5,
                    now_ms: 100_000,
                },
                3,
                30_000,
            )
            .unwrap();
            let a0 = twap.on_tick(100_000, None);
            assert_eq!(a0.len(), 1);
            let cid0 = twap.active_child_id.clone().unwrap();
            db.upsert_smart_order_parent(&velo_storage::parent_to_persisted(&twap).unwrap())
                .unwrap();
            cid0
        };

        let host = LiveNodeHost::build_offline_live_for_test(
            &registry,
            TraderId::from("TRADER-REC-S0"),
            venue,
            account_id,
            true,
            Some(&db_path),
            None,
            None,
            None,
            false,
            true,
            None,
            None,
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5))
                .await
                .unwrap();
            timeout(Duration::from_secs(3), async {
                while ctx.cache.borrow().quote(&btc_id).is_none() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .unwrap();

            // Seed Cache with slice 0 ALREADY CLOSED & FILLED (0.003).
            let cid0 = ClientOrderId::from(slice0_cid_str.as_str());
            let mut order0 = OrderAny::Market(MarketOrder::new(
                ctx.trader_id,
                StrategyId::from("VELO-MANUAL-001"),
                btc_id,
                cid0,
                OrderSide::Buy,
                Quantity::from("0.00300"),
                TimeInForce::Ioc,
                UUID4::new(),
                UnixNanos::from(10u64),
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
            ));
            order0
                .apply(OrderEventAny::Accepted(OrderAccepted::new(
                    ctx.trader_id,
                    StrategyId::from("VELO-MANUAL-001"),
                    btc_id,
                    cid0,
                    VenueOrderId::from("V-SLICE0"),
                    account_id,
                    UUID4::new(),
                    UnixNanos::from(11u64),
                    UnixNanos::from(11u64),
                    false,
                )))
                .unwrap();
            order0
                .apply(OrderEventAny::Filled(OrderFilled::new(
                    ctx.trader_id,
                    StrategyId::from("VELO-MANUAL-001"),
                    btc_id,
                    cid0,
                    VenueOrderId::from("V-SLICE0"),
                    account_id,
                    TradeId::from("T-SLICE0"),
                    OrderSide::Buy,
                    OrderType::Market,
                    Quantity::from("0.00300"),
                    Price::from("50000.0"),
                    Currency::USDC(),
                    LiquiditySide::Taker,
                    UUID4::new(),
                    UnixNanos::from(12u64),
                    UnixNanos::from(12u64),
                    false,
                    Some(PositionId::from("POS-S0")),
                    Some(Money::new(0.0, Currency::USDC())),
                    None,
                )))
                .unwrap();
            ctx.cache
                .borrow_mut()
                .add_order(order0, None, None, false)
                .unwrap();

            // Restart at t=115_000 (AFTER slice 1 was due at 110_000, BEFORE deadline 130_000)!
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.set_test_clock_ms(Some(115_000));
            mgr.attach_context(&ctx);
            mgr.recover_from_db().await.unwrap();

            // Slice 1 MUST NOT be stranded unsent — it must actually submit into Cache and fill!
            timeout(Duration::from_secs(5), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|a| a.parent_id == "ALGO-REC-SLICE0")
                        .unwrap();
                    if p.filled_qty == dec("0.006") && p.active_child_id.is_none() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("rescheduled slice 1 was stranded unsent instead of submitting into Cache");

            let cache_orders = ctx
                .cache
                .borrow()
                .orders(None, Some(&btc_id), None, None, None)
                .len();
            assert_eq!(
                cache_orders, 2,
                "expected slice 0 + actually submitted slice 1 in Cache, got {cache_orders}"
            );

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn mock_live_recovery_redrives_persisted_canceling_and_clears_stale_active_cancel_flag() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("mock-live-redrive-cancel.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");

        let host = LiveNodeHost::build(
            &registry,
            LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-MOCK-REDRIVE"),
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    base_url_http: Some(format!("http://{http_addr}")),
                    base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                    ..VenueLiveOptions::default()
                },
                credentials: Some(test_credentials()),
                intent_db_path: Some(db_path),
                preopened_intent_db: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                defer_risk_limit_commit: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            },
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("recovery_gate did not open");

            let db = ctx.intent_db.as_ref().unwrap().clone();

            // --- Case 1: Crash with `Canceling` + `awaiting_cancel_confirm = true` & open child ---
            let mgr1 = Rc::new(SmartOrderManager::new());
            mgr1.attach_context(&ctx);

            let cmd1 = parse_command("chase buy 0.010 to 40000 for BTC").unwrap();
            let res1 = ctx
                .execute_manual_command(&cmd1, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(s1)) = res1.exchange else {
                panic!("expected SmartOrder");
            };
            let pid1 = s1.parent_id.clone();

            timeout(Duration::from_secs(5), async {
                while state.open_orders.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("Case 1 child did not rest on mock venue");

            // Simulate process crash after persisting `Canceling` + `awaiting_cancel_confirm = true`.
            mgr1.detach_context();
            {
                let rows = db.load_active_smart_order_parents().unwrap();
                let row = rows.into_iter().find(|r| r.parent_id == pid1).unwrap();
                let mut parent: smart_orders::SmartOrderParent =
                    velod::persisted_to_parent(&row).unwrap();
                parent.status = smart_orders::SmartOrderStatus::Canceling;
                parent.cancel_target_status = Some(smart_orders::SmartOrderStatus::Canceled);
                parent.awaiting_cancel_confirm = true;
                db.upsert_smart_order_parent(&velo_storage::parent_to_persisted(&parent).unwrap())
                    .unwrap();
            }

            let mgr2 = Rc::new(SmartOrderManager::new());
            mgr2.attach_context(&ctx);
            mgr2.recover_from_db().await.unwrap();

            // Recovery MUST actively re-drive `CancelChild` and transition cleanly to `canceled`!
            timeout(Duration::from_secs(5), async {
                loop {
                    let done = mgr2
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .any(|a| a.parent_id == pid1 && a.status == "canceled");
                    if done && state.open_orders.lock().unwrap().is_empty() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("recovery did not re-drive persisted Canceling to terminal Canceled");

            // --- Case 2: Crash with `Active` Chase + stale `awaiting_cancel_confirm = true` ---
            let cmd2 = parse_command("chase buy 0.010 to 50050 for BTC").unwrap();
            let res2 = ctx
                .execute_manual_command(&cmd2, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(s2)) = res2.exchange else {
                panic!("expected SmartOrder");
            };
            let pid2 = s2.parent_id.clone();

            timeout(Duration::from_secs(5), async {
                while state.open_orders.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("Case 2 child did not rest on mock venue");

            // Simulate process crash mid-repeg (`Active` + `awaiting_cancel_confirm = true`).
            mgr2.detach_context();
            {
                let rows = db.load_active_smart_order_parents().unwrap();
                let row = rows.into_iter().find(|r| r.parent_id == pid2).unwrap();
                let mut parent: smart_orders::SmartOrderParent =
                    velod::persisted_to_parent(&row).unwrap();
                assert_eq!(parent.status, smart_orders::SmartOrderStatus::Active);
                parent.awaiting_cancel_confirm = true;
                db.upsert_smart_order_parent(&velo_storage::parent_to_persisted(&parent).unwrap())
                    .unwrap();
            }

            let mgr3 = Rc::new(SmartOrderManager::new());
            mgr3.attach_context(&ctx);
            mgr3.recover_from_db().await.unwrap();

            // Push quote move over WS BBO -> cleared flag allows clean re-peg to 50015!
            tokio::time::sleep(Duration::from_millis(50)).await;
            state.push_bbo("BTC", "50015.0", "50017.0", 1_700_000_005_000);

            timeout(Duration::from_secs(5), async {
                loop {
                    let repegged = {
                        let open = state.open_orders.lock().unwrap();
                        open.len() == 1 && dec(&open[0].limit_px) == dec("50015")
                    };
                    if repegged {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("stale awaiting_cancel_confirm blocked re-peg after recovery");

            // And `cancel algo` works cleanly!
            let canceled = mgr3.cancel_parent(&pid2).await.unwrap();
            assert_eq!(canceled.status, "canceled");
            assert!(state.open_orders.lock().unwrap().is_empty());

            mgr3.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    });
}

#[test]
fn live_cancel_algo_fails_closed_when_sqlite_persistence_fails() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("cancel-persist-fail.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let host = LiveNodeHost::build_offline_live_for_test(
            &registry,
            TraderId::from("TRADER-CANCEL-PERSIST"),
            venue,
            account_id,
            true,
            Some(&db_path),
            None,
            None,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();

        let db_path_inner = db_path.clone();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5))
                .await
                .unwrap();
            timeout(Duration::from_secs(3), async {
                while ctx.cache.borrow().quote(&btc_id).is_none()
                    || ctx.risk_gate.needs_account_twap_reconcile()
                {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .unwrap();

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.set_test_clock_ms(Some(100_000));
            mgr.attach_context(&ctx);

            // Part A: Immediate cancel between LocalTwap slices (no active child).
            let twap_cmd = parse_command("twap buy 0.010 into 4 over 40 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let twap_id = summary.parent_id.clone();

            timeout(Duration::from_secs(3), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|a| a.parent_id == twap_id)
                        .unwrap();
                    if p.filled_qty == dec("0.0025") && p.active_child_id.is_none() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("slice 0 did not fill");

            let reserved_before = ctx
                .risk_gate
                .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id);
            assert!(reserved_before > Decimal::ZERO);

            // Inject SQLite write failure on `smart_order_parents` UPDATE!
            let raw_conn = rusqlite::Connection::open(&db_path_inner).unwrap();
            raw_conn
                .execute_batch(
                    "CREATE TRIGGER inject_cancel_persist_fail
                     BEFORE UPDATE ON smart_order_parents
                     BEGIN
                         SELECT RAISE(ABORT, 'injected_disk_full');
                     END;",
                )
                .unwrap();

            let cancel_cmd = parse_command(&format!("cancel algo {twap_id}")).unwrap();
            let err = ctx
                .execute_manual_command(&cancel_cmd, None)
                .await
                .expect_err("cancel algo MUST fail closed when SQLite persistence fails");
            assert_eq!(err.code, "algo_persist_failed");

            // In-memory state and risk reservation MUST remain intact (never falsely canceled!).
            let still_active = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|a| a.parent_id == twap_id)
                .unwrap();
            assert_eq!(still_active.status, "active");
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id),
                reserved_before,
                "failed cancel persist must NOT release parent risk reservation"
            );

            // Remove fault injection -> retry `cancel algo` succeeds cleanly and releases budget!
            raw_conn
                .execute_batch("DROP TRIGGER inject_cancel_persist_fail;")
                .unwrap();
            let ok_res = ctx.execute_manual_command(&cancel_cmd, None).await.unwrap();
            let Some(ExchangeResult::SmartOrder(canceled)) = ok_res.exchange else {
                panic!("expected SmartOrder cancel receipt");
            };
            assert_eq!(canceled.status, "canceled");
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id),
                Decimal::ZERO
            );

            // Part B: Active-child Chase where `Canceling` persists, child cancels, and terminal
            // `canceled` persistence fails -> `cancel algo` MUST return `algo_persist_failed`!
            let chase_cmd = parse_command("chase buy 0.004 to 40000 for BTC").unwrap();
            let chase_res = ctx
                .execute_manual_command(&chase_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(chase)) = chase_res.exchange else {
                panic!("expected SmartOrder for chase");
            };
            let chase_id = chase.parent_id.clone();

            timeout(Duration::from_secs(3), async {
                loop {
                    let has_open = ctx
                        .cache
                        .borrow()
                        .orders_open(None, Some(&btc_id), None, None, None)
                        .into_iter()
                        .any(|o| o.client_order_id().as_str().starts_with("VELO-ALGO-"));
                    if has_open {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("chase child did not rest open in Cache");

            raw_conn
                .execute_batch(
                    "CREATE TRIGGER inject_terminal_cancel_fail
                     BEFORE UPDATE ON smart_order_parents
                     WHEN NEW.status = 'canceled'
                     BEGIN
                         SELECT RAISE(ABORT, 'injected_terminal_cancel_fail');
                     END;",
                )
                .unwrap();

            let cancel_chase = parse_command(&format!("cancel algo {chase_id}")).unwrap();
            let term_err = ctx
                .execute_manual_command(&cancel_chase, None)
                .await
                .expect_err("terminal cancel persistence failure must surface algo_persist_failed");
            assert_eq!(term_err.code, "algo_persist_failed");

            // Drop fault injection -> retrying `cancel algo` persists cleanly and returns Ok(canceled).
            raw_conn
                .execute_batch("DROP TRIGGER inject_terminal_cancel_fail;")
                .unwrap();
            let retry_res = ctx
                .execute_manual_command(&cancel_chase, None)
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(chase_canceled)) = retry_res.exchange else {
                panic!("expected SmartOrder on retry");
            };
            assert_eq!(chase_canceled.status, "canceled");
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id),
                Decimal::ZERO
            );

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn live_cancel_algo_synchronous_closed_child_fails_closed_when_sqlite_persist_fails() {
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        events::{OrderCanceled, OrderEventAny},
        identifiers::StrategyId,
    };

    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("sync-closed-cancel-persist-fail.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let host = LiveNodeHost::build_offline_live_for_test(
            &registry,
            TraderId::from("TRADER-SYNC-CLOSED-CANCEL"),
            venue,
            account_id,
            true,
            Some(&db_path),
            None,
            None,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();

        let db_path_inner = db_path.clone();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5))
                .await
                .unwrap();
            timeout(Duration::from_secs(3), async {
                while ctx.cache.borrow().quote(&btc_id).is_none() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .unwrap();

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);

            let chase_cmd = parse_command("chase buy 0.004 to 40000 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&chase_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(chase)) = res.exchange else {
                panic!("expected SmartOrder for chase");
            };
            let chase_id = chase.parent_id.clone();

            let (child_cid, child_voi) = timeout(Duration::from_secs(3), async {
                loop {
                    let found = ctx
                        .cache
                        .borrow()
                        .orders_open(None, Some(&btc_id), None, None, None)
                        .into_iter()
                        .find(|o| o.client_order_id().as_str().starts_with("VELO-ALGO-"))
                        .map(|o| (o.client_order_id(), o.venue_order_id()));
                    if let Some(pair) = found {
                        break pair;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("chase child did not open in Cache");

            // Simulate the execution engine closing the child directly in Cache BEFORE the
            // SmartOrderManager consumes any queued bus event -> forces `execute_actions`
            // `CancelChild` into its synchronous `if order.is_closed()` branch!
            let canceled_ev = OrderEventAny::Canceled(OrderCanceled::new(
                ctx.trader_id,
                StrategyId::from("VELO-MANUAL-001"),
                btc_id,
                child_cid,
                UUID4::new(),
                UnixNanos::from(50u64),
                UnixNanos::from(50u64),
                false,
                child_voi,
                Some(account_id),
                None,
            ));
            ctx.cache.borrow_mut().update_order(&canceled_ev).unwrap();
            assert!(ctx.cache.borrow().order(&child_cid).unwrap().is_closed());

            // Allow `canceling` write, fail terminal `canceled` write in SQLite!
            let raw_conn = rusqlite::Connection::open(&db_path_inner).unwrap();
            raw_conn
                .execute_batch(
                    "CREATE TRIGGER inject_sync_closed_terminal_fail
                     BEFORE UPDATE ON smart_order_parents
                     WHEN NEW.status = 'canceled'
                     BEGIN
                         SELECT RAISE(ABORT, 'injected_sync_closed_terminal_fail');
                     END;",
                )
                .unwrap();

            let cancel_cmd = parse_command(&format!("cancel algo {chase_id}")).unwrap();
            let err = ctx
                .execute_manual_command(&cancel_cmd, None)
                .await
                .expect_err("sync already-closed CancelChild MUST fail closed on SQLite error");
            assert_eq!(err.code, "algo_persist_failed");

            // SQLite must STILL hold `canceling` (never falsely acknowledged as `canceled`), and
            // the parent reservation MUST still be held until SQLite persists `canceled`!
            let db = ctx.intent_db.as_ref().unwrap();
            let persisted = db
                .load_smart_order_parents(10)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == chase_id)
                .unwrap();
            assert_eq!(persisted.status, "canceling");
            assert!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id)
                    > Decimal::ZERO,
                "failed synchronous terminal persist must NOT release parent risk reservation"
            );
            assert!(mgr.has_active_parents());

            // Drop trigger -> explicit retry succeeds, persists `canceled`, and releases budget!
            raw_conn
                .execute_batch("DROP TRIGGER inject_sync_closed_terminal_fail;")
                .unwrap();
            let ok_res = ctx.execute_manual_command(&cancel_cmd, None).await.unwrap();
            let Some(ExchangeResult::SmartOrder(final_summary)) = ok_res.exchange else {
                panic!("expected SmartOrder cancel receipt on retry");
            };
            assert_eq!(final_summary.status, "canceled");
            let persisted_after = db
                .load_smart_order_parents(10)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == chase_id)
                .unwrap();
            assert_eq!(persisted_after.status, "canceled");
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id),
                Decimal::ZERO
            );
            assert!(!mgr.has_active_parents());

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn mock_live_recovery_cancels_open_child_of_persisted_halted_parent_and_clears_active_child() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("mock-live-halted-open-child.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");

        let host = LiveNodeHost::build(
            &registry,
            LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-MOCK-HALTED-REC"),
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    base_url_http: Some(format!("http://{http_addr}")),
                    base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                    ..VenueLiveOptions::default()
                },
                credentials: Some(test_credentials()),
                intent_db_path: Some(db_path),
                preopened_intent_db: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                defer_risk_limit_commit: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            },
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("recovery_gate did not open");

            let db = ctx.intent_db.as_ref().unwrap().clone();
            let mgr1 = Rc::new(SmartOrderManager::new());
            mgr1.attach_context(&ctx);

            // Submit passive Chase resting at 40000 on mock venue.
            let cmd = parse_command("chase buy 0.010 to 40000 for BTC").unwrap();
            let res = ctx.execute_manual_command(&cmd, Some("BTC")).await.unwrap();
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let parent_id = summary.parent_id.clone();

            timeout(Duration::from_secs(5), async {
                while state.open_orders.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("child did not rest on mock venue");

            // Simulate crash AFTER persisting `status = 'halted'` with `active_child_id = Some(...)`
            // BEFORE dispatching `CancelChild` to the venue!
            mgr1.detach_context();
            {
                let rows = db.load_active_smart_order_parents().unwrap();
                let row = rows.into_iter().find(|r| r.parent_id == parent_id).unwrap();
                let mut parent: smart_orders::SmartOrderParent =
                    velod::persisted_to_parent(&row).unwrap();
                assert!(parent.active_child_id.is_some());
                let _ = parent.halt(1_700_000_000_500, "Simulated pre-crash halt");
                db.upsert_smart_order_parent(&velo_storage::parent_to_persisted(&parent).unwrap())
                    .unwrap();
            }

            // Confirm `load_active_smart_order_parents` picks up the `halted` row with in-flight child!
            let loaded = db.load_active_smart_order_parents().unwrap();
            assert_eq!(loaded.len(), 1);
            assert_eq!(loaded[0].parent_id, parent_id);
            assert_eq!(loaded[0].status, "halted");

            // Boot fresh SmartOrderManager and run `recover_from_db()` -> MUST dispatch CancelChild,
            // close the open venue order, keep parent `halted`, and persist `active_child_id = None`!
            let mgr2 = Rc::new(SmartOrderManager::new());
            mgr2.attach_context(&ctx);
            mgr2.recover_from_db().await.unwrap();

            timeout(Duration::from_secs(5), async {
                loop {
                    let venue_empty = state.open_orders.lock().unwrap().is_empty();
                    let db_cleaned = db.load_active_smart_order_parents().unwrap().is_empty();
                    if venue_empty && db_cleaned {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect(
                "recovery did not cancel open child of persisted Halted parent and clear SQLite",
            );

            let final_row = db
                .load_smart_order_parents(10)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == parent_id)
                .unwrap();
            assert_eq!(final_row.status, "halted");
            let final_parent: smart_orders::SmartOrderParent =
                velod::persisted_to_parent(&final_row).unwrap();
            assert!(
                final_parent.active_child_id.is_none(),
                "SQLite persisted Halted parent must have active_child_id cleared after cancel"
            );

            // Verify a cancel action was actually transmitted on the wire.
            assert!(
                state.received_actions.lock().unwrap().iter().any(|a| {
                    matches!(
                        a.get("type").and_then(Value::as_str),
                        Some("cancel" | "cancelByCloid")
                    )
                }),
                "expected CancelChild wire action for Halted parent's open child"
            );

            mgr2.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    });
}

async fn assert_expiry_write_rejected(
    ctx: &LiveNodeContext,
    mgr: &SmartOrderManager,
    raw_conn: &rusqlite::Connection,
    parent_id: &str,
    injected_error: &str,
) {
    let committed_status = || {
        raw_conn
            .query_row(
                "SELECT status FROM smart_order_parents WHERE parent_id = ?1",
                [parent_id],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
    };
    assert_eq!(committed_status(), "active");
    let fence = ctx.intent_db.as_ref().unwrap().persistence_fence();
    let mut seq = fence.current_seq() + 1;
    mgr.set_test_clock_ms(Some(102_500));
    // This TWAP is the only parent due to expire. Wait for the writer's rejection
    // from the expiry-only trigger before performing either read.
    timeout(Duration::from_secs(3), async {
        loop {
            if let Err(error) = fence.wait_persisted(seq).await
                && error.contains(injected_error)
            {
                break;
            }
            seq += 1;
        }
    })
    .await
    .expect("SQLite did not reject the TWAP expiry update");
    assert_eq!(committed_status(), "active");
    let visible = mgr
        .query_parents(Some("BTC"))
        .unwrap()
        .into_iter()
        .find(|parent| parent.parent_id == parent_id)
        .expect("query must still include the TWAP");
    eprintln!(
        "rejected TWAP expiry: SQLite=active, query={}",
        visible.status
    );
    assert_eq!(visible.status, "active");
    assert_eq!(visible.filled_qty, dec("0.005"));
    assert!(mgr.has_active_parents());
}

#[test]
fn live_background_tick_retries_terminal_persist_and_releases_budget_without_cancel_algo() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("mock-live-bg-retry-persist.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // Tight $600 max_market_exposure so a pinned $250 terminal reservation blocks a $200
        // opening order alongside the $250 filled position ($250 + $250 + $200 = $700 > $600)!
        let host = LiveNodeHost::build(
            &registry,
            LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-MOCK-BG-RETRY"),
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    base_url_http: Some(format!("http://{http_addr}")),
                    base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                    ..VenueLiveOptions::default()
                },
                credentials: Some(test_credentials()),
                intent_db_path: Some(db_path.clone()),
                preopened_intent_db: None,
                max_order_notional: None,
                max_market_exposure: Some(Decimal::from(600)),
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                defer_risk_limit_commit: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            },
        )
        .unwrap();

        let db_path_inner = db_path.clone();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready)
                    || ctx.risk_gate.needs_account_twap_reconcile()
                {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("startup recovery/TWAP reconciliation did not complete");

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.set_test_clock_ms(Some(100_000));
            mgr.attach_context(&ctx);

            // Submit 2-slice LocalTwap (0.010 BTC over 2s -> slice 0 = 0.005 @ t=100k, deadline = 102k).
            let twap_cmd = parse_command("twap buy 0.010 into 2 over 2 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(twap)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let twap_id = twap.parent_id.clone();

            // Wait for slice 0 (0.005 = ~$250) to fill, leaving ~$250 reserved for slice 1.
            timeout(Duration::from_secs(5), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|a| a.parent_id == twap_id)
                        .unwrap();
                    if p.filled_qty == dec("0.005") && p.active_child_id.is_none() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("slice 0 did not fill");

            // Fail terminal `expired` persistence in SQLite, then advance clock past deadline!
            let raw_conn = rusqlite::Connection::open(&db_path_inner).unwrap();
            raw_conn
                .execute_batch(
                    "CREATE TRIGGER inject_expired_persist_fail
                     BEFORE UPDATE ON smart_order_parents
                     WHEN NEW.status = 'expired'
                     BEGIN
                         SELECT RAISE(ABORT, 'injected_expired_persist_fail');
                     END;",
                )
                .unwrap();

            assert_expiry_write_rejected(
                &ctx,
                &mgr,
                &raw_conn,
                &twap_id,
                "injected_expired_persist_fail",
            )
            .await;

            // While SQLite is unwritable, parent reservation MUST remain pinned (~$250), blocking
            // an unrelated $200 opening order ($250 pos + $250 reserved + $200 new > $600)!
            assert!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id)
                    > Decimal::ZERO
            );
            assert!(mgr.has_active_parents());
            let new_chase = parse_command("chase buy 0.004 to 40000 for BTC").unwrap();
            let blocked_err = ctx
                .execute_manual_command(&new_chase, Some("BTC"))
                .await
                .expect_err(
                    "unrelated opening order must remain blocked while terminal persist is pending",
                );
            assert_eq!(blocked_err.code, "risk_market_limit");

            // Make SQLite writable again WITHOUT calling `cancel algo`!
            // Background driver tick MUST automatically retry persistence and release budget!
            raw_conn
                .execute_batch("DROP TRIGGER inject_expired_persist_fail;")
                .unwrap();

            let db = ctx.intent_db.as_ref().unwrap();
            timeout(Duration::from_secs(3), async {
                loop {
                    let reserved = ctx
                        .risk_gate
                        .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id);
                    let db_status = db
                        .load_smart_order_parents(10)
                        .unwrap()
                        .into_iter()
                        .find(|r| r.parent_id == twap_id)
                        .map(|r| r.status);
                    if reserved.is_zero()
                        && db_status.as_deref() == Some("expired")
                        && !mgr.has_active_parents()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("background tick did not retry terminal SQLite persist and release budget");
            assert!(
                mgr.query_parents(Some("BTC"))
                    .unwrap()
                    .iter()
                    .any(|parent| { parent.parent_id == twap_id && parent.status == "expired" })
            );

            // Now the unrelated $200 opening order ($250 pos + $0 reserved + $160 <= $600) SUCCEEDS!
            let ok_chase = ctx
                .execute_manual_command(&new_chase, Some("BTC"))
                .await
                .expect("opening order must succeed after background terminal persist recovery");
            let Some(ExchangeResult::SmartOrder(new_summary)) = ok_chase.exchange else {
                panic!("expected SmartOrder");
            };
            let _ = mgr.cancel_parent(&new_summary.parent_id).await.unwrap();

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    });
}

#[test]
fn mock_live_recovery_cancels_open_child_on_same_startup_when_halted_by_pause_or_epoch() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let dir = TempDir::new().unwrap();
        let db_path = dir
            .path()
            .join("mock-live-same-startup-halt-cancel.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");

        let host = LiveNodeHost::build(
            &registry,
            LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-MOCK-SAME-HALT"),
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    base_url_http: Some(format!("http://{http_addr}")),
                    base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                    ..VenueLiveOptions::default()
                },
                credentials: Some(test_credentials()),
                intent_db_path: Some(db_path),
                preopened_intent_db: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                defer_risk_limit_commit: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            },
        )
        .unwrap();

        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("recovery_gate did not open");

            let db = ctx.intent_db.as_ref().unwrap().clone();

            // --- Case A: Active Chase with open child halted on startup by `account_paused` ---
            let mgr1 = Rc::new(SmartOrderManager::new());
            mgr1.attach_context(&ctx);

            let cmd1 = parse_command("chase buy 0.010 to 40000 for BTC").unwrap();
            let res1 = ctx
                .execute_manual_command(&cmd1, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(s1)) = res1.exchange else {
                panic!("expected SmartOrder");
            };
            let pid1 = s1.parent_id.clone();

            timeout(Duration::from_secs(5), async {
                while state.open_orders.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("Case A child did not rest on mock venue");

            // Detach while parent is STILL `active` in SQLite and child is open on venue/Cache.
            mgr1.detach_context();
            ctx.risk_gate
                .set_paused(true, Some(&ctx.risk_engine))
                .unwrap();

            let mgr2 = Rc::new(SmartOrderManager::new());
            mgr2.attach_context(&ctx);
            mgr2.recover_from_db().await.unwrap();

            // On THAT SAME startup, recovery MUST halt `pid1`, dispatch `CancelChild`, close the
            // open venue order, and persist `active_child_id = None` to SQLite!
            timeout(Duration::from_secs(5), async {
                loop {
                    let venue_empty = state.open_orders.lock().unwrap().is_empty();
                    let db_clean = db.load_active_smart_order_parents().unwrap().is_empty();
                    if venue_empty && db_clean {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("Case A: paused startup recovery did not cancel open child on same startup");

            let row1 = db
                .load_smart_order_parents(10)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == pid1)
                .unwrap();
            assert_eq!(row1.status, "halted");
            let p1: smart_orders::SmartOrderParent = velod::persisted_to_parent(&row1).unwrap();
            assert!(p1.active_child_id.is_none());

            // --- Case B: Active Chase with open child halted on startup by `owner_epoch` bump ---
            ctx.risk_gate
                .set_paused(false, Some(&ctx.risk_engine))
                .unwrap();

            let cmd2 = parse_command("chase buy 0.010 to 40000 for BTC").unwrap();
            let res2 = ctx
                .execute_manual_command(&cmd2, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(s2)) = res2.exchange else {
                panic!("expected SmartOrder");
            };
            let pid2 = s2.parent_id.clone();

            timeout(Duration::from_secs(5), async {
                while state.open_orders.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("Case B child did not rest on mock venue");

            // Detach and rewind persisted `owner_epoch` to simulate an epoch bump across restart.
            mgr2.detach_context();
            {
                let row = db
                    .load_active_smart_order_parents()
                    .unwrap()
                    .into_iter()
                    .find(|r| r.parent_id == pid2)
                    .unwrap();
                let mut parent: smart_orders::SmartOrderParent =
                    velod::persisted_to_parent(&row).unwrap();
                assert_eq!(parent.status, smart_orders::SmartOrderStatus::Active);
                assert!(parent.active_child_id.is_some());
                parent.owner_epoch = ctx.owner_epoch().saturating_sub(1);
                db.upsert_smart_order_parent(&velo_storage::parent_to_persisted(&parent).unwrap())
                    .unwrap();
            }

            let mgr3 = Rc::new(SmartOrderManager::new());
            mgr3.attach_context(&ctx);
            mgr3.recover_from_db().await.unwrap();

            timeout(Duration::from_secs(5), async {
                loop {
                    let venue_empty = state.open_orders.lock().unwrap().is_empty();
                    let db_clean = db.load_active_smart_order_parents().unwrap().is_empty();
                    if venue_empty && db_clean {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect(
                "Case B: owner_epoch startup recovery did not cancel open child on same startup",
            );

            let row2 = db
                .load_smart_order_parents(10)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == pid2)
                .unwrap();
            assert_eq!(row2.status, "halted");
            let p2: smart_orders::SmartOrderParent = velod::persisted_to_parent(&row2).unwrap();
            assert!(p2.active_child_id.is_none());
            assert!(
                p2.last_error
                    .as_deref()
                    .unwrap_or("")
                    .contains("owner_epoch"),
                "expected owner_epoch halt reason, got {:?}",
                p2.last_error
            );

            mgr3.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    });
}

#[test]
fn live_continuous_10ms_quote_stream_does_not_starve_terminal_persist_retry() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("quote-starvation-retry.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let host = LiveNodeHost::build_offline_live_for_test(
            &registry,
            TraderId::from("TRADER-QUOTE-RETRY"),
            venue,
            account_id,
            true,
            Some(&db_path),
            None,
            None,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();

        let db_path_inner = db_path.clone();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5))
                .await
                .unwrap();
            timeout(Duration::from_secs(3), async {
                while ctx.cache.borrow().quote(&btc_id).is_none() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .unwrap();

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.set_test_clock_ms(Some(100_000));
            mgr.attach_context(&ctx);

            // Submit a passive Chase (clamped at 40000) so BTC quote stream stays subscribed and
            // actively triggers `handle_bus_event(BusEvent::Quote)` on every quote tick!
            let chase_cmd = parse_command("chase buy 0.002 to 40000 for BTC").unwrap();
            let chase_res = ctx
                .execute_manual_command(&chase_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(chase)) = chase_res.exchange else {
                panic!("expected SmartOrder for chase");
            };
            let chase_id = chase.parent_id.clone();

            // Submit a 2-slice LocalTwap (0.010 over 2s -> slice 0 fills, $250 stays reserved).
            let twap_cmd = parse_command("twap buy 0.010 into 2 over 2 for BTC").unwrap();
            let twap_res = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(twap)) = twap_res.exchange else {
                panic!("expected SmartOrder for twap");
            };
            let twap_id = twap.parent_id.clone();

            timeout(Duration::from_secs(3), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|a| a.parent_id == twap_id)
                        .unwrap();
                    if p.filled_qty == dec("0.005") && p.active_child_id.is_none() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("slice 0 did not fill");

            // Fail terminal `expired` persistence in SQLite, then expire the LocalTwap!
            let raw_conn = rusqlite::Connection::open(&db_path_inner).unwrap();
            raw_conn
                .execute_batch(
                    "CREATE TRIGGER inject_starve_expired_fail
                     BEFORE UPDATE ON smart_order_parents
                     WHEN NEW.status = 'expired'
                     BEGIN
                         SELECT RAISE(ABORT, 'injected_starve_expired_fail');
                     END;",
                )
                .unwrap();

            assert_expiry_write_rejected(
                &ctx,
                &mgr,
                &raw_conn,
                &twap_id,
                "injected_starve_expired_fail",
            )
            .await;

            let reserved_with_pending = ctx
                .risk_gate
                .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id);
            assert!(reserved_with_pending > Decimal::ZERO);

            // Start a continuous 5ms quote flood (5x faster than the 25ms retry interval!) that
            // NEVER quiets down until after recovery is verified!
            let stop_flood = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let quotes_sent = Arc::new(AtomicU64::new(0));
            let stop_flag = Arc::clone(&stop_flood);
            let sent_counter = Arc::clone(&quotes_sent);
            let flood_handle = tokio::task::spawn_local(async move {
                let mut tick = 0u64;
                while !stop_flag.load(Ordering::Relaxed) {
                    tick += 1;
                    let q = QuoteTick::new(
                        btc_id,
                        Price::from("50000.0"),
                        Price::from("50002.0"),
                        Quantity::from("5.0000"),
                        Quantity::from("5.0000"),
                        UnixNanos::from(1_700_000_000_000_000_000u64 + tick * 5_000_000),
                        UnixNanos::from(1_700_000_000_000_000_000u64 + tick * 5_000_000),
                    );
                    msgbus::publish_quote(get_quotes_topic(btc_id), &q);
                    sent_counter.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            });

            // Wait for 10+ quotes (>50ms) to saturate the driver loop BEFORE restoring SQLite so
            // any initial `wake_driver` retry has already run and failed; ONLY the periodic retry
            // deadline can recover after we drop the trigger!
            timeout(Duration::from_secs(2), async {
                while quotes_sent.load(Ordering::Relaxed) < 12 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();

            // Restore SQLite writability WHILE the 5ms quote flood keeps firing continuously!
            raw_conn
                .execute_batch("DROP TRIGGER inject_starve_expired_fail;")
                .unwrap();

            let db = ctx.intent_db.as_ref().unwrap();
            let quotes_before_restore = quotes_sent.load(Ordering::Relaxed);
            timeout(Duration::from_millis(500), async {
                loop {
                    let db_status = db
                        .load_smart_order_parents(10)
                        .unwrap()
                        .into_iter()
                        .find(|r| r.parent_id == twap_id)
                        .map(|r| r.status);
                    let reserved_now = ctx
                        .risk_gate
                        .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id);
                    if db_status.as_deref() == Some("expired")
                        && reserved_now < reserved_with_pending
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("continuous quote stream starved terminal SQLite persistence retry");
            assert!(
                mgr.query_parents(Some("BTC"))
                    .unwrap()
                    .iter()
                    .any(|parent| { parent.parent_id == twap_id && parent.status == "expired" })
            );

            // Confirm quotes were actively flowing the entire time recovery occurred!
            assert!(
                quotes_sent.load(Ordering::Relaxed) > quotes_before_restore,
                "quote stream must remain continuously active during retry"
            );

            stop_flood.store(true, Ordering::Relaxed);
            let _ = flood_handle.await;

            let _ = mgr.cancel_parent(&chase_id).await.unwrap();
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id),
                Decimal::ZERO
            );
            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn live_nuke_freeze_holds_budget_on_sqlite_failure_and_recovers_via_background_retry() {
    use velod::nuke_manager::EmergencyStopParticipant;

    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("nuke-freeze-persist-fail.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let host = LiveNodeHost::build_offline_live_for_test(
            &registry,
            TraderId::from("TRADER-NUKE-PERSIST"),
            venue,
            account_id,
            true,
            Some(&db_path),
            None,
            None,
            None,
            false,
            false,
            None,
            None,
        )
        .unwrap();

        let db_path_inner = db_path.clone();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5))
                .await
                .unwrap();
            timeout(Duration::from_secs(3), async {
                while ctx.cache.borrow().quote(&btc_id).is_none() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .unwrap();

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.set_test_clock_ms(Some(100_000));
            mgr.attach_context(&ctx);

            // Submit a 4-slice LocalTwap and wait until between slices (slice 0 filled, no active child).
            let twap_cmd = parse_command("twap buy 0.010 into 4 over 40 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::SmartOrder(twap)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let twap_id = twap.parent_id.clone();

            timeout(Duration::from_secs(3), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|a| a.parent_id == twap_id)
                        .unwrap();
                    if p.filled_qty == dec("0.0025") && p.active_child_id.is_none() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("slice 0 did not fill");

            let reserved_before = ctx
                .risk_gate
                .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id);
            assert!(reserved_before > Decimal::ZERO);

            // Fail `halted` persistence in SQLite when `nuke` calls `freeze_and_cancel_pending`!
            let raw_conn = rusqlite::Connection::open(&db_path_inner).unwrap();
            raw_conn
                .execute_batch(
                    "CREATE TRIGGER inject_nuke_halted_persist_fail
                     BEFORE UPDATE ON smart_order_parents
                     WHEN NEW.status = 'halted'
                     BEGIN
                         SELECT RAISE(ABORT, 'injected_nuke_halted_persist_fail');
                     END;",
                )
                .unwrap();

            let freeze_summary = mgr.as_ref().freeze_and_cancel_pending().await;
            assert_eq!(freeze_summary.frozen_count, 1);
            assert_eq!(freeze_summary.frozen_ids, vec![twap_id.clone()]);
            assert!(
                freeze_summary
                    .errors
                    .iter()
                    .any(|e| e.contains("Failed to persist halted state")),
                "EmergencyFreezeSummary must record the SQLite failure: {:?}",
                freeze_summary.errors
            );

            // Budget MUST stay pinned while SQLite still holds `active`!
            let db = ctx.intent_db.as_ref().unwrap();
            let db_row_during_fault = db
                .load_smart_order_parents(10)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == twap_id)
                .unwrap();
            assert_eq!(db_row_during_fault.status, "active");
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id),
                reserved_before,
                "freeze_and_cancel_pending must NOT release parent budget when SQLite persist fails"
            );
            assert!(mgr.has_active_parents());

            // Restore SQLite writability -> background retry driver automatically persists `halted`
            // and releases the parent reservation!
            raw_conn
                .execute_batch("DROP TRIGGER inject_nuke_halted_persist_fail;")
                .unwrap();

            timeout(Duration::from_secs(3), async {
                loop {
                    let reserved = ctx
                        .risk_gate
                        .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id);
                    let db_status = db
                        .load_smart_order_parents(10)
                        .unwrap()
                        .into_iter()
                        .find(|r| r.parent_id == twap_id)
                        .map(|r| r.status);
                    if reserved.is_zero()
                        && db_status.as_deref() == Some("halted")
                        && !mgr.has_active_parents()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("background retry driver did not repair failed nuke halt persistence");

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn live_recovery_halt_arms_retry_on_sqlite_failure_and_blocks_later_restart_resurrection() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("recovery-halt-sqlite-fail.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // 1. Seed SQLite with a persisted `Active` 4-slice LocalTwap BETWEEN slices
        //    (slice 0 filled, `active_child_id = None`, remaining 0.0075 BTC ~= $375 at $50k).
        let twap_id = "ALGO-REC-HALT-RETRY".to_owned();
        {
            let db = VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id).unwrap();
            let mut twap = smart_orders::SmartOrderParent::new_local_twap(
                smart_orders::SmartOrderParams {
                    parent_id: twap_id.clone(),
                    account_id: account_id.to_string(),
                    instrument_id: btc_id.to_string(),
                    side: nautilus_model::enums::OrderSide::Buy,
                    reduce_only: false,
                    total_qty: dec("0.010"),
                    size_increment: dec("0.0005"),
                    price_increment: dec("1"),
                    deadline_ms: Some(200_000),
                    price_bound: Some(dec("50000")),
                    owner_epoch: db.owner_epoch(),
                    run_epoch: 1,
                    seed: 7,
                    now_ms: 100_000,
                },
                4,
                100_000,
            )
            .unwrap();
            let a0 = twap.on_tick(100_000, None);
            assert_eq!(a0.len(), 1);
            let cid0 = twap.active_child_id.clone().unwrap();
            twap.reconcile_recovered_child_event(
                smart_orders::ChildOrderEvent::Filled {
                    client_order_id: cid0,
                    cum_filled_qty: dec("0.0025"),
                    is_closed: true,
                },
                100_010,
            );
            assert_eq!(twap.status, smart_orders::SmartOrderStatus::Active);
            assert!(twap.active_child_id.is_none());
            assert_eq!(twap.remaining_qty, dec("0.0075"));
            db.upsert_smart_order_parent(
                &velo_storage::parent_to_persisted(&twap).unwrap(),
            )
            .unwrap();
        }

        // 2. Boot host with `max_market_exposure = $100` (< $375 remaining TWAP notional) while
        //    SQLite UPDATE fails -> recovery halts TWAP in memory and MUST arm background retry!
        {
            let host = LiveNodeHost::build_offline_live_for_test(
                &registry,
                TraderId::from("TRADER-REC-HALT-1"),
                venue,
                account_id,
                true,
                Some(&db_path),
                None,
                None,
                Some(Decimal::from(100)),
                false,
                true,
                None,
                None,
            )
            .unwrap();
            let db_path_inner = db_path.clone();
            let tid = twap_id.clone();
            host.run_hosted(|ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5))
                    .await
                    .unwrap();
                let _ = timeout(Duration::from_millis(250), async {
                    while !ctx.risk_gate.needs_account_twap_reconcile() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await;
                ctx.risk_gate.set_twap_reconcile_required(false);

                let raw_conn = rusqlite::Connection::open(&db_path_inner).unwrap();
                raw_conn
                    .execute_batch(
                        "CREATE TRIGGER inject_rec_halt_fail
                         BEFORE UPDATE ON smart_order_parents
                         WHEN NEW.status = 'halted'
                         BEGIN
                             SELECT RAISE(ABORT, 'injected_rec_halt_fail');
                         END;",
                    )
                    .unwrap();

                let mgr = Rc::new(SmartOrderManager::new());
                mgr.set_test_clock_ms(Some(115_000));
                mgr.attach_context(&ctx);
                let db = ctx.intent_db.as_ref().unwrap();
                let fence = db.persistence_fence();
                let halt_seq = fence.current_seq() + 1;
                mgr.recover_from_db().await.unwrap();

                // Recovery attempted one write for this parent and received the trigger error.
                assert_eq!(fence.current_seq(), halt_seq);
                let rejected = fence.wait_persisted(halt_seq).await.unwrap_err();
                assert!(rejected.contains("injected_rec_halt_fail"), "{rejected}");
                let committed_status = || {
                    raw_conn
                        .query_row(
                            "SELECT status FROM smart_order_parents WHERE parent_id = ?1",
                            [&tid],
                            |row| row.get::<_, String>(0),
                        )
                        .unwrap()
                };
                let visible_parent = || {
                    mgr.query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|parent| parent.parent_id == tid)
                        .expect("query must still include the recovered TWAP")
                };
                assert_eq!(committed_status(), "active");
                let visible = visible_parent();
                eprintln!("rejected recovery halt: SQLite=active, query={}", visible.status);
                assert_eq!(visible.status, "active");
                assert!(visible.last_error.is_none());
                assert!(
                    mgr.has_active_parents(),
                    "failed terminal halt write during recover_from_db must arm retry and keep has_active_parents() true"
                );

                // Restore SQLite writability WITHOUT any child event or `cancel algo` ->
                // background driver MUST automatically persist `halted` and clear retry state!
                raw_conn
                    .execute_batch("DROP TRIGGER inject_rec_halt_fail;")
                    .unwrap();

                timeout(Duration::from_secs(3), async {
                    loop {
                        if committed_status() == "halted"
                            && db.load_active_smart_order_parents().unwrap().is_empty()
                            && !mgr.has_active_parents()
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("driver loop did not automatically persist Halted recovery row after DB recovery");
                let halted = visible_parent();
                assert_eq!(halted.status, "halted");
                assert!(
                    halted
                        .last_error
                        .as_deref()
                        .unwrap_or("")
                        .contains("risk reservation rejected"),
                    "expected risk reservation rejection, got {:?}",
                    halted.last_error
                );

                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
        }

        // 3. Subsequent restart with a RAISED `max_market_exposure = $10,000` MUST load ZERO
        //    active TWAPs and emit ZERO child orders (no resurrection of the halted TWAP!).
        {
            let host = LiveNodeHost::build_offline_live_for_test(
                &registry,
                TraderId::from("TRADER-REC-HALT-2"),
                venue,
                account_id,
                true,
                Some(&db_path),
                None,
                None,
                Some(Decimal::from(10_000)),
                false,
                true,
                None,
                None,
            )
            .unwrap();
            let tid = twap_id.clone();
            host.run_hosted(|ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5))
                    .await
                    .unwrap();
                let _ = timeout(Duration::from_millis(250), async {
                    while !ctx.risk_gate.needs_account_twap_reconcile() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await;
                ctx.risk_gate.set_twap_reconcile_required(false);

                let mgr = Rc::new(SmartOrderManager::new());
                mgr.set_test_clock_ms(Some(120_000));
                mgr.attach_context(&ctx);
                mgr.recover_from_db().await.unwrap();

                assert!(!mgr.has_active_parents());
                let queried = mgr
                    .query_parents(Some("BTC"))
                    .unwrap()
                    .into_iter()
                    .find(|a| a.parent_id == tid)
                    .unwrap();
                assert_eq!(queried.status, "halted");
                assert!(
                    ctx.cache
                        .borrow()
                        .orders(None, Some(&btc_id), None, None, None)
                        .is_empty(),
                    "restarted host with raised cap must NOT resurrect or dispatch the halted TWAP"
                );

                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
        }
    });
}

#[test]
fn mock_live_recovery_open_child_halt_still_cancels_and_repairs_sqlite_after_write_failure() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = LocalSet::new();

    local.block_on(&rt, async {
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("mock-live-open-halt-persist-fail.sqlite3");
        let registry = VenueRegistry::with_defaults();
        let venue = Venue::from("HYPERLIQUID");
        let account_id = AccountId::from("HYPERLIQUID-001");

        let host = LiveNodeHost::build(
            &registry,
            LiveNodeHostConfig {
                trader_id: TraderId::from("TRADER-MOCK-OPEN-HALT-FAIL"),
                venue,
                venue_env: VenueEnvironment::Testnet,
                account_id,
                live_options: VenueLiveOptions {
                    environment: VenueEnvironment::Testnet,
                    account_id: Some(account_id),
                    connect_execution: true,
                    base_url_http: Some(format!("http://{http_addr}")),
                    base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                    ..VenueLiveOptions::default()
                },
                credentials: Some(test_credentials()),
                intent_db_path: Some(db_path.clone()),
                preopened_intent_db: None,
                max_order_notional: None,
                max_market_exposure: None,
                max_account_exposure: None,
                max_adverse_price_bps: None,
                max_spread_bps: None,
                clear_risk_limits: false,
                defer_risk_limit_commit: false,
                max_order_submit_rate: None,
                max_order_modify_rate: None,
            },
        )
        .unwrap();

        let db_path_inner = db_path.clone();
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("recovery_gate did not open");

            let db = ctx.intent_db.as_ref().unwrap().clone();
            let mgr1 = Rc::new(SmartOrderManager::new());
            mgr1.attach_context(&ctx);

            let cmd = parse_command("chase buy 0.010 to 40000 for BTC").unwrap();
            let res = ctx.execute_manual_command(&cmd, Some("BTC")).await.unwrap();
            let Some(ExchangeResult::SmartOrder(s1)) = res.exchange else {
                panic!("expected SmartOrder");
            };
            let pid = s1.parent_id.clone();

            timeout(Duration::from_secs(5), async {
                while state.open_orders.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("child did not rest on mock venue");

            // Detach while parent is Active in SQLite and child is open on venue; pause account
            // AND block `halted` SQLite updates!
            mgr1.detach_context();
            ctx.risk_gate
                .set_paused(true, Some(&ctx.risk_engine))
                .unwrap();

            let raw_conn = rusqlite::Connection::open(&db_path_inner).unwrap();
            raw_conn
                .execute_batch(
                    "CREATE TRIGGER inject_open_halt_persist_fail
                     BEFORE UPDATE ON smart_order_parents
                     WHEN NEW.status = 'halted'
                     BEGIN
                         SELECT RAISE(ABORT, 'injected_open_halt_persist_fail');
                     END;",
                )
                .unwrap();

            let mgr2 = Rc::new(SmartOrderManager::new());
            mgr2.attach_context(&ctx);
            mgr2.recover_from_db().await.unwrap();

            // Even while SQLite `halted` writes fail, `CancelChild` MUST still be dispatched and
            // close the open venue order, while `has_active_parents()` stays true (retry armed)!
            timeout(Duration::from_secs(5), async {
                while !state.open_orders.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("failed SQLite write must NOT block dispatching CancelChild on recovery");

            assert!(
                mgr2.has_active_parents(),
                "failed terminal halted persist must keep retry armed"
            );
            let row_during_fault = db
                .load_smart_order_parents(10)
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == pid)
                .unwrap();
            assert_eq!(row_during_fault.status, "active");

            // Restore SQLite writability -> background driver repairs SQLite to `halted` with
            // `active_child_id = None` and clears `has_active_parents()`!
            raw_conn
                .execute_batch("DROP TRIGGER inject_open_halt_persist_fail;")
                .unwrap();

            timeout(Duration::from_secs(5), async {
                loop {
                    let row = db
                        .load_smart_order_parents(10)
                        .unwrap()
                        .into_iter()
                        .find(|r| r.parent_id == pid)
                        .unwrap();
                    let parsed: smart_orders::SmartOrderParent =
                        velod::persisted_to_parent(&row).unwrap();
                    if row.status == "halted"
                        && parsed.active_child_id.is_none()
                        && db.load_active_smart_order_parents().unwrap().is_empty()
                        && !mgr2.has_active_parents()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("background retry did not repair Halted row with cleared active_child_id");

            mgr2.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    });
}

#[test]
fn transient_slow_startup_reconcile_preserves_opening_chase_and_resumes_on_ready() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("transient_reconcile_chase.sqlite3");
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let make_cfg = |trader: &str| LiveNodeHostConfig {
            trader_id: TraderId::from(trader),
            venue: Venue::from("HYPERLIQUID"),
            venue_env: VenueEnvironment::Testnet,
            account_id: AccountId::from("HYPERLIQUID-001"),
            live_options: VenueLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(AccountId::from("HYPERLIQUID-001")),
                connect_execution: true,
                base_url_http: Some(format!("http://{http_addr}")),
                base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                ..VenueLiveOptions::default()
            },
            credentials: Some(test_credentials()),
            intent_db_path: Some(db_path.clone()),
            preopened_intent_db: None,
            max_order_notional: None,
            max_market_exposure: Some(Decimal::from(30_000)),
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            defer_risk_limit_commit: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        };

        // Session 1: Create an active opening Chase with a resting child order at 50000.0,
        // persisted cleanly to SQLite, then shut down cleanly (leaving the child resting on venue).
        let parent_id = {
            let host = LiveNodeHost::build(&registry, make_cfg("TRADER-TRANSIENT-S1")).unwrap();
            let state_s1 = Arc::clone(&state);
            let captured_id = Rc::new(std::cell::RefCell::new(String::new()));
            let captured_id_inner = Rc::clone(&captured_id);
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(10))
                    .await
                    .unwrap();
                timeout(Duration::from_secs(5), async {
                    while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("recovery_gate did not open in session 1");
                let mgr = Rc::new(SmartOrderManager::new());
                mgr.attach_context(&ctx);

                // Chase buy 0.010 to 50100 rests passively at best bid 50000.0!
                let cmd = parse_command("chase buy 0.010 to 50100 for BTC").unwrap();
                let res = ctx
                    .execute_manual_command(&cmd, Some("BTC"))
                    .await
                    .expect("submit opening chase");
                let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                    panic!("expected SmartOrder summary");
                };
                assert_eq!(summary.status, "active");
                *captured_id_inner.borrow_mut() = summary.parent_id.clone();

                timeout(Duration::from_secs(3), async {
                    while state_s1.open_orders.lock().unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("resting chase child did not arrive on venue");

                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
            captured_id.borrow().clone()
        };
        assert_eq!(state.open_orders.lock().unwrap().len(), 1);
        let original_oid = state.open_orders.lock().unwrap()[0].oid;

        // Session 2: Restart with slow venue reconciliation (`clearinghouseState` held past
        // `initial_reconcile_grace = 200ms`). The active opening Chase MUST be parked without
        // halting or canceling its resting child, MUST block `disconnect` (`has_active_parents`),
        // MUST NOT dispatch any new opening child on BBO ticks while pending, and MUST rebuild its
        // risk reservation and resume re-pegging automatically once the account becomes `Ready`!
        {
            state.twap_seen.store(false, Ordering::SeqCst);
            state.hold_post_twap_ch.store(true, Ordering::SeqCst);
            state.received_actions.lock().unwrap().clear();

            let mut host = LiveNodeHost::build(&registry, make_cfg("TRADER-TRANSIENT-S2")).unwrap();
            host.set_initial_reconcile_grace(Duration::from_millis(200));

            let state_s2 = Arc::clone(&state);
            let pid = parent_id.clone();
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(10))
                    .await
                    .unwrap();
                // Wait for the 200ms grace to expire so recovery_gate opens in degraded mode.
                timeout(Duration::from_secs(3), async {
                    while !ctx
                        .recovery_gate
                        .as_ref()
                        .is_some_and(|g| g.state().ready)
                    {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("recovery_gate did not open in degraded mode");
                assert_eq!(
                    ctx.recovery_status().state,
                    velo_command::protocol::RecoveryState::WaitingForReconciliation
                );

                let mgr = Rc::new(SmartOrderManager::new());
                mgr.attach_context(&ctx);
                mgr.recover_from_db().await.unwrap();

                // 1. While startup reconciliation is still pending:
                //    - Parent stays `active` (NOT halted!),
                //    - Resting child order is NOT canceled,
                //    - `has_active_parents()` is `true` (blocks `disconnect`),
                //    - Moving BBO up to 50020/50022 dispatches ZERO new opening orders or cancels!
                assert!(mgr.has_active_parents());
                let parked = mgr
                    .query_parents(Some("BTC"))
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == pid)
                    .expect("parked parent must be visible");
                assert_eq!(
                    parked.status, "active",
                    "parent must NOT be halted: {parked:?}"
                );
                assert_eq!(
                    state_s2.open_orders.lock().unwrap().len(),
                    1,
                    "resting child must NOT be canceled during transient startup reconcile"
                );
                assert_eq!(state_s2.open_orders.lock().unwrap()[0].oid, original_oid);

                let empty_cache = nautilus_common::cache::Cache::default();
                assert_eq!(
                    mgr.awaiting_startup_reconcile_count(),
                    1,
                    "parked opening Chase must remain deferred until Ready"
                );
                assert_eq!(
                    ctx.risk_gate
                        .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id),
                    Decimal::ZERO,
                    "parked opening Chase must deduplicate open Cache child without double-counting before Ready"
                );
                assert_eq!(
                    ctx.risk_gate
                        .parent_algo_reserved_exposure(&empty_cache, btc_id),
                    Decimal::from(500),
                    "parked opening Chase must hold conservative deferred child reservation before Ready"
                );

                // Push a moved BBO tick while reconciliation is still pending -> zero venue actions!
                state_s2.push_bbo("BTC", "50020.0", "50022.0", 1_700_000_005_000);
                tokio::time::sleep(Duration::from_millis(150)).await;
                assert!(
                    state_s2.received_actions.lock().unwrap().is_empty(),
                    "parked opening parent must NOT dispatch cancels or new child orders while WaitingForReconciliation: {:?}",
                    state_s2.received_actions.lock().unwrap()
                );

                // 2. Release slow reconciliation -> account promotes to `Ready`, deferred recovery
                //    rebuilds the parent's RiskAdmissionGate reservation, and Chase resumes re-pegging
                //    its resting child up to the new bid 50020.0!
                state_s2.hold_post_twap_ch.store(false, Ordering::SeqCst);
                state_s2.release_ch.notify_waiters();

                timeout(Duration::from_secs(5), async {
                    while ctx.recovery_status().state
                        != velo_command::protocol::RecoveryState::Ready
                    {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                })
                .await
                .expect("account did not recover to Ready");

                // Push fresh BBO tick once Ready and confirm Chase re-pegs to 50020.0 and holds
                // an active RiskAdmissionGate parent reservation!
                state_s2.push_bbo("BTC", "50020.0", "50022.0", 1_700_000_006_000);
                timeout(Duration::from_secs(5), async {
                    loop {
                        {
                            let orders = state_s2.open_orders.lock().unwrap();
                            if orders.len() == 1 && orders[0].limit_px == "50020" {
                                break;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("resumed Chase did not re-peg child order to 50020 after Ready");

                assert_eq!(mgr.awaiting_startup_reconcile_count(), 0);
                let reserved_in_gate = ctx
                    .risk_gate
                    .parent_algo_reserved_exposure(&empty_cache, btc_id);
                assert!(
                    reserved_in_gate >= Decimal::from(500),
                    "resumed opening Chase must have rebuilt its RiskAdmissionGate reservation (got {reserved_in_gate})"
                );
                let active_after = mgr
                    .query_parents(Some("BTC"))
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == pid)
                    .unwrap();
                assert_eq!(active_after.status, "active");

                // Persist `paused = true` before shutting down to test hard-halt on Session 3!
                ctx.risk_gate
                    .set_paused(true, Some(&ctx.risk_engine))
                    .unwrap();
                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
        }

        // Session 3: Hard-halt (`paused = true`) MUST still halt & cancel resting child immediately
        // on startup even while venue reconciliation is slow!
        {
            state.twap_seen.store(false, Ordering::SeqCst);
            state.hold_post_twap_ch.store(true, Ordering::SeqCst);
            let mut host = LiveNodeHost::build(&registry, make_cfg("TRADER-TRANSIENT-S3")).unwrap();
            host.set_initial_reconcile_grace(Duration::from_millis(200));

            let state_s3 = Arc::clone(&state);
            let pid = parent_id.clone();
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(10))
                    .await
                    .unwrap();
                timeout(Duration::from_secs(3), async {
                    while !ctx
                        .recovery_gate
                        .as_ref()
                        .is_some_and(|g| g.state().ready)
                    {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .unwrap();

                let mgr = Rc::new(SmartOrderManager::new());
                mgr.attach_context(&ctx);
                mgr.recover_from_db().await.unwrap();

                // Resting child MUST be canceled and parent halted immediately!
                timeout(Duration::from_secs(5), async {
                    while !state_s3.open_orders.lock().unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("hard-halt startup must immediately cancel resting child");

                let halted = mgr
                    .query_parents(Some("BTC"))
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == pid)
                    .unwrap();
                assert_eq!(halted.status, "halted");

                state_s3.hold_post_twap_ch.store(false, Ordering::SeqCst);
                state_s3.release_ch.notify_waiters();
                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
        }

        http_srv.abort();
        ws_srv.abort();
    }));
}

#[test]
fn transient_slow_startup_reconcile_preserves_halt_then_resume_on_parked_chase() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let dir = TempDir::new().unwrap();
        let db_path = dir
            .path()
            .join("transient_reconcile_halt_resume_chase.sqlite3");
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let make_cfg = |trader: &str| LiveNodeHostConfig {
            trader_id: TraderId::from(trader),
            venue: Venue::from("HYPERLIQUID"),
            venue_env: VenueEnvironment::Testnet,
            account_id: AccountId::from("HYPERLIQUID-001"),
            live_options: VenueLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(AccountId::from("HYPERLIQUID-001")),
                connect_execution: true,
                base_url_http: Some(format!("http://{http_addr}")),
                base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                ..VenueLiveOptions::default()
            },
            credentials: Some(test_credentials()),
            intent_db_path: Some(db_path.clone()),
            preopened_intent_db: None,
            max_order_notional: None,
            max_market_exposure: Some(Decimal::from(30_000)),
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            defer_risk_limit_commit: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        };

        // Session 1: Create an active opening Chase with a resting child order at 50000.0.
        let parent_id = {
            let host = LiveNodeHost::build(&registry, make_cfg("TRADER-HALTRES-S1")).unwrap();
            let state_s1 = Arc::clone(&state);
            let captured_id = Rc::new(std::cell::RefCell::new(String::new()));
            let captured_id_inner = Rc::clone(&captured_id);
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(10))
                    .await
                    .unwrap();
                timeout(Duration::from_secs(5), async {
                    while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("recovery_gate did not open in session 1");
                let mgr = Rc::new(SmartOrderManager::new());
                mgr.attach_context(&ctx);

                let cmd = parse_command("chase buy 0.010 to 50100 for BTC").unwrap();
                let res = ctx
                    .execute_manual_command(&cmd, Some("BTC"))
                    .await
                    .expect("submit opening chase");
                let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                    panic!("expected SmartOrder summary");
                };
                assert_eq!(summary.status, "active");
                *captured_id_inner.borrow_mut() = summary.parent_id.clone();

                timeout(Duration::from_secs(3), async {
                    while state_s1.open_orders.lock().unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("resting chase child did not arrive on venue");

                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
            captured_id.borrow().clone()
        };
        assert_eq!(state.open_orders.lock().unwrap().len(), 1);
        let original_oid = state.open_orders.lock().unwrap()[0].oid;

        // Session 2: Restart with slow startup snapshot (`WaitingForReconciliation`).
        // Run `halt` then `resume` while snapshot is STILL in flight, then release snapshot to
        // `Ready` and verify the parent stays `active`, rebuilds its reservation, and re-pegs!
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state.received_actions.lock().unwrap().clear();

        let mut host = LiveNodeHost::build(&registry, make_cfg("TRADER-HALTRES-S2")).unwrap();
        host.set_initial_reconcile_grace(Duration::from_millis(200));

        let state_s2 = Arc::clone(&state);
        let pid = parent_id.clone();
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(3), async {
                while !ctx.recovery_gate.as_ref().is_some_and(|g| g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("recovery_gate did not open in degraded mode");
            assert_eq!(
                ctx.recovery_status().state,
                velo_command::protocol::RecoveryState::WaitingForReconciliation
            );

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            mgr.recover_from_db().await.unwrap();

            let empty_cache = nautilus_common::cache::Cache::default();
            // 1. Parked (`active`), resting child untouched, deferred child reservation held
            //    conservatively without double-counting live Cache exposure.
            let initial = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == pid)
                .expect("parked parent must exist");
            assert_eq!(initial.status, "active");
            assert_eq!(mgr.awaiting_startup_reconcile_count(), 1);
            assert_eq!(state_s2.open_orders.lock().unwrap().len(), 1);
            assert_eq!(state_s2.open_orders.lock().unwrap()[0].oid, original_oid);
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id),
                Decimal::ZERO
            );
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&empty_cache, btc_id),
                Decimal::from(500)
            );

            // 2. Execute `Action::Halt` while snapshot is still in flight -> `paused`, resting
            //    child NOT canceled, zero venue dispatches.
            let halt_cmd = parse_command("halt").unwrap();
            ctx.execute_manual_command(&halt_cmd, None)
                .await
                .expect("halt while WaitingForReconciliation must succeed");
            let paused = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == pid)
                .unwrap();
            assert_eq!(paused.status, "paused", "halt must pause parked parent");
            assert_eq!(state_s2.open_orders.lock().unwrap().len(), 1);
            assert_eq!(state_s2.open_orders.lock().unwrap()[0].oid, original_oid);
            assert!(state_s2.received_actions.lock().unwrap().is_empty());

            // 3. Execute `Action::Resume` while snapshot is STILL in flight -> `resume` succeeds,
            //    parent transitions back to `active`, resting child untouched, zero dispatches and
            //    zero premature `restore_parent_algo` reservation while WaitingForReconciliation!
            let resume_cmd = parse_command("resume").unwrap();
            ctx.execute_manual_command(&resume_cmd, None)
                .await
                .expect("resume while WaitingForReconciliation must succeed");
            let resumed = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == pid)
                .unwrap();
            assert_eq!(
                resumed.status, "active",
                "resume must transition parked parent Paused -> Active"
            );
            assert_eq!(
                ctx.recovery_status().state,
                velo_command::protocol::RecoveryState::WaitingForReconciliation
            );
            assert_eq!(
                mgr.awaiting_startup_reconcile_count(),
                1,
                "resume during WaitingForReconciliation must keep parent deferred until Ready"
            );
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&ctx.cache.borrow(), btc_id),
                Decimal::ZERO,
                "resume during WaitingForReconciliation must not double-count resting Cache child"
            );
            assert_eq!(
                ctx.risk_gate
                    .parent_algo_reserved_exposure(&empty_cache, btc_id),
                Decimal::from(500),
                "resume during WaitingForReconciliation must preserve deferred child reservation"
            );

            // Push moved BBO while still WaitingForReconciliation -> ZERO venue dispatches!
            state_s2.push_bbo("BTC", "50020.0", "50022.0", 1_700_000_005_000);
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(
                state_s2.received_actions.lock().unwrap().is_empty(),
                "resumed-while-parked parent must NOT dispatch orders before Ready: {:?}",
                state_s2.received_actions.lock().unwrap()
            );
            assert_eq!(state_s2.open_orders.lock().unwrap().len(), 1);
            assert_eq!(state_s2.open_orders.lock().unwrap()[0].oid, original_oid);

            // 4. Release snapshot to `Ready` -> parent stays `active` (NOT `halted`), rebuilds
            //    its RiskAdmissionGate reservation, and re-pegs cleanly to 50020!
            state_s2.hold_post_twap_ch.store(false, Ordering::SeqCst);
            state_s2.release_ch.notify_waiters();

            timeout(Duration::from_secs(5), async {
                while ctx.recovery_status().state != velo_command::protocol::RecoveryState::Ready {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("account did not promote to Ready");

            state_s2.push_bbo("BTC", "50020.0", "50022.0", 1_700_000_006_000);
            timeout(Duration::from_secs(5), async {
                loop {
                    {
                        let orders = state_s2.open_orders.lock().unwrap();
                        if orders.len() == 1 && orders[0].limit_px == "50020" {
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("parked Chase resumed before Ready did not re-peg to 50020 after Ready");

            let after_ready = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == pid)
                .unwrap();
            assert_eq!(
                after_ready.status, "active",
                "parent must remain active (NOT halted) after Ready: {after_ready:?}"
            );
            assert_eq!(mgr.awaiting_startup_reconcile_count(), 0);
            let reserved_in_gate = ctx
                .risk_gate
                .parent_algo_reserved_exposure(&empty_cache, btc_id);
            assert!(
                reserved_in_gate >= Decimal::from(500),
                "RiskAdmissionGate reservation must be rebuilt on Ready (got {reserved_in_gate})"
            );

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    }));
}

#[test]
fn resume_completing_reconciliation_while_paused_preserves_parked_chase() {
    resume_parked_chase(false, Duration::ZERO);
}

#[test]
fn resume_completing_reconciliation_survives_slow_failure_before_retry() {
    for ms in [350, 750] {
        resume_parked_chase(false, Duration::from_millis(ms));
    }
}

#[test]
fn resume_overlapping_retry_defers_chase_and_rejects_opening_until_ready() {
    resume_parked_chase(true, Duration::ZERO);
}

fn resume_parked_chase(overlap: bool, delay: Duration) {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let dir = TempDir::new().unwrap();
        let db_path = dir
            .path()
            .join("resume_completes_reconcile_paused_chase.sqlite3");
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        let make_cfg = |trader: &str| LiveNodeHostConfig {
            trader_id: TraderId::from(trader),
            venue: Venue::from("HYPERLIQUID"),
            venue_env: VenueEnvironment::Testnet,
            account_id: AccountId::from("HYPERLIQUID-001"),
            live_options: VenueLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(AccountId::from("HYPERLIQUID-001")),
                connect_execution: true,
                base_url_http: Some(format!("http://{http_addr}")),
                base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                ..VenueLiveOptions::default()
            },
            credentials: Some(test_credentials()),
            intent_db_path: Some(db_path.clone()),
            preopened_intent_db: None,
            max_order_notional: None,
            max_market_exposure: Some(Decimal::from(1_000)),
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            defer_risk_limit_commit: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        };

        // Session 1: Persist an active opening Chase with a resting child order at 50000.0.
        let parent_id = {
            let host = LiveNodeHost::build(&registry, make_cfg("TRADER-RESREC-S1")).unwrap();
            let state_s1 = Arc::clone(&state);
            let captured_id = Rc::new(std::cell::RefCell::new(String::new()));
            let captured_id_inner = Rc::clone(&captured_id);
            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(10))
                    .await
                    .unwrap();
                timeout(Duration::from_secs(5), async {
                    while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("recovery_gate did not open in session 1");
                let mgr = Rc::new(SmartOrderManager::new());
                mgr.attach_context(&ctx);

                let cmd = parse_command("chase buy 0.010 to 50100 for BTC").unwrap();
                let res = ctx
                    .execute_manual_command(&cmd, Some("BTC"))
                    .await
                    .expect("submit opening chase");
                let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                    panic!("expected SmartOrder summary");
                };
                assert_eq!(summary.status, "active");
                *captured_id_inner.borrow_mut() = summary.parent_id.clone();

                timeout(Duration::from_secs(3), async {
                    while state_s1.open_orders.lock().unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                })
                .await
                .expect("resting chase child did not arrive on venue");

                mgr.shutdown().await;
                Ok(())
            })
            .await
            .unwrap();
            captured_id.borrow().clone()
        };
        assert_eq!(state.open_orders.lock().unwrap().len(), 1);
        let original_oid = state.open_orders.lock().unwrap()[0].oid;

        // Session 2: Initial startup reconciliation FAILS (`twapHistory` HTTP 500) so the watcher
        // sleeps in backoff with `reconcile_lock` free. Operator runs `halt`, then `twapHistory`
        // recovers, then operator runs `resume` — `Action::Resume` itself acquires `reconcile_lock`
        // and completes reconciliation BEFORE `set_paused(false)`. The parked Chase parent MUST
        // NOT be terminally halted or have its resting child canceled; it must stay `active`,
        // rebuild its RiskAdmissionGate reservation, and re-peg cleanly on a BBO move!
        state.twap_seen.store(false, Ordering::SeqCst);
        state.fail_twap_history.store(true, Ordering::SeqCst);
        state.received_actions.lock().unwrap().clear();

        let host = LiveNodeHost::build(&registry, make_cfg("TRADER-RESREC-S2")).unwrap();
        let state_s2 = Arc::clone(&state);
        let pid = parent_id.clone();
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while !ctx
                    .recovery_gate
                    .as_ref()
                    .is_some_and(|g| g.state().ready)
                {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("recovery_gate did not open in degraded mode after twapHistory failure");
            assert_eq!(
                ctx.recovery_status().state,
                velo_command::protocol::RecoveryState::WaitingForReconciliation
            );

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            mgr.recover_from_db().await.unwrap();

            // 1. Run `Action::Halt` while parked in `WaitingForReconciliation`.
            let halt_cmd = parse_command("halt").unwrap();
            ctx.execute_manual_command(&halt_cmd, None)
                .await
                .expect("halt must succeed");
            let paused = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == pid)
                .expect("parked parent must exist");
            assert_eq!(paused.status, "paused");
            assert_eq!(state_s2.open_orders.lock().unwrap().len(), 1);
            assert_eq!(state_s2.open_orders.lock().unwrap()[0].oid, original_oid);

            // A completed failure releases this lock but cannot exclude a queued
            // retry. In the synchronous case stop the watcher's backoff clock
            // before requesting the lock. A blocking task inhibits Tokio's
            // automatic clock advance during loopback I/O, with a real watchdog.
            // The overlap case instead lets the watcher acquire and hold it.
            let retry_barrier = (!overlap).then(|| {
                let (release, wait) = std::sync::mpsc::channel::<()>();
                let watchdog = tokio::task::spawn_blocking(move || {
                    wait.recv_timeout(Duration::from_secs(5))
                });
                tokio::time::pause();
                (release, watchdog)
            });
            *state_s2.twap_bad_request_delay.lock().unwrap() = Some(delay);
            let started = std::time::Instant::now();
            let failure = timeout(Duration::from_secs(5), ctx.reconcile_account_recovery())
                .await.expect("outage snapshot did not finish").unwrap_err();
            assert!(failure.contains("twapHistory"), "{failure}");
            assert!(started.elapsed() >= delay);
            assert!(!state_s2.twap_seen.load(Ordering::SeqCst));
            if overlap {
                // Hold the next watcher retry inside the account snapshot.
                state_s2.hold_twap.store(true, Ordering::SeqCst);
                timeout(Duration::from_secs(5), state_s2.twap_waiting.notified())
                    .await.expect("watcher did not retry the failed snapshot");
            }
            state_s2.fail_twap_history.store(false, Ordering::SeqCst);
            let resume_cmd = parse_command("resume").unwrap();
            ctx.execute_manual_command(&resume_cmd, None)
                .await
                .expect("resume completing reconciliation must succeed");

            if overlap {
                use velo_command::protocol::RecoveryState;
                assert_eq!(ctx.recovery_status().state, RecoveryState::WaitingForReconciliation);
                assert_eq!(mgr.awaiting_startup_reconcile_count(), 1);
                let open = parse_command("limit buy 0.010 at 49000").unwrap();
                let blocked = ctx.execute_manual_command(&open, Some("BTC")).await.unwrap_err();
                assert_eq!(blocked.code, "reconciliation_required");
                assert!(state_s2.received_actions.lock().unwrap().is_empty());
                assert_eq!(state_s2.open_orders.lock().unwrap()[0].oid, original_oid);
                assert!(!state_s2.twap_seen.load(Ordering::SeqCst));
                state_s2.hold_twap.store(false, Ordering::SeqCst);
                state_s2.release_twap.notify_one();
                timeout(Duration::from_secs(5), async {
                    while ctx.recovery_status().state != RecoveryState::Ready {
                        tokio::task::yield_now().await;
                    }
                }).await.expect("retry did not complete");
            }

            assert_eq!(
                ctx.recovery_status().state,
                velo_command::protocol::RecoveryState::Ready,
                "Action::Resume must have completed venue reconciliation cleanly"
            );
            assert!(
                state_s2.twap_seen.load(Ordering::SeqCst),
                "twapHistory must have succeeded during Action::Resume"
            );
            if let Some((release, watchdog)) = retry_barrier {
                tokio::time::resume();
                release.send(()).expect("retry barrier expired");
                watchdog.await.unwrap().unwrap();
            }
            let after_resume = mgr
                .query_parents(Some("BTC"))
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == pid)
                .expect("parent must still exist");
            assert_eq!(
                after_resume.status, "active",
                "parked Chase must NOT be halted when Action::Resume completes reconciliation: {after_resume:?}"
            );
            assert_eq!(
                state_s2.open_orders.lock().unwrap().len(),
                1,
                "resting child must NOT have been canceled"
            );

            let empty_cache = nautilus_common::cache::Cache::default();
            assert_eq!(mgr.awaiting_startup_reconcile_count(), 0);
            let reserved_in_gate = ctx
                .risk_gate
                .parent_algo_reserved_exposure(&empty_cache, btc_id);
            // An empty local cache still has the account snapshot. Its active child
            // must be charged exactly once, across snapshot and parent reservation.
            let rows = ctx.risk_gate.open_order_reports(&empty_cache, ctx.account_id, Some(btc_id));
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].venue_order_id.as_str(), original_oid.to_string());
            let resting = rows[0].price.unwrap().as_decimal() * (rows[0].quantity.as_decimal() - rows[0].filled_qty.as_decimal());
            assert_eq!(resting + reserved_in_gate, Decimal::from(500));
            assert!(ctx.risk_gate.has_parent_algo_reservation(&pid));
            let over = parse_command("limit buy 0.016 at 49000").unwrap();
            let denied = ctx.execute_manual_command(&over, Some("BTC")).await.unwrap_err();
            assert_eq!(denied.code, "risk_market_limit");
            assert_eq!(state_s2.open_orders.lock().unwrap().len(), 1);

            // 3. Push a moved BBO tick and confirm the resumed Chase re-pegs cleanly to 50020!
            state_s2.push_bbo("BTC", "50020.0", "50022.0", 1_700_000_007_000);
            timeout(Duration::from_secs(5), async {
                loop {
                    {
                        let orders = state_s2.open_orders.lock().unwrap();
                        if orders.len() == 1 && orders[0].limit_px == "50020" {
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("Chase preserved across resume-driven reconciliation did not re-peg to 50020");

            let within = parse_command("limit buy 0.010 at 49000").unwrap();
            ctx.execute_manual_command(&within, Some("BTC")).await.expect("old child released on cancel");
            assert_eq!(state_s2.open_orders.lock().unwrap().len(), 2);
            ctx.reconcile_account_recovery().await.unwrap();
            let denied = ctx.execute_manual_command(&within, Some("BTC")).await.unwrap_err();
            assert_eq!(denied.code, "risk_market_limit");
            assert_eq!(state_s2.open_orders.lock().unwrap().len(), 2);

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    }));
}

/// Finding #3(b) [P1]: Smart child slice passing initial price/book check before SQLite commit,
/// then book turns wide/adverse during SQLite lock wait -> rejected after commit with 0 venue
/// submits and parent rolled back cleanly.
#[test]
fn p1_smart_child_revalidates_price_and_book_after_sqlite_wait_with_zero_venue_submits() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("smart_child_post_sqlite_recheck.sqlite3");
        let state = MockVenueState::new("50000.0", "50002.0");
        let (http_addr, http_srv) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_srv) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();

        let cfg = LiveNodeHostConfig {
            trader_id: TraderId::from("TRADER-RECHECK-P3B"),
            venue: Venue::from("HYPERLIQUID"),
            venue_env: VenueEnvironment::Testnet,
            account_id: AccountId::from("HYPERLIQUID-001"),
            live_options: VenueLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(AccountId::from("HYPERLIQUID-001")),
                connect_execution: true,
                base_url_http: Some(format!("http://{http_addr}")),
                base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                ..VenueLiveOptions::default()
            },
            credentials: Some(test_credentials()),
            intent_db_path: Some(db_path.clone()),
            preopened_intent_db: None,
            max_order_notional: None,
            max_market_exposure: Some(Decimal::from(30_000)),
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            defer_risk_limit_commit: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        };

        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_run = Arc::clone(&state);
        let db_path_run = db_path.clone();
        host.run_hosted(move |ctx| async move {
            ctx.wait_until_running(Duration::from_secs(10))
                .await
                .unwrap();
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready)
                    || ctx.recovery_status().state != velo_command::protocol::RecoveryState::Ready
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("live host did not reach Ready");

            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst = ctx.resolve_instrument("BTC").unwrap();

            state_run.push_bbo("BTC", "50000.0", "50002.0", 0);
            let initial_quote = ctx.query_quote(&inst).await.unwrap();
            let _ = ctx.cache.borrow_mut().add_quote(initial_quote);

            // Slice 1 of a 2-slice local TWAP fills immediately via IOC so parent creation is
            // committed in SQLite.
            mgr.set_test_clock_ms(Some(100_000));
            let cmd = parse_command("twap buy 0.010 into 2 over 2 for BTC").unwrap();
            let res = ctx
                .execute_manual_command(&cmd, Some("BTC"))
                .await
                .expect("submit 2-slice local twap");
            let Some(ExchangeResult::SmartOrder(summary)) = res.exchange else {
                panic!("expected SmartOrder summary");
            };
            let parent_id = summary.parent_id;

            timeout(Duration::from_secs(5), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|p| p.parent_id == parent_id)
                        .unwrap();
                    if p.filled_qty == Decimal::from_str_exact("0.005").unwrap()
                        && p.active_child_id.is_none()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("slice 1 fill must settle before slice 2");
            let oid_after_slice1 = state_run.next_oid.load(Ordering::SeqCst);
            let db = ctx.intent_db().unwrap().clone();
            // Ensure slice 1's fill persistence has already committed before arming the lock.
            let fence = db.persistence_fence();
            fence.wait_persisted(fence.current_seq()).await.unwrap();

            // Hold a SQLite write lock so slice 2 passes pre-SQLite price guard with the healthy
            // 50000/50002 book, then waits on SQLite commit.
            let lock_conn = rusqlite::Connection::open(&db_path_run).unwrap();
            lock_conn.execute_batch("BEGIN IMMEDIATE;").unwrap();

            let writes_before = db.write_count();
            // LocalTwap `over 2` is 2 seconds (slice 0 @ 100_000, slice 1 @ 101_000, deadline @
            // 102_000). Advance clock to 101_000 ms so slice 2 fires before deadline!
            mgr.set_test_clock_ms(Some(101_000));
            state_run.push_bbo("BTC", "50000.0", "50002.0", 0);
            timeout(Duration::from_secs(5), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|p| p.parent_id == parent_id)
                        .unwrap();
                    if p.active_child_id.is_some() && db.write_count() > writes_before {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect(
                "slice 2 must pass pre-SQLite check and enqueue SQLite write while lock is held",
            );

            // While slice 2 waits on SQLite commit, widen live orderbook to 400 bps (49000/51000).
            state_run.push_bbo("BTC", "49000.0", "51000.0", 0);
            let wide_ts = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
            let wide_quote = nautilus_model::data::QuoteTick::new(
                nautilus_model::instruments::Instrument::id(&inst),
                nautilus_model::types::Price::from("49000.0"),
                nautilus_model::types::Price::from("51000.0"),
                nautilus_model::types::Quantity::from("5.0000"),
                nautilus_model::types::Quantity::from("5.0000"),
                wide_ts,
                wide_ts,
            );
            let _ = ctx.cache.borrow_mut().add_quote(wide_quote);

            // Release SQLite lock so commit completes and post-SQLite continuation re-validates.
            lock_conn.execute_batch("ROLLBACK;").unwrap();
            drop(lock_conn);

            timeout(Duration::from_secs(5), async {
                loop {
                    let p = mgr
                        .query_parents(Some("BTC"))
                        .unwrap()
                        .into_iter()
                        .find(|p| p.parent_id == parent_id)
                        .unwrap();
                    if p.last_error
                        .as_deref()
                        .is_some_and(|e| e.contains("reason=wide_spread"))
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("slice 2 must be denied post-SQLite with reason=wide_spread");

            assert_eq!(
                state_run.next_oid.load(Ordering::SeqCst),
                oid_after_slice1,
                "ZERO venue submits allowed for slice 2 after book turned wide during SQLite wait"
            );
            assert!(
                state_run.open_orders.lock().unwrap().is_empty(),
                "no new open order may exist on venue"
            );

            mgr.shutdown().await;
            Ok(())
        })
        .await
        .unwrap();

        http_srv.abort();
        ws_srv.abort();
    }));
}
