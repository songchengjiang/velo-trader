//! Stage 06 integration test suite (`step_06`):
//! Crash-recoverable `nuke --all`, `EmergencyStopParticipant`, external-order isolation,
//! partial reduce-only fill handling, real subprocess crash/restart continuation, and
//! controlled restore (`owner_epoch` / `restored_requires_reconcile`) interaction with
//! the emergency nuke latch.

use std::{
    collections::{BTreeMap, HashSet},
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use nautilus_model::{
    enums::TradingState,
    identifiers::{AccountId, InstrumentId, TraderId},
    types::Money,
};
use rusqlite::{Connection, OpenFlags};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Notify,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::{
    data_dir::intent_db_path_in,
    dsl::compile as parse_command,
    protocol::{Environment, ExchangeResult, NukeReport, NukeScope, NukeTaskState},
};
use velo_storage::{PersistedNukeTask, VeloIntentDatabase};
use velo_venues::{VenueCredentials, VenueEnvironment, VenueLiveOptions, VenueRegistry};
use velod::{
    live_host::{LiveNodeContext, LiveNodeHost, LiveNodeHostConfig},
    nuke_manager::{EmergencyFreezeSummary, EmergencyStopParticipant},
};

const TEST_PRIVATE_KEY: &str = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TEST_ACCOUNT_ADDR: &str = "0x0000000000000000000000000000000000000001";

static NEXT_NS: AtomicUsize = AtomicUsize::new(0);
static LIVE_NODE_LOCK: Mutex<()> = Mutex::new(());

fn next_namespace(prefix: &str) -> String {
    format!(
        "step06-{prefix}-{}-{}",
        std::process::id(),
        NEXT_NS.fetch_add(1, Ordering::Relaxed)
    )
}

fn velod_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_velod"))
}

fn velo_bin() -> PathBuf {
    let name = format!("velo{}", std::env::consts::EXE_SUFFIX);
    let executable = std::env::var_os("VELO_TEST_CLI")
        .map(PathBuf::from)
        .unwrap_or_else(|| velod_bin().with_file_name(name));
    assert!(
        executable.is_file(),
        "build velo-cli before running step_06 tests: expected {}",
        executable.display()
    );
    executable
}

fn test_credentials() -> VenueCredentials {
    VenueCredentials {
        api_key: None,
        api_secret: TEST_PRIVATE_KEY.to_owned(),
        account_address: Some(TEST_ACCOUNT_ADDR.to_owned()),
        vault_address: None,
    }
}

/// Mock `EmergencyStopParticipant` verifying freeze-before-cancel ordering and reporting.
struct MockStrategyParticipant {
    name: &'static str,
    active_run_ids: Vec<String>,
    frozen_calls: AtomicUsize,
}

impl MockStrategyParticipant {
    fn new(name: &'static str, active_run_ids: Vec<String>) -> Self {
        Self {
            name,
            active_run_ids,
            frozen_calls: AtomicUsize::new(0),
        }
    }

    fn call_count(&self) -> usize {
        self.frozen_calls.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait(?Send)]
impl EmergencyStopParticipant for MockStrategyParticipant {
    fn participant_name(&self) -> &'static str {
        self.name
    }

    async fn freeze_and_cancel_pending(&self) -> EmergencyFreezeSummary {
        self.frozen_calls.fetch_add(1, Ordering::SeqCst);
        EmergencyFreezeSummary {
            participant: self.name.to_owned(),
            frozen_count: self.active_run_ids.len(),
            canceled_pending_count: 1,
            frozen_ids: self.active_run_ids.clone(),
            errors: Vec::new(),
        }
    }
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
    /// If set, canceling an order with this `cloid` (or any order when `None`) emits a
    /// mid-cancel partial fill of the given quantity BEFORE sending the terminal cancel update.
    mid_cancel_partial_fill_qty: Mutex<Option<Decimal>>,
    /// If set, the next IOC order fills only this quantity and cancels the remainder.
    partial_fill_ioc_qty: Mutex<Option<Decimal>>,
    /// If true, holds incoming `cancel`/`cancelByCloid` actions BEFORE mutating `open_orders`
    /// so tests can hard-kill a real `velod` subprocess mid-nuke.
    hold_cancel_before_apply: AtomicBool,
    cancel_arrived: Notify,
    /// Number of upcoming `twapHistory` HTTP queries that should fail (simulating outage
    /// during post-restore reconciliation or nuke TWAP checks).
    fail_twap_history_times: AtomicU64,
    /// Number of upcoming `clearinghouseState` HTTP queries that should fail (simulating outage
    /// during nuke position verification).
    fail_clearinghouse_times: AtomicU64,
    /// Number of upcoming `frontendOpenOrders`/`openOrders` HTTP queries that should fail.
    fail_open_orders_times: AtomicU64,
    /// Venue order IDs for which cancel requests should be rejected (leaving the order open).
    reject_cancel_oids: Mutex<HashSet<u64>>,
    /// Mock `twapHistory` entries returned by the HTTP server.
    active_twaps: Mutex<Vec<Value>>,
    /// If true, `twapCancel` acknowledges success without transitioning mock TWAPs out of
    /// `activated` (testing Phase 6 authoritative active-TWAP verification).
    keep_twap_activated_on_cancel: AtomicBool,
}

impl MockVenueState {
    fn new(initial_btc_szi: Decimal) -> Arc<Self> {
        let mut positions = BTreeMap::new();
        if !initial_btc_szi.is_zero() {
            positions.insert("BTC".to_owned(), initial_btc_szi);
        }
        Arc::new(Self {
            next_oid: AtomicU64::new(91_000),
            next_tid: AtomicU64::new(500_000),
            open_orders: Mutex::new(Vec::new()),
            positions: Mutex::new(positions),
            received_actions: Mutex::new(Vec::new()),
            mid_cancel_partial_fill_qty: Mutex::new(None),
            partial_fill_ioc_qty: Mutex::new(None),
            hold_cancel_before_apply: AtomicBool::new(false),
            cancel_arrived: Notify::new(),
            fail_twap_history_times: AtomicU64::new(0),
            fail_clearinghouse_times: AtomicU64::new(0),
            fail_open_orders_times: AtomicU64::new(0),
            reject_cancel_oids: Mutex::new(HashSet::new()),
            active_twaps: Mutex::new(Vec::new()),
            keep_twap_activated_on_cancel: AtomicBool::new(false),
        })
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

    fn set_coin_szi(&self, coin: &str, qty: Decimal) {
        let mut positions = self.positions.lock().unwrap();
        if qty.is_zero() {
            positions.remove(coin);
        } else {
            positions.insert(coin.to_owned(), qty);
        }
    }

    fn current_szi(&self) -> Decimal {
        self.coin_szi("BTC")
    }

    fn actions(&self) -> Vec<Value> {
        self.received_actions.lock().unwrap().clone()
    }

    fn open_order_count(&self) -> usize {
        self.open_orders.lock().unwrap().len()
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
                    "metaAndAssetCtxs" => json!([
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
                                "impactPxs": ["49999.0", "50001.0"]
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
                                "impactPxs": ["2999.0", "3001.0"]
                            }
                        ]
                    ]),
                    "spotMeta" => json!({
                        "tokens": [
                            { "name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0x00000000000000000000000000000000", "isCanonical": true }
                        ],
                        "universe": []
                    }),
                    "perpDexs" => json!([null]),
                    "clearinghouseState" => {
                        let should_fail = state
                            .fail_clearinghouse_times
                            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                if v > 0 { Some(v - 1) } else { None }
                            })
                            .is_ok();
                        if should_fail {
                            json!({ "error": "simulated clearinghouseState outage" })
                        } else {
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
                                "time": 1_700_000_000_000u64,
                                "withdrawable": "100000.0"
                            })
                        }
                    }
                    "frontendOpenOrders" | "openOrders" => {
                        let should_fail = state
                            .fail_open_orders_times
                            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                if v > 0 { Some(v - 1) } else { None }
                            })
                            .is_ok();
                        if should_fail {
                            json!({ "error": "simulated frontendOpenOrders outage" })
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
                                        "timestamp": 1_700_000_000_000u64,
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
                    "spotClearinghouseState" => json!({ "balances": [] }),
                    "userAbstraction" => json!("disabled"),
                    "userFills" | "userFillsByTime" | "historicalOrders" | "userFunding" => {
                        json!([])
                    }
                    "twapHistory" => {
                        let should_fail = state
                            .fail_twap_history_times
                            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                if v > 0 { Some(v - 1) } else { None }
                            })
                            .is_ok();
                        if should_fail {
                            json!({ "error": "simulated twapHistory outage" })
                        } else {
                            Value::Array(state.active_twaps.lock().unwrap().clone())
                        }
                    }
                    "l2Book" => {
                        let coin = req_json
                            .get("coin")
                            .and_then(Value::as_str)
                            .unwrap_or("BTC");
                        let (bid, ask) = if coin == "ETH" {
                            ("2999.0", "3001.0")
                        } else {
                            ("49999.0", "50001.0")
                        };
                        json!({
                            "coin": coin,
                            "time": std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap()
                                .as_millis() as u64,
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

                            if matches!(action_type, "cancel" | "cancelByCloid")
                                && state.hold_cancel_before_apply.load(Ordering::SeqCst)
                            {
                                state.cancel_arrived.notify_waiters();
                                // Park without applying the cancel until the killed daemon
                                // closes the WebSocket connection.
                                while let Some(Ok(_)) = ws.next().await {}
                                break;
                            }

                            let mut ws_pushes: Vec<Value> = Vec::new();
                            let response_payload = match action_type {
                                "order" => {
                                    let orders = action
                                        .get("orders")
                                        .and_then(Value::as_array)
                                        .cloned()
                                        .unwrap_or_default();
                                    let mut statuses = Vec::with_capacity(orders.len());
                                    let mut updates = Vec::with_capacity(orders.len());
                                    for o in &orders {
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
                                            .unwrap_or(if coin == "ETH" {
                                                "3000.0"
                                            } else {
                                                "50000.0"
                                            })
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

                                        let partial_ioc_qty = if is_ioc {
                                            state.partial_fill_ioc_qty.lock().unwrap().take()
                                        } else {
                                            None
                                        };
                                        if let Some(fill_qty) = partial_ioc_qty {
                                            let rem_qty = (sz_dec - fill_qty).max(Decimal::ZERO);
                                            let fill_str = fill_qty.normalize().to_string();
                                            let rem_str = rem_qty.normalize().to_string();
                                            let tid =
                                                state.next_tid.fetch_add(1, Ordering::Relaxed);
                                            let start_pos =
                                                state.coin_szi(coin).normalize().to_string();
                                            state.apply_fill(coin, side_str, fill_qty);

                                            let mut filled = json!({
                                                "totalSz": fill_str,
                                                "avgPx": limit_px,
                                                "oid": oid,
                                            });
                                            if let Some(ref c) = cloid {
                                                filled["cloid"] = json!(c);
                                            }
                                            statuses.push(json!({ "filled": filled }));

                                            let mut fill_obj = json!({
                                                "coin": coin,
                                                "px": limit_px,
                                                "sz": fill_str,
                                                "side": side_str,
                                                "time": 1_700_000_000_010u64,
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

                                            let mut cancel_order_obj = json!({
                                                "coin": coin,
                                                "side": side_str,
                                                "limitPx": limit_px,
                                                "sz": rem_str,
                                                "oid": oid,
                                                "timestamp": 1_700_000_000_011u64,
                                                "origSz": sz,
                                            });
                                            if let Some(ref c) = cloid {
                                                cancel_order_obj["cloid"] = json!(c);
                                            }
                                            updates.push(json!({
                                                "order": cancel_order_obj,
                                                "status": "canceled",
                                                "statusTimestamp": 1_700_000_000_011u64
                                            }));
                                            continue;
                                        }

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
                                            "timestamp": 1_700_000_000_000u64,
                                            "origSz": sz,
                                        });
                                        if let Some(ref c) = cloid {
                                            order_obj["cloid"] = json!(c);
                                        }
                                        updates.push(json!({
                                            "order": order_obj,
                                            "status": "open",
                                            "statusTimestamp": 1_700_000_000_000u64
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
                                        if state
                                            .reject_cancel_oids
                                            .lock()
                                            .unwrap()
                                            .contains(&orders[index].oid)
                                        {
                                            statuses.push(json!({
                                                "error": "simulated cancel rejection"
                                            }));
                                            continue;
                                        }
                                        let canceled = orders.remove(index);
                                        statuses.push(json!("success"));

                                        let orig_sz_dec = Decimal::from_str_exact(&canceled.sz)
                                            .unwrap_or(Decimal::ZERO);
                                        let mut rem_sz_str = canceled.sz.clone();

                                        // Simulate a mid-cancel partial fill arriving right before
                                        // the terminal canceled event!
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
                                            ws_pushes.push(json!({
                                                "channel": "userEvents",
                                                "data": { "fills": [fill_obj] }
                                            }));
                                        }

                                        updates.push(json!({
                                            "order": {
                                                "coin": canceled.coin,
                                                "side": canceled.side,
                                                "limitPx": canceled.limit_px,
                                                "sz": rem_sz_str,
                                                "oid": canceled.oid,
                                                "cloid": canceled.cloid,
                                                "origSz": canceled.sz,
                                                "timestamp": 1_700_000_000_051u64
                                            },
                                            "status": "canceled",
                                            "statusTimestamp": 1_700_000_000_051u64
                                        }));
                                    }
                                    if !updates.is_empty() {
                                        ws_pushes.push(
                                            json!({ "channel": "orderUpdates", "data": updates }),
                                        );
                                    }
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "cancel",
                                            "data": { "statuses": statuses }
                                        }
                                    })
                                }
                                "twapCancel" => {
                                    let twap_id = action.get("t").and_then(Value::as_u64);
                                    if !state.keep_twap_activated_on_cancel.load(Ordering::SeqCst)
                                        && let Some(id) = twap_id
                                    {
                                        let mut twaps = state.active_twaps.lock().unwrap();
                                        for row in twaps.iter_mut() {
                                            if row.get("twapId").and_then(Value::as_u64) == Some(id)
                                            {
                                                row["status"] = json!({ "status": "terminated" });
                                            }
                                        }
                                    }
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "twapCancel",
                                            "data": { "status": "success" }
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

fn run_with_mock_venue<F, Fut>(state: Arc<MockVenueState>, db_path: PathBuf, body: F)
where
    F: FnOnce(LiveNodeContext, Arc<MockVenueState>) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let _serial = LIVE_NODE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    rt.block_on(local.run_until(async move {
        let (http_addr, http_handle) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_handle) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let venue = registry.default_venue();
        let account_id = AccountId::from(format!("{venue}-001").as_str());
        let cfg = LiveNodeHostConfig {
            trader_id: TraderId::from("TRADER-STEP06"),
            venue,
            venue_env: VenueEnvironment::Testnet,
            account_id,
            credentials: Some(test_credentials()),
            live_options: VenueLiveOptions {
                environment: VenueEnvironment::Testnet,
                account_id: Some(account_id),
                connect_execution: true,
                base_url_http: Some(format!("http://{http_addr}")),
                base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                ..VenueLiveOptions::default()
            },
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
        };
        let host = LiveNodeHost::build(&registry, cfg).expect("build LiveNodeHost");
        let state_inner = Arc::clone(&state);
        host.run_hosted(|ctx| async move {
            ctx.wait_until_running(Duration::from_secs(15)).await?;
            // Wait until the startup watcher opens `recovery_gate` (post-reconciliation).
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while let Some(gate) = &ctx.recovery_gate {
                if gate.state().ready {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for recovery_gate to open"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            body(ctx, state_inner).await;
            Ok(())
        })
        .await
        .expect("run_hosted failed");

        http_handle.abort();
        ws_handle.abort();
    }));
}

async fn wait_for_position_qty(ctx: &LiveNodeContext, expected_abs_qty: Decimal) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let qty: Decimal = {
            let cache = ctx.cache.borrow();
            cache
                .positions_open(None, None, None, None, None)
                .into_iter()
                .map(|p| p.quantity.as_decimal().abs())
                .fold(Decimal::ZERO, |a, b| a + b)
        };
        if qty == expected_abs_qty {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Cache open position qty == {expected_abs_qty}, observed {qty}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Scenario 1: Full `nuke --all` lifecycle:
/// - Part A: Mock venue with active strategy participant + open position `0.004` + resting
///   order `0.006` that receives a `0.001` mid-cancel partial fill -> reconciles exact
///   post-cancel net qty (`0.005`), closes `0.005` reduce-only, reaches `CompletedLatched`,
///   blocks opening orders until explicit `resume`, then allows opening after `resume`.
/// - Part B: Native simulated paper node (`LiveNodeHost::build_paper`) full `nuke --all`
///   lifecycle with participant freeze, order cancel, position close, latch, and resume.
#[test]
fn scenario_1_full_nuke_lifecycle_mid_cancel_fill_and_paper_node() {
    // Part A: Live-like node with deterministic mid-cancel partial fill reconciliation.
    {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("scenario1.sqlite3");
        let state = MockVenueState::new(Decimal::ZERO);

        run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
            let participant = Rc::new(MockStrategyParticipant::new(
                "strategy_supervisor",
                vec!["strat-run-btc-1".into()],
            ));
            let weak: std::rc::Weak<dyn EmergencyStopParticipant> =
                Rc::downgrade(&participant) as std::rc::Weak<dyn EmergencyStopParticipant>;
            ctx.register_emergency_participant(weak);

            // 1. Open 0.004 BTC long (market IOC fill).
            let open_cmd = parse_command("buy 0.004").unwrap();
            ctx.execute_manual_command(&open_cmd, Some("BTC"))
                .await
                .expect("open 0.004 BTC");
            wait_for_position_qty(&ctx, Decimal::new(4, 3)).await;

            // 2. Place a resting Velo limit buy 0.006 BTC @ 49000.
            let limit_cmd = parse_command("limit buy 0.006 at 49000").unwrap();
            ctx.execute_manual_command(&limit_cmd, Some("BTC"))
                .await
                .expect("resting limit buy");
            assert_eq!(state.open_order_count(), 1);

            // Configure mock venue to emit a 0.001 BTC mid-cancel partial fill right before
            // canceling the remaining 0.005 BTC!
            *state.mid_cancel_partial_fill_qty.lock().unwrap() = Some(Decimal::new(1, 3));

            // 3. Execute `nuke --all`.
            let nuke_cmd = parse_command("nuke --all").unwrap();
            let nuke_res = ctx
                .execute_manual_command(&nuke_cmd, None)
                .await
                .expect("nuke --all must succeed");
            let Some(ExchangeResult::Nuke(report)) = nuke_res.exchange else {
                panic!("expected ExchangeResult::Nuke, got {:?}", nuke_res.exchange);
            };

            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert!(report.latched);
            assert!(!report.force_close_all);
            assert!(report.verified_at_ms.is_some());
            assert!(report.residual_positions.is_empty(), "{report:?}");
            assert!(report.external_orders_untouched.is_empty(), "{report:?}");
            assert!(report.pending_intents.is_empty(), "{report:?}");
            assert!(report.failure_reasons.is_empty(), "{report:?}");

            // Participant frozen.
            assert_eq!(participant.call_count(), 1);
            assert_eq!(report.frozen_participants.len(), 1);
            assert_eq!(report.frozen_participants[0].frozen_count, 1);
            assert_eq!(
                report.frozen_participants[0].frozen_ids,
                vec!["strat-run-btc-1".to_owned()]
            );

            // Canceled order + mid-cancel partial fill reconciled.
            assert_eq!(report.canceled_orders.len(), 1, "{report:?}");
            assert_eq!(report.canceled_orders[0].filled_qty, Decimal::new(1, 3));
            assert!(
                report
                    .reconciled_fills
                    .iter()
                    .any(|f| f.filled_qty == Decimal::new(1, 3)),
                "mid-cancel partial fill 0.001 must appear in reconciled_fills: {:?}",
                report.reconciled_fills
            );

            // Reduce-only close sized to EXACT post-cancel net qty 0.005 (0.004 + 0.001)!
            assert_eq!(report.close_attempts.len(), 1, "{report:?}");
            assert_eq!(report.close_attempts[0].side, "SELL");
            assert_eq!(report.close_attempts[0].requested_qty, Decimal::new(5, 3));
            assert_eq!(report.close_attempts[0].filled_qty, Decimal::new(5, 3));

            // Venue and Cache are flat with 0 open orders.
            assert_eq!(state.current_szi(), Decimal::ZERO);
            assert_eq!(state.open_order_count(), 0);
            wait_for_position_qty(&ctx, Decimal::ZERO).await;

            // Latch enforced: RiskEngine::Reducing, opening_gate closed, query status reflects nuke.
            assert_eq!(
                ctx.risk_engine.borrow().trading_state(),
                TradingState::Reducing
            );
            assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
            let status = ctx.recovery_status();
            let nuke_summary = status
                .nuke_task
                .expect("query status must expose nuke_task");
            assert_eq!(nuke_summary.state, NukeTaskState::CompletedLatched);
            assert!(nuke_summary.latched);

            // Opening order MUST be rejected while latched.
            let blocked_open = parse_command("limit buy 0.002 at 48000").unwrap();
            let err = ctx
                .execute_manual_command(&blocked_open, Some("BTC"))
                .await
                .expect_err("opening order must be rejected while nuke-latched");
            assert_eq!(err.code, "risk_paused");

            // Explicit `resume` clears latch and allows new opening orders.
            let resume_cmd = parse_command("resume").unwrap();
            ctx.execute_manual_command(&resume_cmd, None)
                .await
                .expect("explicit resume after CompletedLatched");
            assert_eq!(
                ctx.risk_engine.borrow().trading_state(),
                TradingState::Active
            );
            assert!(ctx.opening_gate.as_ref().unwrap().state().ready);

            ctx.execute_manual_command(&blocked_open, Some("BTC"))
                .await
                .expect("opening order must succeed after explicit resume");
            assert_eq!(state.open_order_count(), 1);
        });
    }

    // Part B: Simulated paper node (`LiveNodeHost::build_paper`) full `nuke --all` lifecycle.
    {
        let _serial = LIVE_NODE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let host = LiveNodeHost::build_paper(
                &registry,
                TraderId::from("TRADER-STEP06-PAPER"),
                venue,
                Money::from("100000 USDC"),
                true,
                None,
                None,
                None,
            )
            .expect("build paper host");
            host.run_hosted(|ctx| async move {
                ctx.wait_until_running(Duration::from_secs(10)).await?;
                let participant = Rc::new(MockStrategyParticipant::new(
                    "strategy_supervisor",
                    vec!["paper-strat-1".into()],
                ));
                let weak: std::rc::Weak<dyn EmergencyStopParticipant> =
                    Rc::downgrade(&participant) as std::rc::Weak<dyn EmergencyStopParticipant>;
                ctx.register_emergency_participant(weak);

                // Open a paper position and place a resting paper limit order.
                let buy_cmd = parse_command("buy 0.01").unwrap();
                ctx.execute_manual_command(&buy_cmd, Some("BTC"))
                    .await
                    .expect("paper market buy");
                wait_for_position_qty(&ctx, Decimal::new(1, 2)).await;

                let resting_cmd = parse_command("limit buy 0.01 at 45000").unwrap();
                ctx.execute_manual_command(&resting_cmd, Some("BTC"))
                    .await
                    .expect("paper resting limit");

                let nuke_cmd = parse_command("nuke --all").unwrap();
                let res = ctx
                    .execute_manual_command(&nuke_cmd, None)
                    .await
                    .expect("paper nuke --all");
                let Some(ExchangeResult::Nuke(report)) = res.exchange else {
                    panic!("expected Nuke report in paper mode");
                };
                assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
                assert!(report.latched);
                assert_eq!(participant.call_count(), 1);
                assert_eq!(report.canceled_orders.len(), 1);
                assert_eq!(report.close_attempts.len(), 1);
                assert_eq!(report.close_attempts[0].requested_qty, Decimal::new(1, 2));
                assert_eq!(report.close_attempts[0].filled_qty, Decimal::new(1, 2));
                assert!(report.residual_positions.is_empty());
                wait_for_position_qty(&ctx, Decimal::ZERO).await;

                // Opening blocked until explicit resume.
                let err = ctx
                    .execute_manual_command(&resting_cmd, Some("BTC"))
                    .await
                    .expect_err("paper opening must be blocked while latched");
                assert_eq!(err.code, "risk_paused");

                ctx.execute_manual_command(&parse_command("resume").unwrap(), None)
                    .await
                    .expect("paper resume");
                ctx.execute_manual_command(&resting_cmd, Some("BTC"))
                    .await
                    .expect("paper opening allowed after resume");
                Ok(())
            })
            .await
            .expect("paper run_hosted");
        }));
    }
}

/// Scenario 2: Conservative external-order & unattributed-position isolation:
/// - Account has 1 Velo order + 1 external order (no Velo cloid) + 0.020 BTC unattributed
///   external position.
/// - Default `nuke --all` cancels ONLY the Velo order (0 cancels on external, 0 blind close
///   orders), persists `HaltedForManualReview`, and stays latched across restart without
///   auto-closing.
/// - Explicit `nuke --all --force-close-all` then cancels the external order, closes the
///   position, and reaches `CompletedLatched`.
#[test]
fn scenario_2_conservative_external_order_isolation_and_force_close_all() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("scenario2.sqlite3");
    let external_oid = 777_001u64;
    let state = MockVenueState::new(Decimal::new(20, 3)); // 0.020 BTC unattributed external position

    // Session 1: Place 1 Velo order, then add an external venue order alongside the unattributed
    // position (Pillar 2 blocks new opening orders if an orphan already exists at startup), then
    // run conservative `nuke --all`.
    run_with_mock_venue(
        Arc::clone(&state),
        db_path.clone(),
        |ctx, state| async move {
            let velo_limit = parse_command("limit buy 0.005 at 48000").unwrap();
            ctx.execute_manual_command(&velo_limit, Some("BTC"))
                .await
                .expect("place Velo limit order");
            state.open_orders.lock().unwrap().push(MockOpenOrder {
                oid: external_oid,
                cloid: None,
                coin: "BTC".into(),
                side: "A".into(),
                limit_px: "55000.0".into(),
                sz: "0.015".into(),
            });
            assert_eq!(state.open_order_count(), 2);

            let before_actions = state.actions().len();
            let nuke_cmd = parse_command("nuke --all").unwrap();
            let res = ctx
                .execute_manual_command(&nuke_cmd, None)
                .await
                .expect("conservative nuke --all");
            let Some(ExchangeResult::Nuke(report)) = res.exchange else {
                panic!("expected Nuke report");
            };

            assert_eq!(
                report.state,
                NukeTaskState::HaltedForManualReview,
                "{report:?}"
            );
            assert!(report.latched);
            assert!(!report.force_close_all);
            assert!(report.verified_at_ms.is_none());

            // ONLY Velo order canceled; external order untouched; ZERO blind close orders sent!
            assert_eq!(report.canceled_orders.len(), 1, "{report:?}");
            assert_eq!(report.external_orders_untouched.len(), 1, "{report:?}");
            assert_eq!(
                report.external_orders_untouched[0]
                    .venue_order_id
                    .as_deref(),
                Some("777001")
            );
            assert!(report.close_attempts.is_empty(), "{report:?}");
            assert_eq!(report.residual_positions.len(), 1, "{report:?}");
            assert_eq!(report.residual_positions[0].quantity, Decimal::new(20, 3));
            assert!(report.residual_positions[0].unattributed);
            assert!(!report.failure_reasons.is_empty());

            // Verify on wire: 0 cancels targeting external_oid, 0 order actions during nuke!
            let nuke_actions = &state.actions()[before_actions..];
            for act in nuke_actions {
                let ty = act.get("type").and_then(Value::as_str).unwrap_or("");
                assert_ne!(
                    ty, "order",
                    "conservative nuke MUST NOT send blind close orders: {act}"
                );
                if matches!(ty, "cancel" | "cancelByCloid")
                    && let Some(cancels) = act.get("cancels").and_then(Value::as_array)
                {
                    for c in cancels {
                        assert_ne!(
                            c.get("o").and_then(Value::as_u64),
                            Some(external_oid),
                            "conservative nuke MUST NOT cancel external order {external_oid}"
                        );
                    }
                }
            }
            assert_eq!(state.open_order_count(), 1);
            assert_eq!(state.current_szi(), Decimal::new(20, 3));
        },
    );

    // Session 2: Restart against the SAME SQLite DB & Mock Venue -> must stay latched in
    // `HaltedForManualReview` with ZERO auto-close orders, then clear everything via explicit
    // `nuke --all --force-close-all`.
    let actions_before_restart = state.actions().len();
    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        // Give startup watcher a beat to run `recover_nuke_task_on_startup`.
        tokio::time::sleep(Duration::from_millis(150)).await;

        assert!(ctx.risk_gate.settings().paused);
        assert_eq!(
            ctx.risk_engine.borrow().trading_state(),
            TradingState::Reducing
        );
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(
            state.actions().len(),
            actions_before_restart,
            "restart in HaltedForManualReview must NOT send blind cancel/close actions"
        );
        assert_eq!(state.open_order_count(), 1);
        assert_eq!(state.current_szi(), Decimal::new(20, 3));

        let status = ctx.recovery_status();
        let summary = status
            .nuke_task
            .expect("query status must surface HaltedForManualReview across restart");
        assert_eq!(summary.state, NukeTaskState::HaltedForManualReview);
        assert!(summary.latched);
        assert_eq!(summary.external_order_count, 1);
        assert_eq!(summary.residual_position_count, 1);

        // Opening orders remain blocked across restart.
        let blocked = ctx
            .execute_manual_command(&parse_command("buy 0.001").unwrap(), Some("BTC"))
            .await
            .expect_err("opening must stay blocked after restart");
        assert_eq!(blocked.code, "risk_paused");

        // Now run explicit `nuke --all --force-close-all`.
        let force_cmd = parse_command("nuke --all --force-close-all").unwrap();
        let res = ctx
            .execute_manual_command(&force_cmd, None)
            .await
            .expect("force-close-all nuke");
        let Some(ExchangeResult::Nuke(report)) = res.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
        assert!(report.force_close_all);
        assert!(report.latched);
        assert!(report.external_orders_untouched.is_empty(), "{report:?}");
        assert!(report.residual_positions.is_empty(), "{report:?}");
        assert_eq!(report.canceled_orders.len(), 1, "{report:?}");
        assert_eq!(report.close_attempts.len(), 1, "{report:?}");
        assert_eq!(report.close_attempts[0].requested_qty, Decimal::new(20, 3));
        assert_eq!(report.close_attempts[0].filled_qty, Decimal::new(20, 3));

        assert_eq!(state.open_order_count(), 0);
        assert_eq!(state.current_szi(), Decimal::ZERO);
        assert_eq!(
            ctx.recovery_status().nuke_task.unwrap().state,
            NukeTaskState::CompletedLatched
        );
    });
}

struct VelodChild {
    child: Child,
}

impl VelodChild {
    fn spawn(
        data_dir: &Path,
        cwd: &Path,
        namespace: &str,
        http_addr: SocketAddr,
        ws_addr: SocketAddr,
    ) -> Self {
        let mut child = Command::new(velod_bin())
            .args(["--environment", "testnet"])
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("VELO_DATA_DIR", data_dir)
            .env("VELO_IPC_NAMESPACE", namespace)
            .env("VELO_TESTNET_HTTP_URL", format!("http://{http_addr}"))
            .env("VELO_TESTNET_WS_URL", format!("ws://{ws_addr}/ws"))
            .env("HYPERLIQUID_TESTNET_PK", TEST_PRIVATE_KEY)
            .env("HYPERLIQUID_ACCOUNT_ADDRESS", TEST_ACCOUNT_ADDR)
            .spawn()
            .expect("spawn velod subprocess");

        let stdout = child.stdout.take().expect("velod stdout");
        let (ro_tx, ro_rx) = std::sync::mpsc::channel();
        let (exec_tx, exec_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let reader = BufReader::new(stdout);
            let mut ro_notified = false;
            let mut exec_notified = false;
            for line in reader.lines().map_while(Result::ok) {
                if !ro_notified && line.contains("\"process_ready\"") {
                    ro_notified = true;
                    let _ = ro_tx.send(Ok(()));
                }
                if !exec_notified && line.contains("testnet_execution_ready") {
                    exec_notified = true;
                    let _ = exec_tx.send(Ok(()));
                }
            }
            if !ro_notified {
                let _ = ro_tx.send(Err("velod stdout closed before process_ready".to_owned()));
            }
            if !exec_notified {
                let _ = exec_tx.send(Err(
                    "velod stdout closed before testnet_execution_ready".to_owned()
                ));
            }
        });

        match ro_rx.recv_timeout(Duration::from_secs(20)) {
            Ok(Ok(())) => {}
            other => {
                let _ = child.kill();
                let out = child.wait_with_output().ok();
                let stderr = out
                    .as_ref()
                    .map(|o| String::from_utf8_lossy(&o.stderr).into_owned())
                    .unwrap_or_default();
                panic!(
                    "velod subprocess did not become read-only ready ({other:?}); stderr:\n{stderr}"
                );
            }
        }

        let connect_out = run_velo_cli(
            data_dir,
            namespace,
            &["start", "--environment", "testnet", "--connect", "-d"],
        );
        if !connect_out.status.success() {
            let _ = child.kill();
            let out = child.wait_with_output().ok();
            let stderr = out
                .as_ref()
                .map(|o| String::from_utf8_lossy(&o.stderr).into_owned())
                .unwrap_or_default();
            panic!(
                "velo start --environment testnet --connect -d failed: stdout={} stderr={} velod_stderr:\n{stderr}",
                String::from_utf8_lossy(&connect_out.stdout),
                String::from_utf8_lossy(&connect_out.stderr),
            );
        }

        match exec_rx.recv_timeout(Duration::from_secs(20)) {
            Ok(Ok(())) => Self { child },
            other => {
                let _ = child.kill();
                let out = child.wait_with_output().ok();
                let stderr = out
                    .as_ref()
                    .map(|o| String::from_utf8_lossy(&o.stderr).into_owned())
                    .unwrap_or_default();
                panic!(
                    "velod subprocess did not emit testnet_execution_ready ({other:?}); stderr:\n{stderr}"
                );
            }
        }
    }

    fn kill_hard(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for VelodChild {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn run_velo_cli(data_dir: &Path, namespace: &str, args: &[&str]) -> std::process::Output {
    Command::new(velo_bin())
        .env("VELO_DATA_DIR", data_dir)
        .env("VELO_IPC_NAMESPACE", namespace)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("run velo CLI")
}

/// Scenario 3: Real `velod` subprocess crash/restart continuation:
/// - Subprocess #1 opens a Velo position (`0.010` BTC) and places a resting Velo limit order.
/// - Mock Venue holds the cancel reply; `nuke --all` begins and persists `paused = 1` +
///   `nuke_tasks.state = 'canceling'` to SQLite WAL, then subprocess #1 is hard-killed (`kill()`).
/// - Subprocess #2 restarts against the EXACT SAME SQLite DB & Mock Venue, keeps the account
///   latched, automatically resumes and finishes the incomplete nuke task (`CompletedLatched`),
///   continues rejecting opening orders until explicit `resume`, and allows opening after `resume`.
#[test]
fn scenario_3_real_subprocess_crash_restart_continuation() {
    let root = TempDir::new().unwrap();
    let data_dir = root.path().join("data");
    let cwd = root.path().join("cwd");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let ns = next_namespace("subproc");
    let db_path = intent_db_path_in(&data_dir, Environment::Testnet, Some(&ns)).unwrap();

    let state = MockVenueState::new(Decimal::ZERO);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let (http_addr, ws_addr, _handles) = rt.block_on(async {
        let (h_addr, h_handle) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (w_addr, w_handle) = spawn_mock_ws_server(Arc::clone(&state)).await;
        (h_addr, w_addr, (h_handle, w_handle))
    });

    // 1. Spawn real velod subprocess #1.
    let mut daemon1 = VelodChild::spawn(&data_dir, &cwd, &ns, http_addr, ws_addr);

    // Submit a Velo market buy 0.010 BTC and a resting Velo limit buy 0.005 @ 48000 via `velo` CLI.
    let buy_out = run_velo_cli(
        &data_dir,
        &ns,
        &[
            "--environment",
            "testnet",
            "--instrument",
            "BTC",
            "buy",
            "0.010",
        ],
    );
    assert!(
        buy_out.status.success(),
        "buy 0.010 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&buy_out.stdout),
        String::from_utf8_lossy(&buy_out.stderr)
    );
    assert_eq!(state.current_szi(), Decimal::new(10, 3));

    let lmt_out = run_velo_cli(
        &data_dir,
        &ns,
        &[
            "--environment",
            "testnet",
            "--instrument",
            "BTC",
            "limit",
            "buy",
            "0.005",
            "at",
            "48000",
        ],
    );
    assert!(
        lmt_out.status.success(),
        "limit buy failed: stdout={} stderr={}",
        String::from_utf8_lossy(&lmt_out.stdout),
        String::from_utf8_lossy(&lmt_out.stderr)
    );
    assert_eq!(state.open_order_count(), 1);

    // 2. Hold the cancel reply on Mock Venue, invoke `nuke --all` in a background thread, wait
    //    until the cancel hits the venue (meaning `paused=1` and `nuke_tasks.state='canceling'`
    //    are durably committed in SQLite), and HARD-KILL velod subprocess #1!
    state.hold_cancel_before_apply.store(true, Ordering::SeqCst);
    let data_dir_nuke = data_dir.clone();
    let ns_nuke = ns.clone();
    let cli_nuke_handle = std::thread::spawn(move || {
        run_velo_cli(
            &data_dir_nuke,
            &ns_nuke,
            &[
                "--environment",
                "testnet",
                "nuke",
                "--all",
                "--force-close-all",
            ],
        )
    });

    rt.block_on(async {
        timeout(Duration::from_secs(15), state.cancel_arrived.notified())
            .await
            .expect("velod #1 must reach Canceling phase and send cancel to mock venue");
    });

    daemon1.kill_hard();
    let _ = cli_nuke_handle.join();
    state
        .hold_cancel_before_apply
        .store(false, Ordering::SeqCst);

    // Verify SQLite DB on disk persisted paused=1 and in-progress nuke_tasks row (`canceling`)
    // AND mock venue still has the open order + 0.010 BTC position!
    assert_eq!(state.open_order_count(), 1);
    assert_eq!(state.current_szi(), Decimal::new(10, 3));
    {
        let conn = Connection::open_with_flags(
            &db_path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .expect("open SQLite after crash");
        let paused: i64 = conn
            .query_row(
                "SELECT paused FROM account_risk_settings WHERE account_id = 'HYPERLIQUID-001'",
                [],
                |r| r.get(0),
            )
            .expect("paused row must exist after crash");
        assert_eq!(paused, 1);
        let task_state: String = conn
            .query_row(
                "SELECT state FROM nuke_tasks WHERE account_id = 'HYPERLIQUID-001' ORDER BY updated_at_ms DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .expect("nuke_tasks row must exist after crash");
        assert_eq!(task_state, "canceling");
    }

    // 3. Restart real velod subprocess #2 against the SAME SQLite DB & Mock Venue!
    let mut daemon2 = VelodChild::spawn(&data_dir, &cwd, &ns, http_addr, ws_addr);

    // Poll `velo --environment testnet query status` until startup crash-recovery completes the
    // interrupted nuke task to `Completed (Latched)`.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut final_status_text = String::new();
    loop {
        let out = run_velo_cli(
            &data_dir,
            &ns,
            &["--environment", "testnet", "query", "status"],
        );
        if out.status.success() {
            let text = String::from_utf8_lossy(&out.stdout).into_owned();
            if text.contains("Completed (Latched)") {
                final_status_text = text;
                break;
            }
            final_status_text = text;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for restarted velod #2 to complete resumed nuke task; last status:\n{final_status_text}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        final_status_text.contains("Nuke Latched"),
        "{final_status_text}"
    );
    assert_eq!(state.open_order_count(), 0);
    assert_eq!(state.current_szi(), Decimal::ZERO);

    // 4. Opening orders MUST remain rejected after crash-recovery completion until explicit `resume`.
    let blocked_out = run_velo_cli(
        &data_dir,
        &ns,
        &[
            "--environment",
            "testnet",
            "--instrument",
            "BTC",
            "buy",
            "0.002",
        ],
    );
    assert!(
        !blocked_out.status.success(),
        "opening order must stay rejected while latched after crash-restart: stdout={}",
        String::from_utf8_lossy(&blocked_out.stdout)
    );
    let blocked_err = String::from_utf8_lossy(&blocked_out.stderr);
    assert!(
        blocked_err.contains("risk_paused") || blocked_err.contains("paused"),
        "expected risk_paused rejection, got stderr:\n{blocked_err}"
    );

    // 5. Explicit `resume` clears latch and allows new opening orders.
    let resume_out = run_velo_cli(&data_dir, &ns, &["--environment", "testnet", "resume"]);
    assert!(
        resume_out.status.success(),
        "resume failed: stderr={}",
        String::from_utf8_lossy(&resume_out.stderr)
    );
    let after_resume = run_velo_cli(
        &data_dir,
        &ns,
        &[
            "--environment",
            "testnet",
            "--instrument",
            "BTC",
            "buy",
            "0.002",
        ],
    );
    assert!(
        after_resume.status.success(),
        "opening after resume failed: stderr={}",
        String::from_utf8_lossy(&after_resume.stderr)
    );
    assert_eq!(state.current_szi(), Decimal::new(2, 3));

    daemon2.kill_hard();
}

/// Scenario 4: Partial reduce-only fill leaving residual position:
/// - Account holds 0.005 BTC Velo-attributed long position.
/// - Mock Venue fills only 0.003 BTC of the 0.005 reduce-only IOC close and cancels 0.002 BTC.
/// - `NukeManager` MUST NOT claim `CompletedLatched`; reports `HaltedForManualReview` with
///   exact residual exposure (`0.002` BTC LONG) and keeps the account latched.
/// - Subsequent `nuke --all` closes the remaining 0.002 BTC and reaches `CompletedLatched`.
#[test]
fn scenario_4_partial_reduce_only_fill_reports_residual_and_stays_latched() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("scenario4.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        ctx.execute_manual_command(&parse_command("buy 0.005").unwrap(), Some("BTC"))
            .await
            .expect("open 0.005 BTC");
        wait_for_position_qty(&ctx, Decimal::new(5, 3)).await;

        // Configure Mock Venue so the reduce-only IOC close fills only 0.003 of 0.005!
        *state.partial_fill_ioc_qty.lock().unwrap() = Some(Decimal::new(3, 3));

        let res = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("nuke --all with partial fill");
        let Some(ExchangeResult::Nuke(report)) = res.exchange else {
            panic!("expected Nuke report");
        };

        assert_ne!(
            report.state,
            NukeTaskState::CompletedLatched,
            "partial reduce-only fill MUST NOT falsely report CompletedLatched: {report:?}"
        );
        assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
        assert!(report.latched);
        assert!(report.verified_at_ms.is_none());

        assert_eq!(report.close_attempts.len(), 1);
        assert_eq!(report.close_attempts[0].requested_qty, Decimal::new(5, 3));
        assert_eq!(report.close_attempts[0].filled_qty, Decimal::new(3, 3));

        assert_eq!(report.residual_positions.len(), 1, "{report:?}");
        assert_eq!(report.residual_positions[0].quantity, Decimal::new(2, 3));
        assert_eq!(report.residual_positions[0].side, "LONG");
        assert!(!report.failure_reasons.is_empty());
        assert_eq!(state.current_szi(), Decimal::new(2, 3));

        // Account remains latched -> opening order rejected.
        let err = ctx
            .execute_manual_command(&parse_command("buy 0.001").unwrap(), Some("BTC"))
            .await
            .expect_err("opening must stay blocked with residual exposure");
        assert_eq!(err.code, "risk_paused");

        // Second `nuke --all` with full liquidity closes the remaining 0.002 BTC cleanly.
        let res2 = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("second nuke --all");
        let Some(ExchangeResult::Nuke(report2)) = res2.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            report2.state,
            NukeTaskState::CompletedLatched,
            "{report2:?}"
        );
        assert!(report2.latched);
        assert!(report2.residual_positions.is_empty());
        assert_eq!(report2.close_attempts.len(), 1);
        assert_eq!(report2.close_attempts[0].requested_qty, Decimal::new(2, 3));
        assert_eq!(report2.close_attempts[0].filled_qty, Decimal::new(2, 3));
        assert_eq!(state.current_szi(), Decimal::ZERO);
    });
}

/// Scenario 5: Controlled restore + `owner_epoch` / `restored_requires_reconcile` interaction
/// with emergency nuke latch:
/// - Backup taken at `owner_epoch = 1`; controlled restore bumps `owner_epoch = 2` and sets
///   `restored_requires_reconcile = 1`.
/// - Stale epoch 1 fails validation (`stale_owner_epoch`).
/// - While post-restore reconciliation is failing/pending, `nuke --all` engages the fail-closed
///   nuke latch at `owner_epoch = 2`, and `resume` is strictly rejected (`reconciliation_required`).
/// - Once post-restore reconciliation succeeds and clears `restored_requires_reconcile = 0`,
///   the nuke latch (`paused = true`) MUST STILL keep `opening_gate` closed, `RiskEngine` in
///   `TradingState::Reducing`, and opening orders rejected (`risk_paused`).
/// - While `nuke_in_progress` is active, `resume` is strictly rejected (`nuke_in_progress`).
/// - Only explicit `resume` after reconciliation + terminal nuke unlocks opening at epoch 2.
#[test]
fn scenario_5_controlled_restore_owner_epoch_and_reconcile_interact_fail_closed_with_nuke_latch() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("scenario5.sqlite3");
    let backup_path = dir.path().join("scenario5-backup.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");

    // 1. Create epoch-1 DB and take a clean backup before any nuke.
    {
        let db =
            VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id).unwrap();
        assert_eq!(db.owner_epoch(), 1);
        db.backup_to(&backup_path).unwrap();
    }

    // 2. Controlled restore -> owner_epoch = 2, restored_requires_reconcile = true.
    let receipt = VeloIntentDatabase::restore_from_backup(&backup_path, &db_path).unwrap();
    assert_eq!(receipt.previous_owner_epoch, 1);
    assert_eq!(receipt.new_owner_epoch, 2);
    assert!(receipt.restored_requires_reconcile);

    // 3. Start LiveNodeHost against restored DB while venue `twapHistory` fails so
    //    `restored_requires_reconcile` stays `true`.
    let state = MockVenueState::new(Decimal::ZERO);
    state.fail_twap_history_times.store(100, Ordering::SeqCst);

    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        assert_eq!(ctx.owner_epoch(), 2);
        let stale_err = ctx
            .validate_owner_epoch(1)
            .expect_err("stale owner_epoch 1 must be rejected after restore");
        assert_eq!(stale_err.code, "stale_owner_epoch");
        ctx.validate_owner_epoch(2)
            .expect("current owner_epoch 2 must validate");

        // Opening blocked by restored_requires_reconcile.
        assert!(ctx.risk_gate.restored_reconcile_required());
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        let pre_nuke_open = ctx
            .execute_manual_command(&parse_command("buy 0.002").unwrap(), Some("BTC"))
            .await
            .expect_err("opening must be blocked while restored_requires_reconcile=true");
        assert_eq!(pre_nuke_open.code, "reconciliation_required");

        // Run `nuke --all` while restored_requires_reconcile is still true AND `twapHistory`
        // is failing -> must fail closed into `HaltedForManualReview` with an explicit failure
        // reason while engaging the fail-closed nuke latch at `owner_epoch = 2`.
        let nuke_res = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("nuke --all while awaiting post-restore reconcile");
        let Some(ExchangeResult::Nuke(report)) = nuke_res.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            report.state,
            NukeTaskState::HaltedForManualReview,
            "failing twapHistory must prevent CompletedLatched: {report:?}"
        );
        assert!(
            report
                .failure_reasons
                .iter()
                .any(|r| r.contains("TWAP history")),
            "expected explicit TWAP history failure reason: {:?}",
            report.failure_reasons
        );
        assert_eq!(report.owner_epoch, 2);
        assert!(report.latched);
        assert!(ctx.risk_gate.settings().paused);

        // `resume` MUST fail closed while `restored_requires_reconcile` is still true and
        // MUST NOT clear `paused`!
        let resume_blocked = ctx
            .execute_manual_command(&parse_command("resume").unwrap(), None)
            .await
            .expect_err("resume must fail closed while post-restore reconcile is pending");
        assert_eq!(resume_blocked.code, "reconciliation_required");
        assert!(ctx.risk_gate.settings().paused);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(
            ctx.risk_engine.borrow().trading_state(),
            TradingState::Reducing
        );

        // Allow post-restore reconciliation to succeed now.
        state.fail_twap_history_times.store(0, Ordering::SeqCst);
        let reconciled = ctx.try_complete_restored_reconciliation().await;
        assert!(reconciled, "post-restore reconciliation should succeed now");
        assert!(!ctx.risk_gate.restored_reconcile_required());

        // CRITICAL: Clearing `restored_requires_reconcile` MUST NOT bypass the nuke latch!
        assert!(ctx.risk_gate.settings().paused);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(
            ctx.risk_engine.borrow().trading_state(),
            TradingState::Reducing
        );
        let still_latched = ctx
            .execute_manual_command(&parse_command("buy 0.002").unwrap(), Some("BTC"))
            .await
            .expect_err("nuke latch must keep opening blocked even after restore reconcile clears");
        assert_eq!(still_latched.code, "risk_paused");

        // Verify `resume` is also blocked while a nuke task is flagged in-progress.
        ctx.risk_gate.set_nuke_in_progress(true);
        let in_prog_err = ctx
            .execute_manual_command(&parse_command("resume").unwrap(), None)
            .await
            .expect_err("resume must be rejected while nuke is in progress");
        assert_eq!(in_prog_err.code, "nuke_in_progress");
        ctx.risk_gate.set_nuke_in_progress(false);

        // Explicit `resume` now succeeds cleanly at epoch 2 and opens trading.
        ctx.execute_manual_command(&parse_command("resume").unwrap(), None)
            .await
            .expect("explicit resume after reconcile + terminal nuke");
        assert!(!ctx.risk_gate.settings().paused);
        assert!(ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(
            ctx.risk_engine.borrow().trading_state(),
            TradingState::Active
        );

        ctx.execute_manual_command(&parse_command("buy 0.002").unwrap(), Some("BTC"))
            .await
            .expect("new opening order at epoch 2 must succeed after explicit resume");
        assert_eq!(state.current_szi(), Decimal::new(2, 3));
    });
}

/// Regression 1 [P1]: Authoritative venue query errors (`clearinghouseState` and `twapHistory`)
/// must fail closed into `HaltedForManualReview` with explicit `failure_reasons` and NEVER
/// falsely report `CompletedLatched`.
#[test]
fn regression_1_venue_position_and_twap_query_errors_fail_closed() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg1.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        ctx.execute_manual_command(&parse_command("buy 0.004").unwrap(), Some("BTC"))
            .await
            .expect("open 0.004 BTC");
        wait_for_position_qty(&ctx, Decimal::new(4, 3)).await;

        // 1A: `clearinghouseState` failure in conservative mode -> HaltedForManualReview, 0 blind closes.
        let actions_before = state.actions().len();
        state.fail_clearinghouse_times.store(10, Ordering::SeqCst);
        let res = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke with clearinghouse error");
        let Some(ExchangeResult::Nuke(report)) = res.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            report.state,
            NukeTaskState::HaltedForManualReview,
            "clearinghouse failure must halt conservative mode: {report:?}"
        );
        assert!(report.latched);
        assert!(report.verified_at_ms.is_none());
        assert!(
            report.close_attempts.is_empty(),
            "conservative mode must not send blind close orders when venue snapshot fails"
        );
        assert!(
            report
                .failure_reasons
                .iter()
                .any(|r| r.to_ascii_lowercase().contains("clearinghouse")),
            "expected clearinghouse failure reason, got {:?}",
            report.failure_reasons
        );
        for act in &state.actions()[actions_before..] {
            assert_ne!(act.get("type").and_then(Value::as_str), Some("order"));
        }

        // 1B: Even under `--force-close-all`, a Phase 6 `clearinghouseState` failure MUST prevent
        // `CompletedLatched`.
        state.fail_clearinghouse_times.store(10, Ordering::SeqCst);
        let force_res = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force-close-all nuke with clearinghouse error");
        let Some(ExchangeResult::Nuke(force_report)) = force_res.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            force_report.state,
            NukeTaskState::HaltedForManualReview,
            "force-close-all must not report CompletedLatched when verification snapshot fails: {force_report:?}"
        );
        assert!(force_report.latched);
        assert!(force_report.verified_at_ms.is_none());
        assert!(
            force_report
                .failure_reasons
                .iter()
                .any(|r| r.to_ascii_lowercase().contains("clearinghouse")),
            "expected clearinghouse failure reason, got {:?}",
            force_report.failure_reasons
        );

        // 1C: Restore clearinghouse, fail `twapHistory` -> must fail closed into HaltedForManualReview.
        state.fail_clearinghouse_times.store(0, Ordering::SeqCst);
        state.fail_twap_history_times.store(10, Ordering::SeqCst);
        let twap_res = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("nuke with twapHistory error");
        let Some(ExchangeResult::Nuke(twap_report)) = twap_res.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            twap_report.state,
            NukeTaskState::HaltedForManualReview,
            "twapHistory error must prevent CompletedLatched: {twap_report:?}"
        );
        assert!(twap_report.latched);
        assert!(twap_report.verified_at_ms.is_none());
        assert!(
            twap_report
                .failure_reasons
                .iter()
                .any(|r| r.contains("TWAP history")),
            "expected TWAP history failure reason, got {:?}",
            twap_report.failure_reasons
        );
        state.fail_twap_history_times.store(0, Ordering::SeqCst);
    });
}

/// Regression 2 [P1]: Crash-restart preserves `instrument_scope` (never expands a single-instrument
/// nuke to account-wide), scopes `pending_intents` cleanly while keeping invalid scopes fail-closed.
#[test]
fn regression_2_scoped_crash_recovery_and_scoped_pending_intents() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg2.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    // Session 1: Create Velo orders and positions on BOTH BTC and ETH, add an unrelated ETH
    // OutcomeUnknown native attempt, and simulate a mid-nuke crash scoped ONLY to BTC.
    run_with_mock_venue(
        Arc::clone(&state),
        db_path.clone(),
        |ctx, state| async move {
            ctx.execute_manual_command(&parse_command("buy 0.004").unwrap(), Some("BTC"))
                .await
                .expect("open BTC");
            ctx.execute_manual_command(
                &parse_command("limit buy 0.005 at 48000").unwrap(),
                Some("BTC"),
            )
            .await
            .expect("limit BTC");

            ctx.execute_manual_command(&parse_command("buy 0.050").unwrap(), Some("ETH"))
                .await
                .expect("open ETH");
            ctx.execute_manual_command(
                &parse_command("limit buy 0.020 at 2800").unwrap(),
                Some("ETH"),
            )
            .await
            .expect("limit ETH");

            assert_eq!(state.coin_szi("BTC"), Decimal::new(4, 3));
            assert_eq!(state.coin_szi("ETH"), Decimal::new(50, 3));
            assert_eq!(state.open_order_count(), 2);

            let db = ctx.intent_db.as_ref().expect("intent db");
            // Unrelated ETH pending intent MUST NOT block BTC-scoped nuke verification.
            db.record_native_attempt(
                InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
                "TWAP BUY 0.01 ETH",
            )
            .expect("record unrelated ETH pending attempt");

            // Simulate crash mid-BTC-scoped nuke (`Canceling`).
            ctx.risk_gate
                .set_paused(true, Some(&ctx.risk_engine))
                .expect("persist pause");
            let crashed_report = NukeReport {
                task_id: "nuke-scoped-btc-1".into(),
                account_id: ctx.account_id.to_string(),
                state: NukeTaskState::Canceling,
                force_close_all: true,
                latched: true,
                owner_epoch: ctx.owner_epoch(),
                created_at_ms: 1_700_000_000_000,
                updated_at_ms: 1_700_000_000_010,
                verified_at_ms: None,
                scope: NukeScope::Instrument {
                    instrument: "BTC-USD-PERP.HYPERLIQUID".into(),
                },
                instrument_scope: Some("BTC-USD-PERP.HYPERLIQUID".into()),
                attributed_instruments: vec!["BTC-USD-PERP.HYPERLIQUID".into()],
                attributed_positions: BTreeMap::from([(
                    "BTC-USD-PERP.HYPERLIQUID".into(),
                    Decimal::new(4, 3),
                )]),
                frozen_participants: Vec::new(),
                canceled_orders: Vec::new(),
                reconciled_fills: Vec::new(),
                close_attempts: Vec::new(),
                external_orders_untouched: Vec::new(),
                residual_positions: Vec::new(),
                pending_intents: Vec::new(),
                failure_reasons: Vec::new(),
            };
            db.upsert_nuke_task(&PersistedNukeTask {
                task_id: crashed_report.task_id.clone(),
                account_id: crashed_report.account_id.clone(),
                state: crashed_report.state,
                force_close_all: true,
                created_at_ms: crashed_report.created_at_ms,
                updated_at_ms: crashed_report.updated_at_ms,
                report_json: Some(serde_json::to_string(&crashed_report).unwrap()),
            })
            .expect("persist crashed scoped nuke");
            db.flush_writes().expect("flush");
        },
    );

    // Session 2: Restart against the SAME DB -> startup recovery MUST finish ONLY BTC and leave
    // ETH order + ETH 0.050 position completely untouched, ignoring unrelated ETH pending intent.
    run_with_mock_venue(
        Arc::clone(&state),
        db_path.clone(),
        |ctx, state| async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(summary) = ctx.recovery_status().nuke_task
                    && summary.state == NukeTaskState::CompletedLatched
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for scoped crash recovery to complete; status={:?}",
                    ctx.recovery_status().nuke_task
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            // BTC is flat & canceled; ETH position and ETH resting order are untouched!
            assert_eq!(state.coin_szi("BTC"), Decimal::ZERO);
            assert_eq!(state.coin_szi("ETH"), Decimal::new(50, 3));
            let remaining_orders = state.open_orders.lock().unwrap().clone();
            assert_eq!(remaining_orders.len(), 1, "{remaining_orders:?}");
            assert_eq!(remaining_orders[0].coin, "ETH");

            let db = ctx.intent_db.as_ref().expect("intent db");
            let persisted = db.load_latest_nuke_task().unwrap().unwrap();
            let report: NukeReport =
                serde_json::from_str(persisted.report_json.as_deref().unwrap()).unwrap();
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert_eq!(
                report.instrument_scope.as_deref(),
                Some("BTC-USD-PERP.HYPERLIQUID")
            );
            assert!(
                report.pending_intents.is_empty(),
                "unrelated ETH pending intent must not pollute BTC-scoped nuke: {:?}",
                report.pending_intents
            );

            // Persist a corrupted `instrument_scope` in an in-progress row for Session 3,
            // strictly newer than `persisted.updated_at_ms` so it is selected as latest.
            let bad_ts = persisted.updated_at_ms + 1_000;
            let bad_report = NukeReport {
                task_id: "nuke-bad-scope-2".into(),
                account_id: ctx.account_id.to_string(),
                state: NukeTaskState::Canceling,
                force_close_all: true,
                latched: true,
                owner_epoch: ctx.owner_epoch(),
                created_at_ms: bad_ts,
                updated_at_ms: bad_ts + 10,
                verified_at_ms: None,
                scope: NukeScope::Instrument {
                    instrument: "corrupt-unparseable-instrument".into(),
                },
                instrument_scope: Some("corrupt-unparseable-instrument".into()),
                attributed_instruments: Vec::new(),
                attributed_positions: BTreeMap::new(),
                frozen_participants: Vec::new(),
                canceled_orders: Vec::new(),
                reconciled_fills: Vec::new(),
                close_attempts: Vec::new(),
                external_orders_untouched: Vec::new(),
                residual_positions: Vec::new(),
                pending_intents: Vec::new(),
                failure_reasons: Vec::new(),
            };
            db.upsert_nuke_task(&PersistedNukeTask {
                task_id: bad_report.task_id.clone(),
                account_id: bad_report.account_id.clone(),
                state: bad_report.state,
                force_close_all: true,
                created_at_ms: bad_report.created_at_ms,
                updated_at_ms: bad_report.updated_at_ms,
                report_json: Some(serde_json::to_string(&bad_report).unwrap()),
            })
            .expect("persist bad-scope nuke");
            db.flush_writes().expect("flush");
        },
    );

    // Session 3: Unparseable `instrument_scope` MUST fail closed into `HaltedForManualReview`
    // and MUST NOT expand to account-wide `None` (ETH remains untouched!).
    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(summary) = ctx.recovery_status().nuke_task
                && summary.task_id == "nuke-bad-scope-2"
                && summary.state == NukeTaskState::HaltedForManualReview
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for corrupt scope to halt fail-closed; status={:?}",
                ctx.recovery_status().nuke_task
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(ctx.risk_gate.settings().paused);
        assert_eq!(state.coin_szi("ETH"), Decimal::new(50, 3));
        assert_eq!(state.open_order_count(), 1);
    });
}

/// Regression 3 [P1]: `--force-close-all` must honor the authoritative venue position quantity
/// whenever it diverges from stale local Cache (both larger venue qty AND zero venue qty vs
/// non-zero stale Cache).
#[test]
fn regression_3_force_close_all_uses_authoritative_venue_qty_over_stale_cache() {
    // Sub-case A: Cache has stale `+0.010` BTC, authoritative venue has `+0.030` BTC.
    {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("reg3a.sqlite3");
        let state = MockVenueState::new(Decimal::ZERO);

        run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
            ctx.execute_manual_command(&parse_command("buy 0.010").unwrap(), Some("BTC"))
                .await
                .expect("open 0.010 BTC");
            wait_for_position_qty(&ctx, Decimal::new(10, 3)).await;

            // Simulate external +0.020 fill on venue that Cache never observed (venue=+0.030, cache=+0.010).
            state.set_coin_szi("BTC", Decimal::new(30, 3));

            let res = ctx
                .execute_manual_command(
                    &parse_command("nuke --all --force-close-all").unwrap(),
                    None,
                )
                .await
                .expect("force-close-all with larger venue qty");
            let Some(ExchangeResult::Nuke(report)) = res.exchange else {
                panic!("expected Nuke report");
            };
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert_eq!(report.close_attempts.len(), 1, "{report:?}");
            assert_eq!(report.close_attempts[0].side, "SELL");
            assert_eq!(
                report.close_attempts[0].requested_qty,
                Decimal::new(30, 3),
                "must close authoritative venue qty 0.030, not stale Cache qty 0.010"
            );
            assert_eq!(report.close_attempts[0].filled_qty, Decimal::new(30, 3));
            assert!(report.residual_positions.is_empty(), "{report:?}");
            assert_eq!(state.coin_szi("BTC"), Decimal::ZERO);
        });
    }

    // Sub-case B: Cache has stale `+0.010` BTC, authoritative venue is already flat (`0`).
    {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("reg3b.sqlite3");
        let state = MockVenueState::new(Decimal::ZERO);

        run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
            ctx.execute_manual_command(&parse_command("buy 0.010").unwrap(), Some("BTC"))
                .await
                .expect("open 0.010 BTC");
            wait_for_position_qty(&ctx, Decimal::new(10, 3)).await;

            // Simulate external close on venue that Cache never observed (venue=0, cache=+0.010).
            state.set_coin_szi("BTC", Decimal::ZERO);
            let actions_before = state.actions().len();

            let res = ctx
                .execute_manual_command(
                    &parse_command("nuke --all --force-close-all").unwrap(),
                    None,
                )
                .await
                .expect("force-close-all with zero venue qty");
            let Some(ExchangeResult::Nuke(report)) = res.exchange else {
                panic!("expected Nuke report");
            };
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert!(
                report.close_attempts.is_empty(),
                "must NOT send a close order when authoritative venue is already flat: {report:?}"
            );
            assert!(report.residual_positions.is_empty(), "{report:?}");
            assert_eq!(state.coin_szi("BTC"), Decimal::ZERO);
            for act in &state.actions()[actions_before..] {
                assert_ne!(act.get("type").and_then(Value::as_str), Some("order"));
            }
        });
    }
}

/// Regression 4 [P1]: `HaltedForManualReview` stays latched across restart BEFORE explicit
/// `resume`, and stays unlatched across subsequent restarts AFTER explicit `resume`.
#[test]
fn regression_4_halted_for_manual_review_restart_latch_before_and_after_resume() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg4.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);
    state.open_orders.lock().unwrap().push(MockOpenOrder {
        oid: 888_001,
        cloid: None,
        coin: "BTC".into(),
        side: "A".into(),
        limit_px: "55000.0".into(),
        sz: "0.010".into(),
    });

    // Session 1: Conservative `nuke --all` enters `HaltedForManualReview` (`latched: true`).
    run_with_mock_venue(
        Arc::clone(&state),
        db_path.clone(),
        |ctx, _state| async move {
            let res = ctx
                .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
                .await
                .expect("conservative nuke");
            let Some(ExchangeResult::Nuke(report)) = res.exchange else {
                panic!("expected Nuke report");
            };
            assert_eq!(report.state, NukeTaskState::HaltedForManualReview);
            assert!(report.latched);
        },
    );

    // Session 2: Restart BEFORE explicit `resume` -> MUST remain latched; then operator clears
    // the external order and executes explicit `resume`.
    run_with_mock_venue(
        Arc::clone(&state),
        db_path.clone(),
        |ctx, state| async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(ctx.risk_gate.settings().paused);
            assert_eq!(
                ctx.risk_engine.borrow().trading_state(),
                TradingState::Reducing
            );
            assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
            let blocked = ctx
                .execute_manual_command(&parse_command("buy 0.002").unwrap(), Some("BTC"))
                .await
                .expect_err("must remain latched across restart before resume");
            assert_eq!(blocked.code, "risk_paused");

            // Operator manually resolves the external order and runs `resume`.
            state.open_orders.lock().unwrap().clear();
            ctx.execute_manual_command(&parse_command("resume").unwrap(), None)
                .await
                .expect("explicit resume after manual review");
            assert!(!ctx.risk_gate.settings().paused);
            assert_eq!(
                ctx.risk_engine.borrow().trading_state(),
                TradingState::Active
            );
            assert!(ctx.opening_gate.as_ref().unwrap().state().ready);

            // Confirm `latched = false` is durably persisted in `nuke_tasks`.
            let db = ctx.intent_db.as_ref().expect("intent db");
            db.flush_writes().unwrap();
            let latest = db.load_latest_nuke_task().unwrap().unwrap();
            assert!(!latest.requires_startup_latch());
            let persisted_report: NukeReport =
                serde_json::from_str(latest.report_json.as_deref().unwrap()).unwrap();
            assert_eq!(persisted_report.state, NukeTaskState::HaltedForManualReview);
            assert!(!persisted_report.latched);
        },
    );

    // Session 3: Restart AFTER explicit `resume` -> MUST stay unlatched and allow new opening
    // orders immediately!
    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !ctx.risk_gate.settings().paused,
            "explicit resume must persist across restart and NOT re-latch HaltedForManualReview"
        );
        assert_eq!(
            ctx.risk_engine.borrow().trading_state(),
            TradingState::Active
        );
        assert!(ctx.opening_gate.as_ref().unwrap().state().ready);
        let status = ctx.recovery_status();
        let summary = status.nuke_task.expect("nuke_task summary present");
        assert_eq!(summary.state, NukeTaskState::HaltedForManualReview);
        assert!(!summary.latched);

        ctx.execute_manual_command(&parse_command("buy 0.002").unwrap(), Some("BTC"))
            .await
            .expect("opening order must succeed across restart after explicit resume");
        assert_eq!(state.coin_szi("BTC"), Decimal::new(2, 3));
    });
}

/// Regression 5 [P1 #1]: Authoritative live venue open-order & active-TWAP verification:
/// - Uncached resting external order injected on the venue AFTER startup reconciliation (absent
///   from local Cache) is detected by conservative `nuke --all` (`HaltedForManualReview`,
///   `external_orders_untouched` populated, NEVER `CompletedLatched`).
/// - Under `--force-close-all`, if canceling the uncached venue order fails, Phase 6 STILL
///   halts in `HaltedForManualReview`; once cancel succeeds, Phase 6 confirms 0 venue open
///   orders and reaches `CompletedLatched`.
/// - `frontendOpenOrders` query failure fails closed in both conservative and `--force-close-all`.
/// - Active native TWAP remaining `Activated` during Phase 6 verification fails closed into
///   `HaltedForManualReview` (NEVER `CompletedLatched`).
#[test]
fn regression_5_live_uncached_open_order_query_error_and_active_twap_verification() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg5.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        // 5A: Inject an external resting order directly on the mock exchange AFTER startup
        // reconciliation (zero WS delivery -> local Nautilus Cache has 0 open orders!).
        let uncached_oid = 999_001u64;
        state.open_orders.lock().unwrap().push(MockOpenOrder {
            oid: uncached_oid,
            cloid: None,
            coin: "BTC".into(),
            side: "A".into(),
            limit_px: "55000.0".into(),
            sz: "0.010".into(),
        });
        assert!(
            ctx.cache
                .borrow()
                .orders_open(None, None, None, Some(&ctx.account_id), None)
                .is_empty(),
            "test precondition: order must be absent from local Cache"
        );

        // Conservative `nuke --all` MUST detect the uncached venue order and halt fail-closed.
        let res = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke with uncached venue order");
        let Some(ExchangeResult::Nuke(report)) = res.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            report.state,
            NukeTaskState::HaltedForManualReview,
            "uncached venue open order must prevent CompletedLatched: {report:?}"
        );
        assert!(report.latched);
        assert!(report.verified_at_ms.is_none());
        assert!(
            report
                .external_orders_untouched
                .iter()
                .any(|o| o.venue_order_id.as_deref() == Some("999001")),
            "expected uncached external order 999001 in external_orders_untouched: {:?}",
            report.external_orders_untouched
        );
        assert_eq!(state.open_order_count(), 1);

        // Under `--force-close-all`, if canceling the uncached order fails on venue, Phase 6
        // MUST still refuse `CompletedLatched`.
        state
            .reject_cancel_oids
            .lock()
            .unwrap()
            .insert(uncached_oid);
        let force_fail = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force-close-all with uncancelable uncached order");
        let Some(ExchangeResult::Nuke(force_fail_report)) = force_fail.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            force_fail_report.state,
            NukeTaskState::HaltedForManualReview,
            "uncanceled venue order must prevent CompletedLatched even in --force-close-all: {force_fail_report:?}"
        );
        assert!(force_fail_report.verified_at_ms.is_none());
        assert_eq!(state.open_order_count(), 1);

        // Once the venue allows cancellation, `--force-close-all` cancels the uncached venue
        // order and verifies zero open orders on venue -> `CompletedLatched`.
        state.reject_cancel_oids.lock().unwrap().clear();
        let force_ok = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force-close-all canceling uncached venue order");
        let Some(ExchangeResult::Nuke(force_ok_report)) = force_ok.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            force_ok_report.state,
            NukeTaskState::CompletedLatched,
            "{force_ok_report:?}"
        );
        assert!(force_ok_report.verified_at_ms.is_some());
        assert_eq!(state.open_order_count(), 0);

        // 5B: `frontendOpenOrders` query failure must fail closed in both conservative and
        // `--force-close-all` modes.
        state.fail_open_orders_times.store(10, Ordering::SeqCst);
        let open_err = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke with open-orders query error");
        let Some(ExchangeResult::Nuke(open_err_report)) = open_err.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(open_err_report.state, NukeTaskState::HaltedForManualReview);
        assert!(open_err_report.verified_at_ms.is_none());
        assert!(
            open_err_report
                .failure_reasons
                .iter()
                .any(|r| r.to_ascii_lowercase().contains("open-orders")),
            "expected open-orders query failure reason: {:?}",
            open_err_report.failure_reasons
        );

        let force_open_err = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force-close-all with open-orders query error");
        let Some(ExchangeResult::Nuke(force_open_err_report)) = force_open_err.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            force_open_err_report.state,
            NukeTaskState::HaltedForManualReview
        );
        assert!(force_open_err_report.verified_at_ms.is_none());
        state.fail_open_orders_times.store(0, Ordering::SeqCst);

        // 5C: Active native TWAP still `Activated` during Phase 6 `Verifying` MUST fail closed
        // into `HaltedForManualReview` and NEVER claim `CompletedLatched`.
        state
            .keep_twap_activated_on_cancel
            .store(true, Ordering::SeqCst);
        state.active_twaps.lock().unwrap().push(json!({
            "state": {
                "coin": "BTC",
                "user": TEST_ACCOUNT_ADDR,
                "side": "B",
                "sz": "0.05",
                "executedSz": "0.01",
                "executedNtl": "500.0",
                "minutes": 10,
                "reduceOnly": false,
                "randomize": false,
                "timestamp": 1_700_000_000_000u64
            },
            "status": {
                "status": "activated"
            },
            "time": 1_700_000_000_000u64,
            "twapId": 42001u64
        }));
        let twap_still_active = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("nuke with stubborn active TWAP");
        let Some(ExchangeResult::Nuke(twap_report)) = twap_still_active.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            twap_report.state,
            NukeTaskState::HaltedForManualReview,
            "active TWAP remaining in Verifying must prevent CompletedLatched: {twap_report:?}"
        );
        assert!(twap_report.verified_at_ms.is_none());
        assert!(
            twap_report
                .failure_reasons
                .iter()
                .any(|r| r.contains("42001") && r.contains("TWAP")),
            "expected explicit active TWAP verification failure reason: {:?}",
            twap_report.failure_reasons
        );
        state.active_twaps.lock().unwrap().clear();
        state
            .keep_twap_activated_on_cancel
            .store(false, Ordering::SeqCst);
    });
}

/// Regression 6 [P1 #2]: Persisted in-progress `nuke_tasks` row with missing (`NULL`) or corrupt
/// `report_json` (even with `force_close_all = 1`) MUST halt directly in `HaltedForManualReview`
/// on startup WITHOUT canceling or closing any orders/positions (never expanding to account-wide).
#[test]
fn regression_6_corrupt_or_missing_report_json_fails_closed_without_liquidating() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg6.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    // Session 1: Establish an ETH position (0.050) + resting ETH limit order (0.020), then
    // insert an in-progress row with `force_close_all = 1` and `report_json = NULL`.
    run_with_mock_venue(
        Arc::clone(&state),
        db_path.clone(),
        |ctx, state| async move {
            ctx.execute_manual_command(&parse_command("buy 0.050").unwrap(), Some("ETH"))
                .await
                .expect("open ETH");
            ctx.execute_manual_command(
                &parse_command("limit buy 0.020 at 2800").unwrap(),
                Some("ETH"),
            )
            .await
            .expect("limit ETH");
            assert_eq!(state.coin_szi("ETH"), Decimal::new(50, 3));
            assert_eq!(state.open_order_count(), 1);

            let db = ctx.intent_db.as_ref().expect("intent db");
            db.upsert_nuke_task(&PersistedNukeTask {
                task_id: "nuke-missing-json-1".into(),
                account_id: ctx.account_id.to_string(),
                state: NukeTaskState::Canceling,
                force_close_all: true,
                created_at_ms: 1_800_000_000_000,
                updated_at_ms: 1_800_000_000_010,
                report_json: None,
            })
            .expect("persist missing-json task");
            db.flush_writes().unwrap();
        },
    );

    // Session 2: Missing `report_json` MUST halt fail-closed with ZERO actions sent to venue.
    let actions_before_s2 = state.actions().len();
    run_with_mock_venue(
        Arc::clone(&state),
        db_path.clone(),
        |ctx, state| async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(summary) = ctx.recovery_status().nuke_task
                    && summary.task_id == "nuke-missing-json-1"
                    && summary.state == NukeTaskState::HaltedForManualReview
                {
                    break;
                }
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(ctx.risk_gate.settings().paused);
            assert_eq!(
                state.actions().len(),
                actions_before_s2,
                "missing report_json must not dispatch any cancel or close actions"
            );
            assert_eq!(state.coin_szi("ETH"), Decimal::new(50, 3));
            assert_eq!(state.open_order_count(), 1);

            // Insert a strictly newer in-progress row with corrupt JSON (`force_close_all = 1`).
            let db = ctx.intent_db.as_ref().expect("intent db");
            let latest = db.load_latest_nuke_task().unwrap().unwrap();
            let corrupt_ts = latest.updated_at_ms + 1_000;
            db.upsert_nuke_task(&PersistedNukeTask {
                task_id: "nuke-corrupt-json-2".into(),
                account_id: ctx.account_id.to_string(),
                state: NukeTaskState::Reducing,
                force_close_all: true,
                created_at_ms: corrupt_ts,
                updated_at_ms: corrupt_ts + 10,
                report_json: Some("{corrupt-json".into()),
            })
            .expect("persist corrupt-json task");
            db.flush_writes().unwrap();
        },
    );

    // Session 3: Corrupt `report_json` MUST also halt fail-closed with ZERO actions sent.
    let actions_before_s3 = state.actions().len();
    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(summary) = ctx.recovery_status().nuke_task
                && summary.task_id == "nuke-corrupt-json-2"
                && summary.state == NukeTaskState::HaltedForManualReview
            {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(ctx.risk_gate.settings().paused);
        assert_eq!(
            state.actions().len(),
            actions_before_s3,
            "corrupt report_json must not dispatch any cancel or close actions"
        );
        assert_eq!(state.coin_szi("ETH"), Decimal::new(50, 3));
        assert_eq!(state.open_order_count(), 1);
    });
}

/// Regression 7 [P1 #3]: Unreadable `order_intents` journal table during `nuke` MUST fail closed
/// into `HaltedForManualReview` with `verified_at_ms == None` and an explicit failure reason
/// (NEVER falsely reporting `CompletedLatched`).
#[test]
fn regression_7_unreadable_intent_journal_fails_closed_never_completed_latched() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg7.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    let db_path_inner = db_path.clone();
    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, _state| async move {
        // Drop `order_intents` out from under the running node to simulate an unreadable journal
        // table while `nuke_tasks` / `account_risk_settings` remain writable.
        {
            let conn = Connection::open_with_flags(
                &db_path_inner,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .expect("open SQLite");
            conn.execute("DROP TABLE order_intents", [])
                .expect("drop order_intents");
        }

        // Conservative `nuke --all` must fail closed.
        let cons = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke with unreadable journal");
        let Some(ExchangeResult::Nuke(cons_report)) = cons.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            cons_report.state,
            NukeTaskState::HaltedForManualReview,
            "unreadable order_intents must never return CompletedLatched: {cons_report:?}"
        );
        assert!(cons_report.latched);
        assert!(cons_report.verified_at_ms.is_none());
        assert!(
            cons_report
                .failure_reasons
                .iter()
                .any(|r| r.contains("order_intents")),
            "expected explicit order_intents journal failure reason: {:?}",
            cons_report.failure_reasons
        );

        // Even `--force-close-all` MUST refuse `CompletedLatched` when Phase 6 cannot verify the
        // intent journal!
        let force = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force-close-all nuke with unreadable journal");
        let Some(ExchangeResult::Nuke(force_report)) = force.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            force_report.state,
            NukeTaskState::HaltedForManualReview,
            "force-close-all with unreadable order_intents must not claim CompletedLatched: {force_report:?}"
        );
        assert!(force_report.latched);
        assert!(force_report.verified_at_ms.is_none());
        assert!(
            force_report
                .failure_reasons
                .iter()
                .any(|r| r.contains("order_intents")),
            "expected explicit order_intents journal failure reason: {:?}",
            force_report.failure_reasons
        );
    });
}

/// Mock participant that injects an external fill on the venue during `freeze_and_cancel_pending`
/// (after a fresh nuke has started, before Phase 4 conservative attribution check).
struct ExternalFillDuringFreezeParticipant {
    state: Arc<MockVenueState>,
    new_btc_szi: Decimal,
}

#[async_trait::async_trait(?Send)]
impl EmergencyStopParticipant for ExternalFillDuringFreezeParticipant {
    fn participant_name(&self) -> &'static str {
        "external_fill_injector"
    }

    async fn freeze_and_cancel_pending(&self) -> EmergencyFreezeSummary {
        self.state.set_coin_szi("BTC", self.new_btc_szi);
        EmergencyFreezeSummary {
            participant: "external_fill_injector".into(),
            frozen_count: 1,
            canceled_pending_count: 0,
            frozen_ids: vec!["strat-1".into()],
            errors: Vec::new(),
        }
    }
}

/// Regression 8 [P1 #4]: Conservative mixed-fill attribution:
/// - Part A (fresh nuke): external fill arriving on a previously Velo-attributed BTC position
///   during freeze/cancel MUST cause conservative `nuke --all` to halt in `HaltedForManualReview`
///   with ZERO blind close orders.
/// - Part B (crash recovery): when post-crash reconciled position (`0.012` BTC) exceeds the
///   pre-crash persisted Velo attributed signed qty (`0.004` BTC), conservative crash recovery
///   MUST halt in `HaltedForManualReview` with ZERO close orders even when `venue_signed == cache_signed`.
#[test]
fn regression_8_conservative_mixed_fill_attribution_fresh_and_crash_recovery() {
    // Part A: Fresh nuke with external fill arriving during freeze/cancel.
    {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("reg8a.sqlite3");
        let state = MockVenueState::new(Decimal::ZERO);

        run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
            ctx.execute_manual_command(&parse_command("buy 0.004").unwrap(), Some("BTC"))
                .await
                .expect("open 0.004 BTC Velo position");
            wait_for_position_qty(&ctx, Decimal::new(4, 3)).await;

            // Register participant that simulates an external +0.005 BTC fill arriving during
            // freeze/cancel (increasing venue position from 0.004 to 0.009).
            let injector = Rc::new(ExternalFillDuringFreezeParticipant {
                state: Arc::clone(&state),
                new_btc_szi: Decimal::new(9, 3),
            });
            let weak: std::rc::Weak<dyn EmergencyStopParticipant> =
                Rc::downgrade(&injector) as std::rc::Weak<dyn EmergencyStopParticipant>;
            ctx.register_emergency_participant(weak);

            let actions_before = state.actions().len();
            let res = ctx
                .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
                .await
                .expect("conservative nuke with mid-freeze external fill");
            let Some(ExchangeResult::Nuke(report)) = res.exchange else {
                panic!("expected Nuke report");
            };
            assert_eq!(
                report.state,
                NukeTaskState::HaltedForManualReview,
                "mixed external fill during freeze must halt conservative nuke: {report:?}"
            );
            assert!(report.latched);
            assert!(report.verified_at_ms.is_none());
            assert!(report.close_attempts.is_empty(), "{report:?}");
            assert_eq!(state.coin_szi("BTC"), Decimal::new(9, 3));
            for act in &state.actions()[actions_before..] {
                assert_ne!(act.get("type").and_then(Value::as_str), Some("order"));
            }
        });
    }

    // Part B: Crash recovery with larger post-crash position (`0.012` BTC) than pre-crash
    // persisted Velo attributed qty (`0.004` BTC).
    {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("reg8b.sqlite3");
        let state = MockVenueState::new(Decimal::ZERO);

        // Session 1: Open 0.004 BTC via Velo and persist an in-progress conservative nuke with
        // `attributed_positions = { BTC: 0.004 }`.
        run_with_mock_venue(
            Arc::clone(&state),
            db_path.clone(),
            |ctx, state| async move {
                ctx.execute_manual_command(&parse_command("buy 0.004").unwrap(), Some("BTC"))
                    .await
                    .expect("open 0.004 BTC");
                wait_for_position_qty(&ctx, Decimal::new(4, 3)).await;
                assert_eq!(state.coin_szi("BTC"), Decimal::new(4, 3));

                ctx.risk_gate
                    .set_paused(true, Some(&ctx.risk_engine))
                    .expect("persist pause");
                let crashed_report = NukeReport {
                    task_id: "nuke-attr-bound-1".into(),
                    account_id: ctx.account_id.to_string(),
                    state: NukeTaskState::Canceling,
                    force_close_all: false,
                    latched: true,
                    owner_epoch: ctx.owner_epoch(),
                    created_at_ms: 1_800_000_000_000,
                    updated_at_ms: 1_800_000_000_010,
                    verified_at_ms: None,
                    scope: NukeScope::All,
                    instrument_scope: None,
                    attributed_instruments: vec!["BTC-USD-PERP.HYPERLIQUID".into()],
                    attributed_positions: BTreeMap::from([(
                        "BTC-USD-PERP.HYPERLIQUID".into(),
                        Decimal::new(4, 3),
                    )]),
                    frozen_participants: Vec::new(),
                    canceled_orders: Vec::new(),
                    reconciled_fills: Vec::new(),
                    close_attempts: Vec::new(),
                    external_orders_untouched: Vec::new(),
                    residual_positions: Vec::new(),
                    pending_intents: Vec::new(),
                    failure_reasons: Vec::new(),
                };
                let db = ctx.intent_db.as_ref().expect("intent db");
                db.upsert_nuke_task(&PersistedNukeTask {
                    task_id: crashed_report.task_id.clone(),
                    account_id: crashed_report.account_id.clone(),
                    state: crashed_report.state,
                    force_close_all: false,
                    created_at_ms: crashed_report.created_at_ms,
                    updated_at_ms: crashed_report.updated_at_ms,
                    report_json: Some(serde_json::to_string(&crashed_report).unwrap()),
                })
                .expect("persist crashed nuke");
                db.flush_writes().unwrap();
            },
        );

        // Before restart, external activity adds +0.008 BTC on venue -> total 0.012 BTC (> 0.004!).
        state.set_coin_szi("BTC", Decimal::new(12, 3));
        let actions_before_restart = state.actions().len();

        // Session 2: Nautilus reconciles 0.012 BTC (so `venue_signed == cache_signed == 0.012`),
        // but because `0.012 > persisted 0.004`, conservative crash-recovery MUST halt in
        // `HaltedForManualReview` with ZERO close orders!
        run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(summary) = ctx.recovery_status().nuke_task
                    && summary.task_id == "nuke-attr-bound-1"
                    && summary.state == NukeTaskState::HaltedForManualReview
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for conservative recovery attribution halt; status={:?}",
                    ctx.recovery_status().nuke_task
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(ctx.risk_gate.settings().paused);
            assert_eq!(state.coin_szi("BTC"), Decimal::new(12, 3));
            assert_eq!(
                state.actions().len(),
                actions_before_restart,
                "crash recovery exceeding persisted Velo qty must NOT send close orders"
            );
        });
    }
}

/// Regression 9 [R2 P1 #1]: Stripping `instrument_scope` OR the mandatory `scope` discriminator
/// from a persisted BTC-scoped `nuke_tasks` row (even with `force_close_all = 1`) MUST halt
/// fail-closed in `HaltedForManualReview` BEFORE dispatching any cancel or reduce-only orders,
/// leaving unrelated ETH positions and orders completely untouched.
#[test]
fn regression_9_missing_or_stripped_scope_discriminator_halts_before_dispatch() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg9.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    // Session 1: Open ETH 0.050 + resting ETH limit order 0.020, persist a valid BTC-scoped
    // `force_close_all = true` in-progress task, then strip `instrument_scope` directly in SQLite.
    let db_path_s1 = db_path.clone();
    run_with_mock_venue(
        Arc::clone(&state),
        db_path.clone(),
        |ctx, state| async move {
            ctx.execute_manual_command(&parse_command("buy 0.050").unwrap(), Some("ETH"))
                .await
                .expect("open ETH");
            ctx.execute_manual_command(
                &parse_command("limit buy 0.020 at 2800").unwrap(),
                Some("ETH"),
            )
            .await
            .expect("limit ETH");
            assert_eq!(state.coin_szi("ETH"), Decimal::new(50, 3));
            assert_eq!(state.open_order_count(), 1);

            let btc_report = NukeReport {
                task_id: "nuke-strip-inst-scope-1".into(),
                account_id: ctx.account_id.to_string(),
                state: NukeTaskState::Canceling,
                force_close_all: true,
                latched: true,
                owner_epoch: ctx.owner_epoch(),
                created_at_ms: 1_900_000_000_000,
                updated_at_ms: 1_900_000_000_010,
                verified_at_ms: None,
                scope: NukeScope::Instrument {
                    instrument: "BTC-USD-PERP.HYPERLIQUID".into(),
                },
                instrument_scope: Some("BTC-USD-PERP.HYPERLIQUID".into()),
                attributed_instruments: Vec::new(),
                attributed_positions: BTreeMap::new(),
                frozen_participants: Vec::new(),
                canceled_orders: Vec::new(),
                reconciled_fills: Vec::new(),
                close_attempts: Vec::new(),
                external_orders_untouched: Vec::new(),
                residual_positions: Vec::new(),
                pending_intents: Vec::new(),
                failure_reasons: Vec::new(),
            };
            let db = ctx.intent_db.as_ref().expect("intent db");
            db.upsert_nuke_task(&PersistedNukeTask {
                task_id: btc_report.task_id.clone(),
                account_id: btc_report.account_id.clone(),
                state: btc_report.state,
                force_close_all: true,
                created_at_ms: btc_report.created_at_ms,
                updated_at_ms: btc_report.updated_at_ms,
                report_json: Some(serde_json::to_string(&btc_report).unwrap()),
            })
            .expect("persist btc task");
            db.flush_writes().unwrap();

            // Strip `instrument_scope` from `report_json` directly in SQLite.
            let mut stripped = serde_json::to_value(&btc_report).unwrap();
            stripped.as_object_mut().unwrap().remove("instrument_scope");
            let conn = Connection::open_with_flags(
                &db_path_s1,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .unwrap();
            conn.execute(
                "UPDATE nuke_tasks SET report_json = ?1 WHERE task_id = ?2",
                rusqlite::params![
                    serde_json::to_string(&stripped).unwrap(),
                    btc_report.task_id
                ],
            )
            .unwrap();
        },
    );

    // Session 2: Stripped `instrument_scope` MUST halt in `HaltedForManualReview` with ZERO venue
    // actions dispatched, leaving ETH untouched! Then write a newer row with `scope` removed.
    let actions_before_s2 = state.actions().len();
    let db_path_s2 = db_path.clone();
    run_with_mock_venue(
        Arc::clone(&state),
        db_path.clone(),
        |ctx, state| async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(summary) = ctx.recovery_status().nuke_task
                    && summary.task_id == "nuke-strip-inst-scope-1"
                    && summary.state == NukeTaskState::HaltedForManualReview
                {
                    break;
                }
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(ctx.risk_gate.settings().paused);
            assert_eq!(
                state.actions().len(),
                actions_before_s2,
                "stripped instrument_scope must halt before any cancel/close dispatch"
            );
            assert_eq!(state.coin_szi("ETH"), Decimal::new(50, 3));
            assert_eq!(state.open_order_count(), 1);

            // Persist a newer BTC-scoped forced nuke row and strip `scope` discriminator.
            let db = ctx.intent_db.as_ref().expect("intent db");
            let latest = db.load_latest_nuke_task().unwrap().unwrap();
            let ts = latest.updated_at_ms + 1_000;
            let btc_report_2 = NukeReport {
                task_id: "nuke-strip-scope-enum-2".into(),
                account_id: ctx.account_id.to_string(),
                state: NukeTaskState::Reducing,
                force_close_all: true,
                latched: true,
                owner_epoch: ctx.owner_epoch(),
                created_at_ms: ts,
                updated_at_ms: ts + 10,
                verified_at_ms: None,
                scope: NukeScope::Instrument {
                    instrument: "BTC-USD-PERP.HYPERLIQUID".into(),
                },
                instrument_scope: Some("BTC-USD-PERP.HYPERLIQUID".into()),
                attributed_instruments: Vec::new(),
                attributed_positions: BTreeMap::new(),
                frozen_participants: Vec::new(),
                canceled_orders: Vec::new(),
                reconciled_fills: Vec::new(),
                close_attempts: Vec::new(),
                external_orders_untouched: Vec::new(),
                residual_positions: Vec::new(),
                pending_intents: Vec::new(),
                failure_reasons: Vec::new(),
            };
            let mut stripped_both = serde_json::to_value(&btc_report_2).unwrap();
            stripped_both.as_object_mut().unwrap().remove("scope");
            stripped_both
                .as_object_mut()
                .unwrap()
                .remove("instrument_scope");
            db.upsert_nuke_task(&PersistedNukeTask {
                task_id: btc_report_2.task_id.clone(),
                account_id: btc_report_2.account_id.clone(),
                state: btc_report_2.state,
                force_close_all: true,
                created_at_ms: btc_report_2.created_at_ms,
                updated_at_ms: btc_report_2.updated_at_ms,
                report_json: Some(serde_json::to_string(&stripped_both).unwrap()),
            })
            .expect("persist scope-stripped task");
            db.flush_writes().unwrap();
            let _ = db_path_s2;
        },
    );

    // Session 3: Missing `scope` discriminator MUST also halt in `HaltedForManualReview` with ZERO
    // venue actions dispatched, leaving ETH position and ETH resting order untouched!
    let actions_before_s3 = state.actions().len();
    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(summary) = ctx.recovery_status().nuke_task
                && summary.task_id == "nuke-strip-scope-enum-2"
                && summary.state == NukeTaskState::HaltedForManualReview
            {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(ctx.risk_gate.settings().paused);
        assert_eq!(
            state.actions().len(),
            actions_before_s3,
            "missing scope discriminator must halt before any cancel/close dispatch"
        );
        assert_eq!(state.coin_szi("ETH"), Decimal::new(50, 3));
        assert_eq!(state.open_order_count(), 1);
    });
}

/// Regression 10 [R2 P1 #2]: Exact Reviewer repro — Velo opens 0.004 BTC long -> `velod` restarts
/// -> while down, external trader flattens 0.004 BTC and opens external 0.003 BTC long ->
/// conservative crash recovery AND conservative `nuke --all` MUST halt fail-closed
/// (`HaltedForManualReview`) and NOT submit a reduce-only close for the external 0.003 BTC long,
/// while an ordinary continuous in-process Velo position still closes cleanly in conservative mode.
#[test]
fn regression_10_restart_external_flatten_reopen_halts_conservative_nuke() {
    // Part A: Post-restart flatten (0.004 -> 0) + external reopen (0 -> 0.003) halts fail-closed.
    {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("reg10a.sqlite3");
        let state = MockVenueState::new(Decimal::ZERO);

        // Session 1: Velo opens 0.004 BTC long and persists an in-progress conservative nuke with
        // `attributed_positions = { BTC: 0.004 }`.
        run_with_mock_venue(
            Arc::clone(&state),
            db_path.clone(),
            |ctx, state| async move {
                ctx.execute_manual_command(&parse_command("buy 0.004").unwrap(), Some("BTC"))
                    .await
                    .expect("open 0.004 BTC Velo position");
                wait_for_position_qty(&ctx, Decimal::new(4, 3)).await;
                assert_eq!(state.coin_szi("BTC"), Decimal::new(4, 3));

                ctx.risk_gate
                    .set_paused(true, Some(&ctx.risk_engine))
                    .expect("persist pause");
                let crashed_report = NukeReport {
                    task_id: "nuke-restart-reopen-1".into(),
                    account_id: ctx.account_id.to_string(),
                    state: NukeTaskState::Canceling,
                    force_close_all: false,
                    latched: true,
                    owner_epoch: ctx.owner_epoch(),
                    created_at_ms: 1_900_000_000_000,
                    updated_at_ms: 1_900_000_000_010,
                    verified_at_ms: None,
                    scope: NukeScope::All,
                    instrument_scope: None,
                    attributed_instruments: vec!["BTC-USD-PERP.HYPERLIQUID".into()],
                    attributed_positions: BTreeMap::from([(
                        "BTC-USD-PERP.HYPERLIQUID".into(),
                        Decimal::new(4, 3),
                    )]),
                    frozen_participants: Vec::new(),
                    canceled_orders: Vec::new(),
                    reconciled_fills: Vec::new(),
                    close_attempts: Vec::new(),
                    external_orders_untouched: Vec::new(),
                    residual_positions: Vec::new(),
                    pending_intents: Vec::new(),
                    failure_reasons: Vec::new(),
                };
                let db = ctx.intent_db.as_ref().expect("intent db");
                db.upsert_nuke_task(&PersistedNukeTask {
                    task_id: crashed_report.task_id.clone(),
                    account_id: crashed_report.account_id.clone(),
                    state: crashed_report.state,
                    force_close_all: false,
                    created_at_ms: crashed_report.created_at_ms,
                    updated_at_ms: crashed_report.updated_at_ms,
                    report_json: Some(serde_json::to_string(&crashed_report).unwrap()),
                })
                .expect("persist crashed conservative nuke");
                db.flush_writes().unwrap();
            },
        );

        // While velod is down, external trader flattens Velo's 0.004 BTC long and opens an
        // external 0.003 BTC long (smaller same-side qty than pre-crash 0.004!).
        state.set_coin_szi("BTC", Decimal::ZERO);
        state.set_coin_szi("BTC", Decimal::new(3, 3));
        let actions_before_restart = state.actions().len();

        // Session 2: Crash recovery MUST halt fail-closed with ZERO reduce-only close orders!
        run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(summary) = ctx.recovery_status().nuke_task
                    && summary.task_id == "nuke-restart-reopen-1"
                    && summary.state == NukeTaskState::HaltedForManualReview
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for conservative crash recovery halt; status={:?}",
                    ctx.recovery_status().nuke_task
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(ctx.risk_gate.settings().paused);
            assert_eq!(state.coin_szi("BTC"), Decimal::new(3, 3));
            assert_eq!(
                state.actions().len(),
                actions_before_restart,
                "conservative crash recovery must NOT close external 0.003 BTC long"
            );

            // A fresh conservative `nuke --all` after restart MUST ALSO halt fail-closed without
            // closing the post-restart external 0.003 BTC long!
            let fresh = ctx
                .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
                .await
                .expect("fresh conservative nuke after restart");
            let Some(ExchangeResult::Nuke(fresh_report)) = fresh.exchange else {
                panic!("expected Nuke report");
            };
            assert_eq!(fresh_report.state, NukeTaskState::HaltedForManualReview);
            assert!(fresh_report.close_attempts.is_empty());
            assert_eq!(state.coin_szi("BTC"), Decimal::new(3, 3));
            assert_eq!(state.actions().len(), actions_before_restart);
        });
    }

    // Part B: Continuous in-process Velo-opened 0.004 BTC long (no restart gap) still closes
    // cleanly to `CompletedLatched` in conservative mode.
    {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("reg10b.sqlite3");
        let state = MockVenueState::new(Decimal::ZERO);

        run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
            ctx.execute_manual_command(&parse_command("buy 0.004").unwrap(), Some("BTC"))
                .await
                .expect("open 0.004 BTC in-process");
            wait_for_position_qty(&ctx, Decimal::new(4, 3)).await;

            let res = ctx
                .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
                .await
                .expect("in-process conservative nuke");
            let Some(ExchangeResult::Nuke(report)) = res.exchange else {
                panic!("expected Nuke report");
            };
            assert_eq!(report.state, NukeTaskState::CompletedLatched, "{report:?}");
            assert_eq!(report.close_attempts.len(), 1);
            assert_eq!(state.coin_szi("BTC"), Decimal::ZERO);
        });
    }
}

/// Regression 11 [R2 P1 #3]: Trigger-waiting (`waitingForTrigger`) and unrecognized (`Unknown`)
/// native TWAPs MUST NEVER survive verified `CompletedLatched`:
/// - External `waitingForTrigger` halts conservative mode; Velo-owned `waitingForTrigger` is
///   canceled; stubborn `waitingForTrigger` prevents `CompletedLatched` even in `--force-close-all`
///   until confirmed terminal (`terminated`).
/// - Unrecognized (`Unknown`) TWAP status fails closed (`HaltedForManualReview`) in BOTH
///   conservative and `--force-close-all` modes.
#[test]
fn regression_11_waiting_for_trigger_and_unknown_twap_statuses_fail_closed() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg11.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        let waiting_row = |twap_id: u64, status: &str| {
            json!({
                "state": {
                    "coin": "BTC",
                    "user": TEST_ACCOUNT_ADDR,
                    "side": "B",
                    "sz": "0.05",
                    "executedSz": "0.0",
                    "executedNtl": "0.0",
                    "minutes": 15,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": {
                    "status": status
                },
                "time": 1_700_000_000_000u64,
                "twapId": twap_id
            })
        };

        // 11A: External `waitingForTrigger` TWAP in conservative mode -> HaltedForManualReview!
        state
            .active_twaps
            .lock()
            .unwrap()
            .push(waiting_row(51_001, "waitingForTrigger"));
        let cons_ext = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke with external waitingForTrigger TWAP");
        let Some(ExchangeResult::Nuke(cons_ext_report)) = cons_ext.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            cons_ext_report.state,
            NukeTaskState::HaltedForManualReview,
            "external waitingForTrigger TWAP must halt conservative nuke: {cons_ext_report:?}"
        );
        assert!(cons_ext_report.verified_at_ms.is_none());
        assert!(
            cons_ext_report
                .external_orders_untouched
                .iter()
                .any(|o| o.venue_order_id.as_deref() == Some("twap:51001")),
            "expected untouched external waitingForTrigger TWAP: {:?}",
            cons_ext_report.external_orders_untouched
        );

        // 11B: Force mode while venue keeps `waitingForTrigger` stubbornly queued ->
        // MUST NOT reach CompletedLatched!
        state
            .keep_twap_activated_on_cancel
            .store(true, Ordering::SeqCst);
        let force_stubborn = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force nuke with stubborn waitingForTrigger TWAP");
        let Some(ExchangeResult::Nuke(stubborn_report)) = force_stubborn.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            stubborn_report.state,
            NukeTaskState::HaltedForManualReview,
            "remaining waitingForTrigger TWAP must prevent CompletedLatched: {stubborn_report:?}"
        );
        assert!(stubborn_report.verified_at_ms.is_none());
        assert!(
            stubborn_report
                .failure_reasons
                .iter()
                .any(|r| r.contains("51001")),
            "expected failure reason referencing TWAP 51001: {:?}",
            stubborn_report.failure_reasons
        );

        // Once cancel transitions `waitingForTrigger` -> `terminated`, force mode reaches
        // `CompletedLatched`!
        state
            .keep_twap_activated_on_cancel
            .store(false, Ordering::SeqCst);
        let force_ok = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force nuke canceling waitingForTrigger TWAP");
        let Some(ExchangeResult::Nuke(force_ok_report)) = force_ok.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            force_ok_report.state,
            NukeTaskState::CompletedLatched,
            "{force_ok_report:?}"
        );
        assert!(force_ok_report.verified_at_ms.is_some());

        // 11C: Velo-owned `waitingForTrigger` TWAP in conservative mode -> canceled and reaches
        // `CompletedLatched`!
        {
            let db = ctx.intent_db.as_ref().expect("intent db");
            let seq = db
                .record_native_attempt(
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    "TWAP BUY 0.05 BTC",
                )
                .unwrap();
            db.resolve_native_accepted(seq, "51003").unwrap();
            db.flush_writes().unwrap();
        }
        state.active_twaps.lock().unwrap().clear();
        state
            .active_twaps
            .lock()
            .unwrap()
            .push(waiting_row(51_003, "waitingForTrigger"));
        let cons_velo = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke canceling Velo-owned waitingForTrigger TWAP");
        let Some(ExchangeResult::Nuke(cons_velo_report)) = cons_velo.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            cons_velo_report.state,
            NukeTaskState::CompletedLatched,
            "Velo-owned waitingForTrigger TWAP should cancel cleanly in conservative mode: {cons_velo_report:?}"
        );

        // 11D: Unrecognized (`Unknown`, e.g. `"paused"`) TWAP status -> fails closed
        // (`HaltedForManualReview`) in BOTH conservative and `--force-close-all` modes!
        state.active_twaps.lock().unwrap().clear();
        state
            .active_twaps
            .lock()
            .unwrap()
            .push(waiting_row(51_002, "paused"));

        let cons_unk = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke with unknown TWAP status");
        let Some(ExchangeResult::Nuke(cons_unk_report)) = cons_unk.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(cons_unk_report.state, NukeTaskState::HaltedForManualReview);
        assert!(cons_unk_report.verified_at_ms.is_none());

        let force_unk = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force nuke with unknown TWAP status");
        let Some(ExchangeResult::Nuke(force_unk_report)) = force_unk.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(force_unk_report.state, NukeTaskState::HaltedForManualReview);
        assert!(force_unk_report.verified_at_ms.is_none());
        assert!(
            force_unk_report
                .failure_reasons
                .iter()
                .any(|r| r.contains("51002")),
            "expected unknown TWAP failure reason: {:?}",
            force_unk_report.failure_reasons
        );
    });
}

/// Regression 12 [R2 P2 #4]: Latest-state-per-`twap_id` reduction — when TWAP history contains
/// BOTH an older `Activated` row and a newer `Finished` row for the same `twap_id` (in either
/// order), conservative mode does NOT falsely halt, force mode does NOT send a `twapCancel`, and
/// both reach `CompletedLatched`.
#[test]
fn regression_12_twap_history_selects_latest_state_per_twap_id() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg12.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        let older_activated = json!({
            "state": {
                "coin": "BTC",
                "user": TEST_ACCOUNT_ADDR,
                "side": "B",
                "sz": "0.05",
                "executedSz": "0.01",
                "executedNtl": "500.0",
                "minutes": 10,
                "reduceOnly": false,
                "randomize": false,
                "timestamp": 1_700_000_000_000u64
            },
            "status": { "status": "activated" },
            "time": 1_700_000_000_000u64,
            "twapId": 61_001u64
        });
        let newer_finished = json!({
            "state": {
                "coin": "BTC",
                "user": TEST_ACCOUNT_ADDR,
                "side": "B",
                "sz": "0.05",
                "executedSz": "0.05",
                "executedNtl": "2500.0",
                "minutes": 10,
                "reduceOnly": false,
                "randomize": false,
                "timestamp": 1_700_000_000_000u64
            },
            "status": { "status": "finished" },
            "time": 1_700_000_060_000u64,
            "twapId": 61_001u64
        });

        for ordering in [
            vec![older_activated.clone(), newer_finished.clone()],
            vec![newer_finished, older_activated],
        ] {
            *state.active_twaps.lock().unwrap() = ordering;
            let actions_before = state.actions().len();

            let cons = ctx
                .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
                .await
                .expect("conservative nuke with finished TWAP history");
            let Some(ExchangeResult::Nuke(cons_report)) = cons.exchange else {
                panic!("expected Nuke report");
            };
            assert_eq!(
                cons_report.state,
                NukeTaskState::CompletedLatched,
                "older Activated row must not cause false conservative halt: {cons_report:?}"
            );
            assert!(cons_report.external_orders_untouched.is_empty());

            let force = ctx
                .execute_manual_command(
                    &parse_command("nuke --all --force-close-all").unwrap(),
                    None,
                )
                .await
                .expect("force nuke with finished TWAP history");
            let Some(ExchangeResult::Nuke(force_report)) = force.exchange else {
                panic!("expected Nuke report");
            };
            assert_eq!(
                force_report.state,
                NukeTaskState::CompletedLatched,
                "{force_report:?}"
            );
            for act in &state.actions()[actions_before..] {
                assert_ne!(
                    act.get("type").and_then(Value::as_str),
                    Some("twapCancel"),
                    "already-finished TWAP must NOT receive a twapCancel: {act:?}"
                );
            }
        }
    });
}

/// Regression 13 [R2 P2 #5]: `CompletedLatched` MUST NOT be published to the in-memory status
/// cache (`query status`) if the durable terminal SQLite `upsert_nuke_task` write is rejected.
#[test]
fn regression_13_rejected_terminal_sqlite_write_never_publishes_completed_latched() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg13.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    let db_path_inner = db_path.clone();
    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, _state| async move {
        // Install a SQLite trigger that rejects ONLY the terminal `completed_latched` write,
        // allowing every preceding phase (including `verifying`) to commit durably.
        {
            let conn = Connection::open_with_flags(
                &db_path_inner,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .expect("open SQLite");
            conn.execute_batch(
                "CREATE TRIGGER reject_completed_latched
                 BEFORE UPDATE ON nuke_tasks
                 WHEN NEW.state = 'completed_latched'
                 BEGIN
                     SELECT RAISE(ABORT, 'simulated terminal nuke_tasks write rejection');
                 END;",
            )
            .expect("install rejection trigger");
        }

        let err = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect_err("terminal SQLite write rejection must surface as CommandError");
        assert_eq!(err.code, "nuke_persist_failed", "{err:?}");

        // In-memory `query status` cache MUST NOT report `CompletedLatched` while SQLite is at
        // `Verifying`!
        let status_task = ctx
            .recovery_status()
            .nuke_task
            .expect("nuke_task summary present");
        assert_ne!(
            status_task.state,
            NukeTaskState::CompletedLatched,
            "query status must never claim CompletedLatched after rejected SQLite write: {status_task:?}"
        );
        assert_eq!(status_task.state, NukeTaskState::Verifying);

        let db = ctx.intent_db.as_ref().expect("intent db");
        let persisted = db.load_latest_nuke_task().unwrap().unwrap();
        assert_eq!(persisted.state, NukeTaskState::Verifying);
        assert!(ctx.risk_gate.settings().paused);
    });
}

/// Regression 14 [R3 P1 #1]: Active TWAP for an unmapped newly listed coin absent from the
/// daemon's local instrument cache MUST fail closed in account-wide `nuke --all` and
/// `--force-close-all` (`HaltedForManualReview`, NEVER `CompletedLatched`), while terminal
/// unmapped TWAPs do not block completion and single-instrument scoped `nuke` on BTC stays
/// strictly isolated.
#[test]
fn regression_14_unmapped_coin_twap_fails_closed_account_wide_and_stays_isolated_when_scoped() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg14.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        let unmapped_row = |twap_id: u64, status: &str, time: u64| {
            json!({
                "state": {
                    "coin": "NEWCOIN",
                    "user": TEST_ACCOUNT_ADDR,
                    "side": "B",
                    "sz": "12.5",
                    "executedSz": "1.25",
                    "executedNtl": "125.0",
                    "minutes": 20,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": status },
                "time": time,
                "twapId": twap_id
            })
        };

        // 14A: Active TWAP on unmapped coin `NEWCOIN` -> account-wide conservative AND
        // `--force-close-all` MUST halt fail-closed (`HaltedForManualReview`, NEVER `CompletedLatched`).
        state.active_twaps.lock().unwrap().push(unmapped_row(
            71_001,
            "activated",
            1_700_000_000_000,
        ));

        let cons = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke with unmapped active TWAP");
        let Some(ExchangeResult::Nuke(cons_report)) = cons.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            cons_report.state,
            NukeTaskState::HaltedForManualReview,
            "unmapped active TWAP must halt conservative nuke: {cons_report:?}"
        );
        assert!(cons_report.verified_at_ms.is_none());

        let force = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force nuke with unmapped active TWAP");
        let Some(ExchangeResult::Nuke(force_report)) = force.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            force_report.state,
            NukeTaskState::HaltedForManualReview,
            "unmapped active TWAP must prevent CompletedLatched even under --force-close-all: {force_report:?}"
        );
        assert!(force_report.verified_at_ms.is_none());
        assert!(
            force_report
                .failure_reasons
                .iter()
                .any(|r| r.contains("71001") && r.contains("NEWCOIN")),
            "expected explicit failure reason for unmapped TWAP 71001: {:?}",
            force_report.failure_reasons
        );

        // 14B: Scoped `nuke` on BTC stays strictly isolated from the unmapped coin's active TWAP!
        ctx.execute_manual_command(&parse_command("resume").unwrap(), None)
            .await
            .expect("resume");
        ctx.execute_manual_command(&parse_command("buy 0.004").unwrap(), Some("BTC"))
            .await
            .expect("open BTC");
        wait_for_position_qty(&ctx, Decimal::new(4, 3)).await;

        let scoped = ctx
            .execute_manual_command(&parse_command("nuke").unwrap(), Some("BTC"))
            .await
            .expect("BTC-scoped nuke with unmapped NEWCOIN TWAP");
        let Some(ExchangeResult::Nuke(scoped_report)) = scoped.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            scoped_report.state,
            NukeTaskState::CompletedLatched,
            "BTC-scoped nuke must stay isolated from unmapped coin TWAP: {scoped_report:?}"
        );
        assert_eq!(state.coin_szi("BTC"), Decimal::ZERO);

        // 14C: Account-wide `nuke --all` succeeds cleanly once the unmapped coin's latest TWAP
        // state is terminal (`finished` / `stopped`).
        state.active_twaps.lock().unwrap().push(unmapped_row(
            71_001,
            "finished",
            1_700_000_060_000,
        ));
        state
            .active_twaps
            .lock()
            .unwrap()
            .push(unmapped_row(71_002, "stopped", 1_700_000_060_000));
        let clean = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("account-wide nuke with terminal unmapped TWAPs");
        let Some(ExchangeResult::Nuke(clean_report)) = clean.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            clean_report.state,
            NukeTaskState::CompletedLatched,
            "terminal unmapped TWAPs must not block CompletedLatched: {clean_report:?}"
        );
    });
}

/// Regression 15 [R3 P2 #2]: Known Hyperliquid terminal `"stopped"` TWAP status MUST NOT trigger
/// a false conservative halt (Velo positions close cleanly to `CompletedLatched`), while genuinely
/// unrecognized wire strings still map to `Unknown` and fail closed (`HaltedForManualReview`).
#[test]
fn regression_15_stopped_twap_is_terminal_while_unrecognized_status_fails_closed() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg15.sqlite3");
    let state = MockVenueState::new(Decimal::ZERO);

    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        let twap_row = |twap_id: u64, status: &str| {
            json!({
                "state": {
                    "coin": "BTC",
                    "user": TEST_ACCOUNT_ADDR,
                    "side": "B",
                    "sz": "0.05",
                    "executedSz": "0.02",
                    "executedNtl": "1000.0",
                    "minutes": 10,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": status },
                "time": 1_700_000_030_000u64,
                "twapId": twap_id
            })
        };

        // 15A: Open Velo 0.004 BTC long while TWAP history has `"stopped"` and `"Stopped"` rows ->
        // conservative `nuke --all` closes Velo's position cleanly and reaches `CompletedLatched`!
        ctx.execute_manual_command(&parse_command("buy 0.004").unwrap(), Some("BTC"))
            .await
            .expect("open 0.004 BTC");
        wait_for_position_qty(&ctx, Decimal::new(4, 3)).await;

        *state.active_twaps.lock().unwrap() =
            vec![twap_row(81_001, "stopped"), twap_row(81_002, "Stopped")];

        let stopped_res = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke with stopped historical TWAPs");
        let Some(ExchangeResult::Nuke(stopped_report)) = stopped_res.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            stopped_report.state,
            NukeTaskState::CompletedLatched,
            "stopped historical TWAPs must not block conservative nuke: {stopped_report:?}"
        );
        assert!(stopped_report.verified_at_ms.is_some());
        assert_eq!(state.coin_szi("BTC"), Decimal::ZERO);

        // 15B: Genuinely unrecognized wire status (`"unexpectedStatus"`) still maps to `Unknown`
        // and halts fail-closed (`HaltedForManualReview`, NEVER `CompletedLatched`)!
        *state.active_twaps.lock().unwrap() = vec![twap_row(81_003, "unexpectedStatus")];

        let unknown_res = ctx
            .execute_manual_command(&parse_command("nuke --all").unwrap(), None)
            .await
            .expect("conservative nuke with unrecognized TWAP status");
        let Some(ExchangeResult::Nuke(unknown_report)) = unknown_res.exchange else {
            panic!("expected Nuke report");
        };
        assert_eq!(
            unknown_report.state,
            NukeTaskState::HaltedForManualReview,
            "unrecognized TWAP status must still fail closed: {unknown_report:?}"
        );
        assert!(unknown_report.verified_at_ms.is_none());
        assert!(
            unknown_report
                .failure_reasons
                .iter()
                .any(|r| r.contains("81003")),
            "expected failure reason for unknown TWAP 81003: {:?}",
            unknown_report.failure_reasons
        );
    });
}

/// Regression 16 [PR #21 R1 P1 #2]: When a single DEX clearinghouse snapshot contains BOTH a
/// mapped venue position (`BTC`) whose quantity exceeds stale/absent local Cache AND an unmapped
/// non-zero coin (`UNMAPPED_PERP`), `query_all_position_snapshots` MUST preserve the mapped
/// position while keeping the DEX uncovered and flagged failed so:
/// 1. `nuke --all --force-close-all` still closes `BTC` accurately using its authoritative venue
///    quantity (not dropped or sized from stale Cache), AND
/// 2. Flatness remains unverified and `nuke` halts fail-closed (`HaltedForManualReview`, NEVER
///    `CompletedLatched`).
#[test]
fn regression_16_mixed_mapped_and_unmapped_positions_closes_mapped_using_venue_qty_and_halts_fail_closed()
 {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("reg16.sqlite3");
    // Start flat so local Cache has NO BTC position at all (or stale smaller position).
    let state = MockVenueState::new(Decimal::ZERO);

    run_with_mock_venue(Arc::clone(&state), db_path, |ctx, state| async move {
        // Open a small 0.005 BTC position so local Cache holds a stale 0.005 BTC quantity.
        ctx.execute_manual_command(&parse_command("buy 0.005").unwrap(), Some("BTC"))
            .await
            .expect("open 0.005 BTC");
        wait_for_position_qty(&ctx, Decimal::new(5, 3)).await;

        // Now venue clearinghouse on the SAME default DEX holds:
        // - Mapped BTC = 0.030 (6x larger than stale local Cache 0.005!)
        // - Unmapped non-zero UNMAPPED_PERP = 2.5
        {
            let mut positions = state.positions.lock().unwrap();
            positions.insert("BTC".to_owned(), Decimal::new(30, 3));
            positions.insert("UNMAPPED_PERP".to_owned(), Decimal::new(25, 1));
        }

        let res = ctx
            .execute_manual_command(
                &parse_command("nuke --all --force-close-all").unwrap(),
                None,
            )
            .await
            .expect("force-close-all on mixed mapped + unmapped DEX");
        let Some(ExchangeResult::Nuke(report)) = res.exchange else {
            panic!("expected Nuke report");
        };

        // 1. Mapped BTC position MUST be preserved and closed accurately using authoritative
        //    venue quantity 0.030 (NOT dropped and NOT sized from stale Cache 0.005!).
        assert_eq!(
            state.coin_szi("BTC"),
            Decimal::ZERO,
            "mapped BTC position on mixed DEX must be closed completely using venue qty 0.030: {report:?}"
        );
        assert!(
            report.close_attempts.iter().any(|a| {
                a.instrument.contains("BTC")
                    && a.requested_qty == Decimal::new(30, 3)
                    && a.filled_qty == Decimal::new(30, 3)
            }),
            "expected authoritative 0.030 BTC close attempt, got: {:?}",
            report.close_attempts
        );

        // 2. Flatness MUST stay unverified and halt fail-closed (`HaltedForManualReview`,
        //    NEVER `CompletedLatched`) because of the unmapped non-zero position on the same DEX!
        assert_eq!(
            report.state,
            NukeTaskState::HaltedForManualReview,
            "mixed DEX with unmapped nonzero position must halt fail-closed: {report:?}"
        );
        assert!(report.latched);
        assert!(report.verified_at_ms.is_none());
        assert!(
            report
                .failure_reasons
                .iter()
                .any(|r| r.contains("unknown non-zero position")),
            "expected explicit unknown non-zero position failure diagnostic: {:?}",
            report.failure_reasons
        );
    });
}
