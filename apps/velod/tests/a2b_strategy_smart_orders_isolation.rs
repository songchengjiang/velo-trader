//! Post-Phase-1 PR A2b integration & edge-case test suite:
//! TS Strategy Smart-Orders (`Chase`, `Swarm`, `LocalTwap`, `CancelAlgo`, `Algos`) &
//! Strategy Instance Isolation (`item:73` / `item:70 e1217`).
//!
//! Covers all 5 A2b pillars and every required edge case strictly offline / on loopback:
//! 1. TS strategy smart-order surface (`Chase`, `Swarm`, `LocalTwap`, `CancelAlgo`, `Algos`)
//!    with host-bound strategy identity, SQLite `state_json` ownership persistence & legacy
//!    manual fallback, cross-strategy / manual ownership denial (`algo_ownership_denied`),
//!    and full manual operator visibility & cancel authority.
//! 2. Edge-case #1 — Partial fills (including late partial/full fill after cancel request /
//!    cancel timeout -> accurate cumulative fill accounting and strictly single reservation
//!    release with zero double-release and zero leak).
//! 3. Edge-case #2 — Old instance timer vs handover race (fencing blocks overdue slice timer
//!    with zero leaked children and zero smart-order inheritance by new instance).
//! 4. Edge-case #3 — Cancel-interrupted restart + active strategy parent + slow/incomplete
//!    startup snapshot (never auto-resumes strategy-owned parents, pauses safely during
//!    incomplete snapshot, reconciles & cancels open children cleanly, single release).
//! 5. Edge-case #4 — Same-name strategy replacement late fill (old instance's late fill
//!    reconciles storage/risk/reservations cleanly without leaking into the replacement
//!    instance's `on_order_event`, `on_position_event`, or `on_smart_order_event`).
//! 6. Edge-case #5 — Deterministic `ReplaySmartOrders` in BOTH Backtest (`velo-runner run`)
//!    and Replay (`velod --environment replay`) modes (identical input + fixed seed ->
//!    identical child order sequence, fills, and summary).
//! 7. V2 framing and host-side smart-order restrictions.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc::{self as std_mpsc, Receiver},
    },
    time::{Duration, Instant},
};

use arrow_array::{
    Int64Array, RecordBatch,
    builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use futures_util::{SinkExt, StreamExt};
use nautilus_model::{
    enums::OrderSide,
    identifiers::{AccountId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::Instrument,
    types::{Currency, Money},
};
use parquet::arrow::ArrowWriter;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use smart_orders::{SmartOrderParams, SmartOrderParent, SmartOrderStatus};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    task::LocalSet,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::{
    dsl::compile as parse_command,
    protocol::{Environment, ExchangeResult},
    strategy::{StrategyExecutionEvent, StrategyQuery, StrategyTrade},
    strategy_wire::{SyncWireWriter, WireReply, WireRequest},
};
use velo_engine_core::bridge::{
    BridgeLiveWaiters, BridgeSubscriptions, BridgeTelemetry, InstanceEventFilter,
    StrategyInstanceIdentity, VeloStrategyBridge,
};
use velo_storage::parent_to_persisted;
use velo_venues::{VenueCredentials, VenueEnvironment, VenueLiveOptions, VenueRegistry};
use velod::{
    live_host::{
        ActiveStrategyInstance, LIVE_NODE_TEST_LOCK, LiveNodeContext, LiveNodeHost,
        LiveNodeHostConfig,
    },
    smart_order_manager::SmartOrderManager,
};

#[path = "a2b_strategy_smart_orders_isolation/terminal_publication.rs"]
mod terminal_publication;

const TEST_PRIVATE_KEY: &str = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TEST_ACCOUNT_ADDR: &str = "0x0000000000000000000000000000000000000001";
const WAIT: Duration = Duration::from_secs(20);
static NEXT_NS: AtomicUsize = AtomicUsize::new(0);

fn dec(s: &str) -> Decimal {
    Decimal::from_str_exact(s).unwrap()
}

fn test_credentials() -> VenueCredentials {
    VenueCredentials {
        api_key: None,
        api_secret: TEST_PRIVATE_KEY.to_owned(),
        account_address: Some(TEST_ACCOUNT_ADDR.to_owned()),
        vault_address: None,
    }
}

fn run_isolated_local_test<F, Fut>(f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + 'static,
{
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = LocalSet::new();
        local.block_on(&rt, f());
    })
    .join()
    .expect("isolated local test thread panicked");
}

fn velo_cli_bin() -> PathBuf {
    let bin = Path::new(env!("CARGO_BIN_EXE_velod"))
        .with_file_name(format!("velo{}", std::env::consts::EXE_SUFFIX));
    assert!(
        bin.is_file(),
        "Expected {} next to velod; run `cargo build --locked --offline --workspace --bins`",
        bin.display()
    );
    bin
}

fn velo_runner_bin() -> PathBuf {
    let bin = Path::new(env!("CARGO_BIN_EXE_velod"))
        .with_file_name(format!("velo-runner{}", std::env::consts::EXE_SUFFIX));
    assert!(
        bin.is_file(),
        "Expected {} next to velod; run `cargo build --locked --offline --workspace --bins`",
        bin.display()
    );
    bin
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

fn attach_live_strategy_instance(
    ctx: &LiveNodeContext,
    strategy_id: StrategyId,
    inst_id: InstrumentId,
    run_epoch: u64,
    smart_orders_allowed: bool,
) -> (
    Arc<AtomicBool>,
    mpsc::UnboundedReceiver<StrategyExecutionEvent>,
) {
    let frozen = Arc::new(AtomicBool::new(false));
    let (market_tx, _market_rx) = mpsc::channel(64);
    let (exec_tx, exec_rx) = mpsc::unbounded_channel();
    let identity = StrategyInstanceIdentity {
        owner_strategy_id: strategy_id,
        owner_epoch: ctx.owner_epoch(),
        run_epoch,
    };
    let bridge = VeloStrategyBridge::new_live(
        strategy_id,
        BridgeSubscriptions {
            instrument_id: inst_id,
            quotes: true,
            trades: false,
            book_deltas: false,
            bar_types: vec![],
        },
        market_tx,
        exec_tx.clone(),
        BridgeLiveWaiters::new(),
        ctx.risk_gate(),
        velod::engine_adapters::intent_store_from_db(ctx.intent_db()),
        BridgeTelemetry::default(),
    )
    .with_instance_filter(InstanceEventFilter {
        identity: identity.clone(),
        frozen: Arc::clone(&frozen),
        stamps: ctx.order_instance_stamps(),
        smart_orders_allowed,
    });
    ctx.register_strategy_instance(ActiveStrategyInstance {
        identity,
        frozen: Arc::clone(&frozen),
        smart_orders_allowed,
        exec_tx: Some(exec_tx),
    });
    ctx.attach_strategy(bridge).unwrap();
    (frozen, exec_rx)
}

#[derive(Clone, Debug)]
struct MockOpenOrder {
    oid: u64,
    cloid: Option<String>,
    coin: String,
    side: String,
    limit_px: String,
    orig_sz: String,
    leaves_sz: String,
}

struct MockVenueState {
    next_oid: AtomicU64,
    next_tid: AtomicU64,
    open_orders: Mutex<Vec<MockOpenOrder>>,
    positions: Mutex<BTreeMap<String, Decimal>>,
    current_bid_ask: Mutex<(String, String)>,
    ws_push_tx: tokio::sync::broadcast::Sender<Value>,
    /// When `true`, venue acknowledges cancel RPC with "ok" WITHOUT emitting `canceled` update
    /// or removing the resting order, allowing tests to deterministically inject late fills or
    /// cancel timeouts!
    suppress_cancel_confirm: AtomicBool,
    twap_seen: AtomicBool,
    hold_post_twap_ch: AtomicBool,
    hide_open_orders_until_release: AtomicBool,
    release_ch: tokio::sync::Notify,
    hold_next_order_accept: AtomicBool,
    order_accept_held: AtomicBool,
    release_held_order: tokio::sync::Notify,
    cancel_request_count: AtomicUsize,
    cancel_reject_count: AtomicUsize,
}

impl MockVenueState {
    fn new(bid: &str, ask: &str) -> Arc<Self> {
        let (ws_push_tx, _) = tokio::sync::broadcast::channel(64);
        Arc::new(Self {
            next_oid: AtomicU64::new(95_000),
            next_tid: AtomicU64::new(700_000),
            open_orders: Mutex::new(Vec::new()),
            positions: Mutex::new(BTreeMap::new()),
            current_bid_ask: Mutex::new((bid.to_owned(), ask.to_owned())),
            ws_push_tx,
            suppress_cancel_confirm: AtomicBool::new(false),
            twap_seen: AtomicBool::new(false),
            hold_post_twap_ch: AtomicBool::new(false),
            hide_open_orders_until_release: AtomicBool::new(false),
            release_ch: tokio::sync::Notify::new(),
            hold_next_order_accept: AtomicBool::new(false),
            order_accept_held: AtomicBool::new(false),
            release_held_order: tokio::sync::Notify::new(),
            cancel_request_count: AtomicUsize::new(0),
            cancel_reject_count: AtomicUsize::new(0),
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

    /// Injects a partial or full fill on an open mock order identified by `oid`, updating resting
    /// state and broadcasting Hyperliquid `orderUpdates` + `userEvents` frames over WS.
    fn inject_fill_by_oid(&self, oid: u64, fill_qty: Decimal, time_ms: u64) {
        let mut orders = self.open_orders.lock().unwrap();
        let idx = orders
            .iter()
            .position(|o| o.oid == oid)
            .expect("open order must exist for injected fill");
        let order = orders[idx].clone();
        let cur_leaves = Decimal::from_str_exact(&order.leaves_sz).unwrap();
        assert!(
            fill_qty > Decimal::ZERO && fill_qty <= cur_leaves,
            "fill_qty {fill_qty} must be in (0, {cur_leaves}]"
        );
        let next_leaves = cur_leaves - fill_qty;
        let is_full = next_leaves.is_zero();
        if is_full {
            orders.remove(idx);
        } else {
            orders[idx].leaves_sz = next_leaves.normalize().to_string();
        }
        drop(orders);

        let tid = self.next_tid.fetch_add(1, Ordering::Relaxed);
        let start_pos = self.coin_szi(&order.coin).normalize().to_string();
        self.apply_fill(&order.coin, &order.side, fill_qty);

        let mut order_obj = json!({
            "coin": order.coin,
            "side": order.side,
            "limitPx": order.limit_px,
            "sz": next_leaves.normalize().to_string(),
            "oid": order.oid,
            "timestamp": time_ms,
            "origSz": order.orig_sz,
        });
        if let Some(ref c) = order.cloid {
            order_obj["cloid"] = json!(c);
        }
        let status_str = if is_full { "filled" } else { "open" };
        let _ = self.ws_push_tx.send(json!({
            "channel": "orderUpdates",
            "data": [{
                "order": order_obj,
                "status": status_str,
                "statusTimestamp": time_ms
            }]
        }));

        let mut fill_obj = json!({
            "coin": order.coin,
            "px": order.limit_px,
            "sz": fill_qty.normalize().to_string(),
            "side": order.side,
            "time": time_ms,
            "startPosition": start_pos,
            "dir": if order.side == "B" { "Open Long" } else { "Close Long" },
            "closedPnl": "0.0",
            "hash": format!("0x{tid:016x}"),
            "oid": order.oid,
            "crossed": false,
            "fee": "0.0",
            "tid": tid,
            "feeToken": "USDC",
        });
        if let Some(ref c) = order.cloid {
            fill_obj["cloid"] = json!(c);
        }
        let _ = self.ws_push_tx.send(json!({
            "channel": "userEvents",
            "data": { "fills": [fill_obj] }
        }));
    }

    /// Injects a cancel confirmation on an open mock order identified by `oid`.
    fn inject_cancel_by_oid(&self, oid: u64, time_ms: u64) {
        let mut orders = self.open_orders.lock().unwrap();
        let idx = orders
            .iter()
            .position(|o| o.oid == oid)
            .expect("open order must exist for injected cancel");
        let order = orders.remove(idx);
        drop(orders);

        let mut order_obj = json!({
            "coin": order.coin,
            "side": order.side,
            "limitPx": order.limit_px,
            "sz": order.leaves_sz,
            "oid": order.oid,
            "timestamp": time_ms,
            "origSz": order.orig_sz,
        });
        if let Some(ref c) = order.cloid {
            order_obj["cloid"] = json!(c);
        }
        let _ = self.ws_push_tx.send(json!({
            "channel": "orderUpdates",
            "data": [{
                "order": order_obj,
                "status": "canceled",
                "statusTimestamp": time_ms
            }]
        }));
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
                            "time": 1_700_000_000_000u64
                        })
                    }
                    "spotClearinghouseState" => json!({ "balances": [] }),
                    "frontendOpenOrders" | "openOrders" => {
                        if state.hide_open_orders_until_release.load(Ordering::SeqCst) {
                            json!([])
                        } else {
                            let orders = state.open_orders.lock().unwrap();
                            let list: Vec<Value> = orders
                                .iter()
                                .map(|o| {
                                    let mut obj = json!({
                                        "coin": o.coin,
                                        "side": o.side,
                                        "limitPx": o.limit_px,
                                        "sz": o.leaves_sz,
                                        "oid": o.oid,
                                        "timestamp": 1_700_000_000_000u64,
                                        "origSz": o.orig_sz,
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
                    }
                    "twapHistory" => {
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
                let mut push_rx = state.ws_push_tx.subscribe();
                let mut local_held: Option<(Vec<MockOpenOrder>, Value, Vec<Value>)> = None;
                loop {
                    let msg = tokio::select! {
                        incoming = ws.next() => {
                            match incoming {
                                Some(Ok(m)) => m,
                                _ => break,
                            }
                        }
                        Ok(pushed) = push_rx.recv() => {
                            let _ = ws.send(Message::Text(pushed.to_string().into())).await;
                            continue;
                        }
                        () = async {
                            if local_held.is_some() {
                                state.release_held_order.notified().await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        } => {
                            if let Some((new_orders, reply, pushes)) = local_held.take() {
                                state.open_orders.lock().unwrap().extend(new_orders);
                                state.order_accept_held.store(false, Ordering::SeqCst);
                                let _ = ws.send(Message::Text(reply.to_string().into())).await;
                                for push in pushes {
                                    let _ = ws.send(Message::Text(push.to_string().into())).await;
                                }
                            }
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
                            let action_type =
                                action.get("type").and_then(Value::as_str).unwrap_or("");

                            let mut ws_pushes: Vec<Value> = Vec::new();
                            let mut held_orders: Option<Vec<MockOpenOrder>> = None;
                            let response_payload = match action_type {
                                "order" => {
                                    let orders = action
                                        .get("orders")
                                        .and_then(Value::as_array)
                                        .cloned()
                                        .unwrap_or_default();
                                    let hold_this_order =
                                        state.hold_next_order_accept.swap(false, Ordering::SeqCst);
                                    let mut staged_orders = Vec::new();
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
                                        let mock_order = MockOpenOrder {
                                            oid,
                                            cloid: cloid.clone(),
                                            coin: coin.to_owned(),
                                            side: side_str.to_owned(),
                                            limit_px: limit_px.clone(),
                                            orig_sz: sz.clone(),
                                            leaves_sz: sz.clone(),
                                        };
                                        if hold_this_order {
                                            staged_orders.push(mock_order);
                                        } else {
                                            state.open_orders.lock().unwrap().push(mock_order);
                                        }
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
                                    if hold_this_order {
                                        held_orders = Some(staged_orders);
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
                                    let suppress =
                                        state.suppress_cancel_confirm.load(Ordering::SeqCst);
                                    let mut orders = state.open_orders.lock().unwrap();
                                    let mut statuses = Vec::new();
                                    let mut updates = Vec::new();
                                    for cancel in action["cancels"].as_array().unwrap() {
                                        state.cancel_request_count.fetch_add(1, Ordering::SeqCst);
                                        let index = orders.iter().position(|order| {
                                            cancel["o"].as_u64() == Some(order.oid)
                                                || order.cloid.as_deref().is_some_and(|cloid| {
                                                    cancel["cloid"].as_str() == Some(cloid)
                                                })
                                        });
                                        let Some(index) = index else {
                                            state
                                                .cancel_reject_count
                                                .fetch_add(1, Ordering::SeqCst);
                                            statuses.push(json!({ "error": "Order was never placed, already canceled, or filled." }));
                                            continue;
                                        };
                                        statuses.push(json!("success"));
                                        if suppress {
                                            continue;
                                        }
                                        let order = orders.remove(index);
                                        let mut order_obj = json!({
                                            "coin": order.coin,
                                            "side": order.side,
                                            "limitPx": order.limit_px,
                                            "sz": order.leaves_sz,
                                            "oid": order.oid,
                                            "timestamp": 1_700_000_000_010u64,
                                            "origSz": order.orig_sz,
                                        });
                                        if let Some(ref c) = order.cloid {
                                            order_obj["cloid"] = json!(c);
                                        }
                                        updates.push(json!({
                                            "order": order_obj,
                                            "status": "canceled",
                                            "statusTimestamp": 1_700_000_000_010u64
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
                                _ => json!({ "status": "ok", "response": { "type": "default" } }),
                            };

                            let reply = json!({
                                "channel": "post",
                                "data": {
                                    "id": req_id,
                                    "response": {
                                        "type": "action",
                                        "payload": response_payload
                                    }
                                }
                            });
                            if let Some(staged) = held_orders {
                                local_held = Some((staged, reply, ws_pushes));
                                state.order_accept_held.store(true, Ordering::SeqCst);
                            } else {
                                let _ = ws.send(Message::Text(reply.to_string().into())).await;
                                for push in ws_pushes {
                                    let _ = ws.send(Message::Text(push.to_string().into())).await;
                                }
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

fn build_mock_live_host(
    http_addr: SocketAddr,
    ws_addr: SocketAddr,
    db_path: &Path,
    max_market_exposure: Option<Decimal>,
) -> LiveNodeHost {
    let registry = VenueRegistry::with_defaults();
    let cfg = LiveNodeHostConfig {
        trader_id: TraderId::from("TRADER-A2B"),
        venue: Venue::from("HYPERLIQUID"),
        venue_env: VenueEnvironment::Testnet,
        account_id: AccountId::from("HYPERLIQUID-A2B-001"),
        live_options: VenueLiveOptions {
            environment: VenueEnvironment::Testnet,
            connect_execution: true,
            account_id: Some(AccountId::from("HYPERLIQUID-A2B-001")),
            base_url_http: Some(format!("http://{http_addr}")),
            base_url_ws: Some(format!("ws://{ws_addr}")),
            ..VenueLiveOptions::default()
        },
        credentials: Some(test_credentials()),
        intent_db_path: Some(db_path.to_path_buf()),
        preopened_intent_db: None,
        max_order_notional: None,
        max_market_exposure,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        clear_risk_limits: false,
        defer_risk_limit_commit: false,
        max_order_submit_rate: None,
        max_order_modify_rate: None,
    };
    let mut host = LiveNodeHost::build(&registry, cfg).unwrap();
    host.set_initial_reconcile_grace(Duration::from_millis(50));
    host
}

// ---------------------------------------------------------------------------
// Test 1: Typed Strategy Smart-Order Surface, Host-Bound Ownership, Isolation,
//         Manual Authority, and Legacy state_json Backward Compatibility
// ---------------------------------------------------------------------------

#[test]
fn strategy_smart_orders_surface_ownership_isolation_and_manual_authority_paper() {
    run_isolated_local_test(|| async {
        let registry = VenueRegistry::with_defaults();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-A2B-PAPER"),
            Venue::from("HYPERLIQUID"),
            Money::new(100_000.0, Currency::USDC()),
            true,
            None,
            None,
            Some(dec("50000")),
        )
        .unwrap();
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        mgr.set_test_clock_ms(Some(10_000));

        let inst = ctx.resolve_instrument("BTC").unwrap();
        let inst_id = inst.id();
        let alpha_id = StrategyId::from("VELO-STRAT-alpha");
        let beta_id = StrategyId::from("VELO-STRAT-beta");

        let (_alpha_frozen, mut alpha_rx) =
            attach_live_strategy_instance(&ctx, alpha_id, inst_id, 1, true);
        let (_beta_frozen, _beta_rx) =
            attach_live_strategy_instance(&ctx, beta_id, inst_id, 1, true);

        // 1. Submit a manual Chase smart order (`owner_strategy_id == None`).
        let manual_cmd = parse_command("chase buy 0.01 to 49000 for BTC").unwrap();
        let manual_summary = mgr.submit_command(&manual_cmd, Some("BTC")).await.unwrap();
        assert_eq!(manual_summary.owner_strategy_id, None);

        // 2. Strategy Alpha submits typed Chase, Swarm, and LocalTwap (zero DSL!).
        let alpha_chase_exec = ctx
            .execute_strategy_trade_with_epoch(
                alpha_id,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    target: "49000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(2),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap();
        let ExchangeResult::SmartOrder(alpha_chase) = alpha_chase_exec.exchange.unwrap() else {
            panic!("expected ExchangeResult::SmartOrder for Chase");
        };
        assert_eq!(
            alpha_chase.owner_strategy_id.as_deref(),
            Some("VELO-STRAT-alpha")
        );

        let alpha_swarm_exec = ctx
            .execute_strategy_trade_with_epoch(
                alpha_id,
                1,
                &StrategyTrade::Swarm {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    slices: 2,
                    irregular: true,
                    seed: Some(777),
                    duration_ms: Some(10_000),
                    limit_price: Some("49000".into()),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap();
        let ExchangeResult::SmartOrder(alpha_swarm) = alpha_swarm_exec.exchange.unwrap() else {
            panic!("expected ExchangeResult::SmartOrder for Swarm");
        };
        assert_eq!(
            alpha_swarm.owner_strategy_id.as_deref(),
            Some("VELO-STRAT-alpha")
        );

        let alpha_twap_exec = ctx
            .execute_strategy_trade_with_epoch(
                alpha_id,
                1,
                &StrategyTrade::LocalTwap {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    slices: 2,
                    duration_ms: Some(10_000),
                    limit_price: Some("49000".into()),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap();
        let ExchangeResult::SmartOrder(alpha_twap) = alpha_twap_exec.exchange.unwrap() else {
            panic!("expected ExchangeResult::SmartOrder for LocalTwap");
        };
        assert_eq!(
            alpha_twap.owner_strategy_id.as_deref(),
            Some("VELO-STRAT-alpha")
        );

        // 3. Strategy Beta submits its own Chase smart order.
        let beta_chase_exec = ctx
            .execute_strategy_trade_with_epoch(
                beta_id,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    target: "49000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: None,
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap();
        let ExchangeResult::SmartOrder(beta_chase) = beta_chase_exec.exchange.unwrap() else {
            panic!("expected ExchangeResult::SmartOrder for Beta Chase");
        };
        assert_eq!(
            beta_chase.owner_strategy_id.as_deref(),
            Some("VELO-STRAT-beta")
        );

        // 4. Isolation on `Algos` query: each strategy sees ONLY its own smart orders.
        let alpha_algos = mgr
            .query_parents_for_strategy(alpha_id, ctx.owner_epoch(), 1, None)
            .unwrap();
        assert_eq!(alpha_algos.len(), 3);
        assert!(
            alpha_algos
                .iter()
                .all(|a| a.owner_strategy_id.as_deref() == Some("VELO-STRAT-alpha"))
        );

        let beta_algos = mgr
            .query_parents_for_strategy(beta_id, ctx.owner_epoch(), 1, None)
            .unwrap();
        assert_eq!(beta_algos.len(), 1);
        assert_eq!(beta_algos[0].parent_id, beta_chase.parent_id);

        // Manual operator view sees ALL 5 smart orders with explicit `owner_strategy_id`.
        let all_algos = mgr.query_parents(None).unwrap();
        assert_eq!(all_algos.len(), 5);
        assert!(
            all_algos
                .iter()
                .any(|a| a.parent_id == manual_summary.parent_id && a.owner_strategy_id.is_none())
        );

        // 5. Isolation on `CancelAlgo`: Alpha CANNOT cancel Beta's or manual operator's smart order!
        let err_manual = ctx
            .execute_strategy_trade_with_epoch(
                alpha_id,
                1,
                &StrategyTrade::CancelAlgo {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    parent_id: manual_summary.parent_id.clone(),
                },
                &inst,
            )
            .await
            .unwrap_err();
        assert_eq!(err_manual.code, "algo_ownership_denied");

        let err_beta = ctx
            .execute_strategy_trade_with_epoch(
                alpha_id,
                1,
                &StrategyTrade::CancelAlgo {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    parent_id: beta_chase.parent_id.clone(),
                },
                &inst,
            )
            .await
            .unwrap_err();
        assert_eq!(err_beta.code, "algo_ownership_denied");

        // 6. Alpha CAN cancel its own smart order and receives `SmartOrderUpdated`.
        let canceled_alpha = ctx
            .execute_strategy_trade_with_epoch(
                alpha_id,
                1,
                &StrategyTrade::CancelAlgo {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    parent_id: alpha_chase.parent_id.clone(),
                },
                &inst,
            )
            .await
            .unwrap();
        let ExchangeResult::SmartOrder(canceled_summary) = canceled_alpha.exchange.unwrap() else {
            panic!("expected SmartOrder summary");
        };
        assert_eq!(canceled_summary.status, "canceled");

        let mut saw_alpha_so_event = false;
        while let Ok(ev) = alpha_rx.try_recv() {
            if let StrategyExecutionEvent::SmartOrderUpdated(so) = ev
                && so.parent.parent_id == alpha_chase.parent_id
            {
                saw_alpha_so_event = true;
            }
        }
        assert!(
            saw_alpha_so_event,
            "owning strategy must receive SmartOrderUpdated events when the host allows smart orders"
        );

        // 7. Manual operator retains full authority to cancel Beta's strategy-owned smart order!
        let manual_cancel_beta = mgr.cancel_parent(&beta_chase.parent_id).await.unwrap();
        assert_eq!(manual_cancel_beta.status, "canceled");
        assert_eq!(
            manual_cancel_beta.owner_strategy_id.as_deref(),
            Some("VELO-STRAT-beta")
        );

        // Clean up remaining parents before shutdown.
        let _ = mgr.cancel_parent(&manual_summary.parent_id).await;
        let _ = mgr.cancel_parent(&alpha_swarm.parent_id).await;
        let _ = mgr.cancel_parent(&alpha_twap.parent_id).await;
        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
    });
}

// ---------------------------------------------------------------------------
// Test 2 (Edge-Case #1): Partial Fills + Late Partial/Full Fill After Cancel
//                        Request / Timeout -> Strictly Single Reservation Release
// ---------------------------------------------------------------------------

#[test]
fn partial_fill_and_late_fill_after_cancel_request_releases_reservation_strictly_once() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("edge1_partial_fills.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        let inst = ctx.resolve_instrument("BTC").unwrap();
        let inst_id = inst.id();
        let alpha_id = StrategyId::from("VELO-STRAT-alpha");
        let (_frozen, _rx) = attach_live_strategy_instance(&ctx, alpha_id, inst_id, 1, true);

        // --- Scenario A: Partial fill -> cancel requested (venue delays cancel) -> late partial fill -> cancel confirms ---
        let exec_a = ctx
            .execute_strategy_trade_with_epoch(
                alpha_id,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.04".into(),
                    target: "50000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap();
        let ExchangeResult::SmartOrder(parent_a) = exec_a.exchange.unwrap() else {
            panic!("expected SmartOrder");
        };
        assert!(
            ctx.risk_gate
                .has_parent_algo_reservation(&parent_a.parent_id)
        );
        assert_eq!(
            ctx.risk_gate.parent_algo_release_count(&parent_a.parent_id),
            0
        );

        // Wait for child order to rest on mock venue.
        let child_a = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(o) = state.open_orders.lock().unwrap().first().cloned() {
                    return o;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("child A resting");

        // 1. Inject initial partial fill (0.015 BTC) while order remains open.
        state.inject_fill_by_oid(child_a.oid, dec("0.015"), 1_700_000_001_000);
        timeout(Duration::from_secs(5), async {
            loop {
                let list = mgr.query_parents(None).unwrap();
                if let Some(p) = list.iter().find(|p| p.parent_id == parent_a.parent_id)
                    && p.filled_qty == dec("0.015")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("partial fill reflected on parent A");
        // Reservation MUST remain held while child is still open!
        assert!(
            ctx.risk_gate
                .has_parent_algo_reservation(&parent_a.parent_id)
        );
        assert_eq!(
            ctx.risk_gate.parent_algo_release_count(&parent_a.parent_id),
            0
        );

        // 2. Suppress cancel confirmation to simulate cancel timeout / in-flight cancel race.
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
        let cancel_req = mgr
            .cancel_strategy_parents_for_stop_or_handover(
                alpha_id,
                None,
                tokio::time::Instant::now() + Duration::from_millis(120),
                false,
                false,
            )
            .await
            .unwrap();
        let _ = cancel_req;

        // Parent A must still be `canceling` and reservation STILL held (never early-released on timeout!).
        let mid_a = mgr
            .query_parents(None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == parent_a.parent_id)
            .unwrap();
        assert_eq!(mid_a.status, "canceling");
        assert!(
            ctx.risk_gate
                .has_parent_algo_reservation(&parent_a.parent_id)
        );
        assert_eq!(
            ctx.risk_gate.parent_algo_release_count(&parent_a.parent_id),
            0
        );

        // 3. Inject late partial fill (0.010 BTC) AFTER cancel request/timeout, followed by cancel confirm.
        state.inject_fill_by_oid(child_a.oid, dec("0.010"), 1_700_000_002_000);
        tokio::time::sleep(Duration::from_millis(60)).await;
        // Still open -> still held!
        assert!(
            ctx.risk_gate
                .has_parent_algo_reservation(&parent_a.parent_id)
        );
        assert_eq!(
            ctx.risk_gate.parent_algo_release_count(&parent_a.parent_id),
            0
        );

        state.inject_cancel_by_oid(child_a.oid, 1_700_000_003_000);
        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == parent_a.parent_id)
                    .unwrap();
                if p.status == "canceled" {
                    assert_eq!(p.filled_qty, dec("0.025"));
                    assert_eq!(p.remaining_qty, dec("0.015"));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("parent A converged to canceled");
        assert!(
            !ctx.risk_gate
                .has_parent_algo_reservation(&parent_a.parent_id)
        );
        assert_eq!(
            ctx.risk_gate.parent_algo_release_count(&parent_a.parent_id),
            1,
            "reservation must be released strictly once"
        );

        // --- Scenario B: Cancel requested/timed out, then LATE FULL FILL completes order ---
        let beta_id = StrategyId::from("VELO-STRAT-beta");
        let (_frozen_b, _rx_b) = attach_live_strategy_instance(&ctx, beta_id, inst_id, 1, true);
        let exec_b = ctx
            .execute_strategy_trade_with_epoch(
                beta_id,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    target: "50000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap();
        let ExchangeResult::SmartOrder(parent_b) = exec_b.exchange.unwrap() else {
            panic!("expected SmartOrder B");
        };
        let child_b = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(o) = state.open_orders.lock().unwrap().first().cloned() {
                    return o;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("child B resting");

        let _ = mgr
            .cancel_strategy_parents_for_stop_or_handover(
                beta_id,
                None,
                tokio::time::Instant::now() + Duration::from_millis(120),
                false,
                false,
            )
            .await
            .unwrap();
        assert!(
            ctx.risk_gate
                .has_parent_algo_reservation(&parent_b.parent_id)
        );

        // Late full fill arrives before cancel completes!
        state.inject_fill_by_oid(child_b.oid, dec("0.02"), 1_700_000_004_000);
        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == parent_b.parent_id)
                    .unwrap();
                if p.status == "completed" {
                    assert_eq!(p.filled_qty, dec("0.02"));
                    assert_eq!(p.remaining_qty, Decimal::ZERO);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("parent B converged to completed on late full fill");
        assert!(
            !ctx.risk_gate
                .has_parent_algo_reservation(&parent_b.parent_id)
        );
        assert_eq!(
            ctx.risk_gate.parent_algo_release_count(&parent_b.parent_id),
            1,
            "late full fill must release reservation strictly once"
        );

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

// ---------------------------------------------------------------------------
// Test 3 (Edge-Case #2): Old Instance Timer vs Handover Race
// ---------------------------------------------------------------------------

#[test]
fn old_instance_timer_vs_handover_race_fences_children_and_blocks_inheritance() {
    run_isolated_local_test(|| async {
        let registry = VenueRegistry::with_defaults();
        let host = LiveNodeHost::build_paper(
            &registry,
            TraderId::from("TRADER-A2B-RACE"),
            Venue::from("HYPERLIQUID"),
            Money::new(100_000.0, Currency::USDC()),
            true,
            None,
            None,
            Some(dec("50000")),
        )
        .unwrap();
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        mgr.set_test_clock_ms(Some(1_000));

        let inst = ctx.resolve_instrument("BTC").unwrap();
        let inst_id = inst.id();
        let old_id = StrategyId::from("VELO-STRAT-old");
        let (_old_frozen, _old_rx) = attach_live_strategy_instance(&ctx, old_id, inst_id, 1, true);

        // Submit a 4-slice LocalTwap (slice 0 immediately at t=1000, slice 1 at t=2000, ...).
        let exec = ctx
            .execute_strategy_trade_with_epoch(
                old_id,
                1,
                &StrategyTrade::LocalTwap {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.04".into(),
                    slices: 4,
                    duration_ms: Some(4_000),
                    limit_price: None,
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap();
        let ExchangeResult::SmartOrder(parent) = exec.exchange.unwrap() else {
            panic!("expected SmartOrder");
        };

        // Wait for slice 0 to fill on the simulated paper exchange.
        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == parent.parent_id)
                    .unwrap();
                if p.filled_qty >= dec("0.01") && p.active_child_id.is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("slice 0 filled");

        let orders_before_race = ctx
            .cache
            .borrow()
            .orders(None, None, Some(&old_id), None, None)
            .len();
        assert_eq!(
            orders_before_race, 1,
            "only slice 0 should exist before handover"
        );

        // RACE: Freeze/fence old instance right as slice 1 becomes due on the smart-order timer!
        mgr.fence_strategy_parents(old_id, ctx.owner_epoch(), 1);
        mgr.set_test_clock_ms(Some(2_500)); // Past slice 1's 2000ms schedule!
        tokio::time::sleep(Duration::from_millis(80)).await;

        let orders_after_timer = ctx
            .cache
            .borrow()
            .orders(None, None, Some(&old_id), None, None)
            .len();
        assert_eq!(
            orders_after_timer, 1,
            "fenced old instance must NOT emit slice 1 when timer fires during handover"
        );

        // Complete handover cancel reconciliation.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        ctx.cancel_strategy_orders_for_handover(old_id, Some(inst_id), deadline)
            .await
            .unwrap();

        let final_parent = mgr
            .query_parents(None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == parent.parent_id)
            .unwrap();
        assert_eq!(final_parent.status, "canceled");
        assert!(!ctx.risk_gate.has_parent_algo_reservation(&parent.parent_id));
        assert_eq!(
            ctx.risk_gate.parent_algo_release_count(&parent.parent_id),
            1
        );

        // Mount replacement strategy (new target or same strategy with run_epoch=2): inherits ZERO parents!
        let new_id = StrategyId::from("VELO-STRAT-new");
        let (_new_frozen, _new_rx) = attach_live_strategy_instance(&ctx, new_id, inst_id, 2, true);
        assert!(
            mgr.query_parents_for_strategy(new_id, ctx.owner_epoch(), 2, None)
                .unwrap()
                .is_empty(),
            "handover target must NOT inherit old instance's smart orders"
        );
        assert!(
            mgr.query_parents_for_strategy(old_id, ctx.owner_epoch(), 2, None)
                .unwrap()
                .is_empty(),
            "same-name replacement epoch must NOT inherit old epoch's smart orders"
        );

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
    });
}

// ---------------------------------------------------------------------------
// Test 4 (Edge-Case #3): Cancel-Interrupted Restart + Active Strategy Parent
//                        + Slow/Incomplete Startup Snapshot Recovery
// ---------------------------------------------------------------------------

#[test]
fn cancel_interrupted_restart_and_slow_snapshot_never_auto_resumes_strategy_parents() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("edge3_restart.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let alpha_id = StrategyId::from("VELO-STRAT-alpha");

        // --- Run 1: Create two strategy-owned smart orders with open children on the mock venue ---
        let (canceling_pid, active_pid) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst = ctx.resolve_instrument("BTC").unwrap();
            let (_frozen, _rx) = attach_live_strategy_instance(&ctx, alpha_id, inst.id(), 1, true);

            // Suppress cancel confirmations so `canceling_pid` stays mid-cancel at simulated crash.
            state.suppress_cancel_confirm.store(true, Ordering::SeqCst);

            let p1 = match ctx
                .execute_strategy_trade_with_epoch(
                    alpha_id,
                    1,
                    &StrategyTrade::Chase {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.02".into(),
                        target: "50000".into(),
                        duration_ms: Some(60_000),
                        repeg_threshold_ticks: Some(10),
                        reduce_only: false,
                    },
                    &inst,
                )
                .await
                .unwrap()
                .exchange
                .unwrap()
            {
                ExchangeResult::SmartOrder(s) => s,
                other => panic!("expected SmartOrder, got {other:?}"),
            };

            let p2 = match ctx
                .execute_strategy_trade_with_epoch(
                    alpha_id,
                    1,
                    &StrategyTrade::Chase {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.02".into(),
                        target: "49990".into(),
                        duration_ms: Some(60_000),
                        repeg_threshold_ticks: Some(10),
                        reduce_only: false,
                    },
                    &inst,
                )
                .await
                .unwrap()
                .exchange
                .unwrap()
            {
                ExchangeResult::SmartOrder(s) => s,
                other => panic!("expected SmartOrder, got {other:?}"),
            };

            timeout(Duration::from_secs(5), async {
                loop {
                    if state.open_orders.lock().unwrap().len() >= 2 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("both strategy children resting on mock venue");

            // Request cancel on p1 only (interrupted by crash before cancel confirms!).
            let _ =
                tokio::time::timeout(Duration::from_millis(150), mgr.cancel_parent(&p1.parent_id))
                    .await;

            // Verify SQLite has p1=Canceling and p2=Active with owner_strategy_id persisted.
            let db = ctx.intent_db().unwrap();
            let rows = db.load_active_smart_order_parents().unwrap();
            let row1 = rows.iter().find(|r| r.parent_id == p1.parent_id).unwrap();
            let dec1: SmartOrderParent = velod::persisted_to_parent(row1).unwrap();
            assert_eq!(dec1.status, SmartOrderStatus::Canceling);
            assert_eq!(dec1.owner_strategy_id.as_deref(), Some("VELO-STRAT-alpha"));

            let row2 = rows.iter().find(|r| r.parent_id == p2.parent_id).unwrap();
            let dec2: SmartOrderParent = velod::persisted_to_parent(row2).unwrap();
            assert_eq!(dec2.status, SmartOrderStatus::Active);
            assert_eq!(dec2.owner_strategy_id.as_deref(), Some("VELO-STRAT-alpha"));

            // Also persist a legacy manual row without `owner_strategy_id` in SQLite to prove
            // backward-compatible deserialization as `None`.
            let legacy_parent = SmartOrderParent::new_chase(
                SmartOrderParams {
                    parent_id: "ALGO-LEGACY-MANUAL".into(),
                    account_id: ctx.account_id.to_string(),
                    instrument_id: inst.id().to_string(),
                    side: OrderSide::Buy,
                    reduce_only: false,
                    total_qty: dec("0.01"),
                    size_increment: dec("0.0001"),
                    price_increment: dec("0.1"),
                    deadline_ms: None,
                    price_bound: Some(dec("48000")),
                    owner_epoch: ctx.owner_epoch(),
                    run_epoch: 1,
                    seed: 1,
                    now_ms: 1_000,
                },
                5,
            )
            .unwrap();
            let mut legacy_row = parent_to_persisted(&legacy_parent).unwrap();
            let mut v: Value = serde_json::from_str(&legacy_row.state_json).unwrap();
            v.as_object_mut().unwrap().remove("owner_strategy_id");
            v["status"] = json!("completed");
            legacy_row.status = "completed".into();
            legacy_row.state_json = v.to_string();
            db.upsert_smart_order_parent(&legacy_row).unwrap();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (p1.parent_id, p2.parent_id)
        };

        // --- Run 2: Restart with slow/incomplete startup snapshot first, then release snapshot ---
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        // While startup snapshot is still incomplete (`hold_post_twap_ch == true`), verify
        // zero new orders were submitted on the mock venue!
        let open_during_slow_snapshot = state.open_orders.lock().unwrap().len();
        assert_eq!(
            open_during_slow_snapshot, 2,
            "slow startup snapshot must NOT submit any new slices for recovered strategy parents"
        );

        // Now release the startup snapshot -> `complete_deferred_startup_recovery` runs!
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                let parents = mgr2.query_parents(None).unwrap();
                let p1 = parents.iter().find(|p| p.parent_id == canceling_pid);
                let p2 = parents.iter().find(|p| p.parent_id == active_pid);
                if let (Some(p1), Some(p2)) = (p1, p2)
                    && p1.status == "canceled"
                    && p1.active_child_id.is_none()
                    && p2.status == "halted"
                    && p2.active_child_id.is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .expect("both recovered strategy parents converged cleanly after snapshot completion");

        // Zero open orders left on the mock venue!
        assert!(
            state.open_orders.lock().unwrap().is_empty(),
            "all leftover strategy children must be canceled after restart recovery"
        );

        // Verify reservations released at most once (and zero remaining reservation).
        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&canceling_pid));
        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&active_pid));
        assert!(ctx2.risk_gate.parent_algo_release_count(&canceling_pid) <= 1);
        assert!(ctx2.risk_gate.parent_algo_release_count(&active_pid) <= 1);

        // Verify legacy row without `owner_strategy_id` deserialized as manual (`None`).
        let all_parents = mgr2.query_parents(None).unwrap();
        let legacy = all_parents
            .iter()
            .find(|p| p.parent_id == "ALGO-LEGACY-MANUAL")
            .expect("legacy manual row visible");
        assert_eq!(legacy.owner_strategy_id, None);

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

// ---------------------------------------------------------------------------
// Test 5 (Edge-Case #4): Same-Name Strategy Replacement Late Fill
// ---------------------------------------------------------------------------

#[test]
fn same_name_strategy_replacement_late_fill_reconciles_without_leaking_to_new_instance() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("edge4_same_name_late_fill.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        let inst = ctx.resolve_instrument("BTC").unwrap();
        let inst_id = inst.id();
        let same_sid = StrategyId::from("VELO-STRAT-same");

        // --- Instance 1 (`run_epoch = 1`) submits a Chase smart order ---
        let (frozen_1, _rx_1) = attach_live_strategy_instance(&ctx, same_sid, inst_id, 1, true);
        let p1 = match ctx
            .execute_strategy_trade_with_epoch(
                same_sid,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    target: "50000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap()
            .exchange
            .unwrap()
        {
            ExchangeResult::SmartOrder(s) => s,
            other => panic!("expected SmartOrder, got {other:?}"),
        };

        let child_1 = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(o) = state.open_orders.lock().unwrap().first().cloned() {
                    return o;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("instance 1 child resting");

        // Freeze & stop Instance 1 while mock venue delays cancel so child_1 stays resting.
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
        frozen_1.store(true, Ordering::Release);
        mgr.fence_strategy_parents(same_sid, ctx.owner_epoch(), 1);
        let _ = mgr
            .cancel_strategy_parents_for_stop_or_handover(
                same_sid,
                Some((ctx.owner_epoch(), 1)),
                tokio::time::Instant::now() + Duration::from_millis(120),
                false,
                false,
            )
            .await
            .unwrap();
        ctx.unregister_strategy_instance(same_sid, ctx.owner_epoch(), 1);
        ctx.remove_strategy(&same_sid).unwrap();

        // --- Instance 2 mounts with EXACT SAME `strategy_id`, newer `run_epoch = 2` ---
        let (_frozen_2, mut rx_2) = attach_live_strategy_instance(&ctx, same_sid, inst_id, 2, true);
        assert!(
            mgr.query_parents_for_strategy(same_sid, ctx.owner_epoch(), 2, None)
                .unwrap()
                .is_empty(),
            "Instance 2 must NOT see Instance 1's smart order"
        );

        // Cancel-all must use the same stamp check as event delivery, even
        // though the old child still belongs to the same strategy ID.
        let result = ctx
            .execute_strategy_trade_with_epoch(
                same_sid,
                2,
                &StrategyTrade::CancelAllOwned {},
                &inst,
            )
            .await
            .unwrap();
        let Some(ExchangeResult::CancelBatch(batch)) = result.exchange else {
            panic!()
        };
        assert!(batch.items.is_empty());
        // Now inject the LATE FULL FILL on Instance 1's child order!
        state.inject_fill_by_oid(child_1.oid, dec("0.02"), 1_700_000_010_000);

        // Wait for storage/SmartOrderManager/risk_gate to reconcile Instance 1's late fill.
        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == p1.parent_id)
                    .unwrap();
                if p.status == "completed" {
                    assert_eq!(p.filled_qty, dec("0.02"));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("Instance 1 parent reconciled on late fill");

        assert!(!ctx.risk_gate.has_parent_algo_reservation(&p1.parent_id));
        assert_eq!(ctx.risk_gate.parent_algo_release_count(&p1.parent_id), 1);

        // Give the message bus a moment and assert Instance 2 received ZERO leaked events!
        tokio::time::sleep(Duration::from_millis(80)).await;
        let mut leaked_events = Vec::new();
        while let Ok(ev) = rx_2.try_recv() {
            leaked_events.push(ev);
        }
        assert!(
            leaked_events.is_empty(),
            "Instance 2 reusing same strategy_id MUST NOT receive Instance 1's late fill/position/smart-order events, got: {leaked_events:?}"
        );

        // Sanity check: Instance 2's OWN smart order DOES deliver events to `rx_2`!
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        let p2 = match ctx
            .execute_strategy_trade_with_epoch(
                same_sid,
                2,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    target: "49990".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap()
            .exchange
            .unwrap()
        {
            ExchangeResult::SmartOrder(s) => s,
            other => panic!("expected SmartOrder 2, got {other:?}"),
        };
        let mut saw_p2_event = false;
        timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(StrategyExecutionEvent::SmartOrderUpdated(so)) = rx_2.try_recv()
                    && so.parent.parent_id == p2.parent_id
                {
                    saw_p2_event = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("Instance 2 receives its own SmartOrderUpdated event");
        assert!(saw_p2_event);

        let _ = mgr.cancel_parent(&p2.parent_id).await;
        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

// ---------------------------------------------------------------------------
// Test 6: strategy_wire v2 framing.

#[test]
fn strategy_wire_v2_has_no_capability_negotiation() {
    let inst_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    assert_eq!(velo_command::strategy_wire::WIRE_VERSION, 2);
    let v2_start = WireRequest::Start {
        session: velo_command::strategy_wire::Session::all(inst_id),
        bar_type: None,
        indicator_bars: BTreeMap::new(),
        bar_type_table: Vec::new(),
        initial_params: BTreeMap::new(),
    };
    let mut encoded_v2_start = Vec::new();
    SyncWireWriter::new(&mut encoded_v2_start)
        .write_request(&v2_start)
        .unwrap();
    assert!(
        !encoded_v2_start
            .windows(b"capabilities".len())
            .any(|w| w == b"capabilities"),
        "Start frame MUST omit `capabilities` key"
    );

    let v2_ready = WireReply::Ready {
        callbacks: Default::default(),
        indicators: Default::default(),
        execution_callbacks: false,
        param_schema: BTreeMap::new(),
        initial_params: BTreeMap::new(),
        commands: Vec::new(),
    };
    let mut encoded_v2_ready = Vec::new();
    SyncWireWriter::new(&mut encoded_v2_ready)
        .write_reply(&v2_ready)
        .unwrap();
    assert!(
        !encoded_v2_ready
            .windows(b"capabilities".len())
            .any(|w| w == b"capabilities"),
        "Ready frame MUST omit `capabilities` key"
    );

    // Verify `is_smart_order()` classifies every smart-order query/trade cleanly.
    assert!(StrategyQuery::Algos { instrument: None }.is_smart_order());
    assert!(!StrategyQuery::Status.is_smart_order());
    assert!(
        StrategyTrade::Chase {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID"
            ),
            side: OrderSide::Buy,
            amount: "0.01".into(),
            target: "50000".into(),
            duration_ms: None,
            repeg_threshold_ticks: None,
            reduce_only: false,
        }
        .is_smart_order()
    );
    assert!(
        StrategyTrade::CancelAlgo {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID"
            ),
            parent_id: "ALGO-1".into(),
        }
        .is_smart_order()
    );
    assert!(
        !StrategyTrade::CancelAll {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID"
            ),
        }
        .is_smart_order()
    );
}

// ---------------------------------------------------------------------------
// Test 7 (Edge-Case #5): Deterministic `ReplaySmartOrders` in Backtest & Replay
// ---------------------------------------------------------------------------

struct E2eDaemon {
    child: Child,
    namespace: String,
    environment: Environment,
    stdout: Receiver<String>,
    stderr: Receiver<String>,
}

impl E2eDaemon {
    fn spawn(environment: Environment, extra_args: &[&str], workdir: &Path) -> Self {
        let id = NEXT_NS.fetch_add(1, Ordering::Relaxed);
        let namespace = format!("a2b-{}-{id}", std::process::id());
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_velod"));
        cmd.env("VELO_IPC_NAMESPACE", &namespace)
            .env("VELO_RUNNER", velo_runner_bin())
            .env("VELO_STRATEGY_DIR", workdir.join("strategies"))
            .args([
                "--environment",
                environment.as_str(),
                "--shutdown-on-stdin-eof",
            ])
            .args(extra_args)
            .current_dir(workdir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = cmd.spawn().unwrap();
        let stdout = spawn_line_reader(child.stdout.take().unwrap());
        let stderr = spawn_line_reader(child.stderr.take().unwrap());
        let daemon = Self {
            child,
            namespace,
            environment,
            stdout,
            stderr,
        };
        daemon.wait_event("process_ready");
        daemon
    }

    fn wait_event(&self, expected: &str) -> Value {
        let deadline = Instant::now() + WAIT;
        let mut seen = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.stdout.recv_timeout(remaining) {
                Ok(line) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&line)
                        && v["event"] == expected
                    {
                        return v;
                    }
                    seen.push(line);
                }
                Err(err) => {
                    let stderr: Vec<_> = self.stderr.try_iter().collect();
                    panic!(
                        "timed out waiting for `{expected}` ({err}); stdout={seen:?}; stderr={stderr:?}"
                    );
                }
            }
        }
    }

    fn cli(&self, expression: &str) -> Value {
        let out = Command::new(velo_cli_bin())
            .env("VELO_IPC_NAMESPACE", &self.namespace)
            .env(
                "VELO_ALIASES_FILE",
                std::env::temp_dir().join(format!("{}-aliases.json", self.namespace)),
            )
            .args(["--environment", self.environment.as_str(), expression])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "velo `{expression}` failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        self.wait_event("command_result")
    }
}

impl Drop for E2eDaemon {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if self.child.try_wait().ok().flatten().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_line_reader(pipe: impl std::io::Read + Send + 'static) -> Receiver<String> {
    let (tx, rx) = std_mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(pipe).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    rx
}

#[test]
fn deterministic_replay_smart_orders_in_backtest_and_replay_modes() {
    let tmp = TempDir::new().unwrap();
    let strat_dir = tmp.path().join("strategies");
    fs::create_dir_all(&strat_dir).unwrap();
    fs::create_dir_all(tmp.path().join("indicators")).unwrap();

    let parquet_path = tmp.path().join("btc_smart_orders.parquet");
    let base_ms: i64 = 1_700_000_000_000;
    let end_ms: i64 = base_ms + 23 * 500;
    let frames: Vec<(i64, &str, &str)> = (0..24)
        .map(|i| {
            let ts = base_ms + i * 500;
            if i % 4 == 0 {
                (ts, "50000.0", "50010.0")
            } else if i % 4 == 1 {
                (ts, "50005.0", "50015.0")
            } else if i % 4 == 2 {
                (ts, "50010.0", "50020.0")
            } else {
                (ts, "50002.0", "50012.0")
            }
        })
        .collect();
    write_replay_l2_parquet(&parquet_path, &frames);

    let strategy_path = strat_dir.join("smart_algo_strat.ts");
    fs::write(
        &strategy_path,
        r#"
let tick = 0;
let chaseParentId: string | null = null;
export default {
  on_start(ctx: any) {
    ctx.log("start");
  },
  on_smart_order_event(ctx: any, ev: any) {
    if (typeof ev.parent.seed === "bigint") {
      throw new Error(`BigInt seed leaked in on_smart_order_event: ${ev.parent.parent_id}`);
    }
    JSON.stringify(ev);
    JSON.stringify(ev.parent);
    const matching = ctx.query.algos().find((a: any) => a.parent_id === ev.parent.parent_id);
    if (matching && ev.parent.seed !== matching.seed) {
      throw new Error(`seed mismatch: event=${typeof ev.parent.seed}:${ev.parent.seed} vs algos=${typeof matching.seed}:${matching.seed}`);
    }
    ctx.log(`so:${ev.parent.kind}:${ev.parent.status}:filled=${ev.parent.filled_qty}`);
  },
  on_order_event(ctx: any, ev: any) {
    if (ev.type === "OrderFilled") {
      ctx.log(`fill:${ev.client_order_id}:${ev.last_qty}@${ev.last_px}`);
    }
  },
  on_quote(ctx: any) {
    tick++;
    if (tick === 1) {
      ctx.trade.swarm({
        side: "buy",
        amount: "0.04",
        slices: 4,
        irregular: true,
        seed: 424242,
        duration_ms: 3000,
      }).then((r: any) => ctx.log(`swarm_id:${r.exchange?.data?.parent_id ?? "none"}`));

      ctx.trade.chase({
        side: "buy",
        amount: "0.01",
        target: "49500",
        duration_ms: 8000,
      }).then((r: any) => {
        chaseParentId = r.exchange?.data?.parent_id ?? null;
        ctx.log(`chase_id:${chaseParentId}`);
      });
    } else if (tick === 6) {
      if (chaseParentId) {
        ctx.trade.cancelAlgo({ parent_id: chaseParentId }).then((r: any) => {
          ctx.log(`canceled_chase:${r.exchange?.data?.status ?? "none"}`);
        });
      }
      ctx.trade.localTwap({
        side: "sell",
        amount: "0.02",
        slices: 2,
        duration_ms: 1500,
      }).then((r: any) => ctx.log(`twap_id:${r.exchange?.data?.parent_id ?? "none"}`));
    } else if (tick === 20) {
      const algos = ctx.query.algos();
      ctx.log(`algos_count:${algos.length}`);
    }
  },
};
"#,
    )
    .unwrap();

    // --- Part A: Backtest (`velo-runner run --json`, BacktestRunMode::Batch) ---
    let from_str = base_ms.to_string();
    let to_str = end_ms.to_string();
    let run_backtest = || -> Value {
        let out = Command::new(velo_runner_bin())
            .args([
                "run",
                "--parquet",
                parquet_path.to_str().unwrap(),
                "--from",
                &from_str,
                "--to",
                &to_str,
                "--strategy",
                strategy_path.to_str().unwrap(),
                "--json",
            ])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "velo-runner backtest failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };

    let bt_run1 = run_backtest();
    let bt_run2 = run_backtest();

    // Verify real fills, algos query, cancelAlgo, and smart-order events occurred in Backtest!
    assert_eq!(bt_run1["status"], "completed", "backtest: {bt_run1}");
    let bt_fills = bt_run1
        .pointer("/summary/fill_count")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let bt1_logs: Vec<String> = bt_run1
        .pointer("/strategies/0/recent_logs")
        .and_then(Value::as_array)
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str().map(ToOwned::to_owned))
        .collect();
    let bt2_logs: Vec<String> = bt_run2
        .pointer("/strategies/0/recent_logs")
        .and_then(Value::as_array)
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str().map(ToOwned::to_owned))
        .collect();
    let bt1_fill_logs = bt1_logs.iter().filter(|l| l.starts_with("fill:")).count();
    assert!(
        bt1_fill_logs >= 4 && bt_fills >= 6,
        "Expected >= 6 smart-order child fills (4 swarm + 2 localTwap), bt_fills={bt_fills}, fill_logs={bt1_fill_logs}, logs={bt1_logs:?}"
    );
    assert!(
        bt1_logs.iter().any(|l| l == "algos_count:3"),
        "bt1_logs={bt1_logs:?}"
    );
    assert!(
        bt1_logs.iter().any(|l| l == "so:chase:canceled:filled=0"),
        "bt1_logs={bt1_logs:?}"
    );
    assert!(
        bt1_logs
            .iter()
            .any(|l| l == "so:swarm:completed:filled=0.04000"),
        "bt1_logs={bt1_logs:?}"
    );
    assert!(
        bt1_logs
            .iter()
            .any(|l| l == "so:local_twap:completed:filled=0.02000"),
        "bt1_logs={bt1_logs:?}"
    );
    assert_eq!(
        bt1_logs, bt2_logs,
        "Backtest child order sequence, fills, and smart-order events MUST be 100% deterministic across fixed-seed runs"
    );
    assert_eq!(
        bt_run1.get("metrics"),
        bt_run2.get("metrics"),
        "Backtest metrics MUST be 100% identical across fixed-seed runs"
    );
    assert_eq!(
        bt_run1.get("summary"),
        bt_run2.get("summary"),
        "Backtest summary MUST be 100% identical across fixed-seed runs"
    );

    // --- Part B: Replay (`velod --environment replay` + `velo-runner` subprocess) ---
    let quoted_pq = parquet_path.to_str().unwrap().replace('\\', "/");
    let run_replay = || -> (Value, Vec<String>) {
        let daemon = E2eDaemon::spawn(Environment::Replay, &[], tmp.path());
        daemon.cli(&format!(
            "replay input \"{quoted_pq}\" from {base_ms} to {end_ms} speed 10000"
        ));
        daemon.cli("strat start smart_algo_strat for btc");
        daemon.cli("replay start");

        let deadline = Instant::now() + WAIT;
        let final_status = loop {
            let st = daemon.cli("replay status");
            let state = st
                .pointer("/result/exchange/data/state")
                .and_then(Value::as_str)
                .unwrap_or("");
            if state == "completed" {
                break st;
            }
            assert!(
                Instant::now() < deadline,
                "replay did not finish in time: {st}"
            );
            std::thread::sleep(Duration::from_millis(25));
        };

        let strat_status = daemon.cli("strat status smart_algo_strat");
        let logs: Vec<String> = strat_status
            .pointer("/result/exchange/data/0/recent_logs")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter_map(|v| v.as_str().map(ToOwned::to_owned))
            .collect();

        // Also check `query algos` CLI query surfaces strategy ownership cleanly!
        let algos_out = daemon.cli("query algos");
        let algos_arr = algos_out
            .pointer("/result/exchange/data")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        assert!(
            algos_arr.iter().any(|a| {
                a.get("owner_strategy_id")
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.starts_with("VELO-STRAT-"))
            }),
            "CLI `algos` must surface strategy owner_strategy_id: {algos_out}"
        );
        (final_status, logs)
    };

    let (rp_status1, rp_logs1) = run_replay();
    let (rp_status2, rp_logs2) = run_replay();

    assert!(
        rp_logs1.iter().any(|l| l == "algos_count:3"),
        "rp_logs1={rp_logs1:?}"
    );
    assert!(
        rp_logs1.iter().any(|l| l == "so:chase:canceled:filled=0"),
        "rp_logs1={rp_logs1:?}"
    );
    assert!(
        rp_logs1
            .iter()
            .any(|l| l == "so:swarm:completed:filled=0.04000"),
        "rp_logs1={rp_logs1:?}"
    );
    assert!(
        rp_logs1
            .iter()
            .any(|l| l == "so:local_twap:completed:filled=0.02000"),
        "rp_logs1={rp_logs1:?}"
    );
    assert!(
        rp_logs1.iter().any(|l| l.starts_with("fill:VELO-ALGO-")),
        "Replay must execute strategy smart-order children: rp_logs1={rp_logs1:?}"
    );
    assert_eq!(
        rp_logs1, rp_logs2,
        "Replay child order sequence, fills, and smart-order events MUST be 100% deterministic across fixed-seed runs"
    );
    assert_eq!(
        rp_status1.pointer("/result/exchange/data/summary"),
        rp_status2.pointer("/result/exchange/data/summary"),
        "Replay summary MUST be 100% identical across fixed-seed runs"
    );
}

#[test]
fn live_pause_resume_strategy_smart_orders_reschedules_and_respects_global_risk_gate() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("pause_resume_live.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        let inst = ctx.resolve_instrument("BTC").unwrap();
        let inst_id = inst.id();

        let sid = StrategyId::from("VELO-STRAT-pause-resume-live");
        let owner_epoch = ctx.owner_epoch();
        let (frozen, _rx) = attach_live_strategy_instance(&ctx, sid, inst_id, 1, true);

        // Open a small long position via a 1-slice Swarm and fill it on the mock venue so we can
        // also submit a reduce_only Chase alongside the opening LocalTwap.
        let _ = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::Swarm {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.02".into(),
                    slices: 1,
                    irregular: false,
                    seed: Some(77),
                    duration_ms: Some(0),
                    limit_price: None,
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap();
        let opener_order = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(o) = state.open_orders.lock().unwrap().first().cloned() {
                    return o;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("opening Swarm slice resting on mock venue");
        state.inject_fill_by_oid(opener_order.oid, dec("0.02"), 1_700_000_000_100);
        // Wait for opening slice fill to establish a long position in Cache.
        timeout(Duration::from_secs(5), async {
            loop {
                let has_pos = !ctx
                    .cache
                    .borrow()
                    .positions_open(None, Some(&inst_id), Some(&sid), None, None)
                    .is_empty();
                if has_pos {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("long position opened in Cache");

        // 1. Submit an opening LocalTwap (4 slices over 10s) and a reduce_only Chase (resting above bid).
        let ExchangeResult::SmartOrder(twap) = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::LocalTwap {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.04".into(),
                    slices: 4,
                    duration_ms: Some(10_000),
                    limit_price: None,
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap()
            .exchange
            .unwrap()
        else {
            panic!("expected SmartOrder for LocalTwap");
        };

        // Wait for LocalTwap slice 0 to land on mock venue and inject its fill so LocalTwap is
        // Active between slices (`slice_index == 1`, `active_child_id == None`).
        let twap_slice0 = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(o) = state.open_orders.lock().unwrap().first().cloned() {
                    return o;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("LocalTwap slice 0 on mock venue");
        state.inject_fill_by_oid(twap_slice0.oid, dec("0.01"), 1_700_000_000_200);

        let ExchangeResult::SmartOrder(reduce_chase) = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Sell,
                    amount: "0.01".into(),
                    target: "51000".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: true,
                },
                &inst,
            )
            .await
            .unwrap()
            .exchange
            .unwrap()
        else {
            panic!("expected SmartOrder for reduce_only Chase");
        };

        // Wait until LocalTwap slice 0 completes (between slices) and Chase child is resting.
        timeout(Duration::from_secs(5), async {
            loop {
                let all = mgr.query_parents(None).unwrap();
                let t = all.iter().find(|p| p.parent_id == twap.parent_id).unwrap();
                let c = all
                    .iter()
                    .find(|p| p.parent_id == reduce_chase.parent_id)
                    .unwrap();
                if t.slice_index >= 1 && t.active_child_id.is_none() && c.active_child_id.is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("LocalTwap slice 0 settled and reduce_only Chase resting");

        let slice_before_pause = mgr
            .query_parents(None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == twap.parent_id)
            .unwrap()
            .slice_index;

        // 2. Simulate `velo strat pause`: freeze + pause_strategy_parents.
        frozen.store(true, Ordering::Release);
        mgr.pause_strategy_parents(sid, owner_epoch, 1);

        let all_paused = mgr.query_parents(None).unwrap();
        let twap_paused = all_paused
            .iter()
            .find(|p| p.parent_id == twap.parent_id)
            .unwrap();
        let chase_paused = all_paused
            .iter()
            .find(|p| p.parent_id == reduce_chase.parent_id)
            .unwrap();
        assert_eq!(twap_paused.status, "paused", "opening LocalTwap must pause");
        assert_eq!(
            chase_paused.status, "paused",
            "reduce_only Chase must pause on strat pause"
        );

        // 3. Activate global risk_gate pause, then simulate `velo strat resume`:
        //    - reduce_only parent MUST resume cleanly,
        //    - non-reduce_only LocalTwap MUST stay `paused` while global kill/pause is active!
        let _ = ctx.risk_gate.set_paused(true, None);
        frozen.store(false, Ordering::Release);
        mgr.resume_strategy_parents(sid, owner_epoch, 1);

        let after_global_guarded_resume = mgr.query_parents(None).unwrap();
        let twap_still_paused = after_global_guarded_resume
            .iter()
            .find(|p| p.parent_id == twap.parent_id)
            .unwrap();
        let chase_resumed = after_global_guarded_resume
            .iter()
            .find(|p| p.parent_id == reduce_chase.parent_id)
            .unwrap();
        assert_eq!(
            twap_still_paused.status, "paused",
            "non-reduce_only strategy parent MUST NOT resume while global risk_gate is paused"
        );
        assert_eq!(
            twap_still_paused.slice_index, slice_before_pause,
            "zero slices may fire while globally paused"
        );
        assert_eq!(
            chase_resumed.status, "active",
            "reduce_only strategy parent should resume cleanly on strat resume"
        );

        // 4. Clear global risk_gate pause, then resume strategy parents -> LocalTwap resumes
        //    to `active`, reschedules forward cleanly (NOT stranded in `paused`, and does NOT
        //    burst-fire all remaining slices instantaneously!).
        let _ = ctx.risk_gate.set_paused(false, None);
        mgr.resume_strategy_parents(sid, owner_epoch, 1);

        let twap_resumed = mgr
            .query_parents(None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == twap.parent_id)
            .unwrap();
        assert_eq!(
            twap_resumed.status, "active",
            "LocalTwap must cleanly resume from paused instead of staying stranded"
        );
        assert!(
            twap_resumed.slice_index <= slice_before_pause + 1,
            "LocalTwap must reschedule forward without burst-firing overdue slices: before={slice_before_pause}, after={}",
            twap_resumed.slice_index
        );

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn live_handover_between_slices_count_and_delayed_old_epoch_teardown_isolation() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("handover_count_teardown.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("10000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        let inst = ctx.resolve_instrument("BTC").unwrap();
        let inst_id = inst.id();
        let owner_epoch = ctx.owner_epoch();

        // --- Part A: Handover with active LocalTwap between slices returns canceled_orders == 1 (not 2) ---
        let twap_sid = StrategyId::from("VELO-STRAT-handover-count");
        let (twap_frozen, _twap_rx) =
            attach_live_strategy_instance(&ctx, twap_sid, inst_id, 1, true);
        let ExchangeResult::SmartOrder(twap) = ctx
            .execute_strategy_trade_with_epoch(
                twap_sid,
                1,
                &StrategyTrade::LocalTwap {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.03".into(),
                    slices: 3,
                    duration_ms: Some(60_000),
                    limit_price: None,
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap()
            .exchange
            .unwrap()
        else {
            panic!("expected SmartOrder");
        };

        // Wait for LocalTwap slice 0 to land on mock venue, inject its fill, and confirm parent is
        // Active between slices (`active_child_id == None`).
        let twap_slice0 = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(o) = state.open_orders.lock().unwrap().first().cloned() {
                    return o;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("LocalTwap slice 0 resting on mock venue");
        state.inject_fill_by_oid(twap_slice0.oid, dec("0.01"), 1_700_000_000_500);
        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == twap.parent_id)
                    .unwrap();
                if p.status == "active" && p.slice_index >= 1 && p.active_child_id.is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("LocalTwap between slices");

        twap_frozen.store(true, Ordering::Release);
        mgr.fence_strategy_parents(twap_sid, owner_epoch, 1);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let canceled = ctx
            .cancel_strategy_orders_for_handover(twap_sid, Some(inst_id), deadline)
            .await
            .unwrap();
        assert_eq!(
            canceled, 1,
            "Handover canceling 1 active LocalTwap between slices must report 1 (not double-counted 2)"
        );
        let final_twap = mgr
            .query_parents(None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == twap.parent_id)
            .unwrap();
        assert_eq!(final_twap.status, "canceled");
        assert!(!ctx.risk_gate.has_parent_algo_reservation(&twap.parent_id));
        assert_eq!(ctx.risk_gate.parent_algo_release_count(&twap.parent_id), 1);

        // --- Part B: Delayed teardown of (same_sid, old_epoch=1) after (same_sid, new_epoch=2) registered ---
        let same_sid = StrategyId::from("VELO-STRAT-delayed-teardown");
        let (_frozen_old, _rx_old) =
            attach_live_strategy_instance(&ctx, same_sid, inst_id, 1, true);
        let ExchangeResult::SmartOrder(p_old) = ctx
            .execute_strategy_trade_with_epoch(
                same_sid,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    target: "49900".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap()
            .exchange
            .unwrap()
        else {
            panic!("expected old Chase parent");
        };
        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == p_old.parent_id)
                    .unwrap();
                if let Some(cid_str) = p.active_child_id.as_deref() {
                    let cid = nautilus_model::identifiers::ClientOrderId::from(cid_str);
                    if ctx.cache.borrow().order(&cid).is_some_and(|o| {
                        nautilus_model::orders::Order::venue_order_id(&*o).is_some()
                    }) {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("old epoch child resting");

        // Replacement epoch 2 registers under the exact same StrategyId (replacing the active slot)
        // and submits its own Chase parent.
        let _ = ctx.remove_strategy(&same_sid);
        let (_frozen_new, _rx_new) =
            attach_live_strategy_instance(&ctx, same_sid, inst_id, 2, true);
        let ExchangeResult::SmartOrder(p_new) = ctx
            .execute_strategy_trade_with_epoch(
                same_sid,
                2,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    target: "49910".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap()
            .exchange
            .unwrap()
        else {
            panic!("expected new Chase parent");
        };
        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == p_new.parent_id)
                    .unwrap();
                if let Some(cid_str) = p.active_child_id.as_deref() {
                    let cid = nautilus_model::identifiers::ClientOrderId::from(cid_str);
                    if ctx.cache.borrow().order(&cid).is_some_and(|o| {
                        nautilus_model::orders::Order::venue_order_id(&*o).is_some()
                    }) {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("new epoch child resting");

        // Now run delayed teardown for the OLD epoch `(same_sid, owner_epoch, 1)`:
        mgr.fence_strategy_parents(same_sid, owner_epoch, 1);
        let old_canceled = mgr
            .cancel_strategy_parents_for_stop_or_handover(
                same_sid,
                Some((owner_epoch, 1)),
                tokio::time::Instant::now() + Duration::from_secs(5),
                false,
                false,
            )
            .await
            .unwrap();
        assert_eq!(
            old_canceled, 1,
            "only the old epoch's parent may be canceled"
        );

        let removed = ctx.unregister_strategy_instance(same_sid, owner_epoch, 1);
        assert!(
            !removed,
            "delayed unregister of old epoch MUST return false so detach_live does not remove replacement bridge"
        );
        assert!(
            ctx.is_strategy_instance_active_unfrozen(same_sid, owner_epoch, 2),
            "replacement epoch 2 must remain active and unfrozen"
        );

        let all_after = mgr.query_parents(None).unwrap();
        let old_after = all_after
            .iter()
            .find(|p| p.parent_id == p_old.parent_id)
            .unwrap();
        let new_after = all_after
            .iter()
            .find(|p| p.parent_id == p_new.parent_id)
            .unwrap();
        assert_eq!(old_after.status, "canceled");
        assert_eq!(
            new_after.status, "active",
            "delayed teardown of old epoch MUST NOT cancel replacement epoch's smart order"
        );
        assert!(
            new_after.active_child_id.is_some(),
            "replacement epoch's child order must remain active"
        );
        assert!(
            !state.open_orders.lock().unwrap().is_empty(),
            "replacement epoch's open child must still rest on venue"
        );

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn replay_strat_pause_resume_gates_smart_orders_cleanly() {
    let tmp = TempDir::new().unwrap();
    let strat_dir = tmp.path().join("strategies");
    fs::create_dir_all(&strat_dir).unwrap();
    fs::create_dir_all(tmp.path().join("indicators")).unwrap();

    let parquet_path = tmp.path().join("btc_pause_resume.parquet");
    let base_ms: i64 = 1_700_000_000_000;
    let frame_count: i64 = 40;
    let end_ms: i64 = base_ms + (frame_count - 1) * 500;
    let frames: Vec<(i64, &str, &str)> = (0..frame_count)
        .map(|i| (base_ms + i * 500, "50000.0", "50010.0"))
        .collect();
    write_replay_l2_parquet(&parquet_path, &frames);

    fs::write(
        strat_dir.join("pause_twap_strat.ts"),
        r#"
let started = false;
export default {
  on_smart_order_event(ctx: any, ev: any) {
    if (typeof ev.parent.seed === "bigint") {
      throw new Error("seed must not be BigInt");
    }
    JSON.stringify(ev);
    JSON.stringify(ev.parent);
    const matched = ctx.query.algos().find((a: any) => a.parent_id === ev.parent.parent_id);
    if (matched && ev.parent.seed !== matched.seed) {
      throw new Error("seed mismatch with ctx.query.algos()");
    }
    ctx.log(`so:${ev.parent.status}:slice=${ev.parent.slice_index}`);
  },
  on_quote(ctx: any) {
    if (!started) {
      started = true;
      ctx.trade.localTwap({
        side: "buy",
        amount: "0.04",
        slices: 4,
        duration_ms: 12000,
      });
    }
  },
};
"#,
    )
    .unwrap();

    let quoted_pq = parquet_path.to_str().unwrap().replace('\\', "/");
    let daemon = E2eDaemon::spawn(Environment::Replay, &[], tmp.path());
    daemon.cli(&format!(
        "replay input \"{quoted_pq}\" from {base_ms} to {end_ms} speed 8"
    ));
    daemon.cli("strat start pause_twap_strat for btc");
    daemon.cli("replay start");

    // 1. Wait until LocalTwap is active with slice 0 submitted/filled.
    let deadline = Instant::now() + WAIT;
    loop {
        let algos = daemon.cli("query algos");
        if let Some(arr) = algos
            .pointer("/result/exchange/data")
            .and_then(Value::as_array)
            && let Some(p) = arr.first()
            && p.get("slice_index").and_then(Value::as_u64).unwrap_or(0) >= 1
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "LocalTwap slice 0 did not appear"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // 2. Pause replay briefly to take a clean baseline, then `strat pause`.
    daemon.cli("replay pause");
    daemon.cli("strat pause pause_twap_strat");

    let algos_paused = daemon.cli("query algos");
    let p_paused = algos_paused
        .pointer("/result/exchange/data/0")
        .expect("paused algo present");
    assert_eq!(
        p_paused.get("status").and_then(Value::as_str),
        Some("paused"),
        "Replay `strat pause` must transition active parent to paused: {algos_paused}"
    );
    let slice_at_pause = p_paused.get("slice_index").and_then(Value::as_u64).unwrap();
    let filled_at_pause = p_paused
        .get("filled_qty")
        .and_then(Value::as_str)
        .unwrap()
        .to_owned();
    let time_at_pause = daemon
        .cli("replay status")
        .pointer("/result/exchange/data/time_ms")
        .and_then(Value::as_i64)
        .unwrap_or(base_ms);

    // 3. Resume replay while strategy remains PAUSED and advance past >= 1 slice interval (4.5s+).
    daemon.cli("replay resume");
    let advance_deadline = Instant::now() + WAIT;
    loop {
        let st = daemon.cli("replay status");
        let cur_ms = st
            .pointer("/result/exchange/data/time_ms")
            .and_then(Value::as_i64)
            .unwrap_or(base_ms);
        if cur_ms >= time_at_pause + 5_000 {
            break;
        }
        assert!(
            Instant::now() < advance_deadline,
            "Replay did not advance past slice interval while strategy paused: {st}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    daemon.cli("replay pause");

    let algos_still_paused = daemon.cli("query algos");
    let p_still = algos_still_paused
        .pointer("/result/exchange/data/0")
        .expect("still paused algo");
    assert_eq!(
        p_still.get("status").and_then(Value::as_str),
        Some("paused"),
        "Parent must remain paused while strategy is paused: {algos_still_paused}"
    );
    assert_eq!(
        p_still.get("slice_index").and_then(Value::as_u64).unwrap(),
        slice_at_pause,
        "Zero new opening child slices may submit while Replay strategy is paused: {algos_still_paused}"
    );
    assert_eq!(
        p_still.get("filled_qty").and_then(Value::as_str).unwrap(),
        filled_at_pause,
        "Zero new fills may occur from paused LocalTwap: {algos_still_paused}"
    );

    // 4. `strat resume` transitions parent back to active and remaining slices complete cleanly.
    daemon.cli("strat resume pause_twap_strat");
    let algos_resumed = daemon.cli("query algos");
    assert_eq!(
        algos_resumed
            .pointer("/result/exchange/data/0/status")
            .and_then(Value::as_str),
        Some("active"),
        "Replay `strat resume` must transition paused parent back to active: {algos_resumed}"
    );

    daemon.cli("replay resume");
    let finish_deadline = Instant::now() + WAIT;
    loop {
        let st = daemon.cli("replay status");
        if st
            .pointer("/result/exchange/data/state")
            .and_then(Value::as_str)
            == Some("completed")
        {
            break;
        }
        assert!(
            Instant::now() < finish_deadline,
            "Replay did not complete: {st}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    let algos_final = daemon.cli("query algos");
    let p_final = algos_final
        .pointer("/result/exchange/data/0")
        .expect("final algo");
    assert!(
        p_final.get("slice_index").and_then(Value::as_u64).unwrap() > slice_at_pause,
        "Resumed LocalTwap must continue dispatching slices after strat resume: {algos_final}"
    );
    assert_eq!(
        p_final.get("status").and_then(Value::as_str),
        Some("completed"),
        "Resumed LocalTwap must reach completed cleanly: {algos_final}"
    );
}

#[test]
fn replay_detach_and_handover_between_slices_settle_and_refresh_snapshot() {
    let tmp = TempDir::new().unwrap();
    let strat_dir = tmp.path().join("strategies");
    fs::create_dir_all(&strat_dir).unwrap();
    fs::create_dir_all(tmp.path().join("indicators")).unwrap();

    let parquet_path = tmp.path().join("btc_detach_handover.parquet");
    let base_ms: i64 = 1_700_000_000_000;
    let frame_count: i64 = 40;
    let end_ms: i64 = base_ms + (frame_count - 1) * 500;
    let frames: Vec<(i64, &str, &str)> = (0..frame_count)
        .map(|i| (base_ms + i * 500, "50000.0", "50010.0"))
        .collect();
    write_replay_l2_parquet(&parquet_path, &frames);

    // Strategy A: places a resting Chase child (target 49500 < ask 50010 so child rests open).
    fs::write(
        strat_dir.join("chase_stop_strat.ts"),
        r#"
let placed = false;
export default {
  on_quote(ctx: any) {
    if (!placed) {
      placed = true;
      ctx.trade.chase({
        side: "buy",
        amount: "0.02",
        target: "49500",
        duration_ms: 30000,
      });
    }
  },
};
"#,
    )
    .unwrap();

    // Strategy B: places a LocalTwap whose slice 0 fills immediately, leaving parent Active between slices (`open_before.is_empty()`).
    fs::write(
        strat_dir.join("twap_src_strat.ts"),
        r#"
let placed = false;
export default {
  on_quote(ctx: any) {
    if (!placed) {
      placed = true;
      ctx.trade.localTwap({
        side: "buy",
        amount: "0.03",
        slices: 3,
        duration_ms: 15000,
      });
    }
  },
};
"#,
    )
    .unwrap();

    fs::write(
        strat_dir.join("twap_dst_strat.ts"),
        r#"
export default {
  on_start(ctx: any) {
    ctx.log("dst_started");
  },
};
"#,
    )
    .unwrap();

    let quoted_pq = parquet_path.to_str().unwrap().replace('\\', "/");

    // --- Part A: Replay `strat stop` while paused/idle between chunks settles child, exits `canceling`, releases reservation & refreshes snapshot ---
    {
        let daemon = E2eDaemon::spawn(
            Environment::Replay,
            &["--max-market-exposure", "1500"],
            tmp.path(),
        );
        daemon.cli(&format!(
            "replay input \"{quoted_pq}\" from {base_ms} to {end_ms} speed 5"
        ));
        daemon.cli("strat start chase_stop_strat for btc");
        daemon.cli("replay start");

        let deadline = Instant::now() + WAIT;
        loop {
            let algos = daemon.cli("query algos");
            let orders = daemon.cli("query orders");
            let has_active_chase = algos
                .pointer("/result/exchange/data/0/active_child_id")
                .and_then(Value::as_str)
                .is_some();
            let has_open_order = orders
                .pointer("/result/exchange/data")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            if has_active_chase && has_open_order {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "Chase resting child did not appear: algos={algos}, orders={orders}"
            );
            std::thread::sleep(Duration::from_millis(25));
        }

        // Pause replay so it is idle between chunks, then `strat stop`!
        daemon.cli("replay pause");
        daemon.cli("strat stop chase_stop_strat");

        // Immediately (WITHOUT resuming Replay!) verify Cache orders, algo status, and snapshot refreshed!
        let orders_after = daemon.cli("query orders");
        let open_after = orders_after
            .pointer("/result/exchange/data")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        assert!(
            open_after.is_empty(),
            "Replay `strat stop` while paused must settle child cancellation in Cache: {orders_after}"
        );

        let algos_after = daemon.cli("query algos");
        let p_after = algos_after
            .pointer("/result/exchange/data/0")
            .expect("chase algo in snapshot");
        assert_eq!(
            p_after.get("status").and_then(Value::as_str),
            Some("canceled"),
            "Parent must exit `canceling` and reach terminal `canceled` immediately: {algos_after}"
        );
        assert!(
            p_after.get("active_child_id").is_none()
                || p_after.get("active_child_id") == Some(&Value::Null),
            "active_child_id must be cleared after settle: {algos_after}"
        );

        // Prove the $1000 Chase parent risk reservation was released: with max-market-exposure=1500,
        // a new $980 order succeeds ONLY because the prior $1000 reservation was released!
        let probe_order = daemon.cli("limit buy 0.02 at 49000 for btc");
        assert!(
            probe_order.pointer("/result/exchange").is_some(),
            "Manual order must pass risk check after DetachStrategy released Chase reservation: {probe_order}"
        );
    }

    // --- Part B: Replay `handover` with active LocalTwap between slices (`open_before.is_empty()`) ---
    {
        let daemon = E2eDaemon::spawn(
            Environment::Replay,
            &["--max-market-exposure", "2000"],
            tmp.path(),
        );
        daemon.cli(&format!(
            "replay input \"{quoted_pq}\" from {base_ms} to {end_ms} speed 5"
        ));
        let start_out = daemon.cli("strat start twap_src_strat for btc");
        let src_run_id = start_out
            .pointer("/result/exchange/data/0/run_id")
            .and_then(Value::as_str)
            .expect("src_run_id")
            .to_owned();
        daemon.cli("replay start");

        let deadline = Instant::now() + WAIT;
        loop {
            let algos = daemon.cli("query algos");
            let orders = daemon.cli("query orders");
            let p = algos.pointer("/result/exchange/data/0");
            let between_slices = p.is_some_and(|p| {
                p.get("status").and_then(Value::as_str) == Some("active")
                    && p.get("slice_index").and_then(Value::as_u64).unwrap_or(0) >= 1
                    && (p.get("active_child_id").is_none()
                        || p.get("active_child_id") == Some(&Value::Null))
            });
            let no_open = orders
                .pointer("/result/exchange/data")
                .and_then(Value::as_array)
                .is_some_and(|a| a.is_empty());
            if between_slices && no_open {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "LocalTwap did not reach between-slices state: algos={algos}, orders={orders}"
            );
            std::thread::sleep(Duration::from_millis(25));
        }

        // Pause replay while `open_before` is empty and LocalTwap parent is Active between slices.
        daemon.cli("replay pause");
        let ho_out = daemon.cli(&format!("handover {src_run_id} to twap_dst_strat"));
        let canceled_orders = ho_out
            .pointer("/result/exchange/data/canceled_orders")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        assert_eq!(
            canceled_orders, 1,
            "Replay handover with active LocalTwap between slices (open_before empty) must report canceled_orders == 1: {ho_out}"
        );

        // Immediately (WITHOUT resuming Replay!) verify snapshot refreshed to `canceled` and risk released!
        let algos_after = daemon.cli("query algos");
        assert_eq!(
            algos_after
                .pointer("/result/exchange/data/0/status")
                .and_then(Value::as_str),
            Some("canceled"),
            "Replay snapshot must refresh to `canceled` even when open_before was empty: {algos_after}"
        );
        // Prove the remaining ~$1000 LocalTwap reservation was released: filled ~$500 + new ~$980 = $1480 <= $2000
        // (would fail with $2480 > $2000 if parent reservation leaked!).
        let probe_order = daemon.cli("limit buy 0.02 at 49000 for btc");
        assert!(
            probe_order.pointer("/result/exchange").is_some(),
            "Manual order must pass risk check after between-slices handover released LocalTwap reservation: {probe_order}"
        );
    }
}

// ---------------------------------------------------------------------------
// Final Audit Fix 1 (`item:102 e1839`): Replay/Backtest Strategy Fault
// Smart-Order Cleanup, Reservation Release, and Peer Budget Reuse
// ---------------------------------------------------------------------------

struct ScriptedFaultSmartOrderHandler {
    strategy_id: StrategyId,
    instrument: nautilus_model::instruments::InstrumentAny,
    smart_orders_allowed: bool,
    step: usize,
    fault_on_step: Option<usize>,
    submit_on_step: Option<(usize, StrategyTrade)>,
    faulted_already: bool,
    callbacks_after_fault: Arc<AtomicUsize>,
    filled_count: Arc<AtomicUsize>,
    rejected_count: Arc<AtomicUsize>,
    smart_outcomes: Arc<Mutex<Vec<Result<String, String>>>>,
    smart_events_seen: Arc<AtomicUsize>,
}

impl velo_engine_core::bridge::BacktestStepHandler for ScriptedFaultSmartOrderHandler {
    fn on_step(
        &mut self,
        _input: velo_engine_core::bridge::BacktestStepInput,
    ) -> velo_engine_core::bridge::BacktestStepOutput {
        velo_engine_core::bridge::BacktestStepOutput::default()
    }

    fn smart_orders_allowed(&self) -> bool {
        self.smart_orders_allowed
    }

    fn on_step_with_cache(
        &mut self,
        input: velo_engine_core::bridge::BacktestStepInput,
        cache: &nautilus_common::cache::Cache,
    ) -> velo_engine_core::bridge::BacktestStepOutput {
        if self.faulted_already {
            self.callbacks_after_fault.fetch_add(1, Ordering::SeqCst);
            return velo_engine_core::bridge::BacktestStepOutput::default();
        }
        for ev in &input.execution_events {
            match ev {
                StrategyExecutionEvent::OrderFilled(_) => {
                    self.filled_count.fetch_add(1, Ordering::SeqCst);
                }
                StrategyExecutionEvent::SmartOrderUpdated(_) => {
                    self.smart_events_seen.fetch_add(1, Ordering::SeqCst);
                }
                _ => {}
            }
        }
        if !input.rejected_commands.is_empty() {
            self.rejected_count
                .fetch_add(input.rejected_commands.len(), Ordering::SeqCst);
        }
        for so in &input.smart_order_outcomes {
            let entry = match &so.result {
                Ok(s) => Ok(s.parent_id.clone()),
                Err(e) => Err(e.code.clone()),
            };
            self.smart_outcomes.lock().unwrap().push(entry);
        }

        self.step += 1;
        if self.fault_on_step == Some(self.step) {
            self.faulted_already = true;
            return velo_engine_core::bridge::BacktestStepOutput {
                commands: Vec::new(),
                faulted: Some("simulated strategy callback fault".into()),
            };
        }

        let mut commands = Vec::new();
        if let Some((target_step, ref trade)) = self.submit_on_step
            && self.step == target_step
        {
            let cmd = velo_engine_core::backtest_strategy_core::plan_backtest_trade_with_id(
                target_step as u32,
                self.strategy_id,
                &self.instrument,
                trade.clone(),
                Some(cache),
                input.ts_event_ns,
            )
            .expect("plan scripted trade");
            commands.push(cmd);
        }
        velo_engine_core::bridge::BacktestStepOutput {
            commands,
            faulted: None,
        }
    }

    fn on_finish_with_context(
        &mut self,
        _trailing_exec_events: Vec<StrategyExecutionEvent>,
        _trailing_rejections: Vec<velo_engine_core::bridge::BacktestCommandRejection>,
    ) {
        if self.faulted_already {
            self.callbacks_after_fault.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[test]
fn replay_fault_between_slices_cancels_parent_and_frees_budget_for_peer_strategy() {
    let tmp = TempDir::new().unwrap();
    let parquet_path = tmp.path().join("fault_between_slices.parquet");
    let base_ms: i64 = 1_700_000_000_000;
    let frames: Vec<(i64, &str, &str)> = (0..20)
        .map(|i| (base_ms + i * 500, "50000.0", "50010.0"))
        .collect();
    let end_ms = base_ms + 19 * 500;
    write_replay_l2_parquet(&parquet_path, &frames);

    let venue = Venue::from("HYPERLIQUID");
    let decoder = velo_replay::default_decoder_for_venue(venue).unwrap();
    let instrument = decoder.instrument().clone();
    let inst_id = instrument.id();

    // Tight $2200 exposure budget:
    // - Strategy A submits 4-slice LocalTwap (0.04 BTC @ ~50000 = $2000 parent reservation).
    // - Slice 0 fills (0.01 BTC = $500 position + $1500 remaining parent reservation = $2000).
    // - Strategy A faults between slice 0 and slice 1!
    // - Peer Strategy B submits a 0.03 BTC ($1500) order BEFORE the job ends:
    //   $500 position + $1500 peer = $2000 <= $2200 -> succeeds ONLY if A's $1500 reservation freed!
    let risk_gate =
        velo_engine_core::risk_gate::RiskAdmissionGate::in_memory(None, Some(dec("2200")));

    let a_callbacks_after_fault = Arc::new(AtomicUsize::new(0));
    let a_filled = Arc::new(AtomicUsize::new(0));
    let a_rejected = Arc::new(AtomicUsize::new(0));
    let a_smart_outcomes = Arc::new(Mutex::new(Vec::new()));
    let a_so_events = Arc::new(AtomicUsize::new(0));
    let strat_a_id = StrategyId::from("VELO-STRAT-fault-a");
    let strat_a = velo_engine_core::backtest_host::MountedBacktestStrategy {
        strategy_id: strat_a_id,
        handler: velo_engine_core::backtest_host::MountedHandler::Ready {
            subscriptions: BridgeSubscriptions {
                instrument_id: inst_id,
                quotes: true,
                trades: false,
                book_deltas: true,
                bar_types: Vec::new(),
            },
            handler: Box::new(ScriptedFaultSmartOrderHandler {
                strategy_id: strat_a_id,
                instrument: instrument.clone(),
                smart_orders_allowed: true,
                step: 0,
                // Step 1 submits LocalTwap -> flushed on Frame 2 (slice 0 fills at t=+500ms).
                // Slice 1 is scheduled at t=+3000ms (step ~7); fault at step 4 (strictly between slices!).
                fault_on_step: Some(4),
                submit_on_step: Some((
                    1,
                    StrategyTrade::LocalTwap {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.04".into(),
                        slices: 4,
                        duration_ms: Some(10_000),
                        limit_price: None,
                        reduce_only: false,
                    },
                )),
                faulted_already: false,
                callbacks_after_fault: Arc::clone(&a_callbacks_after_fault),
                filled_count: Arc::clone(&a_filled),
                rejected_count: Arc::clone(&a_rejected),
                smart_outcomes: Arc::clone(&a_smart_outcomes),
                smart_events_seen: Arc::clone(&a_so_events),
            }),
        },
        telemetry: BridgeTelemetry::default(),
        activation_gate: velo_engine_core::bridge::MountActivationGate::committed(),
    };

    let b_callbacks_after_fault = Arc::new(AtomicUsize::new(0));
    let b_filled = Arc::new(AtomicUsize::new(0));
    let b_rejected = Arc::new(AtomicUsize::new(0));
    let b_smart_outcomes = Arc::new(Mutex::new(Vec::new()));
    let b_so_events = Arc::new(AtomicUsize::new(0));
    let strat_b_id = StrategyId::from("VELO-STRAT-peer-b");
    let strat_b = velo_engine_core::backtest_host::MountedBacktestStrategy {
        strategy_id: strat_b_id,
        handler: velo_engine_core::backtest_host::MountedHandler::Ready {
            subscriptions: BridgeSubscriptions {
                instrument_id: inst_id,
                quotes: true,
                trades: false,
                book_deltas: true,
                bar_types: Vec::new(),
            },
            handler: Box::new(ScriptedFaultSmartOrderHandler {
                strategy_id: strat_b_id,
                instrument: instrument.clone(),
                smart_orders_allowed: true,
                step: 0,
                fault_on_step: None,
                // Submit on step 7 (well after Strategy A faulted on step 4, well before job ends at step 20).
                submit_on_step: Some((
                    7,
                    StrategyTrade::Market {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.03".into(),
                        slippage_bps: None,
                        reduce_only: false,
                        tp: None,
                        sl: None,
                    },
                )),
                faulted_already: false,
                callbacks_after_fault: Arc::clone(&b_callbacks_after_fault),
                filled_count: Arc::clone(&b_filled),
                rejected_count: Arc::clone(&b_rejected),
                smart_outcomes: Arc::clone(&b_smart_outcomes),
                smart_events_seen: Arc::clone(&b_so_events),
            }),
        },
        telemetry: BridgeTelemetry::default(),
        activation_gate: velo_engine_core::bridge::MountActivationGate::committed(),
    };

    let registry = VenueRegistry::with_defaults();
    let host = velod::engine_adapters::spawn_backtest_host(
        &registry,
        decoder,
        velo_engine_core::backtest_host::BacktestRunConfig {
            job_id: 101,
            trader_id: TraderId::from("TRADER-FAULT-SLICE"),
            venue,
            parquet_path,
            from_ms: base_ms as u64,
            to_ms: end_ms as u64,
            initial_balance: Money::new(100_000.0, Currency::USDC()),
            latency_ms: 0,
            mode: velo_engine_core::backtest_host::BacktestRunMode::Batch { chunk_frames: 64 },
            risk_gate: risk_gate.clone(),
            strategies: vec![strat_a, strat_b],
        },
    )
    .unwrap();

    let deadline = Instant::now() + WAIT;
    loop {
        let st = host.backtest_status();
        if st.state == velo_command::protocol::ReplayState::Completed {
            break;
        }
        assert!(Instant::now() < deadline, "backtest did not finish: {st:?}");
        std::thread::sleep(Duration::from_millis(15));
    }

    let snap = host.snapshot();
    assert_eq!(snap.smart_orders.len(), 1);
    let parent = &snap.smart_orders[0];
    assert_eq!(
        parent.status, "canceled",
        "faulted between-slices parent must be immediately canceled: {parent:?}"
    );
    assert!(
        parent.active_child_id.is_none(),
        "no active child may remain: {parent:?}"
    );
    assert_eq!(
        parent.slice_index, 1,
        "zero new child slices may dispatch after fault: {parent:?}"
    );
    assert_eq!(parent.filled_qty, dec("0.01"));
    assert_eq!(
        a_callbacks_after_fault.load(Ordering::SeqCst),
        0,
        "zero callbacks may be delivered to faulted strategy A"
    );
    assert!(
        !risk_gate.has_parent_algo_reservation(&parent.parent_id),
        "faulted parent reservation must be released"
    );
    assert_eq!(
        risk_gate.parent_algo_release_count(&parent.parent_id),
        1,
        "faulted parent reservation must be released strictly once"
    );
    assert_eq!(
        b_rejected.load(Ordering::SeqCst),
        0,
        "peer strategy B must NOT be rejected by stale risk reservation"
    );
    assert_eq!(
        b_filled.load(Ordering::SeqCst),
        1,
        "peer strategy B must reuse freed risk budget and fill BEFORE the job ends"
    );
}

#[test]
fn replay_fault_with_resting_child_late_cancel_and_late_fill_frees_budget_for_peer_strategy() {
    let tmp = TempDir::new().unwrap();
    let venue = Venue::from("HYPERLIQUID");
    let registry = VenueRegistry::with_defaults();

    // --- Part A: Fault while Chase child is resting -> late cancel reconciles -> peer reuses budget ---
    {
        let parquet_path = tmp.path().join("fault_resting_cancel.parquet");
        let base_ms: i64 = 1_700_000_000_000;
        let frames: Vec<(i64, &str, &str)> = (0..20)
            .map(|i| (base_ms + i * 500, "50000.0", "50010.0"))
            .collect();
        let end_ms = base_ms + 19 * 500;
        write_replay_l2_parquet(&parquet_path, &frames);

        let decoder = velo_replay::default_decoder_for_venue(venue).unwrap();
        let instrument = decoder.instrument().clone();
        let inst_id = instrument.id();

        // Tight $1500 budget: A rests Chase 0.02 BTC @ 49500 ($1000 reservation); A faults on step 4;
        // open child cancels cleanly -> B submits 0.02 BTC ($1000) order on step 10 -> succeeds!
        let risk_gate =
            velo_engine_core::risk_gate::RiskAdmissionGate::in_memory(None, Some(dec("1500")));
        let a_callbacks_after_fault = Arc::new(AtomicUsize::new(0));
        let a_filled = Arc::new(AtomicUsize::new(0));
        let a_rejected = Arc::new(AtomicUsize::new(0));
        let a_smart_outcomes = Arc::new(Mutex::new(Vec::new()));
        let a_so_events = Arc::new(AtomicUsize::new(0));
        let strat_a_id = StrategyId::from("VELO-STRAT-fault-cancel-a");
        let strat_a = velo_engine_core::backtest_host::MountedBacktestStrategy {
            strategy_id: strat_a_id,
            handler: velo_engine_core::backtest_host::MountedHandler::Ready {
                subscriptions: BridgeSubscriptions {
                    instrument_id: inst_id,
                    quotes: true,
                    trades: false,
                    book_deltas: true,
                    bar_types: Vec::new(),
                },
                handler: Box::new(ScriptedFaultSmartOrderHandler {
                    strategy_id: strat_a_id,
                    instrument: instrument.clone(),
                    smart_orders_allowed: true,
                    step: 0,
                    fault_on_step: Some(4),
                    submit_on_step: Some((
                        1,
                        StrategyTrade::Chase {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: OrderSide::Buy,
                            amount: "0.02".into(),
                            target: "49500".into(),
                            duration_ms: Some(30_000),
                            repeg_threshold_ticks: Some(5),
                            reduce_only: false,
                        },
                    )),
                    faulted_already: false,
                    callbacks_after_fault: Arc::clone(&a_callbacks_after_fault),
                    filled_count: Arc::clone(&a_filled),
                    rejected_count: Arc::clone(&a_rejected),
                    smart_outcomes: Arc::clone(&a_smart_outcomes),
                    smart_events_seen: Arc::clone(&a_so_events),
                }),
            },
            telemetry: BridgeTelemetry::default(),
            activation_gate: velo_engine_core::bridge::MountActivationGate::committed(),
        };

        let b_callbacks_after_fault = Arc::new(AtomicUsize::new(0));
        let b_filled = Arc::new(AtomicUsize::new(0));
        let b_rejected = Arc::new(AtomicUsize::new(0));
        let b_smart_outcomes = Arc::new(Mutex::new(Vec::new()));
        let b_so_events = Arc::new(AtomicUsize::new(0));
        let strat_b_id = StrategyId::from("VELO-STRAT-peer-cancel-b");
        let strat_b = velo_engine_core::backtest_host::MountedBacktestStrategy {
            strategy_id: strat_b_id,
            handler: velo_engine_core::backtest_host::MountedHandler::Ready {
                subscriptions: BridgeSubscriptions {
                    instrument_id: inst_id,
                    quotes: true,
                    trades: false,
                    book_deltas: true,
                    bar_types: Vec::new(),
                },
                handler: Box::new(ScriptedFaultSmartOrderHandler {
                    strategy_id: strat_b_id,
                    instrument: instrument.clone(),
                    smart_orders_allowed: true,
                    step: 0,
                    fault_on_step: None,
                    submit_on_step: Some((
                        10,
                        StrategyTrade::Market {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: OrderSide::Buy,
                            amount: "0.02".into(),
                            slippage_bps: None,
                            reduce_only: false,
                            tp: None,
                            sl: None,
                        },
                    )),
                    faulted_already: false,
                    callbacks_after_fault: Arc::clone(&b_callbacks_after_fault),
                    filled_count: Arc::clone(&b_filled),
                    rejected_count: Arc::clone(&b_rejected),
                    smart_outcomes: Arc::clone(&b_smart_outcomes),
                    smart_events_seen: Arc::clone(&b_so_events),
                }),
            },
            telemetry: BridgeTelemetry::default(),
            activation_gate: velo_engine_core::bridge::MountActivationGate::committed(),
        };

        let host = velod::engine_adapters::spawn_backtest_host(
            &registry,
            decoder,
            velo_engine_core::backtest_host::BacktestRunConfig {
                job_id: 102,
                trader_id: TraderId::from("TRADER-FAULT-CANCEL"),
                venue,
                parquet_path,
                from_ms: base_ms as u64,
                to_ms: end_ms as u64,
                initial_balance: Money::new(100_000.0, Currency::USDC()),
                latency_ms: 100,
                mode: velo_engine_core::backtest_host::BacktestRunMode::Batch { chunk_frames: 64 },
                risk_gate: risk_gate.clone(),
                strategies: vec![strat_a, strat_b],
            },
        )
        .unwrap();

        let deadline = Instant::now() + WAIT;
        loop {
            if host.backtest_status().state == velo_command::protocol::ReplayState::Completed {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(15));
        }

        let snap = host.snapshot();
        assert_eq!(snap.smart_orders.len(), 1);
        let parent = &snap.smart_orders[0];
        assert_eq!(parent.status, "canceled", "{parent:?}");
        assert_eq!(
            parent.filled_qty,
            Decimal::ZERO,
            "Part A pure-cancel must have zero fills: {parent:?}"
        );
        assert!(parent.active_child_id.is_none(), "{parent:?}");
        assert_eq!(
            parent.slice_index, 0,
            "zero new slices after fault: {parent:?}"
        );
        assert_eq!(a_callbacks_after_fault.load(Ordering::SeqCst), 0);
        assert!(!risk_gate.has_parent_algo_reservation(&parent.parent_id));
        assert_eq!(risk_gate.parent_algo_release_count(&parent.parent_id), 1);
        assert_eq!(b_rejected.load(Ordering::SeqCst), 0);
        assert_eq!(
            b_filled.load(Ordering::SeqCst),
            1,
            "peer B must reuse freed budget after faulted resting child canceled"
        );
    }

    // --- Part B: Fault while Chase child is resting -> LATE FILL arrives before cancel settles ->
    //             zero new slices, zero callbacks to faulted strategy, single release, peer reuses budget! ---
    {
        let parquet_path = tmp.path().join("fault_resting_late_fill.parquet");
        let base_ms: i64 = 1_700_000_000_000;
        // Frames 0..=4: bid=49500, ask=50010 (Chase buy @ 49500 rests open).
        // Frame 4: Strategy A faults and sends CancelChild (with latency_ms=600ms, cancel arrives at t=+2600ms).
        // Frame 5 (t=+2500ms, BEFORE cancel arrives!): ask drops to 49400 -> LATE FILL on resting child!
        // Frames 6..=19: market rebounds to 50000/50010; Peer B submits 0.02 BTC ($1000) order on step 10.
        let frames: Vec<(i64, &str, &str)> = (0..20)
            .map(|i| {
                let ts = base_ms + i * 500;
                if i == 5 {
                    (ts, "49350.0", "49400.0")
                } else if i <= 4 {
                    (ts, "49500.0", "50010.0")
                } else {
                    (ts, "50000.0", "50010.0")
                }
            })
            .collect();
        let end_ms = base_ms + 19 * 500;
        write_replay_l2_parquet(&parquet_path, &frames);

        let decoder = velo_replay::default_decoder_for_venue(venue).unwrap();
        let instrument = decoder.instrument().clone();
        let inst_id = instrument.id();

        // Tight $2200 budget: A's late fill gives $1000 position exposure.
        // If A's $1000 parent reservation leaked, total would be $2000 so Peer B's $1000 order ($3000 > $2200)
        // would be DENIED! With single release on late fill, $1000 + $1000 = $2000 <= $2200 SUCCEEDS!
        let risk_gate =
            velo_engine_core::risk_gate::RiskAdmissionGate::in_memory(None, Some(dec("2200")));
        let a_callbacks_after_fault = Arc::new(AtomicUsize::new(0));
        let a_filled = Arc::new(AtomicUsize::new(0));
        let a_rejected = Arc::new(AtomicUsize::new(0));
        let a_smart_outcomes = Arc::new(Mutex::new(Vec::new()));
        let a_so_events = Arc::new(AtomicUsize::new(0));
        let strat_a_id = StrategyId::from("VELO-STRAT-fault-fill-a");
        let strat_a = velo_engine_core::backtest_host::MountedBacktestStrategy {
            strategy_id: strat_a_id,
            handler: velo_engine_core::backtest_host::MountedHandler::Ready {
                subscriptions: BridgeSubscriptions {
                    instrument_id: inst_id,
                    quotes: true,
                    trades: false,
                    book_deltas: true,
                    bar_types: Vec::new(),
                },
                handler: Box::new(ScriptedFaultSmartOrderHandler {
                    strategy_id: strat_a_id,
                    instrument: instrument.clone(),
                    smart_orders_allowed: true,
                    step: 0,
                    fault_on_step: Some(5), // Frame 4 (1-based step 5) -> faults before frame 5's drop!
                    submit_on_step: Some((
                        1,
                        StrategyTrade::Chase {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: OrderSide::Buy,
                            amount: "0.02".into(),
                            target: "49500".into(),
                            duration_ms: Some(30_000),
                            repeg_threshold_ticks: Some(50),
                            reduce_only: false,
                        },
                    )),
                    faulted_already: false,
                    callbacks_after_fault: Arc::clone(&a_callbacks_after_fault),
                    filled_count: Arc::clone(&a_filled),
                    rejected_count: Arc::clone(&a_rejected),
                    smart_outcomes: Arc::clone(&a_smart_outcomes),
                    smart_events_seen: Arc::clone(&a_so_events),
                }),
            },
            telemetry: BridgeTelemetry::default(),
            activation_gate: velo_engine_core::bridge::MountActivationGate::committed(),
        };

        let b_callbacks_after_fault = Arc::new(AtomicUsize::new(0));
        let b_filled = Arc::new(AtomicUsize::new(0));
        let b_rejected = Arc::new(AtomicUsize::new(0));
        let b_smart_outcomes = Arc::new(Mutex::new(Vec::new()));
        let b_so_events = Arc::new(AtomicUsize::new(0));
        let strat_b_id = StrategyId::from("VELO-STRAT-peer-fill-b");
        let strat_b = velo_engine_core::backtest_host::MountedBacktestStrategy {
            strategy_id: strat_b_id,
            handler: velo_engine_core::backtest_host::MountedHandler::Ready {
                subscriptions: BridgeSubscriptions {
                    instrument_id: inst_id,
                    quotes: true,
                    trades: false,
                    book_deltas: true,
                    bar_types: Vec::new(),
                },
                handler: Box::new(ScriptedFaultSmartOrderHandler {
                    strategy_id: strat_b_id,
                    instrument: instrument.clone(),
                    smart_orders_allowed: true,
                    step: 0,
                    fault_on_step: None,
                    submit_on_step: Some((
                        10,
                        StrategyTrade::Market {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: OrderSide::Buy,
                            amount: "0.02".into(),
                            slippage_bps: None,
                            reduce_only: false,
                            tp: None,
                            sl: None,
                        },
                    )),
                    faulted_already: false,
                    callbacks_after_fault: Arc::clone(&b_callbacks_after_fault),
                    filled_count: Arc::clone(&b_filled),
                    rejected_count: Arc::clone(&b_rejected),
                    smart_outcomes: Arc::clone(&b_smart_outcomes),
                    smart_events_seen: Arc::clone(&b_so_events),
                }),
            },
            telemetry: BridgeTelemetry::default(),
            activation_gate: velo_engine_core::bridge::MountActivationGate::committed(),
        };

        let host = velod::engine_adapters::spawn_backtest_host(
            &registry,
            decoder,
            velo_engine_core::backtest_host::BacktestRunConfig {
                job_id: 103,
                trader_id: TraderId::from("TRADER-FAULT-LATE-FILL"),
                venue,
                parquet_path,
                from_ms: base_ms as u64,
                to_ms: end_ms as u64,
                initial_balance: Money::new(100_000.0, Currency::USDC()),
                latency_ms: 600,
                mode: velo_engine_core::backtest_host::BacktestRunMode::Batch { chunk_frames: 64 },
                risk_gate: risk_gate.clone(),
                strategies: vec![strat_a, strat_b],
            },
        )
        .unwrap();

        let deadline = Instant::now() + WAIT;
        loop {
            if host.backtest_status().state == velo_command::protocol::ReplayState::Completed {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(15));
        }

        let snap = host.snapshot();
        assert_eq!(snap.smart_orders.len(), 1);
        let parent = &snap.smart_orders[0];
        assert_eq!(
            parent.status, "completed",
            "Part B must deterministically complete on pre-cancel-confirm 0.02 late fill: {parent:?}"
        );
        assert_eq!(
            parent.filled_qty,
            dec("0.02"),
            "Part B must strictly assert Strategy A's actual late-filled qty == 0.02: {parent:?}"
        );
        assert_eq!(
            parent.remaining_qty,
            Decimal::ZERO,
            "Part B remaining qty must be 0 after 0.02 late fill: {parent:?}"
        );
        assert!(parent.active_child_id.is_none(), "{parent:?}");
        assert_eq!(
            parent.slice_index, 0,
            "zero new slices after fault: {parent:?}"
        );
        assert_eq!(
            a_callbacks_after_fault.load(Ordering::SeqCst),
            0,
            "zero callbacks may be delivered to faulted strategy A"
        );
        assert!(!risk_gate.has_parent_algo_reservation(&parent.parent_id));
        assert_eq!(
            risk_gate.parent_algo_release_count(&parent.parent_id),
            1,
            "reservation must be released strictly once"
        );
        assert_eq!(b_rejected.load(Ordering::SeqCst), 0);
        assert_eq!(
            b_filled.load(Ordering::SeqCst),
            1,
            "peer B must reuse freed budget after faulted resting child reconciled"
        );
    }
}

#[test]
fn replay_bridge_rejects_smart_orders_when_disabled_by_host() {
    let tmp = TempDir::new().unwrap();
    let parquet_path = tmp.path().join("bridge_nocap.parquet");
    let base_ms: i64 = 1_700_000_000_000;
    let frames: Vec<(i64, &str, &str)> = (0..6)
        .map(|i| (base_ms + i * 500, "50000.0", "50010.0"))
        .collect();
    let end_ms = base_ms + 5 * 500;
    write_replay_l2_parquet(&parquet_path, &frames);

    let venue = Venue::from("HYPERLIQUID");
    let decoder = velo_replay::default_decoder_for_venue(venue).unwrap();
    let instrument = decoder.instrument().clone();
    let inst_id = instrument.id();
    let risk_gate = velo_engine_core::risk_gate::RiskAdmissionGate::in_memory(None, None);

    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let so_events = Arc::new(AtomicUsize::new(0));
    let strat_id = StrategyId::from("VELO-STRAT-bridge-nocap");
    let strat = velo_engine_core::backtest_host::MountedBacktestStrategy {
        strategy_id: strat_id,
        handler: velo_engine_core::backtest_host::MountedHandler::Ready {
            subscriptions: BridgeSubscriptions {
                instrument_id: inst_id,
                quotes: true,
                trades: false,
                book_deltas: true,
                bar_types: Vec::new(),
            },
            handler: Box::new(ScriptedFaultSmartOrderHandler {
                strategy_id: strat_id,
                instrument: instrument.clone(),
                smart_orders_allowed: false,
                step: 0,
                fault_on_step: None,
                submit_on_step: Some((
                    1,
                    StrategyTrade::Chase {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.01".into(),
                        target: "49500".into(),
                        duration_ms: Some(10_000),
                        repeg_threshold_ticks: None,
                        reduce_only: false,
                    },
                )),
                faulted_already: false,
                callbacks_after_fault: Arc::new(AtomicUsize::new(0)),
                filled_count: Arc::new(AtomicUsize::new(0)),
                rejected_count: Arc::new(AtomicUsize::new(0)),
                smart_outcomes: Arc::clone(&outcomes),
                smart_events_seen: Arc::clone(&so_events),
            }),
        },
        telemetry: BridgeTelemetry::default(),
        activation_gate: velo_engine_core::bridge::MountActivationGate::committed(),
    };

    let registry = VenueRegistry::with_defaults();
    let host = velod::engine_adapters::spawn_backtest_host(
        &registry,
        decoder,
        velo_engine_core::backtest_host::BacktestRunConfig {
            job_id: 104,
            trader_id: TraderId::from("TRADER-BRIDGE-NOCAP"),
            venue,
            parquet_path,
            from_ms: base_ms as u64,
            to_ms: end_ms as u64,
            initial_balance: Money::new(100_000.0, Currency::USDC()),
            latency_ms: 0,
            mode: velo_engine_core::backtest_host::BacktestRunMode::Batch { chunk_frames: 64 },
            risk_gate,
            strategies: vec![strat],
        },
    )
    .unwrap();

    let deadline = Instant::now() + WAIT;
    loop {
        if host.backtest_status().state == velo_command::protocol::ReplayState::Completed {
            break;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(15));
    }

    let snap = host.snapshot();
    assert!(
        snap.smart_orders.is_empty(),
        "VeloStrategyBridge defense-in-depth must create ZERO smart orders when !smart_orders_allowed: {:?}",
        snap.smart_orders
    );
    assert_eq!(
        outcomes.lock().unwrap().as_slice(),
        &[Err("unsupported_capability".to_owned())],
        "VeloStrategyBridge must return unsupported_capability"
    );
    assert_eq!(so_events.load(Ordering::SeqCst), 0);
}

// ---------------------------------------------------------------------------
// Final Audit Fix 2 (`item:102 e1840`): Slow-Snapshot Startup Recovery When
// `active_child_id` Is Temporarily Absent From Cache
// ---------------------------------------------------------------------------

#[test]
fn slow_snapshot_missing_active_child_tracks_and_cancels_when_order_appears() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("slow_snapshot_missing_child_open.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let alpha_id = StrategyId::from("VELO-STRAT-slow-miss-open");

        // --- Run 1: Create persisted strategy-owned parent with resting child + pending intent ---
        let (parent_id, active_cid_str, saved_order) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst = ctx.resolve_instrument("BTC").unwrap();
            let (_frozen, _rx) = attach_live_strategy_instance(&ctx, alpha_id, inst.id(), 1, true);

            let p = match ctx
                .execute_strategy_trade_with_epoch(
                    alpha_id,
                    1,
                    &StrategyTrade::Chase {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.02".into(),
                        target: "50000".into(),
                        duration_ms: Some(60_000),
                        repeg_threshold_ticks: Some(10),
                        reduce_only: false,
                    },
                    &inst,
                )
                .await
                .unwrap()
                .exchange
                .unwrap()
            {
                ExchangeResult::SmartOrder(s) => s,
                other => panic!("expected SmartOrder, got {other:?}"),
            };

            timeout(Duration::from_secs(5), async {
                loop {
                    if !state.open_orders.lock().unwrap().is_empty() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("child resting on mock venue");

            let db = ctx.intent_db().unwrap();
            let row = db
                .load_active_smart_order_parents()
                .unwrap()
                .into_iter()
                .find(|r| r.parent_id == p.parent_id)
                .expect("persisted strategy parent");
            let dec_parent: SmartOrderParent = velod::persisted_to_parent(&row).unwrap();
            let active_cid_str = dec_parent.active_child_id.clone().expect("active_child_id");
            let active_cid =
                nautilus_model::identifiers::ClientOrderId::from(active_cid_str.as_str());
            let saved_order = timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(o) = ctx.cache.borrow().order(&active_cid).map(|o| (*o).clone())
                        && nautilus_model::orders::Order::venue_order_id(&o).is_some()
                    {
                        return o;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("child accepted in Cache with venue_order_id");

            // Remove order_intents row before Run 2 builds its Cache so Run 2 starts with a
            // genuine initial Cache miss, then we re-insert the pending intent right before
            // `recover_from_db()`!
            db.remove_order_intent(&active_cid).unwrap();
            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (p.parent_id, active_cid_str, saved_order)
        };

        let oid_count_before_restart = state.next_oid.load(Ordering::SeqCst);

        // --- Run 2: Restart under SAME owner_epoch with slow snapshot AND initial Cache miss ---
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        let active_cid = nautilus_model::identifiers::ClientOrderId::from(active_cid_str.as_str());
        assert!(
            ctx2.cache.borrow().order(&active_cid).is_none(),
            "initial Cache lookup MUST be a miss during slow snapshot"
        );
        assert!(
            ctx2.risk_gate.account_reconcile_blocking(),
            "account reconciliation must still be blocked"
        );

        // Re-insert the pending intent row in SQLite (simulating unconfirmed intent in
        // `order_intents` while Cache has not yet received the venue open-order snapshot).
        {
            use nautilus_common::cache::database::CacheDatabaseAdapter;
            use nautilus_model::{events::OrderEventAny, orders::OrderAny};
            let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                saved_order.init_event().clone(),
            )])
            .unwrap();
            let db2 = ctx2.intent_db().unwrap();
            db2.add_order(&intent_order, None).unwrap();
            assert!(
                db2.list_order_intents()
                    .unwrap()
                    .iter()
                    .any(|r| r.client_order_id == active_cid),
                "pending intent for active_child_id must be present during recover_from_db"
            );
        }

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        // Parent MUST NOT be prematurely Halted; it must stay tracked with reservation held!
        let during_slow = mgr2
            .query_parents(None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == parent_id)
            .expect("recovered parent visible during slow snapshot");
        assert_eq!(
            during_slow.status, "active",
            "initial Cache miss during slow snapshot must NOT prematurely halt parent: {during_slow:?}"
        );
        assert_eq!(
            during_slow.active_child_id.as_deref(),
            Some(active_cid_str.as_str())
        );
        assert!(
            ctx2.risk_gate.has_parent_algo_reservation(&parent_id),
            "closing reservation must remain held while child is unconfirmed"
        );
        assert_eq!(ctx2.risk_gate.parent_algo_release_count(&parent_id), 0);
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "zero new child slices may be dispatched"
        );

        // Now the initially missing child appears in Cache as an open resting order,
        // and the slow snapshot completes -> deferred recovery cancels & reconciles it!
        state
            .hide_open_orders_until_release
            .store(false, Ordering::SeqCst);
        ctx2.cache
            .borrow_mut()
            .add_order(saved_order, None, None, false)
            .unwrap();
        assert!(ctx2.cache.borrow().order(&active_cid).is_some());

        // Release slow snapshot so `complete_deferred_startup_recovery` runs!
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                let p = mgr2
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == parent_id)
                    .unwrap();
                if p.status == "halted" && p.active_child_id.is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("parent converged to terminal after open child canceled");

        assert!(
            state.open_orders.lock().unwrap().is_empty(),
            "late open child must be canceled on mock venue"
        );
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "zero new child slices may EVER be dispatched during recovery"
        );
        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&parent_id));
        assert_eq!(
            ctx2.risk_gate.parent_algo_release_count(&parent_id),
            1,
            "reservation must be released strictly once"
        );

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn slow_snapshot_missing_active_child_reconciles_late_fill_and_late_cancel() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp
            .path()
            .join("slow_snapshot_missing_child_late_events.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let alpha_id = StrategyId::from("VELO-STRAT-slow-miss-events");

        // --- Run 1: Persist TWO strategy parents with resting children + pending intents ---
        let (
            (p_cancel_id, cid_cancel_str, oid_cancel, order_cancel),
            (p_fill_id, cid_fill_str, oid_fill, order_fill),
        ) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst = ctx.resolve_instrument("BTC").unwrap();
            let (_frozen, _rx) = attach_live_strategy_instance(&ctx, alpha_id, inst.id(), 1, true);

            let p1 = match ctx
                .execute_strategy_trade_with_epoch(
                    alpha_id,
                    1,
                    &StrategyTrade::Chase {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.02".into(),
                        target: "50000".into(),
                        duration_ms: Some(60_000),
                        repeg_threshold_ticks: Some(10),
                        reduce_only: false,
                    },
                    &inst,
                )
                .await
                .unwrap()
                .exchange
                .unwrap()
            {
                ExchangeResult::SmartOrder(s) => s,
                other => panic!("expected SmartOrder 1, got {other:?}"),
            };
            let o1 = timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(o) = state.open_orders.lock().unwrap().first().cloned() {
                        return o;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("child 1 resting");

            let p2 = match ctx
                .execute_strategy_trade_with_epoch(
                    alpha_id,
                    1,
                    &StrategyTrade::Chase {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.02".into(),
                        target: "49990".into(),
                        duration_ms: Some(60_000),
                        repeg_threshold_ticks: Some(10),
                        reduce_only: false,
                    },
                    &inst,
                )
                .await
                .unwrap()
                .exchange
                .unwrap()
            {
                ExchangeResult::SmartOrder(s) => s,
                other => panic!("expected SmartOrder 2, got {other:?}"),
            };
            let o2 = timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(o) = state
                        .open_orders
                        .lock()
                        .unwrap()
                        .iter()
                        .find(|o| o.oid != o1.oid)
                        .cloned()
                    {
                        return o;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("child 2 resting");

            let db = ctx.intent_db().unwrap();
            let rows = db.load_active_smart_order_parents().unwrap();
            let dec1: SmartOrderParent = velod::persisted_to_parent(
                rows.iter().find(|r| r.parent_id == p1.parent_id).unwrap(),
            )
            .unwrap();
            let dec2: SmartOrderParent = velod::persisted_to_parent(
                rows.iter().find(|r| r.parent_id == p2.parent_id).unwrap(),
            )
            .unwrap();
            let cid1_str = dec1.active_child_id.clone().expect("cid1");
            let cid2_str = dec2.active_child_id.clone().expect("cid2");
            let cid1 = nautilus_model::identifiers::ClientOrderId::from(cid1_str.as_str());
            let cid2 = nautilus_model::identifiers::ClientOrderId::from(cid2_str.as_str());
            let (order1, order2) = timeout(Duration::from_secs(5), async {
                loop {
                    let pair = {
                        let cache = ctx.cache.borrow();
                        match (cache.order(&cid1), cache.order(&cid2)) {
                            (Some(o1_c), Some(o2_c))
                                if nautilus_model::orders::Order::venue_order_id(&*o1_c)
                                    .is_some()
                                    && nautilus_model::orders::Order::venue_order_id(&*o2_c)
                                        .is_some() =>
                            {
                                Some(((*o1_c).clone(), (*o2_c).clone()))
                            }
                            _ => None,
                        }
                    };
                    if let Some(pair) = pair {
                        return pair;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("both children accepted in Cache");

            // Remove order_intents rows before Run 2 builds Cache so Run 2 starts with genuine
            // initial Cache misses, then re-insert pending intents right before `recover_from_db()`!
            db.remove_order_intent(&cid1).unwrap();
            db.remove_order_intent(&cid2).unwrap();
            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (
                (p1.parent_id, cid1_str, o1.oid, order1),
                (p2.parent_id, cid2_str, o2.oid, order2),
            )
        };

        let oid_count_before_restart = state.next_oid.load(Ordering::SeqCst);

        // --- Run 2: Restart under SAME owner_epoch with slow snapshot + initial Cache miss ---
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        let cid_cancel = nautilus_model::identifiers::ClientOrderId::from(cid_cancel_str.as_str());
        let cid_fill = nautilus_model::identifiers::ClientOrderId::from(cid_fill_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid_cancel).is_none());
        assert!(ctx2.cache.borrow().order(&cid_fill).is_none());
        assert!(ctx2.risk_gate.account_reconcile_blocking());

        {
            use nautilus_common::cache::database::CacheDatabaseAdapter;
            use nautilus_model::{events::OrderEventAny, orders::OrderAny};
            let db2 = ctx2.intent_db().unwrap();
            for ord in [&order_cancel, &order_fill] {
                let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                    ord.init_event().clone(),
                )])
                .unwrap();
                db2.add_order(&intent_order, None).unwrap();
            }
            let intents = db2.list_order_intents().unwrap();
            assert!(intents.iter().any(|r| r.client_order_id == cid_cancel));
            assert!(intents.iter().any(|r| r.client_order_id == cid_fill));
        }

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        // Both parents stayed tracked (NOT prematurely Halted) with reservations held!
        let mid_parents = mgr2.query_parents(None).unwrap();
        let mid1 = mid_parents
            .iter()
            .find(|p| p.parent_id == p_cancel_id)
            .unwrap();
        let mid2 = mid_parents
            .iter()
            .find(|p| p.parent_id == p_fill_id)
            .unwrap();
        assert_eq!(
            mid1.status, "active",
            "p_cancel must not be prematurely halted"
        );
        assert_eq!(
            mid2.status, "active",
            "p_fill must not be prematurely halted"
        );
        assert!(ctx2.risk_gate.has_parent_algo_reservation(&p_cancel_id));
        assert!(ctx2.risk_gate.has_parent_algo_reservation(&p_fill_id));
        assert_eq!(ctx2.risk_gate.parent_algo_release_count(&p_cancel_id), 0);
        assert_eq!(ctx2.risk_gate.parent_algo_release_count(&p_fill_id), 0);

        // Now deliver late partial fill (0.008) + late cancel on p_cancel, AND late full fill
        // (0.02) on p_fill! First hydrate the two orders into Cache right as the late venue events
        // arrive (or publish on the event bus) so ExecutionEngine routes the WS fills/cancels.
        ctx2.cache
            .borrow_mut()
            .add_order(order_cancel, None, None, false)
            .unwrap();
        ctx2.cache
            .borrow_mut()
            .add_order(order_fill, None, None, false)
            .unwrap();
        state.inject_fill_by_oid(oid_cancel, dec("0.008"), 1_700_000_010_000);
        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr2
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == p_cancel_id)
                    .unwrap();
                if p.filled_qty == dec("0.008") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("late partial fill accounted on p_cancel");
        assert!(
            ctx2.risk_gate.has_parent_algo_reservation(&p_cancel_id),
            "reservation must remain held after partial fill before terminal cancel"
        );
        assert_eq!(ctx2.risk_gate.parent_algo_release_count(&p_cancel_id), 0);

        state.inject_cancel_by_oid(oid_cancel, 1_700_000_011_000);
        state.inject_fill_by_oid(oid_fill, dec("0.02"), 1_700_000_012_000);

        timeout(Duration::from_secs(10), async {
            loop {
                let all = mgr2.query_parents(None).unwrap();
                let p1 = all.iter().find(|p| p.parent_id == p_cancel_id).unwrap();
                let p2 = all.iter().find(|p| p.parent_id == p_fill_id).unwrap();
                if p1.status == "halted"
                    && p1.active_child_id.is_none()
                    && p2.status == "completed"
                    && p2.active_child_id.is_none()
                {
                    assert_eq!(p1.filled_qty, dec("0.008"));
                    assert_eq!(p1.remaining_qty, dec("0.012"));
                    assert_eq!(p2.filled_qty, dec("0.02"));
                    assert_eq!(p2.remaining_qty, Decimal::ZERO);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("both parents reconciled late fill/cancel to terminal cleanly");

        // Now also release slow snapshot so `complete_deferred_startup_recovery` completes and verify
        // zero double-release and zero new child slices!
        state
            .hide_open_orders_until_release
            .store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();
        tokio::time::sleep(Duration::from_millis(120)).await;

        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "zero new child slices may be dispatched"
        );
        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&p_cancel_id));
        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&p_fill_id));
        assert_eq!(
            ctx2.risk_gate.parent_algo_release_count(&p_cancel_id),
            1,
            "p_cancel reservation must be released strictly once"
        );
        assert_eq!(
            ctx2.risk_gate.parent_algo_release_count(&p_fill_id),
            1,
            "p_fill reservation must be released strictly once"
        );

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn early_cancel_overtaking_submit_redrives_cancel_on_late_order_accepted() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("early_cancel_overtake_submit.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted.wait_until_ready(&ctx, WAIT).await.unwrap();

        let mgr = Rc::new(SmartOrderManager::new());
        mgr.attach_context(&ctx);
        let inst = ctx.resolve_instrument("BTC").unwrap();
        let inst_id = inst.id();
        let owner_epoch = ctx.owner_epoch();
        let sid = StrategyId::from("VELO-STRAT-early-cancel-race");
        let (_frozen, _rx) = attach_live_strategy_instance(&ctx, sid, inst_id, 1, true);

        // Hold the next SubmitOrder acceptance on the mock WS server so CancelOrder deterministically
        // overtakes SubmitOrder and receives OrderCancelRejected before OrderAccepted arrives.
        state.hold_next_order_accept.store(true, Ordering::SeqCst);

        let ExchangeResult::SmartOrder(parent) = ctx
            .execute_strategy_trade_with_epoch(
                sid,
                1,
                &StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    target: "49900".into(),
                    duration_ms: Some(60_000),
                    repeg_threshold_ticks: Some(10),
                    reduce_only: false,
                },
                &inst,
            )
            .await
            .unwrap()
            .exchange
            .unwrap()
        else {
            panic!("expected Chase SmartOrder");
        };

        let active_cid_str = timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == parent.parent_id)
                    .unwrap();
                if state.order_accept_held.load(Ordering::SeqCst)
                    && let Some(cid) = p.active_child_id
                {
                    return cid;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("child submit reached venue and is held before OrderAccepted");

        let active_cid = nautilus_model::identifiers::ClientOrderId::from(active_cid_str.as_str());
        assert!(
            ctx.cache
                .borrow()
                .order(&active_cid)
                .is_some_and(|o| nautilus_model::orders::Order::venue_order_id(&*o).is_none()),
            "child must still be Submitted without venue_order_id before early cancel"
        );
        assert!(ctx.risk_gate.has_parent_algo_reservation(&parent.parent_id));
        assert_eq!(
            ctx.risk_gate.parent_algo_release_count(&parent.parent_id),
            0
        );

        // Issue strategy stop/handover cancel while SubmitOrder is still in flight.
        mgr.fence_strategy_parents(sid, owner_epoch, 1);
        let mgr_cancel = Rc::clone(&mgr);
        let cancel_task = tokio::task::spawn_local(async move {
            mgr_cancel
                .cancel_strategy_parents_for_stop_or_handover(
                    sid,
                    Some((owner_epoch, 1)),
                    tokio::time::Instant::now() + Duration::from_secs(5),
                    false,
                    false,
                )
                .await
        });

        // Wait until the early cancel is rejected by the venue and SmartOrderManager processes
        // OrderCancelRejected (clearing awaiting_cancel_confirm while parent stays Canceling).
        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == parent.parent_id)
                    .unwrap();
                if state.cancel_reject_count.load(Ordering::SeqCst) >= 1
                    && p.status == "canceling"
                    && p.last_error
                        .as_deref()
                        .is_some_and(|e| e.contains("Cancel rejected"))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("early cancel must receive OrderCancelRejected before OrderAccepted");

        // Now deliver the late OrderAccepted from the venue; SmartOrderManager MUST automatically
        // re-drive CancelChild to terminal state without stranding the child.
        state.release_held_order.notify_waiters();

        let canceled_count = timeout(Duration::from_secs(5), cancel_task)
            .await
            .expect("cancel task must not time out")
            .expect("cancel task panicked")
            .expect("cancel_strategy_parents_for_stop_or_handover failed");
        assert_eq!(
            canceled_count, 1,
            "parent must converge cleanly to terminal canceled after late OrderAccepted"
        );

        let final_parent = mgr
            .query_parents(None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == parent.parent_id)
            .unwrap();
        assert_eq!(final_parent.status, "canceled");
        assert_eq!(final_parent.active_child_id, None);
        assert!(
            state.open_orders.lock().unwrap().is_empty(),
            "child must NOT be stranded open on venue after late OrderAccepted"
        );
        assert!(
            ctx.cache
                .borrow()
                .order(&active_cid)
                .is_some_and(|o| nautilus_model::orders::Order::is_canceled(&*o)),
            "child order must reach canceled terminal state in Cache"
        );
        assert!(
            !ctx.risk_gate.has_parent_algo_reservation(&parent.parent_id),
            "parent reservation must be released"
        );
        assert_eq!(
            ctx.risk_gate.parent_algo_release_count(&parent.parent_id),
            1,
            "parent reservation must be released strictly once"
        );

        mgr.shutdown().await;
        hosted.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn manual_canceling_slow_snapshot_cache_miss_reconciles_open_and_absent_children() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("manual_canceling_slow_snapshot.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        // --- Run 1: Persist TWO manual Canceling parents with active children ---
        let ((p_open_id, cid_open_str, order_open), (p_absent_id, cid_absent_str)) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);

            let cmd_open = parse_command("chase buy 0.02 to 49900 for BTC").unwrap();
            let p_open = mgr.submit_command(&cmd_open, Some("BTC")).await.unwrap();
            assert_eq!(p_open.owner_strategy_id, None);

            let cmd_absent = parse_command("chase buy 0.02 to 49890 for BTC").unwrap();
            let p_absent = mgr.submit_command(&cmd_absent, Some("BTC")).await.unwrap();
            assert_eq!(p_absent.owner_strategy_id, None);

            let (cid_open_str, order_open, cid_absent_str, oid_absent) =
                timeout(Duration::from_secs(5), async {
                    loop {
                        let all = mgr.query_parents(None).unwrap();
                        let po = all
                            .iter()
                            .find(|p| p.parent_id == p_open.parent_id)
                            .unwrap();
                        let pa = all
                            .iter()
                            .find(|p| p.parent_id == p_absent.parent_id)
                            .unwrap();
                        if let (Some(co), Some(ca)) =
                            (po.active_child_id.as_deref(), pa.active_child_id.as_deref())
                        {
                            let cid_o = nautilus_model::identifiers::ClientOrderId::from(co);
                            let cid_a = nautilus_model::identifiers::ClientOrderId::from(ca);
                            let cache = ctx.cache.borrow();
                            if let (Some(oo), Some(oa)) = (cache.order(&cid_o), cache.order(&cid_a))
                                && nautilus_model::orders::Order::venue_order_id(&*oo).is_some()
                                && let Some(voi_a) =
                                    nautilus_model::orders::Order::venue_order_id(&*oa)
                            {
                                let oid_a: u64 = voi_a.as_str().parse().unwrap();
                                return (co.to_owned(), (*oo).clone(), ca.to_owned(), oid_a);
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("both manual children resting and accepted in Cache");

            // Suppress cancel confirm so both manual parents persist as `Canceling` across crash.
            state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
            let _ = tokio::time::timeout(
                Duration::from_millis(120),
                mgr.cancel_parent(&p_open.parent_id),
            )
            .await;
            let _ = tokio::time::timeout(
                Duration::from_millis(120),
                mgr.cancel_parent(&p_absent.parent_id),
            )
            .await;

            let db = ctx.intent_db().unwrap();
            let rows = db.load_active_smart_order_parents().unwrap();
            for pid in [&p_open.parent_id, &p_absent.parent_id] {
                let row = rows.iter().find(|r| r.parent_id == *pid).unwrap();
                let dec_p: SmartOrderParent = velod::persisted_to_parent(row).unwrap();
                assert_eq!(dec_p.status, SmartOrderStatus::Canceling);
                assert_eq!(dec_p.owner_strategy_id, None);
                assert!(dec_p.active_child_id.is_some());
            }

            // Remove order_intents so Run 2 starts with genuine initial Cache misses, and remove
            // p_absent's order from the venue so it is absent after startup sync.
            let cid_open = nautilus_model::identifiers::ClientOrderId::from(cid_open_str.as_str());
            let cid_absent =
                nautilus_model::identifiers::ClientOrderId::from(cid_absent_str.as_str());
            db.remove_order_intent(&cid_open).unwrap();
            db.remove_order_intent(&cid_absent).unwrap();
            state
                .open_orders
                .lock()
                .unwrap()
                .retain(|o| o.oid != oid_absent);

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (
                (p_open.parent_id, cid_open_str, order_open),
                (p_absent.parent_id, cid_absent_str),
            )
        };

        let oid_count_before_restart = state.next_oid.load(Ordering::SeqCst);

        // --- Run 2: Restart under SAME owner_epoch with slow snapshot + initial Cache misses ---
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        let cid_open = nautilus_model::identifiers::ClientOrderId::from(cid_open_str.as_str());
        let cid_absent = nautilus_model::identifiers::ClientOrderId::from(cid_absent_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid_open).is_none());
        assert!(ctx2.cache.borrow().order(&cid_absent).is_none());
        assert!(ctx2.risk_gate.account_reconcile_blocking());

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        // Both manual Canceling parents are parked with closing reservations held.
        let mid_parents = mgr2.query_parents(None).unwrap();
        for pid in [&p_open_id, &p_absent_id] {
            let p = mid_parents.iter().find(|p| p.parent_id == *pid).unwrap();
            assert_eq!(p.status, "canceling");
            assert_eq!(p.owner_strategy_id, None);
            assert!(
                ctx2.risk_gate.has_parent_algo_reservation(pid),
                "closing reservation must be held during slow snapshot for {pid}"
            );
            assert_eq!(ctx2.risk_gate.parent_algo_release_count(pid), 0);
        }

        // Subcase 1: open child for p_open appears in Cache when startup snapshot completes.
        // Subcase 2: child for p_absent remains absent from Cache (and order_intents).
        ctx2.cache
            .borrow_mut()
            .add_order(order_open, None, None, false)
            .unwrap();
        state
            .hide_open_orders_until_release
            .store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                let all = mgr2.query_parents(None).unwrap();
                let po = all.iter().find(|p| p.parent_id == p_open_id).unwrap();
                let pa = all.iter().find(|p| p.parent_id == p_absent_id).unwrap();
                if po.status == "canceled"
                    && po.active_child_id.is_none()
                    && pa.status == "canceled"
                    && pa.active_child_id.is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("both manual Canceling parents must reconcile out of canceling to terminal");

        assert!(
            state.open_orders.lock().unwrap().is_empty(),
            "manual Canceling parent's open child must be canceled on venue (not stranded)"
        );
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "zero new child orders may be submitted during Canceling reconciliation"
        );
        for pid in [&p_open_id, &p_absent_id] {
            assert!(
                !ctx2.risk_gate.has_parent_algo_reservation(pid),
                "closing reservation must be released with zero leak for {pid}"
            );
            assert_eq!(
                ctx2.risk_gate.parent_algo_release_count(pid),
                1,
                "closing reservation must be released strictly once for {pid}"
            );
        }

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn manual_reduce_only_active_slow_snapshot_cache_miss_never_paused_halted_or_leaked() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("manual_reduce_only_slow_snapshot.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        // Seed an existing 0.10 BTC long position ($5,000 exposure at $50,000) so reduce-only
        // sell orders are valid and exceed a $1,000 max_market_exposure cap on Run 2.
        state.apply_fill("BTC", "B", dec("0.10"));
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        // --- Run 1: Persist TWO manual reduce_only: true Active parents with active children ---
        // 1. `p_chase_ro`: real Chase sell reduce_only order resting on the mock venue.
        // 2. `p_nopx_ro`: manual reduce_only Active parent whose open child has NO price
        //    (`open_ref_px == None`) to also exercise the missing-price guard under max_market_exposure.
        let ((p_chase_ro_id, cid_ro_str, oid_ro, order_ro), (p_nopx_ro_id, cid_nopx_str)) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst = ctx.resolve_instrument("BTC").unwrap();

            let ro_cmd = parse_command("chase sell 0.02 to 50010 reduce for BTC").unwrap();
            let p_ro = mgr.submit_command(&ro_cmd, Some("BTC")).await.unwrap();
            assert_eq!(p_ro.owner_strategy_id, None);
            assert!(p_ro.reduce_only);
            assert!(!ctx.risk_gate.has_parent_algo_reservation(&p_ro.parent_id));

            let (cid_ro_str, oid_ro, order_ro) = timeout(Duration::from_secs(5), async {
                loop {
                    let p = mgr
                        .query_parents(None)
                        .unwrap()
                        .into_iter()
                        .find(|p| p.parent_id == p_ro.parent_id)
                        .unwrap();
                    if let Some(cid_str) = p.active_child_id.as_deref() {
                        let cid = nautilus_model::identifiers::ClientOrderId::from(cid_str);
                        let cache = ctx.cache.borrow();
                        if let Some(ord) = cache.order(&cid)
                            && let Some(voi) = nautilus_model::orders::Order::venue_order_id(&*ord)
                        {
                            let oid: u64 = voi.as_str().parse().unwrap();
                            return (cid_str.to_owned(), oid, (*ord).clone());
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("reduce_only Chase child resting in Cache");

            // Also persist a manual reduce_only Active parent with NO price_bound and NO
            // active_child_price (`open_ref_px == None`).
            let cid_nopx_str = "VELO-ALGO-RO-NOPX-001".to_owned();
            let mut nopx_parent = SmartOrderParent::new_chase(
                SmartOrderParams {
                    parent_id: "ALGO-MANUAL-RO-NOPX".into(),
                    account_id: ctx.account_id.to_string(),
                    instrument_id: inst.id().to_string(),
                    side: OrderSide::Sell,
                    reduce_only: true,
                    total_qty: dec("0.01"),
                    size_increment: dec("0.0001"),
                    price_increment: dec("0.1"),
                    deadline_ms: None,
                    price_bound: None,
                    owner_epoch: ctx.owner_epoch(),
                    run_epoch: 1,
                    seed: 7,
                    now_ms: 1_000,
                },
                5,
            )
            .unwrap();
            nopx_parent.active_child_id = Some(cid_nopx_str.clone());
            nopx_parent.active_child_qty = dec("0.01");
            nopx_parent.active_child_price = None;

            let db = ctx.intent_db().unwrap();
            let nopx_row = parent_to_persisted(&nopx_parent).unwrap();
            db.upsert_smart_order_parent(&nopx_row).unwrap();

            // Remove order_intent for cid_ro so Run 2 starts with genuine initial Cache misses.
            let cid_ro = nautilus_model::identifiers::ClientOrderId::from(cid_ro_str.as_str());
            db.remove_order_intent(&cid_ro).unwrap();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (
                (p_ro.parent_id, cid_ro_str, oid_ro, order_ro),
                (nopx_parent.parent_id, cid_nopx_str),
            )
        };

        // --- Run 2: Restart under SAME owner_epoch with slow snapshot + Cache miss AND
        //     max_market_exposure=$1,000 (strictly below existing $5,000 BTC position!) ---
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("1000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        let cid_ro = nautilus_model::identifiers::ClientOrderId::from(cid_ro_str.as_str());
        let cid_nopx = nautilus_model::identifiers::ClientOrderId::from(cid_nopx_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid_ro).is_none());
        assert!(ctx2.cache.borrow().order(&cid_nopx).is_none());
        assert!(ctx2.risk_gate.account_reconcile_blocking());

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        // Both reduce_only parents parked on Cache miss with ZERO opening reservations.
        for pid in [&p_chase_ro_id, &p_nopx_ro_id] {
            let p = mgr2
                .query_parents(None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == *pid)
                .unwrap();
            assert_eq!(p.status, "active");
            assert!(!ctx2.risk_gate.has_parent_algo_reservation(pid));
            assert_eq!(ctx2.risk_gate.parent_algo_release_count(pid), 0);
        }

        // Enable reversible operator pause BEFORE deferred startup recovery runs!
        ctx2.risk_gate
            .set_paused(true, Some(&ctx2.risk_engine))
            .unwrap();
        assert!(ctx2.risk_gate.settings().paused);

        // Hydrate both open reduce_only children into Cache:
        // - `order_ro`: resting Limit order for `p_chase_ro`
        // - `nopx_order`: open Market order (price() == None!) for `p_nopx_ro`
        let inst2 = ctx2.resolve_instrument("BTC").unwrap();
        let nopx_order = {
            use nautilus_core::{UUID4, UnixNanos};
            use nautilus_model::{
                enums::TimeInForce,
                events::{OrderAccepted, OrderEventAny, OrderInitialized, OrderSubmitted},
                identifiers::VenueOrderId,
                orders::OrderAny,
                types::Quantity,
            };
            let init = OrderInitialized::new(
                ctx2.trader_id,
                StrategyId::from("VELO-MANUAL-DESK"),
                inst2.id(),
                cid_nopx,
                OrderSide::Sell,
                nautilus_model::enums::OrderType::Market,
                Quantity::from("0.0100"),
                TimeInForce::Ioc,
                false,
                true,
                false,
                false,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_000_000_000u64),
                UnixNanos::from(1_700_000_000_000_000_000u64),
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
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            );
            let sub = OrderSubmitted::new(
                ctx2.trader_id,
                StrategyId::from("VELO-MANUAL-DESK"),
                inst2.id(),
                cid_nopx,
                ctx2.account_id,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_001_000_000u64),
                UnixNanos::from(1_700_000_000_001_000_000u64),
            );
            let acc = OrderAccepted::new(
                ctx2.trader_id,
                StrategyId::from("VELO-MANUAL-DESK"),
                inst2.id(),
                cid_nopx,
                VenueOrderId::from("999001"),
                ctx2.account_id,
                UUID4::new(),
                UnixNanos::from(1_700_000_000_002_000_000u64),
                UnixNanos::from(1_700_000_000_002_000_000u64),
                false,
            );
            OrderAny::from_events(vec![
                OrderEventAny::Initialized(init),
                OrderEventAny::Submitted(sub),
                OrderEventAny::Accepted(acc),
            ])
            .unwrap()
        };
        assert!(nautilus_model::orders::Order::price(&nopx_order).is_none());
        assert!(!nautilus_model::orders::Order::is_closed(&nopx_order));

        ctx2.cache
            .borrow_mut()
            .add_order(order_ro, None, None, false)
            .unwrap();
        ctx2.cache
            .borrow_mut()
            .add_order(nopx_order, None, None, false)
            .unwrap();

        // Release slow snapshot so `complete_deferred_startup_recovery` runs under operator pause
        // AND above max_market_exposure!
        state
            .hide_open_orders_until_release
            .store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                if !ctx2.risk_gate.account_reconcile_blocking() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("startup reconciliation completed");
        tokio::time::sleep(Duration::from_millis(120)).await;

        // Verify BOTH manual reduce_only Active parents:
        // 1. Remained Active (NOT paused under operator pause, NOT halted above max_market_exposure,
        //    NOT halted without open_ref_px);
        // 2. Inserted/leaked ZERO opening ParentAlgoReservation in RiskAdmissionGate.
        for pid in [&p_chase_ro_id, &p_nopx_ro_id] {
            let p = mgr2
                .query_parents(None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == *pid)
                .unwrap();
            assert_eq!(
                p.status, "active",
                "manual reduce_only parent {pid} must remain active (got {p:?})"
            );
            assert!(
                !ctx2.risk_gate.has_parent_algo_reservation(pid),
                "reduce_only parent {pid} must NEVER insert an opening ParentAlgoReservation"
            );
            assert_eq!(
                ctx2.risk_gate.parent_algo_release_count(pid),
                0,
                "reduce_only parent {pid} must have zero reservation lifecycle entries"
            );
        }

        // Prove `p_chase_ro` was genuinely unparked (NOT left parked in awaiting_startup_reconcile
        // under operator pause): cancel its resting child on venue and push a live BBO quote ->
        // because it is unparked and reduce_only, it must actively submit a replacement
        // reduce-only slice EVEN WHILE PAUSED and ABOVE max_market_exposure!
        let oid_before_replace = state.next_oid.load(Ordering::SeqCst);
        state.inject_cancel_by_oid(oid_ro, 1_700_000_020_000);
        let bbo_msg = json!({
            "channel": "bbo",
            "data": {
                "coin": "BTC",
                "time": std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64,
                "bbo": [
                    { "px": "50000.0", "sz": "5.0", "n": 1 },
                    { "px": "50010.0", "sz": "5.0", "n": 1 }
                ]
            }
        });
        let _ = state.ws_push_tx.send(bbo_msg.clone());

        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr2
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == p_chase_ro_id)
                    .unwrap();
                if state.next_oid.load(Ordering::SeqCst) > oid_before_replace
                    && p.active_child_id.as_deref().is_some_and(|c| c != cid_ro_str)
                {
                    break;
                }
                let _ = state.ws_push_tx.send(bbo_msg.clone());
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect(
            "unparked manual reduce_only parent must dispatch replacement slice even while paused and above max_market_exposure",
        );

        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&p_chase_ro_id));
        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&p_nopx_ro_id));
        assert_eq!(ctx2.risk_gate.parent_algo_release_count(&p_chase_ro_id), 0);
        assert_eq!(ctx2.risk_gate.parent_algo_release_count(&p_nopx_ro_id), 0);

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn ready_missing_child_with_pending_intent_late_order_accepted_dispatches_single_cancel() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp
            .path()
            .join("ready_missing_child_late_order_accepted.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let alpha_id = StrategyId::from("VELO-STRAT-late-accept-e2018");

        // --- Run 1: Persist BOTH a strategy `Active` parent AND a `Canceling` parent ---
        let (
            (p_strat_id, cid_strat_str, oid_strat, order_strat),
            (p_cancel_id, cid_cancel_str, oid_cancel, order_cancel),
        ) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst = ctx.resolve_instrument("BTC").unwrap();
            let (_frozen, _rx) = attach_live_strategy_instance(&ctx, alpha_id, inst.id(), 1, true);

            let ExchangeResult::SmartOrder(p_strat) = ctx
                .execute_strategy_trade_with_epoch(
                    alpha_id,
                    1,
                    &StrategyTrade::Chase {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.02".into(),
                        target: "49900".into(),
                        duration_ms: Some(60_000),
                        repeg_threshold_ticks: Some(10),
                        reduce_only: false,
                    },
                    &inst,
                )
                .await
                .unwrap()
                .exchange
                .unwrap()
            else {
                panic!("expected strategy SmartOrder");
            };

            let cmd_cancel = parse_command("chase buy 0.02 to 49890 for BTC").unwrap();
            let p_cancel = mgr.submit_command(&cmd_cancel, Some("BTC")).await.unwrap();

            let (cid_strat_str, oid_strat, order_strat, cid_cancel_str, oid_cancel, order_cancel) =
                timeout(Duration::from_secs(5), async {
                    loop {
                        let all = mgr.query_parents(None).unwrap();
                        let ps = all
                            .iter()
                            .find(|p| p.parent_id == p_strat.parent_id)
                            .unwrap();
                        let pc = all
                            .iter()
                            .find(|p| p.parent_id == p_cancel.parent_id)
                            .unwrap();
                        if let (Some(cs), Some(cc)) =
                            (ps.active_child_id.as_deref(), pc.active_child_id.as_deref())
                        {
                            let cid_s = nautilus_model::identifiers::ClientOrderId::from(cs);
                            let cid_c = nautilus_model::identifiers::ClientOrderId::from(cc);
                            let cache = ctx.cache.borrow();
                            if let (Some(os), Some(oc)) = (cache.order(&cid_s), cache.order(&cid_c))
                                && let (Some(vs), Some(vc)) = (
                                    nautilus_model::orders::Order::venue_order_id(&*os),
                                    nautilus_model::orders::Order::venue_order_id(&*oc),
                                )
                            {
                                return (
                                    cs.to_owned(),
                                    vs.as_str().parse::<u64>().unwrap(),
                                    (*os).clone(),
                                    cc.to_owned(),
                                    vc.as_str().parse::<u64>().unwrap(),
                                    (*oc).clone(),
                                );
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("both children resting in Cache with venue_order_id");

            // Persist `p_cancel` in `Canceling` state across crash while `p_strat` stays `Active`.
            state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
            let _ = tokio::time::timeout(
                Duration::from_millis(120),
                mgr.cancel_parent(&p_cancel.parent_id),
            )
            .await;

            let db = ctx.intent_db().unwrap();
            let cid_s = nautilus_model::identifiers::ClientOrderId::from(cid_strat_str.as_str());
            let cid_c = nautilus_model::identifiers::ClientOrderId::from(cid_cancel_str.as_str());
            // Remove order_intents before Run 2 boots so Run 2 starts with genuine Cache misses.
            db.remove_order_intent(&cid_s).unwrap();
            db.remove_order_intent(&cid_c).unwrap();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (
                (p_strat.parent_id, cid_strat_str, oid_strat, order_strat),
                (p_cancel.parent_id, cid_cancel_str, oid_cancel, order_cancel),
            )
        };

        let oid_count_before_restart = state.next_oid.load(Ordering::SeqCst);
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.cancel_request_count.store(0, Ordering::SeqCst);
        state.cancel_reject_count.store(0, Ordering::SeqCst);

        // --- Run 2: Slow snapshot finishes (`Ready`) while BOTH children are STILL missing from Cache ---
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        let cid_strat = nautilus_model::identifiers::ClientOrderId::from(cid_strat_str.as_str());
        let cid_cancel = nautilus_model::identifiers::ClientOrderId::from(cid_cancel_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid_strat).is_none());
        assert!(ctx2.cache.borrow().order(&cid_cancel).is_none());
        assert!(ctx2.risk_gate.account_reconcile_blocking());

        // Re-insert pending intents for BOTH children before `recover_from_db()`.
        {
            use nautilus_common::cache::database::CacheDatabaseAdapter;
            use nautilus_model::{events::OrderEventAny, orders::OrderAny};
            let db2 = ctx2.intent_db().unwrap();
            for ord in [&order_strat, &order_cancel] {
                let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                    ord.init_event().clone(),
                )])
                .unwrap();
                db2.add_order(&intent_order, None).unwrap();
            }
        }

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        // Release account sync (`Ready`) while `hide_open_orders_until_release` stays `true` so
        // BOTH children remain absent from Cache when `complete_deferred_startup_recovery` runs!
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                if !ctx2.risk_gate.account_reconcile_blocking()
                    && mgr2.awaiting_startup_reconcile_count() == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("account sync Ready and deferred startup recovery completed");

        // Both parents transitioned to `halted` while preserving `active_child_id` and closing
        // reservations (zero cancels sent yet, zero CancelRejected).
        for (pid, expected_cid) in [
            (&p_strat_id, cid_strat_str.as_str()),
            (&p_cancel_id, cid_cancel_str.as_str()),
        ] {
            let p = mgr2
                .query_parents(None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == *pid)
                .unwrap();
            assert_eq!(p.status, "halted", "{p:?}");
            assert_eq!(p.active_child_id.as_deref(), Some(expected_cid), "{p:?}");
            assert!(
                ctx2.risk_gate.has_parent_algo_reservation(pid),
                "reservation must stay held while child is still unconfirmed for {pid}"
            );
            assert_eq!(ctx2.risk_gate.parent_algo_release_count(pid), 0);
        }
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);
        assert_eq!(state.cancel_reject_count.load(Ordering::SeqCst), 0);

        // Seed both orders in `Submitted` state (`is_open() == false`, `is_closed() == false`) so
        // `tick_all_active` will NOT touch them, proving late `OrderAccepted` itself drives cancel!
        {
            use nautilus_model::{
                events::OrderEventAny,
                orders::{Order, OrderAny},
            };
            for ord in [&order_strat, &order_cancel] {
                let submitted_events: Vec<OrderEventAny> = ord
                    .events()
                    .into_iter()
                    .filter(|ev| {
                        matches!(
                            ev,
                            OrderEventAny::Initialized(_) | OrderEventAny::Submitted(_)
                        )
                    })
                    .cloned()
                    .collect();
                let submitted_ord = OrderAny::from_events(submitted_events).unwrap();
                assert!(!submitted_ord.is_open());
                assert!(!submitted_ord.is_closed());
                ctx2.cache
                    .borrow_mut()
                    .add_order(submitted_ord, None, None, false)
                    .unwrap();
            }
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            state.cancel_request_count.load(Ordering::SeqCst),
            0,
            "Submitted orders must not trigger cancel before late OrderAccepted"
        );

        // Hold cancel confirmation briefly so we also prove NO duplicate CancelChild is dispatched
        // while a cancel is already in flight (and ZERO CancelRejected occurs)!
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);

        // Apply the late `OrderAccepted` into Cache and publish `OrderEventAny::Accepted` on the
        // MessageBus so `SmartOrderManager::handle_order_event(OrderEventAny::Accepted)` drives the
        // single cancel immediately without needing `CancelRejected`.
        let accepted_events = {
            use nautilus_model::{events::OrderEventAny, orders::Order};
            let mut evs = Vec::new();
            for ord in [&order_strat, &order_cancel] {
                let acc_ev = ord
                    .events()
                    .into_iter()
                    .find(|ev| matches!(ev, OrderEventAny::Accepted(_)))
                    .cloned()
                    .expect("resting order must carry OrderAccepted event");
                let topic =
                    nautilus_common::msgbus::switchboard::get_event_order_topic(ord.strategy_id());
                ctx2.cache
                    .borrow_mut()
                    .add_order(ord.clone(), None, None, true)
                    .unwrap();
                nautilus_common::msgbus::publish_order_event(topic, &acc_ev);
                evs.push((topic, acc_ev));
            }
            evs
        };

        timeout(Duration::from_secs(5), async {
            loop {
                if state.cancel_request_count.load(Ordering::SeqCst) >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("late OrderAccepted after Ready must automatically dispatch CancelChild");

        // Wait across multiple 25ms driver ticks + publish duplicate OrderAccepted while cancel is
        // in flight -> cancel_request_count MUST remain strictly 2 (1 per parent, ZERO duplicates)!
        for (topic, acc_ev) in &accepted_events {
            nautilus_common::msgbus::publish_order_event(*topic, acc_ev);
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(
            state.cancel_request_count.load(Ordering::SeqCst),
            2,
            "already in-flight cancel must NEVER be duplicate-sent"
        );
        assert_eq!(
            state.cancel_reject_count.load(Ordering::SeqCst),
            0,
            "cancel recovery must work WITHOUT CancelRejected"
        );

        // Now deliver cancel confirmations -> both parents converge to terminal and release strictly once.
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.inject_cancel_by_oid(oid_strat, 1_700_000_031_000);
        state.inject_cancel_by_oid(oid_cancel, 1_700_000_031_001);

        timeout(Duration::from_secs(5), async {
            loop {
                let all = mgr2.query_parents(None).unwrap();
                let ps = all.iter().find(|p| p.parent_id == p_strat_id).unwrap();
                let pc = all.iter().find(|p| p.parent_id == p_cancel_id).unwrap();
                if ps.status == "halted"
                    && ps.active_child_id.is_none()
                    && pc.status == "halted"
                    && pc.active_child_id.is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("both parents must reach terminal halted with no active child");

        assert!(state.open_orders.lock().unwrap().is_empty());
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "old instance must NEVER emit new child orders"
        );
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 2);
        assert_eq!(state.cancel_reject_count.load(Ordering::SeqCst), 0);
        for pid in [&p_strat_id, &p_cancel_id] {
            assert!(!ctx2.risk_gate.has_parent_algo_reservation(pid));
            assert_eq!(
                ctx2.risk_gate.parent_algo_release_count(pid),
                1,
                "reservation must release strictly once for {pid}"
            );
        }

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn ready_missing_child_with_pending_intent_late_cache_population_dispatches_single_cancel() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp
            .path()
            .join("ready_missing_child_late_cache_population.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let alpha_id = StrategyId::from("VELO-STRAT-late-cache-e2018");

        // --- Run 1: Persist BOTH a strategy `Active` parent AND a `Canceling` parent ---
        let (
            (p_strat_id, cid_strat_str, oid_strat, order_strat),
            (p_cancel_id, cid_cancel_str, oid_cancel, order_cancel),
        ) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst = ctx.resolve_instrument("BTC").unwrap();
            let (_frozen, _rx) = attach_live_strategy_instance(&ctx, alpha_id, inst.id(), 1, true);

            let ExchangeResult::SmartOrder(p_strat) = ctx
                .execute_strategy_trade_with_epoch(
                    alpha_id,
                    1,
                    &StrategyTrade::Chase {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.02".into(),
                        target: "49900".into(),
                        duration_ms: Some(60_000),
                        repeg_threshold_ticks: Some(10),
                        reduce_only: false,
                    },
                    &inst,
                )
                .await
                .unwrap()
                .exchange
                .unwrap()
            else {
                panic!("expected strategy SmartOrder");
            };

            let cmd_cancel = parse_command("chase buy 0.02 to 49890 for BTC").unwrap();
            let p_cancel = mgr.submit_command(&cmd_cancel, Some("BTC")).await.unwrap();

            let (cid_strat_str, oid_strat, order_strat, cid_cancel_str, oid_cancel, order_cancel) =
                timeout(Duration::from_secs(5), async {
                    loop {
                        let all = mgr.query_parents(None).unwrap();
                        let ps = all
                            .iter()
                            .find(|p| p.parent_id == p_strat.parent_id)
                            .unwrap();
                        let pc = all
                            .iter()
                            .find(|p| p.parent_id == p_cancel.parent_id)
                            .unwrap();
                        if let (Some(cs), Some(cc)) =
                            (ps.active_child_id.as_deref(), pc.active_child_id.as_deref())
                        {
                            let cid_s = nautilus_model::identifiers::ClientOrderId::from(cs);
                            let cid_c = nautilus_model::identifiers::ClientOrderId::from(cc);
                            let cache = ctx.cache.borrow();
                            if let (Some(os), Some(oc)) = (cache.order(&cid_s), cache.order(&cid_c))
                                && let (Some(vs), Some(vc)) = (
                                    nautilus_model::orders::Order::venue_order_id(&*os),
                                    nautilus_model::orders::Order::venue_order_id(&*oc),
                                )
                            {
                                return (
                                    cs.to_owned(),
                                    vs.as_str().parse::<u64>().unwrap(),
                                    (*os).clone(),
                                    cc.to_owned(),
                                    vc.as_str().parse::<u64>().unwrap(),
                                    (*oc).clone(),
                                );
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("both children resting in Cache with venue_order_id");

            state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
            let _ = tokio::time::timeout(
                Duration::from_millis(120),
                mgr.cancel_parent(&p_cancel.parent_id),
            )
            .await;

            let db = ctx.intent_db().unwrap();
            let cid_s = nautilus_model::identifiers::ClientOrderId::from(cid_strat_str.as_str());
            let cid_c = nautilus_model::identifiers::ClientOrderId::from(cid_cancel_str.as_str());
            db.remove_order_intent(&cid_s).unwrap();
            db.remove_order_intent(&cid_c).unwrap();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (
                (p_strat.parent_id, cid_strat_str, oid_strat, order_strat),
                (p_cancel.parent_id, cid_cancel_str, oid_cancel, order_cancel),
            )
        };

        let oid_count_before_restart = state.next_oid.load(Ordering::SeqCst);
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.cancel_request_count.store(0, Ordering::SeqCst);
        state.cancel_reject_count.store(0, Ordering::SeqCst);

        // --- Run 2: Account sync finishes (`Ready`) while BOTH children are STILL missing from Cache ---
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        let cid_strat = nautilus_model::identifiers::ClientOrderId::from(cid_strat_str.as_str());
        let cid_cancel = nautilus_model::identifiers::ClientOrderId::from(cid_cancel_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid_strat).is_none());
        assert!(ctx2.cache.borrow().order(&cid_cancel).is_none());
        assert!(ctx2.risk_gate.account_reconcile_blocking());

        {
            use nautilus_common::cache::database::CacheDatabaseAdapter;
            use nautilus_model::{events::OrderEventAny, orders::OrderAny};
            let db2 = ctx2.intent_db().unwrap();
            for ord in [&order_strat, &order_cancel] {
                let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                    ord.init_event().clone(),
                )])
                .unwrap();
                db2.add_order(&intent_order, None).unwrap();
            }
        }

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        // Release account sync (`Ready`) while children remain absent from Cache.
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                if !ctx2.risk_gate.account_reconcile_blocking()
                    && mgr2.awaiting_startup_reconcile_count() == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("account sync Ready and deferred startup recovery completed");

        for (pid, expected_cid) in [
            (&p_strat_id, cid_strat_str.as_str()),
            (&p_cancel_id, cid_cancel_str.as_str()),
        ] {
            let p = mgr2
                .query_parents(None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == *pid)
                .unwrap();
            assert_eq!(p.status, "halted", "{p:?}");
            assert_eq!(p.active_child_id.as_deref(), Some(expected_cid), "{p:?}");
            assert!(ctx2.risk_gate.has_parent_algo_reservation(pid));
            assert_eq!(ctx2.risk_gate.parent_algo_release_count(pid), 0);
        }
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 0);
        assert_eq!(state.cancel_reject_count.load(Ordering::SeqCst), 0);

        // Hold cancel confirmation briefly so we verify ZERO duplicate CancelChild across driver ticks!
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);

        // Populate Cache DIRECTLY with resting open orders — NO `OrderAccepted`, NO `CancelRejected`!
        ctx2.cache
            .borrow_mut()
            .add_order(order_strat, None, None, false)
            .unwrap();
        ctx2.cache
            .borrow_mut()
            .add_order(order_cancel, None, None, false)
            .unwrap();

        // Driver sleep/tick (`next_driver_sleep` + `tick_all_active`) MUST automatically dispatch
        // ONE CancelChild per parent without needing `OrderAccepted` or `CancelRejected`!
        timeout(Duration::from_secs(5), async {
            loop {
                if state.cancel_request_count.load(Ordering::SeqCst) >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("driver tick must automatically dispatch CancelChild on late Cache population");

        // Wait across multiple 25ms driver ticks while cancel is in flight -> ZERO duplicates!
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(
            state.cancel_request_count.load(Ordering::SeqCst),
            2,
            "driver tick must NEVER duplicate-send an already in-flight cancel"
        );
        assert_eq!(
            state.cancel_reject_count.load(Ordering::SeqCst),
            0,
            "cancel recovery must work WITHOUT CancelRejected"
        );

        // Deliver venue cancel confirmations -> both parents settle cleanly with single release!
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.inject_cancel_by_oid(oid_strat, 1_700_000_041_000);
        state.inject_cancel_by_oid(oid_cancel, 1_700_000_041_001);

        timeout(Duration::from_secs(5), async {
            loop {
                let all = mgr2.query_parents(None).unwrap();
                let ps = all.iter().find(|p| p.parent_id == p_strat_id).unwrap();
                let pc = all.iter().find(|p| p.parent_id == p_cancel_id).unwrap();
                if ps.status == "halted"
                    && ps.active_child_id.is_none()
                    && pc.status == "halted"
                    && pc.active_child_id.is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("both parents must converge to terminal halted after cancel confirm");

        assert!(state.open_orders.lock().unwrap().is_empty());
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "old instance must NEVER emit new child orders"
        );
        assert_eq!(state.cancel_request_count.load(Ordering::SeqCst), 2);
        assert_eq!(state.cancel_reject_count.load(Ordering::SeqCst), 0);
        for pid in [&p_strat_id, &p_cancel_id] {
            assert!(!ctx2.risk_gate.has_parent_algo_reservation(pid));
            assert_eq!(
                ctx2.risk_gate.parent_algo_release_count(pid),
                1,
                "reservation must release strictly once for {pid}"
            );
        }

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn deferred_startup_recovery_preserves_state_on_sqlite_pending_intents_read_error_and_recovers() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp
            .path()
            .join("deferred_recovery_sqlite_pending_intents_err.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let alpha_id = StrategyId::from("VELO-STRAT-db-err-e2019");

        // --- Run 1: Persist BOTH a strategy `Active` parent AND a `Canceling` parent ---
        let (
            (p_strat_id, cid_strat_str, oid_strat, order_strat),
            (p_cancel_id, cid_cancel_str, oid_cancel, order_cancel),
        ) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst = ctx.resolve_instrument("BTC").unwrap();
            let (_frozen, _rx) = attach_live_strategy_instance(&ctx, alpha_id, inst.id(), 1, true);

            let ExchangeResult::SmartOrder(p_strat) = ctx
                .execute_strategy_trade_with_epoch(
                    alpha_id,
                    1,
                    &StrategyTrade::Chase {
                        instrument_id: nautilus_model::identifiers::InstrumentId::from(
                            "BTC-USD-PERP.HYPERLIQUID",
                        ),
                        side: OrderSide::Buy,
                        amount: "0.02".into(),
                        target: "49900".into(),
                        duration_ms: Some(60_000),
                        repeg_threshold_ticks: Some(10),
                        reduce_only: false,
                    },
                    &inst,
                )
                .await
                .unwrap()
                .exchange
                .unwrap()
            else {
                panic!("expected strategy SmartOrder");
            };

            let cmd_cancel = parse_command("chase buy 0.02 to 49890 for BTC").unwrap();
            let p_cancel = mgr.submit_command(&cmd_cancel, Some("BTC")).await.unwrap();

            let (cid_strat_str, oid_strat, order_strat, cid_cancel_str, oid_cancel, order_cancel) =
                timeout(Duration::from_secs(5), async {
                    loop {
                        let all = mgr.query_parents(None).unwrap();
                        let ps = all
                            .iter()
                            .find(|p| p.parent_id == p_strat.parent_id)
                            .unwrap();
                        let pc = all
                            .iter()
                            .find(|p| p.parent_id == p_cancel.parent_id)
                            .unwrap();
                        if let (Some(cs), Some(cc)) =
                            (ps.active_child_id.as_deref(), pc.active_child_id.as_deref())
                        {
                            let cid_s = nautilus_model::identifiers::ClientOrderId::from(cs);
                            let cid_c = nautilus_model::identifiers::ClientOrderId::from(cc);
                            let cache = ctx.cache.borrow();
                            if let (Some(os), Some(oc)) = (cache.order(&cid_s), cache.order(&cid_c))
                                && let (Some(vs), Some(vc)) = (
                                    nautilus_model::orders::Order::venue_order_id(&*os),
                                    nautilus_model::orders::Order::venue_order_id(&*oc),
                                )
                            {
                                return (
                                    cs.to_owned(),
                                    vs.as_str().parse::<u64>().unwrap(),
                                    (*os).clone(),
                                    cc.to_owned(),
                                    vc.as_str().parse::<u64>().unwrap(),
                                    (*oc).clone(),
                                );
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("both children resting in Cache with venue_order_id");

            state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
            let _ = tokio::time::timeout(
                Duration::from_millis(120),
                mgr.cancel_parent(&p_cancel.parent_id),
            )
            .await;

            let db = ctx.intent_db().unwrap();
            let cid_s = nautilus_model::identifiers::ClientOrderId::from(cid_strat_str.as_str());
            let cid_c = nautilus_model::identifiers::ClientOrderId::from(cid_cancel_str.as_str());
            db.remove_order_intent(&cid_s).unwrap();
            db.remove_order_intent(&cid_c).unwrap();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (
                (p_strat.parent_id, cid_strat_str, oid_strat, order_strat),
                (p_cancel.parent_id, cid_cancel_str, oid_cancel, order_cancel),
            )
        };

        let oid_count_before_restart = state.next_oid.load(Ordering::SeqCst);
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);

        // --- Run 2: Restart under slow snapshot with initial Cache misses + pending intents ---
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        let cid_strat = nautilus_model::identifiers::ClientOrderId::from(cid_strat_str.as_str());
        let cid_cancel = nautilus_model::identifiers::ClientOrderId::from(cid_cancel_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid_strat).is_none());
        assert!(ctx2.cache.borrow().order(&cid_cancel).is_none());
        assert!(ctx2.risk_gate.account_reconcile_blocking());

        {
            use nautilus_common::cache::database::CacheDatabaseAdapter;
            use nautilus_model::{events::OrderEventAny, orders::OrderAny};
            let db2 = ctx2.intent_db().unwrap();
            for ord in [&order_strat, &order_cancel] {
                let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                    ord.init_event().clone(),
                )])
                .unwrap();
                db2.add_order(&intent_order, None).unwrap();
            }
        }

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 2);

        // Inject a genuine SQLite `order_intents` read failure BEFORE account sync becomes Ready!
        {
            let raw_conn = rusqlite::Connection::open(&db_path).unwrap();
            raw_conn
                .execute_batch("ALTER TABLE order_intents RENAME TO order_intents_hidden;")
                .unwrap();
        }

        // Release slow snapshot (`Ready`) -> `complete_deferred_startup_recovery` runs and hits
        // the SQLite read error!
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                if !ctx2.risk_gate.account_reconcile_blocking()
                    && mgr2.deferred_recovery_error_count() >= 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("deferred startup recovery must observe and record the SQLite read error");

        // 1. Direct call MUST return Err (NOT swallow the error as an empty HashSet!).
        let err = mgr2
            .complete_deferred_startup_recovery(&ctx2)
            .expect_err("SQLite pending_intents read error must be returned, not swallowed");
        assert_eq!(err.code, "algo_recovery_failed");
        assert!(
            mgr2.last_deferred_recovery_error().is_some(),
            "last_deferred_recovery_error must surface the SQLite failure"
        );
        assert!(
            ctx2.recovery_status().last_error.is_some(),
            "RecoveryStatus.last_error must surface the deferred recovery SQLite failure"
        );
        assert!(
            mgr2.has_active_parents(),
            "has_active_parents must stay fail-closed while deferred recovery is failing"
        );

        // 2. Both parked parents MUST stay in `awaiting_startup_reconcile` with child tracking &
        //    restored closing reservations completely untouched (zero fake `Canceled` synthesis!).
        assert_eq!(
            mgr2.awaiting_startup_reconcile_count(),
            2,
            "parked parents must remain in awaiting_startup_reconcile on DB read error"
        );
        let during_err = mgr2.query_parents(None).unwrap();
        let ps_err = during_err
            .iter()
            .find(|p| p.parent_id == p_strat_id)
            .unwrap();
        let pc_err = during_err
            .iter()
            .find(|p| p.parent_id == p_cancel_id)
            .unwrap();
        assert_eq!(ps_err.status, "active", "no fake canceled: {ps_err:?}");
        assert_eq!(
            ps_err.active_child_id.as_deref(),
            Some(cid_strat_str.as_str())
        );
        assert_eq!(pc_err.status, "canceling", "no fake canceled: {pc_err:?}");
        assert_eq!(
            pc_err.active_child_id.as_deref(),
            Some(cid_cancel_str.as_str())
        );
        for pid in [&p_strat_id, &p_cancel_id] {
            assert!(
                ctx2.risk_gate.has_parent_algo_reservation(pid),
                "restored closing reservation must NOT be prematurely released for {pid}"
            );
            assert_eq!(
                ctx2.risk_gate.parent_algo_release_count(pid),
                0,
                "zero premature releases allowed on DB read error for {pid}"
            );
        }

        // 3. Restore DB readability -> automatic driver retry MUST recover cleanly!
        {
            let raw_conn = rusqlite::Connection::open(&db_path).unwrap();
            raw_conn
                .execute_batch("ALTER TABLE order_intents_hidden RENAME TO order_intents;")
                .unwrap();
        }

        timeout(Duration::from_secs(5), async {
            loop {
                if mgr2.awaiting_startup_reconcile_count() == 0
                    && mgr2.last_deferred_recovery_error().is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("automatic driver retry must complete deferred startup recovery after DB restores");

        assert!(
            ctx2.recovery_status().last_error.is_none(),
            "RecoveryStatus.last_error must clear once deferred recovery succeeds"
        );
        for (pid, expected_cid) in [
            (&p_strat_id, cid_strat_str.as_str()),
            (&p_cancel_id, cid_cancel_str.as_str()),
        ] {
            let p = mgr2
                .query_parents(None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == *pid)
                .unwrap();
            assert_eq!(p.status, "halted", "{p:?}");
            assert_eq!(p.active_child_id.as_deref(), Some(expected_cid), "{p:?}");
            assert!(ctx2.risk_gate.has_parent_algo_reservation(pid));
            assert_eq!(ctx2.risk_gate.parent_algo_release_count(pid), 0);
        }

        // 4. Suppress cancel confirm so our injected late fills arrive deterministically before
        //    cancel settlement, then hydrate orders into Cache and deliver late fills!
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
        ctx2.cache
            .borrow_mut()
            .add_order(order_strat, None, None, false)
            .unwrap();
        ctx2.cache
            .borrow_mut()
            .add_order(order_cancel, None, None, false)
            .unwrap();

        state.inject_fill_by_oid(oid_strat, dec("0.02"), 1_700_000_050_000);
        state.inject_fill_by_oid(oid_cancel, dec("0.008"), 1_700_000_050_100);
        timeout(Duration::from_secs(5), async {
            loop {
                let all = mgr2.query_parents(None).unwrap();
                let ps = all.iter().find(|p| p.parent_id == p_strat_id).unwrap();
                let pc = all.iter().find(|p| p.parent_id == p_cancel_id).unwrap();
                if ps.status == "completed"
                    && ps.filled_qty == dec("0.02")
                    && pc.filled_qty == dec("0.008")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("late fills must be accurately accounted on recovered parents");

        // Now deliver terminal cancel on the partially-filled `p_cancel` child.
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.inject_cancel_by_oid(oid_cancel, 1_700_000_051_000);

        timeout(Duration::from_secs(5), async {
            loop {
                let all = mgr2.query_parents(None).unwrap();
                let ps = all.iter().find(|p| p.parent_id == p_strat_id).unwrap();
                let pc = all.iter().find(|p| p.parent_id == p_cancel_id).unwrap();
                if ps.status == "completed"
                    && ps.active_child_id.is_none()
                    && pc.status == "halted"
                    && pc.active_child_id.is_none()
                {
                    assert_eq!(ps.filled_qty, dec("0.02"));
                    assert_eq!(ps.remaining_qty, Decimal::ZERO);
                    assert_eq!(pc.filled_qty, dec("0.008"));
                    assert_eq!(pc.remaining_qty, dec("0.012"));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("both parents must converge cleanly to terminal after late fills + cancel");

        assert!(state.open_orders.lock().unwrap().is_empty());
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "zero new child orders may be dispatched"
        );
        for pid in [&p_strat_id, &p_cancel_id] {
            assert!(!ctx2.risk_gate.has_parent_algo_reservation(pid));
            assert_eq!(
                ctx2.risk_gate.parent_algo_release_count(pid),
                1,
                "reservation must release strictly once for {pid}"
            );
        }

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn deferred_recovery_error_clears_when_awaiting_reconcile_empties_via_late_ws_terminal_event() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp
            .path()
            .join("deferred_recovery_err_clears_on_late_ws_terminal.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        // --- Run 1: Persist a `Canceling` parent with a resting child ---
        let (p_cancel_id, cid_cancel_str, oid_cancel, order_cancel) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);

            let cmd_cancel = parse_command("chase buy 0.02 to 49890 for BTC").unwrap();
            let p_cancel = mgr.submit_command(&cmd_cancel, Some("BTC")).await.unwrap();

            let (cid_str, oid, ord) = timeout(Duration::from_secs(5), async {
                loop {
                    let all = mgr.query_parents(None).unwrap();
                    let pc = all
                        .iter()
                        .find(|p| p.parent_id == p_cancel.parent_id)
                        .unwrap();
                    if let Some(cc) = pc.active_child_id.as_deref() {
                        let cid_c = nautilus_model::identifiers::ClientOrderId::from(cc);
                        let cache = ctx.cache.borrow();
                        if let Some(oc) = cache.order(&cid_c)
                            && let Some(vc) = nautilus_model::orders::Order::venue_order_id(&*oc)
                        {
                            return (
                                cc.to_owned(),
                                vc.as_str().parse::<u64>().unwrap(),
                                (*oc).clone(),
                            );
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("child resting in Cache with venue_order_id");

            state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
            let _ = tokio::time::timeout(
                Duration::from_millis(120),
                mgr.cancel_parent(&p_cancel.parent_id),
            )
            .await;

            let db = ctx.intent_db().unwrap();
            let cid_c = nautilus_model::identifiers::ClientOrderId::from(cid_str.as_str());
            db.remove_order_intent(&cid_c).unwrap();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (p_cancel.parent_id, cid_str, oid, ord)
        };

        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);

        // --- Run 2: Restart under slow snapshot with Cache miss + pending intent ---
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        let cid_cancel = nautilus_model::identifiers::ClientOrderId::from(cid_cancel_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid_cancel).is_none());
        assert!(ctx2.risk_gate.account_reconcile_blocking());

        {
            use nautilus_common::cache::database::CacheDatabaseAdapter;
            use nautilus_model::{events::OrderEventAny, orders::OrderAny};
            let db2 = ctx2.intent_db().unwrap();
            let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                order_cancel.init_event().clone(),
            )])
            .unwrap();
            db2.add_order(&intent_order, None).unwrap();
        }

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);

        // Inject SQLite `order_intents` read error BEFORE slow snapshot completes!
        {
            let raw_conn = rusqlite::Connection::open(&db_path).unwrap();
            raw_conn
                .execute_batch("ALTER TABLE order_intents RENAME TO order_intents_hidden;")
                .unwrap();
        }

        // Release slow snapshot -> `complete_deferred_startup_recovery` records the SQLite error.
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                if !ctx2.risk_gate.account_reconcile_blocking()
                    && mgr2.deferred_recovery_error_count() >= 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("deferred startup recovery must record the SQLite read error");

        assert!(mgr2.last_deferred_recovery_error().is_some());
        assert!(ctx2.recovery_status().last_error.is_some());
        assert!(mgr2.has_active_parents());
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);

        // STILL inside the `order_intents` read-error window (do NOT restore the table yet!):
        // terminate the sole parked parent via late terminal WS `OrderCanceled` event.
        ctx2.cache
            .borrow_mut()
            .add_order(order_cancel, None, None, false)
            .unwrap();
        state.inject_cancel_by_oid(oid_cancel, 1_700_000_060_000);

        timeout(Duration::from_secs(5), async {
            loop {
                let pc = mgr2
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == p_cancel_id)
                    .unwrap();
                if pc.status == "canceled" && pc.active_child_id.is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("late terminal WS cancel must settle the parked parent cleanly");

        // As soon as `awaiting_startup_reconcile` becomes empty (even while `order_intents` is
        // still broken!), the latched deferred recovery error and retry state MUST clear!
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 0);
        assert!(
            mgr2.last_deferred_recovery_error().is_none(),
            "last_deferred_recovery_error must clear when awaiting_startup_reconcile becomes empty"
        );
        assert!(
            ctx2.recovery_status().last_error.is_none(),
            "RecoveryStatus.last_error must clear when awaiting_startup_reconcile becomes empty"
        );
        assert!(
            !mgr2.has_active_parents(),
            "has_active_parents must become false once the last parked parent terminates"
        );
        assert!(
            mgr2.next_driver_sleep_duration().is_none(),
            "driver must park idle once awaiting_startup_reconcile is empty"
        );
        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&p_cancel_id));
        assert_eq!(ctx2.risk_gate.parent_algo_release_count(&p_cancel_id), 1);

        // Restore table before teardown for clean DB hygiene.
        {
            let raw_conn = rusqlite::Connection::open(&db_path).unwrap();
            raw_conn
                .execute_batch("ALTER TABLE order_intents_hidden RENAME TO order_intents;")
                .unwrap();
        }

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn fast_snapshot_cache_miss_without_pending_intent_settles_cleanly_without_busypoll() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp
            .path()
            .join("fast_snapshot_cache_miss_no_pending_intent.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        // --- Run 1: Persist `Canceling`, manual `Active`, and manual `Paused` parents ---
        let (p_cancel_id, cid_cancel_str, p_active_id, cid_active_str, p_paused_id, cid_paused_str) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);

            let cmd_cancel = parse_command("chase buy 0.02 to 49890 for BTC").unwrap();
            let p_cancel = mgr.submit_command(&cmd_cancel, Some("BTC")).await.unwrap();

            let cmd_paused = parse_command("chase buy 0.02 to 49880 for BTC").unwrap();
            let p_paused = mgr.submit_command(&cmd_paused, Some("BTC")).await.unwrap();

            let (cid_c, cid_p) = timeout(Duration::from_secs(5), async {
                loop {
                    let all = mgr.query_parents(None).unwrap();
                    let pc = all
                        .iter()
                        .find(|p| p.parent_id == p_cancel.parent_id)
                        .unwrap();
                    let pp = all
                        .iter()
                        .find(|p| p.parent_id == p_paused.parent_id)
                        .unwrap();
                    if let (Some(cc), Some(cp)) =
                        (pc.active_child_id.as_deref(), pp.active_child_id.as_deref())
                    {
                        let cache = ctx.cache.borrow();
                        if cache
                            .order(&nautilus_model::identifiers::ClientOrderId::from(cc))
                            .is_some()
                            && cache
                                .order(&nautilus_model::identifiers::ClientOrderId::from(cp))
                                .is_some()
                        {
                            return (cc.to_owned(), cp.to_owned());
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("initial two children resting in Cache");

            // Pause existing opening parents (`p_paused` stays `Paused`), then submit `p_active`
            // so all 3 distinct non-terminal states (`Canceling`, `Active`, `Paused`) persist.
            mgr.on_halt();

            let cmd_active = parse_command("chase buy 0.02 to 49870 for BTC").unwrap();
            let p_active = mgr.submit_command(&cmd_active, Some("BTC")).await.unwrap();

            let cid_a = timeout(Duration::from_secs(5), async {
                loop {
                    let pa = mgr
                        .query_parents(None)
                        .unwrap()
                        .into_iter()
                        .find(|p| p.parent_id == p_active.parent_id)
                        .unwrap();
                    if let Some(ca) = pa.active_child_id.as_deref()
                        && ctx
                            .cache
                            .borrow()
                            .order(&nautilus_model::identifiers::ClientOrderId::from(ca))
                            .is_some()
                    {
                        return ca.to_owned();
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("p_active child resting in Cache");

            // Transition `p_cancel` -> `Canceling` with active child still open.
            state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
            let _ = tokio::time::timeout(
                Duration::from_millis(120),
                mgr.cancel_parent(&p_cancel.parent_id),
            )
            .await;

            // Verify exact persisted statuses prior to restart.
            let all = mgr.query_parents(None).unwrap();
            assert_eq!(
                all.iter()
                    .find(|p| p.parent_id == p_cancel.parent_id)
                    .unwrap()
                    .status,
                "canceling"
            );
            assert_eq!(
                all.iter()
                    .find(|p| p.parent_id == p_active.parent_id)
                    .unwrap()
                    .status,
                "active"
            );
            assert_eq!(
                all.iter()
                    .find(|p| p.parent_id == p_paused.parent_id)
                    .unwrap()
                    .status,
                "paused"
            );

            // Clear all pending intents AND venue open orders so on restart `cache_order == None`
            // and `!pending_intent_cids.contains(&active_cid)` for all 3 parents.
            let db = ctx.intent_db().unwrap();
            for cid_str in [&cid_c, &cid_a, &cid_p] {
                let cid = nautilus_model::identifiers::ClientOrderId::from(cid_str.as_str());
                db.remove_order_intent(&cid).unwrap();
            }
            state.open_orders.lock().unwrap().clear();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (
                p_cancel.parent_id,
                cid_c,
                p_active.parent_id,
                cid_a,
                p_paused.parent_id,
                cid_p,
            )
        };

        let oid_count_before_restart = state.next_oid.load(Ordering::SeqCst);
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(false, Ordering::SeqCst);

        // --- Run 2: Fast-snapshot restart (`!transient_startup_reconcile`) ---
        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        timeout(Duration::from_secs(10), async {
            loop {
                if !ctx2.risk_gate.account_reconcile_blocking() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("fast snapshot reconciliation must complete before recover_from_db");

        for cid_str in [&cid_cancel_str, &cid_active_str, &cid_paused_str] {
            let cid = nautilus_model::identifiers::ClientOrderId::from(cid_str.as_str());
            assert!(ctx2.cache.borrow().order(&cid).is_none());
        }
        assert!(
            ctx2.intent_db()
                .unwrap()
                .list_order_intents()
                .unwrap()
                .is_empty()
        );

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        // 1. Persisted `Canceling` parent -> terminal `canceled` with `active_child_id == None`.
        // 2. Persisted manual `Active` & `Paused` parents -> terminal `halted` with `active_child_id == None`.
        let all = mgr2.query_parents(None).unwrap();
        let pc = all.iter().find(|p| p.parent_id == p_cancel_id).unwrap();
        let pa = all.iter().find(|p| p.parent_id == p_active_id).unwrap();
        let pp = all.iter().find(|p| p.parent_id == p_paused_id).unwrap();
        assert_eq!(pc.status, "canceled", "{pc:?}");
        assert!(pc.active_child_id.is_none(), "{pc:?}");
        assert_eq!(pa.status, "halted", "{pa:?}");
        assert!(pa.active_child_id.is_none(), "{pa:?}");
        assert_eq!(pp.status, "halted", "{pp:?}");
        assert!(pp.active_child_id.is_none(), "{pp:?}");

        // Verify SQLite rows are clean (no stale `active_child_id`).
        let persisted_rows = ctx2
            .intent_db()
            .unwrap()
            .load_smart_order_parents(20)
            .unwrap();
        for (pid, expected_status) in [
            (&p_cancel_id, SmartOrderStatus::Canceled),
            (&p_active_id, SmartOrderStatus::Halted),
            (&p_paused_id, SmartOrderStatus::Halted),
        ] {
            let row = persisted_rows
                .iter()
                .find(|r| r.parent_id == *pid)
                .expect("persisted row present");
            let parsed: SmartOrderParent = velod::persisted_to_parent(row).unwrap();
            assert_eq!(parsed.status, expected_status, "{parsed:?}");
            assert!(parsed.active_child_id.is_none(), "{parsed:?}");
        }

        // Zero leftover `ChildTrack` and driver MUST NOT 25ms busy-poll!
        assert_eq!(
            mgr2.tracked_children_count(),
            0,
            "zero ChildTrack entries should remain after fast-snapshot cache miss without pending intent"
        );
        assert!(
            mgr2.next_driver_sleep_duration().is_none(),
            "next_driver_sleep must be None (no 25ms busy-poll), got {:?}",
            mgr2.next_driver_sleep_duration()
        );
        assert!(!mgr2.has_active_parents());
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "zero new child orders may be emitted"
        );

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn slow_snapshot_manual_active_missing_child_with_pending_intent_restores_closing_exposure() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp
            .path()
            .join("slow_snapshot_manual_active_pending_intent_exposure.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        // --- Run 1: Persist manual `Active` non-reduce_only parent (`0.02 @ 49900 = 998`) ---
        let (p_id, cid_str, order_resting, inst_id) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst_id = ctx.resolve_instrument("BTC").unwrap().id();

            let cmd = parse_command("chase buy 0.02 to 49900 for BTC").unwrap();
            let p = mgr.submit_command(&cmd, Some("BTC")).await.unwrap();

            let (cid_str, ord) = timeout(Duration::from_secs(5), async {
                loop {
                    let cur = mgr
                        .query_parents(None)
                        .unwrap()
                        .into_iter()
                        .find(|x| x.parent_id == p.parent_id)
                        .unwrap();
                    if let Some(c) = cur.active_child_id.as_deref() {
                        let cid = nautilus_model::identifiers::ClientOrderId::from(c);
                        let cache = ctx.cache.borrow();
                        if let Some(o) = cache.order(&cid)
                            && nautilus_model::orders::Order::venue_order_id(&*o).is_some()
                        {
                            return (c.to_owned(), (*o).clone());
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("manual Active child resting in Cache");

            let db = ctx.intent_db().unwrap();
            db.remove_order_intent(&nautilus_model::identifiers::ClientOrderId::from(
                cid_str.as_str(),
            ))
            .unwrap();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (p.parent_id, cid_str, ord, inst_id)
        };

        // --- Run 2: Slow snapshot -> `Ready` while child stays absent from Cache + present in order_intents ---
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        // max_market_exposure = 1500: with 998 reserved for the unconfirmed child, a new $600 order
        // MUST be rejected before `OrderAccepted`/Cache hydration!
        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("1500")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        let cid = nautilus_model::identifiers::ClientOrderId::from(cid_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid).is_none());
        assert!(ctx2.risk_gate.account_reconcile_blocking());

        {
            use nautilus_common::cache::database::CacheDatabaseAdapter;
            use nautilus_model::{events::OrderEventAny, orders::OrderAny};
            let db2 = ctx2.intent_db().unwrap();
            let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                order_resting.init_event().clone(),
            )])
            .unwrap();
            db2.add_order(&intent_order, None).unwrap();
        }

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);

        // Release slow snapshot (`Ready`) while `hide_open_orders_until_release` stays `true` so
        // the child remains absent from Cache when `complete_deferred_startup_recovery` runs.
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                if !ctx2.risk_gate.account_reconcile_blocking()
                    && mgr2.awaiting_startup_reconcile_count() == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("deferred startup recovery must complete on Ready");

        // BEFORE OrderAccepted / Cache hydration: closing exposure MUST be reserved!
        let cur = mgr2
            .query_parents(None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == p_id)
            .unwrap();
        assert_eq!(cur.status, "halted", "{cur:?}");
        assert_eq!(cur.active_child_id.as_deref(), Some(cid_str.as_str()));
        assert!(
            ctx2.risk_gate.has_parent_algo_reservation(&p_id),
            "closing parent reservation must be restored for manual Active missing child with pending intent"
        );
        let reserved = ctx2
            .risk_gate
            .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id);
        assert_eq!(
            reserved,
            dec("998"),
            "exact closing notional (0.02 * 49900 = 998) must be reserved before Cache hydration"
        );
        assert_eq!(ctx2.risk_gate.parent_algo_release_count(&p_id), 0);

        // Verify `max_market_exposure` (1500) rejects a new $600 opening smart order (`998 + 600 > 1500`)!
        let cmd_excess = parse_command("chase buy 0.012 to 50000 for BTC").unwrap();
        let excess_err = mgr2
            .submit_command(&cmd_excess, Some("BTC"))
            .await
            .expect_err(
                "new $600 opening order must be rejected while $998 closing child is unconfirmed",
            );
        assert!(
            excess_err.message.to_lowercase().contains("exposure")
                || excess_err.code.contains("risk"),
            "expected risk/exposure rejection, got {excess_err:?}"
        );

        // Hydrate Cache -> driver auto-cancels -> confirm cancel -> strictly single release!
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        ctx2.cache
            .borrow_mut()
            .add_order(order_resting, None, None, false)
            .unwrap();

        timeout(Duration::from_secs(5), async {
            loop {
                if state.cancel_request_count.load(Ordering::SeqCst) >= 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("driver must dispatch CancelChild once child populates Cache");

        timeout(Duration::from_secs(5), async {
            loop {
                let p = mgr2
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|x| x.parent_id == p_id)
                    .unwrap();
                if p.status == "halted" && p.active_child_id.is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("halted parent must settle cleanly after cancel confirmation");

        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&p_id));
        assert_eq!(
            ctx2.risk_gate
                .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
            Decimal::ZERO
        );
        assert_eq!(
            ctx2.risk_gate.parent_algo_release_count(&p_id),
            1,
            "closing reservation must release strictly once on terminal settlement"
        );

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

#[test]
fn fast_snapshot_missing_child_with_pending_intent_restores_closing_exposure() {
    run_isolated_local_test(|| async {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp
            .path()
            .join("fast_snapshot_missing_child_pending_intent_exposure.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        // --- Run 1: Persist manual `Active` (`0.02 @ 49900 = 998`) and `Canceling` (`0.01 @ 49800 = 498`) ---
        let (
            inst_id,
            (p_manual_id, cid_manual_str, order_manual),
            (p_cancel_id, cid_cancel_str, order_cancel),
        ) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst_id = ctx.resolve_instrument("BTC").unwrap().id();

            let cmd_manual = parse_command("chase buy 0.02 to 49900 for BTC").unwrap();
            let p_manual = mgr.submit_command(&cmd_manual, Some("BTC")).await.unwrap();

            let cmd_cancel = parse_command("chase buy 0.01 to 49800 for BTC").unwrap();
            let p_cancel = mgr.submit_command(&cmd_cancel, Some("BTC")).await.unwrap();

            let (cm_str, om_ord, cc_str, oc_ord) = timeout(Duration::from_secs(5), async {
                loop {
                    let all = mgr.query_parents(None).unwrap();
                    let pm = all
                        .iter()
                        .find(|p| p.parent_id == p_manual.parent_id)
                        .unwrap();
                    let pc = all
                        .iter()
                        .find(|p| p.parent_id == p_cancel.parent_id)
                        .unwrap();
                    if let (Some(cm), Some(cc)) =
                        (pm.active_child_id.as_deref(), pc.active_child_id.as_deref())
                    {
                        let cache = ctx.cache.borrow();
                        let cid_m = nautilus_model::identifiers::ClientOrderId::from(cm);
                        let cid_c = nautilus_model::identifiers::ClientOrderId::from(cc);
                        if let (Some(om), Some(oc)) = (cache.order(&cid_m), cache.order(&cid_c))
                            && nautilus_model::orders::Order::venue_order_id(&*om).is_some()
                            && nautilus_model::orders::Order::venue_order_id(&*oc).is_some()
                        {
                            return (cm.to_owned(), (*om).clone(), cc.to_owned(), (*oc).clone());
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("both children resting in Cache");

            state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
            let _ = tokio::time::timeout(
                Duration::from_millis(120),
                mgr.cancel_parent(&p_cancel.parent_id),
            )
            .await;

            let db = ctx.intent_db().unwrap();
            db.remove_order_intent(&nautilus_model::identifiers::ClientOrderId::from(
                cm_str.as_str(),
            ))
            .unwrap();
            db.remove_order_intent(&nautilus_model::identifiers::ClientOrderId::from(
                cc_str.as_str(),
            ))
            .unwrap();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (
                inst_id,
                (p_manual.parent_id, cm_str, om_ord),
                (p_cancel.parent_id, cc_str, oc_ord),
            )
        };

        // --- Run 2: Fast-snapshot (`!transient_startup_reconcile`) with Cache misses + pending intents ---
        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        // max_market_exposure = 1800: with 998 + 498 = 1496 reserved, a $400 order MUST be rejected!
        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("1800")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

        timeout(Duration::from_secs(10), async {
            loop {
                if !ctx2.risk_gate.account_reconcile_blocking() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("fast snapshot must finish before recover_from_db");

        let cid_manual = nautilus_model::identifiers::ClientOrderId::from(cid_manual_str.as_str());
        let cid_cancel = nautilus_model::identifiers::ClientOrderId::from(cid_cancel_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid_manual).is_none());
        assert!(ctx2.cache.borrow().order(&cid_cancel).is_none());

        {
            use nautilus_common::cache::database::CacheDatabaseAdapter;
            use nautilus_model::{events::OrderEventAny, orders::OrderAny};
            let db2 = ctx2.intent_db().unwrap();
            for ord in [&order_manual, &order_cancel] {
                let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                    ord.init_event().clone(),
                )])
                .unwrap();
                db2.add_order(&intent_order, None).unwrap();
            }
        }

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();

        // Immediately after fast-snapshot `recover_from_db` (before Cache hydration):
        for (pid, expected_cid) in [
            (&p_manual_id, cid_manual_str.as_str()),
            (&p_cancel_id, cid_cancel_str.as_str()),
        ] {
            let cur = mgr2
                .query_parents(None)
                .unwrap()
                .into_iter()
                .find(|p| p.parent_id == *pid)
                .unwrap();
            assert_eq!(cur.status, "halted", "{cur:?}");
            assert_eq!(
                cur.active_child_id.as_deref(),
                Some(expected_cid),
                "{cur:?}"
            );
            assert!(
                ctx2.risk_gate.has_parent_algo_reservation(pid),
                "closing reservation must be restored on fast-snapshot missing child with pending intent for {pid}"
            );
            assert_eq!(ctx2.risk_gate.parent_algo_release_count(pid), 0);
        }
        assert_eq!(
            ctx2.risk_gate
                .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
            dec("1496"),
            "total closing notional (998 + 498 = 1496) must be reserved"
        );

        let cmd_excess = parse_command("chase buy 0.008 to 50000 for BTC").unwrap();
        let excess_err = mgr2
            .submit_command(&cmd_excess, Some("BTC"))
            .await
            .expect_err(
                "new $400 opening order must be rejected while $1496 closing exposure is reserved",
            );
        assert!(
            excess_err.message.to_lowercase().contains("exposure")
                || excess_err.code.contains("risk"),
            "expected risk/exposure rejection, got {excess_err:?}"
        );

        // Populate Cache -> driver auto-cancels both -> confirm cancels -> strictly single release!
        ctx2.cache
            .borrow_mut()
            .add_order(order_manual, None, None, false)
            .unwrap();
        ctx2.cache
            .borrow_mut()
            .add_order(order_cancel, None, None, false)
            .unwrap();

        timeout(Duration::from_secs(5), async {
            loop {
                if state.cancel_request_count.load(Ordering::SeqCst) >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("driver must dispatch CancelChild for both recovered parents");

        timeout(Duration::from_secs(5), async {
            loop {
                let all = mgr2.query_parents(None).unwrap();
                let pm = all.iter().find(|p| p.parent_id == p_manual_id).unwrap();
                let pc = all.iter().find(|p| p.parent_id == p_cancel_id).unwrap();
                if pm.status == "halted"
                    && pm.active_child_id.is_none()
                    && pc.status == "halted"
                    && pc.active_child_id.is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("both parents must settle cleanly after cancel confirmations");

        for pid in [&p_manual_id, &p_cancel_id] {
            assert!(!ctx2.risk_gate.has_parent_algo_reservation(pid));
            assert_eq!(
                ctx2.risk_gate.parent_algo_release_count(pid),
                1,
                "closing reservation must release strictly once for {pid}"
            );
        }
        assert_eq!(
            ctx2.risk_gate
                .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
            Decimal::ZERO
        );

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

/// Regression for PR #32 Round-3 `item:102 e2049`:
/// Unpriced market child orders (`Swarm` / `LocalTwap` without `price_bound`) recovered without
/// quotes on BOTH fast-snapshot and slow-snapshot startup paths (including legacy `state_json`
/// records) must:
/// 1. Fail closed for exposure-increasing (non-`reduce_only`) new orders while no quote is in
///    `Cache`, while STILL allowing `reduce_only` orders and cancellations.
/// 2. Once a quote arrives BEFORE the child order arrives in `Cache`, dynamically value the
///    recovered child at `qty * quote_px` (NEVER stuck on a `qty * 1.0` placeholder!) so a `$600`
///    opening order under a `$1500` exposure limit is rejected while a `$400` opening order is
///    allowed.
/// 3. Never double-count exposure when the child order subsequently arrives in `Cache`.
/// 4. Account accurately for late fills and release exposure strictly once on terminal state
///    (verified by opening a new order within the cap afterward).
#[test]
fn unpriced_market_child_recovered_without_quote_blocks_and_upgrades_on_quote_fast_and_slow() {
    for slow_snapshot in [false, true] {
        run_isolated_local_test(move || async move {
            use nautilus_model::{
                data::QuoteTick,
                events::OrderEventAny,
                identifiers::ClientOrderId,
                orders::OrderAny,
                types::{Price, Quantity},
            };
            use velo_engine_core::risk_gate::ProposedRiskOrder;

            let tmp = TempDir::new().unwrap();
            let db_path = tmp.path().join(format!(
                "e2049_unpriced_market_child_{}.db",
                if slow_snapshot { "slow" } else { "fast" }
            ));
            let state = MockVenueState::new("49999.0", "50001.0");
            let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
            let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

            // --- Run 1: Persist a real unpriced Swarm Market child (`price_bound = None`,
            //     `active_child_price = None`, `qty = 0.02`) and capture its Market OrderAny ---
            let (p_id, cid_str, market_order, oid, inst_id, price_prec, size_prec) = {
                let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
                let (ctx, mut hosted) = host.spawn_hosted(None);
                hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
                let mgr = Rc::new(SmartOrderManager::new());
                mgr.attach_context(&ctx);
                let inst = ctx.resolve_instrument("BTC").unwrap();
                let inst_id = inst.id();
                let price_prec = inst.price_precision();
                let size_prec = inst.size_precision();

                let cmd = parse_command("swarm buy 0.02 into 1 over 1 for BTC").unwrap();
                let p = mgr.submit_command(&cmd, Some("BTC")).await.unwrap();

                let (cid_str, ord, oid) = timeout(Duration::from_secs(5), async {
                    loop {
                        let cur = mgr
                            .query_parents(None)
                            .unwrap()
                            .into_iter()
                            .find(|x| x.parent_id == p.parent_id)
                            .unwrap();
                        if let Some(c) = cur.active_child_id.as_deref() {
                            let cid = ClientOrderId::from(c);
                            let cache = ctx.cache.borrow();
                            if let Some(o) = cache.order(&cid)
                                && let Some(vid) =
                                    nautilus_model::orders::Order::venue_order_id(&*o)
                            {
                                return (
                                    c.to_owned(),
                                    (*o).clone(),
                                    vid.as_str().parse::<u64>().unwrap(),
                                );
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("unpriced Swarm Market child resting in Cache");

                assert!(
                    nautilus_model::orders::Order::price(&ord).is_none(),
                    "Swarm without price_bound must produce an unpriced Market child order"
                );

                // Verify legacy `state_json` compatibility: strip optional fields and re-persist
                // as a minimal legacy JSON record with `active_child_price: null, price_bound: null`.
                let db = ctx.intent_db().unwrap();
                let persisted_rows = db.load_active_smart_order_parents().unwrap();
                let mut row = persisted_rows
                    .into_iter()
                    .find(|r| r.parent_id == p.parent_id)
                    .expect("persisted parent row");
                let mut legacy_val: Value = serde_json::from_str(&row.state_json).unwrap();
                assert!(legacy_val["price_bound"].is_null());
                assert!(legacy_val["active_child_price"].is_null());
                legacy_val
                    .as_object_mut()
                    .unwrap()
                    .remove("owner_strategy_id");
                legacy_val
                    .as_object_mut()
                    .unwrap()
                    .remove("cancel_target_status");
                row.state_json = serde_json::to_string(&legacy_val).unwrap();
                db.upsert_smart_order_parent(&row).unwrap();
                db.remove_order_intent(&ClientOrderId::from(cid_str.as_str()))
                    .unwrap();

                mgr.shutdown().await;
                hosted.stop_and_dispose().await.unwrap();
                (
                    p.parent_id,
                    cid_str,
                    ord,
                    oid,
                    inst_id,
                    price_prec,
                    size_prec,
                )
            };

            // --- Run 2: Cold-start with NO quote in Cache and child absent from Cache + pending intent ---
            state.twap_seen.store(false, Ordering::SeqCst);
            state
                .hold_post_twap_ch
                .store(slow_snapshot, Ordering::SeqCst);
            state
                .hide_open_orders_until_release
                .store(true, Ordering::SeqCst);
            state.suppress_cancel_confirm.store(true, Ordering::SeqCst);

            let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("1500")));
            let (ctx2, mut hosted2) = host2.spawn_hosted(None);
            hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

            if !slow_snapshot {
                timeout(Duration::from_secs(10), async {
                    loop {
                        if !ctx2.risk_gate.account_reconcile_blocking() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("fast snapshot must finish before recover_from_db");
            } else {
                assert!(ctx2.risk_gate.account_reconcile_blocking());
            }

            let cid = ClientOrderId::from(cid_str.as_str());
            assert!(
                ctx2.cache.borrow().quote(&inst_id).is_none(),
                "precondition: NO quote in Cache on cold start (slow={slow_snapshot})"
            );
            assert!(
                ctx2.cache.borrow().order(&cid).is_none(),
                "precondition: child absent from Cache on cold start (slow={slow_snapshot})"
            );

            // Seed pending intent in `order_intents`.
            {
                use nautilus_common::cache::database::CacheDatabaseAdapter;
                let db2 = ctx2.intent_db().unwrap();
                let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                    market_order.init_event().clone(),
                )])
                .unwrap();
                db2.add_order(&intent_order, None).unwrap();
            }

            let mgr2 = Rc::new(SmartOrderManager::new());
            mgr2.attach_context(&ctx2);
            mgr2.recover_from_db().await.unwrap();

            if slow_snapshot {
                // Release slow snapshot (`Ready`) while STILL having NO quote and NO child in Cache!
                state.hold_post_twap_ch.store(false, Ordering::SeqCst);
                state.release_ch.notify_waiters();
                timeout(Duration::from_secs(10), async {
                    loop {
                        if !ctx2.risk_gate.account_reconcile_blocking()
                            && mgr2.awaiting_startup_reconcile_count() == 0
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("slow snapshot deferred recovery must complete on Ready");
            }

            assert!(
                ctx2.cache.borrow().quote(&inst_id).is_none(),
                "quote must still be absent before quote arrival phase (slow={slow_snapshot})"
            );
            assert!(
                ctx2.cache.borrow().order(&cid).is_none(),
                "child must still be absent before quote arrival phase (slow={slow_snapshot})"
            );
            assert!(
                ctx2.risk_gate.has_parent_algo_reservation(&p_id),
                "unpriced pending child must be tracked in risk_gate (slow={slow_snapshot})"
            );

            // Phase 1 (NO quote in Cache): fail-closed for exposure-increasing orders,
            // while `reduce_only` and cancel remain ALLOWED!
            {
                let cache = ctx2.cache.borrow();
                let open_err = ctx2
                    .risk_gate
                    .admit(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: ClientOrderId::from("TEST-OPEN-NO-QUOTE"),
                            instrument_id: inst_id,
                            reduce_only: false,
                            notional: Some(dec("100")),
                        }],
                    )
                    .expect_err(
                        "opening order must fail-closed when recovered market child has no quote",
                    );
                assert_eq!(
                    open_err.code, "risk_market_limit",
                    "expected risk_market_limit during unvalued recovery window, got {open_err:?}"
                );

                ctx2.risk_gate
                    .admit(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: ClientOrderId::from("TEST-REDUCE-NO-QUOTE"),
                            instrument_id: inst_id,
                            reduce_only: true,
                            notional: Some(dec("600")),
                        }],
                    )
                    .expect(
                        "reduce_only order MUST remain allowed during unvalued recovery window",
                    );
            }
            // Cancel on the parent must NOT be blocked either: assert the real cancel outcome,
            // status, and venue cancel request count rather than discarding the result.
            let cancel_before_no_quote = state.cancel_request_count.load(Ordering::SeqCst);
            let cancel_summary =
                tokio::time::timeout(Duration::from_secs(2), mgr2.cancel_parent(&p_id))
                    .await
                    .expect("cancel_parent must not time out during unvalued recovery window")
                    .expect(
                        "cancel_parent must not be risk-blocked during unvalued recovery window",
                    );
            assert_eq!(cancel_summary.status, "halted", "{cancel_summary:?}");
            assert_eq!(
                cancel_summary.active_child_id.as_deref(),
                Some(cid_str.as_str()),
                "{cancel_summary:?}"
            );
            assert!(
                cancel_summary
                    .last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("order missing from Cache")),
                "expected cancel dispatch to reach Cache lookup without risk block, got {cancel_summary:?}"
            );
            assert_eq!(
                state.cancel_request_count.load(Ordering::SeqCst),
                cancel_before_no_quote,
                "absent child cannot dispatch a venue cancel before entering Cache"
            );

            // Phase 2: Quote arrives (`50000`) BEFORE the child order arrives in `Cache`!
            // True exposure is `0.02 * 50000 = 1000`. Under `1500` cap:
            //   - `$600` opening order (`1000 + 600 = 1600 > 1500`) MUST be REJECTED at risk gate!
            //   - `$400` opening order (`1000 + 400 = 1400 <= 1500`) MUST be ALLOWED (block lifted)!
            let quote_tick = QuoteTick::new(
                inst_id,
                Price::new(50_000.0, price_prec),
                Price::new(50_000.0, price_prec),
                Quantity::new(5.0, size_prec),
                Quantity::new(5.0, size_prec),
                nautilus_core::UnixNanos::from(1_700_000_000_000_000_000u64),
                nautilus_core::UnixNanos::from(1_700_000_000_000_000_000u64),
            );
            ctx2.cache.borrow_mut().add_quote(quote_tick).unwrap();

            assert!(
                ctx2.cache.borrow().order(&cid).is_none(),
                "child still absent from Cache when quote arrives"
            );
            let reserved_after_quote = ctx2
                .risk_gate
                .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id);
            assert_eq!(
                reserved_after_quote,
                dec("1000"),
                "quote arrival must value unpriced child at 0.02 * 50000 = 1000 (NOT 0.02 placeholder!) (slow={slow_snapshot})"
            );

            let cmd_600 = parse_command("chase buy 0.012 to 50000 for BTC").unwrap();
            let err_600 = mgr2
                .submit_command(&cmd_600, Some("BTC"))
                .await
                .expect_err("600 opening order MUST be rejected once 50000 quote values 0.02 child at 1000 under 1500 cap");
            assert_eq!(
                err_600.code, "risk_market_limit",
                "expected risk_market_limit for 1000 + 600 > 1500, got {err_600:?}"
            );

            // Verify a 400 opening check passes (unvalued block lifted cleanly once quote arrived)
            {
                let cache = ctx2.cache.borrow();
                let probe_cid = ClientOrderId::from("TEST-OPEN-400-WITH-QUOTE");
                ctx2.risk_gate
                    .admit(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: probe_cid,
                            instrument_id: inst_id,
                            reduce_only: false,
                            notional: Some(dec("400")),
                        }],
                    )
                    .expect("400 opening order must succeed once quote establishes 1000 exposure under 1500 cap");
                ctx2.risk_gate.release(&probe_cid);
            }

            // Phase 3: Child order arrives in `Cache` later -> MUST NOT double-count exposure!
            assert!(
                !nautilus_model::orders::Order::is_closed(&market_order),
                "captured Market child order must be open"
            );
            ctx2.cache
                .borrow_mut()
                .add_order(market_order, None, None, false)
                .unwrap();

            assert_eq!(
                ctx2.risk_gate
                    .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
                Decimal::ZERO,
                "child arriving in Cache must NOT be double-counted alongside parent reservation"
            );
            {
                let cache = ctx2.cache.borrow();
                let probe_ok = ClientOrderId::from("TEST-OPEN-400-AFTER-CACHE");
                ctx2.risk_gate
                    .admit(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: probe_ok,
                            instrument_id: inst_id,
                            reduce_only: false,
                            notional: Some(dec("400")),
                        }],
                    )
                    .expect("400 opening order must succeed without double-counting after child arrives in Cache");
                ctx2.risk_gate.release(&probe_ok);

                let err_over = ctx2
                    .risk_gate
                    .admit(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: ClientOrderId::from("TEST-OPEN-600-AFTER-CACHE"),
                            instrument_id: inst_id,
                            reduce_only: false,
                            notional: Some(dec("600")),
                        }],
                    )
                    .expect_err(
                        "600 opening order must still be rejected after child arrives in Cache",
                    );
                assert_eq!(err_over.code, "risk_market_limit");
            }

            // Once the child enters Cache, verify the driver dispatches a real venue cancel request.
            timeout(Duration::from_secs(5), async {
                loop {
                    if state.cancel_request_count.load(Ordering::SeqCst) > cancel_before_no_quote {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("driver must dispatch venue cancel once unpriced child enters Cache");

            // Phase 4: Late fill (0.01 @ 50000 = 500) + terminal cancel -> accurate fill accounting
            // and strictly single release (release_count == 1), then new $900 opening order fits
            // (`500 pos + 900 new = 1400 <= 1500`)!
            state.inject_fill_by_oid(oid, dec("0.01"), 1_700_000_000_050);
            timeout(Duration::from_secs(5), async {
                loop {
                    let cur = mgr2
                        .query_parents(None)
                        .unwrap()
                        .into_iter()
                        .find(|p| p.parent_id == p_id)
                        .unwrap();
                    if cur.filled_qty == dec("0.01") {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("late partial fill must be accounted accurately on recovered parent");

            state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
            state.inject_cancel_by_oid(oid, 1_700_000_000_099);

            timeout(Duration::from_secs(5), async {
                loop {
                    let cur = mgr2
                        .query_parents(None)
                        .unwrap()
                        .into_iter()
                        .find(|p| p.parent_id == p_id)
                        .unwrap();
                    if cur.active_child_id.is_none()
                        && !ctx2.risk_gate.has_parent_algo_reservation(&p_id)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("recovered unpriced parent must settle cleanly on terminal cancel");

            assert_eq!(
                ctx2.risk_gate.parent_algo_release_count(&p_id),
                1,
                "exposure must release strictly once on terminal state (slow={slow_snapshot})"
            );
            assert_eq!(
                ctx2.risk_gate
                    .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
                Decimal::ZERO
            );

            // Verify opening a new order within remaining cap (`500 position + 900 new = 1400 <= 1500`)
            // succeeds cleanly after terminal release!
            let cmd_after = parse_command("chase buy 0.018 to 50000 for BTC").unwrap();
            let after_summary = mgr2.submit_command(&cmd_after, Some("BTC")).await.expect(
                "new 900 opening order must succeed within 1500 cap after terminal release",
            );
            let _ = mgr2.cancel_parent(&after_summary.parent_id).await;

            mgr2.shutdown().await;
            hosted2.stop_and_dispose().await.unwrap();
            http_h.abort();
            ws_h.abort();
        });
    }
}

/// Regression for PR #32 Round-3 `item:102 e2050`:
/// Manual `Active` non-`reduce_only` parent (`998` exposure) awaiting deferred startup recovery
/// MUST preserve its exposure reservation across the `Ready` -> SQLite `order_intents` read-fault
/// retry window so a new `$600` opening order under a `$1500` exposure cap is rejected
/// **specifically at the risk gate layer** (`risk_market_limit`) — NOT via a later SQLite error —
/// while `reduce_only` and cancel orders remain allowed, and once the SQLite fault clears:
/// - No double-counting (neither from temporary reservation nor from subsequent Cache population)
/// - No spurious child re-dispatch when halted/canceling
/// - Late fills accounted accurately
/// - Terminal state releases exposure strictly once (`release_count == 1`), and subsequent
///   opening within cap succeeds.
#[test]
fn slow_snapshot_manual_active_preserves_risk_reservation_during_sqlite_read_fault_window() {
    run_isolated_local_test(|| async {
        use nautilus_model::identifiers::ClientOrderId;
        use velo_engine_core::risk_gate::ProposedRiskOrder;

        let tmp = TempDir::new().unwrap();
        let db_path = tmp
            .path()
            .join("e2050_manual_active_sqlite_read_fault_exposure.db");
        let state = MockVenueState::new("50000.0", "50010.0");
        let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

        // --- Run 1: Persist manual `Active` non-reduce_only parent (`0.02 @ 49900 = 998`) plus a
        // separate `reduce_only` parent so we can exercise a real venue cancel in the fault window
        // without disturbing `p_id` or adding opening exposure. ---
        let (p_id, cid_str, order_resting, oid, ro_id, order_ro_resting, inst_id) = {
            let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
            let (ctx, mut hosted) = host.spawn_hosted(None);
            hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
            let mgr = Rc::new(SmartOrderManager::new());
            mgr.attach_context(&ctx);
            let inst_id = ctx.resolve_instrument("BTC").unwrap().id();

            let cmd = parse_command("chase buy 0.02 to 49900 for BTC").unwrap();
            let p = mgr.submit_command(&cmd, Some("BTC")).await.unwrap();

            let (cid_str, ord, oid) = timeout(Duration::from_secs(5), async {
                loop {
                    let cur = mgr
                        .query_parents(None)
                        .unwrap()
                        .into_iter()
                        .find(|x| x.parent_id == p.parent_id)
                        .unwrap();
                    if let Some(c) = cur.active_child_id.as_deref() {
                        let cid = ClientOrderId::from(c);
                        let cache = ctx.cache.borrow();
                        if let Some(o) = cache.order(&cid)
                            && let Some(vid) = nautilus_model::orders::Order::venue_order_id(&*o)
                        {
                            return (
                                c.to_owned(),
                                (*o).clone(),
                                vid.as_str().parse::<u64>().unwrap(),
                            );
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("manual Active child resting in Cache");

            let ro_cmd = parse_command("chase sell 0.005 to 50500 reduce for BTC").unwrap();
            let ro_p = mgr.submit_command(&ro_cmd, Some("BTC")).await.unwrap();
            let (ro_cid_str, ro_ord) = timeout(Duration::from_secs(5), async {
                loop {
                    let cur = mgr
                        .query_parents(None)
                        .unwrap()
                        .into_iter()
                        .find(|x| x.parent_id == ro_p.parent_id)
                        .unwrap();
                    if let Some(c) = cur.active_child_id.as_deref() {
                        let ro_cid = ClientOrderId::from(c);
                        let cache = ctx.cache.borrow();
                        if let Some(o) = cache.order(&ro_cid)
                            && nautilus_model::orders::Order::venue_order_id(&*o).is_some()
                        {
                            return (c.to_owned(), (*o).clone());
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("reduce_only cancel probe child resting in Cache");

            let db = ctx.intent_db().unwrap();
            db.remove_order_intent(&ClientOrderId::from(cid_str.as_str()))
                .unwrap();
            db.remove_order_intent(&ClientOrderId::from(ro_cid_str.as_str()))
                .unwrap();

            mgr.shutdown().await;
            hosted.stop_and_dispose().await.unwrap();
            (
                p.parent_id,
                cid_str,
                ord,
                oid,
                ro_p.parent_id,
                ro_ord,
                inst_id,
            )
        };

        // --- Run 2: Slow snapshot + SQLite `order_intents` read fault across `Ready` ---
        let oid_count_before_restart = state.next_oid.load(Ordering::SeqCst);
        state.twap_seen.store(false, Ordering::SeqCst);
        state.hold_post_twap_ch.store(true, Ordering::SeqCst);
        state
            .hide_open_orders_until_release
            .store(true, Ordering::SeqCst);

        let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("1500")));
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();
        ctx2.cache
            .borrow_mut()
            .add_order(order_ro_resting, None, None, false)
            .unwrap();

        let cid = ClientOrderId::from(cid_str.as_str());
        assert!(ctx2.cache.borrow().order(&cid).is_none());
        assert!(ctx2.risk_gate.account_reconcile_blocking());

        {
            use nautilus_common::cache::database::CacheDatabaseAdapter;
            use nautilus_model::{events::OrderEventAny, orders::OrderAny};
            let db2 = ctx2.intent_db().unwrap();
            let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                order_resting.init_event().clone(),
            )])
            .unwrap();
            db2.add_order(&intent_order, None).unwrap();
        }

        let mgr2 = Rc::new(SmartOrderManager::new());
        mgr2.attach_context(&ctx2);
        mgr2.recover_from_db().await.unwrap();
        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);

        // Inject SQLite `order_intents` read failure BEFORE account readiness gate lifts!
        // Note: `smart_order_parents` remains writable, so any rejection MUST come from the
        // risk gate layer (NOT a later SQLite write error).
        {
            let raw_conn = rusqlite::Connection::open(&db_path).unwrap();
            raw_conn
                .execute_batch("ALTER TABLE order_intents RENAME TO order_intents_hidden;")
                .unwrap();
        }

        // Lift account readiness gate (`Ready`) while SQLite `order_intents` read is failing!
        state.hold_post_twap_ch.store(false, Ordering::SeqCst);
        state.release_ch.notify_waiters();

        timeout(Duration::from_secs(10), async {
            loop {
                if !ctx2.risk_gate.account_reconcile_blocking()
                    && mgr2.deferred_recovery_error_count() >= 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("Ready must lift account readiness gate and record deferred SQLite read error");

        assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);
        assert!(
            ctx2.risk_gate.has_parent_algo_reservation(&p_id),
            "manual Active parent must hold risk reservation during SQLite read-fault window"
        );
        assert_eq!(
            ctx2.risk_gate
                .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
            dec("998"),
            "exact $998 reservation must be visible to RiskAdmissionGate during SQLite read-fault window"
        );

        // Submit a new $600 opening order under $1500 exposure cap during the fault window:
        // MUST be rejected SPECIFICALLY at the risk gate layer (`risk_market_limit`)!
        let cmd_600 = parse_command("chase buy 0.012 to 50000 for BTC").unwrap();
        let err_600 = mgr2
            .submit_command(&cmd_600, Some("BTC"))
            .await
            .expect_err("600 opening order must be rejected during manual Active deferred recovery fault window");
        assert_eq!(
            err_600.code, "risk_market_limit",
            "rejection MUST happen specifically at risk gate layer (risk_market_limit), got {err_600:?}"
        );
        assert!(
            err_600.message.contains("Market exposure exceeds"),
            "expected exposure limit error from RiskAdmissionGate, got {err_600:?}"
        );

        // `reduce_only` orders MUST still be allowed both during and after the SQLite read-fault window!
        {
            let cache = ctx2.cache.borrow();
            ctx2.risk_gate
                .admit(
                    &cache,
                    &[ProposedRiskOrder {
                        client_order_id: ClientOrderId::from("TEST-REDUCE-FAULT-WINDOW"),
                        instrument_id: inst_id,
                        reduce_only: true,
                        notional: Some(dec("600")),
                    }],
                )
                .expect("reduce_only order must remain allowed during SQLite read-fault window");
        }
        // Canceling a real existing parent MUST NOT be blocked by the risk gate during the fault
        // window: assert real cancel status and venue cancel request count.
        let cancel_before_fault_probe = state.cancel_request_count.load(Ordering::SeqCst);
        let ro_canceled = mgr2
            .cancel_parent(&ro_id)
            .await
            .expect("real cancel must not be risk-blocked during SQLite read-fault window");
        assert_eq!(ro_canceled.status, "canceled", "{ro_canceled:?}");
        assert!(ro_canceled.active_child_id.is_none(), "{ro_canceled:?}");
        assert!(
            state.cancel_request_count.load(Ordering::SeqCst) > cancel_before_fault_probe,
            "real cancel must dispatch to venue during SQLite read-fault window"
        );

        // Restore `order_intents` readability -> automatic deferred-reconcile retry succeeds!
        {
            let raw_conn = rusqlite::Connection::open(&db_path).unwrap();
            raw_conn
                .execute_batch("ALTER TABLE order_intents_hidden RENAME TO order_intents;")
                .unwrap();
        }

        timeout(Duration::from_secs(10), async {
            loop {
                if mgr2.awaiting_startup_reconcile_count() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("deferred recovery retry must succeed after SQLite fault clears");

        // Verify NO double-counting, NO spurious child re-dispatch, parent halted with 998 reserved!
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "zero spurious child orders may be dispatched when halted on missing child"
        );
        let after_retry = mgr2
            .query_parents(None)
            .unwrap()
            .into_iter()
            .find(|p| p.parent_id == p_id)
            .unwrap();
        assert_eq!(after_retry.status, "halted", "{after_retry:?}");
        assert_eq!(
            after_retry.active_child_id.as_deref(),
            Some(cid_str.as_str())
        );
        assert_eq!(
            ctx2.risk_gate
                .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
            dec("998"),
            "reservation must remain exactly 998 after retry (zero double-counting)"
        );
        assert_eq!(ctx2.risk_gate.parent_algo_release_count(&p_id), 0);

        // Populate Cache -> NO double-counting (`observed = 998`, `reserved = 0`), then late partial
        // fill (`0.01 @ 49900 = 499`) + cancel confirm -> strictly single release!
        let cancel_before_cache_pop = state.cancel_request_count.load(Ordering::SeqCst);
        state.suppress_cancel_confirm.store(true, Ordering::SeqCst);
        ctx2.cache
            .borrow_mut()
            .add_order(order_resting, None, None, false)
            .unwrap();

        assert_eq!(
            ctx2.risk_gate
                .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
            Decimal::ZERO,
            "Cache population must deduplicate child reservation (zero double-counting)"
        );
        {
            let cache = ctx2.cache.borrow();
            let probe_ok = ClientOrderId::from("TEST-OPEN-400-AFTER-CACHE-E2050");
            ctx2.risk_gate
                .admit(
                    &cache,
                    &[ProposedRiskOrder {
                        client_order_id: probe_ok,
                        instrument_id: inst_id,
                        reduce_only: false,
                        notional: Some(dec("400")),
                    }],
                )
                .expect("400 opening order must succeed (998 + 400 <= 1500, no double-count)");
            ctx2.risk_gate.release(&probe_ok);
        }

        timeout(Duration::from_secs(5), async {
            loop {
                if state.cancel_request_count.load(Ordering::SeqCst) > cancel_before_cache_pop {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("driver must dispatch CancelChild once child populates Cache");

        state.inject_fill_by_oid(oid, dec("0.01"), 1_700_000_000_150);
        timeout(Duration::from_secs(5), async {
            loop {
                let cur = mgr2
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == p_id)
                    .unwrap();
                if cur.filled_qty == dec("0.01") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("late partial fill must be accounted accurately");

        state.suppress_cancel_confirm.store(false, Ordering::SeqCst);
        state.inject_cancel_by_oid(oid, 1_700_000_000_199);

        timeout(Duration::from_secs(5), async {
            loop {
                let cur = mgr2
                    .query_parents(None)
                    .unwrap()
                    .into_iter()
                    .find(|p| p.parent_id == p_id)
                    .unwrap();
                if cur.status == "halted" && cur.active_child_id.is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("halted parent must settle cleanly on terminal cancel");

        assert!(!ctx2.risk_gate.has_parent_algo_reservation(&p_id));
        assert_eq!(
            ctx2.risk_gate
                .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
            Decimal::ZERO
        );
        assert_eq!(
            ctx2.risk_gate.parent_algo_release_count(&p_id),
            1,
            "exposure must release strictly once on terminal settlement"
        );
        assert_eq!(
            state.next_oid.load(Ordering::SeqCst),
            oid_count_before_restart,
            "still zero spurious child re-dispatches"
        );

        // Subsequent opening order within cap (`500 pos + 900 new = 1400 <= 1500`) succeeds!
        let cmd_after = parse_command("chase buy 0.018 to 50000 for BTC").unwrap();
        let after_summary = mgr2
            .submit_command(&cmd_after, Some("BTC"))
            .await
            .expect("subsequent opening order within cap must succeed after terminal release");
        let _ = mgr2.cancel_parent(&after_summary.parent_id).await;

        mgr2.shutdown().await;
        hosted2.stop_and_dispose().await.unwrap();
        http_h.abort();
        ws_h.abort();
    });
}

/// Regression for PR #32 Round-4 `item:102 e2069`–`e2070`:
/// Reloaded persisted intents hydrate into `Cache` in `Submitted` state (`is_open() == false`,
/// `is_closed() == false`). When a priced `Submitted` child (`0.02 @ 49900 = $998`) is in `Cache`
/// before `recover_from_db` during a slow-snapshot SQLite `order_intents` read-fault window:
/// - `restore_deferred_parent_reservation` MUST retain the priced non-closed child so `$998` is
///   counted ONCE even though `Submitted` orders are excluded from `Cache::orders_open()`.
/// - Before the first successful retry after account `Ready`, `$600` opening under a `$1500` limit
///   is rejected specifically at the risk layer (`risk_market_limit`), `$400` opening is allowed,
///   and `reduce_only` and real cancels are NOT blocked.
/// - Both interleavings (`OrderAccepted` before SQLite retry vs SQLite retry before `OrderAccepted`)
///   preserve exact single-counted exposure (`active_cids` dedup), accurate late partial fill
///   accounting, zero spurious child re-dispatch, and strictly single terminal release
///   (`parent_algo_release_count == 1`).
#[test]
fn slow_snapshot_submitted_priced_child_in_cache_preserves_risk_reservation_across_interleavings() {
    for accepted_before_retry in [true, false] {
        run_isolated_local_test(move || async move {
            use nautilus_model::{
                enums::OrderStatus,
                events::OrderEventAny,
                identifiers::ClientOrderId,
                orders::{Order, OrderAny},
            };
            use velo_engine_core::risk_gate::ProposedRiskOrder;

            let tmp = TempDir::new().unwrap();
            let db_path = tmp.path().join(format!(
                "e2069_submitted_priced_child_interleaving_{accepted_before_retry}.db"
            ));
            let state = MockVenueState::new("50000.0", "50010.0");
            let (http_addr, http_h) = spawn_mock_http_server(Arc::clone(&state)).await;
            let (ws_addr, ws_h) = spawn_mock_ws_server(Arc::clone(&state)).await;

            // --- Run 1: Persist manual `Active` non-reduce_only parent (`0.02 @ 49900 = 998`)
            // plus a separate `reduce_only` parent so we can exercise a real venue cancel during
            // the fault window without disturbing `p_id`. ---
            let (p_id, cid_str, order_resting, oid, ro_id, order_ro_resting, inst_id) = {
                let host = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("20000")));
                let (ctx, mut hosted) = host.spawn_hosted(None);
                hosted.wait_until_ready(&ctx, WAIT).await.unwrap();
                let mgr = Rc::new(SmartOrderManager::new());
                mgr.attach_context(&ctx);
                let inst_id = ctx.resolve_instrument("BTC").unwrap().id();

                let cmd = parse_command("chase buy 0.02 to 49900 for BTC").unwrap();
                let p = mgr.submit_command(&cmd, Some("BTC")).await.unwrap();

                let (cid_str, ord, oid) = timeout(Duration::from_secs(5), async {
                    loop {
                        let cur = mgr
                            .query_parents(None)
                            .unwrap()
                            .into_iter()
                            .find(|x| x.parent_id == p.parent_id)
                            .unwrap();
                        if let Some(c) = cur.active_child_id.as_deref() {
                            let cid = ClientOrderId::from(c);
                            let cache = ctx.cache.borrow();
                            if let Some(o) = cache.order(&cid)
                                && let Some(vid) = Order::venue_order_id(&*o)
                            {
                                return (
                                    c.to_owned(),
                                    (*o).clone(),
                                    vid.as_str().parse::<u64>().unwrap(),
                                );
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("manual Active child resting in Cache");

                let ro_cmd = parse_command("chase sell 0.005 to 50500 reduce for BTC").unwrap();
                let ro_p = mgr.submit_command(&ro_cmd, Some("BTC")).await.unwrap();
                let (ro_cid_str, ro_ord) = timeout(Duration::from_secs(5), async {
                    loop {
                        let cur = mgr
                            .query_parents(None)
                            .unwrap()
                            .into_iter()
                            .find(|x| x.parent_id == ro_p.parent_id)
                            .unwrap();
                        if let Some(c) = cur.active_child_id.as_deref() {
                            let ro_cid = ClientOrderId::from(c);
                            let cache = ctx.cache.borrow();
                            if let Some(o) = cache.order(&ro_cid)
                                && Order::venue_order_id(&*o).is_some()
                            {
                                return (c.to_owned(), (*o).clone());
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("reduce_only cancel probe child resting in Cache");

                let db = ctx.intent_db().unwrap();
                db.remove_order_intent(&ClientOrderId::from(cid_str.as_str()))
                    .unwrap();
                db.remove_order_intent(&ClientOrderId::from(ro_cid_str.as_str()))
                    .unwrap();

                mgr.shutdown().await;
                hosted.stop_and_dispose().await.unwrap();
                (
                    p.parent_id,
                    cid_str,
                    ord,
                    oid,
                    ro_p.parent_id,
                    ro_ord,
                    inst_id,
                )
            };

            // --- Run 2: Slow snapshot + hydrated `Submitted` child in Cache + SQLite read fault ---
            let oid_count_before_fault = state.next_oid.load(Ordering::SeqCst);
            let cancel_before_fault = state.cancel_request_count.load(Ordering::SeqCst);
            state.twap_seen.store(false, Ordering::SeqCst);
            state.hold_post_twap_ch.store(true, Ordering::SeqCst);
            state
                .hide_open_orders_until_release
                .store(true, Ordering::SeqCst);
            state.suppress_cancel_confirm.store(false, Ordering::SeqCst);

            let host2 = build_mock_live_host(http_addr, ws_addr, &db_path, Some(dec("1500")));
            let (ctx2, mut hosted2) = host2.spawn_hosted(None);
            hosted2.wait_until_ready(&ctx2, WAIT).await.unwrap();

            let cid = ClientOrderId::from(cid_str.as_str());
            assert!(ctx2.risk_gate.account_reconcile_blocking());

            // Seed pending intent in `order_intents` AND hydrate the SAME CID into `Cache` in
            // `Submitted` state (matching `hydrate_reloaded_order`: `is_open() == false`,
            // `is_closed() == false`) BEFORE calling `recover_from_db`. Also hydrate the resting
            // `reduce_only` order for our real fault-window cancel check (contributes zero exposure).
            {
                use nautilus_common::cache::database::CacheDatabaseAdapter;
                let db2 = ctx2.intent_db().unwrap();
                let intent_order = OrderAny::from_events(vec![OrderEventAny::Initialized(
                    order_resting.init_event().clone(),
                )])
                .unwrap();
                db2.add_order(&intent_order, None).unwrap();

                let submitted_events: Vec<OrderEventAny> = order_resting
                    .events()
                    .into_iter()
                    .filter(|ev| {
                        matches!(
                            ev,
                            OrderEventAny::Initialized(_) | OrderEventAny::Submitted(_)
                        )
                    })
                    .cloned()
                    .collect();
                let submitted_ord = OrderAny::from_events(submitted_events).unwrap();
                assert_eq!(submitted_ord.status(), OrderStatus::Submitted);
                assert!(!submitted_ord.is_open());
                assert!(!submitted_ord.is_closed());
                assert_eq!(submitted_ord.leaves_qty().as_decimal(), dec("0.02"));
                assert_eq!(
                    submitted_ord.price().map(|p| p.as_decimal()),
                    Some(dec("49900"))
                );
                let mut cache = ctx2.cache.borrow_mut();
                cache.add_order(submitted_ord, None, None, false).unwrap();
                cache
                    .add_order(order_ro_resting, None, None, false)
                    .unwrap();
            }

            // Explicit preconditions BEFORE `recover_from_db`:
            {
                let cache = ctx2.cache.borrow();
                let cached = cache
                    .order(&cid)
                    .expect("Submitted child must be hydrated in Cache");
                assert!(
                    cached.leaves_qty().as_decimal() > Decimal::ZERO,
                    "hydrated Submitted child must have positive leaves"
                );
                assert_eq!(cached.leaves_qty().as_decimal(), dec("0.02"));
                assert!(
                    !cache
                        .orders_open(None, Some(&inst_id), None, None, None)
                        .iter()
                        .any(|o| o.client_order_id() == cid),
                    "Submitted child MUST NOT appear in Cache::orders_open()"
                );
            }
            assert!(
                ctx2.intent_db()
                    .unwrap()
                    .list_order_intents()
                    .unwrap()
                    .iter()
                    .any(|row| row.client_order_id == cid),
                "pending intent for CID must still exist in order_intents"
            );

            let mgr2 = Rc::new(SmartOrderManager::new());
            mgr2.attach_context(&ctx2);
            mgr2.recover_from_db().await.unwrap();
            assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);

            // Keep `smart_order_parents` writable and inject the `order_intents` SQLite read fault.
            {
                let raw_conn = rusqlite::Connection::open(&db_path).unwrap();
                raw_conn
                    .execute_batch("ALTER TABLE order_intents RENAME TO order_intents_hidden;")
                    .unwrap();
            }

            // Lift account readiness gate (`Ready`) while `order_intents` read is failing!
            state.hold_post_twap_ch.store(false, Ordering::SeqCst);
            state.release_ch.notify_waiters();

            timeout(Duration::from_secs(10), async {
                loop {
                    if !ctx2.risk_gate.account_reconcile_blocking()
                        && mgr2.deferred_recovery_error_count() >= 1
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("Ready must lift account gate and record deferred SQLite read error");

            // --- Fault-window assertions (BEFORE first successful retry) ---
            assert_eq!(mgr2.awaiting_startup_reconcile_count(), 1);
            assert!(
                !ctx2
                    .cache
                    .borrow()
                    .orders_open(None, Some(&inst_id), None, None, None)
                    .iter()
                    .any(|o| o.client_order_id() == cid),
                "Submitted child must still be absent from Cache::orders_open() in fault window"
            );
            assert!(
                ctx2.risk_gate.has_parent_algo_reservation(&p_id),
                "parent reservation must stay held for priced Submitted child during fault window (accepted_before_retry={accepted_before_retry})"
            );
            assert_eq!(
                ctx2.risk_gate
                    .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
                dec("998"),
                "priced Submitted child ($998) must be counted ONCE in fault window (accepted_before_retry={accepted_before_retry})"
            );

            // Opening $600 under $1500 limit -> rejected specifically at risk layer (`risk_market_limit`)!
            let cmd_600 = parse_command("chase buy 0.012 to 50000 for BTC").unwrap();
            let err_600 = mgr2
                .submit_command(&cmd_600, Some("BTC"))
                .await
                .expect_err("600 opening order must be rejected when 998 Submitted child is held under 1500 cap");
            assert_eq!(
                err_600.code, "risk_market_limit",
                "rejection MUST occur at risk layer (risk_market_limit), got {err_600:?}"
            );
            assert!(
                err_600.message.contains("Market exposure exceeds"),
                "expected market exposure limit error, got {err_600:?}"
            );

            // Opening $400 under $1500 limit (`998 + 400 = 1398 <= 1500`) -> ALLOWED!
            {
                let cache = ctx2.cache.borrow();
                let probe_400 = ClientOrderId::from("TEST-OPEN-400-SUBMITTED-FAULT");
                ctx2.risk_gate
                    .admit(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: probe_400,
                            instrument_id: inst_id,
                            reduce_only: false,
                            notional: Some(dec("400")),
                        }],
                    )
                    .expect("400 opening order must be allowed (998 + 400 <= 1500)");
                ctx2.risk_gate.release(&probe_400);

                // `reduce_only` -> ALLOWED!
                ctx2.risk_gate
                    .admit(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: ClientOrderId::from("TEST-REDUCE-SUBMITTED-FAULT"),
                            instrument_id: inst_id,
                            reduce_only: true,
                            notional: Some(dec("600")),
                        }],
                    )
                    .expect("reduce_only must remain allowed during fault window");
            }

            // Real cancel on existing parent MUST NOT be blocked during the fault window!
            let ro_canceled = mgr2
                .cancel_parent(&ro_id)
                .await
                .expect("real cancel must succeed during fault window");
            assert_eq!(ro_canceled.status, "canceled", "{ro_canceled:?}");
            assert!(ro_canceled.active_child_id.is_none(), "{ro_canceled:?}");
            assert!(
                state.cancel_request_count.load(Ordering::SeqCst) > cancel_before_fault,
                "real cancel must dispatch to venue during fault window"
            );

            let assert_single_counted_under_1500 = |label: &str| {
                let cache = ctx2.cache.borrow();
                let err = ctx2
                    .risk_gate
                    .admit(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: ClientOrderId::from(format!("TEST-600-{label}")),
                            instrument_id: inst_id,
                            reduce_only: false,
                            notional: Some(dec("600")),
                        }],
                    )
                    .unwrap_err();
                assert_eq!(err.code, "risk_market_limit", "({label}): {err:?}");

                let probe_ok = ClientOrderId::from(format!("TEST-400-{label}"));
                ctx2.risk_gate
                    .admit(
                        &cache,
                        &[ProposedRiskOrder {
                            client_order_id: probe_ok,
                            instrument_id: inst_id,
                            reduce_only: false,
                            notional: Some(dec("400")),
                        }],
                    )
                    .unwrap_or_else(|e| {
                        panic!("$400 must be allowed without double-counting ({label}): {e:?}")
                    });
                ctx2.risk_gate.release(&probe_ok);
            };

            let publish_accepted = || {
                let acc_ev = order_resting
                    .events()
                    .into_iter()
                    .find(|ev| matches!(ev, OrderEventAny::Accepted(_)))
                    .cloned()
                    .expect("resting order must carry OrderAccepted event");
                let topic = nautilus_common::msgbus::switchboard::get_event_order_topic(
                    order_resting.strategy_id(),
                );
                ctx2.cache
                    .borrow_mut()
                    .add_order(order_resting.clone(), None, None, true)
                    .unwrap();
                nautilus_common::msgbus::publish_order_event(topic, &acc_ev);
                assert!(
                    ctx2.cache
                        .borrow()
                        .orders_open(None, Some(&inst_id), None, None, None)
                        .iter()
                        .any(|o| o.client_order_id() == cid),
                    "OrderAccepted must place child in Cache::orders_open()"
                );
            };

            let restore_order_intents = || {
                let raw_conn = rusqlite::Connection::open(&db_path).unwrap();
                raw_conn
                    .execute_batch("ALTER TABLE order_intents_hidden RENAME TO order_intents;")
                    .unwrap();
            };

            if accepted_before_retry {
                // --- Interleaving 1: `OrderAccepted` enters `orders_open()` BEFORE retry succeeds ---
                publish_accepted();
                assert_eq!(
                    ctx2.risk_gate
                        .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
                    Decimal::ZERO,
                    "OrderAccepted before retry must deduplicate via active_cids (zero double-count)"
                );
                assert_single_counted_under_1500("I1-ACCEPTED-BEFORE-RETRY");

                restore_order_intents();
                timeout(Duration::from_secs(10), async {
                    loop {
                        if mgr2.awaiting_startup_reconcile_count() == 0 {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("deferred recovery retry must succeed (Interleaving 1)");

                assert_eq!(
                    ctx2.risk_gate
                        .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
                    Decimal::ZERO,
                    "exposure must remain single-counted after retry (Interleaving 1)"
                );
                assert_single_counted_under_1500("I1-AFTER-RETRY");
            } else {
                // --- Interleaving 2: SQLite retry succeeds BEFORE `OrderAccepted` enters `orders_open()` ---
                restore_order_intents();
                timeout(Duration::from_secs(10), async {
                    loop {
                        if mgr2.awaiting_startup_reconcile_count() == 0 {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("deferred recovery retry must succeed (Interleaving 2)");

                assert!(
                    !ctx2
                        .cache
                        .borrow()
                        .orders_open(None, Some(&inst_id), None, None, None)
                        .iter()
                        .any(|o| o.client_order_id() == cid),
                    "child still Submitted before OrderAccepted (Interleaving 2)"
                );
                assert_eq!(
                    ctx2.risk_gate
                        .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
                    dec("998"),
                    "$998 must remain reserved after retry while still Submitted (Interleaving 2)"
                );
                assert_single_counted_under_1500("I2-RETRY-BEFORE-ACCEPTED");

                publish_accepted();
                assert_eq!(
                    ctx2.risk_gate
                        .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
                    Decimal::ZERO,
                    "OrderAccepted after retry must deduplicate via active_cids (Interleaving 2)"
                );
                assert_single_counted_under_1500("I2-AFTER-ACCEPTED");
            }

            assert_eq!(
                state.next_oid.load(Ordering::SeqCst),
                oid_count_before_fault,
                "zero spurious child re-dispatch across recovery (accepted_before_retry={accepted_before_retry})"
            );
            assert_eq!(ctx2.risk_gate.parent_algo_release_count(&p_id), 0);

            // Late partial fill (`0.01 @ 49900`) -> accounted accurately, no spurious re-dispatch!
            state.inject_fill_by_oid(oid, dec("0.01"), 1_700_000_000_250);
            timeout(Duration::from_secs(5), async {
                loop {
                    let cur = mgr2
                        .query_parents(None)
                        .unwrap()
                        .into_iter()
                        .find(|p| p.parent_id == p_id)
                        .unwrap();
                    if cur.filled_qty == dec("0.01") {
                        assert_eq!(cur.remaining_qty, dec("0.01"));
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("late partial fill must be accounted accurately");

            assert_eq!(
                state.next_oid.load(Ordering::SeqCst),
                oid_count_before_fault,
                "zero spurious child re-dispatch after late partial fill"
            );

            // Terminal cancel -> settles cleanly and releases exposure STRICTLY ONCE (`release_count == 1`)!
            let canceled_p = mgr2
                .cancel_parent(&p_id)
                .await
                .expect("canceling recovered parent after partial fill must succeed");
            assert_eq!(canceled_p.status, "canceled", "{canceled_p:?}");
            assert!(canceled_p.active_child_id.is_none(), "{canceled_p:?}");
            assert_eq!(canceled_p.filled_qty, dec("0.01"));

            assert!(!ctx2.risk_gate.has_parent_algo_reservation(&p_id));
            assert_eq!(
                ctx2.risk_gate
                    .parent_algo_reserved_exposure(&ctx2.cache.borrow(), inst_id),
                Decimal::ZERO
            );
            assert_eq!(
                ctx2.risk_gate.parent_algo_release_count(&p_id),
                1,
                "exposure must release STRICTLY ONCE on terminal state (accepted_before_retry={accepted_before_retry})"
            );
            assert_eq!(
                state.next_oid.load(Ordering::SeqCst),
                oid_count_before_fault,
                "still zero spurious child re-dispatch through terminal state"
            );

            // Subsequent opening order within remaining cap (`500 pos + 900 new = 1400 <= 1500`) succeeds!
            let cmd_after = parse_command("chase buy 0.018 to 50000 for BTC").unwrap();
            let after_summary = mgr2.submit_command(&cmd_after, Some("BTC")).await.expect(
                "new 900 opening order must succeed within 1500 cap after terminal release",
            );
            let _ = mgr2.cancel_parent(&after_summary.parent_id).await;

            mgr2.shutdown().await;
            hosted2.stop_and_dispose().await.unwrap();
            http_h.abort();
            ws_h.abort();
        });
    }
}
