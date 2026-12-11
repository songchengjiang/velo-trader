//! Phase 2 integration tests verifying `LiveNodeHost`, `VeloManualDesk`, `OrderPlanner`,
//! `RiskAdmissionGate`, `VeloIntentDatabase`, and `VenueExtension` against a real Nautilus
//! `LiveNode` (`NodeRunMode::Hosted`) over a local Mock Hyperliquid HTTP + WebSocket server.
//!
//! Covers Production Invariants #1, #2, #3, #5 and Architecture Decisions D2, D4:
//! - Invariant #1: Disconnect immediately denies orders (`execution_disconnected`), never queues.
//! - Invariant #2: `VeloIntentDatabase` persists pre-submission intents, performs 0 disk writes
//!   on hot-path callbacks, and reconciles persisted intents across restart via
//!   `LiveNode::prepare_cache()` + `perform_startup_reconciliation()`.
//! - Invariant #3: Standard orders and `VenueExtension` actions (`leverage`, `twap`) share the
//!   exact same WS connection and 24-slot `ActionWriter` / `OrderGate`.
//! - Invariant #5: `max_order_notional`, `max_market_exposure`, and `halt`/`resume` (persisted
//!   `paused` + `opening_gate` + `RiskEngine::TradingState::Reducing`), surviving restart.

use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    cache::database::CacheDatabaseAdapter, live::get_exec_event_sender, messages::ExecutionEvent,
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::{AccountAny, MarginAccount},
    data::QuoteTick,
    enums::{AccountType, LiquiditySide, OrderSide, OrderStatus, TimeInForce, TradingState},
    events::{
        AccountState, OrderCancelDenied, OrderEventAny, OrderExpired, OrderRejected, OrderTriggered,
    },
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TradeId, TraderId, Venue},
    instruments::Instrument,
    orders::{LimitOrder, OrderAny},
    reports::FillReport,
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Notify, mpsc},
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::dsl::compile as parse_command;
use velo_command::protocol::{CancelBatchStatus, ExchangeResult};
use velo_venues::{
    BookFeedMode, VenueCredentials, VenueEnvironment, VenueLiveOptions, VenueRegistry,
};
use velod::{
    bridge::{BridgeLiveWaiters, BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge},
    intent_db::VeloIntentDatabase,
    live_host::{LiveNodeContext, LiveNodeHost, LiveNodeHostConfig},
    manual_desk::MANUAL_DESK_STRATEGY_ID,
};

const TEST_PRIVATE_KEY: &str = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

#[derive(Clone, Debug)]
struct MockOpenOrder {
    oid: u64,
    cloid: Option<String>,
    coin: String,
    side: String,
    limit_px: String,
    sz: String,
    is_trigger: bool,
    is_position_tpsl: bool,
}

#[derive(Default)]
struct MockVenueState {
    hold_cancel_reply: AtomicBool,
    cancel_reply_ready: Notify,
    send_cancel_reply: Notify,
    reject_cancel_oid: AtomicU64,
    omit_cancel_update_oid: AtomicU64,
    next_oid: AtomicU64,
    drop_ws: AtomicBool,
    drop_notify: Notify,
    received_actions: Mutex<Vec<Value>>,
    open_orders: Mutex<Vec<MockOpenOrder>>,
    position_szi: Mutex<String>,
    leverage: AtomicU64,
}

impl MockVenueState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            hold_cancel_reply: AtomicBool::new(false),
            cancel_reply_ready: Notify::new(),
            send_cancel_reply: Notify::new(),
            reject_cancel_oid: AtomicU64::new(0),
            omit_cancel_update_oid: AtomicU64::new(0),
            next_oid: AtomicU64::new(90_000),
            drop_ws: AtomicBool::new(false),
            drop_notify: Notify::new(),
            received_actions: Mutex::new(Vec::new()),
            open_orders: Mutex::new(Vec::new()),
            position_szi: Mutex::new("0.1".to_owned()),
            leverage: AtomicU64::new(5),
        })
    }

    fn record_action(&self, action: Value) {
        self.received_actions.lock().unwrap().push(action);
    }

    fn actions(&self) -> Vec<Value> {
        self.received_actions.lock().unwrap().clone()
    }

    fn trigger_ws_disconnect(&self) {
        self.drop_ws.store(true, Ordering::SeqCst);
        self.drop_notify.notify_waiters();
    }
}

async fn spawn_mock_http_server(state: Arc<MockVenueState>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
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
                let req_type = req_json
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("");

                let resp_json = match req_type {
                    "allPerpMetas" => json!([{
                        "universe": [
                            {
                                "name": "BTC",
                                "szDecimals": 4,
                                "maxLeverage": 50,
                                "onlyIsolated": false
                            },
                            {
                                "name": "ETH",
                                "szDecimals": 3,
                                "maxLeverage": 25,
                                "onlyIsolated": false
                            }
                        ]
                    }]),
                    "meta" => json!({
                        "universe": [
                            {
                                "name": "BTC",
                                "szDecimals": 4,
                                "maxLeverage": 50,
                                "onlyIsolated": false
                            },
                            {
                                "name": "ETH",
                                "szDecimals": 3,
                                "maxLeverage": 25,
                                "onlyIsolated": false
                            }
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
                        let szi = state.position_szi.lock().unwrap().clone();
                        let asset_positions = if szi != "0.0" && szi != "0" {
                            json!([{
                                "type": "oneWay",
                                "position": {
                                    "coin": "BTC",
                                    "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                    "entryPx": "50000.0",
                                    "leverage": { "type": "cross", "value": state.leverage.load(Ordering::Relaxed) },
                                    "liquidationPx": "25000.0",
                                    "marginUsed": "500.0",
                                    "maxLeverage": 50,
                                    "positionValue": "5000.0",
                                    "returnOnEquity": "0.0",
                                    "szi": szi,
                                    "unrealizedPnl": "0.0"
                                }
                            }])
                        } else {
                            json!([])
                        };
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
                                    "timestamp": 1_700_000_000_000u64,
                                    "origSz": o.sz,
                                    "cloid": o.cloid,
                                    "orderType": if o.is_trigger { "Stop Market" } else { "Limit" },
                                    "tif": "Gtc",
                                    "isTrigger": o.is_trigger,
                                    "isPositionTpsl": o.is_position_tpsl,
                                    "reduceOnly": o.is_position_tpsl,
                                    "triggerPx": if o.is_trigger { o.limit_px.as_str() } else { "0.0" },
                                    "triggerCondition": "N/A",
                                    "children": []
                                })
                            })
                            .collect();
                        Value::Array(arr)
                    }
                    "spotClearinghouseState" => json!({
                        "balances": []
                    }),
                    "userAbstraction" => json!("disabled"),
                    "userFills" | "userFillsByTime" | "historicalOrders" | "userFunding" | "twapHistory" => {
                        json!([])
                    }
                    "l2Book" => json!({
                        "coin": req_json.get("coin").and_then(Value::as_str).unwrap_or("BTC"),
                        "time": 1_700_000_000_000u64,
                        "levels": [
                            [{ "px": "49999.0", "sz": "2.0", "n": 1 }],
                            [{ "px": "50001.0", "sz": "2.0", "n": 1 }]
                        ]
                    }),
                    "activeAssetData" => json!({
                        "user": "0x0000000000000000000000000000000000000001",
                        "coin": req_json.get("coin").and_then(Value::as_str).unwrap_or("BTC"),
                        "leverage": {
                            "type": "cross",
                            "value": state.leverage.load(Ordering::Relaxed)
                        },
                        "maxTradeSzs": ["10.0", "10.0"],
                        "availableToTrade": ["100000.0", "100000.0"],
                        "markPx": "50000.0"
                    }),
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

async fn spawn_mock_ws_server(state: Arc<MockVenueState>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                // Refuse new connections while drop_ws is active to simulate prolonged disconnect
                if state.drop_ws.load(Ordering::SeqCst) {
                    let _ = ws.close(None).await;
                    return;
                }
                loop {
                    let next_msg = tokio::select! {
                        () = state.drop_notify.notified() => {
                            if state.drop_ws.load(Ordering::SeqCst) {
                                let _ = ws.close(None).await;
                                break;
                            }
                            continue;
                        }
                        msg = ws.next() => msg,
                    };
                    let Some(Ok(msg)) = next_msg else {
                        break;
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
                            state.record_action(action.clone());
                            let action_type =
                                action.get("type").and_then(Value::as_str).unwrap_or("");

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
                                        let cloid = o
                                            .get("c")
                                            .and_then(Value::as_str)
                                            .map(ToOwned::to_owned);
                                        let side_str =
                                            if o.get("b").and_then(Value::as_bool).unwrap_or(true) {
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
                                            .unwrap_or("0.1")
                                            .to_owned();
                                        state.open_orders.lock().unwrap().push(MockOpenOrder {
                                            oid,
                                            cloid: cloid.clone(),
                                            coin: "BTC".to_owned(),
                                            side: side_str.to_owned(),
                                            limit_px: limit_px.clone(),
                                            sz: sz.clone(),
                                            is_trigger: o.pointer("/t/trigger").is_some(),
                                            is_position_tpsl: action
                                                .get("grouping")
                                                .and_then(Value::as_str)
                                                == Some("positionTpsl"),
                                        });
                                        let mut resting = json!({ "oid": oid });
                                        if let Some(ref c) = cloid {
                                            resting["cloid"] = json!(c);
                                        }
                                        statuses.push(json!({ "resting": resting }));
                                        let mut order_obj = json!({
                                            "coin": "BTC",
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
                                    ws_pushes.push(json!({
                                        "channel": "orderUpdates",
                                        "data": updates
                                    }));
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
                                        if orders[index].oid
                                            == state.reject_cancel_oid.load(Ordering::Relaxed)
                                        {
                                            statuses
                                                .push(json!({ "error": "mock cancel rejection" }));
                                            continue;
                                        }
                                        let canceled = orders.remove(index);
                                        statuses.push(json!("success"));
                                        if canceled.oid
                                            == state.omit_cancel_update_oid.load(Ordering::Relaxed)
                                        {
                                            continue;
                                        }
                                        updates.push(json!({
                                            "order": {
                                                "coin": canceled.coin,
                                                "side": canceled.side,
                                                "limitPx": canceled.limit_px,
                                                "sz": canceled.sz,
                                                "oid": canceled.oid,
                                                "cloid": canceled.cloid,
                                                "origSz": canceled.sz,
                                                "timestamp": 1_700_000_000_000u64
                                            },
                                            "status": "canceled",
                                            "statusTimestamp": 1_700_000_000_001u64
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
                                "modify" => json!({
                                    "status": "err",
                                    "response": "mock amend rejection"
                                }),
                                "batchModify" => {
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "default"
                                        }
                                    })
                                }
                                "updateLeverage" => {
                                    if let Some(lev) = action.get("leverage").and_then(Value::as_u64) {
                                        state.leverage.store(lev, Ordering::Relaxed);
                                    }
                                    json!({
                                        "status": "ok",
                                        "response": { "type": "default" }
                                    })
                                }
                                "twapOrder" => {
                                    let twap_id = state.next_oid.fetch_add(1, Ordering::Relaxed);
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "twapOrder",
                                            "data": {
                                                "status": {
                                                    "running": { "twapId": twap_id }
                                                }
                                            }
                                        }
                                    })
                                }
                                "twapCancel" => {
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "twapCancel",
                                            "data": { "status": "success" }
                                        }
                                    })
                                }
                                "trailingStop" => {
                                    let oid = state.next_oid.fetch_add(1, Ordering::Relaxed);
                                    json!({
                                        "status": "ok",
                                        "response": {
                                            "type": "trailingStop",
                                            "data": { "oid": oid }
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
                            if matches!(action_type, "cancel" | "cancelByCloid")
                                && state.hold_cancel_reply.load(Ordering::Relaxed)
                            {
                                state.cancel_reply_ready.notify_one();
                                state.send_cancel_reply.notified().await;
                            }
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

fn run_isolated_local_test<F, Fut>(f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()>,
{
    let (tx, mut rx) = mpsc::channel::<Result<(), String>>(1);
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            local.block_on(&rt, f());
        }));
        let _ = tx.blocking_send(res.map_err(|p| {
            p.downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "panic in isolated local test".to_owned())
        }));
    });
    match rx.blocking_recv().unwrap() {
        Ok(()) => {}
        Err(msg) => panic!("Isolated LocalSet test panicked: {msg}"),
    }
}

fn make_live_config(
    http_addr: SocketAddr,
    ws_addr: SocketAddr,
    db_path: std::path::PathBuf,
    max_order_notional: Option<Decimal>,
    max_market_exposure: Option<Decimal>,
) -> LiveNodeHostConfig {
    LiveNodeHostConfig {
        trader_id: TraderId::from("TRADER-001"),
        venue: Venue::from("HYPERLIQUID"),
        venue_env: VenueEnvironment::Testnet,
        account_id: AccountId::from("HYPERLIQUID-001"),
        live_options: VenueLiveOptions {
            environment: VenueEnvironment::Testnet,
            connect_execution: true,
            account_id: Some(AccountId::from("HYPERLIQUID-001")),
            book_feed: BookFeedMode::Snapshot,
            normalize_prices: true,
            include_builder_attribution: false,
            ws_post_timeout_secs: 5,
            base_url_http: Some(format!("http://{http_addr}/info")),
            base_url_ws: Some(format!("ws://{ws_addr}/ws")),
            ..VenueLiveOptions::default()
        },
        credentials: Some(VenueCredentials {
            api_secret: TEST_PRIVATE_KEY.to_owned(),
            api_key: None,
            account_address: None,
            vault_address: None,
        }),
        intent_db_path: Some(db_path),
        max_order_notional,
        max_market_exposure,
        clear_risk_limits: false,
    }
}

async fn wait_until_running(ctx: &velod::live_host::LiveNodeContext) {
    timeout(Duration::from_secs(10), async {
        while !ctx.is_running() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Wait for recovery_gate to open after watcher syncs risk settings
        while ctx
            .recovery_gate
            .as_ref()
            .is_some_and(|g| !g.state().ready)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("LiveNodeHost did not reach Running + recovery ready within 10s");
}

#[test]
fn intent_db_hot_path_performs_zero_disk_writes_and_reloads_pre_submission_intents() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join(".velo-testnet.sqlite3");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();
    assert_eq!(db.write_count(), 0);

    let inst_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let cid = ClientOrderId::from("VELO-LMT-HOTPATH1");
    let order = OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from(MANUAL_DESK_STRATEGY_ID),
        inst_id,
        cid,
        OrderSide::Buy,
        Quantity::from("0.1000"),
        Price::from("49000.0"),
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
        UnixNanos::from(1_700_000_000_000_000_000u64),
    ));

    // Pre-submission intent persists (1 write)
    db.add_order(&order, None).unwrap();
    assert_eq!(db.write_count(), 1);

    // Hot-path updates MUST perform ZERO SQLite writes (Invariant #2)
    let init_evt = OrderEventAny::Initialized(order.init_event().clone());
    db.update_order(&init_evt).unwrap();
    let quote = QuoteTick::new(
        inst_id,
        Price::from("49999.0"),
        Price::from("50001.0"),
        Quantity::from("1.0000"),
        Quantity::from("1.0000"),
        UnixNanos::from(1u64),
        UnixNanos::from(1u64),
    );
    db.add_quote(&quote).unwrap();
    let account = AccountAny::Margin(MarginAccount::new(
        AccountState::new(
            account_id,
            AccountType::Margin,
            vec![AccountBalance::new(
                Money::new(100_000.0, Currency::USDC()),
                Money::new(0.0, Currency::USDC()),
                Money::new(100_000.0, Currency::USDC()),
            )],
            vec![],
            true,
            UUID4::new(),
            UnixNanos::from(1u64),
            UnixNanos::from(1u64),
            Some(Currency::USDC()),
        ),
        true,
    ));
    db.add_account(&account).unwrap();
    db.update_account(&account).unwrap();
    assert_eq!(
        db.write_count(),
        1,
        "Hot-path updates must never write to SQLite"
    );

    // Reopen database (simulating restart) and verify order intent reloads
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let reopened = VeloIntentDatabase::open(&db_path, account_id).unwrap();
    let loaded = rt.block_on(reopened.load_orders()).unwrap();
    assert!(loaded.contains_key(&cid));
    assert_eq!(reopened.list_order_intents().unwrap().len(), 1);

    // Terminal cleanup deletes intent (1 write on reopened handle)
    reopened.delete_order(&cid).unwrap();
    assert_eq!(reopened.list_order_intents().unwrap().len(), 0);
}

fn check_cancel_all_reports_confirmed_rejected_unknown_and_unsent_orders() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            dir.path().join("intents.db"),
            None,
            None,
        );
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;

            let order = parse_command("limit buy 0.1 at 49000").unwrap();
            let mut placed = Vec::new();
            for _ in 0..2 {
                let result = ctx
                    .execute_manual_command(&order, Some("BTC"))
                    .await
                    .unwrap();
                let Some(ExchangeResult::Order(report)) = result.exchange else {
                    panic!("expected accepted limit order");
                };
                placed.push(report);
            }
            let rejected = &placed[1];
            state.reject_cancel_oid.store(
                rejected.venue_order_id.as_str().parse().unwrap(),
                Ordering::Relaxed,
            );

            let cancel = parse_command("cancel all for BTC").unwrap();
            let result = ctx
                .execute_manual_command(&cancel, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::CancelBatch(batch)) = result.exchange else {
                panic!("expected cancel batch");
            };
            assert_eq!(
                (
                    batch.canceled,
                    batch.rejected,
                    batch.unknown,
                    batch.not_sent
                ),
                (1, 1, 0, 0),
                "{batch:?}"
            );
            assert!(batch.items.iter().any(|item| {
                item.order_id == rejected.client_order_id.unwrap().as_str()
                    && item.status == CancelBatchStatus::Rejected
                    && item.message.as_deref() == Some("mock cancel rejection")
            }));

            let query = parse_command("query orders").unwrap();
            let result = ctx
                .execute_manual_command(&query, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::Orders(open_orders)) = result.exchange else {
                panic!("expected open orders");
            };
            assert_eq!(open_orders.len(), 1, "{open_orders:?}");
            assert_eq!(open_orders[0].venue_order_id, rejected.venue_order_id);

            state.hold_cancel_reply.store(true, Ordering::Relaxed);
            let (result, ()) = tokio::join!(ctx.execute_manual_command(&cancel, Some("BTC")), async {
                timeout(Duration::from_secs(3), state.cancel_reply_ready.notified()).await.unwrap();
                let now = get_atomic_clock_realtime().get_time_ns();
                ctx.exec_engine.borrow_mut().reconcile_fill_report(&FillReport::new(
                    rejected.account_id,
                    rejected.instrument_id,
                    rejected.venue_order_id,
                    TradeId::from("cancel-race-full-fill"),
                    OrderSide::Buy,
                    rejected.quantity,
                    Price::from("49000.00"),
                    Money::new(0.0, Currency::USDC()),
                    LiquiditySide::Maker,
                    rejected.client_order_id,
                    None,
                    now,
                    now,
                    None,
                ));
                let status = parse_command(&format!("query order {}", rejected.venue_order_id)).unwrap();
                let result = ctx.execute_manual_command(&status, Some("BTC")).await.unwrap();
                assert!(matches!(result.exchange, Some(ExchangeResult::OrderStatus(Some(report))) if report.order_status == OrderStatus::Filled));
                state.open_orders.lock().unwrap().retain(|order| order.oid != state.reject_cancel_oid.load(Ordering::Relaxed));
                state.hold_cancel_reply.store(false, Ordering::Relaxed);
                state.send_cancel_reply.notify_one();
            });
            let Some(ExchangeResult::CancelBatch(batch)) = result.unwrap().exchange else {
                panic!("expected cancel batch after a concurrent fill");
            };
            assert_eq!((batch.canceled, batch.rejected, batch.unknown, batch.not_sent), (0, 1, 0, 0), "{batch:?}");
            assert!(batch.items[0].message.as_deref().is_some_and(|reason| reason.contains("filled")), "{batch:?}");

            for (status, message) in [
                (OrderStatus::Rejected, "mock stop trigger rejected"),
                (OrderStatus::Expired, "Order expired before cancellation was confirmed"),
            ] {
                check_cancel_all_after_terminal_event(&ctx, &state, status, message).await;
            }

            let result = ctx.execute_manual_command(&order, Some("BTC")).await.unwrap();
            let Some(ExchangeResult::Order(placed)) = result.exchange else {
                panic!("expected another accepted limit order");
            };
            state.reject_cancel_oid.store(0, Ordering::Relaxed);

            state.omit_cancel_update_oid.store(
                placed.venue_order_id.as_str().parse().unwrap(),
                Ordering::Relaxed,
            );
            let result = ctx
                .execute_manual_command(&cancel, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::CancelBatch(batch)) = result.exchange else {
                panic!("expected cancel batch with missing order update");
            };
            assert_eq!(
                (
                    batch.canceled,
                    batch.rejected,
                    batch.unknown,
                    batch.not_sent
                ),
                (0, 0, 1, 0),
                "{batch:?}"
            );
            assert!(state.open_orders.lock().unwrap().is_empty());

            let before_disconnect = state.actions().len();
            state.trigger_ws_disconnect();
            timeout(Duration::from_secs(5), async {
                while ctx.connection_gate.as_ref().unwrap().state().ready {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            let result = ctx
                .execute_manual_command(&cancel, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::CancelBatch(batch)) = result.exchange else {
                panic!("expected cancel batch after disconnect");
            };
            assert_eq!(
                (
                    batch.canceled,
                    batch.rejected,
                    batch.unknown,
                    batch.not_sent
                ),
                (0, 0, 0, 1),
                "{batch:?}"
            );
            assert_eq!(state.actions().len(), before_disconnect);
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

async fn check_cancel_all_after_terminal_event(
    ctx: &LiveNodeContext,
    state: &MockVenueState,
    status: OrderStatus,
    expected_reason: &str,
) {
    let command = parse_command("stop buy 0.1 at 52000 limit 52100").unwrap();
    let result = ctx
        .execute_manual_command(&command, Some("BTC"))
        .await
        .unwrap();
    let Some(ExchangeResult::Order(placed)) = result.exchange else {
        panic!("expected an accepted stop limit");
    };
    let cid = placed.client_order_id.unwrap();
    let oid = placed.venue_order_id.as_str().parse().unwrap();
    let strategy_id = StrategyId::from(MANUAL_DESK_STRATEGY_ID);
    let query = parse_command(&format!("query order {}", placed.venue_order_id)).unwrap();
    let wait_for_status = async |expected| {
        timeout(Duration::from_secs(3), async {
            loop {
                let result = ctx.execute_manual_command(&query, Some("BTC")).await.unwrap();
                if matches!(result.exchange, Some(ExchangeResult::OrderStatus(Some(report))) if report.order_status == expected) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }).await.unwrap_or_else(|_| panic!("order did not reach {expected}"));
    };

    state.reject_cancel_oid.store(oid, Ordering::Relaxed);
    state.hold_cancel_reply.store(true, Ordering::Relaxed);
    let cancel = parse_command("cancel all for BTC").unwrap();
    let response = ctx.execute_manual_command(&cancel, Some("BTC"));
    tokio::pin!(response);
    tokio::select! {
        result = &mut response => panic!("unexpected reply before venue request: {result:?}"),
        ready = timeout(Duration::from_secs(3), state.cancel_reply_ready.notified()) => ready.unwrap(),
    }

    let sender = get_exec_event_sender();
    let now = get_atomic_clock_realtime().get_time_ns();
    if status == OrderStatus::Rejected {
        let mut unrelated = OrderCancelDenied::new(
            ctx.trader_id,
            strategy_id,
            placed.instrument_id,
            cid,
            "unrelated cancel".into(),
            UUID4::new(),
            now,
            now,
            Some(placed.venue_order_id),
            Some(placed.account_id),
        );
        unrelated.causation_id = Some(UUID4::new());
        sender
            .send(ExecutionEvent::Order(OrderEventAny::CancelDenied(
                unrelated,
            )))
            .unwrap();
        sender
            .send(ExecutionEvent::Order(OrderEventAny::Triggered(
                OrderTriggered::new(
                    ctx.trader_id,
                    strategy_id,
                    placed.instrument_id,
                    cid,
                    UUID4::new(),
                    now,
                    now,
                    false,
                    Some(placed.venue_order_id),
                    Some(placed.account_id),
                ),
            )))
            .unwrap();
        tokio::select! {
            biased;
            result = &mut response => panic!("unexpected reply while order was still live: {result:?}"),
            () = wait_for_status(OrderStatus::Triggered) => {},
        }
    }

    let now = get_atomic_clock_realtime().get_time_ns();
    let event = if status == OrderStatus::Rejected {
        OrderEventAny::Rejected(OrderRejected::new(
            ctx.trader_id,
            strategy_id,
            placed.instrument_id,
            cid,
            placed.account_id,
            expected_reason.into(),
            UUID4::new(),
            now,
            now,
            false,
            false,
        ))
    } else {
        OrderEventAny::Expired(OrderExpired::new(
            ctx.trader_id,
            strategy_id,
            placed.instrument_id,
            cid,
            UUID4::new(),
            now,
            now,
            false,
            Some(placed.venue_order_id),
            Some(placed.account_id),
        ))
    };
    sender.send(ExecutionEvent::Order(event)).unwrap();
    wait_for_status(status).await;
    state
        .open_orders
        .lock()
        .unwrap()
        .retain(|order| order.oid != oid);
    state.hold_cancel_reply.store(false, Ordering::Relaxed);
    state.send_cancel_reply.notify_one();

    let Some(ExchangeResult::CancelBatch(batch)) = response.await.unwrap().exchange else {
        panic!("expected a cancel batch after the terminal order event");
    };
    assert_eq!(
        (
            batch.canceled,
            batch.rejected,
            batch.unknown,
            batch.not_sent
        ),
        (0, 1, 0, 0),
        "{batch:?}"
    );
    assert_eq!(batch.items.len(), 1);
    assert_eq!(batch.items[0].order_id, cid.as_str());
    assert_eq!(batch.items[0].status, CancelBatchStatus::Rejected);
    assert_eq!(batch.items[0].message.as_deref(), Some(expected_reason));
}

fn check_amend_size_targets_leaves_after_partial_fill() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            dir.path().join("intents.db"),
            None,
            None,
        );
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;
            let instrument = ctx.resolve_instrument("BTC").unwrap();
            let strategy_id = StrategyId::from("VELO-AMEND-002");
            let (market_tx, _market_rx) = mpsc::channel(1);
            let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
            ctx.attach_strategy(VeloStrategyBridge::new_live(
                strategy_id,
                BridgeSubscriptions {
                    instrument_id: instrument.id(),
                    quotes: false,
                    trades: false,
                    book_deltas: false,
                    bar_types: Vec::new(),
                },
                market_tx,
                exec_tx,
                BridgeLiveWaiters::new(),
                ctx.risk_gate(),
                ctx.intent_db(),
                BridgeTelemetry::default(),
            ))
            .unwrap();
            let execute = async |command: &velo_command::dsl::CompiledCommand, strategy| {
                if strategy {
                    ctx.execute_strategy_command(strategy_id, command, &instrument)
                        .await
                } else {
                    ctx.execute_manual_command(command, Some("BTC")).await
                }
            };
            let order = parse_command("limit buy 0.1 at 49000").unwrap();
            for strategy in [false, true] {
                let result = execute(&order, strategy).await.unwrap();
                let Some(ExchangeResult::Order(placed)) = result.exchange else {
                    panic!("expected accepted limit order");
                };
                let now = get_atomic_clock_realtime().get_time_ns();
                let fill = FillReport::new(
                    placed.account_id,
                    placed.instrument_id,
                    placed.venue_order_id,
                    TradeId::from(format!("partial-amend-{}", placed.venue_order_id).as_str()),
                    OrderSide::Buy,
                    Quantity::from("0.0300"),
                    Price::from("49000.00"),
                    Money::new(0.0, Currency::USDC()),
                    LiquiditySide::Maker,
                    placed.client_order_id,
                    None,
                    now,
                    now,
                    None,
                );
                ctx.exec_engine.borrow_mut().reconcile_fill_report(&fill);
                let query =
                    parse_command(&format!("query order {}", placed.venue_order_id)).unwrap();
                let result = ctx
                    .execute_manual_command(&query, Some("BTC"))
                    .await
                    .unwrap();
                let Some(ExchangeResult::OrderStatus(Some(partial))) = result.exchange else {
                    panic!("expected partially filled limit order");
                };
                assert_eq!(partial.order_status, OrderStatus::PartiallyFilled);
                assert_eq!(partial.filled_qty, Quantity::from("0.0300"));

                let order_id = if strategy {
                    placed.client_order_id.unwrap().to_string()
                } else {
                    placed.venue_order_id.to_string()
                };
                for (change, expected_size) in [("size 0.05", "0.05"), ("at 48000", "0.07")] {
                    let amend = parse_command(&format!("amend {order_id} {change}")).unwrap();
                    let error = execute(&amend, strategy).await.unwrap_err();
                    assert_eq!(
                        error.code,
                        if strategy {
                            "modify_rejected"
                        } else {
                            "amend_rejected"
                        },
                        "{error:?}"
                    );
                    let actions = state.actions();
                    let wire = actions
                        .iter()
                        .rev()
                        .find(|action| action["type"] == "modify")
                        .unwrap();
                    assert_eq!(wire["order"]["s"], expected_size, "{wire}");
                }
            }
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

fn check_cancel_all_splits_101_orders_across_native_requests() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            dir.path().join("intents.db"),
            None,
            None,
        );
        let host = LiveNodeHost::build(&VenueRegistry::with_defaults(), cfg).unwrap();
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;
            let order = parse_command("limit buy 0.001 at 49000").unwrap();
            let mut placed = std::collections::HashSet::new();
            for index in 0..101 {
                if index == 100 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                let result = ctx
                    .execute_manual_command(&order, Some("BTC"))
                    .await
                    .unwrap();
                let Some(ExchangeResult::Order(report)) = result.exchange else {
                    panic!("expected an accepted order");
                };
                assert!(placed.insert(report.client_order_id.unwrap().to_string()));
            }

            let cancel = parse_command("cancel all for BTC").unwrap();
            let result = ctx
                .execute_manual_command(&cancel, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::CancelBatch(batch)) = result.exchange else {
                panic!("expected cancel batch");
            };
            assert_eq!(
                (
                    batch.canceled,
                    batch.rejected,
                    batch.unknown,
                    batch.not_sent
                ),
                (101, 0, 0, 0)
            );
            assert_eq!(batch.items.len(), 101);
            for item in batch.items {
                assert_eq!(item.status, CancelBatchStatus::Canceled);
                assert!(placed.remove(&item.order_id));
            }
            assert!(placed.is_empty());
            let mut sizes: Vec<_> = state
                .actions()
                .iter()
                .filter_map(|action| action["cancels"].as_array().map(Vec::len))
                .collect();
            sizes.sort_unstable();
            assert_eq!(sizes, [1, 100]);
            Ok(())
        })
        .await
        .unwrap();
        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn live_node_manual_desk_order_risk_halt_restart_and_disconnect_denial() {
    // Nautilus permits only one LiveNode at a time per test process.
    check_cancel_all_splits_101_orders_across_native_requests();
    check_cancel_all_reports_confirmed_rejected_unknown_and_unsent_orders();
    check_amend_size_targets_leaves_after_partial_fill();

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join(".velo-testnet.sqlite3");
    let db_path_session1 = db_path.clone();

    run_isolated_local_test(move || async move {
        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path_session1,
            Some(Decimal::from(10_000)),
            Some(Decimal::from(15_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        let state_for_test = Arc::clone(&state);
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;

            // 1. Query balance & risk from LiveNode Cache
            let bal_cmd = parse_command("query balance").unwrap();
            let bal_res = ctx.execute_manual_command(&bal_cmd, Some("BTC")).await.unwrap();
            assert!(matches!(bal_res.exchange, Some(ExchangeResult::Account(_))));

            // 2. Risk admission gate rejects oversized order (> max_order_notional = 10,000)
            let big_cmd = parse_command("limit buy 0.5 at 50000").unwrap();
            let err = ctx
                .execute_manual_command(&big_cmd, Some("BTC"))
                .await
                .unwrap_err();
            assert_eq!(err.code, "risk_order_limit");

            // 3. Valid limit order submits through VeloManualDesk -> RiskEngine -> HyperliquidExecutionClient -> Mock WS
            let limit_cmd = parse_command("limit buy 0.1 at 49000").unwrap();
            let limit_res = ctx
                .execute_manual_command(&limit_cmd, Some("BTC"))
                .await
                .unwrap();
            assert!(
                matches!(limit_res.exchange, Some(ExchangeResult::Order(_))),
                "Expected accepted OrderStatusReport, got {:?}",
                limit_res.exchange
            );

            // 3b. TrailingStopMarket goes through standard TradingCommand -> HyperliquidExchangeAction::TrailingStop (D2)
            let trail_cmd = parse_command("trailing sell 0.05 by 2% reduce").unwrap();
            let trail_res = ctx
                .execute_manual_command(&trail_cmd, Some("BTC"))
                .await
                .unwrap();
            assert!(
                matches!(trail_res.exchange, Some(ExchangeResult::Order(_))),
                "Expected accepted TrailingStop OrderStatusReport, got {:?}",
                trail_res.exchange
            );

            // 4. VenueExtension (`leverage 10`) shares the exact same WS connection
            let lev_cmd = parse_command("leverage 10").unwrap();
            let lev_res = ctx
                .execute_manual_command(&lev_cmd, Some("BTC"))
                .await
                .unwrap();
            assert!(matches!(
                lev_res.exchange,
                Some(ExchangeResult::MarginSettingsChange(_))
            ));
            assert_eq!(state_for_test.leverage.load(Ordering::Relaxed), 10);

            // 5. VenueExtension (`twap buy 0.05 over 5`) shares the exact same WS connection + persists native attempt
            let twap_cmd = parse_command("twap buy 0.05 over 5").unwrap();
            let twap_res = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .unwrap();
            assert!(matches!(
                twap_res.exchange,
                Some(ExchangeResult::TwapPlaced(_))
            ));

            // 6. Halt persists paused=true, flips opening_gate, sets RiskEngine::TradingState::Reducing
            let halt_cmd = parse_command("halt").unwrap();
            let halt_res = ctx.execute_manual_command(&halt_cmd, Some("BTC")).await.unwrap();
            assert!(matches!(
                halt_res.exchange,
                Some(ExchangeResult::RiskStatus(ref s)) if s.paused
            ));
            assert_eq!(
                ctx.risk_engine.borrow().trading_state(),
                TradingState::Reducing
            );

            // Opening order is denied while halted
            let blocked_cmd = parse_command("limit buy 0.05 at 48500").unwrap();
            let err = ctx
                .execute_manual_command(&blocked_cmd, Some("BTC"))
                .await
                .unwrap_err();
            assert_eq!(err.code, "risk_paused");

            // Reduce-only order is STILL allowed while halted!
            let ro_cmd = parse_command("limit sell 0.05 at 52000 reduce").unwrap();
            let ro_res = ctx
                .execute_manual_command(&ro_cmd, Some("BTC"))
                .await
                .unwrap();
            assert!(matches!(ro_res.exchange, Some(ExchangeResult::Order(_))));

            // Resume restores Active trading state
            let resume_cmd = parse_command("resume").unwrap();
            ctx.execute_manual_command(&resume_cmd, Some("BTC")).await.unwrap();
            assert_eq!(
                ctx.risk_engine.borrow().trading_state(),
                TradingState::Active
            );

            // 7. Disconnect immediately denies orders (Invariant #1) — NEVER queues!
            let actions_before_drop = state_for_test.actions().len();
            state_for_test.trigger_ws_disconnect();
            // Wait until connection_gate observes the disconnect
            timeout(Duration::from_secs(5), async {
                while ctx
                    .connection_gate
                    .as_ref()
                    .is_some_and(|g| g.state().ready)
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("connection_gate should close on WS disconnect");

            let disc_cmd = parse_command("limit buy 0.05 at 48000").unwrap();
            let disc_err = ctx
                .execute_manual_command(&disc_cmd, Some("BTC"))
                .await
                .unwrap_err();
            assert_eq!(
                disc_err.code, "execution_disconnected",
                "Expected immediate execution_disconnected denial, got {disc_err:?}"
            );
            assert_eq!(
                state_for_test.actions().len(),
                actions_before_drop,
                "Disconnected order must never be sent to venue"
            );

            // Halt again before stopping so we can verify pause persistence across restart
            ctx.execute_manual_command(&halt_cmd, Some("BTC")).await.unwrap();

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });

    // Phase 2 restart verification on a fresh thread/LiveNodeHost with the SAME SQLite DB!
    let db_path_restart = db_path.clone();
    run_isolated_local_test(move || async move {
        let state2 = MockVenueState::new();
        let (http_addr2, http_task2) = spawn_mock_http_server(Arc::clone(&state2)).await;
        let (ws_addr2, ws_task2) = spawn_mock_ws_server(Arc::clone(&state2)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg2 = make_live_config(http_addr2, ws_addr2, db_path_restart, None, None);
        let host2 = LiveNodeHost::build(&registry, cfg2).unwrap();

        host2
            .run_hosted(|ctx| async move {
                wait_until_running(&ctx).await;

                // Persisted paused=true MUST survive restart!
                assert!(ctx.risk_gate.status().paused);
                assert_eq!(
                    ctx.risk_engine.borrow().trading_state(),
                    TradingState::Reducing
                );

                // Persisted pre-submission intents loaded into Cache during prepare_cache()
                assert!(
                    !ctx.cache
                        .borrow()
                        .orders(None, None, None, None, None)
                        .is_empty(),
                    "Persisted pre-submission order intents should be loaded across restart"
                );

                // Opening order MUST still be blocked after restart until explicit resume
                let blocked = parse_command("limit buy 0.05 at 48500").unwrap();
                let err = ctx
                    .execute_manual_command(&blocked, Some("BTC"))
                    .await
                    .unwrap_err();
                assert_eq!(err.code, "risk_paused");

                Ok(())
            })
            .await
            .unwrap();

        http_task2.abort();
        ws_task2.abort();
    });
}
