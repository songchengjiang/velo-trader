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
use velo_engine::{
    VeloIntentDatabase,
    backtest_host::{BacktestHostHandle, BacktestRunConfig, BacktestRunMode},
    risk_gate::RiskAdmissionGate,
};
use velo_venues::{VenueCredentials, VenueEnvironment, VenueLiveOptions, VenueRegistry};
use velod::{
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost, LiveNodeHostConfig},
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
    mid_cancel_partial_fill_qty: Mutex<Option<Decimal>>,
    current_bid_ask: Mutex<(String, String)>,
}

impl MockVenueState {
    fn new(bid: &str, ask: &str) -> Arc<Self> {
        Arc::new(Self {
            next_oid: AtomicU64::new(92_000),
            next_tid: AtomicU64::new(600_000),
            open_orders: Mutex::new(Vec::new()),
            positions: Mutex::new(BTreeMap::new()),
            received_actions: Mutex::new(Vec::new()),
            mid_cancel_partial_fill_qty: Mutex::new(None),
            current_bid_ask: Mutex::new((bid.to_owned(), ask.to_owned())),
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
                        "time": 1_700_000_000_000u64,
                        "levels": [
                            [{ "px": bid, "sz": "5.0", "n": 1 }],
                            [{ "px": ask, "sz": "5.0", "n": 1 }]
                        ]
                    }),
                    "clearinghouseState" => {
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
                                    "timestamp": 1_700_000_000_000u64,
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
                    "historicalOrders" | "userFills" | "userFillsByTime" | "userFunding"
                    | "twapHistory" => {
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

                            let mut ws_pushes: Vec<Value> = Vec::new();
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
                                            ws_pushes.push(json!({
                                                "channel": "userEvents",
                                                "data": { "fills": [fill_obj] }
                                            }));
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
        let handle = BacktestHostHandle::spawn(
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

            let next_quote = QuoteTick::new(
                btc_id,
                Price::from("50080.0"),
                Price::from("50082.0"),
                Quantity::from("5.0000"),
                Quantity::from("5.0000"),
                UnixNanos::from(1_700_000_001_000_000_000u64),
                UnixNanos::from(1_700_000_001_000_000_000u64),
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
            let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();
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
            let row = velo_engine::smart_order_planner::parent_to_persisted(&parent).unwrap();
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
            let db = VeloIntentDatabase::open(&db_path, account_id).unwrap();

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
                &velo_engine::smart_order_planner::parent_to_persisted(&chase).unwrap(),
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
                &velo_engine::smart_order_planner::parent_to_persisted(&twap_no_px).unwrap(),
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
            timeout(Duration::from_secs(5), async {
                while ctx.risk_gate.needs_account_twap_reconcile() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("startup TWAP reconciliation did not complete");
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
