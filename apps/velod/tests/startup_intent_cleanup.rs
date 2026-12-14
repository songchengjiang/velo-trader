//! Independent end-to-end loopback regression tests for startup recovery cleanup of
//! authoritatively terminal persisted `order_intents` rows.
//!
//! Strictly offline & loopback-only (`127.0.0.1`), synthetic credentials/fixtures only,
//! zero external network calls, zero schema modifications.

use std::{
    net::SocketAddr,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use nautilus_common::cache::database::CacheDatabaseAdapter;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, OrderStatus, TimeInForce, TradingState},
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, Symbol, TraderId, Venue},
    orders::{LimitOrder, Order, OrderAny},
    types::{Price, Quantity},
};
use rusqlite::{Connection, OpenFlags};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    runtime::Builder,
    task::LocalSet,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_command::protocol::RecoveryState;
use velo_venues::{VenueCredentials, VenueEnvironment, VenueLiveOptions, VenueRegistry};
use velod::{
    intent_db::{VeloIntentDatabase, deterministic_cloid_hex},
    live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost, LiveNodeHostConfig},
    risk_gate::ProposedRiskOrder,
};

const TEST_ACCOUNT_ID: &str = "HYPERLIQUID-001";
const TEST_ACCOUNT_ADDR: &str = "0x0000000000000000000000000000000000000001";
const TEST_PRIVATE_KEY: &str = "0x0000000000000000000000000000000000000000000000000000000000000001";

#[derive(Default)]
struct MockVenueState {
    open_orders: Mutex<Vec<Value>>,
    historical_orders: Mutex<Vec<Value>>,
    user_fills: Mutex<Vec<Value>>,
    position_szi: Mutex<String>,
    order_submit_count: AtomicUsize,
}

impl MockVenueState {
    fn new(position_szi: &str) -> Self {
        Self {
            open_orders: Mutex::new(Vec::new()),
            historical_orders: Mutex::new(Vec::new()),
            user_fills: Mutex::new(Vec::new()),
            position_szi: Mutex::new(position_szi.to_owned()),
            order_submit_count: AtomicUsize::new(0),
        }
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
                let mut chunk = [0u8; 2048];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let Ok(n) = stream.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        let end = pos + 4;
                        header_end = Some(end);
                        let headers = String::from_utf8_lossy(&buf[..end]);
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
                let req_line = String::from_utf8_lossy(&buf[..end])
                    .lines()
                    .next()
                    .unwrap_or("")
                    .to_owned();
                if req_line.contains("/exchange") {
                    state.order_submit_count.fetch_add(1, Ordering::SeqCst);
                }

                let body_bytes = &buf[end..buf.len().min(end + content_len)];
                let req_json: Value = serde_json::from_slice(body_bytes).unwrap_or(Value::Null);
                let req_type = req_json.get("type").and_then(Value::as_str).unwrap_or("");

                let resp_json = match req_type {
                    "allPerpMetas" => json!([{
                        "universe": [
                            { "name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false }
                        ]
                    }]),
                    "meta" => json!({
                        "universe": [
                            { "name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false }
                        ]
                    }),
                    "metaAndAssetCtxs" => json!([
                        {
                            "universe": [
                                { "name": "BTC", "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false }
                            ]
                        },
                        [{
                            "funding": "0.0001",
                            "openInterest": "1000.0",
                            "prevDayPx": "50000.0",
                            "dayNtlVlm": "10000000.0",
                            "premium": "0.0001",
                            "oraclePx": "50000.0",
                            "markPx": "50000.0",
                            "midPx": "50000.0",
                            "impactPxs": ["49999.0", "50001.0"]
                        }]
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
                        let asset_positions = if szi != "0" && szi != "0.0" {
                            json!([{
                                "type": "oneWay",
                                "position": {
                                    "coin": "BTC",
                                    "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                    "entryPx": "50000.0",
                                    "leverage": { "type": "cross", "value": 10 },
                                    "liquidationPx": "25000.0",
                                    "marginUsed": "500.0",
                                    "maxLeverage": 50,
                                    "positionValue": "1128.5",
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
                        Value::Array(state.open_orders.lock().unwrap().clone())
                    }
                    "historicalOrders" => {
                        Value::Array(state.historical_orders.lock().unwrap().clone())
                    }
                    "userFills" => Value::Array(state.user_fills.lock().unwrap().clone()),
                    "spotClearinghouseState" => json!({ "balances": [] }),
                    "userAbstraction" => json!("disabled"),
                    "userFillsByTime" | "userFunding" | "twapHistory" => json!([]),
                    "orderStatus" => json!({ "status": "unknownOid" }),
                    "l2Book" => json!({
                        "coin": "BTC",
                        "time": std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_millis() as u64,
                        "levels": [
                            [{ "px": "49999.0", "sz": "2.0", "n": 1 }],
                            [{ "px": "50001.0", "sz": "2.0", "n": 1 }]
                        ]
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
                    match val.get("method").and_then(Value::as_str).unwrap_or("") {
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
                        }
                        "post" => {
                            let action_type = val
                                .pointer("/request/payload/action/type")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            if action_type == "order" {
                                state.order_submit_count.fetch_add(1, Ordering::SeqCst);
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

fn btc_instrument_id() -> InstrumentId {
    InstrumentId::new(Symbol::from("BTC-USD-PERP"), Venue::from("HYPERLIQUID"))
}

fn make_limit_order(
    cid: &str,
    side: OrderSide,
    qty: &str,
    px: &str,
    tif: TimeInForce,
    reduce_only: bool,
) -> OrderAny {
    OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-S6"),
        StrategyId::from("VELO-MANUAL-001"),
        btc_instrument_id(),
        ClientOrderId::from(cid),
        side,
        Quantity::from(qty),
        Price::from(px),
        tif,
        None,
        false,
        reduce_only,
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
    ))
}

fn build_host_config(
    http_addr: SocketAddr,
    ws_addr: SocketAddr,
    db_path: &Path,
) -> LiveNodeHostConfig {
    let live_options = VenueLiveOptions {
        environment: VenueEnvironment::Testnet,
        connect_execution: true,
        account_id: Some(AccountId::from(TEST_ACCOUNT_ID)),
        base_url_http: Some(format!("http://{http_addr}/info")),
        base_url_exchange: Some(format!("http://{http_addr}/exchange")),
        base_url_ws: Some(format!("ws://{ws_addr}/ws")),
        auto_open_recovery_on_connect: false,
        ..VenueLiveOptions::default()
    };

    LiveNodeHostConfig {
        trader_id: TraderId::from("TRADER-S6"),
        venue: Venue::from("HYPERLIQUID"),
        venue_env: VenueEnvironment::Testnet,
        account_id: AccountId::from(TEST_ACCOUNT_ID),
        live_options,
        credentials: Some(VenueCredentials {
            api_key: None,
            api_secret: TEST_PRIVATE_KEY.to_owned(),
            account_address: Some(TEST_ACCOUNT_ADDR.to_owned()),
            vault_address: None,
        }),
        intent_db_path: Some(db_path.to_path_buf()),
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
    }
}

fn count_sqlite_order_intents_readonly(db_path: &Path) -> i64 {
    let conn = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    conn.query_row(
        "SELECT COUNT(*) FROM order_intents WHERE account_id = ?1",
        [TEST_ACCOUNT_ID],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn startup_recovery_cleans_terminal_partial_fill_ioc_and_stays_clean_across_restart() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();

    rt.block_on(local.run_until(async {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("s6_positive.sqlite");
        let account_id = AccountId::from(TEST_ACCOUNT_ID);

        // Seed pre-crash persisted reduce-only IOC order (0.01000 BTC).
        let cid = ClientOrderId::from("VELO-S6-REDUCE-IOC-1");
        let cloid = deterministic_cloid_hex(cid);
        {
            let db = VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id)
                .unwrap();
            let order = make_limit_order(
                cid.as_str(),
                OrderSide::Sell,
                "0.01000",
                "49900.0",
                TimeInForce::Ioc,
                true,
            );
            db.add_order(&order, None).unwrap();
            db.flush_writes().unwrap();
            assert_eq!(db.list_order_intents().unwrap().len(), 1);
        }
        assert_eq!(count_sqlite_order_intents_readonly(&db_path), 1);

        // Venue authoritatively reflects partial fill (0.00743 BTC) + canceled remainder (0.00257 BTC)
        // and reconciled net long position 0.02257 BTC (from 0.03000 - 0.00743).
        let venue = Arc::new(MockVenueState::new("0.02257"));
        venue.historical_orders.lock().unwrap().push(json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": "49900.0",
                "sz": "0.00257",
                "oid": 10000u64,
                "timestamp": 1_700_000_000_500u64,
                "origSz": "0.01000",
                "cloid": cloid,
                "orderType": "Limit",
                "tif": "Ioc",
                "reduceOnly": true,
                "isTrigger": false,
                "isPositionTpsl": false,
                "triggerPx": "0.0",
                "triggerCondition": "N/A",
                "children": []
            },
            "status": "canceled",
            "statusTimestamp": 1_700_000_000_600u64
        }));
        venue.user_fills.lock().unwrap().push(json!({
            "coin": "BTC",
            "px": "50000.0",
            "sz": "0.00743",
            "side": "A",
            "time": 1_700_000_000_550u64,
            "startPosition": "0.03000",
            "dir": "Close Long",
            "closedPnl": "0.0",
            "hash": "0xabc10000",
            "oid": 10000u64,
            "crossed": true,
            "fee": "0.18575",
            "tid": 90001u64,
            "feeToken": "USDC",
            "cloid": cloid
        }));

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&venue)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&venue)).await;
        let registry = VenueRegistry::with_defaults();

        // Restart 1: startup reconciliation applies terminal Canceled + 0.00743 fill BEFORE trader
        // Running; startup cleanup MUST delete the verified row via awaited FIFO commit BEFORE
        // wait_until_ready completes.
        let host1 = LiveNodeHost::build(&registry, build_host_config(http_addr, ws_addr, &db_path))
            .unwrap();
        let (ctx1, mut hosted1) = host1.spawn_hosted(None);
        hosted1
            .wait_until_ready(&ctx1, Duration::from_secs(15))
            .await
            .unwrap();

        let status1 = ctx1.recovery_status();
        assert_eq!(status1.state, RecoveryState::Ready);
        assert_eq!(status1.pending_count, 0);
        assert_eq!(status1.last_error, None);
        assert_eq!(ctx1.pending_orders().total, 0);
        assert!(ctx1.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(count_sqlite_order_intents_readonly(&db_path), 0);
        assert_eq!(venue.order_submit_count.load(Ordering::SeqCst), 0);

        {
            let cache = ctx1.cache.borrow();
            let order = cache.order(&cid).expect("reconciled order in cache");
            assert_eq!(order.status(), OrderStatus::Canceled);
            assert_eq!(
                order.filled_qty().as_decimal(),
                Decimal::from_str_exact("0.00743").unwrap()
            );
            assert_eq!(
                order.venue_order_id().map(|id| id.to_string()),
                Some("10000".to_owned())
            );
        }

        hosted1.stop_and_dispose().await.unwrap();
        drop(ctx1);

        // Restart 2: idempotency — second restart on the same DB + venue stays clean with 0 sends.
        let host2 = LiveNodeHost::build(&registry, build_host_config(http_addr, ws_addr, &db_path))
            .unwrap();
        let (ctx2, mut hosted2) = host2.spawn_hosted(None);
        hosted2
            .wait_until_ready(&ctx2, Duration::from_secs(15))
            .await
            .unwrap();

        let status2 = ctx2.recovery_status();
        assert_eq!(status2.state, RecoveryState::Ready);
        assert_eq!(status2.pending_count, 0);
        assert_eq!(status2.last_error, None);
        assert_eq!(ctx2.pending_orders().total, 0);
        assert_eq!(count_sqlite_order_intents_readonly(&db_path), 0);
        assert_eq!(venue.order_submit_count.load(Ordering::SeqCst), 0);

        hosted2.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    }));
}

#[test]
fn startup_recovery_retains_open_missing_mismatched_and_incomplete_fill_rows() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();

    rt.block_on(local.run_until(async {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("s6_negative_retain.sqlite");
        let account_id = AccountId::from(TEST_ACCOUNT_ID);

        let cid_open = ClientOrderId::from("VELO-S6-OPEN-GTC");
        let cloid_open = deterministic_cloid_hex(cid_open);
        let cid_missing = ClientOrderId::from("VELO-S6-MISSING-ABSENT");
        let cid_mismatched = ClientOrderId::from("VELO-S6-CLOID-MISMATCH");
        let cid_short_fills = ClientOrderId::from("VELO-S6-INCOMPLETE-FILLS");
        let cloid_short_fills = deterministic_cloid_hex(cid_short_fills);

        {
            let db = VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id)
                .unwrap();
            for order in [
                make_limit_order(
                    cid_open.as_str(),
                    OrderSide::Buy,
                    "0.01000",
                    "49000.0",
                    TimeInForce::Gtc,
                    false,
                ),
                make_limit_order(
                    cid_missing.as_str(),
                    OrderSide::Buy,
                    "0.01000",
                    "49100.0",
                    TimeInForce::Gtc,
                    false,
                ),
                make_limit_order(
                    cid_mismatched.as_str(),
                    OrderSide::Sell,
                    "0.01000",
                    "49900.0",
                    TimeInForce::Ioc,
                    true,
                ),
                make_limit_order(
                    cid_short_fills.as_str(),
                    OrderSide::Buy,
                    "0.01000",
                    "50000.0",
                    TimeInForce::Gtc,
                    false,
                ),
            ] {
                db.add_order(&order, None).unwrap();
            }
            db.flush_writes().unwrap();
            assert_eq!(db.list_order_intents().unwrap().len(), 4);
        }

        let venue = Arc::new(MockVenueState::new("0.00400"));
        // 1. Resting open order -> Accepted (non-terminal)
        venue.open_orders.lock().unwrap().push(json!({
            "coin": "BTC",
            "side": "B",
            "limitPx": "49000.0",
            "sz": "0.01000",
            "oid": 20001u64,
            "timestamp": 1_700_000_000_100u64,
            "origSz": "0.01000",
            "cloid": cloid_open,
            "orderType": "Limit",
            "tif": "Gtc",
            "isTrigger": false,
            "isPositionTpsl": false,
            "reduceOnly": false,
            "triggerPx": "0.0",
            "triggerCondition": "N/A",
            "children": []
        }));
        // 2. cid_missing: absent from openOrders, historicalOrders, and userFills.
        // 3. cid_mismatched: venue has terminal order with a DIFFERENT cloid.
        venue.historical_orders.lock().unwrap().push(json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": "49900.0",
                "sz": "0.0",
                "oid": 20003u64,
                "timestamp": 1_700_000_000_200u64,
                "origSz": "0.01000",
                "cloid": "0x0000000000000000000000000000beef",
                "orderType": "Limit",
                "tif": "Ioc",
                "reduceOnly": true,
                "isTrigger": false,
                "isPositionTpsl": false,
                "triggerPx": "0.0",
                "triggerCondition": "N/A",
                "children": []
            },
            "status": "filled",
            "statusTimestamp": 1_700_000_000_250u64
        }));
        // 4. cid_short_fills: venue reports Filled (0.01000) but userFills only reports 0.00400.
        venue.historical_orders.lock().unwrap().push(json!({
            "order": {
                "coin": "BTC",
                "side": "B",
                "limitPx": "50000.0",
                "sz": "0.0",
                "oid": 20004u64,
                "timestamp": 1_700_000_000_300u64,
                "origSz": "0.01000",
                "cloid": cloid_short_fills,
                "orderType": "Limit",
                "tif": "Gtc",
                "reduceOnly": false,
                "isTrigger": false,
                "isPositionTpsl": false,
                "triggerPx": "0.0",
                "triggerCondition": "N/A",
                "children": []
            },
            "status": "filled",
            "statusTimestamp": 1_700_000_000_350u64
        }));
        venue.user_fills.lock().unwrap().push(json!({
            "coin": "BTC",
            "px": "50000.0",
            "sz": "0.00400",
            "side": "B",
            "time": 1_700_000_000_320u64,
            "startPosition": "0.0",
            "dir": "Open Long",
            "closedPnl": "0.0",
            "hash": "0xabc20004",
            "oid": 20004u64,
            "crossed": true,
            "fee": "0.10",
            "tid": 90004u64,
            "feeToken": "USDC",
            "cloid": cloid_short_fills
        }));

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&venue)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&venue)).await;
        let registry = VenueRegistry::with_defaults();

        let host = LiveNodeHost::build(&registry, build_host_config(http_addr, ws_addr, &db_path))
            .unwrap();
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(15))
            .await
            .unwrap();

        let status = ctx.recovery_status();
        assert_eq!(status.state, RecoveryState::Ready);
        assert_eq!(status.pending_count, 4);
        assert_eq!(ctx.pending_orders().total, 4);
        assert_eq!(count_sqlite_order_intents_readonly(&db_path), 4);
        assert_eq!(venue.order_submit_count.load(Ordering::SeqCst), 0);

        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    }));
}

#[test]
fn startup_recovery_fifo_delete_failure_keeps_opening_gate_closed_with_diagnostics() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();

    rt.block_on(local.run_until(async {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("s6_fifo_delete_fail.sqlite");
        let account_id = AccountId::from(TEST_ACCOUNT_ID);

        let cid = ClientOrderId::from("VELO-S6-DELETE-FAIL-1");
        let cloid = deterministic_cloid_hex(cid);
        {
            let db = VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id)
                .unwrap();
            let order = make_limit_order(
                cid.as_str(),
                OrderSide::Sell,
                "0.01000",
                "49900.0",
                TimeInForce::Ioc,
                true,
            );
            db.add_order(&order, None).unwrap();
            db.flush_writes().unwrap();
        }
        // Fault-inject DELETE failure on order_intents before startup recovery runs.
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TRIGGER fail_startup_intent_delete
                 BEFORE DELETE ON order_intents
                 BEGIN
                     SELECT RAISE(ABORT, 'simulated_startup_delete_failure');
                 END;",
            )
            .unwrap();
        }

        let venue = Arc::new(MockVenueState::new("0.02257"));
        venue.historical_orders.lock().unwrap().push(json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": "49900.0",
                "sz": "0.00257",
                "oid": 30000u64,
                "timestamp": 1_700_000_000_500u64,
                "origSz": "0.01000",
                "cloid": cloid,
                "orderType": "Limit",
                "tif": "Ioc",
                "reduceOnly": true,
                "isTrigger": false,
                "isPositionTpsl": false,
                "triggerPx": "0.0",
                "triggerCondition": "N/A",
                "children": []
            },
            "status": "canceled",
            "statusTimestamp": 1_700_000_000_600u64
        }));
        venue.user_fills.lock().unwrap().push(json!({
            "coin": "BTC",
            "px": "50000.0",
            "sz": "0.00743",
            "side": "A",
            "time": 1_700_000_000_550u64,
            "startPosition": "0.03000",
            "dir": "Close Long",
            "closedPnl": "0.0",
            "hash": "0xabc30000",
            "oid": 30000u64,
            "crossed": true,
            "fee": "0.18575",
            "tid": 90030u64,
            "feeToken": "USDC",
            "cloid": cloid
        }));

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&venue)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&venue)).await;
        let registry = VenueRegistry::with_defaults();

        let host = LiveNodeHost::build(&registry, build_host_config(http_addr, ws_addr, &db_path))
            .unwrap();
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(15))
            .await
            .unwrap();

        let status = ctx.recovery_status();
        assert_eq!(status.state, RecoveryState::WaitingForReconciliation);
        assert_eq!(status.pending_count, 1);
        let err = status
            .last_error
            .as_deref()
            .expect("explicit diagnostic error");
        assert!(err.contains("Startup terminal order_intents cleanup failed"));
        assert!(err.contains("simulated_startup_delete_failure"));
        assert!(ctx.risk_gate.startup_intent_cleanup_blocked());
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert_eq!(
            ctx.risk_engine.borrow().trading_state(),
            TradingState::Reducing
        );
        assert_eq!(count_sqlite_order_intents_readonly(&db_path), 1);
        assert_eq!(venue.order_submit_count.load(Ordering::SeqCst), 0);

        // Opening orders fail closed while reduce-only remains admitted.
        {
            let cache = ctx.cache.borrow();
            let open_err = ctx
                .risk_gate
                .admit_with_leg_count(
                    &cache,
                    &[ProposedRiskOrder {
                        client_order_id: ClientOrderId::from("VELO-OPEN-BLOCKED"),
                        instrument_id: btc_instrument_id(),
                        reduce_only: false,
                        notional: Some(Decimal::from(100)),
                    }],
                    1,
                )
                .unwrap_err();
            assert_eq!(open_err.code, "reconciliation_required");
            ctx.risk_gate
                .admit_with_leg_count(
                    &cache,
                    &[ProposedRiskOrder {
                        client_order_id: ClientOrderId::from("VELO-REDUCE-ALLOWED"),
                        instrument_id: btc_instrument_id(),
                        reduce_only: true,
                        notional: Some(Decimal::from(100)),
                    }],
                    1,
                )
                .unwrap();
        }

        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    }));
}

#[test]
fn startup_recovery_holds_ready_and_blocks_opening_until_fifo_delete_commits() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();

    rt.block_on(local.run_until(async {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("s6_fifo_commit_barrier.sqlite");
        let account_id = AccountId::from(TEST_ACCOUNT_ID);

        let cid = ClientOrderId::from("VELO-S6-COMMIT-BARRIER-1");
        let cloid = deterministic_cloid_hex(cid);
        {
            let db = VeloIntentDatabase::open(
                &db_path,
                velod::Environment::Testnet,
                account_id,
            )
            .unwrap();
            let order = make_limit_order(
                cid.as_str(),
                OrderSide::Sell,
                "0.01000",
                "49900.0",
                TimeInForce::Ioc,
                true,
            );
            db.add_order(&order, None).unwrap();
            db.flush_writes().unwrap();
            assert_eq!(db.list_order_intents().unwrap().len(), 1);
        }

        let venue = Arc::new(MockVenueState::new("0.02257"));
        venue.historical_orders.lock().unwrap().push(json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": "49900.0",
                "sz": "0.00257",
                "oid": 40000u64,
                "timestamp": 1_700_000_000_500u64,
                "origSz": "0.01000",
                "cloid": cloid,
                "orderType": "Limit",
                "tif": "Ioc",
                "reduceOnly": true,
                "isTrigger": false,
                "isPositionTpsl": false,
                "triggerPx": "0.0",
                "triggerCondition": "N/A",
                "children": []
            },
            "status": "canceled",
            "statusTimestamp": 1_700_000_000_600u64
        }));
        venue.user_fills.lock().unwrap().push(json!({
            "coin": "BTC",
            "px": "50000.0",
            "sz": "0.00743",
            "side": "A",
            "time": 1_700_000_000_550u64,
            "startPosition": "0.03000",
            "dir": "Close Long",
            "closedPnl": "0.0",
            "hash": "0xabc40000",
            "oid": 40000u64,
            "crossed": true,
            "fee": "0.18575",
            "tid": 90040u64,
            "feeToken": "USDC",
            "cloid": cloid
        }));

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&venue)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&venue)).await;
        let registry = VenueRegistry::with_defaults();

        let host = LiveNodeHost::build(&registry, build_host_config(http_addr, ws_addr, &db_path))
            .unwrap();
        let db_handle = host.ctx.intent_db().expect("intent db attached");
        assert_eq!(db_handle.write_count(), 0);
        assert_eq!(db_handle.committed_write_count(), 0);

        // Hold the SQLite WAL writer lock on a DEDICATED control thread synchronized via channels
        // so the test/LocalSet thread never self-deadlocks behind the lock-blocked FIFO delete.
        // Keeping the hold short (well below the 5s SQLite busy_timeout and 4s foreground grace)
        // proves the VERY FIRST FIFO delete commits cleanly once released (zero SQLITE_BUSY retries).
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (released_tx, released_rx) = std::sync::mpsc::channel();
        let barrier_db_path = db_path.clone();
        let barrier_thread = std::thread::spawn(move || {
            let barrier_conn = Connection::open(&barrier_db_path).unwrap();
            barrier_conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            barrier_conn.execute_batch("ROLLBACK;").unwrap();
            drop(barrier_conn);
            let _ = released_tx.send(());
        });
        locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let barrier_hold_started = std::time::Instant::now();

        let (ctx, mut hosted) = host.spawn_hosted(None);

        // Wait until startup reconciliation has applied terminal Canceled + 0.00743 fill into
        // Cache AND the VERY FIRST per-row FIFO delete is actively in flight (not yet committed).
        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let reconciled_in_cache = {
                let cache = ctx.cache.borrow();
                cache.order(&cid).is_some_and(|o| {
                    o.status() == OrderStatus::Canceled
                        && o.filled_qty().as_decimal() == Decimal::from_str_exact("0.00743").unwrap()
                        && o.venue_order_id().map(|v| v.to_string()) == Some("40000".to_owned())
                })
            };
            let diag = ctx.startup_intent_cleanup_diagnostics();
            if ctx.is_running()
                && reconciled_in_cache
                && diag.in_flight
                && diag.delete_attempts == 1
                && db_handle.write_count() >= 1
                && db_handle.committed_write_count() == 0
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < wait_deadline,
                "timed out waiting for reconciled Cache + paused FIFO delete (running={}, diag={diag:?}, writes={}, committed={})",
                ctx.is_running(),
                db_handle.write_count(),
                db_handle.committed_write_count()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // While the FIFO delete is paused before commit (briefly, well under 5s busy_timeout):
        // 1. Recovery MUST NOT have published Ready (wait_until_ready still blocks within grace).
        let still_pending = hosted
            .wait_until_ready(&ctx, Duration::from_millis(120))
            .await;
        assert!(
            still_pending.is_err(),
            "wait_until_ready must not resolve before FIFO delete commits within foreground grace"
        );
        // Non-blocking status inspection MUST return immediately without stalling behind writer!
        let status_probe_started = std::time::Instant::now();
        let paused_status = ctx.recovery_status();
        assert!(
            status_probe_started.elapsed() < Duration::from_millis(500),
            "recovery_status must not block behind a locked FIFO delete"
        );
        assert_eq!(paused_status.state, RecoveryState::WaitingForReconciliation);
        assert_eq!(paused_status.pending_count, 1);
        assert!(!ctx.opening_gate.as_ref().unwrap().state().ready);
        assert!(ctx.risk_gate.startup_intent_cleanup_blocked());
        assert_eq!(
            ctx.risk_engine.borrow().trading_state(),
            TradingState::Reducing
        );
        assert_eq!(db_handle.committed_write_count(), 0);
        // Independent read-only SQLite connection confirms the target cloid row still exists.
        {
            let ro_conn =
                Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            let cloid_present: i64 = ro_conn
                .query_row(
                    "SELECT COUNT(*) FROM order_intents WHERE account_id = ?1 AND cloid = ?2",
                    rusqlite::params![TEST_ACCOUNT_ID, cloid],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(cloid_present, 1);
        }

        // 2. Explicit opening order probe MUST be blocked/rejected by the admission gate, with
        //    ZERO orders dispatched to the venue.
        let open_probe = velo_command::dsl::compile("limit buy 0.001 at 49000").unwrap();
        let probe_err = ctx
            .execute_manual_command(&open_probe, Some("BTC"))
            .await
            .unwrap_err();
        assert_eq!(probe_err.code, "reconciliation_required");
        assert_eq!(venue.order_submit_count.load(Ordering::SeqCst), 0);

        // Confirm ZERO delete failures / SQLITE_BUSY timeouts occurred while holding the barrier.
        let diag_before_release = ctx.startup_intent_cleanup_diagnostics();
        assert_eq!(diag_before_release.delete_attempts, 1);
        assert_eq!(diag_before_release.delete_failures, 0);
        assert_eq!(diag_before_release.last_error, None);
        assert!(diag_before_release.in_flight);
        assert!(
            barrier_hold_started.elapsed() < Duration::from_secs(3),
            "barrier hold must stay strictly below the 5s SQLite busy_timeout (elapsed={:?})",
            barrier_hold_started.elapsed()
        );

        // 3. Release the SQLite write barrier on the control thread so the VERY FIRST FIFO delete commits.
        release_tx.send(()).unwrap();
        released_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        barrier_thread.join().unwrap();

        // 4. Recovery MUST now publish Ready on the VERY FIRST delete attempt (0 failures/retries),
        //    with (pending_count == 0, pending_orders absent, SQLite row absent).
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(10))
            .await
            .unwrap();
        let diag_after_commit = ctx.startup_intent_cleanup_diagnostics();
        assert_eq!(
            diag_after_commit.delete_attempts, 1,
            "the VERY FIRST FIFO delete transaction must succeed without retry: {diag_after_commit:?}"
        );
        assert_eq!(
            diag_after_commit.delete_failures, 0,
            "zero SQLITE_BUSY or write failures must have occurred: {diag_after_commit:?}"
        );
        assert_eq!(diag_after_commit.last_error, None);
        assert!(!diag_after_commit.in_flight);

        let status = ctx.recovery_status();
        assert_eq!(status.state, RecoveryState::Ready);
        assert_eq!(status.pending_count, 0);
        assert_eq!(status.last_error, None);
        assert_eq!(ctx.pending_orders().total, 0);
        assert!(!ctx.risk_gate.startup_intent_cleanup_blocked());
        assert!(ctx.opening_gate.as_ref().unwrap().state().ready);
        assert!(ctx.recovery_gate.as_ref().unwrap().state().ready);
        assert_eq!(
            ctx.risk_engine.borrow().trading_state(),
            TradingState::Active
        );
        assert!(db_handle.committed_write_count() >= 1);
        assert_eq!(count_sqlite_order_intents_readonly(&db_path), 0);
        assert_eq!(venue.order_submit_count.load(Ordering::SeqCst), 0);

        // Opening admission gate is now lifted.
        {
            let cache = ctx.cache.borrow();
            ctx.risk_gate
                .admit_with_leg_count(
                    &cache,
                    &[ProposedRiskOrder {
                        client_order_id: ClientOrderId::from("VELO-OPEN-AFTER-COMMIT"),
                        instrument_id: btc_instrument_id(),
                        reduce_only: false,
                        notional: Some(Decimal::from(100)),
                    }],
                    1,
                )
                .unwrap();
        }

        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    }));
}

#[test]
fn startup_recovery_retains_down_clamped_reduce_only_ioc_with_partial_user_fills() {
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();

    rt.block_on(local.run_until(async {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("s6_clamped_reduce_only_ioc.sqlite");
        let account_id = AccountId::from(TEST_ACCOUNT_ID);

        // Seed two pre-crash reduce-only IOC orders:
        // 1. cid_clamped: venue historicalOrders reports status="filled", origSz=0.01000, sz=0.00257
        //    (raw venue executed = 0.00743, mapped by #27 to Canceled + UNFILLED_REMAINDER_CANCELED_REASON),
        //    while userFills only returns 0.00300 (so #27 down-clamps report.filled_qty to 0.00300).
        //    MUST preserve #27 Cache normalization (Canceled, filled_qty=0.00300) AND RETAIN the
        //    order_intents row fail-closed!
        // 2. cid_complete: venue historicalOrders reports status="filled", origSz=0.01000, sz=0.00257
        //    (raw venue executed = 0.00743) AND userFills accounts for the full 0.00743.
        //    MUST clean cleanly!
        let cid_clamped = ClientOrderId::from("VELO-S6-REDUCE-IOC-CLAMPED-1");
        let cloid_clamped = deterministic_cloid_hex(cid_clamped);
        let cid_complete = ClientOrderId::from("VELO-S6-REDUCE-IOC-COMPLETE-1");
        let cloid_complete = deterministic_cloid_hex(cid_complete);

        {
            let db = VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id)
                .unwrap();
            for cid in [cid_clamped, cid_complete] {
                let order = make_limit_order(
                    cid.as_str(),
                    OrderSide::Sell,
                    "0.01000",
                    "49900.0",
                    TimeInForce::Ioc,
                    true,
                );
                db.add_order(&order, None).unwrap();
            }
            db.flush_writes().unwrap();
            assert_eq!(db.list_order_intents().unwrap().len(), 2);
        }

        let venue = Arc::new(MockVenueState::new("0.01957"));
        venue.historical_orders.lock().unwrap().push(json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": "49900.0",
                "sz": "0.00257",
                "oid": 50001u64,
                "timestamp": 1_700_000_000_500u64,
                "origSz": "0.01000",
                "cloid": cloid_clamped,
                "orderType": "Limit",
                "tif": "Ioc",
                "reduceOnly": true,
                "isTrigger": false,
                "isPositionTpsl": false,
                "triggerPx": "0.0",
                "triggerCondition": "N/A",
                "children": []
            },
            "status": "filled",
            "statusTimestamp": 1_700_000_000_600u64
        }));
        venue.historical_orders.lock().unwrap().push(json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": "49900.0",
                "sz": "0.00257",
                "oid": 50002u64,
                "timestamp": 1_700_000_000_700u64,
                "origSz": "0.01000",
                "cloid": cloid_complete,
                "orderType": "Limit",
                "tif": "Ioc",
                "reduceOnly": true,
                "isTrigger": false,
                "isPositionTpsl": false,
                "triggerPx": "0.0",
                "triggerCondition": "N/A",
                "children": []
            },
            "status": "filled",
            "statusTimestamp": 1_700_000_000_800u64
        }));
        // Partial userFills (0.00300 < raw executed 0.00743) for cid_clamped -> triggers #27 clamping!
        venue.user_fills.lock().unwrap().push(json!({
            "coin": "BTC",
            "px": "50000.0",
            "sz": "0.00300",
            "side": "A",
            "time": 1_700_000_000_550u64,
            "startPosition": "0.03000",
            "dir": "Close Long",
            "closedPnl": "0.0",
            "hash": "0xabc50001",
            "oid": 50001u64,
            "crossed": true,
            "fee": "0.075",
            "tid": 95001u64,
            "feeToken": "USDC",
            "cloid": cloid_clamped
        }));
        // Complete userFills (0.00743 == raw executed 0.00743) for cid_complete -> NOT clamped!
        venue.user_fills.lock().unwrap().push(json!({
            "coin": "BTC",
            "px": "50000.0",
            "sz": "0.00743",
            "side": "A",
            "time": 1_700_000_000_750u64,
            "startPosition": "0.02700",
            "dir": "Close Long",
            "closedPnl": "0.0",
            "hash": "0xabc50002",
            "oid": 50002u64,
            "crossed": true,
            "fee": "0.18575",
            "tid": 95002u64,
            "feeToken": "USDC",
            "cloid": cloid_complete
        }));

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&venue)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&venue)).await;
        let registry = VenueRegistry::with_defaults();

        let host = LiveNodeHost::build(&registry, build_host_config(http_addr, ws_addr, &db_path))
            .unwrap();
        let (ctx, mut hosted) = host.spawn_hosted(None);
        hosted
            .wait_until_ready(&ctx, Duration::from_secs(15))
            .await
            .unwrap();

        // 1. Verify #27 Cache normalization is 100% preserved for BOTH orders.
        {
            let cache = ctx.cache.borrow();
            let clamped_order = cache.order(&cid_clamped).expect("clamped order in cache");
            assert_eq!(clamped_order.status(), OrderStatus::Canceled);
            assert_eq!(
                clamped_order.filled_qty().as_decimal(),
                Decimal::from_str_exact("0.00300").unwrap(),
                "#27 cache normalization must clamp reduce-only IOC filled_qty to 0.00300"
            );

            let complete_order = cache.order(&cid_complete).expect("complete order in cache");
            assert_eq!(complete_order.status(), OrderStatus::Canceled);
            assert_eq!(
                complete_order.filled_qty().as_decimal(),
                Decimal::from_str_exact("0.00743").unwrap()
            );
        }

        // 2. Verify cid_clamped was RETAINED fail-closed while cid_complete was CLEANED!
        let status = ctx.recovery_status();
        assert_eq!(status.state, RecoveryState::Ready);
        assert_eq!(status.pending_count, 1);
        let pending = ctx.pending_orders();
        assert_eq!(pending.total, 1);
        assert_eq!(pending.orders[0].request_id, cid_clamped.to_string());
        assert_eq!(count_sqlite_order_intents_readonly(&db_path), 1);
        assert_eq!(venue.order_submit_count.load(Ordering::SeqCst), 0);

        hosted.stop_and_dispose().await.unwrap();
        http_task.abort();
        ws_task.abort();
    }));
}
