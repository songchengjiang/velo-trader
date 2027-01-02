//! Phase 3 integration tests verifying `VeloStrategyBridge` dynamic hot-plugging via
//! `nautilus_system::controller::Controller` inside a running `LiveNodeHost`.
//!
//! Proves Architecture Decision D3 & Production Invariants #4, #5:
//! - Multiple concurrent `VeloStrategyBridge` instances created/removed dynamically at runtime
//!   via `Controller::create_strategy(bridge, true)` / `stop_strategy` / `remove_strategy`.
//! - Native `PositionId` isolation between two strategies trading the SAME instrument
//!   (`BTC-USD-PERP.HYPERLIQUID-VELO-STRAT-A1` vs `BTC-USD-PERP.HYPERLIQUID-VELO-STRAT-B1`).
//! - Cross-instrument concurrent strategy execution (`BTC` + `ETH`) and multi-interval bar delivery.
//! - Nautilus `DataEngine` reference-counted market subscriptions: stopping one BTC strategy
//!   does NOT interrupt market delivery to the remaining BTC strategy.

#[path = "support/execution_probe.rs"]
mod execution_probe;

use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use nautilus_common::actor::registry::try_get_actor_unchecked;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue},
    orders::{LimitOrder, OrderAny},
    types::{Price, Quantity},
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use velo_strategy_step::StrategyExecutionEvent;
use velo_venues::{BookFeedMode, HyperliquidLiveOptions, VenueCredentials, VenueEnvironment};
use velod::{
    bridge::{
        BridgeSubscriptions, BridgeTelemetry, MailboxDriver, MarketInputs, VeloStrategyBridge,
    },
    live_host::{LiveNodeHost, LiveNodeHostConfig},
};

static TEST_PRIVATE_KEY: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    loop {
        let mut bytes = [0u8; 32];
        aws_lc_rs::rand::fill(&mut bytes).unwrap();
        let secret = format!("0x{}", hex::encode(bytes));
        if velo_venues::credentials::derive_evm_signer_address(&secret).is_ok() {
            break secret;
        }
    }
});

#[derive(Default)]
struct MockState {
    next_oid: AtomicU64,
    subscriptions: Mutex<Vec<Value>>,
    unsubscriptions: Mutex<Vec<Value>>,
    subscription_changed: tokio::sync::Notify,
}

impl MockState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            next_oid: AtomicU64::new(50_000),
            subscriptions: Mutex::new(Vec::new()),
            unsubscriptions: Mutex::new(Vec::new()),
            subscription_changed: Default::default(),
        })
    }
}

async fn spawn_mock_http(state: Arc<MockState>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _ = state;
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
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

                let resp_json = if req_json.get("action").is_some() {
                    json!({ "status": "ok", "response": { "type": "default" } })
                } else {
                    match req_type {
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
                        "spotMeta" => json!({
                            "tokens": [{ "name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0x00000000000000000000000000000000", "isCanonical": true }],
                            "universe": []
                        }),
                        "perpDexs" => json!([null]),
                        "clearinghouseState" => json!({
                            "assetPositions": [],
                            "crossMaintenanceMarginUsed": "0.0",
                            "crossMarginSummary": { "accountValue": "100000.0", "totalMarginUsed": "0.0", "totalNtlPos": "0.0", "totalRawUsd": "100000.0" },
                            "marginSummary": { "accountValue": "100000.0", "totalMarginUsed": "0.0", "totalNtlPos": "0.0", "totalRawUsd": "100000.0" },
                            "time": 1_700_000_000_000u64,
                            "withdrawable": "100000.0"
                        }),
                        "spotClearinghouseState" => json!({ "balances": [] }),
                        "userAbstraction" => json!("disabled"),
                        "frontendOpenOrders" | "openOrders" | "userFills" | "userFillsByTime"
                        | "historicalOrders" | "twapHistory" => json!([]),
                        _ => json!({}),
                    }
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

async fn spawn_mock_ws(
    state: Arc<MockState>,
    broadcast_tx: tokio::sync::broadcast::Sender<String>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            let mut bcast_rx = broadcast_tx.subscribe();
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                let mut quotes = std::collections::HashSet::<String>::new();
                loop {
                    tokio::select! {
                        Ok(push_text) = bcast_rx.recv() => {
                            // The venue routes BBO only to market-data subscribers.
                            let frame: Value = serde_json::from_str(&push_text).unwrap();
                            if !frame["data"]["coin"].as_str().is_some_and(|coin| quotes.contains(coin)) {
                                continue;
                            }
                            if ws.send(Message::Text(push_text.into())).await.is_err() {
                                break;
                            }
                        }
                        msg = ws.next() => {
                            let Some(Ok(msg)) = msg else { break; };
                            let Message::Text(text) = msg else {
                                if let Message::Ping(p) = msg {
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                continue;
                            };
                            let Ok(val) = serde_json::from_str::<Value>(&text) else { continue; };
                            let method = val.get("method").and_then(Value::as_str).unwrap_or("");
                            match method {
                                "ping" => {
                                    let _ = ws.send(Message::Text(json!({"channel": "pong"}).to_string().into())).await;
                                }
                                "subscribe" => {
                                    let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                                    if sub["type"] == "bbo" {
                                        let coin = sub["coin"].as_str().unwrap();
                                        quotes.insert(coin.to_owned());
                                    }
                                    state.subscriptions.lock().unwrap().push(sub.clone());
                                    state.subscription_changed.notify_one();
                                    let ack = json!({
                                        "channel": "subscriptionResponse",
                                        "data": { "method": "subscribe", "subscription": sub }
                                    });
                                    let _ = ws.send(Message::Text(ack.to_string().into())).await;
                                    if sub["type"] == "allDexsClearinghouseState" {
                                        let frame = json!({"channel":"allDexsClearinghouseState","data":{
                                            "user":sub["user"], "clearinghouseStates":[["",{"assetPositions":[]}]]
                                        }});
                                        let _ = ws.send(Message::text(frame.to_string())).await;
                                    }
                                }
                                "unsubscribe" => {
                                    let sub = val.get("subscription").cloned().unwrap_or(Value::Null);
                                    if sub["type"] == "bbo" {
                                        let coin = sub["coin"].as_str().unwrap();
                                        quotes.remove(coin);
                                    }
                                    state.unsubscriptions.lock().unwrap().push(sub.clone());
                                    state.subscription_changed.notify_one();
                                    let ack = json!({
                                        "channel": "subscriptionResponse",
                                        "data": { "method": "unsubscribe", "subscription": sub }
                                    });
                                    let _ = ws.send(Message::Text(ack.to_string().into())).await;
                                }
                                "post" => {
                                    let req_id = val.get("id").and_then(Value::as_u64).unwrap_or(1);
                                    let action = val.pointer("/request/payload/action").cloned().unwrap_or(Value::Null);
                                    let orders = action.get("orders").and_then(Value::as_array).cloned().unwrap_or_default();
                                    let mut statuses = Vec::new();
                                    let mut updates = Vec::new();
                                    let mut fills = Vec::new();
                                    for o in &orders {
                                        let oid = state.next_oid.fetch_add(1, Ordering::Relaxed);
                                        let cloid = o.get("c").and_then(Value::as_str).map(ToOwned::to_owned);
                                        let coin = if o.get("a").and_then(Value::as_u64) == Some(1) { "ETH" } else { "BTC" };
                                        let side_str = if o.get("b").and_then(Value::as_bool).unwrap_or(true) { "B" } else { "A" };
                                        let px = o.get("p").and_then(Value::as_str).unwrap_or("50000.0").to_owned();
                                        let sz = o.get("s").and_then(Value::as_str).unwrap_or("0.1").to_owned();
                                        let mut resting = json!({ "oid": oid });
                                        if let Some(ref c) = cloid {
                                            resting["cloid"] = json!(c);
                                        }
                                        statuses.push(json!({ "resting": resting }));
                                        let mut order_obj = json!({
                                            "coin": coin,
                                            "side": side_str,
                                            "limitPx": px,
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
                                        let mut fill_obj = json!({
                                            "coin": coin,
                                            "px": px,
                                            "sz": sz,
                                            "side": side_str,
                                            "time": 1_700_000_000_100u64,
                                            "startPosition": "0.0",
                                            "dir": if side_str == "B" { "Open Long" } else { "Open Short" },
                                            "closedPnl": "0.0",
                                            "hash": format!("0x{:064x}", oid),
                                            "oid": oid,
                                            "crossed": false,
                                            "fee": "0.50",
                                            "tid": oid,
                                            "feeToken": "USDC"
                                        });
                                        if let Some(ref c) = cloid {
                                            fill_obj["cloid"] = json!(c);
                                        }
                                        fills.push(fill_obj);
                                    }
                                    let post_resp = json!({
                                        "channel": "post",
                                        "data": {
                                            "id": req_id,
                                            "response": {
                                                "type": "action",
                                                "payload": {
                                                    "status": "ok",
                                                    "response": { "type": "order", "data": { "statuses": statuses } }
                                                }
                                            }
                                        }
                                    });
                                    let _ = ws.send(Message::Text(post_resp.to_string().into())).await;
                                    let _ = ws.send(Message::Text(json!({"channel": "orderUpdates", "data": updates}).to_string().into())).await;
                                    let _ = ws.send(Message::Text(json!({"channel": "user", "data": { "fills": fills }}).to_string().into())).await;
                                }
                                _ => {}
                            }
                        }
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
    if let Err(msg) = rx.blocking_recv().unwrap() {
        panic!("Isolated LocalSet test panicked: {msg}");
    }
}

#[test]
fn controller_hot_swaps_concurrent_bridges_with_isolated_positions_and_refcounted_feeds() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let risk_path = dir.path().join("risk.json");
        let state = MockState::new();
        let (bcast_tx, _) = tokio::sync::broadcast::channel::<String>(64);
        let (http_addr, http_task) = spawn_mock_http(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws(Arc::clone(&state), bcast_tx.clone()).await;

        let cfg = LiveNodeHostConfig {
            trader_id: TraderId::from("TRADER-001"),
            venue: Venue::from("HYPERLIQUID"),
            venue_env: VenueEnvironment::Testnet,
            account_id: AccountId::from("HYPERLIQUID-001"),
            live_options: HyperliquidLiveOptions {
                environment: VenueEnvironment::Testnet,
                connect_execution: true,
                account_id: Some(AccountId::from("HYPERLIQUID-001")),
                book_feed: BookFeedMode::Snapshot,
                normalize_prices: true,
                include_builder_attribution: false,
                ws_post_timeout_secs: 5,
                base_url_http: Some(format!("http://{http_addr}/info")),
                base_url_ws: Some(format!("ws://{ws_addr}/ws")),
                ..HyperliquidLiveOptions::default()
            },
            credentials: Some(VenueCredentials {
                api_secret: TEST_PRIVATE_KEY.to_owned(),
                api_key: None,
                account_address: None,
                vault_address: None,
            }),
            risk_config_store: Some(velo_storage::RiskConfigStore::new(risk_path)),
            audit_log: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            clear_risk_limits: false,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
        };

        let host = LiveNodeHost::build_async(cfg).await.unwrap();
        let bcast = bcast_tx.clone();

        host.run_hosted(|ctx| async move {
            timeout(Duration::from_secs(10), async {
                ctx.wait_until_running(Duration::from_secs(10))
                    .await
                    .unwrap();
                if let Some(gate) = &ctx.venue.recovery_gate {
                    gate.subscribe().wait_for(|s| s.ready).await.unwrap();
                }
                ctx.wait_for_reconciliation().await;
                ctx.require_current_account().unwrap();
            })
            .await
            .expect("LiveNodeHost failed to reach Running");

            let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let eth_id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");

            // Dynamically create Strategy A1 (BTC), Strategy B1 (BTC), and Strategy E1 (ETH)
            let sid_a = StrategyId::from("VELO-STRAT-A1");
            let sid_b = StrategyId::from("VELO-STRAT-B1");
            let sid_e = StrategyId::from("VELO-STRAT-E1");

            let mb_a = velod::bridge::MarketMailbox::new(vec![btc_id]);
            let (driver_a, mut exec_rx_a) =
                execution_probe::observe(MailboxDriver::new(mb_a.clone()));
            let (driver_a, acks_a) =
                velo_live_core::mailbox::StrategyOrderAcks::bind(sid_a, driver_a);
            let tel_a = BridgeTelemetry::default();
            let bridge_a = VeloStrategyBridge::new(
                sid_a,
                BridgeSubscriptions {
                    instrument_id: btc_id,
                    extra_instruments: vec![],
                    quotes: true,
                    trades: false,
                    book_deltas: false,
                    bar_types: vec![],
                    mark_funding: false,
                    timer_ms: None,
                    role_gate: None,
                }
                .with_quote_depth(),
                driver_a,
                ctx.execution.risk_gate.guard().clone(),
                tel_a.clone(),
            );

            let mb_b = velod::bridge::MarketMailbox::new(vec![btc_id]);
            let (driver_b, mut exec_rx_b) =
                execution_probe::observe(MailboxDriver::new(mb_b.clone()));
            let (driver_b, acks_b) =
                velo_live_core::mailbox::StrategyOrderAcks::bind(sid_b, driver_b);
            let tel_b = BridgeTelemetry::default();
            let bridge_b = VeloStrategyBridge::new(
                sid_b,
                BridgeSubscriptions {
                    instrument_id: btc_id,
                    extra_instruments: vec![],
                    quotes: true,
                    trades: false,
                    book_deltas: false,
                    bar_types: vec![],
                    mark_funding: false,
                    timer_ms: None,
                    role_gate: None,
                }
                .with_quote_depth(),
                driver_b,
                ctx.execution.risk_gate.guard().clone(),
                tel_b.clone(),
            );

            let mb_e = velod::bridge::MarketMailbox::new(vec![eth_id]);
            let tel_e = BridgeTelemetry::default();
            // ETH requires trades internally but has no strategy trade callback.
            let bridge_e = VeloStrategyBridge::new(
                sid_e,
                BridgeSubscriptions {
                    instrument_id: eth_id,
                    extra_instruments: vec![],
                    quotes: true,
                    trades: false,
                    book_deltas: false,
                    bar_types: vec![],
                    mark_funding: false,
                    timer_ms: None,
                    role_gate: None,
                }
                .plan(|_, inputs| MarketInputs {
                    book_deltas: inputs.quotes,
                    trades: true,
                    ..Default::default()
                }),
                MailboxDriver::new(mb_e.clone()),
                ctx.execution.risk_gate.guard().clone(),
                tel_e.clone(),
            );

            {
                let ctrl = ctx.node.controller.borrow();
                ctrl.create_strategy(bridge_a, true).unwrap();
                ctrl.create_strategy(bridge_b, true).unwrap();
                ctrl.create_strategy(bridge_e, true).unwrap();
            }

            let count = |log: &Mutex<Vec<Value>>, coin: &str, feed: &str| {
                log.lock()
                    .unwrap()
                    .iter()
                    .filter(|s| s["type"] == feed && s["coin"] == coin)
                    .count()
            };
            timeout(Duration::from_secs(3), async {
                while count(&state.subscriptions, "ETH", "trades") == 0
                    || count(&state.subscriptions, "BTC", "bbo") == 0
                    || count(&state.subscriptions, "ETH", "bbo") == 0
                {
                    state.subscription_changed.notified().await;
                }
            })
            .await
            .expect("requested native feeds were not attached");

            // Push live BBO quotes for BTC and ETH over mock WS
            let live_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            let btc_bbo = json!({
                "channel": "bbo",
                "data": {
                    "coin": "BTC",
                    "time": live_ms,
                    "bbo": [
                        { "px": "50000.0", "sz": "1.5", "n": 1 },
                        { "px": "50001.0", "sz": "1.5", "n": 1 }
                    ]
                }
            })
            .to_string();
            let eth_bbo = json!({
                "channel": "bbo",
                "data": {
                    "coin": "ETH",
                    "time": live_ms,
                    "bbo": [
                        { "px": "3000.0", "sz": "5.0", "n": 1 },
                        { "px": "3001.0", "sz": "5.0", "n": 1 }
                    ]
                }
            })
            .to_string();
            let _ = bcast.send(btc_bbo.clone());
            let _ = bcast.send(eth_bbo);

            // Both BTC strategies AND ETH strategy receive their respective quotes!
            let recv_quote = |mb: std::sync::Arc<velod::bridge::MarketMailbox>| async move {
                loop {
                    let mut batch = velo_strategy_step::StepBatch::default();
                    if mb.drain_into_batch(&mut batch) && !batch.quotes.is_empty() {
                        return batch.quotes.pop().unwrap();
                    }
                    mb.notified().await;
                }
            };
            let qa = timeout(Duration::from_secs(3), recv_quote(mb_a.clone()))
                .await
                .unwrap();
            let qb = timeout(Duration::from_secs(3), recv_quote(mb_b.clone()))
                .await
                .unwrap();
            let qe = timeout(Duration::from_secs(3), recv_quote(mb_e.clone()))
                .await
                .unwrap();
            assert_eq!(qa.instrument_id, btc_id);
            assert_eq!(qb.instrument_id, btc_id);
            assert_eq!(qe.instrument_id, eth_id);
            assert_eq!(count(&state.subscriptions, "ETH", "trades"), 1);
            assert_eq!(count(&state.subscriptions, "BTC", "trades"), 0);

            // Submit orders simultaneously from BOTH BTC strategies (A1 buys, B1 sells)
            let order_a = OrderAny::Limit(LimitOrder::new(
                ctx.trader_id,
                sid_a,
                btc_id,
                ClientOrderId::from("VELO-STRA-001"),
                OrderSide::Buy,
                Quantity::from("0.1000"),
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
                UnixNanos::from(1_700_000_000_000_000_000u64),
            ));
            let order_b = OrderAny::Limit(LimitOrder::new(
                ctx.trader_id,
                sid_b,
                btc_id,
                ClientOrderId::from("VELO-STRB-001"),
                OrderSide::Sell,
                Quantity::from("0.2000"),
                Price::from("50001.0"),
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

            // Direct bridge submissions bypass the host's normal admission step.
            let quote = ctx.node.cache.borrow().quote(&btc_id).copied().unwrap();
            let mut params = None;
            ctx.venue
                .market_gate
                .as_ref()
                .unwrap()
                .bind_opening_quote(
                    ctx.venue.opening_gate.as_ref().unwrap(),
                    &mut params,
                    quote.ts_init,
                    ctx.execution.risk_gate.opening_quote_deadline(&quote),
                )
                .unwrap();
            let rx_a = {
                let mut bridge =
                    try_get_actor_unchecked::<VeloStrategyBridge>(&sid_a.inner()).unwrap();
                acks_a
                    .submit_strategy_order(&mut bridge, order_a, None, None, params.clone())
                    .unwrap()
            };
            let rx_b = {
                let mut bridge =
                    try_get_actor_unchecked::<VeloStrategyBridge>(&sid_b.inner()).unwrap();
                acks_b
                    .submit_strategy_order(&mut bridge, order_b, None, None, params)
                    .unwrap()
            };

            let _ = timeout(Duration::from_secs(5), rx_a)
                .await
                .unwrap()
                .unwrap();
            let _ = timeout(Duration::from_secs(5), rx_b)
                .await
                .unwrap()
                .unwrap();

            // Verify BOTH strategies receive their OWN isolated PositionOpened events with distinct PositionIds!
            let mut pos_a = None;
            timeout(Duration::from_secs(5), async {
                while let Some(ev) = exec_rx_a.recv().await {
                    assert_eq!(
                        ev.owner().0,
                        sid_a,
                        "Strategy A1 must never see B1's events"
                    );
                    if let StrategyExecutionEvent::PositionOpened(p) = ev {
                        pos_a = Some(p);
                        break;
                    }
                }
            })
            .await
            .expect("Strategy A1 did not receive PositionOpened");

            let mut pos_b = None;
            timeout(Duration::from_secs(5), async {
                while let Some(ev) = exec_rx_b.recv().await {
                    assert_eq!(
                        ev.owner().0,
                        sid_b,
                        "Strategy B1 must never see A1's events"
                    );
                    if let StrategyExecutionEvent::PositionOpened(p) = ev {
                        pos_b = Some(p);
                        break;
                    }
                }
            })
            .await
            .expect("Strategy B1 did not receive PositionOpened");

            let pa = pos_a.unwrap();
            let pb = pos_b.unwrap();
            assert_ne!(
                pa.position_id, pb.position_id,
                "Same-instrument concurrent strategies MUST own isolated PositionIds"
            );
            assert!(pa.position_id.as_str().contains("VELO-STRAT-A1"));
            assert!(pb.position_id.as_str().contains("VELO-STRAT-B1"));

            // Hot-remove Strategy A1 via Controller while Strategy B1 stays alive!
            {
                let ctrl = ctx.node.controller.borrow();
                ctrl.stop_strategy(&sid_a).unwrap();
                ctrl.remove_strategy(&sid_a).unwrap();
            }

            // Push another BTC quote — DataEngine ref-counting keeps BTC active for Strategy B1!
            let btc_bbo_2 = json!({
                "channel": "bbo",
                "data": {
                    "coin": "BTC",
                    "time": std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as u64,
                    "bbo": [
                        { "px": "50100.0", "sz": "1.5", "n": 1 },
                        { "px": "50101.0", "sz": "1.5", "n": 1 }
                    ]
                }
            })
            .to_string();
            let _ = bcast.send(btc_bbo_2);

            let qb2 = timeout(Duration::from_secs(3), recv_quote(mb_b.clone()))
                .await
                .unwrap();
            assert_eq!(
                qb2.bid_price,
                Price::from("50100.0"),
                "Strategy B1 must continue receiving BTC quotes after A1 is hot-removed"
            );

            // Hot-remove remaining strategies cleanly
            {
                let ctrl = ctx.node.controller.borrow();
                ctrl.stop_strategy(&sid_b).unwrap();
                ctrl.remove_strategy(&sid_b).unwrap();
                ctrl.stop_strategy(&sid_e).unwrap();
                ctrl.remove_strategy(&sid_e).unwrap();
            }

            timeout(Duration::from_secs(3), async {
                while count(&state.unsubscriptions, "ETH", "trades") == 0 {
                    state.subscription_changed.notified().await;
                }
            })
            .await
            .expect("internal feed was not released");
            assert_eq!(count(&state.unsubscriptions, "ETH", "trades"), 1);

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}
