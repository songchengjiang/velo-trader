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
        AccountState, OrderCancelDenied, OrderCanceled, OrderEventAny, OrderExpired, OrderRejected,
        OrderTriggered,
    },
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TradeId, TraderId, Venue},
    instruments::Instrument,
    orders::{LimitOrder, Order, OrderAny},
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

#[path = "phase2_live_node/account_sync.rs"]
mod account_sync;
#[path = "phase2_live_node/native_twap.rs"]
mod native_twap;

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
    requests: Mutex<Vec<String>>,
    cash: AtomicU64,
    order_event_ms: AtomicU64,
    l2_override: Mutex<Option<Value>>,
    hold_twap_reply: AtomicBool,
    twap_received: Notify,
    release_twap: Notify,
    omit_submit_reply: AtomicBool,
    unanswered_submit: Notify,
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
    malformed_position: AtomicBool,
    leverage: AtomicU64,
    verify_sqlite_on_order: Mutex<Option<std::path::PathBuf>>,
    verify_sqlite_min_intents_on_order: AtomicU64,
    sqlite_missing_at_venue_recv: AtomicU64,
    reject_price_exact: Mutex<Option<String>>,
    fill_first_non_trigger_order: AtomicBool,
    ws_broadcast: Mutex<Option<tokio::sync::broadcast::Sender<Value>>>,
    twap_history: Mutex<Vec<Value>>,
    twap_history_http_count: AtomicU64,
    fail_twap_history_times: AtomicU64,
    delay_next_clearinghouse_response: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    delay_next_twap_history_response: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    on_first_twap_history_advance: Mutex<Option<(String, Vec<Value>)>>,
    fail_next_twap_order_ambiguous: AtomicBool,
    partial_fill_ioc_qty: Mutex<Option<String>>,
    accept_ioc_without_terminal: AtomicBool,
    enable_hip3_dex: AtomicBool,
    hip3_position_szi: Mutex<String>,
    fail_hip3_clearinghouse_times: AtomicU64,
    hip3_twap_history: Mutex<Vec<Value>>,
    on_first_hip3_twap_history_advance: Mutex<Option<(String, Vec<Value>, u64)>>,
    extra_hip3_dex_count: AtomicU64,
    info_delay_ms: AtomicU64,
    clearinghouse_http_count: AtomicU64,
    historical_orders: Mutex<Vec<Value>>,
    user_fills: Mutex<Vec<Value>>,
    // When enabled, model the account-wide rolling window and track inclusive range reads.
    fill_ranges: Mutex<Option<Vec<(u64, u64)>>>,
    hold_trade_evidence: AtomicBool,
    evidence_started: tokio::sync::Notify,
    release_evidence: tokio::sync::Notify,
    active_extra_hip3_dex: Mutex<Option<(String, String)>>,
    all_dexs_ws_count: AtomicU64,
    reject_all_dexs_ws: AtomicBool,
    on_twap_history_open_extra_hip3: Mutex<Option<(String, String)>>,
    post_twap_clearinghouse_delay_ms: AtomicU64,
    btc_sz_decimals: AtomicU64,
    raw_frontend_open_orders: Mutex<Option<Vec<Value>>>,
}

impl MockVenueState {
    fn new() -> Arc<Self> {
        let (tx, _) = tokio::sync::broadcast::channel(32);
        Arc::new(Self {
            requests: Mutex::new(vec![]),
            cash: AtomicU64::new(100000),
            order_event_ms: AtomicU64::new(1_700_000_000_000),
            l2_override: Mutex::new(None),
            hold_twap_reply: AtomicBool::new(false),
            twap_received: Notify::new(),
            release_twap: Notify::new(),
            omit_submit_reply: AtomicBool::new(false),
            unanswered_submit: Notify::new(),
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
            malformed_position: AtomicBool::new(false),
            leverage: AtomicU64::new(5),
            verify_sqlite_on_order: Mutex::new(None),
            verify_sqlite_min_intents_on_order: AtomicU64::new(0),
            sqlite_missing_at_venue_recv: AtomicU64::new(0),
            reject_price_exact: Mutex::new(None),
            fill_first_non_trigger_order: AtomicBool::new(false),
            ws_broadcast: Mutex::new(Some(tx)),
            twap_history: Mutex::new(Vec::new()),
            twap_history_http_count: AtomicU64::new(0),
            fail_twap_history_times: AtomicU64::new(0),
            delay_next_clearinghouse_response: Mutex::new(None),
            delay_next_twap_history_response: Mutex::new(None),
            on_first_twap_history_advance: Mutex::new(None),
            fail_next_twap_order_ambiguous: AtomicBool::new(false),
            partial_fill_ioc_qty: Mutex::new(None),
            accept_ioc_without_terminal: AtomicBool::new(false),
            enable_hip3_dex: AtomicBool::new(false),
            hip3_position_szi: Mutex::new("0.0".to_owned()),
            fail_hip3_clearinghouse_times: AtomicU64::new(0),
            hip3_twap_history: Mutex::new(Vec::new()),
            on_first_hip3_twap_history_advance: Mutex::new(None),
            extra_hip3_dex_count: AtomicU64::new(0),
            info_delay_ms: AtomicU64::new(0),
            clearinghouse_http_count: AtomicU64::new(0),
            historical_orders: Mutex::new(Vec::new()),
            user_fills: Mutex::new(Vec::new()),
            fill_ranges: Mutex::new(None),
            hold_trade_evidence: AtomicBool::new(false),
            evidence_started: tokio::sync::Notify::new(),
            release_evidence: tokio::sync::Notify::new(),
            active_extra_hip3_dex: Mutex::new(None),
            all_dexs_ws_count: AtomicU64::new(0),
            reject_all_dexs_ws: AtomicBool::new(false),
            on_twap_history_open_extra_hip3: Mutex::new(None),
            post_twap_clearinghouse_delay_ms: AtomicU64::new(0),
            btc_sz_decimals: AtomicU64::new(4),
            raw_frontend_open_orders: Mutex::new(None),
        })
    }

    fn push_ws_event(&self, event: Value) {
        if let Some(tx) = self.ws_broadcast.lock().unwrap().as_ref() {
            let _ = tx.send(event);
        }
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
                state.requests.lock().unwrap().push(format!(
                    "{}:{}",
                    req_type,
                    req_json["dex"].as_str().unwrap_or("default")
                ));
                let delay_ms = state.info_delay_ms.load(Ordering::SeqCst);
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }

                let resp_json = match req_type {
                    "allPerpMetas" => {
                        let btc_sz_decimals = state.btc_sz_decimals.load(Ordering::SeqCst);
                        let mut metas = vec![json!({
                            "universe": [
                                {
                                    "name": "BTC",
                                    "szDecimals": btc_sz_decimals,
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
                        })];
                        if state.enable_hip3_dex.load(Ordering::SeqCst) {
                            metas.push(json!({
                                "universe": [
                                    {
                                        "name": "xyz:TSLA",
                                        "szDecimals": 2,
                                        "maxLeverage": 10,
                                        "onlyIsolated": false
                                    }
                                ],
                                "collateralToken": 0
                            }));
                        }
                        let extra_dexes = state.extra_hip3_dex_count.load(Ordering::SeqCst);
                        for idx in 0..extra_dexes {
                            metas.push(json!({
                                "universe": [
                                    {
                                        "name": format!("hip{idx:02}:ASSET"),
                                        "szDecimals": 2,
                                        "maxLeverage": 10,
                                        "onlyIsolated": false
                                    }
                                ],
                                "collateralToken": 0
                            }));
                        }
                        Value::Array(metas)
                    }
                    "meta" => {
                        let btc_sz_decimals = state.btc_sz_decimals.load(Ordering::SeqCst);
                        json!({
                            "universe": [
                                {
                                    "name": "BTC",
                                    "szDecimals": btc_sz_decimals,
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
                        })
                    }
                    "metaAndAssetCtxs" => {
                        let btc_sz_decimals = state.btc_sz_decimals.load(Ordering::SeqCst);
                        json!([
                        {
                            "universe": [
                                { "name": "BTC", "szDecimals": btc_sz_decimals, "maxLeverage": 50, "onlyIsolated": false },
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
                        ])
                    }
                    "spotMeta" => json!({
                        "tokens": [
                            { "name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0x00000000000000000000000000000000", "isCanonical": true }
                        ],
                        "universe": []
                    }),
                    "perpDexs" => {
                        let mut list = vec![Value::Null];
                        if state.enable_hip3_dex.load(Ordering::SeqCst) {
                            list.push(json!({ "name": "xyz" }));
                        }
                        let extra_dexes = state.extra_hip3_dex_count.load(Ordering::SeqCst);
                        for idx in 0..extra_dexes {
                            list.push(json!({ "name": format!("hip{idx:02}") }));
                        }
                        Value::Array(list)
                    }
                    "clearinghouseState" if state.malformed_position.load(Ordering::SeqCst) => {
                        json!({"assetPositions":"bad"})
                    }
                    "clearinghouseState" => {
                        state
                            .clearinghouse_http_count
                            .fetch_add(1, Ordering::SeqCst);
                        let post_twap_delay = state
                            .post_twap_clearinghouse_delay_ms
                            .load(Ordering::SeqCst);
                        if post_twap_delay > 0
                            && state.twap_history_http_count.load(Ordering::SeqCst) > 0
                        {
                            tokio::time::sleep(Duration::from_millis(post_twap_delay)).await;
                        }
                        let req_dex = req_json.get("dex").and_then(Value::as_str);
                        let extra_active = state.active_extra_hip3_dex.lock().unwrap().clone();
                        if let Some((active_dex, active_szi)) = extra_active
                            && req_dex == Some(active_dex.as_str())
                        {
                            let pos_val = Decimal::from_str_exact(&active_szi)
                                .map(|d| (d.abs() * Decimal::from(100)).normalize().to_string())
                                .unwrap_or_else(|_| "0.0".to_owned());
                            let asset_positions = if active_szi != "0.0" && active_szi != "0" {
                                json!([{
                                    "type": "oneWay",
                                    "position": {
                                        "coin": format!("{active_dex}:ASSET"),
                                        "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                        "entryPx": "100.0",
                                        "leverage": { "type": "cross", "value": 5 },
                                        "liquidationPx": "50.0",
                                        "marginUsed": "200.0",
                                        "maxLeverage": 10,
                                        "positionValue": pos_val,
                                        "returnOnEquity": "0.0",
                                        "szi": active_szi,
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
                                    "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                    "totalMarginUsed": "0.0",
                                    "totalNtlPos": "0.0",
                                    "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                },
                                "marginSummary": {
                                    "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                    "totalMarginUsed": "0.0",
                                    "totalNtlPos": "0.0",
                                    "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                },
                                "time": 1_700_000_000_000u64,
                                "withdrawable": state.cash.load(Ordering::SeqCst).to_string()
                            })
                        } else if req_dex.is_some_and(|d| d.starts_with("hip")) {
                            json!({
                                "assetPositions": [],
                                "crossMaintenanceMarginUsed": "0.0",
                                "crossMarginSummary": {
                                    "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                    "totalMarginUsed": "0.0",
                                    "totalNtlPos": "0.0",
                                    "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                },
                                "marginSummary": {
                                    "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                    "totalMarginUsed": "0.0",
                                    "totalNtlPos": "0.0",
                                    "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                },
                                "time": 1_700_000_000_000u64,
                                "withdrawable": state.cash.load(Ordering::SeqCst).to_string()
                            })
                        } else if req_dex == Some("xyz") {
                            let should_fail = state
                                .fail_hip3_clearinghouse_times
                                .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                    if v > 0 { Some(v - 1) } else { None }
                                })
                                .is_ok();
                            if should_fail {
                                json!({ "error": "simulated hip3 clearinghouse outage" })
                            } else {
                                let szi = state.hip3_position_szi.lock().unwrap().clone();
                                let pos_val = Decimal::from_str_exact(&szi)
                                    .map(|d| (d.abs() * Decimal::from(200)).normalize().to_string())
                                    .unwrap_or_else(|_| "0.0".to_owned());
                                let asset_positions = if szi != "0.0" && szi != "0" {
                                    json!([{
                                        "type": "oneWay",
                                        "position": {
                                            "coin": "xyz:TSLA",
                                            "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                            "entryPx": "200.0",
                                            "leverage": { "type": "cross", "value": 5 },
                                            "liquidationPx": "100.0",
                                            "marginUsed": "400.0",
                                            "maxLeverage": 10,
                                            "positionValue": pos_val,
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
                                        "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                        "totalMarginUsed": "0.0",
                                        "totalNtlPos": "0.0",
                                        "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                    },
                                    "marginSummary": {
                                        "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                        "totalMarginUsed": "0.0",
                                        "totalNtlPos": "0.0",
                                        "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                    },
                                    "time": 1_700_000_000_000u64,
                                    "withdrawable": state.cash.load(Ordering::SeqCst).to_string()
                                })
                            }
                        } else {
                            let szi = state.position_szi.lock().unwrap().clone();
                            let delay_gate = state
                                .delay_next_clearinghouse_response
                                .lock()
                                .unwrap()
                                .take();
                            if let Some((started_tx, release_rx)) = delay_gate {
                                let _ = started_tx.send(());
                                let _ = release_rx.await;
                            }
                            let pos_val = Decimal::from_str_exact(&szi)
                                .map(|d| (d.abs() * Decimal::from(50_000)).normalize().to_string())
                                .unwrap_or_else(|_| "5000.0".to_owned());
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
                                        "positionValue": pos_val,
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
                                    "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                    "totalMarginUsed": "0.0",
                                    "totalNtlPos": "0.0",
                                    "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                },
                                "marginSummary": {
                                    "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                    "totalMarginUsed": "0.0",
                                    "totalNtlPos": "0.0",
                                    "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                },
                                "time": 1_700_000_000_000u64,
                                "withdrawable": state.cash.load(Ordering::SeqCst).to_string()
                            })
                        }
                    }
                    "frontendOpenOrders" | "openOrders" => {
                        if let Some(raw) = state.raw_frontend_open_orders.lock().unwrap().clone() {
                            Value::Array(raw)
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
                    }
                    "spotClearinghouseState" if state.cash.load(Ordering::SeqCst) == 0 => {
                        json!({"balances":"invalid"})
                    }
                    "spotClearinghouseState" => json!({
                        "balances": []
                    }),
                    "userAbstraction" => json!("disabled"),
                    "historicalOrders" => {
                        Value::Array(state.historical_orders.lock().unwrap().clone())
                    }
                    "orderStatus" if state.fill_ranges.lock().unwrap().is_some() => {
                        let orders = state.historical_orders.lock().unwrap();
                        orders
                            .iter()
                            .find(|r| r["order"]["oid"] == req_json["oid"])
                            .map_or_else(
                                || json!({"status":"unknownOid"}),
                                |row| json!({"status":"order","order":row}),
                            )
                    }
                    "userFills" if state.fill_ranges.lock().unwrap().is_some() => {
                        let all = state.user_fills.lock().unwrap();
                        Value::Array(all[all.len().saturating_sub(2000)..].to_vec())
                    }
                    "userFillsByTime" if state.fill_ranges.lock().unwrap().is_some() => {
                        let from = req_json["startTime"].as_u64().unwrap();
                        let to = req_json["endTime"].as_u64().unwrap();
                        state
                            .fill_ranges
                            .lock()
                            .unwrap()
                            .as_mut()
                            .unwrap()
                            .push((from, to));
                        let all = state.user_fills.lock().unwrap();
                        Value::Array(
                            all.iter()
                                .filter(|f| (from..=to).contains(&f["time"].as_u64().unwrap()))
                                .take(2000)
                                .cloned()
                                .collect(),
                        )
                    }
                    "userFills" => {
                        if state.hold_trade_evidence.swap(false, Ordering::SeqCst) {
                            state.evidence_started.notify_one();
                            state.release_evidence.notified().await;
                        }
                        Value::Array(state.user_fills.lock().unwrap().clone())
                    }
                    "userFillsByTime" | "userFunding" => {
                        json!([])
                    }
                    "twapHistory" => {
                        state.twap_history_http_count.fetch_add(1, Ordering::SeqCst);
                        let delay_pair = state
                            .delay_next_twap_history_response
                            .lock()
                            .unwrap()
                            .take();
                        if let Some((started_tx, release_rx)) = delay_pair {
                            let _ = started_tx.send(());
                            let _ = release_rx.await;
                        }
                        if let Some((new_szi, new_rows)) =
                            state.on_first_twap_history_advance.lock().unwrap().take()
                        {
                            *state.position_szi.lock().unwrap() = new_szi;
                            *state.twap_history.lock().unwrap() = new_rows;
                        }
                        if let Some((new_szi, new_rows, fail_ch_times)) = state
                            .on_first_hip3_twap_history_advance
                            .lock()
                            .unwrap()
                            .take()
                        {
                            *state.hip3_position_szi.lock().unwrap() = new_szi;
                            *state.hip3_twap_history.lock().unwrap() = new_rows;
                            if fail_ch_times > 0 {
                                state
                                    .fail_hip3_clearinghouse_times
                                    .store(fail_ch_times, Ordering::SeqCst);
                            }
                        }
                        if let Some((dex, szi)) =
                            state.on_twap_history_open_extra_hip3.lock().unwrap().take()
                        {
                            *state.active_extra_hip3_dex.lock().unwrap() = Some((dex, szi));
                        }
                        let should_fail = state
                            .fail_twap_history_times
                            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                if v > 0 { Some(v - 1) } else { None }
                            })
                            .is_ok();
                        if should_fail {
                            json!({ "error": "simulated twapHistory outage" })
                        } else {
                            let req_user = req_json
                                .get("user")
                                .and_then(Value::as_str)
                                .unwrap_or("0x0000000000000000000000000000000000000001");
                            let mut rows = state.twap_history.lock().unwrap().clone();
                            rows.extend(state.hip3_twap_history.lock().unwrap().clone());
                            for row in &mut rows {
                                if let Some(st) =
                                    row.get_mut("state").and_then(Value::as_object_mut)
                                {
                                    st.insert("user".to_owned(), json!(req_user));
                                }
                            }
                            Value::Array(rows)
                        }
                    }
                    "l2Book" => state
                        .l2_override
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or_else(|| {
                            let coin = req_json
                                .get("coin")
                                .and_then(Value::as_str)
                                .unwrap_or("BTC");
                            let (bid, ask) = if coin == "ETH" {
                                ("2999.0", "3001.0")
                            } else if coin == "xyz:TSLA" {
                                ("199.9", "200.1")
                            } else if coin.starts_with("hip") {
                                ("99.9", "100.1")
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
                        }),
                    "activeAssetData" => {
                        let coin = req_json
                            .get("coin")
                            .and_then(Value::as_str)
                            .unwrap_or("BTC");
                        let mark_px = if coin == "ETH" {
                            "3000.0"
                        } else if coin == "xyz:TSLA" {
                            "200.0"
                        } else if coin.starts_with("hip") {
                            "100.0"
                        } else {
                            "50000.0"
                        };
                        json!({
                            "user": "0x0000000000000000000000000000000000000001",
                            "coin": coin,
                            "leverage": {
                                "type": "cross",
                                "value": state.leverage.load(Ordering::Relaxed)
                            },
                            "maxTradeSzs": ["10.0", "10.0"],
                            "availableToTrade": [state.cash.load(Ordering::SeqCst).to_string(), state.cash.load(Ordering::SeqCst).to_string()],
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
                // Refuse new connections while drop_ws is active to simulate prolonged disconnect
                if state.drop_ws.load(Ordering::SeqCst) {
                    let _ = ws.close(None).await;
                    return;
                }
                let mut push_rx = state
                    .ws_broadcast
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(tokio::sync::broadcast::Sender::subscribe);
                loop {
                    let next_msg = tokio::select! {
                        () = state.drop_notify.notified() => {
                            if state.drop_ws.load(Ordering::SeqCst) {
                                let _ = ws.close(None).await;
                                break;
                            }
                            continue;
                        }
                        Ok(pushed) = async {
                            match push_rx.as_mut() {
                                Some(rx) => rx.recv().await,
                                None => std::future::pending().await,
                            }
                        } => {
                            let _ = ws.send(Message::Text(pushed.to_string().into())).await;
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
                            let sub_type = sub.get("type").and_then(Value::as_str).unwrap_or("");
                            if sub_type == "allDexsClearinghouseState" {
                                state.all_dexs_ws_count.fetch_add(1, Ordering::SeqCst);
                                let delay_ms = state.info_delay_ms.load(Ordering::SeqCst);
                                if delay_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                                }
                                if state.reject_all_dexs_ws.load(Ordering::SeqCst) {
                                    let err_msg = json!({
                                        "channel": "error",
                                        "data": "simulated allDexsClearinghouseState rejected"
                                    });
                                    let _ =
                                        ws.send(Message::Text(err_msg.to_string().into())).await;
                                    continue;
                                }
                                let ack = json!({
                                    "channel": "subscriptionResponse",
                                    "data": {
                                        "method": "subscribe",
                                        "subscription": sub
                                    }
                                });
                                let _ = ws.send(Message::Text(ack.to_string().into())).await;

                                let build_state = |positions: Value| {
                                    json!({
                                        "assetPositions": positions,
                                        "crossMaintenanceMarginUsed": "0.0",
                                        "crossMarginSummary": {
                                            "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                            "totalMarginUsed": "0.0",
                                            "totalNtlPos": "0.0",
                                            "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                        },
                                        "marginSummary": {
                                            "accountValue": state.cash.load(Ordering::SeqCst).to_string(),
                                            "totalMarginUsed": "0.0",
                                            "totalNtlPos": "0.0",
                                            "totalRawUsd": state.cash.load(Ordering::SeqCst).to_string()
                                        },
                                        "time": 1_700_000_000_000u64,
                                        "withdrawable": state.cash.load(Ordering::SeqCst).to_string()
                                    })
                                };

                                let mut ch_states: Vec<Value> = Vec::new();
                                let btc_szi = state.position_szi.lock().unwrap().clone();
                                let btc_positions = if btc_szi != "0.0" && btc_szi != "0" {
                                    let pos_val = Decimal::from_str_exact(&btc_szi)
                                        .map(|d| {
                                            (d.abs() * Decimal::from(50_000))
                                                .normalize()
                                                .to_string()
                                        })
                                        .unwrap_or_else(|_| "5000.0".to_owned());
                                    json!([{
                                        "type": "oneWay",
                                        "position": {
                                            "coin": "BTC",
                                            "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                            "entryPx": "50000.0",
                                            "leverage": { "type": "cross", "value": state.leverage.load(Ordering::SeqCst) },
                                            "liquidationPx": "25000.0",
                                            "marginUsed": "1000.0",
                                            "maxLeverage": 50,
                                            "positionValue": pos_val,
                                            "returnOnEquity": "0.0",
                                            "szi": btc_szi,
                                            "unrealizedPnl": "0.0"
                                        }
                                    }])
                                } else {
                                    json!([])
                                };
                                ch_states.push(json!(["", build_state(btc_positions)]));

                                if state.enable_hip3_dex.load(Ordering::SeqCst) {
                                    let hip3_szi = state.hip3_position_szi.lock().unwrap().clone();
                                    let hip3_positions = if hip3_szi != "0.0" && hip3_szi != "0" {
                                        let pos_val = Decimal::from_str_exact(&hip3_szi)
                                            .map(|d| {
                                                (d.abs() * Decimal::from(200))
                                                    .normalize()
                                                    .to_string()
                                            })
                                            .unwrap_or_else(|_| "0.0".to_owned());
                                        json!([{
                                            "type": "oneWay",
                                            "position": {
                                                "coin": "xyz:TSLA",
                                                "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                                "entryPx": "200.0",
                                                "leverage": { "type": "cross", "value": 5 },
                                                "liquidationPx": "100.0",
                                                "marginUsed": "200.0",
                                                "maxLeverage": 10,
                                                "positionValue": pos_val,
                                                "returnOnEquity": "0.0",
                                                "szi": hip3_szi,
                                                "unrealizedPnl": "0.0"
                                            }
                                        }])
                                    } else {
                                        json!([])
                                    };
                                    ch_states.push(json!(["xyz", build_state(hip3_positions)]));
                                }

                                let extra_count = state.extra_hip3_dex_count.load(Ordering::SeqCst);
                                let extra_active =
                                    state.active_extra_hip3_dex.lock().unwrap().clone();
                                for i in 0..extra_count {
                                    let dex = format!("hip{i:02}");
                                    let positions = if let Some((ref adex, ref aszi)) = extra_active
                                        && adex == &dex
                                        && aszi != "0.0"
                                        && aszi != "0"
                                    {
                                        let pos_val = Decimal::from_str_exact(aszi)
                                            .map(|d| {
                                                (d.abs() * Decimal::from(100))
                                                    .normalize()
                                                    .to_string()
                                            })
                                            .unwrap_or_else(|_| "0.0".to_owned());
                                        json!([{
                                            "type": "oneWay",
                                            "position": {
                                                "coin": format!("{dex}:ASSET"),
                                                "cumFunding": { "allTime": "0.0", "sinceChange": "0.0", "sinceOpen": "0.0" },
                                                "entryPx": "100.0",
                                                "leverage": { "type": "cross", "value": 5 },
                                                "liquidationPx": "50.0",
                                                "marginUsed": "200.0",
                                                "maxLeverage": 10,
                                                "positionValue": pos_val,
                                                "returnOnEquity": "0.0",
                                                "szi": aszi,
                                                "unrealizedPnl": "0.0"
                                            }
                                        }])
                                    } else {
                                        json!([])
                                    };
                                    ch_states.push(json!([dex, build_state(positions)]));
                                }

                                let user = sub
                                    .get("user")
                                    .and_then(Value::as_str)
                                    .unwrap_or("0x0000000000000000000000000000000000000001");
                                let snap = json!({
                                    "channel": "allDexsClearinghouseState",
                                    "data": {
                                        "user": user,
                                        "clearinghouseStates": ch_states,
                                    }
                                });
                                let _ = ws.send(Message::Text(snap.to_string().into())).await;
                            } else {
                                let ack = json!({
                                    "channel": "subscriptionResponse",
                                    "data": {
                                        "method": "subscribe",
                                        "subscription": sub
                                    }
                                });
                                let _ = ws.send(Message::Text(ack.to_string().into())).await;
                            }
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
                            if action_type == "order"
                                && state.omit_submit_reply.swap(false, Ordering::Relaxed)
                            {
                                state.unanswered_submit.notify_one();
                                continue;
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
                                        let cloid = o
                                            .get("c")
                                            .and_then(Value::as_str)
                                            .map(ToOwned::to_owned);
                                        if let (Some(c), Some(db_path)) = (
                                            &cloid,
                                            state.verify_sqlite_on_order.lock().unwrap().clone(),
                                        ) {
                                            let conn = rusqlite::Connection::open_with_flags(
                                                &db_path,
                                                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                                            )
                                            .expect("open sqlite read-only on venue recv");
                                            let count: i64 = conn
                                                .query_row(
                                                    "SELECT COUNT(*) FROM order_intents WHERE cloid = ?1 COLLATE NOCASE",
                                                    rusqlite::params![c],
                                                    |row| row.get(0),
                                                )
                                                .unwrap_or(0);
                                            if count == 0 {
                                                state
                                                    .sqlite_missing_at_venue_recv
                                                    .fetch_add(1, Ordering::SeqCst);
                                            }
                                            let min_intents = state
                                                .verify_sqlite_min_intents_on_order
                                                .load(Ordering::SeqCst);
                                            if min_intents > 0 && o.pointer("/t/trigger").is_none()
                                            {
                                                let total_intents: i64 = conn
                                                    .query_row(
                                                        "SELECT COUNT(*) FROM order_intents WHERE client_order_id LIKE 'VELO-%'",
                                                        [],
                                                        |row| row.get(0),
                                                    )
                                                    .unwrap_or(0);
                                                if (total_intents as u64) < min_intents {
                                                    state
                                                        .sqlite_missing_at_venue_recv
                                                        .fetch_add(1, Ordering::SeqCst);
                                                }
                                            }
                                        }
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
                                        let reject_target =
                                            state.reject_price_exact.lock().unwrap().clone();
                                        if reject_target.as_deref() == Some(limit_px.as_str()) {
                                            statuses.push(json!({
                                                "error": "Post only order would have immediately matched"
                                            }));
                                            continue;
                                        }
                                        let sz = o
                                            .get("s")
                                            .and_then(Value::as_str)
                                            .unwrap_or("0.1")
                                            .to_owned();
                                        let is_trigger = o.pointer("/t/trigger").is_some();
                                        let is_ioc =
                                            o.pointer("/t/limit/tif").and_then(Value::as_str)
                                                == Some("Ioc");
                                        let partial_ioc_sz = if is_ioc {
                                            state.partial_fill_ioc_qty.lock().unwrap().take()
                                        } else {
                                            None
                                        };
                                        if let Some(partial_sz) = partial_ioc_sz {
                                            let rem_sz = Decimal::from_str_exact(&sz)
                                                .ok()
                                                .zip(Decimal::from_str_exact(&partial_sz).ok())
                                                .map(|(a, b)| {
                                                    (a - b)
                                                        .max(Decimal::ZERO)
                                                        .normalize()
                                                        .to_string()
                                                })
                                                .unwrap_or_else(|| "0.5".to_owned());
                                            let mut filled = json!({
                                                "totalSz": partial_sz,
                                                "avgPx": limit_px,
                                                "oid": oid,
                                            });
                                            if let Some(ref c) = cloid {
                                                filled["cloid"] = json!(c);
                                            }
                                            statuses.push(json!({ "filled": filled }));
                                            let mut fill_obj = json!({
                                                "coin": "BTC",
                                                "px": limit_px,
                                                "sz": partial_sz,
                                                "side": side_str,
                                                "time": 1_700_000_000_000u64,
                                                "startPosition": "0.0",
                                                "dir": "Open Long",
                                                "closedPnl": "0.0",
                                                "hash": "0x02",
                                                "oid": oid,
                                                "crossed": true,
                                                "fee": "0.0",
                                                "tid": oid,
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
                                                "coin": "BTC",
                                                "side": side_str,
                                                "limitPx": limit_px,
                                                "sz": rem_sz,
                                                "oid": oid,
                                                "timestamp": 1_700_000_000_001u64,
                                                "origSz": sz,
                                            });
                                            if let Some(ref c) = cloid {
                                                cancel_order_obj["cloid"] = json!(c);
                                            }
                                            // Hyperliquid can mark a partially executed
                                            // reduce-only IOC as filled with a nonzero sz.
                                            let status =
                                                if o["r"] == true { "filled" } else { "canceled" };
                                            updates.push(json!({
                                                "order": cancel_order_obj,
                                                "status": status,
                                                "statusTimestamp": 1_700_000_000_001u64
                                            }));
                                            continue;
                                        }
                                        let suppress_ioc_terminal = is_ioc
                                            && state
                                                .accept_ioc_without_terminal
                                                .swap(false, Ordering::SeqCst);
                                        let fill_now = (is_ioc && !suppress_ioc_terminal)
                                            || (!is_trigger
                                                && state
                                                    .fill_first_non_trigger_order
                                                    .swap(false, Ordering::SeqCst));
                                        if fill_now {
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
                                                "coin": "BTC",
                                                "side": side_str,
                                                "limitPx": limit_px,
                                                "sz": "0.0",
                                                "oid": oid,
                                                "timestamp": 1_700_000_000_000u64,
                                                "origSz": sz,
                                            });
                                            if let Some(ref c) = cloid {
                                                order_obj["cloid"] = json!(c);
                                            }
                                            updates.push(json!({
                                                "order": order_obj,
                                                "status": "filled",
                                                "statusTimestamp": 1_700_000_000_000u64
                                            }));
                                            let mut fill_obj = json!({
                                                "coin": "BTC",
                                                "px": limit_px,
                                                "sz": sz,
                                                "side": side_str,
                                                "time": 1_700_000_000_000u64,
                                                "startPosition": "0.0",
                                                "dir": "Open Long",
                                                "closedPnl": "0.0",
                                                "hash": "0x01",
                                                "oid": oid,
                                                "crossed": true,
                                                "fee": "0.0",
                                                "tid": oid,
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
                                            coin: "BTC".to_owned(),
                                            side: side_str.to_owned(),
                                            limit_px: limit_px.clone(),
                                            sz: sz.clone(),
                                            is_trigger,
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
                                            "timestamp": state.order_event_ms.load(Ordering::SeqCst),
                                            "origSz": sz,
                                        });
                                        if let Some(ref c) = cloid {
                                            order_obj["cloid"] = json!(c);
                                        }
                                        updates.push(json!({
                                            "order": order_obj,
                                            "status": "open",
                                            "statusTimestamp": state.order_event_ms.load(Ordering::SeqCst)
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
                                    if let Some(lev) =
                                        action.get("leverage").and_then(Value::as_u64)
                                    {
                                        state.leverage.store(lev, Ordering::Relaxed);
                                    }
                                    json!({
                                        "status": "ok",
                                        "response": { "type": "default" }
                                    })
                                }
                                "twapOrder" => {
                                    if state.hold_twap_reply.swap(false, Ordering::SeqCst) {
                                        state.twap_received.notify_one();
                                        state.release_twap.notified().await;
                                    }
                                    if state
                                        .fail_next_twap_order_ambiguous
                                        .swap(false, Ordering::SeqCst)
                                    {
                                        json!({
                                            "status": "ok",
                                            "response": {
                                                "type": "ambiguous_simulated_timeout"
                                            }
                                        })
                                    } else {
                                        let twap_id =
                                            state.next_oid.fetch_add(1, Ordering::Relaxed);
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
    static LIVE_NODE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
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
        preopened_intent_db: None,
        max_order_notional,
        max_market_exposure,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        clear_risk_limits: false,
        defer_risk_limit_commit: false,
        max_order_submit_rate: None,
        max_order_modify_rate: None,
    }
}

async fn wait_until_running(ctx: &velod::live_host::LiveNodeContext) {
    timeout(Duration::from_secs(10), async {
        while !ctx.is_running() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Wait for recovery_gate to open after watcher syncs risk settings
        while ctx.recovery_gate.as_ref().is_some_and(|g| !g.state().ready) {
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
    let db = VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id).unwrap();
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
    db.flush_writes().unwrap();
    drop(db);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let reopened =
        VeloIntentDatabase::open(&db_path, velod::Environment::Testnet, account_id).unwrap();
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
                let status = parse_command(&format!("query ledger order {}", rejected.venue_order_id)).unwrap();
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
    let query = parse_command(&format!("query ledger order {}", placed.venue_order_id)).unwrap();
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
                velod::engine_adapters::intent_store_from_db(ctx.intent_db()),
                BridgeTelemetry::default(),
            ))
            .unwrap();
            let order = parse_command("limit buy 0.1 at 49000").unwrap();
            let strategy_order = velo_command::strategy::StrategyTrade::Limit {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.1".into(),
                price: "49000".into(),
                tif: None,
                sl: None,
                tp: None,
                reduce_only: false,
            };
            for strategy in [false, true] {
                let exchange = if strategy {
                    ctx.execute_strategy_trade(strategy_id, &strategy_order, &instrument)
                        .await
                        .unwrap()
                        .exchange
                } else {
                    ctx.execute_manual_command(&order, Some("BTC"))
                        .await
                        .unwrap()
                        .exchange
                };
                let Some(ExchangeResult::Order(placed)) = exchange else {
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
                let query = parse_command(&format!("query ledger order {}", placed.venue_order_id))
                    .unwrap();
                let result = ctx
                    .execute_manual_command(&query, Some("BTC"))
                    .await
                    .unwrap();
                let Some(ExchangeResult::OrderStatus(Some(partial))) = result.exchange else {
                    panic!("expected partially filled limit order");
                };
                assert_eq!(partial.order_status, OrderStatus::PartiallyFilled);
                assert_eq!(partial.filled_qty, Quantity::from("0.0300"));

                if !strategy {
                    // An explicit, otherwise valid instrument cannot grant access
                    // to a manual order with a known client order ID.
                    let action_count = state.actions().len();
                    let denied = ctx
                        .execute_strategy_trade(
                            strategy_id,
                            &velo_command::strategy::StrategyTrade::Cancel {
                                instrument_id: instrument.id(),
                                order_id: placed.client_order_id.unwrap().to_string(),
                            },
                            &instrument,
                        )
                        .await
                        .unwrap_err();
                    assert_eq!(denied.code, "cancel_failed");
                    assert_eq!(state.actions().len(), action_count);
                }
                let order_id = if strategy {
                    placed.client_order_id.unwrap().to_string()
                } else {
                    placed.venue_order_id.to_string()
                };
                for (change, strat_amend, expected_size) in [
                    (
                        "size 0.05",
                        velo_command::strategy::StrategyTrade::Amend {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            order_id: order_id.clone(),
                            price: None,
                            amount: Some("0.05".into()),
                        },
                        "0.05",
                    ),
                    (
                        "at 48000",
                        velo_command::strategy::StrategyTrade::Amend {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            order_id: order_id.clone(),
                            price: Some("48000".into()),
                            amount: None,
                        },
                        "0.07",
                    ),
                ] {
                    let error = if strategy {
                        ctx.execute_strategy_trade(strategy_id, &strat_amend, &instrument)
                            .await
                            .unwrap_err()
                    } else {
                        let amend = parse_command(&format!("amend {order_id} {change}")).unwrap();
                        ctx.execute_manual_command(&amend, Some("BTC"))
                            .await
                            .unwrap_err()
                    };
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

            // Hold a submitted order without an acknowledgment before disconnecting.
            state_for_test.omit_submit_reply.store(true, Ordering::Relaxed);
            let unresolved = parse_command("buy 0.001 for BTC").unwrap();
            let unresolved = ctx.execute_manual_command(&unresolved, Some("BTC"));
            tokio::pin!(unresolved);
            tokio::select! {
                result = &mut unresolved => panic!("unexpected reply before venue submission: {result:?}"),
                sent = timeout(Duration::from_secs(3), state_for_test.unanswered_submit.notified()) => sent.unwrap(),
            }

            // The disconnect makes subsequent orders fail before they reach the venue.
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
            assert_eq!(unresolved.await.unwrap_err().code, "order_outcome_unknown");

            // Unacknowledged submissions exist only in the local ledger.
            let query = parse_command("query ledger history for BTC").unwrap();
            let history = ctx.execute_manual_command(&query, Some("BTC")).await.unwrap();
            let Some(ExchangeResult::OrderHistory(orders)) = history.exchange else {
                panic!("expected order history");
            };
            let pending = orders.iter().find(|order| {
                order.quantity == Quantity::from("0.0010") && order.order_status == OrderStatus::Submitted
            }).expect("unconfirmed submission should still be in flight");
            let cid = pending.client_order_id.unwrap();
            let now = get_atomic_clock_realtime().get_time_ns();
            get_exec_event_sender().send(ExecutionEvent::Order(OrderEventAny::Canceled(
                OrderCanceled::new(ctx.trader_id, StrategyId::from(MANUAL_DESK_STRATEGY_ID), pending.instrument_id,
                    cid, UUID4::new(), now, now, true, None, Some(pending.account_id), None),
            ))).unwrap();
            let query = parse_command(&format!("query ledger order {cid}")).unwrap();
            timeout(Duration::from_secs(3), async {
                loop {
                    let result = ctx.execute_manual_command(&query, Some("BTC")).await.unwrap();
                    if matches!(result.exchange, Some(ExchangeResult::OrderStatus(Some(order))) if order.order_status == OrderStatus::Canceled) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            }).await.expect("the recovered venue cancellation should reach the cache");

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

#[test]
fn sqlite_cloid_matches_ws_wire_payload_and_crash_recovery_reconciles_by_cloid() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join(".velo-testnet.sqlite3");
    let db_path_s1 = db_path.clone();

    let captured_order: Arc<Mutex<Option<(ClientOrderId, String, u64)>>> =
        Arc::new(Mutex::new(None));
    let captured_s1 = Arc::clone(&captured_order);

    // Session 1: submit a real limit order, verify SQLite order_intents.cloid matches
    // the exact Hyperliquid WS wire payload `cloid` byte-for-byte.
    run_isolated_local_test(move || async move {
        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(http_addr, ws_addr, db_path_s1, None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        let state_for_test = Arc::clone(&state);
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;

            let cmd = parse_command("limit buy 0.1 at 49000").unwrap();
            let res = ctx.execute_manual_command(&cmd, Some("BTC")).await.unwrap();
            let Some(ExchangeResult::Order(report)) = res.exchange else {
                panic!("Expected OrderStatusReport, got {:?}", res.exchange);
            };
            let cid = report.client_order_id.expect("client_order_id present");
            let oid: u64 = report.venue_order_id.as_str().parse().expect("numeric oid");

            // Extract wire cloid directly from the raw WS order action received by Mock Venue.
            let actions = state_for_test.actions();
            let wire_cloid = actions
                .iter()
                .find(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .and_then(|a| a["orders"][0]["c"].as_str())
                .expect("WS order payload must include cloid")
                .to_owned();

            // Verify byte-for-byte equality with SQLite order_intents.cloid and cloid index lookup.
            let db = ctx.intent_db().expect("intent_db enabled");
            let intents = db.list_order_intents().unwrap();
            let row = intents
                .iter()
                .find(|r| r.client_order_id == cid)
                .expect("order intent must be persisted in SQLite");
            assert_eq!(
                row.cloid, wire_cloid,
                "SQLite order_intents.cloid must match Hyperliquid WS wire cloid byte-for-byte"
            );
            assert_eq!(
                velo_venues::Cloid::from_client_order_id(cid).to_hex(),
                wire_cloid
            );
            let found_by_cloid = db
                .find_order_intent_by_cloid(&wire_cloid)
                .unwrap()
                .expect("find_order_intent_by_cloid must resolve the persisted order");
            assert_eq!(found_by_cloid.client_order_id, cid);

            *captured_s1.lock().unwrap() = Some((cid, wire_cloid, oid));
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });

    let (expected_cid, expected_cloid, expected_oid) = captured_order
        .lock()
        .unwrap()
        .clone()
        .expect("Session 1 must capture submitted order");

    // Session 2 (crash recovery): fresh LiveNodeHost using ONLY the persisted SQLite intent DB
    // + Mock Venue returning the open order identified by `oid` and `cloid`.
    let db_path_s2 = db_path.clone();
    run_isolated_local_test(move || async move {
        let state2 = MockVenueState::new();
        state2.open_orders.lock().unwrap().push(MockOpenOrder {
            oid: expected_oid,
            cloid: Some(expected_cloid.clone()),
            coin: "BTC".to_owned(),
            side: "B".to_owned(),
            limit_px: "49000.0".to_owned(),
            sz: "0.1".to_owned(),
            is_trigger: false,
            is_position_tpsl: false,
        });
        let (http_addr2, http_task2) = spawn_mock_http_server(Arc::clone(&state2)).await;
        let (ws_addr2, ws_task2) = spawn_mock_ws_server(Arc::clone(&state2)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg2 = make_live_config(http_addr2, ws_addr2, db_path_s2, None, None);
        let host2 = LiveNodeHost::build(&registry, cfg2).unwrap();

        host2
            .run_hosted(|ctx| async move {
                wait_until_running(&ctx).await;

                // Verify LiveNode startup reconciliation matched the venue order's cloid back
                // to the persisted ClientOrderId and updated its VenueOrderId + Accepted state.
                let cache = ctx.cache.borrow();
                let reconciled = cache
                    .order(&expected_cid)
                    .expect("persisted order must be present in Cache after restart");
                assert_eq!(
                    reconciled.venue_order_id(),
                    Some(nautilus_model::identifiers::VenueOrderId::from(
                        expected_oid.to_string().as_str()
                    )),
                    "reconciliation must bind venue_order_id via cloid match"
                );
                assert_eq!(
                    reconciled.status(),
                    nautilus_model::enums::OrderStatus::Accepted,
                    "reconciled open order must be Accepted"
                );
                Ok(())
            })
            .await
            .unwrap();

        http_task2.abort();
        ws_task2.abort();
    });
}

#[test]
fn order_intent_is_committed_in_sqlite_before_venue_receives_ws_frame() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join(".velo-testnet.sqlite3");
    let db_path_for_venue = db_path.clone();

    run_isolated_local_test(move || async move {
        let state = MockVenueState::new();
        *state.verify_sqlite_on_order.lock().unwrap() = Some(db_path_for_venue);
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        let state_check = Arc::clone(&state);
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;

            for i in 0..15 {
                let price = 48_000 + i * 10;
                let cmd = parse_command(&format!("limit buy 0.01 at {price}")).unwrap();
                let res = ctx.execute_manual_command(&cmd, Some("BTC")).await.unwrap();
                assert!(matches!(res.exchange, Some(ExchangeResult::Order(_))));
            }

            assert_eq!(
                state_check
                    .sqlite_missing_at_venue_recv
                    .load(Ordering::SeqCst),
                0,
                "Every order intent must be committed in SQLite WAL BEFORE the WS frame reaches the venue"
            );
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn persistence_fence_blocks_venue_submission_on_sqlite_write_failure() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join(".velo-testnet.sqlite3");
    let db_path_trigger = db_path.clone();

    run_isolated_local_test(move || async move {
        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        let state_check = Arc::clone(&state);
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;

            // Inject a genuine SQLite write failure via BEFORE INSERT trigger.
            {
                let raw = rusqlite::Connection::open(&db_path_trigger).unwrap();
                raw.execute_batch(
                    "CREATE TRIGGER fail_live_order_insert
                     BEFORE INSERT ON order_intents
                     BEGIN
                         SELECT RAISE(ABORT, 'simulated disk full');
                     END;",
                )
                .unwrap();
            }

            let actions_before = state_check.actions().len();
            let cmd = parse_command("limit buy 0.05 at 48500").unwrap();
            let err = ctx
                .execute_manual_command(&cmd, Some("BTC"))
                .await
                .expect_err("order must fail when SQLite intent persistence fails");
            assert_eq!(err.code, "order_rejected", "unexpected error: {err:?}");
            assert!(
                err.message.contains("Order intent persistence failed")
                    && err.message.contains("simulated disk full"),
                "unexpected persistence error message: {err:?}"
            );
            assert_eq!(
                state_check.actions().len(),
                actions_before,
                "Order with failed SQLite persistence must NEVER be sent to the venue"
            );

            // Now clear the transient SQLite failure and verify BOTH a normal opening order AND a
            // `reduce-only` exit order succeed (no permanent sticky failure lockup).
            {
                let raw = rusqlite::Connection::open(&db_path_trigger).unwrap();
                raw.execute_batch("DROP TRIGGER fail_live_order_insert;")
                    .unwrap();
            }

            let reduce_cmd = parse_command("limit sell 0.05 at 51500 reduce").unwrap();
            let reduce_res = ctx
                .execute_manual_command(&reduce_cmd, Some("BTC"))
                .await
                .expect("reduce-only order must succeed after transient SQLite recovery");
            assert!(matches!(
                reduce_res.exchange,
                Some(ExchangeResult::Order(_))
            ));

            let normal_cmd = parse_command("limit buy 0.02 at 48600").unwrap();
            let normal_res = ctx
                .execute_manual_command(&normal_cmd, Some("BTC"))
                .await
                .expect("normal order must succeed after transient SQLite recovery");
            assert!(matches!(
                normal_res.exchange,
                Some(ExchangeResult::Order(_))
            ));

            assert_eq!(
                state_check.actions().len(),
                actions_before + 2,
                "Both recovered orders (reduce-only + normal) must reach the venue"
            );
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn batch_order_list_sends_single_ws_action_with_persistence_and_partial_rejection() {
    use velo_command::{
        protocol::OrderBatchOutcome,
        strategy::{StrategyBatchOrder, StrategyExecutionEvent, StrategyTimeInForce},
    };
    use velod::bridge::{
        BridgeLiveWaiters, BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge,
    };

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join(".velo-testnet.sqlite3");
    let db_path_for_venue = db_path.clone();

    run_isolated_local_test(move || async move {
        let state = MockVenueState::new();
        *state.verify_sqlite_on_order.lock().unwrap() = Some(db_path_for_venue);
        *state.reject_price_exact.lock().unwrap() = Some("49200".to_owned());
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        let state_check = Arc::clone(&state);
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;

            let btc = ctx.resolve_instrument("BTC").unwrap();
            let sid = StrategyId::from("VELO-STRAT-BATCH-TEST");
            let (market_tx, _market_rx) = mpsc::channel(64);
            let (exec_tx, mut exec_rx) = mpsc::unbounded_channel();
            let bridge = VeloStrategyBridge::new_live(
                sid,
                BridgeSubscriptions {
                    instrument_id: btc.id(),
                    quotes: false,
                    trades: false,
                    book_deltas: false,
                    bar_types: vec![],
                },
                market_tx,
                exec_tx,
                BridgeLiveWaiters::new(),
                ctx.risk_gate(),
                velod::engine_adapters::intent_store_from_db(ctx.intent_db()),
                BridgeTelemetry::default(),
            );
            ctx.attach_strategy(bridge).unwrap();

            let legs = vec![
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "49000".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "49100".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                // This leg matches reject_price_exact = "49200" -> venue rejects ONLY this leg!
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "49200".into(),
                    tif: Some(StrategyTimeInForce::Alo),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Sell,
                    amount: "0.01".into(),
                    price: "51000".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Sell,
                    amount: "0.01".into(),
                    price: "51100".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
            ];

            let db = ctx.intent_db().unwrap();
            let writes_before = db.write_count();
            let intents_before = db.list_order_intents().unwrap().len();
            let batch = ctx.execute_strategy_batch(sid, &legs, &btc).await.unwrap();
            assert_eq!(batch.orders.len(), 5);
            assert_eq!(batch.accepted, 4, "expected 4 accepted legs: {batch:?}");
            assert_eq!(batch.rejected, 1, "expected 1 rejected leg: {batch:?}");
            assert_eq!(batch.denied, 0);
            assert_eq!(batch.unknown, 0);

            // Verify exact per-leg statuses and error reporting
            assert!(matches!(
                batch.orders[0].outcome,
                OrderBatchOutcome::Accepted(_)
            ));
            assert!(matches!(
                batch.orders[1].outcome,
                OrderBatchOutcome::Accepted(_)
            ));
            match &batch.orders[2].outcome {
                OrderBatchOutcome::Rejected(err) => {
                    assert_eq!(err.code, "order_rejected");
                    assert!(err.message.contains("Post only"));
                }
                other => panic!("expected leg 2 Rejected, got {other:?}"),
            }
            assert!(matches!(
                batch.orders[3].outcome,
                OrderBatchOutcome::Accepted(_)
            ));
            assert!(matches!(
                batch.orders[4].outcome,
                OrderBatchOutcome::Accepted(_)
            ));

            // 1. Verify Hyperliquid received ALL 5 orders in ONE single WS `order` action!
            let order_actions: Vec<Value> = state_check
                .actions()
                .into_iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .collect();
            assert_eq!(
                order_actions.len(),
                1,
                "5-order batch must consume exactly 1 WS order action, got {}",
                order_actions.len()
            );
            assert_eq!(order_actions[0]["grouping"].as_str(), Some("na"));
            let wire_orders = order_actions[0]["orders"].as_array().unwrap();
            assert_eq!(wire_orders.len(), 5);

            // 2. Verify persistence fence ensured ALL 5 intents were in SQLite BEFORE WS frame arrived
            assert_eq!(
                state_check
                    .sqlite_missing_at_venue_recv
                    .load(Ordering::SeqCst),
                0
            );

            // 3. Verify rejected leg intent was cleaned up from SQLite (`on_order_rejected` ->
            //    `cleanup_terminal`), leaving +4 accepted intents with exact wire cloids, and
            //    total SQLite writes = 5 `add_order` + 1 `delete_order` (zero writes on the 4 ACKs).
            let intents = db.list_order_intents().unwrap();
            assert_eq!(
                intents.len() - intents_before,
                4,
                "Rejected leg intent must be deleted from SQLite, leaving 4 new accepted intents"
            );
            assert_eq!(
                db.write_count() - writes_before,
                6,
                "5 add_order + 1 delete_order (rejected leg) = 6 writes; 4 ACKs perform 0 writes"
            );
            let rejected_cid = ClientOrderId::from(batch.orders[2].client_order_id.as_str());
            assert!(
                intents.iter().all(|r| r.client_order_id != rejected_cid),
                "Rejected leg intent must not remain in SQLite"
            );
            for idx in [0usize, 1, 3, 4] {
                let cid = ClientOrderId::from(batch.orders[idx].client_order_id.as_str());
                let wire_cloid = wire_orders[idx]["c"].as_str().unwrap();
                let row = intents
                    .iter()
                    .find(|r| r.client_order_id == cid)
                    .expect("accepted batch leg intent must exist in SQLite");
                assert_eq!(row.cloid, wire_cloid);
            }

            // 4. Verify strategy execution callback channel received 4 OrderAccepted + 1 OrderRejected
            let mut accepted_evts = 0usize;
            let mut rejected_evts = 0usize;
            while let Ok(ev) = exec_rx.try_recv() {
                match ev {
                    StrategyExecutionEvent::OrderAccepted(_) => accepted_evts += 1,
                    StrategyExecutionEvent::OrderRejected(_) => rejected_evts += 1,
                    _ => {}
                }
            }
            assert_eq!(accepted_evts, 4);
            assert_eq!(rejected_evts, 1);

            ctx.remove_strategy(&sid).unwrap();
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn batch_market_orders_apply_independent_per_leg_slippage_caps_on_wire() {
    use tokio::sync::mpsc;
    use velo_command::{
        protocol::OrderBatchOutcome,
        strategy::{StrategyBatchOrder, StrategyTimeInForce},
    };
    use velod::bridge::{
        BridgeLiveWaiters, BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge,
    };

    run_isolated_local_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("intents.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        let state_check = Arc::clone(&state);
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;

            let btc = ctx.resolve_instrument("BTC").unwrap();
            // Seed deterministic exact bid=50000.00 / ask=50000.00 quote in LiveNode Cache
            // so each market leg's outbound Hyperliquid IOC limit price is exact.
            let now_ns = get_atomic_clock_realtime().get_time_ns();
            ctx.cache
                .borrow_mut()
                .add_quote(QuoteTick::new(
                    btc.id(),
                    Price::from("49999.00"),
                    Price::from("50000.00"),
                    Quantity::from("1.0000"),
                    Quantity::from("1.0000"),
                    now_ns,
                    now_ns,
                ))
                .unwrap();

            let sid = StrategyId::from("VELO-STRAT-BATCH-SLIPPAGE");
            let (market_tx, _market_rx) = mpsc::channel(64);
            let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
            let bridge = VeloStrategyBridge::new_live(
                sid,
                BridgeSubscriptions {
                    instrument_id: btc.id(),
                    quotes: false,
                    trades: false,
                    book_deltas: false,
                    bar_types: vec![],
                },
                market_tx,
                exec_tx,
                BridgeLiveWaiters::new(),
                ctx.risk_gate(),
                velod::engine_adapters::intent_store_from_db(ctx.intent_db()),
                BridgeTelemetry::default(),
            );
            ctx.attach_strategy(bridge).unwrap();

            // Batch containing 4 market legs with DIFFERENT slippage settings + 1 limit leg:
            //   leg 0: BUY market 10 bps  -> 50000 * (1 + 0.001) = 50050
            //   leg 1: BUY market 200 bps -> 50000 * (1 + 0.020) = 51000
            //   leg 2: BUY market default (50 bps)  -> 50000 * (1 + 0.005) = 50250
            //   leg 3: SELL market 20 bps -> 50000 * (1 - 0.002) = 49900
            //   leg 4: BUY limit @ 48000  -> 48000 (unaffected by slippage)
            let legs = vec![
                StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    slippage_bps: Some(10),
                    reduce_only: false,
                },
                StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    slippage_bps: Some(200),
                    reduce_only: false,
                },
                StrategyBatchOrder::Market {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    slippage_bps: None,
                    reduce_only: false,
                },
                StrategyBatchOrder::Market {
                    side: OrderSide::Sell,
                    amount: "0.01".into(),
                    slippage_bps: Some(20),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48000".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
            ];

            let batch = ctx.execute_strategy_batch(sid, &legs, &btc).await.unwrap();
            assert_eq!(batch.orders.len(), 5);
            assert_eq!(batch.filled, 4, "4 IOC market legs should fill: {batch:?}");
            assert_eq!(batch.accepted, 1, "1 GTC limit leg should rest accepted: {batch:?}");
            assert!(
                batch.orders[..4]
                    .iter()
                    .all(|o| matches!(o.outcome, OrderBatchOutcome::Filled(_)))
            );
            assert!(matches!(batch.orders[4].outcome, OrderBatchOutcome::Accepted(_)));

            let order_actions: Vec<Value> = state_check
                .actions()
                .into_iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .collect();
            assert_eq!(order_actions.len(), 1, "Must pack into 1 WS order action");
            let wire_orders = order_actions[0]["orders"].as_array().unwrap();
            assert_eq!(wire_orders.len(), 5);

            let wire_prices: Vec<&str> = wire_orders
                .iter()
                .map(|o| o["p"].as_str().unwrap())
                .collect();
            assert_eq!(
                wire_prices,
                vec!["50050", "51000", "50250", "49899", "48000"],
                "Each market leg must derive its outbound IOC limit price from its own slippage_bps cap"
            );
            for (idx, order) in wire_orders.iter().take(4).enumerate() {
                assert_eq!(
                    order["t"]["limit"]["tif"].as_str(),
                    Some("Ioc"),
                    "Market leg {idx} must be IOC"
                );
            }
            assert_eq!(
                wire_orders[4]["t"]["limit"]["tif"].as_str(),
                Some("Gtc"),
                "Limit leg must retain GTC"
            );

            ctx.remove_strategy(&sid).unwrap();
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn mixed_single_and_batch_submissions_share_per_leg_submit_rate_limit() {
    use tokio::sync::mpsc;
    use velo_command::strategy::{StrategyBatchOrder, StrategyTimeInForce};
    use velod::bridge::{
        BridgeLiveWaiters, BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge,
    };

    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("intents.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let mut cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        // Tight per-leg submit rate limit: 5 order legs per second shared across single + batch.
        cfg.max_order_submit_rate = Some("5/00:00:01".to_owned());
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        let state_check = Arc::clone(&state);
        host.run_hosted(|ctx| async move {
            wait_until_running(&ctx).await;

            let btc = ctx.resolve_instrument("BTC").unwrap();
            let sid = StrategyId::from("VELO-STRAT-RATE-LIMIT");
            let (market_tx, _market_rx) = mpsc::channel(64);
            let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
            let bridge = VeloStrategyBridge::new_live(
                sid,
                BridgeSubscriptions {
                    instrument_id: btc.id(),
                    quotes: false,
                    trades: false,
                    book_deltas: false,
                    bar_types: vec![],
                },
                market_tx,
                exec_tx,
                BridgeLiveWaiters::new(),
                ctx.risk_gate(),
                velod::engine_adapters::intent_store_from_db(ctx.intent_db()),
                BridgeTelemetry::default(),
            );
            ctx.attach_strategy(bridge).unwrap();

            // 1. Submit 2 single orders -> uses 2/5 legs.
            let single1 = parse_command("limit buy 0.01 at 48000").unwrap();
            ctx.execute_manual_command(&single1, Some("BTC"))
                .await
                .expect("1st single order (1/5) must succeed");
            let single2 = parse_command("limit buy 0.01 at 48010").unwrap();
            ctx.execute_manual_command(&single2, Some("BTC"))
                .await
                .expect("2nd single order (2/5) must succeed");

            // 2. Submit a 3-leg batch -> uses 2 + 3 = 5/5 legs (packs into 1 WS action).
            let batch3 = vec![
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48100".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48110".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48120".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
            ];
            let res3 = ctx
                .execute_strategy_batch(sid, &batch3, &btc)
                .await
                .expect("3-leg batch (5/5) must succeed");
            assert_eq!(res3.accepted, 3);

            let actions_at_cap = state_check
                .actions()
                .into_iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .count();
            assert_eq!(actions_at_cap, 3, "2 single + 1 batch = 3 WS order actions");

            // 3. Next single order (6 > 5) AND next 2-leg batch (7 > 5) must both be denied
            //    BEFORE reaching the venue!
            let single3 = parse_command("limit buy 0.01 at 48020").unwrap();
            let err_single = ctx
                .execute_manual_command(&single3, Some("BTC"))
                .await
                .expect_err("6th leg in 1s window must be denied");
            assert_eq!(err_single.code, "order_denied");
            assert!(
                err_single
                    .message
                    .contains("Order submit rate limit exceeded")
            );

            let batch2 = vec![
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48200".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48210".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
            ];
            let err_batch = ctx
                .execute_strategy_batch(sid, &batch2, &btc)
                .await
                .expect_err("Over-limit batch must be denied by per-leg submit rate limit");
            assert_eq!(err_batch.code, "order_denied");

            let actions_after_denials = state_check
                .actions()
                .into_iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .count();
            assert_eq!(
                actions_after_denials, actions_at_cap,
                "Rate-limited orders/batches must not reach the venue"
            );

            // 4. Once the 1s sliding window expires, a 4-leg batch succeeds.
            tokio::time::sleep(Duration::from_millis(1_050)).await;
            let batch4 = vec![
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48300".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48310".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48320".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
                StrategyBatchOrder::Limit {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "48330".into(),
                    tif: Some(StrategyTimeInForce::Gtc),
                    reduce_only: false,
                },
            ];
            let res4 = ctx
                .execute_strategy_batch(sid, &batch4, &btc)
                .await
                .expect("4-leg batch must succeed after sliding window resets");
            assert_eq!(res4.accepted, 4);

            ctx.remove_strategy(&sid).unwrap();
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn normal_tpsl_blocks_parent_when_child_sqlite_write_fails() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("normal_tpsl_child_fail.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(http_addr, ws_addr, db_path.clone(), None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);
        let db_path_check = db_path.clone();

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // Abort ONLY the SL child write; parent + TP would otherwise succeed.
            {
                let raw = rusqlite::Connection::open(&db_path_check).unwrap();
                raw.execute_batch(
                    "CREATE TRIGGER fail_sl_child_intent
                     BEFORE INSERT ON order_intents
                     WHEN NEW.client_order_id LIKE 'VELO-SL-%'
                     BEGIN
                         SELECT RAISE(ABORT, 'simulated SL child SQLite failure');
                     END;",
                )
                .unwrap();
            }

            let bracket = parse_command("limit buy 0.05 at 49000 sl 45000 tp 55000").unwrap();
            let err = ctx
                .execute_manual_command(&bracket, Some("BTC"))
                .await
                .expect_err("NormalTpsl parent must be blocked when a TP/SL child fails SQLite persistence");
            assert!(
                err.message.contains("SQLite")
                    || err.message.contains("persisted")
                    || err.message.contains("simulated SL child SQLite failure"),
                "expected persistence failure reason, got: {err:?}"
            );

            let order_actions = state_check
                .actions()
                .into_iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .count();
            assert_eq!(
                order_actions, 0,
                "parent MUST NOT be dispatched to mock venue when SL child failed persistence"
            );

            // Atomic OrderList rollback + rejection cleanup must leave 0 orphan bracket intents in SQLite.
            let db = ctx.intent_db().unwrap();
            let _ = db.flush_writes();
            let bracket_intents: Vec<_> = db
                .list_order_intents()
                .unwrap()
                .into_iter()
                .filter(|i| i.client_order_id.as_str().starts_with("VELO-"))
                .collect();
            assert!(
                bracket_intents.is_empty(),
                "no orphan parent/child intent may remain in SQLite after bracket persistence failure, got: {bracket_intents:?}"
            );

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn normal_tpsl_waits_for_all_children_persisted_and_fences_child_dispatch_on_parent_fill() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("normal_tpsl_delayed_child.sqlite3");

        let state = MockVenueState::new();
        *state.verify_sqlite_on_order.lock().unwrap() = Some(db_path.clone());
        // Parent + SL + TP = 3 intent rows MUST all be committed in SQLite BEFORE mock venue sees parent!
        state
            .verify_sqlite_min_intents_on_order
            .store(3, Ordering::SeqCst);
        // Immediately fill the parent order at mock venue to trigger `spawn_staged_children`!
        state
            .fill_first_non_trigger_order
            .store(true, Ordering::SeqCst);

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(http_addr, ws_addr, db_path.clone(), None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);
        let db_path_lock = db_path.clone();

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // Hold a brief SQLite IMMEDIATE write lock on a separate thread so the background
            // writer thread cannot commit the bracket intents until the lock releases (simulating
            // delayed child persistence). The parent WS dispatch must wait on the group fence!
            let (lock_acquired_tx, lock_acquired_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let lock_thread = std::thread::spawn(move || {
                let mut conn = rusqlite::Connection::open(&db_path_lock).unwrap();
                conn.busy_timeout(Duration::from_secs(5)).unwrap();
                let tx = conn
                    .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                    .unwrap();
                let _ = lock_acquired_tx.send(());
                std::thread::sleep(Duration::from_millis(80));
                tx.commit().unwrap();
            });
            lock_acquired_rx.recv().unwrap();

            let bracket = parse_command("limit buy 0.05 at 49000 sl 45000 tp 55000").unwrap();
            ctx.execute_manual_command(&bracket, Some("BTC"))
                .await
                .expect("NormalTpsl bracket must succeed once delayed SQLite persistence commits");
            lock_thread.join().unwrap();

            // Wait for parent fill -> `spawn_staged_children` to dispatch the 2 TP/SL trigger orders.
            let mut dispatched_children = false;
            for _ in 0..60 {
                let order_actions: Vec<Value> = state_check
                    .actions()
                    .into_iter()
                    .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                    .collect();
                if order_actions.len() >= 2 {
                    let parent_orders = order_actions[0]
                        .get("orders")
                        .and_then(Value::as_array)
                        .unwrap();
                    let child_orders = order_actions[1]
                        .get("orders")
                        .and_then(Value::as_array)
                        .unwrap();
                    assert_eq!(parent_orders.len(), 1, "first WS action must be parent leg");
                    assert_eq!(
                        child_orders.len(),
                        2,
                        "second WS action after parent fill must dispatch both SL and TP children"
                    );
                    assert!(
                        child_orders.iter().all(|o| o.pointer("/t/trigger").is_some()),
                        "dispatched children must be TP/SL trigger orders: {child_orders:?}"
                    );
                    dispatched_children = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(
                dispatched_children,
                "timed out waiting for parent fill to trigger staged TP/SL child dispatch; actions={:?}",
                state_check.actions()
            );

            assert_eq!(
                state_check
                    .sqlite_missing_at_venue_recv
                    .load(Ordering::SeqCst),
                0,
                "ALL 3 bracket intents (parent + SL + TP) must be committed in SQLite BEFORE mock venue receives parent or children"
            );

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn live_manual_closes_use_fresh_venue_positions_and_never_fall_back_to_stale_cache() {
    use velo_command::protocol::CloseBatchOutcome;

    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        state.btc_sz_decimals.store(5, Ordering::SeqCst);
        state.enable_hip3_dex.store(true, Ordering::SeqCst);
        *state.position_szi.lock().unwrap() = "0.01330".to_owned();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        let db_path = dir.path().join("manual_close.sqlite3");
        let cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let btc = ctx.resolve_instrument("BTC").unwrap();
            let cached_qty: Decimal = ctx
                .cache
                .borrow()
                .positions_open(None, Some(&btc.id()), None, None, None)
                .into_iter()
                .map(|p| p.quantity.as_decimal())
                .sum();
            assert_eq!(cached_qty, Decimal::new(1330, 5));

            // Only the venue knows that 0.01282 BTC was already closed.
            let close_all = parse_command("close all").unwrap();
            let close = parse_command("close").unwrap();
            ctx.resolve_instrument("xyz:TSLA").unwrap();
            for scope in [Some("BTC"), None] {
                // A scoped BTC close must ignore an open position on another DEX.
                *state.hip3_position_szi.lock().unwrap() =
                    if scope.is_some() { "2" } else { "0" }.to_owned();
                *state.position_szi.lock().unwrap() = "0.00048".to_owned();
                let result = ctx.execute_manual_command(&close_all, scope).await.unwrap();
                let Some(ExchangeResult::CloseBatch(batch)) = result.exchange else {
                    panic!("expected close batch, got: {result:?}");
                };
                assert_eq!(batch.items.len(), 1);
                let CloseBatchOutcome::Submitted(report) = &batch.items[0].outcome else {
                    panic!("expected a submitted close, got: {batch:?}");
                };
                assert_eq!(report.instrument_id, btc.id());
                assert_eq!(report.quantity, Quantity::from("0.00048"));
                assert_eq!(report.order_status, OrderStatus::Filled);
                assert_eq!(report.filled_qty, report.quantity);
                assert!(!batch.items[0].outcome.is_incomplete());

                // A second close must not sell the remaining *cached* quantity.
                *state.position_szi.lock().unwrap() = "0".to_owned();
                let retry = ctx.execute_manual_command(&close_all, scope).await.unwrap();
                let Some(ExchangeResult::CloseBatch(empty)) = retry.exchange else {
                    panic!("expected flat close batch, got: {retry:?}");
                };
                assert!(empty.items.is_empty());
            }
            let flat = ctx
                .execute_manual_command(&close, Some("BTC"))
                .await
                .unwrap_err();
            assert_eq!(flat.code, "no_open_position");

            // Both direct and percentage closes must size off a new snapshot.
            *state.position_szi.lock().unwrap() = "0.00096".to_owned();
            let half = parse_command("close 50%").unwrap();
            ctx.execute_manual_command(&half, Some("BTC"))
                .await
                .unwrap();
            *state.position_szi.lock().unwrap() = "0.00048".to_owned();
            let oversized = parse_command("close 0.01330").unwrap();
            let err = ctx
                .execute_manual_command(&oversized, Some("BTC"))
                .await
                .unwrap_err();
            assert_eq!(err.code, "invalid_input");
            ctx.execute_manual_command(&close, Some("BTC"))
                .await
                .unwrap();

            // A venue short overrides the stale long in the local ledger.
            *state.position_szi.lock().unwrap() = "-0.00048".to_owned();
            ctx.execute_manual_command(&close, Some("BTC"))
                .await
                .unwrap();

            // A malformed clearinghouse snapshot must not be treated as flat or replaced
            // with local positions, even for a read-only query.
            *state.position_szi.lock().unwrap() = "invalid".to_owned();
            let query = parse_command("query positions").unwrap();
            for (command, scope) in [
                (&query, Some("BTC")),
                (&query, None),
                (&close, Some("BTC")),
                (&close_all, Some("BTC")),
                (&close_all, None),
            ] {
                ctx.execute_manual_command(command, scope)
                    .await
                    .expect_err("invalid live snapshot must fail closed");
            }

            let orders: Vec<_> = state
                .actions()
                .into_iter()
                .filter(|action| action["type"] == "order")
                .collect();
            assert_eq!(
                orders.len(),
                5,
                "unexpected retry or missing close: {orders:?}"
            );
            for (index, action) in orders.into_iter().enumerate() {
                let wire_orders = action["orders"].as_array().unwrap();
                assert_eq!(wire_orders.len(), 1);
                let order = &wire_orders[0];
                assert_eq!(order["a"], 0, "only BTC should be closed");
                assert_eq!(order["s"], "0.00048");
                assert_eq!(order["b"], index == 4, "sell longs and buy back shorts");
                assert_eq!(order["r"], true, "must be reduce-only");
                assert_eq!(order["t"]["limit"]["tif"], "Ioc");
            }
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn live_manual_close_all_reconciles_a_filled_ioc_marker_with_a_canceled_remainder() {
    use velo_command::protocol::CloseBatchOutcome;

    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        state.btc_sz_decimals.store(5, Ordering::SeqCst);
        *state.position_szi.lock().unwrap() = "0.01330".to_owned();
        // The position can shrink between the authoritative snapshot and execution.
        *state.partial_fill_ioc_qty.lock().unwrap() = Some("0.00048".to_owned());
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        let db_path = dir.path().join("manual_partial_ioc.sqlite3");
        let cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let close_all = parse_command("close all").unwrap();
            let result = ctx
                .execute_manual_command(&close_all, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::CloseBatch(batch)) = result.exchange else {
                panic!("expected close batch, got: {result:?}");
            };
            assert_eq!(batch.items.len(), 1);
            let CloseBatchOutcome::Submitted(report) = &batch.items[0].outcome else {
                panic!("expected close receipt, got: {batch:?}");
            };
            assert!(batch.items[0].outcome.is_incomplete());
            assert_eq!(report.order_status, OrderStatus::Canceled);
            assert_eq!(report.quantity, Quantity::from("0.01330"));
            assert_eq!(report.filled_qty, Quantity::from("0.00048"));

            let orders = parse_command("query orders for BTC").unwrap();
            let result = ctx.execute_manual_command(&orders, None).await.unwrap();
            let Some(ExchangeResult::Orders(open)) = result.exchange else {
                panic!("expected open orders, got: {result:?}");
            };
            assert!(open.is_empty(), "terminal IOC still open: {open:?}");

            let fills = parse_command("query fills for BTC").unwrap();
            let direct = ctx.execute_manual_command(&fills, None).await.unwrap();
            assert!(
                matches!(direct.exchange, Some(ExchangeResult::Fills(rows)) if rows.is_empty())
            );
            let fills = parse_command("query ledger fills for BTC").unwrap();
            let result = ctx.execute_manual_command(&fills, None).await.unwrap();
            let Some(ExchangeResult::Fills(fills)) = result.exchange else {
                panic!("expected fills, got: {result:?}");
            };
            let mut matching = fills
                .iter()
                .filter(|fill| fill.venue_order_id == report.venue_order_id);
            assert_eq!(matching.next().unwrap().last_qty, Quantity::from("0.00048"));
            assert!(
                matching.next().is_none(),
                "must not infer a fill for the remainder"
            );
            assert_eq!(
                state.next_oid.load(Ordering::SeqCst),
                90_001,
                "must not automatically retry"
            );
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn close_all_and_native_twap_enforce_per_leg_submit_rate_without_stale_recovery_attempts() {
    use velo_command::protocol::CloseBatchOutcome;

    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("close_all_twap_rate.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let mut cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        cfg.max_order_submit_rate = Some("1/00:00:01".to_owned());
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // 1. Consume the 1/1s submit rate quota with a normal limit order.
            let open_order = parse_command("limit buy 0.01 at 48000").unwrap();
            ctx.execute_manual_command(&open_order, Some("BTC"))
                .await
                .expect("1st order (1/1s) must succeed");
            let order_actions_after_first = state_check
                .actions()
                .into_iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .count();
            assert_eq!(order_actions_after_first, 1);

            // 2. `close all` MUST enforce the same per-leg submit rate quota as normal `close`.
            let close_all = parse_command("close all").unwrap();
            let close_res = ctx
                .execute_manual_command(&close_all, Some("BTC"))
                .await
                .expect("close all returns per-position CloseBatchResult");
            let Some(ExchangeResult::CloseBatch(batch)) = close_res.exchange else {
                panic!("expected CloseBatch result, got: {close_res:?}");
            };
            assert_eq!(batch.items.len(), 1, "mock venue seeded 1 open BTC position");
            match &batch.items[0].outcome {
                CloseBatchOutcome::Failed(err) => {
                    assert_eq!(err.code, "order_denied");
                    assert!(
                        err.message.contains("Order submit rate limit exceeded"),
                        "unexpected close all failure: {err:?}"
                    );
                }
                other => panic!("expected rate-limited CloseBatchOutcome::Failed, got: {other:?}"),
            }
            let order_actions_after_close_all = state_check
                .actions()
                .into_iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .count();
            assert_eq!(
                order_actions_after_close_all, order_actions_after_first,
                "rate-limited close all must not dispatch an order to the venue"
            );

            // 3. Opening native TWAP denied by submit rate limit MUST NOT leave a stale pending
            //    attempt in SQLite or `query recovery`.
            let twap_cmd = parse_command("twap buy 0.01 over 5").unwrap();
            let twap_err = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .expect_err("rate-limited opening native TWAP must be denied");
            assert_eq!(twap_err.code, "order_denied");
            assert!(
                twap_err.message.contains("Order submit rate limit exceeded"),
                "unexpected TWAP rate limit error: {twap_err:?}"
            );

            let pending_native = ctx
                .intent_db()
                .unwrap()
                .pending_native_attempts()
                .unwrap();
            assert!(
                pending_native.is_empty(),
                "rate-limited TWAP must not leave pending native_order_attempts: {pending_native:?}"
            );
            let recovery_cmd = parse_command("query recovery").unwrap();
            let recovery_res = ctx
                .execute_manual_command(&recovery_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::RecoveryStatus(status)) = recovery_res.exchange else {
                panic!("expected RecoveryStatus, got: {recovery_res:?}");
            };
            assert_eq!(
                status.native_unconfirmed_count, 0,
                "query recovery must report 0 unconfirmed native attempts after rate-limited TWAP: {status:?}"
            );
            assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);
            let twap_actions = state_check
                .actions()
                .into_iter()
                .filter(|a| a.get("type").and_then(Value::as_str) == Some("twapOrder"))
                .count();
            assert_eq!(twap_actions, 0, "rate-limited TWAP must not reach venue");

            // 4. After the 1s sliding window resets, `close all` succeeds normally.
            tokio::time::sleep(Duration::from_millis(1_050)).await;
            let close_ok = ctx
                .execute_manual_command(&close_all, Some("BTC"))
                .await
                .expect("close all after rate window reset must succeed");
            let Some(ExchangeResult::CloseBatch(ok_batch)) = close_ok.exchange else {
                panic!("expected CloseBatch result, got: {close_ok:?}");
            };
            assert_eq!(ok_batch.items.len(), 1);
            assert!(
                matches!(ok_batch.items[0].outcome, CloseBatchOutcome::Submitted(_)),
                "expected CloseBatchOutcome::Submitted after window reset, got: {:?}",
                ok_batch.items[0].outcome
            );

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn normal_tpsl_children_still_dispatch_after_260_unrelated_sqlite_failures_evict_history() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("normal_tpsl_eviction_proof.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(http_addr, ws_addr, db_path.clone(), None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);
        let db_path_check = db_path.clone();

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // 1. Submit a resting NormalTpsl bracket in the background on LocalSet: parent rests on
            //    mock venue and latches its shared group PersistenceBarrier `verified = true` for
            //    parent + SL + TP, while SL/TP remain staged waiting for the parent fill.
            let bracket = parse_command("limit buy 0.05 at 49000 sl 45000 tp 55000").unwrap();
            let ctx_submit = ctx.clone();
            let bracket_task = tokio::task::spawn_local(async move {
                ctx_submit.execute_manual_command(&bracket, Some("BTC")).await
            });

            // Wait until the resting parent order arrives at mock venue (proof parent passed fence!).
            let mut parent_open = None;
            for _ in 0..80 {
                if let Some(open) = state_check.open_orders.lock().unwrap().first().cloned() {
                    parent_open = Some(open);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let parent_open = parent_open.expect("resting parent order must arrive at mock venue");
            let parent_cloid = parent_open
                .cloid
                .clone()
                .expect("resting parent must carry CLOID");

            // 2. Trigger >= 265 distinct unrelated SQLite write failure ranges to overflow
            //    MAX_FAILED_SEQ_RANGES (256) and push `evicted_failed_through_seq` past the
            //    original bracket's committed sequence range!
            {
                let raw = rusqlite::Connection::open(&db_path_check).unwrap();
                raw.execute_batch(
                    "CREATE TRIGGER fail_unrelated_intents
                     BEFORE INSERT ON order_intents
                     WHEN NEW.client_order_id LIKE 'VELO-UNRELATED-FAIL-%'
                     BEGIN
                         SELECT RAISE(ABORT, 'simulated unrelated transient failure');
                     END;",
                )
                .unwrap();
            }

            let db = ctx.intent_db().unwrap();
            let fence = db.persistence_fence();
            for i in 0..265u32 {
                let failing_order = OrderAny::Limit(LimitOrder::new(
                    TraderId::from("TRADER-001"),
                    StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    ClientOrderId::from(format!("VELO-UNRELATED-FAIL-{i:03}").as_str()),
                    OrderSide::Buy,
                    Quantity::from("0.0100"),
                    Price::from("48000.00"),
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
                db.add_order(&failing_order, None).unwrap();
                let fail_seq = fence.current_seq();
                // Wait for each failure to register as a distinct failed_ranges entry!
                assert!(fence.wait_persisted(fail_seq).await.is_err());
            }

            // 3. Recover SQLite (drop trigger) and verify normal writes commit again.
            {
                let raw = rusqlite::Connection::open(&db_path_check).unwrap();
                raw.execute_batch("DROP TRIGGER fail_unrelated_intents;")
                    .unwrap();
            }
            let recovered_order = OrderAny::Limit(LimitOrder::new(
                TraderId::from("TRADER-001"),
                StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                ClientOrderId::from("VELO-RECOVERED-AFTER-265"),
                OrderSide::Buy,
                Quantity::from("0.0100"),
                Price::from("48000.00"),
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
            db.add_order(&recovered_order, None).unwrap();
            fence
                .wait_persisted(fence.current_seq())
                .await
                .expect("DB must be recovered before delayed parent fill");

            // 4. Now fill the long-resting parent order via mock WS `userEvents`!
            //    Both TP and SL staged children MUST still dispatch cleanly despite >256
            //    intervening failure evictions!
            state_check.push_ws_event(json!({
                "channel": "userEvents",
                "data": {
                    "fills": [{
                        "coin": "BTC",
                        "px": parent_open.limit_px,
                        "sz": parent_open.sz,
                        "side": parent_open.side,
                        "time": 1_700_000_000_100u64,
                        "startPosition": "0.1",
                        "dir": "Open Long",
                        "closedPnl": "0.0",
                        "hash": "0x02",
                        "oid": parent_open.oid,
                        "crossed": false,
                        "fee": "0.0",
                        "tid": parent_open.oid + 100,
                        "feeToken": "USDC",
                        "cloid": parent_cloid,
                    }]
                }
            }));

            let mut dispatched_children = false;
            for _ in 0..60 {
                let order_actions: Vec<Value> = state_check
                    .actions()
                    .into_iter()
                    .filter(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                    .collect();
                if order_actions.len() >= 2 {
                    let child_orders = order_actions[1]
                        .get("orders")
                        .and_then(Value::as_array)
                        .unwrap();
                    assert_eq!(
                        child_orders.len(),
                        2,
                        "both TP and SL children must dispatch after delayed parent fill"
                    );
                    assert!(
                        child_orders.iter().all(|o| o.pointer("/t/trigger").is_some()),
                        "dispatched children must be TP/SL trigger orders: {child_orders:?}"
                    );
                    dispatched_children = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(
                dispatched_children,
                "staged TP/SL children were falsely blocked after >256 unrelated failure evictions! actions={:?}",
                state_check.actions()
            );
            bracket_task
                .await
                .unwrap()
                .expect("NormalTpsl bracket command must complete cleanly once staged children ACK");

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn opening_native_twap_holds_exposure_until_terminal_while_reduce_only_succeeds() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("native_twap_exposure.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        let registry = VenueRegistry::with_defaults();
        // Existing mock position = 0.1 BTC @ ~50,000 = $5,000 observed exposure.
        // Set max_market_exposure = $30,000 -> $25,000 remaining headroom!
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(30_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // 1. Opening TWAP #1: 0.4 BTC @ 50,000 = $20,000 ($5k + $20k = $25k <= $30k) -> OK!
            let twap1_cmd = parse_command("twap buy 0.4 over 5").unwrap();
            let twap1_res = ctx
                .execute_manual_command(&twap1_cmd, Some("BTC"))
                .await
                .expect("first opening TWAP within exposure limit must succeed");
            let twap1_id = match twap1_res.exchange {
                Some(ExchangeResult::TwapPlaced(p)) => p.twap_id,
                other => panic!("expected TwapPlaced, got: {other:?}"),
            };

            // 2. Immediately submit Opening TWAP #2: 0.2 BTC @ 50,000 = $10,000.
            //    Total = $5k + $20k (reserved TWAP #1) + $10k = $35k > $30k -> MUST BE REJECTED!
            let twap2_cmd = parse_command("twap buy 0.2 over 5").unwrap();
            let err2 = ctx
                .execute_manual_command(&twap2_cmd, Some("BTC"))
                .await
                .expect_err("second concurrent opening TWAP exceeding max_market_exposure must be denied");
            assert_eq!(err2.code, "risk_market_limit", "got: {err2:?}");
            assert_eq!(
                ctx.recovery_status().native_unconfirmed_count,
                0,
                "rejected TWAP must not leave a stale pending native attempt"
            );

            // 3. Reduce-only TWAP MUST still succeed while opening exposure is reserved, and must
            //    not leak any exposure reservation.
            let reduce_cmd = parse_command("twap sell 0.05 over 5 reduce").unwrap();
            let reduce_res = ctx
                .execute_manual_command(&reduce_cmd, Some("BTC"))
                .await
                .expect("reduce-only TWAP must succeed even near max_market_exposure");
            assert!(matches!(
                reduce_res.exchange,
                Some(ExchangeResult::TwapPlaced(p)) if p.reduce_only
            ));

            // 4. Cancel TWAP #1 -> cancel ACK alone holds reservation until venue `twapHistory`
            //    confirms terminal `terminated` with `executedSz: 0` -> Opening TWAP #2 ($10k) succeeds!
            let cancel1_cmd = parse_command(&format!("cancel twap {twap1_id}")).unwrap();
            ctx.execute_manual_command(&cancel1_cmd, Some("BTC"))
                .await
                .expect("cancel twap 1 must succeed");
            state_check.twap_history.lock().unwrap().push(json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.4",
                    "executedSz": "0.0",
                    "executedNtl": "0.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": {
                    "status": "terminated",
                    "description": ""
                },
                "time": 1_700_000_010_000u64,
                "twapId": twap1_id
            }));
            let twap2_res = ctx
                .execute_manual_command(&twap2_cmd, Some("BTC"))
                .await
                .expect("opening TWAP #2 must succeed after TWAP #1 reaches zero-fill terminated in twapHistory");
            let twap2_id = match twap2_res.exchange {
                Some(ExchangeResult::TwapPlaced(p)) => p.twap_id,
                other => panic!("expected TwapPlaced, got: {other:?}"),
            };

            // 5. While TWAP #2 ($10k) is running, Opening TWAP #3 ($20k) exceeds $30k ($5k+$10k+$20k=$35k).
            let err3 = ctx
                .execute_manual_command(&twap1_cmd, Some("BTC"))
                .await
                .expect_err("TWAP #3 must be rejected while TWAP #2 holds $10k reservation");
            assert_eq!(err3.code, "risk_market_limit", "got: {err3:?}");

            // 6. Once venue `twapHistory` reports TWAP #2 reached terminal `finished`, reconciliation
            //    releases TWAP #2's reservation and Opening TWAP #3 ($20k) succeeds!
            state_check.twap_history.lock().unwrap().push(json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.2",
                    "executedSz": "0.0",
                    "executedNtl": "0.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": {
                    "status": "finished",
                    "description": ""
                },
                "time": 1_700_000_300_000u64,
                "twapId": twap2_id
            }));
            let twap3_res = ctx
                .execute_manual_command(&twap1_cmd, Some("BTC"))
                .await
                .expect("TWAP #3 must succeed after TWAP #2 reaches terminal finished in twapHistory");
            assert!(matches!(
                twap3_res.exchange,
                Some(ExchangeResult::TwapPlaced(_))
            ));

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn native_twap_restart_recovery_unknown_receipt_and_ts_hot_path_no_http() {
    use velod::bridge::{
        BridgeLiveWaiters, BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge,
    };

    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("twap_restart_exposure.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();

        // 1. Daemon #1 submits an opening native TWAP (0.4 BTC = $20k) under max_market_exposure = $30k
        //    (existing position 0.1 BTC = $5k -> total $25k), then shuts down while TWAP is STILL running!
        let twap1_id = Arc::new(AtomicU64::new(0));
        {
            let cfg1 = make_live_config(
                http_addr,
                ws_addr,
                db_path.clone(),
                None,
                Some(Decimal::from(30_000)),
            );
            let host1 = LiveNodeHost::build(&registry, cfg1).unwrap();
            let state1 = Arc::clone(&state);
            let id_slot = Arc::clone(&twap1_id);
            host1
                .run_hosted(move |ctx| async move {
                    wait_until_running(&ctx).await;
                    let twap1 = parse_command("twap buy 0.4 over 5").unwrap();
                    let res = ctx
                        .execute_manual_command(&twap1, Some("BTC"))
                        .await
                        .expect("Daemon #1 opening TWAP must succeed");
                    let tid = match res.exchange {
                        Some(ExchangeResult::TwapPlaced(p)) => p.twap_id,
                        other => panic!("expected TwapPlaced, got: {other:?}"),
                    };
                    id_slot.store(tid, Ordering::SeqCst);
                    // Mock venue keeps this TWAP `activated` across daemon restart!
                    state1.twap_history.lock().unwrap().push(json!({
                        "state": {
                            "coin": "BTC",
                            "user": "0x0000000000000000000000000000000000000001",
                            "side": "B",
                            "sz": "0.4",
                            "executedSz": "0.0",
                            "executedNtl": "0.0",
                            "minutes": 5,
                            "reduceOnly": false,
                            "randomize": false,
                            "timestamp": 1_700_000_000_000u64
                        },
                        "status": { "status": "activated", "description": "" },
                        "time": 1_700_000_000_000u64,
                        "twapId": tid
                    }));
                    Ok(())
                })
                .await
                .unwrap();
        }

        // 2. Daemon #2 restarts on the SAME SQLite DB + mock venue!
        //    Startup reconciliation MUST restore `twap1_id` ($20k) into `RiskAdmissionGate`!
        {
            let cfg2 = make_live_config(
                http_addr,
                ws_addr,
                db_path.clone(),
                None,
                Some(Decimal::from(30_000)),
            );
            let host2 = LiveNodeHost::build(&registry, cfg2).unwrap();
            let state2 = Arc::clone(&state);
            host2
                .run_hosted(move |ctx| async move {
                    wait_until_running(&ctx).await;
                    let btc = ctx.resolve_instrument("BTC").unwrap();

                    let sid = StrategyId::from("VELO-STRAT-TWAP-RISK");
                    let (market_tx, _market_rx) = mpsc::channel(16);
                    let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
                    let bridge = VeloStrategyBridge::new_live(
                        sid,
                        BridgeSubscriptions {
                            instrument_id: btc.id(),
                            quotes: false,
                            trades: false,
                            book_deltas: false,
                            bar_types: vec![],
                        },
                        market_tx,
                        exec_tx,
                        BridgeLiveWaiters::new(),
                        ctx.risk_gate(),
                        velod::engine_adapters::intent_store_from_db(ctx.intent_db()),
                        BridgeTelemetry::default(),
                    );
                    ctx.attach_strategy(bridge).unwrap();

                    // 2a. Hot-path TS opening orders within remaining headroom ($5k+$20k+$1.5k <= $30k)
                    //     MUST succeed with ZERO synchronous `twapHistory` HTTP calls!
                    let http_before = state2.twap_history_http_count.load(Ordering::SeqCst);
                    for px in ["48000", "48010", "48020"] {
                        let trade = velo_command::strategy::StrategyTrade::Limit { instrument_id:nautilus_model::identifiers::InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                            side: OrderSide::Buy,
                            amount: "0.01".into(),
                            price: px.into(),
                            tif: None,
                            sl: None,
                            tp: None,
                            reduce_only: false,
                        };
                        ctx.execute_strategy_trade(sid, &trade, &btc)
                            .await
                            .expect("small TS opening order within headroom must succeed");
                    }
                    let http_after = state2.twap_history_http_count.load(Ordering::SeqCst);
                    assert_eq!(
                        http_after, http_before,
                        "hot-path TS opening orders must NOT issue synchronous twapHistory HTTP calls"
                    );

                    // 2b. Over-limit TS opening order ($10k -> $5k + $20k + $1.44k + $10k > $30k)
                    //     AND over-limit manual opening TWAP MUST BOTH be rejected after restart!
                    let big_ts = velo_command::strategy::StrategyTrade::Limit { instrument_id:nautilus_model::identifiers::InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                        side: OrderSide::Buy,
                        amount: "0.2".into(),
                        price: "50000".into(),
                        tif: None,
                        sl: None,
                        tp: None,
                        reduce_only: false,
                    };
                    let ts_err = ctx
                        .execute_strategy_trade(sid, &big_ts, &btc)
                        .await
                        .expect_err("restarted daemon must enforce restored active TWAP on TS path");
                    assert_eq!(ts_err.code, "risk_market_limit", "got: {ts_err:?}");

                    let big_twap = parse_command("twap buy 0.2 over 5").unwrap();
                    let twap_err = ctx
                        .execute_manual_command(&big_twap, Some("BTC"))
                        .await
                        .expect_err("restarted daemon must enforce restored active TWAP on TWAP path");
                    assert_eq!(twap_err.code, "risk_market_limit", "got: {twap_err:?}");

                    // 2c. Reduce-only TWAP MUST still succeed!
                    let red_twap = parse_command("twap sell 0.05 over 5 reduce").unwrap();
                    ctx.execute_manual_command(&red_twap, Some("BTC"))
                        .await
                        .expect("reduce-only TWAP must remain available after restart");

                    // 2d. Simulate an `OutcomeUnknown` opening TWAP persisted in SQLite before crash!
                    ctx.intent_db()
                        .unwrap()
                        .record_native_attempt(btc.id(), "twap BUY 0.4000 5m")
                        .unwrap();

                    ctx.remove_strategy(&sid).unwrap();
                    Ok(())
                })
                .await
                .unwrap();
        }

        // 3. Daemon #3 restarts with EMPTY `twapHistory` (no confirmed `twapId`), but SQLite still
        //    holds the unconfirmed `OutcomeUnknown` opening TWAP attempt (0.4 BTC = $20k):
        //    must remain fail-closed against over-limit opening while allowing `reduce-only`!
        state.twap_history.lock().unwrap().clear();
        {
            let cfg3 = make_live_config(
                http_addr,
                ws_addr,
                db_path.clone(),
                None,
                Some(Decimal::from(30_000)),
            );
            let host3 = LiveNodeHost::build(&registry, cfg3).unwrap();
            host3
                .run_hosted(move |ctx| async move {
                    wait_until_running(&ctx).await;

                    let over_open = parse_command("limit buy 0.2 at 50000").unwrap();
                    let err = ctx
                        .execute_manual_command(&over_open, Some("BTC"))
                        .await
                        .expect_err("unconfirmed OutcomeUnknown opening TWAP must remain conservatively reserved across restart");
                    assert_eq!(err.code, "risk_market_limit", "got: {err:?}");

                    let red_order = parse_command("limit sell 0.05 at 52000 reduce").unwrap();
                    ctx.execute_manual_command(&red_order, Some("BTC"))
                        .await
                        .expect("reduce-only order must still succeed with unknown-receipt TWAP");

                    Ok(())
                })
                .await
                .unwrap();
        }

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn twap_account_recovery_failure_retry_loads_all_instruments_atomically() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("twap_acct_retry.sqlite3");

        let state = MockVenueState::new();
        // Venue ALREADY has running opening TWAPs on BOTH BTC (0.4 BTC = $20k) and ETH (8 ETH = $24k)!
        *state.twap_history.lock().unwrap() = vec![
            json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.4",
                    "executedSz": "0.0",
                    "executedNtl": "0.0",
                    "minutes": 10,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": "activated", "description": "" },
                "time": 1_700_000_000_000u64,
                "twapId": 77001
            }),
            json!({
                "state": {
                    "coin": "ETH",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "8.0",
                    "executedSz": "0.0",
                    "executedNtl": "0.0",
                    "minutes": 10,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": "activated", "description": "" },
                "time": 1_700_000_000_000u64,
                "twapId": 77002
            }),
        ];
        // Fail the FIRST `twapHistory` call (startup reconciliation!) so account-wide recovery
        // enters fail-closed retry mode; the retry succeeds!
        state.fail_twap_history_times.store(1, Ordering::SeqCst);

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(30_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // 1. Trigger opening on BTC (0.2 BTC = $10k): retry MUST perform full account-wide
            //    `twapHistory` reconciliation loading BOTH BTC ($20k) AND ETH ($24k) atomically!
            //    BTC total = $5k (pos) + $20k (restored TWAP 77001) + $10k = $35k > $30k -> REJECT!
            let btc_over = parse_command("limit buy 0.2 at 50000").unwrap();
            let err_btc = ctx
                .execute_manual_command(&btc_over, Some("BTC"))
                .await
                .expect_err("BTC opening after retry must enforce restored BTC TWAP 77001");
            assert_eq!(err_btc.code, "risk_market_limit", "got: {err_btc:?}");

            // 2. ETH opening (3 ETH = $9k): ETH total = $24k (restored TWAP 77002) + $9k = $33k > $30k
            //    MUST ALSO be rejected (proving retry loaded ALL instruments, not just BTC)!
            let eth_over = parse_command("limit buy 3.0 at 3000 for ETH").unwrap();
            let err_eth = ctx
                .execute_manual_command(&eth_over, Some("ETH"))
                .await
                .expect_err("ETH opening after BTC retry must enforce restored ETH TWAP 77002");
            assert_eq!(err_eth.code, "risk_market_limit", "got: {err_eth:?}");

            // 3. Hot-path small opening within remaining headroom (0.01 BTC = $500 -> $25.5k <= $30k)
            //    succeeds with ZERO extra `twapHistory` HTTP calls!
            let http_before = state_check.twap_history_http_count.load(Ordering::SeqCst);
            let btc_small = parse_command("limit buy 0.01 at 48000").unwrap();
            ctx.execute_manual_command(&btc_small, Some("BTC"))
                .await
                .expect("small BTC opening within reconciled headroom must succeed");
            assert_eq!(
                state_check.twap_history_http_count.load(Ordering::SeqCst),
                http_before,
                "healthy hot-path opening after account reconciliation must make 0 twapHistory HTTP calls"
            );

            // 4. Reduce-only remains available.
            let red = parse_command("limit sell 0.05 at 52000 reduce").unwrap();
            ctx.execute_manual_command(&red, Some("BTC"))
                .await
                .expect("reduce-only order must remain available");

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn twap_cancel_ack_holds_reservation_until_terminal_history_and_authoritative_position_sync() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("twap_cancel_ack_sync.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        // Existing BTC pos = 0.1 ($5k); max_market_exposure = $30k -> $25k headroom.
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(30_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // 1. Submit opening TWAP 0.4 BTC ($20k).
            let twap_cmd = parse_command("twap buy 0.4 over 5").unwrap();
            let res = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .expect("opening TWAP must succeed");
            let twap_id = match res.exchange {
                Some(ExchangeResult::TwapPlaced(p)) => p.twap_id,
                other => panic!("expected TwapPlaced, got: {other:?}"),
            };

            // 2. Cancel TWAP -> cancel ACK returns BEFORE `twapHistory` shows terminal status!
            //    Cancel ACK carries NO executed_qty -> MUST NOT drop the $20k reservation!
            let cancel_cmd = parse_command(&format!("cancel twap {twap_id}")).unwrap();
            ctx.execute_manual_command(&cancel_cmd, Some("BTC"))
                .await
                .expect("cancel twap ACK succeeds");

            // Attempting to open 0.3 BTC ($15k -> $5k + $20k + $15k = $40k > $30k) MUST BE REJECTED!
            let open_30 = parse_command("limit buy 0.3 at 50000").unwrap();
            let err_after_ack = ctx
                .execute_manual_command(&open_30, Some("BTC"))
                .await
                .expect_err("cancel ACK alone must NOT release TWAP exposure before terminal history");
            assert_eq!(err_after_ack.code, "risk_market_limit", "got: {err_after_ack:?}");

            // 3. Venue now reports terminal `terminated` with PARTIAL FILL `executedSz: "0.2"`,
            //    and authoritative `clearinghouseState` reflects `0.3` (0.1 initial + 0.2 TWAP fill),
            //    while local `Cache` STILL lags at `0.1`!
            *state_check.position_szi.lock().unwrap() = "0.3".to_owned();
            state_check.twap_history.lock().unwrap().push(json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.4",
                    "executedSz": "0.2",
                    "executedNtl": "10000.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": "terminated", "description": "" },
                "time": 1_700_000_060_000u64,
                "twapId": twap_id
            }));

            // Proposing 0.4 BTC ($20k): true exposure is 0.3 ($15k) + 0.4 ($20k) = $35k > $30k!
            // Because local Cache (0.1) < authoritative post-terminal venue position (0.3), the
            // terminal TWAP's 0.2 ($10k) executed exposure MUST stay reserved -> REJECT!
            let open_40 = parse_command("limit buy 0.4 at 50000").unwrap();
            let err_before_sync = ctx
                .execute_manual_command(&open_40, Some("BTC"))
                .await
                .expect_err("must keep terminal partial-fill TWAP reserved while Cache lags venue position");
            assert_eq!(err_before_sync.code, "risk_market_limit", "got: {err_before_sync:?}");

            // 4. Delayed 0.2 BTC fill arrives in local `Cache` (Cache pos 0.1 -> 0.3 == venue 0.3)!
            {
                let btc = ctx.resolve_instrument("BTC").unwrap();
                let mut cache = ctx.cache.borrow_mut();
                let existing_pos = cache
                    .positions_open(None, Some(&btc.id()), None, None, None)
                    .into_iter()
                    .next()
                    .unwrap()
                    .clone();
                let mut updated = existing_pos;
                let fill = nautilus_model::events::OrderFilled::new(
                    TraderId::from("TRADER-001"),
                    StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                    btc.id(),
                    ClientOrderId::from("TWAP-DELAYED-FILL-1"),
                    nautilus_model::identifiers::VenueOrderId::from("99001"),
                    AccountId::from("HYPERLIQUID-001"),
                    nautilus_model::identifiers::TradeId::from("TWAP-T-1"),
                    OrderSide::Buy,
                    nautilus_model::enums::OrderType::Market,
                    Quantity::from("0.2000"),
                    Price::from("50000.00"),
                    nautilus_model::types::Currency::USDC(),
                    nautilus_model::enums::LiquiditySide::Taker,
                    UUID4::new(),
                    UnixNanos::from(1_700_000_061_000_000_000u64),
                    UnixNanos::from(1_700_000_061_000_000_000u64),
                    false,
                    Some(updated.id),
                    Some(Money::from("0.00 USDC")),
                    None,
                );
                updated.apply(&fill);
                cache.update_position(&updated).unwrap();
            }

            // Now Cache (0.3) == authoritative post-terminal venue position (0.3) -> terminal TWAP
            // reservation safely releases! Opening 0.25 BTC ($12.5k -> $15k + $12.5k = $27.5k <= $30k)
            // SUCCEEDS, while 0.4 BTC ($20k -> $35k > $30k) is still rejected by observed position!
            let open_25 = parse_command("limit buy 0.25 at 50000").unwrap();
            ctx.execute_manual_command(&open_25, Some("BTC"))
                .await
                .expect("after authoritative post-terminal position sync, valid opening within headroom must succeed");

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn twap_parallel_regular_order_fill_never_shrinks_twap_reservation_until_authoritative_terminal() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("twap_parallel_fill_no_heuristic.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        // Existing BTC pos = 0.1 ($5k); max_market_exposure = $35k (0.7 BTC @ $50k).
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(35_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // 1. Submit opening TWAP 0.4 BTC ($20k -> $5k + $20k = $25k <= $35k).
            let twap_cmd = parse_command("twap buy 0.4 over 5").unwrap();
            let res = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .expect("opening TWAP 0.4 BTC must succeed");
            let twap_id = match res.exchange {
                Some(ExchangeResult::TwapPlaced(p)) => p.twap_id,
                other => panic!("expected TwapPlaced, got: {other:?}"),
            };

            // 2. Venue `twapHistory` reports TWAP still `activated` with `executedSz: "0.2"`
            //    (NOT yet in local Cache!).
            state_check.twap_history.lock().unwrap().push(json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.4",
                    "executedSz": "0.2",
                    "executedNtl": "10000.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": "activated", "description": "" },
                "time": 1_700_000_030_000u64,
                "twapId": twap_id
            }));

            // 3. Simultaneously, an UNRELATED regular 0.2 BTC order fills and lands in local Cache
            //    (Cache pos grows 0.1 -> 0.3 = $15k; true exposure is 0.3 + 0.4 TWAP = 0.7 BTC = $35k!).
            state_check
                .fill_first_non_trigger_order
                .store(true, Ordering::SeqCst);
            let reg_order = parse_command("limit buy 0.2 at 50000").unwrap();
            ctx.execute_manual_command(&reg_order, Some("BTC"))
                .await
                .expect("parallel regular 0.2 BTC order ($5k + $20k + $10k = $35k) must succeed");

            // Wait until the regular 0.2 BTC fill updates Cache position to 0.3.
            for _ in 0..40 {
                let qty: Decimal = ctx
                    .cache
                    .borrow()
                    .positions_open(None, None, None, None, None)
                    .into_iter()
                    .map(|p| p.quantity.as_decimal().abs())
                    .sum();
                if qty >= Decimal::from_str_exact("0.3").unwrap() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            // 4. Refresh `query twap` so `twapHistory` (`executedSz: 0.2`, `activated`) is observed.
            let q_twap = parse_command("query twap").unwrap();
            ctx.execute_manual_command(&q_twap, Some("BTC"))
                .await
                .unwrap();

            // 5. CRITICAL CHECK (P1-3): An extra 0.2 BTC ($10k) opening order MUST BE REJECTED!
            //    The regular order's 0.2 BTC position growth MUST NOT be misattributed to the TWAP!
            let extra_open = parse_command("limit buy 0.2 at 50000").unwrap();
            let err_extra = ctx
                .execute_manual_command(&extra_open, Some("BTC"))
                .await
                .expect_err("regular order 0.2 BTC fill must NOT shrink running TWAP reservation");
            assert_eq!(err_extra.code, "risk_market_limit", "got: {err_extra:?}");

            // 6. Now TWAP terminates with ONLY 0.2 BTC executed (0.2 BTC unfilled canceled),
            //    authoritative venue `clearinghouseState` = 0.5 (0.1 init + 0.2 reg + 0.2 TWAP),
            //    and the TWAP's 0.2 fill lands in local Cache (Cache = 0.5 == venue 0.5):
            //    total exposure is now 0.5 BTC ($25k), so a 0.15 BTC ($7.5k -> $32.5k <= $35k)
            //    opening order now SUCCEEDS!
            *state_check.position_szi.lock().unwrap() = "0.5".to_owned();
            state_check.twap_history.lock().unwrap().push(json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.4",
                    "executedSz": "0.2",
                    "executedNtl": "10000.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": "finished", "description": "" },
                "time": 1_700_000_090_000u64,
                "twapId": twap_id
            }));
            {
                let btc = ctx.resolve_instrument("BTC").unwrap();
                let mut cache = ctx.cache.borrow_mut();
                let mut updated = cache
                    .positions_open(None, Some(&btc.id()), None, None, None)
                    .into_iter()
                    .next()
                    .unwrap()
                    .clone();
                let fill = nautilus_model::events::OrderFilled::new(
                    TraderId::from("TRADER-001"),
                    StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                    btc.id(),
                    ClientOrderId::from("TWAP-PARALLEL-FILL-2"),
                    nautilus_model::identifiers::VenueOrderId::from("99002"),
                    AccountId::from("HYPERLIQUID-001"),
                    nautilus_model::identifiers::TradeId::from("TWAP-T-2"),
                    OrderSide::Buy,
                    nautilus_model::enums::OrderType::Market,
                    Quantity::from("0.2000"),
                    Price::from("50000.00"),
                    nautilus_model::types::Currency::USDC(),
                    nautilus_model::enums::LiquiditySide::Taker,
                    UUID4::new(),
                    UnixNanos::from(1_700_000_091_000_000_000u64),
                    UnixNanos::from(1_700_000_091_000_000_000u64),
                    false,
                    Some(updated.id),
                    Some(Money::from("0.00 USDC")),
                    None,
                );
                updated.apply(&fill);
                cache.update_position(&updated).unwrap();
            }

            let post_term_open = parse_command("limit buy 0.15 at 50000").unwrap();
            ctx.execute_manual_command(&post_term_open, Some("BTC"))
                .await
                .expect(
                    "after terminal TWAP + authoritative position sync, valid opening must succeed",
                );

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn twap_concurrent_position_snapshot_never_releases_later_terminal_twap() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("twap_concurrent_snapshot_race.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        // Existing BTC pos = 0.1 ($5k); max_market_exposure = $30k (0.6 BTC @ $50k).
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(30_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // 1. Submit TWO opening TWAPs on BTC: A (0.2 BTC = $10k) and B (0.2 BTC = $10k).
            let twap_cmd = parse_command("twap buy 0.2 over 5").unwrap();
            let res_a = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .expect("TWAP A must succeed");
            let twap_a = match res_a.exchange {
                Some(ExchangeResult::TwapPlaced(p)) => p.twap_id,
                other => panic!("expected TwapPlaced A, got: {other:?}"),
            };
            let res_b = ctx
                .execute_manual_command(&twap_cmd, Some("BTC"))
                .await
                .expect("TWAP B must succeed");
            let twap_b = match res_b.exchange {
                Some(ExchangeResult::TwapPlaced(p)) => p.twap_id,
                other => panic!("expected TwapPlaced B, got: {other:?}"),
            };

            // 2. TWAP A finishes with executedSz = 0.2, venue pos becomes 0.3, AND A's 0.2 fill
            //    arrives in local Cache (Cache = 0.3 = $15k). TWAP B is still `activated`!
            *state_check.position_szi.lock().unwrap() = "0.3".to_owned();
            *state_check.twap_history.lock().unwrap() = vec![
                json!({
                    "state": {
                        "coin": "BTC",
                        "user": "0x0000000000000000000000000000000000000001",
                        "side": "B",
                        "sz": "0.2",
                        "executedSz": "0.2",
                        "executedNtl": "10000.0",
                        "minutes": 5,
                        "reduceOnly": false,
                        "randomize": false,
                        "timestamp": 1_700_000_000_000u64
                    },
                    "status": { "status": "finished", "description": "" },
                    "time": 1_700_000_030_000u64,
                    "twapId": twap_a
                }),
                json!({
                    "state": {
                        "coin": "BTC",
                        "user": "0x0000000000000000000000000000000000000001",
                        "side": "B",
                        "sz": "0.2",
                        "executedSz": "0.0",
                        "executedNtl": "0.0",
                        "minutes": 5,
                        "reduceOnly": false,
                        "randomize": false,
                        "timestamp": 1_700_000_001_000u64
                    },
                    "status": { "status": "activated", "description": "" },
                    "time": 1_700_000_030_000u64,
                    "twapId": twap_b
                }),
            ];
            {
                let btc = ctx.resolve_instrument("BTC").unwrap();
                let mut cache = ctx.cache.borrow_mut();
                let mut updated = cache
                    .positions_open(None, Some(&btc.id()), None, None, None)
                    .into_iter()
                    .next()
                    .unwrap()
                    .clone();
                let fill_a = nautilus_model::events::OrderFilled::new(
                    TraderId::from("TRADER-001"),
                    StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                    btc.id(),
                    ClientOrderId::from("TWAP-A-FILL-1"),
                    nautilus_model::identifiers::VenueOrderId::from("99101"),
                    AccountId::from("HYPERLIQUID-001"),
                    nautilus_model::identifiers::TradeId::from("TWAP-A-T-1"),
                    OrderSide::Buy,
                    nautilus_model::enums::OrderType::Market,
                    Quantity::from("0.2000"),
                    Price::from("50000.00"),
                    nautilus_model::types::Currency::USDC(),
                    nautilus_model::enums::LiquiditySide::Taker,
                    UUID4::new(),
                    UnixNanos::from(1_700_000_031_000_000_000u64),
                    UnixNanos::from(1_700_000_031_000_000_000u64),
                    false,
                    Some(updated.id),
                    Some(Money::from("0.00 USDC")),
                    None,
                );
                updated.apply(&fill_a);
                cache.update_position(&updated).unwrap();
            }

            // 3. Arm delay gate on Snapshot A (`clearinghouseState` returning 0.3).
            let (snap_a_started_tx, snap_a_started_rx) = tokio::sync::oneshot::channel();
            let (snap_a_release_tx, snap_a_release_rx) = tokio::sync::oneshot::channel();
            *state_check.delay_next_clearinghouse_response.lock().unwrap() =
                Some((snap_a_started_tx, snap_a_release_rx));

            // 4. Task 1 queries `twap` -> marks A terminal & initiates Snapshot A (paused at 0.3).
            let ctx_t1 = ctx.clone();
            let task1 = tokio::task::spawn_local(async move {
                let q = parse_command("query twap").unwrap();
                ctx_t1.execute_manual_command(&q, Some("BTC")).await
            });
            timeout(Duration::from_secs(5), snap_a_started_rx)
                .await
                .expect("Snapshot A must start")
                .unwrap();

            // 5. WHILE Snapshot A (0.3) IS IN FLIGHT, TWAP B finishes with executedSz = 0.2
            //    (venue pos advances to 0.5, while local Cache STILL lags at 0.3!).
            *state_check.position_szi.lock().unwrap() = "0.5".to_owned();
            state_check.twap_history.lock().unwrap().push(json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.2",
                    "executedSz": "0.2",
                    "executedNtl": "10000.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_001_000u64
                },
                "status": { "status": "finished", "description": "" },
                "time": 1_700_000_040_000u64,
                "twapId": twap_b
            }));
            let q = parse_command("query twap").unwrap();
            ctx.execute_manual_command(&q, Some("BTC"))
                .await
                .expect("Task 2 query twap must succeed");

            // 6. Release delayed Snapshot A (0.3 == Cache 0.3): MUST release ONLY A, NEVER B!
            snap_a_release_tx.send(()).unwrap();
            task1.await.unwrap().expect("Task 1 query twap must succeed");

            // 7. Opening 0.2 BTC ($10k -> true total $35k > $30k) MUST BE REJECTED because B stays reserved!
            let over_open = parse_command("limit buy 0.2 at 50000").unwrap();
            let err = ctx
                .execute_manual_command(&over_open, Some("BTC"))
                .await
                .expect_err("stale Snapshot A must NOT release later-terminal TWAP B");
            assert_eq!(err.code, "risk_market_limit", "got: {err:?}");

            // 8. Once TWAP B's 0.2 fill arrives in Cache (0.5 == venue 0.5), a fresh post-B
            //    snapshot releases B and a valid 0.08 BTC ($4k -> $29k <= $30k) opening succeeds!
            {
                let btc = ctx.resolve_instrument("BTC").unwrap();
                let mut cache = ctx.cache.borrow_mut();
                let mut updated = cache
                    .positions_open(None, Some(&btc.id()), None, None, None)
                    .into_iter()
                    .next()
                    .unwrap()
                    .clone();
                let fill_b = nautilus_model::events::OrderFilled::new(
                    TraderId::from("TRADER-001"),
                    StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                    btc.id(),
                    ClientOrderId::from("TWAP-B-FILL-1"),
                    nautilus_model::identifiers::VenueOrderId::from("99102"),
                    AccountId::from("HYPERLIQUID-001"),
                    nautilus_model::identifiers::TradeId::from("TWAP-B-T-1"),
                    OrderSide::Buy,
                    nautilus_model::enums::OrderType::Market,
                    Quantity::from("0.2000"),
                    Price::from("50000.00"),
                    nautilus_model::types::Currency::USDC(),
                    nautilus_model::enums::LiquiditySide::Taker,
                    UUID4::new(),
                    UnixNanos::from(1_700_000_045_000_000_000u64),
                    UnixNanos::from(1_700_000_045_000_000_000u64),
                    false,
                    Some(updated.id),
                    Some(Money::from("0.00 USDC")),
                    None,
                );
                updated.apply(&fill_b);
                cache.update_position(&updated).unwrap();
            }
            let valid_open = parse_command("limit buy 0.08 at 50000").unwrap();
            ctx.execute_manual_command(&valid_open, Some("BTC"))
                .await
                .expect("after B's fill arrives and post-B snapshot confirms sync, valid opening must succeed");

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn twap_cold_start_terminal_fill_between_bootstrap_and_twap_history_is_reserved() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("twap_cold_start_terminal_gap.sqlite3");

        let state = MockVenueState::new();
        // Position bootstrap (`clearinghouseState` #1) sees 0.1 BTC ($5k).
        // Strictly BETWEEN bootstrap and startup `twapHistory`, TWAP 88001 fills its final 0.2 BTC
        // and becomes terminal `finished` (`position_szi` advances to "0.3" = $15k), while local
        // Cache still holds only the bootstrapped 0.1 BTC!
        *state.on_first_twap_history_advance.lock().unwrap() = Some((
            "0.3".to_owned(),
            vec![json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.2",
                    "executedSz": "0.2",
                    "executedNtl": "10000.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": "finished", "description": "" },
                "time": 1_700_000_010_000u64,
                "twapId": 88001
            })],
        ));

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(30_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // 1. Opening 0.4 BTC ($20k -> true total $35k > $30k) MUST BE REJECTED!
            let over_open = parse_command("limit buy 0.4 at 50000").unwrap();
            let err = ctx
                .execute_manual_command(&over_open, Some("BTC"))
                .await
                .expect_err("cold-start terminal TWAP fill between bootstrap and twapHistory must block over-limit opening");
            assert_eq!(err.code, "risk_market_limit", "got: {err:?}");

            // 2. Reduce-only remains available.
            let red = parse_command("limit sell 0.05 at 52000 reduce").unwrap();
            ctx.execute_manual_command(&red, Some("BTC"))
                .await
                .expect("reduce-only order must remain available");

            // 3. Once delayed 0.2 BTC fill arrives in Cache (0.3 == venue 0.3), valid opening
            //    0.25 BTC ($12.5k -> $27.5k <= $30k) succeeds!
            {
                let btc = ctx.resolve_instrument("BTC").unwrap();
                let mut cache = ctx.cache.borrow_mut();
                let mut updated = cache
                    .positions_open(None, Some(&btc.id()), None, None, None)
                    .into_iter()
                    .next()
                    .unwrap()
                    .clone();
                let fill = nautilus_model::events::OrderFilled::new(
                    TraderId::from("TRADER-001"),
                    StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                    btc.id(),
                    ClientOrderId::from("TWAP-COLD-START-FILL-1"),
                    nautilus_model::identifiers::VenueOrderId::from("99201"),
                    AccountId::from("HYPERLIQUID-001"),
                    nautilus_model::identifiers::TradeId::from("TWAP-COLD-T-1"),
                    OrderSide::Buy,
                    nautilus_model::enums::OrderType::Market,
                    Quantity::from("0.2000"),
                    Price::from("50000.00"),
                    nautilus_model::types::Currency::USDC(),
                    nautilus_model::enums::LiquiditySide::Taker,
                    UUID4::new(),
                    UnixNanos::from(1_700_000_015_000_000_000u64),
                    UnixNanos::from(1_700_000_015_000_000_000u64),
                    false,
                    Some(updated.id),
                    Some(Money::from("0.00 USDC")),
                    None,
                );
                updated.apply(&fill);
                cache.update_position(&updated).unwrap();
            }

            let valid_open = parse_command("limit buy 0.25 at 50000").unwrap();
            ctx.execute_manual_command(&valid_open, Some("BTC"))
                .await
                .expect("after delayed fill syncs Cache to 0.3 == venue 0.3, valid opening must succeed");

            // 4. Healthy hot-path opening within remaining headroom makes 0 extra twapHistory HTTP calls!
            let http_before = state_check.twap_history_http_count.load(Ordering::SeqCst);
            let small_open = parse_command("limit buy 0.01 at 48000").unwrap();
            ctx.execute_manual_command(&small_open, Some("BTC"))
                .await
                .expect("healthy hot-path opening after sync must succeed");
            assert_eq!(
                state_check.twap_history_http_count.load(Ordering::SeqCst),
                http_before,
                "healthy hot-path opening must perform 0 twapHistory HTTP calls"
            );

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn batch_ioc_partial_fill_canceled_remainder_is_not_reported_filled_and_blocks_after() {
    use velo_command::{
        protocol::OrderBatchOutcome,
        strategy::{StrategyBatchOrder, StrategyTimeInForce},
    };
    use velod::bridge::{
        BridgeLiveWaiters, BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge,
    };

    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("batch_ioc_partial_cancel.sqlite3");

        let state = MockVenueState::new();
        // Configure mock WS server to partially fill the IOC leg (2.0 out of 2.5 BTC) and cancel
        // the 0.5 BTC remainder!
        *state.partial_fill_ioc_qty.lock().unwrap() = Some("2.0".to_owned());

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        let cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let btc = ctx.resolve_instrument("BTC").unwrap();

            let sid = StrategyId::from("VELO-STRAT-IOC-PARTIAL");
            let (market_tx, _market_rx) = mpsc::channel(16);
            let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
            let bridge = VeloStrategyBridge::new_live(
                sid,
                BridgeSubscriptions {
                    instrument_id: btc.id(),
                    quotes: false,
                    trades: false,
                    book_deltas: false,
                    bar_types: vec![],
                },
                market_tx,
                exec_tx,
                BridgeLiveWaiters::new(),
                ctx.risk_gate(),
                velod::engine_adapters::intent_store_from_db(ctx.intent_db()),
                BridgeTelemetry::default(),
            );
            ctx.attach_strategy(bridge).unwrap();

            let batch = ctx
                .execute_strategy_batch(
                    sid,
                    &[StrategyBatchOrder::Limit {
                        side: OrderSide::Buy,
                        amount: "2.5".into(),
                        price: "50100".into(),
                        tif: Some(StrategyTimeInForce::Ioc),
                        reduce_only: false,
                    }],
                    &btc,
                )
                .await
                .expect("partial IOC batch must return OrderBatchResult");

            assert_eq!(
                batch.filled, 0,
                "partial IOC leg must NOT count as filled: {batch:?}"
            );
            assert_eq!(
                batch.canceled, 1,
                "partial IOC leg must count as canceled: {batch:?}"
            );
            assert_eq!(batch.accepted, 0, "{batch:?}");
            match &batch.orders[0].outcome {
                OrderBatchOutcome::Canceled(rep) => {
                    assert_eq!(
                        rep.order_status,
                        nautilus_model::enums::OrderStatus::Canceled
                    );
                    assert_eq!(rep.filled_qty.as_decimal(), Decimal::from(2));
                    assert_eq!(
                        rep.quantity.as_decimal(),
                        Decimal::from_str_exact("2.5").unwrap()
                    );
                }
                other => panic!("expected OrderBatchOutcome::Canceled, got: {other:?}"),
            }

            ctx.remove_strategy(&sid).unwrap();
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn unknown_receipt_native_twap_never_auto_claims_and_requires_explicit_resolution() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("twap_unknown_no_heuristic.sqlite3");

        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        // 1. Daemon #1 submits TWO opening TWAPs (A = 0.4 BTC, B = 0.4 BTC) whose receipts are
        //    both lost (`OutcomeUnknown`). SQLite records two pending attempts (#1 and #2).
        {
            let cfg1 = make_live_config(
                http_addr,
                ws_addr,
                db_path.clone(),
                None,
                Some(Decimal::from(50_000)),
            );
            let host1 = LiveNodeHost::build(&registry, cfg1).unwrap();
            let state1 = Arc::clone(&state);
            host1
                .run_hosted(move |ctx| async move {
                    wait_until_running(&ctx).await;

                    for _ in 0..2 {
                        state1
                            .fail_next_twap_order_ambiguous
                            .store(true, Ordering::SeqCst);
                        let twap_cmd = parse_command("twap buy 0.4 over 5").unwrap();
                        let err = ctx
                            .execute_manual_command(&twap_cmd, Some("BTC"))
                            .await
                            .expect_err("simulated lost receipt must return OutcomeUnknown");
                        assert!(
                            err.code.contains("unknown"),
                            "expected unknown outcome error, got: {err:?}"
                        );
                    }

                    assert_eq!(ctx.recovery_status().native_unconfirmed_count, 2);
                    // `query pending` MUST expose the unconfirmed TWAP attempts (`TWAP-UNKNOWN-<seq>`)
                    // so the operator can inspect and explicitly resolve them!
                    let pending = ctx.pending_orders();
                    let unknown_ids: Vec<&str> = pending
                        .orders
                        .iter()
                        .map(|p| p.request_id.as_str())
                        .collect();
                    assert!(
                        unknown_ids.contains(&"TWAP-UNKNOWN-1")
                            && unknown_ids.contains(&"TWAP-UNKNOWN-2"),
                        "query pending must list TWAP-UNKNOWN-<seq> attempts: {unknown_ids:?}"
                    );
                    Ok(())
                })
                .await
                .unwrap();
        }

        // 2. Negative Case 1 (earlier terminated 0-fill decoy) + Negative Case 2 (missing local
        //    `created_at_ms` NULL in legacy SQLite AND venue `timestamp: 0`) + Negative Case 3
        //    (overlapping candidates `A -> {X}`, `B -> {X, Y}`) + Negative Case 4 (real TWAP
        //    arrives late after decoy):
        //    - Set local `created_at_ms = NULL` on attempt #1 to simulate legacy DB rows.
        //    - Populate `twapHistory` with:
        //      * Decoy X (`twapId: 91000`, earlier timestamp `now_ms - 60_000`, terminated, 0 fill)
        //      * Decoy Z (`twapId: 91009`, `timestamp: 0`, terminated, 0 fill)
        //      * Candidate Y (`twapId: 91012`, `timestamp: now_ms`, running)
        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.execute(
                "UPDATE native_order_attempts SET created_at_ms = NULL WHERE sequence = 1",
                [],
            )
            .unwrap();
        }
        *state.twap_history.lock().unwrap() = vec![
            json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.4",
                    "executedSz": "0.0",
                    "executedNtl": "0.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": now_ms.saturating_sub(60_000)
                },
                "status": { "status": "terminated", "description": "" },
                "time": now_ms.saturating_sub(50_000),
                "twapId": 91000
            }),
            json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.4",
                    "executedSz": "0.0",
                    "executedNtl": "0.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 0
                },
                "status": { "status": "terminated", "description": "" },
                "time": 0,
                "twapId": 91009
            }),
            json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.4",
                    "executedSz": "0.0",
                    "executedNtl": "0.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": now_ms
                },
                "status": { "status": "activated", "description": "" },
                "time": now_ms + 1_000,
                "twapId": 91012
            }),
        ];

        // 3. Daemon #2 restarts with `max_market_exposure = $50,000`:
        //    - Existing BTC position = 0.1 ($5k), two unknown TWAPs = 0.4 + 0.4 ($40k), plus
        //      running 91012 ($20k) -> way above $50k!
        //    - Startup reconciliation + `query twap` + opening attempt MUST NEVER heuristically
        //      claim 91000/91009/91012, MUST keep `native_unconfirmed_count == 2`, and MUST NOT
        //      mutate SQLite `venue_order_id`!
        //    - Even when the real TWAP (`twapId: 91020`, `activated`) arrives LATE after decoys,
        //      unknown reservations remain strictly held!
        //    - Then explicit operator resolution:
        //      * `resolve twap 1 91020` binds attempt #1 -> tracked `active_twaps[91020]`;
        //        when 91020 later finishes with `executedSz = 0.2`, Cache (0.1) still lags venue
        //        (0.3) so 0.2 BTC stays held in `TerminalAwaitingPositionSync` until Cache syncs!
        //      * `resolve twap 2 none` explicitly dismisses attempt #2 as not accepted by venue!
        {
            let cfg2 = make_live_config(
                http_addr,
                ws_addr,
                db_path.clone(),
                None,
                Some(Decimal::from(30_000)),
            );
            let host2 = LiveNodeHost::build(&registry, cfg2).unwrap();
            let state2 = Arc::clone(&state);
            let db_path2 = db_path.clone();
            host2
                .run_hosted(move |ctx| async move {
                    wait_until_running(&ctx).await;

                    // Verify none of the decoys/missing-timestamp/overlapping candidates were claimed!
                    assert_eq!(
                        ctx.recovery_status().native_unconfirmed_count,
                        2,
                        "automatic startup reconciliation must NEVER heuristically claim OutcomeUnknown TWAPs"
                    );
                    let q_twap = parse_command("query twap").unwrap();
                    ctx.execute_manual_command(&q_twap, Some("BTC")).await.unwrap();
                    assert_eq!(
                        ctx.recovery_status().native_unconfirmed_count,
                        2,
                        "query twap must NEVER heuristically claim OutcomeUnknown TWAPs"
                    );

                    // Opening must be blocked while unknown attempts remain unverified!
                    let open_20 = parse_command("limit buy 0.2 at 50000").unwrap();
                    let err = ctx
                        .execute_manual_command(&open_20, Some("BTC"))
                        .await
                        .expect_err("unknown TWAPs must block over-limit opening despite decoy rows");
                    assert_eq!(err.code, "risk_market_limit", "got: {err:?}");

                    // Verify SQLite still has BOTH attempts pending with NULL venue_order_id & rejection!
                    {
                        let conn = rusqlite::Connection::open(&db_path2).unwrap();
                        let pending_null: i64 = conn
                            .query_row(
                                "SELECT COUNT(*) FROM native_order_attempts WHERE venue_order_id IS NULL AND rejection IS NULL",
                                [],
                                |r| r.get(0),
                            )
                            .unwrap();
                        assert_eq!(
                            pending_null, 2,
                            "SQLite must not be mutated with guessed venue_order_id"
                        );
                    }

                    // Negative Case 4: real TWAP (`91020`, running) arrives late after decoys,
                    // while `91012` terminates with 0 fill -> unknown attempts STILL stay pending!
                    state2.twap_history.lock().unwrap().push(json!({
                        "state": {
                            "coin": "BTC",
                            "user": "0x0000000000000000000000000000000000000001",
                            "side": "B",
                            "sz": "0.4",
                            "executedSz": "0.0",
                            "executedNtl": "0.0",
                            "minutes": 5,
                            "reduceOnly": false,
                            "randomize": false,
                            "timestamp": now_ms + 15_000
                        },
                        "status": { "status": "terminated", "description": "" },
                        "time": now_ms + 16_000,
                        "twapId": 91012
                    }));
                    state2.twap_history.lock().unwrap().push(json!({
                        "state": {
                            "coin": "BTC",
                            "user": "0x0000000000000000000000000000000000000001",
                            "side": "B",
                            "sz": "0.4",
                            "executedSz": "0.0",
                            "executedNtl": "0.0",
                            "minutes": 5,
                            "reduceOnly": false,
                            "randomize": false,
                            "timestamp": now_ms + 18_000
                        },
                        "status": { "status": "activated", "description": "" },
                        "time": now_ms + 18_000,
                        "twapId": 91020
                    }));
                    ctx.execute_manual_command(&q_twap, Some("BTC")).await.unwrap();
                    assert_eq!(ctx.recovery_status().native_unconfirmed_count, 2);

                    // Positive Case A: Operator verifies on venue that attempt #2 was never
                    // accepted -> `resolve twap 2 none` clears attempt #2 cleanly!
                    let dismiss_2 = parse_command("resolve twap 2 none").unwrap();
                    ctx.execute_manual_command(&dismiss_2, Some("BTC"))
                        .await
                        .expect("resolve twap 2 none must succeed");
                    assert_eq!(ctx.recovery_status().native_unconfirmed_count, 1);

                    // Positive Case B: Operator verifies on venue that attempt #1 is `91020`,
                    // which has now finished with `executedSz = 0.2` (venue position = 0.3 while
                    // local Cache still holds 0.1):
                    // `resolve twap 1 91020` binds `91020` in SQLite AND hands exposure into
                    // normal tracked `TerminalAwaitingPositionSync`!
                    *state2.position_szi.lock().unwrap() = "0.3".to_owned();
                    state2.twap_history.lock().unwrap().push(json!({
                        "state": {
                            "coin": "BTC",
                            "user": "0x0000000000000000000000000000000000000001",
                            "side": "B",
                            "sz": "0.4",
                            "executedSz": "0.2",
                            "executedNtl": "10000.0",
                            "minutes": 5,
                            "reduceOnly": false,
                            "randomize": false,
                            "timestamp": now_ms + 18_000
                        },
                        "status": { "status": "finished", "description": "" },
                        "time": now_ms + 30_000,
                        "twapId": 91020
                    }));
                    let bind_1 = parse_command("resolve twap 1 91020").unwrap();
                    ctx.execute_manual_command(&bind_1, Some("BTC"))
                        .await
                        .expect("resolve twap 1 91020 must succeed");
                    assert_eq!(ctx.recovery_status().native_unconfirmed_count, 0);

                    // Because Cache (0.1 = $5k) still lags venue (0.3 = $15k), bound `91020`
                    // MUST keep its 0.2 BTC ($10k) reservation in `TerminalAwaitingPositionSync`,
                    // so opening 0.35 BTC ($17.5k -> $5k + $10k + $17.5k = $32.5k > $30k) is blocked!
                    let over_limit = parse_command("limit buy 0.35 at 50000").unwrap();
                    let err_lag = ctx
                        .execute_manual_command(&over_limit, Some("BTC"))
                        .await
                        .expect_err("bound partial-fill TWAP must stay reserved while Cache lags venue");
                    assert_eq!(err_lag.code, "risk_market_limit", "got: {err_lag:?}");

                    // `reduce_only` remains usable while awaiting position sync.
                    let reduce_ok = parse_command("limit sell 0.05 at 55000 reduce").unwrap();
                    ctx.execute_manual_command(&reduce_ok, Some("BTC"))
                        .await
                        .expect("reduce_only must remain usable");

                    // Once Cache receives the 0.2 BTC fill (0.1 -> 0.3 == venue 0.3), a valid
                    // 0.25 BTC ($12.5k -> $15k + $12.5k = $27.5k <= $30k) opening succeeds!
                    {
                        let btc = ctx.resolve_instrument("BTC").unwrap();
                        let mut cache = ctx.cache.borrow_mut();
                        let mut updated = cache
                            .positions_open(None, Some(&btc.id()), None, None, None)
                            .into_iter()
                            .next()
                            .unwrap()
                            .clone();
                        let fill = nautilus_model::events::OrderFilled::new(
                            TraderId::from("TRADER-001"),
                            StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                            btc.id(),
                            ClientOrderId::from("TWAP-RESOLVE-FILL-1"),
                            nautilus_model::identifiers::VenueOrderId::from("99401"),
                            AccountId::from("HYPERLIQUID-001"),
                            nautilus_model::identifiers::TradeId::from("TWAP-RESOLVE-T-1"),
                            OrderSide::Buy,
                            nautilus_model::enums::OrderType::Market,
                            Quantity::from("0.2000"),
                            Price::from("50000.00"),
                            nautilus_model::types::Currency::USDC(),
                            nautilus_model::enums::LiquiditySide::Taker,
                            UUID4::new(),
                            UnixNanos::from(1_700_000_050_000_000_000u64),
                            UnixNanos::from(1_700_000_050_000_000_000u64),
                            false,
                            Some(updated.id),
                            Some(Money::from("0.00 USDC")),
                            None,
                        );
                        updated.apply(&fill);
                        cache.update_position(&updated).unwrap();
                    }
                    let valid_open = parse_command("limit buy 0.25 at 50000").unwrap();
                    ctx.execute_manual_command(&valid_open, Some("BTC"))
                        .await
                        .expect("after bound TWAP syncs Cache to 0.3 == venue 0.3, valid opening must succeed");

                    Ok(())
                })
                .await
                .unwrap();
        }

        // 4. Daemon #3 restarts: SQLite has 0 pending attempts and ZERO residual unknown exposure!
        state.open_orders.lock().unwrap().clear();
        {
            let cfg3 = make_live_config(
                http_addr,
                ws_addr,
                db_path,
                None,
                Some(Decimal::from(30_000)),
            );
            let host3 = LiveNodeHost::build(&registry, cfg3).unwrap();
            host3
                .run_hosted(move |ctx| async move {
                    wait_until_running(&ctx).await;
                    assert_eq!(
                        ctx.recovery_status().native_unconfirmed_count,
                        0,
                        "restarted daemon must have 0 residual pending native attempts"
                    );
                    let open_25 = parse_command("limit buy 0.25 at 50000").unwrap();
                    ctx.execute_manual_command(&open_25, Some("BTC"))
                        .await
                        .expect("after restart with resolved SQLite and synced 0.3 position, valid 0.25 BTC opening must succeed");
                    Ok(())
                })
                .await
                .unwrap();
        }

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn hip3_startup_reconciliation_covers_all_clearinghouses_and_fails_closed_on_partial_outage() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("hip3_startup_reconcile.sqlite3");

        let state = MockVenueState::new();
        state.enable_hip3_dex.store(true, Ordering::SeqCst);
        *state.position_szi.lock().unwrap() = "0.0".to_owned();
        *state.hip3_position_szi.lock().unwrap() = "0.0".to_owned();

        // Simulate a HIP-3 (`xyz:TSLA`) terminal TWAP fill (20 shares @ $200 = $4,000) occurring
        // STRICTLY AFTER position bootstrap (Cache has 0 xyz:TSLA) and right before `twapHistory`
        // for dex `"xyz"` returns! Default clearinghouse (`BTC`) remains 0.0 throughout!
        *state.on_first_hip3_twap_history_advance.lock().unwrap() = Some((
            "20.0".to_owned(),
            vec![json!({
                "state": {
                    "coin": "xyz:TSLA",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "20.0",
                    "executedSz": "20.0",
                    "executedNtl": "4000.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": "finished", "description": "" },
                "time": 1_700_000_005_000u64,
                "twapId": 95001
            })],
            // Fail the post-`twapHistory` HIP-3 clearinghouse snapshot ONCE during startup so we
            // first verify partial clearinghouse outage (default succeeds, HIP-3 fails) NEVER
            // clears `twap_reconcile_required` and NEVER treats `xyz:TSLA` as flat!
            1,
        ));

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();

        // Limit = $5,000 per market.
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(5_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let tsla = ctx
                .resolve_instrument("xyz:TSLA")
                .expect("HIP-3 instrument xyz:TSLA must be loaded from allPerpMetas");
            assert_eq!(tsla.raw_symbol().as_str(), "xyz:TSLA");

            // 1. Startup HIP-3 clearinghouse snapshot failed once while default succeeded ->
            //    `twap_reconcile_required` MUST STILL BE TRUE (fail-closed, never treated flat)!
            assert!(
                ctx.risk_gate().needs_account_twap_reconcile(),
                "HIP-3 clearinghouse outage must keep twap_reconcile_required = true"
            );

            // 2. First opening attempt on `xyz:TSLA` (`limit buy 10 at 200` = $2,000) triggers
            //    account-wide retry across BOTH clearinghouses: HIP-3 clearinghouse now succeeds
            //    and reports 20.0 xyz:TSLA ($4,000) vs local Cache 0.0 -> installs $4,000 lag
            //    reservation -> $4,000 + $2,000 = $6,000 > $5,000 -> MUST BE REJECTED!
            let over_tsla = parse_command("limit buy 10 at 200").unwrap();
            let err = ctx
                .execute_manual_command(&over_tsla, Some("xyz:TSLA"))
                .await
                .expect_err("HIP-3 terminal fill between bootstrap and twapHistory must block over-limit opening");
            assert_eq!(err.code, "risk_market_limit", "got: {err:?}");
            assert!(
                !ctx.risk_gate().needs_account_twap_reconcile(),
                "once both clearinghouses succeed, account-wide gate clears while xyz:TSLA lag stays reserved"
            );

            // 3. Default clearinghouse instrument (`BTC`, 0 position) within $5,000 still succeeds
            //    without being permanently wedged by `xyz:TSLA`'s position lag!
            let btc_ok = parse_command("limit buy 0.05 at 50000").unwrap();
            ctx.execute_manual_command(&btc_ok, Some("BTC"))
                .await
                .expect("BTC opening within $5k limit must succeed once all clearinghouses reconciled");

            // 4. Inject the delayed 20.0 xyz:TSLA position into local Cache (Cache == venue 20.0)
            //    -> valid `limit buy 4 at 200` ($4,000 + $800 = $4,800 <= $5,000) now succeeds!
            {
                let fill = nautilus_model::events::OrderFilled::new(
                    TraderId::from("TRADER-001"),
                    StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                    tsla.id(),
                    ClientOrderId::from("HIP3-COLD-START-FILL-1"),
                    nautilus_model::identifiers::VenueOrderId::from("95901"),
                    AccountId::from("HYPERLIQUID-001"),
                    nautilus_model::identifiers::TradeId::from("HIP3-COLD-T-1"),
                    OrderSide::Buy,
                    nautilus_model::enums::OrderType::Market,
                    Quantity::from("20.00"),
                    Price::from("200.00"),
                    nautilus_model::types::Currency::USDC(),
                    nautilus_model::enums::LiquiditySide::Taker,
                    UUID4::new(),
                    UnixNanos::from(1_700_000_020_000_000_000u64),
                    UnixNanos::from(1_700_000_020_000_000_000u64),
                    false,
                    Some(nautilus_model::identifiers::PositionId::from(
                        "HIP3-TSLA-POS-1",
                    )),
                    Some(Money::from("0.00 USDC")),
                    None,
                );
                let pos = nautilus_model::position::Position::new(&tsla, fill);
                ctx.cache
                    .borrow_mut()
                    .add_position(&pos, nautilus_model::enums::OmsType::Netting)
                    .unwrap();
            }

            let valid_tsla = parse_command("limit buy 4 at 200").unwrap();
            ctx.execute_manual_command(&valid_tsla, Some("xyz:TSLA"))
                .await
                .expect("after HIP-3 Cache catches up to venue 20.0, valid $800 opening must succeed");
            assert!(
                state_check
                    .actions()
                    .iter()
                    .any(|a| a.get("type").and_then(Value::as_str) == Some("order")),
                "valid HIP-3 order must reach mock venue"
            );

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn batch_buy_market_and_trigger_market_signed_prices_never_exceed_risk_budget() {
    use velo_command::strategy::StrategyBatchOrder;
    use velod::bridge::{
        BridgeLiveWaiters, BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge,
    };

    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("batch_signed_price_cap.sqlite3");

        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0.0".to_owned();

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();

        // max_order_notional = $10,410 (so 0.2 @ 52,000 raw = $10,400 <= limit,
        // but 0.2 @ 52,260 with +50 bps slippage = $10,452 > limit!).
        // max_market_exposure = $50,000.
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            Some(Decimal::from(10_410)),
            Some(Decimal::from(50_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let btc = ctx.resolve_instrument("BTC").unwrap();

            // Seed exact fresh quote: bid = 49999.00, ask = 50000.00.
            let now_ns = get_atomic_clock_realtime().get_time_ns();
            let initial_quote = QuoteTick::new(
                btc.id(),
                Price::from("49999.00"),
                Price::from("50000.00"),
                Quantity::from("5.0000"),
                Quantity::from("5.0000"),
                now_ns,
                now_ns,
            );
            ctx.cache.borrow_mut().add_quote(initial_quote).unwrap();

            let sid = StrategyId::from("VELO-STRAT-CAP-CHECK");
            let (market_tx, _market_rx) = mpsc::channel(16);
            let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
            let bridge = VeloStrategyBridge::new_live(
                sid,
                BridgeSubscriptions {
                    instrument_id: btc.id(),
                    quotes: false,
                    trades: false,
                    book_deltas: false,
                    bar_types: vec![],
                },
                market_tx,
                exec_tx,
                BridgeLiveWaiters::new(),
                ctx.risk_gate(),
                velod::engine_adapters::intent_store_from_db(ctx.intent_db()),
                BridgeTelemetry::default(),
            );
            ctx.attach_strategy(bridge).unwrap();

            // 1. Over-limit BUY batch stop-market & take-profit-market MUST be rejected using
            //    the +50 bps slippage-inclusive outbound limit price ($10,452 > $10,410)!
            let err_stop = ctx
                .execute_strategy_batch(
                    sid,
                    &[StrategyBatchOrder::Stop {
                        side: OrderSide::Buy,
                        amount: "0.2".into(),
                        trigger: "52000".into(),
                        limit_price: None,
                        reduce_only: false,
                    }],
                    &btc,
                )
                .await
                .expect_err("BUY batch stop-market exceeding max_order_notional after +50bps slippage must be rejected");
            assert_eq!(err_stop.code, "risk_order_limit", "got: {err_stop:?}");

            let err_take = ctx
                .execute_strategy_batch(
                    sid,
                    &[StrategyBatchOrder::Take {
                        side: OrderSide::Buy,
                        amount: "0.2".into(),
                        trigger: "52000".into(),
                        limit_price: None,
                        reduce_only: false,
                    }],
                    &btc,
                )
                .await
                .expect_err("BUY batch take-profit-market exceeding max_order_notional after +50bps slippage must be rejected");
            assert_eq!(err_take.code, "risk_order_limit", "got: {err_take:?}");
            assert!(
                state_check.actions().is_empty(),
                "rejected trigger-market orders must never be sent to venue"
            );

            // 2. Admitted batch with BUY stop-market (`50000` -> cap `50250`), BUY take-profit-market
            //    (`48000` -> cap `48240`), and BUY market (`50000`, `100 bps` -> cap `50500`):
            //    verify EVERY actual signed WS wire `p` satisfies `signed_p <= risk_approved_budget_px`!
            ctx.execute_strategy_batch(
                sid,
                &[
                    StrategyBatchOrder::Stop {
                        side: OrderSide::Buy,
                        amount: "0.2".into(),
                        trigger: "50000".into(),
                        limit_price: None,
                        reduce_only: false,
                    },
                    StrategyBatchOrder::Take {
                        side: OrderSide::Buy,
                        amount: "0.2".into(),
                        trigger: "48000".into(),
                        limit_price: None,
                        reduce_only: false,
                    },
                    StrategyBatchOrder::Market {
                        side: OrderSide::Buy,
                        amount: "0.2".into(),
                        slippage_bps: Some(100),
                        reduce_only: false,
                    },
                ],
                &btc,
            )
            .await
            .expect("within-limit batch must succeed");

            let actions = state_check.actions();
            let first_order_action = actions
                .iter()
                .find(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .expect("expected signed WS order action");
            let wire_orders = first_order_action["orders"].as_array().unwrap();
            assert_eq!(wire_orders.len(), 3, "wire orders: {wire_orders:?}");

            let p0 = Decimal::from_str_exact(wire_orders[0]["p"].as_str().unwrap()).unwrap();
            let p1 = Decimal::from_str_exact(wire_orders[1]["p"].as_str().unwrap()).unwrap();
            let p2 = Decimal::from_str_exact(wire_orders[2]["p"].as_str().unwrap()).unwrap();
            assert_eq!(p0, Decimal::from(50_250), "BUY stop-market signed price");
            assert_eq!(p1, Decimal::from(48_240), "BUY take-profit-market signed price");
            assert_eq!(p2, Decimal::from(50_500), "BUY market 100bps signed price");
            assert!(p0 * Decimal::from_str_exact("0.2").unwrap() <= Decimal::from(10_410));
            assert!(p1 * Decimal::from_str_exact("0.2").unwrap() <= Decimal::from(10_410));
            assert!(p2 * Decimal::from_str_exact("0.2").unwrap() <= Decimal::from(10_410));

            // 3. Upward quote jump DURING `admit_with_twap_reconcile` MUST NOT cause the signed
            //    outbound IOC limit price `p` to exceed the risk-approved budget cap (`50250`)!
            //    Seed an active TWAP that fills 0.0 and terminates so `admit_with_twap_reconcile`
            //    pauses on `delay_next_clearinghouse_response` while we jump the cached ask quote
            //    from `$50,000` to `$55,000` (+10%)!
            ctx.risk_gate().bind_native_twap(
                &ClientOrderId::from("TWAP-QUOTE-JUMP-SEED"),
                96001,
                btc.id(),
                Decimal::from_str_exact("0.9").unwrap(), // $45k -> forces reconcile on next open!
                Decimal::from(50_000),
            );
            // Make `96001` finish with `executedSz = 0.01` so `admit_with_twap_reconcile` calls
            // `sync_terminal_twap_positions` -> hits `delay_next_clearinghouse_response`!
            *state_check.position_szi.lock().unwrap() = "0.0".to_owned();
            *state_check.twap_history.lock().unwrap() = vec![json!({
                "state": {
                    "coin": "BTC",
                    "user": "0x0000000000000000000000000000000000000001",
                    "side": "B",
                    "sz": "0.9",
                    "executedSz": "0.01",
                    "executedNtl": "500.0",
                    "minutes": 5,
                    "reduceOnly": false,
                    "randomize": false,
                    "timestamp": 1_700_000_000_000u64
                },
                "status": { "status": "finished", "description": "" },
                "time": 1_700_000_005_000u64,
                "twapId": 96001
            })];
            let (ch_started_tx, ch_started_rx) = tokio::sync::oneshot::channel();
            let (ch_release_tx, ch_release_rx) = tokio::sync::oneshot::channel();
            *state_check.delay_next_clearinghouse_response.lock().unwrap() =
                Some((ch_started_tx, ch_release_rx));

            let action_count_before = state_check.actions().len();
            let jump_legs = [StrategyBatchOrder::Market {
                side: OrderSide::Buy,
                amount: "0.2".into(),
                slippage_bps: Some(50), // budgeted at 50000 * 1.005 = 50250 ($10,050 <= $10,410)!
                reduce_only: false,
            }];
            let submit_fut = ctx.execute_strategy_batch(sid, &jump_legs, &btc);
            tokio::pin!(submit_fut);

            // Mid-flight quote jump to $51,900:
            // - Nautilus `RiskEngine` sees 0.2 * $51,900 = $10,380 <= $10,410 and ALLOWS the order.
            // - Without our cap, Hyperliquid would sign 51,900 * 1.005 = 52,159.50 ($10,431.90 > $10,410)!
            // - With `PARAMS_ORDER_LIMIT_PRICE_CAP`, Hyperliquid MUST clamp signed `p` to <= 50,250!
            let jumped_quote = QuoteTick::new(
                btc.id(),
                Price::from("51899.00"),
                Price::from("51900.00"),
                Quantity::from("5.0000"),
                Quantity::from("5.0000"),
                UnixNanos::from(1_700_000_010_000_000_000u64),
                UnixNanos::from(1_700_000_010_000_000_000u64),
            );
            let mut ch_started_rx = Some(ch_started_rx);
            let mut ch_release_tx = Some(ch_release_tx);
            let batch_res = loop {
                tokio::select! {
                    res = &mut submit_fut => break res,
                    _ = async {
                        if let Some(rx) = ch_started_rx.take() {
                            let _ = rx.await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {
                        // Mid-flight during `admit_with_twap_reconcile`: jump quote to $51,900!
                        ctx.cache.borrow_mut().add_quote(jumped_quote).unwrap();
                        if let Some(tx) = ch_release_tx.take() {
                            let _ = tx.send(());
                        }
                    }
                }
            };
            batch_res.expect("batch market order after reconcile release must succeed");

            let post_actions = state_check.actions();
            let jumped_action = post_actions[action_count_before..]
                .iter()
                .find(|a| a.get("type").and_then(Value::as_str) == Some("order"))
                .expect("expected signed WS order action for quote-jump batch");
            let jumped_p = Decimal::from_str_exact(
                jumped_action["orders"][0]["p"].as_str().unwrap(),
            )
            .unwrap();
            assert!(
                jumped_p <= Decimal::from(50_250),
                "signed wire IOC price MUST be clamped <= risk-approved cap 50250 despite quote jump to 51900, got {jumped_p}"
            );
            assert_eq!(
                jumped_p,
                Decimal::from(50_250),
                "signed wire IOC price must lock to exact risk-approved cap 50250"
            );

            ctx.remove_strategy(&sid).unwrap();
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn run_hosted_cancellation_during_startup_twap_reconciliation_aborts_watcher_and_keeps_recovery_gate_closed()
 {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();

        // Sub-case 1: External cancellation of `run_hosted` while startup TWAP reconciliation is in flight.
        {
            let db_path = dir.path().join("cancel-during-twap-reconcile.sqlite3");
            let (twap_started_tx, twap_started_rx) = tokio::sync::oneshot::channel();
            let (twap_release_tx, twap_release_rx) = tokio::sync::oneshot::channel();
            *state.delay_next_twap_history_response.lock().unwrap() =
                Some((twap_started_tx, twap_release_rx));

            let cfg = make_live_config(
                http_addr,
                ws_addr,
                db_path.clone(),
                None,
                Some(Decimal::from(50_000)),
            );
            let host = LiveNodeHost::build(&registry, cfg).unwrap();
            let weak_cache = std::rc::Rc::downgrade(&host.ctx.cache);
            let recovery_gate = host.ctx.recovery_gate.clone().unwrap();
            assert!(!recovery_gate.state().ready);

            {
                let hosted = host.run_hosted(|_ctx| async move {
                    std::future::pending::<anyhow::Result<()>>().await
                });
                tokio::pin!(hosted);
                tokio::select! {
                    biased;
                    res = &mut hosted => {
                        panic!("run_hosted unexpectedly finished before twapHistory arrived: {res:?}");
                    }
                    res = timeout(Duration::from_secs(10), twap_started_rx) => {
                        res.expect("timed out waiting for startup twapHistory request")
                            .expect("twapHistory started sender dropped");
                    }
                }
            }

            // Release the held HTTP response and yield so any unaborted watcher would complete.
            let _ = twap_release_tx.send(());
            tokio::time::sleep(Duration::from_millis(50)).await;

            assert!(
                weak_cache.upgrade().is_none(),
                "Cache and VeloIntentDatabase must be released after cancelling run_hosted during reconciliation"
            );
            assert!(
                !recovery_gate.state().ready,
                "aborted startup watcher must NOT open recovery_gate after cancellation"
            );
            let conn = rusqlite::Connection::open(&db_path).expect("open SQLite DB after cancel");
            let integrity: String = conn
                .query_row("PRAGMA integrity_check", [], |row| row.get(0))
                .expect("PRAGMA integrity_check");
            assert_eq!(integrity, "ok");
            drop(conn);
            std::fs::remove_file(&db_path).expect("remove closed SQLite DB file");
        }

        // Sub-case 2: Host exits while startup TWAP reconciliation is in flight -> `watcher.finish()`
        // cancels reconciliation promptly without waiting for the blocked HTTP response or opening the gate.
        {
            let db_path = dir.path().join("host-exit-during-twap-reconcile.sqlite3");
            let (twap_started_tx, twap_started_rx) = tokio::sync::oneshot::channel();
            let (twap_release_tx, twap_release_rx) = tokio::sync::oneshot::channel();
            *state.delay_next_twap_history_response.lock().unwrap() =
                Some((twap_started_tx, twap_release_rx));

            let cfg = make_live_config(
                http_addr,
                ws_addr,
                db_path.clone(),
                None,
                Some(Decimal::from(50_000)),
            );
            let host = LiveNodeHost::build(&registry, cfg).unwrap();
            let weak_cache = std::rc::Rc::downgrade(&host.ctx.cache);
            let recovery_gate = host.ctx.recovery_gate.clone().unwrap();
            assert!(!recovery_gate.state().ready);

            timeout(
                Duration::from_secs(10),
                host.run_hosted(|_ctx| async move {
                    twap_started_rx
                        .await
                        .expect("twapHistory request must start during reconciliation");
                    Ok(())
                }),
            )
            .await
            .expect("run_hosted must not block on held twapHistory when host exits")
            .expect("run_hosted should shut down cleanly");

            let _ = twap_release_tx.send(());
            tokio::time::sleep(Duration::from_millis(50)).await;

            assert!(
                weak_cache.upgrade().is_none(),
                "Cache and VeloIntentDatabase must be released after host exit during reconciliation"
            );
            assert!(
                !recovery_gate.state().ready,
                "cancelled startup watcher must NOT open recovery_gate"
            );
            let conn = rusqlite::Connection::open(&db_path).expect("open SQLite DB after exit");
            let integrity: String = conn
                .query_row("PRAGMA integrity_check", [], |row| row.get(0))
                .expect("PRAGMA integrity_check");
            assert_eq!(integrity, "ok");
            drop(conn);
            std::fs::remove_file(&db_path).expect("remove closed SQLite DB file");
        }

        http_task.abort();
        ws_task.abort();
    });
}

fn read_db_meta_restored_flag(db_path: &std::path::Path) -> i64 {
    let conn = rusqlite::Connection::open(db_path).expect("open SQLite DB to read db_meta");
    conn.query_row(
        "SELECT restored_requires_reconcile FROM db_meta WHERE id = 1",
        [],
        |row| row.get(0),
    )
    .expect("read db_meta.restored_requires_reconcile")
}

#[test]
fn restored_reconcile_fails_closed_without_exposure_limit_on_twap_history_or_db_error() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let account_id = AccountId::from("HYPERLIQUID-001");
        let registry = VenueRegistry::with_defaults();

        // Sub-case A: No exposure limit configured + pending native attempt + venue twapHistory
        // failing -> startup reconciliation MUST fail closed and keep `restored_requires_reconcile`
        // active in BOTH memory and SQLite `db_meta` (never clearing on `!needs_account_twap_reconcile`).
        {
            let src_path = dir.path().join("no-limit-src.sqlite3");
            let backup_path = dir.path().join("no-limit-backup.sqlite3");
            let db_path = dir.path().join("no-limit-restored.sqlite3");
            {
                let db =
                    VeloIntentDatabase::open(&src_path, velod::Environment::Testnet, account_id)
                        .unwrap();
                db.record_native_attempt(
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    "twap buy 0.05 5m",
                )
                .unwrap();
                db.backup_to(&backup_path).unwrap();
            }
            let receipt = VeloIntentDatabase::restore_from_backup(&backup_path, &db_path).unwrap();
            assert!(receipt.restored_requires_reconcile);
            assert_eq!(read_db_meta_restored_flag(&db_path), 1);

            let state = MockVenueState::new();
            state.fail_twap_history_times.store(100, Ordering::SeqCst);
            let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
            let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

            // Explicitly NO `max_market_exposure` limit!
            let cfg = make_live_config(http_addr, ws_addr, db_path.clone(), None, None);
            let host = LiveNodeHost::build(&registry, cfg).unwrap();

            let state_clone = Arc::clone(&state);
            let db_path_clone = db_path.clone();
            host.run_hosted(move |ctx| async move {
                wait_until_running(&ctx).await;
                assert!(
                    state_clone.twap_history_http_count.load(Ordering::SeqCst) >= 1,
                    "startup restore reconciliation must query twapHistory even without exposure limit"
                );
                assert!(
                    ctx.risk_gate.restored_reconcile_required(),
                    "restored_requires_reconcile MUST stay true when twapHistory fails without exposure limit"
                );
                assert_eq!(
                    read_db_meta_restored_flag(&db_path_clone),
                    1,
                    "db_meta.restored_requires_reconcile MUST remain 1 on disk when twapHistory fails"
                );
                let status = ctx.recovery_status();
                assert_eq!(
                    status.state,
                    velo_command::protocol::RecoveryState::WaitingForReconciliation
                );
                assert!(status.last_error.is_some());

                // Opening order stays blocked while venue twapHistory fails.
                let open_cmd = parse_command("limit buy 0.01 at 49000").unwrap();
                let open_err = ctx
                    .execute_manual_command(&open_cmd, Some("BTC"))
                    .await
                    .expect_err("opening order must be rejected while restored reconcile fails");
                assert_eq!(open_err.code, "reconciliation_required");
                assert_eq!(read_db_meta_restored_flag(&db_path_clone), 1);

                // Venue recovers -> retry succeeds and clears latch in memory + SQLite db_meta!
                state_clone
                .fail_twap_history_times
                .store(0, Ordering::SeqCst);
                assert!(
                    ctx.try_complete_restored_reconciliation().await,
                    "reconcile retry must succeed once venue recovers"
                );
                assert!(!ctx.risk_gate.restored_reconcile_required());
                assert_eq!(read_db_meta_restored_flag(&db_path_clone), 0);
                assert_eq!(
                    ctx.recovery_status().state,
                    velo_command::protocol::RecoveryState::Ready
                );
                Ok(())
            })
            .await
            .unwrap();

            http_task.abort();
            ws_task.abort();
        }

        // Sub-case B: Pending-attempt DB read failure (no exposure limit) MUST fail closed
        // instead of converting DB errors into an empty pending list and clearing the restore latch.
        {
            let src_path = dir.path().join("db-err-src.sqlite3");
            let backup_path = dir.path().join("db-err-backup.sqlite3");
            let db_path = dir.path().join("db-err-restored.sqlite3");
            {
                let db =
                    VeloIntentDatabase::open(&src_path, velod::Environment::Testnet, account_id)
                        .unwrap();
                db.backup_to(&backup_path).unwrap();
            }
            VeloIntentDatabase::restore_from_backup(&backup_path, &db_path).unwrap();
            assert_eq!(read_db_meta_restored_flag(&db_path), 1);

            let state = MockVenueState::new();
            state.fail_twap_history_times.store(100, Ordering::SeqCst);
            let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
            let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

            let cfg = make_live_config(http_addr, ws_addr, db_path.clone(), None, None);
            let host = LiveNodeHost::build(&registry, cfg).unwrap();

            let state_clone = Arc::clone(&state);
            let db_path_clone = db_path.clone();
            host.run_hosted(move |ctx| async move {
                wait_until_running(&ctx).await;
                assert!(ctx.risk_gate.restored_reconcile_required());

                // Corrupt/drop `native_order_attempts` so `db.pending_native_attempts()` returns Err,
                // then make venue healthy and invoke account reconciliation.
                {
                    let conn = rusqlite::Connection::open(&db_path_clone).unwrap();
                    conn.execute_batch("DROP TABLE native_order_attempts;")
                        .unwrap();
                }
                state_clone
                .fail_twap_history_times
                .store(0, Ordering::SeqCst);

                let err = ctx
                    .reconcile_account_recovery()
                    .await
                    .expect_err("pending_native_attempts DB error MUST fail reconciliation closed");
                assert!(
                    err.contains("pending native attempts"),
                    "expected pending native attempts error, got: {err}"
                );
                assert!(
                    ctx.risk_gate.restored_reconcile_required(),
                    "restored_requires_reconcile MUST stay true after pending-attempt DB read error"
                );
                assert_eq!(
                    read_db_meta_restored_flag(&db_path_clone),
                    1,
                    "db_meta.restored_requires_reconcile MUST stay 1 after pending-attempt DB read error"
                );
                Ok(())
            })
            .await
            .unwrap();

            http_task.abort();
            ws_task.abort();
        }
    });
}

#[test]
fn restored_reconcile_retry_recovers_in_single_run_and_allows_reduce_only_orders_and_twaps() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let account_id = AccountId::from("HYPERLIQUID-001");
        let registry = VenueRegistry::with_defaults();

        // Create a restored DB with ZERO active TWAPs and `restored_requires_reconcile = 1`.
        let src_path = dir.path().join("retry-src.sqlite3");
        let backup_path = dir.path().join("retry-backup.sqlite3");
        let db_path = dir.path().join("retry-restored.sqlite3");
        {
            let db = VeloIntentDatabase::open(&src_path, velod::Environment::Testnet, account_id)
                .unwrap();
            db.backup_to(&backup_path).unwrap();
        }
        let receipt = VeloIntentDatabase::restore_from_backup(&backup_path, &db_path).unwrap();
        assert!(receipt.restored_requires_reconcile);
        assert_eq!(read_db_meta_restored_flag(&db_path), 1);

        let state = MockVenueState::new();
        // Hold an open long 0.1 BTC position so `sell ... reduce` orders/TWAPs are valid reductions,
        // and fail `twapHistory` initially so startup restore reconciliation fails.
        *state.position_szi.lock().unwrap() = "0.1".to_owned();
        state.fail_twap_history_times.store(100, Ordering::SeqCst);

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;

        // Exposure limit configured + ZERO active TWAPs (exact Finding 3 + Finding 4 scenario!).
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path.clone(),
            None,
            Some(Decimal::from(50_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        let state_clone = Arc::clone(&state);
        let db_path_clone = db_path.clone();
        host.run_hosted(move |ctx| async move {
            // Wait for baseline connection + ordinary Nautilus startup reconciliation + initial
            // watcher pass (which opens `recovery_gate` even though restore reconcile failed!).
            wait_until_running(&ctx).await;

            assert!(
                ctx.recovery_gate.as_ref().unwrap().state().ready,
                "shared venue recovery_gate MUST be open once ordinary recovery completes"
            );
            assert!(
                ctx.risk_gate.restored_reconcile_required(),
                "restore latch MUST stay active while venue twapHistory fails"
            );
            assert_eq!(read_db_meta_restored_flag(&db_path_clone), 1);
            assert_eq!(
                ctx.recovery_status().state,
                velo_command::protocol::RecoveryState::WaitingForReconciliation
            );

            // 1. Opening standard order -> blocked (`reconciliation_required`), NOT sent to venue.
            let open_order_cmd = parse_command("limit buy 0.01 at 49000").unwrap();
            let open_order_err = ctx
                .execute_manual_command(&open_order_cmd, Some("BTC"))
                .await
                .expect_err("opening standard order MUST be blocked during restore wait");
            assert_eq!(open_order_err.code, "reconciliation_required");
            assert!(
                state_clone.actions().is_empty(),
                "blocked opening standard order must not dispatch to venue"
            );

            // 2. Opening native TWAP -> blocked (`reconciliation_required`), NOT sent to venue.
            let open_twap_cmd = parse_command("twap buy 0.01 over 5").unwrap();
            let open_twap_err = ctx
                .execute_manual_command(&open_twap_cmd, Some("BTC"))
                .await
                .expect_err("opening native TWAP MUST be blocked during restore wait");
            assert_eq!(open_twap_err.code, "reconciliation_required");
            assert!(
                state_clone.actions().is_empty(),
                "blocked opening native TWAP must not dispatch to venue"
            );

            // 3. Reduce-only standard order -> admitted AND dispatched to mock venue WS!
            let reduce_order_cmd = parse_command("limit sell 0.01 at 51000 reduce").unwrap();
            let reduce_order_res = ctx
                .execute_manual_command(&reduce_order_cmd, Some("BTC"))
                .await
                .expect("reduce_only standard order MUST reach venue dispatch during restore wait");
            assert!(matches!(
                reduce_order_res.exchange,
                Some(ExchangeResult::Order(_))
            ));
            assert!(
                state_clone.actions().iter().any(|a| {
                    a.get("type").and_then(Value::as_str) == Some("order")
                        && a.pointer("/orders/0/r").and_then(Value::as_bool) == Some(true)
                }),
                "reduce_only standard order must be observed on venue WS: {:?}",
                state_clone.actions()
            );

            // 4. Reduce-only native TWAP -> admitted AND dispatched to mock venue WS!
            let reduce_twap_cmd = parse_command("twap sell 0.01 over 5 reduce").unwrap();
            let reduce_twap_res = ctx
                .execute_manual_command(&reduce_twap_cmd, Some("BTC"))
                .await
                .expect("reduce_only native TWAP MUST reach venue dispatch during restore wait");
            assert!(matches!(
                reduce_twap_res.exchange,
                Some(ExchangeResult::TwapPlaced(ref t)) if t.reduce_only
            ));
            assert!(
                state_clone.actions().iter().any(|a| {
                    a.get("type").and_then(Value::as_str) == Some("twapOrder")
                        && a.pointer("/twap/r").and_then(Value::as_bool) == Some(true)
                }),
                "reduce_only native TWAP must be observed on venue WS: {:?}",
                state_clone.actions()
            );

            // Restore latch is still active because venue twapHistory is still failing.
            assert!(ctx.risk_gate.restored_reconcile_required());
            assert_eq!(read_db_meta_restored_flag(&db_path_clone), 1);

            // 5. Venue recovers -> retry succeeds in the SAME live-host run (even with exposure
            //    limit configured and ZERO active TWAPs!), clearing the latch in memory + SQLite
            //    db_meta and allowing a subsequent opening order to dispatch to the venue!
            state_clone
                .fail_twap_history_times
                .store(0, Ordering::SeqCst);
            let recovered_open_res = ctx
                .execute_manual_command(&open_order_cmd, Some("BTC"))
                .await
                .expect("opening order MUST succeed after venue recovers in the same run");
            assert!(matches!(
                recovered_open_res.exchange,
                Some(ExchangeResult::Order(_))
            ));
            assert!(
                !ctx.risk_gate.restored_reconcile_required(),
                "restored_reconcile_required must be false after recovery"
            );
            assert_eq!(
                read_db_meta_restored_flag(&db_path_clone),
                0,
                "db_meta.restored_requires_reconcile must be durably cleared to 0"
            );
            assert_eq!(
                ctx.recovery_status().state,
                velo_command::protocol::RecoveryState::Ready
            );
            assert!(
                state_clone.actions().iter().any(|a| {
                    a.get("type").and_then(Value::as_str) == Some("order")
                        && a.pointer("/orders/0/r").and_then(Value::as_bool) == Some(false)
                }),
                "opening standard order after recovery must dispatch to venue WS: {:?}",
                state_clone.actions()
            );
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn multi_hip3_dex_startup_reconciliation_with_rtt_latency_succeeds_within_budget_and_enforces_hip3_exposure()
 {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("multi_hip3_rtt_reconcile.sqlite3");

        let state = MockVenueState::new();
        // Simulate Hyperliquid testnet with 35 permissionless HIP-3 dexes (36 total clearinghouses)
        // and 200ms artificial RTT latency per Info call (serial 36 * 200ms = 7.2s per sweep ->
        // 14.4s across twapHistory + clearinghouseState, exceeding the 10s reconciliation timeout).
        state.extra_hip3_dex_count.store(35, Ordering::SeqCst);
        state.info_delay_ms.store(200, Ordering::SeqCst);
        *state.position_szi.lock().unwrap() = "0.0".to_owned();
        *state.active_extra_hip3_dex.lock().unwrap() =
            Some(("hip12".to_owned(), "10.0".to_owned()));

        // Historical filled orders (BTC + hip12:ASSET) replayed during Nautilus startup
        // reconciliation MUST NOT pollute `order_intents` / `Unconfirmed Orders`.
        *state.historical_orders.lock().unwrap() = vec![
            json!({
                "order": {
                    "coin": "BTC",
                    "side": "B",
                    "limitPx": "50000.0",
                    "sz": "0.0",
                    "oid": 81001,
                    "timestamp": 1_700_000_000_000u64,
                    "origSz": "0.01",
                    "cloid": "0x00000000000000000000000000081001"
                },
                "status": "filled",
                "statusTimestamp": 1_700_000_001_000u64
            }),
            json!({
                "order": {
                    "coin": "hip12:ASSET",
                    "side": "B",
                    "limitPx": "100.0",
                    "sz": "0.0",
                    "oid": 81002,
                    "timestamp": 1_700_000_002_000u64,
                    "origSz": "10.0",
                    "cloid": "0x00000000000000000000000000081002"
                },
                "status": "filled",
                "statusTimestamp": 1_700_000_003_000u64
            }),
        ];
        *state.user_fills.lock().unwrap() = vec![json!({
            "coin": "hip12:ASSET",
            "px": "100.0",
            "sz": "10.0",
            "side": "B",
            "time": 1_700_000_003_000u64,
            "startPosition": "0.0",
            "dir": "Open Long",
            "closedPnl": "0.0",
            "hash": "0xabc1",
            "oid": 81002,
            "crossed": true,
            "fee": "0.1",
            "tid": 91002,
            "feeToken": "USDC"
        })];
        // Active opening TWAP on `hip12:ASSET` (35 units @ $100 = $3,500) + $1,000 open position =
        // $4,500 total exposure on `hip12:ASSET`.
        *state.twap_history.lock().unwrap() = vec![json!({
            "state": {
                "coin": "hip12:ASSET",
                "user": "0x0000000000000000000000000000000000000001",
                "side": "B",
                "sz": "35.0",
                "executedSz": "0.0",
                "executedNtl": "0.0",
                "minutes": 10,
                "reduceOnly": false,
                "randomize": false,
                "timestamp": 1_700_000_004_000u64
            },
            "status": { "status": "activated", "description": "" },
            "time": 1_700_000_004_000u64,
            "twapId": 96001
        })];

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();

        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(5_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_check = Arc::clone(&state);

        let started = std::time::Instant::now();
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let elapsed = started.elapsed();

            // 1. Account-wide TWAP + position startup reconciliation completes cleanly well within
            //    budget (no timeout) despite 36 clearinghouses and 200ms RTT!
            let status = ctx.recovery_status();
            assert_eq!(
                status.state,
                velo_command::protocol::RecoveryState::Ready,
                "expected Ready after multi-dex startup reconcile, got: {status:?}"
            );
            assert_eq!(status.last_error, None, "unexpected error: {status:?}");
            assert!(
                !ctx.risk_gate().needs_account_twap_reconcile(),
                "account TWAP reconcile gate must be cleared"
            );
            assert!(
                elapsed < Duration::from_secs(8),
                "36-dex startup reconciliation with 200ms RTT must stay well below serial timeout, took {elapsed:?}"
            );
            assert_eq!(
                state_check.twap_history_http_count.load(Ordering::SeqCst),
                1,
                "startup must issue exactly 1 account-wide twapHistory request across 36 dexes"
            );
            assert!(
                state_check.all_dexs_ws_count.load(Ordering::SeqCst) >= 1,
                "36-dex startup reconciliation must use authoritative allDexsClearinghouseState WS snapshot"
            );
            assert!(
                state_check.clearinghouse_http_count.load(Ordering::SeqCst) <= 10,
                "allDexsClearinghouseState WS snapshot must avoid 36-dex HTTP fan-out, saw {}",
                state_check.clearinghouse_http_count.load(Ordering::SeqCst)
            );

            // 2. Clean DB reconciling historical filled orders MUST report 0 Unconfirmed Orders!
            assert_eq!(
                status.pending_count, 0,
                "historical filled orders must not pollute order_intents / Unconfirmed Orders"
            );
            assert_eq!(ctx.pending_orders().total, 0);

            // 3. Active HIP-3 exposure ($1,000 position + $3,500 active TWAP = $4,500) is enforced:
            //    adding $1,000 (`limit buy 10 at 100`) -> $5,500 > $5,000 -> REJECTED!
            let over_hip12 = parse_command("limit buy 10 at 100").unwrap();
            let err = ctx
                .execute_manual_command(&over_hip12, Some("hip12:ASSET"))
                .await
                .expect_err("over-limit HIP-3 opening must be rejected");
            assert_eq!(err.code, "risk_market_limit", "got: {err:?}");

            // 4. Compliant opening on default BTC clearinghouse ($2,500 <= $5,000) succeeds!
            let btc_ok = parse_command("limit buy 0.05 at 50000").unwrap();
            ctx.execute_manual_command(&btc_ok, Some("BTC"))
                .await
                .expect("compliant BTC opening must succeed");

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn twap_reconcile_failure_surfaces_waiting_status_blocks_openings_and_self_recovers_to_ready() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("twap_reconcile_status_recovery.sqlite3");

        let state = MockVenueState::new();
        *state.position_szi.lock().unwrap() = "0.1".to_owned();
        // Fail `twapHistory` during initial startup so account-wide TWAP reconciliation stays
        // incomplete on a fresh (non-restored) DB with `--max-market-exposure`.
        state.fail_twap_history_times.store(100, Ordering::SeqCst);

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();

        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(30_000)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();
        let state_clone = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // 1. While TWAP reconciliation is incomplete, `RecoveryStatus` MUST NOT falsely report
            //    `Ready` — it must report `WaitingForReconciliation` with the diagnostic error!
            let degraded = ctx.recovery_status();
            assert_eq!(
                degraded.state,
                velo_command::protocol::RecoveryState::WaitingForReconciliation,
                "incomplete TWAP reconcile must not show unqualified Ready: {degraded:?}"
            );
            assert!(
                degraded
                    .last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("twapHistory")),
                "last_error must surface twapHistory failure diagnostic: {degraded:?}"
            );
            assert!(ctx.risk_gate().needs_account_twap_reconcile());
            assert!(ctx.risk_gate().account_reconcile_blocking());

            // 2. Opening order is refused fail-closed while reduce-only remains allowed!
            let open_cmd = parse_command("limit buy 0.05 at 50000").unwrap();
            let err = ctx
                .execute_manual_command(&open_cmd, Some("BTC"))
                .await
                .expect_err("opening order must be refused while TWAP reconcile is incomplete");
            assert_eq!(err.code, "reconciliation_required", "got: {err:?}");

            let reduce_cmd = parse_command("limit sell 0.01 at 51000 reduce").unwrap();
            ctx.execute_manual_command(&reduce_cmd, Some("BTC"))
                .await
                .expect("reduce-only order must remain allowed while TWAP reconcile is incomplete");

            // 3. Venue recovers: background watcher retry automatically completes reconciliation
            //    WITHOUT requiring a daemon restart or another failed order!
            state_clone
                .fail_twap_history_times
                .store(0, Ordering::SeqCst);
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_status().state != velo_command::protocol::RecoveryState::Ready {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("background retry must self-recover RecoveryStatus to Ready once venue heals");

            let healthy = ctx.recovery_status();
            assert_eq!(healthy.state, velo_command::protocol::RecoveryState::Ready);
            assert_eq!(healthy.last_error, None);
            assert!(!ctx.risk_gate().needs_account_twap_reconcile());
            assert!(!ctx.risk_gate().account_reconcile_blocking());

            // 4. Compliant opening order ($2,500 + $5,000 pos = $7,500 <= $30,000) is admitted,
            //    while over-limit opening order ($30,000 + $7,500 > $30,000) stays enforced!
            ctx.execute_manual_command(&open_cmd, Some("BTC"))
                .await
                .expect("compliant opening order must succeed after recovery");
            let over_cmd = parse_command("limit buy 0.6 at 50000").unwrap();
            let over_err = ctx
                .execute_manual_command(&over_cmd, Some("BTC"))
                .await
                .expect_err("exposure limit must remain enforced after recovery");
            assert_eq!(over_err.code, "risk_market_limit", "got: {over_err:?}");

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn late_hip3_position_on_previously_idle_dex_is_observed_in_reconcile_and_nuke_over_35_dexes() {
    for (label, reject_ws, target_dex) in [
        ("ws_all_dexs", false, "hip29"),
        ("http_fallback", true, "hip31"),
    ] {
        run_isolated_local_test(move || async move {
            let dir = TempDir::new().unwrap();
            let db_path = dir.path().join(format!("late_hip3_{label}.sqlite3"));

            let state = MockVenueState::new();
            // 35 HIP-3 DEXes (36 total clearinghouses > 16) with ZERO history entries!
            state.extra_hip3_dex_count.store(35, Ordering::SeqCst);
            state.reject_all_dexs_ws.store(reject_ws, Ordering::SeqCst);
            *state.position_szi.lock().unwrap() = "0.0".to_owned();
            // Position opens on a previously idle HIP-3 DEX AFTER startup discovery begins (during
            // `twapHistory`) and BEFORE position verification runs — absent from local `Cache` AND
            // absent from `historicalOrders`/`userFills`!
            *state.on_twap_history_open_extra_hip3.lock().unwrap() =
                Some((target_dex.to_owned(), "40.0".to_owned()));

            let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
            let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
            let registry = VenueRegistry::with_defaults();

            let cfg = make_live_config(
                http_addr,
                ws_addr,
                db_path,
                None,
                Some(Decimal::from(5_000)),
            );
            let host = LiveNodeHost::build(&registry, cfg).unwrap();
            let state_check = Arc::clone(&state);
            let coin = format!("{target_dex}:ASSET");

            host.run_hosted(move |ctx| async move {
                wait_until_running(&ctx).await;

                // 1. Reconciliation completes Ready and authoritatively observes the newly opened
                //    $4,000 HIP-3 position (installing a lag reservation even though local Cache
                //    is 0 and historicalOrders/userFills are empty!).
                let status = ctx.recovery_status();
                assert_eq!(
                    status.state,
                    velo_command::protocol::RecoveryState::Ready,
                    "[{label}] expected Ready: {status:?}"
                );
                if reject_ws {
                    assert!(
                        state_check.clearinghouse_http_count.load(Ordering::SeqCst) >= 36,
                        "[{label}] HTTP fallback must sweep ALL 36 clearinghouses without history pruning, saw {}",
                        state_check.clearinghouse_http_count.load(Ordering::SeqCst)
                    );
                } else {
                    assert!(
                        state_check.all_dexs_ws_count.load(Ordering::SeqCst) >= 1,
                        "[{label}] expected allDexsClearinghouseState WS snapshot"
                    );
                }

                // 2. Adding $2,000 (`limit buy 20 at 100`) on the newly active HIP-3 market MUST
                //    be rejected ($4,000 venue lag + $2,000 proposed = $6,000 > $5,000 limit)!
                let over_cmd = parse_command("limit buy 20 at 100").unwrap();
                let err = ctx
                    .execute_manual_command(&over_cmd, Some(&coin))
                    .await
                    .expect_err("over-limit opening on late-opened HIP-3 DEX must be rejected");
                assert_eq!(err.code, "risk_market_limit", "[{label}] got: {err:?}");

                // 3. `nuke --all --force-close-all` MUST also observe the live HIP-3 position
                //    authoritatively (because our mock server does not fill the close order, the
                //    position remains open on the venue, so `nuke` MUST halt fail-closed and NEVER
                //    emit `CompletedLatched`!).
                let nuke_cmd = parse_command("nuke --all --force-close-all").unwrap();
                let nuke_res = ctx
                    .execute_manual_command(&nuke_cmd, None)
                    .await
                    .expect("nuke command");
                let Some(velo_command::protocol::ExchangeResult::Nuke(report)) = nuke_res.exchange
                else {
                    panic!("[{label}] expected Nuke report");
                };
                assert_eq!(
                    report.state,
                    velo_command::protocol::NukeTaskState::HaltedForManualReview,
                    "[{label}] live late-opened HIP-3 position must prevent CompletedLatched: {report:?}"
                );
                assert!(
                    report
                        .residual_positions
                        .iter()
                        .any(|p| p.instrument.contains(&coin) && p.quantity == Decimal::from(40)),
                    "[{label}] nuke must report exact 40-unit residual on {coin}: {report:?}"
                );

                Ok(())
            })
            .await
            .unwrap();

            http_task.abort();
            ws_task.abort();
        });
    }
}

#[test]
fn high_fanout_http_fallback_exceeding_20s_completes_to_ready_with_wave_scaled_budget() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("high_fanout_wave_budget.sqlite3");

        let state = MockVenueState::new();
        // 64 HIP-3 DEXes + 1 default = 65 clearinghouses -> 5 HTTP waves at concurrency 16.
        // WS `allDexsClearinghouseState` is rejected so reconciliation falls back to sweeping
        // ALL 65 clearinghouses over HTTP. Each individual REST request takes 4.4s (< 6s per-DEX
        // timeout), so 5 waves take ~22s total — STRICTLY exceeding the old fixed 20s ceiling
        // while staying well inside the wave-scaled budget (`4 + 5*6 + 5 = 39s`)!
        state.extra_hip3_dex_count.store(64, Ordering::SeqCst);
        state.reject_all_dexs_ws.store(true, Ordering::SeqCst);
        state
            .post_twap_clearinghouse_delay_ms
            .store(4_400, Ordering::SeqCst);
        *state.position_szi.lock().unwrap() = "0.0".to_owned();
        *state.on_twap_history_open_extra_hip3.lock().unwrap() =
            Some(("hip63".to_owned(), "40.0".to_owned()));

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();

        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            None,
            Some(Decimal::from(5_000)),
        );
        let mut host = LiveNodeHost::build(&registry, cfg).unwrap();
        host.set_initial_reconcile_grace(Duration::from_millis(250));
        let state_check = Arc::clone(&state);

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // Enters degraded `WaitingForReconciliation` cleanly after 250ms grace.
            timeout(Duration::from_secs(3), async {
                while !ctx.recovery_gate.as_ref().is_some_and(|g| g.state().ready) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("recovery_gate did not open in degraded mode");
            assert_eq!(
                ctx.recovery_status().state,
                velo_command::protocol::RecoveryState::WaitingForReconciliation
            );

            // Wait for the full 5-wave (~22s > 20s) HTTP fallback sweep to finish on the FIRST
            // reconciliation attempt (single `twapHistory` query, zero 20s timeout retries!) and
            // promote status cleanly to `Ready`!
            let started = std::time::Instant::now();
            timeout(Duration::from_secs(38), async {
                while ctx.recovery_status().state != velo_command::protocol::RecoveryState::Ready {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "65-DEX >20s HTTP fallback sweep must complete to Ready under wave-scaled budget; status={:?}",
                    ctx.recovery_status()
                )
            });
            let elapsed = started.elapsed();

            assert!(
                elapsed >= Duration::from_secs(20),
                "regression must genuinely exceed the old 20s ceiling, elapsed={elapsed:?}"
            );
            assert_eq!(
                state_check.twap_history_http_count.load(Ordering::SeqCst),
                1,
                "sweep must complete on the first attempt without timing out and retrying at 20s"
            );
            assert!(
                state_check.clearinghouse_http_count.load(Ordering::SeqCst) >= 65,
                "must sweep all 65 clearinghouses authoritatively, saw {}",
                state_check.clearinghouse_http_count.load(Ordering::SeqCst)
            );
            assert_eq!(ctx.recovery_status().last_error, None);

            // Verify the position discovered on the final wave (`hip63:ASSET`, $4,000) is enforced!
            let over_cmd = parse_command("limit buy 20 at 100").unwrap();
            let err = ctx
                .execute_manual_command(&over_cmd, Some("hip63:ASSET"))
                .await
                .expect_err("over-limit opening on 65th DEX must be rejected");
            assert_eq!(err.code, "risk_market_limit", "got: {err:?}");

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

fn make_sanitized_ioc_history_pair(
    oid: u64,
    cloid: &str,
    limit_px: &str,
    remaining_sz: &str,
    ts_ms: u64,
) -> [Value; 2] {
    [
        json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": limit_px,
                "sz": "1.0",
                "oid": oid,
                "timestamp": ts_ms - 5,
                "triggerCondition": "N/A",
                "isTrigger": false,
                "triggerPx": "0.0",
                "children": [],
                "isPositionTpsl": false,
                "reduceOnly": true,
                "orderType": "Limit",
                "origSz": "1.0",
                "tif": "Ioc",
                "cloid": cloid
            },
            "status": "open",
            "statusTimestamp": ts_ms - 5
        }),
        json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": limit_px,
                "sz": remaining_sz,
                "oid": oid,
                "timestamp": ts_ms - 5,
                "triggerCondition": "N/A",
                "isTrigger": false,
                "triggerPx": "0.0",
                "children": [],
                "isPositionTpsl": false,
                "reduceOnly": true,
                "orderType": "Limit",
                "origSz": "1.0",
                "tif": "Ioc",
                "cloid": cloid
            },
            "status": "filled",
            "statusTimestamp": ts_ms
        }),
    ]
}

fn make_split_btc_fills(
    oid: u64,
    start_tid: u64,
    total_units_5dp: u64,
    chunks: u64,
    px: &str,
    base_ts_ms: u64,
) -> Vec<Value> {
    let base = total_units_5dp / chunks;
    let rem = total_units_5dp % chunks;
    (0..chunks)
        .map(|i| {
            let units = base + u64::from(i < rem);
            let sz = Decimal::new(units as i64, 5).to_string();
            let tid = start_tid + i;
            json!({
                "coin": "BTC",
                "px": px,
                "sz": sz,
                "side": "A",
                "time": base_ts_ms + i,
                "startPosition": "0.2",
                "dir": "Close Long",
                "closedPnl": "0.0",
                "hash": format!("0x{:064x}", tid),
                "oid": oid,
                "crossed": true,
                "fee": "0.001",
                "tid": tid,
                "feeToken": "USDC"
            })
        })
        .collect()
}

fn sanitized_three_reduce_only_iocs() -> (Vec<Value>, Vec<Value>) {
    // Reproduces the exact 3 sanitized 2026-12-05 Hyperliquid testnet reduce-only IOCs:
    // - Order 1: origSz=1.0, sz=0.02939, 11 fills totaling 0.00743 BTC (implied fill 0.97061)
    // - Order 2: origSz=1.0, sz=0.01023, 11 fills totaling 0.05471 BTC (implied fill 0.98977)
    // - Order 3: origSz=1.0, sz=0.06494, 13 fills totaling 0.07413 BTC (implied fill 0.93506)
    let mut history = Vec::new();
    history.extend(make_sanitized_ioc_history_pair(
        665_690_001,
        "0x00000000000000000000000000004e5d",
        "41625.0",
        "0.02939",
        1_796_476_500_671,
    ));
    history.extend(make_sanitized_ioc_history_pair(
        665_690_002,
        "0x00000000000000000000000000009b65",
        "41625.0",
        "0.01023",
        1_796_476_737_915,
    ));
    history.extend(make_sanitized_ioc_history_pair(
        665_690_003,
        "0x0000000000000000000000000000be3e",
        "41625.0",
        "0.06494",
        1_796_476_726_457,
    ));

    let mut fills = Vec::new();
    fills.extend(make_split_btc_fills(
        665_690_001,
        10_001,
        743,
        11,
        "48460.0",
        1_796_476_500_668,
    ));
    fills.extend(make_split_btc_fills(
        665_690_002,
        10_101,
        5_471,
        11,
        "48460.0",
        1_796_476_737_910,
    ));
    fills.extend(make_split_btc_fills(
        665_690_003,
        10_201,
        7_413,
        13,
        "48460.0",
        1_796_476_726_450,
    ));

    (history, fills)
}

#[test]
fn startup_reconcile_closes_terminal_reduce_only_ioc_with_remainder_and_preserves_fills() {
    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("terminal_ioc_case_a.sqlite3");

        let state = MockVenueState::new();
        state.btc_sz_decimals.store(5, Ordering::SeqCst);
        *state.position_szi.lock().unwrap() = "0.0".to_owned();
        *state.raw_frontend_open_orders.lock().unwrap() = Some(Vec::new());

        let (mut history, mut fills) = sanitized_three_reduce_only_iocs();
        // Also include a single-row (`filled` only, `price = None`) reduce-only IOC Stop Market
        // with non-zero remainder `sz = 0.05000` and actual fill `0.01234` BTC to prove `price = None`
        // terminal closure in real Nautilus `ExecutionEngine` / `Cache`.
        history.push(json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": "41625.0",
                "sz": "0.05000",
                "oid": 665_690_004_u64,
                "timestamp": 1_796_476_740_000_u64,
                "triggerCondition": "Triggered",
                "isTrigger": false,
                "triggerPx": "0.0",
                "children": [],
                "isPositionTpsl": true,
                "reduceOnly": true,
                "orderType": "Stop Market",
                "origSz": "1.0",
                "tif": "Ioc",
                "cloid": "0x0000000000000000000000000000cc04"
            },
            "status": "filled",
            "statusTimestamp": 1_796_476_740_010_u64
        }));
        fills.extend(make_split_btc_fills(
            665_690_004,
            10_301,
            1_234,
            1,
            "48460.0",
            1_796_476_740_005,
        ));
        // Case D: zero-fill rejected and canceled IOCs in historicalOrders must also leave 0 open orders.
        history.push(json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": "41625.0",
                "sz": "0.25000",
                "oid": 665_690_005_u64,
                "timestamp": 1_796_476_741_000_u64,
                "triggerCondition": "N/A",
                "isTrigger": false,
                "triggerPx": "0.0",
                "children": [],
                "isPositionTpsl": false,
                "reduceOnly": true,
                "orderType": "Limit",
                "origSz": "0.25000",
                "tif": "Ioc",
                "cloid": "0x0000000000000000000000000000dd05"
            },
            "status": "iocCancelRejected",
            "statusTimestamp": 1_796_476_741_010_u64
        }));
        history.push(json!({
            "order": {
                "coin": "BTC",
                "side": "A",
                "limitPx": "41625.0",
                "sz": "0.25000",
                "oid": 665_690_006_u64,
                "timestamp": 1_796_476_742_000_u64,
                "triggerCondition": "N/A",
                "isTrigger": false,
                "triggerPx": "0.0",
                "children": [],
                "isPositionTpsl": false,
                "reduceOnly": true,
                "orderType": "Limit",
                "origSz": "0.25000",
                "tif": "Ioc",
                "cloid": "0x0000000000000000000000000000dd06"
            },
            "status": "canceled",
            "statusTimestamp": 1_796_476_742_010_u64
        }));

        *state.historical_orders.lock().unwrap() = history;
        *state.user_fills.lock().unwrap() = fills;

        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        // Set tight 20/60 USDC limits (matching Tester's testnet limits) to prove zero phantom
        // exposure leakage from the closed 1.0 BTC reduce-only IOCs!
        let cfg = make_live_config(
            http_addr,
            ws_addr,
            db_path,
            Some(Decimal::from(20)),
            Some(Decimal::from(60)),
        );
        let host = LiveNodeHost::build(&registry, cfg).unwrap();

        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;

            // Recovery Ready with 0 unconfirmed orders.
            timeout(Duration::from_secs(5), async {
                while ctx.recovery_status().state != velo_command::protocol::RecoveryState::Ready {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("node must reach RecoveryState::Ready");
            let status = ctx.recovery_status();
            assert_eq!(status.pending_count, 0);
            assert_eq!(status.native_unconfirmed_count, 0);
            assert_eq!(status.last_error, None);

            // `query orders for BTC` MUST return 0 open orders (`Cache::orders_open()` empty).
            let orders_cmd = parse_command("query orders for BTC").unwrap();
            let orders_res = ctx
                .execute_manual_command(&orders_cmd, None)
                .await
                .unwrap();
            let Some(ExchangeResult::Orders(open_orders)) = orders_res.exchange else {
                panic!("expected ExchangeResult::Orders, got {:?}", orders_res.exchange);
            };
            assert!(
                open_orders.is_empty(),
                "terminal reduce-only IOCs must NOT appear in query orders / Cache::orders_open(): {open_orders:?}"
            );

            // `query pending` MUST return 0.
            let pending_cmd = parse_command("query pending").unwrap();
            let pending_res = ctx
                .execute_manual_command(&pending_cmd, None)
                .await
                .unwrap();
            let Some(ExchangeResult::PendingOrders(pending)) = pending_res.exchange else {
                panic!("expected PendingOrders, got {:?}", pending_res.exchange);
            };
            assert_eq!(pending.total, 0);

            // Verify all 4 filled reduce-only IOCs are closed as terminal `Canceled` in Cache
            // with exact `userFills` filled quantities preserved!
            let hist_cmd = parse_command("query history for BTC").unwrap();
            let hist_res = ctx.execute_manual_command(&hist_cmd, None).await.unwrap();
            let Some(ExchangeResult::OrderHistory(history_reports)) = hist_res.exchange else {
                panic!("expected OrderHistory, got {:?}", hist_res.exchange);
            };
            let expected_fills = [
                ("665690001", "0.00743"),
                ("665690002", "0.05471"),
                ("665690003", "0.07413"),
                ("665690004", "0.01234"),
            ];
            for (oid, expected_qty) in expected_fills {
                let rep = history_reports
                    .iter()
                    .find(|r| r.venue_order_id.as_str() == oid)
                    .unwrap_or_else(|| {
                        panic!("expected closed order {oid} in cache history: {history_reports:?}")
                    });
                assert_eq!(
                    rep.order_status,
                    OrderStatus::Canceled,
                    "order {oid} must be terminal Canceled, got {:?}",
                    rep.order_status
                );
                assert_eq!(rep.quantity, Quantity::from("1.00000"));
                assert_eq!(rep.filled_qty, Quantity::from(expected_qty));
            }

            // `query fills for BTC` preserves all 36 fills and exact total.
            let fills_cmd = parse_command("query fills for BTC").unwrap();
            let fills_res = ctx.execute_manual_command(&fills_cmd, None).await.unwrap();
            let Some(ExchangeResult::Fills(cached_fills)) = fills_res.exchange else {
                panic!("expected Fills, got {:?}", fills_res.exchange);
            };
            assert_eq!(cached_fills.len(), 36);
            let total_filled: Decimal = cached_fills
                .iter()
                .map(|f| f.last_qty.as_decimal())
                .sum();
            assert_eq!(
                total_filled,
                Decimal::from_str_exact("0.14861").unwrap(),
                "exact fill sum 0.00743 + 0.05471 + 0.07413 + 0.01234 must be preserved"
            );

            // Risk-gate exposure check: closed 1.0 BTC reduce-only IOCs must NOT leak exposure into
            // the 60 USDC market cap, so a small $14.70 opening limit order MUST be admitted!
            let small_buy = parse_command("limit buy 0.00030 at 49000").unwrap();
            let buy_res = ctx
                .execute_manual_command(&small_buy, Some("BTC"))
                .await
                .expect("small $14.70 opening order must succeed with zero phantom IOC exposure");
            assert!(matches!(buy_res.exchange, Some(ExchangeResult::Order(_))));

            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}

#[test]
fn startup_reconcile_keeps_truly_open_partially_filled_order_open_and_mixed_ioc_closed() {
    run_isolated_local_test(|| async {
        // Case B (truly open partially-filled GTC alone) AND Case C (mixed with the 3 terminal
        // reduce-only IOCs): in both runs, ONLY the truly open GTC order appears in `query orders`.
        for include_terminal_iocs in [false, true] {
            let dir = TempDir::new().unwrap();
            let db_path = dir.path().join(format!(
                "open_partial_mixed_{}.sqlite3",
                usize::from(include_terminal_iocs)
            ));

            let state = MockVenueState::new();
            state.btc_sz_decimals.store(5, Ordering::SeqCst);
            *state.position_szi.lock().unwrap() = "0.04000".to_owned();

            let open_gtc_oid = 777_000_001_u64;
            let open_gtc_cid = ClientOrderId::from("PHASE2-OPEN-GTC-CHILD");
            let open_gtc_cloid = velo_storage::deterministic_cloid_hex(open_gtc_cid);
            // Seed same-type regular-order ownership in SQLite (`smart_order_parents` active child
            // cloid) so startup orphan reconciliation attributes this pre-existing partially-filled
            // GTC order to Velo without injecting a synthetic OrderAny into Cache.
            {
                let seed_db = velod::intent_db::VeloIntentDatabase::open(
                    &db_path,
                    velo_command::protocol::Environment::Testnet,
                    AccountId::from("HYPERLIQUID-001"),
                )
                .unwrap();
                let mut parent = smart_orders::SmartOrderParent::new_chase(
                    smart_orders::SmartOrderParams {
                        parent_id: "ALGO-PHASE2-GTC-SEED".to_owned(),
                        account_id: "HYPERLIQUID-001".to_owned(),
                        instrument_id: "BTC-USD-PERP.HYPERLIQUID".to_owned(),
                        side: OrderSide::Buy,
                        reduce_only: false,
                        total_qty: Decimal::from_str_exact("0.10000").unwrap(),
                        size_increment: Decimal::from_str_exact("0.00001").unwrap(),
                        price_increment: Decimal::from_str_exact("0.1").unwrap(),
                        deadline_ms: None,
                        price_bound: Some(Decimal::from_str_exact("50000.0").unwrap()),
                        owner_epoch: 1,
                        run_epoch: 0,
                        seed: 1,
                        now_ms: 1_796_476_800_000,
                    },
                    1,
                )
                .unwrap();
                parent.active_child_id = Some(open_gtc_cid.to_string());
                let persisted = velo_storage::parent_to_persisted(&parent).unwrap();
                seed_db.upsert_smart_order_parent(&persisted).unwrap();
                seed_db.flush_writes().unwrap();
            }
            *state.raw_frontend_open_orders.lock().unwrap() = Some(vec![json!({
                "coin": "BTC",
                "side": "B",
                "limitPx": "50000.0",
                "sz": "0.06000",
                "oid": open_gtc_oid,
                "timestamp": 1_796_476_800_000_u64,
                "origSz": "0.10000",
                "cloid": open_gtc_cloid,
                "orderType": "Limit",
                "tif": "Gtc",
                "isTrigger": false,
                "isPositionTpsl": false,
                "reduceOnly": false,
                "triggerPx": "0.0",
                "triggerCondition": "N/A",
                "children": []
            })]);

            let mut history = vec![json!({
                "order": {
                    "coin": "BTC",
                    "side": "B",
                    "limitPx": "50000.0",
                    "sz": "0.06000",
                    "oid": open_gtc_oid,
                    "timestamp": 1_796_476_800_000_u64,
                    "triggerCondition": "N/A",
                    "isTrigger": false,
                    "triggerPx": "0.0",
                    "children": [],
                    "isPositionTpsl": false,
                    "reduceOnly": false,
                    "orderType": "Limit",
                    "origSz": "0.10000",
                    "tif": "Gtc",
                    "cloid": open_gtc_cloid
                },
                "status": "open",
                "statusTimestamp": 1_796_476_800_100_u64
            })];
            let mut fills = vec![json!({
                "coin": "BTC",
                "px": "50000.0",
                "sz": "0.04000",
                "side": "B",
                "time": 1_796_476_800_050_u64,
                "startPosition": "0.0",
                "dir": "Open Long",
                "closedPnl": "0.0",
                "hash": format!("0x{:064x}", 99_001_u64),
                "oid": open_gtc_oid,
                "crossed": false,
                "fee": "0.01",
                "tid": 99_001_u64,
                "feeToken": "USDC"
            })];

            if include_terminal_iocs {
                let (ioc_history, ioc_fills) = sanitized_three_reduce_only_iocs();
                history.extend(ioc_history);
                fills.extend(ioc_fills);
            }

            *state.historical_orders.lock().unwrap() = history;
            *state.user_fills.lock().unwrap() = fills;

            let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
            let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
            let registry = VenueRegistry::with_defaults();
            let cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
            let host = LiveNodeHost::build(&registry, cfg).unwrap();

            host.run_hosted(move |ctx| async move {
                wait_until_running(&ctx).await;
                timeout(Duration::from_secs(5), async {
                    while ctx.recovery_status().state
                        != velo_command::protocol::RecoveryState::Ready
                    {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("node must reach RecoveryState::Ready");

                let orders_cmd = parse_command("query orders for BTC").unwrap();
                let orders_res = ctx
                    .execute_manual_command(&orders_cmd, None)
                    .await
                    .unwrap();
                let Some(ExchangeResult::Orders(open_orders)) = orders_res.exchange else {
                    panic!("expected Orders, got {:?}", orders_res.exchange);
                };
                assert_eq!(
                    open_orders.len(),
                    1,
                    "include_terminal_iocs={include_terminal_iocs}: expected exactly 1 truly open GTC order, got {open_orders:?}"
                );
                let open = &open_orders[0];
                assert_eq!(open.venue_order_id.as_str(), open_gtc_oid.to_string());
                assert_eq!(open.order_status, OrderStatus::PartiallyFilled);
                assert_eq!(open.quantity, Quantity::from("0.10000"));
                assert_eq!(open.filled_qty, Quantity::from("0.04000"));
                assert_eq!(
                    open.quantity - open.filled_qty,
                    Quantity::from("0.06000"),
                    "remaining leaves_qty must be 0.06000"
                );

                if include_terminal_iocs {
                    let hist_cmd = parse_command("query history for BTC").unwrap();
                    let hist_res = ctx.execute_manual_command(&hist_cmd, None).await.unwrap();
                    let Some(ExchangeResult::OrderHistory(history_reports)) = hist_res.exchange
                    else {
                        panic!("expected OrderHistory, got {:?}", hist_res.exchange);
                    };
                    for (oid, expected_qty) in [
                        ("665690001", "0.00743"),
                        ("665690002", "0.05471"),
                        ("665690003", "0.07413"),
                    ] {
                        let rep = history_reports
                            .iter()
                            .find(|r| r.venue_order_id.as_str() == oid)
                            .expect("IOC order must exist in history");
                        assert_eq!(rep.order_status, OrderStatus::Canceled);
                        assert_eq!(rep.filled_qty, Quantity::from(expected_qty));
                    }
                }

                Ok(())
            })
            .await
            .unwrap();

            http_task.abort();
            ws_task.abort();
        }
    });
}

#[test]
fn live_single_close_preserves_ids_and_filled_qty_for_missing_terminal_and_partial_cancel() {
    use velo_command::protocol::is_incomplete_close_order;

    run_isolated_local_test(|| async {
        let dir = TempDir::new().unwrap();
        let state = MockVenueState::new();
        state.btc_sz_decimals.store(5, Ordering::SeqCst);
        *state.position_szi.lock().unwrap() = "0.01330".to_owned();
        let (http_addr, http_task) = spawn_mock_http_server(Arc::clone(&state)).await;
        let (ws_addr, ws_task) = spawn_mock_ws_server(Arc::clone(&state)).await;
        let registry = VenueRegistry::with_defaults();
        let db_path = dir.path().join("single_live_close_incomplete.sqlite3");
        let cfg = make_live_config(http_addr, ws_addr, db_path, None, None);
        let mut host = LiveNodeHost::build(&registry, cfg).unwrap();
        host.set_close_receipt_wait(Duration::from_millis(120));

        let state_check = Arc::clone(&state);
        host.run_hosted(move |ctx| async move {
            wait_until_running(&ctx).await;
            let close_cmd = parse_command("close").unwrap();

            // 1. Missing terminal event (`Accepted` only) -> incomplete receipt preserving IDs and 0 filled qty.
            state_check
                .accept_ioc_without_terminal
                .store(true, Ordering::SeqCst);
            let res_accepted = ctx
                .execute_manual_command(&close_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::Order(accepted_report)) = res_accepted.exchange else {
                panic!("expected Order receipt, got: {res_accepted:?}");
            };
            assert!(is_incomplete_close_order(&accepted_report));
            assert_eq!(accepted_report.order_status, OrderStatus::Accepted);
            assert_eq!(accepted_report.quantity, Quantity::from("0.01330"));
            assert_eq!(accepted_report.filled_qty, Quantity::from("0.00000"));
            assert!(accepted_report.client_order_id.is_some());
            assert_eq!(accepted_report.venue_order_id.as_str(), "90000");

            // 2. Partial fill followed by `Canceled` -> incomplete receipt preserving IDs & actual filled qty.
            *state_check.partial_fill_ioc_qty.lock().unwrap() = Some("0.00048".to_owned());
            let res_partial = ctx
                .execute_manual_command(&close_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::Order(partial_report)) = res_partial.exchange else {
                panic!("expected Order receipt, got: {res_partial:?}");
            };
            assert!(is_incomplete_close_order(&partial_report));
            assert_eq!(partial_report.order_status, OrderStatus::Canceled);
            assert_eq!(partial_report.quantity, Quantity::from("0.01330"));
            assert_eq!(partial_report.filled_qty, Quantity::from("0.00048"));
            assert!(partial_report.client_order_id.is_some());
            assert_eq!(partial_report.venue_order_id.as_str(), "90001");

            // 3. Fully filled single live close -> complete (`!is_incomplete_close_order`).
            let res_filled = ctx
                .execute_manual_command(&close_cmd, Some("BTC"))
                .await
                .unwrap();
            let Some(ExchangeResult::Order(filled_report)) = res_filled.exchange else {
                panic!("expected Order receipt, got: {res_filled:?}");
            };
            assert!(!is_incomplete_close_order(&filled_report));
            assert_eq!(filled_report.order_status, OrderStatus::Filled);
            assert_eq!(filled_report.quantity, Quantity::from("0.01330"));
            assert_eq!(filled_report.filled_qty, Quantity::from("0.01330"));
            assert!(filled_report.client_order_id.is_some());
            assert_eq!(filled_report.venue_order_id.as_str(), "90002");

            // Verify zero automatic retries: exactly 3 order actions total (1 per command), all reduce-only IOC.
            let order_actions: Vec<_> = state_check
                .actions()
                .into_iter()
                .filter(|action| action["type"] == "order")
                .collect();
            assert_eq!(
                order_actions.len(),
                3,
                "must never auto-retry incomplete live closes: {order_actions:?}"
            );
            for action in &order_actions {
                let order = &action["orders"][0];
                assert_eq!(order["r"], true, "close must remain reduce-only");
                assert_eq!(order["t"]["limit"]["tif"], "Ioc");
                assert_eq!(order["s"], "0.0133");
            }
            Ok(())
        })
        .await
        .unwrap();

        http_task.abort();
        ws_task.abort();
    });
}
