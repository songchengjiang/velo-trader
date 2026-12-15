//! Phase 1 acceptance tests for `vendor/nautilus-hyperliquid` and `crates/velo-venues`.
//!
//! Covers:
//! - 24-slot (configurable) shared `ActionWriter` concurrency window across standard orders
//!   and `VenueExtension` actions (timeout does not release slot prematurely).
//! - `OrderGate` (`connection` / `recovery` / `opening`) and `SubmitOrderList` pre-conversion gate.
//! - Whole-position dynamic `PositionTpsl` (`PARAMS_CLOSE_POSITION` / `sz="0"`) and
//!   `frontendOpenOrders(isPositionTpsl)` recognition.
//! - Standard `OrderType::TrailingStopMarket` → `HyperliquidExchangeAction::TrailingStop`.
//! - `HyperliquidExtension` actions (`UpdateLeverage`, `UpdateIsolatedMargin`, `TwapPlace`, `TwapCancel`).
//! - `CryptoPerpetual.info["maxLeverage"]` population and enforcement.
//! - `VenueRegistry`, `CredentialsStore`, and `HyperliquidDataGates`.

use std::{
    cell::RefCell, collections::HashSet, env, num::NonZeroU32, process::Command, rc::Rc,
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    live::runner::set_exec_event_sender,
    messages::{
        ExecutionEvent,
        execution::{CancelOrder, SubmitOrder, SubmitOrderList},
    },
};
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_hyperliquid::{
    common::{consts::HYPERLIQUID_VENUE, enums::HyperliquidEnvironment},
    config::HyperliquidExecutionClientConfig,
    execution::HyperliquidExecutionClient,
    http::{
        client::{HyperliquidHttpClient, HyperliquidRawHttpClient},
        error::Error as HyperliquidHttpError,
        models::{HyperliquidExchangeAction, PerpAsset, PerpMeta},
        parse::{create_instrument_from_def, parse_perp_instruments},
        query::{ExchangeAction, InfoRequest},
    },
    velo::{
        HyperliquidDataGates, HyperliquidDataHandleSlot, HyperliquidExecutionGates,
        HyperliquidExecutionHandleSlot, HyperliquidExecutionVeloConfig,
        parse_frontend_position_tpsl_orders,
    },
    websocket::client::HyperliquidWebSocketClient,
};
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    accounts::{AccountAny, MarginAccount},
    enums::{
        AccountType, ContingencyType, OmsType, OrderSide, TimeInForce, TrailingOffsetType,
        TriggerType,
    },
    events::{AccountState, OrderEventAny},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, StrategyId, TraderId, Venue,
        VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    orders::{
        LimitOrder, MarketIfTouchedOrder, Order, OrderAny, OrderList, StopMarketOrder,
        TrailingStopMarketOrder,
    },
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};
use velo_venues::{
    AccountProfile, CredentialsStore, HyperliquidExtension, MAX_LEVERAGE_INFO_KEY,
    PARAMS_CLOSE_POSITION, PARAMS_TRAILING_RETRACEMENT_PCT, SimulatedVenueOptions,
    VenueCredentials, VenueEnvironment, VenueError, VenueExtension, VenuePositionProtectionKind,
    VenueRegistry, VenueTwapParams,
};

const TEST_PRIVATE_KEY: &str = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TEST_ACCOUNT_ADDR: &str = "0x1111111111111111111111111111111111111111";

#[tokio::test]
async fn ci_exchange_transports_reject_dns_hosts_before_connecting() {
    if option_env!("VELO_CI_LOOPBACK_ONLY").is_none() {
        return;
    }

    // The rejected host resolves locally even if the guard regresses.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let expected = "CI exchange transport requires a loopback IP endpoint";
    for environment in [
        HyperliquidEnvironment::Mainnet,
        HyperliquidEnvironment::Testnet,
    ] {
        let mut http = HyperliquidRawHttpClient::new(environment, 1, None).unwrap();
        http.set_base_info_url(format!("http://localhost:{port}/info"));
        http.set_base_exchange_url(format!("http://localhost:{port}/exchange"));
        let info_error = http
            .send_info_request_raw(&InfoRequest::meta())
            .await
            .unwrap_err();
        assert!(info_error.to_string().contains(expected), "{info_error}");
        let legacy_error = http
            .post_action(&ExchangeAction::order(Vec::new(), None))
            .await
            .unwrap_err();
        assert!(
            legacy_error.to_string().contains(expected),
            "{legacy_error}"
        );
        let action = HyperliquidExchangeAction::ScheduleCancel { time: None };
        let typed_error = http.post_action_exec(&action).await.unwrap_err();
        assert!(typed_error.to_string().contains(expected), "{typed_error}");

        let mut ws = HyperliquidWebSocketClient::new(
            Some(format!("ws://localhost:{port}/ws")),
            environment,
            None,
            Default::default(),
            None,
        );
        let error = timeout(Duration::from_secs(2), ws.connect())
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
    assert!(
        timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn exchange_http_redirect_and_proxy_policy() {
    const ORIGIN: &str = "VELO_TEST_EXCHANGE_HTTP_ORIGIN";
    if let Ok(origin) = env::var(ORIGIN) {
        let fixture = if option_env!("VELO_CI_LOOPBACK_ONLY").is_some() {
            "origin"
        } else {
            "proxy"
        };
        let proxy_url = env::var("HTTP_PROXY").unwrap();
        for proxy in [None, Some(proxy_url)] {
            let mut client =
                HyperliquidRawHttpClient::new(HyperliquidEnvironment::Testnet, 2, proxy).unwrap();
            client.set_base_info_url(format!("{origin}/info"));
            let info = client
                .send_info_request_raw(&InfoRequest::meta())
                .await
                .unwrap();
            assert_eq!(info, json!({"fixture": fixture}));

            client.set_base_info_url(format!("{origin}/redirect"));
            let redirect = client
                .send_info_request_raw(&InfoRequest::meta())
                .await
                .unwrap_err();
            assert!(
                matches!(&redirect, HyperliquidHttpError::Http { status: 307, message }
                    if message == "first redirect"),
                "{redirect}"
            );
        }
        return;
    }

    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin_url = format!("http://{}", origin.local_addr().unwrap());
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let origin = tokio::spawn(serve_http_policy_fixture(origin, r#"{"fixture":"origin"}"#));
    let proxy = tokio::spawn(serve_http_policy_fixture(proxy, r#"{"fixture":"proxy"}"#));

    // Scope the proxy configuration to a fresh test process.
    let mut child = Command::new(env::current_exe().unwrap());
    child
        .args(["--exact", "exchange_http_redirect_and_proxy_policy"])
        .env(ORIGIN, origin_url)
        .env("HTTP_PROXY", &proxy_url)
        .env("HTTPS_PROXY", &proxy_url)
        .env("ALL_PROXY", &proxy_url)
        .env_remove("REQUEST_METHOD")
        .env("NO_PROXY", "");
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        child.creation_flags(CREATE_NO_WINDOW);
    }
    let output = tokio::task::spawn_blocking(move || child.output().unwrap())
        .await
        .unwrap();
    origin.abort();
    proxy.abort();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed; 0 failed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn serve_http_policy_fixture(listener: TcpListener, fixture_body: &str) {
    while let Ok((stream, _)) = listener.accept().await {
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let target = line.split_whitespace().nth(1).unwrap();
        let (status, location, body) = if target.ends_with("/redirect") {
            (
                "307 Temporary Redirect",
                "Location: /followed\r\n",
                "first redirect",
            )
        } else {
            ("200 OK", "", fixture_body)
        };

        let mut content_length = 0;
        loop {
            line.clear();
            if stream.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_length = value.trim().parse().unwrap();
            }
        }
        stream
            .read_exact(&mut vec![0; content_length])
            .await
            .unwrap();
        let response = format!(
            "HTTP/1.1 {status}\r\n{location}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
    }
}

fn btc_perp_meta() -> PerpMeta {
    PerpMeta {
        universe: vec![PerpAsset {
            name: "BTC".to_string(),
            sz_decimals: 3,
            max_leverage: Some(50),
            only_isolated: None,
            is_delisted: None,
            growth_mode: None,
            margin_mode: None,
        }],
        margin_tables: vec![],
        collateral_token: Some(0),
    }
}

fn btc_perp_instrument() -> InstrumentAny {
    let defs = parse_perp_instruments(&btc_perp_meta(), 0).unwrap();
    create_instrument_from_def(&defs[0], UnixNanos::from(1)).unwrap()
}

/// Minimal mock HTTP server responding to Hyperliquid info POSTs (`meta`, `clearinghouseState`,
/// `spotClearinghouseState`, `userAbstraction`, `frontendOpenOrders`, `activeAssetData`, etc.).
async fn spawn_mock_info_server(frontend_orders_payload: Option<Value>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let frontend_orders = frontend_orders_payload.unwrap_or_else(|| json!([]));
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let frontend_orders = frontend_orders.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65536];
                let n = match socket.read(&mut buf).await {
                    Ok(n) if n > 0 => n,
                    _ => return,
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let body = req.split("\r\n\r\n").nth(1).unwrap_or("");
                let parsed: Value = serde_json::from_str(body).unwrap_or_default();
                let resp_json = match parsed["type"].as_str().unwrap_or("") {
                    "meta" => json!({
                        "universe": [{
                            "name": "BTC",
                            "szDecimals": 3,
                            "maxLeverage": 50
                        }],
                        "collateralToken": 0
                    }),
                    "allPerpMetas" => json!([{
                        "universe": [{
                            "name": "BTC",
                            "szDecimals": 3,
                            "maxLeverage": 50
                        }],
                        "collateralToken": 0
                    }]),
                    "spotMeta" => json!({"tokens": [], "universe": []}),
                    "outcomeMeta" => json!({"outcomes": [], "questions": []}),
                    "perpDexs" => json!([null]),
                    "userAbstraction" => json!("default"),
                    "clearinghouseState" => json!({
                        "assetPositions": [],
                        "crossMaintenanceMarginUsed": "0",
                        "crossMarginSummary": {
                            "accountValue": "10000",
                            "totalMarginUsed": "0",
                            "totalNtlPos": "0",
                            "totalRawUsd": "10000"
                        },
                        "marginSummary": {
                            "accountValue": "10000",
                            "totalMarginUsed": "0",
                            "totalNtlPos": "0",
                            "totalRawUsd": "10000"
                        },
                        "time": 1700000000000_u64,
                        "withdrawable": "10000"
                    }),
                    "spotClearinghouseState" => json!({"balances": []}),
                    "frontendOpenOrders" => frontend_orders,
                    "activeAssetData" => json!({
                        "user": TEST_ACCOUNT_ADDR,
                        "coin": "BTC",
                        "leverage": {"type": "cross", "value": 10},
                        "markPx": "50000"
                    }),
                    "l2Book" => json!({
                        "coin": "BTC",
                        "time": 1700000000000_u64,
                        "levels": [
                            [{"px": "49999", "sz": "1.5", "n": 2}],
                            [{"px": "50001", "sz": "2.0", "n": 3}]
                        ]
                    }),
                    _ => json!([]),
                };
                let body_str = resp_json.to_string();
                let http_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body_str.len(),
                    body_str
                );
                let _ = socket.write_all(http_resp.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}/info")
}

async fn next_ws_post(socket: &mut WebSocketStream<TcpStream>) -> Value {
    loop {
        let msg = timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("timed out waiting for WS message")
            .expect("WS closed unexpectedly")
            .expect("WS read error");
        let Message::Text(text) = msg else {
            continue;
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        if value["method"] == "subscribe" {
            let ack = json!({
                "channel": "subscriptionResponse",
                "data": value
            });
            socket
                .send(Message::Text(ack.to_string().into()))
                .await
                .unwrap();
            continue;
        }
        if value["method"] == "ping" {
            socket
                .send(Message::Text(json!({"channel": "pong"}).to_string().into()))
                .await
                .unwrap();
            continue;
        }
        if value["method"] == "post" {
            return value;
        }
    }
}

async fn send_post_ok(socket: &mut WebSocketStream<TcpStream>, post_id: &Value, response: Value) {
    let reply = json!({
        "channel": "post",
        "data": {
            "id": post_id,
            "response": {
                "type": "action",
                "payload": {
                    "status": "ok",
                    "response": response
                }
            }
        }
    });
    socket
        .send(Message::Text(reply.to_string().into()))
        .await
        .unwrap();
}

struct TestHarness {
    client: HyperliquidExecutionClient,
    extension: HyperliquidExtension,
    gates: HyperliquidExecutionGates,
    cache: Rc<RefCell<Cache>>,
    exec_rx: mpsc::UnboundedReceiver<ExecutionEvent>,
}

async fn build_connected_harness(
    ws_url: String,
    http_url: String,
    action_limit: usize,
    ws_post_timeout_secs: u64,
    auto_open_recovery: bool,
) -> TestHarness {
    let (exec_tx, exec_rx) = mpsc::unbounded_channel();
    set_exec_event_sender(exec_tx);

    let cache = Rc::new(RefCell::new(Cache::default()));
    let btc = btc_perp_instrument();
    cache.borrow_mut().add_instrument(btc).unwrap();

    let account_id = AccountId::from("HYPERLIQUID-001");
    let account_state = AccountState::new(
        account_id,
        AccountType::Margin,
        vec![AccountBalance::new(
            Money::new(10_000.0, Currency::USDC()),
            Money::new(0.0, Currency::USDC()),
            Money::new(10_000.0, Currency::USDC()),
        )],
        vec![],
        true,
        UUID4::new(),
        UnixNanos::from(1),
        UnixNanos::from(1),
        Some(Currency::USDC()),
    );
    cache
        .borrow_mut()
        .add_account(AccountAny::Margin(MarginAccount::new(account_state, false)))
        .unwrap();
    let core = ExecutionClientCore::new(
        TraderId::from("TRADER-001"),
        ClientId::from("HYPERLIQUID"),
        *HYPERLIQUID_VENUE,
        OmsType::Netting,
        account_id,
        AccountType::Margin,
        None,
        cache.clone(),
    );

    let config = HyperliquidExecutionClientConfig::builder()
        .account_id(account_id)
        .environment(HyperliquidEnvironment::Testnet)
        .private_key(TEST_PRIVATE_KEY.into())
        .account_address(TEST_ACCOUNT_ADDR.to_string())
        .base_url_http(http_url.clone())
        .base_url_ws(ws_url)
        .normalize_prices(false)
        .include_builder_attribution(false)
        .ws_post_timeout_secs(ws_post_timeout_secs)
        .build();

    let gates = HyperliquidExecutionGates::new();
    let handle_slot = HyperliquidExecutionHandleSlot::new();
    let velo = HyperliquidExecutionVeloConfig {
        action_limit,
        gates: gates.clone(),
        handle_slot: handle_slot.clone(),
        auto_open_recovery_on_connect: auto_open_recovery,
        intent_persistence_fence: None,
    };

    let mut client = HyperliquidExecutionClient::new_with_velo(core, config, velo).unwrap();
    client.start().unwrap();
    client.connect().await.unwrap();

    let mut fallback_http =
        HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, 10, None).unwrap();
    fallback_http.set_base_info_url(http_url);

    let extension = HyperliquidExtension::from_slots(
        HyperliquidEnvironment::Testnet,
        handle_slot,
        HyperliquidDataHandleSlot::new(),
        Some(gates.clone()),
        HyperliquidDataGates::new(),
        fallback_http,
    );

    TestHarness {
        client,
        extension,
        gates,
        cache,
        exec_rx,
    }
}

fn make_limit_order(
    client_order_id: &str,
    side: OrderSide,
    qty: &str,
    price: &str,
    reduce_only: bool,
) -> OrderAny {
    make_limit_order_with_tif(
        client_order_id,
        side,
        qty,
        price,
        reduce_only,
        TimeInForce::Gtc,
    )
}

fn make_limit_order_with_tif(
    client_order_id: &str,
    side: OrderSide,
    qty: &str,
    price: &str,
    reduce_only: bool,
    tif: TimeInForce,
) -> OrderAny {
    OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("VELO-MANUAL-001"),
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        ClientOrderId::from(client_order_id),
        side,
        Quantity::from(qty),
        Price::from(price),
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
        UnixNanos::from(1),
    ))
}

async fn next_order_event(rx: &mut mpsc::UnboundedReceiver<ExecutionEvent>) -> OrderEventAny {
    timeout(Duration::from_secs(5), async {
        while let Some(ev) = rx.recv().await {
            if let ExecutionEvent::Order(order_ev) = ev {
                return order_ev;
            }
        }
        panic!("exec event channel closed");
    })
    .await
    .expect("timed out waiting for OrderEventAny")
}

#[test]
fn perp_instrument_carries_max_leverage_in_info() {
    let btc = btc_perp_instrument();
    let max_lev = btc
        .info()
        .and_then(|info| info.get_u64(MAX_LEVERAGE_INFO_KEY));
    assert_eq!(max_lev, Some(50));
}

#[test]
fn frontend_open_orders_recognizes_position_tpsl_and_filters_others() {
    let btc = btc_perp_instrument();
    let payload = json!([
        {
            "coin": "BTC",
            "side": "A",
            "limitPx": "44500",
            "sz": "0",
            "oid": 1001,
            "timestamp": 1700000000000_u64,
            "origSz": "0",
            "cloid": "0x00000000000000000000000000000001",
            "isTrigger": true,
            "triggerPx": "45000",
            "orderType": "Stop Market",
            "reduceOnly": true,
            "isPositionTpsl": true,
            "triggerActivated": false
        },
        {
            "coin": "BTC",
            "side": "A",
            "limitPx": "55000",
            "sz": "0.100",
            "oid": 1002,
            "timestamp": 1700000000000_u64,
            "origSz": "0.100",
            "isTrigger": true,
            "triggerPx": "55000",
            "orderType": "Take Profit Market",
            "reduceOnly": true,
            "isPositionTpsl": false,
            "triggerActivated": false
        }
    ]);
    let parsed = parse_frontend_position_tpsl_orders(
        payload,
        &btc,
        AccountId::from("HYPERLIQUID-001"),
        OrderSide::Sell,
        &HashSet::new(),
        UnixNanos::from(1),
    )
    .unwrap();
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].oid, 1001);
    assert_eq!(
        parsed[0].kind,
        nautilus_hyperliquid::velo::HyperliquidPositionProtectionKind::StopLoss
    );
    assert!(parsed[0].is_position_tpsl);
    assert!(parsed[0].quantity.is_zero());
}

#[test]
fn registry_and_credentials_store_isolate_venues_and_environments() {
    let registry = VenueRegistry::with_defaults();
    let hl = registry.resolve_name("hyperliquid").unwrap();
    assert_eq!(hl.venue(), *HYPERLIQUID_VENUE);
    assert_eq!(hl.default_oms_type(), OmsType::Netting);
    assert_eq!(hl.default_account_type(), AccountType::Margin);

    let sim = hl
        .build_simulated_venue(&SimulatedVenueOptions::default())
        .unwrap();
    assert_eq!(sim.venue, *HYPERLIQUID_VENUE);
    assert_eq!(sim.oms_type, OmsType::Netting);

    let unknown = registry.get(&Venue::from("BINANCE"));
    assert!(matches!(unknown, Err(VenueError::UnknownVenue(_))));

    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(
        tmp.path().join(".env"),
        "HYPERLIQUID_TESTNET_PK=test-pk\nHYPERLIQUID_ACCOUNT_ADDRESS=0xtest\n",
    )
    .unwrap();
    std::fs::write(
        tmp.path().join(".env.mainnet"),
        "HYPERLIQUID_PK=main-pk\nHYPERLIQUID_MAINNET_ACCOUNT_ADDRESS=0xmain\n",
    )
    .unwrap();

    let mut store = CredentialsStore::with_base_dir(tmp.path());
    store.insert(
        *HYPERLIQUID_VENUE,
        VenueEnvironment::Testnet,
        AccountProfile::new("alt"),
        VenueCredentials {
            api_secret: "alt-pk".to_string(),
            account_address: Some("0xalt".to_string()),
            vault_address: None,
            api_key: None,
        },
    );

    let alt = store
        .load(
            *HYPERLIQUID_VENUE,
            VenueEnvironment::Testnet,
            &AccountProfile::new("alt"),
        )
        .unwrap();
    assert_eq!(alt.api_secret, "alt-pk");
    assert_eq!(alt.account_address.as_deref(), Some("0xalt"));
    // Verify Debug redacts secrets.
    let dbg = format!("{alt:?}");
    assert!(!dbg.contains("alt-pk"));
}

#[test]
fn data_gates_close_on_stale_and_disconnect_and_reopen_on_fresh() {
    let gates = HyperliquidDataGates::new();
    let btc_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    assert!(!gates.market.state().ready);

    gates.mark_connected();
    assert!(gates.market.state().ready);
    assert!(gates.instrument_gate(btc_id).state().ready);

    gates.mark_instrument_stale(btc_id);
    assert!(!gates.instrument_gate(btc_id).state().ready);
    assert!(gates.market.state().ready);

    gates.mark_instrument_fresh(btc_id);
    assert!(gates.instrument_gate(btc_id).state().ready);

    gates.mark_disconnected();
    assert!(!gates.market.state().ready);
    assert!(!gates.instrument_gate(btc_id).state().ready);
}

#[tokio::test]
async fn opening_lease_cannot_survive_a_reconciled_connection_change() {
    use nautilus_hyperliquid::websocket::OrderGuard;
    let gates = HyperliquidExecutionGates::new();
    gates.opening.bind_account_connection(&gates.connection);
    gates.mark_connected();
    gates.mark_recovery_ready();
    assert!(gates.acquire_order_guard(true).is_err());
    gates
        .opening
        .confirm_account_snapshot(gates.connection.state().generation);
    let order = gates.acquire_order_guard(true).unwrap();
    let single = OrderGuard::acquire([gates.opening.clone()]).unwrap();
    gates.mark_disconnected();
    gates.mark_connected();
    gates.mark_recovery_ready();
    assert!(gates.acquire_order_guard(false).is_ok());
    assert!(gates.acquire_order_guard(true).is_err());
    gates
        .opening
        .confirm_account_snapshot(gates.connection.state().generation);
    assert!(gates.acquire_order_guard(true).is_ok());
    assert!(order.check().is_err());
    assert!(single.check().is_err());
    timeout(Duration::from_secs(1), single.invalidated())
        .await
        .unwrap();
}

#[tokio::test]
async fn order_gate_denies_disconnected_recovering_halted_and_gates_order_list_before_conversion() {
    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());

    let (cancel_tx, mut cancel_rx) = mpsc::channel::<()>(1);
    let (done_tx, mut done_rx) = mpsc::channel::<()>(1);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        // Expect ONLY the cancel + reduce_only order during recovering/halted tests!
        let first = next_ws_post(&mut socket).await;
        assert_eq!(first["request"]["payload"]["action"]["type"], "cancel");
        send_post_ok(
            &mut socket,
            &first["id"],
            json!({"type": "cancel", "data": {"statuses": ["success"]}}),
        )
        .await;
        let _ = cancel_tx.send(()).await;

        let second = next_ws_post(&mut socket).await;
        assert_eq!(second["request"]["payload"]["action"]["type"], "order");
        assert_eq!(
            second["request"]["payload"]["action"]["orders"][0]["r"],
            true
        );
        send_post_ok(
            &mut socket,
            &second["id"],
            json!({"type": "order", "data": {"statuses": [{"resting": {"oid": 77}}]}}),
        )
        .await;
        let _ = done_tx.send(()).await;
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    // Start with auto_open_recovery = false so recovery gate starts CLOSED!
    let mut h = build_connected_harness(ws_url, http_url, 24, 5, false).await;

    // 1. Recovering: standard opening order denied immediately.
    let order1 = make_limit_order("ORD-RECOVER-1", OrderSide::Buy, "0.010", "45000", false);
    h.cache
        .borrow_mut()
        .add_order(order1.clone(), None, None, false)
        .unwrap();
    h.client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            order1.instrument_id(),
            order1.client_order_id(),
            order1.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();
    let ev = next_order_event(&mut h.exec_rx).await;
    assert!(
        matches!(ev, OrderEventAny::Denied(_)),
        "expected Denied, got {ev:?}"
    );

    // 2. Recovering: SubmitOrderList gates BEFORE per-order conversion (even with unconvertible unknown instrument).
    let bad_order = OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("VELO-MANUAL-001"),
        InstrumentId::from("UNKNOWN-BAD.HYPERLIQUID"),
        ClientOrderId::from("ORD-LIST-BAD"),
        OrderSide::Buy,
        Quantity::from("0.010"),
        Price::from("45000"),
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
        UnixNanos::from(1),
    ));
    let list = OrderList::new(
        OrderListId::from("OL-1"),
        bad_order.instrument_id(),
        bad_order.strategy_id(),
        vec![bad_order.client_order_id()],
        UnixNanos::from(1),
    );
    h.cache
        .borrow_mut()
        .add_order(bad_order.clone(), None, None, false)
        .unwrap();
    h.cache.borrow_mut().add_order_list(list.clone()).unwrap();
    h.client
        .submit_order_list(SubmitOrderList::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            list,
            vec![bad_order.init_event().clone()],
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();
    let ev = next_order_event(&mut h.exec_rx).await;
    match ev {
        OrderEventAny::Denied(d) => {
            assert!(
                d.reason.as_str().contains("reconciliation"),
                "expected recovery gate denial before conversion, got {}",
                d.reason
            );
        }
        other => panic!("expected Denied, got {other:?}"),
    }

    // 3. Recovering: Cancel IS allowed (only checks connection gate)!
    h.client
        .cancel_order(CancelOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            order1.instrument_id(),
            order1.client_order_id(),
            Some(VenueOrderId::from("123")),
            UUID4::new(),
            UnixNanos::from(1),
            None,
            None,
        ))
        .unwrap();
    timeout(Duration::from_secs(5), cancel_rx.recv())
        .await
        .expect("timed out waiting for cancel while recovering");

    // 4. Open recovery, close opening_gate (`halt`): opening order denied, reduce_only succeeds!
    h.gates.mark_recovery_ready();
    h.gates.set_opening_paused(true);

    let open_ord = make_limit_order("ORD-HALT-OPEN", OrderSide::Buy, "0.010", "45000", false);
    h.cache
        .borrow_mut()
        .add_order(open_ord.clone(), None, None, false)
        .unwrap();
    h.client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            open_ord.instrument_id(),
            open_ord.client_order_id(),
            open_ord.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();
    let ev = next_order_event(&mut h.exec_rx).await;
    match ev {
        OrderEventAny::Denied(d) => assert!(d.reason.as_str().contains("paused"), "{}", d.reason),
        other => panic!("expected Denied on paused opening, got {other:?}"),
    }

    let reduce_ord = make_limit_order("ORD-HALT-REDUCE", OrderSide::Sell, "0.010", "55000", true);
    h.cache
        .borrow_mut()
        .add_order(reduce_ord.clone(), None, None, false)
        .unwrap();
    h.client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            reduce_ord.instrument_id(),
            reduce_ord.client_order_id(),
            reduce_ord.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();
    let ev = next_order_event(&mut h.exec_rx).await;
    assert!(
        matches!(ev, OrderEventAny::Submitted(_)),
        "expected Submitted for reduce_only, got {ev:?}"
    );
    timeout(Duration::from_secs(5), done_rx.recv())
        .await
        .expect("timed out waiting for reduce_only order on server");

    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn shared_action_window_enforces_limit_across_standard_orders_and_extensions() {
    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());

    let (release_tx, mut release_rx) = mpsc::channel::<()>(4);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();

        // Receive 2 concurrent posts (slot limit = 2): 1 standard order + 1 extension TWAP.
        let p1 = next_ws_post(&mut socket).await;
        let p2 = next_ws_post(&mut socket).await;

        // While both slots are held, a 3rd post MUST NOT arrive on the wire!
        // The client can send subscription and heartbeat frames while waiting.
        let premature = timeout(Duration::from_millis(250), next_ws_post(&mut socket)).await;
        assert!(
            premature.is_err(),
            "3rd action bypassed the shared 2-slot ActionWriter window!"
        );

        // Wait until the caller signals (after checking timeout behavior if any).
        let _ = release_rx.recv().await;

        // ACK the 2 posts (matching their action types).
        for p in [&p1, &p2] {
            let action_type = p["request"]["payload"]["action"]["type"].as_str().unwrap();
            let resp = if action_type == "order" {
                json!({"type": "order", "data": {"statuses": [{"resting": {"oid": 501}}]}})
            } else if action_type == "twapOrder" {
                json!({"type": "twapOrder", "data": {"status": {"running": {"twapId": 9001}}}})
            } else {
                json!({"type": "default"})
            };
            send_post_ok(&mut socket, &p["id"], resp).await;
        }

        // Now the 3rd post (UpdateLeverage) must arrive and get ACKed!
        let p3 = next_ws_post(&mut socket).await;
        assert_eq!(p3["request"]["payload"]["action"]["type"], "updateLeverage");
        send_post_ok(&mut socket, &p3["id"], json!({"type": "default"})).await;
        // Keep socket open until client reads the final ACK and disconnects.
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    // Action limit = 2, short timeout = 10s so we test saturation cleanly.
    let mut h = build_connected_harness(ws_url, http_url, 2, 10, true).await;
    let btc = btc_perp_instrument();

    // Slot 1: standard Nautilus LimitOrder.
    let ord = make_limit_order("ORD-SLOT-1", OrderSide::Buy, "0.010", "45000", false);
    h.cache
        .borrow_mut()
        .add_order(ord.clone(), None, None, false)
        .unwrap();
    h.client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            ord.instrument_id(),
            ord.client_order_id(),
            ord.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();

    // Slot 2: HyperliquidExtension native TWAP.
    let ext_twap = h.extension.clone();
    let btc_twap = btc.clone();
    let twap_fut = tokio::spawn(async move {
        ext_twap
            .submit_native_twap(
                &btc_twap,
                VenueTwapParams {
                    side: OrderSide::Buy,
                    quantity: Quantity::from("0.020"),
                    minutes: 10,
                    reduce_only: false,
                    randomize: false,
                },
            )
            .await
    });

    // Give both slots a moment to occupy the writer, then enqueue Slot 3 (UpdateLeverage).
    tokio::time::sleep(Duration::from_millis(80)).await;
    let ext_lev = h.extension.clone();
    let btc_lev = btc.clone();
    let lev_fut = tokio::spawn(async move {
        ext_lev
            .set_leverage(&btc_lev, NonZeroU32::new(10).unwrap(), true)
            .await
    });

    // Release after server verified 3rd action did not bypass the 2-slot window.
    release_tx.send(()).await.unwrap();

    assert_eq!(twap_fut.await.unwrap().unwrap(), 9001);
    lev_fut.await.unwrap().unwrap();

    // Verify maxLeverage validation rejects 51x on a 50x perp without touching the wire.
    let err = h
        .extension
        .set_leverage(&btc, NonZeroU32::new(51).unwrap(), true)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "invalid_leverage");

    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn close_position_sends_zero_size_position_tpsl_and_trailing_stop_routes_natively() {
    let frontend_payload = json!([{
        "coin": "BTC",
        "side": "A",
        "limitPx": "44500",
        "sz": "0",
        "oid": 8888,
        "timestamp": 1700000000000_u64,
        "origSz": "0",
        "isTrigger": true,
        "triggerPx": "45000",
        "orderType": "Stop Market",
        "reduceOnly": true,
        "isPositionTpsl": true,
        "triggerActivated": false
    }]);
    let http_url = spawn_mock_info_server(Some(frontend_payload)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let (order_list_seen_tx, order_list_seen_rx) = oneshot::channel();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();

        // 1. Whole-position PositionTpsl OrderList -> sz="0", grouping="positionTpsl"
        let p1 = next_ws_post(&mut socket).await;
        let action1 = &p1["request"]["payload"]["action"];
        assert_eq!(action1["type"], "order");
        assert_eq!(action1["grouping"], "positionTpsl");
        let orders1 = action1["orders"].as_array().unwrap();
        assert_eq!(orders1.len(), 2);
        assert_eq!(orders1[0]["s"], "0");
        assert_eq!(orders1[1]["s"], "0");
        assert_eq!(orders1[0]["r"], true);
        assert_eq!(orders1[1]["r"], true);
        send_post_ok(
            &mut socket,
            &p1["id"],
            json!({"type": "order", "data": {"statuses": [
                {"resting": {"oid": 2001}},
                {"resting": {"oid": 2002}}
            ]}}),
        )
        .await;
        order_list_seen_tx.send(()).unwrap();

        // 2. TrailingStopMarket -> native trailingStop action with pct retracement
        let p2 = next_ws_post(&mut socket).await;
        let action2 = &p2["request"]["payload"]["action"];
        assert_eq!(action2["type"], "trailingStop");
        assert_eq!(action2["asset"], 0);
        assert_eq!(action2["isBuy"], false);
        assert_eq!(action2["sz"], "0.02");
        assert_eq!(action2["reduceOnly"], true);
        assert_eq!(action2["retracement"], json!({"pct": "1.25%"}));
        assert_eq!(action2["activationPx"], json!("52000"));
        send_post_ok(
            &mut socket,
            &p2["id"],
            json!({"type": "trailingStop", "data": {"oid": 9007199254740995_u64}}),
        )
        .await;

        // 3. Extension isolated margin + TWAP cancel
        let p3 = next_ws_post(&mut socket).await;
        assert_eq!(
            p3["request"]["payload"]["action"],
            json!({"type": "updateIsolatedMargin", "asset": 0, "isBuy": true, "ntli": 25_000_000})
        );
        send_post_ok(&mut socket, &p3["id"], json!({"type": "default"})).await;

        let p4 = next_ws_post(&mut socket).await;
        assert_eq!(
            p4["request"]["payload"]["action"],
            json!({"type": "twapCancel", "a": 0, "t": 9001})
        );
        send_post_ok(
            &mut socket,
            &p4["id"],
            json!({"type": "twapCancel", "data": {"status": "success"}}),
        )
        .await;
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    let mut h = build_connected_harness(ws_url, http_url, 24, 10, true).await;
    let btc = btc_perp_instrument();

    // 1. Submit whole-position SL + TP OrderList with PARAMS_CLOSE_POSITION = true
    let sl = OrderAny::StopMarket(StopMarketOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("VELO-MANUAL-001"),
        btc.id(),
        ClientOrderId::from("POS-SL-1"),
        OrderSide::Sell,
        Quantity::from("0.010"),
        Price::from("45000"),
        TriggerType::MarkPrice,
        TimeInForce::Gtc,
        None,
        true,
        false,
        None,
        None,
        None,
        Some(ContingencyType::Oco),
        Some(OrderListId::from("OL-POS-1")),
        Some(vec![ClientOrderId::from("POS-TP-1")]),
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1),
    ));
    let tp = OrderAny::MarketIfTouched(MarketIfTouchedOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("VELO-MANUAL-001"),
        btc.id(),
        ClientOrderId::from("POS-TP-1"),
        OrderSide::Sell,
        Quantity::from("0.010"),
        Price::from("55000"),
        TriggerType::MarkPrice,
        TimeInForce::Gtc,
        None,
        true,
        false,
        None,
        None,
        Some(ContingencyType::Oco),
        Some(OrderListId::from("OL-POS-1")),
        Some(vec![ClientOrderId::from("POS-SL-1")]),
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1),
    ));
    let list = OrderList::new(
        OrderListId::from("OL-POS-1"),
        btc.id(),
        StrategyId::from("VELO-MANUAL-001"),
        vec![sl.client_order_id(), tp.client_order_id()],
        UnixNanos::from(1),
    );
    h.cache
        .borrow_mut()
        .add_order(sl.clone(), None, None, false)
        .unwrap();
    h.cache
        .borrow_mut()
        .add_order(tp.clone(), None, None, false)
        .unwrap();
    h.cache.borrow_mut().add_order_list(list.clone()).unwrap();

    let params: Params = serde_json::from_value(json!({ PARAMS_CLOSE_POSITION: true })).unwrap();
    h.client
        .submit_order_list(SubmitOrderList::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            list,
            vec![sl.init_event().clone(), tp.init_event().clone()],
            None,
            None,
            Some(params),
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();
    assert!(matches!(
        next_order_event(&mut h.exec_rx).await,
        OrderEventAny::Submitted(_)
    ));
    assert!(matches!(
        next_order_event(&mut h.exec_rx).await,
        OrderEventAny::Submitted(_)
    ));

    // Submitted events are emitted before the order list is sent on the socket.
    timeout(Duration::from_secs(5), order_list_seen_rx)
        .await
        .expect("timed out waiting for position TPSL on the mock socket")
        .expect("mock socket closed before confirming position TPSL");

    // 2. Submit TrailingStopMarket order
    let tsm = OrderAny::TrailingStopMarket(
        TrailingStopMarketOrder::new_checked(
            TraderId::from("TRADER-001"),
            StrategyId::from("VELO-MANUAL-001"),
            btc.id(),
            ClientOrderId::from("TSM-1"),
            OrderSide::Sell,
            Quantity::from("0.020"),
            Some(Price::from("52000")),
            None,
            TriggerType::MarkPrice,
            Decimal::new(125, 0), // 125 bps = 1.25%
            TrailingOffsetType::BasisPoints,
            TimeInForce::Gtc,
            None,
            true,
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
            UnixNanos::from(1),
        )
        .unwrap(),
    );
    h.cache
        .borrow_mut()
        .add_order(tsm.clone(), None, None, false)
        .unwrap();
    let tsm_params: Params =
        serde_json::from_value(json!({ PARAMS_TRAILING_RETRACEMENT_PCT: "1.25" })).unwrap();
    h.client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            tsm.instrument_id(),
            tsm.client_order_id(),
            tsm.init_event().clone(),
            None,
            None,
            Some(tsm_params),
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();
    assert!(matches!(
        next_order_event(&mut h.exec_rx).await,
        OrderEventAny::Submitted(_)
    ));
    match next_order_event(&mut h.exec_rx).await {
        OrderEventAny::Accepted(acc) => {
            assert_eq!(acc.venue_order_id, VenueOrderId::from("9007199254740995"));
        }
        other => panic!("expected Accepted for trailing stop, got {other:?}"),
    }

    // 3. Extension queries & actions
    h.extension
        .adjust_isolated_margin(&btc, Money::new(25.0, Currency::USDC()))
        .await
        .unwrap();
    h.extension.cancel_native_twap(&btc, 9001).await.unwrap();

    let protection = h
        .extension
        .query_position_protection(&btc, OrderSide::Sell, &HashSet::new())
        .await
        .unwrap();
    assert_eq!(protection.len(), 1);
    assert_eq!(protection[0].oid, 8888);
    assert_eq!(protection[0].kind, VenuePositionProtectionKind::StopLoss);

    let active = h.extension.query_active_asset_data(&btc).await.unwrap();
    assert_eq!(active.leverage, 10);
    assert_eq!(active.mark_price, Some(Price::from("50000")));

    let quote = h.extension.query_quote(&btc).await.unwrap();
    assert_eq!(quote.bid_price, Price::from("49999"));
    assert_eq!(quote.ask_price, Price::from("50001"));

    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn timed_out_action_holds_shared_slot_until_ack_and_disconnect_denies_orders() {
    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());

    let (ack_tx, mut ack_rx) = mpsc::channel::<()>(1);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();

        // Slot limit = 1: first action arrives, server holds ACK past caller's 1s timeout.
        let p1 = next_ws_post(&mut socket).await;
        assert_eq!(p1["request"]["payload"]["action"]["type"], "updateLeverage");

        // Wait until the caller confirms p1 timed out AND p2 is queued waiting on the slot.
        let _ = ack_rx.recv().await;

        // Verify p2 has NOT bypassed the slot while p1 is unacked!
        // The client can send subscription and heartbeat frames while waiting.
        let premature = timeout(Duration::from_millis(250), next_ws_post(&mut socket)).await;
        assert!(
            premature.is_err(),
            "second action dispatched before timed-out first action received ACK!"
        );

        // Now ACK p1 -> slot releases -> p2 dispatches immediately!
        send_post_ok(&mut socket, &p1["id"], json!({"type": "default"})).await;

        let p2 = next_ws_post(&mut socket).await;
        assert_eq!(p2["request"]["payload"]["action"]["type"], "updateLeverage");
        send_post_ok(&mut socket, &p2["id"], json!({"type": "default"})).await;
        // Keep socket open until client reads the final ACK and disconnects.
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    // Slot limit = 1, post timeout = 1s.
    let mut h = build_connected_harness(ws_url, http_url, 1, 1, true).await;
    let btc = btc_perp_instrument();

    // 1. First action times out after 1s -> OutcomeUnknown (AfterDispatch timeout), slot stays held!
    let err1 = h
        .extension
        .set_leverage(&btc, NonZeroU32::new(5).unwrap(), true)
        .await
        .unwrap_err();
    assert_eq!(err1.code(), "margin_update_outcome_unknown");

    // 2. Spawn 2nd action (long timeout via client? Here client timeout is 1s, so release ACK shortly after).
    let ext2 = h.extension.clone();
    let btc2 = btc.clone();
    let p2_task = tokio::spawn(async move {
        ext2.set_leverage(&btc2, NonZeroU32::new(6).unwrap(), true)
            .await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    ack_tx.send(()).await.unwrap();
    p2_task.await.unwrap().unwrap();

    // 3. Disconnect client -> subsequent order is denied immediately without sending.
    h.client.disconnect().await.unwrap();
    server.await.unwrap();
    let disc_ord = make_limit_order("ORD-DISC-1", OrderSide::Buy, "0.010", "45000", false);
    h.cache
        .borrow_mut()
        .add_order(disc_ord.clone(), None, None, false)
        .unwrap();
    h.client
        .submit_order(SubmitOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            disc_ord.instrument_id(),
            disc_ord.client_order_id(),
            disc_ord.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();
    match next_order_event(&mut h.exec_rx).await {
        OrderEventAny::Denied(d) => {
            assert!(
                d.reason.as_str().contains("disconnected"),
                "expected disconnected denial, got {}",
                d.reason
            );
        }
        other => panic!("expected Denied when disconnected, got {other:?}"),
    }
}

#[tokio::test]
async fn query_open_orders_multi_dex_bounded_concurrency_and_fail_closed() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    };

    use nautilus_model::{identifiers::Symbol, instruments::CryptoPerpetual};

    let fail_dex_12 = Arc::new(AtomicBool::new(false));
    let response_delay_ms = Arc::new(AtomicU64::new(20));
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak_in_flight = Arc::new(AtomicUsize::new(0));
    let queried_dexes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let history_calls = Arc::new(AtomicUsize::new(0));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fail_dex_12_srv = Arc::clone(&fail_dex_12);
    let delay_srv = Arc::clone(&response_delay_ms);
    let in_flight_srv = Arc::clone(&in_flight);
    let peak_srv = Arc::clone(&peak_in_flight);
    let queried_srv = Arc::clone(&queried_dexes);
    let history_calls_srv = Arc::clone(&history_calls);

    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let fail_flag = Arc::clone(&fail_dex_12_srv);
            let delay = Arc::clone(&delay_srv);
            let cur_in_flight = Arc::clone(&in_flight_srv);
            let peak = Arc::clone(&peak_srv);
            let queried = Arc::clone(&queried_srv);
            let hist_calls = Arc::clone(&history_calls_srv);
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut tmp = [0u8; 2048];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = match socket.read(&mut tmp).await {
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
                let body = &buf[end..buf.len().min(end + content_len)];
                let parsed: Value = serde_json::from_slice(body).unwrap_or_default();
                let resp_json = match parsed["type"].as_str().unwrap_or("") {
                    "meta" => json!({
                        "universe": [{ "name": "BTC", "szDecimals": 3, "maxLeverage": 50 }],
                        "collateralToken": 0
                    }),
                    "allPerpMetas" => json!([{
                        "universe": [{ "name": "BTC", "szDecimals": 3, "maxLeverage": 50 }],
                        "collateralToken": 0
                    }]),
                    "spotMeta" => json!({"tokens": [], "universe": []}),
                    "outcomeMeta" => json!({"outcomes": [], "questions": []}),
                    "perpDexs" => json!([null]),
                    "userAbstraction" => json!("default"),
                    "clearinghouseState" => json!({
                        "assetPositions": [],
                        "crossMaintenanceMarginUsed": "0",
                        "crossMarginSummary": {
                            "accountValue": "10000",
                            "totalMarginUsed": "0",
                            "totalNtlPos": "0",
                            "totalRawUsd": "10000"
                        },
                        "marginSummary": {
                            "accountValue": "10000",
                            "totalMarginUsed": "0",
                            "totalNtlPos": "0",
                            "totalRawUsd": "10000"
                        },
                        "time": 1700000000000_u64,
                        "withdrawable": "10000"
                    }),
                    "spotClearinghouseState" => json!({"balances": []}),
                    "historicalOrders" | "userFills" => {
                        // Return uncapped empty history (never mentioning previously idle HIP-3
                        // DEXes!) to prove `query_open_orders` NEVER prunes any in-scope DEX.
                        hist_calls.fetch_add(1, Ordering::SeqCst);
                        json!([])
                    }
                    "frontendOpenOrders" => {
                        let dex = parsed.get("dex").and_then(Value::as_str);
                        let dex_label = dex.unwrap_or("default").to_owned();
                        queried.lock().unwrap().push(dex_label);

                        let active = cur_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(active, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(delay.load(Ordering::SeqCst)))
                            .await;
                        cur_in_flight.fetch_sub(1, Ordering::SeqCst);

                        if dex == Some("dex12") && fail_flag.load(Ordering::SeqCst) {
                            json!({ "error": "simulated dex12 outage" })
                        } else if let Some(dex_name) = dex {
                            let idx: u64 = dex_name.trim_start_matches("dex").parse().unwrap_or(99);
                            json!([{
                                "coin": format!("{dex_name}:ASSET"),
                                "side": "B",
                                "limitPx": "100.0",
                                "sz": "1.0",
                                "origSz": "1.0",
                                "oid": 500_000 + idx,
                                "cloid": null,
                                "reduceOnly": false
                            }])
                        } else {
                            json!([{
                                "coin": "BTC",
                                "side": "A",
                                "limitPx": "55000.0",
                                "sz": "0.010",
                                "origSz": "0.010",
                                "oid": 500_000_u64,
                                "cloid": null,
                                "reduceOnly": false
                            }])
                        }
                    }
                    _ => json!([]),
                };
                let body_str = resp_json.to_string();
                let http_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body_str.len(),
                    body_str
                );
                let _ = socket.write_all(http_resp.as_bytes()).await;
            });
        }
    });
    let http_url = format!("http://{addr}/info");

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", ws_listener.local_addr().unwrap());
    let _ws_srv = tokio::spawn(async move {
        if let Ok((stream, _)) = ws_listener.accept().await {
            let mut socket = accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(text))) = socket.next().await {
                if let Ok(val) = serde_json::from_str::<Value>(&text)
                    && val["method"] == "subscribe"
                {
                    let ack = json!({"channel": "subscriptionResponse", "data": val});
                    let _ = socket.send(Message::Text(ack.to_string().into())).await;
                }
            }
        }
    });

    let mut h = build_connected_harness(ws_url, http_url, 8, 5, true).await;

    // Build 25 perpetual instruments across default DEX + 24 HIP-3 DEXes (`dex01`..`dex24`).
    let mut instruments = vec![btc_perp_instrument()];
    for i in 1..=24_u32 {
        let raw = format!("dex{i:02}:ASSET");
        let inst_id =
            InstrumentId::new(Symbol::from(format!("{raw}-USD-PERP")), *HYPERLIQUID_VENUE);
        let perp = CryptoPerpetual::builder()
            .instrument_id(inst_id)
            .raw_symbol(Symbol::from(raw))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDC())
            .settlement_currency(Currency::USDC())
            .is_inverse(false)
            .price_precision(2)
            .size_precision(3)
            .price_increment(Price::from("0.01"))
            .size_increment(Quantity::from("0.001"))
            .ts_event(UnixNanos::from(1))
            .ts_init(UnixNanos::from(1))
            .build()
            .unwrap();
        instruments.push(InstrumentAny::CryptoPerpetual(perp));
    }

    // 1. Exact Reviewer R4 repro (9 loaded DEXes with empty history + unfilled order on a
    //    previously idle HIP-3 DEX `dex08`): `query_open_orders` MUST NOT call or rely on
    //    `historicalOrders`/`userFills` pruning and MUST query every in-scope DEX and return
    //    the newly placed order on `dex08` (`oid = 500008`).
    queried_dexes.lock().unwrap().clear();
    let hist_before = history_calls.load(Ordering::SeqCst);
    let nine_dex_orders = timeout(
        Duration::from_secs(10),
        h.extension.query_open_orders(&instruments[..9]),
    )
    .await
    .expect("9-DEX query_open_orders must finish promptly")
    .expect("all 9 DEXes must succeed");
    assert_eq!(
        history_calls.load(Ordering::SeqCst),
        hist_before,
        "query_open_orders must not prune DEXes via historicalOrders/userFills"
    );
    assert_eq!(nine_dex_orders.len(), 9);
    let nine_oids: HashSet<String> = nine_dex_orders
        .into_iter()
        .map(|o| o.venue_order_id)
        .collect();
    assert!(
        nine_oids.contains("500008"),
        "unfilled order on previously idle HIP-3 dex08 must be discovered: {nine_oids:?}"
    );
    let queried_nine: HashSet<String> = queried_dexes.lock().unwrap().iter().cloned().collect();
    assert_eq!(queried_nine.len(), 9);
    assert!(queried_nine.contains("dex08"));

    // 2. Full 25-DEX sweep with 2.8s response latency per DEX completes in 2 waves (~5.6s),
    //    well inside both the 10s budget and nuke_manager's 25s MULTI_DEX_SWEEP_TIMEOUT, with
    //    bounded concurrency <= 16 and complete coverage of all 25 DEXes!
    response_delay_ms.store(2_800, Ordering::SeqCst);
    peak_in_flight.store(0, Ordering::SeqCst);
    queried_dexes.lock().unwrap().clear();
    let start = tokio::time::Instant::now();
    let orders = timeout(
        Duration::from_secs(10),
        h.extension.query_open_orders(&instruments),
    )
    .await
    .expect("full 25-DEX sweep with 2.8s latency must beat 10s deadline")
    .expect("all 25 DEXes must succeed");
    let elapsed = start.elapsed();

    assert_eq!(
        orders.len(),
        25,
        "expected 1 open order from each of 25 DEXes (elapsed={elapsed:?})"
    );
    let peak = peak_in_flight.load(Ordering::SeqCst);
    assert!(
        peak > 8 && peak <= 16,
        "expected bounded concurrency in 9..=16, got peak={peak} (elapsed={elapsed:?})"
    );
    let oids: HashSet<String> = orders.into_iter().map(|o| o.venue_order_id).collect();
    for expected in 500_000_u64..=500_024_u64 {
        assert!(
            oids.contains(&expected.to_string()),
            "missing order {expected} from multi-DEX sweep"
        );
    }

    // 3. Single-DEX error payload MUST fail closed (never silently dropping a DEX!).
    response_delay_ms.store(50, Ordering::SeqCst);
    fail_dex_12.store(true, Ordering::SeqCst);
    let err = timeout(
        Duration::from_secs(6),
        h.extension.query_open_orders(&instruments),
    )
    .await
    .expect("failing multi-DEX query must finish promptly")
    .expect_err("single-DEX error must fail closed");
    assert!(
        matches!(
            err,
            VenueError::InvalidSnapshot { .. } | VenueError::Transport { .. }
        ),
        "unexpected error variant: {err:?}"
    );

    let _ = h.client.disconnect().await;
}

#[tokio::test]
async fn query_open_orders_single_dex_timeout_fails_closed() {
    use nautilus_model::{identifiers::Symbol, instruments::CryptoPerpetual};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut tmp = [0u8; 2048];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = match socket.read(&mut tmp).await {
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
                let body = &buf[end..buf.len().min(end + content_len)];
                let parsed: Value = serde_json::from_slice(body).unwrap_or_default();
                let resp_json = match parsed["type"].as_str().unwrap_or("") {
                    "meta" => json!({
                        "universe": [{ "name": "BTC", "szDecimals": 3, "maxLeverage": 50 }],
                        "collateralToken": 0
                    }),
                    "allPerpMetas" => json!([{
                        "universe": [{ "name": "BTC", "szDecimals": 3, "maxLeverage": 50 }],
                        "collateralToken": 0
                    }]),
                    "spotMeta" => json!({"tokens": [], "universe": []}),
                    "outcomeMeta" => json!({"outcomes": [], "questions": []}),
                    "perpDexs" => json!([null]),
                    "userAbstraction" => json!("default"),
                    "clearinghouseState" => json!({
                        "assetPositions": [],
                        "crossMaintenanceMarginUsed": "0",
                        "crossMarginSummary": {
                            "accountValue": "10000",
                            "totalMarginUsed": "0",
                            "totalNtlPos": "0",
                            "totalRawUsd": "10000"
                        },
                        "marginSummary": {
                            "accountValue": "10000",
                            "totalMarginUsed": "0",
                            "totalNtlPos": "0",
                            "totalRawUsd": "10000"
                        },
                        "time": 1700000000000_u64,
                        "withdrawable": "10000"
                    }),
                    "spotClearinghouseState" => json!({"balances": []}),
                    "frontendOpenOrders" => {
                        if parsed.get("dex").and_then(Value::as_str) == Some("dex02") {
                            tokio::time::sleep(Duration::from_secs(9)).await;
                        }
                        json!([])
                    }
                    _ => json!([]),
                };
                let body_str = resp_json.to_string();
                let http_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body_str.len(),
                    body_str
                );
                let _ = socket.write_all(http_resp.as_bytes()).await;
            });
        }
    });
    let http_url = format!("http://{addr}/info");

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", ws_listener.local_addr().unwrap());
    let _ws_srv = tokio::spawn(async move {
        if let Ok((stream, _)) = ws_listener.accept().await {
            let mut socket = accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(text))) = socket.next().await {
                if let Ok(val) = serde_json::from_str::<Value>(&text)
                    && val["method"] == "subscribe"
                {
                    let ack = json!({"channel": "subscriptionResponse", "data": val});
                    let _ = socket.send(Message::Text(ack.to_string().into())).await;
                }
            }
        }
    });

    let mut h = build_connected_harness(ws_url, http_url, 8, 5, true).await;
    let mut instruments = vec![btc_perp_instrument()];
    for i in 1..=3_u32 {
        let raw = format!("dex{i:02}:ASSET");
        let inst_id =
            InstrumentId::new(Symbol::from(format!("{raw}-USD-PERP")), *HYPERLIQUID_VENUE);
        let perp = CryptoPerpetual::builder()
            .instrument_id(inst_id)
            .raw_symbol(Symbol::from(raw))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDC())
            .settlement_currency(Currency::USDC())
            .is_inverse(false)
            .price_precision(2)
            .size_precision(3)
            .price_increment(Price::from("0.01"))
            .size_increment(Quantity::from("0.001"))
            .ts_event(UnixNanos::from(1))
            .ts_init(UnixNanos::from(1))
            .build()
            .unwrap();
        instruments.push(InstrumentAny::CryptoPerpetual(perp));
    }

    let timeout_err = timeout(
        Duration::from_secs(8),
        h.extension.query_open_orders(&instruments),
    )
    .await
    .expect("hung single DEX must hit its 6s per-DEX timeout before 8s")
    .expect_err("hung DEX must fail closed");
    assert!(
        matches!(timeout_err, VenueError::Transport { .. }),
        "expected Transport timeout error, got {timeout_err:?}"
    );

    let _ = h.client.disconnect().await;
}

#[test]
fn reduce_only_ioc_remainder_requires_terminal_status_and_positive_fill_evidence() {
    use nautilus_hyperliquid::websocket::{
        messages::WsOrderData, parse::parse_ws_order_status_report,
    };
    use nautilus_model::enums::OrderStatus;

    let mut meta = btc_perp_meta();
    meta.universe[0].sz_decimals = 5;
    let defs = parse_perp_instruments(&meta, 0).unwrap();
    let btc = create_instrument_from_def(&defs[0], UnixNanos::from(1)).unwrap();
    for (tif, status, remaining, expected) in [
        ("Ioc", "filled", "0.01282", OrderStatus::Canceled),
        ("Ioc", "filled", "0.01330", OrderStatus::Filled),
        ("Ioc", "filled", "0", OrderStatus::Filled),
        ("Ioc", "open", "0.01282", OrderStatus::Accepted),
        ("Gtc", "filled", "0.01282", OrderStatus::Filled),
    ] {
        let marker: WsOrderData = serde_json::from_value(json!({
            "order":{"coin":"BTC","side":"A","oid":70003,"tif":tif,"reduceOnly":true,
                "origSz":"0.01330","sz":remaining,"limitPx":"47000",
                "timestamp":1700000000000_u64},
            "status":status,"statusTimestamp":1700000000001_u64
        }))
        .unwrap();
        let report = parse_ws_order_status_report(
            &marker,
            &btc,
            AccountId::from("HYPERLIQUID-001"),
            UnixNanos::from(1),
        )
        .unwrap();
        assert_eq!(report.order_status, expected);
        if expected == OrderStatus::Canceled {
            assert_eq!(report.quantity, Quantity::from("0.01330"));
            assert_eq!(report.filled_qty, Quantity::from("0.00048"));
            assert_eq!(report.price, None);
            assert_eq!(
                report.cancel_reason.as_deref(),
                Some("Unfilled remainder canceled")
            );
        }
    }
}

#[tokio::test]
async fn reduce_only_ioc_uses_actual_split_fills_before_canceling_clipped_remainder() {
    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    // The first leg reports no remaining size, the second reports an implied
    // fill of 0.009. Both actually fill only 0.005, across two separate frames.
    let (step_tx, mut step_rx) = mpsc::channel(1);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        for (oid, remaining, post_first) in [
            (70_001, "0", true),
            (70_002, "0.001", false),
            (70_003, "0.005", true),
        ] {
            let post = next_ws_post(&mut socket).await;
            let wire = &post["request"]["payload"]["action"]["orders"][0];
            let cloid = wire["c"].as_str().unwrap();
            assert_eq!(wire["r"], true);
            assert_eq!(wire["t"]["limit"]["tif"], "Ioc");
            let mut filled = json!({"totalSz":"0.005","avgPx":"50000","oid":oid});
            if oid == 70_002 {
                filled["cloid"] = json!(cloid);
            } else if oid == 70_003 {
                // The wrong CLOID must not end the order after its first fill.
                // The actual marker alone accounts for both fills here.
                filled["cloid"] = json!("0x0000000000000000000000000000ffff");
                filled["totalSz"] = json!("0.002");
            }
            let ack = json!({"type":"order","data":{"statuses":[{"filled":filled}]}});
            if post_first {
                send_post_ok(&mut socket, &post["id"], ack.clone()).await;
            }
            let marker = json!({"channel":"orderUpdates","data":[{
                "order":{"coin":"BTC","side":"A","oid":oid,"cloid":cloid,
                    "origSz":"0.010","sz":remaining,"limitPx":"49900",
                    "timestamp":1700000000000_u64},
                "status":"filled","statusTimestamp":1700000000001_u64
            }]});
            socket
                .send(Message::Text(marker.to_string().into()))
                .await
                .unwrap();
            for (idx, size) in ["0.002", "0.003"].into_iter().enumerate() {
                let tid = oid * 2 + idx;
                let event = json!({"channel":"userEvents","data":{"fills":[{
                    "coin":"BTC","side":"A","oid":oid,"cloid":cloid,"px":"50000",
                    "sz":size,"time":1700000000001_u64,"startPosition":"0.005",
                    "dir":"Close Long","closedPnl":"0","hash":format!("0x{tid:064x}"),
                    "crossed":true,"fee":"0.001","feeToken":"USDC","tid":tid
                }]}});
                socket
                    .send(Message::Text(event.to_string().into()))
                    .await
                    .unwrap();
                // Don't even decode the next frame until dispatch has emitted
                // the previous trade. This catches premature CLOID eviction.
                step_rx.recv().await.unwrap();
            }
            if !post_first {
                send_post_ok(&mut socket, &post["id"], ack).await;
            }
        }
        let _ = step_rx.recv().await;
    });

    let mut h = build_connected_harness(ws_url, http_url, 8, 5, true).await;
    for name in ["IOC-POST-FIRST", "IOC-POST-LAST", "IOC-MISMATCH"] {
        let order = make_limit_order_with_tif(
            name,
            OrderSide::Sell,
            "0.010",
            "49900",
            true,
            TimeInForce::Ioc,
        );
        let cid = order.client_order_id();
        h.cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        h.client
            .submit_order(SubmitOrder::new(
                order.trader_id(),
                None,
                order.strategy_id(),
                order.instrument_id(),
                cid,
                order.init_event().clone(),
                None,
                None,
                None,
                UUID4::new(),
                UnixNanos::from(1),
                None,
            ))
            .unwrap();
        assert!(matches!(
            next_order_event(&mut h.exec_rx).await,
            OrderEventAny::Submitted(_)
        ));
        assert!(matches!(
            next_order_event(&mut h.exec_rx).await,
            OrderEventAny::Accepted(_)
        ));
        for size in ["0.002", "0.003"] {
            let event = next_order_event(&mut h.exec_rx).await;
            let OrderEventAny::Filled(fill) = event else {
                panic!("expected a real fill for {cid}, got {event:?}");
            };
            assert_eq!(fill.client_order_id, cid);
            assert_eq!(fill.last_qty, Quantity::from(size));
            assert_eq!(fill.last_px, Price::from("50000"));
            step_tx.send(()).await.unwrap();
        }
        assert!(matches!(
            next_order_event(&mut h.exec_rx).await,
            OrderEventAny::Canceled(cancel) if cancel.client_order_id == cid
        ));
    }
    let _ = h.client.disconnect().await;
    drop(step_tx);
    server.await.unwrap();
}

#[test]
fn ws_dispatch_parks_canceled_and_expired_until_single_and_multipart_fills_arrive() {
    use nautilus_hyperliquid::websocket::dispatch::{
        DispatchOutcome, WsDispatchState, dispatch_order_event, dispatch_order_fill,
    };
    use nautilus_live::{
        ExecutionEventEmitter,
        execution::context::{OrderContext, OrderIdentity},
    };
    use nautilus_model::{
        enums::{LiquiditySide, OrderStatus, OrderType},
        identifiers::TradeId,
        reports::{FillReport, OrderStatusReport},
    };

    let inst = btc_perp_instrument();
    let inst_id = inst.id();
    let account_id = AccountId::from("HYPERLIQUID-001");

    for (terminal_status, parts) in [
        (OrderStatus::Canceled, vec!["0.005"]),
        (OrderStatus::Expired, vec!["0.005"]),
        (OrderStatus::Canceled, vec!["0.003", "0.002"]),
        (OrderStatus::Expired, vec!["0.003", "0.002"]),
    ] {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut emitter = ExecutionEventEmitter::new(
            nautilus_core::time::get_atomic_clock_realtime(),
            TraderId::from("TRADER-001"),
            account_id,
            AccountType::Margin,
            None,
        );
        emitter.set_sender(tx);

        let state = WsDispatchState::new();
        let cid = ClientOrderId::from(format!("O-CBF-{terminal_status:?}-{}", parts.len()));
        let voi = VenueOrderId::from("55001");
        let context = OrderContext {
            identity: OrderIdentity {
                client_order_id: cid,
                instrument_id: inst_id,
                strategy_id: StrategyId::from("VELO-MANUAL-001"),
                order_side: OrderSide::Buy,
                order_type: OrderType::Limit,
            },
            quantity: Quantity::from("0.010"),
            price: Some(Price::from("50000.00")),
            trigger_price: None,
            trigger_type: None,
            time_in_force: TimeInForce::Gtc,
            is_post_only: false,
            is_reduce_only: false,
            is_quote_quantity: false,
        };
        state.register_context(context);
        state.insert_accepted(cid);

        // Terminal Canceled / Expired report with filled_qty = 0.005 arrives BEFORE userFills!
        let mut terminal = OrderStatusReport::new(
            account_id,
            inst_id,
            Some(cid),
            voi,
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            terminal_status,
            Quantity::from("0.010"),
            Quantity::from("0.005"),
            UnixNanos::from(10),
            UnixNanos::from(10),
            UnixNanos::from(10),
            None,
        );
        terminal.price = Some(Price::from("50000.00"));

        assert_eq!(
            dispatch_order_event(&terminal, &state, &emitter, UnixNanos::from(10)),
            DispatchOutcome::Skip,
            "terminal report with unreported fills must be parked before closing"
        );
        assert!(rx.try_recv().is_err());
        assert!(state.drain_released_cancels().is_empty());
        assert!(state.lookup_context(&cid).is_some());

        // Deliver single or multi-part late fills totaling 0.005.
        for (idx, part) in parts.iter().enumerate() {
            let qty = Quantity::from(*part);
            let fill = FillReport::new(
                account_id,
                inst_id,
                voi,
                TradeId::from(format!("T-{terminal_status:?}-{idx}")),
                OrderSide::Buy,
                qty,
                Price::from("50000.00"),
                Money::new(0.0, Currency::USDC()),
                LiquiditySide::Maker,
                Some(cid),
                None,
                UnixNanos::from(20 + idx as u64),
                UnixNanos::from(20 + idx as u64),
                None,
            );
            assert_eq!(
                dispatch_order_fill(&fill, &state, &emitter, UnixNanos::from(20 + idx as u64)),
                DispatchOutcome::Tracked
            );
            assert!(matches!(
                rx.try_recv().unwrap(),
                ExecutionEvent::Order(OrderEventAny::Filled(f)) if f.last_qty == qty
            ));
            if idx + 1 < parts.len() {
                assert!(
                    state.drain_released_cancels().is_empty(),
                    "terminal report must remain parked until all partial fills arrive"
                );
            }
        }

        // Now the parked terminal report is released with its original Canceled/Expired status!
        let released = state.drain_released_cancels();
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].order_status, terminal_status);
        assert_eq!(
            dispatch_order_event(&released[0], &state, &emitter, UnixNanos::from(30)),
            DispatchOutcome::Tracked
        );
        let term_ev = rx.try_recv().unwrap();
        match terminal_status {
            OrderStatus::Canceled => assert!(matches!(
                term_ev,
                ExecutionEvent::Order(OrderEventAny::Canceled(c)) if c.client_order_id == cid
            )),
            OrderStatus::Expired => assert!(matches!(
                term_ev,
                ExecutionEvent::Order(OrderEventAny::Expired(e)) if e.client_order_id == cid
            )),
            other => panic!("unexpected status {other:?}"),
        }
        assert!(state.lookup_context(&cid).is_none());
    }

    // Also verify a full terminal fill clears any parked terminal report without releasing a cancel!
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut emitter = ExecutionEventEmitter::new(
        nautilus_core::time::get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Margin,
        None,
    );
    emitter.set_sender(tx);
    let state = WsDispatchState::new();
    let cid = ClientOrderId::from("O-CBF-FULL-FILL");
    let voi = VenueOrderId::from("55002");
    state.register_context(OrderContext {
        identity: OrderIdentity {
            client_order_id: cid,
            instrument_id: inst_id,
            strategy_id: StrategyId::from("VELO-MANUAL-001"),
            order_side: OrderSide::Buy,
            order_type: OrderType::Limit,
        },
        quantity: Quantity::from("0.010"),
        price: Some(Price::from("50000.00")),
        trigger_price: None,
        trigger_type: None,
        time_in_force: TimeInForce::Gtc,
        is_post_only: false,
        is_reduce_only: false,
        is_quote_quantity: false,
    });
    state.insert_accepted(cid);

    let terminal = OrderStatusReport::new(
        account_id,
        inst_id,
        Some(cid),
        voi,
        Some(OrderSide::Buy),
        OrderType::Limit,
        TimeInForce::Gtc,
        OrderStatus::Canceled,
        Quantity::from("0.010"),
        Quantity::from("0.010"),
        UnixNanos::from(10),
        UnixNanos::from(10),
        UnixNanos::from(10),
        None,
    );
    assert_eq!(
        dispatch_order_event(&terminal, &state, &emitter, UnixNanos::from(10)),
        DispatchOutcome::Skip
    );
    let full_fill = FillReport::new(
        account_id,
        inst_id,
        voi,
        TradeId::from("T-FULL-55002"),
        OrderSide::Buy,
        Quantity::from("0.010"),
        Price::from("50000.00"),
        Money::new(0.0, Currency::USDC()),
        LiquiditySide::Maker,
        Some(cid),
        None,
        UnixNanos::from(20),
        UnixNanos::from(20),
        None,
    );
    assert_eq!(
        dispatch_order_fill(&full_fill, &state, &emitter, UnixNanos::from(20)),
        DispatchOutcome::Tracked
    );
    assert!(matches!(
        rx.try_recv().unwrap(),
        ExecutionEvent::Order(OrderEventAny::Filled(f)) if f.last_qty == Quantity::from("0.010")
    ));
    assert!(state.drain_released_cancels().is_empty());
    assert!(state.lookup_context(&cid).is_none());
}

async fn spawn_reconcile_mock_info_server(
    frontend_orders: Value,
    historical_orders: Value,
    user_fills: Value,
    order_status_by_oid: std::collections::HashMap<u64, Value>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let order_status_by_oid = std::sync::Arc::new(order_status_by_oid);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let frontend_orders = frontend_orders.clone();
            let historical_orders = historical_orders.clone();
            let user_fills = user_fills.clone();
            let order_status_by_oid = std::sync::Arc::clone(&order_status_by_oid);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65536];
                let n = match socket.read(&mut buf).await {
                    Ok(n) if n > 0 => n,
                    _ => return,
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let body = req.split("\r\n\r\n").nth(1).unwrap_or("");
                let parsed: Value = serde_json::from_str(body).unwrap_or_default();
                let resp_json = match parsed["type"].as_str().unwrap_or("") {
                    "allPerpMetas" => json!([{
                        "universe": [{
                            "name": "BTC",
                            "szDecimals": 5,
                            "maxLeverage": 50,
                            "onlyIsolated": false
                        }]
                    }]),
                    "meta" => json!({
                        "universe": [{
                            "name": "BTC",
                            "szDecimals": 5,
                            "maxLeverage": 50,
                            "onlyIsolated": false
                        }]
                    }),
                    "clearinghouseState" => json!({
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
                        "assetPositions": [],
                        "time": 1_796_476_500_671_u64
                    }),
                    "spotClearinghouseState" => json!({ "balances": [] }),
                    "userAbstraction" => json!("disabled"),
                    "frontendOpenOrders" | "openOrders" => frontend_orders,
                    "historicalOrders" => historical_orders,
                    "userFills" => user_fills,
                    "userFillsByTime" => {
                        let start = parsed["startTime"].as_u64().unwrap();
                        let end = parsed["endTime"].as_u64().unwrap();
                        Value::Array(
                            user_fills
                                .as_array()
                                .unwrap()
                                .iter()
                                .filter(|f| (start..=end).contains(&f["time"].as_u64().unwrap()))
                                .take(2000)
                                .cloned()
                                .collect(),
                        )
                    }
                    "orderStatus" => {
                        let oid = parsed["oid"].as_u64().unwrap_or(0);
                        order_status_by_oid
                            .get(&oid)
                            .cloned()
                            .unwrap_or_else(|| json!({ "status": "unknownOid" }))
                    }
                    _ => json!([]),
                };
                let resp_body = serde_json::to_string(&resp_json).unwrap();
                let http_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body,
                );
                let _ = socket.write_all(http_resp.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}/info")
}

fn btc_5dp_instrument() -> InstrumentAny {
    let meta = PerpMeta {
        universe: vec![PerpAsset {
            name: "BTC".to_string(),
            sz_decimals: 5,
            max_leverage: Some(50),
            only_isolated: None,
            is_delisted: None,
            growth_mode: None,
            margin_mode: None,
        }],
        margin_tables: vec![],
        collateral_token: Some(0),
    };
    let defs = parse_perp_instruments(&meta, 0).unwrap();
    create_instrument_from_def(&defs[0], UnixNanos::from(1)).unwrap()
}

fn make_reconcile_exec_client(info_url: String) -> HyperliquidExecutionClient {
    let trader_id = TraderId::from("TESTER-001");
    let client_id = ClientId::from("HYPERLIQUID");
    let account_id = AccountId::from("HYPERLIQUID-001");
    let cache = Rc::new(RefCell::new(Cache::default()));
    let btc = btc_5dp_instrument();
    cache.borrow_mut().add_instrument(btc.clone()).unwrap();
    let core = ExecutionClientCore::new(
        trader_id,
        client_id,
        *HYPERLIQUID_VENUE,
        OmsType::Netting,
        account_id,
        AccountType::Margin,
        None,
        cache,
    );
    let config = HyperliquidExecutionClientConfig {
        private_key: Some(TEST_PRIVATE_KEY.to_string().into()),
        account_address: Some(TEST_ACCOUNT_ADDR.to_string()),
        environment: HyperliquidEnvironment::Testnet,
        base_url_http: Some(info_url),
        ..Default::default()
    };
    let velo_cfg = HyperliquidExecutionVeloConfig {
        gates: HyperliquidExecutionGates::new(),
        action_limit: 8,
        handle_slot: HyperliquidExecutionHandleSlot::new(),
        auto_open_recovery_on_connect: true,
        intent_persistence_fence: None,
    };
    let mut client = HyperliquidExecutionClient::new_with_velo(core, config, velo_cfg).unwrap();
    client.on_instrument(btc);
    client
}

fn make_historical_row(
    oid: u64,
    cloid: &str,
    order_type: &str,
    tif: &str,
    reduce_only: bool,
    (orig_sz, sz, limit_px): (&str, &str, &str),
    (status, ts_ms): (&str, u64),
) -> Value {
    json!({
        "order": {
            "coin": "BTC",
            "side": "A",
            "limitPx": limit_px,
            "sz": sz,
            "oid": oid,
            "timestamp": ts_ms,
            "triggerCondition": "N/A",
            "isTrigger": false,
            "triggerPx": "0.0",
            "children": [],
            "isPositionTpsl": false,
            "reduceOnly": reduce_only,
            "orderType": order_type,
            "origSz": orig_sz,
            "tif": tif,
            "cloid": cloid
        },
        "status": status,
        "statusTimestamp": ts_ms + 10
    })
}

fn make_fill_row(oid: u64, tid: u64, sz: &str, px: &str, ts_ms: u64) -> Value {
    json!({
        "coin": "BTC",
        "px": px,
        "sz": sz,
        "side": "A",
        "time": ts_ms,
        "startPosition": "0.1",
        "dir": "Close Long",
        "closedPnl": "0.0",
        "hash": format!("0x{:064x}", tid),
        "oid": oid,
        "crossed": true,
        "fee": "0.01",
        "tid": tid,
        "feeToken": "USDC"
    })
}

#[tokio::test(flavor = "current_thread")]
async fn account_queries_include_untracked_terminal_orders_and_paginate_fills_at_the_same_millisecond()
 {
    use nautilus_hyperliquid::http::client::HyperliquidHttpClient;
    let ts = 1_795_000_002_000;
    let oid = 123456;
    let row = make_historical_row(
        oid,
        "0x00000000000000000000000000001234",
        "Limit",
        "Gtc",
        false,
        ("0.020", "0.010", "48500.0"),
        ("canceled", ts),
    );
    let mut fills = Vec::new();
    for n in 0..2003 {
        fills.push(make_fill_row(oid, n + 1, "0.00001", "48500.0", ts + n / 3));
    }
    let info_url = spawn_reconcile_mock_info_server(
        json!([]),
        json!([row.clone()]),
        Value::Array(fills),
        std::collections::HashMap::from([(oid, json!({"status":"order", "order":row}))]),
    )
    .await;
    let mut client = HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, 10, None).unwrap();
    client.set_base_info_url(info_url);
    client.set_account_id(AccountId::from("HYPERLIQUID-001"));
    let btc = btc_5dp_instrument();
    client.cache_instrument(&btc);
    let history = client
        .request_historical_order_status_reports(TEST_ACCOUNT_ADDR, Some(btc.id()))
        .await
        .unwrap();
    assert_eq!(history.len(), 1);
    let order = client
        .request_order_status_by_key(TEST_ACCOUNT_ADDR, "123456")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        order.order_status,
        nautilus_model::enums::OrderStatus::Canceled
    );
    assert_eq!(order.venue_order_id, history[0].venue_order_id);
    assert!(
        client
            .request_order_status_by_key(TEST_ACCOUNT_ADDR, "999")
            .await
            .unwrap()
            .is_none()
    );
    let reports = client
        .request_fill_reports_by_time(TEST_ACCOUNT_ADDR, Some(btc.id()), ts, Some(ts + 667))
        .await
        .unwrap();
    assert_eq!(reports.len(), 2003);
    assert_eq!(
        reports
            .iter()
            .filter(|r| r.ts_event.as_millis() == ts + 666)
            .count(),
        3
    );
}

#[tokio::test(flavor = "current_thread")]
async fn filled_ioc_mass_status_requires_matching_trades_before_restoring_the_limit() {
    let mut orders = Vec::new();
    let mut fills = Vec::new();
    for oid in 81..=87 {
        let cloid = format!("0x{oid:032x}");
        let ts = 1_795_000_002_000 + oid;
        let mut order = make_historical_row(
            oid,
            &cloid,
            "Limit",
            "Ioc",
            true,
            ("0.006", "0", "48500.0"),
            ("filled", ts),
        );
        let mut fill = make_fill_row(oid, oid * 10, "0.006", "48501.0", ts);
        fill["cloid"] = json!(cloid);
        match oid {
            81 => {
                fill["sz"] = json!("0.003");
                fills.push(make_fill_row(oid, oid * 10 + 1, "0.003", "48501.0", ts + 1));
            }
            82 => fill["sz"] = json!("0.007"),
            83 => fill["sz"] = json!("0.005"),
            84 => fill["side"] = json!("B"),
            85 => fill["cloid"] = json!(format!("0x{:032x}", oid + 100)),
            86 => {
                fills.push(fill.clone());
                fill["fee"] = json!("0.02");
            }
            87 => order["order"]["limitPx"] = json!("0"),
            _ => unreachable!(),
        }
        fills.push(fill);
        orders.push(order);
    }
    let url = spawn_reconcile_mock_info_server(
        json!([]),
        json!(orders),
        json!(fills),
        std::collections::HashMap::new(),
    )
    .await;
    let client = make_reconcile_exec_client(url);
    let mass = client.generate_mass_status(None).await.unwrap().unwrap();
    assert!(!mass.reports_complete());
    let oid = VenueOrderId::new("81");
    assert_eq!(mass.order_reports().len(), 1);
    assert_eq!(
        mass.order_reports()[&oid].price,
        Some(Price::from("48500.0"))
    );
    assert_eq!(mass.fill_reports().len(), 1);
    let actual = &mass.fill_reports()[&oid];
    assert_eq!(actual.len(), 2);
    assert_ne!(actual[0].trade_id, actual[1].trade_id);
    assert!(actual.iter().all(|f| f.last_px == Price::from("48501.0")));
}

#[tokio::test(flavor = "current_thread")]
async fn numeric_fill_identity_preserves_real_splits_and_rejects_false_totals() {
    use nautilus_hyperliquid::common::parse::make_fill_trade_id;

    const TS: u64 = 1_795_000_002_000;
    let mut orders = Vec::new();
    let mut fills = Vec::new();
    for oid in 101..=114 {
        let cloid = format!("0x{oid:032x}");
        orders.push(make_historical_row(
            oid,
            &cloid,
            "Limit",
            "Ioc",
            true,
            ("0.00500", "0", "48500.0"),
            ("filled", TS),
        ));
        let first = make_fill_row(oid, 7, "0.00250", "48501.0", TS);
        let mut alias = first.clone();
        let mut second = first.clone();
        second["startPosition"] = json!("0.09750");
        match oid {
            // No second execution. None of these representations can supply it.
            101 => alias["px"] = json!("48501.00"),
            102 => alias["sz"] = json!("0.002500"),
            103 => alias["startPosition"] = json!("0.1000"),
            104 => alias["startPosition"] = json!("0.100001"),
            105 => alias["sz"] = json!("0.0025001"),
            106 => alias["px"] = json!("48501.000001"),
            _ => {
                alias["sz"] = json!("0.002500");
                match oid {
                    107 => alias["fee"] = json!("0.02"),
                    108 => alias["tid"] = json!(8),
                    109 => alias["crossed"] = json!(false),
                    110 => alias["fee"] = json!("0.010000001"),
                    111 => alias["side"] = json!("B"),
                    // Real same-tid split even with exactly the same timestamp,
                    // and two unrelated OIDs with otherwise identical terms.
                    112 | 113 => (),
                    114 => second = make_fill_row(oid, 8, "0.00250", "48501.0", TS),
                    _ => unreachable!(),
                }
                fills.push(second);
            }
        }
        fills.extend([first, alias]);
    }
    let url = spawn_reconcile_mock_info_server(
        json!([]),
        json!(orders),
        json!(fills),
        Default::default(),
    )
    .await;
    let client = make_reconcile_exec_client(url);
    let mass = client.generate_mass_status(None).await.unwrap().unwrap();
    assert!(!mass.reports_complete());
    assert_eq!(mass.order_reports().len(), 3);
    assert_eq!(mass.fill_reports().len(), 3);
    for oid in 112..=114 {
        let key = VenueOrderId::new(oid.to_string());
        let trades = &mass.fill_reports()[&key];
        assert_eq!(
            mass.order_reports()[&key].filled_qty,
            Quantity::from("0.00500")
        );
        assert_eq!(trades.len(), 2);
        assert_ne!(trades[0].trade_id, trades[1].trade_id);
        for (tid, start) in [
            (7, "0.1"),
            if oid == 114 {
                (8, "0.1")
            } else {
                (7, "0.09750")
            },
        ] {
            let expected = make_fill_trade_id(
                &format!("0x{tid:064x}"),
                oid,
                "48501.0".parse().unwrap(),
                "0.00250".parse().unwrap(),
                TS,
                start.parse().unwrap(),
            );
            let trade = trades.iter().find(|f| f.trade_id == expected).unwrap();
            assert_eq!(trade.last_qty, Quantity::from("0.00250"));
            assert_eq!(trade.commission.as_decimal(), Decimal::new(1, 2));
        }
    }
}

#[test]
fn fill_wire_decimal_must_be_exact_before_identity_comparison() {
    use nautilus_hyperliquid::{http::models::HyperliquidFill, websocket::messages::WsFillData};

    let fill = make_fill_row(11, 13, "0.00250", "48501.0", 1_795_000_002_000);
    assert!(serde_json::from_value::<HyperliquidFill>(fill.clone()).is_ok());
    assert!(serde_json::from_value::<WsFillData>(fill.clone()).is_ok());
    for field in ["px", "sz", "startPosition", "fee", "builderFee"] {
        let mut invalid = fill.clone();
        invalid[field] = json!("0.00250000000000000000000000001");
        assert!(serde_json::from_value::<HyperliquidFill>(invalid.clone()).is_err());
        assert!(serde_json::from_value::<WsFillData>(invalid).is_err());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn bounded_history_keeps_complete_iocs_and_rejects_only_unproven_legs() {
    use nautilus_hyperliquid::common::parse::make_fill_trade_id;

    // Test each endpoint independently, including a clean run where saturation
    // alone must flip reports_complete. All padding is older, valid BTC data.
    const CAP: usize = 2_000;
    const TS: u64 = 1_795_000_002_000;
    let cloid = |oid: u64| format!("0x{oid:032x}");
    let order = |oid| {
        make_historical_row(
            oid,
            &cloid(oid),
            "Limit",
            "Ioc",
            true,
            ("0.00500", "0", "48500.0"),
            ("filled", TS),
        )
    };
    let trade = |oid, tid| {
        let mut fill = make_fill_row(oid, tid, "0.00250", "48501.0", TS + tid);
        fill["cloid"] = json!(cloid(oid));
        fill
    };
    for (order_count, fill_count) in [(CAP - 1, CAP - 1), (CAP, 2), (1, CAP), (CAP, CAP)] {
        for damaged in [false, true] {
            let target = 30_000;
            let mut orders = vec![order(target)];
            let mut fills = vec![trade(target, 1), trade(target, 2)];
            if damaged {
                fills.push(trade(target, 1)); // exact repeat, not a third trade
                orders.extend((30_001..=30_004).map(order));
                fills.push(trade(30_001, 3)); // first half fell outside the window
                let mut wrong = trade(30_002, 4);
                wrong["cloid"] = json!(cloid(40_000));
                fills.extend([wrong, trade(30_002, 5)]);
                let mut conflict = trade(30_003, 6);
                conflict["fee"] = json!("0.02");
                fills.extend([trade(30_003, 6), trade(30_003, 7), conflict]);
                // No trades for 30_004. No order or trades for 30_005.
            }
            while orders.len() < order_count {
                let id = 10_000 + orders.len() as u64;
                orders.push(make_historical_row(
                    id,
                    &cloid(id),
                    "Limit",
                    "Gtc",
                    false,
                    ("0.001", "0.001", "47000.0"),
                    ("canceled", TS - id),
                ));
            }
            let n = fills.len();
            while fills.len() < fill_count {
                let id = 20_000 + fills.len() as u64;
                fills.push(make_fill_row(id, id, "0.001", "48000.0", TS - id));
            }
            let url = spawn_reconcile_mock_info_server(
                json!([]),
                Value::Array(orders),
                Value::Array(fills),
                Default::default(),
            )
            .await;
            let client = make_reconcile_exec_client(url);
            let mass = client.generate_mass_status(None).await.unwrap().unwrap();
            assert_eq!(
                mass.reports_complete(),
                !damaged && order_count < CAP && fill_count < CAP
            );
            let reports = mass.order_reports();
            let by_oid = mass.fill_reports();
            let oid = VenueOrderId::new(target.to_string());
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[&oid].price, Some(Price::from("48500.0")));
            assert_eq!(reports[&oid].filled_qty, Quantity::from("0.00500"));
            assert_eq!(by_oid.len(), 1 + fill_count.saturating_sub(n));
            assert_eq!(by_oid[&oid].len(), 2);
            for tid in [1, 2] {
                let id = make_fill_trade_id(
                    &format!("0x{tid:064x}"),
                    target,
                    "48501.0".parse().unwrap(),
                    "0.00250".parse().unwrap(),
                    TS + tid,
                    "0.1".parse().unwrap(),
                );
                let f = by_oid[&oid].iter().find(|f| f.trade_id == id).unwrap();
                assert_eq!(f.ts_event.as_millis(), TS + tid);
                assert_eq!(f.order_side, OrderSide::Sell);
                assert_eq!(f.last_qty, Quantity::from("0.00250"));
                assert_eq!(f.last_px, Price::from("48501.0"));
                assert_eq!(f.commission.as_decimal(), Decimal::new(1, 2));
            }
            for id in 30_001..=30_005 {
                let id = VenueOrderId::new(id.to_string());
                assert!(!reports.contains_key(&id) && !by_oid.contains_key(&id));
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn reduce_only_ioc_filled_with_remainder_clamps_to_fills_in_mass_status_and_order_status() {
    use nautilus_common::messages::execution::GenerateOrderStatusReport;
    use nautilus_model::enums::OrderStatus;

    let oid_limit = 700_000_001_u64;
    let oid_single_row = 700_000_002_u64;
    let cloid_limit = "0x00000000000000000000000000007001";
    let cloid_single = "0x00000000000000000000000000007002";

    let row_limit_open = make_historical_row(
        oid_limit,
        cloid_limit,
        "Limit",
        "Ioc",
        true,
        ("1.0", "1.0", "41625.0"),
        ("open", 1_796_476_500_660),
    );
    let row_limit_filled = make_historical_row(
        oid_limit,
        cloid_limit,
        "Limit",
        "Ioc",
        true,
        ("1.0", "0.02939", "41625.0"),
        ("filled", 1_796_476_500_671),
    );
    let row_single_filled = make_historical_row(
        oid_single_row,
        cloid_single,
        "Stop Market",
        "Ioc",
        true,
        ("1.0", "0.01023", "41625.0"),
        ("filled", 1_796_476_501_000),
    );

    let historical_orders = json!([
        row_limit_open,
        row_limit_filled.clone(),
        row_single_filled.clone(),
    ]);
    let user_fills = json!([
        make_fill_row(oid_limit, 1, "0.00300", "41630.0", 1_796_476_500_665),
        make_fill_row(oid_limit, 2, "0.00443", "41628.0", 1_796_476_500_666),
        make_fill_row(oid_single_row, 3, "0.05471", "41626.0", 1_796_476_500_990),
    ]);
    let mut order_status_by_oid = std::collections::HashMap::new();
    order_status_by_oid.insert(
        oid_limit,
        json!({ "status": "order", "order": row_limit_filled }),
    );
    order_status_by_oid.insert(
        oid_single_row,
        json!({ "status": "order", "order": row_single_filled }),
    );

    let info_url = spawn_reconcile_mock_info_server(
        json!([]),
        historical_orders,
        user_fills,
        order_status_by_oid,
    )
    .await;
    let client = make_reconcile_exec_client(info_url);

    // 1. Mass status clamps both reduce-only remainder-canceled IOC reports to actual fills.
    let mass = client
        .generate_mass_status(None)
        .await
        .expect("mass status must succeed")
        .expect("mass status must be Some");
    let reports = mass.order_reports();

    let limit_rep = reports
        .get(&VenueOrderId::new(oid_limit.to_string()))
        .expect("limit IOC report must be present");
    assert_eq!(limit_rep.order_status, OrderStatus::Canceled);
    assert_eq!(limit_rep.time_in_force, TimeInForce::Ioc);
    assert_eq!(limit_rep.quantity, Quantity::from("1.00000"));
    assert_eq!(limit_rep.filled_qty, Quantity::from("0.00743"));
    assert_eq!(
        limit_rep.cancel_reason.as_deref(),
        Some("Unfilled remainder canceled")
    );
    assert_eq!(limit_rep.price, Some(Price::from("41625.0")));

    let single_rep = reports
        .get(&VenueOrderId::new(oid_single_row.to_string()))
        .expect("single-row IOC report must be present");
    assert_eq!(single_rep.order_status, OrderStatus::Canceled);
    assert_eq!(single_rep.time_in_force, TimeInForce::Ioc);
    assert_eq!(single_rep.quantity, Quantity::from("1.00000"));
    assert_eq!(single_rep.filled_qty, Quantity::from("0.05471"));
    assert!(single_rep.price.is_none());

    // 2. Single-order `orderStatus` lookup preserves `tif: Ioc` and clamps the same way.
    let cmd = GenerateOrderStatusReport::new(
        UUID4::new(),
        UnixNanos::from(1),
        Some(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")),
        None,
        Some(VenueOrderId::new(oid_limit.to_string())),
        None,
        None,
    );
    let queried = client
        .generate_order_status_report(&cmd)
        .await
        .expect("orderStatus lookup must succeed")
        .expect("orderStatus report must be Some");
    assert_eq!(queried.order_status, OrderStatus::Canceled);
    assert_eq!(queried.time_in_force, TimeInForce::Ioc);
    assert_eq!(queried.quantity, Quantity::from("1.00000"));
    assert_eq!(queried.filled_qty, Quantity::from("0.00743"));
    assert!(queried.price.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn clamping_preserves_non_reduce_only_genuine_canceled_and_capped_history_boundaries() {
    use nautilus_model::enums::OrderStatus;

    let oid_non_reduce_ioc = 700_000_101_u64;
    let oid_genuine_gtc_cancel = 700_000_102_u64;
    let oid_genuine_ioc_cancel = 700_000_103_u64;

    let historical_orders = json!([
        // Non-reduce-only IOC marked `filled` with remainder -> MUST NOT clamp.
        make_historical_row(
            oid_non_reduce_ioc,
            "0x00000000000000000000000000007101",
            "Limit",
            "Ioc",
            false,
            ("1.0", "0.02939", "41625.0"),
            ("filled", 1_796_476_510_000),
        ),
        // Genuine non-IOC canceled order (`reduceOnly: true`, `tif: Gtc`, `status: canceled`)
        // with missing fills -> MUST NOT clamp.
        make_historical_row(
            oid_genuine_gtc_cancel,
            "0x00000000000000000000000000007102",
            "Limit",
            "Gtc",
            true,
            ("1.0", "0.50000", "41625.0"),
            ("canceled", 1_796_476_511_000),
        ),
        // Genuine IOC `status: "canceled"` (not venue `filled` with remainder) -> MUST NOT clamp.
        make_historical_row(
            oid_genuine_ioc_cancel,
            "0x00000000000000000000000000007103",
            "Limit",
            "Ioc",
            true,
            ("1.0", "0.50000", "41625.0"),
            ("canceled", 1_796_476_512_000),
        ),
    ]);
    let user_fills = json!([
        make_fill_row(
            oid_non_reduce_ioc,
            101,
            "0.00743",
            "41625.0",
            1_796_476_510_000
        ),
        make_fill_row(
            oid_genuine_gtc_cancel,
            102,
            "0.10000",
            "41625.0",
            1_796_476_511_000
        ),
        make_fill_row(
            oid_genuine_ioc_cancel,
            103,
            "0.10000",
            "41625.0",
            1_796_476_512_000
        ),
    ]);

    let info_url = spawn_reconcile_mock_info_server(
        json!([]),
        historical_orders,
        user_fills,
        std::collections::HashMap::new(),
    )
    .await;
    let client = make_reconcile_exec_client(info_url);
    let mass = client
        .generate_mass_status(None)
        .await
        .expect("mass status must succeed")
        .expect("mass status must be Some");
    let reports = mass.order_reports();

    let non_reduce = reports
        .get(&VenueOrderId::new(oid_non_reduce_ioc.to_string()))
        .expect("non-reduce-only IOC report must exist");
    assert_eq!(non_reduce.order_status, OrderStatus::Canceled);
    assert_eq!(
        non_reduce.filled_qty,
        Quantity::from("0.97061"),
        "non-reduce-only order must NEVER be clamped"
    );

    let gtc_cancel = reports
        .get(&VenueOrderId::new(oid_genuine_gtc_cancel.to_string()))
        .expect("genuine GTC cancel report must exist");
    assert_eq!(gtc_cancel.order_status, OrderStatus::Canceled);
    assert_eq!(
        gtc_cancel.filled_qty,
        Quantity::from("0.50000"),
        "genuine non-IOC canceled order must NEVER be clamped"
    );

    let ioc_cancel = reports
        .get(&VenueOrderId::new(oid_genuine_ioc_cancel.to_string()))
        .expect("genuine IOC cancel report must exist");
    assert_eq!(ioc_cancel.order_status, OrderStatus::Canceled);
    assert_eq!(
        ioc_cancel.filled_qty,
        Quantity::from("0.50000"),
        "genuine status=canceled IOC order must NEVER be clamped"
    );

    // Venue-capped fill history (>= 2000 rows) MUST NOT clamp even for a reduce-only IOC.
    let oid_capped = 700_000_201_u64;
    let capped_historical = json!([make_historical_row(
        oid_capped,
        "0x00000000000000000000000000007201",
        "Limit",
        "Ioc",
        true,
        ("1.0", "0.02939", "41625.0"),
        ("filled", 1_796_476_520_000),
    )]);
    let mut capped_fills = Vec::with_capacity(2_000);
    capped_fills.push(make_fill_row(
        oid_capped,
        900_001,
        "0.00743",
        "41625.0",
        1_796_476_520_000,
    ));
    for i in 1..2_000_u64 {
        capped_fills.push(make_fill_row(
            800_000_000 + i,
            900_001 + i,
            "0.00100",
            "41625.0",
            1_796_476_520_000 + i,
        ));
    }
    let capped_url = spawn_reconcile_mock_info_server(
        json!([]),
        capped_historical,
        Value::Array(capped_fills),
        std::collections::HashMap::new(),
    )
    .await;
    let capped_client = make_reconcile_exec_client(capped_url);
    let capped_mass = capped_client
        .generate_mass_status(None)
        .await
        .expect("capped mass status must succeed")
        .expect("capped mass status must be Some");
    assert!(
        !capped_mass.reports_complete(),
        "capped history must mark mass status incomplete"
    );
    let capped_reports = capped_mass.order_reports();
    let capped_rep = capped_reports
        .get(&VenueOrderId::new(oid_capped.to_string()))
        .expect("capped reduce-only IOC report must exist");
    assert_eq!(
        capped_rep.filled_qty,
        Quantity::from("0.97061"),
        "capped fill history must NEVER clamp reduce-only IOC filled_qty"
    );
}

// Drive real WS decoding, dispatch and cached orders. Delay the second receipt
// across FIFO eviction while the first order already has its fill in the cache.
#[tokio::test(flavor = "current_thread")]
async fn fill_identity_survives_applied_and_in_flight_stream_pressure() {
    use nautilus_common::msgbus::publish_order_event;
    const BURST: usize = 10_002;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = format!("ws://{}", listener.local_addr().unwrap());
    let (send, mut recv) = mpsc::channel::<Vec<Value>>(1);
    let (ids_tx, ids_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut socket = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let mut ids = vec![];
        for oid in 1..=3 {
            let post = next_ws_post(&mut socket).await;
            ids.push(post["request"]["payload"]["action"]["orders"][0]["c"].clone());
            send_post_ok(
                &mut socket,
                &post["id"],
                json!({"type":"order","data":{"statuses":[{"resting":{"oid":oid}}]}}),
            )
            .await;
            let accepted = json!({"channel":"orderUpdates","data":[{
                "order":{"coin":"BTC","side":"A","oid":oid,"cloid":ids.last().unwrap(),
                    "origSz":"11.000","sz":"11.000","limitPx":"49000","timestamp":1700000000000_u64},
                "status":"open","statusTimestamp":1700000000000_u64
            }]});
            socket
                .send(Message::Text(accepted.to_string().into()))
                .await
                .unwrap();
        }
        ids_tx.send(ids).unwrap();
        while let Some(rows) = recv.recv().await {
            let body = json!({"channel":"userEvents","data":{"fills":rows}});
            socket
                .send(Message::Text(body.to_string().into()))
                .await
                .unwrap();
        }
    });
    let mut h = build_connected_harness(ws, spawn_mock_info_server(None).await, 8, 5, true).await;
    let accept = |event: OrderEventAny| {
        h.cache
            .borrow_mut()
            .order_mut(&event.client_order_id())
            .unwrap()
            .apply(event.clone())
            .unwrap();
        publish_order_event("events.order.VELO-MANUAL-001".into(), &event);
    };
    for id in ["ACK", "INFLIGHT", "LOAD"] {
        let order = make_limit_order(id, OrderSide::Sell, "11.000", "49000", false);
        h.cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        h.client
            .submit_order(SubmitOrder::new(
                order.trader_id(),
                None,
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                order.init_event().clone(),
                None,
                None,
                None,
                UUID4::new(),
                UnixNanos::from(1),
                None,
            ))
            .unwrap();
        accept(next_order_event(&mut h.exec_rx).await);
        accept(next_order_event(&mut h.exec_rx).await);
    }
    eprintln!("accepted 3 GTCs");
    let ids = ids_rx.await.unwrap();
    let row = |oid: u64, tid: u64| {
        let mut f = make_fill_row(oid, tid, "0.001", "50000", 1_700_000_000_000 + tid);
        f["cloid"] = ids[oid as usize - 1].clone();
        f
    };
    let pair = [row(1, 1), row(2, 2)];
    send.send(pair.to_vec()).await.unwrap();
    accept(next_order_event(&mut h.exec_rx).await);
    let delayed = next_order_event(&mut h.exec_rx).await;
    // A downstream receipt for every load fill, not just a stream of rejected rows.
    for first in (0..BURST).step_by(250) {
        let end = BURST.min(first + 250);
        send.send((first..end).map(|i| row(3, 3 + i as u64)).collect())
            .await
            .unwrap();
        for _ in first..end {
            let event = next_order_event(&mut h.exec_rx).await;
            assert_eq!(event.client_order_id(), ClientOrderId::from("LOAD"));
            accept(event);
        }
    }
    let mut replay = pair.to_vec();
    for original in pair {
        let mut alias = original.clone();
        alias["sz"] = json!("0.0010");
        let mut conflict = alias.clone();
        conflict["fee"] = json!("0.02");
        replay.push(alias);
        send.send(vec![conflict]).await.unwrap();
    }
    send.send(replay.clone()).await.unwrap();
    send.send(vec![row(3, 20_000)]).await.unwrap();
    eprintln!("applied {BURST} pressure fills before the barrier");
    let fence = next_order_event(&mut h.exec_rx).await;
    assert_eq!(fence.client_order_id(), ClientOrderId::from("LOAD"));
    accept(fence);
    accept(delayed);
    send.send(replay).await.unwrap();
    for (oid, id) in [(1, "ACK"), (2, "INFLIGHT")] {
        eprintln!("split {id}");
        let mut split = row(oid, oid);
        split["startPosition"] = json!("0.099");
        send.send(vec![split]).await.unwrap();
        accept(next_order_event(&mut h.exec_rx).await);
        let order = h
            .cache
            .borrow()
            .try_order_owned(&ClientOrderId::from(id))
            .unwrap();
        assert_eq!(order.filled_qty(), Quantity::from("0.002"));
        assert_eq!(order.trade_ids().len(), 2);
        for (id, start) in order.trade_ids().into_iter().zip(["0.1", "0.099"]) {
            let raw = row(oid, oid);
            assert_eq!(
                *id,
                nautilus_hyperliquid::common::parse::make_fill_trade_id(
                    raw["hash"].as_str().unwrap(),
                    oid,
                    "50000".parse().unwrap(),
                    "0.001".parse().unwrap(),
                    raw["time"].as_u64().unwrap(),
                    start.parse().unwrap()
                )
            );
        }
        assert_ne!(order.trade_ids()[0], order.trade_ids()[1]);
    }
    assert_eq!(
        h.cache
            .borrow()
            .order(&ClientOrderId::from("LOAD"))
            .unwrap()
            .trade_ids()
            .len(),
        BURST + 1
    );
    h.client.disconnect().await.unwrap();
    drop(send);
    server.await.unwrap();
}
