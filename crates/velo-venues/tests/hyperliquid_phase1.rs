//! Integration tests for `vendor/nautilus-hyperliquid` and `crates/velo-venues`.
//!
//! Covers:
//! - Transport loopback/redirect/proxy policies.
//! - Shared `ActionWriter` concurrency window across standard orders and adapter actions.
//! - `OrderGate` (`connection` / `recovery` / `opening`) and `SubmitOrderList` gating.
//! - `HyperliquidAdapter` queries, `UpdateLeverage`, `maxLeverage`, `expiresAfter`, and DMS.
//! - `CredentialsStore` environment isolation & secret redaction.

use std::{cell::RefCell, env, num::NonZeroU32, process::Command, rc::Rc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    live::runner::set_exec_event_sender,
    messages::{
        ExecutionEvent,
        execution::{BatchModifyOrders, CancelOrder, ModifyOrder, SubmitOrder, SubmitOrderList},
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
    },
    websocket::client::HyperliquidWebSocketClient,
};
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    accounts::{AccountAny, MarginAccount},
    enums::{AccountType, ContingencyType, OmsType, OrderSide, TimeInForce, TriggerType},
    events::{AccountState, OrderEventAny},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, StrategyId, TraderId,
        VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    orders::{LimitOrder, MarketIfTouchedOrder, Order, OrderAny, OrderList, StopMarketOrder},
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};
use velo_venues::{
    AccountProfile, CredentialsStore, HyperliquidAdapter, HyperliquidLiveOptions,
    MAX_LEVERAGE_INFO_KEY, PARAMS_EXPIRES_AFTER_MS, SimulatedVenueOptions, VenueCredentials,
    VenueEnvironment,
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
const TEST_ACCOUNT_ADDR: &str = "0x1111111111111111111111111111111111111111";

#[tokio::test]
async fn ci_exchange_transports_reject_dns_hosts_before_connecting() {
    if option_env!("VELO_CI_LOOPBACK_ONLY").is_none() {
        return;
    }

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

async fn spawn_mock_info_server(frontend_orders_payload: Option<Value>) -> String {
    spawn_mock_info_server_with_quota(frontend_orders_payload, json!([])).await
}

async fn spawn_mock_info_server_with_quota(
    frontend_orders_payload: Option<Value>,
    quota: Value,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let frontend_orders = frontend_orders_payload.unwrap_or_else(|| json!([]));
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let frontend_orders = frontend_orders.clone();
            let quota = quota.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65536];
                let n = match socket.read(&mut buf).await {
                    Ok(n) if n > 0 => n,
                    _ => return,
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let body = req.split("\r\n\r\n").nth(1).unwrap_or("");
                let parsed: Value = serde_json::from_str(body).unwrap_or_default();
                let resp_json = if parsed.get("action").is_some() {
                    json!({"status": "ok", "response": {"type": "default"}})
                } else {
                    match parsed["type"].as_str().unwrap_or("") {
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
                        "userRateLimit" => {
                            assert_eq!(
                                parsed,
                                json!({"type":"userRateLimit", "user":TEST_ACCOUNT_ADDR})
                            );
                            quota
                        }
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
                        "twapHistory" => {
                            assert_eq!(
                                parsed,
                                json!({"type":"twapHistory", "user":TEST_ACCOUNT_ADDR})
                            );
                            json!([{
                                "twapId":42, "time":1_700_000_000_u64, "status":{"status":"activated"},
                                "state":{"user":TEST_ACCOUNT_ADDR, "coin":"BTC", "side":"A", "sz":"0.012",
                                    "executedSz":"0.0", "executedNtl":"0.0", "reduceOnly":true,
                                    "minutes":5, "randomize":true, "timestamp":1_700_000_000_123_u64}
                            }])
                        }
                        "userTwapSliceFills" => {
                            assert_eq!(
                                parsed,
                                json!({"type":"userTwapSliceFills", "user":TEST_ACCOUNT_ADDR})
                            );
                            json!([{"twapId":42, "fill":{
                                "coin":"BTC","px":"50000","sz":"0.003","side":"A",
                                "time":1_700_000_002_123_u64,"startPosition":"0.012","dir":"Close Long",
                                "closedPnl":"0","hash":"0xabc","oid":900,"crossed":true,"fee":"0.02",
                                "tid":700,"feeToken":"USDC"
                            }}])
                        }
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
                    }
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
    adapter: HyperliquidAdapter,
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
    dms_timeout_secs: Option<u64>,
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

    let exchange_url = http_url.replacen("/info", "/exchange", 1);
    let config = HyperliquidExecutionClientConfig::builder()
        .account_id(account_id)
        .environment(HyperliquidEnvironment::Testnet)
        .private_key(TEST_PRIVATE_KEY.as_str().into())
        .account_address(TEST_ACCOUNT_ADDR.to_string())
        .base_url_http(http_url.clone())
        .base_url_exchange(exchange_url)
        .base_url_ws(ws_url)
        .normalize_prices(false)
        .include_builder_attribution(false)
        .ws_post_timeout_secs(ws_post_timeout_secs)
        .maybe_scheduled_cancel_timeout_secs(dms_timeout_secs)
        .build();

    let gates = HyperliquidExecutionGates::new();
    let handle_slot = HyperliquidExecutionHandleSlot::new();
    let velo = HyperliquidExecutionVeloConfig {
        perp_dex_scope: Default::default(),
        action_limit,
        gates: gates.clone(),
        handle_slot: handle_slot.clone(),
        auto_open_recovery_on_connect: auto_open_recovery,
        default_order_ttl_ms: None,
    };

    let mut client = HyperliquidExecutionClient::new_with_velo(core, config, velo).unwrap();
    client.start().unwrap();
    client.connect().await.unwrap();

    let mut fallback_http =
        HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, 10, None).unwrap();
    fallback_http.set_base_info_url(http_url);

    let adapter = HyperliquidAdapter::from_slots(
        HyperliquidEnvironment::Testnet,
        handle_slot,
        HyperliquidDataHandleSlot::new(),
        Some(gates.clone()),
        HyperliquidDataGates::new(),
        fallback_http,
    );

    TestHarness {
        client,
        adapter,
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
    OrderAny::Limit(LimitOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("VELO-MANUAL-001"),
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        ClientOrderId::from(client_order_id),
        side,
        Quantity::from(qty),
        Price::from(price),
        TimeInForce::Gtc,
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
fn adapter_and_credentials_store_isolate_environments_and_default_dms() {
    assert_eq!(HyperliquidAdapter::venue_id(), *HYPERLIQUID_VENUE);
    assert_eq!(HyperliquidAdapter::default_oms_type(), OmsType::Netting);
    assert_eq!(
        HyperliquidAdapter::default_account_type(),
        AccountType::Margin
    );

    let live_opts = HyperliquidLiveOptions::default();
    assert_eq!(live_opts.scheduled_cancel_timeout_secs, None);

    let sim = HyperliquidAdapter::build_simulated_venue(&SimulatedVenueOptions::default()).unwrap();
    assert_eq!(sim.venue, *HYPERLIQUID_VENUE);
    assert_eq!(sim.oms_type, OmsType::Netting);

    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(
        tmp.path().join(".env"),
        "HYPERLIQUID_TESTNET_PK=test-pk\nHYPERLIQUID_ACCOUNT_ADDRESS=0xtest\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            tmp.path().join(".env"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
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
    assert!(!format!("{alt:?}").contains("alt-pk"));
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
async fn explicit_dms_requires_fresh_ack_even_when_quota_read_fails() {
    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let (finish, done) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut socket = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        tokio::select! {
            _ = done => {},
            _ = next_ws_post(&mut socket) => panic!("unexpected WS action"),
        }
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });
    let mut h = build_connected_harness(ws_url, http_url, 8, 5, true, Some(30)).await;
    timeout(Duration::from_secs(3), async {
        while h.adapter.execution_health().unwrap()["address_quota"]["refresh_failures"] == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let health = h.adapter.execution_health().unwrap();
    assert_eq!(health["dms"]["configured"], true);
    assert_eq!(health["dms"]["armed"], true);
    assert!(health["dms"]["deadline_ms"].is_u64());
    assert!(h.gates.acquire_order_guard(true).is_ok());
    h.gates.mark_disconnected();
    h.gates.mark_connected();
    h.gates.mark_recovery_ready();
    assert!(!h.gates.is_dms_armed());
    assert!(h.gates.acquire_order_guard(true).is_err());
    assert!(h.gates.acquire_order_guard(false).is_ok());
    assert!(h.gates.acquire_cancel_guard().is_ok());
    finish.send(()).unwrap();
    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn liquidation_updates_require_current_connection_and_matching_signed_position() {
    use nautilus_model::{
        enums::{LiquiditySide, OrderType},
        events::OrderFilled,
        identifiers::{PositionId, TradeId},
        position::Position,
    };
    use rust_decimal::Decimal;
    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let (tx, mut rx) = mpsc::channel::<Value>(1);
    let server = tokio::spawn(async move {
        let mut socket = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        // Acknowledge the initial subscriptions until the harness is connected.
        let mut frame = tokio::select! {
            msg = rx.recv() => msg,
            _ = next_ws_post(&mut socket) => panic!("unexpected WS action"),
        };
        while let Some(msg) = frame {
            socket
                .send(Message::Text(msg.to_string().into()))
                .await
                .unwrap();
            frame = rx.recv().await;
        }
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });
    let mut h = build_connected_harness(ws_url, http_url, 8, 5, true, None).await;
    h.gates.opening.bind_account_connection(&h.gates.connection);
    let account = AccountId::from("HYPERLIQUID-001");
    let venue = *HYPERLIQUID_VENUE;
    let inst = btc_perp_instrument();
    let fill = OrderFilled::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("VELO-MANUAL-001"),
        inst.id(),
        ClientOrderId::from("C1"),
        VenueOrderId::from("77"),
        account,
        TradeId::from("T1"),
        OrderSide::Buy,
        OrderType::Limit,
        Quantity::new(1.0, inst.size_precision()),
        Price::new(50000.0, inst.price_precision()),
        inst.quote_currency(),
        LiquiditySide::Maker,
        UUID4::new(),
        UnixNanos::from(1),
        UnixNanos::from(1),
        true,
        Some(PositionId::from("P1")),
        None,
        None,
    );
    h.cache
        .borrow_mut()
        .add_position_without_order(&Position::new(&inst, fill), OmsType::Netting)
        .unwrap();
    let take = || {
        h.gates
            .take_liquidation_snapshot(&h.cache.borrow(), account, venue)
    };
    for (step, size, price) in [
        (1, "1", Some("45000.50")),
        (2, "1", None),
        (3, "-1", Some("52000")),
        (4, "1", Some("45000")),
    ] {
        let frame = json!({"channel":"clearinghouseState", "data":{
            "user":TEST_ACCOUNT_ADDR, "dex":"", "clearinghouseState":{
                "time":step, "withdrawable":"100",
                "crossMarginSummary":{"accountValue":"500","totalNtlPos":"50000",
                    "totalRawUsd":"500","totalMarginUsed":"400"},
                "assetPositions":[{"type":"oneWay","position":{
                    "coin":"BTC","szi":size,"liquidationPx":price,
                    "cumFunding":{"allTime":"0","sinceOpen":"0","sinceChange":"0"},
                    "entryPx":"50000","leverage":{"type":"cross","value":10},
                    "marginUsed":"400","positionValue":"50000","returnOnEquity":"0",
                    "unrealizedPnl":"0"
                }}]
            }
        }});
        tx.send(frame).await.unwrap();
        timeout(Duration::from_secs(2), h.gates.account_activity.notified())
            .await
            .unwrap();
        assert_eq!(
            h.gates
                .take_position_discrepancy(&h.cache.borrow(), account, venue),
            step == 3
        );
        if step == 4 {
            h.gates.mark_disconnected();
            h.gates.mark_connected();
        }
        match step {
            1 => {
                let update = take().unwrap();
                assert_eq!(update.prices[&inst.id()], Decimal::new(450005, 1));
                assert_eq!(update.marks[&inst.id()], Decimal::from(50_000));
                assert_eq!(update.ts_ns, 1_000_000);
            }
            2 => assert_eq!(take().unwrap().prices[&inst.id()], Decimal::ZERO),
            _ => assert!(take().is_none()),
        }
        assert!(take().is_none());
    }
    drop(tx);
    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn exhausted_address_reserves_cancels_and_blocks_open_orders_before_dispatch() {
    use velo_venues::OrderDenial;
    let http_url = spawn_mock_info_server_with_quota(
        None,
        json!({"nRequestsCap":10000,"nRequestsUsed":10000,"nRequestsSurplus":0}),
    )
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut socket = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let post = next_ws_post(&mut socket).await;
        assert_eq!(post["request"]["payload"]["action"]["type"], "cancel");
        send_post_ok(
            &mut socket,
            &post["id"],
            json!({"type":"cancel","data":{"statuses":["success","success"]}}),
        )
        .await;
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });
    let mut h = build_connected_harness(ws_url, http_url, 8, 5, true, None).await;
    timeout(Duration::from_secs(3), async {
        while h.adapter.execution_health().unwrap()["address_quota"]["state"] == "unknown" {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let handle = h.adapter.execution_handle().unwrap();
    assert_eq!(
        h.adapter.execution_health().unwrap()["opening_ready"],
        false
    );
    let order: HyperliquidExchangeAction = serde_json::from_value(json!({
        "type":"order", "grouping":"na",
        "orders":[{"a":0,"b":true,"p":"10000","s":"1","r":false,"t":{"limit":{"tif":"Gtc"}}}]
    }))
    .unwrap();
    assert!(matches!(
        handle.post_extension_action(&order).await,
        Err(HyperliquidHttpError::OrderNotSent(
            OrderDenial::AddressQuota
        ))
    ));
    let cancel = serde_json::from_value(json!({
        "type":"cancel","cancels":[{"a":0,"o":77},{"a":0,"o":78}]
    }))
    .unwrap();
    h.gates.mark_recovering();
    handle.post_extension_action(&cancel).await.unwrap();
    let health = h.adapter.execution_health().unwrap();
    let quota = &health["address_quota"];
    assert_eq!(quota["state"], "reserved");
    assert_eq!(quota["remaining"], 0);
    assert_eq!(quota["cancel_remaining"], 9998);
    assert_eq!(quota["charged"], 2);
    assert_eq!(quota["throttled"], 1);
    assert_eq!(health["recovery"]["ready"], false);
    assert_eq!(health["opening_ready"], false);
    assert_eq!(health["dms"]["configured"], false);
    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn native_twap_honors_pre_send_guard_and_cancels_during_recovery() {
    use velo_venues::{OrderDenial, OrderGate, OrderGuard, VenueTwapRequest};

    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut socket = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let post = next_ws_post(&mut socket).await;
        assert_eq!(
            post["request"]["payload"]["action"],
            json!({"type":"twapOrder", "twap":{"a":0,"b":false,"s":"0.012","r":true,"m":5,"t":true}})
        );
        send_post_ok(
            &mut socket,
            &post["id"],
            json!({
                "type":"twapOrder", "data":{"status":{"running":{"twapId":42}}}
            }),
        )
        .await;
        let cancel = next_ws_post(&mut socket).await;
        assert_eq!(
            cancel["request"]["payload"]["action"],
            json!({"type":"twapCancel","a":0,"t":42})
        );
        send_post_ok(
            &mut socket,
            &cancel["id"],
            json!({
                "type":"twapCancel", "data":{"status":"success"}
            }),
        )
        .await;
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    let mut h = build_connected_harness(ws_url, http_url, 8, 5, true, None).await;
    let btc = btc_perp_instrument();
    let params = VenueTwapRequest {
        side: OrderSide::Sell,
        quantity: "0.012".parse().unwrap(),
        reduce_only: true,
        minutes: 5,
        randomize: true,
    };
    h.gates.opening.close();
    let gate = OrderGate::new(OrderDenial::QuoteStale);
    gate.open(gate.state().generation);
    let expired = OrderGuard::acquire([gate.clone()]).unwrap();
    gate.close();
    let err = h
        .adapter
        .submit_twap(&btc, params, expired)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "risk_price_guard");

    for invalid in [
        VenueTwapRequest {
            minutes: 4,
            ..params
        },
        VenueTwapRequest {
            minutes: 10_081,
            ..params
        },
        VenueTwapRequest {
            quantity: "0.0121".parse().unwrap(),
            ..params
        },
    ] {
        let guard = h.gates.acquire_order_guard(false).unwrap();
        assert_eq!(
            h.adapter
                .submit_twap(&btc, invalid, guard)
                .await
                .unwrap_err()
                .code(),
            "invalid_order"
        );
    }
    let guard = h.gates.acquire_order_guard(false).unwrap();
    let id = h.adapter.submit_twap(&btc, params, guard).await.unwrap();
    assert_eq!(id, 42);
    let rows = h.adapter.query_twap_history().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].twap_id, id);
    assert!(rows[0].is_active() && rows[0].randomize && rows[0].reduce_only);
    assert!(rows[0].executed_quantity.is_zero());
    let progress = h.adapter.query_twap_progress().await.unwrap();
    assert_eq!(
        progress[0].executed_quantity,
        rust_decimal::Decimal::new(3, 3)
    );
    assert_eq!(
        progress[0].executed_notional,
        rust_decimal::Decimal::new(150, 0)
    );
    h.gates.mark_recovering();
    h.adapter.cancel_twap(&btc, id).await.unwrap();
    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn order_gate_denies_recovering_halted_and_forwards_expires_after() {
    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());

    let (cancel_tx, mut cancel_rx) = mpsc::channel::<()>(1);
    let (done_tx, mut done_rx) = mpsc::channel::<()>(1);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();

        // 1. Cancel passes while recovering.
        let first = next_ws_post(&mut socket).await;
        assert_eq!(first["request"]["payload"]["action"]["type"], "cancel");
        send_post_ok(
            &mut socket,
            &first["id"],
            json!({"type": "cancel", "data": {"statuses": ["success"]}}),
        )
        .await;
        let _ = cancel_tx.send(()).await;

        // 2. reduce_only order with explicit expiresAfter passes while halted.
        let second = next_ws_post(&mut socket).await;
        let payload = &second["request"]["payload"];
        assert_eq!(payload["action"]["type"], "order");
        assert_eq!(payload["action"]["orders"][0]["r"], true);
        assert_eq!(payload["expiresAfter"], json!(1_900_000_000_000_u64));
        send_post_ok(
            &mut socket,
            &second["id"],
            json!({"type": "order", "data": {"statuses": [{"resting": {"oid": 77}}]}}),
        )
        .await;
        let _ = done_tx.send(()).await;
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    let mut h = build_connected_harness(ws_url, http_url, 24, 5, false, None).await;

    // Recovering: opening order denied immediately.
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
    assert!(matches!(
        next_order_event(&mut h.exec_rx).await,
        OrderEventAny::Denied(_)
    ));

    // Recovering: OrderList also denied before conversion.
    let sl = OrderAny::StopMarket(StopMarketOrder::new(
        TraderId::from("TRADER-001"),
        StrategyId::from("VELO-MANUAL-001"),
        order1.instrument_id(),
        ClientOrderId::from("OL-SL-1"),
        OrderSide::Sell,
        Quantity::from("0.010"),
        Price::from("44000"),
        TriggerType::MarkPrice,
        TimeInForce::Gtc,
        None,
        true,
        false,
        None,
        None,
        None,
        Some(ContingencyType::Oco),
        Some(OrderListId::from("OL-1")),
        Some(vec![ClientOrderId::from("OL-TP-1")]),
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
        order1.instrument_id(),
        ClientOrderId::from("OL-TP-1"),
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
        Some(OrderListId::from("OL-1")),
        Some(vec![ClientOrderId::from("OL-SL-1")]),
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
        order1.instrument_id(),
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
    h.client
        .submit_order_list(SubmitOrderList::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            list,
            vec![sl.init_event().clone(), tp.init_event().clone()],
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
        OrderEventAny::Denied(_)
    ));
    assert!(matches!(
        next_order_event(&mut h.exec_rx).await,
        OrderEventAny::Denied(_)
    ));

    // Cancel succeeds even while recovering.
    h.client
        .cancel_order(CancelOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            order1.instrument_id(),
            ClientOrderId::from("ORD-CANCEL-1"),
            Some(VenueOrderId::from("12345")),
            UUID4::new(),
            UnixNanos::from(1),
            None,
            None,
        ))
        .unwrap();
    timeout(Duration::from_secs(5), cancel_rx.recv())
        .await
        .expect("timed out waiting for cancel while recovering");

    // Open recovery, close opening (halted): reduce_only order with expiresAfter still succeeds.
    h.gates.mark_recovery_ready();
    h.gates.opening.close();
    let reduce_ord = make_limit_order("ORD-REDUCE-1", OrderSide::Sell, "0.010", "51000", true);
    h.cache
        .borrow_mut()
        .add_order(reduce_ord.clone(), None, None, false)
        .unwrap();
    let params: Params =
        serde_json::from_value(json!({ PARAMS_EXPIRES_AFTER_MS: 1_900_000_000_000_u64 })).unwrap();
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
            Some(params),
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();
    timeout(Duration::from_secs(5), done_rx.recv())
        .await
        .expect("timed out waiting for reduce_only order");

    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn shared_action_window_and_adapter_queries_work_over_single_ws() {
    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());

    let (release_tx, mut release_rx) = mpsc::channel::<()>(1);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();

        let p1 = next_ws_post(&mut socket).await;
        let p2 = next_ws_post(&mut socket).await;

        let premature = timeout(Duration::from_millis(200), next_ws_post(&mut socket)).await;
        assert!(premature.is_err(), "3rd action bypassed 2-slot window");

        let _ = release_rx.recv().await;
        for p in [&p1, &p2] {
            let resp = if p["request"]["payload"]["action"]["type"] == "order" {
                json!({"type": "order", "data": {"statuses": [{"resting": {"oid": 501}}]}})
            } else {
                json!({"type": "default"})
            };
            send_post_ok(&mut socket, &p["id"], resp).await;
        }

        let p3 = next_ws_post(&mut socket).await;
        assert_eq!(p3["request"]["payload"]["action"]["type"], "updateLeverage");
        send_post_ok(&mut socket, &p3["id"], json!({"type": "default"})).await;
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    let mut h = build_connected_harness(ws_url, http_url, 2, 10, true, None).await;
    let btc = btc_perp_instrument();

    // Slot 1: LimitOrder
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

    // Slot 2: set_leverage(10x)
    let ad1 = h.adapter.clone();
    let btc1 = btc.clone();
    let lev1 = tokio::spawn(async move {
        ad1.set_leverage(&btc1, NonZeroU32::new(10).unwrap(), true)
            .await
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    // Slot 3 (queued): set_leverage(12x)
    let ad2 = h.adapter.clone();
    let btc2 = btc.clone();
    let lev2 = tokio::spawn(async move {
        ad2.set_leverage(&btc2, NonZeroU32::new(12).unwrap(), true)
            .await
    });

    release_tx.send(()).await.unwrap();
    lev1.await.unwrap().unwrap();
    lev2.await.unwrap().unwrap();

    // Max leverage check fails locally without touching wire.
    let err = h
        .adapter
        .set_leverage(&btc, NonZeroU32::new(51).unwrap(), true)
        .await
        .unwrap_err();
    assert_eq!(err.code(), "invalid_leverage");

    let active = h.adapter.query_active_asset_data(&btc).await.unwrap();
    assert_eq!(active.leverage, 10);
    assert_eq!(active.mark_price, Some(Price::from("50000")));

    let quote = h.adapter.query_quote(&btc).await.unwrap();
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

        let p1 = next_ws_post(&mut socket).await;
        assert_eq!(p1["request"]["payload"]["action"]["type"], "updateLeverage");
        let _ = ack_rx.recv().await;

        let premature = timeout(Duration::from_millis(200), next_ws_post(&mut socket)).await;
        assert!(premature.is_err(), "2nd action bypassed timed-out slot");

        send_post_ok(&mut socket, &p1["id"], json!({"type": "default"})).await;
        let p2 = next_ws_post(&mut socket).await;
        assert_eq!(p2["request"]["payload"]["action"]["type"], "updateLeverage");
        send_post_ok(&mut socket, &p2["id"], json!({"type": "default"})).await;
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    let mut h = build_connected_harness(ws_url, http_url, 1, 1, true, None).await;
    let btc = btc_perp_instrument();

    let err1 = h
        .adapter
        .set_leverage(&btc, NonZeroU32::new(5).unwrap(), true)
        .await
        .unwrap_err();
    assert_eq!(err1.code(), "margin_update_outcome_unknown");

    let ad2 = h.adapter.clone();
    let btc2 = btc.clone();
    let p2_task = tokio::spawn(async move {
        ad2.set_leverage(&btc2, NonZeroU32::new(6).unwrap(), true)
            .await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    ack_tx.send(()).await.unwrap();
    p2_task.await.unwrap().unwrap();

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
        OrderEventAny::Denied(d) => assert!(d.reason.as_str().contains("disconnected")),
        other => panic!("expected Denied when disconnected, got {other:?}"),
    }
}

#[tokio::test]
async fn batch_modify_orders_dispatches_single_ws_batch_modify_payload_with_expires_after() {
    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());

    let (seen_tx, mut seen_rx) = mpsc::channel::<Value>(2);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();

        let payload = next_ws_post(&mut socket).await;
        seen_tx.send(payload.clone()).await.unwrap();
        send_post_ok(
            &mut socket,
            &payload["id"],
            json!({
                "type": "order",
                "data": {"statuses": [{"resting": {"oid": 701}}, {"resting": {"oid": 702}}]}
            }),
        )
        .await;
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    let mut h = build_connected_harness(ws_url, http_url, 16, 10, true, None).await;
    let btc = btc_perp_instrument();

    let mut ord1 = make_limit_order("ORD-BM-1", OrderSide::Buy, "0.010", "48000", false);
    let mut ord2 = make_limit_order("ORD-BM-2", OrderSide::Sell, "0.020", "52000", false);
    for (ord, oid) in [(&mut ord1, "701"), (&mut ord2, "702")] {
        ord.apply(OrderEventAny::Submitted(
            nautilus_model::events::OrderSubmitted::new(
                TraderId::from("TRADER-001"),
                StrategyId::from("VELO-MANUAL-001"),
                ord.instrument_id(),
                ord.client_order_id(),
                AccountId::from("HYPERLIQUID-001"),
                UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(2),
            ),
        ))
        .unwrap();
        ord.apply(OrderEventAny::Accepted(
            nautilus_model::events::OrderAccepted::new(
                TraderId::from("TRADER-001"),
                StrategyId::from("VELO-MANUAL-001"),
                ord.instrument_id(),
                ord.client_order_id(),
                VenueOrderId::from(oid),
                AccountId::from("HYPERLIQUID-001"),
                UUID4::new(),
                UnixNanos::from(3),
                UnixNanos::from(3),
                false,
            ),
        ))
        .unwrap();
    }

    {
        let mut cache = h.cache.borrow_mut();
        cache.add_order(ord1.clone(), None, None, false).unwrap();
        cache.add_order(ord2.clone(), None, None, false).unwrap();
    }
    let expires_ms = nautilus_core::time::get_atomic_clock_realtime()
        .get_time_ns()
        .as_millis()
        + 5_000;
    let params: Params = serde_json::from_value(serde_json::json!({
        nautilus_hyperliquid::velo::PARAMS_EXPIRES_AFTER_MS: expires_ms,
    }))
    .unwrap();
    let modifies = vec![
        ModifyOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            btc.id(),
            ord1.client_order_id(),
            ord1.venue_order_id(),
            Some(Quantity::from("0.015")),
            Some(Price::from("48100")),
            None,
            UUID4::new(),
            UnixNanos::from(4),
            Some(params.clone()),
            None,
        ),
        ModifyOrder::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            btc.id(),
            ord2.client_order_id(),
            ord2.venue_order_id(),
            None,
            Some(Price::from("51900")),
            None,
            UUID4::new(),
            UnixNanos::from(4),
            Some(params.clone()),
            None,
        ),
    ];
    ExecutionClient::batch_modify_orders(
        &h.client,
        BatchModifyOrders::new(
            TraderId::from("TRADER-001"),
            None,
            StrategyId::from("VELO-MANUAL-001"),
            btc.id(),
            modifies,
            UUID4::new(),
            UnixNanos::from(4),
            Some(params),
            None,
        ),
    )
    .unwrap();

    let posted = timeout(Duration::from_secs(3), seen_rx.recv())
        .await
        .expect("timed out waiting for batchModify WS post")
        .unwrap();
    let action = &posted["request"]["payload"]["action"];
    assert_eq!(action["type"], "batchModify", "{posted}");
    let modifies = action["modifies"].as_array().unwrap();
    assert_eq!(modifies.len(), 2, "{action}");
    assert_eq!(modifies[0]["order"]["p"], "48100", "{modifies:?}");
    assert_eq!(modifies[0]["order"]["s"], "0.015", "{modifies:?}");
    assert_eq!(modifies[1]["order"]["p"], "51900", "{modifies:?}");
    assert_eq!(modifies[1]["order"]["s"], "0.02", "{modifies:?}");
    assert!(
        posted["request"]["payload"]["expiresAfter"]
            .as_u64()
            .is_some(),
        "batchModify must propagate expiresAfter when ttl_ms is set: {posted}"
    );

    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn submit_order_list_native_normal_tpsl_sends_atomic_wire_grouping() {
    use nautilus_model::{
        enums::{ContingencyType, TriggerType},
        identifiers::OrderListId,
        orders::{MarketIfTouchedOrder, OrderList, StopMarketOrder},
    };

    let http_url = spawn_mock_info_server(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());

    let (seen_tx, mut seen_rx) = mpsc::channel::<Value>(2);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();

        let payload = next_ws_post(&mut socket).await;
        seen_tx.send(payload.clone()).await.unwrap();
        send_post_ok(
            &mut socket,
            &payload["id"],
            json!({
                "type": "order",
                "data": {"statuses": [
                    {"resting": {"oid": 801}},
                    {"resting": {"oid": 802}},
                    {"resting": {"oid": 803}},
                ]}
            }),
        )
        .await;
        let cancel = next_ws_post(&mut socket).await;
        seen_tx.send(cancel.clone()).await.unwrap();
        send_post_ok(
            &mut socket,
            &cancel["id"],
            json!({"type": "cancel", "data": {"statuses": ["success"]}}),
        )
        .await;
        let _ = timeout(Duration::from_secs(2), socket.next()).await;
    });

    let mut h = build_connected_harness(ws_url, http_url, 16, 10, true, None).await;
    let btc = btc_perp_instrument();

    let (tid, sid, ol_id) = (
        TraderId::from("TRADER-001"),
        StrategyId::from("VELO-MANUAL-001"),
        OrderListId::from("OL-TPSL-1"),
    );
    let (cid_entry, cid_tp, cid_sl) = (
        ClientOrderId::from("TPSL-ENTRY"),
        ClientOrderId::from("TPSL-TP"),
        ClientOrderId::from("TPSL-SL"),
    );
    let entry = OrderAny::Limit(LimitOrder::new(
        tid,
        sid,
        btc.id(),
        cid_entry,
        OrderSide::Buy,
        Quantity::from("0.01"),
        Price::from("49000"),
        TimeInForce::Gtc,
        None,
        false,
        false,
        false,
        None,
        None,
        None,
        Some(ContingencyType::Oto),
        Some(ol_id),
        Some(vec![cid_tp, cid_sl]),
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1),
    ));
    let tp = OrderAny::MarketIfTouched(MarketIfTouchedOrder::new(
        tid,
        sid,
        btc.id(),
        cid_tp,
        OrderSide::Sell,
        Quantity::from("0.01"),
        Price::from("55000"),
        TriggerType::Default,
        TimeInForce::Gtc,
        None,
        true,
        false,
        None,
        None,
        Some(ContingencyType::Oco),
        Some(ol_id),
        Some(vec![cid_sl]),
        Some(cid_entry),
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1),
    ));
    let sl = OrderAny::StopMarket(StopMarketOrder::new(
        tid,
        sid,
        btc.id(),
        cid_sl,
        OrderSide::Sell,
        Quantity::from("0.01"),
        Price::from("45000"),
        TriggerType::Default,
        TimeInForce::Gtc,
        None,
        true,
        false,
        None,
        None,
        None,
        Some(ContingencyType::Oco),
        Some(ol_id),
        Some(vec![cid_tp]),
        Some(cid_entry),
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::from(1),
    ));
    let list = OrderList::new(
        ol_id,
        btc.id(),
        sid,
        vec![cid_entry, cid_tp, cid_sl],
        UnixNanos::from(1),
    );
    {
        let mut cache = h.cache.borrow_mut();
        for o in [&entry, &tp, &sl] {
            cache.add_order(o.clone(), None, None, false).unwrap();
        }
        cache.add_order_list(list.clone()).unwrap();
    }
    h.client
        .submit_order_list(SubmitOrderList::new(
            tid,
            None,
            sid,
            list,
            vec![
                entry.init_event().clone(),
                tp.init_event().clone(),
                sl.init_event().clone(),
            ],
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ))
        .unwrap();

    let posted = timeout(Duration::from_secs(3), seen_rx.recv())
        .await
        .expect("timed out waiting for native normalTpsl WS post")
        .unwrap();
    let action = &posted["request"]["payload"]["action"];
    assert_eq!(action["type"], "order", "{posted}");
    assert_eq!(
        action["grouping"], "normalTpsl",
        "must submit native normalTpsl atomically: {action}"
    );
    let orders = action["orders"].as_array().unwrap();
    assert_eq!(
        orders.len(),
        3,
        "entry + tp + sl must all be in one atomic normalTpsl batch: {action}"
    );
    assert_eq!(
        orders[0]["r"], false,
        "entry must be non-reduce-only: {orders:?}"
    );
    assert_eq!(
        orders[1]["r"], true,
        "TP child must be reduce-only: {orders:?}"
    );
    assert_eq!(orders[1]["t"]["trigger"]["tpsl"], "tp", "{orders:?}");
    assert_eq!(
        orders[2]["r"], true,
        "SL child must be reduce-only: {orders:?}"
    );
    assert_eq!(orders[2]["t"]["trigger"]["tpsl"], "sl", "{orders:?}");

    h.client
        .cancel_order(CancelOrder::new(
            tid,
            None,
            sid,
            btc.id(),
            cid_entry,
            Some(VenueOrderId::from("801")),
            UUID4::new(),
            UnixNanos::from(2),
            None,
            None,
        ))
        .unwrap();
    let cancel = timeout(Duration::from_secs(3), seen_rx.recv())
        .await
        .expect("timed out waiting for parent cancellation")
        .unwrap();
    let action = &cancel["request"]["payload"]["action"];
    assert_eq!(action["type"], "cancelByCloid", "{cancel}");
    assert_eq!(action["cancels"][0]["cloid"], orders[0]["c"], "{cancel}");
    assert!(
        action.get("f").is_none(),
        "resting normalTpsl parents require a regular cancel: {action}"
    );

    h.client.disconnect().await.unwrap();
    server.await.unwrap();
}
