use futures_util::{SinkExt, StreamExt};
use nautilus_core::params::Params;
use nautilus_hyperliquid::common::consts::ASSET_INDEX_INFO_KEY;
use nautilus_model::{enums::OrderStatus, identifiers::Symbol, types::Currency};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

use super::*;
use crate::hyperliquid::{BTC_PERPETUAL, btc_perpetual_from_meta};
use nautilus_model::identifiers::InstrumentId;

const MOCK_KEY: &str = concat!(
    "00000000000000000000000000000000",
    "00000000000000000000000000000001",
);

#[tokio::test]
async fn startup_timeout_identifies_the_pending_stage() {
    let error = init_step(
        "Hyperliquid testnet execution WebSocket handshake",
        Duration::from_millis(1),
        std::future::pending::<io::Result<()>>(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(error.to_string().contains("execution WebSocket handshake"));
}

#[tokio::test]
async fn signed_testnet_orders_use_the_websocket_and_report_venue_outcomes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let mut orders = Vec::new();
        for statuses in [
            json!([{"filled": {"totalSz": "0.001", "avgPx": "44000.0", "oid": 11}}]),
            json!([{"resting": {"oid": 12}}]),
            json!([{"error": "stop rejected by mock venue"}]),
            json!([]),
        ] {
            let post = next_post(&mut socket).await;
            assert_eq!(post["method"], "post");
            assert_eq!(post["request"]["type"], "action");
            let payload = &post["request"]["payload"];
            assert!(payload["nonce"].as_u64().is_some_and(|nonce| nonce > 0));
            assert!(payload["signature"]["r"].is_string());
            assert!(payload["signature"]["s"].is_string());
            let action = &payload["action"];
            assert_eq!(action["type"], "order");
            assert!(action.get("builder").is_none());
            let single_order = action["orders"].as_array().unwrap();
            assert_eq!(single_order.len(), 1);
            assert_eq!(single_order[0]["a"], 0);
            orders.push(single_order[0].clone());
            let reply = json!({
                "channel": "post",
                "data": {"id": post["id"], "response": {"type": "action", "payload": {
                    "status": "ok", "response": {"type": "order", "data": {"statuses": statuses}}
                }}}
            });
            socket
                .send(Message::Text(reply.to_string().into()))
                .await
                .unwrap();
        }
        orders
    });

    let (execution, _events) = mock_execution(url).await;
    let off_grid = execution.submit(limit_sell("44000.15")).await.unwrap_err();
    assert_eq!(off_grid.code, "invalid_order");
    let quote = QuoteTick::new(
        execution.instrument.id(),
        Price::from("43998.0"),
        Price::from("44000.0"),
        Quantity::from("1.000"),
        Quantity::from("1.000"),
        1.into(),
        2.into(),
    );
    let cap = execution.market_price(&quote, OrderSide::Buy).unwrap();
    let market = execution
        .submit(TestnetOrder {
            side: OrderSide::Buy,
            order_type: OrderType::Market,
            quantity: Quantity::from("0.001"),
            price: Some(cap),
            trigger_price: None,
            reduce_only: false,
        })
        .await
        .unwrap();
    assert_eq!(market.order_status, OrderStatus::Filled);
    assert_eq!(market.venue_order_id.as_str(), "11");

    let limit_identity = execution.new_order_identity().unwrap();
    let limit = execution
        .submit_with_identity(limit_sell("44000.1"), &limit_identity)
        .await
        .unwrap();
    assert_eq!(limit.order_status, OrderStatus::Accepted);
    assert_eq!(limit.venue_order_id.as_str(), "12");
    assert_eq!(limit.client_order_id, Some(limit_identity.client_order_id));
    assert!(limit.reduce_only);

    let rejection = execution
        .submit(TestnetOrder {
            side: OrderSide::Sell,
            order_type: OrderType::StopMarket,
            quantity: Quantity::from("0.001"),
            price: None,
            trigger_price: Some(Price::from("43000.0")),
            reduce_only: true,
        })
        .await
        .unwrap_err();
    assert_eq!(rejection.code, "order_rejected");
    assert!(rejection.message.contains("stop rejected by mock venue"));

    let unknown_identity = execution.new_order_identity().unwrap();
    let unknown = execution
        .submit_with_identity(limit_sell("44001.0"), &unknown_identity)
        .await
        .unwrap_err();
    assert_eq!(unknown.code, "order_outcome_unknown");
    let orders = tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("mock venue did not receive all four orders")
        .unwrap();
    assert_eq!(orders[0]["b"], true);
    assert_eq!(orders[0]["t"]["limit"]["tif"], "Ioc");
    assert_eq!(orders[0]["p"], "44220");
    assert_eq!(orders[1]["b"], false);
    assert_eq!(orders[1]["r"], true);
    assert_eq!(orders[1]["t"]["limit"]["tif"], "Gtc");
    assert_eq!(orders[1]["p"], "44000.1");
    assert_eq!(orders[1]["c"], limit_identity.cloid);
    assert_eq!(orders[2]["t"]["trigger"]["triggerPx"], "43000");
    assert_eq!(orders[2]["t"]["trigger"]["isMarket"], true);
    assert_eq!(orders[3]["c"], unknown_identity.cloid);
    assert!(unknown.message.contains(&unknown_identity.cloid));
}

#[test]
fn standard_perp_metadata_preserves_the_venue_asset_index_and_precision() {
    let http = HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, HTTP_TIMEOUT_SECS, None)
        .unwrap();
    let metadata = serde_json::from_value(json!({
        "universe": [
            {"name": "ETH", "szDecimals": 4},
            {"name": "BTC", "szDecimals": 5},
        ],
    }))
    .unwrap();
    let instrument = btc_perpetual_from_meta(&http, &metadata).unwrap();
    assert_eq!(instrument.id, InstrumentId::from(BTC_PERPETUAL));
    assert_eq!(instrument.size_increment, Quantity::from("0.00001"));
    assert_eq!(instrument.price_increment, Price::from("0.1"));
    http.cache_instrument(&InstrumentAny::CryptoPerpetual(instrument.clone()));
    assert_eq!(http.get_asset_index(instrument.id.symbol.as_str()), Some(1));
}

#[tokio::test]
async fn testnet_cancel_preserves_venue_ids_and_requires_explicit_confirmation() {
    const OID: u64 = 9_007_199_254_740_993;
    const CLOID: &str = "0x00112233445566778899aabbccddeeff";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let mut actions = Vec::new();
        for statuses in [
            json!(["success"]),
            json!(["success"]),
            json!([{"error": "Order was never placed, already canceled, or filled."}]),
            json!([]),
        ] {
            let post = next_post(&mut socket).await;
            assert_eq!(post["method"], "post");
            assert_eq!(post["request"]["type"], "action");
            let request = &post["request"]["payload"];
            assert!(request["nonce"].as_u64().is_some_and(|nonce| nonce > 0));
            assert!(request["signature"]["r"].is_string());
            actions.push(request["action"].clone());

            let reply = json!({
                "channel": "post",
                "data": {"id": post["id"], "response": {"type": "action", "payload": {
                    "status": "ok", "response": {"type": "cancel", "data": {"statuses": statuses}}
                }}}
            });
            socket
                .send(Message::Text(reply.to_string().into()))
                .await
                .unwrap();
        }
        actions
    });

    let (execution, _events) = mock_execution(url).await;
    assert_eq!(
        execution.cancel("0xabc").await.unwrap_err().code,
        "invalid_order_id"
    );
    execution.cancel(&OID.to_string()).await.unwrap();
    execution.cancel(CLOID).await.unwrap();

    let rejected = execution.cancel("12345").await.unwrap_err();
    assert_eq!(rejected.code, "cancel_rejected");
    assert!(rejected.message.contains("already canceled, or filled"));
    assert!(rejected.message.contains("query order 12345"));
    let unknown = execution.cancel("67890").await.unwrap_err();
    assert_eq!(unknown.code, "cancel_outcome_unknown");
    assert!(unknown.message.contains("query order 67890"));

    let actions = tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("mock venue did not receive all four cancellations")
        .unwrap();
    assert_eq!(
        actions[0],
        json!({"type": "cancel", "cancels": [{"a": 0, "o": OID}]})
    );
    assert_eq!(
        actions[1],
        json!({"type": "cancelByCloid", "cancels": [{"asset": 0, "cloid": CLOID}]})
    );
    assert_eq!(actions[2]["cancels"][0]["o"], 12345);
    assert_eq!(actions[3]["cancels"][0]["o"], 67890);
}

async fn next_post(socket: &mut WebSocketStream<TcpStream>) -> Value {
    loop {
        let message = socket.next().await.unwrap().unwrap();
        if let Message::Text(text) = message {
            let request: Value = serde_json::from_str(&text).unwrap();
            if request["method"] == "ping" {
                socket
                    .send(Message::Text(json!({"channel": "pong"}).to_string().into()))
                    .await
                    .unwrap();
            } else {
                return request;
            }
        }
    }
}

async fn mock_execution(url: String) -> (TestnetExecution, TestnetExecutionEvents) {
    let environment = HyperliquidEnvironment::Testnet;
    let secrets = Secrets::from_private_key(MOCK_KEY, None, environment).unwrap();
    let mut signer =
        HyperliquidHttpClient::with_secrets(&secrets, HTTP_TIMEOUT_SECS, None).unwrap();
    let account_id = AccountId::new_checked("HYPERLIQUID-001").unwrap();
    signer.set_account_id(account_id);
    signer.set_normalize_prices(false);
    let account_address = signer.get_account_address().unwrap();
    let instrument = test_instrument();
    signer.cache_instrument(&InstrumentAny::CryptoPerpetual(instrument.clone()));
    let mut socket =
        HyperliquidWebSocketClient::new(Some(url), environment, None, Default::default(), None);
    socket.set_post_timeout(Duration::from_secs(2));
    connect_execution_socket(&mut socket).await.unwrap();
    (
        TestnetExecution {
            signer,
            account_address,
            account_id,
            instrument,
            socket: socket.clone(),
        },
        TestnetExecutionEvents { socket },
    )
}

fn test_instrument() -> CryptoPerpetual {
    CryptoPerpetual::builder()
        .instrument_id(InstrumentId::from(BTC_PERPETUAL))
        .raw_symbol(Symbol::from("BTC"))
        .base_currency(Currency::BTC())
        .quote_currency(Currency::USDC())
        .settlement_currency(Currency::USDC())
        .is_inverse(false)
        .price_precision(1)
        .size_precision(3)
        .price_increment(Price::from("0.1"))
        .size_increment(Quantity::from("0.001"))
        .maybe_info(Some(Params::new(
            [(ASSET_INDEX_INFO_KEY.to_string(), 0.into())].into(),
        )))
        .ts_event(0.into())
        .ts_init(0.into())
        .build()
        .unwrap()
}

fn limit_sell(price: &str) -> TestnetOrder {
    TestnetOrder {
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        quantity: Quantity::from("0.001"),
        price: Some(Price::from(price)),
        trigger_price: None,
        reduce_only: true,
    }
}
