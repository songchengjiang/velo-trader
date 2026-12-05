use futures_util::{SinkExt, StreamExt};
use nautilus_core::params::Params;
use nautilus_hyperliquid::common::consts::ASSET_INDEX_INFO_KEY;
use nautilus_model::{enums::OrderStatus, identifiers::Symbol, types::Currency};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::*;

const MOCK_KEY: &str = concat!(
    "00000000000000000000000000000000",
    "00000000000000000000000000000001",
);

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
            let post = loop {
                let message = socket.next().await.unwrap().unwrap();
                if let Message::Text(text) = message {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    if request["method"] == "ping" {
                        socket
                            .send(Message::Text(json!({"channel": "pong"}).to_string().into()))
                            .await
                            .unwrap();
                    } else {
                        break request;
                    }
                }
            };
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

    let execution = mock_execution(url).await;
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

    let limit = execution.submit(limit_sell("44000.1")).await.unwrap();
    assert_eq!(limit.order_status, OrderStatus::Accepted);
    assert_eq!(limit.venue_order_id.as_str(), "12");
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

    let unknown = execution.submit(limit_sell("44001.0")).await.unwrap_err();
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
    assert_eq!(orders[2]["t"]["trigger"]["triggerPx"], "43000");
    assert_eq!(orders[2]["t"]["trigger"]["isMarket"], true);
    assert!(unknown.message.contains(orders[3]["c"].as_str().unwrap()));
}

async fn mock_execution(url: String) -> TestnetExecution {
    let environment = HyperliquidEnvironment::Testnet;
    let secrets = Secrets::from_private_key(MOCK_KEY, None, environment).unwrap();
    let mut signer =
        HyperliquidHttpClient::with_secrets(&secrets, HTTP_TIMEOUT_SECS, None).unwrap();
    signer.set_account_id(AccountId::new_checked("HYPERLIQUID-001").unwrap());
    signer.set_normalize_prices(false);
    let account_address = signer.get_account_address().unwrap();
    let instrument = CryptoPerpetual::builder()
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
        .unwrap();
    signer.cache_instrument(&InstrumentAny::CryptoPerpetual(instrument.clone()));
    let mut socket =
        HyperliquidWebSocketClient::new(Some(url), environment, None, Default::default(), None);
    socket.set_post_timeout(Duration::from_secs(2));
    socket.connect().await.unwrap();
    TestnetExecution {
        signer,
        account_address,
        instrument,
        socket,
    }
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
