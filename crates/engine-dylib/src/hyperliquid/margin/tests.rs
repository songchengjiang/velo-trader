use futures_util::SinkExt;
use nautilus_hyperliquid::{common::enums::HyperliquidEnvironment, http::HyperliquidHttpClient};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::*;
use crate::hyperliquid::{
    HTTP_TIMEOUT_SECS, btc_perpetual_from_meta,
    execution::tests::{mock_execution, next_post},
};

#[tokio::test]
async fn margin_and_leverage_use_exact_signed_websocket_updates() {
    let default = json!({"status":"ok", "response":{"type":"default"}});
    let actions = [
        (
            json!({"type":"updateLeverage", "asset":0, "isCross":true, "leverage":7}),
            default.clone(),
        ),
        (
            json!({"type":"updateLeverage", "asset":0, "isCross":false, "leverage":3}),
            default.clone(),
        ),
        (
            json!({"type":"updateIsolatedMargin", "asset":0, "isBuy":true, "ntli":1250000}),
            default.clone(),
        ),
        (
            json!({"type":"updateIsolatedMargin", "asset":0, "isBuy":true, "ntli":-2345678}),
            default,
        ),
        (
            json!({"type":"updateIsolatedMargin", "asset":0, "isBuy":true, "ntli":1}),
            json!({"status":"ok", "response":{"type":"default", "data":{"error":"unexpected"}}}),
        ),
        (
            json!({"type":"updateLeverage", "asset":0, "isCross":true, "leverage":100}),
            json!({"status":"err", "response":"Leverage exceeds the current tier"}),
        ),
    ];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        for (expected, response) in actions {
            let request = next_post(&mut socket).await;
            let payload = &request["request"]["payload"];
            assert_eq!(request["request"]["type"], "action");
            assert!(payload["nonce"].as_u64().is_some_and(|nonce| nonce > 0));
            assert!(payload["signature"]["r"].is_string());
            assert_eq!(payload["action"], expected);
            let reply = json!({
                "channel":"post",
                "data":{"id":request["id"], "response":{"type":"action", "payload":response}}
            });
            socket
                .send(Message::Text(reply.to_string().into()))
                .await
                .unwrap();
        }
    });

    let (execution, _events) = mock_execution(url).await;
    execution
        .set_btc_leverage(NonZeroU32::new(7).unwrap(), true)
        .await
        .unwrap();
    execution
        .set_btc_leverage(NonZeroU32::new(3).unwrap(), false)
        .await
        .unwrap();
    execution
        .adjust_btc_isolated_margin(usdc("1.25"))
        .await
        .unwrap();
    execution
        .adjust_btc_isolated_margin(usdc("-2.345678"))
        .await
        .unwrap();
    let ambiguous = execution
        .adjust_btc_isolated_margin(usdc("0.000001"))
        .await
        .unwrap_err();
    assert_eq!(ambiguous.code, "margin_update_outcome_unknown");
    assert!(ambiguous.message.contains("query leverage"));
    assert!(ambiguous.message.contains("query positions"));
    let rejected = execution
        .set_btc_leverage(NonZeroU32::new(100).unwrap(), true)
        .await
        .unwrap_err();
    assert_eq!(rejected.code, "margin_update_rejected");
    assert!(rejected.message.contains("exceeds the current tier"));
    server.await.unwrap();
}

#[test]
fn native_money_conversion_accepts_only_signed_nonzero_usdc_millionths() {
    assert_eq!(
        isolated_margin_micros(usdc("1.23000000")).unwrap(),
        1_230_000
    );
    assert_eq!(isolated_margin_micros(usdc("-0.000001")).unwrap(), -1);
    for invalid in [
        usdc("0"),
        usdc("1.0000001"),
        usdc("-0.0000001"),
        Money::from_decimal_exact("1".parse().unwrap(), Currency::USD()).unwrap(),
    ] {
        assert_eq!(
            isolated_margin_micros(invalid).unwrap_err().code,
            "invalid_margin_amount"
        );
    }
}

#[test]
fn known_btc_leverage_cap_survives_venue_metadata_conversion() {
    let http = HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, HTTP_TIMEOUT_SECS, None)
        .unwrap();
    let meta = serde_json::from_value(json!({"universe":[
        {"name":"ETH", "szDecimals":4, "maxLeverage":20},
        {"name":"BTC", "szDecimals":5, "maxLeverage":40}
    ]}))
    .unwrap();
    let btc = btc_perpetual_from_meta(&http, &meta).unwrap();
    assert_eq!(
        checked_leverage(&btc, NonZeroU32::new(40).unwrap()).unwrap(),
        40
    );
    assert_eq!(
        checked_leverage(&btc, NonZeroU32::new(41).unwrap())
            .unwrap_err()
            .code,
        "invalid_leverage"
    );

    let meta =
        serde_json::from_value(json!({"universe":[{"name":"BTC", "szDecimals":5}]})).unwrap();
    let btc = btc_perpetual_from_meta(&http, &meta).unwrap();
    assert_eq!(
        checked_leverage(&btc, NonZeroU32::new(41).unwrap()).unwrap(),
        41
    );
}

fn usdc(value: &str) -> Money {
    Money::from_decimal_exact(value.parse().unwrap(), Currency::USDC()).unwrap()
}
