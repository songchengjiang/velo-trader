use futures_util::SinkExt;
use nautilus_hyperliquid::common::consts::ASSET_INDEX_INFO_KEY;
use nautilus_model::{
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
    identifiers::{Symbol, VenueOrderId},
    instruments::InstrumentAny,
    types::Quantity,
};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::*;
use crate::hyperliquid::execution::tests::{mock_execution, next_post};

const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
const ACCOUNT: &str = "HYPERLIQUID-001";

#[test]
fn snapshot_targets_keep_the_account_and_instrument_scope() {
    let btc = InstrumentId::from(BTC);
    let account = AccountId::new_checked(ACCOUNT).unwrap();
    let first = open_order(account, btc, "9007199254740993");
    let second = open_order(account, btc, "12");
    let duplicate = second.clone();
    let targets = snapshot_targets(vec![first, second, duplicate], account, btc, 7).unwrap();
    assert_eq!(
        targets,
        vec![target(7, 9_007_199_254_740_993), target(7, 12)]
    );

    let unexpected_instrument = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
    let unexpected_account = AccountId::new_checked("HYPERLIQUID-002").unwrap();
    for order in [
        open_order(account, unexpected_instrument, "13"),
        open_order(unexpected_account, btc, "14"),
        open_order(account, btc, "not-a-numeric-id"),
    ] {
        let error = snapshot_targets(vec![order], account, btc, 7).unwrap_err();
        assert_eq!(error.code, "cancel_snapshot_invalid");
    }
}

#[test]
fn batch_outcomes_preserve_item_order_and_explicit_confirmations() {
    let targets = [target(7, 11), target(7, 12), target(7, 13)];
    let reply = decode(json!({"type": "cancel", "data": {"statuses": [
        "success", {"error": "Already filled"}, {"unrecognized": true}
    ]}}));
    let mut results = batch_results(&targets, &reply);
    let confirmed = results.next().unwrap();
    assert_eq!(confirmed.order_id, "11");
    assert!(confirmed.result.is_ok());
    let rejected = results.next().unwrap();
    assert_eq!(rejected.order_id, "12");
    let error = rejected.result.unwrap_err();
    assert_eq!(error.code, "cancel_rejected");
    assert!(error.message.contains("Already filled"));
    let unknown = results.next().unwrap();
    assert_eq!(unknown.order_id, "13");
    assert_eq!(unknown.result.unwrap_err().code, "cancel_outcome_unknown");
    assert!(results.next().is_none());
}

#[test]
fn malformed_or_incomplete_batch_does_not_confirm_any_cancellations() {
    let targets = [target(7, 11), target(7, 12)];
    for invalid in [
        json!({ "type": "cancel", "data": { "statuses": ["success"] } }),
        json!({ "type": "cancel", "data": [] }),
        json!({ "type": "order", "data": { "statuses": ["success", "success"] } }),
    ] {
        let reply = decode(invalid);
        for outcome in batch_results(&targets, &reply) {
            assert_eq!(outcome.result.unwrap_err().code, "cancel_outcome_unknown");
        }
    }
}

#[tokio::test]
async fn position_protection_cancel_requires_all_exact_targets_to_confirm() {
    const LARGE_OID: u64 = 9_007_199_254_740_993;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        for (orders, statuses) in [
            (
                &[LARGE_OID, 12, 13, 14][..],
                json!(["success", "success", "success", "success"]),
            ),
            (
                &[21, 22][..],
                json!(["success", {"error": "Already filled"}]),
            ),
            (&[31, 32][..], json!(["success"])),
        ] {
            let request = next_post(&mut socket).await;
            let payload = &request["request"]["payload"];
            assert!(payload["signature"]["r"].is_string());
            assert_eq!(
                payload["action"],
                json!({"type": "cancel", "cancels":
                    orders.iter().map(|oid| json!({"a": 0, "o": oid})).collect::<Vec<_>>()
                })
            );
            let reply = json!({
                "channel": "post",
                "data": {"id": request["id"], "response": {"type": "action", "payload": {
                    "status": "ok", "response": {"type": "cancel", "data": {"statuses": statuses}}
                }}}
            });
            socket
                .send(Message::Text(reply.to_string().into()))
                .await
                .unwrap();
        }
    });

    let (execution, _events) = mock_execution(url).await;
    execution.cancel_position_protection(&[]).await.unwrap();
    for ids in [&[7; BATCH_LIMIT + 1][..], &[4, 4], &[0]] {
        let error = execution.cancel_position_protection(ids).await.unwrap_err();
        assert_eq!(error.code, "cancel_snapshot_invalid");
    }
    execution
        .cancel_position_protection(&[LARGE_OID, 12, 13, 14])
        .await
        .unwrap();

    let rejected = execution
        .cancel_position_protection(&[21, 22])
        .await
        .unwrap_err();
    assert_eq!(rejected.code, "cancel_rejected");
    assert!(rejected.message.contains("Order 21 canceled"));
    assert!(rejected.message.contains("22 rejected: Already filled"));
    assert!(rejected.message.contains("query orders"));

    let unknown = execution
        .cancel_position_protection(&[31, 32])
        .await
        .unwrap_err();
    assert_eq!(unknown.code, "cancel_outcome_unknown");
    assert!(
        unknown
            .message
            .contains("No definitive cancel result for 31")
    );
    assert!(
        unknown
            .message
            .contains("No definitive cancel result for 32")
    );
    assert!(unknown.message.contains("query orders"));
    server.await.unwrap();
}

#[tokio::test]
async fn cancel_routes_the_numeric_order_id_to_the_selected_market_asset() {
    const OID: u64 = 9_007_199_254_740_993;
    const HIP3_ASSET: AssetId = 110_003;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let request = next_post(&mut socket).await;
        assert_eq!(
            request["request"]["payload"]["action"],
            json!({"type": "cancel", "cancels": [{"a": HIP3_ASSET, "o": OID}]})
        );
        let reply = json!({
            "channel": "post",
            "data": {"id": request["id"], "response": {"type": "action", "payload": {
                "status": "ok", "response": {"type": "cancel", "data": {"statuses": ["success"]}}
            }}}
        });
        socket
            .send(Message::Text(reply.to_string().into()))
            .await
            .unwrap();
    });

    let (execution, _events) = mock_execution(url).await;
    let InstrumentAny::CryptoPerpetual(mut hip3) = execution.instrument().clone() else {
        panic!("expected mock perpetual instrument");
    };
    hip3.id = InstrumentId::from("test:XYZ-USD-PERP.HYPERLIQUID");
    hip3.raw_symbol = Symbol::from("test:XYZ");
    let mut info = hip3.info.as_deref().cloned().unwrap_or_default();
    info.insert(ASSET_INDEX_INFO_KEY.to_owned(), json!(HIP3_ASSET));
    hip3.info = Some(nautilus_core::params::Params::new(info));
    let hip3 = InstrumentAny::CryptoPerpetual(hip3);
    execution.signer.cache_instrument(&hip3);
    execution
        .for_instrument(&hip3)
        .cancel(&OID.to_string())
        .await
        .unwrap();
    server.await.unwrap();
}

fn decode(response: Value) -> CancelReply {
    CancelReply::from(Ok(HyperliquidExchangeResponse::Status {
        status: RESPONSE_STATUS_OK.into(),
        response,
    }))
}

fn target(asset: AssetId, oid: u64) -> HyperliquidExchangeCancelOrderRequest {
    HyperliquidExchangeCancelOrderRequest { asset, oid }
}

fn open_order(account: AccountId, instrument: InstrumentId, oid: &str) -> OrderStatusReport {
    OrderStatusReport::new(
        account,
        instrument,
        None,
        VenueOrderId::new(oid),
        Some(OrderSide::Buy),
        OrderType::Limit,
        TimeInForce::Gtc,
        OrderStatus::Accepted,
        Quantity::from("0.001"),
        Quantity::zero(3),
        1.into(),
        2.into(),
        3.into(),
        None,
    )
}
