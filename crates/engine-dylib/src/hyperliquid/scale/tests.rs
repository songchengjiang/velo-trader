use futures_util::SinkExt;
use nautilus_model::{enums::OrderStatus, types::Quantity};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::*;
use crate::hyperliquid::execution::tests::{mock_execution, next_post};

#[tokio::test]
async fn scale_posts_one_signed_batch_and_keeps_child_receipts_correlated() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let mut cloids = Vec::new();
        for statuses in [
            json!([{"resting": {"oid": 51}}, {"error": "price rejected"}]),
            json!([{"resting": {"oid": 52}}]),
            json!([{"resting": {"oid": 53}}, {"resting": {"oid": 53}}]),
            json!([{"filled": {"oid": 54, "totalSz": "0.004", "avgPx": "43950"}}, {"other": "unexpected"}]),
        ] {
            let post = next_post(&mut socket).await;
            let payload = &post["request"]["payload"];
            assert_eq!(post["method"], "post");
            assert_eq!(post["request"]["type"], "action");
            assert!(payload["signature"]["r"].is_string());
            let action = &payload["action"];
            assert_eq!(action["type"], "order");
            assert_eq!(action["grouping"], "na");
            let orders = action["orders"].as_array().unwrap();
            assert_eq!(orders.len(), 2);
            for (order, price) in orders.iter().zip(["44000", "44100"]) {
                assert_eq!(order["a"], 0);
                assert_eq!(order["b"], false);
                assert_eq!(order["p"], price);
                assert_eq!(order["s"], "0.004");
                assert_eq!(order["r"], true);
                assert_eq!(order["t"]["limit"]["tif"], "Gtc");
            }
            cloids.push(
                orders
                    .iter()
                    .map(|order| order["c"].as_str().unwrap().to_owned())
                    .collect::<Vec<_>>(),
            );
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
        cloids
    });
    let (execution, _events) = mock_execution(url).await;
    let level = |price| TestnetOrder {
        side: OrderSide::Sell,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        post_only: false,
        quantity: Quantity::from("0.004"),
        price: Some(Price::from(price)),
        trigger_price: None,
        reduce_only: true,
    };
    assert_eq!(
        execution
            .validate_scale(&[level("44000")])
            .unwrap_err()
            .code,
        "invalid_order"
    );
    assert_eq!(
        execution
            .validate_scale(&[level("44000"), level("44100.15")])
            .unwrap_err()
            .code,
        "invalid_order"
    );
    execution
        .validate_scale(&[level("44000"), level("44100.1")])
        .unwrap();

    assert_eq!(
        scale_limit_price(
            execution.instrument(),
            Decimal::new(440001, 1),
            OrderSide::Buy,
        )
        .unwrap(),
        Price::from("44000")
    );
    assert_eq!(
        scale_limit_price(
            execution.instrument(),
            Decimal::new(440001, 1),
            OrderSide::Sell,
        )
        .unwrap(),
        Price::from("44001")
    );

    let mut all_ids = Vec::new();
    for round in 0..4 {
        let orders =
            ["44000", "44100"].map(|price| (level(price), execution.new_order_identity().unwrap()));
        let receipts = execution.submit_scale(&orders).await.unwrap();
        let first = &receipts[0];
        let second = &receipts[1];
        match round {
            0 => {
                let report = first.as_ref().unwrap();
                assert_eq!(report.venue_order_id.as_str(), "51");
                assert_eq!(report.order_status, OrderStatus::Accepted);
                assert_eq!(report.client_order_id, Some(orders[0].1.client_order_id));
                assert!(report.reduce_only);
                let error = second.as_ref().unwrap_err();
                assert_eq!(error.code, "order_rejected");
                assert!(error.message.contains("price rejected"));
            }
            1 | 2 => {
                for ((_, identity), result) in orders.iter().zip(&receipts) {
                    let error = result.as_ref().unwrap_err();
                    assert_eq!(error.code, "order_outcome_unknown");
                    assert!(error.message.contains(&identity.cloid));
                }
            }
            _ => {
                let report = first.as_ref().unwrap();
                assert_eq!(report.order_status, OrderStatus::Filled);
                assert_eq!(report.filled_qty, Quantity::from("0.004"));
                assert_eq!(report.avg_px, Some(Decimal::new(43950, 0)));
                assert_eq!(second.as_ref().unwrap_err().code, "order_outcome_unknown");
            }
        }
        all_ids.push(
            orders
                .into_iter()
                .map(|(_, identity)| identity.cloid)
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(server.await.unwrap(), all_ids);
}
