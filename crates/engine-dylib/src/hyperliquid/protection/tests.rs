use futures_util::SinkExt;
use nautilus_model::enums::OrderStatus;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::*;
use crate::hyperliquid::execution::tests::{mock_execution, next_post};

#[tokio::test]
async fn linked_protection_sends_one_signed_position_action_and_preserves_each_outcome() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let mut actions = Vec::new();
        for statuses in [
            json!([{"resting": {"oid": 11}}, {"resting": {"oid": 12}}]),
            json!([{"resting": {"oid": 21}}, {"resting": {"oid": 22}}]),
            json!([{"error": "invalid trigger price"}, {"resting": {"oid": 13}}]),
            json!(["waitingForTrigger"]),
        ] {
            let post = next_post(&mut socket).await;
            assert_eq!(post["method"], "post");
            assert_eq!(post["request"]["type"], "action");
            let payload = &post["request"]["payload"];
            assert!(payload["nonce"].as_u64().is_some_and(|nonce| nonce > 0));
            assert!(payload["signature"]["r"].is_string());
            actions.push(payload["action"].clone());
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
        actions
    });

    let (mut execution, _events) = mock_execution(url).await;
    let new_ids = || std::array::from_fn(|_| execution.new_order_identity().unwrap());
    let quantity = Quantity::from("0.003");
    let long_ids = new_ids();
    let invalid = execution
        .protect(
            OrderSide::Sell,
            quantity,
            Price::from("46200"),
            Price::from("44000"),
            &long_ids,
        )
        .await
        .unwrap_err();
    assert_eq!(invalid.code, "invalid_order");

    let [stop, take] = execution
        .protect(
            OrderSide::Sell,
            quantity,
            Price::from("44000"),
            Price::from("46200"),
            &long_ids,
        )
        .await
        .unwrap();
    let stop = stop.unwrap();
    let take = take.unwrap();
    assert_eq!(stop.client_order_id, Some(long_ids[0].client_order_id));
    assert_eq!(take.client_order_id, Some(long_ids[1].client_order_id));
    assert_eq!(stop.venue_order_id.as_str(), "11");
    assert_eq!(take.venue_order_id.as_str(), "12");
    assert_eq!(stop.order_status, OrderStatus::Accepted);
    assert_eq!(stop.order_type, OrderType::StopMarket);
    assert_eq!(take.order_type, OrderType::MarketIfTouched);
    assert_eq!(stop.trigger_type, Some(TriggerType::MarkPrice));

    let second_ids = new_ids();
    let second_legs = [
        ProtectionSpec {
            kind: ProtectionKind::StopLoss,
            trigger: Price::from("44000"),
            identity: &second_ids[0],
        },
        ProtectionSpec {
            kind: ProtectionKind::TakeProfit,
            trigger: Price::from("46200"),
            identity: &second_ids[1],
        },
    ];
    let second = execution
        .protect_position_legs(OrderSide::Sell, Some(quantity), &second_legs)
        .await
        .unwrap();
    for ((outcome, expected_oid), id) in second.iter().zip(["21", "22"]).zip(&second_ids) {
        let ProtectionOutcome::Confirmed(report) = outcome else {
            panic!("expected a confirmed fixed-size protection order: {outcome:?}");
        };
        assert_eq!(report.venue_order_id.as_str(), expected_oid);
        assert_eq!(report.client_order_id, Some(id.client_order_id));
    }
    for (first, second) in long_ids.iter().zip(&second_ids) {
        assert_ne!(first.cloid, second.cloid);
    }

    let short_ids = new_ids();
    let [stop, take] = execution
        .protect(
            OrderSide::Buy,
            quantity,
            Price::from("46200"),
            Price::from("44000"),
            &short_ids,
        )
        .await
        .unwrap();
    assert_eq!(stop.unwrap_err().code, "order_rejected");
    assert_eq!(take.unwrap().venue_order_id.as_str(), "13");

    let deferred_ids = new_ids();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    execution
        .signer
        .set_base_info_url(format!("http://{}/info", http.local_addr().unwrap()));
    let deferred_cloid = deferred_ids[1].cloid.clone();
    let expected_user = execution.account_address().to_owned();
    let recovery = tokio::spawn(async move {
        let (stream, _) = http.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut body_length = 0;
        loop {
            let mut line = String::new();
            assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some(length) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                body_length = length.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; body_length];
        stream.read_exact(&mut body).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"type": "frontendOpenOrders", "user": expected_user})
        );
        let response = json!([{
            "coin": "BTC", "side": "A", "limitPx": "45969", "sz": "0.0", "origSz": "0.0",
            "timestamp": 1700000000000_u64, "oid": 14, "reduceOnly": true, "triggerPx": "46200",
            "orderType": "Take Profit Market", "cloid": deferred_cloid, "isPositionTpsl": true,
        }])
        .to_string();
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            response.len()
        );
        stream.get_mut().write_all(header.as_bytes()).await.unwrap();
        stream
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
    });
    let dynamic_legs = [
        ProtectionSpec {
            kind: ProtectionKind::StopLoss,
            trigger: Price::from("44000"),
            identity: &deferred_ids[0],
        },
        ProtectionSpec {
            kind: ProtectionKind::TakeProfit,
            trigger: Price::from("46200"),
            identity: &deferred_ids[1],
        },
    ];
    let invalid = execution
        .protect_position_legs(
            OrderSide::Sell,
            Some(Quantity::from("0.000")),
            &dynamic_legs,
        )
        .await
        .unwrap_err();
    assert_eq!(invalid.code, "invalid_order");
    let outcomes = execution
        .protect_position_legs(OrderSide::Sell, None, &dynamic_legs)
        .await
        .unwrap();
    let [
        ProtectionOutcome::Unknown(pending),
        ProtectionOutcome::Confirmed(take),
    ] = outcomes.as_slice()
    else {
        panic!("unexpected dynamic protection outcomes: {outcomes:?}");
    };
    assert_eq!(pending.code, "order_outcome_unknown");
    assert!(pending.message.contains(&deferred_ids[0].cloid));
    assert_eq!(take.venue_order_id.as_str(), "14");
    assert_eq!(take.client_order_id, Some(deferred_ids[1].client_order_id));
    assert_eq!(take.trigger_price, Some(Price::from("46200")));
    assert!(take.quantity.is_zero());
    recovery.await.unwrap();

    let actions = tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    for (index, (orders, ids)) in actions
        .iter()
        .zip([long_ids, second_ids, short_ids, deferred_ids])
        .enumerate()
    {
        assert_eq!(orders["type"], "order");
        assert_eq!(orders["grouping"], "positionTpsl");
        let orders = orders["orders"].as_array().unwrap();
        assert_eq!(orders.len(), 2);
        for (order, id) in orders.iter().zip(ids) {
            assert_eq!(order["a"], 0);
            assert_eq!(order["s"], if index == 3 { "0" } else { "0.003" });
            assert_eq!(order["b"], index == 2);
            assert_eq!(order["r"], true);
            assert_eq!(order["c"], id.cloid);
            assert_eq!(order["t"]["trigger"]["isMarket"], true);
        }
        assert_eq!(orders[0]["t"]["trigger"]["tpsl"], "sl");
        assert_eq!(orders[1]["t"]["trigger"]["tpsl"], "tp");
    }
    assert_eq!(actions[0]["orders"][0]["p"], "43780");
    assert_eq!(
        actions[0]["orders"][0]["t"]["trigger"]["triggerPx"],
        "44000"
    );
    assert_eq!(actions[2]["orders"][0]["p"], "46431");
    assert_eq!(
        actions[2]["orders"][0]["t"]["trigger"]["triggerPx"],
        "46200"
    );
}

#[test]
fn a_group_verdict_cannot_be_attributed_to_an_individual_order() {
    let response = HyperliquidExchangeResponse::Status {
        status: RESPONSE_STATUS_OK.into(),
        response: json!({"type": "order", "data": {"statuses": [{"resting": {"oid": 42}}]}}),
    };
    assert!(correlated_statuses(&response, 2).is_empty());
}

#[tokio::test]
async fn entry_bracket_correlates_stop_and_take_profit_in_request_order() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let mut actions = Vec::new();
        for statuses in [
            json!([{"resting": {"oid": 21}}, "waitingForFill", {"error": "stop rejected"}]),
            json!([{"resting": {"oid": 23}}, "waitingForFill"]),
            json!([{"resting": {"oid": 22}}]),
        ] {
            let post = next_post(&mut socket).await;
            assert_eq!(post["method"], "post");
            assert_eq!(post["request"]["type"], "action");
            let payload = &post["request"]["payload"];
            assert!(payload["signature"]["r"].is_string());
            actions.push(payload["action"].clone());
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
        actions
    });

    let (execution, _events) = mock_execution(url).await;
    let parent = execution.new_order_identity().unwrap();
    let stop = execution.new_order_identity().unwrap();
    let take = execution.new_order_identity().unwrap();
    let alo_parent = execution.new_order_identity().unwrap();
    let alo_stop = execution.new_order_identity().unwrap();
    let pos_take = execution.new_order_identity().unwrap();
    let specs = [
        ProtectionSpec {
            kind: ProtectionKind::StopLoss,
            trigger: Price::from("44000"),
            identity: &stop,
        },
        ProtectionSpec {
            kind: ProtectionKind::TakeProfit,
            trigger: Price::from("46200"),
            identity: &take,
        },
    ];
    let entry = |price| TestnetOrder {
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        post_only: false,
        quantity: Quantity::from("0.003"),
        price: Some(Price::from(price)),
        trigger_price: None,
        reduce_only: false,
    };
    let bad = execution
        .submit_bracket(entry("47000"), &parent, &specs)
        .await
        .unwrap_err();
    assert_eq!(bad.code, "invalid_order");
    let bad = execution
        .submit_bracket(
            TestnetOrder {
                time_in_force: TimeInForce::Ioc,
                ..entry("45000")
            },
            &parent,
            &specs,
        )
        .await
        .unwrap_err();
    assert_eq!(bad.code, "invalid_order");
    let bracket = execution
        .submit_bracket(entry("45000"), &parent, &specs)
        .await
        .unwrap();
    let report = bracket.parent.unwrap();
    assert_eq!(report.client_order_id, Some(parent.client_order_id));
    assert_eq!(report.venue_order_id.as_str(), "21");
    assert!(!report.reduce_only);
    let [
        ProtectionOutcome::Rejected(stop_error),
        ProtectionOutcome::WaitingForFill,
    ] = bracket.legs.as_slice()
    else {
        panic!("unexpected bracket outcomes: {:?}", bracket.legs);
    };
    assert!(stop_error.message.contains(&stop.cloid));
    let bracket = execution
        .submit_bracket(
            TestnetOrder {
                post_only: true,
                ..entry("45000")
            },
            &alo_parent,
            &[ProtectionSpec {
                identity: &alo_stop,
                ..specs[0]
            }],
        )
        .await
        .unwrap();
    let report = bracket.parent.unwrap();
    assert_eq!(report.venue_order_id.as_str(), "23");
    assert_eq!(report.time_in_force, TimeInForce::Gtc);
    assert!(report.post_only);
    assert!(matches!(
        bracket.legs.as_slice(),
        [ProtectionOutcome::WaitingForFill]
    ));

    let single = execution
        .protect_position_legs(
            OrderSide::Sell,
            Some(Quantity::from("0.003")),
            &[ProtectionSpec {
                identity: &pos_take,
                ..specs[1]
            }],
        )
        .await
        .unwrap();
    let [ProtectionOutcome::Confirmed(report)] = single.as_slice() else {
        panic!("unexpected standalone outcome: {single:?}");
    };
    assert_eq!(report.venue_order_id.as_str(), "22");
    assert!(report.reduce_only);

    let actions = tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actions[0]["grouping"], "normalTpsl");
    let orders = actions[0]["orders"].as_array().unwrap();
    assert_eq!(orders.len(), 3);
    assert_eq!(orders[0]["t"]["limit"]["tif"], "Gtc");
    assert_eq!(orders[0]["c"], parent.cloid);
    assert_eq!(orders[0]["b"], true);
    assert_eq!(orders[0]["r"], false);
    for (order, identity, kind) in [(&orders[1], &take, "tp"), (&orders[2], &stop, "sl")] {
        assert_eq!(order["s"], "0.003");
        assert_eq!(order["b"], false);
        assert_eq!(order["r"], true);
        assert_eq!(order["c"], identity.cloid);
        assert_eq!(order["t"]["trigger"]["tpsl"], kind);
    }
    assert_eq!(actions[1]["grouping"], "normalTpsl");
    let orders = actions[1]["orders"].as_array().unwrap();
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0]["t"]["limit"]["tif"], "Alo");
    assert_eq!(orders[0]["c"], alo_parent.cloid);
    assert_eq!(orders[1]["c"], alo_stop.cloid);
    assert_eq!(actions[2]["grouping"], "positionTpsl");
    let orders = actions[2]["orders"].as_array().unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0]["c"], pos_take.cloid);
    assert_eq!(orders[0]["s"], "0.003");
}
