use nautilus_model::{
    enums::PositionSide,
    types::{Currency, Quantity},
};
use tokio::net::TcpListener;

use super::*;
use crate::hyperliquid::account::tests::{USER, mock_account_execution, serve_info};

#[tokio::test]
async fn margin_settings_validate_account_leverage_and_cross_or_isolated_mode() {
    let success = active_asset("cross", 7);
    let mut wrong_coin = success.clone();
    wrong_coin["coin"] = json!("ETH");
    let mut wrong_user = success.clone();
    wrong_user["user"] = json!("0x0000000000000000000000000000000000000001");
    let responses = [
        success,
        active_asset("isolated", 15),
        wrong_coin,
        wrong_user,
        active_asset("cross", 0),
        active_asset("unsupported_mode", 7),
    ];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for response in responses {
            serve_info(&listener, active_asset_request(), response).await;
        }
    });
    for (expected_leverage, expected_cross) in [(7, true), (15, false)] {
        let (leverage, cross) = btc_margin_settings_at(&url, USER, "BTC").await.unwrap();
        assert_eq!(leverage.get(), expected_leverage);
        assert_eq!(cross, expected_cross);
    }
    for expected in [
        "did not match",
        "did not match",
        "zero leverage",
        "unknown leverage mode",
    ] {
        let error = btc_margin_settings_at(&url, USER, "BTC").await.unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
    server.await.unwrap();
}

#[tokio::test]
async fn perpetual_trade_capacity_uses_the_requested_side_of_the_verified_venue_snapshot() {
    let mut capacity = active_asset("isolated", 7);
    capacity["maxTradeSzs"] = json!(["0.01234", "0.00456"]);
    let mut wrong_user = capacity.clone();
    wrong_user["user"] = json!("0x0000000000000000000000000000000000000001");
    let mut wrong_coin = capacity.clone();
    wrong_coin["coin"] = json!("ETH");
    let mut negative = capacity.clone();
    negative["maxTradeSzs"] = json!(["-0.001", "0.00456"]);
    let mut missing = capacity.clone();
    missing.as_object_mut().unwrap().remove("maxTradeSzs");
    let responses = [
        capacity.clone(),
        capacity,
        active_asset("cross", 7),
        wrong_user,
        wrong_coin,
        negative,
        missing,
    ];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for response in responses {
            serve_info(&listener, active_asset_request(), response).await;
        }
    });
    let (execution, _socket) = mock_account_execution(url).await;
    for (side, expected) in [
        (OrderSide::Buy, Decimal::new(1234, 5)),
        (OrderSide::Sell, Decimal::new(456, 5)),
        (OrderSide::Buy, Decimal::ZERO),
    ] {
        assert_eq!(execution.perp_trade_capacity(side).await.unwrap(), expected);
    }
    for expected in [
        "did not match",
        "did not match",
        "negative maximum trade size",
        "maxTradeSzs",
    ] {
        let error = execution
            .perp_trade_capacity(OrderSide::Sell)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
    server.await.unwrap();
}

#[tokio::test]
async fn time_filtered_fills_use_the_venue_range_without_aggregating_and_keep_latest_btc_rows() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut rows = vec![fill("ETH", 90), fill("BTC", 6), fill("BTC", 101)];
        rows.extend((7..=98).map(|time| fill("BTC", time)));
        serve_info(
            &listener,
            json!({"type": "userFillsByTime", "user": USER, "startTime": 7, "endTime": 100, "aggregateByTime": false}),
            json!(rows),
        ).await;
        serve_info(
            &listener,
            json!({"type": "userFillsByTime", "user": USER, "startTime": 98, "aggregateByTime": false}),
            json!([fill("BTC", 98)]),
        ).await;
    });
    let (execution, _socket) = mock_account_execution(url.clone()).await;
    assert!(
        execution
            .fills_by_time_at(&url, 101, Some(100))
            .await
            .is_err()
    );
    let rows = execution
        .fills_by_time_at(&url, 7, Some(100))
        .await
        .unwrap();
    assert_eq!(rows.len(), RECENT_FILL_LIMIT);
    assert_eq!(rows[0].venue_order_id.as_str(), "98");
    assert_eq!(rows[0].ts_event.as_u64(), 98_000_000);
    assert_eq!(rows.last().unwrap().venue_order_id.as_str(), "49");
    let rows = execution.fills_by_time_at(&url, 98, None).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].venue_order_id.as_str(), "98");
    server.await.unwrap();
}

#[tokio::test]
async fn funding_history_keeps_signed_btc_payments_and_defaults_to_seven_days() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let end = DEFAULT_FUNDING_LOOKBACK_MS + 100;
        let mut rows = vec![
            funding("ETH", end, "100", "0.02"),
            funding("BTC", end + 1, "99", "0.02"),
        ];
        rows.extend((101..=160).map(|time| funding("BTC", time, " -0.000003", "0.02")));
        rows.push(funding("BTC", end, "0.000004", "-0.015"));
        serve_info(
            &listener,
            json!({"type": "userFunding", "user": USER, "startTime": 100, "endTime": end}),
            json!(rows),
        )
        .await;
    });
    let (execution, _socket) = mock_account_execution(url.clone()).await;
    let end = DEFAULT_FUNDING_LOOKBACK_MS + 100;
    let payments = execution
        .funding_history_at(&url, None, Some(end))
        .await
        .unwrap();
    assert_eq!(payments.len(), RECENT_FUNDING_LIMIT);
    assert_eq!(payments[0].ts_ms, end);
    assert_eq!(payments[0].amount.currency, Currency::USDC());
    assert_eq!(payments[0].amount.as_decimal(), Decimal::new(4, 6));
    assert_eq!(payments[0].funding_rate, Decimal::new(625, 8));
    assert_eq!(payments[0].position_size, Decimal::new(-15, 3));
    assert_eq!(payments[1].amount.as_decimal(), Decimal::new(-3, 6));
    assert_eq!(payments.last().unwrap().ts_ms, 112);
    server.await.unwrap();
}

#[tokio::test]
async fn position_details_use_the_venue_mark_and_preserve_the_snapshot_when_it_is_unavailable() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let snapshot = json!({"assetPositions": [
            {"type": "oneWay", "position": {"coin": "ETH"}},
            {"type": "oneWay", "position": {
                "coin": "BTC", "szi": "-0.003", "entryPx": "93500",
                "leverage": {"type": "isolated", "value": 7}, "liquidationPx": "105500.35",
                "marginUsed": "40.036514", "unrealizedPnl": "-0.2514", "positionValue": "280.2486",
                "returnOnEquity": "-0.00628", "cumFunding": {"allTime": "0", "sinceOpen": "0", "sinceChange": "0"}
            }},
        ]});
        let mut missing_mark = active_asset("isolated", 7);
        missing_mark.as_object_mut().unwrap().remove("markPx");
        for mark in [active_asset("isolated", 7), missing_mark] {
            serve_info(
                &listener,
                json!({"type": "clearinghouseState", "user": USER}),
                snapshot.clone(),
            )
            .await;
            serve_info(&listener, active_asset_request(), mark).await;
        }
        serve_info(
            &listener,
            json!({"type": "clearinghouseState", "user": USER}),
            json!({"assetPositions": []}),
        )
        .await;
    });
    let (execution, _socket) = mock_account_execution(url.clone()).await;
    for expected_mark in [Some(Price::from("93416.2")), None] {
        let details = execution.position_details_at(&url).await.unwrap();
        let [detail] = details.as_slice() else {
            panic!("expected one BTC position");
        };
        assert_eq!(detail.position.position_side, PositionSide::Short);
        assert_eq!(detail.position.quantity, Quantity::from("0.003"));
        assert_eq!(
            detail.position.liquidation_price,
            Some(Decimal::new(10_550_035, 2))
        );
        assert_eq!(detail.leverage.unwrap().get(), 7);
        assert_eq!(detail.is_cross, Some(false));
        assert_eq!(detail.mark_price, expected_mark);
        assert_eq!(
            detail.margin_used.unwrap().as_decimal(),
            Decimal::new(40_036_514, 6)
        );
        assert_eq!(
            detail.unrealized_pnl.unwrap().as_decimal(),
            Decimal::new(-2514, 4)
        );
    }
    assert!(
        execution
            .position_details_at("invalid mark endpoint")
            .await
            .unwrap()
            .is_empty()
    );
    server.await.unwrap();
}

fn active_asset(mode: &str, value: u32) -> Value {
    json!({
        "user": USER.to_uppercase(), "coin": "BTC", "leverage": {"type": mode, "value": value},
        "maxTradeSzs": ["0", "0"], "availableToTrade": ["0", "0"], "markPx": "93416.2",
    })
}

fn active_asset_request() -> Value {
    json!({"type": "activeAssetData", "user": USER, "coin": "BTC"})
}

fn fill(coin: &str, time: u64) -> Value {
    json!({
        "coin": coin, "time": time, "oid": time, "tid": time, "side": "B",
        "px": "45000", "sz": "0.003", "startPosition": "0", "dir": "Open Long",
        "closedPnl": "0", "hash": "0x0000000000000000000000000000000000000000000000000000000000000000",
        "crossed": true, "fee": "0.01", "feeToken": "USDC",
    })
}

fn funding(coin: &str, time: u64, amount: &str, position: &str) -> Value {
    json!({
        "time": time,
        "delta": {"type": "funding", "coin": coin, "usdc": amount, "szi": position, "fundingRate": "0.00000625"},
    })
}
