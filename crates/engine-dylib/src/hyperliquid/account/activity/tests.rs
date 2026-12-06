use nautilus_model::identifiers::{InstrumentId, Symbol};
use serde_json::Value;
use tokio::net::TcpListener;

use super::*;
use crate::hyperliquid::account::tests::{USER, mock_account_execution, serve_info};

const PERP: &str = "BTC";
const BUILDER_PERP: &str = "test:XYZ";
const RETIRED: &str = "@79";

#[tokio::test]
async fn history_merges_known_markets_and_prefers_the_terminal_update() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut entries = vec![
            history_row(RETIRED, 900, 1000, "filled"),
            history_row(PERP, 900, 800, "open"),
            history_row(BUILDER_PERP, 900, 900, "open"),
            history_row(PERP, 900, 800, "canceled"),
        ];
        entries.extend((1..=60).map(|oid| history_row(BUILDER_PERP, oid, oid, "canceled")));
        serve_info(
            &listener,
            json!({"type": "historicalOrders", "user": USER}),
            json!(entries),
        )
        .await;
    });
    let (execution, _socket) = mock_account_execution(url).await;
    let markets = market_pair(&execution);
    let orders = execution.account_order_history(&markets).await.unwrap();
    assert_eq!(orders.len(), RECENT_ORDER_LIMIT);
    assert_eq!(orders[0].instrument_id, markets[1].id());
    assert_eq!(orders[0].venue_order_id.as_str(), "900");
    assert_eq!(orders[1].instrument_id, markets[0].id());
    assert_eq!(orders[1].venue_order_id.as_str(), "900");
    assert_eq!(orders[1].order_status, OrderStatus::Canceled);
    assert_eq!(orders.last().unwrap().venue_order_id.as_str(), "13");
    assert!(
        execution
            .account_order_history(&[])
            .await
            .unwrap()
            .is_empty()
    );
    server.await.unwrap();
}

#[tokio::test]
async fn recent_and_time_filtered_fills_sort_across_markets_and_filter_by_time() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        serve_info(
            &listener,
            json!({"type": "userFills", "user": USER, "aggregateByTime": false}),
            json!([fill(PERP, 51), fill(BUILDER_PERP, 52), fill(RETIRED, 53)]),
        )
        .await;
        serve_info(
            &listener,
            json!({"type": "userFillsByTime", "user": USER, "startTime": 10,
                "endTime": 90, "aggregateByTime": false}),
            json!([
                fill(PERP, 9),
                fill(BUILDER_PERP, 90),
                fill(PERP, 10),
                fill(RETIRED, 54),
                fill(BUILDER_PERP, 91)
            ]),
        )
        .await;
    });
    let (execution, _socket) = mock_account_execution(url.clone()).await;
    let markets = market_pair(&execution);
    let recent = execution.account_fills(&markets, None, None).await.unwrap();
    let ranged = execution
        .account_fills_at(&markets, Some(10), Some(90), &url)
        .await
        .unwrap();
    for (fills, [newer, older]) in [(recent, ["52", "51"]), (ranged, ["90", "10"])] {
        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].instrument_id, markets[1].id());
        assert_eq!(fills[0].venue_order_id.as_str(), newer);
        assert_eq!(fills[1].instrument_id, markets[0].id());
        assert_eq!(fills[1].venue_order_id.as_str(), older);
    }
    assert!(
        execution
            .account_fills(&[], None, None)
            .await
            .unwrap()
            .is_empty()
    );
    for (from, to) in [(None, Some(90)), (Some(90), Some(10))] {
        assert!(
            execution
                .account_fills_at(&markets, from, to, &url)
                .await
                .is_err()
        );
    }
    server.await.unwrap();
}

fn market_pair(execution: &TestnetExecution) -> [InstrumentAny; 2] {
    let InstrumentAny::CryptoPerpetual(btc) = execution.instrument() else {
        panic!("expected mock perpetual instrument");
    };
    let mut builder = btc.clone();
    builder.id = InstrumentId::from("test:XYZ-USD-PERP.HYPERLIQUID");
    builder.raw_symbol = Symbol::from(BUILDER_PERP);
    [
        execution.instrument().clone(),
        InstrumentAny::CryptoPerpetual(builder),
    ]
}

fn history_row(coin: &str, oid: u64, status_time: u64, status: &str) -> Value {
    json!({
        "order": {"coin": coin, "side": "B", "limitPx": "45000", "sz": "0.003",
            "oid": oid, "timestamp": 1, "origSz": "0.003", "tif": "Gtc",
            "reduceOnly": false, "orderType": "Limit"},
        "status": status, "statusTimestamp": status_time,
    })
}

fn fill(coin: &str, time: u64) -> Value {
    json!({
        "coin": coin, "time": time, "oid": time, "tid": time, "side": "B",
        "px": "45000", "sz": "0.003", "startPosition": "0", "dir": "Open Long",
        "closedPnl": "0", "hash": "0x0000000000000000000000000000000000000000000000000000000000000000",
        "crossed": true, "fee": "0.01", "feeToken": "USDC",
    })
}
