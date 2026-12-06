use nautilus_model::identifiers::{InstrumentId, Symbol};
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{WebSocketStream, accept_async};

use super::*;
use crate::hyperliquid::execution::tests::mock_execution;

pub(super) const USER: &str = "0x0000000000000000000000000000000000abcdef";

#[tokio::test]
async fn history_reads_the_configured_account_and_returns_50_latest_distinct_btc_orders() {
    const OID: u64 = 9_007_199_254_740_993;
    let mut filled = history_row("BTC", OID, 700, "filled");
    filled["order"]["orderType"] = json!("Market");
    filled["order"]["tif"] = json!("FrontendMarket");
    filled["order"]["sz"] = json!("0.0");
    let mut rejected = history_row("BTC", 70, 600, "badTriggerPxRejected");
    rejected["order"]["orderType"] = json!("Stop Market");
    rejected["order"]["triggerPx"] = json!("44000");
    let mut rows = vec![
        history_row("ETH", 71, 900, "rejected"),
        history_row("BTC", OID, 650, "open"),
        rejected,
        filled,
        history_row("BTC", 72, 550, "open"),
        history_row("BTC", 72, 550, "canceled"),
    ];
    rows.extend((1..=60).map(|oid| history_row("BTC", oid, oid, "canceled")));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        serve_info(
            &listener,
            json!({"type": "historicalOrders", "user": USER}),
            json!(rows),
        )
        .await;
    });
    let (execution, _socket) = mock_account_execution(http_url).await;

    let reports = execution.order_history().await.unwrap();
    assert_eq!(reports.len(), RECENT_ORDER_LIMIT);
    assert_eq!(reports[0].venue_order_id.as_str(), OID.to_string());
    assert_eq!(reports[0].order_status, OrderStatus::Filled);
    assert_eq!(reports[0].order_type, OrderType::Market);
    assert_eq!(reports[0].ts_last, UnixNanos::from(700_000_000_u64));
    assert_eq!(reports[1].order_status, OrderStatus::Rejected);
    assert_eq!(reports[1].order_type, OrderType::StopMarket);
    assert_eq!(reports[1].trigger_type, Some(TriggerType::MarkPrice));
    assert_eq!(reports[2].order_status, OrderStatus::Canceled);
    assert_eq!(reports[2].venue_order_id.as_str(), "72");
    assert_eq!(reports.last().unwrap().venue_order_id.as_str(), "14");
    assert!(
        reports
            .iter()
            .all(|report| report.instrument_id == execution.instrument().id())
    );
    server.await.unwrap();
}

#[tokio::test]
async fn open_reports_and_history_preserve_trailing_stop_market_type() {
    let mut history = history_row("BTC", 81, 700, "open");
    history["order"]["orderType"] = json!("Trailing Stop Market");
    history["order"]["triggerPx"] = json!("44000");
    history["order"]["limitPx"] = json!("0");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}/info", listener.local_addr().unwrap());
    let open = history["order"].clone();
    let server = tokio::spawn(async move {
        serve_info(
            &listener,
            json!({"type": "frontendOpenOrders", "user": USER}),
            json!([open]),
        )
        .await;
        serve_info(
            &listener,
            json!({"type": "historicalOrders", "user": USER}),
            json!([history]),
        )
        .await;
    });
    let (execution, _socket) = mock_account_execution(http_url).await;
    for reports in [
        execution.orders().await.unwrap(),
        execution.order_history().await.unwrap(),
    ] {
        assert_eq!(reports.len(), 1);
        let report = &reports[0];
        assert_eq!(report.order_type, OrderType::TrailingStopMarket);
        assert_eq!(report.price, None);
        assert_eq!(report.trigger_price, Some(Price::from("44000")));
        assert_eq!(report.trigger_type, Some(TriggerType::MarkPrice));
    }
    server.await.unwrap();
}

#[tokio::test]
async fn selected_lookup_and_account_recovery_use_different_market_scopes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            serve_info(
                &listener,
                json!({"type": "orderStatus", "user": USER, "oid": 42}),
                json!({"status": "order", "order": history_row("test:XYZ", 42, 700, "filled")}),
            )
            .await;
        }
        serve_info(
            &listener,
            json!({"type": "userFills", "user": USER, "aggregateByTime": false}),
            json!([fill("BTC", 50), fill("test:XYZ", 51), fill("@80", 52)]),
        )
        .await;
    });
    let (execution, _socket) = mock_account_execution(http_url).await;
    let mismatch = execution.order_status("42").await.unwrap_err();
    assert!(
        mismatch
            .to_string()
            .contains("outside the selected instrument")
    );
    let status = execution
        .order_status_for_recovery("42")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status["order"]["coin"], "test:XYZ");

    let InstrumentAny::CryptoPerpetual(btc) = execution.instrument() else {
        panic!("expected mock perpetual instrument");
    };
    let mut hip3 = btc.clone();
    hip3.id = InstrumentId::from("test:XYZ-USD-PERP.HYPERLIQUID");
    hip3.raw_symbol = Symbol::from("test:XYZ");
    let markets = [
        execution.instrument().clone(),
        InstrumentAny::CryptoPerpetual(hip3),
    ];
    let fills = execution
        .account_fills_for_recovery(&markets)
        .await
        .unwrap();
    assert_eq!(fills.len(), 2);
    assert_eq!(fills[0].instrument_id, markets[0].id());
    assert_eq!(fills[1].instrument_id, markets[1].id());
    assert_eq!(fills[1].venue_order_id.as_str(), "51");
    server.await.unwrap();
}

fn fill(coin: &str, time: u64) -> Value {
    json!({
        "coin": coin, "time": time, "oid": time, "tid": time, "side": "B",
        "px": "45000", "sz": "0.003", "startPosition": "0", "dir": "Open Long",
        "closedPnl": "0", "hash": "0x0000000000000000000000000000000000000000000000000000000000000000",
        "crossed": true, "fee": "0.01", "feeToken": "USDC",
    })
}

fn history_row(coin: &str, oid: u64, status_timestamp: u64, status: &str) -> Value {
    json!({
        "order": {
            "coin": coin, "oid": oid, "side": "A", "limitPx": "45000", "triggerPx": "0.0",
            "sz": "0.003", "origSz": "0.004", "timestamp": 1, "tif": "Gtc", "orderType": "Limit",
            "reduceOnly": false, "cloid": null,
        },
        "status": status,
        "statusTimestamp": status_timestamp,
    })
}

pub(super) async fn mock_account_execution(
    http_url: String,
) -> (TestnetExecution, WebSocketStream<TcpStream>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let socket = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        accept_async(stream).await.unwrap()
    });
    let (mut execution, _events) = mock_execution(ws_url).await;
    let socket = socket.await.unwrap();
    execution.account_address = USER.to_string();
    execution.signer.set_base_info_url(http_url);
    (execution, socket)
}

pub(super) async fn serve_info(listener: &TcpListener, expected: Value, response: Value) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = BufReader::<TcpStream>::new(stream);
    let mut request = String::new();
    stream.read_line(&mut request).await.unwrap();
    assert_eq!(request, "POST /info HTTP/1.1\r\n");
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
    assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), expected);

    let body = response.to_string();
    let reply = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.get_mut().write_all(reply.as_bytes()).await.unwrap();
}
