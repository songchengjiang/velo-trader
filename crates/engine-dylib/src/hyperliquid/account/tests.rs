use nautilus_model::{
    identifiers::{InstrumentId, Symbol},
    instruments::CurrencyPair,
    types::Quantity,
};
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
async fn account_overview_reads_wallet_balances_and_respects_account_mode() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for mode in ["disabled", "unifiedAccount"] {
            serve_info(
                &listener,
                json!({"type": "clearinghouseState", "user": USER}),
                json!({
                    "assetPositions": [],
                    "crossMarginSummary": {
                        "accountValue": "500", "totalNtlPos": "0", "totalRawUsd": "500",
                        "totalMarginUsed": "50"
                    },
                    "withdrawable": "450"
                }),
            )
            .await;
            serve_info(
                &listener,
                json!({"type": "spotClearinghouseState", "user": USER}),
                json!({"balances": [
                    {"coin": "USDC", "token": 0, "total": "75", "hold": "5", "entryNtl": "0"},
                    {"coin": "PURR", "token": 1, "total": "10", "hold": "0", "entryNtl": "5"}
                ]}),
            )
            .await;
            serve_info(
                &listener,
                json!({"type": "userAbstraction", "user": USER}),
                json!(mode),
            )
            .await;
        }
    });
    let (execution, _socket) = mock_account_execution(http_url).await;
    for usdc in [500, 75] {
        let state = execution.account_overview().await.unwrap();
        assert_eq!(state.balances.len(), 2);
        assert!(state.balances.iter().any(|balance| {
            balance.currency == Currency::USDC()
                && balance.total.as_decimal() == Decimal::from(usdc)
        }));
        assert!(state.balances.iter().any(|balance| {
            balance.currency.code.as_str() == "PURR" && balance.total.as_decimal() == Decimal::TEN
        }));
    }
    server.await.unwrap();
}

#[tokio::test]
async fn account_positions_and_open_orders_cover_spot_default_and_cached_builder_dexes() {
    const BUILDER_COIN: &str = "test:XYZ";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for (coin, dex) in [("BTC", None), (BUILDER_COIN, Some("test"))] {
            let mut request = json!({"type": "clearinghouseState", "user": USER});
            if let Some(dex) = dex {
                request["dex"] = json!(dex);
            }
            serve_info(
                &listener,
                request,
                json!({"assetPositions": [{"type": "oneWay", "position": {
                    "coin": coin, "szi": "0.003", "entryPx": "45000",
                    "leverage": {"type": "cross", "value": 7}, "liquidationPx": null,
                    "marginUsed": "20", "unrealizedPnl": "1", "positionValue": "135",
                    "returnOnEquity": "0.01", "cumFunding": {"allTime": "0", "sinceOpen": "0", "sinceChange": "0"}
                }}]}),
            )
            .await;
        }
        serve_info(
            &listener,
            json!({"type": "spotClearinghouseState", "user": USER}),
            json!({"balances": [
                {"coin": "BTC", "token": 1, "total": "0.003", "hold": "0", "entryNtl": "135"}
            ]}),
        )
        .await;
        for (coin, dex, oid) in [("BTC", None, 1), (BUILDER_COIN, Some("test"), 2)] {
            let mut request = json!({"type": "frontendOpenOrders", "user": USER});
            if let Some(dex) = dex {
                request["dex"] = json!(dex);
            }
            let mut orders = vec![history_row(coin, oid, 700, "open")["order"].clone()];
            if dex.is_none() {
                orders.push(history_row("@80", 3, 701, "open")["order"].clone());
            }
            serve_info(&listener, request, json!(orders)).await;
        }
    });
    let (execution, _socket) = mock_account_execution(http_url).await;
    let InstrumentAny::CryptoPerpetual(btc) = execution.instrument() else {
        panic!("expected mock perpetual instrument");
    };
    let mut builder = btc.clone();
    builder.id = InstrumentId::from("test:XYZ-USD-PERP.HYPERLIQUID");
    builder.raw_symbol = Symbol::from(BUILDER_COIN);
    let builder_id = builder.id;
    execution
        .signer
        .cache_instrument(&InstrumentAny::CryptoPerpetual(builder));
    let spot_id = InstrumentId::from("BTC-USDC-SPOT.HYPERLIQUID");
    let spot = CurrencyPair::builder()
        .instrument_id(spot_id)
        .raw_symbol(Symbol::from("@80"))
        .base_currency(Currency::BTC())
        .quote_currency(Currency::USDC())
        .price_precision(1)
        .size_precision(3)
        .price_increment(Price::from("0.1"))
        .size_increment(Quantity::from("0.001"))
        .ts_event(0.into())
        .ts_init(0.into())
        .build()
        .unwrap();
    execution
        .signer
        .cache_instrument(&InstrumentAny::CurrencyPair(spot));

    let positions = execution.account_positions().await.unwrap();
    assert_eq!(
        positions
            .iter()
            .map(|position| position.instrument_id)
            .collect::<Vec<_>>(),
        [btc.id, builder_id, spot_id]
    );
    let orders = execution.account_open_orders().await.unwrap();
    assert_eq!(
        orders
            .iter()
            .map(|order| order.instrument_id)
            .collect::<Vec<_>>(),
        [btc.id, spot_id, builder_id]
    );
    server.await.unwrap();
}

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
async fn order_lookup_retains_known_limit_terms_without_inventing_missing_fields() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut filled = history_row("BTC", 40, 700, "filled");
        filled["order"]["sz"] = json!("0");
        let mut unavailable = history_row("BTC", 41, 700, "filled");
        unavailable["order"].as_object_mut().unwrap().remove("tif");
        for (oid, order) in [
            (40, filled),
            (41, unavailable.clone()),
            (41, unavailable),
            (42, history_row("BTC", 42, 700, "marginCanceled")),
            (43, history_row("BTC", 43, 700, "open")),
        ] {
            serve_info(
                &listener,
                json!({"type": "orderStatus", "user": USER, "oid": oid}),
                json!({"status": "order", "order": order}),
            )
            .await;
        }
    });
    let (execution, _socket) = mock_account_execution(http_url).await;
    let filled = execution.order_status_report("40").await.unwrap().unwrap();
    assert_eq!(filled.order_status, OrderStatus::Filled);
    assert_eq!(filled.price, Some(Price::from("45000")));
    assert_eq!(filled.avg_px, None);
    let missing = execution.order_status_report("41").await.unwrap_err();
    assert!(missing.to_string().contains("tif"));
    let raw = execution
        .order_status_for_recovery("41")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw["status"], "filled");
    assert_eq!(raw["statusTimestamp"], 700);
    let canceled = execution.order_status_report("42").await.unwrap().unwrap();
    assert_eq!(canceled.order_status, OrderStatus::Canceled);
    assert_eq!(canceled.cancel_reason.as_deref(), Some("marginCanceled"));
    let partial = execution.order_status_report("43").await.unwrap().unwrap();
    assert_eq!(partial.order_status, OrderStatus::PartiallyFilled);
    assert_eq!(partial.filled_qty, Quantity::from("0.001"));
    server.await.unwrap();
}

#[tokio::test]
async fn selected_lookup_and_account_recovery_use_different_market_scopes() {
    const CLOID: &str = "0x0000000000000000000000000000002a";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for order_id in [json!(42), json!(CLOID)] {
            serve_info(
                &listener,
                json!({"type": "orderStatus", "user": USER, "oid": order_id}),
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
        .order_status_for_recovery(CLOID)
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
