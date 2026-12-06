use futures_util::SinkExt;
use nautilus_model::{
    enums::{OrderSide, OrderType, TimeInForce},
    types::{Price, Quantity},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::*;
use crate::hyperliquid::{
    TestnetOrder,
    execution::tests::{mock_execution, next_post},
};

#[tokio::test]
async fn discovers_tradeable_markets_and_quotes_by_the_native_venue_coin() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let spot_meta = json!({
            "tokens": [
                {"name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0x00", "isCanonical": true},
                {"name": "HYPE", "szDecimals": 2, "weiDecimals": 8, "index": 1105, "tokenId": "0x01", "isCanonical": true},
                {"name": "USDH", "szDecimals": 8, "weiDecimals": 8, "index": 5, "tokenId": "0x02", "isCanonical": true},
            ],
            "universe": [{"name": "@1035", "tokens": [1105, 0], "index": 1035, "isCanonical": true}],
        });
        let perp_metas = json!([
            {"universe": [
                {"name": "BTC", "szDecimals": 5, "maxLeverage": 40},
                {"name": "OLD", "szDecimals": 3, "isDelisted": true},
            ]},
            {"universe": [{"name": "test:ABC", "szDecimals": 3, "maxLeverage": 5}], "collateralToken": 5},
        ]);
        let outcomes = json!({"outcomes": [
            {"outcome": 1, "name": "Available market", "description": "", "quoteToken": "USDC"},
            {"outcome": 2, "name": "Expired", "description": "class:priceBinary|expiry:20200101-0000"},
        ]});
        for (request, response) in [
            (json!({"type": "spotMeta"}), spot_meta),
            (json!({"type": "allPerpMetas"}), perp_metas),
            (json!({"type": "outcomeMeta"}), outcomes),
            (
                json!({"type": "l2Book", "coin": "#10"}),
                outcome_book("#10", false),
            ),
        ] {
            serve_info(&listener, request, response).await;
        }
    });

    let mut http = HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, 2, None).unwrap();
    http.set_base_info_url(url.clone());
    let mut raw = HyperliquidRawHttpClient::new(HyperliquidEnvironment::Testnet, 2, None).unwrap();
    raw.set_base_info_url(url);
    let catalog = TestnetMarketCatalog::load_with_clients(&http, &raw)
        .await
        .unwrap();
    assert_eq!(catalog.network(), HyperliquidEnvironment::Testnet);
    assert_eq!(catalog.instruments().len(), 5);
    let signer_cache =
        HyperliquidHttpClient::new(HyperliquidEnvironment::Testnet, 2, None).unwrap();
    for (selector, raw, asset_id) in [
        ("BTC", "BTC", 0),
        ("btc-usd-perp.HYPERLIQUID", "BTC", 0),
        ("hype/usdc", "@1035", 11_035),
        ("@1035", "@1035", 11_035),
        ("test:ABC", "test:ABC", 110_000),
        ("#10", "#10", 100_000_010),
        ("1-NO-OUTCOME", "#11", 100_000_011),
    ] {
        let instrument = catalog.resolve(selector).unwrap();
        assert_eq!(instrument.raw_symbol().as_str(), raw);
        signer_cache.cache_instrument(instrument);
        assert_eq!(
            signer_cache.get_asset_index(instrument.symbol().as_str()),
            Some(asset_id)
        );
    }
    let hip3 = catalog.resolve("test:ABC").unwrap();
    assert_eq!(hip3.settlement_currency().code.as_str(), "USDH");
    assert_eq!(
        hip3.info()
            .unwrap()
            .get_u64(super::super::margin::MAX_LEVERAGE_INFO_KEY),
        Some(5)
    );
    for unavailable in ["#20", "OLD", "HYPE", "BTC.OTHER"] {
        assert_eq!(
            catalog.resolve(unavailable).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    let outcome = catalog.resolve("#10").unwrap();
    let quote = request_quote(&raw, outcome).await.unwrap();
    assert_eq!(quote.instrument_id, outcome.id());
    assert_eq!(quote.bid_price, Price::from("0.41825"));
    assert_eq!(quote.ask_price, Price::from("0.41831"));
    assert_eq!(quote.bid_size, Quantity::from("10"));
    assert_eq!(quote.ask_size, Quantity::from("15"));
    assert_eq!(quote.ts_event.as_u64(), 1_700_000_000_000_000_000);
    for invalid in [outcome_book("#11", false), outcome_book("#10", true)] {
        let book = serde_json::from_value(invalid).unwrap();
        assert!(book_quote(book, outcome).is_err());
    }
    server.await.unwrap();
    assert_execution_routes(&catalog).await;
}

#[tokio::test]
async fn mainnet_market_discovery_fallback_and_quote_use_mainnet() {
    let network = HyperliquidEnvironment::Mainnet;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/info", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for (request, response) in [
            (
                json!({"type": "spotMeta"}),
                json!({"tokens": [], "universe": []}),
            ),
            (json!({"type": "allPerpMetas"}), json!([])),
            (json!({"type": "outcomeMeta"}), json!({"outcomes": []})),
            (
                json!({"type": "meta"}),
                json!({"universe": [{"name": "BTC", "szDecimals": 5, "maxLeverage": 40}]}),
            ),
            (
                json!({"type": "l2Book", "coin": "BTC"}),
                json!({"coin": "BTC", "time": 1_700_000_000_000_u64, "levels": [
                    [{"px": "50000", "sz": "0.9", "n": 1}],
                    [{"px": "50001", "sz": "1", "n": 1}],
                ]}),
            ),
        ] {
            serve_info(&listener, request, response).await;
        }
    });

    let mut http = HyperliquidHttpClient::new(network, 2, None).unwrap();
    http.set_base_info_url(url.clone());
    let mut raw = HyperliquidRawHttpClient::new(network, 2, None).unwrap();
    raw.set_base_info_url(url);
    let catalog = TestnetMarketCatalog::load_with_clients(&http, &raw)
        .await
        .unwrap();
    assert_eq!(catalog.network(), network);
    let btc = catalog.resolve("btc").unwrap();
    let quote = request_quote(&raw, btc).await.unwrap();
    assert_eq!(quote.instrument_id, btc.id());
    assert_eq!(quote.bid_price, Price::from("50000"));
    assert_eq!(quote.ask_price, Price::from("50001"));
    server.await.unwrap();

    assert_eq!(quote_client(network).unwrap().environment(), network);
    let testnet = HyperliquidEnvironment::Testnet;
    assert_eq!(quote_client(testnet).unwrap().environment(), testnet);
}

async fn assert_execution_routes(catalog: &TestnetMarketCatalog) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        for (asset, oid) in [(0, 80), (110_000, 81), (11_035, 82), (100_000_010, 83)] {
            let post = next_post(&mut socket).await;
            let payload = &post["request"]["payload"];
            assert!(payload["signature"]["r"].is_string());
            assert_eq!(payload["action"]["orders"][0]["a"], asset);
            assert_eq!(payload["action"]["orders"][0]["t"]["limit"]["tif"], "Alo");
            let reply = json!({
                "channel":"post", "data":{"id":post["id"],"response":{"type":"action","payload":{
                    "status":"ok", "response":{"type":"order","data":{"statuses":[{"resting":{"oid":oid}}]}}
                }}}
            });
            socket
                .send(Message::Text(reply.to_string().into()))
                .await
                .unwrap();

            let cancel = next_post(&mut socket).await;
            assert_eq!(
                cancel["request"]["payload"]["action"]["cancels"],
                json!([{"a":asset,"o":oid}])
            );
            let reply = json!({
                "channel":"post", "data":{"id":cancel["id"],"response":{"type":"action","payload":{
                    "status":"ok", "response":{"type":"cancel","data":{"statuses":["success"]}}
                }}}
            });
            socket
                .send(Message::Text(reply.to_string().into()))
                .await
                .unwrap();
        }
    });
    let (execution, _events) = mock_execution(url).await;
    for market in catalog.instruments() {
        execution.signer.cache_instrument(market);
    }
    for (symbol, price) in [
        ("BTC", "50000"),
        ("test:ABC", "100"),
        ("@1035", "10"),
        ("#10", "0.5"),
    ] {
        let instrument = catalog.resolve(symbol).unwrap();
        let selected = execution.for_instrument(instrument);
        let report = selected
            .submit_with_identity(
                TestnetOrder {
                    side: OrderSide::Buy,
                    order_type: OrderType::Limit,
                    time_in_force: TimeInForce::Gtc,
                    post_only: true,
                    quantity: Quantity::from("20"),
                    price: Some(Price::from(price)),
                    trigger_price: None,
                    reduce_only: false,
                },
                &selected.new_order_identity().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(report.instrument_id, instrument.id());
        selected
            .cancel(report.venue_order_id.as_str())
            .await
            .unwrap();
    }
    server.await.unwrap();
}

fn outcome_book(coin: &str, one_sided: bool) -> Value {
    let asks = if one_sided {
        json!([])
    } else {
        json!([{"px": "0.41831", "sz": "15", "n": 1}])
    };
    json!({
        "coin": coin,
        "levels": [[{"px": "0.41825", "sz": "10", "n": 1}], asks],
        "time": 1_700_000_000_000_u64,
    })
}

async fn serve_info(listener: &TcpListener, expected: Value, response: Value) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = BufReader::new(stream);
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
        body.len(),
    );
    stream.get_mut().write_all(reply.as_bytes()).await.unwrap();
}
