use futures_util::{SinkExt, StreamExt};
use nautilus_hyperliquid::common::parse::bar_type_to_interval;
use nautilus_model::{
    enums::BookAction,
    identifiers::Symbol,
    types::{Currency, Price, Quantity},
};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

use super::*;

const BAR_OPEN_MS: u64 = 1_700_000_040_000;

#[test]
fn every_venue_interval_round_trips_through_native_bar_type() {
    let intervals: Vec<HyperliquidBarInterval> = [
        "1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "8h", "12h", "1d", "3d", "1w", "1M",
    ]
    .into_iter()
    .map(|value| value.parse().unwrap())
    .collect();
    let instrument_id = InstrumentId::from(BTC_PERPETUAL);
    let bars = CANDLE_INTERVALS.map(|interval| candle_bar_type(instrument_id, interval));
    assert!(bars.iter().all(|bar| bar.instrument_id() == instrument_id));
    assert_eq!(
        bars.iter()
            .map(|bar| bar_type_to_interval(bar).unwrap())
            .collect::<Vec<_>>(),
        intervals,
    );
}

#[tokio::test]
async fn snapshot_book_and_on_demand_candle_use_the_same_native_websocket() {
    check_market_socket(HyperliquidBookFeed::L2Book).await;
}

#[tokio::test]
async fn compact_book_reconstructs_updates_and_recovers_a_fresh_snapshot() {
    check_market_socket(HyperliquidBookFeed::L2).await;
}

async fn check_market_socket(book_feed: HyperliquidBookFeed) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let (can_subscribe, await_open) = oneshot::channel();
    let (confirmed_unsubscribe, await_unsubscribe) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        let mut client = accept_async(client).await.unwrap();
        confirm(
            &mut client,
            "subscribe",
            json!({"type":"bbo", "coin":"BTC"}),
        )
        .await;
        confirm(
            &mut client,
            "subscribe",
            json!({"type":"trades", "coin":"BTC"}),
        )
        .await;
        let book_subscription = match book_feed {
            HyperliquidBookFeed::L2Book => json!({"type":"l2Book", "coin":"BTC"}),
            HyperliquidBookFeed::L2 => json!({"type":"l2", "c":"BTC"}),
        };
        confirm(&mut client, "subscribe", book_subscription.clone()).await;
        assert!(
            timeout(Duration::from_millis(100), next_request(&mut client))
                .await
                .is_err()
        );
        can_subscribe.send(()).unwrap();
        let candle_subscription = json!({"type":"candle", "coin":"BTC", "interval":"1m"});
        confirm(&mut client, "subscribe", candle_subscription.clone()).await;

        match book_feed {
            HyperliquidBookFeed::L2Book => {
                send(
                    &mut client,
                    json!({"channel":"l2Book", "data": snapshot("60000.0")}),
                )
                .await;
            }
            HyperliquidBookFeed::L2 => {
                // An update with no baseline must never reach the native strategy.
                send(&mut client, compact_update(0)).await;
                send(
                    &mut client,
                    json!({"channel":"l2", "data":{"s": snapshot("60000.0")}}),
                )
                .await;
                send(&mut client, compact_update(0)).await;
                // An out-of-range removal invalidates the reconstruction.
                send(&mut client, compact_update(9)).await;
                confirm(&mut client, "unsubscribe", book_subscription.clone()).await;
                confirm(&mut client, "subscribe", book_subscription).await;
                send(&mut client, compact_update(0)).await;
                send(
                    &mut client,
                    json!({"channel":"l2", "data":{"s": snapshot("60000.2")}}),
                )
                .await;
            }
        }

        send(
            &mut client,
            json!({"channel":"candle", "data":{
                "t":BAR_OPEN_MS, "T":BAR_OPEN_MS+59_999, "s":"BTC", "i":"1m",
                "o":"60000.0", "c":"60001.0", "h":"60002.0", "l":"59999.0", "v":"0.12345", "n":2
            }}),
        )
        .await;
        confirm(&mut client, "unsubscribe", candle_subscription).await;
        confirmed_unsubscribe.send(()).unwrap();
        while let Some(Ok(message)) = client.next().await {
            if message.is_close() {
                return;
            }
        }
    });

    let instrument = fixture_instrument();
    let bar_type = candle_bar_type(instrument.id(), HyperliquidBarInterval::OneMinute);
    let mut feed = TestnetQuotes::connect_instrument_feeds(
        HyperliquidEnvironment::Testnet,
        &instrument,
        Some(book_feed),
        Some(url),
        None,
    )
    .await
    .unwrap();
    timeout(Duration::from_secs(3), await_open)
        .await
        .unwrap()
        .unwrap();
    feed.subscribe_bars(bar_type).await.unwrap();
    expect_book(&mut feed, "60000.0", "0.12345").await;
    if book_feed == HyperliquidBookFeed::L2 {
        expect_book(&mut feed, "60000.5", "0.23456").await;
        expect_book(&mut feed, "60000.2", "0.12345").await;
    }
    let Some(QuoteEvent::Bar(bar)) = timeout(Duration::from_secs(3), feed.next_event())
        .await
        .unwrap()
    else {
        panic!("expected a closed native candle");
    };
    assert_eq!(bar.bar_type, bar_type);
    assert_eq!(bar.close, Price::from("60001.0"));
    assert_eq!(bar.volume, Quantity::from("0.12345"));
    feed.unsubscribe_bars(bar_type).await.unwrap();
    timeout(Duration::from_secs(3), await_unsubscribe)
        .await
        .unwrap()
        .unwrap();
    feed.disconnect().await.unwrap();
    timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
}

async fn expect_book(feed: &mut TestnetQuotes, bid: &str, size: &str) {
    let Some(QuoteEvent::BookDeltas(deltas)) = timeout(Duration::from_secs(3), feed.next_event())
        .await
        .unwrap()
    else {
        panic!("expected native book deltas from a complete snapshot");
    };
    let [clear, bid_delta, ask_delta] = deltas.deltas.as_slice() else {
        panic!("expected a Clear and exactly two price levels");
    };
    assert_eq!(clear.action, BookAction::Clear);
    assert_eq!(bid_delta.action, BookAction::Add);
    assert_eq!(bid_delta.order.price, Price::from(bid));
    assert_eq!(bid_delta.order.size, Quantity::from(size));
    assert_eq!(ask_delta.action, BookAction::Add);
    assert_eq!(ask_delta.order.price, Price::from("60001.0"));
    assert_eq!(ask_delta.order.size, Quantity::from("0.54321"));
}

async fn confirm(client: &mut WebSocketStream<TcpStream>, method: &str, subscription: Value) {
    let request = timeout(Duration::from_secs(3), next_request(client))
        .await
        .unwrap();
    assert_eq!(
        request,
        json!({"method":method, "subscription":subscription})
    );
    send(
        client,
        json!({"channel":"subscriptionResponse", "data":request}),
    )
    .await;
}

async fn next_request(client: &mut WebSocketStream<TcpStream>) -> Value {
    loop {
        let message = client.next().await.unwrap().unwrap();
        let request: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
        if request["method"] == "ping" {
            send(client, json!({"channel":"pong"})).await;
            continue;
        }
        return request;
    }
}

async fn send(client: &mut WebSocketStream<TcpStream>, value: Value) {
    client
        .send(Message::Text(value.to_string().into()))
        .await
        .unwrap();
}

fn snapshot(bid: &str) -> Value {
    json!({"coin":"BTC", "time":BAR_OPEN_MS, "levels":[
        [{"px":bid, "sz":"0.12345", "n":1}], [{"px":"60001.0", "sz":"0.54321", "n":1}]
    ]})
}

fn compact_update(removed: usize) -> Value {
    json!({"channel":"l2", "data":{"u":{
        "c":"BTC", "t":BAR_OPEN_MS+1, "r":[[removed],[]], "l":[[{"p":"60000.5", "s":"0.23456"}],[]]
    }}})
}

fn fixture_instrument() -> InstrumentAny {
    let instrument = CryptoPerpetual::builder()
        .instrument_id(InstrumentId::from(BTC_PERPETUAL))
        .raw_symbol(Symbol::from("BTC"))
        .base_currency(Currency::BTC())
        .quote_currency(Currency::USDC())
        .settlement_currency(Currency::USDC())
        .is_inverse(false)
        .price_precision(1)
        .size_precision(5)
        .price_increment(Price::from("0.1"))
        .size_increment(Quantity::from("0.00001"))
        .ts_event(0.into())
        .ts_init(0.into())
        .build()
        .unwrap();
    InstrumentAny::CryptoPerpetual(instrument)
}
