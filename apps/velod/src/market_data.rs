use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use engine_dylib::hyperliquid::{HyperliquidEnvironment, QuoteEvent, TestnetQuotes};
use nautilus_model::{
    data::{QuoteTick, TradeTick},
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{Instant, MissedTickBehavior, interval, sleep, timeout},
};

use crate::reporting::{MarketStatus, Report, Reports};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_DELAY: Duration = Duration::from_secs(5);
const MAX_QUOTE_AGE: Duration = Duration::from_secs(30);
const REST_QUOTE_MAX_AGE: Duration = Duration::from_secs(1);
const MAX_REST_QUOTES: usize = 128;

pub type MarketData = watch::Receiver<Option<Snapshot>>;

pub struct MarketFeed {
    pub latest: MarketData,
    pub strategy_events: Arc<StrategyMarketSource>,
}

pub struct MarketPublisher {
    latest: watch::Sender<Option<Snapshot>>,
    strategy_events: Arc<StrategyMarketSource>,
}

#[derive(Clone)]
pub(crate) struct MarketQuotes {
    default: Option<MarketData>,
    feeds: Arc<StrategyFeeds>,
}

impl MarketQuotes {
    pub(crate) fn new(default: Option<MarketData>) -> Self {
        Self {
            default,
            feeds: Arc::default(),
        }
    }

    pub(crate) fn feeds(&self) -> Arc<StrategyFeeds> {
        Arc::clone(&self.feeds)
    }

    pub(crate) fn fresh(
        &self,
        network: HyperliquidEnvironment,
        id: InstrumentId,
    ) -> Option<QuoteTick> {
        self.default
            .as_ref()
            .and_then(|latest| {
                latest
                    .borrow()
                    .as_ref()
                    .and_then(Snapshot::fresh)
                    .filter(|quote| quote.instrument_id == id)
            })
            .or_else(|| self.feeds.fresh(network, id))
    }

    pub(crate) fn remember_rest(&self, network: HyperliquidEnvironment, quote: QuoteTick) {
        let key = (network, quote.instrument_id);
        let mut rest = self.feeds.rest.lock().expect("REST quote cache poisoned");
        rest.retain(|_, snapshot| snapshot.received.elapsed() < REST_QUOTE_MAX_AGE);
        if !rest.contains_key(&key)
            && rest.len() >= MAX_REST_QUOTES
            && let Some(oldest) = rest
                .iter()
                .min_by_key(|(_, snapshot)| snapshot.received)
                .map(|(key, _)| *key)
        {
            rest.remove(&oldest);
        }
        if rest
            .get(&key)
            .is_none_or(|current| quote.ts_event >= current.quote.ts_event)
        {
            rest.insert(
                key,
                Snapshot {
                    quote,
                    received: Instant::now(),
                },
            );
        }
    }
}

#[derive(Clone, Debug)]
pub enum StrategyMarketEvent {
    Quote(QuoteTick),
    Trade(TradeTick),
    Unavailable(String),
}

type StrategyMarketReceiver = mpsc::UnboundedReceiver<StrategyMarketEvent>;
type StrategyMarketSender = mpsc::UnboundedSender<StrategyMarketEvent>;

#[derive(Default)]
pub struct StrategyMarketSource {
    events: Mutex<Weak<StrategyMarketSender>>,
}

impl StrategyMarketSource {
    pub fn subscribe(&self) -> io::Result<(StrategyMarketReceiver, Arc<StrategyMarketSender>)> {
        let mut events = self.events.lock().expect("strategy market source poisoned");
        if events.upgrade().is_some_and(|sender| !sender.is_closed()) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "A native Nautilus bridge is already attached to this market source",
            ));
        }
        let (sender, receiver) = mpsc::unbounded_channel();
        let sender = Arc::new(sender);
        *events = Arc::downgrade(&sender);
        Ok((receiver, sender))
    }

    fn publish(&self, event: StrategyMarketEvent) {
        let events = self.events.lock().expect("strategy market source poisoned");
        if let Some(sender) = events.upgrade() {
            let _ = sender.send(event);
        }
    }
}

#[derive(Default)]
pub(crate) struct StrategyFeeds {
    feeds: Mutex<HashMap<(HyperliquidEnvironment, InstrumentId), Weak<SharedStrategyFeed>>>,
    rest: Mutex<HashMap<(HyperliquidEnvironment, InstrumentId), Snapshot>>,
}

pub(crate) struct SharedStrategyFeed {
    events: Arc<StrategyMarketSource>,
    latest: MarketData,
    // The feed exits when the last strategy releases its lease.
    _shutdown: oneshot::Sender<()>,
}

impl StrategyFeeds {
    fn fresh(&self, network: HyperliquidEnvironment, id: InstrumentId) -> Option<QuoteTick> {
        let key = (network, id);
        let feed = self
            .feeds
            .lock()
            .expect("strategy feed registry poisoned")
            .get(&key)
            .and_then(Weak::upgrade);
        if let Some(quote) =
            feed.and_then(|feed| feed.latest.borrow().as_ref().and_then(Snapshot::fresh))
        {
            return Some(quote);
        }
        self.rest
            .lock()
            .expect("REST quote cache poisoned")
            .get(&key)
            .filter(|snapshot| snapshot.received.elapsed() < REST_QUOTE_MAX_AGE)
            .map(|snapshot| snapshot.quote)
    }

    pub(crate) fn subscribe(
        &self,
        network: HyperliquidEnvironment,
        instrument: Arc<InstrumentAny>,
    ) -> (Arc<StrategyMarketSource>, Arc<SharedStrategyFeed>) {
        self.subscribe_with((network, instrument.id()), |publisher, shutdown| {
            tokio::spawn(run_for(
                network,
                publisher,
                shutdown,
                None,
                Some(instrument),
            ));
        })
    }

    fn subscribe_with(
        &self,
        key: (HyperliquidEnvironment, InstrumentId),
        launch: impl FnOnce(MarketPublisher, oneshot::Receiver<()>),
    ) -> (Arc<StrategyMarketSource>, Arc<SharedStrategyFeed>) {
        let mut feeds = self.feeds.lock().expect("strategy feed registry poisoned");
        feeds.retain(|_, feed| feed.strong_count() > 0);
        if let Some(feed) = feeds.get(&key).and_then(Weak::upgrade) {
            return (Arc::clone(&feed.events), feed);
        }

        let (
            publisher,
            MarketFeed {
                latest,
                strategy_events,
            },
        ) = channel();
        let (stop, shutdown) = oneshot::channel();
        let feed = Arc::new(SharedStrategyFeed {
            events: Arc::clone(&strategy_events),
            latest,
            _shutdown: stop,
        });
        feeds.insert(key, Arc::downgrade(&feed));
        drop(feeds);
        launch(publisher, shutdown);
        (strategy_events, feed)
    }
}

pub fn channel() -> (MarketPublisher, MarketFeed) {
    let (send, latest) = watch::channel(None);
    let strategy_events = Arc::new(StrategyMarketSource::default());
    (
        MarketPublisher {
            latest: send,
            strategy_events: strategy_events.clone(),
        },
        MarketFeed {
            latest,
            strategy_events,
        },
    )
}

pub struct Snapshot {
    quote: QuoteTick,
    received: Instant,
}

#[cfg(test)]
pub(crate) fn fixture_quote(quote: QuoteTick) -> MarketFeed {
    let (publisher, feed) = channel();
    publisher.latest.send_replace(Some(Snapshot {
        quote,
        received: Instant::now(),
    }));
    feed
}

#[cfg(test)]
pub(crate) fn publish_fixture(
    publisher: &MarketPublisher,
    instrument: &Arc<InstrumentAny>,
    quote: QuoteTick,
) {
    publisher
        .strategy_events
        .publish(StrategyMarketEvent::Quote(quote));
    publish_quote_cache(publisher, instrument, quote, None);
}

#[cfg(test)]
pub(crate) fn publish_trade_fixture(publisher: &MarketPublisher, trade: TradeTick) {
    publisher
        .strategy_events
        .publish(StrategyMarketEvent::Trade(trade));
}

impl Snapshot {
    pub fn fresh(&self) -> Option<QuoteTick> {
        (self.received.elapsed() < MAX_QUOTE_AGE).then_some(self.quote)
    }
}

pub async fn run_for(
    network: HyperliquidEnvironment,
    quotes: MarketPublisher,
    mut shutdown: oneshot::Receiver<()>,
    reports: Option<Reports>,
    instrument: Option<Arc<InstrumentAny>>,
) {
    loop {
        let connect = async {
            match &instrument {
                Some(instrument) => TestnetQuotes::connect_market_instrument(network, instrument)
                    .await
                    .map(|feed| (feed, Arc::clone(instrument))),
                None => {
                    TestnetQuotes::connect_market_for(network)
                        .await
                        .map(|(feed, instrument)| {
                            (feed, Arc::new(InstrumentAny::CryptoPerpetual(instrument)))
                        })
                }
            }
        };
        let connection = tokio::select! {
            _ = &mut shutdown => return,
            connection = connect => connection,
        };
        match connection {
            Ok((mut feed, instrument)) => {
                let instrument_id = instrument.id();
                let mut health = interval(Duration::from_secs(1));
                health.set_missed_tick_behavior(MissedTickBehavior::Skip);
                let reason = loop {
                    tokio::select! {
                        _ = &mut shutdown => break None,
                        event = feed.next_event() => match event {
                            Some(QuoteEvent::Quote(quote)) => {
                                quotes.strategy_events.publish(StrategyMarketEvent::Quote(quote));
                                if feed.is_active() {
                                    publish_quote_cache(&quotes, &instrument, quote, reports.as_ref());
                                } else {
                                    invalidate(&quotes, format!("Hyperliquid {network} {instrument_id} WebSocket disconnected"), reports.as_ref());
                                }
                            }
                            Some(QuoteEvent::Trades(trades)) => {
                                for trade in trades {
                                    quotes.strategy_events.publish(StrategyMarketEvent::Trade(trade));
                                }
                            }
                            Some(QuoteEvent::Reconnected) => {
                                quotes.latest.send_replace(None);
                                unavailable(&quotes, format!("Awaiting a fresh {instrument_id} quote after reconnect"), reports.as_ref());
                            }
                            Some(QuoteEvent::Error(error)) => break Some(error),
                            None => break Some(format!("Hyperliquid {network} WebSocket closed")),
                        },
                        _ = health.tick() => {
                            if !feed.is_active() {
                                invalidate(&quotes, format!("Hyperliquid {network} {instrument_id} WebSocket disconnected"), reports.as_ref());
                            } else if quotes.latest.borrow().as_ref().is_some_and(|quote| quote.fresh().is_none()) {
                                invalidate(&quotes, format!("Hyperliquid {network} {instrument_id} quote expired"), reports.as_ref());
                            }
                        }
                    }
                };
                quotes.latest.send_replace(None);
                let should_stop = match reason {
                    Some(reason) => {
                        unavailable(&quotes, reason, reports.as_ref());
                        false
                    }
                    None => true,
                };
                let _ = timeout(CLOSE_TIMEOUT, feed.disconnect()).await;
                if should_stop {
                    return;
                }
            }
            Err(error) => unavailable(&quotes, error.to_string(), reports.as_ref()),
        }
        tokio::select! {
            _ = &mut shutdown => return,
            _ = sleep(RETRY_DELAY) => {}
        }
    }
}

fn publish_quote_cache(
    quotes: &MarketPublisher,
    instrument: &Arc<InstrumentAny>,
    quote: QuoteTick,
    reports: Option<&Reports>,
) {
    if quote.instrument_id != instrument.id()
        || !quote.bid_price.is_positive()
        || !quote.ask_price.is_positive()
        || quote.ask_price < quote.bid_price
        || quotes
            .latest
            .borrow()
            .as_ref()
            .is_some_and(|current| quote.ts_event < current.quote.ts_event)
    {
        return;
    }
    let received = Instant::now();
    let previous = quotes
        .latest
        .send_replace(Some(Snapshot { quote, received }));
    if previous.is_none()
        && let Some(reports) = reports
    {
        reports.send(Report::Market(MarketStatus::MarketDataReady { quote }));
    }
}

fn invalidate(quotes: &MarketPublisher, reason: String, reports: Option<&Reports>) {
    if quotes.latest.send_replace(None).is_some() {
        unavailable(quotes, reason, reports);
    }
}

fn unavailable(quotes: &MarketPublisher, reason: String, reports: Option<&Reports>) {
    if let Some(reports) = reports {
        reports.send(Report::Market(MarketStatus::MarketDataUnavailable {
            reason: reason.clone(),
        }));
    }
    quotes
        .strategy_events
        .publish(StrategyMarketEvent::Unavailable(reason));
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::AggressorSide,
        identifiers::TradeId,
        types::{Price, Quantity},
    };

    use super::*;

    #[test]
    fn strategies_share_a_feed_until_its_last_lease_is_dropped() {
        let feeds = StrategyFeeds::default();
        let id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let testnet = (HyperliquidEnvironment::Testnet, id);
        let mut producer = None;
        let (first, first_lease) = feeds.subscribe_with(testnet, |publisher, shutdown| {
            producer = Some((publisher, shutdown));
        });
        let (second, second_lease) = feeds.subscribe_with(testnet, |_, _| {
            panic!("the second subscriber should reuse the testnet feed");
        });
        assert!(Arc::ptr_eq(&first_lease, &second_lease));
        assert!(Arc::ptr_eq(&first, &second));
        let (mut input, sender) = first.subscribe().unwrap();
        assert!(
            matches!(second.subscribe(), Err(error) if error.kind() == io::ErrorKind::AlreadyExists)
        );
        let (publisher, mut shutdown) = producer.unwrap();
        unavailable(&publisher, "shared event".into(), None);
        assert!(
            matches!(input.try_recv(), Ok(StrategyMarketEvent::Unavailable(reason)) if reason == "shared event")
        );
        drop(sender);
        assert!(matches!(
            input.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        assert!(second.subscribe().is_ok());

        drop(first_lease);
        assert_eq!(
            shutdown.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        );
        drop(second_lease);
        assert_eq!(
            shutdown.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );

        let mainnet = (HyperliquidEnvironment::Mainnet, id);
        let (_receiver, _lease) = feeds.subscribe_with(mainnet, |_, _| {});
        assert!(!feeds.feeds.lock().unwrap().contains_key(&testnet));
    }

    #[test]
    fn native_input_preserves_ticks_before_command_cache_filtering() {
        let (publisher, feed) = channel();
        let instrument = Arc::new(InstrumentAny::CryptoPerpetual(
            crate::command::instrument().unwrap(),
        ));
        let quote = |timestamp: u64| {
            QuoteTick::new(
                instrument.id(),
                Price::from("40000"),
                Price::from("40001"),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                timestamp.into(),
                timestamp.into(),
            )
        };

        publish_fixture(&publisher, &instrument, quote(1));
        assert_eq!(
            feed.latest.borrow().as_ref().unwrap().fresh(),
            Some(quote(1))
        );
        let (mut input, _sender) = feed.strategy_events.subscribe().unwrap();

        let trade = TradeTick::new(
            instrument.id(),
            Price::from("40001"),
            Quantity::from("0.021"),
            AggressorSide::Buy,
            TradeId::new("9007199254740993"),
            51.into(),
            52.into(),
        );

        for timestamp in 2..=100 {
            publish_fixture(&publisher, &instrument, quote(timestamp));
            if timestamp == 51 {
                publish_trade_fixture(&publisher, trade);
            }
        }
        publish_fixture(&publisher, &instrument, quote(80));
        for timestamp in 2..=100 {
            assert!(
                matches!(input.try_recv(), Ok(StrategyMarketEvent::Quote(tick)) if tick == quote(timestamp))
            );
            if timestamp == 51 {
                assert!(
                    matches!(input.try_recv(), Ok(StrategyMarketEvent::Trade(tick)) if tick == trade)
                );
            }
        }
        assert!(
            matches!(input.try_recv(), Ok(StrategyMarketEvent::Quote(tick)) if tick == quote(80))
        );
        assert_eq!(
            feed.latest.borrow().as_ref().unwrap().fresh(),
            Some(quote(100))
        );

        invalidate(&publisher, "quote feed disconnected".into(), None);
        assert!(
            matches!(input.try_recv(), Ok(StrategyMarketEvent::Unavailable(reason)) if reason == "quote feed disconnected")
        );
        assert!(feed.latest.borrow().is_none());
    }
}
