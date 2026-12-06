use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use engine_dylib::hyperliquid::{HyperliquidEnvironment, QuoteEvent, TestnetQuotes};
use nautilus_model::{
    data::QuoteTick,
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use tokio::{
    sync::{oneshot, watch},
    time::{Instant, MissedTickBehavior, interval, sleep, timeout},
};

use crate::reporting::{MarketStatus, Report, Reports};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_DELAY: Duration = Duration::from_secs(5);
const MAX_QUOTE_AGE: Duration = Duration::from_secs(30);

pub type MarketData = watch::Receiver<Option<Snapshot>>;

pub struct MarketFeed {
    pub latest: MarketData,
    pub strategy_events: watch::Sender<Option<StrategyMarketEvent>>,
}

pub struct MarketPublisher {
    latest: watch::Sender<Option<Snapshot>>,
    strategy_events: watch::Sender<Option<StrategyMarketEvent>>,
}

#[derive(Clone, Debug)]
pub enum StrategyMarketEvent {
    Quote {
        instrument: Arc<InstrumentAny>,
        quote: QuoteTick,
        expires_at: Instant,
    },
    Unavailable(String),
}

#[derive(Default)]
pub(crate) struct StrategyFeeds {
    feeds: Mutex<HashMap<(HyperliquidEnvironment, InstrumentId), Weak<SharedStrategyFeed>>>,
}

pub(crate) struct SharedStrategyFeed {
    events: watch::Sender<Option<StrategyMarketEvent>>,
    // The feed exits when the last strategy releases its lease.
    _shutdown: oneshot::Sender<()>,
}

impl StrategyFeeds {
    pub(crate) fn subscribe(
        &self,
        network: HyperliquidEnvironment,
        instrument: Arc<InstrumentAny>,
    ) -> (
        watch::Receiver<Option<StrategyMarketEvent>>,
        Arc<SharedStrategyFeed>,
    ) {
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
    ) -> (
        watch::Receiver<Option<StrategyMarketEvent>>,
        Arc<SharedStrategyFeed>,
    ) {
        let mut feeds = self.feeds.lock().expect("strategy feed registry poisoned");
        feeds.retain(|_, feed| feed.strong_count() > 0);
        if let Some(feed) = feeds.get(&key).and_then(Weak::upgrade) {
            return (feed.events.subscribe(), feed);
        }

        let (
            publisher,
            MarketFeed {
                strategy_events, ..
            },
        ) = channel();
        let receiver = strategy_events.subscribe();
        let (stop, shutdown) = oneshot::channel();
        let feed = Arc::new(SharedStrategyFeed {
            events: strategy_events,
            _shutdown: stop,
        });
        feeds.insert(key, Arc::downgrade(&feed));
        drop(feeds);
        launch(publisher, shutdown);
        (receiver, feed)
    }
}

pub fn channel() -> (MarketPublisher, MarketFeed) {
    let (send, latest) = watch::channel(None);
    // A busy strategy observes the newest update when it next reads the feed.
    let (strategy_events, _) = watch::channel(None);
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
    publish(publisher, instrument, quote, None);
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
                Some(instrument) => TestnetQuotes::connect_instrument(network, instrument)
                    .await
                    .map(|feed| (feed, Arc::clone(instrument))),
                None => TestnetQuotes::connect_for(network)
                    .await
                    .map(|(feed, instrument)| {
                        (feed, Arc::new(InstrumentAny::CryptoPerpetual(instrument)))
                    }),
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
                            Some(QuoteEvent::Quote(quote)) if feed.is_active() => {
                                publish(&quotes, &instrument, quote, reports.as_ref());
                            }
                            Some(QuoteEvent::Quote(_)) => {
                                invalidate(&quotes, format!("Hyperliquid {network} {instrument_id} WebSocket disconnected"), reports.as_ref());
                            }
                            Some(QuoteEvent::Reconnected) => {
                                invalidate(&quotes, format!("Awaiting a fresh {instrument_id} quote after reconnect"), reports.as_ref());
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
                    None => {
                        quotes.strategy_events.send_replace(None);
                        true
                    }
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

fn publish(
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
    quotes
        .strategy_events
        .send_replace(Some(StrategyMarketEvent::Quote {
            instrument: Arc::clone(instrument),
            quote,
            expires_at: received + MAX_QUOTE_AGE,
        }));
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
        .send_replace(Some(StrategyMarketEvent::Unavailable(reason)));
}

#[cfg(test)]
mod tests {
    use nautilus_model::types::{Price, Quantity};

    use super::*;

    #[test]
    fn strategies_share_a_feed_until_its_last_lease_is_dropped() {
        let feeds = StrategyFeeds::default();
        let id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let testnet = (HyperliquidEnvironment::Testnet, id);
        let mut producer = None;
        let (mut first, first_lease) = feeds.subscribe_with(testnet, |publisher, shutdown| {
            unavailable(&publisher, "initial event".into(), None);
            producer = Some((publisher, shutdown));
        });
        assert!(first.has_changed().unwrap());
        assert!(
            matches!(first.borrow_and_update().as_ref(), Some(StrategyMarketEvent::Unavailable(reason)) if reason == "initial event")
        );

        let (mut second, second_lease) = feeds.subscribe_with(testnet, |_, _| {
            panic!("the second subscriber should reuse the testnet feed");
        });
        assert!(Arc::ptr_eq(&first_lease, &second_lease));
        assert!(!second.has_changed().unwrap());
        let (publisher, mut shutdown) = producer.unwrap();
        unavailable(&publisher, "shared event".into(), None);
        assert!(
            matches!(first.borrow_and_update().as_ref(), Some(StrategyMarketEvent::Unavailable(reason)) if reason == "shared event")
        );
        assert!(
            matches!(second.borrow_and_update().as_ref(), Some(StrategyMarketEvent::Unavailable(reason)) if reason == "shared event")
        );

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
    fn strategy_receivers_see_the_latest_quote_after_a_burst() {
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

        // A quote remains available even if there was no strategy subscribed yet.
        publish(&publisher, &instrument, quote(1), None);
        let mut first = feed.strategy_events.subscribe();
        let mut second = feed.strategy_events.subscribe();
        assert!(
            matches!(first.borrow().as_ref(), Some(StrategyMarketEvent::Quote { quote: tick, .. }) if *tick == quote(1))
        );
        assert!(!first.has_changed().unwrap());

        for timestamp in 2..=100 {
            publish(&publisher, &instrument, quote(timestamp), None);
            if timestamp == 2 {
                assert!(
                    matches!(first.borrow_and_update().as_ref(), Some(StrategyMarketEvent::Quote { quote: tick, .. }) if *tick == quote(2))
                );
                assert!(!first.has_changed().unwrap());
            }
        }
        for receiver in [&mut first, &mut second] {
            assert!(receiver.has_changed().unwrap());
            assert!(
                matches!(receiver.borrow_and_update().as_ref(), Some(StrategyMarketEvent::Quote { quote: tick, expires_at, .. }) if *tick == quote(100) && *expires_at > Instant::now())
            );
            assert!(!receiver.has_changed().unwrap());
        }
        assert_eq!(
            feed.latest.borrow().as_ref().unwrap().fresh(),
            Some(quote(100))
        );

        publish(&publisher, &instrument, quote(101), None);
        invalidate(&publisher, "quote feed disconnected".into(), None);
        assert!(
            matches!(second.borrow_and_update().as_ref(), Some(StrategyMarketEvent::Unavailable(reason)) if reason == "quote feed disconnected")
        );
        assert!(feed.latest.borrow().is_none());
    }
}
