use std::{
    collections::{HashMap, HashSet},
    io,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use engine_dylib::hyperliquid::{
    HyperliquidBookFeed, HyperliquidEnvironment, OrderDenial, OrderGate, QuoteEvent, TestnetQuotes,
};
use nautilus_core::{UnixNanos, time::AtomicTime};
use nautilus_model::{
    data::{Bar, BarType, OrderBookDeltas, QuoteTick, TradeTick},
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
    replay_clock: Option<ReplayClock>,
}

#[derive(Clone)]
pub(crate) struct ReplayClock(Arc<AtomicTime>);

impl ReplayClock {
    pub(crate) fn new(time: UnixNanos) -> Self {
        Self(Arc::new(AtomicTime::new(false, time)))
    }

    pub(crate) fn advance_to(&mut self, time: UnixNanos) -> io::Result<()> {
        // Only the playback loop advances this job's clock.
        if time < self.0.get_time_ns() {
            return Err(io::Error::other("replay clock cannot move backwards"));
        }
        self.0.set_time(time);
        Ok(())
    }

    fn now_ms(&self) -> u64 {
        self.0.get_time_ms()
    }
}

impl MarketPublisher {
    pub(crate) fn publish_book(&self, deltas: Arc<OrderBookDeltas>) {
        self.strategy_events
            .publish(StrategyMarketEvent::BookDeltas(deltas));
    }

    pub(crate) fn publish_quote(
        &self,
        instrument: &InstrumentAny,
        quote: QuoteTick,
        reports: Option<&Reports>,
        execution_generation: Option<u64>,
    ) -> bool {
        let cached = publish_quote_cache(self, instrument, quote, reports);
        if cached && let Some(generation) = execution_generation {
            self.strategy_events.order_gate.open(generation);
        }
        self.strategy_events
            .publish(StrategyMarketEvent::Quote(quote));
        cached
    }
}

#[derive(Clone)]
pub(crate) struct MarketQuotes {
    default: Option<MarketData>,
    feeds: Arc<StrategyFeeds>,
}

impl MarketQuotes {
    #[cfg(test)]
    pub(crate) fn new(default: Option<MarketData>) -> Self {
        Self::with_strategy_source(default, None)
    }

    pub(crate) fn with_strategy_source(
        default: Option<MarketData>,
        source: Option<&StrategyMarketSource>,
    ) -> Self {
        Self {
            default,
            feeds: Arc::new(StrategyFeeds {
                book_feed: source.map(|source| source.book_feed).unwrap_or_default(),
                ..StrategyFeeds::default()
            }),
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
        self.fresh_default(id)
            .or_else(|| self.feeds.fresh(network, id))
    }

    pub(crate) fn fresh_default(&self, id: InstrumentId) -> Option<QuoteTick> {
        self.default.as_ref().and_then(|latest| {
            latest
                .borrow()
                .as_ref()
                .and_then(Snapshot::fresh)
                .filter(|quote| quote.instrument_id == id)
        })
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
                RestQuote {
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
    BookDeltas(Arc<OrderBookDeltas>),
    Bar(Bar),
    Unavailable(String),
}

type StrategyMarketReceiver = mpsc::UnboundedReceiver<StrategyMarketEvent>;
type StrategyMarketSender = mpsc::UnboundedSender<StrategyMarketEvent>;

pub struct StrategyMarketSource {
    book_feed: HyperliquidBookFeed,
    events: Mutex<Weak<StrategyMarketSender>>,
    candles: watch::Sender<HashMap<BarType, usize>>,
    pub(crate) order_gate: OrderGate,
}

impl Default for StrategyMarketSource {
    fn default() -> Self {
        Self {
            book_feed: HyperliquidBookFeed::default(),
            events: Mutex::default(),
            candles: watch::Sender::default(),
            order_gate: OrderGate::new(OrderDenial::MarketDisconnected),
        }
    }
}

impl StrategyMarketSource {
    pub(crate) fn subscribe_bar(self: &Arc<Self>, bar_type: BarType) -> CandleSubscription {
        self.candles.send_modify(|counts| {
            *counts.entry(bar_type).or_default() += 1;
        });
        CandleSubscription {
            source: Arc::clone(self),
            bar_type,
        }
    }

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

#[must_use = "The strategy must retain its candle subscription while it listens for bars"]
pub(crate) struct CandleSubscription {
    source: Arc<StrategyMarketSource>,
    bar_type: BarType,
}

impl Drop for CandleSubscription {
    fn drop(&mut self) {
        self.source.candles.send_modify(|counts| {
            let count = counts
                .get_mut(&self.bar_type)
                .expect("Candle subscription lease is tracked");
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.bar_type);
            }
        });
    }
}

#[derive(Default)]
pub(crate) struct StrategyFeeds {
    book_feed: HyperliquidBookFeed,
    feeds: Mutex<HashMap<(HyperliquidEnvironment, InstrumentId), Weak<SharedStrategyFeed>>>,
    rest: Mutex<HashMap<(HyperliquidEnvironment, InstrumentId), RestQuote>>,
}

struct RestQuote {
    quote: QuoteTick,
    received: Instant,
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
        ) = configured_channel(self.book_feed);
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

#[cfg(test)]
pub fn channel() -> (MarketPublisher, MarketFeed) {
    configured_channel(HyperliquidBookFeed::default())
}

pub fn configured_channel(book_feed: HyperliquidBookFeed) -> (MarketPublisher, MarketFeed) {
    market_channel(book_feed, None)
}

pub(crate) fn replay_channel(replay_clock: ReplayClock) -> (MarketPublisher, MarketFeed) {
    market_channel(HyperliquidBookFeed::default(), Some(replay_clock))
}

fn market_channel(
    book_feed: HyperliquidBookFeed,
    replay_clock: Option<ReplayClock>,
) -> (MarketPublisher, MarketFeed) {
    let (send, latest) = watch::channel(None);
    let strategy_events = Arc::new(StrategyMarketSource {
        book_feed,
        ..StrategyMarketSource::default()
    });
    (
        MarketPublisher {
            latest: send,
            strategy_events: strategy_events.clone(),
            replay_clock,
        },
        MarketFeed {
            latest,
            strategy_events,
        },
    )
}

pub struct Snapshot {
    quote: QuoteTick,
    received: QuoteReceipt,
}

enum QuoteReceipt {
    Live(Instant),
    Replay { clock: ReplayClock, time_ms: u64 },
}

#[cfg(test)]
pub(crate) fn fixture_quote(quote: QuoteTick) -> MarketFeed {
    let (publisher, feed) = channel();
    publisher.latest.send_replace(Some(Snapshot {
        quote,
        received: QuoteReceipt::Live(Instant::now()),
    }));
    publisher.strategy_events.order_gate.open(0);
    feed
}

#[cfg(test)]
pub(crate) fn publish_fixture(
    publisher: &MarketPublisher,
    instrument: &Arc<InstrumentAny>,
    quote: QuoteTick,
) {
    publisher.publish_quote(
        instrument,
        quote,
        None,
        Some(publisher.strategy_events.order_gate.state().generation),
    );
}

#[cfg(test)]
pub(crate) fn publish_trade_fixture(publisher: &MarketPublisher, trade: TradeTick) {
    publisher
        .strategy_events
        .publish(StrategyMarketEvent::Trade(trade));
}

#[cfg(test)]
pub(crate) fn publish_bar_fixture(publisher: &MarketPublisher, bar: Bar) {
    publisher
        .strategy_events
        .publish(StrategyMarketEvent::Bar(bar));
}

impl Snapshot {
    pub fn fresh(&self) -> Option<QuoteTick> {
        let age = match &self.received {
            QuoteReceipt::Live(received) => received.elapsed(),
            QuoteReceipt::Replay { clock, time_ms } => {
                Duration::from_millis(clock.now_ms() - time_ms)
            }
        };
        (age < MAX_QUOTE_AGE).then_some(self.quote)
    }
}

pub async fn run_for(
    network: HyperliquidEnvironment,
    quotes: MarketPublisher,
    shutdown: oneshot::Receiver<()>,
    reports: Option<Reports>,
    instrument: Option<Arc<InstrumentAny>>,
) {
    run_market(
        network,
        quotes,
        shutdown,
        reports,
        instrument,
        #[cfg(test)]
        None,
    )
    .await;
}

#[cfg(test)]
pub(crate) async fn run_market_fixture(
    network: HyperliquidEnvironment,
    quotes: MarketPublisher,
    shutdown: oneshot::Receiver<()>,
    instrument: Arc<InstrumentAny>,
    endpoint: std::net::SocketAddr,
) {
    run_market(
        network,
        quotes,
        shutdown,
        None,
        Some(instrument),
        Some(endpoint),
    )
    .await;
}

async fn run_market(
    network: HyperliquidEnvironment,
    quotes: MarketPublisher,
    mut shutdown: oneshot::Receiver<()>,
    reports: Option<Reports>,
    instrument: Option<Arc<InstrumentAny>>,
    #[cfg(test)] fixture: Option<std::net::SocketAddr>,
) {
    let mut candle_interests = quotes.strategy_events.candles.subscribe();
    let gate = &quotes.strategy_events.order_gate;
    loop {
        let connect = async {
            let book_feed = quotes.strategy_events.book_feed;
            #[cfg(test)]
            if let Some(endpoint) = fixture {
                let instrument = instrument.as_deref().expect("A fixture has a market");
                return TestnetQuotes::connect_recovery_market_fixture(
                    network,
                    instrument,
                    endpoint,
                    book_feed,
                    gate.clone(),
                )
                .await
                .map(|feed| (feed, instrument.clone()));
            }
            TestnetQuotes::connect_monitored_market(
                network,
                instrument.as_deref(),
                book_feed,
                gate.clone(),
            )
            .await
        };
        let connection = tokio::select! {
            _ = &mut shutdown => return,
            connection = connect => connection,
        };
        match connection {
            Ok((mut feed, instrument)) => {
                let instrument = Arc::new(instrument);
                let instrument_id = instrument.id();
                let mut generation = gate.state().generation;
                let mut health = interval(Duration::from_secs(1));
                health.set_missed_tick_behavior(MissedTickBehavior::Skip);
                let mut subscribed_bars = HashSet::new();
                let mut candles_dirty = true;
                let mut candle_retry_at = Instant::now();
                let reason = loop {
                    if candles_dirty && feed.is_active() && Instant::now() >= candle_retry_at {
                        let desired = candle_interests
                            .borrow_and_update()
                            .keys()
                            .copied()
                            .collect();
                        match reconcile_candles(&feed, &desired, &mut subscribed_bars).await {
                            Ok(()) => candles_dirty = false,
                            Err(error) => {
                                eprintln!(
                                    "Hyperliquid {network} {instrument_id} candle subscription update failed: {error}"
                                );
                                candle_retry_at = Instant::now() + RETRY_DELAY;
                            }
                        }
                    }
                    tokio::select! {
                        _ = &mut shutdown => break None,
                        _ = candle_interests.changed() => {
                            candles_dirty = true;
                            candle_retry_at = Instant::now();
                        }
                        event = feed.next_event() => match event {
                            Some(QuoteEvent::Quote(quote)) => {
                                if feed.is_active() {
                                    quotes.publish_quote(&instrument, quote, reports.as_ref(), Some(generation));
                                } else {
                                    invalidate(&quotes, format!("Hyperliquid {network} {instrument_id} WebSocket disconnected"), reports.as_ref());
                                }
                            }
                            Some(QuoteEvent::Trades(trades)) => {
                                for trade in trades {
                                    quotes.strategy_events.publish(StrategyMarketEvent::Trade(trade));
                                }
                            }
                            Some(QuoteEvent::BookDeltas(deltas)) => {
                                quotes.publish_book(Arc::new(deltas));
                            }
                            Some(QuoteEvent::Bar(bar)) => {
                                if candle_interests.borrow().contains_key(&bar.bar_type) {
                                    quotes.strategy_events.publish(StrategyMarketEvent::Bar(bar));
                                }
                            }
                            Some(QuoteEvent::Reconnected) => {
                                // The adapter replays its registered subscriptions on reconnect.
                                // Reconcile any interest changes from while it was disconnected.
                                candles_dirty = true;
                                generation = gate.state().generation;
                                candle_retry_at = Instant::now();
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
                gate.close();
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

async fn reconcile_candles(
    feed: &TestnetQuotes,
    desired: &HashSet<BarType>,
    subscribed: &mut HashSet<BarType>,
) -> io::Result<()> {
    let released: Vec<_> = subscribed.difference(desired).copied().collect();
    for bar_type in released {
        feed.unsubscribe_bars(bar_type).await?;
        subscribed.remove(&bar_type);
    }
    for &bar_type in desired {
        if !subscribed.contains(&bar_type) {
            feed.subscribe_bars(bar_type).await?;
            subscribed.insert(bar_type);
        }
    }
    Ok(())
}

fn publish_quote_cache(
    quotes: &MarketPublisher,
    instrument: &InstrumentAny,
    quote: QuoteTick,
    reports: Option<&Reports>,
) -> bool {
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
        return false;
    }
    let received = match &quotes.replay_clock {
        Some(clock) => QuoteReceipt::Replay {
            clock: clock.clone(),
            time_ms: clock.now_ms(),
        },
        None => QuoteReceipt::Live(Instant::now()),
    };
    let previous = quotes
        .latest
        .send_replace(Some(Snapshot { quote, received }));
    if previous.is_none()
        && let Some(reports) = reports
    {
        reports.send(Report::Market(MarketStatus::MarketDataReady { quote }));
    }
    true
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
    use engine_dylib::hyperliquid::{HyperliquidBarInterval, candle_bar_type};
    use nautilus_model::{
        enums::AggressorSide,
        identifiers::TradeId,
        types::{Price, Quantity},
    };

    use super::*;

    #[test]
    fn replay_quote_age_uses_source_time_and_is_unchanged_at_equal_milliseconds() {
        let start = 1_704_069_164_193;
        let timestamp = UnixNanos::from_millis(start);
        let mut clock = ReplayClock::new(timestamp);
        let (publisher, feed) = replay_channel(clock.clone());
        let quotes =
            MarketQuotes::with_strategy_source(Some(feed.latest), Some(&feed.strategy_events));
        let instrument = InstrumentAny::CryptoPerpetual(crate::command::instrument().unwrap());
        let fresh = || quotes.fresh(HyperliquidEnvironment::Mainnet, instrument.id());
        let quote = |bid| {
            QuoteTick::new(
                instrument.id(),
                Price::from(bid),
                Price::from("42320"),
                Quantity::from("1.000"),
                Quantity::from("1.000"),
                timestamp,
                timestamp,
            )
        };

        assert!(publisher.publish_quote(&instrument, quote("42317"), None, None));
        clock.advance_to(timestamp).unwrap();
        assert_eq!(fresh(), Some(quote("42317")));
        assert!(publisher.publish_quote(&instrument, quote("42318"), None, None));
        assert_eq!(fresh(), Some(quote("42318")));

        let expires_at = start + u64::try_from(MAX_QUOTE_AGE.as_millis()).unwrap();
        clock
            .advance_to(UnixNanos::from_millis(expires_at - 1))
            .unwrap();
        assert_eq!(fresh(), Some(quote("42318")));
        clock
            .advance_to(UnixNanos::from_millis(expires_at))
            .unwrap();
        assert_eq!(fresh(), None);
        clock
            .advance_to(UnixNanos::from_millis(expires_at + 1))
            .unwrap();
        assert_eq!(fresh(), None);
        assert!(clock.advance_to(timestamp).is_err());
        assert_eq!(fresh(), None);
    }

    #[test]
    fn selected_strategy_sources_inherit_the_book_feed_and_start_without_candles() {
        let (_, feed) = configured_channel(HyperliquidBookFeed::L2);
        let quotes =
            MarketQuotes::with_strategy_source(Some(feed.latest), Some(&feed.strategy_events));
        let feeds = quotes.feeds();
        let id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let (source, _lease) =
            feeds.subscribe_with((HyperliquidEnvironment::Testnet, id), |_, _| {});
        assert_eq!(source.book_feed, HyperliquidBookFeed::L2);
        assert!(source.candles.borrow().is_empty());
    }

    #[test]
    fn candle_interests_are_shared_until_the_last_strategy_releases_the_period() {
        let (_, feed) = channel();
        let id = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let fast = candle_bar_type(id, HyperliquidBarInterval::OneMinute);
        let slow = candle_bar_type(id, HyperliquidBarInterval::FiveMinutes);
        let mut changes = feed.strategy_events.candles.subscribe();
        assert!(changes.borrow().is_empty());

        let first = feed.strategy_events.subscribe_bar(fast);
        assert_eq!(*changes.borrow_and_update(), HashMap::from([(fast, 1)]));
        let second = feed.strategy_events.subscribe_bar(fast);
        let third = feed.strategy_events.subscribe_bar(slow);
        assert_eq!(
            *changes.borrow_and_update(),
            HashMap::from([(fast, 2), (slow, 1)])
        );

        drop(first);
        assert!(changes.has_changed().unwrap());
        assert_eq!(
            *changes.borrow_and_update(),
            HashMap::from([(fast, 1), (slow, 1)])
        );
        drop(second);
        assert!(changes.has_changed().unwrap());
        assert_eq!(*changes.borrow_and_update(), HashMap::from([(slow, 1)]));
        drop(third);
        assert!(changes.has_changed().unwrap());
        assert!(changes.borrow_and_update().is_empty());
    }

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
