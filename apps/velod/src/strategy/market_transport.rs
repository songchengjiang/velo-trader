use std::{
    collections::HashMap,
    future::pending,
    io,
    sync::{Arc, Mutex, Weak},
};

use engine_dylib::{
    StrategyMarketBridge,
    hyperliquid::{CANDLE_INTERVALS, candle_bar_type},
};
use nautilus_model::{
    data::{BarType, Data},
    identifiers::InstrumentId,
};
use tokio::{
    sync::{broadcast, mpsc, oneshot, watch},
    time::{Instant, Interval, MissedTickBehavior, interval_at},
};
use velo_command::strategy::StrategyMarketCallbacks;

use super::{FIXTURE_INTERVAL, MarketSource};
use crate::market_data::{
    CandleSubscription, SharedStrategyFeed, StrategyMarketEvent, StrategyMarketSource,
};
use crate::replay::callbacks::{ReplayCallbacks, ReplayDelivery};

const CALLBACK_QUEUE_CAPACITY: usize = 4096;

pub(crate) struct MarketTransport {
    relay: Option<Arc<LiveMarketRelay>>,
    bar_type: Option<BarType>,
    replay: Option<Arc<ReplayCallbacks>>,
}

pub(crate) enum ActiveMarket {
    Replay {
        events: mpsc::Receiver<ReplayDelivery>,
        done: Option<oneshot::Sender<()>>,
    },
    Idle {
        _relay: Option<Arc<LiveMarketRelay>>,
    },
    Fixture {
        ticks: std::vec::IntoIter<Data>,
        clock: Interval,
        interests: CallbackInterests,
    },
    Live {
        events: broadcast::Receiver<StrategyMarketEvent>,
        _candle_subscriptions: Vec<CandleSubscription>,
        _relay: Arc<LiveMarketRelay>,
    },
}

pub(crate) struct LiveMarketRelay {
    callbacks: Arc<CallbackQueues>,
    ready: watch::Receiver<Option<Result<(), Arc<str>>>>,
    input_lease: Arc<mpsc::UnboundedSender<StrategyMarketEvent>>,
    source: Arc<StrategyMarketSource>,
    _feed: Option<Arc<SharedStrategyFeed>>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct CallbackInterests {
    callbacks: StrategyMarketCallbacks,
    bar_types: Vec<BarType>,
}

impl CallbackInterests {
    fn accepts(&self, event: &StrategyMarketEvent) -> bool {
        match event {
            StrategyMarketEvent::Quote(_) => self.callbacks.quote,
            StrategyMarketEvent::Trade(_) => self.callbacks.trade,
            StrategyMarketEvent::BookDeltas(_) => self.callbacks.book_deltas,
            StrategyMarketEvent::Bar(bar) => self.bar_types.contains(&bar.bar_type),
            StrategyMarketEvent::Unavailable(_) => true,
        }
    }
}

type CallbackQueues =
    Mutex<Option<HashMap<CallbackInterests, broadcast::Sender<StrategyMarketEvent>>>>;

/// The native relay owns delivery and closes every receiver when its thread exits.
struct CallbackPublisher(Arc<CallbackQueues>);

impl CallbackPublisher {
    fn publish(&self, event: StrategyMarketEvent) {
        if let Some(queues) = self
            .0
            .lock()
            .expect("market callback queues poisoned")
            .as_mut()
        {
            queues.retain(|interests, queue| {
                if queue.receiver_count() == 0 {
                    return false;
                }
                if interests.accepts(&event) {
                    let _ = queue.send(event.clone());
                }
                true
            });
        }
    }
}

impl Drop for CallbackPublisher {
    fn drop(&mut self) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

impl MarketTransport {
    pub(super) fn replay(callbacks: Arc<ReplayCallbacks>) -> Self {
        Self {
            relay: None,
            bar_type: None,
            replay: Some(callbacks),
        }
    }

    pub(crate) fn create(
        instrument_id: InstrumentId,
        source: MarketSource,
        bar_type: Option<BarType>,
        relays: &mut HashMap<InstrumentId, Weak<LiveMarketRelay>>,
    ) -> io::Result<Self> {
        if matches!(source, MarketSource::Fixture) {
            return Ok(Self {
                relay: None,
                bar_type,
                replay: None,
            });
        }

        relays.retain(|_, relay| relay.strong_count() > 0);
        if let Some(relay) = relays.get(&instrument_id).and_then(Weak::upgrade)
            && !relay.input_lease.is_closed()
        {
            return Ok(Self {
                relay: Some(relay),
                bar_type,
                replay: None,
            });
        }

        let (source, instrument, feed) = match source {
            MarketSource::Fixture => unreachable!("paper market was handled above"),
            MarketSource::Live { events, instrument }
            | MarketSource::Replay { events, instrument } => (events, instrument, None),
            MarketSource::Selected {
                network,
                instrument,
                feeds,
            } => {
                let (events, feed) = feeds.subscribe(network, Arc::clone(&instrument));
                (events, instrument, Some(feed))
            }
        };
        // These are local DataEngine subscriptions. Only the run leases
        // below affect the set subscribed on the exchange connection.
        let bar_types = CANDLE_INTERVALS
            .iter()
            .map(|&interval| candle_bar_type(instrument_id, interval))
            .collect();
        let (mut input, input_lease) = source.subscribe()?;
        let callbacks = Arc::new(Mutex::new(Some(HashMap::new())));
        let output = CallbackPublisher(Arc::clone(&callbacks));
        let (initialized, ready) = watch::channel(None);
        // The Nautilus kernel and its message bus are confined to this thread.
        // Every input reaches DataEngine before the callbacks are sent to TS.
        std::thread::Builder::new()
            .name(format!("velo-market-{instrument_id}"))
            .spawn(move || {
                let mut bridge =
                    match StrategyMarketBridge::new(instrument.as_ref().clone(), bar_types) {
                        Ok(bridge) => bridge,
                        Err(error) => {
                            initialized.send_replace(Some(Err(Arc::from(error.to_string()))));
                            return;
                        }
                    };
                initialized.send_replace(Some(Ok(())));
                drop(initialized);
                while let Some(event) = input.blocking_recv() {
                    let data = match event {
                        StrategyMarketEvent::Quote(quote) => Data::Quote(quote),
                        StrategyMarketEvent::Trade(trade) => Data::Trade(trade),
                        StrategyMarketEvent::BookDeltas(deltas) => {
                            Data::BookDeltas(Box::new(Arc::unwrap_or_clone(deltas)))
                        }
                        StrategyMarketEvent::Bar(bar) => Data::Bar(bar),
                        unavailable @ StrategyMarketEvent::Unavailable(_) => {
                            output.publish(unavailable);
                            continue;
                        }
                    };
                    if let Some(callback) = bridge.process(data).and_then(market_event) {
                        output.publish(callback);
                    }
                }
            })?;

        let relay = Arc::new(LiveMarketRelay {
            callbacks,
            ready,
            input_lease,
            source,
            _feed: feed,
        });
        relays.insert(instrument_id, Arc::downgrade(&relay));
        Ok(Self {
            relay: Some(relay),
            bar_type,
            replay: None,
        })
    }

    pub(super) fn bar_type(&self) -> Option<BarType> {
        self.bar_type
    }

    pub(super) fn order_gate(&self) -> Option<engine_dylib::hyperliquid::OrderGate> {
        self.relay
            .as_ref()
            .map(|relay| relay.source.order_gate.clone())
    }

    pub(crate) async fn activate(
        self,
        mut callbacks: StrategyMarketCallbacks,
        mut bar_types: Vec<BarType>,
    ) -> io::Result<ActiveMarket> {
        let Self {
            relay,
            bar_type,
            replay,
        } = self;
        bar_types.extend(bar_type.filter(|_| callbacks.bar));
        bar_types.sort_unstable();
        bar_types.dedup();
        callbacks.bar = !bar_types.is_empty();
        if let Some(replay) = replay {
            return Ok(ActiveMarket::Replay {
                events: replay.subscribe(callbacks)?,
                done: None,
            });
        }
        if callbacks == StrategyMarketCallbacks::default() {
            // Keep the shared feed available for queries and trading even without a callback queue.
            return Ok(ActiveMarket::Idle { _relay: relay });
        }
        let interests = CallbackInterests {
            callbacks,
            bar_types: bar_types.clone(),
        };
        match relay {
            None => {
                let ticks = tokio::task::spawn_blocking(move || {
                    engine_dylib::strategy_fixture_ticks(bar_types)
                })
                .await
                .map_err(io::Error::other)?
                .map_err(io::Error::other)?;
                let mut clock = interval_at(Instant::now() + FIXTURE_INTERVAL, FIXTURE_INTERVAL);
                clock.set_missed_tick_behavior(MissedTickBehavior::Delay);
                Ok(ActiveMarket::Fixture {
                    ticks: ticks.into_iter(),
                    clock,
                    interests,
                })
            }
            Some(relay) => {
                let mut ready = relay.ready.clone();
                let result = ready.wait_for(Option::is_some).await.map_err(|_| {
                    io::Error::other("Nautilus strategy market bridge stopped during startup")
                })?;
                if let Some(Err(error)) = result.as_ref() {
                    return Err(io::Error::other(error.to_string()));
                }
                let events = {
                    let mut callbacks = relay
                        .callbacks
                        .lock()
                        .expect("market callback queues poisoned");
                    let queues = callbacks.as_mut().ok_or_else(market_bridge_closed)?;
                    queues.retain(|_, queue| queue.receiver_count() > 0);
                    queues
                        .entry(interests)
                        .or_insert_with(|| broadcast::channel(CALLBACK_QUEUE_CAPACITY).0)
                        .subscribe()
                };
                let subscriptions = bar_types
                    .into_iter()
                    .map(|bar_type| relay.source.subscribe_bar(bar_type))
                    .collect();
                Ok(ActiveMarket::Live {
                    events,
                    _candle_subscriptions: subscriptions,
                    _relay: relay,
                })
            }
        }
    }
}

impl ActiveMarket {
    pub(super) fn is_replay(&self) -> bool {
        matches!(self, Self::Replay { .. })
    }

    pub(super) fn replay_closed(&self) -> bool {
        matches!(self, Self::Replay { events, .. } if events.is_closed() && events.is_empty())
    }

    pub(super) fn acknowledge_replay(&mut self) {
        if let Self::Replay { done, .. } = self
            && let Some(done) = done.take()
        {
            let _ = done.send(());
        }
    }

    pub(super) fn resume(&mut self) {
        if let Self::Live { events, .. } = self {
            *events = events.resubscribe();
        }
    }

    pub(crate) async fn next(&mut self) -> io::Result<StrategyMarketEvent> {
        match self {
            Self::Replay { events, done } => loop {
                let delivery = events.recv().await.ok_or_else(market_bridge_closed)?;
                if let Some(event) = delivery.event {
                    *done = Some(delivery.done);
                    return Ok(event);
                }
                let _ = delivery.done.send(());
            },
            Self::Idle { .. } => pending().await,
            Self::Fixture {
                ticks,
                clock,
                interests,
            } => loop {
                let Some(next) = ticks.as_slice().first() else {
                    return pending().await;
                };
                if matches!(next, Data::Quote(_)) {
                    clock.tick().await;
                }
                let event = ticks
                    .next()
                    .and_then(market_event)
                    .ok_or_else(|| io::Error::other("Invalid paper market fixture"))?;
                if interests.accepts(&event) {
                    return Ok(event);
                }
            },
            Self::Live { events, .. } => match events.recv().await {
                Ok(event) => Ok(event),
                Err(broadcast::error::RecvError::Lagged(count)) => Err(io::Error::other(format!(
                    "Strategy host fell behind the Nautilus market callbacks by {count} events"
                ))),
                Err(broadcast::error::RecvError::Closed) => Err(market_bridge_closed()),
            },
        }
    }
}

fn market_bridge_closed() -> io::Error {
    io::Error::other("Nautilus strategy market bridge closed")
}

fn market_event(data: Data) -> Option<StrategyMarketEvent> {
    match data {
        Data::Quote(quote) => Some(StrategyMarketEvent::Quote(quote)),
        Data::Trade(trade) => Some(StrategyMarketEvent::Trade(trade)),
        Data::BookDeltas(deltas) => Some(StrategyMarketEvent::BookDeltas(Arc::from(deltas))),
        Data::Bar(bar) => Some(StrategyMarketEvent::Bar(bar)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use engine_dylib::hyperliquid::HyperliquidBarInterval;
    use nautilus_model::{
        data::{Bar, QuoteTick, TradeTick},
        enums::AggressorSide,
        identifiers::TradeId,
        instruments::{Instrument, InstrumentAny},
        types::{Price, Quantity},
    };
    use tokio::time::timeout;

    use super::*;
    use crate::{market_data, strategy::CALLBACK_TIMEOUT};

    #[tokio::test]
    async fn native_relay_preserves_mixed_tick_order_for_each_strategy() {
        let (publisher, feed) = market_data::channel();
        let instrument = Arc::new(InstrumentAny::CryptoPerpetual(
            crate::command::instrument().unwrap(),
        ));
        let id = instrument.id();
        let mut relays = HashMap::new();
        let mut start = |bar_type| {
            MarketTransport::create(
                id,
                MarketSource::Live {
                    events: Arc::clone(&feed.strategy_events),
                    instrument: Arc::clone(&instrument),
                },
                bar_type,
                &mut relays,
            )
            .unwrap()
        };
        let fast_type = candle_bar_type(id, HyperliquidBarInterval::OneMinute);
        let slow_type = candle_bar_type(id, HyperliquidBarInterval::FiveMinutes);
        let callbacks = StrategyMarketCallbacks {
            quote: true,
            trade: true,
            bar: true,
            ..StrategyMarketCallbacks::default()
        };
        let mut fast = start(Some(fast_type))
            .activate(callbacks, vec![])
            .await
            .unwrap();
        let mut slow = start(Some(slow_type))
            .activate(callbacks, vec![])
            .await
            .unwrap();
        let mut without_bars = start(None).activate(callbacks, vec![]).await.unwrap();
        let mut quotes_only = start(Some(fast_type))
            .activate(
                StrategyMarketCallbacks {
                    quote: true,
                    ..StrategyMarketCallbacks::default()
                },
                vec![],
            )
            .await
            .unwrap();
        assert!(matches!(
            start(Some(fast_type))
                .activate(StrategyMarketCallbacks::default(), vec![])
                .await
                .unwrap(),
            ActiveMarket::Idle { _relay: Some(_) }
        ));
        let quote = |timestamp: u64| {
            QuoteTick::new(
                id,
                Price::from("50000.0"),
                Price::from("50000.1"),
                Quantity::from("0.001"),
                Quantity::from("0.002"),
                timestamp.into(),
                timestamp.into(),
            )
        };
        let trade = TradeTick::new(
            id,
            Price::from("50000.1"),
            Quantity::from("0.002"),
            AggressorSide::Buy,
            TradeId::from("fixture-1"),
            2.into(),
            2.into(),
        );
        let bar = |bar_type| {
            Bar::new(
                bar_type,
                Price::from("50000.0"),
                Price::from("50000.2"),
                Price::from("50000.0"),
                Price::from("50000.1"),
                Quantity::from("0.003"),
                0.into(),
                2.into(),
            )
        };
        let fast_bar = bar(fast_type);
        let slow_bar = bar(slow_type);
        market_data::publish_fixture(&publisher, &instrument, quote(1));
        market_data::publish_trade_fixture(&publisher, trade);
        market_data::publish_bar_fixture(&publisher, fast_bar);
        market_data::publish_bar_fixture(&publisher, slow_bar);
        market_data::publish_fixture(&publisher, &instrument, quote(3));

        for (strategy, expected_bar) in [
            (&mut fast, Some(fast_bar)),
            (&mut slow, Some(slow_bar)),
            (&mut without_bars, None),
        ] {
            assert!(
                matches!(next(strategy).await, StrategyMarketEvent::Quote(tick) if tick == quote(1))
            );
            assert!(
                matches!(next(strategy).await, StrategyMarketEvent::Trade(tick) if tick == trade)
            );
            if let Some(expected_bar) = expected_bar {
                assert!(
                    matches!(next(strategy).await, StrategyMarketEvent::Bar(bar) if bar == expected_bar)
                );
            }
            assert!(
                matches!(next(strategy).await, StrategyMarketEvent::Quote(tick) if tick == quote(3))
            );
        }

        market_data::publish_fixture(&publisher, &instrument, quote(4));
        assert!(
            matches!(next(&mut fast).await, StrategyMarketEvent::Quote(tick) if tick == quote(4))
        );
        slow.resume();
        market_data::publish_fixture(&publisher, &instrument, quote(5));
        assert!(
            matches!(next(&mut slow).await, StrategyMarketEvent::Quote(tick) if tick == quote(5))
        );

        for _ in 0..=CALLBACK_QUEUE_CAPACITY {
            market_data::publish_trade_fixture(&publisher, trade);
        }
        market_data::publish_fixture(&publisher, &instrument, quote(6));
        for timestamp in [1, 3, 4, 5, 6] {
            assert!(matches!(
                next(&mut quotes_only).await,
                StrategyMarketEvent::Quote(tick) if tick == quote(timestamp)
            ));
        }
        let failure = timeout(CALLBACK_TIMEOUT, fast.next())
            .await
            .unwrap()
            .unwrap_err();
        assert!(failure.to_string().contains("fell behind"), "{failure}");
    }

    async fn next(strategy: &mut ActiveMarket) -> StrategyMarketEvent {
        timeout(CALLBACK_TIMEOUT, strategy.next())
            .await
            .unwrap()
            .unwrap()
    }
}
