use std::{
    collections::HashMap,
    future::pending,
    io,
    sync::{Arc, Weak},
};

use engine_dylib::StrategyMarketBridge;
use nautilus_model::{
    data::{QuoteTick, TradeTick},
    identifiers::InstrumentId,
};
use tokio::{
    sync::{broadcast, mpsc, watch},
    time::{Instant, Interval, MissedTickBehavior, interval_at},
};

use super::{FIXTURE_INTERVAL, MarketSource};
use crate::market_data::{SharedStrategyFeed, StrategyMarketEvent};

const CALLBACK_QUEUE_CAPACITY: usize = 4096;

pub(super) enum MarketTransport {
    Fixture,
    Live(Arc<LiveMarketRelay>),
}

pub(super) enum ActiveMarket {
    Fixture {
        ticks: std::vec::IntoIter<(QuoteTick, TradeTick)>,
        pending_trade: Option<TradeTick>,
        clock: Interval,
    },
    Live {
        events: broadcast::Receiver<StrategyMarketEvent>,
        _relay: Arc<LiveMarketRelay>,
    },
}

pub(super) struct LiveMarketRelay {
    events: broadcast::Receiver<StrategyMarketEvent>,
    ready: watch::Receiver<Option<Result<(), Arc<str>>>>,
    input_lease: Arc<mpsc::UnboundedSender<StrategyMarketEvent>>,
    _feed: Option<Arc<SharedStrategyFeed>>,
}

impl MarketTransport {
    pub(super) fn create(
        instrument_id: InstrumentId,
        source: MarketSource,
        relays: &mut HashMap<InstrumentId, Weak<LiveMarketRelay>>,
    ) -> io::Result<Self> {
        if matches!(source, MarketSource::Fixture) {
            return Ok(Self::Fixture);
        }

        relays.retain(|_, relay| relay.strong_count() > 0);
        if let Some(relay) = relays.get(&instrument_id).and_then(Weak::upgrade)
            && !relay.input_lease.is_closed()
        {
            return Ok(Self::Live(relay));
        }

        let (source, instrument, feed) = match source {
            MarketSource::Fixture => unreachable!("paper market was handled above"),
            MarketSource::Live { events, instrument } => (events, instrument, None),
            MarketSource::Selected {
                network,
                instrument,
                feeds,
            } => {
                let (events, feed) = feeds.subscribe(network, Arc::clone(&instrument));
                (events, instrument, Some(feed))
            }
        };
        let (mut input, input_lease) = source.subscribe()?;
        let (output, events) = broadcast::channel(CALLBACK_QUEUE_CAPACITY);
        let (initialized, ready) = watch::channel(None);
        // The Nautilus kernel and its message bus are confined to this thread.
        // Every input reaches DataEngine before the callbacks are sent to TS.
        std::thread::Builder::new()
            .name(format!("velo-market-{instrument_id}"))
            .spawn(move || {
                let mut bridge = match StrategyMarketBridge::new(instrument.as_ref().clone()) {
                    Ok(bridge) => bridge,
                    Err(error) => {
                        initialized.send_replace(Some(Err(Arc::from(error.to_string()))));
                        return;
                    }
                };
                initialized.send_replace(Some(Ok(())));
                drop(initialized);
                while let Some(event) = input.blocking_recv() {
                    let callback = match event {
                        StrategyMarketEvent::Quote(quote) => {
                            bridge.process_quote(quote).map(StrategyMarketEvent::Quote)
                        }
                        StrategyMarketEvent::Trade(trade) => {
                            bridge.process_trade(trade).map(StrategyMarketEvent::Trade)
                        }
                        unavailable @ StrategyMarketEvent::Unavailable(_) => Some(unavailable),
                    };
                    if let Some(callback) = callback {
                        let _ = output.send(callback);
                    }
                }
            })?;

        let relay = Arc::new(LiveMarketRelay {
            events,
            ready,
            input_lease,
            _feed: feed,
        });
        relays.insert(instrument_id, Arc::downgrade(&relay));
        Ok(Self::Live(relay))
    }

    pub(super) async fn activate(self) -> io::Result<ActiveMarket> {
        match self {
            Self::Fixture => {
                let ticks = tokio::task::spawn_blocking(engine_dylib::strategy_fixture_ticks)
                    .await
                    .map_err(io::Error::other)?
                    .map_err(io::Error::other)?;
                let mut clock = interval_at(Instant::now() + FIXTURE_INTERVAL, FIXTURE_INTERVAL);
                clock.set_missed_tick_behavior(MissedTickBehavior::Delay);
                Ok(ActiveMarket::Fixture {
                    ticks: ticks.into_iter(),
                    pending_trade: None,
                    clock,
                })
            }
            Self::Live(relay) => {
                let mut ready = relay.ready.clone();
                let result = ready.wait_for(Option::is_some).await.map_err(|_| {
                    io::Error::other("Nautilus strategy market bridge stopped during startup")
                })?;
                if let Some(Err(error)) = result.as_ref() {
                    return Err(io::Error::other(error.to_string()));
                }
                Ok(ActiveMarket::Live {
                    events: relay.events.resubscribe(),
                    _relay: relay,
                })
            }
        }
    }
}

impl ActiveMarket {
    pub(super) fn resume(&mut self) {
        if let Self::Live { events, .. } = self {
            *events = events.resubscribe();
        }
    }

    pub(super) async fn next(&mut self) -> io::Result<StrategyMarketEvent> {
        match self {
            Self::Fixture {
                ticks,
                pending_trade,
                clock,
            } => {
                if let Some(trade) = pending_trade.take() {
                    return Ok(StrategyMarketEvent::Trade(trade));
                }
                let Some(&(quote, trade)) = ticks.as_slice().first() else {
                    return pending().await;
                };
                clock.tick().await;
                ticks.next();
                *pending_trade = Some(trade);
                Ok(StrategyMarketEvent::Quote(quote))
            }
            Self::Live { events, .. } => match events.recv().await {
                Ok(event) => Ok(event),
                Err(broadcast::error::RecvError::Lagged(count)) => Err(io::Error::other(format!(
                    "Strategy host fell behind the Nautilus market callbacks by {count} events"
                ))),
                Err(broadcast::error::RecvError::Closed) => {
                    Err(io::Error::other("Nautilus strategy market bridge closed"))
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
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
        let mut start = || {
            MarketTransport::create(
                id,
                MarketSource::Live {
                    events: Arc::clone(&feed.strategy_events),
                    instrument: Arc::clone(&instrument),
                },
                &mut relays,
            )
            .unwrap()
        };
        let mut fast = start().activate().await.unwrap();
        let mut slow = start().activate().await.unwrap();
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
        market_data::publish_fixture(&publisher, &instrument, quote(1));
        market_data::publish_trade_fixture(&publisher, trade);
        market_data::publish_fixture(&publisher, &instrument, quote(3));

        for strategy in [&mut fast, &mut slow] {
            assert!(
                matches!(next(strategy).await, StrategyMarketEvent::Quote(tick) if tick == quote(1))
            );
            assert!(
                matches!(next(strategy).await, StrategyMarketEvent::Trade(tick) if tick == trade)
            );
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
    }

    async fn next(strategy: &mut ActiveMarket) -> StrategyMarketEvent {
        timeout(CALLBACK_TIMEOUT, strategy.next())
            .await
            .unwrap()
            .unwrap()
    }
}
