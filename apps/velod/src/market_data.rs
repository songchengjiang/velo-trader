use std::{sync::Arc, time::Duration};

use engine_dylib::hyperliquid::{HyperliquidEnvironment, QuoteEvent, TestnetQuotes};
use nautilus_model::{data::QuoteTick, instruments::CryptoPerpetual};
use tokio::{
    sync::{oneshot, watch},
    time::{Instant, MissedTickBehavior, interval, sleep, timeout},
};

use crate::reporting::{MarketStatus, Report, Reports};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_DELAY: Duration = Duration::from_secs(5);
const MAX_QUOTE_AGE: Duration = Duration::from_secs(30);

pub type MarketData = watch::Receiver<Option<Snapshot>>;

pub struct Snapshot {
    instrument: Arc<CryptoPerpetual>,
    quote: QuoteTick,
    received: Instant,
}

#[cfg(test)]
pub(crate) fn fixture_quote(instrument: CryptoPerpetual, quote: QuoteTick) -> MarketData {
    watch::channel(Some(Snapshot {
        instrument: Arc::new(instrument),
        quote,
        received: Instant::now(),
    }))
    .1
}

impl Snapshot {
    pub fn fresh(&self) -> Option<(&CryptoPerpetual, QuoteTick)> {
        (self.received.elapsed() < MAX_QUOTE_AGE).then_some((self.instrument.as_ref(), self.quote))
    }
}

pub async fn run_for(
    network: HyperliquidEnvironment,
    quotes: watch::Sender<Option<Snapshot>>,
    mut shutdown: oneshot::Receiver<()>,
    reports: Reports,
    instrument: Option<CryptoPerpetual>,
) {
    loop {
        let connect = async {
            match instrument.clone() {
                Some(instrument) => {
                    TestnetQuotes::connect_with_instrument_for(network, instrument).await
                }
                None => TestnetQuotes::connect_for(network).await,
            }
        };
        let connection = tokio::select! {
            _ = &mut shutdown => return,
            connection = connect => connection,
        };
        let reason = match connection {
            Ok((mut feed, instrument)) => {
                let instrument = Arc::new(instrument);
                let mut health = interval(Duration::from_secs(1));
                health.set_missed_tick_behavior(MissedTickBehavior::Skip);
                let reason = loop {
                    tokio::select! {
                        _ = &mut shutdown => break None,
                        event = feed.next_event() => match event {
                            Some(QuoteEvent::Quote(quote)) if feed.is_active() => {
                                publish(&quotes, &instrument, quote, &reports);
                            }
                            Some(QuoteEvent::Quote(_)) => {}
                            Some(QuoteEvent::Reconnected) => {
                                invalidate(&quotes, "awaiting a fresh BTC quote after reconnect", &reports);
                            }
                            Some(QuoteEvent::Error(error)) => break Some(error),
                            None => break Some(format!("Hyperliquid {network} WebSocket closed")),
                        },
                        _ = health.tick() => {
                            if !feed.is_active() {
                                invalidate(&quotes, &format!("Hyperliquid {network} WebSocket disconnected"), &reports);
                            } else if quotes.borrow().as_ref().is_some_and(|quote| quote.fresh().is_none()) {
                                invalidate(&quotes, &format!("Hyperliquid {network} BTC quote expired"), &reports);
                            }
                        }
                    }
                };
                quotes.send_replace(None);
                let _ = timeout(CLOSE_TIMEOUT, feed.disconnect()).await;
                match reason {
                    Some(reason) => reason,
                    None => return,
                }
            }
            Err(error) => error.to_string(),
        };
        reports.send(Report::Market(MarketStatus::MarketDataUnavailable {
            reason,
        }));
        tokio::select! {
            _ = &mut shutdown => return,
            _ = sleep(RETRY_DELAY) => {}
        }
    }
}

fn publish(
    quotes: &watch::Sender<Option<Snapshot>>,
    instrument: &Arc<CryptoPerpetual>,
    quote: QuoteTick,
    reports: &Reports,
) {
    if quote.instrument_id != instrument.id
        || !quote.bid_price.is_positive()
        || !quote.ask_price.is_positive()
        || quote.ask_price < quote.bid_price
        || quotes
            .borrow()
            .as_ref()
            .is_some_and(|current| quote.ts_event < current.quote.ts_event)
    {
        return;
    }
    let previous = quotes.send_replace(Some(Snapshot {
        instrument: Arc::clone(instrument),
        quote,
        received: Instant::now(),
    }));
    if previous.is_none() {
        reports.send(Report::Market(MarketStatus::MarketDataReady { quote }));
    }
}

fn invalidate(quotes: &watch::Sender<Option<Snapshot>>, reason: &str, reports: &Reports) {
    if quotes.send_replace(None).is_some() {
        reports.send(Report::Market(MarketStatus::MarketDataUnavailable {
            reason: reason.into(),
        }));
    }
}
