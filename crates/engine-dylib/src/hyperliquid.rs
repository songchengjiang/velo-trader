mod account;

use std::{error::Error, io};

mod execution;

pub use execution::{SubmitError, TestnetExecution, TestnetOrder};

use nautilus_hyperliquid::{
    common::enums::HyperliquidEnvironment,
    http::HyperliquidHttpClient,
    websocket::{HyperliquidWebSocketClient, NautilusWsMessage},
};
use nautilus_model::{
    data::QuoteTick,
    identifiers::InstrumentId,
    instruments::{CryptoPerpetual, InstrumentAny},
};

const BTC_PERPETUAL: &str = "BTC-USD-PERP.HYPERLIQUID";
const HTTP_TIMEOUT_SECS: u64 = 10;

pub enum QuoteEvent {
    Quote(QuoteTick),
    Reconnected,
    Error(String),
}

/// Public best bid and offer for Hyperliquid's BTC perpetual on testnet.
pub struct TestnetQuotes {
    client: HyperliquidWebSocketClient,
}

impl TestnetQuotes {
    /// Fetches the venue's instrument precision before subscribing over WebSocket.
    pub async fn connect() -> Result<(Self, CryptoPerpetual), Box<dyn Error + Send + Sync>> {
        let environment = HyperliquidEnvironment::Testnet;
        let instrument_id = InstrumentId::from(BTC_PERPETUAL);
        let http = HyperliquidHttpClient::new(environment, HTTP_TIMEOUT_SECS, None)?;
        let instrument = http
            .request_instruments()
            .await?
            .into_iter()
            .find_map(|instrument| match instrument {
                InstrumentAny::CryptoPerpetual(perpetual) if perpetual.id == instrument_id => {
                    Some(perpetual)
                }
                _ => None,
            })
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "BTC perpetual missing from Hyperliquid testnet metadata",
                )
            })?;

        let mut client =
            HyperliquidWebSocketClient::new(None, environment, None, Default::default(), None);
        client.cache_instruments(vec![InstrumentAny::CryptoPerpetual(instrument.clone())]);
        client.connect().await?;
        if let Err(error) = client.subscribe_quotes(instrument_id).await {
            let _ = client.disconnect().await;
            return Err(error.into());
        }

        Ok((Self { client }, instrument))
    }

    pub async fn next_event(&mut self) -> Option<QuoteEvent> {
        while let Some(message) = self.client.next_event().await {
            match message {
                NautilusWsMessage::Quote(quote) => return Some(QuoteEvent::Quote(quote)),
                NautilusWsMessage::Reconnected => return Some(QuoteEvent::Reconnected),
                NautilusWsMessage::Error(error) => return Some(QuoteEvent::Error(error)),
                _ => {}
            }
        }
        None
    }

    pub async fn disconnect(&mut self) -> Result<(), Box<dyn Error + Send + Sync>> {
        self.client.disconnect().await.map_err(Into::into)
    }

    pub fn is_active(&self) -> bool {
        self.client.is_active()
    }
}
