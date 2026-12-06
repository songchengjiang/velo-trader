use std::{error::Error, fmt, future::Future, io, time::Duration};

mod account;
mod amend;
mod cancel;
mod execution;
mod margin;
mod markets;
mod position_protection;
mod protection;
mod scale;
mod trailing;
mod twap;

pub use account::{FundingPayment, PositionDetails};
pub use amend::PreparedAmend;
pub use cancel::BatchCancelResult;
pub use execution::{
    OrderIdentity, SubmitError, TestnetExecution, TestnetExecutionEvents, TestnetOrder,
};
pub use markets::{TestnetMarketCatalog, request_quote_for, request_testnet_quote};
pub use nautilus_hyperliquid::common::enums::{HyperliquidEnvironment, HyperliquidOrderStatus};
pub use position_protection::PositionProtectionOrder;
pub use protection::{BracketOutcome, ProtectionKind, ProtectionOutcome, ProtectionSpec};
pub use scale::{MAX_SCALE_ORDERS, scale_limit_price};
pub use trailing::TrailingRetracement;
pub use twap::TwapHistoryEntry;

use nautilus_core::params::Params;
use nautilus_hyperliquid::{
    common::consts::info_url,
    http::{
        HyperliquidHttpClient, client::HyperliquidRawHttpClient, error::Error as HyperliquidError,
        models::PerpMeta, parse::parse_perp_instruments, query::InfoRequest,
    },
    websocket::{HyperliquidWebSocketClient, NautilusWsMessage},
};
use nautilus_model::{
    data::{QuoteTick, TradeTick},
    identifiers::InstrumentId,
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
};

const BTC_PERPETUAL: &str = "BTC-USD-PERP.HYPERLIQUID";
const HTTP_TIMEOUT_SECS: u64 = 10;
const HTTP_INIT_TIMEOUT: Duration = Duration::from_secs(12);
const WS_INIT_TIMEOUT: Duration = Duration::from_secs(17);
const SUBSCRIPTION_TIMEOUT: Duration = Duration::from_secs(5);

async fn init_step<T, E: fmt::Display>(
    stage: &str,
    budget: Duration,
    future: impl Future<Output = Result<T, E>>,
) -> io::Result<T> {
    tokio::time::timeout(budget, future)
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("{stage} timed out after {}s", budget.as_secs()),
            )
        })?
        .map_err(|error| io::Error::other(format!("{stage}: {error}")))
}

async fn info_step<T>(
    network: HyperliquidEnvironment,
    stage: &str,
    request: impl Future<Output = Result<T, HyperliquidError>>,
) -> io::Result<T> {
    let url = info_url(network);
    init_step(stage, HTTP_INIT_TIMEOUT, async {
        request.await.map_err(|error| match error {
            HyperliquidError::Http {
                status: 403,
                message,
            } if message.contains("CloudFront") => {
                format!("HTTP 403 from {url} (CloudFront error page)")
            }
            HyperliquidError::Http { status, .. } => {
                format!("HTTP {status} from {url}")
            }
            other => other.to_string(),
        })
    })
    .await
}

async fn wait_for_subscriptions(
    socket: &HyperliquidWebSocketClient,
    count: usize,
) -> io::Result<()> {
    while socket.subscription_count() < count {
        if !socket.is_active() {
            return Err(io::Error::other(
                "WebSocket disconnected before subscription confirmation",
            ));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

async fn load_btc_perpetual(
    network: HyperliquidEnvironment,
    http: &HyperliquidHttpClient,
) -> Result<CryptoPerpetual, Box<dyn Error + Send + Sync>> {
    let raw = HyperliquidRawHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
    let response = info_step(
        network,
        &format!("Hyperliquid {network} BTC perpetual metadata (meta)"),
        raw.send_info_request_raw(&InfoRequest::meta()),
    )
    .await?;
    let meta: PerpMeta = serde_json::from_value(response).map_err(|error| {
        io::Error::other(format!(
            "Invalid Hyperliquid {network} perpetual metadata: {error}"
        ))
    })?;
    btc_perpetual_from_meta(http, &meta)
}

fn btc_perpetual_from_meta(
    http: &HyperliquidHttpClient,
    meta: &PerpMeta,
) -> Result<CryptoPerpetual, Box<dyn Error + Send + Sync>> {
    // The Nautilus standard perp parser uses the default dex's USDC collateral.
    if meta.collateral_token.is_some_and(|token| token != 0) {
        return Err(io::Error::other(
            "Unexpected collateral in Hyperliquid standard perpetual metadata",
        )
        .into());
    }
    let defs = parse_perp_instruments(meta, 0).map_err(io::Error::other)?;
    let instrument_id = InstrumentId::from(BTC_PERPETUAL);
    let defs: Vec<_> = defs
        .into_iter()
        .filter(|def| def.raw_symbol.as_str() == "BTC" && def.active)
        .collect();
    let max_leverage = defs.first().and_then(|def| def.max_leverage);
    let mut instrument = http
        .convert_defs(defs)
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
                "Active BTC perpetual missing from Hyperliquid metadata",
            )
        })?;
    set_perp_max_leverage(&mut instrument, max_leverage);
    Ok(instrument)
}

fn set_perp_max_leverage(instrument: &mut CryptoPerpetual, max_leverage: Option<u32>) {
    if let Some(max_leverage) = max_leverage.filter(|maximum| *maximum > 0) {
        let mut info = instrument.info.as_deref().cloned().unwrap_or_default();
        info.insert(
            margin::MAX_LEVERAGE_INFO_KEY.to_owned(),
            max_leverage.into(),
        );
        instrument.info = Some(Params::new(info));
    }
}

pub enum QuoteEvent {
    Quote(QuoteTick),
    Trades(Vec<TradeTick>),
    Reconnected,
    Error(String),
}

/// Public best bid and offer and optional trades for a Hyperliquid market.
pub struct TestnetQuotes {
    client: HyperliquidWebSocketClient,
}

impl TestnetQuotes {
    /// Fetches the venue's instrument precision before subscribing over WebSocket.
    pub async fn connect() -> Result<(Self, CryptoPerpetual), Box<dyn Error + Send + Sync>> {
        Self::connect_for(HyperliquidEnvironment::Testnet).await
    }

    /// Fetches the selected network's BTC instrument before subscribing over WebSocket.
    pub async fn connect_for(
        network: HyperliquidEnvironment,
    ) -> Result<(Self, CryptoPerpetual), Box<dyn Error + Send + Sync>> {
        let http = HyperliquidHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
        Self::connect_with_instrument_for(network, load_btc_perpetual(network, &http).await?).await
    }

    /// Fetches BTC precision and subscribes to both quotes and trades on one connection.
    pub async fn connect_market_for(
        network: HyperliquidEnvironment,
    ) -> Result<(Self, CryptoPerpetual), Box<dyn Error + Send + Sync>> {
        let http = HyperliquidHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
        let instrument = load_btc_perpetual(network, &http).await?;
        let feed = Self::connect_market_instrument(
            network,
            &InstrumentAny::CryptoPerpetual(instrument.clone()),
        )
        .await?;
        Ok((feed, instrument))
    }

    /// Subscribes using the BTC perpetual metadata already loaded during execution startup.
    pub async fn connect_with_instrument(
        instrument: CryptoPerpetual,
    ) -> Result<(Self, CryptoPerpetual), Box<dyn Error + Send + Sync>> {
        Self::connect_with_instrument_for(HyperliquidEnvironment::Testnet, instrument).await
    }

    /// Subscribes on the selected network using its previously loaded BTC metadata.
    pub async fn connect_with_instrument_for(
        network: HyperliquidEnvironment,
        instrument: CryptoPerpetual,
    ) -> Result<(Self, CryptoPerpetual), Box<dyn Error + Send + Sync>> {
        let instrument_id = InstrumentId::from(BTC_PERPETUAL);
        if instrument.id != instrument_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Expected Hyperliquid BTC perpetual metadata",
            )
            .into());
        }
        let quotes =
            Self::connect_instrument(network, &InstrumentAny::CryptoPerpetual(instrument.clone()))
                .await?;
        Ok((quotes, instrument))
    }

    /// Subscribes to the venue coin from an already-discovered instrument.
    pub async fn connect_for_instrument(
        instrument: &InstrumentAny,
    ) -> Result<Self, Box<dyn Error + Send + Sync>> {
        Self::connect_instrument(HyperliquidEnvironment::Testnet, instrument).await
    }

    /// Subscribes on the selected network using an already-discovered instrument.
    pub async fn connect_instrument(
        network: HyperliquidEnvironment,
        instrument: &InstrumentAny,
    ) -> Result<Self, Box<dyn Error + Send + Sync>> {
        Self::connect_instrument_feeds(network, instrument, false).await
    }

    /// Subscribes to quotes and trades for an existing instrument on one connection.
    pub async fn connect_market_instrument(
        network: HyperliquidEnvironment,
        instrument: &InstrumentAny,
    ) -> Result<Self, Box<dyn Error + Send + Sync>> {
        Self::connect_instrument_feeds(network, instrument, true).await
    }

    async fn connect_instrument_feeds(
        network: HyperliquidEnvironment,
        instrument: &InstrumentAny,
        include_trades: bool,
    ) -> Result<Self, Box<dyn Error + Send + Sync>> {
        markets::ensure_hyperliquid_instrument(instrument)?;
        let instrument_id = instrument.id();
        let mut client =
            HyperliquidWebSocketClient::new(None, network, None, Default::default(), None);
        client.cache_instrument(instrument.clone());
        init_step(
            &format!("Hyperliquid {network} market WebSocket handshake"),
            WS_INIT_TIMEOUT,
            client.connect(),
        )
        .await?;
        init_step(
            &format!("Hyperliquid {network} market subscription"),
            SUBSCRIPTION_TIMEOUT,
            async {
                client
                    .subscribe_quotes(instrument_id)
                    .await
                    .map_err(io::Error::other)?;
                if include_trades {
                    client
                        .subscribe_trades(instrument_id)
                        .await
                        .map_err(io::Error::other)?;
                }
                wait_for_subscriptions(&client, 1 + usize::from(include_trades)).await
            },
        )
        .await?;

        Ok(Self { client })
    }

    pub async fn next_event(&mut self) -> Option<QuoteEvent> {
        while let Some(message) = self.client.next_event().await {
            match message {
                NautilusWsMessage::Quote(quote) => return Some(QuoteEvent::Quote(quote)),
                NautilusWsMessage::Trades(trades) => return Some(QuoteEvent::Trades(trades)),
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
