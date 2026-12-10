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

#[cfg(test)]
#[path = "hyperliquid/market_stream_tests.rs"]
mod market_stream_tests;

pub use account::{FundingPayment, PositionDetails};
pub use amend::PreparedAmend;
pub use cancel::BatchCancelResult;
pub use execution::{
    DEFAULT_WS_ACTION_LIMIT, MAX_WS_ACTION_LIMIT, OrderIdentity, SubmitError, TestnetExecution,
    TestnetExecutionEvent, TestnetExecutionEvents, TestnetOrder, market_order_price,
    validate_order_price,
};
pub use markets::{TestnetMarketCatalog, request_quote_for, request_testnet_quote};
pub use nautilus_hyperliquid::{
    common::enums::{HyperliquidBarInterval, HyperliquidEnvironment, HyperliquidOrderStatus},
    common::{consts::HYPERLIQUID_POST_ONLY_WOULD_MATCH, parse::DEFAULT_MARKET_SLIPPAGE_BPS},
    config::HyperliquidBookFeed,
    websocket::{
        ExecutionReport, OrderDenial, OrderGate, OrderGateState, OrderGuard,
        messages::{WsBboData, WsBookData, WsLevelData},
        parse::{parse_ws_order_book_deltas_with_sequence, parse_ws_quote_tick},
    },
};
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
    websocket::{HyperliquidWebSocketClient, NautilusWsMessage, SocketState, SocketStateSink},
};
use nautilus_model::{
    data::{Bar, BarSpecification, BarType, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggregationSource, BarAggregation, PriceType},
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

pub const CANDLE_INTERVALS: [HyperliquidBarInterval; 14] = {
    use HyperliquidBarInterval::*;

    [
        OneMinute,
        ThreeMinutes,
        FiveMinutes,
        FifteenMinutes,
        ThirtyMinutes,
        OneHour,
        TwoHours,
        FourHours,
        EightHours,
        TwelveHours,
        OneDay,
        ThreeDays,
        OneWeek,
        OneMonth,
    ]
};

/// Maps a Hyperliquid interval to its external NautilusTrader bar type.
pub fn candle_bar_type(instrument_id: InstrumentId, interval: HyperliquidBarInterval) -> BarType {
    use HyperliquidBarInterval::*;

    let (step, aggregation) = match interval {
        OneMinute => (1, BarAggregation::Minute),
        ThreeMinutes => (3, BarAggregation::Minute),
        FiveMinutes => (5, BarAggregation::Minute),
        FifteenMinutes => (15, BarAggregation::Minute),
        ThirtyMinutes => (30, BarAggregation::Minute),
        OneHour => (1, BarAggregation::Hour),
        TwoHours => (2, BarAggregation::Hour),
        FourHours => (4, BarAggregation::Hour),
        EightHours => (8, BarAggregation::Hour),
        TwelveHours => (12, BarAggregation::Hour),
        OneDay => (1, BarAggregation::Day),
        ThreeDays => (3, BarAggregation::Day),
        OneWeek => (1, BarAggregation::Week),
        OneMonth => (1, BarAggregation::Month),
    };
    BarType::new(
        instrument_id,
        BarSpecification::new(step, aggregation, PriceType::Last),
        AggregationSource::External,
    )
}

pub enum QuoteEvent {
    Quote(QuoteTick),
    Trades(Vec<TradeTick>),
    BookDeltas(OrderBookDeltas),
    Bar(Bar),
    Reconnected,
    Error(String),
}

/// Public Hyperliquid market data using one Nautilus WebSocket per instrument.
pub struct TestnetQuotes {
    client: HyperliquidWebSocketClient,
    awaiting_book_snapshot: bool,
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

    /// Fetches BTC precision and subscribes to quotes, trades and L2 on one connection.
    pub async fn connect_market_for(
        network: HyperliquidEnvironment,
        book_feed: HyperliquidBookFeed,
    ) -> Result<(Self, CryptoPerpetual), Box<dyn Error + Send + Sync>> {
        let http = HyperliquidHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
        let instrument = load_btc_perpetual(network, &http).await?;
        let feed = Self::connect_market_instrument(
            network,
            &InstrumentAny::CryptoPerpetual(instrument.clone()),
            book_feed,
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
        Self::connect_instrument_feeds(network, instrument, None, None, None).await
    }

    /// Subscribes to quotes, trades and L2 for the selected instrument.
    pub async fn connect_market_instrument(
        network: HyperliquidEnvironment,
        instrument: &InstrumentAny,
        book_feed: HyperliquidBookFeed,
    ) -> Result<Self, Box<dyn Error + Send + Sync>> {
        Self::connect_instrument_feeds(network, instrument, Some(book_feed), None, None).await
    }

    pub async fn connect_monitored_market(
        network: HyperliquidEnvironment,
        instrument: Option<&InstrumentAny>,
        book_feed: HyperliquidBookFeed,
        gate: OrderGate,
    ) -> Result<(Self, InstrumentAny), Box<dyn Error + Send + Sync>> {
        let instrument = match instrument {
            Some(instrument) => instrument.clone(),
            None => {
                let http = HyperliquidHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
                InstrumentAny::CryptoPerpetual(load_btc_perpetual(network, &http).await?)
            }
        };
        let feed =
            Self::connect_instrument_feeds(network, &instrument, Some(book_feed), None, Some(gate))
                .await?;
        Ok((feed, instrument))
    }

    #[cfg(feature = "recovery-fixture")]
    #[doc(hidden)]
    pub async fn connect_recovery_market_fixture(
        network: HyperliquidEnvironment,
        instrument: &InstrumentAny,
        endpoint: std::net::SocketAddr,
        book_feed: HyperliquidBookFeed,
        gate: OrderGate,
    ) -> Result<Self, Box<dyn Error + Send + Sync>> {
        if !endpoint.ip().is_loopback() {
            return Err(io::Error::other("Recovery fixture endpoints must use loopback").into());
        }
        Self::connect_instrument_feeds(
            network,
            instrument,
            Some(book_feed),
            Some(format!("ws://{endpoint}")),
            Some(gate),
        )
        .await
    }

    async fn connect_instrument_feeds(
        network: HyperliquidEnvironment,
        instrument: &InstrumentAny,
        book_feed: Option<HyperliquidBookFeed>,
        url: Option<String>,
        gate: Option<OrderGate>,
    ) -> Result<Self, Box<dyn Error + Send + Sync>> {
        markets::ensure_hyperliquid_instrument(instrument)?;
        let instrument_id = instrument.id();
        let mut client = HyperliquidWebSocketClient::new_with_book_feed(
            url,
            network,
            None,
            Default::default(),
            None,
            book_feed.unwrap_or_default(),
        );
        if let Some(gate) = gate {
            client = client.with_state_sink(SocketStateSink::new(move |state| {
                if state == SocketState::Disconnected {
                    gate.close();
                }
            }));
        }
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
                if book_feed.is_some() {
                    client
                        .subscribe_trades(instrument_id)
                        .await
                        .map_err(io::Error::other)?;
                }
                wait_for_subscriptions(&client, 1 + usize::from(book_feed.is_some())).await
            },
        )
        .await?;

        if book_feed.is_some() {
            // The quote/trade handshake is independent of the first book.
            client.subscribe_book(instrument_id).await?;
        }

        Ok(Self {
            client,
            awaiting_book_snapshot: true,
        })
    }

    /// Adds a native candle subscription to this market's existing socket.
    pub async fn subscribe_bars(&self, bar_type: BarType) -> io::Result<()> {
        self.client
            .subscribe_bars(bar_type)
            .await
            .map_err(io::Error::other)
    }

    /// Removes a native candle subscription from this market's existing socket.
    pub async fn unsubscribe_bars(&self, bar_type: BarType) -> io::Result<()> {
        self.client
            .unsubscribe_bars(bar_type)
            .await
            .map_err(io::Error::other)
    }

    pub async fn next_event(&mut self) -> Option<QuoteEvent> {
        while let Some(message) = self.client.next_event().await {
            match message {
                NautilusWsMessage::Quote(quote) => return Some(QuoteEvent::Quote(quote)),
                NautilusWsMessage::Trades(trades) => return Some(QuoteEvent::Trades(trades)),
                NautilusWsMessage::Deltas(deltas) => {
                    // The native l2Book decoder emits a complete snapshot for every update.
                    self.awaiting_book_snapshot = false;
                    return Some(QuoteEvent::BookDeltas(deltas));
                }
                NautilusWsMessage::CompactBook {
                    deltas,
                    is_snapshot,
                    output_gate,
                    ..
                } => {
                    let output = output_gate.lock();
                    if output.is_closed() || (self.awaiting_book_snapshot && !is_snapshot) {
                        continue;
                    }
                    self.awaiting_book_snapshot = false;
                    return Some(QuoteEvent::BookDeltas(deltas));
                }
                NautilusWsMessage::BookInvalid {
                    instrument_id,
                    output_gate,
                } => {
                    if output_gate.is_some_and(|gate| gate.lock().is_closed()) {
                        continue;
                    }
                    self.awaiting_book_snapshot = true;
                    if let Err(error) = self.client.resubscribe_book(instrument_id).await {
                        return Some(QuoteEvent::Error(format!(
                            "Could not resubscribe Hyperliquid L2 book for {instrument_id}: {error}"
                        )));
                    }
                }
                NautilusWsMessage::Candle(bar) => return Some(QuoteEvent::Bar(bar)),
                NautilusWsMessage::Reconnected => {
                    // Nautilus replays subscriptions and starts a new native compact book.
                    self.awaiting_book_snapshot = true;
                    return Some(QuoteEvent::Reconnected);
                }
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
