use std::{collections::HashMap, error::Error, io, sync::OnceLock};

use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_hyperliquid::{
    common::{
        consts::{ASSET_INDEX_INFO_KEY, HYPERLIQUID_VENUE},
        enums::HyperliquidEnvironment,
    },
    http::{
        HyperliquidHttpClient,
        client::HyperliquidRawHttpClient,
        models::{HyperliquidL2Book, HyperliquidLevel, PerpMeta},
        parse::{HyperliquidInstrumentDef, HyperliquidMarketType, parse_perp_instruments},
        query::InfoRequest,
    },
    websocket::{
        messages::{WsBboData, WsLevelData},
        parse::parse_ws_quote_tick,
    },
};
use nautilus_model::{
    data::QuoteTick,
    instruments::{Instrument, InstrumentAny},
};
use rust_decimal::Decimal;

use super::{HTTP_TIMEOUT_SECS, info_step, set_perp_max_leverage};

type MarketError = Box<dyn Error + Send + Sync>;

/// Snapshot of active, addressable instruments from one Hyperliquid network.
#[derive(Debug)]
pub struct TestnetMarketCatalog {
    network: HyperliquidEnvironment,
    instruments: Vec<InstrumentAny>,
}

impl TestnetMarketCatalog {
    #[cfg(feature = "recovery-fixture")]
    pub(super) fn recovery_fixture(
        network: HyperliquidEnvironment,
        instruments: Vec<InstrumentAny>,
    ) -> Self {
        Self {
            network,
            instruments,
        }
    }

    /// Discovers testnet markets without account credentials.
    pub async fn load() -> Result<Self, MarketError> {
        Self::load_for(HyperliquidEnvironment::Testnet).await
    }

    /// Discovers markets on the selected public network without account credentials.
    pub async fn load_for(network: HyperliquidEnvironment) -> Result<Self, MarketError> {
        let http = HyperliquidHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
        let raw = HyperliquidRawHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
        Self::load_with_clients(&http, &raw).await
    }

    async fn load_with_clients(
        http: &HyperliquidHttpClient,
        raw: &HyperliquidRawHttpClient,
    ) -> Result<Self, MarketError> {
        let network = raw.environment();
        let mut definitions = info_step(
            network,
            &format!("Hyperliquid {network} market discovery"),
            http.request_instrument_defs(),
        )
        .await?;
        if !definitions
            .iter()
            .any(|def| def.active && !def.is_hip3 && def.raw_symbol.as_str() == "BTC")
        {
            // The adapter treats unavailable metadata endpoints as optional.
            // Check the public standard-perp endpoint separately for the default market
            // and to retain the underlying error when no family is available.
            match standard_perp_definitions(raw).await {
                Ok(standard) => {
                    definitions.retain(|def| {
                        def.is_hip3 || !matches!(def.market_type, HyperliquidMarketType::Perp)
                    });
                    definitions.extend(standard);
                }
                Err(error) if !definitions.iter().any(|def| def.active) => return Err(error),
                Err(_) => {}
            }
        }
        Self::from_definitions(network, http, definitions)
    }

    fn from_definitions(
        network: HyperliquidEnvironment,
        http: &HyperliquidHttpClient,
        mut definitions: Vec<HyperliquidInstrumentDef>,
    ) -> Result<Self, MarketError> {
        definitions.retain(|def| def.active);
        let max_leverages: HashMap<_, _> = definitions
            .iter()
            .filter_map(|def| def.max_leverage.map(|leverage| (def.symbol, leverage)))
            .collect();
        let now = get_atomic_clock_realtime().get_time_ns();
        let mut instruments = http.convert_defs(definitions);
        instruments.retain(|instrument| {
            is_open(instrument, now)
                && instrument
                    .info()
                    .and_then(|info| info.get_u64(ASSET_INDEX_INFO_KEY))
                    .is_some_and(|asset_index| u32::try_from(asset_index).is_ok())
        });
        for instrument in &mut instruments {
            if let InstrumentAny::CryptoPerpetual(perp) = instrument {
                let max_leverage = max_leverages.get(&perp.id.symbol.inner()).copied();
                set_perp_max_leverage(perp, max_leverage);
            }
        }
        instruments.sort_by_key(Instrument::id);
        if instruments.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("Hyperliquid {network} returned no active markets"),
            )
            .into());
        }
        Ok(Self {
            network,
            instruments,
        })
    }

    /// The network that supplied the catalog's instrument metadata.
    pub fn network(&self) -> HyperliquidEnvironment {
        self.network
    }

    pub fn instruments(&self) -> &[InstrumentAny] {
        &self.instruments
    }

    /// Resolves a venue coin, spot pair, Nautilus symbol, or full Nautilus instrument ID.
    pub fn resolve(&self, market: &str) -> io::Result<&InstrumentAny> {
        let market = market.trim();
        let now = get_atomic_clock_realtime().get_time_ns();
        let mut matches = self
            .instruments
            .iter()
            .filter(|instrument| is_open(instrument, now) && matches_market(instrument, market));
        let Some(instrument) = matches.next() else {
            let network = self.network;
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "Market '{market}' is unavailable in Hyperliquid {network} metadata. Use 'query instruments' for active markets."
                ),
            ));
        };
        if matches.next().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("Market '{market}' is ambiguous. Use its exact venue coin."),
            ));
        }
        Ok(instrument)
    }
}

async fn standard_perp_definitions(
    http: &HyperliquidRawHttpClient,
) -> Result<Vec<HyperliquidInstrumentDef>, MarketError> {
    let network = http.environment();
    let response = info_step(
        network,
        &format!("Hyperliquid {network} standard perpetual metadata (meta)"),
        http.send_info_request_raw(&InfoRequest::meta()),
    )
    .await?;
    let meta: PerpMeta = serde_json::from_value(response)?;
    if meta.collateral_token.is_some_and(|token| token != 0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Unexpected collateral in Hyperliquid {network} standard perpetual metadata"),
        )
        .into());
    }
    Ok(parse_perp_instruments(&meta, 0).map_err(io::Error::other)?)
}

fn matches_market(instrument: &InstrumentAny, selector: &str) -> bool {
    if instrument
        .raw_symbol()
        .as_str()
        .eq_ignore_ascii_case(selector)
        || instrument.symbol().as_str().eq_ignore_ascii_case(selector)
        || selector.rsplit_once('.').is_some_and(|(symbol, venue)| {
            venue.eq_ignore_ascii_case("HYPERLIQUID")
                && instrument.symbol().as_str().eq_ignore_ascii_case(symbol)
        })
    {
        return true;
    }
    if let (InstrumentAny::CurrencyPair(pair), Some((base, quote))) =
        (instrument, selector.split_once('/'))
    {
        return pair.base_currency.code.as_str().eq_ignore_ascii_case(base)
            && pair
                .quote_currency
                .code
                .as_str()
                .eq_ignore_ascii_case(quote);
    }
    false
}

fn is_open(instrument: &InstrumentAny, now: UnixNanos) -> bool {
    // The adapter uses zero for outcome markets without a published expiry.
    instrument
        .expiration_ns()
        .is_none_or(|expiry| expiry.as_u64() == 0 || expiry > now)
}

pub(super) fn ensure_hyperliquid_instrument(instrument: &InstrumentAny) -> io::Result<()> {
    if instrument.id().venue != *HYPERLIQUID_VENUE
        || !matches!(
            instrument,
            InstrumentAny::CryptoPerpetual(_)
                | InstrumentAny::CurrencyPair(_)
                | InstrumentAny::BinaryOption(_)
        )
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Expected a Hyperliquid perpetual, spot pair or outcome market",
        ));
    }
    if !is_open(instrument, get_atomic_clock_realtime().get_time_ns()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "The Hyperliquid market has expired",
        ));
    }
    Ok(())
}

/// Fetches the current top of book for a discovered market using the public testnet endpoint.
pub async fn request_testnet_quote(instrument: &InstrumentAny) -> Result<QuoteTick, MarketError> {
    request_quote_for(HyperliquidEnvironment::Testnet, instrument).await
}

/// Fetches the current top of book from the selected public network.
pub async fn request_quote_for(
    network: HyperliquidEnvironment,
    instrument: &InstrumentAny,
) -> Result<QuoteTick, MarketError> {
    request_quote(quote_client(network)?, instrument).await
}

impl super::TestnetExecution {
    /// Fetches a two-sided quote for the selected instrument before reducing its position.
    pub async fn request_close_quote(&self) -> Result<QuoteTick, MarketError> {
        #[cfg(feature = "recovery-fixture")]
        if let Some(http) = &self.recovery_fixture_info {
            return request_quote(http, self.instrument()).await;
        }
        request_quote_for(self.network(), self.instrument()).await
    }
}

fn quote_client(
    network: HyperliquidEnvironment,
) -> Result<&'static HyperliquidRawHttpClient, MarketError> {
    static MAINNET: OnceLock<HyperliquidRawHttpClient> = OnceLock::new();
    static TESTNET: OnceLock<HyperliquidRawHttpClient> = OnceLock::new();
    let client = match network {
        HyperliquidEnvironment::Mainnet => &MAINNET,
        HyperliquidEnvironment::Testnet => &TESTNET,
    };
    if let Some(http) = client.get() {
        return Ok(http);
    }
    let http = HyperliquidRawHttpClient::new(network, HTTP_TIMEOUT_SECS, None)?;
    Ok(client.get_or_init(|| http))
}

async fn request_quote(
    http: &HyperliquidRawHttpClient,
    instrument: &InstrumentAny,
) -> Result<QuoteTick, MarketError> {
    ensure_hyperliquid_instrument(instrument)?;
    let coin = instrument.raw_symbol();
    let network = http.environment();
    let book = info_step(
        network,
        &format!("Hyperliquid {network} order book"),
        http.info_l2_book(coin.as_str()),
    )
    .await?;
    book_quote(book, instrument)
}

fn book_quote(
    book: HyperliquidL2Book,
    instrument: &InstrumentAny,
) -> Result<QuoteTick, MarketError> {
    if book.coin != instrument.raw_symbol().inner() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Hyperliquid returned the order book for a different market",
        )
        .into());
    }
    let [bids, asks] = book.levels.as_slice() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Hyperliquid order book did not contain bid and ask arrays",
        )
        .into());
    };
    let (Some(bid), Some(ask)) = (bids.first(), asks.first()) else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "Hyperliquid order book has no two-sided quote",
        )
        .into());
    };
    if bid.px <= Decimal::ZERO
        || ask.px < bid.px
        || bid.sz <= Decimal::ZERO
        || ask.sz <= Decimal::ZERO
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Hyperliquid returned an invalid top of book",
        )
        .into());
    }
    let bbo = WsBboData {
        coin: book.coin,
        time: book.time,
        bbo: [Some(quote_level(bid)), Some(quote_level(ask))],
    };
    Ok(parse_ws_quote_tick(
        &bbo,
        instrument,
        get_atomic_clock_realtime().get_time_ns(),
    )?)
}

fn quote_level(level: &HyperliquidLevel) -> WsLevelData {
    WsLevelData {
        px: level.px,
        sz: level.sz,
        n: 0,
    }
}

#[cfg(test)]
mod tests;
