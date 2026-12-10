//! Layer 2: Pluggable historical market-data decoders converting raw [`Frame`]s into
//! validated Nautilus `OrderBookDeltas` + `QuoteTick` pairs.

use nautilus_core::UnixNanos;
use nautilus_hyperliquid::websocket::{
    messages::{WsBboData, WsBookData, WsLevelData},
    parse::{parse_ws_order_book_deltas_with_sequence, parse_ws_quote_tick},
};
use nautilus_model::{
    data::{OrderBookDeltas, QuoteTick},
    identifiers::{InstrumentId, Symbol},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use rust_decimal::Decimal;

use crate::reader::{Frame, Level, ReplayError};

/// Validated Nautilus market data pair produced from a single historical Parquet row.
#[derive(Clone, Debug)]
pub struct DecodedFrame {
    pub sequence: u64,
    pub time_ms: u64,
    pub deltas: OrderBookDeltas,
    pub quote: QuoteTick,
}

/// Venue-extensible historical market data decoder.
pub trait HistoricalDataDecoder: Send + Sync {
    /// Returns the Nautilus instrument definition associated with this historical dataset.
    fn instrument(&self) -> &InstrumentAny;

    /// Validates and decodes one raw Parquet [`Frame`] into Nautilus `OrderBookDeltas` + `QuoteTick`.
    fn decode_frame(&self, frame: &Frame) -> Result<DecodedFrame, ReplayError>;
}

impl HistoricalDataDecoder for Box<dyn HistoricalDataDecoder> {
    fn instrument(&self) -> &InstrumentAny {
        (**self).instrument()
    }

    fn decode_frame(&self, frame: &Frame) -> Result<DecodedFrame, ReplayError> {
        (**self).decode_frame(frame)
    }
}

/// Resolves the default L2 Parquet decoder for a given venue without coupling callers
/// to venue-specific decoder implementations.
pub fn default_decoder_for_venue(
    venue: nautilus_model::identifiers::Venue,
) -> Result<Box<dyn HistoricalDataDecoder>, ReplayError> {
    let inst = InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(InstrumentId::from(format!("BTC-USD-PERP.{venue}").as_str()))
            .raw_symbol(Symbol::from("BTC"))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDC())
            .settlement_currency(Currency::USDC())
            .is_inverse(false)
            .price_precision(1)
            .size_precision(5)
            .price_increment(Price::from("0.1"))
            .size_increment(Quantity::from("0.00001"))
            .margin_init(Decimal::ONE)
            .ts_event(0.into())
            .ts_init(0.into())
            .build()
            .map_err(|e| ReplayError::Instrument(e.to_string()))?,
    );
    Ok(Box::new(HyperliquidL2ParquetDecoder::with_instrument(inst)))
}

/// Decoder for Hyperliquid L2 Parquet recordings (`BTC-USD-PERP.HYPERLIQUID` default).
#[derive(Clone, Debug)]
pub struct HyperliquidL2ParquetDecoder {
    instrument: InstrumentAny,
}

impl HyperliquidL2ParquetDecoder {
    /// Creates a decoder for the default recorded Hyperliquid BTC perpetual
    /// (1-decimal price precision, 5-decimal size precision).
    pub fn default_btc_perp() -> Result<Self, ReplayError> {
        let inst = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"))
                .raw_symbol(Symbol::from("BTC"))
                .base_currency(Currency::BTC())
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(1)
                .size_precision(5)
                .price_increment(Price::from("0.1"))
                .size_increment(Quantity::from("0.00001"))
                .margin_init(Decimal::ONE)
                .ts_event(0.into())
                .ts_init(0.into())
                .build()
                .map_err(|e| ReplayError::Instrument(e.to_string()))?,
        );
        Ok(Self { instrument: inst })
    }

    /// Creates a decoder using an explicit Nautilus [`InstrumentAny`].
    #[must_use]
    pub const fn with_instrument(instrument: InstrumentAny) -> Self {
        Self { instrument }
    }
}

impl HistoricalDataDecoder for HyperliquidL2ParquetDecoder {
    fn instrument(&self) -> &InstrumentAny {
        &self.instrument
    }

    fn decode_frame(&self, frame: &Frame) -> Result<DecodedFrame, ReplayError> {
        let invalid = |reason: String| ReplayError::Row {
            sequence: frame.sequence,
            reason,
        };
        let convert_side = |side: &[Level]| {
            side.iter()
                .map(|level| convert_level(level, &self.instrument))
                .collect::<Result<Vec<_>, String>>()
                .map_err(invalid)
        };
        let bids = convert_side(&frame.levels[0])?;
        let asks = convert_side(&frame.levels[1])?;
        if bids.windows(2).any(|pair| pair[0].px <= pair[1].px)
            || asks.windows(2).any(|pair| pair[0].px >= pair[1].px)
        {
            return Err(invalid(
                "expected bids and asks in best-price-first order".to_owned(),
            ));
        }

        let coin = self.instrument.raw_symbol().inner();
        let time = frame.time_ms;
        let ts = source_timestamp(time).map_err(invalid)?;

        let bbo = WsBboData {
            coin,
            time,
            bbo: [bids.first().cloned(), asks.first().cloned()],
        };
        let quote = parse_ws_quote_tick(&bbo, &self.instrument, ts)
            .map_err(|e| invalid(e.to_string()))?;
        if quote.ask_price < quote.bid_price {
            return Err(invalid("crossed BTC replay book".to_owned()));
        }

        let book = WsBookData {
            coin,
            time,
            levels: [bids, asks],
        };
        let deltas =
            parse_ws_order_book_deltas_with_sequence(&book, &self.instrument, ts, frame.sequence)
                .map_err(|e| invalid(e.to_string()))?;

        Ok(DecodedFrame {
            sequence: frame.sequence,
            time_ms: frame.time_ms,
            deltas,
            quote,
        })
    }
}

fn convert_level(level: &Level, instrument: &InstrumentAny) -> Result<WsLevelData, String> {
    if level.px.normalize().scale() > u32::from(instrument.price_precision())
        || level.sz.normalize().scale() > u32::from(instrument.size_precision())
        || level.px <= Decimal::ZERO
        || level.sz <= Decimal::ZERO
    {
        return Err("invalid price or size at the BTC replay precision".to_owned());
    }
    let n = u32::try_from(level.n).map_err(|_| "negative order count".to_owned())?;
    Ok(WsLevelData {
        px: level.px,
        sz: level.sz,
        n,
    })
}

fn source_timestamp(time_ms: u64) -> Result<UnixNanos, String> {
    i64::try_from(time_ms)
        .ok()
        .and_then(UnixNanos::from_millis_checked)
        .ok_or_else(|| "time exceeds the native nanosecond range".to_owned())
}
