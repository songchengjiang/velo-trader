//! Replay frame types and venue-specific offline decoders.

use std::io;

use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick},
    enums::{BookAction, OrderSide, RecordFlag},
    identifiers::{InstrumentId, Symbol, Venue},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use parquet::errors::ParquetError;
use rust_decimal::Decimal;
use thiserror::Error;

use crate::HYPERLIQUID;

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("could not open replay input: {0}")]
    Open(#[from] io::Error),
    #[error("could not read replay Parquet: {0}")]
    Parquet(#[from] ParquetError),
    #[error("expected time int64 and levels list<list<struct<px string, sz string, n int32>>>")]
    Schema,
    #[error("could not decode replay batch: {0}")]
    Batch(String),
    #[error("--from must be less than or equal to --to")]
    Window,
    #[error("invalid replay row {sequence}: {reason}")]
    Row { sequence: u64, reason: String },
    #[error("invalid historical instrument configuration: {0}")]
    Instrument(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Level {
    pub px: Decimal,
    pub sz: Decimal,
    pub n: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    /// One-based file row. Equal timestamps retain their original row order.
    pub sequence: u64,
    pub time_ms: u64,
    pub levels: [Vec<Level>; 2],
}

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

/// Builds the default L2 Parquet decoder with an instrument ID at the supplied venue.
pub fn default_decoder_for_venue(
    venue: Venue,
) -> Result<Box<dyn HistoricalDataDecoder>, ReplayError> {
    Ok(Box::new(HyperliquidL2ParquetDecoder::for_venue(venue)?))
}

/// Offline decoder for Hyperliquid L2 Parquet snapshots.
#[derive(Clone, Debug)]
pub struct HyperliquidL2ParquetDecoder {
    instrument: InstrumentAny,
}

impl HyperliquidL2ParquetDecoder {
    /// Creates a decoder for the default recorded Hyperliquid BTC perpetual
    /// (1-decimal price precision, 5-decimal size precision).
    pub fn default_btc_perp() -> Result<Self, ReplayError> {
        Self::for_venue(Venue::new(HYPERLIQUID))
    }

    fn for_venue(venue: Venue) -> Result<Self, ReplayError> {
        Self::perpetual(
            InstrumentId::from(format!("BTC-USD-PERP.{venue}").as_str()),
            5,
        )
    }

    /// Build the physical price/size grid independently of any margin schedule.
    pub fn perpetual(id: InstrumentId, sz_decimals: u8) -> Result<Self, ReplayError> {
        let base = id
            .symbol
            .as_str()
            .strip_suffix("-USD-PERP")
            .filter(|x| !x.is_empty())
            .ok_or_else(|| ReplayError::Instrument(id.to_string()))?;
        if !base
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_'))
        {
            return Err(ReplayError::Instrument(id.to_string()));
        }
        let dp = 6u8
            .checked_sub(sz_decimals)
            .ok_or_else(|| ReplayError::Instrument("invalid szDecimals".into()))?;
        let instrument = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(id)
                .raw_symbol(Symbol::from(base))
                .base_currency(Currency::get_or_create_crypto(base))
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(dp)
                .size_precision(sz_decimals)
                .price_increment(
                    Price::from_decimal_dp(Decimal::new(1, dp.into()), dp)
                        .map_err(|e| ReplayError::Instrument(e.to_string()))?,
                )
                .size_increment(
                    Quantity::from_decimal_dp(Decimal::new(1, sz_decimals.into()), sz_decimals)
                        .map_err(|e| ReplayError::Instrument(e.to_string()))?,
                )
                .margin_init(Decimal::ONE)
                .ts_event(0.into())
                .ts_init(0.into())
                .build()
                .map_err(|e| ReplayError::Instrument(e.to_string()))?,
        );
        Ok(Self { instrument })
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
        let invalid = |reason| ReplayError::Row {
            sequence: frame.sequence,
            reason,
        };
        let [bids, asks] = &frame.levels;
        let instrument = &self.instrument;
        let price_precision = instrument.price_precision();
        let size_precision = instrument.size_precision();
        validate_levels(
            instrument.raw_symbol().as_str(),
            bids,
            price_precision,
            size_precision,
        )
        .map_err(invalid)?;
        validate_levels(
            instrument.raw_symbol().as_str(),
            asks,
            price_precision,
            size_precision,
        )
        .map_err(invalid)?;

        if bids.windows(2).any(|pair| pair[0].px <= pair[1].px)
            || asks.windows(2).any(|pair| pair[0].px >= pair[1].px)
        {
            return Err(invalid(
                "expected bids and asks in best-price-first order".to_owned(),
            ));
        }

        let ts = i64::try_from(frame.time_ms)
            .ok()
            .and_then(UnixNanos::from_millis_checked)
            .ok_or_else(|| invalid("time exceeds the native nanosecond range".to_owned()))?;
        let bid = bids
            .first()
            .ok_or_else(|| invalid("BBO message missing bid level".to_owned()))?;
        let ask = asks
            .first()
            .ok_or_else(|| invalid("BBO message missing ask level".to_owned()))?;
        let instrument_id = instrument.id();
        let quote = QuoteTick::new_checked(
            instrument_id,
            parse_price(bid.px, price_precision, "bbo.bid.px").map_err(invalid)?,
            parse_price(ask.px, price_precision, "bbo.ask.px").map_err(invalid)?,
            parse_size(bid.sz, size_precision, "bbo.bid.sz").map_err(invalid)?,
            parse_size(ask.sz, size_precision, "bbo.ask.sz").map_err(invalid)?,
            ts,
            ts,
        )
        .map_err(|_| {
            invalid("failed to construct QuoteTick from Hyperliquid BBO message".to_owned())
        })?;
        if quote.ask_price < quote.bid_price {
            return Err(invalid(format!(
                "crossed {} replay book",
                instrument.raw_symbol()
            )));
        }

        // A historical row is a complete snapshot. Emit clear, bid levels, then ask levels.
        let mut deltas = Vec::with_capacity(1 + bids.len() + asks.len());
        deltas.push(OrderBookDelta::clear(instrument_id, frame.sequence, ts, ts));
        for (levels, side, price_field, size_field) in [
            (bids, OrderSide::Buy, "book.bid.px", "book.bid.sz"),
            (asks, OrderSide::Sell, "book.ask.px", "book.ask.sz"),
        ] {
            for level in levels {
                let price = parse_price(level.px, price_precision, price_field).map_err(invalid)?;
                let size = parse_size(level.sz, size_precision, size_field).map_err(invalid)?;
                if !size.is_positive() {
                    continue;
                }
                deltas.push(OrderBookDelta::new(
                    instrument_id,
                    BookAction::Add,
                    BookOrder::new(side, price, size, 0),
                    RecordFlag::F_SNAPSHOT as u8,
                    frame.sequence,
                    ts,
                    ts,
                ));
            }
        }
        if let Some(last) = deltas.last_mut() {
            last.flags |= RecordFlag::F_LAST as u8;
        }

        Ok(DecodedFrame {
            sequence: frame.sequence,
            time_ms: frame.time_ms,
            deltas: OrderBookDeltas::new(instrument_id, deltas),
            quote,
        })
    }
}

fn validate_levels(
    symbol: &str,
    levels: &[Level],
    price_precision: u8,
    size_precision: u8,
) -> Result<(), String> {
    for level in levels {
        if level.px.normalize().scale() > u32::from(price_precision)
            || level.sz.normalize().scale() > u32::from(size_precision)
            || level.px <= Decimal::ZERO
            || level.sz <= Decimal::ZERO
        {
            return Err(format!(
                "invalid price or size at the {symbol} replay precision"
            ));
        }
        if level.n < 0 {
            return Err("negative order count".to_owned());
        }
    }
    Ok(())
}

fn parse_price(value: Decimal, precision: u8, field: &str) -> Result<Price, String> {
    Price::from_decimal_dp(value, precision)
        .map_err(|_| format!("Failed to create price from '{value}' for {field}"))
}

fn parse_size(value: Decimal, precision: u8, field: &str) -> Result<Quantity, String> {
    Quantity::from_decimal_dp(value, precision)
        .map_err(|_| format!("Failed to create quantity from '{value}' for {field}"))
}

/// Hyperliquid perpetual prices are constrained by both significant digits
/// and the size grid. Integer prices are exempt from the significant digit cap.
pub fn valid_perp_price(px: Decimal, sz_decimals: u8) -> bool {
    let px = px.normalize();
    sz_decimals <= 6
        && px > Decimal::ZERO
        && (px.scale() == 0
            || (px.scale() <= u32::from(6 - sz_decimals) && px.mantissa() < 100_000))
}

pub fn valid_perp_size(sz: Decimal, sz_decimals: u8) -> bool {
    sz_decimals <= 6 && sz > Decimal::ZERO && sz.normalize().scale() <= u32::from(sz_decimals)
}

#[test]
fn exact_perpetual_grid() {
    let d = |s: &str| Decimal::from_str_exact(s).unwrap();
    assert!(valid_perp_price(d("9999.90"), 5));
    assert!(!valid_perp_price(d("10000.1"), 5));
    assert!(valid_perp_price(d("1000000.00"), 5));
    assert!(valid_perp_price(d("0.000001"), 0));
    assert!(!valid_perp_price(d("0.001"), 4));
    assert!(!valid_perp_price(d("0.1"), 6));
    assert!(valid_perp_size(d("0.000010"), 5));
    assert!(!valid_perp_size(d("0.000001"), 5));
    assert!(!valid_perp_size(d("1"), 7));
}
