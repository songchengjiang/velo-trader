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
    pub sequence: u64,
    pub time_ms: u64,
    pub levels: [Vec<Level>; 2],
}

#[derive(Clone, Debug)]
pub struct DecodedFrame {
    pub sequence: u64,
    pub time_ms: u64,
    pub deltas: OrderBookDeltas,
    pub quote: QuoteTick,
}

pub trait HistoricalDataDecoder: Send + Sync {
    fn instrument(&self) -> &InstrumentAny;
    fn decode_frame(&self, frame: &Frame) -> Result<DecodedFrame, ReplayError>;
    fn decode_frame_incremental(&mut self, frame: &Frame) -> Result<DecodedFrame, ReplayError> {
        self.decode_frame(frame)
    }
}

impl HistoricalDataDecoder for Box<dyn HistoricalDataDecoder> {
    fn instrument(&self) -> &InstrumentAny {
        (**self).instrument()
    }
    fn decode_frame(&self, frame: &Frame) -> Result<DecodedFrame, ReplayError> {
        (**self).decode_frame(frame)
    }
    fn decode_frame_incremental(&mut self, frame: &Frame) -> Result<DecodedFrame, ReplayError> {
        (**self).decode_frame_incremental(frame)
    }
}

pub fn default_decoder_for_venue(
    venue: Venue,
) -> Result<Box<dyn HistoricalDataDecoder>, ReplayError> {
    Ok(Box::new(HyperliquidL2ParquetDecoder::for_venue(venue)?))
}

type BookSide = Vec<(Price, Quantity)>;
type ParsedFrame = (UnixNanos, QuoteTick, BookSide, BookSide);

#[derive(Clone, Debug)]
pub struct HyperliquidL2ParquetDecoder {
    instrument: InstrumentAny,
    prev_book: Option<(BookSide, BookSide)>,
}

impl HyperliquidL2ParquetDecoder {
    pub fn default_btc_perp() -> Result<Self, ReplayError> {
        Self::for_venue(Venue::new(HYPERLIQUID))
    }
    fn for_venue(venue: Venue) -> Result<Self, ReplayError> {
        Self::perpetual(
            InstrumentId::from(format!("BTC-USD-PERP.{venue}").as_str()),
            5,
        )
    }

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
        Ok(Self {
            instrument,
            prev_book: None,
        })
    }

    #[must_use]
    pub const fn with_instrument(instrument: InstrumentAny) -> Self {
        Self {
            instrument,
            prev_book: None,
        }
    }

    fn parse_frame_common(&self, frame: &Frame) -> Result<ParsedFrame, ReplayError> {
        let invalid = |reason: String| ReplayError::Row {
            sequence: frame.sequence,
            reason,
        };
        let [bids, asks] = &frame.levels;
        let raw_sym = self.instrument.raw_symbol();
        let (pp, sp, sym) = (
            self.instrument.price_precision(),
            self.instrument.size_precision(),
            raw_sym.as_str(),
        );
        validate_levels(sym, bids, sp).map_err(invalid)?;
        validate_levels(sym, asks, sp).map_err(invalid)?;
        if bids.windows(2).any(|p| p[0].px <= p[1].px)
            || asks.windows(2).any(|p| p[0].px >= p[1].px)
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
        let id = self.instrument.id();
        let quote = QuoteTick::new_checked(
            id,
            parse_price(bid.px, pp, "bbo.bid.px").map_err(invalid)?,
            parse_price(ask.px, pp, "bbo.ask.px").map_err(invalid)?,
            parse_size(bid.sz, sp, "bbo.bid.sz").map_err(invalid)?,
            parse_size(ask.sz, sp, "bbo.ask.sz").map_err(invalid)?,
            ts,
            ts,
        )
        .map_err(|_| {
            invalid("failed to construct QuoteTick from Hyperliquid BBO message".to_owned())
        })?;
        if quote.ask_price < quote.bid_price {
            return Err(invalid(format!("crossed {sym} replay book")));
        }
        let parse_side =
            |lvls: &[Level], p_f: &str, s_f: &str| -> Result<Vec<(Price, Quantity)>, ReplayError> {
                let mut out = Vec::with_capacity(lvls.len());
                for l in lvls {
                    let px = parse_price(l.px, pp, p_f).map_err(invalid)?;
                    let sz = parse_size(l.sz, sp, s_f).map_err(invalid)?;
                    if sz.is_positive() {
                        out.push((px, sz));
                    }
                }
                Ok(out)
            };
        Ok((
            ts,
            quote,
            parse_side(bids, "book.bid.px", "book.bid.sz")?,
            parse_side(asks, "book.ask.px", "book.ask.sz")?,
        ))
    }
}

fn build_full_deltas(
    id: InstrumentId,
    seq: u64,
    ts: UnixNanos,
    bids: &[(Price, Quantity)],
    asks: &[(Price, Quantity)],
) -> Vec<OrderBookDelta> {
    let mut deltas = Vec::with_capacity(1 + bids.len() + asks.len());
    deltas.push(OrderBookDelta::clear(id, seq, ts, ts));
    for (lvls, side) in [(bids, OrderSide::Buy), (asks, OrderSide::Sell)] {
        for &(px, sz) in lvls {
            deltas.push(OrderBookDelta::new(
                id,
                BookAction::Add,
                BookOrder::new(side, px, sz, 0),
                RecordFlag::F_SNAPSHOT as u8,
                seq,
                ts,
                ts,
            ));
        }
    }
    if let Some(last) = deltas.last_mut() {
        last.flags |= RecordFlag::F_LAST as u8;
    }
    deltas
}

#[allow(clippy::too_many_arguments)]
fn diff_side_deltas(
    id: InstrumentId,
    side: OrderSide,
    descending: bool,
    sp: u8,
    seq: u64,
    ts: UnixNanos,
    prev: &[(Price, Quantity)],
    next: &[(Price, Quantity)],
    deletes: &mut Vec<OrderBookDelta>,
    updates: &mut Vec<OrderBookDelta>,
    adds: &mut Vec<OrderBookDelta>,
) {
    let (mut i, mut j, zero) = (0, 0, Quantity::zero(sp));
    let mk =
        |act, px, sz| OrderBookDelta::new(id, act, BookOrder::new(side, px, sz, 0), 0, seq, ts, ts);
    while i < prev.len() && j < next.len() {
        let ((p_px, p_sz), (n_px, n_sz)) = (prev[i], next[j]);
        if p_px == n_px {
            if p_sz != n_sz {
                updates.push(mk(BookAction::Update, n_px, n_sz));
            }
            i += 1;
            j += 1;
        } else if if descending { p_px > n_px } else { p_px < n_px } {
            deletes.push(mk(BookAction::Delete, p_px, zero));
            i += 1;
        } else {
            adds.push(mk(BookAction::Add, n_px, n_sz));
            j += 1;
        }
    }
    while i < prev.len() {
        deletes.push(mk(BookAction::Delete, prev[i].0, zero));
        i += 1;
    }
    while j < next.len() {
        adds.push(mk(BookAction::Add, next[j].0, next[j].1));
        j += 1;
    }
}

impl HistoricalDataDecoder for HyperliquidL2ParquetDecoder {
    fn instrument(&self) -> &InstrumentAny {
        &self.instrument
    }

    fn decode_frame(&self, frame: &Frame) -> Result<DecodedFrame, ReplayError> {
        let (ts, quote, bids, asks) = self.parse_frame_common(frame)?;
        let id = self.instrument.id();
        Ok(DecodedFrame {
            sequence: frame.sequence,
            time_ms: frame.time_ms,
            deltas: OrderBookDeltas::new(
                id,
                build_full_deltas(id, frame.sequence, ts, &bids, &asks),
            ),
            quote,
        })
    }

    fn decode_frame_incremental(&mut self, frame: &Frame) -> Result<DecodedFrame, ReplayError> {
        let (ts, quote, bids, asks) = self.parse_frame_common(frame)?;
        let id = self.instrument.id();
        let deltas = if let Some((prev_b, prev_a)) = &self.prev_book {
            let (mut del, mut upd, mut add) = (Vec::new(), Vec::new(), Vec::new());
            let sp = self.instrument.size_precision();
            diff_side_deltas(
                id,
                OrderSide::Buy,
                true,
                sp,
                frame.sequence,
                ts,
                prev_b,
                &bids,
                &mut del,
                &mut upd,
                &mut add,
            );
            diff_side_deltas(
                id,
                OrderSide::Sell,
                false,
                sp,
                frame.sequence,
                ts,
                prev_a,
                &asks,
                &mut del,
                &mut upd,
                &mut add,
            );
            let mut out = Vec::with_capacity(del.len() + upd.len() + add.len() + 1);
            out.append(&mut del);
            out.append(&mut upd);
            out.append(&mut add);
            if out.is_empty() {
                let (px, sz) = bids[0];
                out.push(OrderBookDelta::new(
                    id,
                    BookAction::Update,
                    BookOrder::new(OrderSide::Buy, px, sz, 0),
                    RecordFlag::F_LAST as u8,
                    frame.sequence,
                    ts,
                    ts,
                ));
            } else if let Some(last) = out.last_mut() {
                last.flags |= RecordFlag::F_LAST as u8;
            }
            out
        } else {
            build_full_deltas(id, frame.sequence, ts, &bids, &asks)
        };
        self.prev_book = Some((bids, asks));
        Ok(DecodedFrame {
            sequence: frame.sequence,
            time_ms: frame.time_ms,
            deltas: OrderBookDeltas::new(id, deltas),
            quote,
        })
    }
}

fn validate_levels(symbol: &str, levels: &[Level], sp: u8) -> Result<(), String> {
    for l in levels {
        if !valid_perp_price(l.px, sp) || !valid_perp_size(l.sz, sp) {
            return Err(format!(
                "invalid price or size at the {symbol} replay precision"
            ));
        }
        if l.n < 0 {
            return Err("negative order count".to_owned());
        }
    }
    Ok(())
}

fn parse_price(v: Decimal, p: u8, f: &str) -> Result<Price, String> {
    Price::from_decimal_dp(v, p).map_err(|_| format!("Failed to create price from '{v}' for {f}"))
}
fn parse_size(v: Decimal, p: u8, f: &str) -> Result<Quantity, String> {
    Quantity::from_decimal_dp(v, p)
        .map_err(|_| format!("Failed to create quantity from '{v}' for {f}"))
}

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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_perpetual_grid() {
        let d = |s: &str| Decimal::from_str_exact(s).unwrap();
        assert!(
            valid_perp_price(d("9999.90"), 5)
                && !valid_perp_price(d("10000.1"), 5)
                && valid_perp_price(d("1000000.00"), 5)
        );
        assert!(
            valid_perp_price(d("0.000001"), 0)
                && !valid_perp_price(d("0.001"), 4)
                && !valid_perp_price(d("0.1"), 6)
        );
        assert!(
            valid_perp_size(d("0.000010"), 5)
                && !valid_perp_size(d("0.000001"), 5)
                && !valid_perp_size(d("1"), 7)
        );
    }
}
