// SPDX-License-Identifier: LGPL-3.0-or-later
//! Decode catalog shards into one ordered event stream per source.

pub use velo_venues_core::{
    DecodedFrame, HistoricalDataDecoder, HyperliquidL2ParquetDecoder, default_decoder_for_venue,
};

use super::{
    MarketEvent, Payload, ReplayError, ReplayReader,
    catalog::{Shard, Source, Spec, interval_name, invalid},
    reader::{Row, Rows},
};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{Bar, BarType, QuoteTick, TradeTick},
    enums::AggressorSide,
    identifiers::{InstrumentId, TradeId},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use velo_venues_core::{valid_perp_price, valid_perp_size};

enum Cursor {
    Book(Box<ReplayReader>),
    Other(Box<Rows>),
}
pub(crate) type Key = (Source, InstrumentId, Option<i64>);
pub(crate) struct SourceStream {
    control: super::reader::DecodeControl,
    pub key: Key,
    from: i64,
    to: i64,
    specs: Vec<Spec>,
    shards: VecDeque<Shard>,
    active: Option<(Shard, Cursor)>,
    last: Option<i64>,
    last_visible: Option<i64>,
    sequence: u64,
    seen: BTreeMap<TradeId, TradeTick>,
    points: BTreeSet<i64>,
    next_close: Option<i64>,
    book: Option<(u8, HyperliquidL2ParquetDecoder)>,
}
fn nanos(ms: i64) -> Result<UnixNanos, ReplayError> {
    UnixNanos::from_millis_checked(ms).ok_or_else(|| invalid("time overflow"))
}
fn price(row: &Row<'_>, name: &str, sz: u8) -> Result<Price, ReplayError> {
    let d = row.decimal(name)?;
    if !valid_perp_price(d, sz) {
        return Err(invalid("price off grid"));
    }
    Price::from_decimal_dp(d, 6 - sz).map_err(invalid)
}
fn size(row: &Row<'_>, name: &str, sz: u8) -> Result<Quantity, ReplayError> {
    let d = row.decimal(name)?;
    if !(valid_perp_size(d, sz) || name == "v" && d == Decimal::ZERO) {
        return Err(invalid("size off grid"));
    }
    Quantity::from_decimal_dp(d, sz).map_err(invalid)
}

fn bar_anchor(ms: i64) -> i64 {
    // Monday UTC for weeks, Unix epoch for other fixed periods.
    if ms == 604_800_000 { 345_600_000 } else { 0 }
}

impl SourceStream {
    pub fn new(
        key: Key,
        from: i64,
        to: i64,
        specs: Vec<Spec>,
        shards: Vec<Shard>,
        points: &[i64],
        control: super::reader::DecodeControl,
    ) -> Result<Self, ReplayError> {
        let next_close = key.2.map(|ms| {
            let anchor = bar_anchor(ms);
            let start = from.max(ms);
            start + (anchor - start).rem_euclid(ms)
        });
        Ok(Self {
            control,
            key,
            from,
            to,
            specs,
            shards: shards.into(),
            active: None,
            last: None,
            last_visible: None,
            sequence: 0,
            seen: BTreeMap::new(),
            points: points.iter().copied().collect(),
            next_close,
            book: None,
        })
    }
    pub fn advance(&mut self) -> Result<Option<MarketEvent>, ReplayError> {
        let (source, id, interval) = self.key;
        loop {
            self.control.check()?;
            if self.active.is_none() {
                let Some(s) = self.shards.pop_front() else {
                    if !self.points.is_empty()
                        || self.next_close.is_some_and(|t| t < self.to)
                        || source == Source::L2Book && self.sequence == 0
                    {
                        return Err(invalid("missing required point"));
                    }
                    return Ok(None);
                };
                let cursor = if source == Source::L2Book {
                    Cursor::Book(Box::new(
                        ReplayReader::shard(&s, self.from, self.to)?
                            .with_control(self.control.clone()),
                    ))
                } else {
                    Cursor::Other(Box::new(Rows::open(&s.path, source, self.from, self.to)?))
                };
                self.active = Some((s, cursor));
            }
            let (shard, cursor) = self.active.as_mut().unwrap();
            let mut frame = None;
            let mut row = None;
            let (time, visible) = match cursor {
                Cursor::Book(reader) => {
                    let Some(f) = reader.next_frame()? else {
                        if shard.to > self.from && reader.is_empty() {
                            return Err(invalid("empty L2 shard"));
                        }
                        self.active = None;
                        continue;
                    };
                    let t = f.time_ms as i64;
                    frame = Some(f);
                    (t, t)
                }
                Cursor::Other(reader) => {
                    let Some(r) = reader.next()? else {
                        self.active = None;
                        continue;
                    };
                    let pair = if let Some(ms) = interval {
                        let open = r.time("t")?;
                        let close = r
                            .time("T")?
                            .checked_add(1)
                            .ok_or_else(|| invalid("T overflow"))?;
                        let v = r.time("ts_visible")?;
                        if open < 0
                            || open.checked_add(ms) != Some(close)
                            || (close - bar_anchor(ms)).rem_euclid(ms) != 0
                            || self.last == Some(close)
                            || v < close
                            || !r.closed()?
                        {
                            return Err(invalid("invalid closed bar"));
                        }
                        (close, v)
                    } else {
                        let t = r.time("time")?;
                        (t, t)
                    };
                    row = Some(r);
                    pair
                }
            };
            if time < shard.from
                || time > shard.to
                || time == shard.to && !shard.boundary
                || self.last.is_some_and(|t| time < t)
                || self.last_visible.is_some_and(|t| visible < t)
            {
                return Err(invalid("time decreased or outside shard"));
            }
            if self.last != Some(time) {
                self.seen.clear()
            }
            self.last = Some(time);
            self.last_visible = Some(visible);
            // Require all closes in the requested range independently of
            // visibility. Delivery uses the publication clock exclusively.
            if let Some(ms) = interval
                && (self.from..self.to).contains(&time)
            {
                if self.next_close != Some(time) {
                    return Err(invalid("noncontiguous bar"));
                }
                self.next_close = Some(time + ms);
            }
            let deliver = (self.from..self.to).contains(&visible);
            if !(deliver || interval.is_some() && (self.from..self.to).contains(&time)) {
                continue;
            }

            let sz = self
                .specs
                .iter()
                .find(|s| (s.from..s.to).contains(&time))
                .ok_or_else(|| invalid("no spec"))?
                .sz;
            let ts = nanos(time)?;
            let payload = if let Some(mut f) = frame {
                if self.book.as_ref().is_none_or(|b| b.0 != sz) {
                    self.book = Some((sz, HyperliquidL2ParquetDecoder::perpetual(id, sz)?))
                }
                f.sequence = self
                    .sequence
                    .checked_add(1)
                    .ok_or_else(|| invalid("source sequence overflow"))?;
                Payload::L2(Box::new(
                    self.book.as_mut().unwrap().1.decode_frame_incremental(&f)?,
                ))
            } else {
                let r = row.unwrap();
                if let Some(ms) = interval {
                    let bt: BarType = format!("{id}-{}-LAST-EXTERNAL", interval_name(ms)?)
                        .parse()
                        .map_err(invalid)?;
                    Payload::Bar(
                        Bar::new_checked(
                            bt,
                            price(&r, "o", sz)?,
                            price(&r, "h", sz)?,
                            price(&r, "l", sz)?,
                            price(&r, "c", sz)?,
                            size(&r, "v", sz)?,
                            ts,
                            nanos(visible)?,
                        )
                        .map_err(invalid)?,
                    )
                } else if source == Source::Quotes {
                    let bid = price(&r, "bid_px", sz)?;
                    let ask = price(&r, "ask_px", sz)?;
                    if ask < bid {
                        return Err(invalid(format!("crossed {id} quote at {time} ms")));
                    }
                    Payload::Quote(
                        QuoteTick::new_checked(
                            id,
                            bid,
                            ask,
                            size(&r, "bid_sz", sz)?,
                            size(&r, "ask_sz", sz)?,
                            ts,
                            ts,
                        )
                        .map_err(invalid)?,
                    )
                } else {
                    let side = match r.text("side")? {
                        "B" => AggressorSide::Buy,
                        "A" => AggressorSide::Sell,
                        _ => return Err(invalid("invalid aggressor")),
                    };
                    let tid = TradeId::new_checked(r.text("tid")?).map_err(invalid)?;
                    let trade = TradeTick::new_checked(
                        id,
                        price(&r, "px", sz)?,
                        size(&r, "sz", sz)?,
                        side,
                        tid,
                        ts,
                        ts,
                    )
                    .map_err(invalid)?;
                    if let Some(old) = self.seen.insert(tid, trade) {
                        if old.price != trade.price
                            || old.size != trade.size
                            || old.aggressor_side != trade.aggressor_side
                        {
                            return Err(invalid("conflicting trade id"));
                        }
                        continue;
                    }
                    Payload::Trade(trade)
                }
            };
            if !deliver {
                continue;
            }
            self.points.remove(&time);
            self.sequence = self
                .sequence
                .checked_add(1)
                .ok_or_else(|| invalid("source sequence overflow"))?;
            return Ok(Some(MarketEvent {
                instrument_id: id,
                time_ms: time,
                visible_ms: visible,
                source_frame_seq: self.sequence,
                payload,
            }));
        }
    }
}
