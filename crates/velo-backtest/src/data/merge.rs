// SPDX-License-Identifier: LGPL-3.0-or-later
//! Merge historical market events by visibility across instruments and sources.

use super::{DecodedFrame, ReplayError, decode::SourceStream};
use nautilus_model::{
    data::{Bar, QuoteTick, TradeTick},
    identifiers::InstrumentId,
};

#[derive(Debug, Clone)]
pub enum Payload {
    L2(Box<DecodedFrame>),
    Quote(QuoteTick),
    Trade(TradeTick),
    Bar(Bar),
}
#[derive(Debug, Clone)]
pub struct MarketEvent {
    pub instrument_id: InstrumentId,
    pub time_ms: i64,
    pub visible_ms: i64,
    /// One identifier for the complete L2 pair, never reset on file rollover.
    pub source_frame_seq: u64,
    pub payload: Payload,
}

/// Visibility first. Ties use L2, quotes, trades, bars, then canonical instrument
/// and interval. One cursor per key preserves physical order within a key.
pub struct MarketMerge {
    streams: Vec<(SourceStream, Option<MarketEvent>)>,
}
impl MarketMerge {
    pub(crate) fn new(streams: Vec<SourceStream>) -> Result<Self, ReplayError> {
        let streams = streams
            .into_iter()
            .map(|mut stream| {
                let head = stream.advance()?;
                Ok((stream, head))
            })
            .collect::<Result<_, ReplayError>>()?;
        Ok(Self { streams })
    }
    pub fn next_event(&mut self) -> Result<Option<MarketEvent>, ReplayError> {
        let Some((stream, head)) = self
            .streams
            .iter_mut()
            .filter(|(_, h)| h.is_some())
            .min_by_key(|(s, h)| (h.as_ref().unwrap().visible_ms, s.key))
        else {
            return Ok(None);
        };
        Ok(std::mem::replace(head, stream.advance()?))
    }
}
