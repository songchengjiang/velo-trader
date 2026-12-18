//! Layer 3: Streaming batcher converting decoded frames into Nautilus `Data` chunks
//! (`OrderBookDeltas` strictly before `QuoteTick` on every frame) for `BacktestEngine`.

use nautilus_model::data::Data;

use crate::{
    decode::{DecodedFrame, HistoricalDataDecoder},
    reader::{ReplayError, ReplayReader},
};

/// Default number of frames bundled into each `BacktestEngine::add_data` streaming chunk.
pub const DEFAULT_CHUNK_FRAMES: usize = 2048;

/// One streaming chunk ready to feed into `BacktestEngine::add_data` + `run(..., streaming = true)`.
#[derive(Clone, Debug)]
pub struct DataBatch {
    pub frames: u64,
    pub first_time_ms: u64,
    pub last_time_ms: u64,
    pub last_sequence: u64,
    pub data: Vec<Data>,
}

/// Streaming historical batcher shared by both `backtest` and `replay`.
pub struct StreamingDataBatcher<D: HistoricalDataDecoder> {
    reader: ReplayReader,
    decoder: D,
    chunk_frames: usize,
    incremental: bool,
}

impl<D: HistoricalDataDecoder> StreamingDataBatcher<D> {
    #[must_use]
    pub fn new(reader: ReplayReader, decoder: D, chunk_frames: usize) -> Self {
        Self {
            reader,
            decoder,
            chunk_frames: chunk_frames.max(1),
            incremental: false,
        }
    }

    #[must_use]
    pub fn new_incremental(reader: ReplayReader, decoder: D, chunk_frames: usize) -> Self {
        Self {
            reader,
            decoder,
            chunk_frames: chunk_frames.max(1),
            incremental: true,
        }
    }

    #[must_use]
    pub fn decoder(&self) -> &D {
        &self.decoder
    }

    /// Decodes a single frame (used by `replay` time-sliced playback).
    pub fn next_decoded_frame(&mut self) -> Result<Option<DecodedFrame>, ReplayError> {
        let Some(frame) = self.reader.next_frame()? else {
            return Ok(None);
        };
        if self.incremental {
            self.decoder.decode_frame_incremental(&frame).map(Some)
        } else {
            self.decoder.decode_frame(&frame).map(Some)
        }
    }

    /// Decodes up to `chunk_frames` frames into a Nautilus `DataBatch` where every frame
    /// emits `Data::Deltas` strictly BEFORE `Data::Quote` (required by the two-phase frame
    /// boundary protocol).
    pub fn next_batch(&mut self) -> Result<Option<DataBatch>, ReplayError> {
        let mut bytes = self.chunk_frames.saturating_mul(2 * size_of::<Data>());
        self.reader.control.admit(bytes)?;
        let mut data = Vec::new();
        data.try_reserve_exact(self.chunk_frames.saturating_mul(2))
            .map_err(crate::catalog::invalid)?;
        let mut frames = 0u64;
        let mut first_time_ms = 0u64;
        let mut last_time_ms = 0u64;
        let mut last_sequence = 0u64;

        while (frames as usize) < self.chunk_frames {
            let Some(frame) = self.reader.next_frame()? else {
                break;
            };
            let decoded = if self.incremental {
                self.decoder.decode_frame_incremental(&frame)?
            } else {
                self.decoder.decode_frame(&frame)?
            };
            if frames == 0 {
                first_time_ms = decoded.time_ms;
            }
            last_time_ms = decoded.time_ms;
            last_sequence = decoded.sequence;
            frames += 1;

            // Strict ordering invariant: BookDeltas BEFORE QuoteTick on every single frame!
            bytes = bytes
                .saturating_add(size_of_val(&decoded.deltas))
                .saturating_add(
                    decoded.deltas.deltas.capacity()
                        * size_of::<nautilus_model::data::OrderBookDelta>(),
                );
            self.reader.control.admit(bytes)?;
            data.push(Data::BookDeltas(Box::new(decoded.deltas)));
            data.push(Data::Quote(decoded.quote));
        }

        if frames == 0 {
            return Ok(None);
        }

        Ok(Some(DataBatch {
            frames,
            first_time_ms,
            last_time_ms,
            last_sequence,
            data,
        }))
    }
}

/// Converts a single [`DecodedFrame`] into the two-element `[Deltas, Quote]` `Vec<Data>` slice.
#[must_use]
pub fn frame_to_nautilus_data(frame: DecodedFrame) -> Vec<Data> {
    vec![
        Data::BookDeltas(Box::new(frame.deltas)),
        Data::Quote(frame.quote),
    ]
}

use crate::decode::SourceStream;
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
