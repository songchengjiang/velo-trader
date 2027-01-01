// SPDX-License-Identifier: LGPL-3.0-or-later
//! Convert single-file or merged historical data into ordered Nautilus batches.

use nautilus_model::{
    data::{Data, OrderBookDelta},
    identifiers::InstrumentId,
};

use crate::{
    data::{
        DecodeControl, DecodedFrame, HistoricalDataDecoder, MarketEvent, Payload, ReplayError,
        ReplayReader, catalog::invalid,
    },
    replay::BacktestDataStream,
};

/// Default number of frames bundled into each `BacktestEngine::add_data` streaming chunk.
pub const DEFAULT_CHUNK_FRAMES: usize = 2048;

/// One streaming chunk ready to feed into `BacktestEngine::add_data` + `run(..., streaming = true)`.
#[derive(Clone, Debug, Default)]
pub struct DataBatch {
    pub frames: u64,
    pub first_time_ms: u64,
    pub last_time_ms: u64,
    pub last_sequence: u64,
    pub data: Vec<Data>,
    /// One key per L2 pair, in the same order as the deltas in `data`.
    pub quote_frames: Vec<(InstrumentId, u64)>,
}

impl DataBatch {
    fn for_l2(chunk: usize, control: &DecodeControl) -> Result<Self, ReplayError> {
        // Charge both vectors before reserving them.
        control.admit(
            chunk.saturating_mul(2 * size_of::<Data>() + size_of::<(InstrumentId, u64)>()),
        )?;
        let mut batch = Self::default();
        batch
            .data
            .try_reserve_exact(chunk.saturating_mul(2))
            .map_err(invalid)?;
        batch
            .quote_frames
            .try_reserve_exact(chunk)
            .map_err(invalid)?;
        Ok(batch)
    }

    fn record(&mut self, time_ms: u64, sequence: u64) {
        if self.frames == 0 {
            self.first_time_ms = time_ms;
        }
        self.last_time_ms = time_ms;
        self.last_sequence = sequence;
        self.frames += 1;
    }

    // Move both records into the destination without an intermediate frame Vec.
    // Return the additional heap bytes not held inline by either batch vector.
    fn push_l2(&mut self, frame: DecodedFrame) -> usize {
        let heap = size_of_val(&frame.deltas)
            .saturating_add(frame.deltas.deltas.capacity() * size_of::<OrderBookDelta>());
        self.quote_frames
            .push((frame.deltas.instrument_id, frame.deltas.sequence));
        // The bridge must observe a book update before the same frame's quote.
        self.data.push(Data::BookDeltas(Box::new(frame.deltas)));
        self.data.push(Data::Quote(frame.quote));
        heap
    }

    pub(super) fn push_event(&mut self, event: MarketEvent) -> Result<usize, ReplayError> {
        self.record(event.visible_ms as u64, event.source_frame_seq);
        match event.payload {
            Payload::L2(frame) => {
                if frame.sequence != event.source_frame_seq
                    || frame.deltas.sequence != frame.sequence
                {
                    return Err(invalid("L2 frame sequence mismatch"));
                }
                return Ok(self.push_l2(*frame));
            }
            Payload::Quote(q) => self.data.push(Data::Quote(q)),
            Payload::Trade(t) => self.data.push(Data::Trade(t)),
            Payload::Bar(b) => self.data.push(Data::Bar(b)),
        }
        Ok(0)
    }

    pub(super) fn admit(&self, heap: usize, control: &DecodeControl) -> Result<(), ReplayError> {
        control.admit(
            heap.saturating_add(self.data.capacity() * size_of::<Data>())
                .saturating_add(self.quote_frames.capacity() * size_of::<(InstrumentId, u64)>()),
        )
    }
}

/// Decode a single L2 file into full snapshots or incremental updates.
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
            incremental: true,
            ..Self::new(reader, decoder, chunk_frames)
        }
    }

    #[must_use]
    pub fn decoder(&self) -> &D {
        &self.decoder
    }

    /// Target `chunk_frames`, keeping the final timestamp intact. A streaming
    /// run flushes Nautilus timers even when the next run starts at the same time.
    pub fn next_batch(&mut self) -> Result<Option<DataBatch>, ReplayError> {
        let mut batch = DataBatch::for_l2(self.chunk_frames, &self.reader.control)?;
        let mut heap = 0usize;
        loop {
            let timestamp =
                (batch.frames >= self.chunk_frames as u64).then_some(batch.last_time_ms);
            let Some(frame) = self.reader.next_frame_at(timestamp)? else {
                break;
            };
            let frame = if self.incremental {
                self.decoder.decode_frame_incremental(&frame)?
            } else {
                self.decoder.decode_frame(&frame)?
            };
            batch.record(frame.time_ms, frame.sequence);
            heap = heap.saturating_add(batch.push_l2(frame));
            batch.admit(heap, &self.reader.control)?;
        }
        Ok((batch.frames > 0).then_some(batch))
    }
}

impl<D: HistoricalDataDecoder> BacktestDataStream for StreamingDataBatcher<D> {
    fn next_batch(&mut self) -> anyhow::Result<Option<DataBatch>> {
        Ok(StreamingDataBatcher::next_batch(self)?)
    }
}
