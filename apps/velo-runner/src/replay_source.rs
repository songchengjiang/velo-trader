//! Thin adapter bridging `velo-replay`'s [`HistoricalDataDecoder`] + [`ReplayReader`] +
//! [`StreamingDataBatcher`] into `velo-engine-core`'s [`BacktestDataSource`] trait.

use std::path::Path;

use nautilus_model::instruments::InstrumentAny;
use velo_engine_core::backtest_host::{
    BacktestDataBatch, BacktestDataSource, BacktestDataStream, BacktestDecodedFrame,
};
use velo_replay::{
    HistoricalDataDecoder, ReplayReader, StreamingDataBatcher, frame_to_nautilus_data,
};

/// Wraps any [`HistoricalDataDecoder`] as a [`BacktestDataSource`] for `BacktestHostHandle`.
pub struct ReplayBacktestSource<D> {
    decoder: D,
}

impl<D: HistoricalDataDecoder + 'static> ReplayBacktestSource<D> {
    #[must_use]
    pub const fn new(decoder: D) -> Self {
        Self { decoder }
    }
}

struct ReplayBacktestStream<D: HistoricalDataDecoder> {
    batcher: StreamingDataBatcher<D>,
}

impl<D: HistoricalDataDecoder> BacktestDataStream for ReplayBacktestStream<D> {
    fn next_batch(&mut self) -> anyhow::Result<Option<BacktestDataBatch>> {
        Ok(self.batcher.next_batch()?.map(|batch| BacktestDataBatch {
            data: batch.data,
            first_time_ms: batch.first_time_ms,
            last_time_ms: batch.last_time_ms,
            frames: batch.frames,
        }))
    }

    fn next_decoded_frame(&mut self) -> anyhow::Result<Option<BacktestDecodedFrame>> {
        Ok(self
            .batcher
            .next_decoded_frame()?
            .map(|frame| BacktestDecodedFrame {
                time_ms: frame.time_ms,
                data: frame_to_nautilus_data(frame),
            }))
    }
}

impl<D: HistoricalDataDecoder + 'static> BacktestDataSource for ReplayBacktestSource<D> {
    fn instrument(&self) -> &InstrumentAny {
        self.decoder.instrument()
    }

    fn open_stream(
        self: Box<Self>,
        parquet_path: &Path,
        from_ms: u64,
        to_ms: u64,
        chunk_frames: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>> {
        let reader = ReplayReader::open(parquet_path, from_ms, to_ms)?;
        let batcher = StreamingDataBatcher::new(reader, self.decoder, chunk_frames);
        Ok(Box::new(ReplayBacktestStream { batcher }))
    }
}
