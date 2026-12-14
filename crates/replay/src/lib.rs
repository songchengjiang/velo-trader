//! Shared 3-layer historical market-data pipeline for both `--environment backtest` and
//! `--environment replay`:
//! - `reader`: streaming Parquet `ParquetRecordBatchReader` (`BATCH_SIZE = 1024`, `[from, to)`)
//! - `decode`: re-exports the historical decoder contract from `velo-venues-core`
//! - `batch`: streaming chunked `Data::Deltas` + `Data::Quote` producer for `BacktestEngine`

pub mod batch;
pub mod decode;
pub mod reader;

pub use batch::{DEFAULT_CHUNK_FRAMES, DataBatch, StreamingDataBatcher, frame_to_nautilus_data};
pub use decode::{
    DecodedFrame, HistoricalDataDecoder, HyperliquidL2ParquetDecoder, default_decoder_for_venue,
};
pub use reader::{BATCH_SIZE, Frame, Level, ReplayError, ReplayReader};

pub mod catalog;
pub mod run;
pub use batch::{MarketEvent, MarketMerge, Payload};
pub use catalog::{Catalog, RequiredSource, Source};
