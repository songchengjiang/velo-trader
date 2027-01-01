// SPDX-License-Identifier: LGPL-3.0-or-later
//! Historical files, catalog validation and chronological market data.
//! This layer has no dependency on the execution host.

pub(crate) mod catalog;
mod decode;
mod merge;
mod reader;

pub use catalog::{Catalog, RequiredSource, Source};
pub use decode::{
    DecodedFrame, HistoricalDataDecoder, HyperliquidL2ParquetDecoder, default_decoder_for_venue,
};
pub use merge::{MarketEvent, MarketMerge, Payload};
pub use reader::{
    BATCH_SIZE, DecodeControl, Frame, Level, ReplayError, ReplayReader, ReplaySnapshot,
};
