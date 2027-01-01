// SPDX-License-Identifier: LGPL-3.0-or-later
//! Prepare historical inputs and stream ordered batches to the backtest host.

mod batch;
mod dataset;
mod market;
mod source;
mod stream;

pub use market::{ExecutionFeed, HistoricalInputs, MarketStreams, timeframe};
pub use stream::{
    BacktestDataSource, BacktestDataStream, InMemoryDataSource, SubscriptionValidator,
};

pub use batch::{DEFAULT_CHUNK_FRAMES, DataBatch, StreamingDataBatcher};
pub use dataset::{Dataset, describe_bars, single_file_streams};
pub use source::{
    ReplayBacktestSource, hyperliquid_simulated_venue_spec,
    hyperliquid_simulated_venue_spec_with_params,
};
