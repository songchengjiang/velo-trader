//! Adapters wiring `velo-engine-core` traits to `velo-venues` and `velo-replay` inside `velod`.

use std::{path::Path, sync::Arc};

use nautilus_model::{enums::BookType, instruments::InstrumentAny, types::Money};
use velo_engine_core::{
    backtest_host::{
        BacktestDataBatch, BacktestDataSource, BacktestDataStream, BacktestDecodedFrame,
        BacktestHostHandle, BacktestRunConfig, SimulatedVenueSpec,
    },
    risk_gate::OpeningGate,
};
use velo_replay::{
    HistoricalDataDecoder, ReplayReader, StreamingDataBatcher, frame_to_nautilus_data,
};
use velo_venues::{HyperliquidAdapter, OrderGate};
use velo_venues_core::{SimExecutionParams, SimulatedVenueConfig, SimulatedVenueOptions};

/// Adapts a [`velo_venues::OrderGate`] into `velo-engine-core`'s [`OpeningGate`] trait.
#[derive(Clone, Debug)]
pub struct VenueOpeningGate(pub OrderGate);

impl VenueOpeningGate {
    #[must_use]
    pub fn into_arc(gate: OrderGate) -> Arc<dyn OpeningGate> {
        Arc::new(Self(gate))
    }
}

impl OpeningGate for VenueOpeningGate {
    fn account_snapshot_current(&self) -> bool {
        self.0.account_snapshot_current()
    }

    fn close(&self) {
        self.0.close();
    }

    fn open(&self) {
        self.0.open(self.0.state().generation);
    }
}

/// Converts a [`SimulatedVenueConfig`] into a [`SimulatedVenueSpec`].
#[must_use]
pub fn simulated_venue_spec_from_venue_cfg(cfg: SimulatedVenueConfig) -> SimulatedVenueSpec {
    SimulatedVenueSpec {
        venue: cfg.venue,
        oms_type: cfg.oms_type,
        account_type: cfg.account_type,
        book_type: cfg.book_type,
        starting_balances: cfg.starting_balances,
        base_currency: cfg.base_currency,
        default_leverage: cfg.default_leverage,
        maker_fee: cfg.maker_fee,
        taker_fee: cfg.taker_fee,
        prob_fill_on_limit: cfg.prob_fill_on_limit,
        prob_slippage: cfg.prob_slippage,
        random_seed: cfg.random_seed,
        latency_insert_ms: cfg.latency_insert_ms,
        latency_update_ms: cfg.latency_update_ms,
        latency_cancel_ms: cfg.latency_cancel_ms,
        trade_execution: cfg.trade_execution,
    }
}

/// Builds a Hyperliquid [`SimulatedVenueSpec`] for Paper / Replay / Backtest.
pub fn simulated_venue_spec_for_hyperliquid(
    initial_balance: Money,
) -> anyhow::Result<SimulatedVenueSpec> {
    simulated_venue_spec_for_hyperliquid_with_params(initial_balance, SimExecutionParams::default())
}

/// Builds a Hyperliquid [`SimulatedVenueSpec`] with explicit microstructure simulation parameters.
pub fn simulated_venue_spec_for_hyperliquid_with_params(
    initial_balance: Money,
    execution: SimExecutionParams,
) -> anyhow::Result<SimulatedVenueSpec> {
    let default_leverage = execution.default_leverage;
    let cfg = HyperliquidAdapter::build_simulated_venue(&SimulatedVenueOptions {
        starting_balances: vec![initial_balance],
        default_leverage,
        book_type: BookType::L2_MBP,
        execution,
    })?;
    Ok(simulated_venue_spec_from_venue_cfg(cfg))
}

/// Wraps any [`HistoricalDataDecoder`] as a [`BacktestDataSource`] for [`BacktestHostHandle`].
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
            quote_frames: batch
                .data
                .iter()
                .filter_map(|d| match d {
                    nautilus_model::data::Data::BookDeltas(b) => {
                        Some((b.instrument_id, b.sequence))
                    }
                    _ => None,
                })
                .collect(),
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
                quote_frames: vec![(frame.quote.instrument_id, frame.sequence)],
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
        let batcher = StreamingDataBatcher::new_incremental(reader, self.decoder, chunk_frames);
        Ok(Box::new(ReplayBacktestStream { batcher }))
    }
}

/// Convenience helper spawning a [`BacktestHostHandle`] for Hyperliquid historical data.
pub fn spawn_backtest_host<D: HistoricalDataDecoder + 'static>(
    decoder: D,
    cfg: BacktestRunConfig,
) -> anyhow::Result<BacktestHostHandle> {
    spawn_backtest_host_with_params(decoder, cfg, SimExecutionParams::default())
}

/// Spawns a [`BacktestHostHandle`] with explicit simulation execution parameters.
pub fn spawn_backtest_host_with_params<D: HistoricalDataDecoder + 'static>(
    decoder: D,
    cfg: BacktestRunConfig,
    execution: SimExecutionParams,
) -> anyhow::Result<BacktestHostHandle> {
    let venue_cfg =
        simulated_venue_spec_for_hyperliquid_with_params(cfg.initial_balance, execution)?;
    BacktestHostHandle::spawn(venue_cfg, ReplayBacktestSource::new(decoder), cfg)
}
