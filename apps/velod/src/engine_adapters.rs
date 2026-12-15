//! Adapters wiring `velo-engine-core` traits to `velo-venues` and `velo-replay` inside `velod`.

use std::{path::Path, sync::Arc};

use nautilus_model::{
    enums::BookType, identifiers::Venue, instruments::InstrumentAny, types::Money,
};
use rust_decimal::Decimal;
use velo_engine_core::{
    OrderIntentStore,
    backtest_host::{
        BacktestDataBatch, BacktestDataSource, BacktestDataStream, BacktestDecodedFrame,
        BacktestHostHandle, BacktestRunConfig, SimulatedVenueSpec,
    },
    risk_gate::{NativeTwapHistoryStatus, OpeningGate},
};
use velo_replay::{
    HistoricalDataDecoder, ReplayReader, StreamingDataBatcher, frame_to_nautilus_data,
};
use velo_storage::VeloIntentDatabase;
use velo_venues::{OrderGate, VenueRegistry, VenueTwapHistoryEntry, VenueTwapStatus};
use velo_venues_core::{SimulatedVenueConfig, SimulatedVenueOptions};

/// Converts an optional [`VeloIntentDatabase`] into an erased [`OrderIntentStore`] handle.
#[must_use]
pub fn intent_store_from_db(db: Option<VeloIntentDatabase>) -> Option<Arc<dyn OrderIntentStore>> {
    db.map(|db| Arc::new(db) as Arc<dyn OrderIntentStore>)
}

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

/// Converts venue TWAP history rows into `velo-engine-core`'s [`NativeTwapHistoryStatus`] view.
#[must_use]
pub fn venue_twap_statuses(rows: &[VenueTwapHistoryEntry]) -> Vec<NativeTwapHistoryStatus> {
    rows.iter()
        .map(|row| NativeTwapHistoryStatus {
            twap_id: row.twap_id,
            executed_qty: row.executed_qty.as_decimal(),
            is_terminal: matches!(
                row.status,
                VenueTwapStatus::Finished
                    | VenueTwapStatus::Terminated
                    | VenueTwapStatus::Stopped
                    | VenueTwapStatus::Error
            ),
        })
        .collect()
}

/// Converts a [`velo_venues_core::SimulatedVenueConfig`] into a [`SimulatedVenueSpec`].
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
    }
}

/// Resolves a [`SimulatedVenueSpec`] from [`VenueRegistry`] for `venue` and `initial_balance`.
///
/// # Errors
///
/// Returns an error if `venue` is unknown or simulated venue configuration fails.
pub fn simulated_venue_spec_from_registry(
    registry: &VenueRegistry,
    venue: &Venue,
    initial_balance: Money,
) -> anyhow::Result<SimulatedVenueSpec> {
    let cfg = registry
        .get(venue)?
        .build_simulated_venue(&SimulatedVenueOptions {
            starting_balances: vec![initial_balance],
            default_leverage: Decimal::ONE,
            book_type: BookType::L2_MBP,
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
        let batcher = StreamingDataBatcher::new(reader, self.decoder, chunk_frames);
        Ok(Box::new(ReplayBacktestStream { batcher }))
    }
}

/// Convenience helper spawning a [`BacktestHostHandle`] from a [`VenueRegistry`] and
/// [`HistoricalDataDecoder`].
///
/// # Errors
///
/// Returns an error if venue lookup or engine thread startup fails.
pub fn spawn_backtest_host<D: HistoricalDataDecoder + 'static>(
    registry: &VenueRegistry,
    decoder: D,
    cfg: BacktestRunConfig,
) -> anyhow::Result<BacktestHostHandle> {
    let venue_cfg = simulated_venue_spec_from_registry(registry, &cfg.venue, cfg.initial_balance)?;
    BacktestHostHandle::spawn(venue_cfg, ReplayBacktestSource::new(decoder), cfg)
}
