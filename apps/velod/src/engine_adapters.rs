//! Adapters wiring `velo-engine-core` traits to `velo-venues`, `velo-storage`, and `velo-replay`
//! inside `velod`.

use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use nautilus_model::{
    enums::BookType, identifiers::Venue, instruments::InstrumentAny, types::Money,
};
use rust_decimal::Decimal;
use velo_engine_core::{
    AccountRiskSettings, NukeStartupStatus, RiskLimitUpdate, RiskStateStore,
    backtest_host::{
        BacktestDataBatch, BacktestDataSource, BacktestDataStream, BacktestDecodedFrame,
        BacktestHostHandle, BacktestRunConfig, SimulatedVenueSpec,
    },
    risk_gate::{NativeTwapHistoryStatus, OpeningGate},
};
use velo_replay::{
    HistoricalDataDecoder, ReplayReader, StreamingDataBatcher, frame_to_nautilus_data,
};
use velo_storage::{PersistedRiskConfig, RiskConfigStore};
use velo_venues::{OrderGate, VenueRegistry, VenueTwapHistoryEntry, VenueTwapStatus};
use velo_venues_core::{SimulatedVenueConfig, SimulatedVenueOptions};

/// Bridges [`velo_storage::RiskConfigStore`] (atomic JSON) to `velo-engine-core`'s
/// [`RiskStateStore`] trait until Phase 3 rewrites `RiskGate` to use `RiskConfigStore` directly.
#[derive(Debug)]
pub struct RiskConfigStoreAdapter {
    store: RiskConfigStore,
    write_lock: Mutex<()>,
    commit_seq: AtomicU64,
}

impl RiskConfigStoreAdapter {
    #[must_use]
    pub fn new(store: RiskConfigStore) -> Self {
        Self {
            store,
            write_lock: Mutex::new(()),
            commit_seq: AtomicU64::new(0),
        }
    }

    fn from_persisted(cfg: &PersistedRiskConfig) -> AccountRiskSettings {
        AccountRiskSettings {
            paused: cfg.paused,
            max_order_notional: cfg.max_order_notional,
            max_market_exposure: cfg.max_market_exposure,
            max_account_exposure: cfg.max_account_exposure,
            max_adverse_price_bps: cfg.max_adverse_price_bps,
            max_spread_bps: cfg.max_spread_bps,
        }
    }

    fn apply_settings(cfg: &mut PersistedRiskConfig, s: &AccountRiskSettings) {
        cfg.paused = s.paused;
        cfg.max_order_notional = s.max_order_notional;
        cfg.max_market_exposure = s.max_market_exposure;
        cfg.max_account_exposure = s.max_account_exposure;
        cfg.max_adverse_price_bps = s.max_adverse_price_bps;
        cfg.max_spread_bps = s.max_spread_bps;
    }
}

impl RiskStateStore for RiskConfigStoreAdapter {
    fn load_risk_settings(&self) -> anyhow::Result<AccountRiskSettings> {
        Ok(Self::from_persisted(&self.store.load()?))
    }

    fn save_risk_settings(&self, settings: &AccountRiskSettings) -> anyhow::Result<()> {
        settings.validate().map_err(anyhow::Error::msg)?;
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut cfg = self.store.load().unwrap_or_default();
        Self::apply_settings(&mut cfg, settings);
        self.store.save(&cfg)
    }

    fn owner_epoch(&self) -> u64 {
        1
    }

    fn restored_requires_reconcile(&self) -> bool {
        false
    }

    fn load_latest_nuke_startup_status(&self) -> anyhow::Result<Option<NukeStartupStatus>> {
        Ok(None)
    }

    fn set_risk_paused(&self, paused: bool) -> anyhow::Result<AccountRiskSettings> {
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut cfg = self.store.load().unwrap_or_default();
        cfg.paused = paused;
        self.store.save(&cfg)?;
        Ok(Self::from_persisted(&cfg))
    }

    fn set_risk_paused_with_seq(&self, paused: bool) -> anyhow::Result<(AccountRiskSettings, u64)> {
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut cfg = self.store.load().unwrap_or_default();
        cfg.paused = paused;
        self.store.save(&cfg)?;
        let seq = self.commit_seq.fetch_add(1, Ordering::SeqCst) + 1;
        Ok((Self::from_persisted(&cfg), seq))
    }

    fn clear_risk_limits(&self) -> anyhow::Result<AccountRiskSettings> {
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut cfg = self.store.load().unwrap_or_default();
        cfg.max_order_notional = None;
        cfg.max_market_exposure = None;
        cfg.max_account_exposure = None;
        self.store.save(&cfg)?;
        Ok(Self::from_persisted(&cfg))
    }

    fn configure_risk_limits(
        &self,
        update: RiskLimitUpdate,
    ) -> anyhow::Result<AccountRiskSettings> {
        let _guard = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut cfg = self.store.load().unwrap_or_default();
        if let Some(v) = update.max_order_notional {
            cfg.max_order_notional = Some(v);
        }
        if let Some(v) = update.max_market_exposure {
            cfg.max_market_exposure = Some(v);
        }
        if let Some(v) = update.max_account_exposure {
            cfg.max_account_exposure = Some(v);
        }
        if let Some(v) = update.max_adverse_price_bps {
            cfg.max_adverse_price_bps = Some(v);
        }
        if let Some(v) = update.max_spread_bps {
            cfg.max_spread_bps = Some(v);
        }
        self.store.save(&cfg)?;
        Ok(Self::from_persisted(&cfg))
    }

    fn clear_restored_reconcile_flag(&self) -> anyhow::Result<()> {
        Ok(())
    }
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
pub fn spawn_backtest_host<D: HistoricalDataDecoder + 'static>(
    registry: &VenueRegistry,
    decoder: D,
    cfg: BacktestRunConfig,
) -> anyhow::Result<BacktestHostHandle> {
    let venue_cfg = simulated_venue_spec_from_registry(registry, &cfg.venue, cfg.initial_balance)?;
    BacktestHostHandle::spawn(venue_cfg, ReplayBacktestSource::new(decoder), cfg)
}
