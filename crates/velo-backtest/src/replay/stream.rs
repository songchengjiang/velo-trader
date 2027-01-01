// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming contract for files, catalogs and cached optimization windows.
use std::{path::Path, sync::Arc};

use nautilus_model::instruments::InstrumentAny;
use velo_engine_core::bridge::BridgeSubscriptions;
use velo_venues_core::funding::FundingPlan;

use super::{DataBatch, MarketStreams};

pub trait BacktestDataStream {
    fn next_warmup_batch(&mut self) -> anyhow::Result<Option<DataBatch>> {
        Ok(None)
    }
    fn next_batch(&mut self) -> anyhow::Result<Option<DataBatch>>;
}

pub trait BacktestDataSource: Send + 'static {
    /// A source without an explicit plan supplies paired L2 deltas and quotes.
    fn market_streams(&self) -> anyhow::Result<Option<MarketStreams>> {
        Ok(None)
    }
    fn instrument(&self) -> &InstrumentAny;
    fn instruments(&self) -> &[InstrumentAny] {
        std::slice::from_ref(self.instrument())
    }
    fn record_ledger(&self) -> bool {
        false
    }
    fn funding(&self) -> anyhow::Result<Option<FundingPlan>> {
        Ok(Some(FundingPlan::default()))
    }
    fn binding_ids(&self) -> Vec<String> {
        Vec::new()
    }
    fn validate_subscription(&self, _: &BridgeSubscriptions) -> anyhow::Result<()> {
        Ok(())
    }
    fn open_stream(
        self: Box<Self>,
        parquet_path: &Path,
        from_ms: u64,
        to_ms: u64,
        chunk_frames: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>>;
}

pub type SubscriptionValidator =
    Arc<dyn Fn(&BridgeSubscriptions) -> anyhow::Result<()> + Send + Sync>;

/// Shared read-only in-memory dataset for zero-I/O parallel parameter optimization.
#[derive(Clone)]
pub struct InMemoryDataSource {
    pub market_streams: Option<MarketStreams>,
    pub instruments: Vec<InstrumentAny>,
    pub warmup_batches: Arc<Vec<DataBatch>>,
    pub batches: Arc<Vec<DataBatch>>,
    pub funding: Option<FundingPlan>,
    pub binding_ids: Vec<String>,
    pub record_ledger: bool,
    pub validator: Option<SubscriptionValidator>,
}

struct InMemoryDataStream {
    warmup: Arc<Vec<DataBatch>>,
    warmup_idx: usize,
    batches: Arc<Vec<DataBatch>>,
    batch_idx: usize,
}

impl BacktestDataStream for InMemoryDataStream {
    fn next_warmup_batch(&mut self) -> anyhow::Result<Option<DataBatch>> {
        let out = self.warmup.get(self.warmup_idx).cloned();
        if out.is_some() {
            self.warmup_idx += 1;
        }
        Ok(out)
    }
    fn next_batch(&mut self) -> anyhow::Result<Option<DataBatch>> {
        let out = self.batches.get(self.batch_idx).cloned();
        if out.is_some() {
            self.batch_idx += 1;
        }
        Ok(out)
    }
}

impl BacktestDataSource for InMemoryDataSource {
    fn market_streams(&self) -> anyhow::Result<Option<MarketStreams>> {
        Ok(self.market_streams.clone())
    }
    fn instrument(&self) -> &InstrumentAny {
        &self.instruments[0]
    }
    fn instruments(&self) -> &[InstrumentAny] {
        &self.instruments
    }
    fn record_ledger(&self) -> bool {
        self.record_ledger
    }
    fn funding(&self) -> anyhow::Result<Option<FundingPlan>> {
        Ok(self.funding.clone())
    }
    fn binding_ids(&self) -> Vec<String> {
        self.binding_ids.clone()
    }
    fn validate_subscription(&self, sub: &BridgeSubscriptions) -> anyhow::Result<()> {
        if let Some(v) = &self.validator {
            v(sub)
        } else {
            Ok(())
        }
    }
    fn open_stream(
        self: Box<Self>,
        _: &Path,
        _: u64,
        _: u64,
        _: usize,
    ) -> anyhow::Result<Box<dyn BacktestDataStream>> {
        Ok(Box::new(InMemoryDataStream {
            warmup: self.warmup_batches,
            warmup_idx: 0,
            batches: self.batches,
            batch_idx: 0,
        }))
    }
}
