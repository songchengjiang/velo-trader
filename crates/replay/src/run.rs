//! One validated historical dataset for interactive and batch playback.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::Path,
    sync::Arc,
};

use anyhow::{Result, ensure};
use nautilus_model::{
    data::{BarType, Data},
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use velo_command::{
    binding::{BindingInput, BindingSpec, Role, Targets, normalize_bindings},
    manifest::{FundingMode, RunFile},
};
use velo_engine_core::{
    backtest_host::{
        BacktestDataBatch, BacktestDataSource, BacktestDataStream, funding::FundingPlan,
    },
    bridge::BridgeSubscriptions,
};

use crate::{
    Catalog, HistoricalDataDecoder, HyperliquidL2ParquetDecoder, MarketMerge, Payload,
    RequiredSource, Source, frame_to_nautilus_data,
};

#[derive(Clone, Debug)]
pub struct Dataset {
    funding: FundingMode,
    catalog: Arc<Catalog>,
    pub instruments: Vec<InstrumentAny>,
    pub bindings: Vec<(String, Targets)>,
    pub from: u64,
    pub to: u64,
    pub warmup_ms: u64,
    data_from: u64,
    pub catalog_hash: String,
    required: Vec<RequiredSource>,
    verify_hash: bool,
}

impl Dataset {
    pub fn load(dir: &Path, run: Option<&RunFile>) -> Result<Self> {
        Self::load_with_options(dir, run, false)
    }

    pub fn load_with_options(dir: &Path, run: Option<&RunFile>, verify_hash: bool) -> Result<Self> {
        let catalog = Arc::new(Catalog::load(&dir.join("catalog.json"))?);
        let catalog_hash = catalog.fingerprint()?;
        let mut bindings = Vec::new();
        let ids = if let Some(run) = run {
            let specs = run.specs().map_err(anyhow::Error::msg)?;
            let strategy = run
                .strategy
                .file_stem()
                .and_then(|s| s.to_str())
                .ok_or_else(|| anyhow::anyhow!("invalid strategy filename"))?
                .to_owned();
            let roles = match &specs[0] {
                BindingSpec::Roles(pairs) => pairs
                    .iter()
                    .map(|(name, _)| Role {
                        name: name.clone(),
                        trade: true,
                        depends_on: vec![],
                    })
                    .collect(),
                _ => vec![],
            };
            let inputs = specs
                .into_iter()
                .map(|spec| BindingInput {
                    strategy: strategy.clone(),
                    binding_id: None,
                    spec,
                })
                .collect();
            let normalized =
                normalize_bindings(inputs, &BTreeMap::from([(strategy, roles)]), |s| {
                    catalog.resolve(s).map_err(|e| e.to_string())
                })
                .map_err(anyhow::Error::msg)?;
            let mut all_ids = BTreeSet::new();
            for b in normalized {
                match &b.targets {
                    Targets::Single(id) => {
                        all_ids.insert(*id);
                    }
                    Targets::Roles(role_map) => {
                        all_ids.extend(role_map.values().copied());
                    }
                }
                bindings.push((b.binding_id, b.targets));
            }
            all_ids
        } else {
            catalog.ids().collect()
        };
        let (mut start, mut end, mut required) = (0, i64::MAX, Vec::new());
        for &id in &ids {
            let (a, b) = catalog.bounds(id)?;
            start = start.max(a);
            end = end.min(b);
            for (source, interval_ms) in catalog.streams(id)? {
                required.push(RequiredSource {
                    instrument: id.to_string(),
                    source,
                    interval_ms,
                    points_ms: vec![],
                });
            }
        }
        let warmup_ms = run.map_or(0, |r| r.warmup_ms);
        let from = run.and_then(|r| r.from).unwrap_or(start as u64);
        let data_from = from
            .checked_sub(warmup_ms)
            .ok_or_else(|| anyhow::anyhow!("invalid warmup"))?;
        let to = run.and_then(|r| r.to).unwrap_or(end as u64);
        ensure!(from < to, "empty trading window");
        catalog.validate_coverage(
            data_from.try_into()?,
            to.try_into()?,
            &required,
            verify_hash,
        )?;
        let funding = run.map_or(FundingMode::Required, |r| r.funding);
        let mut instruments = Vec::with_capacity(ids.len());
        for id in ids {
            let sz = catalog.precision(id, data_from as i64, to as i64)?;
            instruments.push(
                HyperliquidL2ParquetDecoder::perpetual(id, sz)?
                    .instrument()
                    .clone(),
            );
        }
        Ok(Self {
            funding,
            catalog,
            instruments,
            bindings,
            from,
            to,
            warmup_ms,
            data_from,
            catalog_hash,
            required,
            verify_hash,
        })
    }

    #[must_use]
    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    pub fn set_window(&mut self, from_ms: Option<u64>, to_ms: Option<u64>) -> Result<()> {
        let next_from = from_ms.unwrap_or(self.from);
        let next_to = to_ms.unwrap_or(self.to);
        ensure!(
            next_from < next_to,
            "empty trading window: from ({next_from}) must be before to ({next_to})"
        );
        let data_from = next_from
            .checked_sub(self.warmup_ms)
            .ok_or_else(|| anyhow::anyhow!("invalid warmup"))?;
        self.catalog.validate_coverage(
            data_from.try_into()?,
            next_to.try_into()?,
            &self.required,
            self.verify_hash,
        )?;
        self.from = next_from;
        self.to = next_to;
        self.data_from = data_from;
        Ok(())
    }

    pub fn seek(&mut self, from_ms: u64) -> Result<()> {
        self.set_window(Some(from_ms), None)
    }

    pub fn decode_all_batches(
        &self,
        chunk_frames: usize,
    ) -> Result<(Vec<BacktestDataBatch>, Vec<BacktestDataBatch>)> {
        // Shards were already verified in `Dataset::load_with_options` when `verify_hash == true`.
        let merge = self.catalog.open_with_options(
            self.data_from.try_into()?,
            self.to.try_into()?,
            &self.required,
            false,
        )?;
        let mut stream = Stream {
            merge,
            from: self.from,
            chunk: chunk_frames.max(1),
            pending: VecDeque::new(),
            lookahead: None,
        };
        let (mut warmup, mut active) = (Vec::new(), Vec::new());
        while let Some(b) = stream.next_warmup_batch()? {
            warmup.push(b);
        }
        while let Some(b) = stream.next_batch()? {
            active.push(b);
        }
        Ok((warmup, active))
    }

    pub fn resolve(&self, name: &str) -> Result<&InstrumentAny> {
        self.instrument_by_id(self.catalog.resolve(name)?)
    }

    pub fn instrument_by_id(&self, id: InstrumentId) -> Result<&InstrumentAny> {
        self.instruments
            .iter()
            .find(|i| i.id() == id)
            .ok_or_else(|| anyhow::anyhow!("instrument {id} is outside this run"))
    }

    pub fn bars(&self, id: InstrumentId) -> Result<BTreeMap<String, BarType>> {
        self.instrument_by_id(id)?;
        Ok(self
            .catalog
            .streams(id)?
            .into_iter()
            .filter_map(|(_, ms)| {
                let period = crate::catalog::interval_name(ms?).ok()?;
                let (step, unit) = period.split_once('-')?;
                Some((
                    format!("{step}{}", unit[..1].to_ascii_lowercase()),
                    format!("{id}-{period}-LAST-EXTERNAL").parse().ok()?,
                ))
            })
            .collect())
    }

    pub fn check_inputs(&self, sub: &BridgeSubscriptions) -> Result<()> {
        let mut all_bars = BTreeSet::new();
        for id in sub.all_instruments() {
            let bars = self.bars(id)?;
            ensure!(
                !sub.wants_trades(id)
                    || self.catalog.streams(id)?.contains(&(Source::Trades, None)),
                "missing trades for {id}"
            );
            all_bars.extend(bars.into_values());
        }
        for bt in &sub.bar_types {
            ensure!(all_bars.contains(bt), "missing bars for {bt}");
        }
        Ok(())
    }
}

impl BacktestDataSource for Dataset {
    fn binding_ids(&self) -> Vec<String> {
        self.bindings.iter().map(|(k, _)| k.clone()).collect()
    }
    fn funding(&self) -> Result<Option<FundingPlan>> {
        if self.funding == FundingMode::Disabled {
            return Ok(None);
        }
        Ok(Some(
            self.catalog.funding_plan(
                self.instruments
                    .iter()
                    .map(|i| (i.id(), i.size_precision())),
                self.from,
                self.to,
            )?,
        ))
    }
    fn record_ledger(&self) -> bool {
        !self.bindings.is_empty()
    }
    fn instrument(&self) -> &InstrumentAny {
        &self.instruments[0]
    }
    fn instruments(&self) -> Vec<InstrumentAny> {
        self.instruments.clone()
    }
    fn validate_subscription(&self, sub: &BridgeSubscriptions) -> Result<()> {
        self.check_inputs(sub)
    }
    fn open_stream(
        self: Box<Self>,
        _: &Path,
        from: u64,
        to: u64,
        chunk: usize,
    ) -> Result<Box<dyn BacktestDataStream>> {
        ensure!(
            (from, to) == (self.from, self.to),
            "catalog window changed after validation"
        );
        let merge = self.catalog.open_with_options(
            self.data_from.try_into()?,
            to.try_into()?,
            &self.required,
            false,
        )?;
        Ok(Box::new(Stream {
            merge,
            from,
            chunk: chunk.max(1),
            pending: VecDeque::new(),
            lookahead: None,
        }))
    }
}

struct Stream {
    merge: MarketMerge,
    from: u64,
    chunk: usize,
    pending: VecDeque<crate::MarketEvent>,
    lookahead: Option<crate::MarketEvent>,
}

struct StreamDecodedFrame {
    time_ms: u64,
    data: Vec<Data>,
    quote_frames: Vec<(InstrumentId, u64)>,
}

impl Stream {
    fn next_stream_frame(&mut self) -> Result<Option<StreamDecodedFrame>> {
        if self.pending.is_empty() {
            let Some(first) = self
                .lookahead
                .take()
                .map(Ok)
                .or_else(|| self.merge.next_event().transpose())
                .transpose()?
            else {
                return Ok(None);
            };
            let ts = first.visible_ms;
            self.pending.push_back(first);
            while let Some(next) = self.merge.next_event()? {
                if next.visible_ms != ts {
                    self.lookahead = Some(next);
                    break;
                }
                self.pending.push_back(next);
            }
        }
        let event = self.pending.pop_front().unwrap();
        let mut quote_frames = Vec::new();
        let data = match event.payload {
            Payload::L2(f) => {
                ensure!(
                    f.sequence == event.source_frame_seq && f.deltas.sequence == f.sequence,
                    "L2 frame sequence mismatch"
                );
                quote_frames.push((event.instrument_id, event.source_frame_seq));
                frame_to_nautilus_data(*f)
            }
            Payload::Trade(t) => vec![Data::Trade(t)],
            Payload::Bar(b) => vec![Data::Bar(b)],
        };
        Ok(Some(StreamDecodedFrame {
            time_ms: event.visible_ms as u64,
            data,
            quote_frames,
        }))
    }
}

impl BacktestDataStream for Stream {
    fn next_warmup_batch(&mut self) -> Result<Option<BacktestDataBatch>> {
        if self.lookahead.is_none() {
            self.lookahead = self.merge.next_event()?;
        }
        if self
            .lookahead
            .as_ref()
            .is_none_or(|e| e.visible_ms as u64 >= self.from)
        {
            return Ok(None);
        }
        self.next_batch()
    }

    fn next_batch(&mut self) -> Result<Option<BacktestDataBatch>> {
        let mut batch = BacktestDataBatch {
            first_time_ms: 0,
            last_time_ms: 0,
            frames: 0,
            data: Vec::new(),
            quote_frames: Vec::new(),
        };
        while batch.frames < self.chunk as u64 || !self.pending.is_empty() {
            if batch.frames > 0
                && self.pending.is_empty()
                && batch.first_time_ms < self.from
                && self
                    .lookahead
                    .as_ref()
                    .is_some_and(|e| e.visible_ms as u64 >= self.from)
            {
                break;
            }
            let Some(f) = self.next_stream_frame()? else {
                break;
            };
            if batch.frames == 0 {
                batch.first_time_ms = f.time_ms;
            }
            batch.last_time_ms = f.time_ms;
            batch.frames += 1;
            batch.data.extend(f.data);
            batch.quote_frames.extend(f.quote_frames);
        }
        Ok((batch.frames > 0).then_some(batch))
    }
}
