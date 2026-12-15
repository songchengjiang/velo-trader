//! One validated historical dataset for interactive and batch playback.
//! The directory is never used to resolve daemon state or credentials.
use crate::{
    Catalog, HistoricalDataDecoder, HyperliquidL2ParquetDecoder, MarketMerge, Payload,
    RequiredSource, Source, frame_to_nautilus_data,
};
use anyhow::{Result, ensure};
use nautilus_model::{
    data::{BarType, Data},
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::Path,
    sync::Arc,
};
use velo_command::{
    binding::{BindingInput, BindingSpec, Role, Targets, normalize_bindings},
    manifest::{FundingMode, RunFile},
};
use velo_engine_core::{
    backtest_host::{
        BacktestDataBatch, BacktestDataSource, BacktestDataStream, BacktestDecodedFrame,
        funding::FundingPlan,
    },
    bridge::BridgeSubscriptions,
};

#[derive(Clone, Debug)]
pub struct Dataset {
    funding: FundingMode,
    catalog: Arc<Catalog>,
    pub instruments: Vec<InstrumentAny>,
    pub bindings: Vec<(String, InstrumentId)>,
    pub role_bindings: BTreeMap<String, Vec<(String, InstrumentId)>>,
    pub from: u64,
    pub to: u64,
    pub warmup_ms: u64,
    data_from: u64,
    pub catalog_hash: String,
    required: Vec<RequiredSource>,
}

impl Dataset {
    pub fn load(dir: &Path, run: Option<&RunFile>) -> Result<Self> {
        let path = dir.join("catalog.json");
        let catalog = Arc::new(Catalog::load(&path)?);
        let catalog_hash = catalog.fingerprint()?;
        let mut bindings = Vec::new();
        let mut role_bindings = BTreeMap::new();
        let ids = if let Some(run) = run {
            let specs = run.specs().map_err(anyhow::Error::msg)?;
            let strategy = run
                .strategy
                .file_stem()
                .and_then(|s| s.to_str())
                .ok_or_else(|| anyhow::anyhow!("invalid strategy filename"))?
                .to_owned();
            // Validate the entire role mapping (including alias collisions) before mounting.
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
            for binding in normalized {
                match binding.targets {
                    Targets::Single(id) => {
                        all_ids.insert(id);
                        bindings.push((binding.binding_id, id));
                    }
                    Targets::Roles(role_map) => {
                        let pairs: Vec<(String, InstrumentId)> = role_map.into_iter().collect();
                        let primary = pairs
                            .first()
                            .map(|(_, id)| *id)
                            .ok_or_else(|| anyhow::anyhow!("empty role binding"))?;
                        for (_, id) in &pairs {
                            all_ids.insert(*id);
                        }
                        bindings.push((binding.binding_id.clone(), primary));
                        role_bindings.insert(binding.binding_id, pairs);
                    }
                }
            }
            all_ids
        } else {
            catalog.ids().collect()
        };
        let mut start = 0;
        let mut end = i64::MAX;
        let mut required = Vec::new();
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
        catalog.open(data_from.try_into()?, to.try_into()?, &required)?;
        let mut instruments = Vec::new();
        let funding = run.map_or(FundingMode::Required, |r| r.funding);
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
            role_bindings,
            from,
            to,
            warmup_ms,
            data_from,
            catalog_hash,
            required,
        })
    }

    pub fn resolve(&self, name: &str) -> Result<&InstrumentAny> {
        self.instrument_by_id(self.catalog.resolve(name)?)
    }

    /// Revalidate an existing binding against the selected run, bypassing aliases.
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
                let ms = ms?;
                let period = crate::catalog::interval_name(ms).ok()?;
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
                !sub.trades || self.catalog.streams(id)?.contains(&(Source::Trades, None)),
                "missing trades for {id}"
            );
            all_bars.extend(bars.into_values());
        }
        for bt in &sub.bar_types {
            ensure!(all_bars.contains(bt), "missing bars for {bt}")
        }
        Ok(())
    }
}

impl BacktestDataSource for Dataset {
    fn binding_ids(&self) -> Vec<String> {
        self.bindings.iter().map(|(key, _)| key.clone()).collect()
    }
    fn funding(&self) -> Result<Option<FundingPlan>> {
        if self.funding == FundingMode::Disabled {
            return Ok(None);
        }
        // Only a batch host requests settlement inputs. Keep Replay's market
        // subscriptions, warm-up window and control clock independent of funding.
        let plan = self.catalog.funding_plan(
            self.instruments
                .iter()
                .map(|i| (i.id(), i.size_precision())),
            self.from,
            self.to,
        )?;
        Ok(Some(plan))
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
        let merge =
            self.catalog
                .open(self.data_from.try_into()?, to.try_into()?, &self.required)?;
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
impl BacktestDataStream for Stream {
    fn next_warmup_batch(&mut self) -> Result<Option<BacktestDataBatch>> {
        // Keep the first active event in lookahead. Never split a visibility
        // group, even when the requested chunk spans the trading boundary.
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

    fn next_decoded_frame(&mut self) -> Result<Option<BacktestDecodedFrame>> {
        if self.pending.is_empty() {
            let Some(first) = (match self.lookahead.take() {
                Some(e) => Some(e),
                None => self.merge.next_event()?,
            }) else {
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
            // Keep MarketMerge's source, instrument and physical row ordering.
            // Batch boundaries may never split an equal-visibility group.
        }
        let event = self.pending.pop_front().unwrap();
        let mut quote_frames = vec![];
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
        Ok(Some(BacktestDecodedFrame {
            time_ms: event.visible_ms as u64,
            data,
            quote_frames,
        }))
    }

    fn next_batch(&mut self) -> Result<Option<BacktestDataBatch>> {
        let mut batch = BacktestDataBatch {
            first_time_ms: 0,
            last_time_ms: 0,
            frames: 0,
            data: vec![],
            quote_frames: vec![],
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
            let Some(f) = self.next_decoded_frame()? else {
                break;
            };
            if batch.frames == 0 {
                batch.first_time_ms = f.time_ms
            }
            batch.last_time_ms = f.time_ms;
            batch.frames += 1;
            batch.data.extend(f.data);
            batch.quote_frames.extend(f.quote_frames);
        }
        Ok((batch.frames > 0).then_some(batch))
    }
}
