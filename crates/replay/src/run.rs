//! One validated historical dataset for interactive and batch playback.

use std::{
    collections::{BTreeMap, BTreeSet},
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
    manifest::{BarSource, FundingMode, RunFile},
    strategy_step::InputGap,
};
use velo_engine_core::{
    backtest_host::{
        BacktestDataBatch, BacktestDataSource, BacktestDataStream, BacktestDecodedFrame,
        HistoricalInputs, MarketStreams, funding::FundingPlan, timeframe,
    },
    bridge::BridgeSubscriptions,
};

use crate::{
    Catalog, HistoricalDataDecoder, HyperliquidL2ParquetDecoder, MarketMerge, Payload,
    RequiredSource, Source, frame_to_nautilus_data,
};

pub fn single_file_streams(
    instrument: &InstrumentAny,
    bars: &[String],
    bar_source: BarSource,
) -> Result<MarketStreams> {
    let id = instrument.id();
    let mut feeds = HistoricalInputs {
        l2: true,
        bar_source,
        ..Default::default()
    };
    feeds.bind_bars(id, bars)?;
    Ok([(id, feeds)].into())
}

pub fn describe_bars(streams: &MarketStreams) -> BTreeMap<InstrumentId, Vec<String>> {
    streams
        .iter()
        .map(|(&id, feeds)| (id, feeds.bars.iter().map(ToString::to_string).collect()))
        .collect()
}

/// Resolve the file list and the per-instrument inputs from the same selection.
/// Only selected files are opened, hashed or included in the window calculation.
fn select_streams(
    catalog: &Catalog,
    ids: &BTreeSet<InstrumentId>,
    run: Option<&RunFile>,
) -> Result<(Vec<RequiredSource>, MarketStreams)> {
    let selectors = run.map_or(&[][..], |r| r.market_data.as_slice());
    let mut requested = BTreeSet::new();
    for name in selectors {
        ensure!(!name.is_empty(), "empty market data selector");
        ensure!(
            requested.insert(name.as_str()),
            "duplicate market data selector {name}"
        );
    }
    let mut required = Vec::new();
    let mut selected = MarketStreams::new();
    for &id in ids {
        let mut feeds = HistoricalInputs {
            bar_source: run.map_or(BarSource::Auto, |r| r.bar_source),
            ..Default::default()
        };
        let mut missing = requested.clone();
        let mut include = |name: &str| requested.is_empty() || missing.remove(name);
        let mut candidates = Vec::new();
        for (source, interval_ms) in catalog.streams(id)? {
            let bar = match (source, interval_ms) {
                (Source::L2Book, None) if include("l2") => {
                    feeds.l2 = true;
                    None
                }
                (Source::Quotes, None) if include("quotes") => {
                    feeds.quotes = true;
                    None
                }
                (Source::Trades, None) if include("trades") => {
                    feeds.trades = true;
                    None
                }
                (Source::Bars, Some(ms)) => {
                    let period = crate::catalog::interval_name(ms)?;
                    let bt = format!("{id}-{period}-LAST-EXTERNAL").parse()?;
                    if !include(&format!("bar:{}", timeframe(&bt))) {
                        continue;
                    }
                    feeds.bars.push(bt);
                    Some(bt)
                }
                _ => continue,
            };
            candidates.push((source, interval_ms, bar));
        }
        if let Some(name) = missing.first() {
            anyhow::bail!("missing or unsupported market data selector {name} for {id}");
        }
        if feeds.l2 && feeds.quotes {
            ensure!(
                requested.is_empty(),
                "l2 already includes a paired quote for {id}; select either l2 or quotes"
            );
            feeds.quotes = false;
        }
        feeds.bind_bars(id, run.map_or(&[], |r| r.bars.as_slice()))?;
        for (source, interval_ms, bar) in candidates {
            if source == Source::Quotes && !feeds.quotes
                || bar.is_some_and(|bt| !feeds.bars.contains(&bt))
            {
                continue;
            }
            required.push(RequiredSource {
                instrument: id.to_string(),
                source,
                interval_ms,
                points_ms: vec![],
            });
        }
        ensure!(feeds.execution().is_some(), "no market data for {id}");
        ensure!(
            !run.is_some_and(|r| r.queue_position) || (feeds.l2 && feeds.trades),
            "queue_position requires both L2 and trades for {id}"
        );
        selected.insert(id, feeds);
    }
    Ok((required, selected))
}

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
    selected: MarketStreams,
    verify_hash: bool,
}

impl Dataset {
    pub fn load(dir: &Path, run: Option<&RunFile>) -> Result<Self> {
        Self::load_with_options(dir, run, false)
    }

    pub fn load_with_options(dir: &Path, run: Option<&RunFile>, verify_hash: bool) -> Result<Self> {
        Self::load_controlled(dir, run, verify_hash, Default::default())
    }

    pub fn load_controlled(
        dir: &Path,
        run: Option<&RunFile>,
        verify_hash: bool,
        control: crate::reader::DecodeControl,
    ) -> Result<Self> {
        control.check()?;
        let catalog = Arc::new(Catalog::load_controlled(
            &dir.join("catalog.json"),
            control,
        )?);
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
        let (required, selected) = select_streams(&catalog, &ids, run)?;
        // Every selected stream participates, including the warmup range.
        // Explicit endpoints are never shortened to hide missing coverage.
        let warmup_ms = run.map_or(0, |r| r.warmup_ms);
        let (from, to) = match (run.and_then(|r| r.from), run.and_then(|r| r.to)) {
            (Some(from), Some(to)) => (from, to),
            (from, to) => {
                let (start, end) = catalog.common_bounds(&required)?;
                (
                    from.unwrap_or((start as u64).saturating_add(warmup_ms)),
                    to.unwrap_or(end as u64),
                )
            }
        };
        let data_from = from
            .checked_sub(warmup_ms)
            .ok_or_else(|| anyhow::anyhow!("invalid warmup"))?;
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
            selected,
            verify_hash,
        })
    }

    #[must_use]
    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    pub fn source_count(&self) -> usize {
        self.required.len()
    }

    pub fn bar_plan(&self) -> BTreeMap<InstrumentId, Vec<String>> {
        describe_bars(&self.selected)
    }

    pub fn market_data(&self) -> BTreeMap<InstrumentId, Vec<String>> {
        self.describe_streams(None)
    }

    /// Inputs used for fills, excluding signal-only aggregates.
    pub fn execution_data(&self, trade_execution: bool) -> BTreeMap<InstrumentId, Vec<String>> {
        self.describe_streams(Some(trade_execution))
    }

    fn describe_streams(&self, execution: Option<bool>) -> BTreeMap<InstrumentId, Vec<String>> {
        self.selected
            .iter()
            .map(|(&id, streams)| {
                let names = streams
                    .l2
                    .then(|| "l2".to_owned())
                    .into_iter()
                    .chain(streams.quotes.then(|| "quotes".to_owned()))
                    .chain(
                        (streams.trades && execution.unwrap_or(true)).then(|| "trades".to_owned()),
                    )
                    .chain(
                        streams
                            .bars
                            .iter()
                            .filter(|bt| {
                                !bt.is_internally_aggregated()
                                    && (execution.is_none()
                                        || streams.execution_bar() == Some(**bt))
                            })
                            .map(|bt| format!("bar:{}", timeframe(bt))),
                    )
                    .collect();
                (id, names)
            })
            .collect()
    }

    pub fn has_l2(&self, id: InstrumentId) -> bool {
        self.selected.get(&id).is_some_and(|s| s.l2)
    }

    pub fn has_trades(&self, id: InstrumentId) -> bool {
        self.selected.get(&id).is_some_and(|s| s.trades)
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
        self.decode_with(chunk_frames, |_| Ok(()))
    }

    /// Admit each complete batch before retaining it, including the pre-roll.
    pub fn decode_with(
        &self,
        chunk_frames: usize,
        mut retain: impl FnMut(&BacktestDataBatch) -> Result<()>,
    ) -> Result<(Vec<BacktestDataBatch>, Vec<BacktestDataBatch>)> {
        self.catalog.control.check()?;
        let mut stream = self.stream(chunk_frames)?;
        let (mut warmup, mut active) = (Vec::new(), Vec::new());
        while let Some(b) = stream.next_warmup_batch()? {
            retain(&b)?;
            warmup.push(b);
        }
        while let Some(b) = stream.next_batch()? {
            retain(&b)?;
            active.push(b);
        }
        self.catalog.control.check()?;
        Ok((warmup, active))
    }

    fn stream(&self, chunk: usize) -> Result<Stream> {
        // Shards were already checked while loading the dataset.
        Ok(Stream {
            merge: self.catalog.open(
                self.data_from.try_into()?,
                self.to.try_into()?,
                &self.required,
            )?,
            control: self.catalog.control.clone(),
            from: self.from,
            chunk: chunk.max(1),
            lookahead: None,
        })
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
        self.selected
            .get(&id)
            .map(|s| s.bars.iter().map(|bt| (timeframe(bt), *bt)).collect())
            .ok_or_else(|| anyhow::anyhow!("instrument {id} is outside this run"))
    }

    pub fn check_inputs(&self, sub: &BridgeSubscriptions) -> Result<()> {
        for id in sub.all_instruments() {
            ensure!(
                self.selected.contains_key(&id),
                "instrument {id} is outside this run"
            );
        }
        for bt in &sub.bar_types {
            ensure!(
                sub.contains_instrument(bt.instrument_id()),
                "unbound bar instrument {bt}"
            );
        }
        // Callback declarations route available events. Only explicit indicator
        // and cross-role dependencies require an input to exist at startup.
        if let Some(gate) = &sub.role_gate {
            let available = |id, gap| match gap {
                InputGap::Quote => self
                    .selected
                    .get(&id)
                    .is_some_and(HistoricalInputs::has_quotes),
                InputGap::BookDeltas => self.has_l2(id),
                InputGap::Trade => self.has_trades(id),
                InputGap::Bar(bt) => self.selected.get(&id).is_some_and(|s| s.supports(bt)),
            };
            for (&target, dependencies) in &gate.plan.required {
                for &(id, gap) in &dependencies.feeds {
                    if id != target {
                        ensure!(
                            available(id, gap),
                            "missing {gap:?} dependency on {id} for {target}"
                        );
                    }
                }
            }
            for input in gate.plan.indicator_inputs.values().flatten() {
                let id = gate
                    .plan
                    .session
                    .resolve(Some(&input.role))
                    .map_err(anyhow::Error::msg)?;
                let included = match input.input.as_str() {
                    "quote" => self
                        .selected
                        .get(&id)
                        .is_some_and(HistoricalInputs::has_quotes),
                    "book_deltas" => self.has_l2(id),
                    "trade" => self.has_trades(id),
                    name => name.strip_prefix("bar:").is_some_and(|tf| {
                        self.selected.get(&id).is_some_and(|s| {
                            gate.plan
                                .bars
                                .get(&format!("{id}/{tf}"))
                                .is_some_and(|bt| s.supports(*bt))
                        })
                    }),
                };
                ensure!(included, "missing indicator input {} on {id}", input.input);
            }
        }
        Ok(())
    }
}

impl BacktestDataSource for Dataset {
    fn market_streams(&self) -> Result<Option<MarketStreams>> {
        Ok(Some(self.selected.clone()))
    }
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
        Ok(Box::new(self.stream(chunk)?))
    }
}

struct Stream {
    merge: MarketMerge,
    from: u64,
    chunk: usize,
    control: crate::reader::DecodeControl,
    lookahead: Option<crate::MarketEvent>,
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

    fn next_decoded_frame(&mut self) -> Result<Option<BacktestDecodedFrame>> {
        self.control.check()?;
        let event = match self.lookahead.take() {
            Some(e) => e,
            None => match self.merge.next_event()? {
                Some(e) => e,
                None => return Ok(None),
            },
        };
        self.lookahead = self.merge.next_event()?;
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
            Payload::Quote(q) => vec![Data::Quote(q)],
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
            data: Vec::new(),
            quote_frames: Vec::new(),
        };
        let mut heap = 0usize;
        while let Some(f) = self.next_decoded_frame()? {
            if let Some(Data::BookDeltas(book)) = f.data.first() {
                heap = heap
                    .saturating_add(size_of_val(book.as_ref()))
                    .saturating_add(
                        book.deltas.capacity() * size_of::<nautilus_model::data::OrderBookDelta>(),
                    );
            }
            if batch.frames == 0 {
                batch.first_time_ms = f.time_ms;
            }
            batch.last_time_ms = f.time_ms;
            batch.frames += 1;
            batch.data.extend(f.data);
            batch.quote_frames.extend(f.quote_frames);
            self.control.admit(
                heap.saturating_add(batch.data.capacity() * size_of::<Data>())
                    .saturating_add(
                        batch.quote_frames.capacity() * size_of::<(InstrumentId, u64)>(),
                    ),
            )?;
            // Never split a timestamp, even when a group crosses the nominal
            // chunk boundary. Keep just one look-ahead instead of the whole group.
            let Some(next) = self.lookahead.as_ref() else {
                break;
            };
            let ts = next.visible_ms as u64;
            if (batch.frames >= self.chunk as u64 && ts != batch.last_time_ms)
                || (batch.first_time_ms < self.from && ts >= self.from)
            {
                break;
            }
        }
        Ok((batch.frames > 0).then_some(batch))
    }
}
