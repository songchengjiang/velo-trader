//! Per-coin validated rolling Parquet pipeline with rollover grace window,
//! non-blocking `spawn_blocking` encoding, and strict anti-pseudo-continuity gap sealing.

use std::{
    collections::HashMap,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use arrow_schema::Schema;
use parquet::arrow::ArrowWriter;
use tokio::{sync::mpsc, time::Instant};
use tracing::{error, info, warn};

use crate::{
    index::{GapEntry, ShardSource, sha256_file_hex},
    metrics::Metrics,
    schema::{
        PARQUET_ROW_GROUP_ROWS, build_depth_batch, build_trade_batch, order_book_depth_schema,
        parquet_writer_properties, trade_tick_schema,
    },
    storage::publish::{MarketBucketCommit, Publisher, StagedShardFile},
    validate::{
        RawBook, RawTrade, TradeSide, ValidatedBook, ValidatedTrade, canonical_instrument_id,
        now_utc_ms, validate_book, validate_trade,
    },
};

use super::arbiter::{DualLegArbitrator, Frame, RecentTradeWindow};
use crate::config::WsConfig;

pub struct LegEvent {
    pub leg: usize,
    pub epoch: u64,
    pub event: CoinEvent,
    pub received: Instant,
}

static STAGING_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
pub enum CoinEvent {
    Book(RawBook),
    Trade(RawTrade),
}

#[derive(Debug)]
pub enum ControlCmd {
    LegActive {
        leg: usize,
        epoch: u64,
        force: Arc<tokio::sync::Notify>,
    },
    LegFault {
        leg: usize,
        epoch: u64,
        reason: String,
        done: tokio::sync::oneshot::Sender<()>,
    },
    FaultSeal {
        reason: String,
    },
    UpdateSpec {
        sz_decimals: u8,
    },
    Shutdown,
}

#[derive(Clone)]
pub struct CoinPipelineHandle {
    pub coin: String,
    pub leg_data_tx: Vec<mpsc::Sender<LegEvent>>,
    pub ctrl_tx: mpsc::Sender<ControlCmd>,
}

/// Synchronous single-stream Parquet file writer living inside `.staging/`
/// and invoked via `tokio::task::spawn_blocking`.
struct ParquetPartWriter {
    path: PathBuf,
    writer: ArrowWriter<File>,
    rows: u64,
    first_ts_ms: Option<u64>,
    last_ts_ms: Option<u64>,
}

impl ParquetPartWriter {
    fn create(path: PathBuf, schema: Arc<Schema>) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = File::create(&path)
            .with_context(|| format!("failed to create staging parquet {}", path.display()))?;
        let props = parquet_writer_properties()?;
        let writer = ArrowWriter::try_new(file, schema, Some(props))?;
        Ok(Self {
            path,
            writer,
            rows: 0,
            first_ts_ms: None,
            last_ts_ms: None,
        })
    }

    fn write_batch(
        &mut self,
        batch: &arrow_array::RecordBatch,
        first_ts_ms: u64,
        last_ts_ms: u64,
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.writer.write(batch)?;
        self.rows += batch.num_rows() as u64;
        if self.first_ts_ms.is_none() {
            self.first_ts_ms = Some(first_ts_ms);
        }
        self.last_ts_ms = Some(last_ts_ms);
        Ok(())
    }

    fn finish(self, source: ShardSource, fallback_ts_ms: u64) -> Result<StagedShardFile> {
        let file = self.writer.into_inner()?;
        file.sync_all()?;
        drop(file);
        let sha256 = sha256_file_hex(&self.path)?;
        let first_ts_ms = self.first_ts_ms.unwrap_or(fallback_ts_ms);
        let last_ts_ms = self.last_ts_ms.unwrap_or(first_ts_ms);
        Ok(StagedShardFile {
            source,
            temp_path: self.path,
            first_ts_ms,
            last_ts_ms,
            sha256,
        })
    }

    fn abort(self) {
        let path = self.path;
        drop(self.writer);
        let _ = fs::remove_file(path);
    }
}

/// Archive inputs must pass the same row validators, schema and file writer as live WS.
pub(super) fn stage_archive(
    root: &Path,
    c: &super::publish::MarketBackfillCommit,
) -> Result<StagedShardFile> {
    use super::publish::MarketRows;
    let id = &c.instrument_id;
    let coin = crate::validate::coin_from_instrument_id(id)?;
    let sz = c.sz_decimals;
    let px = 6u8.checked_sub(sz).context("invalid szDecimals")?;
    let (source, batch, times) = match &c.rows {
        MarketRows::Books(raw) => {
            let rows = raw
                .iter()
                .enumerate()
                .map(|(i, r)| validate_book(r, coin, sz, i as u64 + 1))
                .collect::<Result<Vec<_>>>()?;
            (
                ShardSource::L2Book,
                build_depth_batch(order_book_depth_schema(id, px, sz), id, &rows)?,
                rows.iter().map(|r| r.time_ms).collect::<Vec<_>>(),
            )
        }
        MarketRows::Trades(raw) => {
            let rows = raw
                .iter()
                .map(|r| validate_trade(r, coin, sz))
                .collect::<Result<Vec<_>>>()?;
            let mut seen = std::collections::HashSet::new();
            anyhow::ensure!(
                rows.iter().all(|r| seen.insert((r.time_ms, &r.trade_id))),
                "duplicate archived trade"
            );
            (
                ShardSource::Trades,
                build_trade_batch(trade_tick_schema(id, px, sz), id, &rows)?,
                rows.iter().map(|r| r.time_ms).collect(),
            )
        }
    };
    anyhow::ensure!(
        !times.is_empty()
            && times.is_sorted()
            && times[0] >= c.from_ms
            && *times.last().unwrap() < c.to_ms,
        "invalid archive timestamps"
    );
    let path = root.join(".staging").join(format!(
        "archive_{}.part",
        STAGING_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let mut w = ParquetPartWriter::create(path, batch.schema())?;
    w.write_batch(&batch, times[0], *times.last().unwrap())?;
    w.finish(source, c.from_ms)
}

struct ActiveBucket {
    _live_day: super::publish::LiveDay,
    instrument_id: String,
    sz_decimals: u8,
    from_ms: u64,
    bucket_end_ms: u64,
    depth_schema: Arc<Schema>,
    trades_schema: Arc<Schema>,
    depth_writer: Option<ParquetPartWriter>,
    trades_writer: Option<ParquetPartWriter>,
    depth_buf: Vec<ValidatedBook>,
    trades_buf: Vec<ValidatedTrade>,
    depth_rows: u64,
    trades_rows: u64,
    max_event_ms: Option<u64>,
    gap_before: Option<GapEntry>,
    l2_crossed: bool,
    trades_crossed: bool,
}

impl ActiveBucket {
    fn open(
        publisher: &Arc<Publisher>,
        staging_root: &Path,
        instrument_id: &str,
        sz_decimals: u8,
        from_ms: u64,
        bucket_end_ms: u64,
        gap_before: Option<GapEntry>,
    ) -> Result<Self> {
        let live_day = publisher.pin_live_day(instrument_id, from_ms)?;
        let price_precision = 6u8
            .checked_sub(sz_decimals)
            .context("sz_decimals must be <= 6")?;
        let depth_schema = order_book_depth_schema(instrument_id, price_precision, sz_decimals);
        let trades_schema = trade_tick_schema(instrument_id, price_precision, sz_decimals);
        let id = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = staging_root.join(instrument_id);
        let depth_path = dir.join(format!("depth_{from_ms}_{id}.parquet.part"));
        let trades_path = dir.join(format!("trades_{from_ms}_{id}.parquet.part"));
        let depth_writer = ParquetPartWriter::create(depth_path, Arc::clone(&depth_schema))?;
        let trades_writer = ParquetPartWriter::create(trades_path, Arc::clone(&trades_schema))?;
        Ok(Self {
            _live_day: live_day,
            instrument_id: instrument_id.to_owned(),
            sz_decimals,
            from_ms,
            bucket_end_ms,
            depth_schema,
            trades_schema,
            depth_writer: Some(depth_writer),
            trades_writer: Some(trades_writer),
            depth_buf: Vec::with_capacity(PARQUET_ROW_GROUP_ROWS),
            trades_buf: Vec::with_capacity(PARQUET_ROW_GROUP_ROWS),
            depth_rows: 0,
            trades_rows: 0,
            max_event_ms: None,
            gap_before,
            l2_crossed: false,
            trades_crossed: false,
        })
    }

    fn flush_depth_sync(&mut self) -> Result<()> {
        if self.depth_buf.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.depth_buf);
        let first = rows[0].time_ms;
        let last = rows[rows.len() - 1].time_ms;
        let batch = build_depth_batch(Arc::clone(&self.depth_schema), &self.instrument_id, &rows)?;
        self.depth_writer
            .as_mut()
            .expect("depth writer open")
            .write_batch(&batch, first, last)?;
        Ok(())
    }

    fn flush_trades_sync(&mut self) -> Result<()> {
        if self.trades_buf.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.trades_buf);
        let first = rows[0].time_ms;
        let last = rows[rows.len() - 1].time_ms;
        let batch = build_trade_batch(Arc::clone(&self.trades_schema), &self.instrument_id, &rows)?;
        self.trades_writer
            .as_mut()
            .expect("trades writer open")
            .write_batch(&batch, first, last)?;
        Ok(())
    }

    fn push_book_sync(&mut self, book: ValidatedBook) -> Result<()> {
        self.max_event_ms = Some(
            self.max_event_ms
                .map_or(book.time_ms, |m| m.max(book.time_ms)),
        );
        self.depth_rows += 1;
        self.depth_buf.push(book);
        if self.depth_buf.len() >= PARQUET_ROW_GROUP_ROWS {
            self.flush_depth_sync()?;
        }
        Ok(())
    }

    fn push_trade_sync(&mut self, trade: ValidatedTrade) -> Result<()> {
        self.max_event_ms = Some(
            self.max_event_ms
                .map_or(trade.time_ms, |m| m.max(trade.time_ms)),
        );
        self.trades_rows += 1;
        self.trades_buf.push(trade);
        if self.trades_buf.len() >= PARQUET_ROW_GROUP_ROWS {
            self.flush_trades_sync()?;
        }
        Ok(())
    }

    /// Seals and commits this bucket. Returns `Some(sealed_to_ms)` if committed,
    /// or `None` if discarded because it contained zero L2 snapshots.
    fn finish_and_publish_sync(
        mut self,
        publisher: &Publisher,
        exact_to_ms: Option<u64>,
        include_empty_trades: bool,
    ) -> Result<Option<u64>> {
        if self.depth_rows == 0 {
            if let Some(w) = self.depth_writer.take() {
                w.abort();
            }
            if let Some(w) = self.trades_writer.take() {
                w.abort();
            }
            return Ok(None);
        }
        self.flush_depth_sync()?;
        self.flush_trades_sync()?;

        let to_ms = match exact_to_ms {
            Some(t) => t,
            None => self.max_event_ms.unwrap_or(self.from_ms) + 1,
        };
        let depth = self
            .depth_writer
            .take()
            .expect("depth writer")
            .finish(ShardSource::L2Book, self.from_ms)?;
        let trades_writer = self.trades_writer.take().expect("trades writer");
        let trades = if self.trades_rows > 0 || include_empty_trades {
            Some(trades_writer.finish(ShardSource::Trades, self.from_ms)?)
        } else {
            trades_writer.abort();
            None
        };

        publisher.commit_market_bucket(MarketBucketCommit {
            instrument_id: self.instrument_id,
            sz_decimals: self.sz_decimals,
            from_ms: self.from_ms,
            to_ms,
            depth,
            trades,
            gap_before: self.gap_before,
        })?;
        Ok(Some(to_ms))
    }
}

pub struct CoinPipelineConfig {
    pub ws: WsConfig,
    pub coin: String,
    pub sz_decimals: u8,
    pub rotate_ms: u64,
    pub rollover_grace_ms: u64,
    pub channel_capacity: usize,
    pub prior_last_to_ms: Option<u64>,
    pub prior_gap_reason: Option<String>,
    pub include_empty_trades: bool,
}

/// Spawns one dedicated async pipeline task per coin and returns its bounded channel handle.
pub fn spawn_coin_pipeline(
    cfg: CoinPipelineConfig,
    publisher: Arc<Publisher>,
    metrics: Arc<Metrics>,
) -> Result<(CoinPipelineHandle, tokio::task::JoinHandle<()>)> {
    let instrument_id = canonical_instrument_id(&cfg.coin)?;
    let (leg_data_tx, mut rx): (Vec<_>, Vec<_>) = (0..cfg.ws.redundancy.legs())
        .map(|_| mpsc::channel(cfg.channel_capacity))
        .unzip();
    let (ctrl_tx, ctrl_rx) = mpsc::channel(32);
    let handle = CoinPipelineHandle {
        coin: cfg.coin.clone(),
        leg_data_tx,
        ctrl_tx,
    };
    let staging_root = publisher
        .out_dir()
        .join(".staging")
        .join(format!("pid_{}", std::process::id()));

    let task = tokio::spawn(async move {
        let mut runner = CoinRunner::new(cfg, instrument_id, staging_root, publisher, metrics);
        runner.run(rx.remove(0), rx.pop(), ctrl_rx).await;
    });
    Ok((handle, task))
}

struct CoinRunner {
    coin: String,
    instrument_id: String,
    sz_decimals: u8,
    rotate_ms: u64,
    rollover_grace: Duration,
    staging_root: PathBuf,
    publisher: Arc<Publisher>,
    metrics: Arc<Metrics>,
    include_empty_trades: bool,

    // Sequence belongs to this coin writer's lifetime, including WS faults.
    // Coverage is determined by sealed intervals and explicit gaps.
    session_seq: u64,
    last_book_ms: Option<u64>,
    last_trade_ms: Option<u64>,
    seen_trades: RecentTradeWindow,
    arb: DualLegArbitrator,
    warn_at: Option<Instant>,
    session_start: u64,
    replay_floor: Option<u64>,

    last_sealed_to_ms: Option<u64>,
    pending_gap_reason: Option<String>,

    current: Option<ActiveBucket>,
    closing: Option<(ActiveBucket, Instant)>,
}

impl CoinRunner {
    fn new(
        cfg: CoinPipelineConfig,
        instrument_id: String,
        staging_root: PathBuf,
        publisher: Arc<Publisher>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            coin: cfg.coin,
            instrument_id,
            sz_decimals: cfg.sz_decimals,
            rotate_ms: cfg.rotate_ms,
            rollover_grace: Duration::from_millis(cfg.rollover_grace_ms),
            staging_root,
            publisher,
            metrics,
            include_empty_trades: cfg.include_empty_trades,
            session_seq: 0,
            last_book_ms: None,
            last_trade_ms: None,
            seen_trades: Default::default(),
            arb: DualLegArbitrator::new(cfg.ws),
            warn_at: None,
            session_start: 0,
            replay_floor: None,
            last_sealed_to_ms: cfg.prior_last_to_ms,
            pending_gap_reason: cfg.prior_gap_reason,
            current: None,
            closing: None,
        }
    }

    async fn run(
        &mut self,
        mut primary: mpsc::Receiver<LegEvent>,
        mut secondary: Option<mpsc::Receiver<LegEvent>>,
        mut ctrl: mpsc::Receiver<ControlCmd>,
    ) {
        loop {
            let deadline = self.closing.as_ref().map(|(_, dl)| *dl);
            // Control has priority. Randomize data polling between legs to avoid starvation.
            tokio::select! {
                biased;
                cmd = ctrl.recv() => {
                    if self.control(cmd, &mut primary, &mut secondary).await {
                        break;
                    }
                }
                _ = async {
                    match deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending().await,
                    }
                } => self.finalize_closing_bucket().await,
                ev = async {
                    let Some(other) = &mut secondary else {
                        return primary.recv().await;
                    };
                    tokio::select! {
                        a = primary.recv() => a,
                        b = other.recv() => b,
                    }
                } => match ev {
                    Some(event) => self.process(event).await,
                    None => {
                        self.seal_all_on_fault("channel_closed", true).await;
                        break;
                    }
                }
            }
        }
    }

    async fn control(
        &mut self,
        cmd: Option<ControlCmd>,
        primary: &mut mpsc::Receiver<LegEvent>,
        secondary: &mut Option<mpsc::Receiver<LegEvent>>,
    ) -> bool {
        match cmd {
            Some(ControlCmd::LegActive { leg, epoch, force }) => {
                self.arb.start(leg, epoch, force, &self.seen_trades);
                return false;
            }
            Some(ControlCmd::UpdateSpec { sz_decimals }) => {
                if sz_decimals != self.sz_decimals && sz_decimals <= 6 {
                    self.seal_all_on_fault("spec_changed", false).await;
                    self.sz_decimals = sz_decimals;
                    for h in &mut self.arb.legs {
                        if let Some(force) = h.force.take() {
                            force.notify_one()
                        }
                    }
                }
                return false;
            }
            _ => {}
        }
        // Snapshot both queue lengths: a healthy peer may keep producing indefinitely.
        // Drain active data first, so buffered standby frames cannot spuriously trip a stall.
        let n = primary.len();
        let m = secondary.as_ref().map_or(0, |r| r.len());
        if self.arb.active == Some(1)
            && let Some(rx) = secondary
        {
            self.drain_queue(rx, m).await;
            self.drain_queue(primary, n).await;
        } else {
            self.drain_queue(primary, n).await;
            if let Some(rx) = secondary {
                self.drain_queue(rx, m).await;
            }
        }
        match cmd {
            Some(ControlCmd::LegFault {
                leg,
                epoch,
                reason,
                done,
            }) => {
                if self.arb.legs[leg].epoch == epoch {
                    self.fault(leg, &reason, false).await;
                }
                let _ = done.send(());
            }
            Some(ControlCmd::FaultSeal { reason }) => self.seal_all_on_fault(&reason, false).await,
            _ => {
                self.seal_all_on_fault("graceful_shutdown", true).await;
                return true;
            }
        }
        false
    }

    async fn drain_queue(&mut self, rx: &mut mpsc::Receiver<LegEvent>, count: usize) {
        for _ in 0..count {
            let Ok(ev) = rx.try_recv() else { break };
            self.process(ev).await;
        }
    }

    async fn process(&mut self, ev: LegEvent) {
        let leg = ev.leg;
        let h = &self.arb.legs[leg];
        if h.epoch != ev.epoch || h.force.is_none() {
            return;
        }
        let frame = match ev.event {
            CoinEvent::Book(raw) => {
                validate_book(&raw, &self.coin, self.sz_decimals, 0).map(Frame::Book)
            }
            CoinEvent::Trade(raw) => {
                validate_trade(&raw, &self.coin, self.sz_decimals).map(Frame::Trade)
            }
        };
        // A stale snapshot is neither a session anchor nor proof of standby
        // overlap. Keep both legs eligible until an acceptable book arrives.
        let f = match frame
            .map_err(|err| {
                warn!(coin=%self.coin,leg,error=%err,"invalid WS payload");
                "validation_fault"
            })
            .and_then(|f| {
                if self.arb.active.is_none() && !self.can_anchor(&f) {
                    self.drop_pre_anchor();
                    return Ok(None);
                }
                if let Frame::Trade(t) = &f {
                    let duplicate = if self.arb.active == Some(leg) {
                        self.seen_trades.matches(t)?
                    } else {
                        self.arb.standby.matches(t)?
                    };
                    if duplicate {
                        return Ok(None);
                    }
                    if self.arb.active == Some(leg) && self.seen_trades.saturated_at(t.time_ms) {
                        return Err("trade_window_exhausted");
                    }
                }
                self.arb.legs[leg].observe(&f, ev.received)?;
                Ok(Some(f))
            }) {
            Ok(Some(f)) => f,
            Ok(None) => return,
            Err(err) => {
                warn!(coin=%self.coin,leg,error=%err,"invalid WS leg");
                self.metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                if self.arb.cfg.redundancy.legs() == 1 {
                    // Legacy single-socket mode can re-anchor on the next full snapshot.
                    self.seal_all_on_fault("validation_fault", false).await;
                } else {
                    // Contradictory evidence from the active feed cannot be healed
                    // by a peer repeating just one of the two conflicting values.
                    let reason = match err {
                        "conflicting_trade_id" | "trade_window_exhausted" => err,
                        _ => "validation_fault",
                    };
                    self.fault(leg, reason, true).await;
                }
                return;
            }
        };
        if self.arb.active.is_none() {
            if let Err(err) = self.open_new_session(f.time()) {
                self.write_error(err);
                return;
            }
            self.arb.active = Some(leg);
        }
        let active = self.arb.active.unwrap();
        if leg == active {
            if let Err(err) = self.append(f).await {
                self.write_error(err);
                return;
            }
            self.arb.standby.prune(
                self.last_book_ms.unwrap_or(0),
                self.last_trade_ms.unwrap_or(0),
                &self.seen_trades,
            );
        } else {
            let Some(book) = self.last_book_ms else {
                return;
            };
            if f.time() < self.session_start {
                return;
            }
            let stalled = matches!(f, Frame::Book(_)) && self.arb.stalled(leg, book);
            self.arb
                .standby
                .push(f, self.arb.cfg.standby_buffer_ms, book, &self.seen_trades);
            if stalled {
                self.fault(active, "ws_stall", true).await;
            }
        }
    }

    async fn fault(&mut self, leg: usize, reason: &str, reset: bool) {
        let Some(force) = self.arb.legs[leg].force.take() else {
            return;
        };
        if reset {
            force.notify_one()
        }
        if self.arb.active != Some(leg) {
            self.arb.standby.discard_epoch(&self.seen_trades);
            return;
        }
        self.arb.active = None;
        let other = 1 - leg;
        let buf = std::mem::take(&mut self.arb.standby);
        let Some(book) = self.last_book_ms else {
            return;
        };
        let replay = if !matches!(reason, "conflicting_trade_id" | "trade_window_exhausted")
            && self.arb.ready(other, book)
        {
            buf.replay(book, self.last_trade_ms.unwrap_or(0), &self.seen_trades)
        } else {
            Err(reason)
        };
        match replay {
            Ok(frames) => {
                self.arb.active = Some(other);
                self.replay_floor = Some(book);
                for f in frames {
                    if let Err(e) = self.append(f).await {
                        self.write_error(e);
                        return;
                    }
                    if self.arb.active.is_none() {
                        self.metrics
                            .ws_failover_gaps
                            .fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                }
                if reason == "ws_stall" {
                    self.arb.last_switch = Some(Instant::now())
                }
                self.metrics.ws_failovers.fetch_add(1, Ordering::Relaxed);
                info!(coin=%self.coin,leg=other,reason,"WS failover");
            }
            Err(gap) => {
                if self.arb.cfg.redundancy.legs() == 2 {
                    self.metrics
                        .ws_failover_gaps
                        .fetch_add(1, Ordering::Relaxed);
                }
                self.seal_all_on_fault(gap, false).await;
            }
        }
    }

    fn can_anchor(&mut self, frame: &Frame) -> bool {
        let Frame::Book(book) = frame else {
            return false;
        };
        let Some(prev) = self.last_sealed_to_ms else {
            return true;
        };
        if book.time_ms > prev {
            return true;
        }
        let now = Instant::now();
        if now >= *self.warn_at.get_or_insert(now + Duration::from_secs(15)) {
            warn!(coin=%self.coin,book_time_ms=book.time_ms,last_sealed_to_ms=prev,"waiting for L2 anchor");
            self.warn_at = Some(now + Duration::from_secs(30));
        }
        false
    }

    fn drop_pre_anchor(&self) {
        self.metrics
            .frames_dropped_pre_anchor
            .fetch_add(1, Ordering::Relaxed);
    }
    fn write_error(&self, err: anyhow::Error) {
        error!(coin=%self.coin,error=%err,"writer failed");
        self.metrics.disk_healthy.store(false, Ordering::Release);
    }

    async fn append(&mut self, f: Frame) -> Result<()> {
        match f {
            Frame::Book(mut book) => {
                // A freshly promoted peer may still trail the committed watermark.
                if self.replay_floor.is_some_and(|t| book.time_ms <= t) {
                    return Ok(());
                }
                self.replay_floor = None;
                self.session_seq += 1;
                book.sequence = self.session_seq;
                self.last_book_ms = Some(book.time_ms);
                self.metrics
                    .observe_lag_ms(now_utc_ms().saturating_sub(book.time_ms));
                self.route_book(book).await?;
            }
            Frame::Trade(t) => {
                if t.time_ms < self.session_start {
                    self.drop_pre_anchor();
                    return Ok(());
                }
                match self.seen_trades.matches(&t) {
                    Ok(true) => return Ok(()),
                    Err(_) => {
                        self.seal_all_on_fault("ws_failover_missed_trade", false)
                            .await;
                        return Ok(());
                    }
                    Ok(false) => {}
                }
                if self.last_trade_ms.is_some_and(|v| v > t.time_ms)
                    || self
                        .closing
                        .as_ref()
                        .map(|(b, _)| b.from_ms)
                        .or_else(|| self.current.as_ref().map(|b| b.from_ms))
                        .is_some_and(|v| v > t.time_ms)
                {
                    self.seal_all_on_fault("ws_failover_missed_trade", false)
                        .await;
                    return Ok(());
                }
                self.metrics
                    .observe_lag_ms(now_utc_ms().saturating_sub(t.time_ms));
                self.route_trade(t.clone()).await?;
                self.arb.standby.confirm_trade(&t);
                self.last_trade_ms = Some(t.time_ms);
                self.seen_trades.push(t);
            }
        }
        self.metrics.frames_written.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .last_written_ms
            .store(now_utc_ms(), Ordering::Relaxed);
        Ok(())
    }

    fn open_new_session(&mut self, first_l2_ms: u64) -> Result<()> {
        let gap_before = match (self.last_sealed_to_ms, self.pending_gap_reason.take()) {
            (Some(prev_to), Some(reason)) if first_l2_ms > prev_to => Some(GapEntry {
                status: Default::default(),
                healed_revision: None,
                from: prev_to,
                to: first_l2_ms,
                reason,
            }),
            _ => None,
        };
        let bucket_start = (first_l2_ms / self.rotate_ms) * self.rotate_ms;
        let bucket_end = bucket_start + self.rotate_ms;
        let bucket = ActiveBucket::open(
            &self.publisher,
            &self.staging_root,
            &self.instrument_id,
            self.sz_decimals,
            first_l2_ms,
            bucket_end,
            gap_before,
        )?;
        self.current = Some(bucket);
        self.warn_at = None;
        self.session_start = first_l2_ms;
        self.last_book_ms = None;
        self.last_trade_ms = None;
        self.seen_trades.clear();
        Ok(())
    }

    async fn route_book(&mut self, book: ValidatedBook) -> Result<()> {
        // Check if book belongs to the closing bucket (still within rollover grace).
        if let Some((closing, _)) = self.closing.as_mut()
            && book.time_ms < closing.bucket_end_ms
        {
            flush_book_off_thread(closing, book).await?;
            return Ok(());
        }

        self.ensure_bucket_for(book.time_ms, true).await?;

        if let Some(cur) = self.current.as_mut() {
            flush_book_off_thread(cur, book).await?;
        }
        self.maybe_finalize_closing().await;
        Ok(())
    }

    async fn route_trade(&mut self, trade: ValidatedTrade) -> Result<()> {
        if let Some((closing, _)) = self.closing.as_mut()
            && trade.time_ms < closing.bucket_end_ms
        {
            flush_trade_off_thread(closing, trade).await?;
            return Ok(());
        }

        self.ensure_bucket_for(trade.time_ms, false).await?;

        if let Some(cur) = self.current.as_mut() {
            flush_trade_off_thread(cur, trade).await?;
        }
        self.maybe_finalize_closing().await;
        Ok(())
    }

    async fn ensure_bucket_for(&mut self, ts_ms: u64, is_l2: bool) -> Result<()> {
        let Some(cur_end) = self.current.as_ref().map(|b| b.bucket_end_ms) else {
            return Ok(());
        };
        if ts_ms < cur_end {
            return Ok(());
        }

        // Flush any already-closing bucket first.
        if self.closing.is_some() {
            self.finalize_closing_bucket().await;
        }

        // Handle multi-bucket jump (e.g. a quiet coin skipping an entire rotation window).
        let target_start = (ts_ms / self.rotate_ms) * self.rotate_ms;
        let target_end = target_start + self.rotate_ms;

        if target_start > cur_end {
            // At least one full rotation window elapsed with zero L2 frames: finalize current
            // and open a fresh session with an explicit `empty_l2_window` gap.
            let prev = self.current.take().unwrap();
            let prev_end = prev.bucket_end_ms;
            self.commit_bucket_off_thread(prev, Some(prev_end)).await;
            let gap = self.last_sealed_to_ms.and_then(|from| {
                (ts_ms > from).then(|| GapEntry {
                    status: Default::default(),
                    healed_revision: None,
                    from,
                    to: ts_ms,
                    reason: "empty_l2_window".to_owned(),
                })
            });
            let next = ActiveBucket::open(
                &self.publisher,
                &self.staging_root,
                &self.instrument_id,
                self.sz_decimals,
                ts_ms,
                target_end,
                gap,
            )?;
            self.current = Some(next);
            return Ok(());
        }

        // Normal adjacent rollover: `prev.to == next.from == cur_end`.
        let mut prev = self.current.take().unwrap();
        if is_l2 {
            prev.l2_crossed = true;
        } else {
            prev.trades_crossed = true;
        }
        self.closing = Some((prev, Instant::now() + self.rollover_grace));
        let next = ActiveBucket::open(
            &self.publisher,
            &self.staging_root,
            &self.instrument_id,
            self.sz_decimals,
            cur_end,
            target_end,
            None,
        )?;
        self.current = Some(next);
        Ok(())
    }

    async fn maybe_finalize_closing(&mut self) {
        if let Some((closing, _)) = self.closing.as_mut() {
            if let Some(cur) = self.current.as_ref() {
                if cur.depth_rows > 0 {
                    closing.l2_crossed = true;
                }
                if cur.trades_rows > 0 {
                    closing.trades_crossed = true;
                }
            }
            if closing.l2_crossed && closing.trades_crossed {
                self.finalize_closing_bucket().await;
            }
        }
    }

    async fn finalize_closing_bucket(&mut self) {
        if let Some((closing, _)) = self.closing.take() {
            let cut = closing.bucket_end_ms;
            let had_l2 = closing.depth_rows > 0;
            let from = closing.from_ms;
            self.commit_bucket_off_thread(closing, Some(cut)).await;
            if !had_l2 {
                // Empty L2 bucket was discarded; break continuity on current bucket by recording gap.
                if let Some(cur) = self.current.as_mut()
                    && cur.gap_before.is_none()
                    && cur.from_ms > from
                {
                    cur.gap_before = Some(GapEntry {
                        status: Default::default(),
                        healed_revision: None,
                        from,
                        to: cur.from_ms,
                        reason: "empty_l2_window".to_owned(),
                    });
                }
            }
        }
    }

    async fn seal_all_on_fault(&mut self, reason: &str, is_shutdown: bool) {
        if self.closing.is_some() {
            self.finalize_closing_bucket().await;
        }
        if let Some(cur) = self.current.take() {
            self.commit_bucket_off_thread(cur, None).await;
        }
        self.replay_floor = None;
        self.arb.active = None;
        self.arb.standby = Default::default();
        self.last_book_ms = None;
        self.last_trade_ms = None;
        self.seen_trades.clear();
        if !is_shutdown && self.last_sealed_to_ms.is_some() {
            self.pending_gap_reason = Some(reason.to_owned());
        }
    }

    async fn commit_bucket_off_thread(&mut self, bucket: ActiveBucket, exact_to: Option<u64>) {
        let publisher = Arc::clone(&self.publisher);
        let include_empty_trades = self.include_empty_trades;
        let res = tokio::task::spawn_blocking(move || {
            bucket.finish_and_publish_sync(&publisher, exact_to, include_empty_trades)
        })
        .await;
        match res {
            Ok(Ok(Some(sealed_to))) => {
                self.last_sealed_to_ms = Some(sealed_to);
            }
            Ok(Ok(None)) => {}
            Ok(Err(err)) => {
                error!(coin = %self.coin, error = %err, "failed to publish market bucket");
                self.metrics.disk_healthy.store(false, Ordering::Release);
            }
            Err(err) => {
                error!(coin = %self.coin, error = %err, "blocking publish task panicked");
                self.metrics.disk_healthy.store(false, Ordering::Release);
            }
        }
    }
}

async fn flush_book_off_thread(bucket: &mut ActiveBucket, book: ValidatedBook) -> Result<()> {
    bucket.max_event_ms = Some(
        bucket
            .max_event_ms
            .map_or(book.time_ms, |m| m.max(book.time_ms)),
    );
    bucket.depth_rows += 1;
    bucket.depth_buf.push(book);
    if bucket.depth_buf.len() < PARQUET_ROW_GROUP_ROWS {
        return Ok(());
    }
    let rows = std::mem::take(&mut bucket.depth_buf);
    let schema = Arc::clone(&bucket.depth_schema);
    let inst = bucket.instrument_id.clone();
    let mut writer = bucket.depth_writer.take().expect("depth writer");
    let writer = tokio::task::spawn_blocking(move || -> Result<ParquetPartWriter> {
        let first = rows[0].time_ms;
        let last = rows[rows.len() - 1].time_ms;
        let batch = build_depth_batch(schema, &inst, &rows)?;
        writer.write_batch(&batch, first, last)?;
        Ok(writer)
    })
    .await??;
    bucket.depth_writer = Some(writer);
    Ok(())
}

async fn flush_trade_off_thread(bucket: &mut ActiveBucket, trade: ValidatedTrade) -> Result<()> {
    bucket.max_event_ms = Some(
        bucket
            .max_event_ms
            .map_or(trade.time_ms, |m| m.max(trade.time_ms)),
    );
    bucket.trades_rows += 1;
    bucket.trades_buf.push(trade);
    if bucket.trades_buf.len() < PARQUET_ROW_GROUP_ROWS {
        return Ok(());
    }
    let rows = std::mem::take(&mut bucket.trades_buf);
    let schema = Arc::clone(&bucket.trades_schema);
    let inst = bucket.instrument_id.clone();
    let mut writer = bucket.trades_writer.take().expect("trades writer");
    let writer = tokio::task::spawn_blocking(move || -> Result<ParquetPartWriter> {
        let first = rows[0].time_ms;
        let last = rows[rows.len() - 1].time_ms;
        let batch = build_trade_batch(schema, &inst, &rows)?;
        writer.write_batch(&batch, first, last)?;
        Ok(writer)
    })
    .await??;
    bucket.trades_writer = Some(writer);
    Ok(())
}

/// Deterministic offline JSONL ingestion helper (used by contract tests and benchmarks).
/// Uses the exact same validation, Nautilus Arrow encoder, and atomic publisher as live mode.
pub fn ingest_offline_jsonl(
    jsonl_path: &Path,
    out_dir: &Path,
    coin: &str,
    sz_decimals: u8,
) -> Result<()> {
    use std::io::BufRead;
    let recovery = crate::storage::recovery::open_and_recover(out_dir)?;
    let metrics = Arc::new(Metrics::new());
    let publisher = Arc::new(Publisher::from_recovery(
        out_dir.to_path_buf(),
        &recovery,
        metrics,
    ));
    let instrument_id = canonical_instrument_id(coin)?;
    let staging = out_dir.join(".staging").join("offline");

    let file = File::open(jsonl_path)
        .with_context(|| format!("failed to open offline JSONL {}", jsonl_path.display()))?;
    let reader = std::io::BufReader::new(file);

    let mut bucket: Option<ActiveBucket> = None;
    let mut seq = 0u64;
    let mut last_book_ms: Option<u64> = None;
    let mut last_trade_ms: Option<u64> = None;
    let mut seen_trades: HashMap<String, (i128, i128, TradeSide)> = HashMap::new();

    for (line_no, line) in reader.lines().enumerate() {
        let line = line?;
        let trimmed = line.trim().trim_start_matches('\u{feff}');
        if trimmed.is_empty() {
            continue;
        }
        let val: serde_json::Value = serde_json::from_str(trimmed)
            .with_context(|| format!("invalid JSON on line {}", line_no + 1))?;
        let channel = val
            .get("channel")
            .and_then(|v| v.as_str())
            .context("missing `channel`")?;
        match channel {
            "l2Book" => {
                let raw: RawBook = serde_json::from_value(val["data"].clone())?;
                seq += 1;
                let book = validate_book(&raw, coin, sz_decimals, seq)?;
                if last_book_ms.is_some_and(|p| book.time_ms < p) {
                    anyhow::bail!("decreasing L2 timestamp on line {}", line_no + 1);
                }
                last_book_ms = Some(book.time_ms);
                let b = match bucket.as_mut() {
                    Some(b) => b,
                    None => {
                        let start = (book.time_ms / 3_600_000) * 3_600_000;
                        bucket = Some(ActiveBucket::open(
                            &publisher,
                            &staging,
                            &instrument_id,
                            sz_decimals,
                            book.time_ms,
                            start + 3_600_000,
                            None,
                        )?);
                        bucket.as_mut().unwrap()
                    }
                };
                b.push_book_sync(book)?;
            }
            "trades" => {
                let rows: Vec<RawTrade> = serde_json::from_value(val["data"].clone())?;
                for raw in rows {
                    let trade = validate_trade(&raw, coin, sz_decimals)?;
                    if last_trade_ms.is_some_and(|p| trade.time_ms < p) {
                        anyhow::bail!("decreasing trade timestamp on line {}", line_no + 1);
                    }
                    if last_trade_ms != Some(trade.time_ms) {
                        seen_trades.clear();
                    }
                    let sig = (trade.price_i128, trade.size_i128, trade.side);
                    if let Some(&prev) = seen_trades.get(&trade.trade_id) {
                        if prev != sig {
                            anyhow::bail!("conflicting trade id {}", trade.trade_id);
                        }
                        continue;
                    }
                    seen_trades.insert(trade.trade_id.clone(), sig);
                    last_trade_ms = Some(trade.time_ms);
                    if let Some(b) = bucket.as_mut() {
                        b.push_trade_sync(trade)?;
                    }
                }
            }
            // Intentionally ignore non-core channels (`activeAssetCtx`, `pong`, `subscriptionResponse`).
            "activeAssetCtx" | "pong" | "subscriptionResponse" => {}
            other => anyhow::bail!("unexpected channel `{other}` on line {}", line_no + 1),
        }
    }

    let Some(b) = bucket else {
        anyhow::bail!("offline JSONL contained no L2 snapshots");
    };
    let result = b.finish_and_publish_sync(&publisher, None, false)?;
    let _ = fs::remove_dir_all(out_dir.join(".staging"));
    anyhow::ensure!(result.is_some(), "no L2 snapshots published");
    Ok(())
}
