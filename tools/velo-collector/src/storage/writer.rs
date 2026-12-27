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

static STAGING_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
pub enum CoinEvent {
    Book(RawBook),
    Trade(RawTrade),
}

#[derive(Debug)]
pub enum ControlCmd {
    FaultSeal { reason: String },
    UpdateSpec { sz_decimals: u8 },
    Shutdown,
}

#[derive(Clone)]
pub struct CoinPipelineHandle {
    pub coin: String,
    pub data_tx: mpsc::Sender<CoinEvent>,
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

struct ActiveBucket {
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
        staging_root: &Path,
        instrument_id: &str,
        sz_decimals: u8,
        from_ms: u64,
        bucket_end_ms: u64,
        gap_before: Option<GapEntry>,
    ) -> Result<Self> {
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
    let (data_tx, data_rx) = mpsc::channel(cfg.channel_capacity);
    let (ctrl_tx, ctrl_rx) = mpsc::channel(8);
    let handle = CoinPipelineHandle {
        coin: cfg.coin.clone(),
        data_tx,
        ctrl_tx,
    };
    let staging_root = publisher
        .out_dir()
        .join(".staging")
        .join(format!("pid_{}", std::process::id()));

    let task = tokio::spawn(async move {
        let mut runner = CoinRunner::new(cfg, instrument_id, staging_root, publisher, metrics);
        runner.run(data_rx, ctrl_rx).await;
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

    waiting_for_l2: bool,
    session_seq: u64,
    last_book_ms: Option<u64>,
    last_trade_ms: Option<u64>,
    seen_trades: HashMap<String, (i128, i128, TradeSide)>,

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
            waiting_for_l2: true,
            session_seq: 0,
            last_book_ms: None,
            last_trade_ms: None,
            seen_trades: HashMap::new(),
            last_sealed_to_ms: cfg.prior_last_to_ms,
            pending_gap_reason: cfg.prior_gap_reason,
            current: None,
            closing: None,
        }
    }

    async fn run(
        &mut self,
        mut data_rx: mpsc::Receiver<CoinEvent>,
        mut ctrl_rx: mpsc::Receiver<ControlCmd>,
    ) {
        loop {
            let closing_deadline = self.closing.as_ref().map(|(_, dl)| *dl);
            tokio::select! {
                biased;
                ctrl = ctrl_rx.recv() => {
                    match ctrl {
                        Some(ControlCmd::Shutdown) | None => {
                            while let Ok(ev) = data_rx.try_recv() {
                                if let Err(err) = self.handle_event(ev).await {
                                    warn!(coin = %self.coin, error = %err, "validation fault during shutdown drain");
                                    self.metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                                    break;
                                }
                            }
                            self.seal_all_on_fault("graceful_shutdown", true).await;
                            break;
                        }
                        Some(ControlCmd::FaultSeal { reason }) => {
                            if reason == "backpressure_overflow" {
                                // Drop excess backlog immediately so memory/latency unwinds.
                                while data_rx.try_recv().is_ok() {}
                            } else {
                                // Preserve valid pre-fault frames already queued before the fault.
                                while let Ok(ev) = data_rx.try_recv() {
                                    if let Err(err) = self.handle_event(ev).await {
                                        warn!(coin = %self.coin, error = %err, "validation fault while draining pre-fault frames");
                                        self.metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                                        break;
                                    }
                                }
                            }
                            self.seal_all_on_fault(&reason, false).await;
                        }
                        Some(ControlCmd::UpdateSpec { sz_decimals }) => {
                            if sz_decimals != self.sz_decimals && sz_decimals <= 6 {
                                info!(coin = %self.coin, old = self.sz_decimals, new = sz_decimals, "szDecimals changed; sealing session");
                                self.seal_all_on_fault("spec_changed", false).await;
                                self.sz_decimals = sz_decimals;
                            }
                        }
                    }
                }
                _ = async {
                    if let Some(dl) = closing_deadline {
                        tokio::time::sleep_until(dl).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    self.finalize_closing_bucket().await;
                }
                ev = data_rx.recv() => {
                    match ev {
                        Some(event) => {
                            if let Err(err) = self.handle_event(event).await {
                                warn!(coin = %self.coin, error = %err, "validation fault; sealing session");
                                self.metrics.frames_rejected.fetch_add(1, Ordering::Relaxed);
                                self.seal_all_on_fault("validation_fault", false).await;
                            }
                        }
                        None => {
                            self.seal_all_on_fault("channel_closed", true).await;
                            break;
                        }
                    }
                }
            }
        }
    }

    async fn handle_event(&mut self, event: CoinEvent) -> Result<()> {
        match event {
            CoinEvent::Book(raw) => {
                let next_seq = self.session_seq + 1;
                let book = validate_book(&raw, &self.coin, self.sz_decimals, next_seq)?;
                if self.waiting_for_l2 {
                    if let Some(prev_to) = self.last_sealed_to_ms
                        && book.time_ms <= prev_to
                    {
                        // Enforce strict separation `next.from >= prev.to + 1` so gaps never
                        // collapse into pseudo-continuous intervals.
                        return Ok(());
                    }
                    self.open_new_session(book.time_ms)?;
                }
                if self.last_book_ms.is_some_and(|p| book.time_ms < p) {
                    anyhow::bail!("decreasing L2 timestamp");
                }
                self.session_seq = next_seq;
                self.last_book_ms = Some(book.time_ms);
                self.metrics
                    .observe_lag_ms(now_utc_ms().saturating_sub(book.time_ms));
                self.route_book(book).await?;
            }
            CoinEvent::Trade(raw) => {
                if self.waiting_for_l2 {
                    return Ok(());
                }
                let trade = validate_trade(&raw, &self.coin, self.sz_decimals)?;
                if let Some(cur_from) = self
                    .closing
                    .as_ref()
                    .map(|(b, _)| b.from_ms)
                    .or_else(|| self.current.as_ref().map(|b| b.from_ms))
                    && trade.time_ms < cur_from
                {
                    // Drop trades older than the session's anchoring L2 snapshot.
                    return Ok(());
                }
                if self.last_trade_ms.is_some_and(|p| trade.time_ms < p) {
                    anyhow::bail!("decreasing trade timestamp");
                }
                if self.last_trade_ms != Some(trade.time_ms) {
                    self.seen_trades.clear();
                }
                let sig = (trade.price_i128, trade.size_i128, trade.side);
                if let Some(&prev) = self.seen_trades.get(&trade.trade_id) {
                    if prev != sig {
                        anyhow::bail!("conflicting duplicate trade id {}", trade.trade_id);
                    }
                    return Ok(());
                }
                self.seen_trades.insert(trade.trade_id.clone(), sig);
                self.last_trade_ms = Some(trade.time_ms);
                self.metrics
                    .observe_lag_ms(now_utc_ms().saturating_sub(trade.time_ms));
                self.route_trade(trade).await?;
            }
        }
        Ok(())
    }

    fn open_new_session(&mut self, first_l2_ms: u64) -> Result<()> {
        let gap_before = match (self.last_sealed_to_ms, self.pending_gap_reason.take()) {
            (Some(prev_to), Some(reason)) if first_l2_ms > prev_to => Some(GapEntry {
                from: prev_to,
                to: first_l2_ms,
                reason,
            }),
            _ => None,
        };
        let bucket_start = (first_l2_ms / self.rotate_ms) * self.rotate_ms;
        let bucket_end = bucket_start + self.rotate_ms;
        let bucket = ActiveBucket::open(
            &self.staging_root,
            &self.instrument_id,
            self.sz_decimals,
            first_l2_ms,
            bucket_end,
            gap_before,
        )?;
        self.current = Some(bucket);
        self.waiting_for_l2 = false;
        self.session_seq = 0;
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
                    from,
                    to: ts_ms,
                    reason: "empty_l2_window".to_owned(),
                })
            });
            let next = ActiveBucket::open(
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
        self.waiting_for_l2 = true;
        self.session_seq = 0;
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
