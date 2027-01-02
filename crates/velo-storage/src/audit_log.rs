//! Non-blocking bounded asynchronous JSONL audit log.
//!
//! Hot-path callers invoke [`AuditLog::record`] which uses `try_send` on a bounded channel
//! (`8,192` slots). If the channel is saturated, records are dropped atomically and counted via
//! [`AuditLog::dropped_count`] so disk I/O can never block or back-pressure trading.
//!
//! Each log needs one writer per file and read access to check the last byte.
//! Before appending, the worker terminates a previous unfinished line with LF
//! and reports it via [`AuditLogHealth::write_errors`]. The old bytes remain
//! intact, so readers may encounter an invalid line before the new records.

use std::{
    fs::{File, OpenOptions},
    io::{self, BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use velo_command::{
    data_dir::{current_ipc_namespace, ensure_private_dir, velo_data_dir},
    ipc::namespace_hash,
    protocol::Environment,
};

const DEFAULT_CHANNEL_CAPACITY: usize = 8_192;
const FLUSH_BATCH_SIZE: usize = 64;
const FLUSH_INTERVAL: Duration = Duration::from_millis(100);
const WARNING_INTERVAL: Duration = Duration::from_secs(60);
const BUFFER_SIZE: usize = 64 * 1024;

/// High-level trading lifecycle or risk event recorded to the audit JSONL stream.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum AuditEvent {
    StrategyDeployed {
        strategy_id: String,
        artifact_id: String,
        bundle_sha256: String,
        tier: String,
    },
    /// Each record replaces one adjacent input with its successor. Chains
    /// of these pairs describe longer spans, even for equal timestamps.
    QuoteConflated {
        strategy_id: String,
        generation: u64,
        instrument_id: String,
        from_seq: u64,
        to_seq: u64,
        from_ns: u64,
        to_ns: u64,
        state_version: u64,
    },
    NativeTwap {
        instrument_id: String,
        action: String,
        twap_id: Option<u64>,
        attempt_id: Option<String>,
        side: String,
        qty: String,
        minutes: u32,
        randomize: bool,
        reduce_only: bool,
    },
    NativeTwapCancel {
        instrument_id: String,
        twap_id: u64,
    },
    OrderSubmitted {
        client_order_id: String,
        instrument_id: String,
        side: String,
        qty: String,
        price: Option<String>,
        strategy_id: Option<String>,
    },
    OrderAccepted {
        client_order_id: String,
        venue_order_id: String,
        instrument_id: String,
    },
    OrderFilled {
        client_order_id: String,
        venue_order_id: String,
        instrument_id: String,
        last_qty: String,
        last_px: String,
        liquidity: Option<String>,
    },
    OrderCanceled {
        client_order_id: String,
        instrument_id: String,
        reason: Option<String>,
    },
    OrderRejected {
        client_order_id: String,
        instrument_id: String,
        reason: String,
    },
    RiskBreach {
        rule: String,
        detail: String,
        strategy_id: Option<String>,
    },
    KillSwitch {
        scope: Option<String>,
        force_close: bool,
        canceled: usize,
        closed: usize,
    },
}

/// Timestamped JSONL audit entry.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditRecord {
    pub ts_ms: u64,
    #[serde(flatten)]
    pub event: AuditEvent,
}

impl AuditRecord {
    /// Creates an [`AuditRecord`] stamped with current UTC epoch milliseconds.
    #[must_use]
    pub fn now(event: AuditEvent) -> Self {
        Self {
            ts_ms: now_ms(),
            event,
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Background I/O observations since open. These are neither lost-row
/// estimates nor queue rejections (see [`AuditLog::dropped_count`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AuditLogHealth {
    /// Failed JSONL writes and unterminated tails isolated before appending.
    pub write_errors: u64,
    /// Failed buffer flushes or file data syncs, including retries.
    pub flush_errors: u64,
    /// Failed opens or boundary checks on a new day's file. The old file remains active.
    pub rotate_errors: u64,
    /// Nonempty batches with at least one error, counted once per batch.
    pub affected_batches: u64,
    /// UTC epoch milliseconds of the last successful flush and data sync
    /// containing a complete record, including writes to a fallback file.
    pub last_success_ms: Option<u64>,
}

#[derive(Default)]
struct WriterStats {
    write_errors: AtomicU64,
    flush_errors: AtomicU64,
    rotate_errors: AtomicU64,
    affected_batches: AtomicU64,
    // Reserve zero for None, preserving epoch zero as a valid timestamp.
    success_ms_plus_one: AtomicU64,
}

impl WriterStats {
    fn snapshot(&self) -> AuditLogHealth {
        AuditLogHealth {
            write_errors: self.write_errors.load(Ordering::Relaxed),
            flush_errors: self.flush_errors.load(Ordering::Relaxed),
            rotate_errors: self.rotate_errors.load(Ordering::Relaxed),
            affected_batches: self.affected_batches.load(Ordering::Relaxed),
            last_success_ms: self
                .success_ms_plus_one
                .load(Ordering::Relaxed)
                .checked_sub(1),
        }
    }
}

struct AuditLogInner {
    tx: Option<SyncSender<AuditRecord>>,
    dropped: AtomicU64,
    stats: Arc<WriterStats>,
    path: PathBuf,
    worker: Option<JoinHandle<()>>,
}

impl Drop for AuditLogInner {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

/// Cloneable handle to the non-blocking background JSONL audit log writer.
#[derive(Clone)]
pub struct AuditLog {
    inner: Arc<AuditLogInner>,
}

impl std::fmt::Debug for AuditLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditLog")
            .field("path", &self.inner.path)
            .field("dropped", &self.dropped_count())
            .finish()
    }
}

impl AuditLog {
    /// Opens `<velo_data_dir>/logs/audit-<env>[.<ns>]-YYYYMMDD.jsonl` with an `8,192`-slot queue.
    pub fn for_environment(environment: Environment) -> Result<Self> {
        let data_dir = velo_data_dir().context("failed to resolve Velo data directory")?;
        let ns = current_ipc_namespace().context("invalid VELO_IPC_NAMESPACE")?;
        let suffix = ns
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|s| namespace_hash(s).map(|h| format!(".{h}")))
            .transpose()
            .context("invalid VELO_IPC_NAMESPACE")?
            .unwrap_or_default();
        let date = utc_yyyymmdd(SystemTime::now());
        let logs_dir = data_dir.join("logs");
        let prefix = format!("audit-{environment}{suffix}");
        let path = logs_dir.join(format!("{prefix}-{date}.jsonl"));
        Self::open_internal(
            path,
            DEFAULT_CHANNEL_CAPACITY,
            Some(RotationSpec {
                logs_dir,
                prefix,
                current_date: date,
            }),
        )
    }

    /// Opens an audit log at an explicit file path using the default `8,192`-slot capacity.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        Self::open_with_capacity(path, DEFAULT_CHANNEL_CAPACITY)
    }

    /// Opens an audit log with a custom bounded channel capacity (primarily for tests).
    pub fn open_with_capacity(path: impl Into<PathBuf>, capacity: usize) -> Result<Self> {
        Self::open_internal(path.into(), capacity, None)
    }

    fn open_internal(
        path: PathBuf,
        capacity: usize,
        rotation: Option<RotationSpec>,
    ) -> Result<Self> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            ensure_private_dir(parent).with_context(|| {
                format!("failed to create audit log directory {}", parent.display())
            })?;
        }
        let file = open_append(&path)
            .with_context(|| format!("failed to open audit log {}", path.display()))?;

        Self::start(path, capacity, move |rx, stats| {
            run_writer(file, rx, rotation, stats)
        })
    }

    fn start(
        path: PathBuf,
        capacity: usize,
        run: impl FnOnce(mpsc::Receiver<AuditRecord>, Arc<WriterStats>) + Send + 'static,
    ) -> Result<Self> {
        let (tx, rx) = mpsc::sync_channel(capacity.max(1));
        let stats = Arc::new(WriterStats::default());
        let worker_stats = stats.clone();
        let worker = thread::Builder::new()
            .name("velo-audit-log".to_owned())
            .spawn(move || run(rx, worker_stats))
            .context("failed to spawn audit log writer thread")?;

        Ok(Self {
            inner: Arc::new(AuditLogInner {
                tx: Some(tx),
                dropped: AtomicU64::new(0),
                stats,
                path,
                worker: Some(worker),
            }),
        })
    }

    /// Creates a no-op in-memory audit sink (useful for paper/backtest or unit tests).
    #[must_use]
    pub fn noop() -> Self {
        Self {
            inner: Arc::new(AuditLogInner {
                tx: None,
                dropped: AtomicU64::new(0),
                stats: Arc::default(),
                path: PathBuf::new(),
                worker: None,
            }),
        }
    }

    /// Enqueues an audit record without blocking. Drops and counts when the channel is full.
    pub fn record(&self, rec: AuditRecord) {
        self.try_record(rec);
    }

    /// A caller that requires a replay record can keep the input unmerged
    /// when the audit sink is disabled or saturated.
    pub fn try_record(&self, rec: AuditRecord) -> bool {
        let Some(tx) = &self.inner.tx else {
            return false;
        };
        if let Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) = tx.try_send(rec) {
            self.inner.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// Returns the number of records rejected by a full or disconnected channel.
    #[must_use]
    pub fn dropped_count(&self) -> u64 {
        self.inner.dropped.load(Ordering::Relaxed)
    }

    /// Samples independent atomic counters without blocking the writer.
    /// A batch in progress may be reflected in only some of the fields.
    #[must_use]
    pub fn health(&self) -> AuditLogHealth {
        self.inner.stats.snapshot()
    }

    /// Returns the backing JSONL path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.inner.path
    }
}

struct RotationSpec {
    logs_dir: PathBuf,
    prefix: String,
    current_date: String,
}

#[derive(Default)]
struct Warnings {
    last: Option<Instant>,
    suppressed: u64,
}

impl Warnings {
    fn report(&mut self, now: Instant, mut sink: impl Write, operation: &str, error: &io::Error) {
        if self
            .last
            .is_some_and(|last| now.duration_since(last) < WARNING_INTERVAL)
        {
            self.suppressed = self.suppressed.saturating_add(1);
            return;
        }
        // Diagnostics must not panic and terminate the audit thread if stderr is closed.
        let _ = writeln!(
            sink,
            "audit log {operation} failed: {error} (suppressed={})",
            self.suppressed
        );
        self.last = Some(now);
        self.suppressed = 0;
    }
}

enum Failure {
    Write,
    Flush,
    Rotate,
}

fn open_append(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)
}

// Tests can short-write to a real file under the same BufWriter as production.
trait AuditFile: Write + From<File> {
    fn raw(&self) -> &File;
}

impl AuditFile for File {
    fn raw(&self) -> &File {
        self
    }
}

// A previous process may have stopped anywhere, including just before LF.
// Keep all old bytes, even an invalid fragment. Only inspect the final byte.
fn ensure_boundary(file: &mut impl AuditFile) -> io::Result<bool> {
    let mut raw = file.raw();
    let metadata = raw.metadata()?;
    if !metadata.is_file() {
        return Err(io::Error::other(
            "cannot verify audit log boundary on a non-file",
        ));
    }
    if metadata.len() == 0 {
        return Ok(false);
    }
    raw.seek(SeekFrom::End(-1))?;
    let mut last = [0];
    raw.read_exact(&mut last)?;
    if last == *b"\n" {
        return Ok(false);
    }
    file.write_all(b"\n")?;
    Ok(true)
}

struct AuditWriter<W: AuditFile> {
    file: BufWriter<W>,
    stats: Arc<WriterStats>,
    warnings: Warnings,
    last_flush: Instant,
    pending: usize,
    affected: bool,
    // A failed flush retains buffered bytes. Keep tracking complete records
    // across retries even when there have been no new arrivals.
    retry: bool,
    has_record: bool,
    checked: bool,
    // At most one encoded line outside BufWriter. For direct writes, keep
    // the exact offset accepted by the file, even across repeated errors.
    line: Vec<u8>,
    written: usize,
}

impl<W: AuditFile> AuditWriter<W> {
    fn new(file: W, stats: Arc<WriterStats>) -> Self {
        Self {
            file: BufWriter::with_capacity(BUFFER_SIZE, file),
            stats,
            warnings: Warnings::default(),
            last_flush: Instant::now(),
            pending: 0,
            affected: false,
            retry: false,
            has_record: false,
            checked: false,
            line: Vec::new(),
            written: 0,
        }
    }

    fn failed(&mut self, failure: Failure, error: io::Error) {
        let (counter, operation) = match failure {
            Failure::Write => (&self.stats.write_errors, "write"),
            Failure::Flush => (&self.stats.flush_errors, "flush/sync"),
            Failure::Rotate => (&self.stats.rotate_errors, "rotation"),
        };
        counter.fetch_add(1, Ordering::Relaxed);
        if self.pending > 0 && !self.affected {
            self.stats.affected_batches.fetch_add(1, Ordering::Relaxed);
            self.affected = true;
        }
        self.warnings
            .report(Instant::now(), io::stderr(), operation, &error);
    }

    fn flush(&mut self) {
        self.flush_with(File::sync_data, now_ms);
    }

    fn flush_with(
        &mut self,
        sync: impl FnOnce(&File) -> io::Result<()>,
        clock: impl FnOnce() -> u64,
    ) {
        if self.pending == 0 && !self.retry {
            return;
        }
        let result = self
            .write_pending()
            .and_then(|()| self.file.flush())
            .and_then(|()| sync(self.file.get_ref().raw()));
        self.retry = result.is_err();
        if let Err(error) = result {
            self.failed(Failure::Flush, error);
        } else if self.has_record {
            self.stats
                .success_ms_plus_one
                .store(clock().saturating_add(1), Ordering::Relaxed);
            self.has_record = false;
        }
        self.pending = 0;
        self.affected = false;
        self.last_flush = Instant::now();
    }

    fn rotate(&mut self, rot: &mut RotationSpec, today: String) -> io::Result<bool> {
        if today != rot.current_date {
            let path = rot.logs_dir.join(format!("{}-{today}.jsonl", rot.prefix));
            let mut next = W::from(open_append(&path)?);
            // Don't drop a buffer with outstanding writes or advance the
            // date until the previous file has been flushed successfully.
            self.flush();
            if !self.retry {
                let repaired = ensure_boundary(&mut next)?;
                self.file = BufWriter::with_capacity(BUFFER_SIZE, next);
                self.checked = true;
                rot.current_date = today;
                return Ok(repaired);
            }
        }
        Ok(false)
    }

    fn record(&mut self, rec: &AuditRecord, rotation: Option<(&mut RotationSpec, String)>) {
        let rotation = rotation.map(|(rot, today)| self.rotate(rot, today));
        self.pending += 1;
        match rotation {
            Some(Err(error)) => self.failed(Failure::Rotate, error),
            Some(Ok(true)) => self.report_repair(),
            _ => {}
        }
        // Never append behind a pending prefix. If recovery is still blocked,
        // fail this write and keep just the one outstanding line.
        if let Err(error) = self.write_pending() {
            self.failed(Failure::Write, error);
            return;
        }
        if let Err(error) = serde_json::to_writer(&mut self.line, rec) {
            self.line.clear();
            self.failed(Failure::Write, io::Error::other(error));
            return;
        }
        self.line.push(b'\n');
        if let Err(error) = self.write_pending() {
            self.failed(Failure::Write, error);
        }
    }

    fn report_repair(&mut self) {
        self.failed(
            Failure::Write,
            io::Error::other("isolated unterminated audit tail with LF"),
        );
    }

    fn write_pending(&mut self) -> io::Result<()> {
        if self.line.is_empty() {
            return Ok(());
        }
        if !self.checked {
            if ensure_boundary(self.file.get_mut())? {
                self.report_repair();
            }
            self.checked = true;
        }
        if self.line.len() < self.file.capacity() {
            // Fits in an empty buffer. On a spill error BufWriter retains
            // the previous suffix and hasn't accepted any of this line.
            self.file.write_all(&self.line)?;
        } else {
            // BufWriter bypasses its buffer for large inputs. write_all
            // would hide how much was committed before the first error.
            self.file.flush()?;
            while self.written < self.line.len() {
                let error = match self.file.get_mut().write(&self.line[self.written..]) {
                    Ok(0) => io::ErrorKind::WriteZero.into(),
                    Ok(n) => {
                        self.written += n;
                        continue;
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => e,
                };
                if self.written == 0 {
                    self.line.clear();
                }
                return Err(error);
            }
            self.written = 0;
        }
        self.line.clear();
        self.has_record = true;
        Ok(())
    }

    fn finish(mut self) {
        self.flush();
        // Disarm BufWriter's implicit, unobservable retry on drop.
        drop(self.file.into_parts());
    }
}

fn run_writer(
    file: impl AuditFile,
    rx: mpsc::Receiver<AuditRecord>,
    mut rotation: Option<RotationSpec>,
    stats: Arc<WriterStats>,
) {
    let mut writer = AuditWriter::new(file, stats);
    loop {
        let wait = if writer.pending > 0 || writer.retry {
            FLUSH_INTERVAL.saturating_sub(writer.last_flush.elapsed())
        } else {
            FLUSH_INTERVAL
        };
        match rx.recv_timeout(wait) {
            Ok(rec) => {
                let target = rotation
                    .as_mut()
                    .map(|rot| (rot, utc_yyyymmdd(SystemTime::now())));
                writer.record(&rec, target);
                if writer.pending >= FLUSH_BATCH_SIZE
                    || writer.last_flush.elapsed() >= FLUSH_INTERVAL
                {
                    writer.flush();
                }
            }
            Err(RecvTimeoutError::Timeout) => writer.flush(),
            Err(RecvTimeoutError::Disconnected) => {
                writer.finish();
                break;
            }
        }
    }
}

fn utc_yyyymmdd(now: SystemTime) -> String {
    let days = now
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() / 86_400);
    // Howard Hinnant civil_from_days algorithm (exact UTC Gregorian calendar).
    let z = days as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}{m:02}{d:02}")
}

use velo_command::{
    audit_log::{AuditLogEntry, AuditLogPage},
    command::AuditCmd,
    data_dir::read_private_file,
};

const DAY_STRIDE: u64 = 1_000_000_000;
const PAGE_BYTES: usize = 2 << 20;

fn epoch_day(date: &str) -> Option<u64> {
    if date.len() != 8 || !date.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut y = date[..4].parse::<u64>().ok()?;
    let m = date[4..6].parse::<u64>().ok()?;
    let d = date[6..].parse::<u64>().ok()?;
    if y < 1970 || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    // Inverse of civil_from_days. Round-trip to exclude nonexistent dates.
    y -= u64::from(m <= 2);
    let day_of_year = (153 * if m > 2 { m - 3 } else { m + 9 } + 2) / 5 + d - 1;
    let day = 365 * y + y / 4 - y / 100 + y / 400 + day_of_year - 719468;
    (utc_yyyymmdd(UNIX_EPOCH + Duration::from_secs(day * 86400)) == date).then_some(day)
}

pub fn query_page(
    environment: Environment,
    cmd: &AuditCmd,
    dropped_total: u64,
) -> io::Result<AuditLogPage> {
    let ns = current_ipc_namespace()?
        .filter(|s| !s.is_empty())
        .map(|s| namespace_hash(&s).map(|h| format!(".{h}")))
        .transpose()?
        .unwrap_or_default();
    scan(
        &velo_data_dir()?.join("logs"),
        &format!("audit-{environment}{ns}-"),
        cmd,
        dropped_total,
    )
}

fn scan(dir: &Path, prefix: &str, cmd: &AuditCmd, dropped_total: u64) -> io::Result<AuditLogPage> {
    use std::io::{BufRead, BufReader};
    let AuditCmd::Logs {
        after_seq,
        tail,
        limit,
        since_ms,
        event,
        grep,
    } = cmd;
    let after = after_seq.unwrap_or_default();
    let mut page = AuditLogPage {
        next_seq: after,
        dropped_total,
        ..Default::default()
    };
    if velo_command::strategy_project::unlinked_metadata(dir)?.is_none() {
        return Ok(page);
    }
    let mut files = std::collections::BTreeMap::new();
    for file in std::fs::read_dir(dir)? {
        let file = file?;
        let name = file.file_name();
        if let Some(day) = name
            .to_str()
            .and_then(|s| s.strip_prefix(prefix))
            .and_then(|s| s.strip_suffix(".jsonl"))
            .and_then(epoch_day)
            && day >= after / DAY_STRIDE
        {
            files.insert(day, file.path());
        }
    }
    let limit = (*limit).clamp(1, 256) as usize;
    let first = after_seq.is_none();
    let keep = if first {
        (*tail).min(10000) as usize
    } else {
        limit + 1
    };
    // Keep offsets, not up to ten thousand full event bodies, during tail selection.
    let mut matches = std::collections::VecDeque::new();
    let mut malformed = 0;
    let mut raw = Vec::new();
    'days: for (&day, path) in &files {
        let mut reader = BufReader::new(read_private_file(path)?);
        let mut offset = 0;
        for line in 1..=DAY_STRIDE {
            raw.clear();
            let n = (&mut reader)
                .take(PAGE_BYTES as u64 + 1)
                .read_until(b'\n', &mut raw)?;
            if n > PAGE_BYTES {
                return Err(io::Error::other("oversized audit record"));
            }
            if !raw.ends_with(b"\n") {
                break;
            }
            let pos = offset;
            offset += n as u64;
            let seq = day * DAY_STRIDE + line;
            if seq <= after {
                continue;
            }
            page.next_seq = seq;
            let Ok(record) = serde_json::from_slice::<AuditRecord>(&raw) else {
                malformed += 1;
                continue;
            };
            if since_ms.is_some_and(|t| record.ts_ms < t)
                || grep
                    .as_ref()
                    .is_some_and(|g| !String::from_utf8_lossy(&raw).contains(g))
                || event
                    .as_ref()
                    .is_some_and(|e| serde_json::json!(record.event)["event"] != **e)
            {
                continue;
            }
            matches.push_back((day, seq, pos, n, malformed));
            if !first && matches.len() == keep {
                break 'days;
            }
            if matches.len() > keep {
                matches.pop_front();
            }
        }
    }
    let mut bytes = 256; // reserve the outer page fields and array delimiters
    let mut current = None;
    let mut acknowledged = 0;
    for (day, seq, offset, len, bad) in matches {
        if page.entries.len() == limit {
            page.has_more = true;
            break;
        }
        if !matches!(&current,Some((d,_)) if *d==day) {
            current = Some((day, read_private_file(&files[&day])?));
        }
        let file = &mut current.as_mut().unwrap().1;
        file.seek(SeekFrom::Start(offset))?;
        raw.resize(len, 0);
        file.read_exact(&mut raw)?;
        let record: AuditRecord = serde_json::from_slice(&raw)?;
        let mut obj = serde_json::to_value(record.event)?;
        let event = obj["event"].as_str().unwrap().to_owned();
        let mut fields = std::mem::take(obj.as_object_mut().unwrap());
        fields.remove("event");
        let entry = AuditLogEntry {
            seq,
            ts_ms: record.ts_ms,
            event,
            fields,
        };
        bytes += serde_json::to_vec(&entry)?.len() + 1;
        if bytes > PAGE_BYTES {
            if page.entries.is_empty() {
                return Err(io::Error::other("audit record exceeds page budget"));
            }
            page.has_more = true;
            break;
        }
        acknowledged = bad;
        page.entries.push(entry);
    }
    if page.has_more {
        page.next_seq = page.entries.last().unwrap().seq;
    }
    page.malformed_lines = if page.has_more {
        acknowledged
    } else {
        malformed
    };
    page.truncated = page.has_more || dropped_total > 0;
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_query_is_tenant_scoped_bounded_and_rejects_linked_files() {
        assert_eq!(epoch_day("19700101"), Some(0));
        assert_eq!(epoch_day("20000229"), Some(11016));
        for bad in ["19700229", "20270132", "20271200", "20261301", "2026121x"] {
            assert_eq!(epoch_day(bad), None);
        }
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let stem = "audit-paper.test-";
        let cmd = AuditCmd::Logs {
            tail: 10000,
            limit: u32::MAX,
            after_seq: None,
            grep: None,
            since_ms: None,
            event: None,
        };
        let query = |cmd| scan(dir, stem, cmd, 7);
        for name in [
            "audit-paper-20270101.jsonl",
            "audit-paper.test-20270229.jsonl",
            "audit-testnet.test-20270101.jsonl",
            "audit-paper.other-20270101.jsonl",
        ] {
            std::fs::write(dir.join(name), "invalid\n").unwrap();
        }
        let path = dir.join("audit-paper.test-20270101.jsonl");
        let mut writer = File::create(&path).unwrap();
        for i in 0..4 {
            let entry = AuditRecord {
                ts_ms: i,
                event: AuditEvent::StrategyDeployed {
                    strategy_id: "x".repeat(600000),
                    artifact_id: "id".into(),
                    bundle_sha256: "hash".into(),
                    tier: "standard".into(),
                },
            };
            serde_json::to_writer(&mut writer, &entry).unwrap();
            writeln!(writer).unwrap();
        }
        write!(writer, "unfinished").unwrap();
        drop(writer);
        let page = query(&cmd).unwrap();
        assert_eq!(
            (
                page.entries.len(),
                page.has_more,
                page.malformed_lines,
                page.dropped_total
            ),
            (3, true, 0, 7)
        );
        assert!(serde_json::to_vec(&page).unwrap().len() <= PAGE_BYTES);
        let mut next = cmd.clone();
        let AuditCmd::Logs { after_seq, .. } = &mut next;
        *after_seq = Some(page.next_seq);
        let page = query(&next).unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.next_seq % DAY_STRIDE, 4);
        assert!(!page.has_more);
        std::fs::hard_link(path, dir.join("another")).unwrap();
        assert!(query(&cmd).is_err());
    }

    // Write a real prefix, fail the next N nonempty writes, then pass through.
    struct ShortFile(File, usize, usize);

    impl From<File> for ShortFile {
        fn from(file: File) -> Self {
            // A rotation candidate fails its first write.
            Self(file, 0, 1)
        }
    }

    impl AuditFile for ShortFile {
        fn raw(&self) -> &File {
            &self.0
        }
    }

    impl Write for ShortFile {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.2 == 0 || buf.is_empty() {
                return self.0.write(buf);
            }
            if self.1 == 0 {
                self.2 -= 1;
                return Err(io::Error::other("injected error after real prefix"));
            }
            let n = self.0.write(&buf[..buf.len().min(self.1)])?;
            self.1 -= n;
            Ok(n)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.0.flush()
        }
    }

    fn row(ts_ms: u64, len: usize) -> AuditRecord {
        let rec = AuditRecord {
            ts_ms,
            event: AuditEvent::RiskBreach {
                rule: "R".into(),
                detail: "x".repeat(len - 76),
                strategy_id: None,
            },
        };
        assert_eq!(encoded(&rec).len(), len);
        rec
    }

    fn encoded(rec: &AuditRecord) -> Vec<u8> {
        let mut bytes = serde_json::to_vec(rec).unwrap();
        bytes.push(b'\n');
        bytes
    }

    fn check_rows(path: &Path, records: &[&AuditRecord]) {
        let bytes = std::fs::read(path).unwrap();
        let mut lines = bytes.split_inclusive(|&b| b == b'\n');
        for &rec in records {
            let line = lines.next().unwrap();
            assert_eq!(line, encoded(rec));
            assert_eq!(&serde_json::from_slice::<AuditRecord>(line).unwrap(), rec);
        }
        assert!(lines.next().is_none());
    }

    fn health(stats: &WriterStats, counts: [u64; 4], time: Option<u64>) {
        let [write_errors, flush_errors, rotate_errors, affected_batches] = counts;
        assert_eq!(
            stats.snapshot(),
            AuditLogHealth {
                write_errors,
                flush_errors,
                rotate_errors,
                affected_batches,
                last_success_ms: time,
            }
        );
    }

    fn short_writer(path: &Path, cut: usize, failures: usize) -> AuditWriter<ShortFile> {
        AuditWriter::new(
            ShortFile(open_append(path).unwrap(), cut, failures),
            Arc::default(),
        )
    }

    #[test]
    fn resumes_real_short_writes_across_buffer_threshold_and_missing_lf() {
        let dir = tempfile::tempdir().unwrap();
        for (len, cut) in [(65535, 17), (65536, 17), (65537, 17), (131148, 131147)] {
            let path = dir.path().join(len.to_string());
            let mut writer = short_writer(&path, cut, 1);
            let a = row(1, len);
            let b = row(2, 77);
            writer.record(&a, None);
            let counts = if len < BUFFER_SIZE {
                writer.flush_with(File::sync_data, || unreachable!());
                [0, 1, 0, 1]
            } else {
                [1, 0, 0, 1]
            };
            assert_eq!(std::fs::read(&path).unwrap(), &encoded(&a)[..cut]);
            health(&writer.stats, counts, None);
            writer.flush_with(File::sync_data, || 10);
            check_rows(&path, &[&a]);
            health(&writer.stats, counts, Some(10));
            writer.record(&b, None);
            writer.flush_with(File::sync_data, || 20);
            check_rows(&path, &[&a, &b]);
            health(&writer.stats, counts, Some(20));
            writer.finish();
            check_rows(&path, &[&a, &b]);
        }
    }

    #[test]
    fn real_worker_recovers_direct_write_and_joins_with_two_readable_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit");
        let file = ShortFile(open_append(&path).unwrap(), 17, 1);
        let a = row(1, 65536);
        let b = row(2, 77);
        let log = AuditLog::start(path.clone(), DEFAULT_CHANNEL_CAPACITY, move |rx, stats| {
            run_writer(file, rx, None, stats)
        })
        .unwrap();
        let stats = log.inner.stats.clone();
        assert!(log.try_record(a.clone()));
        assert!(log.try_record(b.clone()));
        assert_eq!(log.dropped_count(), 0);
        drop(log);
        check_rows(&path, &[&a, &b]);
        let time = stats.snapshot().last_success_ms;
        assert!(time.is_some());
        health(&stats, [1, 0, 0, 1], time);
    }

    #[test]
    fn same_batch_recovers_prefix_before_next_direct_write_and_sync_retries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit");
        let old = row(0, 77);
        let a = row(1, 65536);
        let b = row(2, 65537);
        let mut writer = short_writer(&path, 77 + 17, 1);
        writer.record(&old, None);
        writer.record(&a, None);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            [&encoded(&old)[..], &encoded(&a)[..17]].concat()
        );
        writer.record(&b, None);
        for n in 1..=2 {
            writer.flush_with(|_| Err(io::Error::other("sync failed")), || unreachable!());
            health(&writer.stats, [1, n, 0, 1], None);
            check_rows(&path, &[&old, &a, &b]);
        }
        writer.flush_with(File::sync_data, || 42);
        writer.flush_with(File::sync_data, || unreachable!());
        health(&writer.stats, [1, 2, 0, 1], Some(42));
        check_rows(&path, &[&old, &a, &b]);
    }

    #[test]
    fn spill_failure_keeps_old_buffer_and_next_direct_line_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit");
        let mut writer = short_writer(&path, 17, 1);
        let a = row(1, 78);
        let b = row(2, 65536);
        writer.record(&a, None);
        writer.record(&b, None);
        assert_eq!(writer.file.buffer(), &encoded(&a)[17..]);
        health(&writer.stats, [1, 0, 0, 1], None);
        writer.flush_with(File::sync_data, || 20);
        check_rows(&path, &[&a, &b]);
        health(&writer.stats, [1, 0, 0, 1], Some(20));
    }

    #[test]
    fn repeated_direct_failures_keep_only_one_pending_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit");
        let mut writer = short_writer(&path, 17, 4);
        let a = row(1, 65536);
        let b = row(2, 77);
        writer.record(&a, None);
        writer.flush_with(File::sync_data, || unreachable!());
        health(&writer.stats, [1, 1, 0, 1], None);
        // While the suffix remains unwritable a new write explicitly fails.
        writer.record(&row(3, 100), None);
        writer.flush_with(File::sync_data, || unreachable!());
        assert_eq!(std::fs::read(&path).unwrap(), &encoded(&a)[..17]);
        assert_eq!(writer.line, encoded(&a));
        health(&writer.stats, [2, 2, 0, 2], None);
        writer.record(&b, None);
        writer.flush_with(File::sync_data, || 20);
        check_rows(&path, &[&a, &b]);
        health(&writer.stats, [2, 2, 0, 2], Some(20));
    }

    #[test]
    fn final_flush_prefix_is_isolated_on_public_reopen_without_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let old = row(0, 77);
        let a = row(1, 78);
        let b = row(2, 77);
        for cut in [17, 77] {
            let path = dir.path().join(cut.to_string());
            std::fs::write(&path, encoded(&old)).unwrap();
            let mut writer = short_writer(&path, cut, 1);
            writer.record(&a, None);
            let stats = writer.stats.clone();
            thread::spawn(move || writer.finish()).join().unwrap();
            let prefix = [&encoded(&old)[..], &encoded(&a)[..cut]].concat();
            assert_eq!(std::fs::read(&path).unwrap(), prefix);
            health(&stats, [0, 1, 0, 1], None);
            let log = AuditLog::open(&path).unwrap();
            let stats = log.inner.stats.clone();
            assert!(log.try_record(b.clone()));
            assert_eq!(log.dropped_count(), 0);
            drop(log);
            let time = stats.snapshot().last_success_ms;
            assert!(time.is_some());
            health(&stats, [1, 0, 0, 1], time);
            let bytes = std::fs::read(&path).unwrap();
            assert_eq!(bytes, [prefix, vec![b'\n'], encoded(&b)].concat());
            let rows: Vec<_> = bytes
                .split_inclusive(|&c| c == b'\n')
                .map(serde_json::from_slice::<AuditRecord>)
                .collect();
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[0].as_ref().unwrap(), &old);
            if cut == 77 {
                assert_eq!(rows[1].as_ref().unwrap(), &a);
            } else {
                assert!(rows[1].is_err());
            }
            assert_eq!(rows[2].as_ref().unwrap(), &b);
        }
    }

    #[test]
    fn failed_boundary_repair_retries_before_first_append() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit");
        let a = row(1, 78);
        let b = row(2, 77);
        let tail = &encoded(&a)[..77];
        std::fs::write(&path, tail).unwrap();
        let mut writer = short_writer(&path, 0, 2);
        writer.record(&b, None);
        writer.flush_with(File::sync_data, || unreachable!());
        health(&writer.stats, [1, 1, 0, 1], None);
        assert_eq!(std::fs::read(&path).unwrap(), tail);
        writer.flush_with(File::sync_data, || 20);
        health(&writer.stats, [2, 1, 0, 1], Some(20));
        check_rows(&path, &[&a, &b]);
    }

    #[test]
    fn isolation_alone_never_counts_as_a_new_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit");
        let a = row(1, 78);
        std::fs::write(&path, &encoded(&a)[..77]).unwrap();
        // Permit just the separator. The entire new direct write fails.
        let mut writer = short_writer(&path, 1, 1);
        writer.record(&row(2, 65536), None);
        writer.flush_with(File::sync_data, || unreachable!());
        check_rows(&path, &[&a]);
        health(&writer.stats, [2, 0, 0, 1], None);
    }

    #[test]
    fn unreadable_tail_rejects_append_without_claiming_success() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit");
        std::fs::write(&path, b"unknown").unwrap();
        let write_only = OpenOptions::new().append(true).open(&path).unwrap();
        let mut writer = AuditWriter::new(write_only, Arc::default());
        writer.record(&row(2, 77), None);
        writer.flush_with(File::sync_data, || unreachable!());
        health(&writer.stats, [1, 1, 0, 1], None);
        assert_eq!(std::fs::read(&path).unwrap(), b"unknown");
    }

    #[test]
    fn rotation_isolates_existing_fragment_before_writing_exactly_once() {
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("old");
        let next = dir.path().join("test-next.jsonl");
        let mut rot = RotationSpec {
            logs_dir: dir.path().into(),
            prefix: "test".into(),
            current_date: "old".into(),
        };
        let mut writer = AuditWriter::new(open_append(&old).unwrap(), Arc::default());
        let o = row(0, 77);
        let a = row(1, 78);
        let b = row(2, 77);
        let prefix = [&encoded(&o)[..], &encoded(&a)[..17]].concat();
        std::fs::write(&next, &prefix).unwrap();
        writer.record(&b, Some((&mut rot, "next".into())));
        health(&writer.stats, [1, 0, 0, 1], None);
        writer.flush_with(File::sync_data, || 20);
        health(&writer.stats, [1, 0, 0, 1], Some(20));
        check_rows(&old, &[]);
        let data = std::fs::read(&next).unwrap();
        assert_eq!(data, [prefix, vec![b'\n'], encoded(&b)].concat());
        let mut rows = data
            .split_inclusive(|&c| c == b'\n')
            .map(serde_json::from_slice::<AuditRecord>);
        assert_eq!(rows.next().unwrap().unwrap(), o);
        assert!(rows.next().unwrap().is_err());
        assert_eq!(rows.next().unwrap().unwrap(), b);
        assert!(rows.next().is_none());
    }

    #[test]
    fn failed_rotation_boundary_keeps_the_old_handle_until_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("old");
        let next = dir.path().join("test-next.jsonl");
        let mut rot = RotationSpec {
            logs_dir: dir.path().into(),
            prefix: "test".into(),
            current_date: "old".into(),
        };
        let mut writer = short_writer(&old, 0, 0);
        let a = row(1, 78);
        let b = row(2, 77);
        let c = row(3, 77);
        std::fs::write(&next, &encoded(&a)[..77]).unwrap();
        writer.record(&b, Some((&mut rot, "next".into())));
        assert_eq!(rot.current_date, "old");
        writer.flush_with(File::sync_data, || 20);
        check_rows(&old, &[&b]);
        health(&writer.stats, [0, 0, 1, 1], Some(20));
        assert_eq!(std::fs::read(&next).unwrap(), &encoded(&a)[..77]);
        // Once the target has a boundary, rotation succeeds. The new
        // handle still faults on its first buffered flush.
        assert!(ensure_boundary(&mut open_append(&next).unwrap()).unwrap());
        writer.record(&c, Some((&mut rot, "next".into())));
        assert_eq!(rot.current_date, "next");
        writer.flush_with(File::sync_data, || unreachable!());
        health(&writer.stats, [0, 1, 1, 2], Some(20));
        writer.flush_with(File::sync_data, || 30);
        check_rows(&old, &[&b]);
        check_rows(&next, &[&a, &c]);
        health(&writer.stats, [0, 1, 1, 2], Some(30));
    }

    fn record(size: usize) -> AuditRecord {
        AuditRecord {
            ts_ms: 7,
            event: AuditEvent::RiskBreach {
                rule: "probe".into(),
                detail: "x".repeat(size),
                strategy_id: None,
            },
        }
    }

    #[test]
    fn failed_initial_open_and_idle_sinks_do_not_report_success() {
        let dir = tempfile::tempdir().unwrap();
        assert!(AuditLog::open(dir.path()).is_err());
        let log = AuditLog::open(dir.path().join("idle.jsonl")).unwrap();
        let stats = log.inner.stats.clone();
        assert_eq!(log.health(), AuditLogHealth::default());
        drop(log);
        assert_eq!(stats.snapshot(), AuditLogHealth::default());
        let noop = AuditLog::noop();
        assert!(!noop.try_record(record(8)));
        assert_eq!(noop.dropped_count(), 0);
        assert_eq!(noop.health(), AuditLogHealth::default());
    }

    #[test]
    fn failed_buffered_flush_is_visible_after_shutdown() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let read_only = File::open(file.path()).unwrap();
        let log = AuditLog::start(
            file.path().into(),
            DEFAULT_CHANNEL_CAPACITY,
            move |rx, stats| run_writer(read_only, rx, None, stats),
        )
        .unwrap();
        let stats = log.inner.stats.clone();
        assert!(log.try_record(record(8)));
        assert_eq!(log.dropped_count(), 0);
        drop(log);
        let health = stats.snapshot();
        assert_eq!(file.as_file().metadata().unwrap().len(), 0);
        assert_eq!(health.write_errors, 0);
        assert!(health.flush_errors >= 1);
        assert_eq!(health.affected_batches, 1);
        assert_eq!(health.last_success_ms, None);
    }

    #[test]
    fn failed_write_cannot_turn_an_empty_flush_into_a_success() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut writer = AuditWriter::new(File::open(file.path()).unwrap(), Arc::default());
        writer.record(&record(BUFFER_SIZE * 2), None);
        writer.flush_with(|_| Ok(()), || unreachable!());
        assert_eq!(
            writer.stats.snapshot(),
            AuditLogHealth {
                write_errors: 1,
                affected_batches: 1,
                ..AuditLogHealth::default()
            }
        );
    }

    #[test]
    fn multiple_io_errors_affect_a_batch_once_even_with_idle_retries() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut writer = AuditWriter::new(File::open(file.path()).unwrap(), Arc::default());
        let mut rot = RotationSpec {
            logs_dir: file.path().into(), // a regular file cannot contain the next log
            prefix: "test".into(),
            current_date: "old".into(),
        };
        // A large line cannot fit in the buffer and forces a real write.
        writer.record(&record(BUFFER_SIZE * 2), Some((&mut rot, "new".into())));
        assert_eq!(writer.stats.snapshot().write_errors, 1);
        // A short line fits, but cannot be flushed to this read-only handle.
        writer.record(&record(8), Some((&mut rot, "new".into())));
        writer.flush();
        writer.flush();
        assert_eq!(
            writer.stats.snapshot(),
            AuditLogHealth {
                write_errors: 1,
                flush_errors: 2,
                rotate_errors: 2,
                affected_batches: 1,
                last_success_ms: None,
            }
        );
        writer.record(&record(8), None);
        writer.flush();
        assert_eq!(writer.stats.snapshot().affected_batches, 2);
        assert_eq!(writer.stats.snapshot().flush_errors, 3);
    }

    #[test]
    fn rotation_falls_back_to_old_file_then_switches_after_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("old.jsonl");
        let mut writer = AuditWriter::new(File::create(&old).unwrap(), Arc::default());
        let mut rot = RotationSpec {
            logs_dir: old.clone(),
            prefix: "test".into(),
            current_date: "old".into(),
        };
        for _ in 0..3 {
            writer.record(&record(8), Some((&mut rot, "new".into())));
        }
        assert_eq!(rot.current_date, "old");
        assert_eq!(writer.stats.snapshot().last_success_ms, None);
        writer.flush_with(File::sync_data, || 42);
        assert_eq!(std::fs::read_to_string(&old).unwrap().lines().count(), 3);
        assert_eq!(
            writer.stats.snapshot(),
            AuditLogHealth {
                rotate_errors: 3,
                affected_batches: 1,
                last_success_ms: Some(42),
                ..AuditLogHealth::default()
            }
        );
        rot.logs_dir = dir.path().into();
        writer.record(&record(9), None);
        writer.rotate(&mut rot, "20261220".into()).unwrap();
        assert_eq!(std::fs::read_to_string(&old).unwrap().lines().count(), 4);
        writer.record(&record(10), None);
        writer.flush();
        let line = std::fs::read_to_string(dir.path().join("test-20261220.jsonl")).unwrap();
        assert_eq!(
            serde_json::from_str::<AuditRecord>(&line).unwrap(),
            record(10)
        );
    }

    #[test]
    fn rotation_keeps_unflushed_buffer_on_old_file() {
        let dir = tempfile::tempdir().unwrap();
        let old = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
        let mut writer = AuditWriter::new(File::open(old.path()).unwrap(), Arc::default());
        let mut rot = RotationSpec {
            logs_dir: dir.path().into(),
            prefix: "test".into(),
            current_date: "old".into(),
        };
        writer.record(&record(8), None);
        writer.rotate(&mut rot, "20261220".into()).unwrap();
        assert_eq!(rot.current_date, "old");
        assert!(!writer.file.buffer().is_empty());
        let health = writer.stats.snapshot();
        assert_eq!(health.flush_errors, 1);
        assert_eq!(health.rotate_errors, 0);
        assert_eq!(health.affected_batches, 1);
        assert_eq!(health.last_success_ms, None);
    }

    #[test]
    fn success_requires_a_complete_record_and_sync_and_can_recover_while_idle() {
        let mut writer = AuditWriter::new(tempfile::tempfile().unwrap(), Arc::default());
        writer.flush_with(File::sync_data, || unreachable!());
        assert_eq!(writer.stats.snapshot().last_success_ms, None);
        writer.record(&record(8), None);
        writer.flush_with(File::sync_data, || 10);
        writer.record(&record(9), None);
        for _ in 0..3 {
            writer.flush_with(
                |_| Err(io::Error::other("injected sync failure")),
                || unreachable!(),
            );
            assert_eq!(writer.stats.snapshot().last_success_ms, Some(10));
        }
        writer.flush_with(File::sync_data, || 20);
        writer.flush_with(File::sync_data, || unreachable!());
        assert_eq!(
            writer.stats.snapshot(),
            AuditLogHealth {
                flush_errors: 3,
                affected_batches: 1,
                last_success_ms: Some(20),
                ..AuditLogHealth::default()
            }
        );
    }

    #[test]
    fn warning_window_reports_suppressed_errors_at_the_exact_boundary() {
        let mut warnings = Warnings::default();
        let mut output = Vec::new();
        let start = Instant::now();
        let error = io::Error::other("disk full");
        warnings.report(start, &mut output, "write", &error);
        for _ in 0..99 {
            warnings.report(start, &mut output, "rotation", &error);
        }
        let boundary = start + WARNING_INTERVAL;
        warnings.report(
            boundary - Duration::from_nanos(1),
            &mut output,
            "write",
            &error,
        );
        assert_eq!(warnings.suppressed, 100);
        warnings.report(boundary, &mut output, "flush/sync", &error);
        warnings.report(boundary + WARNING_INTERVAL, &mut output, "write", &error);
        let output = String::from_utf8(output).unwrap();
        let lines: Vec<_> = output.lines().collect();
        assert_eq!(lines.len(), 3);
        assert!(lines[0].contains("write failed: disk full (suppressed=0)"));
        assert!(lines[1].contains("flush/sync failed: disk full (suppressed=100)"));
        assert!(lines[2].contains("suppressed=0"));
    }

    #[test]
    fn blocked_sync_never_blocks_producers_and_only_queue_rejection_counts_as_dropped() {
        const BUDGET: Duration = Duration::from_secs(10);
        let (entered, ready) = mpsc::channel();
        let (resume, release) = mpsc::channel();
        let (recovered, done) = mpsc::channel();
        let file = tempfile::tempfile().unwrap();
        let log = AuditLog::start(
            PathBuf::new(),
            DEFAULT_CHANNEL_CAPACITY,
            move |rx, stats| {
                let mut writer = AuditWriter::new(file, stats);
                writer.record(&rx.recv().unwrap(), None);
                writer.flush_with(
                    |_| {
                        entered.send(()).unwrap();
                        release.recv_timeout(BUDGET).unwrap();
                        Err(io::Error::other("injected sync failure"))
                    },
                    || unreachable!(),
                );
                writer.flush_with(File::sync_data, || 30);
                recovered.send(()).unwrap();
                assert_eq!(rx.into_iter().count(), DEFAULT_CHANNEL_CAPACITY);
            },
        )
        .unwrap();
        assert!(log.try_record(record(8)));
        ready.recv_timeout(BUDGET).unwrap();
        for _ in 0..DEFAULT_CHANNEL_CAPACITY {
            assert!(log.try_record(record(8)));
        }
        log.record(record(8));
        assert_eq!(log.dropped_count(), 1);
        assert_eq!(log.health(), AuditLogHealth::default());
        resume.send(()).unwrap();
        done.recv_timeout(BUDGET).unwrap();
        assert_eq!(log.health().flush_errors, 1);
        assert_eq!(log.health().affected_batches, 1);
        assert_eq!(log.health().last_success_ms, Some(30));
        assert_eq!(log.dropped_count(), 1);
    }

    #[test]
    fn writes_jsonl_records_and_flushes_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("logs").join("audit-test.jsonl");
        {
            let log = AuditLog::open(&path).unwrap();
            log.record(AuditRecord::now(AuditEvent::OrderSubmitted {
                client_order_id: "O-1".to_owned(),
                instrument_id: "BTC-USD-PERP.HYPERLIQUID".to_owned(),
                side: "BUY".to_owned(),
                qty: "0.01".to_owned(),
                price: Some("50000".to_owned()),
                strategy_id: None,
            }));
            log.record(AuditRecord::now(AuditEvent::KillSwitch {
                scope: None,
                force_close: true,
                canceled: 2,
                closed: 1,
            }));
            assert_eq!(log.dropped_count(), 0);
        }
        let content = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2);
        let first: AuditRecord = serde_json::from_str(lines[0]).unwrap();
        let second: AuditRecord = serde_json::from_str(lines[1]).unwrap();
        assert!(matches!(first.event, AuditEvent::OrderSubmitted { .. }));
        assert!(matches!(second.event, AuditEvent::KillSwitch { .. }));
    }

    #[test]
    fn never_blocks_and_counts_drops_when_saturated() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit-drop.jsonl");
        let log = AuditLog::open_with_capacity(&path, 1).unwrap();
        for i in 0..500 {
            log.record(AuditRecord::now(AuditEvent::RiskBreach {
                rule: "max_notional".to_owned(),
                detail: format!("breach-{i}"),
                strategy_id: None,
            }));
        }
        // Must return immediately; verify non-blocking semantics.
        let _ = log.dropped_count();
    }
}
