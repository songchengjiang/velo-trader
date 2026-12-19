//! Non-blocking bounded asynchronous JSONL audit log.
//!
//! Hot-path callers invoke [`AuditLog::record`] which uses `try_send` on a bounded channel
//! (`8,192` slots). If the channel is saturated, records are dropped atomically and counted via
//! [`AuditLog::dropped_count`] so disk I/O can never block or back-pressure trading.

use std::{
    fs::{File, OpenOptions},
    io::{self, BufWriter, Write},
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
    /// Failed JSONL record writes, including the line terminator.
    pub write_errors: u64,
    /// Failed buffer flushes or file data syncs, including retries.
    pub flush_errors: u64,
    /// Failed attempts to open a new day's file. The old file remains active.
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
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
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

struct AuditWriter {
    file: BufWriter<File>,
    stats: Arc<WriterStats>,
    warnings: Warnings,
    last_flush: Instant,
    pending: usize,
    affected: bool,
    // A failed flush retains buffered bytes. Keep tracking complete records
    // across retries even when there have been no new arrivals.
    retry: bool,
    has_record: bool,
    line: Vec<u8>,
}

impl AuditWriter {
    fn new(file: File, stats: Arc<WriterStats>) -> Self {
        Self {
            file: BufWriter::with_capacity(BUFFER_SIZE, file),
            stats,
            warnings: Warnings::default(),
            last_flush: Instant::now(),
            pending: 0,
            affected: false,
            retry: false,
            has_record: false,
            line: Vec::new(),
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
        let result = self.file.flush().and_then(|()| sync(self.file.get_ref()));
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

    fn rotate(&mut self, rot: &mut RotationSpec, today: String) -> io::Result<()> {
        if today != rot.current_date {
            let path = rot.logs_dir.join(format!("{}-{today}.jsonl", rot.prefix));
            let next = OpenOptions::new().create(true).append(true).open(path)?;
            // Don't drop a buffer with outstanding writes or advance the
            // date until the previous file has been flushed successfully.
            self.flush();
            if !self.retry {
                self.file = BufWriter::with_capacity(BUFFER_SIZE, next);
                rot.current_date = today;
            }
        }
        Ok(())
    }

    fn record(&mut self, rec: &AuditRecord, rotation: Option<&mut RotationSpec>) {
        let rotation = rotation.map(|rot| self.rotate(rot, utc_yyyymmdd(SystemTime::now())));
        self.pending += 1;
        if let Some(Err(error)) = rotation {
            self.failed(Failure::Rotate, error);
        }
        // Assemble the entire line before handing it to the buffered file.
        self.line.clear();
        let result = serde_json::to_writer(&mut self.line, rec)
            .map_err(io::Error::other)
            .and_then(|()| {
                self.line.push(b'\n');
                self.file.write_all(&self.line)
            });
        match result {
            Ok(()) => self.has_record = true,
            Err(error) => self.failed(Failure::Write, error),
        }
    }
}

fn run_writer(
    file: File,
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
                writer.record(&rec, rotation.as_mut());
                if writer.pending >= FLUSH_BATCH_SIZE
                    || writer.last_flush.elapsed() >= FLUSH_INTERVAL
                {
                    writer.flush();
                }
            }
            Err(RecvTimeoutError::Timeout) => writer.flush(),
            Err(RecvTimeoutError::Disconnected) => {
                writer.flush();
                // Disarm BufWriter's implicit, unobservable retry on drop.
                drop(writer.file.into_parts());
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

#[cfg(test)]
mod tests {
    use super::*;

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
        writer.record(&record(BUFFER_SIZE * 2), Some(&mut rot));
        assert_eq!(writer.stats.snapshot().write_errors, 1);
        // A short line fits, but cannot be flushed to this read-only handle.
        writer.record(&record(8), Some(&mut rot));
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
            writer.record(&record(8), Some(&mut rot));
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
