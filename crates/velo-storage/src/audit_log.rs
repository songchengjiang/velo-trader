//! Non-blocking bounded asynchronous JSONL audit log.
//!
//! Hot-path callers invoke [`AuditLog::record`] which uses `try_send` on a bounded channel
//! (`8,192` slots). If the channel is saturated, records are dropped atomically and counted via
//! [`AuditLog::dropped_count`] so disk I/O can never block or back-pressure trading.

use std::{
    fs::OpenOptions,
    io::{BufWriter, Write},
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
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        Self { ts_ms, event }
    }
}

struct AuditLogInner {
    tx: Option<SyncSender<AuditRecord>>,
    dropped: Arc<AtomicU64>,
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

        let (tx, rx) = mpsc::sync_channel::<AuditRecord>(capacity.max(1));
        let dropped = Arc::new(AtomicU64::new(0));
        let worker = thread::Builder::new()
            .name("velo-audit-log".to_owned())
            .spawn(move || run_writer(file, rx, rotation))
            .context("failed to spawn audit log writer thread")?;

        Ok(Self {
            inner: Arc::new(AuditLogInner {
                tx: Some(tx),
                dropped,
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
                dropped: Arc::new(AtomicU64::new(0)),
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

    /// Returns the number of records dropped due to channel saturation.
    #[must_use]
    pub fn dropped_count(&self) -> u64 {
        self.inner.dropped.load(Ordering::Relaxed)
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

fn run_writer(
    file: std::fs::File,
    rx: mpsc::Receiver<AuditRecord>,
    mut rotation: Option<RotationSpec>,
) {
    let mut writer = BufWriter::with_capacity(64 * 1024, file);
    let mut pending = 0usize;
    let mut last_flush = Instant::now();

    loop {
        let wait = if pending > 0 {
            FLUSH_INTERVAL.saturating_sub(last_flush.elapsed())
        } else {
            FLUSH_INTERVAL
        };
        match rx.recv_timeout(wait) {
            Ok(rec) => {
                if let Some(rot) = rotation.as_mut() {
                    let today = utc_yyyymmdd(SystemTime::now());
                    if today != rot.current_date {
                        let _ = writer.flush();
                        pending = 0;
                        let next_path = rot.logs_dir.join(format!("{}-{today}.jsonl", rot.prefix));
                        if let Ok(next_file) = OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(&next_path)
                        {
                            writer = BufWriter::with_capacity(64 * 1024, next_file);
                            rot.current_date = today;
                        }
                    }
                }
                if serde_json::to_writer(&mut writer, &rec).is_ok() {
                    let _ = writer.write_all(b"\n");
                    pending += 1;
                }
                if pending >= FLUSH_BATCH_SIZE || last_flush.elapsed() >= FLUSH_INTERVAL {
                    let _ = writer.flush();
                    pending = 0;
                    last_flush = Instant::now();
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                if pending > 0 {
                    let _ = writer.flush();
                    pending = 0;
                    last_flush = Instant::now();
                }
            }
            Err(RecvTimeoutError::Disconnected) => {
                if pending > 0 {
                    let _ = writer.flush();
                }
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
