//! Per-instance log admission, snapshots and cursor queries.
use super::{
    VeloStrategySupervisor,
    registry::{active_by_name, error},
};
use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use velo_command::{
    command::StratCmd,
    protocol::CommandError,
    strategy::StrategyState,
    strategy_log::{LogLevel, LogLine, LogSource, StrategyLogEntry, StrategyLogPage, now_ms},
};
use velo_storage::strategy_log::{self, LogWriter, Snapshot};
use velo_ts_runtime::{LogSink, RuntimeGuardConfig};

// A single publication order across all runs makes a wildcard cursor scalar.
// Never hold this lock over filtering, encoding or IO.
static SEQUENCE: Mutex<(u64, u64)> = Mutex::new((0, 0));

pub(super) struct RunLog {
    pub id: String,
    pub name: String,
    level: LogLevel,
    pub decision: std::sync::OnceLock<(velo_command::strategy_log::DecisionLogMode, u64)>,
    inner: Mutex<Buffer>,
    suppressed: AtomicU64,
}
struct Buffer {
    rows: VecDeque<Arc<StrategyLogEntry>>,
    evicted: u64,
    writer: Option<LogWriter>,
    path: Option<PathBuf>,
    dropped: Arc<AtomicU64>,
    limiter: velo_ts_runtime::LogLimiter,
    finished: bool,
}

impl RunLog {
    pub fn new(id: String, name: String, level: LogLevel) -> Arc<Self> {
        Arc::new(Self {
            id,
            name,
            level,
            decision: Default::default(),
            suppressed: AtomicU64::default(),
            inner: Mutex::new(Buffer {
                rows: VecDeque::with_capacity(512),
                evicted: 0,
                writer: None,
                path: None,
                dropped: Arc::default(),
                limiter: Default::default(),
                finished: false,
            }),
        })
    }
    pub fn persist(&self, dir: PathBuf) -> std::io::Result<std::thread::JoinHandle<()>> {
        let (writer, handle) = LogWriter::start(dir.clone(), &self.id)?;
        let mut b = self.inner.lock().unwrap();
        b.path = Some(dir.join(format!("{}.jsonl", self.id)));
        b.dropped = writer.dropped_count.clone();
        b.writer = Some(writer);
        Ok(handle)
    }
    pub fn config(self: &Arc<Self>) -> RuntimeGuardConfig {
        let log = self.clone();
        RuntimeGuardConfig {
            log_level: Some(self.level),
            log_sink: Some(LogSink(Arc::new(move |line| {
                log.strategy(line, Instant::now())
            }))),
            ..Default::default()
        }
    }
    fn strategy(&self, line: LogLine, now: Instant) -> bool {
        let mut b = self.inner.lock().unwrap();
        if b.finished {
            return false;
        }
        let (admitted, summary) = b.limiter.admit(line.level, now);
        if !admitted {
            self.suppressed.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(summary) = summary {
            self.push(&mut b, LogSource::Runtime, summary);
        }
        if admitted {
            self.push(&mut b, LogSource::Strategy, line);
        }
        admitted
    }
    pub fn runtime_fields(
        &self,
        level: LogLevel,
        msg: &str,
        fields: std::collections::BTreeMap<String, serde_json::Value>,
    ) {
        let mut b = self.inner.lock().unwrap();
        if !b.finished {
            self.push(
                &mut b,
                LogSource::Runtime,
                LogLine {
                    level,
                    hook: None,
                    msg: msg.into(),
                    fields,
                },
            );
        }
    }
    pub fn event(&self, msg: &str, failure: Option<&str>) {
        let mut b = self.inner.lock().unwrap();
        if b.finished {
            return;
        }
        if let Some(message) = failure {
            self.push(
                &mut b,
                LogSource::Runtime,
                LogLine {
                    level: LogLevel::Error,
                    hook: None,
                    msg: message.into(),
                    fields: Default::default(),
                },
            );
        }
        self.push(
            &mut b,
            LogSource::Runtime,
            LogLine {
                level: if failure.is_some() {
                    LogLevel::Error
                } else {
                    LogLevel::Info
                },
                hook: None,
                msg: msg.into(),
                fields: Default::default(),
            },
        );
        if matches!(msg, "stopped" | "faulted") {
            b.finished = true;
            b.writer = None;
        }
    }
    fn push(&self, b: &mut Buffer, source: LogSource, line: LogLine) {
        let mut row = StrategyLogEntry {
            v: 1,
            seq: u64::MAX,
            ts_ms: u64::MAX,
            run_id: self.id.clone(),
            strategy: self.name.clone(),
            source,
            line,
        };
        row.bound();
        let mut seq = SEQUENCE.lock().unwrap();
        seq.1 = seq.1.max(now_ms());
        seq.0 = (seq.0 + 1).max(seq.1 * 1000);
        (row.seq, row.ts_ms) = *seq;
        let row = Arc::new(row);
        if b.rows.len() == 512 {
            b.evicted = b.rows.pop_front().unwrap().seq;
        }
        b.rows.push_back(row.clone());
        drop(seq);
        if let Some(w) = &b.writer {
            w.record(row)
        }
    }
    fn snapshot(&self, state: StrategyState, through: u64, after: u64) -> Snapshot {
        let b = self.inner.lock().unwrap();
        Snapshot {
            run_id: self.id.clone(),
            state: Some(state),
            path: b.path.clone(),
            rows: b
                .rows
                .iter()
                .filter(|r| r.seq > after && r.seq <= through)
                .cloned()
                .collect(),
            dropped: b.dropped.load(Ordering::Relaxed) + self.suppressed.load(Ordering::Relaxed),
            evicted: b.evicted.min(through),
        }
    }
}
impl VeloStrategySupervisor {
    pub async fn logs(
        &self,
        cmd: &StratCmd,
        scoped: bool,
    ) -> Result<StrategyLogPage, CommandError> {
        let StratCmd::Logs {
            target, after_seq, ..
        } = cmd
        else {
            unreachable!()
        };
        let snapshots = {
            let runs = self.runs.borrow();
            let all = || {
                runs.entries
                    .iter()
                    .map(|r| (&r.logs, r.status.borrow().state))
                    .chain(
                        runs.stopped
                            .iter()
                            .rev()
                            .map(|r| (&r.logs, StrategyState::Stopped)),
                    )
            };
            let selected = if target == "*" && !scoped {
                None
            } else if !scoped && all().any(|(log, _)| log.id == *target) {
                Some(target.clone())
            } else if let Some(run) = active_by_name(&runs.entries, target)? {
                Some(run.logs.id.clone())
            } else {
                all()
                    .filter(|(l, _)| l.name == *target)
                    .max_by_key(|(l, _)| {
                        l.id.split_once('-')
                            .and_then(|(_, n)| n.parse::<u128>().ok())
                    })
                    .map(|(l, _)| l.id.clone())
            };
            let through = SEQUENCE.lock().unwrap().0;
            all()
                .filter(|(log, _)| {
                    (target == "*" && !scoped) || selected.as_ref().is_some_and(|id| *id == log.id)
                })
                .map(|(log, state)| log.snapshot(state, through, after_seq.unwrap_or_default()))
                .collect::<Vec<_>>()
        };
        let dir = self.runs.borrow().log_dir.clone();
        let history = snapshots.is_empty() || (!scoped && target == "*");
        let cmd = cmd.clone();
        tokio::task::spawn_blocking(move || {
            if history && let Some(dir) = dir {
                strategy_log::with_history(&dir, &cmd, scoped, snapshots)
            } else if snapshots.is_empty() {
                Err(std::io::ErrorKind::NotFound.into())
            } else {
                strategy_log::page(&cmd, snapshots)
            }
        })
        .await
        .map_err(|e| error("strategy_log_failed", e.to_string()))?
        .map_err(|e| {
            error(
                if e.kind() == std::io::ErrorKind::NotFound {
                    "strategy_not_found"
                } else {
                    "strategy_log_failed"
                },
                e.to_string(),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    #[test]
    fn burst_reserve_and_summary_are_per_run() {
        let log = RunLog::new("1-1".into(), "demo".into(), LogLevel::Info);
        let now = Instant::now();
        let line = LogLine {
            level: LogLevel::Info,
            hook: None,
            msg: "tick".into(),
            fields: Default::default(),
        };
        for _ in 0..1000 {
            log.strategy(line.clone(), now);
        }
        log.strategy(
            LogLine {
                level: LogLevel::Error,
                ..line.clone()
            },
            now,
        );
        log.event("paused", None);
        let snap = || log.snapshot(StrategyState::Paused, u64::MAX, 0);
        let first = snap();
        assert_eq!(first.dropped, 900);
        assert_eq!(first.rows.len(), 103);
        assert_eq!(first.rows[100].line.msg, "log_rate_limited");
        assert_eq!(first.rows[101].line.level, LogLevel::Error);
        assert_eq!(first.rows[102].line.msg, "paused");
        for _ in 0..51 {
            log.strategy(line.clone(), now + Duration::from_secs(1));
        }
        assert_eq!(snap().dropped, 901);
        log.strategy(line, now + Duration::from_secs(5));
        let next = snap();
        assert_eq!(next.rows[153].line.fields["suppressed"], 900);
        for _ in 0..550 {
            log.event("running", None)
        }
        let end = snap();
        assert_eq!(end.rows.len(), 512);
        assert!(end.evicted > 0);
        assert!(end.rows.windows(2).all(|w| w[0].seq < w[1].seq));
    }
}
