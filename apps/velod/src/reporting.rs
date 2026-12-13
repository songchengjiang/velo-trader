use std::{
    io::{self, Write},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread,
    time::Duration,
};

use serde::Serialize;
use velo_command::{
    data_dir::close_batch_journal_path,
    protocol::{Environment, Reply},
};
use velod::ServiceStatus;

const LOG_CAPACITY: usize = 128;
#[cfg(test)]
pub const TEST_LOG_CAPACITY: usize = LOG_CAPACITY;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
const DEFAULT_CLOSE_BATCH_PERSIST_MAX_WAIT: Duration = Duration::from_secs(3);

pub enum Report {
    Command(Box<Reply>),
    Replay(serde_json::Value),
    Event(serde_json::Value),
}

#[derive(Default)]
struct State {
    dropped: AtomicUsize,
    stopped: AtomicBool,
}

#[derive(Clone)]
pub struct Reports {
    queue: SyncSender<Report>,
    state: Arc<State>,
    close_batch_journal_override: Option<PathBuf>,
    close_batch_persist_timeout_override: Option<Duration>,
}

impl Reports {
    pub fn send(&self, report: Report) {
        if let Err(TrySendError::Full(_)) = self.queue.try_send(report) {
            self.state.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn close_batch_journal_path(&self, environment: Environment) -> io::Result<PathBuf> {
        if let Some(path) = &self.close_batch_journal_override {
            return Ok(path.clone());
        }
        close_batch_journal_path(environment)
    }

    pub fn close_batch_persist_timeout(&self) -> Duration {
        self.close_batch_persist_timeout_override
            .unwrap_or(DEFAULT_CLOSE_BATCH_PERSIST_MAX_WAIT)
    }

    #[cfg(test)]
    pub fn with_close_batch_journal(mut self, path: PathBuf) -> Self {
        self.close_batch_journal_override = Some(path);
        self
    }

    #[cfg(test)]
    pub fn with_close_batch_persist_timeout(mut self, timeout: Duration) -> Self {
        self.close_batch_persist_timeout_override = Some(timeout);
        self
    }

    #[cfg(test)]
    pub fn capture_for_test_with_journal(path: PathBuf) -> (Self, Receiver<Report>) {
        let (queue, rx) = mpsc::sync_channel(LOG_CAPACITY);
        let state = Arc::new(State::default());
        (
            Self {
                queue,
                state,
                close_batch_journal_override: Some(path),
                close_batch_persist_timeout_override: None,
            },
            rx,
        )
    }

    #[cfg(test)]
    pub fn dropped_count(&self) -> usize {
        self.state.dropped.load(Ordering::Relaxed)
    }
}

pub struct Reporter {
    reports: Reports,
    finished: Receiver<io::Result<()>>,
}

impl Reporter {
    pub fn start() -> io::Result<Self> {
        let (queue, pending) = mpsc::sync_channel(LOG_CAPACITY);
        let (done, finished) = mpsc::channel();
        let state = Arc::new(State::default());
        let worker_state = Arc::clone(&state);
        thread::Builder::new()
            .name("velod-output".into())
            .spawn(move || {
                let _ = done.send(drain(pending, &worker_state));
            })?;
        Ok(Self {
            reports: Reports {
                queue,
                state,
                close_batch_journal_override: None,
                close_batch_persist_timeout_override: None,
            },
            finished,
        })
    }

    pub fn sender(&self) -> Reports {
        self.reports.clone()
    }

    pub fn finish(self, stopped: bool) -> io::Result<()> {
        self.reports.state.stopped.store(stopped, Ordering::Release);
        drop(self.reports);
        match self.finished.recv_timeout(DRAIN_TIMEOUT) {
            Ok(result) => result,
            Err(RecvTimeoutError::Timeout) => Ok(()),
            Err(RecvTimeoutError::Disconnected) => {
                Err(io::Error::other("Output worker stopped unexpectedly"))
            }
        }
    }
}

fn drain(pending: Receiver<Report>, state: &State) -> io::Result<()> {
    for message in pending {
        match message {
            Report::Command(reply) => report(&reply)?,
            Report::Replay(status) => report(&status)?,
            Report::Event(event) => report(&event)?,
        }
        report_dropped(state)?;
    }
    report_dropped(state)?;
    if state.stopped.load(Ordering::Acquire) {
        report(&ServiceStatus::ProcessStopped)?;
    }
    Ok(())
}

fn report_dropped(state: &State) -> io::Result<()> {
    let count = state.dropped.swap(0, Ordering::Relaxed);
    if count > 0 {
        report(&serde_json::json!({"event": "output_dropped", "count": count}))?;
    }
    Ok(())
}

pub fn report(message: &impl Serialize) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, message)?;
    writeln!(stdout)?;
    stdout.flush()
}
