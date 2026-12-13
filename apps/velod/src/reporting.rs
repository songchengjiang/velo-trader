use std::{
    collections::VecDeque,
    io::{self, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread,
    time::{Duration, Instant},
};

#[cfg(test)]
use std::path::Path;

use serde::Serialize;
use tokio::sync::oneshot;
use velo_command::{
    data_dir::{close_batch_journal_path, open_private_read_write},
    protocol::{Environment, Reply},
};
use velod::ServiceStatus;

const LOG_CAPACITY: usize = 128;
#[cfg(test)]
pub const TEST_LOG_CAPACITY: usize = LOG_CAPACITY;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
const DEFAULT_CLOSE_BATCH_PERSIST_MAX_WAIT: Duration = Duration::from_secs(3);
const CLOSE_BATCH_JOURNAL_QUEUE_CAPACITY: usize = 32;
const CLOSE_BATCH_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(10);
const DEFAULT_CLOSE_BATCH_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

pub enum Report {
    Command(Box<Reply>),
    Replay(serde_json::Value),
    Event(serde_json::Value),
}

struct CloseBatchWriteJob {
    path: PathBuf,
    line: Vec<u8>,
    deadline: Instant,
    reply: oneshot::Sender<io::Result<()>>,
}

#[cfg(test)]
pub type CloseBatchWriteHook = Arc<dyn Fn(&Path) + Send + Sync>;

struct CloseBatchQueueState {
    queue: VecDeque<CloseBatchWriteJob>,
    shutting_down: bool,
    worker_spawned: bool,
    worker_exited: bool,
    #[cfg(test)]
    write_hook: Option<CloseBatchWriteHook>,
}

/// Dedicated single-thread OS writer for durable `CloseBatch` JSONL persistence.
///
/// Completely decoupled from Tokio's `spawn_blocking` pool so slow or hung storage I/O
/// never blocks the single-threaded trading/IPC `LocalSet` AND never blocks `drop(runtime)`
/// during `velod` shutdown/exit.
pub struct CloseBatchJournalWriter {
    state: Mutex<CloseBatchQueueState>,
    available: Condvar,
    exited: Condvar,
    shutdown_timeout: Mutex<Duration>,
}

impl CloseBatchJournalWriter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(CloseBatchQueueState {
                queue: VecDeque::new(),
                shutting_down: false,
                worker_spawned: false,
                worker_exited: false,
                #[cfg(test)]
                write_hook: None,
            }),
            available: Condvar::new(),
            exited: Condvar::new(),
            shutdown_timeout: Mutex::new(DEFAULT_CLOSE_BATCH_SHUTDOWN_TIMEOUT),
        })
    }

    /// Non-blocking enqueue from the `LocalSet`, bounded asynchronously by `budget`.
    /// Rejects immediately if `budget` is zero, queue is full, or writer is shutting down.
    pub async fn persist(
        self: &Arc<Self>,
        path: PathBuf,
        line: Vec<u8>,
        budget: Duration,
    ) -> io::Result<PathBuf> {
        if budget.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "close batch durable persistence budget exhausted before write",
            ));
        }
        let deadline = Instant::now() + budget;
        let rx = self.enqueue(path.clone(), line, deadline)?;
        match tokio::time::timeout(budget, rx).await {
            Ok(Ok(Ok(()))) => Ok(path),
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_)) => Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "close batch journal writer stopped before confirming write",
            )),
            Err(_) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "close batch durable persistence timed out after {}ms",
                    budget.as_millis()
                ),
            )),
        }
    }

    pub fn enqueue(
        self: &Arc<Self>,
        path: PathBuf,
        line: Vec<u8>,
        deadline: Instant,
    ) -> io::Result<oneshot::Receiver<io::Result<()>>> {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "close batch durable persistence deadline already expired",
            ));
        }

        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.shutting_down {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "close batch journal writer is shutting down",
            ));
        }
        if state.queue.len() >= CLOSE_BATCH_JOURNAL_QUEUE_CAPACITY {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "close batch journal write queue is full",
            ));
        }
        if !state.worker_spawned {
            let worker = Arc::clone(self);
            thread::Builder::new()
                .name("velod-close-journal".into())
                .spawn(move || worker.run_worker())?;
            state.worker_spawned = true;
        }

        let (tx, rx) = oneshot::channel();
        state.queue.push_back(CloseBatchWriteJob {
            path,
            line,
            deadline,
            reply: tx,
        });
        self.available.notify_one();
        Ok(rx)
    }

    /// Signals shutdown, immediately rejects all unstarted queued jobs, and waits AT MOST
    /// `timeout` for any in-flight write to complete before returning/detaching cleanly.
    /// Returns `true` if the worker exited cleanly (or was never spawned), `false` if detached.
    pub fn shutdown_bounded(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.shutting_down = true;
        while let Some(pending) = state.queue.pop_front() {
            let _ = pending.reply.send(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "close batch journal writer shutting down",
            )));
        }
        self.available.notify_all();
        if !state.worker_spawned {
            return true;
        }
        while !state.worker_exited {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (next_state, wait_result) = self
                .exited
                .wait_timeout(state, deadline - now)
                .unwrap_or_else(|p| p.into_inner());
            state = next_state;
            if wait_result.timed_out() && !state.worker_exited {
                return false;
            }
        }
        true
    }

    pub fn shutdown_default(&self) -> bool {
        let timeout = *self
            .shutdown_timeout
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        self.shutdown_bounded(timeout)
    }

    #[cfg(test)]
    pub fn set_shutdown_timeout(&self, timeout: Duration) {
        *self
            .shutdown_timeout
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = timeout;
    }

    #[cfg(test)]
    pub fn set_write_hook(&self, hook: CloseBatchWriteHook) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.write_hook = Some(hook);
    }

    fn is_shutting_down(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .shutting_down
    }

    fn run_worker(self: Arc<Self>) {
        loop {
            #[cfg(test)]
            let (job, write_hook) = {
                let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                loop {
                    if state.shutting_down {
                        while let Some(pending) = state.queue.pop_front() {
                            let _ = pending.reply.send(Err(io::Error::new(
                                io::ErrorKind::BrokenPipe,
                                "close batch journal writer shutting down before write started",
                            )));
                        }
                        state.worker_exited = true;
                        self.exited.notify_all();
                        return;
                    }
                    if let Some(job) = state.queue.pop_front() {
                        if Instant::now() >= job.deadline || job.reply.is_closed() {
                            let _ = job.reply.send(Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "close batch durable persistence deadline expired before write started",
                            )));
                            continue;
                        }
                        break (job, state.write_hook.clone());
                    }
                    state = self
                        .available
                        .wait(state)
                        .unwrap_or_else(|p| p.into_inner());
                }
            };
            #[cfg(not(test))]
            let job = {
                let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                loop {
                    if state.shutting_down {
                        while let Some(pending) = state.queue.pop_front() {
                            let _ = pending.reply.send(Err(io::Error::new(
                                io::ErrorKind::BrokenPipe,
                                "close batch journal writer shutting down before write started",
                            )));
                        }
                        state.worker_exited = true;
                        self.exited.notify_all();
                        return;
                    }
                    if let Some(job) = state.queue.pop_front() {
                        if Instant::now() >= job.deadline || job.reply.is_closed() {
                            let _ = job.reply.send(Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "close batch durable persistence deadline expired before write started",
                            )));
                            continue;
                        }
                        break job;
                    }
                    state = self
                        .available
                        .wait(state)
                        .unwrap_or_else(|p| p.into_inner());
                }
            };

            #[cfg(test)]
            let result = self.execute_job(&job, write_hook.as_ref());
            #[cfg(not(test))]
            let result = self.execute_job(&job);
            let _ = job.reply.send(result);
        }
    }

    fn execute_job(
        &self,
        job: &CloseBatchWriteJob,
        #[cfg(test)] write_hook: Option<&CloseBatchWriteHook>,
    ) -> io::Result<()> {
        if self.is_shutting_down() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "close batch journal writer shutting down before open",
            ));
        }
        if Instant::now() >= job.deadline || job.reply.is_closed() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "close batch durable persistence deadline expired before open",
            ));
        }

        let mut file = open_private_read_write(&job.path)?;
        loop {
            match file.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) => {
                    if self.is_shutting_down() {
                        return Err(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "close batch journal writer shutting down while waiting for file lock",
                        ));
                    }
                    let now = Instant::now();
                    if now >= job.deadline || job.reply.is_closed() {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "timed out waiting for exclusive lock on close batch journal",
                        ));
                    }
                    thread::sleep((job.deadline - now).min(CLOSE_BATCH_LOCK_POLL_INTERVAL));
                }
                Err(std::fs::TryLockError::Error(error)) => return Err(error),
            }
        }

        let write_result = (|| -> io::Result<()> {
            if self.is_shutting_down() {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "close batch journal writer shutting down before write",
                ));
            }
            if Instant::now() >= job.deadline || job.reply.is_closed() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "close batch durable persistence deadline expired before write",
                ));
            }

            let len = file.seek(SeekFrom::End(0))?;
            let needs_leading_newline = if len > 0 {
                file.seek(SeekFrom::End(-1))?;
                let mut last_byte = [0u8; 1];
                file.read_exact(&mut last_byte)?;
                last_byte[0] != b'\n'
            } else {
                false
            };
            file.seek(SeekFrom::End(0))?;
            if needs_leading_newline {
                let mut isolated = Vec::with_capacity(1 + job.line.len());
                isolated.push(b'\n');
                isolated.extend_from_slice(&job.line);
                file.write_all(&isolated)?;
            } else {
                file.write_all(&job.line)?;
            }
            file.flush()?;
            #[cfg(test)]
            if let Some(hook) = write_hook {
                hook(&job.path);
            }
            file.sync_data()?;
            Ok(())
        })();
        let _ = file.unlock();
        write_result
    }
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
    journal_writer: Arc<CloseBatchJournalWriter>,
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

    pub fn close_batch_journal_writer(&self) -> &Arc<CloseBatchJournalWriter> {
        &self.journal_writer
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
    pub fn with_close_batch_shutdown_timeout(self, timeout: Duration) -> Self {
        self.journal_writer.set_shutdown_timeout(timeout);
        self
    }

    #[cfg(test)]
    pub fn with_close_batch_write_hook(self, hook: CloseBatchWriteHook) -> Self {
        self.journal_writer.set_write_hook(hook);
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
                journal_writer: CloseBatchJournalWriter::new(),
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
    reports: Option<Reports>,
    journal_writer: Arc<CloseBatchJournalWriter>,
    journal_shutdown_called: bool,
    finished: Receiver<io::Result<()>>,
}

impl Reporter {
    pub fn start() -> io::Result<Self> {
        let (queue, pending) = mpsc::sync_channel(LOG_CAPACITY);
        let (done, finished) = mpsc::channel();
        let state = Arc::new(State::default());
        let journal_writer = CloseBatchJournalWriter::new();
        let worker_state = Arc::clone(&state);
        thread::Builder::new()
            .name("velod-output".into())
            .spawn(move || {
                let _ = done.send(drain(pending, &worker_state));
            })?;
        Ok(Self {
            reports: Some(Reports {
                queue,
                state,
                journal_writer: Arc::clone(&journal_writer),
                close_batch_journal_override: None,
                close_batch_persist_timeout_override: None,
            }),
            journal_writer,
            journal_shutdown_called: false,
            finished,
        })
    }

    pub fn sender(&self) -> Reports {
        self.reports
            .as_ref()
            .expect("Reporter::sender called after finish")
            .clone()
    }

    pub fn finish(mut self, stopped: bool) -> io::Result<()> {
        self.journal_shutdown_called = true;
        let _ = self.journal_writer.shutdown_default();
        if let Some(reports) = self.reports.take() {
            reports.state.stopped.store(stopped, Ordering::Release);
            drop(reports);
        }
        match self.finished.recv_timeout(DRAIN_TIMEOUT) {
            Ok(result) => result,
            Err(RecvTimeoutError::Timeout) => Ok(()),
            Err(RecvTimeoutError::Disconnected) => {
                Err(io::Error::other("Output worker stopped unexpectedly"))
            }
        }
    }
}

impl Drop for Reporter {
    fn drop(&mut self) {
        if !self.journal_shutdown_called {
            self.journal_shutdown_called = true;
            let _ = self.journal_writer.shutdown_default();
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
