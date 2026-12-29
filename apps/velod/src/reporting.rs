use std::{
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread,
    time::Duration,
};

use serde::Serialize;
use velo_command::protocol::Reply;
use velod::ServiceStatus;

const LOG_CAPACITY: usize = 128;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

pub enum Report {
    Command(Box<Reply>),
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
}

impl Reports {
    pub fn send(&self, report: Report) {
        // Log pages belong to the requesting client. Mirroring every poll into
        // daemon stdout would duplicate private data outside log retention.
        if let Report::Command(reply) = &report
            && let Reply::CommandResult { result, .. } = reply.as_ref()
            && matches!(
                result.exchange,
                Some(velo_command::protocol::ExchangeResult::StrategyLogs(_))
            )
        {
            return;
        }
        if let Err(TrySendError::Full(_)) = self.queue.try_send(report) {
            self.state.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub struct Reporter {
    reports: Option<Reports>,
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
            reports: Some(Reports { queue, state }),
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

fn drain(pending: Receiver<Report>, state: &State) -> io::Result<()> {
    for message in pending {
        match message {
            Report::Command(reply) => report(&reply)?,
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
