// SPDX-License-Identifier: LGPL-3.0-or-later
//! One V8 isolate per strategy. The engine never joins or blocks on this thread.
use std::time::Duration;
const HOST_START_TIMEOUT: Duration = Duration::from_secs(4);
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);
const QUERY_BUDGET: Duration = Duration::from_secs(5);
use crate::{RuntimeGuardConfig, SharedChannel, StrategyHostChannel, TsStrategyCore, read_source};
use serde_json::Value;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    error::Error,
    io,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    time::Instant,
};
use tokio::sync::{Semaphore, mpsc as output, oneshot};
use velo_command::strategy::{
    StrategyIndicatorSubscriptions, StrategyMarketCallbacks, StrategyParamSpec, StrategyQueryResult,
};
use velo_strategy_step::{
    StepReply, StepRequest, StepStamp as Stamp, StrategyQuery, StrategyStepEnvelope,
    StrategyTradeAction,
};

const MAX_ERROR_CHARS: usize = 2048;
const MAX_STEP_BYTES: usize = 4 * 1024 * 1024;
const MAX_LOG_LINES: usize = 1024;
const MAX_STRATEGIES: usize = 32;
static SLOTS: OnceLock<Arc<Semaphore>> = OnceLock::new();

type Queued = (Instant, StrategyStepEnvelope<StepRequest>);
struct Response {
    deadline: Option<Instant>,
    stamp: Stamp,
    reply: StepReply,
}
type QueryResponse = (Stamp, u32, StrategyQueryResult);

// Dropping the startup future must also interrupt a worker still evaluating
// module code. Keep the guard separate so callers can move the exit receiver.
struct CancelOnDrop(Arc<AtomicBool>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub struct ThreadIsolatedDriver {
    stop: CancelOnDrop,
    query_deadline: Option<Instant>,
    param_version: u64,
    input: Option<SyncSender<Queued>>,
    query: Option<SyncSender<QueryResponse>>,
    output: output::Receiver<Response>,
    pub exit: oneshot::Receiver<Result<(), String>>,
    stamp: Stamp,
}
impl ThreadIsolatedDriver {
    pub fn cancel(&mut self) {
        self.stop.0.store(true, Ordering::Release);
        self.input.take();
        self.query.take();
        self.output.close();
    }
    pub fn send(&mut self, request: StepRequest, generation: u64, version: u64) -> io::Result<()> {
        if self.stop.0.load(Ordering::Acquire) {
            return Err(closed());
        }
        if let StepRequest::QueryResult { id, result } = request {
            return self
                .query
                .as_ref()
                .ok_or_else(closed)?
                .try_send((self.stamp, id, result))
                .map_err(|_| closed());
        }
        let mut stamp = self.next_stamp(generation, version, 0)?;
        match &request {
            StepRequest::Start { session, .. } => stamp.run_id = session.session_id,
            StepRequest::StepBatch(batch) => {
                stamp.ts_ns = batch.event_time_ns().unwrap_or_default()
            }
            _ => {}
        }
        self.submit(StrategyStepEnvelope { stamp, request })
    }
    pub fn next_stamp(&self, generation: u64, state_version: u64, ts_ns: u64) -> io::Result<Stamp> {
        Ok(Stamp {
            run_id: self.stamp.run_id,
            generation,
            seq: self.stamp.seq.checked_add(1).ok_or_else(closed)?,
            ts_ns,
            state_version,
            param_version: self.param_version,
        })
    }
    pub fn submit(&mut self, frame: StrategyStepEnvelope<StepRequest>) -> io::Result<()> {
        if self.stop.0.load(Ordering::Acquire)
            || !frame.stamp.follows(self.stamp)
            || frame.stamp.param_version != self.param_version
        {
            return Err(io::Error::other("Stale strategy frame"));
        }
        let stamp = frame.stamp;
        self.input
            .as_ref()
            .ok_or_else(closed)?
            .try_send((Instant::now(), frame))
            .map_err(|_| io::Error::other("Strategy input full or disconnected"))?;
        self.stamp = stamp;
        Ok(())
    }
    pub fn version(&self) -> u64 {
        self.stamp.state_version
    }
    pub fn query_time_remaining(&self) -> Duration {
        self.query_deadline.map_or(Duration::ZERO, |at| {
            at.saturating_duration_since(Instant::now())
        })
    }
    pub async fn receive(&mut self) -> io::Result<StepReply> {
        let Response {
            stamp,
            reply,
            deadline,
        } = self.output.recv().await.ok_or_else(closed)?;
        if stamp != self.stamp {
            return Err(io::Error::other("Stale strategy response"));
        }
        self.query_deadline = deadline;
        if let StepReply::ParamsUpdated { version, .. } = &reply {
            self.param_version = *version;
        }
        Ok(reply)
    }
}
fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "Strategy thread exited")
}

pub struct ReadyStrategy {
    pub driver: ThreadIsolatedDriver,
    pub callbacks: StrategyMarketCallbacks,
    pub indicators: StrategyIndicatorSubscriptions,
    pub execution_callbacks: bool,
    pub param_schema: BTreeMap<String, StrategyParamSpec>,
    pub initial_params: BTreeMap<String, Value>,
}

pub async fn spawn_strategy(
    source: &Path,
    sourcemap: Option<&Path>,
    pending_limit: usize,
) -> io::Result<ReadyStrategy> {
    spawn_strategy_for_run(
        source,
        sourcemap,
        pending_limit,
        "standalone",
        Arc::default(),
    )
    .await
}

/// The supervisor can interrupt V8 even while the host is waiting on a reply.
pub async fn spawn_strategy_for_run(
    source: &Path,
    sourcemap: Option<&Path>,
    pending_limit: usize,
    run_id: &str,
    stop_flag: Arc<AtomicBool>,
) -> io::Result<ReadyStrategy> {
    spawn_logged_strategy(
        source,
        sourcemap,
        pending_limit,
        run_id,
        stop_flag,
        RuntimeGuardConfig::default(),
    )
    .await
}

pub async fn spawn_logged_strategy(
    source: &Path,
    sourcemap: Option<&Path>,
    pending_limit: usize,
    run_id: &str,
    stop_flag: Arc<AtomicBool>,
    config: RuntimeGuardConfig,
) -> io::Result<ReadyStrategy> {
    let permit = SLOTS
        .get_or_init(|| Arc::new(Semaphore::new(MAX_STRATEGIES)))
        .clone()
        .try_acquire_owned()
        .map_err(|_| io::Error::other("Strategy thread limit reached"))?;
    let (input, requests) = mpsc::sync_channel(4096);
    let (query, answers) = mpsc::sync_channel(1);
    let (replies, output) = output::channel(1024);
    let (done, exit) = oneshot::channel();
    let path = source.to_owned();
    let dir = sourcemap.map(Path::to_owned);
    let stop = CancelOnDrop(stop_flag.clone());
    crate::init_platform();
    std::thread::Builder::new()
        .name(format!("velo-strat-{run_id}"))
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let _permit = permit;
            let channel = Rc::new(RefCell::new(ThreadChannel {
                requests,
                answers,
                replies,
                pending_limit,
                pending_trades: vec![],
                bytes: Default::default(),
                next_id: 0,
                stamp: Stamp::default(),
            }));
            let result = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .map_err(|e| e.to_string())
                .and_then(|rt| {
                    rt.block_on(run_loop(channel, path, dir, stop_flag, config))
                        .map_err(|e| e.to_string())
                });
            let _ = done.send(result);
        })?;
    let mut driver = ThreadIsolatedDriver {
        query_deadline: None,
        param_version: 1,
        stop,
        input: Some(input),
        query: Some(query),
        output,
        exit,
        stamp: Stamp::default(),
    };
    match tokio::time::timeout(HOST_START_TIMEOUT, driver.receive())
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "Strategy thread startup timed out")
        })?? {
        StepReply::Ready {
            callbacks,
            indicators,
            execution_callbacks,
            param_schema,
            initial_params,
        } => Ok(ReadyStrategy {
            driver,
            callbacks,
            indicators,
            execution_callbacks,
            param_schema,
            initial_params,
        }),
        StepReply::Failed { message } => Err(io::Error::other(message)),
        _ => Err(io::Error::other("Invalid initialization reply")),
    }
}

struct ThreadChannel {
    requests: Receiver<Queued>,
    answers: Receiver<QueryResponse>,
    replies: output::Sender<Response>,
    pending_limit: usize,
    pending_trades: Vec<StrategyTradeAction>,
    bytes: crate::channel::ActionBudget,
    next_id: u32,
    stamp: Stamp,
}
impl ThreadChannel {
    fn receive(&mut self) -> io::Result<Option<StepRequest>> {
        let Ok((queued, step)) = self.requests.recv() else {
            return Ok(None);
        };
        if queued.elapsed() > CALLBACK_TIMEOUT || !step.stamp.follows(self.stamp) {
            return Err(io::Error::other("Stale or out-of-order strategy step"));
        }
        self.stamp = step.stamp;
        Ok(Some(step.request))
    }
    fn send(&self, reply: StepReply) -> io::Result<()> {
        self.send_before(reply, None)
    }
    fn send_before(&self, reply: StepReply, deadline: Option<Instant>) -> io::Result<()> {
        if let StepReply::StepDone { logs, .. } | StepReply::ParamsUpdated { logs, .. } = &reply
            && (logs.len() > MAX_LOG_LINES
                || logs.iter().map(String::len).sum::<usize>() > MAX_STEP_BYTES)
        {
            return Err(io::Error::other("Strategy log limit exceeded"));
        }
        self.replies
            .try_send(Response {
                deadline,
                stamp: self.stamp,
                reply,
            })
            .map_err(|_| io::Error::other("Strategy output full or closed"))
    }
    fn take_pending_trades(&mut self) -> Vec<StrategyTradeAction> {
        self.bytes.reset();
        std::mem::take(&mut self.pending_trades)
    }
}
impl StrategyHostChannel for ThreadChannel {
    fn charge_action(&mut self, bytes: usize) -> io::Result<()> {
        self.bytes.charge(bytes)
    }
    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
        self.next_id = self.next_id.checked_add(1).ok_or_else(closed)?;
        let id = self.next_id;
        let deadline = Instant::now() + QUERY_BUDGET;
        self.send_before(StepReply::Query { id, query }, Some(deadline))?;
        match self
            .answers
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        {
            Ok((stamp, reply_id, result)) if stamp == self.stamp && id == reply_id => Ok(result),
            Err(mpsc::RecvTimeoutError::Timeout) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Strategy query timed out",
            )),
            _ => Err(closed()),
        }
    }
    fn push_trade(&mut self, action: StrategyTradeAction) -> io::Result<()> {
        if self.pending_trades.len() >= self.pending_limit {
            return Err(io::Error::other("Strategy pending trade limit exceeded"));
        }
        self.pending_trades.push(action);
        Ok(())
    }
}
async fn run_loop(
    connection: Rc<RefCell<ThreadChannel>>,
    path: PathBuf,
    sourcemap: Option<PathBuf>,
    stop_flag: Arc<AtomicBool>,
    config: RuntimeGuardConfig,
) -> Result<(), Box<dyn Error>> {
    let channel: SharedChannel = connection.clone();
    let initialized = async {
        let source = read_source(&path)?;
        TsStrategyCore::new_with_guard(
            &path,
            &source,
            Some(channel),
            sourcemap,
            Some(config.with_stop_flag(stop_flag.clone())),
        )
        .await
    };
    let (mut runtime, callbacks, indicators) = match initialized.await {
        Ok(p) => p,
        Err(msg) => {
            connection.borrow_mut().send(failure(msg))?;
            return Ok(());
        }
    };
    connection.borrow_mut().send(StepReply::Ready {
        callbacks,
        indicators,
        execution_callbacks: runtime.execution_callbacks,
        param_schema: runtime.param_schema().clone(),
        initial_params: runtime.params().clone(),
    })?;

    let (mut bound, mut stopping, mut warming_up) =
        (None::<velo_strategy_step::Session>, false, false);
    let mut last_warmed: Vec<String> = Vec::new();
    let track_warmed = runtime.has_indicator_deps();
    loop {
        let Some(request) = connection.borrow_mut().receive()? else {
            break;
        };
        if stop_flag.load(Ordering::Acquire) {
            break;
        }
        let finished = matches!(request, StepRequest::FinishStop);
        let has_inst = |id: &_| {
            bound
                .as_ref()
                .is_some_and(|s| s.instrument_table.contains(id))
        };
        let (reply, recoverable_error) = match request {
            StepRequest::UpdateParams {
                updates,
                expected_version,
            } if !stopping => match runtime.update_params(updates, expected_version).await {
                Ok((version, params, logs)) => {
                    let _ = connection.borrow_mut().take_pending_trades();
                    (
                        StepReply::ParamsUpdated {
                            version,
                            params,
                            logs,
                        },
                        false,
                    )
                }
                Err(msg) => {
                    let _ = connection.borrow_mut().take_pending_trades();
                    (
                        failure(msg),
                        !runtime.is_oom() && runtime.guard_fault().is_none(),
                    )
                }
            },
            other => {
                let maybe_updates_warmed = track_warmed
                    && matches!(
                        other,
                        StepRequest::Start { .. }
                            | StepRequest::Warmup(_)
                            | StepRequest::StepBatch(_)
                    );
                let mut result = match other {
                    StepRequest::FinishStop if stopping => Ok(Vec::new()),
                    _ if stopping => {
                        Err("Unexpected request while the strategy is stopping".to_owned())
                    }
                    StepRequest::Start {
                        session,
                        market,
                        bar_type,
                        indicator_bars,
                        bar_type_table,
                        initial_params,
                    } if bound.is_none() => {
                        runtime.bind_market(&session, *market)?;
                        bound = Some(session.clone());
                        runtime
                            .start_session(
                                session,
                                bar_type,
                                indicator_bars,
                                bar_type_table,
                                initial_params,
                            )
                            .await
                    }
                    StepRequest::Warmup(enabled) if bound.is_some() && enabled != warming_up => {
                        warming_up = enabled;
                        Ok(Vec::new())
                    }
                    StepRequest::StepBatch(batch) if bound.is_some() => {
                        // Quote/trade/book/bar subscriptions are checked in
                        // process_market_frame. Check the other event types here.
                        if batch
                            .execution_events
                            .iter()
                            .all(|e| has_inst(&e.owner().1))
                            && batch
                                .mark_funding
                                .iter()
                                .all(|e| has_inst(&e.instrument_id))
                            && batch
                                .book_snapshots
                                .iter()
                                .all(|s| has_inst(&s.instrument_id))
                            && batch.gaps.iter().all(|(id, _)| has_inst(id))
                        {
                            runtime.process_step_batch(&batch, warming_up).await
                        } else {
                            Err("Unbound instrument in strategy frame".to_owned())
                        }
                    }
                    StepRequest::Stop if bound.is_some() => {
                        stopping = true;
                        runtime.invoke("on_stop", None).await
                    }
                    _ => Err("Unexpected strategy lifecycle request".to_owned()),
                };
                if maybe_updates_warmed && result.is_ok() {
                    let next = runtime.warmed_indicators().await;
                    if let Some(fault) = runtime.guard_fault() {
                        result = Err(fault.message().to_owned());
                    } else if next != last_warmed {
                        last_warmed = next.clone();
                        connection.borrow_mut().send(StepReply::Warmed(next))?;
                    }
                }
                let trades = connection.borrow_mut().take_pending_trades();
                (
                    match result {
                        Ok(logs) => StepReply::StepDone { trades, logs },
                        Err(m) => failure(m),
                    },
                    false,
                )
            }
        };
        let fatal = matches!(reply, StepReply::Failed { .. }) && !recoverable_error;
        connection.borrow_mut().send(reply)?;
        if finished || fatal {
            break;
        }
    }
    Ok(())
}

fn failure(message: String) -> StepReply {
    StepReply::Failed {
        message: message.chars().take(MAX_ERROR_CHARS).collect(),
    }
}
