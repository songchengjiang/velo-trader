//! One V8 isolate per strategy. The engine never joins or blocks on this thread.
use super::{CALLBACK_TIMEOUT, HOST_START_TIMEOUT, QUERY_BUDGET};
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
        mpsc::{self, Receiver, SyncSender},
    },
    time::Instant,
};
use tokio::sync::{Semaphore, mpsc as output, oneshot};
use velo_command::{
    strategy::{
        StrategyIndicatorSubscriptions, StrategyMarketCallbacks, StrategyParamSpec, StrategyQuery,
        StrategyQueryResult,
    },
    strategy_wire::{WireReply, WireRequest, WireTradeAction},
};
use velo_ts_runtime::{
    MarketEvent, RuntimeGuardConfig, SharedChannel, StrategyHostChannel, StrategyRuntime,
    read_source,
};

const MAX_ERROR_CHARS: usize = 2048;
const MAX_STEP_BYTES: usize = 4 * 1024 * 1024;
const MAX_LOG_LINES: usize = 1024;
const MAX_STRATEGIES: usize = 32;
static SLOTS: OnceLock<Arc<Semaphore>> = OnceLock::new();

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Stamp {
    generation: u64,
    seq: u64,
    state_version: u64,
}
struct StrategyStepEnvelope {
    stamp: Stamp,
    queued: Instant,
    request: WireRequest,
}
struct Response {
    stamp: Stamp,
    reply: WireReply,
}
type QueryResponse = (Stamp, u32, StrategyQueryResult);

pub(super) struct ThreadIsolatedDriver {
    input: Option<SyncSender<StrategyStepEnvelope>>,
    query: Option<SyncSender<QueryResponse>>,
    output: output::Receiver<Response>,
    pub(super) exit: oneshot::Receiver<Result<(), String>>,
    stamp: Stamp,
}
impl ThreadIsolatedDriver {
    pub(super) fn cancel(&mut self) {
        self.input.take();
        self.query.take();
        self.output.close();
    }
    pub(super) fn send(
        &mut self,
        request: WireRequest,
        generation: u64,
        version: u64,
    ) -> io::Result<()> {
        if let WireRequest::QueryResult { id, result } = request {
            return self
                .query
                .as_ref()
                .ok_or_else(closed)?
                .try_send((self.stamp, id, result))
                .map_err(|_| closed());
        }
        self.stamp = Stamp {
            generation,
            seq: self.stamp.seq.checked_add(1).ok_or_else(closed)?,
            state_version: version,
        };
        self.input
            .as_ref()
            .ok_or_else(closed)?
            .try_send(StrategyStepEnvelope {
                stamp: self.stamp,
                queued: Instant::now(),
                request,
            })
            .map_err(|_| io::Error::other("Strategy input full or disconnected"))
    }
    pub(super) fn version(&self) -> u64 {
        self.stamp.state_version
    }
    pub(super) async fn receive(&mut self) -> io::Result<WireReply> {
        let Response { stamp, reply } = self.output.recv().await.ok_or_else(closed)?;
        if stamp != self.stamp {
            return Err(io::Error::other("Stale strategy response"));
        }
        Ok(reply)
    }
}
fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "Strategy thread exited")
}

pub(super) struct ReadyStrategy {
    pub(super) driver: ThreadIsolatedDriver,
    pub(super) callbacks: StrategyMarketCallbacks,
    pub(super) indicators: StrategyIndicatorSubscriptions,
    pub(super) execution_callbacks: bool,
    pub(super) param_schema: BTreeMap<String, StrategyParamSpec>,
    pub(super) initial_params: BTreeMap<String, Value>,
}

pub(super) async fn spawn_strategy(
    source: &Path,
    indicators: Option<&Path>,
    pending_limit: usize,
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
    let dir = indicators.map(Path::to_owned);
    velo_ts_runtime::init_platform();
    std::thread::Builder::new()
        .name("velo-strategy".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let _permit = permit;
            let channel = Rc::new(RefCell::new(ThreadChannel {
                requests,
                answers,
                replies,
                pending_limit,
                pending_trades: vec![],
                next_id: 0,
                stamp: Stamp::default(),
            }));
            let result = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .map_err(|e| e.to_string())
                .and_then(|rt| {
                    rt.block_on(run_loop(channel, path, dir))
                        .map_err(|e| e.to_string())
                });
            let _ = done.send(result);
        })?;
    let mut driver = ThreadIsolatedDriver {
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
        WireReply::Ready {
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
        WireReply::Failed { message } => Err(io::Error::other(message)),
        _ => Err(io::Error::other("Invalid initialization reply")),
    }
}

struct ThreadChannel {
    requests: Receiver<StrategyStepEnvelope>,
    answers: Receiver<QueryResponse>,
    replies: output::Sender<Response>,
    pending_limit: usize,
    pending_trades: Vec<WireTradeAction>,
    next_id: u32,
    stamp: Stamp,
}
impl ThreadChannel {
    fn receive(&mut self) -> io::Result<Option<WireRequest>> {
        let Ok(step) = self.requests.recv() else {
            return Ok(None);
        };
        if step.queued.elapsed() > CALLBACK_TIMEOUT
            || step.stamp.seq != self.stamp.seq + 1
            || (self.stamp.seq != 0 && step.stamp.generation != self.stamp.generation)
        {
            return Err(io::Error::other("Stale or out-of-order strategy step"));
        }
        self.stamp = step.stamp;
        Ok(Some(step.request))
    }
    fn send(&self, reply: WireReply) -> io::Result<()> {
        if let WireReply::StepDone { logs, .. } | WireReply::ParamsUpdated { logs, .. } = &reply
            && (logs.len() > MAX_LOG_LINES
                || logs.iter().map(String::len).sum::<usize>() > MAX_STEP_BYTES)
        {
            return Err(io::Error::other("Strategy log limit exceeded"));
        }
        self.replies
            .try_send(Response {
                stamp: self.stamp,
                reply,
            })
            .map_err(|_| io::Error::other("Strategy output full or closed"))
    }
    fn take_pending_trades(&mut self) -> Vec<WireTradeAction> {
        std::mem::take(&mut self.pending_trades)
    }
}
impl StrategyHostChannel for ThreadChannel {
    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
        self.next_id = self.next_id.checked_add(1).ok_or_else(closed)?;
        let id = self.next_id;
        let deadline = Instant::now() + QUERY_BUDGET;
        self.send(WireReply::Query { id, query })?;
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
    fn push_trade(&mut self, action: WireTradeAction) -> io::Result<()> {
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
    indicator_dir: Option<PathBuf>,
) -> Result<(), Box<dyn Error>> {
    let channel: SharedChannel = connection.clone();
    let initialized = async {
        let source = read_source(&path)?;
        StrategyRuntime::new_with_guard(
            &path,
            &source,
            Some(channel),
            indicator_dir,
            Some(RuntimeGuardConfig::default()),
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
    connection.borrow_mut().send(WireReply::Ready {
        callbacks,
        indicators,
        execution_callbacks: runtime.execution_callbacks,
        param_schema: runtime.param_schema().clone(),
        initial_params: runtime.params().clone(),
    })?;

    let (mut bound, mut stopping, mut warming_up) =
        (None::<velo_command::strategy_wire::Session>, false, false);
    let mut last_warmed: Vec<String> = Vec::new();
    let track_warmed = runtime.has_indicator_deps();
    loop {
        let Some(request) = connection.borrow_mut().receive()? else {
            break;
        };
        let finished = matches!(request, WireRequest::FinishStop);
        let has_inst = |id: &_| {
            bound
                .as_ref()
                .is_some_and(|s| s.instrument_table.contains(id))
        };
        let (reply, recoverable_error) = match request {
            WireRequest::UpdateParams {
                updates,
                expected_version,
            } if !stopping => match runtime.update_params(updates, expected_version).await {
                Ok((version, params, logs)) => {
                    let _ = connection.borrow_mut().take_pending_trades();
                    (
                        WireReply::ParamsUpdated {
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
                        WireRequest::Start { .. }
                            | WireRequest::Warmup(_)
                            | WireRequest::StepBatch(_)
                            | WireRequest::InputGap { .. }
                            | WireRequest::Quote(_)
                            | WireRequest::TradeTick(_)
                            | WireRequest::BookDeltas(_)
                            | WireRequest::Bar(_)
                    );
                let result = match other {
                    WireRequest::InputGap {
                        instrument_id,
                        source,
                    } if bound.is_some() => runtime.invalidate(instrument_id, source).await,
                    WireRequest::FinishStop if stopping => Ok(Vec::new()),
                    _ if stopping => {
                        Err("Unexpected request while the strategy is stopping".to_owned())
                    }
                    WireRequest::Start {
                        session,
                        bar_type,
                        indicator_bars,
                        bar_type_table,
                        initial_params,
                    } if bound.is_none() => {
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
                    WireRequest::Warmup(enabled) if bound.is_some() && enabled != warming_up => {
                        warming_up = enabled;
                        Ok(Vec::new())
                    }
                    WireRequest::StepBatch(batch) if bound.is_some() => {
                        runtime.process_step_batch(&batch, warming_up).await
                    }
                    WireRequest::TimerTick(now_ms) if bound.is_some() => {
                        runtime.invoke_timer(now_ms).await
                    }
                    WireRequest::MarkFunding(ev) if has_inst(&ev.instrument_id) => {
                        runtime.invoke_mark_funding(&ev).await
                    }
                    WireRequest::BookSnapshot(snap) if has_inst(&snap.instrument_id) => {
                        runtime.update_book_snapshot(snap);
                        Ok(Vec::new())
                    }
                    WireRequest::Quote(q) if has_inst(&q.instrument_id) => {
                        runtime
                            .process_market(MarketEvent::Quote(&q), warming_up)
                            .await
                    }
                    WireRequest::TradeTick(t) if has_inst(&t.instrument_id) => {
                        runtime
                            .process_market(MarketEvent::Trade(&t), warming_up)
                            .await
                    }
                    WireRequest::BookDeltas(d) if has_inst(&d.instrument_id) => {
                        runtime
                            .process_market(MarketEvent::BookDeltas(&d), warming_up)
                            .await
                    }
                    WireRequest::Bar(b) if has_inst(&b.instrument_id()) => {
                        runtime
                            .process_market(MarketEvent::Bar(&b), warming_up)
                            .await
                    }
                    WireRequest::Execution(ev) if has_inst(&ev.owner().1) => {
                        runtime.invoke_execution(&ev).await
                    }
                    WireRequest::Execution(_) => {
                        Err("Execution event does not match the strategy's instrument".to_owned())
                    }
                    WireRequest::Quote(_)
                    | WireRequest::TradeTick(_)
                    | WireRequest::BookDeltas(_)
                    | WireRequest::Bar(_)
                    | WireRequest::MarkFunding(_)
                    | WireRequest::BookSnapshot(_) => {
                        Err("Market event does not match the strategy's instrument".to_owned())
                    }
                    WireRequest::Stop if bound.is_some() => {
                        stopping = true;
                        runtime.invoke("on_stop", None).await
                    }
                    _ => Err("Unexpected strategy lifecycle request".to_owned()),
                };
                if maybe_updates_warmed && result.is_ok() {
                    let next = runtime.warmed_indicators().await;
                    if next != last_warmed {
                        last_warmed = next.clone();
                        connection.borrow_mut().send(WireReply::Warmed(next))?;
                    }
                }
                let trades = connection.borrow_mut().take_pending_trades();
                (
                    match result {
                        Ok(logs) => WireReply::StepDone { trades, logs },
                        Err(m) => failure(m),
                    },
                    false,
                )
            }
        };
        let fatal = matches!(reply, WireReply::Failed { .. }) && !recoverable_error;
        connection.borrow_mut().send(reply)?;
        if finished || fatal {
            break;
        }
    }
    Ok(())
}

fn failure(message: String) -> WireReply {
    WireReply::Failed {
        message: message.chars().take(MAX_ERROR_CHARS).collect(),
    }
}
