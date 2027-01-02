use super::{CONTROL_TIMEOUT, history::HistoryWriter};
use crate::local::{LiveBackendSlot, PARAM_LEASE, ParamLease, SharedLiveState};
use nautilus_model::identifiers::{InstrumentId, StrategyId};
use serde_json::Value;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    io,
    rc::{Rc, Weak},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Notify, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout_at},
};
use velo_command::{
    manifest::BarSource,
    protocol::{CommandError, Environment},
    strategy::{
        LIVE_PENDING_TRADES, SIMULATED_PENDING_TRADES, STRATEGY_STOP_TIMEOUT, StrategyQueryResult,
        StrategyState, StrategyStatus,
    },
};
use velo_storage::run_history::{MAX_FINISHED_RUNS, RunHistory};
use velod::live_host::LiveNodeContext;

/// One observer per run, shared by callbacks, dispatch and status snapshots.
#[derive(Clone)]
pub(super) struct RunTelemetry {
    pub(super) bridge: velo_engine_core::bridge::BridgeTelemetry,
    pub(super) metrics: Arc<velo_live_core::RunMetrics>,
}
impl Default for RunTelemetry {
    fn default() -> Self {
        let metrics = Arc::new(velo_live_core::RunMetrics::default());
        Self {
            bridge: velo_engine_core::bridge::BridgeTelemetry::with_latency_sink(metrics.clone()),
            metrics,
        }
    }
}
impl std::ops::Deref for RunTelemetry {
    type Target = velo_engine_core::bridge::BridgeTelemetry;
    fn deref(&self) -> &Self::Target {
        &self.bridge
    }
}

/// Backend binding a [`VeloStrategySupervisor`] to the active trading engine.
#[derive(Clone)]
pub enum SupervisorBackend {
    Live {
        environment: Environment,
        state: SharedLiveState,
    },
    OfflinePaperFixture,
    OfflineUnavailable(Environment),
}

impl SupervisorBackend {
    pub(super) fn environment(&self) -> Environment {
        match self {
            Self::Live { environment, .. } => *environment,
            Self::OfflinePaperFixture => Environment::Paper,
            Self::OfflineUnavailable(env) => *env,
        }
    }
    pub(super) fn live_slot(&self) -> Result<LiveBackendSlot, CommandError> {
        match self {
            Self::Live { state, .. } => Ok(state.borrow().clone()),
            _ => Err(error("internal", "Expected live supervisor backend")),
        }
    }
    pub(super) fn state_version(&self) -> u64 {
        match self {
            Self::Live { state, .. } => state.borrow().ctx.state_version().load(Ordering::Acquire),
            _ => 0,
        }
    }
    pub(super) fn pending_trade_limit(&self) -> usize {
        match self.environment() {
            Environment::Mainnet | Environment::Testnet => LIVE_PENDING_TRADES,
            Environment::Backtest => unreachable!("velod only runs paper, testnet or mainnet"),
            Environment::Paper => SIMULATED_PENDING_TRADES,
        }
    }
}

#[derive(Default)]
pub(super) struct RunRegistry {
    pub(super) log_dir: Option<std::path::PathBuf>,
    pub(super) writers: Vec<std::thread::JoinHandle<()>>,
    pub(super) history: Option<HistoryWriter>,
    pub(super) entries: VecDeque<ManagedRun>,
    pub(super) stopped: VecDeque<StoppedRun>,
    pub(super) finished: VecDeque<u128>,
    // Includes starts still staging files or probing the module. Failed or
    // abandoned launches drop their strong reference without async cleanup.
    interrupts: Vec<Weak<RunInterrupt>>,
    last_started: u128,
    generation: u64,
    pub(super) closing: bool,
}

pub(super) struct RunInterrupt {
    pub(super) logs: std::cell::OnceCell<Arc<super::logs::RunLog>>,
    history: Weak<watch::Sender<RunHistory>>,
    pub(super) started: u128,
    pub(super) id: String,
    pub(super) generation: u64,
    pub(super) gate: Arc<AtomicU64>,
    pub(super) stop: Arc<AtomicBool>,
    pub(super) wake: Notify,
    emergency: Cell<bool>,
}

impl RunInterrupt {
    fn interrupt(&self) -> bool {
        let revoked = self
            .gate
            .compare_exchange(
                self.generation,
                self.generation.wrapping_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        self.stop.store(true, Ordering::Release);
        // Preserve a permit across the transition from callbacks to on_stop.
        self.wake.notify_one();
        revoked
    }

    pub(super) fn strategy_id(&self) -> StrategyId {
        StrategyId::from(format!("VELO-STRAT-{}", self.id).as_str())
    }

    pub(super) fn record_start(
        &self,
        status: &StrategyStatus,
        roles: &[(String, InstrumentId)],
        source: BarSource,
    ) {
        if let Some(history) = self.history.upgrade() {
            let bindings = roles
                .iter()
                .map(|(role, id)| (role.clone(), id.to_string()))
                .collect();
            history
                .send_modify(|h| h.start(status, self.strategy_id().to_string(), bindings, source));
        }
    }

    pub(super) fn record_status(&self, status: &StrategyStatus) {
        if !is_active(status.state)
            && let Some(log) = self.logs.get()
        {
            log.event(status.state.as_str(), status.last_error.as_deref());
        }
        if let Some(history) = self.history.upgrade() {
            history.send_modify(|h| h.update(status));
        }
    }
}

impl RunRegistry {
    pub(super) fn register(&mut self) -> Result<Rc<RunInterrupt>, CommandError> {
        if self.closing {
            return Err(error(
                "strategy_control_unavailable",
                "The service is shutting down",
            ));
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| error("strategy_clock_failed", e.to_string()))?;
        let started = now.as_nanos().max(self.last_started.saturating_add(1));
        self.last_started = started;
        self.generation = self.generation.wrapping_add(1);
        let run = Rc::new(RunInterrupt {
            logs: Default::default(),
            history: self
                .history
                .as_ref()
                .map(HistoryWriter::downgrade)
                .unwrap_or_default(),
            started,
            id: format!("{}-{started}", std::process::id()),
            generation: self.generation,
            gate: Arc::new(AtomicU64::new(self.generation)),
            stop: Arc::default(),
            wake: Notify::new(),
            emergency: Cell::new(false),
        });
        self.interrupts.retain(|weak| weak.strong_count() > 0);
        self.interrupts.push(Rc::downgrade(&run));
        Ok(run)
    }

    pub(super) fn freeze(&mut self) -> Vec<String> {
        self.interrupts
            .drain(..)
            .filter_map(|weak| {
                let run = weak.upgrade()?;
                // A scoped emergency owns cancellation only if it revoked
                // this generation first. Preserve a prior mailbox/host fault.
                run.emergency.set(run.interrupt());
                Some(run.id.clone())
            })
            .collect()
    }
    pub(super) fn record_stop(
        &mut self,
        started: u128,
        status: &StrategyStatus,
        keep_status: bool,
    ) {
        let Some(idx) = self.entries.iter().position(|r| r.started == started) else {
            return;
        };
        let run = self.entries.remove(idx).expect("found stopped run");
        self.stopped.push_back(StoppedRun {
            logs: run.logs,
            started,
            historical_status: keep_status.then(|| status.clone()),
        });
        self.record_finish(started);
    }
    pub(super) fn record_finish(&mut self, started: u128) {
        self.finished.push_back(started);
        if self.finished.len() > MAX_FINISHED_RUNS
            && let Some(oldest) = self.finished.pop_front()
        {
            self.entries.retain(|r| r.started != oldest);
            self.stopped.retain(|r| r.started != oldest);
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct RunBars {
    pub(super) decision: (velo_command::strategy_log::DecisionLogMode, u64),
    pub(super) log_level: velo_command::strategy_log::LogLevel,
    pub(super) candle: Option<String>,
    pub(super) source: Option<BarSource>,
}

pub(super) struct StoppedRun {
    pub(super) logs: Arc<super::logs::RunLog>,
    pub(super) started: u128,
    pub(super) historical_status: Option<StrategyStatus>,
}

#[derive(Default)]
pub(super) struct RunCounters {
    pub(super) quotes_processed: AtomicU64,
    pub(super) trades_processed: AtomicU64,
    pub(super) book_updates_processed: AtomicU64,
    pub(super) bars_processed: AtomicU64,
}

/// Owned by the local task. Shutdown can still fence it and finish a pending
/// stop synchronously if the task misses its deadline.
pub(super) struct RunTask {
    pub(super) run: Rc<RunInterrupt>,
    pub(super) status: watch::Sender<StrategyStatus>,
    pub(super) commands: RefCell<mpsc::Receiver<Control>>,
    pub(super) stop_replies: RefCell<Vec<ControlReply>>,
    pub(super) live: RefCell<Option<LiveNodeContext>>,
}

impl RunTask {
    // Never hold a borrow over a suspension. An outer drain deadline can
    // require synchronous access while this receive future is still pending.
    pub(super) async fn next_control(&self) -> Option<Control> {
        std::future::poll_fn(|cx| self.commands.borrow_mut().poll_recv(cx)).await
    }

    pub(super) fn close_controls(&self) {
        let mut commands = self.commands.borrow_mut();
        commands.close();
        while let Ok(command) = commands.try_recv() {
            if let Control::Lifecycle {
                action: ControlAction::Stop,
                reply,
            } = command
            {
                self.stop_replies.borrow_mut().push(reply);
            }
        }
    }

    // Only an explicit interrupt may delegate cancellation to the scoped
    // account sweep. Errors returned by the worker always use finalize_fault.
    pub(super) fn finish_interruption(&self, failure: io::Error) -> io::Result<()> {
        if self.run.emergency.get() {
            self.detach_live();
            Ok(())
        } else {
            Err(self.finalize_fault(failure))
        }
    }

    pub(super) fn detach_live(&self) {
        if let Some(ctx) = self.live.take() {
            let _ = ctx.remove_strategy(&self.run.strategy_id());
        }
    }

    pub(super) fn finalize_fault(&self, failure: io::Error) -> io::Error {
        self.run.interrupt();
        let id = self.run.strategy_id();
        let epoch = self.run.generation;
        // Use only this run's original attachment. An already revoked gate
        // still needs a sweep, but a detached run must never sweep again.
        let pending = self
            .live
            .borrow()
            .as_ref()
            .map_or(0, |ctx| ctx.cancel_strategy_orders_on_fault(id, epoch));
        self.detach_live();
        if pending == 0 {
            failure
        } else {
            io::Error::other(format!(
                "Strategy {id} generation {epoch}: {pending} order(s) awaiting terminal confirmation at fault; {failure}"
            ))
        }
    }
}

pub(super) struct ManagedRun {
    pub(super) logs: Arc<super::logs::RunLog>,
    pub(super) task: Weak<RunTask>,
    pub(super) started: u128,
    pub(super) status: watch::Receiver<StrategyStatus>,
    pub(super) telemetry: Option<RunTelemetry>,
    pub(super) counters: Option<Arc<RunCounters>>,
    pub(super) commands: mpsc::Sender<Control>,
    pub(super) shutdown: Option<oneshot::Sender<()>>,
    pub(super) supervisor: Option<JoinHandle<()>>,
}

impl ManagedRun {
    pub(super) fn status_snapshot(&self) -> StrategyStatus {
        let mut s = self.status.borrow().clone();
        if let Some(t) = &self.telemetry {
            apply_bridge_drops(&mut s, t);
        }
        if let Some(c) = &self.counters {
            apply_run_counters(&mut s, c);
        }
        s
    }
}

pub(super) fn apply_bridge_drops(s: &mut StrategyStatus, t: &RunTelemetry) {
    s.metrics = Some(Box::new(t.metrics.snapshot()));
    s.market_events_dropped = t.market_events_dropped.load(Ordering::Relaxed);
    s.conflated_quotes = t.conflated_quotes.load(Ordering::Relaxed);
    s.bars_dropped = t.bars_dropped.load(Ordering::Relaxed);
}

pub(super) fn apply_run_counters(s: &mut StrategyStatus, c: &RunCounters) {
    s.quotes_processed = c.quotes_processed.load(Ordering::Relaxed);
    s.trades_processed = c.trades_processed.load(Ordering::Relaxed);
    s.book_updates_processed = c.book_updates_processed.load(Ordering::Relaxed);
    s.bars_processed = c.bars_processed.load(Ordering::Relaxed);
}

pub(super) enum Control<R = ParamReply> {
    Lifecycle {
        action: ControlAction,
        reply: ControlReply,
    },
    UpdateParams {
        updates: BTreeMap<String, Value>,
        expected_version: Option<u64>,
        reply: R,
    },
}

pub(super) struct ParamReply {
    pub reply: ControlReply,
    deadline: Instant,
    lease: Option<ParamLease>,
    submitted: Rc<std::cell::Cell<bool>>,
}

impl ParamReply {
    pub fn is_closed(&self) -> bool {
        self.reply.is_closed() || Instant::now() >= self.deadline
    }

    // Last local check, in the same poll as the synchronous worker send.
    pub fn begin(&self) -> bool {
        if self
            .lease
            .as_ref()
            .is_some_and(|lease| !(lease.connected)())
            || self.is_closed()
        {
            return false;
        }
        self.submitted.set(true);
        true
    }

    pub fn send(self, result: Result<StrategyStatus, CommandError>) {
        let _ = self.reply.send(result);
    }
}

pub(super) type ControlReply = oneshot::Sender<Result<StrategyStatus, CommandError>>;
#[derive(Clone, Copy)]
pub(super) enum ControlAction {
    Pause,
    Resume,
    Stop,
}
impl ControlAction {
    pub(super) fn applies_to(self, state: StrategyState) -> bool {
        match self {
            Self::Pause => state == StrategyState::Running,
            Self::Resume => state == StrategyState::Paused,
            Self::Stop => is_active(state),
        }
    }
}

pub(super) fn select_run<'a>(
    entries: &'a VecDeque<ManagedRun>,
    target: &str,
) -> Result<&'a ManagedRun, CommandError> {
    if let Some(run) = entries.iter().find(|r| r.status.borrow().run_id == target) {
        return Ok(run);
    }
    active_by_name(entries, target)?
        .or_else(|| entries.iter().find(|r| r.status.borrow().name == target))
        .ok_or_else(|| {
            error(
                "strategy_not_found",
                format!("No strategy run matches {target}"),
            )
        })
}

pub(super) fn active_by_name<'a>(
    entries: &'a VecDeque<ManagedRun>,
    target: &str,
) -> Result<Option<&'a ManagedRun>, CommandError> {
    let mut matches = entries.iter().filter(|r| {
        let s = r.status.borrow();
        s.name == target && is_active(s.state)
    });
    let selected = matches.next();
    if let Some(first) = selected
        && let Some(second) = matches.next()
    {
        let ids = [first, second]
            .into_iter()
            .chain(matches)
            .map(|r| {
                let s = r.status.borrow();
                format!(
                    "{} ({})",
                    s.run_id,
                    s.instrument_id.as_deref().unwrap_or_default()
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        return Err(error(
            "ambiguous_strategy_target",
            format!("ambiguous_strategy_target: specify a run_id for {target}: {ids}"),
        ));
    }
    Ok(selected)
}

pub(super) async fn send_control_request(
    commands: mpsc::Sender<Control>,
    msg: Control<ControlReply>,
    completion: oneshot::Receiver<Result<StrategyStatus, CommandError>>,
    wait: Duration,
    timeout_msg: &'static str,
    closed_msg: &'static str,
) -> Result<StrategyStatus, CommandError> {
    let mut deadline = Instant::now() + wait;
    let mut submitted = None;
    let msg = match msg {
        Control::Lifecycle { action, reply } => Control::Lifecycle { action, reply },
        Control::UpdateParams {
            updates,
            expected_version,
            reply,
        } => {
            let lease = PARAM_LEASE.try_with(Clone::clone).ok();
            if let Some(lease) = &lease {
                deadline = deadline.min(lease.deadline);
            }
            let flag = Rc::new(std::cell::Cell::new(false));
            submitted = Some(flag.clone());
            let reply = ParamReply {
                reply,
                deadline,
                lease,
                submitted: flag,
            };
            if reply.is_closed() {
                return Err(error(
                    "strategy_control_timeout",
                    "Parameter update expired before submission.",
                ));
            }
            Control::UpdateParams {
                updates,
                expected_version,
                reply,
            }
        }
    };
    commands.try_send(msg).map_err(|e| {
        let message = match e {
            mpsc::error::TrySendError::Closed(_) => {
                "The strategy is stopping or stopped. The control was not queued."
            }
            mpsc::error::TrySendError::Full(_) => {
                "The strategy control queue is full. The control was not queued."
            }
        };
        error("strategy_control_unavailable", message)
    })?;
    let reason = |fallback| match &submitted {
        Some(flag) if flag.get() => {
            "Parameter update submitted, outcome unknown. Check 'strat status' with --json before retrying."
        }
        Some(_) if Instant::now() >= deadline => "Parameter update expired before submission.",
        _ => fallback,
    };
    timeout_at(deadline, completion)
        .await
        .map_err(|_| error("strategy_control_timeout", reason(timeout_msg)))?
        .map_err(|_| error("strategy_control_unavailable", reason(closed_msg)))?
}

pub(super) async fn send_control(
    commands: mpsc::Sender<Control>,
    action: ControlAction,
) -> Result<StrategyStatus, CommandError> {
    let (reply, completion) = oneshot::channel();
    let wait = if matches!(action, ControlAction::Stop) {
        STRATEGY_STOP_TIMEOUT
    } else {
        CONTROL_TIMEOUT
    };
    send_control_request(
        commands,
        Control::Lifecycle { action, reply },
        completion,
        wait,
        "The strategy did not confirm the control. Run 'strat status'.",
        "The strategy stopped before confirming the control. Run 'strat status'.",
    )
    .await
}

pub(super) fn matches_target(status: &StrategyStatus, target: &str) -> bool {
    target == "*" || status.run_id == target || target == status.name
}
pub(super) fn is_active(state: StrategyState) -> bool {
    matches!(
        state,
        StrategyState::Starting | StrategyState::Running | StrategyState::Paused
    )
}
pub(super) fn summarize_runs(mut runs: Vec<StrategyStatus>) -> Vec<StrategyStatus> {
    if runs.len() > 1 {
        for run in &mut runs {
            run.recent_logs.clear();
        }
    }
    runs
}
pub(super) fn callback_timed_out(_: tokio::time::error::Elapsed) -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "Strategy callback timed out")
}
pub(super) fn query_timed_out() -> StrategyQueryResult {
    StrategyQueryResult::Error {
        error: error("strategy_query_timeout", "Strategy query timed out"),
    }
}
pub(super) fn instrument_required() -> CommandError {
    error(
        "instrument_required",
        "Specify an explicit binding with for <SYMBOL> or --bind <SYMBOL>",
    )
}
pub(super) fn error(code: &'static str, message: impl Into<String>) -> CommandError {
    CommandError::new(code, message)
}
pub(super) fn check_run_epoch(
    intent_epoch: u64,
    epoch_gate: &AtomicU64,
) -> Result<(), CommandError> {
    let current = epoch_gate.load(Ordering::Acquire);
    if intent_epoch != current {
        return Err(error(
            "stale_run_epoch",
            format!(
                "Rejected trade intent from stale run_epoch {intent_epoch} (current epoch is {current})"
            ),
        ));
    }
    Ok(())
}
pub(super) fn is_fatal_guard_fault(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("exceeded v8 heap limit")
        || lower.contains("exceeded execution time limit")
        || lower.contains("strategy execution cancelled")
}
pub(super) fn classify_param_error(message: String) -> CommandError {
    let code = if message.contains("Parameter version mismatch") {
        "param_version_mismatch"
    } else if message.contains("Unknown strategy parameter") {
        "unknown_strategy_param"
    } else {
        "invalid_strategy_param"
    };
    CommandError::new(code, message)
}
