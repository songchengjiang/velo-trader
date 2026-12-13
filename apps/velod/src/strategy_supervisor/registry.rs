use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    io,
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use nautilus_model::identifiers::InstrumentId;
use serde_json::Value;
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
    time::timeout,
};
use velo_command::{
    protocol::{CommandError, Environment, StrategyCommandExecution},
    strategy::{
        LIVE_PENDING_TRADES, SIMULATED_PENDING_TRADES, STRATEGY_STOP_TIMEOUT, StrategyQueryResult,
        StrategyState, StrategyStatus,
    },
};
use velo_engine_core::backtest_strategy_core::bounded_message;
use velod::bridge::BridgeTelemetry;

use crate::{
    local::{LiveBackendSlot, LiveSlotState, SharedLiveState},
    replay_manager::ReplayJobManager,
};

use super::{CONTROL_TIMEOUT, MAX_FINISHED_RUNS};

/// Backend binding a [`VeloStrategySupervisor`] to the active trading engine.
#[derive(Clone)]
pub enum SupervisorBackend {
    /// Live (`testnet`/`mainnet`) or online/simulated `paper` hosted on Nautilus `LiveNode`.
    Live {
        environment: Environment,
        state: SharedLiveState,
    },
    /// Historical `--environment replay` hosted on Nautilus `BacktestEngine`.
    Backtest {
        environment: Environment,
        jobs: Arc<ReplayJobManager>,
    },
    /// Deterministic offline `--environment paper --offline` fixture mode (for `step_02` smoke tests).
    OfflinePaperFixture,
    /// Offline `testnet` / `mainnet` where no live market data is connected.
    OfflineUnavailable(Environment),
}

impl SupervisorBackend {
    pub(super) fn environment(&self) -> Environment {
        match self {
            Self::Live { environment, .. } | Self::Backtest { environment, .. } => *environment,
            Self::OfflinePaperFixture => Environment::Paper,
            Self::OfflineUnavailable(env) => *env,
        }
    }

    pub(super) fn live_slot(&self) -> Result<LiveBackendSlot, CommandError> {
        match self {
            Self::Live { state, .. } => match &*state.borrow() {
                LiveSlotState::Ready(slot) => Ok((**slot).clone()),
                LiveSlotState::Transitioning => Err(error(
                    "transition_in_progress",
                    "Live connection transition is in progress; retry shortly",
                )),
                LiveSlotState::Unavailable(reason) => Err(error(
                    "live_node_unavailable",
                    format!(
                        "Live node is currently unavailable ({reason}); retry `disconnect` (read-only) or `connect`."
                    ),
                )),
            },
            _ => Err(error("internal", "Expected live supervisor backend")),
        }
    }

    pub(super) fn pending_trade_limit(&self) -> usize {
        match self.environment() {
            Environment::Mainnet | Environment::Testnet => LIVE_PENDING_TRADES,
            Environment::Paper | Environment::Replay => SIMULATED_PENDING_TRADES,
        }
    }

    pub(super) fn is_historical(&self) -> bool {
        matches!(self, Self::Backtest { .. })
    }

    pub(super) fn trades_enabled(&self) -> bool {
        match self {
            Self::Live { environment, state } => match &*state.borrow() {
                LiveSlotState::Ready(slot) => {
                    *environment == Environment::Paper || slot.execute_enabled
                }
                LiveSlotState::Transitioning | LiveSlotState::Unavailable(_) => false,
            },
            Self::Backtest { .. } | Self::OfflinePaperFixture => true,
            Self::OfflineUnavailable(_) => false,
        }
    }
}

#[derive(Default)]
pub(super) struct StartupCancel {
    cancelled: AtomicBool,
    notify: tokio::sync::Notify,
}

impl StartupCancel {
    pub(super) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub(super) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(super) async fn cancelled(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

pub(super) struct PendingReplayStart {
    pub(super) cancel: Arc<StartupCancel>,
    pub(super) done: oneshot::Receiver<()>,
}

pub(super) struct NotifyOnDrop(pub(super) Option<oneshot::Sender<()>>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

pub(super) struct CancelOnDrop {
    cancel: Arc<StartupCancel>,
    armed: bool,
}

impl CancelOnDrop {
    pub(super) fn new(cancel: Arc<StartupCancel>) -> Self {
        Self {
            cancel,
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.cancel.cancel();
        }
    }
}

#[derive(Default)]
pub(super) struct RunRegistry {
    pub(super) entries: VecDeque<ManagedRun>,
    pub(super) stopped: VecDeque<StoppedRun>,
    pub(super) finished: VecDeque<u128>,
    pub(super) pending_replay_starts: BTreeMap<u128, PendingReplayStart>,
    pub(super) instrument_epochs: BTreeMap<InstrumentId, u64>,
    pub(super) active_handovers: HashSet<String>,
    pub(super) last_started: u128,
    pub(super) closing: bool,
}

pub(super) struct HandoverGuard {
    runs: Rc<Mutex<RunRegistry>>,
    run_id: String,
}

impl HandoverGuard {
    pub(super) fn new(runs: Rc<Mutex<RunRegistry>>, run_id: String) -> Self {
        Self { runs, run_id }
    }
}

impl Drop for HandoverGuard {
    fn drop(&mut self) {
        if let Ok(mut runs) = self.runs.try_lock() {
            runs.active_handovers.remove(&self.run_id);
        } else {
            let runs = Rc::clone(&self.runs);
            let run_id = self.run_id.clone();
            tokio::task::spawn_local(async move {
                runs.lock().await.active_handovers.remove(&run_id);
            });
        }
    }
}

impl RunRegistry {
    pub(super) fn current_epoch(&self, instrument_id: InstrumentId) -> u64 {
        *self.instrument_epochs.get(&instrument_id).unwrap_or(&1)
    }

    pub(super) fn advance_epoch(&mut self, instrument_id: InstrumentId, min_previous: u64) -> u64 {
        let next = self
            .current_epoch(instrument_id)
            .max(min_previous)
            .saturating_add(1);
        self.instrument_epochs.insert(instrument_id, next);
        next
    }
    pub(super) fn record_stop(
        &mut self,
        started: u128,
        status: &StrategyStatus,
        keep_status: bool,
    ) {
        let Some(index) = self.entries.iter().position(|run| run.started == started) else {
            return;
        };
        let run = self.entries.remove(index).expect("found stopped run");
        self.stopped.push_back(StoppedRun {
            started,
            run_id: status.run_id.clone(),
            name: status.name.clone(),
            instrument_id: status.instrument_id,
            candle_interval: run.candle_interval,
            workdir: run.workdir,
            historical_status: keep_status.then(|| status.clone()),
        });
        self.record_finish(started);
    }

    pub(super) fn record_finish(&mut self, started: u128) {
        self.finished.push_back(started);
        if self.finished.len() > MAX_FINISHED_RUNS
            && let Some(oldest) = self.finished.pop_front()
        {
            self.entries.retain(|run| run.started != oldest);
            self.stopped.retain(|run| run.started != oldest);
        }
    }
}

pub(super) struct StoppedRun {
    pub(super) started: u128,
    pub(super) run_id: String,
    pub(super) name: String,
    pub(super) instrument_id: Option<InstrumentId>,
    pub(super) candle_interval: Option<String>,
    pub(super) workdir: Option<PathBuf>,
    pub(super) historical_status: Option<StrategyStatus>,
}

pub(super) struct ManagedRun {
    pub(super) started: u128,
    pub(super) candle_interval: Option<String>,
    pub(super) workdir: Option<PathBuf>,
    pub(super) epoch_gate: Arc<AtomicU64>,
    pub(super) status: watch::Receiver<StrategyStatus>,
    pub(super) telemetry: Option<BridgeTelemetry>,
    pub(super) commands: mpsc::Sender<Control>,
    pub(super) shutdown: Option<oneshot::Sender<()>>,
    pub(super) supervisor: Option<JoinHandle<()>>,
}

impl ManagedRun {
    pub(super) fn status_snapshot(&self) -> StrategyStatus {
        let mut snapshot = self.status.borrow().clone();
        if let Some(telemetry) = &self.telemetry {
            apply_bridge_drops(&mut snapshot, telemetry);
        }
        snapshot
    }
}

pub(super) fn apply_bridge_drops(status: &mut StrategyStatus, telemetry: &BridgeTelemetry) {
    status.market_events_dropped = telemetry.market_events_dropped.load(Ordering::Relaxed);
    status.bars_dropped = telemetry.bars_dropped.load(Ordering::Relaxed);
}

pub(super) enum Control {
    Lifecycle {
        action: ControlAction,
        reply: ControlReply,
    },
    FreezeForHandover {
        new_epoch: u64,
        reply: ControlReply,
    },
    UpdateParams {
        updates: BTreeMap<String, Value>,
        expected_version: Option<u64>,
        reply: ControlReply,
    },
    InvokeCommand {
        command: String,
        args: BTreeMap<String, Value>,
        allow_trades: bool,
        reply: oneshot::Sender<Result<StrategyCommandExecution, CommandError>>,
    },
}

pub(super) type ControlReply = oneshot::Sender<Result<StrategyStatus, CommandError>>;
pub(super) type SharedReply<T> =
    Arc<std::sync::Mutex<Option<oneshot::Sender<Result<T, CommandError>>>>>;

pub(super) fn send_shared_reply<T>(slot: &SharedReply<T>, value: Result<T, CommandError>) {
    if let Ok(mut guard) = slot.lock()
        && let Some(tx) = guard.take()
    {
        let _ = tx.send(value);
    }
}

pub(super) enum ReplayHostControl {
    UpdateParams {
        updates: BTreeMap<String, Value>,
        expected_version: Option<u64>,
        reply: SharedReply<StrategyStatus>,
    },
    InvokeCommand {
        command: String,
        args: BTreeMap<String, Value>,
        allow_trades: bool,
        reply: SharedReply<StrategyCommandExecution>,
    },
}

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
    if let Some(run) = entries
        .iter()
        .find(|run| run.status.borrow().run_id == target)
    {
        return Ok(run);
    }
    let name = target.strip_suffix(".ts").unwrap_or(target);
    let mut matches = entries.iter().filter(|run| {
        let status = run.status.borrow();
        status.name == name && is_active(status.state)
    });
    let selected = matches.next();
    if matches.next().is_some() {
        return Err(error(
            "strategy_target_ambiguous",
            format!(
                "More than one active run matches {name}. Run 'strat status {name}' and specify a Run ID."
            ),
        ));
    }
    selected
        .or_else(|| entries.iter().find(|run| run.status.borrow().name == name))
        .ok_or_else(|| {
            error(
                "strategy_not_found",
                format!("No strategy run matches {target}"),
            )
        })
}

pub(super) async fn send_control(
    commands: mpsc::Sender<Control>,
    action: ControlAction,
) -> Result<StrategyStatus, CommandError> {
    let (reply, completion) = oneshot::channel();
    commands
        .try_send(Control::Lifecycle { action, reply })
        .map_err(|_| {
            error(
                "strategy_control_unavailable",
                "The strategy is stopped or processing too many controls. Run 'strat status'.",
            )
        })?;
    let wait = match action {
        ControlAction::Stop => STRATEGY_STOP_TIMEOUT,
        _ => CONTROL_TIMEOUT,
    };
    timeout(wait, completion)
        .await
        .map_err(|_| {
            error(
                "strategy_control_timeout",
                "The strategy did not confirm the control. Run 'strat status'.",
            )
        })?
        .map_err(|_| {
            error(
                "strategy_control_unavailable",
                "The strategy stopped before confirming the control. Run 'strat status'.",
            )
        })?
}

pub(super) fn matches_target(status: &StrategyStatus, target: &str) -> bool {
    target == "*"
        || status.run_id == target
        || target.strip_suffix(".ts").unwrap_or(target) == status.name
}

pub(super) fn looks_like_run_id(target: &str) -> bool {
    target.split_once('-').is_some_and(|(pid, nanos)| {
        pid.parse::<u32>().is_ok() && nanos.len() >= 19 && nanos.parse::<u128>().is_ok()
    })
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

pub(super) fn stop_outcome(
    reply: Option<ControlReply>,
    result: io::Result<()>,
) -> io::Result<Option<ControlReply>> {
    if let Err(failure) = result {
        if let Some(reply) = reply {
            let _ = reply.send(Err(error(
                "strategy_stop_failed",
                bounded_message(&failure.to_string()),
            )));
        }
        return Err(failure);
    }
    Ok(reply)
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
        "Select an instrument first with `use <symbol>` or run `query instruments`.",
    )
}

pub(super) fn error(code: &'static str, message: impl Into<String>) -> CommandError {
    CommandError::new(code, message)
}

pub(super) fn stale_run_epoch_error(intent_epoch: u64, current_epoch: u64) -> CommandError {
    CommandError::new(
        "stale_run_epoch",
        format!(
            "Rejected trade intent from stale run_epoch {intent_epoch} (current epoch is {current_epoch})"
        ),
    )
}

pub(super) fn check_run_epoch(
    intent_epoch: u64,
    epoch_gate: &AtomicU64,
) -> Result<(), CommandError> {
    let current = epoch_gate.load(Ordering::Acquire);
    if intent_epoch != current {
        return Err(stale_run_epoch_error(intent_epoch, current));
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

pub(super) fn classify_command_error(message: String) -> CommandError {
    let code = if message.contains("read-only until strategy is running") {
        "strategy_command_read_only"
    } else if message.contains("Unknown strategy command") {
        "unknown_strategy_command"
    } else {
        "strategy_command_failed"
    };
    CommandError::new(code, message)
}
