//! Unified Nautilus-native TS strategy supervisor (`VeloStrategySupervisor`).
//!
//! Replaces legacy `apps/velod/src/strategy.rs`, `apps/velod/src/strategy/market_transport.rs`,
//! `apps/velod/src/live/strategy_execution.rs`, and `crates/engine-dylib/src/strategy_bridge.rs`.
//!
//! - **Live & Online Paper**: dynamically attaches/detaches [`VeloStrategyBridge`] (`BridgeMode::Live`)
//!   on `LiveNode` via Nautilus `Controller::create_strategy` / `remove_strategy`.
//! - **Replay**: mounts [`MountedBacktestStrategy`] (`BridgeMode::Backtest`) with
//!   synchronous [`SubprocessBacktestStepHandler`] into [`ReplayJobManager`] (supporting pre-mount
//!   before `start` for zero missed frames as well as mid-replay pause-mount).
//! - **Offline Paper Fixture (`--environment paper --offline`)**: drives the deterministic 3-tick
//!   native Nautilus fixture trace (`paper_sim::offline_paper_fixture_ticks`) without `OfflineKernel`
//!   or per-instrument OS relay threads.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    env,
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    process::Stdio,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::{StreamExt, future::join_all, stream::FuturesUnordered};
use nautilus_common::cache::Cache;
use nautilus_model::{
    data::BarType,
    identifiers::{InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    types::{Price, Quantity},
};
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, ReadHalf, WriteHalf},
    process::{Child, Command},
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};
use velo_command::{
    dsl::{
        Action, CompiledCommand, RequiredCapability, StrategyArgValue, StrategyCommand,
        StrategyParameter,
    },
    ipc::{Endpoint, LocalConnection, LocalListener},
    protocol::{
        CommandError, CommandResult, Environment, ExchangeResult, InstrumentPage, LimitResult,
        MarketEstimate, OrderBatchItem, OrderBatchOutcome, OrderBatchResult, PendingOrders,
        RecoveryState, RecoveryStatus, RegisteredStrategyCommand, StrategyCommandExecution,
        StrategyHandoverResult,
    },
    strategy::{
        CAPABILITY_SMART_ORDERS, HANDOVER_DAEMON_TIMEOUT, LIVE_PENDING_TRADES,
        SIMULATED_PENDING_TRADES, STRATEGY_PENDING_TRADES_ENV, STRATEGY_STOP_TIMEOUT,
        StrategyCustomCommandSpec, StrategyExecutionEvent, StrategyIndicatorSubscriptions,
        StrategyMarketCallbacks, StrategyParamSpec, StrategyQuery, StrategyQueryResult,
        StrategyState, StrategyStatus, StrategyTrade, StrategyTradeResult,
        host_default_capabilities, negotiate_capabilities,
    },
    strategy_wire::{
        AsyncWireReader, AsyncWireWriter, RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST,
        STRATEGY_ENDPOINT_ENV, STRATEGY_INDICATORS_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV,
        WIRE_TOKEN_BYTES, WireError, WireReply, WireRequest, build_bar_type_table,
        encode_token_hex,
    },
    strategy_workspace::valid_strategy_name,
};
use velo_engine::{
    backtest_strategy_core::{
        BacktestCallbackOutcome, BacktestStrategyCore, answer_backtest_query_with_smart_orders,
        bounded_message, confirmed_trade, instrument_to_info, normalize_strategy_data,
        order_to_status_report, publish_strategy_status, validate_order_id, validate_query_range,
    },
    strategy_staging::{StagedStrategy, resolve_start_workdir, stage_source},
};

use velod::{
    backtest_host::{
        MountedBacktestStrategy, MountedHandler, SharedReplaySmartOrders,
        with_thread_replay_smart_orders,
    },
    bridge::{
        BacktestCommandRejection, BacktestStepHandler, BacktestStepInput, BacktestStepOutput,
        BridgeLiveWaiters, BridgeMarketEvent, BridgeSubscriptions, BridgeTelemetry,
        BufferedStrategyCommand, InstanceEventFilter, StrategyInstanceIdentity, VeloStrategyBridge,
    },
    live_host::ActiveStrategyInstance,
    order_planner::{OrderPlanner, PlanContext, PlannedStrategyTrade, PlannedSubmission},
    paper_sim::{offline_paper_fixture_ticks, parse_candle_bar_type},
};

use crate::{
    local::{LiveBackendSlot, LiveSlotState, SharedLiveState},
    replay_manager::ReplayJobManager,
};

const HOST_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HOST_START_TIMEOUT: Duration = Duration::from_secs(4);
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);
const QUERY_BUDGET: Duration = Duration::from_secs(5);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(15);
const STOP_CLEANUP_TIMEOUT: Duration = Duration::from_secs(23);
const FIXTURE_INTERVAL: Duration = Duration::from_millis(500);
const MAX_FINISHED_RUNS: usize = 32;
/// Default bounded capacity for high-frequency live market events (quotes, trades, L2 deltas)
/// per strategy. Non-blocking `try_send` keeps slow TS strategies from blocking `LiveNode`.
const LIVE_MARKET_CHANNEL_CAPACITY: usize = 4_096;
/// Default bounded capacity for closed candle (`Bar`) events per strategy. Isolated from the
/// high-frequency market queue so L2/quote storms cannot displace closed candles while still
/// bounding memory under a stalled consumer.
const LIVE_BAR_CHANNEL_CAPACITY: usize = 4_096;

static NEXT_HOST_NONCE: AtomicU64 = AtomicU64::new(0);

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
    fn environment(&self) -> Environment {
        match self {
            Self::Live { environment, .. } | Self::Backtest { environment, .. } => *environment,
            Self::OfflinePaperFixture => Environment::Paper,
            Self::OfflineUnavailable(env) => *env,
        }
    }

    fn live_slot(&self) -> Result<LiveBackendSlot, CommandError> {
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

    fn pending_trade_limit(&self) -> usize {
        match self.environment() {
            Environment::Mainnet | Environment::Testnet => LIVE_PENDING_TRADES,
            Environment::Paper | Environment::Replay => SIMULATED_PENDING_TRADES,
        }
    }

    fn is_historical(&self) -> bool {
        matches!(self, Self::Backtest { .. })
    }

    fn trades_enabled(&self) -> bool {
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

/// Unified Nautilus-native TS strategy supervisor.
pub struct VeloStrategySupervisor {
    backend: SupervisorBackend,
    runs: Rc<Mutex<RunRegistry>>,
}

#[derive(Default)]
struct StartupCancel {
    cancelled: AtomicBool,
    notify: tokio::sync::Notify,
}

impl StartupCancel {
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    async fn cancelled(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

struct PendingReplayStart {
    cancel: Arc<StartupCancel>,
    done: oneshot::Receiver<()>,
}

struct NotifyOnDrop(Option<oneshot::Sender<()>>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

struct CancelOnDrop {
    cancel: Arc<StartupCancel>,
    armed: bool,
}

impl CancelOnDrop {
    fn new(cancel: Arc<StartupCancel>) -> Self {
        Self {
            cancel,
            armed: true,
        }
    }

    fn disarm(&mut self) {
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
struct RunRegistry {
    entries: VecDeque<ManagedRun>,
    stopped: VecDeque<StoppedRun>,
    finished: VecDeque<u128>,
    pending_replay_starts: BTreeMap<u128, PendingReplayStart>,
    instrument_epochs: BTreeMap<InstrumentId, u64>,
    active_handovers: HashSet<String>,
    last_started: u128,
    closing: bool,
}

struct HandoverGuard {
    runs: Rc<Mutex<RunRegistry>>,
    run_id: String,
}

impl HandoverGuard {
    fn new(runs: Rc<Mutex<RunRegistry>>, run_id: String) -> Self {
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
    fn current_epoch(&self, instrument_id: InstrumentId) -> u64 {
        *self.instrument_epochs.get(&instrument_id).unwrap_or(&1)
    }

    fn advance_epoch(&mut self, instrument_id: InstrumentId, min_previous: u64) -> u64 {
        let next = self
            .current_epoch(instrument_id)
            .max(min_previous)
            .saturating_add(1);
        self.instrument_epochs.insert(instrument_id, next);
        next
    }
    fn record_stop(&mut self, started: u128, status: &StrategyStatus, keep_status: bool) {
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

    fn record_finish(&mut self, started: u128) {
        self.finished.push_back(started);
        if self.finished.len() > MAX_FINISHED_RUNS
            && let Some(oldest) = self.finished.pop_front()
        {
            self.entries.retain(|run| run.started != oldest);
            self.stopped.retain(|run| run.started != oldest);
        }
    }
}

struct StoppedRun {
    started: u128,
    run_id: String,
    name: String,
    instrument_id: Option<InstrumentId>,
    candle_interval: Option<String>,
    workdir: Option<PathBuf>,
    historical_status: Option<StrategyStatus>,
}

struct ManagedRun {
    started: u128,
    candle_interval: Option<String>,
    workdir: Option<PathBuf>,
    epoch_gate: Arc<AtomicU64>,
    status: watch::Receiver<StrategyStatus>,
    telemetry: Option<BridgeTelemetry>,
    commands: mpsc::Sender<Control>,
    shutdown: Option<oneshot::Sender<()>>,
    supervisor: Option<JoinHandle<()>>,
}

impl ManagedRun {
    fn status_snapshot(&self) -> StrategyStatus {
        let mut snapshot = self.status.borrow().clone();
        if let Some(telemetry) = &self.telemetry {
            apply_bridge_drops(&mut snapshot, telemetry);
        }
        snapshot
    }
}

fn apply_bridge_drops(status: &mut StrategyStatus, telemetry: &BridgeTelemetry) {
    status.market_events_dropped = telemetry.market_events_dropped.load(Ordering::Relaxed);
    status.bars_dropped = telemetry.bars_dropped.load(Ordering::Relaxed);
}

enum Control {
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

type ControlReply = oneshot::Sender<Result<StrategyStatus, CommandError>>;
type SharedReply<T> = Arc<std::sync::Mutex<Option<oneshot::Sender<Result<T, CommandError>>>>>;

fn send_shared_reply<T>(slot: &SharedReply<T>, value: Result<T, CommandError>) {
    if let Ok(mut guard) = slot.lock()
        && let Some(tx) = guard.take()
    {
        let _ = tx.send(value);
    }
}

enum ReplayHostControl {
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
enum ControlAction {
    Pause,
    Resume,
    Stop,
}

impl ControlAction {
    fn applies_to(self, state: StrategyState) -> bool {
        match self {
            Self::Pause => state == StrategyState::Running,
            Self::Resume => state == StrategyState::Paused,
            Self::Stop => is_active(state),
        }
    }
}

impl VeloStrategySupervisor {
    pub fn new(backend: SupervisorBackend) -> Self {
        Self {
            backend,
            runs: Rc::new(Mutex::new(RunRegistry::default())),
        }
    }

    /// Returns `true` if any strategy run is non-terminal (`Starting`, `Running`, `Paused`,
    /// stopping/cleaning up) or if a strategy handover is in progress.
    pub async fn has_active_runs(&self) -> bool {
        let runs = self.runs.lock().await;
        if !runs.active_handovers.is_empty() || !runs.pending_replay_starts.is_empty() {
            return true;
        }
        runs.entries.iter().any(|run| {
            let state = run.status.borrow().state;
            is_active(state) || run.supervisor.as_ref().is_some_and(|h| !h.is_finished())
        })
    }

    #[cfg(test)]
    pub(crate) async fn insert_test_run_for_hot_swap(&self, run_id: &str, state: StrategyState) {
        let (status_tx, status_rx) = watch::channel(StrategyStatus {
            name: "test_strat".into(),
            instrument_id: None,
            candle_interval: None,
            run_id: run_id.to_owned(),
            version: "v1".into(),
            state,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            last_error: None,
            recent_logs: Vec::new(),
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            param_version: 1,
            commands: Vec::new(),
            run_epoch: 1,
        });
        // Keep sender alive in a leaked/parked task only if active; dropping immediately still keeps
        // latest value in `status_rx.borrow()`.
        drop(status_tx);
        let (cmd_tx, _cmd_rx) = mpsc::channel(1);
        let mut runs = self.runs.lock().await;
        runs.last_started += 1;
        let started = runs.last_started;
        runs.entries.push_back(ManagedRun {
            started,
            candle_interval: None,
            workdir: None,
            epoch_gate: Arc::new(AtomicU64::new(1)),
            status: status_rx,
            telemetry: None,
            commands: cmd_tx,
            shutdown: None,
            supervisor: None,
        });
    }

    pub async fn shutdown(&self) {
        let (entries, pending_replays) = {
            let mut runs = self.runs.lock().await;
            runs.closing = true;
            (
                std::mem::take(&mut runs.entries),
                std::mem::take(&mut runs.pending_replay_starts),
            )
        };
        let mut pending_done = Vec::with_capacity(pending_replays.len());
        for (_, pending) in pending_replays {
            pending.cancel.cancel();
            pending_done.push(pending.done);
        }
        let mut supervisors = Vec::new();
        for mut run in entries {
            if let Some(tx) = run.shutdown.take() {
                let _ = tx.send(());
            }
            if let Some(handle) = run.supervisor.take() {
                supervisors.push(handle);
            }
        }
        if timeout(
            STRATEGY_STOP_TIMEOUT + CALLBACK_TIMEOUT,
            join_all(supervisors.iter_mut()),
        )
        .await
        .is_err()
        {
            for supervisor in supervisors {
                supervisor.abort();
            }
        }
        if !pending_done.is_empty() {
            let _ = timeout(
                CALLBACK_TIMEOUT + Duration::from_secs(1),
                join_all(pending_done),
            )
            .await;
        }
    }

    pub async fn handle(
        &self,
        command: &StrategyCommand,
        explicit_instrument: Option<&str>,
        session_instrument: Option<&str>,
        workdir: Option<&Path>,
    ) -> Result<Vec<StrategyStatus>, CommandError> {
        match command {
            StrategyCommand::Status { target } => {
                let runs = self.runs.lock().await;
                if let Some(target) = target
                    && let Some(run) = runs
                        .entries
                        .iter()
                        .find(|run| run.status.borrow().run_id == *target)
                {
                    return Ok(vec![run.status_snapshot()]);
                }
                let statuses = runs
                    .entries
                    .iter()
                    .filter_map(|run| {
                        let matches = {
                            let status = run.status.borrow();
                            target
                                .as_deref()
                                .is_none_or(|target| matches_target(&status, target))
                        };
                        matches.then(|| run.status_snapshot())
                    })
                    .chain(runs.stopped.iter().filter_map(|run| {
                        let status = run.historical_status.as_ref()?;
                        target
                            .as_deref()
                            .is_none_or(|target| {
                                target == status.run_id || matches_target(status, target)
                            })
                            .then(|| status.clone())
                    }))
                    .collect();
                Ok(summarize_runs(statuses))
            }
            StrategyCommand::Start {
                target,
                candle_interval,
            } => self
                .start_target(
                    target,
                    explicit_instrument,
                    session_instrument,
                    candle_interval.as_deref(),
                    workdir,
                )
                .await
                .map(|status| vec![status]),
            StrategyCommand::Pause { target } => self.control(target, ControlAction::Pause).await,
            StrategyCommand::Resume { target } => self.control(target, ControlAction::Resume).await,
            StrategyCommand::Stop { target } => self.control(target, ControlAction::Stop).await,
            StrategyCommand::Set {
                target,
                parameters,
                expected_version,
            } => self
                .set_params(target, parameters, *expected_version)
                .await
                .map(|status| vec![status]),
            StrategyCommand::Commands { .. } | StrategyCommand::InvokeCommand { .. } => Err(error(
                "unsupported_strategy_control",
                "Use dedicated command discovery/invocation dispatch",
            )),
        }
    }

    /// Atomically updates hot parameters on a live or paused strategy run.
    pub async fn set_params(
        &self,
        target: &str,
        parameters: &[StrategyParameter],
        expected_version: Option<u64>,
    ) -> Result<StrategyStatus, CommandError> {
        let (tx, schema) = {
            let runs = self.runs.lock().await;
            let run = select_run(&runs.entries, target)?;
            let status = run.status.borrow();
            if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                return Err(error(
                    "invalid_strategy_state",
                    format!(
                        "Strategy run {} is {}; parameters can only be updated while running or paused",
                        status.run_id,
                        status.state.as_str()
                    ),
                ));
            }
            (run.commands.clone(), status.param_schema.clone())
        };

        let mut updates = BTreeMap::new();
        for param in parameters {
            let expected_ty = schema.get(&param.name).map(|spec| spec.param_type);
            updates.insert(param.name.clone(), param.value.to_json_value(expected_ty));
        }

        let (reply, completion) = oneshot::channel();
        tx.try_send(Control::UpdateParams {
            updates,
            expected_version,
            reply,
        })
        .map_err(|_| {
            error(
                "strategy_control_unavailable",
                "The strategy is stopped or processing too many controls. Run 'strat status'.",
            )
        })?;
        timeout(CONTROL_TIMEOUT, completion)
            .await
            .map_err(|_| {
                error(
                    "strategy_control_timeout",
                    "The strategy did not confirm the parameter update in time.",
                )
            })?
            .map_err(|_| {
                error(
                    "strategy_control_unavailable",
                    "The strategy stopped before confirming the parameter update.",
                )
            })?
    }

    /// Lists custom commands registered by active strategy instances.
    pub async fn list_commands(
        &self,
        target: Option<&str>,
    ) -> Result<Vec<RegisteredStrategyCommand>, CommandError> {
        let runs = self.runs.lock().await;
        let mut out = Vec::new();
        for run in &runs.entries {
            let status = run.status.borrow();
            if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                continue;
            }
            if let Some(t) = target
                && !matches_target(&status, t)
            {
                continue;
            }
            for cmd in &status.commands {
                out.push(RegisteredStrategyCommand {
                    run_id: status.run_id.clone(),
                    strategy: status.name.clone(),
                    version: status.version.clone(),
                    command: cmd.clone(),
                });
            }
        }
        Ok(out)
    }

    /// Invokes a registered custom command explicitly on `target` (`run_id` or unique strategy name).
    pub async fn invoke_command(
        &self,
        target: &str,
        command: &str,
        raw_args: &BTreeMap<String, StrategyArgValue>,
        expected_version: Option<&str>,
    ) -> Result<StrategyCommandExecution, CommandError> {
        let (tx, cmd_spec, allow_trades) = {
            let runs = self.runs.lock().await;
            let run = select_run(&runs.entries, target)?;
            let status = run.status.borrow();
            if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                return Err(error(
                    "invalid_strategy_state",
                    format!(
                        "Strategy run {} is {}; commands can only run while running or paused",
                        status.run_id,
                        status.state.as_str()
                    ),
                ));
            }
            if let Some(expected) = expected_version
                && status.version != expected
            {
                return Err(error(
                    "strategy_version_mismatch",
                    format!(
                        "Strategy run {} has version {}, expected {expected}",
                        status.run_id, status.version
                    ),
                ));
            }
            let cmd_spec = status
                .commands
                .iter()
                .find(|c| c.name == command)
                .cloned()
                .ok_or_else(|| {
                    error(
                        "unknown_strategy_command",
                        format!(
                            "Strategy run {} ({}) does not register command {:?}",
                            status.run_id, status.name, command
                        ),
                    )
                })?;
            let allow_trades =
                status.state == StrategyState::Running && self.backend.trades_enabled();
            (run.commands.clone(), cmd_spec, allow_trades)
        };

        let mut args = BTreeMap::new();
        for (key, val) in raw_args {
            let expected_ty = cmd_spec.args.get(key).map(|a| a.arg_type);
            args.insert(key.clone(), val.to_json_value(expected_ty));
        }

        let (reply, completion) = oneshot::channel();
        tx.try_send(Control::InvokeCommand {
            command: command.to_owned(),
            args,
            allow_trades,
            reply,
        })
        .map_err(|_| {
            error(
                "strategy_control_unavailable",
                "The strategy is stopped or processing too many controls. Run 'strat status'.",
            )
        })?;
        timeout(CONTROL_TIMEOUT, completion)
            .await
            .map_err(|_| {
                error(
                    "strategy_control_timeout",
                    "The strategy custom command timed out.",
                )
            })?
            .map_err(|_| {
                error(
                    "strategy_control_unavailable",
                    "The strategy stopped before completing the custom command.",
                )
            })?
    }

    /// Invokes a custom strategy command via direct CLI shorthand (`<command> [key=value ...]`).
    pub async fn invoke_shorthand_command(
        &self,
        command: &str,
        raw_args: &BTreeMap<String, StrategyArgValue>,
    ) -> Result<StrategyCommandExecution, CommandError> {
        let matching: Vec<(String, String)> = {
            let runs = self.runs.lock().await;
            runs.entries
                .iter()
                .filter_map(|run| {
                    let status = run.status.borrow();
                    if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                        return None;
                    }
                    status
                        .commands
                        .iter()
                        .any(|c| c.name == command)
                        .then(|| (status.run_id.clone(), status.name.clone()))
                })
                .collect()
        };

        match matching.as_slice() {
            [] => Err(error(
                "unknown_action",
                format!("Unknown command {command:?}"),
            )),
            [(run_id, _)] => self.invoke_command(run_id, command, raw_args, None).await,
            many => {
                let candidates = many
                    .iter()
                    .map(|(id, name)| format!("{name} ({id})"))
                    .collect::<Vec<_>>()
                    .join(", ");
                Err(error(
                    "strategy_command_ambiguous",
                    format!(
                        "Command {command:?} is registered by multiple active strategies: {candidates}. Specify a target with 'strat cmd <run-id> {command}'."
                    ),
                ))
            }
        }
    }

    /// Safe fail-closed strategy handover:
    /// 1. Resolve source uniquely (`Running` or `Paused`) & determine target instrument.
    /// 2. Stage and validate target strategy (including V8 handshake/schema/indicators) FIRST,
    ///    leaving source untouched on any target error.
    /// 3. Freeze source strategy (pause dispatch + advance monotonic `run_epoch` so stale trades
    ///    are deterministically rejected with `stale_run_epoch`).
    /// 4. Cancel source open orders and verify zero unresolved/unknown orders remain (holding
    ///    source paused and blocking target start if any remain unresolved).
    /// 5. Stop source cleanly and start target on the bound instrument with `new_run_epoch`.
    pub async fn handover(
        &self,
        from: &str,
        to: &str,
        explicit_instrument: Option<&str>,
        workdir: Option<&Path>,
    ) -> Result<StrategyHandoverResult, CommandError> {
        self.handover_with_options(from, to, explicit_instrument, workdir, None, None)
            .await
    }

    async fn handover_with_options(
        &self,
        from: &str,
        to: &str,
        explicit_instrument: Option<&str>,
        workdir: Option<&Path>,
        host_bin_override: Option<PathBuf>,
        timeout_override: Option<Duration>,
    ) -> Result<StrategyHandoverResult, CommandError> {
        let total_budget = timeout_override.unwrap_or(HANDOVER_DAEMON_TIMEOUT);
        let handover_deadline = Instant::now() + total_budget;
        // Reserve a tail margin for source stop + target startup confirmation when running under
        // the production budget so a slow cancellation always aborts fail-closed BEFORE stopping
        // the source or exceeding the daemon handover budget.
        let cancel_reserve = if total_budget > Duration::from_secs(6) {
            Duration::from_secs(3)
        } else {
            Duration::ZERO
        };
        let cancel_deadline = handover_deadline
            .checked_sub(cancel_reserve)
            .unwrap_or(handover_deadline);
        // Step 1: Resolve source strategy uniquely and guard against concurrent handovers.
        let (
            from_run_id,
            from_instrument_id,
            old_run_epoch,
            from_candle_interval,
            from_workdir,
            from_tx,
            from_epoch_gate,
            _handover_guard,
        ) = {
            let mut runs = timeout_at(handover_deadline, self.runs.lock())
                .await
                .map_err(|_| {
                    error(
                        "handover_timeout",
                        "Handover timed out waiting for strategy registry lock; source strategy left untouched",
                    )
                })?;
            let run = select_run(&runs.entries, from)?;
            let status = run.status.borrow();
            if !matches!(status.state, StrategyState::Running | StrategyState::Paused) {
                return Err(error(
                    "invalid_strategy_state",
                    format!(
                        "Source strategy run {} is {}; handover requires a running or paused strategy",
                        status.run_id,
                        status.state.as_str()
                    ),
                ));
            }
            if runs.active_handovers.contains(&status.run_id) {
                return Err(error(
                    "handover_in_progress",
                    format!(
                        "Handover is already in progress for strategy run {}",
                        status.run_id
                    ),
                ));
            }
            let inst_id = status.instrument_id.ok_or_else(|| {
                error(
                    "invalid_strategy_state",
                    format!(
                        "Source strategy run {} has no bound instrument",
                        status.run_id
                    ),
                )
            })?;
            let run_id = status.run_id.clone();
            let old_epoch = status.run_epoch.max(1);
            let candle_interval = run.candle_interval.clone();
            let workdir = run.workdir.clone();
            let tx = run.commands.clone();
            let epoch_gate = Arc::clone(&run.epoch_gate);
            drop(status);
            runs.active_handovers.insert(run_id.clone());
            let guard = HandoverGuard::new(Rc::clone(&self.runs), run_id.clone());
            (
                run_id,
                inst_id,
                old_epoch,
                candle_interval,
                workdir,
                tx,
                epoch_gate,
                guard,
            )
        };
        let from_strategy_id = StrategyId::from(format!("VELO-STRAT-{from_run_id}").as_str());

        let target_selector = explicit_instrument
            .map(str::to_owned)
            .unwrap_or_else(|| from_instrument_id.to_string());
        let target_instrument = self.resolve_instrument(&target_selector)?;
        let target_instrument_id = target_instrument.id();

        let target_candle = if self.backend.is_historical() {
            None
        } else {
            from_candle_interval.clone()
        };
        let target_bar_type = target_candle
            .as_deref()
            .map(|interval| parse_candle_bar_type(target_instrument_id, interval))
            .transpose()?;

        // Step 2: Stage AND validate target strategy (including subprocess Ready handshake!)
        // BEFORE freezing or modifying source, strictly bounded by `handover_deadline`.
        let to_name = to.strip_suffix(".ts").unwrap_or(to);
        if !valid_strategy_name(to_name) {
            return Err(error(
                "invalid_strategy_name",
                "Enter a strategy name from the local strategy directory",
            ));
        }
        let effective_workdir = workdir.map(Path::to_path_buf).or(from_workdir);
        let strategy_name_owned = to_name.to_owned();
        let wd_for_stage = effective_workdir.clone();
        let stage_task = tokio::task::spawn_blocking(move || {
            let wd = wd_for_stage
                .as_deref()
                .map(resolve_start_workdir)
                .transpose()?;
            let (staged, hash) =
                stage_source(&strategy_name_owned, wd.as_deref()).map_err(|failure| {
                    error(
                        "strategy_load_failed",
                        format!("Could not load {strategy_name_owned}.ts: {failure}"),
                    )
                })?;
            Ok::<_, CommandError>((staged, hash, wd))
        });
        let (staged, target_hash, resolved_workdir) = timeout_at(handover_deadline, stage_task)
            .await
            .map_err(|_| {
                error(
                    "handover_timeout",
                    "Handover timed out while staging target strategy; source strategy left untouched",
                )
            })?
            .map_err(|failure| error("strategy_load_failed", failure.to_string()))??;

        if Instant::now() >= handover_deadline {
            return Err(error(
                "handover_timeout",
                "Handover timed out before target strategy preflight; source strategy left untouched",
            ));
        }

        let host_bin = match host_bin_override {
            Some(path) => path,
            None => {
                let daemon = env::current_exe()
                    .map_err(|failure| error("strategy_host_unavailable", failure.to_string()))?;
                strategy_host_executable(&daemon)?
            }
        };

        // Pre-validate target by spawning its host and completing `WireReply::Ready` handshake
        // (validates TypeScript syntax, SDK imports, params schema, custom commands, indicators)
        // WITHOUT running `on_start` yet, bounded by `handover_deadline` with child cancellation.
        let preflight_cancel = Arc::new(StartupCancel::default());
        let mut preflight_cancel_guard = CancelOnDrop::new(Arc::clone(&preflight_cancel));
        let preflight_res = spawn_and_handshake_with_deadline(
            &host_bin,
            self.backend.environment(),
            staged.source.path(),
            staged.indicators.as_ref().map(|dir| dir.path()),
            self.backend.pending_trade_limit(),
            Some(Arc::clone(&preflight_cancel)),
            Some(handover_deadline),
        )
        .await;
        preflight_cancel_guard.disarm();
        let mut pre_handshake = match preflight_res {
            Ok(handshake) => handshake,
            Err(err) if err.kind() == io::ErrorKind::TimedOut => {
                return Err(error(
                    "handover_timeout",
                    format!(
                        "Handover timed out during target strategy preflight ({err}); source strategy left untouched"
                    ),
                ));
            }
            Err(err) => return Err(error("strategy_load_failed", err.to_string())),
        };

        // Validate bar/indicator requirements before touching source!
        if pre_handshake.indicators.inputs.bar && target_bar_type.is_none() {
            kill_child(&mut pre_handshake.child).await;
            return Err(error(
                "strategy_load_failed",
                "Target strategy bar indicator has no timeframe; source left untouched",
            ));
        }
        for timeframe in &pre_handshake.indicators.timeframes {
            if let Err(err) = parse_candle_bar_type(target_instrument_id, timeframe) {
                kill_child(&mut pre_handshake.child).await;
                return Err(err);
            }
        }

        if Instant::now() >= handover_deadline {
            kill_child(&mut pre_handshake.child).await;
            return Err(error(
                "handover_timeout",
                "Handover timed out before freezing source strategy; source strategy left untouched",
            ));
        }

        // Step 3: Reserve control-queue capacity FIRST so advancing `instrument_epochs`,
        // updating `from_epoch_gate`, and enqueuing `FreezeForHandover` are indivisible.
        // If the bounded control queue is full or closed, abort cleanly with source untouched.
        let freeze_permit = match from_tx.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(())) => {
                kill_child(&mut pre_handshake.child).await;
                return Err(error(
                    "strategy_control_unavailable",
                    "Source strategy control queue is full; handover aborted with source left untouched",
                ));
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                kill_child(&mut pre_handshake.child).await;
                return Err(error(
                    "strategy_control_unavailable",
                    "Source strategy stopped before handover freeze could complete",
                ));
            }
        };

        let new_run_epoch = {
            let mut runs = match timeout_at(handover_deadline, self.runs.lock()).await {
                Ok(guard) => guard,
                Err(_) => {
                    drop(freeze_permit);
                    kill_child(&mut pre_handshake.child).await;
                    return Err(error(
                        "handover_timeout",
                        "Handover timed out waiting for strategy registry lock before freezing source; source strategy left untouched",
                    ));
                }
            };
            if Instant::now() >= handover_deadline {
                drop(runs);
                drop(freeze_permit);
                kill_child(&mut pre_handshake.child).await;
                return Err(error(
                    "handover_timeout",
                    "Handover timed out before freezing source strategy; source strategy left untouched",
                ));
            }
            let next = runs.advance_epoch(target_instrument_id, old_run_epoch);
            if from_instrument_id != target_instrument_id {
                runs.advance_epoch(from_instrument_id, next.saturating_sub(1));
            }
            from_epoch_gate.store(next, Ordering::Release);
            next
        };

        let (reply, completion) = oneshot::channel();
        freeze_permit.send(Control::FreezeForHandover {
            new_epoch: new_run_epoch,
            reply,
        });

        let freeze_deadline = handover_deadline.min(Instant::now() + CONTROL_TIMEOUT);
        let freeze_res: Result<Result<StrategyStatus, CommandError>, CommandError> = async {
            timeout_at(freeze_deadline, completion)
                .await
                .map_err(|_| {
                    error(
                        "strategy_control_timeout",
                        "Timed out freezing source strategy for handover",
                    )
                })?
                .map_err(|_| {
                    error(
                        "strategy_control_unavailable",
                        "Source strategy closed before confirming handover freeze",
                    )
                })
        }
        .await;
        match freeze_res {
            Ok(Ok(_)) => {}
            Ok(Err(err)) | Err(err) => {
                kill_child(&mut pre_handshake.child).await;
                return Err(err);
            }
        }

        // Step 4: Cancel source open orders and native TWAPs within `cancel_deadline`, checking
        // unresolved/unknown orders. CRITICAL SAFETY INVARIANT: On any timeout, failure, or
        // unresolved orders, abort immediately, keep source paused/frozen, kill the unused staged
        // target child, and NEVER proceed to stop source or start target.
        let cancel_res = match &self.backend {
            SupervisorBackend::Live { .. } => {
                let slot = self.backend.live_slot()?;
                slot.ctx
                    .cancel_strategy_orders_for_handover(
                        from_strategy_id,
                        Some(from_instrument_id),
                        cancel_deadline,
                    )
                    .await
            }
            SupervisorBackend::Backtest { jobs, .. } => {
                match timeout_at(
                    cancel_deadline,
                    jobs.cancel_strategy_orders(from_strategy_id, from_instrument_id),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_) => Err(error(
                        "handover_unresolved_orders",
                        "Handover timed out canceling replay strategy orders; source strategy remains paused/frozen.",
                    )),
                }
            }
            SupervisorBackend::OfflinePaperFixture => Ok(0),
            SupervisorBackend::OfflineUnavailable(env) => Err(error(
                "strategy_market_data_unavailable",
                format!("Handover unavailable in offline {env} mode"),
            )),
        };
        let canceled_orders = match cancel_res {
            Ok(count) => count,
            Err(err) => {
                kill_child(&mut pre_handshake.child).await;
                return Err(err);
            }
        };
        if Instant::now() >= handover_deadline {
            kill_child(&mut pre_handshake.child).await;
            return Err(error(
                "handover_unresolved_orders",
                "Handover budget exhausted after cancellation; source strategy remains paused/frozen.",
            ));
        }

        // Step 5a: Cleanly stop source strategy subprocess within the remaining handover deadline.
        let stop_res = match timeout_at(
            handover_deadline,
            send_control(from_tx, ControlAction::Stop),
        )
        .await
        {
            Ok(res) => res,
            Err(_) => Err(error(
                "strategy_control_timeout",
                "Timed out stopping source strategy during handover; target was not started",
            )),
        };
        if let Err(err) = stop_res {
            kill_child(&mut pre_handshake.child).await;
            return Err(err);
        }

        // Step 5b: Start target strategy with the incremented `new_run_epoch` using the staged source.
        // For Replay mode, spawn fresh on the replay OS thread (so its tokio runtime owns the sockets)
        // and clean up the pre-validation child; for Live/Paper/OfflineFixture, reuse `pre_handshake`
        // and await confirmed `StrategyState::Running` (post `on_start` + attach) before reporting success.
        if Instant::now() >= handover_deadline {
            kill_child(&mut pre_handshake.child).await;
            return Err(error(
                "handover_target_start_failed",
                format!(
                    "Source strategy {from_run_id} was cleanly stopped (canceled_orders={canceled_orders}, zero open orders), but handover deadline expired before target strategy {to_name} could start"
                ),
            ));
        }
        let start_res = match &self.backend {
            SupervisorBackend::Backtest { .. } => {
                kill_child(&mut pre_handshake.child).await;
                self.start_staged(
                    to_name,
                    target_instrument,
                    target_candle.as_deref(),
                    target_bar_type,
                    staged,
                    target_hash,
                    resolved_workdir,
                    host_bin,
                    None,
                    new_run_epoch,
                    Some(handover_deadline),
                )
                .await
            }
            SupervisorBackend::Live { .. } | SupervisorBackend::OfflinePaperFixture => {
                self.start_staged(
                    to_name,
                    target_instrument,
                    target_candle.as_deref(),
                    target_bar_type,
                    staged,
                    target_hash,
                    resolved_workdir,
                    host_bin,
                    Some(pre_handshake),
                    new_run_epoch,
                    Some(handover_deadline),
                )
                .await
            }
            SupervisorBackend::OfflineUnavailable(_) => {
                kill_child(&mut pre_handshake.child).await;
                unreachable!("rejected above")
            }
        };
        let to_status = match start_res {
            Ok(status) => status,
            Err(err) => {
                return Err(error(
                    "handover_target_start_failed",
                    format!(
                        "Source strategy {from_run_id} was cleanly stopped (canceled_orders={canceled_orders}, zero open orders), but target strategy {to_name} failed to start: {}",
                        err.message
                    ),
                ));
            }
        };

        self.confirm_handover_target(
            &from_run_id,
            to_name,
            &to_status,
            target_instrument_id,
            new_run_epoch,
            canceled_orders,
            handover_deadline,
        )
        .await?;

        Ok(StrategyHandoverResult {
            from_run_id,
            to_run_id: to_status.run_id,
            instrument_id: target_instrument_id,
            old_run_epoch,
            new_run_epoch,
            canceled_orders,
        })
    }

    #[expect(clippy::too_many_arguments)]
    async fn confirm_handover_target(
        &self,
        from_run_id: &str,
        to_name: &str,
        to_status: &StrategyStatus,
        target_instrument_id: InstrumentId,
        new_run_epoch: u64,
        canceled_orders: usize,
        handover_deadline: Instant,
    ) -> Result<(), CommandError> {
        let confirmed = if to_status.state == StrategyState::Starting {
            let mut status_rx = match timeout_at(handover_deadline, self.runs.lock()).await {
                Ok(runs) => runs
                    .entries
                    .iter()
                    .find(|run| run.status.borrow().run_id == to_status.run_id)
                    .map(|run| run.status.clone()),
                Err(_) => None,
            };
            if let Some(rx) = status_rx.as_mut() {
                let deadline = handover_deadline.min(Instant::now() + CONTROL_TIMEOUT);
                loop {
                    let snap = rx.borrow_and_update().clone();
                    if snap.state != StrategyState::Starting {
                        break Ok(snap);
                    }
                    match timeout_at(deadline, rx.changed()).await {
                        Ok(Ok(())) => continue,
                        Ok(Err(_)) => break Ok(rx.borrow().clone()),
                        Err(_) => {
                            break Err(format!(
                                "timed out waiting for target strategy {} to finish startup",
                                to_status.run_id
                            ));
                        }
                    }
                }
            } else if Instant::now() >= handover_deadline {
                Err(format!(
                    "timed out waiting for target strategy {} to finish startup",
                    to_status.run_id
                ))
            } else {
                Err(format!(
                    "target strategy {} exited before startup confirmation",
                    to_status.run_id
                ))
            }
        } else {
            Ok(to_status.clone())
        };
        match confirmed {
            Ok(snap) if snap.state == StrategyState::Running => Ok(()),
            Ok(snap) => {
                if is_active(snap.state) {
                    self.abort_unconfirmed_handover_target(
                        &to_status.run_id,
                        target_instrument_id,
                        new_run_epoch,
                    )
                    .await;
                } else if let SupervisorBackend::Backtest { jobs, .. } = &self.backend {
                    let to_strategy_id =
                        StrategyId::from(format!("VELO-STRAT-{}", to_status.run_id).as_str());
                    jobs.enqueue_detach_strategy(to_strategy_id).await;
                }
                let detail = snap
                    .last_error
                    .as_deref()
                    .unwrap_or("target strategy did not reach running state");
                Err(error(
                    "handover_target_start_failed",
                    format!(
                        "Source strategy {from_run_id} was cleanly stopped (canceled_orders={canceled_orders}, zero open orders), but target strategy {to_name} (run_id={}) failed during startup (state={}): {detail}",
                        to_status.run_id,
                        snap.state.as_str()
                    ),
                ))
            }
            Err(timeout_msg) => {
                // Fence target's epoch, signal shutdown, kill/reap subprocess, and remove
                // from active runs BEFORE reporting failure so target can never transition to
                // Running or submit orders after handover reports timeout!
                self.abort_unconfirmed_handover_target(
                    &to_status.run_id,
                    target_instrument_id,
                    new_run_epoch,
                )
                .await;
                Err(error(
                    "handover_target_start_failed",
                    format!(
                        "Source strategy {from_run_id} was cleanly stopped (canceled_orders={canceled_orders}, zero open orders), but target strategy {to_name} (run_id={}) failed during startup: {timeout_msg}",
                        to_status.run_id
                    ),
                ))
            }
        }
    }

    async fn abort_unconfirmed_handover_target(
        &self,
        run_id: &str,
        instrument_id: InstrumentId,
        run_epoch: u64,
    ) {
        let (shutdown, supervisor) = {
            let mut runs = self.runs.lock().await;
            let fenced_epoch = runs.advance_epoch(instrument_id, run_epoch);
            let mut found_shutdown = None;
            let mut found_supervisor = None;
            for run in &mut runs.entries {
                if run.status.borrow().run_id == run_id {
                    run.epoch_gate.store(fenced_epoch, Ordering::Release);
                    found_shutdown = run.shutdown.take();
                    found_supervisor = run.supervisor.take();
                    break;
                }
            }
            (found_shutdown, found_supervisor)
        };
        if let Some(tx) = shutdown {
            let _ = tx.send(());
        }
        if let Some(mut handle) = supervisor
            && timeout(Duration::from_secs(2), &mut handle).await.is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
        let owner_epoch = self
            .backend
            .live_slot()
            .map(|slot| slot.ctx.owner_epoch())
            .unwrap_or(1);
        fence_live_smart_orders(&self.backend, strategy_id, owner_epoch, run_epoch);
        cancel_live_smart_orders_on_stop(&self.backend, strategy_id, owner_epoch, run_epoch).await;
        detach_live(&self.backend, true, strategy_id, owner_epoch, run_epoch);
        let mut runs = self.runs.lock().await;
        runs.entries
            .retain(|run| run.status.borrow().run_id != run_id);
    }

    async fn start_target(
        &self,
        target: &str,
        explicit_instrument: Option<&str>,
        session_instrument: Option<&str>,
        candle_interval: Option<&str>,
        workdir: Option<&Path>,
    ) -> Result<StrategyStatus, CommandError> {
        let previous = {
            let runs = self.runs.lock().await;
            runs.entries
                .iter()
                .find_map(|run| {
                    let status = run.status.borrow();
                    (status.run_id == target).then(|| {
                        (
                            status.name.clone(),
                            status.instrument_id,
                            status.state,
                            run.candle_interval.clone(),
                            run.workdir.clone(),
                        )
                    })
                })
                .or_else(|| {
                    runs.stopped
                        .iter()
                        .find(|run| run.run_id == target)
                        .map(|run| {
                            (
                                run.name.clone(),
                                run.instrument_id,
                                StrategyState::Stopped,
                                run.candle_interval.clone(),
                                run.workdir.clone(),
                            )
                        })
                })
        };

        if let Some((name, instrument, state, previous_interval, previous_workdir)) = previous {
            if is_active(state) {
                return Err(error(
                    "invalid_strategy_state",
                    format!(
                        "Strategy run {target} is {}. Stop it before restarting by Run ID.",
                        state.as_str()
                    ),
                ));
            }
            let saved_instrument = instrument.map(|id| id.to_string());
            let selector = explicit_instrument
                .or(saved_instrument.as_deref())
                .or(session_instrument)
                .ok_or_else(instrument_required)?;
            let interval = candle_interval.or(previous_interval.as_deref());
            let start_workdir = previous_workdir.or_else(|| workdir.map(Path::to_path_buf));
            return self.start(&name, selector, interval, start_workdir).await;
        }

        if looks_like_run_id(target) {
            return Err(error(
                "strategy_not_found",
                format!("No strategy run matches {target}"),
            ));
        }

        let selector = explicit_instrument
            .or(session_instrument)
            .ok_or_else(instrument_required)?;
        self.start(
            target,
            selector,
            candle_interval,
            workdir.map(Path::to_path_buf),
        )
        .await
    }

    fn resolve_instrument(&self, selector: &str) -> Result<InstrumentAny, CommandError> {
        match &self.backend {
            SupervisorBackend::OfflineUnavailable(env) => Err(error(
                "strategy_market_data_unavailable",
                format!(
                    "Start velod without --offline to run strategies with live {env} market data"
                ),
            )),
            SupervisorBackend::OfflinePaperFixture => {
                let inst = crate::command::instrument()?;
                let upper = selector.trim().to_ascii_uppercase();
                if inst.raw_symbol().as_str().eq_ignore_ascii_case(&upper)
                    || inst.id().to_string().eq_ignore_ascii_case(selector.trim())
                    || inst.id().symbol.as_str().eq_ignore_ascii_case(&upper)
                {
                    Ok(InstrumentAny::CryptoPerpetual(inst))
                } else {
                    Err(error(
                        "unknown_instrument",
                        format!("Unknown offline instrument {selector:?}"),
                    ))
                }
            }
            SupervisorBackend::Live { .. } => {
                self.backend.live_slot()?.ctx.resolve_instrument(selector)
            }
            SupervisorBackend::Backtest { jobs, .. } => jobs.resolve_instrument(selector),
        }
    }

    async fn start(
        &self,
        target: &str,
        selector: &str,
        candle_interval: Option<&str>,
        workdir: Option<PathBuf>,
    ) -> Result<StrategyStatus, CommandError> {
        let instrument = self.resolve_instrument(selector)?;
        let instrument_id = instrument.id();

        if self.backend.is_historical() && candle_interval.is_some() {
            return Err(error(
                "unsupported_replay_market",
                "Historical L2 backtest/replay has no candle input",
            ));
        }

        let bar_type = candle_interval
            .map(|interval| parse_candle_bar_type(instrument_id, interval))
            .transpose()?;

        let name = target.strip_suffix(".ts").unwrap_or(target);
        if !valid_strategy_name(name) {
            return Err(error(
                "invalid_strategy_name",
                "Enter a strategy name from the local strategy directory",
            ));
        }

        let strategy_name = name.to_owned();
        let (staged, hash, resolved_workdir) = tokio::task::spawn_blocking(move || {
            let wd = workdir.as_deref().map(resolve_start_workdir).transpose()?;
            let (staged, hash) =
                stage_source(&strategy_name, wd.as_deref()).map_err(|failure| {
                    error(
                        "strategy_load_failed",
                        format!("Could not load {strategy_name}.ts: {failure}"),
                    )
                })?;
            Ok::<_, CommandError>((staged, hash, wd))
        })
        .await
        .map_err(|failure| error("strategy_load_failed", failure.to_string()))??;

        let daemon = env::current_exe()
            .map_err(|failure| error("strategy_host_unavailable", failure.to_string()))?;
        let host_bin = strategy_host_executable(&daemon)?;
        let run_epoch = self.runs.lock().await.current_epoch(instrument_id);

        self.start_staged(
            name,
            instrument,
            candle_interval,
            bar_type,
            staged,
            hash,
            resolved_workdir,
            host_bin,
            None,
            run_epoch,
            None,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    async fn start_staged(
        &self,
        name: &str,
        instrument: InstrumentAny,
        candle_interval: Option<&str>,
        bar_type: Option<BarType>,
        staged: StagedStrategy,
        hash: String,
        resolved_workdir: Option<PathBuf>,
        host_bin: PathBuf,
        mut pre_handshake: Option<WireHostHandshake>,
        run_epoch: u64,
        deadline: Option<Instant>,
    ) -> Result<StrategyStatus, CommandError> {
        let instrument_id = instrument.id();
        let started_res = {
            let mut runs = match deadline {
                Some(dl) => match timeout_at(dl, self.runs.lock()).await {
                    Ok(guard) => guard,
                    Err(_) => {
                        if let Some(mut probe) = pre_handshake.take() {
                            kill_child(&mut probe.child).await;
                        }
                        return Err(error(
                            "handover_timeout",
                            "Timed out waiting for strategy registry lock to start target strategy",
                        ));
                    }
                },
                None => self.runs.lock().await,
            };
            if runs.closing {
                Err(error(
                    "strategy_control_unavailable",
                    "The service is shutting down",
                ))
            } else {
                match SystemTime::now().duration_since(UNIX_EPOCH) {
                    Ok(dur) => {
                        let now_ns = dur.as_nanos();
                        runs.last_started = now_ns.max(runs.last_started.saturating_add(1));
                        let started = runs.last_started;
                        let run_id = format!("{}-{started}", std::process::id());
                        Ok((started, run_id))
                    }
                    Err(failure) => Err(error("strategy_clock_failed", failure.to_string())),
                }
            }
        };
        let (started, run_id) = match started_res {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(mut probe) = pre_handshake.take() {
                    kill_child(&mut probe.child).await;
                }
                return Err(err);
            }
        };

        let initial = StrategyStatus {
            name: name.to_owned(),
            instrument_id: Some(instrument_id),
            run_id: run_id.clone(),
            version: hash,
            state: StrategyState::Starting,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            candle_interval: candle_interval.map(str::to_owned),
            recent_logs: Vec::new(),
            last_error: None,
            param_version: 1,
            params: pre_handshake
                .as_ref()
                .map(|h| h.initial_params.clone())
                .unwrap_or_default(),
            param_schema: pre_handshake
                .as_ref()
                .map(|h| h.param_schema.clone())
                .unwrap_or_default(),
            commands: pre_handshake
                .as_ref()
                .map(|h| h.commands.clone())
                .unwrap_or_default(),
            run_epoch,
        };
        let epoch_gate = Arc::new(AtomicU64::new(run_epoch));

        match &self.backend {
            SupervisorBackend::Backtest { jobs, .. } => {
                // Pre-validation handshake used the parent Tokio runtime; terminate that probe
                // child cleanly before spawning the replay subprocess on its dedicated runtime.
                if let Some(mut probe) = pre_handshake {
                    kill_child(&mut probe.child).await;
                }
                // Replay: initialize host on a helper OS thread & mount into ReplayJobManager
                let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
                let pending_limit = self.backend.pending_trade_limit();
                let environment = self.backend.environment();
                let host_bin_clone = host_bin.clone();
                let instrument_clone = instrument.clone();
                let (replay_ctrl_tx, replay_ctrl_rx) = mpsc::unbounded_channel();

                self.start_replay_run_with_controls(
                    jobs,
                    started,
                    initial,
                    candle_interval,
                    resolved_workdir,
                    strategy_id,
                    epoch_gate,
                    Some(replay_ctrl_tx),
                    deadline,
                    move |status_tx, paused, cancel| {
                        let (handler, subscriptions) =
                            SubprocessBacktestStepHandler::spawn_and_start_with_controls(
                                &host_bin_clone,
                                environment,
                                staged,
                                strategy_id,
                                instrument_clone,
                                pending_limit,
                                status_tx,
                                paused,
                                Some(cancel),
                                Some(replay_ctrl_rx),
                            )?;
                        Ok((Box::new(handler), subscriptions))
                    },
                )
                .await
            }
            SupervisorBackend::Live { .. } | SupervisorBackend::OfflinePaperFixture => {
                let (status_tx, status_rx) = watch::channel(initial.clone());
                let (commands, cmd_rx) = mpsc::channel(8);
                let (shutdown_tx, shutdown_rx) = oneshot::channel();
                let backend = self.backend.clone();
                let runs_weak = Rc::downgrade(&self.runs);
                let epoch_gate_run = Arc::clone(&epoch_gate);
                let telemetry = BridgeTelemetry::default();
                let supervisor_telemetry = telemetry.clone();

                let supervisor = tokio::task::spawn_local(async move {
                    let outcome = supervise_async(
                        host_bin,
                        staged,
                        instrument,
                        bar_type,
                        backend,
                        run_id,
                        run_epoch,
                        epoch_gate_run,
                        supervisor_telemetry.clone(),
                        pre_handshake,
                        &status_tx,
                        cmd_rx,
                        shutdown_rx,
                    )
                    .await;
                    status_tx.send_modify(|current| {
                        apply_bridge_drops(current, &supervisor_telemetry);
                    });
                    finish_run(runs_weak, started, status_tx, outcome, false).await;
                });

                self.runs.lock().await.entries.push_front(ManagedRun {
                    started,
                    candle_interval: candle_interval.map(str::to_owned),
                    workdir: resolved_workdir,
                    epoch_gate,
                    status: status_rx,
                    telemetry: Some(telemetry),
                    commands,
                    shutdown: Some(shutdown_tx),
                    supervisor: Some(supervisor),
                });
                Ok(initial)
            }
            SupervisorBackend::OfflineUnavailable(_) => {
                unreachable!("rejected in resolve_instrument")
            }
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    #[expect(clippy::too_many_arguments)]
    async fn start_replay_run<F>(
        &self,
        jobs: &Arc<ReplayJobManager>,
        started: u128,
        initial: StrategyStatus,
        candle_interval: Option<&str>,
        resolved_workdir: Option<PathBuf>,
        strategy_id: StrategyId,
        spawn_fn: F,
    ) -> Result<StrategyStatus, CommandError>
    where
        F: FnOnce(
                watch::Sender<StrategyStatus>,
                Arc<AtomicBool>,
                Arc<StartupCancel>,
            )
                -> io::Result<(Box<dyn BacktestStepHandler + Send>, BridgeSubscriptions)>
            + Send
            + 'static,
    {
        let epoch_gate = Arc::new(AtomicU64::new(initial.run_epoch.max(1)));
        self.start_replay_run_with_controls(
            jobs,
            started,
            initial,
            candle_interval,
            resolved_workdir,
            strategy_id,
            epoch_gate,
            None,
            None,
            spawn_fn,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    async fn start_replay_run_with_controls<F>(
        &self,
        jobs: &Arc<ReplayJobManager>,
        started: u128,
        initial: StrategyStatus,
        candle_interval: Option<&str>,
        resolved_workdir: Option<PathBuf>,
        strategy_id: StrategyId,
        epoch_gate: Arc<AtomicU64>,
        replay_ctrl_tx: Option<mpsc::UnboundedSender<ReplayHostControl>>,
        deadline: Option<Instant>,
        spawn_fn: F,
    ) -> Result<StrategyStatus, CommandError>
    where
        F: FnOnce(
                watch::Sender<StrategyStatus>,
                Arc<AtomicBool>,
                Arc<StartupCancel>,
            )
                -> io::Result<(Box<dyn BacktestStepHandler + Send>, BridgeSubscriptions)>
            + Send
            + 'static,
    {
        let (status_tx, status_rx) = watch::channel(initial);
        let paused = Arc::new(AtomicBool::new(false));
        let cancel = Arc::new(StartupCancel::default());
        let (done_tx, done_rx) = oneshot::channel();

        {
            let mut runs = match deadline {
                Some(dl) => timeout_at(dl, self.runs.lock()).await.map_err(|_| {
                    error(
                        "handover_timeout",
                        "Timed out waiting for strategy registry lock before starting replay target",
                    )
                })?,
                None => self.runs.lock().await,
            };
            if runs.closing {
                return Err(error(
                    "strategy_control_unavailable",
                    "The service is shutting down",
                ));
            }
            runs.pending_replay_starts.insert(
                started,
                PendingReplayStart {
                    cancel: Arc::clone(&cancel),
                    done: done_rx,
                },
            );
        }

        let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancel));
        let (spawn_tx, spawn_rx) = oneshot::channel();
        let status_tx_clone = status_tx.clone();
        let paused_clone = Arc::clone(&paused);
        let cancel_clone = Arc::clone(&cancel);
        let spawn_thread = std::thread::Builder::new()
            .name("velo-strat-spawn".into())
            .spawn(move || {
                let _done_guard = NotifyOnDrop(Some(done_tx));
                let res = spawn_fn(status_tx_clone, paused_clone, cancel_clone);
                let _ = spawn_tx.send(res);
            });
        if let Err(err) = spawn_thread {
            cancel_guard.disarm();
            self.runs
                .lock()
                .await
                .pending_replay_starts
                .remove(&started);
            return Err(error("strategy_start_failed", err.to_string()));
        }

        let spawn_result = match deadline {
            Some(dl) => match timeout_at(dl, spawn_rx).await {
                Ok(res) => res,
                Err(_) => {
                    cancel.cancel();
                    cancel_guard.disarm();
                    let runs_cleanup = Rc::clone(&self.runs);
                    tokio::task::spawn_local(async move {
                        runs_cleanup
                            .lock()
                            .await
                            .pending_replay_starts
                            .remove(&started);
                    });
                    return Err(error(
                        "handover_timeout",
                        "Timed out starting replay target strategy",
                    ));
                }
            },
            None => spawn_rx.await,
        };
        cancel_guard.disarm();

        // Hold `runs` lock across the closing check, mounting into `jobs`, and inserting into
        // `runs.entries` so `shutdown()` can never race past a returning replay startup.
        let mut runs = match deadline {
            Some(dl) => match timeout_at(dl, self.runs.lock()).await {
                Ok(guard) => guard,
                Err(_) => {
                    drop(spawn_result);
                    let runs_cleanup = Rc::clone(&self.runs);
                    tokio::task::spawn_local(async move {
                        runs_cleanup
                            .lock()
                            .await
                            .pending_replay_starts
                            .remove(&started);
                    });
                    return Err(error(
                        "handover_timeout",
                        "Timed out waiting for strategy registry lock before mounting replay target",
                    ));
                }
            },
            None => self.runs.lock().await,
        };
        runs.pending_replay_starts.remove(&started);
        if runs.closing || cancel.is_cancelled() {
            // Explicitly drop any constructed handler before returning so no child or strategy
            // is ever mounted or published as Running after shutdown begins.
            drop(spawn_result);
            return Err(error(
                "strategy_control_unavailable",
                "The service is shutting down",
            ));
        }

        let (handler, subscriptions) = spawn_result
            .map_err(|_| {
                error(
                    "strategy_start_failed",
                    "Strategy host startup thread exited unexpectedly",
                )
            })?
            .map_err(|e| error("strategy_start_failed", e.to_string()))?;

        let telemetry = BridgeTelemetry::default();
        let telemetry_check = telemetry.clone();
        let activation_gate = if deadline.is_some() {
            velod::bridge::MountActivationGate::pending()
        } else {
            velod::bridge::MountActivationGate::committed()
        };
        let mounted = MountedBacktestStrategy {
            strategy_id,
            handler: MountedHandler::Ready {
                subscriptions,
                handler,
            },
            telemetry,
            activation_gate: activation_gate.clone(),
        };
        if deadline.is_some_and(|dl| Instant::now() >= dl) {
            activation_gate.cancel();
            drop(mounted);
            return Err(error(
                "handover_timeout",
                "Timed out before mounting replay target strategy",
            ));
        }
        // Keep `activation_gate` strictly in `PENDING` throughout mount, status transition, and
        // final validation so no startup order can flush and no market frame can step before the
        // single atomic commit point right before returning `Ok(Running)`.
        let mount_res = match deadline {
            Some(dl) => match timeout_at(
                dl,
                jobs.mount_strategy_with_gate(mounted, activation_gate.clone()),
            )
            .await
            {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => {
                    activation_gate.cancel();
                    Err(err)
                }
                Err(_) => {
                    activation_gate.cancel();
                    jobs.enqueue_detach_strategy(strategy_id).await;
                    Err(error(
                        "handover_timeout",
                        "Timed out mounting replay target strategy into replay engine",
                    ))
                }
            },
            None => {
                jobs.mount_strategy_with_gate(mounted, activation_gate.clone())
                    .await
            }
        };
        mount_res?;

        if let Some(fault_msg) = telemetry_check.fault.lock().unwrap().clone() {
            status_tx.send_modify(|s| {
                s.state = StrategyState::Faulted;
                s.last_error = Some(bounded_message(&fault_msg));
            });
        }

        status_tx.send_modify(|s| {
            if s.state == StrategyState::Starting {
                s.state = StrategyState::Running;
            }
            s.candle_interval = None;
        });

        let (commands, mut cmd_rx) = mpsc::channel::<Control>(8);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let paused_ctrl = Arc::clone(&paused);
        let status_ctrl = status_tx.clone();
        let runs_weak = Rc::downgrade(&self.runs);
        let jobs_ctrl = Arc::clone(jobs);
        let epoch_gate_ctrl = Arc::clone(&epoch_gate);
        let supervisor = tokio::task::spawn_local(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => {
                        status_ctrl.send_modify(|s| {
                            if is_active(s.state) {
                                s.state = StrategyState::Stopped;
                            }
                        });
                        break;
                    }
                    ctrl = cmd_rx.recv() => {
                        let Some(control) = ctrl else { break };
                        let cur = status_ctrl.borrow().state;
                        match control {
                            Control::Lifecycle { action: ControlAction::Pause, reply } if cur == StrategyState::Running => {
                                paused_ctrl.store(true, Ordering::Release);
                                let _ = jobs_ctrl.pause_strategy(strategy_id).await;
                                status_ctrl.send_modify(|s| s.state = StrategyState::Paused);
                                let _ = reply.send(Ok(status_ctrl.borrow().clone()));
                            }
                            Control::Lifecycle { action: ControlAction::Resume, reply } if cur == StrategyState::Paused => {
                                let (run_id, run_epoch) = {
                                    let snap = status_ctrl.borrow();
                                    (snap.run_id.clone(), snap.run_epoch.max(1))
                                };
                                let gate_epoch = epoch_gate_ctrl.load(Ordering::Acquire);
                                if gate_epoch != run_epoch {
                                    let _ = reply.send(Err(error(
                                        "handover_frozen",
                                        format!(
                                            "Strategy run {run_id} is frozen by an incomplete handover (run_epoch={run_epoch}, current_epoch={gate_epoch}); resolve any pending orders and retry `handover` or run `strat stop`"
                                        ),
                                    )));
                                } else {
                                    paused_ctrl.store(false, Ordering::Release);
                                    let _ = jobs_ctrl.resume_strategy(strategy_id).await;
                                    status_ctrl.send_modify(|s| s.state = StrategyState::Running);
                                    let _ = reply.send(Ok(status_ctrl.borrow().clone()));
                                }
                            }
                            Control::Lifecycle { action: ControlAction::Stop, reply } => {
                                paused_ctrl.store(true, Ordering::Release);
                                let _ = jobs_ctrl.detach_strategy(strategy_id).await;
                                status_ctrl.send_modify(|s| s.state = StrategyState::Stopped);
                                let st = status_ctrl.borrow().clone();
                                let _ = reply.send(Ok(st.clone()));
                                if let Some(runs) = runs_weak.upgrade() {
                                    runs.lock().await.record_stop(started, &st, true);
                                }
                                break;
                            }
                            Control::FreezeForHandover { new_epoch, reply }
                                if matches!(cur, StrategyState::Running | StrategyState::Paused) =>
                            {
                                paused_ctrl.store(true, Ordering::Release);
                                epoch_gate_ctrl.store(new_epoch, Ordering::Release);
                                status_ctrl.send_modify(|s| s.state = StrategyState::Paused);
                                let _ = reply.send(Ok(status_ctrl.borrow().clone()));
                            }
                            Control::UpdateParams { updates, expected_version, reply }
                                if matches!(cur, StrategyState::Running | StrategyState::Paused) =>
                            {
                                if let Some(tx) = &replay_ctrl_tx {
                                    let shared_reply: SharedReply<StrategyStatus> =
                                        Arc::new(std::sync::Mutex::new(Some(reply)));
                                    if tx
                                        .send(ReplayHostControl::UpdateParams {
                                            updates,
                                            expected_version,
                                            reply: Arc::clone(&shared_reply),
                                        })
                                        .is_ok()
                                    {
                                        match jobs_ctrl.poll_strategy_controls(strategy_id).await {
                                            Ok(()) => send_shared_reply(
                                                &shared_reply,
                                                Err(error(
                                                    "strategy_control_unavailable",
                                                    "Replay strategy is no longer active",
                                                )),
                                            ),
                                            Err(err) => send_shared_reply(&shared_reply, Err(err)),
                                        }
                                    } else {
                                        send_shared_reply(
                                            &shared_reply,
                                            Err(error(
                                                "strategy_control_unavailable",
                                                "Replay strategy stopped before confirming the parameter update",
                                            )),
                                        );
                                    }
                                } else {
                                    let _ = reply.send(Err(error(
                                        "strategy_control_unavailable",
                                        "Replay strategy does not accept runtime controls",
                                    )));
                                }
                            }
                            Control::InvokeCommand { command, args, allow_trades, reply }
                                if matches!(cur, StrategyState::Running | StrategyState::Paused) =>
                            {
                                if let Some(tx) = &replay_ctrl_tx {
                                    let pre_mounted = jobs_ctrl.is_pre_mounted(strategy_id).await;
                                    // Pre-mounted replay strategies are not attached to an active
                                    // BacktestEngine yet and remain read-only until `replay start`.
                                    let effective =
                                        allow_trades && cur == StrategyState::Running && !pre_mounted;
                                    let shared_reply: SharedReply<StrategyCommandExecution> =
                                        Arc::new(std::sync::Mutex::new(Some(reply)));
                                    if tx
                                        .send(ReplayHostControl::InvokeCommand {
                                            command,
                                            args,
                                            allow_trades: effective,
                                            reply: Arc::clone(&shared_reply),
                                        })
                                        .is_ok()
                                    {
                                        match jobs_ctrl.poll_strategy_controls(strategy_id).await {
                                            Ok(()) => send_shared_reply(
                                                &shared_reply,
                                                Err(error(
                                                    "strategy_control_unavailable",
                                                    "Replay strategy is no longer active",
                                                )),
                                            ),
                                            Err(err) => send_shared_reply(&shared_reply, Err(err)),
                                        }
                                    } else {
                                        send_shared_reply(
                                            &shared_reply,
                                            Err(error(
                                                "strategy_control_unavailable",
                                                "Replay strategy stopped before completing the custom command",
                                            )),
                                        );
                                    }
                                } else {
                                    let _ = reply.send(Err(error(
                                        "strategy_control_unavailable",
                                        "Replay strategy does not accept custom commands",
                                    )));
                                }
                            }
                            Control::Lifecycle { reply, .. }
                            | Control::FreezeForHandover { reply, .. }
                            | Control::UpdateParams { reply, .. } => {
                                let _ = reply.send(Err(error(
                                    "invalid_strategy_state",
                                    "This control does not apply to the current strategy state",
                                )));
                            }
                            Control::InvokeCommand { reply, .. } => {
                                let _ = reply.send(Err(error(
                                    "invalid_strategy_state",
                                    "This control does not apply to the current strategy state",
                                )));
                            }
                        }
                    }
                }
            }
        });

        let current = status_rx.borrow().clone();
        if let Some(dl) = deadline {
            // Single atomic handover confirmation & activation commit point:
            // `activation_gate` is still `PENDING`, so zero startup orders have flushed and zero
            // market callbacks have run. Commit `PENDING -> COMMITTED` ONLY when the final status
            // is `Running`, no fault occurred, service is not closing, and deadline has not expired.
            let bridge_faulted = telemetry_check.fault.lock().unwrap().is_some();
            if runs.closing || Instant::now() >= dl {
                activation_gate.cancel();
                let _ = shutdown_tx.send(());
                supervisor.abort();
                jobs.enqueue_detach_strategy(strategy_id).await;
                return Err(error(
                    "handover_timeout",
                    "Handover deadline expired before replay target activation could commit",
                ));
            }
            if bridge_faulted || current.state != StrategyState::Running {
                activation_gate.cancel();
                let _ = shutdown_tx.send(());
                supervisor.abort();
                jobs.enqueue_detach_strategy(strategy_id).await;
                return Ok(current);
            }
            if !activation_gate.try_commit() {
                let _ = shutdown_tx.send(());
                supervisor.abort();
                jobs.enqueue_detach_strategy(strategy_id).await;
                return Err(error(
                    "handover_timeout",
                    "Replay target activation gate was cancelled before commit",
                ));
            }
        }
        runs.entries.push_front(ManagedRun {
            started,
            candle_interval: candle_interval.map(str::to_owned),
            workdir: resolved_workdir,
            epoch_gate,
            status: status_rx,
            telemetry: None,
            commands,
            shutdown: Some(shutdown_tx),
            supervisor: Some(supervisor),
        });
        Ok(current)
    }

    async fn control(
        &self,
        target: &str,
        action: ControlAction,
    ) -> Result<Vec<StrategyStatus>, CommandError> {
        let targets: Vec<_> = {
            let runs = self.runs.lock().await;
            if target == "*" {
                runs.entries
                    .iter()
                    .filter_map(|run| {
                        let status = run.status.borrow();
                        action
                            .applies_to(status.state)
                            .then(|| (status.run_id.clone(), run.commands.clone()))
                    })
                    .collect()
            } else {
                let run = select_run(&runs.entries, target)?;
                let status = run.status.borrow();
                if !action.applies_to(status.state) {
                    return Err(error(
                        "invalid_strategy_state",
                        format!(
                            "Strategy run {} is {}",
                            status.run_id,
                            status.state.as_str()
                        ),
                    ));
                }
                vec![(status.run_id.clone(), run.commands.clone())]
            }
        };

        if targets.is_empty() {
            return Ok(Vec::new());
        }

        if targets.len() == 1 {
            let (_, tx) = targets.into_iter().next().unwrap();
            let status = send_control(tx, action).await?;
            return Ok(vec![status]);
        }

        let total = targets.len();
        let results = join_all(
            targets
                .into_iter()
                .map(|(id, tx)| async move { (id, send_control(tx, action).await) }),
        )
        .await;
        let mut confirmed = Vec::new();
        let mut failed = Vec::new();
        for (id, res) in results {
            match res {
                Ok(status) => confirmed.push(status),
                Err(err) => failed.push(format!("{id}: {}", err.message)),
            }
        }
        if !failed.is_empty() {
            return Err(error(
                "strategy_control_incomplete",
                format!(
                    "Confirmed {} of {total} strategy controls; failed: {}",
                    confirmed.len(),
                    failed.join("; ")
                ),
            ));
        }
        Ok(confirmed)
    }
}

async fn finish_run(
    runs: std::rc::Weak<Mutex<RunRegistry>>,
    started: u128,
    status: watch::Sender<StrategyStatus>,
    outcome: io::Result<Option<ControlReply>>,
    keep_status: bool,
) {
    match outcome {
        Ok(reply) => {
            status.send_modify(|current| {
                current.state = StrategyState::Stopped;
                current.last_error = None;
            });
            let final_status = status.borrow().clone();
            if let Some(runs) = runs.upgrade() {
                runs.lock()
                    .await
                    .record_stop(started, &final_status, keep_status);
            }
            if let Some(reply) = reply {
                let _ = reply.send(Ok(final_status));
            }
        }
        Err(failure) => {
            status.send_modify(|current| {
                current.state = StrategyState::Faulted;
                current.last_error = Some(bounded_message(&failure.to_string()));
            });
            if let Some(runs) = runs.upgrade() {
                runs.lock().await.record_finish(started);
            }
        }
    }
}

#[expect(clippy::too_many_arguments)]
async fn supervise_async(
    executable: PathBuf,
    staged: StagedStrategy,
    instrument: InstrumentAny,
    bar_type: Option<BarType>,
    backend: SupervisorBackend,
    run_id: String,
    run_epoch: u64,
    epoch_gate: Arc<AtomicU64>,
    telemetry: BridgeTelemetry,
    pre_handshake: Option<WireHostHandshake>,
    status: &watch::Sender<StrategyStatus>,
    mut commands: mpsc::Receiver<Control>,
    mut stopping: oneshot::Receiver<()>,
) -> io::Result<Option<ControlReply>> {
    let instrument_id = instrument.id();
    let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
    let frozen_flag = Arc::new(AtomicBool::new(false));
    let live_owner_epoch = backend
        .live_slot()
        .map(|slot| slot.ctx.owner_epoch())
        .unwrap_or(1);

    let mut attached_live_strategy = false;
    let startup = {
        let start = async {
            let handshake = match pre_handshake {
                Some(h) => h,
                None => {
                    spawn_and_handshake(
                        &executable,
                        backend.environment(),
                        staged.source.path(),
                        staged.indicators.as_ref().map(|dir| dir.path()),
                        backend.pending_trade_limit(),
                        None,
                    )
                    .await?
                }
            };
            let callbacks = handshake.callbacks;
            let indicators = handshake.indicators.clone();
            let param_schema = handshake.param_schema.clone();
            let initial_params = handshake.initial_params.clone();
            let registered_commands = handshake.commands.clone();
            let mut host = AsyncHost::from_handshake(
                handshake,
                strategy_id,
                live_owner_epoch,
                instrument.clone(),
                backend.clone(),
                run_epoch,
                Arc::clone(&epoch_gate),
            );
            status.send_modify(|current| {
                current.param_version = 1;
                current.params = initial_params;
                current.param_schema = param_schema;
                current.commands = registered_commands;
                current.run_epoch = run_epoch;
            });
            let execution_callbacks = host.execution_callbacks;
            if indicators.inputs.bar && bar_type.is_none() {
                let _ = host.terminate().await;
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Strategy bar indicator has no timeframe; pass `candle <interval>`",
                ));
            }
            let mut indicator_bars = BTreeMap::new();
            for timeframe in indicators.timeframes {
                let bt = match parse_candle_bar_type(instrument_id, &timeframe) {
                    Ok(bt) => bt,
                    Err(e) => {
                        let _ = host.terminate().await;
                        return Err(io::Error::new(io::ErrorKind::InvalidInput, e.message));
                    }
                };
                indicator_bars.insert(timeframe, bt);
            }
            let subscribed = StrategyMarketCallbacks {
                quote: callbacks.quote || indicators.inputs.quote,
                trade: callbacks.trade || indicators.inputs.trade,
                book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
                bar: bar_type.is_some() && (callbacks.bar || indicators.inputs.bar),
            };
            if !subscribed.bar {
                status.send_modify(|current| current.candle_interval = None);
            }

            let bound_bar_type = subscribed.bar.then_some(bar_type).flatten();
            let bar_type_table = build_bar_type_table(bound_bar_type, &indicator_bars);
            let all_bars = bar_type_table.clone();

            let start_capabilities = host.start_capabilities();
            let startup_logs = match host
                .callback(WireRequest::Start {
                    instrument_id,
                    bar_type: bound_bar_type,
                    indicator_bars,
                    bar_type_table,
                    initial_params: BTreeMap::new(),
                    capabilities: start_capabilities,
                })
                .await
            {
                Ok(logs) => logs,
                Err(err) => {
                    let _ = host.terminate().await;
                    return Err(err);
                }
            };

            let (stream, exec_stream) = match &backend {
                SupervisorBackend::Live { .. } => {
                    let slot = match backend.live_slot() {
                        Ok(slot) => slot,
                        Err(e) => {
                            let _ = host.terminate().await;
                            return Err(io::Error::other(e.message));
                        }
                    };
                    let ctx = slot.ctx;
                    let current_owner_epoch = ctx.owner_epoch();
                    host.owner_epoch = current_owner_epoch;
                    let (market_tx, market_rx) = mpsc::channel(LIVE_MARKET_CHANNEL_CAPACITY);
                    let (bar_tx, bar_rx) = if all_bars.is_empty() {
                        (None, None)
                    } else {
                        let (tx, rx) = mpsc::channel(LIVE_BAR_CHANNEL_CAPACITY);
                        (Some(tx), Some(rx))
                    };
                    let (exec_tx, exec_rx) = mpsc::unbounded_channel();
                    let exec_tx_for_ctx = exec_tx.clone();
                    let subs = BridgeSubscriptions {
                        instrument_id,
                        quotes: subscribed.quote,
                        trades: subscribed.trade,
                        book_deltas: subscribed.book_deltas,
                        bar_types: all_bars,
                    };
                    let identity = StrategyInstanceIdentity {
                        owner_strategy_id: strategy_id,
                        owner_epoch: current_owner_epoch,
                        run_epoch,
                    };
                    let mut bridge = VeloStrategyBridge::new_live(
                        strategy_id,
                        subs,
                        market_tx,
                        exec_tx,
                        BridgeLiveWaiters::new(),
                        ctx.risk_gate(),
                        ctx.intent_db(),
                        telemetry.clone(),
                    )
                    .with_instance_filter(InstanceEventFilter {
                        identity: identity.clone(),
                        frozen: Arc::clone(&frozen_flag),
                        stamps: ctx.order_instance_stamps(),
                        smart_orders_negotiated: host.smart_orders_negotiated,
                    });
                    if let Some(tx) = bar_tx {
                        bridge = bridge.with_live_bar_sender(tx);
                    }
                    if check_run_epoch(run_epoch, &epoch_gate).is_err() {
                        let _ = host.terminate().await;
                        return Ok(StartupOutcome::Stop(None));
                    }
                    ctx.register_strategy_instance(ActiveStrategyInstance {
                        identity,
                        frozen: Arc::clone(&frozen_flag),
                        smart_orders_negotiated: host.smart_orders_negotiated,
                        exec_tx: execution_callbacks.then_some(exec_tx_for_ctx),
                    });
                    if let Err(e) = ctx.attach_strategy(bridge) {
                        ctx.unregister_strategy_instance(
                            strategy_id,
                            current_owner_epoch,
                            run_epoch,
                        );
                        let _ = host.terminate().await;
                        return Err(io::Error::other(e.message));
                    }
                    attached_live_strategy = true;
                    (
                        MarketFeedStream::Live {
                            market_rx,
                            market_closed: false,
                            bar_rx,
                        },
                        execution_callbacks.then_some(exec_rx),
                    )
                }
                SupervisorBackend::OfflinePaperFixture => {
                    let ticks = offline_paper_fixture_ticks(instrument_id, &all_bars);
                    let filtered: VecDeque<BridgeMarketEvent> = ticks
                        .into_iter()
                        .filter(|ev| match ev {
                            BridgeMarketEvent::Quote(_) => subscribed.quote,
                            BridgeMarketEvent::Trade(_) => subscribed.trade,
                            BridgeMarketEvent::BookDeltas(_) => subscribed.book_deltas,
                            BridgeMarketEvent::Bar(_) => !all_bars.is_empty(),
                        })
                        .collect();
                    let group_size = (subscribed.quote as usize)
                        + (subscribed.trade as usize)
                        + (subscribed.book_deltas as usize)
                        + all_bars.len();
                    (
                        MarketFeedStream::Fixture {
                            events: filtered,
                            group_size: group_size.max(1),
                            in_group: 0,
                            next_due: Instant::now(),
                        },
                        None,
                    )
                }
                _ => {
                    let _ = host.terminate().await;
                    return Err(io::Error::other("Invalid backend for async supervisor"));
                }
            };

            Ok::<_, io::Error>(StartupOutcome::Ready(
                Box::new(host),
                stream,
                exec_stream,
                startup_logs,
            ))
        };
        tokio::pin!(start);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopping => break StartupOutcome::Stop(None),
                control = commands.recv() => {
                    let Some(control) = control else { break StartupOutcome::Stop(None) };
                    match control {
                        Control::Lifecycle { action: ControlAction::Stop, reply } => {
                            if !reply.is_closed() {
                                break StartupOutcome::Stop(Some(reply));
                            }
                        }
                        Control::Lifecycle { reply, .. }
                        | Control::FreezeForHandover { reply, .. }
                        | Control::UpdateParams { reply, .. } => {
                            let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                        }
                        Control::InvokeCommand { reply, .. } => {
                            let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                        }
                    }
                }
                result = &mut start => break result?,
            }
        }
    };

    let (mut host, mut feed, mut exec_rx, startup_logs) = match startup {
        StartupOutcome::Ready(host, feed, exec_rx, logs) => (*host, feed, exec_rx, logs),
        StartupOutcome::Stop(reply) => {
            frozen_flag.store(true, Ordering::Release);
            fence_live_smart_orders(&backend, strategy_id, live_owner_epoch, run_epoch);
            cancel_live_smart_orders_on_stop(&backend, strategy_id, live_owner_epoch, run_epoch)
                .await;
            detach_live(
                &backend,
                attached_live_strategy,
                strategy_id,
                live_owner_epoch,
                run_epoch,
            );
            return stop_outcome(reply, Ok(()));
        }
    };

    if check_run_epoch(run_epoch, &epoch_gate).is_err() {
        frozen_flag.store(true, Ordering::Release);
        fence_live_smart_orders(&backend, strategy_id, host.owner_epoch, host.run_epoch);
        cancel_live_smart_orders_on_stop(&backend, strategy_id, host.owner_epoch, host.run_epoch)
            .await;
        detach_live(
            &backend,
            attached_live_strategy,
            strategy_id,
            host.owner_epoch,
            host.run_epoch,
        );
        let _ = host.terminate().await;
        return stop_outcome(None, Ok(()));
    }

    let mut logs = VecDeque::new();
    publish_strategy_status(status, &mut logs, startup_logs, |current| {
        current.state = StrategyState::Running;
    });

    let mut in_flight: TradeTasks = FuturesUnordered::new();

    let loop_result: io::Result<Option<ControlReply>> = async {
        loop {
            let running = status.borrow().state == StrategyState::Running;
            let ready_trade = running && host.ready_trade(&in_flight).is_some();
            let rejected_trade = host.rejected_trade();

            tokio::select! {
                biased;
                _ = &mut stopping => return Ok(None),
                control = commands.recv() => {
                    let Some(control) = control else { return Ok(None) };
                    let state = status.borrow().state;
                    match control {
                        Control::Lifecycle { action, reply } => {
                            if reply.is_closed() { continue; }
                            let next = match action {
                                ControlAction::Pause if state == StrategyState::Running => {
                                    frozen_flag.store(true, Ordering::Release);
                                    pause_live_smart_orders(
                                        &backend,
                                        strategy_id,
                                        host.owner_epoch,
                                        host.run_epoch,
                                    );
                                    for pending in &mut host.pending_trades {
                                        if pending.trade.is_ok() {
                                            pending.trade = Err(error("strategy_paused", "Strategy paused before trade dispatch"));
                                        }
                                    }
                                    StrategyState::Paused
                                }
                                ControlAction::Resume if state == StrategyState::Paused => {
                                    let gate_epoch = host.epoch_gate.load(Ordering::Acquire);
                                    if gate_epoch != host.run_epoch {
                                        let run_id = status.borrow().run_id.clone();
                                        let _ = reply.send(Err(error(
                                            "handover_frozen",
                                            format!(
                                                "Strategy run {run_id} is frozen by an incomplete handover (run_epoch={}, current_epoch={gate_epoch}); resolve any pending orders and retry `handover` or run `strat stop`",
                                                host.run_epoch
                                            ),
                                        )));
                                        continue;
                                    }
                                    frozen_flag.store(false, Ordering::Release);
                                    feed.on_resume();
                                    resume_live_smart_orders(
                                        &backend,
                                        strategy_id,
                                        host.owner_epoch,
                                        host.run_epoch,
                                    );
                                    StrategyState::Running
                                }
                                ControlAction::Stop => {
                                    frozen_flag.store(true, Ordering::Release);
                                    fence_live_smart_orders(
                                        &backend,
                                        strategy_id,
                                        host.owner_epoch,
                                        host.run_epoch,
                                    );
                                    return Ok(Some(reply));
                                }
                                _ => {
                                    let _ = reply.send(Err(error(
                                        "invalid_strategy_state",
                                        "This control does not apply to the current strategy state",
                                    )));
                                    continue;
                                }
                            };
                            status.send_modify(|current| {
                                current.state = next;
                                apply_bridge_drops(current, &telemetry);
                            });
                            let _ = reply.send(Ok(status.borrow().clone()));
                        }
                        Control::FreezeForHandover { new_epoch, reply } => {
                            // Synchronously fence the old instance and its smart orders FIRST
                            // before draining any queued trades or in-flight tasks.
                            frozen_flag.store(true, Ordering::Release);
                            host.epoch_gate.store(new_epoch, Ordering::Release);
                            fence_live_smart_orders(
                                &backend,
                                strategy_id,
                                host.owner_epoch,
                                host.run_epoch,
                            );
                            for pending in &mut host.pending_trades {
                                if pending.trade.is_ok() {
                                    pending.trade = Err(stale_run_epoch_error(host.run_epoch, new_epoch));
                                }
                            }
                            status.send_modify(|current| {
                                current.state = StrategyState::Paused;
                                apply_bridge_drops(current, &telemetry);
                            });
                            // Drain any already-rejected pending trades and in-flight tasks before
                            // confirming freeze so late intents settle deterministically with `stale_run_epoch`.
                            while let Some(idx) = host.rejected_trade() {
                                let (id, err) = host.pop_rejected_trade(idx);
                                let output = host
                                    .trade_result(id, StrategyTradeResult::Error { error: err }, false)
                                    .await?;
                                publish_strategy_status(status, &mut logs, output, |_| {});
                            }
                            while let Some(task) = in_flight.next().await {
                                let (id, res) = task.map_err(io::Error::other)?;
                                let output = host.trade_result(id, res, false).await?;
                                publish_strategy_status(status, &mut logs, output, |_| {});
                            }
                            let _ = reply.send(Ok(status.borrow().clone()));
                        }
                        Control::UpdateParams {
                            updates,
                            expected_version,
                            reply,
                        } => {
                            if reply.is_closed() { continue; }
                            if !matches!(state, StrategyState::Running | StrategyState::Paused) {
                                let _ = reply.send(Err(error(
                                    "invalid_strategy_state",
                                    "Parameters can only be updated while running or paused",
                                )));
                                continue;
                            }
                            match host.update_params(updates, expected_version).await {
                                Ok(Ok((version, params, param_logs))) => {
                                    publish_strategy_status(status, &mut logs, param_logs, |current| {
                                        current.param_version = version;
                                        current.params = params;
                                        apply_bridge_drops(current, &telemetry);
                                    });
                                    let _ = reply.send(Ok(status.borrow().clone()));
                                }
                                Ok(Err(cmd_err)) => {
                                    let _ = reply.send(Err(cmd_err));
                                }
                                Err(io_err) => {
                                    let _ = reply.send(Err(error(
                                        "strategy_control_failed",
                                        bounded_message(&io_err.to_string()),
                                    )));
                                    return Err(io_err);
                                }
                            }
                        }
                        Control::InvokeCommand {
                            command,
                            args,
                            allow_trades,
                            reply,
                        } => {
                            if reply.is_closed() { continue; }
                            if !matches!(state, StrategyState::Running | StrategyState::Paused) {
                                let _ = reply.send(Err(error(
                                    "invalid_strategy_state",
                                    "Custom commands require a running or paused strategy",
                                )));
                                continue;
                            }
                            let effective_allow = allow_trades && state == StrategyState::Running;
                            match host.invoke_command(command.clone(), args, effective_allow).await {
                                Ok(Ok((data, mut cmd_logs, emitted_ids))) => {
                                    // Drain any trades emitted by this custom command through the normal
                                    // trade/risk/run_epoch pipeline so receipts & orders settle cleanly.
                                    if !emitted_ids.is_empty() {
                                        let mut tracked: HashSet<u32> = emitted_ids.into_iter().collect();
                                        let drain_deadline = Instant::now() + CONTROL_TIMEOUT;
                                        while !tracked.is_empty() {
                                            if running {
                                                host.dispatch_ready(strategy_id, &in_flight);
                                            }
                                            if let Some(idx) = host.rejected_trade() {
                                                let (id, err) = host.pop_rejected_trade(idx);
                                                tracked.remove(&id);
                                                let out = host
                                                    .trade_result(
                                                        id,
                                                        StrategyTradeResult::Error { error: err },
                                                        running,
                                                    )
                                                    .await?;
                                                cmd_logs.extend(out);
                                                continue;
                                            }
                                            if in_flight.is_empty() {
                                                break;
                                            }
                                            match timeout_at(drain_deadline, in_flight.next()).await {
                                                Ok(Some(task)) => {
                                                    let (id, res) = task.map_err(io::Error::other)?;
                                                    tracked.remove(&id);
                                                    let out = host.trade_result(id, res, running).await?;
                                                    cmd_logs.extend(out);
                                                }
                                                Ok(None) | Err(_) => break,
                                            }
                                        }
                                    }
                                    publish_strategy_status(status, &mut logs, cmd_logs.clone(), |_| {});
                                    let snap = status.borrow();
                                    let _ = reply.send(Ok(StrategyCommandExecution {
                                        run_id: snap.run_id.clone(),
                                        version: snap.version.clone(),
                                        command,
                                        data,
                                        logs: cmd_logs,
                                    }));
                                }
                                Ok(Err(cmd_err)) => {
                                    let _ = reply.send(Err(cmd_err));
                                }
                                Err(io_err) => {
                                    let _ = reply.send(Err(error(
                                        "strategy_control_failed",
                                        bounded_message(&io_err.to_string()),
                                    )));
                                    return Err(io_err);
                                }
                            }
                        }
                    }
                }
                exit = host.child.wait() => {
                    return Err(io::Error::other(format!("Strategy host exited unexpectedly ({})", exit?)));
                }
                _ = std::future::ready(()), if rejected_trade.is_some() => {
                    let (id, err) = host.pop_rejected_trade(rejected_trade.unwrap());
                    let output = host.trade_result(id, StrategyTradeResult::Error { error: err }, running).await?;
                    publish_strategy_status(status, &mut logs, output, |_| {});
                }
                _ = std::future::ready(()), if ready_trade => {
                    host.dispatch_ready(strategy_id, &in_flight);
                }
                Some(result) = in_flight.next(), if !in_flight.is_empty() => {
                    let (id, res) = result.map_err(io::Error::other)?;
                    let output = host.trade_result(id, res, running).await?;
                    publish_strategy_status(status, &mut logs, output, |_| {});
                }
                exec_ev = async { exec_rx.as_mut().unwrap().recv().await }, if exec_rx.is_some() => {
                    if let Some(ev) = exec_ev
                        && running
                        && !frozen_flag.load(Ordering::Acquire)
                        && check_run_epoch(host.run_epoch, &host.epoch_gate).is_ok()
                        && host.should_deliver_exec_event(&ev)
                    {
                        let output = host
                            .callback(WireRequest::Execution(Box::new(ev)))
                            .await?;
                        publish_strategy_status(status, &mut logs, output, |_| {});
                    }
                }
                mkt_ev = feed.next_market(), if running => {
                    let Some(event) = mkt_ev else {
                        return Ok(None);
                    };
                    let req = match &event {
                        BridgeMarketEvent::Quote(q) => {
                            host.last_quote = Some(*q);
                            WireRequest::Quote(*q)
                        }
                        BridgeMarketEvent::Trade(t) => WireRequest::TradeTick(*t),
                        BridgeMarketEvent::BookDeltas(d) => WireRequest::BookDeltas(d.clone()),
                        BridgeMarketEvent::Bar(b) => WireRequest::Bar(*b),
                    };
                    let output = host.callback(req).await?;
                    publish_strategy_status(status, &mut logs, output, |current| {
                        current.last_error = None;
                        match event {
                            BridgeMarketEvent::Quote(_) => current.quotes_processed += 1,
                            BridgeMarketEvent::Trade(_) => current.trades_processed += 1,
                            BridgeMarketEvent::BookDeltas(_) => current.book_updates_processed += 1,
                            BridgeMarketEvent::Bar(_) => current.bars_processed += 1,
                        }
                        apply_bridge_drops(current, &telemetry);
                    });
                }
            }
        }
    }
    .await;

    frozen_flag.store(true, Ordering::Release);
    fence_live_smart_orders(&backend, strategy_id, host.owner_epoch, host.run_epoch);

    let reply = match loop_result {
        Ok(r) => r,
        Err(e) => {
            cancel_live_smart_orders_on_stop(
                &backend,
                strategy_id,
                host.owner_epoch,
                host.run_epoch,
            )
            .await;
            detach_live(
                &backend,
                attached_live_strategy,
                strategy_id,
                host.owner_epoch,
                host.run_epoch,
            );
            let _ = host.terminate().await;
            return Err(e);
        }
    };

    let (stop_logs, stopped) = host.stop(strategy_id, in_flight).await;
    cancel_live_smart_orders_on_stop(&backend, strategy_id, host.owner_epoch, host.run_epoch).await;
    detach_live(
        &backend,
        attached_live_strategy,
        strategy_id,
        host.owner_epoch,
        host.run_epoch,
    );
    publish_strategy_status(status, &mut logs, stop_logs, |current| {
        apply_bridge_drops(current, &telemetry);
    });
    stop_outcome(reply, stopped)
}

fn pause_live_smart_orders(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if let Ok(slot) = backend.live_slot()
        && let Some(mgr) = slot.ctx.smart_order_manager()
    {
        mgr.pause_strategy_parents(strategy_id, owner_epoch, run_epoch);
    }
}

fn resume_live_smart_orders(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if let Ok(slot) = backend.live_slot()
        && let Some(mgr) = slot.ctx.smart_order_manager()
    {
        mgr.resume_strategy_parents(strategy_id, owner_epoch, run_epoch);
    }
}

fn fence_live_smart_orders(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if let Ok(slot) = backend.live_slot() {
        slot.ctx
            .set_strategy_instance_frozen(strategy_id, owner_epoch, run_epoch, true);
        if let Some(mgr) = slot.ctx.smart_order_manager() {
            mgr.fence_strategy_parents(strategy_id, owner_epoch, run_epoch);
        }
    }
}

async fn cancel_live_smart_orders_on_stop(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if let Ok(slot) = backend.live_slot()
        && let Some(mgr) = slot.ctx.smart_order_manager()
    {
        let deadline = Instant::now() + Duration::from_secs(5);
        let _ = mgr
            .cancel_strategy_parents_for_stop_or_handover(
                strategy_id,
                Some((owner_epoch, run_epoch)),
                deadline,
                false,
                false,
            )
            .await;
    }
}

fn detach_live(
    backend: &SupervisorBackend,
    attached: bool,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
) {
    if attached
        && let Ok(slot) = backend.live_slot()
        && slot
            .ctx
            .unregister_strategy_instance(strategy_id, owner_epoch, run_epoch)
    {
        let _ = slot.ctx.remove_strategy(&strategy_id);
    }
}

enum StartupOutcome {
    Ready(
        Box<AsyncHost>,
        MarketFeedStream,
        Option<mpsc::UnboundedReceiver<StrategyExecutionEvent>>,
        Vec<String>,
    ),
    Stop(Option<ControlReply>),
}

enum MarketFeedStream {
    Live {
        market_rx: mpsc::Receiver<BridgeMarketEvent>,
        market_closed: bool,
        bar_rx: Option<mpsc::Receiver<nautilus_model::data::Bar>>,
    },
    Fixture {
        events: VecDeque<BridgeMarketEvent>,
        group_size: usize,
        in_group: usize,
        next_due: Instant,
    },
}

impl MarketFeedStream {
    fn on_resume(&mut self) {
        if let Self::Fixture { next_due, .. } = self {
            *next_due = Instant::now();
        }
    }

    async fn next_market(&mut self) -> Option<BridgeMarketEvent> {
        match self {
            Self::Live {
                market_rx,
                market_closed,
                bar_rx,
            } => loop {
                match (bar_rx.as_mut(), *market_closed) {
                    (Some(bars), false) => {
                        tokio::select! {
                            biased;
                            bar = bars.recv() => match bar {
                                Some(bar) => return Some(BridgeMarketEvent::Bar(bar)),
                                None => *bar_rx = None,
                            },
                            ev = market_rx.recv() => match ev {
                                Some(ev) => return Some(ev),
                                None => *market_closed = true,
                            },
                        }
                    }
                    (Some(bars), true) => match bars.recv().await {
                        Some(bar) => return Some(BridgeMarketEvent::Bar(bar)),
                        None => {
                            *bar_rx = None;
                            return None;
                        }
                    },
                    (None, false) => match market_rx.recv().await {
                        Some(ev) => return Some(ev),
                        None => {
                            *market_closed = true;
                            return None;
                        }
                    },
                    (None, true) => return None,
                }
            },
            Self::Fixture {
                events,
                group_size,
                in_group,
                next_due,
            } => {
                if events.is_empty() {
                    // Stay pending inside the select arm so Pause/Resume/Stop/Shutdown remain responsive.
                    std::future::pending::<()>().await;
                }
                if *in_group == 0 {
                    tokio::time::sleep_until(*next_due).await;
                }
                let ev = events.pop_front()?;
                *in_group += 1;
                if *in_group >= *group_size {
                    *in_group = 0;
                    *next_due = Instant::now() + FIXTURE_INTERVAL;
                }
                Some(ev)
            }
        }
    }
}

struct QueuedTrade {
    id: u32,
    after: Option<u32>,
    trade: Result<StrategyTrade, CommandError>,
}

type TradeTasks = FuturesUnordered<JoinHandle<(u32, StrategyTradeResult)>>;

fn next_strategy_endpoint(environment: Environment) -> io::Result<Endpoint> {
    let seq = NEXT_HOST_NONCE.fetch_add(1, Ordering::Relaxed);
    let uuid = nautilus_core::UUID4::new().to_string();
    let nonce = format!("{seq}-{}", &uuid[..8]);
    Endpoint::with_namespace(
        environment,
        &format!("strat-{}-{nonce}", std::process::id()),
    )
}

fn generate_wire_token() -> [u8; WIRE_TOKEN_BYTES] {
    let mut token = [0u8; WIRE_TOKEN_BYTES];
    token[..16].copy_from_slice(&nautilus_core::UUID4::new_bytes());
    token[16..].copy_from_slice(&nautilus_core::UUID4::new_bytes());
    token
}

fn constant_time_eq(a: &[u8; WIRE_TOKEN_BYTES], b: &[u8; WIRE_TOKEN_BYTES]) -> bool {
    let mut diff = 0u8;
    for (&lhs, &rhs) in a.iter().zip(b.iter()) {
        diff |= lhs ^ rhs;
    }
    diff == 0
}

fn collect_whitelisted_host_env<F>(
    mut lookup: F,
    include_xdg_runtime_dir: bool,
) -> Vec<(&'static str, OsString)>
where
    F: FnMut(&str) -> Option<OsString>,
{
    const BASE_WHITELIST: &[&str] = &[
        "PATH",
        "SystemRoot",
        "WINDIR",
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
    ];
    let mut out = Vec::with_capacity(BASE_WHITELIST.len() + usize::from(include_xdg_runtime_dir));
    for &name in BASE_WHITELIST {
        if let Some(value) = lookup(name) {
            out.push((name, value));
        }
    }
    if include_xdg_runtime_dir && let Some(value) = lookup("XDG_RUNTIME_DIR") {
        out.push(("XDG_RUNTIME_DIR", value));
    }
    out
}

fn build_strategy_host_command(
    executable: &Path,
    source_path: &Path,
    indicators_path: Option<&Path>,
    pending_trade_limit: usize,
    endpoint: &Endpoint,
    token: &[u8; WIRE_TOKEN_BYTES],
) -> Command {
    let mut command = Command::new(executable);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env_clear()
        .env(RUNNER_MODE_ENV, RUNNER_MODE_STRATEGY_HOST)
        .env(STRATEGY_ENDPOINT_ENV, endpoint.name())
        .env(STRATEGY_TOKEN_ENV, encode_token_hex(token))
        .env(STRATEGY_SOURCE_ENV, source_path)
        .env(STRATEGY_PENDING_TRADES_ENV, pending_trade_limit.to_string())
        .kill_on_drop(true);
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
    }
    if let Some(indicators) = indicators_path {
        command.env(STRATEGY_INDICATORS_ENV, indicators);
    }
    for (name, value) in collect_whitelisted_host_env(|name| env::var_os(name), cfg!(unix)) {
        command.env(name, value);
    }
    command
}

async fn kill_child(child: &mut Child) {
    if let Ok(None) = child.try_wait() {
        let _ = timeout(CALLBACK_TIMEOUT, child.kill()).await;
    }
}

struct WireHostHandshake {
    child: Child,
    reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
    callbacks: StrategyMarketCallbacks,
    indicators: StrategyIndicatorSubscriptions,
    execution_callbacks: bool,
    param_schema: BTreeMap<String, StrategyParamSpec>,
    initial_params: BTreeMap<String, Value>,
    commands: Vec<StrategyCustomCommandSpec>,
    capabilities: BTreeSet<String>,
}

async fn spawn_and_handshake(
    executable: &Path,
    environment: Environment,
    source_path: &Path,
    indicators_path: Option<&Path>,
    pending_trade_limit: usize,
    cancel: Option<Arc<StartupCancel>>,
) -> io::Result<WireHostHandshake> {
    spawn_and_handshake_with_deadline(
        executable,
        environment,
        source_path,
        indicators_path,
        pending_trade_limit,
        cancel,
        None,
    )
    .await
}

async fn spawn_and_handshake_with_deadline(
    executable: &Path,
    environment: Environment,
    source_path: &Path,
    indicators_path: Option<&Path>,
    pending_trade_limit: usize,
    cancel: Option<Arc<StartupCancel>>,
    deadline: Option<Instant>,
) -> io::Result<WireHostHandshake> {
    if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
        return Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "The service is shutting down",
        ));
    }
    if deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "Strategy host startup timed out",
        ));
    }
    let endpoint = next_strategy_endpoint(environment)?;
    let token = generate_wire_token();
    let listener = LocalListener::bind(&endpoint)?;

    let mut command = build_strategy_host_command(
        executable,
        source_path,
        indicators_path,
        pending_trade_limit,
        &endpoint,
        &token,
    );
    let child = command.spawn()?;
    complete_host_handshake_with_deadline(child, listener, token, cancel, deadline).await
}

#[cfg_attr(not(test), allow(dead_code))]
async fn complete_host_handshake(
    child: Child,
    listener: LocalListener,
    token: [u8; WIRE_TOKEN_BYTES],
    cancel: Option<Arc<StartupCancel>>,
) -> io::Result<WireHostHandshake> {
    complete_host_handshake_with_deadline(child, listener, token, cancel, None).await
}

async fn complete_host_handshake_with_deadline(
    mut child: Child,
    mut listener: LocalListener,
    token: [u8; WIRE_TOKEN_BYTES],
    cancel: Option<Arc<StartupCancel>>,
    deadline: Option<Instant>,
) -> io::Result<WireHostHandshake> {
    let now = Instant::now();
    if deadline.is_some_and(|dl| now >= dl) {
        kill_child(&mut child).await;
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "Strategy host startup timed out",
        ));
    }
    let connect_deadline = deadline.map_or(now + HOST_CONNECT_TIMEOUT, |dl| {
        (now + HOST_CONNECT_TIMEOUT).min(dl)
    });
    let start_deadline = deadline.map_or(now + HOST_START_TIMEOUT, |dl| {
        (now + HOST_START_TIMEOUT).min(dl)
    });

    let conn = {
        let accept_and_auth = async {
            let mut conn = listener.accept().await?;
            drop(listener);
            let mut received = [0u8; WIRE_TOKEN_BYTES];
            conn.read_exact(&mut received).await?;
            if !constant_time_eq(&received, &token) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "Strategy host authentication token mismatch",
                ));
            }
            Ok::<_, io::Error>(conn)
        };
        tokio::pin!(accept_and_auth);
        tokio::select! {
            biased;
            accepted = timeout_at(connect_deadline, &mut accept_and_auth) => {
                match accepted {
                    Ok(Ok(conn)) => conn,
                    Ok(Err(err)) => {
                        kill_child(&mut child).await;
                        return Err(err);
                    }
                    Err(_) => {
                        kill_child(&mut child).await;
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "Strategy host connection handshake timed out",
                        ));
                    }
                }
            }
            exit = child.wait() => {
                let status = exit?;
                return Err(io::Error::other(format!(
                    "Strategy host exited during startup ({status})"
                )));
            }
            _ = async {
                if let Some(cancel) = &cancel {
                    cancel.cancelled().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                kill_child(&mut child).await;
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "The service is shutting down",
                ));
            }
        }
    };

    let (read_half, write_half) = tokio::io::split(conn);
    let mut reader = AsyncWireReader::new(read_half);
    let writer = AsyncWireWriter::new(write_half);

    let ready = {
        let read_ready = reader.read_reply();
        tokio::pin!(read_ready);
        tokio::select! {
            biased;
            res = timeout_at(start_deadline, &mut read_ready) => {
                match res {
                    Ok(Ok(Some(reply))) => reply,
                    Ok(Ok(None)) => {
                        kill_child(&mut child).await;
                        return Err(io::Error::other("Strategy host exited during startup"));
                    }
                    Ok(Err(err)) => {
                        kill_child(&mut child).await;
                        return Err(io::Error::other(err));
                    }
                    Err(_) => {
                        kill_child(&mut child).await;
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "Strategy host startup timed out",
                        ));
                    }
                }
            }
            exit = child.wait() => {
                if let Ok(Ok(Some(WireReply::Failed { message }))) =
                    timeout(Duration::from_millis(200), &mut read_ready).await
                {
                    return Err(io::Error::other(message));
                }
                let status = exit?;
                return Err(io::Error::other(format!(
                    "Strategy host exited during startup ({status})"
                )));
            }
            _ = async {
                if let Some(cancel) = &cancel {
                    cancel.cancelled().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                kill_child(&mut child).await;
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "The service is shutting down",
                ));
            }
        }
    };

    let (
        callbacks,
        indicators,
        execution_callbacks,
        param_schema,
        initial_params,
        commands,
        capabilities,
    ) = match ready {
        WireReply::Ready {
            callbacks,
            indicators,
            execution_callbacks,
            param_schema,
            initial_params,
            commands,
            capabilities,
        } => (
            callbacks,
            indicators,
            execution_callbacks,
            param_schema,
            initial_params,
            commands,
            capabilities,
        ),
        WireReply::Failed { message } => {
            kill_child(&mut child).await;
            return Err(io::Error::other(message));
        }
        _ => {
            kill_child(&mut child).await;
            return Err(io::Error::other("Invalid strategy host startup message"));
        }
    };

    Ok(WireHostHandshake {
        child,
        reader,
        writer,
        callbacks,
        indicators,
        execution_callbacks,
        param_schema,
        initial_params,
        commands,
        capabilities,
    })
}

struct AsyncHost {
    child: Child,
    reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
    strategy_id: StrategyId,
    owner_epoch: u64,
    instrument: InstrumentAny,
    backend: SupervisorBackend,
    run_epoch: u64,
    epoch_gate: Arc<AtomicU64>,
    last_trade_id: u32,
    outstanding_trades: HashSet<u32>,
    pending_trades: VecDeque<QueuedTrade>,
    execution_callbacks: bool,
    smart_orders_negotiated: bool,
    runner_advertised_capabilities: BTreeSet<String>,
    last_quote: Option<nautilus_model::data::QuoteTick>,
}

impl AsyncHost {
    fn from_handshake(
        handshake: WireHostHandshake,
        strategy_id: StrategyId,
        owner_epoch: u64,
        instrument: InstrumentAny,
        backend: SupervisorBackend,
        run_epoch: u64,
        epoch_gate: Arc<AtomicU64>,
    ) -> Self {
        let negotiated =
            negotiate_capabilities(&host_default_capabilities(), &handshake.capabilities);
        let smart_orders_negotiated = negotiated.contains(CAPABILITY_SMART_ORDERS);
        Self {
            child: handshake.child,
            reader: handshake.reader,
            writer: handshake.writer,
            strategy_id,
            owner_epoch,
            instrument,
            backend,
            run_epoch,
            epoch_gate,
            last_trade_id: 0,
            outstanding_trades: HashSet::new(),
            pending_trades: VecDeque::new(),
            execution_callbacks: handshake.execution_callbacks,
            smart_orders_negotiated,
            runner_advertised_capabilities: handshake.capabilities,
            last_quote: None,
        }
    }

    fn start_capabilities(&self) -> BTreeSet<String> {
        if self.runner_advertised_capabilities.is_empty() {
            BTreeSet::new()
        } else {
            host_default_capabilities()
        }
    }

    fn should_deliver_exec_event(&self, ev: &StrategyExecutionEvent) -> bool {
        if let Ok(slot) = self.backend.live_slot()
            && slot.ctx.owner_epoch() != self.owner_epoch
        {
            return false;
        }
        if ev.owner().0 != self.strategy_id {
            return false;
        }
        match ev {
            StrategyExecutionEvent::SmartOrderUpdated(smart) => {
                self.smart_orders_negotiated
                    && smart.parent.owner_strategy_id.as_deref() == Some(self.strategy_id.as_str())
                    && smart.parent.owner_epoch == self.owner_epoch
                    && smart.parent.run_epoch == self.run_epoch
            }
            _ => true,
        }
    }

    async fn update_params(
        &mut self,
        updates: BTreeMap<String, Value>,
        expected_version: Option<u64>,
    ) -> io::Result<Result<(u64, BTreeMap<String, Value>, Vec<String>), CommandError>> {
        let mut deadline = Instant::now() + CALLBACK_TIMEOUT;
        let mut query_budget = QUERY_BUDGET;
        timeout_at(
            deadline,
            self.send_callback(WireRequest::UpdateParams {
                updates,
                expected_version,
            }),
        )
        .await
        .map_err(callback_timed_out)??;
        loop {
            let reply = timeout_at(deadline, self.reader.read_reply())
                .await
                .map_err(callback_timed_out)?
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during parameter update"))?;
            match reply {
                WireReply::ParamsUpdated {
                    version,
                    params,
                    logs,
                } => return Ok(Ok((version, params, logs))),
                WireReply::Failed { message } => {
                    if is_fatal_guard_fault(&message)
                        || matches!(self.child.try_wait(), Ok(Some(_)))
                    {
                        return Err(io::Error::other(message));
                    }
                    return Ok(Err(classify_param_error(message)));
                }
                WireReply::Query { id, query } => {
                    let started = Instant::now();
                    let result = if !self.smart_orders_negotiated
                        && query.requires_smart_orders_capability()
                    {
                        StrategyQueryResult::Error {
                            error: error(
                                "unsupported_capability",
                                "Smart orders require negotiated `smart_orders` capability",
                            ),
                        }
                    } else if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            execute_strategy_query(
                                &self.backend,
                                self.strategy_id,
                                self.owner_epoch,
                                self.run_epoch,
                                &self.instrument,
                                query,
                            ),
                        )
                        .await
                        {
                            Ok(Ok(data)) => StrategyQueryResult::Ok { data },
                            Ok(Err(error)) => StrategyQueryResult::Error { error },
                            Err(_) => query_timed_out(),
                        }
                    };
                    let waited = started.elapsed().min(query_budget);
                    query_budget -= waited;
                    deadline += waited;
                    timeout_at(
                        deadline,
                        self.send_callback(WireRequest::QueryResult { id, result }),
                    )
                    .await
                    .map_err(callback_timed_out)??;
                }
                WireReply::Ready { .. }
                | WireReply::Trade { .. }
                | WireReply::Completed { .. }
                | WireReply::CommandCompleted { .. } => {
                    return Err(io::Error::other("Invalid strategy param update response"));
                }
            }
        }
    }

    async fn invoke_command(
        &mut self,
        command: String,
        args: BTreeMap<String, Value>,
        allow_trades: bool,
    ) -> io::Result<Result<(Value, Vec<String>, Vec<u32>), CommandError>> {
        let mut deadline = Instant::now() + CALLBACK_TIMEOUT;
        let mut query_budget = QUERY_BUDGET;
        let mut emitted_trade_ids = Vec::new();
        timeout_at(
            deadline,
            self.send_callback(WireRequest::InvokeCommand {
                command,
                args,
                allow_trades,
            }),
        )
        .await
        .map_err(callback_timed_out)??;
        loop {
            let reply = timeout_at(deadline, self.reader.read_reply())
                .await
                .map_err(callback_timed_out)?
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during custom command"))?;
            match reply {
                WireReply::CommandCompleted { data, logs } => {
                    return Ok(Ok((data, logs, emitted_trade_ids)));
                }
                WireReply::Failed { message } => {
                    let fatal = is_fatal_guard_fault(&message)
                        || matches!(self.child.try_wait(), Ok(Some(_)));
                    if !emitted_trade_ids.is_empty() {
                        let emitted: HashSet<u32> = emitted_trade_ids.iter().copied().collect();
                        self.pending_trades.retain(|req| !emitted.contains(&req.id));
                        if fatal {
                            for id in &emitted {
                                self.outstanding_trades.remove(id);
                            }
                        } else {
                            let cancel_err = error(
                                "strategy_command_failed",
                                "Canceled because custom command failed before returning",
                            );
                            for id in emitted_trade_ids {
                                let _ = self
                                    .trade_result(
                                        id,
                                        StrategyTradeResult::Error {
                                            error: cancel_err.clone(),
                                        },
                                        true,
                                    )
                                    .await?;
                            }
                        }
                    }
                    if fatal {
                        return Err(io::Error::other(message));
                    }
                    return Ok(Err(classify_command_error(message)));
                }
                WireReply::Trade { id, trade, after } => {
                    if id <= self.last_trade_id || after.is_some_and(|dep| dep >= id || dep == 0) {
                        return Err(io::Error::other("Invalid strategy trade request ID"));
                    }
                    self.last_trade_id = id;
                    self.outstanding_trades.insert(id);
                    emitted_trade_ids.push(id);
                    let gated = if !self.smart_orders_negotiated
                        && trade.requires_smart_orders_capability()
                    {
                        Err(error(
                            "unsupported_capability",
                            "Smart orders require negotiated `smart_orders` capability",
                        ))
                    } else {
                        Ok(trade)
                    };
                    self.pending_trades.push_back(QueuedTrade {
                        id,
                        after,
                        trade: gated,
                    });
                }
                WireReply::Query { id, query } => {
                    let started = Instant::now();
                    let result = if !self.smart_orders_negotiated
                        && query.requires_smart_orders_capability()
                    {
                        StrategyQueryResult::Error {
                            error: error(
                                "unsupported_capability",
                                "Smart orders require negotiated `smart_orders` capability",
                            ),
                        }
                    } else if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            execute_strategy_query(
                                &self.backend,
                                self.strategy_id,
                                self.owner_epoch,
                                self.run_epoch,
                                &self.instrument,
                                query,
                            ),
                        )
                        .await
                        {
                            Ok(Ok(data)) => StrategyQueryResult::Ok { data },
                            Ok(Err(error)) => StrategyQueryResult::Error { error },
                            Err(_) => query_timed_out(),
                        }
                    };
                    let waited = started.elapsed().min(query_budget);
                    query_budget -= waited;
                    deadline += waited;
                    timeout_at(
                        deadline,
                        self.send_callback(WireRequest::QueryResult { id, result }),
                    )
                    .await
                    .map_err(callback_timed_out)??;
                }
                WireReply::Ready { .. }
                | WireReply::Completed { .. }
                | WireReply::ParamsUpdated { .. } => {
                    return Err(io::Error::other("Invalid strategy custom command response"));
                }
            }
        }
    }

    async fn callback(&mut self, request: WireRequest) -> io::Result<Vec<String>> {
        let mut deadline = Instant::now() + CALLBACK_TIMEOUT;
        let mut query_budget = QUERY_BUDGET;
        timeout_at(deadline, self.send_callback(request))
            .await
            .map_err(callback_timed_out)??;
        loop {
            let reply = timeout_at(deadline, self.reader.read_reply())
                .await
                .map_err(callback_timed_out)?
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during callback"))?;
            match reply {
                WireReply::Completed { logs } => return Ok(logs),
                WireReply::Failed { message } => return Err(io::Error::other(message)),
                WireReply::Trade { id, trade, after } => {
                    if id <= self.last_trade_id || after.is_some_and(|dep| dep >= id || dep == 0) {
                        return Err(io::Error::other("Invalid strategy trade request ID"));
                    }
                    self.last_trade_id = id;
                    self.outstanding_trades.insert(id);
                    let gated = if !self.smart_orders_negotiated
                        && trade.requires_smart_orders_capability()
                    {
                        Err(error(
                            "unsupported_capability",
                            "Smart orders require negotiated `smart_orders` capability",
                        ))
                    } else {
                        Ok(trade)
                    };
                    self.pending_trades.push_back(QueuedTrade {
                        id,
                        after,
                        trade: gated,
                    });
                }
                WireReply::Query { id, query } => {
                    let started = Instant::now();
                    let result = if !self.smart_orders_negotiated
                        && query.requires_smart_orders_capability()
                    {
                        StrategyQueryResult::Error {
                            error: error(
                                "unsupported_capability",
                                "Smart orders require negotiated `smart_orders` capability",
                            ),
                        }
                    } else if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            execute_strategy_query(
                                &self.backend,
                                self.strategy_id,
                                self.owner_epoch,
                                self.run_epoch,
                                &self.instrument,
                                query,
                            ),
                        )
                        .await
                        {
                            Ok(Ok(data)) => StrategyQueryResult::Ok { data },
                            Ok(Err(error)) => StrategyQueryResult::Error { error },
                            Err(_) => query_timed_out(),
                        }
                    };
                    let waited = started.elapsed().min(query_budget);
                    query_budget -= waited;
                    deadline += waited;
                    timeout_at(
                        deadline,
                        self.send_callback(WireRequest::QueryResult { id, result }),
                    )
                    .await
                    .map_err(callback_timed_out)??;
                }
                WireReply::Ready { .. }
                | WireReply::ParamsUpdated { .. }
                | WireReply::CommandCompleted { .. } => {
                    return Err(io::Error::other("Invalid strategy callback response"));
                }
            }
        }
    }

    async fn send_callback(&mut self, frame: WireRequest) -> io::Result<()> {
        match self.writer.write_request(&frame).await {
            Ok(()) => {
                if let WireRequest::TradeResult { id, .. } = &frame {
                    self.outstanding_trades.remove(id);
                }
                Ok(())
            }
            Err(failure @ WireError::FrameTooLarge { .. }) => {
                let next = match frame {
                    WireRequest::QueryResult { id, .. } => WireRequest::QueryResult {
                        id,
                        result: StrategyQueryResult::Error {
                            error: error(
                                "response_too_large",
                                "The strategy query result exceeds the IPC frame size limit",
                            ),
                        },
                    },
                    WireRequest::TradeResult { id, .. } => WireRequest::TradeResult {
                        id,
                        result: StrategyTradeResult::Error {
                            error: error(
                                "trade_receipt_too_large",
                                "Trade receipt exceeds the IPC frame size limit.",
                            ),
                        },
                    },
                    _ => return Err(io::Error::other(failure)),
                };
                self.writer
                    .write_request(&next)
                    .await
                    .map_err(io::Error::other)?;
                if let WireRequest::TradeResult { id, .. } = &next {
                    self.outstanding_trades.remove(id);
                }
                Ok(())
            }
            Err(failure) => Err(io::Error::other(failure)),
        }
    }

    fn rejected_trade(&self) -> Option<usize> {
        self.pending_trades
            .iter()
            .position(|req| req.trade.is_err())
    }

    fn pop_rejected_trade(&mut self, index: usize) -> (u32, CommandError) {
        let req = self.pending_trades.remove(index).expect("rejected trade");
        (req.id, req.trade.unwrap_err())
    }

    fn ready_trade(&self, in_flight: &TradeTasks) -> Option<usize> {
        if in_flight.len() >= self.backend.pending_trade_limit() {
            return None;
        }
        self.pending_trades.iter().position(|req| {
            req.trade.is_ok()
                && req
                    .after
                    .is_none_or(|dep| !self.outstanding_trades.contains(&dep))
        })
    }

    fn dispatch_ready(&mut self, strategy_id: StrategyId, in_flight: &TradeTasks) {
        while let Some(index) = self.ready_trade(in_flight) {
            let req = self.pending_trades.remove(index).expect("ready trade");
            let id = req.id;
            let trade = req.trade.expect("ok trade");
            let backend = self.backend.clone();
            let instrument = self.instrument.clone();
            let last_quote = self.last_quote;
            let intent_epoch = self.run_epoch;
            let epoch_gate = Arc::clone(&self.epoch_gate);
            in_flight.push(tokio::task::spawn_local(async move {
                let res = if let Err(err) = check_run_epoch(intent_epoch, &epoch_gate) {
                    StrategyTradeResult::Error { error: err }
                } else {
                    match execute_strategy_trade(
                        &backend,
                        strategy_id,
                        &instrument,
                        trade,
                        last_quote,
                        intent_epoch,
                        &epoch_gate,
                    )
                    .await
                    {
                        Ok((data, dependency_succeeded)) => StrategyTradeResult::Ok {
                            data,
                            dependency_succeeded,
                        },
                        Err(error) => StrategyTradeResult::Error { error },
                    }
                };
                (id, res)
            }));
        }
    }

    async fn trade_result(
        &mut self,
        id: u32,
        result: StrategyTradeResult,
        running: bool,
    ) -> io::Result<Vec<String>> {
        let succeeded = matches!(
            &result,
            StrategyTradeResult::Ok {
                dependency_succeeded: true,
                ..
            }
        );
        if !succeeded {
            for pending in &mut self.pending_trades {
                if pending.after == Some(id) && pending.trade.is_ok() {
                    pending.trade = Err(error(
                        "trade_dependency_failed",
                        "Dependent trade was canceled because the prerequisite trade did not succeed",
                    ));
                }
            }
        }
        if !running {
            for pending in &mut self.pending_trades {
                if pending.trade.is_ok() {
                    pending.trade = Err(error(
                        "strategy_paused",
                        "Strategy paused before trade dispatch",
                    ));
                }
            }
        }
        self.callback(WireRequest::TradeResult { id, result }).await
    }

    async fn stop(
        &mut self,
        strategy_id: StrategyId,
        mut in_flight: TradeTasks,
    ) -> (Vec<String>, io::Result<()>) {
        let mut logs = Vec::new();
        let result = timeout(
            STOP_CLEANUP_TIMEOUT,
            self.graceful_stop(strategy_id, &mut in_flight, &mut logs),
        )
        .await
        .unwrap_or_else(|_| {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Strategy stop timed out waiting for trade or cancellation confirmation",
            ))
        });
        if result.is_err() {
            let _ = self.terminate().await;
        }
        (logs, result)
    }

    async fn terminate(&mut self) -> io::Result<()> {
        if self.child.try_wait()?.is_some() {
            return Ok(());
        }
        timeout(CALLBACK_TIMEOUT, self.child.kill())
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Strategy host termination timed out",
                )
            })?
    }

    async fn graceful_stop(
        &mut self,
        strategy_id: StrategyId,
        in_flight: &mut TradeTasks,
        logs: &mut Vec<String>,
    ) -> io::Result<()> {
        while let Some(QueuedTrade { id, trade, .. }) = self.pending_trades.pop_front() {
            let result = StrategyTradeResult::Error {
                error: trade.err().unwrap_or_else(|| {
                    error(
                        "strategy_stopping",
                        "Strategy stopped before trade dispatch",
                    )
                }),
            };
            logs.extend(
                self.callback(WireRequest::TradeResult { id, result })
                    .await?,
            );
        }
        while let Some(task) = in_flight.next().await {
            let (id, result) = task.map_err(io::Error::other)?;
            logs.extend(
                self.callback(WireRequest::TradeResult { id, result })
                    .await?,
            );
        }
        logs.extend(self.callback(WireRequest::Stop).await?);
        let mut failed_cancel = None;
        loop {
            self.dispatch_ready(strategy_id, in_flight);
            let (id, result) = if let Some(index) = self.rejected_trade() {
                let (id, err) = self.pop_rejected_trade(index);
                (id, StrategyTradeResult::Error { error: err })
            } else if let Some(task) = in_flight.next().await {
                task.map_err(io::Error::other)?
            } else {
                break;
            };
            if let StrategyTradeResult::Error { error } = &result {
                failed_cancel.get_or_insert_with(|| error.message.clone());
            }
            logs.extend(
                self.callback(WireRequest::TradeResult { id, result })
                    .await?,
            );
        }
        logs.extend(self.callback(WireRequest::FinishStop).await?);
        let exit = timeout(CALLBACK_TIMEOUT, self.child.wait())
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Strategy host did not exit after stopping",
                )
            })??;
        if !exit.success() {
            return Err(io::Error::other(format!(
                "Strategy host exited unexpectedly ({exit})"
            )));
        }
        if let Some(message) = failed_cancel {
            return Err(io::Error::other(format!(
                "Strategy stop cancellation failed: {message}"
            )));
        }
        Ok(())
    }
}

type ParamUpdateResult = (u64, BTreeMap<String, Value>, Vec<String>);
type CommandInvocationResult = (Value, Vec<String>, Vec<(u32, Option<u32>, StrategyTrade)>);

struct SubprocessWireConn {
    child: Child,
    reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
}

struct SubprocessWireHost {
    inner: Option<SubprocessWireConn>,
    runtime: Option<tokio::runtime::Runtime>,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
    smart_orders_negotiated: bool,
    smart_orders_attached: bool,
    instrument: InstrumentAny,
}

#[expect(clippy::too_many_arguments)]
fn answer_subprocess_replay_query(
    instrument: &InstrumentAny,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
    smart_orders_negotiated: bool,
    smart_orders_attached: bool,
    query: StrategyQuery,
    cache: Option<&Cache>,
) -> StrategyQueryResult {
    if !smart_orders_negotiated && query.requires_smart_orders_capability() {
        return StrategyQueryResult::Error {
            error: velo_engine::backtest_strategy_core::unsupported_smart_orders_capability_error(),
        };
    }
    let res = with_thread_replay_smart_orders(|thread_so| {
        let ctx = smart_orders_attached
            .then_some(thread_so)
            .flatten()
            .map(|so| (so, strategy_id, owner_epoch, run_epoch));
        answer_backtest_query_with_smart_orders(instrument, query, cache, ctx)
    });
    match res {
        Ok(data) => StrategyQueryResult::Ok { data },
        Err(error) => StrategyQueryResult::Error { error },
    }
}

impl SubprocessWireHost {
    fn exchange_frame(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
    ) -> io::Result<BacktestCallbackOutcome> {
        self.exchange_frame_with_cancel(request, cache, None)
    }

    fn exchange_frame_with_cancel(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<BacktestCallbackOutcome> {
        if cancel.is_some_and(StartupCancel::is_cancelled) {
            self.abort_and_reap_child();
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "The service is shutting down",
            ));
        }
        let outcome: Result<io::Result<BacktestCallbackOutcome>, ()> = {
            let rt = self
                .runtime
                .as_ref()
                .ok_or_else(|| io::Error::other("Strategy wire runtime is closed"))?;
            let conn = self
                .inner
                .as_mut()
                .ok_or_else(|| io::Error::other("Strategy wire connection is closed"))?;
            let instrument = &self.instrument;
            let strategy_id = self.strategy_id;
            let owner_epoch = self.owner_epoch;
            let run_epoch = self.run_epoch;
            let smart_orders_negotiated = self.smart_orders_negotiated;
            let smart_orders_attached = self.smart_orders_attached;
            rt.block_on(async move {
                let exchange = async {
                    conn.writer
                        .write_request(&request)
                        .await
                        .map_err(io::Error::other)?;
                    let mut queued_trades = Vec::new();
                    loop {
                        let reply = conn
                            .reader
                            .read_reply()
                            .await
                            .map_err(io::Error::other)?
                            .ok_or_else(|| {
                                io::Error::other("Strategy host exited during callback")
                            })?;
                        match reply {
                            WireReply::Completed { logs } => {
                                return Ok(BacktestCallbackOutcome {
                                    logs,
                                    queued_trades,
                                });
                            }
                            WireReply::Failed { message } => return Err(io::Error::other(message)),
                            WireReply::Trade { id, trade, after } => {
                                queued_trades.push((id, after, trade));
                            }
                            WireReply::Query { id, query } => {
                                let result = answer_subprocess_replay_query(
                                    instrument,
                                    strategy_id,
                                    owner_epoch,
                                    run_epoch,
                                    smart_orders_negotiated,
                                    smart_orders_attached,
                                    query,
                                    cache,
                                );
                                let send_res = conn
                                    .writer
                                    .write_request(&WireRequest::QueryResult { id, result })
                                    .await;
                                match send_res {
                                    Ok(()) => {}
                                    Err(WireError::FrameTooLarge { .. }) => {
                                        conn.writer
                                            .write_request(&WireRequest::QueryResult {
                                                id,
                                                result: StrategyQueryResult::Error {
                                                    error: error(
                                                        "response_too_large",
                                                        "The strategy query result exceeds the IPC frame size limit",
                                                    ),
                                                },
                                            })
                                            .await
                                            .map_err(io::Error::other)?;
                                    }
                                    Err(err) => return Err(io::Error::other(err)),
                                }
                            }
                            WireReply::Ready { .. }
                            | WireReply::ParamsUpdated { .. }
                            | WireReply::CommandCompleted { .. } => {
                                return Err(io::Error::other("Unexpected control reply during callback"));
                            }
                        }
                    }
                };
                if let Some(cancel) = cancel {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(()),
                        res = exchange => Ok(res),
                    }
                } else {
                    Ok(exchange.await)
                }
            })
        };
        match outcome {
            Ok(res) => res,
            Err(()) => {
                self.abort_and_reap_child();
                Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "The service is shutting down",
                ))
            }
        }
    }

    fn exchange_update_params(
        &mut self,
        updates: BTreeMap<String, Value>,
        expected_version: Option<u64>,
        cache: Option<&Cache>,
    ) -> io::Result<Result<ParamUpdateResult, CommandError>> {
        let rt = self
            .runtime
            .as_ref()
            .ok_or_else(|| io::Error::other("Strategy wire runtime is closed"))?;
        let conn = self
            .inner
            .as_mut()
            .ok_or_else(|| io::Error::other("Strategy wire connection is closed"))?;
        let instrument = &self.instrument;
        let strategy_id = self.strategy_id;
        let owner_epoch = self.owner_epoch;
        let run_epoch = self.run_epoch;
        let smart_orders_negotiated = self.smart_orders_negotiated;
        let smart_orders_attached = self.smart_orders_attached;
        rt.block_on(async move {
            conn.writer
                .write_request(&WireRequest::UpdateParams {
                    updates,
                    expected_version,
                })
                .await
                .map_err(io::Error::other)?;
            loop {
                let reply = conn
                    .reader
                    .read_reply()
                    .await
                    .map_err(io::Error::other)?
                    .ok_or_else(|| io::Error::other("Strategy host exited during param update"))?;
                match reply {
                    WireReply::ParamsUpdated {
                        version,
                        params,
                        logs,
                    } => return Ok(Ok((version, params, logs))),
                    WireReply::Failed { message } => {
                        if is_fatal_guard_fault(&message)
                            || matches!(conn.child.try_wait(), Ok(Some(_)))
                        {
                            return Err(io::Error::other(message));
                        }
                        return Ok(Err(classify_param_error(message)));
                    }
                    WireReply::Query { id, query } => {
                        let result = answer_subprocess_replay_query(
                            instrument,
                            strategy_id,
                            owner_epoch,
                            run_epoch,
                            smart_orders_negotiated,
                            smart_orders_attached,
                            query,
                            cache,
                        );
                        conn.writer
                            .write_request(&WireRequest::QueryResult { id, result })
                            .await
                            .map_err(io::Error::other)?;
                    }
                    _ => {
                        return Err(io::Error::other(
                            "Unexpected reply during replay param update",
                        ));
                    }
                }
            }
        })
    }

    fn exchange_invoke_command(
        &mut self,
        command: String,
        args: BTreeMap<String, Value>,
        allow_trades: bool,
        cache: Option<&Cache>,
    ) -> io::Result<Result<CommandInvocationResult, CommandError>> {
        let rt = self
            .runtime
            .as_ref()
            .ok_or_else(|| io::Error::other("Strategy wire runtime is closed"))?;
        let conn = self
            .inner
            .as_mut()
            .ok_or_else(|| io::Error::other("Strategy wire connection is closed"))?;
        let instrument = &self.instrument;
        let strategy_id = self.strategy_id;
        let owner_epoch = self.owner_epoch;
        let run_epoch = self.run_epoch;
        let smart_orders_negotiated = self.smart_orders_negotiated;
        let smart_orders_attached = self.smart_orders_attached;
        rt.block_on(async move {
            conn.writer
                .write_request(&WireRequest::InvokeCommand {
                    command,
                    args,
                    allow_trades,
                })
                .await
                .map_err(io::Error::other)?;
            let mut queued_trades = Vec::new();
            loop {
                let reply = conn
                    .reader
                    .read_reply()
                    .await
                    .map_err(io::Error::other)?
                    .ok_or_else(|| {
                        io::Error::other("Strategy host exited during custom command")
                    })?;
                match reply {
                    WireReply::CommandCompleted { data, logs } => {
                        return Ok(Ok((data, logs, queued_trades)));
                    }
                    WireReply::Failed { message } => {
                        let fatal = is_fatal_guard_fault(&message)
                            || matches!(conn.child.try_wait(), Ok(Some(_)));
                        if fatal {
                            return Err(io::Error::other(message));
                        }
                        if !queued_trades.is_empty() {
                            let cancel_err = error(
                                "strategy_command_failed",
                                "Canceled because custom command failed before returning",
                            );
                            let mut to_cancel: VecDeque<u32> =
                                queued_trades.into_iter().map(|(id, _, _)| id).collect();
                            while let Some(id) = to_cancel.pop_front() {
                                conn.writer
                                    .write_request(&WireRequest::TradeResult {
                                        id,
                                        result: StrategyTradeResult::Error {
                                            error: cancel_err.clone(),
                                        },
                                    })
                                    .await
                                    .map_err(io::Error::other)?;
                                loop {
                                    let settle_reply = conn
                                        .reader
                                        .read_reply()
                                        .await
                                        .map_err(io::Error::other)?
                                        .ok_or_else(|| {
                                            io::Error::other(
                                                "Strategy host exited while canceling custom command trade",
                                            )
                                        })?;
                                    match settle_reply {
                                        WireReply::Completed { .. } => break,
                                        WireReply::Trade { id: follow_id, .. } => {
                                            to_cancel.push_back(follow_id);
                                        }
                                        WireReply::Query { id: qid, query } => {
                                            let result = answer_subprocess_replay_query(
                                                instrument,
                                                strategy_id,
                                                owner_epoch,
                                                run_epoch,
                                                smart_orders_negotiated,
                                                smart_orders_attached,
                                                query,
                                                cache,
                                            );
                                            conn.writer
                                                .write_request(&WireRequest::QueryResult {
                                                    id: qid,
                                                    result,
                                                })
                                                .await
                                                .map_err(io::Error::other)?;
                                        }
                                        WireReply::Failed {
                                            message: settle_err,
                                        } => {
                                            return Err(io::Error::other(settle_err));
                                        }
                                        _ => {
                                            return Err(io::Error::other(
                                                "Unexpected reply while canceling failed custom command trade",
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                        return Ok(Err(classify_command_error(message)));
                    }
                    WireReply::Trade { id, trade, after } => {
                        queued_trades.push((id, after, trade));
                    }
                    WireReply::Query { id, query } => {
                        let result = answer_subprocess_replay_query(
                            instrument,
                            strategy_id,
                            owner_epoch,
                            run_epoch,
                            smart_orders_negotiated,
                            smart_orders_attached,
                            query,
                            cache,
                        );
                        conn.writer
                            .write_request(&WireRequest::QueryResult { id, result })
                            .await
                            .map_err(io::Error::other)?;
                    }
                    _ => {
                        return Err(io::Error::other(
                            "Unexpected reply during replay custom command",
                        ));
                    }
                }
            }
        })
    }

    fn abort_and_reap_child(&mut self) {
        if let Some(mut conn) = self.inner.take() {
            drop(conn.reader);
            drop(conn.writer);
            if let Some(rt) = self.runtime.as_ref() {
                rt.block_on(kill_child(&mut conn.child));
            }
        }
    }

    fn wait_exit(&mut self) {
        if let (Some(rt), Some(conn)) = (self.runtime.as_ref(), self.inner.as_mut()) {
            let _ = rt.block_on(async { timeout(CALLBACK_TIMEOUT, conn.child.wait()).await });
        }
    }
}

impl Drop for SubprocessWireHost {
    fn drop(&mut self) {
        let conn = self.inner.take();
        let rt = self.runtime.take();
        if let Some(mut conn) = conn {
            drop(conn.reader);
            drop(conn.writer);
            if let Ok(None) = conn.child.try_wait() {
                let _ = conn.child.start_kill();
                if let Some(rt) = rt.as_ref()
                    && tokio::runtime::Handle::try_current().is_err()
                {
                    let _ =
                        rt.block_on(async { timeout(CALLBACK_TIMEOUT, conn.child.wait()).await });
                }
            }
        }
        if let Some(rt) = rt {
            if tokio::runtime::Handle::try_current().is_ok() {
                rt.shutdown_background();
            } else {
                drop(rt);
            }
        }
    }
}

/// Synchronous TS strategy runner mounted inside `VeloStrategyBridge (BridgeMode::Backtest)`
/// on `BacktestEngine`'s dedicated OS thread.
///
/// Internally owns a lightweight single-threaded Tokio runtime driving `AsyncWireReader` /
/// `AsyncWireWriter` over the accepted one-shot local IPC connection (identical on Unix and Windows).
pub struct SubprocessBacktestStepHandler {
    _staged: StagedStrategy,
    host: SubprocessWireHost,
    core: BacktestStrategyCore,
    callbacks: StrategyMarketCallbacks,
    execution_callbacks: bool,
    run_epoch: u64,
    smart_orders_negotiated: bool,
    status_tx: watch::Sender<StrategyStatus>,
    paused: Arc<AtomicBool>,
    control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    finished: bool,
}

#[allow(dead_code)]
pub type TsBacktestStepHandler = SubprocessBacktestStepHandler;

impl SubprocessBacktestStepHandler {
    #[expect(clippy::too_many_arguments)]
    fn spawn_and_start_with_controls(
        executable: &Path,
        environment: Environment,
        staged: StagedStrategy,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        pending_limit: usize,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<Arc<StartupCancel>>,
        control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        Self::spawn_and_start_with_bars(
            executable,
            environment,
            staged,
            strategy_id,
            instrument,
            None,
            BTreeMap::new(),
            pending_limit,
            status_tx,
            paused,
            cancel,
            control_rx,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn spawn_and_start_with_bars(
        executable: &Path,
        environment: Environment,
        staged: StagedStrategy,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        pending_limit: usize,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<Arc<StartupCancel>>,
        control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "The service is shutting down",
            ));
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let mut handshake = runtime.block_on(spawn_and_handshake(
            executable,
            environment,
            staged.source.path(),
            staged.indicators.as_ref().map(|dir| dir.path()),
            pending_limit,
            cancel.clone(),
        ))?;
        if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
            drop(handshake.reader);
            drop(handshake.writer);
            runtime.block_on(kill_child(&mut handshake.child));
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "The service is shutting down",
            ));
        }

        Self::finish_start_from_handshake_with_bars(
            staged,
            runtime,
            handshake,
            strategy_id,
            instrument,
            bar_type,
            indicator_bars,
            status_tx,
            paused,
            cancel.as_deref(),
            control_rx,
        )
    }

    #[cfg_attr(not(test), allow(dead_code))]
    #[expect(clippy::too_many_arguments)]
    fn finish_start_from_handshake(
        staged: StagedStrategy,
        runtime: tokio::runtime::Runtime,
        handshake: WireHostHandshake,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        Self::finish_start_from_handshake_with_bars(
            staged,
            runtime,
            handshake,
            strategy_id,
            instrument,
            None,
            BTreeMap::new(),
            status_tx,
            paused,
            cancel,
            None,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn finish_start_from_handshake_with_bars(
        staged: StagedStrategy,
        runtime: tokio::runtime::Runtime,
        handshake: WireHostHandshake,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<&StartupCancel>,
        control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        let callbacks = handshake.callbacks;
        let indicators = handshake.indicators;
        let execution_callbacks = handshake.execution_callbacks;
        let param_schema = handshake.param_schema;
        let initial_params = handshake.initial_params;
        let registered_commands = handshake.commands;
        let negotiated =
            negotiate_capabilities(&host_default_capabilities(), &handshake.capabilities);
        let smart_orders_negotiated = negotiated.contains(CAPABILITY_SMART_ORDERS);
        let start_capabilities = if handshake.capabilities.is_empty() {
            BTreeSet::new()
        } else {
            host_default_capabilities()
        };
        let run_epoch = status_tx.borrow().run_epoch.max(1);

        let subscribed = StrategyMarketCallbacks {
            quote: callbacks.quote || indicators.inputs.quote,
            trade: callbacks.trade || indicators.inputs.trade,
            book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
            bar: callbacks.bar || indicators.inputs.bar,
        };
        let instrument_id = instrument.id();
        let bar_type_table = build_bar_type_table(bar_type, &indicator_bars);

        let host = SubprocessWireHost {
            inner: Some(SubprocessWireConn {
                child: handshake.child,
                reader: handshake.reader,
                writer: handshake.writer,
            }),
            runtime: Some(runtime),
            strategy_id,
            owner_epoch: 1,
            run_epoch,
            smart_orders_negotiated,
            smart_orders_attached: false,
            instrument: instrument.clone(),
        };

        status_tx.send_modify(|s| {
            s.param_version = 1;
            s.params = initial_params;
            s.param_schema = param_schema;
            s.commands = registered_commands;
        });

        let mut handler = Self {
            _staged: staged,
            host,
            core: BacktestStrategyCore::new(strategy_id, instrument)
                .with_smart_orders_negotiated(smart_orders_negotiated),
            callbacks: subscribed,
            execution_callbacks,
            run_epoch,
            smart_orders_negotiated,
            status_tx,
            paused,
            control_rx,
            finished: false,
        };

        // Run `on_start` synchronously and retain any valid startup commands so they execute on
        // the first historical frame instead of leaving their Promises / `after` deps hanging.
        let (start_logs, start_cmds) = handler.run_callback_sync_with_cancel(
            WireRequest::Start {
                instrument_id,
                bar_type,
                indicator_bars,
                bar_type_table: bar_type_table.clone(),
                initial_params: BTreeMap::new(),
                capabilities: start_capabilities,
            },
            None,
            0,
            cancel,
        )?;
        if cancel.is_some_and(StartupCancel::is_cancelled) {
            handler.host.abort_and_reap_child();
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "The service is shutting down",
            ));
        }
        handler.core.set_startup_commands(start_cmds);
        // Record startup logs inside `handler.core` while keeping state `Starting`;
        // `start_replay_run` transitions to `Running` only after verifying `!closing` and mounting.
        handler
            .core
            .publish_status(&handler.status_tx, start_logs, |s| {
                s.candle_interval = None;
            });

        let subscriptions = BridgeSubscriptions {
            instrument_id,
            quotes: subscribed.quote || execution_callbacks,
            trades: subscribed.trade,
            book_deltas: true, // Always subscribe L2 deltas so Two-Phase Frame Boundary flushes strictly on frame k+1
            bar_types: bar_type_table,
        };
        Ok((handler, subscriptions))
    }

    fn run_callback_sync(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        ts_event_ns: u64,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        self.run_callback_sync_with_cancel(request, cache, ts_event_ns, None)
    }

    fn enqueue_and_drain_trades_with_cancel(
        &mut self,
        queued_trades: Vec<(u32, Option<u32>, StrategyTrade)>,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        if queued_trades.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        self.core.extend_queued_trades(queued_trades);
        let host = &mut self.host;
        self.core
            .drain_queued_trades(cache, ts_event_ns, &mut |id, result| {
                host.exchange_frame_with_cancel(
                    WireRequest::TradeResult { id, result },
                    cache,
                    cancel,
                )
            })
    }

    fn run_callback_sync_with_cancel(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let outcome = self
            .host
            .exchange_frame_with_cancel(request, cache, cancel)?;
        let mut logs = outcome.logs;
        let (drain_logs, commands) = self.enqueue_and_drain_trades_with_cancel(
            outcome.queued_trades,
            cache,
            ts_event_ns,
            cancel,
        )?;
        logs.extend(drain_logs);
        Ok((logs, commands))
    }
}

impl BacktestStepHandler for SubprocessBacktestStepHandler {
    fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
        BacktestStepOutput::default()
    }

    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        self.core.take_startup_commands()
    }

    fn run_epoch(&self) -> u64 {
        self.run_epoch
    }

    fn smart_orders_negotiated(&self) -> bool {
        self.smart_orders_negotiated
    }

    fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    fn attach_replay_smart_orders(
        &mut self,
        _smart_orders: SharedReplaySmartOrders,
        owner_epoch: u64,
        run_epoch: u64,
    ) {
        self.host.owner_epoch = owner_epoch;
        self.host.run_epoch = run_epoch;
        self.host.smart_orders_attached = true;
    }

    fn on_step_with_cache(
        &mut self,
        input: BacktestStepInput,
        cache: &Cache,
    ) -> BacktestStepOutput {
        if self.finished {
            return BacktestStepOutput::default();
        }
        // Always record execution outcomes and preflight rejections even while paused so
        // receipts drained from `VeloStrategyBridge` during pause are never lost and settle
        // cleanly as soon as the strategy resumes (or finishes).
        self.core
            .observe_outcomes(&input.rejected_commands, &input.execution_events);
        self.core
            .observe_smart_order_outcomes(&input.smart_order_outcomes);
        if self.paused.load(Ordering::Acquire) {
            return BacktestStepOutput::default();
        }
        let mut all_commands = self.core.take_startup_commands();

        // 0. Settle any in-flight historical trades from REAL risk + simulated matching outcomes
        //    (including outcomes observed during pause) BEFORE delivering new market events or
        //    unblocking `after`-dependent trades.
        let host = &mut self.host;
        match self.core.settle_completed_in_flight(
            Some(cache),
            input.ts_event_ns,
            &mut |id, result| {
                host.exchange_frame(WireRequest::TradeResult { id, result }, Some(cache))
            },
        ) {
            Ok((logs, cmds)) => {
                self.core.publish_status(&self.status_tx, logs, |_| {});
                all_commands.extend(cmds);
            }
            Err(e) => {
                self.finished = true;
                let msg = e.to_string();
                self.status_tx.send_modify(|s| {
                    s.state = StrategyState::Faulted;
                    s.last_error = Some(bounded_message(&msg));
                });
                return BacktestStepOutput {
                    commands: all_commands,
                    faulted: Some(msg),
                };
            }
        }

        // 1. Deliver execution events (fills / position changes / smart-order updates from Phase A) FIRST
        if self.execution_callbacks {
            for ev in input.execution_events {
                if ev.is_smart_order_event() && !self.smart_orders_negotiated {
                    continue;
                }
                match self.run_callback_sync(
                    WireRequest::Execution(Box::new(ev)),
                    Some(cache),
                    input.ts_event_ns,
                ) {
                    Ok((logs, cmds)) => {
                        self.core.publish_status(&self.status_tx, logs, |_| {});
                        all_commands.extend(cmds);
                    }
                    Err(e) => {
                        self.finished = true;
                        let msg = e.to_string();
                        self.status_tx.send_modify(|s| {
                            s.state = StrategyState::Faulted;
                            s.last_error = Some(bounded_message(&msg));
                        });
                        return BacktestStepOutput {
                            commands: all_commands,
                            faulted: Some(msg),
                        };
                    }
                }
            }
        }

        // 2. Deliver L2 BookDeltas if subscribed
        if self.callbacks.book_deltas
            && let Some(deltas) = input.book_deltas
        {
            match self.run_callback_sync(
                WireRequest::BookDeltas(deltas),
                Some(cache),
                input.ts_event_ns,
            ) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.book_updates_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&msg));
                    });
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(msg),
                    };
                }
            }
        }

        // 3. Deliver QuoteTick if subscribed
        if self.callbacks.quote
            && let Some(quote) = input.quote
        {
            match self.run_callback_sync(WireRequest::Quote(quote), Some(cache), input.ts_event_ns)
            {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.quotes_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&msg));
                    });
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(msg),
                    };
                }
            }
        }

        // 4. Deliver TradeTick if subscribed
        if self.callbacks.trade
            && let Some(trade) = input.trade
        {
            match self.run_callback_sync(
                WireRequest::TradeTick(trade),
                Some(cache),
                input.ts_event_ns,
            ) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.trades_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&msg));
                    });
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(msg),
                    };
                }
            }
        }

        // 5. Deliver Bar if subscribed
        if self.callbacks.bar
            && let Some(bar) = input.bar
        {
            match self.run_callback_sync(WireRequest::Bar(bar), Some(cache), input.ts_event_ns) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.bars_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&msg));
                    });
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(msg),
                    };
                }
            }
        }

        BacktestStepOutput {
            commands: all_commands,
            faulted: None,
        }
    }

    fn on_finish(&mut self, trailing_exec_events: Vec<StrategyExecutionEvent>) {
        self.on_finish_with_context(trailing_exec_events, Vec::new());
    }

    fn poll_controls(&mut self, cache: &Cache, ts_ns: u64) -> BacktestStepOutput {
        if self.finished {
            while let Some(ctrl) = self.control_rx.as_mut().and_then(|rx| rx.try_recv().ok()) {
                match ctrl {
                    ReplayHostControl::UpdateParams { reply, .. } => send_shared_reply(
                        &reply,
                        Err(error(
                            "strategy_control_unavailable",
                            "Replay strategy has already finished",
                        )),
                    ),
                    ReplayHostControl::InvokeCommand { reply, .. } => send_shared_reply(
                        &reply,
                        Err(error(
                            "strategy_control_unavailable",
                            "Replay strategy has already finished",
                        )),
                    ),
                }
            }
            return BacktestStepOutput::default();
        }
        let mut all_commands = Vec::new();
        while let Some(ctrl) = self.control_rx.as_mut().and_then(|rx| rx.try_recv().ok()) {
            match ctrl {
                ReplayHostControl::UpdateParams {
                    updates,
                    expected_version,
                    reply,
                } => match self
                    .host
                    .exchange_update_params(updates, expected_version, Some(cache))
                {
                    Ok(Ok((version, params, logs))) => {
                        self.core.publish_status(&self.status_tx, logs, |s| {
                            s.param_version = version;
                            s.params = params;
                        });
                        send_shared_reply(&reply, Ok(self.status_tx.borrow().clone()));
                    }
                    Ok(Err(cmd_err)) => {
                        send_shared_reply(&reply, Err(cmd_err));
                    }
                    Err(io_err) => {
                        let msg = io_err.to_string();
                        self.finished = true;
                        self.status_tx.send_modify(|s| {
                            s.state = StrategyState::Faulted;
                            s.last_error = Some(bounded_message(&msg));
                        });
                        send_shared_reply(
                            &reply,
                            Err(error("strategy_control_failed", msg.clone())),
                        );
                        return BacktestStepOutput {
                            commands: all_commands,
                            faulted: Some(msg),
                        };
                    }
                },
                ReplayHostControl::InvokeCommand {
                    command,
                    args,
                    allow_trades,
                    reply,
                } => {
                    match self.host.exchange_invoke_command(
                        command.clone(),
                        args,
                        allow_trades,
                        Some(cache),
                    ) {
                        Ok(Ok((data, mut logs, queued_trades))) => {
                            if !queued_trades.is_empty() {
                                match self.enqueue_and_drain_trades_with_cancel(
                                    queued_trades,
                                    Some(cache),
                                    ts_ns,
                                    None,
                                ) {
                                    Ok((drain_logs, cmds)) => {
                                        logs.extend(drain_logs);
                                        all_commands.extend(cmds);
                                    }
                                    Err(io_err) => {
                                        let msg = io_err.to_string();
                                        self.finished = true;
                                        self.status_tx.send_modify(|s| {
                                            s.state = StrategyState::Faulted;
                                            s.last_error = Some(bounded_message(&msg));
                                        });
                                        send_shared_reply(
                                            &reply,
                                            Err(error("strategy_control_failed", msg.clone())),
                                        );
                                        return BacktestStepOutput {
                                            commands: all_commands,
                                            faulted: Some(msg),
                                        };
                                    }
                                }
                            }
                            self.core
                                .publish_status(&self.status_tx, logs.clone(), |_| {});
                            let snap = self.status_tx.borrow();
                            send_shared_reply(
                                &reply,
                                Ok(StrategyCommandExecution {
                                    run_id: snap.run_id.clone(),
                                    version: snap.version.clone(),
                                    command,
                                    data,
                                    logs,
                                }),
                            );
                        }
                        Ok(Err(cmd_err)) => {
                            send_shared_reply(&reply, Err(cmd_err));
                        }
                        Err(io_err) => {
                            let msg = io_err.to_string();
                            self.finished = true;
                            self.status_tx.send_modify(|s| {
                                s.state = StrategyState::Faulted;
                                s.last_error = Some(bounded_message(&msg));
                            });
                            send_shared_reply(
                                &reply,
                                Err(error("strategy_control_failed", msg.clone())),
                            );
                            return BacktestStepOutput {
                                commands: all_commands,
                                faulted: Some(msg),
                            };
                        }
                    }
                }
            }
        }
        BacktestStepOutput {
            commands: all_commands,
            faulted: None,
        }
    }

    fn on_finish_with_context(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
    ) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.core.clear_startup_commands();
        self.core
            .observe_outcomes(&trailing_rejections, &trailing_exec_events);
        {
            let host = &mut self.host;
            if let Ok((logs, _)) =
                self.core
                    .settle_completed_in_flight(None, 0, &mut |id, result| {
                        host.exchange_frame(WireRequest::TradeResult { id, result }, None)
                    })
            {
                self.core.publish_status(&self.status_tx, logs, |_| {});
            }
        }
        {
            let host = &mut self.host;
            if let Ok(logs) = self.core.fail_unsettled_on_finish(&mut |id, result| {
                host.exchange_frame(WireRequest::TradeResult { id, result }, None)
            }) {
                self.core.publish_status(&self.status_tx, logs, |_| {});
            }
        }
        if self.execution_callbacks {
            for ev in trailing_exec_events {
                if ev.is_smart_order_event() && !self.smart_orders_negotiated {
                    continue;
                }
                if let Ok((logs, _)) =
                    self.run_callback_sync(WireRequest::Execution(Box::new(ev)), None, 0)
                {
                    self.core.publish_status(&self.status_tx, logs, |_| {});
                }
            }
        }
        if let Ok((stop_logs, _)) = self.run_callback_sync(WireRequest::Stop, None, 0) {
            self.core.publish_status(&self.status_tx, stop_logs, |_| {});
        }
        if let Ok((finish_logs, _)) = self.run_callback_sync(WireRequest::FinishStop, None, 0) {
            self.core
                .publish_status(&self.status_tx, finish_logs, |_| {});
        }
        self.host.wait_exit();
        self.status_tx.send_modify(|s| {
            if is_active(s.state) {
                s.state = StrategyState::Stopped;
            }
        });
    }
}

async fn execute_strategy_query(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
    bound: &InstrumentAny,
    query: StrategyQuery,
) -> Result<Value, CommandError> {
    if let StrategyQuery::Algos { instrument } = query {
        let algos = match backend {
            SupervisorBackend::Live { .. } => {
                let slot = backend.live_slot()?;
                let mgr = slot.ctx.smart_order_manager().ok_or_else(|| {
                    error(
                        "smart_order_unavailable",
                        "SmartOrderManager is not attached to this node",
                    )
                })?;
                mgr.query_parents_for_strategy(
                    strategy_id,
                    owner_epoch,
                    run_epoch,
                    instrument.as_deref(),
                )?
            }
            SupervisorBackend::OfflinePaperFixture => Vec::new(),
            SupervisorBackend::Backtest { .. } => {
                return Err(error(
                    "unsupported_query",
                    "Use ReplaySmartOrders query channel for historical smart-order queries",
                ));
            }
            SupervisorBackend::OfflineUnavailable(env) => {
                return Err(crate::command::unconfigured_account(
                    *env,
                    "query smart orders",
                ));
            }
        };
        let mut data = serde_json::to_value(algos)
            .map_err(|e| error("strategy_query_serialization_failed", e.to_string()))?;
        normalize_strategy_data(&mut data, None);
        return Ok(data);
    }

    let on_bound = |instrument: Option<String>| instrument.or_else(|| Some(bound.id().to_string()));
    let mut order_id = None;
    let (mut start_ms, mut end_ms) = (None, None);
    let mut page = None;
    let (target, instrument) = match query {
        StrategyQuery::Quote { instrument } => ("quote", on_bound(instrument)),
        StrategyQuery::Instrument { instrument } => ("instrument", on_bound(instrument)),
        StrategyQuery::Instruments { page: requested } => {
            page = requested;
            ("instruments", None)
        }
        StrategyQuery::Balance { instrument } => ("balance", instrument),
        StrategyQuery::Positions { instrument } => ("positions", instrument),
        StrategyQuery::Orders { instrument } => ("orders", instrument),
        StrategyQuery::Order { id, instrument } => {
            validate_order_id(&id)?;
            order_id = Some(id);
            ("order", instrument)
        }
        StrategyQuery::History { instrument } => ("history", instrument),
        StrategyQuery::Fills {
            instrument,
            from_ms,
            to_ms,
        } => {
            (start_ms, end_ms) = (from_ms, to_ms);
            ("fills", instrument)
        }
        StrategyQuery::Funding {
            instrument,
            from_ms,
            to_ms,
        } => {
            (start_ms, end_ms) = (from_ms, to_ms);
            ("funding", on_bound(instrument))
        }
        StrategyQuery::Leverage { instrument } => ("leverage", on_bound(instrument)),
        StrategyQuery::Twap { instrument } => ("twap", on_bound(instrument)),
        StrategyQuery::Status => ("status", None),
        StrategyQuery::Pending => ("pending", None),
        StrategyQuery::Risk => ("risk", None),
        StrategyQuery::Algos { .. } => unreachable!("handled above"),
    };
    validate_query_range(start_ms, end_ms)?;

    let compiled = CompiledCommand {
        action: Action::Query {
            target: target.into(),
            instrument: None,
            order_id,
            start_ms,
            end_ms,
            page,
        },
        instrument: None,
        condition: None,
        dependencies: Vec::new(),
        required_capabilities: vec![RequiredCapability::Read],
        edge: false,
        reduce_only: false,
    };

    let result = match backend {
        SupervisorBackend::Live { environment, .. } => {
            if *environment == Environment::Paper
                && matches!(target, "funding" | "leverage" | "twap")
            {
                return Err(error(
                    "unsupported_query",
                    format!(
                        "Query {target:?} is only supported in live mode and is unavailable in paper mode"
                    ),
                ));
            }
            let slot = backend.live_slot()?;
            slot.ctx
                .execute_manual_command(&compiled, instrument.as_deref())
                .await?
        }
        SupervisorBackend::Backtest { jobs, .. } => {
            jobs.execute_command(&compiled, instrument.as_deref())
                .await?
        }
        SupervisorBackend::OfflinePaperFixture => {
            evaluate_offline_paper_query(target, bound, instrument.as_deref())?
        }
        SupervisorBackend::OfflineUnavailable(env) => {
            return Err(crate::command::unconfigured_account(
                *env,
                "query the account",
            ));
        }
    };

    let ser_err =
        |e: serde_json::Error| error("strategy_query_serialization_failed", e.to_string());
    let mut data = if let Some(exchange) = result.exchange {
        serde_json::to_value(exchange)
            .map_err(ser_err)?
            .as_object_mut()
            .and_then(|v| v.remove("data"))
            .ok_or_else(|| {
                error(
                    "strategy_query_serialization_failed",
                    "Query payload is missing",
                )
            })?
    } else if let Some(quote) = result.quote {
        serde_json::to_value(quote).map_err(ser_err)?
    } else {
        return Err(crate::command::unconfigured_account(
            backend.environment(),
            "query the account",
        ));
    };
    normalize_strategy_data(&mut data, None);
    Ok(data)
}

fn evaluate_offline_paper_query(
    target: &str,
    bound: &InstrumentAny,
    _instrument: Option<&str>,
) -> Result<CommandResult, CommandError> {
    let mut result = CommandResult {
        command: CompiledCommand {
            action: Action::Query {
                target: target.into(),
                instrument: None,
                order_id: None,
                start_ms: None,
                end_ms: None,
                page: None,
            },
            instrument: None,
            condition: None,
            dependencies: Vec::new(),
            required_capabilities: vec![RequiredCapability::Read],
            edge: false,
            reduce_only: false,
        },
        limit: None,
        quote: None,
        market_estimate: None,
        exchange: None,
    };
    match target {
        "instrument" => {
            result.exchange = Some(ExchangeResult::Instrument(instrument_to_info(bound)));
        }
        "instruments" => {
            result.exchange = Some(ExchangeResult::Instruments(InstrumentPage {
                page: 1,
                page_size: 50,
                total: 1,
                instruments: vec![instrument_to_info(bound)],
            }));
        }
        "status" | "recovery" => {
            result.exchange = Some(ExchangeResult::RecoveryStatus(RecoveryStatus {
                state: RecoveryState::Disabled,
                pending_count: 0,
                native_unconfirmed_count: 0,
                account_configured: false,
                execution_connected: false,
                last_error: None,
                db: None,
                nuke_task: None,
            }));
        }
        "pending" => {
            result.exchange = Some(ExchangeResult::PendingOrders(PendingOrders {
                total: 0,
                orders: vec![],
            }));
        }
        "risk" => {
            result.exchange = Some(ExchangeResult::RiskStatus(
                velo_command::protocol::RiskStatus {
                    paused: false,
                    max_order_notional: None,
                    max_market_exposure: None,
                },
            ));
        }
        "funding" | "leverage" | "twap" => {
            return Err(error(
                "unsupported_query",
                format!(
                    "Query {target:?} is only supported in live mode and is unavailable in paper mode"
                ),
            ));
        }
        _ => {
            return Err(crate::command::unconfigured_account(
                Environment::Paper,
                "query the account",
            ));
        }
    }
    Ok(result)
}

fn offline_paper_fixture_default_quote(
    instrument_id: InstrumentId,
) -> nautilus_model::data::QuoteTick {
    nautilus_model::data::QuoteTick::new(
        instrument_id,
        Price::from("50000.0"),
        Price::from("50000.1"),
        Quantity::from("0.001"),
        Quantity::from("0.002"),
        1_700_000_000_000_000_000u64.into(),
        1_700_000_000_000_001_000u64.into(),
    )
}

async fn execute_strategy_trade(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    bound: &InstrumentAny,
    trade: StrategyTrade,
    last_quote: Option<nautilus_model::data::QuoteTick>,
    intent_epoch: u64,
    epoch_gate: &AtomicU64,
) -> Result<(Value, bool), CommandError> {
    check_run_epoch(intent_epoch, epoch_gate)?;

    let (simulated, exchange, limit, market_estimate) = match backend {
        SupervisorBackend::Live { environment, .. } => {
            let slot = backend.live_slot()?;
            if *environment != Environment::Paper && !slot.execute_enabled {
                return Err(crate::command::unconfigured_account(*environment, "trade"));
            }
            if *environment == Environment::Paper
                && matches!(
                    trade,
                    StrategyTrade::Twap { .. } | StrategyTrade::CancelTwap { .. }
                )
            {
                return Err(error(
                    "unsupported_in_mode",
                    "Native venue TWAP is only supported in live mode and is unavailable in paper mode",
                ));
            }
            let exec = slot
                .ctx
                .execute_strategy_trade_with_epoch(strategy_id, intent_epoch, &trade, bound)
                .await?;
            (
                *environment == Environment::Paper,
                exec.exchange,
                exec.limit,
                exec.market_estimate,
            )
        }
        SupervisorBackend::OfflinePaperFixture => {
            if matches!(
                trade,
                StrategyTrade::Twap { .. } | StrategyTrade::CancelTwap { .. }
            ) {
                return Err(error(
                    "unsupported_in_mode",
                    "Native venue TWAP is only supported in live mode and is unavailable in paper mode",
                ));
            }
            if trade.requires_smart_orders_capability() {
                return Err(error(
                    "unsupported_in_mode",
                    "Smart orders require an active paper/live node or replay/backtest engine",
                ));
            }
            let quote =
                last_quote.or_else(|| Some(offline_paper_fixture_default_quote(bound.id())));
            let planned = OrderPlanner::plan_strategy_trade(
                &trade,
                &PlanContext {
                    trader_id: TraderId::from("TRADER-PAPER"),
                    strategy_id,
                    instrument: bound,
                    quote,
                    mark_price: None,
                    available_quote_balance: None,
                    open_position_qty: None,
                    ts_init: 0.into(),
                },
            )?;
            if matches!(trade, StrategyTrade::Batch { .. }) {
                let PlannedStrategyTrade::Submit(sub) = planned else {
                    return Err(error(
                        "internal",
                        "Batch planner produced unexpected single submission",
                    ));
                };
                let PlannedSubmission::List { orders, .. } = *sub else {
                    return Err(error(
                        "internal",
                        "Batch planner produced unexpected single submission",
                    ));
                };
                let items = orders
                    .iter()
                    .filter_map(|o| {
                        let report = order_to_status_report(
                            o,
                            nautilus_model::identifiers::AccountId::from("PAPER-001"),
                        )?;
                        Some(OrderBatchItem {
                            client_order_id: o.client_order_id().to_string(),
                            outcome: OrderBatchOutcome::Accepted(report),
                        })
                    })
                    .collect::<Vec<_>>();
                let accepted = items.len();
                (
                    true,
                    Some(ExchangeResult::OrderBatch(OrderBatchResult {
                        instrument: bound.id(),
                        accepted,
                        filled: 0,
                        canceled: 0,
                        denied: 0,
                        rejected: 0,
                        unknown: 0,
                        orders: items,
                    })),
                    None,
                    None,
                )
            } else {
                let limit = if matches!(trade, StrategyTrade::Limit { .. }) {
                    let entry_order = match &planned {
                        PlannedStrategyTrade::Submit(sub) => match sub.as_ref() {
                            PlannedSubmission::Single { order, .. } => Some(order),
                            PlannedSubmission::List { orders, .. } => orders.first(),
                        },
                        _ => None,
                    };
                    entry_order.and_then(|o| {
                        let limit_price = o.price()?;
                        let quantity = o.quantity();
                        let notional = bound
                            .try_calculate_notional_value(quantity, limit_price, None)
                            .ok()?;
                        Some(LimitResult {
                            instrument: bound.id(),
                            quantity,
                            limit_price,
                            notional,
                        })
                    })
                } else {
                    None
                };
                (true, None, limit, None)
            }
        }
        SupervisorBackend::Backtest { .. } => {
            return Err(error(
                "unsupported_in_mode",
                "Use SubprocessBacktestStepHandler for historical strategy trade execution",
            ));
        }
        SupervisorBackend::OfflineUnavailable(env) => {
            return Err(crate::command::unconfigured_account(*env, "trade"));
        }
    };

    let dependency_succeeded = match exchange.as_ref() {
        Some(exchange) => confirmed_trade(exchange),
        None => simulated,
    };

    #[derive(serde::Serialize)]
    struct TradeResultPayload {
        simulated: bool,
        exchange: Option<ExchangeResult>,
        limit: Option<LimitResult>,
        market_estimate: Option<MarketEstimate>,
    }

    let mut data = serde_json::to_value(TradeResultPayload {
        simulated,
        exchange,
        limit,
        market_estimate,
    })
    .map_err(|e| error("strategy_trade_serialization_failed", e.to_string()))?;
    normalize_strategy_data(&mut data, None);
    Ok((data, dependency_succeeded))
}

fn select_run<'a>(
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

async fn send_control(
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

fn matches_target(status: &StrategyStatus, target: &str) -> bool {
    target == "*"
        || status.run_id == target
        || target.strip_suffix(".ts").unwrap_or(target) == status.name
}

fn looks_like_run_id(target: &str) -> bool {
    target.split_once('-').is_some_and(|(pid, nanos)| {
        pid.parse::<u32>().is_ok() && nanos.len() >= 19 && nanos.parse::<u128>().is_ok()
    })
}

fn is_active(state: StrategyState) -> bool {
    matches!(
        state,
        StrategyState::Starting | StrategyState::Running | StrategyState::Paused
    )
}

fn summarize_runs(mut runs: Vec<StrategyStatus>) -> Vec<StrategyStatus> {
    if runs.len() > 1 {
        for run in &mut runs {
            run.recent_logs.clear();
        }
    }
    runs
}

fn strategy_host_executable(daemon: &Path) -> Result<PathBuf, CommandError> {
    for env_key in ["VELO_RUNNER", "VELO_STRATEGY_HOST"] {
        if let Some(explicit) = env::var_os(env_key) {
            let path = PathBuf::from(explicit);
            if path.is_file() {
                return Ok(path);
            }
        }
    }
    let path = daemon.with_file_name(format!("velo-runner{}", env::consts::EXE_SUFFIX));
    match path.metadata() {
        Ok(metadata) if metadata.is_file() => return Ok(path),
        Err(failure) if failure.kind() != io::ErrorKind::NotFound => {
            return Err(error(
                "strategy_host_unavailable",
                format!("Could not access {} ({failure})", path.display()),
            ));
        }
        _ => {}
    }
    Err(error(
        "strategy_host_missing",
        format!(
            "Expected {}. Run 'cargo build --locked -p velo-runner' with the same target directory and profile as velod.",
            path.display()
        ),
    ))
}

fn stop_outcome(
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

fn callback_timed_out(_: tokio::time::error::Elapsed) -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "Strategy callback timed out")
}

fn query_timed_out() -> StrategyQueryResult {
    StrategyQueryResult::Error {
        error: error("strategy_query_timeout", "Strategy query timed out"),
    }
}

fn instrument_required() -> CommandError {
    error(
        "instrument_required",
        "Select an instrument first with `use <symbol>` or run `query instruments`.",
    )
}

fn error(code: &'static str, message: impl Into<String>) -> CommandError {
    CommandError::new(code, message)
}

fn stale_run_epoch_error(intent_epoch: u64, current_epoch: u64) -> CommandError {
    CommandError::new(
        "stale_run_epoch",
        format!(
            "Rejected trade intent from stale run_epoch {intent_epoch} (current epoch is {current_epoch})"
        ),
    )
}

fn check_run_epoch(intent_epoch: u64, epoch_gate: &AtomicU64) -> Result<(), CommandError> {
    let current = epoch_gate.load(Ordering::Acquire);
    if intent_epoch != current {
        return Err(stale_run_epoch_error(intent_epoch, current));
    }
    Ok(())
}

fn is_fatal_guard_fault(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("exceeded v8 heap limit")
        || lower.contains("exceeded execution time limit")
        || lower.contains("strategy execution cancelled")
}

fn classify_param_error(message: String) -> CommandError {
    let code = if message.contains("Parameter version mismatch") {
        "param_version_mismatch"
    } else if message.contains("Unknown strategy parameter") {
        "unknown_strategy_param"
    } else {
        "invalid_strategy_param"
    };
    CommandError::new(code, message)
}

fn classify_command_error(message: String) -> CommandError {
    let code = if message.contains("read-only until strategy is running") {
        "strategy_command_read_only"
    } else if message.contains("Unknown strategy command") {
        "unknown_strategy_command"
    } else {
        "strategy_command_failed"
    };
    CommandError::new(code, message)
}

#[async_trait::async_trait(?Send)]
impl velod::nuke_manager::EmergencyStopParticipant for VeloStrategySupervisor {
    fn participant_name(&self) -> &'static str {
        "strategy_supervisor"
    }

    async fn freeze_and_cancel_pending(&self) -> velod::nuke_manager::EmergencyFreezeSummary {
        let mut summary = velod::nuke_manager::EmergencyFreezeSummary {
            participant: self.participant_name().to_owned(),
            ..Default::default()
        };
        let pending_replays = {
            let mut runs = self.runs.lock().await;
            std::mem::take(&mut runs.pending_replay_starts)
        };
        for (_, pending) in pending_replays {
            pending.cancel.cancel();
            summary.canceled_pending_count += 1;
            let _ = timeout(CALLBACK_TIMEOUT, pending.done).await;
        }
        match self
            .handle(
                &StrategyCommand::Stop { target: "*".into() },
                None,
                None,
                None,
            )
            .await
        {
            Ok(runs) => {
                for run in runs {
                    summary.frozen_count += 1;
                    summary.frozen_ids.push(run.run_id);
                }
            }
            Err(err) if err.code == "strategy_not_found" => {}
            Err(err) => summary.errors.push(err.to_string()),
        }
        summary
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, io::Write as _, time::Instant as StdInstant};

    use futures_util::FutureExt as _;
    use nautilus_model::data::Bar;
    use velo_command::{
        ipc::connect_sync,
        strategy_wire::{SyncWireReader, SyncWireWriter, decode_token_hex},
    };

    use super::*;

    #[test]
    fn live_market_feed_prioritizes_bars_and_keeps_each_open_input_readable() {
        let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let bar = Bar::new(
            BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL"),
            Price::from("50000.0"),
            Price::from("50001.0"),
            Price::from("49999.0"),
            Price::from("50000.0"),
            Quantity::from("0.001"),
            60_000_000_000u64.into(),
            60_000_000_000u64.into(),
        );
        let quote = offline_paper_fixture_default_quote(instrument);

        for close_bars_first in [true, false] {
            let (market_tx, market_rx) = mpsc::channel(1);
            let (bar_tx, bar_rx) = mpsc::channel(1);
            let mut feed = MarketFeedStream::Live {
                market_rx,
                market_closed: false,
                bar_rx: Some(bar_rx),
            };
            market_tx.try_send(BridgeMarketEvent::Quote(quote)).unwrap();
            bar_tx.try_send(bar).unwrap();

            assert!(matches!(
                feed.next_market().now_or_never(),
                Some(Some(BridgeMarketEvent::Bar(actual))) if actual == bar
            ));

            if close_bars_first {
                drop(bar_tx);
                assert!(matches!(
                    feed.next_market().now_or_never(),
                    Some(Some(BridgeMarketEvent::Quote(actual))) if actual == quote
                ));
                assert!(feed.next_market().now_or_never().is_none());
                drop(market_tx);
            } else {
                drop(market_tx);
                assert!(matches!(
                    feed.next_market().now_or_never(),
                    Some(Some(BridgeMarketEvent::Quote(actual))) if actual == quote
                ));
                assert!(feed.next_market().now_or_never().is_none());
                bar_tx.try_send(bar).unwrap();
                assert!(matches!(
                    feed.next_market().now_or_never(),
                    Some(Some(BridgeMarketEvent::Bar(actual))) if actual == bar
                ));
                drop(bar_tx);
            }
            assert!(matches!(feed.next_market().now_or_never(), Some(None)));
        }
    }

    #[test]
    fn host_env_whitelist_preserves_xdg_runtime_dir_on_unix_and_drops_secrets() {
        let mut fake_parent = HashMap::<&str, OsString>::new();
        fake_parent.insert("PATH", OsString::from("/usr/bin"));
        fake_parent.insert("XDG_RUNTIME_DIR", OsString::from("/run/user/1000/custom"));
        fake_parent.insert("LD_LIBRARY_PATH", OsString::from("/opt/lib"));
        fake_parent.insert("HYPERLIQUID_PRIVATE_KEY", OsString::from("0xdeadbeef"));
        fake_parent.insert("AWS_SECRET_ACCESS_KEY", OsString::from("secret"));

        let unix_env = collect_whitelisted_host_env(|k| fake_parent.get(k).cloned(), true);
        assert!(unix_env.iter().any(|(k, v)| {
            *k == "XDG_RUNTIME_DIR" && v == &OsString::from("/run/user/1000/custom")
        }));
        assert!(unix_env.iter().any(|(k, _)| *k == "PATH"));
        assert!(unix_env.iter().any(|(k, _)| *k == "LD_LIBRARY_PATH"));
        assert!(
            !unix_env
                .iter()
                .any(|(k, _)| *k == "HYPERLIQUID_PRIVATE_KEY")
        );
        assert!(!unix_env.iter().any(|(k, _)| *k == "AWS_SECRET_ACCESS_KEY"));

        let win_env = collect_whitelisted_host_env(|k| fake_parent.get(k).cloned(), false);
        assert!(!win_env.iter().any(|(k, _)| *k == "XDG_RUNTIME_DIR"));
    }

    #[test]
    #[ignore]
    fn child_exit_immediately_helper() {
        std::process::exit(42);
    }

    #[test]
    #[ignore]
    fn child_wrong_token_helper() {
        let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
        let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
        let mut stream = connect_sync(&ep).expect("connect_sync");
        let bad_token = [0xEEu8; WIRE_TOKEN_BYTES];
        let _ = stream.write_all(&bad_token);
        let _ = stream.flush();
        std::thread::sleep(Duration::from_secs(5));
    }

    #[test]
    #[ignore]
    fn child_stdout_noise_helper() {
        // Spam raw bytes to stdout before and after connecting to prove Stdio::null() isolation.
        println!("RAW STDOUT GARBAGE BEFORE CONNECT 1234567890");
        let _ = io::stdout().flush();

        let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
        let token_hex = env::var(STRATEGY_TOKEN_ENV).expect("token env");
        let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
        let token = decode_token_hex(&token_hex).expect("valid token hex");

        let mut stream = connect_sync(&ep).expect("connect_sync");
        stream.write_all(&token).expect("write token");
        stream.flush().expect("flush token");

        println!("RAW STDOUT GARBAGE AFTER TOKEN");
        let _ = io::stdout().flush();

        let write_stream = stream.try_clone().expect("try_clone");
        let mut reader = SyncWireReader::new(stream);
        let mut writer = SyncWireWriter::new(write_stream);

        writer
            .write_reply(&WireReply::Ready {
                callbacks: StrategyMarketCallbacks {
                    quote: true,
                    ..Default::default()
                },
                indicators: StrategyIndicatorSubscriptions::default(),
                execution_callbacks: false,
                param_schema: BTreeMap::new(),
                initial_params: BTreeMap::new(),
                commands: Vec::new(),
                capabilities: BTreeSet::new(),
            })
            .expect("send Ready");

        println!("RAW STDOUT GARBAGE AFTER READY");
        let _ = io::stdout().flush();

        assert!(matches!(
            reader.read_request().expect("read Start"),
            Some(WireRequest::Start { .. })
        ));
        writer
            .write_reply(&WireReply::Completed { logs: Vec::new() })
            .expect("send CompletedEmpty");

        assert_eq!(
            reader.read_request().expect("read Stop"),
            Some(WireRequest::Stop)
        );
        writer
            .write_reply(&WireReply::Completed {
                logs: vec!["clean-stop".into()],
            })
            .expect("send CompletedWithLogs");

        assert_eq!(
            reader.read_request().expect("read FinishStop"),
            Some(WireRequest::FinishStop)
        );
        writer
            .write_reply(&WireReply::Completed { logs: Vec::new() })
            .expect("send final CompletedEmpty");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn early_child_crash_fails_fast_without_waiting_for_handshake_timeout() {
        let endpoint = next_strategy_endpoint(Environment::Paper).unwrap();
        let token = generate_wire_token();
        let listener = LocalListener::bind(&endpoint).unwrap();
        let exe = env::current_exe().unwrap();

        let mut cmd = build_strategy_host_command(
            &exe,
            Path::new("unused.ts"),
            None,
            SIMULATED_PENDING_TRADES,
            &endpoint,
            &token,
        );
        cmd.args([
            "--exact",
            "strategy_supervisor::tests::child_exit_immediately_helper",
            "--ignored",
        ]);
        let child = cmd.spawn().unwrap();

        let started = StdInstant::now();
        let err = match complete_host_handshake(child, listener, token, None).await {
            Ok(_) => panic!("early crashing child must fail handshake"),
            Err(err) => err,
        };
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "expected fast failure on early crash, took {elapsed:?}: {err}"
        );
        assert!(
            err.to_string().contains("exited during startup"),
            "unexpected error message: {err}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn wrong_token_is_rejected_immediately_and_child_is_killed() {
        let endpoint = next_strategy_endpoint(Environment::Paper).unwrap();
        let token = [0x11u8; WIRE_TOKEN_BYTES];
        let listener = LocalListener::bind(&endpoint).unwrap();
        let exe = env::current_exe().unwrap();

        let mut cmd = build_strategy_host_command(
            &exe,
            Path::new("unused.ts"),
            None,
            SIMULATED_PENDING_TRADES,
            &endpoint,
            &token,
        );
        cmd.args([
            "--exact",
            "strategy_supervisor::tests::child_wrong_token_helper",
            "--ignored",
        ]);
        let child = cmd.spawn().unwrap();

        let started = StdInstant::now();
        let err = match complete_host_handshake(child, listener, token, None).await {
            Ok(_) => panic!("wrong token must be rejected"),
            Err(err) => err,
        };
        let elapsed = started.elapsed();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert!(
            elapsed < Duration::from_secs(2),
            "expected immediate token rejection, took {elapsed:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn child_stdout_noise_does_not_corrupt_strategy_wire_frames() {
        let endpoint = next_strategy_endpoint(Environment::Paper).unwrap();
        let token = generate_wire_token();
        let listener = LocalListener::bind(&endpoint).unwrap();
        let exe = env::current_exe().unwrap();

        let mut cmd = build_strategy_host_command(
            &exe,
            Path::new("unused.ts"),
            None,
            SIMULATED_PENDING_TRADES,
            &endpoint,
            &token,
        );
        cmd.args([
            "--exact",
            "strategy_supervisor::tests::child_stdout_noise_helper",
            "--ignored",
            "--nocapture",
        ]);
        let child = cmd.spawn().unwrap();

        let mut hs = complete_host_handshake(child, listener, token, None)
            .await
            .expect("handshake should succeed despite child stdout noise");
        assert!(hs.callbacks.quote);

        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        hs.writer
            .write_request(&WireRequest::Start {
                instrument_id,
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: Vec::new(),
                initial_params: BTreeMap::new(),
                capabilities: BTreeSet::new(),
            })
            .await
            .unwrap();
        assert_eq!(
            hs.reader.read_reply().await.unwrap(),
            Some(WireReply::Completed { logs: Vec::new() })
        );

        hs.writer.write_request(&WireRequest::Stop).await.unwrap();
        assert_eq!(
            hs.reader.read_reply().await.unwrap(),
            Some(WireReply::Completed {
                logs: vec!["clean-stop".into()],
            })
        );

        hs.writer
            .write_request(&WireRequest::FinishStop)
            .await
            .unwrap();
        assert_eq!(
            hs.reader.read_reply().await.unwrap(),
            Some(WireReply::Completed { logs: Vec::new() })
        );
        let status = timeout(CALLBACK_TIMEOUT, hs.child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success());
    }

    #[test]
    #[ignore]
    fn child_slow_ready_helper() {
        let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
        let token_hex = env::var(STRATEGY_TOKEN_ENV).expect("token env");
        let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
        let token = decode_token_hex(&token_hex).expect("valid token hex");
        let mut stream = connect_sync(&ep).expect("connect_sync");
        stream.write_all(&token).expect("write token");
        stream.flush().expect("flush token");
        // Stall before Ready until killed by parent shutdown.
        std::thread::sleep(Duration::from_secs(10));
    }

    #[test]
    fn replay_shutdown_during_in_flight_startup_prevents_mount_and_kills_child() {
        struct DropTrackerHandler {
            dropped: Arc<AtomicBool>,
        }

        impl BacktestStepHandler for DropTrackerHandler {
            fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
                BacktestStepOutput::default()
            }
        }

        impl Drop for DropTrackerHandler {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::Release);
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
            let reporter = crate::reporting::Reporter::start().unwrap();
            let jobs = Arc::new(
                ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap(),
            );
            let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Backtest {
                environment: Environment::Replay,
                jobs: Arc::clone(&jobs),
            }));

            let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let make_initial = |run_id: &str| StrategyStatus {
                name: "slow_replay".into(),
                instrument_id: Some(instrument_id),
                run_id: run_id.into(),
                version: "v1".into(),
                state: StrategyState::Starting,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };

            // Case A: Real child process mid-handshake when shutdown() fires -> interrupted fast,
            // child killed & reaped, nothing mounted or published as Running.
            let (child_spawned_tx, child_spawned_rx) = oneshot::channel::<u32>();
            let exe = env::current_exe().unwrap();
            let sup_a = Rc::clone(&supervisor);
            let jobs_a = Arc::clone(&jobs);
            let initial_a = make_initial("1-1000000000000000001");
            let start_a = tokio::task::spawn_local(async move {
                sup_a
                    .start_replay_run(
                        &jobs_a,
                        1,
                        initial_a,
                        None,
                        None,
                        StrategyId::from("VELO-STRAT-SHUTDOWN-A"),
                        move |_status_tx, _paused, cancel| {
                            let inner_rt = tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build()?;
                            inner_rt.block_on(async move {
                                let endpoint = next_strategy_endpoint(Environment::Replay)?;
                                let token = generate_wire_token();
                                let listener = LocalListener::bind(&endpoint)?;
                                let mut cmd = build_strategy_host_command(
                                    &exe,
                                    Path::new("unused.ts"),
                                    None,
                                    SIMULATED_PENDING_TRADES,
                                    &endpoint,
                                    &token,
                                );
                                cmd.args([
                                    "--exact",
                                    "strategy_supervisor::tests::child_slow_ready_helper",
                                    "--ignored",
                                ]);
                                let child = cmd.spawn()?;
                                let pid = child.id().unwrap_or(0);
                                let _ = child_spawned_tx.send(pid);
                                let _ =
                                    complete_host_handshake(child, listener, token, Some(cancel))
                                        .await?;
                                unreachable!("cancelled handshake must not succeed")
                            })
                        },
                    )
                    .await
            });

            // Wait until the child is spawned and inside the handshake.
            let child_pid = timeout(Duration::from_secs(2), child_spawned_rx)
                .await
                .expect("child spawn timeout")
                .unwrap();
            assert_ne!(child_pid, 0);
            tokio::time::sleep(Duration::from_millis(100)).await;

            // Case B: Startup thread that ignores cancellation and returns a ready handler
            // right after shutdown() sets closing = true -> handler must be dropped, never mounted.
            let dropped_b = Arc::new(AtomicBool::new(false));
            let dropped_b_clone = Arc::clone(&dropped_b);
            let (entered_b_tx, entered_b_rx) = oneshot::channel::<()>();
            let (release_b_tx, release_b_rx) = std::sync::mpsc::channel::<()>();
            let sup_b = Rc::clone(&supervisor);
            let jobs_b = Arc::clone(&jobs);
            let initial_b = make_initial("1-1000000000000000002");
            let start_b = tokio::task::spawn_local(async move {
                sup_b
                    .start_replay_run(
                        &jobs_b,
                        2,
                        initial_b,
                        None,
                        None,
                        StrategyId::from("VELO-STRAT-SHUTDOWN-B"),
                        move |_status_tx, _paused, _cancel| {
                            let _ = entered_b_tx.send(());
                            let _ = release_b_rx.recv();
                            Ok((
                                Box::new(DropTrackerHandler {
                                    dropped: dropped_b_clone,
                                }),
                                BridgeSubscriptions {
                                    instrument_id,
                                    quotes: true,
                                    trades: false,
                                    book_deltas: true,
                                    bar_types: vec![],
                                },
                            ))
                        },
                    )
                    .await
            });
            timeout(Duration::from_secs(2), entered_b_rx)
                .await
                .expect("case B thread start timeout")
                .unwrap();

            // Release Case B shortly after shutdown() begins so it returns right into the closing check.
            let release_task = tokio::task::spawn_local(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let _ = release_b_tx.send(());
            });

            let shutdown_started = StdInstant::now();
            supervisor.shutdown().await;
            let shutdown_elapsed = shutdown_started.elapsed();
            assert!(
                shutdown_elapsed < Duration::from_secs(2),
                "shutdown waited too long for cancelled replay starts: {shutdown_elapsed:?}"
            );
            release_task.await.unwrap();

            let err_a = start_a.await.unwrap().unwrap_err();
            assert_eq!(err_a.code, "strategy_control_unavailable");

            let err_b = start_b.await.unwrap().unwrap_err();
            assert_eq!(err_b.code, "strategy_control_unavailable");
            assert!(
                dropped_b.load(Ordering::Acquire),
                "returning handler after shutdown must be dropped, not mounted into ReplayJobManager"
            );

            // Verify zero strategies are registered or published as Running.
            let statuses = supervisor
                .handle(&StrategyCommand::Status { target: None }, None, None, None)
                .await
                .unwrap();
            assert!(
                statuses.is_empty(),
                "expected no strategy statuses after shutdown, got {statuses:?}"
            );
        }));
    }

    #[test]
    #[ignore]
    fn child_stall_in_on_start_helper() {
        let raw_ep = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
        let token_hex = env::var(STRATEGY_TOKEN_ENV).expect("token env");
        let marker_path = env::var(STRATEGY_SOURCE_ENV).expect("marker path env");
        let ep = Endpoint::from_raw_name(raw_ep).expect("valid raw endpoint");
        let token = decode_token_hex(&token_hex).expect("valid token hex");

        let mut stream = connect_sync(&ep).expect("connect_sync");
        stream.write_all(&token).expect("write token");
        stream.flush().expect("flush token");

        let write_stream = stream.try_clone().expect("try_clone");
        let mut reader = SyncWireReader::new(stream);
        let mut writer = SyncWireWriter::new(write_stream);

        writer
            .write_reply(&WireReply::Ready {
                callbacks: StrategyMarketCallbacks {
                    quote: true,
                    ..Default::default()
                },
                indicators: StrategyIndicatorSubscriptions::default(),
                execution_callbacks: false,
                param_schema: BTreeMap::new(),
                initial_params: BTreeMap::new(),
                commands: Vec::new(),
                capabilities: BTreeSet::new(),
            })
            .expect("send Ready");

        assert!(matches!(
            reader.read_request().expect("read Start"),
            Some(WireRequest::Start { .. })
        ));
        std::fs::write(&marker_path, "entered_on_start").expect("write marker");

        // Stall inside on_start until killed by parent shutdown.
        std::thread::sleep(Duration::from_secs(10));
    }

    #[test]
    fn replay_shutdown_during_on_start_kills_child_and_never_mounts() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
            let reporter = crate::reporting::Reporter::start().unwrap();
            let jobs =
                Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
            let instrument = jobs.resolve_instrument("BTC").unwrap();
            let instrument_id = instrument.id();
            let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Backtest {
                environment: Environment::Replay,
                jobs: Arc::clone(&jobs),
            }));

            let marker_dir = tempfile::tempdir().unwrap();
            let marker_path = marker_dir.path().join("on_start_marker.txt");
            let marker_path_child = marker_path.clone();

            let initial = StrategyStatus {
                name: "stalled_on_start".into(),
                instrument_id: Some(instrument_id),
                run_id: "1-1000000000000000010".into(),
                version: "v1".into(),
                state: StrategyState::Starting,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };

            let exe = env::current_exe().unwrap();
            let sup_clone = Rc::clone(&supervisor);
            let jobs_clone = Arc::clone(&jobs);
            let start_task = tokio::task::spawn_local(async move {
                sup_clone
                    .start_replay_run(
                        &jobs_clone,
                        10,
                        initial,
                        None,
                        None,
                        StrategyId::from("VELO-STRAT-ON-START-CANCEL"),
                        move |status_tx, paused, cancel| {
                            let inner_rt = tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build()?;
                            let handshake = inner_rt.block_on(async {
                                let endpoint = next_strategy_endpoint(Environment::Replay)?;
                                let token = generate_wire_token();
                                let listener = LocalListener::bind(&endpoint)?;
                                let mut cmd = build_strategy_host_command(
                                    &exe,
                                    &marker_path_child,
                                    None,
                                    SIMULATED_PENDING_TRADES,
                                    &endpoint,
                                    &token,
                                );
                                cmd.args([
                                    "--exact",
                                    "strategy_supervisor::tests::child_stall_in_on_start_helper",
                                    "--ignored",
                                ]);
                                let child = cmd.spawn()?;
                                complete_host_handshake(
                                    child,
                                    listener,
                                    token,
                                    Some(Arc::clone(&cancel)),
                                )
                                .await
                            })?;
                            let staged = StagedStrategy {
                                source: tempfile::NamedTempFile::new()?,
                                indicators: None,
                            };
                            let (handler, subs) =
                                SubprocessBacktestStepHandler::finish_start_from_handshake(
                                    staged,
                                    inner_rt,
                                    handshake,
                                    StrategyId::from("VELO-STRAT-ON-START-CANCEL"),
                                    instrument,
                                    status_tx,
                                    paused,
                                    Some(&cancel),
                                )?;
                            Ok((Box::new(handler), subs))
                        },
                    )
                    .await
            });

            // Wait deterministically until the child has sent Ready AND received WireRequest::Start.
            timeout(Duration::from_secs(3), async {
                loop {
                    if std::fs::read_to_string(&marker_path).ok().as_deref()
                        == Some("entered_on_start")
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("child never reached on_start");

            let shutdown_started = StdInstant::now();
            supervisor.shutdown().await;
            let elapsed = shutdown_started.elapsed();
            assert!(
                elapsed < Duration::from_secs(2),
                "shutdown stalled on blocked on_start: {elapsed:?}"
            );

            let err = start_task.await.unwrap().unwrap_err();
            assert_eq!(err.code, "strategy_control_unavailable");

            let statuses = supervisor
                .handle(&StrategyCommand::Status { target: None }, None, None, None)
                .await
                .unwrap();
            assert!(statuses.is_empty());
        }));
    }

    #[test]
    fn replay_start_preserves_terminal_state_published_before_or_during_mount() {
        struct NoopHandler;
        impl BacktestStepHandler for NoopHandler {
            fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
                BacktestStepOutput::default()
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
            let reporter = crate::reporting::Reporter::start().unwrap();
            let jobs =
                Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
            let instrument_id = jobs.resolve_instrument("BTC").unwrap().id();
            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Backtest {
                environment: Environment::Replay,
                jobs: Arc::clone(&jobs),
            });

            for (idx, (terminal_state, last_err)) in [
                (StrategyState::Faulted, Some("immediate fault".to_owned())),
                (StrategyState::Stopped, None),
            ]
            .into_iter()
            .enumerate()
            {
                let run_id = format!("1-100000000000000002{idx}");
                let initial = StrategyStatus {
                    name: format!("terminal_{idx}"),
                    instrument_id: Some(instrument_id),
                    run_id: run_id.clone(),
                    version: "v1".into(),
                    state: StrategyState::Starting,
                    quotes_processed: 0,
                    trades_processed: 0,
                    book_updates_processed: 0,
                    bars_processed: 0,
                    market_events_dropped: 0,
                    bars_dropped: 0,
                    candle_interval: None,
                    recent_logs: Vec::new(),
                    last_error: None,
                    param_version: 1,
                    params: BTreeMap::new(),
                    param_schema: BTreeMap::new(),
                    commands: Vec::new(),
                    run_epoch: 1,
                };
                let err_clone = last_err.clone();
                let returned = supervisor
                    .start_replay_run(
                        &jobs,
                        20 + idx as u128,
                        initial,
                        None,
                        None,
                        StrategyId::from(format!("VELO-STRAT-TERM-{idx}").as_str()),
                        move |status_tx, _paused, _cancel| {
                            status_tx.send_modify(|s| {
                                s.state = terminal_state;
                                s.last_error = err_clone;
                            });
                            Ok((
                                Box::new(NoopHandler),
                                BridgeSubscriptions {
                                    instrument_id,
                                    quotes: true,
                                    trades: false,
                                    book_deltas: true,
                                    bar_types: vec![],
                                },
                            ))
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(returned.state, terminal_state);
                assert_eq!(returned.last_error, last_err);

                let queried = supervisor
                    .handle(
                        &StrategyCommand::Status {
                            target: Some(run_id),
                        },
                        None,
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                assert_eq!(queried.len(), 1);
                assert_eq!(queried[0].state, terminal_state);
                assert_eq!(queried[0].last_error, last_err);
            }

            supervisor.shutdown().await;
        }));
    }

    #[test]
    fn stale_run_epoch_trade_intent_is_deterministically_rejected() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let gate = AtomicU64::new(1);
            assert!(check_run_epoch(1, &gate).is_ok());

            // Handover advances run_epoch from 1 -> 2.
            gate.store(2, Ordering::Release);
            let err = check_run_epoch(1, &gate).unwrap_err();
            assert_eq!(err.code, "stale_run_epoch");
            assert!(err.message.contains("stale run_epoch 1"), "{}", err.message);

            // Late/in-flight trade intent carrying old epoch 1 MUST fail before execution!
            let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
                crate::command::instrument().unwrap(),
            );
            let trade = StrategyTrade::Market {
                side: nautilus_model::enums::OrderSide::Buy,
                amount: "0.01".into(),
                slippage_bps: None,
                sl: None,
                tp: None,
                reduce_only: false,
            };
            let err = execute_strategy_trade(
                &SupervisorBackend::OfflinePaperFixture,
                StrategyId::from("VELO-STRAT-STALE"),
                &inst,
                trade,
                None,
                1,
                &gate,
            )
            .await
            .unwrap_err();
            assert_eq!(err.code, "stale_run_epoch");
        });
    }

    #[test]
    fn handover_full_control_queue_leaves_source_running_with_original_epoch() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let workdir = tempfile::tempdir().unwrap();
            let strat_dir = workdir.path().join("strategies");
            std::fs::create_dir_all(&strat_dir).unwrap();
            std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
            std::fs::write(
                strat_dir.join("target_ok.ts"),
                r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({ on_quote() {} });
"#,
            )
            .unwrap();

            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
            let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
                crate::command::instrument().unwrap(),
            );
            let inst_id = inst.id();
            let run_id = "test-saturated-source".to_owned();
            let epoch_gate = Arc::new(AtomicU64::new(1));
            let initial = StrategyStatus {
                name: "source_ok".into(),
                instrument_id: Some(inst_id),
                run_id: run_id.clone(),
                version: "v1".into(),
                state: StrategyState::Running,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };
            let (status_tx, status_rx) = watch::channel(initial);
            // Bounded channel of size 1, pre-filled so `try_reserve()` fails with `Full`.
            let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
            let (dummy_reply, _dummy_rx) = oneshot::channel();
            cmd_tx
                .try_send(Control::Lifecycle {
                    action: ControlAction::Pause,
                    reply: dummy_reply,
                })
                .unwrap();

            {
                let mut runs = supervisor.runs.lock().await;
                runs.entries.push_front(ManagedRun {
                    started: 1,
                    candle_interval: None,
                    workdir: Some(workdir.path().to_path_buf()),
                    epoch_gate: Arc::clone(&epoch_gate),
                    status: status_rx,
                    telemetry: None,
                    commands: cmd_tx,
                    shutdown: None,
                    supervisor: None,
                });
            }

            let exe = env::current_exe().unwrap();
            let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
            let runner_bin = exe
                .ancestors()
                .find_map(|dir| {
                    let candidate = dir.join(&runner_name);
                    candidate.is_file().then_some(candidate)
                })
                .expect("built velo-runner binary in target directory");

            let err = supervisor
                .handover_with_options(
                    &run_id,
                    "target_ok",
                    None,
                    Some(workdir.path()),
                    Some(runner_bin),
                    None,
                )
                .await
                .unwrap_err();
            assert_eq!(err.code, "strategy_control_unavailable", "{}", err.message);
            assert!(
                err.message.contains("control queue is full"),
                "{}",
                err.message
            );

            // Critical Fix 4 invariants: epoch gate and instrument epoch are UNTOUCHED,
            // source remains Running, and trades carrying epoch 1 still pass `check_run_epoch`!
            assert_eq!(epoch_gate.load(Ordering::Acquire), 1);
            assert_eq!(supervisor.runs.lock().await.current_epoch(inst_id), 1);
            assert_eq!(status_tx.borrow().state, StrategyState::Running);
            assert!(check_run_epoch(1, &epoch_gate).is_ok());

            // Draining the saturated control message leaves no leaked handover state.
            assert!(cmd_rx.try_recv().is_ok());
            assert!(supervisor.runs.lock().await.active_handovers.is_empty());
        }));
    }

    #[test]
    fn handover_slow_multi_twap_timeout_aborts_fail_closed_without_stopping_source() {
        let _live_node_guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::sync::Mutex as StdMutex;

        use nautilus_model::{
            enums::OrderSide,
            types::{Currency, Money, Quantity},
        };
        use velo_venues::{
            VenueExtension, VenueRegistry, VenueResult, VenueTwapHistoryEntry, VenueTwapParams,
            VenueTwapStatus,
        };

        #[derive(Debug)]
        struct VerySlowTwapExt {
            venue: nautilus_model::identifiers::Venue,
            next_id: AtomicU64,
            statuses: StdMutex<HashMap<u64, VenueTwapStatus>>,
        }

        #[async_trait::async_trait]
        impl VenueExtension for VerySlowTwapExt {
            fn venue(&self) -> nautilus_model::identifiers::Venue {
                self.venue
            }

            async fn submit_native_twap(
                &self,
                _instrument: &InstrumentAny,
                _params: VenueTwapParams,
            ) -> VenueResult<u64> {
                let id = self.next_id.fetch_add(1, Ordering::Relaxed);
                self.statuses
                    .lock()
                    .unwrap()
                    .insert(id, VenueTwapStatus::Activated);
                Ok(id)
            }

            async fn cancel_native_twap(
                &self,
                _instrument: &InstrumentAny,
                twap_id: u64,
            ) -> VenueResult<()> {
                // Exceeds the daemon handover budget below (250ms).
                tokio::time::sleep(Duration::from_millis(650)).await;
                self.statuses
                    .lock()
                    .unwrap()
                    .insert(twap_id, VenueTwapStatus::Terminated);
                Ok(())
            }

            async fn query_twap_history(
                &self,
                instrument: &InstrumentAny,
                _limit: Option<usize>,
            ) -> VenueResult<Vec<VenueTwapHistoryEntry>> {
                let rows = self
                    .statuses
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(&twap_id, &status)| VenueTwapHistoryEntry {
                        twap_id: Some(twap_id),
                        instrument_id: instrument.id(),
                        side: OrderSide::Buy,
                        quantity: Quantity::from("0.01"),
                        executed_qty: Quantity::from("0"),
                        executed_notional: rust_decimal::Decimal::ZERO,
                        minutes: 5,
                        reduce_only: false,
                        randomize: false,
                        status,
                        ts_created: nautilus_core::UnixNanos::from(1),
                        ts_event: nautilus_core::UnixNanos::from(2),
                    })
                    .collect();
                Ok(rows)
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let workdir = tempfile::tempdir().unwrap();
            let strat_dir = workdir.path().join("strategies");
            std::fs::create_dir_all(&strat_dir).unwrap();
            std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
            std::fs::write(
                strat_dir.join("target_never_start.ts"),
                r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({ on_quote() {} });
"#,
            )
            .unwrap();

            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let host = velod::live_host::LiveNodeHost::build_paper(
                &registry,
                nautilus_model::identifiers::TraderId::from("TRADER-HO-TO"),
                venue,
                Money::new(10_000.0, Currency::USDC()),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            let mock_ext = Arc::new(VerySlowTwapExt {
                venue,
                next_id: AtomicU64::new(9001),
                statuses: StdMutex::new(HashMap::new()),
            });
            let exe = env::current_exe().unwrap();
            let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
            let runner_bin = exe
                .ancestors()
                .find_map(|dir| {
                    let candidate = dir.join(&runner_name);
                    candidate.is_file().then_some(candidate)
                })
                .expect("built velo-runner binary in target directory");
            let wd_path = workdir.path().to_path_buf();

            host.run_hosted(move |mut ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                ctx.extensions.insert(venue, mock_ext.clone());
                let inst = ctx.resolve_instrument("btc").unwrap();
                let run_id = "test-slow-twap-src".to_owned();
                let strat_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());

                // Submit two active strategy native TWAPs whose cancellations exceed the budget.
                let trade = StrategyTrade::Twap {
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    minutes: 5,
                    randomize: false,
                    reduce_only: false,
                };
                ctx.execute_strategy_trade(strat_id, &trade, &inst)
                    .await
                    .unwrap();
                ctx.execute_strategy_trade(strat_id, &trade, &inst)
                    .await
                    .unwrap();

                let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Live {
                    environment: Environment::Paper,
                    state: crate::local::new_shared_live_state(ctx.clone(), true, Some(24)),
                });
                let epoch_gate = Arc::new(AtomicU64::new(1));
                let initial = StrategyStatus {
                    name: "slow_twap_src".into(),
                    instrument_id: Some(inst.id()),
                    run_id: run_id.clone(),
                    version: "v1".into(),
                    state: StrategyState::Running,
                    quotes_processed: 0,
                    trades_processed: 0,
                    book_updates_processed: 0,
                    bars_processed: 0,
                    market_events_dropped: 0,
                    bars_dropped: 0,
                    candle_interval: None,
                    recent_logs: Vec::new(),
                    last_error: None,
                    param_version: 1,
                    params: BTreeMap::new(),
                    param_schema: BTreeMap::new(),
                    commands: Vec::new(),
                    run_epoch: 1,
                };
                let (status_tx, status_rx) = watch::channel(initial);
                let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
                let stop_seen = Arc::new(AtomicBool::new(false));
                let stop_seen_task = Arc::clone(&stop_seen);
                let status_task = status_tx.clone();
                let supervisor_task = tokio::task::spawn_local(async move {
                    while let Some(ctrl) = cmd_rx.recv().await {
                        match ctrl {
                            Control::FreezeForHandover { reply, .. } => {
                                status_task.send_modify(|s| s.state = StrategyState::Paused);
                                let _ = reply.send(Ok(status_task.borrow().clone()));
                            }
                            Control::Lifecycle {
                                action: ControlAction::Stop,
                                reply,
                            } => {
                                stop_seen_task.store(true, Ordering::SeqCst);
                                status_task.send_modify(|s| s.state = StrategyState::Stopped);
                                let _ = reply.send(Ok(status_task.borrow().clone()));
                                break;
                            }
                            _ => {}
                        }
                    }
                });

                {
                    let mut runs = supervisor.runs.lock().await;
                    runs.entries.push_front(ManagedRun {
                        started: 1,
                        candle_interval: None,
                        workdir: Some(wd_path.clone()),
                        epoch_gate: Arc::clone(&epoch_gate),
                        status: status_rx,
                        telemetry: None,
                        commands: cmd_tx,
                        shutdown: None,
                        supervisor: Some(supervisor_task),
                    });
                }

                // Enforce a short 250ms daemon handover budget (strictly shorter than the 650ms
                // TWAP cancel latency) and confirm immediate fail-closed abort!
                let err = supervisor
                    .handover_with_options(
                        &run_id,
                        "target_never_start",
                        None,
                        Some(&wd_path),
                        Some(runner_bin),
                        Some(Duration::from_millis(250)),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(err.code, "handover_unresolved_orders", "{}", err.message);
                assert!(
                    err.message.to_ascii_lowercase().contains("timed out"),
                    "{}",
                    err.message
                );

                // Critical Fix 3 safety invariant: source stays Paused (NEVER stopped), and
                // target strategy was NEVER launched — even after waiting past the venue delay!
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert!(
                    !stop_seen.load(Ordering::SeqCst),
                    "source must NOT be stopped after handover timeout"
                );
                assert_eq!(status_tx.borrow().state, StrategyState::Paused);
                let runs = supervisor.runs.lock().await;
                assert_eq!(
                    runs.entries.len(),
                    1,
                    "target strategy must NOT be launched after timeout"
                );
                assert_eq!(runs.entries[0].status.borrow().run_id, run_id);
                Ok(())
            })
            .await
            .unwrap();
        }));
    }

    #[test]
    fn handover_live_target_startup_timeout_aborts_target_and_blocks_late_orders() {
        let _live_node_guard = velod::live_host::LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use nautilus_model::types::{Currency, Money};
        use velo_venues::VenueRegistry;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let workdir = tempfile::tempdir().unwrap();
            let strat_dir = workdir.path().join("strategies");
            std::fs::create_dir_all(&strat_dir).unwrap();
            std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
            // Target passes `Ready` handshake fast, then stalls `on_start` past the handover
            // deadline and tries to submit a resting limit order on completion + on quote.
            std::fs::write(
                strat_dir.join("slow_start_trader.ts"),
                r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_start(ctx) {
    const until = Date.now() + 1200;
    while (Date.now() < until) {}
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "50000.0", tif: "gtc" });
  },
  on_quote(ctx) {
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "50000.0", tif: "gtc" });
  },
});
"#,
            )
            .unwrap();

            let registry = VenueRegistry::with_defaults();
            let venue = registry.default_venue();
            let host = velod::live_host::LiveNodeHost::build_paper(
                &registry,
                nautilus_model::identifiers::TraderId::from("TRADER-HO-START-TO"),
                venue,
                Money::new(10_000.0, Currency::USDC()),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            let exe = env::current_exe().unwrap();
            let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
            let runner_bin = exe
                .ancestors()
                .find_map(|dir| {
                    let candidate = dir.join(&runner_name);
                    candidate.is_file().then_some(candidate)
                })
                .expect("built velo-runner binary in target directory");
            let wd_path = workdir.path().to_path_buf();

            host.run_hosted(move |ctx| async move {
                ctx.wait_until_running(Duration::from_secs(5)).await?;
                let inst = ctx.resolve_instrument("btc").unwrap();
                let run_id = "test-live-start-to-src".to_owned();

                let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Live {
                    environment: Environment::Paper,
                    state: crate::local::new_shared_live_state(ctx.clone(), true, Some(24)),
                });
                let epoch_gate = Arc::new(AtomicU64::new(1));
                let initial = StrategyStatus {
                    name: "src_strat".into(),
                    instrument_id: Some(inst.id()),
                    run_id: run_id.clone(),
                    version: "v1".into(),
                    state: StrategyState::Running,
                    quotes_processed: 0,
                    trades_processed: 0,
                    book_updates_processed: 0,
                    bars_processed: 0,
                    market_events_dropped: 0,
                    bars_dropped: 0,
                    candle_interval: None,
                    recent_logs: Vec::new(),
                    last_error: None,
                    param_version: 1,
                    params: BTreeMap::new(),
                    param_schema: BTreeMap::new(),
                    commands: Vec::new(),
                    run_epoch: 1,
                };
                let (status_tx, status_rx) = watch::channel(initial);
                let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
                let status_task = status_tx.clone();
                let supervisor_task = tokio::task::spawn_local(async move {
                    while let Some(ctrl) = cmd_rx.recv().await {
                        match ctrl {
                            Control::FreezeForHandover { reply, .. } => {
                                status_task.send_modify(|s| s.state = StrategyState::Paused);
                                let _ = reply.send(Ok(status_task.borrow().clone()));
                            }
                            Control::Lifecycle {
                                action: ControlAction::Stop,
                                reply,
                            } => {
                                status_task.send_modify(|s| s.state = StrategyState::Stopped);
                                let _ = reply.send(Ok(status_task.borrow().clone()));
                                break;
                            }
                            _ => {}
                        }
                    }
                });
                {
                    let mut runs = supervisor.runs.lock().await;
                    runs.entries.push_front(ManagedRun {
                        started: 1,
                        candle_interval: None,
                        workdir: Some(wd_path.clone()),
                        epoch_gate: Arc::clone(&epoch_gate),
                        status: status_rx,
                        telemetry: None,
                        commands: cmd_tx,
                        shutdown: None,
                        supervisor: Some(supervisor_task),
                    });
                }

                // 650ms total budget: Ready handshake finishes fast (~100ms), source stops,
                // then target `on_start` stalls 1200ms past the deadline -> must timeout,
                // fence/kill/reap target BEFORE returning `handover_target_start_failed`.
                let err = supervisor
                    .handover_with_options(
                        &run_id,
                        "slow_start_trader",
                        None,
                        Some(&wd_path),
                        Some(runner_bin),
                        Some(Duration::from_millis(650)),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(err.code, "handover_target_start_failed", "{}", err.message);
                assert!(
                    err.message.contains("cleanly stopped")
                        && err
                            .message
                            .contains("timed out waiting for target strategy"),
                    "{}",
                    err.message
                );

                // Target MUST already be removed/terminated when handover returns error.
                {
                    let runs = supervisor.runs.lock().await;
                    assert!(
                        runs.entries
                            .iter()
                            .all(|r| r.status.borrow().name != "slow_start_trader"),
                        "timed-out target must be aborted and removed before returning error"
                    );
                }

                // Wait past the 1200ms `on_start` delay and verify target NEVER becomes Running
                // and submits ZERO orders!
                tokio::time::sleep(Duration::from_millis(750)).await;
                {
                    let runs = supervisor.runs.lock().await;
                    assert!(
                        runs.entries
                            .iter()
                            .all(|r| r.status.borrow().state != StrategyState::Running),
                        "aborted target must never reach Running"
                    );
                }
                assert!(
                    ctx.cache
                        .borrow()
                        .orders(None, None, None, None, None)
                        .is_empty(),
                    "aborted target must submit zero orders after handover timeout"
                );
                Ok(())
            })
            .await
            .unwrap();
        }));
    }

    #[test]
    fn handover_preflight_timeout_leaves_source_running_with_original_epoch() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let workdir = tempfile::tempdir().unwrap();
            let strat_dir = workdir.path().join("strategies");
            std::fs::create_dir_all(&strat_dir).unwrap();
            std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
            // Slow top-level module evaluation blocks `WireReply::Ready` past the handover deadline.
            std::fs::write(
                strat_dir.join("slow_preflight.ts"),
                r#"
import { VeloStrategy } from "@velo/strategy-sdk";
const until = Date.now() + 800;
while (Date.now() < until) {}
export default VeloStrategy({ on_quote() {} });
"#,
            )
            .unwrap();

            let exe = env::current_exe().unwrap();
            let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
            let runner_bin = exe
                .ancestors()
                .find_map(|dir| {
                    let candidate = dir.join(&runner_name);
                    candidate.is_file().then_some(candidate)
                })
                .expect("built velo-runner binary in target directory");

            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::OfflinePaperFixture);
            let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let run_id = "test-preflight-timeout-src".to_owned();
            let epoch_gate = Arc::new(AtomicU64::new(1));
            let initial = StrategyStatus {
                name: "src_strat".into(),
                instrument_id: Some(instrument_id),
                run_id: run_id.clone(),
                version: "v1".into(),
                state: StrategyState::Running,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };
            let (status_tx, status_rx) = watch::channel(initial);
            let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
            {
                let mut runs = supervisor.runs.lock().await;
                runs.entries.push_front(ManagedRun {
                    started: 1,
                    candle_interval: None,
                    workdir: Some(workdir.path().to_path_buf()),
                    epoch_gate: Arc::clone(&epoch_gate),
                    status: status_rx,
                    telemetry: None,
                    commands: cmd_tx,
                    shutdown: None,
                    supervisor: None,
                });
            }

            let started = StdInstant::now();
            let err = supervisor
                .handover_with_options(
                    &run_id,
                    "slow_preflight",
                    None,
                    Some(workdir.path()),
                    Some(runner_bin),
                    Some(Duration::from_millis(120)),
                )
                .await
                .unwrap_err();
            let elapsed = started.elapsed();
            assert_eq!(err.code, "handover_timeout", "{}", err.message);
            assert!(
                elapsed < Duration::from_secs(2),
                "preflight timeout must abort promptly within budget, took {elapsed:?}"
            );
            // Source was NEVER touched: epoch gate unchanged, status Running, no Freeze sent!
            assert_eq!(epoch_gate.load(Ordering::Acquire), 1);
            assert_eq!(status_tx.borrow().state, StrategyState::Running);
            assert!(
                cmd_rx.try_recv().is_err(),
                "source must not receive FreezeForHandover after preflight timeout"
            );
            assert!(supervisor.runs.lock().await.active_handovers.is_empty());
        }));
    }

    #[test]
    fn handover_replay_mount_timeout_cancels_late_attachment_after_engine_resumes() {
        use std::{fs::File, sync::mpsc as std_mpsc};

        use arrow_array::{
            Int64Array, RecordBatch,
            builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
        };
        use arrow_schema::{DataType, Field};
        use parquet::arrow::ArrowWriter;
        use velo_command::dsl::{ReplayCommand, ReplayInput};
        use velod::bridge::{BacktestStepInput, BacktestStepOutput};

        struct StallingHandler {
            entered: Option<oneshot::Sender<()>>,
            release: std_mpsc::Receiver<()>,
        }

        impl BacktestStepHandler for StallingHandler {
            fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
                if let Some(tx) = self.entered.take() {
                    let _ = tx.send(());
                    let _ = self.release.recv();
                }
                BacktestStepOutput::default()
            }
        }

        struct CancelledTargetHandler {
            stepped: Arc<AtomicBool>,
            dropped: Arc<AtomicBool>,
        }

        impl BacktestStepHandler for CancelledTargetHandler {
            fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
                self.stepped.store(true, Ordering::SeqCst);
                BacktestStepOutput::default()
            }
        }

        impl Drop for CancelledTargetHandler {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let parquet_path = dir.path().join("replay_mount_timeout.parquet");
        {
            let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
                vec![
                    Field::new("px", DataType::Utf8, false),
                    Field::new("sz", DataType::Utf8, false),
                    Field::new("n", DataType::Int32, false),
                ],
                6,
            )));
            for _ in 0..3 {
                for price in ["50000.0", "50001.0"] {
                    let side = levels.values();
                    let level = side.values();
                    level
                        .field_builder::<StringBuilder>(0)
                        .unwrap()
                        .append_value(price);
                    level
                        .field_builder::<StringBuilder>(1)
                        .unwrap()
                        .append_value("2.00000");
                    level
                        .field_builder::<Int32Builder>(2)
                        .unwrap()
                        .append_value(1);
                    level.append(true);
                    side.append(true);
                }
                levels.append(true);
            }
            let batch = RecordBatch::try_from_iter([
                (
                    "time",
                    Arc::new(Int64Array::from(vec![1000, 2000, 3000])) as _,
                ),
                ("levels", Arc::new(levels.finish()) as _),
            ])
            .unwrap();
            let mut writer =
                ArrowWriter::try_new(File::create(&parquet_path).unwrap(), batch.schema(), None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
            let reporter = crate::reporting::Reporter::start().unwrap();
            let jobs =
                Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Backtest {
                environment: Environment::Replay,
                jobs: Arc::clone(&jobs),
            });
            let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

            // Mount a stalling strategy before `replay start` so the engine stalls on frame 1.
            let (entered_tx, entered_rx) = oneshot::channel();
            let (release_tx, release_rx) = std_mpsc::channel();
            jobs.mount_strategy(MountedBacktestStrategy {
                strategy_id: StrategyId::from("VELO-STRAT-STALLER"),
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id,
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                    },
                    handler: Box::new(StallingHandler {
                        entered: Some(entered_tx),
                        release: release_rx,
                    }),
                },
                telemetry: BridgeTelemetry::default(),
                activation_gate: velod::bridge::MountActivationGate::committed(),
            })
            .await
            .unwrap();

            jobs.handle_replay(&ReplayCommand::Input {
                spec: ReplayInput {
                    path: parquet_path.clone(),
                    from: 0,
                    to: 10_000,
                    speed: rust_decimal::Decimal::from(1000),
                },
            })
            .await
            .unwrap();
            jobs.handle_replay(&ReplayCommand::Start).await.unwrap();

            // Wait until the BacktestEngine thread is actively stalled inside `on_step`.
            timeout(Duration::from_secs(5), entered_rx)
                .await
                .expect("stalling handler did not enter")
                .unwrap();

            // Attempt to mount a handover target strategy with a short 150ms deadline while the
            // engine is stalled -> must time out within budget and cancel the queued mount!
            let target_stepped = Arc::new(AtomicBool::new(false));
            let target_dropped = Arc::new(AtomicBool::new(false));
            let stepped_clone = Arc::clone(&target_stepped);
            let dropped_clone = Arc::clone(&target_dropped);
            let target_initial = StrategyStatus {
                name: "late_target".into(),
                instrument_id: Some(instrument_id),
                run_id: "replay-late-target".into(),
                version: "v1".into(),
                state: StrategyState::Starting,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 2,
            };
            let mount_deadline = Instant::now() + Duration::from_millis(150);
            let started = StdInstant::now();
            let err = supervisor
                .start_replay_run_with_controls(
                    &jobs,
                    99,
                    target_initial,
                    None,
                    None,
                    StrategyId::from("VELO-STRAT-LATE-TARGET"),
                    Arc::new(AtomicU64::new(2)),
                    None,
                    Some(mount_deadline),
                    move |_status_tx, _paused, _cancel| {
                        Ok((
                            Box::new(CancelledTargetHandler {
                                stepped: stepped_clone,
                                dropped: dropped_clone,
                            }),
                            BridgeSubscriptions {
                                instrument_id,
                                quotes: true,
                                trades: false,
                                book_deltas: true,
                                bar_types: vec![],
                            },
                        ))
                    },
                )
                .await
                .unwrap_err();
            let elapsed = started.elapsed();
            assert_eq!(err.code, "handover_timeout", "{}", err.message);
            assert!(
                elapsed < Duration::from_secs(2),
                "replay mount must abort promptly at deadline, took {elapsed:?}"
            );

            // Release the stalled engine so it drains the queued `AttachStrategy` and runs
            // all remaining frames to completion.
            let _ = release_tx.send(());
            for _ in 0..50 {
                let st = jobs
                    .handle_replay(&ReplayCommand::Status { watch: false })
                    .await
                    .unwrap();
                if matches!(
                    st.state,
                    velo_command::protocol::ReplayState::Completed
                        | velo_command::protocol::ReplayState::Stopped
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            // Cancelled target must have been dropped cleanly without EVER stepping or attaching!
            assert!(
                target_dropped.load(Ordering::SeqCst),
                "cancelled mount target must be dropped when engine drains control queue"
            );
            assert!(
                !target_stepped.load(Ordering::SeqCst),
                "cancelled mount target must NEVER attach or receive frames after timeout"
            );
            assert!(
                supervisor.runs.lock().await.entries.is_empty(),
                "timed-out replay target must not be registered in active runs"
            );
        }));
    }

    #[test]
    fn handover_runs_lock_contention_past_deadline_leaves_source_running_and_untouched() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let workdir = tempfile::tempdir().unwrap();
            let strat_dir = workdir.path().join("strategies");
            std::fs::create_dir_all(&strat_dir).unwrap();
            std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
            // Small top-level delay lets Step 1 release `self.runs` so a concurrent task
            // (simulating an ordinary replay `strat start` blocked in mount) acquires `self.runs`
            // while handover preflights.
            std::fs::write(
                strat_dir.join("contended_target.ts"),
                r#"
import { VeloStrategy } from "@velo/strategy-sdk";
const until = Date.now() + 80;
while (Date.now() < until) {}
export default VeloStrategy({ on_quote() {} });
"#,
            )
            .unwrap();

            let exe = env::current_exe().unwrap();
            let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
            let runner_bin = exe
                .ancestors()
                .find_map(|dir| {
                    let candidate = dir.join(&runner_name);
                    candidate.is_file().then_some(candidate)
                })
                .expect("built velo-runner binary in target directory");

            let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
            let reporter = crate::reporting::Reporter::start().unwrap();
            let jobs = Arc::new(
                ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap(),
            );
            let supervisor = Rc::new(VeloStrategySupervisor::new(SupervisorBackend::Backtest {
                environment: Environment::Replay,
                jobs,
            }));
            let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let run_id = "test-lock-contention-src".to_owned();
            let epoch_gate = Arc::new(AtomicU64::new(1));
            let initial = StrategyStatus {
                name: "src_strat".into(),
                instrument_id: Some(instrument_id),
                run_id: run_id.clone(),
                version: "v1".into(),
                state: StrategyState::Running,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };
            let (status_tx, status_rx) = watch::channel(initial);
            let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
            {
                let mut runs = supervisor.runs.lock().await;
                runs.entries.push_front(ManagedRun {
                    started: 1,
                    candle_interval: None,
                    workdir: Some(workdir.path().to_path_buf()),
                    epoch_gate: Arc::clone(&epoch_gate),
                    status: status_rx,
                    telemetry: None,
                    commands: cmd_tx,
                    shutdown: None,
                    supervisor: None,
                });
            }

            // Spawn handover with a 350ms deadline; after 30ms (once Step 1 has released `runs`
            // and Step 2 preflight is running), hold `supervisor.runs.lock()` for 700ms (past
            // handover_deadline) simulating an ordinary `strat start` stalled in replay mount.
            let sup_for_ho = Rc::clone(&supervisor);
            let wd_path = workdir.path().to_path_buf();
            let run_id_ho = run_id.clone();
            let ho_task = tokio::task::spawn_local(async move {
                sup_for_ho
                    .handover_with_options(
                        &run_id_ho,
                        "contended_target",
                        None,
                        Some(&wd_path),
                        Some(runner_bin),
                        Some(Duration::from_millis(350)),
                    )
                    .await
            });

            tokio::time::sleep(Duration::from_millis(30)).await;
            let held_runs_guard = supervisor.runs.lock().await;
            let started_wait = StdInstant::now();
            let err = ho_task.await.unwrap().unwrap_err();
            let elapsed = started_wait.elapsed();
            assert_eq!(err.code, "handover_timeout", "{}", err.message);
            assert!(
                elapsed < Duration::from_millis(600),
                "handover must time out on runs.lock() instead of blocking indefinitely, took {elapsed:?}"
            );
            drop(held_runs_guard);

            // Allow HandoverGuard cleanup task to run, then verify source was NEVER frozen or mutated!
            tokio::task::yield_now().await;
            assert_eq!(
                epoch_gate.load(Ordering::Acquire),
                1,
                "expired handover must never mutate source epoch_gate"
            );
            assert_eq!(
                status_tx.borrow().state,
                StrategyState::Running,
                "expired handover must leave source Running"
            );
            assert!(
                cmd_rx.try_recv().is_err(),
                "expired handover must never enqueue FreezeForHandover"
            );
            assert!(supervisor.runs.lock().await.active_handovers.is_empty());
        }));
    }

    #[test]
    fn handover_replay_late_attach_activation_gate_blocks_orders_across_frames_before_detach() {
        use std::{fs::File, rc::Rc, sync::mpsc as std_mpsc};

        use arrow_array::{
            Int64Array, RecordBatch,
            builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
        };
        use arrow_schema::{DataType, Field};
        use nautilus_common::cache::Cache;
        use nautilus_model::{
            enums::{OrderSide, TimeInForce},
            identifiers::{ClientOrderId, TraderId},
            orders::{LimitOrder, OrderAny},
            types::{Price, Quantity},
        };
        use parquet::arrow::ArrowWriter;
        use velo_command::dsl::{ReplayCommand, ReplayInput};
        use velod::{
            bridge::{
                BacktestStepHandlerFactory, BacktestStepInput, BacktestStepOutput,
                BufferedStrategyCommand, MountActivationGate,
            },
            risk_gate::ProposedRiskOrder,
        };

        struct LateGateStaller {
            frame1_entered: Option<oneshot::Sender<()>>,
            frame1_release: std_mpsc::Receiver<()>,
            frame2_entered: Option<oneshot::Sender<()>>,
            frame2_release: std_mpsc::Receiver<()>,
            steps: usize,
        }

        impl BacktestStepHandler for LateGateStaller {
            fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
                self.steps += 1;
                if self.steps == 1
                    && let Some(tx) = self.frame1_entered.take()
                {
                    let _ = tx.send(());
                    let _ = self.frame1_release.recv();
                } else if self.steps == 2
                    && let Some(tx) = self.frame2_entered.take()
                {
                    let _ = tx.send(());
                    let _ = self.frame2_release.recv();
                }
                BacktestStepOutput::default()
            }
        }

        struct LateAttachTargetHandler {
            instrument_id: InstrumentId,
            strategy_id: StrategyId,
            startup_order_emitted: bool,
            stepped: Arc<AtomicBool>,
            dropped: Arc<AtomicBool>,
        }

        impl LateAttachTargetHandler {
            fn make_limit_cmd(&self, tag: &str) -> BufferedStrategyCommand {
                let cid = ClientOrderId::from(format!("LATE-ATTACH-{tag}").as_str());
                let order = OrderAny::Limit(LimitOrder::new(
                    TraderId::from("TRADER-REPLAY"),
                    self.strategy_id,
                    self.instrument_id,
                    cid,
                    OrderSide::Buy,
                    Quantity::from("0.01"),
                    Price::from("50000.0"),
                    TimeInForce::Gtc,
                    None,
                    false,
                    false,
                    false,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    nautilus_core::UUID4::new(),
                    nautilus_core::UnixNanos::from(1),
                ));
                BufferedStrategyCommand::SubmitOrder {
                    order,
                    position_id: None,
                    params: None,
                    risk: vec![ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: self.instrument_id,
                        reduce_only: false,
                        notional: Some(rust_decimal::Decimal::from(500)),
                    }],
                }
            }
        }

        impl BacktestStepHandler for LateAttachTargetHandler {
            fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
                if self.startup_order_emitted {
                    return Vec::new();
                }
                self.startup_order_emitted = true;
                vec![self.make_limit_cmd("STARTUP")]
            }

            fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
                self.stepped.store(true, Ordering::SeqCst);
                BacktestStepOutput {
                    commands: vec![self.make_limit_cmd("STEP")],
                    faulted: None,
                }
            }
        }

        impl Drop for LateAttachTargetHandler {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        struct DeterministicRaceFactory {
            instrument_id: InstrumentId,
            strategy_id: StrategyId,
            passed_initial_check: Option<oneshot::Sender<()>>,
            release_build: std_mpsc::Receiver<()>,
            stepped: Arc<AtomicBool>,
            dropped: Arc<AtomicBool>,
        }

        impl BacktestStepHandlerFactory for DeterministicRaceFactory {
            fn build_on_engine_thread(
                mut self: Box<Self>,
                _cache: Rc<std::cell::RefCell<Cache>>,
            ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
                // This executes on the BacktestEngine thread strictly AFTER `AttachStrategy` has
                // passed its initial `activation_gate.is_cancelled()` check and BEFORE
                // `engine.add_strategy(bridge)` and `actor.start()`.
                if let Some(tx) = self.passed_initial_check.take() {
                    let _ = tx.send(());
                }
                let _ = self.release_build.recv();
                Ok((
                    Box::new(LateAttachTargetHandler {
                        instrument_id: self.instrument_id,
                        strategy_id: self.strategy_id,
                        startup_order_emitted: false,
                        stepped: self.stepped,
                        dropped: self.dropped,
                    }),
                    BridgeSubscriptions {
                        instrument_id: self.instrument_id,
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                    },
                ))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let parquet_path = dir.path().join("replay_late_gate.parquet");
        {
            let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
                vec![
                    Field::new("px", DataType::Utf8, false),
                    Field::new("sz", DataType::Utf8, false),
                    Field::new("n", DataType::Int32, false),
                ],
                10,
            )));
            for _ in 0..5 {
                for price in ["50000.0", "50001.0"] {
                    let side = levels.values();
                    let level = side.values();
                    level
                        .field_builder::<StringBuilder>(0)
                        .unwrap()
                        .append_value(price);
                    level
                        .field_builder::<StringBuilder>(1)
                        .unwrap()
                        .append_value("2.00000");
                    level
                        .field_builder::<Int32Builder>(2)
                        .unwrap()
                        .append_value(1);
                    level.append(true);
                    side.append(true);
                }
                levels.append(true);
            }
            let batch = RecordBatch::try_from_iter([
                (
                    "time",
                    Arc::new(Int64Array::from(vec![1000, 2000, 3000, 4000, 5000])) as _,
                ),
                ("levels", Arc::new(levels.finish()) as _),
            ])
            .unwrap();
            let mut writer =
                ArrowWriter::try_new(File::create(&parquet_path).unwrap(), batch.schema(), None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
            let reporter = crate::reporting::Reporter::start().unwrap();
            let jobs =
                Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
            let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let target_id = StrategyId::from("VELO-STRAT-GATE-RACE");

            let (f1_entered_tx, f1_entered_rx) = oneshot::channel();
            let (f1_release_tx, f1_release_rx) = std_mpsc::channel();
            let (f2_entered_tx, f2_entered_rx) = oneshot::channel();
            let (f2_release_tx, f2_release_rx) = std_mpsc::channel();
            jobs.mount_strategy(MountedBacktestStrategy {
                strategy_id: StrategyId::from("VELO-STRAT-GATE-STALLER"),
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id,
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                    },
                    handler: Box::new(LateGateStaller {
                        frame1_entered: Some(f1_entered_tx),
                        frame1_release: f1_release_rx,
                        frame2_entered: Some(f2_entered_tx),
                        frame2_release: f2_release_rx,
                        steps: 0,
                    }),
                },
                telemetry: BridgeTelemetry::default(),
                activation_gate: velod::bridge::MountActivationGate::committed(),
            })
            .await
            .unwrap();

            jobs.handle_replay(&ReplayCommand::Input {
                spec: ReplayInput {
                    path: parquet_path.clone(),
                    from: 0,
                    to: 10_000,
                    speed: rust_decimal::Decimal::from(10),
                },
            })
            .await
            .unwrap();
            jobs.handle_replay(&ReplayCommand::Start).await.unwrap();

            // Wait for frame 1 so `ran_any_chunk` will be true when AttachStrategy runs, then pause
            // replay or queue AttachStrategy while frame 1 is paused and release frame 1 so the
            // engine dequeues AttachStrategy between chunks!
            timeout(Duration::from_secs(5), f1_entered_rx)
                .await
                .expect("frame 1 staller entered")
                .unwrap();

            let (passed_check_tx, passed_check_rx) = oneshot::channel();
            let (release_build_tx, release_build_rx) = std_mpsc::channel();
            let target_stepped = Arc::new(AtomicBool::new(false));
            let target_dropped = Arc::new(AtomicBool::new(false));
            let gate = MountActivationGate::pending();

            let jobs_mount = Arc::clone(&jobs);
            let gate_mount = gate.clone();
            let stepped_clone = Arc::clone(&target_stepped);
            let dropped_clone = Arc::clone(&target_dropped);
            let mount_task = tokio::task::spawn_local(async move {
                jobs_mount
                    .mount_strategy_with_gate(
                        MountedBacktestStrategy {
                            strategy_id: target_id,
                            handler: MountedHandler::Factory(Box::new(DeterministicRaceFactory {
                                instrument_id,
                                strategy_id: target_id,
                                passed_initial_check: Some(passed_check_tx),
                                release_build: release_build_rx,
                                stepped: stepped_clone,
                                dropped: dropped_clone,
                            })),
                            telemetry: BridgeTelemetry::default(),
                            activation_gate: gate_mount.clone(),
                        },
                        gate_mount,
                    )
                    .await
            });

            // Release frame 1 so the engine dequeues AttachStrategy and stops inside
            // `build_on_engine_thread` — STRICTLY AFTER the initial `is_cancelled()` check!
            let _ = f1_release_tx.send(());
            timeout(Duration::from_secs(5), passed_check_rx)
                .await
                .expect("engine must pass initial cancel check and enter factory build")
                .unwrap();

            // Now simulate handover deadline expiring AFTER the initial check and BEFORE actor
            // registration/start: cancel the gate (`Pending -> Cancelled`)!
            assert!(gate.cancel());
            assert!(gate.is_cancelled());

            // Release factory build WITHOUT sending DetachStrategy yet: the engine finishes
            // `engine.add_strategy(bridge)` + `actor.start()` AND advances frame 2..5!
            let _ = release_build_tx.send(());
            mount_task.await.unwrap().unwrap();

            // Wait for frame 2 to run on the engine while the cancelled target is STILL attached!
            timeout(Duration::from_secs(5), f2_entered_rx)
                .await
                .expect("frame 2 must run while cancelled actor is attached")
                .unwrap();
            let _ = f2_release_tx.send(());

            // Enqueue detach and wait for replay to finish all frames.
            jobs.enqueue_detach_strategy(target_id).await;
            for _ in 0..100 {
                let st = jobs
                    .handle_replay(&ReplayCommand::Status { watch: false })
                    .await
                    .unwrap();
                if matches!(
                    st.state,
                    velo_command::protocol::ReplayState::Completed
                        | velo_command::protocol::ReplayState::Stopped
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            // Even though the actor was registered & started AFTER the initial check and multiple
            // frames ran before detach, the 3-state activation gate kept it 100% inert!
            assert!(
                !target_stepped.load(Ordering::SeqCst),
                "cancelled target must never step on subsequent frames"
            );
            assert!(
                target_dropped.load(Ordering::SeqCst),
                "cancelled target must be cleanly dropped on detach/shutdown"
            );
            let snap = jobs.latest_snapshot().await;
            assert!(
                snap.orders.is_empty(),
                "cancelled target must submit zero startup or frame orders, got {:?}",
                snap.orders
            );
        }));
    }

    #[test]
    fn handover_replay_target_faulted_before_confirmation_reports_error_and_source_disposition() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
            let reporter = crate::reporting::Reporter::start().unwrap();
            let jobs =
                Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Backtest {
                environment: Environment::Replay,
                jobs: Arc::clone(&jobs),
            });
            let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

            // Case 1: Active replay mount returns a directly Faulted snapshot (e.g., faulted in
            // `on_start` or an immediate frame before `start_replay_run_with_controls` snapshots).
            // Handover MUST reject it with `handover_target_start_failed` (never false Ok!).
            let faulted_target = StrategyStatus {
                name: "faulty_replay_target".into(),
                instrument_id: Some(instrument_id),
                run_id: "replay-faulted-target-1".into(),
                version: "v1".into(),
                state: StrategyState::Faulted,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: Some("replay target threw during immediate startup frame".into()),
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 2,
            };
            let err = supervisor
                .confirm_handover_target(
                    "replay-source-1",
                    "faulty_replay_target",
                    &faulted_target,
                    instrument_id,
                    2,
                    1,
                    Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap_err();
            assert_eq!(err.code, "handover_target_start_failed", "{}", err.message);
            assert!(
                err.message.contains("replay-source-1")
                    && err.message.contains("cleanly stopped")
                    && err.message.contains("canceled_orders=1")
                    && err.message.contains("state=faulted")
                    && err
                        .message
                        .contains("replay target threw during immediate startup frame"),
                "error must detail source disposition and target fault: {}",
                err.message
            );

            // Case 2: Stopped replay target snapshot is also rejected (only `Running` succeeds).
            let mut stopped_target = faulted_target.clone();
            stopped_target.run_id = "replay-stopped-target-2".into();
            stopped_target.state = StrategyState::Stopped;
            stopped_target.last_error = None;
            let err_stopped = supervisor
                .confirm_handover_target(
                    "replay-source-1",
                    "faulty_replay_target",
                    &stopped_target,
                    instrument_id,
                    2,
                    0,
                    Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap_err();
            assert_eq!(
                err_stopped.code, "handover_target_start_failed",
                "{}",
                err_stopped.message
            );
            assert!(
                err_stopped.message.contains("state=stopped"),
                "{}",
                err_stopped.message
            );

            // Case 3: End-to-end Replay `handover_with_options` where target throws in `on_start`
            // (after passing `Ready` preflight) returns `handover_target_start_failed` detailing
            // source disposition and target startup error.
            let workdir = tempfile::tempdir().unwrap();
            let strat_dir = workdir.path().join("strategies");
            std::fs::create_dir_all(&strat_dir).unwrap();
            std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
            std::fs::write(
                strat_dir.join("replay_on_start_boom.ts"),
                r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_start() {
    throw new Error("replay target exploded in on_start");
  },
  on_quote() {},
});
"#,
            )
            .unwrap();

            let exe = env::current_exe().unwrap();
            let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
            let runner_bin = exe
                .ancestors()
                .find_map(|dir| {
                    let candidate = dir.join(&runner_name);
                    candidate.is_file().then_some(candidate)
                })
                .expect("built velo-runner binary in target directory");

            let src_run_id = "replay-src-for-faulty-target".to_owned();
            let src_initial = StrategyStatus {
                name: "replay_src".into(),
                instrument_id: Some(instrument_id),
                run_id: src_run_id.clone(),
                version: "v1".into(),
                state: StrategyState::Running,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };
            let (status_tx, status_rx) = watch::channel(src_initial);
            let (cmd_tx, mut cmd_rx) = mpsc::channel::<Control>(8);
            let status_task = status_tx.clone();
            let sup_task = tokio::task::spawn_local(async move {
                while let Some(ctrl) = cmd_rx.recv().await {
                    match ctrl {
                        Control::FreezeForHandover { reply, .. } => {
                            status_task.send_modify(|s| s.state = StrategyState::Paused);
                            let _ = reply.send(Ok(status_task.borrow().clone()));
                        }
                        Control::Lifecycle {
                            action: ControlAction::Stop,
                            reply,
                        } => {
                            status_task.send_modify(|s| s.state = StrategyState::Stopped);
                            let _ = reply.send(Ok(status_task.borrow().clone()));
                            break;
                        }
                        _ => {}
                    }
                }
            });
            {
                let mut runs = supervisor.runs.lock().await;
                runs.entries.push_front(ManagedRun {
                    started: 1,
                    candle_interval: None,
                    workdir: Some(workdir.path().to_path_buf()),
                    epoch_gate: Arc::new(AtomicU64::new(1)),
                    status: status_rx,
                    telemetry: None,
                    commands: cmd_tx,
                    shutdown: None,
                    supervisor: Some(sup_task),
                });
            }

            let e2e_err = supervisor
                .handover_with_options(
                    &src_run_id,
                    "replay_on_start_boom",
                    None,
                    Some(workdir.path()),
                    Some(runner_bin),
                    Some(Duration::from_secs(10)),
                )
                .await
                .unwrap_err();
            assert_eq!(
                e2e_err.code, "handover_target_start_failed",
                "{}",
                e2e_err.message
            );
            assert!(
                e2e_err.message.contains("cleanly stopped")
                    && e2e_err
                        .message
                        .contains("replay target exploded in on_start"),
                "{}",
                e2e_err.message
            );
        }));
    }

    #[test]
    fn handover_premounted_replay_target_preserves_cancelled_activation_gate_across_replay_start() {
        use std::{fs::File, rc::Rc, sync::mpsc as std_mpsc};

        use arrow_array::{
            Int64Array, RecordBatch,
            builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
        };
        use arrow_schema::{DataType, Field};
        use nautilus_common::cache::Cache;
        use nautilus_model::{
            enums::{OrderSide, TimeInForce},
            identifiers::{ClientOrderId, TraderId},
            orders::{LimitOrder, OrderAny},
            types::{Price, Quantity},
        };
        use parquet::arrow::ArrowWriter;
        use velo_command::dsl::{ReplayCommand, ReplayInput};
        use velod::{
            bridge::{
                BacktestStepHandlerFactory, BacktestStepInput, BacktestStepOutput,
                BufferedStrategyCommand, MountActivationGate,
            },
            risk_gate::ProposedRiskOrder,
        };

        struct PreMountOrderHandler {
            instrument_id: InstrumentId,
            strategy_id: StrategyId,
            tag: &'static str,
            startup_emitted: bool,
            stepped: Arc<AtomicBool>,
            dropped: Arc<AtomicBool>,
        }

        impl PreMountOrderHandler {
            fn make_order(&self, suffix: &str) -> BufferedStrategyCommand {
                let cid = ClientOrderId::from(format!("PREMOUNT-{}-{suffix}", self.tag).as_str());
                let order = OrderAny::Limit(LimitOrder::new(
                    TraderId::from("TRADER-REPLAY"),
                    self.strategy_id,
                    self.instrument_id,
                    cid,
                    OrderSide::Buy,
                    Quantity::from("0.01"),
                    Price::from("50000.0"),
                    TimeInForce::Gtc,
                    None,
                    false,
                    false,
                    false,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    nautilus_core::UUID4::new(),
                    nautilus_core::UnixNanos::from(1),
                ));
                BufferedStrategyCommand::SubmitOrder {
                    order,
                    position_id: None,
                    params: None,
                    risk: vec![ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: self.instrument_id,
                        reduce_only: false,
                        notional: Some(rust_decimal::Decimal::from(500)),
                    }],
                }
            }
        }

        impl BacktestStepHandler for PreMountOrderHandler {
            fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
                if self.startup_emitted {
                    return Vec::new();
                }
                self.startup_emitted = true;
                vec![self.make_order("START")]
            }

            fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
                self.stepped.store(true, Ordering::SeqCst);
                BacktestStepOutput {
                    commands: vec![self.make_order("STEP")],
                    faulted: None,
                }
            }
        }

        impl Drop for PreMountOrderHandler {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        struct PreMountRaceFactory {
            instrument_id: InstrumentId,
            strategy_id: StrategyId,
            entered_build: Option<oneshot::Sender<()>>,
            release_build: std_mpsc::Receiver<()>,
            stepped: Arc<AtomicBool>,
            dropped: Arc<AtomicBool>,
        }

        impl BacktestStepHandlerFactory for PreMountRaceFactory {
            fn build_on_engine_thread(
                mut self: Box<Self>,
                _cache: Rc<std::cell::RefCell<Cache>>,
            ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
                if let Some(tx) = self.entered_build.take() {
                    let _ = tx.send(());
                }
                let _ = self.release_build.recv();
                Ok((
                    Box::new(PreMountOrderHandler {
                        instrument_id: self.instrument_id,
                        strategy_id: self.strategy_id,
                        tag: "B",
                        startup_emitted: false,
                        stepped: self.stepped,
                        dropped: self.dropped,
                    }),
                    BridgeSubscriptions {
                        instrument_id: self.instrument_id,
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                    },
                ))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let parquet_path = dir.path().join("premount_cancelled_gate.parquet");
        {
            let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
                vec![
                    Field::new("px", DataType::Utf8, false),
                    Field::new("sz", DataType::Utf8, false),
                    Field::new("n", DataType::Int32, false),
                ],
                8,
            )));
            for _ in 0..4 {
                for price in ["50000.0", "50001.0"] {
                    let side = levels.values();
                    let level = side.values();
                    level
                        .field_builder::<StringBuilder>(0)
                        .unwrap()
                        .append_value(price);
                    level
                        .field_builder::<StringBuilder>(1)
                        .unwrap()
                        .append_value("2.00000");
                    level
                        .field_builder::<Int32Builder>(2)
                        .unwrap()
                        .append_value(1);
                    level.append(true);
                    side.append(true);
                }
                levels.append(true);
            }
            let batch = RecordBatch::try_from_iter([
                (
                    "time",
                    Arc::new(Int64Array::from(vec![1000, 2000, 3000, 4000])) as _,
                ),
                ("levels", Arc::new(levels.finish()) as _),
            ])
            .unwrap();
            let mut writer =
                ArrowWriter::try_new(File::create(&parquet_path).unwrap(), batch.schema(), None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
            let reporter = crate::reporting::Reporter::start().unwrap();
            let jobs =
                Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
            let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

            // Case A: Pre-mounted handover target whose gate is cancelled BEFORE `replay start`
            // drains `st.pre_mounted` -> must be filtered/dropped without ever entering engine.
            let gate_a = MountActivationGate::pending();
            let stepped_a = Arc::new(AtomicBool::new(false));
            let dropped_a = Arc::new(AtomicBool::new(false));
            let strat_a_id = StrategyId::from("VELO-STRAT-PREMOUNT-A");
            jobs.mount_strategy_with_gate(
                MountedBacktestStrategy {
                    strategy_id: strat_a_id,
                    handler: MountedHandler::Ready {
                        subscriptions: BridgeSubscriptions {
                            instrument_id,
                            quotes: true,
                            trades: false,
                            book_deltas: true,
                            bar_types: vec![],
                        },
                        handler: Box::new(PreMountOrderHandler {
                            instrument_id,
                            strategy_id: strat_a_id,
                            tag: "A",
                            startup_emitted: false,
                            stepped: Arc::clone(&stepped_a),
                            dropped: Arc::clone(&dropped_a),
                        }),
                    },
                    telemetry: BridgeTelemetry::default(),
                    activation_gate: gate_a.clone(),
                },
                gate_a.clone(),
            )
            .await
            .unwrap();

            // Case B: Pre-mounted handover target whose gate is STILL PENDING when `replay start`
            // drains `st.pre_mounted`, then gets cancelled mid-initialization on the engine thread!
            let gate_b = MountActivationGate::pending();
            let stepped_b = Arc::new(AtomicBool::new(false));
            let dropped_b = Arc::new(AtomicBool::new(false));
            let strat_b_id = StrategyId::from("VELO-STRAT-PREMOUNT-B");
            let (entered_b_tx, entered_b_rx) = oneshot::channel();
            let (release_b_tx, release_b_rx) = std_mpsc::channel();
            jobs.mount_strategy_with_gate(
                MountedBacktestStrategy {
                    strategy_id: strat_b_id,
                    handler: MountedHandler::Factory(Box::new(PreMountRaceFactory {
                        instrument_id,
                        strategy_id: strat_b_id,
                        entered_build: Some(entered_b_tx),
                        release_build: release_b_rx,
                        stepped: Arc::clone(&stepped_b),
                        dropped: Arc::clone(&dropped_b),
                    })),
                    telemetry: BridgeTelemetry::default(),
                    activation_gate: gate_b.clone(),
                },
                gate_b.clone(),
            )
            .await
            .unwrap();

            // Cancel Case A before `replay start` consumes `pre_mounted`.
            assert!(gate_a.cancel());

            jobs.handle_replay(&ReplayCommand::Input {
                spec: ReplayInput {
                    path: parquet_path.clone(),
                    from: 0,
                    to: 10_000,
                    speed: rust_decimal::Decimal::from(1000),
                },
            })
            .await
            .unwrap();
            jobs.handle_replay(&ReplayCommand::Start).await.unwrap();

            // Wait until BacktestEngine has already popped Case B from `cfg.strategies` and
            // entered `build_on_engine_thread`, then cancel `gate_b` BEFORE releasing build!
            timeout(Duration::from_secs(5), entered_b_rx)
                .await
                .expect("Case B factory build entered on engine thread")
                .unwrap();
            assert!(gate_b.cancel());
            let _ = release_b_tx.send(());

            for _ in 0..100 {
                let st = jobs
                    .handle_replay(&ReplayCommand::Status { watch: false })
                    .await
                    .unwrap();
                if matches!(
                    st.state,
                    velo_command::protocol::ReplayState::Completed
                        | velo_command::protocol::ReplayState::Stopped
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            assert!(
                !stepped_a.load(Ordering::SeqCst),
                "pre-cancelled Case A must never step"
            );
            assert!(
                !stepped_b.load(Ordering::SeqCst),
                "mid-init cancelled Case B must remain inert via preserved MountActivationGate"
            );
            assert!(
                dropped_a.load(Ordering::SeqCst),
                "pre-cancelled Case A must be cleanly dropped"
            );
            let snap = jobs.latest_snapshot().await;
            assert!(
                snap.orders.is_empty(),
                "neither cancelled pre-mounted target may submit orders, got {:?}",
                snap.orders
            );
        }));
    }

    #[test]
    fn handover_replay_atomic_commit_prevents_split_brain_orders_on_startup_order_and_first_frame_fault()
     {
        use std::{fs::File, sync::mpsc as std_mpsc};

        use arrow_array::{
            Int64Array, RecordBatch,
            builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder},
        };
        use arrow_schema::{DataType, Field};
        use nautilus_model::{
            enums::{OrderSide, TimeInForce},
            identifiers::{ClientOrderId, TraderId},
            orders::{LimitOrder, OrderAny},
            types::{Price, Quantity},
        };
        use parquet::arrow::ArrowWriter;
        use velo_command::dsl::{ReplayCommand, ReplayInput};
        use velod::{
            bridge::{BacktestStepInput, BacktestStepOutput, BufferedStrategyCommand},
            risk_gate::ProposedRiskOrder,
        };

        struct StartupOrderHandler {
            instrument_id: InstrumentId,
            strategy_id: StrategyId,
            startup_emitted: bool,
            stepped: Arc<AtomicBool>,
        }

        impl BacktestStepHandler for StartupOrderHandler {
            fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
                if self.startup_emitted {
                    return Vec::new();
                }
                self.startup_emitted = true;
                let cid = ClientOrderId::from("ATOMIC-COMMIT-FAIL-START");
                let order = OrderAny::Limit(LimitOrder::new(
                    TraderId::from("TRADER-REPLAY"),
                    self.strategy_id,
                    self.instrument_id,
                    cid,
                    OrderSide::Buy,
                    Quantity::from("0.01"),
                    Price::from("50000.0"),
                    TimeInForce::Gtc,
                    None,
                    false,
                    false,
                    false,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    nautilus_core::UUID4::new(),
                    nautilus_core::UnixNanos::from(1),
                ));
                vec![BufferedStrategyCommand::SubmitOrder {
                    order,
                    position_id: None,
                    params: None,
                    risk: vec![ProposedRiskOrder {
                        client_order_id: cid,
                        instrument_id: self.instrument_id,
                        reduce_only: false,
                        notional: Some(rust_decimal::Decimal::from(500)),
                    }],
                }]
            }

            fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
                self.stepped.store(true, Ordering::SeqCst);
                BacktestStepOutput::default()
            }
        }

        struct FramePauseStaller {
            entered: Option<oneshot::Sender<()>>,
            release: std_mpsc::Receiver<()>,
        }

        impl BacktestStepHandler for FramePauseStaller {
            fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
                if let Some(tx) = self.entered.take() {
                    let _ = tx.send(());
                    let _ = self.release.recv();
                }
                BacktestStepOutput::default()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let parquet_path = dir.path().join("atomic_commit_replay.parquet");
        {
            let mut levels = ListBuilder::new(ListBuilder::new(StructBuilder::from_fields(
                vec![
                    Field::new("px", DataType::Utf8, false),
                    Field::new("sz", DataType::Utf8, false),
                    Field::new("n", DataType::Int32, false),
                ],
                10,
            )));
            for _ in 0..5 {
                for price in ["50000.0", "50001.0"] {
                    let side = levels.values();
                    let level = side.values();
                    level
                        .field_builder::<StringBuilder>(0)
                        .unwrap()
                        .append_value(price);
                    level
                        .field_builder::<StringBuilder>(1)
                        .unwrap()
                        .append_value("2.00000");
                    level
                        .field_builder::<Int32Builder>(2)
                        .unwrap()
                        .append_value(1);
                    level.append(true);
                    side.append(true);
                }
                levels.append(true);
            }
            let batch = RecordBatch::try_from_iter([
                (
                    "time",
                    Arc::new(Int64Array::from(vec![1000, 2000, 3000, 4000, 5000])) as _,
                ),
                ("levels", Arc::new(levels.finish()) as _),
            ])
            .unwrap();
            let mut writer =
                ArrowWriter::try_new(File::create(&parquet_path).unwrap(), batch.schema(), None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        rt.block_on(local.run_until(async {
            let registry = Arc::new(velo_venues::VenueRegistry::with_defaults());
            let reporter = crate::reporting::Reporter::start().unwrap();
            let jobs =
                Arc::new(ReplayJobManager::new(registry, reporter.sender(), None, None).unwrap());
            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Backtest {
                environment: Environment::Replay,
                jobs: Arc::clone(&jobs),
            });
            let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

            // Part A: Target emits a startup order and faults BEFORE atomic commit point
            // (`status_tx` is Faulted when `start_replay_run_with_controls` checks confirmation):
            // gate transitions `PENDING -> CANCELLED` (never committed!), handover returns error,
            // and 0 orders are ever submitted/resting/filled on the replay engine!
            let (entered_tx, entered_rx) = oneshot::channel();
            let (release_tx, release_rx) = std_mpsc::channel();
            jobs.mount_strategy(MountedBacktestStrategy {
                strategy_id: StrategyId::from("VELO-STRAT-atomic-src-1"),
                handler: MountedHandler::Ready {
                    subscriptions: BridgeSubscriptions {
                        instrument_id,
                        quotes: true,
                        trades: false,
                        book_deltas: true,
                        bar_types: vec![],
                    },
                    handler: Box::new(FramePauseStaller {
                        entered: Some(entered_tx),
                        release: release_rx,
                    }),
                },
                telemetry: BridgeTelemetry::default(),
                activation_gate: velod::bridge::MountActivationGate::committed(),
            })
            .await
            .unwrap();

            jobs.handle_replay(&ReplayCommand::Input {
                spec: ReplayInput {
                    path: parquet_path.clone(),
                    from: 0,
                    to: 10_000,
                    speed: rust_decimal::Decimal::from(5),
                },
            })
            .await
            .unwrap();
            jobs.handle_replay(&ReplayCommand::Start).await.unwrap();
            timeout(Duration::from_secs(5), entered_rx)
                .await
                .unwrap()
                .unwrap();
            let _ = release_tx.send(());
            jobs.handle_replay(&ReplayCommand::Pause).await.unwrap();

            let failed_stepped = Arc::new(AtomicBool::new(false));
            let failed_stepped_clone = Arc::clone(&failed_stepped);
            let fail_target_id = StrategyId::from("VELO-STRAT-ATOMIC-FAIL");
            let fail_initial = StrategyStatus {
                name: "atomic_fail_target".into(),
                instrument_id: Some(instrument_id),
                run_id: "atomic-fail-1".into(),
                version: "v1".into(),
                state: StrategyState::Starting,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 2,
            };
            let fail_status = supervisor
                .start_replay_run_with_controls(
                    &jobs,
                    10,
                    fail_initial,
                    None,
                    None,
                    fail_target_id,
                    Arc::new(AtomicU64::new(2)),
                    None,
                    Some(Instant::now() + Duration::from_secs(5)),
                    move |status_tx, _paused, _cancel| {
                        // Simulate a target that emitted a startup order AND faulted before commit.
                        status_tx.send_modify(|s| {
                            s.state = StrategyState::Faulted;
                            s.last_error = Some("faulted before atomic handover commit".into());
                        });
                        Ok((
                            Box::new(StartupOrderHandler {
                                instrument_id,
                                strategy_id: fail_target_id,
                                startup_emitted: false,
                                stepped: failed_stepped_clone,
                            }),
                            BridgeSubscriptions {
                                instrument_id,
                                quotes: true,
                                trades: false,
                                book_deltas: true,
                                bar_types: vec![],
                            },
                        ))
                    },
                )
                .await
                .unwrap();
            assert_eq!(fail_status.state, StrategyState::Faulted);
            let ho_err = supervisor
                .confirm_handover_target(
                    "src-1",
                    "atomic_fail_target",
                    &fail_status,
                    instrument_id,
                    2,
                    0,
                    Instant::now() + Duration::from_secs(5),
                )
                .await
                .unwrap_err();
            assert_eq!(ho_err.code, "handover_target_start_failed");

            // Part B: Real end-to-end Replay handover where target emits a startup limit order in
            // `on_start` AND immediately throws on its very first `on_quote` callback!
            // Because `activation_gate` stays `PENDING` until atomic commit, handover MUST succeed
            // cleanly (never split-brain `Err` with a resting order!), and the startup order then
            // flushes post-handover on the next replay frame!
            let workdir = tempfile::tempdir().unwrap();
            let strat_dir = workdir.path().join("strategies");
            std::fs::create_dir_all(&strat_dir).unwrap();
            std::fs::create_dir_all(workdir.path().join("indicators")).unwrap();
            std::fs::write(
                strat_dir.join("startup_order_then_quote_fault.ts"),
                r#"
import { VeloStrategy } from "@velo/strategy-sdk";
export default VeloStrategy({
  on_start(ctx) {
    ctx.trade.limit({ side: "BUY", amount: "0.01", price: "50000.0", tif: "gtc" });
  },
  on_quote() {
    throw new Error("post-handover first-frame fault");
  },
});
"#,
            )
            .unwrap();

            let exe = env::current_exe().unwrap();
            let runner_name = format!("velo-runner{}", env::consts::EXE_SUFFIX);
            let runner_bin = exe
                .ancestors()
                .find_map(|dir| {
                    let candidate = dir.join(&runner_name);
                    candidate.is_file().then_some(candidate)
                })
                .expect("built velo-runner binary in target directory");

            let src_run_id = "atomic-src-1".to_owned();
            let src_initial = StrategyStatus {
                name: "atomic_src".into(),
                instrument_id: Some(instrument_id),
                run_id: src_run_id.clone(),
                version: "v1".into(),
                state: StrategyState::Running,
                quotes_processed: 0,
                trades_processed: 0,
                book_updates_processed: 0,
                bars_processed: 0,
                market_events_dropped: 0,
                bars_dropped: 0,
                candle_interval: None,
                recent_logs: Vec::new(),
                last_error: None,
                param_version: 1,
                params: BTreeMap::new(),
                param_schema: BTreeMap::new(),
                commands: Vec::new(),
                run_epoch: 1,
            };
            let (src_status_tx, src_status_rx) = watch::channel(src_initial);
            let (src_cmd_tx, mut src_cmd_rx) = mpsc::channel::<Control>(8);
            let src_status_task = src_status_tx.clone();
            let src_sup_task = tokio::task::spawn_local(async move {
                while let Some(ctrl) = src_cmd_rx.recv().await {
                    match ctrl {
                        Control::FreezeForHandover { reply, .. } => {
                            src_status_task.send_modify(|s| s.state = StrategyState::Paused);
                            let _ = reply.send(Ok(src_status_task.borrow().clone()));
                        }
                        Control::Lifecycle {
                            action: ControlAction::Stop,
                            reply,
                        } => {
                            src_status_task.send_modify(|s| s.state = StrategyState::Stopped);
                            let _ = reply.send(Ok(src_status_task.borrow().clone()));
                            break;
                        }
                        _ => {}
                    }
                }
            });
            {
                let mut runs = supervisor.runs.lock().await;
                runs.entries.push_front(ManagedRun {
                    started: 1,
                    candle_interval: None,
                    workdir: Some(workdir.path().to_path_buf()),
                    epoch_gate: Arc::new(AtomicU64::new(1)),
                    status: src_status_rx,
                    telemetry: None,
                    commands: src_cmd_tx,
                    shutdown: None,
                    supervisor: Some(src_sup_task),
                });
            }

            let ho_ok = supervisor
                .handover_with_options(
                    &src_run_id,
                    "startup_order_then_quote_fault",
                    None,
                    Some(workdir.path()),
                    Some(runner_bin),
                    Some(Duration::from_secs(10)),
                )
                .await
                .unwrap();
            assert_eq!(ho_ok.from_run_id, src_run_id);

            // Resume replay so frames 2..5 advance after handover commits!
            jobs.handle_replay(&ReplayCommand::Resume).await.unwrap();

            // Wait for replay to finish all frames.
            for _ in 0..100 {
                let st = jobs
                    .handle_replay(&ReplayCommand::Status { watch: false })
                    .await
                    .unwrap();
                if matches!(
                    st.state,
                    velo_command::protocol::ReplayState::Completed
                        | velo_command::protocol::ReplayState::Stopped
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            // Part A failed target MUST have never stepped and submitted ZERO orders!
            assert!(!failed_stepped.load(Ordering::SeqCst));
            let snap = jobs.latest_snapshot().await;
            assert!(
                snap.orders
                    .iter()
                    .all(|o| o.client_order_id.map(|c| c.to_string()).as_deref()
                        != Some("ATOMIC-COMMIT-FAIL-START")),
                "failed pre-commit target must submit 0 orders, got {:?}",
                snap.orders
            );
            // Part B atomically-committed target flushed its startup order cleanly post-handover!
            assert!(
                !snap.orders.is_empty(),
                "committed handover target must flush its startup order on subsequent frames"
            );
        }));
    }

    /// Subprocess helper simulating a legacy v1 runner that omits `capabilities` in `Ready`,
    /// verifies the host omits `capabilities` in `Start`, and attempts disallowed `Algos` query
    /// and `Chase` trade to verify host-side `unsupported_capability` rejection (zero DSL fallback).
    #[test]
    #[ignore]
    fn helper_legacy_runner_without_capabilities() {
        use std::io::Write;

        let endpoint_name = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint");
        let token_hex = env::var(STRATEGY_TOKEN_ENV).expect("token");
        let token = decode_token_hex(&token_hex).expect("token hex");
        let mut stream = connect_sync(&Endpoint::from_raw_name(endpoint_name).expect("endpoint"))
            .expect("connect");
        stream.write_all(&token).expect("write token");
        let write_stream = stream.try_clone().expect("try_clone");
        let mut reader = SyncWireReader::new(stream);
        let mut writer = SyncWireWriter::new(write_stream);

        // 1. Legacy Ready (empty capabilities -> omitted on wire)
        writer
            .write_reply(&WireReply::Ready {
                callbacks: StrategyMarketCallbacks {
                    quote: true,
                    ..Default::default()
                },
                indicators: StrategyIndicatorSubscriptions::default(),
                execution_callbacks: true,
                param_schema: BTreeMap::new(),
                initial_params: BTreeMap::new(),
                commands: Vec::new(),
                capabilities: BTreeSet::new(),
            })
            .expect("write Ready");

        // 2. Host MUST send Start with empty capabilities for legacy runner!
        match reader.read_request().expect("read Start") {
            Some(WireRequest::Start { capabilities, .. }) => {
                assert!(
                    capabilities.is_empty(),
                    "New host must omit capabilities when talking to legacy runner"
                );
            }
            other => panic!("Expected Start, got {other:?}"),
        }

        // 3. Even if a misbehaving legacy peer sends Query(Algos) + Trade(Chase), host MUST
        //    reject both with `unsupported_capability` and zero DSL fallback!
        writer
            .write_reply(&WireReply::Query {
                id: 1,
                query: StrategyQuery::Algos { instrument: None },
            })
            .expect("send Algos query");
        match reader.read_request().expect("read QueryResult") {
            Some(WireRequest::QueryResult {
                id: 1,
                result: StrategyQueryResult::Error { error },
            }) => {
                assert_eq!(error.code, "unsupported_capability");
            }
            other => panic!("Expected unsupported_capability QueryResult, got {other:?}"),
        }

        writer
            .write_reply(&WireReply::Trade {
                id: 1,
                trade: StrategyTrade::Chase {
                    side: nautilus_model::enums::OrderSide::Buy,
                    amount: "0.01".into(),
                    target: "50000".into(),
                    duration_ms: None,
                    repeg_threshold_ticks: None,
                    reduce_only: false,
                },
                after: None,
            })
            .expect("send Chase trade");
        writer
            .write_reply(&WireReply::Completed { logs: Vec::new() })
            .expect("send Completed");

        match reader.read_request().expect("read TradeResult") {
            Some(WireRequest::TradeResult {
                id: 1,
                result: StrategyTradeResult::Error { error },
            }) => {
                assert_eq!(error.code, "unsupported_capability");
            }
            other => panic!("Expected unsupported_capability TradeResult, got {other:?}"),
        }
        writer
            .write_reply(&WireReply::Completed { logs: Vec::new() })
            .expect("send TradeResult Completed");

        assert_eq!(
            reader.read_request().expect("read Stop"),
            Some(WireRequest::Stop)
        );
        writer
            .write_reply(&WireReply::Completed { logs: Vec::new() })
            .expect("send Stop Completed");
        assert_eq!(
            reader.read_request().expect("read FinishStop"),
            Some(WireRequest::FinishStop)
        );
        writer
            .write_reply(&WireReply::Completed { logs: Vec::new() })
            .expect("send FinishStop Completed");
    }

    #[tokio::test]
    async fn new_host_with_legacy_runner_omits_capabilities_and_rejects_smart_orders() {
        let endpoint = Endpoint::with_namespace(
            Environment::Paper,
            &format!("legacy-runner-cap-{}", std::process::id()),
        )
        .unwrap();
        let listener = LocalListener::bind(&endpoint).unwrap();
        let token = [0x3Cu8; WIRE_TOKEN_BYTES];
        let exe = env::current_exe().unwrap();
        let mut cmd = Command::new(exe);
        cmd.arg("--exact")
            .arg("strategy_supervisor::tests::helper_legacy_runner_without_capabilities")
            .arg("--ignored")
            .arg("--nocapture")
            .env(STRATEGY_ENDPOINT_ENV, endpoint.name())
            .env(STRATEGY_TOKEN_ENV, encode_token_hex(&token))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let child = cmd.spawn().unwrap();

        let hs = complete_host_handshake(child, listener, token, None)
            .await
            .expect("handshake with legacy runner");
        assert!(hs.capabilities.is_empty());

        let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
            crate::command::instrument().unwrap(),
        );
        let strategy_id = StrategyId::from("VELO-STRAT-legacy-peer");
        let epoch_gate = Arc::new(AtomicU64::new(1));
        let mut host = AsyncHost::from_handshake(
            hs,
            strategy_id,
            1,
            inst.clone(),
            SupervisorBackend::OfflinePaperFixture,
            1,
            epoch_gate,
        );
        assert!(
            !host.smart_orders_negotiated,
            "(new host, old runner) must NOT negotiate smart_orders"
        );
        assert!(
            host.start_capabilities().is_empty(),
            "New host must send empty capabilities on Start to legacy runner"
        );

        let start_caps = host.start_capabilities();
        let _ = host
            .callback(WireRequest::Start {
                instrument_id: inst.id(),
                bar_type: None,
                indicator_bars: BTreeMap::new(),
                bar_type_table: Vec::new(),
                initial_params: BTreeMap::new(),
                capabilities: start_caps,
            })
            .await
            .expect("Start callback succeeded with Algos rejected");

        // Chase trade must be immediately marked rejected with `unsupported_capability`!
        let idx = host
            .rejected_trade()
            .expect("Chase trade rejected locally on host");
        let (tid, err) = host.pop_rejected_trade(idx);
        assert_eq!(tid, 1);
        assert_eq!(err.code, "unsupported_capability");
        let _ = host
            .trade_result(tid, StrategyTradeResult::Error { error: err }, true)
            .await
            .expect("TradeResult delivered");

        // Host must NEVER deliver SmartOrderUpdated events to a legacy runner!
        let so_ev = StrategyExecutionEvent::SmartOrderUpdated(Box::new(
            velo_command::strategy::SmartOrderEvent {
                strategy_id,
                instrument_id: inst.id(),
                parent: velo_command::protocol::SmartOrderSummary {
                    parent_id: "ALGO-1".into(),
                    kind: "chase".into(),
                    account_id: "ACC".into(),
                    instrument_id: inst.id().to_string(),
                    side: nautilus_model::enums::OrderSide::Buy,
                    reduce_only: false,
                    status: "active".into(),
                    total_qty: rust_decimal::Decimal::ONE,
                    filled_qty: rust_decimal::Decimal::ZERO,
                    remaining_qty: rust_decimal::Decimal::ONE,
                    slice_index: 0,
                    total_slices: None,
                    price_bound: None,
                    deadline_ms: None,
                    active_child_id: None,
                    seed: 1,
                    owner_epoch: 1,
                    run_epoch: 1,
                    owner_strategy_id: Some(strategy_id.to_string()),
                    created_at_ms: 1,
                    updated_at_ms: 1,
                    last_error: None,
                },
            },
        ));
        assert!(
            !host.should_deliver_exec_event(&so_ev),
            "SmartOrderUpdated MUST be suppressed for legacy runner"
        );

        let (_logs, stop_res) = host.stop(strategy_id, FuturesUnordered::new()).await;
        stop_res.expect("graceful stop with legacy runner");
    }

    #[test]
    #[ignore = "spawned by replay_peer_without_smart_orders_capability_blocked_across_all_paths"]
    fn helper_replay_peer_without_smart_orders_capability() {
        use std::io::Write;

        let endpoint_name = env::var(STRATEGY_ENDPOINT_ENV).expect("endpoint env");
        let token = decode_token_hex(&env::var(STRATEGY_TOKEN_ENV).expect("token env")).unwrap();
        let mut stream = connect_sync(&Endpoint::from_raw_name(endpoint_name).expect("endpoint"))
            .expect("connect");
        stream.write_all(&token).expect("write token");
        let write_stream = stream.try_clone().expect("try_clone");
        let mut reader = SyncWireReader::new(stream);
        let mut writer = SyncWireWriter::new(write_stream);

        // 1. Legacy Ready omitting `smart_orders` capability, advertising `cmd_smart`.
        writer
            .write_reply(&WireReply::Ready {
                callbacks: StrategyMarketCallbacks {
                    quote: true,
                    ..Default::default()
                },
                indicators: StrategyIndicatorSubscriptions::default(),
                execution_callbacks: true,
                param_schema: BTreeMap::new(),
                initial_params: BTreeMap::new(),
                commands: vec![velo_command::strategy::StrategyCustomCommandSpec {
                    name: "cmd_smart".into(),
                    description: Some("emit smart + plain trades".into()),
                    args: BTreeMap::new(),
                }],
                capabilities: BTreeSet::new(),
            })
            .expect("write Ready");

        // 2. Start MUST omit capabilities for undeclared peer.
        match reader.read_request().expect("read Start") {
            Some(WireRequest::Start { capabilities, .. }) => {
                assert!(capabilities.is_empty());
            }
            other => panic!("Expected Start, got {other:?}"),
        }
        writer
            .write_reply(&WireReply::Completed { logs: Vec::new() })
            .expect("Start Completed");

        // Helper: loop handling Quote, TradeResult, InvokeCommand, Execution, Stop, FinishStop.
        let mut rejected_ids: BTreeSet<u32> = BTreeSet::new();
        let mut ok_ids: BTreeSet<u32> = BTreeSet::new();
        loop {
            match reader.read_request().expect("read request") {
                Some(WireRequest::Quote(_)) => {
                    // Emit initial Chase (1), plain Limit (10), and dependent plain Limit (11 after 10).
                    writer
                        .write_reply(&WireReply::Trade {
                            id: 1,
                            trade: StrategyTrade::Chase {
                                side: nautilus_model::enums::OrderSide::Buy,
                                amount: "0.01".into(),
                                target: "50000".into(),
                                duration_ms: None,
                                repeg_threshold_ticks: None,
                                reduce_only: false,
                            },
                            after: None,
                        })
                        .expect("send Chase 1");
                    writer
                        .write_reply(&WireReply::Trade {
                            id: 10,
                            trade: StrategyTrade::Limit {
                                side: nautilus_model::enums::OrderSide::Buy,
                                amount: "0.01".into(),
                                price: "50000".into(),
                                tif: Some(velo_command::strategy::StrategyTimeInForce::Gtc),
                                reduce_only: false,
                                tp: None,
                                sl: None,
                            },
                            after: None,
                        })
                        .expect("send Limit 10");
                    writer
                        .write_reply(&WireReply::Trade {
                            id: 11,
                            trade: StrategyTrade::Limit {
                                side: nautilus_model::enums::OrderSide::Buy,
                                amount: "0.01".into(),
                                price: "49900".into(),
                                tif: Some(velo_command::strategy::StrategyTimeInForce::Gtc),
                                reduce_only: false,
                                tp: None,
                                sl: None,
                            },
                            after: Some(10),
                        })
                        .expect("send Limit 11 after 10");
                    writer
                        .write_reply(&WireReply::Completed { logs: Vec::new() })
                        .expect("Quote Completed");
                }
                Some(WireRequest::TradeResult { id, result }) => {
                    match result {
                        StrategyTradeResult::Error { error } => {
                            assert_eq!(
                                error.code, "unsupported_capability",
                                "trade {id} must be rejected with unsupported_capability, got {error:?}"
                            );
                            rejected_ids.insert(id);
                            if id == 1 {
                                // Path 1: Consecutive follow-up Swarm (2) after first rejection!
                                writer
                                    .write_reply(&WireReply::Trade {
                                        id: 2,
                                        trade: StrategyTrade::Swarm {
                                            side: nautilus_model::enums::OrderSide::Buy,
                                            amount: "0.02".into(),
                                            slices: 2,
                                            irregular: false,
                                            seed: Some(7),
                                            duration_ms: Some(1_000),
                                            limit_price: None,
                                            reduce_only: false,
                                        },
                                        after: None,
                                    })
                                    .expect("send follow-up Swarm 2");
                            } else if id == 2 {
                                // Path 1 (nested): Follow-up LocalTwap (3), CancelAlgo (4), and Query(Algos)!
                                writer
                                    .write_reply(&WireReply::Query {
                                        id: 99,
                                        query: StrategyQuery::Algos { instrument: None },
                                    })
                                    .expect("send Algos query");
                                match reader.read_request().expect("read Algos QueryResult") {
                                    Some(WireRequest::QueryResult {
                                        id: 99,
                                        result: StrategyQueryResult::Error { error },
                                    }) => {
                                        assert_eq!(error.code, "unsupported_capability");
                                    }
                                    other => panic!(
                                        "Expected unsupported_capability Algos, got {other:?}"
                                    ),
                                }
                                writer
                                    .write_reply(&WireReply::Trade {
                                        id: 3,
                                        trade: StrategyTrade::LocalTwap {
                                            side: nautilus_model::enums::OrderSide::Buy,
                                            amount: "0.02".into(),
                                            slices: 2,
                                            duration_ms: Some(1_000),
                                            limit_price: None,
                                            reduce_only: false,
                                        },
                                        after: None,
                                    })
                                    .expect("send follow-up LocalTwap 3");
                                writer
                                    .write_reply(&WireReply::Trade {
                                        id: 4,
                                        trade: StrategyTrade::CancelAlgo {
                                            parent_id: "ALGO-R1".into(),
                                        },
                                        after: None,
                                    })
                                    .expect("send follow-up CancelAlgo 4");
                            } else if id == 20 {
                                // Path 3 follow-up: Chase (23) emitted from custom-command rejection!
                                writer
                                    .write_reply(&WireReply::Trade {
                                        id: 23,
                                        trade: StrategyTrade::Chase {
                                            side: nautilus_model::enums::OrderSide::Buy,
                                            amount: "0.01".into(),
                                            target: "50000".into(),
                                            duration_ms: None,
                                            repeg_threshold_ticks: None,
                                            reduce_only: false,
                                        },
                                        after: None,
                                    })
                                    .expect("send follow-up Chase 23");
                            }
                        }
                        StrategyTradeResult::Ok {
                            dependency_succeeded,
                            ..
                        } => {
                            assert!(dependency_succeeded, "plain trade {id} must succeed");
                            ok_ids.insert(id);
                            if id == 10 {
                                // Path 2: Plain-trade settlement callback emitting Chase (12) + LocalTwap (13)!
                                writer
                                    .write_reply(&WireReply::Trade {
                                        id: 12,
                                        trade: StrategyTrade::Chase {
                                            side: nautilus_model::enums::OrderSide::Buy,
                                            amount: "0.01".into(),
                                            target: "50000".into(),
                                            duration_ms: None,
                                            repeg_threshold_ticks: None,
                                            reduce_only: false,
                                        },
                                        after: None,
                                    })
                                    .expect("send settlement Chase 12");
                                writer
                                    .write_reply(&WireReply::Trade {
                                        id: 13,
                                        trade: StrategyTrade::LocalTwap {
                                            side: nautilus_model::enums::OrderSide::Buy,
                                            amount: "0.02".into(),
                                            slices: 2,
                                            duration_ms: Some(1_000),
                                            limit_price: None,
                                            reduce_only: false,
                                        },
                                        after: None,
                                    })
                                    .expect("send settlement LocalTwap 13");
                            }
                        }
                    }
                    writer
                        .write_reply(&WireReply::Completed { logs: Vec::new() })
                        .expect("TradeResult Completed");
                }
                Some(WireRequest::InvokeCommand {
                    command,
                    allow_trades,
                    ..
                }) => {
                    assert_eq!(command, "cmd_smart");
                    assert!(allow_trades);
                    // Path 3: Custom command emitting Swarm (20), CancelAlgo (21), and plain Limit (22)!
                    writer
                        .write_reply(&WireReply::Trade {
                            id: 20,
                            trade: StrategyTrade::Swarm {
                                side: nautilus_model::enums::OrderSide::Buy,
                                amount: "0.02".into(),
                                slices: 2,
                                irregular: false,
                                seed: Some(9),
                                duration_ms: Some(1_000),
                                limit_price: None,
                                reduce_only: false,
                            },
                            after: None,
                        })
                        .expect("send cmd Swarm 20");
                    writer
                        .write_reply(&WireReply::Trade {
                            id: 21,
                            trade: StrategyTrade::CancelAlgo {
                                parent_id: "ALGO-R1".into(),
                            },
                            after: None,
                        })
                        .expect("send cmd CancelAlgo 21");
                    writer
                        .write_reply(&WireReply::Trade {
                            id: 22,
                            trade: StrategyTrade::Limit {
                                side: nautilus_model::enums::OrderSide::Buy,
                                amount: "0.01".into(),
                                price: "49800".into(),
                                tif: Some(velo_command::strategy::StrategyTimeInForce::Gtc),
                                reduce_only: false,
                                tp: None,
                                sl: None,
                            },
                            after: None,
                        })
                        .expect("send cmd Limit 22");
                    writer
                        .write_reply(&WireReply::CommandCompleted {
                            data: serde_json::json!({"ok": true}),
                            logs: Vec::new(),
                        })
                        .expect("CommandCompleted");
                }
                Some(WireRequest::Execution(ev)) => {
                    assert!(
                        !ev.is_smart_order_event(),
                        "SmartOrderUpdated MUST NEVER be delivered to undeclared-capability peer: {ev:?}"
                    );
                    writer
                        .write_reply(&WireReply::Completed { logs: Vec::new() })
                        .expect("Execution Completed");
                }
                Some(WireRequest::Stop) => {
                    writer
                        .write_reply(&WireReply::Completed { logs: Vec::new() })
                        .expect("Stop Completed");
                }
                Some(WireRequest::FinishStop) => {
                    assert_eq!(
                        rejected_ids,
                        BTreeSet::from([1, 2, 3, 4, 12, 13, 20, 21, 23]),
                        "every smart-order attempt across all 3 paths must have received unsupported_capability"
                    );
                    assert_eq!(
                        ok_ids,
                        BTreeSet::from([10, 11, 22]),
                        "plain trades and after dependency chain must have succeeded normally"
                    );
                    writer
                        .write_reply(&WireReply::Completed { logs: Vec::new() })
                        .expect("FinishStop Completed");
                    break;
                }
                other => panic!("Unexpected request in replay capability peer: {other:?}"),
            }
        }
    }

    #[test]
    fn replay_peer_without_smart_orders_capability_blocked_across_all_paths() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let endpoint = Endpoint::with_namespace(
            Environment::Replay,
            &format!("replay-cap-all-paths-{}", std::process::id()),
        )
        .unwrap();
        let token = [0x5Au8; WIRE_TOKEN_BYTES];
        let exe = env::current_exe().unwrap();

        let handshake = rt.block_on(async {
            let listener = LocalListener::bind(&endpoint).unwrap();
            let mut cmd = Command::new(exe);
            cmd.arg("--exact")
                .arg("strategy_supervisor::tests::helper_replay_peer_without_smart_orders_capability")
                .arg("--ignored")
                .arg("--nocapture")
                .env(STRATEGY_ENDPOINT_ENV, endpoint.name())
                .env(STRATEGY_TOKEN_ENV, encode_token_hex(&token))
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            let child = cmd.spawn().unwrap();
            complete_host_handshake(child, listener, token, None)
                .await
                .expect("handshake with simulated replay peer")
        });
        assert!(handshake.capabilities.is_empty());

        let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
            crate::command::instrument().unwrap(),
        );
        let inst_id = inst.id();
        let strategy_id = StrategyId::from("VELO-STRAT-replay-nocap");
        let (status_tx, _status_rx) = watch::channel(StrategyStatus {
            run_id: "run-nocap".into(),
            name: "nocap".into(),
            version: "v1".into(),
            state: StrategyState::Starting,
            run_epoch: 1,
            instrument_id: Some(inst_id),
            candle_interval: None,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            market_events_dropped: 0,
            bars_dropped: 0,
            last_error: None,
            recent_logs: Vec::new(),
            param_version: 1,
            params: BTreeMap::new(),
            param_schema: BTreeMap::new(),
            commands: Vec::new(),
        });
        let paused = Arc::new(AtomicBool::new(false));
        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
        let staged = StagedStrategy {
            source: tempfile::NamedTempFile::new().unwrap(),
            indicators: None,
        };

        let (mut handler, _subs) =
            SubprocessBacktestStepHandler::finish_start_from_handshake_with_bars(
                staged,
                rt,
                handshake,
                strategy_id,
                inst.clone(),
                None,
                BTreeMap::new(),
                status_tx,
                paused,
                None,
                Some(ctrl_rx),
            )
            .expect("start replay handler");
        assert!(!handler.smart_orders_negotiated());

        let mut cache = Cache::default();
        cache.add_instrument(inst.clone()).unwrap();
        let quote = nautilus_model::data::QuoteTick::new(
            inst_id,
            Price::from("50000.0"),
            Price::from("50010.0"),
            Quantity::from("5.0000"),
            Quantity::from("5.0000"),
            nautilus_core::UnixNanos::from(1_000_000_000u64),
            nautilus_core::UnixNanos::from(1_000_000_000u64),
        );
        cache.add_quote(quote).unwrap();

        // Step 1 (Path 1): Quote callback emits Chase(1) + Limit(10) + Limit(11 after 10);
        // follow-up rejections emit Swarm(2), Algos query, LocalTwap(3), CancelAlgo(4).
        let out1 = handler.on_step_with_cache(
            BacktestStepInput {
                ts_event_ns: 1_000_000_000,
                execution_events: Vec::new(),
                rejected_commands: Vec::new(),
                smart_order_outcomes: Vec::new(),
                book_deltas: None,
                quote: Some(quote),
                trade: None,
                bar: None,
            },
            &cache,
        );
        assert!(out1.faulted.is_none(), "step 1 faulted: {:?}", out1.faulted);
        assert_eq!(
            out1.commands.len(),
            1,
            "ONLY plain trade 10 may be planned (zero smart orders): {:?}",
            out1.commands
        );
        let cid10 = match &out1.commands[0] {
            BufferedStrategyCommand::SubmitOrder { order, .. } => order.client_order_id(),
            other => panic!("expected SubmitOrder for trade 10, got {other:?}"),
        };

        // Step 2 (Path 2): Settle plain trade 10 + inject a SmartOrderUpdated (must be suppressed!).
        // Settlement callback emits Chase(12) + LocalTwap(13) -> both blocked; dependent Limit(11) plans!
        let accepted10 = nautilus_model::events::OrderAccepted::new(
            TraderId::from("TRADER-001"),
            strategy_id,
            inst_id,
            cid10,
            nautilus_model::identifiers::VenueOrderId::from("V-10"),
            nautilus_model::identifiers::AccountId::from("HYPERLIQUID-001"),
            nautilus_core::UUID4::new(),
            nautilus_core::UnixNanos::from(2_000_000_000u64),
            nautilus_core::UnixNanos::from(2_000_000_000u64),
            false,
        );
        let so_ev = StrategyExecutionEvent::SmartOrderUpdated(Box::new(
            velo_command::strategy::SmartOrderEvent {
                strategy_id,
                instrument_id: inst_id,
                parent: velo_command::protocol::SmartOrderSummary {
                    parent_id: "ALGO-R1".into(),
                    kind: "chase".into(),
                    account_id: "HYPERLIQUID-001".into(),
                    instrument_id: inst_id.to_string(),
                    side: nautilus_model::enums::OrderSide::Buy,
                    reduce_only: false,
                    status: "active".into(),
                    total_qty: rust_decimal::Decimal::ONE,
                    filled_qty: rust_decimal::Decimal::ZERO,
                    remaining_qty: rust_decimal::Decimal::ONE,
                    slice_index: 0,
                    total_slices: None,
                    price_bound: None,
                    deadline_ms: None,
                    active_child_id: None,
                    seed: 1,
                    owner_epoch: 1,
                    run_epoch: 1,
                    owner_strategy_id: Some(strategy_id.to_string()),
                    created_at_ms: 1,
                    updated_at_ms: 1,
                    last_error: None,
                },
            },
        ));
        let out2 = handler.on_step_with_cache(
            BacktestStepInput {
                ts_event_ns: 2_000_000_000,
                execution_events: vec![StrategyExecutionEvent::OrderAccepted(accepted10), so_ev],
                rejected_commands: Vec::new(),
                smart_order_outcomes: Vec::new(),
                book_deltas: None,
                quote: None,
                trade: None,
                bar: None,
            },
            &cache,
        );
        assert!(out2.faulted.is_none(), "step 2 faulted: {:?}", out2.faulted);
        assert_eq!(
            out2.commands.len(),
            1,
            "ONLY dependent plain trade 11 may be planned (zero smart orders): {:?}",
            out2.commands
        );
        let cid11 = match &out2.commands[0] {
            BufferedStrategyCommand::SubmitOrder { order, .. } => order.client_order_id(),
            other => panic!("expected SubmitOrder for trade 11, got {other:?}"),
        };

        // Step 3 (Path 3): Custom command `cmd_smart` emits Swarm(20), CancelAlgo(21), Limit(22),
        // and follow-up Chase(23) on rejection -> only plain Limit(22) plans!
        let (cmd_reply_tx, cmd_reply_rx) = oneshot::channel();
        ctrl_tx
            .send(ReplayHostControl::InvokeCommand {
                command: "cmd_smart".into(),
                args: BTreeMap::new(),
                allow_trades: true,
                reply: Arc::new(std::sync::Mutex::new(Some(cmd_reply_tx))),
            })
            .unwrap();
        let out3 = handler.poll_controls(&cache, 3_000_000_000);
        assert!(
            out3.faulted.is_none(),
            "poll_controls faulted: {:?}",
            out3.faulted
        );
        let cmd_exec = cmd_reply_rx.blocking_recv().unwrap().expect("cmd_smart ok");
        assert_eq!(cmd_exec.command, "cmd_smart");
        assert_eq!(
            out3.commands.len(),
            1,
            "ONLY plain trade 22 from custom command may be planned (zero smart orders): {:?}",
            out3.commands
        );
        let cid22 = match &out3.commands[0] {
            BufferedStrategyCommand::SubmitOrder { order, .. } => order.client_order_id(),
            other => panic!("expected SubmitOrder for trade 22, got {other:?}"),
        };

        // Settle plain trades 11 and 22, then finish cleanly so the peer verifies all IDs!
        let accepted11 = nautilus_model::events::OrderAccepted::new(
            TraderId::from("TRADER-001"),
            strategy_id,
            inst_id,
            cid11,
            nautilus_model::identifiers::VenueOrderId::from("V-11"),
            nautilus_model::identifiers::AccountId::from("HYPERLIQUID-001"),
            nautilus_core::UUID4::new(),
            nautilus_core::UnixNanos::from(4_000_000_000u64),
            nautilus_core::UnixNanos::from(4_000_000_000u64),
            false,
        );
        let accepted22 = nautilus_model::events::OrderAccepted::new(
            TraderId::from("TRADER-001"),
            strategy_id,
            inst_id,
            cid22,
            nautilus_model::identifiers::VenueOrderId::from("V-22"),
            nautilus_model::identifiers::AccountId::from("HYPERLIQUID-001"),
            nautilus_core::UUID4::new(),
            nautilus_core::UnixNanos::from(4_000_000_000u64),
            nautilus_core::UnixNanos::from(4_000_000_000u64),
            false,
        );
        let out4 = handler.on_step_with_cache(
            BacktestStepInput {
                ts_event_ns: 4_000_000_000,
                execution_events: vec![
                    StrategyExecutionEvent::OrderAccepted(accepted11),
                    StrategyExecutionEvent::OrderAccepted(accepted22),
                ],
                rejected_commands: Vec::new(),
                smart_order_outcomes: Vec::new(),
                book_deltas: None,
                quote: None,
                trade: None,
                bar: None,
            },
            &cache,
        );
        assert!(out4.faulted.is_none());
        assert!(out4.commands.is_empty());

        handler.on_finish_with_context(Vec::new(), Vec::new());
    }
}
