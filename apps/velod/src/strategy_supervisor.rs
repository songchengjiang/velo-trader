//! Unified Nautilus-native TS strategy supervisor (`VeloStrategySupervisor`).
//!
//! Replaces legacy `apps/velod/src/strategy.rs`, `apps/velod/src/strategy/market_transport.rs`,
//! `apps/velod/src/live/strategy_execution.rs`, and `crates/engine-dylib/src/strategy_bridge.rs`.
//!
//! - **Live & Online Paper**: dynamically attaches/detaches [`VeloStrategyBridge`] (`BridgeMode::Live`)
//!   on `LiveNode` via Nautilus `Controller::create_strategy` / `remove_strategy`.
//! - **Backtest & Replay**: mounts [`MountedBacktestStrategy`] (`BridgeMode::Backtest`) with
//!   synchronous [`TsBacktestStepHandler`] into [`BacktestJobManager`] (supporting pre-mount
//!   before `start` for zero missed frames as well as mid-replay pause-mount).
//! - **Offline Paper Fixture (`--environment paper --offline`)**: drives the deterministic 3-tick
//!   native Nautilus fixture trace (`paper_sim::offline_paper_fixture_ticks`) without `OfflineKernel`
//!   or per-instrument OS relay threads.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    env,
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::{Child as SyncChild, ChildStdin as SyncStdin, ChildStdout as SyncStdout, Stdio},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::{StreamExt, future::join_all, stream::FuturesUnordered};
use nautilus_common::cache::Cache;
use nautilus_model::{
    accounts::Account,
    data::BarType,
    enums::{ContingencyType, OrderSide, OrderStatus},
    events::AccountState,
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::{NamedTempFile, TempDir};
use tokio::{
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};
use velo_command::{
    dsl::{Action, ActionKind, CompiledCommand, RequiredCapability, StrategyCommand},
    indicator_registry,
    ipc::{FrameError, read_frame, read_frame_sync, write_frame, write_frame_sync},
    protocol::{
        AttachedProtectionState, CommandError, CommandResult, Environment, ExchangeResult,
        InstrumentPage, LimitResult, MarketEstimate, OrderBatchItem, OrderBatchOutcome,
        OrderBatchResult, PendingOrders, RecoveryState, RecoveryStatus, ScaleOrderOutcome,
    },
    strategy::{
        LIVE_PENDING_TRADES, SIMULATED_PENDING_TRADES, STRATEGY_PENDING_TRADES_ENV,
        STRATEGY_STOP_TIMEOUT, StrategyExecutionEvent, StrategyHostReply, StrategyHostRequest,
        StrategyMarketCallbacks, StrategyQuery, StrategyQueryResult, StrategyState,
        StrategyStatus, StrategyTrade, StrategyTradeResult,
    },
    strategy_workspace::{
        default_strategy_directory, resolve_workdir, valid_strategy_name, workspace_subdirectory,
    },
};

use velod::{
    backtest_host::{MountedBacktestStrategy, validate_historical_instrument},
    bridge::{
        BacktestCommandRejection, BacktestStepHandler, BacktestStepInput, BacktestStepOutput,
        BridgeLiveWaiters, BridgeMarketEvent, BridgeSubscriptions, BridgeTelemetry,
        BufferedStrategyCommand, VeloStrategyBridge,
    },
    live_host::{LiveNodeContext, instrument_to_info, order_to_status_report},
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
    paper_sim::{offline_paper_fixture_ticks, parse_candle_bar_type},
};

use crate::backtest_manager::BacktestJobManager;

const MAX_SOURCE_BYTES: u64 = 256 * 1024;
const HOST_START_TIMEOUT: Duration = Duration::from_secs(4);
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);
const QUERY_BUDGET: Duration = Duration::from_secs(5);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(15);
const STOP_CLEANUP_TIMEOUT: Duration = Duration::from_secs(23);
const FIXTURE_INTERVAL: Duration = Duration::from_millis(500);
const MAX_LOGS: usize = 16;
const MAX_MESSAGE_CHARS: usize = 256;
const MAX_FINISHED_RUNS: usize = 32;

/// Backend binding a [`VeloStrategySupervisor`] to the active trading engine.
#[derive(Clone)]
pub enum SupervisorBackend {
    /// Live (`testnet`/`mainnet`) or online/simulated `paper` hosted on Nautilus `LiveNode`.
    Live {
        environment: Environment,
        ctx: LiveNodeContext,
        execute_enabled: bool,
    },
    /// Historical `--environment backtest` or `--environment replay` hosted on Nautilus `BacktestEngine`.
    Backtest {
        environment: Environment,
        jobs: Arc<BacktestJobManager>,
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

    fn pending_trade_limit(&self) -> usize {
        match self.environment() {
            Environment::Mainnet | Environment::Testnet => LIVE_PENDING_TRADES,
            Environment::Paper | Environment::Replay | Environment::Backtest => {
                SIMULATED_PENDING_TRADES
            }
        }
    }

    fn is_historical(&self) -> bool {
        matches!(self, Self::Backtest { .. })
    }
}

/// Unified Nautilus-native TS strategy supervisor.
pub struct VeloStrategySupervisor {
    backend: SupervisorBackend,
    runs: Rc<Mutex<RunRegistry>>,
}

#[derive(Default)]
struct RunRegistry {
    entries: VecDeque<ManagedRun>,
    stopped: VecDeque<StoppedRun>,
    finished: VecDeque<u128>,
    last_started: u128,
    closing: bool,
}

impl RunRegistry {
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
    status: watch::Receiver<StrategyStatus>,
    commands: mpsc::Sender<Control>,
    shutdown: Option<oneshot::Sender<()>>,
    supervisor: Option<JoinHandle<()>>,
}

struct Control {
    action: ControlAction,
    reply: ControlReply,
}

type ControlReply = oneshot::Sender<Result<StrategyStatus, CommandError>>;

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

    pub async fn shutdown(&self) {
        let entries = {
            let mut runs = self.runs.lock().await;
            runs.closing = true;
            std::mem::take(&mut runs.entries)
        };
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
                    return Ok(vec![run.status.borrow().clone()]);
                }
                let statuses = runs
                    .entries
                    .iter()
                    .filter_map(|run| {
                        let status = run.status.borrow();
                        target
                            .as_deref()
                            .is_none_or(|target| matches_target(&status, target))
                            .then(|| status.clone())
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
            StrategyCommand::Set { .. } => Err(error(
                "strategy_parameters_unavailable",
                "The strategy host has no runtime parameters",
            )),
        }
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
            SupervisorBackend::Live { ctx, .. } => ctx.resolve_instrument(selector),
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
            let (staged, hash) = stage_source(&strategy_name, wd.as_deref()).map_err(|failure| {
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

        let (started, run_id) = {
            let mut runs = self.runs.lock().await;
            if runs.closing {
                return Err(error(
                    "strategy_control_unavailable",
                    "The service is shutting down",
                ));
            }
            let now_ns = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|failure| error("strategy_clock_failed", failure.to_string()))?
                .as_nanos();
            runs.last_started = now_ns.max(runs.last_started.saturating_add(1));
            let started = runs.last_started;
            let run_id = format!("{}-{started}", std::process::id());
            (started, run_id)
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
            candle_interval: candle_interval.map(str::to_owned),
            recent_logs: Vec::new(),
            last_error: None,
        };

        match &self.backend {
            SupervisorBackend::Backtest { jobs, .. } => {
                // Historical backtest / replay: initialize host synchronously & mount into BacktestJobManager
                let (status_tx, status_rx) = watch::channel(initial.clone());
                let paused = Arc::new(AtomicBool::new(false));
                let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
                let pending_limit = self.backend.pending_trade_limit();

                let (handler, subscriptions) = TsBacktestStepHandler::spawn_and_start(
                    &host_bin,
                    staged,
                    strategy_id,
                    instrument.clone(),
                    pending_limit,
                    status_tx.clone(),
                    Arc::clone(&paused),
                    Arc::clone(jobs),
                )
                .map_err(|e| error("strategy_start_failed", e.to_string()))?;

                let telemetry = BridgeTelemetry::default();
                let mounted = MountedBacktestStrategy {
                    strategy_id,
                    subscriptions,
                    handler: Box::new(handler),
                    telemetry,
                };
                jobs.mount_strategy(mounted).await?;

                let (commands, mut cmd_rx) = mpsc::channel::<Control>(8);
                let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
                let paused_ctrl = Arc::clone(&paused);
                let status_ctrl = status_tx.clone();
                let runs_weak = Rc::downgrade(&self.runs);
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
                                let Some(Control { action, reply }) = ctrl else { break };
                                let cur = status_ctrl.borrow().state;
                                match action {
                                    ControlAction::Pause if cur == StrategyState::Running => {
                                        paused_ctrl.store(true, Ordering::Release);
                                        status_ctrl.send_modify(|s| s.state = StrategyState::Paused);
                                        let _ = reply.send(Ok(status_ctrl.borrow().clone()));
                                    }
                                    ControlAction::Resume if cur == StrategyState::Paused => {
                                        paused_ctrl.store(false, Ordering::Release);
                                        status_ctrl.send_modify(|s| s.state = StrategyState::Running);
                                        let _ = reply.send(Ok(status_ctrl.borrow().clone()));
                                    }
                                    ControlAction::Stop => {
                                        paused_ctrl.store(true, Ordering::Release);
                                        status_ctrl.send_modify(|s| s.state = StrategyState::Stopped);
                                        let st = status_ctrl.borrow().clone();
                                        let _ = reply.send(Ok(st.clone()));
                                        if let Some(runs) = runs_weak.upgrade() {
                                            runs.lock().await.record_stop(started, &st, true);
                                        }
                                        break;
                                    }
                                    _ => {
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
                self.runs.lock().await.entries.push_front(ManagedRun {
                    started,
                    candle_interval: candle_interval.map(str::to_owned),
                    workdir: resolved_workdir,
                    status: status_rx,
                    commands,
                    shutdown: Some(shutdown_tx),
                    supervisor: Some(supervisor),
                });
                Ok(current)
            }
            SupervisorBackend::Live { .. } | SupervisorBackend::OfflinePaperFixture => {
                let (status_tx, status_rx) = watch::channel(initial.clone());
                let (commands, cmd_rx) = mpsc::channel(8);
                let (shutdown_tx, shutdown_rx) = oneshot::channel();
                let backend = self.backend.clone();
                let runs_weak = Rc::downgrade(&self.runs);

                let supervisor = tokio::task::spawn_local(async move {
                    let outcome = supervise_async(
                        host_bin,
                        staged,
                        instrument,
                        bar_type,
                        backend,
                        run_id,
                        &status_tx,
                        cmd_rx,
                        shutdown_rx,
                    )
                    .await;
                    finish_run(runs_weak, started, status_tx, outcome, false).await;
                });

                self.runs.lock().await.entries.push_front(ManagedRun {
                    started,
                    candle_interval: candle_interval.map(str::to_owned),
                    workdir: resolved_workdir,
                    status: status_rx,
                    commands,
                    shutdown: Some(shutdown_tx),
                    supervisor: Some(supervisor),
                });
                Ok(initial)
            }
            SupervisorBackend::OfflineUnavailable(_) => unreachable!("rejected in resolve_instrument"),
        }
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
                current.last_error = Some(bounded(&failure.to_string()));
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
    status: &watch::Sender<StrategyStatus>,
    mut commands: mpsc::Receiver<Control>,
    mut stopping: oneshot::Receiver<()>,
) -> io::Result<Option<ControlReply>> {
    let instrument_id = instrument.id();
    let strategy_id = StrategyId::from(format!("VELO-STRAT-{run_id}").as_str());
    let mut host = AsyncHost::start(&executable, &staged, instrument.clone(), backend.clone())?;

    let mut attached_live_strategy = false;
    let startup = {
        let start = async {
            let ready = timeout(HOST_START_TIMEOUT, read_frame(&mut host.output))
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "Strategy host startup timed out")
                })?
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during startup"))?;
            let (callbacks, indicators, execution_callbacks) = match ready {
                StrategyHostReply::Ready {
                    callbacks,
                    indicators,
                    execution_callbacks,
                } => (callbacks, indicators, execution_callbacks),
                StrategyHostReply::Failed { message } => return Err(io::Error::other(message)),
                _ => return Err(io::Error::other("Invalid strategy host startup message")),
            };
            host.execution_callbacks = execution_callbacks;
            if indicators.inputs.bar && bar_type.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Strategy bar indicator has no timeframe; pass `candle <interval>`",
                ));
            }
            let mut indicator_bars = BTreeMap::new();
            for timeframe in indicators.timeframes {
                let bt = parse_candle_bar_type(instrument_id, &timeframe)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))?;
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

            let mut all_bars: Vec<BarType> = Vec::new();
            if subscribed.bar
                && let Some(bt) = bar_type
            {
                all_bars.push(bt);
            }
            for bt in indicator_bars.values().copied() {
                if !all_bars.contains(&bt) {
                    all_bars.push(bt);
                }
            }

            let startup_logs = host
                .callback(StrategyHostRequest::Start {
                    instrument_id,
                    bar_type: subscribed.bar.then_some(bar_type).flatten(),
                    indicator_bars,
                })
                .await?;

            let (stream, exec_stream) = match &backend {
                SupervisorBackend::Live { ctx, .. } => {
                    let (market_tx, market_rx) = mpsc::channel(256);
                    let (exec_tx, exec_rx) = mpsc::unbounded_channel();
                    let subs = BridgeSubscriptions {
                        instrument_id,
                        quotes: subscribed.quote,
                        trades: subscribed.trade,
                        book_deltas: subscribed.book_deltas,
                        bar_types: all_bars,
                    };
                    let bridge = VeloStrategyBridge::new_live(
                        strategy_id,
                        subs,
                        market_tx,
                        exec_tx,
                        BridgeLiveWaiters::new(),
                        ctx.risk_gate(),
                        ctx.intent_db(),
                        BridgeTelemetry::default(),
                    );
                    ctx.attach_strategy(bridge)
                        .map_err(|e| io::Error::other(e.message))?;
                    attached_live_strategy = true;
                    (
                        MarketFeedStream::Live { market_rx },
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
                    return Err(io::Error::other("Invalid backend for async supervisor"));
                }
            };

            Ok::<_, io::Error>(StartupOutcome::Ready(stream, exec_stream, startup_logs))
        };
        tokio::pin!(start);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopping => break StartupOutcome::Stop(None),
                control = commands.recv() => {
                    let Some(Control { action, reply }) = control else { break StartupOutcome::Stop(None) };
                    if reply.is_closed() { continue; }
                    if matches!(action, ControlAction::Stop) {
                        break StartupOutcome::Stop(Some(reply));
                    }
                    let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                }
                result = &mut start => break result?,
            }
        }
    };

    let (mut feed, mut exec_rx, startup_logs) = match startup {
        StartupOutcome::Ready(feed, exec_rx, logs) => (feed, exec_rx, logs),
        StartupOutcome::Stop(reply) => {
            detach_live(&backend, attached_live_strategy, strategy_id);
            return stop_outcome(reply, host.terminate().await);
        }
    };

    let mut logs = VecDeque::new();
    publish(status, &mut logs, startup_logs, |current| {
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
                    let Some(Control { action, reply }) = control else { return Ok(None) };
                    if reply.is_closed() { continue; }
                    let state = status.borrow().state;
                    let next = match action {
                        ControlAction::Pause if state == StrategyState::Running => {
                            for pending in &mut host.pending_trades {
                                if pending.trade.is_ok() {
                                    pending.trade = Err(error("strategy_paused", "Strategy paused before trade dispatch"));
                                }
                            }
                            StrategyState::Paused
                        }
                        ControlAction::Resume if state == StrategyState::Paused => {
                            feed.on_resume();
                            StrategyState::Running
                        }
                        ControlAction::Stop => return Ok(Some(reply)),
                        _ => {
                            let _ = reply.send(Err(error(
                                "invalid_strategy_state",
                                "This control does not apply to the current strategy state",
                            )));
                            continue;
                        }
                    };
                    status.send_modify(|current| current.state = next);
                    let _ = reply.send(Ok(status.borrow().clone()));
                }
                exit = host.child.wait() => {
                    return Err(io::Error::other(format!("Strategy host exited unexpectedly ({})", exit?)));
                }
                _ = std::future::ready(()), if rejected_trade.is_some() => {
                    let (id, err) = host.pop_rejected_trade(rejected_trade.unwrap());
                    let output = host.trade_result(id, StrategyTradeResult::Error { error: err }, running).await?;
                    publish(status, &mut logs, output, |_| {});
                }
                _ = std::future::ready(()), if ready_trade => {
                    host.dispatch_ready(strategy_id, &in_flight);
                }
                Some(result) = in_flight.next(), if !in_flight.is_empty() => {
                    let (id, res) = result.map_err(io::Error::other)?;
                    let output = host.trade_result(id, res, running).await?;
                    publish(status, &mut logs, output, |_| {});
                }
                exec_ev = async { exec_rx.as_mut().unwrap().recv().await }, if exec_rx.is_some() => {
                    if let Some(ev) = exec_ev && running {
                        let output = host
                            .callback(StrategyHostRequest::Execution {
                                execution: Box::new(ev),
                            })
                            .await?;
                        publish(status, &mut logs, output, |_| {});
                    }
                }
                mkt_ev = feed.next_market(), if running => {
                    let Some(event) = mkt_ev else {
                        return Ok(None);
                    };
                    let req = match &event {
                        BridgeMarketEvent::Quote(q) => {
                            host.last_quote = Some(*q);
                            StrategyHostRequest::Quote { quote: *q }
                        }
                        BridgeMarketEvent::Trade(t) => StrategyHostRequest::TradeTick { trade: *t },
                        BridgeMarketEvent::BookDeltas(d) => StrategyHostRequest::BookDeltas { deltas: d.clone() },
                        BridgeMarketEvent::Bar(b) => StrategyHostRequest::Bar { bar: *b },
                    };
                    let output = host.callback(req).await?;
                    publish(status, &mut logs, output, |current| {
                        current.last_error = None;
                        match event {
                            BridgeMarketEvent::Quote(_) => current.quotes_processed += 1,
                            BridgeMarketEvent::Trade(_) => current.trades_processed += 1,
                            BridgeMarketEvent::BookDeltas(_) => current.book_updates_processed += 1,
                            BridgeMarketEvent::Bar(_) => current.bars_processed += 1,
                        }
                    });
                }
            }
        }
    }
    .await;

    let reply = match loop_result {
        Ok(r) => r,
        Err(e) => {
            detach_live(&backend, attached_live_strategy, strategy_id);
            let _ = host.terminate().await;
            return Err(e);
        }
    };

    let (stop_logs, stopped) = host.stop(strategy_id, in_flight).await;
    detach_live(&backend, attached_live_strategy, strategy_id);
    publish(status, &mut logs, stop_logs, |_| {});
    stop_outcome(reply, stopped)
}

fn detach_live(backend: &SupervisorBackend, attached: bool, strategy_id: StrategyId) {
    if attached && let SupervisorBackend::Live { ctx, .. } = backend {
        let _ = ctx.remove_strategy(&strategy_id);
    }
}

enum StartupOutcome {
    Ready(
        MarketFeedStream,
        Option<mpsc::UnboundedReceiver<StrategyExecutionEvent>>,
        Vec<String>,
    ),
    Stop(Option<ControlReply>),
}

enum MarketFeedStream {
    Live {
        market_rx: mpsc::Receiver<BridgeMarketEvent>,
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
            Self::Live { market_rx, .. } => market_rx.recv().await,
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

struct AsyncHost {
    child: Child,
    input: ChildStdin,
    output: ChildStdout,
    instrument: InstrumentAny,
    backend: SupervisorBackend,
    last_trade_id: u32,
    outstanding_trades: HashSet<u32>,
    pending_trades: VecDeque<QueuedTrade>,
    execution_callbacks: bool,
    last_quote: Option<nautilus_model::data::QuoteTick>,
}

impl AsyncHost {
    fn start(
        executable: &Path,
        source: &StagedStrategy,
        instrument: InstrumentAny,
        backend: SupervisorBackend,
    ) -> io::Result<Self> {
        let mut command = Command::new(executable);
        command
            .arg("--source")
            .arg(source.source.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .env_clear()
            .env(
                STRATEGY_PENDING_TRADES_ENV,
                backend.pending_trade_limit().to_string(),
            )
            .kill_on_drop(true);
        if let Some(indicators) = &source.indicators {
            command.arg("--indicators").arg(indicators.path());
        }
        for name in [
            "PATH",
            "SystemRoot",
            "WINDIR",
            "LD_LIBRARY_PATH",
            "DYLD_LIBRARY_PATH",
        ] {
            if let Some(value) = env::var_os(name) {
                command.env(name, value);
            }
        }
        let mut child = command.spawn()?;
        let input = child.stdin.take().expect("host stdin is piped");
        let output = child.stdout.take().expect("host stdout is piped");
        Ok(Self {
            child,
            input,
            output,
            instrument,
            backend,
            last_trade_id: 0,
            outstanding_trades: HashSet::new(),
            pending_trades: VecDeque::new(),
            execution_callbacks: false,
            last_quote: None,
        })
    }

    async fn callback(&mut self, request: StrategyHostRequest) -> io::Result<Vec<String>> {
        let mut deadline = Instant::now() + CALLBACK_TIMEOUT;
        let mut query_budget = QUERY_BUDGET;
        timeout_at(deadline, self.send_callback(request))
            .await
            .map_err(callback_timed_out)??;
        loop {
            let reply = timeout_at(deadline, read_frame(&mut self.output))
                .await
                .map_err(callback_timed_out)?
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during callback"))?;
            match reply {
                StrategyHostReply::Completed { logs } => return Ok(logs),
                StrategyHostReply::Failed { message } => return Err(io::Error::other(message)),
                StrategyHostReply::Trade { id, trade, after } => {
                    if id <= self.last_trade_id
                        || after.is_some_and(|dep| dep >= id || dep == 0)
                    {
                        return Err(io::Error::other("Invalid strategy trade request ID"));
                    }
                    self.last_trade_id = id;
                    self.outstanding_trades.insert(id);
                    self.pending_trades.push_back(QueuedTrade {
                        id,
                        after,
                        trade: Ok(trade),
                    });
                }
                StrategyHostReply::Query { id, query } => {
                    let started = Instant::now();
                    let result = if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            execute_strategy_query(&self.backend, &self.instrument, query),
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
                        self.send_callback(StrategyHostRequest::QueryResult { id, result }),
                    )
                    .await
                    .map_err(callback_timed_out)??;
                }
                StrategyHostReply::Ready { .. } => {
                    return Err(io::Error::other("Invalid strategy callback response"));
                }
            }
        }
    }

    async fn send_callback(&mut self, frame: StrategyHostRequest) -> io::Result<()> {
        match write_frame(&mut self.input, &frame).await {
            Ok(()) => {
                if let StrategyHostRequest::TradeResult { id, .. } = &frame {
                    self.outstanding_trades.remove(id);
                }
                Ok(())
            }
            Err(failure @ FrameError::InvalidLength { .. }) => {
                let next = match frame {
                    StrategyHostRequest::QueryResult { id, .. } => {
                        StrategyHostRequest::QueryResult {
                            id,
                            result: StrategyQueryResult::Error {
                                error: error(
                                    "response_too_large",
                                    "The strategy query result exceeds the IPC frame size limit",
                                ),
                            },
                        }
                    }
                    StrategyHostRequest::TradeResult { id, .. } => {
                        StrategyHostRequest::TradeResult {
                            id,
                            result: StrategyTradeResult::Error {
                                error: error(
                                    "trade_receipt_too_large",
                                    "Trade receipt exceeds the IPC frame size limit.",
                                ),
                            },
                        }
                    }
                    _ => return Err(io::Error::other(failure)),
                };
                write_frame(&mut self.input, &next)
                    .await
                    .map_err(io::Error::other)?;
                if let StrategyHostRequest::TradeResult { id, .. } = &next {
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
            in_flight.push(tokio::task::spawn_local(async move {
                let res = match execute_strategy_trade(
                    &backend,
                    strategy_id,
                    &instrument,
                    trade,
                    last_quote,
                )
                .await
                {
                    Ok((data, dependency_succeeded)) => StrategyTradeResult::Ok {
                        data,
                        dependency_succeeded,
                    },
                    Err(error) => StrategyTradeResult::Error { error },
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
        self.callback(StrategyHostRequest::TradeResult { id, result })
            .await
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
                    error("strategy_stopping", "Strategy stopped before trade dispatch")
                }),
            };
            logs.extend(
                self.callback(StrategyHostRequest::TradeResult { id, result })
                    .await?,
            );
        }
        while let Some(task) = in_flight.next().await {
            let (id, result) = task.map_err(io::Error::other)?;
            logs.extend(
                self.callback(StrategyHostRequest::TradeResult { id, result })
                    .await?,
            );
        }
        logs.extend(self.callback(StrategyHostRequest::Stop).await?);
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
                self.callback(StrategyHostRequest::TradeResult { id, result })
                    .await?,
            );
        }
        logs.extend(self.callback(StrategyHostRequest::FinishStop).await?);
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

const MAX_BACKTEST_SETTLED_TRADE_HISTORY: usize = 4_096;

/// Bounded FIFO map of settled historical trade outcomes that never evicts entries still
/// referenced by active `after` dependencies.
#[derive(Debug)]
struct BoundedTradeOutcomeHistory {
    outcomes: HashMap<u32, bool>,
    order: VecDeque<u32>,
    max_entries: usize,
}

impl BoundedTradeOutcomeHistory {
    fn new(max_entries: usize) -> Self {
        Self {
            outcomes: HashMap::new(),
            order: VecDeque::new(),
            max_entries: max_entries.max(1),
        }
    }

    fn insert(&mut self, id: u32, ok: bool, pinned: &HashSet<u32>) {
        if self.outcomes.insert(id, ok).is_none() {
            self.order.push_back(id);
        }
        let mut attempts = 0;
        let max_attempts = self.order.len();
        while self.outcomes.len() > self.max_entries && attempts < max_attempts {
            attempts += 1;
            let Some(candidate) = self.order.pop_front() else {
                break;
            };
            if pinned.contains(&candidate) {
                self.order.push_back(candidate);
            } else {
                self.outcomes.remove(&candidate);
            }
        }
    }

    fn get(&self, id: u32) -> Option<bool> {
        self.outcomes.get(&id).copied()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.outcomes.len()
    }
}

#[derive(Clone, Debug)]
enum BacktestLegOutcome {
    Accepted,
    Filled,
    Canceled,
    Denied(String),
    Rejected(String),
}

#[derive(Debug)]
struct InFlightBacktestTrade {
    id: u32,
    is_batch: bool,
    tracked_orders: Vec<OrderAny>,
    outcomes: HashMap<ClientOrderId, BacktestLegOutcome>,
    preflight_rejection: Option<CommandError>,
}

/// Synchronous TS strategy runner mounted inside `VeloStrategyBridge (BridgeMode::Backtest)`
/// on `BacktestEngine`'s dedicated OS thread.
pub struct TsBacktestStepHandler {
    _staged: StagedStrategy,
    child: SyncChild,
    input: SyncStdin,
    output: SyncStdout,
    strategy_id: StrategyId,
    instrument: InstrumentAny,
    callbacks: StrategyMarketCallbacks,
    execution_callbacks: bool,
    status_tx: watch::Sender<StrategyStatus>,
    paused: Arc<AtomicBool>,
    recent_logs: VecDeque<String>,
    settled_trade_ok: BoundedTradeOutcomeHistory,
    queued_trades: VecDeque<(u32, Option<u32>, StrategyTrade)>,
    in_flight_trades: Vec<InFlightBacktestTrade>,
    pending_startup_commands: Vec<BufferedStrategyCommand>,
    finished: bool,
}

impl TsBacktestStepHandler {
    #[expect(clippy::too_many_arguments)]
    fn spawn_and_start(
        executable: &Path,
        staged: StagedStrategy,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        pending_limit: usize,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        jobs: Arc<BacktestJobManager>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        let mut command = std::process::Command::new(executable);
        command
            .arg("--source")
            .arg(staged.source.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .env_clear()
            .env(STRATEGY_PENDING_TRADES_ENV, pending_limit.to_string());
        if let Some(indicators) = &staged.indicators {
            command.arg("--indicators").arg(indicators.path());
        }
        for name in [
            "PATH",
            "SystemRoot",
            "WINDIR",
            "LD_LIBRARY_PATH",
            "DYLD_LIBRARY_PATH",
        ] {
            if let Some(value) = env::var_os(name) {
                command.env(name, value);
            }
        }
        let mut child = command.spawn()?;
        let input = child.stdin.take().expect("sync host stdin");
        let mut output = child.stdout.take().expect("sync host stdout");

        let ready: StrategyHostReply = read_frame_sync(&mut output)
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("Strategy host exited during startup"))?;
        let (callbacks, indicators, execution_callbacks) = match ready {
            StrategyHostReply::Ready {
                callbacks,
                indicators,
                execution_callbacks,
            } => (callbacks, indicators, execution_callbacks),
            StrategyHostReply::Failed { message } => return Err(io::Error::other(message)),
            _ => return Err(io::Error::other("Invalid strategy host startup message")),
        };

        let subscribed = StrategyMarketCallbacks {
            quote: callbacks.quote || indicators.inputs.quote,
            trade: callbacks.trade || indicators.inputs.trade,
            book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
            bar: false,
        };
        let instrument_id = instrument.id();

        let mut handler = Self {
            _staged: staged,
            child,
            input,
            output,
            strategy_id,
            instrument: instrument.clone(),
            callbacks: subscribed,
            execution_callbacks,
            status_tx,
            paused,
            recent_logs: VecDeque::new(),
            settled_trade_ok: BoundedTradeOutcomeHistory::new(MAX_BACKTEST_SETTLED_TRADE_HISTORY),
            queued_trades: VecDeque::new(),
            in_flight_trades: Vec::new(),
            pending_startup_commands: Vec::new(),
            finished: false,
        };

        // Run `on_start` synchronously and retain any valid startup commands so they execute on
        // the first historical frame instead of leaving their Promises / `after` deps hanging.
        let (start_logs, start_cmds) = handler.run_callback_sync(
            StrategyHostRequest::Start {
                instrument_id,
                bar_type: None,
                indicator_bars: BTreeMap::new(),
            },
            None,
            Some(&jobs),
            0,
        )?;
        handler.pending_startup_commands = start_cmds;
        publish(&handler.status_tx, &mut handler.recent_logs, start_logs, |s| {
            s.state = StrategyState::Running;
            s.candle_interval = None;
        });

        let subscriptions = BridgeSubscriptions {
            instrument_id,
            quotes: subscribed.quote || execution_callbacks,
            trades: false,
            book_deltas: true, // Always subscribe L2 deltas so Two-Phase Frame Boundary flushes strictly on frame k+1
            bar_types: vec![],
        };
        Ok((handler, subscriptions))
    }

    fn pinned_dependencies(&self) -> HashSet<u32> {
        self.queued_trades
            .iter()
            .filter_map(|(_, after, _)| *after)
            .collect()
    }

    fn record_settled(&mut self, id: u32, ok: bool) {
        let pinned = self.pinned_dependencies();
        self.settled_trade_ok.insert(id, ok, &pinned);
    }

    fn is_trade_pending(&self, id: u32) -> bool {
        self.in_flight_trades.iter().any(|t| t.id == id)
            || self.queued_trades.iter().any(|(qid, _, _)| *qid == id)
    }

    fn observe_outcomes(
        &mut self,
        rejected_commands: &[BacktestCommandRejection],
        execution_events: &[StrategyExecutionEvent],
    ) {
        for rej in rejected_commands {
            for trade in &mut self.in_flight_trades {
                if trade.preflight_rejection.is_none()
                    && trade
                        .tracked_orders
                        .iter()
                        .any(|o| rej.client_order_ids.contains(&o.client_order_id()))
                {
                    trade.preflight_rejection = Some(rej.error.clone());
                }
            }
        }

        for ev in execution_events {
            let (cid, outcome) = match ev {
                StrategyExecutionEvent::OrderAccepted(e) => {
                    (e.client_order_id, BacktestLegOutcome::Accepted)
                }
                StrategyExecutionEvent::OrderFilled(e) => {
                    (e.client_order_id, BacktestLegOutcome::Filled)
                }
                StrategyExecutionEvent::OrderCanceled(e) => {
                    (e.client_order_id, BacktestLegOutcome::Canceled)
                }
                StrategyExecutionEvent::OrderDenied(e) => {
                    (e.client_order_id, BacktestLegOutcome::Denied(e.reason.to_string()))
                }
                StrategyExecutionEvent::OrderRejected(e) => (
                    e.client_order_id,
                    BacktestLegOutcome::Rejected(e.reason.to_string()),
                ),
                _ => continue,
            };
            for trade in &mut self.in_flight_trades {
                if trade
                    .tracked_orders
                    .iter()
                    .any(|o| o.client_order_id() == cid)
                {
                    match (trade.outcomes.get(&cid), &outcome) {
                        (None, _)
                        | (
                            Some(BacktestLegOutcome::Accepted),
                            BacktestLegOutcome::Filled | BacktestLegOutcome::Canceled,
                        )
                        | (Some(BacktestLegOutcome::Filled), BacktestLegOutcome::Canceled) => {
                            trade.outcomes.insert(cid, outcome.clone());
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    fn settle_completed_in_flight(
        &mut self,
        cache: Option<&Cache>,
        jobs: Option<&BacktestJobManager>,
        ts_event_ns: u64,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let mut completed = Vec::new();
        let mut remaining = Vec::with_capacity(self.in_flight_trades.len());
        for trade in self.in_flight_trades.drain(..) {
            let done = trade.preflight_rejection.is_some()
                || trade.tracked_orders.iter().all(|o| {
                    let cid = o.client_order_id();
                    let is_immediate_tif = matches!(
                        o.time_in_force(),
                        nautilus_model::enums::TimeInForce::Ioc
                            | nautilus_model::enums::TimeInForce::Fok
                    );
                    match trade.outcomes.get(&cid) {
                        None => false,
                        Some(BacktestLegOutcome::Accepted) if is_immediate_tif => {
                            cache
                                .and_then(|c| c.order(&cid))
                                .is_some_and(|o| o.is_closed())
                        }
                        Some(BacktestLegOutcome::Filled) if is_immediate_tif => {
                            cache
                                .and_then(|c| c.order(&cid))
                                .is_none_or(|o| o.is_closed())
                        }
                        Some(_) => true,
                    }
                });
            if done {
                completed.push(trade);
            } else {
                remaining.push(trade);
            }
        }
        self.in_flight_trades = remaining;

        let mut logs = Vec::new();
        for trade in completed {
            let (trade_result, ok) =
                build_settled_backtest_trade_result(&self.instrument, &trade, cache)?;
            self.record_settled(trade.id, ok);
            let follow_logs = self.exchange_sync_frame(
                StrategyHostRequest::TradeResult {
                    id: trade.id,
                    result: trade_result,
                },
                cache,
                jobs,
            )?;
            logs.extend(follow_logs);
        }

        let (drain_logs, commands) = self.drain_queued_trades(cache, jobs, ts_event_ns)?;
        logs.extend(drain_logs);
        Ok((logs, commands))
    }

    fn drain_queued_trades(
        &mut self,
        cache: Option<&Cache>,
        jobs: Option<&BacktestJobManager>,
        ts_event_ns: u64,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let mut logs = Vec::new();
        let mut commands = Vec::new();

        while let Some(ready_idx) = self
            .queued_trades
            .iter()
            .position(|(_, after, _)| after.is_none_or(|dep| !self.is_trade_pending(dep)))
        {
            let (id, after, trade) = self
                .queued_trades
                .remove(ready_idx)
                .expect("ready_idx must be in bounds");

            let dep_failed = after
                .is_some_and(|dep| self.settled_trade_ok.get(dep) != Some(true));
            if dep_failed {
                self.record_settled(id, false);
                let follow_logs = self.exchange_sync_frame(
                    StrategyHostRequest::TradeResult {
                        id,
                        result: StrategyTradeResult::Error {
                            error: error(
                                "trade_dependency_failed",
                                "Dependent trade was canceled because the prerequisite trade did not succeed",
                            ),
                        },
                    },
                    cache,
                    jobs,
                )?;
                logs.extend(follow_logs);
                continue;
            }

            let is_batch = matches!(&trade, StrategyTrade::Batch { .. });
            match plan_backtest_trade(
                self.strategy_id,
                &self.instrument,
                trade,
                cache,
                ts_event_ns,
            ) {
                Ok(cmd) => {
                    let tracked_orders = match &cmd {
                        BufferedStrategyCommand::SubmitOrder { order, .. } => {
                            Some(vec![order.clone()])
                        }
                        BufferedStrategyCommand::SubmitOrderList { orders, .. } => {
                            if !is_batch
                                && orders.first().and_then(Order::contingency_type)
                                    == Some(ContingencyType::Oto)
                            {
                                Some(vec![orders[0].clone()])
                            } else {
                                Some(orders.clone())
                            }
                        }
                        _ => None,
                    };
                    commands.push(cmd);

                    if let Some(tracked_orders) = tracked_orders {
                        // Defer Promise settlement and `after`-dependency resolution until real
                        // `RiskAdmissionGate` + `SimulatedExchange` outcomes arrive on the next frame.
                        self.in_flight_trades.push(InFlightBacktestTrade {
                            id,
                            is_batch,
                            tracked_orders,
                            outcomes: HashMap::new(),
                            preflight_rejection: None,
                        });
                    } else {
                        self.record_settled(id, true);
                        let follow_logs = self.exchange_sync_frame(
                            StrategyHostRequest::TradeResult {
                                id,
                                result: StrategyTradeResult::Ok {
                                    data: json!({"simulated": true}),
                                    dependency_succeeded: true,
                                },
                            },
                            cache,
                            jobs,
                        )?;
                        logs.extend(follow_logs);
                    }
                }
                Err(error) => {
                    self.record_settled(id, false);
                    let follow_logs = self.exchange_sync_frame(
                        StrategyHostRequest::TradeResult {
                            id,
                            result: StrategyTradeResult::Error { error },
                        },
                        cache,
                        jobs,
                    )?;
                    logs.extend(follow_logs);
                }
            }
        }

        Ok((logs, commands))
    }

    /// Explicitly fails any remaining unsubmitted in-flight or queued trades at historical run end
    /// (e.g. final-frame commands intentionally left in `next_frame_buffer` or `on_start` commands
    /// on a 0-frame run) so no Promise, `after` dependency, or pending-trade quota is left hanging.
    fn fail_unsettled_on_finish(&mut self) -> io::Result<Vec<String>> {
        let mut logs = Vec::new();
        for _round in 0..64 {
            if self.in_flight_trades.is_empty() && self.queued_trades.is_empty() {
                break;
            }
            let remaining_in_flight = std::mem::take(&mut self.in_flight_trades);
            for trade in remaining_in_flight {
                self.record_settled(trade.id, false);
                let result = if let Some(err) = trade.preflight_rejection {
                    StrategyTradeResult::Error { error: err }
                } else {
                    StrategyTradeResult::Error {
                        error: error(
                            "backtest_ended_unsubmitted",
                            "Historical run ended before the buffered order could be submitted",
                        ),
                    }
                };
                let follow_logs = self.exchange_sync_frame(
                    StrategyHostRequest::TradeResult {
                        id: trade.id,
                        result,
                    },
                    None,
                    None,
                )?;
                logs.extend(follow_logs);
            }
            while let Some((id, after, _trade)) = self.queued_trades.pop_front() {
                self.record_settled(id, false);
                let err = if after.is_some() {
                    error(
                        "trade_dependency_failed",
                        "Dependent trade was canceled because the prerequisite trade did not succeed",
                    )
                } else {
                    error(
                        "backtest_ended_unsubmitted",
                        "Historical run ended before the queued order could be submitted",
                    )
                };
                let follow_logs = self.exchange_sync_frame(
                    StrategyHostRequest::TradeResult {
                        id,
                        result: StrategyTradeResult::Error { error: err },
                    },
                    None,
                    None,
                )?;
                logs.extend(follow_logs);
            }
        }
        Ok(logs)
    }

    fn run_callback_sync(
        &mut self,
        request: StrategyHostRequest,
        cache: Option<&Cache>,
        jobs: Option<&BacktestJobManager>,
        ts_event_ns: u64,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let mut logs = self.exchange_sync_frame(request, cache, jobs)?;
        let (drain_logs, commands) = self.drain_queued_trades(cache, jobs, ts_event_ns)?;
        logs.extend(drain_logs);
        Ok((logs, commands))
    }

    fn exchange_sync_frame(
        &mut self,
        request: StrategyHostRequest,
        cache: Option<&Cache>,
        jobs: Option<&BacktestJobManager>,
    ) -> io::Result<Vec<String>> {
        write_frame_sync(&mut self.input, &request).map_err(io::Error::other)?;
        loop {
            let reply: StrategyHostReply = read_frame_sync(&mut self.output)
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during callback"))?;
            match reply {
                StrategyHostReply::Completed { logs } => return Ok(logs),
                StrategyHostReply::Failed { message } => return Err(io::Error::other(message)),
                StrategyHostReply::Trade { id, trade, after } => {
                    self.queued_trades.push_back((id, after, trade));
                }
                StrategyHostReply::Query { id, query } => {
                    let result = match answer_backtest_query(&self.instrument, query, cache, jobs) {
                        Ok(data) => StrategyQueryResult::Ok { data },
                        Err(error) => StrategyQueryResult::Error { error },
                    };
                    write_frame_sync(
                        &mut self.input,
                        &StrategyHostRequest::QueryResult { id, result },
                    )
                    .map_err(io::Error::other)?;
                }
                StrategyHostReply::Ready { .. } => {
                    return Err(io::Error::other("Unexpected Ready during callback"));
                }
            }
        }
    }
}

impl BacktestStepHandler for TsBacktestStepHandler {
    fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
        BacktestStepOutput::default()
    }

    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        std::mem::take(&mut self.pending_startup_commands)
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
        self.observe_outcomes(&input.rejected_commands, &input.execution_events);
        if self.paused.load(Ordering::Acquire) {
            return BacktestStepOutput::default();
        }
        let mut all_commands = std::mem::take(&mut self.pending_startup_commands);

        // 0. Settle any in-flight historical trades from REAL risk + simulated matching outcomes
        //    (including outcomes observed during pause) BEFORE delivering new market events or
        //    unblocking `after`-dependent trades.
        match self.settle_completed_in_flight(Some(cache), None, input.ts_event_ns) {
            Ok((logs, cmds)) => {
                publish(&self.status_tx, &mut self.recent_logs, logs, |_| {});
                all_commands.extend(cmds);
            }
            Err(e) => {
                self.finished = true;
                let msg = e.to_string();
                self.status_tx.send_modify(|s| {
                    s.state = StrategyState::Faulted;
                    s.last_error = Some(bounded(&msg));
                });
                return BacktestStepOutput {
                    commands: all_commands,
                    faulted: Some(msg),
                };
            }
        }

        // 1. Deliver execution events (fills / position changes from Phase A) FIRST
        if self.execution_callbacks {
            for ev in input.execution_events {
                match self.run_callback_sync(
                    StrategyHostRequest::Execution {
                        execution: Box::new(ev),
                    },
                    Some(cache),
                    None,
                    input.ts_event_ns,
                ) {
                    Ok((logs, cmds)) => {
                        publish(&self.status_tx, &mut self.recent_logs, logs, |_| {});
                        all_commands.extend(cmds);
                    }
                    Err(e) => {
                        self.finished = true;
                        let msg = e.to_string();
                        self.status_tx.send_modify(|s| {
                            s.state = StrategyState::Faulted;
                            s.last_error = Some(bounded(&msg));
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
                StrategyHostRequest::BookDeltas { deltas },
                Some(cache),
                None,
                input.ts_event_ns,
            ) {
                Ok((logs, cmds)) => {
                    publish(&self.status_tx, &mut self.recent_logs, logs, |s| {
                        s.book_updates_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded(&msg));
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
            match self.run_callback_sync(
                StrategyHostRequest::Quote { quote },
                Some(cache),
                None,
                input.ts_event_ns,
            ) {
                Ok((logs, cmds)) => {
                    publish(&self.status_tx, &mut self.recent_logs, logs, |s| {
                        s.quotes_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded(&msg));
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

    fn on_finish_with_context(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
    ) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.pending_startup_commands.clear();
        self.observe_outcomes(&trailing_rejections, &trailing_exec_events);
        if let Ok((logs, _)) = self.settle_completed_in_flight(None, None, 0) {
            publish(&self.status_tx, &mut self.recent_logs, logs, |_| {});
        }
        if let Ok(logs) = self.fail_unsettled_on_finish() {
            publish(&self.status_tx, &mut self.recent_logs, logs, |_| {});
        }
        if self.execution_callbacks {
            for ev in trailing_exec_events {
                if let Ok((logs, _)) = self.run_callback_sync(
                    StrategyHostRequest::Execution {
                        execution: Box::new(ev),
                    },
                    None,
                    None,
                    0,
                ) {
                    publish(&self.status_tx, &mut self.recent_logs, logs, |_| {});
                }
            }
        }
        if let Ok((stop_logs, _)) =
            self.run_callback_sync(StrategyHostRequest::Stop, None, None, 0)
        {
            publish(&self.status_tx, &mut self.recent_logs, stop_logs, |_| {});
        }
        if let Ok((finish_logs, _)) =
            self.run_callback_sync(StrategyHostRequest::FinishStop, None, None, 0)
        {
            publish(&self.status_tx, &mut self.recent_logs, finish_logs, |_| {});
        }
        let _ = self.child.wait();
        self.status_tx.send_modify(|s| {
            if is_active(s.state) {
                s.state = StrategyState::Stopped;
            }
        });
    }
}

impl Drop for TsBacktestStepHandler {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn plan_backtest_trade(
    strategy_id: StrategyId,
    instrument: &InstrumentAny,
    trade: StrategyTrade,
    cache: Option<&Cache>,
    ts_event_ns: u64,
) -> Result<BufferedStrategyCommand, CommandError> {
    match &trade {
        StrategyTrade::Cancel { order_id } => {
            return Ok(BufferedStrategyCommand::CancelOrder {
                client_order_id: ClientOrderId::from(order_id.as_str()),
            });
        }
        StrategyTrade::CancelAll {} => {
            return Ok(BufferedStrategyCommand::CancelAllOrders {
                instrument_id: instrument.id(),
            });
        }
        StrategyTrade::Amend {
            order_id,
            price,
            amount,
        } => {
            let new_px = price
                .as_deref()
                .map(|s| s.parse::<Price>().map_err(|e| error("invalid_input", e.to_string())))
                .transpose()?;
            let new_qty = amount
                .as_deref()
                .map(|s| s.parse::<Quantity>().map_err(|e| error("invalid_input", e.to_string())))
                .transpose()?;
            return Ok(BufferedStrategyCommand::ModifyOrder {
                client_order_id: ClientOrderId::from(order_id.as_str()),
                quantity: new_qty,
                price: new_px,
                trigger_price: None,
            });
        }
        StrategyTrade::Batch { orders } => {
            let quote = cache.and_then(|c| c.quote(&instrument.id()).copied());
            let (avail_balance, open_pos, position_id) = cache
                .map(|c| {
                    let balance = c
                        .account_for_venue(&instrument.id().venue)
                        .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                        .map(|m| m.as_decimal());
                    let pos = c
                        .positions_open(None, Some(&instrument.id()), Some(&strategy_id), None, None)
                        .into_iter()
                        .find(|p| !p.quantity.is_zero())
                        .map(|p| {
                            let side = match p.side {
                                nautilus_model::enums::PositionSide::Short => OrderSide::Sell,
                                _ => OrderSide::Buy,
                            };
                            ((side, p.quantity.as_decimal().abs()), p.id)
                        });
                    match pos {
                        Some((qty, pid)) => (balance, Some(qty), Some(pid)),
                        None => (balance, None, None),
                    }
                })
                .unwrap_or((None, None, None));
            let planned = OrderPlanner::plan_batch(
                orders,
                &PlanContext {
                    trader_id: TraderId::from("TRADER-BT"),
                    strategy_id,
                    instrument,
                    quote,
                    mark_price: None,
                    available_quote_balance: avail_balance,
                    open_position_qty: open_pos,
                    ts_init: ts_event_ns.into(),
                },
            )?;
            let PlannedSubmission::List {
                orders,
                params,
                risk,
            } = planned
            else {
                return Err(error(
                    "internal",
                    "Batch planner produced unexpected single submission",
                ));
            };
            let pos_id = if orders.iter().all(Order::is_reduce_only) {
                position_id
            } else {
                None
            };
            return Ok(BufferedStrategyCommand::SubmitOrderList {
                orders,
                position_id: pos_id,
                params,
                risk,
            });
        }
        _ => {}
    }

    let (_, expression) = trade_expression(trade)?;
    let compiled = crate::command::compile_result(&expression)?.command;
    let quote = cache.and_then(|c| c.quote(&instrument.id()).copied());
    let (avail_balance, open_pos, position_id) = cache
        .map(|c| {
            let balance = c
                .account_for_venue(&instrument.id().venue)
                .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                .map(|m| m.as_decimal());
            let pos = c
                .positions_open(None, Some(&instrument.id()), Some(&strategy_id), None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero())
                .map(|p| {
                    let side = match p.side {
                        nautilus_model::enums::PositionSide::Short => OrderSide::Sell,
                        _ => OrderSide::Buy,
                    };
                    ((side, p.quantity.as_decimal().abs()), p.id)
                });
            match pos {
                Some((qty, pid)) => (balance, Some(qty), Some(pid)),
                None => (balance, None, None),
            }
        })
        .unwrap_or((None, None, None));

    let planned = OrderPlanner::plan(
        &compiled,
        &PlanContext {
            trader_id: TraderId::from("TRADER-BT"),
            strategy_id,
            instrument,
            quote,
            mark_price: None,
            available_quote_balance: avail_balance,
            open_position_qty: open_pos,
            ts_init: ts_event_ns.into(),
        },
    )?;

    match planned {
        PlannedSubmission::Single {
            order,
            params,
            risk,
        } => {
            let pos_id = order.is_reduce_only().then_some(position_id).flatten();
            Ok(BufferedStrategyCommand::SubmitOrder {
                order,
                position_id: pos_id,
                params,
                risk,
            })
        }
        PlannedSubmission::List {
            orders,
            params,
            risk,
        } => Ok(BufferedStrategyCommand::SubmitOrderList {
            orders,
            position_id: None,
            params,
            risk,
        }),
    }
}

fn answer_backtest_query(
    instrument: &InstrumentAny,
    query: StrategyQuery,
    cache: Option<&Cache>,
    _jobs: Option<&BacktestJobManager>,
) -> Result<Value, CommandError> {
    let selector = match &query {
        StrategyQuery::Quote { instrument }
        | StrategyQuery::Instrument { instrument }
        | StrategyQuery::Balance { instrument }
        | StrategyQuery::Positions { instrument }
        | StrategyQuery::Orders { instrument }
        | StrategyQuery::Order { instrument, .. }
        | StrategyQuery::History { instrument }
        | StrategyQuery::Fills { instrument, .. } => instrument.as_deref(),
        _ => None,
    };
    if let Some(selector) = selector {
        validate_historical_instrument(instrument, selector)?;
    }

    let mut data = match query {
        StrategyQuery::Instrument { .. } => serde_json::to_value(instrument_to_info(instrument)),
        StrategyQuery::Instruments { .. } => serde_json::to_value(InstrumentPage {
            page: 1,
            page_size: 50,
            total: 1,
            instruments: vec![instrument_to_info(instrument)],
        }),
        StrategyQuery::Quote { .. } => {
            let q = cache
                .and_then(|c| c.quote(&instrument.id()).copied())
                .ok_or_else(|| {
                    error(
                        "market_data_unavailable",
                        "No historical quote available yet",
                    )
                })?;
            serde_json::to_value(q)
        }
        StrategyQuery::Balance { .. } => {
            let account = cache
                .and_then(|c| c.account_for_venue(&instrument.id().venue))
                .ok_or_else(|| {
                    error(
                        "account_not_configured",
                        "Backtest account is not initialized yet",
                    )
                })?;
            let state = account.last_event().unwrap_or_else(|| {
                AccountState::new(
                    account.id(),
                    account.account_type(),
                    account.balances().values().copied().collect(),
                    vec![],
                    true,
                    nautilus_core::UUID4::new(),
                    0.into(),
                    0.into(),
                    account.base_currency(),
                )
            });
            serde_json::to_value(state)
        }
        StrategyQuery::Positions { .. } => {
            let positions: Vec<PositionStatusReport> = cache
                .map(|c| {
                    c.positions_open(None, Some(&instrument.id()), None, None, None)
                        .into_iter()
                        .map(|p| {
                            PositionStatusReport::new(
                                p.account_id,
                                p.instrument_id,
                                p.side,
                                p.quantity,
                                0.into(),
                                0.into(),
                                None,
                                Some(p.id),
                                Some(Decimal::try_from(p.avg_px_open).unwrap_or(Decimal::ZERO)),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
            serde_json::to_value(positions)
        }
        StrategyQuery::Orders { .. } => {
            let account_id = cache
                .and_then(|c| c.account_for_venue(&instrument.id().venue).map(|a| a.id()))
                .unwrap_or_else(|| nautilus_model::identifiers::AccountId::from("SIM-001"));
            let orders: Vec<OrderStatusReport> = cache
                .map(|c| {
                    c.orders_open(None, Some(&instrument.id()), None, None, None)
                        .into_iter()
                        .filter_map(|o| order_to_status_report(&o, account_id))
                        .collect()
                })
                .unwrap_or_default();
            serde_json::to_value(orders)
        }
        StrategyQuery::Order { id, .. } => {
            let account_id = cache
                .and_then(|c| c.account_for_venue(&instrument.id().venue).map(|a| a.id()))
                .unwrap_or_else(|| nautilus_model::identifiers::AccountId::from("SIM-001"));
            let found = cache.and_then(|c| {
                let cid = ClientOrderId::from(id.as_str());
                if let Some(o) = c.order(&cid) {
                    return order_to_status_report(&o, account_id);
                }
                let vid = VenueOrderId::from(id.as_str());
                c.orders(None, None, None, None, None)
                    .into_iter()
                    .find(|o| o.venue_order_id() == Some(vid))
                    .and_then(|o| order_to_status_report(&o, account_id))
            });
            serde_json::to_value(found)
        }
        StrategyQuery::History { .. } => {
            let account_id = cache
                .and_then(|c| c.account_for_venue(&instrument.id().venue).map(|a| a.id()))
                .unwrap_or_else(|| nautilus_model::identifiers::AccountId::from("SIM-001"));
            let orders: Vec<OrderStatusReport> = cache
                .map(|c| {
                    c.orders(None, Some(&instrument.id()), None, None, None)
                        .into_iter()
                        .filter_map(|o| order_to_status_report(&o, account_id))
                        .collect()
                })
                .unwrap_or_default();
            serde_json::to_value(orders)
        }
        StrategyQuery::Fills {
            from_ms, to_ms, ..
        } => {
            validate_query_range(from_ms, to_ms)?;
            let mut fills = Vec::new();
            if let Some(c) = cache {
                for order in c.orders(None, Some(&instrument.id()), None, None, None) {
                    for event in order.events() {
                        if let nautilus_model::events::OrderEventAny::Filled(f) = event {
                            let ms = f.ts_event.as_millis();
                            if from_ms.is_some_and(|s| ms < s) || to_ms.is_some_and(|e| ms > e) {
                                continue;
                            }
                            let comm = f
                                .commission
                                .unwrap_or_else(|| Money::new(0.0, f.currency));
                            fills.push(FillReport::new(
                                f.account_id,
                                f.instrument_id,
                                f.venue_order_id,
                                f.trade_id,
                                f.order_side,
                                f.last_qty,
                                f.last_px,
                                comm,
                                f.liquidity_side,
                                Some(f.client_order_id),
                                None,
                                f.ts_event,
                                f.ts_init,
                                None,
                            ));
                        }
                    }
                }
            }
            serde_json::to_value(fills)
        }
        StrategyQuery::Status => serde_json::to_value(RecoveryStatus {
            state: RecoveryState::Ready,
            pending_count: 0,
            native_unconfirmed_count: 0,
            account_configured: true,
            execution_connected: true,
            last_error: None,
        }),
        StrategyQuery::Pending => serde_json::to_value(PendingOrders {
            total: 0,
            orders: vec![],
        }),
        StrategyQuery::Risk => serde_json::to_value(velo_command::protocol::RiskStatus {
            paused: false,
            max_order_notional: None,
            max_market_exposure: None,
        }),
        _ => {
            return Err(error(
                "unsupported_query",
                "Query is unavailable during historical backtest/replay",
            ));
        }
    }
    .map_err(|e| error("strategy_query_serialization_failed", e.to_string()))?;

    normalize_strategy_data(&mut data, None);
    Ok(data)
}

async fn execute_strategy_query(
    backend: &SupervisorBackend,
    bound: &InstrumentAny,
    query: StrategyQuery,
) -> Result<Value, CommandError> {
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
        SupervisorBackend::Live { ctx, .. } => {
            ctx.execute_manual_command(&compiled, instrument.as_deref())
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

    let ser_err = |e: serde_json::Error| error("strategy_query_serialization_failed", e.to_string());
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
            }));
        }
        "pending" => {
            result.exchange = Some(ExchangeResult::PendingOrders(PendingOrders {
                total: 0,
                orders: vec![],
            }));
        }
        "risk" => {
            result.exchange = Some(ExchangeResult::RiskStatus(velo_command::protocol::RiskStatus {
                paused: false,
                max_order_notional: None,
                max_market_exposure: None,
            }));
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

fn offline_paper_fixture_default_quote(instrument_id: InstrumentId) -> nautilus_model::data::QuoteTick {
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

fn build_settled_backtest_trade_result(
    instrument: &InstrumentAny,
    trade: &InFlightBacktestTrade,
    cache: Option<&Cache>,
) -> io::Result<(StrategyTradeResult, bool)> {
    if let Some(err) = &trade.preflight_rejection {
        return Ok((StrategyTradeResult::Error { error: err.clone() }, false));
    }

    if trade.is_batch {
        let account_id = cache
            .and_then(|c| c.account_for_venue(&instrument.id().venue).map(|a| a.id()))
            .unwrap_or_else(|| nautilus_model::identifiers::AccountId::from("SIM-001"));
        let mut accepted = 0usize;
        let mut filled = 0usize;
        let mut canceled = 0usize;
        let mut denied = 0usize;
        let mut rejected = 0usize;
        let mut unknown = 0usize;
        let mut items = Vec::with_capacity(trade.tracked_orders.len());

        for planned in &trade.tracked_orders {
            let cid = planned.client_order_id();
            let cached_order = cache.and_then(|c| c.order(&cid));
            let live_order: &OrderAny = cached_order.as_deref().unwrap_or(planned);
            let outcome = match trade.outcomes.get(&cid) {
                Some(BacktestLegOutcome::Accepted) => {
                    match order_to_status_report(live_order, account_id) {
                        Some(report)
                            if matches!(
                                report.order_status,
                                OrderStatus::Canceled | OrderStatus::Expired
                            ) =>
                        {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(report)
                        }
                        Some(report) if report.order_status == OrderStatus::Filled => {
                            filled += 1;
                            OrderBatchOutcome::Filled(report)
                        }
                        Some(report) => {
                            accepted += 1;
                            OrderBatchOutcome::Accepted(report)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(error(
                                "order_outcome_unknown",
                                "Accepted order could not be converted to status report",
                            ))
                        }
                    }
                }
                Some(BacktestLegOutcome::Filled) => {
                    match order_to_status_report(live_order, account_id) {
                        Some(report) if report.order_status == OrderStatus::Filled => {
                            filled += 1;
                            OrderBatchOutcome::Filled(report)
                        }
                        Some(report)
                            if matches!(
                                report.order_status,
                                OrderStatus::Canceled | OrderStatus::Expired
                            ) =>
                        {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(report)
                        }
                        Some(report) => {
                            accepted += 1;
                            OrderBatchOutcome::Accepted(report)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(error(
                                "order_outcome_unknown",
                                "Filled order could not be converted to status report",
                            ))
                        }
                    }
                }
                Some(BacktestLegOutcome::Canceled) => {
                    match order_to_status_report(live_order, account_id) {
                        Some(report) => {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(report)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(error(
                                "order_outcome_unknown",
                                "Canceled order could not be converted to status report",
                            ))
                        }
                    }
                }
                Some(BacktestLegOutcome::Denied(reason)) => {
                    denied += 1;
                    OrderBatchOutcome::Denied(error("order_denied", reason.clone()))
                }
                Some(BacktestLegOutcome::Rejected(reason)) => {
                    rejected += 1;
                    OrderBatchOutcome::Rejected(error("order_rejected", reason.clone()))
                }
                None => {
                    unknown += 1;
                    OrderBatchOutcome::Unknown(error(
                        "order_outcome_unknown",
                        "Order did not reach a terminal or accepted outcome",
                    ))
                }
            };
            items.push(OrderBatchItem {
                client_order_id: cid.to_string(),
                outcome,
            });
        }

        let exchange = ExchangeResult::OrderBatch(OrderBatchResult {
            instrument: instrument.id(),
            accepted,
            filled,
            canceled,
            denied,
            rejected,
            unknown,
            orders: items,
        });
        let dependency_succeeded = confirmed_trade(&exchange);

        #[derive(serde::Serialize)]
        struct TradeResultPayload {
            simulated: bool,
            exchange: Option<ExchangeResult>,
            limit: Option<LimitResult>,
            market_estimate: Option<MarketEstimate>,
        }

        let mut data = serde_json::to_value(TradeResultPayload {
            simulated: true,
            exchange: Some(exchange),
            limit: None,
            market_estimate: None,
        })
        .map_err(io::Error::other)?;
        normalize_strategy_data(&mut data, None);
        return Ok((
            StrategyTradeResult::Ok {
                data,
                dependency_succeeded,
            },
            dependency_succeeded,
        ));
    }

    for planned in &trade.tracked_orders {
        let cid = planned.client_order_id();
        match trade.outcomes.get(&cid) {
            Some(BacktestLegOutcome::Denied(reason)) => {
                return Ok((
                    StrategyTradeResult::Error {
                        error: error("order_denied", reason.clone()),
                    },
                    false,
                ));
            }
            Some(BacktestLegOutcome::Rejected(reason)) => {
                return Ok((
                    StrategyTradeResult::Error {
                        error: error("order_rejected", reason.clone()),
                    },
                    false,
                ));
            }
            _ => {}
        }
    }

    Ok((
        StrategyTradeResult::Ok {
            data: json!({"simulated": true}),
            dependency_succeeded: true,
        },
        true,
    ))
}

async fn execute_strategy_trade(
    backend: &SupervisorBackend,
    strategy_id: StrategyId,
    bound: &InstrumentAny,
    trade: StrategyTrade,
    last_quote: Option<nautilus_model::data::QuoteTick>,
) -> Result<(Value, bool), CommandError> {
    if let StrategyTrade::Batch { orders } = trade {
        let (simulated, batch) = match backend {
            SupervisorBackend::Live {
                environment,
                ctx,
                execute_enabled,
            } => {
                if *environment != Environment::Paper && !*execute_enabled {
                    return Err(crate::command::unconfigured_account(*environment, "trade"));
                }
                let batch = ctx
                    .execute_strategy_batch(strategy_id, &orders, bound)
                    .await?;
                (*environment == Environment::Paper, batch)
            }
            SupervisorBackend::OfflinePaperFixture => {
                let quote = last_quote
                    .or_else(|| Some(offline_paper_fixture_default_quote(bound.id())));
                let planned = OrderPlanner::plan_batch(
                    &orders,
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
                let PlannedSubmission::List { orders, .. } = planned else {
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
                    OrderBatchResult {
                        instrument: bound.id(),
                        accepted,
                        filled: 0,
                        canceled: 0,
                        denied: 0,
                        rejected: 0,
                        unknown: 0,
                        orders: items,
                    },
                )
            }
            SupervisorBackend::Backtest { .. } => {
                return Err(error(
                    "unsupported_command",
                    "Use TsBacktestStepHandler for historical batch execution",
                ));
            }
            SupervisorBackend::OfflineUnavailable(env) => {
                return Err(crate::command::unconfigured_account(*env, "trade"));
            }
        };
        let exchange = ExchangeResult::OrderBatch(batch);
        // Never allow `simulated || ...` to mask partial/full batch rejections in Paper LiveNode!
        let dependency_succeeded = confirmed_trade(&exchange);

        #[derive(serde::Serialize)]
        struct TradeResultPayload {
            simulated: bool,
            exchange: Option<ExchangeResult>,
            limit: Option<LimitResult>,
            market_estimate: Option<MarketEstimate>,
        }

        let mut data = serde_json::to_value(TradeResultPayload {
            simulated,
            exchange: Some(exchange),
            limit: None,
            market_estimate: None,
        })
        .map_err(|e| error("strategy_trade_serialization_failed", e.to_string()))?;
        normalize_strategy_data(&mut data, None);
        return Ok((data, dependency_succeeded));
    }

    let (kind, expression) = trade_expression(trade)?;
    let compiled_result = crate::command::compile_result(&expression)?;
    if compiled_result.command.action.kind() != kind
        || compiled_result.command.condition.is_some()
        || !compiled_result.command.dependencies.is_empty()
        || compiled_result.command.edge
        || compiled_result.command.instrument.is_some()
    {
        return Err(error("invalid_argument", "Invalid strategy trade intent"));
    }

    let (simulated, result) = match backend {
        SupervisorBackend::OfflinePaperFixture => {
            let evaluated = crate::command::evaluate_compiled(
                compiled_result,
                Environment::Paper,
                bound,
                None,
            )?;
            (true, evaluated)
        }
        SupervisorBackend::Live {
            environment,
            ctx,
            execute_enabled,
        } => {
            if *environment != Environment::Paper && !*execute_enabled {
                return Err(crate::command::unconfigured_account(*environment, "trade"));
            }
            let res = ctx
                .execute_strategy_command(strategy_id, &compiled_result.command, bound)
                .await?;
            (*environment == Environment::Paper, res)
        }
        SupervisorBackend::Backtest { jobs, .. } => {
            let res = jobs
                .execute_command(&compiled_result.command, Some(bound.raw_symbol().as_str()))
                .await?;
            (true, res)
        }
        SupervisorBackend::OfflineUnavailable(env) => {
            return Err(crate::command::unconfigured_account(*env, "trade"));
        }
    };

    let dependency_succeeded = match result.exchange.as_ref() {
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
        exchange: result.exchange,
        limit: result.limit,
        market_estimate: result.market_estimate,
    })
    .map_err(|e| error("strategy_trade_serialization_failed", e.to_string()))?;
    normalize_strategy_data(&mut data, None);
    Ok((data, dependency_succeeded))
}

fn confirmed_trade(exchange: &ExchangeResult) -> bool {
    fn accepted(status: OrderStatus) -> bool {
        !matches!(
            status,
            OrderStatus::Denied | OrderStatus::Rejected | OrderStatus::Voided
        )
    }
    match exchange {
        ExchangeResult::Order(order) => accepted(order.order_status),
        ExchangeResult::OrderBatch(batch) => {
            batch.denied == 0
                && batch.rejected == 0
                && batch.unknown == 0
                && batch.canceled == 0
                && batch.orders.iter().all(|item| match &item.outcome {
                    OrderBatchOutcome::Accepted(o) => accepted(o.order_status),
                    OrderBatchOutcome::Filled(o) => o.order_status == OrderStatus::Filled,
                    OrderBatchOutcome::Canceled(_)
                    | OrderBatchOutcome::Denied(_)
                    | OrderBatchOutcome::Rejected(_)
                    | OrderBatchOutcome::Unknown(_) => false,
                })
        }
        ExchangeResult::Orders(orders) => orders.iter().all(|o| accepted(o.order_status)),
        ExchangeResult::CancelBatch(batch) => {
            batch.rejected == 0 && batch.unknown == 0 && batch.not_sent == 0
        }
        ExchangeResult::Scale(scale) => scale.orders.iter().all(|leg| {
            matches!(&leg.outcome, ScaleOrderOutcome::Accepted(o) if accepted(o.order_status))
        }),
        ExchangeResult::Protection(legs) => legs.iter().all(|leg| {
            leg.error.is_none() && leg.order.as_ref().is_some_and(|o| accepted(o.order_status))
        }),
        ExchangeResult::ProtectedEntry(entry) => {
            entry.entry_error.is_none()
                && entry
                    .entry
                    .as_ref()
                    .is_some_and(|o| accepted(o.order_status))
                && entry.legs.iter().all(|leg| {
                    matches!(
                        leg.state,
                        AttachedProtectionState::WaitingForFill
                            | AttachedProtectionState::Working
                            | AttachedProtectionState::Finished
                    ) && leg.error.is_none()
                })
        }
        ExchangeResult::CloseBatch(batch) => {
            batch.omitted == 0 && batch.items.iter().all(|item| !item.outcome.is_incomplete())
        }
        _ => true,
    }
}

fn trade_expression(trade: StrategyTrade) -> Result<(ActionKind, String), CommandError> {
    let side_text = |side| match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    };
    let (kind, mut expression, reduce_only) = match trade {
        StrategyTrade::Market {
            side,
            amount,
            slippage_bps,
            sl,
            tp,
            reduce_only,
        } => {
            let mut expression = format!("market {} {}", side_text(side), trade_number(&amount)?);
            let slippage = slippage_bps.map(|bps| format!("{bps}bps"));
            append_trade_options(
                &mut expression,
                &[
                    ("slippage", slippage.as_deref()),
                    ("sl", sl.as_deref()),
                    ("tp", tp.as_deref()),
                ],
            )?;
            (ActionKind::Market, expression, reduce_only)
        }
        StrategyTrade::Limit {
            side,
            amount,
            price,
            tif,
            sl,
            tp,
            reduce_only,
        } => {
            let mut expression = format!(
                "limit {} {} at {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&price)?
            );
            if let Some(tif) = tif {
                expression.push_str(" tif ");
                expression.push_str(tif.as_str());
            }
            append_trade_options(
                &mut expression,
                &[("sl", sl.as_deref()), ("tp", tp.as_deref())],
            )?;
            (ActionKind::Limit, expression, reduce_only)
        }
        StrategyTrade::Stop {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
        } => {
            let mut expression = format!("stop {}", side_text(side));
            append_trade_options(
                &mut expression,
                &[
                    ("", amount.as_deref()),
                    ("at", Some(&trigger)),
                    ("limit", limit_price.as_deref()),
                ],
            )?;
            (ActionKind::Stop, expression, reduce_only)
        }
        StrategyTrade::Take {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
        } => {
            let mut expression = format!(
                "take {} {} at {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&trigger)?
            );
            append_trade_options(&mut expression, &[("limit", limit_price.as_deref())])?;
            (ActionKind::Take, expression, reduce_only)
        }
        StrategyTrade::Scale {
            side,
            amount,
            slices,
            from,
            to,
            cubic,
            reduce_only,
        } => {
            let mut expression = format!(
                "scale {} {} into {slices} from {} to {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&from)?,
                trade_number(&to)?
            );
            append_trade_options(&mut expression, &[("cubic", cubic.as_deref())])?;
            (ActionKind::Scale, expression, reduce_only)
        }
        StrategyTrade::Twap {
            side,
            amount,
            minutes,
            randomize,
            reduce_only,
        } => {
            let mut expression = format!(
                "twap {} {} over {minutes}",
                side_text(side),
                trade_number(&amount)?
            );
            if randomize {
                expression.push_str(" randomize");
            }
            (ActionKind::Twap, expression, reduce_only)
        }
        StrategyTrade::Trailing {
            side,
            amount,
            distance,
            activation_price,
            reduce_only,
        } => {
            let mut expression = format!(
                "trailing {} {} by {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&distance)?
            );
            append_trade_options(
                &mut expression,
                &[("activate", activation_price.as_deref())],
            )?;
            (ActionKind::Trailing, expression, reduce_only)
        }
        StrategyTrade::Cancel { order_id } => {
            validate_order_id(&order_id)?;
            (ActionKind::Cancel, format!("cancel {order_id}"), false)
        }
        StrategyTrade::Amend {
            order_id,
            price,
            amount,
        } => {
            validate_order_id(&order_id)?;
            let mut expression = format!("amend {order_id}");
            append_trade_options(
                &mut expression,
                &[("at", price.as_deref()), ("size", amount.as_deref())],
            )?;
            (ActionKind::Amend, expression, false)
        }
        StrategyTrade::CancelAll {} => (ActionKind::Cancel, "cancel all".to_owned(), false),
        StrategyTrade::CancelTwap { twap_id } => {
            if twap_id.len() > 20
                || !twap_id.bytes().all(|b| b.is_ascii_digit())
                || !twap_id.parse::<u64>().is_ok_and(|id| id > 0)
            {
                return Err(error("invalid_argument", "Expected a positive TWAP ID"));
            }
            (ActionKind::Cancel, format!("cancel twap {twap_id}"), false)
        }
        StrategyTrade::Close { amount } => {
            let mut expression = "close".to_owned();
            append_trade_options(&mut expression, &[("", amount.as_deref())])?;
            (ActionKind::Close, expression, false)
        }
        StrategyTrade::Protect { amount, sl, tp } => {
            let mut expression = "protect".to_owned();
            append_trade_options(
                &mut expression,
                &[
                    ("", amount.as_deref()),
                    ("sl", Some(&sl)),
                    ("tp", Some(&tp)),
                ],
            )?;
            (ActionKind::Protect, expression, false)
        }
        StrategyTrade::Batch { .. } => {
            return Err(error(
                "internal",
                "Batch trades are planned directly without DSL text round-tripping",
            ));
        }
    };
    if reduce_only {
        expression.push_str(" reduce");
    }
    Ok((kind, expression))
}

fn append_trade_options(
    expression: &mut String,
    options: &[(&str, Option<&str>)],
) -> Result<(), CommandError> {
    for &(name, value) in options {
        if let Some(value) = value {
            expression.push(' ');
            if !name.is_empty() {
                expression.push_str(name);
                expression.push(' ');
            }
            expression.push_str(trade_number(value)?);
        }
    }
    Ok(())
}

fn trade_number(value: &str) -> Result<&str, CommandError> {
    let decimal = value
        .strip_suffix(['$', '%'])
        .or_else(|| value.strip_suffix("bps"))
        .unwrap_or(value);
    if value.len() > 40
        || !decimal.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        || Decimal::from_str_exact(decimal).is_err()
    {
        return Err(error(
            "invalid_argument",
            "Expected a single decimal trade argument",
        ));
    }
    Ok(value)
}

fn validate_order_id(id: &str) -> Result<(), CommandError> {
    if id.is_empty() || id.len() > 64 {
        return Err(error(
            "invalid_argument",
            "Expected a valid venue or client order ID",
        ));
    }
    Ok(())
}

fn validate_query_range(start_ms: Option<u64>, end_ms: Option<u64>) -> Result<(), CommandError> {
    let message = match (start_ms, end_ms) {
        (Some(0), _) | (_, Some(0)) => "Expected a positive Unix timestamp in milliseconds",
        (None, Some(_)) => "Specify from_ms before to_ms",
        (Some(start), Some(end)) if start > end => {
            "The end timestamp must be at or after the start timestamp"
        }
        _ => return Ok(()),
    };
    Err(error("invalid_argument", message))
}

fn normalize_strategy_data(value: &mut Value, field: Option<&str>) {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    match value {
        Value::Array(items) => {
            for item in items {
                normalize_strategy_data(item, None);
            }
        }
        Value::Object(fields) => {
            for (field, value) in fields {
                normalize_strategy_data(value, Some(field));
            }
        }
        Value::Number(number)
            if matches!(
                field,
                Some(
                    "ts_event"
                        | "ts_init"
                        | "ts_last"
                        | "ts_accepted"
                        | "ts_triggered"
                        | "expire_time"
                        | "oid"
                        | "twap_id"
                        | "order_id"
                )
            ) || number
                .as_u64()
                .is_some_and(|v| v > MAX_SAFE_INTEGER)
                || number
                    .as_i64()
                    .is_some_and(|v| v.unsigned_abs() > MAX_SAFE_INTEGER) =>
        {
            *value = Value::String(number.to_string());
        }
        _ => {}
    }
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
        .ok_or_else(|| error("strategy_not_found", format!("No strategy run matches {target}")))
}

async fn send_control(
    commands: mpsc::Sender<Control>,
    action: ControlAction,
) -> Result<StrategyStatus, CommandError> {
    let (reply, completion) = oneshot::channel();
    commands.try_send(Control { action, reply }).map_err(|_| {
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
    if let Some(explicit) = env::var_os("VELO_STRATEGY_HOST") {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return Ok(path);
        }
    }
    let path = daemon.with_file_name(format!("ts-strategy-host{}", env::consts::EXE_SUFFIX));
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
            "Expected {}. Run 'cargo build --locked -p ts-strategy-host' with the same target directory and profile as velod.",
            path.display()
        ),
    ))
}

struct StagedStrategy {
    source: NamedTempFile,
    indicators: Option<TempDir>,
}

fn resolve_start_workdir(workdir: &Path) -> Result<PathBuf, CommandError> {
    if !workdir.is_absolute() {
        return Err(error(
            "invalid_workdir",
            "Expected an absolute workspace path",
        ));
    }
    resolve_workdir(workdir).map_err(|failure| {
        error(
            "invalid_workdir",
            format!("Could not open workspace {}: {failure}", workdir.display()),
        )
    })
}

fn stage_source(name: &str, workdir: Option<&Path>) -> io::Result<(StagedStrategy, String)> {
    let directory = match workdir {
        Some(workdir) => workspace_subdirectory(workdir, "strategies")?,
        None => default_strategy_directory().canonicalize()?,
    };
    let path = directory.join(format!("{name}.ts")).canonicalize()?;
    if !path.starts_with(&directory) || !path.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Strategy source must be a local file inside the strategy directory",
        ));
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_SOURCE_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_SOURCE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Strategy source exceeds 256 KiB",
        ));
    }
    let mut source = tempfile::Builder::new()
        .prefix("velo-strategy-")
        .suffix(".ts")
        .tempfile()?;
    source.write_all(&bytes)?;
    source.flush()?;
    let modules = indicator_registry::available_modules(workdir)?;
    let indicators = if modules.is_empty() {
        None
    } else {
        let snapshot = tempfile::Builder::new()
            .prefix("velo-indicators-")
            .tempdir()?;
        for (name, path) in modules {
            let module = indicator_registry::read_module(&path)?;
            fs::write(snapshot.path().join(format!("{name}.ts")), module)?;
        }
        Some(snapshot)
    };
    let staged = StagedStrategy { source, indicators };
    Ok((staged, format!("{:x}", Sha256::digest(bytes))))
}

fn stop_outcome(
    reply: Option<ControlReply>,
    result: io::Result<()>,
) -> io::Result<Option<ControlReply>> {
    if let Err(failure) = result {
        if let Some(reply) = reply {
            let _ = reply.send(Err(error(
                "strategy_stop_failed",
                bounded(&failure.to_string()),
            )));
        }
        return Err(failure);
    }
    Ok(reply)
}

fn publish(
    status: &watch::Sender<StrategyStatus>,
    recent: &mut VecDeque<String>,
    logs: Vec<String>,
    update: impl FnOnce(&mut StrategyStatus),
) {
    for message in logs {
        if recent.len() == MAX_LOGS {
            recent.pop_front();
        }
        recent.push_back(bounded(&message));
    }
    status.send_modify(|current| {
        current.recent_logs = recent.iter().cloned().collect();
        update(current);
    });
}

fn bounded(message: &str) -> String {
    message
        .chars()
        .filter(|ch| !ch.is_control())
        .take(MAX_MESSAGE_CHARS)
        .collect()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_trade_outcome_history_evicts_oldest_while_preserving_active_deps() {
        let mut history = BoundedTradeOutcomeHistory::new(4);
        let mut pinned = HashSet::new();
        pinned.insert(1); // Trade 1 is still referenced by an active `after` dependency

        for id in 1..=100 {
            history.insert(id, id % 2 == 1, &pinned);
            assert!(
                history.len() <= 4,
                "history grew past bound at id {id}: len={}",
                history.len()
            );
        }

        // Pinned active dependency (1) MUST survive eviction, and newest entries (98..=100) remain.
        assert_eq!(history.get(1), Some(true));
        assert_eq!(history.get(98), Some(false));
        assert_eq!(history.get(99), Some(true));
        assert_eq!(history.get(100), Some(false));
        // Unpinned old entries were evicted.
        assert_eq!(history.get(2), None);
        assert_eq!(history.get(50), None);

        // Once trade 1 is no longer pinned, subsequent inserts evict it cleanly.
        pinned.clear();
        for id in 101..=110 {
            history.insert(id, true, &pinned);
        }
        assert_eq!(history.len(), 4);
        assert_eq!(history.get(1), None);
    }
}
