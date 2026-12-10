use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    env,
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Weak},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use engine_dylib::hyperliquid::{
    HyperliquidBarInterval, HyperliquidEnvironment, OrderGate, OrderGateState, OrderGuard,
    TestnetMarketCatalog, candle_bar_type,
};
use futures_util::{StreamExt, future::join_all, stream::FuturesUnordered};
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    events::OrderDenied,
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
};
use sha2::{Digest, Sha256};
use tempfile::{NamedTempFile, TempDir};
use tokio::{
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};
use velo_command::{
    dsl::StrategyCommand,
    indicator_registry,
    ipc::{FrameError, read_frame, write_frame},
    protocol::{CommandError, Environment},
    strategy::{
        STRATEGY_PENDING_TRADES_ENV, STRATEGY_STOP_TIMEOUT, StrategyExecutionEvent,
        StrategyHostReply, StrategyHostRequest, StrategyIndicatorSubscriptions,
        StrategyMarketCallbacks, StrategyQueryResult, StrategyState, StrategyStatus, StrategyTrade,
        StrategyTradeResult,
    },
    strategy_workspace::{
        default_strategy_directory, resolve_workdir, valid_strategy_name, workspace_subdirectory,
    },
};

use crate::{
    live::{is_order_denial, order_denial},
    local::StrategyQueries,
    market_data::{StrategyFeeds, StrategyMarketEvent, StrategyMarketSource},
    replay::ReplayJobs,
};

pub(crate) mod market_transport;
use market_transport::{ActiveMarket, LiveMarketRelay, MarketTransport};

#[cfg(test)]
pub(crate) mod latency_probe;

const MAX_SOURCE_BYTES: u64 = 256 * 1024;
const HOST_START_TIMEOUT: Duration = Duration::from_secs(4);
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);
const QUERY_BUDGET: Duration = Duration::from_secs(5);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(15);
// Leave time in the control deadline for the callback already in progress.
const STOP_CLEANUP_TIMEOUT: Duration = Duration::from_secs(23);
const FIXTURE_INTERVAL: Duration = Duration::from_millis(500);
const MAX_LOGS: usize = 16;
const MAX_MESSAGE_CHARS: usize = 256;
const MAX_FINISHED_RUNS: usize = 32;

pub(crate) struct StrategyManager {
    markets: Option<StrategyMarkets>,
    queries: StrategyQueries,
    runs: Arc<Mutex<RunRegistry>>,
    replay: Option<Arc<ReplayJobs>>,
}

#[derive(Default)]
struct RunRegistry {
    entries: VecDeque<ManagedRun>,
    stopped: VecDeque<StoppedRun>,
    finished: VecDeque<u128>,
    market_relays: HashMap<InstrumentId, Weak<LiveMarketRelay>>,
    last_started: u128,
    closing: bool,
}

impl RunRegistry {
    fn record_stop(&mut self, started: u128, status: &StrategyStatus, replay: bool) {
        let Some(index) = self.entries.iter().position(|run| run.started == started) else {
            return;
        };
        let run = self.entries.remove(index).expect("Found the stopped run");
        self.stopped.push_back(StoppedRun {
            started,
            run_id: status.run_id.clone(),
            name: status.name.clone(),
            instrument_id: status.instrument_id,
            candle_interval: run.candle_interval,
            workdir: run.workdir,
            replay_status: replay.then(|| status.clone()),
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
    candle_interval: Option<HyperliquidBarInterval>,
    workdir: Option<PathBuf>,
    replay_status: Option<StrategyStatus>,
}

enum StrategyMarkets {
    Paper,
    Live {
        btc_events: Arc<StrategyMarketSource>,
        catalog: Arc<TestnetMarketCatalog>,
        feeds: Arc<StrategyFeeds>,
    },
}

pub(crate) enum MarketSource {
    Fixture,
    Replay {
        events: Arc<StrategyMarketSource>,
        instrument: Arc<InstrumentAny>,
    },
    Live {
        events: Arc<StrategyMarketSource>,
        instrument: Arc<InstrumentAny>,
    },
    Selected {
        network: HyperliquidEnvironment,
        instrument: Arc<InstrumentAny>,
        feeds: Arc<StrategyFeeds>,
    },
}

struct ManagedRun {
    started: u128,
    candle_interval: Option<HyperliquidBarInterval>,
    workdir: Option<PathBuf>,
    status: watch::Receiver<StrategyStatus>,
    commands: mpsc::Sender<Control>,
    shutdown: oneshot::Sender<()>,
    supervisor: JoinHandle<()>,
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

impl StrategyManager {
    pub(crate) fn new(
        environment: Environment,
        strategy_events: Option<Arc<StrategyMarketSource>>,
        catalog: Option<Arc<TestnetMarketCatalog>>,
        queries: StrategyQueries,
        replay: Option<Arc<ReplayJobs>>,
    ) -> Self {
        Self {
            markets: match environment {
                Environment::Paper => Some(StrategyMarkets::Paper),
                Environment::Replay | Environment::Backtest => None,
                Environment::Testnet | Environment::Mainnet => {
                    strategy_events.zip(catalog).map(|(btc_events, catalog)| {
                        StrategyMarkets::Live {
                            btc_events,
                            catalog,
                            feeds: queries.market_feeds(),
                        }
                    })
                }
            },
            queries,
            runs: Arc::new(Mutex::new(RunRegistry::default())),
            replay,
        }
    }

    pub(crate) async fn shutdown(&self) {
        let entries = {
            let mut runs = self.runs.lock().await;
            runs.closing = true;
            std::mem::take(&mut runs.entries)
        };
        let mut supervisors = entries
            .into_iter()
            .map(|run| {
                let _ = run.shutdown.send(());
                run.supervisor
            })
            .collect::<Vec<_>>();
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

    pub(crate) async fn handle(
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
                        let status = run.replay_status.as_ref()?;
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
                            run.candle_interval,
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
                                run.candle_interval,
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
            let previous_instrument = instrument.map(|id| id.to_string());
            let instrument = explicit_instrument
                .or(previous_instrument.as_deref())
                .ok_or_else(|| {
                    error(
                        "instrument_required",
                        format!(
                            "Strategy run {target} has no recorded instrument. Add 'for <symbol>'."
                        ),
                    )
                })?;
            let interval = candle_interval.or(previous_interval
                .as_ref()
                .map(HyperliquidBarInterval::as_str));
            return self
                .start(&name, instrument, interval, previous_workdir)
                .await;
        }

        if looks_like_run_id(target) {
            return Err(error(
                "strategy_not_found",
                format!(
                    "Run ID {target} is unavailable in this velod. Run 'strat status' to see available runs."
                ),
            ));
        }
        let instrument = explicit_instrument.or(session_instrument).ok_or_else(|| {
            error(
                "instrument_required",
                "Add 'for <symbol>' to 'strat start', or select an instrument with 'use <symbol>'.",
            )
        })?;
        self.start(
            target,
            instrument,
            candle_interval,
            workdir.map(Path::to_path_buf),
        )
        .await
    }

    fn market_source(&self, selector: &str) -> Result<(InstrumentId, MarketSource), CommandError> {
        match &self.markets {
            None => Err(error(
                "strategy_market_data_unavailable",
                "Restart velod without --offline to run a strategy on this network",
            )),
            Some(StrategyMarkets::Paper) => {
                let market = crate::command::instrument()?;
                if market.raw_symbol().as_str().eq_ignore_ascii_case(selector)
                    || market.symbol().as_str().eq_ignore_ascii_case(selector)
                    || market.id().to_string().eq_ignore_ascii_case(selector)
                {
                    Ok((market.id(), MarketSource::Fixture))
                } else {
                    Err(error(
                        "unknown_instrument",
                        format!(
                            "Instrument {selector} is unavailable in paper mode. Run 'query instruments' to list symbols."
                        ),
                    ))
                }
            }
            Some(StrategyMarkets::Live {
                btc_events,
                catalog,
                feeds,
            }) => {
                let market = catalog
                    .resolve(selector)
                    .map_err(|failure| error("unknown_instrument", failure.to_string()))?;
                if !matches!(
                    market,
                    InstrumentAny::CryptoPerpetual(_) | InstrumentAny::CurrencyPair(_)
                ) {
                    return Err(error(
                        "unsupported_market_command",
                        "Strategies require a perpetual or spot market",
                    ));
                }
                let id = market.id();
                let source = if id == InstrumentId::from("BTC-USD-PERP.HYPERLIQUID") {
                    MarketSource::Live {
                        events: Arc::clone(btc_events),
                        instrument: Arc::new(market.clone()),
                    }
                } else {
                    MarketSource::Selected {
                        network: catalog.network(),
                        instrument: Arc::new(market.clone()),
                        feeds: Arc::clone(feeds),
                    }
                };
                Ok((id, source))
            }
        }
    }

    async fn start(
        &self,
        target: &str,
        selector: &str,
        candle_interval: Option<&str>,
        workdir: Option<PathBuf>,
    ) -> Result<StrategyStatus, CommandError> {
        let replay = self
            .replay
            .as_ref()
            .map(|replay| {
                let binding = replay.strategy_binding().ok_or_else(|| {
                    error(
                        "replay_not_running",
                        "Start a replay job before starting a strategy",
                    )
                })?;
                let market = &binding.instrument;
                if !market.raw_symbol().as_str().eq_ignore_ascii_case(selector)
                    && !market.symbol().as_str().eq_ignore_ascii_case(selector)
                    && !market.id().to_string().eq_ignore_ascii_case(selector)
                {
                    return Err(error(
                        "unknown_instrument",
                        "Replay strategies use the BTC perpetual",
                    ));
                }
                if candle_interval.is_some() {
                    return Err(error(
                        "unsupported_replay_market",
                        "Replay has no candle input",
                    ));
                }
                Ok(binding)
            })
            .transpose()?;
        let (instrument_id, market_source) = match &replay {
            Some(binding) => (binding.instrument.id(), None),
            None => {
                let (id, source) = self.market_source(selector)?;
                (id, Some(source))
            }
        };
        let candle_interval = candle_interval
            .map(str::parse::<HyperliquidBarInterval>)
            .transpose()
            .map_err(|failure| error("invalid_candle_interval", failure.to_string()))?;
        let bar_type = candle_interval.map(|interval| candle_bar_type(instrument_id, interval));
        let name = target.strip_suffix(".ts").unwrap_or(target);
        if !valid_strategy_name(name) {
            return Err(error(
                "invalid_strategy_name",
                "Enter a strategy name from the local strategy directory",
            ));
        }
        let strategy_name = name.to_owned();
        let (source, hash, workdir) = tokio::task::spawn_blocking(move || {
            let workdir = workdir.as_deref().map(resolve_start_workdir).transpose()?;
            let (source, hash) =
                stage_source(&strategy_name, workdir.as_deref()).map_err(|failure| {
                    error(
                        "strategy_load_failed",
                        format!("Could not load {strategy_name}.ts: {failure}"),
                    )
                })?;
            Ok::<_, CommandError>((source, hash, workdir))
        })
        .await
        .map_err(|failure| error("strategy_load_failed", failure.to_string()))??;
        let mut runs = self.runs.lock().await;
        if runs.closing {
            return Err(error(
                "strategy_control_unavailable",
                "The service is shutting down",
            ));
        }
        let daemon = env::current_exe()
            .map_err(|failure| error("strategy_host_unavailable", failure.to_string()))?;
        let host = strategy_host_executable(&daemon)?;
        let started = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|failure| error("strategy_clock_failed", failure.to_string()))?
            .as_nanos();
        // Starts accepted in the same clock tick must still have distinct IDs.
        runs.last_started = started.max(runs.last_started.saturating_add(1));
        let started = runs.last_started;
        let initial = StrategyStatus {
            name: name.to_owned(),
            instrument_id: Some(instrument_id),
            run_id: format!("{}-{started}", std::process::id()),
            version: hash,
            state: StrategyState::Starting,
            quotes_processed: 0,
            trades_processed: 0,
            book_updates_processed: 0,
            bars_processed: 0,
            candle_interval: candle_interval.map(|interval| interval.as_str().into()),
            recent_logs: Vec::new(),
            last_error: None,
        };
        let market = match market_source {
            Some(source) => {
                MarketTransport::create(instrument_id, source, bar_type, &mut runs.market_relays)
                    .map_err(|failure| {
                        error("strategy_market_transport_failed", failure.to_string())
                    })?
            }
            None => MarketTransport::replay(Arc::clone(
                &replay.as_ref().expect("replay binding").callbacks,
            )),
        };
        let (status, observed) = watch::channel(initial.clone());
        let (commands, receiver) = mpsc::channel(8);
        let (shutdown, stopping) = oneshot::channel();
        let queries = match replay {
            Some(binding) => self.queries.clone().with_replay(binding),
            None => self.queries.clone(),
        };
        let registry = Arc::downgrade(&self.runs);
        let replay_run = self.replay.is_some();
        let supervisor = tokio::spawn(async move {
            let outcome = supervise(
                host,
                source,
                instrument_id,
                market,
                queries,
                &status,
                receiver,
                stopping,
            )
            .await;
            finish_run(registry, started, status, outcome, replay_run).await;
        });
        runs.entries.push_front(ManagedRun {
            started,
            candle_interval,
            workdir,
            status: observed,
            commands,
            shutdown,
            supervisor,
        });
        Ok(initial)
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
                            "Strategy run {} is {}. This control does not apply to its current state.",
                            status.run_id,
                            status.state.as_str()
                        ),
                    ));
                }
                vec![(status.run_id.clone(), run.commands.clone())]
            }
        };
        let total = targets.len();
        let results = join_all(
            targets
                .into_iter()
                .map(|(id, commands)| async move { (id, send_control(commands, action).await) }),
        )
        .await;
        let mut confirmed = Vec::with_capacity(total);
        let mut first_failure = None;
        for (id, result) in results {
            match result {
                Ok(status) => confirmed.push(status),
                Err(failure) => {
                    first_failure.get_or_insert((id, failure));
                }
            }
        }
        if let Some((id, failure)) = first_failure {
            if target != "*" {
                return Err(failure);
            }
            return Err(error(
                "strategy_control_incomplete",
                format!(
                    "Confirmed {} of {total} strategy controls. Run {id}: {}. Check 'strat status'.",
                    confirmed.len(),
                    bounded(&failure.message)
                ),
            ));
        }
        Ok(summarize_runs(confirmed))
    }
}

async fn finish_run(
    registry: Weak<Mutex<RunRegistry>>,
    started: u128,
    status: watch::Sender<StrategyStatus>,
    outcome: io::Result<Option<ControlReply>>,
    replay: bool,
) {
    match outcome {
        Ok(reply) => {
            let mut stopped = status.borrow().clone();
            stopped.state = StrategyState::Stopped;
            if let Some(registry) = registry.upgrade() {
                registry.lock().await.record_stop(started, &stopped, replay);
            }
            if let Some(reply) = reply {
                let _ = reply.send(Ok(stopped));
            }
        }
        Err(failure) => {
            status.send_modify(|current| {
                current.last_error = Some(bounded(&failure.to_string()));
                current.state = StrategyState::Faulted;
            });
            if let Some(registry) = registry.upgrade() {
                let mut runs = registry.lock().await;
                if runs.entries.iter().any(|run| run.started == started) {
                    runs.record_finish(started);
                }
            }
        }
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
    // Generated Run IDs pair a decimal PID with a current Unix nanosecond timestamp.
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

struct Host {
    child: Child,
    input: ChildStdin,
    output: ChildStdout,
    instrument_id: InstrumentId,
    queries: StrategyQueries,
    last_trade_id: u32,
    outstanding_trades: HashSet<u32>,
    pending_trades: VecDeque<QueuedTrade>,
    market_gate: Option<OrderGate>,
    execution_callbacks: bool,
}

type TradeIntent = Result<(StrategyTrade, Option<OrderGuard>), CommandError>;

struct QueuedTrade {
    id: u32,
    after: Option<u32>,
    trade: TradeIntent,
    #[cfg(test)]
    received_at: Option<std::time::Instant>,
}

type TradeTasks = FuturesUnordered<JoinHandle<(u32, StrategyTradeResult)>>;

impl Host {
    fn start(
        executable: &Path,
        source: &StagedStrategy,
        instrument_id: InstrumentId,
        queries: StrategyQueries,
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
                queries.pending_trade_limit().to_string(),
            )
            .kill_on_drop(true);
        if let Some(indicators) = &source.indicators {
            command.arg("--indicators").arg(indicators.path());
        }
        // Keep the platform's DLL lookup available without inheriting wallet variables.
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
            instrument_id,
            queries,
            last_trade_id: 0,
            outstanding_trades: HashSet::new(),
            pending_trades: VecDeque::new(),
            market_gate: None,
            execution_callbacks: false,
        })
    }

    async fn ready(
        &mut self,
    ) -> io::Result<(
        StrategyMarketCallbacks,
        StrategyIndicatorSubscriptions,
        bool,
    )> {
        match timeout(HOST_START_TIMEOUT, self.read())
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "Strategy host startup timed out")
            })?? {
            StrategyHostReply::Ready {
                callbacks,
                indicators,
                execution_callbacks,
            } => Ok((callbacks, indicators, execution_callbacks)),
            StrategyHostReply::Failed { message } => Err(io::Error::other(message)),
            _ => Err(io::Error::other("Host did not send its ready frame")),
        }
    }

    async fn read(&mut self) -> io::Result<StrategyHostReply> {
        if let Some(reply) = read_frame(&mut self.output)
            .await
            .map_err(io::Error::other)?
        {
            return Ok(reply);
        }
        let message = self.child.try_wait()?.map_or_else(
            || "Strategy host disconnected".to_owned(),
            |exit| format!("Strategy host disconnected ({exit})"),
        );
        Err(io::Error::new(io::ErrorKind::UnexpectedEof, message))
    }

    async fn callback(&mut self, request: StrategyHostRequest) -> io::Result<Vec<String>> {
        let accepts_trade = matches!(
            request,
            StrategyHostRequest::Start { .. }
                | StrategyHostRequest::Quote { .. }
                | StrategyHostRequest::TradeTick { .. }
                | StrategyHostRequest::BookDeltas { .. }
                | StrategyHostRequest::Bar { .. }
                | StrategyHostRequest::Execution { .. }
        );
        let accepts_cancel = matches!(request, StrategyHostRequest::Stop);
        let mut deadline = Instant::now() + CALLBACK_TIMEOUT;
        let mut query_budget = QUERY_BUDGET;
        #[cfg(test)]
        let quote_started = if let StrategyHostRequest::Quote { quote } = &request {
            latency_probe::quote_dequeued(quote.ts_event.as_u64());
            latency_probe::now()
        } else {
            None
        };
        timeout_at(deadline, self.send_callback(request))
            .await
            .map_err(callback_timed_out)??;
        loop {
            match timeout_at(deadline, self.read())
                .await
                .map_err(callback_timed_out)??
            {
                StrategyHostReply::Completed { logs } => {
                    #[cfg(test)]
                    if let Some(started) = quote_started {
                        latency_probe::record("quote_callback", started.elapsed());
                    }
                    return Ok(logs);
                }
                StrategyHostReply::Failed { message } => return Err(io::Error::other(message)),
                StrategyHostReply::Trade { id, trade, after } => {
                    #[cfg(test)]
                    let received_at = latency_probe::now();
                    if !(accepts_trade
                        || accepts_cancel && matches!(&trade, StrategyTrade::Cancel { .. }))
                        || id <= self.last_trade_id
                        || self.outstanding_trades.len() >= self.queries.pending_trade_limit()
                        || after.is_some_and(|predecessor| {
                            !self.outstanding_trades.contains(&predecessor)
                        })
                    {
                        return Err(io::Error::other("Invalid strategy trade request"));
                    }
                    self.last_trade_id = id;
                    self.outstanding_trades.insert(id);
                    let gate = self.queries.trade_guard(&trade, self.market_gate.as_ref());
                    self.pending_trades.push_back(QueuedTrade {
                        id,
                        after,
                        trade: gate.map(|gate| (trade, gate)),
                        #[cfg(test)]
                        received_at,
                    });
                }
                StrategyHostReply::Query { id, query } => {
                    let started = Instant::now();
                    let result = if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            self.queries.execute(self.instrument_id, query),
                        )
                        .await
                        {
                            Ok(Ok(data)) => StrategyQueryResult::Ok { data },
                            Ok(Err(error)) => StrategyQueryResult::Error { error },
                            Err(_) => query_timed_out(),
                        }
                    };
                    // Keep the existing callback watchdog for guest work. Time spent
                    // serving read-only queries has its own bounded budget per callback.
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
                self.settle_trade(&frame);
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
                                    "Trade receipt exceeds the IPC frame size limit. Query orders and fills to verify the outcome.",
                                ),
                            },
                        }
                    }
                    _ => return Err(io::Error::other(failure)),
                };
                write_frame(&mut self.input, &next)
                    .await
                    .map_err(io::Error::other)?;
                self.settle_trade(&next);
                Ok(())
            }
            Err(failure) => Err(io::Error::other(failure)),
        }
    }

    async fn stop(&mut self, run_id: &str, in_flight: TradeTasks) -> (Vec<String>, io::Result<()>) {
        let mut logs = Vec::new();
        let result = timeout(
            STOP_CLEANUP_TIMEOUT,
            self.graceful_stop(run_id, in_flight, &mut logs),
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
        run_id: &str,
        mut in_flight: TradeTasks,
        logs: &mut Vec<String>,
    ) -> io::Result<()> {
        self.invalidate_trades();
        while let Some(QueuedTrade { id, trade, .. }) = self.pending_trades.pop_front() {
            let result = StrategyTradeResult::Error {
                error: trade.err().filter(is_order_denial).unwrap_or_else(|| {
                    error(
                        "strategy_stopping",
                        "Strategy stopped before trade dispatch",
                    )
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
            self.dispatch_ready(run_id, &in_flight);
            let (id, result) = if let Some(index) = self.rejected_trade() {
                let (id, error) = self.pop_rejected_trade(index);
                (id, StrategyTradeResult::Error { error })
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

    fn invalidate_trades(&mut self) {
        for request in &mut self.pending_trades {
            if let Ok((_, Some(guard))) = &request.trade
                && let Err(denial) = guard.check()
            {
                request.trade = Err(order_denial(denial));
            }
        }
    }

    fn rejected_trade(&self) -> Option<usize> {
        self.pending_trades
            .iter()
            .position(|request| request.trade.is_err())
    }

    fn pop_rejected_trade(&mut self, index: usize) -> (u32, CommandError) {
        let request = self
            .pending_trades
            .remove(index)
            .expect("Found a rejected trade");
        (request.id, request.trade.err().expect("Trade was rejected"))
    }

    fn ready_trade(&self, in_flight: &TradeTasks) -> Option<usize> {
        // Replay assigns order IDs and allocates book depth in submission order.
        if self.queries.is_replay() && !in_flight.is_empty() {
            return None;
        }
        self.pending_trades
            .iter()
            .position(|request| request.after.is_none() && request.trade.is_ok())
    }

    fn dispatch_ready(&mut self, run_id: &str, in_flight: &TradeTasks) {
        while let Some(index) = self.ready_trade(in_flight) {
            let queued = self
                .pending_trades
                .remove(index)
                .expect("Found a ready trade");
            #[cfg(test)]
            if let Some(received_at) = queued.received_at {
                latency_probe::record("strategy_queue", received_at.elapsed());
            }
            let QueuedTrade { id, trade, .. } = queued;
            let queries = self.queries.clone();
            let instrument_id = self.instrument_id;
            let run_id = run_id.to_owned();
            in_flight.push(tokio::spawn(async move {
                #[cfg(test)]
                let dispatch = match &trade {
                    Ok((StrategyTrade::Market { .. }, _)) => Some("dispatch_open"),
                    Ok((StrategyTrade::Close { .. }, _)) => Some("dispatch_close"),
                    _ => None,
                }
                .and_then(|stage| latency_probe::now().map(|started| (stage, started)));
                let result = dispatch_trade(&queries, instrument_id, &run_id, trade).await;
                #[cfg(test)]
                if let Some((stage, started)) = dispatch {
                    latency_probe::record(stage, started.elapsed());
                }
                (id, result)
            }));
        }
    }

    fn settle_trade(&mut self, frame: &StrategyHostRequest) {
        let StrategyHostRequest::TradeResult { id, result } = frame else {
            return;
        };
        self.outstanding_trades.remove(id);
        let succeeded = matches!(
            result,
            StrategyTradeResult::Ok {
                dependency_succeeded: true,
                ..
            }
        );
        for request in &mut self.pending_trades {
            if request.after == Some(*id) {
                request.after = None;
                if !succeeded && request.trade.is_ok() {
                    request.trade = Err(error(
                        "strategy_trade_dependency_failed",
                        format!("Strategy trade request {id} did not complete successfully"),
                    ));
                }
            }
        }
    }

    async fn trade_result(
        &mut self,
        run_id: &str,
        id: u32,
        result: StrategyTradeResult,
        running: bool,
    ) -> io::Result<Vec<String>> {
        let denied = match &result {
            StrategyTradeResult::Error { error }
                if self.execution_callbacks && running && is_order_denial(error) =>
            {
                Some(error.message.clone())
            }
            _ => None,
        };
        let mut logs = self
            .callback(StrategyHostRequest::TradeResult { id, result })
            .await?;
        if let Some(reason) = denied {
            let now = get_atomic_clock_realtime().get_time_ns();
            let denied = OrderDenied::new(
                TraderId::new("VELO-001"),
                StrategyId::new(run_id),
                self.instrument_id,
                ClientOrderId::new(format!("VELO-{run_id}-{id}")),
                reason.as_str().into(),
                UUID4::new(),
                now,
                now,
            );
            logs.extend(
                self.callback(StrategyHostRequest::Execution {
                    execution: Box::new(StrategyExecutionEvent::OrderDenied(denied)),
                })
                .await?,
            );
        }
        Ok(logs)
    }
}

async fn dispatch_trade(
    queries: &StrategyQueries,
    instrument_id: InstrumentId,
    run_id: &str,
    trade: TradeIntent,
) -> StrategyTradeResult {
    let result = match trade {
        Ok((trade, guard)) => {
            queries
                .trade_with_guard(instrument_id, run_id, trade, guard)
                .await
        }
        Err(error) => Err(error),
    };
    match result {
        Ok((data, dependency_succeeded)) => StrategyTradeResult::Ok {
            data,
            dependency_succeeded,
        },
        Err(error) => StrategyTradeResult::Error { error },
    }
}

async fn wait_order_state(gates: &mut [watch::Receiver<OrderGateState>]) {
    let mut waits = gates
        .iter_mut()
        .map(watch::Receiver::changed)
        .collect::<FuturesUnordered<_>>();
    if waits.is_empty() {
        std::future::pending().await
    } else {
        let _ = waits.next().await;
    }
}

fn callback_timed_out(_: tokio::time::error::Elapsed) -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "Strategy callback timed out")
}

fn query_timed_out() -> StrategyQueryResult {
    StrategyQueryResult::Error {
        error: error(
            "strategy_query_timeout",
            "The callback's strategy query time budget is exhausted",
        ),
    }
}

enum Startup {
    Ready(
        ActiveMarket,
        Vec<String>,
        Option<mpsc::Receiver<StrategyExecutionEvent>>,
    ),
    Stop(Option<ControlReply>),
}

async fn supervise(
    executable: PathBuf,
    source: StagedStrategy,
    instrument_id: InstrumentId,
    market: MarketTransport,
    queries: StrategyQueries,
    status: &watch::Sender<StrategyStatus>,
    mut commands: mpsc::Receiver<Control>,
    mut stopping: oneshot::Receiver<()>,
) -> io::Result<Option<ControlReply>> {
    let mut host =
        Host::start(&executable, &source, instrument_id, queries).map_err(|failure| {
            io::Error::new(
                failure.kind(),
                format!("Could not start ts-strategy-host: {failure}"),
            )
        })?;
    let run_id = status.borrow().run_id.clone();
    let startup = {
        let start = async {
            let (callbacks, indicators, execution_callbacks) = host.ready().await?;
            host.execution_callbacks = execution_callbacks;
            let bar_type = market.bar_type();
            if indicators.inputs.bar && bar_type.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "A bar indicator has no timeframe. Set its timeframe or start the strategy with 'candle <interval>'.",
                ));
            }
            let mut indicator_bars = BTreeMap::new();
            for timeframe in indicators.timeframes {
                let interval = timeframe
                    .parse::<HyperliquidBarInterval>()
                    .map_err(|failure| {
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            format!("Invalid indicator timeframe: {failure}"),
                        )
                    })?;
                indicator_bars.insert(timeframe, candle_bar_type(instrument_id, interval));
            }
            let subscribed = StrategyMarketCallbacks {
                quote: callbacks.quote || indicators.inputs.quote,
                trade: callbacks.trade || indicators.inputs.trade,
                book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
                bar: callbacks.bar || indicators.inputs.bar,
            };
            if subscribed != StrategyMarketCallbacks::default() {
                host.market_gate = market.order_gate();
            }
            if !subscribed.bar {
                status.send_modify(|current| current.candle_interval = None);
            }
            let extra_bars = indicator_bars.values().copied().collect();
            let execution = if execution_callbacks {
                host.queries
                    .execution_events(StrategyId::new(&run_id), instrument_id)
                    .await
            } else {
                None
            };
            let startup = host
                .callback(StrategyHostRequest::Start {
                    instrument_id,
                    bar_type,
                    indicator_bars,
                })
                .await?;
            Ok::<_, io::Error>(Startup::Ready(
                market.activate(subscribed, extra_bars).await?,
                startup,
                execution,
            ))
        };
        tokio::pin!(start);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopping => break Startup::Stop(None),
                control = commands.recv() => {
                    let Some(Control { action, reply }) = control else { break Startup::Stop(None) };
                    if reply.is_closed() { continue; }
                    if matches!(action, ControlAction::Stop) {
                        break Startup::Stop(Some(reply));
                    }
                    let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                }
                result = &mut start => break result?,
            }
        }
    };
    let (mut market, startup, mut execution) = match startup {
        Startup::Ready(market, logs, execution) => (market, logs, execution),
        Startup::Stop(reply) => return stop_outcome(reply, host.terminate().await),
    };
    let mut logs = VecDeque::new();
    publish(status, &mut logs, startup, |current| {
        current.state = StrategyState::Running;
    });

    let mut in_flight = TradeTasks::new();
    let mut order_gates = host
        .queries
        .order_gates()
        .into_iter()
        .flatten()
        .chain(host.market_gate.clone())
        .map(|gate| gate.subscribe())
        .collect::<Vec<_>>();
    let reply = loop {
        let running = status.borrow().state == StrategyState::Running;
        if in_flight.is_empty()
            && host.pending_trades.is_empty()
            && execution.as_ref().is_none_or(mpsc::Receiver::is_empty)
        {
            market.acknowledge_replay();
        }
        let replay = market.is_replay();
        host.invalidate_trades();
        let rejected = host.rejected_trade();
        let ready = running && host.ready_trade(&in_flight).is_some();
        tokio::select! {
            biased;
            _ = &mut stopping => break None,
            control = commands.recv() => {
                let Some(Control { action, reply }) = control else { break None };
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
                        market.resume();
                        StrategyState::Running
                    }
                    ControlAction::Stop => break Some(reply),
                    _ => {
                        let _ = reply.send(Err(error("invalid_strategy_state", "This control does not apply to the current strategy state")));
                        continue;
                    }
                };
                status.send_modify(|current| current.state = next);
                let _ = reply.send(Ok(status.borrow().clone()));
            }
            exit = host.child.wait() => {
                return Err(io::Error::other(format!("Strategy host exited unexpectedly ({})", exit?)));
            }
            _ = std::future::ready(()), if rejected.is_some() => {
                let (id, error) = host.pop_rejected_trade(rejected.unwrap());
                let output = host.trade_result(&run_id, id, StrategyTradeResult::Error { error }, running).await?;
                publish(status, &mut logs, output, |_| {});
            }
            _ = wait_order_state(&mut order_gates), if !host.pending_trades.is_empty() => {}
            _ = std::future::ready(()), if ready => {
                host.dispatch_ready(&run_id, &in_flight);
            }
            Some(result) = in_flight.next(), if !in_flight.is_empty() => {
                let (id, result) = result.map_err(io::Error::other)?;
                #[cfg(test)]
                let receipt_started = latency_probe::now();
                let output = host.trade_result(&run_id, id, result, running).await?;
                #[cfg(test)]
                if let Some(started) = receipt_started {
                    latency_probe::record("receipt_callback", started.elapsed());
                }
                publish(status, &mut logs, output, |_| {});
            }
            event = async { execution.as_mut().unwrap().recv().await }, if execution.is_some() => {
                let event = event.ok_or_else(|| io::Error::other("Strategy execution event stream closed"))?;
                if execution.as_ref().is_some_and(mpsc::Receiver::is_closed) {
                    return Err(io::Error::other("Strategy execution event stream closed"));
                }
                if running {
                    let output = host.callback(StrategyHostRequest::Execution { execution: Box::new(event) }).await?;
                    publish(status, &mut logs, output, |_| {});
                }
            }
            update = market.next(), if running || replay => {
                let event = match update {
                    Err(_) if market.replay_closed() => break None,
                    result => result?,
                };
                if !running {
                    market.acknowledge_replay();
                    continue;
                }
                let request = match &event {
                    StrategyMarketEvent::Quote(quote) => StrategyHostRequest::Quote { quote: *quote },
                    StrategyMarketEvent::Trade(trade) => StrategyHostRequest::TradeTick { trade: *trade },
                    StrategyMarketEvent::BookDeltas(deltas) => StrategyHostRequest::BookDeltas { deltas: Box::new(deltas.as_ref().clone()) },
                    StrategyMarketEvent::Bar(bar) => StrategyHostRequest::Bar { bar: *bar },
                    StrategyMarketEvent::Unavailable(reason) => {
                        status.send_modify(|current| current.last_error = Some(bounded(reason)));
                        continue;
                    }
                };
                let output = host.callback(request).await?;
                publish(status, &mut logs, output, |current| {
                    current.last_error = None;
                    match event {
                        StrategyMarketEvent::Quote(_) => current.quotes_processed += 1,
                        StrategyMarketEvent::Trade(_) => current.trades_processed += 1,
                        StrategyMarketEvent::BookDeltas(_) => current.book_updates_processed += 1,
                        StrategyMarketEvent::Bar(_) => current.bars_processed += 1,
                        StrategyMarketEvent::Unavailable(_) => unreachable!("feed availability is handled before callbacks"),
                    }
                });
            }
        }
    };
    let (output, stopped) = host.stop(&run_id, in_flight).await;
    publish(status, &mut logs, output, |_| {});
    stop_outcome(reply, stopped)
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

fn error(code: &'static str, message: impl Into<String>) -> CommandError {
    CommandError::new(code, message)
}

#[cfg(test)]
#[path = "strategy/on_quote_perf.rs"]
mod on_quote_perf;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_running_strategy_keeps_its_restart_record_when_stopped() {
        let mut registry = RunRegistry::default();
        // Run 1 started first and finished last.
        for started in (2..=MAX_FINISHED_RUNS as u128 + 1).chain([1]) {
            registry.stopped.push_back(StoppedRun {
                started,
                run_id: started.to_string(),
                name: "observe_btc".into(),
                instrument_id: None,
                candle_interval: None,
                workdir: None,
                replay_status: None,
            });
            registry.record_finish(started);
        }
        assert_eq!(registry.stopped.len(), MAX_FINISHED_RUNS);
        assert_eq!(registry.stopped.back().unwrap().run_id, "1");
        assert!(!registry.stopped.iter().any(|run| run.run_id == "2"));
    }

    #[test]
    fn missing_strategy_host_reports_its_path_and_build_command() {
        let directory = tempfile::tempdir().unwrap();
        let daemon = directory
            .path()
            .join(format!("velod{}", env::consts::EXE_SUFFIX));
        let host = directory
            .path()
            .join(format!("ts-strategy-host{}", env::consts::EXE_SUFFIX));

        let failure = strategy_host_executable(&daemon).unwrap_err();
        assert_eq!(failure.code, "strategy_host_missing");
        assert!(failure.message.contains(&host.display().to_string()));
        assert!(
            failure
                .message
                .contains("cargo build --locked -p ts-strategy-host")
        );

        File::create(&host).unwrap();
        assert_eq!(strategy_host_executable(&daemon).unwrap(), host);
    }
}
