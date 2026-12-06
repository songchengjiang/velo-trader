use std::{
    collections::VecDeque,
    env,
    fs::File,
    future::pending,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use engine_dylib::{
    StrategyQuoteBridge,
    hyperliquid::{HyperliquidEnvironment, TestnetMarketCatalog},
};
use futures_util::future::join_all;
use nautilus_model::{
    data::QuoteTick,
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::{
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, Interval, MissedTickBehavior, interval_at, timeout},
};
use velo_command::{
    dsl::StrategyCommand,
    ipc::{read_frame, write_frame},
    protocol::{CommandError, Environment},
    strategy::{StrategyHostReply, StrategyHostRequest, StrategyState, StrategyStatus},
};

use crate::market_data::{SharedStrategyFeed, StrategyFeeds, StrategyMarketEvent};

const MAX_SOURCE_BYTES: u64 = 256 * 1024;
const HOST_START_TIMEOUT: Duration = Duration::from_secs(4);
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(1);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(4);
const FIXTURE_INTERVAL: Duration = Duration::from_millis(500);
const MAX_LOGS: usize = 16;
const MAX_MESSAGE_CHARS: usize = 256;
const MAX_FINISHED_RUNS: usize = 32;

pub(crate) struct StrategyManager {
    markets: Option<StrategyMarkets>,
    runs: Mutex<RunRegistry>,
}

#[derive(Default)]
struct RunRegistry {
    entries: VecDeque<ManagedRun>,
    last_started: u128,
    closing: bool,
}

impl RunRegistry {
    fn prune_finished(&mut self) {
        let mut remaining = MAX_FINISHED_RUNS;
        self.entries.retain(|run| {
            if is_active(run.status.borrow().state) {
                true
            } else if remaining > 0 {
                remaining -= 1;
                true
            } else {
                false
            }
        });
    }
}

enum StrategyMarkets {
    Paper,
    Live {
        btc_events: watch::Sender<Option<StrategyMarketEvent>>,
        catalog: Arc<TestnetMarketCatalog>,
        feeds: Arc<StrategyFeeds>,
    },
}

enum QuoteSource {
    Fixture,
    Live(watch::Sender<Option<StrategyMarketEvent>>),
    Selected {
        network: HyperliquidEnvironment,
        instrument: Arc<InstrumentAny>,
        feeds: Arc<StrategyFeeds>,
    },
}

struct ManagedRun {
    status: watch::Receiver<StrategyStatus>,
    commands: mpsc::Sender<Control>,
    shutdown: oneshot::Sender<()>,
    supervisor: JoinHandle<()>,
}

struct Control {
    action: ControlAction,
    reply: oneshot::Sender<Result<StrategyStatus, CommandError>>,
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

impl StrategyManager {
    pub(crate) fn new(
        environment: Environment,
        strategy_events: Option<watch::Sender<Option<StrategyMarketEvent>>>,
        catalog: Option<Arc<TestnetMarketCatalog>>,
    ) -> Self {
        Self {
            markets: match environment {
                Environment::Paper => Some(StrategyMarkets::Paper),
                Environment::Testnet | Environment::Mainnet => {
                    strategy_events.zip(catalog).map(|(btc_events, catalog)| {
                        StrategyMarkets::Live {
                            btc_events,
                            catalog,
                            feeds: Arc::new(StrategyFeeds::default()),
                        }
                    })
                }
            },
            runs: Mutex::new(RunRegistry::default()),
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
            CONTROL_TIMEOUT + CALLBACK_TIMEOUT,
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
    ) -> Result<Vec<StrategyStatus>, CommandError> {
        match command {
            StrategyCommand::Status { target } => {
                let mut runs = self.runs.lock().await;
                runs.prune_finished();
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
                    .collect();
                Ok(summarize_runs(statuses))
            }
            StrategyCommand::Start { target } => self
                .start_target(target, explicit_instrument, session_instrument)
                .await
                .map(|status| vec![status]),
            StrategyCommand::Pause { target } => self.control(target, ControlAction::Pause).await,
            StrategyCommand::Resume { target } => self.control(target, ControlAction::Resume).await,
            StrategyCommand::Stop { target } => self.control(target, ControlAction::Stop).await,
            StrategyCommand::Set { .. } => Err(error(
                "strategy_parameters_unavailable",
                "The read-only strategy host has no runtime parameters",
            )),
        }
    }

    async fn start_target(
        &self,
        target: &str,
        explicit_instrument: Option<&str>,
        session_instrument: Option<&str>,
    ) -> Result<StrategyStatus, CommandError> {
        let previous = {
            let runs = self.runs.lock().await;
            runs.entries.iter().find_map(|run| {
                let status = run.status.borrow();
                (status.run_id == target)
                    .then(|| (status.name.clone(), status.instrument_id, status.state))
            })
        };

        if let Some((name, instrument, state)) = previous {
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
            return self.start(&name, instrument).await;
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
        self.start(target, instrument).await
    }

    fn quote_source(&self, selector: &str) -> Result<(InstrumentId, QuoteSource), CommandError> {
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
                    Ok((market.id(), QuoteSource::Fixture))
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
                    QuoteSource::Live(btc_events.clone())
                } else {
                    QuoteSource::Selected {
                        network: catalog.network(),
                        instrument: Arc::new(market.clone()),
                        feeds: Arc::clone(feeds),
                    }
                };
                Ok((id, source))
            }
        }
    }

    async fn start(&self, target: &str, selector: &str) -> Result<StrategyStatus, CommandError> {
        let (instrument_id, quote_source) = self.quote_source(selector)?;
        let name = target.strip_suffix(".ts").unwrap_or(target);
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
        {
            return Err(error(
                "invalid_strategy_name",
                "Enter a strategy name from the local strategy directory",
            ));
        }
        let strategy_name = name.to_owned();
        let (source, hash) = tokio::task::spawn_blocking(move || stage_source(&strategy_name))
            .await
            .map_err(|failure| error("strategy_load_failed", failure.to_string()))?
            .map_err(|failure| {
                error(
                    "strategy_load_failed",
                    format!("Could not load {name}.ts: {failure}"),
                )
            })?;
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
            recent_logs: Vec::new(),
            last_error: None,
        };
        let (status, observed) = watch::channel(initial.clone());
        let (commands, receiver) = mpsc::channel(8);
        let (shutdown, stopping) = oneshot::channel();
        let supervisor = tokio::spawn(async move {
            if let Err(failure) = supervise(
                host,
                source,
                instrument_id,
                quote_source,
                &status,
                receiver,
                stopping,
            )
            .await
            {
                status.send_modify(|current| {
                    current.last_error = Some(bounded(&failure.to_string()));
                    current.state = StrategyState::Faulted;
                });
            }
        });
        runs.entries.push_front(ManagedRun {
            status: observed,
            commands,
            shutdown,
            supervisor,
        });
        runs.prune_finished();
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
        self.runs.lock().await.prune_finished();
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
    timeout(CONTROL_TIMEOUT, completion)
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

fn stage_source(name: &str) -> io::Result<(NamedTempFile, String)> {
    let directory = env::var_os("VELO_STRATEGY_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("examples").join("strategies"))
        .canonicalize()?;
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
    Ok((source, format!("{:x}", Sha256::digest(bytes))))
}

struct Host {
    child: Child,
    input: ChildStdin,
    output: ChildStdout,
}

enum QuoteFeed {
    Fixture {
        quotes: std::vec::IntoIter<QuoteTick>,
        clock: Interval,
    },
    Live {
        events: watch::Receiver<Option<StrategyMarketEvent>>,
        _lease: Option<Arc<SharedStrategyFeed>>,
    },
}

enum StrategyQuoteEvent {
    Fixture(QuoteTick),
    Market(StrategyMarketEvent),
}

impl QuoteFeed {
    async fn start(source: QuoteSource) -> io::Result<Self> {
        match source {
            QuoteSource::Fixture => {
                let quotes = tokio::task::spawn_blocking(engine_dylib::strategy_fixture_quotes)
                    .await
                    .map_err(io::Error::other)?
                    .map_err(io::Error::other)?;
                let mut clock = interval_at(Instant::now() + FIXTURE_INTERVAL, FIXTURE_INTERVAL);
                clock.set_missed_tick_behavior(MissedTickBehavior::Delay);
                Ok(Self::Fixture {
                    quotes: quotes.into_iter(),
                    clock,
                })
            }
            QuoteSource::Live(events) => Ok(Self::Live {
                events: events.subscribe(),
                _lease: None,
            }),
            QuoteSource::Selected {
                network,
                instrument,
                feeds,
            } => {
                let (events, lease) = feeds.subscribe(network, instrument);
                Ok(Self::Live {
                    events,
                    _lease: Some(lease),
                })
            }
        }
    }

    fn resume(&mut self) {
        if let Self::Live { events, .. } = self {
            // A paused strategy only receives fresh market events after resuming.
            events.mark_unchanged();
        }
    }

    fn has_newer_event(&self) -> io::Result<bool> {
        match self {
            Self::Fixture { .. } => Ok(false),
            Self::Live { events, .. } => events.has_changed().map_err(|_| market_data_closed()),
        }
    }

    async fn next(&mut self) -> io::Result<StrategyQuoteEvent> {
        match self {
            Self::Fixture { quotes, clock } => {
                let Some(&quote) = quotes.as_slice().first() else {
                    return pending().await;
                };
                clock.tick().await;
                let _ = quotes.next();
                Ok(StrategyQuoteEvent::Fixture(quote))
            }
            Self::Live { events, .. } => loop {
                events.changed().await.map_err(|_| market_data_closed())?;
                // Sample the current value and its version together, even if more
                // quotes arrived between the wakeup and this read.
                if let Some(event) = events.borrow_and_update().clone() {
                    return Ok(StrategyQuoteEvent::Market(event));
                }
            },
        }
    }
}

fn market_data_closed() -> io::Error {
    io::Error::other("Strategy market data closed")
}

type NativeQuoteJob = (QuoteTick, oneshot::Sender<io::Result<Option<QuoteTick>>>);

struct NativeQuoteWorker(mpsc::Sender<NativeQuoteJob>);

impl NativeQuoteWorker {
    fn start(instrument: InstrumentAny) -> io::Result<Self> {
        let (send, mut jobs) = mpsc::channel::<NativeQuoteJob>(1);
        // Native kernels are thread-local. A dedicated thread leaves Tokio's blocking pool
        // available for short-lived work such as loading strategy source files.
        std::thread::Builder::new()
            .name("velo-strategy-quotes".into())
            .spawn(move || {
                let mut bridge =
                    StrategyQuoteBridge::new(instrument).map_err(|error| error.to_string());
                while let Some((quote, reply)) = jobs.blocking_recv() {
                    let result = match &mut bridge {
                        Ok(bridge) => Ok(bridge.process_quote(quote)),
                        Err(reason) => Err(io::Error::other(reason.clone())),
                    };
                    let _ = reply.send(result);
                }
            })?;
        Ok(Self(send))
    }

    async fn dispatch(&self, quote: QuoteTick) -> io::Result<Option<QuoteTick>> {
        timeout(CALLBACK_TIMEOUT, async {
            let (reply, result) = oneshot::channel();
            self.0
                .send((quote, reply))
                .await
                .map_err(|_| io::Error::other("Nautilus quote bridge stopped"))?;
            result.await.map_err(io::Error::other)?
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Nautilus quote bridge timed out"))?
    }
}

impl Host {
    fn start(executable: &Path, source: &Path) -> io::Result<Self> {
        let mut command = Command::new(executable);
        command
            .arg("--source")
            .arg(source)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .env_clear()
            .kill_on_drop(true);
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
        })
    }

    async fn ready(&mut self) -> io::Result<()> {
        match timeout(HOST_START_TIMEOUT, self.read())
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "Strategy host startup timed out")
            })?? {
            StrategyHostReply::Ready => Ok(()),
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
        timeout(CALLBACK_TIMEOUT, async {
            write_frame(&mut self.input, &request)
                .await
                .map_err(io::Error::other)?;
            match self.read().await? {
                StrategyHostReply::Completed { logs } => Ok(logs),
                StrategyHostReply::Failed { message } => Err(io::Error::other(message)),
                _ => Err(io::Error::other("Invalid strategy callback response")),
            }
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Strategy callback timed out"))?
    }

    async fn stop(&mut self) -> io::Result<Vec<String>> {
        let logs = self.callback(StrategyHostRequest::Stop).await?;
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
        Ok(logs)
    }
}

async fn supervise(
    executable: PathBuf,
    source: NamedTempFile,
    instrument_id: InstrumentId,
    quote_source: QuoteSource,
    status: &watch::Sender<StrategyStatus>,
    mut commands: mpsc::Receiver<Control>,
    mut stopping: oneshot::Receiver<()>,
) -> io::Result<()> {
    let (mut host, mut quotes, startup) = {
        let start = async {
            let mut host = Host::start(&executable, source.path()).map_err(|failure| {
                io::Error::new(
                    failure.kind(),
                    format!("Could not start ts-strategy-host: {failure}"),
                )
            })?;
            host.ready().await?;
            let startup = host.callback(StrategyHostRequest::Start).await?;
            let quotes = QuoteFeed::start(quote_source).await?;
            Ok::<_, io::Error>((host, quotes, startup))
        };
        tokio::pin!(start);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopping => {
                    status.send_modify(|current| current.state = StrategyState::Stopped);
                    return Ok(());
                }
                control = commands.recv() => {
                    let Some(Control { action, reply }) = control else { return Ok(()) };
                    if reply.is_closed() { continue; }
                    if matches!(action, ControlAction::Stop) {
                        status.send_modify(|current| current.state = StrategyState::Stopped);
                        let _ = reply.send(Ok(status.borrow().clone()));
                        return Ok(());
                    }
                    let _ = reply.send(Err(error("invalid_strategy_state", "The strategy is still starting")));
                }
                result = &mut start => break result?,
            }
        }
    };
    let mut logs = VecDeque::new();
    publish(status, &mut logs, startup, |current| {
        current.state = StrategyState::Running
    });

    let mut native_quotes = None;
    loop {
        let running = status.borrow().state == StrategyState::Running;
        tokio::select! {
            biased;
            _ = &mut stopping => return stop_host(&mut host, status, &mut logs).await,
            control = commands.recv() => {
                let Some(Control { action, reply }) = control else { return Ok(()) };
                if reply.is_closed() { continue; }
                let state = status.borrow().state;
                let next = match action {
                    ControlAction::Pause if state == StrategyState::Running => StrategyState::Paused,
                    ControlAction::Resume if state == StrategyState::Paused => {
                        quotes.resume();
                        StrategyState::Running
                    }
                    ControlAction::Stop => {
                        match stop_host(&mut host, status, &mut logs).await {
                            Ok(()) => {
                                let _ = reply.send(Ok(status.borrow().clone()));
                                return Ok(());
                            }
                            Err(failure) => {
                                let _ = reply.send(Err(error("strategy_stop_failed", bounded(&failure.to_string()))));
                                return Err(failure);
                            }
                        }
                    }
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
            event = quotes.next(), if running => {
                let quote = match event? {
                    StrategyQuoteEvent::Fixture(quote) => Some(quote),
                    StrategyQuoteEvent::Market(StrategyMarketEvent::Quote { instrument, quote, expires_at }) => {
                        if quote.instrument_id != instrument_id || Instant::now() >= expires_at {
                            continue;
                        }
                        let worker = match &mut native_quotes {
                            Some(worker) => worker,
                            None => native_quotes.insert(NativeQuoteWorker::start(instrument.as_ref().clone())?),
                        };
                        let quote = worker.dispatch(quote).await?;
                        // The native bridge can yield. Discard any superseded snapshot before IPC.
                        if quotes.has_newer_event()? || Instant::now() >= expires_at {
                            continue;
                        }
                        quote
                    }
                    StrategyQuoteEvent::Market(StrategyMarketEvent::Unavailable(reason)) => {
                        status.send_modify(|current| current.last_error = Some(bounded(&reason)));
                        None
                    }
                };
                if let Some(quote) = quote {
                    let logs_from_quote = host.callback(StrategyHostRequest::Quote { quote }).await?;
                    publish(status, &mut logs, logs_from_quote, |current| {
                        current.quotes_processed += 1;
                        current.last_error = None;
                    });
                }
            }
        }
    }
}

async fn stop_host(
    host: &mut Host,
    status: &watch::Sender<StrategyStatus>,
    logs: &mut VecDeque<String>,
) -> io::Result<()> {
    let output = host.stop().await?;
    publish(status, logs, output, |current| {
        current.state = StrategyState::Stopped
    });
    Ok(())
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
mod tests {
    use futures_util::FutureExt;
    use nautilus_model::types::{Price, Quantity};

    use super::*;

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

    #[tokio::test]
    async fn slow_live_consumer_reads_only_the_latest_quote() {
        let (send, _) = watch::channel(None);
        let mut fast = QuoteFeed::start(QuoteSource::Live(send.clone()))
            .await
            .unwrap();
        let mut slow = QuoteFeed::start(QuoteSource::Live(send.clone()))
            .await
            .unwrap();

        send.send_replace(Some(quote(1)));
        assert_eq!(next_timestamp(&mut slow).await, 1);
        assert_eq!(next_timestamp(&mut fast).await, 1);
        // Fast keeps consuming while slow is busy handling the first quote.
        for timestamp in 2..=5 {
            send.send_replace(Some(quote(timestamp)));
            assert_eq!(next_timestamp(&mut fast).await, timestamp);
        }
        assert_eq!(next_timestamp(&mut slow).await, 5);
        assert!(slow.next().now_or_never().is_none());
    }

    #[tokio::test]
    async fn live_feed_waits_for_a_new_quote_after_resume() {
        let (send, _) = watch::channel(None);
        let mut feed = QuoteFeed::start(QuoteSource::Live(send.clone()))
            .await
            .unwrap();
        send.send_replace(Some(quote(10)));
        feed.resume();

        assert!(feed.next().now_or_never().is_none());
        send.send_replace(Some(quote(11)));
        assert_eq!(next_timestamp(&mut feed).await, 11);
    }

    #[tokio::test]
    async fn newer_quote_or_invalidation_supersedes_a_selected_quote() {
        let (send, _) = watch::channel(None);
        let mut feed = QuoteFeed::start(QuoteSource::Live(send.clone()))
            .await
            .unwrap();

        send.send_replace(Some(quote(20)));
        assert_eq!(next_timestamp(&mut feed).await, 20);
        assert!(!feed.has_newer_event().unwrap());
        send.send_replace(Some(quote(21)));
        assert!(feed.has_newer_event().unwrap());
        assert_eq!(next_timestamp(&mut feed).await, 21);

        send.send_replace(Some(StrategyMarketEvent::Unavailable(
            "disconnected".into(),
        )));
        assert!(feed.has_newer_event().unwrap());
        assert!(matches!(
            feed.next().await.unwrap(),
            StrategyQuoteEvent::Market(StrategyMarketEvent::Unavailable(reason)) if reason == "disconnected"
        ));
    }

    fn quote(timestamp: u64) -> StrategyMarketEvent {
        let instrument = crate::command::instrument().unwrap();
        let quote = QuoteTick::new(
            instrument.id(),
            Price::from("50000"),
            Price::from("50001"),
            Quantity::from("0.001"),
            Quantity::from("0.001"),
            timestamp.into(),
            timestamp.into(),
        );
        StrategyMarketEvent::Quote {
            instrument: Arc::new(InstrumentAny::CryptoPerpetual(instrument)),
            quote,
            expires_at: Instant::now() + Duration::from_secs(30),
        }
    }

    async fn next_timestamp(feed: &mut QuoteFeed) -> u64 {
        let event = timeout(CALLBACK_TIMEOUT, feed.next())
            .await
            .unwrap()
            .unwrap();
        let StrategyQuoteEvent::Market(StrategyMarketEvent::Quote { quote, .. }) = event else {
            panic!("expected a live quote");
        };
        quote.ts_event.as_u64()
    }
}
