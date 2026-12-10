mod command;
mod credentials;
mod execution;
mod journal;
mod live;
mod local;
mod market_data;
mod replay;
mod reporting;
mod risk;
mod strategy;

use std::{io, path::Path, process::ExitCode, sync::Arc};

use clap::Parser;
use engine_dylib::hyperliquid::{
    DEFAULT_WS_ACTION_LIMIT, HyperliquidBookFeed, HyperliquidEnvironment, MAX_WS_ACTION_LIMIT,
    TestnetExecution, TestnetMarketCatalog,
};
use nautilus_model::instruments::InstrumentAny;
use rust_decimal::Decimal;
use thiserror::Error;
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use velo_command::ipc::{Endpoint, LocalListener};
use velod::{Environment, Service, ServiceError};

use reporting::{Reporter, report};

#[derive(Parser)]
#[command(version, about = "Run the local Velo trading service")]
struct Args {
    /// Select the isolated environment (paper, testnet, mainnet, or replay).
    #[arg(long, default_value_t)]
    environment: Environment,

    /// Disable public market data and exchange execution.
    #[arg(long)]
    offline: bool,

    /// Enable exchange execution in testnet/mainnet or job submission in replay.
    #[arg(long, conflicts_with = "offline")]
    execute: bool,

    /// Shared in-flight WebSocket action POSTs for live or testnet execution (default 24).
    #[arg(long, requires = "execute", value_parser = clap::value_parser!(u16).range(1..=i64::from(MAX_WS_ACTION_LIMIT)))]
    ws_action_inflight: Option<u16>,

    /// Hyperliquid L2 feed (l2Book snapshots or compact l2).
    #[arg(long, default_value = "l2Book")]
    book_feed: HyperliquidBookFeed,

    /// Limit opening orders in the market's quote currency (persisted for live accounts).
    #[arg(long, requires = "execute", value_parser = positive_decimal)]
    max_order_notional: Option<Decimal>,

    /// Limit gross opening exposure per market (persisted for live accounts).
    #[arg(long, requires = "execute", value_parser = positive_decimal)]
    max_market_exposure: Option<Decimal>,

    /// Clear the stored notional limits for the configured account.
    #[arg(long, requires = "execute", conflicts_with_all = ["max_order_notional", "max_market_exposure"])]
    clear_risk_limits: bool,

    /// Stop when standard input closes, for use by a process supervisor.
    #[arg(long)]
    shutdown_on_stdin_eof: bool,
}

fn positive_decimal(input: &str) -> Result<Decimal, &'static str> {
    Decimal::from_str_exact(input)
        .ok()
        .filter(|amount| *amount > Decimal::ZERO)
        .ok_or("Enter a positive decimal amount")
}

#[derive(Debug, Error)]
enum RunError {
    #[error("could not initialize replay: {0}")]
    Replay(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("--execute requires --environment testnet, mainnet, or replay")]
    ExecutionEnvironment,
    #[error("--clear-risk-limits requires a live account with persisted limits")]
    ReplayClearRiskLimits,
    #[error("--ws-action-inflight requires live or testnet execution")]
    WsActionEnvironment,
    #[error("could not start Hyperliquid {0} execution: {1}")]
    Execution(
        HyperliquidEnvironment,
        #[source] Box<dyn std::error::Error + Send + Sync>,
    ),
    #[error("could not open the Hyperliquid {0} order journal: {1}")]
    Journal(HyperliquidEnvironment, #[source] journal::JournalError),
    #[error(transparent)]
    Service(#[from] ServiceError),
    #[error("could not register shutdown listeners: {0}")]
    ShutdownSetup(#[source] io::Error),
    #[error("could not start local command service: {0}")]
    IpcSetup(#[source] io::Error),
    #[error("local command service failed: {0}")]
    Ipc(#[source] io::Error),
    #[error("could not report process status: {0}")]
    Status(#[source] io::Error),
}

impl RunError {
    const fn code(&self) -> &'static str {
        match self {
            Self::Replay(_) => "replay_failed",
            Self::ExecutionEnvironment
            | Self::ReplayClearRiskLimits
            | Self::WsActionEnvironment => "invalid_execution_environment",
            Self::Execution(HyperliquidEnvironment::Testnet, _) => "testnet_execution_init_failed",
            Self::Execution(HyperliquidEnvironment::Mainnet, _) => "mainnet_execution_init_failed",
            Self::Journal(HyperliquidEnvironment::Testnet, _) => "testnet_journal_init_failed",
            Self::Journal(HyperliquidEnvironment::Mainnet, _) => "mainnet_journal_init_failed",
            Self::Service(_) => "engine_init_failed",
            Self::ShutdownSetup(_) => "shutdown_setup_failed",
            Self::IpcSetup(_) => "ipc_setup_failed",
            Self::Ipc(_) => "ipc_failed",
            Self::Status(_) => "status_output_failed",
        }
    }
}

fn hyperliquid_network(environment: Environment) -> Option<HyperliquidEnvironment> {
    match environment {
        Environment::Paper | Environment::Replay | Environment::Backtest => None,
        Environment::Testnet => Some(HyperliquidEnvironment::Testnet),
        Environment::Mainnet => Some(HyperliquidEnvironment::Mainnet),
    }
}

fn journal_path(network: HyperliquidEnvironment) -> &'static Path {
    Path::new(match network {
        HyperliquidEnvironment::Testnet => ".velo-testnet.sqlite3",
        HyperliquidEnvironment::Mainnet => ".velo-mainnet.sqlite3",
    })
}

fn main() -> ExitCode {
    match run(Args::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("velod [{}]: {error}", error.code());
            ExitCode::FAILURE
        }
    }
}

fn run(args: Args) -> Result<(), RunError> {
    if args.environment == Environment::Replay && args.clear_risk_limits {
        return Err(RunError::ReplayClearRiskLimits);
    }
    let limits = journal::RiskLimits {
        max_order_notional: args.max_order_notional,
        max_market_exposure: args.max_market_exposure,
    };
    let network = hyperliquid_network(args.environment);
    if args.ws_action_inflight.is_some() && network.is_none() {
        return Err(RunError::WsActionEnvironment);
    }
    let credentials = if args.execute && args.environment != Environment::Replay {
        let network = network.ok_or(RunError::ExecutionEnvironment)?;
        let credentials = credentials::load(network)
            .map_err(|error| RunError::Execution(network, error.into()))?;
        Some((network, credentials))
    } else {
        None
    };
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(RunError::ShutdownSetup)?;
    let listener = {
        let _guard = runtime.enter();
        let endpoint = Endpoint::for_environment(args.environment).map_err(RunError::IpcSetup)?;
        LocalListener::bind(&endpoint).map_err(RunError::IpcSetup)?
    };
    let service = Service::start(args.environment)?;
    let stdin_eof = args
        .shutdown_on_stdin_eof
        .then(watch_stdin_eof)
        .transpose()
        .map_err(RunError::ShutdownSetup)?;
    let reporter = Reporter::start().map_err(RunError::Status)?;

    let result = runtime.block_on(async {
        let signals = Signals::register().map_err(RunError::ShutdownSetup)?;
        let shutdown = wait_for_shutdown(signals, stdin_eof);
        tokio::pin!(shutdown);
        let reports = reporter.sender();
        if args.environment == Environment::Replay {
            let jobs = Arc::new(replay::ReplayJobs::new(args.execute, reports.clone(), limits).map_err(RunError::Replay)?);
            report(service.status()).map_err(RunError::Status)?;
            return local::run(listener, args.environment, shutdown, None, None, None, reports, Some(jobs))
                .await
                .map_err(RunError::Ipc);
        }
        let (execution, markets) = if let Some((network, credentials)) = credentials {
            let connect = TestnetExecution::connect_with_action_limit(
                network,
                credentials.private_key,
                credentials.account_address,
                args.ws_action_inflight.unwrap_or(DEFAULT_WS_ACTION_LIMIT),
            );
            let (execution, events, catalog) = tokio::select! {
                result = &mut shutdown => return result.map_err(RunError::ShutdownSetup),
                result = connect => result.map_err(|error| RunError::Execution(network, error))?,
            };
            let catalog = Arc::new(catalog);
            let journal = journal::Journal::open(journal_path(network), execution.account_address())
                .map_err(|error| RunError::Journal(network, error))?;
            if args.clear_risk_limits {
                journal
                    .clear_risk_limits()
                    .await
                    .map_err(|error| RunError::Journal(network, error))?;
            } else if args.max_order_notional.is_some() || args.max_market_exposure.is_some() {
                journal
                    .configure_risk_limits(limits)
                    .await
                    .map_err(|error| RunError::Journal(network, error))?;
            }
            let live = live::LiveExecution::start(
                execution,
                events,
                journal,
                reports.clone(),
                catalog.clone(),
            );
            (Some(live), Some(catalog))
        } else if let Some(network) = network.filter(|_| !args.offline) {
            let catalog = tokio::select! {
                result = &mut shutdown => return result.map_err(RunError::ShutdownSetup),
                catalog = TestnetMarketCatalog::load_for(network) => catalog.map_err(|error| RunError::Execution(network, error))?,
            };
            (None, Some(Arc::new(catalog)))
        } else {
            (None, None)
        };
        report(service.status()).map_err(RunError::Status)?;
        if let Some(live) = &execution {
            let event = match live.execution.network() {
                HyperliquidEnvironment::Mainnet => "mainnet_execution_ready",
                HyperliquidEnvironment::Testnet => "testnet_execution_ready",
            };
            report(&serde_json::json!({"event": event}))
                .map_err(RunError::Status)?;
        }
        if let Some(network) = network.filter(|_| !args.offline) {
            let instrument =
                markets
                    .as_ref()
                    .and_then(|catalog| match catalog.resolve("BTC").ok()? {
                        instrument @ InstrumentAny::CryptoPerpetual(_) => Some(Arc::new(instrument.clone())),
                        _ => None,
                    });
            let (quotes, market_data) = market_data::configured_channel(args.book_feed);
            let (stop_feed, feed_shutdown) = oneshot::channel();
            let market_reports = reports.clone();
            let commands = async {
                let result = local::run(
                    listener,
                    args.environment,
                    shutdown,
                    Some(market_data),
                    execution,
                    markets,
                    reports,
                    None,
                )
                .await;
                let _ = stop_feed.send(());
                result
            };
            let (result, ()) = tokio::join!(
                commands,
                market_data::run_for(network, quotes, feed_shutdown, Some(market_reports), instrument)
            );
            result.map_err(RunError::Ipc)
        } else {
            local::run(listener, args.environment, shutdown, None, None, markets, reports, None)
                .await
                .map_err(RunError::Ipc)
        }
    });

    drop(service);
    drop(runtime);
    let output = reporter.finish(result.is_ok()).map_err(RunError::Status);
    result.and(output)
}

fn watch_stdin_eof() -> io::Result<oneshot::Receiver<io::Result<()>>> {
    let (send, receive) = oneshot::channel();
    std::thread::Builder::new()
        .name("velod-stdin-eof".into())
        .spawn(move || {
            let result = io::copy(&mut io::stdin().lock(), &mut io::sink()).map(|_| ());
            let _ = send.send(result);
        })?;
    Ok(receive)
}

async fn wait_for_shutdown(
    signals: Signals,
    stdin_eof: Option<oneshot::Receiver<io::Result<()>>>,
) -> io::Result<()> {
    if let Some(stdin_eof) = stdin_eof {
        tokio::select! {
            result = signals.wait() => result,
            result = stdin_eof => result.map_err(io::Error::other)?,
        }
    } else {
        signals.wait().await
    }
}

#[cfg(unix)]
struct Signals {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    fn register() -> io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};

        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    async fn wait(mut self) -> io::Result<()> {
        let event = tokio::select! {
            event = self.interrupt.recv() => event,
            event = self.terminate.recv() => event,
        };
        received_signal(event)
    }
}

#[cfg(windows)]
struct Signals(tokio::signal::windows::CtrlC);

#[cfg(windows)]
impl Signals {
    fn register() -> io::Result<Self> {
        tokio::signal::windows::ctrl_c().map(Self)
    }

    async fn wait(mut self) -> io::Result<()> {
        received_signal(self.0.recv().await)
    }
}

fn received_signal(event: Option<()>) -> io::Result<()> {
    event.ok_or_else(|| io::Error::other("shutdown signal listener closed"))
}
