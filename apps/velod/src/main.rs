mod command;
mod credentials;
mod execution;
mod journal;
mod live;
mod local;
mod reporting;
mod testnet;

use std::io;
use std::process::ExitCode;

use clap::Parser;
use engine_dylib::hyperliquid::{TestnetExecution, TestnetMarketCatalog};
use nautilus_model::instruments::InstrumentAny;
use thiserror::Error;
use tokio::runtime::Builder;
use tokio::sync::{oneshot, watch};
use velo_command::ipc::{Endpoint, LocalListener};
use velod::{Environment, Service, ServiceError};

use reporting::{Reporter, report};

#[derive(Parser)]
#[command(version, about = "Run the local Velo trading simulator")]
struct Args {
    /// Select the isolated execution environment (paper or testnet).
    #[arg(long, default_value_t)]
    environment: Environment,

    /// Run the simulator without public market data, including on the testnet endpoint.
    #[arg(long)]
    offline: bool,

    /// Submit supported orders and query the configured Hyperliquid testnet account.
    #[arg(long, conflicts_with = "offline")]
    execute: bool,

    /// Stop when standard input closes, for use by a process supervisor.
    #[arg(long)]
    shutdown_on_stdin_eof: bool,
}

#[derive(Debug, Error)]
enum RunError {
    #[error("--execute requires --environment testnet")]
    ExecutionEnvironment,
    #[error("could not start Hyperliquid testnet execution: {0}")]
    Execution(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("could not open the Hyperliquid testnet order journal: {0}")]
    Journal(#[source] journal::JournalError),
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
            Self::ExecutionEnvironment => "invalid_execution_environment",
            Self::Execution(_) => "testnet_execution_init_failed",
            Self::Journal(_) => "testnet_journal_init_failed",
            Self::Service(_) => "engine_init_failed",
            Self::ShutdownSetup(_) => "shutdown_setup_failed",
            Self::IpcSetup(_) => "ipc_setup_failed",
            Self::Ipc(_) => "ipc_failed",
            Self::Status(_) => "status_output_failed",
        }
    }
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
    if args.execute && args.environment != Environment::Testnet {
        return Err(RunError::ExecutionEnvironment);
    }
    let credentials = args
        .execute
        .then(credentials::load)
        .transpose()
        .map_err(|error| RunError::Execution(error.into()))?;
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
        let (execution, markets) = if let Some(credentials) = credentials {
            let connect =
                TestnetExecution::connect(credentials.private_key, credentials.account_address);
            let (execution, events, catalog) = tokio::select! {
                result = &mut shutdown => return result.map_err(RunError::ShutdownSetup),
                result = connect => result.map_err(RunError::Execution)?,
            };
            let catalog = std::sync::Arc::new(catalog);
            let journal = journal::Journal::open(
                std::path::Path::new(".velo-testnet.sqlite3"),
                execution.account_address(),
            )
            .map_err(RunError::Journal)?;
            let live = live::LiveExecution::start(
                execution,
                events,
                journal,
                reports.clone(),
                catalog.clone(),
            );
            (Some(live), Some(catalog))
        } else if args.environment == Environment::Testnet && !args.offline {
            let catalog = tokio::select! {
                result = &mut shutdown => return result.map_err(RunError::ShutdownSetup),
                catalog = TestnetMarketCatalog::load() => catalog.map_err(RunError::Execution)?,
            };
            (None, Some(std::sync::Arc::new(catalog)))
        } else {
            (None, None)
        };
        report(service.status()).map_err(RunError::Status)?;
        if execution.is_some() {
            report(&serde_json::json!({"event": "testnet_execution_ready"}))
                .map_err(RunError::Status)?;
        }
        if args.environment == Environment::Testnet && !args.offline {
            let instrument =
                markets
                    .as_ref()
                    .and_then(|catalog| match catalog.resolve("BTC").ok()? {
                        InstrumentAny::CryptoPerpetual(perp) => Some(perp.clone()),
                        _ => None,
                    });
            let (quotes, market_data) = watch::channel(None);
            let (stop_feed, feed_shutdown) = oneshot::channel();
            let market_reports = reports.clone();
            let commands = async {
                let result = local::run(
                    listener,
                    shutdown,
                    Some(market_data),
                    execution,
                    markets,
                    reports,
                )
                .await;
                let _ = stop_feed.send(());
                result
            };
            let (result, ()) = tokio::join!(
                commands,
                testnet::run(quotes, feed_shutdown, market_reports, instrument)
            );
            result.map_err(RunError::Ipc)
        } else {
            local::run(listener, shutdown, None, None, markets, reports)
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
