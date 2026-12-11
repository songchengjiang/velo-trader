mod backtest_manager;
mod command;
mod local;
mod reporting;
mod strategy_supervisor;

use std::{io, path::PathBuf, process::ExitCode, sync::Arc};

use clap::Parser;
use nautilus_model::{
    identifiers::TraderId,
    types::Money,
};
use rust_decimal::Decimal;
use thiserror::Error;
use tokio::{runtime::Builder, sync::oneshot, task::LocalSet};
use velo_command::ipc::{Endpoint, LocalListener};
use velo_venues::{
    AccountProfile, BookFeedMode, CredentialsStore, DEFAULT_WS_ACTION_LIMIT, MAX_WS_ACTION_LIMIT,
    VenueEnvironment, VenueLiveOptions, VenueRegistry,
};
use velod::{
    Environment, Service, ServiceError,
    live_host::{
        DEFAULT_ORDER_RATE_LIMIT, LiveNodeHost, LiveNodeHostConfig, validate_order_rate_limit,
    },
};

use crate::{
    backtest_manager::BacktestJobManager,
    local::LocalBackend,
    reporting::{Reporter, report},
};

#[derive(Parser)]
#[command(version, about = "Run the local Velo trading service")]
struct Args {
    /// Select the isolated environment (paper, testnet, mainnet, replay, or backtest).
    #[arg(long, default_value_t)]
    environment: Environment,

    /// Disable public market data and exchange execution.
    #[arg(long)]
    offline: bool,

    /// Enable exchange execution in testnet/mainnet or job submission in replay/backtest.
    #[arg(long, conflicts_with = "offline")]
    execute: bool,

    /// Shared in-flight WebSocket action POSTs for live or testnet execution (default 24, range 1..=100; env: VELO_WS_ACTION_INFLIGHT). For 20ms+ live RTT, raising to ~64 slots avoids window saturation while staying below the venue 100-inflight cap.
    #[arg(long, requires = "execute", value_parser = clap::value_parser!(u16).range(1..=MAX_WS_ACTION_LIMIT as i64))]
    ws_action_inflight: Option<u16>,

    /// Maximum order submission rate counted per order leg (single orders = 1 leg, batch SubmitOrderList = N legs) as `<limit>/<HH:MM:SS>` (default 100/00:00:01; env: VELO_MAX_ORDER_SUBMIT_RATE). Raise this alongside batch strategies (e.g. `400/00:00:01` for 10-leg batches at 33+ batches/s).
    #[arg(long, value_parser = validate_order_rate_limit)]
    max_order_submit_rate: Option<String>,

    /// Maximum Nautilus RiskEngine order modification rate as `<limit>/<HH:MM:SS>` (default 100/00:00:01; env: VELO_MAX_ORDER_MODIFY_RATE).
    #[arg(long, value_parser = validate_order_rate_limit)]
    max_order_modify_rate: Option<String>,

    /// Order book L2 feed mode (`l2Book` snapshots or compact `l2`).
    #[arg(long, default_value = "l2Book")]
    book_feed: BookFeedMode,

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
    #[error("could not initialize historical engine: {0}")]
    Historical(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("--execute requires --environment testnet, mainnet, replay, or backtest")]
    ExecutionEnvironment,
    #[error("--clear-risk-limits requires a live account with persisted limits")]
    ReplayClearRiskLimits,
    #[error("--ws-action-inflight requires live or testnet execution")]
    WsActionEnvironment,
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("could not start {0} execution: {1}")]
    Execution(
        Environment,
        #[source] Box<dyn std::error::Error + Send + Sync>,
    ),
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
            Self::Historical(_) => "replay_failed",
            Self::ExecutionEnvironment
            | Self::ReplayClearRiskLimits
            | Self::WsActionEnvironment
            | Self::InvalidConfig(_) => "invalid_execution_environment",
            Self::Execution(Environment::Testnet, _) => "testnet_execution_init_failed",
            Self::Execution(Environment::Mainnet, _) => "mainnet_execution_init_failed",
            Self::Execution(_, _) => "execution_init_failed",
            Self::Service(_) => "engine_init_failed",
            Self::ShutdownSetup(_) => "shutdown_setup_failed",
            Self::IpcSetup(_) => "ipc_setup_failed",
            Self::Ipc(_) => "ipc_failed",
            Self::Status(_) => "status_output_failed",
        }
    }
}

fn venue_env(environment: Environment) -> Option<VenueEnvironment> {
    match environment {
        Environment::Testnet => Some(VenueEnvironment::Testnet),
        Environment::Mainnet => Some(VenueEnvironment::Mainnet),
        Environment::Paper | Environment::Replay | Environment::Backtest => None,
    }
}

fn resolve_ws_action_inflight(cli_value: Option<u16>) -> Result<usize, RunError> {
    if let Some(value) = cli_value {
        return Ok(usize::from(value));
    }
    let Some(raw) = std::env::var("VELO_WS_ACTION_INFLIGHT")
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
    else {
        return Ok(DEFAULT_WS_ACTION_LIMIT);
    };
    let parsed = raw.parse::<usize>().map_err(|_| {
        RunError::InvalidConfig(format!(
            "VELO_WS_ACTION_INFLIGHT must be an integer in 1..={MAX_WS_ACTION_LIMIT}, got {raw:?}"
        ))
    })?;
    if !(1..=MAX_WS_ACTION_LIMIT).contains(&parsed) {
        return Err(RunError::InvalidConfig(format!(
            "VELO_WS_ACTION_INFLIGHT must be in 1..={MAX_WS_ACTION_LIMIT}, got {parsed}"
        )));
    }
    Ok(parsed)
}

fn resolve_rate_limit(cli_value: Option<String>, env_var: &str) -> Result<String, RunError> {
    if let Some(value) = cli_value {
        return Ok(value);
    }
    if let Ok(raw) = std::env::var(env_var)
        && !raw.trim().is_empty()
    {
        return validate_order_rate_limit(&raw)
            .map_err(|e| RunError::InvalidConfig(format!("{env_var}: {e}")));
    }
    Ok(DEFAULT_ORDER_RATE_LIMIT.to_owned())
}

fn intent_db_path(environment: Environment) -> Option<PathBuf> {
    match environment {
        Environment::Testnet => Some(PathBuf::from(".velo-testnet.sqlite3")),
        Environment::Mainnet => Some(PathBuf::from(".velo-mainnet.sqlite3")),
        Environment::Paper | Environment::Replay | Environment::Backtest => None,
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
    let registry = Arc::new(VenueRegistry::with_defaults());
    let primary_venue = registry.default_venue();

    if matches!(
        args.environment,
        Environment::Replay | Environment::Backtest
    ) && args.clear_risk_limits
    {
        return Err(RunError::ReplayClearRiskLimits);
    }

    let live_env = venue_env(args.environment);
    if args.ws_action_inflight.is_some() && live_env.is_none() {
        return Err(RunError::WsActionEnvironment);
    }
    let ws_action_limit = if live_env.is_some() && args.execute {
        resolve_ws_action_inflight(args.ws_action_inflight)?
    } else {
        DEFAULT_WS_ACTION_LIMIT
    };
    let max_order_submit_rate =
        resolve_rate_limit(args.max_order_submit_rate, "VELO_MAX_ORDER_SUBMIT_RATE")?;
    let max_order_modify_rate =
        resolve_rate_limit(args.max_order_modify_rate, "VELO_MAX_ORDER_MODIFY_RATE")?;

    let credentials = if args.execute
        && !matches!(
            args.environment,
            Environment::Replay | Environment::Backtest
        ) {
        let env = live_env.ok_or(RunError::ExecutionEnvironment)?;
        let creds = CredentialsStore::new()
            .load(primary_venue, env, &AccountProfile::default())
            .map_err(|e| RunError::Execution(args.environment, e.into()))?;
        Some(creds)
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
    let reports = reporter.sender();

    let paper_fixture_sim = std::env::var_os("VELO_PAPER_SIM")
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));

    let local_set = LocalSet::new();
    let result = runtime.block_on(local_set.run_until(async {
        let signals = Signals::register().map_err(RunError::ShutdownSetup)?;
        let shutdown = wait_for_shutdown(signals, stdin_eof);

        match args.environment {
            Environment::Backtest | Environment::Replay => {
                let jobs = Arc::new(
                    BacktestJobManager::new(
                        args.environment,
                        Arc::clone(&registry),
                        args.execute,
                        reports.clone(),
                        args.max_order_notional,
                        args.max_market_exposure,
                    )
                    .map_err(|e| RunError::Historical(e.into()))?,
                );
                report(service.status()).map_err(RunError::Status)?;
                local::run(
                    listener,
                    args.environment,
                    shutdown,
                    LocalBackend::Historical(jobs),
                    reports,
                )
                .await
                .map_err(RunError::Ipc)
            }
            Environment::Paper => {
                if args.offline && !paper_fixture_sim {
                    // Offline dry-run + deterministic 3-tick fixture mode (preserves step_01/step_02)
                    report(service.status()).map_err(RunError::Status)?;
                    return local::run(
                        listener,
                        args.environment,
                        shutdown,
                        LocalBackend::OfflinePaperFixture,
                        reports,
                    )
                    .await
                    .map_err(RunError::Ipc);
                }

                // Architecture Decision D5: LiveNode + real (or fixture) DataClient + add_simulated_exec_client
                let live_opts = (!args.offline).then(|| VenueLiveOptions {
                    environment: VenueEnvironment::Paper,
                    connect_execution: false,
                    book_feed: args.book_feed,
                    ..VenueLiveOptions::default()
                });
                let host = LiveNodeHost::build_paper_with_rates(
                    &registry,
                    TraderId::from("TRADER-PAPER"),
                    primary_venue,
                    Money::from("100000 USDC"),
                    args.offline,
                    live_opts,
                    args.max_order_notional,
                    args.max_market_exposure,
                    Some(&max_order_submit_rate),
                    Some(&max_order_modify_rate),
                )
                .map_err(|e| RunError::Execution(args.environment, e.into()))?;

                run_hosted_live_node(host, listener, args.environment, true, shutdown, &service, reports)
                    .await
            }
            Environment::Testnet | Environment::Mainnet => {
                if args.offline {
                    report(service.status()).map_err(RunError::Status)?;
                    return local::run(
                        listener,
                        args.environment,
                        shutdown,
                        LocalBackend::OfflineUnavailable,
                        reports,
                    )
                    .await
                    .map_err(RunError::Ipc);
                }

                let env = live_env.expect("live environment");
                let trader_id = TraderId::from(match args.environment {
                    Environment::Mainnet => "TRADER-MAINNET",
                    _ => "TRADER-TESTNET",
                });
                let account_id = nautilus_model::identifiers::AccountId::from(
                    format!("{primary_venue}-001").as_str(),
                );
                let cfg = LiveNodeHostConfig {
                    trader_id,
                    venue: primary_venue,
                    venue_env: env,
                    account_id,
                    credentials,
                    live_options: VenueLiveOptions {
                        environment: env,
                        account_id: Some(account_id),
                        connect_execution: args.execute,
                        ws_action_limit,
                        book_feed: args.book_feed,
                        ..VenueLiveOptions::default()
                    },
                    intent_db_path: args.execute.then(|| intent_db_path(args.environment)).flatten(),
                    max_order_notional: args.max_order_notional,
                    max_market_exposure: args.max_market_exposure,
                    clear_risk_limits: args.clear_risk_limits,
                    max_order_submit_rate: Some(max_order_submit_rate),
                    max_order_modify_rate: Some(max_order_modify_rate),
                };
                let host = LiveNodeHost::build(&registry, cfg)
                    .map_err(|e| RunError::Execution(args.environment, e.into()))?;

                run_hosted_live_node(
                    host,
                    listener,
                    args.environment,
                    args.execute,
                    shutdown,
                    &service,
                    reports,
                )
                .await
            }
        }
    }));

    drop(service);
    drop(runtime);
    let output = reporter.finish(result.is_ok()).map_err(RunError::Status);
    result.and(output)
}

/// Architecture Doc Section 3.1: single-threaded `LocalSet` coexistence of:
/// - Task A: `LiveNode::run_with_mode(NodeRunMode::Hosted)`
/// - Task B: `LocalListener` IPC + `VeloStrategySupervisor`
/// - Task C: Graceful shutdown coordinator (stop strategies -> close IPC -> `LiveNodeHandle::stop()`)
async fn run_hosted_live_node(
    host: LiveNodeHost,
    listener: LocalListener,
    environment: Environment,
    execute_enabled: bool,
    shutdown: impl std::future::Future<Output = io::Result<()>>,
    service: &Service,
    reports: crate::reporting::Reports,
) -> Result<(), RunError> {
    let status = service.status();
    let captured_err: std::cell::RefCell<Option<RunError>> = std::cell::RefCell::new(None);
    let err_slot = &captured_err;

    let host_res = host
        .run_hosted(|ctx| async move {
            tokio::pin!(shutdown);
            let ready_res = tokio::select! {
                res = &mut shutdown => {
                    if let Err(err) = res {
                        *err_slot.borrow_mut() = Some(RunError::ShutdownSetup(err));
                    }
                    return Ok(());
                }
                res = ctx.wait_until_running(std::time::Duration::from_secs(20)) => res,
            };
            if let Err(err) = ready_res {
                *err_slot.borrow_mut() = Some(RunError::Execution(environment, err.into()));
                return Ok(());
            }

            if let Err(err) = report(status) {
                *err_slot.borrow_mut() = Some(RunError::Status(err));
                return Ok(());
            }
            if execute_enabled && matches!(environment, Environment::Testnet | Environment::Mainnet)
            {
                let event = match environment {
                    Environment::Mainnet => "mainnet_execution_ready",
                    _ => "testnet_execution_ready",
                };
                if let Err(err) = report(&serde_json::json!({"event": event})) {
                    *err_slot.borrow_mut() = Some(RunError::Status(err));
                    return Ok(());
                }
            }

            if let Err(err) = local::run(
                listener,
                environment,
                shutdown,
                LocalBackend::Live {
                    ctx,
                    execute_enabled,
                },
                reports,
            )
            .await
            {
                *err_slot.borrow_mut() = Some(RunError::Ipc(err));
            }
            Ok(())
        })
        .await;

    if let Some(err) = captured_err.into_inner() {
        return Err(err);
    }
    host_res.map_err(|err| RunError::Execution(environment, err.into()))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_parses_ws_action_inflight_and_risk_rate_limits() {
        let args = Args::try_parse_from([
            "velod",
            "--environment",
            "testnet",
            "--execute",
            "--ws-action-inflight",
            "64",
            "--max-order-submit-rate",
            "500/00:00:01",
            "--max-order-modify-rate",
            "250/00:00:01",
        ])
        .unwrap();
        assert_eq!(args.ws_action_inflight, Some(64));
        assert_eq!(args.max_order_submit_rate.as_deref(), Some("500/00:00:01"));
        assert_eq!(args.max_order_modify_rate.as_deref(), Some("250/00:00:01"));
    }

    #[test]
    fn cli_rejects_invalid_rate_limit_or_out_of_range_inflight() {
        assert!(
            Args::try_parse_from([
                "velod",
                "--environment",
                "testnet",
                "--execute",
                "--ws-action-inflight",
                "101",
            ])
            .is_err()
        );
        assert!(
            Args::try_parse_from([
                "velod",
                "--environment",
                "testnet",
                "--max-order-submit-rate",
                "not-a-rate",
            ])
            .is_err()
        );
        assert!(
            Args::try_parse_from([
                "velod",
                "--environment",
                "testnet",
                "--max-order-modify-rate",
                "0/00:00:00",
            ])
            .is_err()
        );
    }

    #[test]
    fn default_rate_limit_validates_cleanly() {
        assert_eq!(
            validate_order_rate_limit(DEFAULT_ORDER_RATE_LIMIT).unwrap(),
            DEFAULT_ORDER_RATE_LIMIT
        );
    }
}
