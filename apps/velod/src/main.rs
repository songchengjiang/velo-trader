mod command;
mod local;
mod replay_manager;
mod reporting;
mod strategy_supervisor;

use std::{
    io,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
};

use clap::Parser;
use nautilus_model::{identifiers::TraderId, types::Money};
use rust_decimal::Decimal;
use thiserror::Error;
use tokio::{runtime::Builder, sync::oneshot, task::LocalSet};
use velo_command::{
    data_dir::{
        current_ipc_namespace, ensure_private_dir, ensure_private_file,
        ensure_private_file_if_exists, intent_db_path_in, legacy_cwd_intent_db_path, velo_data_dir,
    },
    ipc::{Endpoint, LocalListener},
    protocol::{
        DEFAULT_ORDER_RATE_LIMIT, DaemonInfo, lossy_log_path, parse_risk_decimal,
        validate_order_rate_limit,
    },
};
use velo_venues::{
    AccountProfile, BookFeedMode, CredentialsStore, DEFAULT_WS_ACTION_LIMIT, MAX_WS_ACTION_LIMIT,
    VenueEnvironment, VenueLiveOptions, VenueRegistry,
};
use velod::{
    Environment, Service, ServiceError,
    live_host::{LiveNodeHost, LiveNodeHostConfig},
};

use crate::{
    local::LocalBackend,
    replay_manager::ReplayJobManager,
    reporting::{Reporter, report},
};

#[derive(Parser)]
#[command(version, about = "Run the local Velo trading service")]
struct Args {
    /// Select the isolated environment (paper, testnet, mainnet, or replay).
    #[arg(long, default_value_t)]
    environment: Environment,

    /// Disable public market data and exchange execution.
    #[arg(long)]
    offline: bool,

    /// Enable exchange execution in testnet or mainnet.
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
    parse_risk_decimal(input).ok_or("Enter a positive decimal amount")
}

#[derive(Debug, Error)]
enum RunError {
    #[error("could not initialize historical engine: {0}")]
    Historical(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("--execute requires --environment testnet, mainnet, or replay")]
    ExecutionEnvironment,
    #[error("--clear-risk-limits requires a live account with persisted limits")]
    ReplayClearRiskLimits,
    #[error("--ws-action-inflight requires live or testnet execution")]
    WsActionEnvironment,
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error(
        "found legacy {environment} intent database at '{}' while '{}' is missing or empty; refusing to create an empty database and risk losing pending order recovery state. Move the legacy database (and any -wal/-shm files) to '{}' before restarting",
        legacy_path.display(),
        target_path.display(),
        target_path.display()
    )]
    LegacyIntentDb {
        environment: Environment,
        legacy_path: PathBuf,
        target_path: PathBuf,
    },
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
            Self::LegacyIntentDb { .. } => "legacy_intent_db_migration_required",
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
        Environment::Paper | Environment::Replay => None,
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
        return validate_order_rate_limit(&value).map_err(RunError::InvalidConfig);
    }
    if let Ok(raw) = std::env::var(env_var)
        && !raw.trim().is_empty()
    {
        return validate_order_rate_limit(&raw)
            .map_err(|e| RunError::InvalidConfig(format!("{env_var}: {e}")));
    }
    Ok(DEFAULT_ORDER_RATE_LIMIT.to_owned())
}

fn validate_testnet_override_url(
    env_var: &str,
    raw: &str,
    expected_scheme: &str,
) -> Result<String, RunError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed
            .chars()
            .any(|ch| ch.is_control() || ch.is_whitespace() || ch == '\\')
    {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} must be a valid {expected_scheme}:// loopback URL with an explicit port"
        )));
    }
    let Some((scheme, after_scheme)) = trimmed.split_once("://") else {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} must use the {expected_scheme}:// scheme"
        )));
    };
    if !scheme.eq_ignore_ascii_case(expected_scheme) {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} must use the {expected_scheme}:// scheme (got {scheme}://)"
        )));
    }
    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    let suffix = &after_scheme[authority_end..];
    if !suffix.is_empty() && !suffix.starts_with('/') {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} path must start with '/' when present"
        )));
    }
    if authority.is_empty() || authority.contains('@') {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} must not contain userinfo and must specify a loopback host and port"
        )));
    }
    let (host, port_str) = if let Some(rest) = authority.strip_prefix('[') {
        let Some((ipv6_host, after_bracket)) = rest.split_once(']') else {
            return Err(RunError::InvalidConfig(format!(
                "{env_var} has an invalid IPv6 host literal"
            )));
        };
        let Some(port_part) = after_bracket.strip_prefix(':') else {
            return Err(RunError::InvalidConfig(format!(
                "{env_var} must include an explicit numeric port"
            )));
        };
        (format!("[{ipv6_host}]"), port_part)
    } else {
        let Some((host_part, port_part)) = authority.split_once(':') else {
            return Err(RunError::InvalidConfig(format!(
                "{env_var} must include an explicit numeric port"
            )));
        };
        if port_part.contains(':') {
            return Err(RunError::InvalidConfig(format!(
                "{env_var} has an invalid host:port authority"
            )));
        }
        (host_part.to_ascii_lowercase(), port_part)
    };
    if !matches!(host.as_str(), "127.0.0.1" | "localhost" | "[::1]") {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} host must be a local loopback address (127.0.0.1, localhost, or [::1])"
        )));
    }
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} must include an explicit numeric port in 1..=65535"
        )));
    }
    let port: u16 = port_str.parse().map_err(|_| {
        RunError::InvalidConfig(format!(
            "{env_var} port must be a valid integer in 1..=65535"
        ))
    })?;
    if port == 0 {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} port must be in 1..=65535"
        )));
    }
    Ok(format!("{expected_scheme}://{host}:{port}{suffix}"))
}

fn resolve_testnet_override_url(
    env_var: &str,
    expected_scheme: &str,
) -> Result<Option<String>, RunError> {
    let Some(raw) = std::env::var(env_var)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
    else {
        return Ok(None);
    };
    validate_testnet_override_url(env_var, &raw, expected_scheme).map(Some)
}

fn book_feed_label(mode: BookFeedMode) -> &'static str {
    match mode {
        BookFeedMode::Snapshot => "l2Book",
        BookFeedMode::Compact => "l2",
    }
}

fn resolve_live_intent_db_path(
    environment: Environment,
    data_dir: &Path,
    namespace: Option<&str>,
    cwd: &Path,
) -> Result<Option<PathBuf>, RunError> {
    if !matches!(environment, Environment::Testnet | Environment::Mainnet) {
        return Ok(None);
    }
    let target_path = intent_db_path_in(data_dir, environment, namespace)
        .map_err(|e| RunError::InvalidConfig(format!("failed to resolve intent DB path: {e}")))?;
    let target_initialized = match std::fs::metadata(&target_path) {
        Ok(meta) => meta.len() > 0,
        Err(e) if e.kind() == io::ErrorKind::NotFound => false,
        Err(e) => {
            return Err(RunError::InvalidConfig(format!(
                "failed to inspect intent DB {}: {e}",
                target_path.display()
            )));
        }
    };
    if !target_initialized && let Some(legacy_path) = legacy_cwd_intent_db_path(cwd, environment) {
        let legacy_exists = legacy_path.try_exists().map_err(|e| {
            RunError::InvalidConfig(format!(
                "failed to inspect legacy intent DB {}: {e}",
                legacy_path.display()
            ))
        })?;
        if legacy_exists {
            return Err(RunError::LegacyIntentDb {
                environment,
                legacy_path,
                target_path,
            });
        }
    }
    ensure_private_dir(data_dir).map_err(|e| {
        RunError::InvalidConfig(format!(
            "failed to create data directory {}: {e}",
            data_dir.display()
        ))
    })?;
    if let Some(parent) = target_path.parent() {
        ensure_private_dir(parent).map_err(|e| {
            RunError::InvalidConfig(format!(
                "failed to create state directory {}: {e}",
                parent.display()
            ))
        })?;
    }
    ensure_private_file(&target_path).map_err(|e| {
        RunError::InvalidConfig(format!(
            "failed to prepare private intent DB {}: {e}",
            target_path.display()
        ))
    })?;
    for suffix in ["-wal", "-shm"] {
        let mut sidecar = target_path.as_os_str().to_os_string();
        sidecar.push(suffix);
        let sidecar_path = PathBuf::from(sidecar);
        ensure_private_file_if_exists(&sidecar_path).map_err(|e| {
            RunError::InvalidConfig(format!(
                "failed to secure intent DB sidecar {}: {e}",
                sidecar_path.display()
            ))
        })?;
    }
    Ok(Some(target_path))
}

fn intent_db_path(environment: Environment) -> Result<Option<PathBuf>, RunError> {
    if !matches!(environment, Environment::Testnet | Environment::Mainnet) {
        return Ok(None);
    }
    let data_dir = velo_data_dir()
        .map_err(|e| RunError::InvalidConfig(format!("failed to resolve Velo data dir: {e}")))?;
    let namespace = current_ipc_namespace()
        .map_err(|e| RunError::InvalidConfig(format!("invalid VELO_IPC_NAMESPACE: {e}")))?;
    let cwd = std::env::current_dir()
        .map_err(|e| RunError::InvalidConfig(format!("failed to read current directory: {e}")))?;
    resolve_live_intent_db_path(environment, &data_dir, namespace.as_deref(), &cwd)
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

    if args.environment == Environment::Replay && args.clear_risk_limits {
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

    let credentials = if args.execute && args.environment != Environment::Replay {
        let env = live_env.ok_or(RunError::ExecutionEnvironment)?;
        let creds = CredentialsStore::new()
            .load(primary_venue, env, &AccountProfile::default())
            .map_err(|e| RunError::Execution(args.environment, e.into()))?;
        Some(creds)
    } else {
        None
    };

    let paper_fixture_sim = std::env::var_os("VELO_PAPER_SIM")
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let uses_live_node = match args.environment {
        Environment::Replay => false,
        Environment::Paper => !args.offline || paper_fixture_sim,
        Environment::Testnet | Environment::Mainnet => !args.offline,
    };

    let daemon_info = DaemonInfo {
        pid: std::process::id(),
        environment: args.environment,
        execute_enabled: args.execute,
        offline: args.offline,
        book_feed: book_feed_label(args.book_feed).to_owned(),
        log_path: std::env::var_os("VELO_DAEMON_LOG_PATH")
            .as_deref()
            .and_then(lossy_log_path),
        max_order_notional: args.max_order_notional,
        max_market_exposure: args.max_market_exposure,
        max_order_submit_rate: uses_live_node.then(|| max_order_submit_rate.clone()),
        max_order_modify_rate: uses_live_node.then(|| max_order_modify_rate.clone()),
        ws_action_inflight: (live_env.is_some() && args.execute).then_some(ws_action_limit),
        db_health: None,
    };

    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(RunError::ShutdownSetup)?;

    let mut listener = {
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

    let local_set = LocalSet::new();
    let result = runtime.block_on(local_set.run_until(async {
        let signals = Signals::register().map_err(RunError::ShutdownSetup)?;
        let shutdown = wait_for_shutdown(signals, stdin_eof);

        match args.environment {
            Environment::Replay => {
                let jobs = Arc::new(
                    ReplayJobManager::new(
                        Arc::clone(&registry),
                        reports.clone(),
                        args.max_order_notional,
                        args.max_market_exposure,
                    )
                    .map_err(|e| RunError::Historical(e.into()))?,
                );
                report(service.status()).map_err(RunError::Status)?;
                local::run(
                    &mut listener,
                    args.environment,
                    shutdown,
                    LocalBackend::Historical(jobs),
                    reports,
                    daemon_info,
                )
                .await
                .map_err(RunError::Ipc)
            }
            Environment::Paper => {
                if args.offline && !paper_fixture_sim {
                    // Offline dry-run + deterministic 3-tick fixture mode (preserves step_01/step_02)
                    report(service.status()).map_err(RunError::Status)?;
                    return local::run(
                        &mut listener,
                        args.environment,
                        shutdown,
                        LocalBackend::OfflinePaperFixture,
                        reports,
                        daemon_info,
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

                run_hosted_live_node(
                    host,
                    &mut listener,
                    args.environment,
                    true,
                    shutdown,
                    &service,
                    reports,
                    daemon_info,
                )
                .await
            }
            Environment::Testnet | Environment::Mainnet => {
                if args.offline {
                    report(service.status()).map_err(RunError::Status)?;
                    return local::run(
                        &mut listener,
                        args.environment,
                        shutdown,
                        LocalBackend::OfflineUnavailable,
                        reports,
                        daemon_info,
                    )
                    .await
                    .map_err(RunError::Ipc);
                }

                let env = live_env.expect("live environment");
                let live_intent_db_path = if args.execute {
                    intent_db_path(args.environment)?
                } else {
                    None
                };
                let trader_id = TraderId::from(match args.environment {
                    Environment::Mainnet => "TRADER-MAINNET",
                    _ => "TRADER-TESTNET",
                });
                let account_id = nautilus_model::identifiers::AccountId::from(
                    format!("{primary_venue}-001").as_str(),
                );
                let (testnet_http_url, testnet_ws_url) = if args.environment == Environment::Testnet
                {
                    (
                        resolve_testnet_override_url("VELO_TESTNET_HTTP_URL", "http")?,
                        resolve_testnet_override_url("VELO_TESTNET_WS_URL", "ws")?,
                    )
                } else {
                    (None, None)
                };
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
                        base_url_http: testnet_http_url,
                        base_url_ws: testnet_ws_url,
                        ..VenueLiveOptions::default()
                    },
                    intent_db_path: live_intent_db_path,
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
                    &mut listener,
                    args.environment,
                    args.execute,
                    shutdown,
                    &service,
                    reports,
                    daemon_info,
                )
                .await
            }
        }
    }));

    drop(local_set);
    drop(listener);
    drop(service);
    drop(runtime);
    let output = reporter.finish(result.is_ok()).map_err(RunError::Status);
    result.and(output)
}

/// Architecture Doc Section 3.1: single-threaded `LocalSet` coexistence of:
/// - Task A: `LiveNode::run_with_mode(NodeRunMode::Hosted)`
/// - Task B: `LocalListener` IPC + `VeloStrategySupervisor`
/// - Task C: Graceful shutdown coordinator (stop strategies -> close IPC -> `LiveNodeHandle::stop()`)
#[allow(clippy::too_many_arguments)]
async fn run_hosted_live_node(
    host: LiveNodeHost,
    listener: &mut LocalListener,
    environment: Environment,
    execute_enabled: bool,
    shutdown: impl std::future::Future<Output = io::Result<()>>,
    service: &Service,
    reports: crate::reporting::Reports,
    daemon_info: DaemonInfo,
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
                daemon_info,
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
        // Canonicalize 60s/60m intervals whose summed duration is > 0.
        let args = Args::try_parse_from([
            "velod",
            "--environment",
            "testnet",
            "--max-order-submit-rate",
            "100/00:00:60",
            "--max-order-modify-rate",
            "100/00:60:00",
        ])
        .unwrap();
        assert_eq!(args.max_order_submit_rate.as_deref(), Some("100/00:01:00"));
        assert_eq!(args.max_order_modify_rate.as_deref(), Some("100/01:00:00"));
        assert_eq!(
            resolve_rate_limit(
                Some("100/00:00:60".to_owned()),
                "VELO_MAX_ORDER_SUBMIT_RATE"
            )
            .unwrap(),
            "100/00:01:00"
        );
        // Preserve backward compatibility for single optional leading `+` prefixes.
        let signed_args = Args::try_parse_from([
            "velod",
            "--environment",
            "testnet",
            "--max-order-submit-rate",
            "100/+00:00:01",
            "--max-order-modify-rate",
            "+100/+00:+00:+60",
        ])
        .unwrap();
        assert_eq!(
            signed_args.max_order_submit_rate.as_deref(),
            Some("100/00:00:01")
        );
        assert_eq!(
            signed_args.max_order_modify_rate.as_deref(),
            Some("100/00:01:00")
        );
        assert_eq!(
            resolve_rate_limit(
                Some("+100/+00:+60:+00".to_owned()),
                "VELO_MAX_ORDER_MODIFY_RATE"
            )
            .unwrap(),
            "100/01:00:00"
        );
        assert!(
            resolve_rate_limit(
                Some("++100/00:00:01".to_owned()),
                "VELO_MAX_ORDER_SUBMIT_RATE"
            )
            .is_err()
        );
    }

    #[test]
    fn live_intent_db_uses_data_dir_and_guards_against_unmigrated_legacy_cwd_db() {
        let root = tempfile::tempdir().unwrap();
        let data_dir = root.path().join("data");
        let legacy_cwd = root.path().join("work-with-legacy");
        let clean_cwd = root.path().join("work-clean");
        std::fs::create_dir_all(&legacy_cwd).unwrap();
        std::fs::create_dir_all(&clean_cwd).unwrap();

        // Non-live environments do not use an intent DB.
        assert_eq!(
            resolve_live_intent_db_path(Environment::Paper, &data_dir, None, &legacy_cwd).unwrap(),
            None
        );

        // Legacy file in cwd without target DB -> fail fast for BOTH default and namespaced runs.
        let legacy = legacy_cwd.join(".velo-testnet.sqlite3");
        std::fs::write(&legacy, b"legacy-sqlite-sentinel").unwrap();

        let err = resolve_live_intent_db_path(Environment::Testnet, &data_dir, None, &legacy_cwd)
            .unwrap_err();
        assert_eq!(err.code(), "legacy_intent_db_migration_required");
        let msg = err.to_string();
        assert!(msg.contains(".velo-testnet.sqlite3"), "{msg}");
        assert!(msg.contains("velo-testnet.sqlite3"), "{msg}");
        assert!(!data_dir.join("state").join("velo-testnet.sqlite3").exists());

        // Namespaced launches MUST NOT bypass the legacy cwd guard when the target DB is absent.
        let ns_err = resolve_live_intent_db_path(
            Environment::Testnet,
            &data_dir,
            Some("ci-test"),
            &legacy_cwd,
        )
        .unwrap_err();
        assert_eq!(ns_err.code(), "legacy_intent_db_migration_required");
        let expected_ns_target =
            intent_db_path_in(&data_dir, Environment::Testnet, Some("ci-test")).unwrap();
        assert!(!expected_ns_target.exists());

        // With a clean cwd (no legacy DB), fresh namespaced DB is created privately.
        let namespaced = resolve_live_intent_db_path(
            Environment::Testnet,
            &data_dir,
            Some("ci-test"),
            &clean_cwd,
        )
        .unwrap()
        .unwrap();
        assert_eq!(namespaced, expected_ns_target);
        assert!(namespaced.is_file());
        assert!(data_dir.join("state").is_dir());

        // Empty (0-byte) placeholder target file MUST STILL trip the legacy cwd guard!
        let target = data_dir.join("state").join("velo-testnet.sqlite3");
        std::fs::write(&target, b"").unwrap();
        let empty_err =
            resolve_live_intent_db_path(Environment::Testnet, &data_dir, None, &legacy_cwd)
                .unwrap_err();
        assert_eq!(empty_err.code(), "legacy_intent_db_migration_required");

        // An empty namespaced target placeholder also trips the legacy cwd guard.
        let empty_ns_err = resolve_live_intent_db_path(
            Environment::Testnet,
            &data_dir,
            Some("ci-test"),
            &legacy_cwd,
        )
        .unwrap_err();
        assert_eq!(empty_ns_err.code(), "legacy_intent_db_migration_required");

        // Migrated non-empty target DB + existing -wal/-shm sidecars pass and are normalized.
        let target_wal = data_dir.join("state").join("velo-testnet.sqlite3-wal");
        let target_shm = data_dir.join("state").join("velo-testnet.sqlite3-shm");
        std::fs::write(&target, b"migrated").unwrap();
        std::fs::write(&target_wal, b"wal").unwrap();
        std::fs::write(&target_shm, b"shm").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for p in [&target, &target_wal, &target_shm] {
                std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o644)).unwrap();
            }
        }
        let resolved =
            resolve_live_intent_db_path(Environment::Testnet, &data_dir, None, &legacy_cwd)
                .unwrap()
                .unwrap();
        assert_eq!(resolved, target);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&data_dir).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                std::fs::metadata(data_dir.join("state"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
            for p in [&namespaced, &target, &target_wal, &target_shm] {
                assert_eq!(
                    std::fs::metadata(p).unwrap().permissions().mode() & 0o777,
                    0o600
                );
            }
        }
    }

    #[test]
    fn testnet_override_url_validation_rejects_userinfo_wrong_scheme_missing_port_and_remote_hosts()
    {
        for (url, expected_scheme, expected_canonical) in [
            ("http://127.0.0.1:8080", "http", "http://127.0.0.1:8080"),
            (
                "http://localhost:9001/info",
                "http",
                "http://localhost:9001/info",
            ),
            ("http://[::1]:8080", "http", "http://[::1]:8080"),
            ("ws://127.0.0.1:8081/ws", "ws", "ws://127.0.0.1:8081/ws"),
            ("ws://localhost:8081/ws", "ws", "ws://localhost:8081/ws"),
            ("ws://[::1]:8081/ws", "ws", "ws://[::1]:8081/ws"),
        ] {
            let validated = validate_testnet_override_url("VELO_TESTNET_URL", url, expected_scheme)
                .unwrap_or_else(|err| panic!("expected valid URL {url:?}, got error: {err}"));
            assert_eq!(validated, expected_canonical);
        }

        for (url, expected_scheme, reason) in [
            ("http://127.0.0.1:@remote.host", "http", "userinfo bypass"),
            (
                "http://127.0.0.1:8080@remote.host",
                "http",
                "userinfo with port bypass",
            ),
            ("http://user:pass@127.0.0.1:8080", "http", "userinfo"),
            ("ws://127.0.0.1:8080/ws", "http", "ws scheme for HTTP"),
            ("http://127.0.0.1:8080", "ws", "http scheme for WS"),
            ("https://127.0.0.1:8080", "http", "https scheme"),
            ("wss://127.0.0.1:8080/ws", "ws", "wss scheme"),
            ("http://127.0.0.1", "http", "missing port"),
            ("http://localhost", "http", "missing port on localhost"),
            ("http://[::1]", "http", "missing port on ipv6"),
            ("http://127.0.0.1:", "http", "empty port"),
            ("http://127.0.0.1:0", "http", "zero port"),
            ("http://127.0.0.1:99999", "http", "out of range port"),
            ("http://127.0.0.1:abc", "http", "non-numeric port"),
            ("http://example.com:8080", "http", "remote host"),
            (
                "http://127.0.0.1.evil.com:8080",
                "http",
                "lookalike remote host",
            ),
            ("http://[::2]:8080", "http", "non-loopback ipv6"),
            ("http://127.0.0.1:8080\\@evil", "http", "backslash"),
        ] {
            let err = validate_testnet_override_url("VELO_TESTNET_URL", url, expected_scheme)
                .expect_err(&format!("expected rejection for {reason} ({url:?})"));
            assert!(
                matches!(err, RunError::InvalidConfig(_)),
                "expected RunError::InvalidConfig for {reason} ({url:?}), got {err:?}"
            );
        }
    }
}
