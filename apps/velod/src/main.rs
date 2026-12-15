mod command;
mod local;
mod replay_manager;
mod reporting;
mod strategy_supervisor;

use std::{
    cell::RefCell,
    io,
    path::{Path, PathBuf},
    process::ExitCode,
    rc::Rc,
    sync::Arc,
};

use clap::Parser;
use nautilus_model::{
    identifiers::{AccountId, TraderId, Venue},
    types::Money,
};
use rust_decimal::Decimal;
use thiserror::Error;
use tokio::{
    runtime::Builder,
    sync::{mpsc, oneshot},
    task::LocalSet,
};
use velo_command::{
    data_dir::{
        current_ipc_namespace, ensure_private_dir, intent_db_path_in, legacy_cwd_intent_db_path,
        velo_data_dir,
    },
    ipc::{Endpoint, LocalListener},
    protocol::{
        CommandError, DEFAULT_ORDER_RATE_LIMIT, DaemonInfo, lossy_log_path,
        parse_adverse_price_bps, parse_risk_decimal, parse_spread_bps, validate_order_rate_limit,
    },
};
use velo_venues::{
    AccountProfile, BookFeedMode, CredentialsStore, DEFAULT_DMS_TIMEOUT_SECS,
    DEFAULT_WS_ACTION_LIMIT, MAX_WS_ACTION_LIMIT, MIN_DMS_TIMEOUT_SECS, VenueCredentials,
    VenueEnvironment, VenueLiveOptions, VenueRegistry,
};
use velod::{
    Environment, Service, ServiceError,
    intent_db::VeloIntentDatabase,
    live_host::{LiveNodeHost, LiveNodeHostConfig},
};

use crate::{
    local::{
        LiveConnectionPresets, LiveHostBuildRequest, LiveHostFactory, LiveHotSwapController,
        LocalBackend, new_shared_live_state,
    },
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

    /// Preset in-flight WebSocket action POSTs for live or testnet execution (default 24, range 1..=100; env: VELO_WS_ACTION_INFLIGHT), applied on `velo start --connect`. For 20ms+ live RTT, raising to ~64 slots avoids window saturation while staying below the venue 100-inflight cap.
    #[arg(long, conflicts_with = "offline", value_parser = clap::value_parser!(u16).range(1..=MAX_WS_ACTION_LIMIT as i64))]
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

    /// Preset opening order notional limit in the market's quote currency, applied on `velo start --connect`.
    #[arg(long, conflicts_with = "offline", value_parser = positive_decimal)]
    max_order_notional: Option<Decimal>,

    /// Preset gross opening exposure limit per market, applied on `velo start --connect`.
    #[arg(long, conflicts_with = "offline", value_parser = positive_decimal)]
    max_market_exposure: Option<Decimal>,

    /// Preset gross opening exposure limit across the entire account, applied on `velo start --connect`.
    #[arg(long, conflicts_with = "offline", value_parser = positive_decimal)]
    max_account_exposure: Option<Decimal>,

    /// Cap adverse opening prices in basis points (default 500, range 1..=9999).
    /// Hyperliquid native twapOrder has no limit-price field, so max_adverse_price_bps
    /// does not apply. Use LocalTwap (twap ... into <slices>) for per-slice protection.
    #[arg(long, conflicts_with = "offline", value_parser = adverse_price_bps)]
    max_adverse_price_bps: Option<u32>,

    /// Override abnormal wide-spread guard in basis points (default 200, range 1..=10000).
    #[arg(long, conflicts_with = "offline", value_parser = spread_bps)]
    max_spread_bps: Option<u32>,

    /// Clear the stored notional and exposure limits for the configured account when `velo start --connect` activates live trading.
    #[arg(long, conflicts_with = "offline", conflicts_with_all = ["max_order_notional", "max_market_exposure", "max_account_exposure"])]
    clear_risk_limits: bool,

    /// Account-wide Hyperliquid Dead-Man's Switch (`scheduleCancel`) timeout in seconds (default 30, minimum 15; pass 0 to disable).
    #[arg(long, conflicts_with = "offline", value_parser = dms_timeout_secs_parser)]
    dms_timeout_secs: Option<u64>,

    /// Stop when standard input closes, for use by a process supervisor.
    #[arg(long)]
    shutdown_on_stdin_eof: bool,
}

fn has_removed_execute_flag<'a>(args: impl IntoIterator<Item = &'a str>) -> bool {
    for arg in args {
        if arg == "--" {
            break;
        }
        if arg == "--execute" || arg.starts_with("--execute=") {
            return true;
        }
    }
    false
}

fn infer_environment_from_args<'a>(args: impl IntoIterator<Item = &'a str>) -> Option<Environment> {
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        if arg == "--" {
            break;
        }
        if let Some(value) = arg.strip_prefix("--environment=") {
            if let Ok(env) = value.parse::<Environment>() {
                return Some(env);
            }
        } else if arg == "--environment"
            && let Some(value) = iter.next()
            && let Ok(env) = value.parse::<Environment>()
        {
            return Some(env);
        }
    }
    None
}

fn removed_execute_message(environment: Option<Environment>) -> String {
    let connect_hint = match environment {
        Some(env @ (Environment::Testnet | Environment::Mainnet)) => {
            format!("`velo start --environment {env} --connect`")
        }
        _ => "`velo start --environment <testnet|mainnet> --connect`".to_owned(),
    };
    format!(
        "`--execute` has been removed. `testnet` and `mainnet` always start read-only by default; enable live trading with {connect_hint}."
    )
}

fn positive_decimal(input: &str) -> Result<Decimal, &'static str> {
    parse_risk_decimal(input).ok_or("Enter a positive decimal amount")
}

fn adverse_price_bps(input: &str) -> Result<u32, String> {
    parse_adverse_price_bps(input)
}

fn spread_bps(input: &str) -> Result<u32, String> {
    parse_spread_bps(input)
}

fn dms_timeout_secs_parser(input: &str) -> Result<u64, String> {
    let secs = input
        .trim()
        .parse::<u64>()
        .map_err(|_| "Enter 0 (disable) or an integer >= 15 seconds".to_owned())?;
    if secs != 0 && secs < MIN_DMS_TIMEOUT_SECS {
        return Err(format!(
            "DMS timeout must be 0 (disable) or at least {MIN_DMS_TIMEOUT_SECS} seconds"
        ));
    }
    Ok(secs)
}

#[derive(Debug, Error)]
enum RunError {
    #[error("could not initialize historical engine: {0}")]
    Historical(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("--clear-risk-limits requires a live account with persisted limits")]
    ReplayClearRiskLimits,
    #[error("--ws-action-inflight requires --environment testnet or mainnet")]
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
            Self::ReplayClearRiskLimits | Self::WsActionEnvironment | Self::InvalidConfig(_) => {
                "invalid_execution_environment"
            }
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
    // Do NOT pre-create a 0-byte DB file or open `-wal`/`-shm` sidecars read-write before
    // `VeloIntentDatabase::open` acquires `DbFileLock` and runs its locked read-only WAL-consistent
    // precheck; private permissions are enforced inside `VeloIntentDatabase::open` strictly AFTER
    // precheck succeeds.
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

struct ProductionLiveHostFactory {
    registry: Arc<VenueRegistry>,
    primary_venue: Venue,
    base_url_http: Option<String>,
    base_url_ws: Option<String>,
    scheduled_cancel_timeout_secs: Option<u64>,
}

impl LiveHostFactory for ProductionLiveHostFactory {
    fn load_credentials(&self, environment: Environment) -> Result<VenueCredentials, CommandError> {
        let env = venue_env(environment).ok_or_else(|| {
            CommandError::new(
                "live_environment_required",
                "`connect` is only supported in `testnet` or `mainnet` environments",
            )
        })?;
        let code = match environment {
            Environment::Mainnet => "mainnet_execution_init_failed",
            Environment::Testnet => "testnet_execution_init_failed",
            _ => "execution_init_failed",
        };
        CredentialsStore::new()
            .load(self.primary_venue, env, &AccountProfile::default())
            .map_err(|err| CommandError::new(code, err.to_string()))
    }

    fn open_intent_db(
        &self,
        environment: Environment,
    ) -> Result<Option<VeloIntentDatabase>, CommandError> {
        let Some(path) = intent_db_path(environment)
            .map_err(|err| CommandError::new(err.code(), err.to_string()))?
        else {
            return Ok(None);
        };
        let account_id = AccountId::from(format!("{}-001", self.primary_venue).as_str());
        let db = VeloIntentDatabase::open(&path, environment, account_id)
            .map_err(|err| CommandError::new(err.code(), err.to_string()))?;
        let code = match environment {
            Environment::Mainnet => "mainnet_execution_init_failed",
            Environment::Testnet => "testnet_execution_init_failed",
            _ => "execution_init_failed",
        };
        db.load_risk_settings().map_err(|err| {
            let err_code = err
                .downcast_ref::<velod::IntentDbError>()
                .map_or(code, |e| e.code());
            CommandError::new(
                err_code,
                format!("failed to read persisted risk settings: {err}"),
            )
        })?;
        db.load_latest_nuke_task().map_err(|err| {
            let err_code = err
                .downcast_ref::<velod::IntentDbError>()
                .map_or(code, |e| e.code());
            CommandError::new(
                err_code,
                format!("failed to read persisted emergency stop state: {err}"),
            )
        })?;
        Ok(Some(db))
    }

    fn build_host(&self, req: LiveHostBuildRequest) -> Result<LiveNodeHost, CommandError> {
        let env = venue_env(req.environment).ok_or_else(|| {
            CommandError::new(
                "live_environment_required",
                "`connect` is only supported in `testnet` or `mainnet` environments",
            )
        })?;
        let trader_id = TraderId::from(match req.environment {
            Environment::Mainnet => "TRADER-MAINNET",
            _ => "TRADER-TESTNET",
        });
        let account_id = AccountId::from(format!("{}-001", self.primary_venue).as_str());
        let cfg = LiveNodeHostConfig {
            trader_id,
            venue: self.primary_venue,
            venue_env: env,
            account_id,
            credentials: req.credentials,
            live_options: VenueLiveOptions {
                environment: env,
                account_id: Some(account_id),
                connect_execution: req.connect_execution,
                ws_action_limit: req.ws_action_inflight,
                book_feed: req.book_feed,
                base_url_http: self.base_url_http.clone(),
                base_url_ws: self.base_url_ws.clone(),
                scheduled_cancel_timeout_secs: req
                    .connect_execution
                    .then_some(self.scheduled_cancel_timeout_secs)
                    .flatten(),
                ..VenueLiveOptions::default()
            },
            intent_db_path: None,
            preopened_intent_db: req.preopened_intent_db,
            max_order_notional: req.max_order_notional,
            max_market_exposure: req.max_market_exposure,
            max_account_exposure: req.max_account_exposure,
            max_adverse_price_bps: req.max_adverse_price_bps,
            max_spread_bps: req.max_spread_bps,
            clear_risk_limits: req.clear_risk_limits,
            defer_risk_limit_commit: req.defer_risk_limit_commit,
            max_order_submit_rate: Some(req.max_order_submit_rate),
            max_order_modify_rate: Some(req.max_order_modify_rate),
        };
        let code = match req.environment {
            Environment::Mainnet => "mainnet_execution_init_failed",
            Environment::Testnet => "testnet_execution_init_failed",
            _ => "execution_init_failed",
        };
        let mut host = LiveNodeHost::build(&self.registry, cfg)
            .map_err(|err| CommandError::new(code, err.to_string()))?;
        host.set_startup_deadline(req.startup_deadline);
        Ok(host)
    }
}

fn main() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(err) => {
            if matches!(
                err.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) {
                err.exit();
            }
            let raw_args: Vec<String> = std::env::args_os()
                .skip(1)
                .map(|a| a.to_string_lossy().into_owned())
                .collect();
            if has_removed_execute_flag(raw_args.iter().map(String::as_str)) {
                let env = infer_environment_from_args(raw_args.iter().map(String::as_str));
                eprintln!("velod [removed_flag]: {}", removed_execute_message(env));
                return ExitCode::from(2);
            }
            err.exit();
        }
    };
    match run(args) {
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

    if matches!(args.environment, Environment::Replay | Environment::Paper)
        && args.clear_risk_limits
    {
        return Err(RunError::ReplayClearRiskLimits);
    }

    let live_env = venue_env(args.environment);
    if args.ws_action_inflight.is_some() && live_env.is_none() {
        return Err(RunError::WsActionEnvironment);
    }
    let ws_action_limit = if live_env.is_some() && !args.offline {
        resolve_ws_action_inflight(args.ws_action_inflight)?
    } else {
        DEFAULT_WS_ACTION_LIMIT
    };
    let max_order_submit_rate =
        resolve_rate_limit(args.max_order_submit_rate, "VELO_MAX_ORDER_SUBMIT_RATE")?;
    let max_order_modify_rate =
        resolve_rate_limit(args.max_order_modify_rate, "VELO_MAX_ORDER_MODIFY_RATE")?;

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
        execute_enabled: false,
        offline: args.offline,
        book_feed: book_feed_label(args.book_feed).to_owned(),
        log_path: std::env::var_os("VELO_DAEMON_LOG_PATH")
            .as_deref()
            .and_then(lossy_log_path),
        max_order_notional: args.max_order_notional,
        max_market_exposure: args.max_market_exposure,
        max_account_exposure: args.max_account_exposure,
        max_adverse_price_bps: args.max_adverse_price_bps,
        max_spread_bps: args.max_spread_bps,
        max_order_submit_rate: uses_live_node.then(|| max_order_submit_rate.clone()),
        max_order_modify_rate: uses_live_node.then(|| max_order_modify_rate.clone()),
        ws_action_inflight: (live_env.is_some() && !args.offline).then_some(ws_action_limit),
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
                if args.max_account_exposure.is_some()
                    || args.max_adverse_price_bps.is_some()
                    || args.max_spread_bps.is_some()
                {
                    host.ctx
                        .risk_gate
                        .update_risk_settings(
                            |settings| {
                                settings.max_account_exposure = args.max_account_exposure;
                                settings.max_adverse_price_bps = args.max_adverse_price_bps;
                                settings.max_spread_bps = args.max_spread_bps;
                            },
                            None,
                            &[],
                        )
                        .map_err(|e| RunError::InvalidConfig(e.message))?;
                }

                run_hosted_paper_node(
                    host,
                    &mut listener,
                    args.environment,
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

                let (testnet_http_url, testnet_ws_url) = if args.environment == Environment::Testnet
                {
                    (
                        resolve_testnet_override_url("VELO_TESTNET_HTTP_URL", "http")?,
                        resolve_testnet_override_url("VELO_TESTNET_WS_URL", "ws")?,
                    )
                } else {
                    (None, None)
                };
                let presets = LiveConnectionPresets {
                    ws_action_inflight: ws_action_limit,
                    max_order_notional: args.max_order_notional,
                    max_market_exposure: args.max_market_exposure,
                    max_account_exposure: args.max_account_exposure,
                    max_adverse_price_bps: args.max_adverse_price_bps,
                    max_spread_bps: args.max_spread_bps,
                    clear_risk_limits: args.clear_risk_limits,
                    max_order_submit_rate,
                    max_order_modify_rate,
                    book_feed: args.book_feed,
                };
                let scheduled_cancel_timeout_secs = match args.dms_timeout_secs {
                    Some(0) => None,
                    Some(secs) => Some(secs),
                    None => Some(DEFAULT_DMS_TIMEOUT_SECS),
                };
                let factory = Box::new(ProductionLiveHostFactory {
                    registry: Arc::clone(&registry),
                    primary_venue,
                    base_url_http: testnet_http_url,
                    base_url_ws: testnet_ws_url,
                    scheduled_cancel_timeout_secs,
                });

                run_hot_swappable_live_node(
                    &mut listener,
                    args.environment,
                    presets,
                    factory,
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
    drop(runtime);
    let output = reporter.finish(result.is_ok()).map_err(RunError::Status);
    result.and(output)
}

/// Runs a fixed paper `LiveNodeHost` alongside `LocalListener` on the current `LocalSet`.
async fn run_hosted_paper_node(
    host: LiveNodeHost,
    listener: &mut LocalListener,
    environment: Environment,
    shutdown: impl std::future::Future<Output = io::Result<()>>,
    service: &Service,
    reports: crate::reporting::Reports,
    daemon_info: DaemonInfo,
) -> Result<(), RunError> {
    let status = service.status();
    let captured_err: RefCell<Option<RunError>> = RefCell::new(None);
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

            let state = new_shared_live_state(ctx, false, None);
            if let Err(err) = local::run(
                listener,
                environment,
                shutdown,
                LocalBackend::Live {
                    state,
                    hot_swap: None,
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

/// Runs an online `testnet` / `mainnet` daemon in read-only mode by default with single-process
/// in-place `LiveNodeHost` hot-swap for `connect` / `disconnect` while keeping `LocalListener`
/// continuously bound across transitions.
#[allow(clippy::too_many_arguments)]
async fn run_hot_swappable_live_node(
    listener: &mut LocalListener,
    environment: Environment,
    presets: LiveConnectionPresets,
    factory: Box<dyn LiveHostFactory>,
    shutdown: impl std::future::Future<Output = io::Result<()>>,
    service: &Service,
    reports: crate::reporting::Reports,
    daemon_info: DaemonInfo,
) -> Result<(), RunError> {
    let initial_req = LiveHostBuildRequest {
        environment,
        connect_execution: false,
        credentials: None,
        preopened_intent_db: None,
        ws_action_inflight: presets.ws_action_inflight,
        max_order_notional: None,
        max_market_exposure: None,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        clear_risk_limits: false,
        defer_risk_limit_commit: false,
        max_order_submit_rate: presets.max_order_submit_rate.clone(),
        max_order_modify_rate: presets.max_order_modify_rate.clone(),
        book_feed: presets.book_feed,
        startup_deadline: None,
    };
    let initial_host = factory
        .build_host(initial_req)
        .map_err(|err| RunError::Execution(environment, io::Error::other(err.message).into()))?;

    let (unexpected_exit_tx, unexpected_exit_rx) = mpsc::unbounded_channel();
    let (initial_ctx, mut initial_hosted) =
        initial_host.spawn_hosted(Some(unexpected_exit_tx.clone()));

    tokio::pin!(shutdown);
    let startup_timeout = factory.startup_timeout();
    let ready_res = tokio::select! {
        res = &mut shutdown => {
            drop(initial_ctx);
            let _ = initial_hosted.stop_and_dispose().await;
            return res.map_err(RunError::ShutdownSetup);
        }
        res = initial_hosted.wait_until_ready(&initial_ctx, startup_timeout) => res,
    };
    if let Err(err) = ready_res {
        drop(initial_ctx);
        let _ = initial_hosted.stop_and_dispose().await;
        return Err(RunError::Execution(environment, err.into()));
    }

    report(service.status()).map_err(RunError::Status)?;

    let state = new_shared_live_state(initial_ctx, false, Some(presets.ws_action_inflight));
    initial_hosted.arm_unexpected_exit();
    let hot_swap = Rc::new(LiveHotSwapController::new(
        environment,
        presets,
        factory,
        Rc::clone(&state),
        initial_hosted,
        Some(unexpected_exit_tx),
    ));

    let ipc_res = local::run_with_node_exit(
        listener,
        environment,
        shutdown,
        LocalBackend::Live {
            state: Rc::clone(&state),
            hot_swap: Some(Rc::clone(&hot_swap)),
        },
        reports,
        daemon_info,
        Some(unexpected_exit_rx),
    )
    .await
    .map_err(RunError::Ipc);

    let host_res = hot_swap
        .shutdown_active_host()
        .await
        .map_err(|err| RunError::Execution(environment, err.into()));

    ipc_res.and(host_res)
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
    fn cli_parses_preset_ws_action_inflight_and_risk_rate_limits_without_execute() {
        let args = Args::try_parse_from([
            "velod",
            "--environment",
            "testnet",
            "--ws-action-inflight",
            "64",
            "--max-order-submit-rate",
            "500/00:00:01",
            "--max-order-modify-rate",
            "250/00:00:01",
            "--max-order-notional",
            "1500",
            "--max-market-exposure",
            "6000",
        ])
        .unwrap();
        assert_eq!(args.ws_action_inflight, Some(64));
        assert_eq!(args.max_order_submit_rate.as_deref(), Some("500/00:00:01"));
        assert_eq!(args.max_order_modify_rate.as_deref(), Some("250/00:00:01"));
        assert_eq!(args.max_order_notional, Some(Decimal::from(1500)));
        assert_eq!(args.max_market_exposure, Some(Decimal::from(6000)));
    }

    #[test]
    fn cli_rejects_removed_execute_flag_and_omits_it_from_help() {
        assert!(Args::try_parse_from(["velod", "--execute"]).is_err());
        assert!(Args::try_parse_from(["velod", "--environment", "testnet", "--execute"]).is_err());
        assert!(has_removed_execute_flag([
            "--environment",
            "testnet",
            "--execute"
        ]));
        assert!(has_removed_execute_flag(["--execute=true"]));
        assert!(!has_removed_execute_flag(["--environment", "testnet"]));
        let msg = removed_execute_message(Some(Environment::Testnet));
        assert!(
            msg.contains("--execute") && msg.contains("connect"),
            "{msg}"
        );

        use clap::CommandFactory;
        let help = Args::command().render_help().to_string();
        assert!(
            !help.contains("--execute"),
            "unexpected --execute in velod help:\n{help}"
        );
    }

    #[test]
    fn cli_rejects_invalid_rate_limit_or_out_of_range_inflight() {
        assert!(
            Args::try_parse_from([
                "velod",
                "--environment",
                "testnet",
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
                "--offline",
                "--ws-action-inflight",
                "24",
            ])
            .is_err()
        );
        assert!(
            Args::try_parse_from([
                "velod",
                "--environment",
                "testnet",
                "--clear-risk-limits",
                "--max-order-notional",
                "100",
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

        // With a clean cwd (no legacy DB), path resolves cleanly WITHOUT pre-creating a 0-byte DB file.
        let namespaced = resolve_live_intent_db_path(
            Environment::Testnet,
            &data_dir,
            Some("ci-test"),
            &clean_cwd,
        )
        .unwrap()
        .unwrap();
        assert_eq!(namespaced, expected_ns_target);
        assert!(
            !namespaced.exists(),
            "resolve_live_intent_db_path must NOT pre-create a 0-byte DB file before locked precheck"
        );
        assert!(data_dir.join("state").is_dir());

        // Empty (0-byte) placeholder target file MUST STILL trip the legacy cwd guard!
        let target = data_dir.join("state").join("velo-testnet.sqlite3");
        std::fs::write(&target, b"").unwrap();
        let empty_err =
            resolve_live_intent_db_path(Environment::Testnet, &data_dir, None, &legacy_cwd)
                .unwrap_err();
        assert_eq!(empty_err.code(), "legacy_intent_db_migration_required");

        // An empty namespaced target placeholder also trips the legacy cwd guard.
        std::fs::write(&namespaced, b"").unwrap();
        let empty_ns_err = resolve_live_intent_db_path(
            Environment::Testnet,
            &data_dir,
            Some("ci-test"),
            &legacy_cwd,
        )
        .unwrap_err();
        assert_eq!(empty_ns_err.code(), "legacy_intent_db_migration_required");
        std::fs::remove_file(&namespaced).unwrap();

        // Migrated non-empty target DB + existing -wal/-shm sidecars pass without being mutated RW.
        let target_wal = data_dir.join("state").join("velo-testnet.sqlite3-wal");
        let target_shm = data_dir.join("state").join("velo-testnet.sqlite3-shm");
        std::fs::write(&target, b"migrated").unwrap();
        std::fs::write(&target_wal, b"wal").unwrap();
        std::fs::write(&target_shm, b"shm").unwrap();
        let resolved =
            resolve_live_intent_db_path(Environment::Testnet, &data_dir, None, &legacy_cwd)
                .unwrap()
                .unwrap();
        assert_eq!(resolved, target);
        assert_eq!(std::fs::read(&target).unwrap(), b"migrated");
        assert_eq!(std::fs::read(&target_wal).unwrap(), b"wal");
        assert_eq!(std::fs::read(&target_shm).unwrap(), b"shm");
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
            // Opening a fresh DB enforces 0o600 permissions strictly inside VeloIntentDatabase::open.
            let opened = VeloIntentDatabase::open(
                &namespaced,
                Environment::Testnet,
                AccountId::from("HYPERLIQUID-001"),
            )
            .unwrap();
            assert_eq!(
                std::fs::metadata(&namespaced).unwrap().permissions().mode() & 0o777,
                0o600
            );
            drop(opened);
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
