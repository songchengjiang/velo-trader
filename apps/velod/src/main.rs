mod backtest_service;
mod command;
mod local;
mod reporting;
mod strategies;

use std::{io, process::ExitCode, time::Duration};

use clap::{CommandFactory, FromArgMatches, Parser, parser::ValueSource};
use nautilus_model::{
    identifiers::{AccountId, TraderId},
    types::Money,
};
use rust_decimal::Decimal;
use thiserror::Error;
use tokio::{
    runtime::{Builder, Runtime},
    sync::{mpsc, oneshot},
    task::LocalSet,
};
use velo_command::{
    ipc::{Endpoint, LocalListener},
    protocol::{
        DEFAULT_ORDER_RATE_LIMIT, DaemonInfo, lossy_log_path, parse_adverse_price_bps,
        parse_risk_decimal, parse_spread_bps, validate_order_rate_limit,
    },
};
use velo_storage::{AuditLog, RiskConfigStore};
use velo_venues::{
    AccountProfile, BookFeedMode, CredentialsStore, DEFAULT_DMS_TIMEOUT_SECS,
    DEFAULT_WS_ACTION_LIMIT, HyperliquidAdapter, HyperliquidLiveOptions, MAX_WS_ACTION_LIMIT,
    MIN_DMS_TIMEOUT_SECS, VenueCredentials, VenueEnvironment,
};
use velod::{
    Environment, Service, ServiceError,
    live_host::{LiveNodeHost, LiveNodeHostConfig},
    risk_guard::{LiveRiskSupervisor, RiskLimitUpdate},
};

use crate::{
    local::{LocalBackend, new_shared_live_state},
    reporting::{Report, Reporter, report},
};

const NODE_STARTUP_TIMEOUT: Duration = Duration::from_secs(40);

#[derive(Parser)]
#[command(version, about = "Run the local Velo trading service")]
struct Args {
    /// Print the compiled transport policy as JSON and exit without starting a service.
    #[arg(long, exclusive = true)]
    build_info: bool,
    /// Select the isolated environment (backtest, paper, testnet, or mainnet).
    #[arg(long, default_value_t)]
    environment: Environment,
    /// Stop the backtest service after this many idle seconds (0 disables).
    #[arg(long, default_value_t = 300)]
    idle_timeout_secs: u64,
    /// Enable live order execution on testnet or mainnet (omit for read-only market data).
    #[arg(long, conflicts_with = "offline")]
    live: bool,
    /// Disable public market data and exchange execution.
    #[arg(long)]
    offline: bool,
    /// In-flight WebSocket action POSTs for live or testnet execution (default 64, range 1..=96; env: VELO_WS_ACTION_INFLIGHT).
    #[arg(long, conflicts_with = "offline", value_parser = clap::value_parser!(u16).range(1..=MAX_WS_ACTION_LIMIT as i64))]
    ws_action_inflight: Option<u16>,
    /// Comma-separated builder DEXes, or default for the default DEX only (VELO_PERP_DEXES).
    #[arg(long, conflicts_with = "offline")]
    pub perp_dexes: Option<String>,
    /// Maximum order submission rate counted per order leg as `<limit>/<HH:MM:SS>` (default 100/00:00:01; env: VELO_MAX_ORDER_SUBMIT_RATE).
    #[arg(long, value_parser = validate_order_rate_limit)]
    max_order_submit_rate: Option<String>,
    /// Maximum order modification rate as `<limit>/<HH:MM:SS>` (default 100/00:00:01; env: VELO_MAX_ORDER_MODIFY_RATE).
    #[arg(long, value_parser = validate_order_rate_limit)]
    max_order_modify_rate: Option<String>,
    /// Order book feed (compact `l2` updates or `l2Book` snapshots).
    #[arg(long, default_value_t)]
    book_feed: BookFeedMode,
    /// Opening order notional limit in the market's quote currency.
    #[arg(long, conflicts_with = "offline", value_parser = positive_decimal)]
    max_order_notional: Option<Decimal>,
    /// Gross opening exposure limit per market.
    #[arg(long, conflicts_with = "offline", value_parser = positive_decimal)]
    max_market_exposure: Option<Decimal>,
    /// Gross opening exposure limit across the entire account.
    #[arg(long, conflicts_with = "offline", value_parser = positive_decimal)]
    max_account_exposure: Option<Decimal>,
    /// Cap adverse opening prices in basis points (default 500, range 1..=9999).
    #[arg(long, conflicts_with = "offline", value_parser = parse_adverse_price_bps)]
    max_adverse_price_bps: Option<u32>,
    /// Override abnormal wide-spread guard in basis points (default 200, range 1..=10000).
    #[arg(long, conflicts_with = "offline", value_parser = parse_spread_bps)]
    max_spread_bps: Option<u32>,
    /// Clear the stored notional and exposure limits for the configured account at startup.
    #[arg(long, conflicts_with = "offline", conflicts_with_all = ["max_order_notional", "max_market_exposure", "max_account_exposure"])]
    clear_risk_limits: bool,
    /// Account-wide DMS is off by default (0). Set >=15 seconds to require confirmation before opening.
    #[arg(long, conflicts_with = "offline", value_parser = dms_timeout_secs_parser)]
    dms_timeout_secs: Option<u64>,
    /// Maximum daily loss auto-halt threshold in USDC.
    #[arg(long, conflicts_with = "offline", value_parser = positive_decimal)]
    max_daily_loss: Option<Decimal>,
    /// Maximum peak-to-trough drawdown percentage auto-halt threshold (0..100].
    #[arg(long, conflicts_with = "offline", value_parser = positive_drawdown_pct)]
    max_drawdown_pct: Option<Decimal>,
    /// Maximum open non-reduce-only orders across the account.
    #[arg(long, conflicts_with = "offline", value_parser = positive_usize)]
    max_open_orders: Option<usize>,
    /// Maximum order cancellation rate as `<limit>/<HH:MM:SS>`.
    #[arg(long, conflicts_with = "offline", value_parser = validate_order_rate_limit)]
    max_cancel_rate: Option<String>,
    /// Default order TTL in milliseconds translated to Hyperliquid `expiresAfter`.
    #[arg(long, conflicts_with = "offline")]
    default_order_ttl_ms: Option<u64>,
    /// Use Hyperliquid Mainnet read-only public WebSocket market data for Paper mode.
    #[arg(long, conflicts_with = "offline")]
    mainnet_data: bool,
    /// Stop when standard input closes (paper, testnet and mainnet only).
    #[arg(long)]
    shutdown_on_stdin_eof: bool,
}

fn parse_service_args(
    input: impl IntoIterator<Item = impl Into<std::ffi::OsString> + Clone>,
) -> Result<Args, clap::Error> {
    let mut command = Args::command();
    let matches = command.try_get_matches_from_mut(input)?;
    let args = Args::from_arg_matches(&matches)?;
    if args.environment == Environment::Backtest {
        // The CLI starts this service with null stdin and manages it by IPC.
        // Only accept options consumed by the backtest branch. In particular,
        // an explicit --book-feed l2 is different from clap's implicit default.
        let unsupported = command
            .get_arguments()
            .filter(|arg| {
                matches.value_source(arg.get_id().as_str()) == Some(ValueSource::CommandLine)
            })
            .filter_map(|arg| arg.get_long())
            .filter(|name| !matches!(*name, "environment" | "idle-timeout-secs"))
            .map(|name| format!("--{name}"))
            .collect::<Vec<_>>();
        if !unsupported.is_empty() {
            return Err(command.error(
                clap::error::ErrorKind::ArgumentConflict,
                format!(
                    "{} cannot be used with --environment backtest. Use --idle-timeout-secs or `velo stop --environment backtest` for shutdown.",
                    unsupported.join(", ")
                ),
            ));
        }
    }
    Ok(args)
}

fn positive_drawdown_pct(input: &str) -> Result<Decimal, String> {
    let v = parse_risk_decimal(input)
        .ok_or_else(|| "expected a percentage within (0, 100]".to_owned())?;
    if v > Decimal::from(100) {
        return Err("expected a percentage within (0, 100]".to_owned());
    }
    Ok(v)
}

fn positive_usize(input: &str) -> Result<usize, String> {
    let v: usize = input
        .trim()
        .parse()
        .map_err(|_| format!("expected a positive integer, got {input:?}"))?;
    if v == 0 {
        return Err("value must be greater than zero".to_owned());
    }
    Ok(v)
}

fn has_removed_execute_flag<'a>(args: impl IntoIterator<Item = &'a str>) -> bool {
    args.into_iter()
        .take_while(|a| *a != "--")
        .any(|a| a == "--execute" || a.starts_with("--execute="))
}

fn infer_environment_from_args<'a>(args: impl IntoIterator<Item = &'a str>) -> Option<Environment> {
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        if arg == "--" {
            break;
        }
        let val = arg
            .strip_prefix("--environment=")
            .or_else(|| (arg == "--environment").then(|| iter.next()).flatten());
        if let Some(env) = val.and_then(|v| v.parse::<Environment>().ok()) {
            return Some(env);
        }
    }
    None
}

fn removed_execute_message(environment: Option<Environment>) -> String {
    let live_hint = match environment {
        Some(env @ (Environment::Testnet | Environment::Mainnet)) => {
            format!("`velo start --environment {env} --live`")
        }
        _ => "`velo start --environment <testnet|mainnet> --live`".to_owned(),
    };
    format!(
        "`--execute` has been removed. `testnet` and `mainnet` start read-only by default; enable live trading with {live_hint}."
    )
}

fn positive_decimal(input: &str) -> Result<Decimal, &'static str> {
    parse_risk_decimal(input).ok_or("Enter a positive decimal amount")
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
    #[error("--live requires --environment testnet or mainnet")]
    LiveEnvironment,
    #[error("--clear-risk-limits requires a live account with persisted limits")]
    SimulatedClearRiskLimits,
    #[error("--ws-action-inflight requires --environment testnet or mainnet")]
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
            Self::LiveEnvironment
            | Self::SimulatedClearRiskLimits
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
        Environment::Paper | Environment::Backtest => None,
    }
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

fn resolve_ws_action_inflight(cli_value: Option<u16>) -> Result<usize, RunError> {
    if let Some(value) = cli_value {
        return Ok(usize::from(value));
    }
    let Some(raw) = non_empty_env("VELO_WS_ACTION_INFLIGHT") else {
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
    if let Some(raw) = non_empty_env(env_var) {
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
    let err = |msg: &str| RunError::InvalidConfig(format!("{env_var} {msg}"));
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || c == '\\')
    {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} must be a valid {expected_scheme}:// loopback URL with an explicit port"
        )));
    }
    let (scheme, after_scheme) = trimmed.split_once("://").ok_or_else(|| {
        RunError::InvalidConfig(format!(
            "{env_var} must use the {expected_scheme}:// scheme"
        ))
    })?;
    if !scheme.eq_ignore_ascii_case(expected_scheme) {
        return Err(RunError::InvalidConfig(format!(
            "{env_var} must use the {expected_scheme}:// scheme (got {scheme}://)"
        )));
    }
    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let (authority, suffix) = after_scheme.split_at(authority_end);
    if !suffix.is_empty() && !suffix.starts_with('/') {
        return Err(err("path must start with '/' when present"));
    }
    if authority.is_empty() || authority.contains('@') {
        return Err(err(
            "must not contain userinfo and must specify a loopback host and port",
        ));
    }
    let (host, port_str) = if let Some(rest) = authority.strip_prefix('[') {
        let (ipv6, after) = rest
            .split_once(']')
            .ok_or_else(|| err("has an invalid IPv6 host literal"))?;
        let port = after
            .strip_prefix(':')
            .ok_or_else(|| err("must include an explicit numeric port"))?;
        (format!("[{ipv6}]"), port)
    } else {
        let (h, p) = authority
            .split_once(':')
            .ok_or_else(|| err("must include an explicit numeric port"))?;
        if p.contains(':') {
            return Err(err("has an invalid host:port authority"));
        }
        (h.to_ascii_lowercase(), p)
    };
    if !matches!(host.as_str(), "127.0.0.1" | "localhost" | "[::1]") {
        return Err(err(
            "host must be a local loopback address (127.0.0.1, localhost, or [::1])",
        ));
    }
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(err("must include an explicit numeric port in 1..=65535"));
    }
    let port: u16 = port_str
        .parse()
        .map_err(|_| err("port must be a valid integer in 1..=65535"))?;
    if port == 0 {
        return Err(err("port must be in 1..=65535"));
    }
    Ok(format!("{expected_scheme}://{host}:{port}{suffix}"))
}

fn resolve_testnet_override_url(
    env_var: &str,
    expected_scheme: &str,
) -> Result<Option<String>, RunError> {
    non_empty_env(env_var)
        .map(|raw| validate_testnet_override_url(env_var, &raw, expected_scheme))
        .transpose()
}

// Keep one Tokio runtime for this command. Each request creates and drops its
// own guarded V8 isolate before replying, including after a timeout or OOM.
fn run_strategy_tests(stream: bool) -> io::Result<()> {
    use std::io::{BufRead, Read, Write};
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let mut stdin = io::stdin().lock();
    let mut stdout = io::stdout().lock();
    if !stream {
        let input = serde_json::from_reader(stdin.take(32 << 20))?;
        let results = runtime
            .block_on(velo_ts_runtime::runtime::testing::run(input))
            .map_err(io::Error::other)?;
        return writeln!(stdout, "{}", serde_json::json!(results));
    }
    loop {
        let mut line = Vec::new();
        if stdin.by_ref().take(32 << 20).read_until(b'\n', &mut line)? == 0 {
            return Ok(());
        }
        if line.last() != Some(&b'\n') {
            return Err(io::Error::other(
                "oversized or truncated strategy test input",
            ));
        }
        let input = serde_json::from_slice(&line)?;
        let result = runtime.block_on(velo_ts_runtime::runtime::testing::run(input));
        serde_json::to_writer(&mut stdout, &result)?;
        writeln!(stdout)?;
        stdout.flush()?;
    }
}

fn main() -> ExitCode {
    let stream = std::env::args_os()
        .skip(1)
        .eq(["--run-strategy-tests", "--jsonl"]);
    if stream || std::env::args_os().skip(1).eq(["--run-strategy-tests"]) {
        return match run_strategy_tests(stream) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("{e}");
                ExitCode::FAILURE
            }
        };
    }

    let args = match parse_service_args(std::env::args_os()) {
        Ok(args) => args,
        Err(err) => {
            if !matches!(
                err.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) {
                let raw: Vec<String> = std::env::args_os()
                    .skip(1)
                    .map(|a| a.to_string_lossy().into_owned())
                    .collect();
                if has_removed_execute_flag(raw.iter().map(String::as_str)) {
                    let env = infer_environment_from_args(raw.iter().map(String::as_str));
                    eprintln!("velod [removed_flag]: {}", removed_execute_message(env));
                    return ExitCode::from(2);
                }
            }
            err.exit();
        }
    };
    if args.build_info {
        println!(
            "{}",
            serde_json::json!({
                "version": env!("CARGO_PKG_VERSION"),
                "hyperliquid_loopback_only": velo_venues::HYPERLIQUID_LOOPBACK_ONLY,
            })
        );
        return ExitCode::SUCCESS;
    }
    match run(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("velod [{}]: {error}", error.code());
            ExitCode::FAILURE
        }
    }
}

#[derive(Default)]
struct LiveStartup {
    testnet_http_url: Option<String>,
    testnet_ws_url: Option<String>,
    credentials: Option<VenueCredentials>,
    risk_config_store: Option<RiskConfigStore>,
    service_audit: Option<AuditLog>,
}

// Called synchronously under the exclusive IPC binding, before starting the
// local executor. A rejected configuration must never open the audit file.
fn prepare_live_startup(
    environment: Environment,
    live_env: Option<VenueEnvironment>,
    live_exec: bool,
) -> Result<LiveStartup, RunError> {
    let Some(env) = live_env else {
        return Ok(LiveStartup::default());
    };
    let mut startup = LiveStartup::default();
    if environment == Environment::Testnet {
        startup.testnet_http_url = resolve_testnet_override_url("VELO_TESTNET_HTTP_URL", "http")?;
        startup.testnet_ws_url = resolve_testnet_override_url("VELO_TESTNET_WS_URL", "ws")?;
    }
    if velo_venues::HYPERLIQUID_LOOPBACK_ONLY
        && (startup.testnet_http_url.is_none() || startup.testnet_ws_url.is_none())
    {
        return Err(RunError::Execution(
            environment,
            "This CI build only accepts loopback exchange endpoints. For online use, rebuild velod without VELO_CI_LOOPBACK_ONLY.".into(),
        ));
    }
    if live_exec {
        startup.credentials = Some(
            CredentialsStore::new()
                .load(
                    HyperliquidAdapter::venue_id(),
                    env,
                    &AccountProfile::default(),
                )
                .map_err(|e| RunError::Execution(environment, e.into()))?,
        );
        startup.risk_config_store = Some(
            RiskConfigStore::for_environment(environment)
                .map_err(|e| RunError::Execution(environment, e.into()))?,
        );
        startup.service_audit = Some(
            AuditLog::for_environment(environment)
                .map_err(|e| RunError::Execution(environment, e.into()))?,
        );
    }
    Ok(startup)
}

fn run(args: Args) -> Result<(), RunError> {
    let perp_dex_scope = velo_venues::hyperliquid::resolve_perp_dex_scope(
        args.perp_dexes.as_deref(),
        venue_env(args.environment).is_some() && !args.offline,
    )
    .map_err(RunError::InvalidConfig)?;
    if args.environment == Environment::Backtest {
        return backtest_service::run(args.idle_timeout_secs).map_err(RunError::IpcSetup);
    }
    let primary_venue = HyperliquidAdapter::venue_id();
    let live_env = venue_env(args.environment);
    if args.live && live_env.is_none() {
        return Err(RunError::LiveEnvironment);
    }
    if matches!(args.environment, Environment::Paper) && args.clear_risk_limits {
        return Err(RunError::SimulatedClearRiskLimits);
    }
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
        Environment::Paper | Environment::Backtest => !args.offline || paper_fixture_sim,
        Environment::Testnet | Environment::Mainnet => !args.offline,
    };
    let live_exec = live_env.is_some() && !args.offline && args.live;
    let dms_timeout_secs =
        live_exec.then_some(args.dms_timeout_secs.unwrap_or(DEFAULT_DMS_TIMEOUT_SECS));

    let daemon_info = DaemonInfo {
        daemon_kind: velo_command::protocol::DaemonKind::Velod,
        daemon_version: env!("CARGO_PKG_VERSION").into(),
        ipc_schema_version: velo_command::protocol::IPC_SCHEMA_VERSION,
        engine_parity_version: velo_command::protocol::ENGINE_PARITY_VERSION,
        sdk_version: velo_command::sdk_assets::SDK_VERSION.into(),
        sdk_sha256: velo_command::sdk_assets::SDK_SHA256.clone(),
        capabilities: Vec::new(),
        server_instance_id: None,
        pid: std::process::id(),
        environment: args.environment,
        execute_enabled: live_exec,
        dms_timeout_secs,
        offline: args.offline,
        book_feed: args.book_feed.to_string(),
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
        perp_dexes: perp_dex_scope.declared().map(<[_]>::to_vec),
        ws_action_inflight: (live_env.is_some() && !args.offline).then_some(ws_action_limit),
    };

    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(RunError::ShutdownSetup)?;
    let listener = {
        let _guard = runtime.enter();
        LocalListener::bind(
            &Endpoint::for_environment(args.environment).map_err(RunError::IpcSetup)?,
        )
        .map_err(RunError::IpcSetup)?
    };
    let LiveStartup {
        testnet_http_url,
        testnet_ws_url,
        credentials,
        risk_config_store,
        service_audit,
    } = prepare_live_startup(
        args.environment,
        live_env.filter(|_| !args.offline),
        live_exec,
    )?;
    let service = Service::start(args.environment)?;
    let stdin_eof = args
        .shutdown_on_stdin_eof
        .then(watch_stdin_eof)
        .transpose()
        .map_err(RunError::ShutdownSetup)?;
    let reporter = Reporter::start().map_err(RunError::Status)?;
    let reports = reporter.sender();

    let serve = async move |listener: &mut LocalListener, service_audit: &Option<AuditLog>| {
        let shutdown = wait_for_shutdown(
            Signals::register().map_err(RunError::ShutdownSetup)?,
            stdin_eof,
        );
        let simple_backend = match args.environment {
            Environment::Paper if args.offline && !paper_fixture_sim => {
                Some(LocalBackend::OfflinePaperFixture)
            }
            Environment::Testnet | Environment::Mainnet if args.offline => {
                Some(LocalBackend::OfflineUnavailable)
            }
            _ => None,
        };
        if let Some(backend) = simple_backend {
            report(service.status()).map_err(RunError::Status)?;
            return local::run(
                listener,
                args.environment,
                shutdown,
                backend,
                reports,
                daemon_info,
            )
            .await
            .map_err(RunError::Ipc);
        }

        let (host, exec_enabled, ws_inflight) = if args.environment == Environment::Paper {
            let live_opts = (!args.offline).then(|| HyperliquidLiveOptions {
                environment: if args.mainnet_data {
                    VenueEnvironment::Mainnet
                } else {
                    VenueEnvironment::Paper
                },
                connect_execution: false,
                book_feed: args.book_feed,
                ..Default::default()
            });
            let host = LiveNodeHost::build_paper_with_rates(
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
            let extra = RiskLimitUpdate {
                max_account_exposure: args.max_account_exposure,
                max_adverse_price_bps: args.max_adverse_price_bps,
                max_spread_bps: args.max_spread_bps,
                max_daily_loss: args.max_daily_loss,
                max_drawdown_pct: args.max_drawdown_pct,
                max_open_orders: args.max_open_orders,
                max_cancel_rate: args.max_cancel_rate.clone(),
                ..Default::default()
            };
            if !extra.is_empty() {
                host.ctx
                    .execution
                    .risk_gate
                    .configure(extra, None)
                    .map_err(|e| RunError::InvalidConfig(e.message))?;
            }
            (host, false, None)
        } else {
            let env = live_env.expect("testnet or mainnet maps to VenueEnvironment");
            let trader_id = TraderId::from(if args.environment == Environment::Mainnet {
                "TRADER-MAINNET"
            } else {
                "TRADER-TESTNET"
            });
            let account_id = AccountId::from(format!("{primary_venue}-001").as_str());
            let mut host = LiveNodeHost::build_async(LiveNodeHostConfig {
                trader_id,
                venue: primary_venue,
                venue_env: env,
                account_id,
                credentials,
                live_options: HyperliquidLiveOptions {
                    environment: env,
                    perp_dex_scope,
                    account_id: Some(account_id),
                    connect_execution: args.live,
                    ws_action_limit,
                    book_feed: args.book_feed,
                    base_url_http: testnet_http_url,
                    base_url_ws: testnet_ws_url,
                    scheduled_cancel_timeout_secs: dms_timeout_secs.filter(|&s| s != 0),
                    default_order_ttl_ms: args.default_order_ttl_ms.filter(|&v| v > 0),
                    ..Default::default()
                },
                risk_config_store,
                audit_log: service_audit.clone(),
                max_order_notional: args.live.then_some(args.max_order_notional).flatten(),
                max_market_exposure: args.live.then_some(args.max_market_exposure).flatten(),
                max_account_exposure: args.live.then_some(args.max_account_exposure).flatten(),
                max_adverse_price_bps: args.live.then_some(args.max_adverse_price_bps).flatten(),
                max_spread_bps: args.live.then_some(args.max_spread_bps).flatten(),
                clear_risk_limits: args.live && args.clear_risk_limits,
                max_order_submit_rate: Some(max_order_submit_rate),
                max_order_modify_rate: Some(max_order_modify_rate),
            })
            .await
            .map_err(|e| RunError::Execution(args.environment, e.into()))?;
            if args.live {
                let extra = RiskLimitUpdate {
                    max_daily_loss: args.max_daily_loss,
                    max_drawdown_pct: args.max_drawdown_pct,
                    max_open_orders: args.max_open_orders,
                    max_cancel_rate: args.max_cancel_rate.clone(),
                    ..Default::default()
                };
                if !extra.is_empty() {
                    host = host
                        .with_startup_limits(extra)
                        .await
                        .map_err(RunError::InvalidConfig)?;
                }
            }
            (host, args.live, Some(ws_action_limit))
        };

        run_hosted_node(
            host,
            listener,
            args.environment,
            exec_enabled,
            ws_inflight,
            shutdown,
            &service,
            reports,
            daemon_info,
        )
        .await
    };
    let result = run_service(args.environment, runtime, service_audit, listener, serve);
    let output = reporter.finish(result.is_ok()).map_err(RunError::Status);
    result.and(output)
}

fn run_service<L>(
    environment: Environment,
    runtime: Runtime,
    service_audit: Option<AuditLog>,
    listener: L,
    serve: impl AsyncFnOnce(&mut L, &Option<AuditLog>) -> Result<(), RunError>,
) -> Result<(), RunError> {
    // CheckpointRuntime drains the runtime and joins checkpoint writers before
    // dropping its resources in tuple order. The final AuditLog joins its
    // writer before the listener can drop, including during unwind.
    let mut writers =
        LiveRiskSupervisor::own_checkpoint_writers(runtime, (service_audit, listener));
    let (runtime, (service_audit, listener)) = writers.parts();
    let local_set = LocalSet::new();
    let result = runtime.block_on(local_set.run_until(serve(listener, service_audit)));

    // Keep the LocalSet and exclusive endpoint through any irreversible
    // publication, including one whose original stop request disappeared.
    match (result, writers.shutdown_with_local_set(local_set)) {
        (result, Ok(())) => result,
        (Ok(()), Err(err)) => Err(RunError::Execution(environment, err.message.into())),
        (Err(first), Err(err)) => Err(RunError::Execution(
            environment,
            format!("{first}. Risk shutdown also failed: {}", err.message).into(),
        )),
    }
}

#[expect(clippy::too_many_arguments)]
async fn run_hosted_node(
    host: LiveNodeHost,
    listener: &mut LocalListener,
    environment: Environment,
    execute_enabled: bool,
    ws_action_inflight: Option<usize>,
    shutdown: impl std::future::Future<Output = io::Result<()>>,
    service: &Service,
    reports: crate::reporting::Reports,
    daemon_info: DaemonInfo,
) -> Result<(), RunError> {
    let (unexpected_exit_tx, unexpected_exit_rx) = mpsc::unbounded_channel();
    let (ctx, mut hosted) = host.spawn_hosted(Some(unexpected_exit_tx));
    let risk_gate = ctx.execution.risk_gate.clone();
    let mut ready = false;
    let service_result = async {
        tokio::pin!(shutdown);
        tokio::select! {
            res = &mut shutdown => return res.map_err(RunError::ShutdownSetup),
            res = hosted.wait_until_ready(&ctx, NODE_STARTUP_TIMEOUT) => {
                res.map_err(|err| RunError::Execution(environment, err.into()))?;
            }
        }
        hosted.arm_unexpected_exit();
        report(service.status()).map_err(RunError::Status)?;
        if execute_enabled {
            let event = if environment == Environment::Mainnet {
                "mainnet_execution_ready"
            } else {
                "testnet_execution_ready"
            };
            reports.send(Report::Event(serde_json::json!({ "event": event })));
        }
        let state = new_shared_live_state(ctx, execute_enabled, ws_action_inflight);
        ready = true;
        local::run_with_node_exit(
            listener,
            environment,
            shutdown,
            LocalBackend::Live { state },
            reports,
            daemon_info,
            Some(unexpected_exit_rx),
        )
        .await
        .map_err(RunError::Ipc)
    }
    .await;
    // Every path, including failed startup and IPC, waits for the final
    // snapshot. An orderly node stop alone cannot certify the whole service.
    if !ready || service_result.is_err() {
        risk_gate.fail_live_session();
    }
    match (service_result, hosted.stop_and_dispose().await) {
        (service, Ok(())) => service,
        (Ok(()), Err(err)) => Err(RunError::Execution(environment, err.into())),
        (Err(service), Err(host)) => Err(RunError::Execution(
            environment,
            format!("{service}. LiveNode shutdown failed: {host:#}").into(),
        )),
    }
}

fn watch_stdin_eof() -> io::Result<oneshot::Receiver<io::Result<()>>> {
    let (send, receive) = oneshot::channel();
    std::thread::Builder::new()
        .name("velod-stdin-eof".into())
        .spawn(move || {
            let _ = send.send(io::copy(&mut io::stdin().lock(), &mut io::sink()).map(|_| ()));
        })?;
    Ok(receive)
}

async fn wait_for_shutdown(
    signals: Signals,
    stdin_eof: Option<oneshot::Receiver<io::Result<()>>>,
) -> io::Result<()> {
    match stdin_eof {
        Some(eof) => {
            tokio::select! { r = signals.wait() => r, r = eof => r.map_err(io::Error::other)? }
        }
        None => signals.wait().await,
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
        received_signal(
            tokio::select! { e = self.interrupt.recv() => e, e = self.terminate.recv() => e },
        )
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
    fn final_audit_record_is_flushed_before_ipc_release_on_every_exit() {
        use std::{cell::Cell, fs, panic::catch_unwind, path::Path};
        use velo_storage::{AuditEvent, AuditRecord};

        // Exercise the actual resource owner. Observe the file in Drop while
        // the listener field is still bound, before another process can start.
        struct Probe<'a> {
            _listener: LocalListener,
            endpoint: &'a Endpoint,
            path: &'a Path,
            observed: &'a Cell<Option<(Vec<u8>, bool)>>,
        }
        impl Drop for Probe<'_> {
            fn drop(&mut self) {
                let record = fs::read(self.path).unwrap_or_default();
                let still_bound = LocalListener::bind(self.endpoint).is_err();
                self.observed.set(Some((record, still_bound)));
            }
        }

        struct LastRecord(AuditLog);
        impl Drop for LastRecord {
            fn drop(&mut self) {
                self.0.record(AuditRecord::now(AuditEvent::RiskBreach {
                    rule: "final_record".into(),
                    detail: "local task teardown".into(),
                    strategy_id: None,
                }));
            }
        }

        let env = Environment::Testnet;
        let endpoint =
            Endpoint::with_namespace(env, &format!("audit-{}", std::process::id())).unwrap();
        let probe_runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let _entered = probe_runtime.enter();
        for exit in ["success", "error", "unwind"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("audit.jsonl");
            let observed = Cell::new(None);
            let outcome = catch_unwind(std::panic::AssertUnwindSafe(|| {
                let runtime = Builder::new_current_thread().enable_all().build().unwrap();
                let listener = {
                    let _entered = runtime.enter();
                    LocalListener::bind(&endpoint).unwrap()
                };
                let probe = Probe {
                    _listener: listener,
                    endpoint: &endpoint,
                    path: &path,
                    observed: &observed,
                };
                let audit = AuditLog::open(&path).unwrap();
                run_service(env, runtime, Some(audit), probe, async |_, audit| {
                    let last = LastRecord(audit.clone().unwrap());
                    tokio::task::spawn_local(async move {
                        std::future::pending::<()>().await;
                        drop(last);
                    });
                    match exit {
                        "success" => Ok(()),
                        "error" => Err(RunError::Ipc(io::Error::other("test"))),
                        _ => panic!("test unwind"),
                    }
                })
            }));
            assert!(matches!(
                (exit, outcome),
                ("success", Ok(Ok(()))) | ("error", Ok(Err(RunError::Ipc(_)))) | ("unwind", Err(_))
            ));
            let (bytes, still_bound) = observed.take().unwrap();
            assert!(still_bound, "{exit}");
            assert!(bytes.ends_with(b"\n"), "{exit}");
            let record: AuditRecord = serde_json::from_slice(&bytes).unwrap();
            assert!(
                matches!(record.event, AuditEvent::RiskBreach {rule, ..} if rule == "final_record")
            );
            let _rebound = LocalListener::bind(&endpoint).unwrap();
        }
    }

    #[test]
    fn backtest_rejects_each_unconsumed_option_before_run() {
        let cases = [
            "--live",
            "--offline",
            "--ws-action-inflight=64",
            "--max-order-submit-rate=100/00:00:01",
            "--max-order-modify-rate=100/00:00:01",
            "--book-feed=l2",
            "--max-order-notional=10",
            "--max-market-exposure=10",
            "--max-account-exposure=10",
            "--max-adverse-price-bps=500",
            "--max-spread-bps=200",
            "--clear-risk-limits",
            "--dms-timeout-secs=0",
            "--max-daily-loss=10",
            "--max-drawdown-pct=10",
            "--max-open-orders=1",
            "--max-cancel-rate=100/00:00:01",
            "--default-order-ttl-ms=0",
            "--mainnet-data",
            "--shutdown-on-stdin-eof",
        ];
        for option in cases {
            let Err(err) = parse_service_args(["velod", "--environment", "backtest", option])
            else {
                panic!("unexpectedly accepted {option}");
            };
            assert_ne!(err.exit_code(), 0);
            let message = err.to_string();
            assert!(
                message.contains(option.split('=').next().unwrap()),
                "{message}"
            );
            assert!(
                message.contains("cannot be used with --environment backtest"),
                "{message}"
            );
        }
    }

    #[test]
    fn backtest_accepts_implicit_defaults_and_explicit_idle_timeout() {
        let base = ["velod", "--environment=backtest"];
        assert_eq!(parse_service_args(base).unwrap().idle_timeout_secs, 300);
        for seconds in ["0", "17", "300"] {
            let args = parse_service_args(base.into_iter().chain(["--idle-timeout-secs", seconds]))
                .unwrap();
            assert_eq!(args.environment, Environment::Backtest);
            assert_eq!(args.idle_timeout_secs, seconds.parse::<u64>().unwrap());
        }
        assert!(
            parse_service_args(["velod", "--environment=paper", "--shutdown-on-stdin-eof"]).is_ok()
        );
    }

    #[test]
    fn compact_books_by_default_with_explicit_snapshot_opt_out() {
        assert_eq!(
            HyperliquidLiveOptions::default().book_feed,
            BookFeedMode::Compact
        );
        for env in ["paper", "testnet", "mainnet"] {
            let base = ["velod", "--environment", env];
            assert_eq!(
                Args::try_parse_from(base).unwrap().book_feed.to_string(),
                "l2"
            );
            for (arg, canonical) in [("l2", "l2"), ("l2Book", "l2Book"), ("snapshot", "l2Book")] {
                let args =
                    Args::try_parse_from(base.into_iter().chain(["--book-feed", arg])).unwrap();
                assert_eq!(args.book_feed.to_string(), canonical);
            }
        }
    }

    #[test]
    fn live_dms_defaults_off_and_rejects_short_timeouts() {
        for env in ["testnet", "mainnet"] {
            let base = ["velod", "--environment", env, "--live"];
            let args = Args::try_parse_from(base).unwrap();
            assert_eq!(args.dms_timeout_secs.unwrap_or(DEFAULT_DMS_TIMEOUT_SECS), 0);
            for (value, expected) in [("0", 0), ("15", 15), ("30", 30)] {
                let args =
                    Args::try_parse_from(base.into_iter().chain(["--dms-timeout-secs", value]))
                        .unwrap();
                assert_eq!(args.dms_timeout_secs, Some(expected));
            }
            assert!(
                Args::try_parse_from(base.into_iter().chain(["--dms-timeout-secs", "14"])).is_err()
            );
        }
    }

    #[test]
    fn cli_parses_live_flag_ws_action_inflight_and_risk_rate_limits() {
        let args = Args::try_parse_from([
            "velod",
            "--environment",
            "testnet",
            "--live",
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
        assert!(args.live);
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
        assert!(msg.contains("--execute") && msg.contains("--live"), "{msg}");

        let help = Args::command().render_help().to_string();
        assert!(
            !help.contains("--execute"),
            "unexpected --execute in velod help:\n{help}"
        );
    }

    #[test]
    fn cli_rejects_invalid_rate_limit_or_out_of_range_inflight() {
        assert!(
            Args::try_parse_from(["velod", "--environment", "testnet", "--offline", "--live",])
                .is_err()
        );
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
