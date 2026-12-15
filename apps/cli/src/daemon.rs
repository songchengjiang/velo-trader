//! Single-entry singleton `velod` lifecycle management for `velo`.

use std::{
    error::Error,
    fs::File,
    future::Future,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::{Child, Command, ExitCode, ExitStatus, Stdio},
    time::Duration,
};

use clap::{Parser, error::ErrorKind};
use tokio::time::{Instant, sleep, timeout};
use velo_command::{
    data_dir::{
        DEFAULT_LOG_ROTATE_BYTES, current_ipc_namespace, daemon_log_path_in, ensure_private_dir,
        open_private_append, rotate_log_if_needed, try_acquire_daemon_launch_lock_in,
        velo_data_dir,
    },
    ipc::{Endpoint, FrameError, connect, endpoint_in_use, read_frame, write_frame},
    protocol::{
        CommandError, ControlRequest, DaemonExecutionMode, DaemonInfo, Environment, IpcRequest,
        Reply, parse_adverse_price_bps, parse_risk_decimal, parse_spread_bps,
        validate_order_rate_limit,
    },
};

use crate::output;

/// Readiness probe budget (25s covers `LiveNode`'s 20s `wait_until_running` startup window).
pub const DAEMON_READY_TIMEOUT: Duration = Duration::from_secs(25);
/// Stop wait budget (35s covers `velod`'s 30s strategy shutdown budget).
pub const DAEMON_STOP_TIMEOUT: Duration = Duration::from_secs(35);
const INITIAL_BACKOFF: Duration = Duration::from_millis(25);
const MAX_BACKOFF: Duration = Duration::from_millis(100);
const PROBE_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_LOG_TAIL_BYTES: usize = 4096;
const MAX_LOG_TAIL_LINES: usize = 30;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum BookFeedArg {
    #[default]
    Snapshot,
    Compact,
}

impl BookFeedArg {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Snapshot => "l2Book",
            Self::Compact => "l2",
        }
    }
}

impl std::str::FromStr for BookFeedArg {
    type Err = String;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        match input {
            "l2Book" | "snapshot" | "Snapshot" => Ok(Self::Snapshot),
            "l2" | "compact" | "Compact" => Ok(Self::Compact),
            other => Err(format!(
                "Invalid book feed '{other}'; expected 'l2Book' or 'l2'"
            )),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Parser)]
#[command(
    name = "velo start",
    about = "Start or attach to a singleton velod daemon (and enter the interactive REPL on a TTY)"
)]
pub struct StartArgs {
    /// Select the isolated environment (paper, testnet, mainnet, or replay).
    #[arg(long, default_value_t)]
    pub environment: Environment,

    /// Exit after startup and any requested connection, without entering the session.
    #[arg(short = 'd', long)]
    pub detach: bool,

    /// Connect the testnet or mainnet account at startup. You can also type `connect` at the prompt.
    #[arg(long, conflicts_with = "offline")]
    pub connect: bool,

    /// Select an initial instrument in the interactive session.
    #[arg(long, value_name = "SYMBOL")]
    pub instrument: Option<String>,

    /// Use this workspace's strategies and indicators directories in the session.
    #[arg(long, value_name = "PATH")]
    pub workdir: Option<PathBuf>,

    /// Disable public market data and exchange execution.
    #[arg(long)]
    pub offline: bool,

    /// Preset in-flight WebSocket action POSTs for live or testnet execution (1..=100), applied on connection.
    #[arg(long, conflicts_with = "offline", value_parser = clap::value_parser!(u16).range(1..=100))]
    pub ws_action_inflight: Option<u16>,

    /// Maximum order submission rate as `<limit>/<HH:MM:SS>`.
    #[arg(long)]
    pub max_order_submit_rate: Option<String>,

    /// Maximum Nautilus RiskEngine order modification rate as `<limit>/<HH:MM:SS>`.
    #[arg(long)]
    pub max_order_modify_rate: Option<String>,

    /// Order book L2 feed mode (`l2Book` snapshots or compact `l2`; defaults to `l2Book` for a new service).
    #[arg(long)]
    pub book_feed: Option<BookFeedArg>,

    /// Preset opening order notional limit in the market's quote currency, applied on connection.
    #[arg(long, conflicts_with = "offline")]
    pub max_order_notional: Option<String>,

    /// Preset gross opening exposure limit per market, applied on connection.
    #[arg(long, conflicts_with = "offline")]
    pub max_market_exposure: Option<String>,

    /// Preset gross opening exposure limit across the entire account, applied on connection.
    #[arg(long, conflicts_with = "offline")]
    pub max_account_exposure: Option<String>,

    /// Cap adverse opening prices in basis points (default 500, range 1..=9999).
    /// Hyperliquid native twapOrder has no limit-price field, so max_adverse_price_bps
    /// does not apply. Use LocalTwap (twap ... into <slices>) for per-slice protection.
    #[arg(long, conflicts_with = "offline")]
    pub max_adverse_price_bps: Option<String>,

    /// Override abnormal wide-spread guard in basis points (default 200, range 1..=10000).
    #[arg(long, conflicts_with = "offline")]
    pub max_spread_bps: Option<String>,

    /// Clear the stored notional and exposure limits for the configured account when live trading is activated.
    #[arg(long, conflicts_with = "offline", conflicts_with_all = ["max_order_notional", "max_market_exposure", "max_account_exposure"])]
    pub clear_risk_limits: bool,

    /// Account-wide Hyperliquid Dead-Man's Switch (`scheduleCancel`) timeout in seconds (default 30, min 15; 0 disables).
    #[arg(long, conflicts_with = "offline")]
    pub dms_timeout_secs: Option<u64>,
}

/// Returns true if raw CLI arguments contain the removed `--execute` flag before `--`.
pub fn has_removed_execute_flag<'a>(args: impl IntoIterator<Item = &'a str>) -> bool {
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

/// Clear migration error shown when the removed `--execute` flag is passed.
pub fn removed_execute_message(environment: Option<Environment>) -> String {
    let connect_hint = connect_usage(environment);
    format!(
        "`--execute` has been removed. New testnet and mainnet services start read-only. Enter `connect` at the interactive prompt or start with `{connect_hint}`."
    )
}

pub fn connect_usage(environment: Option<Environment>) -> String {
    match environment {
        Some(env @ (Environment::Testnet | Environment::Mainnet)) => {
            format!("velo start --environment {env} --connect")
        }
        _ => "velo start --environment <testnet|mainnet> --connect".to_owned(),
    }
}

pub fn connect_usage_error(environment: Option<Environment>) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "Enter `connect` without arguments at the interactive testnet or mainnet prompt, or run `{}` from your system terminal.",
            connect_usage(environment)
        ),
    )
}

pub fn infer_environment_from_args<'a>(
    args: impl IntoIterator<Item = &'a str>,
) -> Option<Environment> {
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

#[derive(Clone, Debug, Eq, PartialEq, Parser)]
#[command(
    name = "velo stop",
    about = "Gracefully stop the local velod daemon for an environment"
)]
pub struct StopArgs {
    /// Target environment to stop (defaults to paper).
    #[arg(long, default_value_t)]
    pub environment: Environment,
}

#[derive(Clone, Debug, Eq, PartialEq, Parser)]
#[command(
    name = "velo status",
    about = "Show the status of the local velod daemon for an environment"
)]
pub struct StatusArgs {
    /// Target environment to inspect (defaults to paper).
    #[arg(long, default_value_t)]
    pub environment: Environment,
}

#[derive(Debug, Eq, PartialEq)]
pub enum ControlCommand {
    Start(Box<StartArgs>),
    Stop(StopArgs),
    Status(StatusArgs),
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DaemonProbe {
    Ready(Box<DaemonInfo>),
    Transitioning(CommandError),
    LegacyReady,
    NotRunning,
}

/// Returns true only when `command[1..]` after `stop` consists solely of `velo stop` CLI options.
/// Any positional DSL token (such as `buy`, `sell`, `0.01`, `at`, `49000`) routes to the `stop`
/// order DSL command instead of daemon shutdown.
fn is_daemon_stop_invocation(args: &[String]) -> bool {
    let mut index = 0;
    while index < args.len() {
        let arg = args[index].as_str();
        if arg == "--environment" {
            index += 1;
            if index < args.len() {
                index += 1;
            }
        } else if arg.starts_with("--environment=")
            || matches!(arg, "-h" | "--help" | "-V" | "--version")
        {
            index += 1;
        } else {
            return false;
        }
    }
    true
}

/// Attempts to parse top-level CLI-only control subcommands (`velo start|stop|status`).
/// Returns `Ok(None)` when `command` is a regular DSL command rather than a control subcommand.
pub fn parse_control_command(
    top_environment: Option<Environment>,
    has_session_flags: bool,
    command: &[String],
) -> Result<Option<ControlCommand>, ControlParseOutcome> {
    let Some(first) = command.first().map(String::as_str) else {
        return Ok(None);
    };
    if !matches!(first, "start" | "stop" | "status") {
        return Ok(None);
    }
    if first == "stop" && !is_daemon_stop_invocation(&command[1..]) {
        return Ok(None);
    }
    if has_session_flags {
        let message = if first == "start" {
            "Pass --instrument and --workdir after `velo start`".to_owned()
        } else {
            format!("--instrument and --workdir cannot be used with `velo {first}`")
        };
        return Err(ControlParseOutcome::Error(io::Error::new(
            io::ErrorKind::InvalidInput,
            message,
        )));
    }

    let mut argv = Vec::with_capacity(command.len() + 2);
    argv.push(format!("velo {first}"));
    let has_sub_env = command
        .iter()
        .skip(1)
        .any(|arg| arg == "--environment" || arg.starts_with("--environment="));
    if let Some(top_env) = top_environment
        && !has_sub_env
    {
        argv.push("--environment".to_owned());
        argv.push(top_env.as_str().to_owned());
    }
    argv.extend(command.iter().skip(1).cloned());

    let parsed = match first {
        "start" => StartArgs::try_parse_from(&argv)
            .map(Box::new)
            .map(ControlCommand::Start),
        "stop" => StopArgs::try_parse_from(&argv).map(ControlCommand::Stop),
        "status" => StatusArgs::try_parse_from(&argv).map(ControlCommand::Status),
        _ => unreachable!(),
    };

    match parsed {
        Ok(cmd) => {
            let sub_env = match &cmd {
                ControlCommand::Start(a) => a.environment,
                ControlCommand::Stop(a) => a.environment,
                ControlCommand::Status(a) => a.environment,
            };
            if let Some(top_env) = top_environment
                && has_sub_env
                && top_env != sub_env
            {
                return Err(ControlParseOutcome::Error(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "Conflicting --environment flags: top-level `{top_env}` vs subcommand `{sub_env}`"
                    ),
                )));
            }
            Ok(Some(cmd))
        }
        Err(err)
            if matches!(
                err.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) =>
        {
            let _ = err.print();
            Err(ControlParseOutcome::DisplayedHelp)
        }
        Err(err) => {
            if first == "start" && has_removed_execute_flag(argv.iter().skip(1).map(String::as_str))
            {
                let env = infer_environment_from_args(argv.iter().skip(1).map(String::as_str))
                    .or(top_environment);
                return Err(ControlParseOutcome::Error(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    removed_execute_message(env),
                )));
            }
            if first == "start"
                && err.kind() == ErrorKind::UnknownArgument
                && argv
                    .iter()
                    .skip(1)
                    .any(|arg| arg.eq_ignore_ascii_case("connect"))
            {
                let env = infer_environment_from_args(argv.iter().skip(1).map(String::as_str));
                return Err(ControlParseOutcome::Error(connect_usage_error(env)));
            }
            let _ = err.print();
            Err(ControlParseOutcome::ClapError)
        }
    }
}

#[derive(Debug)]
pub enum ControlParseOutcome {
    DisplayedHelp,
    ClapError,
    Error(io::Error),
}

/// Returns true for environments that support connect-first-then-spawn auto-start.
pub const fn supports_auto_start(environment: Environment) -> bool {
    matches!(
        environment,
        Environment::Paper | Environment::Replay | Environment::Testnet | Environment::Mainnet
    )
}

/// Builds the read-only auto-start launch spec for an environment.
pub fn auto_start_spec(environment: Environment) -> StartArgs {
    StartArgs {
        environment,
        detach: true,
        connect: false,
        instrument: None,
        workdir: None,
        offline: false,
        ws_action_inflight: None,
        max_order_submit_rate: None,
        max_order_modify_rate: None,
        book_feed: None,
        max_order_notional: None,
        max_market_exposure: None,
        max_account_exposure: None,
        max_adverse_price_bps: None,
        max_spread_bps: None,
        clear_risk_limits: false,
        dms_timeout_secs: None,
    }
}

/// Serializes `StartArgs` into the exact `velod` CLI arguments.
pub fn build_velod_args(spec: &StartArgs) -> Vec<String> {
    let mut args = vec![
        "--environment".to_owned(),
        spec.environment.as_str().to_owned(),
    ];
    if spec.offline {
        args.push("--offline".to_owned());
    }
    if let Some(book_feed) = spec.book_feed {
        args.push("--book-feed".to_owned());
        args.push(book_feed.as_str().to_owned());
    }
    if let Some(inflight) = spec.ws_action_inflight {
        args.push("--ws-action-inflight".to_owned());
        args.push(inflight.to_string());
    }
    if let Some(rate) = &spec.max_order_submit_rate {
        args.push("--max-order-submit-rate".to_owned());
        args.push(validate_order_rate_limit(rate).unwrap_or_else(|_| rate.clone()));
    }
    if let Some(rate) = &spec.max_order_modify_rate {
        args.push("--max-order-modify-rate".to_owned());
        args.push(validate_order_rate_limit(rate).unwrap_or_else(|_| rate.clone()));
    }
    if let Some(notional) = &spec.max_order_notional {
        args.push("--max-order-notional".to_owned());
        args.push(notional.clone());
    }
    if let Some(exposure) = &spec.max_market_exposure {
        args.push("--max-market-exposure".to_owned());
        args.push(exposure.clone());
    }
    if let Some(account_exposure) = &spec.max_account_exposure {
        args.push("--max-account-exposure".to_owned());
        args.push(account_exposure.clone());
    }
    if let Some(adverse_bps) = &spec.max_adverse_price_bps {
        args.push("--max-adverse-price-bps".to_owned());
        args.push(adverse_bps.clone());
    }
    if let Some(spread_bps) = &spec.max_spread_bps {
        args.push("--max-spread-bps".to_owned());
        args.push(spread_bps.clone());
    }
    if spec.clear_risk_limits {
        args.push("--clear-risk-limits".to_owned());
    }
    if let Some(secs) = spec.dms_timeout_secs {
        args.push("--dms-timeout-secs".to_owned());
        args.push(secs.to_string());
    }
    args
}

/// Validates explicit risk-limit decimals and order rate limits on `velo start` BEFORE probing
/// or spawning, using the exact shared parsers from `velo_command::protocol` so malformed flags
/// fail immediately on both cold start and attach.
pub fn validate_start_args(args: &StartArgs) -> io::Result<()> {
    if args
        .instrument
        .as_ref()
        .is_some_and(|symbol| symbol.trim().is_empty())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--instrument requires a non-blank symbol",
        ));
    }
    if args.connect
        && !matches!(
            args.environment,
            Environment::Testnet | Environment::Mainnet
        )
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--connect requires --environment testnet or --environment mainnet",
        ));
    }
    if let Some(notional) = &args.max_order_notional
        && parse_risk_decimal(notional).is_none()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid --max-order-notional {notional:?}: Enter a positive decimal amount"),
        ));
    }
    if let Some(exposure) = &args.max_market_exposure
        && parse_risk_decimal(exposure).is_none()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid --max-market-exposure {exposure:?}: Enter a positive decimal amount"),
        ));
    }
    if let Some(account_exposure) = &args.max_account_exposure
        && parse_risk_decimal(account_exposure).is_none()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "invalid --max-account-exposure {account_exposure:?}: Enter a positive decimal amount"
            ),
        ));
    }
    if let Some(adverse_bps) = &args.max_adverse_price_bps
        && let Err(err) = parse_adverse_price_bps(adverse_bps)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid --max-adverse-price-bps {adverse_bps:?}: {err}"),
        ));
    }
    if let Some(spread_bps) = &args.max_spread_bps
        && let Err(err) = parse_spread_bps(spread_bps)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid --max-spread-bps {spread_bps:?}: {err}"),
        ));
    }
    if let Some(submit_rate) = &args.max_order_submit_rate {
        validate_order_rate_limit(submit_rate).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("--max-order-submit-rate: {err}"),
            )
        })?;
    }
    if let Some(modify_rate) = &args.max_order_modify_rate {
        validate_order_rate_limit(modify_rate).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("--max-order-modify-rate: {err}"),
            )
        })?;
    }
    Ok(())
}

/// Checks whether an already-running daemon matches the requested `velo start` configuration
/// on `offline` and any explicitly provided book feed, risk, rate, or in-flight flags.
/// Reuses an existing `velod` whether it is currently read-only or already `LIVE`.
pub fn check_start_compatibility(existing: &DaemonInfo, requested: &StartArgs) -> io::Result<()> {
    check_start_settings(existing, requested, false)
}

pub fn check_connected_settings(info: &DaemonInfo, requested: &StartArgs) -> io::Result<()> {
    check_start_settings(info, requested, true)
}

fn check_start_settings(
    existing: &DaemonInfo,
    requested: &StartArgs,
    activated: bool,
) -> io::Result<()> {
    validate_start_args(requested)?;

    let mut conflicts: Vec<String> = Vec::new();

    if existing.offline != requested.offline {
        conflicts.push(format!(
            "--offline (running={}, requested={})",
            existing.offline, requested.offline
        ));
    }
    if let Some(feed) = requested.book_feed
        && existing.book_feed != feed.as_str()
    {
        conflicts.push(format!(
            "--book-feed (running={}, requested={})",
            existing.book_feed,
            feed.as_str()
        ));
    }
    if requested.clear_risk_limits {
        if !activated {
            conflicts
                .push("--clear-risk-limits (cannot be applied without restarting velod)".into());
        } else if existing.max_order_notional.is_some() || existing.max_market_exposure.is_some() {
            conflicts.push("--clear-risk-limits (live limits are still set)".into());
        }
    }
    if let Some(req_notional) = &requested.max_order_notional {
        let matched = parse_risk_decimal(req_notional)
            .is_some_and(|parsed| existing.max_order_notional == Some(parsed));
        if !matched {
            conflicts.push(format!(
                "--max-order-notional (running={}, requested={})",
                existing
                    .max_order_notional
                    .map_or_else(|| "unset".to_owned(), |v| v.to_string()),
                req_notional
            ));
        }
    }
    if let Some(req_exposure) = &requested.max_market_exposure {
        let matched = parse_risk_decimal(req_exposure)
            .is_some_and(|parsed| existing.max_market_exposure == Some(parsed));
        if !matched {
            conflicts.push(format!(
                "--max-market-exposure (running={}, requested={})",
                existing
                    .max_market_exposure
                    .map_or_else(|| "unset".to_owned(), |v| v.to_string()),
                req_exposure
            ));
        }
    }
    if let Some(req_account_exposure) = &requested.max_account_exposure {
        let matched = parse_risk_decimal(req_account_exposure)
            .is_some_and(|parsed| existing.max_account_exposure == Some(parsed));
        if !matched {
            conflicts.push(format!(
                "--max-account-exposure (running={}, requested={})",
                existing
                    .max_account_exposure
                    .map_or_else(|| "unset".to_owned(), |v| v.to_string()),
                req_account_exposure
            ));
        }
    }
    if let Some(req_adverse_bps) = &requested.max_adverse_price_bps {
        let matched = parse_adverse_price_bps(req_adverse_bps)
            .is_ok_and(|parsed| existing.max_adverse_price_bps == Some(parsed));
        if !matched {
            conflicts.push(format!(
                "--max-adverse-price-bps (running={}, requested={})",
                existing
                    .max_adverse_price_bps
                    .map_or_else(|| "default".to_owned(), |v| v.to_string()),
                req_adverse_bps
            ));
        }
    }
    if let Some(req_spread_bps) = &requested.max_spread_bps {
        let matched = parse_spread_bps(req_spread_bps)
            .is_ok_and(|parsed| existing.max_spread_bps == Some(parsed));
        if !matched {
            conflicts.push(format!(
                "--max-spread-bps (running={}, requested={})",
                existing
                    .max_spread_bps
                    .map_or_else(|| "default".to_owned(), |v| v.to_string()),
                req_spread_bps
            ));
        }
    }
    if let Some(req_submit) = &requested.max_order_submit_rate
        && let Some(run_submit) = existing.max_order_submit_rate.as_deref()
    {
        let req_canonical =
            validate_order_rate_limit(req_submit).unwrap_or_else(|_| req_submit.trim().to_owned());
        let run_canonical =
            validate_order_rate_limit(run_submit).unwrap_or_else(|_| run_submit.trim().to_owned());
        if run_canonical != req_canonical {
            conflicts.push(format!(
                "--max-order-submit-rate (running={run_canonical}, requested={req_canonical})"
            ));
        }
    }
    if let Some(req_modify) = &requested.max_order_modify_rate
        && let Some(run_modify) = existing.max_order_modify_rate.as_deref()
    {
        let req_canonical =
            validate_order_rate_limit(req_modify).unwrap_or_else(|_| req_modify.trim().to_owned());
        let run_canonical =
            validate_order_rate_limit(run_modify).unwrap_or_else(|_| run_modify.trim().to_owned());
        if run_canonical != req_canonical {
            conflicts.push(format!(
                "--max-order-modify-rate (running={run_canonical}, requested={req_canonical})"
            ));
        }
    }
    if let Some(req_inflight) = requested.ws_action_inflight {
        let req_val = usize::from(req_inflight);
        if existing.ws_action_inflight != Some(req_val) {
            conflicts.push(format!(
                "--ws-action-inflight (running={}, requested={})",
                existing
                    .ws_action_inflight
                    .map_or_else(|| "unset".to_owned(), |v| v.to_string()),
                req_val
            ));
        }
    }

    if !conflicts.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "velod ({}) is already running (pid {}) with incompatible settings: {}. \
                 Run `velo stop --environment {}` first.",
                requested.environment,
                existing.pid,
                conflicts.join(", "),
                requested.environment,
            ),
        ));
    }
    Ok(())
}

fn daemon_mode_label(info: &DaemonInfo) -> &'static str {
    match info.execution_mode() {
        DaemonExecutionMode::Live => "LIVE",
        DaemonExecutionMode::ReadOnly => "read-only",
        DaemonExecutionMode::Simulated => "simulated",
    }
}

pub fn write_start_status(
    stdout: &mut impl Write,
    info: &DaemonInfo,
    freshly_started: bool,
) -> io::Result<()> {
    let mode = daemon_mode_label(info);
    let prefix = if freshly_started {
        format!("velo: started velod ({})", info.environment)
    } else {
        format!("velo: velod ({}) is already running", info.environment)
    };
    if let Some(path) = &info.log_path {
        writeln!(
            stdout,
            "{prefix} (pid={}, mode={mode}, offline={}, book_feed={}, log={path})",
            info.pid, info.offline, info.book_feed,
        )
    } else {
        writeln!(
            stdout,
            "{prefix} (pid={}, mode={mode}, offline={}, book_feed={})",
            info.pid, info.offline, info.book_feed,
        )
    }
}

/// Evaluates a resolved `velo start` outcome. Skips the already-running compatibility check when
/// `spawned_pid == Some(info.pid)` (the daemon this `velo start` process just spawned, e.g. with
/// `--clear-risk-limits`), returning `Ok(true)` for a freshly started child or `Ok(false)` when
/// converging on a compatible pre-existing / concurrent-winner daemon.
fn finalize_start_outcome(
    info: &DaemonInfo,
    args: &StartArgs,
    spawned_pid: Option<u32>,
) -> io::Result<bool> {
    if info.environment != args.environment {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "IPC endpoint for {} reported environment {}",
                args.environment, info.environment
            ),
        ));
    }
    if spawned_pid == Some(info.pid) {
        return Ok(true);
    }
    check_start_compatibility(info, args)?;
    Ok(false)
}

pub async fn prepare_start(
    endpoint: &Endpoint,
    args: &StartArgs,
) -> io::Result<(DaemonInfo, bool)> {
    match probe_or_wait_for_existing(endpoint, args.environment, PROBE_ATTEMPT_TIMEOUT).await? {
        DaemonProbe::Ready(existing) => {
            finalize_start_outcome(&existing, args, None)?;
            return Ok((*existing, false));
        }
        DaemonProbe::LegacyReady => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "an older velod ({}) is already running and does not support daemon_info; stop it before running `velo start`",
                    args.environment
                ),
            ));
        }
        DaemonProbe::Transitioning(error) => return Err(io::Error::other(error)),
        DaemonProbe::NotRunning => {}
    }

    let (probe, spawned_pid) = spawn_or_converge(endpoint, args).await?;
    let info = match probe {
        DaemonProbe::Ready(info) => *info,
        DaemonProbe::LegacyReady => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "an older velod ({}) is already running and does not support daemon_info; stop it before running `velo start`",
                    args.environment
                ),
            ));
        }
        DaemonProbe::Transitioning(error) => return Err(io::Error::other(error)),
        DaemonProbe::NotRunning => {
            return Err(io::Error::other(format!(
                "velod ({}) exited before becoming ready",
                args.environment
            )));
        }
    };
    let freshly_started = finalize_start_outcome(&info, args, spawned_pid)?;
    Ok((info, freshly_started))
}

/// Probes an already-running daemon's [`DaemonProbe`] status without spawning a new daemon.
pub async fn probe_daemon_status(environment: Environment) -> Option<DaemonProbe> {
    let endpoint = Endpoint::for_environment(environment).ok()?;
    query_daemon_info(&endpoint, CONTROL_TIMEOUT).await.ok()
}

/// Probes an already-running daemon's [`DaemonInfo`] without spawning a new daemon.
#[allow(dead_code)]
pub async fn probe_daemon_info(environment: Environment) -> Option<DaemonInfo> {
    match probe_daemon_status(environment).await? {
        DaemonProbe::Ready(info) => Some(*info),
        DaemonProbe::LegacyReady | DaemonProbe::NotRunning | DaemonProbe::Transitioning(_) => None,
    }
}

pub async fn run_stop(args: StopArgs) -> Result<ExitCode, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(args.environment)?;
    let stopped = stop_daemon_on_endpoint(&endpoint, args.environment).await?;
    let mut stdout = io::stdout().lock();
    if stopped {
        writeln!(stdout, "velo: stopped velod ({})", args.environment)?;
    } else {
        writeln!(stdout, "velo: velod ({}) is not running", args.environment)?;
    }
    stdout.flush()?;
    Ok(ExitCode::SUCCESS)
}

async fn stop_daemon_on_endpoint(
    endpoint: &Endpoint,
    environment: Environment,
) -> io::Result<bool> {
    // Wait for application-level readiness via DaemonInfo before sending Shutdown so we never
    // queue a Shutdown frame into an unaccepted backlog while LiveNode is still initializing.
    match probe_or_wait_for_existing(endpoint, environment, PROBE_ATTEMPT_TIMEOUT).await? {
        DaemonProbe::NotRunning => return Ok(false),
        DaemonProbe::LegacyReady => {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "an older velod ({environment}) is running and does not support IPC shutdown; stop it directly with a signal"
                ),
            ));
        }
        DaemonProbe::Ready(_) | DaemonProbe::Transitioning(_) => {}
    }

    let stopped = send_shutdown(endpoint, CONTROL_TIMEOUT).await?;
    if !stopped {
        return Ok(false);
    }

    wait_for_endpoint_release(endpoint, environment, DAEMON_STOP_TIMEOUT).await?;
    Ok(true)
}

pub async fn run_status(args: StatusArgs) -> Result<ExitCode, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(args.environment)?;
    let mut stdout = io::stdout().lock();
    match query_daemon_info(&endpoint, CONTROL_TIMEOUT).await? {
        DaemonProbe::Ready(info) => {
            output::write_daemon_status(&mut stdout, &info)?;
        }
        DaemonProbe::LegacyReady => {
            writeln!(
                stdout,
                "velo: velod ({}) is running (legacy daemon without daemon_info)",
                args.environment
            )?;
        }
        DaemonProbe::Transitioning(error) => return Err(error.into()),
        DaemonProbe::NotRunning => {
            writeln!(stdout, "velo: velod ({}) is not running", args.environment)?;
        }
    }
    stdout.flush()?;
    Ok(ExitCode::SUCCESS)
}

/// Ensures an application-ready `velod` is serving `environment` before sending a normal DSL
/// command: probes/waits for an already-bound daemon via `DaemonInfo` (falling back cleanly for
/// older daemons that do not implement `DaemonInfo`), or auto-spawns a detached read-only `velod`
/// if none is running, returning the observed [`DaemonProbe`] so callers can inspect live mode.
pub async fn ensure_ready_for_command(environment: Environment) -> Result<DaemonProbe, io::Error> {
    let endpoint = Endpoint::for_environment(environment)?;
    match probe_or_wait_for_existing(&endpoint, environment, PROBE_ATTEMPT_TIMEOUT).await? {
        DaemonProbe::NotRunning => {}
        probe => return Ok(probe),
    }
    let spec = auto_start_spec(environment);
    let (probe, _) = spawn_or_converge(&endpoint, &spec).await?;
    Ok(probe)
}

/// Serializes the final endpoint check + log rotation + detached spawn behind a cross-process
/// advisory file lock, holding the lock until the spawned child binds its IPC endpoint, exits
/// early, or the unified startup deadline expires so concurrent launchers never spawn duplicate
/// daemons or double-rotate logs.
/// Returns `(probe, spawned_pid)` where `spawned_pid` is `Some(pid)` only when this process
/// spawned the child itself.
async fn spawn_or_converge(
    endpoint: &Endpoint,
    spec: &StartArgs,
) -> io::Result<(DaemonProbe, Option<u32>)> {
    let data_dir = velo_data_dir()?;
    let namespace = current_ipc_namespace()?;
    spawn_or_converge_with_timeout(
        endpoint,
        spec,
        &data_dir,
        namespace.as_deref(),
        DAEMON_READY_TIMEOUT,
        None,
    )
    .await
}

async fn acquire_launch_lock_until(
    data_dir: &Path,
    environment: Environment,
    namespace: Option<&str>,
    deadline: Instant,
    ready_timeout: Duration,
) -> io::Result<File> {
    const LOCK_POLL_INTERVAL: Duration = Duration::from_millis(15);
    loop {
        let lock_dir = data_dir.to_path_buf();
        let lock_ns = namespace.map(str::to_owned);
        if let Some(lock) = tokio::task::spawn_blocking(move || {
            try_acquire_daemon_launch_lock_in(&lock_dir, environment, lock_ns.as_deref())
        })
        .await
        .map_err(io::Error::other)??
        {
            return Ok(lock);
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(startup_timeout_error(environment, ready_timeout, None, 0));
        }
        sleep(LOCK_POLL_INTERVAL.min(remaining)).await;
    }
}

/// RAII Windows Job Object (WITHOUT `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) tracking the entire
/// process tree spawned during `velod` startup so pre-bind and post-bind timeouts terminate every
/// descendant while healthy startups simply close the handle leaving `velod` completely alive.
#[cfg(windows)]
struct ChildJob {
    handle: windows_sys::Win32::Foundation::HANDLE,
}

#[cfg(windows)]
impl ChildJob {
    fn create_and_assign(child: &Child) -> io::Result<Self> {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::JobObjects::{AssignProcessToJobObject, CreateJobObjectW};

        // Intentionally do NOT set `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` so closing this handle
        // on healthy startup never terminates the detached `velod` or its future children.
        // SAFETY: null security attributes and null name create a private anonymous job object.
        let handle = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        let job = Self { handle };
        // SAFETY: `job.handle` is a valid job handle and `child.as_raw_handle()` is a live
        // suspended process handle owned by `child`.
        if unsafe { AssignProcessToJobObject(job.handle, child.as_raw_handle()) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(job)
    }

    fn has_active_processes(&self) -> io::Result<bool> {
        use windows_sys::Win32::System::JobObjects::{
            JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
            QueryInformationJobObject,
        };

        // SAFETY: POD struct safe to zero-initialize.
        let mut info: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { std::mem::zeroed() };
        let mut returned = 0u32;
        // SAFETY: `info` matches `JobObjectBasicAccountingInformation` size and alignment.
        let ok = unsafe {
            QueryInformationJobObject(
                self.handle,
                JobObjectBasicAccountingInformation,
                (&raw mut info).cast(),
                std::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                &mut returned,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(info.ActiveProcesses > 0)
    }

    fn contains_pid(&self, pid: u32) -> bool {
        use windows_sys::Win32::{
            Foundation::ERROR_MORE_DATA,
            System::JobObjects::{
                JOBOBJECT_BASIC_PROCESS_ID_LIST, JobObjectBasicProcessIdList,
                QueryInformationJobObject,
            },
        };

        let mut words = 64usize;
        loop {
            let mut buffer = vec![0usize; words];
            let byte_len = (buffer.len() * std::mem::size_of::<usize>()) as u32;
            let mut returned = 0u32;
            // SAFETY: `buffer` is `usize`-aligned (>= align of `JOBOBJECT_BASIC_PROCESS_ID_LIST`)
            // and `byte_len` is its exact capacity in bytes.
            let ok = unsafe {
                QueryInformationJobObject(
                    self.handle,
                    JobObjectBasicProcessIdList,
                    buffer.as_mut_ptr().cast(),
                    byte_len,
                    &mut returned,
                )
            };
            if ok == 0 {
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(ERROR_MORE_DATA as i32) && words < 4096 {
                    words *= 2;
                    continue;
                }
                return false;
            }
            // SAFETY: `QueryInformationJobObject` succeeded and initialized the header + entries.
            let list = unsafe { &*buffer.as_ptr().cast::<JOBOBJECT_BASIC_PROCESS_ID_LIST>() };
            let count = list.NumberOfProcessIdsInList as usize;
            let list_ptr = std::ptr::addr_of!(list.ProcessIdList) as *const usize;
            let header_words =
                (list_ptr as usize - buffer.as_ptr() as usize) / std::mem::size_of::<usize>();
            let valid_count = count.min(buffer.len().saturating_sub(header_words));
            // SAFETY: `valid_count` entries fit within `buffer` starting at `ProcessIdList`.
            let pids = unsafe { std::slice::from_raw_parts(list_ptr, valid_count) };
            return pids.contains(&(pid as usize));
        }
    }

    fn terminate(&self) {
        use windows_sys::Win32::System::JobObjects::TerminateJobObject;
        // SAFETY: `self.handle` is a valid owned Job Object handle.
        unsafe {
            TerminateJobObject(self.handle, 1);
        }
    }

    fn wait_until_empty(&self, max_wait: Duration) {
        let deadline = std::time::Instant::now() + max_wait;
        while std::time::Instant::now() < deadline {
            match self.has_active_processes() {
                Ok(false) | Err(_) => break,
                Ok(true) => std::thread::sleep(Duration::from_millis(10)),
            }
        }
    }
}

#[cfg(windows)]
impl Drop for ChildJob {
    fn drop(&mut self) {
        // SAFETY: `self.handle` is an owned non-null handle without KILL_ON_JOB_CLOSE.
        unsafe {
            windows_sys::Win32::Foundation::CloseHandle(self.handle);
        }
    }
}

#[cfg(windows)]
fn resume_suspended_process_threads(pid: u32) -> io::Result<()> {
    use windows_sys::Win32::{
        Foundation::{CloseHandle, INVALID_HANDLE_VALUE},
        System::{
            Diagnostics::ToolHelp::{
                CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First,
                Thread32Next,
            },
            Threading::{OpenThread, ResumeThread, THREAD_SUSPEND_RESUME},
        },
    };

    // SAFETY: `TH32CS_SNAPTHREAD` snapshots system threads and returns a handle or `INVALID_HANDLE_VALUE`.
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }

    let result = (|| {
        // SAFETY: POD struct safe to zero-initialize; `dwSize` must be set before `Thread32First`.
        let mut entry: THREADENTRY32 = unsafe { std::mem::zeroed() };
        entry.dwSize = std::mem::size_of::<THREADENTRY32>() as u32;
        // SAFETY: `snapshot` is valid and `entry.dwSize` is initialized.
        if unsafe { Thread32First(snapshot, &mut entry) } == 0 {
            return Err(io::Error::last_os_error());
        }

        let mut resumed = 0usize;
        loop {
            if entry.th32OwnerProcessID == pid {
                // SAFETY: opening a thread belonging to our freshly spawned suspended child.
                let thread = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
                if thread.is_null() {
                    return Err(io::Error::last_os_error());
                }
                // SAFETY: `thread` is a valid handle opened with `THREAD_SUSPEND_RESUME`.
                let prev_count = unsafe { ResumeThread(thread) };
                // SAFETY: closing our owned thread handle.
                unsafe {
                    CloseHandle(thread);
                }
                if prev_count == u32::MAX {
                    return Err(io::Error::last_os_error());
                }
                resumed += 1;
            }
            entry.dwSize = std::mem::size_of::<THREADENTRY32>() as u32;
            // SAFETY: `snapshot` is valid and `entry.dwSize` is initialized.
            if unsafe { Thread32Next(snapshot, &mut entry) } == 0 {
                break;
            }
        }

        if resumed == 0 {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no suspended thread found for spawned velod process (pid {pid})"),
            ));
        }
        Ok(())
    })();

    // SAFETY: closing our owned snapshot handle.
    unsafe {
        CloseHandle(snapshot);
    }
    result
}

#[cfg(not(windows))]
struct ChildJob;

fn tree_has_active_processes(child: &Child, child_job: Option<&ChildJob>) -> bool {
    #[cfg(windows)]
    {
        let _ = child;
        child_job
            .and_then(|job| job.has_active_processes().ok())
            .unwrap_or(false)
    }
    #[cfg(unix)]
    {
        let _ = child_job;
        if let Ok(pid) = libc::pid_t::try_from(child.id())
            && pid > 0
        {
            // SAFETY: `kill(-pid, 0)` probes process-group liveness without delivering a signal;
            // POSIX preserves PGID `pid` while any descendant remains in the group.
            let rc = unsafe { libc::kill(-pid, 0) };
            if rc == 0 {
                return true;
            }
            return io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH);
        }
        false
    }
}

fn tree_contains_pid(spawned_pid: u32, child_job: Option<&ChildJob>, candidate_pid: u32) -> bool {
    if candidate_pid == spawned_pid {
        return true;
    }
    #[cfg(windows)]
    {
        child_job.is_some_and(|job| job.contains_pid(candidate_pid))
    }
    #[cfg(unix)]
    {
        let _ = child_job;
        if let (Ok(pgid), Ok(cpid)) = (
            libc::pid_t::try_from(spawned_pid),
            libc::pid_t::try_from(candidate_pid),
        ) && pgid > 0
            && cpid > 0
        {
            // SAFETY: `getpgid` is a safe read-only syscall returning the process group ID or -1.
            return unsafe { libc::getpgid(cpid) == pgid };
        }
        false
    }
}

fn terminate_and_reap_child(child: &mut Child, child_job: Option<&ChildJob>) {
    #[cfg(windows)]
    if let Some(job) = child_job {
        job.terminate();
    }
    #[cfg(unix)]
    {
        let _ = child_job;
        if tree_has_active_processes(child, child_job)
            && let Ok(pid) = libc::pid_t::try_from(child.id())
            && pid > 0
        {
            // SAFETY: `detach_child` placed `child` in its own process group (`pgid == pid`) and
            // `tree_has_active_processes` confirmed members remain in that group.
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    #[cfg(windows)]
    if let Some(job) = child_job {
        job.wait_until_empty(Duration::from_secs(2));
    }
}

async fn spawn_or_converge_with_timeout(
    endpoint: &Endpoint,
    spec: &StartArgs,
    data_dir: &Path,
    namespace: Option<&str>,
    ready_timeout: Duration,
    velod_bin_override: Option<&Path>,
) -> io::Result<(DaemonProbe, Option<u32>)> {
    const BIND_POLL_INTERVAL: Duration = Duration::from_millis(15);
    let deadline = Instant::now() + ready_timeout;

    for attempt in 0..2 {
        let env = spec.environment;
        let lock =
            acquire_launch_lock_until(data_dir, env, namespace, deadline, ready_timeout).await?;

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            drop(lock);
            return Err(startup_timeout_error(env, ready_timeout, None, 0));
        }

        if endpoint_in_use(endpoint).await? {
            drop(lock);
            match wait_for_existing_ready_with_timeout(endpoint, env, remaining).await? {
                DaemonProbe::NotRunning if attempt == 0 => continue,
                probe => return Ok((probe, None)),
            }
        }

        let (mut child, child_job, log_path, log_start_offset) =
            spawn_detached_velod_in(spec, data_dir, namespace, velod_bin_override)?;
        let spawned_pid = child.id();

        // Keep holding BOTH `child_job` and `lock` until either the IPC endpoint is bound, the
        // entire launched process tree has exited, or the unified startup deadline expires.
        let mut bound = false;
        let mut exited = None;
        loop {
            if endpoint_in_use(endpoint).await.unwrap_or(false) {
                bound = true;
                break;
            }
            if exited.is_none() {
                match child.try_wait() {
                    Ok(status) => exited = status,
                    Err(error) => {
                        terminate_and_reap_child(&mut child, child_job.as_ref());
                        #[cfg(windows)]
                        drop(child_job);
                        drop(lock);
                        return Err(error);
                    }
                }
            }
            if exited.is_some() && !tree_has_active_processes(&child, child_job.as_ref()) {
                break;
            }
            let remaining_poll = deadline.saturating_duration_since(Instant::now());
            if remaining_poll.is_zero() {
                break;
            }
            sleep(BIND_POLL_INTERVAL.min(remaining_poll)).await;
        }

        let tree_alive = exited.is_none() || tree_has_active_processes(&child, child_job.as_ref());
        if !bound && tree_alive && Instant::now() >= deadline {
            // Perform one final boundary check in case the child or its descendant bound right
            // at the deadline.
            if endpoint_in_use(endpoint).await.unwrap_or(false) {
                bound = true;
            } else {
                // Terminate and reap the entire still-pre-bind child tree BEFORE dropping
                // `child_job` and BEFORE releasing `lock` so no descendant can bind IPC later.
                terminate_and_reap_child(&mut child, child_job.as_ref());
                #[cfg(windows)]
                drop(child_job);
                drop(lock);
                return Err(startup_timeout_error(
                    env,
                    ready_timeout,
                    Some(&log_path),
                    log_start_offset,
                ));
            }
        }
        // Release the launch lock once bound (or the entire tree exited), while keeping
        // `child_job` alive through readiness verification so post-bind timeouts also clean up.
        drop(lock);

        let _ = bound;
        let remaining = deadline.saturating_duration_since(Instant::now());
        let info = wait_for_daemon_ready_with_timeout(
            endpoint,
            Some(&mut child),
            child_job.as_ref(),
            exited,
            Some(&log_path),
            log_start_offset,
            env,
            remaining,
            ready_timeout,
        )
        .await?;
        let resolved_spawned_pid = match &info {
            DaemonProbe::Ready(daemon)
                if tree_contains_pid(spawned_pid, child_job.as_ref(), daemon.pid) =>
            {
                Some(daemon.pid)
            }
            _ => Some(spawned_pid),
        };
        // Healthy startup: close the Job Object handle (without KILL_ON_JOB_CLOSE) leaving
        // `velod` completely alive.
        #[cfg(windows)]
        drop(child_job);
        return Ok((info, resolved_spawned_pid));
    }

    Err(io::Error::other(format!(
        "velod ({}) failed to start after concurrent endpoint disappearance",
        spec.environment
    )))
}

fn format_budget(duration: Duration) -> String {
    if duration.subsec_nanos() == 0 {
        format!("{} seconds", duration.as_secs())
    } else {
        format!("{duration:?}")
    }
}

fn startup_timeout_error(
    environment: Environment,
    total_budget: Duration,
    log_path: Option<&Path>,
    log_start_offset: u64,
) -> io::Error {
    let tail = log_path
        .map(|path| read_log_tail(path, log_start_offset))
        .unwrap_or_default();
    let mut message = format!(
        "velod ({environment}) did not become ready within {}",
        format_budget(total_budget)
    );
    if let Some(path) = log_path {
        message.push_str(&format!("\nlog: {}", path.display()));
    }
    if !tail.is_empty() {
        message.push_str(&format!("\n{tail}"));
    }
    io::Error::new(io::ErrorKind::TimedOut, message)
}

/// Probes an existing daemon; if the IPC endpoint is already bound and mid-startup
/// (returning a transient probe error such as `TimedOut`, `WouldBlock`, `UnexpectedEof`,
/// `BrokenPipe`, `ConnectionReset`, Windows `ERROR_PIPE_BUSY`, or `ConnectionRefused` while
/// `endpoint_in_use` is true on a full macOS/Unix accept queue), waits for it to become ready
/// via [`wait_for_existing_ready_with_timeout`]. Returns `DaemonProbe::NotRunning` only when
/// `endpoint_in_use` confirms no daemon is bound so callers can fall through cleanly to spawn.
async fn probe_or_wait_for_existing(
    endpoint: &Endpoint,
    environment: Environment,
    initial_timeout: Duration,
) -> io::Result<DaemonProbe> {
    probe_or_wait_for_existing_with(
        environment,
        initial_timeout,
        DAEMON_READY_TIMEOUT,
        |attempt_timeout| query_daemon_info(endpoint, attempt_timeout),
        || endpoint_in_use(endpoint),
    )
    .await
}

async fn probe_or_wait_for_existing_with<ProbeFn, ProbeFut, InUseFn, InUseFut>(
    environment: Environment,
    initial_timeout: Duration,
    max_wait: Duration,
    mut probe_fn: ProbeFn,
    mut in_use_fn: InUseFn,
) -> io::Result<DaemonProbe>
where
    ProbeFn: FnMut(Duration) -> ProbeFut,
    ProbeFut: Future<Output = io::Result<DaemonProbe>>,
    InUseFn: FnMut() -> InUseFut,
    InUseFut: Future<Output = io::Result<bool>>,
{
    match probe_fn(initial_timeout).await {
        Ok(DaemonProbe::NotRunning) => {
            if in_use_fn().await.unwrap_or(false) {
                wait_for_existing_ready_with(environment, max_wait, probe_fn, in_use_fn).await
            } else {
                Ok(DaemonProbe::NotRunning)
            }
        }
        Ok(probe) => Ok(probe),
        Err(error) if is_not_running_error(&error) => {
            if in_use_fn().await.unwrap_or(false) {
                wait_for_existing_ready_with(environment, max_wait, probe_fn, in_use_fn).await
            } else {
                Ok(DaemonProbe::NotRunning)
            }
        }
        Err(error) if is_transient_startup_probe_error(&error) => {
            wait_for_existing_ready_with(environment, max_wait, probe_fn, in_use_fn).await
        }
        Err(error) => Err(error),
    }
}

/// Waits for an already-bound `velod` (e.g., mid-startup on a concurrent cold start) to reply
/// to `DaemonInfo`. Returns `DaemonProbe::NotRunning` promptly if the endpoint disappears before
/// replying so callers do not spin for the full 25s readiness budget.
async fn wait_for_existing_ready_with_timeout(
    endpoint: &Endpoint,
    environment: Environment,
    max_wait: Duration,
) -> Result<DaemonProbe, io::Error> {
    wait_for_existing_ready_with(
        environment,
        max_wait,
        |attempt_timeout| query_daemon_info(endpoint, attempt_timeout),
        || endpoint_in_use(endpoint),
    )
    .await
}

async fn wait_for_existing_ready_with<ProbeFn, ProbeFut, InUseFn, InUseFut>(
    environment: Environment,
    max_wait: Duration,
    mut probe_fn: ProbeFn,
    mut in_use_fn: InUseFn,
) -> Result<DaemonProbe, io::Error>
where
    ProbeFn: FnMut(Duration) -> ProbeFut,
    ProbeFut: Future<Output = io::Result<DaemonProbe>>,
    InUseFn: FnMut() -> InUseFut,
    InUseFut: Future<Output = io::Result<bool>>,
{
    let deadline = Instant::now() + max_wait;
    let mut backoff = INITIAL_BACKOFF;

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if !remaining.is_zero() {
            match probe_fn(PROBE_ATTEMPT_TIMEOUT.min(remaining)).await {
                Ok(DaemonProbe::NotRunning) => {
                    if !in_use_fn().await.unwrap_or(false) {
                        return Ok(DaemonProbe::NotRunning);
                    }
                }
                Ok(probe) => return Ok(probe),
                Err(error) if is_not_running_error(&error) => {
                    if !in_use_fn().await.unwrap_or(false) {
                        return Ok(DaemonProbe::NotRunning);
                    }
                }
                Err(error) if is_transient_startup_probe_error(&error) => {
                    if !in_use_fn().await.unwrap_or(false) {
                        return Ok(DaemonProbe::NotRunning);
                    }
                }
                Err(error) => return Err(error),
            }
        }

        let now = Instant::now();
        if now >= deadline {
            return Err(startup_timeout_error(environment, max_wait, None, 0));
        }

        sleep(backoff.min(deadline - now)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

fn is_transient_startup_probe_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::TimedOut
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
    ) || is_pipe_busy_error(error)
}

/// Returns true when an IPC `connect()` error indicates no daemon is listening.
pub fn is_not_running_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
    )
}

/// Returns true when a Windows named-pipe `connect()` timed out because the server has not yet
/// entered its accept loop (e.g. a concurrent `velod` still running `wait_until_running`).
pub fn is_pipe_busy_error(error: &io::Error) -> bool {
    #[cfg(windows)]
    {
        const ERROR_PIPE_BUSY: i32 = 231;
        error.raw_os_error() == Some(ERROR_PIPE_BUSY)
    }
    #[cfg(not(windows))]
    {
        let _ = error;
        false
    }
}

fn is_legacy_daemon_protocol_error(error: &CommandError) -> bool {
    matches!(
        error.code.as_str(),
        "invalid_frame" | "unsupported_protocol_version"
    )
}

pub async fn query_daemon_info(
    endpoint: &Endpoint,
    attempt_timeout: Duration,
) -> io::Result<DaemonProbe> {
    let result = timeout(attempt_timeout, async {
        let mut stream = match connect(endpoint).await {
            Ok(stream) => stream,
            Err(error) if is_not_running_error(&error) => {
                if endpoint_in_use(endpoint).await.unwrap_or(false) {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        format!("velod IPC endpoint is busy ({error})"),
                    ));
                }
                return Ok(DaemonProbe::NotRunning);
            }
            Err(error) => return Err(error),
        };
        write_frame(
            &mut stream,
            &IpcRequest::Control(ControlRequest::DaemonInfo),
        )
        .await
        .map_err(frame_to_io)?;
        match read_frame::<_, Reply>(&mut stream).await {
            Ok(Some(Reply::DaemonInfo { info })) => Ok(DaemonProbe::Ready(Box::new(info))),
            Ok(Some(Reply::CommandError { error })) if is_legacy_daemon_protocol_error(&error) => {
                Ok(DaemonProbe::LegacyReady)
            }
            Ok(Some(Reply::CommandError { error })) if error.code == "transition_in_progress" => {
                Ok(DaemonProbe::Transitioning(error))
            }
            Ok(Some(Reply::CommandError { error })) => Err(io::Error::other(error.to_string())),
            Ok(Some(_)) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "velod returned an unexpected reply to daemon_info",
            )),
            Ok(None) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "velod closed the connection before replying to daemon_info",
            )),
            Err(FrameError::InvalidMessage(_)) => Ok(DaemonProbe::LegacyReady),
            Err(error) => Err(frame_to_io(error)),
        }
    })
    .await;

    match result {
        Ok(inner) => inner,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "timed out waiting for velod daemon_info",
        )),
    }
}

async fn send_shutdown(endpoint: &Endpoint, attempt_timeout: Duration) -> io::Result<bool> {
    send_shutdown_with(
        attempt_timeout,
        |step_timeout| send_shutdown_attempt(endpoint, step_timeout),
        || endpoint_in_use(endpoint),
    )
    .await
}

async fn send_shutdown_attempt(endpoint: &Endpoint, step_timeout: Duration) -> io::Result<bool> {
    let attempt = timeout(step_timeout, async {
        let mut stream = match connect(endpoint).await {
            Ok(stream) => stream,
            Err(error) if is_not_running_error(&error) => {
                if endpoint_in_use(endpoint).await.unwrap_or(false) {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        format!("velod IPC endpoint is busy ({error})"),
                    ));
                }
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        write_frame(&mut stream, &IpcRequest::Control(ControlRequest::Shutdown))
            .await
            .map_err(frame_to_io)?;
        match read_frame::<_, Reply>(&mut stream)
            .await
            .map_err(frame_to_io)?
        {
            Some(Reply::ShutdownAck) => Ok(true),
            Some(Reply::CommandError { error }) => Err(io::Error::other(error.to_string())),
            Some(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "velod returned an unexpected reply to shutdown",
            )),
            // Never treat a clean EOF without ShutdownAck as an acknowledged shutdown.
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "velod closed the connection without sending shutdown_ack",
            )),
        }
    })
    .await;

    match attempt {
        Ok(inner) => inner,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "timed out waiting for velod shutdown acknowledgement",
        )),
    }
}

async fn send_shutdown_with<AttemptFn, AttemptFut, InUseFn, InUseFut>(
    attempt_timeout: Duration,
    mut attempt_fn: AttemptFn,
    mut in_use_fn: InUseFn,
) -> io::Result<bool>
where
    AttemptFn: FnMut(Duration) -> AttemptFut,
    AttemptFut: Future<Output = io::Result<bool>>,
    InUseFn: FnMut() -> InUseFut,
    InUseFut: Future<Output = io::Result<bool>>,
{
    let deadline = Instant::now() + attempt_timeout;
    let mut backoff = INITIAL_BACKOFF;
    let mut last_error: Option<io::Error> = None;

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(last_error.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out waiting for velod shutdown acknowledgement",
                )
            }));
        }

        match attempt_fn(PROBE_ATTEMPT_TIMEOUT.min(remaining)).await {
            Ok(true) => return Ok(true),
            Ok(false) => {
                if !in_use_fn().await.unwrap_or(false) {
                    return Ok(false);
                }
                last_error = Some(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "velod IPC endpoint is busy during shutdown",
                ));
            }
            Err(error) if is_not_running_error(&error) => {
                if !in_use_fn().await.unwrap_or(false) {
                    return Ok(false);
                }
                last_error = Some(error);
            }
            Err(error) if is_transient_startup_probe_error(&error) => {
                if !in_use_fn().await.unwrap_or(true) {
                    return Ok(true);
                }
                last_error = Some(error);
            }
            Err(error) => return Err(error),
        }

        let now = Instant::now();
        if now >= deadline {
            return Err(last_error.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out waiting for velod shutdown acknowledgement",
                )
            }));
        }
        sleep(backoff.min(deadline - now)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn wait_for_endpoint_release(
    endpoint: &Endpoint,
    environment: Environment,
    max_wait: Duration,
) -> io::Result<()> {
    let deadline = Instant::now() + max_wait;
    let mut backoff = INITIAL_BACKOFF;
    loop {
        if !endpoint_in_use(endpoint).await? {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "velod ({environment}) did not release its IPC endpoint within {} seconds",
                    max_wait.as_secs()
                ),
            ));
        }
        sleep(backoff.min(deadline - now)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_daemon_ready_with_timeout(
    endpoint: &Endpoint,
    mut child: Option<&mut Child>,
    child_job: Option<&ChildJob>,
    mut exited: Option<ExitStatus>,
    log_path: Option<&Path>,
    log_start_offset: u64,
    environment: Environment,
    max_wait: Duration,
    total_budget: Duration,
) -> io::Result<DaemonProbe> {
    let deadline = Instant::now() + max_wait;
    let mut backoff = INITIAL_BACKOFF;

    loop {
        if exited.is_none()
            && let Some(proc) = child.as_deref_mut()
            && let Some(status) = proc.try_wait()?
        {
            exited = Some(status);
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if !remaining.is_zero() {
            match query_daemon_info(endpoint, PROBE_ATTEMPT_TIMEOUT.min(remaining)).await {
                Ok(DaemonProbe::NotRunning) => {}
                Ok(probe) => return Ok(probe),
                Err(error)
                    if is_transient_startup_probe_error(&error) || is_not_running_error(&error) => {
                }
                Err(error) => return Err(error),
            }
        }

        if exited.is_none()
            && let Some(proc) = child.as_deref_mut()
            && let Some(status) = proc.try_wait()?
        {
            exited = Some(status);
        }

        let tree_alive = child
            .as_deref()
            .is_some_and(|proc| tree_has_active_processes(proc, child_job));
        if let Some(status) = exited
            && !tree_alive
        {
            // Only treat early exit as failure once the entire launched process tree has exited
            // AND no winning concurrent daemon is occupying the endpoint.
            if !endpoint_in_use(endpoint).await.unwrap_or(false) {
                let tail = log_path
                    .map(|path| read_log_tail(path, log_start_offset))
                    .unwrap_or_default();
                let mut message = format!("velod ({environment}) exited during startup ({status})");
                if let Some(path) = log_path {
                    message.push_str(&format!("\nlog: {}", path.display()));
                }
                if !tail.is_empty() {
                    message.push_str(&format!("\n{tail}"));
                }
                return Err(io::Error::other(message));
            }
        }

        let now = Instant::now();
        if now >= deadline {
            // Terminate and reap the entire launched process tree on post-bind readiness timeout
            // so a stuck daemon or descendant cannot become ready after timeout is reported.
            if let Some(proc) = child.as_deref_mut() {
                terminate_and_reap_child(proc, child_job);
            }
            return Err(startup_timeout_error(
                environment,
                total_budget,
                log_path,
                log_start_offset,
            ));
        }

        sleep(backoff.min(deadline - now)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

fn spawn_detached_velod_in(
    spec: &StartArgs,
    data_dir: &Path,
    namespace: Option<&str>,
    velod_bin_override: Option<&Path>,
) -> io::Result<(Child, Option<ChildJob>, PathBuf, u64)> {
    let velod_bin = match velod_bin_override {
        Some(path) => path.to_path_buf(),
        None => resolve_velod_binary()?,
    };
    ensure_private_dir(data_dir)?;
    let log_path = daemon_log_path_in(data_dir, spec.environment, namespace)?;
    if let Some(parent) = log_path.parent() {
        ensure_private_dir(parent)?;
    }
    rotate_log_if_needed(&log_path, DEFAULT_LOG_ROTATE_BYTES)?;

    let stdout_file = open_private_append(&log_path)?;
    let log_start_offset = stdout_file.metadata().map(|meta| meta.len()).unwrap_or(0);
    let stderr_file = stdout_file.try_clone()?;

    let mut command = Command::new(&velod_bin);
    command
        .args(build_velod_args(spec))
        .env("VELO_DATA_DIR", data_dir)
        .env("VELO_DAEMON_LOG_PATH", &log_path)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file));
    if let Some(ns) = namespace {
        command.env("VELO_IPC_NAMESPACE", ns);
    }

    detach_child(&mut command);

    let child = command.spawn().map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("failed to spawn {}: {error}", velod_bin.display()),
        )
    })?;
    #[cfg(windows)]
    let mut child = child;
    #[cfg(windows)]
    let child_job = match ChildJob::create_and_assign(&child) {
        Ok(job) => Some(job),
        Err(error) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(io::Error::new(
                error.kind(),
                format!("failed to assign velod child process to Windows Job Object: {error}"),
            ));
        }
    };
    #[cfg(windows)]
    if let Err(error) = resume_suspended_process_threads(child.id()) {
        terminate_and_reap_child(&mut child, child_job.as_ref());
        drop(child_job);
        return Err(io::Error::new(
            error.kind(),
            format!("failed to resume suspended velod child process: {error}"),
        ));
    }
    #[cfg(not(windows))]
    let child_job: Option<ChildJob> = None;

    Ok((child, child_job, log_path, log_start_offset))
}

#[cfg(unix)]
fn detach_child(command: &mut Command) {
    use std::os::unix::process::CommandExt;
    command.process_group(0);
}

#[cfg(windows)]
fn detach_child(command: &mut Command) {
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::{
        Foundation::{HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, SetHandleInformation},
        System::Console::{GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE},
    };
    const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    const CREATE_SUSPENDED: u32 = 0x0000_0004;

    // Prevent the detached velod child from inheriting velo's own caller-owned stdio pipes
    // when CreateProcessW runs with bInheritHandles = TRUE for the redirected log file handles.
    for std_handle in [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE] {
        // SAFETY: GetStdHandle and SetHandleInformation are safe OS calls for our own std handles.
        unsafe {
            let handle = GetStdHandle(std_handle);
            if !handle.is_null() && handle != INVALID_HANDLE_VALUE {
                SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0);
            }
        }
    }

    // Spawn suspended at instruction 0 so the child is assigned to our Windows Job Object before
    // any user code runs or any descendant process can be spawned. Use `CREATE_NO_WINDOW` (not
    // `DETACHED_PROCESS`) so the daemon gets a hidden console session and never causes Windows to
    // pop up a visible console window for itself or console children.
    command.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW | CREATE_SUSPENDED);
}

fn resolve_velod_binary() -> io::Result<PathBuf> {
    if let Some(override_bin) = std::env::var_os("VELO_DAEMON_BIN").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(override_bin));
    }
    let current = std::env::current_exe()?;
    let dir = current.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "could not determine directory containing the velo binary",
        )
    })?;
    let candidate = dir.join(format!("velod{}", std::env::consts::EXE_SUFFIX));
    if candidate.is_file() {
        return Ok(candidate);
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!(
            "could not find sibling velod binary at {}",
            candidate.display()
        ),
    ))
}

fn read_log_tail(log_path: &Path, start_offset: u64) -> String {
    let Ok(mut file) = File::open(log_path) else {
        return String::new();
    };
    let Ok(len) = file.metadata().map(|meta| meta.len()) else {
        return String::new();
    };
    if len == 0 {
        return String::new();
    }
    let seek_to = if len > start_offset {
        let delta = len - start_offset;
        if delta > MAX_LOG_TAIL_BYTES as u64 {
            len - MAX_LOG_TAIL_BYTES as u64
        } else {
            start_offset
        }
    } else {
        len.saturating_sub(MAX_LOG_TAIL_BYTES as u64)
    };
    if file.seek(SeekFrom::Start(seek_to)).is_err() {
        return String::new();
    }
    let mut buffer = Vec::new();
    if file.read_to_end(&mut buffer).is_err() {
        return String::new();
    }
    let text = String::from_utf8_lossy(&buffer);
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let tail_start = lines.len().saturating_sub(MAX_LOG_TAIL_LINES);
    lines[tail_start..].join("\n")
}

fn frame_to_io(error: FrameError) -> io::Error {
    match error {
        FrameError::Io(io_err) => io_err,
        other => io::Error::new(io::ErrorKind::InvalidData, other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Options;

    #[test]
    fn auto_start_never_enables_execute_in_any_environment() {
        for env in [
            Environment::Paper,
            Environment::Replay,
            Environment::Testnet,
            Environment::Mainnet,
        ] {
            assert!(supports_auto_start(env));
            let spec = auto_start_spec(env);
            assert!(spec.detach);
            assert!(!spec.offline);
            let args = build_velod_args(&spec);
            assert_eq!(args, vec!["--environment", env.as_str()]);
            assert!(!args.iter().any(|arg| arg == "--execute"));
        }
    }

    #[test]
    fn start_args_passthrough_all_preset_velod_flags_and_detach_and_reject_execute() {
        let cmd = parse_control_command(
            None,
            false,
            &[
                "start",
                "--environment",
                "testnet",
                "-d",
                "--ws-action-inflight",
                "64",
                "--max-order-submit-rate",
                "400/00:00:01",
                "--max-order-modify-rate",
                "200/00:00:01",
                "--book-feed",
                "l2",
                "--max-order-notional",
                "5000",
                "--max-market-exposure",
                "20000",
            ]
            .map(str::to_owned),
        )
        .unwrap()
        .unwrap();
        let ControlCommand::Start(args) = cmd else {
            panic!("expected start command");
        };
        assert!(args.detach);
        assert_eq!(
            build_velod_args(&args),
            vec![
                "--environment",
                "testnet",
                "--book-feed",
                "l2",
                "--ws-action-inflight",
                "64",
                "--max-order-submit-rate",
                "400/00:00:01",
                "--max-order-modify-rate",
                "200/00:00:01",
                "--max-order-notional",
                "5000",
                "--max-market-exposure",
                "20000",
            ]
        );

        // `--execute` is rejected with a clear migration hint and never shown in `--help`.
        for argv in [
            vec!["start", "--execute"],
            vec!["start", "--environment", "testnet", "--execute"],
            vec!["start", "--environment=mainnet", "--execute=true"],
        ] {
            let outcome = parse_control_command(
                None,
                false,
                &argv.into_iter().map(str::to_owned).collect::<Vec<_>>(),
            );
            match outcome {
                Err(ControlParseOutcome::Error(err)) => {
                    let msg = err.to_string();
                    assert!(msg.contains("--execute"), "{msg}");
                    assert!(msg.contains("connect"), "{msg}");
                }
                other => panic!("expected migration error for --execute, got {other:?}"),
            }
        }

        // `--execute` does NOT appear in `velo start --help`.
        use clap::CommandFactory;
        let help = StartArgs::command().render_help().to_string();
        assert!(
            !help.contains("--execute"),
            "unexpected --execute in help:\n{help}"
        );
        assert!(
            help.contains("--detach"),
            "expected --detach in help:\n{help}"
        );
    }

    #[test]
    fn stop_and_status_default_to_paper_and_reject_conflicting_explicit_environments() {
        let stop_default = parse_control_command(None, false, &["stop".to_owned()])
            .unwrap()
            .unwrap();
        assert_eq!(
            stop_default,
            ControlCommand::Stop(StopArgs {
                environment: Environment::Paper
            })
        );

        let stop_sub = parse_control_command(
            None,
            false,
            &["stop", "--environment", "mainnet"].map(str::to_owned),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            stop_sub,
            ControlCommand::Stop(StopArgs {
                environment: Environment::Mainnet
            })
        );

        let status_top =
            parse_control_command(Some(Environment::Testnet), false, &["status".to_owned()])
                .unwrap()
                .unwrap();
        assert_eq!(
            status_top,
            ControlCommand::Status(StatusArgs {
                environment: Environment::Testnet
            })
        );

        // Conflicting explicit --environment flags are rejected in BOTH orders and with `=` syntax
        // across start, stop, and status through the top-level Options CLI parser.
        for subcmd in ["start", "stop", "status"] {
            for argv in [
                vec![
                    "velo",
                    "--environment",
                    "paper",
                    subcmd,
                    "--environment",
                    "mainnet",
                ],
                vec![
                    "velo",
                    "--environment",
                    "mainnet",
                    subcmd,
                    "--environment",
                    "paper",
                ],
                vec![
                    "velo",
                    "--environment=paper",
                    subcmd,
                    "--environment=mainnet",
                ],
                vec![
                    "velo",
                    "--environment=mainnet",
                    subcmd,
                    "--environment=paper",
                ],
            ] {
                let opts = Options::try_parse_from(&argv).unwrap();
                let outcome = parse_control_command(
                    opts.environment,
                    opts.instrument.is_some() || opts.workdir.is_some(),
                    &opts.command,
                );
                assert!(
                    matches!(outcome, Err(ControlParseOutcome::Error(ref e)) if e.to_string().contains("Conflicting --environment")),
                    "expected conflict for {argv:?}, got {outcome:?}"
                );
            }

            // Matching explicit environments are accepted cleanly.
            let matching = Options::try_parse_from([
                "velo",
                "--environment=testnet",
                subcmd,
                "--environment",
                "testnet",
            ])
            .unwrap();
            assert!(
                parse_control_command(matching.environment, false, &matching.command)
                    .unwrap()
                    .is_some(),
                "matching --environment should succeed for {subcmd}"
            );
        }

        // Separate argv tokens for DSL `stop buy` / `stop sell` orders must NEVER be intercepted
        // as daemon stop, including when `--instrument` or `--workdir` is set.
        for argv in [
            vec!["velo", "stop", "sell", "0.01", "at", "49000"],
            vec![
                "velo",
                "--instrument",
                "BTC",
                "stop",
                "buy",
                "0.01",
                "at",
                "51000",
            ],
            vec![
                "velo",
                "--workdir",
                "my-workspace",
                "stop",
                "sell",
                "0.01",
                "at",
                "49000",
            ],
            vec!["velo", "stop", "sell", "at", "$entry", "--edge"],
        ] {
            let opts = Options::try_parse_from(&argv).unwrap();
            let parsed = parse_control_command(
                opts.environment,
                opts.instrument.is_some() || opts.workdir.is_some(),
                &opts.command,
            )
            .unwrap();
            assert!(
                parsed.is_none(),
                "expected DSL stop order {argv:?} to bypass daemon stop, got {parsed:?}"
            );
        }

        // Regular DSL commands are not intercepted.
        assert!(
            parse_control_command(None, false, &["query", "status"].map(str::to_owned))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn compatibility_check_rejects_mismatched_core_and_explicit_risk_rate_inflight_flags() {
        let running = DaemonInfo {
            pid: 1234,
            environment: Environment::Testnet,
            execute_enabled: true,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: Some("100".parse().unwrap()),
            max_market_exposure: Some("500.50".parse().unwrap()),
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: Some("100/00:00:01".into()),
            max_order_modify_rate: Some("100/00:00:01".into()),
            ws_action_inflight: Some(24),
            db_health: None,
        };

        let base = auto_start_spec(Environment::Testnet);
        // Attaching without explicit risk/ws flags succeeds even when the running daemon is LIVE.
        assert!(check_start_compatibility(&running, &base).is_ok());

        // Exact rust_decimal::Decimal equality matches `1_000 == 1000 == 1000.00` while rejecting
        // malformed `_1000` identically to cold-start clap parsing.
        let running_thousand = DaemonInfo {
            max_order_notional: Some("1000".parse().unwrap()),
            ..running.clone()
        };
        for valid in ["1_000", "1000", "1000.00"] {
            let mut matching = base.clone();
            matching.max_order_notional = Some(valid.into());
            assert!(
                check_start_compatibility(&running_thousand, &matching).is_ok(),
                "expected {valid:?} to match 1000"
            );
        }
        for invalid in ["_1000", "1e3", " 1000 "] {
            let mut malformed = base.clone();
            malformed.max_order_notional = Some(invalid.into());
            assert!(
                validate_start_args(&malformed)
                    .unwrap_err()
                    .to_string()
                    .contains("--max-order-notional"),
                "malformed decimal {invalid:?} must fail up-front validation before probe/spawn"
            );
            assert!(
                check_start_compatibility(&running_thousand, &malformed)
                    .unwrap_err()
                    .to_string()
                    .contains("--max-order-notional"),
                "malformed/scientific/padded decimal {invalid:?} must be rejected on attach"
            );
        }

        // Backends that do not consume order rate limits (`max_order_submit_rate: None`) accept
        // repeat `velo start` with valid rate flags cleanly, while rejecting bogus rate flags on
        // BOTH cold start and repeat attach.
        let running_replay = DaemonInfo {
            pid: 5678,
            environment: Environment::Replay,
            execute_enabled: false,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
            ws_action_inflight: None,
            db_health: None,
        };
        let mut repeat_replay = auto_start_spec(Environment::Replay);
        repeat_replay.max_order_submit_rate = Some("100/00:00:60".into());
        repeat_replay.max_order_modify_rate = Some("100/00:60:00".into());
        assert!(validate_start_args(&repeat_replay).is_ok());
        assert!(check_start_compatibility(&running_replay, &repeat_replay).is_ok());

        let running_60s = DaemonInfo {
            max_order_submit_rate: Some("100/00:01:00".into()),
            max_order_modify_rate: Some("100/01:00:00".into()),
            ..running.clone()
        };
        let mut match_60s = base.clone();
        match_60s.max_order_submit_rate = Some("100/00:00:60".into());
        match_60s.max_order_modify_rate = Some("100/00:60:00".into());
        assert!(validate_start_args(&match_60s).is_ok());
        assert!(check_start_compatibility(&running_60s, &match_60s).is_ok());
        assert_eq!(
            build_velod_args(&match_60s),
            vec![
                "--environment",
                "testnet",
                "--max-order-submit-rate",
                "100/00:01:00",
                "--max-order-modify-rate",
                "100/01:00:00",
            ]
        );

        let running_noncanonical_60s = DaemonInfo {
            max_order_submit_rate: Some("100/00:00:60".into()),
            max_order_modify_rate: Some("100/00:60:00".into()),
            ..running.clone()
        };
        let mut match_canonical = base.clone();
        match_canonical.max_order_submit_rate = Some("100/00:01:00".into());
        match_canonical.max_order_modify_rate = Some("100/01:00:00".into());
        assert!(check_start_compatibility(&running_noncanonical_60s, &match_canonical).is_ok());

        let mut mismatch_60s = base.clone();
        mismatch_60s.max_order_submit_rate = Some("200/00:00:60".into());
        let mismatch_err = check_start_compatibility(&running_60s, &mismatch_60s)
            .unwrap_err()
            .to_string();
        assert!(
            mismatch_err.contains("running=100/00:01:00, requested=200/00:01:00"),
            "{mismatch_err}"
        );

        // Legacy daemons reporting signed-positive rate limits (`100/+00:00:01`,
        // `+100/+00:+00:+60`) must remain compatible with canonical CLI flags and vice versa.
        let running_legacy_signed = DaemonInfo {
            max_order_submit_rate: Some("100/+00:00:01".into()),
            max_order_modify_rate: Some("+100/+00:+00:+60".into()),
            ..running.clone()
        };
        let mut attach_canonical_to_signed = base.clone();
        attach_canonical_to_signed.max_order_submit_rate = Some("100/00:00:01".into());
        attach_canonical_to_signed.max_order_modify_rate = Some("100/00:01:00".into());
        assert!(
            check_start_compatibility(&running_legacy_signed, &attach_canonical_to_signed).is_ok()
        );

        let mut start_signed = base.clone();
        start_signed.max_order_submit_rate = Some("100/+00:00:01".into());
        start_signed.max_order_modify_rate = Some("+100/+00:+00:+60".into());
        assert!(validate_start_args(&start_signed).is_ok());
        assert!(check_start_compatibility(&running_legacy_signed, &start_signed).is_ok());
        assert_eq!(
            build_velod_args(&start_signed),
            vec![
                "--environment",
                "testnet",
                "--max-order-submit-rate",
                "100/00:00:01",
                "--max-order-modify-rate",
                "100/00:01:00",
            ]
        );

        let mut conflict_signed = base.clone();
        conflict_signed.max_order_submit_rate = Some("200/+00:00:01".into());
        let conflict_signed_err =
            check_start_compatibility(&running_legacy_signed, &conflict_signed)
                .unwrap_err()
                .to_string();
        assert!(
            conflict_signed_err.contains("running=100/00:00:01, requested=200/00:00:01"),
            "{conflict_signed_err}"
        );

        let mut conflict_signed_modify = base.clone();
        conflict_signed_modify.max_order_modify_rate = Some("+200/+00:+00:+60".into());
        let conflict_signed_modify_err =
            check_start_compatibility(&running_legacy_signed, &conflict_signed_modify)
                .unwrap_err()
                .to_string();
        assert!(
            conflict_signed_modify_err.contains("running=100/00:01:00, requested=200/00:01:00"),
            "{conflict_signed_modify_err}"
        );

        let mut bogus_submit = auto_start_spec(Environment::Replay);
        bogus_submit.max_order_submit_rate = Some("bogus".into());
        assert!(
            validate_start_args(&bogus_submit)
                .unwrap_err()
                .to_string()
                .contains("--max-order-submit-rate")
        );
        assert!(
            check_start_compatibility(&running_replay, &bogus_submit)
                .unwrap_err()
                .to_string()
                .contains("--max-order-submit-rate")
        );

        let mut bogus_modify = auto_start_spec(Environment::Replay);
        bogus_modify.max_order_modify_rate = Some("bogus".into());
        assert!(
            validate_start_args(&bogus_modify)
                .unwrap_err()
                .to_string()
                .contains("--max-order-modify-rate")
        );
        assert!(
            check_start_compatibility(&running_replay, &bogus_modify)
                .unwrap_err()
                .to_string()
                .contains("--max-order-modify-rate")
        );

        let mut normalized_match = base.clone();
        normalized_match.max_order_notional = Some("1_00.00".into());
        normalized_match.max_market_exposure = Some("05_00.5_0".into());
        normalized_match.max_order_submit_rate = Some("100/00:00:01".into());
        normalized_match.max_order_modify_rate = Some("100/00:00:01".into());
        normalized_match.ws_action_inflight = Some(24);
        assert!(check_start_compatibility(&running, &normalized_match).is_ok());

        // Core mismatches (`execute_enabled` no longer causes a mismatch so `velo start` reuses
        // both read-only and LIVE daemons seamlessly).
        let mut running_readonly = running.clone();
        running_readonly.execute_enabled = false;
        assert!(check_start_compatibility(&running_readonly, &base).is_ok());

        let mut want_offline = base.clone();
        want_offline.offline = true;
        assert!(
            check_start_compatibility(&running, &want_offline)
                .unwrap_err()
                .to_string()
                .contains("velo stop --environment testnet")
        );

        let mut want_compact = base.clone();
        want_compact.book_feed = Some(BookFeedArg::Compact);
        assert!(
            check_start_compatibility(&running, &want_compact)
                .unwrap_err()
                .to_string()
                .contains("--book-feed")
        );

        // Explicit risk, rate, inflight, and clear-risk-limits mismatches.
        let mut want_clear = base.clone();
        want_clear.clear_risk_limits = true;
        assert!(
            check_start_compatibility(&running, &want_clear)
                .unwrap_err()
                .to_string()
                .contains("--clear-risk-limits")
        );

        let mut want_notional = base.clone();
        want_notional.max_order_notional = Some("200".into());
        assert!(
            check_start_compatibility(&running, &want_notional)
                .unwrap_err()
                .to_string()
                .contains("--max-order-notional")
        );

        let mut want_exposure = base.clone();
        want_exposure.max_market_exposure = Some("1000".into());
        assert!(
            check_start_compatibility(&running, &want_exposure)
                .unwrap_err()
                .to_string()
                .contains("--max-market-exposure")
        );

        let mut want_submit = base.clone();
        want_submit.max_order_submit_rate = Some("400/00:00:01".into());
        assert!(
            check_start_compatibility(&running, &want_submit)
                .unwrap_err()
                .to_string()
                .contains("--max-order-submit-rate")
        );

        let mut want_modify = base.clone();
        want_modify.max_order_modify_rate = Some("200/00:00:01".into());
        assert!(
            check_start_compatibility(&running, &want_modify)
                .unwrap_err()
                .to_string()
                .contains("--max-order-modify-rate")
        );

        let mut want_inflight = base;
        want_inflight.ws_action_inflight = Some(64);
        assert!(
            check_start_compatibility(&running, &want_inflight)
                .unwrap_err()
                .to_string()
                .contains("--ws-action-inflight")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn mid_startup_bound_listener_delayed_past_probe_timeout_converges_cleanly() {
        use velo_command::ipc::LocalListener;

        let ns = format!("cli-mid-startup-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let expected = DaemonInfo {
            pid: 98765,
            environment: Environment::Testnet,
            execute_enabled: false,
            offline: true,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
            ws_action_inflight: None,
            db_health: None,
        };

        let server_info = expected.clone();
        let server = tokio::spawn(async move {
            // Delay past PROBE_ATTEMPT_TIMEOUT (500ms) while holding the bound endpoint.
            sleep(Duration::from_millis(750)).await;
            let reply = Reply::DaemonInfo { info: server_info };
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                let Ok(Ok(mut stream)) = timeout(Duration::from_secs(2), listener.accept()).await
                else {
                    break;
                };
                if let Ok(Some(IpcRequest::Control(ControlRequest::DaemonInfo))) =
                    read_frame::<_, IpcRequest>(&mut stream).await
                    && write_frame(&mut stream, &reply).await.is_ok()
                {
                    return;
                }
            }
            panic!("delayed listener never served a live DaemonInfo probe");
        });

        let started = Instant::now();
        let resolved =
            probe_or_wait_for_existing(&endpoint, Environment::Testnet, PROBE_ATTEMPT_TIMEOUT)
                .await
                .expect("mid-startup probe should converge without TimedOut or ERROR_PIPE_BUSY");
        let DaemonProbe::Ready(info) = resolved else {
            panic!("expected Ready, got {resolved:?}");
        };
        assert_eq!(*info, expected);
        assert!(
            started.elapsed() >= Duration::from_millis(700),
            "should have waited through delayed bind window: {:?}",
            started.elapsed()
        );

        let mut compatible = auto_start_spec(Environment::Testnet);
        compatible.offline = true;
        assert!(check_start_compatibility(&info, &compatible).is_ok());

        let mut incompatible = auto_start_spec(Environment::Testnet);
        incompatible.book_feed = Some(BookFeedArg::Compact);
        let err = check_start_compatibility(&info, &incompatible).unwrap_err();
        assert!(err.to_string().contains("velo stop --environment testnet"));

        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn mid_startup_listener_disappearance_returns_not_running_without_waiting_25s() {
        use velo_command::ipc::LocalListener;

        let ns = format!("cli-mid-disappear-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &ns).unwrap();
        let listener = LocalListener::bind(&endpoint).unwrap();

        let dropper = tokio::spawn(async move {
            sleep(Duration::from_millis(150)).await;
            drop(listener);
        });

        let started = Instant::now();
        let resolved =
            probe_or_wait_for_existing(&endpoint, Environment::Paper, PROBE_ATTEMPT_TIMEOUT)
                .await
                .expect("disappeared listener should return NotRunning rather than failing");
        assert_eq!(resolved, DaemonProbe::NotRunning);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "disappeared listener must not spin for 25s; took {:?}",
            started.elapsed()
        );

        dropper.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn query_daemon_info_falls_back_to_legacy_ready_for_older_daemons() {
        use velo_command::ipc::LocalListener;

        let ns = format!("cli-legacy-daemon-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();

        let server = tokio::spawn(async move {
            let mut stream = listener.accept().await.unwrap();
            let _: serde_json::Value = read_frame(&mut stream).await.unwrap().unwrap();
            let reply = Reply::CommandError {
                error: CommandError::new("invalid_frame", "IPC frame payload is malformed"),
            };
            write_frame(&mut stream, &reply).await.unwrap();
        });

        let probe = query_daemon_info(&endpoint, CONTROL_TIMEOUT).await.unwrap();
        assert_eq!(probe, DaemonProbe::LegacyReady);
        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn send_shutdown_never_treats_clean_eof_as_shutdown_ack_while_listener_stays_alive() {
        use velo_command::ipc::LocalListener;

        let ns = format!("cli-eof-shutdown-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();

        let server = tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_millis(900);
            while Instant::now() < deadline {
                if let Ok(Ok(mut stream)) =
                    timeout(Duration::from_millis(100), listener.accept()).await
                {
                    let _ = read_frame::<_, IpcRequest>(&mut stream).await;
                    // Close cleanly with EOF without sending ShutdownAck.
                    drop(stream);
                }
            }
            listener
        });

        let result = send_shutdown(&endpoint, Duration::from_millis(400)).await;
        assert!(
            result.is_err(),
            "clean EOF while listener remains bound must not succeed as ShutdownAck: {result:?}"
        );
        let _listener = server.await.unwrap();
    }

    #[test]
    fn cold_start_with_clear_risk_limits_accepts_own_spawned_child_but_rejects_already_running() {
        let running = DaemonInfo {
            pid: 55555,
            environment: Environment::Testnet,
            execute_enabled: true,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: Some("100/00:00:01".into()),
            max_order_modify_rate: Some("100/00:00:01".into()),
            ws_action_inflight: Some(24),
            db_health: None,
        };
        let mut clear_args = auto_start_spec(Environment::Testnet);
        clear_args.clear_risk_limits = true;

        // Cold start: our own freshly spawned child (matching PID) succeeds cleanly.
        assert!(finalize_start_outcome(&running, &clear_args, Some(55555)).unwrap());

        // Second start against an already-running daemon (None or another PID) still refuses.
        let err_existing = finalize_start_outcome(&running, &clear_args, None).unwrap_err();
        assert!(
            err_existing.to_string().contains("--clear-risk-limits"),
            "{err_existing}"
        );
        let err_winner = finalize_start_outcome(&running, &clear_args, Some(99999)).unwrap_err();
        assert!(
            err_winner.to_string().contains("--clear-risk-limits"),
            "{err_winner}"
        );

        // `WouldBlock` is classified as a transient startup probe error.
        assert!(is_transient_startup_probe_error(&io::Error::from(
            io::ErrorKind::WouldBlock
        )));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_daemon_waits_for_delayed_readiness_before_sending_shutdown() {
        use velo_command::ipc::LocalListener;

        let ns = format!("cli-stop-delayed-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();

        let server = tokio::spawn(async move {
            // Delay past PROBE_ATTEMPT_TIMEOUT (500ms) before accepting.
            sleep(Duration::from_millis(750)).await;
            let info_reply = Reply::DaemonInfo {
                info: DaemonInfo {
                    pid: 77777,
                    environment: Environment::Testnet,
                    execute_enabled: false,
                    offline: true,
                    book_feed: "l2Book".into(),
                    log_path: None,
                    max_order_notional: None,
                    max_market_exposure: None,
                    max_account_exposure: None,
                    max_adverse_price_bps: None,
                    max_spread_bps: None,
                    max_order_submit_rate: None,
                    max_order_modify_rate: None,
                    ws_action_inflight: None,
                    db_health: None,
                },
            };
            let mut saw_info = false;
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                let Ok(Ok(mut stream)) = timeout(Duration::from_secs(2), listener.accept()).await
                else {
                    break;
                };
                match read_frame::<_, IpcRequest>(&mut stream).await {
                    Ok(Some(IpcRequest::Control(ControlRequest::DaemonInfo))) => {
                        if write_frame(&mut stream, &info_reply).await.is_ok() {
                            saw_info = true;
                        }
                    }
                    Ok(Some(IpcRequest::Control(ControlRequest::Shutdown))) => {
                        assert!(
                            saw_info,
                            "Shutdown must not be sent before DaemonInfo confirms readiness"
                        );
                        write_frame(&mut stream, &Reply::ShutdownAck).await.unwrap();
                        drop(stream);
                        drop(listener);
                        return;
                    }
                    _ => {}
                }
            }
            panic!("delayed listener never received Shutdown after DaemonInfo");
        });

        let stopped = stop_daemon_on_endpoint(&endpoint, Environment::Testnet)
            .await
            .expect("stop should wait cleanly for delayed readiness and then stop");
        assert!(stopped);
        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_daemon_rejects_legacy_daemon_without_sending_shutdown() {
        use velo_command::ipc::LocalListener;

        let ns = format!("cli-stop-legacy-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Paper, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();

        let server = tokio::spawn(async move {
            let mut stream = listener.accept().await.unwrap();
            let req: IpcRequest = read_frame(&mut stream).await.unwrap().unwrap();
            assert!(matches!(
                req,
                IpcRequest::Control(ControlRequest::DaemonInfo)
            ));
            let reply = Reply::CommandError {
                error: CommandError::new("invalid_frame", "IPC frame payload is malformed"),
            };
            write_frame(&mut stream, &reply).await.unwrap();
            listener
        });

        let err = stop_daemon_on_endpoint(&endpoint, Environment::Paper)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
        assert!(err.to_string().contains("older velod"), "{err}");
        let _listener = server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn connection_refused_while_endpoint_in_use_retries_instead_of_returning_not_running() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let expected = DaemonInfo {
            pid: 88888,
            environment: Environment::Mainnet,
            execute_enabled: true,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: Some("100/00:00:01".into()),
            max_order_modify_rate: Some("100/00:00:01".into()),
            ws_action_inflight: Some(24),
            db_health: None,
        };

        // 1. Transient ConnectionRefused while endpoint_in_use == true retries until Ready.
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_probe = Arc::clone(&attempts);
        let ready_info = expected.clone();
        let resolved = probe_or_wait_for_existing_with(
            Environment::Mainnet,
            Duration::from_millis(100),
            Duration::from_secs(2),
            move |_| {
                let n = attempts_probe.fetch_add(1, Ordering::Relaxed);
                let info = ready_info.clone();
                async move {
                    if n < 2 {
                        Err(io::Error::from(io::ErrorKind::ConnectionRefused))
                    } else {
                        Ok(DaemonProbe::Ready(Box::new(info)))
                    }
                }
            },
            || async { Ok(true) },
        )
        .await
        .expect("should retry ConnectionRefused when endpoint_in_use is true");
        assert_eq!(resolved, DaemonProbe::Ready(Box::new(expected)));
        assert!(attempts.load(Ordering::Relaxed) >= 3);

        // 2. Persistent ConnectionRefused while endpoint_in_use stays true MUST time out and
        //    NEVER return NotRunning (which would spawn a duplicate daemon).
        let timed_out = probe_or_wait_for_existing_with(
            Environment::Mainnet,
            Duration::from_millis(50),
            Duration::from_millis(200),
            |_| async { Err(io::Error::from(io::ErrorKind::ConnectionRefused)) },
            || async { Ok(true) },
        )
        .await
        .unwrap_err();
        assert_eq!(timed_out.kind(), io::ErrorKind::TimedOut);

        // 3. send_shutdown also retries ConnectionRefused while endpoint_in_use == true instead
        //    of falsely returning Ok(false) ("not running").
        let stop_attempts = Arc::new(AtomicUsize::new(0));
        let stop_probe = Arc::clone(&stop_attempts);
        let stopped = send_shutdown_with(
            Duration::from_secs(2),
            move |_| {
                let n = stop_probe.fetch_add(1, Ordering::Relaxed);
                async move {
                    if n < 2 {
                        Err(io::Error::from(io::ErrorKind::ConnectionRefused))
                    } else {
                        Ok(true)
                    }
                }
            },
            || async { Ok(true) },
        )
        .await
        .expect("send_shutdown should retry ConnectionRefused while endpoint is in use");
        assert!(stopped);
        assert!(stop_attempts.load(Ordering::Relaxed) >= 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn spawn_or_converge_enforces_strict_unified_ready_timeout_budget() {
        let dir = tempfile::tempdir().unwrap();
        let ns = format!("cli-unified-budget-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
        let spec = auto_start_spec(Environment::Replay);

        // Fixture script that prints a sentinel to stderr and stays alive >2s without binding IPC.
        #[cfg(windows)]
        let fixture = {
            let path = dir.path().join("slow-never-bind.cmd");
            std::fs::write(
                &path,
                "@echo off\r\necho pre-bind-timeout-sentinel >&2\r\nping -n 4 127.0.0.1 >nul\r\nexit /b 0\r\n",
            )
            .unwrap();
            path
        };
        #[cfg(unix)]
        let fixture = {
            use std::os::unix::fs::PermissionsExt;
            let path = dir.path().join("slow-never-bind.sh");
            std::fs::write(
                &path,
                "#!/bin/sh\necho pre-bind-timeout-sentinel >&2\nsleep 3\nexit 0\n",
            )
            .unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path
        };

        // 1. Pre-bind timeout fails strictly within `ready_timeout` (no 3s + 25s overrun) and
        //    includes the child's log tail.
        let budget = Duration::from_millis(800);
        let started = Instant::now();
        let err = spawn_or_converge_with_timeout(
            &endpoint,
            &spec,
            dir.path(),
            Some(&ns),
            budget,
            Some(&fixture),
        )
        .await
        .unwrap_err();
        let elapsed = started.elapsed();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err}");
        assert!(
            err.to_string().contains("pre-bind-timeout-sentinel"),
            "expected log tail in timeout error, got: {err}"
        );
        assert!(
            elapsed >= Duration::from_millis(700) && elapsed < Duration::from_millis(2000),
            "total timeout wait must be strictly bounded by ready_timeout ({budget:?}), took {elapsed:?}"
        );

        // 2. When the endpoint binds midway through `ready_timeout` (400ms) and never answers
        //    DaemonInfo, only the remaining budget is granted (total wait ~1000ms, NOT 400+1000ms).
        let ns_mid = format!("cli-unified-midbind-{}", std::process::id());
        let endpoint_mid = Endpoint::with_namespace(Environment::Replay, &ns_mid).unwrap();
        let endpoint_bg = Endpoint::with_namespace(Environment::Replay, &ns_mid).unwrap();
        let binder = tokio::spawn(async move {
            sleep(Duration::from_millis(400)).await;
            let listener = velo_command::ipc::LocalListener::bind(&endpoint_bg).unwrap();
            sleep(Duration::from_millis(1200)).await;
            drop(listener);
        });

        let mid_budget = Duration::from_millis(1000);
        let started_mid = Instant::now();
        let mid_err = spawn_or_converge_with_timeout(
            &endpoint_mid,
            &spec,
            dir.path(),
            Some(&ns_mid),
            mid_budget,
            Some(&fixture),
        )
        .await
        .unwrap_err();
        let elapsed_mid = started_mid.elapsed();
        assert_eq!(mid_err.kind(), io::ErrorKind::TimedOut, "{mid_err}");
        assert!(
            elapsed_mid >= Duration::from_millis(900) && elapsed_mid < Duration::from_millis(1650),
            "remaining readiness wait must share the single unified deadline ({mid_budget:?}), took {elapsed_mid:?}"
        );
        binder.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pre_bind_timeout_kills_and_reaps_child_before_releasing_lock() {
        let dir = tempfile::tempdir().unwrap();
        let ns = format!("cli-prebind-kill-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
        let spec = auto_start_spec(Environment::Replay);
        let came_online_marker = dir.path().join("child-came-online.marker");

        let real_velod = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/debug")
            .join(format!("velod{}", std::env::consts::EXE_SUFFIX));
        let has_real_velod = real_velod.is_file();

        // Fixture that sleeps ~2s (> ready_timeout of 450ms) and then creates a marker file
        // (and launches real velod when built) simulating a delayed child coming online.
        #[cfg(windows)]
        let slow_fixture = {
            let path = dir.path().join("delayed-online.cmd");
            let exec_line = if has_real_velod {
                format!("\"{}\" %*\r\n", real_velod.display())
            } else {
                "exit /b 0\r\n".to_owned()
            };
            std::fs::write(
                &path,
                format!(
                    "@echo off\r\necho delayed-online-sentinel >&2\r\nping -n 3 127.0.0.1 >nul\r\necho online>\"{}\"\r\n{exec_line}",
                    came_online_marker.display()
                ),
            )
            .unwrap();
            path
        };
        #[cfg(unix)]
        let slow_fixture = {
            use std::os::unix::fs::PermissionsExt;
            let path = dir.path().join("delayed-online.sh");
            let exec_line = if has_real_velod {
                format!("exec \"{}\" \"$@\"\n", real_velod.display())
            } else {
                "exit 0\n".to_owned()
            };
            std::fs::write(
                &path,
                format!(
                    "#!/bin/sh\necho delayed-online-sentinel >&2\nsleep 1.8\necho online > \"{}\"\n{exec_line}",
                    came_online_marker.display()
                ),
            )
            .unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path
        };

        let budget = Duration::from_millis(450);
        let started = Instant::now();
        let err = spawn_or_converge_with_timeout(
            &endpoint,
            &spec,
            dir.path(),
            Some(&ns),
            budget,
            Some(&slow_fixture),
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err}");
        assert!(
            started.elapsed() < Duration::from_millis(1500),
            "pre-bind timeout should return promptly, took {:?}",
            started.elapsed()
        );

        // Wait past the child's intended 1.8s–2.0s bind delay: child must have been killed and
        // reaped before `lock` was released so it never comes online.
        sleep(Duration::from_millis(2300)).await;
        assert!(
            !came_online_marker.exists(),
            "killed pre-bind child must never reach its post-delay bind/online phase"
        );
        assert!(
            !endpoint_in_use(&endpoint).await.unwrap(),
            "endpoint must remain free after pre-bind child is killed"
        );
        assert!(
            !stop_daemon_on_endpoint(&endpoint, Environment::Replay)
                .await
                .unwrap(),
            "stop must report not running after pre-bind timeout kill"
        );

        // Launch lock was cleanly released and a subsequent fresh start succeeds cleanly.
        let lock = try_acquire_daemon_launch_lock_in(dir.path(), Environment::Replay, Some(&ns))
            .unwrap()
            .expect("launch lock must be released after pre-bind kill");
        drop(lock);
        if has_real_velod {
            let (probe, spawned_pid) = spawn_or_converge_with_timeout(
                &endpoint,
                &spec,
                dir.path(),
                Some(&ns),
                Duration::from_secs(10),
                Some(&real_velod),
            )
            .await
            .expect("fresh start after pre-bind kill must succeed cleanly");
            let DaemonProbe::Ready(info) = probe else {
                panic!("expected Ready from fresh velod, got {probe:?}");
            };
            assert_eq!(spawned_pid, Some(info.pid));
            assert!(
                stop_daemon_on_endpoint(&endpoint, Environment::Replay)
                    .await
                    .unwrap()
            );
        } else {
            let listener = velo_command::ipc::LocalListener::bind(&endpoint).unwrap();
            assert!(endpoint_in_use(&endpoint).await.unwrap());
            drop(listener);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn spawn_or_converge_times_out_within_deadline_when_launch_lock_is_held() {
        use velo_command::data_dir::acquire_daemon_launch_lock_in;

        let dir = tempfile::tempdir().unwrap();
        let ns = format!("cli-lock-deadline-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
        let spec = auto_start_spec(Environment::Replay);

        // Hold the launch lock from another file handle for longer than the 500ms budget.
        let held_lock =
            acquire_daemon_launch_lock_in(dir.path(), Environment::Replay, Some(&ns)).unwrap();

        let budget = Duration::from_millis(500);
        let started = Instant::now();
        let err =
            spawn_or_converge_with_timeout(&endpoint, &spec, dir.path(), Some(&ns), budget, None)
                .await
                .unwrap_err();
        let elapsed = started.elapsed();

        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err}");
        assert!(
            elapsed >= Duration::from_millis(450) && elapsed < Duration::from_millis(1500),
            "lock acquisition must respect unified deadline ({budget:?}), took {elapsed:?}"
        );
        drop(held_lock);
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_pre_bind_timeout_terminates_entire_descendant_process_tree() {
        let dir = tempfile::tempdir().unwrap();
        let ns = format!("cli-win-job-tree-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
        let spec = auto_start_spec(Environment::Replay);
        let descendant_marker = dir.path().join("descendant-survived.marker");
        let real_velod = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/debug")
            .join(format!("velod{}", std::env::consts::EXE_SUFFIX));
        let has_real_velod = real_velod.is_file();

        // Wrapper immediately spawns an independent background descendant process that sleeps
        // past `ready_timeout` before writing `descendant_marker` (and binding velod if built),
        // while the wrapper itself waits. Without a Windows Job Object, killing the wrapper
        // alone leaves the already-spawned descendant alive!
        let descendant_script = dir.path().join("descendant.cmd");
        let descendant_exec = if has_real_velod {
            format!("\"{}\" %*\r\n", real_velod.display())
        } else {
            "exit /b 0\r\n".to_owned()
        };
        std::fs::write(
            &descendant_script,
            format!(
                "@echo off\r\nping -n 3 127.0.0.1 >nul\r\necho survived>\"{}\"\r\n{descendant_exec}",
                descendant_marker.display()
            ),
        )
        .unwrap();

        let wrapper_script = dir.path().join("wrapper-spawns-descendant.cmd");
        std::fs::write(
            &wrapper_script,
            format!(
                "@echo off\r\necho wrapper-tree-sentinel >&2\r\nstart \"\" /b cmd /c \"\"{}\" %*\"\r\nping -n 5 127.0.0.1 >nul\r\nexit /b 0\r\n",
                descendant_script.display()
            ),
        )
        .unwrap();

        let budget = Duration::from_millis(600);
        let started = Instant::now();
        let err = spawn_or_converge_with_timeout(
            &endpoint,
            &spec,
            dir.path(),
            Some(&ns),
            budget,
            Some(&wrapper_script),
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err}");
        assert!(
            started.elapsed() < Duration::from_millis(2000),
            "pre-bind job termination should return promptly, took {:?}",
            started.elapsed()
        );

        // Wait past the descendant's ~2s delay: the Job Object MUST have terminated BOTH the
        // wrapper AND the already-spawned background descendant before releasing the lock.
        sleep(Duration::from_millis(2500)).await;
        assert!(
            !descendant_marker.exists(),
            "background descendant process must be terminated by Windows Job Object before timeout returns"
        );
        assert!(
            !endpoint_in_use(&endpoint).await.unwrap(),
            "endpoint must remain free after job-tree termination"
        );
        assert!(
            !stop_daemon_on_endpoint(&endpoint, Environment::Replay)
                .await
                .unwrap(),
            "stop must report not running after job-tree termination"
        );

        // Fresh start succeeds cleanly after job-tree cleanup.
        if has_real_velod {
            let (probe, spawned_pid) = spawn_or_converge_with_timeout(
                &endpoint,
                &spec,
                dir.path(),
                Some(&ns),
                Duration::from_secs(10),
                Some(&real_velod),
            )
            .await
            .expect("fresh start after Windows Job Object cleanup must succeed cleanly");
            let DaemonProbe::Ready(info) = probe else {
                panic!("expected Ready from fresh velod, got {probe:?}");
            };
            assert_eq!(spawned_pid, Some(info.pid));
            assert!(
                stop_daemon_on_endpoint(&endpoint, Environment::Replay)
                    .await
                    .unwrap()
            );
        }
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_exiting_wrapper_with_slow_descendant_holds_job_and_terminates_on_timeout() {
        // Case A: wrapper sleeps ~150ms, spawns an independent background descendant that sleeps
        // ~2s before writing a marker / binding velod, and IMMEDIATELY exits 0.
        let dir = tempfile::tempdir().unwrap();
        let ns = format!("cli-win-case-a-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
        let spec = auto_start_spec(Environment::Replay);
        let descendant_marker = dir.path().join("case-a-descendant.marker");
        let real_velod = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/debug")
            .join(format!("velod{}", std::env::consts::EXE_SUFFIX));
        let has_real_velod = real_velod.is_file();

        let descendant_script = dir.path().join("case-a-descendant.cmd");
        let descendant_exec = if has_real_velod {
            format!("\"{}\" %*\r\n", real_velod.display())
        } else {
            "exit /b 0\r\n".to_owned()
        };
        std::fs::write(
            &descendant_script,
            format!(
                "@echo off\r\nping -n 3 127.0.0.1 >nul\r\necho survived>\"{}\"\r\n{descendant_exec}",
                descendant_marker.display()
            ),
        )
        .unwrap();

        let wrapper_script = dir.path().join("case-a-exiting-wrapper.cmd");
        std::fs::write(
            &wrapper_script,
            format!(
                "@echo off\r\necho case-a-wrapper-exiting >&2\r\nstart \"\" /b cmd /c \"\"{}\" %*\"\r\nexit /b 0\r\n",
                descendant_script.display()
            ),
        )
        .unwrap();

        let budget = Duration::from_millis(700);
        let started = Instant::now();
        let err = spawn_or_converge_with_timeout(
            &endpoint,
            &spec,
            dir.path(),
            Some(&ns),
            budget,
            Some(&wrapper_script),
        )
        .await
        .unwrap_err();
        let elapsed = started.elapsed();
        assert_eq!(
            err.kind(),
            io::ErrorKind::TimedOut,
            "exiting wrapper with live descendant must wait through deadline and time out, not fail early: {err}"
        );
        assert!(
            elapsed >= Duration::from_millis(600) && elapsed < Duration::from_millis(2500),
            "must hold lock/job through {budget:?} deadline and terminate promptly, took {elapsed:?}"
        );

        sleep(Duration::from_millis(2500)).await;
        assert!(
            !descendant_marker.exists(),
            "slow descendant spawned by exiting wrapper must be terminated before lock release"
        );
        assert!(!endpoint_in_use(&endpoint).await.unwrap());
        assert!(
            !stop_daemon_on_endpoint(&endpoint, Environment::Replay)
                .await
                .unwrap()
        );

        if has_real_velod {
            let (probe, spawned_pid) = spawn_or_converge_with_timeout(
                &endpoint,
                &spec,
                dir.path(),
                Some(&ns),
                Duration::from_secs(10),
                Some(&real_velod),
            )
            .await
            .expect("fresh start after Case A cleanup must succeed cleanly");
            let DaemonProbe::Ready(info) = probe else {
                panic!("expected Ready from fresh velod, got {probe:?}");
            };
            assert_eq!(spawned_pid, Some(info.pid));
            assert!(
                stop_daemon_on_endpoint(&endpoint, Environment::Replay)
                    .await
                    .unwrap()
            );
        }
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_exiting_wrapper_with_live_velod_descendant_converges_and_recognizes_ownership()
    {
        // Case B: wrapper spawns real `velod` in the background and exits 0 immediately;
        // `spawn_or_converge_with_timeout` must keep ownership via Job Object, converge to Ready,
        // recognize the descendant PID as our spawned daemon, and leave `velod` alive after drop.
        let real_velod = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/debug")
            .join(format!("velod{}", std::env::consts::EXE_SUFFIX));
        if !real_velod.is_file() {
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let ns = format!("cli-win-case-b-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
        let spec = auto_start_spec(Environment::Replay);

        let wrapper_script = dir.path().join("case-b-exiting-wrapper.cmd");
        std::fs::write(
            &wrapper_script,
            format!(
                "@echo off\r\nstart \"\" /b \"{}\" %*\r\nexit /b 0\r\n",
                real_velod.display()
            ),
        )
        .unwrap();

        let (probe, spawned_pid) = spawn_or_converge_with_timeout(
            &endpoint,
            &spec,
            dir.path(),
            Some(&ns),
            Duration::from_secs(10),
            Some(&wrapper_script),
        )
        .await
        .expect("exiting wrapper spawning real velod must converge to Ready");
        let DaemonProbe::Ready(info) = probe else {
            panic!("expected Ready from descendant velod, got {probe:?}");
        };
        assert_eq!(
            spawned_pid,
            Some(info.pid),
            "descendant velod PID must be recognized via Job Object PID list as our spawned daemon"
        );

        // Dropping `child_job` after healthy startup must leave `velod` completely alive.
        let DaemonProbe::Ready(still_alive) =
            query_daemon_info(&endpoint, CONTROL_TIMEOUT).await.unwrap()
        else {
            panic!("descendant velod must remain alive after child_job handle closes");
        };
        assert_eq!(still_alive.pid, info.pid);

        assert!(
            stop_daemon_on_endpoint(&endpoint, Environment::Replay)
                .await
                .unwrap()
        );
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "subprocess helper invoked by Case C post-bind readiness timeout test"]
    fn helper_bind_endpoint_without_serving_daemon_info() {
        let Ok(ns) = std::env::var("VELO_IPC_NAMESPACE") else {
            return;
        };
        let marker = std::env::var_os("VELO_CASE_C_MARKER").map(PathBuf::from);
        let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let mut listener = velo_command::ipc::LocalListener::bind(&endpoint).unwrap();
            // Sleep past the 700ms readiness timeout before attempting to become ready.
            sleep(Duration::from_millis(1800)).await;
            if let Some(path) = marker {
                let _ = std::fs::write(path, b"became-ready");
            }
            if let Ok(Ok(mut stream)) = timeout(Duration::from_secs(2), listener.accept()).await {
                let _ = read_frame::<_, IpcRequest>(&mut stream).await;
            }
        });
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_post_bind_readiness_timeout_terminates_bound_process_tree() {
        // Case C: child binds the real IPC endpoint immediately, then hangs without answering
        // `DaemonInfo`. On readiness timeout, the Job Object must kill & reap the bound child so
        // `endpoint_in_use` becomes false and the process can never become ready afterward.
        let dir = tempfile::tempdir().unwrap();
        let ns = format!("cli-win-case-c-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Replay, &ns).unwrap();
        let spec = auto_start_spec(Environment::Replay);
        let became_ready_marker = dir.path().join("case-c-became-ready.marker");
        let test_exe = std::env::current_exe().unwrap();

        let wrapper_script = dir.path().join("case-c-bound-hang.cmd");
        std::fs::write(
            &wrapper_script,
            format!(
                "@echo off\r\nset \"VELO_CASE_C_MARKER={}\"\r\n\"{}\" --exact daemon::tests::helper_bind_endpoint_without_serving_daemon_info --ignored --nocapture\r\n",
                became_ready_marker.display(),
                test_exe.display()
            ),
        )
        .unwrap();

        let budget = Duration::from_millis(700);
        let started = Instant::now();
        let err = spawn_or_converge_with_timeout(
            &endpoint,
            &spec,
            dir.path(),
            Some(&ns),
            budget,
            Some(&wrapper_script),
        )
        .await
        .unwrap_err();
        let elapsed = started.elapsed();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err}");
        assert!(
            elapsed >= Duration::from_millis(600) && elapsed < Duration::from_millis(2500),
            "post-bind timeout should respect {budget:?} budget and clean up promptly, took {elapsed:?}"
        );

        // Wait past the helper's 1.8s delay: endpoint must be free and marker never written.
        sleep(Duration::from_millis(2200)).await;
        assert!(
            !became_ready_marker.exists(),
            "post-bind timed-out process tree must be terminated before it can become ready"
        );
        assert!(
            !endpoint_in_use(&endpoint).await.unwrap(),
            "endpoint must be released after post-bind timeout terminates the Job Object"
        );
        assert!(
            !stop_daemon_on_endpoint(&endpoint, Environment::Replay)
                .await
                .unwrap()
        );
        let listener = velo_command::ipc::LocalListener::bind(&endpoint).unwrap();
        assert!(endpoint_in_use(&endpoint).await.unwrap());
        drop(listener);
    }

    #[test]
    fn start_status_distinguishes_simulated_paper_replay_from_live_and_readonly() {
        let base = DaemonInfo {
            pid: 42,
            environment: Environment::Paper,
            execute_enabled: false,
            offline: true,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
            max_order_submit_rate: Some("100/00:00:01".into()),
            max_order_modify_rate: Some("100/00:00:01".into()),
            ws_action_inflight: None,
            db_health: None,
        };
        let mut paper_out = Vec::new();
        write_start_status(&mut paper_out, &base, true).unwrap();
        let paper_str = String::from_utf8(paper_out).unwrap();
        assert!(paper_str.contains("mode=simulated"), "{paper_str}");
        assert!(!paper_str.contains("mode=LIVE"), "{paper_str}");

        let replay = DaemonInfo {
            environment: Environment::Replay,
            ..base.clone()
        };
        let mut replay_out = Vec::new();
        write_start_status(&mut replay_out, &replay, true).unwrap();
        let replay_str = String::from_utf8(replay_out).unwrap();
        assert!(replay_str.contains("mode=simulated"), "{replay_str}");
        assert!(!replay_str.contains("mode=LIVE"), "{replay_str}");

        let testnet_ro = DaemonInfo {
            environment: Environment::Testnet,
            execute_enabled: false,
            offline: false,
            ws_action_inflight: Some(24),
            ..base.clone()
        };
        let mut ro_out = Vec::new();
        write_start_status(&mut ro_out, &testnet_ro, true).unwrap();
        assert!(
            String::from_utf8(ro_out)
                .unwrap()
                .contains("mode=read-only")
        );

        let mainnet_live = DaemonInfo {
            environment: Environment::Mainnet,
            execute_enabled: true,
            offline: false,
            ws_action_inflight: Some(24),
            ..base
        };
        let mut live_out = Vec::new();
        write_start_status(&mut live_out, &mainnet_live, false).unwrap();
        assert!(String::from_utf8(live_out).unwrap().contains("mode=LIVE"));
    }
}
