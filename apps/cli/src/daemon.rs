//! Singleton `velod` lifecycle management and persistent IPC [`SessionClient`] for `velo`.

use std::{
    error::Error,
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::{Child, Command as ProcessCommand, ExitCode, Stdio},
    time::Duration,
};

use clap::{Parser, error::ErrorKind};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use velo_command::{
    data_dir::{
        DEFAULT_LOG_ROTATE_BYTES, current_ipc_namespace, daemon_log_path_in, ensure_private_dir,
        open_private_append, rotate_log_if_needed, try_acquire_daemon_launch_lock_in,
        velo_data_dir,
    },
    ipc::{
        Endpoint, FrameError, LocalClient, connect, connect_if_listening, endpoint_in_use,
        read_frame, write_frame,
    },
    protocol::{
        ControlRequest, DaemonInfo, Environment, IpcRequest, Reply, Request,
        parse_adverse_price_bps, parse_risk_decimal, parse_spread_bps, validate_order_rate_limit,
    },
};

use crate::output;

pub const DAEMON_READY_TIMEOUT: Duration = Duration::from_secs(25);
pub const DAEMON_STOP_TIMEOUT: Duration = Duration::from_secs(35);
const INITIAL_BACKOFF: Duration = Duration::from_millis(25);
const MAX_BACKOFF: Duration = Duration::from_millis(100);
const PROBE_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_DMS_TIMEOUT_SECS: u64 = 15;
const MAX_LOG_TAIL_BYTES: usize = 4096;
const MAX_LOG_TAIL_LINES: usize = 30;

/// Persistent IPC client that reuses a single `LocalClient` across REPL / watch commands.
pub struct SessionClient {
    endpoint: Endpoint,
    conn: Option<LocalClient>,
}

impl SessionClient {
    pub fn for_environment(environment: Environment) -> io::Result<Self> {
        Ok(Self {
            endpoint: Endpoint::for_environment(environment)?,
            conn: None,
        })
    }

    #[cfg(test)]
    pub fn from_endpoint(endpoint: Endpoint) -> Self {
        Self {
            endpoint,
            conn: None,
        }
    }

    pub async fn send_command(
        &mut self,
        request: &Request,
        timeout_dur: Duration,
        idempotent: bool,
    ) -> io::Result<Reply> {
        self.send_ipc(
            &IpcRequest::Command(request.clone()),
            timeout_dur,
            idempotent,
        )
        .await
    }

    #[cfg(test)]
    pub async fn daemon_info(&mut self) -> io::Result<DaemonInfo> {
        match self
            .send_ipc(
                &IpcRequest::Control(ControlRequest::DaemonInfo),
                CONTROL_TIMEOUT,
                true,
            )
            .await?
        {
            Reply::DaemonInfo { info } => Ok(info),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected daemon_info reply: {other:?}"),
            )),
        }
    }

    async fn send_ipc(
        &mut self,
        req: &IpcRequest,
        timeout_dur: Duration,
        retry_on_stale: bool,
    ) -> io::Result<Reply> {
        let retry = self.conn.is_some() && retry_on_stale;
        match self.try_exchange(req, timeout_dur).await {
            Err(err) if retry && is_reconnectable(&err) => {
                self.try_exchange(req, timeout_dur).await
            }
            result => result,
        }
    }

    async fn try_exchange(&mut self, req: &IpcRequest, timeout_dur: Duration) -> io::Result<Reply> {
        // Only put the stream back after a complete reply, including on a retry.
        let mut stream = match self.conn.take() {
            Some(stream) => stream,
            None => timeout(CONTROL_TIMEOUT, connect(&self.endpoint))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC connect timed out"))??,
        };
        timeout(timeout_dur, write_frame(&mut stream, req))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC write timed out"))?
            .map_err(frame_to_io)?;
        match timeout(timeout_dur, read_frame::<_, Reply>(&mut stream))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "Timed out waiting for velod reply")
            })?
            .map_err(frame_to_io)?
        {
            Some(reply) => {
                self.conn = Some(stream);
                Ok(reply)
            }
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "velod closed the IPC connection before replying",
            )),
        }
    }
}

fn is_reconnectable(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::UnexpectedEof
    )
}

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
    #[arg(long, default_value_t)]
    pub environment: Environment,

    /// Exit after startup without entering the interactive REPL.
    #[arg(short = 'd', long)]
    pub detach: bool,

    /// Enable live order execution on testnet or mainnet at startup (omit for read-only mode).
    #[arg(long, conflicts_with = "offline")]
    pub live: bool,

    /// Select an initial instrument in the interactive session.
    #[arg(long, value_name = "SYMBOL")]
    pub instrument: Option<String>,

    /// Use this workspace's strategies and indicators directories in the session.
    #[arg(long, value_name = "PATH")]
    pub workdir: Option<PathBuf>,

    /// Disable public market data and exchange execution.
    #[arg(long)]
    pub offline: bool,

    /// In-flight WebSocket action POSTs for live or testnet execution (1..=96).
    #[arg(long, conflicts_with = "offline", value_parser = clap::value_parser!(u16).range(1..=96))]
    pub ws_action_inflight: Option<u16>,

    /// Maximum order submission rate as `<limit>/<HH:MM:SS>`.
    #[arg(long)]
    pub max_order_submit_rate: Option<String>,

    /// Maximum Nautilus RiskEngine order modification rate as `<limit>/<HH:MM:SS>`.
    #[arg(long)]
    pub max_order_modify_rate: Option<String>,

    /// Order book L2 feed mode (`l2Book` or `l2`).
    #[arg(long)]
    pub book_feed: Option<BookFeedArg>,

    /// Opening order notional limit in quote currency.
    #[arg(long, conflicts_with = "offline")]
    pub max_order_notional: Option<String>,

    /// Gross opening exposure limit per market.
    #[arg(long, conflicts_with = "offline")]
    pub max_market_exposure: Option<String>,

    /// Gross opening exposure limit across the account.
    #[arg(long, conflicts_with = "offline")]
    pub max_account_exposure: Option<String>,

    /// Cap adverse opening prices in basis points (default 500, range 1..=9999).
    #[arg(long, conflicts_with = "offline")]
    pub max_adverse_price_bps: Option<String>,

    /// Override abnormal wide-spread guard in basis points (default 200, range 1..=10000).
    #[arg(long, conflicts_with = "offline")]
    pub max_spread_bps: Option<String>,

    /// Clear stored risk limits on live startup.
    #[arg(long, conflicts_with = "offline", conflicts_with_all = ["max_order_notional", "max_market_exposure", "max_account_exposure"])]
    pub clear_risk_limits: bool,

    /// Account-wide DMS is off by default (0). Set >=15 seconds to require confirmation before opening.
    #[arg(long, conflicts_with = "offline")]
    pub dms_timeout_secs: Option<u64>,

    /// Maximum daily loss auto-halt threshold in USDC.
    #[arg(long, conflicts_with = "offline")]
    pub max_daily_loss: Option<String>,

    /// Maximum peak-to-trough drawdown percentage auto-halt threshold (0..100].
    #[arg(long, conflicts_with = "offline")]
    pub max_drawdown_pct: Option<String>,

    /// Maximum open non-reduce-only orders across the account.
    #[arg(long, conflicts_with = "offline")]
    pub max_open_orders: Option<usize>,

    /// Maximum order cancellation rate as `<limit>/<HH:MM:SS>`.
    #[arg(long, conflicts_with = "offline")]
    pub max_cancel_rate: Option<String>,

    /// Default order TTL in milliseconds translated to Hyperliquid `expiresAfter`.
    #[arg(long, conflicts_with = "offline")]
    pub default_order_ttl_ms: Option<u64>,

    /// Use Hyperliquid Mainnet read-only public WebSocket market data for Paper mode.
    #[arg(long, conflicts_with = "offline")]
    pub mainnet_data: bool,
}

pub fn has_removed_flag<'a>(args: impl IntoIterator<Item = &'a str>) -> Option<&'static str> {
    for arg in args {
        if arg == "--" {
            break;
        }
        if arg == "--execute" || arg.starts_with("--execute=") {
            return Some("--execute");
        }
        if arg == "--connect" || arg.starts_with("--connect=") {
            return Some("--connect");
        }
    }
    None
}

pub fn removed_flag_message(flag: &str, environment: Option<Environment>) -> String {
    let live_hint = match environment {
        Some(env @ (Environment::Testnet | Environment::Mainnet)) => {
            format!("velo start --environment {env} --live")
        }
        _ => "velo start --environment <testnet|mainnet> --live".to_owned(),
    };
    format!("`{flag}` has been removed. Start live trading explicitly with `{live_hint}`.")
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
#[command(name = "velo stop", about = "Gracefully stop the local velod daemon")]
pub struct StopArgs {
    #[arg(long, default_value_t)]
    pub environment: Environment,
}

#[derive(Clone, Debug, Eq, PartialEq, Parser)]
#[command(name = "velo status", about = "Show status of the local velod daemon")]
pub struct StatusArgs {
    #[arg(long, default_value_t)]
    pub environment: Environment,
}

#[derive(Debug, Eq, PartialEq)]
pub enum ControlCommand {
    Start(Box<StartArgs>),
    Stop(StopArgs),
    Status(StatusArgs),
}

#[derive(Debug)]
pub enum ControlParseOutcome {
    DisplayedHelp,
    Error(io::Error),
}

fn is_daemon_stop_invocation(args: &[String]) -> bool {
    let mut index = 0;
    while index < args.len() {
        let arg = args[index].as_str();
        if arg == "--environment" {
            index += 2;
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
    if let Some(flag) = has_removed_flag(command.iter().skip(1).map(String::as_str)) {
        let env = infer_environment_from_args(command.iter().skip(1).map(String::as_str))
            .or(top_environment);
        return Err(ControlParseOutcome::Error(io::Error::new(
            io::ErrorKind::InvalidInput,
            removed_flag_message(flag, env),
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

    match first {
        "start" => match StartArgs::try_parse_from(&argv) {
            Ok(args) => {
                validate_start_args(&args).map_err(ControlParseOutcome::Error)?;
                Ok(Some(ControlCommand::Start(Box::new(args))))
            }
            Err(err) => handle_clap_err(err),
        },
        "stop" => match StopArgs::try_parse_from(&argv) {
            Ok(args) => Ok(Some(ControlCommand::Stop(args))),
            Err(err) => handle_clap_err(err),
        },
        "status" => match StatusArgs::try_parse_from(&argv) {
            Ok(args) => Ok(Some(ControlCommand::Status(args))),
            Err(err) => handle_clap_err(err),
        },
        _ => Ok(None),
    }
}

fn handle_clap_err<T>(err: clap::Error) -> Result<T, ControlParseOutcome> {
    if matches!(
        err.kind(),
        ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
    ) {
        print!("{err}");
        let _ = io::stdout().flush();
        Err(ControlParseOutcome::DisplayedHelp)
    } else {
        Err(ControlParseOutcome::Error(io::Error::new(
            io::ErrorKind::InvalidInput,
            err.to_string(),
        )))
    }
}

fn validate_start_args(args: &StartArgs) -> io::Result<()> {
    let is_live_env = matches!(
        args.environment,
        Environment::Testnet | Environment::Mainnet
    );
    if args.live && !is_live_env {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--live requires --environment testnet or mainnet",
        ));
    }
    if args.ws_action_inflight.is_some() && !is_live_env {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--ws-action-inflight requires --environment testnet or mainnet",
        ));
    }
    if let Some(inst) = &args.instrument
        && inst.trim().is_empty()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--instrument requires a non-blank symbol",
        ));
    }
    if let Some(secs) = args.dms_timeout_secs
        && secs != 0
        && secs < MIN_DMS_TIMEOUT_SECS
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("--dms-timeout-secs must be 0 (disable) or at least {MIN_DMS_TIMEOUT_SECS}"),
        ));
    }
    for (flag, value) in [
        ("--max-order-notional", &args.max_order_notional),
        ("--max-market-exposure", &args.max_market_exposure),
        ("--max-account-exposure", &args.max_account_exposure),
    ] {
        if let Some(v) = value
            && parse_risk_decimal(v).is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{flag} expects a positive decimal amount"),
            ));
        }
    }
    if let Some(v) = &args.max_adverse_price_bps {
        parse_adverse_price_bps(v).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    }
    if let Some(v) = &args.max_spread_bps {
        parse_spread_bps(v).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    }
    if let Some(v) = &args.max_order_submit_rate {
        validate_order_rate_limit(v).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    }
    if let Some(v) = &args.max_order_modify_rate {
        validate_order_rate_limit(v).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    }
    Ok(())
}

pub fn build_velod_args(spec: &StartArgs) -> Vec<String> {
    let mut args = vec![
        "--environment".to_owned(),
        spec.environment.as_str().to_owned(),
    ];
    if spec.live {
        args.push("--live".to_owned());
    }
    if spec.offline {
        args.push("--offline".to_owned());
    }
    if let Some(feed) = spec.book_feed {
        args.push("--book-feed".to_owned());
        args.push(feed.as_str().to_owned());
    }
    if let Some(inflight) = spec.ws_action_inflight {
        args.push("--ws-action-inflight".to_owned());
        args.push(inflight.to_string());
    }
    if let Some(rate) = &spec.max_order_submit_rate {
        args.push("--max-order-submit-rate".to_owned());
        args.push(rate.clone());
    }
    if let Some(rate) = &spec.max_order_modify_rate {
        args.push("--max-order-modify-rate".to_owned());
        args.push(rate.clone());
    }
    if let Some(v) = &spec.max_order_notional {
        args.push("--max-order-notional".to_owned());
        args.push(v.clone());
    }
    if let Some(v) = &spec.max_market_exposure {
        args.push("--max-market-exposure".to_owned());
        args.push(v.clone());
    }
    if let Some(v) = &spec.max_account_exposure {
        args.push("--max-account-exposure".to_owned());
        args.push(v.clone());
    }
    if let Some(v) = &spec.max_adverse_price_bps {
        args.push("--max-adverse-price-bps".to_owned());
        args.push(v.clone());
    }
    if let Some(v) = &spec.max_spread_bps {
        args.push("--max-spread-bps".to_owned());
        args.push(v.clone());
    }
    if spec.clear_risk_limits {
        args.push("--clear-risk-limits".to_owned());
    }
    if let Some(secs) = spec.dms_timeout_secs.or(spec.live.then_some(0)) {
        args.push("--dms-timeout-secs".to_owned());
        args.push(secs.to_string());
    }
    if let Some(v) = &spec.max_daily_loss {
        args.push("--max-daily-loss".to_owned());
        args.push(v.clone());
    }
    if let Some(v) = &spec.max_drawdown_pct {
        args.push("--max-drawdown-pct".to_owned());
        args.push(v.clone());
    }
    if let Some(v) = spec.max_open_orders {
        args.push("--max-open-orders".to_owned());
        args.push(v.to_string());
    }
    if let Some(v) = &spec.max_cancel_rate {
        args.push("--max-cancel-rate".to_owned());
        args.push(v.clone());
    }
    if let Some(v) = spec.default_order_ttl_ms {
        args.push("--default-order-ttl-ms".to_owned());
        args.push(v.to_string());
    }
    if spec.mainnet_data {
        args.push("--mainnet-data".to_owned());
    }
    args
}

pub fn auto_start_spec(environment: Environment) -> StartArgs {
    StartArgs {
        environment,
        detach: true,
        live: false,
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
        max_daily_loss: None,
        max_drawdown_pct: None,
        max_open_orders: None,
        max_cancel_rate: None,
        default_order_ttl_ms: None,
        mainnet_data: false,
    }
}

async fn query_daemon_info(
    endpoint: &Endpoint,
    environment: Environment,
    timeout_dur: Duration,
) -> io::Result<Option<DaemonInfo>> {
    let deadline = Instant::now() + timeout_dur;
    let Some(mut stream) = timeout_at(deadline, connect_if_listening(endpoint))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC connect timed out"))??
    else {
        return Ok(None);
    };

    let req = IpcRequest::Control(ControlRequest::DaemonInfo);
    timeout_at(deadline, write_frame(&mut stream, &req))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "DaemonInfo write timed out"))?
        .map_err(frame_to_io)?;
    match timeout_at(deadline, read_frame::<_, Reply>(&mut stream))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "DaemonInfo read timed out"))?
        .map_err(frame_to_io)?
    {
        Some(Reply::DaemonInfo { info }) if info.environment == environment => Ok(Some(info)),
        Some(Reply::DaemonInfo { info }) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected velod ({environment}), got velod ({})",
                info.environment
            ),
        )),
        Some(Reply::CommandError { error }) => {
            Err(io::Error::new(io::ErrorKind::InvalidData, error))
        }
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected DaemonInfo reply",
        )),
        None => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "velod closed IPC before DaemonInfo",
        )),
    }
}

pub async fn ensure_daemon_running(environment: Environment) -> io::Result<DaemonInfo> {
    let spec = auto_start_spec(environment);
    ensure_daemon_started_inner(&spec, false).await
}

pub async fn ensure_daemon_started(spec: &StartArgs) -> io::Result<DaemonInfo> {
    ensure_daemon_started_inner(spec, true).await
}

async fn ensure_daemon_started_inner(spec: &StartArgs, strict: bool) -> io::Result<DaemonInfo> {
    let endpoint = Endpoint::for_environment(spec.environment)?;
    let info = find_or_start(
        spec,
        |budget| query_daemon_info(&endpoint, spec.environment, budget),
        velo_data_dir,
    )
    .await?;
    if strict {
        check_daemon_compatibility(spec, &info)?;
    }
    Ok(info)
}

async fn find_or_start(
    spec: &StartArgs,
    probe: impl AsyncFn(Duration) -> io::Result<Option<DaemonInfo>>,
    data_dir: impl FnOnce() -> io::Result<PathBuf>,
) -> io::Result<DaemonInfo> {
    if let Some(info) = probe(PROBE_ATTEMPT_TIMEOUT).await? {
        return Ok(info);
    }
    let data_dir = data_dir()?;
    let namespace = current_ipc_namespace()?;
    let deadline = Instant::now() + DAEMON_READY_TIMEOUT;
    let mut backoff = INITIAL_BACKOFF;

    let _lock = loop {
        let lock =
            try_acquire_daemon_launch_lock_in(&data_dir, spec.environment, namespace.as_deref())?;
        // Re-probe even on the iteration that acquires the lock. Only an explicit
        // open miss while holding it authorizes launching another process.
        if let Some(info) = probe(PROBE_ATTEMPT_TIMEOUT).await? {
            return Ok(info);
        }
        if let Some(lock) = lock {
            break lock;
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "Timed out waiting for velod ({}) launch lock",
                    spec.environment
                ),
            ));
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    };

    let (mut child, log_path, log_start_offset) =
        spawn_detached_velod(spec, &data_dir, namespace.as_deref())?;
    backoff = INITIAL_BACKOFF;
    loop {
        // velod binds before initializing its node. Once we have spawned our own
        // child, wait for readiness within the original startup deadline.
        match probe(deadline.saturating_duration_since(Instant::now())).await {
            Ok(Some(info)) => return Ok(info),
            Ok(None) => {}
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(error);
            }
        }
        if let Some(status) = child.try_wait()? {
            let tail = read_log_tail(&log_path, log_start_offset);
            let detail = if tail.is_empty() {
                format!("velod ({}) exited early with {status}", spec.environment)
            } else {
                format!(
                    "velod ({}) exited early with {status}:\n{tail}",
                    spec.environment
                )
            };
            return Err(io::Error::other(detail));
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            let tail = read_log_tail(&log_path, log_start_offset);
            let detail = if tail.is_empty() {
                format!(
                    "Timed out waiting for velod ({}) startup after {}s",
                    spec.environment,
                    DAEMON_READY_TIMEOUT.as_secs()
                )
            } else {
                format!(
                    "Timed out waiting for velod ({}) startup after {}s:\n{tail}",
                    spec.environment,
                    DAEMON_READY_TIMEOUT.as_secs()
                )
            };
            return Err(io::Error::new(io::ErrorKind::TimedOut, detail));
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

fn check_daemon_compatibility(spec: &StartArgs, info: &DaemonInfo) -> io::Result<()> {
    if spec.live && !info.execute_enabled {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "velod ({}) is already running in read-only mode (pid={}). Run `velo stop --environment {}` then `velo start --environment {} --live`.",
                spec.environment, info.pid, spec.environment, spec.environment
            ),
        ));
    }
    if spec.offline != info.offline {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "velod ({}) is already running with offline={} (pid={}). Stop it first with `velo stop --environment {}`.",
                spec.environment, info.offline, info.pid, spec.environment
            ),
        ));
    }
    if spec.live && info.dms_timeout_secs != Some(spec.dms_timeout_secs.unwrap_or(0)) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "Running velod ({}) does not match the requested --dms-timeout-secs {}. Check `velo status --environment {}` and restart the daemon to change DMS.",
                spec.environment,
                spec.dms_timeout_secs.unwrap_or(0),
                spec.environment
            ),
        ));
    }
    Ok(())
}

pub async fn run_stop(args: StopArgs) -> Result<ExitCode, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(args.environment)?;
    let mut stdout = io::stdout().lock();
    if !endpoint_in_use(&endpoint).await? {
        writeln!(stdout, "velo: velod ({}) is not running", args.environment)?;
        stdout.flush()?;
        return Ok(ExitCode::SUCCESS);
    }
    let mut stream = timeout(CONTROL_TIMEOUT, connect(&endpoint))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC connect timed out"))??;
    timeout(
        CONTROL_TIMEOUT,
        write_frame(&mut stream, &IpcRequest::Control(ControlRequest::Shutdown)),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC shutdown write timed out"))?
    .map_err(frame_to_io)?;
    let _ = timeout(CONTROL_TIMEOUT, read_frame::<_, Reply>(&mut stream)).await;
    drop(stream);

    let deadline = Instant::now() + DAEMON_STOP_TIMEOUT;
    let mut backoff = INITIAL_BACKOFF;
    while endpoint_in_use(&endpoint).await? {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("Timed out waiting for velod ({}) to stop", args.environment),
            )
            .into());
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
    writeln!(stdout, "velo: stopped velod ({})", args.environment)?;
    stdout.flush()?;
    Ok(ExitCode::SUCCESS)
}

pub async fn run_status(args: StatusArgs, json: bool) -> Result<ExitCode, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(args.environment)?;
    let mut stdout = io::stdout().lock();
    match query_daemon_info(&endpoint, args.environment, CONTROL_TIMEOUT).await? {
        Some(info) if json => writeln!(stdout, "{}", serde_json::to_string(&info)?)?,
        Some(info) => output::write_daemon_status(&mut stdout, &info)?,
        None if json => writeln!(
            stdout,
            "{}",
            serde_json::json!({ "running": false, "environment": args.environment })
        )?,
        None => writeln!(stdout, "velo: velod ({}) is not running", args.environment)?,
    }
    stdout.flush()?;
    Ok(ExitCode::SUCCESS)
}

fn spawn_detached_velod(
    spec: &StartArgs,
    data_dir: &Path,
    namespace: Option<&str>,
) -> io::Result<(Child, PathBuf, u64)> {
    let velod_bin = resolve_velod_binary()?;
    ensure_private_dir(data_dir)?;
    let log_path = daemon_log_path_in(data_dir, spec.environment, namespace)?;
    if let Some(parent) = log_path.parent() {
        ensure_private_dir(parent)?;
    }
    rotate_log_if_needed(&log_path, DEFAULT_LOG_ROTATE_BYTES)?;

    let stdout_file = open_private_append(&log_path)?;
    let log_start_offset = stdout_file.metadata().map(|meta| meta.len()).unwrap_or(0);
    let stderr_file = stdout_file.try_clone()?;

    let mut command = ProcessCommand::new(&velod_bin);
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
    Ok((child, log_path, log_start_offset))
}

#[cfg(unix)]
fn detach_child(command: &mut ProcessCommand) {
    use std::os::unix::process::CommandExt;
    command.process_group(0);
}

#[cfg(windows)]
fn detach_child(command: &mut ProcessCommand) {
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::{
        Foundation::{HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, SetHandleInformation},
        System::Console::{GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE},
    };
    const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    for std_handle in [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE] {
        unsafe {
            let handle = GetStdHandle(std_handle);
            if !handle.is_null() && handle != INVALID_HANDLE_VALUE {
                SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0);
            }
        }
    }
    command.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW);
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
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    let tail_start = lines.len().saturating_sub(MAX_LOG_TAIL_LINES);
    lines[tail_start..].join("\n")
}

pub fn frame_to_io(error: FrameError) -> io::Error {
    match error {
        FrameError::Io(io_err) => io_err,
        other => io::Error::new(io::ErrorKind::InvalidData, other),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use velo_command::{
        command::{Command, QueryTarget},
        ipc::LocalListener,
        protocol::{CommandResult, ExchangeResult, RiskStatus},
    };

    use super::*;

    #[test]
    fn live_dms_is_off_by_default_and_must_match_on_attach() {
        let mut spec = auto_start_spec(Environment::Testnet);
        spec.live = true;
        let mut info: DaemonInfo = serde_json::from_value(serde_json::json!({
            "pid": 42, "environment": "testnet", "execute_enabled": true,
            "offline": false, "book_feed": "l2Book"
        }))
        .unwrap();
        // A legacy daemon without a reported setting cannot confirm the requested mode.
        assert!(check_daemon_compatibility(&spec, &info).is_err());
        for requested in [None, Some(0), Some(15), Some(30)] {
            spec.dms_timeout_secs = requested;
            let args = build_velod_args(&spec);
            let value = requested.unwrap_or(0);
            assert!(
                args.windows(2)
                    .any(|a| a[0] == "--dms-timeout-secs" && a[1] == value.to_string())
            );
            for actual in [0, 15, 30] {
                info.dms_timeout_secs = Some(actual);
                assert_eq!(
                    check_daemon_compatibility(&spec, &info).is_ok(),
                    actual == value
                );
            }
        }
    }

    #[test]
    fn start_args_passthrough_live_dms_and_reject_removed_flags() {
        let cmd = parse_control_command(
            None,
            false,
            &[
                "start",
                "--environment",
                "testnet",
                "--live",
                "-d",
                "--dms-timeout-secs",
                "45",
                "--ws-action-inflight",
                "64",
                "--max-order-notional",
                "5000",
            ]
            .map(str::to_owned),
        )
        .unwrap()
        .unwrap();
        let ControlCommand::Start(args) = cmd else {
            panic!("expected Start");
        };
        assert!(args.live);
        assert!(args.detach);
        assert_eq!(args.dms_timeout_secs, Some(45));
        let velod_args = build_velod_args(&args);
        assert!(velod_args.contains(&"--live".to_owned()));
        assert!(velod_args.contains(&"--dms-timeout-secs".to_owned()));
        assert!(velod_args.contains(&"45".to_owned()));

        for removed in ["--execute", "--connect"] {
            let outcome = parse_control_command(
                None,
                false,
                &["start", "--environment", "testnet", removed].map(str::to_owned),
            );
            assert!(matches!(outcome, Err(ControlParseOutcome::Error(_))));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn session_client_reuses_single_persistent_connection_across_requests() {
        let endpoint = Endpoint::with_namespace(
            Environment::Paper,
            &format!("cli-persist-{}", std::process::id()),
        )
        .unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);

        let server = tokio::spawn(async move {
            let mut stream = listener.accept().await.unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            while let Some(req) = read_frame::<_, IpcRequest>(&mut stream).await.unwrap() {
                let reply = match req {
                    IpcRequest::Control(ControlRequest::DaemonInfo) => Reply::DaemonInfo {
                        info: DaemonInfo {
                            pid: 1,
                            environment: Environment::Paper,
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
                            dms_timeout_secs: None,
                        },
                    },
                    IpcRequest::Command(r) => Reply::CommandResult {
                        simulated: true,
                        result: CommandResult {
                            command: r.command,
                            limit: None,
                            quote: None,
                            market_estimate: None,
                            exchange: Some(ExchangeResult::RiskStatus(RiskStatus::default())),
                        },
                    },
                    IpcRequest::Control(ControlRequest::Shutdown) => {
                        write_frame(&mut stream, &Reply::ShutdownAck).await.unwrap();
                        break;
                    }
                };
                write_frame(&mut stream, &reply).await.unwrap();
            }
        });

        let mut client = SessionClient::from_endpoint(endpoint);
        let info = client.daemon_info().await.unwrap();
        assert_eq!(info.pid, 1);
        for _ in 0..5 {
            let req = Request {
                command: Command::Query {
                    target: QueryTarget::Risk,
                },
                instrument: None,
                workdir: None,
            };
            let reply = client
                .send_command(&req, Duration::from_secs(2), true)
                .await
                .unwrap();
            assert!(matches!(reply, Reply::CommandResult { .. }));
        }
        drop(client);
        server.await.unwrap();
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
    }

    fn paper_info() -> DaemonInfo {
        serde_json::from_value(serde_json::json!({
            "pid": 42, "environment": "paper", "execute_enabled": false,
            "offline": false, "book_feed": "l2Book"
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn launch_requires_explicit_absence_both_before_and_under_lock() {
        let spec = auto_start_spec(Environment::Paper);
        let namespace = current_ipc_namespace().unwrap();
        for attempt in [1, 2] {
            for failure in [
                Some((io::ErrorKind::TimedOut, "connect timeout")),
                Some((io::ErrorKind::InvalidData, "protocol mismatch")),
                Some((io::ErrorKind::PermissionDenied, "server identity mismatch")),
                Some((io::ErrorKind::PermissionDenied, "access denied")),
                Some((io::ErrorKind::NotFound, "server token not found")),
                Some((io::ErrorKind::NotFound, "reply read failed")),
                Some((io::ErrorKind::BrokenPipe, "request write failed")),
                Some((io::ErrorKind::UnexpectedEof, "missing response")),
                None,
            ] {
                let dir = tempfile::tempdir().unwrap();
                let data = dir.path().join("data");
                let probes = std::cell::Cell::new(0);
                let result = find_or_start(
                    &spec,
                    async |budget| {
                        assert_eq!(budget, PROBE_ATTEMPT_TIMEOUT);
                        probes.set(probes.get() + 1);
                        if probes.get() < attempt {
                            return Ok(None);
                        }
                        if attempt == 2 {
                            assert!(
                                try_acquire_daemon_launch_lock_in(
                                    &data,
                                    spec.environment,
                                    namespace.as_deref(),
                                )?
                                .is_none(),
                                "second probe ran outside launch lock"
                            );
                        }
                        match failure {
                            Some((kind, detail)) => Err(io::Error::new(kind, detail)),
                            None => Ok(Some(paper_info())),
                        }
                    },
                    || Ok(data.clone()),
                )
                .await;
                assert_eq!(probes.get(), attempt);
                assert_eq!(data.exists(), attempt == 2);
                match failure {
                    Some((kind, detail)) => {
                        let error = result.unwrap_err();
                        assert_eq!(error.kind(), kind);
                        assert_eq!(error.to_string(), detail);
                    }
                    None => assert_eq!(result.unwrap().pid, 42),
                }
            }
        }
    }

    #[tokio::test]
    async fn stale_session_retries_once_and_discards_a_failed_replacement() {
        let endpoint =
            Endpoint::with_namespace(Environment::Paper, &format!("stale-{}", std::process::id()))
                .unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let server = tokio::spawn(async move {
            for i in 0..3 {
                let mut conn = listener.accept().await.unwrap();
                assert!(matches!(
                    read_frame::<_, IpcRequest>(&mut conn).await.unwrap(),
                    Some(IpcRequest::Control(ControlRequest::DaemonInfo))
                ));
                if i != 1 {
                    write_frame(&mut conn, &Reply::DaemonInfo { info: paper_info() })
                        .await
                        .unwrap();
                }
            }
        });
        let mut client = SessionClient::from_endpoint(endpoint);
        assert_eq!(client.daemon_info().await.unwrap().pid, 42);
        assert!(client.daemon_info().await.is_err());
        assert!(
            client.conn.is_none(),
            "failed retry left a stale stream cached"
        );
        assert_eq!(client.daemon_info().await.unwrap().pid, 42);
        server.await.unwrap();
    }
}
