//! Single-entry singleton `velod` lifecycle management for `velo`.

use std::{
    error::Error,
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::{Child, Command, ExitCode, Stdio},
    time::Duration,
};

use clap::{Parser, error::ErrorKind};
use tokio::time::{Instant, sleep, timeout};
use velo_command::{
    data_dir::{
        DEFAULT_LOG_ROTATE_BYTES, daemon_log_path, ensure_private_dir, open_private_append,
        rotate_log_if_needed,
    },
    ipc::{Endpoint, connect, endpoint_in_use, read_frame, write_frame},
    protocol::{ControlRequest, DaemonInfo, Environment, IpcRequest, Reply},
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
    about = "Start a detached singleton velod daemon for an environment"
)]
pub struct StartArgs {
    /// Select the isolated environment (paper, testnet, mainnet, replay, or backtest).
    #[arg(long, default_value_t)]
    pub environment: Environment,

    /// Disable public market data and exchange execution.
    #[arg(long)]
    pub offline: bool,

    /// Enable exchange execution in testnet/mainnet or job submission in replay/backtest.
    #[arg(long, conflicts_with = "offline")]
    pub execute: bool,

    /// Shared in-flight WebSocket action POSTs for live or testnet execution (1..=100).
    #[arg(long, requires = "execute", value_parser = clap::value_parser!(u16).range(1..=100))]
    pub ws_action_inflight: Option<u16>,

    /// Maximum order submission rate as `<limit>/<HH:MM:SS>`.
    #[arg(long)]
    pub max_order_submit_rate: Option<String>,

    /// Maximum Nautilus RiskEngine order modification rate as `<limit>/<HH:MM:SS>`.
    #[arg(long)]
    pub max_order_modify_rate: Option<String>,

    /// Order book L2 feed mode (`l2Book` snapshots or compact `l2`).
    #[arg(long, default_value = "l2Book")]
    pub book_feed: BookFeedArg,

    /// Limit opening orders in the market's quote currency (persisted for live accounts).
    #[arg(long, requires = "execute")]
    pub max_order_notional: Option<String>,

    /// Limit gross opening exposure per market (persisted for live accounts).
    #[arg(long, requires = "execute")]
    pub max_market_exposure: Option<String>,

    /// Clear the stored notional limits for the configured account.
    #[arg(long, requires = "execute", conflicts_with_all = ["max_order_notional", "max_market_exposure"])]
    pub clear_risk_limits: bool,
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
    Start(StartArgs),
    Stop(StopArgs),
    Status(StatusArgs),
}

/// Attempts to parse top-level CLI-only control subcommands (`velo start|stop|status`).
/// Returns `Ok(None)` when `command` is a regular DSL command rather than a control subcommand.
pub fn parse_control_command(
    top_environment: Environment,
    has_session_flags: bool,
    command: &[String],
) -> Result<Option<ControlCommand>, ControlParseOutcome> {
    let Some(first) = command.first().map(String::as_str) else {
        return Ok(None);
    };
    if !matches!(first, "start" | "stop" | "status") {
        return Ok(None);
    }
    if has_session_flags {
        return Err(ControlParseOutcome::Error(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("--instrument and --workdir cannot be used with `velo {first}`"),
        )));
    }

    let mut argv = Vec::with_capacity(command.len() + 2);
    argv.push(format!("velo {first}"));
    let has_sub_env = command
        .iter()
        .skip(1)
        .any(|arg| arg == "--environment" || arg.starts_with("--environment="));
    if top_environment != Environment::Paper && !has_sub_env {
        argv.push("--environment".to_owned());
        argv.push(top_environment.as_str().to_owned());
    }
    argv.extend(command.iter().skip(1).cloned());

    let parsed = match first {
        "start" => StartArgs::try_parse_from(&argv).map(ControlCommand::Start),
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
            if top_environment != Environment::Paper && has_sub_env && top_environment != sub_env {
                return Err(ControlParseOutcome::Error(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "Conflicting --environment flags: top-level `{top_environment}` vs subcommand `{sub_env}`"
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
/// NEVER implicitly enables `--execute`.
pub fn auto_start_spec(environment: Environment) -> StartArgs {
    StartArgs {
        environment,
        offline: false,
        execute: false,
        ws_action_inflight: None,
        max_order_submit_rate: None,
        max_order_modify_rate: None,
        book_feed: BookFeedArg::Snapshot,
        max_order_notional: None,
        max_market_exposure: None,
        clear_risk_limits: false,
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
    if spec.execute {
        args.push("--execute".to_owned());
    }
    if spec.book_feed != BookFeedArg::Snapshot {
        args.push("--book-feed".to_owned());
        args.push(spec.book_feed.as_str().to_owned());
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
    if let Some(notional) = &spec.max_order_notional {
        args.push("--max-order-notional".to_owned());
        args.push(notional.clone());
    }
    if let Some(exposure) = &spec.max_market_exposure {
        args.push("--max-market-exposure".to_owned());
        args.push(exposure.clone());
    }
    if spec.clear_risk_limits {
        args.push("--clear-risk-limits".to_owned());
    }
    args
}

/// Checks whether an already-running daemon matches the requested `velo start` configuration
/// on `execute_enabled`, `offline`, and `book_feed`.
pub fn check_start_compatibility(existing: &DaemonInfo, requested: &StartArgs) -> io::Result<()> {
    let requested_feed = requested.book_feed.as_str();
    if existing.execute_enabled != requested.execute
        || existing.offline != requested.offline
        || existing.book_feed != requested_feed
    {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "velod ({}) is already running (pid {}) with incompatible settings \
                 (running: execute={}, offline={}, book_feed={}; \
                 requested: execute={}, offline={}, book_feed={}). \
                 Run `velo stop --environment {}` first.",
                requested.environment,
                existing.pid,
                existing.execute_enabled,
                existing.offline,
                existing.book_feed,
                requested.execute,
                requested.offline,
                requested_feed,
                requested.environment,
            ),
        ));
    }
    Ok(())
}

/// Executes `velo start`, `velo stop`, or `velo status`.
pub async fn run_control(command: ControlCommand) -> Result<ExitCode, Box<dyn Error>> {
    match command {
        ControlCommand::Start(args) => run_start(args).await,
        ControlCommand::Stop(args) => run_stop(args).await,
        ControlCommand::Status(args) => run_status(args).await,
    }
}

async fn run_start(args: StartArgs) -> Result<ExitCode, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(args.environment)?;
    if let Some(existing) =
        probe_or_wait_for_existing(&endpoint, args.environment, PROBE_ATTEMPT_TIMEOUT).await?
    {
        check_start_compatibility(&existing, &args)?;
        let mut stdout = io::stdout().lock();
        writeln!(
            stdout,
            "velo: velod ({}) is already running (pid={}, execute={}, offline={}, book_feed={})",
            existing.environment,
            existing.pid,
            existing.execute_enabled,
            existing.offline,
            existing.book_feed,
        )?;
        stdout.flush()?;
        return Ok(ExitCode::SUCCESS);
    }

    let (mut child, log_path, log_start_offset) = spawn_detached_velod(&args)?;
    let info = wait_for_daemon_ready(
        &endpoint,
        Some(&mut child),
        Some(&log_path),
        log_start_offset,
        args.environment,
        DAEMON_READY_TIMEOUT,
    )
    .await?;
    check_start_compatibility(&info, &args)?;

    let mut stdout = io::stdout().lock();
    if let Some(path) = &info.log_path {
        writeln!(
            stdout,
            "velo: started velod ({}) (pid={}, execute={}, offline={}, book_feed={}, log={})",
            info.environment,
            info.pid,
            info.execute_enabled,
            info.offline,
            info.book_feed,
            path.display(),
        )?;
    } else {
        writeln!(
            stdout,
            "velo: started velod ({}) (pid={}, execute={}, offline={}, book_feed={})",
            info.environment, info.pid, info.execute_enabled, info.offline, info.book_feed,
        )?;
    }
    stdout.flush()?;
    Ok(ExitCode::SUCCESS)
}

async fn run_stop(args: StopArgs) -> Result<ExitCode, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(args.environment)?;
    let stopped = send_shutdown(&endpoint, CONTROL_TIMEOUT).await?;
    if !stopped {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "velo: velod ({}) is not running", args.environment)?;
        stdout.flush()?;
        return Ok(ExitCode::SUCCESS);
    }

    wait_for_endpoint_release(&endpoint, args.environment, DAEMON_STOP_TIMEOUT).await?;

    let mut stdout = io::stdout().lock();
    writeln!(stdout, "velo: stopped velod ({})", args.environment)?;
    stdout.flush()?;
    Ok(ExitCode::SUCCESS)
}

async fn run_status(args: StatusArgs) -> Result<ExitCode, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(args.environment)?;
    let mut stdout = io::stdout().lock();
    match query_daemon_info(&endpoint, CONTROL_TIMEOUT).await? {
        Some(info) => {
            output::write_daemon_status(&mut stdout, &info)?;
        }
        None => {
            writeln!(stdout, "velo: velod ({}) is not running", args.environment)?;
        }
    }
    stdout.flush()?;
    Ok(ExitCode::SUCCESS)
}

/// Auto-spawns a detached singleton `velod` (never with `--execute`) when connect-first sees
/// that no daemon is running for `environment`, and waits for application-level readiness.
pub async fn ensure_auto_started(environment: Environment) -> Result<DaemonInfo, io::Error> {
    let endpoint = Endpoint::for_environment(environment)?;
    if let Some(existing) =
        probe_or_wait_for_existing(&endpoint, environment, PROBE_ATTEMPT_TIMEOUT).await?
    {
        return Ok(existing);
    }
    let spec = auto_start_spec(environment);
    let (mut child, log_path, log_start_offset) = spawn_detached_velod(&spec)?;
    wait_for_daemon_ready(
        &endpoint,
        Some(&mut child),
        Some(&log_path),
        log_start_offset,
        environment,
        DAEMON_READY_TIMEOUT,
    )
    .await
}

/// Probes an existing daemon; if the IPC endpoint is already bound and mid-startup
/// (returning a transient probe error such as `TimedOut`, `UnexpectedEof`, `BrokenPipe`,
/// `ConnectionReset`, or Windows `ERROR_PIPE_BUSY`), waits for it to become ready via
/// [`wait_for_existing_ready`]. Returns `Ok(None)` if no daemon is bound or if the starting
/// daemon exits before becoming ready so callers can fall through cleanly to spawn.
async fn probe_or_wait_for_existing(
    endpoint: &Endpoint,
    environment: Environment,
    initial_timeout: Duration,
) -> io::Result<Option<DaemonInfo>> {
    match query_daemon_info(endpoint, initial_timeout).await {
        Ok(Some(info)) => Ok(Some(info)),
        Ok(None) => Ok(None),
        Err(error) if is_transient_startup_probe_error(&error) => {
            wait_for_existing_ready(endpoint, environment).await
        }
        Err(error) => Err(error),
    }
}

/// Waits for an already-bound `velod` (e.g., mid-startup on a concurrent cold start) to reply
/// to `DaemonInfo`. Returns `Ok(None)` promptly if the endpoint disappears before replying so
/// callers do not spin for the full 25s readiness budget.
pub async fn wait_for_existing_ready(
    endpoint: &Endpoint,
    environment: Environment,
) -> Result<Option<DaemonInfo>, io::Error> {
    wait_for_existing_ready_with_timeout(endpoint, environment, DAEMON_READY_TIMEOUT).await
}

async fn wait_for_existing_ready_with_timeout(
    endpoint: &Endpoint,
    environment: Environment,
    max_wait: Duration,
) -> Result<Option<DaemonInfo>, io::Error> {
    let deadline = Instant::now() + max_wait;
    let mut backoff = INITIAL_BACKOFF;

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if !remaining.is_zero() {
            match query_daemon_info(endpoint, PROBE_ATTEMPT_TIMEOUT.min(remaining)).await {
                Ok(Some(info)) => return Ok(Some(info)),
                Ok(None) => {
                    if !endpoint_in_use(endpoint).unwrap_or(false) {
                        return Ok(None);
                    }
                }
                Err(error) if is_transient_startup_probe_error(&error) => {
                    if !endpoint_in_use(endpoint).unwrap_or(false) {
                        return Ok(None);
                    }
                }
                Err(error) => return Err(error),
            }
        }

        let now = Instant::now();
        if now >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "velod ({environment}) did not become ready within {} seconds",
                    max_wait.as_secs()
                ),
            ));
        }

        sleep(backoff.min(deadline - now)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

fn is_transient_startup_probe_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::TimedOut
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

pub async fn query_daemon_info(
    endpoint: &Endpoint,
    attempt_timeout: Duration,
) -> io::Result<Option<DaemonInfo>> {
    let result = timeout(attempt_timeout, async {
        let mut stream = match connect(endpoint).await {
            Ok(stream) => stream,
            Err(error) if is_not_running_error(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        write_frame(
            &mut stream,
            &IpcRequest::Control(ControlRequest::DaemonInfo),
        )
        .await
        .map_err(frame_to_io)?;
        match read_frame::<_, Reply>(&mut stream)
            .await
            .map_err(frame_to_io)?
        {
            Some(Reply::DaemonInfo { info }) => Ok(Some(info)),
            Some(Reply::CommandError { error }) => Err(io::Error::other(error.to_string())),
            Some(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "velod returned an unexpected reply to daemon_info",
            )),
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "velod closed the connection before replying to daemon_info",
            )),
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
    let result = timeout(attempt_timeout, async {
        let mut stream = match connect(endpoint).await {
            Ok(stream) => stream,
            Err(error) if is_not_running_error(&error) => return Ok(false),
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
            None => Ok(true),
        }
    })
    .await;

    match result {
        Ok(inner) => inner,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "timed out waiting for velod shutdown acknowledgement",
        )),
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
        if !endpoint_in_use(endpoint)? {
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

async fn wait_for_daemon_ready(
    endpoint: &Endpoint,
    mut child: Option<&mut Child>,
    log_path: Option<&Path>,
    log_start_offset: u64,
    environment: Environment,
    max_wait: Duration,
) -> io::Result<DaemonInfo> {
    let deadline = Instant::now() + max_wait;
    let mut backoff = INITIAL_BACKOFF;
    let mut exited = None;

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
                Ok(Some(info)) => return Ok(info),
                Ok(None) => {}
                Err(error) if is_transient_startup_probe_error(&error) => {}
                Err(error) => return Err(error),
            }
        }

        if exited.is_none()
            && let Some(proc) = child.as_deref_mut()
            && let Some(status) = proc.try_wait()?
        {
            exited = Some(status);
        }

        if let Some(status) = exited {
            // If another velod won the concurrent cold-start bind race, keep polling until it is ready.
            if !endpoint_in_use(endpoint).unwrap_or(false) {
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
            let tail = log_path
                .map(|path| read_log_tail(path, log_start_offset))
                .unwrap_or_default();
            let mut message = format!(
                "velod ({environment}) did not become ready within {} seconds",
                max_wait.as_secs()
            );
            if let Some(path) = log_path {
                message.push_str(&format!("\nlog: {}", path.display()));
            }
            if !tail.is_empty() {
                message.push_str(&format!("\n{tail}"));
            }
            return Err(io::Error::new(io::ErrorKind::TimedOut, message));
        }

        sleep(backoff.min(deadline - now)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

fn spawn_detached_velod(spec: &StartArgs) -> io::Result<(Child, PathBuf, u64)> {
    let velod_bin = resolve_velod_binary()?;
    let log_path = daemon_log_path(spec.environment)?;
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
        .env("VELO_DAEMON_LOG_PATH", &log_path)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file));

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
    const DETACHED_PROCESS: u32 = 0x0000_0008;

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

    command.creation_flags(CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS);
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

fn frame_to_io(error: velo_command::ipc::FrameError) -> io::Error {
    match error {
        velo_command::ipc::FrameError::Io(io_err) => io_err,
        other => io::Error::new(io::ErrorKind::InvalidData, other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            assert!(!spec.execute);
            assert!(!spec.offline);
            let args = build_velod_args(&spec);
            assert_eq!(args, vec!["--environment", env.as_str()]);
            assert!(!args.iter().any(|arg| arg == "--execute"));
        }
        assert!(!supports_auto_start(Environment::Backtest));
    }

    #[test]
    fn start_args_passthrough_all_velod_flags() {
        let cmd = parse_control_command(
            Environment::Paper,
            false,
            &[
                "start",
                "--environment",
                "testnet",
                "--execute",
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
        assert_eq!(
            build_velod_args(&args),
            vec![
                "--environment",
                "testnet",
                "--execute",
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
    }

    #[test]
    fn stop_and_status_default_to_paper_and_accept_top_level_or_subcommand_environment() {
        let stop_default = parse_control_command(Environment::Paper, false, &["stop".to_owned()])
            .unwrap()
            .unwrap();
        assert_eq!(
            stop_default,
            ControlCommand::Stop(StopArgs {
                environment: Environment::Paper
            })
        );

        let stop_sub = parse_control_command(
            Environment::Paper,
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

        let status_top = parse_control_command(Environment::Testnet, false, &["status".to_owned()])
            .unwrap()
            .unwrap();
        assert_eq!(
            status_top,
            ControlCommand::Status(StatusArgs {
                environment: Environment::Testnet
            })
        );

        // Regular DSL commands are not intercepted.
        assert!(
            parse_control_command(
                Environment::Paper,
                false,
                &["query", "status"].map(str::to_owned),
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn compatibility_check_rejects_mismatched_execute_offline_or_book_feed() {
        let running = DaemonInfo {
            pid: 1234,
            environment: Environment::Testnet,
            execute_enabled: false,
            offline: false,
            book_feed: "l2Book".into(),
            log_path: None,
            max_order_notional: None,
            max_market_exposure: None,
            max_order_submit_rate: None,
            max_order_modify_rate: None,
            ws_action_inflight: None,
        };

        let matching = auto_start_spec(Environment::Testnet);
        assert!(check_start_compatibility(&running, &matching).is_ok());

        let mut want_execute = matching.clone();
        want_execute.execute = true;
        let err = check_start_compatibility(&running, &want_execute).unwrap_err();
        assert!(err.to_string().contains("velo stop --environment testnet"));

        let mut want_offline = matching.clone();
        want_offline.offline = true;
        assert!(check_start_compatibility(&running, &want_offline).is_err());

        let mut want_compact = matching;
        want_compact.book_feed = BookFeedArg::Compact;
        assert!(check_start_compatibility(&running, &want_compact).is_err());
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
            max_order_submit_rate: None,
            max_order_modify_rate: None,
            ws_action_inflight: None,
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
                .expect("mid-startup probe should converge without TimedOut or ERROR_PIPE_BUSY")
                .expect("expected converged DaemonInfo");
        assert_eq!(resolved, expected);
        assert!(
            started.elapsed() >= Duration::from_millis(700),
            "should have waited through delayed bind window: {:?}",
            started.elapsed()
        );

        // Verify compatibility checks run cleanly against the converged DaemonInfo.
        let mut compatible = auto_start_spec(Environment::Testnet);
        compatible.offline = true;
        assert!(check_start_compatibility(&resolved, &compatible).is_ok());

        let mut incompatible = auto_start_spec(Environment::Testnet);
        incompatible.execute = true;
        let err = check_start_compatibility(&resolved, &incompatible).unwrap_err();
        assert!(err.to_string().contains("velo stop --environment testnet"));

        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn mid_startup_listener_disappearance_returns_none_without_waiting_25s() {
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
                .expect("disappeared listener should return Ok(None) rather than failing");
        assert!(resolved.is_none());
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "disappeared listener must not spin for 25s; took {:?}",
            started.elapsed()
        );

        dropper.await.unwrap();
    }
}
