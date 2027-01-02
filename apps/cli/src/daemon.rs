//! Daemon lifecycle management and persistent IPC [`SessionClient`] for `velo`.

use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::{Child, Command as ProcessCommand, Stdio},
    time::Duration,
};

use crate::{
    output,
    response::Output,
    transport::{FrameTransport, Routing},
};
use clap::{Parser, error::ErrorKind};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};
use velo_command::{
    data_dir::{
        DEFAULT_LOG_ROTATE_BYTES, current_ipc_namespace, daemon_log_path_in, ensure_private_dir,
        open_private_append, rotate_log_if_needed, try_acquire_daemon_launch_lock_in,
        velo_data_dir,
    },
    ipc::{Endpoint, FrameError, LocalClient, connect, endpoint_in_use, read_frame, write_frame},
    protocol::{
        CommandError, ControlRequest, DaemonInfo, DaemonKind, ENGINE_PARITY_VERSION, Environment,
        IPC_SCHEMA_VERSION, IpcRequest, Reply, Request, parse_adverse_price_bps,
        parse_risk_decimal, parse_spread_bps, validate_order_rate_limit,
    },
};
use velo_remote::{RemoteClientConfig, profile::ResolvedRoute};

pub const DAEMON_READY_TIMEOUT: Duration = Duration::from_secs(45);
pub const DAEMON_STOP_TIMEOUT: Duration = Duration::from_secs(35);
const INITIAL_BACKOFF: Duration = Duration::from_millis(25);
const MAX_BACKOFF: Duration = Duration::from_millis(100);
const PROBE_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_DMS_TIMEOUT_SECS: u64 = 15;
const MAX_LOG_TAIL_BYTES: usize = 4096;
const MAX_LOG_TAIL_LINES: usize = 30;

/// A session pins its selected destination across reconnects.
pub struct SessionClient {
    environment: Environment,
    route: ResolvedRoute,
    endpoint: Option<Endpoint>,
    wake: bool,
    conn: Option<FrameTransport>,
    peer_info: Option<DaemonInfo>,
}

impl SessionClient {
    pub fn new(environment: Environment, route: ResolvedRoute, wake: bool) -> io::Result<Self> {
        let endpoint = matches!(route, ResolvedRoute::Local)
            .then(|| Endpoint::for_environment(environment))
            .transpose()?;
        Ok(Self {
            environment,
            route,
            endpoint,
            wake,
            conn: None,
            peer_info: None,
        })
    }

    #[cfg(test)]
    pub fn from_endpoint(endpoint: Endpoint) -> Self {
        Self {
            environment: Environment::Paper,
            route: ResolvedRoute::Local,
            endpoint: Some(endpoint),
            wake: false,
            conn: None,
            peer_info: None,
        }
    }

    pub fn is_remote(&self) -> bool {
        matches!(self.route, ResolvedRoute::Remote(_))
    }

    pub async fn send_command(
        &mut self,
        request: &Request,
        timeout_dur: Duration,
        idempotent: bool,
    ) -> io::Result<Reply> {
        use velo_command::command::{Command, StratCmd};
        let locked = matches!(
            request.command,
            Command::Strat {
                cmd: StratCmd::Deploy { .. } | StratCmd::Start { .. }
            }
        );
        if locked {
            if matches!(
                request.command,
                Command::Strat {
                    cmd: StratCmd::Deploy { .. }
                }
            ) {
                let size = serde_json::to_vec(&IpcRequest::Command(request.clone()))?.len();
                if size > velo_command::ipc::MAX_FRAME_BYTES {
                    return Err(io::Error::other(velo_command::strategy_bundle::too_large(
                        size,
                    )));
                }
            }
            let peer = self.ensure_connected_info().await?;
            verify_parity_lock(true, peer)
                .await
                .map_err(io::Error::other)?;
        }
        let close = matches!(
            request.command,
            velo_command::command::Command::Close { .. }
        );
        self.send_ipc(
            &IpcRequest::Command(request.clone()),
            timeout_dur,
            idempotent && !close && !locked,
        )
        .await
        .map_err(|error| {
            if close && !self.is_remote() && !crate::response::is_version_mismatch(&error) {
                io::Error::new(
                    error.kind(),
                    format!("{error}. Close outcome unknown. Check orders, fills and positions before retrying."),
                )
            } else {
                error
            }
        })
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
        let had_existing = self.conn.is_some();
        self.ensure_connected().await?;
        // Take ownership before starting a frame. Cancellation, errors and partial
        // replies must never leave a reusable stream with an unknown frame boundary.
        let mut stream = self.conn.take().expect("connected");
        let reply = match Self::exchange_frame(&mut stream, req, timeout_dur).await {
            Ok(Reply::ShutdownAck | Reply::DaemonInfo { .. })
                if self.is_remote() && !retry_on_stale =>
            {
                return Err(incomplete());
            }
            Ok(reply) => reply,
            Err(_) if self.is_remote() && !retry_on_stale => return Err(incomplete()),
            Err(err) if had_existing && retry_on_stale && is_reconnectable(&err) => {
                drop(stream);
                self.ensure_connected().await?;
                stream = self.conn.take().expect("reconnected");
                Self::exchange_frame(&mut stream, req, timeout_dur).await?
            }
            Err(err) => return Err(err),
        };
        self.conn = Some(stream);
        Ok(reply)
    }

    pub async fn ensure_connected_info(&mut self) -> io::Result<&DaemonInfo> {
        self.ensure_connected().await?;
        self.peer_info
            .as_ref()
            .ok_or_else(|| io::Error::other("Missing daemon handshake"))
    }

    async fn ensure_connected(&mut self) -> io::Result<()> {
        if self.conn.is_some() {
            return Ok(());
        }
        let mut stream = match &self.route {
            ResolvedRoute::Local => FrameTransport::Local(
                timeout(
                    CONTROL_TIMEOUT,
                    connect(self.endpoint.as_ref().expect("local endpoint")),
                )
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC connect timed out"))??,
            ),
            ResolvedRoute::Remote(config) => {
                FrameTransport::Remote(Box::new(config.connect(self.environment, self.wake).await?))
            }
        };
        self.peer_info = Some(handshake(&mut stream, self.environment).await?);
        self.conn = Some(stream);
        Ok(())
    }

    async fn exchange_frame(
        stream: &mut FrameTransport,
        req: &IpcRequest,
        timeout_dur: Duration,
    ) -> io::Result<Reply> {
        timeout(timeout_dur, write_frame(stream, req))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC write timed out"))?
            .map_err(frame_to_io)?;
        match timeout(timeout_dur, read_frame::<_, Reply>(stream))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "Timed out waiting for velod reply")
            })?
            .map_err(frame_to_io)?
        {
            Some(reply) => Ok(reply),
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "velod closed the IPC connection before replying",
            )),
        }
    }
}

async fn verify_parity_lock(
    local_velot_check: bool,
    peer: &DaemonInfo,
) -> Result<(), CommandError> {
    use velo_command::strategy_bundle::check_parity;
    let verify = |info: &DaemonInfo| {
        check_parity(
            info.ipc_schema_version,
            info.engine_parity_version,
            &info.sdk_version,
            &info.sdk_sha256,
        )
    };
    verify(peer)?;
    if !local_velot_check {
        return Ok(());
    }
    let probe_error = |e: String| {
        CommandError::new(
            "parity_version_mismatch",
            format!(
                "Cannot verify local velot: {e}. Upgrade velo and velot, rebuild and run velo strat deploy."
            ),
        )
    };
    let explicit = std::env::var_os("VELO_VELOT_BIN").is_some_and(|p| !p.is_empty());
    match resolve_velot_binary() {
        Ok(path) if explicit || path.is_file() => {
            #[derive(serde::Deserialize)]
            struct BuildInfo {
                daemon_kind: DaemonKind,
                ipc_schema_version: u32,
                engine_parity_version: u32,
                sdk_version: String,
                sdk_sha256: String,
            }
            let info = tokio::task::spawn_blocking(move || -> io::Result<BuildInfo> {
                let mut probe = ProcessCommand::new(path);
                isolate_velot(&mut probe);
                let mut child = probe
                    .arg("--build-info")
                    .stdin(Stdio::null())
                    .stderr(Stdio::null())
                    .stdout(Stdio::piped())
                    .spawn()?;
                // A valid build report fits in a small pipe. Never wait indefinitely
                // for a stale or misconfigured executable during a trading session.
                let deadline = Instant::now() + CONTROL_TIMEOUT;
                loop {
                    if let Some(status) = child.try_wait()? {
                        if !status.success() {
                            return Err(io::Error::other("--build-info failed"));
                        }
                        let output = child.stdout.take().expect("piped stdout");
                        return Ok(serde_json::from_reader(output.take(4096))?);
                    }
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "--build-info timed out",
                        ));
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
            })
            .await
            .map_err(|e| probe_error(e.to_string()))?
            .map_err(|e| probe_error(e.to_string()))?;
            if info.daemon_kind != DaemonKind::Velot {
                return Err(probe_error("wrong daemon kind".into()));
            }
            check_parity(
                info.ipc_schema_version,
                info.engine_parity_version,
                &info.sdk_version,
                &info.sdk_sha256,
            )?;
        }
        Err(e) if explicit || e.kind() != io::ErrorKind::NotFound => {
            return Err(probe_error(e.to_string()));
        }
        _ => {}
    }
    let endpoint = Endpoint::velot().map_err(|e| probe_error(e.to_string()))?;
    if let Some(info) = query_daemon_info(&endpoint, Instant::now() + CONTROL_TIMEOUT)
        .await
        .map_err(|e| probe_error(e.to_string()))?
    {
        verify(&info)?;
        check_velot_handshake(&info).map_err(|e| probe_error(e.to_string()))?;
    }
    Ok(())
}

fn incomplete() -> io::Error {
    io::Error::other(CommandError::new(
        "execution_incomplete",
        "Remote connection interrupted or timed out before reply. Write outcome is unknown. Do not retry blindly. Query orders, fills, positions, strategy or risk status first.",
    ))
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
    Snapshot,
    #[default]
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
    about = "Start or attach to a singleton local daemon (and enter the interactive REPL on a TTY)"
)]
pub struct StartArgs {
    #[command(flatten)]
    pub routing: Routing,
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

    /// Disable public market data and exchange execution.
    #[arg(long)]
    pub offline: bool,

    /// In-flight WebSocket action POSTs for live or testnet execution (1..=96).
    #[arg(long, conflicts_with = "offline", value_parser = clap::value_parser!(u16).range(1..=96))]
    pub ws_action_inflight: Option<u16>,
    /// Comma-separated builder DEXes, or default for the default DEX only (VELO_PERP_DEXES).
    #[arg(long, conflicts_with = "offline")]
    pub perp_dexes: Option<String>,

    /// Maximum order submission rate as `<limit>/<HH:MM:SS>`.
    #[arg(long)]
    pub max_order_submit_rate: Option<String>,

    /// Maximum order modification rate as `<limit>/<HH:MM:SS>`.
    #[arg(long)]
    pub max_order_modify_rate: Option<String>,

    /// Order book feed for a new daemon (default `l2`, or `l2Book` snapshots).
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
#[command(name = "velo stop", about = "Gracefully stop the selected daemon")]
pub struct StopArgs {
    #[command(flatten)]
    pub routing: Routing,
    #[arg(long, default_value_t)]
    pub environment: Environment,
}

#[derive(Clone, Debug, Eq, PartialEq, Parser)]
#[command(name = "velo status", about = "Show status of the selected daemon")]
pub struct StatusArgs {
    #[command(flatten)]
    pub routing: Routing,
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
        if matches!(arg, "--environment" | "--target" | "--profile") {
            index += 2;
        } else if arg.starts_with("--environment=")
            || arg.starts_with("--target=")
            || arg.starts_with("--profile=")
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
            "Pass --instrument after `velo start`".to_owned()
        } else {
            format!("--instrument cannot be used with `velo {first}`")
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

fn requested_dexes(spec: &StartArgs) -> io::Result<Option<Vec<String>>> {
    let enabled = matches!(
        spec.environment,
        Environment::Testnet | Environment::Mainnet
    ) && !spec.offline;
    velo_command::dex_scope::resolve_perp_dex_scope(spec.perp_dexes.as_deref(), enabled)
        .map(|scope| scope.declared().map(<[_]>::to_vec))
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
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
    requested_dexes(args)?;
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
    if let Some(list) = &spec.perp_dexes {
        args.extend(["--perp-dexes".to_owned(), list.clone()]);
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
        routing: Routing::default(),
        environment,
        detach: true,
        live: false,
        instrument: None,
        offline: false,
        perp_dexes: None,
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

async fn read_daemon_info(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> io::Result<DaemonInfo> {
    let req = IpcRequest::Control(ControlRequest::DaemonInfo);
    write_frame(stream, &req).await.map_err(frame_to_io)?;
    match read_frame::<_, Reply>(stream).await.map_err(frame_to_io)? {
        Some(Reply::DaemonInfo { info }) => Ok(info),
        None => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "daemon closed the connection before sending DaemonInfo",
        )),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid DaemonInfo reply",
        )),
    }
}

pub(crate) const fn daemon_name(environment: Environment) -> &'static str {
    match environment {
        Environment::Backtest => "velot",
        Environment::Paper | Environment::Testnet | Environment::Mainnet => "velod",
    }
}

fn mismatch(environment: Environment, info: &DaemonInfo) -> io::Error {
    io::Error::other(CommandError::new(
        "daemon_version_mismatch",
        format!(
            "Expected {} ({environment}), CLI IPC schema {IPC_SCHEMA_VERSION}. Incompatible daemon {:?} (version {}, IPC schema {}, engine parity {}). Run 'velo stop --environment {environment}' and restart it with the matching version.",
            daemon_name(environment),
            info.daemon_kind,
            if info.daemon_version.trim().is_empty() {
                "unknown"
            } else {
                &info.daemon_version
            },
            info.ipc_schema_version,
            info.engine_parity_version,
        ),
    ))
}

fn check_velod_handshake(expected_env: Environment, info: &DaemonInfo) -> io::Result<()> {
    if info.daemon_kind != DaemonKind::Velod
        || info.environment != expected_env
        || info.ipc_schema_version != IPC_SCHEMA_VERSION
        || info.daemon_version.trim().is_empty()
    {
        return Err(mismatch(expected_env, info));
    }
    Ok(())
}

fn check_velot_handshake(info: &DaemonInfo) -> io::Result<()> {
    if info.daemon_kind != DaemonKind::Velot
        || info.ipc_schema_version != IPC_SCHEMA_VERSION
        || info.daemon_version.trim().is_empty()
        || info.engine_parity_version != ENGINE_PARITY_VERSION
        || info.sdk_sha256 != *velo_command::sdk_assets::SDK_SHA256
    {
        return Err(mismatch(Environment::Backtest, info));
    }
    if info.environment != Environment::Backtest
        || info.execute_enabled
        || info.server_instance_id.as_deref().is_none_or(str::is_empty)
        || !info
            .capabilities
            .iter()
            .any(|c| c == velo_command::jobs::CAPABILITY)
    {
        return Err(io::Error::other("Incompatible backtest daemon"));
    }
    Ok(())
}

pub(super) async fn handshake(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    environment: Environment,
) -> io::Result<DaemonInfo> {
    let info = timeout(CONTROL_TIMEOUT, read_daemon_info(stream))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Daemon handshake timed out"))??;
    if environment == Environment::Backtest {
        check_velot_handshake(&info)?;
    } else {
        check_velod_handshake(environment, &info)?;
    }
    Ok(info)
}

async fn query_daemon_info(
    endpoint: &Endpoint,
    deadline: Instant,
) -> io::Result<Option<DaemonInfo>> {
    timeout_at(deadline, async {
        // velod binds before initial reconciliation. On Windows the first client
        // can occupy the only pipe instance until velod starts accepting.
        let mut stream = loop {
            if !endpoint_in_use(endpoint).await? {
                return Ok(None);
            }
            if let Ok(result) = timeout(PROBE_CONNECT_TIMEOUT, connect(endpoint)).await {
                break result?;
            }
        };
        // Keep the original connection while the node becomes ready.
        read_daemon_info(&mut stream).await.map(Some)
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Daemon probe timed out"))?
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
    let deadline = Instant::now() + DAEMON_READY_TIMEOUT;
    let probe = || async {
        let info = query_daemon_info(&endpoint, deadline).await?;
        if let Some(info) = &info {
            if spec.environment != Environment::Backtest {
                check_velod_handshake(spec.environment, info)?;
                if strict {
                    check_daemon_compatibility(spec, info)?;
                }
            }
            #[cfg(test)]
            #[cfg(windows)]
            tests::contention::Step::Probed.pause();
        }
        Ok::<_, io::Error>(info)
    };
    let data_dir = std::path::absolute(velo_data_dir()?)?;
    let namespace = current_ipc_namespace()?;
    start_under_lock(
        spec,
        &data_dir,
        namespace.as_deref(),
        &endpoint,
        deadline,
        probe,
    )
    .await
}

pub(super) fn peer_closed(err: &io::Error) -> bool {
    #[cfg(windows)]
    if let Some(code) = err.raw_os_error() {
        use windows_sys::Win32::Foundation::{ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED};
        if matches!(code as u32, ERROR_NO_DATA | ERROR_PIPE_NOT_CONNECTED) {
            return true;
        }
    }
    is_reconnectable(err) || err.kind() == io::ErrorKind::NotConnected
}

fn transient_probe(err: &io::Error) -> bool {
    peer_closed(err)
        || matches!(
            err.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
        )
}

// The log/rotation lock is local to VELO_DATA_DIR. Clients with a different
// data directory can still reach the same IPC service, so also serialize on
// its transport identity. Both guards own handles, not thread-affine mutexes.
#[cfg(windows)]
type EndpointLock = velo_command::ipc::LocalListener;
#[cfg(unix)]
type EndpointLock = File;
type LaunchLocks = (File, EndpointLock);

enum EndpointAttempt {
    Acquired(EndpointLock),
    Retry(Option<io::Error>),
}

#[cfg(windows)]
async fn try_endpoint_lock(endpoint: &Endpoint) -> io::Result<EndpointAttempt> {
    // Reserve only the first instance of a sibling pipe. LocalListener uses
    // the same user SID and AppContainer prefix as the service, even across
    // logon sessions. No client ever needs to connect to the reservation.
    let key = Endpoint::from_raw_name(format!("launch-{}", endpoint.name()))?;
    resolve_pipe_bind(EndpointLock::bind(&key), endpoint_in_use(&key)).await
}

#[cfg(windows)]
async fn resolve_pipe_bind(
    bound: io::Result<EndpointLock>,
    in_use: impl Future<Output = io::Result<bool>>,
) -> io::Result<EndpointAttempt> {
    use windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED;
    match bound {
        Ok(lock) => Ok(EndpointAttempt::Acquired(lock)),
        // FILE_FLAG_FIRST_PIPE_INSTANCE reports ERROR_ACCESS_DENIED on
        // contention. Any number of successive owners can release between
        // bind and lookup. Only the outer launch loop may retry or time out.
        Err(e) if e.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) => {
            #[cfg(test)]
            tests::contention::Step::Denied.pause();
            if in_use.await? {
                Ok(EndpointAttempt::Retry(None))
            } else {
                #[cfg(test)]
                tests::contention::Step::Vacant.pause();
                Ok(EndpointAttempt::Retry(Some(e)))
            }
        }
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
async fn try_endpoint_lock(endpoint: &Endpoint) -> io::Result<EndpointAttempt> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt};
    // Mirror ipc/unix.rs::socket_path. Lock a sibling inode so aliases of
    // XDG_RUNTIME_DIR reach the same lock. Never unlink it on release.
    let runtime = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    // SAFETY: geteuid takes no arguments and returns this process's effective UID.
    let uid = unsafe { libc::geteuid() };
    let dir = runtime.join(format!("velo-ipc-{uid}"));
    if let Err(e) = std::fs::DirBuilder::new().mode(0o700).create(&dir)
        && e.kind() != io::ErrorKind::AlreadyExists
    {
        return Err(e);
    }
    let meta = dir.symlink_metadata()?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Invalid private IPC runtime directory",
        ));
    }
    let file = velo_command::data_dir::open_private_read_write(
        &dir.join(format!("{}.launch", endpoint.name())),
    )?;
    match file.try_lock() {
        Ok(()) => Ok(EndpointAttempt::Acquired(file)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(EndpointAttempt::Retry(None)),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    }
}

fn check_idle(info: &DaemonInfo) -> io::Result<()> {
    let count = info.active_jobs.unwrap_or(0);
    if count > 0 {
        return Err(io::Error::other(CommandError::new(
            "daemon_version_mismatch",
            format!(
                "velot is busy with {count} active jobs. Retry after completion for automatic upgrade, or run 'velo stop --environment backtest'."
            ),
        )));
    }
    Ok(())
}

// Both launch locks remain held. Recheck identity and activity on the same
// control pipe as Shutdown so a replacement process is never signalled.
async fn retire_incompatible(
    endpoint: &Endpoint,
    info: &DaemonInfo,
    deadline: Instant,
    err: io::Error,
) -> io::Result<()> {
    check_idle(info)?;
    if info.environment != Environment::Backtest
        || info.execute_enabled
        || !resolve_velot_binary().is_ok_and(|p| p.is_file())
    {
        return Err(err);
    }
    let deadline = deadline.min(Instant::now() + DAEMON_STOP_TIMEOUT);
    timeout_at(deadline, async {
        let mut stream = connect(endpoint).await?;
        let current = read_daemon_info(&mut stream).await?;
        check_idle(&current)?;
        if current != *info {
            return Err(err);
        }
        shutdown(endpoint, stream, Environment::Backtest, deadline).await
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "Timed out waiting for velot (backtest) upgrade",
        )
    })?
}

async fn start_under_lock(
    spec: &StartArgs,
    data_dir: &Path,
    namespace: Option<&str>,
    endpoint: &Endpoint,
    deadline: Instant,
    probe: impl AsyncFn() -> io::Result<Option<DaemonInfo>>,
) -> io::Result<DaemonInfo> {
    let mut backoff = INITIAL_BACKOFF;
    let mut unresolved = None;
    let lock = loop {
        if Instant::now() >= deadline {
            let mut message = format!(
                "Timed out waiting for {} ({}) launch lock",
                daemon_name(spec.environment),
                spec.environment
            );
            if let Some(err) = unresolved {
                message.push_str(&format!(
                    " (endpoint pipe bind failed: {err}, no instance at recheck)"
                ));
            }
            return Err(io::Error::new(io::ErrorKind::TimedOut, message));
        }
        // A bound endpoint can still belong to a cancelable launch. Neither
        // an attach nor a spawn may use a probe made outside the lock.
        if let Some(log_lock) =
            try_acquire_daemon_launch_lock_in(data_dir, spec.environment, namespace)?
        {
            match try_endpoint_lock(endpoint).await? {
                EndpointAttempt::Retry(reason) => unresolved = reason,
                EndpointAttempt::Acquired(endpoint_lock) => match probe().await {
                    Ok(Some(info)) => {
                        if spec.environment == Environment::Backtest
                            && let Err(err) = check_velot_handshake(&info)
                        {
                            retire_incompatible(endpoint, &info, deadline, err).await?;
                            break (log_lock, endpoint_lock);
                        }
                        return Ok(info);
                    }
                    Ok(None) => break (log_lock, endpoint_lock),
                    Err(e) if transient_probe(&e) => unresolved = None,
                    Err(e) => return Err(e),
                },
            }
        }
        sleep_until(deadline.min(Instant::now() + backoff)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    };

    if Instant::now() >= deadline {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "Daemon startup deadline elapsed",
        ));
    }
    let (mut child, log_path, log_start_offset) = spawn_detached_velod(spec, data_dir, namespace)?;
    wait_for_startup(
        PendingChild::new(&mut child, lock),
        spec.environment,
        &log_path,
        log_start_offset,
        deadline,
        probe,
    )
    .await
}

// Dropping the startup future (e.g. Ctrl-C in the caller's select!) must
// reap the child before releasing the launch lock. Never signal a probe PID.
struct PendingChild<'a> {
    child: &'a mut Child,
    handed_off: bool,
    // Fields drop after Drop::drop, including when the outer select cancels.
    _launch_locks: LaunchLocks,
}

impl<'a> PendingChild<'a> {
    fn new(child: &'a mut Child, locks: LaunchLocks) -> Self {
        Self {
            child,
            handed_off: false,
            _launch_locks: locks,
        }
    }
}

impl Drop for PendingChild<'_> {
    fn drop(&mut self) {
        if !self.handed_off {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

async fn wait_for_startup(
    mut pending: PendingChild<'_>,
    environment: Environment,
    log_path: &Path,
    log_start_offset: u64,
    deadline: Instant,
    probe: impl AsyncFn() -> io::Result<Option<DaemonInfo>>,
) -> io::Result<DaemonInfo> {
    let name = daemon_name(environment);
    let mut backoff = INITIAL_BACKOFF;
    loop {
        match probe().await {
            Ok(Some(info)) => {
                if environment == Environment::Backtest {
                    check_velot_handshake(&info)?;
                }
                pending.handed_off = info.pid == pending.child.id();
                return Ok(info);
            }
            // A failed startup can close the pipe before the child exits.
            // Preserve its exit status, log tail and startup timeout cleanup.
            Ok(None) => {}
            Err(e) if transient_probe(&e) || e.kind() == io::ErrorKind::TimedOut => {}
            Err(e) => return Err(e),
        }
        if let Some(status) = pending.child.try_wait()? {
            let tail = read_log_tail(log_path, log_start_offset);
            let detail = if tail.is_empty() {
                format!("{name} ({environment}) exited early with {status}")
            } else {
                format!("{name} ({environment}) exited early with {status}:\n{tail}")
            };
            return Err(io::Error::other(detail));
        }
        if Instant::now() >= deadline {
            drop(pending);
            let tail = read_log_tail(log_path, log_start_offset);
            let detail = if tail.is_empty() {
                format!(
                    "Timed out waiting for {name} ({}) startup after {}s",
                    environment,
                    DAEMON_READY_TIMEOUT.as_secs()
                )
            } else {
                format!(
                    "Timed out waiting for {name} ({}) startup after {}s:\n{tail}",
                    environment,
                    DAEMON_READY_TIMEOUT.as_secs()
                )
            };
            return Err(io::Error::new(io::ErrorKind::TimedOut, detail));
        }
        sleep_until(deadline.min(Instant::now() + backoff)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

fn check_daemon_compatibility(spec: &StartArgs, info: &DaemonInfo) -> io::Result<()> {
    if let Some(names) = requested_dexes(spec)?
        && info.perp_dexes.as_ref() != Some(&names)
    {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "Different --perp-dexes scope. Restart velod with the requested scope.",
        ));
    }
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
    if let Some(feed) = spec.book_feed
        && info.book_feed != feed.as_str()
    {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "velod ({}) is using --book-feed {} (pid={}). Restart it to use --book-feed {}.",
                spec.environment,
                info.book_feed,
                info.pid,
                feed.as_str()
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

pub async fn start(spec: &StartArgs, route: &ResolvedRoute) -> io::Result<DaemonInfo> {
    match route {
        ResolvedRoute::Local => ensure_daemon_started(spec).await,
        ResolvedRoute::Remote(config) => {
            let mut stream = config.connect(spec.environment, true).await?;
            let info = handshake(&mut stream, spec.environment).await?;
            check_daemon_compatibility(spec, &info)?;
            Ok(info)
        }
    }
}

// Status can inspect an old daemon. Never wake a stopped instance just to inspect or stop it.
async fn remote_probe(
    config: &RemoteClientConfig,
    env: Environment,
) -> io::Result<Option<(FrameTransport, DaemonInfo)>> {
    let stream = match config.connect(env, false).await {
        Err(e)
            if e.get_ref()
                .and_then(|v| v.downcast_ref::<CommandError>())
                .is_some_and(|e| e.code == "daemon_not_running") =>
        {
            return Ok(None);
        }
        result => result?,
    };
    let mut stream = FrameTransport::Remote(Box::new(stream));
    let info = timeout(CONTROL_TIMEOUT, read_daemon_info(&mut stream)).await??;
    Ok(Some((stream, info)))
}

async fn remote_stop(config: &RemoteClientConfig, env: Environment) -> io::Result<bool> {
    let Some((mut stream, info)) = remote_probe(config, env).await? else {
        return Ok(false);
    };
    if info.environment != env || info.daemon_kind != DaemonKind::Velod {
        return Err(mismatch(env, &info));
    }
    match SessionClient::exchange_frame(
        &mut stream,
        &IpcRequest::Control(ControlRequest::Shutdown),
        DAEMON_STOP_TIMEOUT,
    )
    .await
    {
        Ok(Reply::ShutdownAck) => Ok(true),
        Ok(Reply::CommandError { error }) => Err(io::Error::other(error)),
        _ => Err(incomplete()),
    }
}

pub async fn run_stop(args: StopArgs, out: &Output) -> io::Result<()> {
    let environment = args.environment;
    let name = daemon_name(environment);
    let was_running = match args
        .routing
        .resolve(environment)
        .map_err(io::Error::other)?
    {
        ResolvedRoute::Local => stop(args).await?,
        ResolvedRoute::Remote(config) => remote_stop(&config, environment).await?,
    };
    if out.json {
        out.success(serde_json::json!({"environment": environment, "running": false, "was_running": was_running, "stopped": true}))
    } else if was_running {
        writeln!(io::stdout().lock(), "velo: stopped {name} ({environment})")
    } else {
        writeln!(
            io::stdout().lock(),
            "velo: {name} ({environment}) is not running"
        )
    }
}

async fn stop(args: StopArgs) -> io::Result<bool> {
    let endpoint = Endpoint::for_environment(args.environment)?;
    if !endpoint_in_use(&endpoint).await? {
        return Ok(false);
    }
    let stream = timeout(CONTROL_TIMEOUT, connect(&endpoint))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC connect timed out"))??;
    shutdown(
        &endpoint,
        stream,
        args.environment,
        Instant::now() + DAEMON_STOP_TIMEOUT,
    )
    .await?;
    Ok(true)
}

async fn shutdown(
    endpoint: &Endpoint,
    mut stream: LocalClient,
    environment: Environment,
    deadline: Instant,
) -> io::Result<()> {
    timeout(
        CONTROL_TIMEOUT,
        write_frame(&mut stream, &IpcRequest::Control(ControlRequest::Shutdown)),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "IPC shutdown write timed out"))?
    .map_err(frame_to_io)?;
    if let Ok(Ok(Some(Reply::CommandError { error }))) =
        timeout(CONTROL_TIMEOUT, read_frame::<_, Reply>(&mut stream)).await
    {
        return Err(io::Error::other(error));
    }
    drop(stream);

    let mut backoff = INITIAL_BACKOFF;
    while endpoint_in_use(endpoint).await? {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "Timed out waiting for {} ({environment}) to stop",
                    daemon_name(environment)
                ),
            ));
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
    Ok(())
}

pub fn show_info(info: &DaemonInfo, out: &Output) -> io::Result<()> {
    if out.json {
        let mut data = serde_json::to_value(info)?;
        data["running"] = true.into();
        data["mode"] = if info.offline || info.environment == Environment::Backtest {
            "offline".into()
        } else {
            serde_json::to_value(info.execution_mode())?
        };
        out.success(data)
    } else {
        output::write_daemon_status(&mut io::stdout().lock(), info)
    }
}

pub async fn run_status(args: StatusArgs, out: &Output) -> io::Result<()> {
    let info = match args
        .routing
        .resolve(args.environment)
        .map_err(io::Error::other)?
    {
        ResolvedRoute::Local => {
            let endpoint = Endpoint::for_environment(args.environment)?;
            query_daemon_info(&endpoint, Instant::now() + CONTROL_TIMEOUT).await?
        }
        ResolvedRoute::Remote(config) => remote_probe(&config, args.environment)
            .await?
            .map(|(_, info)| info),
    };
    match info {
        Some(info) => show_info(&info, out),
        None if out.json => {
            out.success(serde_json::json!({ "running": false, "environment": args.environment }))
        }
        None => writeln!(
            io::stdout().lock(),
            "velo: {} ({}) is not running",
            daemon_name(args.environment),
            args.environment
        ),
    }
}

// Both the historical service and the disposable test runner must start
// without credentials from the calling shell.
pub(crate) fn isolate_velot(command: &mut ProcessCommand) {
    command.env_clear();
    for name in [
        "SystemRoot",
        "SystemDrive",
        "WINDIR",
        "TEMP",
        "TMP",
        "TMPDIR",
        "XDG_RUNTIME_DIR",
        "USERPROFILE",
        "HOME",
        "LOCALAPPDATA",
    ] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
}

fn spawn_detached_velod(
    spec: &StartArgs,
    data_dir: &Path,
    namespace: Option<&str>,
) -> io::Result<(Child, PathBuf, u64)> {
    let binary = if spec.environment == Environment::Backtest {
        std::path::absolute(resolve_velot_binary()?)?
    } else {
        resolve_velod_binary()?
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

    let mut command = ProcessCommand::new(&binary);
    if spec.environment == Environment::Backtest {
        isolate_velot(&mut command);
        command
            .current_dir(data_dir)
            .args(["serve", "--idle-timeout-secs", "300"]);
    } else {
        command
            .args(build_velod_args(spec))
            .env_remove("VELO_CLOUD_TOKEN")
            .env_remove("VELO_CLOUD_ENDPOINT")
            .env_remove("VELO_REMOTE_CA_CERT");
    }
    command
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
            format!("failed to spawn {}: {error}", binary.display()),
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

pub(crate) fn resolve_velod_binary() -> io::Result<PathBuf> {
    if let Some(override_bin) = std::env::var_os("VELO_DAEMON_BIN").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(override_bin));
    }
    sibling_binary("velod")
}

pub(crate) fn resolve_velot_binary() -> io::Result<PathBuf> {
    if let Some(path) = std::env::var_os("VELO_VELOT_BIN").filter(|v| !v.is_empty()) {
        return Ok(path.into());
    }
    if let Some(path) = std::env::var_os("VELO_DAEMON_BIN").filter(|v| !v.is_empty()) {
        let path = PathBuf::from(path);
        if path.file_name().is_some_and(|name| {
            name.eq_ignore_ascii_case("velod") || name.eq_ignore_ascii_case("velod.exe")
        }) {
            return Ok(path.with_file_name(format!("velot{}", std::env::consts::EXE_SUFFIX)));
        }
        return Ok(path);
    }
    sibling_binary("velot")
}

fn sibling_binary(name: &str) -> io::Result<PathBuf> {
    let current = std::env::current_exe()?;
    let dir = current.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "could not determine directory containing the velo binary",
        )
    })?;
    let candidate = dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
    if candidate.is_file() {
        return Ok(candidate);
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!(
            "could not find sibling {name} binary at {}{}",
            candidate.display(),
            if name == "velot" {
                " (place velot next to velo or set VELO_VELOT_BIN)"
            } else {
                ""
            }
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

    async fn endpoint_lock(endpoint: &Endpoint) -> Option<EndpointLock> {
        match try_endpoint_lock(endpoint).await.unwrap() {
            EndpointAttempt::Acquired(lock) => Some(lock),
            EndpointAttempt::Retry(_) => None,
        }
    }

    async fn finish_backtest(endpoint: &Endpoint, info: &DaemonInfo) {
        use velo_command::jobs::{JobEvent, JobRequest, StreamKind};
        let cwd = velo_data_dir().unwrap();
        velo_command::test_project::write_test_strategy_project(
            cwd.join("test"),
            "export default { on_quote() {} }",
        )
        .unwrap();
        let request = JobRequest {
            bundles: vec![velo_command::test_project::bundle(cwd.join("test"))],
            server_instance_id: info.server_instance_id.clone().unwrap(),
            session_id: format!("handoff-{}", std::process::id()),
            request_id: 7,
            cwd,
            args: [
                "run",
                "--strategy",
                "test",
                "--json",
                "--parquet",
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../crates/velo-backtest/tests/fixtures/opt_l2.parquet"
                ),
                "--funding-catalog",
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../crates/velo-backtest/tests/fixtures/short-funding"
                ),
                "--from",
                "1704083260000",
                "--to",
                "1704083267000",
            ]
            .into_iter()
            .map(String::from)
            .collect(),
        };
        let mut peer = connect(endpoint).await.unwrap();
        write_frame(&mut peer, &IpcRequest::Backtest(request))
            .await
            .unwrap();
        assert!(matches!(
            read_frame(&mut peer).await.unwrap(),
            Some(JobEvent::BacktestAccepted { job_id: 7 })
        ));
        eprintln!("BacktestAccepted(7) by {}", info.pid);
        let mut report = Vec::new();
        loop {
            match read_frame(&mut peer).await.unwrap() {
                Some(JobEvent::Heartbeat | JobEvent::End { .. }) => {}
                Some(JobEvent::Chunk {
                    kind: StreamKind::Report,
                    data,
                    ..
                }) => report.extend(data),
                Some(JobEvent::Finished {
                    job_id: 7,
                    code: 0,
                    error: None,
                }) => break,
                event => panic!("missing Finished(0): {event:?}"),
            }
        }
        let value: serde_json::Value = serde_json::from_slice(&report).unwrap();
        assert_eq!(value["summary"]["frames"], 7);
        eprintln!("Finished(0), seven frames");
    }

    // Keep the environment and IPC namespace out of the shared test process.
    fn run_launch_cases(test: &str, variable: &str, cases: &[&str]) {
        let exe = std::env::current_exe().unwrap();
        let daemon = exe
            .ancestors()
            .find(|dir| {
                matches!(
                    dir.file_name().and_then(|s| s.to_str()),
                    Some("debug" | "release")
                )
            })
            .unwrap()
            .join(format!("velot{}", std::env::consts::EXE_SUFFIX));
        assert!(daemon.is_file(), "build velot before testing CLI jobs");
        let mut failures = Vec::new();
        for case in cases {
            let dir = tempfile::tempdir().unwrap();
            let status = ProcessCommand::new(&exe)
                .args(["--exact", test, "--nocapture"])
                .env(variable, case)
                .env("VELO_DATA_DIR", dir.path())
                .env(
                    "VELO_IPC_NAMESPACE",
                    format!("handoff-{case}-{}", std::process::id()),
                )
                .env("VELO_VELOT_BIN", &daemon)
                .stdout(Stdio::null())
                .status()
                .unwrap();
            if !status.success() {
                failures.push(case);
            }
        }
        assert!(failures.is_empty(), "{failures:?}");
    }

    #[cfg(windows)]
    pub(super) mod contention {
        use super::*;
        use std::cell::Cell;
        use std::rc::Rc;

        pub(in super::super) enum Step {
            Probed,
            Denied,
            Vacant,
        }

        tokio::task_local! {
            static BARRIER: Box<dyn Fn(Step)>;
        }

        impl Step {
            // Schedule only the scoped caller. Bind, WaitNamedPipe and the
            // compatibility probe always run against the real private pipes.
            pub(in super::super) fn pause(self) {
                let _ = BARRIER.try_with(|pause| pause(self));
            }
        }

        const TEST: &str = "daemon::tests::contention::alternating_owners_release_before_lookup";
        const CASE: &str = "VELO_TEST_CONTENTION_CASE";
        const OWNER: &str = "VELO_TEST_CONTENTION_OWNER";

        async fn attach(explicit: bool) -> io::Result<DaemonInfo> {
            if explicit {
                ensure_daemon_started(&auto_start_spec(Environment::Backtest)).await
            } else {
                ensure_daemon_running(Environment::Backtest).await
            }
        }

        fn start_owner(name: &str, expected: &DaemonInfo) -> Child {
            let dir = velo_data_dir().unwrap().join(name);
            std::fs::create_dir(&dir).unwrap();
            let mut child = ProcessCommand::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--nocapture"])
                .env(OWNER, name)
                .env("VELO_DATA_DIR", &dir)
                .env(
                    "VELO_TEST_INSTANCE",
                    expected.server_instance_id.as_ref().unwrap(),
                )
                .env("VELO_TEST_PID", expected.pid.to_string())
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()
                .unwrap();
            let deadline = Instant::now() + CONTROL_TIMEOUT;
            while !dir.join("held").exists() {
                assert!(Instant::now() < deadline && child.try_wait().unwrap().is_none());
                std::thread::sleep(Duration::from_millis(5));
            }
            child
        }

        #[tokio::test]
        async fn alternating_owners_release_before_lookup() {
            let Ok(case) = std::env::var(CASE) else {
                run_launch_cases(TEST, CASE, &["race-auto", "race-explicit"]);
                return;
            };
            let environment = Environment::Backtest;
            let endpoint = Endpoint::for_environment(environment).unwrap();
            if let Ok(owner) = std::env::var(OWNER) {
                let hold = |step| {
                    if matches!(step, Step::Probed) {
                        std::fs::write(velo_data_dir().unwrap().join("held"), b"").unwrap();
                        std::io::stdin().read_exact(&mut [0]).unwrap();
                    }
                };
                let info = BARRIER
                    .scope(Box::new(hold), attach(owner == "C"))
                    .await
                    .unwrap();
                assert_eq!(
                    info.pid.to_string(),
                    std::env::var("VELO_TEST_PID").unwrap()
                );
                assert_eq!(
                    info.server_instance_id,
                    std::env::var("VELO_TEST_INSTANCE").ok()
                );
                eprintln!(
                    "{case}: {owner} released locks, pid={} {:?}",
                    info.pid, info.server_instance_id
                );
                if owner == "A" {
                    timeout(CONTROL_TIMEOUT, finish_backtest(&endpoint, &info))
                        .await
                        .unwrap();
                }
                return;
            }

            let service = attach(false).await.unwrap();
            eprintln!(
                "{case}: B pid={} namespace={:?}",
                std::process::id(),
                current_ipc_namespace().unwrap()
            );
            let owner = Cell::new(Some(start_owner("A", &service)));
            let misses = Rc::new(Cell::new(0));
            let count = misses.clone();
            let expected = service.clone();
            let schedule = move |step| match step {
                Step::Denied => {
                    let mut child = owner.take().expect("expected A or C to hold both locks");
                    eprintln!("bind denied while owner {} holds both locks", child.id());
                    child.stdin.take().unwrap().write_all(b"x").unwrap();
                    assert!(child.wait().unwrap().success());
                }
                Step::Vacant => {
                    count.set(count.get() + 1);
                    eprintln!("vacant after release #{}", count.get());
                    if count.get() == 1 {
                        owner.set(Some(start_owner("C", &expected)));
                    }
                }
                Step::Probed => assert_eq!(count.get(), 2),
            };
            let start = Instant::now();
            let result = BARRIER
                .scope(Box::new(schedule), attach(case == "race-explicit"))
                .await;
            eprintln!(
                "{case}: B after {:?}, {:?}",
                start.elapsed(),
                result.as_ref().map(|v| (v.pid, &v.server_instance_id))
            );
            // Stop the private service even if B's job assertion panics.
            let job = if let Ok(info) = &result {
                let info = info.clone();
                tokio::spawn(async move {
                    timeout(CONTROL_TIMEOUT, finish_backtest(&endpoint, &info))
                        .await
                        .unwrap();
                })
                .await
            } else {
                Ok(())
            };
            let _ = stop(StopArgs {
                environment,
                routing: Routing::default(),
            })
            .await
            .unwrap();
            assert_eq!(misses.get(), 2);
            let info = result.unwrap();
            job.unwrap();
            assert_eq!(info.pid, service.pid);
            assert_eq!(info.server_instance_id, service.server_instance_id);
        }

        #[tokio::test]
        async fn repeated_vacancies_share_the_launch_deadline() {
            let dir = tempfile::tempdir().unwrap();
            let spec = auto_start_spec(Environment::Backtest);
            let ns = format!("churn-{}", std::process::id());
            let endpoint = Endpoint::with_namespace(spec.environment, &ns).unwrap();
            let key = Endpoint::from_raw_name(format!("launch-{}", endpoint.name())).unwrap();
            let log_lock =
                try_acquire_daemon_launch_lock_in(dir.path(), spec.environment, Some(&ns))
                    .unwrap()
                    .unwrap();
            let owner = Cell::new(Some(EndpointLock::bind(&key).unwrap()));
            let misses = Rc::new(Cell::new(0));
            let count = misses.clone();
            let churn = move |step| match step {
                Step::Denied => drop(owner.take().unwrap()),
                Step::Vacant => {
                    count.set(count.get() + 1);
                    owner.set(Some(EndpointLock::bind(&key).unwrap()));
                }
                Step::Probed => unreachable!(),
            };
            let start = Instant::now();
            let budget = Duration::from_millis(650);
            let deadline = start + budget;
            let attempt = BARRIER.scope(
                Box::new(churn),
                start_under_lock(
                    &spec,
                    dir.path(),
                    Some(&ns),
                    &endpoint,
                    deadline,
                    async || panic!("cannot probe without both locks"),
                ),
            );
            tokio::pin!(attempt);
            assert!(
                timeout(Duration::from_millis(100), &mut attempt)
                    .await
                    .is_err()
            );
            assert_eq!(misses.get(), 0);
            drop(log_lock);
            let err = timeout_at(deadline + Duration::from_secs(1), attempt)
                .await
                .unwrap()
                .unwrap_err();
            eprintln!("{} vacancies in {:?}: {err}", misses.get(), start.elapsed());
            assert_eq!(err.kind(), io::ErrorKind::TimedOut);
            assert!(Instant::now() >= deadline);
            let max_attempts = 3 + (budget.as_millis() / MAX_BACKOFF.as_millis()) as usize;
            assert!(
                (3..=max_attempts).contains(&misses.get()),
                "expected backoff"
            );
            assert!(err.to_string().contains("no instance at recheck"));
            assert!(
                err.to_string()
                    .contains(&io::Error::from_raw_os_error(5).to_string())
            );
        }

        #[tokio::test]
        async fn access_denied_opening_the_log_lock_is_fatal() {
            use velo_command::data_dir::daemon_lock_path_in;
            let dir = tempfile::tempdir().unwrap();
            let spec = auto_start_spec(Environment::Backtest);
            let ns = format!("denied-{}", std::process::id());
            let endpoint = Endpoint::with_namespace(spec.environment, &ns).unwrap();
            let path = daemon_lock_path_in(dir.path(), spec.environment, Some(&ns)).unwrap();
            velo_command::data_dir::ensure_private_file(&path).unwrap();
            let original = path.metadata().unwrap().permissions();
            let mut read_only = original.clone();
            read_only.set_readonly(true);
            std::fs::set_permissions(&path, read_only).unwrap();
            let result = start_under_lock(
                &spec,
                dir.path(),
                Some(&ns),
                &endpoint,
                Instant::now() + CONTROL_TIMEOUT,
                async || panic!("no probe on a log lock error"),
            )
            .await;
            std::fs::set_permissions(&path, original).unwrap();
            let err = result.unwrap_err();
            eprintln!("read-only log lock: {err:?}");
            assert_eq!(err.raw_os_error(), Some(5));
        }

        #[tokio::test]
        async fn only_first_instance_access_denied_may_be_contention() {
            use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER};
            let access_denied = ERROR_ACCESS_DENIED as i32;
            let invalid_parameter = ERROR_INVALID_PARAMETER as i32;
            for err in [
                io::Error::new(io::ErrorKind::PermissionDenied, "explicit permission error"),
                io::Error::from_raw_os_error(invalid_parameter),
            ] {
                let expected = err.to_string();
                let err = resolve_pipe_bind(Err(err), async { panic!("unexpected lookup") })
                    .await
                    .err()
                    .unwrap();
                assert_eq!(err.to_string(), expected);
            }
            for code in [access_denied, invalid_parameter] {
                let err =
                    resolve_pipe_bind(Err(io::Error::from_raw_os_error(access_denied)), async {
                        Err(io::Error::from_raw_os_error(code))
                    })
                    .await
                    .err()
                    .unwrap();
                assert_eq!(err.raw_os_error(), Some(code));
            }
        }
    }

    #[tokio::test]
    async fn backtest_clients_wait_for_launch_handoff() {
        const CASE: &str = "VELO_TEST_HANDOFF_CASE";
        const PEER: &str = "VELO_TEST_HANDOFF_PEER";
        const TEST: &str = "daemon::tests::backtest_clients_wait_for_launch_handoff";
        let Some(case) = std::env::var_os(CASE) else {
            run_launch_cases(
                TEST,
                CASE,
                &[
                    "before-cancel",
                    "after-cancel",
                    "before-ready",
                    "after-ready",
                    "auto-cancel",
                    "explicit-cancel",
                    "auto-ready",
                    "explicit-ready",
                ],
            );
            return;
        };
        let case = case.to_str().unwrap();
        let environment = Environment::Backtest;
        let spec = auto_start_spec(environment);
        let endpoint = Endpoint::for_environment(environment).unwrap();
        let dir = velo_data_dir().unwrap();
        let ns = current_ipc_namespace().unwrap().unwrap();
        let deadline = Instant::now() + DAEMON_READY_TIMEOUT;
        if std::env::var_os(PEER).is_some() {
            assert!(endpoint_lock(&endpoint).await.is_none());
            let start = async {
                if case.starts_with("auto") {
                    ensure_daemon_running(environment).await
                } else {
                    ensure_daemon_started(&spec).await
                }
            };
            tokio::pin!(start);
            assert!(
                timeout(Duration::from_millis(350), &mut start)
                    .await
                    .is_err(),
                "B returned before handoff"
            );
            std::fs::write(dir.join("blocked"), b"").unwrap();
            let info = start.await.unwrap();
            eprintln!(
                "{case}: peer {} got {} {:?}",
                std::process::id(),
                info.pid,
                info.server_instance_id
            );
            std::fs::write(dir.join("ready"), serde_json::to_vec(&info).unwrap()).unwrap();
            timeout(CONTROL_TIMEOUT, finish_backtest(&endpoint, &info))
                .await
                .unwrap();
            return;
        }
        let launch = tokio::sync::Notify::new();
        let handoff = tokio::sync::Notify::new();
        let first = std::cell::Cell::new(true);
        let mut a = Box::pin(start_under_lock(
            &spec,
            &dir,
            Some(&ns),
            &endpoint,
            deadline,
            async || {
                if first.replace(false) {
                    launch.notified().await;
                } else {
                    handoff.notified().await;
                }
                query_daemon_info(&endpoint, deadline).await
            },
        ));
        // Pause A with the real lock held, first before spawning and then
        // before accepting the probe that would hand off its own child.
        tokio::select! {
            biased;
            result = &mut a => panic!("unexpected A: {result:?}"),
            _ = std::future::ready(()) => {}
        }
        assert!(!first.get());
        let cancel = case.ends_with("cancel");
        let mut b = Box::pin(async {
            if cancel {
                ensure_daemon_running(environment).await
            } else {
                ensure_daemon_started(&spec).await
            }
        });
        if case.starts_with("before") {
            assert!(!endpoint_in_use(&endpoint).await.unwrap());
            assert!(timeout(Duration::from_millis(50), &mut b).await.is_err());
        }
        launch.notify_one();
        let pending = tokio::select! {
            biased;
            result = &mut a => panic!("unexpected A: {result:?}"),
            info = async {
                loop {
                    assert!(Instant::now() < deadline);
                    match query_daemon_info(&endpoint, deadline).await {
                        Ok(Some(info)) => break info,
                        Ok(None) => {}
                        Err(e) if transient_probe(&e) => {}
                        Err(e) => panic!("failed to inspect A: {e}"),
                    }
                    sleep(INITIAL_BACKOFF).await;
                }
            } => info,
        };
        eprintln!(
            "{case}: A pending pid={} instance={:?}",
            pending.pid, pending.server_instance_id
        );
        assert!(
            try_acquire_daemon_launch_lock_in(&dir, environment, Some(&ns))
                .unwrap()
                .is_none()
        );
        if case.starts_with("auto") || case.starts_with("explicit") {
            // Change just the data directory on cancel. On handoff also rule
            // out any lock derived from a process-specific home or temp path.
            let other = tempfile::tempdir().unwrap();
            let path = other.path();
            let mut command = ProcessCommand::new(std::env::current_exe().unwrap());
            if !cancel {
                for name in [
                    "HOME",
                    "USERPROFILE",
                    "LOCALAPPDATA",
                    "TEMP",
                    "TMP",
                    "TMPDIR",
                ] {
                    command.env(name, path);
                }
            }
            let mut peer = command
                .args(["--exact", TEST, "--nocapture"])
                .env(PEER, "1")
                .env("VELO_DATA_DIR", path)
                .stdout(Stdio::null())
                .spawn()
                .unwrap();
            while !path.join("blocked").exists() {
                assert!(Instant::now() < deadline && peer.try_wait().unwrap().is_none());
                sleep(Duration::from_millis(5)).await;
            }
            assert!(!path.join("ready").exists());
            if cancel {
                drop(a);
            } else {
                handoff.notify_one();
                assert_eq!(a.await.unwrap().pid, pending.pid);
            }
            let status = peer.wait().unwrap();
            let _ = stop(StopArgs {
                environment,
                routing: Routing::default(),
            })
            .await
            .unwrap();
            assert!(status.success(), "{status}");
            let info: DaemonInfo =
                serde_json::from_slice(&std::fs::read(path.join("ready")).unwrap()).unwrap();
            assert_eq!(
                info.server_instance_id == pending.server_instance_id,
                !cancel
            );
            if !cancel {
                assert_eq!(info.pid, pending.pid);
            }
            return;
        }
        assert!(
            timeout(Duration::from_millis(350), &mut b).await.is_err(),
            "B returned before handoff"
        );
        if cancel {
            drop(a);
            assert!(
                try_acquire_daemon_launch_lock_in(&dir, environment, Some(&ns))
                    .unwrap()
                    .is_some()
            );
        } else {
            handoff.notify_one();
            assert_eq!(a.await.unwrap().pid, pending.pid);
        }
        let info = b.await.unwrap();
        eprintln!(
            "{case}: B ready pid={} instance={:?}",
            info.pid, info.server_instance_id
        );
        if !cancel {
            assert_eq!(info.pid, pending.pid);
        }
        assert_eq!(
            info.server_instance_id == pending.server_instance_id,
            !cancel
        );
        let existing = ensure_daemon_running(environment).await.unwrap();
        assert_eq!(existing.pid, info.pid);
        assert_eq!(existing.server_instance_id, info.server_instance_id);
        let finished = timeout(CONTROL_TIMEOUT, finish_backtest(&endpoint, &info)).await;
        let _ = stop(StopArgs {
            environment,
            routing: Routing::default(),
        })
        .await
        .unwrap();
        finished.unwrap();
    }

    #[test]
    fn explicit_perp_scope_is_canonical_in_status_and_checked_on_attach() {
        let mut spec = auto_start_spec(Environment::Testnet);
        let mut info = paper_info(1);
        info.environment = Environment::Testnet;
        spec.perp_dexes = Some("default,xyz,abc,abc".into());
        validate_start_args(&spec).unwrap();
        assert!(
            build_velod_args(&spec)
                .windows(2)
                .any(|w| w == ["--perp-dexes", "default,xyz,abc,abc"])
        );
        assert_eq!(
            check_daemon_compatibility(&spec, &info).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        info.perp_dexes = Some(vec!["abc".into(), "xyz".into()]);
        check_daemon_compatibility(&spec, &info).unwrap();
        for (names, expected) in [
            (vec!["abc".to_owned(), "xyz".to_owned()], "default,abc,xyz"),
            (vec![], "default"),
        ] {
            info.perp_dexes = Some(names);
            let mut out = Vec::new();
            crate::output::write_daemon_status(&mut out, &info).unwrap();
            assert!(
                String::from_utf8(out)
                    .unwrap()
                    .lines()
                    .any(|s| s == format!("perp_dexes: {expected}"))
            );
        }
        spec.environment = Environment::Paper;
        assert!(validate_start_args(&spec).is_err());
        spec.environment = Environment::Backtest;
        assert!(validate_start_args(&spec).is_err());
    }

    #[test]
    fn isolated_command_drops_even_explicit_secrets() {
        let keys = [
            "PATH",
            "HYPERLIQUID_PK",
            "HYPERLIQUID_TESTNET_PK",
            "HYPERLIQUID_ACCOUNT_ADDRESS",
            "HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS",
            "VELO_DATA_TOKEN",
            "VELO_CLOUD_TOKEN",
            "VELO_BUILDER_TEST",
            "AWS_SECRET_ACCESS_KEY",
            "GITHUB_TOKEN",
            "VELO_STEP_DECISION_TRACE",
        ];
        let mut cmd = ProcessCommand::new("velot");
        for key in keys {
            cmd.env(key, "isolation-probe");
        }
        isolate_velot(&mut cmd);
        for (key, value) in cmd.get_envs() {
            assert!(value.is_none() || !keys.iter().any(|s| key.eq_ignore_ascii_case(*s)));
        }
    }

    #[test]
    fn local_handshake_requires_kind_parity_sdk_and_non_executing_instance() {
        let mut info = paper_info(7);
        info.daemon_kind = DaemonKind::Velot;
        assert!(check_velod_handshake(Environment::Paper, &info).is_err());
        info.environment = Environment::Backtest;
        info.server_instance_id = Some("self-built".into());
        info.capabilities
            .push(velo_command::jobs::CAPABILITY.into());
        info.engine_parity_version = ENGINE_PARITY_VERSION;
        info.sdk_sha256 = velo_command::sdk_assets::SDK_SHA256.clone();
        check_velot_handshake(&info).unwrap();
        for field in [
            "daemon_kind",
            "daemon_version",
            "ipc_schema_version",
            "engine_parity_version",
            "sdk_sha256",
            "server_instance_id",
            "capabilities",
        ] {
            let mut json = serde_json::to_value(&info).unwrap();
            json.as_object_mut().unwrap().remove(field);
            let broken = serde_json::from_value(json).unwrap();
            assert!(check_velot_handshake(&broken).is_err(), "{field}");
        }
        info.execute_enabled = true;
        assert!(check_velot_handshake(&info).is_err());
    }

    fn paper_info(pid: u32) -> DaemonInfo {
        serde_json::from_value(serde_json::json!({
            "daemon_version":"fixture", "ipc_schema_version":1, "pid": pid, "environment": "paper", "execute_enabled": false,
            "offline": false, "book_feed": "l2"
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn endpoint_lock_survives_thread_migration_and_releases_on_process_exit() {
        const CHILD: &str = "VELO_TEST_LOCK_OWNER";
        if let Ok(ns) = std::env::var(CHILD) {
            let endpoint = Endpoint::with_namespace(Environment::Backtest, &ns).unwrap();
            let _lock = endpoint_lock(&endpoint).await.unwrap();
            std::fs::write(velo_data_dir().unwrap().join("locked"), b"").unwrap();
            // Simulate a crash without running destructors in this private child.
            std::process::exit(0);
        }
        let dir = tempfile::tempdir().unwrap();
        let ns = format!("lock-{}", std::process::id());
        let status = ProcessCommand::new(std::env::current_exe().unwrap())
            .args(["--exact", "daemon::tests::endpoint_lock_survives_thread_migration_and_releases_on_process_exit"])
            .env(CHILD, &ns)
            .env("VELO_DATA_DIR", dir.path())
            .stdout(Stdio::null())
            .status().unwrap();
        assert!(status.success() && dir.path().join("locked").exists());
        let endpoint = Endpoint::with_namespace(Environment::Backtest, &ns).unwrap();
        let lock = endpoint_lock(&endpoint).await.unwrap();
        let other = Endpoint::with_namespace(Environment::Paper, &ns).unwrap();
        assert!(endpoint_lock(&other).await.is_some());
        let other = Endpoint::with_namespace(Environment::Backtest, &ns.to_uppercase()).unwrap();
        assert!(endpoint_lock(&other).await.is_some());
        assert!(endpoint_lock(&endpoint).await.is_none());
        std::thread::spawn(move || drop(lock)).join().unwrap();
        assert!(endpoint_lock(&endpoint).await.is_some());
    }

    #[tokio::test]
    async fn eof_while_waiting_retries_and_reacquires_launch_lock() {
        let dir = tempfile::tempdir().unwrap();
        let spec = auto_start_spec(Environment::Paper);
        let ns = format!("eof-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(spec.environment, &ns).unwrap();
        let acquire =
            || try_acquire_daemon_launch_lock_in(dir.path(), spec.environment, Some(&ns)).unwrap();
        let previous = acquire().unwrap();
        let attempts = std::cell::Cell::new(0);
        let start = start_under_lock(
            &spec,
            dir.path(),
            Some(&ns),
            &endpoint,
            Instant::now() + Duration::from_secs(2),
            async || {
                attempts.set(attempts.get() + 1);
                assert!(acquire().is_none(), "the retry must own the launch lock");
                assert!(endpoint_lock(&endpoint).await.is_none());
                match attempts.get() {
                    1 => Err(io::ErrorKind::UnexpectedEof.into()),
                    2 => Err(io::ErrorKind::ConnectionReset.into()),
                    _ => Ok(Some(paper_info(7))),
                }
            },
        );
        tokio::pin!(start);
        assert!(
            timeout(Duration::from_millis(40), &mut start)
                .await
                .is_err()
        );
        assert_eq!(attempts.get(), 0);
        drop(previous);
        let info = start.await.unwrap();
        assert_eq!(attempts.get(), 3);
        assert_eq!(info.pid, 7);
        assert!(acquire().is_some());
    }

    #[tokio::test]
    async fn repeated_disconnects_do_not_reset_launch_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let spec = auto_start_spec(Environment::Paper);
        let deadline = Instant::now() + Duration::from_millis(80);
        let ns = format!("retry-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(spec.environment, &ns).unwrap();
        let start = start_under_lock(
            &spec,
            dir.path(),
            Some(&ns),
            &endpoint,
            deadline,
            async || Err(io::ErrorKind::ConnectionReset.into()),
        );
        let err = timeout(Duration::from_secs(2), start)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(Instant::now() >= deadline);
    }

    #[tokio::test]
    async fn pending_child_error_cancellation_and_handoff() {
        fn pending(child: &mut Child) -> PendingChild<'_> {
            #[cfg(unix)]
            let endpoint = tempfile::tempfile().unwrap();
            #[cfg(windows)]
            let endpoint = LocalListener::bind(
                &Endpoint::with_namespace(Environment::Paper, &format!("pending-{}", child.id()))
                    .unwrap(),
            )
            .unwrap();
            PendingChild::new(child, (tempfile::tempfile().unwrap(), endpoint))
        }
        // Use this test executable as a private, inert daemon stand-in.
        const CHILD: &str = "VELO_TEST_PENDING_CHILD";
        if std::env::var_os(CHILD).is_some() {
            std::thread::sleep(Duration::from_secs(30));
            return;
        }
        let spawn = || {
            ProcessCommand::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "daemon::tests::pending_child_error_cancellation_and_handoff",
                ])
                .env(CHILD, "1")
                .stdout(Stdio::null())
                .spawn()
                .unwrap()
        };
        let assert_reaped = |child: &mut Child| {
            #[cfg(unix)]
            {
                // SAFETY: only inspect our own child and do not request status storage.
                let rc = unsafe {
                    libc::waitpid(child.id() as i32, std::ptr::null_mut(), libc::WNOHANG)
                };
                assert_eq!(rc, -1);
                assert_eq!(
                    io::Error::last_os_error().raw_os_error(),
                    Some(libc::ECHILD)
                );
            }
            assert!(
                !child
                    .try_wait()
                    .unwrap()
                    .expect("child still running")
                    .success()
            );
        };
        let env = Environment::Paper;
        let path = Path::new("");
        let deadline = Instant::now() + DAEMON_READY_TIMEOUT;
        let mut failed = spawn();
        let err = wait_for_startup(pending(&mut failed), env, path, 0, deadline, async || {
            Err(io::ErrorKind::InvalidData.into())
        })
        .await
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_reaped(&mut failed);

        let mut stale = spawn();
        let stale_info = paper_info(stale.id());
        let err = wait_for_startup(
            pending(&mut stale),
            Environment::Backtest,
            path,
            0,
            deadline,
            async || Ok(Some(stale_info.clone())),
        )
        .await
        .unwrap_err();
        assert!(crate::response::is_version_mismatch(&err));
        assert_reaped(&mut stale);

        let mut canceled = spawn();
        tokio::select! {
            biased;
            _ = wait_for_startup(pending(&mut canceled), env, path, 0, deadline, std::future::pending) => panic!("probe completed"),
            _ = std::future::ready(()) => {}
        }
        assert_reaped(&mut canceled);

        let mut live = spawn();
        let pid = live.id();
        let probe = async || Ok(Some(paper_info(pid)));
        wait_for_startup(pending(&mut live), env, path, 0, deadline, probe)
            .await
            .unwrap();
        assert!(live.try_wait().unwrap().is_none());
        let mut lost_race = spawn();
        let attached = wait_for_startup(pending(&mut lost_race), env, path, 0, deadline, probe)
            .await
            .unwrap();
        assert_eq!(attached.pid, pid);
        assert_reaped(&mut lost_race);
        assert!(live.try_wait().unwrap().is_none());
        live.kill().unwrap();
        live.wait().unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bound_but_silent_daemon_is_a_timeout_not_an_absent_daemon() {
        let endpoint = Endpoint::with_namespace(
            Environment::Paper,
            &format!("cli-silent-{}", std::process::id()),
        )
        .unwrap();
        let _listener = LocalListener::bind(&endpoint).unwrap();
        let deadline = Instant::now() + Duration::from_millis(100);
        let err = timeout(
            Duration::from_secs(2),
            query_daemon_info(&endpoint, deadline),
        )
        .await
        .expect("probe must respect the shared deadline")
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(Instant::now() >= deadline);
    }

    #[test]
    fn only_an_explicit_book_feed_has_to_match_on_attach() {
        let mut spec = auto_start_spec(Environment::Testnet);
        let mut info: DaemonInfo = serde_json::from_value(serde_json::json!({
            "pid": 42, "environment": "testnet", "execute_enabled": false,
            "offline": false, "book_feed": "l2Book"
        }))
        .unwrap();
        for actual in ["l2Book", "l2"] {
            info.book_feed = actual.into();
            spec.book_feed = None;
            check_daemon_compatibility(&spec, &info).unwrap();
            for feed in [BookFeedArg::Compact, BookFeedArg::Snapshot] {
                spec.book_feed = Some(feed);
                assert_eq!(
                    check_daemon_compatibility(&spec, &info).is_ok(),
                    feed.as_str() == actual
                );
            }
        }
    }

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

    #[test]
    fn symbol_and_batch_close_outlast_server_verification_without_replay() {
        for expr in ["close -s BTC", "close --all"] {
            let cmd = Command::parse_repl(expr).unwrap();
            for env in [
                Environment::Testnet,
                Environment::Mainnet,
                Environment::Paper,
            ] {
                assert!(
                    crate::command_timeout(env, &cmd)
                        >= velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET
                            + Duration::from_secs(5)
                );
            }
            assert!(!crate::is_idempotent(&cmd));
        }
    }

    #[tokio::test]
    async fn late_close_reply_cannot_be_consumed_by_the_next_query() {
        let endpoint = Endpoint::with_namespace(
            Environment::Paper,
            &format!("cli-late-close-{}", std::process::id()),
        )
        .unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let (release, wait) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut first = listener.accept().await.unwrap();
            assert!(matches!(
                read_frame(&mut first).await.unwrap(),
                Some(IpcRequest::Control(ControlRequest::DaemonInfo))
            ));
            write_frame(
                &mut first,
                &Reply::DaemonInfo {
                    info: paper_info(1),
                },
            )
            .await
            .unwrap();
            let request = read_frame::<_, IpcRequest>(&mut first)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                request,
                IpcRequest::Command(Request {
                    command: Command::Close { .. },
                    ..
                })
            ));
            wait.await.unwrap();
            let _ = write_frame(&mut first, &Reply::ShutdownAck).await;
            let mut next = listener.accept().await.unwrap();
            assert!(matches!(
                read_frame(&mut next).await.unwrap(),
                Some(IpcRequest::Control(ControlRequest::DaemonInfo))
            ));
            write_frame(
                &mut next,
                &Reply::DaemonInfo {
                    info: paper_info(1),
                },
            )
            .await
            .unwrap();
            let request = read_frame::<_, IpcRequest>(&mut next)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                request,
                IpcRequest::Command(Request {
                    command: Command::Query { .. },
                    ..
                })
            ));
            let reply = Reply::CommandError {
                error: velo_command::protocol::CommandError::new("query_reply", "new connection"),
            };
            write_frame(&mut next, &reply).await.unwrap();
        });
        let mut client = SessionClient::from_endpoint(endpoint);
        let mut request = Request {
            command: Command::parse_repl("close -s BTC").unwrap(),
            instrument: None,
            project_scoped: false,
        };
        let error = client
            .send_command(&request, Duration::from_millis(100), false)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(error.to_string().contains("Close outcome unknown"));
        release.send(()).unwrap();
        request.command = Command::parse_repl("query status").unwrap();
        let reply = client
            .send_command(&request, Duration::from_secs(3), true)
            .await
            .unwrap();
        assert!(matches!(reply, Reply::CommandError { error } if error.code == "query_reply"));
        server.await.unwrap();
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
                    IpcRequest::Backtest(_) => panic!("unexpected job"),
                    IpcRequest::Control(ControlRequest::DaemonInfo) => Reply::DaemonInfo {
                        info: DaemonInfo {
                            daemon_kind: velo_command::protocol::DaemonKind::Velod,
                            daemon_version: env!("CARGO_PKG_VERSION").into(),
                            ipc_schema_version: velo_command::protocol::IPC_SCHEMA_VERSION,
                            engine_parity_version: velo_command::protocol::ENGINE_PARITY_VERSION,
                            sdk_version: velo_command::sdk_assets::SDK_VERSION.into(),
                            sdk_sha256: velo_command::sdk_assets::SDK_SHA256.clone(),
                            capabilities: Vec::new(),
                            server_instance_id: None,
                            active_jobs: None,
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
                            perp_dexes: None,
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
                project_scoped: false,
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
}
