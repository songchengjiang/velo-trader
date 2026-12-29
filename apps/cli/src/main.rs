mod aliases;
mod backtest;
mod daemon;
mod data;
mod output;
mod strat;
mod strategy_logs;
mod strategy_watch;

use std::{
    env,
    error::Error,
    ffi::OsString,
    io::{self, BufRead, IsTerminal, Write},
    process::ExitCode,
    sync::mpsc,
    thread,
    time::Duration,
};

use clap::Parser;
use tokio::sync::oneshot;
use velo_command::{
    command::{Command, StratCmd, split_repl_args},
    protocol::{CommandError, Environment, ExchangeResult, NukeTaskState, Reply, Request},
    strategy::STRATEGY_STOP_TIMEOUT,
};

use daemon::SessionClient;

const PAPER_COMMAND_TIMEOUT: Duration = Duration::from_secs(10);
const EXCHANGE_COMMAND_TIMEOUT: Duration = Duration::from_secs(25);
// Single-symbol closes perform the same complete venue check as --all.
// Leave time for the final IPC frame after the daemon's batch deadline.
const EXCHANGE_CLOSE_TIMEOUT: Duration =
    Duration::from_secs(velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET.as_secs() + 6);
const NUKE_CLI_TIMEOUT: Duration =
    Duration::from_secs(STRATEGY_STOP_TIMEOUT.as_secs() + EXCHANGE_CLOSE_TIMEOUT.as_secs());

#[derive(Parser)]
#[command(
    name = "velo",
    version,
    about = "Velo HFT command-line interface and interactive REPL",
    after_help = format!("Lifecycle Commands:\n  start     Start or attach to velod and open an interactive REPL (velo start [OPTIONS])\n  stop      Gracefully stop the local velod daemon (velo stop [--environment <ENV>])\n  status    Show the local velod daemon status (velo status [--environment <ENV>])\n  data      List and pull historical market data from a velo-collector endpoint (velo data <ls|pull>)\n  help      Show typed trading command grammar (velo help [COMMAND])\n\n{}", strat::HELP)
)]
pub(crate) struct Options {
    #[arg(long)]
    pub(crate) environment: Option<Environment>,
    #[arg(long, value_name = "SYMBOL")]
    pub(crate) instrument: Option<String>,
    #[arg(long, conflicts_with = "command")]
    pub(crate) stdin: bool,
    /// Send a single command to an existing velod without launching a replacement.
    #[arg(long, conflicts_with = "stdin")]
    pub(crate) no_autostart: bool,
    #[arg(long)]
    pub(crate) json: bool,
    #[arg(
        trailing_var_arg = true,
        allow_hyphen_values = true,
        value_name = "COMMAND"
    )]
    pub(crate) command: Vec<String>,
}

fn main() -> ExitCode {
    match try_data_passthrough(env::args_os().skip(1)) {
        Ok(Some(code)) => {
            let _ = io::stdout().flush();
            let _ = io::stderr().flush();
            std::process::exit(code);
        }
        Ok(None) => {}
        Err(error) => {
            eprintln!("velo: {error}");
            return ExitCode::FAILURE;
        }
    }
    if env::args_os().any(|s| s == "--workdir" || s.to_string_lossy().starts_with("--workdir=")) {
        eprintln!(
            "velo: --workdir was removed. Run velo start, then enter 'strat start <project-dir>' or run inside the project."
        );
        return ExitCode::from(2);
    }
    let options = match Options::try_parse() {
        Ok(o) => o,
        Err(err) => {
            if matches!(
                err.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) {
                err.exit();
            }
            let raw: Vec<String> = env::args_os()
                .skip(1)
                .map(|a| a.to_string_lossy().into_owned())
                .collect();
            if let Some(flag) = daemon::has_removed_flag(raw.iter().map(String::as_str)) {
                let env_opt = daemon::infer_environment_from_args(raw.iter().map(String::as_str));
                eprintln!("velo: {}", daemon::removed_flag_message(flag, env_opt));
                return ExitCode::from(2);
            }
            err.exit();
        }
    };
    // Expand once. The same tokens must pass the top-level gate and reach
    // the command parser, even if the alias file changes during execution.
    let line = match options.command.as_slice() {
        [line] => line.clone(),
        args => join_argv_expression(args),
    };
    let tokens = match aliases::expand(&line) {
        Ok(Some(expanded)) => split_repl_args(&expanded),
        Ok(None) if options.command.len() == 1 => split_repl_args(&line),
        Ok(None) => Ok(options.command.clone()),
        Err(error) => {
            eprintln!("velo: {error}");
            return ExitCode::FAILURE;
        }
    };
    let tokens = match tokens {
        Ok(tokens) => tokens,
        Err(error) => {
            eprintln!("velo: {error}");
            return ExitCode::from(2);
        }
    };
    if let Err(e) = strat::reject_retired(&tokens) {
        eprintln!("velo: {e}");
        return ExitCode::from(2);
    }
    if let Some((args, help)) = strat::invocation(&tokens) {
        return match strat::top_level(args, help, options.json) {
            Ok(code) => ExitCode::from(code as u8),
            Err(error) => {
                eprintln!("velo: {error}");
                ExitCode::from(2)
            }
        };
    }
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            eprintln!("velo: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(options, &line, &tokens)) {
        Ok(status) => status,
        Err(error) => {
            eprintln!("velo: {error}");
            ExitCode::FAILURE
        }
    }
}

fn try_data_passthrough(
    mut args: impl Iterator<Item = OsString>,
) -> Result<Option<i32>, Box<dyn Error>> {
    let Some(first) = args.next() else {
        return Ok(None);
    };
    if first != "data" {
        return Ok(None);
    }
    Ok(Some(data::run(args)?))
}

async fn run(options: Options, line: &str, tokens: &[String]) -> Result<ExitCode, Box<dyn Error>> {
    match daemon::parse_control_command(
        options.environment,
        options.instrument.is_some(),
        &options.command,
    ) {
        Ok(Some(daemon::ControlCommand::Start(args))) => {
            if options.no_autostart {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "--no-autostart conflicts with start",
                )
                .into());
            }
            return run_start(*args, options.json).await;
        }
        Ok(Some(daemon::ControlCommand::Stop(args))) => return daemon::run_stop(args).await,
        Ok(Some(daemon::ControlCommand::Status(args))) => {
            return daemon::run_status(args, options.json).await;
        }
        Ok(None) => {}
        Err(daemon::ControlParseOutcome::DisplayedHelp) => return Ok(ExitCode::SUCCESS),
        Err(daemon::ControlParseOutcome::Error(err)) => return Err(err.into()),
    }
    let environment = options.environment.unwrap_or_default();
    if environment == Environment::Backtest {
        return Err(io::Error::other(
            "Use velo strat bt run or velo strat bt opt for historical jobs",
        )
        .into());
    }
    if options.stdin {
        return run_session(environment, options.instrument, false, options.json).await;
    }
    if options.command.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("No command specified. Run `velo start --environment {environment}` to open a session, or `velo help` for commands.")).into());
    }
    if let Some(flag) = daemon::has_removed_flag(options.command.iter().map(String::as_str)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            daemon::removed_flag_message(flag, options.environment),
        )
        .into());
    }
    if aliases::execute_local(line, &mut io::stdout().lock())? || handle_help(tokens)? {
        return Ok(ExitCode::SUCCESS);
    }
    let cmd = Command::parse_tokens(tokens)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))?;
    // Also fail closed if the typed grammar gains a synonym for strat.
    if matches!(cmd, Command::Strat { .. }) {
        eprintln!("velo: Run velo start, then enter 'strat ...' in the session.");
        return Ok(ExitCode::from(2));
    }
    if !options.no_autostart {
        daemon::ensure_daemon_running(environment).await?;
    }
    let mut client = SessionClient::for_environment(environment)?;
    let mut selected = options.instrument;
    execute_one_command(
        &mut client,
        environment,
        &cmd,
        &mut selected,
        false,
        options.json,
    )
    .await?;
    Ok(ExitCode::SUCCESS)
}

async fn run_start(args: daemon::StartArgs, json: bool) -> Result<ExitCode, Box<dyn Error>> {
    let environment = args.environment;
    let info = daemon::ensure_daemon_started(&args).await?;
    {
        let mut out = io::stdout().lock();
        if json {
            writeln!(out, "{}", serde_json::to_string(&info)?)?;
        } else {
            output::write_daemon_status(&mut out, &info)?;
        }
        out.flush()?;
    }
    if args.detach || environment == Environment::Backtest || !io::stdin().is_terminal() {
        return Ok(ExitCode::SUCCESS);
    }
    run_session(environment, args.instrument, true, json).await
}

async fn run_session(
    environment: Environment,
    initial_instrument: Option<String>,
    interactive: bool,
    json: bool,
) -> Result<ExitCode, Box<dyn Error>> {
    let mut client = SessionClient::for_environment(environment)?;
    // A piped session can read local logs or list projects with velod stopped.
    // Start or attach only when its first online command needs IPC.
    let mut daemon_ready = interactive;
    let mut selected = initial_instrument;
    let mut input = SessionInput::start()?;
    let mut interrupt = strategy_watch::interrupt()?;
    let mut had_error = false;
    loop {
        if interactive {
            let mut out = io::stdout().lock();
            match &selected {
                Some(sym) => write!(out, "velo[{environment}:{sym}]> ")?,
                None => write!(out, "velo[{environment}]> ")?,
            }
            out.flush()?;
        }
        let line = tokio::select! {
            biased;
            _ = interrupt.recv() => { if interactive { println!(); continue; } break; }
            line = input.read_line() => line?,
        };
        if line.is_empty() {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if matches!(trimmed, "exit" | "quit") {
            break;
        }
        let expanded_local = match aliases::expand(trimmed) {
            Ok(Some(e)) => e,
            Ok(None) => trimmed.to_owned(),
            Err(err) => {
                eprintln!("velo: {err}");
                had_error = true;
                continue;
            }
        };
        let mut parsed = match session_command(&expanded_local, json) {
            Ok(None) => continue,
            Ok(Some(cmd)) => cmd,
            Err(err) => {
                eprintln!("velo: {err}");
                had_error = true;
                continue;
            }
        };
        let project_scoped = match strat::resolve(&mut parsed) {
            Ok(scope) => scope,
            Err(e) => {
                eprintln!("velo: {e}");
                had_error = true;
                continue;
            }
        };
        if !daemon_ready
            && !matches!(
                parsed,
                Command::Strat {
                    cmd: StratCmd::Logs { offline: true, .. }
                }
            )
        {
            daemon::ensure_daemon_running(environment).await?;
            daemon_ready = true;
        }
        if matches!(
            parsed,
            Command::Strat {
                cmd: StratCmd::Logs { .. }
            }
        ) {
            if let Err(e) = strategy_logs::run(
                environment,
                parsed,
                project_scoped,
                json,
                &mut interrupt,
                &mut input,
            )
            .await
            {
                eprintln!("velo: {e}");
                had_error = true;
            }
            continue;
        }
        if let Some((poll_cmd, label)) = strategy_watch::extract_watch_command(&parsed) {
            if let Err(err) = strategy_watch::run(
                &mut client,
                environment,
                selected.as_deref(),
                project_scoped,
                poll_cmd,
                &label,
                &mut interrupt,
                &mut input,
            )
            .await
            {
                eprintln!("velo: {err}");
                had_error = true;
            }
            continue;
        }
        if let Err(err) = execute_one_command(
            &mut client,
            environment,
            &parsed,
            &mut selected,
            project_scoped,
            json,
        )
        .await
        {
            eprintln!("velo: {err}");
            had_error = true;
        }
    }
    Ok(if had_error && !interactive {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

async fn execute_one_command(
    client: &mut SessionClient,
    environment: Environment,
    cmd: &Command,
    selected: &mut Option<String>,
    project_scoped: bool,
    json: bool,
) -> Result<(), Box<dyn Error>> {
    let req = Request {
        command: cmd.clone(),
        instrument: selected.clone(),
        project_scoped,
    };
    match client
        .send_command(&req, command_timeout(environment, cmd), is_idempotent(cmd))
        .await?
    {
        Reply::CommandResult { .. } if matches!(cmd, Command::Use { clear: true, .. }) => {
            *selected = None;
            let mut out = io::stdout().lock();
            if json {
                writeln!(
                    out,
                    "{}",
                    serde_json::json!({ "command": cmd, "cleared": true })
                )?;
            } else {
                writeln!(out, "velo: ok | instrument cleared")?;
            }
            out.flush()?;
            Ok(())
        }
        Reply::CommandResult { simulated, result } => {
            if let Command::Use { clear: false, .. } = cmd
                && let Some(ExchangeResult::Instrument(info)) = &result.exchange
            {
                *selected = Some(info.instrument.to_string());
            }
            let incomplete_error = match &result.exchange {
                Some(ExchangeResult::Nuke(r))
                    if r.state != NukeTaskState::CompletedLatched
                        || r.verified_at_ms.is_none()
                        || (r.force_close_all
                            && (r.position_verification
                                != velo_command::protocol::NukePositionVerification::VerifiedFlat
                                || !r.residual_positions.is_empty())) =>
                {
                    Some("Nuke did not complete verification")
                }
                Some(ExchangeResult::CancelBatch(b))
                    if b.rejected > 0 || b.unknown > 0 || b.not_sent > 0 =>
                {
                    Some("Some cancellations did not complete")
                }
                Some(ExchangeResult::CloseBatch(b)) => {
                    let s = b.effective_summary();
                    (s.failed > 0 || s.unknown > 0 || s.unsubmitted > 0)
                        .then_some("Some close orders did not complete")
                }
                _ => None,
            };
            let mut out = io::stdout().lock();
            if json {
                writeln!(out, "{}", serde_json::to_string(&result)?)?;
            } else {
                let status = if incomplete_error.is_some() {
                    "incomplete"
                } else {
                    command_status(environment, simulated)
                };
                writeln!(out, "velo: {status}")?;
                output::write_result(&mut out, &result)?;
                if project_scoped
                    && matches!(
                        cmd,
                        Command::Strat {
                            cmd: StratCmd::Status { .. }
                        }
                    )
                {
                    writeln!(
                        out,
                        "Showing this project. Use strat status --all for all strategies."
                    )?;
                }
            }
            out.flush()?;
            if let Some(msg) = incomplete_error {
                return Err(io::Error::other(msg).into());
            }
            Ok(())
        }
        Reply::CommandError { error } => Err(terminal_command_error(environment, error).into()),
        Reply::DaemonInfo { .. } | Reply::ShutdownAck => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "velod returned an unexpected control reply",
        )
        .into()),
    }
}

fn session_command(line: &str, json: bool) -> io::Result<Option<Command>> {
    if aliases::execute_local(line, &mut io::stdout().lock())? {
        return Ok(None);
    }
    let tokens =
        split_repl_args(line).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    strat::reject_retired(&tokens)?;
    if let Some((args, help)) = strat::invocation(&tokens) {
        return strat::session_command(args, help, json);
    }
    if handle_help(&tokens)? {
        return Ok(None);
    }
    Command::parse_tokens(&tokens)
        .map(Some)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))
}

fn handle_help(tokens: &[String]) -> io::Result<bool> {
    let mut out = io::stdout().lock();
    let help = match tokens {
        [first, path @ ..] if first == "help" => Some(path),
        [path @ .., last] if matches!(last.as_str(), "-h" | "--help") => Some(path),
        _ => None,
    };
    if let Some(path) = help {
        let topic = (!path.is_empty()).then(|| path.join(" "));
        let text = Command::render_help(topic.as_deref())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))?;
        writeln!(out, "{text}")?;
        if topic.is_none() {
            writeln!(out, "{}", strat::HELP)?;
            writeln!(
                out,
                "Local helpers:\n  alias [list|<name> <cmd>]       Manage command aliases\n  unalias <name>                  Remove a saved alias"
            )?;
        }
        out.flush()?;
        return Ok(true);
    }
    Ok(false)
}

fn join_argv_expression(tokens: &[String]) -> String {
    tokens
        .iter()
        .map(|t| {
            if t.is_empty() || t.chars().any(char::is_whitespace) {
                format!("\"{}\"", t.replace('\\', "\\\\").replace('"', "\\\""))
            } else {
                t.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_idempotent(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Query { .. }
            | Command::Use { .. }
            | Command::Strat {
                cmd: StratCmd::List | StratCmd::Status { .. }
            }
            | Command::Risk {
                cmd: velo_command::command::RiskCmd::Status
            }
    )
}

pub(crate) fn command_timeout(environment: Environment, cmd: &Command) -> Duration {
    match cmd {
        Command::Nuke { .. } => NUKE_CLI_TIMEOUT,
        Command::Close { .. } => EXCHANGE_CLOSE_TIMEOUT,
        _ if environment == Environment::Paper => PAPER_COMMAND_TIMEOUT,
        _ => EXCHANGE_COMMAND_TIMEOUT,
    }
}

pub(crate) fn command_status(environment: Environment, simulated: bool) -> &'static str {
    if !simulated {
        return "ok";
    }
    match environment {
        Environment::Paper => "ok (paper)",
        Environment::Backtest => "ok (backtest)",
        Environment::Testnet | Environment::Mainnet => "ok (simulated)",
    }
}

pub(crate) fn terminal_command_error(environment: Environment, error: CommandError) -> io::Error {
    io::Error::other(format!("[{environment}:{}] {}", error.code, error.message))
}

pub(crate) struct SessionInput {
    requests: mpsc::SyncSender<oneshot::Sender<io::Result<String>>>,
    pending: Option<oneshot::Receiver<io::Result<String>>>,
}

impl SessionInput {
    fn start() -> io::Result<Self> {
        let (tx, rx) = mpsc::sync_channel::<oneshot::Sender<io::Result<String>>>(1);
        thread::Builder::new()
            .name("velo-stdin".into())
            .spawn(move || {
                let mut stdin = io::stdin().lock();
                while let Ok(reply) = rx.recv() {
                    let mut line = String::new();
                    let _ = reply.send(stdin.read_line(&mut line).map(|_| line));
                }
            })?;
        Ok(Self {
            requests: tx,
            pending: None,
        })
    }

    pub(crate) async fn read_line(&mut self) -> io::Result<String> {
        // A watch or follow can finish while its next read is in flight.
        // Keep that read for the session instead of losing the next command.
        if self.pending.is_none() {
            let (tx, rx) = oneshot::channel();
            self.requests
                .send(tx)
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "stdin reader stopped"))?;
            self.pending = Some(rx);
        }
        let result = self.pending.as_mut().unwrap().await;
        self.pending = None;
        result.map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "stdin reader closed"))?
    }
}
