mod aliases;
mod audit_logs;
mod auth;
mod backtest;
mod daemon;
mod data;
mod output;
mod response;
mod strat;
mod strategy_logs;
mod strategy_watch;
mod transport;

use std::{
    env,
    ffi::OsString,
    io::{self, BufRead, IsTerminal, Write},
    process::ExitCode,
    sync::mpsc,
    thread,
    time::Duration,
};

use clap::{CommandFactory, Parser};
use tokio::sync::oneshot;
use velo_command::{
    command::{Command, StratCmd, split_repl_args},
    protocol::{CommandError, Environment, ExchangeResult, NukeTaskState, Reply, Request},
    strategy::STRATEGY_STOP_TIMEOUT,
};

use daemon::SessionClient;
use response::{CliResult, Failure, Output};
use strategy_watch::Interrupt;
use transport::Routing;
use velo_remote::profile::ResolvedRoute;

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
    after_help = format!("Lifecycle Commands:\n  start     Start or attach to velod and open an interactive REPL (velo start [OPTIONS])\n  stop      Gracefully stop the selected velod daemon (velo stop [--environment <ENV>])\n  status    Show the selected velod daemon status (velo status [--environment <ENV>])\n  data      List and pull historical market data from a velo-collector endpoint (velo data <ls|pull>)\n  auth      Authenticate with Velo Cloud credentials (velo auth <login|status|logout|check-agent>)\n  profile   Manage local and cloud routing profiles (velo profile <ls|use|show>)\n  help      Show typed trading command grammar (velo help [COMMAND])\n\n{}", strat::HELP)
)]
pub(crate) struct Options {
    #[command(flatten)]
    pub(crate) routing: Routing,
    #[arg(long)]
    pub(crate) environment: Option<Environment>,
    #[arg(long, value_name = "SYMBOL")]
    pub(crate) instrument: Option<String>,
    #[arg(long, conflicts_with = "command")]
    pub(crate) stdin: bool,
    /// Only connect to an existing velod, including in piped sessions.
    #[arg(long)]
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

// Remove only CLI switches. Everything after the first separator is literal.
fn extract_json<T: AsRef<std::ffi::OsStr>>(args: &mut Vec<T>) -> bool {
    let mut switches = true;
    let mut found = false;
    args.retain(|arg| {
        let arg = arg.as_ref();
        switches &= arg != "--";
        let take = switches && arg == "--json";
        found |= take;
        !take
    });
    found
}

fn main() -> ExitCode {
    let mut argv: Vec<_> = env::args_os().skip(1).collect();
    let json = extract_json(&mut argv);
    let mut output = Output::new(json, None);
    let mut invocation = Invocation::default();
    match dispatch(argv, &mut output, &mut invocation) {
        Ok(status) => status,
        // Even a malformed topic must not turn a help request into a JSON error.
        Err(err) if invocation.json_help && err.status == 2 => {
            println!("{}", Options::command().render_long_help());
            ExitCode::SUCCESS
        }
        Err(err) => output.report(err),
    }
}

// Keep the Windows listener alive through the last stdout flush, even on a
// second Ctrl-C. Each invocation owns a dedicated current-thread runtime.
#[derive(Default)]
struct Invocation {
    json_help: bool,
    interrupt: Option<Interrupt>,
}

impl Invocation {
    fn run<T>(&mut self, task: impl AsyncFnOnce(&mut Interrupt) -> CliResult<T>) -> CliResult<T> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let interrupt = self.interrupt.insert(strategy_watch::interrupt()?);
                task(interrupt).await
            })
    }

    fn cancellable<T>(&mut self, work: impl Future<Output = CliResult<T>>) -> CliResult<T> {
        self.run(async |interrupt| cancellable(interrupt, work).await?)
    }
}

fn dispatch(
    argv: Vec<OsString>,
    output: &mut Output,
    invocation: &mut Invocation,
) -> CliResult<ExitCode> {
    let flags = argv
        .iter()
        .take_while(|s| *s != "--")
        .filter_map(|s| s.to_str());
    output.environment = daemon::infer_environment_from_args(flags.clone());
    let version = flags.clone().any(|s| matches!(s, "-V" | "--version"));
    let help = flags.clone().any(|s| matches!(s, "-h" | "--help"));
    invocation.json_help = output.json && help;
    if version {
        println!("velo {}", env!("CARGO_PKG_VERSION"));
        return Ok(ExitCode::SUCCESS);
    }
    if !help
        && !matches!(argv.as_slice(), [a, b, ..] if a == "strat" && b == "bt")
        && flags
            .clone()
            .any(|s| s == "--workdir" || s.starts_with("--workdir="))
    {
        return Err(Failure::usage(
            "retired_command",
            "--workdir was removed. Run velo start, then enter 'strat start <project-dir>' or run inside the project.",
        ));
    }
    // Keep non-UTF8 output paths intact for data transfers.
    if argv.first().is_some_and(|s| s == "data") {
        output.json &= !help;
        return invocation.cancellable(data::run(argv.into_iter().skip(1), output));
    }
    let options = match Options::try_parse_from(
        std::iter::once(OsString::from("velo")).chain(argv.iter().cloned()),
    ) {
        Ok(o) => o,
        Err(err) if !err.use_stderr() => {
            err.print()?;
            return Ok(ExitCode::SUCCESS);
        }
        Err(err) => {
            if let Some(flag) = daemon::has_removed_flag(flags) {
                return Err(Failure::usage(
                    "retired_command",
                    daemon::removed_flag_message(flag, output.environment),
                ));
            }
            return Err(Failure::usage("invalid_input", err));
        }
    };
    let environment = options.environment.unwrap_or_default();
    if options.stdin {
        output.command = "stdin".into();
        output.environment = Some(environment);
        return invocation.run(async |interrupt| {
            run_session(
                Session::new(
                    environment,
                    options.instrument,
                    options.no_autostart,
                    options.routing,
                ),
                false,
                output.json,
                interrupt,
            )
            .await
        });
    }
    let mut tokens = options.command;
    // clap can consume a leading separator. Count it even if another literal
    // "--" remains in the trailing arguments.
    if !tokens.is_empty()
        && tokens.iter().filter(|s| s.as_str() == "--").count()
            < argv.iter().filter(|s| *s == "--").count()
    {
        tokens.insert(0, "--".into());
    } else if let [line] = tokens.as_slice() {
        let mut split = split_repl_args(line).map_err(|e| Failure::usage("invalid_command", e))?;
        output.json |= extract_json(&mut split);
        tokens = split;
    }
    // Expand once. The same tokens must pass the top-level gate and reach
    // the command parser, even if the alias file changes during execution.
    output.identify(&tokens);
    if let Some(expanded) = aliases::expand(&join_argv_expression(&tokens))? {
        tokens = split_repl_args(&expanded).map_err(|e| Failure::usage("invalid_command", e))?;
        output.json |= extract_json(&mut tokens);
        output.identify(&tokens);
    }
    let mut switches = tokens.iter().map(String::as_str).take_while(|s| *s != "--");
    if switches.clone().any(|s| matches!(s, "-V" | "--version")) {
        println!("velo {}", env!("CARGO_PKG_VERSION"));
        return Ok(ExitCode::SUCCESS);
    }
    if switches.clone().any(|s| matches!(s, "-h" | "--help")) {
        invocation.json_help = std::mem::take(&mut output.json);
        if invocation.json_help
            && let Some((args, _)) = strat::invocation(&tokens)
            && !matches!(
                args.get(1).map(String::as_str),
                Some("init" | "build" | "test" | "bt")
            )
        {
            println!("{}", strat::HELP);
            return Ok(ExitCode::SUCCESS);
        }
    }
    if matches!(tokens.first().map(String::as_str), Some("auth" | "profile")) {
        return invocation.cancellable(auth::run(&tokens, options.routing.profile, output));
    }
    if let Some(flag) = daemon::has_removed_flag(switches.clone()) {
        let env = daemon::infer_environment_from_args(switches.clone()).or(options.environment);
        return Err(Failure::usage(
            "retired_command",
            daemon::removed_flag_message(flag, env),
        ));
    }
    if switches.any(|s| s == "--workdir" || s.starts_with("--workdir=")) {
        return Err(Failure::usage(
            "retired_command",
            "--workdir was removed. Run velo start.",
        ));
    }
    strat::reject_retired(&tokens).map_err(|e| Failure::usage("retired_command", e))?;
    if tokens.first().is_some_and(|s| s == "data") {
        return invocation.cancellable(data::run(
            tokens.into_iter().skip(1).map(OsString::from),
            output,
        ));
    }
    if let Some((args, help)) = strat::invocation(&tokens)
        && !matches!(args.get(1).map(String::as_str), Some("deploy" | "logs"))
    {
        return strat::top_level(args, help, output, invocation);
    }
    output.environment = daemon::infer_environment_from_args(tokens.iter().map(String::as_str))
        .or(Some(environment));
    let control = match daemon::parse_control_command(
        options.environment,
        options.instrument.is_some(),
        &tokens,
    ) {
        Ok(cmd) => cmd,
        Err(daemon::ControlParseOutcome::DisplayedHelp) => return Ok(ExitCode::SUCCESS),
        Err(daemon::ControlParseOutcome::Error(err)) => {
            return Err(Failure::usage("invalid_input", err));
        }
    };
    if let Some(control) = control {
        // A lifecycle command can override the global environment.
        output.environment = Some(match &control {
            daemon::ControlCommand::Start(args) => args.environment,
            daemon::ControlCommand::Status(args) => args.environment,
            daemon::ControlCommand::Stop(args) => args.environment,
        });
        return invocation.run(async |interrupt| {
            match control {
                daemon::ControlCommand::Start(mut args) => {
                    if options.no_autostart {
                        return Err(Failure::usage(
                            "invalid_input",
                            "--no-autostart conflicts with start",
                        ));
                    }
                    args.routing.inherit(options.routing);
                    let route = args.routing.resolve(args.environment)?;
                    let info = cancellable(interrupt, daemon::start(&args, &route))
                        .await?
                        .map_err(Failure::daemon)?;
                    daemon::show_info(&info, output)?;
                    if !output.json
                        && !args.detach
                        && args.environment != Environment::Backtest
                        && io::stdin().is_terminal()
                    {
                        let mut session =
                            Session::new(args.environment, args.instrument, false, args.routing);
                        session.client = Some(SessionClient::new(args.environment, route, true)?);
                        return run_session(session, true, false, interrupt).await;
                    }
                }
                daemon::ControlCommand::Stop(mut args) => {
                    args.routing.inherit(options.routing);
                    cancellable(interrupt, daemon::run_stop(args, output))
                        .await?
                        .map_err(Failure::ipc)?;
                }
                daemon::ControlCommand::Status(mut args) => {
                    args.routing.inherit(options.routing);
                    cancellable(interrupt, daemon::run_status(args, output))
                        .await?
                        .map_err(Failure::ipc)?;
                }
            }
            Ok(ExitCode::SUCCESS)
        });
    }
    if tokens.is_empty() {
        return Err(Failure::usage(
            "invalid_command",
            format!(
                "No command specified. Run `velo start --environment {environment}` to open a session, or `velo help` for commands."
            ),
        ));
    }
    if aliases::execute_local(&join_argv_expression(&tokens), output)?
        || handle_help(&tokens, output)?
    {
        return Ok(ExitCode::SUCCESS);
    }
    let cmd = parse_command(&tokens, output)?;
    if output.json
        && matches!(
            cmd,
            Command::Strat {
                cmd: StratCmd::Logs { follow: true, .. }
            }
        )
    {
        return Err(Failure::usage(
            "interactive_only",
            "Use --after-seq to poll JSON logs.",
        ));
    }
    if matches!(cmd, Command::Strat { ref cmd } if !matches!(cmd,StratCmd::Deploy{..}|StratCmd::Logs{..}))
    {
        return Err(Failure::usage(
            "session_only_command",
            "Run velo start, then enter 'strat ...' in the session.",
        ));
    }
    let mut session = Session::new(
        environment,
        options.instrument,
        options.no_autostart,
        options.routing,
    );
    invocation.cancellable(session.execute(cmd, output, None))?;
    Ok(ExitCode::SUCCESS)
}

async fn cancellable<T>(interrupt: &mut Interrupt, work: impl Future<Output = T>) -> CliResult<T> {
    tokio::select! {
        biased;
        _ = interrupt.recv() => Err(Failure::new("canceled", "Interrupted")),
        result = work => Ok(result),
    }
}

fn parse_command(tokens: &[String], output: &mut Output) -> CliResult<Command> {
    let cmd = Command::parse_tokens(tokens).map_err(|e| Failure::usage(&e.code, e.message))?;
    output.command = cmd.canonical_name().into();
    Ok(cmd)
}

struct Session {
    environment: Environment,
    selected: Option<String>,
    routing: Routing,
    no_autostart: bool,
    client: Option<SessionClient>,
}

impl Session {
    fn new(
        environment: Environment,
        selected: Option<String>,
        no_autostart: bool,
        routing: Routing,
    ) -> Self {
        Self {
            environment,
            selected,
            no_autostart,
            routing,
            client: None,
        }
    }

    async fn line(
        &mut self,
        line: &str,
        out: &mut Output,
        input: &mut SessionInput,
        interrupt: &mut Interrupt,
    ) -> CliResult {
        let mut tokens = split_repl_args(line).map_err(|e| Failure::usage("invalid_command", e))?;
        out.json |= extract_json(&mut tokens);
        out.identify(&tokens);
        let expression = join_argv_expression(&tokens);
        if aliases::execute_local(&expression, out)? {
            return Ok(());
        }
        if let Some(expanded) = aliases::expand(&expression)? {
            tokens =
                split_repl_args(&expanded).map_err(|e| Failure::usage("invalid_command", e))?;
            out.json |= extract_json(&mut tokens);
            out.identify(&tokens);
        }
        strat::reject_retired(&tokens).map_err(|e| Failure::usage("retired_command", e))?;
        let cmd = if let Some((args, help)) = strat::invocation(&tokens) {
            let Some(cmd) =
                cancellable(interrupt, strat::session_command(args, help, out)).await??
            else {
                return Ok(());
            };
            cmd
        } else {
            if handle_help(&tokens, out)? {
                return Ok(());
            }
            parse_command(&tokens, out)?
        };
        if matches!(
            cmd,
            Command::Strat {
                cmd: StratCmd::Logs { follow: true, .. } | StratCmd::Status { watch: true, .. }
            }
        ) {
            if out.json {
                return Err(Failure::usage(
                    "interactive_only",
                    "Follow and watch require a text session. Use --after-seq to poll logs.",
                ));
            }
            // Text watch/follow own Ctrl-C so they can return to the prompt.
            return self.execute(cmd, out, Some((input, interrupt))).await;
        }
        cancellable(interrupt, self.execute(cmd, out, None)).await?
    }

    async fn execute(
        &mut self,
        mut cmd: Command,
        out: &mut Output,
        terminal: Option<(&mut SessionInput, &mut Interrupt)>,
    ) -> CliResult {
        let env = self.environment;
        out.command = cmd.canonical_name().into();
        let offline = matches!(
            cmd,
            Command::Strat {
                cmd: StratCmd::Logs { offline: true, .. }
            }
        );
        if env == Environment::Backtest && !offline {
            return Err(Failure::usage(
                "wrong_environment",
                "Use velo strat bt run or velo strat bt opt for historical jobs",
            ));
        }
        let route = if !offline && self.client.is_none() {
            Some(self.routing.resolve(env)?)
        } else {
            None
        };
        let remote = if let Some(client) = &self.client {
            client.is_remote()
        } else if offline {
            self.routing.offline_is_remote(env)?
        } else {
            matches!(route, Some(ResolvedRoute::Remote(_)))
        };
        if offline && remote {
            return Err(Failure::usage(
                "invalid_input",
                "--offline cannot read remote logs. Remove --offline or use --target local.",
            ));
        }
        let scoped = strat::resolve(&mut cmd, out, remote).map_err(Failure::strategy)?;
        if let Some(route) = route {
            if !self.no_autostart && matches!(route, ResolvedRoute::Local) {
                daemon::ensure_daemon_running(env)
                    .await
                    .map_err(Failure::daemon)?;
            }
            self.client =
                Some(SessionClient::new(env, route, !self.no_autostart).map_err(Failure::ipc)?);
        }
        if let Command::Strat {
            cmd: logs @ StratCmd::Logs { .. },
        } = cmd
        {
            return strategy_logs::run(self.client.as_mut(), env, logs, scoped, out, terminal)
                .await;
        }
        let client = self.client.as_mut().expect("online session");
        if let Command::Audit { cmd } = cmd {
            return audit_logs::run(client, env, cmd, out).await;
        }
        if let Some((input, interrupt)) = terminal
            && let Some((poll_cmd, label)) = strategy_watch::extract_watch_command(&cmd)
        {
            return strategy_watch::run(
                client,
                env,
                self.selected.as_deref(),
                scoped,
                poll_cmd,
                &label,
                interrupt,
                input,
            )
            .await
            .map_err(|e| Failure::new("strategy_error", e));
        }
        execute_one_command(client, env, &cmd, &mut self.selected, scoped, out).await
    }
}

async fn run_session(
    mut session: Session,
    interactive: bool,
    json: bool,
    interrupt: &mut Interrupt,
) -> CliResult<ExitCode> {
    let environment = session.environment;
    let mut input = SessionInput::start()?;
    let mut had_error = false;
    loop {
        if interactive {
            let mut out = io::stdout().lock();
            match &session.selected {
                Some(sym) => write!(out, "velo[{environment}:{sym}]> ")?,
                None => write!(out, "velo[{environment}]> ")?,
            }
            out.flush()?;
        }
        let line = tokio::select! {
            biased;
            _ = interrupt.recv() => {
                if interactive { println!(); continue; }
                // There is no outstanding command to acknowledge.
                return Ok(ExitCode::from(130));
            }
            line = input.read_line() => line?,
        };
        let line = match line {
            SessionLine::Eof => break,
            SessionLine::InvalidUtf8 => {
                let mut out = Output::new(json, Some(environment));
                out.command = "stdin".into();
                let _ = out.report(Failure::usage(
                    "invalid_input",
                    "Expected a UTF-8 command line",
                ));
                had_error = true;
                continue;
            }
            SessionLine::Text(line) => line,
        };
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if matches!(trimmed, "exit" | "quit") {
            break;
        }
        let mut out = Output::new(json, Some(environment));
        if let Err(err) = session.line(trimmed, &mut out, &mut input, interrupt).await {
            let canceled = err.status == 130;
            let code = out.report(err);
            if canceled {
                if !interactive {
                    return Ok(code);
                }
                // A canceled IPC exchange can still have an unread reply.
                session.client = None;
            }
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
    output: &Output,
) -> CliResult {
    let req = Request {
        command: cmd.clone(),
        instrument: selected.clone(),
        project_scoped,
    };
    match client
        .send_command(&req, command_timeout(environment, cmd), is_idempotent(cmd))
        .await
        .map_err(Failure::ipc)?
    {
        Reply::CommandResult { .. } if matches!(cmd, Command::Use { clear: true, .. }) => {
            *selected = None;
            if output.json {
                output.success(serde_json::json!({ "command": cmd, "cleared": true }))?;
            } else {
                println!("velo: ok | instrument cleared");
            }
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
            if output.json {
                if let Some(ExchangeResult::StrategyDeployed(artifact)) = &result.exchange {
                    output.success(serde_json::json!(artifact))?;
                    return Ok(());
                }
                let mut data = serde_json::to_value(&result).map_err(io::Error::other)?;
                data["simulated"] = simulated.into();
                if let Some(msg) = incomplete_error {
                    return Err(Failure::new("execution_incomplete", msg).partial(data));
                }
                output.success(data)?;
                return Ok(());
            }
            let mut out = io::stdout().lock();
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
            out.flush()?;
            if let Some(msg) = incomplete_error {
                return Err(io::Error::other(msg).into());
            }
            Ok(())
        }
        Reply::CommandError { error } if output.json => Err(error.into()),
        Reply::CommandError { error } => Err(terminal_command_error(environment, error).into()),
        Reply::DaemonInfo { .. } | Reply::ShutdownAck => Err(Failure::new(
            "ipc_error",
            "velod returned an unexpected control reply",
        )),
    }
}

fn handle_help(tokens: &[String], output: &Output) -> io::Result<bool> {
    let path = match tokens {
        [first, path @ ..] if first == "help" => path,
        _ => {
            let Some(end) = tokens
                .iter()
                .take_while(|s| *s != "--")
                .position(|s| matches!(s.as_str(), "-h" | "--help"))
            else {
                return Ok(false);
            };
            &tokens[..end]
        }
    };
    let topic = (!path.is_empty()).then(|| path.join(" "));
    let mut text = Command::render_help(topic.as_deref())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))?;
    if topic.is_none() {
        text.push_str(&format!("\n{}\nLocal helpers:\n  alias [list|<name> <cmd>]       Manage command aliases\n  unalias <name>                  Remove a saved alias", strat::HELP));
    }
    output.help(text)?;
    Ok(true)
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

enum SessionLine {
    Eof,
    InvalidUtf8,
    Text(String),
}

pub(crate) struct SessionInput {
    requests: mpsc::SyncSender<oneshot::Sender<io::Result<SessionLine>>>,
    pending: Option<oneshot::Receiver<io::Result<SessionLine>>>,
}

impl SessionInput {
    fn start() -> io::Result<Self> {
        let (tx, rx) = mpsc::sync_channel::<oneshot::Sender<io::Result<SessionLine>>>(1);
        thread::Builder::new()
            .name("velo-stdin".into())
            .spawn(move || {
                let mut stdin = io::stdin().lock();
                while let Ok(reply) = rx.recv() {
                    let mut bytes = Vec::new();
                    let line = stdin.read_until(b'\n', &mut bytes).map(|n| {
                        if n == 0 {
                            SessionLine::Eof
                        } else {
                            String::from_utf8(bytes)
                                .map_or(SessionLine::InvalidUtf8, SessionLine::Text)
                        }
                    });
                    let _ = reply.send(line);
                }
            })?;
        Ok(Self {
            requests: tx,
            pending: None,
        })
    }

    async fn read_line(&mut self) -> io::Result<SessionLine> {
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
