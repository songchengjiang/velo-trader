mod aliases;
mod daemon;
mod indicators;
mod output;
mod strategy_watch;

use std::{
    error::Error,
    io::{self, BufRead, IsTerminal, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::mpsc,
    thread,
    time::Duration,
};

use clap::Parser;
use nautilus_model::enums::OrderStatus;
use tokio::{sync::oneshot, time::timeout};
use velo_command::{
    dsl::{
        Action, BacktestCommand, COMMAND_HELP, COMMAND_HELP_NOTES, CommandHelp, ReplayCommand,
        compile, help_for_expression,
    },
    ipc::{Endpoint, connect, read_frame, write_frame},
    protocol::{
        AttachedProtectionState, CANCEL_BATCH_CONFIRM_TIMEOUT, CommandError, Environment,
        ExchangeResult, Reply, Request, ScaleOrderOutcome,
    },
    strategy::STRATEGY_STOP_TIMEOUT,
    strategy_workspace::{resolve_workdir, strategy_names, workspace_subdirectory},
};

const PAPER_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const EXCHANGE_COMMAND_TIMEOUT: Duration = Duration::from_secs(20);
const EXCHANGE_PROTECTION_TIMEOUT: Duration = Duration::from_secs(32);
const EXCHANGE_CLOSE_ALL_TIMEOUT: Duration = Duration::from_secs(40);
const INCOMPLETE_INPUT: &str = "incomplete_input";
const CLEAR_SELECTION_HELP: &str = "  use --clear     Return to account-level queries";
const ALIAS_SAVE_HELP: &str = "  alias <name> <command>  Save a local command alias";
const ALIAS_LIST_HELP: &str = "  alias list             Show saved aliases";
const ALIAS_REMOVE_HELP: &str = "  unalias <name>          Remove a saved alias";
const STRATEGY_LIST_HELP: &str =
    "  strat list                       List strategies in this workspace";

#[derive(Parser)]
#[command(
    name = "velo",
    version,
    about = "Enter commands for the local velod service",
    after_help = "Daemon control subcommands: velo start [OPTIONS], velo stop [--environment <ENV>], velo status [--environment <ENV>].\nRun velo help to list DSL commands or velo help replay for historical L2 replay."
)]
struct Options {
    /// Select the velod environment (paper, testnet, mainnet, or replay).
    #[arg(long, default_value_t)]
    environment: Environment,

    /// Select an instrument for this session or command.
    #[arg(long, value_name = "SYMBOL")]
    instrument: Option<String>,

    /// Use this workspace's strategies and indicators directories.
    #[arg(long, value_name = "PATH")]
    workdir: Option<PathBuf>,

    /// Send one command. Omit it to enter commands interactively.
    #[arg(trailing_var_arg = true, value_name = "COMMAND")]
    command: Vec<String>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run(Options::parse()).await {
        Ok(status) => status,
        Err(error) => {
            eprintln!("velo: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(options: Options) -> Result<ExitCode, Box<dyn Error>> {
    match daemon::parse_control_command(
        options.environment,
        options.instrument.is_some() || options.workdir.is_some(),
        &options.command,
    ) {
        Ok(Some(control)) => return daemon::run_control(control).await,
        Ok(None) => {}
        Err(daemon::ControlParseOutcome::DisplayedHelp) => return Ok(ExitCode::SUCCESS),
        Err(daemon::ControlParseOutcome::ClapError) => return Ok(ExitCode::from(2)),
        Err(daemon::ControlParseOutcome::Error(error)) => return Err(error.into()),
    }

    let workdir = if let Some(path) = options.workdir.as_deref() {
        let root = resolve_workdir(path).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("--workdir {}: {error}", path.display()),
            )
        })?;
        workspace_subdirectory(&root, "strategies")?;
        workspace_subdirectory(&root, "indicators")?;
        Some(root)
    } else {
        None
    };
    let workdir = workdir.as_deref();
    let mut instrument = options.instrument;
    if options.command.is_empty() {
        if let Some(requested) = instrument.as_deref() {
            let expression = "query instrument";
            let reply = send_command(
                options.environment,
                expression,
                Some(requested),
                workdir,
                command_timeout(options.environment, expression),
            )
            .await?;
            let result = match reply {
                Reply::CommandResult { result, .. } => result,
                Reply::CommandError { error } => {
                    return Err(terminal_command_error(options.environment, error).into());
                }
                Reply::DaemonInfo { .. } | Reply::ShutdownAck => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "velod returned an unexpected control reply",
                    )
                    .into());
                }
            };
            instrument = Some(confirmed_instrument(result.exchange.as_ref())?.to_owned());
        }
        Ok(run_session(options.environment, instrument, workdir).await?)
    } else {
        if let Some(watch) = execute(
            options.environment,
            &mut instrument,
            workdir,
            &options.command.join(" "),
        )
        .await?
        {
            let mut interrupt = strategy_watch::interrupt()?;
            let mut input = io::stdin()
                .is_terminal()
                .then(SessionInput::new)
                .transpose()?;
            run_watch(
                watch,
                options.environment,
                instrument.as_deref(),
                workdir,
                &mut interrupt,
                input.as_mut(),
            )
            .await?;
        }
        Ok(ExitCode::SUCCESS)
    }
}

type LineRead = oneshot::Sender<io::Result<String>>;

struct SessionInput {
    request: mpsc::Sender<LineRead>,
    pending: Option<oneshot::Receiver<io::Result<String>>>,
}

impl SessionInput {
    fn new() -> io::Result<Self> {
        let (request, reads) = mpsc::channel::<LineRead>();
        thread::Builder::new()
            .name("velo-stdin".into())
            .spawn(move || {
                let mut input = io::stdin().lock();
                for response in reads {
                    let mut line = String::new();
                    let result = input.read_line(&mut line).map(|_| line);
                    if response.send(result).is_err() {
                        break;
                    }
                }
            })?;
        Ok(Self {
            request,
            pending: None,
        })
    }

    async fn read_line(&mut self) -> io::Result<String> {
        if self.pending.is_none() {
            let (request, response) = oneshot::channel();
            self.request.send(request).map_err(io::Error::other)?;
            self.pending = Some(response);
        }
        // A signal can cancel watch while stdin is blocked. The next prompt reuses that read.
        let result = self.pending.as_mut().expect("line read requested").await;
        self.pending = None;
        result.map_err(io::Error::other)?
    }
}

async fn run_session(
    environment: Environment,
    mut instrument: Option<String>,
    workdir: Option<&Path>,
) -> io::Result<ExitCode> {
    let interactive = io::stdin().is_terminal();
    let show_prompt = interactive && io::stdout().is_terminal();
    let mut interrupt = strategy_watch::interrupt()?;
    let mut input = SessionInput::new()?;
    let mut failed = false;
    loop {
        if show_prompt {
            let mut stdout = io::stdout().lock();
            if let Some(symbol) = &instrument {
                write!(stdout, "velo[{symbol}]> ")?;
            } else {
                write!(stdout, "velo> ")?;
            }
            stdout.flush()?;
        }
        let line = tokio::select! {
            biased;
            _ = interrupt.recv() => break,
            line = input.read_line() => line?,
        };
        if line.is_empty() {
            break;
        }
        match line.trim() {
            "" => continue,
            "exit" | "quit" => break,
            expression => {
                let command = tokio::select! {
                    biased;
                    _ = interrupt.recv() => break,
                    command = execute(environment, &mut instrument, workdir, expression) => command,
                };
                let result = match command {
                    Ok(Some(watch)) => {
                        run_watch(
                            watch,
                            environment,
                            instrument.as_deref(),
                            workdir,
                            &mut interrupt,
                            Some(&mut input),
                        )
                        .await
                    }
                    Ok(None) => Ok(()),
                    Err(error) => Err(error),
                };
                if let Err(error) = result {
                    eprintln!("velo: {error}");
                    failed = true;
                }
            }
        }
    }
    Ok(if failed && !interactive {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

async fn execute(
    environment: Environment,
    instrument: &mut Option<String>,
    workdir: Option<&Path>,
    expression: &str,
) -> Result<Option<WatchCommand>, Box<dyn Error>> {
    {
        let mut stdout = io::stdout();
        if aliases::execute_local(expression, &mut stdout)?
            || indicators::execute_local(expression, workdir, &mut stdout)?
        {
            stdout.flush()?;
            return Ok(None);
        }
    }
    let expanded = aliases::expand(expression)?;
    let expression = expanded.as_deref().unwrap_or(expression);
    let mut words = expression.split_whitespace();
    let verb = words.next();
    if verb == Some("help") {
        let topic = words.next();
        if words.next().is_some() {
            return Err(
                io::Error::new(io::ErrorKind::InvalidInput, "Usage: help [command]").into(),
            );
        }
        show_help(topic)?;
        return Ok(None);
    }
    if verb.is_some_and(|verb| verb.eq_ignore_ascii_case("use")) && words.next() == Some("--clear")
    {
        if words.next().is_some() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "Usage: use --clear").into());
        }
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "velo: ok | use --clear")?;
        stdout.flush()?;
        *instrument = None;
        return Ok(None);
    }
    if verb == Some("strat") && words.next() == Some("list") {
        if words.next().is_some() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "Usage: strat list").into());
        }
        let strategies = strategy_names(workdir)?;
        let mut stdout = io::stdout().lock();
        if strategies.is_empty() {
            writeln!(stdout, "No strategies found.")?;
        }
        for (name, path) in strategies {
            let path = workdir
                .and_then(|root| path.strip_prefix(root).ok())
                .unwrap_or(&path);
            writeln!(stdout, "{name}  {}", path.display())?;
        }
        stdout.flush()?;
        return Ok(None);
    }
    if let Some(status) = strategy_watch::command(expression)? {
        return Ok(Some(WatchCommand::Strategy(status)));
    }
    if verb == Some("replay")
        && compile(expression).is_ok_and(|command| {
            matches!(
                command.action,
                Action::Replay {
                    command: ReplayCommand::Status { watch: true }
                }
            )
        })
    {
        return Ok(Some(WatchCommand::Replay));
    }
    if matches!(verb, Some("backtest" | "bt"))
        && compile(expression).is_ok_and(|command| {
            matches!(
                command.action,
                Action::Backtest {
                    command: BacktestCommand::Status { watch: true }
                }
            )
        })
    {
        return Ok(Some(WatchCommand::Backtest));
    }
    let reply = match send_command(
        environment,
        expression,
        instrument.as_deref(),
        workdir,
        command_timeout(environment, expression),
    )
    .await
    {
        Ok(reply) => reply,
        Err(transport_error) => {
            if help_for_expression(expression).is_some()
                && let Err(error) = compile(expression)
                && (error.code == INCOMPLETE_INPUT || error.code == "invalid_candle_interval")
            {
                Reply::CommandError {
                    error: error.into(),
                }
            } else {
                return Err(transport_error);
            }
        }
    };
    let (simulated, result) = match reply {
        Reply::CommandResult { simulated, result } => (simulated, result),
        Reply::CommandError { error } => {
            if (error.code == INCOMPLETE_INPUT || error.code == "invalid_candle_interval")
                && let Some(item) = help_for_expression(expression)
            {
                let mut stdout = io::stdout().lock();
                write_command_help(&mut stdout, item)?;
                stdout.flush()?;
            }
            return Err(terminal_command_error(environment, error).into());
        }
        Reply::DaemonInfo { .. } | Reply::ShutdownAck => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "velod returned an unexpected control reply",
            )
            .into());
        }
    };
    let next_instrument = if matches!(&result.command.action, Action::Use { .. }) {
        Some(confirmed_instrument(result.exchange.as_ref())?)
    } else {
        None
    };
    let incomplete = if environment == Environment::Replay
        && result.command.action.creates_order()
        && matches!(result.exchange.as_ref(), Some(ExchangeResult::Order(report)) if report.order_status == OrderStatus::Rejected)
    {
        Some("The simulated order was rejected")
    } else {
        incomplete_exchange(result.exchange.as_ref())
    };
    let status = command_status(environment, simulated, incomplete.is_some());
    let command = expression.replace(['\r', '\n'], " ");
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "velo: {status} | {command}")?;
    output::write_result(&mut stdout, &result)?;
    stdout.flush()?;
    if let Some(message) = incomplete {
        return Err(io::Error::other(message).into());
    }
    if let Some(symbol) = next_instrument {
        *instrument = Some(symbol.to_owned());
    }
    Ok(None)
}

enum WatchCommand {
    Strategy(String),
    Replay,
    Backtest,
}

async fn run_watch(
    watch: WatchCommand,
    environment: Environment,
    instrument: Option<&str>,
    workdir: Option<&Path>,
    interrupt: &mut strategy_watch::Interrupt,
    input: Option<&mut SessionInput>,
) -> Result<(), Box<dyn Error>> {
    match watch {
        WatchCommand::Strategy(expression) => {
            strategy_watch::run(
                environment,
                instrument,
                workdir,
                &expression,
                interrupt,
                input,
            )
            .await
        }
        WatchCommand::Replay => tokio::select! {
            biased;
            _ = interrupt.recv() => Ok(()),
            result = strategy_watch::quit_from_line_input(input) => Ok(result?),
            result = watch_replay(environment, workdir) => result,
        },
        WatchCommand::Backtest => tokio::select! {
            biased;
            _ = interrupt.recv() => Ok(()),
            result = strategy_watch::quit_from_line_input(input) => Ok(result?),
            result = watch_backtest(environment, workdir) => result,
        },
    }
}

async fn watch_replay(
    environment: Environment,
    workdir: Option<&Path>,
) -> Result<(), Box<dyn Error>> {
    const EXPRESSION: &str = "replay status";
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut previous: Option<velo_command::protocol::ReplayStatus> = None;
    loop {
        interval.tick().await;
        let reply = send_command(
            environment,
            EXPRESSION,
            None,
            workdir,
            command_timeout(environment, EXPRESSION),
        )
        .await?;
        let status = match reply {
            Reply::CommandResult { result, .. } => match result.exchange {
                Some(ExchangeResult::ReplayStatus(status)) => status,
                _ => return Err(io::Error::other("velod did not return replay status").into()),
            },
            Reply::CommandError { error } => {
                return Err(terminal_command_error(environment, error).into());
            }
            Reply::DaemonInfo { .. } | Reply::ShutdownAck => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "velod returned an unexpected control reply",
                )
                .into());
            }
        };
        if previous
            .as_ref()
            .is_some_and(|last| last.job_id != status.job_id)
        {
            writeln!(
                io::stdout(),
                "velo: replay job changed. Run replay status for the latest job."
            )?;
            return Ok(());
        }
        if previous.as_ref() != Some(&status) {
            let mut stdout = io::stdout().lock();
            writeln!(stdout, "velo: ok | replay status --watch")?;
            output::write_replay_status(&mut stdout, &status)?;
            stdout.flush()?;
        }
        if !status.state.is_active() {
            return Ok(());
        }
        previous = Some(status);
    }
}

async fn watch_backtest(
    environment: Environment,
    workdir: Option<&Path>,
) -> Result<(), Box<dyn Error>> {
    const EXPRESSION: &str = "backtest status";
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut previous: Option<velo_command::protocol::BacktestStatus> = None;
    loop {
        interval.tick().await;
        let reply = send_command(
            environment,
            EXPRESSION,
            None,
            workdir,
            command_timeout(environment, EXPRESSION),
        )
        .await?;
        let status = match reply {
            Reply::CommandResult { result, .. } => match result.exchange {
                Some(ExchangeResult::BacktestStatus(status)) => status,
                _ => return Err(io::Error::other("velod did not return backtest status").into()),
            },
            Reply::CommandError { error } => {
                return Err(terminal_command_error(environment, error).into());
            }
            Reply::DaemonInfo { .. } | Reply::ShutdownAck => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "velod returned an unexpected control reply",
                )
                .into());
            }
        };
        if previous
            .as_ref()
            .is_some_and(|last| last.job_id != status.job_id)
        {
            writeln!(
                io::stdout(),
                "velo: backtest job changed. Run backtest status for the latest job."
            )?;
            return Ok(());
        }
        if previous.as_ref() != Some(&status) {
            let mut stdout = io::stdout().lock();
            writeln!(stdout, "velo: ok | backtest status --watch")?;
            output::write_backtest_status(&mut stdout, &status)?;
            stdout.flush()?;
        }
        if !status.state.is_active() {
            return Ok(());
        }
        previous = Some(status);
    }
}

fn command_status(environment: Environment, simulated: bool, incomplete: bool) -> &'static str {
    match (environment, incomplete, simulated) {
        (Environment::Testnet, true, _) => "incomplete (testnet)",
        (Environment::Testnet, false, false) => "ok (testnet)",
        (Environment::Mainnet, true, true) => "incomplete (simulated)",
        (_, true, _) => "incomplete",
        (_, false, true) => "ok (simulated)",
        (_, false, false) => "ok",
    }
}

fn terminal_command_error(environment: Environment, mut error: CommandError) -> CommandError {
    if environment == Environment::Mainnet {
        match error.code.as_str() {
            "mainnet_execution_required" => {
                error.code = "execution_required".into();
                error.message = "Order and account commands require velod with --execute".into();
            }
            "mainnet_account_not_configured" => error.code = "account_not_configured".into(),
            _ => {}
        }
        error.message = error
            .message
            .replace("--environment mainnet ", "")
            .replace("Hyperliquid mainnet ", "Hyperliquid ")
            .replace("Hyperliquid Mainnet ", "Hyperliquid ");
    }
    error
}

fn confirmed_instrument(exchange: Option<&ExchangeResult>) -> io::Result<&str> {
    match exchange {
        Some(ExchangeResult::Instrument(info))
            if !info.symbol.is_empty()
                && !info
                    .symbol
                    .chars()
                    .any(|ch| ch.is_control() || ch.is_whitespace()) =>
        {
            Ok(&info.symbol)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "velod did not confirm an instrument",
        )),
    }
}

fn command_timeout(environment: Environment, expression: &str) -> Duration {
    let mut command = expression.split_whitespace();
    if command
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("strat"))
        && command
            .next()
            .is_some_and(|word| word.eq_ignore_ascii_case("stop"))
    {
        return STRATEGY_STOP_TIMEOUT + Duration::from_secs(1);
    }
    if matches!(compile(expression).map(|command| command.action), Ok(Action::CancelAll)) {
        return CANCEL_BATCH_CONFIRM_TIMEOUT + Duration::from_secs(5);
    }
    if environment == Environment::Paper {
        return PAPER_COMMAND_TIMEOUT;
    }
    let mut words = expression.split_whitespace();
    match words.next() {
        Some("protect") => EXCHANGE_PROTECTION_TIMEOUT,
        Some("close") if words.next() == Some("all") => EXCHANGE_CLOSE_ALL_TIMEOUT,
        Some("buy" | "sell" | "market" | "limit")
            if words.any(|word| {
                matches!(word, "sl" | "tp") || word.starts_with("sl(") || word.starts_with("tp(")
            }) =>
        {
            EXCHANGE_PROTECTION_TIMEOUT
        }
        _ => EXCHANGE_COMMAND_TIMEOUT,
    }
}

fn incomplete_exchange(exchange: Option<&ExchangeResult>) -> Option<&'static str> {
    match exchange {
        Some(ExchangeResult::Scale(result))
            if result
                .orders
                .iter()
                .any(|order| matches!(order.outcome, ScaleOrderOutcome::Unknown(_))) =>
        {
            Some(
                "Some scale orders are unconfirmed. Run 'query order <CLOID>' for each unknown order.",
            )
        }
        Some(ExchangeResult::Scale(result))
            if result
                .orders
                .iter()
                .any(|order| matches!(order.outcome, ScaleOrderOutcome::Rejected(_))) =>
        {
            Some("Some scale orders were rejected")
        }
        Some(ExchangeResult::CancelBatch(batch))
            if batch.rejected > 0 || batch.unknown > 0 || batch.not_sent > 0 =>
        {
            Some("Some cancellations did not complete")
        }
        Some(ExchangeResult::CloseBatch(batch))
            if batch.items.iter().any(|item| item.outcome.is_incomplete()) =>
        {
            Some(
                "Some close orders are incomplete. Run 'query positions for <symbol>' and verify any unknown order before retrying.",
            )
        }
        Some(ExchangeResult::Protection(legs))
            if legs.len() != 2
                || legs.iter().any(|leg| {
                    leg.error.is_some()
                        || leg.order.as_ref().is_none_or(|order| {
                            matches!(
                                order.order_status,
                                OrderStatus::Denied | OrderStatus::Rejected
                            )
                        })
                }) =>
        {
            Some("Some protection orders did not complete")
        }
        Some(ExchangeResult::ProtectedEntry(result))
            if result.entry_error.is_some()
                || result.entry.as_ref().is_none_or(|order| {
                    matches!(
                        order.order_status,
                        OrderStatus::Denied | OrderStatus::Rejected
                    )
                })
                || result.legs.iter().any(|leg| {
                    matches!(
                        leg.state,
                        AttachedProtectionState::Rejected | AttachedProtectionState::Unknown
                    )
                }) =>
        {
            Some("The entry or its protection could not be confirmed")
        }
        _ => None,
    }
}

fn show_help(topic: Option<&str>) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    match topic {
        None => {
            writeln!(stdout, "DSL commands")?;
            for item in COMMAND_HELP {
                writeln!(stdout, "  {}", item.syntax)?;
                if let Some(example) = item.examples.first() {
                    writeln!(stdout, "    Example  {example}")?;
                }
            }
            writeln!(stdout, "\nSession commands")?;
            writeln!(stdout, "  help [command]  Show usage and examples")?;
            writeln!(stdout, "{CLEAR_SELECTION_HELP}")?;
            writeln!(stdout, "{ALIAS_SAVE_HELP}")?;
            writeln!(stdout, "{ALIAS_LIST_HELP}")?;
            writeln!(stdout, "{ALIAS_REMOVE_HELP}")?;
            writeln!(stdout, "{STRATEGY_LIST_HELP}")?;
            indicators::write_help(&mut stdout)?;
            writeln!(stdout, "  exit or quit    Close the CLI")?;
            writeln!(stdout, "\nSyntax notes")?;
            for note in COMMAND_HELP_NOTES {
                writeln!(stdout, "  {note}")?;
            }
        }
        Some("help") => writeln!(stdout, "help [command]  Show usage and examples")?,
        Some("alias") => {
            writeln!(stdout, "{ALIAS_SAVE_HELP}")?;
            writeln!(stdout, "{ALIAS_LIST_HELP}")?;
            writeln!(stdout, "Examples")?;
            writeln!(stdout, "  alias etc20 buy 20% for ETC")?;
            writeln!(stdout, "  etc20")?;
        }
        Some("unalias") => writeln!(stdout, "{ALIAS_REMOVE_HELP}")?,
        Some("indicator") => indicators::write_help(&mut stdout)?,
        Some("exit" | "quit") => writeln!(stdout, "exit or quit  Close the CLI")?,
        Some(name) => {
            let item = COMMAND_HELP
                .iter()
                .find(|item| item.name == name)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("Unknown command {name:?}. Type help to list commands"),
                    )
                })?;
            write_command_help(&mut stdout, item)?;
        }
    }
    stdout.flush()
}

fn write_command_help(stdout: &mut impl Write, item: &CommandHelp) -> io::Result<()> {
    writeln!(stdout, "{}", item.description)?;
    writeln!(stdout, "  {}", item.syntax)?;
    writeln!(stdout, "Examples")?;
    for example in item.examples {
        writeln!(stdout, "  {example}")?;
    }
    if item.name == "use" {
        writeln!(stdout, "{CLEAR_SELECTION_HELP}")?;
    }
    if item.name == "strat" {
        writeln!(stdout, "{STRATEGY_LIST_HELP}")?;
    }
    Ok(())
}

fn is_offline_incomplete_input(expression: &str) -> bool {
    help_for_expression(expression).is_some()
        && matches!(
            compile(expression),
            Err(error) if error.code == INCOMPLETE_INPUT || error.code == "invalid_candle_interval"
        )
}

async fn send_command(
    environment: Environment,
    expression: &str,
    instrument: Option<&str>,
    workdir: Option<&Path>,
    command_timeout: Duration,
) -> Result<Reply, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(environment)?;
    let request = Request {
        expression: expression.to_owned(),
        instrument: instrument.map(str::to_owned),
        workdir: workdir.map(Path::to_path_buf),
    };

    // Connect-first-then-spawn ("先连后启"): attach directly if velod is already running.
    let mut stream = match connect(&endpoint).await {
        Ok(stream) => stream,
        Err(error) if daemon::is_not_running_error(&error) => {
            if is_offline_incomplete_input(expression) || !daemon::supports_auto_start(environment)
            {
                return Err(io::Error::new(
                    error.kind(),
                    format!("could not connect to velod: {error}"),
                )
                .into());
            }
            daemon::ensure_auto_started(environment).await?;
            connect(&endpoint).await.map_err(|err| {
                io::Error::new(err.kind(), format!("could not connect to velod: {err}"))
            })?
        }
        Err(error)
            if daemon::is_pipe_busy_error(&error) && daemon::supports_auto_start(environment) =>
        {
            if daemon::wait_for_existing_ready(&endpoint, environment)
                .await?
                .is_none()
            {
                if is_offline_incomplete_input(expression) {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("could not connect to velod: {error}"),
                    )
                    .into());
                }
                daemon::ensure_auto_started(environment).await?;
            }
            connect(&endpoint).await.map_err(|err| {
                io::Error::new(err.kind(), format!("could not connect to velod: {err}"))
            })?
        }
        Err(error) => {
            return Err(io::Error::new(
                error.kind(),
                format!("could not connect to velod: {error}"),
            )
            .into());
        }
    };

    timeout(command_timeout, async {
        write_frame(&mut stream, &request).await?;
        read_frame(&mut stream).await?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "velod closed the connection without a reply",
            )
            .into()
        })
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "velod did not reply within {} seconds",
                command_timeout.as_secs()
            ),
        )
    })?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_default_and_explicit_routes_and_forwards_dsl() {
        let defaults = Options::try_parse_from(["velo"]).unwrap();
        assert_eq!(defaults.environment, Environment::Paper);
        assert!(defaults.instrument.is_none());
        assert!(defaults.workdir.is_none());
        assert!(defaults.command.is_empty());

        let one_shot = Options::try_parse_from(["velo", "limit buy 500$ at 50000"]).unwrap();
        assert_eq!(one_shot.command.join(" "), "limit buy 500$ at 50000");

        let options =
            Options::try_parse_from(["velo", "--environment", "testnet", "nuke", "--all"]).unwrap();
        assert_eq!(options.environment, Environment::Testnet);
        assert_eq!(options.command.join(" "), "nuke --all");
        let clear = Options::try_parse_from(["velo", "use", "--clear"]).unwrap();
        assert_eq!(clear.command.join(" "), "use --clear");
        let mainnet = Options::try_parse_from([
            "velo",
            "--environment",
            "mainnet",
            "--instrument",
            "ETH",
            "query",
            "quote",
        ])
        .unwrap();
        assert_eq!(mainnet.environment, Environment::Mainnet);
        assert_eq!(mainnet.instrument.as_deref(), Some("ETH"));
        assert_eq!(mainnet.command.join(" "), "query quote");
        let scoped =
            Options::try_parse_from(["velo", "--instrument", "ETH", "query", "quote"]).unwrap();
        assert_eq!(scoped.instrument.as_deref(), Some("ETH"));
        assert_eq!(scoped.command.join(" "), "query quote");
        let workspace =
            Options::try_parse_from(["velo", "--workdir", "my workspace", "strat", "list"])
                .unwrap();
        assert_eq!(
            workspace.workdir.as_deref(),
            Some(Path::new("my workspace"))
        );
        assert_eq!(workspace.command.join(" "), "strat list");
        assert!(Options::try_parse_from(["velo", "--environment", "unknown", "query"]).is_err());
        assert!(Options::try_parse_from(["velo", "--data-dir", "velo data"]).is_err());
    }

    #[test]
    fn confirmed_selection_requires_a_usable_venue_symbol() {
        use nautilus_model::{
            identifiers::InstrumentId,
            types::{Price, Quantity},
        };
        use velo_command::protocol::{InstrumentInfo, MarketProduct};

        let info = InstrumentInfo {
            symbol: "ETH".into(),
            instrument: InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
            product: MarketProduct::Perpetual,
            price_increment: Price::from("0.1"),
            size_increment: Quantity::from("0.001"),
        };
        let invalid = ExchangeResult::Instrument(InstrumentInfo {
            symbol: "ETH\n".into(),
            ..info.clone()
        });
        assert_eq!(
            confirmed_instrument(Some(&ExchangeResult::Instrument(info))).unwrap(),
            "ETH"
        );
        assert!(confirmed_instrument(Some(&invalid)).is_err());
        assert!(confirmed_instrument(None).is_err());
    }

    #[test]
    fn exchange_protection_commands_get_the_longer_timeout() {
        for expression in [
            "buy 500$ tp 4%",
            "limit buy 500$ at 50000 sl 2%",
            "buy 500$ sl 49000",
            "limit buy 500$ at 50000 tp 53000",
            "protect sl 5% tp 10%",
            "protect stop 49000 take 53000",
        ] {
            assert_eq!(
                command_timeout(Environment::Paper, expression),
                PAPER_COMMAND_TIMEOUT
            );
            for environment in [Environment::Testnet, Environment::Mainnet] {
                assert_eq!(
                    command_timeout(environment, expression),
                    EXCHANGE_PROTECTION_TIMEOUT
                );
            }
        }
        for environment in [Environment::Testnet, Environment::Mainnet] {
            assert_eq!(
                command_timeout(environment, "sell 0.010"),
                EXCHANGE_COMMAND_TIMEOUT
            );
        }
    }

    #[test]
    fn exchange_close_all_has_time_to_process_multiple_markets() {
        for expression in ["close all", "close all for BTC"] {
            assert_eq!(
                command_timeout(Environment::Paper, expression),
                PAPER_COMMAND_TIMEOUT,
            );
            for environment in [Environment::Testnet, Environment::Mainnet] {
                assert_eq!(
                    command_timeout(environment, expression),
                    EXCHANGE_CLOSE_ALL_TIMEOUT,
                );
            }
        }
    }

    #[test]
    fn strategy_stop_waits_for_daemon_cleanup_in_all_environments() {
        for environment in [
            Environment::Paper,
            Environment::Testnet,
            Environment::Mainnet,
        ] {
            assert!(
                command_timeout(environment, "strat stop order_preview") > STRATEGY_STOP_TIMEOUT
            );
        }
    }

    #[test]
    fn mainnet_status_uses_neutral_labels_and_keeps_simulation_visible() {
        assert_eq!(command_status(Environment::Mainnet, false, false), "ok");
        assert_eq!(
            command_status(Environment::Mainnet, true, false),
            "ok (simulated)"
        );
        assert_eq!(
            command_status(Environment::Mainnet, false, true),
            "incomplete"
        );
        assert_eq!(
            command_status(Environment::Mainnet, true, true),
            "incomplete (simulated)"
        );
        assert_eq!(
            command_status(Environment::Testnet, false, false),
            "ok (testnet)"
        );
        assert_eq!(
            command_status(Environment::Testnet, true, false),
            "ok (simulated)"
        );
        assert_eq!(command_status(Environment::Paper, false, false), "ok");
    }

    #[test]
    fn terminal_errors_keep_actionable_guidance_without_the_mainnet_label() {
        for (code, message, expected) in [
            (
                "mainnet_execution_required",
                "Mainnet order and account commands require velod --environment mainnet --execute",
                "execution_required: Order and account commands require velod with --execute",
            ),
            (
                "mainnet_account_not_configured",
                "Start velod with --environment mainnet --execute to query the Hyperliquid account",
                "account_not_configured: Start velod with --execute to query the Hyperliquid account",
            ),
            (
                "market_data_unavailable",
                "A fresh Hyperliquid mainnet quote is unavailable for this instrument",
                "market_data_unavailable: A fresh Hyperliquid quote is unavailable for this instrument",
            ),
        ] {
            let error =
                terminal_command_error(Environment::Mainnet, CommandError::new(code, message));
            assert_eq!(error.to_string(), expected);
        }
        let error = terminal_command_error(
            Environment::Testnet,
            CommandError::new(
                "execution_unavailable",
                "Risk controls require velod --environment testnet --execute",
            ),
        );
        assert_eq!(
            error.to_string(),
            "execution_unavailable: Risk controls require velod --environment testnet --execute"
        );
    }
}
