mod aliases;
mod daemon;
mod indicators;
mod opt;
mod output;
mod strategy_watch;

use std::{
    env,
    error::Error,
    ffi::OsString,
    io::{self, BufRead, IsTerminal, Write},
    path::{Path, PathBuf},
    process::{ExitCode, ExitStatus},
    sync::mpsc,
    thread,
    time::Duration,
};

use clap::Parser;
use tokio::sync::oneshot;
use velo_command::{
    command::{Command, StratCmd, split_repl_args},
    protocol::{CommandError, Environment, ExchangeResult, Reply, Request},
    strategy::STRATEGY_STOP_TIMEOUT,
    strategy_workspace::{resolve_workdir, strategy_names},
};

use daemon::SessionClient;

const PAPER_COMMAND_TIMEOUT: Duration = Duration::from_secs(10);
const EXCHANGE_COMMAND_TIMEOUT: Duration = Duration::from_secs(25);
const EXCHANGE_CLOSE_TIMEOUT: Duration = Duration::from_secs(40);
const NUKE_CLI_TIMEOUT: Duration =
    Duration::from_secs(STRATEGY_STOP_TIMEOUT.as_secs() + EXCHANGE_CLOSE_TIMEOUT.as_secs());

#[derive(Parser)]
#[command(
    name = "velo",
    version,
    about = "Velo HFT command-line interface and interactive REPL",
    after_help = "Lifecycle Commands:\n  start     Start or attach to velod and open an interactive REPL (velo start [OPTIONS])\n  stop      Gracefully stop the local velod daemon (velo stop [--environment <ENV>])\n  status    Show the local velod daemon status (velo status [--environment <ENV>])\n  backtest  Run headless backtest or optimizer (alias: bt; velo bt <run|opt> [OPTIONS])\n  help      Show typed trading command grammar (velo help [COMMAND])"
)]
pub(crate) struct Options {
    /// Select the velod environment (paper, testnet, mainnet, or replay).
    #[arg(long)]
    pub(crate) environment: Option<Environment>,

    /// Select an instrument for a one-shot command.
    #[arg(long, value_name = "SYMBOL")]
    pub(crate) instrument: Option<String>,

    /// Use this workspace's strategies and indicators directories.
    #[arg(long, value_name = "PATH")]
    pub(crate) workdir: Option<PathBuf>,

    /// Read a scripted session of commands from stdin without a prompt.
    #[arg(long, conflicts_with = "command")]
    pub(crate) stdin: bool,

    /// Emit raw JSON replies instead of human-readable tables.
    #[arg(long)]
    pub(crate) json: bool,

    /// Send one command. Use `velo start` for an interactive session.
    #[arg(trailing_var_arg = true, allow_hyphen_values = true, value_name = "COMMAND")]
    pub(crate) command: Vec<String>,
}

fn main() -> ExitCode {
    match try_backtest_passthrough(env::args_os().skip(1)) {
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
    let options = match Options::try_parse() {
        Ok(options) => options,
        Err(err) => {
            if matches!(
                err.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) {
                err.exit();
            }
            let raw_args: Vec<String> = env::args_os()
                .skip(1)
                .map(|a| a.to_string_lossy().into_owned())
                .collect();
            if let Some(flag) = daemon::has_removed_flag(raw_args.iter().map(String::as_str)) {
                let environment =
                    daemon::infer_environment_from_args(raw_args.iter().map(String::as_str));
                eprintln!("velo: {}", daemon::removed_flag_message(flag, environment));
                return ExitCode::from(2);
            }
            err.exit();
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("velo: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(options)) {
        Ok(status) => status,
        Err(error) => {
            eprintln!("velo: {error}");
            ExitCode::FAILURE
        }
    }
}

fn try_backtest_passthrough(
    mut args: impl Iterator<Item = OsString>,
) -> Result<Option<i32>, Box<dyn Error>> {
    let Some(first) = args.next() else {
        return Ok(None);
    };
    if first != "backtest" && first != "bt" {
        return Ok(None);
    }
    match args.next() {
        Some(sub) if sub == "run" => {
            let runner = resolve_velo_runner()?;
            let status = backtest_runner::run(&runner, args)?;
            Ok(Some(child_exit_code(status)))
        }
        Some(sub) if sub == "opt" => {
            let code = opt::run(args)?;
            Ok(Some(code))
        }
        Some(sub) if sub == "-h" || sub == "--help" => {
            println!(
                "Run a stateless headless backtest or parallel parameter optimization via velo-runner.\n\nUsage:\n  velo bt run --data-dir <dir> --strategy <file.ts> --symbols BTC,ETH [OPTIONS]\n  velo bt run --manifest run.json [--json]\n  velo bt opt --manifest run.json --param <k=spec> [OPTIONS]\n  velo backtest run --parquet <path> --from <ms> --to <ms> --strategy <file.ts> [OPTIONS]\n  velo backtest opt --parquet <path> --from <ms> --to <ms> --strategy <file.ts> --param <k=spec> [OPTIONS]"
            );
            Ok(Some(0))
        }
        _ => {
            eprintln!(
                "velo: interactive backtest mode has been removed; use `velo backtest run ...` or `velo backtest opt ...` (or `velo bt run ...` / `velo bt opt ...`)."
            );
            Ok(Some(1))
        }
    }
}

fn child_exit_code(status: ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return 128 + signal;
        }
    }
    1
}

#[cfg(windows)]
mod backtest_runner {
    use std::{
        ffi::OsString,
        io,
        path::Path,
        process::{Command, ExitStatus, Stdio},
    };

    use windows_sys::{
        Win32::System::{
            Console::{CTRL_C_EVENT, GetConsoleCP, SetConsoleCtrlHandler},
            Threading::CREATE_NO_WINDOW,
        },
        core::BOOL,
    };

    unsafe extern "system" fn ignore_ctrl_c(ctrl_type: u32) -> BOOL {
        if ctrl_type == CTRL_C_EVENT { 1 } else { 0 }
    }

    struct CtrlCGuard {
        installed: bool,
    }

    impl CtrlCGuard {
        fn install() -> Self {
            let installed = unsafe { SetConsoleCtrlHandler(Some(ignore_ctrl_c), 1) } != 0;
            Self { installed }
        }
    }

    impl Drop for CtrlCGuard {
        fn drop(&mut self) {
            if self.installed {
                unsafe { SetConsoleCtrlHandler(Some(ignore_ctrl_c), 0) };
            }
        }
    }

    pub(super) fn run(
        runner: &Path,
        args: impl Iterator<Item = OsString>,
    ) -> io::Result<ExitStatus> {
        let _ctrl_c_guard = CtrlCGuard::install();
        use std::os::windows::process::CommandExt;
        let headless = unsafe { GetConsoleCP() } == 0;
        let mut child = Command::new(runner)
            .creation_flags(if headless { CREATE_NO_WINDOW } else { 0 })
            .arg("run")
            .args(args)
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|err| {
                io::Error::new(
                    err.kind(),
                    format!("failed to execute {}: {err}", runner.display()),
                )
            })?;
        child.wait().map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("failed waiting for {}: {err}", runner.display()),
            )
        })
    }
}

#[cfg(unix)]
mod backtest_runner {
    use std::{
        ffi::OsString,
        io,
        mem::{self, MaybeUninit},
        os::unix::process::{CommandExt, ExitStatusExt},
        path::Path,
        process::{Command, ExitStatus, Stdio},
        ptr,
    };

    extern "C" fn noop_sigchld(_: libc::c_int) {}

    struct SigwaitGuard {
        wait_set: libc::sigset_t,
        old_mask: libc::sigset_t,
        prev_sigchld: libc::sigaction,
    }

    impl SigwaitGuard {
        fn install() -> io::Result<Self> {
            let mut wait_set = single_signal_set(libc::SIGINT)?;
            if unsafe { libc::sigaddset(&mut wait_set, libc::SIGCHLD) } != 0 {
                return Err(io::Error::last_os_error());
            }
            let mut prev_sigchld = MaybeUninit::<libc::sigaction>::uninit();
            let mut sigchld_action: libc::sigaction = unsafe { mem::zeroed() };
            if unsafe { libc::sigemptyset(&mut sigchld_action.sa_mask) } != 0 {
                return Err(io::Error::last_os_error());
            }
            sigchld_action.sa_flags = libc::SA_RESTART;
            sigchld_action.sa_sigaction = noop_sigchld as *const () as libc::sighandler_t;
            if unsafe { libc::sigaction(libc::SIGCHLD, &sigchld_action, prev_sigchld.as_mut_ptr()) }
                != 0
            {
                return Err(io::Error::last_os_error());
            }
            let prev_sigchld = unsafe { prev_sigchld.assume_init() };
            let mut old_mask = MaybeUninit::<libc::sigset_t>::uninit();
            let rc =
                unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &wait_set, old_mask.as_mut_ptr()) };
            if rc != 0 {
                unsafe { libc::sigaction(libc::SIGCHLD, &prev_sigchld, ptr::null_mut()) };
                return Err(io::Error::from_raw_os_error(rc));
            }
            let old_mask = unsafe { old_mask.assume_init() };
            Ok(Self {
                wait_set,
                old_mask,
                prev_sigchld,
            })
        }
    }

    impl Drop for SigwaitGuard {
        fn drop(&mut self) {
            drain_pending_signal(libc::SIGINT);
            drain_pending_signal(libc::SIGCHLD);
            unsafe { libc::sigaction(libc::SIGCHLD, &self.prev_sigchld, ptr::null_mut()) };
            unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &self.old_mask, ptr::null_mut()) };
        }
    }

    fn single_signal_set(sig: libc::c_int) -> io::Result<libc::sigset_t> {
        let mut set = MaybeUninit::<libc::sigset_t>::uninit();
        if unsafe { libc::sigemptyset(set.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut set = unsafe { set.assume_init() };
        if unsafe { libc::sigaddset(&mut set, sig) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(set)
    }

    fn drain_pending_signal(sig: libc::c_int) {
        let Ok(single) = single_signal_set(sig) else {
            return;
        };
        loop {
            let mut pending = MaybeUninit::<libc::sigset_t>::uninit();
            if unsafe { libc::sigpending(pending.as_mut_ptr()) } != 0 {
                break;
            }
            let pending = unsafe { pending.assume_init() };
            if unsafe { libc::sigismember(&pending, sig) } != 1 {
                break;
            }
            let mut drained: libc::c_int = 0;
            let rc = unsafe { libc::sigwait(&single, &mut drained) };
            if rc != 0 && rc != libc::EINTR {
                break;
            }
        }
    }

    pub(super) fn run(
        runner: &Path,
        args: impl Iterator<Item = OsString>,
    ) -> io::Result<ExitStatus> {
        let mut prev_sigint = MaybeUninit::<libc::sigaction>::uninit();
        let sigint_ignored =
            unsafe { libc::sigaction(libc::SIGINT, ptr::null(), prev_sigint.as_mut_ptr()) } == 0
                && {
                    let prev = unsafe { prev_sigint.assume_init() };
                    (prev.sa_flags & libc::SA_SIGINFO) == 0 && prev.sa_sigaction == libc::SIG_IGN
                };
        if sigint_ignored {
            return Command::new(runner)
                .arg("run")
                .args(args)
                .stdin(Stdio::inherit())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .status();
        }
        let guard = SigwaitGuard::install()?;
        let old_mask = guard.old_mask;
        let mut cmd = Command::new(runner);
        cmd.arg("run")
            .args(args)
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        unsafe {
            cmd.pre_exec(move || {
                let rc = libc::pthread_sigmask(libc::SIG_SETMASK, &old_mask, ptr::null_mut());
                if rc != 0 {
                    return Err(io::Error::from_raw_os_error(rc));
                }
                Ok(())
            });
        }
        let child = cmd.spawn()?;
        let pid = libc::pid_t::try_from(child.id())
            .map_err(|_| io::Error::other("invalid child pid"))?;
        loop {
            let mut raw_status: libc::c_int = 0;
            let waited = unsafe { libc::waitpid(pid, &mut raw_status, libc::WNOHANG) };
            if waited == pid {
                return Ok(ExitStatus::from_raw(raw_status));
            }
            if waited < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            let mut sig: libc::c_int = 0;
            let rc = unsafe { libc::sigwait(&guard.wait_set, &mut sig) };
            if rc == libc::EINTR {
                continue;
            }
            if rc != 0 {
                return Err(io::Error::from_raw_os_error(rc));
            }
            if sig == libc::SIGINT {
                unsafe { libc::kill(pid, libc::SIGINT) };
            }
        }
    }
}

#[cfg(not(any(windows, unix)))]
mod backtest_runner {
    use std::{
        ffi::OsString,
        io,
        path::Path,
        process::{Command, ExitStatus, Stdio},
    };

    pub(super) fn run(
        runner: &Path,
        args: impl Iterator<Item = OsString>,
    ) -> io::Result<ExitStatus> {
        Command::new(runner)
            .arg("run")
            .args(args)
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .status()
    }
}

pub(crate) fn resolve_velo_runner() -> io::Result<PathBuf> {
    if let Some(explicit) = env::var_os("VELO_RUNNER").filter(|v| !v.is_empty()) {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            return Ok(path);
        }
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("VELO_RUNNER points to missing binary: {}", path.display()),
        ));
    }
    let current = env::current_exe()?;
    let sibling = current.with_file_name(format!("velo-runner{}", env::consts::EXE_SUFFIX));
    if sibling.is_file() {
        return Ok(sibling);
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!(
            "Expected {}. Run 'cargo build --locked -p velo-runner' or set VELO_RUNNER.",
            sibling.display()
        ),
    ))
}

async fn run(options: Options) -> Result<ExitCode, Box<dyn Error>> {
    match daemon::parse_control_command(
        options.environment,
        options.instrument.is_some() || options.workdir.is_some(),
        &options.command,
    ) {
        Ok(Some(daemon::ControlCommand::Start(args))) => return run_start(*args, options.json).await,
        Ok(Some(daemon::ControlCommand::Stop(args))) => return daemon::run_stop(args).await,
        Ok(Some(daemon::ControlCommand::Status(args))) => return daemon::run_status(args).await,
        Ok(None) => {}
        Err(daemon::ControlParseOutcome::DisplayedHelp) => return Ok(ExitCode::SUCCESS),
        Err(daemon::ControlParseOutcome::Error(err)) => return Err(err.into()),
    }

    let environment = options.environment.unwrap_or_default();
    let workdir = options
        .workdir
        .as_deref()
        .map(resolve_workdir)
        .transpose()?;

    if options.stdin {
        return run_session(
            environment,
            options.instrument,
            workdir,
            false,
            options.json,
        )
        .await;
    }

    if options.command.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "No command specified. Run `velo start --environment {environment}` to open a session, or `velo help` for commands."
            ),
        )
        .into());
    }

    if let Some(flag) = daemon::has_removed_flag(options.command.iter().map(String::as_str)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            daemon::removed_flag_message(flag, options.environment),
        )
        .into());
    }

    // Local commands that never touch velod: help, alias, unalias, indicator, strat list.
    let joined = if options.command.len() == 1 {
        options.command[0].clone()
    } else {
        join_argv_expression(&options.command)
    };
    if handle_local_command(&joined, workdir.as_deref())? {
        return Ok(ExitCode::SUCCESS);
    }

    let cmd = parse_user_tokens(&options.command)?;
    let _info = daemon::ensure_daemon_running(environment).await?;
    let mut client = SessionClient::for_environment(environment)?;
    if let Some((poll_cmd, label)) = strategy_watch::extract_watch_command(&cmd) {
        let mut interrupt = strategy_watch::interrupt()?;
        strategy_watch::run(
            &mut client,
            environment,
            options.instrument.as_deref(),
            workdir.as_deref(),
            poll_cmd,
            &label,
            &mut interrupt,
            None,
        )
        .await?;
        return Ok(ExitCode::SUCCESS);
    }

    let mut selected = options.instrument;
    execute_one_command(
        &mut client,
        environment,
        &cmd,
        &mut selected,
        workdir.as_deref(),
        options.json,
    )
    .await?;
    Ok(ExitCode::SUCCESS)
}

async fn run_start(args: daemon::StartArgs, json: bool) -> Result<ExitCode, Box<dyn Error>> {
    let environment = args.environment;
    let info = daemon::ensure_daemon_started(&args).await?;
    {
        let mut stdout = io::stdout().lock();
        if json {
            writeln!(stdout, "{}", serde_json::to_string(&info)?)?;
        } else {
            output::write_daemon_status(&mut stdout, &info)?;
        }
        stdout.flush()?;
    }
    if args.detach || !io::stdin().is_terminal() {
        return Ok(ExitCode::SUCCESS);
    }
    let workdir = args
        .workdir
        .as_deref()
        .map(resolve_workdir)
        .transpose()?;
    run_session(environment, args.instrument, workdir, true, json).await
}

async fn run_session(
    environment: Environment,
    initial_instrument: Option<String>,
    workdir: Option<PathBuf>,
    interactive: bool,
    json: bool,
) -> Result<ExitCode, Box<dyn Error>> {
    let _info = daemon::ensure_daemon_running(environment).await?;
    let mut client = SessionClient::for_environment(environment)?;
    let mut selected = initial_instrument;
    let mut input = SessionInput::start()?;
    let mut interrupt = strategy_watch::interrupt()?;
    let mut had_error = false;

    loop {
        if interactive {
            let mut stdout = io::stdout().lock();
            match &selected {
                Some(sym) => write!(stdout, "velo[{environment}:{sym}]> ")?,
                None => write!(stdout, "velo[{environment}]> ")?,
            }
            stdout.flush()?;
        }
        let line = tokio::select! {
            biased;
            _ = interrupt.recv() => {
                if interactive {
                    println!();
                    continue;
                }
                break;
            }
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
        if handle_local_command(trimmed, workdir.as_deref())? {
            continue;
        }
        let parsed = match parse_user_line(trimmed) {
            Ok(cmd) => cmd,
            Err(err) => {
                eprintln!("velo: {err}");
                had_error = true;
                continue;
            }
        };
        if let Some((poll_cmd, label)) = strategy_watch::extract_watch_command(&parsed) {
            if let Err(err) = strategy_watch::run(
                &mut client,
                environment,
                selected.as_deref(),
                workdir.as_deref(),
                poll_cmd,
                &label,
                &mut interrupt,
                Some(&mut input),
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
            workdir.as_deref(),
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
    workdir: Option<&Path>,
    json: bool,
) -> Result<(), Box<dyn Error>> {
    if let Command::Use { clear: true, .. } = cmd {
        *selected = None;
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "velo: ok | instrument cleared")?;
        stdout.flush()?;
        return Ok(());
    }
    let req = Request {
        command: cmd.clone(),
        instrument: selected.clone(),
        workdir: workdir.map(Path::to_path_buf),
    };
    let timeout = command_timeout(environment, cmd);
    let reply = client
        .send_command(&req, timeout, is_idempotent(cmd))
        .await?;
    match reply {
        Reply::CommandResult { simulated, result } => {
            if let Command::Use { clear: false, .. } = cmd
                && let Some(ExchangeResult::Instrument(info)) = &result.exchange
            {
                *selected = Some(info.instrument.to_string());
            }
            let incomplete_error: Option<&'static str> = match &result.exchange {
                Some(ExchangeResult::CancelBatch(b))
                    if b.rejected > 0 || b.unknown > 0 || b.not_sent > 0 =>
                {
                    Some("Some cancellations did not complete")
                }
                Some(ExchangeResult::CloseBatch(b)) => {
                    let s = b.effective_summary();
                    if s.failed > 0 || s.unknown > 0 || s.unsubmitted > 0 {
                        Some("Some close orders did not complete")
                    } else {
                        None
                    }
                }
                _ => None,
            };
            let mut stdout = io::stdout().lock();
            if json {
                writeln!(stdout, "{}", serde_json::to_string(&result)?)?;
            } else {
                let status = if incomplete_error.is_some() {
                    "incomplete"
                } else {
                    command_status(environment, simulated)
                };
                writeln!(stdout, "velo: {status}")?;
                output::write_result(&mut stdout, &result)?;
            }
            stdout.flush()?;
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

fn handle_local_command(line: &str, workdir: Option<&Path>) -> io::Result<bool> {
    let mut stdout = io::stdout().lock();
    if aliases::execute_local(line, &mut stdout)? {
        return Ok(true);
    }
    if indicators::execute_local(line, workdir, &mut stdout)? {
        return Ok(true);
    }
    let tokens = split_repl_args(line).unwrap_or_default();
    if tokens.first().map(String::as_str) == Some("help") {
        let topic = tokens.get(1).map(String::as_str);
        match Command::render_help(topic) {
            Ok(text) => {
                writeln!(stdout, "{text}")?;
                if topic.is_none() {
                    writeln!(stdout, "Local helpers:")?;
                    writeln!(stdout, "  alias [list|<name> <cmd>]       Manage command aliases")?;
                    writeln!(stdout, "  unalias <name>                  Remove a saved alias")?;
                    indicators::write_help(&mut stdout)?;
                    writeln!(stdout, "  strat list                      List workspace strategies")?;
                }
                stdout.flush()?;
                return Ok(true);
            }
            Err(err) => {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, err.message));
            }
        }
    }
    if matches!(
        tokens.iter().map(String::as_str).collect::<Vec<_>>().as_slice(),
        ["strat", "list"]
    ) {
        let names = strategy_names(workdir)?;
        if names.is_empty() {
            writeln!(stdout, "No strategies found.")?;
        } else {
            for (name, _) in names {
                writeln!(stdout, "{name}")?;
            }
        }
        stdout.flush()?;
        return Ok(true);
    }
    Ok(false)
}

fn parse_user_line(line: &str) -> Result<Command, io::Error> {
    let expanded = aliases::expand(line)?;
    let effective = expanded.as_deref().unwrap_or(line);
    Command::parse_repl(effective).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))
}

fn parse_user_tokens(tokens: &[String]) -> Result<Command, io::Error> {
    if tokens.len() == 1 {
        return parse_user_line(&tokens[0]);
    }
    let joined = join_argv_expression(tokens);
    if let Some(expanded) = aliases::expand(&joined)? {
        return Command::parse_repl(&expanded)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message));
    }
    Command::parse_tokens(tokens).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.message))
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
            | Command::Replay {
                cmd: velo_command::command::ReplayCmd::Status { .. }
            }
    )
}

pub(crate) fn command_timeout(environment: Environment, cmd: &Command) -> Duration {
    match cmd {
        Command::Nuke { .. } => NUKE_CLI_TIMEOUT,
        Command::Close { all: true, .. } => EXCHANGE_CLOSE_TIMEOUT,
        _ if environment == Environment::Paper => PAPER_COMMAND_TIMEOUT,
        _ => EXCHANGE_COMMAND_TIMEOUT,
    }
}

pub(crate) fn command_status(environment: Environment, simulated: bool) -> &'static str {
    if simulated {
        match environment {
            Environment::Paper => "ok (paper)",
            Environment::Replay => "ok (replay)",
            Environment::Testnet | Environment::Mainnet => "ok (simulated)",
        }
    } else {
        "ok"
    }
}

pub(crate) fn terminal_command_error(environment: Environment, error: CommandError) -> io::Error {
    io::Error::other(format!("[{environment}:{}] {}", error.code, error.message))
}

pub(crate) struct SessionInput {
    requests: mpsc::SyncSender<oneshot::Sender<io::Result<String>>>,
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
                    let res = stdin.read_line(&mut line).map(|_| line);
                    let _ = reply.send(res);
                }
            })?;
        Ok(Self { requests: tx })
    }

    pub(crate) async fn read_line(&mut self) -> io::Result<String> {
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(tx)
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "stdin reader stopped"))?;
        rx.await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "stdin reader closed"))?
    }
}
