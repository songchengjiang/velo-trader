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
use nautilus_model::enums::OrderStatus;
use tokio::{sync::oneshot, time::timeout};
#[cfg(test)]
use velo_command::ipc::read_frame;
use velo_command::{
    dsl::{
        Action, COMMAND_HELP, COMMAND_HELP_NOTES, CommandHelp, ReplayCommand, StrategyCommand,
        compile, help_for_expression,
    },
    ipc::{Endpoint, connect, write_frame},
    protocol::{
        AttachedProtectionState, CANCEL_BATCH_CONFIRM_TIMEOUT, CommandError, CommandResult,
        DaemonInfo, Environment, ExchangeResult, GuardedCommandRequest, IpcRequest, Reply, Request,
        ScaleOrderOutcome, is_incomplete_close_order,
    },
    strategy::{HANDOVER_CLI_TIMEOUT, STRATEGY_STOP_TIMEOUT},
    strategy_workspace::{resolve_workdir, strategy_names, workspace_subdirectory},
};

const PAPER_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const EXCHANGE_COMMAND_TIMEOUT: Duration = Duration::from_secs(20);
const EXCHANGE_PROTECTION_TIMEOUT: Duration = Duration::from_secs(32);
const EXCHANGE_CLOSE_TIMEOUT: Duration = Duration::from_secs(40);
const ACCOUNT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(40);
const NUKE_CLI_TIMEOUT: Duration =
    Duration::from_secs(STRATEGY_STOP_TIMEOUT.as_secs() + EXCHANGE_CLOSE_TIMEOUT.as_secs());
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
    after_help = "Commands:\n  start     Start or attach to velod and open a session on a terminal (velo start [OPTIONS])\n  stop      Gracefully stop the local velod daemon (velo stop [--environment <ENV>])\n  status    Show the local velod daemon status (velo status [--environment <ENV>])\n  backtest  Run headless backtest or optimizer (alias: bt; velo bt <run|opt> [OPTIONS])\n  help      List built-in DSL commands (velo help [COMMAND])"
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

    /// Read a session of DSL commands from stdin without a prompt.
    #[arg(long, conflicts_with = "command")]
    pub(crate) stdin: bool,

    /// Send one command. Use `velo start` for an interactive session.
    #[arg(trailing_var_arg = true, value_name = "COMMAND")]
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
            if daemon::has_removed_execute_flag(raw_args.iter().map(String::as_str)) {
                let environment =
                    daemon::infer_environment_from_args(raw_args.iter().map(String::as_str));
                eprintln!("velo: {}", daemon::removed_execute_message(environment));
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
                "Run a stateless headless backtest or parallel parameter optimization via velo-runner.\n\nUsage:\n  velo bt run --data-dir <dir> --strategy <file.ts> --symbols BTC,ETH [OPTIONS]\n  velo bt run --manifest run.json [--json]\n  velo bt opt --manifest run.json --param <k=spec> [OPTIONS]\n  velo backtest run --parquet <path> [--funding-catalog <dir>] --from <ms> --to <ms> --strategy <file.ts> [OPTIONS]\n  velo backtest opt --parquet <path> [--funding-catalog <dir>] --from <ms> --to <ms> --strategy <file.ts> --param <k=spec> [OPTIONS]\n  velo bt run --parquet <path> [--funding-catalog <dir>] --from <ms> --to <ms> --strategy <file.ts> [OPTIONS]\n  velo bt opt --parquet <path> [--funding-catalog <dir>] --from <ms> --to <ms> --strategy <file.ts> --param <k=spec> [OPTIONS]\n\nRun `velo backtest run --help` or `velo backtest opt --help` for full option details."
            );
            Ok(Some(0))
        }
        _ => {
            eprintln!(
                "velo: interactive backtest mode has been removed; use `velo backtest run ...` or `velo backtest opt ...` (or `velo bt run ...` / `velo bt opt ...`). Run `velo backtest --help` for options."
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
            // SAFETY: `ignore_ctrl_c` matches `PHANDLER_ROUTINE` and touches no Rust state.
            // Unlike `SetConsoleCtrlHandler(None, 1)`, a custom handler is not inherited by
            // child processes, so `velo-runner` still receives `CTRL_C_EVENT` normally while
            // `velo` stays alive to wait for and propagate `velo-runner`'s exit code.
            let installed = unsafe { SetConsoleCtrlHandler(Some(ignore_ctrl_c), 1) } != 0;
            Self { installed }
        }
    }

    impl Drop for CtrlCGuard {
        fn drop(&mut self) {
            if self.installed {
                // SAFETY: Removes the exact handler function installed by `CtrlCGuard::install`.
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
        // SAFETY: GetConsoleCP takes no arguments. Inherit an existing console
        // for Ctrl+C propagation, never allocate a new console when headless.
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

    // Minimal handler so Linux and macOS queue `SIGCHLD` for `sigwait` instead of discarding it
    // as default-ignored.
    extern "C" fn noop_sigchld(_: libc::c_int) {}

    struct SigwaitGuard {
        wait_set: libc::sigset_t,
        old_mask: libc::sigset_t,
        prev_sigchld: libc::sigaction,
    }

    impl SigwaitGuard {
        fn install() -> io::Result<Self> {
            let mut wait_set = single_signal_set(libc::SIGINT)?;
            // SAFETY: `wait_set` is initialized and `SIGCHLD` is a valid signal number.
            if unsafe { libc::sigaddset(&mut wait_set, libc::SIGCHLD) } != 0 {
                return Err(io::Error::last_os_error());
            }

            let mut prev_sigchld = MaybeUninit::<libc::sigaction>::uninit();
            // SAFETY: Zero-initializing `libc::sigaction` is valid across Unix platforms,
            // including targets with extra platform fields such as `sa_restorer`.
            let mut sigchld_action: libc::sigaction = unsafe { mem::zeroed() };
            // SAFETY: `sigchld_action.sa_mask` points to valid `sigset_t` storage.
            if unsafe { libc::sigemptyset(&mut sigchld_action.sa_mask) } != 0 {
                return Err(io::Error::last_os_error());
            }
            sigchld_action.sa_flags = libc::SA_RESTART;
            sigchld_action.sa_sigaction = noop_sigchld as *const () as libc::sighandler_t;
            // SAFETY: `sigchld_action` is fully initialized and `prev_sigchld` is writable.
            if unsafe { libc::sigaction(libc::SIGCHLD, &sigchld_action, prev_sigchld.as_mut_ptr()) }
                != 0
            {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `sigaction` succeeded and initialized `prev_sigchld`.
            let prev_sigchld = unsafe { prev_sigchld.assume_init() };

            let mut old_mask = MaybeUninit::<libc::sigset_t>::uninit();
            // SAFETY: `wait_set` is initialized and `old_mask` is writable.
            let rc =
                unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &wait_set, old_mask.as_mut_ptr()) };
            if rc != 0 {
                // SAFETY: Restore `prev_sigchld` before propagating the error.
                unsafe { libc::sigaction(libc::SIGCHLD, &prev_sigchld, ptr::null_mut()) };
                return Err(io::Error::from_raw_os_error(rc));
            }
            // SAFETY: `pthread_sigmask` succeeded and initialized `old_mask`.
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
            // Drain any pending `SIGINT` / `SIGCHLD` that arrived after reaping (or before spawn
            // failure) so restoring `old_mask` cannot terminate `velo` after capturing the
            // runner's exit status.
            drain_pending_signal(libc::SIGINT);
            drain_pending_signal(libc::SIGCHLD);
            // SAFETY: `prev_sigchld` was retrieved from `sigaction(SIGCHLD, ...)` in `install`.
            unsafe { libc::sigaction(libc::SIGCHLD, &self.prev_sigchld, ptr::null_mut()) };
            // SAFETY: `old_mask` was retrieved from `pthread_sigmask` in `install`.
            unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &self.old_mask, ptr::null_mut()) };
        }
    }

    fn single_signal_set(sig: libc::c_int) -> io::Result<libc::sigset_t> {
        let mut set = MaybeUninit::<libc::sigset_t>::uninit();
        // SAFETY: `set` points to valid `sigset_t` storage.
        if unsafe { libc::sigemptyset(set.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `set` was initialized by `sigemptyset`.
        let mut set = unsafe { set.assume_init() };
        // SAFETY: `set` is initialized and `sig` is a valid signal number.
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
            // SAFETY: `pending` points to writable `sigset_t` storage.
            if unsafe { libc::sigpending(pending.as_mut_ptr()) } != 0 {
                break;
            }
            // SAFETY: `sigpending` succeeded and initialized `pending`.
            let pending = unsafe { pending.assume_init() };
            // SAFETY: `pending` is initialized and `sig` is a valid signal number.
            if unsafe { libc::sigismember(&pending, sig) } != 1 {
                break;
            }
            let mut drained: libc::c_int = 0;
            // SAFETY: `sig` is blocked on this single main thread and reported pending by
            // `sigpending`, so `sigwait` consumes it immediately without blocking.
            let rc = unsafe { libc::sigwait(&single, &mut drained) };
            if rc != 0 && rc != libc::EINTR {
                break;
            }
        }
    }

    fn spawn_and_wait_default(
        runner: &Path,
        args: impl Iterator<Item = OsString>,
    ) -> io::Result<ExitStatus> {
        let mut child = Command::new(runner)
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

    pub(super) fn run(
        runner: &Path,
        args: impl Iterator<Item = OsString>,
    ) -> io::Result<ExitStatus> {
        let mut prev_sigint = MaybeUninit::<libc::sigaction>::uninit();
        // SAFETY: `prev_sigint` points to writable `sigaction` storage.
        let sigint_ignored =
            unsafe { libc::sigaction(libc::SIGINT, ptr::null(), prev_sigint.as_mut_ptr()) } == 0
                && {
                    // SAFETY: `sigaction` succeeded and initialized `prev_sigint`.
                    let prev = unsafe { prev_sigint.assume_init() };
                    (prev.sa_flags & libc::SA_SIGINFO) == 0 && prev.sa_sigaction == libc::SIG_IGN
                };
        if sigint_ignored {
            return spawn_and_wait_default(runner, args);
        }

        let guard = SigwaitGuard::install()?;
        let old_mask = guard.old_mask;

        let mut cmd = Command::new(runner);
        cmd.arg("run")
            .args(args)
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        // SAFETY: `pthread_sigmask` is async-signal-safe per POSIX `signal-safety(7)` and
        // restores the exact original signal mask in the child before `execve`; `SIGCHLD`
        // resets to `SIG_DFL` automatically across `execve`.
        unsafe {
            cmd.pre_exec(move || {
                let rc = libc::pthread_sigmask(libc::SIG_SETMASK, &old_mask, ptr::null_mut());
                if rc != 0 {
                    return Err(io::Error::from_raw_os_error(rc));
                }
                Ok(())
            });
        }

        let child = cmd.spawn().map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("failed to execute {}: {err}", runner.display()),
            )
        })?;
        let pid = libc::pid_t::try_from(child.id()).map_err(|_| {
            io::Error::other(format!(
                "invalid child pid {} for {}",
                child.id(),
                runner.display()
            ))
        })?;
        if pid <= 0 {
            return Err(io::Error::other(format!(
                "invalid child pid {pid} for {}",
                runner.display()
            )));
        }

        loop {
            let mut raw_status: libc::c_int = 0;
            // SAFETY: `pid > 0` is our unreaped child process and `raw_status` is writable.
            let waited = unsafe { libc::waitpid(pid, &mut raw_status, libc::WNOHANG) };
            if waited == pid {
                return Ok(ExitStatus::from_raw(raw_status));
            }
            if waited < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(io::Error::new(
                    err.kind(),
                    format!("failed waiting for {}: {err}", runner.display()),
                ));
            }

            // `waited == 0`: child is guaranteed unreaped (alive or zombie), so the kernel
            // cannot recycle `pid` before our next `waitpid`. Forwarding `SIGINT` here in
            // normal main-thread context eliminates both PID-reuse races and signal-handler
            // `errno` hazards.
            let mut sig: libc::c_int = 0;
            // SAFETY: `guard.wait_set` contains only blocked signals `{SIGINT, SIGCHLD}` and
            // `sig` is writable.
            let rc = unsafe { libc::sigwait(&guard.wait_set, &mut sig) };
            if rc == libc::EINTR {
                continue;
            }
            if rc != 0 {
                let err = io::Error::from_raw_os_error(rc);
                return Err(io::Error::new(
                    err.kind(),
                    format!("failed waiting for {}: {err}", runner.display()),
                ));
            }
            if sig == libc::SIGINT {
                // SAFETY: `pid > 0` is guaranteed unreaped and this runs on the main thread.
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
        let mut child = Command::new(runner)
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
            "Expected {}. Run 'cargo build --locked -p velo-runner' with the same target directory and profile as velo, or set VELO_RUNNER.",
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
        Ok(Some(daemon::ControlCommand::Start(args))) => return run_start(*args).await,
        Ok(Some(daemon::ControlCommand::Stop(args))) => return daemon::run_stop(args).await,
        Ok(Some(daemon::ControlCommand::Status(args))) => return daemon::run_status(args).await,
        Ok(None) => {}
        Err(daemon::ControlParseOutcome::DisplayedHelp) => return Ok(ExitCode::SUCCESS),
        Err(daemon::ControlParseOutcome::ClapError) => return Ok(ExitCode::from(2)),
        Err(daemon::ControlParseOutcome::Error(error)) => return Err(error.into()),
    }

    if options.stdin {
        let environment = options.environment.unwrap_or_default();
        let workdir = resolve_session_workdir(options.workdir.as_deref())?;
        let endpoint = Endpoint::for_environment(environment)?;
        let instrument = initial_instrument(
            &endpoint,
            environment,
            workdir.as_deref(),
            options.instrument.as_deref(),
        )
        .await?;
        return Ok(run_session(environment, instrument, workdir.as_deref(), None).await?);
    }
    if options.command.is_empty() {
        let environment = options.environment.unwrap_or_default();
        eprintln!(
            "velo: missing command. Run `velo start --environment {environment}` for an interactive session, or `velo --help` for usage."
        );
        return Ok(ExitCode::from(2));
    }
    let expression = options.command.join(" ");
    reject_indirect_connect(&expression, options.environment)?;
    let environment = options.environment.unwrap_or_default();
    let workdir = resolve_session_workdir(options.workdir.as_deref())?;
    let workdir = workdir.as_deref();
    let mut instrument = options.instrument;
    let mut live_connected = false;
    if let Some(watch) = execute(
        environment,
        &mut instrument,
        &mut live_connected,
        workdir,
        None,
        None,
        &expression,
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
            environment,
            instrument.as_deref(),
            workdir,
            &mut interrupt,
            input.as_mut(),
        )
        .await?;
    }
    Ok(ExitCode::SUCCESS)
}

fn resolve_session_workdir(workdir: Option<&Path>) -> io::Result<Option<PathBuf>> {
    workdir
        .map(|path| {
            let root = resolve_workdir(path).map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("--workdir {}: {error}", path.display()),
                )
            })?;
            workspace_subdirectory(&root, "strategies")?;
            workspace_subdirectory(&root, "indicators")?;
            Ok(root)
        })
        .transpose()
}

fn session_instrument(
    environment: Environment,
    exchange: Option<&ExchangeResult>,
) -> io::Result<String> {
    let symbol = confirmed_instrument(exchange)?;
    // A new catalog can reuse an alias. Pin each replay window to a canonical ID.
    if environment == Environment::Replay
        && let Some(ExchangeResult::Instrument(info)) = exchange
    {
        return Ok(info.instrument.to_string());
    }
    Ok(symbol.to_owned())
}

async fn initial_instrument(
    endpoint: &Endpoint,
    environment: Environment,
    workdir: Option<&Path>,
    requested: Option<&str>,
) -> Result<Option<String>, Box<dyn Error>> {
    let mut instrument = None;
    if let Some(requested) = requested {
        let expression = "query instrument";
        let reply = send_command_on_endpoint(
            endpoint,
            false,
            environment,
            expression,
            Some(requested),
            workdir,
            None,
            command_timeout(environment, expression),
        )
        .await?;
        let result = match reply {
            Reply::CommandResult { result, .. } => result,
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
        instrument = Some(session_instrument(environment, result.exchange.as_ref())?);
    }

    Ok(instrument)
}

async fn run_start(args: daemon::StartArgs) -> Result<ExitCode, Box<dyn Error>> {
    daemon::validate_start_args(&args)?;
    let workdir = resolve_session_workdir(args.workdir.as_deref())?;
    let workdir = workdir.as_deref();
    let interactive = !args.detach && io::stdin().is_terminal() && io::stdout().is_terminal();
    let environment = args.environment;
    let endpoint = Endpoint::for_environment(environment)?;
    let (mut info, freshly_started) = daemon::prepare_start(&endpoint, &args).await?;

    let instrument =
        initial_instrument(&endpoint, environment, workdir, args.instrument.as_deref()).await?;

    if args.connect {
        (info, _) = connect_execution(&endpoint, &info, ACCOUNT_CONNECTION_TIMEOUT).await?;
        daemon::check_connected_settings(&info, &args)?;
    }
    {
        let mut stdout = io::stdout().lock();
        daemon::write_start_status(&mut stdout, &info, freshly_started)?;
        stdout.flush()?;
    }
    if interactive {
        return Ok(run_session(environment, instrument, workdir, Some((&args, &info))).await?);
    }
    Ok(ExitCode::SUCCESS)
}

async fn connect_execution(
    endpoint: &Endpoint,
    ready: &DaemonInfo,
    command_timeout: Duration,
) -> Result<(DaemonInfo, CommandResult), Box<dyn Error>> {
    let environment = ready.environment;
    let reuse_live = ready.is_live_execution_enabled();
    // The daemon confirms reuse under its transition lock and applies startup presets only
    // when bringing up a new live host.
    let reply = send_command_on_endpoint(
        endpoint,
        false,
        environment,
        "connect",
        None,
        None,
        reuse_live.then_some(true),
        command_timeout,
    )
    .await
    .map_err(|error| {
        io::Error::other(format!(
            "{error}. Run `velo status --environment {environment}` to verify the daemon's state."
        ))
    })?;
    let result = match reply {
        Reply::CommandResult {
            simulated: false,
            result,
        } if matches!(
            result.exchange.as_ref(),
            Some(ExchangeResult::AccountConnection(status))
                if status.connected && status.environment == environment
                    && (!reuse_live || status.already_in_state)
        ) =>
        {
            result
        }
        Reply::CommandError { error } => {
            return Err(terminal_command_error(environment, error).into());
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "velod did not confirm the live account connection",
            )
            .into());
        }
    };
    match daemon::query_daemon_info(endpoint, Duration::from_secs(5)).await? {
        daemon::DaemonProbe::Ready(info)
            if info.pid == ready.pid
                && info.environment == environment
                && !info.offline
                && info.is_live_execution_enabled() => Ok((*info, result)),
        daemon::DaemonProbe::Transitioning(error) => Err(error.into()),
        _ => Err(io::Error::other(format!(
            "could not verify live execution on the ready {environment} velod; run `velo status --environment {environment}`"
        )).into()),
    }
}

async fn connect_session(
    endpoint: &Endpoint,
    args: &daemon::StartArgs,
    pid: u32,
    live_connected: &mut bool,
) -> Result<(), Box<dyn Error>> {
    let environment = args.environment;
    if !matches!(environment, Environment::Testnet | Environment::Mainnet) {
        return Err(CommandError::new(
            "live_environment_required",
            "`connect` requires a testnet or mainnet session",
        )
        .into());
    }
    if args.offline {
        return Err(CommandError::new(
            "offline_mode_unsupported",
            "`connect` is unavailable in `--offline` mode",
        )
        .into());
    }
    let ready = match daemon::query_daemon_info(endpoint, Duration::from_secs(5)).await? {
        daemon::DaemonProbe::Ready(info)
            if info.pid == pid && info.environment == environment && !info.offline => info,
        daemon::DaemonProbe::Transitioning(error) => return Err(error.into()),
        _ => return Err(io::Error::other(format!(
            "Cannot verify this session's {environment} velod. Reopen the session with `velo start --environment {environment}`."
        )).into()),
    };
    // A repeat command from a stale LIVE prompt must not undo another session's disconnect.
    if *live_connected && !ready.is_live_execution_enabled() {
        *live_connected = false;
        return Err(CommandError::new(
            "mode_changed_to_readonly",
            "Daemon mode changed to read-only in another session. Enter `connect` again to enable live execution.",
        ).into());
    }
    let (info, result) = connect_execution(endpoint, &ready, ACCOUNT_CONNECTION_TIMEOUT).await?;
    daemon::check_connected_settings(&info, args)?;
    *live_connected = true;
    let mut stdout = io::stdout().lock();
    writeln!(
        stdout,
        "velo: {} | connect",
        command_status(environment, false, false)
    )?;
    output::write_result(&mut stdout, &result)?;
    stdout.flush()?;
    Ok(())
}

fn reject_indirect_connect(expression: &str, environment: Option<Environment>) -> io::Result<()> {
    if help_for_expression(expression).is_some_and(|help| help.name == "connect") {
        return Err(daemon::connect_usage_error(environment));
    }
    Ok(())
}

fn has_connect_option(expression: &str) -> bool {
    let mut quote = None;
    expression
        .split(|ch: char| {
            match quote {
                Some(delimiter) if ch == delimiter => quote = None,
                None if matches!(ch, '\'' | '"') => quote = Some(ch),
                _ => {}
            }
            quote.is_none() && ch.is_ascii_whitespace()
        })
        .any(|word| word == "--connect" || word.starts_with("--connect="))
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

pub(crate) fn format_prompt(
    environment: Environment,
    live_connected: bool,
    instrument: Option<&str>,
) -> String {
    let env_tag = match environment {
        Environment::Testnet | Environment::Mainnet => {
            let mode = if live_connected { "LIVE" } else { "ro" };
            format!("{environment}:{mode}")
        }
        Environment::Paper | Environment::Replay => environment.as_str().to_owned(),
    };
    match instrument {
        Some(symbol) => format!("velo[{env_tag} {symbol}]> "),
        None => format!("velo[{env_tag}]> "),
    }
}

async fn refresh_live_execution_mode_on_endpoint(
    endpoint: &Endpoint,
    environment: Environment,
    live_connected: &mut bool,
) {
    if !matches!(environment, Environment::Testnet | Environment::Mainnet) {
        *live_connected = false;
        return;
    }
    match daemon::query_daemon_info(endpoint, Duration::from_secs(5)).await {
        Ok(daemon::DaemonProbe::Ready(info)) => {
            *live_connected = info.environment == environment
                && !info.offline
                && info.is_live_execution_enabled();
        }
        Ok(
            daemon::DaemonProbe::NotRunning
            | daemon::DaemonProbe::LegacyReady
            | daemon::DaemonProbe::Transitioning(_),
        ) => {
            *live_connected = false;
        }
        Err(_) => {}
    }
}

async fn refresh_live_execution_mode(environment: Environment, live_connected: &mut bool) {
    if !matches!(environment, Environment::Testnet | Environment::Mainnet) {
        *live_connected = false;
        return;
    }
    if let Ok(endpoint) = Endpoint::for_environment(environment) {
        refresh_live_execution_mode_on_endpoint(&endpoint, environment, live_connected).await;
    }
}

async fn run_session(
    environment: Environment,
    mut instrument: Option<String>,
    workdir: Option<&Path>,
    interactive: Option<(&daemon::StartArgs, &DaemonInfo)>,
) -> io::Result<ExitCode> {
    let mut live_connected = interactive.is_some_and(|(_, info)| info.is_live_execution_enabled());
    let mut status = ExitCode::SUCCESS;
    let mut interrupt = strategy_watch::interrupt()?;
    let mut input = SessionInput::new()?;
    loop {
        if interactive.is_some() {
            refresh_live_execution_mode(environment, &mut live_connected).await;
            let prompt = format_prompt(environment, live_connected, instrument.as_deref());
            let mut stdout = io::stdout().lock();
            write!(stdout, "{prompt}")?;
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
                let expected_execute_mode =
                    matches!(environment, Environment::Testnet | Environment::Mainnet)
                        .then_some(live_connected);
                let command = tokio::select! {
                    biased;
                    _ = interrupt.recv() => break,
                    command = execute(
                        environment,
                        &mut instrument,
                        &mut live_connected,
                        workdir,
                        expected_execute_mode,
                        interactive,
                        expression,
                    ) => command,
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
                    if interactive.is_none() {
                        status = ExitCode::FAILURE;
                    }
                }
            }
        }
    }
    Ok(status)
}

async fn execute(
    environment: Environment,
    instrument: &mut Option<String>,
    live_connected: &mut bool,
    workdir: Option<&Path>,
    expected_execute_mode: Option<bool>,
    interactive: Option<(&daemon::StartArgs, &DaemonInfo)>,
    expression: &str,
) -> Result<Option<WatchCommand>, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(environment)?;
    // Only a direct command at the start prompt can activate the account. Aliases,
    // one-shot commands and --stdin still go through the normal DSL checks.
    if let Some((args, info)) = interactive
        && expression.eq_ignore_ascii_case("connect")
    {
        connect_session(&endpoint, args, info.pid, live_connected).await?;
        return Ok(None);
    }
    let mut stdout = io::stdout();
    execute_on_endpoint(
        &endpoint,
        true,
        environment,
        instrument,
        live_connected,
        workdir,
        expected_execute_mode,
        None,
        expression,
        &mut stdout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn execute_on_endpoint(
    endpoint: &Endpoint,
    auto_start: bool,
    environment: Environment,
    instrument: &mut Option<String>,
    live_connected: &mut bool,
    workdir: Option<&Path>,
    expected_execute_mode: Option<bool>,
    timeout_override: Option<Duration>,
    expression: &str,
    stdout: &mut impl Write,
) -> Result<Option<WatchCommand>, Box<dyn Error>> {
    reject_indirect_connect(expression, Some(environment))?;
    if aliases::execute_local(expression, stdout)?
        || indicators::execute_local(expression, workdir, stdout)?
    {
        stdout.flush()?;
        return Ok(None);
    }
    let expanded = aliases::expand(expression)?;
    let expression = expanded.as_deref().unwrap_or(expression);
    if expanded.is_some() {
        reject_indirect_connect(expression, Some(environment))?;
    }
    if has_connect_option(expression) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "`--connect` is a startup option. Run `{}` from your system terminal.",
                daemon::connect_usage(Some(environment)),
            ),
        )
        .into());
    }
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
    let reply = match send_command_on_endpoint(
        endpoint,
        auto_start,
        environment,
        expression,
        instrument.as_deref(),
        workdir,
        expected_execute_mode,
        timeout_override.unwrap_or_else(|| command_timeout(environment, expression)),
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
            sync_live_connected_from_error(environment, &error, live_connected);
            if error.code == "incompatible_daemon_version" {
                refresh_live_execution_mode_on_endpoint(endpoint, environment, live_connected)
                    .await;
            }
            if (error.code == INCOMPLETE_INPUT || error.code == "invalid_candle_interval")
                && let Some(item) = help_for_expression(expression)
            {
                write_command_help(stdout, item)?;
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
        Some(session_instrument(environment, result.exchange.as_ref())?)
    } else {
        None
    };
    let incomplete = incomplete_command_result(environment, simulated, &result);
    let status = command_status(environment, simulated, incomplete.is_some());
    let command = expression.replace(['\r', '\n'], " ");
    writeln!(stdout, "velo: {status} | {command}")?;
    output::write_result(stdout, &result)?;
    stdout.flush()?;
    if let Some(message) = incomplete {
        return Err(io::Error::other(message).into());
    }
    if let Some(symbol) = next_instrument {
        *instrument = Some(symbol);
    }
    if let Some(ExchangeResult::AccountConnection(status)) = result.exchange.as_ref()
        && matches!(environment, Environment::Testnet | Environment::Mainnet)
    {
        *live_connected = status.connected;
    }
    Ok(None)
}

fn sync_live_connected_from_error(
    environment: Environment,
    error: &CommandError,
    live_connected: &mut bool,
) {
    if !matches!(environment, Environment::Testnet | Environment::Mainnet) {
        return;
    }
    match error.code.as_str() {
        "already_connected" | "mode_changed_to_live" => {
            *live_connected = true;
        }
        "mode_changed_to_readonly"
        | "account_not_connected"
        | "unconfigured_account"
        | "mainnet_account_not_configured"
        | "testnet_account_not_configured"
        | "account_not_configured"
        | "mainnet_execution_required"
        | "execution_required" => {
            *live_connected = false;
        }
        _ => {}
    }
}

#[derive(Debug)]
enum WatchCommand {
    Strategy(String),
    Replay,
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
            None,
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
    if matches!(environment, Environment::Testnet | Environment::Mainnet) {
        let usage = daemon::connect_usage(Some(environment));
        error.message = error.message.replace(
            &format!("`connect` (or `velo --environment {environment} connect`)"),
            &format!("`{usage}`"),
        );
    }
    if environment == Environment::Mainnet {
        match error.code.as_str() {
            "mainnet_execution_required" => {
                error.code = "execution_required".into();
                error.message =
                    "Order and account commands require a live connection; run `velo start --environment mainnet --connect`"
                        .into();
            }
            "mainnet_account_not_configured" => error.code = "account_not_configured".into(),
            _ => {}
        }
        error.message = error
            .message
            .replace("velod --environment mainnet ", "velod ")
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
    match command.next() {
        Some(word)
            if word.eq_ignore_ascii_case("connect") || word.eq_ignore_ascii_case("disconnect") =>
        {
            return ACCOUNT_CONNECTION_TIMEOUT;
        }
        Some(word) if word.eq_ignore_ascii_case("nuke") => {
            return NUKE_CLI_TIMEOUT;
        }
        Some(word) if word.eq_ignore_ascii_case("handover") => {
            return HANDOVER_CLI_TIMEOUT;
        }
        Some(word) if word.eq_ignore_ascii_case("strat") => match command.next() {
            Some(sub) if sub.eq_ignore_ascii_case("stop") => {
                return STRATEGY_STOP_TIMEOUT + Duration::from_secs(1);
            }
            Some(sub) if sub.eq_ignore_ascii_case("set") || sub.eq_ignore_ascii_case("cmd") => {
                return EXCHANGE_COMMAND_TIMEOUT;
            }
            _ => {}
        },
        _ => {}
    }
    if let Ok(compiled) = compile(expression) {
        match compiled.action {
            Action::Connect { .. } | Action::Disconnect => return ACCOUNT_CONNECTION_TIMEOUT,
            Action::Nuke { .. } => return NUKE_CLI_TIMEOUT,
            Action::CancelAll => return CANCEL_BATCH_CONFIRM_TIMEOUT + Duration::from_secs(5),
            Action::CustomStrategyCommand { .. }
            | Action::Strategy {
                command: StrategyCommand::Set { .. } | StrategyCommand::InvokeCommand { .. },
            } => return EXCHANGE_COMMAND_TIMEOUT,
            Action::Handover { .. } => return HANDOVER_CLI_TIMEOUT,
            Action::Close { .. } | Action::CloseAll if environment != Environment::Paper => {
                return EXCHANGE_CLOSE_TIMEOUT;
            }
            _ => {}
        }
    }
    if environment == Environment::Paper {
        return PAPER_COMMAND_TIMEOUT;
    }
    let mut words = expression.split_whitespace();
    match words.next() {
        Some("protect") => EXCHANGE_PROTECTION_TIMEOUT,
        // Live closes need a position snapshot, a quote and the exchange acknowledgment.
        Some("close") => EXCHANGE_CLOSE_TIMEOUT,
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

fn incomplete_command_result(
    environment: Environment,
    simulated: bool,
    result: &velo_command::protocol::CommandResult,
) -> Option<&'static str> {
    if environment == Environment::Replay
        && result.command.action.creates_order()
        && matches!(
            result.exchange.as_ref(),
            Some(ExchangeResult::Order(report)) if report.order_status == OrderStatus::Rejected
        )
    {
        return Some("The simulated order was rejected");
    }
    if !simulated
        && matches!(result.command.action, Action::Close { .. })
        && matches!(
            result.exchange.as_ref(),
            Some(ExchangeResult::Order(report)) if is_incomplete_close_order(report)
        )
    {
        return Some(
            "The close order is incomplete. Run 'query order <ID>' and 'query positions for <symbol>' before retrying.",
        );
    }
    incomplete_exchange(result.exchange.as_ref())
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
        Some(ExchangeResult::CloseBatch(batch)) if batch.is_incomplete() => Some(
            "Some close orders are incomplete. Run 'query positions for <symbol>' and verify any unknown order before retrying.",
        ),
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
            for item in COMMAND_HELP.iter().filter(|item| item.name != "connect") {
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
            writeln!(stdout)?;
            write_connect_help(&mut stdout)?;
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
        Some(name) if name.eq_ignore_ascii_case("connect") => {
            write_connect_help(&mut stdout)?;
        }
        Some(name) => {
            let item = COMMAND_HELP
                .iter()
                .find(|item| {
                    item.name == name
                        || (item.name == "disconnect" && item.name.eq_ignore_ascii_case(name))
                })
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

fn write_connect_help(stdout: &mut impl Write) -> io::Result<()> {
    writeln!(
        stdout,
        "Trading account (testnet or mainnet, without --offline)"
    )?;
    writeln!(
        stdout,
        "  connect     Connect and reconcile the configured account at the interactive prompt"
    )?;
    writeln!(
        stdout,
        "  disconnect  Return to read-only mode. Enter connect again to reconnect."
    )?;
    writeln!(
        stdout,
        "  {}  Connect at startup from your system terminal",
        daemon::connect_usage(None)
    )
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
    expected_execute_mode: Option<bool>,
    command_timeout: Duration,
) -> Result<Reply, Box<dyn Error>> {
    let endpoint = Endpoint::for_environment(environment)?;
    send_command_on_endpoint(
        &endpoint,
        true,
        environment,
        expression,
        instrument,
        workdir,
        expected_execute_mode,
        command_timeout,
    )
    .await
}

fn is_cli_mode_guard_exempt(expression: &str) -> bool {
    compile(expression).is_ok_and(|cmd| {
        matches!(
            cmd.action,
            Action::Connect { .. }
                | Action::Disconnect
                | Action::Use { .. }
                | Action::Query { .. }
                | Action::Replay { .. }
                | Action::Strategy {
                    command: StrategyCommand::Status { .. } | StrategyCommand::Commands { .. }
                }
        )
    })
}

#[allow(clippy::too_many_arguments)]
async fn send_command_on_endpoint(
    endpoint: &Endpoint,
    auto_start: bool,
    environment: Environment,
    expression: &str,
    instrument: Option<&str>,
    workdir: Option<&Path>,
    expected_execute_mode: Option<bool>,
    command_timeout: Duration,
) -> Result<Reply, Box<dyn Error>> {
    let guarded_mode = expected_execute_mode
        .filter(|_| matches!(environment, Environment::Testnet | Environment::Mainnet));

    // Ensure application-level readiness via DaemonInfo before sending a normal DSL command
    // (covers mid-startup bound velod, concurrent cold starts, auto-start, and legacy fallback)
    // and retain the probed DaemonInfo so stale interactive prompts fail closed before dispatch.
    let probe = if auto_start
        && daemon::supports_auto_start(environment)
        && !is_offline_incomplete_input(expression)
    {
        Some(daemon::ensure_ready_for_command(environment).await?)
    } else if guarded_mode.is_some() && !is_offline_incomplete_input(expression) {
        daemon::query_daemon_info(endpoint, Duration::from_secs(5))
            .await
            .ok()
    } else {
        None
    };

    if let (Some(expected_live), Some(daemon::DaemonProbe::Ready(info))) = (guarded_mode, &probe)
        && !is_cli_mode_guard_exempt(expression)
    {
        if !expected_live && info.is_live_execution_enabled() {
            return Ok(Reply::CommandError {
                error: CommandError::new(
                    "mode_changed_to_live",
                    "Daemon mode changed to LIVE in another session; prompt refreshed. Re-enter the command to execute live.",
                ),
            });
        }
        if expected_live && !info.is_live_execution_enabled() {
            return Ok(Reply::CommandError {
                error: CommandError::new(
                    "mode_changed_to_readonly",
                    format!(
                        "Daemon mode changed to read-only in another session; prompt refreshed. Run `{}` to re-enable live execution.",
                        daemon::connect_usage(Some(environment))
                    ),
                ),
            });
        }
    }

    let request = Request {
        expression: expression.to_owned(),
        instrument: instrument.map(str::to_owned),
        workdir: workdir.map(Path::to_path_buf),
    };
    let wire_request = match guarded_mode {
        Some(expected_live) => IpcRequest::GuardedCommand(GuardedCommandRequest {
            guarded_command: request,
            expected_execute_mode: expected_live,
        }),
        None => IpcRequest::Command(request),
    };

    let mut stream = connect(endpoint).await.map_err(|error| {
        io::Error::new(error.kind(), format!("could not connect to velod: {error}"))
    })?;

    let reply: Reply = timeout(command_timeout, async {
        write_frame(&mut stream, &wire_request.with_reply_fragments()).await?;
        let frame = velo_command::ipc::read_reply(&mut stream).await?;
        frame.ok_or_else(|| {
            Box::<dyn Error>::from(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "velod closed the connection without a reply",
            ))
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
    })??;

    if guarded_mode.is_some()
        && let Reply::CommandError { ref error } = reply
        && matches!(
            error.code.as_str(),
            "invalid_frame" | "invalid_request" | "unsupported_protocol_version"
        )
    {
        return Ok(Reply::CommandError {
            error: CommandError::new(
                "incompatible_daemon_version",
                "Running velod is an older version that does not support guarded interactive dispatch; stop and restart velod with the matching binary.",
            ),
        });
    }

    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_option_detection_preserves_quoted_dsl_text() {
        for input in [
            "query instrument --connect",
            "stop --connect",
            "-- --connect",
            "disconnect --connect=false",
        ] {
            assert!(has_connect_option(input), "{input}");
        }
        for input in [
            "query instrument",
            "strat cmd demo echo message=\"run --connect here\"",
            "replay input 'data --connect directory/book.parquet'",
            "strat cmd demo echo message=\"--connect\"",
            "strat cmd demo echo message=local--connect",
            "strat cmd demo echo message=\"--connect\" --watch",
        ] {
            assert!(!has_connect_option(input), "{input}");
        }
    }

    #[test]
    fn parses_default_and_explicit_routes_and_forwards_dsl() {
        let defaults = Options::try_parse_from(["velo"]).unwrap();
        assert_eq!(defaults.environment.unwrap_or_default(), Environment::Paper);
        assert!(defaults.environment.is_none());
        assert!(defaults.instrument.is_none());
        assert!(defaults.workdir.is_none());
        assert!(defaults.command.is_empty());

        let one_shot = Options::try_parse_from(["velo", "limit buy 500$ at 50000"]).unwrap();
        assert_eq!(one_shot.command.join(" "), "limit buy 500$ at 50000");

        let options =
            Options::try_parse_from(["velo", "--environment", "testnet", "nuke", "--all"]).unwrap();
        assert_eq!(options.environment, Some(Environment::Testnet));
        assert_eq!(options.command.join(" "), "nuke --all");
        let forced = Options::try_parse_from([
            "velo",
            "--environment",
            "testnet",
            "nuke",
            "--all",
            "--force-close-all",
        ])
        .unwrap();
        assert_eq!(forced.environment, Some(Environment::Testnet));
        assert_eq!(forced.command.join(" "), "nuke --all --force-close-all");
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
        assert_eq!(mainnet.environment, Some(Environment::Mainnet));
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
    fn exchange_closes_allow_time_for_the_position_snapshot_and_execution() {
        for expression in ["close", "close 50%", "close all", "close all for BTC"] {
            assert_eq!(
                command_timeout(Environment::Paper, expression),
                PAPER_COMMAND_TIMEOUT,
            );
            for environment in [Environment::Testnet, Environment::Mainnet] {
                assert_eq!(
                    command_timeout(environment, expression),
                    EXCHANGE_CLOSE_TIMEOUT,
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
                "Mainnet order and account commands require connect",
                "execution_required: Order and account commands require a live connection; run `velo start --environment mainnet --connect`",
            ),
            (
                "mainnet_account_not_configured",
                "Run `connect` (or `velo --environment mainnet connect`) to query the Hyperliquid account",
                "account_not_configured: Run `velo start --environment mainnet --connect` to query the Hyperliquid account",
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
                "Risk controls require `connect` (or `velo --environment testnet connect`)",
            ),
        );
        assert_eq!(
            error.to_string(),
            "execution_unavailable: Risk controls require `velo start --environment testnet --connect`"
        );
    }

    #[test]
    fn repl_prompt_reflects_environment_mode_and_selected_instrument() {
        assert_eq!(
            format_prompt(Environment::Testnet, false, None),
            "velo[testnet:ro]> "
        );
        assert_eq!(
            format_prompt(Environment::Testnet, false, Some("BTC")),
            "velo[testnet:ro BTC]> "
        );
        assert_eq!(
            format_prompt(Environment::Testnet, true, None),
            "velo[testnet:LIVE]> "
        );
        assert_eq!(
            format_prompt(Environment::Testnet, true, Some("BTC")),
            "velo[testnet:LIVE BTC]> "
        );
        assert_eq!(
            format_prompt(Environment::Mainnet, false, None),
            "velo[mainnet:ro]> "
        );
        assert_eq!(
            format_prompt(Environment::Mainnet, true, Some("ETH")),
            "velo[mainnet:LIVE ETH]> "
        );
        assert_eq!(
            format_prompt(Environment::Paper, false, None),
            "velo[paper]> "
        );
        assert_eq!(
            format_prompt(Environment::Paper, true, Some("BTC")),
            "velo[paper BTC]> "
        );
        assert_eq!(
            format_prompt(Environment::Replay, false, None),
            "velo[replay]> "
        );
        assert_eq!(
            format_prompt(Environment::Replay, false, Some("BTC")),
            "velo[replay BTC]> "
        );
    }

    #[test]
    fn connect_and_disconnect_receive_extended_hot_swap_timeout() {
        for environment in [
            Environment::Paper,
            Environment::Testnet,
            Environment::Mainnet,
            Environment::Replay,
        ] {
            for expression in [
                "connect",
                "CONNECT ws-inflight 64",
                "disconnect",
                "DISCONNECT",
            ] {
                assert_eq!(
                    command_timeout(environment, expression),
                    ACCOUNT_CONNECTION_TIMEOUT,
                    "{environment:?} {expression:?}"
                );
                assert!(ACCOUNT_CONNECTION_TIMEOUT >= Duration::from_secs(35));
            }
        }
    }

    #[test]
    fn paper_custom_command_shorthand_shares_20s_timeout_with_strat_cmd() {
        assert_eq!(
            command_timeout(Environment::Paper, "rebalance size=0.1"),
            EXCHANGE_COMMAND_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Paper, "strat cmd run-1 rebalance size=0.1"),
            EXCHANGE_COMMAND_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Paper, "strat set run-1 spread=0.5"),
            EXCHANGE_COMMAND_TIMEOUT
        );
        assert_eq!(
            command_timeout(Environment::Paper, "handover s1 to s2"),
            HANDOVER_CLI_TIMEOUT
        );
        assert!(
            HANDOVER_CLI_TIMEOUT > velo_command::strategy::HANDOVER_DAEMON_TIMEOUT,
            "CLI handover deadline must strictly exceed daemon handover budget"
        );
        // Normal paper commands keep the 5s default timeout.
        assert_eq!(
            command_timeout(Environment::Paper, "query quote for btc"),
            PAPER_COMMAND_TIMEOUT
        );
    }

    #[test]
    fn removed_execute_top_level_hint_preserves_inferred_mainnet_environment() {
        let raw_args = ["--environment", "mainnet", "--execute", "start"];
        assert!(daemon::has_removed_execute_flag(raw_args));
        let inferred = daemon::infer_environment_from_args(raw_args);
        assert_eq!(inferred, Some(Environment::Mainnet));
        let message = daemon::removed_execute_message(inferred);
        assert!(
            message.contains("velo start --environment mainnet --connect"),
            "expected mainnet in migration hint, got: {message}"
        );
    }

    #[test]
    fn already_connected_and_mode_changed_errors_refresh_repl_live_prompt_state() {
        for code in ["already_connected", "mode_changed_to_live"] {
            let err = CommandError::new(code, "mode is LIVE");
            let mut live_connected = false;
            sync_live_connected_from_error(Environment::Mainnet, &err, &mut live_connected);
            assert!(live_connected, "{code} must set mainnet prompt to LIVE");

            let mut testnet_connected = false;
            sync_live_connected_from_error(Environment::Testnet, &err, &mut testnet_connected);
            assert!(testnet_connected, "{code} must set testnet prompt to LIVE");

            let mut paper_connected = false;
            sync_live_connected_from_error(Environment::Paper, &err, &mut paper_connected);
            assert!(!paper_connected, "{code} must never flip paper");
        }

        // Read-only / disconnected error codes must flip a stale `:LIVE` prompt back to `:ro`.
        for code in [
            "mode_changed_to_readonly",
            "account_not_connected",
            "unconfigured_account",
            "mainnet_account_not_configured",
            "testnet_account_not_configured",
            "account_not_configured",
            "mainnet_execution_required",
            "execution_required",
        ] {
            let err = CommandError::new(code, "mode is read-only");
            let mut mainnet_connected = true;
            sync_live_connected_from_error(Environment::Mainnet, &err, &mut mainnet_connected);
            assert!(
                !mainnet_connected,
                "{code} must flip mainnet prompt from LIVE back to ro"
            );
            assert_eq!(
                format_prompt(Environment::Mainnet, mainnet_connected, None),
                "velo[mainnet:ro]> "
            );

            let mut testnet_connected = true;
            sync_live_connected_from_error(Environment::Testnet, &err, &mut testnet_connected);
            assert!(
                !testnet_connected,
                "{code} must flip testnet prompt from LIVE back to ro"
            );
        }

        // Unrelated errors leave `live_connected` unchanged.
        let other = CommandError::new("transition_in_progress", "busy");
        let mut unchanged = false;
        sync_live_connected_from_error(Environment::Mainnet, &other, &mut unchanged);
        assert!(!unchanged);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn repl_concurrent_connect_blocks_stale_ro_order_and_disconnect_refreshes_prompt() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        };
        use velo_command::{
            ipc::LocalListener,
            protocol::{CommandResult, ControlRequest, DaemonInfo, IpcRequest},
        };

        let ns = format!("cli-repl-concurrent-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Mainnet, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();

        let daemon_live = Arc::new(AtomicBool::new(false));
        let dispatched_live_orders = Arc::new(AtomicUsize::new(0));
        let server_live = Arc::clone(&daemon_live);
        let server_orders = Arc::clone(&dispatched_live_orders);
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            loop {
                let mut stream = tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => match accepted {
                        Ok(stream) => stream,
                        Err(_) => break,
                    },
                };
                let Ok(Some(req)) = read_frame::<_, IpcRequest>(&mut stream).await else {
                    continue;
                };
                let live_now = server_live.load(Ordering::Acquire);
                let reply = match req {
                    IpcRequest::Control(ControlRequest::DaemonInfo) => Reply::DaemonInfo {
                        info: DaemonInfo {
                            pid: 1234,
                            environment: Environment::Mainnet,
                            execute_enabled: live_now,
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
                            ws_action_inflight: Some(24),
                            db_health: None,
                        },
                    },
                    IpcRequest::Control(ControlRequest::Shutdown) => Reply::ShutdownAck,
                    IpcRequest::GuardedCommand(guarded) => {
                        let compiled = compile(&guarded.guarded_command.expression).unwrap();
                        if !guarded.expected_execute_mode && live_now {
                            Reply::CommandError {
                                error: CommandError::new(
                                    "mode_changed_to_live",
                                    "Daemon mode changed to LIVE in another session; prompt refreshed. Re-enter the command to execute live.",
                                ),
                            }
                        } else {
                            if live_now && compiled.action.creates_order() {
                                server_orders.fetch_add(1, Ordering::AcqRel);
                            }
                            Reply::CommandResult {
                                simulated: false,
                                result: CommandResult {
                                    command: compiled,
                                    limit: None,
                                    quote: None,
                                    market_estimate: None,
                                    exchange: None,
                                },
                            }
                        }
                    }
                    IpcRequest::Command(cmd) => {
                        let compiled = compile(&cmd.expression).unwrap();
                        if live_now && compiled.action.creates_order() {
                            server_orders.fetch_add(1, Ordering::AcqRel);
                        }
                        Reply::CommandResult {
                            simulated: false,
                            result: CommandResult {
                                command: compiled,
                                limit: None,
                                quote: None,
                                market_estimate: None,
                                exchange: None,
                            },
                        }
                    }
                };
                let _ = write_frame(&mut stream, &reply).await;
            }
        });

        let mut instrument = None;
        let mut live_connected = false;
        let mut out = Vec::new();

        // 1. Client A opens REPL while daemon is RO -> prompt renders `mainnet:ro`.
        refresh_live_execution_mode_on_endpoint(
            &endpoint,
            Environment::Mainnet,
            &mut live_connected,
        )
        .await;
        assert_eq!(
            format_prompt(Environment::Mainnet, live_connected, instrument.as_deref()),
            "velo[mainnet:ro]> "
        );

        // 2. Client B activates LIVE execution on the shared daemon while Client A still shows `:ro`.
        daemon_live.store(true, Ordering::Release);

        // 3. Client A submits an order under its stale `:ro` prompt -> refused with
        //    `mode_changed_to_live`, ZERO live orders dispatched, and prompt refreshes to `:LIVE`!
        let stale_err = execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut instrument,
            &mut live_connected,
            None,
            Some(false),
            None,
            "buy 0.01 for BTC",
            &mut out,
        )
        .await
        .unwrap_err();
        assert!(
            stale_err.to_string().contains("mode_changed_to_live"),
            "expected mode_changed_to_live error, got: {stale_err}"
        );
        assert_eq!(dispatched_live_orders.load(Ordering::Acquire), 0);
        refresh_live_execution_mode_on_endpoint(
            &endpoint,
            Environment::Mainnet,
            &mut live_connected,
        )
        .await;
        assert!(live_connected);
        assert_eq!(
            format_prompt(Environment::Mainnet, live_connected, instrument.as_deref()),
            "velo[mainnet:LIVE]> "
        );

        // 4. Re-entering the order now that the prompt is `:LIVE` dispatches exactly 1 live order.
        let refreshed_mode = Some(live_connected);
        execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut instrument,
            &mut live_connected,
            None,
            refreshed_mode,
            None,
            "buy 0.01 for BTC",
            &mut out,
        )
        .await
        .unwrap();
        assert_eq!(dispatched_live_orders.load(Ordering::Acquire), 1);

        // 5. Client B runs `disconnect` while Client A still shows `:LIVE` -> submitting `halt`
        //    under stale `:LIVE` prompt is rejected with `mode_changed_to_readonly` (never `velo: ok`),
        //    and Client A's prompt immediately flips back to `mainnet:ro`.
        daemon_live.store(false, Ordering::Release);
        let stale_live_mode = Some(live_connected);
        let stale_live_err = execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut instrument,
            &mut live_connected,
            None,
            stale_live_mode,
            None,
            "halt",
            &mut out,
        )
        .await
        .unwrap_err();
        assert!(
            stale_live_err
                .to_string()
                .contains("mode_changed_to_readonly"),
            "expected mode_changed_to_readonly for stale LIVE halt after disconnect, got: {stale_live_err}"
        );
        assert!(!live_connected);
        assert_eq!(
            format_prompt(Environment::Mainnet, live_connected, instrument.as_deref()),
            "velo[mainnet:ro]> "
        );

        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn start_connect_timeout_is_an_error_even_if_daemon_became_live() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use velo_command::{
            ipc::LocalListener,
            protocol::{ControlRequest, DaemonInfo, IpcRequest},
        };

        let ns = format!("cli-repl-timeout-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Mainnet, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();

        let daemon_live = Arc::new(AtomicBool::new(false));
        let server_live = Arc::clone(&daemon_live);
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            loop {
                let mut stream = tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => match accepted {
                        Ok(stream) => stream,
                        Err(_) => break,
                    },
                };
                let Ok(Some(req)) = read_frame::<_, IpcRequest>(&mut stream).await else {
                    continue;
                };
                match req {
                    IpcRequest::Control(ControlRequest::DaemonInfo) => {
                        let reply = Reply::DaemonInfo {
                            info: DaemonInfo {
                                pid: 2222,
                                environment: Environment::Mainnet,
                                execute_enabled: server_live.load(Ordering::Acquire),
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
                                ws_action_inflight: Some(24),
                                db_health: None,
                            },
                        };
                        let _ = write_frame(&mut stream, &reply).await;
                    }
                    IpcRequest::Command(_) | IpcRequest::GuardedCommand(_) => {
                        // Flip daemon execution mode right before stalling past the client timeout,
                        // simulating an ambiguous `connect` timeout whose transition actually succeeded.
                        server_live.store(true, Ordering::Release);
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    IpcRequest::Control(ControlRequest::Shutdown) => {
                        let _ = write_frame(&mut stream, &Reply::ShutdownAck).await;
                    }
                }
            }
        });

        let daemon::DaemonProbe::Ready(ready) =
            daemon::query_daemon_info(&endpoint, Duration::from_secs(1))
                .await
                .unwrap()
        else {
            panic!("expected ready read-only daemon");
        };
        let err = connect_execution(&endpoint, &ready, Duration::from_millis(40))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("did not reply"),
            "expected ambiguous timeout error, got: {err}"
        );

        // A later status query can observe an activation whose reply timed out.
        let mut live_connected = false;
        refresh_live_execution_mode_on_endpoint(
            &endpoint,
            Environment::Mainnet,
            &mut live_connected,
        )
        .await;
        assert!(live_connected);

        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn repl_temporary_venue_outage_keeps_live_prompt_instead_of_flipping_to_ro() {
        use velo_command::{
            ipc::LocalListener,
            protocol::{
                CommandResult, ControlRequest, DaemonInfo, IpcRequest, RecoveryState,
                RecoveryStatus,
            },
        };

        let ns = format!("cli-repl-outage-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Mainnet, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            loop {
                let mut stream = tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => match accepted {
                        Ok(stream) => stream,
                        Err(_) => break,
                    },
                };
                let Ok(Some(req)) = read_frame::<_, IpcRequest>(&mut stream).await else {
                    continue;
                };
                let reply = match req {
                    IpcRequest::Control(ControlRequest::DaemonInfo) => Reply::DaemonInfo {
                        info: DaemonInfo {
                            pid: 3333,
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
                            max_order_submit_rate: None,
                            max_order_modify_rate: None,
                            ws_action_inflight: Some(24),
                            db_health: None,
                        },
                    },
                    IpcRequest::Command(cmd) => Reply::CommandResult {
                        simulated: false,
                        result: CommandResult {
                            command: compile(&cmd.expression).unwrap(),
                            limit: None,
                            quote: None,
                            market_estimate: None,
                            exchange: Some(ExchangeResult::RecoveryStatus(RecoveryStatus {
                                state: RecoveryState::WaitingForReconciliation,
                                pending_count: 0,
                                native_unconfirmed_count: 0,
                                orphan_open_order_count: 0,
                                account_configured: true,
                                // Venue WS transport is temporarily disconnected while daemon mode is LIVE!
                                execution_connected: false,
                                last_error: Some("temporary venue WS outage".into()),
                                db: None,
                                nuke_task: None,
                            })),
                        },
                    },
                    IpcRequest::GuardedCommand(guarded) => Reply::CommandResult {
                        simulated: false,
                        result: CommandResult {
                            command: compile(&guarded.guarded_command.expression).unwrap(),
                            limit: None,
                            quote: None,
                            market_estimate: None,
                            exchange: Some(ExchangeResult::RecoveryStatus(RecoveryStatus {
                                state: RecoveryState::WaitingForReconciliation,
                                pending_count: 0,
                                native_unconfirmed_count: 0,
                                orphan_open_order_count: 0,
                                account_configured: true,
                                // Venue WS transport is temporarily disconnected while daemon mode is LIVE!
                                execution_connected: false,
                                last_error: Some("temporary venue WS outage".into()),
                                db: None,
                                nuke_task: None,
                            })),
                        },
                    },
                    IpcRequest::Control(ControlRequest::Shutdown) => Reply::ShutdownAck,
                };
                let _ = write_frame(&mut stream, &reply).await;
            }
        });

        let mut instrument = None;
        let mut live_connected = true;
        let mut out = Vec::new();

        execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut instrument,
            &mut live_connected,
            None,
            Some(true),
            None,
            "query status",
            &mut out,
        )
        .await
        .unwrap();
        // Neither RecoveryStatus.execution_connected == false nor the post-command DaemonInfo
        // refresh may downgrade the prompt to `:ro` while daemon execution mode is LIVE.
        assert!(live_connected);
        refresh_live_execution_mode_on_endpoint(
            &endpoint,
            Environment::Mainnet,
            &mut live_connected,
        )
        .await;
        assert!(live_connected);
        assert_eq!(
            format_prompt(Environment::Mainnet, live_connected, instrument.as_deref()),
            "velo[mainnet:LIVE]> "
        );

        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn repl_mixed_version_legacy_70_endpoint_swap_and_no_daemon_info_never_dispatch_live_order()
     {
        use std::sync::{
            Arc,
            atomic::{AtomicU8, AtomicU32, AtomicUsize, Ordering},
        };
        use velo_command::{
            ipc::LocalListener,
            protocol::{CommandResult, ControlRequest, DaemonInfo},
        };

        // Exact pre-UX-1 7.0 `velod` request deserialization mirror: tries `ControlRequest`
        // (`{"control": "daemon_info" | "shutdown"}`), then `Request` (top-level `expression`,
        // silently ignoring unknown fields), and rejects everything else with `invalid_frame`.
        enum Legacy70IpcRequest {
            Control(ControlRequest),
            Command(Request),
        }

        // Server behavior modes:
        // 0 = RO DaemonInfo (initial)
        // 1 = Legacy 7.0 `--execute` DaemonInfo (execute_enabled = true, new PID)
        // 2 = TOCTOU swap: first DaemonInfo returns RO, immediately flips to mode 1 before command
        // 3 = Legacy pre-DaemonInfo daemon (returns `invalid_frame` on DaemonInfo -> LegacyReady)
        let mode = Arc::new(AtomicU8::new(0));
        let pid = Arc::new(AtomicU32::new(1001));
        let legacy_dispatches = Arc::new(AtomicUsize::new(0));
        let legacy_parse_rejections = Arc::new(AtomicUsize::new(0));

        let ns = format!("cli-mixed-v70-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Mainnet, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let s_mode = Arc::clone(&mode);
        let s_pid = Arc::clone(&pid);
        let s_dispatches = Arc::clone(&legacy_dispatches);
        let s_rejections = Arc::clone(&legacy_parse_rejections);

        let server = tokio::spawn(async move {
            loop {
                let mut stream = tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => match accepted {
                        Ok(stream) => stream,
                        Err(_) => break,
                    },
                };
                let parsed = match read_frame::<_, serde_json::Value>(&mut stream).await {
                    Ok(Some(val)) => {
                        if let Ok(ctrl) = serde_json::from_value::<ControlRequest>(val.clone()) {
                            Ok(Some(Legacy70IpcRequest::Control(ctrl)))
                        } else if let Ok(cmd) = serde_json::from_value::<Request>(val) {
                            Ok(Some(Legacy70IpcRequest::Command(cmd)))
                        } else {
                            Err(())
                        }
                    }
                    Ok(None) => Ok(None),
                    Err(_) => Err(()),
                };
                let cur_mode = s_mode.load(Ordering::Acquire);
                let reply = match parsed {
                    Ok(Some(Legacy70IpcRequest::Control(ControlRequest::DaemonInfo))) => {
                        match cur_mode {
                            0 => Reply::DaemonInfo {
                                info: DaemonInfo {
                                    pid: s_pid.load(Ordering::Acquire),
                                    environment: Environment::Mainnet,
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
                                    ws_action_inflight: Some(24),
                                    db_health: None,
                                },
                            },
                            1 => Reply::DaemonInfo {
                                info: DaemonInfo {
                                    pid: s_pid.load(Ordering::Acquire),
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
                                    max_order_submit_rate: None,
                                    max_order_modify_rate: None,
                                    ws_action_inflight: Some(24),
                                    db_health: None,
                                },
                            },
                            2 => {
                                // Simulate TOCTOU: return RO on this last probe, then swap
                                // endpoint to legacy 7.0 `--execute` before command delivery!
                                s_mode.store(1, Ordering::Release);
                                s_pid.store(2002, Ordering::Release);
                                Reply::DaemonInfo {
                                    info: DaemonInfo {
                                        pid: 1001,
                                        environment: Environment::Mainnet,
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
                                        ws_action_inflight: Some(24),
                                        db_health: None,
                                    },
                                }
                            }
                            _ => Reply::CommandError {
                                error: CommandError::new(
                                    "invalid_frame",
                                    "IPC frame payload is malformed",
                                ),
                            },
                        }
                    }
                    Ok(Some(Legacy70IpcRequest::Control(ControlRequest::Shutdown))) => {
                        Reply::ShutdownAck
                    }
                    Ok(Some(Legacy70IpcRequest::Command(cmd))) => {
                        s_dispatches.fetch_add(1, Ordering::AcqRel);
                        Reply::CommandResult {
                            simulated: false,
                            result: CommandResult {
                                command: compile(&cmd.expression).unwrap(),
                                limit: None,
                                quote: None,
                                market_estimate: None,
                                exchange: None,
                            },
                        }
                    }
                    Err(_) => {
                        s_rejections.fetch_add(1, Ordering::AcqRel);
                        Reply::CommandError {
                            error: CommandError::new(
                                "invalid_frame",
                                "IPC frame payload is malformed",
                            ),
                        }
                    }
                    Ok(None) => continue,
                };
                let _ = write_frame(&mut stream, &reply).await;
            }
        });

        let mut instrument = None;
        let mut live_connected = false;
        let mut out = Vec::new();

        // Initial prompt on RO endpoint.
        refresh_live_execution_mode_on_endpoint(
            &endpoint,
            Environment::Mainnet,
            &mut live_connected,
        )
        .await;
        assert_eq!(
            format_prompt(Environment::Mainnet, live_connected, None),
            "velo[mainnet:ro]> "
        );

        // Case A: Endpoint restarted with legacy 7.0 `velod --execute` (new PID, execute_enabled=true).
        // Readiness probe sees LIVE and blocks BEFORE sending any command!
        mode.store(1, Ordering::Release);
        pid.store(2001, Ordering::Release);
        let err_a = execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut instrument,
            &mut live_connected,
            None,
            Some(false),
            None,
            "limit buy 0.01 at 50000 for BTC",
            &mut out,
        )
        .await
        .unwrap_err();
        assert!(
            err_a.to_string().contains("mode_changed_to_live"),
            "Case A expected mode_changed_to_live, got: {err_a}"
        );
        assert_eq!(
            legacy_dispatches.load(Ordering::Acquire),
            0,
            "Case A must dispatch zero commands to legacy 7.0 --execute daemon"
        );
        assert!(live_connected, "Case A must refresh prompt state to LIVE");
        assert_eq!(
            format_prompt(Environment::Mainnet, live_connected, None),
            "velo[mainnet:LIVE]> "
        );

        // Case B: TOCTOU swap BETWEEN last RO `daemon_info` probe and command delivery to legacy 7.0.
        // Guarded wire shape fails deserialization on legacy 7.0 BEFORE dispatch!
        live_connected = false;
        mode.store(2, Ordering::Release);
        let err_b = execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut instrument,
            &mut live_connected,
            None,
            Some(false),
            None,
            "limit buy 0.01 at 50000 for BTC",
            &mut out,
        )
        .await
        .unwrap_err();
        assert!(
            err_b.to_string().contains("incompatible_daemon_version"),
            "Case B expected incompatible_daemon_version, got: {err_b}"
        );
        assert_eq!(
            legacy_dispatches.load(Ordering::Acquire),
            0,
            "Case B TOCTOU swap must execute ZERO orders on legacy 7.0 daemon"
        );
        assert_eq!(
            legacy_parse_rejections.load(Ordering::Acquire),
            1,
            "Case B legacy 7.0 parser must reject GuardedCommand at deserialization"
        );
        assert!(
            live_connected,
            "Case B must reconcile prompt from DaemonInfo after guarded rejection"
        );
        assert_eq!(
            format_prompt(Environment::Mainnet, live_connected, None),
            "velo[mainnet:LIVE]> "
        );

        // Case C: Legacy daemon with NO usable `DaemonInfo` (`LegacyReady`).
        // Prompt stays `:ro`, REPL still sends `GuardedCommand`, legacy 7.0 rejects before dispatch!
        mode.store(3, Ordering::Release);
        refresh_live_execution_mode_on_endpoint(
            &endpoint,
            Environment::Mainnet,
            &mut live_connected,
        )
        .await;
        assert!(
            !live_connected,
            "LegacyReady without DaemonInfo must never display LIVE"
        );
        assert_eq!(
            format_prompt(Environment::Mainnet, live_connected, None),
            "velo[mainnet:ro]> "
        );
        let err_c = execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut instrument,
            &mut live_connected,
            None,
            Some(false),
            None,
            "limit buy 0.01 at 50000 for BTC",
            &mut out,
        )
        .await
        .unwrap_err();
        assert!(
            err_c.to_string().contains("incompatible_daemon_version"),
            "Case C expected incompatible_daemon_version, got: {err_c}"
        );
        assert_eq!(
            legacy_dispatches.load(Ordering::Acquire),
            0,
            "Case C LegacyReady daemon must execute ZERO orders"
        );
        assert_eq!(legacy_parse_rejections.load(Ordering::Acquire), 2);
        assert!(!live_connected);

        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    #[test]
    fn nuke_uses_dedicated_cli_timeout_across_all_environments() {
        assert!(
            NUKE_CLI_TIMEOUT >= Duration::from_secs(60),
            "NUKE_CLI_TIMEOUT must cover strategy stop + cancel + close confirmation windows"
        );
        assert!(
            velo_command::protocol::NUKE_INLINE_WAIT < NUKE_CLI_TIMEOUT,
            "NUKE_INLINE_WAIT ({:?}) must stay strictly below NUKE_CLI_TIMEOUT ({:?}) to leave IPC framing headroom",
            velo_command::protocol::NUKE_INLINE_WAIT,
            NUKE_CLI_TIMEOUT
        );
        for environment in [
            Environment::Paper,
            Environment::Replay,
            Environment::Testnet,
            Environment::Mainnet,
        ] {
            for expression in [
                "nuke",
                "nuke --all",
                "nuke --all --force-close-all",
                "nuke --force-close-all",
                "NUKE --all",
            ] {
                assert_eq!(
                    command_timeout(environment, expression),
                    NUKE_CLI_TIMEOUT,
                    "unexpected timeout for {expression:?} in {environment:?}"
                );
            }
        }
    }

    #[test]
    fn close_batch_deadline_budget_stays_strictly_below_cli_close_timeout() {
        assert!(
            velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET + Duration::from_secs(5)
                < EXCHANGE_CLOSE_TIMEOUT,
            "CLOSE_BATCH_DEADLINE_BUDGET ({:?}) must leave IPC framing headroom under EXCHANGE_CLOSE_TIMEOUT ({:?})",
            velo_command::protocol::CLOSE_BATCH_DEADLINE_BUDGET,
            EXCHANGE_CLOSE_TIMEOUT
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn single_live_close_receipt_incomplete_status_and_exit_semantics_over_ipc() {
        use nautilus_model::{
            enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
            identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
            reports::OrderStatusReport,
            types::Quantity,
        };
        use std::sync::{Arc, Mutex};
        use velo_command::{
            ipc::LocalListener,
            protocol::{CommandResult, IpcRequest},
        };

        let ns = format!("cli-live-close-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Testnet, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let next_report: Arc<Mutex<Option<OrderStatusReport>>> = Arc::new(Mutex::new(None));
        let server_report = Arc::clone(&next_report);

        let server = tokio::spawn(async move {
            loop {
                let mut stream = tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => match accepted {
                        Ok(stream) => stream,
                        Err(_) => break,
                    },
                };
                let Ok(Some(req)) = read_frame::<_, IpcRequest>(&mut stream).await else {
                    continue;
                };
                let expr = match req {
                    IpcRequest::Command(cmd) => cmd.expression,
                    IpcRequest::GuardedCommand(g) => g.guarded_command.expression,
                    IpcRequest::Control(_) => continue,
                };
                let report = server_report
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("test report configured");
                let reply = Reply::CommandResult {
                    simulated: false,
                    result: CommandResult {
                        command: compile(&expr).unwrap(),
                        limit: None,
                        quote: None,
                        market_estimate: None,
                        exchange: Some(ExchangeResult::Order(report)),
                    },
                };
                let _ = write_frame(&mut stream, &reply).await;
            }
        });

        let make_report = |vid: &str, cid: &str, status: OrderStatus, qty: &str, filled: &str| {
            OrderStatusReport::new(
                AccountId::new("HYPERLIQUID-001"),
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                Some(ClientOrderId::from(cid)),
                VenueOrderId::new(vid),
                Some(OrderSide::Sell),
                OrderType::Market,
                TimeInForce::Ioc,
                status,
                Quantity::from(qty),
                Quantity::from(filled),
                1.into(),
                2.into(),
                3.into(),
                None,
            )
        };

        // 1. Single live `close` with missing terminal state (`Accepted` only) ->
        //    prints `incomplete` (not `ok`), preserves venue & client order IDs and filled qty,
        //    and returns Err (non-zero non-interactive exit code).
        *next_report.lock().unwrap() = Some(make_report(
            "91001",
            "VELO-CLS-ACCEPTED",
            OrderStatus::Accepted,
            "0.01330",
            "0.00000",
        ));
        let mut inst = Some("BTC".to_owned());
        let mut live = true;
        let mut out = Vec::new();
        let err = execute_on_endpoint(
            &endpoint,
            false,
            Environment::Testnet,
            &mut inst,
            &mut live,
            None,
            None,
            None,
            "close",
            &mut out,
        )
        .await
        .expect_err("Accepted-only single live close must fail non-interactive exit");
        let rendered = String::from_utf8(out).unwrap();
        assert!(
            rendered.starts_with("velo: incomplete (testnet) | close\n"),
            "expected incomplete header, got:\n{rendered}"
        );
        assert!(
            rendered.contains("91001"),
            "missing venue order ID:\n{rendered}"
        );
        assert!(
            rendered.contains("VELO-CLS-ACCEPTED"),
            "missing client order ID:\n{rendered}"
        );
        assert!(rendered.contains("ACCEPTED"), "missing status:\n{rendered}");
        assert!(
            rendered.contains("0.00000"),
            "missing filled qty:\n{rendered}"
        );
        assert!(
            err.to_string().contains("incomplete"),
            "unexpected err: {err}"
        );

        // 2. Single live `close` with partial fill followed by `Canceled` ->
        //    prints `incomplete`, preserves order IDs & actual filled qty, returns Err.
        *next_report.lock().unwrap() = Some(make_report(
            "91002",
            "VELO-CLS-PARTIAL-CANCEL",
            OrderStatus::Canceled,
            "0.01330",
            "0.00048",
        ));
        let mut out = Vec::new();
        let err = execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut inst,
            &mut live,
            None,
            None,
            None,
            "close",
            &mut out,
        )
        .await
        .expect_err("partially-filled Canceled live close must fail non-interactive exit");
        let rendered = String::from_utf8(out).unwrap();
        assert!(
            rendered.starts_with("velo: incomplete | close\n"),
            "expected incomplete header, got:\n{rendered}"
        );
        assert!(
            rendered.contains("91002"),
            "missing venue order ID:\n{rendered}"
        );
        assert!(
            rendered.contains("VELO-CLS-PARTIAL-CANCEL"),
            "missing client order ID:\n{rendered}"
        );
        assert!(rendered.contains("CANCELED"), "missing status:\n{rendered}");
        assert!(
            rendered.contains("0.00048"),
            "missing actual filled qty:\n{rendered}"
        );
        assert!(
            rendered.contains("0.01282"),
            "missing remaining qty:\n{rendered}"
        );
        assert!(
            err.to_string().contains("incomplete"),
            "unexpected err: {err}"
        );

        // 2b. Single live `close` with `PartiallyFilled` -> also `incomplete` & non-zero.
        *next_report.lock().unwrap() = Some(make_report(
            "91003",
            "VELO-CLS-PARTIAL",
            OrderStatus::PartiallyFilled,
            "0.01000",
            "0.00400",
        ));
        let mut out = Vec::new();
        execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut inst,
            &mut live,
            None,
            None,
            None,
            "close",
            &mut out,
        )
        .await
        .expect_err("PartiallyFilled live close must fail non-interactive exit");
        let rendered = String::from_utf8(out).unwrap();
        assert!(rendered.starts_with("velo: incomplete | close\n"));
        assert!(rendered.contains("91003"));
        assert!(rendered.contains("0.00400"));

        // 3. Single live `close` fully filled -> prints `ok` and succeeds (exit code 0).
        *next_report.lock().unwrap() = Some(make_report(
            "91004",
            "VELO-CLS-FILLED",
            OrderStatus::Filled,
            "0.01330",
            "0.01330",
        ));
        let mut out = Vec::new();
        execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut inst,
            &mut live,
            None,
            None,
            None,
            "close",
            &mut out,
        )
        .await
        .expect("fully filled live close must succeed");
        let rendered = String::from_utf8(out).unwrap();
        assert!(
            rendered.starts_with("velo: ok | close\n"),
            "expected ok header for full fill, got:\n{rendered}"
        );
        assert!(rendered.contains("91004"));
        assert!(rendered.contains("0.01330"));

        // 4. Regular non-close live orders (`limit buy` / `buy`) keep existing `ok` semantics
        //    unchanged for Accepted, PartiallyFilled, and Canceled receipts.
        for (expr, status, filled) in [
            (
                "limit buy 0.01 at 50000 for BTC",
                OrderStatus::Accepted,
                "0.00000",
            ),
            ("buy 0.01 for BTC", OrderStatus::PartiallyFilled, "0.00400"),
            ("buy 0.01 for BTC", OrderStatus::Canceled, "0.00400"),
        ] {
            *next_report.lock().unwrap() = Some(make_report(
                "91005",
                "VELO-ORD-REG",
                status,
                "0.01000",
                filled,
            ));
            let mut out = Vec::new();
            execute_on_endpoint(
                &endpoint,
                false,
                Environment::Mainnet,
                &mut inst,
                &mut live,
                None,
                None,
                None,
                expr,
                &mut out,
            )
            .await
            .unwrap_or_else(|e| panic!("regular order {expr} ({status}) must stay ok: {e}"));
            let rendered = String::from_utf8(out).unwrap();
            assert!(
                rendered.starts_with(&format!("velo: ok | {expr}\n")),
                "expected ok header for regular order {expr} ({status}), got:\n{rendered}"
            );
        }

        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn close_all_incomplete_batch_prints_per_order_outcomes_and_exits_nonzero() {
        use nautilus_model::{
            enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
            identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
            reports::OrderStatusReport,
            types::Quantity,
        };
        use velo_command::{
            ipc::LocalListener,
            protocol::{
                CloseBatchItem, CloseBatchOutcome, CloseBatchResult, CommandResult, IpcRequest,
            },
        };

        let ns = format!("cli-close-all-batch-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Mainnet, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            loop {
                let mut stream = tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => match accepted {
                        Ok(stream) => stream,
                        Err(_) => break,
                    },
                };
                let Ok(Some(req)) = read_frame::<_, IpcRequest>(&mut stream).await else {
                    continue;
                };
                let expr = match req {
                    IpcRequest::Command(cmd) => cmd.expression,
                    IpcRequest::GuardedCommand(g) => g.guarded_command.expression,
                    IpcRequest::Control(_) => continue,
                };
                let btc_report = OrderStatusReport::new(
                    AccountId::new("HYPERLIQUID-001"),
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    Some(ClientOrderId::from("VELO-CLS-BTC")),
                    VenueOrderId::new("92001"),
                    Some(OrderSide::Sell),
                    OrderType::Market,
                    TimeInForce::Ioc,
                    OrderStatus::Filled,
                    Quantity::from("0.010"),
                    Quantity::from("0.010"),
                    1.into(),
                    2.into(),
                    3.into(),
                    None,
                );
                let reply = Reply::CommandResult {
                    simulated: false,
                    result: CommandResult {
                        command: compile(&expr).unwrap(),
                        limit: None,
                        quote: None,
                        market_estimate: None,
                        exchange: Some(ExchangeResult::CloseBatch(CloseBatchResult::from_items(
                            vec![
                                CloseBatchItem {
                                    instrument: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                                    outcome: CloseBatchOutcome::Submitted(btc_report),
                                },
                                CloseBatchItem {
                                    instrument: InstrumentId::from("ETH-USD-PERP.HYPERLIQUID"),
                                    outcome: CloseBatchOutcome::Unknown(CommandError::new(
                                        "order_outcome_unknown",
                                        "Close order VELO-CLS-ETH timed out awaiting confirmation",
                                    )),
                                },
                                CloseBatchItem {
                                    instrument: InstrumentId::from("SOL-USD-PERP.HYPERLIQUID"),
                                    outcome: CloseBatchOutcome::unsubmitted(CommandError::new(
                                        velo_command::protocol::CLOSE_UNSUBMITTED_DEADLINE_CODE,
                                        "Close batch deadline reached before submission; order was not submitted",
                                    )),
                                },
                            ],
                        ))),
                    },
                };
                let _ = write_frame(&mut stream, &reply).await;
            }
        });

        let mut inst = None;
        let mut live = true;
        let mut out = Vec::new();
        let err = execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut inst,
            &mut live,
            None,
            None,
            None,
            "close all",
            &mut out,
        )
        .await
        .expect_err("incomplete close all batch must exit non-zero");
        let rendered = String::from_utf8(out).unwrap();
        assert!(
            rendered.starts_with("velo: incomplete | close all\n"),
            "expected incomplete header, got:\n{rendered}"
        );
        assert!(
            rendered.contains("SUBMITTED"),
            "missing SUBMITTED:\n{rendered}"
        );
        assert!(
            rendered.contains("92001"),
            "missing BTC order ID:\n{rendered}"
        );
        assert!(rendered.contains("UNKNOWN"), "missing UNKNOWN:\n{rendered}");
        assert!(
            rendered.contains("VELO-CLS-ETH"),
            "missing ETH client order ID:\n{rendered}"
        );
        assert!(
            rendered.contains("UNSUBMITTED"),
            "missing UNSUBMITTED:\n{rendered}"
        );
        assert!(
            rendered.contains("SOL-USD-PERP.HYPERLIQUID"),
            "missing SOL row:\n{rendered}"
        );
        assert!(
            err.to_string().contains("incomplete"),
            "unexpected err: {err}"
        );

        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn close_all_large_truncated_batch_displays_preserved_receipt_exact_counts_and_exits_nonzero()
     {
        use nautilus_model::{
            enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
            identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
            reports::OrderStatusReport,
            types::Quantity,
        };
        use velo_command::{
            ipc::LocalListener,
            protocol::{
                CLOSE_UNSUBMITTED_DEADLINE_CODE, CloseBatchItem, CloseBatchOutcome,
                CloseBatchResult, CloseBatchSummary, CommandResult, IpcRequest,
            },
        };

        let ns = format!("cli-close-all-large-{}", std::process::id());
        let endpoint = Endpoint::with_namespace(Environment::Mainnet, &ns).unwrap();
        let mut listener = LocalListener::bind(&endpoint).unwrap();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            loop {
                let mut stream = tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => match accepted {
                        Ok(stream) => stream,
                        Err(_) => break,
                    },
                };
                let Ok(Some(req)) = read_frame::<_, IpcRequest>(&mut stream).await else {
                    continue;
                };
                let expr = match req {
                    IpcRequest::Command(cmd) => cmd.expression,
                    IpcRequest::GuardedCommand(g) => g.guarded_command.expression,
                    IpcRequest::Control(_) => continue,
                };
                let btc_report = OrderStatusReport::new(
                    AccountId::new("HYPERLIQUID-001"),
                    InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    Some(ClientOrderId::from("VELO-CLS-BTC-LARGE")),
                    VenueOrderId::new("97777"),
                    Some(OrderSide::Sell),
                    OrderType::Market,
                    TimeInForce::Ioc,
                    OrderStatus::Filled,
                    Quantity::from("0.0100"),
                    Quantity::from("0.0100"),
                    1.into(),
                    2.into(),
                    3.into(),
                    None,
                );
                let mut items = vec![CloseBatchItem {
                    instrument: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                    outcome: CloseBatchOutcome::Submitted(btc_report),
                }];
                for idx in 0..100 {
                    items.push(CloseBatchItem {
                        instrument: InstrumentId::from(
                            format!("POS{idx:03}-USD-PERP.HYPERLIQUID").as_str(),
                        ),
                        outcome: CloseBatchOutcome::unsubmitted(CommandError::new(
                            CLOSE_UNSUBMITTED_DEADLINE_CODE,
                            "Close batch deadline reached before submission; order was not submitted",
                        )),
                    });
                }
                let batch = CloseBatchResult {
                    items,
                    omitted: 220,
                    summary: Some(CloseBatchSummary {
                        total: 321,
                        submitted: 1,
                        filled: 1,
                        incomplete: 0,
                        unknown: 0,
                        failed: 0,
                        unsubmitted: 320,
                        flat: 0,
                    }),
                };
                let reply = Reply::CommandResult {
                    simulated: false,
                    result: CommandResult {
                        command: compile(&expr).unwrap(),
                        limit: None,
                        quote: None,
                        market_estimate: None,
                        exchange: Some(ExchangeResult::CloseBatch(batch)),
                    },
                };
                let _ = write_frame(&mut stream, &reply).await;
            }
        });

        let mut inst = None;
        let mut live = true;
        let mut out = Vec::new();
        let err = execute_on_endpoint(
            &endpoint,
            false,
            Environment::Mainnet,
            &mut inst,
            &mut live,
            None,
            None,
            None,
            "close all",
            &mut out,
        )
        .await
        .expect_err("truncated close all batch with 320 unsubmitted items must exit non-zero");
        let rendered = String::from_utf8(out).unwrap();
        assert!(
            rendered.starts_with("velo: incomplete | close all\n"),
            "expected incomplete header, got:\n{rendered}"
        );
        assert!(
            rendered.contains("Close Summary"),
            "expected Close Summary table:\n{rendered}"
        );
        assert!(
            rendered.contains("97777") && rendered.contains("0.0100"),
            "preserved BTC filled order ID and qty must appear:\n{rendered}"
        );
        assert!(
            rendered.contains("321") && rendered.contains("320") && rendered.contains("220"),
            "exact total (321), unsubmitted (320), and omitted (220) counts must appear:\n{rendered}"
        );
        assert!(
            rendered.contains(
                "220 additional results omitted (1 submitted, 0 unknown, 0 failed, 320 unsubmitted total)"
            ),
            "omitted footer must report truthful counts:\n{rendered}"
        );
        assert!(
            err.to_string().contains("incomplete"),
            "unexpected err: {err}"
        );

        let _ = stop_tx.send(());
        server.await.unwrap();
    }
}
