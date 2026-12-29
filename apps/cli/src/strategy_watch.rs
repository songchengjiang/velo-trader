use std::{
    error::Error,
    future::pending,
    io::{self, Write},
    time::Duration,
};

use tokio::{
    sync::watch,
    time::{self, MissedTickBehavior},
};
use velo_command::{
    command::{Command, StratCmd},
    protocol::{Environment, ExchangeResult, Reply, Request},
};

use crate::{
    SessionInput, command_status, command_timeout, daemon::SessionClient, output,
    terminal_command_error,
};

mod screen;
mod terminal;

const REFRESH_INTERVAL: Duration = Duration::from_secs(1);

#[cfg(unix)]
pub(crate) type Interrupt = tokio::signal::unix::Signal;
#[cfg(windows)]
pub(crate) type Interrupt = tokio::signal::windows::CtrlC;

#[cfg(unix)]
pub(crate) fn interrupt() -> io::Result<Interrupt> {
    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
}

#[cfg(windows)]
pub(crate) fn interrupt() -> io::Result<Interrupt> {
    tokio::signal::windows::ctrl_c()
}

pub(crate) fn extract_watch_command(cmd: &Command) -> Option<(Command, String)> {
    let Command::Strat {
        cmd:
            StratCmd::Status {
                target,
                watch: true,
                ..
            },
    } = cmd
    else {
        return None;
    };
    let label = match target.as_deref() {
        Some(t) => format!("strat status {t} --watch"),
        None => "strat status --watch".to_owned(),
    };
    let poll = Command::Strat {
        cmd: StratCmd::Status {
            target: target.clone(),
            watch: false,
            all: false,
        },
    };
    Some((poll, label))
}

#[expect(clippy::too_many_arguments)]
pub(crate) async fn run(
    client: &mut SessionClient,
    environment: Environment,
    instrument: Option<&str>,
    project_scoped: bool,
    poll_cmd: Command,
    label: &str,
    interrupt: &mut Interrupt,
    input: Option<&mut SessionInput>,
) -> Result<(), Box<dyn Error>> {
    let watch = async {
        if let Some(mut screen) = screen::WatchScreen::enter()? {
            let (frames, status) = watch::channel(String::new());
            return tokio::select! {
                result = screen.run(status) => Ok(result?),
                result = refresh(client, environment, instrument, project_scoped, poll_cmd, label, |frame| {
                    frames.send_replace(frame);
                    Ok(())
                }) => result,
            };
        }
        let exit_hint = if input.is_some() {
            "Refreshing every second. Press Ctrl+C or type q and Enter to exit.\n"
        } else {
            "Refreshing every second. Press Ctrl+C to exit.\n"
        };
        tokio::select! {
            result = quit_from_line_input(input) => Ok(result?),
            result = refresh(client, environment, instrument, project_scoped, poll_cmd, label, |frame| {
                let mut stdout = io::stdout().lock();
                stdout.write_all(exit_hint.as_bytes())?;
                stdout.write_all(frame.as_bytes())?;
                stdout.flush()
            }) => result,
        }
    };
    tokio::select! {
        biased;
        _ = interrupt.recv() => Ok(()),
        result = watch => result,
    }
}

pub(crate) async fn quit_from_line_input(input: Option<&mut SessionInput>) -> io::Result<()> {
    let Some(input) = input else {
        return pending().await;
    };
    loop {
        let line = input.read_line().await?;
        if line.is_empty() || line.trim().eq_ignore_ascii_case("q") {
            return Ok(());
        }
    }
}

async fn refresh(
    client: &mut SessionClient,
    environment: Environment,
    instrument: Option<&str>,
    project_scoped: bool,
    poll_cmd: Command,
    label: &str,
    mut publish: impl FnMut(String) -> io::Result<()>,
) -> Result<(), Box<dyn Error>> {
    let mut clock = time::interval(REFRESH_INTERVAL);
    clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let timeout = command_timeout(environment, &poll_cmd);
    let displayed = label.replace(char::is_control, " ");
    loop {
        clock.tick().await;
        let req = Request {
            command: poll_cmd.clone(),
            instrument: instrument.map(str::to_owned),
            project_scoped,
        };
        let (simulated, result) = match client.send_command(&req, timeout, true).await? {
            Reply::CommandResult { simulated, result } => (simulated, result),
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
        if !matches!(
            result.exchange.as_ref(),
            Some(ExchangeResult::StrategyRuns(_))
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "velod did not return strategy status",
            )
            .into());
        }
        let status = command_status(environment, simulated);
        let mut frame = Vec::new();
        writeln!(frame, "velo: {status} | {displayed}")?;
        output::write_result(&mut frame, &result)?;
        publish(String::from_utf8(frame)?)?;
    }
}

fn write_stdout(buffer: &[u8]) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    stdout.write_all(buffer)?;
    stdout.flush()
}

#[cfg(windows)]
mod console {
    use std::{io, os::windows::io::AsRawHandle};

    use windows_sys::Win32::{
        Foundation::HANDLE,
        System::Console::{
            ENABLE_PROCESSED_OUTPUT, ENABLE_VIRTUAL_TERMINAL_PROCESSING, GetConsoleMode,
            SetConsoleMode,
        },
    };

    pub(super) struct VirtualTerminal {
        handle: HANDLE,
        mode: u32,
    }

    impl VirtualTerminal {
        pub(super) fn enable() -> Option<Self> {
            let handle = io::stdout().as_raw_handle();
            let mut mode = 0;
            unsafe {
                if GetConsoleMode(handle, &mut mode) == 0
                    || SetConsoleMode(
                        handle,
                        mode | ENABLE_PROCESSED_OUTPUT | ENABLE_VIRTUAL_TERMINAL_PROCESSING,
                    ) == 0
                {
                    return None;
                }
            }
            Some(Self { handle, mode })
        }
    }

    impl Drop for VirtualTerminal {
        fn drop(&mut self) {
            unsafe { SetConsoleMode(self.handle, self.mode) };
        }
    }
}
