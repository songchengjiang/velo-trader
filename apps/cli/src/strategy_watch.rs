use std::{
    error::Error,
    future::pending,
    io::{self, Write},
    path::Path,
    time::Duration,
};

use tokio::{
    sync::watch,
    time::{self, MissedTickBehavior},
};
use velo_command::{
    dsl::compile,
    protocol::{Environment, ExchangeResult, Reply},
};

use crate::{
    SessionInput, command_status, command_timeout, output, send_command, terminal_command_error,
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

pub(crate) fn command(expression: &str) -> io::Result<Option<String>> {
    let mut words = expression.split_whitespace();
    if words.next() != Some("strat") || words.next() != Some("status") {
        return Ok(None);
    }
    let arguments: Vec<_> = words.collect();
    let status = match arguments.as_slice() {
        ["--watch"] => "strat status".to_owned(),
        [target, "--watch"] | ["--watch", target] if *target != "--watch" => {
            format!("strat status {target}")
        }
        _ if arguments.contains(&"--watch") => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Usage: strat status [<strategy|run-id|*>] [--watch]",
            ));
        }
        _ => return Ok(None),
    };
    compile(&status).map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    Ok(Some(status))
}

pub(crate) async fn run(
    environment: Environment,
    instrument: Option<&str>,
    workdir: Option<&Path>,
    expression: &str,
    interrupt: &mut Interrupt,
    input: Option<&mut SessionInput>,
) -> Result<(), Box<dyn Error>> {
    let watch = async {
        if let Some(mut screen) = screen::WatchScreen::enter()? {
            let (frames, status) = watch::channel(String::new());
            return tokio::select! {
                result = screen.run(status) => Ok(result?),
                result = refresh(environment, instrument, workdir, expression, |frame| {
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
            result = refresh(environment, instrument, workdir, expression, |frame| {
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
    environment: Environment,
    instrument: Option<&str>,
    workdir: Option<&Path>,
    expression: &str,
    mut publish: impl FnMut(String) -> io::Result<()>,
) -> Result<(), Box<dyn Error>> {
    let mut clock = time::interval(REFRESH_INTERVAL);
    clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let timeout = command_timeout(environment, expression);
    let displayed_command = expression.replace(char::is_control, " ");
    loop {
        clock.tick().await;
        let (simulated, result) = match send_command(
            environment,
            expression,
            instrument,
            workdir,
            None,
            timeout,
        )
        .await?
        {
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
        let status = command_status(environment, simulated, false);
        let mut frame = Vec::new();
        writeln!(frame, "velo: {status} | {displayed_command} --watch")?;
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
            // The stdout console handle is owned by the process. Save its mode to restore on exit.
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
            // This is the same stdout console handle and mode read in enable.
            unsafe { SetConsoleMode(self.handle, self.mode) };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::command;

    #[test]
    fn recognizes_watch_only_for_valid_strategy_status_commands() {
        for (expression, expected) in [
            ("strat status --watch", "strat status"),
            ("strat status * --watch", "strat status *"),
            (
                "strat status observe_btc --watch",
                "strat status observe_btc",
            ),
            (
                "strat status --watch 396-1796557780201546400",
                "strat status 396-1796557780201546400",
            ),
        ] {
            assert_eq!(command(expression).unwrap().as_deref(), Some(expected));
        }
        for expression in ["strat status observe_btc", "strat stop observe_btc --watch"] {
            assert!(command(expression).unwrap().is_none());
        }
        for expression in [
            "strat status --watch --watch",
            "strat status --watch foo bar",
            "strat status --watch \"",
        ] {
            assert!(command(expression).is_err(), "{expression}");
        }
    }
}
