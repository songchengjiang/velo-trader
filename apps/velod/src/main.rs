mod command;
mod local;

use std::io::{self, Write};
use std::process::ExitCode;

use clap::Parser;
use serde::Serialize;
use thiserror::Error;
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use velo_command::ipc::{Endpoint, LocalListener};
use velod::{Environment, Service, ServiceError, ServiceStatus};

#[derive(Parser)]
#[command(version, about = "Run the local Velo service with an offline engine")]
struct Args {
    /// Select the isolated execution environment (paper or testnet).
    #[arg(long, default_value_t)]
    environment: Environment,

    /// Stop when standard input closes, for use by a process supervisor.
    #[arg(long)]
    shutdown_on_stdin_eof: bool,
}

#[derive(Debug, Error)]
enum RunError {
    #[error(transparent)]
    Service(#[from] ServiceError),
    #[error("could not register shutdown listeners: {0}")]
    ShutdownSetup(#[source] io::Error),
    #[error("could not start local command service: {0}")]
    IpcSetup(#[source] io::Error),
    #[error("local command service failed: {0}")]
    Ipc(#[source] io::Error),
    #[error("could not report process status: {0}")]
    Status(#[source] io::Error),
}

impl RunError {
    const fn code(&self) -> &'static str {
        match self {
            Self::Service(_) => "engine_init_failed",
            Self::ShutdownSetup(_) => "shutdown_setup_failed",
            Self::IpcSetup(_) => "ipc_setup_failed",
            Self::Ipc(_) => "ipc_failed",
            Self::Status(_) => "status_output_failed",
        }
    }
}

fn main() -> ExitCode {
    match run(Args::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("velod [{}]: {error}", error.code());
            ExitCode::FAILURE
        }
    }
}

fn run(args: Args) -> Result<(), RunError> {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(RunError::ShutdownSetup)?;
    let listener = {
        let _guard = runtime.enter();
        let endpoint = Endpoint::for_environment(args.environment).map_err(RunError::IpcSetup)?;
        LocalListener::bind(&endpoint).map_err(RunError::IpcSetup)?
    };
    let service = Service::start(args.environment)?;
    let stdin_eof = args
        .shutdown_on_stdin_eof
        .then(watch_stdin_eof)
        .transpose()
        .map_err(RunError::ShutdownSetup)?;

    runtime.block_on(async {
        let signals = Signals::register().map_err(RunError::ShutdownSetup)?;
        report(service.status()).map_err(RunError::Status)?;
        local::run(listener, wait_for_shutdown(signals, stdin_eof))
            .await
            .map_err(RunError::Ipc)
    })?;

    drop(service);
    report(&ServiceStatus::ProcessStopped).map_err(RunError::Status)
}

fn report(message: &impl Serialize) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, message)?;
    writeln!(stdout)?;
    stdout.flush()
}

fn watch_stdin_eof() -> io::Result<oneshot::Receiver<io::Result<()>>> {
    let (send, receive) = oneshot::channel();
    std::thread::Builder::new()
        .name("velod-stdin-eof".into())
        .spawn(move || {
            let result = io::copy(&mut io::stdin().lock(), &mut io::sink()).map(|_| ());
            let _ = send.send(result);
        })?;
    Ok(receive)
}

async fn wait_for_shutdown(
    signals: Signals,
    stdin_eof: Option<oneshot::Receiver<io::Result<()>>>,
) -> io::Result<()> {
    if let Some(stdin_eof) = stdin_eof {
        tokio::select! {
            result = signals.wait() => result,
            result = stdin_eof => result.map_err(io::Error::other)?,
        }
    } else {
        signals.wait().await
    }
}

#[cfg(unix)]
struct Signals {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    fn register() -> io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};

        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    async fn wait(mut self) -> io::Result<()> {
        let event = tokio::select! {
            event = self.interrupt.recv() => event,
            event = self.terminate.recv() => event,
        };
        received_signal(event)
    }
}

#[cfg(windows)]
struct Signals(tokio::signal::windows::CtrlC);

#[cfg(windows)]
impl Signals {
    fn register() -> io::Result<Self> {
        tokio::signal::windows::ctrl_c().map(Self)
    }

    async fn wait(mut self) -> io::Result<()> {
        received_signal(self.0.recv().await)
    }
}

fn received_signal(event: Option<()>) -> io::Result<()> {
    event.ok_or_else(|| io::Error::other("shutdown signal listener closed"))
}
