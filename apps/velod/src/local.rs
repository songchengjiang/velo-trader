use std::{future::Future, io, sync::Arc, time::Duration};

use tokio::{sync::Semaphore, time::timeout};
use velo_command::{
    ipc::{FrameError, LocalConnection, LocalListener, read_frame, write_frame},
    protocol::{CommandError, Environment, Reply, Request},
};

use crate::{
    live::LiveExecution,
    reporting::{Report, Reports},
    testnet::{MarketData, Snapshot},
};

const MAX_CONNECTIONS: usize = 32;
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn run(
    mut listener: LocalListener,
    shutdown: impl Future<Output = io::Result<()>>,
    market_data: Option<MarketData>,
    execution: Option<Arc<LiveExecution>>,
    reports: Reports,
) -> io::Result<()> {
    let available = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            result = &mut shutdown => return result,
            connection = listener.accept() => {
                let stream = connection?;
                if let Ok(permit) = available.clone().try_acquire_owned() {
                    let market_data = market_data.clone();
                    let execution = execution.clone();
                    let reports = reports.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        serve(stream, market_data, execution.as_deref(), &reports).await;
                    });
                }
            }
        }
    }
}

async fn serve(
    mut stream: LocalConnection,
    market_data: Option<MarketData>,
    execution: Option<&LiveExecution>,
    reports: &Reports,
) {
    let reply = match timeout(FRAME_TIMEOUT, read_frame(&mut stream)).await {
        Ok(Ok(Some(Request { expression }))) if let Some(execution) = execution => {
            let quote = || {
                market_data.as_ref().and_then(|quotes| {
                    quotes
                        .borrow()
                        .as_ref()
                        .and_then(Snapshot::fresh)
                        .map(|(_, quote)| quote)
                })
            };
            match crate::execution::execute(execution, &expression, quote).await {
                Ok(result) => Reply::CommandResult {
                    simulated: false,
                    result,
                },
                Err(error) => Reply::CommandError { error },
            }
        }
        Ok(Ok(Some(Request { expression }))) => {
            let (environment, market) = match &market_data {
                Some(quotes) => (Environment::Testnet, Some(quotes.borrow())),
                None => (Environment::Paper, None),
            };
            let market = market
                .as_deref()
                .and_then(Option::as_ref)
                .and_then(Snapshot::fresh);
            Reply::from(crate::command::evaluate(&expression, environment, market))
        }
        Ok(Err(error)) => Reply::CommandError {
            error: frame_error(error),
        },
        Ok(Ok(None)) | Err(_) => return,
    };
    let sent = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
    reports.send(Report::Command(reply));
    if matches!(sent, Ok(Err(FrameError::InvalidLength { .. }))) {
        let reply = Reply::CommandError {
            error: CommandError::new(
                "response_too_large",
                "The result exceeds the CLI response size limit. Check the velod output.",
            ),
        };
        let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
    }
}

fn frame_error(error: FrameError) -> CommandError {
    let code = match error {
        FrameError::UnsupportedVersion { .. } => "unsupported_version",
        _ => "invalid_frame",
    };
    CommandError::new(code, error.to_string())
}
