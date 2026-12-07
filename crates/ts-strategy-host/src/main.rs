mod connection;
mod runtime;

use std::{
    error::Error,
    ffi::OsString,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    process::ExitCode,
};

use velo_command::strategy::{StrategyHostReply, StrategyHostRequest, StrategyMarketCallbacks};

use connection::{Connection, connect};
use runtime::{MarketEvent, StrategyRuntime};

const MAX_SOURCE_BYTES: usize = 1024 * 1024;
const MAX_ERROR_CHARS: usize = 2048;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ts-strategy-host: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let path = source_path(std::env::args_os().skip(1))?;
    let connection = connect();
    let (mut runtime, callbacks) = match initialize(&path, connection.clone()).await {
        Ok(prepared) => prepared,
        Err(message) => {
            connection.borrow_mut().send(&failure(message))?;
            return Ok(());
        }
    };
    connection
        .borrow_mut()
        .send(&StrategyHostReply::Ready { callbacks })?;

    let mut bound_instrument = None;
    let mut stopping = false;
    loop {
        let request = connection.borrow_mut().receive()?;
        let Some(request) = request else { break };
        let finished = matches!(request, StrategyHostRequest::FinishStop);
        let result = match request {
            StrategyHostRequest::TradeResult { id, result } if bound_instrument.is_some() => {
                runtime.complete_trade(id, &result).await
            }
            StrategyHostRequest::FinishStop if stopping => Ok(Vec::new()),
            _ if stopping => Err("Unexpected request while the strategy is stopping".to_owned()),
            StrategyHostRequest::Start { instrument_id } if bound_instrument.is_none() => {
                bound_instrument = Some(instrument_id);
                runtime.invoke("on_start", None).await
            }
            StrategyHostRequest::Quote { quote }
                if bound_instrument == Some(quote.instrument_id) =>
            {
                runtime.invoke_market(MarketEvent::Quote(&quote)).await
            }
            StrategyHostRequest::TradeTick { trade }
                if bound_instrument == Some(trade.instrument_id) =>
            {
                runtime.invoke_market(MarketEvent::Trade(&trade)).await
            }
            StrategyHostRequest::BookDeltas { deltas }
                if bound_instrument == Some(deltas.instrument_id) =>
            {
                runtime
                    .invoke_market(MarketEvent::BookDeltas(&deltas))
                    .await
            }
            StrategyHostRequest::Bar { bar } if bound_instrument == Some(bar.instrument_id()) => {
                runtime.invoke_market(MarketEvent::Bar(&bar)).await
            }
            StrategyHostRequest::Quote { .. }
            | StrategyHostRequest::TradeTick { .. }
            | StrategyHostRequest::BookDeltas { .. }
            | StrategyHostRequest::Bar { .. } => {
                Err("Market event does not match the strategy's instrument".to_owned())
            }
            StrategyHostRequest::Stop if bound_instrument.is_some() => {
                stopping = true;
                runtime.invoke("on_stop", None).await
            }
            _ => Err("Unexpected strategy lifecycle request".to_owned()),
        };
        let reply = match result {
            Ok(logs) => StrategyHostReply::Completed { logs },
            Err(message) => failure(message),
        };
        connection.borrow_mut().send(&reply)?;
        if finished || matches!(reply, StrategyHostReply::Failed { .. }) {
            break;
        }
    }
    Ok(())
}

fn failure(message: String) -> StrategyHostReply {
    StrategyHostReply::Failed {
        message: message.chars().take(MAX_ERROR_CHARS).collect(),
    }
}

fn source_path(mut args: impl Iterator<Item = OsString>) -> Result<PathBuf, &'static str> {
    match (args.next(), args.next(), args.next()) {
        (Some(flag), Some(path), None) if flag == "--source" => Ok(path.into()),
        _ => Err("usage: ts-strategy-host --source <file>"),
    }
}

async fn initialize(
    path: &Path,
    connection: Connection,
) -> Result<(StrategyRuntime, StrategyMarketCallbacks), String> {
    let file =
        File::open(path).map_err(|error| format!("Could not open strategy source: {error}"))?;
    let mut source = String::new();
    file.take(MAX_SOURCE_BYTES as u64 + 1)
        .read_to_string(&mut source)
        .map_err(|error| format!("Could not read UTF-8 strategy source: {error}"))?;
    if source.len() > MAX_SOURCE_BYTES {
        return Err(format!("Strategy source exceeds {MAX_SOURCE_BYTES} bytes"));
    }
    StrategyRuntime::new(path, &source, Some(connection)).await
}
