mod connection;

use std::{error::Error, ffi::OsString, path::PathBuf, process::ExitCode};

use velo_command::strategy::{
    LIVE_PENDING_TRADES, SIMULATED_PENDING_TRADES, STRATEGY_PENDING_TRADES_ENV, StrategyHostReply,
    StrategyHostRequest,
};
use velo_ts_runtime::{MarketEvent, SharedChannel, StrategyRuntime, read_source};

use connection::connect;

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
    let (path, indicator_dir) = source_paths(std::env::args_os().skip(1))?;
    let pending_trade_limit = match std::env::var(STRATEGY_PENDING_TRADES_ENV) {
        Ok(value) => value
            .parse::<usize>()
            .ok()
            .filter(|limit| (1..=LIVE_PENDING_TRADES).contains(limit))
            .ok_or("Invalid strategy pending trade limit")?,
        Err(std::env::VarError::NotPresent) => SIMULATED_PENDING_TRADES,
        Err(error) => return Err(error.into()),
    };
    let connection = connect(pending_trade_limit);
    let channel: SharedChannel = connection.clone();
    let initialized = async {
        let source = read_source(&path)?;
        StrategyRuntime::new(&path, &source, Some(channel), indicator_dir).await
    };
    let (mut runtime, callbacks, indicators) = match initialized.await {
        Ok(prepared) => prepared,
        Err(message) => {
            connection.borrow_mut().send(&failure(message))?;
            return Ok(());
        }
    };
    connection.borrow_mut().send(&StrategyHostReply::Ready {
        callbacks,
        indicators,
        execution_callbacks: runtime.execution_callbacks,
    })?;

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
            StrategyHostRequest::Start {
                instrument_id,
                bar_type,
                indicator_bars,
            } if bound_instrument.is_none() => {
                bound_instrument = Some(instrument_id);
                runtime.start(instrument_id, bar_type, indicator_bars).await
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
            StrategyHostRequest::Execution { execution }
                if bound_instrument == Some(execution.owner().1) =>
            {
                runtime.invoke_execution(&execution).await
            }
            StrategyHostRequest::Execution { .. } => {
                Err("Execution event does not match the strategy's instrument".to_owned())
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

fn source_paths(
    mut args: impl Iterator<Item = OsString>,
) -> Result<(PathBuf, Option<PathBuf>), &'static str> {
    const USAGE: &str = "usage: ts-strategy-host --source <file> [--indicators <dir>]";
    let (Some(flag), Some(path)) = (args.next(), args.next()) else {
        return Err(USAGE);
    };
    if flag != "--source" {
        return Err(USAGE);
    }
    let indicators = match (args.next(), args.next(), args.next()) {
        (Some(flag), Some(directory), None) if flag == "--indicators" => Some(directory.into()),
        (None, None, None) => None,
        _ => return Err(USAGE),
    };
    Ok((path.into(), indicators))
}
