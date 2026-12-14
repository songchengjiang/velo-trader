//! Isolated strategy-host subprocess mode (`VELO_RUNNER_MODE=strategy-host`).
//!
//! Connects synchronously via `velo_command::ipc::connect_sync` to the one-shot endpoint
//! created by `velod`, authenticates with the 32-byte raw token, and drives `StrategyRuntime`
//! over `strategy_wire` v2 (`SyncWireReader` / `SyncWireWriter`).

use std::{
    cell::RefCell,
    env,
    error::Error,
    io::{self, Read as _, Write as _},
    path::PathBuf,
    process::ExitCode,
    rc::Rc,
};

use velo_command::{
    ipc::{Endpoint, SyncLocalClient, connect_sync},
    strategy::{
        LIVE_PENDING_TRADES, SIMULATED_PENDING_TRADES, STRATEGY_PENDING_TRADES_ENV, StrategyQuery,
        StrategyQueryResult, StrategyTrade,
    },
    strategy_wire::{
        STRATEGY_ENDPOINT_ENV, STRATEGY_INDICATORS_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV,
        SyncWireReader, SyncWireWriter, WireError, WireReply, WireRequest, decode_token_hex,
    },
};
use velo_ts_runtime::{
    MarketEvent, SharedChannel, StrategyHostChannel, StrategyRuntime, read_source,
};

const MAX_ERROR_CHARS: usize = 2048;

pub fn run_strategy_host() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("velo-runner (strategy-host): {error}");
            ExitCode::FAILURE
        }
    }
}

struct WireChannel {
    reader: SyncWireReader<SyncLocalClient>,
    writer: SyncWireWriter<SyncLocalClient>,
    next_id: u32,
    pending_trade_limit: usize,
}

impl WireChannel {
    fn new(
        read_stream: SyncLocalClient,
        write_stream: SyncLocalClient,
        pending_trade_limit: usize,
    ) -> Self {
        Self {
            reader: SyncWireReader::new(read_stream),
            writer: SyncWireWriter::new(write_stream),
            next_id: 1,
            pending_trade_limit,
        }
    }

    fn receive(&mut self) -> Result<Option<WireRequest>, WireError> {
        // A stale completion is fully framed. Discard it without touching
        // this session's pending query or trade promise.
        loop {
            match self.reader.read_request() {
                Err(WireError::StaleResult) => continue,
                request => return request,
            }
        }
    }

    fn send(&mut self, reply: &WireReply) -> Result<(), WireError> {
        self.writer.write_reply(reply)
    }

    fn allocate_id(&mut self) -> io::Result<u32> {
        let id = self.next_id;
        self.next_id = id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("Strategy request ID exhausted"))?;
        Ok(id)
    }
}

impl StrategyHostChannel for WireChannel {
    fn pending_trade_limit(&self) -> usize {
        self.pending_trade_limit
    }

    fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult> {
        let id = self.allocate_id()?;
        self.send(&WireReply::Query { id, query })
            .map_err(io::Error::other)?;
        match self.receive().map_err(io::Error::other)? {
            Some(WireRequest::QueryResult {
                id: received,
                result,
            }) if received == id => Ok(result),
            Some(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Unexpected strategy query response",
            )),
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Strategy query connection closed",
            )),
        }
    }

    fn trade(&mut self, trade: StrategyTrade, after: Option<u32>) -> io::Result<u32> {
        if !self
            .reader
            .context()
            .session()
            .map_err(io::Error::other)?
            .authorize(&trade)
        {
            return Err(io::Error::other("unauthorized instrument"));
        }
        let id = self.allocate_id()?;
        self.send(&WireReply::Trade { id, trade, after })
            .map_err(io::Error::other)?;
        Ok(id)
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let raw_endpoint = env::var(STRATEGY_ENDPOINT_ENV)
        .map_err(|_| format!("Missing required environment variable {STRATEGY_ENDPOINT_ENV}"))?;
    let endpoint = Endpoint::from_raw_name(raw_endpoint)?;

    let token_hex = env::var(STRATEGY_TOKEN_ENV)
        .map_err(|_| format!("Missing required environment variable {STRATEGY_TOKEN_ENV}"))?;
    let token = decode_token_hex(&token_hex)?;

    let source_path =
        PathBuf::from(env::var_os(STRATEGY_SOURCE_ENV).ok_or_else(|| {
            format!("Missing required environment variable {STRATEGY_SOURCE_ENV}")
        })?);
    let indicator_dir = env::var_os(STRATEGY_INDICATORS_ENV).map(PathBuf::from);
    let pending_trade_limit = match env::var(STRATEGY_PENDING_TRADES_ENV) {
        Ok(value) => value
            .parse::<usize>()
            .ok()
            .filter(|limit| (1..=LIVE_PENDING_TRADES).contains(limit))
            .ok_or("Invalid strategy pending trade limit")?,
        Err(env::VarError::NotPresent) => SIMULATED_PENDING_TRADES,
        Err(error) => return Err(error.into()),
    };

    let mut stream = connect_sync(&endpoint)?;
    stream.write_all(&token)?;
    stream.flush()?;
    let mut preface = [0; 2];
    stream.read_exact(&mut preface)?;
    if preface != velo_command::strategy_wire::PREFACE {
        return Err("strategy wire version mismatch".into());
    }
    let write_stream = stream.try_clone()?;

    let connection = Rc::new(RefCell::new(WireChannel::new(
        stream,
        write_stream,
        pending_trade_limit,
    )));
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    runtime.block_on(run_loop(connection, source_path, indicator_dir))
}

async fn run_loop(
    connection: Rc<RefCell<WireChannel>>,
    path: PathBuf,
    indicator_dir: Option<PathBuf>,
) -> Result<(), Box<dyn Error>> {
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

    connection.borrow_mut().send(&WireReply::Ready {
        callbacks,
        indicators,
        execution_callbacks: runtime.execution_callbacks,
        param_schema: runtime.param_schema().clone(),
        initial_params: runtime.params().clone(),
        commands: runtime.commands().to_vec(),
    })?;

    let mut bound: Option<velo_command::strategy_wire::Session> = None;
    let mut stopping = false;
    let mut warming_up = false;
    loop {
        let request = connection.borrow_mut().receive()?;
        let Some(request) = request else { break };
        let finished = matches!(request, WireRequest::FinishStop);
        let (reply, recoverable_error) = match request {
            WireRequest::UpdateParams {
                updates,
                expected_version,
            } if !stopping => match runtime.update_params(updates, expected_version).await {
                Ok((version, params, logs)) => (
                    WireReply::ParamsUpdated {
                        version,
                        params,
                        logs,
                    },
                    false,
                ),
                Err(message) => (
                    failure(message),
                    !runtime.is_oom() && runtime.guard_fault().is_none(),
                ),
            },
            WireRequest::InvokeCommand {
                command,
                args,
                allow_trades,
            } if !stopping => match runtime.invoke_command(&command, args, allow_trades).await {
                Ok((data, logs)) => (WireReply::CommandCompleted { data, logs }, false),
                Err(message) => (
                    failure(message),
                    !runtime.is_oom() && runtime.guard_fault().is_none(),
                ),
            },
            other => {
                let result = match other {
                    WireRequest::InputGap {
                        instrument_id,
                        source,
                    } if bound.is_some() => runtime.invalidate(instrument_id, source).await,
                    WireRequest::TradeResult { id, result } => {
                        let session = connection.borrow().reader.context().session()?.session_id;
                        runtime.complete_trade(session, id, &result).await
                    }
                    WireRequest::FinishStop if stopping => Ok(Vec::new()),
                    _ if stopping => {
                        Err("Unexpected request while the strategy is stopping".to_owned())
                    }
                    WireRequest::Start {
                        session,
                        bar_type,
                        indicator_bars,
                        bar_type_table,
                        initial_params,
                    } if bound.is_none() => {
                        bound = Some(session.clone());
                        runtime
                            .start_session(
                                session,
                                bar_type,
                                indicator_bars,
                                bar_type_table,
                                initial_params,
                            )
                            .await
                    }
                    WireRequest::Warmup(enabled) if bound.is_some() && enabled != warming_up => {
                        warming_up = enabled;
                        Ok(Vec::new())
                    }
                    WireRequest::Quote(quote)
                        if bound
                            .as_ref()
                            .is_some_and(|s| s.instrument_table.contains(&quote.instrument_id)) =>
                    {
                        runtime
                            .process_market(MarketEvent::Quote(&quote), warming_up)
                            .await
                    }
                    WireRequest::TradeTick(trade)
                        if bound
                            .as_ref()
                            .is_some_and(|s| s.instrument_table.contains(&trade.instrument_id)) =>
                    {
                        runtime
                            .process_market(MarketEvent::Trade(&trade), warming_up)
                            .await
                    }
                    WireRequest::BookDeltas(deltas)
                        if bound.as_ref().is_some_and(|s| {
                            s.instrument_table.contains(&deltas.instrument_id)
                        }) =>
                    {
                        runtime
                            .process_market(MarketEvent::BookDeltas(&deltas), warming_up)
                            .await
                    }
                    WireRequest::Bar(bar)
                        if bound
                            .as_ref()
                            .is_some_and(|s| s.instrument_table.contains(&bar.instrument_id())) =>
                    {
                        runtime
                            .process_market(MarketEvent::Bar(&bar), warming_up)
                            .await
                    }
                    WireRequest::Execution(execution)
                        if bound
                            .as_ref()
                            .is_some_and(|s| s.instrument_table.contains(&execution.owner().1)) =>
                    {
                        runtime.invoke_execution(&execution).await
                    }
                    WireRequest::Execution(_) => {
                        Err("Execution event does not match the strategy's instrument".to_owned())
                    }
                    WireRequest::Quote(_)
                    | WireRequest::TradeTick(_)
                    | WireRequest::BookDeltas(_)
                    | WireRequest::Bar(_) => {
                        Err("Market event does not match the strategy's instrument".to_owned())
                    }
                    WireRequest::Stop if bound.is_some() => {
                        stopping = true;
                        runtime.invoke("on_stop", None).await
                    }
                    _ => Err("Unexpected strategy lifecycle request".to_owned()),
                };
                let reply = match result {
                    Ok(logs) => WireReply::Completed { logs },
                    Err(message) => failure(message),
                };
                (reply, false)
            }
        };

        connection.borrow_mut().send(&reply)?;
        if finished || (matches!(reply, WireReply::Failed { .. }) && !recoverable_error) {
            break;
        }
    }
    Ok(())
}

fn failure(message: String) -> WireReply {
    WireReply::Failed {
        message: message.chars().take(MAX_ERROR_CHARS).collect(),
    }
}
