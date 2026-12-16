//! Isolated strategy-host subprocess mode (`VELO_RUNNER_MODE=strategy-host`).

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
    strategy::{StrategyQuery, StrategyQueryResult},
    strategy_wire::{
        STRATEGY_ENDPOINT_ENV, STRATEGY_INDICATORS_ENV, STRATEGY_SOURCE_ENV, STRATEGY_TOKEN_ENV,
        SyncWireReader, SyncWireWriter, WireError, WireReply, WireRequest, WireTradeAction,
        decode_token_hex,
    },
};
use velo_ts_runtime::{
    MarketEvent, RuntimeGuardConfig, SharedChannel, StrategyHostChannel, StrategyRuntime,
    read_source,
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
    pending_trades: Vec<WireTradeAction>,
}

impl WireChannel {
    fn new(read_stream: SyncLocalClient, write_stream: SyncLocalClient) -> Self {
        Self {
            reader: SyncWireReader::new(read_stream),
            writer: SyncWireWriter::new(write_stream),
            next_id: 1,
            pending_trades: Vec::new(),
        }
    }
    fn receive(&mut self) -> Result<Option<WireRequest>, WireError> {
        loop {
            match self.reader.read_request() {
                Err(WireError::StaleResult) => continue,
                req => return req,
            }
        }
    }
    fn send(&mut self, reply: &WireReply) -> Result<(), WireError> {
        self.writer.write_reply(reply)
    }
    fn sync_writer_context(&mut self) {
        self.writer.sync_context(self.reader.context());
    }
    fn take_pending_trades(&mut self) -> Vec<WireTradeAction> {
        std::mem::take(&mut self.pending_trades)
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
    fn push_trade(&mut self, action: WireTradeAction) -> io::Result<()> {
        if !self
            .reader
            .context()
            .session()
            .map_err(io::Error::other)?
            .authorize(&action.trade)
        {
            return Err(io::Error::other("unauthorized instrument"));
        }
        self.pending_trades.push(action);
        Ok(())
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let endpoint = Endpoint::from_raw_name(
        env::var(STRATEGY_ENDPOINT_ENV).map_err(|_| format!("Missing {STRATEGY_ENDPOINT_ENV}"))?,
    )?;
    let token = decode_token_hex(
        &env::var(STRATEGY_TOKEN_ENV).map_err(|_| format!("Missing {STRATEGY_TOKEN_ENV}"))?,
    )?;
    let source_path = PathBuf::from(
        env::var_os(STRATEGY_SOURCE_ENV).ok_or_else(|| format!("Missing {STRATEGY_SOURCE_ENV}"))?,
    );
    let indicator_dir = env::var_os(STRATEGY_INDICATORS_ENV).map(PathBuf::from);
    let mut stream = connect_sync(&endpoint)?;
    stream.write_all(&token)?;
    stream.flush()?;
    let mut preface = [0; 2];
    stream.read_exact(&mut preface)?;
    if preface != velo_command::strategy_wire::PREFACE {
        return Err("strategy wire version mismatch".into());
    }
    let write_stream = stream.try_clone()?;
    let connection = Rc::new(RefCell::new(WireChannel::new(stream, write_stream)));
    tokio::runtime::Builder::new_current_thread()
        .build()?
        .block_on(run_loop(connection, source_path, indicator_dir))
}

async fn run_loop(
    connection: Rc<RefCell<WireChannel>>,
    path: PathBuf,
    indicator_dir: Option<PathBuf>,
) -> Result<(), Box<dyn Error>> {
    let channel: SharedChannel = connection.clone();
    let initialized = async {
        let source = read_source(&path)?;
        StrategyRuntime::new_with_guard(
            &path,
            &source,
            Some(channel),
            indicator_dir,
            Some(RuntimeGuardConfig::default()),
        )
        .await
    };
    let (mut runtime, callbacks, indicators) = match initialized.await {
        Ok(p) => p,
        Err(msg) => {
            connection.borrow_mut().send(&failure(msg))?;
            return Ok(());
        }
    };
    connection.borrow_mut().send(&WireReply::Ready {
        callbacks,
        indicators,
        execution_callbacks: runtime.execution_callbacks,
        param_schema: runtime.param_schema().clone(),
        initial_params: runtime.params().clone(),
    })?;

    let (mut bound, mut stopping, mut warming_up) =
        (None::<velo_command::strategy_wire::Session>, false, false);
    let mut last_warmed: Vec<String> = Vec::new();
    let track_warmed = runtime.has_indicator_deps();
    loop {
        let Some(request) = connection.borrow_mut().receive()? else {
            break;
        };
        let finished = matches!(request, WireRequest::FinishStop);
        let has_inst = |id: &_| {
            bound
                .as_ref()
                .is_some_and(|s| s.instrument_table.contains(id))
        };
        let (reply, recoverable_error) = match request {
            WireRequest::UpdateParams {
                updates,
                expected_version,
            } if !stopping => match runtime.update_params(updates, expected_version).await {
                Ok((version, params, logs)) => {
                    let _ = connection.borrow_mut().take_pending_trades();
                    (
                        WireReply::ParamsUpdated {
                            version,
                            params,
                            logs,
                        },
                        false,
                    )
                }
                Err(msg) => {
                    let _ = connection.borrow_mut().take_pending_trades();
                    (
                        failure(msg),
                        !runtime.is_oom() && runtime.guard_fault().is_none(),
                    )
                }
            },
            other => {
                let maybe_updates_warmed = track_warmed
                    && matches!(
                        other,
                        WireRequest::Start { .. }
                            | WireRequest::Warmup(_)
                            | WireRequest::StepBatch(_)
                            | WireRequest::InputGap { .. }
                            | WireRequest::Quote(_)
                            | WireRequest::TradeTick(_)
                            | WireRequest::BookDeltas(_)
                            | WireRequest::Bar(_)
                    );
                let result = match other {
                    WireRequest::InputGap {
                        instrument_id,
                        source,
                    } if bound.is_some() => runtime.invalidate(instrument_id, source).await,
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
                        connection.borrow_mut().sync_writer_context();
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
                    WireRequest::StepBatch(batch) if bound.is_some() => {
                        runtime.process_step_batch(&batch, warming_up).await
                    }
                    WireRequest::TimerTick(now_ms) if bound.is_some() => {
                        runtime.invoke_timer(now_ms).await
                    }
                    WireRequest::MarkFunding(ev) if has_inst(&ev.instrument_id) => {
                        runtime.invoke_mark_funding(&ev).await
                    }
                    WireRequest::BookSnapshot(snap) if has_inst(&snap.instrument_id) => {
                        runtime.update_book_snapshot(snap);
                        Ok(Vec::new())
                    }
                    WireRequest::Quote(q) if has_inst(&q.instrument_id) => {
                        runtime
                            .process_market(MarketEvent::Quote(&q), warming_up)
                            .await
                    }
                    WireRequest::TradeTick(t) if has_inst(&t.instrument_id) => {
                        runtime
                            .process_market(MarketEvent::Trade(&t), warming_up)
                            .await
                    }
                    WireRequest::BookDeltas(d) if has_inst(&d.instrument_id) => {
                        runtime
                            .process_market(MarketEvent::BookDeltas(&d), warming_up)
                            .await
                    }
                    WireRequest::Bar(b) if has_inst(&b.instrument_id()) => {
                        runtime
                            .process_market(MarketEvent::Bar(&b), warming_up)
                            .await
                    }
                    WireRequest::Execution(ev) if has_inst(&ev.owner().1) => {
                        runtime.invoke_execution(&ev).await
                    }
                    WireRequest::Execution(_) => {
                        Err("Execution event does not match the strategy's instrument".to_owned())
                    }
                    WireRequest::Quote(_)
                    | WireRequest::TradeTick(_)
                    | WireRequest::BookDeltas(_)
                    | WireRequest::Bar(_)
                    | WireRequest::MarkFunding(_)
                    | WireRequest::BookSnapshot(_) => {
                        Err("Market event does not match the strategy's instrument".to_owned())
                    }
                    WireRequest::Stop if bound.is_some() => {
                        stopping = true;
                        runtime.invoke("on_stop", None).await
                    }
                    _ => Err("Unexpected strategy lifecycle request".to_owned()),
                };
                if maybe_updates_warmed && result.is_ok() {
                    let next = runtime.warmed_indicators().await;
                    if next != last_warmed {
                        last_warmed = next.clone();
                        connection.borrow_mut().send(&WireReply::Warmed(next))?;
                    }
                }
                let trades = connection.borrow_mut().take_pending_trades();
                (
                    match result {
                        Ok(logs) => WireReply::StepDone { trades, logs },
                        Err(m) => failure(m),
                    },
                    false,
                )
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
