use std::{
    collections::{BTreeMap, VecDeque},
    io,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use nautilus_common::cache::Cache;
use nautilus_model::{
    data::{BarType, Data},
    identifiers::StrategyId,
    instruments::{Instrument, InstrumentAny},
};
use serde_json::Value;
use tokio::{
    io::{ReadHalf, WriteHalf},
    process::Child,
    sync::{mpsc, watch},
    time::timeout,
};
use velo_command::{
    ipc::LocalConnection,
    protocol::{CommandError, Environment, StrategyCommandExecution},
    strategy::{
        StrategyExecutionEvent, StrategyMarketCallbacks, StrategyQuery, StrategyQueryResult,
        StrategyState, StrategyStatus, StrategyTrade, StrategyTradeResult,
    },
    strategy_wire::{
        AsyncWireReader, AsyncWireWriter, WireError, WireReply, WireRequest, build_bar_type_table,
    },
};
use velo_engine_core::{
    backtest_strategy_core::{
        BacktestCallbackOutcome, BacktestStrategyCore, answer_backtest_query_with_smart_orders,
        bounded_message,
    },
    strategy_staging::StagedStrategy,
};
use velod::{
    backtest_host::{SharedReplaySmartOrders, with_thread_replay_smart_orders},
    bridge::{
        BacktestCommandRejection, BacktestStepHandler, BacktestStepInput, BacktestStepOutput,
        BridgeSubscriptions, BufferedStrategyCommand,
    },
};

use super::{
    CALLBACK_TIMEOUT,
    process::{WireHostHandshake, kill_child, spawn_and_handshake},
    registry::{
        ReplayHostControl, StartupCancel, classify_command_error, classify_param_error, error,
        is_active, is_fatal_guard_fault, send_shared_reply,
    },
};

type ParamUpdateResult = (u64, BTreeMap<String, Value>, Vec<String>);
type CommandInvocationResult = (Value, Vec<String>, Vec<(u32, Option<u32>, StrategyTrade)>);

struct SubprocessWireConn {
    child: Child,
    reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
}

struct SubprocessWireHost {
    inner: Option<SubprocessWireConn>,
    runtime: Option<tokio::runtime::Runtime>,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
    smart_orders_allowed: bool,
    smart_orders_attached: bool,
    instrument: InstrumentAny,
}

#[expect(clippy::too_many_arguments)]
fn answer_subprocess_replay_query(
    instrument: &InstrumentAny,
    strategy_id: StrategyId,
    owner_epoch: u64,
    run_epoch: u64,
    smart_orders_allowed: bool,
    smart_orders_attached: bool,
    query: StrategyQuery,
    cache: Option<&Cache>,
) -> StrategyQueryResult {
    if !smart_orders_allowed && query.is_smart_order() {
        return StrategyQueryResult::Error {
            error: velo_engine_core::backtest_strategy_core::smart_orders_disabled_error(),
        };
    }
    let res = with_thread_replay_smart_orders(|thread_so| {
        let ctx = smart_orders_attached
            .then_some(thread_so)
            .flatten()
            .map(|so| (so, strategy_id, owner_epoch, run_epoch));
        answer_backtest_query_with_smart_orders(instrument, query, cache, ctx)
    });
    match res {
        Ok(data) => StrategyQueryResult::Ok { data },
        Err(error) => StrategyQueryResult::Error { error },
    }
}

impl SubprocessWireHost {
    fn exchange_frame(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
    ) -> io::Result<BacktestCallbackOutcome> {
        self.exchange_frame_with_cancel(request, cache, None)
    }

    fn exchange_frame_with_cancel(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<BacktestCallbackOutcome> {
        if cancel.is_some_and(StartupCancel::is_cancelled) {
            self.abort_and_reap_child();
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "The service is shutting down",
            ));
        }
        let outcome: Result<io::Result<BacktestCallbackOutcome>, ()> = {
            let rt = self
                .runtime
                .as_ref()
                .ok_or_else(|| io::Error::other("Strategy wire runtime is closed"))?;
            let conn = self
                .inner
                .as_mut()
                .ok_or_else(|| io::Error::other("Strategy wire connection is closed"))?;
            let instrument = &self.instrument;
            let strategy_id = self.strategy_id;
            let owner_epoch = self.owner_epoch;
            let run_epoch = self.run_epoch;
            let smart_orders_allowed = self.smart_orders_allowed;
            let smart_orders_attached = self.smart_orders_attached;
            rt.block_on(async move {
                let exchange = async {
                    conn.writer
                        .write_request(&request)
                        .await
                        .map_err(io::Error::other)?;
                    let mut queued_trades = Vec::new();
                    loop {
                        let reply = conn
                            .reader
                            .read_reply()
                            .await
                            .map_err(io::Error::other)?
                            .ok_or_else(|| {
                                io::Error::other("Strategy host exited during callback")
                            })?;
                        match reply {
                            WireReply::Completed { logs } => {
                                return Ok(BacktestCallbackOutcome {
                                    logs,
                                    queued_trades,
                                });
                            }
                            WireReply::Failed { message } => return Err(io::Error::other(message)),
                            WireReply::Trade { id, trade, after } => {
                                queued_trades.push((id, after, trade));
                            }
                            WireReply::Query { id, query } => {
                                let result = answer_subprocess_replay_query(
                                    instrument,
                                    strategy_id,
                                    owner_epoch,
                                    run_epoch,
                                    smart_orders_allowed,
                                    smart_orders_attached,
                                    query,
                                    cache,
                                );
                                let send_res = conn
                                    .writer
                                    .write_request(&WireRequest::QueryResult { id, result })
                                    .await;
                                match send_res {
                                    Ok(()) => {}
                                    Err(WireError::FrameTooLarge { .. }) => {
                                        conn.writer
                                            .write_request(&WireRequest::QueryResult {
                                                id,
                                                result: StrategyQueryResult::Error {
                                                    error: error(
                                                        "response_too_large",
                                                        "The strategy query result exceeds the IPC frame size limit",
                                                    ),
                                                },
                                            })
                                            .await
                                            .map_err(io::Error::other)?;
                                    }
                                    Err(err) => return Err(io::Error::other(err)),
                                }
                            }
                            WireReply::Ready { .. }
                            | WireReply::ParamsUpdated { .. }
                            | WireReply::CommandCompleted { .. } => {
                                return Err(io::Error::other("Unexpected control reply during callback"));
                            }
                        }
                    }
                };
                if let Some(cancel) = cancel {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(()),
                        res = exchange => Ok(res),
                    }
                } else {
                    Ok(exchange.await)
                }
            })
        };
        match outcome {
            Ok(res) => res,
            Err(()) => {
                self.abort_and_reap_child();
                Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "The service is shutting down",
                ))
            }
        }
    }

    fn exchange_update_params(
        &mut self,
        updates: BTreeMap<String, Value>,
        expected_version: Option<u64>,
        cache: Option<&Cache>,
    ) -> io::Result<Result<ParamUpdateResult, CommandError>> {
        let rt = self
            .runtime
            .as_ref()
            .ok_or_else(|| io::Error::other("Strategy wire runtime is closed"))?;
        let conn = self
            .inner
            .as_mut()
            .ok_or_else(|| io::Error::other("Strategy wire connection is closed"))?;
        let instrument = &self.instrument;
        let strategy_id = self.strategy_id;
        let owner_epoch = self.owner_epoch;
        let run_epoch = self.run_epoch;
        let smart_orders_allowed = self.smart_orders_allowed;
        let smart_orders_attached = self.smart_orders_attached;
        rt.block_on(async move {
            conn.writer
                .write_request(&WireRequest::UpdateParams {
                    updates,
                    expected_version,
                })
                .await
                .map_err(io::Error::other)?;
            loop {
                let reply = conn
                    .reader
                    .read_reply()
                    .await
                    .map_err(io::Error::other)?
                    .ok_or_else(|| io::Error::other("Strategy host exited during param update"))?;
                match reply {
                    WireReply::ParamsUpdated {
                        version,
                        params,
                        logs,
                    } => return Ok(Ok((version, params, logs))),
                    WireReply::Failed { message } => {
                        if is_fatal_guard_fault(&message)
                            || matches!(conn.child.try_wait(), Ok(Some(_)))
                        {
                            return Err(io::Error::other(message));
                        }
                        return Ok(Err(classify_param_error(message)));
                    }
                    WireReply::Query { id, query } => {
                        let result = answer_subprocess_replay_query(
                            instrument,
                            strategy_id,
                            owner_epoch,
                            run_epoch,
                            smart_orders_allowed,
                            smart_orders_attached,
                            query,
                            cache,
                        );
                        conn.writer
                            .write_request(&WireRequest::QueryResult { id, result })
                            .await
                            .map_err(io::Error::other)?;
                    }
                    _ => {
                        return Err(io::Error::other(
                            "Unexpected reply during replay param update",
                        ));
                    }
                }
            }
        })
    }

    fn exchange_invoke_command(
        &mut self,
        command: String,
        args: BTreeMap<String, Value>,
        allow_trades: bool,
        cache: Option<&Cache>,
    ) -> io::Result<Result<CommandInvocationResult, CommandError>> {
        let rt = self
            .runtime
            .as_ref()
            .ok_or_else(|| io::Error::other("Strategy wire runtime is closed"))?;
        let conn = self
            .inner
            .as_mut()
            .ok_or_else(|| io::Error::other("Strategy wire connection is closed"))?;
        let instrument = &self.instrument;
        let strategy_id = self.strategy_id;
        let owner_epoch = self.owner_epoch;
        let run_epoch = self.run_epoch;
        let smart_orders_allowed = self.smart_orders_allowed;
        let smart_orders_attached = self.smart_orders_attached;
        rt.block_on(async move {
            conn.writer
                .write_request(&WireRequest::InvokeCommand {
                    command,
                    args,
                    allow_trades,
                })
                .await
                .map_err(io::Error::other)?;
            let mut queued_trades = Vec::new();
            loop {
                let reply = conn
                    .reader
                    .read_reply()
                    .await
                    .map_err(io::Error::other)?
                    .ok_or_else(|| {
                        io::Error::other("Strategy host exited during custom command")
                    })?;
                match reply {
                    WireReply::CommandCompleted { data, logs } => {
                        return Ok(Ok((data, logs, queued_trades)));
                    }
                    WireReply::Failed { message } => {
                        let fatal = is_fatal_guard_fault(&message)
                            || matches!(conn.child.try_wait(), Ok(Some(_)));
                        if fatal {
                            return Err(io::Error::other(message));
                        }
                        if !queued_trades.is_empty() {
                            let cancel_err = error(
                                "strategy_command_failed",
                                "Canceled because custom command failed before returning",
                            );
                            let mut to_cancel: VecDeque<u32> =
                                queued_trades.into_iter().map(|(id, _, _)| id).collect();
                            while let Some(id) = to_cancel.pop_front() {
                                conn.writer
                                    .write_request(&WireRequest::TradeResult {
                                        id,
                                        result: StrategyTradeResult::Error {
                                            error: cancel_err.clone(),
                                        },
                                    })
                                    .await
                                    .map_err(io::Error::other)?;
                                loop {
                                    let settle_reply = conn
                                        .reader
                                        .read_reply()
                                        .await
                                        .map_err(io::Error::other)?
                                        .ok_or_else(|| {
                                            io::Error::other(
                                                "Strategy host exited while canceling custom command trade",
                                            )
                                        })?;
                                    match settle_reply {
                                        WireReply::Completed { .. } => break,
                                        WireReply::Trade { id: follow_id, .. } => {
                                            to_cancel.push_back(follow_id);
                                        }
                                        WireReply::Query { id: qid, query } => {
                                            let result = answer_subprocess_replay_query(
                                                instrument,
                                                strategy_id,
                                                owner_epoch,
                                                run_epoch,
                                                smart_orders_allowed,
                                                smart_orders_attached,
                                                query,
                                                cache,
                                            );
                                            conn.writer
                                                .write_request(&WireRequest::QueryResult {
                                                    id: qid,
                                                    result,
                                                })
                                                .await
                                                .map_err(io::Error::other)?;
                                        }
                                        WireReply::Failed {
                                            message: settle_err,
                                        } => {
                                            return Err(io::Error::other(settle_err));
                                        }
                                        _ => {
                                            return Err(io::Error::other(
                                                "Unexpected reply while canceling failed custom command trade",
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                        return Ok(Err(classify_command_error(message)));
                    }
                    WireReply::Trade { id, trade, after } => {
                        queued_trades.push((id, after, trade));
                    }
                    WireReply::Query { id, query } => {
                        let result = answer_subprocess_replay_query(
                            instrument,
                            strategy_id,
                            owner_epoch,
                            run_epoch,
                            smart_orders_allowed,
                            smart_orders_attached,
                            query,
                            cache,
                        );
                        conn.writer
                            .write_request(&WireRequest::QueryResult { id, result })
                            .await
                            .map_err(io::Error::other)?;
                    }
                    _ => {
                        return Err(io::Error::other(
                            "Unexpected reply during replay custom command",
                        ));
                    }
                }
            }
        })
    }

    fn abort_and_reap_child(&mut self) {
        if let Some(mut conn) = self.inner.take() {
            drop(conn.reader);
            drop(conn.writer);
            if let Some(rt) = self.runtime.as_ref() {
                rt.block_on(kill_child(&mut conn.child));
            }
        }
    }

    fn wait_exit(&mut self) {
        if let (Some(rt), Some(conn)) = (self.runtime.as_ref(), self.inner.as_mut()) {
            let _ = rt.block_on(async { timeout(CALLBACK_TIMEOUT, conn.child.wait()).await });
        }
    }
}

impl Drop for SubprocessWireHost {
    fn drop(&mut self) {
        let conn = self.inner.take();
        let rt = self.runtime.take();
        if let Some(mut conn) = conn {
            drop(conn.reader);
            drop(conn.writer);
            if let Ok(None) = conn.child.try_wait() {
                let _ = conn.child.start_kill();
                if let Some(rt) = rt.as_ref()
                    && tokio::runtime::Handle::try_current().is_err()
                {
                    let _ =
                        rt.block_on(async { timeout(CALLBACK_TIMEOUT, conn.child.wait()).await });
                }
            }
        }
        if let Some(rt) = rt {
            if tokio::runtime::Handle::try_current().is_ok() {
                rt.shutdown_background();
            } else {
                drop(rt);
            }
        }
    }
}

/// Synchronous TS strategy runner mounted inside `VeloStrategyBridge (BridgeMode::Backtest)`
/// on `BacktestEngine`'s dedicated OS thread.
///
/// Internally owns a lightweight single-threaded Tokio runtime driving `AsyncWireReader` /
/// `AsyncWireWriter` over the accepted one-shot local IPC connection (identical on Unix and Windows).
pub struct SubprocessBacktestStepHandler {
    warming_up: bool,
    _staged: StagedStrategy,
    host: SubprocessWireHost,
    core: BacktestStrategyCore,
    callbacks: StrategyMarketCallbacks,
    execution_callbacks: bool,
    run_epoch: u64,
    smart_orders_allowed: bool,
    status_tx: watch::Sender<StrategyStatus>,
    paused: Arc<AtomicBool>,
    control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    finished: bool,
}

#[allow(dead_code)]
pub type TsBacktestStepHandler = SubprocessBacktestStepHandler;

impl SubprocessBacktestStepHandler {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn spawn_and_start_with_controls(
        executable: &Path,
        environment: Environment,
        staged: StagedStrategy,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        pending_limit: usize,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<Arc<StartupCancel>>,
        control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        Self::spawn_and_start_with_bars(
            executable,
            environment,
            staged,
            strategy_id,
            instrument,
            None,
            BTreeMap::new(),
            pending_limit,
            status_tx,
            paused,
            cancel,
            control_rx,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn spawn_and_start_with_bars(
        executable: &Path,
        environment: Environment,
        staged: StagedStrategy,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        pending_limit: usize,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<Arc<StartupCancel>>,
        control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "The service is shutting down",
            ));
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let mut handshake = runtime.block_on(spawn_and_handshake(
            executable,
            environment,
            staged.source.path(),
            staged.indicators.as_ref().map(|dir| dir.path()),
            pending_limit,
            cancel.clone(),
        ))?;
        if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
            drop(handshake.reader);
            drop(handshake.writer);
            runtime.block_on(kill_child(&mut handshake.child));
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "The service is shutting down",
            ));
        }

        Self::finish_start_from_handshake_with_bars(
            staged,
            runtime,
            handshake,
            strategy_id,
            instrument,
            bar_type,
            indicator_bars,
            status_tx,
            paused,
            cancel.as_deref(),
            control_rx,
        )
    }

    #[cfg_attr(not(test), allow(dead_code))]
    #[expect(clippy::too_many_arguments)]
    pub(super) fn finish_start_from_handshake(
        staged: StagedStrategy,
        runtime: tokio::runtime::Runtime,
        handshake: WireHostHandshake,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        Self::finish_start_from_handshake_with_bars(
            staged,
            runtime,
            handshake,
            strategy_id,
            instrument,
            None,
            BTreeMap::new(),
            status_tx,
            paused,
            cancel,
            None,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn finish_start_from_handshake_with_bars(
        staged: StagedStrategy,
        runtime: tokio::runtime::Runtime,
        handshake: WireHostHandshake,
        strategy_id: StrategyId,
        instrument: InstrumentAny,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<&StartupCancel>,
        control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        let callbacks = handshake.callbacks;
        let indicators = handshake.indicators;
        let execution_callbacks = handshake.execution_callbacks;
        let param_schema = handshake.param_schema;
        let mut initial_params = handshake.initial_params;
        initial_params.extend(status_tx.borrow().params.clone());
        let mut indicator_bars = indicator_bars;
        let interval = status_tx.borrow().candle_interval.clone();
        let mut bar_type = bar_type;
        if let Some(interval) = interval {
            bar_type = Some(
                velod::paper_sim::parse_candle_bar_type(instrument.id(), &interval)
                    .map_err(|e| io::Error::other(e.message))?,
            );
        }
        for period in &indicators.timeframes {
            let bt = velod::paper_sim::parse_candle_bar_type(instrument.id(), period)
                .map_err(|e| io::Error::other(e.message))?;
            indicator_bars.insert(period.clone(), bt);
        }
        let registered_commands = handshake.commands;
        let smart_orders_allowed = handshake.smart_orders_allowed;
        let run_epoch = status_tx.borrow().run_epoch.max(1);

        let subscribed = StrategyMarketCallbacks {
            quote: callbacks.quote || indicators.inputs.quote,
            trade: callbacks.trade || indicators.inputs.trade,
            book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
            bar: callbacks.bar || indicators.inputs.bar || !indicators.timeframes.is_empty(),
        };
        let instrument_id = instrument.id();
        let bar_type_table = build_bar_type_table(bar_type, &indicator_bars);

        let host = SubprocessWireHost {
            inner: Some(SubprocessWireConn {
                child: handshake.child,
                reader: handshake.reader,
                writer: handshake.writer,
            }),
            runtime: Some(runtime),
            strategy_id,
            owner_epoch: 1,
            run_epoch,
            smart_orders_allowed,
            smart_orders_attached: false,
            instrument: instrument.clone(),
        };

        status_tx.send_modify(|s| {
            s.param_version = 1;
            s.params = initial_params.clone();
            s.param_schema = param_schema;
            s.commands = registered_commands;
        });

        let mut handler = Self {
            warming_up: false,
            _staged: staged,
            host,
            core: BacktestStrategyCore::new(strategy_id, instrument)
                .with_smart_orders_allowed(smart_orders_allowed),
            callbacks: subscribed,
            execution_callbacks,
            run_epoch,
            smart_orders_allowed,
            status_tx,
            paused,
            control_rx,
            finished: false,
        };

        // Run `on_start` synchronously and retain any valid startup commands so they execute on
        // the first historical frame instead of leaving their Promises / `after` deps hanging.
        let (start_logs, start_cmds) = handler.run_callback_sync_with_cancel(
            WireRequest::Start {
                session: velo_command::strategy_wire::Session::single(
                    instrument_id,
                    StrategyMarketCallbacks {
                        bar: !bar_type_table.is_empty(),
                        ..subscribed
                    },
                ),
                bar_type,
                indicator_bars,
                bar_type_table: bar_type_table.clone(),
                initial_params,
            },
            None,
            0,
            cancel,
        )?;
        if cancel.is_some_and(StartupCancel::is_cancelled) {
            handler.host.abort_and_reap_child();
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "The service is shutting down",
            ));
        }
        handler.core.set_startup_commands(start_cmds);
        // Record startup logs inside `handler.core` while keeping state `Starting`;
        // `start_replay_run` transitions to `Running` only after verifying `!closing` and mounting.
        handler
            .core
            .publish_status(&handler.status_tx, start_logs, |s| {
                s.candle_interval = None;
            });

        let subscriptions = BridgeSubscriptions {
            instrument_id,
            quotes: subscribed.quote || execution_callbacks,
            trades: subscribed.trade,
            book_deltas: true, // Always subscribe L2 deltas so Two-Phase Frame Boundary flushes strictly on frame k+1
            bar_types: bar_type_table,
        };
        Ok((handler, subscriptions))
    }

    fn run_callback_sync(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        ts_event_ns: u64,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        self.run_callback_sync_with_cancel(request, cache, ts_event_ns, None)
    }

    fn enqueue_and_drain_trades_with_cancel(
        &mut self,
        queued_trades: Vec<(u32, Option<u32>, StrategyTrade)>,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        if queued_trades.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        self.core.extend_queued_trades(queued_trades);
        let host = &mut self.host;
        self.core
            .drain_queued_trades(cache, ts_event_ns, &mut |id, result| {
                host.exchange_frame_with_cancel(
                    WireRequest::TradeResult { id, result },
                    cache,
                    cancel,
                )
            })
    }

    fn run_callback_sync_with_cancel(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let outcome = self
            .host
            .exchange_frame_with_cancel(request, cache, cancel)?;
        let mut logs = outcome.logs;
        let (drain_logs, commands) = self.enqueue_and_drain_trades_with_cancel(
            outcome.queued_trades,
            cache,
            ts_event_ns,
            cancel,
        )?;
        logs.extend(drain_logs);
        Ok((logs, commands))
    }
}

impl BacktestStepHandler for SubprocessBacktestStepHandler {
    fn warmup(&mut self, data: &Data) -> io::Result<()> {
        let request = match data {
            Data::BookDeltas(d) if self.callbacks.book_deltas => WireRequest::BookDeltas(d.clone()),
            Data::Quote(q) if self.callbacks.quote => WireRequest::Quote(*q),
            Data::Trade(t) if self.callbacks.trade => WireRequest::TradeTick(*t),
            Data::Bar(b) if self.callbacks.bar => WireRequest::Bar(*b),
            _ => return Ok(()),
        };
        if !self.warming_up {
            self.host.exchange_frame(WireRequest::Warmup(true), None)?;
            self.warming_up = true;
        }
        let outcome = self.host.exchange_frame(request, None)?;
        if !outcome.queued_trades.is_empty() {
            return Err(io::Error::other("unexpected trade during indicator warmup"));
        }
        Ok(())
    }

    fn open_trading_window(&mut self) -> io::Result<()> {
        if self.warming_up {
            self.host.exchange_frame(WireRequest::Warmup(false), None)?;
            self.warming_up = false;
        }
        Ok(())
    }

    fn on_step(&mut self, _input: BacktestStepInput) -> BacktestStepOutput {
        BacktestStepOutput::default()
    }

    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        self.core.take_startup_commands()
    }

    fn run_epoch(&self) -> u64 {
        self.run_epoch
    }

    fn smart_orders_allowed(&self) -> bool {
        self.smart_orders_allowed
    }

    fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    fn attach_replay_smart_orders(
        &mut self,
        _smart_orders: SharedReplaySmartOrders,
        owner_epoch: u64,
        run_epoch: u64,
    ) {
        self.host.owner_epoch = owner_epoch;
        self.host.run_epoch = run_epoch;
        self.host.smart_orders_attached = true;
    }

    fn on_step_with_cache(
        &mut self,
        input: BacktestStepInput,
        cache: &Cache,
    ) -> BacktestStepOutput {
        if self.finished {
            return BacktestStepOutput::default();
        }
        // Always record execution outcomes and preflight rejections even while paused so
        // receipts drained from `VeloStrategyBridge` during pause are never lost and settle
        // cleanly as soon as the strategy resumes (or finishes).
        self.core
            .observe_outcomes(&input.rejected_commands, &input.execution_events);
        self.core
            .observe_smart_order_outcomes(&input.smart_order_outcomes);
        if self.paused.load(Ordering::Acquire) {
            return BacktestStepOutput::default();
        }
        let mut all_commands = self.core.take_startup_commands();

        // 0. Settle any in-flight historical trades from REAL risk + simulated matching outcomes
        //    (including outcomes observed during pause) BEFORE delivering new market events or
        //    unblocking `after`-dependent trades.
        let host = &mut self.host;
        match self.core.settle_completed_in_flight(
            Some(cache),
            input.ts_event_ns,
            &mut |id, result| {
                host.exchange_frame(WireRequest::TradeResult { id, result }, Some(cache))
            },
        ) {
            Ok((logs, cmds)) => {
                self.core.publish_status(&self.status_tx, logs, |_| {});
                all_commands.extend(cmds);
            }
            Err(e) => {
                self.finished = true;
                let msg = e.to_string();
                self.status_tx.send_modify(|s| {
                    s.state = StrategyState::Faulted;
                    s.last_error = Some(bounded_message(&msg));
                });
                return BacktestStepOutput {
                    commands: all_commands,
                    faulted: Some(msg),
                };
            }
        }

        // 1. Deliver execution events (fills / position changes / smart-order updates from Phase A) FIRST
        if self.execution_callbacks {
            for ev in input.execution_events {
                if ev.is_smart_order_event() && !self.smart_orders_allowed {
                    continue;
                }
                match self.run_callback_sync(
                    WireRequest::Execution(Box::new(ev)),
                    Some(cache),
                    input.ts_event_ns,
                ) {
                    Ok((logs, cmds)) => {
                        self.core.publish_status(&self.status_tx, logs, |_| {});
                        all_commands.extend(cmds);
                    }
                    Err(e) => {
                        self.finished = true;
                        let msg = e.to_string();
                        self.status_tx.send_modify(|s| {
                            s.state = StrategyState::Faulted;
                            s.last_error = Some(bounded_message(&msg));
                        });
                        return BacktestStepOutput {
                            commands: all_commands,
                            faulted: Some(msg),
                        };
                    }
                }
            }
        }

        // 2. Deliver L2 BookDeltas if subscribed
        if self.callbacks.book_deltas
            && let Some(deltas) = input.book_deltas
        {
            match self.run_callback_sync(
                WireRequest::BookDeltas(deltas),
                Some(cache),
                input.ts_event_ns,
            ) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.book_updates_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&msg));
                    });
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(msg),
                    };
                }
            }
        }

        // 3. Deliver QuoteTick if subscribed
        if self.callbacks.quote
            && let Some(quote) = input.quote
        {
            match self.run_callback_sync(WireRequest::Quote(quote), Some(cache), input.ts_event_ns)
            {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.quotes_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&msg));
                    });
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(msg),
                    };
                }
            }
        }

        // 4. Deliver TradeTick if subscribed
        if self.callbacks.trade
            && let Some(trade) = input.trade
        {
            match self.run_callback_sync(
                WireRequest::TradeTick(trade),
                Some(cache),
                input.ts_event_ns,
            ) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.trades_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&msg));
                    });
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(msg),
                    };
                }
            }
        }

        // 5. Deliver Bar if subscribed
        if self.callbacks.bar
            && let Some(bar) = input.bar
        {
            match self.run_callback_sync(WireRequest::Bar(bar), Some(cache), input.ts_event_ns) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.bars_processed += 1;
                    });
                    all_commands.extend(cmds);
                }
                Err(e) => {
                    self.finished = true;
                    let msg = e.to_string();
                    self.status_tx.send_modify(|s| {
                        s.state = StrategyState::Faulted;
                        s.last_error = Some(bounded_message(&msg));
                    });
                    return BacktestStepOutput {
                        commands: all_commands,
                        faulted: Some(msg),
                    };
                }
            }
        }

        BacktestStepOutput {
            commands: all_commands,
            faulted: None,
        }
    }

    fn on_finish(&mut self, trailing_exec_events: Vec<StrategyExecutionEvent>) {
        self.on_finish_with_context(trailing_exec_events, Vec::new());
    }

    fn poll_controls(&mut self, cache: &Cache, ts_ns: u64) -> BacktestStepOutput {
        if self.finished {
            while let Some(ctrl) = self.control_rx.as_mut().and_then(|rx| rx.try_recv().ok()) {
                match ctrl {
                    ReplayHostControl::UpdateParams { reply, .. } => send_shared_reply(
                        &reply,
                        Err(error(
                            "strategy_control_unavailable",
                            "Replay strategy has already finished",
                        )),
                    ),
                    ReplayHostControl::InvokeCommand { reply, .. } => send_shared_reply(
                        &reply,
                        Err(error(
                            "strategy_control_unavailable",
                            "Replay strategy has already finished",
                        )),
                    ),
                }
            }
            return BacktestStepOutput::default();
        }
        let mut all_commands = Vec::new();
        while let Some(ctrl) = self.control_rx.as_mut().and_then(|rx| rx.try_recv().ok()) {
            match ctrl {
                ReplayHostControl::UpdateParams {
                    updates,
                    expected_version,
                    reply,
                } => match self
                    .host
                    .exchange_update_params(updates, expected_version, Some(cache))
                {
                    Ok(Ok((version, params, logs))) => {
                        self.core.publish_status(&self.status_tx, logs, |s| {
                            s.param_version = version;
                            s.params = params;
                        });
                        send_shared_reply(&reply, Ok(self.status_tx.borrow().clone()));
                    }
                    Ok(Err(cmd_err)) => {
                        send_shared_reply(&reply, Err(cmd_err));
                    }
                    Err(io_err) => {
                        let msg = io_err.to_string();
                        self.finished = true;
                        self.status_tx.send_modify(|s| {
                            s.state = StrategyState::Faulted;
                            s.last_error = Some(bounded_message(&msg));
                        });
                        send_shared_reply(
                            &reply,
                            Err(error("strategy_control_failed", msg.clone())),
                        );
                        return BacktestStepOutput {
                            commands: all_commands,
                            faulted: Some(msg),
                        };
                    }
                },
                ReplayHostControl::InvokeCommand {
                    command,
                    args,
                    allow_trades,
                    reply,
                } => {
                    match self.host.exchange_invoke_command(
                        command.clone(),
                        args,
                        allow_trades,
                        Some(cache),
                    ) {
                        Ok(Ok((data, mut logs, queued_trades))) => {
                            if !queued_trades.is_empty() {
                                match self.enqueue_and_drain_trades_with_cancel(
                                    queued_trades,
                                    Some(cache),
                                    ts_ns,
                                    None,
                                ) {
                                    Ok((drain_logs, cmds)) => {
                                        logs.extend(drain_logs);
                                        all_commands.extend(cmds);
                                    }
                                    Err(io_err) => {
                                        let msg = io_err.to_string();
                                        self.finished = true;
                                        self.status_tx.send_modify(|s| {
                                            s.state = StrategyState::Faulted;
                                            s.last_error = Some(bounded_message(&msg));
                                        });
                                        send_shared_reply(
                                            &reply,
                                            Err(error("strategy_control_failed", msg.clone())),
                                        );
                                        return BacktestStepOutput {
                                            commands: all_commands,
                                            faulted: Some(msg),
                                        };
                                    }
                                }
                            }
                            self.core
                                .publish_status(&self.status_tx, logs.clone(), |_| {});
                            let snap = self.status_tx.borrow();
                            send_shared_reply(
                                &reply,
                                Ok(StrategyCommandExecution {
                                    run_id: snap.run_id.clone(),
                                    version: snap.version.clone(),
                                    command,
                                    data,
                                    logs,
                                }),
                            );
                        }
                        Ok(Err(cmd_err)) => {
                            send_shared_reply(&reply, Err(cmd_err));
                        }
                        Err(io_err) => {
                            let msg = io_err.to_string();
                            self.finished = true;
                            self.status_tx.send_modify(|s| {
                                s.state = StrategyState::Faulted;
                                s.last_error = Some(bounded_message(&msg));
                            });
                            send_shared_reply(
                                &reply,
                                Err(error("strategy_control_failed", msg.clone())),
                            );
                            return BacktestStepOutput {
                                commands: all_commands,
                                faulted: Some(msg),
                            };
                        }
                    }
                }
            }
        }
        BacktestStepOutput {
            commands: all_commands,
            faulted: None,
        }
    }

    fn on_finish_with_context(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
    ) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.core.clear_startup_commands();
        self.core
            .observe_outcomes(&trailing_rejections, &trailing_exec_events);
        {
            let host = &mut self.host;
            if let Ok((logs, _)) =
                self.core
                    .settle_completed_in_flight(None, 0, &mut |id, result| {
                        host.exchange_frame(WireRequest::TradeResult { id, result }, None)
                    })
            {
                self.core.publish_status(&self.status_tx, logs, |_| {});
            }
        }
        {
            let host = &mut self.host;
            if let Ok(logs) = self.core.fail_unsettled_on_finish(&mut |id, result| {
                host.exchange_frame(WireRequest::TradeResult { id, result }, None)
            }) {
                self.core.publish_status(&self.status_tx, logs, |_| {});
            }
        }
        if self.execution_callbacks {
            for ev in trailing_exec_events {
                if ev.is_smart_order_event() && !self.smart_orders_allowed {
                    continue;
                }
                if let Ok((logs, _)) =
                    self.run_callback_sync(WireRequest::Execution(Box::new(ev)), None, 0)
                {
                    self.core.publish_status(&self.status_tx, logs, |_| {});
                }
            }
        }
        if let Ok((stop_logs, _)) = self.run_callback_sync(WireRequest::Stop, None, 0) {
            self.core.publish_status(&self.status_tx, stop_logs, |_| {});
        }
        if let Ok((finish_logs, _)) = self.run_callback_sync(WireRequest::FinishStop, None, 0) {
            self.core
                .publish_status(&self.status_tx, finish_logs, |_| {});
        }
        self.host.wait_exit();
        self.status_tx.send_modify(|s| {
            if is_active(s.state) {
                s.state = StrategyState::Stopped;
            }
        });
    }
}
