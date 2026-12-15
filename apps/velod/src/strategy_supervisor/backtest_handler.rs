use std::{
    collections::BTreeMap,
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
    identifiers::{InstrumentId, StrategyId},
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
    protocol::{CommandError, Environment},
    strategy::{
        StrategyExecutionEvent, StrategyMarketCallbacks, StrategyQuery, StrategyQueryResult,
        StrategyState, StrategyStatus,
    },
    strategy_wire::{
        AsyncWireReader, AsyncWireWriter, Session, StepBatch, WireError, WireReply, WireRequest,
        WireTradeAction, build_bar_type_table,
    },
};
use velo_engine_core::{
    backtest_strategy_core::{
        BacktestStrategyCore, answer_backtest_query_multi, bounded_message,
        rejections_to_order_denied,
    },
    strategy_staging::StagedStrategy,
};
use velod::bridge::{
    BacktestCommandRejection, BacktestStepHandler, BacktestStepInput, BacktestStepOutput,
    BridgeSubscriptions, BufferedStrategyCommand,
};

use super::{
    CALLBACK_TIMEOUT,
    process::{WireHostHandshake, kill_child, spawn_and_handshake},
    registry::{
        ReplayHostControl, StartupCancel, classify_param_error, error, is_active,
        is_fatal_guard_fault, send_shared_reply,
    },
};

type ParamUpdateResult = (u64, BTreeMap<String, Value>, Vec<String>);

struct SubprocessWireConn {
    child: Child,
    reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
}

struct SubprocessWireHost {
    inner: Option<SubprocessWireConn>,
    runtime: Option<tokio::runtime::Runtime>,
    instruments: Vec<InstrumentAny>,
}

fn answer_subprocess_replay_query(
    instruments: &[InstrumentAny],
    query: StrategyQuery,
    cache: Option<&Cache>,
) -> StrategyQueryResult {
    match answer_backtest_query_multi(instruments, query, cache) {
        Ok(data) => StrategyQueryResult::Ok { data },
        Err(error) => StrategyQueryResult::Error { error },
    }
}

impl SubprocessWireHost {
    fn exchange_frame(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
    ) -> io::Result<(Vec<WireTradeAction>, Vec<String>)> {
        self.exchange_frame_with_cancel(request, cache, None)
    }

    fn exchange_frame_with_cancel(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<WireTradeAction>, Vec<String>)> {
        if cancel.is_some_and(StartupCancel::is_cancelled) {
            self.abort_and_reap_child();
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "The service is shutting down",
            ));
        }
        type FrameResult = io::Result<(Vec<WireTradeAction>, Vec<String>)>;
        let outcome: Result<FrameResult, ()> = {
            let rt = self
                .runtime
                .as_ref()
                .ok_or_else(|| io::Error::other("Strategy wire runtime is closed"))?;
            let conn = self
                .inner
                .as_mut()
                .ok_or_else(|| io::Error::other("Strategy wire connection is closed"))?;
            let instruments = &self.instruments;
            let is_start = matches!(request, WireRequest::Start { .. });
            rt.block_on(async move {
                let exchange = async {
                    conn.writer
                        .write_request(&request)
                        .await
                        .map_err(io::Error::other)?;
                    if is_start {
                        conn.reader.sync_context(conn.writer.context());
                    }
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
                            WireReply::StepDone { trades, logs } => {
                                return Ok((trades, logs));
                            }
                            WireReply::Failed { message } => return Err(io::Error::other(message)),
                            WireReply::Query { id, query } => {
                                let result =
                                    answer_subprocess_replay_query(instruments, query, cache);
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
                            WireReply::Ready { .. } | WireReply::ParamsUpdated { .. } => {
                                return Err(io::Error::other(
                                    "Unexpected control reply during callback",
                                ));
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
        let instruments = &self.instruments;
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
                        let result = answer_subprocess_replay_query(instruments, query, cache);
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
pub struct SubprocessBacktestStepHandler {
    warming_up: bool,
    _staged: StagedStrategy,
    host: SubprocessWireHost,
    core: BacktestStrategyCore,
    callbacks: StrategyMarketCallbacks,
    execution_callbacks: bool,
    status_tx: watch::Sender<StrategyStatus>,
    paused: Arc<AtomicBool>,
    paused_exec_events: Vec<StrategyExecutionEvent>,
    paused_rejections: Vec<BacktestCommandRejection>,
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
        instruments: Vec<InstrumentAny>,
        roles: Vec<(String, InstrumentId)>,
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
            instruments,
            roles,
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
        instruments: Vec<InstrumentAny>,
        roles: Vec<(String, InstrumentId)>,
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
            instruments,
            roles,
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
            vec![instrument],
            Vec::new(),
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
        instruments: Vec<InstrumentAny>,
        roles: Vec<(String, InstrumentId)>,
        bar_type: Option<BarType>,
        indicator_bars: BTreeMap<String, BarType>,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<&StartupCancel>,
        control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        let primary_id = instruments[0].id();
        let extra_instruments: Vec<InstrumentId> =
            instruments.iter().skip(1).map(Instrument::id).collect();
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
                velod::paper_sim::parse_candle_bar_type(primary_id, &interval)
                    .map_err(|e| io::Error::other(e.message))?,
            );
        }
        for period in &indicators.timeframes {
            let bt = velod::paper_sim::parse_candle_bar_type(primary_id, period)
                .map_err(|e| io::Error::other(e.message))?;
            indicator_bars.insert(period.clone(), bt);
        }

        let subscribed = StrategyMarketCallbacks {
            quote: callbacks.quote || indicators.inputs.quote,
            trade: callbacks.trade || indicators.inputs.trade,
            book_deltas: callbacks.book_deltas || indicators.inputs.book_deltas,
            bar: callbacks.bar || indicators.inputs.bar || !indicators.timeframes.is_empty(),
            mark_funding: callbacks.mark_funding,
            timer_ms: callbacks.timer_ms,
        };
        let bar_type_table = build_bar_type_table(bar_type, &indicator_bars);

        let host = SubprocessWireHost {
            inner: Some(SubprocessWireConn {
                child: handshake.child,
                reader: handshake.reader,
                writer: handshake.writer,
            }),
            runtime: Some(runtime),
            instruments: instruments.clone(),
        };

        status_tx.send_modify(|s| {
            s.param_version = 1;
            s.params = initial_params.clone();
            s.param_schema = param_schema;
        });

        let session_sub = StrategyMarketCallbacks {
            bar: !bar_type_table.is_empty(),
            ..subscribed
        };
        let session = if roles.is_empty() && instruments.len() == 1 {
            Session::single(primary_id, session_sub)
        } else {
            let subs = vec![session_sub; roles.len()];
            Session::multi(roles, subs)
        };

        let mut handler = Self {
            warming_up: false,
            _staged: staged,
            host,
            core: BacktestStrategyCore::new_multi(strategy_id, instruments),
            callbacks: subscribed,
            execution_callbacks,
            status_tx,
            paused,
            paused_exec_events: Vec::new(),
            paused_rejections: Vec::new(),
            control_rx,
            finished: false,
        };

        let (start_logs, start_cmds) = handler.run_callback_sync_with_cancel(
            WireRequest::Start {
                session,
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
        handler
            .core
            .publish_status(&handler.status_tx, start_logs, |s| {
                s.candle_interval = None;
            });

        let subscriptions = BridgeSubscriptions {
            instrument_id: primary_id,
            extra_instruments,
            quotes: subscribed.quote || execution_callbacks,
            trades: subscribed.trade,
            book_deltas: true,
            bar_types: bar_type_table,
            mark_funding: subscribed.mark_funding,
            timer_ms: subscribed.timer_ms,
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

    fn run_callback_sync_with_cancel(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let (trades, mut logs) = self
            .host
            .exchange_frame_with_cancel(request, cache, cancel)?;
        let (mut commands, denials) =
            self.core
                .plan_fire_and_forget_trades(trades, cache, ts_event_ns);
        if self.execution_callbacks && !denials.is_empty() {
            let batch = StepBatch {
                execution_events: denials,
                ..StepBatch::default()
            };
            let (follow_trades, follow_logs) = self.host.exchange_frame_with_cancel(
                WireRequest::StepBatch(Box::new(batch)),
                cache,
                cancel,
            )?;
            logs.extend(follow_logs);
            let (follow_cmds, _) =
                self.core
                    .plan_fire_and_forget_trades(follow_trades, cache, ts_event_ns);
            commands.extend(follow_cmds);
        }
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
        let (trades, _) = self.host.exchange_frame(request, None)?;
        if !trades.is_empty() {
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

    fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    fn on_step_with_cache(
        &mut self,
        input: BacktestStepInput,
        cache: &Cache,
    ) -> BacktestStepOutput {
        if self.finished {
            return BacktestStepOutput::default();
        }
        if self.paused.load(Ordering::Acquire) {
            if self.execution_callbacks {
                self.paused_exec_events.extend(input.execution_events);
                self.paused_rejections.extend(input.rejected_commands);
            }
            return BacktestStepOutput::default();
        }
        let mut all_commands = self.core.take_startup_commands();

        let mut batch = StepBatch::default();
        if let Some(snap) = input.book_snapshot {
            batch.book_snapshots.push(snap);
        }
        if self.execution_callbacks {
            batch
                .execution_events
                .append(&mut self.paused_exec_events);
            batch.execution_events.extend(input.execution_events);
            let mut all_rejections = std::mem::take(&mut self.paused_rejections);
            all_rejections.extend(input.rejected_commands);
            batch.execution_events.extend(rejections_to_order_denied(
                self.core.strategy_id(),
                self.core.instrument().id(),
                &all_rejections,
                input.ts_event_ns,
            ));
        }
        if self.callbacks.timer_ms.is_some() {
            batch.timer_now_ms = input.timer_now_ms;
        }
        if self.callbacks.mark_funding
            && let Some(ev) = input.mark_funding
        {
            batch.mark_funding.push(ev);
        }
        let mut book_inc = 0_u64;
        let mut quote_inc = 0_u64;
        let mut trade_inc = 0_u64;
        let mut bar_inc = 0_u64;
        if self.callbacks.book_deltas
            && let Some(deltas) = input.book_deltas
        {
            batch.book_deltas.push(*deltas);
            book_inc = 1;
        }
        if self.callbacks.quote
            && let Some(quote) = input.quote
        {
            batch.quotes.push(quote);
            quote_inc = 1;
        }
        if self.callbacks.trade
            && let Some(trade) = input.trade
        {
            batch.trades.push(trade);
            trade_inc = 1;
        }
        if self.callbacks.bar
            && let Some(bar) = input.bar
        {
            batch.bars.push(bar);
            bar_inc = 1;
        }

        if !batch.is_empty() {
            match self.run_callback_sync(
                WireRequest::StepBatch(Box::new(batch)),
                Some(cache),
                input.ts_event_ns,
            ) {
                Ok((logs, cmds)) => {
                    self.core.publish_status(&self.status_tx, logs, |s| {
                        s.book_updates_processed += book_inc;
                        s.quotes_processed += quote_inc;
                        s.trades_processed += trade_inc;
                        s.bars_processed += bar_inc;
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

    fn poll_controls(&mut self, cache: &Cache, _ts_ns: u64) -> BacktestStepOutput {
        if self.finished {
            while let Some(ctrl) = self.control_rx.as_mut().and_then(|rx| rx.try_recv().ok()) {
                let ReplayHostControl::UpdateParams { reply, .. } = ctrl;
                send_shared_reply(
                    &reply,
                    Err(error(
                        "strategy_control_unavailable",
                        "Replay strategy has already finished",
                    )),
                );
            }
            return BacktestStepOutput::default();
        }
        let all_commands = Vec::new();
        while let Some(ctrl) = self.control_rx.as_mut().and_then(|rx| rx.try_recv().ok()) {
            let ReplayHostControl::UpdateParams {
                updates,
                expected_version,
                reply,
            } = ctrl;
            match self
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
                    send_shared_reply(&reply, Err(error("strategy_control_failed", msg.clone())));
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

        if self.execution_callbacks {
            let mut batch = StepBatch::default();
            batch
                .execution_events
                .append(&mut self.paused_exec_events);
            batch.execution_events.extend(trailing_exec_events);
            let mut all_rejections = std::mem::take(&mut self.paused_rejections);
            all_rejections.extend(trailing_rejections);
            batch.execution_events.extend(rejections_to_order_denied(
                self.core.strategy_id(),
                self.core.instrument().id(),
                &all_rejections,
                0,
            ));
            if !batch.execution_events.is_empty()
                && let Ok((_, logs)) = self
                    .host
                    .exchange_frame(WireRequest::StepBatch(Box::new(batch)), None)
            {
                self.core.publish_status(&self.status_tx, logs, |_| {});
            }
        }
        if let Ok((_, stop_logs)) = self.host.exchange_frame(WireRequest::Stop, None) {
            self.core.publish_status(&self.status_tx, stop_logs, |_| {});
        }
        if let Ok((_, finish_logs)) = self.host.exchange_frame(WireRequest::FinishStop, None) {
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
