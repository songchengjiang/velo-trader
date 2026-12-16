use super::{
    CALLBACK_TIMEOUT,
    process::{WireHostHandshake, kill_child, spawn_and_handshake},
    registry::{
        ReplayHostControl, StartupCancel, classify_param_error, error, is_active,
        is_fatal_guard_fault, send_shared_reply,
    },
};
use nautilus_common::cache::Cache;
use nautilus_model::{
    data::Data,
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    io::{ReadHalf, WriteHalf},
    process::Child,
    sync::{mpsc, watch},
    time::timeout,
};
use velo_command::{
    binding::RolePlan,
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
        BacktestStrategyCore, MarketResolver, answer_backtest_query_with_risk, bounded_message,
        rejections_to_order_denied,
    },
    risk_gate::RiskAdmissionGate,
    role_gate::RoleGate,
    strategy_staging::StagedStrategy,
};
use velod::bridge::{
    BacktestCommandRejection, BacktestStepHandler, BacktestStepInput, BacktestStepOutput,
    BridgeSubscriptions, BufferedStrategyCommand,
};

type ParamUpdateResult = (u64, BTreeMap<String, Value>, Vec<String>);

fn shutting_down_err() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "The service is shutting down")
}

async fn write_query_reply(
    writer: &mut AsyncWireWriter<WriteHalf<LocalConnection>>,
    id: u32,
    instruments: &[InstrumentAny],
    resolver: Option<&MarketResolver>,
    risk_gate: Option<&RiskAdmissionGate>,
    query: StrategyQuery,
    cache: Option<&Cache>,
) -> io::Result<()> {
    let risk_status = risk_gate.map(RiskAdmissionGate::status);
    let result = match answer_backtest_query_with_risk(
        instruments,
        query,
        cache,
        resolver.map(AsRef::as_ref),
        risk_status.as_ref(),
    ) {
        Ok(data) => StrategyQueryResult::Ok { data },
        Err(error) => StrategyQueryResult::Error { error },
    };
    match writer
        .write_request(&WireRequest::QueryResult { id, result })
        .await
    {
        Ok(()) => Ok(()),
        Err(WireError::FrameTooLarge { .. }) => writer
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
            .map_err(io::Error::other),
        Err(err) => Err(io::Error::other(err)),
    }
}

struct SubprocessWireConn {
    child: Child,
    reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
}
struct SubprocessWireHost {
    inner: Option<SubprocessWireConn>,
    runtime: Option<tokio::runtime::Runtime>,
    instruments: Vec<InstrumentAny>,
    role_gate: Option<RoleGate>,
    market_resolver: Option<MarketResolver>,
    risk_gate: Option<Arc<RiskAdmissionGate>>,
}

type WireParts<'a> = (
    &'a tokio::runtime::Runtime,
    &'a mut SubprocessWireConn,
    &'a [InstrumentAny],
    Option<&'a RoleGate>,
    Option<&'a MarketResolver>,
    Option<&'a RiskAdmissionGate>,
);

enum WireSend<'a> {
    Request(&'a WireRequest),
    StepBatch(&'a StepBatch),
}

impl SubprocessWireHost {
    fn wire_parts(&mut self) -> io::Result<WireParts<'_>> {
        let rt = self
            .runtime
            .as_ref()
            .ok_or_else(|| io::Error::other("Strategy wire runtime is closed"))?;
        let conn = self
            .inner
            .as_mut()
            .ok_or_else(|| io::Error::other("Strategy wire connection is closed"))?;
        Ok((
            rt,
            conn,
            &self.instruments,
            self.role_gate.as_ref(),
            self.market_resolver.as_ref(),
            self.risk_gate.as_deref(),
        ))
    }

    fn exchange_frame(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<WireTradeAction>, Vec<String>)> {
        self.exchange_send(WireSend::Request(&request), cache, cancel)
    }

    fn exchange_step_batch(
        &mut self,
        batch: &StepBatch,
        cache: Option<&Cache>,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<WireTradeAction>, Vec<String>)> {
        self.exchange_send(WireSend::StepBatch(batch), cache, cancel)
    }

    fn exchange_send(
        &mut self,
        payload: WireSend<'_>,
        cache: Option<&Cache>,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<WireTradeAction>, Vec<String>)> {
        if cancel.is_some_and(StartupCancel::is_cancelled) {
            self.abort_and_reap_child();
            return Err(shutting_down_err());
        }
        type ExchangeOutcome = Result<io::Result<(Vec<WireTradeAction>, Vec<String>)>, bool>;
        let outcome: ExchangeOutcome = {
            let (rt, conn, instruments, role_gate, resolver, risk_gate) = self.wire_parts()?;
            let is_start = matches!(payload, WireSend::Request(WireRequest::Start { .. }));
            rt.block_on(async move {
                let exchange = async {
                    match payload {
                        WireSend::Request(req) => conn.writer.write_request(req).await,
                        WireSend::StepBatch(batch) => conn.writer.write_step_batch_ref(batch).await,
                    }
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
                            WireReply::StepDone { trades, logs } => return Ok((trades, logs)),
                            WireReply::Failed { message } => return Err(io::Error::other(message)),
                            WireReply::Warmed(aliases) => {
                                if let Some(gate) = role_gate {
                                    gate.warmed(aliases);
                                }
                            }
                            WireReply::Query { id, query } => {
                                write_query_reply(
                                    &mut conn.writer,
                                    id,
                                    instruments,
                                    resolver,
                                    risk_gate,
                                    query,
                                    cache,
                                )
                                .await?
                            }
                            WireReply::Ready { .. } | WireReply::ParamsUpdated { .. } => {
                                return Err(io::Error::other(
                                    "Unexpected control reply during callback",
                                ));
                            }
                        }
                    }
                };
                let timed = timeout(CALLBACK_TIMEOUT, exchange);
                match cancel {
                    Some(cancel) => tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(false),
                        res = timed => res.map_err(|_| true),
                    },
                    None => timed.await.map_err(|_| true),
                }
            })
        };
        match outcome {
            Ok(res) => res,
            Err(false) => {
                self.abort_and_reap_child();
                Err(shutting_down_err())
            }
            Err(true) => {
                self.abort_and_reap_child();
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Strategy callback timed out",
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
        let timed = {
            let (rt, conn, instruments, role_gate, resolver, risk_gate) = self.wire_parts()?;
            rt.block_on(timeout(CALLBACK_TIMEOUT, async move {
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
                        .ok_or_else(|| {
                            io::Error::other("Strategy host exited during param update")
                        })?;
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
                        WireReply::Warmed(aliases) => {
                            if let Some(gate) = role_gate {
                                gate.warmed(aliases);
                            }
                        }
                        WireReply::Query { id, query } => {
                            write_query_reply(
                                &mut conn.writer,
                                id,
                                instruments,
                                resolver,
                                risk_gate,
                                query,
                                cache,
                            )
                            .await?
                        }
                        _ => {
                            return Err(io::Error::other(
                                "Unexpected reply during replay param update",
                            ));
                        }
                    }
                }
            }))
        };
        match timed {
            Ok(res) => res,
            Err(_) => {
                self.abort_and_reap_child();
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Strategy parameter update timed out",
                ))
            }
        }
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
        let (conn, rt) = (self.inner.take(), self.runtime.take());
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

/// Synchronous TS strategy runner mounted inside `VeloStrategyBridge (BridgeMode::Backtest)`.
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

impl SubprocessBacktestStepHandler {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn spawn_and_start_with_controls(
        executable: &Path,
        environment: Environment,
        staged: StagedStrategy,
        strategy_id: StrategyId,
        instruments: Vec<InstrumentAny>,
        roles: Vec<(String, InstrumentId)>,
        market_resolver: Option<MarketResolver>,
        risk_gate: Option<Arc<RiskAdmissionGate>>,
        pending_limit: usize,
        pre_spawned: Option<(tokio::runtime::Runtime, WireHostHandshake)>,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<Arc<StartupCancel>>,
        control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
            if let Some((rt, mut h)) = pre_spawned {
                drop(h.reader);
                drop(h.writer);
                rt.block_on(kill_child(&mut h.child));
            }
            return Err(shutting_down_err());
        }
        let (runtime, mut handshake) = match pre_spawned {
            Some(pair) => pair,
            None => {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                let handshake = runtime.block_on(spawn_and_handshake(
                    executable,
                    environment,
                    staged.source.path(),
                    staged.indicators.as_ref().map(|dir| dir.path()),
                    pending_limit,
                    cancel.clone(),
                ))?;
                (runtime, handshake)
            }
        };
        if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
            drop(handshake.reader);
            drop(handshake.writer);
            runtime.block_on(kill_child(&mut handshake.child));
            return Err(shutting_down_err());
        }
        Self::finish_start_inner(
            staged,
            runtime,
            handshake,
            strategy_id,
            instruments,
            roles,
            market_resolver,
            risk_gate,
            status_tx,
            paused,
            cancel.as_deref(),
            control_rx,
        )
    }

    #[cfg(test)]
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
        Self::finish_start_inner(
            staged,
            runtime,
            handshake,
            strategy_id,
            vec![instrument],
            Vec::new(),
            None,
            None,
            status_tx,
            paused,
            cancel,
            None,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn finish_start_inner(
        staged: StagedStrategy,
        runtime: tokio::runtime::Runtime,
        handshake: WireHostHandshake,
        strategy_id: StrategyId,
        instruments: Vec<InstrumentAny>,
        roles: Vec<(String, InstrumentId)>,
        market_resolver: Option<MarketResolver>,
        risk_gate: Option<Arc<RiskAdmissionGate>>,
        status_tx: watch::Sender<StrategyStatus>,
        paused: Arc<AtomicBool>,
        cancel: Option<&StartupCancel>,
        control_rx: Option<mpsc::UnboundedReceiver<ReplayHostControl>>,
    ) -> io::Result<(Self, BridgeSubscriptions)> {
        let primary_id = instruments[0].id();
        let extra_instruments: Vec<InstrumentId> =
            instruments.iter().skip(1).map(Instrument::id).collect();
        let (callbacks, indicators, execution_callbacks) = (
            handshake.callbacks,
            handshake.indicators,
            handshake.execution_callbacks,
        );
        let mut initial_params = handshake.initial_params;
        let (status_params, interval) = {
            let s = status_tx.borrow();
            (s.params.clone(), s.candle_interval.clone())
        };
        initial_params.extend(status_params);

        let role_map: BTreeMap<String, InstrumentId> = roles.into_iter().collect();
        let plan = RolePlan::compile(&indicators, &role_map).map_err(io::Error::other)?;

        status_tx.send_modify(|s| {
            s.param_version = 1;
            s.params = initial_params.clone();
            s.param_schema = handshake.param_schema;
        });

        let (
            session,
            bar_type,
            indicator_bars,
            bar_type_table,
            subscribed,
            subs,
            ordered_instruments,
            role_gate,
        ) = if let Some(plan) = plan {
            if interval.is_some() {
                return Err(io::Error::other(
                    "Role strategies declare bars per role, not via --candle",
                ));
            }
            let ordered: Vec<InstrumentAny> = plan
                .session
                .instrument_table
                .iter()
                .map(|id| {
                    instruments
                        .iter()
                        .find(|i| i.id() == *id)
                        .cloned()
                        .ok_or_else(|| io::Error::other(format!("missing bound instrument {id}")))
                })
                .collect::<io::Result<_>>()?;
            let gate = RoleGate::new(plan, ordered.clone());
            let session = gate.plan.session.clone();
            let indicator_bars = gate.plan.bars.clone();
            let bar_type_table: Vec<_> = indicator_bars.values().copied().collect();
            let subs = gate.bridge_subscriptions(callbacks.mark_funding, callbacks.timer_ms);
            let subscribed = StrategyMarketCallbacks {
                quote: subs.quotes,
                trade: subs.trades,
                book_deltas: subs.book_deltas,
                bar: !bar_type_table.is_empty(),
                mark_funding: callbacks.mark_funding,
                timer_ms: callbacks.timer_ms,
            };
            (
                session,
                None,
                indicator_bars,
                bar_type_table,
                subscribed,
                subs,
                ordered,
                Some(gate),
            )
        } else {
            let bar_type = interval
                .map(|iv| {
                    velod::paper_sim::parse_candle_bar_type(primary_id, &iv)
                        .map_err(|e| io::Error::other(e.message))
                })
                .transpose()?;
            let mut indicator_bars = BTreeMap::new();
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
            let session_sub = StrategyMarketCallbacks {
                bar: !bar_type_table.is_empty(),
                ..subscribed
            };
            let session = Session::single(primary_id, session_sub);
            let subs = BridgeSubscriptions {
                instrument_id: primary_id,
                extra_instruments,
                quotes: subscribed.quote || execution_callbacks,
                trades: subscribed.trade,
                book_deltas: true,
                bar_types: bar_type_table.clone(),
                mark_funding: subscribed.mark_funding,
                timer_ms: subscribed.timer_ms,
                role_gate: None,
            };
            (
                session,
                bar_type,
                indicator_bars,
                bar_type_table,
                subscribed,
                subs,
                instruments,
                None,
            )
        };

        let host = SubprocessWireHost {
            inner: Some(SubprocessWireConn {
                child: handshake.child,
                reader: handshake.reader,
                writer: handshake.writer,
            }),
            runtime: Some(runtime),
            instruments: ordered_instruments.clone(),
            role_gate: role_gate.clone(),
            market_resolver: market_resolver.clone(),
            risk_gate,
        };
        let core = BacktestStrategyCore::new_multi(strategy_id, ordered_instruments)
            .with_role_gate(role_gate)
            .with_market_resolver(market_resolver);

        let mut handler = Self {
            warming_up: false,
            _staged: staged,
            host,
            core,
            callbacks: subscribed,
            execution_callbacks,
            status_tx,
            paused,
            paused_exec_events: Vec::new(),
            paused_rejections: Vec::new(),
            control_rx,
            finished: false,
        };
        let (start_logs, start_cmds) = handler.run_callback(
            WireRequest::Start {
                session,
                bar_type,
                indicator_bars,
                bar_type_table,
                initial_params,
            },
            None,
            0,
            cancel,
            None,
        )?;
        if cancel.is_some_and(StartupCancel::is_cancelled) {
            handler.host.abort_and_reap_child();
            return Err(shutting_down_err());
        }
        let keeps_candle = !subs.bar_types.is_empty();
        handler.core.set_startup_commands(start_cmds);
        handler
            .core
            .publish_status(&handler.status_tx, start_logs, |s| {
                if !keeps_candle {
                    s.candle_interval = None;
                }
            });

        Ok((handler, subs))
    }

    fn run_step_batch(
        &mut self,
        batch: &StepBatch,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        cancel: Option<&StartupCancel>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let (trades, mut logs) = self.host.exchange_step_batch(batch, cache, cancel)?;
        if let Some(gate) = self.core.role_gate() {
            for d in &batch.book_deltas {
                gate.book(d);
            }
            for q in &batch.quotes {
                gate.quote(q);
            }
            for t in &batch.trades {
                gate.trade(t);
            }
            for b in &batch.bars {
                gate.bar(b);
            }
        }
        let (mut commands, denials) =
            self.core
                .plan_fire_and_forget_trades(trades, cache, ts_event_ns);
        if self.execution_callbacks && !denials.is_empty() {
            let follow = StepBatch {
                execution_events: denials,
                ..StepBatch::default()
            };
            let (follow_trades, follow_logs) =
                self.host.exchange_step_batch(&follow, cache, cancel)?;
            logs.extend(follow_logs);
            let (follow_cmds, _) =
                self.core
                    .plan_fire_and_forget_trades(follow_trades, cache, ts_event_ns);
            commands.extend(follow_cmds);
        }
        Ok((logs, commands))
    }

    fn run_callback(
        &mut self,
        request: WireRequest,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        cancel: Option<&StartupCancel>,
        after_step: Option<&dyn Fn(&RoleGate)>,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)> {
        let (trades, mut logs) = self.host.exchange_frame(request, cache, cancel)?;
        if let (Some(gate), Some(update)) = (self.core.role_gate(), after_step) {
            update(gate);
        }
        let (mut commands, denials) =
            self.core
                .plan_fire_and_forget_trades(trades, cache, ts_event_ns);
        if self.execution_callbacks && !denials.is_empty() {
            let batch = StepBatch {
                execution_events: denials,
                ..StepBatch::default()
            };
            let (follow_trades, follow_logs) =
                self.host
                    .exchange_frame(WireRequest::StepBatch(Box::new(batch)), cache, cancel)?;
            logs.extend(follow_logs);
            let (follow_cmds, _) =
                self.core
                    .plan_fire_and_forget_trades(follow_trades, cache, ts_event_ns);
            commands.extend(follow_cmds);
        }
        Ok((logs, commands))
    }

    fn collect_exec_and_rejections(
        &mut self,
        batch: &mut StepBatch,
        exec_events: Vec<StrategyExecutionEvent>,
        rejections: Vec<BacktestCommandRejection>,
        ts_ns: u64,
    ) {
        batch.execution_events.append(&mut self.paused_exec_events);
        batch.execution_events.extend(exec_events);
        let mut all_rejections = std::mem::take(&mut self.paused_rejections);
        all_rejections.extend(rejections);
        batch.execution_events.extend(rejections_to_order_denied(
            self.core.strategy_id(),
            self.core.instrument().id(),
            &all_rejections,
            ts_ns,
        ));
    }

    fn mark_faulted(&mut self, msg: &str) {
        self.finished = true;
        self.status_tx.send_modify(|s| {
            s.state = StrategyState::Faulted;
            s.last_error = Some(bounded_message(msg));
        });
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
            self.host
                .exchange_frame(WireRequest::Warmup(true), None, None)?;
            self.warming_up = true;
        }
        let (trades, _) = self.host.exchange_frame(request, None, None)?;
        if !trades.is_empty() {
            return Err(io::Error::other("unexpected trade during indicator warmup"));
        }
        if let Some(gate) = self.core.role_gate() {
            match data {
                Data::BookDeltas(d) if self.callbacks.book_deltas => gate.book(d),
                Data::Quote(q) if self.callbacks.quote => gate.quote(q),
                Data::Trade(t) if self.callbacks.trade => gate.trade(t),
                Data::Bar(b) if self.callbacks.bar => gate.bar(b),
                _ => {}
            }
        }
        Ok(())
    }

    fn open_trading_window(&mut self) -> io::Result<()> {
        if self.warming_up {
            self.host
                .exchange_frame(WireRequest::Warmup(false), None, None)?;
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
            self.collect_exec_and_rejections(
                &mut batch,
                input.execution_events,
                input.rejected_commands,
                input.ts_event_ns,
            );
        }
        if self.callbacks.timer_ms.is_some() {
            batch.timer_now_ms = input.timer_now_ms;
        }
        if self.callbacks.mark_funding
            && let Some(ev) = input.mark_funding
        {
            batch.mark_funding.push(ev);
        }
        let (mut book_inc, mut quote_inc, mut trade_inc, mut bar_inc) =
            (0_u64, 0_u64, 0_u64, 0_u64);
        if self.callbacks.book_deltas
            && let Some(d) = input.book_deltas
        {
            batch.book_deltas.push(*d);
            book_inc = 1;
        }
        if self.callbacks.quote
            && let Some(q) = input.quote
        {
            batch.quotes.push(q);
            quote_inc = 1;
        }
        if self.callbacks.trade
            && let Some(t) = input.trade
        {
            batch.trades.push(t);
            trade_inc = 1;
        }
        if self.callbacks.bar
            && let Some(b) = input.bar
        {
            batch.bars.push(b);
            bar_inc = 1;
        }

        if !batch.is_empty() {
            match self.run_step_batch(&batch, Some(cache), input.ts_event_ns, None) {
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
                    let msg = e.to_string();
                    self.mark_faulted(&msg);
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
            while let Some(ReplayHostControl::UpdateParams { reply, .. }) =
                self.control_rx.as_mut().and_then(|rx| rx.try_recv().ok())
            {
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
        while let Some(ReplayHostControl::UpdateParams {
            updates,
            expected_version,
            reply,
        }) = self.control_rx.as_mut().and_then(|rx| rx.try_recv().ok())
        {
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
                Ok(Err(cmd_err)) => send_shared_reply(&reply, Err(cmd_err)),
                Err(io_err) => {
                    let msg = io_err.to_string();
                    self.mark_faulted(&msg);
                    send_shared_reply(&reply, Err(error("strategy_control_failed", msg.clone())));
                    return BacktestStepOutput {
                        commands: Vec::new(),
                        faulted: Some(msg),
                    };
                }
            }
        }
        BacktestStepOutput::default()
    }

    fn on_finish_with_context(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
    ) {
        let _ = self.finish_inner(trailing_exec_events, trailing_rejections, None);
    }

    fn on_finish_with_cache(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
        cache: &Cache,
    ) -> Vec<BufferedStrategyCommand> {
        self.finish_inner(trailing_exec_events, trailing_rejections, Some(cache))
    }
}

impl SubprocessBacktestStepHandler {
    fn finish_inner(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
        cache: Option<&Cache>,
    ) -> Vec<BufferedStrategyCommand> {
        if self.finished {
            return Vec::new();
        }
        self.finished = true;
        self.core.clear_startup_commands();
        if self.execution_callbacks {
            let mut batch = StepBatch::default();
            self.collect_exec_and_rejections(
                &mut batch,
                trailing_exec_events,
                trailing_rejections,
                0,
            );
            if !batch.execution_events.is_empty()
                && let Ok((_, logs)) =
                    self.host
                        .exchange_frame(WireRequest::StepBatch(Box::new(batch)), cache, None)
            {
                self.core.publish_status(&self.status_tx, logs, |_| {});
            }
        }
        let mut stop_cmds = Vec::new();
        let mut faulted = false;
        match self.host.exchange_frame(WireRequest::Stop, cache, None) {
            Ok((trades, logs)) => {
                if !trades.is_empty() {
                    let (cmds, _) = self.core.plan_fire_and_forget_trades(trades, cache, 0);
                    stop_cmds = cmds;
                }
                self.core.publish_status(&self.status_tx, logs, |_| {});
            }
            Err(e) => {
                self.mark_faulted(&e.to_string());
                faulted = true;
            }
        }
        if !faulted {
            match self
                .host
                .exchange_frame(WireRequest::FinishStop, cache, None)
            {
                Ok((_, logs)) => self.core.publish_status(&self.status_tx, logs, |_| {}),
                Err(e) => {
                    self.mark_faulted(&e.to_string());
                    faulted = true;
                }
            }
        }
        self.host.wait_exit();
        if !faulted {
            self.status_tx.send_modify(|s| {
                if is_active(s.state) {
                    s.state = StrategyState::Stopped;
                }
            });
        }
        stop_cmds
    }
}
