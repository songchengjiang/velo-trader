use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    io,
    sync::{Arc, atomic::AtomicU64},
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use nautilus_model::{identifiers::StrategyId, instruments::InstrumentAny};
use serde_json::Value;
use tokio::{
    io::{ReadHalf, WriteHalf},
    process::Child,
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};
use velo_command::{
    ipc::LocalConnection,
    protocol::CommandError,
    strategy::{
        CAPABILITY_SMART_ORDERS, StrategyExecutionEvent, StrategyQueryResult, StrategyTrade,
        StrategyTradeResult, host_default_capabilities, negotiate_capabilities,
    },
    strategy_wire::{AsyncWireReader, AsyncWireWriter, WireError, WireReply, WireRequest},
};

use super::{
    CALLBACK_TIMEOUT, QUERY_BUDGET, STOP_CLEANUP_TIMEOUT,
    execution::{execute_strategy_query, execute_strategy_trade},
    process::WireHostHandshake,
    registry::{
        SupervisorBackend, callback_timed_out, check_run_epoch, classify_command_error,
        classify_param_error, error, is_fatal_guard_fault, query_timed_out,
    },
};

pub(super) struct QueuedTrade {
    pub(super) id: u32,
    pub(super) after: Option<u32>,
    pub(super) trade: Result<StrategyTrade, CommandError>,
}

pub(super) type TradeTasks = FuturesUnordered<JoinHandle<(u32, StrategyTradeResult)>>;

pub(super) struct AsyncHost {
    pub(super) child: Child,
    reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
    strategy_id: StrategyId,
    pub(super) owner_epoch: u64,
    instrument: InstrumentAny,
    backend: SupervisorBackend,
    pub(super) run_epoch: u64,
    pub(super) epoch_gate: Arc<AtomicU64>,
    last_trade_id: u32,
    outstanding_trades: HashSet<u32>,
    pub(super) pending_trades: VecDeque<QueuedTrade>,
    pub(super) execution_callbacks: bool,
    pub(super) smart_orders_negotiated: bool,
    runner_advertised_capabilities: BTreeSet<String>,
    pub(super) last_quote: Option<nautilus_model::data::QuoteTick>,
}

impl AsyncHost {
    pub(super) fn from_handshake(
        handshake: WireHostHandshake,
        strategy_id: StrategyId,
        owner_epoch: u64,
        instrument: InstrumentAny,
        backend: SupervisorBackend,
        run_epoch: u64,
        epoch_gate: Arc<AtomicU64>,
    ) -> Self {
        let negotiated =
            negotiate_capabilities(&host_default_capabilities(), &handshake.capabilities);
        let smart_orders_negotiated = negotiated.contains(CAPABILITY_SMART_ORDERS);
        Self {
            child: handshake.child,
            reader: handshake.reader,
            writer: handshake.writer,
            strategy_id,
            owner_epoch,
            instrument,
            backend,
            run_epoch,
            epoch_gate,
            last_trade_id: 0,
            outstanding_trades: HashSet::new(),
            pending_trades: VecDeque::new(),
            execution_callbacks: handshake.execution_callbacks,
            smart_orders_negotiated,
            runner_advertised_capabilities: handshake.capabilities,
            last_quote: None,
        }
    }

    pub(super) fn start_capabilities(&self) -> BTreeSet<String> {
        if self.runner_advertised_capabilities.is_empty() {
            BTreeSet::new()
        } else {
            host_default_capabilities()
        }
    }

    pub(super) fn should_deliver_exec_event(&self, ev: &StrategyExecutionEvent) -> bool {
        if let Ok(slot) = self.backend.live_slot()
            && slot.ctx.owner_epoch() != self.owner_epoch
        {
            return false;
        }
        if ev.owner().0 != self.strategy_id {
            return false;
        }
        match ev {
            StrategyExecutionEvent::SmartOrderUpdated(smart) => {
                self.smart_orders_negotiated
                    && smart.parent.owner_strategy_id.as_deref() == Some(self.strategy_id.as_str())
                    && smart.parent.owner_epoch == self.owner_epoch
                    && smart.parent.run_epoch == self.run_epoch
            }
            _ => true,
        }
    }

    pub(super) async fn update_params(
        &mut self,
        updates: BTreeMap<String, Value>,
        expected_version: Option<u64>,
    ) -> io::Result<Result<(u64, BTreeMap<String, Value>, Vec<String>), CommandError>> {
        let mut deadline = Instant::now() + CALLBACK_TIMEOUT;
        let mut query_budget = QUERY_BUDGET;
        timeout_at(
            deadline,
            self.send_callback(WireRequest::UpdateParams {
                updates,
                expected_version,
            }),
        )
        .await
        .map_err(callback_timed_out)??;
        loop {
            let reply = timeout_at(deadline, self.reader.read_reply())
                .await
                .map_err(callback_timed_out)?
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during parameter update"))?;
            match reply {
                WireReply::ParamsUpdated {
                    version,
                    params,
                    logs,
                } => return Ok(Ok((version, params, logs))),
                WireReply::Failed { message } => {
                    if is_fatal_guard_fault(&message)
                        || matches!(self.child.try_wait(), Ok(Some(_)))
                    {
                        return Err(io::Error::other(message));
                    }
                    return Ok(Err(classify_param_error(message)));
                }
                WireReply::Query { id, query } => {
                    let started = Instant::now();
                    let result = if !self.smart_orders_negotiated
                        && query.requires_smart_orders_capability()
                    {
                        StrategyQueryResult::Error {
                            error: error(
                                "unsupported_capability",
                                "Smart orders require negotiated `smart_orders` capability",
                            ),
                        }
                    } else if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            execute_strategy_query(
                                &self.backend,
                                self.strategy_id,
                                self.owner_epoch,
                                self.run_epoch,
                                &self.instrument,
                                query,
                            ),
                        )
                        .await
                        {
                            Ok(Ok(data)) => StrategyQueryResult::Ok { data },
                            Ok(Err(error)) => StrategyQueryResult::Error { error },
                            Err(_) => query_timed_out(),
                        }
                    };
                    let waited = started.elapsed().min(query_budget);
                    query_budget -= waited;
                    deadline += waited;
                    timeout_at(
                        deadline,
                        self.send_callback(WireRequest::QueryResult { id, result }),
                    )
                    .await
                    .map_err(callback_timed_out)??;
                }
                WireReply::Ready { .. }
                | WireReply::Trade { .. }
                | WireReply::Completed { .. }
                | WireReply::CommandCompleted { .. } => {
                    return Err(io::Error::other("Invalid strategy param update response"));
                }
            }
        }
    }

    pub(super) async fn invoke_command(
        &mut self,
        command: String,
        args: BTreeMap<String, Value>,
        allow_trades: bool,
    ) -> io::Result<Result<(Value, Vec<String>, Vec<u32>), CommandError>> {
        let mut deadline = Instant::now() + CALLBACK_TIMEOUT;
        let mut query_budget = QUERY_BUDGET;
        let mut emitted_trade_ids = Vec::new();
        timeout_at(
            deadline,
            self.send_callback(WireRequest::InvokeCommand {
                command,
                args,
                allow_trades,
            }),
        )
        .await
        .map_err(callback_timed_out)??;
        loop {
            let reply = timeout_at(deadline, self.reader.read_reply())
                .await
                .map_err(callback_timed_out)?
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during custom command"))?;
            match reply {
                WireReply::CommandCompleted { data, logs } => {
                    return Ok(Ok((data, logs, emitted_trade_ids)));
                }
                WireReply::Failed { message } => {
                    let fatal = is_fatal_guard_fault(&message)
                        || matches!(self.child.try_wait(), Ok(Some(_)));
                    if !emitted_trade_ids.is_empty() {
                        let emitted: HashSet<u32> = emitted_trade_ids.iter().copied().collect();
                        self.pending_trades.retain(|req| !emitted.contains(&req.id));
                        if fatal {
                            for id in &emitted {
                                self.outstanding_trades.remove(id);
                            }
                        } else {
                            let cancel_err = error(
                                "strategy_command_failed",
                                "Canceled because custom command failed before returning",
                            );
                            for id in emitted_trade_ids {
                                let _ = self
                                    .trade_result(
                                        id,
                                        StrategyTradeResult::Error {
                                            error: cancel_err.clone(),
                                        },
                                        true,
                                    )
                                    .await?;
                            }
                        }
                    }
                    if fatal {
                        return Err(io::Error::other(message));
                    }
                    return Ok(Err(classify_command_error(message)));
                }
                WireReply::Trade { id, trade, after } => {
                    if id <= self.last_trade_id || after.is_some_and(|dep| dep >= id || dep == 0) {
                        return Err(io::Error::other("Invalid strategy trade request ID"));
                    }
                    self.last_trade_id = id;
                    self.outstanding_trades.insert(id);
                    emitted_trade_ids.push(id);
                    let gated = if !self.smart_orders_negotiated
                        && trade.requires_smart_orders_capability()
                    {
                        Err(error(
                            "unsupported_capability",
                            "Smart orders require negotiated `smart_orders` capability",
                        ))
                    } else {
                        Ok(trade)
                    };
                    self.pending_trades.push_back(QueuedTrade {
                        id,
                        after,
                        trade: gated,
                    });
                }
                WireReply::Query { id, query } => {
                    let started = Instant::now();
                    let result = if !self.smart_orders_negotiated
                        && query.requires_smart_orders_capability()
                    {
                        StrategyQueryResult::Error {
                            error: error(
                                "unsupported_capability",
                                "Smart orders require negotiated `smart_orders` capability",
                            ),
                        }
                    } else if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            execute_strategy_query(
                                &self.backend,
                                self.strategy_id,
                                self.owner_epoch,
                                self.run_epoch,
                                &self.instrument,
                                query,
                            ),
                        )
                        .await
                        {
                            Ok(Ok(data)) => StrategyQueryResult::Ok { data },
                            Ok(Err(error)) => StrategyQueryResult::Error { error },
                            Err(_) => query_timed_out(),
                        }
                    };
                    let waited = started.elapsed().min(query_budget);
                    query_budget -= waited;
                    deadline += waited;
                    timeout_at(
                        deadline,
                        self.send_callback(WireRequest::QueryResult { id, result }),
                    )
                    .await
                    .map_err(callback_timed_out)??;
                }
                WireReply::Ready { .. }
                | WireReply::Completed { .. }
                | WireReply::ParamsUpdated { .. } => {
                    return Err(io::Error::other("Invalid strategy custom command response"));
                }
            }
        }
    }

    pub(super) async fn callback(&mut self, request: WireRequest) -> io::Result<Vec<String>> {
        let mut deadline = Instant::now() + CALLBACK_TIMEOUT;
        let mut query_budget = QUERY_BUDGET;
        timeout_at(deadline, self.send_callback(request))
            .await
            .map_err(callback_timed_out)??;
        loop {
            let reply = timeout_at(deadline, self.reader.read_reply())
                .await
                .map_err(callback_timed_out)?
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during callback"))?;
            match reply {
                WireReply::Completed { logs } => return Ok(logs),
                WireReply::Failed { message } => return Err(io::Error::other(message)),
                WireReply::Trade { id, trade, after } => {
                    if id <= self.last_trade_id || after.is_some_and(|dep| dep >= id || dep == 0) {
                        return Err(io::Error::other("Invalid strategy trade request ID"));
                    }
                    self.last_trade_id = id;
                    self.outstanding_trades.insert(id);
                    let gated = if !self.smart_orders_negotiated
                        && trade.requires_smart_orders_capability()
                    {
                        Err(error(
                            "unsupported_capability",
                            "Smart orders require negotiated `smart_orders` capability",
                        ))
                    } else {
                        Ok(trade)
                    };
                    self.pending_trades.push_back(QueuedTrade {
                        id,
                        after,
                        trade: gated,
                    });
                }
                WireReply::Query { id, query } => {
                    let started = Instant::now();
                    let result = if !self.smart_orders_negotiated
                        && query.requires_smart_orders_capability()
                    {
                        StrategyQueryResult::Error {
                            error: error(
                                "unsupported_capability",
                                "Smart orders require negotiated `smart_orders` capability",
                            ),
                        }
                    } else if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            execute_strategy_query(
                                &self.backend,
                                self.strategy_id,
                                self.owner_epoch,
                                self.run_epoch,
                                &self.instrument,
                                query,
                            ),
                        )
                        .await
                        {
                            Ok(Ok(data)) => StrategyQueryResult::Ok { data },
                            Ok(Err(error)) => StrategyQueryResult::Error { error },
                            Err(_) => query_timed_out(),
                        }
                    };
                    let waited = started.elapsed().min(query_budget);
                    query_budget -= waited;
                    deadline += waited;
                    timeout_at(
                        deadline,
                        self.send_callback(WireRequest::QueryResult { id, result }),
                    )
                    .await
                    .map_err(callback_timed_out)??;
                }
                WireReply::Ready { .. }
                | WireReply::ParamsUpdated { .. }
                | WireReply::CommandCompleted { .. } => {
                    return Err(io::Error::other("Invalid strategy callback response"));
                }
            }
        }
    }

    async fn send_callback(&mut self, frame: WireRequest) -> io::Result<()> {
        match self.writer.write_request(&frame).await {
            Ok(()) => {
                if let WireRequest::TradeResult { id, .. } = &frame {
                    self.outstanding_trades.remove(id);
                }
                Ok(())
            }
            Err(failure @ WireError::FrameTooLarge { .. }) => {
                let next = match frame {
                    WireRequest::QueryResult { id, .. } => WireRequest::QueryResult {
                        id,
                        result: StrategyQueryResult::Error {
                            error: error(
                                "response_too_large",
                                "The strategy query result exceeds the IPC frame size limit",
                            ),
                        },
                    },
                    WireRequest::TradeResult { id, .. } => WireRequest::TradeResult {
                        id,
                        result: StrategyTradeResult::Error {
                            error: error(
                                "trade_receipt_too_large",
                                "Trade receipt exceeds the IPC frame size limit.",
                            ),
                        },
                    },
                    _ => return Err(io::Error::other(failure)),
                };
                self.writer
                    .write_request(&next)
                    .await
                    .map_err(io::Error::other)?;
                if let WireRequest::TradeResult { id, .. } = &next {
                    self.outstanding_trades.remove(id);
                }
                Ok(())
            }
            Err(failure) => Err(io::Error::other(failure)),
        }
    }

    pub(super) fn rejected_trade(&self) -> Option<usize> {
        self.pending_trades
            .iter()
            .position(|req| req.trade.is_err())
    }

    pub(super) fn pop_rejected_trade(&mut self, index: usize) -> (u32, CommandError) {
        let req = self.pending_trades.remove(index).expect("rejected trade");
        (req.id, req.trade.unwrap_err())
    }

    pub(super) fn ready_trade(&self, in_flight: &TradeTasks) -> Option<usize> {
        if in_flight.len() >= self.backend.pending_trade_limit() {
            return None;
        }
        self.pending_trades.iter().position(|req| {
            req.trade.is_ok()
                && req
                    .after
                    .is_none_or(|dep| !self.outstanding_trades.contains(&dep))
        })
    }

    pub(super) fn dispatch_ready(&mut self, strategy_id: StrategyId, in_flight: &TradeTasks) {
        while let Some(index) = self.ready_trade(in_flight) {
            let req = self.pending_trades.remove(index).expect("ready trade");
            let id = req.id;
            let trade = req.trade.expect("ok trade");
            let backend = self.backend.clone();
            let instrument = self.instrument.clone();
            let last_quote = self.last_quote;
            let intent_epoch = self.run_epoch;
            let epoch_gate = Arc::clone(&self.epoch_gate);
            in_flight.push(tokio::task::spawn_local(async move {
                let res = if let Err(err) = check_run_epoch(intent_epoch, &epoch_gate) {
                    StrategyTradeResult::Error { error: err }
                } else {
                    match execute_strategy_trade(
                        &backend,
                        strategy_id,
                        &instrument,
                        trade,
                        last_quote,
                        intent_epoch,
                        &epoch_gate,
                    )
                    .await
                    {
                        Ok((data, dependency_succeeded)) => StrategyTradeResult::Ok {
                            data,
                            dependency_succeeded,
                        },
                        Err(error) => StrategyTradeResult::Error { error },
                    }
                };
                (id, res)
            }));
        }
    }

    pub(super) async fn trade_result(
        &mut self,
        id: u32,
        result: StrategyTradeResult,
        running: bool,
    ) -> io::Result<Vec<String>> {
        let succeeded = matches!(
            &result,
            StrategyTradeResult::Ok {
                dependency_succeeded: true,
                ..
            }
        );
        if !succeeded {
            for pending in &mut self.pending_trades {
                if pending.after == Some(id) && pending.trade.is_ok() {
                    pending.trade = Err(error(
                        "trade_dependency_failed",
                        "Dependent trade was canceled because the prerequisite trade did not succeed",
                    ));
                }
            }
        }
        if !running {
            for pending in &mut self.pending_trades {
                if pending.trade.is_ok() {
                    pending.trade = Err(error(
                        "strategy_paused",
                        "Strategy paused before trade dispatch",
                    ));
                }
            }
        }
        self.callback(WireRequest::TradeResult { id, result }).await
    }

    pub(super) async fn stop(
        &mut self,
        strategy_id: StrategyId,
        mut in_flight: TradeTasks,
    ) -> (Vec<String>, io::Result<()>) {
        let mut logs = Vec::new();
        let result = timeout(
            STOP_CLEANUP_TIMEOUT,
            self.graceful_stop(strategy_id, &mut in_flight, &mut logs),
        )
        .await
        .unwrap_or_else(|_| {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Strategy stop timed out waiting for trade or cancellation confirmation",
            ))
        });
        if result.is_err() {
            let _ = self.terminate().await;
        }
        (logs, result)
    }

    pub(super) async fn terminate(&mut self) -> io::Result<()> {
        if self.child.try_wait()?.is_some() {
            return Ok(());
        }
        timeout(CALLBACK_TIMEOUT, self.child.kill())
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Strategy host termination timed out",
                )
            })?
    }

    async fn graceful_stop(
        &mut self,
        strategy_id: StrategyId,
        in_flight: &mut TradeTasks,
        logs: &mut Vec<String>,
    ) -> io::Result<()> {
        while let Some(QueuedTrade { id, trade, .. }) = self.pending_trades.pop_front() {
            let result = StrategyTradeResult::Error {
                error: trade.err().unwrap_or_else(|| {
                    error(
                        "strategy_stopping",
                        "Strategy stopped before trade dispatch",
                    )
                }),
            };
            logs.extend(
                self.callback(WireRequest::TradeResult { id, result })
                    .await?,
            );
        }
        while let Some(task) = in_flight.next().await {
            let (id, result) = task.map_err(io::Error::other)?;
            logs.extend(
                self.callback(WireRequest::TradeResult { id, result })
                    .await?,
            );
        }
        logs.extend(self.callback(WireRequest::Stop).await?);
        let mut failed_cancel = None;
        loop {
            self.dispatch_ready(strategy_id, in_flight);
            let (id, result) = if let Some(index) = self.rejected_trade() {
                let (id, err) = self.pop_rejected_trade(index);
                (id, StrategyTradeResult::Error { error: err })
            } else if let Some(task) = in_flight.next().await {
                task.map_err(io::Error::other)?
            } else {
                break;
            };
            if let StrategyTradeResult::Error { error } = &result {
                failed_cancel.get_or_insert_with(|| error.message.clone());
            }
            logs.extend(
                self.callback(WireRequest::TradeResult { id, result })
                    .await?,
            );
        }
        logs.extend(self.callback(WireRequest::FinishStop).await?);
        let exit = timeout(CALLBACK_TIMEOUT, self.child.wait())
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Strategy host did not exit after stopping",
                )
            })??;
        if !exit.success() {
            return Err(io::Error::other(format!(
                "Strategy host exited unexpectedly ({exit})"
            )));
        }
        if let Some(message) = failed_cancel {
            return Err(io::Error::other(format!(
                "Strategy stop cancellation failed: {message}"
            )));
        }
        Ok(())
    }
}
