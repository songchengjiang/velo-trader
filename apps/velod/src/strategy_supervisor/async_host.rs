use std::{
    collections::{BTreeMap, HashMap},
    io,
    sync::{Arc, atomic::AtomicU64},
};

use nautilus_model::{
    data::QuoteTick,
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
};
use serde_json::Value;
use tokio::{
    io::{ReadHalf, WriteHalf},
    process::Child,
    time::{Instant, timeout, timeout_at},
};
use velo_command::{
    ipc::LocalConnection,
    protocol::CommandError,
    strategy::{StrategyExecutionEvent, StrategyQueryResult},
    strategy_wire::{
        AsyncWireReader, AsyncWireWriter, StepBatch, WireError, WireReply, WireRequest,
        WireTradeAction,
    },
};
use velo_engine_core::role_gate::RoleGate;

use super::{
    CALLBACK_TIMEOUT, QUERY_BUDGET, STOP_CLEANUP_TIMEOUT,
    execution::{dispatch_strategy_trade_fire_and_forget, execute_strategy_query},
    process::WireHostHandshake,
    registry::{
        SupervisorBackend, callback_timed_out, classify_param_error, error, is_fatal_guard_fault,
        query_timed_out,
    },
};

pub(super) struct AsyncHost {
    pub(super) child: Child,
    reader: AsyncWireReader<ReadHalf<LocalConnection>>,
    writer: AsyncWireWriter<WriteHalf<LocalConnection>>,
    strategy_id: StrategyId,
    pub(super) instruments: Vec<InstrumentAny>,
    backend: SupervisorBackend,
    pub(super) run_epoch: u64,
    pub(super) epoch_gate: Arc<AtomicU64>,
    pub(super) execution_callbacks: bool,
    pub(super) last_quotes: HashMap<InstrumentId, QuoteTick>,
    pub(super) role_gate: Option<RoleGate>,
}

impl AsyncHost {
    pub(super) fn from_handshake(
        handshake: WireHostHandshake,
        strategy_id: StrategyId,
        instruments: Vec<InstrumentAny>,
        backend: SupervisorBackend,
        run_epoch: u64,
        epoch_gate: Arc<AtomicU64>,
    ) -> Self {
        Self {
            child: handshake.child,
            reader: handshake.reader,
            writer: handshake.writer,
            strategy_id,
            instruments,
            backend,
            run_epoch,
            epoch_gate,
            execution_callbacks: handshake.execution_callbacks,
            last_quotes: HashMap::new(),
            role_gate: None,
        }
    }

    pub(super) fn should_deliver_exec_event(&self, ev: &StrategyExecutionEvent) -> bool {
        ev.owner().0 == self.strategy_id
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
                    let result = if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            execute_strategy_query(&self.backend, &self.instruments, query),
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
                WireReply::Warmed(aliases) => {
                    if let Some(gate) = &self.role_gate {
                        gate.warmed(aliases);
                    }
                }
                WireReply::Ready { .. } | WireReply::StepDone { .. } => {
                    return Err(io::Error::other("Invalid strategy param update response"));
                }
            }
        }
    }

    pub(super) async fn callback(
        &mut self,
        request: WireRequest,
    ) -> io::Result<(Vec<WireTradeAction>, Vec<String>)> {
        let deadline = Instant::now() + CALLBACK_TIMEOUT;
        let is_start = matches!(request, WireRequest::Start { .. });
        timeout_at(deadline, self.send_callback(request))
            .await
            .map_err(callback_timed_out)??;
        if is_start {
            self.reader.sync_context(self.writer.context());
        }
        self.await_callback_reply(deadline).await
    }

    pub(super) async fn callback_step_batch(
        &mut self,
        batch: &StepBatch,
    ) -> io::Result<(Vec<WireTradeAction>, Vec<String>)> {
        let deadline = Instant::now() + CALLBACK_TIMEOUT;
        timeout_at(deadline, self.writer.write_step_batch_ref(batch))
            .await
            .map_err(callback_timed_out)?
            .map_err(io::Error::other)?;
        self.await_callback_reply(deadline).await
    }

    async fn await_callback_reply(
        &mut self,
        mut deadline: Instant,
    ) -> io::Result<(Vec<WireTradeAction>, Vec<String>)> {
        let mut query_budget = QUERY_BUDGET;
        loop {
            let reply = timeout_at(deadline, self.reader.read_reply())
                .await
                .map_err(callback_timed_out)?
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("Strategy host exited during callback"))?;
            match reply {
                WireReply::StepDone { trades, logs } => return Ok((trades, logs)),
                WireReply::Failed { message } => return Err(io::Error::other(message)),
                WireReply::Query { id, query } => {
                    let started = Instant::now();
                    let result = if query_budget.is_zero() {
                        query_timed_out()
                    } else {
                        match timeout(
                            query_budget,
                            execute_strategy_query(&self.backend, &self.instruments, query),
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
                WireReply::Warmed(aliases) => {
                    if let Some(gate) = &self.role_gate {
                        gate.warmed(aliases);
                    }
                }
                WireReply::Ready { .. } | WireReply::ParamsUpdated { .. } => {
                    return Err(io::Error::other("Invalid strategy callback response"));
                }
            }
        }
    }

    async fn send_callback(&mut self, frame: WireRequest) -> io::Result<()> {
        match self.writer.write_request(&frame).await {
            Ok(()) => Ok(()),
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
                    _ => return Err(io::Error::other(failure)),
                };
                self.writer
                    .write_request(&next)
                    .await
                    .map_err(io::Error::other)
            }
            Err(failure) => Err(io::Error::other(failure)),
        }
    }

    /// Dispatches Fire-and-Forget trade actions emitted by a callback synchronously.
    /// Returns any local/risk rejection errors paired with `(cloid, instrument_id, error)`.
    pub(super) fn dispatch_trades(
        &self,
        actions: &[WireTradeAction],
    ) -> Vec<(String, InstrumentId, CommandError)> {
        let mut denials = Vec::new();
        let session = self.writer.context().session().ok();
        for action in actions {
            let target_id = action
                .trade
                .target()
                .unwrap_or_else(|| self.instruments[0].id());
            if let Some(sess) = session
                && !sess.authorize(&action.trade)
            {
                denials.push((
                    action.cloid.clone(),
                    target_id,
                    error(
                        "unauthorized_instrument",
                        "Target outside the trading binding",
                    ),
                ));
                continue;
            }
            if let Err((inst_id, err)) = dispatch_strategy_trade_fire_and_forget(
                &self.backend,
                self.strategy_id,
                &self.instruments,
                self.role_gate.as_ref(),
                action,
                &self.last_quotes,
                self.run_epoch,
                &self.epoch_gate,
            ) {
                denials.push((action.cloid.clone(), inst_id, err));
            }
        }
        denials
    }

    pub(super) async fn stop(&mut self) -> (Vec<String>, io::Result<()>) {
        let mut logs = Vec::new();
        let result = timeout(STOP_CLEANUP_TIMEOUT, self.graceful_stop(&mut logs))
            .await
            .unwrap_or_else(|_| {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Strategy stop timed out waiting for cleanup",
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

    async fn graceful_stop(&mut self, logs: &mut Vec<String>) -> io::Result<()> {
        let (stop_trades, stop_logs) = self.callback(WireRequest::Stop).await?;
        logs.extend(stop_logs);
        let denials = self.dispatch_trades(&stop_trades);
        let (_, finish_logs) = self.callback(WireRequest::FinishStop).await?;
        logs.extend(finish_logs);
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
        if let Some((_, _, first_err)) = denials.into_iter().next() {
            return Err(io::Error::other(format!(
                "Strategy stop cancellation failed: {}",
                first_err.message
            )));
        }
        Ok(())
    }
}
