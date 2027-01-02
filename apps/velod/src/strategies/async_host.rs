use std::{
    collections::{BTreeMap, HashMap},
    io,
    sync::{Arc, atomic::AtomicU64},
};

use nautilus_model::{
    data::QuoteTick,
    identifiers::{AccountId, InstrumentId, StrategyId, Venue},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
};
use serde_json::Value;
use tokio::time::{Instant, timeout, timeout_at};
use velo_command::{
    protocol::CommandError,
    strategy::{StrategyQueryResult, normalize_strategy_data},
};
use velo_engine_core::{
    StrategyStepOutcome, TsExecutionDriver,
    bridge::VeloStrategyBridge,
    projections::{order_report_to_dto, order_to_status_report},
    role_gate::RoleGate,
};
use velo_strategy_step::{
    Session, StepBatch, StepReply, StepRequest, StrategyExecutionEvent, StrategyQuery,
    StrategyStepEnvelope, StrategyTrade, StrategyTradeAction,
};
use velo_venues::{OrderGate, OrderGateState};

use super::{
    CALLBACK_TIMEOUT, QUERY_BUDGET, STOP_CLEANUP_TIMEOUT,
    account_snapshot::{AccountSnapshots, Source},
    driver::{ReadyStrategy, ThreadIsolatedDriver},
    execution::{dispatch_strategy_trade_fire_and_forget, execute_strategy_query},
    registry::{
        SupervisorBackend, callback_timed_out, check_run_epoch, classify_param_error, error,
        is_fatal_guard_fault, query_timed_out,
    },
};

const MAX_OPEN_ORDERS: usize = 256;
const MAX_ORDER_BYTES: usize = 256 * 1024;
const MAX_SCANNED_ORDERS: usize = 4096;

// Count normalized JSON without allocating a second copy of the response.
struct OrderBytes(usize);

impl io::Write for OrderBytes {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(buf.len())
            .ok_or(io::ErrorKind::WriteZero)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn bounded_orders<T, R: serde::Serialize>(
    orders: impl IntoIterator<Item = T>,
    project: impl Fn(T) -> Result<R, CommandError>,
) -> Result<Value, CommandError> {
    let mut rows = Vec::new();
    let mut bytes = OrderBytes(MAX_ORDER_BYTES - 2); // Array brackets.
    for order in orders {
        if rows.len() == MAX_OPEN_ORDERS {
            return Err(error(
                "strategy_query_limit",
                "Open orders exceed the 256 order budget",
            ));
        }
        let mut row = serde_json::to_value(project(order)?)
            .map_err(|e| error("strategy_query_serialization_failed", e.to_string()))?;
        normalize_strategy_data(&mut row, None);
        if (!rows.is_empty() && io::Write::write_all(&mut bytes, b",").is_err())
            || serde_json::to_writer(&mut bytes, &row).is_err()
        {
            return Err(error(
                "strategy_query_limit",
                "Open orders exceed the 256 KiB response budget",
            ));
        }
        rows.push(row);
    }
    Ok(Value::Array(rows))
}

fn cached_open_orders(
    cache: &nautilus_common::cache::Cache,
    account: AccountId,
    venue: Venue,
    scope: Option<InstrumentId>,
) -> Result<Value, CommandError> {
    // Only the completely unfiltered view borrows the original hash set.
    // Filtered views build intersections before a caller can enforce limits.
    let ids = cache.client_order_ids_open_view(None, None, None, None);
    if ids.is_empty() {
        return Ok(Value::Array(Vec::new()));
    }
    if ids.len() > MAX_SCANNED_ORDERS {
        return Err(error(
            "strategy_query_limit",
            "Open orders exceed the 4096 order scan budget",
        ));
    }
    // HashSet iteration visits empty buckets too. Reject a sparse/high-water
    // index before even requesting its first ID; never rebuild it on LocalSet.
    if ids.capacity() > (ids.len() * 8).clamp(64, 2 * MAX_SCANNED_ORDERS) {
        return Err(error(
            "strategy_query_limit",
            "Open order index exceeds the sparse bucket scan budget",
        ));
    }
    let orders = ids.iter().filter_map(|id| cache.order_ref(id)).filter(|o| {
        o.account_id() == Some(account)
            && o.instrument_id().venue == venue
            && scope.is_none_or(|id| o.instrument_id() == id)
    });
    bounded_orders(orders, |o| {
        order_report_to_dto(&order_to_status_report(&o, account))
    })
}

pub(super) struct AsyncHost {
    snapshots: AccountSnapshots,
    paper_run: Result<Option<velod::paper_sim::PaperRun>, CommandError>,
    metrics: Arc<velo_live_core::strategy_metrics::RunMetrics>,
    pub(super) ingress: Option<std::time::Instant>,
    pub(super) driver: ThreadIsolatedDriver,
    session: Option<Session>,
    strategy_id: StrategyId,
    pub(super) instruments: Vec<InstrumentAny>,
    backend: SupervisorBackend,
    pub(super) run_epoch: u64,
    pub(super) epoch_gate: Arc<AtomicU64>,
    pub(super) execution_callbacks: bool,
    pub(super) last_quotes: HashMap<InstrumentId, QuoteTick>,
    pub(super) role_gate: Option<RoleGate>,
    pub(super) single_feed: Option<(OrderGate, OrderGateState)>,
}

impl AsyncHost {
    pub(super) fn from_handshake(
        handshake: ReadyStrategy,
        strategy_id: StrategyId,
        instruments: Vec<InstrumentAny>,
        backend: SupervisorBackend,
        run_epoch: u64,
        epoch_gate: Arc<AtomicU64>,
        metrics: Arc<velo_live_core::strategy_metrics::RunMetrics>,
    ) -> Self {
        let paper_run = match &backend {
            SupervisorBackend::Live {
                environment: velo_command::protocol::Environment::Paper,
                state,
            } => velod::paper_sim::PaperRun::bind(
                &state.borrow().ctx,
                strategy_id,
                run_epoch,
                epoch_gate.clone(),
            )
            .map(Some),
            _ => Ok(None),
        };
        Self {
            paper_run,
            snapshots: AccountSnapshots::default(),
            metrics,
            ingress: None,
            driver: handshake.driver,
            session: None,
            strategy_id,
            instruments,
            backend,
            run_epoch,
            epoch_gate,
            execution_callbacks: handshake.execution_callbacks,
            last_quotes: HashMap::new(),
            role_gate: None,
            single_feed: None,
        }
    }

    pub(super) fn should_deliver_exec_event(&self, ev: &StrategyExecutionEvent) -> bool {
        ev.owner().0 == self.strategy_id
    }

    pub(super) async fn update_params(
        &mut self,
        updates: BTreeMap<String, Value>,
        expected_version: Option<u64>,
        state_version: u64,
    ) -> io::Result<Result<(u64, BTreeMap<String, Value>, Vec<String>), CommandError>> {
        let mut deadline = Instant::now() + CALLBACK_TIMEOUT;
        let mut query_budget = QUERY_BUDGET;
        // Match the state visible at the mailbox barrier even if account
        // updates arrived while earlier market frames were being processed.
        let sent = self.driver.send(
            StepRequest::UpdateParams {
                updates,
                expected_version,
            },
            self.run_epoch,
            state_version,
        );
        self.check_delivery(sent)?;
        loop {
            let reply = timeout_at(deadline, self.driver.receive())
                .await
                .map_err(callback_timed_out)??;
            match reply {
                StepReply::ParamsUpdated {
                    version,
                    params,
                    logs,
                } => return Ok(Ok((version, params, logs))),
                StepReply::Failed { message } => {
                    if is_fatal_guard_fault(&message) || self.driver.exit.try_recv().is_ok() {
                        return Err(io::Error::other(message));
                    }
                    return Ok(Err(classify_param_error(message)));
                }
                StepReply::Query { id, query } => {
                    self.answer_query(id, query, &mut query_budget, &mut deadline)
                        .await?;
                }
                StepReply::Warmed(aliases) => {
                    if let Some(gate) = &self.role_gate {
                        gate.warmed(aliases);
                    }
                }
                StepReply::Ready { .. } | StepReply::StepDone { .. } => {
                    return Err(io::Error::other("Invalid strategy param update response"));
                }
            }
        }
    }

    pub(super) async fn callback(
        &mut self,
        request: StepRequest,
    ) -> io::Result<(Vec<StrategyTradeAction>, Vec<String>)> {
        let deadline = Instant::now() + CALLBACK_TIMEOUT;
        timeout_at(deadline, self.send_callback(request))
            .await
            .map_err(callback_timed_out)??;
        self.await_callback_reply(deadline).await
    }

    pub(super) async fn callback_step_batch(
        &mut self,
        batch: StepBatch,
        state_version: Option<u64>,
    ) -> io::Result<(Vec<StrategyTradeAction>, Vec<String>)> {
        let stamp = self.driver.next_stamp(
            self.run_epoch,
            state_version.unwrap_or_else(|| self.backend.state_version()),
            batch.event_time_ns().unwrap_or_default(),
        )?;
        let outcome = VeloStrategyBridge::step(
            self,
            StrategyStepEnvelope {
                stamp,
                request: batch,
            },
        )
        .await?;
        Ok((outcome.actions, outcome.logs))
    }

    async fn await_callback_reply(
        &mut self,
        mut deadline: Instant,
    ) -> io::Result<(Vec<StrategyTradeAction>, Vec<String>)> {
        let mut query_budget = QUERY_BUDGET;
        loop {
            let reply = timeout_at(deadline, self.driver.receive())
                .await
                .map_err(callback_timed_out)??;
            match reply {
                StepReply::StepDone { trades, logs } => return Ok((trades, logs)),
                StepReply::Failed { message } => return Err(io::Error::other(message)),
                StepReply::Query { id, query } => {
                    self.answer_query(id, query, &mut query_budget, &mut deadline)
                        .await?;
                }
                StepReply::Warmed(aliases) => {
                    if let Some(gate) = &self.role_gate {
                        gate.warmed(aliases);
                    }
                }
                StepReply::Ready { .. } | StepReply::ParamsUpdated { .. } => {
                    return Err(io::Error::other("Invalid strategy callback response"));
                }
            }
        }
    }

    fn open_orders(&self, instrument: Option<&str>) -> Result<Value, CommandError> {
        let scope = instrument
            .map(|name| {
                self.instruments
                    .iter()
                    .map(Instrument::id)
                    .find(|id| id.to_string() == name)
                    .ok_or_else(|| {
                        error("unknown_instrument", "Instrument outside the data binding")
                    })
            })
            .transpose()?;
        let ctx = self.backend.live_slot()?.ctx;
        ctx.require_current_account()?;
        let cache = ctx.node.cache.borrow();
        cached_open_orders(&cache, ctx.account_id, ctx.primary_venue, scope)
    }

    fn query_at_version(
        &mut self,
        version: u64,
        query: StrategyQuery,
        remaining: std::time::Duration,
    ) -> StrategyQueryResult {
        let source = AccountSnapshots::supports(&query)
            .then(|| Source::current(&self.backend))
            .flatten();
        if let Some(src) = &source
            && let Some(data) = self.snapshots.get(src, version, &query)
        {
            self.metrics
                .snapshot_hits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return StrategyQueryResult::Ok { data };
        }
        if self.backend.state_version() == version {
            let result = match (&self.backend, &query) {
                (SupervisorBackend::Live { .. }, StrategyQuery::Orders { instrument }) => {
                    self.open_orders(instrument.as_deref())
                }
                _ => execute_strategy_query(
                    &self.backend,
                    &self.instruments,
                    query.clone(),
                    remaining,
                ),
            };
            if self.backend.state_version() == version
                && (source.is_none() || source == Source::current(&self.backend))
            {
                return match result {
                    Ok(data) => {
                        if let Some(src) = source {
                            self.snapshots.insert(src, version, query, &data);
                        }
                        StrategyQueryResult::Ok { data }
                    }
                    Err(error) => StrategyQueryResult::Error { error },
                };
            }
        }
        if source.is_some() {
            self.snapshots.retry = Some(query);
        }
        self.metrics
            .query_conflicts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        unavailable()
    }

    async fn answer_query(
        &mut self,
        id: u32,
        query: StrategyQuery,
        budget: &mut std::time::Duration,
        callback_deadline: &mut Instant,
    ) -> io::Result<()> {
        let started = Instant::now();
        let remaining = (*budget).min(self.driver.query_time_remaining());
        let result = if remaining.is_zero() {
            query_timed_out()
        } else if let Err(error) = check_run_epoch(self.run_epoch, &self.epoch_gate) {
            StrategyQueryResult::Error { error }
        } else {
            self.query_at_version(self.driver.version(), query, remaining)
        };
        let elapsed = started.elapsed();
        self.metrics.cold_query.record(elapsed);
        let charged = elapsed.min(remaining);
        *budget -= charged;
        *callback_deadline += charged;
        let result = if elapsed >= remaining {
            self.metrics
                .query_timeouts
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            query_timed_out()
        } else {
            result
        };
        self.send_callback(StepRequest::QueryResult { id, result })
            .await
    }

    async fn send_callback(&mut self, frame: StepRequest) -> io::Result<()> {
        if let StepRequest::Start { session, .. } = &frame {
            self.session = Some(session.clone());
        }
        // QueryResult carries the original driver's stamp. The projection
        // was checked on both sides of the read, or came from that exact stamp.
        let version = self.backend.state_version();
        let result = self.driver.send(frame, self.run_epoch, version);
        self.check_delivery(result)
    }

    fn check_delivery(&mut self, result: io::Result<()>) -> io::Result<()> {
        if let Err(e) = result {
            let _ = self.epoch_gate.compare_exchange(
                self.run_epoch,
                self.run_epoch.wrapping_add(1),
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            );
            self.driver.cancel();
            return Err(e);
        }
        Ok(())
    }

    /// Dispatches Fire-and-Forget trade actions emitted by a callback synchronously.
    /// Returns any local/risk rejection errors paired with `(cloid, instrument_id, error)`.
    pub(super) fn dispatch_trades(
        &self,
        actions: &[StrategyTradeAction],
    ) -> Vec<(String, InstrumentId, CommandError)> {
        let mut denials = Vec::new();
        let session = self.session.as_ref();
        for action in actions {
            let target_id = action
                .trade
                .target()
                .unwrap_or_else(|| self.instruments[0].id());
            if let Err(err) = &self.paper_run
                && (action.trade.is_opening()
                    || matches!(
                        action.trade,
                        StrategyTrade::Amend { .. } | StrategyTrade::BatchModify { .. }
                    ))
            {
                denials.push((action.cloid.clone(), target_id, err.clone()));
                continue;
            }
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
            if let Some((gate, frame)) = &self.single_feed
                && !allows_action(&action.trade, *frame, gate)
            {
                denials.push((
                    action.cloid.clone(),
                    target_id,
                    error(
                        "feed_disconnected",
                        "Market connection changed during the strategy callback",
                    ),
                ));
                continue;
            }
            if let Err((inst_id, err)) = self.metrics.measure_dispatch(self.ingress, || {
                dispatch_strategy_trade_fire_and_forget(
                    &self.backend,
                    self.strategy_id,
                    &self.instruments,
                    self.role_gate.as_ref(),
                    action,
                    &self.last_quotes,
                    self.run_epoch,
                    &self.epoch_gate,
                )
            }) {
                denials.push((action.cloid.clone(), inst_id, err));
            }
        }
        self.metrics
            .local_denials
            .fetch_add(denials.len() as u64, std::sync::atomic::Ordering::Relaxed);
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
        // The supervisor fences and sweeps the run before terminating on error.
        (logs, result)
    }

    pub(super) async fn terminate(&mut self) -> io::Result<()> {
        self.driver.cancel();
        Ok(())
    }

    async fn graceful_stop(&mut self, logs: &mut Vec<String>) -> io::Result<()> {
        let (stop_trades, stop_logs) = self.callback(StepRequest::Stop).await?;
        logs.extend(stop_logs);
        // Report this Stop's denial before yielding to FinishStop or a later
        // emergency wake. The fault path closes the worker's input in terminate.
        if let Some((_, _, first_err)) = self.dispatch_trades(&stop_trades).into_iter().next() {
            return Err(io::Error::other(format!(
                "Strategy stop cancellation failed: {}",
                first_err.message
            )));
        }
        let (_, finish_logs) = self
            .callback(StepRequest::FinishStop)
            .await
            .map_err(|e| io::Error::new(e.kind(), format!("Strategy FinishStop failed: {e}")))?;
        logs.extend(finish_logs);
        timeout(CALLBACK_TIMEOUT, &mut self.driver.exit)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Strategy thread did not exit"))?
            .map_err(io::Error::other)?
            .map_err(io::Error::other)?;
        Ok(())
    }
}

fn allows_action(trade: &StrategyTrade, frame: OrderGateState, gate: &OrderGate) -> bool {
    if !trade.is_opening() {
        return true;
    }
    let current = gate.state();
    frame.ready && current.ready && current.generation == frame.generation
}

fn unavailable() -> StrategyQueryResult {
    StrategyQueryResult::Error {
        error: error(
            "state_version_unavailable",
            "Strategy snapshot has advanced",
        ),
    }
}

impl TsExecutionDriver for AsyncHost {
    async fn step(&mut self, frame: StrategyStepEnvelope) -> io::Result<StrategyStepOutcome> {
        let deadline = Instant::now() + CALLBACK_TIMEOUT;
        let stamp = frame.stamp;
        if self.snapshots.retry.is_some()
            && self.backend.state_version() == stamp.state_version
            && let Some(query) = self.snapshots.retry.take()
        {
            // A single bounded retry only after an actual conflict. No eager
            // account scans on the usual callback path.
            let _ = self.query_at_version(stamp.state_version, query, QUERY_BUDGET);
        }
        let result = self.driver.submit(StrategyStepEnvelope {
            stamp,
            request: StepRequest::StepBatch(Box::new(frame.request)),
        });
        self.check_delivery(result)?;
        let (actions, logs) = self.await_callback_reply(deadline).await?;
        check_run_epoch(stamp.generation, &self.epoch_gate)
            .map_err(|e| io::Error::other(e.message))?;
        Ok(StrategyStepOutcome {
            stamp,
            actions,
            logs,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn callback_fault_revokes_an_earlier_paper_opening_in_the_fifo() {
        use crate::{local::new_shared_live_state, strategies::VeloStrategySupervisor};
        use nautilus_common::{
            messages::execution::TradingCommand,
            msgbus::{self, switchboard::get_quotes_topic},
        };
        use nautilus_model::{events::OrderEventAny, identifiers::TraderId, types::Money};
        use std::{
            cell::{Cell, RefCell},
            rc::Rc,
            time::Duration,
        };
        use tokio::time::timeout;
        use velo_command::{command::StratCmd, protocol::Environment, strategy::StrategyState};
        use velod::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};

        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("strategies")).unwrap();
        velo_command::test_project::write_test_strategy_project(
            dir.path().join("strategies/revoke"),
            r#"
                let sent = false;
                export default {
                    on_quote(ctx, quote) {
                        if (Number(quote.bid_price) === 49998 && sent) throw Error("next callback failed");
                        if (sent) return;
                        sent = true;
                        ctx.trade.market({ side: "BUY", amount: "0.01" });
                    }
                };
            "#,
        ).unwrap();
        let exercise = |ctx: velod::live_host::LiveNodeContext| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Live {
                environment: Environment::Paper,
                state: new_shared_live_state(ctx.clone(), true, None),
            });
            let (btc, eth) = timeout(Duration::from_secs(2), async {
                loop {
                    let quote = |symbol: &str| {
                        ctx.node
                            .cache
                            .borrow()
                            .quote(&InstrumentId::from(symbol))
                            .copied()
                    };
                    if let (Some(a), Some(b)) = (
                        quote("BTC-USD-PERP.HYPERLIQUID"),
                        quote("ETH-USD-PERP.HYPERLIQUID"),
                    ) {
                        break (a, b);
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            let events = Rc::new(RefCell::new(Vec::new()));
            let observed = events.clone();
            msgbus::subscribe_order_events(
                "events.order.*".into(),
                msgbus::TypedHandler::from(move |e: &OrderEventAny| {
                    if !matches!(e, OrderEventAny::Initialized(_)) {
                        observed.borrow_mut().push(e.clone());
                    }
                }),
                None,
            );
            let queued = Rc::new(Cell::new(None));
            let captured = queued.clone();
            let engine = Rc::downgrade(&ctx.node.exec_engine);
            msgbus::register_trading_command_endpoint(
                msgbus::MessagingSwitchboard::exec_engine_execute(),
                msgbus::TypedIntoHandler::from(move |cmd: TradingCommand| {
                    let engine = engine.upgrade().unwrap();
                    if let TradingCommand::SubmitOrder(order) = &cmd {
                        // Queue a different market so it exercises the real consumer's
                        // 64-event yield without overloading this BTC strategy's inbox.
                        for _ in 0..3900 {
                            msgbus::publish_quote(get_quotes_topic(eth.instrument_id), &eth);
                        }
                        captured.set(Some(order.client_order_id));
                        engine.borrow().execute(cmd);
                        let next = QuoteTick {
                            bid_price: nautilus_model::types::Price::from("49998.0"),
                            ..btc
                        };
                        msgbus::publish_quote(get_quotes_topic(btc.instrument_id), &next);
                    } else {
                        engine.borrow().execute(cmd);
                    }
                }),
            );
            supervisor
                .handle(
                    &StratCmd::Start {
                        artifact: None,
                        expected_ipc_schema_version: Some(1),
                        expected_engine_parity_version: Some(1),
                        expected_sdk_sha256: Some(velo_command::sdk_assets::SDK_SHA256.clone()),
                        decision_log: Default::default(),
                        decision_sample: 1,
                        log_level: Default::default(),
                        prebuilt: false,
                        bundle: Some(Box::new(velo_command::test_project::bundle(
                            dir.path().join("strategies").join("revoke"),
                        ))),
                        name: "revoke".into(),
                        symbol: Some("BTC".into()),
                        bind: vec![],
                        candle: None,
                        bar_source: None,
                        params: vec![],
                    },
                    None,
                    false,
                )
                .await
                .unwrap();
            let mut status = supervisor.runs.borrow().entries[0].status.clone();
            timeout(
                Duration::from_secs(5),
                status.wait_for(|s| s.state != StrategyState::Starting),
            )
            .await??;
            if queued.get().is_none() {
                msgbus::publish_quote(get_quotes_topic(btc.instrument_id), &btc);
            }
            let failed = timeout(
                Duration::from_secs(3),
                status.wait_for(|s| s.state == StrategyState::Faulted),
            )
            .await??;
            assert!(
                failed
                    .last_error
                    .as_deref()
                    .is_some_and(|s| s.contains("next callback failed")),
                "{failed:?}"
            );
            let cid = queued
                .get()
                .expect("successful first callback dispatched an opening");
            timeout(Duration::from_secs(2), async {
                while events.borrow().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            assert!(
                matches!(events.borrow().as_slice(), [OrderEventAny::Denied(e)] if e.client_order_id == cid),
                "{:?}",
                events.borrow()
            );
            assert_eq!(ctx.risk_gate().status().open_orders_count, 0);
            Ok(())
        };
        tokio::task::LocalSet::new().block_on(&rt, async {
            let host = LiveNodeHost::build_paper(
                TraderId::from("PAPER-RUN-001"),
                Venue::from("HYPERLIQUID"),
                Money::from("100000 USDC"),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            host.run_hosted(exercise).await.unwrap();
        });
    }

    #[test]
    fn risk_queue_opening_is_denied_after_callback_fault_and_run_teardown() {
        exercise_risk_queue(true);
    }

    #[test]
    fn risk_queue_healthy_strategy_still_fills() {
        exercise_risk_queue(false);
    }

    fn exercise_risk_queue(fault: bool) {
        use crate::{local::new_shared_live_state, strategies::VeloStrategySupervisor};
        use nautilus_common::{
            messages::execution::TradingCommand,
            msgbus::{self, MessagingSwitchboard, switchboard::get_quotes_topic},
            runner::{get_trading_cmd_sender, replace_exec_cmd_sender},
        };
        use nautilus_live::runner::AsyncTradingCommandSender;
        use nautilus_model::{
            enums::OrderStatus, events::OrderEventAny, identifiers::TraderId, types::Money,
        };
        use std::{cell::RefCell, rc::Rc, time::Duration};
        use tokio::time::timeout;
        use velo_command::{command::StratCmd, protocol::Environment, strategy::StrategyState};
        use velod::live_host::{LIVE_NODE_TEST_LOCK, LiveNodeHost};

        let _lock = LIVE_NODE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("strategies")).unwrap();
        velo_command::test_project::write_test_strategy_project(
            dir.path().join("strategies/deferred"),
            r#"
            let sent = false;
            export default {
                on_quote(ctx) {
                    if (sent) return;
                    sent = true;
                    ctx.trade.market({ side: "BUY", amount: "0.01" });
                    ctx.trade.cancel({ order_id: "MISSING" });
                },
                on_order_event(ctx, ev) {
                    if (FAIL && ev.type === "OrderDenied") throw Error("fault after local denial");
                }
            };
        "#
            .replace("FAIL", if fault { "true" } else { "false" }),
        )
        .unwrap();

        let exercise = |ctx: velod::live_host::LiveNodeContext| async move {
            let limit = Duration::from_secs(5);
            ctx.wait_until_running(limit).await?;
            let supervisor = VeloStrategySupervisor::new(SupervisorBackend::Live {
                environment: Environment::Paper,
                state: new_shared_live_state(ctx.clone(), true, None),
            });
            let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let quote = timeout(limit, async {
                loop {
                    if let Some(q) = ctx.node.cache.borrow().quote(&btc).copied() {
                        break q;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            // Keep Nautilus's real deferred sender and dispatch context. Only the
            // timing of the runner's first receive is controlled by the fixture.
            let original = get_trading_cmd_sender();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            replace_exec_cmd_sender(Arc::new(AsyncTradingCommandSender::new(tx)));
            let events = Rc::new(RefCell::new(Vec::new()));
            let observed = events.clone();
            msgbus::subscribe_order_events(
                "events.order.*".into(),
                msgbus::TypedHandler::from(move |ev: &OrderEventAny| {
                    observed.borrow_mut().push(ev.clone())
                }),
                None,
            );
            supervisor
                .handle(
                    &StratCmd::Start {
                        artifact: None,
                        expected_ipc_schema_version: Some(1),
                        expected_engine_parity_version: Some(1),
                        expected_sdk_sha256: Some(velo_command::sdk_assets::SDK_SHA256.clone()),
                        decision_log: Default::default(),
                        decision_sample: 1,
                        log_level: Default::default(),
                        prebuilt: false,
                        bundle: Some(Box::new(velo_command::test_project::bundle(
                            dir.path().join("strategies").join("deferred"),
                        ))),
                        name: "deferred".into(),
                        symbol: Some("BTC".into()),
                        bind: vec![],
                        candle: None,
                        bar_source: None,
                        params: vec![],
                    },
                    None,
                    false,
                )
                .await
                .unwrap();
            let mut status = supervisor.runs.borrow().entries[0].status.clone();
            timeout(
                limit,
                status.wait_for(|s| s.state != StrategyState::Starting),
            )
            .await??;
            msgbus::publish_quote(get_quotes_topic(btc), &quote);
            let held = timeout(limit, rx.recv())
                .await?
                .expect("a real risk command");
            replace_exec_cmd_sender(original);
            let (cid, sid) = {
                let events = events.borrow();
                let [OrderEventAny::Initialized(order)] = events.as_slice() else {
                    panic!("expected only Initialized: {events:?}")
                };
                (order.client_order_id, order.strategy_id)
            };
            assert_eq!(
                sid.as_str(),
                format!("VELO-STRAT-{}", status.borrow().run_id)
            );
            if fault {
                // finish_run publishes Faulted only after the live loop returned
                // and dropped AsyncHost, including its PaperRun registration.
                let failed = timeout(
                    limit,
                    status.wait_for(|s| s.state == StrategyState::Faulted),
                )
                .await??;
                let reason = failed.last_error.as_deref().unwrap();
                assert!(
                    reason.contains("fault after local denial")
                        && reason.contains("1 order(s) awaiting terminal confirmation"),
                    "{reason}"
                );
            } else {
                assert_eq!(status.borrow().state, StrategyState::Running);
            }
            {
                let cache = ctx.node.cache.borrow();
                let order = cache.order_ref(&cid).unwrap();
                assert_eq!(order.status(), OrderStatus::Initialized);
                assert!(!cache.is_order_dispatched(&cid));
                assert!(order.venue_order_id().is_none());
            }
            let risk = ctx.risk_gate();
            assert!(!risk.is_paused());
            assert_eq!(risk.status().open_orders_count, 1);
            assert!(risk.status().total_open_notional > rust_decimal::Decimal::ZERO);
            let mut first = true;
            held.dispatch_trading(|msg| {
                if first {
                    first = false;
                    assert_eq!(msg.endpoint(), MessagingSwitchboard::risk_engine_execute());
                    assert!(matches!(msg.command(), TradingCommand::SubmitOrder(c)
                        if c.client_order_id == cid && c.strategy_id == sid));
                }
            });
            assert!(!first);
            timeout(limit, async {
                while !ctx.node.cache.borrow().order_ref(&cid).unwrap().is_closed() {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            let events = events.borrow();
            let cache = ctx.node.cache.borrow();
            let order = cache.order_ref(&cid).unwrap();
            if fault {
                assert_eq!(order.status(), OrderStatus::Denied, "{events:?}");
                assert!(
                    matches!(events.as_slice(), [OrderEventAny::Initialized(_), OrderEventAny::Denied(e)]
                        if e.client_order_id == cid && e.strategy_id == sid
                            && e.reason.as_str().contains("Paper"))
                );
                assert!(order.filled_qty().is_zero());
                assert_eq!(cache.positions_open_count(None, None, None, None, None), 0);
                assert_eq!(
                    ctx.cancel_strategy_orders_on_fault(sid, status.borrow().run_epoch),
                    0
                );
            } else {
                assert_eq!(order.status(), OrderStatus::Filled);
                assert!(
                    events
                        .iter()
                        .any(|e| matches!(e, OrderEventAny::Submitted(_)))
                );
                assert_eq!(cache.positions_open_count(None, None, None, None, None), 1);
            }
            assert_eq!(risk.status().open_orders_count, 0);
            assert_eq!(
                risk.status().total_open_notional,
                rust_decimal::Decimal::ZERO
            );
            Ok(())
        };
        tokio::task::LocalSet::new().block_on(&rt, async {
            let host = LiveNodeHost::build_paper(
                TraderId::from("PAPER-RISK-001"),
                Venue::from("HYPERLIQUID"),
                Money::from("100000 USDC"),
                true,
                None,
                None,
                None,
            )
            .unwrap();
            host.run_hosted(exercise).await.unwrap();
        });
    }

    #[test]
    fn cold_orders_bound_real_cache_candidates_history_and_sparse_buckets() {
        use nautilus_common::cache::Cache;
        use nautilus_core::{UUID4, UnixNanos};
        use nautilus_model::{
            enums::{OrderSide, TimeInForce},
            events::{OrderAccepted, OrderCanceled, OrderEventAny, OrderSubmitted, OrderUpdated},
            identifiers::{ClientOrderId, TraderId, VenueOrderId},
            orders::{LimitOrder, OrderAny},
            types::{Price, Quantity},
        };
        let mut cache = Cache::default();
        let trader = TraderId::from("TEST-001");
        let sid = StrategyId::from("QUERY-001");
        let account = AccountId::from("HYPERLIQUID-001");
        let other = AccountId::from("HYPERLIQUID-002");
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let price = Price::from("50000.0");
        let qty = Quantity::from("0.01");
        let ts = UnixNanos::from(42_000_000u64);
        let key = |n: usize| ClientOrderId::from(format!("Q-{n}").as_str());
        let vid = |n: usize| VenueOrderId::from(format!("V-{n}").as_str());
        let add = |cache: &mut Cache, n| {
            let cid = key(n);
            let order = OrderAny::Limit(LimitOrder::new(
                trader,
                sid,
                id,
                cid,
                OrderSide::Buy,
                qty,
                price,
                TimeInForce::Gtc,
                None,
                false,
                false,
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                UUID4::new(),
                ts,
            ));
            cache.add_order(order, None, None, false).unwrap();
            for event in [
                OrderEventAny::Submitted(OrderSubmitted::new(
                    trader,
                    sid,
                    id,
                    cid,
                    account,
                    UUID4::new(),
                    ts,
                    ts,
                )),
                OrderEventAny::Accepted(OrderAccepted::new(
                    trader,
                    sid,
                    id,
                    cid,
                    vid(n),
                    account,
                    UUID4::new(),
                    ts,
                    ts,
                    false,
                )),
            ] {
                cache.update_order(&event).unwrap();
            }
        };
        let cancel = |cache: &mut Cache, n| {
            cache
                .update_order(&OrderEventAny::Canceled(OrderCanceled::new(
                    trader,
                    sid,
                    id,
                    key(n),
                    UUID4::new(),
                    ts,
                    ts,
                    false,
                    Some(vid(n)),
                    Some(account),
                    None,
                )))
                .unwrap();
        };
        let query = |cache: &Cache, acct| cached_open_orders(cache, acct, id.venue, Some(id));
        add(&mut cache, 0);
        let mut long = cache.order_ref(&key(0)).unwrap().cloned();
        for n in 1..=10_000u64 {
            let now = UnixNanos::from((42 + n) * 1_000_000 + 999_999);
            long.apply(OrderEventAny::Updated(OrderUpdated::new(
                trader,
                sid,
                id,
                key(0),
                qty,
                UUID4::new(),
                now,
                now,
                false,
                Some(vid(0)),
                Some(account),
                Some(price),
                None,
                None,
                false,
            )))
            .unwrap();
        }
        cache.replace_order(&long).unwrap();
        let projected = query(&cache, account).unwrap();
        assert_eq!(projected.as_array().unwrap().len(), 1);
        let row = &projected[0];
        assert_eq!(row["ts_accepted_ms"], 42);
        assert_eq!(row["ts_last_ms"], 10042);
        assert_eq!(row["status"], "accepted");
        for private in [
            "ts_accepted",
            "ts_last",
            "report_id",
            "ts_init",
            "order_status",
        ] {
            assert!(row.get(private).is_none(), "{row}");
        }
        for n in 1..MAX_SCANNED_ORDERS {
            add(&mut cache, n);
        }
        assert_eq!(query(&cache, other).unwrap(), serde_json::json!([]));
        add(&mut cache, MAX_SCANNED_ORDERS);
        assert!(query(&cache, other).unwrap_err().message.contains("4096"));
        cancel(&mut cache, MAX_SCANNED_ORDERS);
        assert_eq!(query(&cache, other).unwrap(), serde_json::json!([]));
        for n in 1..MAX_SCANNED_ORDERS {
            cancel(&mut cache, n);
        }
        assert!(
            query(&cache, account)
                .unwrap_err()
                .message
                .contains("sparse")
        );
        cancel(&mut cache, 0);
        assert_eq!(query(&cache, account).unwrap(), serde_json::json!([]));
    }

    #[test]
    fn open_order_limit_stops_before_projecting_the_extra_row() {
        let project = |i| {
            assert!(i < MAX_OPEN_ORDERS);
            Ok(Value::from(i))
        };
        let ok = bounded_orders(0..MAX_OPEN_ORDERS, project).unwrap();
        assert_eq!(ok.as_array().unwrap().len(), MAX_OPEN_ORDERS);
        let err = bounded_orders(0.., project).unwrap_err();
        assert_eq!(err.code, "strategy_query_limit");
        assert!(err.message.contains("256 order"));
    }

    #[test]
    fn open_order_byte_limit_includes_array_framing_and_escaping() {
        // ["...", "x"] without spaces takes eight bytes plus the first value.
        let row = "x".repeat(MAX_ORDER_BYTES - 8);
        let ok = bounded_orders([&row[..], "x"], |s| Ok(Value::from(s))).unwrap();
        assert_eq!(serde_json::to_vec(&ok).unwrap().len(), MAX_ORDER_BYTES);
        let err = bounded_orders([&row[..], "\n", "unreachable"], |s| {
            assert_ne!(s, "unreachable");
            Ok(Value::from(s))
        })
        .unwrap_err();
        assert_eq!(err.code, "strategy_query_limit");
        assert!(err.message.contains("KiB"));
    }

    #[test]
    fn single_market_reconnect_fences_openings_from_start_and_market_callbacks() {
        let gate = OrderGate::new(velo_venues::OrderDenial::Disconnected);
        let instrument_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let order = |reduce_only| StrategyTrade::Market {
            instrument_id,
            side: nautilus_model::enums::OrderSide::Buy,
            amount: "0.01".into(),
            slippage_bps: None,
            sl: None,
            tp: None,
            reduce_only,
            ttl_ms: None,
            client_order_id: None,
        };
        let startup = gate.state();
        gate.open(startup.generation);
        assert!(!allows_action(&order(false), startup, &gate));
        let quote = gate.state();
        assert!(allows_action(&order(false), quote, &gate));
        gate.close();
        assert!(!allows_action(&order(false), quote, &gate));
        assert!(allows_action(&order(true), quote, &gate));
        assert!(allows_action(
            &StrategyTrade::CancelAllOwned {},
            quote,
            &gate
        ));
        gate.open(gate.state().generation);
        assert!(!allows_action(&order(false), quote, &gate));
        assert!(allows_action(&order(false), gate.state(), &gate));
    }
}
