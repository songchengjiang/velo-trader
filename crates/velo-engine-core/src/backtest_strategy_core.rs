//! Transport-agnostic backtest/replay strategy order state machine, query evaluation,
//! and status log buffering shared across `velod` (`replay`) and `velo-runner` (`backtest`).

use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
};

use nautilus_common::cache::Cache;
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::Account,
    enums::{ContingencyType, OrderSide, OrderStatus, PositionSide, TimeInForce},
    events::{AccountState, OrderEventAny},
    identifiers::{AccountId, ClientOrderId, StrategyId, TraderId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::Money,
};
use serde_json::{Value, json};
use tokio::sync::watch;
use velo_command::{
    protocol::{
        AttachedProtectionState, CommandError, ExchangeResult, InstrumentInfo, InstrumentPage,
        LimitResult, MarketEstimate, MarketProduct, OrderBatchItem, OrderBatchOutcome,
        OrderBatchResult, PendingOrders, RecoveryState, RecoveryStatus, RiskStatus,
        ScaleOrderOutcome,
    },
    strategy::{
        StrategyExecutionEvent, StrategyQuery, StrategyStatus, StrategyTrade, StrategyTradeResult,
    },
};

use crate::{
    backtest_host::{SharedReplaySmartOrders, validate_historical_instrument},
    bridge::{
        BacktestActionReceipt, BacktestCommandRejection, BacktestSmartOrderOutcome,
        BufferedStrategyCommand,
    },
    order_planner::{OrderPlanner, PlanContext, PlannedStrategyTrade, PlannedSubmission},
};

/// Maximum number of settled historical trade outcomes retained for `after` dependency checks.
pub const MAX_BACKTEST_SETTLED_TRADE_HISTORY: usize = 4_096;

/// Maximum number of recent log lines retained per strategy run.
pub const MAX_LOGS: usize = 16;

/// Maximum length in Unicode scalar values for sanitized log/error messages.
pub const MAX_MESSAGE_CHARS: usize = 256;

/// Sanitizes a log or error message by stripping control characters and bounding its length.
#[must_use]
pub fn bounded_message(message: &str) -> String {
    message
        .chars()
        .filter(|ch| !ch.is_control())
        .take(MAX_MESSAGE_CHARS)
        .collect()
}

/// Appends new log entries into a bounded ring buffer of size [`MAX_LOGS`].
pub fn push_recent_logs(recent: &mut VecDeque<String>, logs: impl IntoIterator<Item = String>) {
    for message in logs {
        if recent.len() == MAX_LOGS {
            recent.pop_front();
        }
        recent.push_back(bounded_message(&message));
    }
}

/// Publishes new logs and applies a status mutation onto a [`StrategyStatus`] watch channel.
pub fn publish_strategy_status(
    status: &watch::Sender<StrategyStatus>,
    recent: &mut VecDeque<String>,
    logs: Vec<String>,
    update: impl FnOnce(&mut StrategyStatus),
) {
    push_recent_logs(recent, logs);
    status.send_modify(|current| {
        current.recent_logs = recent.iter().cloned().collect();
        update(current);
    });
}

/// Bounded FIFO map of settled historical trade outcomes that never evicts entries still
/// referenced by active `after` dependencies.
#[derive(Debug)]
pub struct BoundedTradeOutcomeHistory {
    outcomes: HashMap<u32, bool>,
    order: VecDeque<u32>,
    max_entries: usize,
}

impl BoundedTradeOutcomeHistory {
    #[must_use]
    pub fn new(max_entries: usize) -> Self {
        Self {
            outcomes: HashMap::new(),
            order: VecDeque::new(),
            max_entries: max_entries.max(1),
        }
    }

    pub fn insert(&mut self, id: u32, ok: bool, pinned: &HashSet<u32>) {
        if self.outcomes.insert(id, ok).is_none() {
            self.order.push_back(id);
        }
        let mut attempts = 0;
        let max_attempts = self.order.len();
        while self.outcomes.len() > self.max_entries && attempts < max_attempts {
            attempts += 1;
            let Some(candidate) = self.order.pop_front() else {
                break;
            };
            if pinned.contains(&candidate) {
                self.order.push_back(candidate);
            } else {
                self.outcomes.remove(&candidate);
            }
        }
    }

    #[must_use]
    pub fn get(&self, id: u32) -> Option<bool> {
        self.outcomes.get(&id).copied()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.outcomes.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.outcomes.is_empty()
    }
}

/// Observed outcome of a single planned order leg during backtest/replay execution.
#[derive(Clone, Debug)]
pub enum BacktestLegOutcome {
    Accepted,
    Filled,
    Canceled,
    Denied(String),
    Rejected(String),
}

/// An in-flight historical strategy trade awaiting risk admission and simulated venue outcomes.
#[derive(Debug)]
pub struct InFlightBacktestTrade {
    pub id: u32,
    pub is_batch: bool,
    pub tracked_orders: Vec<OrderAny>,
    pub outcomes: HashMap<ClientOrderId, BacktestLegOutcome>,
    pub preflight_rejection: Option<CommandError>,
}

/// Transport-neutral output produced by delivering a callback or trade receipt to a TS runtime.
#[derive(Debug, Default)]
pub struct BacktestCallbackOutcome {
    pub logs: Vec<String>,
    pub queued_trades: Vec<(u32, Option<u32>, StrategyTrade)>,
}

/// Canonical host-side error returned when a peer without smart-order permission
/// attempts any smart-order trade (`Chase`, `Swarm`, `LocalTwap`, `CancelAlgo`) or `Algos` query.
#[must_use]
pub fn smart_orders_disabled_error() -> CommandError {
    CommandError::new(
        "unsupported_capability",
        "Smart orders are disabled by host policy",
    )
}

/// Transport-agnostic backtest/replay strategy state machine shared by subprocess (`velod`
/// `replay`) and in-process (`velo-runner` `backtest`) step handlers.
#[derive(Debug)]
pub struct BacktestStrategyCore {
    strategy_id: StrategyId,
    instrument: InstrumentAny,
    smart_orders_allowed: bool,
    recent_logs: VecDeque<String>,
    settled_trade_ok: BoundedTradeOutcomeHistory,
    queued_trades: VecDeque<(u32, Option<u32>, StrategyTrade)>,
    in_flight_trades: Vec<InFlightBacktestTrade>,
    pending_actions: Vec<(u32, BacktestActionReceipt)>,
    in_flight_smart_trades: HashSet<u32>,
    settled_smart_outcomes: VecDeque<BacktestSmartOrderOutcome>,
    pending_startup_commands: Vec<BufferedStrategyCommand>,
}

impl BacktestStrategyCore {
    #[must_use]
    pub fn new(strategy_id: StrategyId, instrument: InstrumentAny) -> Self {
        Self {
            strategy_id,
            instrument,
            smart_orders_allowed: true,
            recent_logs: VecDeque::new(),
            settled_trade_ok: BoundedTradeOutcomeHistory::new(MAX_BACKTEST_SETTLED_TRADE_HISTORY),
            queued_trades: VecDeque::new(),
            in_flight_trades: Vec::new(),
            pending_actions: Vec::new(),
            in_flight_smart_trades: HashSet::new(),
            settled_smart_outcomes: VecDeque::new(),
            pending_startup_commands: Vec::new(),
        }
    }

    /// Configures whether the host allows the `smart_orders` capability.
    #[must_use]
    pub const fn with_smart_orders_allowed(mut self, allowed: bool) -> Self {
        self.smart_orders_allowed = allowed;
        self
    }

    /// Returns whether the host allows the `smart_orders` capability.
    #[must_use]
    pub const fn smart_orders_allowed(&self) -> bool {
        self.smart_orders_allowed
    }

    fn check_trade_capability(&self, trade: &StrategyTrade) -> Result<(), CommandError> {
        trade.check_target(self.instrument.id())?;
        if !self.smart_orders_allowed && trade.is_smart_order() {
            Err(smart_orders_disabled_error())
        } else {
            Ok(())
        }
    }

    #[must_use]
    pub const fn strategy_id(&self) -> StrategyId {
        self.strategy_id
    }

    #[must_use]
    pub const fn instrument(&self) -> &InstrumentAny {
        &self.instrument
    }

    /// Appends logs into the internal bounded log buffer.
    pub fn push_logs(&mut self, logs: impl IntoIterator<Item = String>) {
        push_recent_logs(&mut self.recent_logs, logs);
    }

    /// Returns a snapshot of buffered recent logs.
    #[must_use]
    pub fn recent_logs(&self) -> Vec<String> {
        self.recent_logs.iter().cloned().collect()
    }

    /// Appends logs and publishes an updated [`StrategyStatus`] on `status_tx`.
    pub fn publish_status(
        &mut self,
        status_tx: &watch::Sender<StrategyStatus>,
        logs: Vec<String>,
        update: impl FnOnce(&mut StrategyStatus),
    ) {
        publish_strategy_status(status_tx, &mut self.recent_logs, logs, update);
    }

    pub fn set_startup_commands(&mut self, commands: Vec<BufferedStrategyCommand>) {
        self.pending_startup_commands = commands;
    }

    pub fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        std::mem::take(&mut self.pending_startup_commands)
    }

    pub fn clear_startup_commands(&mut self) {
        self.pending_startup_commands.clear();
    }

    pub fn queue_trade(&mut self, id: u32, after: Option<u32>, trade: StrategyTrade) {
        self.queued_trades.push_back((id, after, trade));
    }

    pub fn extend_queued_trades(
        &mut self,
        trades: impl IntoIterator<Item = (u32, Option<u32>, StrategyTrade)>,
    ) {
        self.queued_trades.extend(trades);
    }

    fn pinned_dependencies(&self) -> HashSet<u32> {
        self.queued_trades
            .iter()
            .filter_map(|(_, after, _)| *after)
            .collect()
    }

    fn record_settled(&mut self, id: u32, ok: bool) {
        let pinned = self.pinned_dependencies();
        self.settled_trade_ok.insert(id, ok, &pinned);
    }

    fn is_trade_pending(&self, id: u32) -> bool {
        self.in_flight_trades.iter().any(|t| t.id == id)
            || self
                .pending_actions
                .iter()
                .any(|(pending, _)| *pending == id)
            || self.in_flight_smart_trades.contains(&id)
            || self.queued_trades.iter().any(|(qid, _, _)| *qid == id)
    }

    /// Records settled outcomes of buffered historical smart-order trades (`Chase`, `Swarm`,
    /// `LocalTwap`, `CancelAlgo`) executed during Phase A.
    pub fn observe_smart_order_outcomes(&mut self, outcomes: &[BacktestSmartOrderOutcome]) {
        self.settled_smart_outcomes.extend(outcomes.iter().cloned());
    }

    /// Records pre-submission command rejections and simulated execution events against tracked
    /// in-flight trades.
    pub fn observe_outcomes(
        &mut self,
        rejected_commands: &[BacktestCommandRejection],
        execution_events: &[StrategyExecutionEvent],
    ) {
        for rej in rejected_commands {
            for trade in &mut self.in_flight_trades {
                if trade.preflight_rejection.is_none()
                    && trade
                        .tracked_orders
                        .iter()
                        .any(|o| rej.client_order_ids.contains(&o.client_order_id()))
                {
                    trade.preflight_rejection = Some(rej.error.clone());
                }
            }
        }

        for ev in execution_events {
            let (cid, outcome) = match ev {
                StrategyExecutionEvent::OrderAccepted(e) => {
                    (e.client_order_id, BacktestLegOutcome::Accepted)
                }
                StrategyExecutionEvent::OrderFilled(e) => {
                    (e.client_order_id, BacktestLegOutcome::Filled)
                }
                StrategyExecutionEvent::OrderCanceled(e) => {
                    (e.client_order_id, BacktestLegOutcome::Canceled)
                }
                StrategyExecutionEvent::OrderDenied(e) => (
                    e.client_order_id,
                    BacktestLegOutcome::Denied(e.reason.to_string()),
                ),
                StrategyExecutionEvent::OrderRejected(e) => (
                    e.client_order_id,
                    BacktestLegOutcome::Rejected(e.reason.to_string()),
                ),
                _ => continue,
            };
            for trade in &mut self.in_flight_trades {
                if trade
                    .tracked_orders
                    .iter()
                    .any(|o| o.client_order_id() == cid)
                {
                    match (trade.outcomes.get(&cid), &outcome) {
                        (None, _)
                        | (
                            Some(BacktestLegOutcome::Accepted),
                            BacktestLegOutcome::Filled | BacktestLegOutcome::Canceled,
                        )
                        | (Some(BacktestLegOutcome::Filled), BacktestLegOutcome::Canceled) => {
                            trade.outcomes.insert(cid, outcome.clone());
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    /// Settles every in-flight trade whose tracked legs have reached a reportable state, delivers
    /// their [`StrategyTradeResult`] via `deliver_trade_result`, and then drains newly unblocked
    /// queued trades.
    ///
    /// # Errors
    ///
    /// Propagates any transport or serialization error returned by `deliver_trade_result` or
    /// receipt construction.
    pub fn settle_completed_in_flight<F>(
        &mut self,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        deliver_trade_result: &mut F,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)>
    where
        F: FnMut(u32, StrategyTradeResult) -> io::Result<BacktestCallbackOutcome>,
    {
        let mut completed = Vec::new();
        let mut remaining = Vec::with_capacity(self.in_flight_trades.len());
        for trade in self.in_flight_trades.drain(..) {
            let done = trade.preflight_rejection.is_some()
                || trade.tracked_orders.iter().all(|o| {
                    let cid = o.client_order_id();
                    let is_immediate_tif =
                        matches!(o.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok);
                    match trade.outcomes.get(&cid) {
                        None => false,
                        Some(BacktestLegOutcome::Accepted) if is_immediate_tif => cache
                            .and_then(|c| c.order(&cid))
                            .is_some_and(|o| o.is_closed()),
                        Some(BacktestLegOutcome::Filled) if is_immediate_tif => cache
                            .and_then(|c| c.order(&cid))
                            .is_none_or(|o| o.is_closed()),
                        Some(_) => true,
                    }
                });
            if done {
                completed.push(trade);
            } else {
                remaining.push(trade);
            }
        }
        self.in_flight_trades = remaining;

        let mut logs = Vec::new();
        // An action is successful only after the bridge rechecks ownership
        // (including epochs) and dispatches it. Keep dependents pinned until then.
        let dispatched: Vec<_> = self
            .pending_actions
            .extract_if(.., |(_, receipt)| receipt.get().is_some())
            .collect();
        for (id, receipt) in dispatched {
            let status = receipt.get().expect("selected completed action");
            self.record_settled(id, status.is_ok());
            let result = match status {
                Ok(()) => StrategyTradeResult::Ok {
                    data: json!({"simulated":true}),
                    dependency_succeeded: true,
                },
                Err(error) => StrategyTradeResult::Error {
                    error: error.clone(),
                },
            };
            let outcome = deliver_trade_result(id, result)?;
            self.queued_trades.extend(outcome.queued_trades);
            logs.extend(outcome.logs);
        }
        while let Some(smart_outcome) = self.settled_smart_outcomes.pop_front() {
            self.in_flight_smart_trades.remove(&smart_outcome.trade_id);
            let (trade_result, ok) = match smart_outcome.result {
                Ok(summary) => {
                    #[derive(serde::Serialize)]
                    struct TradeResultPayload {
                        simulated: bool,
                        exchange: Option<ExchangeResult>,
                        limit: Option<LimitResult>,
                        market_estimate: Option<MarketEstimate>,
                    }
                    let exchange = ExchangeResult::SmartOrder(summary);
                    let dep_ok = confirmed_trade(&exchange);
                    let mut data = serde_json::to_value(TradeResultPayload {
                        simulated: true,
                        exchange: Some(exchange),
                        limit: None,
                        market_estimate: None,
                    })
                    .map_err(io::Error::other)?;
                    normalize_strategy_data(&mut data, None);
                    (
                        StrategyTradeResult::Ok {
                            data,
                            dependency_succeeded: dep_ok,
                        },
                        dep_ok,
                    )
                }
                Err(error) => (StrategyTradeResult::Error { error }, false),
            };
            self.record_settled(smart_outcome.trade_id, ok);
            let outcome = deliver_trade_result(smart_outcome.trade_id, trade_result)?;
            self.queued_trades.extend(outcome.queued_trades);
            logs.extend(outcome.logs);
        }
        for trade in completed {
            let (trade_result, ok) =
                build_settled_backtest_trade_result(&self.instrument, &trade, cache)?;
            self.record_settled(trade.id, ok);
            let outcome = deliver_trade_result(trade.id, trade_result)?;
            self.queued_trades.extend(outcome.queued_trades);
            logs.extend(outcome.logs);
        }

        let (drain_logs, commands) =
            self.drain_queued_trades(cache, ts_event_ns, deliver_trade_result)?;
        logs.extend(drain_logs);
        Ok((logs, commands))
    }

    /// Plans and dispatches every queued trade whose `after` dependency is no longer pending,
    /// delivering immediate receipts for failed dependencies, planning errors, or non-order
    /// actions via `deliver_trade_result`.
    ///
    /// # Errors
    ///
    /// Propagates any transport error returned by `deliver_trade_result`.
    pub fn drain_queued_trades<F>(
        &mut self,
        cache: Option<&Cache>,
        ts_event_ns: u64,
        deliver_trade_result: &mut F,
    ) -> io::Result<(Vec<String>, Vec<BufferedStrategyCommand>)>
    where
        F: FnMut(u32, StrategyTradeResult) -> io::Result<BacktestCallbackOutcome>,
    {
        let mut logs = Vec::new();
        let mut commands = Vec::new();

        while let Some(ready_idx) = self.queued_trades.iter().position(|(_, after, trade)| {
            (!self.smart_orders_allowed && trade.is_smart_order())
                || after.is_none_or(|dep| !self.is_trade_pending(dep))
        }) {
            let (id, after, trade) = self
                .queued_trades
                .remove(ready_idx)
                .expect("ready_idx must be in bounds");

            if let Err(error) = self.check_trade_capability(&trade) {
                self.record_settled(id, false);
                let outcome = deliver_trade_result(id, StrategyTradeResult::Error { error })?;
                self.queued_trades.extend(outcome.queued_trades);
                logs.extend(outcome.logs);
                continue;
            }

            let dep_failed = after.is_some_and(|dep| self.settled_trade_ok.get(dep) != Some(true));
            if dep_failed {
                self.record_settled(id, false);
                let outcome = deliver_trade_result(
                    id,
                    StrategyTradeResult::Error {
                        error: CommandError::new(
                            "trade_dependency_failed",
                            "Dependent trade was canceled because the prerequisite trade did not succeed",
                        ),
                    },
                )?;
                self.queued_trades.extend(outcome.queued_trades);
                logs.extend(outcome.logs);
                continue;
            }

            let is_batch = matches!(&trade, StrategyTrade::Batch { .. });
            match plan_backtest_trade_with_id(
                id,
                self.strategy_id,
                &self.instrument,
                trade,
                cache,
                ts_event_ns,
            ) {
                Ok(cmd) => {
                    if let BufferedStrategyCommand::CancelOrder { receipt, .. }
                    | BufferedStrategyCommand::ModifyOrder { receipt, .. } = &cmd
                    {
                        self.pending_actions.push((id, receipt.clone()));
                        commands.push(cmd);
                        continue;
                    }
                    let is_smart_trade = matches!(
                        &cmd,
                        BufferedStrategyCommand::SubmitSmartOrder { .. }
                            | BufferedStrategyCommand::CancelSmartOrder { .. }
                    );
                    let tracked_orders = match &cmd {
                        BufferedStrategyCommand::SubmitOrder { order, .. } => {
                            Some(vec![order.clone()])
                        }
                        BufferedStrategyCommand::SubmitOrderList { orders, .. } => {
                            if !is_batch
                                && orders.first().and_then(Order::contingency_type)
                                    == Some(ContingencyType::Oto)
                            {
                                Some(vec![orders[0].clone()])
                            } else {
                                Some(orders.clone())
                            }
                        }
                        _ => None,
                    };
                    commands.push(cmd);

                    if is_smart_trade {
                        self.in_flight_smart_trades.insert(id);
                    } else if let Some(tracked_orders) = tracked_orders {
                        // Defer Promise settlement and `after`-dependency resolution until real
                        // `RiskAdmissionGate` + `SimulatedExchange` outcomes arrive on the next frame.
                        self.in_flight_trades.push(InFlightBacktestTrade {
                            id,
                            is_batch,
                            tracked_orders,
                            outcomes: HashMap::new(),
                            preflight_rejection: None,
                        });
                    } else {
                        self.record_settled(id, true);
                        let outcome = deliver_trade_result(
                            id,
                            StrategyTradeResult::Ok {
                                data: json!({"simulated": true}),
                                dependency_succeeded: true,
                            },
                        )?;
                        self.queued_trades.extend(outcome.queued_trades);
                        logs.extend(outcome.logs);
                    }
                }
                Err(error) => {
                    self.record_settled(id, false);
                    let outcome = deliver_trade_result(id, StrategyTradeResult::Error { error })?;
                    self.queued_trades.extend(outcome.queued_trades);
                    logs.extend(outcome.logs);
                }
            }
        }

        Ok((logs, commands))
    }

    /// Explicitly fails any remaining unsubmitted in-flight or queued trades at historical run end
    /// (e.g. final-frame commands intentionally left in `next_frame_buffer` or `on_start` commands
    /// on a 0-frame run) so no Promise, `after` dependency, or pending-trade quota is left hanging.
    ///
    /// # Errors
    ///
    /// Propagates any transport error returned by `deliver_trade_result`.
    pub fn fail_unsettled_on_finish<F>(
        &mut self,
        deliver_trade_result: &mut F,
    ) -> io::Result<Vec<String>>
    where
        F: FnMut(u32, StrategyTradeResult) -> io::Result<BacktestCallbackOutcome>,
    {
        let mut logs = Vec::new();
        for _round in 0..64 {
            if self.in_flight_trades.is_empty()
                && self.pending_actions.is_empty()
                && self.in_flight_smart_trades.is_empty()
                && self.queued_trades.is_empty()
            {
                break;
            }
            let remaining_in_flight = std::mem::take(&mut self.in_flight_trades);
            for trade in remaining_in_flight {
                self.record_settled(trade.id, false);
                let result = if let Some(err) = trade.preflight_rejection {
                    StrategyTradeResult::Error { error: err }
                } else {
                    StrategyTradeResult::Error {
                        error: CommandError::new(
                            "backtest_ended_unsubmitted",
                            "Historical run ended before the buffered order could be submitted",
                        ),
                    }
                };
                let outcome = deliver_trade_result(trade.id, result)?;
                self.queued_trades.extend(outcome.queued_trades);
                logs.extend(outcome.logs);
            }
            for (id, _) in std::mem::take(&mut self.pending_actions) {
                self.record_settled(id, false);
                let outcome = deliver_trade_result(
                    id,
                    StrategyTradeResult::Error {
                        error: CommandError::new(
                            "backtest_ended_unsubmitted",
                            "Historical run ended before cancel or amend dispatch",
                        ),
                    },
                )?;
                self.queued_trades.extend(outcome.queued_trades);
                logs.extend(outcome.logs);
            }
            let mut remaining_smart: Vec<u32> = self.in_flight_smart_trades.drain().collect();
            remaining_smart.sort_unstable();
            for trade_id in remaining_smart {
                self.record_settled(trade_id, false);
                let outcome = deliver_trade_result(
                    trade_id,
                    StrategyTradeResult::Error {
                        error: CommandError::new(
                            "backtest_ended_unsubmitted",
                            "Historical run ended before the buffered smart order could be submitted",
                        ),
                    },
                )?;
                self.queued_trades.extend(outcome.queued_trades);
                logs.extend(outcome.logs);
            }
            while let Some((id, after, trade)) = self.queued_trades.pop_front() {
                self.record_settled(id, false);
                let err = if let Err(cap_err) = self.check_trade_capability(&trade) {
                    cap_err
                } else if after.is_some() {
                    CommandError::new(
                        "trade_dependency_failed",
                        "Dependent trade was canceled because the prerequisite trade did not succeed",
                    )
                } else {
                    CommandError::new(
                        "backtest_ended_unsubmitted",
                        "Historical run ended before the queued order could be submitted",
                    )
                };
                let outcome = deliver_trade_result(id, StrategyTradeResult::Error { error: err })?;
                self.queued_trades.extend(outcome.queued_trades);
                logs.extend(outcome.logs);
            }
        }
        Ok(logs)
    }
}

/// Plans a typed strategy trade request directly into a buffered Nautilus backtest command
/// without any DSL formatting or re-parsing.
///
/// # Errors
///
/// Returns a [`CommandError`] if the trade is unsupported in historical mode or if typed order
/// validation/planning fails.
pub fn plan_backtest_trade(
    strategy_id: StrategyId,
    instrument: &InstrumentAny,
    trade: StrategyTrade,
    cache: Option<&Cache>,
    ts_event_ns: u64,
) -> Result<BufferedStrategyCommand, CommandError> {
    plan_backtest_trade_with_id(0, strategy_id, instrument, trade, cache, ts_event_ns)
}

/// Plans a typed strategy trade request with its request `trade_id` directly into a buffered
/// Nautilus backtest command without any DSL formatting or re-parsing.
///
/// # Errors
///
/// Returns a [`CommandError`] if the trade is unsupported in historical mode or if typed order
/// validation/planning fails.
pub fn plan_backtest_trade_with_id(
    trade_id: u32,
    strategy_id: StrategyId,
    instrument: &InstrumentAny,
    trade: StrategyTrade,
    cache: Option<&Cache>,
    ts_event_ns: u64,
) -> Result<BufferedStrategyCommand, CommandError> {
    if matches!(
        trade,
        StrategyTrade::Twap { .. } | StrategyTrade::CancelTwap { .. }
    ) {
        return Err(CommandError::new(
            "unsupported_in_mode",
            "Native venue TWAP is only supported in live mode and is unavailable in backtest/replay",
        ));
    }

    // Only a quote already published to this callback can price a decision.
    let quote = cache
        .and_then(|c| c.quote(&instrument.id()).copied())
        .filter(|q| q.ts_init.as_u64() <= ts_event_ns);
    let (avail_balance, open_pos, position_id) = cache
        .map(|c| {
            let balance = c
                .account_for_venue(&instrument.id().venue)
                .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                .map(|m| m.as_decimal());
            let pos = c
                .positions_open(None, Some(&instrument.id()), Some(&strategy_id), None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero())
                .map(|p| {
                    let side = match p.side {
                        PositionSide::Short => OrderSide::Sell,
                        _ => OrderSide::Buy,
                    };
                    ((side, p.quantity.as_decimal().abs()), p.id)
                });
            match pos {
                Some((qty, pid)) => (balance, Some(qty), Some(pid)),
                None => (balance, None, None),
            }
        })
        .unwrap_or((None, None, None));

    let planned = OrderPlanner::plan_strategy_trade(
        &trade,
        &PlanContext {
            trader_id: TraderId::from("TRADER-BT"),
            strategy_id,
            instrument,
            quote,
            mark_price: None,
            available_quote_balance: avail_balance,
            open_position_qty: open_pos,
            ts_init: ts_event_ns.into(),
        },
    )?;

    if let Some(cache) = cache
        && let PlannedStrategyTrade::Cancel { client_order_id }
        | PlannedStrategyTrade::Amend {
            client_order_id, ..
        } = &planned
        && cache
            .order(client_order_id)
            .is_none_or(|o| o.instrument_id() != instrument.id() || o.strategy_id() != strategy_id)
    {
        return Err(CommandError::new(
            "order_not_owned",
            "Order outside the strategy binding",
        ));
    }
    match planned {
        PlannedStrategyTrade::Cancel { client_order_id } => {
            Ok(BufferedStrategyCommand::CancelOrder {
                receipt: Default::default(),
                instrument_id: instrument.id(),
                client_order_id,
            })
        }
        PlannedStrategyTrade::CancelAll => Ok(BufferedStrategyCommand::CancelAllOrders {
            instrument_id: instrument.id(),
        }),
        PlannedStrategyTrade::Amend {
            client_order_id,
            price,
            remaining_quantity,
        } => {
            let total_quantity = match remaining_quantity {
                Some(remaining) => {
                    if let Some(c) = cache {
                        let order = c.order(&client_order_id).ok_or_else(|| {
                            CommandError::new(
                                "order_not_found",
                                format!("Order {client_order_id} not found"),
                            )
                        })?;
                        Some(OrderPlanner::amendment_total_quantity(&order, remaining)?)
                    } else {
                        Some(remaining)
                    }
                }
                None => None,
            };
            Ok(BufferedStrategyCommand::ModifyOrder {
                receipt: Default::default(),
                instrument_id: instrument.id(),
                client_order_id,
                quantity: total_quantity,
                price,
                trigger_price: None,
            })
        }
        PlannedStrategyTrade::Submit(sub) => match *sub {
            PlannedSubmission::Single {
                order,
                params,
                risk,
            } => {
                let pos_id = order.is_reduce_only().then_some(position_id).flatten();
                Ok(BufferedStrategyCommand::SubmitOrder {
                    order,
                    position_id: pos_id,
                    params,
                    risk,
                })
            }
            PlannedSubmission::List {
                orders,
                params,
                risk,
            } => {
                let pos_id = if orders.iter().all(Order::is_reduce_only) {
                    position_id
                } else {
                    None
                };
                Ok(BufferedStrategyCommand::SubmitOrderList {
                    orders,
                    position_id: pos_id,
                    params,
                    risk,
                })
            }
        },
        PlannedStrategyTrade::NativeTwap { .. } | PlannedStrategyTrade::CancelNativeTwap { .. } => {
            Err(CommandError::new(
                "unsupported_in_mode",
                "Native venue TWAP is only supported in live mode and is unavailable in backtest/replay",
            ))
        }
        PlannedStrategyTrade::SmartOrder(plan) => {
            Ok(BufferedStrategyCommand::SubmitSmartOrder { trade_id, plan })
        }
        PlannedStrategyTrade::CancelSmartOrder { parent_id } => {
            Ok(BufferedStrategyCommand::CancelSmartOrder {
                trade_id,
                parent_id,
            })
        }
    }
}

/// Evaluates a synchronous `ctx.query.*` call against the historical instrument and Nautilus
/// [`Cache`].
///
/// # Errors
///
/// Returns a [`CommandError`] if the queried instrument, time range, or query kind is unsupported.
pub fn answer_backtest_query(
    instrument: &InstrumentAny,
    query: StrategyQuery,
    cache: Option<&Cache>,
) -> Result<Value, CommandError> {
    answer_backtest_query_with_smart_orders(instrument, query, cache, None)
}

/// Evaluates a synchronous `ctx.query.*` call including strategy-scoped `Algos` queries against
/// the engine-thread [`SharedReplaySmartOrders`] registry.
///
/// # Errors
///
/// Returns a [`CommandError`] if the queried instrument, time range, or query kind is unsupported.
pub fn answer_backtest_query_with_smart_orders(
    instrument: &InstrumentAny,
    query: StrategyQuery,
    cache: Option<&Cache>,
    smart_orders: Option<(&SharedReplaySmartOrders, StrategyId, u64, u64)>,
) -> Result<Value, CommandError> {
    query.check_target(instrument.id())?;
    let selector = match &query {
        StrategyQuery::Balance { instrument }
        | StrategyQuery::Positions { instrument }
        | StrategyQuery::Orders { instrument }
        | StrategyQuery::Order { instrument, .. }
        | StrategyQuery::History { instrument }
        | StrategyQuery::Fills { instrument, .. }
        | StrategyQuery::Algos { instrument } => instrument.as_deref(),
        _ => None,
    };
    if let Some(selector) = selector {
        validate_historical_instrument(instrument, selector)?;
    }

    let mut data = match query {
        StrategyQuery::Instrument { .. } => serde_json::to_value(instrument_to_info(instrument)),
        StrategyQuery::Instruments { .. } => serde_json::to_value(InstrumentPage {
            page: 1,
            page_size: 50,
            total: 1,
            instruments: vec![instrument_to_info(instrument)],
        }),
        StrategyQuery::Quote { .. } => {
            let q = cache
                .and_then(|c| c.quote(&instrument.id()).copied())
                .ok_or_else(|| {
                    CommandError::new(
                        "market_data_unavailable",
                        "No historical quote available yet",
                    )
                })?;
            serde_json::to_value(q)
        }
        StrategyQuery::Balance { .. } => {
            let account = cache
                .and_then(|c| c.account_for_venue(&instrument.id().venue))
                .ok_or_else(|| {
                    CommandError::new(
                        "account_not_configured",
                        "Backtest account is not initialized yet",
                    )
                })?;
            let state = account.last_event().unwrap_or_else(|| {
                AccountState::new(
                    account.id(),
                    account.account_type(),
                    account.balances().values().copied().collect(),
                    vec![],
                    true,
                    nautilus_core::UUID4::new(),
                    0.into(),
                    0.into(),
                    account.base_currency(),
                )
            });
            serde_json::to_value(state)
        }
        StrategyQuery::Positions { .. } => {
            let positions: Vec<PositionStatusReport> = cache
                .map(|c| {
                    c.positions_open(None, Some(&instrument.id()), None, None, None)
                        .into_iter()
                        .map(|p| {
                            PositionStatusReport::new(
                                p.account_id,
                                p.instrument_id,
                                p.side,
                                p.quantity,
                                0.into(),
                                0.into(),
                                None,
                                Some(p.id),
                                Some(p.avg_px_open),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
            serde_json::to_value(positions)
        }
        StrategyQuery::Orders { .. } => {
            let account_id = cache
                .and_then(|c| c.account_for_venue(&instrument.id().venue).map(|a| a.id()))
                .unwrap_or_else(|| AccountId::from("SIM-001"));
            let orders: Vec<OrderStatusReport> = cache
                .map(|c| {
                    c.orders_open(None, Some(&instrument.id()), None, None, None)
                        .into_iter()
                        .filter_map(|o| order_to_status_report(&o, account_id))
                        .collect()
                })
                .unwrap_or_default();
            serde_json::to_value(orders)
        }
        StrategyQuery::Order { id, .. } => {
            let account_id = cache
                .and_then(|c| c.account_for_venue(&instrument.id().venue).map(|a| a.id()))
                .unwrap_or_else(|| AccountId::from("SIM-001"));
            let found = cache.and_then(|c| {
                let cid = ClientOrderId::from(id.as_str());
                if let Some(o) = c.order(&cid) {
                    return order_to_status_report(&o, account_id);
                }
                let vid = VenueOrderId::from(id.as_str());
                c.orders(None, None, None, None, None)
                    .into_iter()
                    .find(|o| o.venue_order_id() == Some(vid))
                    .and_then(|o| order_to_status_report(&o, account_id))
            });
            serde_json::to_value(found)
        }
        StrategyQuery::History { .. } => {
            let account_id = cache
                .and_then(|c| c.account_for_venue(&instrument.id().venue).map(|a| a.id()))
                .unwrap_or_else(|| AccountId::from("SIM-001"));
            let orders: Vec<OrderStatusReport> = cache
                .map(|c| {
                    c.orders(None, Some(&instrument.id()), None, None, None)
                        .into_iter()
                        .filter_map(|o| order_to_status_report(&o, account_id))
                        .collect()
                })
                .unwrap_or_default();
            serde_json::to_value(orders)
        }
        StrategyQuery::Fills { from_ms, to_ms, .. } => {
            validate_query_range(from_ms, to_ms)?;
            let mut fills = Vec::new();
            if let Some(c) = cache {
                for order in c.orders(None, Some(&instrument.id()), None, None, None) {
                    for event in order.events() {
                        if let OrderEventAny::Filled(f) = event {
                            let ms = f.ts_event.as_millis();
                            if from_ms.is_some_and(|s| ms < s) || to_ms.is_some_and(|e| ms > e) {
                                continue;
                            }
                            let comm = f.commission.unwrap_or_else(|| Money::new(0.0, f.currency));
                            fills.push(FillReport::new(
                                f.account_id,
                                f.instrument_id,
                                f.venue_order_id,
                                f.trade_id,
                                f.order_side,
                                f.last_qty,
                                f.last_px,
                                comm,
                                f.liquidity_side,
                                Some(f.client_order_id),
                                None,
                                f.ts_event,
                                f.ts_init,
                                None,
                            ));
                        }
                    }
                }
            }
            serde_json::to_value(fills)
        }
        StrategyQuery::Status => serde_json::to_value(RecoveryStatus {
            state: RecoveryState::Ready,
            pending_count: 0,
            native_unconfirmed_count: 0,
            orphan_open_order_count: 0,
            account_configured: true,
            execution_connected: true,
            last_error: None,
            db: None,
            nuke_task: None,
        }),
        StrategyQuery::Pending => serde_json::to_value(PendingOrders {
            total: 0,
            orders: vec![],
        }),
        StrategyQuery::Risk => serde_json::to_value(RiskStatus {
            paused: false,
            max_order_notional: None,
            max_market_exposure: None,
            max_account_exposure: None,
            max_adverse_price_bps: Some(velo_command::protocol::DEFAULT_MAX_ADVERSE_PRICE_BPS),
            max_spread_bps: Some(velo_command::protocol::DEFAULT_MAX_SPREAD_BPS),
        }),
        StrategyQuery::Algos { .. } => {
            let items = match smart_orders {
                Some((so, strategy_id, owner_epoch, run_epoch)) => {
                    so.borrow().query_strategy_parents(
                        strategy_id,
                        owner_epoch,
                        run_epoch,
                        Some(&instrument.id().to_string()),
                    )
                }
                None => Vec::new(),
            };
            serde_json::to_value(items)
        }
        _ => {
            return Err(CommandError::new(
                "unsupported_query",
                "Query is unavailable during historical backtest/replay",
            ));
        }
    }
    .map_err(|e| CommandError::new("strategy_query_serialization_failed", e.to_string()))?;

    normalize_strategy_data(&mut data, None);
    Ok(data)
}

/// Builds the [`StrategyTradeResult`] and `dependency_succeeded` flag for a completed historical
/// trade.
///
/// # Errors
///
/// Returns an [`io::Error`] if serializing a batch trade receipt fails.
pub fn build_settled_backtest_trade_result(
    instrument: &InstrumentAny,
    trade: &InFlightBacktestTrade,
    cache: Option<&Cache>,
) -> io::Result<(StrategyTradeResult, bool)> {
    if let Some(err) = &trade.preflight_rejection {
        return Ok((StrategyTradeResult::Error { error: err.clone() }, false));
    }

    if trade.is_batch {
        let account_id = cache
            .and_then(|c| c.account_for_venue(&instrument.id().venue).map(|a| a.id()))
            .unwrap_or_else(|| AccountId::from("SIM-001"));
        let mut accepted = 0usize;
        let mut filled = 0usize;
        let mut canceled = 0usize;
        let mut denied = 0usize;
        let mut rejected = 0usize;
        let mut unknown = 0usize;
        let mut items = Vec::with_capacity(trade.tracked_orders.len());

        for planned in &trade.tracked_orders {
            let cid = planned.client_order_id();
            let cached_order = cache.and_then(|c| c.order(&cid));
            let live_order: &OrderAny = cached_order.as_deref().unwrap_or(planned);
            let outcome = match trade.outcomes.get(&cid) {
                Some(BacktestLegOutcome::Accepted) => {
                    match order_to_status_report(live_order, account_id) {
                        Some(report)
                            if matches!(
                                report.order_status,
                                OrderStatus::Canceled | OrderStatus::Expired
                            ) =>
                        {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(report)
                        }
                        Some(report) if report.order_status == OrderStatus::Filled => {
                            filled += 1;
                            OrderBatchOutcome::Filled(report)
                        }
                        Some(report) => {
                            accepted += 1;
                            OrderBatchOutcome::Accepted(report)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Accepted order could not be converted to status report",
                            ))
                        }
                    }
                }
                Some(BacktestLegOutcome::Filled) => {
                    match order_to_status_report(live_order, account_id) {
                        Some(report) if report.order_status == OrderStatus::Filled => {
                            filled += 1;
                            OrderBatchOutcome::Filled(report)
                        }
                        Some(report)
                            if matches!(
                                report.order_status,
                                OrderStatus::Canceled | OrderStatus::Expired
                            ) =>
                        {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(report)
                        }
                        Some(report) => {
                            accepted += 1;
                            OrderBatchOutcome::Accepted(report)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Filled order could not be converted to status report",
                            ))
                        }
                    }
                }
                Some(BacktestLegOutcome::Canceled) => {
                    match order_to_status_report(live_order, account_id) {
                        Some(report) => {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(report)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Canceled order could not be converted to status report",
                            ))
                        }
                    }
                }
                Some(BacktestLegOutcome::Denied(reason)) => {
                    denied += 1;
                    OrderBatchOutcome::Denied(CommandError::new("order_denied", reason.clone()))
                }
                Some(BacktestLegOutcome::Rejected(reason)) => {
                    rejected += 1;
                    OrderBatchOutcome::Rejected(CommandError::new("order_rejected", reason.clone()))
                }
                None => {
                    unknown += 1;
                    OrderBatchOutcome::Unknown(CommandError::new(
                        "order_outcome_unknown",
                        "Order did not reach a terminal or accepted outcome",
                    ))
                }
            };
            items.push(OrderBatchItem {
                client_order_id: cid.to_string(),
                outcome,
            });
        }

        let exchange = ExchangeResult::OrderBatch(OrderBatchResult {
            instrument: instrument.id(),
            accepted,
            filled,
            canceled,
            denied,
            rejected,
            unknown,
            orders: items,
        });
        let dependency_succeeded = confirmed_trade(&exchange);

        #[derive(serde::Serialize)]
        struct TradeResultPayload {
            simulated: bool,
            exchange: Option<ExchangeResult>,
            limit: Option<LimitResult>,
            market_estimate: Option<MarketEstimate>,
        }

        let mut data = serde_json::to_value(TradeResultPayload {
            simulated: true,
            exchange: Some(exchange),
            limit: None,
            market_estimate: None,
        })
        .map_err(io::Error::other)?;
        normalize_strategy_data(&mut data, None);
        return Ok((
            StrategyTradeResult::Ok {
                data,
                dependency_succeeded,
            },
            dependency_succeeded,
        ));
    }

    for planned in &trade.tracked_orders {
        let cid = planned.client_order_id();
        match trade.outcomes.get(&cid) {
            Some(BacktestLegOutcome::Denied(reason)) => {
                return Ok((
                    StrategyTradeResult::Error {
                        error: CommandError::new("order_denied", reason.clone()),
                    },
                    false,
                ));
            }
            Some(BacktestLegOutcome::Rejected(reason)) => {
                return Ok((
                    StrategyTradeResult::Error {
                        error: CommandError::new("order_rejected", reason.clone()),
                    },
                    false,
                ));
            }
            _ => {}
        }
    }

    Ok((
        StrategyTradeResult::Ok {
            data: json!({"simulated": true}),
            dependency_succeeded: true,
        },
        true,
    ))
}

/// Converts a Nautilus [`OrderAny`] into an [`OrderStatusReport`].
#[must_use]
pub fn order_to_status_report(
    order: &OrderAny,
    default_account: AccountId,
) -> Option<OrderStatusReport> {
    let account_id = order.account_id().unwrap_or(default_account);
    let venue_order_id = order
        .venue_order_id()
        .unwrap_or_else(|| VenueOrderId::from(order.client_order_id().as_str()));
    let mut report = OrderStatusReport::new(
        account_id,
        order.instrument_id(),
        Some(order.client_order_id()),
        venue_order_id,
        Some(order.order_side()),
        order.order_type(),
        order.time_in_force(),
        order.status(),
        order.quantity(),
        order.filled_qty(),
        order.init_event().ts_event,
        order.ts_last(),
        UnixNanos::default(),
        None,
    );
    if let Some(px) = order.price() {
        report = report.with_price(px);
    }
    if let Some(tp) = order.trigger_price() {
        report = report.with_trigger_price(tp);
    }
    if order.is_reduce_only() {
        report = report.with_reduce_only(true);
    }
    if order.is_post_only() {
        report = report.with_post_only(true);
    }
    Some(report)
}

/// Converts a Nautilus [`InstrumentAny`] into the CLI [`InstrumentInfo`] summary.
#[must_use]
pub fn instrument_to_info(inst: &InstrumentAny) -> InstrumentInfo {
    let product = match inst {
        InstrumentAny::CryptoPerpetual(_) => MarketProduct::Perpetual,
        _ => MarketProduct::Spot,
    };
    InstrumentInfo {
        symbol: inst.raw_symbol().as_str().to_owned(),
        instrument: inst.id(),
        product,
        price_increment: inst.price_increment(),
        size_increment: inst.size_increment(),
    }
}

/// Determines whether an [`ExchangeResult`] counts as confirmed for `after` trade dependencies.
#[must_use]
pub fn confirmed_trade(exchange: &ExchangeResult) -> bool {
    fn accepted(status: OrderStatus) -> bool {
        !matches!(
            status,
            OrderStatus::Denied | OrderStatus::Rejected | OrderStatus::Voided
        )
    }
    match exchange {
        ExchangeResult::Order(order) => accepted(order.order_status),
        ExchangeResult::OrderBatch(batch) => {
            batch.denied == 0
                && batch.rejected == 0
                && batch.unknown == 0
                && batch.canceled == 0
                && batch.orders.iter().all(|item| match &item.outcome {
                    OrderBatchOutcome::Accepted(o) => accepted(o.order_status),
                    OrderBatchOutcome::Filled(o) => o.order_status == OrderStatus::Filled,
                    OrderBatchOutcome::Canceled(_)
                    | OrderBatchOutcome::Denied(_)
                    | OrderBatchOutcome::Rejected(_)
                    | OrderBatchOutcome::Unknown(_) => false,
                })
        }
        ExchangeResult::Orders(orders) => orders.iter().all(|o| accepted(o.order_status)),
        ExchangeResult::CancelBatch(batch) => {
            batch.rejected == 0 && batch.unknown == 0 && batch.not_sent == 0
        }
        ExchangeResult::Scale(scale) => scale.orders.iter().all(|leg| {
            matches!(&leg.outcome, ScaleOrderOutcome::Accepted(o) if accepted(o.order_status))
        }),
        ExchangeResult::Protection(legs) => legs.iter().all(|leg| {
            leg.error.is_none() && leg.order.as_ref().is_some_and(|o| accepted(o.order_status))
        }),
        ExchangeResult::ProtectedEntry(entry) => {
            entry.entry_error.is_none()
                && entry
                    .entry
                    .as_ref()
                    .is_some_and(|o| accepted(o.order_status))
                && entry.legs.iter().all(|leg| {
                    matches!(
                        leg.state,
                        AttachedProtectionState::WaitingForFill
                            | AttachedProtectionState::Working
                            | AttachedProtectionState::Finished
                    ) && leg.error.is_none()
                })
        }
        ExchangeResult::CloseBatch(batch) => !batch.is_incomplete(),
        _ => true,
    }
}

/// Validates a strategy-provided venue or client order ID.
///
/// # Errors
///
/// Returns a [`CommandError`] if `id` is empty or longer than 64 bytes.
pub fn validate_order_id(id: &str) -> Result<(), CommandError> {
    if id.is_empty() || id.len() > 64 {
        return Err(CommandError::new(
            "invalid_argument",
            "Expected a valid venue or client order ID",
        ));
    }
    Ok(())
}

/// Validates an optional `[from_ms, to_ms]` query range.
///
/// # Errors
///
/// Returns a [`CommandError`] if any timestamp is zero or the range is inverted.
pub fn validate_query_range(
    start_ms: Option<u64>,
    end_ms: Option<u64>,
) -> Result<(), CommandError> {
    let message = match (start_ms, end_ms) {
        (Some(0), _) | (_, Some(0)) => "Expected a positive Unix timestamp in milliseconds",
        (None, Some(_)) => "Specify from_ms before to_ms",
        (Some(start), Some(end)) if start > end => {
            "The end timestamp must be at or after the start timestamp"
        }
        _ => return Ok(()),
    };
    Err(CommandError::new("invalid_argument", message))
}

/// Stringifies JavaScript-unsafe integer fields (nanosecond timestamps, order IDs, values > 2^53-1)
/// in-place before delivering JSON payloads to V8.
pub fn normalize_strategy_data(value: &mut Value, field: Option<&str>) {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    match value {
        Value::Array(items) => {
            for item in items {
                normalize_strategy_data(item, None);
            }
        }
        Value::Object(fields) => {
            for (field, value) in fields {
                normalize_strategy_data(value, Some(field));
            }
        }
        Value::Number(number)
            if matches!(
                field,
                Some(
                    "ts_event"
                        | "ts_init"
                        | "ts_last"
                        | "ts_accepted"
                        | "ts_triggered"
                        | "expire_time"
                        | "oid"
                        | "twap_id"
                        | "order_id"
                )
            ) || number.as_u64().is_some_and(|v| v > MAX_SAFE_INTEGER)
                || number
                    .as_i64()
                    .is_some_and(|v| v.unsigned_abs() > MAX_SAFE_INTEGER) =>
        {
            *value = Value::String(number.to_string());
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_trade_outcome_history_evicts_oldest_while_preserving_active_deps() {
        let mut history = BoundedTradeOutcomeHistory::new(4);
        let mut pinned = HashSet::new();
        pinned.insert(1); // Trade 1 is still referenced by an active `after` dependency

        for id in 1..=100 {
            history.insert(id, id % 2 == 1, &pinned);
            assert!(
                history.len() <= 4,
                "history grew past bound at id {id}: len={}",
                history.len()
            );
        }

        // Pinned active dependency (1) MUST survive eviction, and newest entries (98..=100) remain.
        assert_eq!(history.get(1), Some(true));
        assert_eq!(history.get(98), Some(false));
        assert_eq!(history.get(99), Some(true));
        assert_eq!(history.get(100), Some(false));
        // Unpinned old entries were evicted.
        assert_eq!(history.get(2), None);
        assert_eq!(history.get(50), None);

        // Once trade 1 is no longer pinned, subsequent inserts evict it cleanly.
        pinned.clear();
        for id in 101..=110 {
            history.insert(id, true, &pinned);
        }
        assert_eq!(history.len(), 4);
        assert_eq!(history.get(1), None);
    }

    #[test]
    fn plan_backtest_trade_rejects_live_only_twap_with_structured_error() {
        use nautilus_model::{
            identifiers::{InstrumentId, Symbol},
            instruments::CryptoPerpetual,
            types::{Currency, Price, Quantity},
        };

        let inst = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"))
                .raw_symbol(Symbol::from("BTC"))
                .base_currency(Currency::BTC())
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(2)
                .size_precision(4)
                .price_increment(Price::from("0.10"))
                .size_increment(Quantity::from("0.0001"))
                .ts_event(UnixNanos::from(1u64))
                .ts_init(UnixNanos::from(1u64))
                .build()
                .unwrap(),
        );
        let sid = StrategyId::from("STRAT-BT-TWAP");

        let twap_err = plan_backtest_trade(
            sid,
            &inst,
            StrategyTrade::Twap {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                side: OrderSide::Buy,
                amount: "0.01".into(),
                minutes: 10,
                randomize: false,
                reduce_only: false,
            },
            None,
            100,
        )
        .unwrap_err();
        assert_eq!(twap_err.code, "unsupported_in_mode");
        assert!(
            twap_err.message.contains("live mode"),
            "{}",
            twap_err.message
        );

        let cancel_err = plan_backtest_trade(
            sid,
            &inst,
            StrategyTrade::CancelTwap {
                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                    "BTC-USD-PERP.HYPERLIQUID",
                ),
                twap_id: "42".into(),
            },
            None,
            100,
        )
        .unwrap_err();
        assert_eq!(cancel_err.code, "unsupported_in_mode");
        assert!(
            cancel_err.message.contains("live mode"),
            "{}",
            cancel_err.message
        );
    }

    #[test]
    fn smart_orders_capability_guard_blocks_all_smart_trades_and_preserves_plain_after_chains() {
        use nautilus_model::{
            identifiers::{InstrumentId, Symbol},
            instruments::CryptoPerpetual,
            types::{Currency, Price, Quantity},
        };

        let inst = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::builder()
                .instrument_id(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"))
                .raw_symbol(Symbol::from("BTC"))
                .base_currency(Currency::BTC())
                .quote_currency(Currency::USDC())
                .settlement_currency(Currency::USDC())
                .is_inverse(false)
                .price_precision(2)
                .size_precision(4)
                .price_increment(Price::from("0.10"))
                .size_increment(Quantity::from("0.0001"))
                .ts_event(UnixNanos::from(1u64))
                .ts_init(UnixNanos::from(1u64))
                .build()
                .unwrap(),
        );
        let sid = StrategyId::from("STRAT-NO-SMART-CAP");
        let mut core = BacktestStrategyCore::new(sid, inst).with_smart_orders_allowed(false);
        assert!(!core.smart_orders_allowed());

        // Queue initial Chase (1), plain Limit (10), dependent plain Limit (11 after 10),
        // and dependent plain Limit (12 after 1 — must fail dependency because 1 is rejected!).
        core.extend_queued_trades(vec![
            (
                1,
                None,
                StrategyTrade::Chase {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    target: "50000".into(),
                    duration_ms: None,
                    repeg_threshold_ticks: None,
                    reduce_only: false,
                },
            ),
            (
                10,
                None,
                StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "50000".into(),
                    tif: Some(velo_command::strategy::StrategyTimeInForce::Gtc),
                    reduce_only: false,
                    tp: None,
                    sl: None,
                },
            ),
            (
                11,
                Some(10),
                StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "49900".into(),
                    tif: Some(velo_command::strategy::StrategyTimeInForce::Gtc),
                    reduce_only: false,
                    tp: None,
                    sl: None,
                },
            ),
            (
                12,
                Some(1),
                StrategyTrade::Limit {
                    instrument_id: nautilus_model::identifiers::InstrumentId::from(
                        "BTC-USD-PERP.HYPERLIQUID",
                    ),
                    side: OrderSide::Buy,
                    amount: "0.01".into(),
                    price: "49800".into(),
                    tif: Some(velo_command::strategy::StrategyTimeInForce::Gtc),
                    reduce_only: false,
                    tp: None,
                    sl: None,
                },
            ),
        ]);

        let mut received: Vec<(u32, String)> = Vec::new();
        let (_logs, cmds) = core
            .drain_queued_trades(None, 1_000, &mut |id, result| {
                let code = match &result {
                    StrategyTradeResult::Ok { .. } => "ok".to_owned(),
                    StrategyTradeResult::Error { error } => error.code.clone(),
                };
                received.push((id, code));
                // Follow-up smart-order emissions inside rejection callbacks MUST also be blocked!
                let follow = match id {
                    1 => vec![(
                        2,
                        None,
                        StrategyTrade::Swarm {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: OrderSide::Buy,
                            amount: "0.02".into(),
                            slices: 2,
                            irregular: false,
                            seed: Some(7),
                            duration_ms: Some(1_000),
                            limit_price: None,
                            reduce_only: false,
                        },
                    )],
                    2 => vec![
                        (
                            3,
                            None,
                            StrategyTrade::LocalTwap {
                                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                    "BTC-USD-PERP.HYPERLIQUID",
                                ),
                                side: OrderSide::Buy,
                                amount: "0.02".into(),
                                slices: 2,
                                duration_ms: Some(1_000),
                                limit_price: None,
                                reduce_only: false,
                            },
                        ),
                        (
                            4,
                            None,
                            StrategyTrade::CancelAlgo {
                                instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                    "BTC-USD-PERP.HYPERLIQUID",
                                ),
                                parent_id: "ALGO-R1".into(),
                            },
                        ),
                    ],
                    _ => Vec::new(),
                };
                Ok(BacktestCallbackOutcome {
                    logs: Vec::new(),
                    queued_trades: follow,
                })
            })
            .unwrap();

        // Only plain trade 10 was emitted; ZERO smart-order commands!
        assert_eq!(cmds.len(), 1);
        let cid10 = match &cmds[0] {
            BufferedStrategyCommand::SubmitOrder { order, .. } => order.client_order_id(),
            other => panic!("expected plain SubmitOrder for trade 10, got {other:?}"),
        };
        assert_eq!(
            received,
            vec![
                (1, "unsupported_capability".to_owned()),
                (12, "trade_dependency_failed".to_owned()),
                (2, "unsupported_capability".to_owned()),
                (3, "unsupported_capability".to_owned()),
                (4, "unsupported_capability".to_owned()),
            ]
        );

        // Now settle plain trade 10; inside its settlement callback emit smart order (20) ->
        // must be blocked with `unsupported_capability`, while dependent plain trade (11) succeeds!
        received.clear();
        let accepted10 = nautilus_model::events::OrderAccepted::new(
            TraderId::from("TRADER-001"),
            sid,
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            cid10,
            VenueOrderId::from("V-10"),
            AccountId::from("HYPERLIQUID-001"),
            nautilus_core::UUID4::new(),
            UnixNanos::from(2_000u64),
            UnixNanos::from(2_000u64),
            false,
        );
        core.observe_outcomes(&[], &[StrategyExecutionEvent::OrderAccepted(accepted10)]);
        let (_logs2, cmds2) = core
            .settle_completed_in_flight(None, 2_000, &mut |id, result| {
                let code = match &result {
                    StrategyTradeResult::Ok { .. } => "ok".to_owned(),
                    StrategyTradeResult::Error { error } => error.code.clone(),
                };
                received.push((id, code));
                let follow = if id == 10 {
                    vec![(
                        20,
                        None,
                        StrategyTrade::Chase {
                            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                                "BTC-USD-PERP.HYPERLIQUID",
                            ),
                            side: OrderSide::Buy,
                            amount: "0.01".into(),
                            target: "50000".into(),
                            duration_ms: None,
                            repeg_threshold_ticks: None,
                            reduce_only: false,
                        },
                    )]
                } else {
                    Vec::new()
                };
                Ok(BacktestCallbackOutcome {
                    logs: Vec::new(),
                    queued_trades: follow,
                })
            })
            .unwrap();

        assert_eq!(
            received,
            vec![
                (10, "ok".to_owned()),
                (20, "unsupported_capability".to_owned()),
            ]
        );
        assert_eq!(cmds2.len(), 1);
        assert!(
            matches!(&cmds2[0], BufferedStrategyCommand::SubmitOrder { .. }),
            "dependent plain trade 11 must still plan normally: {cmds2:?}"
        );
    }
}
