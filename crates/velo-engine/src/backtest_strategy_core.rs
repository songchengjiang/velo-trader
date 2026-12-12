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
    types::{Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::sync::watch;
use velo_command::{
    dsl::{ActionKind, compile},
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
    backtest_host::validate_historical_instrument,
    bridge::{BacktestCommandRejection, BufferedStrategyCommand},
    order_planner::{OrderPlanner, PlanContext, PlannedSubmission},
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

/// Transport-agnostic backtest/replay strategy state machine shared by subprocess (`velod`
/// `replay`) and in-process (`velo-runner` `backtest`) step handlers.
#[derive(Debug)]
pub struct BacktestStrategyCore {
    strategy_id: StrategyId,
    instrument: InstrumentAny,
    recent_logs: VecDeque<String>,
    settled_trade_ok: BoundedTradeOutcomeHistory,
    queued_trades: VecDeque<(u32, Option<u32>, StrategyTrade)>,
    in_flight_trades: Vec<InFlightBacktestTrade>,
    pending_startup_commands: Vec<BufferedStrategyCommand>,
}

impl BacktestStrategyCore {
    #[must_use]
    pub fn new(strategy_id: StrategyId, instrument: InstrumentAny) -> Self {
        Self {
            strategy_id,
            instrument,
            recent_logs: VecDeque::new(),
            settled_trade_ok: BoundedTradeOutcomeHistory::new(MAX_BACKTEST_SETTLED_TRADE_HISTORY),
            queued_trades: VecDeque::new(),
            in_flight_trades: Vec::new(),
            pending_startup_commands: Vec::new(),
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
            || self.queued_trades.iter().any(|(qid, _, _)| *qid == id)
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

        while let Some(ready_idx) = self
            .queued_trades
            .iter()
            .position(|(_, after, _)| after.is_none_or(|dep| !self.is_trade_pending(dep)))
        {
            let (id, after, trade) = self
                .queued_trades
                .remove(ready_idx)
                .expect("ready_idx must be in bounds");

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
            match plan_backtest_trade(
                self.strategy_id,
                &self.instrument,
                trade,
                cache,
                ts_event_ns,
            ) {
                Ok(cmd) => {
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

                    if let Some(tracked_orders) = tracked_orders {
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
            if self.in_flight_trades.is_empty() && self.queued_trades.is_empty() {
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
            while let Some((id, after, _trade)) = self.queued_trades.pop_front() {
                self.record_settled(id, false);
                let err = if after.is_some() {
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

/// Plans a strategy trade request into a buffered Nautilus backtest command.
///
/// # Errors
///
/// Returns a [`CommandError`] if the trade parameters, DSL compilation, or order planning fail.
pub fn plan_backtest_trade(
    strategy_id: StrategyId,
    instrument: &InstrumentAny,
    trade: StrategyTrade,
    cache: Option<&Cache>,
    ts_event_ns: u64,
) -> Result<BufferedStrategyCommand, CommandError> {
    match &trade {
        StrategyTrade::Cancel { order_id } => {
            return Ok(BufferedStrategyCommand::CancelOrder {
                client_order_id: ClientOrderId::from(order_id.as_str()),
            });
        }
        StrategyTrade::CancelAll {} => {
            return Ok(BufferedStrategyCommand::CancelAllOrders {
                instrument_id: instrument.id(),
            });
        }
        StrategyTrade::Amend {
            order_id,
            price,
            amount,
        } => {
            let new_px = price
                .as_deref()
                .map(|s| {
                    s.parse::<Price>()
                        .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                })
                .transpose()?;
            let new_qty = amount
                .as_deref()
                .map(|s| {
                    s.parse::<Quantity>()
                        .map_err(|e| CommandError::new("invalid_input", e.to_string()))
                })
                .transpose()?;
            return Ok(BufferedStrategyCommand::ModifyOrder {
                client_order_id: ClientOrderId::from(order_id.as_str()),
                quantity: new_qty,
                price: new_px,
                trigger_price: None,
            });
        }
        StrategyTrade::Batch { orders } => {
            let quote = cache.and_then(|c| c.quote(&instrument.id()).copied());
            let (avail_balance, open_pos, position_id) = cache
                .map(|c| {
                    let balance = c
                        .account_for_venue(&instrument.id().venue)
                        .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                        .map(|m| m.as_decimal());
                    let pos = c
                        .positions_open(
                            None,
                            Some(&instrument.id()),
                            Some(&strategy_id),
                            None,
                            None,
                        )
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
            let planned = OrderPlanner::plan_batch(
                orders,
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
            let PlannedSubmission::List {
                orders,
                params,
                risk,
            } = planned
            else {
                return Err(CommandError::new(
                    "internal",
                    "Batch planner produced unexpected single submission",
                ));
            };
            let pos_id = if orders.iter().all(Order::is_reduce_only) {
                position_id
            } else {
                None
            };
            return Ok(BufferedStrategyCommand::SubmitOrderList {
                orders,
                position_id: pos_id,
                params,
                risk,
            });
        }
        _ => {}
    }

    let (_, expression) = trade_expression(trade)?;
    let compiled = compile(&expression)?;
    let quote = cache.and_then(|c| c.quote(&instrument.id()).copied());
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

    let planned = OrderPlanner::plan(
        &compiled,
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

    match planned {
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
        } => Ok(BufferedStrategyCommand::SubmitOrderList {
            orders,
            position_id: None,
            params,
            risk,
        }),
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
    let selector = match &query {
        StrategyQuery::Quote { instrument }
        | StrategyQuery::Instrument { instrument }
        | StrategyQuery::Balance { instrument }
        | StrategyQuery::Positions { instrument }
        | StrategyQuery::Orders { instrument }
        | StrategyQuery::Order { instrument, .. }
        | StrategyQuery::History { instrument }
        | StrategyQuery::Fills { instrument, .. } => instrument.as_deref(),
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
                                Some(Decimal::try_from(p.avg_px_open).unwrap_or(Decimal::ZERO)),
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
        }),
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
        ExchangeResult::CloseBatch(batch) => {
            batch.omitted == 0 && batch.items.iter().all(|item| !item.outcome.is_incomplete())
        }
        _ => true,
    }
}

/// Converts a non-batch [`StrategyTrade`] into its canonical Velo DSL expression.
///
/// # Errors
///
/// Returns a [`CommandError`] if any argument fails validation or `trade` is a batch.
pub fn trade_expression(trade: StrategyTrade) -> Result<(ActionKind, String), CommandError> {
    let side_text = |side| match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    };
    let (kind, mut expression, reduce_only) = match trade {
        StrategyTrade::Market {
            side,
            amount,
            slippage_bps,
            sl,
            tp,
            reduce_only,
        } => {
            let mut expression = format!("market {} {}", side_text(side), trade_number(&amount)?);
            let slippage = slippage_bps.map(|bps| format!("{bps}bps"));
            append_trade_options(
                &mut expression,
                &[
                    ("slippage", slippage.as_deref()),
                    ("sl", sl.as_deref()),
                    ("tp", tp.as_deref()),
                ],
            )?;
            (ActionKind::Market, expression, reduce_only)
        }
        StrategyTrade::Limit {
            side,
            amount,
            price,
            tif,
            sl,
            tp,
            reduce_only,
        } => {
            let mut expression = format!(
                "limit {} {} at {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&price)?
            );
            if let Some(tif) = tif {
                expression.push_str(" tif ");
                expression.push_str(tif.as_str());
            }
            append_trade_options(
                &mut expression,
                &[("sl", sl.as_deref()), ("tp", tp.as_deref())],
            )?;
            (ActionKind::Limit, expression, reduce_only)
        }
        StrategyTrade::Stop {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
        } => {
            let mut expression = format!("stop {}", side_text(side));
            append_trade_options(
                &mut expression,
                &[
                    ("", amount.as_deref()),
                    ("at", Some(&trigger)),
                    ("limit", limit_price.as_deref()),
                ],
            )?;
            (ActionKind::Stop, expression, reduce_only)
        }
        StrategyTrade::Take {
            side,
            amount,
            trigger,
            limit_price,
            reduce_only,
        } => {
            let mut expression = format!(
                "take {} {} at {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&trigger)?
            );
            append_trade_options(&mut expression, &[("limit", limit_price.as_deref())])?;
            (ActionKind::Take, expression, reduce_only)
        }
        StrategyTrade::Scale {
            side,
            amount,
            slices,
            from,
            to,
            cubic,
            reduce_only,
        } => {
            let mut expression = format!(
                "scale {} {} into {slices} from {} to {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&from)?,
                trade_number(&to)?
            );
            append_trade_options(&mut expression, &[("cubic", cubic.as_deref())])?;
            (ActionKind::Scale, expression, reduce_only)
        }
        StrategyTrade::Twap {
            side,
            amount,
            minutes,
            randomize,
            reduce_only,
        } => {
            let mut expression = format!(
                "twap {} {} over {minutes}",
                side_text(side),
                trade_number(&amount)?
            );
            if randomize {
                expression.push_str(" randomize");
            }
            (ActionKind::Twap, expression, reduce_only)
        }
        StrategyTrade::Trailing {
            side,
            amount,
            distance,
            activation_price,
            reduce_only,
        } => {
            let mut expression = format!(
                "trailing {} {} by {}",
                side_text(side),
                trade_number(&amount)?,
                trade_number(&distance)?
            );
            append_trade_options(
                &mut expression,
                &[("activate", activation_price.as_deref())],
            )?;
            (ActionKind::Trailing, expression, reduce_only)
        }
        StrategyTrade::Cancel { order_id } => {
            validate_order_id(&order_id)?;
            (ActionKind::Cancel, format!("cancel {order_id}"), false)
        }
        StrategyTrade::Amend {
            order_id,
            price,
            amount,
        } => {
            validate_order_id(&order_id)?;
            let mut expression = format!("amend {order_id}");
            append_trade_options(
                &mut expression,
                &[("at", price.as_deref()), ("size", amount.as_deref())],
            )?;
            (ActionKind::Amend, expression, false)
        }
        StrategyTrade::CancelAll {} => (ActionKind::Cancel, "cancel all".to_owned(), false),
        StrategyTrade::CancelTwap { twap_id } => {
            if twap_id.len() > 20
                || !twap_id.bytes().all(|b| b.is_ascii_digit())
                || !twap_id.parse::<u64>().is_ok_and(|id| id > 0)
            {
                return Err(CommandError::new(
                    "invalid_argument",
                    "Expected a positive TWAP ID",
                ));
            }
            (ActionKind::Cancel, format!("cancel twap {twap_id}"), false)
        }
        StrategyTrade::Close { amount } => {
            let mut expression = "close".to_owned();
            append_trade_options(&mut expression, &[("", amount.as_deref())])?;
            (ActionKind::Close, expression, false)
        }
        StrategyTrade::Protect { amount, sl, tp } => {
            let mut expression = "protect".to_owned();
            append_trade_options(
                &mut expression,
                &[
                    ("", amount.as_deref()),
                    ("sl", Some(&sl)),
                    ("tp", Some(&tp)),
                ],
            )?;
            (ActionKind::Protect, expression, false)
        }
        StrategyTrade::Batch { .. } => {
            return Err(CommandError::new(
                "internal",
                "Batch trades are planned directly without DSL text round-tripping",
            ));
        }
    };
    if reduce_only {
        expression.push_str(" reduce");
    }
    Ok((kind, expression))
}

fn append_trade_options(
    expression: &mut String,
    options: &[(&str, Option<&str>)],
) -> Result<(), CommandError> {
    for &(name, value) in options {
        if let Some(value) = value {
            expression.push(' ');
            if !name.is_empty() {
                expression.push_str(name);
                expression.push(' ');
            }
            expression.push_str(trade_number(value)?);
        }
    }
    Ok(())
}

fn trade_number(value: &str) -> Result<&str, CommandError> {
    let decimal = value
        .strip_suffix(['$', '%'])
        .or_else(|| value.strip_suffix("bps"))
        .unwrap_or(value);
    if value.len() > 40
        || !decimal.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        || Decimal::from_str_exact(decimal).is_err()
    {
        return Err(CommandError::new(
            "invalid_argument",
            "Expected a single decimal trade argument",
        ));
    }
    Ok(value)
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
}
