//! Transport-agnostic backtest/replay strategy order state machine, query evaluation,
//! and status log buffering shared across `velod` (`replay`) and `velo-runner` (`backtest`).

use std::collections::VecDeque;

use nautilus_common::cache::Cache;
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::Account,
    enums::{OrderSide, PositionSide},
    events::{AccountState, OrderDenied, OrderEventAny},
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::Money,
};
use serde_json::Value;
use tokio::sync::watch;
use velo_command::{
    protocol::{
        CommandError, InstrumentInfo, InstrumentPage, MarketProduct, RecoveryState,
        RecoveryStatus, RiskStatus,
    },
    strategy::{StrategyExecutionEvent, StrategyQuery, StrategyStatus, StrategyTrade},
    strategy_wire::WireTradeAction,
};

use crate::{
    backtest_host::validate_historical_instrument,
    bridge::{
        BacktestCommandRejection, BufferedStrategyCommand, DEFAULT_BOOK_SNAPSHOT_DEPTH,
        capture_book_snapshot,
    },
    order_planner::{OrderPlanner, PlanContext, PlannedStrategyTrade, PlannedSubmission},
};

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

/// Transport-agnostic backtest/replay strategy state machine shared by subprocess (`velod`
/// `replay`) and in-process (`velo-runner` `backtest`) step handlers.
#[derive(Debug)]
pub struct BacktestStrategyCore {
    strategy_id: StrategyId,
    instrument: InstrumentAny,
    instruments: Vec<InstrumentAny>,
    recent_logs: VecDeque<String>,
    pending_startup_commands: Vec<BufferedStrategyCommand>,
}

impl BacktestStrategyCore {
    #[must_use]
    pub fn new(strategy_id: StrategyId, instrument: InstrumentAny) -> Self {
        let instruments = vec![instrument.clone()];
        Self {
            strategy_id,
            instrument,
            instruments,
            recent_logs: VecDeque::new(),
            pending_startup_commands: Vec::new(),
        }
    }

    #[must_use]
    pub fn new_multi(strategy_id: StrategyId, instruments: Vec<InstrumentAny>) -> Self {
        let primary = instruments
            .first()
            .cloned()
            .expect("strategy must bind at least one instrument");
        Self {
            strategy_id,
            instrument: primary,
            instruments,
            recent_logs: VecDeque::new(),
            pending_startup_commands: Vec::new(),
        }
    }

    pub fn instrument_for(&self, id: InstrumentId) -> Option<&InstrumentAny> {
        self.instruments.iter().find(|inst| inst.id() == id)
    }

    fn resolve_trade_instrument(&self, trade: &StrategyTrade) -> Result<&InstrumentAny, CommandError> {
        match trade.target() {
            Some(id) => self.instrument_for(id).ok_or_else(|| {
                CommandError::new("unauthorized_instrument", "Target outside the trading binding")
            }),
            None => Ok(&self.instrument),
        }
    }

    /// Plans fire-and-forget [`WireTradeAction`]s emitted during a callback into buffered
    /// Nautilus backtest commands plus synthetic `OrderDenied` events for any local errors.
    pub fn plan_fire_and_forget_trades(
        &self,
        actions: Vec<WireTradeAction>,
        cache: Option<&Cache>,
        ts_event_ns: u64,
    ) -> (Vec<BufferedStrategyCommand>, Vec<StrategyExecutionEvent>) {
        let mut commands = Vec::new();
        let mut denials = Vec::new();
        for action in actions {
            let target_id = action.trade.target().unwrap_or_else(|| self.instrument.id());
            let inst = match self.resolve_trade_instrument(&action.trade) {
                Ok(inst) => inst,
                Err(err) => {
                    denials.push(synthetic_order_denied(
                        self.strategy_id,
                        target_id,
                        &action.cloid,
                        &err,
                        ts_event_ns,
                    ));
                    continue;
                }
            };
            match plan_backtest_trades(self.strategy_id, inst, action.trade, cache, ts_event_ns) {
                Ok(mut planned) => commands.append(&mut planned),
                Err(err) => {
                    denials.push(synthetic_order_denied(
                        self.strategy_id,
                        inst.id(),
                        &action.cloid,
                        &err,
                        ts_event_ns,
                    ));
                }
            }
        }
        (commands, denials)
    }

    #[must_use]
    pub fn instruments(&self) -> &[InstrumentAny] {
        &self.instruments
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
}

/// Synthesizes a local [`StrategyExecutionEvent::OrderDenied`] for Fire-and-Forget rejection delivery.
#[must_use]
pub fn synthetic_order_denied(
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    cloid: &str,
    err: &CommandError,
    ts_ns: u64,
) -> StrategyExecutionEvent {
    let cid = if cloid.is_empty() {
        ClientOrderId::from("VELO-DENIED")
    } else {
        ClientOrderId::from(cloid)
    };
    StrategyExecutionEvent::OrderDenied(OrderDenied::new(
        TraderId::from("TRADER-VELO"),
        strategy_id,
        instrument_id,
        cid,
        format!("{}: {}", err.code, err.message).into(),
        nautilus_core::UUID4::new(),
        ts_ns.into(),
        ts_ns.into(),
    ))
}

/// Converts pre-submission [`BacktestCommandRejection`] entries into `OrderDenied` events.
#[must_use]
pub fn rejections_to_order_denied(
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    rejections: &[BacktestCommandRejection],
    ts_ns: u64,
) -> Vec<StrategyExecutionEvent> {
    let mut out = Vec::new();
    for rej in rejections {
        for cid in &rej.client_order_ids {
            out.push(synthetic_order_denied(
                strategy_id,
                instrument_id,
                cid.as_str(),
                &rej.error,
                ts_ns,
            ));
        }
    }
    out
}

/// Plans a typed strategy trade into one or more buffered Nautilus backtest commands.
pub fn plan_backtest_trades(
    strategy_id: StrategyId,
    instrument: &InstrumentAny,
    trade: StrategyTrade,
    cache: Option<&Cache>,
    ts_event_ns: u64,
) -> Result<Vec<BufferedStrategyCommand>, CommandError> {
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

    let check_owned = |cid: &ClientOrderId| -> Result<(), CommandError> {
        if let Some(cache) = cache
            && cache
                .order(cid)
                .is_none_or(|o| o.instrument_id() != instrument.id() || o.strategy_id() != strategy_id)
        {
            return Err(CommandError::new(
                "order_not_owned",
                "Order outside the strategy binding",
            ));
        }
        Ok(())
    };

    match planned {
        PlannedStrategyTrade::Cancel { client_order_id } => {
            check_owned(&client_order_id)?;
            Ok(vec![BufferedStrategyCommand::CancelOrder {
                receipt: Default::default(),
                instrument_id: instrument.id(),
                client_order_id,
            }])
        }
        PlannedStrategyTrade::BatchCancel { client_order_ids } => {
            let mut cmds = Vec::with_capacity(client_order_ids.len());
            for cid in client_order_ids {
                check_owned(&cid)?;
                cmds.push(BufferedStrategyCommand::CancelOrder {
                    receipt: Default::default(),
                    instrument_id: instrument.id(),
                    client_order_id: cid,
                });
            }
            Ok(cmds)
        }
        PlannedStrategyTrade::CancelAll => Ok(vec![BufferedStrategyCommand::CancelAllOrders {
            instrument_id: instrument.id(),
        }]),
        PlannedStrategyTrade::Amend {
            client_order_id,
            price,
            remaining_quantity,
            ..
        } => {
            check_owned(&client_order_id)?;
            let total_quantity = resolve_amend_total_qty(cache, client_order_id, remaining_quantity)?;
            Ok(vec![BufferedStrategyCommand::ModifyOrder {
                receipt: Default::default(),
                instrument_id: instrument.id(),
                client_order_id,
                quantity: total_quantity,
                price,
                trigger_price: None,
            }])
        }
        PlannedStrategyTrade::BatchModify { legs, .. } => {
            let mut cmds = Vec::with_capacity(legs.len());
            for leg in legs {
                check_owned(&leg.client_order_id)?;
                let total_quantity =
                    resolve_amend_total_qty(cache, leg.client_order_id, leg.remaining_quantity)?;
                cmds.push(BufferedStrategyCommand::ModifyOrder {
                    receipt: Default::default(),
                    instrument_id: instrument.id(),
                    client_order_id: leg.client_order_id,
                    quantity: total_quantity,
                    price: leg.price,
                    trigger_price: None,
                });
            }
            Ok(cmds)
        }
        PlannedStrategyTrade::Submit(sub) => match *sub {
            PlannedSubmission::Single {
                order,
                params,
                risk,
            } => {
                let pos_id = order.is_reduce_only().then_some(position_id).flatten();
                Ok(vec![BufferedStrategyCommand::SubmitOrder {
                    order,
                    position_id: pos_id,
                    params,
                    risk,
                }])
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
                Ok(vec![BufferedStrategyCommand::SubmitOrderList {
                    orders,
                    position_id: pos_id,
                    params,
                    risk,
                }])
            }
        },
    }
}

fn resolve_amend_total_qty(
    cache: Option<&Cache>,
    client_order_id: ClientOrderId,
    remaining_quantity: Option<nautilus_model::types::Quantity>,
) -> Result<Option<nautilus_model::types::Quantity>, CommandError> {
    match remaining_quantity {
        Some(remaining) => {
            if let Some(c) = cache {
                let order = c.order(&client_order_id).ok_or_else(|| {
                    CommandError::new(
                        "order_not_found",
                        format!("Order {client_order_id} not found"),
                    )
                })?;
                Ok(Some(OrderPlanner::amendment_total_quantity(
                    &order, remaining,
                )?))
            } else {
                Ok(Some(remaining))
            }
        }
        None => Ok(None),
    }
}

pub fn plan_backtest_trade(
    strategy_id: StrategyId,
    instrument: &InstrumentAny,
    trade: StrategyTrade,
    cache: Option<&Cache>,
    ts_event_ns: u64,
) -> Result<BufferedStrategyCommand, CommandError> {
    plan_backtest_trades(strategy_id, instrument, trade, cache, ts_event_ns)?
        .into_iter()
        .next()
        .ok_or_else(|| CommandError::new("internal", "Planner produced no command"))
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
    answer_backtest_query_multi(std::slice::from_ref(instrument), query, cache)
}

pub fn answer_backtest_query_multi(
    instruments: &[InstrumentAny],
    query: StrategyQuery,
    cache: Option<&Cache>,
) -> Result<Value, CommandError> {
    let primary = instruments
        .first()
        .ok_or_else(|| CommandError::new("unknown_instrument", "No bound instrument"))?;
    let instrument = match query.instrument_id() {
        Some(id) => instruments
            .iter()
            .find(|inst| inst.id() == id)
            .ok_or_else(|| {
                CommandError::new("unknown_instrument", "Instrument outside the data binding")
            })?,
        None => primary,
    };
    let selector = match &query {
        StrategyQuery::Balance { instrument }
        | StrategyQuery::Positions { instrument }
        | StrategyQuery::Orders { instrument }
        | StrategyQuery::Order { instrument, .. }
        | StrategyQuery::Fills { instrument, .. } => instrument.as_deref(),
        _ => None,
    };
    let selected_instrument = if let Some(selector) = selector {
        instruments
            .iter()
            .find(|inst| validate_historical_instrument(inst, selector).is_ok())
            .ok_or_else(|| {
                validate_historical_instrument(primary, selector)
                    .expect_err("selector failed primary check")
            })?
    } else {
        instrument
    };

    let mut data = match query {
        StrategyQuery::Instrument { .. } => {
            serde_json::to_value(instrument_to_info(selected_instrument))
        }
        StrategyQuery::Instruments { .. } => serde_json::to_value(InstrumentPage {
            page: 1,
            page_size: 50,
            total: instruments.len() as u32,
            instruments: instruments.iter().map(instrument_to_info).collect(),
        }),
        StrategyQuery::Quote { .. } => {
            let q = cache
                .and_then(|c| c.quote(&selected_instrument.id()).copied())
                .ok_or_else(|| {
                    CommandError::new(
                        "market_data_unavailable",
                        "No historical quote available yet",
                    )
                })?;
            serde_json::to_value(q)
        }
        StrategyQuery::Book { depth, .. } => {
            let d = depth.map_or(DEFAULT_BOOK_SNAPSHOT_DEPTH, usize::from);
            let snap = cache
                .and_then(|c| {
                    let q = c.quote(&selected_instrument.id()).copied();
                    capture_book_snapshot(c, selected_instrument.id(), d, q.as_ref())
                })
                .ok_or_else(|| {
                    CommandError::new(
                        "market_data_unavailable",
                        "No historical order book available yet",
                    )
                })?;
            serde_json::to_value(snap)
        }
        StrategyQuery::Balance { .. } => {
            let account = cache
                .and_then(|c| c.account_for_venue(&selected_instrument.id().venue))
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
            let filter_id = selector.map(|_| selected_instrument.id());
            let positions: Vec<PositionStatusReport> = cache
                .map(|c| {
                    c.positions_open(None, filter_id.as_ref(), None, None, None)
                        .into_iter()
                        .filter(|p| instruments.iter().any(|i| i.id() == p.instrument_id))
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
            let filter_id = selector.map(|_| selected_instrument.id());
            let account_id = cache
                .and_then(|c| {
                    c.account_for_venue(&selected_instrument.id().venue)
                        .map(|a| a.id())
                })
                .unwrap_or_else(|| AccountId::from("SIM-001"));
            let orders: Vec<OrderStatusReport> = cache
                .map(|c| {
                    c.orders_open(None, filter_id.as_ref(), None, None, None)
                        .into_iter()
                        .filter(|o| instruments.iter().any(|i| i.id() == o.instrument_id()))
                        .filter_map(|o| order_to_status_report(&o, account_id))
                        .collect()
                })
                .unwrap_or_default();
            serde_json::to_value(orders)
        }
        StrategyQuery::Order { id, .. } => {
            let account_id = cache
                .and_then(|c| {
                    c.account_for_venue(&selected_instrument.id().venue)
                        .map(|a| a.id())
                })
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
        StrategyQuery::Fills { from_ms, to_ms, .. } => {
            validate_query_range(from_ms, to_ms)?;
            let filter_id = selector.map(|_| selected_instrument.id());
            let mut fills = Vec::new();
            if let Some(c) = cache {
                for order in c.orders(None, filter_id.as_ref(), None, None, None) {
                    if !instruments.iter().any(|i| i.id() == order.instrument_id()) {
                        continue;
                    }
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
            nuke_task: None,
        }),
        StrategyQuery::Risk => serde_json::to_value(RiskStatus {
            max_adverse_price_bps: Some(velo_command::protocol::DEFAULT_MAX_ADVERSE_PRICE_BPS),
            max_spread_bps: Some(velo_command::protocol::DEFAULT_MAX_SPREAD_BPS),
            ..RiskStatus::default()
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
