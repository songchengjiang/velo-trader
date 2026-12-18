//! Transport-agnostic backtest/replay strategy order state machine, query evaluation,
//! and status log buffering shared across `velod` (`replay`) and `velo-backtest` (`backtest`).

use std::{collections::VecDeque, fmt, sync::Arc};

use nautilus_common::cache::Cache;
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    accounts::Account,
    data::QuoteTick,
    enums::{OrderSide, OrderType, PositionSide, PriceType, TimeInForce},
    events::{AccountState, OrderDenied, OrderEventAny},
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{LimitOrder, Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Money, Price, Quantity},
};
use serde_json::Value;
use tokio::sync::watch;
use velo_command::{
    protocol::{
        CommandError, DEFAULT_MAX_ADVERSE_PRICE_BPS, DEFAULT_MAX_SPREAD_BPS, InstrumentInfo,
        InstrumentPage, MarketProduct, RecoveryState, RecoveryStatus, RiskStatus,
    },
    strategy::{StrategyExecutionEvent, StrategyQuery, StrategyStatus, StrategyTrade},
    strategy_step::StrategyTradeAction,
};

use crate::{
    backtest_host::{HistoricalInputs, MarketStreams, validate_historical_instrument},
    bridge::{
        BacktestCommandRejection, BufferedStrategyCommand, DEFAULT_BOOK_SNAPSHOT_DEPTH,
        capture_book_snapshot,
    },
    order_planner::{OrderPlanner, PlanContext, PlannedStrategyTrade, PlannedSubmission},
    params::approved_order_price,
    risk_guard::OrderBookFreshness,
    role_gate::RoleGate,
};

pub const MAX_LOGS: usize = 16;
pub const MAX_MESSAGE_CHARS: usize = 256;

#[must_use]
pub fn bounded_message(message: &str) -> String {
    message
        .chars()
        .filter(|ch| !ch.is_control())
        .take(MAX_MESSAGE_CHARS)
        .collect()
}

pub fn push_recent_logs(recent: &mut VecDeque<String>, logs: impl IntoIterator<Item = String>) {
    for message in logs {
        if recent.len() == MAX_LOGS {
            recent.pop_front();
        }
        recent.push_back(bounded_message(&message));
    }
}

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

pub type MarketResolverFn = dyn Fn(&str) -> Option<InstrumentId> + Send + Sync;
pub type MarketResolver = Arc<MarketResolverFn>;

impl HistoricalInputs {
    /// Return the price and its visibility time. L2 orders still use the
    /// executable side of the quote, not the midpoint.
    #[must_use]
    pub fn reference_price(&self, cache: &Cache, id: InstrumentId) -> Option<(Price, u64)> {
        if self.has_quotes() {
            let q = cache.quote(&id)?;
            return Some((cache.price(&id, PriceType::Mid)?, q.ts_init.as_u64()));
        }
        if self.trades {
            let tick = cache.trade(&id)?;
            return Some((tick.price, tick.ts_init.as_u64()));
        }
        let bt = self.execution_bar()?;
        if bt.instrument_id() != id {
            return None;
        }
        let bar = cache.bar(&bt)?;
        (bar.ts_event <= bar.ts_init).then_some((bar.close, bar.ts_init.as_u64()))
    }

    fn visible_price(&self, cache: &Cache, id: InstrumentId, now_ns: u64) -> Option<(Price, u64)> {
        self.reference_price(cache, id)
            .filter(|(_, visible)| *visible <= now_ns)
    }

    /// An internal zero-spread reference for the historical price guard.
    /// It never enters Cache, the data engine, the exchange or a strategy.
    pub(crate) fn risk_reference(
        &self,
        cache: &Cache,
        id: InstrumentId,
        now_ns: u64,
    ) -> OrderBookFreshness {
        let quote = if self.has_quotes() {
            cache
                .quote(&id)
                .copied()
                .filter(|q| q.ts_init.as_u64() <= now_ns)
        } else {
            self.visible_price(cache, id, now_ns)
                .map(|(price, visible)| {
                    let zero = Quantity::zero(0);
                    QuoteTick::new(id, price, price, zero, zero, visible.into(), visible.into())
                })
        };
        OrderBookFreshness::healthy(quote, now_ns)
    }
}

/// Transport-agnostic backtest/replay strategy state machine shared across `velod` and `velo-backtest`.
pub struct BacktestStrategyCore {
    strategy_id: StrategyId,
    instrument: InstrumentAny,
    instruments: Vec<InstrumentAny>,
    role_gate: Option<RoleGate>,
    market_resolver: Option<MarketResolver>,
    market_streams: Option<Arc<MarketStreams>>,
    recent_logs: VecDeque<String>,
    pending_startup_commands: Vec<BufferedStrategyCommand>,
}

impl fmt::Debug for BacktestStrategyCore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BacktestStrategyCore")
            .field("strategy_id", &self.strategy_id)
            .field("instruments", &self.instruments.len())
            .field("role_gate", &self.role_gate)
            .finish_non_exhaustive()
    }
}

impl BacktestStrategyCore {
    #[must_use]
    pub fn new(strategy_id: StrategyId, instrument: InstrumentAny) -> Self {
        Self::new_multi(strategy_id, vec![instrument])
    }

    #[must_use]
    pub fn new_multi(strategy_id: StrategyId, instruments: Vec<InstrumentAny>) -> Self {
        let instrument = instruments
            .first()
            .cloned()
            .expect("strategy must bind at least one instrument");
        Self {
            strategy_id,
            instrument,
            instruments,
            role_gate: None,
            market_resolver: None,
            market_streams: None,
            recent_logs: VecDeque::new(),
            pending_startup_commands: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_role_gate(mut self, gate: Option<RoleGate>) -> Self {
        self.role_gate = gate;
        self
    }

    #[must_use]
    pub fn with_market_resolver(mut self, resolver: Option<MarketResolver>) -> Self {
        self.market_resolver = resolver;
        self
    }

    pub fn configure_market_streams(&mut self, streams: Arc<MarketStreams>) {
        self.market_streams = Some(streams);
    }

    #[must_use]
    pub fn role_gate(&self) -> Option<&RoleGate> {
        self.role_gate.as_ref()
    }

    #[must_use]
    pub fn market_resolver(&self) -> Option<&MarketResolver> {
        self.market_resolver.as_ref()
    }

    pub fn instrument_for(&self, id: InstrumentId) -> Option<&InstrumentAny> {
        self.instruments.iter().find(|inst| inst.id() == id)
    }

    fn resolve_trade_instrument(
        &self,
        trade: &StrategyTrade,
    ) -> Result<&InstrumentAny, CommandError> {
        match trade.target() {
            Some(id) => self.instrument_for(id).ok_or_else(|| {
                CommandError::new(
                    "unauthorized_instrument",
                    "Target outside the trading binding",
                )
            }),
            None => Ok(&self.instrument),
        }
    }

    pub fn plan_fire_and_forget_trades(
        &self,
        actions: Vec<StrategyTradeAction>,
        cache: Option<&Cache>,
        ts_event_ns: u64,
    ) -> (Vec<BufferedStrategyCommand>, Vec<StrategyExecutionEvent>) {
        let (mut commands, mut denials) = (Vec::new(), Vec::new());
        for action in actions {
            if matches!(action.trade, StrategyTrade::CancelAllOwned {}) {
                commands.push(BufferedStrategyCommand::CancelAllOwnedOrders);
                continue;
            }
            let target_id = action
                .trade
                .target()
                .unwrap_or_else(|| self.instrument.id());
            let planned = self
                .resolve_trade_instrument(&action.trade)
                .and_then(|inst| {
                    let opening = action.trade.is_opening();
                    if let Some(gate) = &self.role_gate {
                        gate.check(inst.id(), opening, ts_event_ns)?;
                    }
                    let cmds = plan_backtest_trades_for_inputs(
                        self.strategy_id,
                        inst,
                        action.trade,
                        cache,
                        ts_event_ns,
                        self.market_streams.as_ref().and_then(|s| s.get(&inst.id())),
                    )?;
                    let Some(gate) = &self.role_gate else {
                        return Ok(cmds);
                    };
                    let mut out = Vec::with_capacity(cmds.len());
                    for cmd in cmds {
                        match &cmd {
                            BufferedStrategyCommand::SubmitOrder { order, .. } => {
                                let lease =
                                    gate.lease(inst.id(), !order.is_reduce_only(), ts_event_ns)?;
                                out.push(BufferedStrategyCommand::Leased {
                                    lease,
                                    command: Box::new(cmd),
                                });
                            }
                            BufferedStrategyCommand::SubmitOrderList { orders, .. } => {
                                let lease = gate.lease(
                                    inst.id(),
                                    orders.iter().any(|o| !o.is_reduce_only()),
                                    ts_event_ns,
                                )?;
                                out.push(BufferedStrategyCommand::Leased {
                                    lease,
                                    command: Box::new(cmd),
                                });
                            }
                            _ => out.push(cmd),
                        }
                    }
                    Ok(out)
                });
            match planned {
                Ok(mut planned) => commands.append(&mut planned),
                Err(err) => denials.push(synthetic_order_denied(
                    self.strategy_id,
                    target_id,
                    &action.cloid,
                    &err,
                    ts_event_ns,
                )),
            }
        }
        (commands, denials)
    }

    pub fn answer_query(
        &self,
        query: StrategyQuery,
        cache: Option<&Cache>,
    ) -> Result<Value, CommandError> {
        answer_backtest_query_with_resolver(
            &self.instruments,
            query,
            cache,
            self.market_resolver.as_deref(),
        )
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
    pub fn push_logs(&mut self, logs: impl IntoIterator<Item = String>) {
        push_recent_logs(&mut self.recent_logs, logs);
    }
    #[must_use]
    pub fn recent_logs(&self) -> Vec<String> {
        self.recent_logs.iter().cloned().collect()
    }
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

#[must_use]
pub fn synthetic_order_denied(
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    cloid: &str,
    err: &CommandError,
    ts_ns: u64,
) -> StrategyExecutionEvent {
    let cid = ClientOrderId::from(if cloid.is_empty() {
        "VELO-DENIED"
    } else {
        cloid
    });
    StrategyExecutionEvent::OrderDenied(OrderDenied::new(
        TraderId::from("TRADER-VELO"),
        strategy_id,
        instrument_id,
        cid,
        format!("{}: {}", err.code, err.message).into(),
        UUID4::new(),
        ts_ns.into(),
        ts_ns.into(),
    ))
}

#[must_use]
pub fn rejections_to_order_denied(
    strategy_id: StrategyId,
    _instrument_id: InstrumentId,
    rejections: &[BacktestCommandRejection],
    ts_ns: u64,
) -> Vec<StrategyExecutionEvent> {
    rejections
        .iter()
        .flat_map(|rej| {
            rej.client_order_ids.iter().map(move |cid| {
                synthetic_order_denied(
                    strategy_id,
                    rej.instrument_id,
                    cid.as_str(),
                    &rej.error,
                    ts_ns,
                )
            })
        })
        .collect()
}

pub fn plan_backtest_trades(
    strategy_id: StrategyId,
    instrument: &InstrumentAny,
    trade: StrategyTrade,
    cache: Option<&Cache>,
    ts_event_ns: u64,
) -> Result<Vec<BufferedStrategyCommand>, CommandError> {
    plan_backtest_trades_for_inputs(strategy_id, instrument, trade, cache, ts_event_ns, None)
}

fn plan_backtest_trades_for_inputs(
    strategy_id: StrategyId,
    instrument: &InstrumentAny,
    trade: StrategyTrade,
    cache: Option<&Cache>,
    ts_event_ns: u64,
    inputs: Option<&HistoricalInputs>,
) -> Result<Vec<BufferedStrategyCommand>, CommandError> {
    let inst_id = instrument.id();
    let (quote, mark_price) = match inputs {
        Some(inputs) if !inputs.has_quotes() => (
            None,
            cache
                .and_then(|c| inputs.visible_price(c, inst_id, ts_event_ns))
                .map(|(px, _)| px),
        ),
        _ => (
            cache
                .and_then(|c| c.quote(&inst_id).copied())
                .filter(|q| q.ts_init.as_u64() <= ts_event_ns),
            None,
        ),
    };
    let (avail_balance, open_pos, position_id) = cache
        .map(|c| {
            let bal = c
                .account_for_venue(&inst_id.venue)
                .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                .map(|m| m.as_decimal());
            let pos = c
                .positions_open(None, Some(&inst_id), Some(&strategy_id), None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero())
                .map(|p| {
                    let side = match p.side {
                        PositionSide::Short => OrderSide::Sell,
                        _ => OrderSide::Buy,
                    };
                    ((side, p.quantity.as_decimal().abs()), p.id)
                });
            pos.map_or((bal, None, None), |(qty, pid)| (bal, Some(qty), Some(pid)))
        })
        .unwrap_or((None, None, None));

    let planned = OrderPlanner::plan_strategy_trade(
        &trade,
        &PlanContext {
            trader_id: TraderId::from("TRADER-BT"),
            strategy_id,
            instrument,
            quote,
            mark_price,
            available_quote_balance: avail_balance,
            open_position_qty: open_pos,
            ts_init: ts_event_ns.into(),
        },
    )?;

    let check_owned = |cid: &ClientOrderId| -> Result<(), CommandError> {
        if let Some(c) = cache
            && c.order(cid)
                .is_none_or(|o| o.instrument_id() != inst_id || o.strategy_id() != strategy_id)
        {
            return Err(CommandError::new(
                "order_not_owned",
                "Order outside the strategy binding",
            ));
        }
        Ok(())
    };
    let make_cancel = |cid: ClientOrderId| -> Result<BufferedStrategyCommand, CommandError> {
        check_owned(&cid)?;
        Ok(BufferedStrategyCommand::CancelOrder {
            receipt: Default::default(),
            instrument_id: inst_id,
            client_order_id: cid,
        })
    };
    let make_modify =
        |cid: ClientOrderId, price, rem_qty| -> Result<BufferedStrategyCommand, CommandError> {
            check_owned(&cid)?;
            let (quantity, price) = resolve_amendment(cache, cid, price, rem_qty)?;
            Ok(BufferedStrategyCommand::ModifyOrder {
                receipt: Default::default(),
                instrument_id: inst_id,
                client_order_id: cid,
                quantity,
                price,
                trigger_price: None,
            })
        };

    match planned {
        PlannedStrategyTrade::Cancel { client_order_id } => Ok(vec![make_cancel(client_order_id)?]),
        PlannedStrategyTrade::BatchCancel { client_order_ids } => {
            client_order_ids.into_iter().map(make_cancel).collect()
        }
        PlannedStrategyTrade::CancelAll => Ok(vec![BufferedStrategyCommand::CancelAllOrders {
            instrument_id: inst_id,
        }]),
        PlannedStrategyTrade::CancelAllOwned => {
            Ok(vec![BufferedStrategyCommand::CancelAllOwnedOrders])
        }
        PlannedStrategyTrade::Amend {
            client_order_id,
            price,
            remaining_quantity,
            ..
        } => Ok(vec![make_modify(
            client_order_id,
            price,
            remaining_quantity,
        )?]),
        PlannedStrategyTrade::BatchModify { legs, .. } => {
            let mut updates = Vec::with_capacity(legs.len());
            for l in legs {
                check_owned(&l.client_order_id)?;
                let (qty, price) =
                    resolve_amendment(cache, l.client_order_id, l.price, l.remaining_quantity)?;
                updates.push((l.client_order_id, qty, price, None));
            }
            Ok(vec![BufferedStrategyCommand::BatchModify {
                instrument_id: inst_id,
                updates,
            }])
        }
        PlannedStrategyTrade::Submit(sub) => match *sub {
            PlannedSubmission::Single {
                mut order,
                params,
                risk,
            } => {
                apply_replay_market_limit(&mut order, params.as_ref(), instrument)?;
                Ok(vec![BufferedStrategyCommand::SubmitOrder {
                    position_id: order.is_reduce_only().then_some(position_id).flatten(),
                    order,
                    params,
                    risk,
                }])
            }
            PlannedSubmission::List {
                mut orders,
                params,
                risk,
            } => {
                for order in &mut orders {
                    apply_replay_market_limit(order, params.as_ref(), instrument)?;
                }
                Ok(vec![BufferedStrategyCommand::SubmitOrderList {
                    position_id: orders
                        .iter()
                        .any(|o| o.is_reduce_only() && o.parent_order_id().is_none())
                        .then_some(position_id)
                        .flatten(),
                    orders,
                    params,
                    risk,
                }])
            }
        },
    }
}

/// The simulated exchange forwards orders without submission params to the
/// matcher. Encode each approved boundary as the same IOC limit used on wire.
fn apply_replay_market_limit(
    order: &mut OrderAny,
    params: Option<&Params>,
    instrument: &InstrumentAny,
) -> Result<(), CommandError> {
    if !matches!(order, OrderAny::Market(_)) {
        return Ok(());
    }
    let mut init = order.init_event().clone();
    let bound = approved_order_price(params, init.client_order_id.as_str())
        .ok_or_else(|| CommandError::new("invalid_input", "Missing market order price bound"))?;
    init.price = Some(
        Price::from_decimal_dp(bound, instrument.price_precision())
            .map_err(|e| CommandError::new("invalid_input", e.to_string()))?,
    );
    init.order_type = OrderType::Limit;
    init.time_in_force = TimeInForce::Ioc;
    *order = OrderAny::Limit(
        LimitOrder::try_from(init)
            .map_err(|e| CommandError::new("invalid_input", e.to_string()))?,
    );
    Ok(())
}

fn resolve_amendment(
    cache: Option<&Cache>,
    cid: ClientOrderId,
    price: Option<Price>,
    remaining: Option<Quantity>,
) -> Result<(Option<Quantity>, Option<Price>), CommandError> {
    let Some(cache) = cache else {
        return Ok((remaining, price));
    };
    let order = cache
        .order(&cid)
        .ok_or_else(|| CommandError::new("order_not_found", format!("Order {cid} not found")))?;
    let plan = OrderPlanner::resolve_amendment(&order, price, remaining)?;
    Ok((Some(plan.total), plan.price))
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
    answer_backtest_query_with_resolver(instruments, query, cache, None)
}

pub fn answer_backtest_query_with_resolver(
    instruments: &[InstrumentAny],
    query: StrategyQuery,
    cache: Option<&Cache>,
    resolver: Option<&MarketResolverFn>,
) -> Result<Value, CommandError> {
    answer_backtest_query_with_risk(instruments, query, cache, resolver, None)
}

pub fn answer_backtest_query_with_risk(
    instruments: &[InstrumentAny],
    query: StrategyQuery,
    cache: Option<&Cache>,
    resolver: Option<&MarketResolverFn>,
    risk_status: Option<&RiskStatus>,
) -> Result<Value, CommandError> {
    if let StrategyQuery::ResolveMarket { instrument } = query {
        let resolved = resolver
            .and_then(|f| f(&instrument))
            .filter(|id| instruments.iter().any(|i| i.id() == *id))
            .or_else(|| {
                instruments
                    .iter()
                    .find(|i| validate_historical_instrument(i, &instrument).is_ok())
                    .map(Instrument::id)
            })
            .ok_or_else(|| {
                CommandError::new(
                    "unknown_instrument",
                    format!("Unknown or unbound instrument '{instrument}'"),
                )
            })?;
        return Ok(Value::String(resolved.to_string()));
    }
    let primary = instruments
        .first()
        .ok_or_else(|| CommandError::new("unknown_instrument", "No bound instrument"))?;
    let instrument = match query.instrument_id() {
        Some(id) => instruments.iter().find(|i| i.id() == id).ok_or_else(|| {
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
    let selected = if let Some(sel) = selector {
        instruments
            .iter()
            .find(|i| validate_historical_instrument(i, sel).is_ok())
            .ok_or_else(|| {
                validate_historical_instrument(primary, sel)
                    .expect_err("selector failed primary check")
            })?
    } else {
        instrument
    };
    let account_id = || {
        cache
            .and_then(|c| c.account_for_venue(&selected.id().venue).map(|a| a.id()))
            .unwrap_or_else(|| AccountId::from("SIM-001"))
    };
    let filter_id = selector.map(|_| selected.id());
    let has_inst = |id: InstrumentId| instruments.iter().any(|i| i.id() == id);

    let mut data = match query {
        StrategyQuery::Instrument { .. } => serde_json::to_value(instrument_to_info(selected)),
        StrategyQuery::Instruments { .. } => serde_json::to_value(InstrumentPage {
            page: 1,
            page_size: 50,
            total: instruments.len() as u32,
            instruments: instruments.iter().map(instrument_to_info).collect(),
        }),
        StrategyQuery::Quote { .. } => {
            let q = cache
                .and_then(|c| c.quote(&selected.id()).copied())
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
                    let q = c.quote(&selected.id()).copied();
                    capture_book_snapshot(c, selected.id(), d, q.as_ref())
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
                .and_then(|c| c.account_for_venue(&selected.id().venue))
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
                    UUID4::new(),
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
                    c.positions_open(None, filter_id.as_ref(), None, None, None)
                        .into_iter()
                        .filter(|p| has_inst(p.instrument_id))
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
            let acc_id = account_id();
            let orders: Vec<OrderStatusReport> = cache
                .map(|c| {
                    c.orders_open(None, filter_id.as_ref(), None, None, None)
                        .into_iter()
                        .filter(|o| has_inst(o.instrument_id()))
                        .filter_map(|o| order_to_status_report(&o, acc_id))
                        .collect()
                })
                .unwrap_or_default();
            serde_json::to_value(orders)
        }
        StrategyQuery::Order { id, .. } => {
            let acc_id = account_id();
            let found = cache.and_then(|c| {
                if let Some(o) = c.order(&ClientOrderId::from(id.as_str())) {
                    return order_to_status_report(&o, acc_id);
                }
                let vid = VenueOrderId::from(id.as_str());
                c.orders(None, None, None, None, None)
                    .into_iter()
                    .find(|o| o.venue_order_id() == Some(vid))
                    .and_then(|o| order_to_status_report(&o, acc_id))
            });
            serde_json::to_value(found)
        }
        StrategyQuery::Fills { from_ms, to_ms, .. } => {
            validate_query_range(from_ms, to_ms)?;
            let mut fills = Vec::new();
            if let Some(c) = cache {
                for order in c.orders(None, filter_id.as_ref(), None, None, None) {
                    if !has_inst(order.instrument_id()) {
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
            funding_unsettled: false,
            execution_connected: true,
            last_error: None,
            nuke_task: None,
            execution_health: None,
        }),
        StrategyQuery::Risk => {
            serde_json::to_value(risk_status.cloned().unwrap_or_else(|| RiskStatus {
                max_adverse_price_bps: Some(DEFAULT_MAX_ADVERSE_PRICE_BPS),
                max_spread_bps: Some(DEFAULT_MAX_SPREAD_BPS),
                ..RiskStatus::default()
            }))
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

pub(crate) fn order_to_status_report_at(
    order: &OrderAny,
    default_account: AccountId,
    ts_init: UnixNanos,
) -> OrderStatusReport {
    let venue_oid = order
        .venue_order_id()
        .unwrap_or_else(|| VenueOrderId::from(order.client_order_id().as_str()));
    let mut report = OrderStatusReport::new(
        order.account_id().unwrap_or(default_account),
        order.instrument_id(),
        Some(order.client_order_id()),
        venue_oid,
        Some(order.order_side()),
        order.order_type(),
        order.time_in_force(),
        order.status(),
        order.quantity(),
        order.filled_qty(),
        order.init_event().ts_event,
        order.ts_last(),
        ts_init,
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
    report
}

#[must_use]
pub fn order_to_status_report(
    order: &OrderAny,
    default_account: AccountId,
) -> Option<OrderStatusReport> {
    Some(order_to_status_report_at(
        order,
        default_account,
        UnixNanos::default(),
    ))
}

#[must_use]
pub fn instrument_to_info(inst: &InstrumentAny) -> InstrumentInfo {
    let raw_sym = inst.raw_symbol();
    let raw = raw_sym.as_str();
    let product = if raw.starts_with('#') {
        MarketProduct::Outcome
    } else if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
        if raw.contains(':') {
            MarketProduct::Hip3
        } else {
            MarketProduct::Perpetual
        }
    } else {
        MarketProduct::Spot
    };
    InstrumentInfo {
        symbol: raw.to_owned(),
        instrument: inst.id(),
        product,
        price_increment: inst.price_increment(),
        size_increment: inst.size_increment(),
    }
}

pub fn validate_order_id(id: &str) -> Result<(), CommandError> {
    if id.is_empty() || id.len() > 64 {
        return Err(CommandError::new(
            "invalid_argument",
            "Expected a valid venue or client order ID",
        ));
    }
    Ok(())
}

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

pub use velo_command::strategy::normalize_strategy_data;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backtest_host::return_stats_tests::test_perp_instrument;
    use nautilus_model::{
        data::{Bar, BarType, TradeTick},
        enums::AggressorSide,
        identifiers::TradeId,
        types::Currency,
    };

    #[test]
    fn sell_market_bracket_keeps_its_floor_and_native_contingencies() {
        let inst = test_perp_instrument("BTC-USD-PERP.HYPERLIQUID", Currency::USDC());
        let id = inst.id();
        let mut cache = Cache::default();
        cache
            .add_quote(QuoteTick::new(
                id,
                Price::from("50000.00"),
                Price::from("50001.00"),
                Quantity::from("1.0000"),
                Quantity::from("1.0000"),
                10.into(),
                10.into(),
            ))
            .unwrap();
        let trade = StrategyTrade::Market {
            instrument_id: id,
            side: OrderSide::Sell,
            amount: "0.01".into(),
            slippage_bps: Some(1),
            sl: Some("51000".into()),
            tp: Some("49000".into()),
            reduce_only: false,
            ttl_ms: None,
            client_order_id: Some("SELL-1".into()),
        };
        let BufferedStrategyCommand::SubmitOrderList { orders, risk, .. } = plan_backtest_trade(
            StrategyId::from("VELO-TEST-1"),
            &inst,
            trade,
            Some(&cache),
            10,
        )
        .unwrap() else {
            panic!("expected a market bracket");
        };
        assert_eq!(orders.len(), 3);
        let entry = &orders[0];
        assert_eq!(entry.order_type(), OrderType::Limit);
        assert_eq!(entry.time_in_force(), TimeInForce::Ioc);
        assert_eq!(entry.price(), Some(Price::from("49995.00")));
        assert_eq!(entry.client_order_id(), ClientOrderId::from("SELL-1"));
        assert!(!risk[0].is_resting_limit);
        assert_eq!(risk[0].price, Price::from("50000.00"));
        for child in &orders[1..] {
            assert_eq!(child.parent_order_id(), Some(entry.client_order_id()));
            assert_eq!(child.order_list_id(), entry.order_list_id());
            assert!(child.is_reduce_only());
            assert!(child.trigger_price().is_some());
        }
    }

    #[test]
    fn history_uses_only_the_selected_visible_execution_price() {
        let inst = test_perp_instrument("BTC-USD-PERP.HYPERLIQUID", Currency::USDC());
        let id = inst.id();
        let minute = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let hour = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-HOUR-LAST-EXTERNAL");
        let mut inputs = HistoricalInputs {
            bars: vec![hour, minute],
            ..Default::default()
        };
        let mut cache = Cache::default();
        let closed = |bt, px, visible: u64| {
            Bar::new(
                bt,
                px,
                px,
                px,
                px,
                Quantity::from("2.0000"),
                10.into(),
                visible.into(),
            )
        };
        cache
            .add_bar(closed(hour, Price::from("96.00"), 10))
            .unwrap();
        assert!(inputs.reference_price(&cache, id).is_none());
        let close = Price::from("100.00");
        cache.add_bar(closed(minute, close, 13)).unwrap();
        assert!(inputs.risk_reference(&cache, id, 12).quote.is_none());
        assert_eq!(
            inputs
                .risk_reference(&cache, id, 13)
                .quote
                .unwrap()
                .bid_price,
            close
        );

        let mut core = BacktestStrategyCore::new(StrategyId::from("VELO-TEST-1"), inst);
        core.configure_market_streams(Arc::new([(id, inputs.clone())].into()));
        let plan = |now| {
            let action = StrategyTradeAction {
                cloid: "test".into(),
                trade: StrategyTrade::Market {
                    instrument_id: id,
                    side: OrderSide::Buy,
                    amount: "1.0000".into(),
                    slippage_bps: None,
                    sl: None,
                    tp: None,
                    reduce_only: false,
                    ttl_ms: None,
                    client_order_id: None,
                },
            };
            core.plan_fire_and_forget_trades(vec![action], Some(&cache), now)
        };
        assert_eq!(plan(12).1.len(), 1);
        let (commands, denials) = plan(13);
        assert!(denials.is_empty());
        let [BufferedStrategyCommand::SubmitOrder { order, risk, .. }] = commands.as_slice() else {
            panic!("expected a single market order");
        };
        assert_eq!(risk[0].price, close);
        assert_eq!(order.price(), Some(Price::from("100.50")));
        assert_eq!(order.time_in_force(), TimeInForce::Ioc);
        let query = StrategyQuery::Quote { instrument_id: id };
        assert_eq!(
            core.answer_query(query, Some(&cache)).unwrap_err().code,
            "market_data_unavailable"
        );

        inputs.trades = true;
        assert!(inputs.reference_price(&cache, id).is_none());
        let print = Price::from("101.00");
        cache
            .add_trade(TradeTick::new(
                id,
                print,
                Quantity::from("1.0000"),
                AggressorSide::Buy,
                TradeId::from("1"),
                14.into(),
                14.into(),
            ))
            .unwrap();
        assert_eq!(inputs.reference_price(&cache, id), Some((print, 14)));
        inputs.l2 = true;
        assert!(inputs.reference_price(&cache, id).is_none());
    }
}
