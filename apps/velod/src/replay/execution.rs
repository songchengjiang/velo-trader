use std::{
    cell::RefCell,
    collections::HashMap,
    rc::Rc,
    sync::{Arc, Mutex},
};

use engine_dylib::hyperliquid::{
    DEFAULT_MARKET_SLIPPAGE_BPS, HYPERLIQUID_POST_ONLY_WOULD_MATCH, TestnetOrder,
    market_order_price, validate_order_price,
};
use nautilus_common::{cache::Cache, clock::VirtualClock};
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::{AccountAny, MarginAccount},
    data::{OrderBookDeltas, QuoteTick},
    enums::{
        AccountType, BookType, LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType,
        PriceType, TimeInForce,
    },
    events::{
        AccountState, OrderAccepted, OrderCanceled, OrderEventAny, OrderFilled, OrderRejected,
        OrderSubmitted,
    },
    fees::calculate_maker_taker_commission,
    identifiers::{AccountId, ClientOrderId, PositionId, StrategyId, TradeId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orderbook::OrderBook,
    orders::{LimitOrder, MarketOrder, Order as _, OrderAny},
    position::Position,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use nautilus_portfolio::manager::AccountsManager;
use rust_decimal::Decimal;
use tokio::sync::mpsc;
use velo_command::{
    dsl::{Action, CompiledCommand},
    protocol::{
        CancelBatchItem, CancelBatchResult, CancelBatchStatus, CancelResult, CommandError,
        ExchangeResult, PositionDetails, RiskStatus,
    },
    strategy::StrategyExecutionEvent,
};

use crate::{
    command::invalid,
    execution::{explicit_order_quantity, prepare_order_with},
    journal::{RiskLimits, StrategyOrderOwner},
    live::strategy_execution::{
        StrategyExecution, apply_position, fill_event, stable_id, trader_id,
    },
    reporting::{Report, Reports},
    risk,
};

// Recorded L2 has no fee tier or maker queue. Every simulated execution takes visible liquidity.
const TAKER_FEE: Decimal = Decimal::from_parts(5, 0, 0, false, 4);
const RECEIPT_LIMIT: usize = 40;

pub(crate) struct SimVenue {
    instrument: Arc<InstrumentAny>,
    account_id: AccountId,
    risk_limits: RiskLimits,
    job: u64,
    reports: Reports,
    state: Mutex<State>,
}

struct State {
    active: bool,
    risk_paused: bool,
    latest: Option<(u64, QuoteTick)>,
    orders: Vec<Order>,
    fills: Vec<FillReport>,
    account: MarginAccount,
    position: Option<Position>,
    book: OrderBook,
    projection: StrategyExecution,
}

struct Order {
    model: OrderAny,
    venue_id: VenueOrderId,
    submitted: u64,
    resting: bool,
    execution_bound: Price,
    owner: Option<StrategyOrderOwner>,
}

impl SimVenue {
    pub(super) fn new(
        job: u64,
        instrument: Arc<InstrumentAny>,
        initial: Money,
        risk_limits: RiskLimits,
        reports: Reports,
    ) -> Self {
        let account_id = AccountId::new(format!("HYPERLIQUID-SIM{job}"));
        let time = UnixNanos::default();
        let balance = AccountBalance::new(initial, Money::zero(initial.currency), initial);
        let account = MarginAccount::new(account_state(account_id, balance, vec![], time), true);
        let book = OrderBook::new(instrument.id(), BookType::L2_MBP);
        Self {
            instrument,
            account_id,
            risk_limits,
            job,
            reports,
            state: Mutex::new(State {
                active: true,
                risk_paused: false,
                latest: None,
                orders: Vec::new(),
                fills: Vec::new(),
                account,
                position: None,
                book,
                projection: StrategyExecution::default(),
            }),
        }
    }

    pub(crate) fn subscribe(&self, id: StrategyId) -> mpsc::Receiver<StrategyExecutionEvent> {
        self.state
            .lock()
            .expect("replay execution poisoned")
            .projection
            .subscribe(id, self.instrument.id())
    }

    fn account_snapshot(&self, state: &State) -> Result<AccountState, CommandError> {
        let cash = cash(&state.account);
        let mark = state.mark()?;
        let pnl = unrealized(state.position.as_ref(), mark)?;
        let equity = cash
            .checked_add(pnl)
            .ok_or_else(|| invalid("Replay equity overflow"))?;
        let mut account = state.account.clone();
        let margin = self.position_margin(&account, state.position.as_ref(), mark)?;
        if !margin.is_zero() {
            account.update_margin(MarginBalance::new(margin, Money::zero(cash.currency), None));
        }
        Ok(account_state(
            self.account_id,
            account.balance_locking_margins(equity),
            account.account_margins.values().copied().collect(),
            state.time(),
        ))
    }

    pub(super) fn summary(&self) -> Result<serde_json::Value, CommandError> {
        let state = self.state.lock().expect("replay execution poisoned");
        let cash = cash(&state.account);
        let initial = state.account.balances_starting[&cash.currency];
        let realized = cash
            .checked_sub(initial)
            .ok_or_else(|| invalid("Realized PnL overflow"))?;
        Ok(serde_json::json!({
            "account": self.account_snapshot(&state)?,
            "net_realized_pnl": realized,
            "unrealized_pnl": unrealized(state.position.as_ref(), state.mark()?)?,
            "commission": state.account.commission(&cash.currency).unwrap_or_else(|| Money::zero(cash.currency)),
        }))
    }

    pub(crate) fn position_details(&self) -> Result<ExchangeResult, CommandError> {
        let state = self.state.lock().expect("replay execution poisoned");
        let Some(position) = &state.position else {
            return Ok(ExchangeResult::PositionDetails(vec![]));
        };
        let mark = state.mark()?;
        Ok(ExchangeResult::PositionDetails(vec![PositionDetails {
            position: position_report(position, state.time()),
            mark_price: Some(mark),
            unrealized_pnl: Some(unrealized(Some(position), mark)?),
            margin_used: Some(self.position_margin(&state.account, Some(position), mark)?),
            leverage: Some(1),
            mode: Some(velo_command::dsl::MarginMode::Cross),
        }]))
    }

    fn position_margin(
        &self,
        account: &MarginAccount,
        position: Option<&Position>,
        price: Price,
    ) -> Result<Money, CommandError> {
        position.map_or_else(
            || Ok(Money::zero(Currency::USDC())),
            |position| {
                account
                    .calculate_initial_margin(
                        self.instrument.as_ref(),
                        position.quantity,
                        price,
                        None,
                    )
                    .map_err(invalid)
            },
        )
    }

    pub(crate) fn dispatch(
        &self,
        command: &CompiledCommand,
        owner: Option<StrategyId>,
    ) -> Result<ExchangeResult, CommandError> {
        if command.edge || command.condition.is_some() || !command.dependencies.is_empty() {
            return Err(unsupported());
        }
        let mut state = self.state.lock().expect("replay execution poisoned");
        match &command.action {
            Action::Query {
                target,
                order_id,
                start_ms,
                end_ms,
                ..
            } => self.query(&state, target, order_id.as_deref(), *start_ms, *end_ms),
            Action::Halt | Action::Resume => {
                state.risk_paused = matches!(command.action, Action::Halt);
                Ok(ExchangeResult::RiskStatus(self.risk_status(&state)))
            }
            Action::Market {
                risk: false,
                stop: None,
                sl: None,
                tp: None,
                ..
            }
            | Action::Limit {
                sl: None, tp: None, ..
            } => self.submit(&mut state, command, owner),
            Action::Cancel { order_id } => {
                let index = state
                    .orders
                    .iter()
                    .position(|order| matches_id(order, order_id.as_str()))
                    .ok_or_else(|| {
                        CommandError::new(
                            "replay_order_not_found",
                            "The order does not exist in this replay job",
                        )
                    })?;
                self.cancel(&mut state, index, owner)?;
                let order = &state.orders[index];
                Ok(ExchangeResult::Cancel(CancelResult {
                    order_id: order.venue_id.to_string(),
                }))
            }
            Action::CancelAll => {
                let indices: Vec<_> = state
                    .orders
                    .iter()
                    .enumerate()
                    .filter(|(_, order)| order.is_open() && order.belongs_to(owner))
                    .map(|(index, _)| index)
                    .collect();
                let canceled = indices.len();
                let mut items = Vec::new();
                for index in indices {
                    self.cancel(&mut state, index, owner)?;
                    let order = &state.orders[index];
                    if items.len() < RECEIPT_LIMIT {
                        items.push(CancelBatchItem {
                            order_id: order.venue_id.to_string(),
                            status: CancelBatchStatus::Canceled,
                            message: None,
                        });
                    }
                }
                Ok(ExchangeResult::CancelBatch(CancelBatchResult {
                    canceled,
                    rejected: 0,
                    unknown: 0,
                    not_sent: 0,
                    items,
                }))
            }
            _ => Err(unsupported()),
        }
    }

    fn query(
        &self,
        state: &State,
        target: &str,
        id: Option<&str>,
        from: Option<u64>,
        to: Option<u64>,
    ) -> Result<ExchangeResult, CommandError> {
        Ok(match target {
            "risk" => ExchangeResult::RiskStatus(self.risk_status(state)),
            "balance" | "balances" => ExchangeResult::Account(self.account_snapshot(state)?),
            "orders" => ExchangeResult::Orders(
                state
                    .orders
                    .iter()
                    .rev()
                    .filter(|order| order.is_open())
                    .take(RECEIPT_LIMIT)
                    .map(Order::report)
                    .collect(),
            ),
            "history" => ExchangeResult::OrderHistory(
                state
                    .orders
                    .iter()
                    .rev()
                    .take(RECEIPT_LIMIT)
                    .map(Order::report)
                    .collect(),
            ),
            "order" => ExchangeResult::OrderStatus(
                state
                    .orders
                    .iter()
                    .find(|order| id.is_some_and(|id| matches_id(order, id)))
                    .map(Order::report),
            ),
            "fills" => ExchangeResult::Fills(
                state
                    .fills
                    .iter()
                    .rev()
                    .filter(|fill| {
                        let time = fill.ts_event.as_millis();
                        from.is_none_or(|from| time >= from) && to.is_none_or(|to| time < to)
                    })
                    .take(RECEIPT_LIMIT)
                    .cloned()
                    .collect(),
            ),
            "positions" => ExchangeResult::Positions(
                state
                    .position
                    .iter()
                    .map(|position| position_report(position, state.time()))
                    .collect(),
            ),
            _ => return Err(unsupported()),
        })
    }

    fn risk_status(&self, state: &State) -> RiskStatus {
        RiskStatus {
            paused: state.risk_paused,
            max_order_notional: self.risk_limits.max_order_notional,
            max_market_exposure: self.risk_limits.max_market_exposure,
        }
    }

    fn admit(&self, state: &State, order: &TestnetOrder, bound: Price) -> Result<(), CommandError> {
        RiskLimits::check_openings(state.risk_paused, !order.reduce_only)
            .map_err(risk::admission_error)?;
        if order.reduce_only {
            return Ok(());
        }
        let proposed = risk::notional(order.quantity.as_decimal(), bound.as_decimal())?;
        self.risk_limits
            .check_order_notional(Some(proposed))
            .map_err(risk::admission_error)?;
        if self.risk_limits.max_market_exposure.is_some() {
            let open_orders = state
                .orders
                .iter()
                .filter(|order| order.is_open())
                .map(|order| {
                    let mut report = order.report();
                    report.price = Some(order.execution_bound);
                    report
                });
            let (open, _) = risk::value_open_orders(open_orders)?;
            let exposure = state
                .position
                .as_ref()
                .map_or(Ok(Decimal::ZERO), |position| {
                    risk::notional(position.quantity.as_decimal(), state.mark()?.as_decimal())
                })?;
            let observed = open.checked_add(exposure).ok_or_else(|| {
                CommandError::new("risk_unavailable", "Market exposure is too large")
            })?;
            // Simulated acknowledgments are synchronous and visible in this state.
            self.risk_limits
                .check_market_exposure(observed, Decimal::ZERO, proposed)
                .map_err(risk::admission_error)?;
        }
        Ok(())
    }

    fn submit(
        &self,
        state: &mut State,
        command: &CompiledCommand,
        owner: Option<StrategyId>,
    ) -> Result<ExchangeResult, CommandError> {
        if !state.active {
            return Err(CommandError::new(
                "replay_execution_closed",
                "This replay job has ended",
            ));
        }
        let (submitted, quote) = state.latest.ok_or_else(|| {
            CommandError::new("market_data_unavailable", "Wait for the first replay quote")
        })?;
        let instrument = self.instrument.as_ref();
        let spec = prepare_order_with(
            command,
            instrument,
            |side, slippage| {
                market_order_price(
                    instrument,
                    &quote,
                    side,
                    slippage,
                    DEFAULT_MARKET_SLIPPAGE_BPS,
                )
                .map_err(invalid)
            },
            |order, amount| explicit_order_quantity(instrument, order, amount),
        )?;
        let validation_error = |error: engine_dylib::hyperliquid::SubmitError| {
            CommandError::new(error.code, error.message)
        };
        spec.validate_form().map_err(validation_error)?;
        let execution_bound = validate_order_price(
            instrument,
            spec.price.expect("market and limit have a price bound"),
            "Order price",
            Some(instrument.price_precision()),
        )
        .map_err(validation_error)?;
        self.admit(state, &spec, execution_bound)?;
        let opposing = quote
            .extract_price(if spec.side == OrderSide::Buy {
                PriceType::Ask
            } else {
                PriceType::Bid
            })
            .map_err(invalid)?;
        let resting = spec.order_type == OrderType::Limit
            && match spec.side {
                OrderSide::Buy => opposing > execution_bound,
                OrderSide::Sell => opposing < execution_bound,
            };
        let seq = state.orders.len() + 1;
        let id = ClientOrderId::new(format!("0x{:016x}{:016x}", self.job, seq));
        let mut order = Order {
            model: new_order(&spec, instrument, id, owner, quote.ts_event)?,
            venue_id: VenueOrderId::new(seq.to_string()),
            submitted,
            resting,
            execution_bound,
            owner: owner.map(|strategy_id| StrategyOrderOwner {
                strategy_id,
                client_order_id: id,
                order_type: spec.order_type,
                reduce_only: spec.reduce_only,
            }),
        };
        let time = quote.ts_event;
        order
            .model
            .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                trader_id(),
                order.model.strategy_id(),
                instrument.id(),
                id,
                self.account_id,
                stable_id(&[id.as_str(), "submitted"]),
                time,
                time,
            )))
            .map_err(invalid)?;
        let reduction = state.reducible(spec.side, instrument.size_precision());
        let rejection = if spec.post_only && !resting {
            Some(HYPERLIQUID_POST_ONLY_WOULD_MATCH)
        } else if spec.reduce_only && spec.quantity > reduction {
            Some("Reduce-only order exceeds the position on that side")
        } else if self
            .preview_fill(state, &order, spec.quantity, execution_bound)?
            .is_none()
        {
            Some("Insufficient replay equity for the order")
        } else {
            None
        };
        if let Some(reason) = rejection {
            order.finish(self.account_id, OrderStatus::Rejected, reason, time)?;
        } else {
            order
                .model
                .apply(OrderEventAny::Accepted(OrderAccepted::new(
                    trader_id(),
                    order.model.strategy_id(),
                    instrument.id(),
                    id,
                    order.venue_id,
                    self.account_id,
                    stable_id(&[id.as_str(), "accepted"]),
                    time,
                    time,
                    false,
                )))
                .map_err(invalid)?;
        }
        let report = order.report();
        if let Some(owner) = &order.owner {
            state.projection.project_order(owner, &report);
        }
        state.orders.push(order);
        self.report(json_order(self.job, &report));
        Ok(ExchangeResult::Order(report))
    }

    pub(super) fn frame(
        &self,
        book: &OrderBookDeltas,
        quote: QuoteTick,
    ) -> Result<(), CommandError> {
        let mut state = self.state.lock().expect("replay execution poisoned");
        state.book.apply_deltas(book).map_err(invalid)?;
        state.latest = Some((book.sequence, quote));
        if !state.orders.iter().any(Order::is_open) {
            return Ok(());
        }
        let precision = self.instrument.size_precision();
        let mut consumed = [HashMap::new(), HashMap::new()];
        // Orders can consume a source row only after the row on which they were submitted.
        for index in 0..state.orders.len() {
            let order = &state.orders[index];
            if !order.is_open() || book.sequence <= order.submitted || order.model.is_post_only() {
                continue;
            }
            let side = order.model.order_side();
            if order.model.is_reduce_only()
                && state
                    .reducible(side, self.instrument.size_precision())
                    .is_zero()
            {
                self.finish_order(
                    &mut state,
                    index,
                    OrderStatus::Canceled,
                    "No exposure remains on the reduced side",
                )?;
                continue;
            }
            let levels = state
                .book
                .get_all_crossed_levels(side, order.execution_bound, precision);
            let mut rejected = false;
            for (price, available) in levels {
                let order = &state.orders[index];
                if order.resting && price == order.execution_bound {
                    break;
                }
                let filled = consumed[usize::from(side == OrderSide::Sell)]
                    .entry(price)
                    .or_insert_with(|| Quantity::zero(precision));
                let mut quantity = order.model.leaves_qty().min(available - *filled);
                if order.model.is_reduce_only() {
                    quantity =
                        quantity.min(state.reducible(side, self.instrument.size_precision()));
                }
                if quantity.is_zero() {
                    continue;
                }
                if !self.fill(&mut state, index, quantity, price)? {
                    rejected = true;
                    break;
                }
                *filled = *filled + quantity;
                if !state.orders[index].is_open() {
                    break;
                }
            }
            let order = &mut state.orders[index];
            if !order.is_open() {
                continue;
            }
            if rejected {
                let status = if order.model.filled_qty().is_zero() {
                    OrderStatus::Rejected
                } else {
                    OrderStatus::Canceled
                };
                self.finish_order(
                    &mut state,
                    index,
                    status,
                    "Insufficient replay equity at the execution price",
                )?;
            } else if order.model.time_in_force() == TimeInForce::Ioc {
                self.finish_order(&mut state, index, OrderStatus::Canceled, "IOC remainder")?;
            } else {
                order.resting = true;
            }
        }
        Ok(())
    }

    fn preview_fill(
        &self,
        state: &State,
        order: &Order,
        quantity: Quantity,
        price: Price,
    ) -> Result<Option<(FillReport, OrderFilled, MarginAccount, Option<Position>)>, CommandError>
    {
        let trade = TradeId::new(format!("{}-{}", self.job, state.fills.len() + 1));
        let position_id = PositionId::new(format!("{}-NET", self.account_id));
        let instrument = self.instrument.as_ref();
        let fee = calculate_maker_taker_commission(instrument, quantity, price, TAKER_FEE, None)
            .map_err(invalid)?;
        let time = state.time();
        let fill = FillReport::new(
            self.account_id,
            instrument.id(),
            order.venue_id,
            trade,
            order.model.order_side(),
            quantity,
            price,
            fee,
            LiquiditySide::Taker,
            Some(order.model.client_order_id()),
            None,
            time,
            time,
            Some(stable_id(&[self.account_id.as_str(), trade.as_str()])),
        );
        let owner = StrategyOrderOwner {
            strategy_id: order.model.strategy_id(),
            client_order_id: order.model.client_order_id(),
            order_type: order.model.order_type(),
            reduce_only: order.model.is_reduce_only(),
        };
        let mut event = fill_event(&owner, instrument, &fill, false);
        event.position_id = Some(position_id);

        // AccountsManager reads the pre-fill position. Its clock/cache stay local to the
        // synchronous venue call, while the committed Nautilus models live with the job.
        let cache = Rc::new(RefCell::new(Cache::default()));
        let mut position = state.position.as_ref().map(Position::clone_without_events);
        if let Some(previous) = &position {
            cache
                .borrow_mut()
                .add_position_without_order(previous, OmsType::Netting)
                .map_err(invalid)?;
        }
        let manager = AccountsManager::new(Rc::new(RefCell::new(VirtualClock::new())), cache);
        let (account, result) = manager.update_balances(
            AccountAny::Margin(state.account.clone()),
            instrument,
            &event,
        );
        result.map_err(invalid)?;
        let AccountAny::Margin(account) = account else {
            unreachable!("Replay uses a margin account")
        };
        apply_position(&mut position, instrument, &event, false, time, |_| {}).map_err(invalid)?;

        // Cross-margin eligibility is a venue assumption. Always permit a pure reduction,
        // even when marked equity has fallen below the position's collateral requirement.
        if quantity <= state.reducible(order.model.order_side(), instrument.size_precision()) {
            return Ok(Some((fill, event, account, position)));
        }
        let mark = state.mark()?;
        let equity = cash(&account)
            .checked_add(unrealized(position.as_ref(), mark)?)
            .ok_or_else(|| invalid("Replay equity overflow"))?;
        let margin = self.position_margin(&account, position.as_ref(), mark.max(price))?;
        Ok((equity >= margin).then_some((fill, event, account, position)))
    }

    fn fill(
        &self,
        state: &mut State,
        index: usize,
        quantity: Quantity,
        price: Price,
    ) -> Result<bool, CommandError> {
        let Some((fill, event, account, position)) =
            self.preview_fill(state, &state.orders[index], quantity, price)?
        else {
            return Ok(false);
        };
        let order = &mut state.orders[index];
        order
            .model
            .apply(OrderEventAny::Filled(event))
            .map_err(invalid)?;
        state.account = account;
        state.position = position;
        if let Some(owner) = &order.owner {
            state
                .projection
                .project_fill(owner, &self.instrument, &fill);
        }
        self.report(serde_json::json!({
            "event": "replay_fill", "job_id": self.job, "fill": fill,
            "submitted_sequence": order.submitted, "frame_sequence": state.latest.map(|(seq, _)| seq),
            "strategy_id": order.owner.as_ref().map(|owner| owner.strategy_id),
        }));
        self.report(json_order(self.job, &order.report()));
        state.fills.push(fill);
        Ok(true)
    }

    fn cancel(
        &self,
        state: &mut State,
        index: usize,
        owner: Option<StrategyId>,
    ) -> Result<(), CommandError> {
        let order = &state.orders[index];
        if !state.active || !order.is_open() || !order.belongs_to(owner) {
            return Err(CommandError::new(
                "replay_cancel_denied",
                "The order is not open or is owned by another strategy",
            ));
        }
        self.finish_order(state, index, OrderStatus::Canceled, "Canceled by command")
    }

    fn finish_order(
        &self,
        state: &mut State,
        index: usize,
        status: OrderStatus,
        reason: &str,
    ) -> Result<(), CommandError> {
        let time = state.time();
        let order = &mut state.orders[index];
        order.finish(self.account_id, status, reason, time)?;
        let report = order.report();
        if let Some(owner) = &order.owner {
            state.projection.project_order(owner, &report);
        }
        self.report(json_order(self.job, &report));
        Ok(())
    }

    pub(super) fn finish(&self) {
        let mut state = self.state.lock().expect("replay execution poisoned");
        state.active = false;
        for index in 0..state.orders.len() {
            if state.orders[index].is_open() {
                self.finish_order(&mut state, index, OrderStatus::Canceled, "Replay ended")
                    .expect("open Nautilus order can be canceled");
            }
        }
    }

    fn report(&self, payload: serde_json::Value) {
        self.reports.send(Report::Replay(payload));
    }
}

impl State {
    fn time(&self) -> UnixNanos {
        self.latest.map_or(0.into(), |(_, quote)| quote.ts_event)
    }

    fn mark(&self) -> Result<Price, CommandError> {
        self.latest.map_or(Ok(Price::zero(0)), |(_, quote)| {
            quote.extract_price(PriceType::Mid).map_err(invalid)
        })
    }

    fn reducible(&self, side: OrderSide, precision: u8) -> Quantity {
        self.position
            .as_ref()
            .filter(|position| position.is_opposite_side(side))
            .map_or_else(|| Quantity::zero(precision), |position| position.quantity)
    }
}

impl Order {
    fn is_open(&self) -> bool {
        self.model.is_open()
    }

    fn belongs_to(&self, strategy: Option<StrategyId>) -> bool {
        strategy.is_none() || self.owner.as_ref().map(|owner| owner.strategy_id) == strategy
    }

    fn report(&self) -> OrderStatusReport {
        let model = &self.model;
        let report_id = Some(stable_id(&[model.client_order_id().as_str(), "order"]));
        let mut report = model.to_order_status_report(report_id).unwrap_or_else(|| {
            // A pre-acceptance rejection has no Nautilus venue order ID. Replay's
            // receipt ID still lets users query it, as with the live adapter.
            let mut report = OrderStatusReport::new(
                model.account_id().expect("order was submitted"),
                model.instrument_id(),
                Some(model.client_order_id()),
                self.venue_id,
                Some(model.order_side()),
                model.order_type(),
                model.time_in_force(),
                model.status(),
                model.quantity(),
                model.filled_qty(),
                model.ts_init(),
                model.ts_last(),
                model.ts_init(),
                report_id,
            )
            .with_post_only(model.is_post_only())
            .with_reduce_only(model.is_reduce_only());
            report.price = model.price();
            report
        });
        // The simulated adapter receives each update at its event time.
        // Nautilus's model snapshot uses the original order creation time here.
        report.ts_init = model.ts_last();
        report.venue_position_id = None;
        report.cancel_reason = match model.last_event() {
            OrderEventAny::Canceled(event) => event.reason.map(|reason| reason.to_string()),
            OrderEventAny::Rejected(event) => Some(event.reason.to_string()),
            _ => report.cancel_reason,
        };
        report
    }

    fn finish(
        &mut self,
        account: AccountId,
        status: OrderStatus,
        reason: &str,
        time: UnixNanos,
    ) -> Result<(), CommandError> {
        let model = &mut self.model;
        let id = model.client_order_id();
        let event = if status == OrderStatus::Rejected {
            OrderEventAny::Rejected(OrderRejected::new(
                trader_id(),
                model.strategy_id(),
                model.instrument_id(),
                id,
                account,
                reason.into(),
                stable_id(&[id.as_str(), "rejected"]),
                time,
                time,
                false,
                reason == HYPERLIQUID_POST_ONLY_WOULD_MATCH,
            ))
        } else {
            let mut event = OrderCanceled::new(
                trader_id(),
                model.strategy_id(),
                model.instrument_id(),
                id,
                stable_id(&[id.as_str(), "canceled"]),
                time,
                time,
                false,
                Some(self.venue_id),
                Some(account),
                None,
            );
            event.reason = Some(reason.into());
            OrderEventAny::Canceled(event)
        };
        model.apply(event).map_err(invalid)
    }
}

fn new_order(
    spec: &TestnetOrder,
    instrument: &InstrumentAny,
    id: ClientOrderId,
    owner: Option<StrategyId>,
    ts: UnixNanos,
) -> Result<OrderAny, CommandError> {
    let trader = trader_id();
    let strategy = owner.unwrap_or_else(|| StrategyId::new("MANUAL-001"));
    let instrument = instrument.id();
    let init = stable_id(&[id.as_str(), "init"]);
    if spec.order_type == OrderType::Market {
        Ok(MarketOrder::new_checked(
            trader,
            strategy,
            instrument,
            id,
            spec.side,
            spec.quantity,
            spec.time_in_force,
            init,
            ts,
            spec.reduce_only,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .map_err(invalid)?
        .into())
    } else {
        Ok(LimitOrder::new_checked(
            trader,
            strategy,
            instrument,
            id,
            spec.side,
            spec.quantity,
            spec.price.expect("limit price"),
            spec.time_in_force,
            None,
            spec.post_only,
            spec.reduce_only,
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
            init,
            ts,
        )
        .map_err(invalid)?
        .into())
    }
}

fn cash(account: &MarginAccount) -> Money {
    account
        .base_balance_total(None)
        .expect("Replay always has a USDC balance")
}

fn unrealized(position: Option<&Position>, mark: Price) -> Result<Money, CommandError> {
    position.map_or_else(
        || Ok(Money::zero(Currency::USDC())),
        |position| position.try_unrealized_pnl(mark).map_err(invalid),
    )
}

fn account_state(
    id: AccountId,
    balance: AccountBalance,
    margins: Vec<MarginBalance>,
    ts: UnixNanos,
) -> AccountState {
    AccountState::new(
        id,
        AccountType::Margin,
        vec![balance],
        margins,
        false,
        stable_id(&[
            id.as_str(),
            "account",
            &ts.to_string(),
            &balance.total.to_string(),
            &balance.locked.to_string(),
        ]),
        ts,
        ts,
        Some(balance.currency),
    )
}

fn position_report(position: &Position, ts: UnixNanos) -> PositionStatusReport {
    PositionStatusReport::new(
        position.account_id,
        position.instrument_id,
        position.side,
        position.quantity,
        position.ts_last,
        ts,
        Some(stable_id(&[position.id.as_str(), &ts.to_string()])),
        None,
        Some(position.avg_px_open),
    )
}

fn matches_id(order: &Order, id: &str) -> bool {
    order.venue_id.as_str() == id || order.model.client_order_id().as_str() == id
}

fn unsupported() -> CommandError {
    CommandError::new(
        "unsupported_replay_command",
        "Replay supports plain market orders, GTC and IOC limits, cancel, cancel all, and balance, position, order, fill and market queries",
    )
}

fn json_order(job: u64, report: &OrderStatusReport) -> serde_json::Value {
    serde_json::json!({"event": "replay_order", "job_id": job, "order": report})
}

#[cfg(test)]
mod tests {
    use super::*;
    use velo_command::dsl::compile;
    use velo_replay::{Frame, Level};

    fn snapshot(venue: &SimVenue, sequence: u64, time_ms: u64, ask_size: Decimal) {
        let frame = Frame {
            sequence,
            time_ms,
            levels: [
                vec![Level {
                    px: Decimal::from(99),
                    sz: Decimal::ONE,
                    n: 1,
                }],
                vec![Level {
                    px: Decimal::from(100),
                    sz: ask_size,
                    n: 1,
                }],
            ],
        };
        let (book, quote) = super::super::market_data(&frame, &venue.instrument).unwrap();
        venue.frame(&book, quote).unwrap();
    }

    fn sample() -> (AccountBalance, Money, Vec<(TradeId, Quantity, u64)>) {
        let reporter = crate::reporting::Reporter::start().unwrap();
        let venue = SimVenue::new(
            1,
            Arc::new(super::super::instrument().unwrap()),
            Money::from("1000 USDC"),
            RiskLimits::default(),
            reporter.sender(),
        );
        let strategy = StrategyId::new("REPLAY-TEST");
        let mut events = venue.subscribe(strategy);
        let time = 1_704_083_259_443;
        snapshot(&venue, 24699, time, Decimal::new(10, 3));
        venue
            .dispatch(&compile("buy 0.008").unwrap(), None)
            .unwrap();
        venue
            .dispatch(&compile("limit buy 0.010 at 100").unwrap(), Some(strategy))
            .unwrap();
        {
            let state = venue.state.lock().unwrap();
            assert!(state.fills.is_empty());
            assert_eq!(state.orders[0].submitted, 24699);
        }
        snapshot(&venue, 24700, time, Decimal::new(10, 3));
        assert!(matches!(
            events.try_recv().unwrap(),
            StrategyExecutionEvent::OrderAccepted(_)
        ));
        assert!(matches!(
            events.try_recv().unwrap(),
            StrategyExecutionEvent::OrderFilled(_)
        ));
        assert!(matches!(
            events.try_recv().unwrap(),
            StrategyExecutionEvent::PositionOpened(_)
        ));
        {
            let state = venue.state.lock().unwrap();
            assert_eq!(state.fills.len(), 2);
            assert_eq!(
                state.orders[0].model.filled_qty().as_decimal(),
                Decimal::new(8, 3)
            );
            assert_eq!(
                state.orders[1].model.filled_qty().as_decimal(),
                Decimal::new(2, 3)
            );
            assert_eq!(state.orders[1].model.status(), OrderStatus::PartiallyFilled);
            assert_eq!(
                state.fills[1].ts_event.as_u64(),
                UnixNanos::from_millis(time).as_u64()
            );
        }
        snapshot(&venue, 24701, time + 1, Decimal::ONE);
        assert_eq!(
            venue.state.lock().unwrap().fills.len(),
            2,
            "touching a resting order is not a fill"
        );
        venue
            .dispatch(&compile("cancel 2").unwrap(), Some(strategy))
            .unwrap();
        let StrategyExecutionEvent::OrderCanceled(canceled) = events.try_recv().unwrap() else {
            panic!("Expected cancel callback");
        };
        assert_eq!(canceled.ts_event, UnixNanos::from_millis(time + 1));
        assert_eq!(canceled.ts_init, canceled.ts_event);
        venue
            .dispatch(&compile("sell 0.010").unwrap(), None)
            .unwrap();
        snapshot(&venue, 24702, time + 2, Decimal::ONE);
        venue
            .dispatch(&compile("limit buy 0.010 at 90").unwrap(), None)
            .unwrap();
        venue.finish();
        let state = venue.state.lock().unwrap();
        assert_eq!(
            state.orders.last().unwrap().model.status(),
            OrderStatus::Canceled
        );
        assert!(state.position.is_none());
        let balance = venue.account_snapshot(&state).unwrap().balances[0];
        let fees = state.account.commission(&Currency::USDC()).unwrap();
        assert_eq!(fees, Money::from("0.000995 USDC"));
        assert_eq!(balance.total, Money::from("999.989005 USDC"));
        (
            balance,
            fees,
            state
                .fills
                .iter()
                .map(|fill| (fill.trade_id, fill.last_qty, fill.ts_event.as_u64()))
                .collect(),
        )
    }

    #[tokio::test]
    async fn live_ingestion_and_replay_emit_the_same_order_and_position_events() {
        use crate::{
            journal::{Journal, RiskOrderIntent},
            live::tests::ReplayQueryFixture,
            local::StrategyQueries,
            market_data::MarketQuotes,
            replay::ReplayBinding,
        };
        use velo_command::{protocol::Environment, strategy::StrategyQuery};

        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::open(&directory.path().join("live.sqlite3"), "fixture").unwrap();
        let reporter = crate::reporting::Reporter::start().unwrap();
        let online = ReplayQueryFixture::start(reporter.sender()).await;
        let venue = Arc::new(SimVenue::new(
            2,
            Arc::new(super::super::instrument().unwrap()),
            Money::from("1000 USDC"),
            RiskLimits::default(),
            reporter.sender(),
        ));
        let replay_queries = StrategyQueries::new(Environment::Replay, None, None, None)
            .with_replay(ReplayBinding {
                instrument: Arc::clone(&venue.instrument),
                quotes: MarketQuotes::new(None),
                execution: Arc::clone(&venue),
                callbacks: Arc::default(),
            });
        let strategy = StrategyId::new("PARITY-001");
        let instrument = &venue.instrument;
        let mut replay_events = venue.subscribe(strategy);
        let mut live = StrategyExecution::default();
        let mut live_events = live.subscribe(strategy, instrument.id());
        let time = 1_704_083_259_443;
        snapshot(&venue, 1, time, Decimal::ONE);
        for (sequence, command) in [
            (2, "buy 0.010"),
            (3, "sell 0.004"),
            (4, "sell 0.010"),
            (5, "buy 0.004"),
            (6, "limit buy 0.010 at 90"),
        ] {
            let ExchangeResult::Order(accepted) = venue
                .dispatch(&compile(command).unwrap(), Some(strategy))
                .unwrap()
            else {
                panic!("Expected accepted order");
            };
            let id = accepted.client_order_id.unwrap();
            let venue_id = accepted.venue_order_id;
            let accepted_ms = accepted.ts_accepted.as_millis();
            journal
                .admit_risk(
                    instrument.id().to_string(),
                    vec![RiskOrderIntent {
                        cloid: id.to_string(),
                        client_order_id: id.to_string(),
                        intent: format!("strategy {strategy}: {command}"),
                        reduce_only: false,
                        order_type: accepted.order_type,
                        notional: Some(Decimal::ONE),
                    }],
                    None,
                )
                .await
                .unwrap();
            live.order(&journal, instrument, accepted, true)
                .await
                .unwrap();
            snapshot(&venue, sequence, time + sequence, Decimal::ONE);
            if sequence == 6 {
                venue
                    .dispatch(
                        &compile(&format!("cancel {venue_id}")).unwrap(),
                        Some(strategy),
                    )
                    .unwrap();
                online.set_canceled_order(
                    venue_id.as_str().parse().unwrap(),
                    id.as_str(),
                    accepted_ms,
                    time + sequence,
                );
                let query = StrategyQuery::Order {
                    id: venue_id.to_string(),
                    instrument: Some("BTC".into()),
                };
                let canceled: OrderStatusReport = serde_json::from_value(
                    replay_queries
                        .execute(instrument.id(), query.clone())
                        .await
                        .unwrap(),
                )
                .unwrap();
                let online_order: OrderStatusReport = serde_json::from_value(
                    online
                        .queries
                        .execute(instrument.id(), query)
                        .await
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(canceled.order_status, OrderStatus::Canceled);
                assert_eq!(canceled.ts_init, UnixNanos::from_millis(time + sequence));
                assert_eq!(canceled.order_status, online_order.order_status);
                assert_eq!(canceled.instrument_id, online_order.instrument_id);
                assert_eq!(canceled.venue_order_id, online_order.venue_order_id);
                assert_eq!(canceled.client_order_id, online_order.client_order_id);
                assert_eq!(canceled.order_side, online_order.order_side);
                assert_eq!(canceled.order_type, online_order.order_type);
                assert_eq!(canceled.time_in_force, online_order.time_in_force);
                assert_eq!(canceled.price, online_order.price);
                assert_eq!(canceled.quantity, online_order.quantity);
                assert_eq!(canceled.filled_qty, online_order.filled_qty);
                assert_eq!(canceled.ts_accepted, online_order.ts_accepted);
                assert_eq!(canceled.ts_last, online_order.ts_last);
                live.order(&journal, instrument, canceled, false)
                    .await
                    .unwrap();
                continue;
            }
            let fill = venue.state.lock().unwrap().fills.last().unwrap().clone();
            live.fill(&journal, instrument, fill.clone(), false)
                .await
                .unwrap();
            // Reconnect can replay private reports, but their trade IDs are already recorded.
            live.fill(&journal, instrument, fill, true).await.unwrap();
            let (equity, margin, position) = match sequence {
                2 => ("999.9945", "0.995", Some(("100", "0.010", "-0.005"))),
                3 => ("999.992302", "0.597", Some(("100", "0.006", "-0.003"))),
                4 => ("999.986807", "0.398", Some(("99", "-0.004", "-0.002"))),
                5 => ("999.984607", "0", None),
                _ => unreachable!(),
            };
            online.set_account(equity, margin, position);
            let instrument_id = instrument.id();
            let balance = StrategyQuery::Balance { instrument: None };
            let replay_account: AccountState = serde_json::from_value(
                replay_queries
                    .execute(instrument_id, balance.clone())
                    .await
                    .unwrap(),
            )
            .unwrap();
            let online_account: AccountState = serde_json::from_value(
                online
                    .queries
                    .execute(instrument_id, balance)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                replay_account.balances, online_account.balances,
                "row {sequence}"
            );
            assert_eq!(replay_account.margins.len(), online_account.margins.len());
            for (replay, live) in replay_account.margins.iter().zip(online_account.margins) {
                assert_eq!(replay.initial, live.initial);
                assert!(replay.maintenance.is_zero());
                assert_eq!(live.maintenance, live.initial);
            }
            let positions = StrategyQuery::Positions {
                instrument: Some("BTC".into()),
            };
            let replay_positions: Vec<PositionDetails> = serde_json::from_value(
                replay_queries
                    .execute(instrument_id, positions.clone())
                    .await
                    .unwrap(),
            )
            .unwrap();
            let online_positions: Vec<PositionDetails> = serde_json::from_value(
                online
                    .queries
                    .execute(instrument_id, positions)
                    .await
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(replay_positions.len(), usize::from(position.is_some()));
            assert_eq!(replay_positions.len(), online_positions.len());
            for (replay_position, online_position) in replay_positions.iter().zip(online_positions)
            {
                assert_eq!(
                    replay_position.position.position_side,
                    online_position.position.position_side
                );
                assert_eq!(
                    replay_position.position.quantity,
                    online_position.position.quantity
                );
                assert_eq!(
                    replay_position.position.avg_px_open,
                    online_position.position.avg_px_open
                );
                assert_eq!(replay_position.mark_price, online_position.mark_price);
                assert_eq!(
                    replay_position.unrealized_pnl,
                    online_position.unrealized_pnl
                );
                assert_eq!(replay_position.margin_used, online_position.margin_used);
                assert_eq!(replay_position.mode, online_position.mode);
                assert_eq!(replay_position.leverage, online_position.leverage);
            }
        }
        let drain = |rx: &mut mpsc::Receiver<_>| {
            std::iter::from_fn(|| rx.try_recv().ok())
                .map(|event| serde_json::to_value(event).unwrap())
                .collect::<Vec<_>>()
        };
        let actual = drain(&mut replay_events);
        assert_eq!(actual, drain(&mut live_events));
        assert_eq!(
            actual
                .iter()
                .map(|event| event["type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "OrderAccepted",
                "OrderFilled",
                "PositionOpened",
                "OrderAccepted",
                "OrderFilled",
                "PositionChanged",
                "OrderAccepted",
                "OrderFilled",
                "PositionClosed",
                "PositionOpened",
                "OrderAccepted",
                "OrderFilled",
                "PositionClosed",
                "OrderAccepted",
                "OrderCanceled",
            ]
        );
        let ExchangeResult::Account(balance) = venue
            .dispatch(&compile("query balance").unwrap(), None)
            .unwrap()
        else {
            panic!("Expected standard account state");
        };
        assert_eq!(balance.balances[0].total, Money::from("999.984607 USDC"));
        assert_eq!(balance.balances[0].locked, Money::zero(Currency::USDC()));
        assert_eq!(venue.summary().unwrap()["commission"], "0.00139300 USDC");
    }

    #[tokio::test]
    async fn replay_and_live_journal_admission_apply_the_same_opening_limits() {
        use crate::journal::{Journal, RiskOrderIntent, RiskSnapshot};

        let limits = RiskLimits {
            max_order_notional: Some(80.into()),
            max_market_exposure: Some(100.into()),
        };
        let directory = tempfile::tempdir().unwrap();
        let journal = Journal::open(&directory.path().join("live.sqlite3"), "fixture").unwrap();
        journal.configure_risk_limits(limits).await.unwrap();
        let reporter = crate::reporting::Reporter::start().unwrap();
        let venue = SimVenue::new(
            3,
            Arc::new(super::super::instrument().unwrap()),
            Money::from("1000 USDC"),
            limits,
            reporter.sender(),
        );
        snapshot(&venue, 1, 1_704_083_259_443, Decimal::ONE);
        venue
            .dispatch(&compile("limit buy 0.6 at 90").unwrap(), None)
            .unwrap();
        for (id, command, amount, paused, expected) in [
            (1, "limit buy 0.9 at 90", 81, false, "risk_order_limit"),
            (2, "limit buy 0.6 at 90", 54, false, "risk_market_limit"),
            (3, "limit buy 0.1 at 90", 9, true, "risk_paused"),
        ] {
            if paused {
                journal.set_risk_paused(true).await.unwrap();
                venue.dispatch(&compile("halt").unwrap(), None).unwrap();
            }
            let error = journal
                .admit_risk(
                    venue.instrument.id().to_string(),
                    vec![RiskOrderIntent {
                        cloid: format!("0x{id:032x}"),
                        client_order_id: format!("live-{id}"),
                        intent: command.into(),
                        reduce_only: false,
                        order_type: OrderType::Limit,
                        notional: Some(amount.into()),
                    }],
                    Some(RiskSnapshot {
                        baseline: 54.into(),
                        active_cloids: vec![],
                        terminal_cloids: vec![],
                        retirement_epoch: 0,
                    }),
                )
                .await
                .unwrap_err();
            assert_eq!(risk::admission_error(error).code, expected);
            let error = venue
                .dispatch(&compile(command).unwrap(), None)
                .unwrap_err();
            assert_eq!(error.code, expected);
        }
    }

    #[test]
    fn shared_depth_same_millisecond_and_explicit_cancellation_reconcile_deterministically() {
        assert_eq!(sample(), sample());
    }
}
