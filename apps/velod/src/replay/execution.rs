use std::sync::{Arc, Mutex};

use engine_dylib::hyperliquid::TestnetOrder;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::QuoteTick,
    enums::{
        AccountType, LiquiditySide, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce,
    },
    events::AccountState,
    identifiers::{AccountId, ClientOrderId, StrategyId, TradeId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::sync::mpsc;
use velo_command::{
    dsl::{Action, CompiledCommand},
    protocol::{
        CancelBatchItem, CancelBatchResult, CancelBatchStatus, CancelResult, CommandError,
        ExchangeResult, PositionDetails, ReplayBalance,
    },
    strategy::StrategyExecutionEvent,
};
use velo_replay::Frame;

use crate::{
    command::invalid,
    execution::{explicit_order_quantity, prepare_order_with},
    journal::StrategyOrderOwner,
    live::strategy_execution::{StrategyExecution, stable_id},
    reporting::{Report, Reports},
};

const TAKER_FEE: Decimal = Decimal::from_parts(5, 0, 0, false, 4);
const RECEIPT_LIMIT: usize = 40;

pub(crate) struct SimVenue {
    instrument: Arc<InstrumentAny>,
    account_id: AccountId,
    job: u64,
    reports: Reports,
    state: Mutex<State>,
}

struct State {
    active: bool,
    latest: Option<(u64, QuoteTick)>,
    orders: Vec<Order>,
    fills: Vec<FillReport>,
    ledger: Ledger,
    projection: StrategyExecution,
}

struct Order {
    report: OrderStatusReport,
    submitted: u64,
    resting: bool,
    quote_cap: Option<Decimal>,
    notional: Decimal,
    owner: Option<StrategyOrderOwner>,
}

#[derive(Clone, Default)]
struct Ledger {
    initial: Decimal,
    quantity: Decimal,
    open_value: Decimal,
    realized: Decimal,
    fees: Decimal,
    mark: Decimal,
}

impl Ledger {
    fn entry(&self) -> Decimal {
        if self.quantity.is_zero() {
            Decimal::ZERO
        } else {
            self.open_value / self.quantity.abs()
        }
    }

    fn cash(&self) -> Decimal {
        self.initial + self.realized - self.fees
    }

    fn unrealized(&self) -> Decimal {
        (self.mark - self.entry()) * self.quantity
    }

    fn balance(&self) -> ReplayBalance {
        ReplayBalance {
            initial_usdc: self.initial,
            cash_usdc: self.cash(),
            realized_pnl_usdc: self.realized,
            unrealized_pnl_usdc: self.unrealized(),
            fees_usdc: self.fees,
            equity_usdc: self.cash() + self.unrealized(),
        }
    }

    fn after_fill(&self, delta: Decimal, price: Decimal) -> (Self, Decimal) {
        let mut next = self.clone();
        let fee = (delta.abs() * price * TAKER_FEE).round_dp(Currency::USDC().precision as u32);
        next.fees += fee;
        next.quantity += delta;
        if self.quantity.is_zero() || self.quantity.is_sign_positive() == delta.is_sign_positive() {
            next.open_value += delta.abs() * price;
        } else {
            let closed = self.quantity.abs().min(delta.abs());
            let basis = if closed == self.quantity.abs() {
                self.open_value
            } else {
                self.entry() * closed
            };
            let pnl = closed * price - basis;
            next.realized += if self.quantity.is_sign_positive() {
                pnl
            } else {
                -pnl
            };
            next.open_value = self.open_value - basis + (delta.abs() - closed) * price;
        }
        (next, fee)
    }

    fn permits(&self, next: &Self, delta: Decimal, price: Decimal) -> bool {
        (self.quantity.is_sign_positive() != delta.is_sign_positive()
            && delta.abs() <= self.quantity.abs())
            || next.cash() + next.unrealized() >= next.quantity.abs() * self.mark.max(price)
    }
}

impl SimVenue {
    pub(super) fn new(
        job: u64,
        instrument: Arc<InstrumentAny>,
        initial: Option<Decimal>,
        reports: Reports,
    ) -> Self {
        Self {
            instrument,
            account_id: AccountId::new(format!("HYPERLIQUID-SIM{job}")),
            job,
            reports,
            state: Mutex::new(State {
                active: true,
                latest: None,
                orders: Vec::new(),
                fills: Vec::new(),
                ledger: Ledger {
                    initial: initial.unwrap_or_default(),
                    ..Ledger::default()
                },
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

    pub(crate) fn account_state(&self) -> Result<AccountState, CommandError> {
        let state = self.state.lock().expect("replay execution poisoned");
        let currency = Currency::USDC();
        let precision = u32::from(currency.precision);
        let equity = state.ledger.balance().equity_usdc.round_dp(precision);
        let locked = (state.ledger.quantity.abs() * state.ledger.mark)
            .round_dp(precision)
            .min(equity.max(Decimal::ZERO));
        let balance = AccountBalance::new_checked(
            Money::from_decimal_exact(equity, currency).map_err(invalid)?,
            Money::from_decimal_exact(locked, currency).map_err(invalid)?,
            Money::from_decimal_exact(equity - locked, currency).map_err(invalid)?,
        )
        .map_err(invalid)?;
        let ts = state.time();
        Ok(AccountState::new(
            self.account_id,
            AccountType::Margin,
            vec![balance],
            vec![],
            false,
            stable_id(&[self.account_id.as_str(), "account", &ts.to_string()]),
            ts,
            ts,
            Some(currency),
        ))
    }

    pub(crate) fn position_details(&self) -> Result<ExchangeResult, CommandError> {
        let state = self.state.lock().expect("replay execution poisoned");
        let position = self.position_report(&state)?;
        let mut positions = Vec::new();
        if let Some(position) = position {
            let usdc = Currency::USDC();
            positions.push(PositionDetails {
                position,
                mark_price: Some(Price::from_decimal(state.ledger.mark).map_err(invalid)?),
                unrealized_pnl: Some(
                    Money::from_decimal(state.ledger.unrealized(), usdc).map_err(invalid)?,
                ),
                margin_used: Some(
                    Money::from_decimal(state.ledger.quantity.abs() * state.ledger.mark, usdc)
                        .map_err(invalid)?,
                ),
                leverage: Some(1),
                mode: Some(velo_command::dsl::MarginMode::Cross),
            });
        }
        Ok(ExchangeResult::PositionDetails(positions))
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
                let order = &state.orders[index].report;
                Ok(ExchangeResult::Cancel(CancelResult {
                    order_id: order.venue_order_id.to_string(),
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
                    let order = &state.orders[index].report;
                    if items.len() < RECEIPT_LIMIT {
                        items.push(CancelBatchItem {
                            order_id: order.venue_order_id.to_string(),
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
            "balance" | "balances" => ExchangeResult::ReplayBalance(state.ledger.balance()),
            "orders" => ExchangeResult::Orders(
                state
                    .orders
                    .iter()
                    .rev()
                    .filter(|order| order.is_open())
                    .take(RECEIPT_LIMIT)
                    .map(|o| o.report.clone())
                    .collect(),
            ),
            "history" => ExchangeResult::OrderHistory(
                state
                    .orders
                    .iter()
                    .rev()
                    .take(RECEIPT_LIMIT)
                    .map(|o| o.report.clone())
                    .collect(),
            ),
            "order" => ExchangeResult::Order(
                state
                    .orders
                    .iter()
                    .find(|order| id.is_some_and(|id| matches_id(order, id)))
                    .ok_or_else(|| {
                        CommandError::new(
                            "replay_order_not_found",
                            "The order does not exist in this replay job",
                        )
                    })?
                    .report
                    .clone(),
            ),
            "fills" => ExchangeResult::Fills(
                state
                    .fills
                    .iter()
                    .rev()
                    .filter(|fill| {
                        let time = fill.ts_event.as_u64() / super::NANOS_PER_MILLI;
                        from.is_none_or(|from| time >= from) && to.is_none_or(|to| time < to)
                    })
                    .take(RECEIPT_LIMIT)
                    .cloned()
                    .collect(),
            ),
            "positions" => {
                ExchangeResult::Positions(self.position_report(state)?.into_iter().collect())
            }
            _ => return Err(unsupported()),
        })
    }

    fn position_report(&self, state: &State) -> Result<Option<PositionStatusReport>, CommandError> {
        let net = state.ledger.quantity;
        if net.is_zero() {
            return Ok(None);
        }
        let ts = state.time();
        Ok(Some(PositionStatusReport::new(
            self.account_id,
            self.instrument.id(),
            if net.is_sign_positive() {
                PositionSide::Long
            } else {
                PositionSide::Short
            },
            self.qty(net.abs())?,
            ts,
            ts,
            Some(stable_id(&[self.account_id.as_str(), "position"])),
            None,
            Some(state.ledger.entry()),
        )))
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
        let mut quote_cap = None;
        let instrument = self.instrument.as_ref();
        let spec = prepare_order_with(
            command,
            instrument,
            |side, slippage| {
                let reference = if side == OrderSide::Buy {
                    quote.ask_price
                } else {
                    quote.bid_price
                };
                quote_cap = slippage.map(|bps| {
                    let spread = Decimal::from(bps) / Decimal::from(10_000);
                    reference.as_decimal() * (Decimal::ONE + signed(side, spread))
                });
                Ok(reference)
            },
            |order, amount| explicit_order_quantity(instrument, order, amount),
        )?;
        if !matches!(spec.time_in_force, TimeInForce::Gtc | TimeInForce::Ioc)
            || (spec.post_only && spec.time_in_force != TimeInForce::Gtc)
        {
            return Err(unsupported());
        }
        let reference = spec
            .price
            .expect("market and limit have a reference price")
            .as_decimal();
        let opposing = if spec.side == OrderSide::Buy {
            quote.ask_price
        } else {
            quote.bid_price
        }
        .as_decimal();
        let resting = spec.order_type == OrderType::Limit
            && !within_limit(spec.side, opposing, reference, false);
        let seq = state.orders.len() + 1;
        let id = ClientOrderId::new(format!("0x{:016x}{:016x}", self.job, seq));
        let oid = VenueOrderId::new(seq.to_string());
        let mut report = OrderStatusReport::new(
            self.account_id,
            instrument.id(),
            Some(id),
            oid,
            Some(spec.side),
            spec.order_type,
            spec.time_in_force,
            OrderStatus::Accepted,
            spec.quantity,
            Quantity::zero(instrument.size_precision()),
            quote.ts_event,
            quote.ts_event,
            quote.ts_event,
            Some(stable_id(&[id.as_str(), "order"])),
        );
        report.price = (spec.order_type == OrderType::Limit)
            .then_some(spec.price)
            .flatten();
        report.post_only = spec.post_only;
        report.reduce_only = spec.reduce_only;
        let reason = precheck(&state.ledger, &spec, reference, resting);
        if let Some(reason) = reason {
            report.order_status = OrderStatus::Rejected;
            report.cancel_reason = Some(reason.to_owned());
        }
        let owner = owner.map(|strategy_id| StrategyOrderOwner {
            strategy_id,
            client_order_id: id,
            order_type: spec.order_type,
            reduce_only: spec.reduce_only,
        });
        if let Some(owner) = &owner {
            state.projection.project_order(owner, &report);
        }
        state.orders.push(Order {
            report: report.clone(),
            submitted,
            resting,
            quote_cap,
            notional: Decimal::ZERO,
            owner,
        });
        self.report(json_order(self.job, &report));
        Ok(ExchangeResult::Order(report))
    }

    pub(super) fn frame(&self, frame: &Frame, quote: QuoteTick) -> Result<(), CommandError> {
        let mut state = self.state.lock().expect("replay execution poisoned");
        state.latest = Some((frame.sequence, quote));
        state.ledger.mark =
            (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO;
        if !state.orders.iter().any(Order::is_open) {
            return Ok(());
        }
        let [bids, asks] = frame.levels.each_ref().map(|side| {
            side.iter()
                .map(|level| (level.px, level.sz))
                .collect::<Vec<_>>()
        });
        let mut depth = [asks, bids];
        // The oldest accepted eligible order consumes each level before later orders.
        for index in 0..state.orders.len() {
            let order = &state.orders[index];
            if !order.is_open() || frame.sequence <= order.submitted || order.report.post_only {
                continue;
            }
            let side = order.report.order_side.expect("order side");
            if order.report.reduce_only && reducible(state.ledger.quantity, side).is_zero() {
                self.finish_order(
                    &mut state,
                    index,
                    OrderStatus::Canceled,
                    "No exposure remains on the reduced side",
                );
                continue;
            }
            let levels = &mut depth[usize::from(side == OrderSide::Sell)];
            let mut rejected = None;
            for (price, visible) in levels {
                let order = &state.orders[index];
                let cap = order
                    .report
                    .price
                    .map(|p| p.as_decimal())
                    .or(order.quote_cap);
                if cap.is_some_and(|cap| !within_limit(side, *price, cap, order.resting)) {
                    break;
                }
                let mut quantity = order.remaining().min(*visible);
                if order.report.reduce_only {
                    quantity = quantity.min(reducible(state.ledger.quantity, side));
                }
                if quantity.is_zero() {
                    continue;
                }
                let delta = signed(side, quantity);
                let (ledger, fee) = state.ledger.after_fill(delta, *price);
                if !state.ledger.permits(&ledger, delta, *price) {
                    rejected = Some("Insufficient replay equity at the execution price");
                    break;
                }
                self.fill(&mut state, index, quantity, *price, fee, quote.ts_event)?;
                state.ledger = ledger;
                *visible -= quantity;
                if !state.orders[index].is_open() {
                    break;
                }
            }
            let order = &mut state.orders[index];
            if !order.is_open() {
                continue;
            }
            if let Some(reason) = rejected {
                let status = if order.report.filled_qty.is_zero() {
                    OrderStatus::Rejected
                } else {
                    OrderStatus::Canceled
                };
                self.finish_order(&mut state, index, status, reason);
            } else if order.report.time_in_force == TimeInForce::Ioc {
                self.finish_order(&mut state, index, OrderStatus::Canceled, "IOC remainder");
            } else {
                order.resting = true;
            }
        }
        Ok(())
    }

    fn fill(
        &self,
        state: &mut State,
        index: usize,
        quantity: Decimal,
        price: Decimal,
        fee: Decimal,
        time: UnixNanos,
    ) -> Result<(), CommandError> {
        let order = &mut state.orders[index];
        let trade = TradeId::new(format!("{}-{}", self.job, state.fills.len() + 1));
        let fill = FillReport::new(
            self.account_id,
            self.instrument.id(),
            order.report.venue_order_id,
            trade,
            order.report.order_side.expect("order side"),
            self.qty(quantity)?,
            Price::from_decimal_dp(price, self.instrument.price_precision()).map_err(invalid)?,
            Money::from_decimal_exact(fee, Currency::USDC()).map_err(invalid)?,
            LiquiditySide::Taker,
            order.report.client_order_id,
            None,
            time,
            time,
            Some(stable_id(&[self.account_id.as_str(), trade.as_str()])),
        );
        let filled = order.report.filled_qty.as_decimal() + quantity;
        order.notional += quantity * price;
        order.report.filled_qty = self.qty(filled)?;
        order.report.avg_px = Some(order.notional / filled);
        order.report.ts_last = time;
        order.report.order_status = if order.remaining().is_zero() {
            OrderStatus::Filled
        } else {
            OrderStatus::PartiallyFilled
        };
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
        self.report(json_order(self.job, &order.report));
        state.fills.push(fill);
        Ok(())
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
        self.finish_order(state, index, OrderStatus::Canceled, "Canceled by command");
        Ok(())
    }

    fn finish_order(&self, state: &mut State, index: usize, status: OrderStatus, reason: &str) {
        let time = state.time();
        let order = &mut state.orders[index];
        order.report.order_status = status;
        order.report.cancel_reason = Some(reason.to_owned());
        order.report.ts_last = time;
        if let Some(owner) = &order.owner {
            state.projection.project_order(owner, &order.report);
        }
        self.report(json_order(self.job, &order.report));
    }

    pub(super) fn finish(&self) {
        let mut state = self.state.lock().expect("replay execution poisoned");
        state.active = false;
        for index in 0..state.orders.len() {
            if state.orders[index].is_open() {
                self.finish_order(&mut state, index, OrderStatus::Canceled, "Replay ended");
            }
        }
    }

    fn report(&self, payload: serde_json::Value) {
        self.reports.send(Report::Replay(payload));
    }

    fn qty(&self, value: Decimal) -> Result<Quantity, CommandError> {
        Quantity::from_decimal_dp(value, self.instrument.size_precision()).map_err(invalid)
    }
}

impl State {
    fn time(&self) -> UnixNanos {
        self.latest.map_or(0.into(), |(_, quote)| quote.ts_event)
    }
}

impl Order {
    fn remaining(&self) -> Decimal {
        self.report.quantity.as_decimal() - self.report.filled_qty.as_decimal()
    }
    fn is_open(&self) -> bool {
        matches!(
            self.report.order_status,
            OrderStatus::Accepted | OrderStatus::PartiallyFilled
        )
    }
    fn belongs_to(&self, strategy: Option<StrategyId>) -> bool {
        strategy.is_none() || self.owner.as_ref().map(|owner| owner.strategy_id) == strategy
    }
}

fn precheck(
    ledger: &Ledger,
    spec: &TestnetOrder,
    reference: Decimal,
    resting: bool,
) -> Option<&'static str> {
    if spec.post_only && !resting {
        return Some("Post-only order would match");
    }
    let quantity = spec.quantity.as_decimal();
    if spec.reduce_only && reducible(ledger.quantity, spec.side) < quantity {
        return Some("Reduce-only order exceeds the position on that side");
    }
    let delta = signed(spec.side, quantity);
    let (next, _) = ledger.after_fill(delta, reference);
    if !ledger.permits(&next, delta, reference) {
        return Some("Insufficient replay equity for the order");
    }
    None
}

fn within_limit(side: OrderSide, price: Decimal, limit: Decimal, resting: bool) -> bool {
    let better = if side == OrderSide::Buy {
        price < limit
    } else {
        price > limit
    };
    better || (!resting && price == limit)
}

fn reducible(net: Decimal, side: OrderSide) -> Decimal {
    (-signed(side, net)).max(Decimal::ZERO)
}
fn signed(side: OrderSide, amount: Decimal) -> Decimal {
    if side == OrderSide::Buy {
        amount
    } else {
        -amount
    }
}

fn matches_id(order: &Order, id: &str) -> bool {
    order.report.venue_order_id.as_str() == id
        || order
            .report
            .client_order_id
            .is_some_and(|cloid| cloid.as_str() == id)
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
    use velo_replay::Level;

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
        let (_, quote) = super::super::market_data(&frame, &venue.instrument).unwrap();
        venue.frame(&frame, quote).unwrap();
    }

    fn sample() -> (ReplayBalance, Vec<(TradeId, Quantity, u64)>) {
        let reporter = crate::reporting::Reporter::start().unwrap();
        let venue = SimVenue::new(
            1,
            Arc::new(super::super::instrument().unwrap()),
            Some(Decimal::from(1000)),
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
                state.orders[0].report.filled_qty.as_decimal(),
                Decimal::new(8, 3)
            );
            assert_eq!(
                state.orders[1].report.filled_qty.as_decimal(),
                Decimal::new(2, 3)
            );
            assert_eq!(
                state.orders[1].report.order_status,
                OrderStatus::PartiallyFilled
            );
            assert_eq!(
                state.fills[1].ts_event.as_u64(),
                time * super::super::NANOS_PER_MILLI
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
        assert!(matches!(
            events.try_recv().unwrap(),
            StrategyExecutionEvent::OrderCanceled(_)
        ));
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
            state.orders.last().unwrap().report.order_status,
            OrderStatus::Canceled
        );
        assert_eq!(state.ledger.quantity, Decimal::ZERO);
        let balance = state.ledger.balance();
        assert_eq!(balance.realized_pnl_usdc, Decimal::new(-1, 2));
        assert_eq!(balance.fees_usdc, Decimal::new(995, 6));
        assert_eq!(balance.equity_usdc, Decimal::new(999_989_005, 6));
        (
            balance,
            state
                .fills
                .iter()
                .map(|fill| (fill.trade_id, fill.last_qty, fill.ts_event.as_u64()))
                .collect(),
        )
    }

    #[test]
    fn shared_depth_same_millisecond_and_explicit_cancellation_reconcile_deterministically() {
        assert_eq!(sample(), sample());
    }
}
