use std::collections::HashMap;

use nautilus_common::actor::registry::try_get_actor_unchecked;
use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::Account,
    data::QuoteTick,
    enums::{OrderSide, PositionSide},
    identifiers::{ClientOrderId, InstrumentId, PositionId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use velo_command::{protocol::CommandError, strategy::StrategyTrade};

use crate::{
    bridge::VeloStrategyBridge,
    order_planner::{
        OrderPlanner, PlanContext, PlannedAmendLeg, PlannedStrategyTrade, PlannedSubmission,
    },
    params::PARAMS_EXPIRES_AFTER_MS,
    risk_guard::{ProposedRiskOrder, extract_opening_price_checks},
};

use super::{LiveNodeContext, release_risk_orders};

struct PreparedAmendLeg {
    client_order_id: ClientOrderId,
    total_qty: Option<Quantity>,
    price: Option<Price>,
}

struct CachedSizing(
    Option<Decimal>,
    Option<(OrderSide, Decimal)>,
    Option<PositionId>,
);

fn ttl_params(ttl_ms: Option<u64>) -> Option<Params> {
    let ttl = ttl_ms.filter(|&v| v > 0)?;
    let expires = get_atomic_clock_realtime()
        .get_time_ns()
        .as_millis()
        .saturating_add(ttl);
    let mut obj = Map::new();
    obj.insert(PARAMS_EXPIRES_AFTER_MS.to_owned(), json!(expires));
    serde_json::from_value(Value::Object(obj)).ok()
}

impl LiveNodeContext {
    fn cached_strategy_sizing(
        &self,
        instrument: &InstrumentAny,
        strategy_id: StrategyId,
    ) -> CachedSizing {
        let currency = instrument.quote_currency();
        let cache = self.cache.borrow();
        let balance = cache
            .account(&self.account_id)
            .and_then(|a| a.balance_free(Some(currency)))
            .map(|m| m.as_decimal());
        let local = cache
            .positions_open_refs(
                Some(&self.primary_venue),
                Some(&instrument.id()),
                Some(&strategy_id),
                Some(&self.account_id),
                None,
            )
            .into_iter()
            .find(|p| !p.quantity.is_zero())
            .map(|p| {
                let side = if p.side == PositionSide::Short {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                ((side, p.quantity.as_decimal().abs()), p.id)
            });
        CachedSizing(balance, local.map(|(q, _)| q), local.map(|(_, id)| id))
    }

    fn admit_strategy_sync(
        &self,
        inst: &InstrumentAny,
        orders: &[OrderAny],
        params: Option<&Params>,
        quote: Option<QuoteTick>,
        risk: &[ProposedRiskOrder],
        leg_count: usize,
    ) -> Result<(), CommandError> {
        if self
            .connection_gate
            .as_ref()
            .is_some_and(|g| !g.state().ready)
        {
            return Err(CommandError::new(
                "execution_disconnected",
                "Execution client is disconnected; refusing order submission.",
            ));
        }
        let price_checks = extract_opening_price_checks(orders, params, inst, quote);
        let book = self.order_book_freshness(inst.id(), quote);
        self.risk_gate
            .admit_with_price_guard(risk, &price_checks, Some(&book), leg_count)
    }

    fn with_strategy_bridge<T>(
        &self,
        strategy_id: StrategyId,
        risk: &[ProposedRiskOrder],
        f: impl FnOnce(&mut VeloStrategyBridge) -> Result<T, CommandError>,
    ) -> Result<T, CommandError> {
        let Some(mut bridge) = try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner())
        else {
            release_risk_orders(&self.risk_gate, risk);
            return Err(CommandError::new(
                "strategy_not_found",
                "Strategy bridge is not active",
            ));
        };
        f(&mut bridge).inspect_err(|_| release_risk_orders(&self.risk_gate, risk))
    }

    fn prepare_batch_modify(
        &self,
        strategy_id: StrategyId,
        instrument: &InstrumentAny,
        legs: &[PlannedAmendLeg],
    ) -> Result<Vec<PreparedAmendLeg>, CommandError> {
        let amend_quote = Some(self.cached_quote(instrument)?);
        let book = self.order_book_freshness(instrument.id(), amend_quote);
        let cache = self.cache.borrow();
        let mut prepared = Vec::with_capacity(legs.len());
        let mut risk_legs = Vec::with_capacity(legs.len());
        for leg in legs {
            let order = cache.order(&leg.client_order_id).ok_or_else(|| {
                CommandError::new(
                    "order_not_found",
                    format!("Order {} not found", leg.client_order_id),
                )
            })?;
            if order.strategy_id() != strategy_id {
                return Err(CommandError::new(
                    "unauthorized_order",
                    format!(
                        "Order {} is not owned by strategy {strategy_id}",
                        leg.client_order_id
                    ),
                ));
            }
            if order.instrument_id() != instrument.id() {
                return Err(CommandError::new(
                    "instrument_mismatch",
                    format!(
                        "Order {} belongs to {}, not {}",
                        leg.client_order_id,
                        order.instrument_id(),
                        instrument.id()
                    ),
                ));
            }
            let plan = OrderPlanner::resolve_amendment(&order, leg.price, leg.remaining_quantity)?;
            risk_legs.push((
                leg.client_order_id,
                plan.price,
                Some(plan.remaining.as_decimal()),
            ));
            prepared.push(PreparedAmendLeg {
                client_order_id: leg.client_order_id,
                total_qty: Some(plan.total),
                price: plan.price,
            });
        }
        drop(cache);
        self.risk_gate.admit_batch_amend(&risk_legs, Some(&book))?;
        Ok(prepared)
    }

    /// Emergency cleanup: cancels all resting open orders owned by a faulted strategy before detachment.
    pub fn cancel_strategy_orders_on_fault(&self, strategy_id: StrategyId) {
        let mut by_inst: HashMap<InstrumentId, Vec<ClientOrderId>> = HashMap::new();
        for o in self.cache.borrow().orders_open(
            None,
            None,
            Some(&strategy_id),
            Some(&self.account_id),
            None,
        ) {
            by_inst
                .entry(o.instrument_id())
                .or_default()
                .push(o.client_order_id());
        }
        if by_inst.is_empty() {
            return;
        }
        if let Some(mut bridge) =
            try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner())
        {
            for (inst_id, cids) in by_inst {
                let _ = bridge.cancel_strategy_orders_ff(inst_id, cids, None);
            }
        }
    }

    /// Fire-and-Forget synchronous dispatch for strategy hot-path trades.
    /// Zero `.await`, zero REST fallback, zero disk writes, zero ACK waiting on the hot path.
    pub fn dispatch_strategy_trade_fire_and_forget(
        &self,
        strategy_id: StrategyId,
        trade: &StrategyTrade,
        instrument: &InstrumentAny,
    ) -> Result<(), CommandError> {
        self.require_running()?;
        trade.check_target(instrument.id())?;
        let is_submission = !matches!(
            trade,
            StrategyTrade::Cancel { .. }
                | StrategyTrade::BatchCancel { .. }
                | StrategyTrade::CancelAll { .. }
                | StrategyTrade::CancelAllOwned {}
                | StrategyTrade::Amend { .. }
                | StrategyTrade::BatchModify { .. }
        );
        let quote = is_submission
            .then(|| self.cached_quote(instrument))
            .transpose()?;
        let CachedSizing(balance, position, open_pos_id) = if is_submission {
            self.cached_strategy_sizing(instrument, strategy_id)
        } else {
            CachedSizing(None, None, None)
        };
        let planned = OrderPlanner::plan_strategy_trade(
            trade,
            &PlanContext {
                trader_id: self.trader_id,
                strategy_id,
                instrument,
                quote,
                mark_price: None,
                available_quote_balance: balance,
                open_position_qty: position,
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            },
        )?;

        match planned {
            PlannedStrategyTrade::Submit(sub) => match *sub {
                PlannedSubmission::Single {
                    order,
                    params,
                    risk,
                } => {
                    self.admit_strategy_sync(
                        instrument,
                        std::slice::from_ref(&order),
                        params.as_ref(),
                        quote,
                        &risk,
                        1,
                    )?;
                    let pos_id = order.is_reduce_only().then_some(open_pos_id).flatten();
                    self.with_strategy_bridge(strategy_id, &risk, |b| {
                        b.submit_strategy_order_ff(order, pos_id, None, params)
                            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
                    })?;
                }
                PlannedSubmission::List {
                    orders,
                    params,
                    risk,
                } => {
                    self.admit_strategy_sync(
                        instrument,
                        &orders,
                        params.as_ref(),
                        quote,
                        &risk,
                        orders.len(),
                    )?;
                    let pos_id = orders
                        .iter()
                        .all(Order::is_reduce_only)
                        .then_some(open_pos_id)
                        .flatten();
                    self.with_strategy_bridge(strategy_id, &risk, |b| {
                        b.submit_strategy_order_list_ff(orders, pos_id, None, params)
                            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
                    })?;
                }
            },
            PlannedStrategyTrade::Cancel { client_order_id } => {
                self.risk_gate.admit_cancel(1)?;
                self.with_strategy_bridge(strategy_id, &[], |b| {
                    b.cancel_strategy_order_ff(instrument.id(), client_order_id, None)
                        .map_err(|e| CommandError::new("cancel_failed", e.to_string()))
                })?;
            }
            PlannedStrategyTrade::BatchCancel { client_order_ids }
                if !client_order_ids.is_empty() =>
            {
                self.risk_gate.admit_cancel(client_order_ids.len())?;
                self.with_strategy_bridge(strategy_id, &[], |b| {
                    b.cancel_strategy_orders_ff(instrument.id(), client_order_ids, None)
                        .map_err(|e| CommandError::new("cancel_failed", e.to_string()))
                })?;
            }
            PlannedStrategyTrade::BatchCancel { .. } => {}
            PlannedStrategyTrade::CancelAll => {
                let id = instrument.id();
                let open_cids: Vec<ClientOrderId> = self
                    .cache
                    .borrow()
                    .orders_open(
                        None,
                        Some(&id),
                        Some(&strategy_id),
                        Some(&self.account_id),
                        None,
                    )
                    .into_iter()
                    .map(|o| o.client_order_id())
                    .collect();
                if !open_cids.is_empty() {
                    self.risk_gate.admit_cancel(open_cids.len())?;
                    self.with_strategy_bridge(strategy_id, &[], |b| {
                        let _ = b.cancel_strategy_orders_ff(id, open_cids, None);
                        Ok(())
                    })?;
                }
            }
            PlannedStrategyTrade::CancelAllOwned => {
                let mut by_inst: HashMap<InstrumentId, Vec<ClientOrderId>> = HashMap::new();
                let mut total = 0usize;
                for o in self.cache.borrow().orders_open(
                    None,
                    None,
                    Some(&strategy_id),
                    Some(&self.account_id),
                    None,
                ) {
                    by_inst
                        .entry(o.instrument_id())
                        .or_default()
                        .push(o.client_order_id());
                    total += 1;
                }
                if total > 0 {
                    self.risk_gate.admit_cancel(total)?;
                    self.with_strategy_bridge(strategy_id, &[], |b| {
                        for (inst_id, cids) in by_inst {
                            let _ = b.cancel_strategy_orders_ff(inst_id, cids, None);
                        }
                        Ok(())
                    })?;
                }
            }
            PlannedStrategyTrade::Amend {
                client_order_id,
                price,
                remaining_quantity,
                ttl_ms,
            } => {
                let prepared = self.prepare_batch_modify(
                    strategy_id,
                    instrument,
                    &[PlannedAmendLeg {
                        client_order_id,
                        price,
                        remaining_quantity,
                    }],
                )?;
                let leg = &prepared[0];
                let params = ttl_params(ttl_ms);
                self.with_strategy_bridge(strategy_id, &[], |b| {
                    b.modify_strategy_order_ff(
                        instrument.id(),
                        (leg.client_order_id, leg.total_qty, leg.price, None),
                        None,
                        params,
                    )
                    .map_err(|e| CommandError::new("modify_failed", e.to_string()))
                })
                .inspect_err(|_| {
                    for leg in &prepared {
                        self.risk_gate.withdraw_amend(&leg.client_order_id);
                    }
                })?;
            }
            PlannedStrategyTrade::BatchModify { legs, ttl_ms } => {
                let prepared = self.prepare_batch_modify(strategy_id, instrument, &legs)?;
                let updates = prepared
                    .iter()
                    .map(|l| (l.client_order_id, l.total_qty, l.price, None))
                    .collect();
                let params = ttl_params(ttl_ms);
                self.with_strategy_bridge(strategy_id, &[], |b| {
                    b.modify_strategy_orders_ff(instrument.id(), updates, None, params)
                        .map_err(|e| CommandError::new("modify_failed", e.to_string()))
                })
                .inspect_err(|_| {
                    for leg in &prepared {
                        self.risk_gate.withdraw_amend(&leg.client_order_id);
                    }
                })?;
            }
        }
        Ok(())
    }
}
