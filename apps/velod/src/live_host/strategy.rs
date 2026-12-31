use std::collections::HashMap;

use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_model::{
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    types::{Price, Quantity},
};
use serde_json::{Map, Value, json};
use velo_command::protocol::CommandError;
use velo_strategy_step::StrategyTrade;

use crate::{
    bridge::VeloStrategyBridge,
    order_planner::{
        OrderPlanner, PlanContext, PlannedAmendLeg, PlannedStrategyTrade, PlannedSubmission,
        StrategySizing,
    },
    params::PARAMS_EXPIRES_AFTER_MS,
    risk_guard::ProposedRiskOrder,
};

use super::{LiveNodeContext, release_risk_orders};

struct PreparedAmendLeg {
    client_order_id: ClientOrderId,
    total_qty: Option<Quantity>,
    price: Option<Price>,
}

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
    fn with_strategy_bridge<T>(
        &self,
        strategy_id: StrategyId,
        risk: &[ProposedRiskOrder],
        f: impl FnOnce(&mut VeloStrategyBridge) -> Result<T, CommandError>,
    ) -> Result<T, CommandError> {
        super::actors::strategy(strategy_id, f)
            .unwrap_or_else(|| {
                Err(CommandError::new(
                    "strategy_not_found",
                    "Strategy bridge is not active",
                ))
            })
            .inspect_err(|_| release_risk_orders(&self.execution.risk_gate, risk))
    }

    fn prepare_batch_modify(
        &self,
        strategy_id: StrategyId,
        instrument: &InstrumentAny,
        legs: &[PlannedAmendLeg],
        params: &mut Option<Params>,
    ) -> Result<Vec<PreparedAmendLeg>, CommandError> {
        let cache = self.node.cache.borrow();
        let mut prepared = Vec::with_capacity(legs.len());
        let mut risk_legs = Vec::with_capacity(legs.len());
        let mut opens_exposure = false;
        for leg in legs {
            let order = OrderPlanner::strategy_order(
                &cache,
                strategy_id,
                instrument.id(),
                leg.client_order_id,
            )?;
            opens_exposure |= !order.is_reduce_only();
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
        self.execution.risk_gate.check_strategy_amendments(
            &cache,
            strategy_id,
            instrument.id(),
            Some(&self.account_id),
            &risk_legs,
        )?;
        drop(cache);
        let amend_quote = opens_exposure
            .then(|| self.cached_quote(instrument))
            .transpose()?;
        if opens_exposure {
            self.bind_opening_quote(params, amend_quote)?;
        }
        let book = self.order_book_freshness(instrument.id(), amend_quote);
        self.execution
            .risk_gate
            .admit_batch_amend(&risk_legs, Some(&book))?;
        Ok(prepared)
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
        self.ensure_fault_cleanup_complete(strategy_id)?;
        trade.check_target(instrument.id())?;
        let (quote, sizing) = if OrderPlanner::is_strategy_submission(trade) {
            let quote = self.cached_quote(instrument)?;
            let sizing = StrategySizing::from_cache(
                &self.node.cache.borrow(),
                strategy_id,
                instrument,
                Some((self.primary_venue, self.account_id)),
            );
            (Some(quote), sizing)
        } else {
            (None, StrategySizing::default())
        };
        let planned = OrderPlanner::plan_strategy_trade(
            trade,
            &PlanContext {
                trader_id: self.trader_id,
                strategy_id,
                instrument,
                quote,
                mark_price: None,
                available_quote_balance: sizing.available_quote_balance,
                open_position_qty: sizing.open_position_qty,
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            },
        )?;

        match planned {
            PlannedStrategyTrade::Submit(sub) => match *sub {
                PlannedSubmission::Single {
                    order,
                    mut params,
                    risk,
                } => {
                    let pos_id = self.execution.risk_gate.strategy_exit_position(
                        &self.node.cache.borrow(),
                        strategy_id,
                        instrument.id(),
                        Some(&self.account_id),
                        std::slice::from_ref(&order),
                    )?;
                    self.admit_with_price_guard(
                        instrument,
                        std::slice::from_ref(&order),
                        &mut params,
                        quote,
                        &risk,
                        1,
                    )?;
                    self.with_strategy_bridge(strategy_id, &risk, |b| {
                        self.seed_market_quote(std::slice::from_ref(&order))?;
                        b.submit_strategy_order_ff(order, pos_id, None, params)
                            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
                    })?;
                }
                PlannedSubmission::List {
                    orders,
                    mut params,
                    risk,
                } => {
                    let pos_id = self.execution.risk_gate.strategy_exit_position(
                        &self.node.cache.borrow(),
                        strategy_id,
                        instrument.id(),
                        Some(&self.account_id),
                        &orders,
                    )?;
                    self.admit_with_price_guard(
                        instrument,
                        &orders,
                        &mut params,
                        quote,
                        &risk,
                        orders.len(),
                    )?;
                    self.with_strategy_bridge(strategy_id, &risk, |b| {
                        self.seed_market_quote(&orders)?;
                        b.submit_strategy_order_list_ff(orders, pos_id, None, params)
                            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))
                    })?;
                }
            },
            PlannedStrategyTrade::Cancel { client_order_id } => {
                self.execution.risk_gate.admit_cancel(1)?;
                self.with_strategy_bridge(strategy_id, &[], |b| {
                    b.cancel_strategy_order_ff(instrument.id(), client_order_id, None)
                        .map_err(|e| CommandError::new("cancel_failed", e.to_string()))
                })?;
            }
            PlannedStrategyTrade::BatchCancel { client_order_ids }
                if !client_order_ids.is_empty() =>
            {
                self.execution
                    .risk_gate
                    .admit_cancel(client_order_ids.len())?;
                self.with_strategy_bridge(strategy_id, &[], |b| {
                    b.cancel_strategy_orders_ff(instrument.id(), client_order_ids, None)
                        .map_err(|e| CommandError::new("cancel_failed", e.to_string()))
                })?;
            }
            PlannedStrategyTrade::BatchCancel { .. } => {}
            PlannedStrategyTrade::CancelAll => {
                let id = instrument.id();
                let open_cids: Vec<ClientOrderId> = self
                    .node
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
                    self.execution.risk_gate.admit_cancel(open_cids.len())?;
                    self.with_strategy_bridge(strategy_id, &[], |b| {
                        let _ = b.cancel_strategy_orders_ff(id, open_cids, None);
                        Ok(())
                    })?;
                }
            }
            PlannedStrategyTrade::CancelAllOwned => {
                let mut by_inst: HashMap<InstrumentId, Vec<ClientOrderId>> = HashMap::new();
                let mut total = 0usize;
                for o in self.node.cache.borrow().orders_open(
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
                    self.execution.risk_gate.admit_cancel(total)?;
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
                let mut params = ttl_params(ttl_ms);
                let prepared = self.prepare_batch_modify(
                    strategy_id,
                    instrument,
                    &[PlannedAmendLeg {
                        client_order_id,
                        price,
                        remaining_quantity,
                    }],
                    &mut params,
                )?;
                let leg = &prepared[0];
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
                        self.execution
                            .risk_gate
                            .withdraw_amend(&leg.client_order_id);
                    }
                })?;
            }
            PlannedStrategyTrade::BatchModify { legs, ttl_ms } => {
                let mut params = ttl_params(ttl_ms);
                let prepared =
                    self.prepare_batch_modify(strategy_id, instrument, &legs, &mut params)?;
                let updates = prepared
                    .iter()
                    .map(|l| (l.client_order_id, l.total_qty, l.price, None))
                    .collect();
                self.with_strategy_bridge(strategy_id, &[], |b| {
                    b.modify_strategy_orders_ff(instrument.id(), updates, None, params)
                        .map_err(|e| CommandError::new("modify_failed", e.to_string()))
                })
                .inspect_err(|_| {
                    for leg in &prepared {
                        self.execution
                            .risk_gate
                            .withdraw_amend(&leg.client_order_id);
                    }
                })?;
            }
        }
        Ok(())
    }
}
