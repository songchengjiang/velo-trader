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
use velo_command::{protocol::CommandError, strategy::StrategyTrade};

use crate::{
    bridge::VeloStrategyBridge,
    order_planner::{OrderPlanner, PlanContext, PlannedAmendLeg, PlannedStrategyTrade, PlannedSubmission},
    risk_gate::{ProposedRiskOrder, extract_opening_price_checks},
};

use super::{LiveNodeContext, release_risk_orders};

struct PreparedAmendLeg {
    order: OrderAny,
    total_qty: Option<Quantity>,
    price: Option<Price>,
    remaining_qty: Option<Quantity>,
}

struct CachedSizing(Option<Decimal>, Option<(OrderSide, Decimal)>, Option<PositionId>);

impl LiveNodeContext {
    fn cached_strategy_sizing(&self, instrument: &InstrumentAny, strategy_id: StrategyId) -> CachedSizing {
        let currency = instrument.quote_currency();
        let cache = self.cache.borrow();
        let balance = cache.account(&self.account_id).and_then(|a| a.balance_free(Some(currency))).map(|m| m.as_decimal());
        let local = cache
            .positions_open(None, Some(&instrument.id()), Some(&strategy_id), None, None)
            .into_iter()
            .find(|p| !p.quantity.is_zero())
            .map(|p| {
                let side = if p.side == PositionSide::Short { OrderSide::Sell } else { OrderSide::Buy };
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
        if self.connection_gate.as_ref().is_some_and(|g| !g.state().ready) {
            return Err(CommandError::new("execution_disconnected", "Execution client is disconnected; refusing order submission."));
        }
        let price_checks = extract_opening_price_checks(orders, params, inst, quote);
        let book = self.order_book_freshness(inst.id(), quote);
        self.risk_gate.admit_with_price_guard(risk, &price_checks, Some(&book), leg_count)
    }

    fn with_strategy_bridge<T>(
        &self,
        strategy_id: StrategyId,
        risk: &[ProposedRiskOrder],
        f: impl FnOnce(&mut VeloStrategyBridge) -> Result<T, CommandError>,
    ) -> Result<T, CommandError> {
        let Some(mut bridge) = try_get_actor_unchecked::<VeloStrategyBridge>(&strategy_id.inner()) else {
            release_risk_orders(&self.risk_gate, risk);
            return Err(CommandError::new("strategy_not_found", "Strategy bridge is not active"));
        };
        f(&mut bridge).inspect_err(|_| release_risk_orders(&self.risk_gate, risk))
    }

    fn prepare_batch_modify(&self, instrument: &InstrumentAny, legs: &[PlannedAmendLeg]) -> Result<Vec<PreparedAmendLeg>, CommandError> {
        let amend_quote = Some(self.cached_quote(instrument)?);
        let book = self.order_book_freshness(instrument.id(), amend_quote);
        let cache = self.cache.borrow();
        let mut prepared = Vec::with_capacity(legs.len());
        for leg in legs {
            let order = cache
                .order(&leg.client_order_id)
                .ok_or_else(|| CommandError::new("order_not_found", format!("Order {} not found", leg.client_order_id)))?
                .clone();
            let total_qty = leg.remaining_quantity.map(|rem| OrderPlanner::amendment_total_quantity(&order, rem)).transpose()?;
            self.risk_gate.admit_amend(&leg.client_order_id, leg.price, leg.remaining_quantity.map(|q| q.as_decimal()), Some(&book))?;
            prepared.push(PreparedAmendLeg { order, total_qty, price: leg.price, remaining_qty: leg.remaining_quantity });
        }
        Ok(prepared)
    }

    fn modify_legs_via_bridge(&self, strategy_id: StrategyId, inst_id: InstrumentId, legs: Vec<PreparedAmendLeg>) -> Result<(), CommandError> {
        self.with_strategy_bridge(strategy_id, &[], |bridge| {
            for leg in legs {
                drop(
                    bridge
                        .modify_strategy_order(inst_id, leg.order.client_order_id(), leg.total_qty, leg.price, None, None)
                        .map_err(|e| CommandError::new("modify_failed", e.to_string()))?,
                );
            }
            Ok(())
        })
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
        let needs_quote = !matches!(
            trade,
            StrategyTrade::Cancel { .. }
                | StrategyTrade::BatchCancel { .. }
                | StrategyTrade::CancelAll { .. }
                | StrategyTrade::CancelAllOwned {}
                | StrategyTrade::Amend { .. }
                | StrategyTrade::BatchModify { .. }
        );
        let quote = needs_quote.then(|| self.cached_quote(instrument)).transpose()?;
        let CachedSizing(balance, position, open_pos_id) = self.cached_strategy_sizing(instrument, strategy_id);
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
                PlannedSubmission::Single { order, params, risk } => {
                    self.admit_strategy_sync(instrument, std::slice::from_ref(&order), params.as_ref(), quote, &risk, 1)?;
                    let pos_id = order.is_reduce_only().then_some(open_pos_id).flatten();
                    self.with_strategy_bridge(strategy_id, &risk, |b| {
                        drop(
                            b.submit_strategy_order(order, pos_id, None, params)
                                .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?,
                        );
                        Ok(())
                    })?;
                }
                PlannedSubmission::List { orders, params, risk } => {
                    self.admit_strategy_sync(instrument, &orders, params.as_ref(), quote, &risk, orders.len())?;
                    let pos_id = orders.iter().all(Order::is_reduce_only).then_some(open_pos_id).flatten();
                    self.with_strategy_bridge(strategy_id, &risk, |b| {
                        let _ = b.submit_strategy_order_list(orders, pos_id, None, params)
                            .map_err(|e| CommandError::new("order_submit_failed", e.to_string()))?;
                        Ok(())
                    })?;
                }
            },
            PlannedStrategyTrade::Cancel { client_order_id } => {
                self.risk_gate.admit_cancel(1)?;
                self.with_strategy_bridge(strategy_id, &[], |b| {
                    drop(
                        b.cancel_strategy_order(instrument.id(), client_order_id, None)
                            .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?,
                    );
                    Ok(())
                })?;
            }
            PlannedStrategyTrade::BatchCancel { client_order_ids } if !client_order_ids.is_empty() => {
                self.risk_gate.admit_cancel(client_order_ids.len())?;
                self.with_strategy_bridge(strategy_id, &[], |b| {
                    for cid in client_order_ids {
                        drop(
                            b.cancel_strategy_order(instrument.id(), cid, None)
                                .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?,
                        );
                    }
                    Ok(())
                })?;
            }
            PlannedStrategyTrade::BatchCancel { .. } => {}
            PlannedStrategyTrade::CancelAll => {
                let id = instrument.id();
                let open_cids: Vec<ClientOrderId> = self.cache.borrow()
                    .orders_open(None, Some(&id), Some(&strategy_id), Some(&self.account_id), None)
                    .into_iter().map(|o| o.client_order_id()).collect();
                if !open_cids.is_empty() {
                    self.risk_gate.admit_cancel(open_cids.len())?;
                    self.with_strategy_bridge(strategy_id, &[], |b| {
                        for cid in open_cids { let _ = b.cancel_strategy_order(id, cid, None); }
                        Ok(())
                    })?;
                }
            }
            PlannedStrategyTrade::CancelAllOwned => {
                let open_orders: Vec<(InstrumentId, ClientOrderId)> = self.cache.borrow()
                    .orders_open(None, None, Some(&strategy_id), Some(&self.account_id), None)
                    .into_iter().map(|o| (o.instrument_id(), o.client_order_id())).collect();
                if !open_orders.is_empty() {
                    self.risk_gate.admit_cancel(open_orders.len())?;
                    self.with_strategy_bridge(strategy_id, &[], |b| {
                        for (inst_id, cid) in open_orders { let _ = b.cancel_strategy_order(inst_id, cid, None); }
                        Ok(())
                    })?;
                }
            }
            PlannedStrategyTrade::Amend { client_order_id, price, remaining_quantity, .. } => {
                let prepared = self.prepare_batch_modify(instrument, &[PlannedAmendLeg { client_order_id, price, remaining_quantity }])?;
                self.modify_legs_via_bridge(strategy_id, instrument.id(), prepared)?;
            }
            PlannedStrategyTrade::BatchModify { legs, ttl_ms } => {
                let prepared = self.prepare_batch_modify(instrument, &legs)?;
                if self.live_execution_enabled && let Some(adapter) = self.adapter.clone() && adapter.execution_handle().is_some() {
                    let inst = instrument.clone();
                    let wire_legs: Vec<_> = prepared.into_iter().map(|l| (l.order, l.price, l.remaining_qty)).collect();
                    tokio::task::spawn_local(async move { let _ = adapter.batch_modify_orders(&inst, wire_legs, ttl_ms).await; });
                } else {
                    self.modify_legs_via_bridge(strategy_id, instrument.id(), prepared)?;
                }
            }
        }
        Ok(())
    }
}
