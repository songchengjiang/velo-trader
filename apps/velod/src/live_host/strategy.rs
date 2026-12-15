use futures_util::future::join_all;
use nautilus_common::actor::registry::try_get_actor_unchecked;
use nautilus_core::{Params, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::Account,
    data::QuoteTick,
    enums::{OrderSide, PositionSide},
    identifiers::{ClientOrderId, PositionId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::time::{Instant, timeout, timeout_at};
use velo_command::{
    protocol::{
        CancelBatchItem, CancelBatchResult, CancelBatchStatus, CancelResult, CommandError,
        ExchangeResult, OrderBatchItem, OrderBatchOutcome, OrderBatchResult,
    },
    strategy::{StrategyBatchOrder, StrategyTrade},
};

use crate::{
    manual_desk::{ManualActionAck, ManualOrderAck},
    order_planner::{
        OrderPlanner, PlanContext, PlannedAmendLeg, PlannedStrategyTrade, PlannedSubmission,
    },
    risk_gate::{ProposedRiskOrder, extract_opening_price_checks},
};

use super::{
    LiveNodeContext, ORDER_ACK_TIMEOUT, StrategyTradeExecution, amendment_total_quantity,
    denial_reason_to_cmd,
};

struct PreparedAmendLeg {
    order: OrderAny,
    total_qty: Option<Quantity>,
    price: Option<Price>,
    remaining_qty: Option<Quantity>,
}

struct CachedSizing {
    balance: Option<Decimal>,
    position: Option<(OrderSide, Decimal)>,
    position_id: Option<PositionId>,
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
            .and_then(|acc| acc.balance_free(Some(currency)))
            .map(|m| m.as_decimal());
        let local = cache
            .positions_open(None, Some(&instrument.id()), Some(&strategy_id), None, None)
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
        CachedSizing {
            balance,
            position: local.map(|(qty, _)| qty),
            position_id: local.map(|(_, id)| id),
        }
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

    fn prepare_batch_modify(
        &self,
        instrument: &InstrumentAny,
        legs: &[PlannedAmendLeg],
    ) -> Result<Vec<PreparedAmendLeg>, CommandError> {
        let amend_quote = Some(self.cached_quote(instrument)?);
        let book = self.order_book_freshness(instrument.id(), amend_quote);
        let mut prepared = Vec::with_capacity(legs.len());
        {
            let cache = self.cache.borrow();
            for leg in legs {
                let order = cache
                    .order(&leg.client_order_id)
                    .ok_or_else(|| {
                        CommandError::new(
                            "order_not_found",
                            format!("Order {} not found", leg.client_order_id),
                        )
                    })?
                    .clone();
                let total_qty = leg
                    .remaining_quantity
                    .map(|remaining| amendment_total_quantity(&order, remaining))
                    .transpose()?;
                self.risk_gate.admit_amend(
                    &leg.client_order_id,
                    leg.price,
                    leg.remaining_quantity.map(|q| q.as_decimal()),
                    Some(&book),
                )?;
                prepared.push(PreparedAmendLeg {
                    order,
                    total_qty,
                    price: leg.price,
                    remaining_qty: leg.remaining_quantity,
                });
            }
        }
        Ok(prepared)
    }

    /// Fire-and-Forget synchronous dispatch for strategy hot-path trades.
    ///
    /// Guarantees ZERO `.await`, ZERO REST fallbacks, ZERO disk writes, and ZERO venue ACK
    /// waiting on the strategy callback hot path. Returns `Err(CommandError)` ONLY on local
    /// planning, authorization, cache, or `RiskGate` rejection so the supervisor can
    /// immediately deliver a synthetic `OrderDenied` via `on_order_event`.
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
        let quote = if needs_quote {
            Some(self.cached_quote(instrument)?)
        } else {
            None
        };
        let sizing = self.cached_strategy_sizing(instrument, strategy_id);
        let open_pos_id = sizing.position_id;
        let planned = OrderPlanner::plan_strategy_trade(
            trade,
            &PlanContext {
                trader_id: self.trader_id,
                strategy_id,
                instrument,
                quote,
                mark_price: None,
                available_quote_balance: sizing.balance,
                open_position_qty: sizing.position,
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
                    let mut bridge = match try_get_actor_unchecked::<
                        crate::bridge::VeloStrategyBridge,
                    >(&strategy_id.inner())
                    {
                        Some(b) => b,
                        None => {
                            for r in &risk {
                                self.risk_gate.release(&r.client_order_id);
                            }
                            return Err(CommandError::new(
                                "strategy_not_found",
                                "Strategy bridge is not active",
                            ));
                        }
                    };
                    if let Err(e) = bridge.submit_strategy_order(order, pos_id, None, params) {
                        for r in &risk {
                            self.risk_gate.release(&r.client_order_id);
                        }
                        return Err(CommandError::new("order_submit_failed", e.to_string()));
                    }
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
                    let pos_id = if orders.iter().all(Order::is_reduce_only) {
                        open_pos_id
                    } else {
                        None
                    };
                    let mut bridge = match try_get_actor_unchecked::<
                        crate::bridge::VeloStrategyBridge,
                    >(&strategy_id.inner())
                    {
                        Some(b) => b,
                        None => {
                            for r in &risk {
                                self.risk_gate.release(&r.client_order_id);
                            }
                            return Err(CommandError::new(
                                "strategy_not_found",
                                "Strategy bridge is not active",
                            ));
                        }
                    };
                    if let Err(e) = bridge.submit_strategy_order_list(orders, pos_id, None, params) {
                        for r in &risk {
                            self.risk_gate.release(&r.client_order_id);
                        }
                        return Err(CommandError::new("order_submit_failed", e.to_string()));
                    }
                }
            },
            PlannedStrategyTrade::Cancel { client_order_id } => {
                self.risk_gate.admit_cancel(1)?;
                let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                    &strategy_id.inner(),
                )
                .ok_or_else(|| {
                    CommandError::new("strategy_not_found", "Strategy bridge is not active")
                })?;
                drop(
                    bridge
                        .cancel_strategy_order(instrument.id(), client_order_id, None)
                        .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?,
                );
            }
            PlannedStrategyTrade::BatchCancel { client_order_ids } => {
                if !client_order_ids.is_empty() {
                    self.risk_gate.admit_cancel(client_order_ids.len())?;
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    for cid in client_order_ids {
                        drop(
                            bridge
                                .cancel_strategy_order(instrument.id(), cid, None)
                                .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?,
                        );
                    }
                }
            }
            PlannedStrategyTrade::CancelAll => {
                let id = instrument.id();
                let open_cids: Vec<ClientOrderId> = {
                    let cache = self.cache.borrow();
                    cache
                        .orders_open(
                            None,
                            Some(&id),
                            Some(&strategy_id),
                            Some(&self.account_id),
                            None,
                        )
                        .into_iter()
                        .map(|o| o.client_order_id())
                        .collect()
                };
                if !open_cids.is_empty() {
                    self.risk_gate.admit_cancel(open_cids.len())?;
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    for cid in open_cids {
                        let _ = bridge.cancel_strategy_order(id, cid, None);
                    }
                }
            }
            PlannedStrategyTrade::Amend {
                client_order_id,
                price,
                remaining_quantity,
                ttl_ms: _,
            } => {
                let leg = PlannedAmendLeg {
                    client_order_id,
                    price,
                    remaining_quantity,
                };
                let prepared = self.prepare_batch_modify(instrument, &[leg])?;
                let PreparedAmendLeg {
                    order,
                    total_qty,
                    price,
                    ..
                } = prepared.into_iter().next().unwrap();
                let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                    &strategy_id.inner(),
                )
                .ok_or_else(|| {
                    CommandError::new("strategy_not_found", "Strategy bridge is not active")
                })?;
                drop(
                    bridge
                        .modify_strategy_order(
                            instrument.id(),
                            order.client_order_id(),
                            total_qty,
                            price,
                            None,
                            None,
                        )
                        .map_err(|e| CommandError::new("modify_failed", e.to_string()))?,
                );
            }
            PlannedStrategyTrade::BatchModify { legs, ttl_ms } => {
                let prepared = self.prepare_batch_modify(instrument, &legs)?;
                if self.live_execution_enabled
                    && let Some(adapter) = self.adapter.clone()
                    && adapter.execution_handle().is_some()
                {
                    let inst = instrument.clone();
                    let wire_legs: Vec<(OrderAny, Option<Price>, Option<Quantity>)> = prepared
                        .into_iter()
                        .map(|leg| (leg.order, leg.price, leg.remaining_qty))
                        .collect();
                    tokio::task::spawn_local(async move {
                        let _ = adapter.batch_modify_orders(&inst, wire_legs, ttl_ms).await;
                    });
                } else {
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    for leg in prepared {
                        drop(
                            bridge
                                .modify_strategy_order(
                                    instrument.id(),
                                    leg.order.client_order_id(),
                                    leg.total_qty,
                                    leg.price,
                                    None,
                                    None,
                                )
                                .map_err(|e| CommandError::new("modify_failed", e.to_string()))?,
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Cancel open orders owned by this strategy binding.
    async fn cancel_owned(
        &self,
        strategy_id: StrategyId,
        instrument: &InstrumentAny,
    ) -> Result<CancelBatchResult, CommandError> {
        let id = instrument.id();
        let open_count = self
            .cache
            .borrow()
            .orders_open(
                None,
                Some(&id),
                Some(&strategy_id),
                Some(&self.account_id),
                None,
            )
            .len();
        if open_count > 0 {
            self.risk_gate.admit_cancel(open_count)?;
        }
        let mut result = self.cancel_all(Some(id), Some(strategy_id)).await;
        for order in self.cache.borrow().orders_inflight(
            None,
            Some(&id),
            Some(&strategy_id),
            Some(&self.account_id),
            None,
        ) {
            let cid = order.client_order_id();
            if !result
                .items
                .iter()
                .any(|item| item.order_id == cid.as_str())
            {
                result.unknown += 1;
                result.items.push(CancelBatchItem {
                    order_id: cid.to_string(),
                    status: CancelBatchStatus::Unknown,
                    message: Some("Pending order acknowledgement".into()),
                });
            }
        }
        Ok(result)
    }

    /// Executes a typed TS strategy trade synchronously waiting for ACK (used by direct tests
    /// and manual-equivalent callers).
    pub async fn execute_strategy_trade(
        &self,
        strategy_id: StrategyId,
        trade: &StrategyTrade,
        instrument: &InstrumentAny,
    ) -> Result<StrategyTradeExecution, CommandError> {
        self.execute_strategy_trade_with_epoch(strategy_id, 1, trade, instrument)
            .await
    }

    pub async fn execute_strategy_trade_with_epoch(
        &self,
        strategy_id: StrategyId,
        _run_epoch: u64,
        trade: &StrategyTrade,
        instrument: &InstrumentAny,
    ) -> Result<StrategyTradeExecution, CommandError> {
        self.require_running()?;
        trade.check_target(instrument.id())?;

        if let StrategyTrade::Batch {
            orders,
            ..
        } = trade
        {
            let batch = self
                .execute_strategy_batch(strategy_id, orders, instrument)
                .await?;
            return Ok(StrategyTradeExecution {
                exchange: Some(ExchangeResult::OrderBatch(batch)),
                limit: None,
                market_estimate: None,
            });
        }

        let needs_quote = !matches!(
            trade,
            StrategyTrade::Cancel { .. }
                | StrategyTrade::BatchCancel { .. }
                | StrategyTrade::CancelAll { .. }
                | StrategyTrade::CancelAllOwned {}
                | StrategyTrade::Amend { .. }
                | StrategyTrade::BatchModify { .. }
        );
        let quote = if needs_quote {
            Some(self.cached_quote(instrument)?)
        } else {
            None
        };
        let sizing = self.cached_strategy_sizing(instrument, strategy_id);
        let open_pos_id = sizing.position_id;
        let planned = OrderPlanner::plan_strategy_trade(
            trade,
            &PlanContext {
                trader_id: self.trader_id,
                strategy_id,
                instrument,
                quote,
                mark_price: None,
                available_quote_balance: sizing.balance,
                open_position_qty: sizing.position,
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            },
        )?;

        let mut result = StrategyTradeExecution::default();
        match planned {
            PlannedStrategyTrade::Cancel { client_order_id } => {
                self.risk_gate.admit_cancel(1)?;
                let rx = {
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    bridge
                        .cancel_strategy_order(instrument.id(), client_order_id, None)
                        .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?
                };
                match timeout(ORDER_ACK_TIMEOUT, rx).await {
                    Ok(Ok(ManualActionAck::Confirmed)) => {
                        result.exchange = Some(ExchangeResult::Cancel(CancelResult {
                            order_id: client_order_id.to_string(),
                        }));
                    }
                    Ok(Ok(ManualActionAck::Rejected(reason))) => {
                        return Err(CommandError::new("cancel_rejected", reason));
                    }
                    _ => {
                        return Err(CommandError::new(
                            "cancel_timeout",
                            "Cancel timed out waiting for acknowledgment",
                        ));
                    }
                }
            }
            PlannedStrategyTrade::BatchCancel { client_order_ids } => {
                self.risk_gate.admit_cancel(client_order_ids.len())?;
                let mut rxs = Vec::with_capacity(client_order_ids.len());
                {
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    for cid in client_order_ids {
                        let rx = bridge
                            .cancel_strategy_order(instrument.id(), cid, None)
                            .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?;
                        rxs.push((cid, rx));
                    }
                }
                let deadline = Instant::now() + ORDER_ACK_TIMEOUT;
                let settled = join_all(
                    rxs.into_iter()
                        .map(|(cid, rx)| async move { (cid, timeout_at(deadline, rx).await) }),
                )
                .await;
                let mut batch = CancelBatchResult {
                    canceled: 0,
                    rejected: 0,
                    unknown: 0,
                    not_sent: 0,
                    omitted: 0,
                    items: Vec::with_capacity(settled.len()),
                };
                for (cid, ack) in settled {
                    match ack {
                        Ok(Ok(ManualActionAck::Confirmed)) => {
                            batch.canceled += 1;
                            batch.items.push(CancelBatchItem {
                                order_id: cid.to_string(),
                                status: CancelBatchStatus::Canceled,
                                message: None,
                            });
                        }
                        Ok(Ok(ManualActionAck::Rejected(reason))) => {
                            batch.rejected += 1;
                            batch.items.push(CancelBatchItem {
                                order_id: cid.to_string(),
                                status: CancelBatchStatus::Rejected,
                                message: Some(reason),
                            });
                        }
                        _ => {
                            batch.unknown += 1;
                            batch.items.push(CancelBatchItem {
                                order_id: cid.to_string(),
                                status: CancelBatchStatus::Unknown,
                                message: Some("Cancel timed out".into()),
                            });
                        }
                    }
                }
                result.exchange = Some(ExchangeResult::CancelBatch(batch));
            }
            PlannedStrategyTrade::CancelAll => {
                result.exchange = Some(ExchangeResult::CancelBatch(
                    self.cancel_owned(strategy_id, instrument).await?,
                ));
            }
            PlannedStrategyTrade::Amend {
                client_order_id,
                price,
                remaining_quantity,
                ttl_ms: _,
            } => {
                let leg = PlannedAmendLeg {
                    client_order_id,
                    price,
                    remaining_quantity,
                };
                let prepared = self.prepare_batch_modify(instrument, &[leg])?;
                let PreparedAmendLeg {
                    order,
                    total_qty,
                    price,
                    ..
                } = prepared.into_iter().next().unwrap();
                let rx = {
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    bridge
                        .modify_strategy_order(
                            instrument.id(),
                            order.client_order_id(),
                            total_qty,
                            price,
                            None,
                            None,
                        )
                        .map_err(|e| CommandError::new("modify_failed", e.to_string()))?
                };
                match timeout(ORDER_ACK_TIMEOUT, rx).await {
                    Ok(Ok(ManualActionAck::Confirmed)) => {}
                    Ok(Ok(ManualActionAck::Rejected(reason))) => {
                        return Err(CommandError::new("modify_rejected", reason));
                    }
                    _ => {
                        return Err(CommandError::new(
                            "modify_timeout",
                            "Modify timed out waiting for acknowledgment",
                        ));
                    }
                }
            }
            PlannedStrategyTrade::BatchModify { legs, ttl_ms } => {
                let prepared = self.prepare_batch_modify(instrument, &legs)?;
                if self.live_execution_enabled
                    && let Some(adapter) = &self.adapter
                    && adapter.execution_handle().is_some()
                {
                    let wire_legs: Vec<(OrderAny, Option<Price>, Option<Quantity>)> = prepared
                        .into_iter()
                        .map(|leg| (leg.order, leg.price, leg.remaining_qty))
                        .collect();
                    adapter
                        .batch_modify_orders(instrument, wire_legs, ttl_ms)
                        .await
                        .map_err(|e| CommandError::new("batch_modify_failed", e.to_string()))?;
                } else {
                    let mut rxs = Vec::with_capacity(prepared.len());
                    {
                        let mut bridge = try_get_actor_unchecked::<
                            crate::bridge::VeloStrategyBridge,
                        >(&strategy_id.inner())
                        .ok_or_else(|| {
                            CommandError::new(
                                "strategy_not_found",
                                "Strategy bridge is not active",
                            )
                        })?;
                        for leg in prepared {
                            let rx = bridge
                                .modify_strategy_order(
                                    instrument.id(),
                                    leg.order.client_order_id(),
                                    leg.total_qty,
                                    leg.price,
                                    None,
                                    None,
                                )
                                .map_err(|e| CommandError::new("modify_failed", e.to_string()))?;
                            rxs.push(rx);
                        }
                    }
                    let deadline = Instant::now() + ORDER_ACK_TIMEOUT;
                    for ack in join_all(rxs.into_iter().map(|rx| timeout_at(deadline, rx))).await {
                        match ack {
                            Ok(Ok(ManualActionAck::Confirmed)) => {}
                            Ok(Ok(ManualActionAck::Rejected(reason))) => {
                                return Err(CommandError::new("modify_rejected", reason));
                            }
                            _ => {
                                return Err(CommandError::new(
                                    "modify_timeout",
                                    "Batch modify timed out waiting for acknowledgment",
                                ));
                            }
                        }
                    }
                }
            }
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
                    let rx = {
                        let mut bridge = match try_get_actor_unchecked::<
                            crate::bridge::VeloStrategyBridge,
                        >(&strategy_id.inner())
                        {
                            Some(b) => b,
                            None => {
                                for r in &risk {
                                    self.risk_gate.release(&r.client_order_id);
                                }
                                return Err(CommandError::new(
                                    "strategy_not_found",
                                    "Strategy bridge is not active",
                                ));
                            }
                        };
                        match bridge.submit_strategy_order(order, pos_id, None, params) {
                            Ok(rx) => rx,
                            Err(e) => {
                                for r in &risk {
                                    self.risk_gate.release(&r.client_order_id);
                                }
                                return Err(CommandError::new(
                                    "order_submit_failed",
                                    e.to_string(),
                                ));
                            }
                        }
                    };
                    let ack = timeout(ORDER_ACK_TIMEOUT, rx)
                        .await
                        .map_err(|_| {
                            CommandError::new(
                                "order_outcome_unknown",
                                "Strategy order timed out waiting for acknowledgment",
                            )
                        })?
                        .map_err(|_| {
                            CommandError::new(
                                "order_outcome_unknown",
                                "Strategy order acknowledgment channel closed",
                            )
                        })?;
                    match ack {
                        ManualOrderAck::Accepted { report, .. }
                        | ManualOrderAck::Filled { report, .. }
                        | ManualOrderAck::Canceled { report, .. } => {
                            if let Some(r) = report {
                                result.exchange = Some(ExchangeResult::Order(r));
                            }
                        }
                        ManualOrderAck::Denied { reason, .. } => {
                            return Err(denial_reason_to_cmd(&reason));
                        }
                        ManualOrderAck::Rejected { reason, .. } => {
                            return Err(CommandError::new("order_rejected", reason));
                        }
                    }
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
                    let pos_id = if orders.iter().all(Order::is_reduce_only) {
                        open_pos_id
                    } else {
                        None
                    };
                    let receivers = {
                        let mut bridge = match try_get_actor_unchecked::<
                            crate::bridge::VeloStrategyBridge,
                        >(&strategy_id.inner())
                        {
                            Some(b) => b,
                            None => {
                                for r in &risk {
                                    self.risk_gate.release(&r.client_order_id);
                                }
                                return Err(CommandError::new(
                                    "strategy_not_found",
                                    "Strategy bridge is not active",
                                ));
                            }
                        };
                        match bridge.submit_strategy_order_list(orders, pos_id, None, params) {
                            Ok(rxs) => rxs,
                            Err(e) => {
                                for r in &risk {
                                    self.risk_gate.release(&r.client_order_id);
                                }
                                return Err(CommandError::new(
                                    "order_submit_failed",
                                    e.to_string(),
                                ));
                            }
                        }
                    };
                    let deadline = Instant::now() + ORDER_ACK_TIMEOUT;
                    let acks = join_all(
                        receivers
                            .into_iter()
                            .map(|(_, rx)| async move { timeout_at(deadline, rx).await }),
                    )
                    .await;
                    let mut reports = Vec::with_capacity(acks.len());
                    for ack_res in acks {
                        let ack = ack_res
                            .map_err(|_| {
                                CommandError::new(
                                    "order_outcome_unknown",
                                    "Strategy order list timed out waiting for acknowledgment",
                                )
                            })?
                            .map_err(|_| {
                                CommandError::new(
                                    "order_outcome_unknown",
                                    "Strategy order list acknowledgment channel closed",
                                )
                            })?;
                        match ack {
                            ManualOrderAck::Accepted {
                                report: Some(r), ..
                            }
                            | ManualOrderAck::Filled {
                                report: Some(r), ..
                            }
                            | ManualOrderAck::Canceled {
                                report: Some(r), ..
                            } => reports.push(r),
                            ManualOrderAck::Denied { reason, .. } => {
                                return Err(denial_reason_to_cmd(&reason));
                            }
                            ManualOrderAck::Rejected { reason, .. } => {
                                return Err(CommandError::new("order_rejected", reason));
                            }
                            _ => {}
                        }
                    }
                    result.exchange = Some(ExchangeResult::Orders(reports));
                }
            },
        }

        Ok(result)
    }

    /// Executes a TS strategy batch order (`ctx.trade.batch`) through a live
    /// [`crate::bridge::VeloStrategyBridge`] as a single Nautilus `SubmitOrderList`.
    pub async fn execute_strategy_batch(
        &self,
        strategy_id: StrategyId,
        legs: &[StrategyBatchOrder],
        instrument: &InstrumentAny,
    ) -> Result<OrderBatchResult, CommandError> {
        self.require_running()?;

        let quote = Some(self.cached_quote(instrument)?);
        let sizing = self.cached_strategy_sizing(instrument, strategy_id);
        let open_pos_id = sizing.position_id;
        let planned = OrderPlanner::plan_batch(
            legs,
            &PlanContext {
                trader_id: self.trader_id,
                strategy_id,
                instrument,
                quote,
                mark_price: None,
                available_quote_balance: sizing.balance,
                open_position_qty: sizing.position,
                ts_init: get_atomic_clock_realtime().get_time_ns(),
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

        self.admit_strategy_sync(instrument, &orders, params.as_ref(), quote, &risk, orders.len())?;

        let pos_id = if orders.iter().all(Order::is_reduce_only) {
            open_pos_id
        } else {
            None
        };

        let receivers = {
            let mut bridge = match try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                &strategy_id.inner(),
            ) {
                Some(b) => b,
                None => {
                    for r in &risk {
                        self.risk_gate.release(&r.client_order_id);
                    }
                    return Err(CommandError::new(
                        "strategy_not_found",
                        "Strategy bridge is not active",
                    ));
                }
            };
            match bridge.submit_strategy_order_list(orders, pos_id, None, params) {
                Ok(rxs) => rxs,
                Err(e) => {
                    for r in &risk {
                        self.risk_gate.release(&r.client_order_id);
                    }
                    return Err(CommandError::new("order_submit_failed", e.to_string()));
                }
            }
        };

        let deadline = Instant::now() + ORDER_ACK_TIMEOUT;
        let settled = join_all(
            receivers
                .into_iter()
                .map(|(cid, rx)| async move { (cid, timeout_at(deadline, rx).await) }),
        )
        .await;

        let mut accepted = 0usize;
        let mut filled = 0usize;
        let mut canceled = 0usize;
        let mut denied = 0usize;
        let mut rejected = 0usize;
        let mut unknown = 0usize;
        let mut items = Vec::with_capacity(settled.len());

        for (cid, ack_res) in settled {
            let cid_str = cid.to_string();
            let outcome = match ack_res {
                Ok(Ok(ManualOrderAck::Accepted { report, .. }))
                | Ok(Ok(ManualOrderAck::Filled { report, .. })) => {
                    let report = self.query_order_from_cache(&cid_str).or(report);
                    match report {
                        Some(r)
                            if matches!(
                                r.order_status,
                                nautilus_model::enums::OrderStatus::Canceled
                                    | nautilus_model::enums::OrderStatus::Expired
                            ) =>
                        {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(r)
                        }
                        Some(r) if r.order_status == nautilus_model::enums::OrderStatus::Filled => {
                            filled += 1;
                            OrderBatchOutcome::Filled(r)
                        }
                        Some(r) => {
                            accepted += 1;
                            OrderBatchOutcome::Accepted(r)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Order missing from cache",
                            ))
                        }
                    }
                }
                Ok(Ok(ManualOrderAck::Canceled { report, .. })) => {
                    let report = self.query_order_from_cache(&cid_str).or(report);
                    match report {
                        Some(r) => {
                            canceled += 1;
                            OrderBatchOutcome::Canceled(r)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Canceled order missing from cache",
                            ))
                        }
                    }
                }
                Ok(Ok(ManualOrderAck::Denied { reason, .. })) => {
                    denied += 1;
                    OrderBatchOutcome::Denied(denial_reason_to_cmd(&reason))
                }
                Ok(Ok(ManualOrderAck::Rejected { reason, .. })) => {
                    rejected += 1;
                    OrderBatchOutcome::Rejected(CommandError::new("order_rejected", reason))
                }
                Ok(Err(_)) => {
                    unknown += 1;
                    OrderBatchOutcome::Unknown(CommandError::new(
                        "order_outcome_unknown",
                        "Order acknowledgment channel closed",
                    ))
                }
                Err(_) => {
                    unknown += 1;
                    OrderBatchOutcome::Unknown(CommandError::new(
                        "order_outcome_unknown",
                        "Order timed out waiting for acknowledgment",
                    ))
                }
            };
            items.push(OrderBatchItem {
                client_order_id: cid_str,
                outcome,
            });
        }

        Ok(OrderBatchResult {
            instrument: instrument.id(),
            accepted,
            filled,
            canceled,
            denied,
            rejected,
            unknown,
            orders: items,
        })
    }
}
