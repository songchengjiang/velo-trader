use futures_util::future::join_all;
use nautilus_common::actor::registry::try_get_actor_unchecked;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    accounts::Account,
    enums::{OrderSide, PositionSide},
    identifiers::StrategyId,
    instruments::{Instrument, InstrumentAny},
    orders::Order,
};
use tokio::time::{Instant, timeout, timeout_at};
use velo_command::{
    protocol::{
        CancelBatchResult, CancelResult, CommandError, ExchangeResult, OrderBatchItem,
        OrderBatchOutcome, OrderBatchResult,
    },
    strategy::{StrategyBatchOrder, StrategyTrade},
};

use crate::{
    manual_desk::{ManualActionAck, ManualOrderAck},
    order_planner::{OrderPlanner, PlanContext, PlannedStrategyTrade, PlannedSubmission},
};

use super::{
    LiveNodeContext, ORDER_ACK_TIMEOUT, StrategyTradeExecution, amendment_total_quantity,
    denial_reason_to_cmd,
};

impl LiveNodeContext {
    /// Executes a typed TS strategy trade directly through [`OrderPlanner::plan_strategy_trade`],
    /// `RiskAdmissionGate`, and the strategy's live [`crate::bridge::VeloStrategyBridge`] (or
    /// `VenueExtension` for live native TWAP / `SmartOrderManager` for local smart orders) with
    /// zero DSL formatting or parsing.
    pub async fn execute_strategy_trade(
        &self,
        strategy_id: StrategyId,
        trade: &StrategyTrade,
        instrument: &InstrumentAny,
    ) -> Result<StrategyTradeExecution, CommandError> {
        self.execute_strategy_trade_with_epoch(strategy_id, 1, trade, instrument)
            .await
    }

    /// Epoch-tagged variant of [`Self::execute_strategy_trade`] binding host-verified
    /// `(strategy_id, owner_epoch, run_epoch)` onto strategy-owned smart orders.
    pub async fn execute_strategy_trade_with_epoch(
        &self,
        strategy_id: StrategyId,
        run_epoch: u64,
        trade: &StrategyTrade,
        instrument: &InstrumentAny,
    ) -> Result<StrategyTradeExecution, CommandError> {
        self.require_running()?;

        if let StrategyTrade::Batch { orders } = trade {
            let batch = self
                .execute_strategy_batch(strategy_id, orders, instrument)
                .await?;
            return Ok(StrategyTradeExecution {
                exchange: Some(ExchangeResult::OrderBatch(batch)),
                limit: None,
                market_estimate: None,
            });
        }

        if matches!(
            trade,
            StrategyTrade::Twap { .. } | StrategyTrade::CancelTwap { .. }
        ) && (self.paper_read_only_extension
            || !self.extensions.contains_key(&instrument.id().venue))
        {
            return Err(CommandError::new(
                "unsupported_in_mode",
                "Native venue TWAP is only supported in live mode and is unavailable in paper mode",
            ));
        }

        let needs_quote = !matches!(
            trade,
            StrategyTrade::Cancel { .. }
                | StrategyTrade::CancelAll {}
                | StrategyTrade::Amend { .. }
                | StrategyTrade::CancelTwap { .. }
                | StrategyTrade::CancelAlgo { .. }
        );
        let quote = if needs_quote {
            self.query_quote(instrument).await.ok()
        } else {
            None
        };
        let (avail_balance, open_pos, open_pos_id) = {
            let cache = self.cache.borrow();
            let balance = cache
                .account(&self.account_id)
                .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                .map(|m| m.as_decimal());
            let pos = cache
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
        };

        let planned = OrderPlanner::plan_strategy_trade(
            trade,
            &PlanContext {
                trader_id: self.trader_id,
                strategy_id,
                instrument,
                quote,
                mark_price: None,
                available_quote_balance: avail_balance,
                open_position_qty: open_pos,
                ts_init: get_atomic_clock_realtime().get_time_ns(),
            },
        )
        .map_err(|err| {
            if matches!(trade, StrategyTrade::Twap { .. }) {
                super::reconciliation::native_twap_diagnostic(err)
            } else {
                err
            }
        })?;

        let mut result = StrategyTradeExecution::default();
        match planned {
            PlannedStrategyTrade::Cancel { client_order_id } => {
                let rx = {
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    bridge
                        .cancel_strategy_order(client_order_id, None)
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
            PlannedStrategyTrade::CancelAll => {
                {
                    let mut bridge = try_get_actor_unchecked::<crate::bridge::VeloStrategyBridge>(
                        &strategy_id.inner(),
                    )
                    .ok_or_else(|| {
                        CommandError::new("strategy_not_found", "Strategy bridge is not active")
                    })?;
                    bridge
                        .cancel_all_strategy_orders(instrument.id(), None)
                        .map_err(|e| CommandError::new("cancel_failed", e.to_string()))?;
                }
                result.exchange = Some(ExchangeResult::CancelBatch(CancelBatchResult {
                    canceled: 0,
                    rejected: 0,
                    unknown: 0,
                    not_sent: 0,
                    omitted: 0,
                    items: vec![],
                }));
            }
            PlannedStrategyTrade::Amend {
                client_order_id,
                price,
                remaining_quantity,
            } => {
                let (existing_order, total_qty) = {
                    let cache = self.cache.borrow();
                    let order = cache
                        .order(&client_order_id)
                        .map(|o| (*o).clone())
                        .ok_or_else(|| {
                            CommandError::new(
                                "order_not_found",
                                format!("Order {client_order_id} not found"),
                            )
                        })?;
                    let total = remaining_quantity
                        .map(|remaining| amendment_total_quantity(&order, remaining))
                        .transpose()?;
                    (order, total)
                };
                let effective_price = price
                    .or_else(|| existing_order.price())
                    .or_else(|| existing_order.trigger_price())
                    .map_or(rust_decimal::Decimal::ZERO, |p| p.as_decimal());
                let effective_leaves = remaining_quantity.map_or_else(
                    || existing_order.leaves_qty().as_decimal(),
                    |q| q.as_decimal(),
                );
                let amend_quote = self.query_quote(instrument).await.ok();
                let amend_token = {
                    let book = self.order_book_freshness(instrument.id(), amend_quote);
                    let cache = self.cache.borrow();
                    self.risk_gate.reserve_amend_overlap_with_token(
                        &cache,
                        client_order_id,
                        instrument.id(),
                        existing_order.order_side(),
                        effective_leaves,
                        effective_price,
                        existing_order.is_reduce_only(),
                        Some(&book),
                    )?
                };
                let rx = {
                    let mut bridge = match try_get_actor_unchecked::<
                        crate::bridge::VeloStrategyBridge,
                    >(&strategy_id.inner())
                    {
                        Some(b) => b,
                        None => {
                            self.risk_gate
                                .release_amend_overlap_token(&client_order_id, amend_token);
                            return Err(CommandError::new(
                                "strategy_not_found",
                                "Strategy bridge is not active",
                            ));
                        }
                    };
                    match bridge.modify_strategy_order(
                        client_order_id,
                        total_qty,
                        price,
                        None,
                        None,
                    ) {
                        Ok(rx) => rx,
                        Err(e) => {
                            self.risk_gate
                                .release_amend_overlap_token(&client_order_id, amend_token);
                            return Err(CommandError::new("modify_failed", e.to_string()));
                        }
                    }
                };
                match timeout(ORDER_ACK_TIMEOUT, rx).await {
                    Ok(Ok(ManualActionAck::Confirmed)) => {
                        self.risk_gate
                            .release_amend_overlap_token(&client_order_id, amend_token);
                    }
                    Ok(Ok(ManualActionAck::Rejected(reason))) => {
                        self.risk_gate
                            .release_amend_overlap_token(&client_order_id, amend_token);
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
            PlannedStrategyTrade::NativeTwap {
                side,
                quantity,
                minutes,
                randomize,
                reduce_only,
            } => {
                let placed = self
                    .execute_native_twap(
                        instrument,
                        side,
                        quantity,
                        minutes,
                        randomize,
                        reduce_only,
                        Some(strategy_id),
                    )
                    .await
                    .map_err(super::reconciliation::native_twap_diagnostic)?;
                result.exchange = Some(ExchangeResult::TwapPlaced(placed));
            }
            PlannedStrategyTrade::CancelNativeTwap { twap_id } => {
                let cancel = self.execute_cancel_native_twap(instrument, twap_id).await?;
                result.exchange = Some(ExchangeResult::TwapCancel(cancel));
            }
            PlannedStrategyTrade::SmartOrder(plan) => {
                let mgr = self.smart_order_manager().ok_or_else(|| {
                    CommandError::new(
                        "smart_order_unavailable",
                        "SmartOrderManager is not attached to this node",
                    )
                })?;
                let summary = mgr
                    .submit_strategy_plan(strategy_id, run_epoch, *plan, quote)
                    .await?;
                result.exchange = Some(ExchangeResult::SmartOrder(summary));
            }
            PlannedStrategyTrade::CancelSmartOrder { parent_id } => {
                let mgr = self.smart_order_manager().ok_or_else(|| {
                    CommandError::new(
                        "smart_order_unavailable",
                        "SmartOrderManager is not attached to this node",
                    )
                })?;
                let summary = mgr
                    .cancel_strategy_parent(strategy_id, run_epoch, &parent_id)
                    .await?;
                result.exchange = Some(ExchangeResult::SmartOrder(summary));
            }
            PlannedStrategyTrade::Submit(sub) => match *sub {
                PlannedSubmission::Single {
                    order,
                    params,
                    risk,
                } => {
                    self.admit_with_price_guard_and_reconcile(
                        instrument,
                        std::slice::from_ref(&order),
                        params.as_ref(),
                        quote,
                        &risk,
                        1,
                    )
                    .await?;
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
                    self.admit_with_price_guard_and_reconcile(
                        instrument,
                        &orders,
                        params.as_ref(),
                        quote,
                        &risk,
                        orders.len(),
                    )
                    .await?;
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
    ///
    /// Hyperliquid packs all legs into ONE WebSocket `order` action (consuming 1 token from the
    /// 2,000 msg/min WS budget), while preserving per-order SQLite intent persistence, per-order
    /// ACK / partial rejection / denial status reporting, and `on_order_event` delivery.
    pub async fn execute_strategy_batch(
        &self,
        strategy_id: StrategyId,
        legs: &[StrategyBatchOrder],
        instrument: &InstrumentAny,
    ) -> Result<OrderBatchResult, CommandError> {
        self.require_running()?;

        let quote = self.query_quote(instrument).await.ok();
        let (avail_balance, open_pos, open_pos_id) = {
            let cache = self.cache.borrow();
            let balance = cache
                .account(&self.account_id)
                .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                .map(|m| m.as_decimal());
            let pos = cache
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
        };

        let planned = OrderPlanner::plan_batch(
            legs,
            &PlanContext {
                trader_id: self.trader_id,
                strategy_id,
                instrument,
                quote,
                mark_price: None,
                available_quote_balance: avail_balance,
                open_position_qty: open_pos,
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

        self.admit_with_price_guard_and_reconcile(
            instrument,
            &orders,
            params.as_ref(),
            quote,
            &risk,
            orders.len(),
        )
        .await?;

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
                Ok(Ok(ManualOrderAck::Accepted { report, .. })) => {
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
                                "Accepted order missing from cache",
                            ))
                        }
                    }
                }
                Ok(Ok(ManualOrderAck::Filled { report, .. })) => {
                    let report = self.query_order_from_cache(&cid_str).or(report);
                    match report {
                        Some(r) if r.order_status == nautilus_model::enums::OrderStatus::Filled => {
                            filled += 1;
                            OrderBatchOutcome::Filled(r)
                        }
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
                        Some(r) => {
                            accepted += 1;
                            OrderBatchOutcome::Accepted(r)
                        }
                        None => {
                            unknown += 1;
                            OrderBatchOutcome::Unknown(CommandError::new(
                                "order_outcome_unknown",
                                "Filled order missing from cache",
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
