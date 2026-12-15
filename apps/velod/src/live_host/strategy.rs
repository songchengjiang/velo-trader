use futures_util::future::join_all;
use nautilus_common::actor::registry::try_get_actor_unchecked;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    identifiers::StrategyId,
    instruments::{Instrument, InstrumentAny},
    orders::Order,
};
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
    order_planner::{OrderPlanner, PlanContext, PlannedStrategyTrade, PlannedSubmission},
};

use super::{
    LiveNodeContext, ORDER_ACK_TIMEOUT, StrategyTradeExecution, amendment_total_quantity,
    denial_reason_to_cmd,
};

impl LiveNodeContext {
    /// Cancel only ledger entries of this binding. A successful native request
    /// is still unresolved until the venue confirms its terminal state.
    async fn cancel_owned(
        &self,
        strategy_id: StrategyId,
        run_epoch: u64,
        instrument: &InstrumentAny,
    ) -> Result<CancelBatchResult, CommandError> {
        let id = instrument.id();
        let identity = crate::bridge::StrategyInstanceIdentity {
            owner_strategy_id: strategy_id,
            owner_epoch: self.owner_epoch(),
            run_epoch,
        };
        let mut unresolved = Vec::new();
        if let Some(manager) = self.smart_order_manager() {
            let parents = manager.query_parents_for_strategy(
                strategy_id,
                identity.owner_epoch,
                run_epoch,
                Some(&id.to_string()),
            )?;
            let active: Vec<_> = parents
                .iter()
                .filter(|p| {
                    !smart_orders::SmartOrderStatus::parse(&p.status)
                        .is_some_and(smart_orders::SmartOrderStatus::is_terminal)
                        || p.active_child_id.is_some()
                })
                .collect();
            let pending = active
                .iter()
                .map(|p| manager.cancel_strategy_parent(strategy_id, run_epoch, &p.parent_id));
            for (parent, reply) in active.iter().zip(join_all(pending).await) {
                let message = match reply {
                    Ok(summary)
                        if summary.status == "canceled" && summary.active_child_id.is_none() =>
                    {
                        continue;
                    }
                    Ok(summary) => format!("Parent status {}", summary.status),
                    Err(e) => e.message,
                };
                unresolved.push((parent.parent_id.clone(), message))
            }
        }
        let twaps: Vec<_> = self
            .strategy_native_twaps
            .borrow()
            .iter()
            .filter_map(|(&(_, tid), owner)| {
                (owner.identity == identity && owner.instrument_id == id).then_some(tid)
            })
            .collect();
        for tid in twaps {
            let msg = match self.execute_cancel_native_twap(instrument, tid).await {
                Ok(_) => "Awaiting terminal TWAP confirmation".to_owned(),
                Err(e) => e.message,
            };
            unresolved.push((format!("TWAP-{tid}"), msg))
        }
        let mut result = self.cancel_all(Some(id), Some(&identity)).await;
        for (&seq, owner) in self.strategy_pending_native_twaps.borrow().iter() {
            if owner.identity == identity && owner.instrument_id == id {
                unresolved.push((
                    format!("TWAP-UNKNOWN-{seq}"),
                    "Pending venue acknowledgement".into(),
                ))
            }
        }
        for order in self.cache.borrow().orders_inflight(
            None,
            Some(&id),
            Some(&strategy_id),
            Some(&self.account_id),
            None,
        ) {
            let cid = order.client_order_id();
            if self.order_instance_stamps.borrow().get(&cid) == Some(&identity)
                && !result
                    .items
                    .iter()
                    .any(|item| item.order_id == cid.as_str())
            {
                unresolved.push((cid.to_string(), "Pending order acknowledgement".into()))
            }
        }
        for (order_id, message) in unresolved {
            result.unknown += 1;
            result.items.push(CancelBatchItem {
                order_id,
                status: CancelBatchStatus::Unknown,
                message: Some(message),
            });
        }
        Ok(result)
    }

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
        trade.check_target(instrument.id())?;

        if let StrategyTrade::Batch {
            instrument_id: _,
            orders,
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
                | StrategyTrade::CancelAll { .. }
                | StrategyTrade::CancelAllOwned {}
                | StrategyTrade::Amend { .. }
                | StrategyTrade::CancelTwap { .. }
                | StrategyTrade::CancelAlgo { .. }
        );
        let quote = if needs_quote {
            self.query_quote(instrument).await.ok()
        } else {
            None
        };
        let need = match trade {
            StrategyTrade::Market {
                amount,
                reduce_only,
                ..
            }
            | StrategyTrade::Limit {
                amount,
                reduce_only,
                ..
            }
            | StrategyTrade::Take {
                amount,
                reduce_only,
                ..
            }
            | StrategyTrade::Scale {
                amount,
                reduce_only,
                ..
            }
            | StrategyTrade::Trailing {
                amount,
                reduce_only,
                ..
            }
            | StrategyTrade::Twap {
                amount,
                reduce_only,
                ..
            }
            | StrategyTrade::Chase {
                amount,
                reduce_only,
                ..
            }
            | StrategyTrade::Swarm {
                amount,
                reduce_only,
                ..
            }
            | StrategyTrade::LocalTwap {
                amount,
                reduce_only,
                ..
            }
            | StrategyTrade::Stop {
                amount: Some(amount),
                reduce_only,
                ..
            } if amount.trim_end().ends_with('%') => Some(*reduce_only),
            StrategyTrade::Close {
                amount: Some(amount),
                ..
            }
            | StrategyTrade::Protect {
                amount: Some(amount),
                ..
            } if amount.trim_end().ends_with('%') => Some(true),
            _ => None,
        };
        let sizing = self
            .sizing_inputs(
                instrument,
                Some(strategy_id),
                need == Some(false),
                need == Some(true),
            )
            .await?;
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
        )
        .map_err(|err| {
            if matches!(trade, StrategyTrade::Twap { .. }) {
                super::reconciliation::native_twap_diagnostic(err)
            } else {
                err
            }
        })?;

        let twap_owner = || super::NativeTwapOwner {
            identity: crate::bridge::StrategyInstanceIdentity {
                owner_strategy_id: strategy_id,
                owner_epoch: self.owner_epoch(),
                run_epoch,
            },
            instrument_id: instrument.id(),
        };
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
            PlannedStrategyTrade::CancelAll => {
                result.exchange = Some(ExchangeResult::CancelBatch(
                    self.cancel_owned(strategy_id, run_epoch, instrument)
                        .await?,
                ));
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
                        instrument.id(),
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
                        Some(twap_owner()),
                    )
                    .await
                    .map_err(super::reconciliation::native_twap_diagnostic)?;
                result.exchange = Some(ExchangeResult::TwapPlaced(placed));
            }
            PlannedStrategyTrade::CancelNativeTwap { twap_id } => {
                if self
                    .strategy_native_twaps
                    .borrow()
                    .get(&(strategy_id, twap_id))
                    != Some(&twap_owner())
                {
                    return Err(CommandError::new(
                        "twap_ownership_denied",
                        "TWAP is not owned by this binding",
                    ));
                }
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
        let mut balance = false;
        let mut position = false;
        for leg in legs {
            let (StrategyBatchOrder::Market {
                amount,
                reduce_only,
                ..
            }
            | StrategyBatchOrder::Limit {
                amount,
                reduce_only,
                ..
            }
            | StrategyBatchOrder::Take {
                amount,
                reduce_only,
                ..
            }
            | StrategyBatchOrder::Stop {
                amount,
                reduce_only,
                ..
            }) = leg;
            if amount.trim_end().ends_with('%') {
                balance |= !reduce_only;
                position |= reduce_only;
            }
        }
        let sizing = self
            .sizing_inputs(instrument, Some(strategy_id), balance, position)
            .await?;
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
