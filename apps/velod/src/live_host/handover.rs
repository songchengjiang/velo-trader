use std::{cell::RefCell, collections::HashMap, rc::Rc, sync::Arc, time::Duration};

use nautilus_common::{
    cache::Cache,
    messages::execution::{BatchCancelOrders, CancelOrder, TradingCommand},
    msgbus::{self, switchboard::MessagingSwitchboard, typed_handler::TypedHandler},
};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    enums::OrderStatus,
    events::OrderEventAny,
    identifiers::{InstrumentId, StrategyId},
    orders::Order,
};
use tokio::{sync::oneshot, time::timeout};
use velo_command::protocol::{CANCEL_BATCH_CONFIRM_TIMEOUT, CancelBatchStatus, CommandError};

use crate::intent_db::VeloIntentDatabase;

use super::{
    LiveNodeContext, MAX_NATIVE_CANCEL_ORDERS, ORDER_EVENT_PATTERN, OrderEventSubscription,
    VENUE_QUERY_TIMEOUT,
};

impl LiveNodeContext {
    /// Cancels all open orders and active native TWAPs belonging to `strategy_id` during a
    /// strategy handover within `deadline`, and verifies zero open or `OutcomeUnknown` pending
    /// orders remain before the target may start.
    pub async fn cancel_strategy_orders_for_handover(
        &self,
        strategy_id: StrategyId,
        instrument_id: Option<InstrumentId>,
        deadline: tokio::time::Instant,
    ) -> Result<usize, CommandError> {
        let remaining_budget = |cap: Duration| -> Result<Duration, CommandError> {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(CommandError::new(
                    "handover_unresolved_orders",
                    "Handover timed out while canceling/verifying source strategy orders and native TWAPs; source strategy remains paused/frozen.",
                ));
            }
            Ok((deadline - now).min(cap))
        };
        let _ = remaining_budget(Duration::from_secs(1))?;

        // Deterministic paper-simulation fault-injection hook for handover unresolved-order tests
        // (never active in live testnet/mainnet mode because `paper_manual_quotes` is paper-only).
        let reject_paper_cancel = self.paper_manual_quotes
            && std::env::var_os("VELO_PAPER_SIM_REJECT_CANCEL")
                .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));

        // Fence and cancel any active strategy-owned smart-order parents FIRST so no background
        // smart-order timer can emit a new child order while handover drains resting orders.
        let mut canceled_count = 0usize;
        if let Some(mgr) = self.smart_order_manager() {
            canceled_count += mgr
                .cancel_strategy_parents_for_stop_or_handover(
                    strategy_id,
                    None,
                    deadline,
                    true,
                    reject_paper_cancel,
                )
                .await?;
        }

        let mut pending = HashMap::new();
        let mut receivers = Vec::new();
        let now = get_atomic_clock_realtime().get_time_ns();
        let cancels_by_instrument = {
            let cache = self.cache.borrow();
            let mut by_inst: HashMap<InstrumentId, Vec<CancelOrder>> = HashMap::new();
            for order in
                cache.orders_open(None, None, Some(&strategy_id), Some(&self.account_id), None)
            {
                let cid = order.client_order_id();
                let command_id = nautilus_core::UUID4::new();
                let (tx, rx) = oneshot::channel();
                pending.insert(cid, (command_id, tx));
                receivers.push((cid, rx));
                by_inst
                    .entry(order.instrument_id())
                    .or_default()
                    .push(CancelOrder::new(
                        self.trader_id,
                        None,
                        order.strategy_id(),
                        order.instrument_id(),
                        cid,
                        order.venue_order_id(),
                        command_id,
                        now,
                        None,
                        None,
                    ));
            }
            by_inst
        };

        let mut unresolved = Vec::new();

        if !receivers.is_empty() && !reject_paper_cancel {
            let pending = RefCell::new(pending);
            let cache = Rc::clone(&self.cache);
            let handler = TypedHandler::from(move |event: &OrderEventAny| {
                let cid = event.client_order_id();
                let mut pending = pending.borrow_mut();
                let Some((command_id, _)) = pending.get(&cid) else {
                    return;
                };
                let outcome = match event {
                    OrderEventAny::CancelRejected(event)
                        if event.causation_id == Some(*command_id) =>
                    {
                        (CancelBatchStatus::Rejected, Some(event.reason.to_string()))
                    }
                    OrderEventAny::CancelDenied(event)
                        if event.causation_id == Some(*command_id) =>
                    {
                        (CancelBatchStatus::NotSent, Some(event.reason.to_string()))
                    }
                    OrderEventAny::Canceled(_)
                    | OrderEventAny::Expired(_)
                    | OrderEventAny::Filled(_)
                    | OrderEventAny::Rejected(_)
                    | OrderEventAny::Denied(_)
                    | OrderEventAny::FillVoided(_) => {
                        let cache = cache.borrow();
                        let Some(order) = cache
                            .order(&cid)
                            .filter(|order| order.last_event() == event && order.is_closed())
                        else {
                            return;
                        };
                        match event {
                            OrderEventAny::Canceled(canceled)
                                if order.status() == OrderStatus::Canceled
                                    && canceled.causation_id.is_none_or(|id| id == *command_id) =>
                            {
                                (CancelBatchStatus::Canceled, None)
                            }
                            _ if order.status() == OrderStatus::Canceled => return,
                            _ => (CancelBatchStatus::Canceled, None),
                        }
                    }
                    _ => return,
                };
                if let Some((_, sender)) = pending.remove(&cid) {
                    let _ = sender.send(outcome);
                }
            });
            msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), handler.clone(), None);
            let _subscription = OrderEventSubscription(handler);
            let cancel_deadline =
                deadline.min(tokio::time::Instant::now() + CANCEL_BATCH_CONFIRM_TIMEOUT);
            for (inst_id, cancels) in cancels_by_instrument {
                for chunk in cancels.chunks(MAX_NATIVE_CANCEL_ORDERS) {
                    let command = TradingCommand::CancelOrders(BatchCancelOrders::new(
                        self.trader_id,
                        None,
                        strategy_id,
                        inst_id,
                        chunk.to_vec(),
                        nautilus_core::UUID4::new(),
                        now,
                        None,
                        None,
                    ));
                    msgbus::send_trading_command(
                        MessagingSwitchboard::exec_engine_queue_execute(),
                        command,
                    );
                }
            }
            for (cid, receiver) in receivers {
                let (status, _) = match tokio::time::timeout_at(cancel_deadline, receiver).await {
                    Ok(Ok(outcome)) => outcome,
                    _ => {
                        if tokio::time::Instant::now() >= deadline {
                            return Err(CommandError::new(
                                "handover_unresolved_orders",
                                format!(
                                    "Handover timed out waiting for cancel confirmation on order {cid}; source strategy remains paused/frozen."
                                ),
                            ));
                        }
                        (
                            CancelBatchStatus::Unknown,
                            Some("Cancel confirmation timed out".to_owned()),
                        )
                    }
                };
                match status {
                    CancelBatchStatus::Canceled => canceled_count += 1,
                    CancelBatchStatus::Unknown
                    | CancelBatchStatus::Rejected
                    | CancelBatchStatus::NotSent => {
                        unresolved.push(cid.to_string());
                    }
                }
            }
        }

        // Re-check Nautilus Cache for any orders belonging to this strategy that are still open.
        {
            let cache = self.cache.borrow();
            for order in
                cache.orders_open(None, None, Some(&strategy_id), Some(&self.account_id), None)
            {
                let cid = order.client_order_id().to_string();
                if !unresolved.contains(&cid) {
                    unresolved.push(cid);
                }
            }
        }

        // Cancel and verify terminal status for any accepted native TWAPs owned by `strategy_id`.
        // Loop until a synchronous post-check (zero `.await` across it) confirms simultaneously
        // that `strategy_native_twaps`, `strategy_pending_native_twaps`, `intent_db`, and
        // `cache.orders_open` all have zero remaining unresolved source entries — catching any
        // concurrent `resolve twap <seq> <id>` promotion that occurred while venue RPCs awaited.
        let is_terminal = |rows: &[velo_venues::VenueTwapHistoryEntry], twap_id: u64| {
            rows.iter().any(|entry| {
                entry.twap_id == Some(twap_id)
                    && matches!(
                        entry.status,
                        velo_venues::VenueTwapStatus::Finished
                            | velo_venues::VenueTwapStatus::Terminated
                            | velo_venues::VenueTwapStatus::Stopped
                            | velo_venues::VenueTwapStatus::Error
                    )
            })
        };
        let mut attempted_twaps: std::collections::HashSet<u64> = std::collections::HashSet::new();
        loop {
            let mut twaps_by_instrument: std::collections::BTreeMap<InstrumentId, Vec<u64>> =
                std::collections::BTreeMap::new();
            for ((sid, twap_id), owner) in self.strategy_native_twaps.borrow().iter() {
                if *sid == strategy_id && attempted_twaps.insert(*twap_id) {
                    twaps_by_instrument
                        .entry(owner.instrument_id)
                        .or_default()
                        .push(*twap_id);
                }
            }
            for (twap_inst_id, mut twap_ids) in twaps_by_instrument {
                twap_ids.sort_unstable();
                let inst = self.cache.borrow().instrument(&twap_inst_id).cloned();
                let ext = self.extensions.get(&twap_inst_id.venue).cloned();
                let (Some(inst), Some(ext)) = (inst, ext) else {
                    for twap_id in twap_ids {
                        let label = format!("TWAP-{twap_id}");
                        if !unresolved.contains(&label) {
                            unresolved.push(label);
                        }
                    }
                    continue;
                };

                // Pass 1: Fetch full unbounded TWAP history once for this instrument and prune any
                // already-terminal TWAPs before issuing cancellations.
                let pre_budget = remaining_budget(VENUE_QUERY_TIMEOUT)?;
                let mut active_twap_ids = Vec::new();
                match timeout(pre_budget, ext.query_twap_history(&inst, Some(usize::MAX))).await {
                    Ok(Ok(rows)) => {
                        let statuses = crate::engine_adapters::venue_twap_statuses(&rows);
                        self.risk_gate.apply_native_twap_history_statuses(&statuses);
                        self.prune_terminal_strategy_native_twaps(&rows);
                        for twap_id in twap_ids {
                            if !is_terminal(&rows, twap_id) {
                                active_twap_ids.push(twap_id);
                            }
                        }
                    }
                    Ok(Err(_)) => {
                        active_twap_ids.extend(twap_ids);
                    }
                    Err(_) => {
                        if tokio::time::Instant::now() >= deadline {
                            return Err(CommandError::new(
                                "handover_unresolved_orders",
                                "Handover timed out querying native TWAP history; source strategy remains paused/frozen.",
                            ));
                        }
                        active_twap_ids.extend(twap_ids);
                    }
                }
                if active_twap_ids.is_empty() {
                    continue;
                }
                if reject_paper_cancel {
                    for twap_id in active_twap_ids {
                        let label = format!("TWAP-{twap_id}");
                        if !unresolved.contains(&label) {
                            unresolved.push(label);
                        }
                    }
                    continue;
                }

                // Pass 2: Cancel all remaining active TWAPs for this instrument concurrently under the
                // remaining handover deadline.
                let cancel_budget = remaining_budget(VENUE_QUERY_TIMEOUT)?;
                let cancel_futs = active_twap_ids.iter().map(|&twap_id| {
                    let ext = Arc::clone(&ext);
                    let inst = inst.clone();
                    async move {
                        (
                            twap_id,
                            timeout(cancel_budget, ext.cancel_native_twap(&inst, twap_id)).await,
                        )
                    }
                });
                let cancel_outcomes = futures_util::future::join_all(cancel_futs).await;
                let mut cancel_requested = Vec::new();
                let mut timed_out_ids = Vec::new();
                for (twap_id, outcome) in cancel_outcomes {
                    let twap_label = format!("TWAP-{twap_id}");
                    match outcome {
                        Ok(Ok(())) => {
                            self.risk_gate.mark_native_twap_cancel_requested(twap_id);
                            cancel_requested.push(twap_id);
                        }
                        Ok(Err(_)) => {
                            if !unresolved.contains(&twap_label) {
                                unresolved.push(twap_label);
                            }
                        }
                        Err(_) => {
                            timed_out_ids.push(twap_label.clone());
                            if !unresolved.contains(&twap_label) {
                                unresolved.push(twap_label);
                            }
                        }
                    }
                }
                if !timed_out_ids.is_empty() && tokio::time::Instant::now() >= deadline {
                    return Err(CommandError::new(
                        "handover_unresolved_orders",
                        format!(
                            "Handover timed out canceling native TWAPs [{}]; source strategy remains paused/frozen.",
                            timed_out_ids.join(", ")
                        ),
                    ));
                }

                // Pass 3: Fetch full unbounded TWAP history once for this instrument to prove
                // terminal cancellation status for every cancel-requested TWAP.
                if !cancel_requested.is_empty() {
                    let verify_budget = remaining_budget(VENUE_QUERY_TIMEOUT)?;
                    match timeout(
                        verify_budget,
                        ext.query_twap_history(&inst, Some(usize::MAX)),
                    )
                    .await
                    {
                        Ok(Ok(rows)) => {
                            let statuses = crate::engine_adapters::venue_twap_statuses(&rows);
                            self.risk_gate.apply_native_twap_history_statuses(&statuses);
                            self.prune_terminal_strategy_native_twaps(&rows);
                            for twap_id in cancel_requested {
                                if is_terminal(&rows, twap_id) {
                                    canceled_count += 1;
                                } else {
                                    let label = format!("TWAP-{twap_id}");
                                    if !unresolved.contains(&label) {
                                        unresolved.push(label);
                                    }
                                }
                            }
                        }
                        Ok(Err(_)) => {
                            for twap_id in cancel_requested {
                                let label = format!("TWAP-{twap_id}");
                                if !unresolved.contains(&label) {
                                    unresolved.push(label);
                                }
                            }
                        }
                        Err(_) => {
                            if tokio::time::Instant::now() >= deadline {
                                return Err(CommandError::new(
                                    "handover_unresolved_orders",
                                    "Handover timed out verifying native TWAP cancellation; source strategy remains paused/frozen.",
                                ));
                            }
                            for twap_id in cancel_requested {
                                let label = format!("TWAP-{twap_id}");
                                if !unresolved.contains(&label) {
                                    unresolved.push(label);
                                }
                            }
                        }
                    }
                }
            }

            // Check persisted intent DB for any pending/OutcomeUnknown records (strictly fail-closed).
            // Note: `db.pending_native_attempts()` runs synchronously at the end of this call.
            if let Some(db) = &self.intent_db {
                let _ = remaining_budget(Duration::from_secs(1))?;
                collect_unresolved_intent_db_orders(
                    db,
                    &self.cache,
                    strategy_id,
                    instrument_id,
                    &mut unresolved,
                )
                .await?;
            }

            // Synchronous post-check barrier (ZERO `.await` across this block and return):
            // verify `strategy_native_twaps`, `strategy_pending_native_twaps`, and `cache`
            // simultaneously so no concurrent `resolve twap` promotion can escape handover.
            let mut remaining_accepted = Vec::new();
            let mut has_newly_promoted = false;
            for (sid, twap_id) in self.strategy_native_twaps.borrow().keys() {
                if *sid == strategy_id {
                    if !attempted_twaps.contains(twap_id) {
                        has_newly_promoted = true;
                    }
                    remaining_accepted.push(*twap_id);
                }
            }
            if has_newly_promoted && unresolved.is_empty() && tokio::time::Instant::now() < deadline
            {
                continue;
            }
            remaining_accepted.sort_unstable();
            for twap_id in remaining_accepted {
                let label = format!("TWAP-{twap_id}");
                if !unresolved.contains(&label) {
                    unresolved.push(label);
                }
            }
            let mut remaining_pending: Vec<i64> = self
                .strategy_pending_native_twaps
                .borrow()
                .iter()
                .filter_map(|(&seq, owner)| {
                    (owner.identity.owner_strategy_id == strategy_id).then_some(seq)
                })
                .collect();
            remaining_pending.sort_unstable();
            for seq in remaining_pending {
                let label = format!("TWAP-UNKNOWN-{seq}");
                if !unresolved.contains(&label) {
                    unresolved.push(label);
                }
            }
            {
                let cache = self.cache.borrow();
                for order in
                    cache.orders_open(None, None, Some(&strategy_id), Some(&self.account_id), None)
                {
                    let cid = order.client_order_id().to_string();
                    if !unresolved.contains(&cid) {
                        unresolved.push(cid);
                    }
                }
            }
            break;
        }

        if !unresolved.is_empty() {
            return Err(CommandError::new(
                "handover_unresolved_orders",
                format!(
                    "Handover held: source strategy remains paused with unresolved orders/trades: [{}]. Inspect and resolve them before retrying.",
                    unresolved.join(", ")
                ),
            ));
        }

        let _ = remaining_budget(Duration::from_secs(1))?;
        Ok(canceled_count)
    }
}

pub(super) async fn collect_unresolved_intent_db_orders(
    db: &VeloIntentDatabase,
    cache: &RefCell<Cache>,
    strategy_id: StrategyId,
    instrument_id: Option<InstrumentId>,
    unresolved: &mut Vec<String>,
) -> Result<(), CommandError> {
    use nautilus_common::cache::database::CacheDatabaseAdapter as _;

    let rows = db.list_order_intents().map_err(|err| {
        CommandError::new(
            "handover_db_check_failed",
            format!(
                "Handover held: failed to read persisted order intents ({err}); source strategy remains paused."
            ),
        )
    })?;
    for row in rows {
        let cached_owner = cache
            .borrow()
            .order(&row.client_order_id)
            .map(|o| o.strategy_id());
        let blocks_handover = match cached_owner {
            Some(owner) => owner == strategy_id,
            None => {
                let matches_instrument = instrument_id.is_none_or(|inst| row.instrument_id == inst);
                let persisted = db
                    .load_order(&row.client_order_id)
                    .await
                    .map_err(|err| {
                        CommandError::new(
                            "handover_db_check_failed",
                            format!(
                                "Handover held: failed to inspect persisted intent {} ({err}); source strategy remains paused.",
                                row.client_order_id
                            ),
                        )
                    })?;
                persisted.is_some_and(|order| order.strategy_id() == strategy_id)
                    || matches_instrument
            }
        };
        if blocks_handover {
            let cid = row.client_order_id.to_string();
            if !unresolved.contains(&cid) {
                unresolved.push(cid);
            }
        }
    }
    let native_rows = db.pending_native_attempts().map_err(|err| {
        CommandError::new(
            "handover_db_check_failed",
            format!(
                "Handover held: failed to read pending native order attempts ({err}); source strategy remains paused."
            ),
        )
    })?;
    let inst_str = instrument_id.map(|id| id.to_string());
    for row in native_rows {
        if inst_str
            .as_deref()
            .is_none_or(|inst| row.instrument_id == inst)
        {
            let id = format!("TWAP-UNKNOWN-{}", row.sequence);
            if !unresolved.contains(&id) {
                unresolved.push(id);
            }
        }
    }
    Ok(())
}
