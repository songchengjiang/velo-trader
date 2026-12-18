//! Account-local fault targets outlive the strategy bridge. Only the exact order
//! identities captured when the generation was revoked are eligible for cancellation.
use super::LiveNodeContext;
use nautilus_common::{
    messages::execution::{CancelOrder, TradingCommand},
    msgbus::{self, switchboard::MessagingSwitchboard},
};
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    events::OrderEventAny,
    identifiers::{ClientOrderId, InstrumentId, StrategyId, VenueOrderId},
    orders::Order,
};
use std::collections::HashMap;
use velo_command::protocol::CommandError;

#[derive(Default)]
pub(super) struct FaultOrders(HashMap<StrategyId, Sweep>);

struct Sweep {
    generation: u64,
    targets: HashMap<ClientOrderId, Target>,
}

struct Target {
    instrument: InstrumentId,
    sent: Option<VenueOrderId>,
}

impl LiveNodeContext {
    #[cfg(test)]
    pub(super) fn fault_sent(&self, id: StrategyId, cid: ClientOrderId) -> Option<VenueOrderId> {
        self.execution
            .fault_orders
            .borrow()
            .0
            .get(&id)?
            .targets
            .get(&cid)?
            .sent
    }

    pub(super) fn ensure_fault_cleanup_complete(&self, id: StrategyId) -> Result<(), CommandError> {
        if let Some(sweep) = self.execution.fault_orders.borrow().0.get(&id) {
            return Err(CommandError::new(
                "strategy_cleanup_pending",
                format!(
                    "{id} generation {} still has {} unconfirmed order(s)",
                    sweep.generation,
                    sweep.targets.len()
                ),
            ));
        }
        Ok(())
    }

    /// Freeze the target set before sending anything. An unacknowledged order is
    /// retained until its venue ID arrives, including an initially unassigned account.
    pub fn cancel_strategy_orders_on_fault(&self, id: StrategyId, generation: u64) -> usize {
        if let Some(sweep) = self.execution.fault_orders.borrow().0.get(&id) {
            return sweep.targets.len();
        }
        let mut targets = HashMap::new();
        let mut sends = Vec::new();
        {
            let cache = self.node.cache.borrow();
            let venue = Some(&self.primary_venue);
            let owner = Some(&id);
            let orders = cache
                .orders_open_refs(venue, None, owner, None, None)
                .into_iter()
                .chain(cache.orders_inflight_refs(venue, None, owner, None, None))
                .chain(cache.orders_active_local_refs(venue, None, owner, None, None));
            for order in orders {
                let cid = order.client_order_id();
                if order.is_closed()
                    || order.strategy_id() != id
                    || targets.contains_key(&cid)
                    || order
                        .account_id()
                        .is_some_and(|account| account != self.account_id)
                {
                    continue;
                }
                let instrument = order.instrument_id();
                let sent = order.venue_order_id();
                targets.insert(cid, Target { instrument, sent });
                if let Some(vid) = sent {
                    sends.push((instrument, cid, vid));
                }
            }
        }
        let count = targets.len();
        if count != 0 {
            self.execution.fault_orders.borrow_mut().0.insert(
                id,
                Sweep {
                    generation,
                    targets,
                },
            );
            for (inst, cid, vid) in sends {
                self.send_fault_cancel(id, inst, cid, vid);
            }
        }
        count
    }

    pub(super) fn observe_fault_order(&self, event: &OrderEventAny) {
        let mut pending = self.execution.fault_orders.borrow_mut();
        if pending.0.is_empty() {
            return;
        }
        let id = event.strategy_id();
        let cid = event.client_order_id();
        let Some(sweep) = pending.0.get_mut(&id) else {
            return;
        };
        let Some(target) = sweep.targets.get_mut(&cid) else {
            return;
        };
        let inst = event.instrument_id();
        if inst != target.instrument
            || event
                .account_id()
                .is_some_and(|account| account != self.account_id)
        {
            return;
        }
        let cache = self.node.cache.borrow();
        let Some(order) = cache.order(&cid) else {
            return;
        };
        if order.strategy_id() != id
            || order.instrument_id() != inst
            || order.account_id().is_some_and(|a| a != self.account_id)
        {
            return;
        }
        if order.is_closed() {
            sweep.targets.remove(&cid);
            if sweep.targets.is_empty() {
                pending.0.remove(&id);
            }
            return;
        }
        if !matches!(
            event,
            OrderEventAny::Accepted(_) | OrderEventAny::Updated(_) | OrderEventAny::Filled(_)
        ) {
            return;
        }
        let Some(vid) = order.venue_order_id() else {
            return;
        };
        if target.sent == Some(vid) {
            return;
        }
        target.sent = Some(vid);
        drop(order);
        drop(cache);
        drop(pending);
        self.send_fault_cancel(id, inst, cid, vid);
    }

    fn send_fault_cancel(
        &self,
        id: StrategyId,
        inst: InstrumentId,
        cid: ClientOrderId,
        vid: VenueOrderId,
    ) {
        msgbus::send_trading_command(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TradingCommand::CancelOrder(CancelOrder::new(
                self.trader_id,
                None,
                id,
                inst,
                cid,
                Some(vid),
                UUID4::new(),
                get_atomic_clock_realtime().get_time_ns(),
                None,
                None,
            )),
        );
    }
}
