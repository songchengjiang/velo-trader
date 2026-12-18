//! Only identities frozen on revocation are eligible for cancellation. A single
//! LocalSet task services the account, even when many orders reject at once.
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
use std::{
    collections::{HashMap, VecDeque},
    rc::Rc,
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};
use velo_command::protocol::CommandError;
use velo_storage::{AuditEvent, AuditRecord};

const CONFIRM_TIMEOUT: Duration = Duration::from_secs(4);
const FIRST_RETRY: Duration = Duration::from_millis(100);
const MAX_RETRY: Duration = Duration::from_secs(2);
const BURST: usize = 8;
const WINDOW: Duration = Duration::from_millis(100);

#[derive(Default)]
pub(super) struct FaultOrders {
    sweeps: HashMap<StrategyId, Sweep>,
    wake: Rc<Notify>,
    sent_at: VecDeque<Instant>,
}

struct Sweep {
    generation: u64,
    started: Instant,
    audited: bool,
    targets: HashMap<ClientOrderId, Target>,
}

struct Target {
    instrument: InstrumentId,
    init: UUID4,
    sent: Option<VenueOrderId>,
    command: Option<UUID4>,
    last_rejection: Option<UUID4>,
    due: Option<Instant>,
    delay: Duration,
}

impl FaultOrders {
    pub(super) fn unverified_count(&self) -> usize {
        self.sweeps.values().map(|s| s.targets.len()).sum()
    }

    fn available(&mut self, now: Instant) -> usize {
        while self.sent_at.front().is_some_and(|&at| at + WINDOW <= now) {
            self.sent_at.pop_front();
        }
        BURST - self.sent_at.len()
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        let refill = (self.sent_at.len() == BURST).then(|| self.sent_at[0] + WINDOW);
        self.sweeps
            .values()
            .filter_map(|s| {
                let audit = (!s.audited).then(|| s.started + CONFIRM_TIMEOUT);
                let send = s
                    .targets
                    .values()
                    .filter_map(|t| t.due)
                    .min()
                    .map(|due| refill.map_or(due, |at| due.max(at)));
                audit.into_iter().chain(send).min()
            })
            .min()
    }
}

impl LiveNodeContext {
    #[cfg(test)]
    pub(super) fn fault_sent(&self, id: StrategyId, cid: ClientOrderId) -> Option<VenueOrderId> {
        self.execution
            .fault_orders
            .borrow()
            .sweeps
            .get(&id)?
            .targets
            .get(&cid)?
            .sent
    }

    pub(super) fn ensure_fault_cleanup_complete(&self, id: StrategyId) -> Result<(), CommandError> {
        if let Some(sweep) = self.execution.fault_orders.borrow().sweeps.get(&id) {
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
        if let Some(sweep) = self.execution.fault_orders.borrow().sweeps.get(&id) {
            return sweep.targets.len();
        }
        let mut targets = HashMap::new();
        let started = Instant::now();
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
                if order.is_closed()
                    || order.strategy_id() != id
                    || order
                        .account_id()
                        .is_some_and(|account| account != self.account_id)
                {
                    continue;
                }
                targets
                    .entry(order.client_order_id())
                    .or_insert_with(|| Target {
                        instrument: order.instrument_id(),
                        init: order.init_id(),
                        sent: None,
                        command: None,
                        last_rejection: None,
                        due: order.venue_order_id().map(|_| started),
                        delay: FIRST_RETRY,
                    });
            }
        }
        let count = targets.len();
        if count != 0 {
            self.execution.fault_orders.borrow_mut().sweeps.insert(
                id,
                Sweep {
                    generation,
                    targets,
                    started,
                    audited: false,
                },
            );
            self.service_fault_orders(false);
        }
        count
    }

    pub(super) fn observe_fault_order(&self, event: &OrderEventAny) {
        let mut pending = self.execution.fault_orders.borrow_mut();
        let id = event.strategy_id();
        let cid = event.client_order_id();
        let Some(sweep) = pending.sweeps.get_mut(&id) else {
            return;
        };
        let Some(target) = sweep.targets.get_mut(&cid) else {
            return;
        };
        if event.instrument_id() != target.instrument
            || event.account_id().is_some_and(|a| a != self.account_id)
        {
            return;
        }
        let cache = self.node.cache.borrow();
        let Some(order) = cache.order(&cid) else {
            return;
        };
        if order.init_id() != target.init
            || order.strategy_id() != id
            || order.instrument_id() != target.instrument
            || order.account_id().is_some_and(|a| a != self.account_id)
        {
            return;
        }
        if order.is_closed() {
            sweep.targets.remove(&cid);
            if sweep.targets.is_empty() {
                pending.sweeps.remove(&id);
            }
            pending.wake.notify_one();
            return;
        }
        let Some(vid) = order.venue_order_id() else {
            return;
        };
        let rejection = match event {
            OrderEventAny::CancelRejected(e) => Some((e.event_id, e.causation_id)),
            OrderEventAny::CancelDenied(e) => Some((e.event_id, e.causation_id)),
            OrderEventAny::Accepted(_) | OrderEventAny::Updated(_) | OrderEventAny::Filled(_) => {
                None
            }
            _ => return,
        };
        if target.sent == Some(vid) {
            let Some((event_id, cause)) = rejection else {
                return;
            };
            if target.due.is_some()
                || target.last_rejection == Some(event_id)
                || event.venue_order_id().is_some_and(|v| v != vid)
                || cause.is_some() && cause != target.command
            {
                return;
            }
            target.last_rejection = Some(event_id);
            target.due = Some(Instant::now() + target.delay);
            target.delay = (target.delay * 2).min(MAX_RETRY);
            pending.wake.notify_one();
            return;
        }
        target.delay = FIRST_RETRY;
        target.due = Some(Instant::now());
        drop(order);
        drop(cache);
        drop(pending);
        self.service_fault_orders(false);
    }

    pub(super) async fn monitor_fault_orders(self) {
        let wake = self.execution.fault_orders.borrow().wake.clone();
        loop {
            // Timers own no order IDs. On every wake the current generation,
            // exact order instance and cache state are resolved again.
            let deadline = self.execution.fault_orders.borrow().deadline();
            if let Some(at) = deadline {
                tokio::select! {
                    () = tokio::time::sleep_until(at) => self.service_fault_orders(false),
                    () = wake.notified() => {}
                }
            } else {
                wake.notified().await;
            }
        }
    }

    /// Successful account reconciliation supersedes pending backoff, including
    /// lost cancel responses where the venue ID has not changed.
    pub(super) fn service_fault_orders(&self, reconciled: bool) {
        let mut pending = self.execution.fault_orders.borrow_mut();
        if pending.sweeps.is_empty() {
            return;
        }
        let now = Instant::now();
        let budget = pending.available(now);
        let mut sends = Vec::new();
        let cache = self.node.cache.borrow();
        pending.sweeps.retain(|&id, sweep| {
            let audit = !sweep.audited && now >= sweep.started + CONFIRM_TIMEOUT;
            sweep.targets.retain(|&cid, target| {
                if !reconciled && !audit && target.due.is_none_or(|at| at > now) {
                    return true;
                }
                // Missing or foreign cache entries are not proof of termination.
                let Some(order) = cache.order(&cid).filter(|order| {
                    order.init_id() == target.init
                        && order.strategy_id() == id
                        && order.instrument_id() == target.instrument
                        && order.account_id().is_none_or(|a| a == self.account_id)
                }) else {
                    target.due = None;
                    return true;
                };
                if order.is_closed() {
                    return false;
                }
                let Some(vid) = order.venue_order_id() else {
                    target.due = None;
                    return true;
                };
                if reconciled || target.sent != Some(vid) {
                    target.due = Some(now);
                }
                if sends.len() < budget && target.due.is_some_and(|at| at <= now) {
                    sends.push((id, sweep.generation, target.instrument, cid, vid));
                }
                true
            });
            if sweep.targets.is_empty() {
                return false;
            }
            if audit {
                sweep.audited = true;
                self.execution
                    .audit_log
                    .record(AuditRecord::now(AuditEvent::RiskBreach {
                        rule: "fault_cancel_unverified".into(),
                        detail: format!(
                            "{id} generation {}: {} unverified fault order(s)",
                            sweep.generation,
                            sweep.targets.len()
                        ),
                        strategy_id: Some(id.to_string()),
                    }));
            }
            true
        });
        pending.wake.notify_one();
        drop(cache);
        drop(pending);
        for (id, generation, inst, cid, vid) in sends {
            let command = UUID4::new();
            let cancel = CancelOrder::new(
                self.trader_id,
                None,
                id,
                inst,
                cid,
                Some(vid),
                command,
                get_atomic_clock_realtime().get_time_ns(),
                None,
                None,
            );
            // A synchronous bus callback can retire a sweep, consume another
            // slot or reschedule this target. Charge only actual dispatches.
            let mut pending = self.execution.fault_orders.borrow_mut();
            let now = Instant::now();
            if pending.available(now) == 0 {
                break;
            }
            let Some(target) = pending
                .sweeps
                .get_mut(&id)
                .filter(|s| s.generation == generation)
                .and_then(|s| s.targets.get_mut(&cid))
                .filter(|t| t.due.is_some_and(|at| at <= now))
            else {
                continue;
            };
            target.due = None;
            target.sent = Some(vid);
            target.command = Some(command);
            pending.sent_at.push_back(Instant::now());
            drop(pending);
            msgbus::send_trading_command(
                MessagingSwitchboard::exec_engine_queue_execute(),
                TradingCommand::CancelOrder(cancel),
            );
        }
    }
}
