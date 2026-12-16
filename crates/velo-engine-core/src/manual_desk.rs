//! Permanent manual trading strategy (`VELO-MANUAL-001`) hosted inside `LiveNode` / `BacktestEngine`.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet, VecDeque},
    fmt,
    rc::Rc,
};

use nautilus_common::actor::{DataActor, DataActorNative};
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    data::OrderBookDeltas,
    enums::{BookType, OrderStatus, OrderType, TimeInForce},
    events::{
        OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDenied,
        OrderEventAny, OrderExpired, OrderFilled, OrderModifyDenied, OrderModifyRejected,
        OrderPendingUpdate, OrderRejected, OrderUpdated,
    },
    identifiers::{ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, VenueOrderId},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use tokio::sync::oneshot;

use crate::{backtest_strategy_core::order_to_status_report, risk_gate::RiskAdmissionGate};

/// Fixed strategy ID for the permanent manual desk inside `LiveNode`.
pub const MANUAL_DESK_STRATEGY_ID: &str = "VELO-MANUAL-001";

/// Synchronous acknowledgment delivered back to an awaiting CLI IPC handler.
#[derive(Clone, Debug)]
pub enum ManualOrderAck {
    Accepted {
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        report: Option<OrderStatusReport>,
    },
    Filled {
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        report: Option<OrderStatusReport>,
    },
    Canceled {
        client_order_id: ClientOrderId,
        venue_order_id: Option<VenueOrderId>,
        report: Option<OrderStatusReport>,
    },
    Denied {
        client_order_id: ClientOrderId,
        reason: String,
    },
    Rejected {
        client_order_id: ClientOrderId,
        reason: String,
    },
}

/// Outcome delivered back to an awaiting CLI `cancel` or `amend` handler.
#[derive(Clone, Debug)]
pub enum ManualActionAck {
    Confirmed,
    Rejected(String),
}

/// Shared single-threaded waiter tables linking strategy callbacks to IPC futures.
#[derive(Clone, Default)]
pub struct ManualDeskWaiters {
    inner: Rc<RefCell<WaitersInner>>,
}

struct PendingModifyWaiter {
    tx: oneshot::Sender<ManualActionAck>,
    command_id: Option<UUID4>,
}

#[derive(Default)]
struct WaitersInner {
    order_acks: HashMap<ClientOrderId, oneshot::Sender<ManualOrderAck>>,
    cancel_acks: HashMap<ClientOrderId, oneshot::Sender<ManualActionAck>>,
    modify_acks: HashMap<ClientOrderId, VecDeque<PendingModifyWaiter>>,
}

impl fmt::Debug for ManualDeskWaiters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let i = self.inner.borrow();
        f.debug_struct("ManualDeskWaiters")
            .field("pending_orders", &i.order_acks.len())
            .field("pending_cancels", &i.cancel_acks.len())
            .field("pending_modifies", &i.modify_acks.len())
            .finish()
    }
}

impl ManualDeskWaiters {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register_order(
        &self,
        client_order_id: ClientOrderId,
    ) -> oneshot::Receiver<ManualOrderAck> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .borrow_mut()
            .order_acks
            .insert(client_order_id, tx);
        rx
    }
    pub fn register_cancel(
        &self,
        client_order_id: ClientOrderId,
    ) -> oneshot::Receiver<ManualActionAck> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .borrow_mut()
            .cancel_acks
            .insert(client_order_id, tx);
        rx
    }
    pub fn register_modify(
        &self,
        client_order_id: ClientOrderId,
    ) -> oneshot::Receiver<ManualActionAck> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .borrow_mut()
            .modify_acks
            .entry(client_order_id)
            .or_default()
            .push_back(PendingModifyWaiter {
                tx,
                command_id: None,
            });
        rx
    }
    pub fn try_register_modify(
        &self,
        client_order_id: ClientOrderId,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        Ok(self.register_modify(client_order_id))
    }
    pub fn bind_modify_command_id(&self, client_order_id: &ClientOrderId, command_id: UUID4) {
        if let Some(queue) = self.inner.borrow_mut().modify_acks.get_mut(client_order_id)
            && let Some(waiter) = queue.iter_mut().rev().find(|w| w.command_id.is_none())
        {
            waiter.command_id = Some(command_id);
        }
    }
    pub fn cancel_modify(&self, client_order_id: &ClientOrderId) {
        let mut inner = self.inner.borrow_mut();
        if let Some(queue) = inner.modify_acks.get_mut(client_order_id) {
            if let Some(pos) = queue.iter().rposition(|w| w.command_id.is_none()) {
                queue.remove(pos);
            } else {
                queue.pop_back();
            }
            if queue.is_empty() {
                inner.modify_acks.remove(client_order_id);
            }
        }
    }
    pub fn resolve_order(&self, client_order_id: &ClientOrderId, ack: ManualOrderAck) {
        if let Some(tx) = self.inner.borrow_mut().order_acks.remove(client_order_id) {
            let _ = tx.send(ack);
        }
    }
    pub fn resolve_cancel(&self, client_order_id: &ClientOrderId, ack: ManualActionAck) {
        if let Some(tx) = self.inner.borrow_mut().cancel_acks.remove(client_order_id) {
            let _ = tx.send(ack);
        }
    }
    pub fn resolve_modify(&self, client_order_id: &ClientOrderId, ack: ManualActionAck) {
        if let Some(queue) = self.inner.borrow_mut().modify_acks.remove(client_order_id) {
            for waiter in queue {
                let _ = waiter.tx.send(ack.clone());
            }
        }
    }
    pub fn resolve_modify_for_update(&self, event: &OrderUpdated) {
        self.resolve_modify_for_reject(
            &event.client_order_id,
            event.causation_id,
            ManualActionAck::Confirmed,
        );
    }
    pub fn resolve_modify_for_reject(
        &self,
        client_order_id: &ClientOrderId,
        causation_id: Option<UUID4>,
        ack: ManualActionAck,
    ) {
        let mut inner = self.inner.borrow_mut();
        if let Some(queue) = inner.modify_acks.get_mut(client_order_id) {
            let pos = queue
                .iter()
                .position(|w| w.command_id.is_none_or(|id| causation_id == Some(id)));
            if let Some(idx) = pos
                && let Some(waiter) = queue.remove(idx)
            {
                let _ = waiter.tx.send(ack);
            }
            if queue.is_empty() {
                inner.modify_acks.remove(client_order_id);
            }
        }
    }
}

enum Deferred {
    Submit(Vec<OrderAny>, Option<PositionId>, Option<Params>, bool),
    Cancel(ClientOrderId),
    CancelAll,
    Modify(
        ClientOrderId,
        Option<Quantity>,
        Option<Price>,
        Option<Price>,
    ),
}

#[derive(Default)]
struct ReplayQueue {
    control_time: Rc<Cell<UnixNanos>>,
    delays: crate::bridge::DispatchDelays,
    pending: HashMap<InstrumentId, VecDeque<(u64, u64, Deferred)>>,
}

/// Permanent Nautilus [`Strategy`] handling manual CLI trading commands.
pub struct VeloManualDesk {
    core: StrategyCore,
    replay: Option<ReplayQueue>,
    waiters: ManualDeskWaiters,
    risk_gate: RiskAdmissionGate,
    paper_quote_instruments: HashSet<InstrumentId>,
}

impl fmt::Debug for VeloManualDesk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VeloManualDesk")
            .field("strategy_id", &MANUAL_DESK_STRATEGY_ID)
            .field("waiters", &self.waiters)
            .finish()
    }
}

impl VeloManualDesk {
    #[must_use]
    pub fn new(waiters: ManualDeskWaiters, risk_gate: RiskAdmissionGate) -> Self {
        let config = StrategyConfig {
            strategy_id: Some(StrategyId::from(MANUAL_DESK_STRATEGY_ID)),
            order_id_tag: None,
            ..StrategyConfig::default()
        };
        Self {
            core: StrategyCore::new(config),
            replay: None,
            waiters,
            risk_gate,
            paper_quote_instruments: HashSet::new(),
        }
    }

    pub(crate) fn with_replay(
        mut self,
        ids: impl Iterator<Item = InstrumentId>,
        delays: crate::bridge::DispatchDelays,
        control_time: Rc<Cell<UnixNanos>>,
    ) -> Self {
        self.replay = Some(ReplayQueue {
            control_time,
            delays,
            pending: ids.map(|id| (id, VecDeque::new())).collect(),
        });
        self
    }

    fn enqueue(&mut self, id: InstrumentId, cmd: Deferred) -> anyhow::Result<()> {
        let queue = self.replay.as_mut().unwrap();
        let due = queue.delays.eligible(
            queue.control_time.get().as_u64(),
            matches!(cmd, Deferred::Submit(..)),
        );
        let pending = queue
            .pending
            .get_mut(&id)
            .ok_or_else(|| anyhow::anyhow!("unknown replay target"))?;
        let index = pending.partition_point(|(ts, ..)| *ts <= due);
        pending.insert(index, (due, self.risk_gate.dispatch_epoch(), cmd));
        Ok(())
    }

    fn fail_submitted(&self, cids: &[ClientOrderId], reason: &str) {
        for &cid in cids {
            self.risk_gate.release(&cid);
            self.waiters.resolve_order(
                &cid,
                ManualOrderAck::Denied {
                    client_order_id: cid,
                    reason: reason.to_owned(),
                },
            );
        }
    }

    pub(crate) fn withdraw_replay_manual_orders(
        &mut self,
        id: InstrumentId,
        matches: impl Fn(ClientOrderId) -> bool,
    ) -> Vec<ClientOrderId> {
        let mut withdrawn = Vec::new();
        let Some(pending) = self.replay.as_mut().and_then(|q| q.pending.get_mut(&id)) else {
            return withdrawn;
        };
        pending.retain_mut(|(_, _, command)| {
            let Deferred::Submit(orders, ..) = command else {
                return true;
            };
            // Keep an unsent bracket atomic so we never dispatch dangling OTO/OCO links.
            let cancel_group = orders.iter().any(|o| {
                matches(o.client_order_id())
                    && (o.parent_order_id().is_some() || o.linked_order_ids().is_some())
            });
            orders.retain(|o| {
                let cid = o.client_order_id();
                if cancel_group || matches(cid) {
                    withdrawn.push(cid);
                    false
                } else {
                    true
                }
            });
            !orders.is_empty()
        });
        for &cid in &withdrawn {
            self.cleanup_terminal(&cid);
            self.waiters.resolve_order(
                &cid,
                ManualOrderAck::Canceled {
                    client_order_id: cid,
                    venue_order_id: None,
                    report: None,
                },
            );
        }
        withdrawn
    }

    pub fn pin_paper_quotes(&mut self, instrument_id: InstrumentId) {
        if self.paper_quote_instruments.insert(instrument_id) {
            self.subscribe_quotes(instrument_id, None, None);
        }
    }

    pub fn submit_manual_order(
        &mut self,
        order: OrderAny,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<oneshot::Receiver<ManualOrderAck>> {
        let cid = order.client_order_id();
        let rx = self.waiters.register_order(cid);
        if self.replay.is_some() {
            self.enqueue(
                order.instrument_id(),
                Deferred::Submit(vec![order], position_id, params, false),
            )?;
            return Ok(rx);
        }
        if let Err(err) = Strategy::submit_order(self, order, position_id, client_id, params) {
            self.fail_submitted(&[cid], &err.to_string());
            return Err(err);
        }
        Ok(rx)
    }

    pub fn submit_manual_order_list(
        &mut self,
        orders: Vec<OrderAny>,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<Vec<(ClientOrderId, oneshot::Receiver<ManualOrderAck>)>> {
        let cids: Vec<ClientOrderId> = orders.iter().map(Order::client_order_id).collect();
        let receivers = cids
            .iter()
            .map(|&cid| (cid, self.waiters.register_order(cid)))
            .collect();
        if self.replay.is_some() {
            let id = orders
                .first()
                .ok_or_else(|| anyhow::anyhow!("empty manual list"))?
                .instrument_id();
            anyhow::ensure!(
                orders.iter().all(|o| o.instrument_id() == id),
                "mixed manual list"
            );
            self.enqueue(id, Deferred::Submit(orders, position_id, params, true))?;
            return Ok(receivers);
        }
        if let Err(err) = Strategy::submit_order_list(self, orders, position_id, client_id, params)
        {
            self.fail_submitted(&cids, &err.to_string());
            return Err(err);
        }
        Ok(receivers)
    }

    pub fn cancel_manual_order(
        &mut self,
        order: &OrderAny,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let cid = order.client_order_id();
        let rx = self.waiters.register_cancel(cid);
        if self.replay.is_some() {
            self.enqueue(order.instrument_id(), Deferred::Cancel(cid))?;
            return Ok(rx);
        }
        Strategy::cancel_order(self, cid, client_id, None)?;
        Ok(rx)
    }

    pub fn cancel_all_manual_orders(
        &mut self,
        instrument_id: InstrumentId,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<()> {
        if self.replay.is_some() {
            return self.enqueue(instrument_id, Deferred::CancelAll);
        }
        Strategy::cancel_all_orders(self, instrument_id, None, client_id, false, None)
    }

    pub fn modify_manual_order(
        &mut self,
        order: &OrderAny,
        quantity: Option<Quantity>,
        price: Option<Price>,
        trigger_price: Option<Price>,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let cid = order.client_order_id();
        let rx = self.waiters.try_register_modify(cid)?;
        if self.replay.is_some() {
            self.enqueue(
                order.instrument_id(),
                Deferred::Modify(cid, quantity, price, trigger_price),
            )?;
            return Ok(rx);
        }
        if let Err(err) =
            Strategy::modify_order(self, cid, quantity, price, trigger_price, client_id, None)
        {
            self.waiters.cancel_modify(&cid);
            return Err(err);
        }
        Ok(rx)
    }

    fn build_order_report(&self, client_order_id: ClientOrderId) -> Option<OrderStatusReport> {
        let cache = DataActorNative::cache_rc(self);
        let cache = cache.borrow();
        let order = cache.order(&client_order_id)?;
        order_to_status_report(&order, order.account_id()?)
    }

    fn cleanup_terminal(&self, client_order_id: &ClientOrderId) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.release(client_order_id);
        }
        self.waiters.resolve_modify(
            client_order_id,
            ManualActionAck::Rejected(
                "Order reached terminal state while modify was pending".to_owned(),
            ),
        );
    }
}

impl DataActor for VeloManualDesk {
    fn on_start(&mut self) -> anyhow::Result<()> {
        if let Some(queue) = &self.replay {
            for id in queue.pending.keys().copied().collect::<Vec<_>>() {
                self.subscribe_book_deltas(id, BookType::L2_MBP, None, None, false, None);
            }
        }
        Ok(())
    }

    fn on_book_deltas(&mut self, book: &OrderBookDeltas) -> anyhow::Result<()> {
        let id = book.instrument_id;
        let Some(pending) = self.replay.as_mut().and_then(|q| q.pending.get_mut(&id)) else {
            return Ok(());
        };
        let mut due = Vec::new();
        while pending
            .front()
            .is_some_and(|(ts, ..)| *ts <= book.ts_event.as_u64())
        {
            due.push(pending.pop_front().unwrap());
        }
        for (_, epoch, cmd) in due {
            match cmd {
                Deferred::Submit(mut orders, pos, params, list) => {
                    let ids: Vec<_> = orders.iter().map(Order::client_order_id).collect();
                    if orders.iter().any(|o| {
                        !o.is_reduce_only()
                            && !self.risk_gate.can_dispatch(&o.client_order_id(), epoch)
                    }) {
                        self.fail_submitted(&ids, "Order no longer allowed at dispatch");
                        continue;
                    }
                    let result = if list {
                        Strategy::submit_order_list(self, orders, pos, None, params)
                    } else {
                        Strategy::submit_order(self, orders.pop().unwrap(), pos, None, params)
                    };
                    if let Err(e) = result {
                        self.fail_submitted(&ids, &e.to_string());
                    }
                }
                Deferred::Cancel(cid) => {
                    if let Err(e) = Strategy::cancel_order(self, cid, None, None) {
                        self.waiters
                            .resolve_cancel(&cid, ManualActionAck::Rejected(e.to_string()));
                    }
                }
                Deferred::CancelAll => {
                    Strategy::cancel_all_orders(self, id, None, None, false, None)?
                }
                Deferred::Modify(cid, qty, price, trigger_price) => {
                    if !self.risk_gate.can_dispatch(&cid, epoch) {
                        self.risk_gate.withdraw_queued_amend(&cid);
                        self.waiters.resolve_modify(
                            &cid,
                            ManualActionAck::Rejected("Order no longer allowed at dispatch".into()),
                        );
                        continue;
                    }
                    if let Err(e) =
                        Strategy::modify_order(self, cid, qty, price, trigger_price, None, None)
                    {
                        self.risk_gate.withdraw_queued_amend(&cid);
                        self.waiters
                            .resolve_modify(&cid, ManualActionAck::Rejected(e.to_string()));
                    }
                }
            }
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        if let Some(q) = self.replay.take() {
            for (id, commands) in q.pending {
                self.unsubscribe_book_deltas(id, None, None);
                for (_, _, cmd) in commands {
                    if let Deferred::Modify(cid, ..) = cmd {
                        self.risk_gate.withdraw_queued_amend(&cid);
                    } else if let Deferred::Submit(orders, ..) = cmd {
                        for order in orders {
                            self.risk_gate.release(&order.client_order_id());
                        }
                    }
                }
            }
        }
        for id in std::mem::take(&mut self.paper_quote_instruments) {
            self.unsubscribe_quotes(id, None, None);
        }
        Ok(())
    }
}

nautilus_strategy!(VeloManualDesk, {
    fn on_order_denied(&mut self, e: OrderDenied) {
        self.cleanup_terminal(&e.client_order_id);
        self.waiters.resolve_order(
            &e.client_order_id,
            ManualOrderAck::Denied {
                client_order_id: e.client_order_id,
                reason: e.reason.to_string(),
            },
        );
    }
    fn on_order_rejected(&mut self, e: OrderRejected) {
        self.cleanup_terminal(&e.client_order_id);
        self.waiters.resolve_order(
            &e.client_order_id,
            ManualOrderAck::Rejected {
                client_order_id: e.client_order_id,
                reason: e.reason.to_string(),
            },
        );
    }
    fn on_order_accepted(&mut self, e: OrderAccepted) {
        let report = self.build_order_report(e.client_order_id);
        self.waiters.resolve_order(
            &e.client_order_id,
            ManualOrderAck::Accepted {
                client_order_id: e.client_order_id,
                venue_order_id: e.venue_order_id,
                report,
            },
        );
    }
    fn on_order_filled(&mut self, e: &OrderFilled) {
        let is_closed = DataActorNative::cache_rc(self)
            .borrow()
            .order(&e.client_order_id)
            .is_some_and(|o| o.status() == OrderStatus::Filled || o.is_closed());
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.on_order_filled(
                &e.client_order_id,
                e.instrument_id,
                e.order_side,
                e.last_qty.as_decimal(),
                e.last_px.as_decimal(),
                is_closed,
            );
        }
        if is_closed {
            self.cleanup_terminal(&e.client_order_id);
        }
        let report = self.build_order_report(e.client_order_id);
        self.waiters.resolve_order(
            &e.client_order_id,
            ManualOrderAck::Filled {
                client_order_id: e.client_order_id,
                venue_order_id: e.venue_order_id,
                report,
            },
        );
    }
    fn on_order_canceled(&mut self, e: &OrderCanceled) {
        let cid = e.client_order_id;
        self.cleanup_terminal(&cid);
        self.waiters
            .resolve_cancel(&cid, ManualActionAck::Confirmed);
        let canceled_on_submission = DataActorNative::cache_rc(self).borrow().order(&cid).is_some_and(|o| {
            o.status() == OrderStatus::Canceled
                && o.filled_qty().is_zero()
                && (o.time_in_force() == TimeInForce::Ioc || o.order_type() == OrderType::Market)
                && matches!(o.last_event(), OrderEventAny::Canceled(a) if a.event_id == e.event_id)
        });
        if canceled_on_submission && let Some(mut report) = self.build_order_report(cid) {
            report.cancel_reason = e.reason.map(|r| r.to_string());
            self.waiters.resolve_order(
                &cid,
                ManualOrderAck::Canceled {
                    client_order_id: cid,
                    venue_order_id: e.venue_order_id,
                    report: Some(report),
                },
            );
        }
    }
    fn on_order_expired(&mut self, e: OrderExpired) {
        self.cleanup_terminal(&e.client_order_id);
    }
    fn on_order_cancel_rejected(&mut self, e: OrderCancelRejected) {
        self.waiters.resolve_cancel(
            &e.client_order_id,
            ManualActionAck::Rejected(e.reason.to_string()),
        );
    }
    fn on_order_cancel_denied(&mut self, e: OrderCancelDenied) {
        self.waiters.resolve_cancel(
            &e.client_order_id,
            ManualActionAck::Rejected(e.reason.to_string()),
        );
    }
    fn on_order_pending_update(&mut self, e: OrderPendingUpdate) {
        if !self.risk_gate.has_global_event_sync()
            && let Some(id) = e.causation_id
        {
            self.risk_gate.bind_amend(&e.client_order_id, id);
        }
        if let Some(id) = e.causation_id {
            self.waiters.bind_modify_command_id(&e.client_order_id, id);
        }
    }
    fn on_order_updated(&mut self, e: OrderUpdated) {
        if !self.risk_gate.has_global_event_sync() {
            let rem = DataActorNative::cache_rc(self)
                .borrow()
                .order(&e.client_order_id)
                .map(|o| o.leaves_qty().as_decimal());
            self.risk_gate
                .on_order_updated(&e.client_order_id, e.causation_id, e.price, rem);
        }
        self.waiters.resolve_modify_for_update(&e);
    }
    fn on_order_modify_rejected(&mut self, e: OrderModifyRejected) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate
                .reject_amend(&e.client_order_id, e.causation_id);
        }
        self.waiters.resolve_modify_for_reject(
            &e.client_order_id,
            e.causation_id,
            ManualActionAck::Rejected(e.reason.to_string()),
        );
    }
    fn on_order_modify_denied(&mut self, e: OrderModifyDenied) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate
                .reject_amend(&e.client_order_id, e.causation_id);
        }
        self.waiters.resolve_modify_for_reject(
            &e.client_order_id,
            e.causation_id,
            ManualActionAck::Rejected(e.reason.to_string()),
        );
    }
});
