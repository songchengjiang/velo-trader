//! Permanent manual trading strategy (`VELO-MANUAL-001`) hosted inside `LiveNode`.
//!
//! Routes all interactive CLI orders (`buy`/`sell`, brackets, whole-position `PositionTpsl`,
//! `Scale`, `TrailingStop`, `amend`, `cancel`, `close`) through the exact same Nautilus
//! `RiskEngine` / `ExecutionEngine` / `Cache` / `Portfolio` pipeline as TS strategies.

use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet},
    fmt,
    rc::Rc,
    sync::Arc,
};

use nautilus_common::actor::{DataActor, DataActorNative};
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    enums::{OrderStatus, OrderType, TimeInForce},
    events::{
        OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDenied,
        OrderEventAny, OrderExpired, OrderFilled, OrderModifyDenied, OrderModifyRejected,
        OrderPendingUpdate, OrderRejected, OrderUpdated,
    },
    identifiers::{ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, VenueOrderId},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use tokio::sync::oneshot;

use crate::{
    risk_gate::{AmendEventMatch, RiskAdmissionGate},
    risk_store::OrderIntentStore,
};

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

/// Shared single-threaded waiter tables linking `VeloManualDesk` callbacks to IPC futures.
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
    modify_acks: HashMap<ClientOrderId, PendingModifyWaiter>,
}

impl fmt::Debug for ManualDeskWaiters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.borrow();
        f.debug_struct("ManualDeskWaiters")
            .field("pending_orders", &inner.order_acks.len())
            .field("pending_cancels", &inner.cancel_acks.len())
            .field("pending_modifies", &inner.modify_acks.len())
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
        self.inner.borrow_mut().modify_acks.insert(
            client_order_id,
            PendingModifyWaiter {
                tx,
                command_id: None,
            },
        );
        rx
    }

    pub fn try_register_modify(
        &self,
        client_order_id: ClientOrderId,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let mut inner = self.inner.borrow_mut();
        if inner.modify_acks.contains_key(&client_order_id) {
            anyhow::bail!(
                "Order {client_order_id} already has an unconfirmed modify awaiting venue acknowledgment"
            );
        }
        let (tx, rx) = oneshot::channel();
        inner.modify_acks.insert(
            client_order_id,
            PendingModifyWaiter {
                tx,
                command_id: None,
            },
        );
        Ok(rx)
    }

    pub fn bind_modify_command_id(&self, client_order_id: &ClientOrderId, command_id: UUID4) {
        if let Some(waiter) = self.inner.borrow_mut().modify_acks.get_mut(client_order_id) {
            waiter.command_id = Some(command_id);
        }
    }

    pub fn cancel_modify(&self, client_order_id: &ClientOrderId) {
        self.inner.borrow_mut().modify_acks.remove(client_order_id);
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
        if let Some(waiter) = self.inner.borrow_mut().modify_acks.remove(client_order_id) {
            let _ = waiter.tx.send(ack);
        }
    }

    pub fn resolve_modify_for_update(&self, event: &OrderUpdated) {
        let mut inner = self.inner.borrow_mut();
        let matches = inner
            .modify_acks
            .get(&event.client_order_id)
            .is_some_and(|waiter| {
                waiter
                    .command_id
                    .is_none_or(|id| event.causation_id == Some(id))
            });
        if matches && let Some(waiter) = inner.modify_acks.remove(&event.client_order_id) {
            let _ = waiter.tx.send(ManualActionAck::Confirmed);
        }
    }

    pub fn resolve_modify_for_reject(
        &self,
        client_order_id: &ClientOrderId,
        causation_id: Option<UUID4>,
        ack: ManualActionAck,
    ) {
        let mut inner = self.inner.borrow_mut();
        let matches = inner
            .modify_acks
            .get(client_order_id)
            .is_some_and(|waiter| match waiter.command_id {
                Some(expected) => causation_id == Some(expected),
                None => true,
            });
        if matches && let Some(waiter) = inner.modify_acks.remove(client_order_id) {
            let _ = waiter.tx.send(ack);
        }
    }
}

/// Manual requests are planned and admitted against the published snapshot at
/// decision time. Only the next eligible L2 update for this target may dispatch.
enum Deferred {
    Submit(Vec<OrderAny>, Option<PositionId>, Option<Params>, bool),
    Cancel(ClientOrderId),
    CancelAll,
}
#[derive(Default)]
struct ReplayQueue {
    control_time: Rc<Cell<UnixNanos>>,
    latency_ns: u64,
    pending: HashMap<InstrumentId, std::collections::VecDeque<(u64, Deferred)>>,
}

/// Permanent Nautilus [`Strategy`] handling manual CLI trading commands.
pub struct VeloManualDesk {
    core: StrategyCore,
    replay: Option<ReplayQueue>,
    waiters: ManualDeskWaiters,
    risk_gate: RiskAdmissionGate,
    intent_store: Option<Arc<dyn OrderIntentStore>>,
    paper_quote_instruments: HashSet<InstrumentId>,
    algo_quote_instruments: HashSet<InstrumentId>,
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
    /// Creates a new permanent manual desk strategy.
    #[must_use]
    pub fn new(
        waiters: ManualDeskWaiters,
        risk_gate: RiskAdmissionGate,
        intent_store: Option<Arc<dyn OrderIntentStore>>,
    ) -> Self {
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
            intent_store,
            paper_quote_instruments: HashSet::new(),
            algo_quote_instruments: HashSet::new(),
        }
    }

    pub(crate) fn with_replay(
        mut self,
        ids: impl Iterator<Item = InstrumentId>,
        latency_ms: u64,
        control_time: Rc<Cell<UnixNanos>>,
    ) -> Self {
        self.replay = Some(ReplayQueue {
            control_time,
            latency_ns: latency_ms.saturating_mul(1_000_000),
            pending: ids.map(|id| (id, Default::default())).collect(),
        });
        self
    }

    fn enqueue(&mut self, id: InstrumentId, cmd: Deferred) -> anyhow::Result<()> {
        let queue = self.replay.as_mut().unwrap();
        let due = crate::bridge::eligible_at(queue.control_time.get().as_u64(), queue.latency_ns);
        queue
            .pending
            .get_mut(&id)
            .ok_or_else(|| anyhow::anyhow!("unknown replay target"))?
            .push_back((due, cmd));
        Ok(())
    }

    /// A smart child canceled before its first eligible book has no cache
    /// entry. Withdraw it locally so it cannot appear after its parent stops.
    pub(crate) fn withdraw_replay_child(
        &mut self,
        id: InstrumentId,
        cid: ClientOrderId,
    ) -> Option<OrderAny> {
        let pending = self.replay.as_mut()?.pending.get_mut(&id)?;
        let index = pending.iter().position(|(_, cmd)| {
            matches!(cmd, Deferred::Submit(orders, _, _, false) if orders[0].client_order_id() == cid)
        })?;
        let (_, Deferred::Submit(mut orders, ..)) = pending.remove(index)? else {
            unreachable!()
        };
        self.resolve_withdrawn(cid);
        orders.pop()
    }

    fn resolve_withdrawn(&self, cid: ClientOrderId) {
        self.waiters.resolve_order(
            &cid,
            ManualOrderAck::Canceled {
                client_order_id: cid,
                venue_order_id: None,
                report: None,
            },
        );
    }

    /// Remove unsent orders before the next book can dispatch them. The caller
    /// excludes smart children, whose reservations belong to their parent.
    pub(crate) fn withdraw_replay_manual_orders(
        &mut self,
        id: InstrumentId,
        matches: impl Fn(ClientOrderId) -> bool,
    ) -> Vec<ClientOrderId> {
        let mut withdrawn = Vec::new();
        let Some(pending) = self.replay.as_mut().and_then(|q| q.pending.get_mut(&id)) else {
            return withdrawn;
        };
        pending.retain_mut(|(_, command)| {
            let Deferred::Submit(orders, ..) = command else {
                return true;
            };
            // Independent scale legs can be removed individually. Keep an
            // unsent bracket atomic so we never dispatch dangling OTO/OCO links.
            let cancel_group = orders.iter().any(|order| {
                matches(order.client_order_id())
                    && (order.parent_order_id().is_some() || order.linked_order_ids().is_some())
            });
            orders.retain(|order| {
                let cid = order.client_order_id();
                if cancel_group || matches(cid) {
                    withdrawn.push(cid);
                    return false;
                }
                true
            });
            !orders.is_empty()
        });
        for &cid in &withdrawn {
            self.cleanup_terminal(&cid);
            self.resolve_withdrawn(cid);
        }
        withdrawn
    }

    pub fn pin_paper_quotes(&mut self, instrument_id: InstrumentId) {
        let already_subscribed = self.paper_quote_instruments.contains(&instrument_id)
            || self.algo_quote_instruments.contains(&instrument_id);
        if self.paper_quote_instruments.insert(instrument_id) && !already_subscribed {
            self.subscribe_quotes(instrument_id, None, None);
        }
    }

    /// Requests upstream live/paper quote subscription through `DataEngine` for an active smart
    /// order instrument (deduplicated against `pin_paper_quotes`).
    pub fn pin_algo_quotes(&mut self, instrument_id: InstrumentId) {
        let already_subscribed = self.paper_quote_instruments.contains(&instrument_id)
            || self.algo_quote_instruments.contains(&instrument_id);
        if self.algo_quote_instruments.insert(instrument_id) && !already_subscribed {
            self.subscribe_quotes(instrument_id, None, None);
        }
    }

    /// Releases the smart-order quote pin for `instrument_id`, unsubscribing upstream when no
    /// paper manual quote pin holds it.
    pub fn unpin_algo_quotes(&mut self, instrument_id: InstrumentId) {
        if self.algo_quote_instruments.remove(&instrument_id)
            && !self.paper_quote_instruments.contains(&instrument_id)
        {
            self.unsubscribe_quotes(instrument_id, None, None);
        }
    }

    /// Submits a single order through the Nautilus `Strategy` pipeline and returns an ACK receiver.
    ///
    /// # Errors
    ///
    /// Returns an error if Nautilus `Strategy::submit_order` fails.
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
            self.waiters.resolve_order(
                &cid,
                ManualOrderAck::Denied {
                    client_order_id: cid,
                    reason: err.to_string(),
                },
            );
            self.risk_gate.release(&cid);
            return Err(err);
        }
        Ok(rx)
    }

    /// Submits an order list (e.g. `NormalTpsl`, `PositionTpsl`, `Scale`) and returns ACK receivers.
    ///
    /// # Errors
    ///
    /// Returns an error if Nautilus `Strategy::submit_order_list` fails.
    pub fn submit_manual_order_list(
        &mut self,
        orders: Vec<OrderAny>,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<Vec<(ClientOrderId, oneshot::Receiver<ManualOrderAck>)>> {
        let mut receivers = Vec::with_capacity(orders.len());
        let cids: Vec<ClientOrderId> = orders.iter().map(Order::client_order_id).collect();
        for &cid in &cids {
            receivers.push((cid, self.waiters.register_order(cid)));
        }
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
        let _intent_list_guard = self.intent_store.as_ref().and_then(|store| {
            orders
                .first()
                .and_then(Order::order_list_id)
                .map(|list_id| store.stage_order_list(list_id, orders.len()))
        });
        if let Err(err) = Strategy::submit_order_list(self, orders, position_id, client_id, params)
        {
            for cid in &cids {
                self.waiters.resolve_order(
                    cid,
                    ManualOrderAck::Denied {
                        client_order_id: *cid,
                        reason: err.to_string(),
                    },
                );
                self.risk_gate.release(cid);
            }
            return Err(err);
        }
        Ok(receivers)
    }

    /// Cancels an order owned by the manual desk and returns an action ACK receiver.
    ///
    /// # Errors
    ///
    /// Returns an error if Nautilus `Strategy::cancel_order` fails.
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

    /// Cancels all open orders for `instrument_id`.
    ///
    /// # Errors
    ///
    /// Returns an error if Nautilus `Strategy::cancel_all_orders` fails.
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

    /// Modifies an open order owned by the manual desk and returns an action ACK receiver.
    ///
    /// # Errors
    ///
    /// Returns an error if Nautilus `Strategy::modify_order` fails.
    pub fn modify_manual_order(
        &mut self,
        order: &OrderAny,
        quantity: Option<nautilus_model::types::Quantity>,
        price: Option<nautilus_model::types::Price>,
        trigger_price: Option<nautilus_model::types::Price>,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let cid = order.client_order_id();
        let rx = self.waiters.try_register_modify(cid)?;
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
        let account_id = order.account_id()?;
        let venue_order_id = order
            .venue_order_id()
            .unwrap_or_else(|| VenueOrderId::from(client_order_id.as_str()));
        let mut report = OrderStatusReport::new(
            account_id,
            order.instrument_id(),
            Some(client_order_id),
            venue_order_id,
            Some(order.order_side()),
            order.order_type(),
            order.time_in_force(),
            order.status(),
            order.quantity(),
            order.filled_qty(),
            order.init_event().ts_event,
            order.ts_last(),
            UnixNanos::default(),
            None,
        );
        if let Some(px) = order.price() {
            report = report.with_price(px);
        }
        if let Some(tp) = order.trigger_price() {
            report = report.with_trigger_price(tp);
        }
        if order.is_reduce_only() {
            report = report.with_reduce_only(true);
        }
        if order.is_post_only() {
            report = report.with_post_only(true);
        }
        Some(report)
    }

    fn cleanup_terminal(&self, client_order_id: &ClientOrderId) {
        self.risk_gate.release(client_order_id);
        self.waiters.resolve_modify(
            client_order_id,
            ManualActionAck::Rejected(
                "Order reached terminal state while modify was pending".to_owned(),
            ),
        );
        if let Some(store) = &self.intent_store {
            let _ = store.remove_order_intent(client_order_id);
        }
    }
}

impl DataActor for VeloManualDesk {
    fn on_start(&mut self) -> anyhow::Result<()> {
        if let Some(queue) = &self.replay {
            for id in queue.pending.keys().copied().collect::<Vec<_>>() {
                self.subscribe_book_deltas(
                    id,
                    nautilus_model::enums::BookType::L2_MBP,
                    None,
                    None,
                    false,
                    None,
                );
            }
        }
        Ok(())
    }

    fn on_book_deltas(
        &mut self,
        book: &nautilus_model::data::OrderBookDeltas,
    ) -> anyhow::Result<()> {
        let id = book.instrument_id;
        let Some(pending) = self.replay.as_mut().and_then(|q| q.pending.get_mut(&id)) else {
            return Ok(());
        };
        let mut due = vec![];
        while pending
            .front()
            .is_some_and(|(ts, _)| *ts <= book.ts_event.as_u64())
        {
            due.push(pending.pop_front().unwrap().1)
        }
        if self.risk_gate.settings().paused {
            let (held, allowed): (Vec<_>, Vec<_>) = due.into_iter().partition(|cmd| {
                matches!(cmd, Deferred::Submit(orders,..) if orders.iter().any(|o|!o.is_reduce_only()))
            });
            due = allowed;
            for cmd in held.into_iter().rev() {
                pending.push_front((book.ts_event.as_u64(), cmd));
            }
        }
        for cmd in due {
            match cmd {
                Deferred::Submit(mut orders, pos, params, list) => {
                    let ids: Vec<_> = orders.iter().map(Order::client_order_id).collect();
                    let result = if list {
                        Strategy::submit_order_list(self, orders, pos, None, params)
                    } else {
                        Strategy::submit_order(self, orders.pop().unwrap(), pos, None, params)
                    };
                    if let Err(e) = result {
                        for cid in ids {
                            self.risk_gate.release(&cid);
                            self.waiters.resolve_order(
                                &cid,
                                ManualOrderAck::Denied {
                                    client_order_id: cid,
                                    reason: e.to_string(),
                                },
                            );
                        }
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
            }
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        if let Some(q) = self.replay.take() {
            for (id, commands) in q.pending {
                self.unsubscribe_book_deltas(id, None, None);
                for (_, cmd) in commands {
                    if let Deferred::Submit(orders, ..) = cmd {
                        for order in orders {
                            self.risk_gate.release(&order.client_order_id());
                        }
                    }
                }
            }
        }
        let mut pinned = std::mem::take(&mut self.paper_quote_instruments);
        pinned.extend(std::mem::take(&mut self.algo_quote_instruments));
        for instrument_id in pinned {
            self.unsubscribe_quotes(instrument_id, None, None);
        }
        Ok(())
    }
}

nautilus_strategy!(VeloManualDesk, {
    fn on_order_denied(&mut self, event: OrderDenied) {
        self.cleanup_terminal(&event.client_order_id);
        self.waiters.resolve_order(
            &event.client_order_id,
            ManualOrderAck::Denied {
                client_order_id: event.client_order_id,
                reason: event.reason.to_string(),
            },
        );
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        self.cleanup_terminal(&event.client_order_id);
        self.waiters.resolve_order(
            &event.client_order_id,
            ManualOrderAck::Rejected {
                client_order_id: event.client_order_id,
                reason: event.reason.to_string(),
            },
        );
    }

    fn on_order_accepted(&mut self, event: OrderAccepted) {
        self.risk_gate.release(&event.client_order_id);
        let report = self.build_order_report(event.client_order_id);
        self.waiters.resolve_order(
            &event.client_order_id,
            ManualOrderAck::Accepted {
                client_order_id: event.client_order_id,
                venue_order_id: event.venue_order_id,
                report,
            },
        );
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        let is_closed = DataActorNative::cache_rc(self)
            .borrow()
            .order(&event.client_order_id)
            .is_some_and(|o| o.status() == OrderStatus::Filled || o.is_closed());
        if is_closed {
            self.cleanup_terminal(&event.client_order_id);
        }
        let report = self.build_order_report(event.client_order_id);
        self.waiters.resolve_order(
            &event.client_order_id,
            ManualOrderAck::Filled {
                client_order_id: event.client_order_id,
                venue_order_id: event.venue_order_id,
                report,
            },
        );
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        let cid = event.client_order_id;
        self.cleanup_terminal(&cid);
        self.waiters
            .resolve_cancel(&cid, ManualActionAck::Confirmed);

        // A zero-fill immediate order can be canceled without an acceptance or fill event.
        let canceled_on_submission = DataActorNative::cache_rc(self)
            .borrow()
            .order(&cid)
            .is_some_and(|order| {
                order.status() == OrderStatus::Canceled
                    && order.filled_qty().is_zero()
                    && (order.time_in_force() == TimeInForce::Ioc
                        || order.order_type() == OrderType::Market)
                    && matches!(order.last_event(), OrderEventAny::Canceled(applied) if applied.event_id == event.event_id)
            });
        if canceled_on_submission && let Some(mut report) = self.build_order_report(cid) {
            report.cancel_reason = event.reason.map(|reason| reason.to_string());
            self.waiters.resolve_order(
                &cid,
                ManualOrderAck::Canceled {
                    client_order_id: cid,
                    venue_order_id: event.venue_order_id,
                    report: Some(report),
                },
            );
        }
    }

    fn on_order_expired(&mut self, event: OrderExpired) {
        self.cleanup_terminal(&event.client_order_id);
    }

    fn on_order_cancel_rejected(&mut self, event: OrderCancelRejected) {
        self.waiters.resolve_cancel(
            &event.client_order_id,
            ManualActionAck::Rejected(event.reason.to_string()),
        );
    }

    fn on_order_cancel_denied(&mut self, event: OrderCancelDenied) {
        self.waiters.resolve_cancel(
            &event.client_order_id,
            ManualActionAck::Rejected(event.reason.to_string()),
        );
    }

    fn on_order_pending_update(&mut self, event: OrderPendingUpdate) {
        if let Some(command_id) = event.causation_id {
            self.risk_gate
                .bind_amend_command_id(&event.client_order_id, command_id);
            self.waiters
                .bind_modify_command_id(&event.client_order_id, command_id);
        }
    }

    fn on_order_updated(&mut self, event: OrderUpdated) {
        match self.risk_gate.try_release_amend_overlap_for_update(&event) {
            AmendEventMatch::Matched => {
                self.waiters
                    .resolve_modify(&event.client_order_id, ManualActionAck::Confirmed);
            }
            AmendEventMatch::Mismatch => {}
            AmendEventMatch::NoReservation => {
                self.waiters.resolve_modify_for_update(&event);
            }
        }
    }

    fn on_order_modify_rejected(&mut self, event: OrderModifyRejected) {
        let ack = ManualActionAck::Rejected(event.reason.to_string());
        match self.risk_gate.try_release_amend_overlap_for_reject(
            &event.client_order_id,
            event.causation_id,
            event.venue_order_id,
        ) {
            AmendEventMatch::Matched => {
                self.waiters.resolve_modify(&event.client_order_id, ack);
            }
            AmendEventMatch::Mismatch => {}
            AmendEventMatch::NoReservation => {
                self.waiters.resolve_modify_for_reject(
                    &event.client_order_id,
                    event.causation_id,
                    ack,
                );
            }
        }
    }

    fn on_order_modify_denied(&mut self, event: OrderModifyDenied) {
        let ack = ManualActionAck::Rejected(event.reason.to_string());
        match self.risk_gate.try_release_amend_overlap_for_reject(
            &event.client_order_id,
            event.causation_id,
            event.venue_order_id,
        ) {
            AmendEventMatch::Matched => {
                self.waiters.resolve_modify(&event.client_order_id, ack);
            }
            AmendEventMatch::Mismatch => {}
            AmendEventMatch::NoReservation => {
                self.waiters.resolve_modify_for_reject(
                    &event.client_order_id,
                    event.causation_id,
                    ack,
                );
            }
        }
    }
});
