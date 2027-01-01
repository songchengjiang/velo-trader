//! Permanent manual trading strategy (`VELO-MANUAL-001`) hosted inside Live and Paper nodes.

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet, VecDeque},
    fmt,
    rc::Rc,
};

use nautilus_common::actor::{DataActor, DataActorNative};
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    data::{MarkPriceUpdate, OrderBookDeltas, QuoteTick},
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

use velo_engine_core::{projections::order_to_status_report, risk_guard::VeloRiskGuard};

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

/// The actual values live in the data engine's cache.
pub enum ManualMarketUpdate {
    Quote(UnixNanos),
    Book(UnixNanos),
    Mark(UnixNanos),
}

struct ManualStream {
    depth: bool,
    updated: Box<dyn Fn(ManualMarketUpdate)>,
}

/// Permanent Nautilus [`Strategy`] handling manual CLI trading commands.
pub struct VeloManualDesk {
    core: StrategyCore,
    waiters: ManualDeskWaiters,
    risk_gate: VeloRiskGuard,
    paper_quote_instruments: HashSet<InstrumentId>,
    manual_streams: HashMap<InstrumentId, ManualStream>,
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
    pub fn new(waiters: ManualDeskWaiters, risk_gate: VeloRiskGuard) -> Self {
        let config = StrategyConfig {
            strategy_id: Some(StrategyId::from(MANUAL_DESK_STRATEGY_ID)),
            order_id_tag: None,
            ..StrategyConfig::default()
        };
        Self {
            core: StrategyCore::new(config),
            waiters,
            risk_gate,
            paper_quote_instruments: HashSet::new(),
            manual_streams: HashMap::new(),
        }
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

    pub fn pin_paper_quotes(&mut self, instrument_id: InstrumentId) {
        if self.paper_quote_instruments.insert(instrument_id)
            && !self.manual_streams.contains_key(&instrument_id)
        {
            self.subscribe_quotes(instrument_id, None, None);
        }
    }

    pub fn start_manual_stream(
        &mut self,
        id: InstrumentId,
        depth: bool,
        updated: impl Fn(ManualMarketUpdate) + 'static,
    ) {
        self.manual_streams.insert(
            id,
            ManualStream {
                depth,
                updated: Box::new(updated),
            },
        );
        if !self.paper_quote_instruments.contains(&id) {
            self.subscribe_quotes(id, None, None);
        }
        self.subscribe_mark_prices(id, None, None);
        if depth {
            self.subscribe_book_deltas(id, BookType::L2_MBP, None, None, true, None);
        }
    }

    pub fn stop_manual_stream(&mut self, id: InstrumentId) {
        let Some(stream) = self.manual_streams.remove(&id) else {
            return;
        };
        if !self.paper_quote_instruments.contains(&id) {
            self.unsubscribe_quotes(id, None, None);
        }
        self.unsubscribe_mark_prices(id, None, None);
        if stream.depth {
            self.unsubscribe_book_deltas(id, None, None);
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
        Strategy::cancel_order(self, cid, client_id, None)?;
        Ok(rx)
    }

    pub fn cancel_all_manual_orders(
        &mut self,
        instrument_id: InstrumentId,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<()> {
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
        Some(order_to_status_report(&order, order.account_id()?))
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
    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if let Some(stream) = self.manual_streams.get(&quote.instrument_id) {
            (stream.updated)(ManualMarketUpdate::Quote(quote.ts_init));
        }
        Ok(())
    }

    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        if let Some(stream) = self.manual_streams.get(&deltas.instrument_id) {
            (stream.updated)(ManualMarketUpdate::Book(deltas.ts_init));
        }
        Ok(())
    }

    fn on_mark_price(&mut self, mark: &MarkPriceUpdate) -> anyhow::Result<()> {
        if let Some(stream) = self.manual_streams.get(&mark.instrument_id) {
            (stream.updated)(ManualMarketUpdate::Mark(mark.ts_init));
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        for id in self.manual_streams.keys().copied().collect::<Vec<_>>() {
            self.stop_manual_stream(id);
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
            self.risk_gate
                .on_cached_fill(&DataActorNative::cache_rc(self).borrow(), e);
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
