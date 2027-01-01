//! Optional order acknowledgements owned by one mailbox registration.
//! A host handle cannot keep a detached instance or its pending replies alive.
use super::{DriverContext, ExecutionNotice, MarketEvent, StrategyEventSink};
#[cfg(test)]
use crate::mailbox::{MailboxDriver, MarketMailbox};
use crate::manual_desk::{ManualActionAck, ManualDeskWaiters, ManualOrderAck};
use nautilus_common::actor::DataActorNative;
use nautilus_core::Params;
use nautilus_model::{
    enums::{OrderStatus, TimeInForce},
    events::OrderPendingUpdate,
    identifiers::{ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
};
use nautilus_trading::strategy::BatchModifyOrder;
use std::rc::{Rc, Weak};
use tokio::sync::oneshot;
use velo_engine_core::execution::{BindingIdentity, StrategyBinding};
use velo_engine_core::{bridge::VeloStrategyBridge, projections::order_to_status_report};
use velo_strategy_step::StrategyExecutionEvent;

struct AckSink {
    strategy_id: StrategyId,
    waiters: ManualDeskWaiters,
}

/// Clone this capability only for callers that request a native acknowledgement.
#[derive(Clone)]
pub struct StrategyOrderAcks {
    sink: Weak<AckSink>,
    identity: BindingIdentity,
}

struct Acknowledging<S> {
    events: S,
    sink: Rc<AckSink>,
}

impl<S: StrategyEventSink> StrategyEventSink for Acknowledging<S> {
    fn on_market(&mut self, ctx: &DriverContext<'_>, event: MarketEvent<'_>) -> anyhow::Result<()> {
        self.events.on_market(ctx, event)
    }

    fn on_execution(&mut self, ctx: &DriverContext<'_>, event: ExecutionNotice) {
        match &event {
            ExecutionNotice::Report(report) => self.sink.resolve_ack(ctx, report),
            ExecutionNotice::PendingUpdate(update) => self.sink.bind_update(update),
            ExecutionNotice::Submitted(_) | ExecutionNotice::Rejected(_) => {}
        }
        self.events.on_execution(ctx, event);
    }
}

impl StrategyOrderAcks {
    /// Wrap the selected native event stream only when the caller needs ACKs.
    /// Neither the registration nor the event sink is retained by the handle.
    #[must_use]
    pub fn bind(
        strategy_id: StrategyId,
        events: impl StrategyEventSink,
    ) -> (StrategyBinding, Self) {
        let sink = Rc::new(AckSink {
            strategy_id,
            waiters: ManualDeskWaiters::new(),
        });
        let channel = Rc::downgrade(&sink);
        let binding = StrategyBinding::from(Acknowledging { events, sink });
        let handle = Self {
            sink: channel,
            identity: binding.identity(),
        };
        (binding, handle)
    }

    fn attached(&self, bridge: &VeloStrategyBridge) -> anyhow::Result<Rc<AckSink>> {
        let sink = self
            .sink
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("Strategy acknowledgement channel detached"))?;
        anyhow::ensure!(
            sink.strategy_id == bridge.strategy_id() && bridge.belongs_to(&self.identity),
            "Acknowledgement channel belongs to another strategy"
        );
        Ok(sink)
    }

    pub fn submit_strategy_order(
        &self,
        bridge: &mut VeloStrategyBridge,
        order: OrderAny,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<oneshot::Receiver<ManualOrderAck>> {
        let sink = self.attached(bridge)?;
        let cid = order.client_order_id();
        let rx = sink.waiters.register_order(cid);
        if let Err(err) = bridge.submit_strategy_order_ff(order, position_id, client_id, params) {
            sink.deny_submission(cid, &err);
            return Err(err);
        }
        Ok(rx)
    }

    pub fn submit_strategy_order_list(
        &self,
        bridge: &mut VeloStrategyBridge,
        orders: Vec<OrderAny>,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<Vec<(ClientOrderId, oneshot::Receiver<ManualOrderAck>)>> {
        let sink = self.attached(bridge)?;
        let receivers: Vec<_> = orders
            .iter()
            .map(Order::client_order_id)
            .map(|cid| (cid, sink.waiters.register_order(cid)))
            .collect();
        if let Err(err) =
            bridge.submit_strategy_order_list_ff(orders, position_id, client_id, params)
        {
            for (cid, _) in &receivers {
                sink.deny_submission(*cid, &err);
            }
            return Err(err);
        }
        Ok(receivers)
    }

    pub fn cancel_strategy_order(
        &self,
        bridge: &mut VeloStrategyBridge,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let sink = self.attached(bridge)?;
        let rx = sink.waiters.register_cancel(client_order_id);
        if let Err(err) = bridge.cancel_strategy_order_ff(instrument_id, client_order_id, client_id)
        {
            sink.waiters
                .resolve_cancel(&client_order_id, ManualActionAck::Rejected(err.to_string()));
            return Err(err);
        }
        Ok(rx)
    }

    pub fn modify_strategy_order(
        &self,
        bridge: &mut VeloStrategyBridge,
        instrument_id: InstrumentId,
        update: BatchModifyOrder,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let sink = self.attached(bridge)?;
        let cid = update.0;
        let rx = sink.waiters.try_register_modify(cid)?;
        if let Err(err) = bridge.modify_strategy_order_ff(instrument_id, update, client_id, None) {
            sink.waiters.cancel_modify(&cid);
            return Err(err);
        }
        Ok(rx)
    }
}

impl AckSink {
    fn deny_submission(&self, client_order_id: ClientOrderId, err: &anyhow::Error) {
        self.waiters.resolve_order(
            &client_order_id,
            ManualOrderAck::Denied {
                client_order_id,
                reason: err.to_string(),
            },
        );
    }

    fn bind_update(&self, event: &OrderPendingUpdate) {
        if let Some(id) = event.causation_id {
            self.waiters
                .bind_modify_command_id(&event.client_order_id, id);
        }
    }

    fn cleanup_terminal(&self, cid: &ClientOrderId) {
        self.waiters.resolve_modify(
            cid,
            ManualActionAck::Rejected(
                "Order reached terminal state while modify was pending".to_owned(),
            ),
        );
    }

    fn resolve_ack(&self, ctx: &DriverContext<'_>, event: &StrategyExecutionEvent) {
        use StrategyExecutionEvent as Event;
        let waiters = &self.waiters;
        match event {
            Event::OrderDenied(e) => {
                self.cleanup_terminal(&e.client_order_id);
                waiters.resolve_order(
                    &e.client_order_id,
                    ManualOrderAck::Denied {
                        client_order_id: e.client_order_id,
                        reason: e.reason.to_string(),
                    },
                );
            }
            Event::OrderRejected(e) => {
                self.cleanup_terminal(&e.client_order_id);
                waiters.resolve_order(
                    &e.client_order_id,
                    ManualOrderAck::Rejected {
                        client_order_id: e.client_order_id,
                        reason: e.reason.to_string(),
                    },
                );
            }
            Event::OrderAccepted(e) => {
                let state = AckState::read(ctx, &e.client_order_id);
                // IOC/FOK callers need the final execution result.
                if !state.immediate {
                    waiters.resolve_order(
                        &e.client_order_id,
                        ManualOrderAck::Accepted {
                            client_order_id: e.client_order_id,
                            venue_order_id: e.venue_order_id,
                            report: state.report,
                        },
                    );
                }
            }
            Event::OrderFilled(e) => {
                let state = AckState::read(ctx, &e.client_order_id);
                if state.closed {
                    self.cleanup_terminal(&e.client_order_id);
                }
                if state.filled {
                    waiters.resolve_order(
                        &e.client_order_id,
                        ManualOrderAck::Filled {
                            client_order_id: e.client_order_id,
                            venue_order_id: e.venue_order_id,
                            report: state.report,
                        },
                    );
                } else if !state.immediate {
                    waiters.resolve_order(
                        &e.client_order_id,
                        ManualOrderAck::Accepted {
                            client_order_id: e.client_order_id,
                            venue_order_id: e.venue_order_id,
                            report: state.report,
                        },
                    );
                }
            }
            Event::OrderCanceled(e) => {
                self.cleanup_terminal(&e.client_order_id);
                waiters.resolve_order(
                    &e.client_order_id,
                    ManualOrderAck::Canceled {
                        client_order_id: e.client_order_id,
                        venue_order_id: e.venue_order_id,
                        report: AckState::read(ctx, &e.client_order_id).report,
                    },
                );
                waiters.resolve_cancel(&e.client_order_id, ManualActionAck::Confirmed);
            }
            Event::OrderExpired(e) => {
                self.cleanup_terminal(&e.client_order_id);
                waiters.resolve_order(
                    &e.client_order_id,
                    ManualOrderAck::Canceled {
                        client_order_id: e.client_order_id,
                        venue_order_id: e.venue_order_id,
                        report: AckState::read(ctx, &e.client_order_id).report,
                    },
                );
            }
            Event::OrderCancelRejected(e) => waiters.resolve_cancel(
                &e.client_order_id,
                ManualActionAck::Rejected(e.reason.to_string()),
            ),
            Event::OrderCancelDenied(e) => waiters.resolve_cancel(
                &e.client_order_id,
                ManualActionAck::Rejected(e.reason.to_string()),
            ),
            Event::OrderUpdated(e) => waiters.resolve_modify_for_update(e),
            Event::OrderModifyRejected(e) => waiters.resolve_modify_for_reject(
                &e.client_order_id,
                e.causation_id,
                ManualActionAck::Rejected(e.reason.to_string()),
            ),
            Event::OrderModifyDenied(e) => waiters.resolve_modify_for_reject(
                &e.client_order_id,
                e.causation_id,
                ManualActionAck::Rejected(e.reason.to_string()),
            ),
            Event::OrderTriggered(_)
            | Event::PositionOpened(_)
            | Event::PositionChanged(_)
            | Event::PositionClosed(_) => {}
        }
    }
}

/// Read the order status and its report under one borrow of the native cache.
/// No cache reference survives delivery of the acknowledgement.
#[derive(Default)]
struct AckState {
    immediate: bool,
    filled: bool,
    closed: bool,
    report: Option<OrderStatusReport>,
}

impl AckState {
    fn read(ctx: &DriverContext<'_>, cid: &ClientOrderId) -> Self {
        let cache = ctx.core.cache_rc();
        let cache = cache.borrow();
        let Some(order) = cache.order(cid) else {
            return Self::default();
        };
        let filled = order.status() == OrderStatus::Filled;
        Self {
            immediate: matches!(order.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok),
            filled,
            closed: filled || order.is_closed(),
            report: order
                .account_id()
                .map(|account| order_to_status_report(&order, account)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot::error::TryRecvError;
    use velo_engine_core::{
        bridge::{BridgeSubscriptions, BridgeTelemetry},
        risk_guard::VeloRiskGuard,
    };

    #[test]
    fn keeping_ack_handles_does_not_keep_an_old_registration_alive() {
        let sid = StrategyId::from("VELO-ACK-1");
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let cid = ClientOrderId::from("ACK-1");
        let mailbox = MarketMailbox::new(vec![id]);
        let (driver, acks) = StrategyOrderAcks::bind(sid, MailboxDriver::new(mailbox.clone()));
        let mut pending = acks.sink.upgrade().unwrap().waiters.register_order(cid);
        assert!(matches!(pending.try_recv(), Err(TryRecvError::Empty)));
        let retained = acks.clone();
        drop(driver);
        let (_replacement, current) = StrategyOrderAcks::bind(sid, MailboxDriver::new(mailbox));
        assert!(matches!(pending.try_recv(), Err(TryRecvError::Closed)));
        assert!(acks.sink.upgrade().is_none());
        assert!(retained.sink.upgrade().is_none());
        assert!(current.sink.upgrade().is_some());
    }

    #[test]
    fn simultaneous_registrations_with_the_same_strategy_id_cannot_share_acks() {
        let sid = StrategyId::from("VELO-ACK-1");
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mailbox = MarketMailbox::new(vec![id]);
        let mount = || {
            let (binding, handle) =
                StrategyOrderAcks::bind(sid, MailboxDriver::new(mailbox.clone()));
            let plan =
                BridgeSubscriptions::single(id, true, false, false, vec![]).with_quote_depth();
            let bridge = VeloStrategyBridge::new(
                sid,
                plan,
                binding,
                VeloRiskGuard::in_memory(),
                BridgeTelemetry::default(),
            );
            (bridge, handle)
        };
        let (first, old) = mount();
        let (second, current) = mount();
        assert!(old.attached(&first).is_ok());
        assert!(current.attached(&second).is_ok());
        assert!(old.attached(&second).is_err());
        assert!(current.attached(&first).is_err());
    }
}
