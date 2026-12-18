//! Native order dispatch. Every command is checked at the send boundary.
use super::VeloStrategyBridge;
use crate::execution::{BufferedStrategyCommand, CommandRejection, ExecutionNotice, ReadyCommand};
use crate::order_planner::OrderPlanner;
use nautilus_common::actor::DataActorNative;
use nautilus_core::Params;
use nautilus_model::{
    events::OrderEventAny,
    identifiers::{ClientId, ClientOrderId, InstrumentId, PositionId},
    orders::{Order, OrderAny},
};
use nautilus_trading::strategy::{BatchModifyOrder, Strategy};
use velo_command::protocol::CommandError;

impl VeloStrategyBridge {
    fn owns_order(&self, id: InstrumentId, cid: ClientOrderId) -> bool {
        // Resolve ownership again at dispatch. The decision may have waited
        // behind a simulated delay or a live strategy callback.
        self.plan.inputs(id).is_some()
            && OrderPlanner::strategy_order(
                &DataActorNative::cache_rc(self).borrow(),
                self.strategy_id,
                id,
                cid,
            )
            .is_ok()
    }

    pub fn submit_strategy_order_ff(
        &mut self,
        order: OrderAny,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<()> {
        let cid = order.client_order_id();
        let tracked = self.telemetry.metrics.begin(cid);
        if let Err(err) = Strategy::submit_order(self, order, position_id, client_id, params) {
            if tracked {
                self.telemetry.metrics.finish(&cid, false);
            }
            self.risk_gate.release(&cid);
            return Err(err);
        }
        Ok(())
    }

    pub fn submit_strategy_order_list_ff(
        &mut self,
        orders: Vec<OrderAny>,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<()> {
        let cids: Vec<_> = orders
            .iter()
            .map(|o| {
                let cid = o.client_order_id();
                (cid, self.telemetry.metrics.begin(cid))
            })
            .collect();
        if let Err(err) = Strategy::submit_order_list(self, orders, position_id, client_id, params)
        {
            for (cid, tracked) in cids {
                if tracked {
                    self.telemetry.metrics.finish(&cid, false);
                }
                self.risk_gate.release(&cid);
            }
            return Err(err);
        }
        Ok(())
    }

    pub fn cancel_strategy_order_ff(
        &mut self,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.owns_order(instrument_id, client_order_id),
            "Order outside the strategy binding"
        );
        Strategy::cancel_order(self, client_order_id, client_id, None)
    }

    pub fn cancel_strategy_orders_ff(
        &mut self,
        instrument_id: InstrumentId,
        client_order_ids: Vec<ClientOrderId>,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<()> {
        if client_order_ids.is_empty() {
            return Ok(());
        }
        for &cid in &client_order_ids {
            anyhow::ensure!(
                self.owns_order(instrument_id, cid),
                "Order outside the strategy binding"
            );
        }
        Strategy::cancel_orders(self, client_order_ids, client_id, None)
    }

    pub fn modify_strategy_order_ff(
        &mut self,
        instrument_id: InstrumentId,
        update: BatchModifyOrder,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<()> {
        let (client_order_id, quantity, price, trigger_price) = update;
        anyhow::ensure!(
            self.owns_order(instrument_id, client_order_id),
            "Order outside the strategy binding"
        );
        Strategy::modify_order(
            self,
            client_order_id,
            quantity,
            price,
            trigger_price,
            client_id,
            params,
        )
    }

    pub fn modify_strategy_orders_ff(
        &mut self,
        instrument_id: InstrumentId,
        updates: Vec<BatchModifyOrder>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        for &(cid, ..) in &updates {
            anyhow::ensure!(
                self.owns_order(instrument_id, cid),
                "Order outside the strategy binding"
            );
        }
        Strategy::modify_orders(self, updates, client_id, params)
    }

    pub fn cancel_all_strategy_orders(
        &mut self,
        instrument_id: InstrumentId,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.plan.inputs(instrument_id).is_some(),
            "Instrument outside the strategy binding"
        );
        Strategy::cancel_all_orders(self, instrument_id, None, client_id, true, None)
    }

    pub fn cancel_all_owned_strategy_orders(
        &mut self,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<()> {
        for inst in self.plan.strategy.all_instruments() {
            Strategy::cancel_all_orders(self, inst, None, client_id, true, None)?;
        }
        Ok(())
    }

    fn dispatch_action(
        &mut self,
        id: InstrumentId,
        cid: ClientOrderId,
        pending_event: fn(&OrderEventAny) -> bool,
        dispatch: impl FnOnce(&mut Self) -> Result<(), CommandError>,
    ) -> Result<(), CommandError> {
        if !self.owns_order(id, cid) {
            return Err(CommandError::new(
                "order_not_owned",
                "Order outside the strategy binding",
            ));
        }
        let cache = DataActorNative::cache_rc(self);
        let event_index = {
            let c = cache.borrow();
            let order = c
                .order(&cid)
                .filter(|o| !o.is_closed() && !o.is_pending_cancel())
                .ok_or_else(|| {
                    CommandError::new("order_not_open", "Order is closed or pending cancel")
                })?;
            (!order.is_active_local()).then(|| order.event_count())
        };
        dispatch(self)?;
        if let Some(index) = event_index
            && !cache
                .borrow()
                .order(&cid)
                .is_some_and(|o| o.events().get(index).is_some_and(|ev| pending_event(ev)))
        {
            return Err(CommandError::new(
                "order_not_open",
                "Order transition did not dispatch",
            ));
        }
        Ok(())
    }

    fn reject_command(
        &mut self,
        instrument_id: InstrumentId,
        client_order_ids: Vec<ClientOrderId>,
        error: CommandError,
    ) {
        self.notify_execution(ExecutionNotice::Rejected(CommandRejection {
            instrument_id,
            client_order_ids,
            error,
        }));
    }

    pub(super) fn dispatch_command(&mut self, scheduled: ReadyCommand) {
        let current_ts_ns = scheduled.visible_ns;
        let epoch = scheduled.halt_epoch;
        let (lease, cmd) = match scheduled.command {
            BufferedStrategyCommand::Leased { lease, command } => (Some(lease), *command),
            other => (None, other),
        };
        let blocked = match &cmd {
            BufferedStrategyCommand::SubmitOrder { order, .. } => {
                !order.is_reduce_only()
                    && !self.risk_gate.can_dispatch(&order.client_order_id(), epoch)
            }
            BufferedStrategyCommand::SubmitOrderList { orders, .. } => orders.iter().any(|o| {
                !o.is_reduce_only() && !self.risk_gate.can_dispatch(&o.client_order_id(), epoch)
            }),
            BufferedStrategyCommand::ModifyOrder {
                client_order_id, ..
            } => !self.risk_gate.can_dispatch(client_order_id, epoch),
            BufferedStrategyCommand::BatchModify { updates, .. } => updates
                .iter()
                .any(|u| !self.risk_gate.can_dispatch(&u.0, epoch)),
            _ => false,
        };
        if blocked || lease.is_some_and(|l| !l.valid(current_ts_ns)) {
            let (inst, cids) = match &cmd {
                BufferedStrategyCommand::SubmitOrder { order, .. } => {
                    (order.instrument_id(), vec![order.client_order_id()])
                }
                BufferedStrategyCommand::SubmitOrderList { orders, .. } => (
                    orders
                        .first()
                        .map_or(self.plan.strategy.instrument_id, Order::instrument_id),
                    orders.iter().map(Order::client_order_id).collect(),
                ),
                BufferedStrategyCommand::ModifyOrder {
                    client_order_id, ..
                } => {
                    self.risk_gate.withdraw_queued_amend(client_order_id);
                    return;
                }
                BufferedStrategyCommand::BatchModify { updates, .. } => {
                    for u in updates {
                        self.risk_gate.withdraw_queued_amend(&u.0);
                    }
                    return;
                }
                _ => (self.plan.strategy.instrument_id, Vec::new()),
            };
            for cid in &cids {
                self.risk_gate.release(cid);
            }
            if !cids.is_empty() {
                self.reject_command(
                    inst,
                    cids,
                    if blocked {
                        CommandError::new("order_denied", "Order no longer allowed at dispatch")
                    } else {
                        CommandError::new("stale_dependency", "Input lease expired before dispatch")
                    },
                );
            }
            return;
        }
        match cmd {
            BufferedStrategyCommand::Leased { .. } => unreachable!(),
            BufferedStrategyCommand::SubmitOrder {
                order,
                position_id,
                params,
                ..
            } => {
                let (inst, cid) = (order.instrument_id(), order.client_order_id());
                if let Err(err) = Strategy::submit_order(self, order, position_id, None, params) {
                    eprintln!("velod bridge: submit_order {cid} failed: {err}");
                    self.risk_gate.release(&cid);
                    self.reject_command(
                        inst,
                        vec![cid],
                        CommandError::new("order_submit_failed", err.to_string()),
                    );
                }
            }
            BufferedStrategyCommand::SubmitOrderList {
                orders,
                position_id,
                params,
                ..
            } => {
                let inst = orders
                    .first()
                    .map_or(self.plan.strategy.instrument_id, Order::instrument_id);
                let cids: Vec<ClientOrderId> = orders.iter().map(Order::client_order_id).collect();
                if let Err(err) =
                    Strategy::submit_order_list(self, orders, position_id, None, params)
                {
                    eprintln!("velod bridge: submit_order_list failed: {err}");
                    for cid in &cids {
                        self.risk_gate.release(cid);
                    }
                    self.reject_command(
                        inst,
                        cids,
                        CommandError::new("order_submit_failed", err.to_string()),
                    );
                }
            }
            BufferedStrategyCommand::CancelOrder {
                instrument_id,
                client_order_id,
                receipt,
            } => {
                receipt.get_or_init(|| {
                    self.dispatch_action(
                        instrument_id,
                        client_order_id,
                        |e| matches!(e, OrderEventAny::PendingCancel(_)),
                        |b| {
                            Strategy::cancel_order(b, client_order_id, None, None)
                                .map_err(|e| CommandError::new("cancel_failed", e.to_string()))
                        },
                    )
                });
            }
            BufferedStrategyCommand::CancelAllOrders { instrument_id } => {
                if self.plan.inputs(instrument_id).is_some()
                    && let Err(err) = self.cancel_all_strategy_orders(instrument_id, None)
                {
                    eprintln!("velod bridge: cancel_all_orders {instrument_id} failed: {err}");
                }
            }
            BufferedStrategyCommand::CancelAllOwnedOrders => {
                if let Err(err) = self.cancel_all_owned_strategy_orders(None) {
                    eprintln!("velod bridge: cancel_all_owned_orders failed: {err}");
                }
            }
            BufferedStrategyCommand::BatchModify {
                instrument_id,
                updates,
            } => {
                let ids: Vec<_> = updates.iter().map(|u| u.0).collect();
                if let Err(err) = self.modify_strategy_orders_ff(instrument_id, updates, None, None)
                {
                    for cid in &ids {
                        self.risk_gate.withdraw_queued_amend(cid);
                    }
                    self.reject_command(
                        instrument_id,
                        ids,
                        CommandError::new("amend_failed", err.to_string()),
                    );
                }
            }
            BufferedStrategyCommand::ModifyOrder {
                instrument_id,
                client_order_id,
                receipt,
                quantity,
                price,
                trigger_price,
            } => {
                if receipt
                    .get_or_init(|| {
                        self.dispatch_action(
                            instrument_id,
                            client_order_id,
                            |e| matches!(e, OrderEventAny::PendingUpdate(_)),
                            |b| {
                                Strategy::modify_order(
                                    b,
                                    client_order_id,
                                    quantity,
                                    price,
                                    trigger_price,
                                    None,
                                    None,
                                )
                                .map_err(|e| CommandError::new("amend_failed", e.to_string()))
                            },
                        )
                    })
                    .is_err()
                {
                    self.risk_gate.withdraw_queued_amend(&client_order_id);
                }
            }
        }
    }

    pub(super) fn execute_stop_cancel_commands(&mut self, cmds: Vec<BufferedStrategyCommand>) {
        for cmd in cmds {
            let inner = match cmd {
                BufferedStrategyCommand::Leased { command, .. } => *command,
                other => other,
            };
            match inner {
                BufferedStrategyCommand::CancelOrder {
                    instrument_id,
                    client_order_id,
                    ..
                } => {
                    if self.owns_order(instrument_id, client_order_id) {
                        let _ = Strategy::cancel_order(self, client_order_id, None, None);
                    }
                }
                BufferedStrategyCommand::CancelAllOrders { instrument_id } => {
                    let _ = self.cancel_all_strategy_orders(instrument_id, None);
                }
                BufferedStrategyCommand::CancelAllOwnedOrders => {
                    let _ = self.cancel_all_owned_strategy_orders(None);
                }
                _ => {}
            }
        }
    }
}
