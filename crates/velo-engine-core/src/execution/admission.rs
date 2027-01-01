// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reserve commands before they enter a schedule. Only the native bridge can
//! dispatch them, and only with the epoch captured at admission.
use super::{BufferedStrategyCommand as Command, CommandRejection, DriverContext};
use crate::risk_guard::{
    OrderBookFreshness, ProposedRiskOrder, VeloRiskGuard, extract_opening_price_checks,
};
use nautilus_common::{actor::DataActorNative, cache::Cache};
use nautilus_core::Params;
use nautilus_model::{
    identifiers::{ClientOrderId, InstrumentId},
    orders::{Order, OrderAny},
};
use nautilus_trading::strategy::BatchModifyOrder;
use velo_command::protocol::CommandError;

impl Command {
    fn unleased(&self) -> &Self {
        match self {
            Self::Leased { command, .. } => command,
            other => other,
        }
    }

    /// A strategy-wide cancellation has no single target market.
    #[must_use]
    pub fn target_instrument(&self, primary: InstrumentId) -> Option<InstrumentId> {
        match self.unleased() {
            Self::SubmitOrder { order, .. } => Some(order.instrument_id()),
            Self::SubmitOrderList { orders, .. } => {
                Some(orders.first().map_or(primary, Order::instrument_id))
            }
            Self::ModifyOrder { instrument_id, .. }
            | Self::BatchModify { instrument_id, .. }
            | Self::CancelOrder { instrument_id, .. }
            | Self::CancelAllOrders { instrument_id } => Some(*instrument_id),
            Self::CancelAllOwnedOrders => None,
            Self::Leased { .. } => Some(primary), // Nested leases fail admission.
        }
    }

    fn client_order_ids(&self) -> Vec<ClientOrderId> {
        match self.unleased() {
            Self::SubmitOrder { order, .. } => vec![order.client_order_id()],
            Self::SubmitOrderList { orders, .. } => {
                orders.iter().map(Order::client_order_id).collect()
            }
            Self::ModifyOrder {
                client_order_id, ..
            }
            | Self::CancelOrder {
                client_order_id, ..
            } => {
                vec![*client_order_id]
            }
            Self::BatchModify { updates, .. } => updates.iter().map(|u| u.0).collect(),
            _ => Vec::new(),
        }
    }

    fn rejection(&self, primary: InstrumentId, error: CommandError) -> CommandRejection {
        CommandRejection {
            instrument_id: self.target_instrument(primary).unwrap_or(primary),
            client_order_ids: self.client_order_ids(),
            error,
        }
    }
}

impl DriverContext<'_> {
    /// The schedule supplies the price visible at decision time. Risk checks
    /// and reservation use the same native cache borrow as that price.
    pub fn admit(
        &self,
        command: Command,
        price_guard: impl Fn(&Cache, InstrumentId) -> OrderBookFreshness,
    ) -> Result<AdmittedCommand, CommandRejection> {
        let submit = |orders: &[OrderAny], params: Option<&Params>, risk: &[ProposedRiskOrder]| {
            let id = orders
                .first()
                .ok_or_else(|| CommandError::new("invalid_argument", "Empty order batch"))?
                .instrument_id();
            let cache_rc = self.core.cache_rc();
            let cache = cache_rc.borrow();
            let inst = cache.instrument(&id).ok_or_else(|| {
                CommandError::new("instrument_required", "Unregistered instrument")
            })?;
            self.risk_gate
                .strategy_exit_position(&cache, self.strategy_id, id, None, orders)?;
            let book = price_guard(&cache, id);
            let checks = extract_opening_price_checks(orders, params, inst, book.quote);
            self.risk_gate
                .admit_with_price_guard(risk, &checks, Some(&book), orders.len())
        };
        let amend = |id: InstrumentId, updates: &[BatchModifyOrder]| {
            let cache_rc = self.core.cache_rc();
            let cache = cache_rc.borrow();
            let book = price_guard(&cache, id);
            let legs: Vec<_> = updates
                .iter()
                .map(|&(cid, qty, px, _)| {
                    let filled = cache
                        .order(&cid)
                        .map(|o| o.filled_qty().as_decimal())
                        .unwrap_or_default();
                    (cid, px, qty.map(|q| q.as_decimal() - filled))
                })
                .collect();
            self.risk_gate
                .check_strategy_amendments(&cache, self.strategy_id, id, None, &legs)?;
            self.risk_gate.admit_batch_amend(&legs, Some(&book))
        };
        match command.unleased() {
            Command::SubmitOrder {
                order,
                params,
                risk,
                ..
            } => submit(std::slice::from_ref(order), params.as_ref(), risk),
            Command::SubmitOrderList {
                orders,
                params,
                risk,
                ..
            } => submit(orders, params.as_ref(), risk),
            Command::ModifyOrder {
                instrument_id,
                client_order_id,
                price,
                quantity,
                ..
            } => amend(
                *instrument_id,
                &[(*client_order_id, *quantity, *price, None)],
            ),
            Command::BatchModify {
                instrument_id,
                updates,
            } => amend(*instrument_id, updates),
            Command::CancelOrder { .. }
            | Command::CancelAllOrders { .. }
            | Command::CancelAllOwnedOrders => self.risk_gate.admit_cancel(1),
            Command::Leased { .. } => {
                Err(CommandError::new("invalid_argument", "Nested input leases"))
            }
        }
        .map_err(|error| command.rejection(self.plan.strategy.instrument_id, error))?;
        Ok(AdmittedCommand {
            command,
            halt_epoch: self.risk_gate.dispatch_epoch(),
        })
    }
}

/// A reservation held by an order schedule until delivery or shutdown.
#[must_use = "deliver or withdraw the reservation"]
pub struct AdmittedCommand {
    command: Command,
    halt_epoch: u64,
}

impl AdmittedCommand {
    #[must_use]
    pub fn is_submit(&self) -> bool {
        matches!(
            self.command.unleased(),
            Command::SubmitOrder { .. } | Command::SubmitOrderList { .. }
        )
    }

    /// Expand one admitted strategy-wide cancel into per-market releases
    /// without charging the rate limiter again or losing the original lease.
    pub fn cancel_for(&self, instrument_id: InstrumentId) -> Option<Self> {
        if !matches!(self.command.unleased(), Command::CancelAllOwnedOrders) {
            return None;
        }
        let cancel = Command::CancelAllOrders { instrument_id };
        let command = match &self.command {
            Command::Leased { lease, .. } => Command::Leased {
                lease: lease.clone(),
                command: Box::new(cancel),
            },
            _ => cancel,
        };
        Some(Self {
            command,
            halt_epoch: self.halt_epoch,
        })
    }

    #[must_use]
    pub fn ready(self, visible_ns: u64) -> ReadyCommand {
        ReadyCommand {
            visible_ns,
            admission: self,
        }
    }

    pub fn withdraw(self, risk: &VeloRiskGuard) {
        match self.command.unleased() {
            Command::SubmitOrder { order, .. } => risk.release(&order.client_order_id()),
            Command::SubmitOrderList { orders, .. } => {
                for order in orders {
                    risk.release(&order.client_order_id());
                }
            }
            Command::ModifyOrder {
                client_order_id, ..
            } => risk.withdraw_queued_amend(client_order_id),
            Command::BatchModify { updates, .. } => {
                for update in updates {
                    risk.withdraw_queued_amend(&update.0);
                }
            }
            _ => {}
        }
    }
}

/// A command released by a driver. Revalidate each command immediately before
/// dispatch, including changes caused by a preceding command in the same batch.
pub struct ReadyCommand {
    visible_ns: u64,
    admission: AdmittedCommand,
}

impl ReadyCommand {
    pub(crate) fn into_dispatch(
        self,
        risk: &VeloRiskGuard,
        primary: InstrumentId,
    ) -> Result<Option<Command>, CommandRejection> {
        let admission = self.admission;
        let epoch = admission.halt_epoch;
        let blocked = match admission.command.unleased() {
            Command::SubmitOrder { order, .. } => {
                !order.is_reduce_only() && !risk.can_dispatch(&order.client_order_id(), epoch)
            }
            Command::SubmitOrderList { orders, .. } => orders.iter().any(|order| {
                !order.is_reduce_only() && !risk.can_dispatch(&order.client_order_id(), epoch)
            }),
            Command::ModifyOrder {
                client_order_id, ..
            } => !risk.can_dispatch(client_order_id, epoch),
            Command::BatchModify { updates, .. } => {
                updates.iter().any(|u| !risk.can_dispatch(&u.0, epoch))
            }
            _ => false,
        };
        if blocked
            || matches!(&admission.command, Command::Leased { lease, .. } if !lease.valid(self.visible_ns))
        {
            // Only submissions emit a rejection on expiry. An unsent amendment
            // withdraws its queued change while preserving the underlying order.
            let rejection = admission.is_submit().then(|| {
                let error = if blocked {
                    CommandError::new("order_denied", "Order no longer allowed at dispatch")
                } else {
                    CommandError::new("stale_dependency", "Input lease expired before dispatch")
                };
                admission.command.rejection(primary, error)
            });
            admission.withdraw(risk);
            return rejection.map_or(Ok(None), Err);
        }
        Ok(Some(match admission.command {
            Command::Leased { command, .. } => *command,
            other => other,
        }))
    }
}
