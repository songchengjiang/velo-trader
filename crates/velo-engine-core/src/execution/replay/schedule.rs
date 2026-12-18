//! Decision-time risk reservation and release at an eligible market event.
//! No native order is submitted here. The bridge checks the lease and halt
//! epoch again for every released command at the native send boundary.
use super::*;
use crate::risk_guard::{OrderBookFreshness, ProposedRiskOrder, extract_opening_price_checks};
use nautilus_core::Params;
use nautilus_model::{
    enums::BookType,
    orders::{Order, OrderAny},
};
use nautilus_trading::strategy::BatchModifyOrder;
use velo_command::protocol::CommandError;

pub(super) struct ScheduledCommand {
    pub instrument_id: InstrumentId,
    pub eligible_ts_ns: u64,
    pub halt_epoch: u64,
    pub command: BufferedStrategyCommand,
}

fn unleased(command: &BufferedStrategyCommand) -> &BufferedStrategyCommand {
    match command {
        BufferedStrategyCommand::Leased { command, .. } => command,
        other => other,
    }
}

fn is_submit(command: &BufferedStrategyCommand) -> bool {
    matches!(
        unleased(command),
        BufferedStrategyCommand::SubmitOrder { .. }
            | BufferedStrategyCommand::SubmitOrderList { .. }
    )
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DispatchDelays {
    submit_ns: u64,
    other_ns: u64,
}
impl DispatchDelays {
    pub fn new(submit_ms: u64, other_ms: u64) -> Self {
        Self {
            submit_ns: submit_ms.saturating_mul(1_000_000),
            other_ns: other_ms.saturating_mul(1_000_000),
        }
    }
    pub(crate) fn eligible(self, now: u64, submit: bool) -> u64 {
        eligible_at(
            now,
            if submit {
                self.submit_ns
            } else {
                self.other_ns
            },
        )
    }
}

/// Strictly later than decision time even at zero latency.
pub(crate) fn eligible_at(decision_ns: u64, latency_ns: u64) -> u64 {
    decision_ns.saturating_add(latency_ns.max(1))
}

/// The first L2 frame can precede its paired quote. Rebuild only a complete
/// snapshot, never infer top of book from a partial update or a later tick.
fn startup_quote(cache: &Cache, frame: &OrderBookDeltas) -> Option<QuoteTick> {
    let id = frame.instrument_id;
    let mut initial;
    let book = if frame.deltas.first()?.action == nautilus_model::enums::BookAction::Clear {
        initial = nautilus_model::orderbook::OrderBook::new(id, BookType::L2_MBP);
        initial.apply_deltas(frame).ok()?;
        &initial
    } else {
        let cached = cache.order_book(&id)?;
        if cached.ts_last != frame.ts_event || cached.sequence != frame.sequence {
            return None;
        }
        cached
    };
    QuoteTick::new_checked(
        id,
        book.best_bid_price()?,
        book.best_ask_price()?,
        book.best_bid_size()?,
        book.best_ask_size()?,
        frame.ts_event,
        frame.ts_init,
    )
    .ok()
}

impl ReplayDriver {
    pub(super) fn drain_startup(&mut self, ctx: &DriverContext<'_>) {
        if self.faulted {
            return;
        }
        let Some(decision) = self.startup_decision.take() else {
            return;
        };
        let commands = self.handler.take_startup_commands();
        // A warmed or dynamically attached strategy can already have a visible
        // quote. Only cold starts wait for the first book of the target symbol.
        if commands.is_empty() {
            return;
        }
        let cache_rc = ctx.core.cache_rc();
        let mut ready = Vec::new();
        for cmd in commands {
            let id = match unleased(&cmd) {
                // A strategy-wide cancellation needs no price from the primary.
                BufferedStrategyCommand::CancelAllOwnedOrders => {
                    ready.push(cmd);
                    continue;
                }
                BufferedStrategyCommand::SubmitOrder { order, .. } => order.instrument_id(),
                BufferedStrategyCommand::SubmitOrderList { orders, .. } => orders
                    .first()
                    .map_or(ctx.plan.strategy.instrument_id, Order::instrument_id),
                BufferedStrategyCommand::ModifyOrder { instrument_id, .. }
                | BufferedStrategyCommand::BatchModify { instrument_id, .. }
                | BufferedStrategyCommand::CancelOrder { instrument_id, .. }
                | BufferedStrategyCommand::CancelAllOrders { instrument_id } => *instrument_id,
                _ => ctx.plan.strategy.instrument_id,
            };
            let cache = cache_rc.borrow();
            let ready_price = match self.single_price(id) {
                Some(inputs) => inputs
                    .reference_price(&cache, id)
                    .is_some_and(|(_, ts)| ts <= decision.as_u64()),
                None => cache.quote(&id).is_some(),
            };
            if ready_price {
                ready.push(cmd);
                continue;
            }
            self.startup_orders
                .entry(id)
                .or_insert_with(|| (decision.as_u64(), Vec::new()))
                .1
                .push(cmd);
        }
        if !ready.is_empty() {
            self.reserve(
                ctx,
                decision.as_u64(),
                BacktestStepOutput {
                    commands: ready,
                    faulted: None,
                },
            );
        }
    }

    fn admit_startup_orders(
        &mut self,
        ctx: &DriverContext<'_>,
        id: InstrumentId,
        now_ns: u64,
        deltas: Option<&OrderBookDeltas>,
    ) {
        let Some((decision, commands)) = self.startup_orders.remove(&id) else {
            return;
        };
        self.reserve_at(
            ctx,
            decision,
            BacktestStepOutput {
                commands,
                faulted: None,
            },
            Some((now_ns, deltas)),
        );
    }

    pub(super) fn due(
        &mut self,
        ctx: &DriverContext<'_>,
        id: InstrumentId,
        current_ts_ns: u64,
        execution_ts_ns: u64,
        deltas: Option<&OrderBookDeltas>,
    ) -> Vec<ReadyCommand> {
        self.drain_startup(ctx);
        if self.faulted || self.handler.is_paused() {
            return Vec::new();
        }
        self.admit_startup_orders(ctx, id, current_ts_ns, deltas);
        let mut due = Vec::new();
        let next_frame_buffer = &mut self.next_frame_buffer;
        // Use the price's event time for eligibility and the visibility
        // clock for dispatch checks. A late close cannot fill a newer order.
        let mut i = 0;
        while next_frame_buffer
            .get(i)
            .is_some_and(|f| f.eligible_ts_ns <= execution_ts_ns)
        {
            if next_frame_buffer[i].instrument_id == id {
                let pending = next_frame_buffer.remove(i).expect("checked index");
                due.push(ReadyCommand {
                    visible_ns: current_ts_ns,
                    halt_epoch: pending.halt_epoch,
                    command: pending.command,
                });
            } else {
                i += 1;
            }
        }
        ctx.telemetry
            .pending_unsubmitted_commands
            .store(next_frame_buffer.len() as u64, Ordering::Relaxed);

        due
    }

    pub(super) fn reserve(
        &mut self,
        ctx: &DriverContext<'_>,
        frame_ts_ns: u64,
        output: BacktestStepOutput,
    ) {
        self.reserve_at(ctx, frame_ts_ns, output, None);
    }

    fn reserve_at(
        &mut self,
        ctx: &DriverContext<'_>,
        frame_ts_ns: u64,
        output: BacktestStepOutput,
        startup_visible: Option<(u64, Option<&OrderBookDeltas>)>,
    ) {
        if let Some(err) = output.faulted {
            *ctx.telemetry.fault.lock().unwrap() = Some(err);
            self.faulted = true;
            self.frames.clear();
            self.pending_exec_events.clear();
            self.pending_command_rejections.clear();
            self.release_pending(ctx.risk_gate);
            ctx.telemetry
                .pending_unsubmitted_commands
                .store(0, Ordering::Relaxed);
            return;
        }
        if self.faulted {
            return;
        }
        let delays = self.delays;
        for cmd in output.commands {
            let inner = unleased(&cmd);
            let eligible_ts_ns = delays.eligible(frame_ts_ns, is_submit(&cmd));
            let admit = |orders: &[OrderAny],
                         params: Option<&Params>,
                         risk: &[ProposedRiskOrder]| {
                let cache_rc = ctx.core.cache_rc();
                let cache = cache_rc.borrow();
                let id = orders
                    .first()
                    .ok_or_else(|| CommandError::new("invalid_argument", "Empty order batch"))?
                    .instrument_id();
                let inst = cache.instrument(&id).ok_or_else(|| {
                    CommandError::new("instrument_required", "Unregistered instrument")
                })?;
                ctx.risk_gate
                    .strategy_exit_position(&cache, ctx.strategy_id, id, None, orders)?;
                let book = self.price_guard(&cache, id, frame_ts_ns, startup_visible);
                let checks = extract_opening_price_checks(orders, params, inst, book.quote);
                ctx.risk_gate
                    .admit_with_price_guard(risk, &checks, Some(&book), orders.len())
            };
            let amend = |id: InstrumentId, updates: &[BatchModifyOrder]| {
                let cache_rc = ctx.core.cache_rc();
                let cache = cache_rc.borrow();
                let book = self.price_guard(&cache, id, frame_ts_ns, startup_visible);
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
                ctx.risk_gate.check_strategy_amendments(
                    &cache,
                    ctx.strategy_id,
                    id,
                    None,
                    &legs,
                )?;
                ctx.risk_gate.admit_batch_amend(&legs, Some(&book))
            };
            let (risk_check, cmd_inst, cmd_cids) = match inner {
                BufferedStrategyCommand::SubmitOrder {
                    order,
                    params,
                    risk,
                    ..
                } => (
                    admit(std::slice::from_ref(order), params.as_ref(), risk),
                    order.instrument_id(),
                    vec![order.client_order_id()],
                ),
                BufferedStrategyCommand::SubmitOrderList {
                    orders,
                    params,
                    risk,
                    ..
                } => (
                    admit(orders, params.as_ref(), risk),
                    orders
                        .first()
                        .map_or(ctx.plan.strategy.instrument_id, Order::instrument_id),
                    orders.iter().map(Order::client_order_id).collect(),
                ),
                BufferedStrategyCommand::ModifyOrder {
                    instrument_id,
                    client_order_id,
                    price,
                    quantity,
                    ..
                } => (
                    amend(
                        *instrument_id,
                        &[(*client_order_id, *quantity, *price, None)],
                    ),
                    *instrument_id,
                    vec![*client_order_id],
                ),
                BufferedStrategyCommand::BatchModify {
                    instrument_id,
                    updates,
                } => (
                    amend(*instrument_id, updates),
                    *instrument_id,
                    updates.iter().map(|u| u.0).collect(),
                ),
                BufferedStrategyCommand::CancelOrder {
                    instrument_id,
                    client_order_id,
                    ..
                } => (
                    ctx.risk_gate.admit_cancel(1),
                    *instrument_id,
                    vec![*client_order_id],
                ),
                BufferedStrategyCommand::CancelAllOrders { instrument_id } => {
                    (ctx.risk_gate.admit_cancel(1), *instrument_id, Vec::new())
                }
                BufferedStrategyCommand::CancelAllOwnedOrders => (
                    ctx.risk_gate.admit_cancel(1),
                    ctx.plan.strategy.instrument_id,
                    Vec::new(),
                ),
                _ => (Ok(()), ctx.plan.strategy.instrument_id, Vec::new()),
            };
            if let Err(err) = risk_check {
                eprintln!(
                    "replay driver: strategy {} command denied by VeloRiskGuard: {}",
                    ctx.strategy_id, err.message
                );
                self.on_rejection(CommandRejection {
                    instrument_id: cmd_inst,
                    client_order_ids: cmd_cids,
                    error: err,
                });
                continue;
            }

            let halt_epoch = ctx.risk_gate.dispatch_epoch();
            if matches!(inner, BufferedStrategyCommand::CancelAllOwnedOrders) {
                // One admission, one release per affected market. A quiet binding
                // with no orders must neither delay nor leave a pending cancel.
                let cache = ctx.core.cache_rc();
                let cache = cache.borrow();
                let owner = Some(&ctx.strategy_id);
                for id in ctx.plan.strategy.all_instruments() {
                    let queued = self.next_frame_buffer.iter().any(|c| {
                        c.instrument_id == id
                            && c.eligible_ts_ns <= eligible_ts_ns
                            && is_submit(&c.command)
                    });
                    if !queued
                        && !cache.has_orders_open(None, Some(&id), owner, None, None)
                        && !cache.has_orders_inflight(None, Some(&id), owner, None, None)
                        && !cache.has_orders_active_local(None, Some(&id), owner, None, None)
                    {
                        continue;
                    }
                    let cancel = BufferedStrategyCommand::CancelAllOrders { instrument_id: id };
                    let command = match &cmd {
                        BufferedStrategyCommand::Leased { lease, .. } => {
                            BufferedStrategyCommand::Leased {
                                lease: lease.clone(),
                                command: Box::new(cancel),
                            }
                        }
                        _ => cancel,
                    };
                    self.schedule(id, eligible_ts_ns, halt_epoch, command);
                }
            } else {
                self.schedule(cmd_inst, eligible_ts_ns, halt_epoch, cmd);
            }
            ctx.telemetry
                .pending_unsubmitted_commands
                .store(self.next_frame_buffer.len() as u64, Ordering::Relaxed);
        }
    }

    fn schedule(
        &mut self,
        instrument_id: InstrumentId,
        eligible_ts_ns: u64,
        halt_epoch: u64,
        command: BufferedStrategyCommand,
    ) {
        let index = self
            .next_frame_buffer
            .partition_point(|c| c.eligible_ts_ns <= eligible_ts_ns);
        self.next_frame_buffer.insert(
            index,
            ScheduledCommand {
                instrument_id,
                eligible_ts_ns,
                halt_epoch,
                command,
            },
        );
    }

    fn price_guard(
        &self,
        cache: &Cache,
        id: InstrumentId,
        decision: u64,
        startup: Option<(u64, Option<&OrderBookDeltas>)>,
    ) -> OrderBookFreshness {
        let now = startup.map_or(decision, |(ts, _)| ts);
        if let Some(inputs) = self.single_price(id) {
            return inputs.risk_reference(cache, id, now);
        }
        let quote = match startup {
            Some((_, Some(frame))) => startup_quote(cache, frame),
            _ => cache.quote(&id).copied(),
        };
        OrderBookFreshness::healthy(quote, now)
    }

    pub(super) fn release_pending(&mut self, risk: &VeloRiskGuard) {
        self.startup_orders.clear();
        for scheduled in self.next_frame_buffer.drain(..) {
            let inner = match scheduled.command {
                BufferedStrategyCommand::Leased { command, .. } => *command,
                other => other,
            };
            match inner {
                BufferedStrategyCommand::SubmitOrder { order, .. } => {
                    risk.release(&order.client_order_id())
                }
                BufferedStrategyCommand::SubmitOrderList { orders, .. } => {
                    for o in orders {
                        risk.release(&o.client_order_id());
                    }
                }
                BufferedStrategyCommand::ModifyOrder {
                    client_order_id, ..
                } => risk.withdraw_queued_amend(&client_order_id),
                BufferedStrategyCommand::BatchModify { updates, .. } => {
                    for u in updates {
                        risk.withdraw_queued_amend(&u.0);
                    }
                }
                _ => {}
            }
        }
    }
}
