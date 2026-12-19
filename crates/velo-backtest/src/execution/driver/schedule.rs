//! Decision-time risk reservation and release at an eligible market event.
//! No native order is submitted here. The bridge checks the lease and halt
//! epoch again for every released command at the native send boundary.
use super::*;
use nautilus_model::{enums::BookType, orders::Order};
use velo_engine_core::{execution::AdmittedCommand, risk_guard::OrderBookFreshness};

pub(super) type ReplayCommand = (BufferedStrategyCommand, CommandOrigin);

// Order denials decided before the first delivery by startup command position.
// A different market still waiting for a price must never delay that delivery.
pub(super) enum StartupReceipt {
    Waiting {
        id: InstrumentId,
        owned_submit: bool,
    },
    Denied(CommandRejection, Option<DenialChain>),
    Done,
}

#[derive(Clone, Copy)]
enum AdmissionTime<'a> {
    Startup,
    FirstPrice(u64, Option<&'a OrderBookDeltas>),
    Step,
}

pub(super) struct ScheduledCommand {
    batch: u64,
    instrument_id: InstrumentId,
    eligible_ts_ns: u64,
    owned_submit: bool,
    admission: AdmittedCommand,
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
    fn eligible(self, now: u64, submit: bool) -> u64 {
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
pub(super) fn eligible_at(decision_ns: u64, latency_ns: u64) -> u64 {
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

fn owned_submit(
    ctx: &DriverContext<'_>,
    cmd: &BufferedStrategyCommand,
    target: Option<InstrumentId>,
) -> bool {
    let command = match cmd {
        BufferedStrategyCommand::Leased { command, .. } => command.as_ref(),
        other => other,
    };
    // Lists are atomic. Never withdraw a leg for a different owner
    // or market, even if a custom native handler constructed the list.
    match command {
        BufferedStrategyCommand::SubmitOrder { order, .. } => {
            order.strategy_id() == ctx.strategy_id && Some(order.instrument_id()) == target
        }
        BufferedStrategyCommand::SubmitOrderList { orders, .. } => orders.iter().all(|order| {
            order.strategy_id() == ctx.strategy_id && Some(order.instrument_id()) == target
        }),
        _ => false,
    }
}

impl ReplayDriver {
    fn tagged_commands(&self, commands: Vec<BufferedStrategyCommand>) -> Vec<ReplayCommand> {
        let mut context = self.receipts.borrow_mut();
        commands
            .into_iter()
            .map(|cmd| (cmd, context.commands.pop_front().unwrap_or_default()))
            .collect()
    }

    pub(super) fn drain_startup(&mut self, ctx: &DriverContext<'_>) {
        if self.faulted {
            return;
        }
        let Some(decision) = self.startup_decision.take() else {
            return;
        };
        let commands = self.handler.take_startup_commands();
        let commands = self.tagged_commands(commands);
        self.reserve_at(ctx, decision.as_u64(), commands, AdmissionTime::Startup);
    }

    fn has_startup_price(&self, ctx: &DriverContext<'_>, id: InstrumentId, decision: u64) -> bool {
        let cache_rc = ctx.core.cache_rc();
        let cache = cache_rc.borrow();
        match self.single_price(id) {
            Some(inputs) => inputs
                .reference_price(&cache, id)
                .is_some_and(|(_, ts)| ts <= decision),
            None => cache.quote(&id).is_some(),
        }
    }

    pub(super) fn flush_startup_receipts(&mut self) {
        while let Some(receipt) = self.startup_receipts.pop_front() {
            if let StartupReceipt::Denied(rejection, chain) = receipt {
                self.on_rejection(rejection, chain);
            }
        }
    }

    pub(super) fn publish_pending(&self, ctx: &DriverContext<'_>) {
        let cold: usize = self
            .startup_orders
            .values()
            .map(|(_, orders)| orders.len())
            .sum();
        ctx.telemetry.pending_unsubmitted_commands.store(
            (self.next_frame_buffer.len() + cold) as u64,
            Ordering::Relaxed,
        );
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
            commands,
            AdmissionTime::FirstPrice(now_ns, deltas),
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
        self.flush_startup_receipts();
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
                due.push(pending.admission.ready(current_ts_ns));
            } else {
                i += 1;
            }
        }
        self.publish_pending(ctx);

        due
    }

    pub(super) fn reserve(
        &mut self,
        ctx: &DriverContext<'_>,
        frame_ts_ns: u64,
        output: BacktestStepOutput,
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
        // A fill can arrive before due() runs for this book. Withdraw
        // existing reservations before it can drain them. Keep the original
        // cancel in the ordered action list for its still unpriced prefix.
        let withdrawals = std::mem::take(&mut self.receipts.borrow_mut().withdrawals);
        if withdrawals.is_empty() && output.commands.is_empty() {
            return;
        }
        for (cancel, chain) in withdrawals {
            let target = cancel
                .command
                .target_instrument(ctx.plan.strategy().instrument_id);
            match ctx.admit(cancel.command.clone(), |cache, id| {
                self.price_guard(cache, id, frame_ts_ns, None)
            }) {
                Ok(permit) => {
                    let withdrawn = self.withdraw_submits(ctx, target, None);
                    *cancel.admitted.borrow_mut() = Some((permit, withdrawn));
                }
                Err(rejection) => self.on_rejection(rejection, chain),
            }
        }
        let commands = self.tagged_commands(output.commands);
        self.reserve_at(ctx, frame_ts_ns, commands, AdmissionTime::Step);
    }

    fn reserve_at(
        &mut self,
        ctx: &DriverContext<'_>,
        frame_ts_ns: u64,
        commands: Vec<ReplayCommand>,
        time: AdmissionTime<'_>,
    ) {
        if commands.is_empty() {
            self.publish_pending(ctx);
            return;
        }
        self.reservation_batch += 1;
        for (cmd, origin) in commands {
            let target = cmd.target_instrument(ctx.plan.strategy().instrument_id);
            let command = match &cmd {
                BufferedStrategyCommand::Leased { command, .. } => command.as_ref(),
                other => other,
            };
            let owned_submit = owned_submit(ctx, &cmd, target);
            let cancel_all = matches!(
                command,
                BufferedStrategyCommand::CancelAllOrders { .. }
                    | BufferedStrategyCommand::CancelAllOwnedOrders
            );
            // Park only the prefix seen so far. Both cancel-all scopes must pass
            // admission here, before any replacement is put in either queue.
            let mut cancel_id = None;
            let mut slot = None;
            let startup_visible = match time {
                AdmissionTime::Startup => {
                    if cancel_all {
                        cancel_id = self.receipts.borrow_mut().startup_cancel_ids.pop_front();
                    } else if let Some(id) = target
                        && !self.has_startup_price(ctx, id, frame_ts_ns)
                    {
                        self.startup_orders
                            .entry(id)
                            .or_insert_with(|| (frame_ts_ns, Vec::new()))
                            .1
                            .push((cmd, origin));
                        self.startup_receipts
                            .push_back(StartupReceipt::Waiting { id, owned_submit });
                        continue;
                    }
                    None
                }
                AdmissionTime::FirstPrice(now, deltas) => {
                    slot = self.startup_receipts.iter().position(
                        |r| matches!(r, StartupReceipt::Waiting { id, .. } if Some(*id) == target),
                    );
                    if let Some(index) = slot {
                        self.startup_receipts[index] = StartupReceipt::Done;
                    }
                    Some((now, deltas))
                }
                AdmissionTime::Step => None,
            };
            let (admission, early_withdrawn) = if let Some(cancel) = &origin.early_cancel {
                cancel
                    .admitted
                    .take()
                    .expect("one permit per deferred cancel")
            } else {
                match ctx.admit(cmd, |cache, id| {
                    self.price_guard(cache, id, frame_ts_ns, startup_visible)
                }) {
                    Ok(admission) => (admission, false),
                    Err(mut rejection) => {
                        eprintln!(
                            "replay driver: strategy {} command denied by VeloRiskGuard: {}",
                            ctx.strategy_id, rejection.error.message
                        );
                        rejection.client_order_ids.extend(cancel_id);
                        if let Some(index) = slot {
                            self.startup_receipts[index] =
                                StartupReceipt::Denied(rejection, origin.chain);
                        } else if matches!(time, AdmissionTime::Startup) {
                            self.startup_receipts
                                .push_back(StartupReceipt::Denied(rejection, origin.chain));
                        } else {
                            self.on_rejection(rejection, origin.chain);
                        }
                        continue;
                    }
                }
            };
            let eligible_ts_ns = self.delays.eligible(frame_ts_ns, admission.is_submit());
            if cancel_all {
                // A ReplayDriver belongs to exactly one strategy binding. At
                // this point only earlier admissions are in its local queue,
                // irrespective of latency or the queue's eligibility order.
                let batch = origin.early_cancel.as_ref().map(|_| self.reservation_batch);
                let withdrawn = self.withdraw_submits(ctx, target, batch) || early_withdrawn;
                let owner = Some(&ctx.strategy_id);
                let native = |id: &InstrumentId| {
                    let cache = ctx.core.cache_rc();
                    let cache = cache.borrow();
                    cache.has_orders_open(None, Some(id), owner, None, None)
                        || cache.has_orders_inflight(None, Some(id), owner, None, None)
                        || cache.has_orders_active_local(None, Some(id), owner, None, None)
                };
                if let Some(id) = target {
                    if !withdrawn || native(&id) {
                        self.schedule(id, eligible_ts_ns, admission, false);
                    }
                } else {
                    for id in ctx
                        .plan
                        .strategy()
                        .all_instruments()
                        .into_iter()
                        .filter(native)
                    {
                        if let Some(cancel) = admission.cancel_for(id) {
                            self.schedule(id, eligible_ts_ns, cancel, false);
                        }
                    }
                }
            } else if let Some(id) = target {
                self.schedule(id, eligible_ts_ns, admission, owned_submit);
            }
        }
        self.publish_pending(ctx);
    }

    fn withdraw_submits(
        &mut self,
        ctx: &DriverContext<'_>,
        target: Option<InstrumentId>,
        batch: Option<u64>,
    ) -> bool {
        let mut withdrawn = false;
        let in_scope =
            |id| target.is_none_or(|market| market == id) && ctx.plan.inputs(id).is_some();
        // Only the first pass of a deferred BBO cancel scans the cold queue.
        // Unpriced orders have no risk reservation to release.
        if batch.is_none() && !self.startup_orders.is_empty() {
            self.startup_orders.retain(|&id, (_, pending)| {
                if in_scope(id) {
                    let before = pending.len();
                    pending.retain(|(cmd, _)| !owned_submit(ctx, cmd, Some(id)));
                    withdrawn |= pending.len() != before;
                }
                !pending.is_empty()
            });
            if withdrawn {
                self.startup_receipts.retain(|receipt| {
                    !matches!(receipt, StartupReceipt::Waiting { id, owned_submit: true } if in_scope(*id))
                });
            }
        }
        let queue = &mut self.next_frame_buffer;
        for _ in 0..queue.len() {
            let pending = queue.pop_front().expect("original queue length");
            if pending.owned_submit
                && batch.is_none_or(|expected| expected == pending.batch)
                && in_scope(pending.instrument_id)
            {
                pending.admission.withdraw(ctx.risk_gate);
                withdrawn = true;
            } else {
                queue.push_back(pending);
            }
        }
        withdrawn
    }

    fn schedule(
        &mut self,
        instrument_id: InstrumentId,
        eligible_ts_ns: u64,
        admission: AdmittedCommand,
        owned_submit: bool,
    ) {
        let index = self
            .next_frame_buffer
            .partition_point(|c| c.eligible_ts_ns <= eligible_ts_ns);
        self.next_frame_buffer.insert(
            index,
            ScheduledCommand {
                batch: self.reservation_batch,
                instrument_id,
                eligible_ts_ns,
                admission,
                owned_submit,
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
        self.flush_startup_receipts();
        for scheduled in self.next_frame_buffer.drain(..) {
            scheduled.admission.withdraw(risk);
        }
    }
}
