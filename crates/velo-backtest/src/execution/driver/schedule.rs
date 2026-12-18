//! Decision-time risk reservation and release at an eligible market event.
//! No native order is submitted here. The bridge checks the lease and halt
//! epoch again for every released command at the native send boundary.
use super::*;
use nautilus_model::{enums::BookType, orders::Order};
use velo_engine_core::{execution::AdmittedCommand, risk_guard::OrderBookFreshness};

pub(super) type ReplayCommand = (BufferedStrategyCommand, CommandOrigin);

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
        // A warmed or dynamically attached strategy can already have a visible
        // quote. Only cold starts wait for the first book of the target symbol.
        if commands.is_empty() {
            return;
        }
        let cache_rc = ctx.core.cache_rc();
        let mut ready = Vec::new();
        for (cmd, origin) in self.tagged_commands(commands) {
            // A strategy-wide cancellation needs no price from the primary.
            let Some(id) = cmd.target_instrument(ctx.plan.strategy().instrument_id) else {
                ready.push((cmd, origin));
                continue;
            };
            let cache = cache_rc.borrow();
            let ready_price = match self.single_price(id) {
                Some(inputs) => inputs
                    .reference_price(&cache, id)
                    .is_some_and(|(_, ts)| ts <= decision.as_u64()),
                None => cache.quote(&id).is_some(),
            };
            if ready_price {
                ready.push((cmd, origin));
                continue;
            }
            self.startup_orders
                .entry(id)
                .or_insert_with(|| (decision.as_u64(), Vec::new()))
                .1
                .push((cmd, origin));
        }
        if !ready.is_empty() {
            self.reserve_at(ctx, decision.as_u64(), ready, None);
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
        self.reserve_at(ctx, decision, commands, Some((now_ns, deltas)));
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
                due.push(pending.admission.ready(current_ts_ns));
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
                    // Cold starts for other markets may still be waiting
                    // for their first quote. They have no reservations yet.
                    let mut withdrawn = self.withdraw_submits(ctx, target, None);
                    for (&id, (_, pending)) in &mut self.startup_orders {
                        if target.is_none_or(|market| market == id) && ctx.plan.inputs(id).is_some()
                        {
                            let before = pending.len();
                            pending.retain(|(cmd, _)| !owned_submit(ctx, cmd, Some(id)));
                            withdrawn |= pending.len() != before;
                        }
                    }
                    *cancel.admitted.borrow_mut() = Some((permit, withdrawn));
                }
                Err(rejection) => self.on_rejection(rejection, chain),
            }
        }
        ctx.telemetry
            .pending_unsubmitted_commands
            .store(self.next_frame_buffer.len() as u64, Ordering::Relaxed);
        let commands = self.tagged_commands(output.commands);
        self.reserve_at(ctx, frame_ts_ns, commands, None);
    }

    fn reserve_at(
        &mut self,
        ctx: &DriverContext<'_>,
        frame_ts_ns: u64,
        commands: Vec<ReplayCommand>,
        startup_visible: Option<(u64, Option<&OrderBookDeltas>)>,
    ) {
        if commands.is_empty() {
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
                    Err(rejection) => {
                        eprintln!(
                            "replay driver: strategy {} command denied by VeloRiskGuard: {}",
                            ctx.strategy_id, rejection.error.message
                        );
                        self.on_rejection(rejection, origin.chain);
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
            ctx.telemetry
                .pending_unsubmitted_commands
                .store(self.next_frame_buffer.len() as u64, Ordering::Relaxed);
        }
    }

    fn withdraw_submits(
        &mut self,
        ctx: &DriverContext<'_>,
        target: Option<InstrumentId>,
        batch: Option<u64>,
    ) -> bool {
        let mut withdrawn = false;
        let queue = &mut self.next_frame_buffer;
        for _ in 0..queue.len() {
            let pending = queue.pop_front().expect("original queue length");
            if pending.owned_submit
                && batch.is_none_or(|expected| expected == pending.batch)
                && target.is_none_or(|id| id == pending.instrument_id)
                && ctx.plan.inputs(pending.instrument_id).is_some()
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
        for scheduled in self.next_frame_buffer.drain(..) {
            scheduled.admission.withdraw(risk);
        }
    }
}
