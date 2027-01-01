// SPDX-License-Identifier: LGPL-3.0-or-later
//! Decision-time risk reservation and release at an eligible market event.
//! No native order is submitted here. The bridge checks the lease and halt
//! epoch again for every released command at the native send boundary.
use super::*;
use crate::analytics::{ArrivalRef, Arrivals};
use nautilus_model::identifiers::ClientOrderId;
use nautilus_model::{enums::BookType, orders::Order};
use velo_engine_core::{execution::AdmittedCommand, risk_guard::OrderBookFreshness};

#[cfg(test)]
#[path = "schedule_tests.rs"]
mod tests;

#[cfg(test)]
pub(super) type ReleaseTrace = Arc<std::sync::Mutex<Vec<(u64, u64, rust_decimal::Decimal)>>>;

// Carry the decision position with the cold command. Only actual denials
// need global ordering before the next strategy delivery.
type Position = (u64, usize);
pub(super) type ReplayCommand = (BufferedStrategyCommand, CommandOrigin, Position);
pub(super) type StartupReceipt = (Position, CommandRejection, Option<DenialChain>);
const MAX_PENDING_SCHEDULED_COMMANDS: usize = 4096;

#[derive(Clone, Copy)]
enum AdmissionTime<'a> {
    Startup,
    FirstPrice(u64, Option<&'a OrderBookDeltas>),
    Step,
}

// A run describes the original decisions, before a global cancel fans out
// or a withdrawal removes an intervening submit from the ordered queue.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct CancelRun {
    target: Option<InstrumentId>,
    first_sequence: u64,
}

// Hold prices on the pending command itself so withdrawal and admission
// failure release them too. The native Submitted event follows dispatch.
struct Decision {
    submitted: Rc<RefCell<Arrivals>>,
    legs: Vec<(ClientOrderId, ArrivalRef)>,
}

pub(super) struct ScheduledCommand {
    decision: Option<Box<Decision>>,
    instrument_id: InstrumentId,
    batch: u64,
    sequence: u64,
    eligible_ts_ns: u64,
    owned_submit: bool,
    cancel_run: Option<CancelRun>,
    admission: AdmittedCommand,
}

impl ScheduledCommand {
    pub(super) fn ready(self, visible_ns: u64) -> ReadyCommand {
        if let Some(d) = self.decision {
            d.submitted.borrow_mut().extend(d.legs);
        }
        self.admission.ready(visible_ns)
    }
}

// Withdrawals and faults can both span pending queues and the dispatch tail.
fn in_release_order(mut pending: Vec<ScheduledCommand>) -> Vec<ScheduledCommand> {
    pending.sort_unstable_by_key(|c| (c.eligible_ts_ns, c.sequence));
    pending
}

fn retain_in_scope<T>(
    map: &mut HashMap<InstrumentId, T>,
    target: Option<InstrumentId>,
    mut keep: impl FnMut(InstrumentId, &mut T) -> bool,
) {
    if let Some(id) = target {
        if map.get_mut(&id).is_some_and(|value| !keep(id, value)) {
            map.remove(&id);
        }
    } else {
        map.retain(|&id, value| keep(id, value));
    }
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
            .enumerate()
            .map(|(i, cmd)| {
                (
                    cmd,
                    context.commands.pop_front().unwrap_or_default(),
                    (self.reservation_batch, i),
                )
            })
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
        let mut denials = std::mem::take(&mut self.startup_receipts);
        denials.sort_unstable_by_key(|r| r.0);
        for (_, rejection, chain) in denials {
            #[cfg(test)]
            {
                self.cold_visits[1] += 1;
            }
            self.on_rejection(rejection, chain);
        }
    }

    pub(super) fn publish_pending(&self, ctx: &DriverContext<'_>) {
        ctx.telemetry.pending_unsubmitted_commands.store(
            (self.pending_total + self.cold_total) as u64,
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
        self.cold_total -= commands.len();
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
    ) -> Vec<(ScheduledCommand, u64)> {
        self.drain_startup(ctx);
        if self.faulted || self.handler.is_paused() {
            return Vec::new();
        }
        self.admit_startup_orders(ctx, id, current_ts_ns, deltas);
        self.flush_startup_receipts();
        let mut due = Vec::new();
        let Some(queue) = self.pending_by_instrument.get_mut(&id) else {
            return due;
        };
        // Use the price's event time for eligibility and the visibility
        // clock for dispatch checks. A late close cannot fill a newer order.
        let mut last_cancel = None;
        while queue
            .front()
            .is_some_and(|f| f.eligible_ts_ns <= execution_ts_ns)
        {
            let pending = queue.pop_front().expect("checked front");
            self.pending_total -= 1;
            if pending.owned_submit {
                let count = self.owned_submits.get_mut(&id).expect("counted submit");
                *count -= 1;
                if *count == 0 {
                    self.owned_submits.remove(&id);
                }
            }
            if pending.cancel_run.is_some() && pending.cancel_run == last_cancel {
                continue;
            }
            last_cancel = pending.cancel_run;
            due.push((pending, current_ts_ns));
        }
        if queue.is_empty() {
            self.pending_by_instrument.remove(&id);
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
        if self.faulted {
            return;
        }
        if let Some(err) = output.faulted {
            self.fail(ctx, err, None);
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
            self.cancel_run = None;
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
        for (cmd, origin, position) in commands {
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
            // A lease can expire independently at dispatch. A deferred
            // cancel also has a separate, earlier withdrawal boundary.
            if !cancel_all
                || origin.early_cancel.is_some()
                || matches!(cmd, BufferedStrategyCommand::Leased { .. })
            {
                self.cancel_run = None;
            } else if self.cancel_run.is_none_or(|run| run.target != target) {
                self.cancel_run = Some(CancelRun {
                    target,
                    first_sequence: self.schedule_sequence,
                });
            }
            // Park only the prefix seen so far. Both cancel-all scopes must pass
            // admission here, before any replacement is put in either queue.
            let mut cancel_id = None;
            let startup_visible = match time {
                AdmissionTime::Startup => {
                    if cancel_all {
                        cancel_id = self.receipts.borrow_mut().startup_cancel_ids.pop_front();
                    } else if let Some(id) = target
                        && !self.has_startup_price(ctx, id, frame_ts_ns)
                    {
                        if self.at_capacity() {
                            self.overflow(ctx, None);
                            return;
                        }
                        self.cold_total += 1;
                        self.startup_orders
                            .entry(id)
                            .or_insert_with(|| (frame_ts_ns, Vec::new()))
                            .1
                            .push((cmd, origin, position));
                        continue;
                    }
                    None
                }
                AdmissionTime::FirstPrice(now, deltas) => {
                    #[cfg(test)]
                    {
                        self.cold_visits[0] += 1;
                    }
                    Some((now, deltas))
                }
                AdmissionTime::Step => None,
            };
            // Capture before the replay latency queue. At native dispatch
            // the next frame may already contain a different touch.
            let decision = self.arrivals.as_ref().and_then(|submitted| {
                let orders = match command {
                    BufferedStrategyCommand::SubmitOrder { order, .. } => {
                        std::slice::from_ref(order)
                    }
                    BufferedStrategyCommand::SubmitOrderList { orders, .. } => orders.as_slice(),
                    _ => return None,
                };
                let cache = ctx.core.cache_rc();
                let cache = cache.borrow();
                let ts = startup_visible.map_or(frame_ts_ns, |(ts, _)| ts) / 1_000_000;
                let legs = orders
                    .iter()
                    .filter_map(|order| {
                        let id = order.instrument_id();
                        let feed = self.source(id).and_then(HistoricalInputs::execution);
                        let reference =
                            ArrivalRef::capture(&cache, id, order.order_side(), ts, feed)?;
                        Some((order.client_order_id(), reference))
                    })
                    .collect();
                Some(Box::new(Decision {
                    submitted: submitted.clone(),
                    legs,
                }))
            });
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
                        if matches!(time, AdmissionTime::Step) {
                            self.on_rejection(rejection, origin.chain);
                        } else {
                            self.startup_receipts
                                .push((position, rejection, origin.chain));
                        }
                        continue;
                    }
                }
            };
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
                    if (!withdrawn || native(&id))
                        && !self.schedule(ctx, id, frame_ts_ns, admission, false, None)
                    {
                        return;
                    }
                } else {
                    for id in ctx
                        .plan
                        .strategy()
                        .all_instruments()
                        .into_iter()
                        .filter(native)
                    {
                        if let Some(cancel) = admission.cancel_for(id)
                            && !self.schedule(ctx, id, frame_ts_ns, cancel, false, None)
                        {
                            return;
                        }
                    }
                }
            } else if let Some(id) = target
                && !self.schedule(ctx, id, frame_ts_ns, admission, owned_submit, decision)
            {
                return;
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
        // Only the first pass of a deferred BBO cancel scans the cold queue.
        // Unpriced orders have no risk reservation to release.
        if batch.is_none() && self.cold_total > 0 {
            retain_in_scope(&mut self.startup_orders, target, |id, (_, pending)| {
                if ctx.plan.inputs(id).is_some() {
                    let before = pending.len();
                    pending.retain(|(cmd, _, _)| {
                        #[cfg(test)]
                        {
                            self.cold_visits[2] += 1;
                        }
                        !owned_submit(ctx, cmd, Some(id))
                    });
                    self.cold_total -= before - pending.len();
                    withdrawn |= pending.len() != before;
                }
                !pending.is_empty()
            });
        }
        let matches =
            |cmd: &ScheduledCommand| cmd.owned_submit && batch.is_none_or(|b| cmd.batch == b);
        let mut release = Vec::new();
        // Only the unsent suffix remains here. due() already debited both
        // counters, so retain each survivor with its original visibility time.
        if !self.dispatching.as_slice().is_empty() {
            self.dispatching = std::mem::take(&mut self.dispatching)
                .filter_map(|(cmd, now)| {
                    if matches(&cmd)
                        && target.is_none_or(|id| id == cmd.instrument_id)
                        && ctx.plan.inputs(cmd.instrument_id).is_some()
                    {
                        release.push(cmd);
                        None
                    } else {
                        Some((cmd, now))
                    }
                })
                .collect::<Vec<_>>()
                .into_iter();
        }
        // Skip queues made up entirely of in-flight cancels and amendments.
        retain_in_scope(&mut self.owned_submits, target, |id, count| {
            if ctx.plan.inputs(id).is_none() {
                return true;
            }
            let queue = self
                .pending_by_instrument
                .get_mut(&id)
                .expect("submit queue");
            for _ in 0..queue.len() {
                let pending = queue.pop_front().expect("original queue length");
                if matches(&pending) {
                    release.push(pending);
                    *count -= 1;
                    self.pending_total -= 1;
                } else {
                    queue.push_back(pending);
                }
            }
            if queue.is_empty() {
                self.pending_by_instrument.remove(&id);
            }
            *count != 0
        });
        withdrawn |= !release.is_empty();
        self.release_in_order(ctx.risk_gate, release);
        withdrawn
    }

    fn at_capacity(&self) -> bool {
        self.pending_total + self.cold_total >= MAX_PENDING_SCHEDULED_COMMANDS
    }

    // Returns false on a terminal fault. The caller must stop the entire batch.
    fn schedule(
        &mut self,
        ctx: &DriverContext<'_>,
        id: InstrumentId,
        frame_ts_ns: u64,
        admission: AdmittedCommand,
        owned_submit: bool,
        decision: Option<Box<Decision>>,
    ) -> bool {
        let eligible_ts_ns = self.delays.eligible(frame_ts_ns, admission.is_submit());
        let pending = ScheduledCommand {
            decision,
            instrument_id: id,
            batch: self.reservation_batch,
            sequence: self.schedule_sequence,
            eligible_ts_ns,
            admission,
            owned_submit,
            cancel_run: self.cancel_run,
        };
        self.schedule_sequence += 1;
        let mut full = self.at_capacity();
        let queue = self.pending_by_instrument.entry(id).or_default();
        let append = queue
            .back()
            .is_none_or(|last| last.eligible_ts_ns <= eligible_ts_ns);
        // Only compact an uninterrupted, append-only run. Keep the earliest
        // deadline for a lagging execution clock and every still in-flight item.
        if append
            && let Some(run) = pending.cancel_run
            && let Some(last) = queue.back()
            && last.cancel_run == Some(run)
        {
            if last.eligible_ts_ns == eligible_ts_ns {
                return true;
            }
            // The tail may still be in flight for many frames. Find the
            // mature prefix by deadline, then visit only redundant neighbors.
            let end = queue.partition_point(|c| c.eligible_ts_ns <= frame_ts_ns);
            let mut start = end;
            while start > 0 && queue[start - 1].cancel_run == Some(run) {
                start -= 1;
            }
            if end > start + 1 {
                queue.drain(start + 1..end);
                self.pending_total -= end - start - 1;
                full = false;
            }
        }
        if full {
            self.overflow(ctx, Some(pending));
            return false;
        }
        if append {
            queue.push_back(pending);
        } else {
            let index = queue.partition_point(|c| c.eligible_ts_ns <= eligible_ts_ns);
            queue.insert(index, pending);
        }
        self.pending_total += 1;
        if owned_submit {
            *self.owned_submits.entry(id).or_default() += 1;
        }
        true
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

    fn overflow(&mut self, ctx: &DriverContext<'_>, current: Option<ScheduledCommand>) {
        let error = format!(
            "Pending scheduled command limit exceeded ({MAX_PENDING_SCHEDULED_COMMANDS} including startup orders)"
        );
        self.first_error.get_or_init(|| error.clone());
        self.fail(ctx, error.clone(), current);
        // A strategy reports its own callback faults. A scheduler overflow
        // happens after it returns, so notify both the host and the strategy.
        #[cfg(feature = "ts")]
        if let Some(tx) = &self.receipts.borrow().status_tx {
            use velo_command::strategy::StrategyState;
            tx.send_if_modified(|s| {
                if matches!(s.state, StrategyState::Faulted | StrategyState::Stopped) {
                    return false;
                }
                s.state = StrategyState::Faulted;
                if s.last_error.is_none() {
                    s.last_error = Some(velo_engine_core::strategy_status::bounded_message(&error));
                }
                true
            });
        }
    }

    fn fail(&mut self, ctx: &DriverContext<'_>, error: String, current: Option<ScheduledCommand>) {
        ctx.telemetry.fault.lock().unwrap().get_or_insert(error);
        self.faulted = true;
        self.frames.clear();
        self.pending_exec_events.clear();
        self.pending_command_rejections.clear();
        self.release_with_current(ctx.risk_gate, current);
        self.publish_pending(ctx);
    }

    pub(super) fn release_pending(&mut self, risk: &VeloRiskGuard) {
        self.release_with_current(risk, None);
    }

    fn release_with_current(&mut self, risk: &VeloRiskGuard, current: Option<ScheduledCommand>) {
        self.startup_orders.clear();
        self.cold_total = 0;
        self.flush_startup_receipts();
        self.owned_submits.clear();
        self.cancel_run = None;
        // Overflow can follow a successful admission. Include that reservation
        // in the same stable release order without committing an extra slot.
        let mut pending = Vec::with_capacity(
            self.pending_total + self.dispatching.len() + usize::from(current.is_some()),
        );
        pending.extend(std::mem::take(&mut self.dispatching).map(|(command, _)| command));
        for (_, queue) in self.pending_by_instrument.drain() {
            pending.extend(queue);
        }
        pending.extend(current);
        self.pending_total = 0;
        self.release_in_order(risk, pending);
    }

    fn release_in_order(&self, risk: &VeloRiskGuard, pending: Vec<ScheduledCommand>) {
        for command in in_release_order(pending) {
            command.admission.withdraw(risk);
            #[cfg(test)]
            if let Some(trace) = &self.receipts.borrow().release_trace {
                trace.lock().unwrap().push((
                    command.eligible_ts_ns / 1_000_000,
                    command.sequence,
                    risk.status().total_open_notional,
                ));
            }
        }
    }
}
