// SPDX-License-Identifier: LGPL-3.0-or-later
//! Engine-thread replay session. The host owns the trading window and the
//! staged frame keys. Event intake and order scheduling share this one state.
mod handler;
mod schedule;
use super::host::frames::QuoteFrames;
use crate::replay::{HistoricalInputs, MarketStreams};
pub use handler::{
    BacktestStepHandler, BacktestStepHandlerFactory, BacktestStepInput, BacktestStepOutput,
};
use nautilus_common::{actor::DataActorNative, cache::Cache};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{Data, OrderBookDeltas, QuoteTick},
    identifiers::InstrumentId,
    instruments::Instrument,
};
pub use schedule::DispatchDelays;
use schedule::ScheduledCommand;
use std::{
    cell::{Cell, OnceCell, RefCell},
    collections::{HashMap, VecDeque},
    io,
    rc::{Rc, Weak},
    sync::{Arc, atomic::Ordering},
};
use velo_engine_core::{
    bridge::{DEFAULT_BOOK_SNAPSHOT_DEPTH, capture_book_snapshot},
    execution::{
        BufferedStrategyCommand, CommandRejection, DriverContext, ExecutionNotice, MarketEvent,
        MarketPreparation, OrderSchedule, ReadyCommand, StrategyBinding, StrategyEventSink,
    },
    risk_guard::VeloRiskGuard,
};
use velo_strategy_step::{MarkFundingEvent, StrategyExecutionEvent};

pub(crate) const MAX_DENIAL_CALLBACKS: usize = 32;

// Only descendants of the same original action share this counter. A
// multi-leg refusal charges once per delivered leg, not once per batch.
#[derive(Clone, Default)]
pub(crate) struct DenialChain(#[cfg(feature = "ts")] Rc<Cell<usize>>);

#[cfg(feature = "ts")]
impl DenialChain {
    pub(crate) fn charge(&self) -> io::Result<()> {
        let n = self.0.get();
        if n >= MAX_DENIAL_CALLBACKS {
            return Err(io::Error::other("Local rejection callback limit exceeded"));
        }
        self.0.set(n + 1);
        Ok(())
    }
}

// A price-free cancel is planned and admitted once. The BBO step uses
// this permit only to finish the unpriced prefix and any native dispatch.
pub(crate) struct DeferredCancel {
    pub(crate) command: BufferedStrategyCommand,
    pub(crate) admitted: RefCell<Option<(velo_engine_core::execution::AdmittedCommand, bool)>>,
}

#[derive(Clone, Default)]
pub(crate) struct CommandOrigin {
    pub(crate) chain: Option<DenialChain>,
    // A deferred cancel already scanned the old schedule. When planning
    // resumes, only the preceding prefix of this batch is still eligible.
    pub(crate) early_cancel: Option<Rc<DeferredCancel>>,
}

// One per strategy, shared only on the engine thread. The queues track
// actual decisions in FIFO order, never client IDs or time-based guesses.
#[derive(Default)]
pub struct ReceiptContext {
    #[cfg(test)]
    release_trace: Option<schedule::ReleaseTrace>,
    #[cfg(feature = "ts")]
    pub(crate) status_tx:
        Option<tokio::sync::watch::Sender<velo_command::strategy::StrategyStatus>>,
    pub(crate) paired_quote: Option<(InstrumentId, u64, u64)>,
    pub(crate) commands: VecDeque<CommandOrigin>,
    // Cancel-all commands have no order legs of their own. Keep the TS
    // request ID so a startup admission failure still has a callback.
    pub(crate) startup_cancel_ids: VecDeque<nautilus_model::identifiers::ClientOrderId>,
    pub(crate) rejections: VecDeque<DenialChain>,
    pub(crate) withdrawals: Vec<(Rc<DeferredCancel>, Option<DenialChain>)>,
}

// Execution can precede the actor's book callback. A quote has no sequence
// of its own, so validate both halves against the staged replay order.
#[derive(Default)]
struct ReceiptFrames {
    // One immutable frame list per engine chunk, independent cursors for
    // strategies subscribing to different sets of markets.
    frames: Rc<Vec<(InstrumentId, u64, u64)>>,
    next: usize,
    saw_book: bool,
}

impl ReceiptFrames {
    fn head(&self) -> Option<(InstrumentId, u64, u64)> {
        self.frames.get(self.next).copied()
    }

    fn skip_unsubscribed(&mut self, ctx: &DriverContext<'_>) {
        while let Some((id, _, _)) = self.head() {
            if ctx.plan.inputs(id).is_some_and(|m| m.quotes) {
                break;
            }
            self.next += 1;
        }
    }

    fn book(&mut self, id: InstrumentId, sequence: u64, ts: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.saw_book && self.head() == Some((id, sequence, ts)),
            "Unexpected L2 frame for {id} sequence {sequence}"
        );
        self.saw_book = true;
        Ok(())
    }

    fn quote(&mut self, id: InstrumentId, ts: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.saw_book
                && self
                    .head()
                    .is_some_and(|(expected, _, time)| expected == id && time == ts),
            "Unpaired replay quote for {id}"
        );
        self.saw_book = false;
        self.next += 1;
        Ok(())
    }
}

pub struct ReplayDriver {
    pub(crate) arrivals: Option<Rc<RefCell<crate::analytics::Arrivals>>>,
    receipt_steps: bool,
    receipts: Rc<RefCell<ReceiptContext>>,
    reservation_batch: u64,
    receipt_frames: ReceiptFrames,
    handler: Box<dyn BacktestStepHandler>,
    streams: Option<Arc<MarketStreams>>,
    startup_decision: Option<UnixNanos>,
    startup_orders: HashMap<InstrumentId, (u64, Vec<schedule::ReplayCommand>)>,
    cold_total: usize,
    #[cfg(test)]
    cold_visits: [usize; 3],
    startup_receipts: Vec<schedule::StartupReceipt>,
    delays: DispatchDelays,
    next_timer_ns: Option<u64>,
    pending_by_instrument: HashMap<InstrumentId, VecDeque<ScheduledCommand>>,
    // due() already removed these from pending counts. Until next_dispatch()
    // takes each command, a synchronous callback can still withdraw it.
    dispatching: std::vec::IntoIter<(ScheduledCommand, u64)>,
    pending_total: usize,
    owned_submits: HashMap<InstrumentId, usize>,
    schedule_sequence: u64,
    cancel_run: Option<schedule::CancelRun>,
    pub(crate) frames: QuoteFrames,
    pending_exec_events: Vec<StrategyExecutionEvent>,
    pending_command_rejections: Vec<CommandRejection>,
    pub(crate) paired_mark: Rc<Cell<bool>>,
    // Shared by this host's bindings, in engine callback order.
    pub(super) first_error: Rc<OnceCell<String>>,
    warming_up: bool,
    faulted: bool,
}

impl ReplayDriver {
    pub fn new(handler: Box<dyn BacktestStepHandler>, delays: DispatchDelays) -> Self {
        let mut receipts = Rc::default();
        Self {
            arrivals: None,
            receipt_steps: handler.step_on_execution(&mut receipts),
            receipts,
            reservation_batch: 0,
            receipt_frames: ReceiptFrames::default(),
            handler,
            delays,
            streams: None,
            startup_decision: Some(UnixNanos::default()),
            startup_orders: HashMap::new(),
            cold_total: 0,
            #[cfg(test)]
            cold_visits: [0; 3],
            startup_receipts: Vec::new(),
            next_timer_ns: None,
            pending_by_instrument: HashMap::new(),
            dispatching: Default::default(),
            pending_total: 0,
            owned_submits: HashMap::new(),
            schedule_sequence: 0,
            cancel_run: None,
            frames: QuoteFrames::default(),
            pending_exec_events: Vec::new(),
            pending_command_rejections: Vec::new(),
            paired_mark: Rc::default(),
            first_error: Rc::default(),
            warming_up: false,
            faulted: false,
        }
    }

    #[must_use]
    pub fn with_streams(mut self, streams: Option<Arc<MarketStreams>>) -> Self {
        self.streams = streams;
        self
    }

    pub(crate) fn stage_receipts(
        &mut self,
        ctx: &DriverContext<'_>,
        frames: Rc<Vec<(InstrumentId, u64, u64)>>,
    ) -> anyhow::Result<()> {
        if self.receipt_steps && !self.faulted {
            self.check_receipts()?;
            self.receipt_frames = ReceiptFrames {
                frames,
                ..Default::default()
            };
            self.receipt_frames.skip_unsubscribed(ctx);
        }
        Ok(())
    }

    pub(crate) fn check_receipts(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.faulted || self.receipt_frames.head().is_none(),
            "Missing paired replay BBO"
        );
        Ok(())
    }

    fn source(&self, id: InstrumentId) -> Option<&HistoricalInputs> {
        self.streams.as_ref()?.get(&id)
    }
    fn single_price(&self, id: InstrumentId) -> Option<&HistoricalInputs> {
        self.source(id).filter(|input| !input.has_quotes())
    }

    // Only selected events update indicators during pre-roll. There is no
    // dispatch, timer, worker callback or command release before the window.
    fn warm(&mut self, event: MarketEvent<'_>) -> io::Result<()> {
        let data = match event {
            MarketEvent::Book(d, mask) if mask.book_deltas => Data::BookDeltas(Box::new(d.clone())),
            MarketEvent::Quote(q, mask) if mask.quotes => Data::Quote(*q),
            MarketEvent::Trade(t, mask) if mask.trades => Data::Trade(*t),
            MarketEvent::Bar(b, true) => Data::Bar(*b),
            _ => return Ok(()),
        };
        self.handler.warmup(&data)
    }

    fn timer(&mut self, ctx: &DriverContext<'_>, ts_ns: u64) -> Option<u64> {
        let interval_ms = ctx.plan.strategy().timer_ms.filter(|&ms| ms > 0)?;
        if self.next_timer_ns.is_none_or(|due| ts_ns >= due) {
            self.next_timer_ns = Some(ts_ns.saturating_add(interval_ms.saturating_mul(1_000_000)));
            Some(ts_ns / 1_000_000)
        } else {
            None
        }
    }

    fn mark(&mut self, ctx: &DriverContext<'_>, event: MarkFundingEvent) {
        self.step(ctx, event.ts_event_ns, |_, input| {
            input.mark_funding = Some(event)
        });
    }

    fn step(
        &mut self,
        ctx: &DriverContext<'_>,
        ts_ns: u64,
        populate: impl FnOnce(&Cache, &mut BacktestStepInput),
    ) {
        if self.faulted {
            return;
        }
        self.drain_startup(ctx);
        if self.faulted {
            return;
        }
        self.flush_startup_receipts();
        let timer = self.timer(ctx, ts_ns);
        self.deliver(ctx, ts_ns, timer, populate);
        self.deliver_rejections(ctx, ts_ns);
    }

    fn deliver(
        &mut self,
        ctx: &DriverContext<'_>,
        ts_ns: u64,
        timer_now_ms: Option<u64>,
        populate: impl FnOnce(&Cache, &mut BacktestStepInput),
    ) {
        let mut input = BacktestStepInput {
            ts_event_ns: ts_ns,
            execution_events: std::mem::take(&mut self.pending_exec_events),
            rejected_commands: std::mem::take(&mut self.pending_command_rejections),
            book_deltas: None,
            book_snapshot: None,
            quote: None,
            trade: None,
            bar: None,
            mark_funding: None,
            timer_now_ms,
        };
        let output = {
            let cache_rc = ctx.core.cache_rc();
            let cache = cache_rc.borrow();
            populate(&cache, &mut input);
            self.handler.on_step_with_cache(input, &cache)
        };
        // Only schedule here. Actual dispatch waits for a later eligible
        // market event, after both the Cache and ReplayPort borrows end.
        self.reserve(ctx, ts_ns, output);
    }

    fn deliver_rejections(&mut self, ctx: &DriverContext<'_>, ts_ns: u64) {
        if !self.receipt_steps {
            return;
        }
        // Each callback may itself be denied by reserve(). Stay in this
        // event, without recursing, advancing the timer or spinning forever.
        for _ in 0..=MAX_DENIAL_CALLBACKS {
            if self.pending_command_rejections.is_empty() || self.faulted {
                return;
            }
            self.deliver(ctx, ts_ns, None, |_, _| {});
        }
        if !self.pending_command_rejections.is_empty() {
            self.reserve(
                ctx,
                ts_ns,
                BacktestStepOutput {
                    faulted: Some("Local rejection callback limit exceeded".into()),
                    ..Default::default()
                },
            );
        }
    }
}

impl ReplayDriver {
    pub(crate) fn begin_warmup(&mut self) {
        self.warming_up = true;
    }

    pub(crate) fn open_trading_window(
        &mut self,
        ctx: &DriverContext<'_>,
        start: UnixNanos,
    ) -> io::Result<()> {
        self.drain_startup(ctx);
        self.handler.open_trading_window()?;
        self.startup_decision = Some(start);
        if self.warming_up {
            self.warming_up = false;
            self.drain_startup(ctx);
        }
        Ok(())
    }

    fn on_start(&mut self, ctx: &DriverContext<'_>) {
        if !self.warming_up {
            self.drain_startup(ctx);
        }
    }
    fn on_rejection(&mut self, rejection: CommandRejection, chain: Option<DenialChain>) {
        if !self.faulted {
            if self.receipt_steps {
                self.receipts
                    .borrow_mut()
                    .rejections
                    .push_back(chain.unwrap_or_default());
            }
            self.pending_command_rejections.push(rejection);
        }
    }

    fn prepare_market(
        &mut self,
        ctx: &DriverContext<'_>,
        event: MarketEvent<'_>,
    ) -> anyhow::Result<MarketPreparation> {
        use MarketPreparation::{Consumed, Deliver};
        if self.faulted {
            return Ok(Consumed);
        }
        if self.warming_up {
            self.warm(event)?;
            return Ok(Consumed);
        }
        if self.receipt_frames.head().is_some() {
            match event {
                MarketEvent::Book(d, inputs) if inputs.quotes => {
                    self.receipt_frames
                        .book(d.instrument_id, d.sequence, d.ts_init.as_u64())?;
                }
                MarketEvent::Quote(q, inputs)
                    if inputs.quotes && !self.source(q.instrument_id).is_some_and(|s| s.quotes) =>
                {
                    self.receipt_frames
                        .quote(q.instrument_id, q.ts_init.as_u64())?;
                    self.receipt_frames.skip_unsubscribed(ctx);
                }
                _ => {}
            }
        }
        let due = match event {
            // L2 changes precede the paired BBO. Never release twice.
            MarketEvent::Book(d, _) => self.due(
                ctx,
                d.instrument_id,
                d.ts_init.as_u64(),
                d.ts_init.as_u64(),
                Some(d),
            ),
            MarketEvent::Quote(q, _) if self.source(q.instrument_id).is_some_and(|s| s.quotes) => {
                self.due(
                    ctx,
                    q.instrument_id,
                    q.ts_init.as_u64(),
                    q.ts_event.as_u64(),
                    None,
                )
            }
            MarketEvent::Trade(t, _)
                if self.single_price(t.instrument_id).is_some_and(|s| s.trades) =>
            {
                self.due(
                    ctx,
                    t.instrument_id,
                    t.ts_init.as_u64(),
                    t.ts_event.as_u64(),
                    None,
                )
            }
            MarketEvent::Bar(bar, deliver) => {
                let id = bar.bar_type.instrument_id();
                let drives = self
                    .single_price(id)
                    .and_then(HistoricalInputs::execution_bar)
                    == Some(bar.bar_type);
                if (!deliver && !drives) || bar.ts_init < bar.ts_event {
                    return Ok(Consumed);
                }
                // No simulated close liquidity for zero, two or three size
                // increments in Nautilus 0.69. Never use a stale intrabar price.
                if drives
                    && ctx
                        .core
                        .cache_rc()
                        .borrow()
                        .instrument(&id)
                        .is_some_and(|inst| {
                            matches!(bar.volume.raw() / inst.size_increment().raw(), 1 | 4..)
                        })
                {
                    self.due(ctx, id, bar.ts_init.as_u64(), bar.ts_event.as_u64(), None)
                } else {
                    Vec::new()
                }
            }
            _ => Vec::new(),
        };
        self.dispatching = due.into_iter();
        Ok(Deliver(Vec::new()))
    }

    fn on_market(&mut self, ctx: &DriverContext<'_>, event: MarketEvent<'_>) -> anyhow::Result<()> {
        match event {
            MarketEvent::Book(deltas, inputs) => {
                if inputs.book_deltas {
                    self.frames.push(deltas);
                }
            }
            MarketEvent::Quote(quote, inputs) => {
                let paired = if inputs.book_deltas {
                    self.frames.take(quote)
                } else {
                    None
                };
                let has_pending = !self.pending_exec_events.is_empty()
                    || !self.pending_command_rejections.is_empty();
                if !inputs.book_deltas
                    && !inputs.quotes
                    && !has_pending
                    && ctx.plan.strategy().timer_ms.is_none()
                {
                    return Ok(());
                }
                let snapshot = self.handler.needs_quote_snapshot();
                self.step(ctx, quote.ts_init.as_u64(), |cache, input| {
                    if snapshot {
                        input.book_snapshot = capture_book_snapshot(
                            cache,
                            quote.instrument_id,
                            DEFAULT_BOOK_SNAPSHOT_DEPTH,
                            Some(quote),
                        );
                    }
                    input.book_deltas = paired;
                    input.quote = inputs.quotes.then_some(*quote);
                });
            }
            MarketEvent::Trade(tick, inputs) => {
                if !inputs.trades
                    && !self
                        .single_price(tick.instrument_id)
                        .is_some_and(|f| f.trades)
                {
                    return Ok(());
                }
                self.step(ctx, tick.ts_init.as_u64(), |cache, i| {
                    i.book_snapshot = capture_book_snapshot(
                        cache,
                        tick.instrument_id,
                        DEFAULT_BOOK_SNAPSHOT_DEPTH,
                        cache.quote(&tick.instrument_id),
                    );
                    i.trade = inputs.trades.then_some(*tick);
                });
            }
            MarketEvent::Bar(bar, deliver) => {
                let inst_id = bar.bar_type.instrument_id();
                self.step(ctx, bar.ts_init.as_u64(), |cache, i| {
                    i.book_snapshot = capture_book_snapshot(
                        cache,
                        inst_id,
                        DEFAULT_BOOK_SNAPSHOT_DEPTH,
                        cache.quote(&inst_id),
                    );
                    i.bar = deliver.then_some(*bar);
                });
            }
            MarketEvent::MarkFunding(ev, funding) => {
                // The bridge already holds the mark when the synchronous
                // rate component arrives. All other updates are due now.
                if funding || !self.paired_mark.get() {
                    self.mark(ctx, ev);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish_unstarted(&mut self, risk: &VeloRiskGuard) {
        self.release_pending(risk);
        if !self.faulted {
            let _ = self.handler.take_startup_commands();
            self.handler.on_finish_with_context(
                std::mem::take(&mut self.pending_exec_events),
                std::mem::take(&mut self.pending_command_rejections),
            );
            self.faulted = true;
        }
    }

    fn on_stop(&mut self, ctx: &DriverContext<'_>) -> Vec<BufferedStrategyCommand> {
        // Do not send orders remaining at the end of the simulation.
        self.publish_pending(ctx);
        self.release_pending(ctx.risk_gate);
        if self.faulted {
            return Vec::new();
        }
        self.handler.on_finish_with_cache(
            std::mem::take(&mut self.pending_exec_events),
            std::mem::take(&mut self.pending_command_rejections),
            &ctx.core.cache_rc().borrow(),
        )
    }
}

/// The host operates the concrete session between chunks, never by downcasting
/// an actor. A weak control handle cannot keep a removed strategy or V8 alive.
impl ReplayDriver {
    pub(crate) fn bind(self) -> (StrategyBinding, Weak<RefCell<Self>>) {
        let state = Rc::new(RefCell::new(self));
        let control = Rc::downgrade(&state);
        let binding = StrategyBinding::scheduled(ReplayPort(state.clone()), ReplayPort(state));
        (binding, control)
    }
}

impl From<ReplayDriver> for StrategyBinding {
    fn from(session: ReplayDriver) -> Self {
        session.bind().0
    }
}

// Owned by the native actor on the engine thread. Borrows end before order
// submission so a synchronous execution notification may safely re-enter.
struct ReplayPort(Rc<RefCell<ReplayDriver>>);

impl StrategyEventSink for ReplayPort {
    fn on_market(&mut self, ctx: &DriverContext<'_>, event: MarketEvent<'_>) -> anyhow::Result<()> {
        self.0.borrow_mut().on_market(ctx, event)
    }

    fn on_execution(&mut self, ctx: &DriverContext<'_>, event: ExecutionNotice) {
        let mut session = self.0.borrow_mut();
        if session.faulted {
            return;
        }
        session.flush_startup_receipts();
        match event {
            ExecutionNotice::Report(report) => session.pending_exec_events.push(report),
            ExecutionNotice::Rejected(rejection) => session.on_rejection(rejection, None),
            ExecutionNotice::Submitted(_) | ExecutionNotice::PendingUpdate(_) => return,
        }
        if ctx.started && session.receipt_steps {
            // A second receipt (even at the same timestamp) may already
            // change positions, orders and fills. Read before returning to
            // the native engine. Receipt steps never advance the TS timer.
            let now = ctx.core.clock_rc().borrow().timestamp_ns().as_u64();
            let owner = session
                .pending_exec_events
                .first()
                .map(|event| event.owner().1)
                .or_else(|| {
                    session
                        .pending_command_rejections
                        .first()
                        .map(|r| r.instrument_id)
                });
            let paired = session
                .receipt_frames
                .head()
                .filter(|&(market, _, ts)| Some(market) == owner && ts == now);
            session.receipts.borrow_mut().paired_quote = paired;
            session.deliver(ctx, now, None, |_, _| {});
            session.deliver_rejections(ctx, now);
        }
    }
}

impl OrderSchedule for ReplayPort {
    fn start(&mut self, ctx: &DriverContext<'_>) {
        self.0.borrow_mut().on_start(ctx);
    }
    fn prepare(
        &mut self,
        ctx: &DriverContext<'_>,
        event: MarketEvent<'_>,
    ) -> anyhow::Result<MarketPreparation> {
        self.0.borrow_mut().prepare_market(ctx, event)
    }
    fn next_dispatch(&mut self) -> std::ops::ControlFlow<(), Option<ReadyCommand>> {
        use std::ops::ControlFlow::{Break, Continue};
        let mut session = self.0.borrow_mut();
        if session.faulted {
            return Break(());
        }
        Continue(session.dispatching.next().map(|(cmd, now)| cmd.ready(now)))
    }
    fn stop(&mut self, ctx: &DriverContext<'_>) -> Vec<BufferedStrategyCommand> {
        self.0.borrow_mut().on_stop(ctx)
    }
    fn release(&mut self, risk: &VeloRiskGuard) {
        self.0.borrow_mut().release_pending(risk);
    }
}

#[cfg(test)]
mod tests {
    use super::{schedule::eligible_at, *};
    use nautilus_common::actor::DataActor;
    use nautilus_model::{
        data::{IndexPriceUpdate, MarkPriceUpdate},
        identifiers::StrategyId,
        types::Price,
    };
    use velo_engine_core::bridge::{
        BridgeSubscriptions, BridgeTelemetry, MarketInputs, VeloStrategyBridge,
    };

    #[test]
    fn receipt_pair_requires_the_exact_book_then_its_bbo() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mut frames = ReceiptFrames {
            frames: Rc::new(vec![(btc, 1, 10), (btc, 2, 10), (eth, 1, 10)]),
            ..Default::default()
        };
        assert!(frames.quote(btc, 10).is_err());
        assert!(frames.book(btc, 2, 10).is_err());
        assert!(frames.book(eth, 1, 10).is_err());
        for (id, seq) in [(btc, 1), (btc, 2), (eth, 1)] {
            frames.book(id, seq, 10).unwrap();
            assert!(frames.book(id, seq, 10).is_err());
            assert!(frames.quote(id, 11).is_err());
            assert!(frames.quote(if id == btc { eth } else { btc }, 10).is_err());
            frames.quote(id, 10).unwrap();
        }
        assert!(frames.head().is_none());
    }

    #[test]
    fn zero_latency_still_needs_a_later_event() {
        assert_eq!(eligible_at(10, 0), 11);
        assert_eq!(eligible_at(10, 5), 15);
    }

    #[test]
    fn replay_timer_skips_empty_intervals_and_never_catches_up_in_a_burst() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mut subs = BridgeSubscriptions::single(id, true, false, false, vec![]);
        subs.timer_ms = Some(10);
        let (binding, session) =
            ReplayDriver::new(Box::new(NoSteps), DispatchDelays::default()).bind();
        let mut bridge = VeloStrategyBridge::new(
            StrategyId::from("VELO-TIMER-1"),
            subs.plan(|_, _| MarketInputs::default()),
            binding,
            VeloRiskGuard::in_memory(),
            BridgeTelemetry::default(),
        );
        let ctx = bridge.driver_context();
        let driver = session.upgrade().unwrap();
        let mut driver = driver.borrow_mut();
        let ticks = [1, 5, 105, 105, 114, 115].map(|ms| driver.timer(&ctx, ms * 1_000_000));
        assert_eq!(ticks, [Some(1), None, Some(105), None, None, Some(115)]);
    }

    struct NoSteps;
    impl BacktestStepHandler for NoSteps {
        fn on_step(&mut self, _: BacktestStepInput) -> BacktestStepOutput {
            panic!("unexpected strategy step");
        }
    }

    #[test]
    fn deferred_cancel_releases_exactly_its_own_matching_reservations_once() {
        use crate::execution::strategy::plan_backtest_trade;
        use nautilus_model::{
            enums::OrderSide,
            identifiers::TraderId,
            instruments::InstrumentAny,
            types::{Currency, Quantity},
        };
        use velo_engine_core::test_support::test_perp_instrument;
        use velo_strategy_step::StrategyTrade;

        let btc = test_perp_instrument("BTC-USD-PERP.HYPERLIQUID", Currency::USDC());
        let eth = test_perp_instrument("ETH-USD-PERP.HYPERLIQUID", Currency::USDC());
        let risk = VeloRiskGuard::in_memory_with_config(velo_command::PersistedRiskConfig {
            max_cancel_rate: Some("1/00:00:10".into()),
            ..Default::default()
        })
        .unwrap();
        let bind = |name: &str| {
            let mut subs = BridgeSubscriptions::single(btc.id(), false, false, false, vec![]);
            subs.extra_instruments.push(eth.id());
            let (binding, session) =
                ReplayDriver::new(Box::new(NoSteps), DispatchDelays::new(10, 1)).bind();
            let mut bridge = VeloStrategyBridge::new(
                StrategyId::from(name),
                subs.plan(|_, _| MarketInputs::default()),
                binding,
                risk.clone(),
                BridgeTelemetry::default(),
            );
            let mut cache = Cache::default();
            for inst in [&btc, &eth] {
                cache.add_instrument(inst.clone()).unwrap();
                cache
                    .add_quote(QuoteTick::new(
                        inst.id(),
                        Price::from("99.50"),
                        Price::from("100.00"),
                        Quantity::from("1.0000"),
                        Quantity::from("1.0000"),
                        10.into(),
                        10.into(),
                    ))
                    .unwrap();
            }
            DataActorNative::core_mut(&mut bridge)
                .register(
                    TraderId::from("TRADER-BT"),
                    Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new())),
                    Rc::new(RefCell::new(cache)),
                )
                .unwrap();
            (bridge, session.upgrade().unwrap())
        };
        let (mut left, a) = bind("OWNER-001");
        let (mut right, b) = bind("OWNER-002");
        let (x, y) = (left.driver_context(), right.driver_context());
        let (mut a, mut b) = (a.borrow_mut(), b.borrow_mut());
        let buy = |owner, inst: &InstrumentAny, cid: &str| {
            plan_backtest_trade(
                owner,
                inst,
                StrategyTrade::Limit {
                    instrument_id: inst.id(),
                    side: OrderSide::Buy,
                    amount: "0.0100".into(),
                    price: "99.00".into(),
                    tif: None,
                    reduce_only: false,
                    sl: None,
                    tp: None,
                    ttl_ms: None,
                    client_order_id: Some(cid.into()),
                },
                None,
                10,
            )
            .unwrap()
        };
        let mut orders = vec![];
        let mut risk_legs = vec![];
        for cid in ["LEG1", "LEG2"] {
            let BufferedStrategyCommand::SubmitOrder { order, risk, .. } =
                buy(x.strategy_id, &btc, cid)
            else {
                panic!()
            };
            orders.push(order);
            risk_legs.extend(risk);
        }
        let list = BufferedStrategyCommand::SubmitOrderList {
            orders,
            risk: risk_legs,
            position_id: None,
            params: None,
        };
        let emit = |commands| BacktestStepOutput {
            commands,
            faulted: None,
        };
        let order = |cid: &str| buy(x.strategy_id, &btc, cid);
        a.reserve(&x, 10, emit(vec![list, buy(x.strategy_id, &eth, "ETH")]));
        b.reserve(&y, 10, emit(vec![buy(y.strategy_id, &btc, "PEER")]));
        assert_eq!(risk.status().open_orders_count, 4);
        let cancel = || {
            Rc::new(DeferredCancel {
                command: BufferedStrategyCommand::CancelAllOrders {
                    instrument_id: btc.id(),
                },
                admitted: RefCell::default(),
            })
        };
        a.startup_orders.insert(
            btc.id(),
            (
                9,
                vec![
                    (order("COLD"), CommandOrigin::default(), (0, 0)),
                    (
                        buy(y.strategy_id, &btc, "OTHER"),
                        CommandOrigin::default(),
                        (0, 1),
                    ),
                ],
            ),
        );
        a.startup_orders.insert(
            eth.id(),
            (
                9,
                vec![(
                    buy(x.strategy_id, &eth, "OTHER-MARKET"),
                    CommandOrigin::default(),
                    (0, 2),
                )],
            ),
        );
        a.cold_total = 3;
        let marker = cancel();
        a.receipts
            .borrow_mut()
            .withdrawals
            .push((marker.clone(), None));
        a.reserve(&x, 11, Default::default());
        assert!(matches!(*marker.admitted.borrow(), Some((_, true))));
        assert_eq!(risk.status().open_orders_count, 2);
        assert_eq!(a.startup_orders[&btc.id()].1.len(), 1);
        assert_eq!(a.startup_orders[&eth.id()].1.len(), 1);
        assert_eq!(a.cold_total, 2);
        assert_eq!(a.pending_total, 1);
        assert_eq!(b.pending_total, 1);
        // A new admission after the early scan must survive the deferred
        // cancel. Only the prefix from the same BBO batch is withdrawn.
        a.reserve(&x, 12, emit(vec![order("UNRELATED")]));
        a.receipts.borrow_mut().commands.extend([
            CommandOrigin::default(),
            CommandOrigin {
                chain: None,
                early_cancel: Some(marker),
            },
            CommandOrigin::default(),
        ]);
        a.reserve(
            &x,
            13,
            emit(vec![
                order("BEFORE"),
                BufferedStrategyCommand::CancelAllOrders {
                    instrument_id: btc.id(),
                },
                order("AFTER"),
            ]),
        );
        assert!(a.pending_command_rejections.is_empty());
        // The deferred phase spent no second rate token. The next, denied
        // cancel may not remove any pending admission.
        a.receipts.borrow_mut().withdrawals.push((cancel(), None));
        a.reserve(&x, 14, Default::default());
        assert_eq!(
            a.pending_command_rejections[0].error.code,
            "cancel_rate_limited"
        );
        assert_eq!(a.pending_total, 3);
        assert_eq!(risk.status().open_orders_count, 4);
        a.reserve(
            &x,
            14,
            BacktestStepOutput {
                faulted: Some("denial limit".into()),
                ..Default::default()
            },
        );
        assert_eq!(risk.status().open_orders_count, 1);
        a.release_pending(&risk);
        assert_eq!(risk.status().open_orders_count, 1);
        b.release_pending(&risk);
        assert_eq!(risk.status().open_orders_count, 0);
    }

    #[test]
    fn delayed_cancel_requires_its_own_market_and_execution_clock() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let other = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mut subs = BridgeSubscriptions::single(id, false, false, false, vec![]);
        subs.extra_instruments.push(other);
        let (binding, session) =
            ReplayDriver::new(Box::new(NoSteps), DispatchDelays::new(5, 1)).bind();
        let mut bridge = VeloStrategyBridge::new(
            StrategyId::from("VELO-DELAY-1"),
            subs.plan(|_, _| MarketInputs::default()),
            binding,
            VeloRiskGuard::in_memory(),
            BridgeTelemetry::default(),
        );
        let ctx = bridge.driver_context();
        let driver = session.upgrade().unwrap();
        let mut driver = driver.borrow_mut();
        driver.reserve(
            &ctx,
            10,
            BacktestStepOutput {
                commands: vec![BufferedStrategyCommand::CancelAllOrders { instrument_id: id }],
                faulted: None,
            },
        );
        let due = 1_000_010;
        assert!(driver.due(&ctx, id, due, due - 1, None).is_empty());
        assert!(driver.due(&ctx, other, due, due, None).is_empty());
        assert_eq!(
            ctx.telemetry
                .pending_unsubmitted_commands
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(driver.due(&ctx, id, due, due, None).len(), 1);
        assert!(driver.due(&ctx, id, due, due, None).is_empty());
        assert_eq!(
            ctx.telemetry
                .pending_unsubmitted_commands
                .load(Ordering::Relaxed),
            0
        );
    }

    #[test]
    fn consumed_price_components_do_not_seed_the_trading_window() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mut subs = BridgeSubscriptions::single(id, false, false, false, vec![]);
        subs.mark_funding = true;
        #[derive(Clone, Default)]
        struct Marks(Rc<Cell<Option<MarkFundingEvent>>>);
        impl BacktestStepHandler for Marks {
            fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput {
                self.0.set(input.mark_funding);
                BacktestStepOutput::default()
            }
        }
        let marks = Marks::default();
        let (binding, session) =
            ReplayDriver::new(Box::new(marks.clone()), DispatchDelays::default()).bind();
        let mut bridge = VeloStrategyBridge::new(
            StrategyId::from("VELO-WARMUP-1"),
            subs.plan(|_, _| MarketInputs::default()),
            binding,
            VeloRiskGuard::in_memory(),
            BridgeTelemetry::default(),
        );
        DataActorNative::core_mut(&mut bridge)
            .register(
                nautilus_model::identifiers::TraderId::from("WARMUP-001"),
                Rc::new(RefCell::new(nautilus_common::clock::VirtualClock::new())),
                Rc::default(),
            )
            .unwrap();
        session.upgrade().unwrap().borrow_mut().begin_warmup();
        bridge
            .on_mark_price(&MarkPriceUpdate::new(
                id,
                Price::from("90.0"),
                1.into(),
                1.into(),
            ))
            .unwrap();
        assert!(marks.0.get().is_none());
        session
            .upgrade()
            .unwrap()
            .borrow_mut()
            .open_trading_window(&bridge.driver_context(), 2.into())
            .unwrap();
        bridge
            .on_index_price(&IndexPriceUpdate::new(
                id,
                Price::from("101.0"),
                2.into(),
                2.into(),
            ))
            .unwrap();
        let update = marks.0.take().unwrap();
        assert_eq!(update.mark_price, 0.0);
        assert_eq!(update.index_price, 101.0);
        drop(bridge);
        assert!(session.upgrade().is_none());
    }
}
