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
    cell::RefCell,
    collections::{HashMap, VecDeque},
    io,
    rc::{Rc, Weak},
    sync::{Arc, atomic::Ordering},
};
use velo_command::strategy::{MarkFundingEvent, StrategyExecutionEvent};
use velo_engine_core::{
    bridge::capture_book_snapshot,
    execution::{
        BufferedStrategyCommand, CommandRejection, DEFAULT_BOOK_SNAPSHOT_DEPTH, DriverContext,
        ExecutionNotice, MarketEvent, MarketPreparation, OrderSchedule, ReadyCommand,
        StrategyBinding, StrategyEventSink,
    },
    risk_guard::VeloRiskGuard,
};

pub struct ReplayDriver {
    handler: Box<dyn BacktestStepHandler>,
    streams: Option<Arc<MarketStreams>>,
    startup_decision: Option<UnixNanos>,
    startup_orders: HashMap<InstrumentId, (u64, Vec<BufferedStrategyCommand>)>,
    delays: DispatchDelays,
    next_timer_ns: Option<u64>,
    next_frame_buffer: VecDeque<ScheduledCommand>,
    pub(crate) frames: QuoteFrames,
    pending_exec_events: Vec<StrategyExecutionEvent>,
    pending_command_rejections: Vec<CommandRejection>,
    pending_mark_funding: Option<MarkFundingEvent>,
    warming_up: bool,
    faulted: bool,
}

impl ReplayDriver {
    pub fn new(handler: Box<dyn BacktestStepHandler>, delays: DispatchDelays) -> Self {
        Self {
            handler,
            delays,
            streams: None,
            startup_decision: Some(UnixNanos::default()),
            startup_orders: HashMap::new(),
            next_timer_ns: None,
            next_frame_buffer: VecDeque::new(),
            frames: QuoteFrames::default(),
            pending_exec_events: Vec::new(),
            pending_command_rejections: Vec::new(),
            pending_mark_funding: None,
            warming_up: false,
            faulted: false,
        }
    }

    #[must_use]
    pub fn with_streams(mut self, streams: Option<Arc<MarketStreams>>) -> Self {
        self.streams = streams;
        self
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

    fn flush_marks(&mut self, ctx: &DriverContext<'_>) {
        if let Some(ev) = self.pending_mark_funding.take() {
            self.mark(ctx, ev);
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
            timer_now_ms: self.timer(ctx, ts_ns),
        };
        let output = {
            let cache_rc = ctx.core.cache_rc();
            let cache = cache_rc.borrow();
            populate(&cache, &mut input);
            self.handler.on_step_with_cache(input, &cache)
        };
        self.reserve(ctx, ts_ns, output);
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
    fn on_rejection(&mut self, rejection: CommandRejection) {
        if !self.faulted {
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
        Ok(Deliver(due))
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
                self.flush_marks(ctx);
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
                self.flush_marks(ctx);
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
                self.flush_marks(ctx);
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
                // Coalesce only simultaneous components. A market gap can
                // deliver a mark and its later rate in one clock advance.
                if let Some(prev) = self.pending_mark_funding.take()
                    && (prev.ts_event_ns != ev.ts_event_ns
                        || prev.instrument_id != ev.instrument_id)
                {
                    self.mark(ctx, prev);
                }
                if funding {
                    self.mark(ctx, ev);
                } else {
                    self.pending_mark_funding = Some(ev);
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
        self.flush_marks(ctx);
        // Do not send orders remaining at the end of the simulation.
        ctx.telemetry
            .pending_unsubmitted_commands
            .store(self.next_frame_buffer.len() as u64, Ordering::Relaxed);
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

    fn on_execution(&mut self, _ctx: &DriverContext<'_>, event: ExecutionNotice) {
        let mut session = self.0.borrow_mut();
        if session.faulted {
            return;
        }
        match event {
            ExecutionNotice::Report(report) => session.pending_exec_events.push(report),
            ExecutionNotice::Rejected(rejection) => session.on_rejection(rejection),
            ExecutionNotice::Submitted(_) | ExecutionNotice::PendingUpdate(_) => {}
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
    fn zero_latency_still_needs_a_later_event() {
        assert_eq!(eligible_at(10, 0), 11);
        assert_eq!(eligible_at(10, 5), 15);
    }

    struct NoSteps;
    impl BacktestStepHandler for NoSteps {
        fn on_step(&mut self, _: BacktestStepInput) -> BacktestStepOutput {
            panic!("unexpected strategy step");
        }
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
        let (binding, session) =
            ReplayDriver::new(Box::new(NoSteps), DispatchDelays::default()).bind();
        let mut bridge = VeloStrategyBridge::new(
            StrategyId::from("VELO-WARMUP-1"),
            subs.plan(|_, _| MarketInputs::default()),
            binding,
            VeloRiskGuard::in_memory(),
            BridgeTelemetry::default(),
        );
        session.upgrade().unwrap().borrow_mut().begin_warmup();
        bridge
            .on_mark_price(&MarkPriceUpdate::new(
                id,
                Price::from("90.0"),
                1.into(),
                1.into(),
            ))
            .unwrap();
        assert!(
            session
                .upgrade()
                .unwrap()
                .borrow()
                .pending_mark_funding
                .is_none()
        );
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
        let update = session
            .upgrade()
            .unwrap()
            .borrow()
            .pending_mark_funding
            .unwrap();
        assert_eq!(update.mark_price, 0.0);
        assert_eq!(update.index_price, 101.0);
        drop(bridge);
        assert!(session.upgrade().is_none());
    }
}
