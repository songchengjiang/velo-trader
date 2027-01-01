// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single Nautilus actor for every strategy. Host-specific scheduling,
//! transport and execution state belong to the host.
use nautilus_common::{
    actor::{DataActor, DataActorNative},
    cache::Cache,
};
use nautilus_model::{
    data::{
        Bar, FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, OrderBookDeltas, QuoteTick,
        TradeTick,
    },
    events::{
        OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDenied,
        OrderExpired, OrderFilled, OrderModifyDenied, OrderModifyRejected, OrderPendingUpdate,
        OrderRejected, OrderSubmitted, OrderTriggered, OrderUpdated, PositionChanged,
        PositionClosed, PositionOpened,
    },
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    orders::Order,
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};
use rust_decimal::prelude::ToPrimitive;
use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use velo_strategy_step::{BookSnapshot, MarkFundingEvent, StrategyExecutionEvent};

use crate::{
    execution::{DriverContext, ExecutionNotice, MarketEvent, MarketPreparation, StrategyBinding},
    risk_guard::VeloRiskGuard,
};
mod orders;
mod step;
mod subscriptions;
use subscriptions::Stream;
pub use subscriptions::{
    BridgeSubscriptions, CompiledSession, MarketInputs, SessionConfig, SessionDelivery,
    SubscriptionPlan,
};

pub const DEFAULT_BOOK_SNAPSHOT_DEPTH: usize = 20;

/// Optional per-order timing observer. The default bridge tracks only event counts.
pub trait OrderLatencySink: Send + Sync {
    fn record_rejection(&self) {}
    fn begin_order(&self, _id: ClientOrderId) -> bool {
        false
    }
    fn on_submitted(&self, _id: &ClientOrderId) {}
    fn finish_order(&self, _id: &ClientOrderId, _accepted: bool) {}
}

impl BridgeTelemetry {
    #[must_use]
    pub fn with_latency_sink(sink: Arc<dyn OrderLatencySink>) -> Self {
        Self {
            latency_sink: Some(sink),
            ..Default::default()
        }
    }
}

/// Captures a top-N numeric L2 [`BookSnapshot`] directly from Nautilus [`Cache`].
#[must_use]
pub fn capture_book_snapshot(
    cache: &Cache,
    instrument_id: InstrumentId,
    depth: usize,
    fallback_quote: Option<&QuoteTick>,
) -> Option<BookSnapshot> {
    let depth = depth.max(1);
    // BBO and L2 travel over independent streams. Never attach the previous
    // frame's depth to a newer quote, even within the same millisecond.
    if let Some(book) = cache.order_book(&instrument_id)
        && fallback_quote.is_none_or(|q| {
            book.ts_last > q.ts_event
                || (book.ts_last == q.ts_event
                    && book.best_bid_price() == Some(q.bid_price)
                    && book.best_ask_price() == Some(q.ask_price)
                    && book.best_bid_size() == Some(q.bid_size)
                    && book.best_ask_size() == Some(q.ask_size))
        })
    {
        let capacity = depth.min(DEFAULT_BOOK_SNAPSHOT_DEPTH);
        let mut bids = Vec::with_capacity(capacity);
        let mut asks = Vec::with_capacity(capacity);
        bids.extend(
            book.bids(Some(depth))
                .map(|l| (l.price.value.as_f64(), l.size())),
        );
        asks.extend(
            book.asks(Some(depth))
                .map(|l| (l.price.value.as_f64(), l.size())),
        );
        if !bids.is_empty() || !asks.is_empty() {
            return Some(BookSnapshot {
                instrument_id,
                bids,
                asks,
                ts_ms: book.ts_last.as_u64() / 1_000_000,
            });
        }
    }
    fallback_quote.map(|q| BookSnapshot {
        instrument_id,
        bids: vec![(q.bid_price.as_f64(), q.bid_size.as_f64())],
        asks: vec![(q.ask_price.as_f64(), q.ask_size.as_f64())],
        ts_ms: q.ts_event.as_u64() / 1_000_000,
    })
}

#[derive(Clone, Debug)]
pub enum BridgeMarketEvent {
    Quote(QuoteTick),
    Trade(TradeTick),
    BookDeltas(Box<OrderBookDeltas>),
    Bar(Bar),
}

#[derive(Clone, Default)]
pub struct BridgeTelemetry {
    pub latency_sink: Option<Arc<dyn OrderLatencySink>>,
    pub quotes_seen: Arc<AtomicU64>,
    pub trades_seen: Arc<AtomicU64>,
    pub book_deltas_seen: Arc<AtomicU64>,
    pub bars_seen: Arc<AtomicU64>,
    pub market_events_dropped: Arc<AtomicU64>,
    pub bars_dropped: Arc<AtomicU64>,
    pub conflated_quotes: Arc<AtomicU64>,
    pub execution_events_seen: Arc<AtomicU64>,
    pub pending_unsubmitted_commands: Arc<AtomicU64>,
    pub fault: Arc<Mutex<Option<String>>>,
}

impl fmt::Debug for BridgeTelemetry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BridgeTelemetry")
            .field("quotes_seen", &self.quotes_seen.load(Ordering::Relaxed))
            .field("trades_seen", &self.trades_seen.load(Ordering::Relaxed))
            .field(
                "book_deltas_seen",
                &self.book_deltas_seen.load(Ordering::Relaxed),
            )
            .field("bars_seen", &self.bars_seen.load(Ordering::Relaxed))
            .field(
                "market_events_dropped",
                &self.market_events_dropped.load(Ordering::Relaxed),
            )
            .field("bars_dropped", &self.bars_dropped.load(Ordering::Relaxed))
            .field(
                "execution_events_seen",
                &self.execution_events_seen.load(Ordering::Relaxed),
            )
            .field(
                "pending_unsubmitted_commands",
                &self.pending_unsubmitted_commands.load(Ordering::Relaxed),
            )
            .finish()
    }
}

struct MarkFundingFeed {
    read: Box<dyn Fn() -> (bool, u64, u64)>,
    generation: Option<u64>,
}

/// Owns Nautilus registration, native order operations and shared risk hooks.
/// There is no alternate actor or shadow account behind the driver.
pub struct VeloStrategyBridge {
    core: StrategyCore,
    strategy_id: StrategyId,
    plan: SubscriptionPlan,
    started: bool,
    binding: StrategyBinding,
    risk_gate: VeloRiskGuard,
    telemetry: BridgeTelemetry,
    mark_funding_state: HashMap<InstrumentId, MarkFundingEvent>,
    mark_funding_feed: Option<MarkFundingFeed>,
}

impl fmt::Debug for VeloStrategyBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VeloStrategyBridge")
            .field("strategy_id", &self.strategy_id)
            .field("plan", &self.plan)
            .field("telemetry", &self.telemetry)
            .finish()
    }
}

impl VeloStrategyBridge {
    #[must_use]
    pub fn new(
        strategy_id: StrategyId,
        plan: SubscriptionPlan,
        binding: impl Into<StrategyBinding>,
        risk_gate: VeloRiskGuard,
        telemetry: BridgeTelemetry,
    ) -> Self {
        let config = StrategyConfig {
            strategy_id: Some(strategy_id),
            order_id_tag: None,
            ..StrategyConfig::default()
        };
        Self {
            core: StrategyCore::new(config),
            strategy_id,
            plan,
            started: false,
            binding: binding.into(),
            risk_gate,
            telemetry,
            mark_funding_state: HashMap::new(),
            mark_funding_feed: None,
        }
    }

    /// Read live readiness, generation and local open time before merging each
    /// component. Replay has no socket and keeps its own scheduling barriers.
    pub fn bind_mark_funding_feed(&mut self, read: impl Fn() -> (bool, u64, u64) + 'static) {
        self.mark_funding_feed = Some(MarkFundingFeed {
            read: Box::new(read),
            generation: None,
        });
    }

    #[must_use]
    pub fn belongs_to(&self, identity: &crate::execution::BindingIdentity) -> bool {
        self.binding.matches(identity)
    }

    /// Borrow the same context used for callbacks between native event batches.
    #[must_use]
    pub fn driver_context(&mut self) -> DriverContext<'_> {
        self.parts().1
    }

    fn parts(&mut self) -> (&mut StrategyBinding, DriverContext<'_>) {
        (
            &mut self.binding,
            DriverContext {
                core: &self.core,
                strategy_id: self.strategy_id,
                plan: &self.plan,
                risk_gate: &self.risk_gate,
                telemetry: &self.telemetry,
                started: self.started,
            },
        )
    }

    #[must_use]
    pub const fn strategy_id(&self) -> StrategyId {
        self.strategy_id
    }

    fn market(&mut self, event: MarketEvent<'_>) -> anyhow::Result<()> {
        let (binding, ctx) = self.parts();
        let ready = match &mut binding.schedule {
            Some(schedule) => match schedule.prepare(&ctx, event)? {
                MarketPreparation::Consumed => return Ok(()),
                MarketPreparation::Deliver(commands) => commands,
            },
            None => Vec::new(),
        };
        let counter = match event {
            MarketEvent::Book(..) => Some(&self.telemetry.book_deltas_seen),
            MarketEvent::Quote(..) => Some(&self.telemetry.quotes_seen),
            MarketEvent::Trade(..) => Some(&self.telemetry.trades_seen),
            MarketEvent::Bar(..) => Some(&self.telemetry.bars_seen),
            MarketEvent::MarkFunding(update, _) => {
                // A consumed pre-roll component must never seed a later update.
                self.mark_funding_state.insert(update.instrument_id, update);
                None
            }
        };
        if let Some(count) = counter {
            count.fetch_add(1, Ordering::Relaxed);
        }
        // Drop all driver and cache borrows before entering native order APIs.
        // Synchronous rejections and fills must be visible to this same step.
        for command in ready {
            self.dispatch_command(command);
        }
        // Replay retains all unsent permits across synchronous callbacks.
        // End the schedule borrow before dispatch can re-enter the driver.
        while let Some(schedule) = self.binding.schedule.as_mut() {
            use std::ops::ControlFlow::{Break, Continue};
            let next = schedule.next_dispatch();
            match next {
                Break(()) => return Ok(()),
                Continue(None) => break,
                Continue(Some(command)) => self.dispatch_command(command),
            }
        }
        let (binding, ctx) = self.parts();
        binding.events.on_market(&ctx, event)
    }

    fn push_execution_event(&mut self, event: StrategyExecutionEvent) {
        self.telemetry
            .execution_events_seen
            .fetch_add(1, Ordering::Relaxed);
        self.notify_execution(ExecutionNotice::Report(event));
    }

    fn notify_execution(&mut self, event: ExecutionNotice) {
        let (binding, ctx) = self.parts();
        binding.events.on_execution(&ctx, event);
    }

    fn cleanup_terminal(&self, id: &ClientOrderId) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.release(id);
        }
    }

    fn update_mark_funding(
        &mut self,
        id: InstrumentId,
        ts_event_ns: u64,
        ts_init_ns: u64,
        funding: bool,
        f: impl FnOnce(&mut MarkFundingEvent),
    ) -> anyhow::Result<()> {
        if !self.plan.strategy.mark_funding || self.plan.inputs(id).is_none() {
            return Ok(());
        }
        let ts_init_ns = if ts_init_ns == 0 {
            ts_event_ns
        } else {
            ts_init_ns
        };
        // The mailbox carries merged values. A stale component must never
        // inherit a fresh timestamp from the next component.
        if let Some(feed) = &mut self.mark_funding_feed {
            let (ready, generation, opened_ns) = (feed.read)();
            if !ready || feed.generation != Some(generation) {
                self.mark_funding_state.clear();
                feed.generation = Some(generation);
            }
            if !ready || ts_init_ns < opened_ns {
                return Ok(());
            }
        }
        let mut entry = self
            .mark_funding_state
            .get(&id)
            .copied()
            .unwrap_or(MarkFundingEvent {
                instrument_id: id,
                mark_price: 0.0,
                index_price: 0.0,
                funding_rate: 0.0,
                next_funding_ts_ms: 0,
                ts_event_ns,
                ts_init_ns,
            });
        f(&mut entry);
        entry.ts_event_ns = ts_event_ns;
        entry.ts_init_ns = ts_init_ns;
        self.market(MarketEvent::MarkFunding(entry, funding))
    }
}

impl DataActor for VeloStrategyBridge {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.started = true;
        for index in 0..self.plan.streams.len() {
            match self.plan.streams[index] {
                Stream::ManagedBook(id, book_type) => {
                    self.subscribe_book_deltas(id, book_type, None, None, true, None)
                }
                Stream::Quotes(id) => self.subscribe_quotes(id, None, None),
                Stream::Trades(id) => self.subscribe_trades(id, None, None),
                Stream::Mark(id) => self.subscribe_mark_prices(id, None, None),
                Stream::Index(id) => self.subscribe_index_prices(id, None, None),
                Stream::Funding(id) => self.subscribe_funding_rates(id, None, None),
                Stream::Bar(bt) => self.subscribe_bars(bt, None, None),
            }
        }

        let (binding, ctx) = self.parts();
        if let Some(schedule) = &mut binding.schedule {
            schedule.start(&ctx);
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        if let Some(gate) = &self.plan.strategy.role_gate {
            gate.stop();
        }
        for index in 0..self.plan.streams.len() {
            match self.plan.streams[index] {
                Stream::ManagedBook(id, _) => self.unsubscribe_book_deltas(id, None, None),
                Stream::Quotes(id) => self.unsubscribe_quotes(id, None, None),
                Stream::Trades(id) => self.unsubscribe_trades(id, None, None),
                Stream::Mark(id) => self.unsubscribe_mark_prices(id, None, None),
                Stream::Index(id) => self.unsubscribe_index_prices(id, None, None),
                Stream::Funding(id) => self.unsubscribe_funding_rates(id, None, None),
                Stream::Bar(bt) => self.unsubscribe_bars(bt, None, None),
            }
        }

        let (binding, ctx) = self.parts();
        let stop_cmds = binding
            .schedule
            .as_mut()
            .map(|s| s.stop(&ctx))
            .unwrap_or_default();
        self.started = false;
        self.execute_stop_cancel_commands(stop_cmds);
        Ok(())
    }
    fn on_mark_price(&mut self, m: &MarkPriceUpdate) -> anyhow::Result<()> {
        self.update_mark_funding(
            m.instrument_id,
            m.ts_event.as_u64(),
            m.ts_init.as_u64(),
            false,
            |e| e.mark_price = m.value.as_f64(),
        )
    }
    fn on_index_price(&mut self, m: &IndexPriceUpdate) -> anyhow::Result<()> {
        self.update_mark_funding(
            m.instrument_id,
            m.ts_event.as_u64(),
            m.ts_init.as_u64(),
            false,
            |e| e.index_price = m.value.as_f64(),
        )
    }
    fn on_funding_rate(&mut self, f: &FundingRateUpdate) -> anyhow::Result<()> {
        self.update_mark_funding(
            f.instrument_id,
            f.ts_event.as_u64(),
            f.ts_init.as_u64(),
            true,
            |e| {
                e.funding_rate = f.rate.to_f64().unwrap_or(0.0);
                e.next_funding_ts_ms = f.next_funding_ns.map_or(0, |ns| ns.as_u64() / 1_000_000);
            },
        )
    }
    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        let Some(inputs) = self.plan.inputs(deltas.instrument_id) else {
            return Ok(());
        };
        self.market(MarketEvent::Book(deltas, inputs))
    }
    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        let Some(inputs) = self.plan.inputs(quote.instrument_id) else {
            return Ok(());
        };
        self.market(MarketEvent::Quote(quote, inputs))
    }
    fn on_trade(&mut self, tick: &TradeTick) -> anyhow::Result<()> {
        let Some(inputs) = self.plan.inputs(tick.instrument_id) else {
            return Ok(());
        };
        self.market(MarketEvent::Trade(tick, inputs))
    }
    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        let deliver = self.plan.strategy.bar_types.contains(&bar.bar_type);
        if !deliver && !self.plan.streams.contains(&Stream::Bar(bar.bar_type)) {
            return Ok(());
        }
        self.market(MarketEvent::Bar(bar, deliver))
    }
}

nautilus_strategy!(VeloStrategyBridge, {
    fn on_order_submitted(&mut self, e: OrderSubmitted) {
        self.notify_execution(ExecutionNotice::Submitted(e.client_order_id));
    }
    fn on_order_denied(&mut self, e: OrderDenied) {
        if let Some(sink) = &self.telemetry.latency_sink {
            sink.record_rejection();
        }
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.on_order_denied(&e.client_order_id);
        }
        self.cleanup_terminal(&e.client_order_id);
        self.push_execution_event(StrategyExecutionEvent::OrderDenied(e));
    }
    fn on_order_rejected(&mut self, e: OrderRejected) {
        if let Some(sink) = &self.telemetry.latency_sink {
            sink.record_rejection();
        }
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.on_order_rejected(&e.client_order_id);
        }
        self.cleanup_terminal(&e.client_order_id);
        self.push_execution_event(StrategyExecutionEvent::OrderRejected(e));
    }
    fn on_order_accepted(&mut self, e: OrderAccepted) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.on_order_accepted(&e.client_order_id);
        }
        self.push_execution_event(StrategyExecutionEvent::OrderAccepted(e));
    }
    fn on_order_triggered(&mut self, e: OrderTriggered) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate
                .on_order_triggered(&DataActorNative::cache_rc(self).borrow(), &e, None);
        }
        self.push_execution_event(StrategyExecutionEvent::OrderTriggered(e));
    }
    fn on_order_filled(&mut self, e: &OrderFilled) {
        let is_closed = DataActorNative::cache_rc(self)
            .borrow()
            .order(&e.client_order_id)
            .is_some_and(|o| o.is_closed());
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate
                .on_cached_fill(&DataActorNative::cache_rc(self).borrow(), e);
        }
        if is_closed {
            self.cleanup_terminal(&e.client_order_id);
        }
        self.push_execution_event(StrategyExecutionEvent::OrderFilled(e.clone()));
    }
    fn on_order_canceled(&mut self, e: &OrderCanceled) {
        self.cleanup_terminal(&e.client_order_id);
        self.push_execution_event(StrategyExecutionEvent::OrderCanceled(*e));
    }
    fn on_order_expired(&mut self, e: OrderExpired) {
        self.cleanup_terminal(&e.client_order_id);
        self.push_execution_event(StrategyExecutionEvent::OrderExpired(e));
    }
    fn on_order_cancel_rejected(&mut self, e: OrderCancelRejected) {
        self.push_execution_event(StrategyExecutionEvent::OrderCancelRejected(e));
    }
    fn on_order_cancel_denied(&mut self, e: OrderCancelDenied) {
        self.push_execution_event(StrategyExecutionEvent::OrderCancelDenied(e));
    }
    fn on_order_pending_update(&mut self, e: OrderPendingUpdate) {
        if !self.risk_gate.has_global_event_sync()
            && let Some(id) = e.causation_id
        {
            self.risk_gate.bind_amend(&e.client_order_id, id);
        }
        self.notify_execution(ExecutionNotice::PendingUpdate(e));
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
        self.push_execution_event(StrategyExecutionEvent::OrderUpdated(e));
    }
    fn on_order_modify_rejected(&mut self, e: OrderModifyRejected) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate
                .reject_amend(&e.client_order_id, e.causation_id);
        }
        self.push_execution_event(StrategyExecutionEvent::OrderModifyRejected(e));
    }
    fn on_order_modify_denied(&mut self, e: OrderModifyDenied) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate
                .reject_amend(&e.client_order_id, e.causation_id);
        }
        self.push_execution_event(StrategyExecutionEvent::OrderModifyDenied(e));
    }
    fn on_position_opened(&mut self, e: PositionOpened) {
        if let Some(g) = &self.plan.strategy.role_gate {
            g.position_changed(e.instrument_id);
        }
        self.push_execution_event(StrategyExecutionEvent::PositionOpened(e));
    }
    fn on_position_changed(&mut self, e: PositionChanged) {
        if let Some(g) = &self.plan.strategy.role_gate {
            g.position_changed(e.instrument_id);
        }
        self.push_execution_event(StrategyExecutionEvent::PositionChanged(e));
    }
    fn on_position_closed(&mut self, e: PositionClosed) {
        if let Some(g) = &self.plan.strategy.role_gate {
            g.position_changed(e.instrument_id);
        }
        self.push_execution_event(StrategyExecutionEvent::PositionClosed(e));
    }
});

impl Drop for VeloStrategyBridge {
    fn drop(&mut self) {
        if let Some(s) = &mut self.binding.schedule {
            s.release(&self.risk_gate);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::BufferedStrategyCommand;
    use std::{cell::RefCell, rc::Rc};
    #[derive(Clone, Default)]
    struct VecSink(Rc<RefCell<Vec<MarkFundingEvent>>>);
    impl crate::execution::StrategyEventSink for VecSink {
        fn on_market(
            &mut self,
            _: &DriverContext<'_>,
            event: MarketEvent<'_>,
        ) -> anyhow::Result<()> {
            if let MarketEvent::MarkFunding(update, _) = event {
                self.0.borrow_mut().push(update);
            }
            Ok(())
        }
        fn on_execution(&mut self, _: &DriverContext<'_>, _: ExecutionNotice) {}
    }

    #[test]
    fn mark_funding_uses_event_time_for_unstamped_components() {
        use nautilus_model::types::Price;
        use rust_decimal::Decimal;
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mut subs = BridgeSubscriptions::single(id, false, false, false, vec![]);
        subs.mark_funding = true;
        let sink = VecSink::default();
        let mut bridge = VeloStrategyBridge::new(
            StrategyId::from("VELO-MARK-1"),
            subs.with_quote_depth(),
            sink.clone(),
            VeloRiskGuard::in_memory(),
            BridgeTelemetry::default(),
        );
        let drain = |ts| {
            let event = sink.0.borrow_mut().pop().unwrap();
            assert_eq!((event.ts_event_ns, event.ts_init_ns), (ts, ts));
            event
        };
        bridge
            .on_index_price(&IndexPriceUpdate::new(
                id,
                Price::from("98"),
                1.into(),
                0.into(),
            ))
            .unwrap();
        drain(1);
        bridge
            .on_mark_price(&MarkPriceUpdate::new(
                id,
                Price::from("99"),
                2.into(),
                0.into(),
            ))
            .unwrap();
        drain(2);
        bridge
            .on_funding_rate(&FundingRateUpdate::new(
                id,
                Decimal::new(1, 4),
                Some(60),
                None,
                3.into(),
                0.into(),
            ))
            .unwrap();
        let event = drain(3);
        assert_eq!(
            (event.index_price, event.mark_price, event.funding_rate),
            (98.0, 99.0, 0.0001)
        );
    }

    #[test]
    fn split_cancellations_recheck_the_original_lease_on_each_dispatch() {
        use crate::role_gate::RoleGate;
        use velo_command::strategy::StrategyIndicatorSubscriptions;
        use velo_strategy_step::RolePlan;

        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let decl = StrategyIndicatorSubscriptions {
            roles: serde_json::from_str(
                r#"[
            {"name":"first","permission":"trade","inputs":["quote"]},
            {"name":"second","permission":"trade","inputs":["quote"]}
        ]"#,
            )
            .unwrap(),
            ..Default::default()
        };
        let bindings = [("first".to_owned(), btc), ("second".to_owned(), eth)].into();
        let roles = RolePlan::compile(&decl, &bindings).unwrap().unwrap();
        let gate = RoleGate::new(roles, vec![]);
        let mut bridge = VeloStrategyBridge::new(
            StrategyId::from("VELO-CANCEL-1"),
            gate.bridge_subscriptions(false, None)
                .plan(|_, _| MarketInputs::default()),
            VecSink::default(),
            VeloRiskGuard::in_memory(),
            BridgeTelemetry::default(),
        );
        let ctx = bridge.driver_context();
        let command = BufferedStrategyCommand::Leased {
            lease: gate.lease(btc, false, 1).unwrap(),
            command: Box::new(BufferedStrategyCommand::CancelAllOwnedOrders),
        };
        assert_eq!(command.target_instrument(btc), None);
        let admitted = ctx
            .admit(command, |_, _| panic!("cancel needs no price"))
            .unwrap();
        let first = admitted.cancel_for(btc).unwrap().ready(2);
        let second = admitted.cancel_for(eth).unwrap().ready(3);
        assert!(matches!(
            first.into_dispatch(ctx.risk_gate, btc).unwrap(),
            Some(BufferedStrategyCommand::CancelAllOrders { instrument_id }) if instrument_id == btc
        ));
        gate.position_changed(btc);
        assert!(second.into_dispatch(ctx.risk_gate, btc).unwrap().is_none());
    }
}
