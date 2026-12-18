//! Unified Nautilus [`Strategy`] + [`DataActor`] bridge (`VeloStrategyBridge`) shared
//! across Live, Paper, Backtest, and Opt.

use std::{
    cell::RefCell,
    collections::{HashMap, VecDeque},
    fmt, io,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use nautilus_common::{
    actor::{DataActor, DataActorNative},
    cache::Cache,
};
use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    data::{
        Bar, Data, FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, OrderBookDeltas,
        QuoteTick, TradeTick,
    },
    enums::{BookAction, BookType, OrderStatus, TimeInForce},
    events::{
        OrderAccepted, OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDenied,
        OrderEventAny, OrderExpired, OrderFilled, OrderModifyDenied, OrderModifyRejected,
        OrderPendingUpdate, OrderRejected, OrderSubmitted, OrderTriggered, OrderUpdated,
        PositionChanged, PositionClosed, PositionOpened,
    },
    identifiers::{ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId},
    instruments::Instrument,
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{BatchModifyOrder, Strategy, StrategyConfig, StrategyCore},
};
use rust_decimal::prelude::ToPrimitive;
use tokio::sync::{Notify, mpsc, oneshot};
use velo_command::{
    protocol::CommandError,
    strategy::{BookSnapshot, MarkFundingEvent, StrategyExecutionEvent},
    strategy_step::{InputGap, StepBatch},
};

use crate::{
    backtest_strategy_core::order_to_status_report,
    manual_desk::{ManualActionAck, ManualDeskWaiters, ManualOrderAck},
    risk_guard::{
        OrderBookFreshness, ProposedRiskOrder, VeloRiskGuard, extract_opening_price_checks,
    },
    role_gate::DispatchLease,
};

mod subscriptions;
use subscriptions::Stream;
pub use subscriptions::{BridgeSubscriptions, MarketInputs, SubscriptionPlan};

pub const DEFAULT_MAILBOX_TRADE_CAPACITY: usize = 1_024;
pub const DEFAULT_MAILBOX_BAR_CAPACITY: usize = 4_096;
pub const DEFAULT_BOOK_SNAPSHOT_DEPTH: usize = 20;

/// A single arrival-ordered ingress for execution and market events. Overflow
/// invalidates the running instance on the producer before any new action.
#[derive(Debug)]
struct StrictOrdered {
    epoch: Arc<AtomicU64>,
    generation: u64,
    revision: Arc<AtomicU64>,
    paused: AtomicBool,
    changed: Notify,
    queue: Mutex<OrderedQueue>,
    conflation: Option<QuotePolicy>,
    last_version: AtomicU64,
    last_lag_ns: AtomicU64,
    last_depth: AtomicU64,
    execution_callbacks: bool,
}

#[derive(Debug, Default)]
struct OrderedQueue {
    frames: VecDeque<(std::time::Instant, u64, StepBatch)>,
    seq: u64,
    merge_tail: Option<u64>,
}

type MarketGeneration = Arc<dyn Fn() -> Option<u64> + Send + Sync>;

struct QuotePolicy {
    strategy: StrategyId,
    audit: crate::AuditLog,
    generation: Option<MarketGeneration>,
}

impl fmt::Debug for QuotePolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuotePolicy")
            .field("strategy", &self.strategy)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Delivery {
    Queued,
    Merged,
    Dropped,
}

impl OrderedQueue {
    fn try_merge(
        &mut self,
        policy: &QuotePolicy,
        generation: u64,
        version: u64,
        next: &StepBatch,
    ) -> bool {
        let connection = policy.generation.as_ref().map_or(Some(0), |read| read());
        let previous = std::mem::replace(&mut self.merge_tail, connection);
        if previous.is_none() || connection != previous {
            return false;
        }
        let Some((_, visible, tail)) = self.frames.back() else {
            return false;
        };
        // Ordered producers enqueue one event per frame. The paired book
        // belongs exclusively to that quote and is replaced atomically.
        let ([before], [after]) = (&tail.quotes[..], &next.quotes[..]) else {
            return false;
        };
        if *visible != version
            || before.instrument_id != after.instrument_id
            || after.ts_event < before.ts_event
        {
            return false;
        }
        policy
            .audit
            .try_record(crate::AuditRecord::now(crate::AuditEvent::QuoteConflated {
                strategy_id: policy.strategy.to_string(),
                generation,
                instrument_id: after.instrument_id.to_string(),
                from_seq: self.seq - 1,
                to_seq: self.seq,
                from_ns: before.ts_event.as_u64(),
                to_ns: after.ts_event.as_u64(),
                state_version: version,
            }))
    }
}

impl StrictOrdered {
    fn revoke(&self) {
        let _ = self.epoch.compare_exchange(
            self.generation,
            self.generation.wrapping_add(1),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.changed.notify_one();
    }
    fn expired(queue: &VecDeque<(std::time::Instant, u64, StepBatch)>) -> bool {
        queue
            .front()
            .is_some_and(|(queued, _, _)| queued.elapsed() >= std::time::Duration::from_secs(1))
    }
    fn push(&self, batch: StepBatch) -> Delivery {
        let mut queue = self.queue.lock().unwrap();
        if self.epoch.load(Ordering::Acquire) != self.generation {
            return Delivery::Dropped;
        }
        let version = self.revision.load(Ordering::Acquire);
        if self.paused.load(Ordering::Acquire) {
            if batch.bars.is_empty() && batch.gaps.is_empty() {
                return Delivery::Queued;
            }
            if queue.frames.len() >= DEFAULT_MAILBOX_BAR_CAPACITY {
                return Delivery::Dropped;
            }
        } else {
            if Self::expired(&queue.frames)
                || batch.book_deltas.iter().any(|d| d.deltas.len() > 8192)
            {
                self.revoke();
                return Delivery::Dropped;
            }
            queue.seq += 1;
            if let Some(policy) = &self.conflation
                && !batch.quotes.is_empty()
                && queue.try_merge(policy, self.generation, version, &batch)
            {
                // Keep the oldest enqueue time so a stream cannot mask lag.
                queue.frames.back_mut().unwrap().2 = batch;
                return Delivery::Merged;
            }
            if queue.frames.len() >= 4096 {
                self.revoke();
                return Delivery::Dropped;
            }
        }
        if queue.frames.is_empty() {
            self.changed.notify_one();
        }
        queue
            .frames
            .push_back((std::time::Instant::now(), version, batch));
        Delivery::Queued
    }
    fn drain(&self, batch: &mut StepBatch) -> bool {
        let mut queue = self.queue.lock().unwrap();
        if Self::expired(&queue.frames) {
            self.revoke();
            queue.frames.clear();
            return false;
        }
        let Some((queued, version, frame)) = queue.frames.pop_front() else {
            return false;
        };
        self.last_lag_ns
            .store(queued.elapsed().as_nanos() as u64, Ordering::Relaxed);
        self.last_depth
            .store(1 + queue.frames.len() as u64, Ordering::Relaxed);
        self.last_version.store(version, Ordering::Release);
        *batch = frame;
        true
    }
}
#[derive(Debug)]
struct MailboxInner {
    latest_quotes: Vec<Option<QuoteTick>>,
    latest_books: Vec<Option<Box<OrderBookDeltas>>>,
    latest_book_snapshots: Vec<Option<BookSnapshot>>,
    latest_mark_funding: Vec<Option<MarkFundingEvent>>,
    trades: VecDeque<TradeTick>,
    bars: VecDeque<Bar>,
    gaps: Vec<(InstrumentId, InputGap)>,
}

/// Conflated market mailbox: latest quotes/books/snapshots/mark_funding overwrite per-instrument
/// slots in O(1) under a single lock, while ordered trades and bars use bounded FIFO queues.
#[derive(Debug)]
pub struct MarketMailbox {
    ordered: Option<StrictOrdered>,
    instruments: Vec<InstrumentId>,
    inner: Mutex<MailboxInner>,
    trade_capacity: usize,
    bar_capacity: usize,
    notify: Notify,
    pub conflated_quotes: AtomicU64,
    pub conflated_books: AtomicU64,
    pub dropped_trades: AtomicU64,
    pub dropped_bars: AtomicU64,
}

impl MarketMailbox {
    pub fn strict_ordered(
        instruments: Vec<InstrumentId>,
        epoch: Arc<AtomicU64>,
        generation: u64,
        revision: Arc<AtomicU64>,
        execution_callbacks: bool,
    ) -> Arc<Self> {
        let mut mailbox = Self::new(instruments);
        Arc::get_mut(&mut mailbox).unwrap().ordered = Some(StrictOrdered {
            changed: Notify::new(),
            epoch,
            generation,
            revision,
            execution_callbacks,
            paused: AtomicBool::new(false),
            queue: Mutex::default(),
            conflation: None,
            last_version: AtomicU64::new(0),
            last_lag_ns: AtomicU64::new(0),
            last_depth: AtomicU64::new(0),
        });
        mailbox
    }
    /// Configure before publishing the mailbox to the bridge.
    pub fn enable_quote_conflation(
        self: &mut Arc<Self>,
        strategy: StrategyId,
        audit: crate::AuditLog,
        generation: Option<MarketGeneration>,
    ) -> io::Result<()> {
        let ordered = Arc::get_mut(self)
            .and_then(|m| m.ordered.as_mut())
            .ok_or_else(|| io::Error::other("Quote policy requires an unshared ordered mailbox"))?;
        ordered.conflation = Some(QuotePolicy {
            strategy,
            audit,
            generation,
        });
        Ok(())
    }
    /// Freeze the current tail before draining up to a parameter change.
    pub fn seal_pending(&self) -> usize {
        self.ordered.as_ref().map_or(0, |o| {
            let mut q = o.queue.lock().unwrap();
            q.merge_tail = None;
            q.frames.len()
        })
    }
    pub fn set_paused(&self, paused: bool) {
        if let Some(ordered) = &self.ordered {
            let mut queue = ordered.queue.lock().unwrap();
            queue.merge_tail = None;
            ordered.paused.store(paused, Ordering::Release);
            if paused {
                queue
                    .frames
                    .retain(|(_, _, frame)| !frame.bars.is_empty() || !frame.gaps.is_empty());
            } else {
                let resumed = std::time::Instant::now();
                for (queued, _, _) in queue.frames.iter_mut() {
                    *queued = resumed;
                }
                ordered.changed.notify_one();
            }
        }
    }
    /// Independent of the worker request/reply loop. An idle producer must not
    /// leave an expired queue undetected while a callback is in a cold query.
    pub async fn wait_for_overload(&self) {
        let Some(o) = &self.ordered else {
            return std::future::pending().await;
        };
        loop {
            let next = {
                let q = o.queue.lock().unwrap();
                if o.epoch.load(Ordering::Acquire) != o.generation {
                    return;
                }
                if o.paused.load(Ordering::Acquire) {
                    None
                } else {
                    if StrictOrdered::expired(&q.frames) {
                        o.revoke();
                        return;
                    }
                    q.frames
                        .front()
                        .map(|(t, _, _)| *t + std::time::Duration::from_secs(1))
                }
            };
            if let Some(deadline) = next {
                tokio::select! {
                  _=o.changed.notified()=>{},
                  _=tokio::time::sleep_until(deadline.into())=>{},
                }
            } else {
                o.changed.notified().await;
            }
        }
    }
    pub fn depth(&self) -> usize {
        self.ordered
            .as_ref()
            .map_or(0, |q| q.queue.lock().unwrap().frames.len())
    }
    pub fn frame_backlog(&self) -> Option<(std::time::Duration, u64)> {
        self.ordered.as_ref().map(|q| {
            (
                std::time::Duration::from_nanos(q.last_lag_ns.load(Ordering::Relaxed)),
                q.last_depth.load(Ordering::Relaxed),
            )
        })
    }
    pub fn frame_version(&self) -> Option<u64> {
        self.ordered
            .as_ref()
            .map(|q| q.last_version.load(Ordering::Acquire))
    }
    fn enqueue(&self, batch: StepBatch) -> bool {
        let dropped = self.ordered.as_ref().unwrap().push(batch) == Delivery::Dropped;
        self.notify.notify_one();
        dropped
    }
    /// Timers must not jump ahead of an earlier quote while the worker is busy.
    /// Returns true on failed delivery.
    pub fn push_timer(&self, now_ms: u64) -> bool {
        self.ordered.is_none()
            || self.enqueue(StepBatch {
                timer_now_ms: Some(now_ms),
                ..StepBatch::default()
            })
    }

    pub fn push_execution(&self, event: StrategyExecutionEvent) {
        if self.ordered.as_ref().is_some_and(|q| q.execution_callbacks) {
            self.enqueue(StepBatch {
                execution_events: vec![event],
                ..Default::default()
            });
        } else {
            self.seal_pending();
        }
    }
    #[must_use]
    pub fn new(instruments: Vec<InstrumentId>) -> Arc<Self> {
        Self::with_capacities(
            instruments,
            DEFAULT_MAILBOX_TRADE_CAPACITY,
            DEFAULT_MAILBOX_BAR_CAPACITY,
        )
    }

    #[must_use]
    pub fn with_capacities(
        instruments: Vec<InstrumentId>,
        trade_capacity: usize,
        bar_capacity: usize,
    ) -> Arc<Self> {
        let n = instruments.len().max(1);
        Arc::new(Self {
            ordered: None,
            instruments,
            inner: Mutex::new(MailboxInner {
                latest_quotes: vec![None; n],
                latest_books: vec![None; n],
                latest_book_snapshots: vec![None; n],
                latest_mark_funding: vec![None; n],
                trades: VecDeque::with_capacity(trade_capacity.min(1024)),
                bars: VecDeque::with_capacity(bar_capacity.min(256)),
                gaps: Vec::new(),
            }),
            trade_capacity: trade_capacity.max(1),
            bar_capacity: bar_capacity.max(1),
            notify: Notify::new(),
            conflated_quotes: AtomicU64::new(0),
            conflated_books: AtomicU64::new(0),
            dropped_trades: AtomicU64::new(0),
            dropped_bars: AtomicU64::new(0),
        })
    }

    fn index(&self, id: InstrumentId) -> Option<usize> {
        self.instruments.iter().position(|x| *x == id)
    }

    /// Legacy callers use true for a replaced or undeliverable quote.
    pub fn push_quote(&self, quote: QuoteTick) -> bool {
        self.deliver_quote(quote) != Delivery::Queued
    }

    fn deliver_quote(&self, quote: QuoteTick) -> Delivery {
        let Some(idx) = self.index(quote.instrument_id) else {
            return Delivery::Queued;
        };
        if let Some(ordered) = &self.ordered {
            let snap = self.inner.lock().unwrap().latest_book_snapshots[idx]
                .take()
                .unwrap_or_else(|| BookSnapshot {
                    instrument_id: quote.instrument_id,
                    bids: vec![(quote.bid_price.as_f64(), quote.bid_size.as_f64())],
                    asks: vec![(quote.ask_price.as_f64(), quote.ask_size.as_f64())],
                    ts_ms: quote.ts_event.as_millis(),
                });
            let result = ordered.push(StepBatch {
                quotes: vec![quote],
                book_snapshots: vec![snap],
                ..Default::default()
            });
            if result == Delivery::Merged {
                self.conflated_quotes.fetch_add(1, Ordering::Relaxed);
            }
            self.notify.notify_one();
            return result;
        }
        let conflated = self.inner.lock().unwrap().latest_quotes[idx]
            .replace(quote)
            .is_some();
        if conflated {
            self.conflated_quotes.fetch_add(1, Ordering::Relaxed);
        }
        self.notify.notify_one();
        if conflated {
            Delivery::Merged
        } else {
            Delivery::Queued
        }
    }

    pub fn push_book_deltas(&self, mut deltas: OrderBookDeltas) -> anyhow::Result<bool> {
        let Some(idx) = self.index(deltas.instrument_id) else {
            return Ok(false);
        };
        if self.ordered.is_some() {
            let snapshot = self.inner.lock().unwrap().latest_book_snapshots[idx].take();
            return Ok(self.enqueue(StepBatch {
                book_deltas: vec![deltas],
                book_snapshots: snapshot.into_iter().collect(),
                ..Default::default()
            }));
        }
        let mut inner = self.inner.lock().unwrap();
        let slot = &mut inner.latest_books[idx];
        // Only a full reset supersedes earlier changes. Bound the accumulated
        // raw updates and surface overload rather than publish a broken chain.
        let reset = deltas
            .deltas
            .iter()
            .rposition(|d| d.action == nautilus_model::enums::BookAction::Clear);
        let count = if let Some(i) = reset {
            deltas.deltas.drain(..i);
            deltas.deltas.len()
        } else {
            deltas.deltas.len() + slot.as_ref().map_or(0, |p| p.deltas.len())
        };
        anyhow::ensure!(
            count <= 8192,
            "book delta backlog exceeded for {}",
            deltas.instrument_id
        );
        let conflated = slot.is_some();
        if reset.is_none()
            && let Some(prev) = slot.as_mut()
        {
            prev.deltas.append(&mut deltas.deltas);
            prev.ts_event = deltas.ts_event;
            prev.ts_init = deltas.ts_init;
            prev.flags = deltas.flags;
            prev.sequence = deltas.sequence;
        } else {
            *slot = Some(Box::new(deltas));
        }
        drop(inner);
        if conflated {
            self.conflated_books.fetch_add(1, Ordering::Relaxed);
        }
        self.notify.notify_one();
        Ok(conflated)
    }

    fn invalidate_book(&self, id: InstrumentId) {
        let Some(idx) = self.index(id) else { return };
        let mut inner = self.inner.lock().unwrap();
        inner.latest_books[idx] = None;
        inner.latest_book_snapshots[idx] = None;
        let gap = (id, InputGap::BookDeltas);
        if self.ordered.is_some() {
            drop(inner);
            self.enqueue(StepBatch {
                gaps: vec![gap],
                ..Default::default()
            });
        } else {
            if !inner.gaps.contains(&gap) {
                inner.gaps.push(gap);
            }
            self.notify.notify_one();
        }
    }

    pub fn push_book_snapshot(&self, snapshot: BookSnapshot) {
        if let Some(idx) = self.index(snapshot.instrument_id) {
            self.inner.lock().unwrap().latest_book_snapshots[idx] = Some(snapshot);
        }
    }

    pub fn push_mark_funding(&self, ev: MarkFundingEvent) {
        if let Some(idx) = self.index(ev.instrument_id) {
            if self.ordered.is_some() {
                self.enqueue(StepBatch {
                    mark_funding: vec![ev],
                    ..Default::default()
                });
                return;
            }
            self.inner.lock().unwrap().latest_mark_funding[idx] = Some(ev);
            self.notify.notify_one();
        }
    }

    pub fn push_trade(&self, trade: TradeTick) -> bool {
        if self.ordered.is_some() {
            return self.enqueue(StepBatch {
                trades: vec![trade],
                ..Default::default()
            });
        }
        let dropped = {
            let mut inner = self.inner.lock().unwrap();
            let full = inner.trades.len() >= self.trade_capacity;
            if full {
                inner.trades.pop_front();
                inner.gaps.push((trade.instrument_id, InputGap::Trade));
            }
            inner.trades.push_back(trade);
            full
        };
        if dropped {
            self.dropped_trades.fetch_add(1, Ordering::Relaxed);
        }
        self.notify.notify_one();
        dropped
    }

    pub fn push_bar(&self, bar: Bar) -> bool {
        if self.ordered.is_some() {
            return self.enqueue(StepBatch {
                bars: vec![bar],
                ..Default::default()
            });
        }
        let dropped = {
            let mut inner = self.inner.lock().unwrap();
            if inner.bars.len() >= self.bar_capacity {
                inner
                    .gaps
                    .push((bar.instrument_id(), InputGap::Bar(bar.bar_type)));
                true
            } else {
                inner.bars.push_back(bar);
                false
            }
        };
        if dropped {
            self.dropped_bars.fetch_add(1, Ordering::Relaxed);
        }
        self.notify.notify_one();
        dropped
    }

    pub fn drain_into_batch(&self, batch: &mut StepBatch) -> bool {
        if let Some(q) = &self.ordered {
            return q.drain(batch);
        }
        let mut guard = self.inner.lock().unwrap();
        let inner = &mut *guard;
        let mut any = false;
        for slot in &mut inner.latest_mark_funding {
            if let Some(v) = slot.take() {
                batch.mark_funding.push(v);
                any = true;
            }
        }
        for (snap_slot, quote_slot) in inner
            .latest_book_snapshots
            .iter_mut()
            .zip(inner.latest_quotes.iter_mut())
        {
            let quote = quote_slot.take();
            if let Some(s) = snap_slot.take() {
                batch.book_snapshots.push(s);
                any = true;
            } else if let Some(q) = quote {
                batch.book_snapshots.push(BookSnapshot {
                    instrument_id: q.instrument_id,
                    bids: vec![(q.bid_price.as_f64(), q.bid_size.as_f64())],
                    asks: vec![(q.ask_price.as_f64(), q.ask_size.as_f64())],
                    ts_ms: q.ts_event.as_u64() / 1_000_000,
                });
                any = true;
            }
            if let Some(q) = quote {
                batch.quotes.push(q);
                any = true;
            }
        }
        for slot in &mut inner.latest_books {
            if let Some(d) = slot.take() {
                batch.book_deltas.push(*d);
                any = true;
            }
        }
        if !inner.trades.is_empty() {
            batch.trades.extend(inner.trades.drain(..));
            any = true;
        }
        if !inner.bars.is_empty() {
            batch.bars.extend(inner.bars.drain(..));
            any = true;
        }
        if !inner.gaps.is_empty() {
            batch.gaps.append(&mut inner.gaps);
            any = true;
        }
        any
    }

    /// Clears ephemeral quote/book/trade slots on resume while preserving closed bar continuity.
    pub fn clear(&self) {
        self.set_paused(false);
        let mut inner = self.inner.lock().unwrap();
        inner.latest_quotes.iter_mut().for_each(|s| *s = None);
        inner.latest_books.iter_mut().for_each(|s| *s = None);
        inner
            .latest_book_snapshots
            .iter_mut()
            .for_each(|s| *s = None);
        inner.latest_mark_funding.iter_mut().for_each(|s| *s = None);
        inner.trades.clear();
        inner.gaps.clear();
    }

    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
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

#[derive(Clone, Debug)]
pub struct BacktestCommandRejection {
    pub instrument_id: InstrumentId,
    pub client_order_ids: Vec<ClientOrderId>,
    pub error: CommandError,
}

#[derive(Clone, Debug)]
pub struct BacktestStepInput {
    pub ts_event_ns: u64,
    pub execution_events: Vec<StrategyExecutionEvent>,
    pub rejected_commands: Vec<BacktestCommandRejection>,
    pub book_deltas: Option<Box<OrderBookDeltas>>,
    pub book_snapshot: Option<BookSnapshot>,
    pub quote: Option<QuoteTick>,
    pub trade: Option<TradeTick>,
    pub bar: Option<Bar>,
    pub mark_funding: Option<MarkFundingEvent>,
    pub timer_now_ms: Option<u64>,
}

pub type BacktestActionReceipt = Arc<std::sync::OnceLock<Result<(), CommandError>>>;

#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "Keep buffered strategy commands source-compatible"
)]
pub enum BufferedStrategyCommand {
    SubmitOrder {
        order: OrderAny,
        position_id: Option<PositionId>,
        params: Option<Params>,
        risk: Vec<ProposedRiskOrder>,
    },
    SubmitOrderList {
        orders: Vec<OrderAny>,
        position_id: Option<PositionId>,
        params: Option<Params>,
        risk: Vec<ProposedRiskOrder>,
    },
    CancelOrder {
        receipt: BacktestActionReceipt,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
    },
    CancelAllOrders {
        instrument_id: InstrumentId,
    },
    CancelAllOwnedOrders,
    Leased {
        lease: DispatchLease,
        command: Box<BufferedStrategyCommand>,
    },
    BatchModify {
        instrument_id: InstrumentId,
        updates: Vec<BatchModifyOrder>,
    },
    ModifyOrder {
        receipt: BacktestActionReceipt,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        quantity: Option<Quantity>,
        price: Option<Price>,
        trigger_price: Option<Price>,
    },
}

#[derive(Clone, Debug, Default)]
pub struct BacktestStepOutput {
    pub commands: Vec<BufferedStrategyCommand>,
    pub faulted: Option<String>,
}

pub trait BacktestStepHandler: 'static {
    /// Synchronous consumers can defer materializing depth until the quote is read.
    fn needs_quote_snapshot(&self) -> bool {
        true
    }

    fn warmup(&mut self, _data: &Data) -> io::Result<()> {
        Ok(())
    }
    fn open_trading_window(&mut self) -> io::Result<()> {
        Ok(())
    }
    fn on_step(&mut self, input: BacktestStepInput) -> BacktestStepOutput;
    fn on_step_with_cache(
        &mut self,
        input: BacktestStepInput,
        _cache: &Cache,
    ) -> BacktestStepOutput {
        self.on_step(input)
    }
    fn take_startup_commands(&mut self) -> Vec<BufferedStrategyCommand> {
        Vec::new()
    }
    fn on_finish(&mut self, _trailing_exec_events: Vec<StrategyExecutionEvent>) {}
    fn on_finish_with_context(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        _trailing_rejections: Vec<BacktestCommandRejection>,
    ) {
        self.on_finish(trailing_exec_events);
    }
    fn on_finish_with_cache(
        &mut self,
        trailing_exec_events: Vec<StrategyExecutionEvent>,
        trailing_rejections: Vec<BacktestCommandRejection>,
        _cache: &Cache,
    ) -> Vec<BufferedStrategyCommand> {
        self.on_finish_with_context(trailing_exec_events, trailing_rejections);
        Vec::new()
    }
    fn poll_controls(&mut self, _cache: &Cache, _ts_ns: u64) -> BacktestStepOutput {
        BacktestStepOutput::default()
    }
    fn is_paused(&self) -> bool {
        false
    }
}

pub trait BacktestStepHandlerFactory: Send + 'static {
    fn configure_market_streams(&mut self, _streams: Arc<crate::backtest_host::MarketStreams>) {}

    fn build_on_engine_thread(
        self: Box<Self>,
        cache_rc: Rc<RefCell<Cache>>,
    ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)>;
    fn build_on_engine_thread_with_stop_flag(
        self: Box<Self>,
        cache_rc: Rc<RefCell<Cache>>,
        _stop_flag: Arc<AtomicBool>,
    ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)> {
        self.build_on_engine_thread(cache_rc)
    }
    fn abort_startup(self: Box<Self>) {}
}

#[derive(Clone, Default)]
pub struct BridgeTelemetry {
    pub metrics: Arc<crate::strategy_metrics::RunMetrics>,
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

/// Single-threaded waiter map for live strategy trade ACKs (`TradeResult`).
pub type BridgeLiveWaiters = ManualDeskWaiters;

pub struct ScheduledCommand {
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

pub enum BridgeMode {
    Live {
        mailbox: Arc<MarketMailbox>,
        exec_tx: Option<mpsc::UnboundedSender<StrategyExecutionEvent>>,
        waiters: BridgeLiveWaiters,
    },
    Backtest {
        handler: Box<dyn BacktestStepHandler>,
        startup_decision: Option<UnixNanos>,
        startup_orders: Box<HashMap<InstrumentId, (u64, Vec<BufferedStrategyCommand>)>>,
        delays: DispatchDelays,
        next_timer_ns: Option<u64>,
        next_frame_buffer: VecDeque<ScheduledCommand>,
        pending_deltas: Box<HashMap<(InstrumentId, u64), Box<OrderBookDeltas>>>,
        quote_frames: VecDeque<(InstrumentId, u64)>,
        pending_exec_events: Vec<StrategyExecutionEvent>,
        pending_command_rejections: Vec<BacktestCommandRejection>,
        faulted: bool,
    },
}

/// Unified Nautilus [`Strategy`] + [`DataActor`] bridge for TS strategies.
pub struct VeloStrategyBridge {
    core: StrategyCore,
    strategy_id: StrategyId,
    plan: SubscriptionPlan,
    warming_up: bool,
    started: bool,
    mode: BridgeMode,
    risk_gate: VeloRiskGuard,
    telemetry: BridgeTelemetry,
    mark_funding_state: HashMap<InstrumentId, MarkFundingEvent>,
    pending_backtest_mark_funding: HashMap<InstrumentId, MarkFundingEvent>,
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
    pub fn new_live(
        strategy_id: StrategyId,
        subscriptions: BridgeSubscriptions,
        mailbox: Arc<MarketMailbox>,
        exec_tx: impl Into<Option<mpsc::UnboundedSender<StrategyExecutionEvent>>>,
        waiters: BridgeLiveWaiters,
        risk_gate: VeloRiskGuard,
        telemetry: BridgeTelemetry,
    ) -> Self {
        Self::new_live_with_plan(
            strategy_id,
            subscriptions.with_quote_depth(),
            mailbox,
            exec_tx,
            waiters,
            risk_gate,
            telemetry,
        )
    }

    #[must_use]
    pub fn new_live_with_plan(
        strategy_id: StrategyId,
        plan: SubscriptionPlan,
        mailbox: Arc<MarketMailbox>,
        exec_tx: impl Into<Option<mpsc::UnboundedSender<StrategyExecutionEvent>>>,
        waiters: BridgeLiveWaiters,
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
            warming_up: false,
            started: false,
            mode: BridgeMode::Live {
                mailbox,
                exec_tx: exec_tx.into(),
                waiters,
            },
            risk_gate,
            telemetry,
            mark_funding_state: HashMap::new(),
            pending_backtest_mark_funding: HashMap::new(),
        }
    }

    #[must_use]
    pub fn new_backtest(
        strategy_id: StrategyId,
        subscriptions: BridgeSubscriptions,
        handler: Box<dyn BacktestStepHandler>,
        latency_ms: u64,
        risk_gate: VeloRiskGuard,
        telemetry: BridgeTelemetry,
    ) -> Self {
        Self::new_backtest_with_delays(
            strategy_id,
            subscriptions.with_l2_frames(),
            handler,
            DispatchDelays::new(latency_ms, latency_ms),
            risk_gate,
            telemetry,
        )
    }

    pub(crate) fn new_backtest_with_delays(
        strategy_id: StrategyId,
        plan: SubscriptionPlan,
        handler: Box<dyn BacktestStepHandler>,
        delays: DispatchDelays,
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
            warming_up: false,
            started: false,
            mode: BridgeMode::Backtest {
                handler,
                startup_decision: Some(UnixNanos::default()),
                startup_orders: Box::default(),
                delays,
                next_timer_ns: None,
                next_frame_buffer: VecDeque::new(),
                pending_deltas: Box::default(),
                quote_frames: VecDeque::new(),
                pending_exec_events: Vec::new(),
                pending_command_rejections: Vec::new(),
                faulted: false,
            },
            risk_gate,
            telemetry,
            mark_funding_state: HashMap::new(),
            pending_backtest_mark_funding: HashMap::new(),
        }
    }

    #[must_use]
    pub const fn strategy_id(&self) -> StrategyId {
        self.strategy_id
    }

    fn should_log_drop(count: u64) -> bool {
        count == 1 || count.is_power_of_two() || count.is_multiple_of(1_000)
    }

    fn record_market_event_drop(&self, kind: &'static str) {
        let total = self
            .telemetry
            .market_events_dropped
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if Self::should_log_drop(total) {
            eprintln!(
                "velod bridge: strategy {} dropped {kind} due to backpressure (market_events_dropped={total})",
                self.strategy_id
            );
        }
    }

    fn record_bar_drop(&self) {
        let bars = self.telemetry.bars_dropped.fetch_add(1, Ordering::Relaxed) + 1;
        let total = self
            .telemetry
            .market_events_dropped
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if Self::should_log_drop(bars) {
            eprintln!(
                "velod bridge: strategy {} dropped closed bar due to backpressure (bars_dropped={bars}, market_events_dropped={total})",
                self.strategy_id
            );
        }
    }

    pub(crate) fn begin_warmup(&mut self) {
        self.warming_up = true;
    }

    // Warm-up consumes the native event order too. Pre-reading a batch would
    // feed later ticks to indicators before the timer that closes a short bar.
    fn warm_input(&mut self, event: &Data) -> anyhow::Result<()> {
        if let BridgeMode::Backtest { handler, .. } = &mut self.mode {
            handler.warmup(event)?;
        }
        Ok(())
    }

    pub(crate) fn open_trading_window(&mut self, start: UnixNanos) -> io::Result<()> {
        self.drain_committed_startup_commands();
        self.start_handler_at(start)?;
        if self.warming_up {
            self.warming_up = false;
            self.drain_committed_startup_commands();
        }
        Ok(())
    }

    pub(crate) fn start_handler_at(&mut self, start: UnixNanos) -> io::Result<()> {
        if let BridgeMode::Backtest {
            handler,
            startup_decision,
            ..
        } = &mut self.mode
        {
            handler.open_trading_window()?;
            *startup_decision = Some(start);
        }
        Ok(())
    }

    pub(crate) fn stage_quote_frames(&mut self, frames: &[(InstrumentId, u64)]) {
        if self.plan.strategy.book_deltas
            && let BridgeMode::Backtest {
                quote_frames,
                pending_deltas,
                ..
            } = &mut self.mode
        {
            pending_deltas.clear();
            quote_frames.clear();
            quote_frames.extend(
                frames
                    .iter()
                    .copied()
                    .filter(|(id, _)| self.plan.inputs(*id).is_some_and(|i| i.book_deltas)),
            );
        }
    }

    fn should_deliver_execution_event(&self) -> bool {
        !matches!(&self.mode, BridgeMode::Backtest { faulted: true, .. })
    }

    fn live_waiters(&self, op: &str) -> anyhow::Result<BridgeLiveWaiters> {
        match &self.mode {
            BridgeMode::Live { waiters, .. } => Ok(waiters.clone()),
            BridgeMode::Backtest { .. } => anyhow::bail!("{op} is only valid in BridgeMode::Live"),
        }
    }

    fn owns_order(&self, id: InstrumentId, cid: ClientOrderId) -> bool {
        self.plan.inputs(id).is_some()
            && DataActorNative::cache_rc(self)
                .borrow()
                .order(&cid)
                .is_some_and(|o| o.instrument_id() == id && o.strategy_id() == self.strategy_id)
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

    pub fn submit_strategy_order(
        &mut self,
        order: OrderAny,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<oneshot::Receiver<ManualOrderAck>> {
        let cid = order.client_order_id();
        let waiters = self.live_waiters("submit_strategy_order")?;
        let rx = waiters.register_order(cid);
        if let Err(err) = Strategy::submit_order(self, order, position_id, client_id, params) {
            waiters.resolve_order(
                &cid,
                ManualOrderAck::Denied {
                    client_order_id: cid,
                    reason: err.to_string(),
                },
            );
            self.risk_gate.release(&cid);
            return Err(err);
        }
        Ok(rx)
    }

    pub fn submit_strategy_order_list(
        &mut self,
        orders: Vec<OrderAny>,
        position_id: Option<PositionId>,
        client_id: Option<ClientId>,
        params: Option<Params>,
    ) -> anyhow::Result<Vec<(ClientOrderId, oneshot::Receiver<ManualOrderAck>)>> {
        let waiters = self.live_waiters("submit_strategy_order_list")?;
        let cids: Vec<ClientOrderId> = orders.iter().map(Order::client_order_id).collect();
        let receivers = cids
            .iter()
            .map(|&cid| (cid, waiters.register_order(cid)))
            .collect();
        if let Err(err) = Strategy::submit_order_list(self, orders, position_id, client_id, params)
        {
            for cid in &cids {
                waiters.resolve_order(
                    cid,
                    ManualOrderAck::Denied {
                        client_order_id: *cid,
                        reason: err.to_string(),
                    },
                );
                self.risk_gate.release(cid);
            }
            return Err(err);
        }
        Ok(receivers)
    }

    pub fn cancel_strategy_order(
        &mut self,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let waiters = self.live_waiters("cancel_strategy_order")?;
        anyhow::ensure!(
            self.owns_order(instrument_id, client_order_id),
            "Order outside the strategy binding"
        );
        let rx = waiters.register_cancel(client_order_id);
        Strategy::cancel_order(self, client_order_id, client_id, None)?;
        Ok(rx)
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

    pub fn modify_strategy_order(
        &mut self,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        quantity: Option<Quantity>,
        price: Option<Price>,
        trigger_price: Option<Price>,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<oneshot::Receiver<ManualActionAck>> {
        let waiters = self.live_waiters("modify_strategy_order")?;
        anyhow::ensure!(
            self.owns_order(instrument_id, client_order_id),
            "Order outside the strategy binding"
        );
        let rx = waiters.try_register_modify(client_order_id)?;
        if let Err(err) = Strategy::modify_order(
            self,
            client_order_id,
            quantity,
            price,
            trigger_price,
            client_id,
            None,
        ) {
            waiters.cancel_modify(&client_order_id);
            return Err(err);
        }
        Ok(rx)
    }

    fn dispatch_backtest_action(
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

    fn build_order_report(&self, client_order_id: ClientOrderId) -> Option<OrderStatusReport> {
        let cache = DataActorNative::cache_rc(self);
        let cache = cache.borrow();
        let order = cache.order(&client_order_id)?;
        order_to_status_report(&order, order.account_id()?)
    }

    fn cleanup_terminal(&self, client_order_id: &ClientOrderId) {
        if matches!(self.mode, BridgeMode::Live { .. }) {
            self.telemetry.metrics.finish(client_order_id, false);
        }
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.release(client_order_id);
        }
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_modify(
                client_order_id,
                ManualActionAck::Rejected(
                    "Order reached terminal state while modify was pending".to_owned(),
                ),
            );
        }
    }

    fn push_execution_event(&mut self, event: StrategyExecutionEvent) {
        if !self.should_deliver_execution_event() {
            return;
        }
        self.telemetry
            .execution_events_seen
            .fetch_add(1, Ordering::Relaxed);
        match &mut self.mode {
            BridgeMode::Live {
                mailbox, exec_tx, ..
            } => {
                if let Some(tx) = exec_tx {
                    let _ = tx.send(event);
                } else {
                    mailbox.push_execution(event);
                }
            }
            BridgeMode::Backtest {
                pending_exec_events,
                faulted: false,
                ..
            } => pending_exec_events.push(event),
            BridgeMode::Backtest { .. } => {}
        }
    }

    fn push_backtest_rejection(
        &mut self,
        instrument_id: InstrumentId,
        client_order_ids: Vec<ClientOrderId>,
        error: CommandError,
    ) {
        if let BridgeMode::Backtest {
            pending_command_rejections,
            ..
        } = &mut self.mode
        {
            pending_command_rejections.push(BacktestCommandRejection {
                instrument_id,
                client_order_ids,
                error,
            });
        }
    }

    #[must_use]
    pub fn is_backtest_paused(&self) -> bool {
        matches!(&self.mode, BridgeMode::Backtest { handler, faulted, .. } if *faulted || handler.is_paused())
    }

    fn drain_committed_startup_commands(&mut self) {
        let (decision, commands) = match &mut self.mode {
            BridgeMode::Backtest {
                handler,
                startup_decision,
                faulted: false,
                ..
            } => {
                let Some(d) = startup_decision.take() else {
                    return;
                };
                (d, handler.take_startup_commands())
            }
            _ => return,
        };
        // A warmed or dynamically attached strategy can already have a visible
        // quote. Only cold starts wait for the first book of the target symbol.
        if commands.is_empty() {
            return;
        }
        let cache_rc = self.core.cache_rc();
        let mut ready = Vec::new();
        let BridgeMode::Backtest { startup_orders, .. } = &mut self.mode else {
            return;
        };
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
                    .map_or(self.plan.strategy.instrument_id, Order::instrument_id),
                BufferedStrategyCommand::ModifyOrder { instrument_id, .. }
                | BufferedStrategyCommand::BatchModify { instrument_id, .. }
                | BufferedStrategyCommand::CancelOrder { instrument_id, .. }
                | BufferedStrategyCommand::CancelAllOrders { instrument_id } => *instrument_id,
                _ => self.plan.strategy.instrument_id,
            };
            let cache = cache_rc.borrow();
            let ready_price = match self.plan.single_price(id) {
                Some(inputs) => inputs
                    .reference_price(&cache, id)
                    .is_some_and(|(_, ts)| ts <= decision.as_u64()),
                None => cache.quote(&id).is_some(),
            };
            if ready_price {
                ready.push(cmd);
                continue;
            }
            startup_orders
                .entry(id)
                .or_insert_with(|| (decision.as_u64(), Vec::new()))
                .1
                .push(cmd);
        }
        if !ready.is_empty() {
            self.enqueue_backtest_output(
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
        id: InstrumentId,
        now_ns: u64,
        deltas: Option<&OrderBookDeltas>,
    ) {
        let BridgeMode::Backtest {
            startup_orders,
            faulted: false,
            ..
        } = &mut self.mode
        else {
            return;
        };
        if startup_orders.is_empty() {
            return;
        }
        let Some((decision, commands)) = startup_orders.remove(&id) else {
            return;
        };
        self.enqueue_backtest_at(
            decision,
            BacktestStepOutput {
                commands,
                faulted: None,
            },
            Some((now_ns, deltas)),
        );
    }

    /// Phase A (`BridgeMode::Backtest`): flushes eligible commands from `next_frame_buffer`.
    fn flush_backtest_next_frame_buffer(
        &mut self,
        id: InstrumentId,
        current_ts_ns: u64,
        execution_ts_ns: u64,
        deltas: Option<&OrderBookDeltas>,
    ) {
        self.drain_committed_startup_commands();
        if self.is_backtest_paused() {
            return;
        }
        self.admit_startup_orders(id, current_ts_ns, deltas);
        let mut due = Vec::new();
        if let BridgeMode::Backtest {
            next_frame_buffer, ..
        } = &mut self.mode
        {
            // Use the price's event time for eligibility and the visibility
            // clock for dispatch checks. A late close cannot fill a newer order.
            let mut i = 0;
            while next_frame_buffer
                .get(i)
                .is_some_and(|f| f.eligible_ts_ns <= execution_ts_ns)
            {
                if next_frame_buffer[i].instrument_id == id {
                    due.push(next_frame_buffer.remove(i).unwrap());
                } else {
                    i += 1;
                }
            }
            self.telemetry
                .pending_unsubmitted_commands
                .store(next_frame_buffer.len() as u64, Ordering::Relaxed);
        }
        for scheduled in due {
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
                        continue;
                    }
                    BufferedStrategyCommand::BatchModify { updates, .. } => {
                        for u in updates {
                            self.risk_gate.withdraw_queued_amend(&u.0);
                        }
                        continue;
                    }
                    _ => (self.plan.strategy.instrument_id, Vec::new()),
                };
                for cid in &cids {
                    self.risk_gate.release(cid);
                }
                if !cids.is_empty() {
                    self.push_backtest_rejection(
                        inst,
                        cids,
                        if blocked {
                            CommandError::new("order_denied", "Order no longer allowed at dispatch")
                        } else {
                            CommandError::new(
                                "stale_dependency",
                                "Input lease expired before dispatch",
                            )
                        },
                    );
                }
                continue;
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
                    if let Err(err) = Strategy::submit_order(self, order, position_id, None, params)
                    {
                        eprintln!("velod bridge: backtest submit_order {cid} failed: {err}");
                        self.risk_gate.release(&cid);
                        self.push_backtest_rejection(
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
                    let cids: Vec<ClientOrderId> =
                        orders.iter().map(Order::client_order_id).collect();
                    if let Err(err) =
                        Strategy::submit_order_list(self, orders, position_id, None, params)
                    {
                        eprintln!("velod bridge: backtest submit_order_list failed: {err}");
                        for cid in &cids {
                            self.risk_gate.release(cid);
                        }
                        self.push_backtest_rejection(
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
                        self.dispatch_backtest_action(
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
                        eprintln!(
                            "velod bridge: backtest cancel_all_orders {instrument_id} failed: {err}"
                        );
                    }
                }
                BufferedStrategyCommand::CancelAllOwnedOrders => {
                    if let Err(err) = self.cancel_all_owned_strategy_orders(None) {
                        eprintln!("velod bridge: backtest cancel_all_owned_orders failed: {err}");
                    }
                }
                BufferedStrategyCommand::BatchModify {
                    instrument_id,
                    updates,
                } => {
                    let ids: Vec<_> = updates.iter().map(|u| u.0).collect();
                    if let Err(err) =
                        self.modify_strategy_orders_ff(instrument_id, updates, None, None)
                    {
                        for cid in &ids {
                            self.risk_gate.withdraw_queued_amend(cid);
                        }
                        self.push_backtest_rejection(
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
                            self.dispatch_backtest_action(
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
    }

    /// Phase B (`BridgeMode::Backtest`): reserves risk immediately and buffers commands for next frame.
    fn enqueue_backtest_output(&mut self, frame_ts_ns: u64, output: BacktestStepOutput) {
        self.enqueue_backtest_at(frame_ts_ns, output, None);
    }

    fn enqueue_backtest_at(
        &mut self,
        frame_ts_ns: u64,
        output: BacktestStepOutput,
        startup_visible: Option<(u64, Option<&OrderBookDeltas>)>,
    ) {
        if let Some(err) = output.faulted {
            *self.telemetry.fault.lock().unwrap() = Some(err);
            if let BridgeMode::Backtest {
                faulted,
                pending_deltas,
                pending_exec_events,
                pending_command_rejections,
                ..
            } = &mut self.mode
            {
                *faulted = true;
                pending_deltas.clear();
                pending_exec_events.clear();
                pending_command_rejections.clear();
            }
            self.release_buffered_backtest_reservations();
            self.telemetry
                .pending_unsubmitted_commands
                .store(0, Ordering::Relaxed);
            return;
        }
        let BridgeMode::Backtest {
            delays,
            faulted: false,
            ..
        } = &self.mode
        else {
            return;
        };
        let delays = *delays;
        for cmd in output.commands {
            let inner = unleased(&cmd);
            let eligible_ts_ns = delays.eligible(frame_ts_ns, is_submit(&cmd));
            let admit =
                |orders: &[OrderAny], params: Option<&Params>, risk: &[ProposedRiskOrder]| {
                    let cache_rc = DataActorNative::cache_rc(self);
                    let cache = cache_rc.borrow();
                    let id = orders
                        .first()
                        .ok_or_else(|| CommandError::new("invalid_argument", "Empty order batch"))?
                        .instrument_id();
                    let inst = cache.instrument(&id).ok_or_else(|| {
                        CommandError::new("instrument_required", "Unregistered instrument")
                    })?;
                    self.risk_gate.strategy_exit_position(
                        &cache,
                        self.strategy_id,
                        id,
                        None,
                        orders,
                    )?;
                    let book = self.backtest_price_guard(&cache, id, frame_ts_ns, startup_visible);
                    let checks = extract_opening_price_checks(orders, params, inst, book.quote);
                    self.risk_gate
                        .admit_with_price_guard(risk, &checks, Some(&book), orders.len())
                };
            let amend = |id: InstrumentId, updates: &[BatchModifyOrder]| {
                let cache_rc = DataActorNative::cache_rc(self);
                let cache = cache_rc.borrow();
                let book = self.backtest_price_guard(&cache, id, frame_ts_ns, startup_visible);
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
                self.risk_gate.check_strategy_amendments(
                    &cache,
                    self.strategy_id,
                    id,
                    None,
                    &legs,
                )?;
                self.risk_gate.admit_batch_amend(&legs, Some(&book))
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
                        .map_or(self.plan.strategy.instrument_id, Order::instrument_id),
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
                    self.risk_gate.admit_cancel(1),
                    *instrument_id,
                    vec![*client_order_id],
                ),
                BufferedStrategyCommand::CancelAllOrders { instrument_id } => {
                    (self.risk_gate.admit_cancel(1), *instrument_id, Vec::new())
                }
                BufferedStrategyCommand::CancelAllOwnedOrders => (
                    self.risk_gate.admit_cancel(1),
                    self.plan.strategy.instrument_id,
                    Vec::new(),
                ),
                _ => (Ok(()), self.plan.strategy.instrument_id, Vec::new()),
            };
            if let Err(err) = risk_check {
                eprintln!(
                    "velod bridge: backtest strategy {} command denied by VeloRiskGuard: {}",
                    self.strategy_id, err.message
                );
                self.push_backtest_rejection(cmd_inst, cmd_cids, err);
                continue;
            }
            if let BridgeMode::Backtest {
                next_frame_buffer, ..
            } = &mut self.mode
            {
                let halt_epoch = self.risk_gate.dispatch_epoch();
                let schedule = |queue: &mut VecDeque<ScheduledCommand>, instrument_id, command| {
                    let index = queue.partition_point(|c| c.eligible_ts_ns <= eligible_ts_ns);
                    queue.insert(
                        index,
                        ScheduledCommand {
                            instrument_id,
                            eligible_ts_ns,
                            halt_epoch,
                            command,
                        },
                    );
                };
                if matches!(inner, BufferedStrategyCommand::CancelAllOwnedOrders) {
                    // One admission, one release per affected market. A quiet binding
                    // with no orders must neither delay nor leave a pending cancel.
                    let cache = self.core.cache_rc();
                    let cache = cache.borrow();
                    let owner = Some(&self.strategy_id);
                    for id in self.plan.strategy.all_instruments() {
                        let queued = next_frame_buffer.iter().any(|c| {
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
                        schedule(next_frame_buffer, id, command);
                    }
                } else {
                    schedule(next_frame_buffer, cmd_inst, cmd);
                }
                self.telemetry
                    .pending_unsubmitted_commands
                    .store(next_frame_buffer.len() as u64, Ordering::Relaxed);
            }
        }
    }

    fn backtest_price_guard(
        &self,
        cache: &Cache,
        id: InstrumentId,
        decision: u64,
        startup: Option<(u64, Option<&OrderBookDeltas>)>,
    ) -> OrderBookFreshness {
        let now = startup.map_or(decision, |(ts, _)| ts);
        if let Some(inputs) = self.plan.single_price(id) {
            return inputs.risk_reference(cache, id, now);
        }
        let quote = match startup {
            Some((_, Some(frame))) => startup_quote(cache, frame),
            _ => cache.quote(&id).copied(),
        };
        OrderBookFreshness::healthy(quote, now)
    }

    fn release_buffered_backtest_reservations(&mut self) {
        if let BridgeMode::Backtest {
            next_frame_buffer,
            startup_orders,
            ..
        } = &mut self.mode
        {
            startup_orders.clear();
            for scheduled in next_frame_buffer.drain(..) {
                let inner = match scheduled.command {
                    BufferedStrategyCommand::Leased { command, .. } => *command,
                    other => other,
                };
                match inner {
                    BufferedStrategyCommand::SubmitOrder { order, .. } => {
                        self.risk_gate.release(&order.client_order_id())
                    }
                    BufferedStrategyCommand::SubmitOrderList { orders, .. } => {
                        for o in orders {
                            self.risk_gate.release(&o.client_order_id());
                        }
                    }
                    BufferedStrategyCommand::ModifyOrder {
                        client_order_id, ..
                    } => self.risk_gate.withdraw_queued_amend(&client_order_id),
                    BufferedStrategyCommand::BatchModify { updates, .. } => {
                        for u in updates {
                            self.risk_gate.withdraw_queued_amend(&u.0);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    pub fn finish_unstarted_backtest(&mut self) {
        self.release_buffered_backtest_reservations();
        if let BridgeMode::Backtest {
            handler,
            pending_exec_events,
            pending_command_rejections,
            faulted,
            ..
        } = &mut self.mode
        {
            let _ = handler.take_startup_commands();
            let trailing = std::mem::take(pending_exec_events);
            let rejections = std::mem::take(pending_command_rejections);
            if !*faulted {
                handler.on_finish_with_context(trailing, rejections);
            }
            *faulted = true;
        }
    }

    pub fn poll_backtest_controls(&mut self, ts_ns: u64) {
        self.drain_committed_startup_commands();
        let cache_rc = self.core.cache_rc();
        let output = match &mut self.mode {
            BridgeMode::Backtest {
                handler,
                faulted: false,
                ..
            } => handler.poll_controls(&cache_rc.borrow(), ts_ns),
            _ => return,
        };
        if !output.commands.is_empty() || output.faulted.is_some() {
            self.enqueue_backtest_output(ts_ns, output);
        }
    }

    pub fn detach_backtest(&mut self) {
        self.finish_unstarted_backtest();
    }

    fn maybe_backtest_timer(&mut self, ts_ns: u64) -> Option<u64> {
        let interval_ms = self.plan.strategy.timer_ms.filter(|&ms| ms > 0)?;
        let interval_ns = interval_ms.saturating_mul(1_000_000);
        let BridgeMode::Backtest { next_timer_ns, .. } = &mut self.mode else {
            return None;
        };
        if next_timer_ns.is_none_or(|due| ts_ns >= due) {
            *next_timer_ns = Some(ts_ns.saturating_add(interval_ns));
            Some(ts_ns / 1_000_000)
        } else {
            None
        }
    }

    fn flush_pending_backtest_mark_funding(&mut self) {
        if self.pending_backtest_mark_funding.is_empty() {
            return;
        }
        let pending: Vec<MarkFundingEvent> = self
            .pending_backtest_mark_funding
            .drain()
            .map(|(_, ev)| ev)
            .collect();
        for ev in pending {
            self.dispatch_backtest_step_raw(ev.ts_event_ns, |_, i| i.mark_funding = Some(ev));
        }
    }

    fn dispatch_backtest_step(
        &mut self,
        ts_ns: u64,
        populate: impl FnOnce(&Cache, &mut BacktestStepInput),
    ) {
        self.flush_pending_backtest_mark_funding();
        self.dispatch_backtest_step_raw(ts_ns, populate);
    }

    fn dispatch_backtest_step_raw(
        &mut self,
        ts_ns: u64,
        populate: impl FnOnce(&Cache, &mut BacktestStepInput),
    ) {
        if !self.should_deliver_execution_event() {
            return;
        }
        self.drain_committed_startup_commands();
        let timer_now_ms = self.maybe_backtest_timer(ts_ns);
        let cache_rc = self.core.cache_rc();
        let output = match &mut self.mode {
            BridgeMode::Backtest {
                handler,
                pending_exec_events,
                pending_command_rejections,
                faulted: false,
                ..
            } => {
                let mut input = BacktestStepInput {
                    ts_event_ns: ts_ns,
                    execution_events: std::mem::take(pending_exec_events),
                    rejected_commands: std::mem::take(pending_command_rejections),
                    book_deltas: None,
                    book_snapshot: None,
                    quote: None,
                    trade: None,
                    bar: None,
                    mark_funding: None,
                    timer_now_ms,
                };
                let cache_ref = cache_rc.borrow();
                populate(&cache_ref, &mut input);
                handler.on_step_with_cache(input, &cache_ref)
            }
            _ => return,
        };
        self.enqueue_backtest_output(ts_ns, output);
    }

    fn update_mark_funding(
        &mut self,
        id: InstrumentId,
        ts_ns: u64,
        defer_in_backtest: bool,
        f: impl FnOnce(&mut MarkFundingEvent),
    ) {
        if self.warming_up || self.plan.inputs(id).is_none() {
            return;
        }
        if defer_in_backtest
            && let Some(prev) = self.pending_backtest_mark_funding.get(&id).copied()
            && prev.ts_event_ns != ts_ns
        {
            self.pending_backtest_mark_funding.remove(&id);
            self.dispatch_backtest_step_raw(prev.ts_event_ns, |_, i| i.mark_funding = Some(prev));
        }
        let entry = self
            .mark_funding_state
            .entry(id)
            .or_insert(MarkFundingEvent {
                instrument_id: id,
                mark_price: 0.0,
                index_price: 0.0,
                funding_rate: 0.0,
                next_funding_ts_ms: 0,
                ts_event_ns: 0,
            });
        f(entry);
        entry.ts_event_ns = ts_ns;
        let ev = *entry;
        if !self.plan.strategy.mark_funding {
            return;
        }
        if let BridgeMode::Live { mailbox, .. } = &self.mode {
            mailbox.push_mark_funding(ev);
        } else if defer_in_backtest {
            self.pending_backtest_mark_funding.insert(id, ev);
        } else {
            self.pending_backtest_mark_funding.remove(&id);
            self.dispatch_backtest_step_raw(ev.ts_event_ns, |_, i| i.mark_funding = Some(ev));
        }
    }

    fn execute_stop_cancel_commands(&mut self, cmds: Vec<BufferedStrategyCommand>) {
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

#[derive(Clone, Copy, Debug, Default)]
pub struct DispatchDelays {
    submit_ns: u64,
    other_ns: u64,
}
impl DispatchDelays {
    pub(crate) fn new(submit_ms: u64, other_ms: u64) -> Self {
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

fn take_frame(
    pending: &mut HashMap<(InstrumentId, u64), Box<OrderBookDeltas>>,
    key: (InstrumentId, u64),
    quote: &QuoteTick,
) -> Option<Box<OrderBookDeltas>> {
    if key.0 != quote.instrument_id {
        return None;
    }
    let book = pending.get(&key)?;
    if book.instrument_id != key.0 || book.sequence != key.1 || book.ts_event != quote.ts_event {
        return None;
    }
    pending.remove(&key)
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
        if !self.warming_up {
            self.drain_committed_startup_commands();
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        if let Some(gate) = &self.plan.strategy.role_gate {
            gate.stop();
        }
        if let BridgeMode::Backtest {
            next_frame_buffer, ..
        } = &mut self.mode
        {
            // Final-frame guarantee: do NOT submit buffered commands when engine stops!
            self.telemetry
                .pending_unsubmitted_commands
                .store(next_frame_buffer.len() as u64, Ordering::Relaxed);
        }
        self.release_buffered_backtest_reservations();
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
        let cache_rc = self.core.cache_rc();
        let stop_cmds = if let BridgeMode::Backtest {
            handler,
            pending_exec_events,
            pending_command_rejections,
            faulted: false,
            ..
        } = &mut self.mode
        {
            handler.on_finish_with_cache(
                std::mem::take(pending_exec_events),
                std::mem::take(pending_command_rejections),
                &cache_rc.borrow(),
            )
        } else {
            Vec::new()
        };
        if !stop_cmds.is_empty() {
            self.execute_stop_cancel_commands(stop_cmds);
        }
        Ok(())
    }

    fn on_mark_price(&mut self, m: &MarkPriceUpdate) -> anyhow::Result<()> {
        self.update_mark_funding(m.instrument_id, m.ts_event.as_u64(), true, |e| {
            e.mark_price = m.value.as_f64()
        });
        Ok(())
    }

    fn on_index_price(&mut self, idx: &IndexPriceUpdate) -> anyhow::Result<()> {
        self.update_mark_funding(idx.instrument_id, idx.ts_event.as_u64(), true, |e| {
            e.index_price = idx.value.as_f64()
        });
        Ok(())
    }

    fn on_funding_rate(&mut self, f: &FundingRateUpdate) -> anyhow::Result<()> {
        self.update_mark_funding(f.instrument_id, f.ts_event.as_u64(), false, |e| {
            e.funding_rate = f.rate.to_f64().unwrap_or(0.0);
            e.next_funding_ts_ms = f.next_funding_ns.map_or(0, |ns| ns.as_u64() / 1_000_000);
        });
        Ok(())
    }

    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        let Some(inputs) = self.plan.inputs(deltas.instrument_id) else {
            return Ok(());
        };
        if self.warming_up {
            if inputs.book_deltas {
                self.warm_input(&Data::BookDeltas(Box::new(deltas.clone())))?;
            }
            return Ok(());
        }
        self.telemetry
            .book_deltas_seen
            .fetch_add(1, Ordering::Relaxed);
        if let BridgeMode::Live { mailbox, .. } = &self.mode {
            let deliver_deltas = inputs.book_deltas;
            // An isolated CLEAR withdraws the last image. It is not a new
            // snapshot and must not satisfy a strategy's depth dependency.
            if deltas.deltas.len() == 1 && deltas.deltas[0].action == BookAction::Clear {
                if deliver_deltas && let Some(gate) = &self.plan.strategy.role_gate {
                    gate.invalidate_book(deltas.instrument_id, deltas.ts_init.as_u64());
                }
                if deliver_deltas || inputs.quotes {
                    mailbox.invalidate_book(deltas.instrument_id);
                }
                return Ok(());
            }
            if self.started && (deliver_deltas || inputs.quotes) {
                let cache = self.core.cache_rc();
                let cache = cache.borrow();
                let id = deltas.instrument_id;
                if let Some(s) =
                    capture_book_snapshot(&cache, id, DEFAULT_BOOK_SNAPSHOT_DEPTH, cache.quote(&id))
                {
                    if !deliver_deltas && mailbox.ordered.is_some() {
                        // A later L2 frame refreshes the worker for timers and
                        // other callbacks without inventing a quote or delta.
                        mailbox.enqueue(StepBatch {
                            book_snapshots: vec![s],
                            ..Default::default()
                        });
                    } else {
                        mailbox.push_book_snapshot(s);
                    }
                }
            }
            if deliver_deltas {
                mailbox.push_book_deltas(deltas.clone())?;
            }
            return Ok(());
        }
        if !self.should_deliver_execution_event() {
            return Ok(());
        }
        // Phase A: flush prior-frame commands against frame k's newly applied book.
        self.flush_backtest_next_frame_buffer(
            deltas.instrument_id,
            deltas.ts_init.as_u64(),
            deltas.ts_init.as_u64(),
            Some(deltas),
        );
        if inputs.book_deltas
            && let BridgeMode::Backtest {
                pending_deltas,
                quote_frames,
                ..
            } = &mut self.mode
            && !quote_frames.is_empty()
        {
            pending_deltas.insert(
                (deltas.instrument_id, deltas.sequence),
                Box::new(deltas.clone()),
            );
        }
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        let Some(inputs) = self.plan.inputs(quote.instrument_id) else {
            return Ok(());
        };
        if self.warming_up {
            if inputs.quotes {
                self.warm_input(&Data::Quote(*quote))?;
            }
            return Ok(());
        }
        self.telemetry.quotes_seen.fetch_add(1, Ordering::Relaxed);
        if let BridgeMode::Live { mailbox, .. } = &self.mode {
            if self.started
                && inputs.quotes
                && let Some(s) = capture_book_snapshot(
                    &self.core.cache_rc().borrow(),
                    quote.instrument_id,
                    DEFAULT_BOOK_SNAPSHOT_DEPTH,
                    Some(quote),
                )
            {
                mailbox.push_book_snapshot(s);
            }
            if inputs.quotes {
                match mailbox.deliver_quote(*quote) {
                    Delivery::Queued => {}
                    Delivery::Merged => {
                        self.telemetry
                            .conflated_quotes
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    Delivery::Dropped => {
                        self.telemetry
                            .market_events_dropped
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            return Ok(());
        }
        if self
            .plan
            .source(quote.instrument_id)
            .is_some_and(|s| s.quotes)
        {
            // Independent BBO frames have no pending depth pair.
            self.flush_backtest_next_frame_buffer(
                quote.instrument_id,
                quote.ts_init.as_u64(),
                quote.ts_event.as_u64(),
                None,
            );
        }
        let wants_deltas = inputs.book_deltas;
        let wants_quotes = inputs.quotes;
        let paired = if wants_deltas
            && let BridgeMode::Backtest {
                pending_deltas,
                quote_frames,
                ..
            } = &mut self.mode
        {
            let p = quote_frames
                .front()
                .copied()
                .and_then(|k| take_frame(pending_deltas, k, quote));
            if p.is_some() {
                quote_frames.pop_front();
            }
            p
        } else {
            None
        };
        let has_pending = matches!(
            &self.mode,
            BridgeMode::Backtest { pending_exec_events, pending_command_rejections, .. }
            if !pending_exec_events.is_empty() || !pending_command_rejections.is_empty()
        );
        if !wants_deltas && !wants_quotes && !has_pending && self.plan.strategy.timer_ms.is_none() {
            self.flush_pending_backtest_mark_funding();
            return Ok(());
        }
        let snapshot = matches!(&self.mode, BridgeMode::Backtest { handler, .. } if handler.needs_quote_snapshot());
        self.dispatch_backtest_step(quote.ts_init.as_u64(), |cache, input| {
            if snapshot {
                input.book_snapshot = capture_book_snapshot(
                    cache,
                    quote.instrument_id,
                    DEFAULT_BOOK_SNAPSHOT_DEPTH,
                    Some(quote),
                );
            }
            input.book_deltas = paired;
            input.quote = wants_quotes.then_some(*quote);
        });
        Ok(())
    }

    fn on_trade(&mut self, tick: &TradeTick) -> anyhow::Result<()> {
        let Some(inputs) = self.plan.inputs(tick.instrument_id) else {
            return Ok(());
        };
        if self.warming_up {
            if inputs.trades {
                self.warm_input(&Data::Trade(*tick))?;
            }
            return Ok(());
        }
        self.telemetry.trades_seen.fetch_add(1, Ordering::Relaxed);
        if let BridgeMode::Live { mailbox, .. } = &self.mode {
            if inputs.trades && mailbox.push_trade(*tick) {
                self.record_market_event_drop("trade");
            }
        } else {
            let drives = self
                .plan
                .single_price(tick.instrument_id)
                .is_some_and(|f| f.trades);
            if drives {
                self.flush_backtest_next_frame_buffer(
                    tick.instrument_id,
                    tick.ts_init.as_u64(),
                    tick.ts_event.as_u64(),
                    None,
                );
            }
            if !inputs.trades && !drives {
                return Ok(());
            }
            self.dispatch_backtest_step(tick.ts_init.as_u64(), |cache, i| {
                i.book_snapshot = capture_book_snapshot(
                    cache,
                    tick.instrument_id,
                    DEFAULT_BOOK_SNAPSHOT_DEPTH,
                    cache.quote(&tick.instrument_id),
                );
                i.trade = inputs.trades.then_some(*tick);
            });
        }
        Ok(())
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        let deliver = self.plan.strategy.bar_types.contains(&bar.bar_type);
        let inst_id = bar.bar_type.instrument_id();
        let drives = self
            .plan
            .single_price(inst_id)
            .and_then(|f| f.execution_bar())
            == Some(bar.bar_type);
        if self.warming_up {
            if deliver {
                self.warm_input(&Data::Bar(*bar))?;
            }
            return Ok(());
        }
        if !deliver && !drives {
            return Ok(());
        }
        self.telemetry.bars_seen.fetch_add(1, Ordering::Relaxed);
        if let BridgeMode::Live { mailbox, .. } = &self.mode {
            if mailbox.push_bar(*bar) {
                self.record_bar_drop();
            }
        } else if bar.ts_init >= bar.ts_event {
            // Nautilus 0.69 BarTickSizes assigns no volume to the close
            // for bars with zero, two or three size increments. A previously
            // buffered order must not consume a stale intrabar price.
            if drives
                && self
                    .core
                    .cache_rc()
                    .borrow()
                    .instrument(&inst_id)
                    .is_some_and(|inst| {
                        matches!(bar.volume.raw() / inst.size_increment().raw(), 1 | 4..)
                    })
            {
                self.flush_backtest_next_frame_buffer(
                    inst_id,
                    bar.ts_init.as_u64(),
                    bar.ts_event.as_u64(),
                    None,
                );
            }
            self.dispatch_backtest_step(bar.ts_init.as_u64(), |cache, i| {
                i.book_snapshot = capture_book_snapshot(
                    cache,
                    inst_id,
                    DEFAULT_BOOK_SNAPSHOT_DEPTH,
                    cache.quote(&inst_id),
                );
                i.bar = deliver.then_some(*bar);
            });
        }
        Ok(())
    }
}

nautilus_strategy!(VeloStrategyBridge, {
    fn on_order_submitted(&mut self, e: OrderSubmitted) {
        if matches!(self.mode, BridgeMode::Live { .. }) {
            self.telemetry.metrics.submitted(&e.client_order_id);
        }
    }
    fn on_order_denied(&mut self, e: OrderDenied) {
        self.telemetry
            .metrics
            .rejections
            .fetch_add(1, Ordering::Relaxed);
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.on_order_denied(&e.client_order_id);
        }
        self.cleanup_terminal(&e.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &e.client_order_id,
                ManualOrderAck::Denied {
                    client_order_id: e.client_order_id,
                    reason: e.reason.to_string(),
                },
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderDenied(e));
    }
    fn on_order_rejected(&mut self, e: OrderRejected) {
        self.telemetry
            .metrics
            .rejections
            .fetch_add(1, Ordering::Relaxed);
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.on_order_rejected(&e.client_order_id);
        }
        self.cleanup_terminal(&e.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &e.client_order_id,
                ManualOrderAck::Rejected {
                    client_order_id: e.client_order_id,
                    reason: e.reason.to_string(),
                },
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderRejected(e));
    }
    fn on_order_accepted(&mut self, e: OrderAccepted) {
        if matches!(self.mode, BridgeMode::Live { .. }) {
            self.telemetry.metrics.finish(&e.client_order_id, true);
        }
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate.on_order_accepted(&e.client_order_id);
        }
        let imm = DataActorNative::cache_rc(self)
            .borrow()
            .order(&e.client_order_id)
            .is_some_and(|o| matches!(o.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok));
        let report = self.build_order_report(e.client_order_id);
        if !imm && let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &e.client_order_id,
                ManualOrderAck::Accepted {
                    client_order_id: e.client_order_id,
                    venue_order_id: e.venue_order_id,
                    report,
                },
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderAccepted(e));
    }
    fn on_order_triggered(&mut self, e: OrderTriggered) {
        self.push_execution_event(StrategyExecutionEvent::OrderTriggered(e));
    }
    fn on_order_filled(&mut self, e: &OrderFilled) {
        let (is_closed, is_full, imm) = DataActorNative::cache_rc(self)
            .borrow()
            .order(&e.client_order_id)
            .map_or((false, false, false), |o| {
                (
                    o.status() == OrderStatus::Filled || o.is_closed(),
                    o.status() == OrderStatus::Filled,
                    matches!(o.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok),
                )
            });
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate
                .on_cached_fill(&DataActorNative::cache_rc(self).borrow(), e);
        }
        if is_closed {
            self.cleanup_terminal(&e.client_order_id);
        }
        let report = self.build_order_report(e.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            if is_full {
                waiters.resolve_order(
                    &e.client_order_id,
                    ManualOrderAck::Filled {
                        client_order_id: e.client_order_id,
                        venue_order_id: e.venue_order_id,
                        report,
                    },
                );
            } else if !imm {
                waiters.resolve_order(
                    &e.client_order_id,
                    ManualOrderAck::Accepted {
                        client_order_id: e.client_order_id,
                        venue_order_id: e.venue_order_id,
                        report,
                    },
                );
            }
        }
        self.push_execution_event(StrategyExecutionEvent::OrderFilled(e.clone()));
    }
    fn on_order_canceled(&mut self, e: &OrderCanceled) {
        self.cleanup_terminal(&e.client_order_id);
        let report = self.build_order_report(e.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &e.client_order_id,
                ManualOrderAck::Canceled {
                    client_order_id: e.client_order_id,
                    venue_order_id: e.venue_order_id,
                    report,
                },
            );
            waiters.resolve_cancel(&e.client_order_id, ManualActionAck::Confirmed);
        }
        self.push_execution_event(StrategyExecutionEvent::OrderCanceled(*e));
    }
    fn on_order_expired(&mut self, e: OrderExpired) {
        self.cleanup_terminal(&e.client_order_id);
        let report = self.build_order_report(e.client_order_id);
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_order(
                &e.client_order_id,
                ManualOrderAck::Canceled {
                    client_order_id: e.client_order_id,
                    venue_order_id: e.venue_order_id,
                    report,
                },
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderExpired(e));
    }
    fn on_order_cancel_rejected(&mut self, e: OrderCancelRejected) {
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_cancel(
                &e.client_order_id,
                ManualActionAck::Rejected(e.reason.to_string()),
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderCancelRejected(e));
    }
    fn on_order_cancel_denied(&mut self, e: OrderCancelDenied) {
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_cancel(
                &e.client_order_id,
                ManualActionAck::Rejected(e.reason.to_string()),
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderCancelDenied(e));
    }
    fn on_order_pending_update(&mut self, e: OrderPendingUpdate) {
        if !self.risk_gate.has_global_event_sync()
            && let Some(id) = e.causation_id
        {
            self.risk_gate.bind_amend(&e.client_order_id, id);
        }
        if let Some(id) = e.causation_id
            && let BridgeMode::Live { waiters, .. } = &self.mode
        {
            waiters.bind_modify_command_id(&e.client_order_id, id);
        }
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
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_modify_for_update(&e);
        }
        self.push_execution_event(StrategyExecutionEvent::OrderUpdated(e));
    }
    fn on_order_modify_rejected(&mut self, e: OrderModifyRejected) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate
                .reject_amend(&e.client_order_id, e.causation_id);
        }
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_modify_for_reject(
                &e.client_order_id,
                e.causation_id,
                ManualActionAck::Rejected(e.reason.to_string()),
            );
        }
        self.push_execution_event(StrategyExecutionEvent::OrderModifyRejected(e));
    }
    fn on_order_modify_denied(&mut self, e: OrderModifyDenied) {
        if !self.risk_gate.has_global_event_sync() {
            self.risk_gate
                .reject_amend(&e.client_order_id, e.causation_id);
        }
        if let BridgeMode::Live { waiters, .. } = &self.mode {
            waiters.resolve_modify_for_reject(
                &e.client_order_id,
                e.causation_id,
                ManualActionAck::Rejected(e.reason.to_string()),
            );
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
        self.release_buffered_backtest_reservations();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::data::BarType;

    #[test]
    fn interleaved_quote_cannot_consume_another_instruments_sequence() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mut pending = HashMap::new();
        for seq in [1, 2] {
            let clear = nautilus_model::data::OrderBookDelta::clear(btc, seq, 10.into(), 10.into());
            pending.insert((btc, seq), Box::new(OrderBookDeltas::new(btc, vec![clear])));
        }
        let clear = nautilus_model::data::OrderBookDelta::clear(eth, 1, 10.into(), 10.into());
        pending.insert((eth, 1), Box::new(OrderBookDeltas::new(eth, vec![clear])));
        assert!(take_frame(&mut pending, (eth, 2), &sample_quote(eth, 10)).is_none());
        assert!(take_frame(&mut pending, (btc, 1), &sample_quote(btc, 9)).is_none());
        assert!(take_frame(&mut pending, (btc, 1), &sample_quote(eth, 10)).is_none());
        assert_eq!(
            take_frame(&mut pending, (btc, 2), &sample_quote(btc, 10))
                .unwrap()
                .sequence,
            2
        );
        assert!(take_frame(&mut pending, (btc, 2), &sample_quote(btc, 10)).is_none());
        assert_eq!(
            take_frame(&mut pending, (eth, 1), &sample_quote(eth, 10))
                .unwrap()
                .instrument_id,
            eth
        );
        assert_eq!(
            take_frame(&mut pending, (btc, 1), &sample_quote(btc, 10))
                .unwrap()
                .sequence,
            1
        );
        assert!(pending.is_empty());
        assert_eq!(eligible_at(10, 0), 11);
        assert_eq!(eligible_at(10, 5), 15);
    }

    fn sample_quote(inst: InstrumentId, ts: u64) -> QuoteTick {
        QuoteTick::new(
            inst,
            Price::from("100.0"),
            Price::from("101.0"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            ts.into(),
            ts.into(),
        )
    }

    fn sample_bar(bar_type: BarType, ts: u64) -> Bar {
        Bar::new(
            bar_type,
            Price::from("100.0"),
            Price::from("101.0"),
            Price::from("99.0"),
            Price::from("100.5"),
            Quantity::from("1.5"),
            ts.into(),
            ts.into(),
        )
    }

    #[test]
    fn book_differentials_survive_quote_conflation_per_instrument() {
        use nautilus_model::{
            data::{BookOrder, OrderBookDelta},
            enums::{BookAction, OrderSide},
        };
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let mailbox = MarketMailbox::new(vec![btc, eth]);
        for (seq, id) in [(1_u64, btc), (2, eth), (3, btc)] {
            let order = BookOrder {
                side: Some(OrderSide::Buy),
                price: Price::from("100"),
                size: Quantity::from("1"),
                order_id: seq,
            };
            let d =
                OrderBookDelta::new(id, BookAction::Add, order, 128, seq, seq.into(), seq.into());
            mailbox
                .push_book_deltas(OrderBookDeltas::new(id, vec![d]))
                .unwrap();
            mailbox.push_quote(sample_quote(id, seq));
        }
        let mut batch = StepBatch::default();
        assert!(mailbox.drain_into_batch(&mut batch));
        assert_eq!(batch.quotes.len(), 2);
        assert_eq!(batch.book_deltas.len(), 2);
        assert_eq!(
            batch.book_deltas[0]
                .deltas
                .iter()
                .map(|d| d.sequence)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert_eq!(batch.book_deltas[1].sequence, 2);
    }

    #[test]
    fn conflated_mailbox_keeps_latest_quote_and_counts_conflations() {
        let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mailbox = MarketMailbox::new(vec![inst]);
        for i in 1..=1_000u64 {
            let q = QuoteTick::new(
                inst,
                Price::from(format!("{}.0", 50_000 + i).as_str()),
                Price::from(format!("{}.5", 50_000 + i).as_str()),
                Quantity::from("1.0"),
                Quantity::from("1.0"),
                (i * 1_000_000).into(),
                (i * 1_000_000).into(),
            );
            mailbox.push_quote(q);
        }
        assert_eq!(mailbox.conflated_quotes.load(Ordering::Relaxed), 999);
        let mut batch = StepBatch::default();
        assert!(mailbox.drain_into_batch(&mut batch));
        assert_eq!(batch.quotes.len(), 1);
        assert_eq!(batch.quotes[0].ts_event.as_u64(), 1_000 * 1_000_000);
        assert_eq!(batch.quotes[0].bid_price, Price::from("51000.0"));
    }

    #[test]
    fn opt_in_quotes_merge_only_adjacent_frames_with_replay_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("boundaries.jsonl");
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let epoch = Arc::new(AtomicU64::new(7));
        let version = Arc::new(AtomicU64::new(42));
        let mut mb =
            MarketMailbox::strict_ordered(vec![btc, eth], epoch.clone(), 7, version.clone(), true);
        let connection = Arc::new(AtomicU64::new(1));
        let market = connection.clone();
        mb.enable_quote_conflation(
            StrategyId::from("VELO-TEST-1"),
            crate::AuditLog::open(&path).unwrap(),
            Some(Arc::new(move || Some(market.load(Ordering::Acquire)))),
        )
        .unwrap();
        assert!(!mb.push_quote(sample_quote(btc, 1)));
        assert!(mb.push_quote(sample_quote(btc, 2)));
        assert!(!mb.push_quote(sample_quote(eth, 3)));
        assert!(!mb.push_quote(sample_quote(btc, 4)));
        assert!(!mb.push_timer(1));
        assert!(!mb.push_quote(sample_quote(btc, 5)));
        version.store(43, Ordering::Release);
        assert!(!mb.push_quote(sample_quote(btc, 6)));
        assert_eq!(mb.seal_pending(), 6);
        assert!(!mb.push_quote(sample_quote(btc, 7)));
        let clear = nautilus_model::data::OrderBookDelta::clear(btc, 4, 8.into(), 8.into());
        assert!(
            !mb.push_book_deltas(OrderBookDeltas::new(btc, vec![clear]))
                .unwrap()
        );
        assert!(!mb.push_quote(sample_quote(btc, 9)));
        connection.store(2, Ordering::Release);
        assert!(!mb.push_quote(sample_quote(btc, 10)));
        assert_eq!(mb.depth(), 10);
        let mut frame = StepBatch::default();
        let mut ticks = Vec::new();
        while mb.drain_into_batch(&mut frame) {
            if let Some(q) = frame.quotes.first() {
                ticks.push(q.ts_event.as_u64());
            }
        }
        assert_eq!(ticks, [2, 3, 4, 5, 6, 7, 9, 10]);
        assert_eq!(mb.conflated_quotes.load(Ordering::Acquire), 1);
        drop(mb);
        let line = std::fs::read_to_string(path).unwrap();
        let boundary: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(boundary["event"], "quote_conflated");
        assert_eq!(boundary["from_seq"], 1);
        assert_eq!(boundary["to_seq"], 2);
        assert_eq!(boundary["state_version"], 42);
        assert_eq!(epoch.load(Ordering::Acquire), 7);
    }

    #[test]
    fn internal_market_data_does_not_wake_a_bar_only_worker() {
        use nautilus_model::{data::OrderBookDelta, enums::AggressorSide, identifiers::TradeId};
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let minute = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let plan =
            BridgeSubscriptions::single(id, false, false, false, vec![minute]).plan(|_, _| {
                MarketInputs {
                    quotes: true,
                    trades: true,
                    book_deltas: true,
                }
            });
        let mailbox = MarketMailbox::new(vec![id]);
        let telemetry = BridgeTelemetry::default();
        let mut bridge = VeloStrategyBridge::new_live_with_plan(
            StrategyId::from("VELO-TEST-1"),
            plan,
            mailbox.clone(),
            None,
            BridgeLiveWaiters::new(),
            VeloRiskGuard::in_memory(),
            telemetry.clone(),
        );
        let clear = OrderBookDelta::clear(id, 1, 10.into(), 10.into());
        bridge
            .on_book_deltas(&OrderBookDeltas::new(id, vec![clear]))
            .unwrap();
        bridge.on_quote(&sample_quote(id, 10)).unwrap();
        bridge
            .on_trade(&TradeTick::new(
                id,
                Price::from("101.0"),
                Quantity::from("1.0"),
                AggressorSide::Buy,
                TradeId::from("1"),
                10.into(),
                10.into(),
            ))
            .unwrap();
        assert_eq!(telemetry.book_deltas_seen.load(Ordering::Relaxed), 1);
        assert_eq!(telemetry.quotes_seen.load(Ordering::Relaxed), 1);
        assert_eq!(telemetry.trades_seen.load(Ordering::Relaxed), 1);
        let mut batch = StepBatch::default();
        assert!(!mailbox.drain_into_batch(&mut batch));
        bridge.on_bar(&sample_bar(minute, 11)).unwrap();
        assert!(mailbox.drain_into_batch(&mut batch));
        assert_eq!(batch.bars.len(), 1);
    }

    #[test]
    fn strict_quote_overflow_revokes_and_counts_a_drop_not_a_merge() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let epoch = Arc::new(AtomicU64::new(7));
        let mut mb =
            MarketMailbox::strict_ordered(vec![id], epoch.clone(), 7, Arc::default(), false);
        let sid = StrategyId::from("VELO-TEST-1");
        mb.enable_quote_conflation(sid, crate::AuditLog::noop(), None)
            .unwrap();
        let telemetry = BridgeTelemetry::default();
        let mut bridge = VeloStrategyBridge::new_live(
            sid,
            BridgeSubscriptions::single(id, true, false, false, vec![]),
            mb,
            None,
            BridgeLiveWaiters::new(),
            VeloRiskGuard::in_memory(),
            telemetry.clone(),
        );
        for n in 1..=4097 {
            bridge.on_quote(&sample_quote(id, n)).unwrap();
        }
        assert_eq!(epoch.load(Ordering::Acquire), 8);
        assert_eq!(telemetry.market_events_dropped.load(Ordering::Acquire), 1);
        assert_eq!(telemetry.conflated_quotes.load(Ordering::Acquire), 0);
    }

    #[test]
    fn mailbox_isolates_bars_from_quote_bursts_and_counts_bar_drops() {
        let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let bar_type = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        let mailbox = MarketMailbox::with_capacities(vec![inst], 8, 3);
        let (exec_tx, _exec_rx) = mpsc::unbounded_channel();
        let telemetry = BridgeTelemetry::default();

        let mut bridge = VeloStrategyBridge::new_live(
            StrategyId::from("VELO-STRAT-TEST-1"),
            BridgeSubscriptions::single(inst, true, false, false, vec![bar_type]),
            Arc::clone(&mailbox),
            exec_tx,
            BridgeLiveWaiters::new(),
            VeloRiskGuard::in_memory(),
            telemetry.clone(),
        );

        for i in 0..6u64 {
            bridge.on_quote(&sample_quote(inst, i + 1)).unwrap();
        }
        assert_eq!(telemetry.quotes_seen.load(Ordering::Relaxed), 6);
        assert_eq!(telemetry.conflated_quotes.load(Ordering::Relaxed), 5);
        assert_eq!(telemetry.bars_dropped.load(Ordering::Relaxed), 0);

        for i in 0..5u64 {
            bridge
                .on_bar(&sample_bar(bar_type, (i + 1) * 60_000_000_000))
                .unwrap();
        }
        assert_eq!(telemetry.bars_seen.load(Ordering::Relaxed), 5);
        assert_eq!(telemetry.bars_dropped.load(Ordering::Relaxed), 2);
        assert_eq!(telemetry.market_events_dropped.load(Ordering::Relaxed), 2);

        let mut batch = StepBatch::default();
        assert!(mailbox.drain_into_batch(&mut batch));
        assert_eq!(batch.quotes.len(), 1);
        assert_eq!(batch.quotes[0].ts_event.as_u64(), 6);
        assert_eq!(batch.bars.len(), 3);
        for (i, bar) in batch.bars.iter().enumerate() {
            assert_eq!(bar.ts_event.as_u64(), (i as u64 + 1) * 60_000_000_000);
        }
    }
}
