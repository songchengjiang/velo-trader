//! Nonblocking ingress for strategies running on a separate worker thread.
//! The native actor enqueues events without waiting for a reply.

mod acks;

pub use acks::StrategyOrderAcks;
use nautilus_common::actor::DataActorNative;
use nautilus_model::{
    data::{Bar, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{BookAction, OrderStatus},
    identifiers::{InstrumentId, StrategyId},
    orders::Order,
};
use std::{
    collections::VecDeque,
    fmt, io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::sync::Notify;
use velo_engine_core::bridge::{MarketInputs, capture_book_snapshot};
use velo_engine_core::execution::{DriverContext, ExecutionNotice, MarketEvent, StrategyEventSink};
use velo_strategy_step::{
    BookSnapshot, InputGap, MarkFundingEvent, StepBatch, StrategyExecutionEvent,
};

pub const DEFAULT_MAILBOX_TRADE_CAPACITY: usize = 1_024;
pub const DEFAULT_MAILBOX_BAR_CAPACITY: usize = 4_096;
pub use velo_engine_core::bridge::DEFAULT_BOOK_SNAPSHOT_DEPTH;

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
    frames: VecDeque<OrderedFrame>,
    seq: u64,
    merge_tail: Option<u64>,
}

#[derive(Debug)]
struct OrderedFrame {
    queued: std::time::Instant,
    seq: u64,
    version: u64,
    batch: StepBatch,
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
        let Some(tail) = self.frames.back() else {
            return false;
        };
        // Ordered producers enqueue one event per frame. The paired book
        // belongs exclusively to that quote and is replaced atomically.
        let ([before], [after]) = (&tail.batch.quotes[..], &next.quotes[..]) else {
            return false;
        };
        if tail.version != version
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
    fn expired(queue: &VecDeque<OrderedFrame>) -> bool {
        queue
            .front()
            .is_some_and(|frame| frame.queued.elapsed() >= std::time::Duration::from_secs(1))
    }
    fn push(&self, batch: StepBatch) -> Delivery {
        let mut queue = self.queue.lock().unwrap();
        if self.epoch.load(Ordering::Acquire) != self.generation {
            return Delivery::Dropped;
        }
        let version = self.revision.load(Ordering::Acquire);
        queue.seq += 1;
        if self.paused.load(Ordering::Acquire) {
            if batch.bars.is_empty() && batch.gaps.is_empty() {
                return Delivery::Queued;
            }
            if queue.frames.len() >= DEFAULT_MAILBOX_BAR_CAPACITY {
                // A dropped bar is counted. Losing an invalidation would
                // let the worker reuse a withdrawn book after resume.
                if !batch.gaps.is_empty() {
                    self.revoke();
                }
                return Delivery::Dropped;
            }
        } else {
            if Self::expired(&queue.frames)
                || batch.book_deltas.iter().any(|d| d.deltas.len() > 8192)
            {
                self.revoke();
                return Delivery::Dropped;
            }
            if let Some(policy) = &self.conflation
                && !batch.quotes.is_empty()
                && queue.try_merge(policy, self.generation, version, &batch)
            {
                // Keep the oldest enqueue time so a stream cannot mask lag.
                let seq = queue.seq;
                let tail = queue.frames.back_mut().unwrap();
                tail.seq = seq;
                tail.batch = batch;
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
        let seq = queue.seq;
        queue.frames.push_back(OrderedFrame {
            queued: std::time::Instant::now(),
            seq,
            version,
            batch,
        });
        Delivery::Queued
    }
    fn drain(&self, batch: &mut StepBatch) -> bool {
        let mut queue = self.queue.lock().unwrap();
        if Self::expired(&queue.frames) {
            self.revoke();
            queue.frames.clear();
            return false;
        }
        let Some(frame) = queue.frames.pop_front() else {
            return false;
        };
        self.last_lag_ns
            .store(frame.queued.elapsed().as_nanos() as u64, Ordering::Relaxed);
        self.last_depth
            .store(1 + queue.frames.len() as u64, Ordering::Relaxed);
        self.last_version.store(frame.version, Ordering::Release);
        *batch = frame.batch;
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
    /// Linearize an update with producers and forbid conflation across it.
    /// Sequence numbers survive pause filtering, unlike a snapshot of depth.
    pub fn param_barrier(&self) -> (u64, u64) {
        let ordered = self.ordered.as_ref().expect("ordered ingress");
        let mut queue = ordered.queue.lock().unwrap();
        queue.merge_tail = None;
        (queue.seq, ordered.revision.load(Ordering::Acquire))
    }

    /// Only the supervisor drains this queue. Producers can only append
    /// strictly later frames once this predicate becomes true.
    pub fn reached_barrier(&self, seq: u64) -> bool {
        self.ordered
            .as_ref()
            .expect("ordered ingress")
            .queue
            .lock()
            .unwrap()
            .frames
            .front()
            .is_none_or(|frame| frame.seq > seq)
    }

    pub fn set_paused(&self, paused: bool) {
        if let Some(ordered) = &self.ordered {
            let mut queue = ordered.queue.lock().unwrap();
            queue.merge_tail = None;
            ordered.paused.store(paused, Ordering::Release);
            if paused {
                queue
                    .frames
                    .retain(|frame| !frame.batch.bars.is_empty() || !frame.batch.gaps.is_empty());
            } else {
                let resumed = std::time::Instant::now();
                for frame in &mut queue.frames {
                    frame.queued = resumed;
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
                        .map(|frame| frame.queued + std::time::Duration::from_secs(1))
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
            .rposition(|d| d.action == BookAction::Clear);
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

    fn invalidate_book(&self, id: InstrumentId) -> bool {
        let Some(idx) = self.index(id) else {
            return false;
        };
        let mut inner = self.inner.lock().unwrap();
        inner.latest_books[idx] = None;
        inner.latest_book_snapshots[idx] = None;
        let gap = (id, InputGap::BookDeltas);
        if self.ordered.is_some() {
            drop(inner);
            return self.enqueue(StepBatch {
                gaps: vec![gap],
                ..Default::default()
            });
        } else {
            if !inner.gaps.contains(&gap) {
                inner.gaps.push(gap);
            }
            self.notify.notify_one();
        }
        false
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

/// Producer for the ordered mailbox drained by the threaded strategy host.
pub struct MailboxDriver {
    mailbox: Arc<MarketMailbox>,
}

impl MailboxDriver {
    #[must_use]
    pub fn new(mailbox: Arc<MarketMailbox>) -> Self {
        Self { mailbox }
    }

    fn should_log_drop(count: u64) -> bool {
        count == 1 || count.is_power_of_two() || count.is_multiple_of(1_000)
    }

    fn record_market_event_drop(ctx: &DriverContext<'_>, kind: &'static str) {
        let total = ctx
            .telemetry
            .market_events_dropped
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if Self::should_log_drop(total) {
            eprintln!(
                "velod bridge: strategy {} dropped {kind} due to backpressure (market_events_dropped={total})",
                ctx.strategy_id
            );
        }
    }

    fn record_bar_drop(ctx: &DriverContext<'_>) {
        let bars = ctx.telemetry.bars_dropped.fetch_add(1, Ordering::Relaxed) + 1;
        let total = ctx
            .telemetry
            .market_events_dropped
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if Self::should_log_drop(bars) {
            eprintln!(
                "velod bridge: strategy {} dropped closed bar due to backpressure (bars_dropped={bars}, market_events_dropped={total})",
                ctx.strategy_id
            );
        }
    }

    fn deliver_book(
        &self,
        ctx: &DriverContext<'_>,
        deltas: &OrderBookDeltas,
        inputs: MarketInputs,
    ) -> anyhow::Result<()> {
        let mailbox = &self.mailbox;
        let deliver_deltas = inputs.book_deltas;
        // An isolated CLEAR withdraws the last image. It is not a new
        // snapshot and must not satisfy a strategy's depth dependency.
        if deltas.deltas.len() == 1 && deltas.deltas[0].action == BookAction::Clear {
            if deliver_deltas && let Some(gate) = &ctx.plan.strategy().role_gate {
                gate.invalidate_book(deltas.instrument_id, deltas.ts_init.as_u64());
            }
            if (deliver_deltas || inputs.quotes) && mailbox.invalidate_book(deltas.instrument_id) {
                Self::record_market_event_drop(ctx, "book gap");
            }
            return Ok(());
        }
        if ctx.started && (deliver_deltas || inputs.quotes) {
            let cache = ctx.core.cache_rc();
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
        Ok(())
    }

    fn deliver_quote(&self, ctx: &DriverContext<'_>, quote: &QuoteTick) {
        if ctx.started
            && let Some(snapshot) = capture_book_snapshot(
                &ctx.core.cache_rc().borrow(),
                quote.instrument_id,
                DEFAULT_BOOK_SNAPSHOT_DEPTH,
                Some(quote),
            )
        {
            self.mailbox.push_book_snapshot(snapshot);
        }
        match self.mailbox.deliver_quote(*quote) {
            Delivery::Queued => {}
            Delivery::Merged => {
                ctx.telemetry
                    .conflated_quotes
                    .fetch_add(1, Ordering::Relaxed);
            }
            Delivery::Dropped => {
                ctx.telemetry
                    .market_events_dropped
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn record_report(ctx: &DriverContext<'_>, event: &StrategyExecutionEvent) {
        use StrategyExecutionEvent as Event;
        let Some(metrics) = &ctx.telemetry.latency_sink else {
            return;
        };
        match event {
            Event::OrderAccepted(e) => metrics.finish_order(&e.client_order_id, true),
            Event::OrderDenied(e) => metrics.finish_order(&e.client_order_id, false),
            Event::OrderRejected(e) => metrics.finish_order(&e.client_order_id, false),
            Event::OrderCanceled(e) => metrics.finish_order(&e.client_order_id, false),
            Event::OrderExpired(e) => metrics.finish_order(&e.client_order_id, false),
            Event::OrderFilled(e)
                if ctx
                    .core
                    .cache_rc()
                    .borrow()
                    .order(&e.client_order_id)
                    .is_some_and(|order| {
                        order.status() == OrderStatus::Filled || order.is_closed()
                    }) =>
            {
                metrics.finish_order(&e.client_order_id, false);
            }
            _ => {}
        }
    }
}

impl StrategyEventSink for MailboxDriver {
    fn on_market(&mut self, ctx: &DriverContext<'_>, event: MarketEvent<'_>) -> anyhow::Result<()> {
        match event {
            MarketEvent::Book(deltas, inputs) => self.deliver_book(ctx, deltas, inputs)?,
            MarketEvent::Quote(quote, inputs) => {
                if inputs.quotes {
                    self.deliver_quote(ctx, quote);
                }
            }
            MarketEvent::Trade(tick, inputs) => {
                if inputs.trades && self.mailbox.push_trade(*tick) {
                    Self::record_market_event_drop(ctx, "trade");
                }
            }
            MarketEvent::Bar(bar, deliver) => {
                if deliver && self.mailbox.push_bar(*bar) {
                    Self::record_bar_drop(ctx);
                }
            }
            MarketEvent::MarkFunding(event, _) => self.mailbox.push_mark_funding(event),
        }
        Ok(())
    }

    fn on_execution(&mut self, ctx: &DriverContext<'_>, event: ExecutionNotice) {
        match event {
            ExecutionNotice::Report(report) => {
                Self::record_report(ctx, &report);
                self.mailbox.push_execution(report);
            }
            ExecutionNotice::Submitted(id) => {
                if let Some(sink) = &ctx.telemetry.latency_sink {
                    sink.on_submitted(&id);
                }
            }
            ExecutionNotice::PendingUpdate(_) => {}
            ExecutionNotice::Rejected(rejection) => {
                eprintln!(
                    "strategy command rejected for {}: {}",
                    rejection.instrument_id, rejection.error.message
                );
            }
        }
    }
}

#[cfg(test)]
mod barrier_tests {
    use super::*;

    #[test]
    fn adjacent_quotes_can_merge_only_on_the_same_side_of_a_param_barrier() {
        use nautilus_model::types::{Price, Quantity};

        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mut mailbox =
            MarketMailbox::strict_ordered(vec![id], Arc::default(), 0, Arc::default(), true);
        let dir = tempfile::tempdir().unwrap();
        mailbox
            .enable_quote_conflation(
                StrategyId::from("VELO-TEST-1"),
                crate::AuditLog::open(dir.path().join("quotes.jsonl")).unwrap(),
                None,
            )
            .unwrap();
        let quote = |t: u64| {
            QuoteTick::new(
                id,
                Price::from("100.0"),
                Price::from("101.0"),
                Quantity::from("1.0"),
                Quantity::from("1.0"),
                t.into(),
                t.into(),
            )
        };
        assert!(!mailbox.push_quote(quote(1)));
        assert!(mailbox.push_quote(quote(2)));
        let (cut, _) = mailbox.param_barrier();
        assert!(!mailbox.push_quote(quote(3)));
        assert!(mailbox.push_quote(quote(4)));
        let mut frame = StepBatch::default();
        assert!(!mailbox.reached_barrier(cut));
        assert!(mailbox.drain_into_batch(&mut frame));
        assert_eq!(frame.quotes, [quote(2)]);
        assert!(mailbox.reached_barrier(cut));
        assert!(mailbox.drain_into_batch(&mut frame));
        assert_eq!(frame.quotes, [quote(4)]);
    }

    #[test]
    fn paused_bridge_delivers_clear_before_barrier_or_revokes_the_generation() {
        use nautilus_common::actor::DataActor;
        use nautilus_model::{
            data::{BarType, OrderBookDelta},
            types::{Price, Quantity},
        };
        use velo_engine_core::{
            bridge::{BridgeSubscriptions, BridgeTelemetry, VeloStrategyBridge},
            risk_guard::VeloRiskGuard,
        };

        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let bt = BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL");
        for bars in [4095u64, 4096, 4120] {
            let epoch = Arc::new(AtomicU64::new(7));
            let mailbox =
                MarketMailbox::strict_ordered(vec![id], epoch.clone(), 7, Arc::default(), false);
            let telemetry = BridgeTelemetry::default();
            let mut bridge = VeloStrategyBridge::new(
                StrategyId::from("VELO-TEST-1"),
                BridgeSubscriptions::single(id, true, false, true, vec![bt]).with_l2_frames(),
                MailboxDriver::new(mailbox.clone()),
                VeloRiskGuard::in_memory(),
                telemetry.clone(),
            );
            mailbox.set_paused(true);
            let px = Price::from("100.0");
            for t in 1..=bars {
                bridge
                    .on_bar(&Bar::new(
                        bt,
                        px,
                        px,
                        px,
                        px,
                        Quantity::from("1.0"),
                        t.into(),
                        t.into(),
                    ))
                    .unwrap();
            }
            let overflow = bars.saturating_sub(4096);
            assert_eq!(telemetry.bars_dropped.load(Ordering::Acquire), overflow);
            assert_eq!(epoch.load(Ordering::Acquire), 7);
            let mut clear = OrderBookDelta::clear(id, 1, 5000.into(), 5000.into());
            clear.flags = nautilus_model::enums::RecordFlag::F_LAST as u8;
            bridge
                .on_book_deltas(&OrderBookDeltas::new(id, vec![clear]))
                .unwrap();
            let (cut, _) = mailbox.param_barrier();
            assert!(!mailbox.reached_barrier(cut));
            assert_eq!(
                telemetry.market_events_dropped.load(Ordering::Acquire),
                overflow + u64::from(bars >= 4096)
            );
            if bars >= 4096 {
                assert_eq!(epoch.load(Ordering::Acquire), 8);
                continue;
            }
            assert_eq!(epoch.load(Ordering::Acquire), 7);
            mailbox.set_paused(false);
            let mut frame = StepBatch::default();
            for t in 1..=bars {
                assert!(mailbox.drain_into_batch(&mut frame));
                assert_eq!(frame.bars[0].ts_init.as_u64(), t);
            }
            assert!(!mailbox.reached_barrier(cut));
            assert!(mailbox.drain_into_batch(&mut frame));
            assert_eq!(frame.gaps, [(id, InputGap::BookDeltas)]);
            assert!(mailbox.reached_barrier(cut));
        }
    }

    #[test]
    fn pause_retains_gap_order_across_multiple_parameter_versions() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let mailbox =
            MarketMailbox::strict_ordered(vec![id], Arc::default(), 0, Arc::default(), false);
        assert!(!mailbox.push_timer(1));
        let (first, _) = mailbox.param_barrier();
        mailbox.set_paused(true);
        mailbox.invalidate_book(id);
        let (second, _) = mailbox.param_barrier();
        mailbox.invalidate_book(id);
        mailbox.clear();
        assert!(mailbox.reached_barrier(first));
        assert!(!mailbox.reached_barrier(second));
        let mut frame = StepBatch::default();
        assert!(mailbox.drain_into_batch(&mut frame));
        assert_eq!(frame.gaps, [(id, InputGap::BookDeltas)]);
        assert!(mailbox.reached_barrier(second));
        assert!(mailbox.drain_into_batch(&mut frame));
        assert_eq!(frame.gaps, [(id, InputGap::BookDeltas)]);
        assert!(!mailbox.drain_into_batch(&mut frame));
    }
}
