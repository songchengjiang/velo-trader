// SPDX-License-Identifier: LGPL-3.0-or-later
//! Per-instance visible market progress, shared by admission and dispatch.

use std::{
    collections::{BTreeSet, HashMap},
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{
    data::{Bar, BarType, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{BookAction, RecordFlag},
    identifiers::InstrumentId,
    instruments::InstrumentAny,
};
use velo_command::protocol::CommandError;
use velo_strategy_step::{Feed, InputGap, RolePlan, StepBatch};

use crate::bridge::BridgeSubscriptions;

// A snapshot resets the sequence. For incremental books, check continuity
// within the frame now and against the preceding visible frame on commit.
enum BookStart {
    Snapshot,
    Continuation(u64),
    Invalid,
}

struct BookProgress {
    id: InstrumentId,
    time: u64,
    received: u64,
    sequence: u64,
    start: BookStart,
}

fn follows(previous: u64, next: u64) -> bool {
    (previous..=previous.saturating_add(1)).contains(&next)
}

impl From<&OrderBookDeltas> for BookProgress {
    fn from(d: &OrderBookDeltas) -> Self {
        let start = if RecordFlag::F_SNAPSHOT.matches(d.flags)
            || d.deltas
                .first()
                .is_some_and(|l| l.action == BookAction::Clear)
        {
            BookStart::Snapshot
        } else if let Some(first) = d.deltas.first()
            && d.deltas
                .windows(2)
                .all(|pair| follows(pair[0].sequence, pair[1].sequence))
        {
            BookStart::Continuation(first.sequence)
        } else {
            BookStart::Invalid
        };
        Self {
            id: d.instrument_id,
            time: d.ts_event.as_u64(),
            received: d.ts_init.as_u64(),
            sequence: d.sequence,
            start,
        }
    }
}

/// Inputs retained until an isolated strategy acknowledges its frame.
/// No prices, sizes or depth images from the order book cross back to the gate.
pub struct PendingProgress {
    gaps: Vec<Feed>,
    books: Vec<BookProgress>,
    quotes: Vec<QuoteTick>,
    trades: Vec<TradeTick>,
    bars: Vec<Bar>,
}

impl From<&StepBatch> for PendingProgress {
    fn from(batch: &StepBatch) -> Self {
        Self {
            gaps: batch.gaps.clone(),
            books: batch.book_deltas.iter().map(BookProgress::from).collect(),
            quotes: batch.quotes.clone(),
            trades: batch.trades.clone(),
            bars: batch.bars.clone(),
        }
    }
}

#[derive(Debug, Default)]
struct Progress {
    visible: HashMap<Feed, u64>,
    gaps: HashMap<Feed, u64>,
    positions: HashMap<InstrumentId, u64>,
    stopped: bool,
    books: HashMap<InstrumentId, u64>,
    book_floor: HashMap<InstrumentId, u64>,
    bars: HashMap<BarType, u64>,
    ready: BTreeSet<String>,
    connection: u64,
}

type ConnectionReader = Arc<dyn Fn() -> (bool, u64, u64) + Send + Sync>;

#[derive(Clone)]
pub struct RoleGate {
    pub plan: Arc<RolePlan>,
    pub instruments: Arc<Vec<InstrumentAny>>,
    progress: Arc<Mutex<Progress>>,
    generation: Option<(u64, Arc<AtomicU64>)>,
    connection: Option<ConnectionReader>,
    realtime: bool,
}

impl fmt::Debug for RoleGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RoleGate")
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

impl RoleGate {
    #[must_use]
    pub fn new(plan: RolePlan, instruments: Vec<InstrumentAny>) -> Self {
        Self {
            plan: Arc::new(plan),
            instruments: Arc::new(instruments),
            progress: Default::default(),
            generation: None,
            connection: None,
            realtime: false,
        }
    }

    /// Read readiness, connection generation, and local open time on each check.
    pub fn live_with_clock(&mut self, read: impl Fn() -> (bool, u64, u64) + Send + Sync + 'static) {
        self.progress.lock().unwrap().connection = read().1;
        self.connection = Some(Arc::new(read));
        self.realtime = true;
    }

    pub fn bind_generation(&mut self, epoch: u64, current: Arc<AtomicU64>) {
        self.generation = Some((epoch, current));
    }

    #[must_use]
    pub fn bridge_subscriptions(
        &self,
        mark_funding: bool,
        timer_ms: Option<u64>,
    ) -> BridgeSubscriptions {
        BridgeSubscriptions::from_role_gate(self.clone(), mark_funding, timer_ms)
    }

    fn feeds(&self) -> Vec<Feed> {
        let mut feeds = Vec::new();
        for (&id, s) in self
            .plan
            .session
            .instrument_table
            .iter()
            .zip(&self.plan.session.subscriptions)
        {
            if s.quote {
                feeds.push((id, InputGap::Quote));
            }
            if s.trade {
                feeds.push((id, InputGap::Trade));
            }
            if s.book_deltas {
                feeds.push((id, InputGap::BookDeltas));
            }
        }
        feeds.extend(
            self.plan
                .bars
                .values()
                .copied()
                .map(|bt| (bt.instrument_id(), InputGap::Bar(bt))),
        );
        feeds
    }

    pub fn reconnect(&self) -> Vec<Feed> {
        let Some(read) = &self.connection else {
            return Vec::new();
        };
        let (_, generation, _) = read();
        let mut p = self.progress.lock().unwrap();
        if generation == p.connection {
            return Vec::new();
        }
        p.connection = generation;
        p.visible.clear();
        p.ready.clear();
        p.bars.clear();
        p.books.clear();
        p.book_floor.clear();
        self.feeds()
    }

    fn ttl(source: InputGap) -> u64 {
        match source {
            InputGap::Bar(bt) => period(bt),
            InputGap::Trade => 30_000_000_000,
            InputGap::Quote | InputGap::BookDeltas => 5_000_000_000,
        }
    }

    fn healthy(p: &Progress, feed: &Feed, now: u64) -> bool {
        p.visible.get(feed).is_some_and(|ts| {
            now.checked_sub(*ts)
                .is_some_and(|age| age < Self::ttl(feed.1))
        })
    }

    fn feed_warning(p: &Progress, feed: &Feed, now: u64) -> String {
        format!(
            "Missing or stale {} {:?} (visible_ns={:?}, now_ns={now})",
            feed.0,
            feed.1,
            p.visible.get(feed),
        )
    }

    #[must_use]
    pub fn feed_warnings(&self) -> Vec<String> {
        let now = if self.realtime {
            get_atomic_clock_realtime().get_time_ns().as_u64()
        } else {
            self.visible_clock()
        };
        let p = self.progress.lock().unwrap();
        self.feeds()
            .into_iter()
            .filter(|feed| !Self::healthy(&p, feed, now))
            .map(|feed| Self::feed_warning(&p, &feed, now))
            .collect()
    }

    pub fn accept_live(&self, ts_init: u64) -> bool {
        let Some(read) = &self.connection else {
            return true;
        };
        let p = self.progress.lock().unwrap();
        let (ready, generation, opened_ns) = read();
        ready && generation == p.connection && ts_init >= opened_ns
    }

    #[must_use]
    pub fn is_live_connected(&self) -> bool {
        let p = self.progress.lock().unwrap();
        self.connected(&p)
    }

    fn connected(&self, p: &Progress) -> bool {
        self.connection.as_ref().is_none_or(|read| {
            let (ready, generation, _) = read();
            ready && generation == p.connection
        })
    }

    pub fn gap(&self, feed: Feed) {
        let mut p = self.progress.lock().unwrap();
        p.visible.remove(&feed);
        *p.gaps.entry(feed).or_default() += 1;
        match feed.1 {
            InputGap::BookDeltas => {
                p.books.remove(&feed.0);
            }
            InputGap::Bar(bt) => {
                p.bars.remove(&bt);
            }
            _ => {}
        }
    }

    pub fn warmed(&self, aliases: Vec<String>) {
        let mut p = self.progress.lock().unwrap();
        if self.connected(&p) {
            p.ready = aliases.into_iter().collect();
        }
    }

    pub fn quote(&self, q: &QuoteTick) {
        let valid = q.bid_price.as_f64() > 0.0
            && q.ask_price > q.bid_price
            && !q.bid_size.is_zero()
            && !q.ask_size.is_zero();
        self.update(
            (q.instrument_id, InputGap::Quote),
            q.ts_event.as_u64(),
            |_| valid,
        );
    }

    pub fn trade(&self, t: &TradeTick) {
        self.update(
            (t.instrument_id, InputGap::Trade),
            t.ts_event.as_u64(),
            |_| true,
        );
    }

    pub fn book(&self, d: &OrderBookDeltas) {
        self.apply_book(BookProgress::from(d));
    }

    // Revoke queued decisions as soon as the bridge receives the clear. A
    // previously queued frame may still be awaiting the worker's reply.
    pub fn invalidate_book(&self, id: InstrumentId, received: u64) {
        let mut p = self.progress.lock().unwrap();
        let feed = (id, InputGap::BookDeltas);
        p.visible.remove(&feed);
        *p.gaps.entry(feed).or_default() += 1;
        p.books.remove(&id);
        p.book_floor.insert(id, received);
    }

    fn apply_book(&self, book: BookProgress) {
        self.update((book.id, InputGap::BookDeltas), book.time, |p| {
            if let Some(&floor) = p.book_floor.get(&book.id) {
                if book.received < floor || !matches!(book.start, BookStart::Snapshot) {
                    return false;
                }
                p.book_floor.remove(&book.id);
            }
            if !matches!(book.start, BookStart::Snapshot) {
                let previous = p.books.remove(&book.id);
                let BookStart::Continuation(first) = book.start else {
                    return false;
                };
                if !previous.is_some_and(|seq| follows(seq, first)) {
                    return false;
                }
            }
            p.books.insert(book.id, book.sequence);
            true
        });
    }

    pub fn commit(&self, pending: PendingProgress) {
        for gap in pending.gaps {
            self.gap(gap);
        }
        for book in pending.books {
            self.apply_book(book);
        }
        for q in &pending.quotes {
            self.quote(q);
        }
        for t in &pending.trades {
            self.trade(t);
        }
        for b in &pending.bars {
            self.bar(b);
        }
    }

    pub fn bar(&self, b: &Bar) {
        let ts = b.ts_event.as_u64();
        let closed = if self.realtime {
            b.ts_event <= get_atomic_clock_realtime().get_time_ns()
        } else {
            b.ts_event <= b.ts_init
        };
        self.update((b.instrument_id(), InputGap::Bar(b.bar_type)), ts, |p| {
            closed
                && p.bars
                    .insert(b.bar_type, ts)
                    .is_none_or(|prev| prev.checked_add(period(b.bar_type)) == Some(ts))
        });
    }

    fn update(&self, feed: Feed, ts: u64, valid: impl FnOnce(&mut Progress) -> bool) {
        let mut p = self.progress.lock().unwrap();
        if !self.connected(&p) {
            return;
        }
        if valid(&mut p) && p.visible.get(&feed).is_none_or(|v| *v <= ts) {
            p.visible.insert(feed, ts);
        } else {
            p.visible.remove(&feed);
        }
    }

    #[must_use]
    pub fn visible_clock(&self) -> u64 {
        self.progress
            .lock()
            .unwrap()
            .visible
            .values()
            .copied()
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn position_changed(&self, id: InstrumentId) {
        if self.plan.required.contains_key(&id) {
            *self
                .progress
                .lock()
                .unwrap()
                .positions
                .entry(id)
                .or_default() += 1;
        }
    }

    pub(crate) fn stop(&self) {
        self.progress.lock().unwrap().stopped = true;
    }

    pub fn check(&self, id: InstrumentId, opening: bool, now: u64) -> Result<(), CommandError> {
        let p = self.progress.lock().unwrap();
        self.check_locked(&p, id, opening, now)
    }

    /// Pin the original inputs' earliest expiry so newer ticks cannot extend an old decision.
    pub fn lease(
        &self,
        id: InstrumentId,
        opening: bool,
        now: u64,
    ) -> Result<DispatchLease, CommandError> {
        let p = self.progress.lock().unwrap();
        self.check_locked(&p, id, opening, now)?;
        let (mut expires, mut gaps) = (None, Vec::new());
        if opening {
            for feed in &self.plan.required[&id].feeds {
                let end = p.visible[feed].saturating_add(Self::ttl(feed.1));
                expires = Some(end.min(expires.unwrap_or(u64::MAX)));
                gaps.push((*feed, p.gaps.get(feed).copied().unwrap_or_default()));
            }
        }
        Ok(DispatchLease {
            gate: self.clone(),
            id,
            expires,
            gaps,
            connection: p.connection,
            position: (!opening).then(|| p.positions.get(&id).copied().unwrap_or_default()),
        })
    }

    fn check_locked(
        &self,
        p: &Progress,
        id: InstrumentId,
        opening: bool,
        now: u64,
    ) -> Result<(), CommandError> {
        if p.stopped
            || self
                .generation
                .as_ref()
                .is_some_and(|(e, g)| g.load(Ordering::Acquire) != *e)
        {
            return Err(CommandError::new(
                "stale_run_epoch",
                "Strategy generation is frozen",
            ));
        }
        let required = self.plan.required.get(&id).ok_or_else(|| {
            CommandError::new(
                "unauthorized_instrument",
                "Target is outside the trading binding",
            )
        })?;
        if !opening {
            return Ok(());
        }
        if !self.connected(p) {
            return Err(CommandError::new(
                "feed_disconnected",
                "Waiting for market recovery",
            ));
        }
        for feed in &required.feeds {
            if !Self::healthy(p, feed, now) {
                return Err(CommandError::new(
                    "stale_dependency",
                    Self::feed_warning(p, feed, now),
                ));
            }
        }
        if !required.indicators.is_subset(&p.ready) {
            return Err(CommandError::new(
                "cold_indicator",
                "Required indicator is not warmed up",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct DispatchLease {
    gate: RoleGate,
    id: InstrumentId,
    pub expires: Option<u64>,
    gaps: Vec<(Feed, u64)>,
    connection: u64,
    position: Option<u64>,
}

impl DispatchLease {
    #[must_use]
    pub fn valid(&self, now: u64) -> bool {
        let p = self.gate.progress.lock().unwrap();
        self.gate
            .check_locked(&p, self.id, self.position.is_none(), now)
            .is_ok()
            && self.expires.is_none_or(|expiry| now < expiry)
            && self
                .gaps
                .iter()
                .all(|(feed, version)| p.gaps.get(feed).copied().unwrap_or_default() == *version)
            && match self.position {
                Some(version) => p.positions.get(&self.id).copied().unwrap_or_default() == version,
                None => p.connection == self.connection,
            }
    }
}

fn period(bt: BarType) -> u64 {
    bt.spec().timedelta().as_nanos() as u64
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use nautilus_model::types::{Price, Quantity};
    use velo_command::{
        binding::{IndicatorInput, RoleSpec},
        strategy::StrategyIndicatorSubscriptions,
    };

    use super::*;

    const BTC: &str = "BTC-USD-PERP.HYPERLIQUID";
    const ETH: &str = "ETH-USD-PERP.HYPERLIQUID";
    const SOL: &str = "SOL-USD-PERP.HYPERLIQUID";

    fn make_gate() -> RoleGate {
        let roles: Vec<RoleSpec> = serde_json::from_str(r#"[
            {"name":"leader","permission":"observe","inputs":["quote","bar:1m"]},
            {"name":"target","permission":"trade","inputs":["quote"],"depends_on":["indicator:signal"]},
            {"name":"unrelated","permission":"observe","inputs":["trade"]},
            {"name":"other","permission":"trade","inputs":["quote"]}
        ]"#).unwrap();
        let decl = StrategyIndicatorSubscriptions {
            roles,
            indicator_inputs: BTreeMap::from([(
                "signal".into(),
                vec![IndicatorInput {
                    role: "leader".into(),
                    input: "bar:1m".into(),
                }],
            )]),
            ..Default::default()
        };
        let map = BTreeMap::from([
            ("leader".into(), BTC.into()),
            ("target".into(), ETH.into()),
            ("unrelated".into(), "DOGE-USD-PERP.HYPERLIQUID".into()),
            ("other".into(), SOL.into()),
        ]);
        RoleGate::new(RolePlan::compile(&decl, &map).unwrap().unwrap(), vec![])
    }

    fn quote(id: &str, ts: u64) -> QuoteTick {
        QuoteTick::new(
            id.into(),
            Price::from("9"),
            Price::from("10"),
            Quantity::from("1"),
            Quantity::from("1"),
            ts.into(),
            ts.into(),
        )
    }

    fn bar(ts: u64) -> Bar {
        let bt: BarType = "BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL".into();
        let p = Price::from("10");
        Bar::new(bt, p, p, p, p, Quantity::from("1"), ts.into(), ts.into())
    }

    #[test]
    fn staged_books_only_advance_on_commit_and_require_continuous_sequences() {
        use nautilus_model::{
            data::{BookOrder, OrderBookDelta},
            enums::OrderSide,
        };
        let gate = make_gate();
        let id = InstrumentId::from(BTC);
        let snapshot = |seq: u64| {
            let clear = OrderBookDelta::clear(id, seq, seq.into(), seq.into());
            OrderBookDeltas::new(id, vec![clear])
        };
        let updates = |seqs: &[u64]| {
            let order = BookOrder {
                side: Some(OrderSide::Buy),
                price: Price::from("100"),
                size: Quantity::from("1"),
                order_id: 0,
            };
            let rows = seqs.iter().map(|&seq| {
                OrderBookDelta::new(
                    id,
                    BookAction::Update,
                    order,
                    0,
                    seq,
                    seq.into(),
                    seq.into(),
                )
            });
            OrderBookDeltas::new(id, rows.collect())
        };
        let stage = |books| {
            PendingProgress::from(&StepBatch {
                book_deltas: books,
                ..Default::default()
            })
        };
        let pending = stage(vec![snapshot(2), updates(&[2, 3, 3, 4])]);
        assert_eq!(gate.visible_clock(), 0);
        gate.commit(pending);
        assert_eq!(gate.visible_clock(), 4);
        // The baseline is tested at commit, even if a gap arrived in flight.
        let pending = stage(vec![updates(&[5])]);
        gate.gap((id, InputGap::BookDeltas));
        gate.commit(pending);
        assert_eq!(gate.visible_clock(), 0);
        for seqs in [&[8, 10][..], &[9][..], &[8, 7][..]] {
            gate.book(&snapshot(7));
            gate.commit(stage(vec![updates(seqs)]));
            assert_eq!(gate.visible_clock(), 0);
            gate.book(&updates(&[8]));
            assert_eq!(gate.visible_clock(), 0);
        }
        gate.commit(stage(vec![snapshot(12)]));
        assert_eq!(gate.visible_clock(), 12);
        let queued = stage(vec![snapshot(13)]);
        gate.invalidate_book(id, 14);
        assert_eq!(gate.visible_clock(), 0);
        gate.commit(queued);
        assert_eq!(gate.visible_clock(), 0);
        gate.commit(stage(vec![snapshot(15)]));
        assert_eq!(gate.visible_clock(), 15);
    }

    #[test]
    fn bar_freshness_uses_exclusive_close_in_live_and_historical_modes() {
        let close = 60_000_000_000;
        let next = close * 2;
        let target = InstrumentId::from(ETH);
        for (live, receipt) in [(true, close - 1), (true, next - 1), (false, next - 1)] {
            let mut gate = make_gate();
            if live {
                gate.live_with_clock(|| (true, 1, 0));
            }
            let mut signal = bar(close);
            signal.ts_init = receipt.into();
            gate.bar(&signal);
            gate.warmed(vec!["signal".into()]);
            gate.quote(&quote(ETH, next - 1));
            let lease = gate.lease(target, true, next - 1).unwrap();
            assert_eq!(lease.expires, Some(next));
            assert!(lease.valid(next - 1));
            gate.quote(&quote(ETH, next));
            assert!(!lease.valid(next));
            assert_eq!(
                gate.check(target, true, next).unwrap_err().code,
                "stale_dependency"
            );
        }
        let historical = make_gate();
        let mut early = bar(close);
        early.ts_init = (close - 1).into();
        historical.bar(&early);
        assert_eq!(historical.visible_clock(), 0);
    }

    #[test]
    fn writer_leases_pin_expiry_and_revoke_independently() {
        let mut gate = make_gate();
        let epoch = Arc::new(AtomicU64::new(1));
        gate.bind_generation(1, epoch.clone());
        let id = InstrumentId::from(ETH);
        let now = 119_000_000_000;
        gate.quote(&quote(ETH, now));
        gate.bar(&bar(60_000_000_000));
        gate.warmed(vec!["signal".into()]);
        let lease = gate.lease(id, true, now).unwrap();
        assert_eq!(lease.expires, Some(120_000_000_000));
        assert!(lease.valid(now));
        gate.warmed(vec![]);
        assert!(!lease.valid(now));
        gate.warmed(vec!["signal".into()]);
        gate.bar(&bar(120_000_000_000));
        assert!(!lease.valid(120_000_000_000));
        let now = 120_000_000_000;
        let after = gate.lease(id, true, now).unwrap();
        gate.gap((id, InputGap::Quote));
        gate.quote(&quote(ETH, now));
        assert!(!after.valid(now));
        let reduce = gate.lease(id, false, now).unwrap();
        gate.position_changed(SOL.into());
        assert!(reduce.valid(now));
        gate.position_changed(id);
        assert!(!reduce.valid(now));
        let latest = gate.lease(id, false, now).unwrap();
        epoch.store(2, Ordering::Release);
        assert!(!latest.valid(now));
    }

    #[test]
    fn target_and_dependency_are_checked_independently() {
        let mut g = make_gate();
        let epoch = Arc::new(AtomicU64::new(1));
        g.bind_generation(1, epoch.clone());
        let minute = 60_000_000_000;
        let now = minute + 20_000_000_000;
        let target = InstrumentId::from(ETH);
        g.quote(&quote(BTC, now));
        g.quote(&quote(ETH, now));
        g.quote(&quote(SOL, now));
        assert!(g.check(target, true, now).is_err());
        assert!(g.check(target, false, now).is_ok());
        assert!(g.check(BTC.into(), false, now).is_err());
        assert!(g.check(SOL.into(), true, now).is_ok());
        g.bar(&bar(minute));
        assert_eq!(
            g.check(target, true, now).unwrap_err().code,
            "cold_indicator"
        );
        g.warmed(vec!["signal".into()]);
        assert!(g.check(target, true, now).is_ok());
        g.quote(&quote(ETH, minute * 2));
        g.quote(&quote(BTC, minute * 2));
        assert!(g.check(target, true, minute * 2).is_err());
        g.bar(&bar(3 * minute));
        g.quote(&quote(ETH, 3 * minute));
        assert!(g.check(target, true, 3 * minute).is_err());
        g.bar(&bar(4 * minute));
        g.quote(&quote(ETH, 4 * minute));
        assert!(g.check(target, true, 4 * minute).is_ok());
        g.gap((BTC.into(), InputGap::Bar(bar(minute).bar_type)));
        assert!(g.check(target, true, 4 * minute).is_err());
        assert!(g.check(target, false, 4 * minute).is_ok());
        g.bar(&bar(4 * minute));
        assert!(g.check(target, true, 4 * minute).is_ok());
        let link = Arc::new(AtomicU64::new(0));
        let state = link.clone();
        g.live_with_clock(move || (true, state.load(Ordering::Acquire), 0));
        link.store(1, Ordering::Release);
        assert_eq!(
            g.check(target, true, 4 * minute).unwrap_err().code,
            "feed_disconnected"
        );
        assert!(!g.reconnect().is_empty());
        assert!(g.check(target, true, 4 * minute).is_err());
        epoch.store(2, Ordering::Release);
        assert_eq!(
            g.check(target, true, 4 * minute).unwrap_err().code,
            "stale_run_epoch"
        );
    }
}
