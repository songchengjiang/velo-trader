//! Per-coin continuity evidence. No socket or disk I/O in this module.
use crate::{
    config::WsConfig,
    validate::{TradeSide, ValidatedBook, ValidatedTrade},
};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};

pub(super) enum Frame {
    Book(ValidatedBook),
    Trade(ValidatedTrade),
}
impl Frame {
    pub fn time(&self) -> u64 {
        match self {
            Self::Book(b) => b.time_ms,
            Self::Trade(t) => t.time_ms,
        }
    }
}

const STANDBY_TRADE_CAPACITY: usize = 4096;
type TradeSignatures = HashMap<String, (i128, i128, TradeSide)>;

// A timestamp can span many WS frames and Parquet row groups. Never discard
// part of a millisecond: an early ID may be repeated at the end of the burst.
#[derive(Default)]
pub(super) struct RecentTradeWindow {
    by_ms: BTreeMap<u64, TradeSignatures>,
    len: usize,
}
impl RecentTradeWindow {
    pub fn clear(&mut self) {
        self.by_ms.clear();
        self.len = 0;
    }
    pub fn matches(&self, t: &ValidatedTrade) -> Result<bool, &'static str> {
        match self
            .by_ms
            .get(&t.time_ms)
            .and_then(|ids| ids.get(&t.trade_id))
        {
            None => Ok(false),
            Some(&sig) if sig == (t.price_i128, t.size_i128, t.side) => Ok(true),
            Some(_) => Err("conflicting_trade_id"),
        }
    }
    fn insert(&mut self, t: ValidatedTrade) {
        let ids = self.by_ms.entry(t.time_ms).or_default();
        let old = ids.insert(t.trade_id, (t.price_i128, t.size_i128, t.side));
        debug_assert!(old.is_none(), "only append new trades");
        self.len += 1;
    }
    fn remove(&mut self, t: &ValidatedTrade) {
        let ids = self.by_ms.get_mut(&t.time_ms).expect("buffered timestamp");
        let removed = ids.remove(&t.trade_id);
        debug_assert!(removed.is_some());
        if ids.is_empty() {
            self.by_ms.remove(&t.time_ms);
        }
        self.len -= 1;
    }
    pub fn push(&mut self, t: ValidatedTrade) {
        self.insert(t);
        // Keep at least one standby ring of exact evidence. Older timestamps
        // without proof still fail closed during replay.
        while let Some((_, oldest)) = self.by_ms.first_key_value() {
            if self.len - oldest.len() < STANDBY_TRADE_CAPACITY {
                break;
            }
            self.len -= oldest.len();
            self.by_ms.pop_first();
        }
    }
}

#[derive(Default)]
pub(super) struct LegHealth {
    pub epoch: u64,
    // None means disconnected. ACK installs a per-session reset handle.
    pub force: Option<Arc<Notify>>,
    pub first: Option<u64>,
    pub book: u64,
    pub trade: u64,
    pub received: Option<Instant>,
}
impl LegHealth {
    pub fn observe(&mut self, f: &Frame, received: Instant) -> Result<(), &'static str> {
        match f {
            Frame::Book(b) => {
                if b.time_ms < self.book {
                    return Err("decreasing_book_time");
                }
                self.first.get_or_insert(b.time_ms);
                self.book = b.time_ms;
            }
            Frame::Trade(t) => {
                if t.time_ms < self.trade {
                    return Err("decreasing_trade_time");
                }
                self.trade = t.time_ms;
            }
        }
        self.received = Some(received);
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct StandbyBuffer {
    frames: VecDeque<Frame>,
    books: usize,
    trades: RecentTradeWindow,
    // A book is a complete snapshot. A later trade proves nothing about an earlier tid.
    book_evicted: Option<u64>,
    unconfirmed: Vec<ValidatedTrade>,
    missed: bool,
}
impl StandbyBuffer {
    // Index exactly the buffered trades. Scanning a burst for every new ID
    // would make the standby path quadratic even with a fast active leg.
    pub fn matches(&self, t: &ValidatedTrade) -> Result<bool, &'static str> {
        self.trades.matches(t)
    }
    fn remove(&mut self, i: usize) -> Frame {
        let f = self.frames.remove(i).unwrap();
        match f {
            Frame::Book(_) => self.books -= 1,
            Frame::Trade(ref t) => self.trades.remove(t),
        }
        f
    }
    fn evict_trade(&mut self, t: ValidatedTrade, seen: &RecentTradeWindow) {
        if self.missed || seen.matches(&t) == Ok(true) {
            return;
        }
        // Bound the evidence separately from replay. Losing proof closes the
        // failover gate for this session, even across a standby reconnect.
        if self.unconfirmed.len() == 512 {
            self.missed = true;
            self.unconfirmed.clear();
        } else {
            self.unconfirmed.push(t);
        }
    }

    pub fn confirm_trade(&mut self, active: &ValidatedTrade) {
        self.unconfirmed.retain(|t| {
            if t.time_ms < active.time_ms {
                self.missed = true;
                return false;
            }
            t != active
        });
    }

    pub fn discard_epoch(&mut self, seen: &RecentTradeWindow) {
        while let Some(f) = self.frames.pop_front() {
            if let Frame::Trade(t) = f {
                self.evict_trade(t, seen);
            }
        }
        self.books = 0;
        self.trades.clear();
        self.book_evicted = None;
    }

    pub fn push(&mut self, f: Frame, window: u64, book: u64, seen: &RecentTradeWindow) {
        let now = f.time();
        let is_book = matches!(f, Frame::Book(_));
        match &f {
            Frame::Book(_) => self.books += 1,
            Frame::Trade(t) => self.trades.insert(t.clone()),
        }
        self.frames.push_back(f);
        while self.books > 64
            || self.trades.len > STANDBY_TRADE_CAPACITY
            || self
                .frames
                .front()
                .is_some_and(|x| x.time().saturating_add(window) < now)
        {
            let i = if self.books > 64 || self.trades.len > STANDBY_TRADE_CAPACITY {
                self.frames
                    .iter()
                    .position(|x| matches!(x, Frame::Book(_)) == is_book)
                    .unwrap()
            } else {
                0
            };
            match self.remove(i) {
                Frame::Book(b) if b.time_ms > book => self.book_evicted = Some(b.time_ms),
                Frame::Trade(t) => self.evict_trade(t, seen),
                _ => {}
            }
        }
    }

    pub fn prune(&mut self, book: u64, trade: u64, seen: &RecentTradeWindow) {
        if self.book_evicted.is_some_and(|x| x <= book) {
            self.book_evicted = None;
        }
        self.frames.retain(|x| match x {
            Frame::Book(b) if b.time_ms < book => {
                self.books -= 1;
                false
            }
            Frame::Trade(t) if t.time_ms < trade && seen.matches(t) == Ok(true) => {
                self.trades.remove(t);
                false
            }
            Frame::Trade(t) if t.time_ms < trade.saturating_sub(2000) => {
                self.missed |= seen.matches(t) != Ok(true);
                self.trades.remove(t);
                false
            }
            _ => true,
        });
    }

    // Verify the entire replay before committing a single row.
    pub fn replay(
        self,
        book: u64,
        trade: u64,
        seen: &RecentTradeWindow,
    ) -> Result<Vec<Frame>, &'static str> {
        if self.missed || !self.unconfirmed.is_empty() {
            return Err("ws_failover_missed_trade");
        }
        if self.book_evicted.is_some() {
            return Err("ws_failover_buffer_evicted");
        }
        let mut out = Vec::new();
        for f in self.frames {
            match &f {
                Frame::Book(b) if b.time_ms <= book => continue,
                Frame::Trade(t) => match seen.matches(t) {
                    Ok(true) => continue,
                    Ok(false) if t.time_ms >= trade => {}
                    _ => return Err("ws_failover_missed_trade"),
                },
                _ => {}
            }
            out.push(f)
        }
        out.sort_by_key(Frame::time);
        Ok(out)
    }
}

pub(super) struct DualLegArbitrator {
    pub cfg: WsConfig,
    pub legs: [LegHealth; 2],
    pub active: Option<usize>,
    pub standby: StandbyBuffer,
    pub last_switch: Option<Instant>,
}
impl DualLegArbitrator {
    pub fn new(cfg: WsConfig) -> Self {
        Self {
            cfg,
            legs: Default::default(),
            active: None,
            standby: Default::default(),
            last_switch: None,
        }
    }
    pub fn start(&mut self, leg: usize, epoch: u64, force: Arc<Notify>, seen: &RecentTradeWindow) {
        if epoch <= self.legs[leg].epoch {
            return;
        }
        self.legs[leg] = LegHealth {
            epoch,
            force: Some(force),
            ..Default::default()
        };
        if self.active != Some(leg) {
            self.standby.discard_epoch(seen);
        }
    }
    pub fn stalled(&self, leg: usize, book: u64) -> bool {
        self.legs[leg].book > book.saturating_add(self.cfg.stall_failover_ms)
            && self
                .last_switch
                .is_none_or(|t| t.elapsed() >= Duration::from_millis(self.cfg.failover_cooldown_ms))
    }
    pub fn ready(&self, leg: usize, book: u64) -> bool {
        let h = &self.legs[leg];
        h.force.is_some()
            && h.first.is_some_and(|t| t <= book)
            && h.received
                .is_some_and(|t| t.elapsed() <= Duration::from_secs(self.cfg.pong_timeout_secs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_bursts_are_evicted_whole_and_unknown_old_trades_block_replay() {
        let tick = |ms, id: usize| ValidatedTrade {
            time_ms: ms,
            price_i128: 1,
            size_i128: 1,
            side: TradeSide::Buy,
            trade_id: id.to_string(),
        };
        let mut seen = RecentTradeWindow::default();
        for id in 0..=STANDBY_TRADE_CAPACITY {
            seen.push(tick(1, id));
        }
        for id in 1..STANDBY_TRADE_CAPACITY {
            seen.push(tick(2, id));
        }
        assert_eq!(seen.matches(&tick(1, 0)), Ok(true));
        seen.push(tick(2, 0));
        assert_eq!(seen.len, STANDBY_TRADE_CAPACITY);
        assert_eq!(seen.matches(&tick(1, 0)), Ok(false));
        assert_eq!(seen.matches(&tick(2, 0)), Ok(true));
        let mut standby = StandbyBuffer::default();
        standby.push(Frame::Trade(tick(1, 0)), 1000, 1, &seen);
        assert!(matches!(
            standby.replay(1, 2, &seen),
            Err("ws_failover_missed_trade")
        ));
    }
}
