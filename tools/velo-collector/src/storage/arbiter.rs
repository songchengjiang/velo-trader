//! Per-coin continuity evidence. No socket or disk I/O in this module.
use crate::{
    config::WsConfig,
    validate::{ValidatedBook, ValidatedTrade},
};
use std::{collections::VecDeque, sync::Arc, time::Duration};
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

#[derive(Default)]
pub(super) struct RecentTradeWindow(VecDeque<ValidatedTrade>);
impl RecentTradeWindow {
    pub fn clear(&mut self) {
        self.0.clear()
    }
    pub fn matches(&self, t: &ValidatedTrade) -> Result<bool, &'static str> {
        for x in self.0.iter().rev().take_while(|x| x.time_ms >= t.time_ms) {
            if x.time_ms == t.time_ms && x.trade_id == t.trade_id {
                return if x == t {
                    Ok(true)
                } else {
                    Err("conflicting_trade_id")
                };
            }
        }
        Ok(false)
    }
    pub fn saturated_at(&self, ms: u64) -> bool {
        self.0.len() == 512 && self.0.front().is_some_and(|t| t.time_ms == ms)
    }
    pub fn push(&mut self, t: &ValidatedTrade) {
        if self.0.len() == 512 {
            self.0.pop_front();
        }
        self.0.push_back(t.clone());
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
    trades: usize,
    // Highest lost timestamp permits resetting each eviction gate only after catch-up.
    book_evicted: Option<u64>,
    trade_evicted: Option<u64>,
    missed: bool,
}
impl StandbyBuffer {
    // The standby ring is itself a bounded per-leg history. No second copy of
    // every trade is needed just for duplicate checks.
    pub fn matches(&self, t: &ValidatedTrade) -> Result<bool, &'static str> {
        for f in self.frames.iter().rev() {
            if let Frame::Trade(x) = f {
                if x.time_ms < t.time_ms {
                    break;
                }
                if x.time_ms == t.time_ms && x.trade_id == t.trade_id {
                    return if x == t {
                        Ok(true)
                    } else {
                        Err("conflicting_trade_id")
                    };
                }
            }
        }
        Ok(false)
    }
    fn remove(&mut self, i: usize) -> Frame {
        let f = self.frames.remove(i).unwrap();
        match f {
            Frame::Book(_) => self.books -= 1,
            Frame::Trade(_) => self.trades -= 1,
        }
        f
    }
    pub fn push(&mut self, f: Frame, window: u64, book: u64, trade: u64, seen: &RecentTradeWindow) {
        let now = f.time();
        let is_book = matches!(f, Frame::Book(_));
        if is_book {
            self.books += 1
        } else {
            self.trades += 1
        }
        self.frames.push_back(f);
        while self.books > 64
            || self.trades > 4096
            || self
                .frames
                .front()
                .is_some_and(|x| x.time().saturating_add(window) < now)
        {
            let i = if self.books > 64 || self.trades > 4096 {
                self.frames
                    .iter()
                    .position(|x| matches!(x, Frame::Book(_)) == is_book)
                    .unwrap()
            } else {
                0
            };
            match self.remove(i) {
                Frame::Book(b) if b.time_ms > book => self.book_evicted = Some(b.time_ms),
                Frame::Trade(t) if t.time_ms >= trade => self.trade_evicted = Some(t.time_ms),
                Frame::Trade(t) if seen.matches(&t) != Ok(true) => self.missed = true,
                _ => {}
            }
        }
    }

    pub fn prune(&mut self, book: u64, trade: u64, seen: &RecentTradeWindow) {
        if self.book_evicted.is_some_and(|x| x <= book) {
            self.book_evicted = None;
        }
        if self.trade_evicted.is_some_and(|x| x < trade) {
            self.trade_evicted = None;
        }
        self.frames.retain(|x| match x {
            Frame::Book(b) if b.time_ms < book => {
                self.books -= 1;
                false
            }
            Frame::Trade(t) if t.time_ms < trade && seen.matches(t) == Ok(true) => {
                self.trades -= 1;
                false
            }
            Frame::Trade(t) if t.time_ms < trade.saturating_sub(2000) => {
                self.missed |= seen.matches(t) != Ok(true);
                self.trades -= 1;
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
        if self.missed {
            return Err("ws_failover_missed_trade");
        }
        if self.book_evicted.is_some() || self.trade_evicted.is_some() {
            return Err("ws_failover_buffer_evicted");
        }
        let mut out = Vec::new();
        for f in self.frames {
            match &f {
                Frame::Book(b) if b.time_ms <= book => continue,
                Frame::Trade(t) => match seen.matches(t) {
                    Ok(true) => continue,
                    Ok(false) if t.time_ms >= trade && !seen.saturated_at(t.time_ms) => {}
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
    pub fn start(&mut self, leg: usize, epoch: u64, force: Arc<Notify>) {
        if epoch <= self.legs[leg].epoch {
            return;
        }
        self.legs[leg] = LegHealth {
            epoch,
            force: Some(force),
            ..Default::default()
        };
        if self.active != Some(leg) {
            self.standby = Default::default();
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
