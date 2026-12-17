//! Session-owned subscriptions. Prices and sizes stay in the Nautilus cache.

use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    rc::{Rc, Weak},
    time::Duration,
};

use nautilus_core::UnixNanos;
use nautilus_model::{
    data::QuoteTick,
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use tokio::{sync::Notify, time::timeout};
use velo_command::protocol::{BookSnapshotResult, CommandError};
use velo_venues::OrderGate;

use super::{LiveNodeContext, manual::with_manual_desk};
use crate::manual_desk::ManualMarketUpdate;

const FIRST_TICK_TIMEOUT: Duration = Duration::from_secs(6);
pub(super) type ManualMarkets = Rc<RefCell<HashMap<InstrumentId, Weak<ManualMarket>>>>;

/// Each IPC session holds a strong reference until it switches, clears or disconnects.
pub struct ManualMarket {
    pub instrument_id: InstrumentId,
    markets: ManualMarkets,
    gate: Option<OrderGate>,
    // A retained cache entry can predate this subscription or connection.
    quote: Cell<Option<UnixNanos>>,
    book: Cell<Option<UnixNanos>>,
    mark: Cell<Option<UnixNanos>>,
    updated: Notify,
}

impl ManualMarket {
    fn observe(&self, update: ManualMarketUpdate) {
        let (channel, received) = match update {
            ManualMarketUpdate::Quote(ts) => (&self.quote, ts),
            ManualMarketUpdate::Book(ts) => (&self.book, ts),
            ManualMarketUpdate::Mark(ts) => (&self.mark, ts),
        };
        channel.set(Some(received));
        self.updated.notify_waiters();
    }

    // Use the socket's receive-time floor, not the time of the actor callback.
    // A mark can arrive before the first BBO and old ticks can still be queued.
    fn current(&self, channel: &Cell<Option<UnixNanos>>) -> Option<UnixNanos> {
        channel.get().filter(|received| {
            self.gate.as_ref().is_none_or(|gate| {
                let state = gate.state();
                state.ready && received.as_u64() >= state.opened_ns
            })
        })
    }

    pub(super) fn mark_ready(&self) -> bool {
        self.current(&self.mark).is_some()
    }

    async fn wait_for<T>(
        &self,
        name: &str,
        read: impl Fn() -> Option<T>,
    ) -> Result<T, CommandError> {
        timeout(FIRST_TICK_TIMEOUT, async {
            loop {
                if let Some(value) = read() {
                    return value;
                }
                self.updated.notified().await;
            }
        })
        .await
        .map_err(|_| {
            CommandError::new(
                "market_data_unavailable",
                format!(
                    "Waiting for a live {name} for {}. Retry the query.",
                    self.instrument_id
                ),
            )
        })
    }
}

impl Drop for ManualMarket {
    fn drop(&mut self) {
        self.markets.borrow_mut().remove(&self.instrument_id);
        // The desk may already be gone during node shutdown.
        let _ = with_manual_desk(|desk| {
            desk.stop_manual_stream(self.instrument_id);
            Ok(())
        });
    }
}

impl LiveNodeContext {
    pub(super) fn manual_market(&self, id: InstrumentId) -> Option<Rc<ManualMarket>> {
        self.manual_markets
            .borrow()
            .get(&id)
            .and_then(Weak::upgrade)
    }

    pub fn subscribe_manual_market(
        &self,
        id: InstrumentId,
    ) -> Result<Rc<ManualMarket>, CommandError> {
        if let Some(active) = self.manual_market(id) {
            return Ok(active);
        }
        // An existing strategy may own the mark stream. The venue adapter emits
        // changed marks only, so the cache may already hold its current value.
        let mark = if self
            .data_engine
            .borrow()
            .subscribed_mark_prices()
            .contains(&id)
        {
            self.cache.borrow().mark_price(&id).map(|m| m.ts_init)
        } else {
            None
        };
        let market = Rc::new(ManualMarket {
            instrument_id: id,
            markets: self.manual_markets.clone(),
            gate: self
                .adapter
                .as_ref()
                .and_then(|adapter| adapter.market_gate()),
            quote: Cell::default(),
            book: Cell::default(),
            mark: Cell::new(mark),
            updated: Notify::new(),
        });
        let weak = Rc::downgrade(&market);
        with_manual_desk(|desk| {
            desk.start_manual_stream(id, self.adapter.is_some(), move |event| {
                if let Some(market) = weak.upgrade() {
                    market.observe(event);
                }
            });
            Ok(())
        })?;
        self.manual_markets
            .borrow_mut()
            .insert(id, Rc::downgrade(&market));
        Ok(market)
    }

    // An explicit one-shot query can warm a cold cache without changing the session selection.
    pub(super) async fn manual_quote(
        &self,
        inst: &InstrumentAny,
    ) -> Result<QuoteTick, CommandError> {
        if self.adapter.is_none() {
            return self.cached_quote(inst);
        }
        let market = self.subscribe_manual_market(inst.id())?;
        market
            .wait_for("quote", || {
                let id = inst.id();
                let cache = self.cache.borrow();
                let quote = market
                    .current(&market.quote)
                    .and_then(|_| cache.quote(&id).copied());
                // BBO is change-driven. A two-sided L2 update can arrive first or
                // be newer. Preserve its venue and receive times without writing a tick.
                let top = market.current(&market.book).and_then(|received| {
                    let book = cache.order_book(&id)?;
                    if quote.is_some_and(|q| q.ts_event >= book.ts_last) {
                        return None;
                    }
                    QuoteTick::new_checked(
                        id,
                        book.best_bid_price()?,
                        book.best_ask_price()?,
                        book.best_bid_size()?,
                        book.best_ask_size()?,
                        book.ts_last,
                        received,
                    )
                    .ok()
                });
                self.check_cached_quote(top.or(quote)?).ok()
            })
            .await
    }

    pub(super) async fn manual_book(
        &self,
        inst: &InstrumentAny,
        depth: usize,
    ) -> Result<BookSnapshotResult, CommandError> {
        if self.adapter.is_none() {
            return self.query_book_from_cache(inst, depth);
        }
        let market = self.subscribe_manual_market(inst.id())?;
        market
            .wait_for("order book", || market.current(&market.book))
            .await?;
        self.query_book_from_cache(inst, depth)
    }
}
