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

use super::{LiveNodeContext, with_manual_desk};
use crate::manual_desk::ManualMarketUpdate;

const FIRST_TICK_TIMEOUT: Duration = Duration::from_secs(6);
pub(super) type ManualMarkets = Rc<RefCell<HashMap<InstrumentId, Weak<ManualMarket>>>>;
// Nautilus keeps event time on OrderBook, but not socket receive time.
// Retain only this stamp, never a duplicate price or size projection.
pub(super) type BookReceipts = Rc<RefCell<HashMap<InstrumentId, (UnixNanos, UnixNanos)>>>;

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
        self.market
            .manual_markets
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
            .node
            .data_engine
            .borrow()
            .subscribed_mark_prices()
            .contains(&id)
        {
            self.node.cache.borrow().mark_price(&id).map(|m| m.ts_init)
        } else {
            None
        };
        let market = Rc::new(ManualMarket {
            instrument_id: id,
            markets: self.market.manual_markets.clone(),
            gate: self
                .venue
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
            desk.start_manual_stream(id, self.venue.adapter.is_some(), move |event| {
                if let Some(market) = weak.upgrade() {
                    market.observe(event);
                }
            });
            Ok(())
        })?;
        self.market
            .manual_markets
            .borrow_mut()
            .insert(id, Rc::downgrade(&market));
        Ok(market)
    }

    // An explicit one-shot query can warm a cold cache without changing the session selection.
    pub(super) async fn manual_quote(
        &self,
        inst: &InstrumentAny,
    ) -> Result<QuoteTick, CommandError> {
        if self.venue.adapter.is_none() {
            return self.cached_quote(inst);
        }
        let market = self.subscribe_manual_market(inst.id())?;
        let stream = market.wait_for("quote", || {
            let id = inst.id();
            let cache = self.node.cache.borrow();
            let quote = market
                .current(&market.quote)
                .and_then(|_| cache.quote(&id).copied());
            // BBO is change-driven. A two-sided L2 update can arrive first or
            // be newer. Preserve its venue and receive times without writing a tick.
            let book = market
                .current(&market.book)
                .and_then(|received| cache.order_book(&id).map(|b| (b, received)));
            self.check_cached_quote(super::queries::best_top(quote, book)?)
                .ok()
        });
        if !self.venue.live_execution_enabled {
            return stream.await;
        }

        // Account recovery can finish before the quote subscription is
        // admitted. Race one read-only snapshot against the original wait.
        // Never seed the cache, mark the stream ready or update order risk.
        tokio::pin!(stream);
        tokio::select! {
            biased;
            result = &mut stream => result,
            snapshot = async {
                if let Some(gate)=&market.gate {
                    wait_for_quote_fallback(gate,||self.venue.adapter.as_ref().is_some_and(|a|a.quote_confirmed(inst.raw_symbol().as_str()))).await;
                }
                self.query_venue_quote(inst).await
            } => {
                if let Some(top) = super::queries::best_top(snapshot.ok(), None)
                    && top.instrument_id == inst.id()
                    && self.fresh_for_valuation(&top)
                {
                    return Ok(top);
                }
                stream.await
            }
        }
    }

    pub(super) async fn manual_book(
        &self,
        inst: &InstrumentAny,
        depth: usize,
    ) -> Result<BookSnapshotResult, CommandError> {
        if self.venue.adapter.is_none() {
            return self.query_book_from_cache(inst, depth);
        }
        let market = self.subscribe_manual_market(inst.id())?;
        market
            .wait_for("order book", || market.current(&market.book))
            .await?;
        self.query_book_from_cache(inst, depth)
    }
}

async fn wait_for_quote_fallback(gate: &OrderGate, confirmed: impl FnOnce() -> bool) {
    let mut state = gate.subscribe();
    let initial = *state.borrow_and_update();
    if initial.ready && confirmed() {
        let _ = state
            .wait_for(|s| !s.ready || s.generation != initial.generation)
            .await;
    }
}

#[tokio::test(start_paused = true)]
async fn market_quote_fallback_driven_by_gate_state_not_2s_sleep() {
    let gate = OrderGate::new(velo_venues::OrderDenial::MarketDisconnected);
    let now = tokio::time::Instant::now();
    gate.close();
    wait_for_quote_fallback(&gate, || true).await;
    gate.open(gate.state().generation);
    wait_for_quote_fallback(&gate, || false).await;
    assert_eq!(tokio::time::Instant::now(), now);
    let fallback = wait_for_quote_fallback(&gate, || true);
    tokio::pin!(fallback);
    tokio::select! {
        biased;
        ()=&mut fallback=>panic!("healthy subscription started a REST hedge"),
        ()=tokio::time::advance(Duration::from_secs(3))=>{}
    }
    tokio::select! {
        biased;
        ()=&mut fallback=>panic!("REST hedge on elapsed time"),
        ()=std::future::ready(())=>{}
    }
    gate.close();
    fallback.await;
    assert_eq!(now.elapsed(), Duration::from_secs(3));
}
