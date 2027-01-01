// SPDX-License-Identifier: LGPL-3.0-or-later
//! The worker only sees its startup seed and frames already delivered to it.
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use nautilus_model::{data::QuoteTick, identifiers::InstrumentId};
use velo_command::{
    protocol::{CommandError, InstrumentInfo},
    strategy::{StrategyQueryResult, normalize_strategy_data},
};
use velo_strategy_step::{BookSnapshot, InputGap, Session, StrategyMarketSnapshot, StrategyQuery};

/// Historical queries already execute synchronously against the engine cache.
/// Threaded queries are answered here even on misses, never via a host request.
#[derive(Default)]
pub(super) struct LocalMarket {
    books: HashMap<InstrumentId, BookSnapshot>,
    awaiting_book: HashSet<InstrumentId>,
    worker: Option<WorkerView>,
    deferred: Option<DeferredQuoteBook>,
}

type BookReader = Box<dyn Fn(&QuoteTick, usize) -> Option<BookSnapshot>>;

struct DeferredQuoteBook {
    read: BookReader,
    frame: Option<(QuoteTick, usize)>,
}

fn quote_snapshot(q: QuoteTick) -> BookSnapshot {
    BookSnapshot {
        instrument_id: q.instrument_id,
        bids: vec![(q.bid_price.as_f64(), q.bid_size.as_f64())],
        asks: vec![(q.ask_price.as_f64(), q.ask_size.as_f64())],
        ts_ms: q.ts_event.as_millis(),
    }
}

struct WorkerView {
    instruments: HashMap<InstrumentId, InstrumentInfo>,
    aliases: HashMap<String, Option<InstrumentId>>,
    quotes: HashMap<InstrumentId, QuoteTick>,
    delta_instruments: HashSet<InstrumentId>,
    freshness: Option<Duration>,
}

impl LocalMarket {
    pub(super) fn is_worker(&self) -> bool {
        self.worker.is_some()
    }

    pub(super) fn bind(
        &mut self,
        session: &Session,
        seed: StrategyMarketSnapshot,
    ) -> Result<(), String> {
        let bound = |id| session.instrument_table.contains(&id);
        if seed.quotes.iter().any(|q| !bound(q.instrument_id))
            || seed.books.iter().any(|b| !bound(b.instrument_id))
        {
            return Err("Unbound market in strategy snapshot".into());
        }
        let mut aliases = HashMap::new();
        let mut instruments = HashMap::new();
        for i in seed.instruments {
            let id = i
                .instrument
                .parse::<InstrumentId>()
                .map_err(|e| e.to_string())?;
            if !bound(id) {
                return Err("Unbound market in strategy snapshot".into());
            }
            let symbol = id.symbol.as_str().to_ascii_uppercase();
            let short = symbol.strip_suffix("-USD-PERP").unwrap_or(&symbol);
            for name in [i.symbol.as_str(), &i.instrument, &symbol, short] {
                aliases
                    .entry(name.to_ascii_uppercase())
                    .and_modify(|entry| {
                        if *entry != Some(id) {
                            *entry = None; // ambiguous raw symbol, use the canonical ID
                        }
                    })
                    .or_insert(Some(id));
            }
            instruments.insert(id, i);
        }
        self.deferred = None;
        self.worker = Some(WorkerView {
            instruments,
            aliases,
            quotes: HashMap::new(),
            delta_instruments: session
                .instrument_table
                .iter()
                .zip(&session.subscriptions)
                .filter_map(|(&id, s)| s.book_deltas.then_some(id))
                .collect(),
            freshness: seed.freshness,
        });
        for q in seed.quotes {
            self.quote(q, None);
        }
        for book in seed.books {
            self.update_book(book);
        }
        Ok(())
    }

    pub(super) fn update_book(&mut self, book: BookSnapshot) {
        if !self.awaiting_book.contains(&book.instrument_id) {
            if let Some(deferred) = &mut self.deferred {
                deferred.frame = None;
            }
            self.books.insert(book.instrument_id, book);
        }
    }

    pub(super) fn book_in_sync(&mut self, id: InstrumentId) {
        self.awaiting_book.remove(&id);
    }

    pub(super) fn quote(&mut self, q: QuoteTick, book: Option<&BookSnapshot>) {
        if let Some(worker) = &mut self.worker {
            worker.quotes.insert(q.instrument_id, q);
        }
        if let Some(deferred) = &mut self.deferred {
            // A new frame invalidates even a book with the same millisecond timestamp.
            if book.is_none() && !self.awaiting_book.contains(&q.instrument_id) {
                deferred.frame = Some((q, 0));
                return;
            }
            deferred.frame = None;
        }
        // While L2 resynchronizes, the independent BBO is still usable.
        let book = book.filter(|_| !self.awaiting_book.contains(&q.instrument_id));
        self.books.insert(
            q.instrument_id,
            book.cloned().unwrap_or_else(|| quote_snapshot(q)),
        );
    }

    pub(super) fn gap(&mut self, id: InstrumentId, source: InputGap) {
        if matches!(source, InputGap::Quote | InputGap::BookDeltas) {
            self.books.remove(&id);
            if let Some(deferred) = &mut self.deferred
                && deferred.frame.is_some_and(|(q, _)| q.instrument_id == id)
            {
                deferred.frame = None;
            }
        }
        // Reconnect invalidates all books. Only consumers of raw deltas have
        // a continuity check to wait for. Snapshot-only workers resync on
        // the next managed image after the connection gate reopens.
        if source == InputGap::BookDeltas {
            if self
                .worker
                .as_ref()
                .is_none_or(|w| w.delta_instruments.contains(&id))
            {
                self.awaiting_book.insert(id);
            }
            // The independent BBO may still be fresh. Rebuild just its top;
            // book() enforces its original timestamp and a Quote gap removes it.
            if let Some(q) = self.worker.as_ref().and_then(|w| w.quotes.get(&id)) {
                self.books.insert(id, quote_snapshot(*q));
            }
        }
        if source == InputGap::Quote
            && let Some(worker) = &mut self.worker
        {
            worker.quotes.remove(&id);
        }
    }

    pub(super) fn defer_quote_book(&mut self, read: BookReader) {
        self.deferred = Some(DeferredQuoteBook { read, frame: None });
    }

    pub(super) fn read_book(&mut self, id: InstrumentId, depth: usize) -> Option<&BookSnapshot> {
        if let Some(deferred) = &mut self.deferred
            && let Some((quote, cached_depth)) = &mut deferred.frame
            && quote.instrument_id == id
            && *cached_depth < depth
        {
            let book = (deferred.read)(quote, depth)
                .filter(|s| s.instrument_id == id && s.ts_ms <= quote.ts_event.as_millis())
                .unwrap_or_else(|| quote_snapshot(*quote));
            self.books.insert(id, book);
            *cached_depth = depth;
        }
        self.book(id)
    }

    pub(super) fn book(&self, id: InstrumentId) -> Option<&BookSnapshot> {
        self.books.get(&id).filter(|book| {
            self.worker
                .as_ref()
                .is_none_or(|w| w.fresh(Duration::from_millis(book.ts_ms)))
        })
    }

    pub(super) fn query(&self, q: &StrategyQuery) -> Option<StrategyQueryResult> {
        let worker = self.worker.as_ref()?;
        let error = |code, message| {
            Some(StrategyQueryResult::Error {
                error: CommandError::new(code, message),
            })
        };
        let data = match q {
            StrategyQuery::ResolveMarket { instrument } => {
                let Some(Some(id)) = worker.aliases.get(&instrument.trim().to_ascii_uppercase())
                else {
                    return error(
                        "unknown_instrument",
                        "Unknown or ambiguous bound instrument",
                    );
                };
                serde_json::to_value(id)
            }
            StrategyQuery::Instrument { instrument_id } => {
                let Some(info) = worker.instruments.get(instrument_id) else {
                    return error("unknown_instrument", "No bound instrument metadata");
                };
                serde_json::to_value(info)
            }
            StrategyQuery::Quote { instrument_id } => {
                let Some(quote) = worker.quotes.get(instrument_id) else {
                    return error("quote_unavailable", "No quote in the strategy frame");
                };
                if !worker.fresh(Duration::from_nanos(quote.ts_event.as_u64())) {
                    return error("quote_stale", "Strategy quote has expired");
                }
                serde_json::to_value(velo_command::protocol::QuoteSnapshot {
                    instrument_id: quote.instrument_id.to_string(),
                    bid_price: quote.bid_price.as_decimal(),
                    ask_price: quote.ask_price.as_decimal(),
                    bid_size: quote.bid_size.as_decimal(),
                    ask_size: quote.ask_size.as_decimal(),
                    ts_event_ms: quote.ts_event.as_millis(),
                })
            }
            StrategyQuery::Book {
                instrument_id,
                depth,
            } => {
                let Some(mut book) = self.book(*instrument_id).cloned() else {
                    return error(
                        "market_data_unavailable",
                        "No fresh book in the strategy frame",
                    );
                };
                let limit = usize::from(depth.unwrap_or(20).clamp(1, 100));
                book.bids.truncate(limit);
                book.asks.truncate(limit);
                serde_json::to_value(book)
            }
            _ => return None,
        };
        let Ok(mut data) = data else {
            return error(
                "strategy_query_serialization_failed",
                "Invalid market snapshot",
            );
        };
        normalize_strategy_data(&mut data, None);
        Some(StrategyQueryResult::Ok { data })
    }
}

impl WorkerView {
    fn fresh(&self, event: Duration) -> bool {
        self.freshness.is_none_or(|ttl| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .is_ok_and(|now| now.saturating_sub(event) <= ttl)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use nautilus_model::types::{Price, Quantity};

    use super::*;

    #[test]
    fn only_delta_subscribers_wait_for_raw_book_resync_after_reconnect() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        for book_deltas in [false, true] {
            let session = Session::single(
                id,
                velo_command::strategy::StrategyMarketCallbacks {
                    quote: true,
                    book_deltas,
                    ..Default::default()
                },
            );
            let mut market = LocalMarket::default();
            market
                .bind(&session, StrategyMarketSnapshot::default())
                .unwrap();
            let image = BookSnapshot {
                instrument_id: id,
                bids: vec![(100.0, 1.0), (99.0, 2.0)],
                asks: vec![(101.0, 1.0), (102.0, 2.0)],
                ts_ms: 1,
            };
            market.update_book(image.clone());
            market.gap(id, InputGap::Quote);
            market.gap(id, InputGap::BookDeltas);
            assert!(market.book(id).is_none());
            market.update_book(image.clone());
            assert_eq!(market.book(id).is_some(), !book_deltas);
            market.book_in_sync(id);
            market.update_book(image);
            assert_eq!(market.book(id).unwrap().asks.len(), 2);
        }
    }

    #[test]
    fn deferred_depth_is_read_only_on_demand_and_scoped_to_one_delivery() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let q = QuoteTick::new(
            id,
            Price::from("100.0"),
            Price::from("101.0"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            1_000_000u64.into(),
            1_000_000u64.into(),
        );
        let mut market = LocalMarket::default();
        let calls = Rc::new(RefCell::new(Vec::new()));
        let recorded = calls.clone();
        market.defer_quote_book(Box::new(move |q, depth| {
            recorded.borrow_mut().push(depth);
            let mut book = quote_snapshot(*q);
            book.bids.resize(depth, (99.0, 2.0));
            Some(book)
        }));
        market.quote(q, None);
        assert!(calls.borrow().is_empty());
        for depth in [1, 1, 5, 2, 5] {
            assert!(market.read_book(id, depth).unwrap().bids.len() >= depth);
        }
        market.quote(q, None);
        assert_eq!(market.read_book(id, 2).unwrap().bids.len(), 2);
        market.gap(id, InputGap::BookDeltas);
        assert!(market.read_book(id, 2).is_none());
        market.quote(q, None);
        assert_eq!(market.read_book(id, 2).unwrap().bids.len(), 1);
        assert_eq!(*calls.borrow(), [1, 5, 2]);
    }
}
