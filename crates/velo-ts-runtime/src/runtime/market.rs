//! The worker only sees its startup seed and frames already delivered to it.
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use nautilus_model::{data::QuoteTick, identifiers::InstrumentId};
use velo_command::{
    protocol::{CommandError, InstrumentInfo},
    strategy::{BookSnapshot, StrategyQuery, StrategyQueryResult, normalize_strategy_data},
    strategy_step::{InputGap, Session, StrategyMarketSnapshot},
};

/// Historical queries already execute synchronously against the engine cache.
/// Threaded queries are answered here even on misses, never via a host request.
#[derive(Default)]
pub(super) struct LocalMarket {
    books: HashMap<InstrumentId, BookSnapshot>,
    awaiting_book: HashSet<InstrumentId>,
    worker: Option<WorkerView>,
}

struct WorkerView {
    instruments: HashMap<InstrumentId, InstrumentInfo>,
    aliases: HashMap<String, Option<InstrumentId>>,
    quotes: HashMap<InstrumentId, QuoteTick>,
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
        if seed.instruments.iter().any(|i| !bound(i.instrument))
            || seed.quotes.iter().any(|q| !bound(q.instrument_id))
            || seed.books.iter().any(|b| !bound(b.instrument_id))
        {
            return Err("Unbound market in strategy snapshot".into());
        }
        let mut aliases = HashMap::new();
        for i in &seed.instruments {
            let id = i.instrument;
            let symbol = id.symbol.as_str().to_ascii_uppercase();
            let short = symbol.strip_suffix("-USD-PERP").unwrap_or(&symbol);
            for name in [i.symbol.as_str(), &id.to_string(), &symbol, short] {
                aliases
                    .entry(name.to_ascii_uppercase())
                    .and_modify(|entry| {
                        if *entry != Some(id) {
                            *entry = None; // ambiguous raw symbol, use the canonical ID
                        }
                    })
                    .or_insert(Some(id));
            }
        }
        self.worker = Some(WorkerView {
            instruments: seed
                .instruments
                .into_iter()
                .map(|i| (i.instrument, i))
                .collect(),
            aliases,
            quotes: HashMap::new(),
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
        // While L2 resynchronizes, the independent BBO is still usable.
        let book = book.filter(|_| !self.awaiting_book.contains(&q.instrument_id));
        self.books.insert(
            q.instrument_id,
            book.cloned().unwrap_or_else(|| BookSnapshot {
                instrument_id: q.instrument_id,
                bids: vec![(q.bid_price.as_f64(), q.bid_size.as_f64())],
                asks: vec![(q.ask_price.as_f64(), q.ask_size.as_f64())],
                ts_ms: q.ts_event.as_millis(),
            }),
        );
    }

    pub(super) fn gap(&mut self, id: InstrumentId, source: InputGap) {
        if matches!(source, InputGap::Quote | InputGap::BookDeltas) {
            self.books.remove(&id);
        }
        if source == InputGap::BookDeltas {
            self.awaiting_book.insert(id);
        }
        if source == InputGap::Quote
            && let Some(worker) = &mut self.worker
        {
            worker.quotes.remove(&id);
        }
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
                serde_json::to_value(quote)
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
