use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};

use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::{Account, AccountAny},
    data::QuoteTick,
    enums::{OrderType, PositionSide},
    events::AccountState,
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
    orderbook::OrderBook,
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::Quantity,
};
use velo_command::protocol::{
    BookLevel, BookSnapshotResult, CommandError, InstrumentInfo, InstrumentPage, PositionDetails,
};

use super::{LiveNodeContext, instrument_to_info, venue_query};
use velo_engine_core::{projections::AccountScope, risk_guard::quote_budget_remaining};

fn quote_is_fresh(quote: &QuoteTick, now_ns: u64, budget: Duration) -> bool {
    quote_budget_remaining(quote, now_ns, budget).is_some()
}

/// Never combine prices from one stream with sizes or timestamps from the
/// other. Equal-time disagreements are resolved in favor of the BBO.
pub(super) fn best_top(
    quote: Option<QuoteTick>,
    book: Option<(&OrderBook, UnixNanos)>,
) -> Option<QuoteTick> {
    let quote = quote.filter(|q| {
        q.bid_price.raw() > 0
            && q.bid_price < q.ask_price
            && q.bid_size.is_positive()
            && q.ask_size.is_positive()
    });
    let Some((book, received)) = book.filter(|(b, _)| quote.is_none_or(|q| b.ts_last > q.ts_event))
    else {
        return quote;
    };
    let top = || {
        let bid = book.best_bid_price()?;
        let ask = book.best_ask_price()?;
        let bid_size = book.best_bid_size()?;
        let ask_size = book.best_ask_size()?;
        if bid.raw() <= 0 || bid >= ask || !bid_size.is_positive() || !ask_size.is_positive() {
            return None;
        }
        QuoteTick::new_checked(
            book.instrument_id,
            bid,
            ask,
            bid_size,
            ask_size,
            book.ts_last,
            received,
        )
        .ok()
    };
    top().or(quote)
}

// Match the strategy bridge's snapshot selection without converting the
// manual desk's exact decimal prices and quantities through f64.
fn prefer_book(book: &OrderBook, quote: Option<&QuoteTick>) -> bool {
    (book.has_bid() || book.has_ask())
        && quote.is_none_or(|q| {
            book.ts_last > q.ts_event
                || (book.ts_last == q.ts_event
                    && book.best_bid_price() == Some(q.bid_price)
                    && book.best_ask_price() == Some(q.ask_price)
                    && book.best_bid_size() == Some(q.bid_size)
                    && book.best_ask_size() == Some(q.ask_size))
        })
}

impl LiveNodeContext {
    /// Resolves an instrument by exact `InstrumentId` or symbol (e.g. `"BTC"` or `"BTC-USD-PERP"`).
    pub fn resolve_instrument(&self, query: &str) -> Result<InstrumentAny, CommandError> {
        let (cache, trimmed) = (self.node.cache.borrow(), query.trim());
        if let Ok(id) = trimmed.parse::<InstrumentId>()
            && let Some(inst) = cache.instrument(&id)
        {
            return Ok(inst.clone());
        }
        let upper = trimmed.to_ascii_uppercase();
        let perp = format!("{upper}-USD-PERP");
        for inst in cache.instruments(&self.primary_venue, None) {
            let id = inst.id();
            let sym = id.symbol.as_str();
            if inst.raw_symbol().as_str().eq_ignore_ascii_case(&upper)
                || sym.eq_ignore_ascii_case(&upper)
                || sym.eq_ignore_ascii_case(&perp)
            {
                return Ok(inst.clone());
            }
        }
        Err(CommandError::new(
            "unknown_instrument",
            format!("Instrument {query:?} not found on {}", self.primary_venue),
        ))
    }

    pub(crate) fn current_top(&self, id: InstrumentId) -> Option<QuoteTick> {
        let cache = self.node.cache.borrow();
        let gate = self.venue.market_gate.as_ref().map(|g| g.state());
        let current =
            |received: UnixNanos| gate.is_none_or(|g| g.ready && received.as_u64() >= g.opened_ns);
        let quote = cache.quote(&id).copied().filter(|q| current(q.ts_init));
        let book = self
            .market
            .book_receipts
            .borrow()
            .get(&id)
            .copied()
            .filter(|(_, received)| current(*received))
            .and_then(|(at, received)| {
                cache
                    .order_book(&id)
                    .filter(|b| b.ts_last == at)
                    .map(|b| (b, received))
            });
        best_top(quote, book)
    }

    /// Nautilus reads Bid/Ask from Cache.quote, not the managed L2 book.
    /// Re-read the current generation at dispatch, even for later close legs.
    /// Never publish this snapshot as a new market event.
    pub(crate) fn seed_market_quote(&self, orders: &[OrderAny]) -> Result<(), CommandError> {
        for order in orders {
            if !matches!(
                order.order_type(),
                OrderType::Market | OrderType::MarketToLimit
            ) {
                continue;
            }
            let id = order.instrument_id();
            {
                let cache = self.node.cache.borrow();
                if cache.quote(&id).is_some() || !cache.has_order_book(&id) {
                    continue;
                }
            }
            let top = self.current_top(id).ok_or_else(|| {
                CommandError::new(
                    "quote_unavailable",
                    format!("No current two-sided book for {id}"),
                )
            })?;
            if !self.fresh_for_valuation(&top) {
                return Err(CommandError::new(
                    "quote_stale",
                    format!("Book for {id} is stale or future-dated"),
                ));
            }
            self.node.cache.borrow_mut().add_quote(top).map_err(|err| {
                CommandError::new(
                    "quote_unavailable",
                    format!("Cannot cache book for {id}: {err}"),
                )
            })?;
        }
        Ok(())
    }

    /// Read the newest local BBO or managed top without issuing a REST request.
    pub fn cached_quote(&self, instrument: &InstrumentAny) -> Result<QuoteTick, CommandError> {
        let quote = self.current_top(instrument.id()).ok_or_else(|| {
            CommandError::new(
                "quote_unavailable",
                format!("No cached quote available for {}", instrument.id()),
            )
        })?;
        self.check_cached_quote(quote)
    }

    pub(super) fn check_cached_quote(&self, quote: QuoteTick) -> Result<QuoteTick, CommandError> {
        if let Some(budget) = self.execution.risk_gate.price_freshness_budget()
            && !quote_is_fresh(
                &quote,
                get_atomic_clock_realtime().get_time_ns().as_u64(),
                budget,
            )
        {
            return Err(CommandError::new(
                "quote_stale",
                format!("Cached quote for {} is stale", quote.instrument_id),
            ));
        }
        Ok(quote)
    }

    pub(super) fn fresh_for_valuation(&self, quote: &QuoteTick) -> bool {
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        quote.ts_event.as_u64() <= now
            && self
                .execution
                .risk_gate
                .price_freshness_budget()
                .is_none_or(|b| quote_is_fresh(quote, now, b))
    }

    /// Reads a fresh cached quote when present, otherwise fetches and caches a venue snapshot.
    pub async fn query_quote(&self, instrument: &InstrumentAny) -> Result<QuoteTick, CommandError> {
        if let Some(quote) = self.current_top(instrument.id())
            && self.fresh_for_valuation(&quote)
        {
            return Ok(quote);
        }
        let quote = self.query_venue_quote(instrument).await?;
        // An order's REST fallback can finish after a newer stream update.
        if let Some(newer) = self.current_top(instrument.id())
            && newer.ts_event >= quote.ts_event
            && self.fresh_for_valuation(&newer)
        {
            return Ok(newer);
        }
        // A successful HTTP response can still contain an expired snapshot.
        // Once cached, it would bypass the book-only guard at submission.
        if !self.fresh_for_valuation(&quote) {
            return Err(CommandError::new(
                "quote_stale",
                format!(
                    "Venue quote for {} is stale or future-dated",
                    instrument.id()
                ),
            ));
        }
        let _ = self.node.cache.borrow_mut().add_quote(quote);
        // REST bypasses the market-data bus. Apply its winning snapshot
        // before returning to either order or amendment admission.
        if self.venue.live_execution_enabled
            && quote.instrument_id == instrument.id()
            && self.execution.risk_gate.on_quote(&quote)
        {
            self.execution
                .risk_gate
                .sync_to_risk_engine(&self.node.risk_engine);
        }
        Ok(quote)
    }

    pub async fn query_venue_quote(
        &self,
        instrument: &InstrumentAny,
    ) -> Result<QuoteTick, CommandError> {
        venue_query(
            self.venue
                .require_adapter(self.primary_venue)?
                .query_quote(instrument),
            "market_data_unavailable",
            "Quote query timed out",
        )
        .await
    }

    /// Reads top-`depth` L2 book levels from `Cache`, falling back to top-of-book `QuoteTick`.
    pub fn query_book_from_cache(
        &self,
        instrument: &InstrumentAny,
        depth: usize,
    ) -> Result<BookSnapshotResult, CommandError> {
        let (id, depth, cache) = (
            instrument.id(),
            depth.clamp(1, 50),
            self.node.cache.borrow(),
        );
        let quote = cache.quote(&id);
        if let Some(book) = cache.order_book(&id)
            && prefer_book(book, quote)
        {
            let to_lvl = |price: nautilus_model::types::Price, size| BookLevel {
                price: price.as_decimal(),
                size,
            };
            return Ok(BookSnapshotResult {
                instrument: id.to_string(),
                bids: book
                    .bids(Some(depth))
                    .map(|l| to_lvl(l.price.value, l.size_decimal()))
                    .collect(),
                asks: book
                    .asks(Some(depth))
                    .map(|l| to_lvl(l.price.value, l.size_decimal()))
                    .collect(),
                ts_event_ms: book.ts_last.as_millis(),
            });
        }
        if let Some(q) = quote {
            return Ok(BookSnapshotResult {
                instrument: id.to_string(),
                bids: vec![BookLevel {
                    price: q.bid_price.as_decimal(),
                    size: q.bid_size.as_decimal(),
                }],
                asks: vec![BookLevel {
                    price: q.ask_price.as_decimal(),
                    size: q.ask_size.as_decimal(),
                }],
                ts_event_ms: q.ts_event.as_millis(),
            });
        }
        Err(CommandError::new(
            "market_data_unavailable",
            format!("No cached order book or quote available for {id}"),
        ))
    }

    /// A disconnected generation can still have positions in Cache. Never
    /// interpret stale or not-yet-reconciled state as the current account.
    pub fn require_current_account(&self) -> Result<(), CommandError> {
        if self.venue.live_execution_enabled
            && (self.execution.risk_gate.reconcile_blocking()
                || self.venue.disconnected()
                || !self.venue.recovery_ready())
        {
            return Err(CommandError::new(
                "recovery_in_progress",
                "Waiting for the current connection's account reconciliation",
            ));
        }
        Ok(())
    }

    pub fn query_account_from_cache(&self) -> Result<AccountState, CommandError> {
        self.require_current_account()?;
        let cache = self.node.cache.borrow();
        let account = cache.account(&self.account_id).ok_or_else(|| {
            CommandError::new(
                "account_not_configured",
                format!("Account {} not yet registered in cache", self.account_id),
            )
        })?;
        Ok(account.last_event().unwrap_or_else(|| {
            AccountState::new(
                self.account_id,
                account.account_type(),
                account.balances().values().copied().collect(),
                vec![],
                true,
                UUID4::new(),
                UnixNanos::default(),
                UnixNanos::default(),
                account.base_currency(),
            )
        }))
    }

    pub fn query_positions_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Result<Vec<PositionStatusReport>, CommandError> {
        self.require_current_account()?;
        let ts = get_atomic_clock_realtime().get_time_ns();
        let cache = self.node.cache.borrow();
        let positions = cache.positions_open_refs(
            Some(&self.primary_venue),
            instrument_id.as_ref(),
            None,
            Some(&self.account_id),
            None,
        );
        let mut rows = Vec::with_capacity(positions.len());
        let mut indices = BTreeMap::new();
        for p in positions {
            // Nautilus may split ownership across strategies. Hyperliquid closes
            // the account net, so never submit separate closes for opposing legs.
            let row: &mut PositionStatusReport = if self.venue.live_execution_enabled
                && let Some(&idx) = indices.get(&p.instrument_id)
            {
                &mut rows[idx]
            } else {
                if self.venue.live_execution_enabled {
                    indices.insert(p.instrument_id, rows.len());
                }
                rows.push(PositionStatusReport::new(
                    p.account_id,
                    p.instrument_id,
                    p.side,
                    p.quantity,
                    p.ts_last,
                    ts,
                    None,
                    Some(p.id),
                    Some(p.avg_px_open),
                ));
                continue;
            };
            let signed = row.signed_decimal_qty + p.signed_decimal_qty();
            let qty = Quantity::from_decimal_dp(signed.abs(), p.quantity.precision)
                .map_err(|e| CommandError::new("invalid_snapshot", e.to_string()))?;
            let side = if signed.is_sign_negative() {
                PositionSide::Short
            } else {
                PositionSide::Long
            };
            *row = PositionStatusReport::new(
                p.account_id,
                p.instrument_id,
                side,
                qty,
                row.ts_last.max(p.ts_last),
                ts,
                None,
                None,
                None,
            );
        }
        rows.retain(|row| !row.quantity.is_zero());
        Ok(rows)
    }

    pub(super) fn cached_position_details(
        &self,
        position: PositionStatusReport,
    ) -> PositionDetails {
        let id = position.instrument_id;
        let mark_ready = self
            .manual_market(id)
            .is_none_or(|market| market.mark_ready());
        let (mark_price, margin_used, leverage, has_account) = {
            let cache = self.node.cache.borrow();
            let mark = cache
                .mark_price(&id)
                .filter(|_| mark_ready)
                .map(|m| m.value);
            let account = cache.account(&self.account_id);
            match account.as_deref() {
                Some(AccountAny::Margin(a)) => (
                    mark,
                    a.margin(&id).map(|balance| balance.initial),
                    a.leverages.get(&id).and_then(|v| u32::try_from(*v).ok()),
                    true,
                ),
                _ => (mark, None, None, account.is_some()),
            }
        };
        let unrealized_pnl = if has_account && mark_ready {
            self.node.portfolio.borrow_mut().unrealized_pnl_for_account(
                &id,
                mark_price,
                Some(&self.account_id),
                None,
            )
        } else {
            None
        };
        PositionDetails {
            position: velo_engine_core::projections::position_report_to_dto(&position),
            mark_price: mark_price.map(|v| v.as_decimal()),
            unrealized_pnl: unrealized_pnl.map(|v| v.as_decimal()),
            margin_used: margin_used.map(|v| v.as_decimal()),
            currency: unrealized_pnl
                .or(margin_used)
                .map_or_else(|| "USDC".into(), |v| v.currency.to_string()),
            leverage,
            mode: None,
        }
    }

    pub fn query_instruments_from_cache(&self, page: u32) -> InstrumentPage {
        let mut all: Vec<InstrumentInfo> = self
            .node
            .cache
            .borrow()
            .instruments(&self.primary_venue, None)
            .into_iter()
            .map(instrument_to_info)
            .collect();
        all.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        let (per_page, total) = (50_u32, all.len());
        let requested = page.clamp(1, total.div_ceil(per_page as usize).max(1) as u32);
        let start = ((requested - 1) * per_page) as usize;
        InstrumentPage {
            page: requested,
            page_size: per_page,
            total: total as u32,
            instruments: all
                .into_iter()
                .skip(start)
                .take(per_page as usize)
                .collect(),
        }
    }

    fn account_scope(&self, instrument: Option<InstrumentId>) -> AccountScope<'static> {
        AccountScope {
            account: self.account_id,
            venue: self.primary_venue,
            instrument,
            binding: None,
        }
    }

    pub fn query_open_orders_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Result<Vec<OrderStatusReport>, CommandError> {
        self.require_current_account()?;
        Ok(self
            .account_scope(instrument_id)
            .open_orders(&self.node.cache.borrow()))
    }

    pub fn query_order_status(
        &self,
        id: &str,
        scope: Option<InstrumentId>,
    ) -> Result<Option<OrderStatusReport>, CommandError> {
        self.require_current_account()?;
        let mapped = if id.starts_with("0x") {
            self.venue
                .adapter
                .as_ref()
                .and_then(|a| a.execution_handle())
                .and_then(|h| {
                    h.ws_client
                        .get_cloid_mapping(&ustr::Ustr::from(&id.to_ascii_lowercase()))
                })
        } else {
            None
        };
        self.account_scope(scope)
            .order(&self.node.cache.borrow(), id, mapped)
    }

    pub async fn query_funding_history(
        &self,
        instrument: Option<&InstrumentAny>,
        start: Option<u64>,
        end: Option<u64>,
    ) -> Result<Vec<velo_command::protocol::FundingPayment>, CommandError> {
        let rows = venue_query(
            self.venue
                .require_adapter(self.primary_venue)?
                .query_funding_history(instrument, start, end),
            "exchange_query_timeout",
            "Funding query timed out",
        )
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| velo_command::protocol::FundingPayment {
                ts_ms: r.ts_ms,
                instrument_id: r.instrument_id.map(|id| id.to_string()),
                amount: r.amount.as_decimal(),
                currency: r.amount.currency.to_string(),
                position_size: r.position_size,
                funding_rate: r.funding_rate,
            })
            .collect())
    }

    pub async fn query_fills(
        &self,
        scope: Option<InstrumentId>,
        start: Option<u64>,
        end: Option<u64>,
    ) -> Result<Vec<FillReport>, CommandError> {
        if !self.venue.live_execution_enabled {
            return self.query_fills_from_cache(scope, start, end, None);
        }
        let mut rows = venue_query(
            self.venue
                .require_adapter(self.primary_venue)?
                .query_fills(scope, start, end),
            "exchange_query_timeout",
            "Fill query timed out",
        )
        .await?;
        for fill in &rows {
            self.account_scope(scope)
                .check_row(fill.account_id, fill.instrument_id)?;
        }
        let mut seen = HashSet::new();
        rows.retain(|r| {
            let ms = r.ts_event.as_millis();
            start.is_none_or(|s| ms >= s)
                && end.is_none_or(|e| ms <= e)
                && seen.insert((r.instrument_id, r.venue_order_id, r.trade_id))
        });
        rows.sort_by_key(|r| r.ts_event);
        Ok(rows)
    }

    /// Account-scoped fills observed by this node. Never fetches venue history.
    pub fn query_fills_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
        strategy_budget: Option<Duration>,
    ) -> Result<Vec<FillReport>, CommandError> {
        self.require_current_account()?;
        self.account_scope(instrument_id).fills(
            &self.node.cache.borrow(),
            start_ms,
            end_ms,
            strategy_budget,
        )
    }
}

#[test]
fn manual_book_uses_bbo_when_depth_lags_or_same_time_top_disagrees() {
    use nautilus_model::{
        data::BookOrder,
        enums::{BookType, OrderSide},
        types::Price,
    };
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let mut book = OrderBook::new(id, BookType::L2_MBP);
    let mut quote = QuoteTick::new(
        id,
        Price::from("50012.0"),
        Price::from("50013.0"),
        Quantity::from("1.00000"),
        Quantity::from("2.00000"),
        100.into(),
        100.into(),
    );
    for (side, px, sz) in [
        (OrderSide::Buy, quote.bid_price, quote.bid_size),
        (OrderSide::Sell, quote.ask_price, quote.ask_size),
    ] {
        book.add(BookOrder::new(side, px, sz, 0), 0, 0, quote.ts_event);
    }
    assert!(prefer_book(&book, Some(&quote)));
    quote.ask_size = Quantity::from("0.50000");
    assert!(!prefer_book(&book, Some(&quote)));
    assert_eq!(
        best_top(Some(quote), Some((&book, 105.into()))),
        Some(quote)
    );
    quote.ts_event = 99.into();
    assert!(prefer_book(&book, Some(&quote)));
    let top = best_top(Some(quote), Some((&book, 105.into()))).unwrap();
    assert_eq!(top.ts_init.as_u64(), 105);
    assert_eq!(top.ts_event.as_u64(), 100);
    assert_eq!(top.ask_size, Quantity::from("2.00000"));
    quote.ts_event = 101.into();
    quote.ask_price = Price::from("50023.0");
    assert!(!prefer_book(&book, Some(&quote)));
    assert_eq!(
        best_top(Some(quote), Some((&book, 105.into()))),
        Some(quote)
    );
    book.clear(1, 102.into());
    assert!(!prefer_book(&book, Some(&quote)));
    assert_eq!(best_top(None, Some((&book, 105.into()))), None);
    assert_eq!(
        best_top(Some(quote), Some((&book, 105.into()))),
        Some(quote)
    );
}
