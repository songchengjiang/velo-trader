use std::{collections::HashSet, time::Duration};

use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::Account,
    data::QuoteTick,
    events::{AccountState, OrderEventAny},
    identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Money, Quantity},
};
use velo_command::{
    command::MarginMode,
    protocol::{BookLevel, BookSnapshotResult, CommandError, PositionDetails},
};

use super::{LiveNodeContext, order_to_status_report, venue_query};

fn quote_is_fresh(quote: &QuoteTick, now_ns: u64, budget: Duration) -> bool {
    u128::from(now_ns.saturating_sub(quote.ts_event.as_u64())) <= budget.as_nanos()
}

impl LiveNodeContext {
    /// Resolves an instrument by exact `InstrumentId` or symbol (e.g. `"BTC"` or `"BTC-USD-PERP"`).
    pub fn resolve_instrument(&self, query: &str) -> Result<InstrumentAny, CommandError> {
        let (cache, trimmed) = (self.cache.borrow(), query.trim());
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

    /// Reads a quote strictly from `Cache` without REST fallback (`quote_unavailable` / `quote_stale`).
    pub fn cached_quote(&self, instrument: &InstrumentAny) -> Result<QuoteTick, CommandError> {
        let quote = self
            .cache
            .borrow()
            .quote(&instrument.id())
            .copied()
            .ok_or_else(|| {
                CommandError::new(
                    "quote_unavailable",
                    format!(
                        "No cached quote available for {}; refusing strategy REST fallback",
                        instrument.id()
                    ),
                )
            })?;
        if let Some(budget) = self.risk_gate.price_freshness_budget()
            && !quote_is_fresh(
                &quote,
                get_atomic_clock_realtime().get_time_ns().as_u64(),
                budget,
            )
        {
            return Err(CommandError::new(
                "quote_stale",
                format!(
                    "Cached quote for {} is stale; refusing strategy REST fallback",
                    instrument.id()
                ),
            ));
        }
        Ok(quote)
    }

    /// Reads a fresh cached quote when present, otherwise fetches and caches a venue snapshot.
    pub async fn query_quote(&self, instrument: &InstrumentAny) -> Result<QuoteTick, CommandError> {
        let cached = self.cache.borrow().quote(&instrument.id()).copied();
        if let Some(quote) = cached
            && self.risk_gate.price_freshness_budget().is_none_or(|b| {
                quote_is_fresh(
                    &quote,
                    get_atomic_clock_realtime().get_time_ns().as_u64(),
                    b,
                )
            })
        {
            return Ok(quote);
        }
        let quote = self.query_venue_quote(instrument).await?;
        let _ = self.cache.borrow_mut().add_quote(quote);
        Ok(quote)
    }

    pub async fn query_venue_quote(
        &self,
        instrument: &InstrumentAny,
    ) -> Result<QuoteTick, CommandError> {
        venue_query(
            self.require_adapter()?.query_quote(instrument),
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
        let (id, depth, cache) = (instrument.id(), depth.clamp(1, 50), self.cache.borrow());
        if let Some(book) = cache.order_book(&id) {
            let prec = instrument.size_precision();
            let to_lvl = |price, sz| BookLevel {
                price,
                size: Quantity::from_decimal_dp(sz, prec).unwrap_or_else(|_| Quantity::zero(prec)),
            };
            return Ok(BookSnapshotResult {
                instrument: id,
                bids: book
                    .bids(Some(depth))
                    .map(|l| to_lvl(l.price.value, l.size_decimal()))
                    .collect(),
                asks: book
                    .asks(Some(depth))
                    .map(|l| to_lvl(l.price.value, l.size_decimal()))
                    .collect(),
                ts_event: book.ts_last.as_u64(),
            });
        }
        if let Some(q) = cache.quote(&id) {
            return Ok(BookSnapshotResult {
                instrument: id,
                bids: vec![BookLevel {
                    price: q.bid_price,
                    size: q.bid_size,
                }],
                asks: vec![BookLevel {
                    price: q.ask_price,
                    size: q.ask_size,
                }],
                ts_event: q.ts_event.as_u64(),
            });
        }
        Err(CommandError::new(
            "market_data_unavailable",
            format!("No cached order book or quote available for {id}"),
        ))
    }

    pub(super) async fn query_account(&self) -> Result<AccountState, CommandError> {
        if !self.live_execution_enabled {
            return self.query_account_from_cache();
        }
        let state = self
            .fetch_account_balance()
            .await
            .map_err(|err| CommandError::new("exchange_query_failed", err))?
            .ok_or_else(|| CommandError::new("account_not_configured", "No account snapshot"))?;
        self.portfolio.borrow_mut().update_account(&state);
        self.update_risk_equity(Some(&state));
        Ok(state)
    }

    pub fn query_account_from_cache(&self) -> Result<AccountState, CommandError> {
        let cache = self.cache.borrow();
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

    pub(super) async fn query_venue_positions(
        &self,
        instrument: Option<&InstrumentAny>,
    ) -> Result<Vec<PositionDetails>, CommandError> {
        let (adapter, venue) = (
            self.require_adapter()?,
            instrument.map_or(self.primary_venue, |i| i.id().venue),
        );
        let instruments = match instrument {
            Some(inst) => vec![inst.clone()],
            None => self
                .cache
                .borrow()
                .instruments(&venue, None)
                .into_iter()
                .cloned()
                .collect(),
        };
        let details = venue_query(
            adapter.query_position_details(instrument, &instruments),
            "exchange_query_timeout",
            "Position query timed out",
        )
        .await?;
        let mut seen = HashSet::new();
        details
            .into_iter()
            .map(|d| {
                let id = d.position.instrument_id;
                if d.position.account_id != self.account_id
                    || id.venue != venue
                    || instrument.is_some_and(|i| i.id() != id)
                    || !seen.insert(id)
                {
                    return Err(CommandError::new(
                        "invalid_snapshot",
                        format!("Unexpected or duplicate position for {id}"),
                    ));
                }
                Ok(PositionDetails {
                    position: d.position,
                    mark_price: d.mark_price,
                    unrealized_pnl: d.unrealized_pnl,
                    margin_used: d.margin_used,
                    leverage: d.leverage,
                    mode: d.mode.map(|m| match m {
                        velo_venues::VenueMarginMode::Cross => MarginMode::Cross,
                        velo_venues::VenueMarginMode::Isolated => MarginMode::Isolated,
                    }),
                })
            })
            .collect()
    }

    pub fn query_positions_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Vec<PositionStatusReport> {
        let ts = get_atomic_clock_realtime().get_time_ns();
        self.cache
            .borrow()
            .positions_open(None, instrument_id.as_ref(), None, None, None)
            .into_iter()
            .map(|p| {
                PositionStatusReport::new(
                    p.account_id,
                    p.instrument_id,
                    p.side,
                    p.quantity,
                    ts,
                    ts,
                    None,
                    Some(p.id),
                    Some(p.avg_px_open),
                )
            })
            .collect()
    }

    pub(super) fn query_open_orders_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Vec<OrderStatusReport> {
        self.cache
            .borrow()
            .orders_open(None, instrument_id.as_ref(), None, None, None)
            .into_iter()
            .filter_map(|o| order_to_status_report(&o, self.account_id))
            .collect()
    }

    fn check_account_row(
        &self,
        account: AccountId,
        id: InstrumentId,
        filter: Option<InstrumentId>,
    ) -> Result<(), CommandError> {
        if account != self.account_id
            || id.venue != self.primary_venue
            || filter.is_some_and(|s| s != id)
        {
            return Err(CommandError::new(
                "invalid_snapshot",
                format!("Unexpected account or instrument for {id}"),
            ));
        }
        Ok(())
    }

    pub(super) async fn query_order_status(
        &self,
        id: &str,
        scope: Option<InstrumentId>,
    ) -> Result<Option<OrderStatusReport>, CommandError> {
        if !self.live_execution_enabled {
            return Ok(self.query_order_from_cache(id));
        }
        let Some(status) = venue_query(
            self.require_adapter()?.query_order_status(id),
            "exchange_query_timeout",
            "Order query timed out",
        )
        .await?
        else {
            return Ok(None);
        };
        self.check_account_row(status.account_id, status.instrument_id, scope)?;
        Ok(Some(status))
    }

    pub async fn query_funding_history(
        &self,
        instrument: Option<&InstrumentAny>,
        start: Option<u64>,
        end: Option<u64>,
    ) -> Result<Vec<velo_command::protocol::FundingPayment>, CommandError> {
        let rows = venue_query(
            self.require_adapter()?
                .query_funding_history(instrument, start, end),
            "exchange_query_timeout",
            "Funding query timed out",
        )
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| velo_command::protocol::FundingPayment {
                ts_ms: r.ts_ms,
                amount: r.amount,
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
        if !self.live_execution_enabled {
            return Ok(self.query_fills_from_cache(scope, start, end));
        }
        let mut rows = venue_query(
            self.require_adapter()?.query_fills(scope, start, end),
            "exchange_query_timeout",
            "Fill query timed out",
        )
        .await?;
        for fill in &rows {
            self.check_account_row(fill.account_id, fill.instrument_id, scope)?;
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

    pub(super) fn query_order_from_cache(&self, id: &str) -> Option<OrderStatusReport> {
        let cache = self.cache.borrow();
        if let Some(o) = cache.order(&ClientOrderId::from(id)) {
            return order_to_status_report(&o, self.account_id);
        }
        let vid = VenueOrderId::from(id);
        cache
            .orders(None, None, None, None, None)
            .into_iter()
            .find(|o| o.venue_order_id() == Some(vid))
            .and_then(|o| order_to_status_report(&o, self.account_id))
    }

    pub(super) fn query_fills_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> Vec<FillReport> {
        let mut fills = Vec::new();
        for order in self
            .cache
            .borrow()
            .orders(None, instrument_id.as_ref(), None, None, None)
        {
            for event in order.events() {
                if let OrderEventAny::Filled(f) = event {
                    let ts_ms = f.ts_event.as_millis();
                    if start_ms.is_some_and(|s| ts_ms < s) || end_ms.is_some_and(|e| ts_ms > e) {
                        continue;
                    }
                    let commission = f.commission.unwrap_or_else(|| Money::new(0.0, f.currency));
                    fills.push(FillReport::new(
                        f.account_id,
                        f.instrument_id,
                        f.venue_order_id,
                        f.trade_id,
                        f.order_side,
                        f.last_qty,
                        f.last_px,
                        commission,
                        f.liquidity_side,
                        Some(f.client_order_id),
                        None,
                        f.ts_event,
                        f.ts_init,
                        None,
                    ));
                }
            }
        }
        fills.sort_by_key(|f| f.ts_event);
        fills
    }
}
