use std::collections::HashSet;

use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::Account,
    data::QuoteTick,
    events::AccountState,
    identifiers::{ClientOrderId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
};
use tokio::time::timeout;
use velo_command::{
    command::MarginMode,
    protocol::{BookLevel, BookSnapshotResult, CommandError, PositionDetails},
};

use super::{LiveNodeContext, VENUE_QUERY_TIMEOUT, order_to_status_report, venue_err_to_cmd};

fn quote_is_fresh(quote: &QuoteTick, now_ns: u64, budget: std::time::Duration) -> bool {
    let age_ns = now_ns.saturating_sub(quote.ts_event.as_u64());
    u128::from(age_ns) <= budget.as_nanos()
}

impl LiveNodeContext {
    /// Resolves an instrument by exact `InstrumentId` or symbol (e.g. `"BTC"` or `"BTC-USD-PERP"`).
    pub fn resolve_instrument(&self, query: &str) -> Result<InstrumentAny, CommandError> {
        let cache = self.cache.borrow();
        let trimmed = query.trim();
        if let Ok(id) = trimmed.parse::<InstrumentId>()
            && let Some(inst) = cache.instrument(&id)
        {
            return Ok(inst.clone());
        }
        let upper = trimmed.to_ascii_uppercase();
        for inst in cache.instruments(&self.primary_venue, None) {
            if inst.raw_symbol().as_str().eq_ignore_ascii_case(&upper)
                || inst.id().symbol.as_str().eq_ignore_ascii_case(&upper)
                || inst
                    .id()
                    .symbol
                    .as_str()
                    .eq_ignore_ascii_case(&format!("{upper}-USD-PERP"))
            {
                return Ok(inst.clone());
            }
        }
        Err(CommandError::new(
            "unknown_instrument",
            format!("Instrument {query:?} not found on {}", self.primary_venue),
        ))
    }

    /// Reads a quote strictly from the in-memory `Cache` without performing any venue HTTP REST
    /// fallback. Returns `quote_unavailable` when absent or `quote_stale` when expired.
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
        if let Some(budget) = self.risk_gate.price_freshness_budget() {
            let now_ns = get_atomic_clock_realtime().get_time_ns().as_u64();
            if !quote_is_fresh(&quote, now_ns, budget) {
                return Err(CommandError::new(
                    "quote_stale",
                    format!(
                        "Cached quote for {} is stale; refusing strategy REST fallback",
                        instrument.id()
                    ),
                ));
            }
        }
        Ok(quote)
    }

    /// Reads a fresh cached quote when present, otherwise fetches and caches a venue snapshot.
    pub async fn query_quote(&self, instrument: &InstrumentAny) -> Result<QuoteTick, CommandError> {
        let cached = self.cache.borrow().quote(&instrument.id()).copied();
        if let Some(quote) = cached {
            let is_fresh = self.risk_gate.price_freshness_budget().is_none_or(|budget| {
                let now_ns = get_atomic_clock_realtime().get_time_ns().as_u64();
                quote_is_fresh(&quote, now_ns, budget)
            });
            if is_fresh {
                return Ok(quote);
            }
        }
        let quote = self.query_venue_quote(instrument).await?;
        let _ = self.cache.borrow_mut().add_quote(quote);
        Ok(quote)
    }

    pub async fn query_venue_quote(
        &self,
        instrument: &InstrumentAny,
    ) -> Result<QuoteTick, CommandError> {
        let adapter = self.require_adapter()?;
        timeout(VENUE_QUERY_TIMEOUT, adapter.query_quote(instrument))
            .await
            .map_err(|_| CommandError::new("market_data_unavailable", "Quote query timed out"))?
            .map_err(venue_err_to_cmd)
    }

    /// Reads top-`depth` L2 order book levels from the in-memory `Cache` (falling back to top-of-book
    /// `QuoteTick` when full L2 book isn't populated).
    pub fn query_book_from_cache(
        &self,
        instrument: &InstrumentAny,
        depth: usize,
    ) -> Result<BookSnapshotResult, CommandError> {
        let id = instrument.id();
        let depth = depth.clamp(1, 50);
        let cache = self.cache.borrow();
        if let Some(book) = cache.order_book(&id) {
            let size_prec = instrument.size_precision();
            let bids = book
                .bids(Some(depth))
                .map(|lvl| BookLevel {
                    price: lvl.price.value,
                    size: nautilus_model::types::Quantity::from_decimal_dp(
                        lvl.size_decimal(),
                        size_prec,
                    )
                    .unwrap_or_else(|_| nautilus_model::types::Quantity::zero(size_prec)),
                })
                .collect();
            let asks = book
                .asks(Some(depth))
                .map(|lvl| BookLevel {
                    price: lvl.price.value,
                    size: nautilus_model::types::Quantity::from_decimal_dp(
                        lvl.size_decimal(),
                        size_prec,
                    )
                    .unwrap_or_else(|_| nautilus_model::types::Quantity::zero(size_prec)),
                })
                .collect();
            return Ok(BookSnapshotResult {
                instrument: id,
                bids,
                asks,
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
        if let Some(total) = state.balances.first().map(|b| b.total.as_decimal()) {
            self.risk_gate.on_equity_update(total);
        }
        self.portfolio.borrow_mut().update_account(&state);
        Ok(state)
    }

    pub(super) fn query_account_from_cache(&self) -> Result<AccountState, CommandError> {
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
                nautilus_core::UUID4::new(),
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
        let adapter = self.require_adapter()?;
        let venue = instrument.map_or(self.primary_venue, |inst| inst.id().venue);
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
        let details = timeout(
            VENUE_QUERY_TIMEOUT,
            adapter.query_position_details(instrument, &instruments),
        )
        .await
        .map_err(|_| CommandError::new("exchange_query_timeout", "Position query timed out"))?
        .map_err(venue_err_to_cmd)?;

        let mut seen = HashSet::new();
        details
            .into_iter()
            .map(|d| {
                let id = d.position.instrument_id;
                if d.position.account_id != self.account_id
                    || id.venue != venue
                    || instrument.is_some_and(|inst| inst.id() != id)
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

    pub(super) fn query_positions_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Vec<PositionStatusReport> {
        let cache = self.cache.borrow();
        let ts_now = get_atomic_clock_realtime().get_time_ns();
        cache
            .positions_open(None, instrument_id.as_ref(), None, None, None)
            .into_iter()
            .map(|p| {
                PositionStatusReport::new(
                    p.account_id,
                    p.instrument_id,
                    p.side,
                    p.quantity,
                    ts_now,
                    ts_now,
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
        let cache = self.cache.borrow();
        cache
            .orders_open(None, instrument_id.as_ref(), None, None, None)
            .into_iter()
            .filter_map(|o| order_to_status_report(&o, self.account_id))
            .collect()
    }

    fn check_account_row(
        &self,
        account: nautilus_model::identifiers::AccountId,
        id: InstrumentId,
        filter: Option<InstrumentId>,
    ) -> Result<(), CommandError> {
        if account != self.account_id
            || id.venue != self.primary_venue
            || filter.is_some_and(|scope| scope != id)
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
        let adapter = self.require_adapter()?;
        let Some(status) = timeout(VENUE_QUERY_TIMEOUT, adapter.query_order_status(id))
            .await
            .map_err(|_| CommandError::new("exchange_query_timeout", "Order query timed out"))?
            .map_err(venue_err_to_cmd)?
        else {
            return Ok(None);
        };
        self.check_account_row(status.account_id, status.instrument_id, scope)?;
        Ok(Some(status))
    }

    pub(super) async fn query_fills(
        &self,
        scope: Option<InstrumentId>,
        start: Option<u64>,
        end: Option<u64>,
    ) -> Result<Vec<FillReport>, CommandError> {
        if !self.live_execution_enabled {
            return Ok(self.query_fills_from_cache(scope, start, end));
        }
        let adapter = self.require_adapter()?;
        let mut rows = timeout(VENUE_QUERY_TIMEOUT, adapter.query_fills(scope, start, end))
            .await
            .map_err(|_| CommandError::new("exchange_query_timeout", "Fill query timed out"))?
            .map_err(venue_err_to_cmd)?;
        let mut seen = HashSet::new();
        for fill in &rows {
            self.check_account_row(fill.account_id, fill.instrument_id, scope)?;
        }
        rows.retain(|r| {
            let ms = r.ts_event.as_millis();
            let key = (r.instrument_id, r.venue_order_id, r.trade_id);
            start.is_none_or(|s| ms >= s) && end.is_none_or(|e| ms <= e) && seen.insert(key)
        });
        rows.sort_by_key(|r| r.ts_event);
        Ok(rows)
    }

    fn recovered_order_report(&self, order: &OrderAny) -> Option<OrderStatusReport> {
        order_to_status_report(order, self.account_id)
    }

    pub(super) fn query_order_from_cache(&self, id: &str) -> Option<OrderStatusReport> {
        let cache = self.cache.borrow();
        let cid = ClientOrderId::from(id);
        if let Some(o) = cache.order(&cid) {
            return self.recovered_order_report(&o);
        }
        let vid = VenueOrderId::from(id);
        cache
            .orders(None, None, None, None, None)
            .into_iter()
            .find(|o| o.venue_order_id() == Some(vid))
            .and_then(|o| self.recovered_order_report(&o))
    }

    pub(super) fn query_fills_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> Vec<FillReport> {
        let cache = self.cache.borrow();
        let mut fills = Vec::new();
        for order in cache.orders(None, instrument_id.as_ref(), None, None, None) {
            for event in order.events() {
                if let nautilus_model::events::OrderEventAny::Filled(filled) = event {
                    let ts_ms = filled.ts_event.as_millis();
                    if start_ms.is_some_and(|s| ts_ms < s) || end_ms.is_some_and(|e| ts_ms > e) {
                        continue;
                    }
                    let commission = filled
                        .commission
                        .unwrap_or_else(|| nautilus_model::types::Money::new(0.0, filled.currency));
                    fills.push(FillReport::new(
                        filled.account_id,
                        filled.instrument_id,
                        filled.venue_order_id,
                        filled.trade_id,
                        filled.order_side,
                        filled.last_qty,
                        filled.last_px,
                        commission,
                        filled.liquidity_side,
                        Some(filled.client_order_id),
                        None,
                        filled.ts_event,
                        filled.ts_init,
                        None,
                    ));
                }
            }
        }
        fills.sort_by_key(|f| f.ts_event);
        fills
    }
}
