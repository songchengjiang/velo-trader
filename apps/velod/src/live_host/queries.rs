use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};

use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::{Account, AccountAny},
    data::QuoteTick,
    enums::PositionSide,
    events::{AccountState, OrderEventAny},
    identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Money, Quantity},
};
use velo_command::protocol::{BookLevel, BookSnapshotResult, CommandError, PositionDetails};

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

    /// A disconnected generation can still have positions in Cache. Never
    /// interpret stale or not-yet-reconciled state as the current account.
    pub(super) fn require_current_account(&self) -> Result<(), CommandError> {
        if self.live_execution_enabled
            && (self.risk_gate.reconcile_blocking()
                || self
                    .connection_gate
                    .as_ref()
                    .is_some_and(|g| !g.state().ready)
                || self
                    .recovery_gate
                    .as_ref()
                    .is_some_and(|g| !g.state().ready)
                || self
                    .opening_gate
                    .as_ref()
                    .is_some_and(|g| !g.account_snapshot_current()))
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

    pub fn query_positions_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Result<Vec<PositionStatusReport>, CommandError> {
        self.require_current_account()?;
        let ts = get_atomic_clock_realtime().get_time_ns();
        let cache = self.cache.borrow();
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
            let row: &mut PositionStatusReport = if self.live_execution_enabled
                && let Some(&idx) = indices.get(&p.instrument_id)
            {
                &mut rows[idx]
            } else {
                if self.live_execution_enabled {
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
        let (mark_price, margin_used, leverage, has_account) = {
            let cache = self.cache.borrow();
            let mark = cache.mark_price(&id).map(|m| m.value);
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
        let unrealized_pnl = if has_account {
            self.portfolio.borrow_mut().unrealized_pnl_for_account(
                &id,
                mark_price,
                Some(&self.account_id),
                None,
            )
        } else {
            None
        };
        PositionDetails {
            position,
            mark_price,
            unrealized_pnl,
            margin_used,
            leverage,
            mode: None,
        }
    }

    pub(super) fn query_open_orders_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Result<Vec<OrderStatusReport>, CommandError> {
        self.require_current_account()?;
        Ok(self
            .cache
            .borrow()
            .orders_open_refs(
                Some(&self.primary_venue),
                instrument_id.as_ref(),
                None,
                Some(&self.account_id),
                None,
            )
            .into_iter()
            .filter_map(|o| order_to_status_report(&o, self.account_id))
            .collect())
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

    pub(super) fn query_order_status(
        &self,
        id: &str,
        scope: Option<InstrumentId>,
    ) -> Result<Option<OrderStatusReport>, CommandError> {
        self.require_current_account()?;
        let cache = self.cache.borrow();
        let cid = ClientOrderId::from(id);
        let mapped = if id.starts_with("0x") {
            self.adapter
                .as_ref()
                .and_then(|a| a.execution_handle())
                .and_then(|h| {
                    h.ws_client
                        .get_cloid_mapping(&ustr::Ustr::from(&id.to_ascii_lowercase()))
                })
        } else {
            None
        };
        let order = cache
            .order(&cid)
            .or_else(|| mapped.and_then(|key| cache.order(&key)))
            .or_else(|| {
                cache
                    .client_order_id(&VenueOrderId::from(id))
                    .and_then(|key| cache.order(key))
            });
        let Some(order) = order else {
            return Ok(None);
        };
        self.check_account_row(
            order.account_id().unwrap_or(self.account_id),
            order.instrument_id(),
            scope,
        )?;
        Ok(order_to_status_report(&order, self.account_id))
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
