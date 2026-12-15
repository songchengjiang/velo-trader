mod history;

use history::OrderView;
use std::collections::{HashMap, HashSet};

use nautilus_model::types::{Price, Quantity};
use rust_decimal::Decimal;

use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::Account,
    data::QuoteTick,
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
    events::AccountState,
    identifiers::{ClientOrderId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
};
use tokio::time::timeout;
use velo_command::{
    dsl::MarginMode,
    protocol::{CommandError, PositionDetails},
};

use velo_engine_core::risk_gate::remaining_quote_freshness;

use super::{LiveNodeContext, VENUE_QUERY_TIMEOUT, order_to_status_report, venue_err_to_cmd};

/// Only a locally bound client ID can also be known by its deterministic
/// venue CLOID. Opaque client IDs are case-sensitive, hexadecimal CLOIDs are not.
fn same_ioc_id(
    expected: ClientOrderId,
    actual: ClientOrderId,
    local: Option<ClientOrderId>,
) -> bool {
    if expected == actual {
        return true;
    }
    let hex = expected.as_str();
    if hex.len() == 34
        && hex.as_bytes()[..2].eq_ignore_ascii_case(b"0x")
        && hex.as_bytes()[2..].iter().all(u8::is_ascii_hexdigit)
        && hex.eq_ignore_ascii_case(actual.as_str())
    {
        return true;
    }
    local.is_some_and(|cid| {
        expected == cid
            && actual
                .as_str()
                .eq_ignore_ascii_case(&velo_storage::deterministic_cloid_hex(cid))
    })
}

fn order_query_error(err: velo_venues::VenueError) -> CommandError {
    match err {
        velo_venues::VenueError::InvalidSnapshot { message, .. } => {
            CommandError::new("invalid_snapshot", message)
        }
        other => venue_err_to_cmd(other),
    }
}

// A cancellation is an execution claim even when the entire original size
// appears to remain. Both direct status and history must check that claim.
fn terminal_reduce_ioc(row: &OrderStatusReport) -> bool {
    row.reduce_only
        && row.time_in_force == TimeInForce::Ioc
        && matches!(
            row.order_status,
            OrderStatus::Filled | OrderStatus::Canceled
        )
}

struct IocEvidence {
    interval: std::ops::RangeInclusive<u64>,
    closed_at: u64,
    side: Option<OrderSide>,
    limits: Vec<(u64, Price)>,
    activation: Option<u64>,
    client_id: Option<ClientOrderId>,
    local: Option<ClientOrderId>,
    traded: Decimal,
}

impl IocEvidence {
    fn check(&mut self, fill: &FillReport) -> Result<(), CommandError> {
        let oid = fill.venue_order_id;
        if self.side != Some(fill.order_side)
            || self
                .activation
                .is_some_and(|at| fill.ts_event.as_millis() < at)
            || !self.interval.contains(&fill.ts_event.as_millis())
            || fill.ts_event.as_millis() > self.closed_at
        {
            return Err(CommandError::new(
                "invalid_snapshot",
                format!("IOC trade outside order terms for {oid}"),
            ));
        }
        // Missing CLOIDs neither contradict a known ID nor grant ownership.
        // Remember the first value even if the order itself had no CLOID.
        if let Some(id) = fill.client_order_id {
            let id = self
                .local
                .filter(|cid| same_ioc_id(*cid, id, self.local))
                .unwrap_or(id);
            let expected = *self.client_id.get_or_insert(id);
            if !same_ioc_id(expected, id, self.local) {
                return Err(CommandError::new(
                    "invalid_snapshot",
                    format!("Conflicting IOC client IDs for {oid}"),
                ));
            }
        }
        // A fill at an update's exact millisecond must satisfy both
        // limits: the two events have no reliable intra-ms ordering.
        let at = fill.ts_event.as_millis();
        let active = self
            .limits
            .partition_point(|(start, _)| *start < at)
            .saturating_sub(1);
        for &(_, limit) in self.limits[active..]
            .iter()
            .take_while(|(start, _)| *start <= at)
        {
            let allowed = match fill.order_side {
                OrderSide::Buy => fill.last_px <= limit,
                OrderSide::Sell => fill.last_px >= limit,
            };
            if !allowed {
                return Err(CommandError::new(
                    "invalid_snapshot",
                    format!("IOC trade breaches limit for {oid}"),
                ));
            }
        }
        Ok(())
    }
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
    /// fallback. Returns `quote_unavailable` when absent or `quote_stale` when outside the
    /// configured freshness budget.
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
            if let Err(reason) = remaining_quote_freshness(&quote, now_ns, budget) {
                return Err(CommandError::new(
                    "quote_stale",
                    format!(
                        "Cached quote for {} is stale ({reason}); refusing strategy REST fallback",
                        instrument.id()
                    ),
                ));
            }
        }
        Ok(quote)
    }

    /// Reads a fresh cached quote when present, otherwise fetches and caches a venue snapshot
    /// so `RiskEngine`, opening price protection, and execution adapters have a fresh two-sided
    /// orderbook reference.
    pub async fn query_quote(&self, instrument: &InstrumentAny) -> Result<QuoteTick, CommandError> {
        let cached = self.cache.borrow().quote(&instrument.id()).copied();
        if let Some(quote) = cached {
            let is_fresh = self
                .risk_gate
                .price_freshness_budget()
                .is_some_and(|budget| {
                    let now_ns = get_atomic_clock_realtime().get_time_ns().as_u64();
                    remaining_quote_freshness(&quote, now_ns, budget).is_ok()
                });
            if is_fresh {
                return Ok(quote);
            }
        }
        let quote = self.query_venue_quote(instrument).await?;
        let _ = self.cache.borrow_mut().add_quote(quote);
        Ok(quote)
    }

    /// Requests a one-shot quote snapshot directly from the venue.
    pub async fn query_venue_quote(
        &self,
        instrument: &InstrumentAny,
    ) -> Result<QuoteTick, CommandError> {
        let ext = self.require_extension(instrument.id().venue)?;
        timeout(VENUE_QUERY_TIMEOUT, ext.query_quote(instrument))
            .await
            .map_err(|_| CommandError::new("market_data_unavailable", "Quote query timed out"))?
            .map_err(venue_err_to_cmd)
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

    /// A live read and a manual close must agree on the account, scope and source of truth.
    /// Never substitute the local fill ledger for a failed clearinghouse query.
    pub(super) async fn query_venue_positions(
        &self,
        instrument: Option<&InstrumentAny>,
    ) -> Result<Vec<PositionDetails>, CommandError> {
        let venue = instrument.map_or(self.primary_venue, |inst| inst.id().venue);
        let ext = self.require_extension(venue)?;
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
            ext.query_position_details(instrument, &instruments),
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
        self.risk_gate
            .open_order_reports(&self.cache.borrow(), self.account_id, instrument_id)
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

    /// A wire CLOID alone never grants ownership. Require the execution engine's
    /// bidirectional OID binding and the exact account, instrument and side.
    fn bound_report(
        &self,
        instrument: InstrumentId,
        oid: VenueOrderId,
        wire: Option<ClientOrderId>,
        side: Option<OrderSide>,
    ) -> Option<OrderStatusReport> {
        let cache = self.cache.borrow();
        let cid = *cache.client_order_id(&oid)?;
        let order = cache.order(&cid)?;
        if cache.venue_order_id(&cid) != Some(&oid)
            || order.client_order_id() != cid
            || order.account_id() != Some(self.account_id)
            || order.instrument_id() != instrument
            || order.venue_order_id() != Some(oid)
            || side.is_some_and(|side| side != order.order_side())
            || wire.is_some_and(|id| {
                id != cid
                    && !id
                        .as_str()
                        .eq_ignore_ascii_case(&velo_storage::deterministic_cloid_hex(cid))
            })
        {
            return None;
        }
        self.recovered_order_report(&order)
    }

    async fn normalize_orders(
        &self,
        reports: &mut [OrderView],
        scope: Option<InstrumentId>,
    ) -> Result<(), CommandError> {
        self.resolve_orders(reports, scope).await?;
        // No borrow across I/O. A callback may have superseded the OID
        // mapping or updated a recovered IOC while evidence was in flight.
        for view in reports {
            if let Some(local) = &view.binding {
                let current = self.bound_report(
                    local.instrument_id,
                    local.venue_order_id,
                    local.client_order_id,
                    local.order_side,
                );
                if !current.is_some_and(|r| {
                    r.client_order_id == local.client_order_id
                        && r.ts_accepted == local.ts_accepted
                        && r.ts_last == local.ts_last
                        && r.quantity == local.quantity
                        && r.filled_qty == local.filled_qty
                        && r.order_status == local.order_status
                }) {
                    return Err(CommandError::new(
                        "invalid_snapshot",
                        "Order binding changed during query",
                    ));
                }
            }
        }
        Ok(())
    }

    async fn resolve_orders(
        &self,
        reports: &mut [OrderView],
        scope: Option<InstrumentId>,
    ) -> Result<(), CommandError> {
        let mut unresolved = Vec::new();
        for view in reports {
            let binding = view.alias();
            let row = &mut view.report;
            if let Some(local) = &view.binding
                && row.client_order_id.is_some()
            {
                row.client_order_id = binding;
                // A clipped local leg needs its reconciled quantity. Do not
                // substitute a local order for an unrelated exchange report.
                if row.reduce_only
                    && row.time_in_force == TimeInForce::Ioc
                    && local.reduce_only
                    && local.time_in_force == TimeInForce::Ioc
                {
                    *row = local.clone();
                    continue;
                }
            }
            if row.order_status == OrderStatus::Accepted && !row.filled_qty.is_zero() {
                row.order_status = OrderStatus::PartiallyFilled;
            }
            if terminal_reduce_ioc(row)
                || row.order_status == OrderStatus::Filled
                || (row.order_status == OrderStatus::Canceled && !row.filled_qty.is_zero())
            {
                unresolved.push(view);
            }
        }
        if unresolved.is_empty() {
            return Ok(());
        }

        // A disputed CLOID can veto a terminal claim. It cannot establish an
        // OID binding, clear the intent or attribute trades to a strategy.
        let pending = self
            .try_pending_orders_async()
            .await
            .map_err(|e| CommandError::new("invalid_snapshot", e))?;
        let mut external = Vec::new();
        for view in unresolved {
            let row = &mut view.report;
            if row.client_order_id.is_some_and(|id| {
                pending.orders.iter().any(|intent| {
                    intent.instrument.as_deref() == Some(row.instrument_id.to_string().as_str())
                        && (intent.request_id == id.as_str()
                            || intent
                                .cloid
                                .as_deref()
                                .is_some_and(|c| c.eq_ignore_ascii_case(id.as_str())))
                })
            }) {
                row.order_status = OrderStatus::Submitted;
                row.filled_qty = Quantity::zero(row.quantity.precision);
                row.cancel_reason = Some("execution_unverified".into());
            } else if terminal_reduce_ioc(row) {
                external.push(view);
            }
        }
        if external.is_empty() {
            return Ok(());
        }

        // One shared account read for the history, bounded by venue timestamps.
        // Only the matched trades within each order's own lifetime are evidence.
        // Never feed these display-only rows to the intent or execution ledger.
        let (mut start, mut end) = (u64::MAX, 0);
        let mut windows = HashMap::new();
        for view in &mut external {
            let row = &view.report;
            let first = row.ts_accepted.as_millis();
            let mut last = row.ts_last.as_millis();
            // A delayed repeat cannot extend this observation over a
            // subsequent lifetime, including a different type of order.
            if let Some(next) = view.next_acceptance {
                last = last.min(next.saturating_sub(1));
            }
            let key = (row.instrument_id, row.venue_order_id);
            let evidence = IocEvidence {
                // Read through the last notice to detect contradictory late
                // trades. Only the first terminal can close this interval.
                interval: first..=last,
                closed_at: view.closed_at.unwrap_or(last),
                side: row.order_side,
                limits: std::mem::take(&mut view.limits),
                activation: view.activation,
                client_id: row.client_order_id,
                local: view.alias(),
                traded: Decimal::ZERO,
            };
            if first == 0 || first > last {
                return Err(CommandError::new(
                    "invalid_snapshot",
                    format!("Ambiguous IOC interval for {}", row.venue_order_id),
                ));
            }
            windows.entry(key).or_insert_with(Vec::new).push(evidence);
            start = start.min(first);
            end = end.max(last);
        }
        let ext = self.require_extension(self.primary_venue)?;
        let fills = timeout(
            VENUE_QUERY_TIMEOUT,
            ext.query_order_fills(scope, start, end),
        )
        .await
        .map_err(|_| CommandError::new("exchange_query_timeout", "IOC fill query timed out"))?
        .map_err(|err| CommandError::new(err.code(), format!("Unverified IOC trades: {err}")))?;
        let mut seen = HashSet::new();
        for fill in fills {
            self.check_account_row(fill.account_id, fill.instrument_id, scope)?;
            let key = (fill.instrument_id, fill.venue_order_id);
            let Some(lifetimes) = windows.get_mut(&key) else {
                continue;
            };
            let Some(evidence) = lifetimes
                .iter_mut()
                .find(|e| e.interval.contains(&fill.ts_event.as_millis()))
            else {
                // History covers the union of multiple independent lifetimes.
                // An unrelated interval cannot supply this execution.
                continue;
            };
            // Validate every row before counting each economic trade once.
            evidence.check(&fill)?;
            if seen.insert((key, *evidence.interval.start(), fill.trade_id)) {
                evidence.traded = evidence
                    .traded
                    .checked_add(fill.last_qty.as_decimal())
                    .ok_or_else(|| {
                        CommandError::new("invalid_snapshot", "IOC fill total overflow")
                    })?;
            }
        }
        for view in external {
            let row = &mut view.report;
            let evidence = windows[&(row.instrument_id, row.venue_order_id)]
                .iter()
                .find(|e| *e.interval.start() == row.ts_accepted.as_millis())
                .expect("registered order interval");
            let actual = evidence.traded;
            if evidence.local.is_some() && evidence.client_id == evidence.local {
                row.client_order_id = evidence.local;
            }
            row.filled_qty = Quantity::from_decimal_dp(actual, row.quantity.precision)
                .ok()
                .filter(|q| {
                    q.as_decimal() == actual
                        && !row.quantity.is_zero()
                        && (actual > Decimal::ZERO || row.order_status == OrderStatus::Canceled)
                        && actual <= row.quantity.as_decimal()
                        // Contradictory venue terms can veto the result but
                        // cannot supply execution evidence for a missing trade.
                        && row.filled_qty.as_decimal() == actual
                })
                .ok_or_else(|| {
                    CommandError::new(
                        "invalid_snapshot",
                        format!("Unverified IOC trades for {}", row.venue_order_id),
                    )
                })?;
            row.order_status = OrderStatus::Canceled;
            if row.filled_qty == row.quantity {
                row.cancel_reason = Some(velo_command::protocol::ORIGINAL_QUANTITY_UNKNOWN.into());
            }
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
        // One deadline for the status, at most one history snapshot and
        // the shared fill proof. Never issue one request per amendment.
        timeout(VENUE_QUERY_TIMEOUT, async {
            let ext = self.require_extension(self.primary_venue)?;
            let Some(status) = ext
                .query_order_status(id)
                .await
                .map_err(order_query_error)?
            else {
                return Ok(None);
            };
            self.check_account_row(status.account_id, status.instrument_id, scope)?;
            let accepted = status.ts_accepted;
            let instrument = status.instrument_id;
            let oid = status.venue_order_id;
            let terminal_ioc = terminal_reduce_ioc(&status);
            let mut rows = Vec::new();
            if terminal_ioc
                || self
                    .bound_report(instrument, oid, status.client_order_id, status.order_side)
                    .is_some()
            {
                rows = ext
                    .query_order_history(Some(instrument))
                    .await
                    .map_err(order_query_error)?;
                rows.retain(|r| r.instrument_id == instrument && r.venue_order_id == oid);
                if terminal_ioc && !rows.iter().any(|r| r.ts_accepted == accepted) {
                    return Err(CommandError::new(
                        "invalid_snapshot",
                        "Missing order history for IOC execution",
                    ));
                }
            }
            rows.push(status);
            let mut views = self.order_views(rows, Some(instrument))?;
            views.retain(|view| view.report.ts_accepted == accepted);
            if views.len() != 1 {
                return Err(CommandError::new(
                    "invalid_snapshot",
                    "Ambiguous order lifetime",
                ));
            }
            self.normalize_orders(&mut views, Some(instrument)).await?;
            Ok(views.pop().map(|view| view.report))
        })
        .await
        .map_err(|_| CommandError::new("exchange_query_timeout", "Order query timed out"))?
    }

    pub(super) async fn query_order_history(
        &self,
        scope: Option<InstrumentId>,
    ) -> Result<Vec<OrderStatusReport>, CommandError> {
        if !self.live_execution_enabled {
            return Ok(self.query_order_history_from_cache(scope));
        }
        let ext = self.require_extension(self.primary_venue)?;
        let rows = timeout(VENUE_QUERY_TIMEOUT, ext.query_order_history(scope))
            .await
            .map_err(|_| {
                CommandError::new("exchange_query_timeout", "Order history query timed out")
            })?
            .map_err(order_query_error)?;
        let mut views = self.order_views(rows, scope)?;
        self.normalize_orders(&mut views, scope).await?;
        views.sort_by_key(|view| {
            (
                view.report.ts_last,
                view.report.instrument_id,
                view.report.venue_order_id,
            )
        });
        Ok(views.into_iter().map(|view| view.report).collect())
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
        let ext = self.require_extension(self.primary_venue)?;
        // Only an already bound OID could need an alias. One history
        // request covers every such key, including account-wide queries.
        let (mut rows, views) = timeout(VENUE_QUERY_TIMEOUT, async {
            let rows = ext
                .query_fills(scope, start, end)
                .await
                .map_err(venue_err_to_cmd)?;
            let mut keys = HashSet::new();
            for fill in &rows {
                self.check_account_row(fill.account_id, fill.instrument_id, scope)?;
                if self
                    .cache
                    .borrow()
                    .client_order_id(&fill.venue_order_id)
                    .is_some()
                {
                    keys.insert((fill.instrument_id, fill.venue_order_id));
                }
            }
            let mut views = HashMap::new();
            if !keys.is_empty() {
                let mut history = ext
                    .query_order_history(scope)
                    .await
                    .map_err(order_query_error)?;
                history.retain(|r| keys.contains(&(r.instrument_id, r.venue_order_id)));
                for view in self.order_views(history, scope)? {
                    if view.alias().is_some() {
                        views.insert(
                            (view.report.instrument_id, view.report.venue_order_id),
                            view,
                        );
                    }
                }
            }
            Ok::<_, CommandError>((rows, views))
        })
        .await
        .map_err(|_| CommandError::new("exchange_query_timeout", "Fill query timed out"))??;
        // A duplicate can be the only row with an ID. Check all rows before
        // deciding which one to display, within the canonical instrument.
        let mut clients = HashMap::new();
        for row in &mut rows {
            if let Some(cid) = views
                .get(&(row.instrument_id, row.venue_order_id))
                .and_then(|view| view.fill_alias(row))
            {
                row.client_order_id = Some(cid);
            }
            if let Some(id) = row.client_order_id {
                let key = (row.instrument_id, row.venue_order_id, row.trade_id);
                let prior = clients.entry(key).or_insert(id);
                if !same_ioc_id(*prior, id, None) {
                    return Err(CommandError::new(
                        "invalid_snapshot",
                        "Conflicting fill client IDs",
                    ));
                }
            }
        }
        let mut seen = HashSet::new();
        rows.retain_mut(|r| {
            let ms = r.ts_event.as_millis();
            let key = (r.instrument_id, r.venue_order_id, r.trade_id);
            r.client_order_id = clients.get(&key).copied();
            start.is_none_or(|s| ms >= s) && end.is_none_or(|e| ms <= e) && seen.insert(key)
        });
        rows.sort_by_key(|r| r.ts_event);
        Ok(rows)
    }

    fn recovered_order_report(&self, order: &OrderAny) -> Option<OrderStatusReport> {
        if let Some(oid) = order.venue_order_id()
            && let Some(outcome) = self.startup_intent_cleanup.borrow().venue_only_iocs.get(&(
                order.instrument_id(),
                order.client_order_id(),
                oid,
            ))
        {
            return Some(outcome.clone());
        }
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

    pub(super) fn query_order_history_from_cache(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> Vec<OrderStatusReport> {
        let cache = self.cache.borrow();
        let mut out: Vec<OrderStatusReport> = cache
            .orders(None, instrument_id.as_ref(), None, None, None)
            .into_iter()
            .filter_map(|o| self.recovered_order_report(&o))
            .collect();
        out.sort_by_key(|r| r.ts_last);
        out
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ioc_alias_requires_the_verified_local_binding() {
        let local = ClientOrderId::from("VELO-CLS-local");
        let alias = ClientOrderId::from(velo_storage::deterministic_cloid_hex(local).as_str());
        let other = ClientOrderId::from("VELO-CLS-other");
        let wrong = ClientOrderId::from(velo_storage::deterministic_cloid_hex(other).as_str());
        assert!(same_ioc_id(local, alias, Some(local)));
        assert!(same_ioc_id(local, local, None));
        assert!(!same_ioc_id(local, alias, None));
        assert!(!same_ioc_id(local, alias, Some(other)));
        assert!(!same_ioc_id(local, wrong, Some(local)));
        assert!(!same_ioc_id(
            local,
            ClientOrderId::from("velo-cls-local"),
            None
        ));
    }
}
