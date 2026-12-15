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

struct IocEvidence {
    interval: std::ops::RangeInclusive<u64>,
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
        {
            return Err(CommandError::new(
                "invalid_snapshot",
                format!("IOC trade outside order terms for {oid}"),
            ));
        }
        // Missing CLOIDs neither contradict a known ID nor grant ownership.
        // Remember the first value even if the order itself had no CLOID.
        if let Some(id) = fill.client_order_id {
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
        let mut unresolved = Vec::new();
        for view in reports {
            let row = &mut view.report;
            let mut binding = None;
            if view.unique_lifetime
                && let Some(local) = self.bound_report(
                    row.instrument_id,
                    row.venue_order_id,
                    row.client_order_id,
                    row.order_side,
                )
            {
                binding = local.client_order_id;
                row.client_order_id = binding;
                // The venue's IOC leg can be clipped to the executable quantity.
                // The reconciled order has the original amount and booked trades.
                if local.reduce_only && local.time_in_force == TimeInForce::Ioc {
                    *row = local;
                    continue;
                }
            }
            if row.order_status == OrderStatus::Accepted && !row.filled_qty.is_zero() {
                row.order_status = OrderStatus::PartiallyFilled;
            }
            if row.order_status == OrderStatus::Filled
                || (row.order_status == OrderStatus::Canceled && !row.filled_qty.is_zero())
            {
                unresolved.push((
                    row,
                    binding,
                    std::mem::take(&mut view.limits),
                    view.activation,
                ));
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
        for (row, binding, limits, activation) in unresolved {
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
            } else if row.reduce_only && row.time_in_force == TimeInForce::Ioc {
                external.push((row, binding, limits, activation));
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
        for (row, binding, limits, activation) in &mut external {
            let first = row.ts_accepted.as_millis();
            let last = row.ts_last.as_millis();
            let key = (row.instrument_id, row.venue_order_id);
            let evidence = IocEvidence {
                interval: first..=last,
                side: row.order_side,
                limits: std::mem::take(limits),
                activation: *activation,
                client_id: row.client_order_id,
                local: *binding,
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
        for (row, _, _, _) in external {
            let actual = windows[&(row.instrument_id, row.venue_order_id)]
                .iter()
                .find(|e| *e.interval.start() == row.ts_accepted.as_millis())
                .expect("registered order interval")
                .traded;
            row.filled_qty = Quantity::from_decimal_dp(actual, row.quantity.precision)
                .ok()
                .filter(|q| {
                    q.as_decimal() == actual
                        && actual > Decimal::ZERO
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
        let ext = self.require_extension(self.primary_venue)?;
        let result = timeout(VENUE_QUERY_TIMEOUT, ext.query_order_status(id))
            .await
            .map_err(|_| CommandError::new("exchange_query_timeout", "Order query timed out"))?
            .map_err(order_query_error)?;
        let mut views = self.order_views(result.into_iter().collect(), scope)?;
        self.normalize_orders(&mut views, scope).await?;
        Ok(views.pop().map(|view| view.report))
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
        let mut rows = timeout(VENUE_QUERY_TIMEOUT, ext.query_fills(scope, start, end))
            .await
            .map_err(|_| CommandError::new("exchange_query_timeout", "Fill query timed out"))?
            .map_err(venue_err_to_cmd)?;
        // A duplicate can be the only row with an ID. Check all rows before
        // deciding which one to display, within the canonical instrument.
        let mut clients = HashMap::new();
        for row in &mut rows {
            self.check_account_row(row.account_id, row.instrument_id, scope)?;
            if let Some(local) = self.bound_report(
                row.instrument_id,
                row.venue_order_id,
                row.client_order_id,
                Some(row.order_side),
            ) {
                row.client_order_id = local.client_order_id;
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
