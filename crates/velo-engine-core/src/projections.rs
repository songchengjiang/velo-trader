//! Local account projections shared by the real-time and historical hosts.
//! The caller checks freshness and supplies its account and instrument scope.
use nautilus_common::cache::Cache;
use nautilus_core::UnixNanos;
use nautilus_model::{
    events::OrderEventAny,
    identifiers::{AccountId, ClientOrderId, InstrumentId, Venue, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny, OrderCore},
    reports::{FillReport, OrderStatusReport},
    types::Money,
};
use std::time::{Duration, Instant};
use velo_command::protocol::{CommandError, InstrumentInfo, MarketProduct};

pub struct AccountScope<'a> {
    pub account: AccountId,
    pub venue: Venue,
    pub instrument: Option<InstrumentId>,
    /// Historical runs see only the instruments in their binding.
    pub binding: Option<&'a [InstrumentAny]>,
}

impl AccountScope<'_> {
    fn includes(&self, id: InstrumentId) -> bool {
        id.venue == self.venue
            && self.instrument.is_none_or(|s| s == id)
            && self
                .binding
                .is_none_or(|instruments| instruments.iter().any(|i| i.id() == id))
    }

    pub fn check_row(&self, account: AccountId, id: InstrumentId) -> Result<(), CommandError> {
        if account != self.account || !self.includes(id) {
            return Err(CommandError::new(
                "invalid_snapshot",
                format!("Unexpected account or instrument for {id}"),
            ));
        }
        Ok(())
    }

    /// Check the row after resolving the ID. The ID itself carries no scope.
    pub fn order(
        &self,
        cache: &Cache,
        id: &str,
        mapped: Option<ClientOrderId>,
    ) -> Result<Option<OrderStatusReport>, CommandError> {
        validate_order_id(id)?;
        let order = cache
            .order_ref(&ClientOrderId::from(id))
            .or_else(|| mapped.and_then(|cid| cache.order_ref(&cid)))
            .or_else(|| {
                cache
                    .client_order_id(&VenueOrderId::from(id))
                    .and_then(|cid| cache.order_ref(cid))
            });
        let Some(order) = order else { return Ok(None) };
        self.check_row(
            order.account_id().unwrap_or(self.account),
            order.instrument_id(),
        )?;
        Ok(Some(order_to_status_report(&order, self.account)))
    }

    pub fn open_orders(&self, cache: &Cache) -> Vec<OrderStatusReport> {
        cache
            .orders_open_refs(
                Some(&self.venue),
                self.instrument.as_ref(),
                None,
                Some(&self.account),
                None,
            )
            .into_iter()
            .filter(|o| self.includes(o.instrument_id()))
            .map(|o| order_to_status_report(&o, self.account))
            .collect()
    }

    pub fn fills(
        &self,
        cache: &Cache,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
        strategy_budget: Option<Duration>,
    ) -> Result<Vec<FillReport>, CommandError> {
        // A strategy query runs synchronously on the node's LocalSet. Keep
        // the scan short even if the worker has several seconds left.
        let deadline = strategy_budget.map(|d| Instant::now() + d.min(Duration::from_millis(10)));
        let mut fills = Vec::new();
        let mut scanned = 0;
        check_fill_scan(deadline, scanned, 0)?;
        for id in
            cache.iter_client_order_ids(Some(&self.venue), self.instrument.as_ref(), None, None)
        {
            scanned += 1;
            check_fill_scan(deadline, scanned, fills.len())?;
            let Some(order) = cache.order_ref(&id) else {
                continue;
            };
            let events = order_events(&order);
            scanned += events.len();
            check_fill_scan(deadline, scanned, fills.len())?;
            for event in events {
                if let OrderEventAny::Filled(f) = event
                    && f.account_id == self.account
                    && self.includes(f.instrument_id)
                {
                    let ts_ms = f.ts_event.as_millis();
                    if start_ms.is_some_and(|s| ts_ms < s) || end_ms.is_some_and(|e| ts_ms > e) {
                        continue;
                    }
                    check_fill_scan(deadline, scanned, fills.len() + 1)?;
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
        check_fill_scan(deadline, scanned, fills.len())?;
        Ok(fills)
    }
}

// Order::events() allocates a Vec of references for the entire order. Borrow
// the underlying slice so a single long amendment chain cannot bypass the cap.
fn order_events(order: &OrderAny) -> &[OrderEventAny] {
    let core: &OrderCore = match order {
        OrderAny::Limit(o) => o,
        OrderAny::LimitIfTouched(o) => o,
        OrderAny::Market(o) => o,
        OrderAny::MarketIfTouched(o) => o,
        OrderAny::MarketToLimit(o) => o,
        OrderAny::StopLimit(o) => o,
        OrderAny::StopMarket(o) => o,
        OrderAny::TrailingStopLimit(o) => o,
        OrderAny::TrailingStopMarket(o) => o,
    };
    core.events()
}

fn check_fill_scan(
    deadline: Option<Instant>,
    scanned: usize,
    rows: usize,
) -> Result<(), CommandError> {
    let Some(deadline) = deadline else {
        return Ok(()); // No wall clock deadline for simulations or manual queries.
    };
    if Instant::now() >= deadline {
        return Err(CommandError::new(
            "strategy_query_timeout",
            "Strategy fill scan timed out",
        ));
    }
    if scanned > 16_384 || rows > 512 {
        return Err(CommandError::new(
            "strategy_query_limit",
            "Strategy fills exceeded 16384 scanned orders and events or 512 results",
        ));
    }
    Ok(())
}

pub fn order_to_status_report_at(
    order: &OrderAny,
    default_account: AccountId,
    ts_init: UnixNanos,
) -> OrderStatusReport {
    let venue_oid = order
        .venue_order_id()
        .unwrap_or_else(|| VenueOrderId::from(order.client_order_id().as_str()));
    let mut report = OrderStatusReport::new(
        order.account_id().unwrap_or(default_account),
        order.instrument_id(),
        Some(order.client_order_id()),
        venue_oid,
        Some(order.order_side()),
        order.order_type(),
        order.time_in_force(),
        order.status(),
        order.quantity(),
        order.filled_qty(),
        // All nine OrderAny variants delegate to OrderCore.ts_init, set
        // from OrderInitialized.ts_event. init_event() collects the history.
        order.ts_init(),
        order.ts_last(),
        ts_init,
        None,
    );
    if let Some(px) = order.price() {
        report = report.with_price(px);
    }
    if let Some(tp) = order.trigger_price() {
        report = report.with_trigger_price(tp);
    }
    if order.is_reduce_only() {
        report = report.with_reduce_only(true);
    }
    if order.is_post_only() {
        report = report.with_post_only(true);
    }
    report
}

#[must_use]
pub fn order_to_status_report(order: &OrderAny, default_account: AccountId) -> OrderStatusReport {
    order_to_status_report_at(order, default_account, UnixNanos::default())
}

#[must_use]
pub fn instrument_to_info(inst: &InstrumentAny) -> InstrumentInfo {
    let raw_sym = inst.raw_symbol();
    let raw = raw_sym.as_str();
    let product = if raw.starts_with('#') {
        MarketProduct::Outcome
    } else if matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
        if raw.contains(':') {
            MarketProduct::Hip3
        } else {
            MarketProduct::Perpetual
        }
    } else {
        MarketProduct::Spot
    };
    InstrumentInfo {
        symbol: raw.to_owned(),
        instrument: inst.id(),
        product,
        price_increment: inst.price_increment(),
        size_increment: inst.size_increment(),
    }
}

pub fn validate_order_id(id: &str) -> Result<(), CommandError> {
    if id.is_empty() || id.len() > 64 {
        return Err(CommandError::new(
            "invalid_argument",
            "Expected a valid venue or client order ID",
        ));
    }
    Ok(())
}

pub fn validate_query_range(
    start_ms: Option<u64>,
    end_ms: Option<u64>,
) -> Result<(), CommandError> {
    let message = match (start_ms, end_ms) {
        (Some(0), _) | (_, Some(0)) => "Expected a positive Unix timestamp in milliseconds",
        (None, Some(_)) => "Specify from_ms before to_ms",
        (Some(start), Some(end)) if start > end => {
            "The end timestamp must be at or after the start timestamp"
        }
        _ => return Ok(()),
    };
    Err(CommandError::new("invalid_argument", message))
}

#[test]
fn strategy_fill_scan_rejects_oversized_history_without_truncating_manual_queries() {
    let deadline = Some(Instant::now() + Duration::from_secs(10));
    assert!(check_fill_scan(deadline, 16_384, 512).is_ok());
    for (work, rows) in [(16_385, 0), (600, 513)] {
        assert_eq!(
            check_fill_scan(deadline, work, rows).unwrap_err().code,
            "strategy_query_limit"
        );
    }
    assert!(check_fill_scan(None, 20_000, 2_000).is_ok());
}
