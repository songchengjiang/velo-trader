// SPDX-License-Identifier: LGPL-3.0-or-later
//! Local account projections shared by the real-time and historical hosts.
//! The caller checks freshness and supplies its account and instrument scope.
use nautilus_common::cache::Cache;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::QuoteTick,
    enums::{AccountType, LiquiditySide, OrderStatus, OrderType, PositionSide, TimeInForce},
    events::{AccountState, OrderEventAny},
    identifiers::{AccountId, ClientOrderId, InstrumentId, Venue, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny, OrderCore},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::Money,
};
use std::time::{Duration, Instant};
use velo_command::protocol::{
    AccountBalanceEntry, AccountSummary, CommandError, FillRecord, InstrumentInfo,
    MarginBalanceEntry, MarketProduct, OrderReport, PositionReport, QuoteSnapshot,
    VeloLiquiditySide, VeloOrderStatus, VeloOrderType, VeloPositionSide, VeloTimeInForce,
};
use velo_strategy_step::from_order_side;

#[must_use]
pub fn quote_to_snapshot(q: &QuoteTick) -> QuoteSnapshot {
    QuoteSnapshot {
        instrument_id: q.instrument_id.to_string(),
        bid_price: q.bid_price.as_decimal(),
        ask_price: q.ask_price.as_decimal(),
        bid_size: q.bid_size.as_decimal(),
        ask_size: q.ask_size.as_decimal(),
        ts_event_ms: q.ts_event.as_millis(),
    }
}

pub fn account_to_summary(a: &AccountState) -> Result<AccountSummary, CommandError> {
    let account_type = match a.account_type {
        AccountType::Margin => "margin",
        AccountType::Cash => "cash",
        AccountType::Betting | AccountType::Wallet => {
            return Err(CommandError::new(
                "unsupported_account_type",
                "Expected a cash or margin account",
            ));
        }
    };
    Ok(AccountSummary {
        account_id: a.account_id.to_string(),
        account_type: account_type.into(),
        base_currency: a.base_currency.map(|c| c.to_string()),
        balances: a
            .balances
            .iter()
            .map(|b| AccountBalanceEntry {
                currency: b.currency.to_string(),
                total: b.total.as_decimal(),
                locked: b.locked.as_decimal(),
                free: b.free.as_decimal(),
            })
            .collect(),
        margins: a
            .margins
            .iter()
            .map(|b| MarginBalanceEntry {
                currency: b.currency.to_string(),
                initial: b.initial.as_decimal(),
                maintenance: b.maintenance.as_decimal(),
                instrument_id: b.instrument_id.map(|id| id.to_string()),
            })
            .collect(),
        ts_event_ms: a.ts_event.as_millis(),
    })
}

pub fn order_report_to_dto(o: &OrderStatusReport) -> Result<OrderReport, CommandError> {
    // An absent side or an unsupported auction instruction must never be
    // presented as a valid buy/sell or a different execution instruction.
    let side = o.order_side.ok_or_else(|| {
        CommandError::new(
            "invalid_order_report",
            format!("Missing side for order {}", o.venue_order_id),
        )
    })?;
    Ok(OrderReport {
        account_id: o.account_id.to_string(),
        instrument_id: o.instrument_id.to_string(),
        client_order_id: o.client_order_id.map(|id| id.to_string()),
        venue_order_id: o.venue_order_id.to_string(),
        side: from_order_side(side),
        order_type: match o.order_type {
            OrderType::Market => VeloOrderType::Market,
            OrderType::Limit => VeloOrderType::Limit,
            OrderType::StopMarket => VeloOrderType::StopMarket,
            OrderType::StopLimit => VeloOrderType::StopLimit,
            OrderType::MarketToLimit => VeloOrderType::MarketToLimit,
            OrderType::MarketIfTouched => VeloOrderType::MarketIfTouched,
            OrderType::LimitIfTouched => VeloOrderType::LimitIfTouched,
            OrderType::TrailingStopMarket => VeloOrderType::TrailingStopMarket,
            OrderType::TrailingStopLimit => VeloOrderType::TrailingStopLimit,
        },
        time_in_force: match o.time_in_force {
            TimeInForce::Gtc => VeloTimeInForce::Gtc,
            TimeInForce::Ioc => VeloTimeInForce::Ioc,
            TimeInForce::Fok => VeloTimeInForce::Fok,
            TimeInForce::Gtd => VeloTimeInForce::Gtd,
            TimeInForce::Day => VeloTimeInForce::Day,
            TimeInForce::AtTheOpen | TimeInForce::AtTheClose => {
                return Err(CommandError::new(
                    "invalid_order_report",
                    "Auction time in force is unsupported",
                ));
            }
        },
        status: match o.order_status {
            OrderStatus::Initialized | OrderStatus::Emulated => VeloOrderStatus::Initialized,
            OrderStatus::Denied => VeloOrderStatus::Denied,
            OrderStatus::Submitted | OrderStatus::Released => VeloOrderStatus::Submitted,
            OrderStatus::Accepted => VeloOrderStatus::Accepted,
            OrderStatus::Rejected => VeloOrderStatus::Rejected,
            OrderStatus::Canceled | OrderStatus::Voided => VeloOrderStatus::Canceled,
            OrderStatus::Expired => VeloOrderStatus::Expired,
            OrderStatus::Triggered => VeloOrderStatus::Triggered,
            OrderStatus::PendingUpdate => VeloOrderStatus::PendingUpdate,
            OrderStatus::PendingCancel => VeloOrderStatus::PendingCancel,
            OrderStatus::PartiallyFilled => VeloOrderStatus::PartiallyFilled,
            OrderStatus::Filled => VeloOrderStatus::Filled,
        },
        quantity: o.quantity.as_decimal(),
        filled_qty: o.filled_qty.as_decimal(),
        price: o.price.map(|v| v.as_decimal()),
        trigger_price: o.trigger_price.map(|v| v.as_decimal()),
        avg_px: o.avg_px,
        post_only: o.post_only,
        reduce_only: o.reduce_only,
        cancel_reason: o.cancel_reason.clone(),
        ts_accepted_ms: o.ts_accepted.as_millis(),
        ts_last_ms: o.ts_last.as_millis(),
    })
}

#[must_use]
pub fn fill_report_to_dto(f: &FillReport) -> FillRecord {
    FillRecord {
        account_id: f.account_id.to_string(),
        instrument_id: f.instrument_id.to_string(),
        client_order_id: f.client_order_id.map(|id| id.to_string()),
        venue_order_id: f.venue_order_id.to_string(),
        trade_id: f.trade_id.to_string(),
        side: from_order_side(f.order_side),
        last_qty: f.last_qty.as_decimal(),
        last_px: f.last_px.as_decimal(),
        commission: f.commission.as_decimal(),
        commission_currency: f.commission.currency.to_string(),
        liquidity_side: match f.liquidity_side {
            LiquiditySide::Maker => VeloLiquiditySide::Maker,
            LiquiditySide::Taker => VeloLiquiditySide::Taker,
            LiquiditySide::NoLiquiditySide => VeloLiquiditySide::Unknown,
        },
        ts_event_ms: f.ts_event.as_millis(),
    }
}

#[must_use]
pub fn position_report_to_dto(p: &PositionStatusReport) -> PositionReport {
    PositionReport {
        account_id: p.account_id.to_string(),
        instrument_id: p.instrument_id.to_string(),
        side: match p.position_side {
            PositionSide::Flat => VeloPositionSide::Flat,
            PositionSide::Long => VeloPositionSide::Long,
            PositionSide::Short => VeloPositionSide::Short,
        },
        quantity: p.quantity.as_decimal(),
        signed_qty: p.signed_decimal_qty,
        avg_px_open: p.avg_px_open,
        ts_last_ms: p.ts_last.as_millis(),
    }
}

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
        instrument: inst.id().to_string(),
        product,
        price_increment: inst.price_increment().as_decimal(),
        size_increment: inst.size_increment().as_decimal(),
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

#[cfg(test)]
mod dto_tests {
    use super::*;
    use nautilus_core::UUID4;
    use nautilus_model::{
        enums::OrderSide,
        identifiers::TradeId,
        types::{AccountBalance, MarginBalance, Price, Quantity},
    };
    use rust_decimal::Decimal;
    use velo_command::protocol::is_incomplete_close_order;

    const MARKET: &str = "BTC-USD-PERP.HYPERLIQUID";
    const NS: u64 = 1_700_000_000_123_999_999;
    const MS: u64 = 1_700_000_000_123;

    #[test]
    fn query_snapshots_keep_decimal_precision_and_truncate_submilliseconds() {
        let q = QuoteTick::new(
            InstrumentId::from(MARKET),
            Price::from("50000.01"),
            Price::from("50000.02"),
            Quantity::from("0.00001"),
            Quantity::from("0.00002"),
            NS.into(),
            (NS + 1).into(),
        );
        assert_eq!(
            serde_json::to_value(quote_to_snapshot(&q)).unwrap(),
            serde_json::json!({
                "instrument_id":MARKET,"bid_price":"50000.01","ask_price":"50000.02",
                "bid_size":"0.00001","ask_size":"0.00002","ts_event_ms":MS,
            })
        );
        let account = AccountState::new(
            AccountId::from("PAPER-1"),
            AccountType::Margin,
            vec![AccountBalance::new(
                Money::from("100 USDC"),
                Money::from("5 USDC"),
                Money::from("95 USDC"),
            )],
            vec![MarginBalance::new(
                Money::from("5 USDC"),
                Money::from("1 USDC"),
                Some(q.instrument_id),
            )],
            true,
            UUID4::new(),
            NS.into(),
            (NS + 1).into(),
            None,
        );
        let dto = account_to_summary(&account).unwrap();
        assert_eq!(dto.ts_event_ms, MS);
        assert_eq!(dto.account_type, "margin");
        assert_eq!(dto.margins[0].instrument_id.as_deref(), Some(MARKET));
        let json = serde_json::to_value(&dto).unwrap();
        assert_eq!(json["balances"][0]["currency"], "USDC");
        assert_eq!(
            json["balances"][0]["free"]
                .as_str()
                .unwrap()
                .parse::<Decimal>()
                .unwrap(),
            Decimal::from(95)
        );
        assert!(!json.to_string().contains(" USDC"));
        assert!(json.get("ts_init").is_none() && json.get("event_id").is_none());
    }

    #[test]
    fn order_status_does_not_expose_simulator_states_or_assume_a_full_close() {
        let mut order = OrderStatusReport::new(
            AccountId::from("PAPER-1"),
            InstrumentId::from(MARKET),
            None,
            VenueOrderId::from("42"),
            Some(OrderSide::Sell),
            OrderType::StopLimit,
            TimeInForce::Gtc,
            OrderStatus::Filled,
            Quantity::from("2.1"),
            Quantity::from("2.0"),
            NS.into(),
            (NS + 1).into(),
            (NS + 2).into(),
            None,
        )
        .with_price(Price::from("50100.01"));
        let short = order_report_to_dto(&order).unwrap();
        assert!(is_incomplete_close_order(&short));
        assert_eq!((short.ts_accepted_ms, short.ts_last_ms), (MS, MS + 1));
        let json = serde_json::to_value(&short).unwrap();
        assert_eq!(json["order_type"], "stop_limit");
        assert_eq!(json["side"], "sell");
        assert_eq!(json["status"], "filled");
        assert_eq!(json["price"], "50100.01");
        for key in [
            "client_order_id",
            "report_id",
            "ts_init",
            "event_id",
            "contingency_type",
            "order_list_id",
            "trailing_offset_type",
            "order_status",
            "type",
        ] {
            assert!(json.get(key).is_none(), "{key}");
        }
        order.filled_qty = order.quantity;
        assert!(!is_incomplete_close_order(
            &order_report_to_dto(&order).unwrap()
        ));
        for (status, expected) in [
            (OrderStatus::Emulated, VeloOrderStatus::Initialized),
            (OrderStatus::Released, VeloOrderStatus::Submitted),
            (OrderStatus::Voided, VeloOrderStatus::Canceled),
            (
                OrderStatus::PartiallyFilled,
                VeloOrderStatus::PartiallyFilled,
            ),
        ] {
            order.order_status = status;
            let dto = order_report_to_dto(&order).unwrap();
            assert_eq!(dto.status, expected);
            assert!(is_incomplete_close_order(&dto));
        }
        order.order_side = None;
        assert!(order_report_to_dto(&order).is_err());
    }

    #[test]
    fn fills_and_short_positions_preserve_signs_and_fee_currency() {
        let fill = FillReport::new(
            AccountId::from("PAPER-1"),
            InstrumentId::from(MARKET),
            VenueOrderId::from("42"),
            TradeId::from("7"),
            OrderSide::Sell,
            Quantity::from("1.25"),
            Price::from("50100.01"),
            Money::from("-0.01 USDC"),
            LiquiditySide::NoLiquiditySide,
            None,
            None,
            NS.into(),
            (NS + 1).into(),
            None,
        );
        let dto = fill_report_to_dto(&fill);
        assert_eq!(dto.commission, Decimal::new(-1, 2));
        assert_eq!(dto.commission_currency, "USDC");
        assert_eq!(dto.liquidity_side, VeloLiquiditySide::Unknown);
        assert_eq!(dto.ts_event_ms, MS);
        let pos = PositionStatusReport::new(
            fill.account_id,
            fill.instrument_id,
            PositionSide::Short,
            fill.last_qty,
            NS.into(),
            (NS + 1).into(),
            None,
            None,
            None,
        );
        let dto = position_report_to_dto(&pos);
        assert_eq!(dto.signed_qty, -dto.quantity);
        assert_eq!(dto.side, VeloPositionSide::Short);
        assert_eq!(dto.ts_last_ms, MS);
    }
}
