// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stateless checks shared by order and amendment admission. Callers retain
//! the gate lock until every leg has passed and the reservation is committed.
use super::*;
use crate::params::{
    DEFAULT_MARKET_ORDER_SLIPPAGE_BPS, PARAMS_ORDER_SLIPPAGE_BPS, approved_order_price,
    derive_market_order_limit_price,
};
use nautilus_core::{Params, UnixNanos};
use velo_command::protocol::{DEFAULT_MAX_ADVERSE_PRICE_BPS, DEFAULT_MAX_SPREAD_BPS};

/// Age uses exchange event time. Callers that prohibit future quotes validate
/// the timestamp separately. At the exact boundary the remaining budget is zero.
#[must_use]
pub fn quote_budget_remaining(
    quote: &QuoteTick,
    now_ns: u64,
    budget: Duration,
) -> Option<Duration> {
    budget.checked_sub(Duration::from_nanos(
        now_ns.saturating_sub(quote.ts_event.as_u64()),
    ))
}

impl VeloRiskGuard {
    /// Pin the deadline at admission so queueing never renews the quote.
    /// An unbounded budget or a deadline outside the clock's range has no expiry.
    #[must_use]
    pub fn opening_quote_deadline(&self, quote: &QuoteTick) -> Option<UnixNanos> {
        let budget = self.price_freshness_budget()?;
        let ns = u64::try_from(budget.as_nanos()).ok()?;
        quote.ts_event.as_u64().checked_add(ns).map(UnixNanos::from)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpeningPriceCheck {
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub worst_exec_price: Decimal,
    pub reduce_only: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct OrderBookFreshness {
    pub quote: Option<QuoteTick>,
    pub now_ns: u64,
    pub feed_connected: bool,
    pub sequence_recovered: bool,
}

impl OrderBookFreshness {
    #[must_use]
    pub const fn healthy(quote: Option<QuoteTick>, now_ns: u64) -> Self {
        Self {
            quote,
            now_ns,
            feed_connected: true,
            sequence_recovered: true,
        }
    }
}

#[must_use]
pub fn extract_opening_price_checks(
    orders: &[OrderAny],
    params: Option<&Params>,
    instrument: &InstrumentAny,
    quote: Option<QuoteTick>,
) -> Vec<OpeningPriceCheck> {
    let dec = instrument.price_precision();
    orders
        .iter()
        .map(|order| {
            let side = order.order_side();
            let is_buy = matches!(side, OrderSide::Buy);
            let cid = order.client_order_id();
            let worst_exec_price = match order {
                OrderAny::Limit(o) => o.price.as_decimal(),
                OrderAny::StopLimit(o) => o.price.as_decimal(),
                OrderAny::LimitIfTouched(o) => o.price.as_decimal(),
                OrderAny::Market(_) => approved_order_price(params, cid.as_str())
                    .or_else(|| {
                        quote.map(|q| {
                            let ref_px = if is_buy {
                                q.ask_price.as_decimal()
                            } else {
                                q.bid_price.as_decimal()
                            };
                            let bps = params
                                .and_then(|p| {
                                    p.get(PARAMS_ORDER_SLIPPAGE_BPS)
                                        .and_then(|v| {
                                            v.as_u64().or_else(|| {
                                                v.as_object()?.get(cid.as_str())?.as_u64()
                                            })
                                        })
                                        .or_else(|| p.get("market_order_slippage_bps")?.as_u64())
                                        .and_then(|n| u32::try_from(n).ok())
                                })
                                .unwrap_or(DEFAULT_MARKET_ORDER_SLIPPAGE_BPS);
                            derive_market_order_limit_price(ref_px, is_buy, dec, bps)
                        })
                    })
                    .unwrap_or(Decimal::ZERO),
                OrderAny::StopMarket(o) => derive_market_order_limit_price(
                    o.trigger_price.as_decimal(),
                    is_buy,
                    dec,
                    DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
                ),
                OrderAny::MarketIfTouched(o) => derive_market_order_limit_price(
                    o.trigger_price.as_decimal(),
                    is_buy,
                    dec,
                    DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
                ),
                _ => order
                    .price()
                    .or_else(|| order.trigger_price())
                    .map_or(Decimal::ZERO, |p| p.as_decimal()),
            };
            OpeningPriceCheck {
                instrument_id: order.instrument_id(),
                side,
                quantity: order.quantity().as_decimal(),
                worst_exec_price,
                reduce_only: order.is_reduce_only(),
            }
        })
        .collect()
}

pub(super) fn check_batch_cross(
    prices: &mut HashMap<InstrumentId, (Decimal, Decimal)>,
    id: InstrumentId,
    side: OrderSide,
    price: Decimal,
) -> Result<(), CommandError> {
    let (bid, ask) = prices.entry(id).or_insert((Decimal::ZERO, Decimal::MAX));
    match side {
        OrderSide::Buy => *bid = (*bid).max(price),
        _ => *ask = (*ask).min(price),
    }
    if *bid >= *ask {
        return Err(rerr(
            "self_trade_prevented",
            format!("Batch self-cross on {id}"),
        ));
    }
    Ok(())
}
pub(super) fn check_stp_decimal(
    ledger: &ExposureView,
    inst: InstrumentId,
    side: OrderSide,
    price: Decimal,
) -> Result<(), CommandError> {
    let conflict = match side {
        OrderSide::Buy => ledger
            .reserve
            .best_resting_sell(inst)
            .filter(|&ask| price >= ask.as_decimal())
            .map(|ask| ("Buy", "ask", ask)),
        OrderSide::Sell => ledger
            .reserve
            .best_resting_buy(inst)
            .filter(|&bid| price <= bid.as_decimal())
            .map(|bid| ("Sell", "bid", bid)),
    };
    if let Some((s, opp, px)) = conflict {
        return Err(rerr(
            "self_trade_prevented",
            format!("{s} price {price} crosses resting {opp} {px} on {inst}"),
        ));
    }
    Ok(())
}
pub(super) fn check_market_exposure(
    cfg: &PersistedRiskConfig,
    ledger: &ExposureView,
    inst: InstrumentId,
    add: Decimal,
) -> Result<(), CommandError> {
    if let Some(l) = cfg.max_market_exposure
        && ledger.market_exposure(inst) + add > l
    {
        return Err(rerr(
            "risk_market_limit",
            format!(
                "Market exposure {} exceeds limit {l} on {inst}",
                ledger.market_exposure(inst) + add
            ),
        ));
    }
    Ok(())
}
pub(super) fn check_strategy_limits(
    cfg: &PersistedRiskConfig,
    ledger: &ExposureView,
    sid: StrategyId,
    add_cnt: usize,
    add_ntl: Option<Decimal>,
) -> Result<(), CommandError> {
    let Some(s) = cfg.per_strategy.get(sid.as_str()) else {
        return Ok(());
    };
    if let Some(m) = s.max_open_orders
        && ledger
            .reserve
            .strategy_open_orders
            .get(&sid)
            .copied()
            .unwrap_or(0)
            + add_cnt
            > m
    {
        return Err(rerr(
            "risk_limit_exceeded",
            format!("Strategy {sid} open orders exceed limit {m}"),
        ));
    }
    if let Some(ntl) = add_ntl
        && let Some(l) = s.max_market_exposure
        && ledger.strategy_exposure(sid) + ntl > l
    {
        return Err(rerr(
            "risk_limit_exceeded",
            format!(
                "Strategy {sid} exposure {} exceeds limit {l}",
                ledger.strategy_exposure(sid) + ntl
            ),
        ));
    }
    Ok(())
}
pub(super) fn check_single_notional(
    cfg: &PersistedRiskConfig,
    o: &ProposedRiskOrder,
    ntl: Decimal,
) -> Result<(), CommandError> {
    if let Some(l) = cfg.max_order_notional
        && ntl > l
    {
        return Err(rerr(
            "risk_order_limit",
            format!("Order notional {ntl} exceeds max_order_notional {l}"),
        ));
    }
    if let Some(sid) = o.strategy_id
        && let Some(l) = cfg
            .per_strategy
            .get(sid.as_str())
            .and_then(|s| s.max_order_notional)
        && ntl > l
    {
        return Err(rerr(
            "risk_limit_exceeded",
            format!("Strategy {sid} order notional {ntl} exceeds limit {l}"),
        ));
    }
    Ok(())
}

fn format_drawdown(dd: Decimal, limit: Decimal) -> String {
    // Keep at least three significant digits for sub-percent losses. A limit
    // on this decimal grid cannot exceed the displayed value after rounding.
    let magnitude = dd.mantissa().unsigned_abs().checked_ilog10().unwrap_or(0);
    let scale = (dd.scale() + 2)
        .saturating_sub(magnitude)
        .max(2)
        .max(limit.normalize().scale())
        .min(Decimal::MAX_SCALE);
    format!("{:.*}", scale as usize, dd.round_dp(scale))
}

pub fn check_drawdown_breach(
    cfg: &PersistedRiskConfig,
    ledger: &ExposureView,
) -> Option<(&'static str, String)> {
    let cur = ledger.current_equity?;
    if let (Some(m), Some(ds)) = (cfg.max_daily_loss, ledger.day_start_equity)
        && ds - cur >= m
    {
        return Some((
            "max_daily_loss",
            format!(
                "Daily loss {} breached max_daily_loss {m}; trading auto-halted",
                ds - cur
            ),
        ));
    }
    if let (Some(m), Some(peak)) = (cfg.max_drawdown_pct, ledger.peak_equity)
        && peak > Decimal::ZERO
    {
        let dd = (peak - cur) * Decimal::from(100) / peak;
        if dd >= m {
            return Some((
                "max_drawdown_pct",
                format!(
                    "Drawdown {}% breached max_drawdown_pct {m}%; trading auto-halted",
                    format_drawdown(dd, m)
                ),
            ));
        }
    }
    None
}
pub(super) fn check_opening_price_and_spread(
    cfg: &PersistedRiskConfig,
    freshness_budget: Option<Duration>,
    checks: &[OpeningPriceCheck],
    book: &OrderBookFreshness,
) -> Result<Option<Decimal>, CommandError> {
    if checks.iter().all(|c| c.reduce_only) {
        return Ok(None);
    }
    if !book.feed_connected || !book.sequence_recovered {
        return Err(rerr(
            "market_data_unavailable",
            "Market data feed is not connected or recovered for opening order",
        ));
    }
    let quote = book.quote.ok_or_else(|| {
        rerr(
            "quote_unavailable",
            "No live quote available for opening price protection",
        )
    })?;
    let (bid, ask) = (quote.bid_price.as_decimal(), quote.ask_price.as_decimal());
    if checks
        .iter()
        .any(|c| !c.reduce_only && c.instrument_id != quote.instrument_id)
        || quote.ts_event.as_u64() > book.now_ns
    {
        return Err(rerr(
            "quote_invalid",
            "Mismatched instrument or future quote",
        ));
    }
    if bid <= Decimal::ZERO || ask <= Decimal::ZERO || bid > ask {
        return Err(rerr(
            "quote_invalid",
            "Quote book is single-sided or crossed",
        ));
    }
    if let Some(b) = freshness_budget
        && quote_budget_remaining(&quote, book.now_ns, b).is_none()
    {
        return Err(rerr("quote_stale", "Cached quote exceeds freshness budget"));
    }
    let max_spread = cfg.max_spread_bps.unwrap_or(DEFAULT_MAX_SPREAD_BPS);
    let midpoint = (bid + ask) / Decimal::TWO;
    let scaled_spread = (ask - bid) * Decimal::from(BPS_DENOMINATOR);
    // The smallest valid limit is one basis point. Quotes inside that
    // spread need no division. Preserve decimal rounding at every other limit.
    if scaled_spread > midpoint || max_spread == 0 {
        let spread_bps = scaled_spread / midpoint;
        if spread_bps > Decimal::from(max_spread) {
            return Err(rerr(
                "spread_too_wide",
                format!("Quote spread {spread_bps:.1} bps exceeds max_spread_bps ({max_spread})"),
            ));
        }
    }
    let max_dev_bps = cfg
        .max_adverse_price_bps
        .unwrap_or(DEFAULT_MAX_ADVERSE_PRICE_BPS);
    for c in checks
        .iter()
        .filter(|c| !c.reduce_only && c.worst_exec_price > Decimal::ZERO)
    {
        let px = c.worst_exec_price;
        let adv = match c.side {
            OrderSide::Buy if px > ask => (px - ask) * Decimal::from(BPS_DENOMINATOR) / ask,
            OrderSide::Sell if px < bid => (bid - px) * Decimal::from(BPS_DENOMINATOR) / bid,
            _ => Decimal::ZERO,
        };
        if adv > Decimal::from(max_dev_bps) {
            return Err(rerr(
                "adverse_price_deviation",
                format!(
                    "Order price {px} deviates {adv:.1} bps adversely beyond max_adverse_price_bps ({max_dev_bps})"
                ),
            ));
        }
    }
    Ok(Some(midpoint))
}
