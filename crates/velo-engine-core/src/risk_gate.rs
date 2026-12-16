//! O(1) incremental risk admission gate: global & per-strategy limits, daily loss / peak drawdown
//! auto-halt, quote freshness / adverse price / spread guards, local STP, exposure, and rate limits.

use std::{
    cell::RefCell, collections::{BTreeMap, HashMap}, fmt, hash::Hash, rc::Rc,
    sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}}, time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use nautilus_common::cache::Cache;
use nautilus_core::Params;
use nautilus_model::{
    data::QuoteTick, enums::{OrderSide, PositionSide, TimeInForce, TradingState},
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny}, orders::{Order, OrderAny}, types::Price,
};
use nautilus_risk::engine::RiskEngine;
use rust_decimal::Decimal;
use velo_command::protocol::{
    CommandError, DEFAULT_MAX_ADVERSE_PRICE_BPS, DEFAULT_MAX_SPREAD_BPS, RiskStatus, StrategyRiskStatus,
};
use velo_storage::{AuditEvent, AuditLog, AuditRecord, PersistedRiskConfig, RiskConfigStore};

use crate::params::{
    DEFAULT_MARKET_ORDER_SLIPPAGE_BPS, PARAMS_ORDER_LIMIT_PRICE_CAP, PARAMS_ORDER_SLIPPAGE_BPS,
    derive_market_order_limit_price,
};

pub const DEFAULT_QUOTE_FRESHNESS_BUDGET: Duration = Duration::from_secs(10);
const BPS_DENOMINATOR: i64 = 10_000;
const SECS_PER_DAY: u64 = 86_400;

fn rerr(code: &str, msg: impl Into<String>) -> CommandError { CommandError::new(code, msg) }

pub trait OpeningGate: fmt::Debug + Send + Sync {
    fn close(&self);
    fn open(&self);
    fn account_snapshot_current(&self) -> bool { true }
}

#[derive(Clone, Debug)]
pub struct ProposedRiskOrder {
    pub client_order_id: ClientOrderId, pub instrument_id: InstrumentId, pub strategy_id: Option<StrategyId>,
    pub side: OrderSide, pub price: Price, pub quantity: Decimal,
    pub reduce_only: bool, pub notional: Option<Decimal>, pub is_resting_limit: bool,
}

#[derive(Clone, Debug)]
pub struct OpenOrderSnapshot {
    pub client_order_id: ClientOrderId, pub instrument_id: InstrumentId, pub strategy_id: Option<StrategyId>,
    pub side: OrderSide, pub price: Price, pub remaining_qty: Decimal,
    pub reduce_only: bool, pub is_resting_limit: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpeningPriceCheck {
    pub instrument_id: InstrumentId, pub side: OrderSide, pub quantity: Decimal,
    pub worst_exec_price: Decimal, pub reduce_only: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct OrderBookFreshness {
    pub quote: Option<QuoteTick>, pub now_ns: u64, pub feed_connected: bool, pub sequence_recovered: bool,
}

impl OrderBookFreshness {
    #[must_use] pub const fn healthy(quote: Option<QuoteTick>, now_ns: u64) -> Self {
        Self { quote, now_ns, feed_connected: true, sequence_recovered: true }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RiskLimitUpdate {
    pub max_order_notional: Option<Decimal>, pub max_market_exposure: Option<Decimal>,
    pub max_account_exposure: Option<Decimal>, pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>, pub max_daily_loss: Option<Decimal>,
    pub max_drawdown_pct: Option<Decimal>, pub max_open_orders: Option<usize>,
    pub max_order_submit_rate: Option<String>, pub max_cancel_rate: Option<String>,
    pub strategy: Option<String>,
}

impl RiskLimitUpdate {
    #[must_use] pub fn is_empty(&self) -> bool {
        self.max_order_notional.is_none() && self.max_market_exposure.is_none()
            && self.max_account_exposure.is_none() && self.max_adverse_price_bps.is_none()
            && self.max_spread_bps.is_none() && self.max_daily_loss.is_none()
            && self.max_drawdown_pct.is_none() && self.max_open_orders.is_none()
            && self.max_order_submit_rate.is_none() && self.max_cancel_rate.is_none()
    }
}

#[must_use]
pub fn extract_opening_price_checks(
    orders: &[OrderAny], params: Option<&Params>, instrument: &InstrumentAny, quote: Option<QuoteTick>,
) -> Vec<OpeningPriceCheck> {
    let dec = instrument.price_precision();
    orders.iter().map(|order| {
        let side = order.order_side();
        let is_buy = matches!(side, OrderSide::Buy);
        let cid_str = order.client_order_id().to_string();
        let worst_exec_price = match order {
            OrderAny::Limit(o) => o.price.as_decimal(),
            OrderAny::StopLimit(o) => o.price.as_decimal(),
            OrderAny::LimitIfTouched(o) => o.price.as_decimal(),
            OrderAny::Market(_) => {
                let explicit = params.and_then(|p| p.get(PARAMS_ORDER_LIMIT_PRICE_CAP)).and_then(|v| {
                    v.as_str().or_else(|| v.as_object()?.get(&cid_str)?.as_str())
                        .and_then(|s| Decimal::from_str_exact(s).ok())
                });
                if let Some(cap) = explicit {
                    cap
                } else if let Some(q) = quote {
                    let ref_px = if is_buy { q.ask_price.as_decimal() } else { q.bid_price.as_decimal() };
                    let bps = params.and_then(|p| p.get(PARAMS_ORDER_SLIPPAGE_BPS)).and_then(|v| {
                        v.as_u64().or_else(|| v.as_object()?.get(&cid_str)?.as_u64()).and_then(|n| u32::try_from(n).ok())
                    }).unwrap_or(DEFAULT_MARKET_ORDER_SLIPPAGE_BPS);
                    derive_market_order_limit_price(ref_px, is_buy, dec, bps)
                } else { Decimal::ZERO }
            }
            OrderAny::StopMarket(o) => derive_market_order_limit_price(o.trigger_price.as_decimal(), is_buy, dec, DEFAULT_MARKET_ORDER_SLIPPAGE_BPS),
            OrderAny::MarketIfTouched(o) => derive_market_order_limit_price(o.trigger_price.as_decimal(), is_buy, dec, DEFAULT_MARKET_ORDER_SLIPPAGE_BPS),
            _ => order.price().or_else(|| order.trigger_price()).map_or(Decimal::ZERO, |p| p.as_decimal()),
        };
        OpeningPriceCheck {
            instrument_id: order.instrument_id(), side, quantity: order.quantity().as_decimal(),
            worst_exec_price, reduce_only: order.is_reduce_only(),
        }
    }).collect()
}

#[derive(Clone, Debug)]
struct OpenOrderEntry {
    instrument_id: InstrumentId, strategy_id: Option<StrategyId>, side: OrderSide, price: Price,
    remaining_qty: Decimal, notional: Decimal, reduce_only: bool, is_resting_limit: bool,
}

/// O(1) incremental exposure, resting-book, and drawdown ledger.
#[derive(Clone, Debug, Default)]
pub struct ExposureLedger {
    net_position_qty: HashMap<InstrumentId, Decimal>, position_mark_px: HashMap<InstrumentId, Decimal>,
    position_notional: HashMap<InstrumentId, Decimal>, total_position_notional: Decimal,
    open_order_notional: HashMap<ClientOrderId, OpenOrderEntry>, market_open_notional: HashMap<InstrumentId, Decimal>,
    strategy_open_notional: HashMap<StrategyId, Decimal>, strategy_open_orders: HashMap<StrategyId, usize>,
    total_open_notional: Decimal, open_orders_count: usize,
    resting_bids: HashMap<InstrumentId, BTreeMap<Price, usize>>, resting_asks: HashMap<InstrumentId, BTreeMap<Price, usize>>,
    day_start_equity: Option<Decimal>, day_utc_index: Option<u64>, peak_equity: Option<Decimal>, current_equity: Option<Decimal>,
}

fn sub_decimal<K: Eq + Hash>(map: &mut HashMap<K, Decimal>, key: &K, delta: Decimal) {
    if let Some(v) = map.get_mut(key) {
        *v = (*v - delta).max(Decimal::ZERO);
        if v.is_zero() { map.remove(key); }
    }
}

impl ExposureLedger {
    fn insert_open_order(&mut self, cid: ClientOrderId, entry: OpenOrderEntry) {
        self.remove_open_order(&cid);
        if !entry.reduce_only && entry.notional > Decimal::ZERO {
            *self.market_open_notional.entry(entry.instrument_id).or_insert(Decimal::ZERO) += entry.notional;
            self.total_open_notional += entry.notional;
            if let Some(sid) = entry.strategy_id {
                *self.strategy_open_notional.entry(sid).or_insert(Decimal::ZERO) += entry.notional;
            }
        }
        self.open_orders_count += 1;
        if let Some(sid) = entry.strategy_id { *self.strategy_open_orders.entry(sid).or_insert(0) += 1; }
        if entry.is_resting_limit && entry.price.raw() > 0 {
            let book = match entry.side { OrderSide::Buy => &mut self.resting_bids, _ => &mut self.resting_asks };
            *book.entry(entry.instrument_id).or_default().entry(entry.price).or_insert(0) += 1;
        }
        self.open_order_notional.insert(cid, entry);
    }

    fn remove_open_order(&mut self, cid: &ClientOrderId) -> Option<OpenOrderEntry> {
        let entry = self.open_order_notional.remove(cid)?;
        if !entry.reduce_only && entry.notional > Decimal::ZERO {
            sub_decimal(&mut self.market_open_notional, &entry.instrument_id, entry.notional);
            self.total_open_notional = (self.total_open_notional - entry.notional).max(Decimal::ZERO);
            if let Some(sid) = entry.strategy_id { sub_decimal(&mut self.strategy_open_notional, &sid, entry.notional); }
        }
        self.open_orders_count = self.open_orders_count.saturating_sub(1);
        if let Some(sid) = entry.strategy_id && let Some(cnt) = self.strategy_open_orders.get_mut(&sid) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 { self.strategy_open_orders.remove(&sid); }
        }
        if entry.is_resting_limit && entry.price.raw() > 0 {
            let book = match entry.side { OrderSide::Buy => &mut self.resting_bids, _ => &mut self.resting_asks };
            if let Some(levels) = book.get_mut(&entry.instrument_id) {
                if let Some(cnt) = levels.get_mut(&entry.price) {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 { levels.remove(&entry.price); }
                }
                if levels.is_empty() { book.remove(&entry.instrument_id); }
            }
        }
        Some(entry)
    }

    fn update_position_qty(&mut self, id: InstrumentId, new_signed_qty: Decimal, ref_px: Decimal) {
        let prev = self.position_notional.remove(&id).unwrap_or(Decimal::ZERO);
        self.total_position_notional = (self.total_position_notional - prev).max(Decimal::ZERO);
        if new_signed_qty.is_zero() { self.net_position_qty.remove(&id); return; }
        self.net_position_qty.insert(id, new_signed_qty);
        let px = if ref_px > Decimal::ZERO {
            self.position_mark_px.insert(id, ref_px);
            ref_px
        } else {
            self.position_mark_px.get(&id).copied().unwrap_or(Decimal::ZERO)
        };
        let ntl = new_signed_qty.abs() * px;
        if ntl > Decimal::ZERO {
            self.position_notional.insert(id, ntl);
            self.total_position_notional += ntl;
        }
    }

    fn best_resting_buy(&self, id: InstrumentId) -> Option<Price> { self.resting_bids.get(&id)?.keys().next_back().copied() }
    fn best_resting_sell(&self, id: InstrumentId) -> Option<Price> { self.resting_asks.get(&id)?.keys().next().copied() }
    fn market_exposure(&self, id: InstrumentId) -> Decimal {
        self.position_notional.get(&id).copied().unwrap_or(Decimal::ZERO)
            + self.market_open_notional.get(&id).copied().unwrap_or(Decimal::ZERO)
    }
    fn account_exposure(&self) -> Decimal { self.total_position_notional + self.total_open_notional }
    fn clear_orders_and_positions(&mut self) {
        *self = Self {
            position_mark_px: std::mem::take(&mut self.position_mark_px), day_start_equity: self.day_start_equity,
            day_utc_index: self.day_utc_index, peak_equity: self.peak_equity, current_equity: self.current_equity,
            ..Self::default()
        };
    }
}

#[derive(Clone, Debug)]
struct TokenBucketLimiter { capacity: f64, refill_per_sec: f64, tokens: f64, last_refill: Instant }

impl TokenBucketLimiter {
    fn parse(spec: &str) -> Result<Self, String> {
        let (limit_str, window_str) = spec.trim().split_once('/')
            .ok_or_else(|| format!("invalid rate limit '{spec}': expected '<count>/HH:MM:SS'"))?;
        let count: u64 = limit_str.trim().parse().map_err(|_| format!("invalid rate limit count in '{spec}'"))?;
        if count == 0 { return Err(format!("invalid rate limit '{spec}': count must be > 0")); }
        let [h, m, s]: [u64; 3] = window_str.trim().split(':').map(str::parse::<u64>).collect::<Result<Vec<_>, _>>()
            .map_err(|_| format!("invalid rate limit window in '{spec}': expected HH:MM:SS"))?
            .try_into().map_err(|_| format!("invalid rate limit window in '{spec}': expected HH:MM:SS"))?;
        let secs = h.saturating_mul(3600).saturating_add(m.saturating_mul(60)).saturating_add(s);
        if secs == 0 { return Err(format!("invalid rate limit window in '{spec}': duration must be > 0")); }
        let cap = count as f64;
        Ok(Self { capacity: cap, refill_per_sec: cap / (secs as f64), tokens: cap, last_refill: Instant::now() })
    }

    fn try_consume(&mut self, cost: usize) -> bool {
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
            self.last_refill = now;
        }
        let needed = cost.max(1) as f64;
        if self.tokens + 1e-9 >= needed { self.tokens = (self.tokens - needed).max(0.0); true } else { false }
    }
}

type RateLimiters = (Option<TokenBucketLimiter>, Option<TokenBucketLimiter>);
fn parse_rate_limiters(cfg: &PersistedRiskConfig) -> Result<RateLimiters, String> {
    Ok((
        cfg.max_order_submit_rate.as_deref().map(TokenBucketLimiter::parse).transpose()?,
        cfg.max_cancel_rate.as_deref().map(TokenBucketLimiter::parse).transpose()?,
    ))
}

struct GateInner {
    config: PersistedRiskConfig, ledger: ExposureLedger,
    submit_limiter: Option<TokenBucketLimiter>, cancel_limiter: Option<TokenBucketLimiter>,
    opening_gates: Vec<Arc<dyn OpeningGate>>, price_freshness_budget: Option<Duration>, reconcile_blocking: bool,
}

impl GateInner {
    fn from_config(config: PersistedRiskConfig) -> Result<Self, String> {
        config.validate()?;
        let (submit_limiter, cancel_limiter) = parse_rate_limiters(&config)?;
        Ok(Self {
            config, ledger: ExposureLedger::default(), submit_limiter, cancel_limiter,
            opening_gates: Vec::new(), price_freshness_budget: Some(DEFAULT_QUOTE_FRESHNESS_BUDGET), reconcile_blocking: false,
        })
    }
    fn close_opening_gates(&self) { for g in &self.opening_gates { g.close(); } }
    fn sync_gates(&self) {
        if self.config.paused || self.reconcile_blocking { self.close_opening_gates(); }
        else { for g in &self.opening_gates { g.open(); } }
    }
}

/// Thread-safe, strictly O(1) incremental risk admission gate shared across Live, Paper, Replay, and Backtest.
#[derive(Clone)]
pub struct RiskAdmissionGate {
    inner: Arc<Mutex<GateInner>>,
    persist_lock: Arc<Mutex<()>>,
    global_event_sync: Arc<AtomicBool>,
    store: Option<Arc<RiskConfigStore>>,
    audit: Option<Arc<AuditLog>>,
}

impl fmt::Debug for RiskAdmissionGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RiskAdmissionGate")
            .field("has_store", &self.store.is_some()).field("has_audit", &self.audit.is_some()).finish()
    }
}

impl RiskAdmissionGate {
    #[must_use] pub fn in_memory() -> Self {
        Self::in_memory_with_config(PersistedRiskConfig::default()).expect("default risk config must be valid")
    }
    pub fn in_memory_with_config(config: PersistedRiskConfig) -> Result<Self, String> {
        Ok(Self { inner: Arc::new(Mutex::new(GateInner::from_config(config)?)), persist_lock: Arc::new(Mutex::new(())), global_event_sync: Arc::new(AtomicBool::new(false)), store: None, audit: None })
    }
    pub fn with_store(store: Arc<RiskConfigStore>, audit: Option<Arc<AuditLog>>) -> anyhow::Result<Self> {
        let inner = GateInner::from_config(store.load()?).map_err(anyhow::Error::msg)?;
        Ok(Self { inner: Arc::new(Mutex::new(inner)), persist_lock: Arc::new(Mutex::new(())), global_event_sync: Arc::new(AtomicBool::new(false)), store: Some(store), audit })
    }
    #[must_use] pub fn with_audit_log(mut self, audit: Arc<AuditLog>) -> Self { self.audit = Some(audit); self }
    pub fn set_global_event_sync(&self, enabled: bool) { self.global_event_sync.store(enabled, Ordering::Release); }
    #[must_use] pub fn has_global_event_sync(&self) -> bool { self.global_event_sync.load(Ordering::Acquire) }

    fn mutate_config(
        &self, risk_engine: Option<&Rc<RefCell<RiskEngine>>>, refresh_limiters: bool, sync_gates: bool,
        f: impl FnOnce(&mut PersistedRiskConfig) -> Result<(), CommandError>,
    ) -> Result<RiskStatus, CommandError> {
        let _persist_guard = self.persist_lock.lock().unwrap();
        let (mut candidate, limiters) = {
            let inner = self.inner.lock().unwrap();
            let mut candidate = inner.config.clone();
            f(&mut candidate)?;
            let limiters = if refresh_limiters {
                candidate.validate().map_err(|m| rerr("invalid_argument", m))?;
                Some(parse_rate_limiters(&candidate).map_err(|m| rerr("invalid_argument", m))?)
            } else { None };
            (candidate, limiters)
        };
        if let Some(store) = &self.store {
            store.save(&candidate).map_err(|e| rerr("risk_persist_failed", e.to_string()))?;
        }
        let status = {
            let mut inner = self.inner.lock().unwrap();
            if !sync_gates { candidate.paused = inner.config.paused; }
            inner.config = candidate;
            if let Some((sub, can)) = limiters { inner.submit_limiter = sub; inner.cancel_limiter = can; }
            if sync_gates { inner.sync_gates(); }
            build_status(&inner)
        };
        if let Some(re) = risk_engine { self.sync_to_risk_engine(re); }
        Ok(status)
    }

    pub fn register_opening_gate(&self, gate: Arc<dyn OpeningGate>) {
        let mut inner = self.inner.lock().unwrap();
        if inner.config.paused || inner.reconcile_blocking { gate.close(); } else { gate.open(); }
        inner.opening_gates.push(gate);
    }
    pub fn set_reconcile_blocking(&self, blocking: bool) {
        let mut inner = self.inner.lock().unwrap();
        inner.reconcile_blocking = blocking;
        inner.sync_gates();
    }
    #[must_use] pub fn reconcile_blocking(&self) -> bool { self.inner.lock().unwrap().reconcile_blocking }
    pub fn set_price_freshness_budget(&self, budget: Option<Duration>) { self.inner.lock().unwrap().price_freshness_budget = budget; }
    #[must_use] pub fn price_freshness_budget(&self) -> Option<Duration> { self.inner.lock().unwrap().price_freshness_budget }
    #[must_use] pub fn config(&self) -> PersistedRiskConfig { self.inner.lock().unwrap().config.clone() }
    #[must_use] pub fn is_paused(&self) -> bool { self.inner.lock().unwrap().config.paused }
    #[must_use] pub fn status(&self) -> RiskStatus { build_status(&self.inner.lock().unwrap()) }

    pub fn sync_to_risk_engine(&self, risk_engine: &Rc<RefCell<RiskEngine>>) {
        let state = if self.is_paused() { TradingState::Reducing } else { TradingState::Active };
        risk_engine.borrow_mut().set_trading_state(state);
    }
    pub fn set_paused_in_memory(&self, paused: bool, risk_engine: Option<&Rc<RefCell<RiskEngine>>>) {
        { let mut i = self.inner.lock().unwrap(); i.config.paused = paused; i.sync_gates(); }
        if let Some(re) = risk_engine { self.sync_to_risk_engine(re); }
    }
    pub fn set_paused(&self, paused: bool, risk_engine: Option<&Rc<RefCell<RiskEngine>>>) -> Result<RiskStatus, CommandError> {
        self.mutate_config(risk_engine, false, true, |c| { c.paused = paused; Ok(()) })
    }
    pub fn set_strategy_paused(&self, strategy_id: &str, paused: bool) -> Result<RiskStatus, CommandError> {
        self.mutate_config(None, false, false, |c| {
            c.per_strategy.entry(strategy_id.to_owned()).or_default().paused = paused;
            Ok(())
        })
    }
    pub fn configure(&self, u: RiskLimitUpdate, risk_engine: Option<&Rc<RefCell<RiskEngine>>>) -> Result<RiskStatus, CommandError> {
        if u.is_empty() { return Err(rerr("invalid_argument", "Specify at least one risk limit to set")); }
        self.mutate_config(risk_engine, true, false, |c| {
            if let Some(sid) = u.strategy {
                let e = c.per_strategy.entry(sid).or_default();
                e.max_order_notional = u.max_order_notional.or(e.max_order_notional);
                e.max_market_exposure = u.max_market_exposure.or(e.max_market_exposure);
                e.max_open_orders = u.max_open_orders.or(e.max_open_orders);
            } else {
                c.max_order_notional = u.max_order_notional.or(c.max_order_notional);
                c.max_market_exposure = u.max_market_exposure.or(c.max_market_exposure);
                c.max_account_exposure = u.max_account_exposure.or(c.max_account_exposure);
                c.max_adverse_price_bps = u.max_adverse_price_bps.or(c.max_adverse_price_bps);
                c.max_spread_bps = u.max_spread_bps.or(c.max_spread_bps);
                c.max_daily_loss = u.max_daily_loss.or(c.max_daily_loss);
                c.max_drawdown_pct = u.max_drawdown_pct.or(c.max_drawdown_pct);
                c.max_open_orders = u.max_open_orders.or(c.max_open_orders);
                if u.max_order_submit_rate.is_some() { c.max_order_submit_rate = u.max_order_submit_rate; }
                if u.max_cancel_rate.is_some() { c.max_cancel_rate = u.max_cancel_rate; }
            }
            Ok(())
        })
    }
    pub fn clear_limits(&self, risk_engine: Option<&Rc<RefCell<RiskEngine>>>) -> Result<RiskStatus, CommandError> {
        self.mutate_config(risk_engine, true, false, |c| {
            *c = PersistedRiskConfig { paused: c.paused, ..PersistedRiskConfig::default() };
            Ok(())
        })
    }
    pub fn clear_strategy_limits(&self, strategy_id: &str) -> Result<RiskStatus, CommandError> {
        self.mutate_config(None, false, false, |c| { c.per_strategy.remove(strategy_id); Ok(()) })
    }

    pub fn admit(&self, proposed: &[ProposedRiskOrder]) -> Result<(), CommandError> {
        self.admit_with_price_guard(proposed, &[], None, proposed.len().max(1))
    }

    /// Full 8-step O(1) admission check and atomic ledger reservation.
    pub fn admit_with_price_guard(
        &self, proposed: &[ProposedRiskOrder], price_checks: &[OpeningPriceCheck],
        book: Option<&OrderBookFreshness>, leg_count: usize,
    ) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        if proposed.iter().any(|p| !p.reduce_only) {
            if inner.config.paused { return Err(rerr("trading_halted", "Trading is halted; only reduce_only orders and cancellations are permitted")); }
            if inner.reconcile_blocking { return Err(rerr("recovery_in_progress", "Account reconciliation is in progress; opening orders are temporarily blocked")); }
            for o in proposed.iter().filter(|p| !p.reduce_only) {
                if let Some(sid) = o.strategy_id && inner.config.per_strategy.get(sid.as_str()).is_some_and(|s| s.paused) {
                    return Err(rerr("strategy_halted", format!("Strategy {sid} is halted by risk policy")));
                }
            }
            if let Some((rule, detail)) = check_drawdown_breach(&inner.config, &inner.ledger) {
                inner.config.paused = true;
                inner.close_opening_gates();
                if let Some(audit) = &self.audit {
                    let strategy_id = proposed.first().and_then(|p| p.strategy_id.map(|s| s.to_string()));
                    audit.record(AuditRecord::now(AuditEvent::RiskBreach { rule: rule.to_owned(), detail: detail.clone(), strategy_id }));
                }
                return Err(rerr("risk_breach_halted", detail));
            }
            if let Some(f) = book { check_opening_price_and_spread(&inner.config, inner.price_freshness_budget, price_checks, f)?; }
        }
        for (idx, order) in proposed.iter().enumerate() {
            if order.reduce_only || order.price.raw() <= 0 { continue; }
            check_stp_ledger(&inner.ledger, order.instrument_id, order.side, order.price)?;
            for prev in &proposed[..idx] {
                if prev.reduce_only || !prev.is_resting_limit || prev.instrument_id != order.instrument_id || prev.price.raw() <= 0 { continue; }
                let crosses = (order.side == OrderSide::Buy && prev.side == OrderSide::Sell && order.price >= prev.price)
                    || (order.side == OrderSide::Sell && prev.side == OrderSide::Buy && order.price <= prev.price);
                if crosses { return Err(rerr("self_trade_prevented", format!("Batch legs self-cross on {}", order.instrument_id))); }
            }
        }
        let opening_count = proposed.iter().filter(|o| !o.reduce_only).count();
        if opening_count > 0 && let Some(max_open) = inner.config.max_open_orders && inner.ledger.open_orders_count + opening_count > max_open {
            return Err(rerr("risk_limit_exceeded", format!("Open orders ({} + {opening_count}) exceed max_open_orders ({max_open})", inner.ledger.open_orders_count)));
        }
        let mut added_account_notional = Decimal::ZERO;
        if proposed.len() == 1 {
            let o = &proposed[0];
            if !o.reduce_only {
                let ntl = effective_notional(o);
                check_single_notional(&inner.config, o, ntl)?;
                added_account_notional = ntl;
                check_market_exposure(&inner.config, &inner.ledger, o.instrument_id, ntl)?;
                if let Some(sid) = o.strategy_id { check_strategy_limits(&inner.config, &inner.ledger, sid, 1, Some(ntl))?; }
            }
        } else {
            let (mut per_market, mut per_strat) = (HashMap::<InstrumentId, Decimal>::new(), HashMap::<StrategyId, (usize, Decimal)>::new());
            for o in proposed {
                if o.reduce_only { continue; }
                let ntl = effective_notional(o);
                check_single_notional(&inner.config, o, ntl)?;
                *per_market.entry(o.instrument_id).or_insert(Decimal::ZERO) += ntl;
                added_account_notional += ntl;
                if let Some(sid) = o.strategy_id {
                    let e = per_strat.entry(sid).or_insert((0, Decimal::ZERO));
                    e.0 += 1;
                    e.1 += ntl;
                }
            }
            for (inst, add) in per_market { check_market_exposure(&inner.config, &inner.ledger, inst, add)?; }
            for (sid, (cnt, ntl)) in per_strat { check_strategy_limits(&inner.config, &inner.ledger, sid, cnt, Some(ntl))?; }
        }
        if added_account_notional > Decimal::ZERO && let Some(limit) = inner.config.max_account_exposure {
            let p = inner.ledger.account_exposure() + added_account_notional;
            if p > limit { return Err(rerr("risk_limit_exceeded", format!("Account exposure {p} exceeds limit {limit}"))); }
        }
        if opening_count > 0 && let Some(lim) = inner.submit_limiter.as_mut() && !lim.try_consume(leg_count.max(1)) {
            return Err(rerr("order_denied", "Order submit rate limit exceeded"));
        }
        for o in proposed {
            inner.ledger.insert_open_order(o.client_order_id, OpenOrderEntry {
                instrument_id: o.instrument_id, strategy_id: o.strategy_id, side: o.side, price: o.price,
                remaining_qty: o.quantity, notional: effective_notional(o),
                reduce_only: o.reduce_only, is_resting_limit: o.is_resting_limit,
            });
        }
        Ok(())
    }

    pub fn admit_cancel(&self, count: usize) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(lim) = inner.cancel_limiter.as_mut() && !lim.try_consume(count.max(1)) {
            return Err(rerr("cancel_rate_limited", "Cancel rate limit exceeded"));
        }
        Ok(())
    }

    pub fn admit_amend(
        &self, client_order_id: &ClientOrderId, new_price: Option<Price>,
        new_remaining_qty: Option<Decimal>, book: Option<&OrderBookFreshness>,
    ) -> Result<(), CommandError> {
        let inner = self.inner.lock().unwrap();
        let Some(ex) = inner.ledger.open_order_notional.get(client_order_id) else { return Ok(()) };
        if ex.reduce_only { return Ok(()); }
        let target_px = new_price.unwrap_or(ex.price);
        let target_qty = new_remaining_qty.unwrap_or(ex.remaining_qty);
        let target_ntl = target_qty * target_px.as_decimal();
        let delta_ntl = (target_ntl - ex.notional).max(Decimal::ZERO);

        if inner.config.paused && delta_ntl > Decimal::ZERO {
            return Err(rerr("trading_halted", "Trading is halted; notional-increasing amends are blocked"));
        }
        if let Some(freshness) = book {
            let check = OpeningPriceCheck {
                instrument_id: ex.instrument_id, side: ex.side, quantity: target_qty,
                worst_exec_price: target_px.as_decimal(), reduce_only: false,
            };
            check_opening_price_and_spread(&inner.config, inner.price_freshness_budget, &[check], freshness)?;
        }
        if target_px.raw() > 0 { check_stp_ledger(&inner.ledger, ex.instrument_id, ex.side, target_px)?; }
        if let Some(limit) = inner.config.max_order_notional && target_ntl > limit {
            return Err(rerr("risk_limit_exceeded", format!("Amended order notional {target_ntl} exceeds limit {limit}")));
        }
        if delta_ntl > Decimal::ZERO {
            if let Some(l) = inner.config.max_market_exposure && inner.ledger.market_exposure(ex.instrument_id) + delta_ntl > l {
                return Err(rerr("risk_limit_exceeded", format!("Amended market exposure {} exceeds limit {l}", inner.ledger.market_exposure(ex.instrument_id) + delta_ntl)));
            }
            if let Some(l) = inner.config.max_account_exposure && inner.ledger.account_exposure() + delta_ntl > l {
                return Err(rerr("risk_limit_exceeded", format!("Amended account exposure {} exceeds limit {l}", inner.ledger.account_exposure() + delta_ntl)));
            }
        }
        Ok(())
    }

    pub fn on_order_filled(
        &self, client_order_id: &ClientOrderId, instrument_id: InstrumentId,
        side: OrderSide, fill_qty: Decimal, fill_px: Decimal, order_closed: bool,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let signed = match side { OrderSide::Buy => fill_qty.abs(), OrderSide::Sell => -fill_qty.abs() };
        if !signed.is_zero() {
            let prev = inner.ledger.net_position_qty.get(&instrument_id).copied().unwrap_or(Decimal::ZERO);
            inner.ledger.update_position_qty(instrument_id, prev + signed, fill_px);
        }
        if order_closed {
            inner.ledger.remove_open_order(client_order_id);
        } else if let Some(mut entry) = inner.ledger.remove_open_order(client_order_id) {
            entry.remaining_qty = (entry.remaining_qty - fill_qty.abs()).max(Decimal::ZERO);
            if entry.remaining_qty > Decimal::ZERO {
                entry.notional = entry.remaining_qty * entry.price.as_decimal();
                inner.ledger.insert_open_order(*client_order_id, entry);
            }
        }
    }

    pub fn on_order_canceled(&self, cid: &ClientOrderId) { self.release(cid); }
    pub fn on_order_rejected(&self, cid: &ClientOrderId) { self.release(cid); }
    pub fn on_order_denied(&self, cid: &ClientOrderId) { self.release(cid); }
    pub fn on_order_expired(&self, cid: &ClientOrderId) { self.release(cid); }
    pub fn release(&self, cid: &ClientOrderId) { self.inner.lock().unwrap().ledger.remove_open_order(cid); }

    pub fn on_order_updated(&self, cid: &ClientOrderId, new_price: Option<Price>, new_remaining_qty: Option<Decimal>) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(mut entry) = inner.ledger.remove_open_order(cid) {
            if let Some(px) = new_price { entry.price = px; }
            if let Some(qty) = new_remaining_qty { entry.remaining_qty = qty.max(Decimal::ZERO); }
            entry.notional = entry.remaining_qty * entry.price.as_decimal();
            inner.ledger.insert_open_order(*cid, entry);
        }
    }

    pub fn on_equity_update(&self, equity: Decimal) {
        let mut inner = self.inner.lock().unwrap();
        let today = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs() / SECS_PER_DAY);
        if inner.ledger.day_utc_index != Some(today) || inner.ledger.day_start_equity.is_none() {
            inner.ledger.day_utc_index = Some(today);
            inner.ledger.day_start_equity = Some(equity);
        }
        inner.ledger.current_equity = Some(equity);
        inner.ledger.peak_equity = Some(inner.ledger.peak_equity.map_or(equity, |prev| prev.max(equity)));
    }

    pub fn sync_from_snapshot(&self, positions: &[(InstrumentId, Decimal, Decimal)], open_orders: &[OpenOrderSnapshot]) {
        let mut inner = self.inner.lock().unwrap();
        inner.ledger.clear_orders_and_positions();
        for &(id, qty, px) in positions { inner.ledger.update_position_qty(id, qty, px); }
        for o in open_orders {
            let remaining_qty = o.remaining_qty.abs();
            inner.ledger.insert_open_order(o.client_order_id, OpenOrderEntry {
                instrument_id: o.instrument_id, strategy_id: o.strategy_id, side: o.side, price: o.price,
                remaining_qty, notional: remaining_qty * o.price.as_decimal(),
                reduce_only: o.reduce_only, is_resting_limit: o.is_resting_limit,
            });
        }
    }

    pub fn sync_from_cache(&self, cache: &Cache) {
        let positions: Vec<_> = cache.positions_open(None, None, None, None, None).into_iter().filter_map(|p| {
            let signed = match p.side {
                PositionSide::Long => p.quantity.as_decimal().abs(),
                PositionSide::Short => -p.quantity.as_decimal().abs(),
                _ => return None,
            };
            if signed.is_zero() { return None; }
            let px = cache.quote(&p.instrument_id)
                .map_or(p.avg_px_open, |q| (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO);
            Some((p.instrument_id, signed, px))
        }).collect();
        let open_orders: Vec<_> = cache.orders_open(None, None, None, None, None).into_iter().filter_map(|o| {
            let remaining_qty = o.leaves_qty().as_decimal().abs();
            if remaining_qty.is_zero() { return None; }
            let price = o.price().or_else(|| o.trigger_price()).unwrap_or_else(|| Price::from("0"));
            let is_resting_limit = o.price().is_some() && !matches!(o.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok);
            Some(OpenOrderSnapshot {
                client_order_id: o.client_order_id(), instrument_id: o.instrument_id(),
                strategy_id: Some(o.strategy_id()), side: o.order_side(), price, remaining_qty,
                reduce_only: o.is_reduce_only(), is_resting_limit,
            })
        }).collect();
        self.sync_from_snapshot(&positions, &open_orders);
    }
}

fn effective_notional(o: &ProposedRiskOrder) -> Decimal {
    o.notional.unwrap_or_else(|| o.quantity.abs() * o.price.as_decimal())
}
fn check_stp_ledger(ledger: &ExposureLedger, inst: InstrumentId, side: OrderSide, price: Price) -> Result<(), CommandError> {
    let conflict = match side {
        OrderSide::Buy => ledger.best_resting_sell(inst).filter(|&ask| price >= ask).map(|ask| ("Buy", "ask", ask)),
        OrderSide::Sell => ledger.best_resting_buy(inst).filter(|&bid| price <= bid).map(|bid| ("Sell", "bid", bid)),
    };
    if let Some((s, opp, px)) = conflict {
        return Err(rerr("self_trade_prevented", format!("{s} price {price} crosses resting {opp} {px} on {inst}")));
    }
    Ok(())
}
fn check_market_exposure(cfg: &PersistedRiskConfig, ledger: &ExposureLedger, inst: InstrumentId, add: Decimal) -> Result<(), CommandError> {
    if let Some(limit) = cfg.max_market_exposure && ledger.market_exposure(inst) + add > limit {
        return Err(rerr("risk_market_limit", format!("Market exposure {} exceeds limit {limit} on {inst}", ledger.market_exposure(inst) + add)));
    }
    Ok(())
}
fn check_strategy_limits(
    cfg: &PersistedRiskConfig, ledger: &ExposureLedger, sid: StrategyId, add_cnt: usize, add_ntl: Option<Decimal>,
) -> Result<(), CommandError> {
    let Some(s) = cfg.per_strategy.get(sid.as_str()) else { return Ok(()) };
    if let Some(max_open) = s.max_open_orders && ledger.strategy_open_orders.get(&sid).copied().unwrap_or(0) + add_cnt > max_open {
        return Err(rerr("risk_limit_exceeded", format!("Strategy {sid} open orders exceed limit {max_open}")));
    }
    if let Some(ntl) = add_ntl && let Some(limit) = s.max_market_exposure {
        let p = ledger.strategy_open_notional.get(&sid).copied().unwrap_or(Decimal::ZERO) + ntl;
        if p > limit { return Err(rerr("risk_limit_exceeded", format!("Strategy {sid} exposure {p} exceeds limit {limit}"))); }
    }
    Ok(())
}
fn check_single_notional(cfg: &PersistedRiskConfig, o: &ProposedRiskOrder, ntl: Decimal) -> Result<(), CommandError> {
    if let Some(limit) = cfg.max_order_notional && ntl > limit {
        return Err(rerr("risk_order_limit", format!("Order notional {ntl} exceeds max_order_notional {limit}")));
    }
    if let Some(sid) = o.strategy_id && let Some(limit) = cfg.per_strategy.get(sid.as_str()).and_then(|s| s.max_order_notional) && ntl > limit {
        return Err(rerr("risk_limit_exceeded", format!("Strategy {sid} order notional {ntl} exceeds limit {limit}")));
    }
    Ok(())
}
fn check_drawdown_breach(cfg: &PersistedRiskConfig, ledger: &ExposureLedger) -> Option<(&'static str, String)> {
    let cur = ledger.current_equity?;
    if let (Some(max_loss), Some(day_start)) = (cfg.max_daily_loss, ledger.day_start_equity) && day_start - cur >= max_loss {
        return Some(("max_daily_loss", format!("Daily loss {} breached max_daily_loss {max_loss}; trading auto-halted", day_start - cur)));
    }
    if let (Some(max_dd), Some(peak)) = (cfg.max_drawdown_pct, ledger.peak_equity) && peak > Decimal::ZERO {
        let dd_pct = (peak - cur) * Decimal::from(100) / peak;
        if dd_pct >= max_dd { return Some(("max_drawdown_pct", format!("Drawdown {dd_pct:.2}% breached max_drawdown_pct {max_dd}%; trading auto-halted"))); }
    }
    None
}

fn check_opening_price_and_spread(
    cfg: &PersistedRiskConfig, freshness_budget: Option<Duration>, checks: &[OpeningPriceCheck], book: &OrderBookFreshness,
) -> Result<(), CommandError> {
    if checks.iter().all(|c| c.reduce_only) { return Ok(()); }
    if !book.feed_connected || !book.sequence_recovered {
        return Err(rerr("market_data_unavailable", "Market data feed is not connected or recovered for opening order"));
    }
    let quote = book.quote.ok_or_else(|| rerr("quote_unavailable", "No live quote available for opening price protection"))?;
    let (bid, ask) = (quote.bid_price.as_decimal(), quote.ask_price.as_decimal());
    if bid <= Decimal::ZERO || ask <= Decimal::ZERO || bid > ask { return Err(rerr("quote_invalid", "Quote book is single-sided or crossed")); }
    if let Some(b) = freshness_budget && u128::from(book.now_ns.saturating_sub(quote.ts_event.as_u64())) > b.as_nanos() {
        return Err(rerr("quote_stale", "Cached quote exceeds freshness budget"));
    }
    let max_spread_bps = cfg.max_spread_bps.unwrap_or(DEFAULT_MAX_SPREAD_BPS);
    let spread_bps = (ask - bid) * Decimal::from(BPS_DENOMINATOR) / ((bid + ask) / Decimal::TWO);
    if spread_bps > Decimal::from(max_spread_bps) {
        return Err(rerr("spread_too_wide", format!("Quote spread {spread_bps:.1} bps exceeds max_spread_bps ({max_spread_bps})")));
    }
    let max_dev_bps = cfg.max_adverse_price_bps.unwrap_or(DEFAULT_MAX_ADVERSE_PRICE_BPS);
    let max_dev = Decimal::from(max_dev_bps);
    for c in checks.iter().filter(|c| !c.reduce_only && c.worst_exec_price > Decimal::ZERO) {
        let px = c.worst_exec_price;
        let adv = match c.side {
            OrderSide::Buy if px > ask => (px - ask) * Decimal::from(BPS_DENOMINATOR) / ask,
            OrderSide::Sell if px < bid => (bid - px) * Decimal::from(BPS_DENOMINATOR) / bid,
            _ => Decimal::ZERO,
        };
        if adv > max_dev {
            return Err(rerr("adverse_price_deviation", format!("Order price {px} deviates {adv:.1} bps adversely beyond max_adverse_price_bps ({max_dev_bps})")));
        }
    }
    Ok(())
}

fn build_status(inner: &GateInner) -> RiskStatus {
    let per_strategy: BTreeMap<_, _> = inner.config.per_strategy.iter().map(|(sid, limit)| {
        let open_notional = StrategyId::new_checked(sid.as_str()).ok()
            .and_then(|id| inner.ledger.strategy_open_notional.get(&id)).copied().unwrap_or(Decimal::ZERO);
        (sid.clone(), StrategyRiskStatus {
            paused: limit.paused, max_order_notional: limit.max_order_notional,
            max_market_exposure: limit.max_market_exposure, max_open_orders: limit.max_open_orders, open_notional,
        })
    }).collect();
    let c = &inner.config;
    RiskStatus {
        paused: c.paused, max_order_notional: c.max_order_notional, max_market_exposure: c.max_market_exposure,
        max_account_exposure: c.max_account_exposure,
        max_adverse_price_bps: Some(c.max_adverse_price_bps.unwrap_or(DEFAULT_MAX_ADVERSE_PRICE_BPS)),
        max_spread_bps: Some(c.max_spread_bps.unwrap_or(DEFAULT_MAX_SPREAD_BPS)),
        max_daily_loss: c.max_daily_loss, max_drawdown_pct: c.max_drawdown_pct, max_open_orders: c.max_open_orders,
        max_order_submit_rate: c.max_order_submit_rate.clone(), max_cancel_rate: c.max_cancel_rate.clone(),
        open_orders_count: inner.ledger.open_orders_count, total_open_notional: inner.ledger.total_open_notional,
        current_equity: inner.ledger.current_equity, peak_equity: inner.ledger.peak_equity,
        day_start_equity: inner.ledger.day_start_equity, per_strategy,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use nautilus_core::UnixNanos;
    use nautilus_model::types::Quantity;
    use velo_storage::StrategyRiskLimit;
    use super::*;

    #[derive(Debug, Default)]
    struct MockGate {
        open: AtomicBool,
    }
    impl OpeningGate for MockGate {
        fn close(&self) { self.open.store(false, Ordering::SeqCst); }
        fn open(&self) { self.open.store(true, Ordering::SeqCst); }
    }

    fn prop(cid: &str, inst: &str, sid: Option<&str>, side: OrderSide, px: &str, qty: &str, reduce_only: bool) -> ProposedRiskOrder {
        let price = Price::from(px);
        let quantity = Decimal::from_str_exact(qty).unwrap();
        ProposedRiskOrder {
            client_order_id: ClientOrderId::from(cid),
            instrument_id: InstrumentId::from(inst),
            strategy_id: sid.map(StrategyId::from),
            side,
            price,
            quantity,
            reduce_only,
            notional: Some(quantity * price.as_decimal()),
            is_resting_limit: true,
        }
    }

    #[test]
    fn enforces_halt_daily_loss_and_drawdown_auto_halt() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_daily_loss: Some(Decimal::from(500)),
            max_drawdown_pct: Some(Decimal::from(10)),
            ..PersistedRiskConfig::default()
        }).unwrap();
        let og = Arc::new(MockGate::default());
        gate.register_opening_gate(og.clone());
        assert!(og.open.load(Ordering::SeqCst));

        gate.on_equity_update(Decimal::from(10_000));
        gate.admit(&[prop("O1", "BTC-USD-PERP.HYPERLIQUID", None, OrderSide::Buy, "50000", "0.01", false)]).unwrap();
        gate.on_order_canceled(&ClientOrderId::from("O1"));

        // Daily loss of 600 >= 500 triggers auto-halt + closes opening gate.
        gate.on_equity_update(Decimal::from(9_400));
        let err = gate.admit(&[prop("O2", "BTC-USD-PERP.HYPERLIQUID", None, OrderSide::Buy, "50000", "0.01", false)]).unwrap_err();
        assert_eq!(err.code, "risk_breach_halted");
        assert!(gate.is_paused());
        assert!(!og.open.load(Ordering::SeqCst));

        // reduce_only still allowed when halted.
        gate.admit(&[prop("O3", "BTC-USD-PERP.HYPERLIQUID", None, OrderSide::Sell, "50000", "0.01", true)]).unwrap();
    }

    #[test]
    fn enforces_stp_open_orders_exposure_and_per_strategy_limits() {
        let mut cfg = PersistedRiskConfig {
            max_order_notional: Some(Decimal::from(2_000)),
            max_market_exposure: Some(Decimal::from(3_000)),
            max_open_orders: Some(3),
            ..PersistedRiskConfig::default()
        };
        cfg.per_strategy.insert("STRAT-1".to_owned(), StrategyRiskLimit {
            paused: false,
            max_order_notional: Some(Decimal::from(1_000)),
            max_market_exposure: Some(Decimal::from(1_500)),
            max_open_orders: Some(2),
        });
        let gate = RiskAdmissionGate::in_memory_with_config(cfg).unwrap();

        // Resting Buy @ 50000, qty 0.02 -> 1000 notional
        gate.admit(&[prop("B1", "BTC-USD-PERP.HYPERLIQUID", Some("STRAT-1"), OrderSide::Buy, "50000", "0.02", false)]).unwrap();

        // Local STP: Sell @ 50000 crosses resting Buy @ 50000 -> rejected!
        let stp_err = gate.admit(&[prop("S_CROSS", "BTC-USD-PERP.HYPERLIQUID", Some("STRAT-1"), OrderSide::Sell, "50000", "0.01", false)]).unwrap_err();
        assert_eq!(stp_err.code, "self_trade_prevented");

        // Non-crossing Sell @ 50100, qty 0.01 -> 501 notional -> exceeds STRAT-1 max_market_exposure (1000 + 501 > 1500)
        let strat_err = gate.admit(&[prop("S_EXP", "BTC-USD-PERP.HYPERLIQUID", Some("STRAT-1"), OrderSide::Sell, "50100", "0.01", false)]).unwrap_err();
        assert_eq!(strat_err.code, "risk_limit_exceeded");

        // Fill B1 partially and cancel remainder -> O(1) exposure transfers to position then shrinks
        gate.on_order_filled(&ClientOrderId::from("B1"), InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"), OrderSide::Buy, Decimal::from_str_exact("0.01").unwrap(), Decimal::from(50_000), false);
        assert_eq!(gate.status().open_orders_count, 1);
        gate.on_order_canceled(&ClientOrderId::from("B1"));
        assert_eq!(gate.status().open_orders_count, 0);
        assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
    }

    #[test]
    fn enforces_price_guard_spread_and_independent_submit_cancel_rates() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_adverse_price_bps: Some(100),
            max_spread_bps: Some(50),
            max_order_submit_rate: Some("2/00:00:10".to_owned()),
            max_cancel_rate: Some("1/00:00:10".to_owned()),
            ..PersistedRiskConfig::default()
        }).unwrap();
        let quote = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("50000"),
            Price::from("50010"),
            Quantity::from("1.0"),
            Quantity::from("1.0"),
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(1_000_000_000),
        );
        let book = OrderBookFreshness::healthy(Some(quote), 1_500_000_000);
        let p = prop("L1", "BTC-USD-PERP.HYPERLIQUID", None, OrderSide::Buy, "52000", "0.01", false);
        let bad_px = OpeningPriceCheck {
            instrument_id: p.instrument_id,
            side: OrderSide::Buy,
            quantity: p.quantity,
            worst_exec_price: Decimal::from(52_000),
            reduce_only: false,
        };
        assert_eq!(gate.admit_with_price_guard(&[p], &[bad_px], Some(&book), 1).unwrap_err().code, "adverse_price_deviation");

        // Submit rate limit: 2 allowed, 3rd denied
        gate.admit(&[prop("R1", "BTC-USD-PERP.HYPERLIQUID", None, OrderSide::Buy, "49000", "0.01", false)]).unwrap();
        gate.admit(&[prop("R2", "BTC-USD-PERP.HYPERLIQUID", None, OrderSide::Buy, "48000", "0.01", false)]).unwrap();
        assert_eq!(gate.admit(&[prop("R3", "BTC-USD-PERP.HYPERLIQUID", None, OrderSide::Buy, "47000", "0.01", false)]).unwrap_err().code, "order_denied");

        // Independent cancel rate limit: 1 allowed, 2nd rate-limited
        gate.admit_cancel(1).unwrap();
        assert_eq!(gate.admit_cancel(1).unwrap_err().code, "cancel_rate_limited");
    }

    #[test]
    fn reduce_only_exempt_from_open_order_caps_and_submit_rate_limit() {
        let mut cfg = PersistedRiskConfig {
            max_open_orders: Some(1),
            max_order_submit_rate: Some("1/00:00:10".to_owned()),
            ..PersistedRiskConfig::default()
        };
        cfg.per_strategy.insert("STRAT-1".to_owned(), StrategyRiskLimit {
            paused: false,
            max_order_notional: None,
            max_market_exposure: None,
            max_open_orders: Some(1),
        });
        let gate = RiskAdmissionGate::in_memory_with_config(cfg).unwrap();
        gate.admit(&[prop("O1", "BTC-USD-PERP.HYPERLIQUID", Some("STRAT-1"), OrderSide::Buy, "50000", "0.01", false)]).unwrap();
        assert_eq!(
            gate.admit(&[prop("O2", "BTC-USD-PERP.HYPERLIQUID", Some("STRAT-1"), OrderSide::Buy, "49000", "0.01", false)]).unwrap_err().code,
            "risk_limit_exceeded",
        );
        // reduce_only close/SL must always pass even when open order cap & submit rate are exhausted.
        gate.admit(&[prop("EXIT1", "BTC-USD-PERP.HYPERLIQUID", Some("STRAT-1"), OrderSide::Sell, "50000", "0.01", true)]).unwrap();
        gate.admit(&[prop("EXIT2", "BTC-USD-PERP.HYPERLIQUID", Some("STRAT-1"), OrderSide::Sell, "49500", "0.01", true)]).unwrap();
    }
}
