//! O(1) incremental risk admission gate enforcing global & per-strategy limits, daily loss /
//! peak drawdown auto-halt, quote freshness / adverse price / spread guards, local STP,
//! max open orders, market/account/strategy exposure, and submit/cancel rate limits.
//!
//! Strictly O(1) on the hot path: `admit()` never scans `Cache::orders_open()` or
//! `Cache::positions_open()`. All exposure and resting-order state is maintained incrementally
//! in [`ExposureLedger`] via O(1) order/fill/equity lifecycle callbacks.

use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    fmt,
    rc::Rc,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use nautilus_common::cache::Cache;
use nautilus_core::Params;
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, PositionSide, TimeInForce, TradingState},
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::Price,
};
use nautilus_risk::engine::RiskEngine;
use rust_decimal::Decimal;
use velo_command::protocol::{
    CommandError, DEFAULT_MAX_ADVERSE_PRICE_BPS, DEFAULT_MAX_SPREAD_BPS, RiskStatus,
    StrategyRiskStatus,
};
use velo_storage::{AuditEvent, AuditLog, AuditRecord, PersistedRiskConfig, RiskConfigStore};

use crate::params::{
    DEFAULT_MARKET_ORDER_SLIPPAGE_BPS, PARAMS_ORDER_LIMIT_PRICE_CAP, PARAMS_ORDER_SLIPPAGE_BPS,
    derive_market_order_limit_price,
};

/// Default quote freshness budget for live opening price protection (10 seconds).
pub const DEFAULT_QUOTE_FRESHNESS_BUDGET: Duration = Duration::from_secs(10);

const BPS_DENOMINATOR: i64 = 10_000;
const SECS_PER_DAY: u64 = 86_400;

/// Minimal venue opening-gate hook controlled by [`RiskAdmissionGate`] on halt/resume and
/// risk-breach auto-halt.
pub trait OpeningGate: fmt::Debug + Send + Sync {
    fn close(&self);
    fn open(&self);
    fn account_snapshot_current(&self) -> bool {
        true
    }
}

/// Proposed order leg submitted to [`RiskAdmissionGate::admit`].
#[derive(Clone, Debug)]
pub struct ProposedRiskOrder {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub strategy_id: Option<StrategyId>,
    pub side: OrderSide,
    pub price: Price,
    pub quantity: Decimal,
    pub reduce_only: bool,
    pub notional: Option<Decimal>,
    pub is_resting_limit: bool,
}

/// Snapshot of an existing resting open order used during startup/reconnect ledger sync.
#[derive(Clone, Debug)]
pub struct OpenOrderSnapshot {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub strategy_id: Option<StrategyId>,
    pub side: OrderSide,
    pub price: Price,
    pub remaining_qty: Decimal,
    pub reduce_only: bool,
    pub is_resting_limit: bool,
}

/// Opening-order execution price descriptor checked against the current order book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpeningPriceCheck {
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub worst_exec_price: Decimal,
    pub reduce_only: bool,
}

/// Fresh two-sided quote and feed health snapshot for opening price/spread protection.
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

/// Declarative patch applied to account or per-strategy risk limits.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RiskLimitUpdate {
    pub max_order_notional: Option<Decimal>,
    pub max_market_exposure: Option<Decimal>,
    pub max_account_exposure: Option<Decimal>,
    pub max_adverse_price_bps: Option<u32>,
    pub max_spread_bps: Option<u32>,
    pub max_daily_loss: Option<Decimal>,
    pub max_drawdown_pct: Option<Decimal>,
    pub max_open_orders: Option<usize>,
    pub max_order_submit_rate: Option<String>,
    pub max_cancel_rate: Option<String>,
    pub strategy: Option<String>,
}

impl RiskLimitUpdate {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.max_order_notional.is_none()
            && self.max_market_exposure.is_none()
            && self.max_account_exposure.is_none()
            && self.max_adverse_price_bps.is_none()
            && self.max_spread_bps.is_none()
            && self.max_daily_loss.is_none()
            && self.max_drawdown_pct.is_none()
            && self.max_open_orders.is_none()
            && self.max_order_submit_rate.is_none()
            && self.max_cancel_rate.is_none()
    }
}

/// Extracts rounded worst-case execution price checks for standard and market orders.
#[must_use]
pub fn extract_opening_price_checks(
    orders: &[OrderAny],
    params: Option<&Params>,
    instrument: &InstrumentAny,
    quote: Option<QuoteTick>,
) -> Vec<OpeningPriceCheck> {
    let mut checks = Vec::with_capacity(orders.len());
    let price_decimals = instrument.price_precision();
    for order in orders {
        let side = order.order_side();
        let is_buy = matches!(side, OrderSide::Buy);
        let cid_str = order.client_order_id().to_string();
        let worst_exec_price = match order {
            OrderAny::Limit(o) => o.price.as_decimal(),
            OrderAny::StopLimit(o) => o.price.as_decimal(),
            OrderAny::LimitIfTouched(o) => o.price.as_decimal(),
            OrderAny::Market(_) => {
                let explicit_cap = params
                    .and_then(|p| p.get(PARAMS_ORDER_LIMIT_PRICE_CAP))
                    .and_then(|val| {
                        val.as_str()
                            .or_else(|| val.as_object()?.get(&cid_str)?.as_str())
                            .and_then(|s| Decimal::from_str_exact(s).ok())
                    });
                if let Some(cap) = explicit_cap {
                    cap
                } else if let Some(q) = quote {
                    let ref_px = if is_buy { q.ask_price.as_decimal() } else { q.bid_price.as_decimal() };
                    let bps = params
                        .and_then(|p| p.get(PARAMS_ORDER_SLIPPAGE_BPS))
                        .and_then(|v| {
                            v.as_u64()
                                .or_else(|| v.as_object()?.get(&cid_str)?.as_u64())
                                .and_then(|n| u32::try_from(n).ok())
                        })
                        .unwrap_or(DEFAULT_MARKET_ORDER_SLIPPAGE_BPS);
                    derive_market_order_limit_price(ref_px, is_buy, price_decimals, bps)
                } else {
                    Decimal::ZERO
                }
            }
            OrderAny::StopMarket(o) => derive_market_order_limit_price(
                o.trigger_price.as_decimal(),
                is_buy,
                price_decimals,
                DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
            ),
            OrderAny::MarketIfTouched(o) => derive_market_order_limit_price(
                o.trigger_price.as_decimal(),
                is_buy,
                price_decimals,
                DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
            ),
            _ => order
                .price()
                .or_else(|| order.trigger_price())
                .map_or(Decimal::ZERO, |p| p.as_decimal()),
        };
        checks.push(OpeningPriceCheck {
            instrument_id: order.instrument_id(),
            side,
            quantity: order.quantity().as_decimal(),
            worst_exec_price,
            reduce_only: order.is_reduce_only(),
        });
    }
    checks
}

#[derive(Clone, Debug)]
struct OpenOrderEntry {
    instrument_id: InstrumentId,
    strategy_id: Option<StrategyId>,
    side: OrderSide,
    price: Price,
    remaining_qty: Decimal,
    notional: Decimal,
    reduce_only: bool,
    is_resting_limit: bool,
}

/// O(1) incremental exposure, resting-book, and drawdown ledger.
#[derive(Clone, Debug, Default)]
pub struct ExposureLedger {
    net_position_qty: HashMap<InstrumentId, Decimal>,
    position_mark_px: HashMap<InstrumentId, Decimal>,
    position_notional: HashMap<InstrumentId, Decimal>,
    total_position_notional: Decimal,
    open_order_notional: HashMap<ClientOrderId, OpenOrderEntry>,
    market_open_notional: HashMap<InstrumentId, Decimal>,
    strategy_open_notional: HashMap<StrategyId, Decimal>,
    strategy_open_orders: HashMap<StrategyId, usize>,
    total_open_notional: Decimal,
    open_orders_count: usize,
    resting_bids: HashMap<InstrumentId, BTreeMap<Price, usize>>,
    resting_asks: HashMap<InstrumentId, BTreeMap<Price, usize>>,
    day_start_equity: Option<Decimal>,
    day_utc_index: Option<u64>,
    peak_equity: Option<Decimal>,
    current_equity: Option<Decimal>,
}

impl ExposureLedger {
    fn insert_open_order(&mut self, cid: ClientOrderId, entry: OpenOrderEntry) {
        self.remove_open_order(&cid);
        if !entry.reduce_only && entry.notional > Decimal::ZERO {
            *self.market_open_notional.entry(entry.instrument_id).or_insert(Decimal::ZERO) +=
                entry.notional;
            self.total_open_notional += entry.notional;
            if let Some(sid) = entry.strategy_id {
                *self.strategy_open_notional.entry(sid).or_insert(Decimal::ZERO) += entry.notional;
            }
        }
        self.open_orders_count += 1;
        if let Some(sid) = entry.strategy_id {
            *self.strategy_open_orders.entry(sid).or_insert(0) += 1;
        }
        if entry.is_resting_limit && entry.price.raw() > 0 {
            let book = match entry.side {
                OrderSide::Buy => &mut self.resting_bids,
                _ => &mut self.resting_asks,
            };
            *book.entry(entry.instrument_id).or_default().entry(entry.price).or_insert(0) += 1;
        }
        self.open_order_notional.insert(cid, entry);
    }

    fn remove_open_order(&mut self, cid: &ClientOrderId) -> Option<OpenOrderEntry> {
        let entry = self.open_order_notional.remove(cid)?;
        if !entry.reduce_only && entry.notional > Decimal::ZERO {
            if let Some(v) = self.market_open_notional.get_mut(&entry.instrument_id) {
                *v = (*v - entry.notional).max(Decimal::ZERO);
                if v.is_zero() {
                    self.market_open_notional.remove(&entry.instrument_id);
                }
            }
            self.total_open_notional = (self.total_open_notional - entry.notional).max(Decimal::ZERO);
            if let Some(sid) = entry.strategy_id
                && let Some(v) = self.strategy_open_notional.get_mut(&sid)
            {
                *v = (*v - entry.notional).max(Decimal::ZERO);
                if v.is_zero() {
                    self.strategy_open_notional.remove(&sid);
                }
            }
        }
        self.open_orders_count = self.open_orders_count.saturating_sub(1);
        if let Some(sid) = entry.strategy_id
            && let Some(cnt) = self.strategy_open_orders.get_mut(&sid)
        {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.strategy_open_orders.remove(&sid);
            }
        }
        if entry.is_resting_limit && entry.price.raw() > 0 {
            let book = match entry.side {
                OrderSide::Buy => &mut self.resting_bids,
                _ => &mut self.resting_asks,
            };
            if let Some(levels) = book.get_mut(&entry.instrument_id) {
                if let Some(cnt) = levels.get_mut(&entry.price) {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 {
                        levels.remove(&entry.price);
                    }
                }
                if levels.is_empty() {
                    book.remove(&entry.instrument_id);
                }
            }
        }
        Some(entry)
    }

    fn update_position_qty(&mut self, instrument_id: InstrumentId, new_signed_qty: Decimal, ref_px: Decimal) {
        let prev_ntl = self.position_notional.remove(&instrument_id).unwrap_or(Decimal::ZERO);
        self.total_position_notional = (self.total_position_notional - prev_ntl).max(Decimal::ZERO);
        if new_signed_qty.is_zero() {
            self.net_position_qty.remove(&instrument_id);
        } else {
            self.net_position_qty.insert(instrument_id, new_signed_qty);
            let px = if ref_px > Decimal::ZERO {
                self.position_mark_px.insert(instrument_id, ref_px);
                ref_px
            } else {
                self.position_mark_px.get(&instrument_id).copied().unwrap_or(Decimal::ZERO)
            };
            let ntl = new_signed_qty.abs() * px;
            if ntl > Decimal::ZERO {
                self.position_notional.insert(instrument_id, ntl);
                self.total_position_notional += ntl;
            }
        }
    }

    fn best_resting_buy(&self, instrument_id: InstrumentId) -> Option<Price> {
        self.resting_bids.get(&instrument_id)?.keys().next_back().copied()
    }

    fn best_resting_sell(&self, instrument_id: InstrumentId) -> Option<Price> {
        self.resting_asks.get(&instrument_id)?.keys().next().copied()
    }

    fn market_exposure(&self, instrument_id: InstrumentId) -> Decimal {
        self.position_notional.get(&instrument_id).copied().unwrap_or(Decimal::ZERO)
            + self.market_open_notional.get(&instrument_id).copied().unwrap_or(Decimal::ZERO)
    }

    fn account_exposure(&self) -> Decimal {
        self.total_position_notional + self.total_open_notional
    }

    fn clear_orders_and_positions(&mut self) {
        self.net_position_qty.clear();
        self.position_notional.clear();
        self.total_position_notional = Decimal::ZERO;
        self.open_order_notional.clear();
        self.market_open_notional.clear();
        self.strategy_open_notional.clear();
        self.strategy_open_orders.clear();
        self.total_open_notional = Decimal::ZERO;
        self.open_orders_count = 0;
        self.resting_bids.clear();
        self.resting_asks.clear();
    }
}

/// O(1) token-bucket rate limiter parsed from `"N/HH:MM:SS"` (e.g. `"200/00:00:01"`).
#[derive(Clone, Debug)]
struct TokenBucketLimiter {
    capacity: f64,
    refill_per_sec: f64,
    tokens: f64,
    last_refill: Instant,
}

impl TokenBucketLimiter {
    fn parse(spec: &str) -> Result<Self, String> {
        let (limit_str, window_str) = spec
            .trim()
            .split_once('/')
            .ok_or_else(|| format!("invalid rate limit '{spec}': expected '<count>/HH:MM:SS'"))?;
        let count: u64 = limit_str
            .trim()
            .parse()
            .map_err(|_| format!("invalid rate limit count in '{spec}'"))?;
        if count == 0 {
            return Err(format!("invalid rate limit '{spec}': count must be > 0"));
        }
        let parts: Vec<&str> = window_str.trim().split(':').collect();
        if parts.len() != 3 {
            return Err(format!("invalid rate limit window in '{spec}': expected HH:MM:SS"));
        }
        let h: u64 = parts[0].parse().map_err(|_| format!("invalid hours in '{spec}'"))?;
        let m: u64 = parts[1].parse().map_err(|_| format!("invalid minutes in '{spec}'"))?;
        let s: u64 = parts[2].parse().map_err(|_| format!("invalid seconds in '{spec}'"))?;
        let total_secs = h.saturating_mul(3600).saturating_add(m.saturating_mul(60)).saturating_add(s);
        if total_secs == 0 {
            return Err(format!("invalid rate limit window in '{spec}': duration must be > 0"));
        }
        let cap = count as f64;
        Ok(Self {
            capacity: cap,
            refill_per_sec: cap / (total_secs as f64),
            tokens: cap,
            last_refill: Instant::now(),
        })
    }

    fn try_consume(&mut self, cost: usize) -> bool {
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
            self.last_refill = now;
        }
        let needed = cost.max(1) as f64;
        if self.tokens + 1e-9 >= needed {
            self.tokens = (self.tokens - needed).max(0.0);
            true
        } else {
            false
        }
    }
}

struct GateInner {
    config: PersistedRiskConfig,
    ledger: ExposureLedger,
    submit_limiter: Option<TokenBucketLimiter>,
    cancel_limiter: Option<TokenBucketLimiter>,
    opening_gates: Vec<Arc<dyn OpeningGate>>,
    price_freshness_budget: Option<Duration>,
    reconcile_blocking: bool,
}

impl GateInner {
    fn from_config(config: PersistedRiskConfig) -> Result<Self, String> {
        config.validate()?;
        let submit_limiter = config
            .max_order_submit_rate
            .as_deref()
            .map(TokenBucketLimiter::parse)
            .transpose()?;
        let cancel_limiter = config
            .max_cancel_rate
            .as_deref()
            .map(TokenBucketLimiter::parse)
            .transpose()?;
        Ok(Self {
            config,
            ledger: ExposureLedger::default(),
            submit_limiter,
            cancel_limiter,
            opening_gates: Vec::new(),
            price_freshness_budget: Some(DEFAULT_QUOTE_FRESHNESS_BUDGET),
            reconcile_blocking: false,
        })
    }

    fn close_opening_gates(&self) {
        for gate in &self.opening_gates {
            gate.close();
        }
    }

    fn open_opening_gates(&self) {
        for gate in &self.opening_gates {
            gate.open();
        }
    }

    fn sync_gates(&self) {
        if self.config.paused || self.reconcile_blocking {
            self.close_opening_gates();
        } else {
            self.open_opening_gates();
        }
    }
}

/// Thread-safe, strictly O(1) incremental risk admission gate shared across Live, Paper, Replay,
/// and Backtest.
#[derive(Clone)]
pub struct RiskAdmissionGate {
    inner: Arc<Mutex<GateInner>>,
    store: Option<Arc<RiskConfigStore>>,
    audit: Option<Arc<AuditLog>>,
}

impl fmt::Debug for RiskAdmissionGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RiskAdmissionGate")
            .field("has_store", &self.store.is_some())
            .field("has_audit", &self.audit.is_some())
            .finish()
    }
}

impl RiskAdmissionGate {
    /// Creates an in-memory gate with default (unrestricted, unpaused) configuration.
    #[must_use]
    pub fn in_memory() -> Self {
        Self::in_memory_with_config(PersistedRiskConfig::default())
            .expect("default risk config must be valid")
    }

    /// Creates an in-memory gate initialized from `config`.
    pub fn in_memory_with_config(config: PersistedRiskConfig) -> Result<Self, String> {
        Ok(Self {
            inner: Arc::new(Mutex::new(GateInner::from_config(config)?)),
            store: None,
            audit: None,
        })
    }

    /// Loads persisted risk settings from `store` and wires optional non-blocking [`AuditLog`].
    pub fn with_store(
        store: Arc<RiskConfigStore>,
        audit: Option<Arc<AuditLog>>,
    ) -> anyhow::Result<Self> {
        let config = store.load()?;
        let inner = GateInner::from_config(config).map_err(anyhow::Error::msg)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            store: Some(store),
            audit,
        })
    }

    /// Attaches an optional audit log to an existing gate.
    #[must_use]
    pub fn with_audit_log(mut self, audit: Arc<AuditLog>) -> Self {
        self.audit = Some(audit);
        self
    }

    pub fn register_opening_gate(&self, gate: Arc<dyn OpeningGate>) {
        let mut inner = self.inner.lock().unwrap();
        if inner.config.paused || inner.reconcile_blocking {
            gate.close();
        } else {
            gate.open();
        }
        inner.opening_gates.push(gate);
    }

    pub fn set_reconcile_blocking(&self, blocking: bool) {
        let mut inner = self.inner.lock().unwrap();
        inner.reconcile_blocking = blocking;
        inner.sync_gates();
    }

    #[must_use]
    pub fn reconcile_blocking(&self) -> bool {
        self.inner.lock().unwrap().reconcile_blocking
    }

    pub fn set_price_freshness_budget(&self, budget: Option<Duration>) {
        self.inner.lock().unwrap().price_freshness_budget = budget;
    }

    #[must_use]
    pub fn price_freshness_budget(&self) -> Option<Duration> {
        self.inner.lock().unwrap().price_freshness_budget
    }

    #[must_use]
    pub fn config(&self) -> PersistedRiskConfig {
        self.inner.lock().unwrap().config.clone()
    }

    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.inner.lock().unwrap().config.paused
    }

    /// Synchronizes current `paused` trading state to Nautilus `RiskEngine`.
    pub fn sync_to_risk_engine(&self, risk_engine: &Rc<RefCell<RiskEngine>>) {
        let paused = self.inner.lock().unwrap().config.paused;
        let state = if paused { TradingState::Reducing } else { TradingState::Active };
        risk_engine.borrow_mut().set_trading_state(state);
    }

    /// Synchronously latches `paused` in memory and updates venue/Nautilus gates (for Kill-Switch).
    pub fn set_paused_in_memory(&self, paused: bool, risk_engine: Option<&Rc<RefCell<RiskEngine>>>) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.config.paused = paused;
            inner.sync_gates();
        }
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
    }

    /// Cold-path global halt/resume with atomic JSON persistence.
    pub fn set_paused(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        let updated_cfg = {
            let mut inner = self.inner.lock().unwrap();
            let mut candidate = inner.config.clone();
            candidate.paused = paused;
            if let Some(store) = &self.store {
                store
                    .save(&candidate)
                    .map_err(|e| CommandError::new("risk_persist_failed", e.to_string()))?;
            }
            inner.config = candidate;
            inner.sync_gates();
            build_status(&inner)
        };
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
        Ok(updated_cfg)
    }

    /// Cold-path per-strategy halt/resume.
    pub fn set_strategy_paused(&self, strategy_id: &str, paused: bool) -> Result<RiskStatus, CommandError> {
        let mut inner = self.inner.lock().unwrap();
        let mut candidate = inner.config.clone();
        candidate.per_strategy.entry(strategy_id.to_owned()).or_default().paused = paused;
        if let Some(store) = &self.store {
            store
                .save(&candidate)
                .map_err(|e| CommandError::new("risk_persist_failed", e.to_string()))?;
        }
        inner.config = candidate;
        Ok(build_status(&inner))
    }

    /// Cold-path limit configuration update with validation and atomic JSON persistence.
    pub fn configure(
        &self,
        update: RiskLimitUpdate,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        if update.is_empty() {
            return Err(CommandError::new("invalid_argument", "Specify at least one risk limit to set"));
        }
        let status = {
            let mut inner = self.inner.lock().unwrap();
            let mut candidate = inner.config.clone();
            if let Some(sid) = update.strategy {
                let entry = candidate.per_strategy.entry(sid).or_default();
                if let Some(v) = update.max_order_notional {
                    entry.max_order_notional = Some(v);
                }
                if let Some(v) = update.max_market_exposure {
                    entry.max_market_exposure = Some(v);
                }
                if let Some(v) = update.max_open_orders {
                    entry.max_open_orders = Some(v);
                }
            } else {
                if let Some(v) = update.max_order_notional { candidate.max_order_notional = Some(v); }
                if let Some(v) = update.max_market_exposure { candidate.max_market_exposure = Some(v); }
                if let Some(v) = update.max_account_exposure { candidate.max_account_exposure = Some(v); }
                if let Some(v) = update.max_adverse_price_bps { candidate.max_adverse_price_bps = Some(v); }
                if let Some(v) = update.max_spread_bps { candidate.max_spread_bps = Some(v); }
                if let Some(v) = update.max_daily_loss { candidate.max_daily_loss = Some(v); }
                if let Some(v) = update.max_drawdown_pct { candidate.max_drawdown_pct = Some(v); }
                if let Some(v) = update.max_open_orders { candidate.max_open_orders = Some(v); }
                if let Some(v) = update.max_order_submit_rate { candidate.max_order_submit_rate = Some(v); }
                if let Some(v) = update.max_cancel_rate { candidate.max_cancel_rate = Some(v); }
            }
            candidate
                .validate()
                .map_err(|msg| CommandError::new("invalid_argument", msg))?;
            let submit_limiter = candidate
                .max_order_submit_rate
                .as_deref()
                .map(TokenBucketLimiter::parse)
                .transpose()
                .map_err(|msg| CommandError::new("invalid_argument", msg))?;
            let cancel_limiter = candidate
                .max_cancel_rate
                .as_deref()
                .map(TokenBucketLimiter::parse)
                .transpose()
                .map_err(|msg| CommandError::new("invalid_argument", msg))?;
            if let Some(store) = &self.store {
                store
                    .save(&candidate)
                    .map_err(|e| CommandError::new("risk_persist_failed", e.to_string()))?;
            }
            inner.config = candidate;
            inner.submit_limiter = submit_limiter;
            inner.cancel_limiter = cancel_limiter;
            build_status(&inner)
        };
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
        Ok(status)
    }

    /// Cold-path clear of numeric limits (preserves `paused` flag).
    pub fn clear_limits(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        let status = {
            let mut inner = self.inner.lock().unwrap();
            let candidate = PersistedRiskConfig {
                paused: inner.config.paused,
                ..PersistedRiskConfig::default()
            };
            if let Some(store) = &self.store {
                store
                    .save(&candidate)
                    .map_err(|e| CommandError::new("risk_persist_failed", e.to_string()))?;
            }
            inner.config = candidate;
            inner.submit_limiter = None;
            inner.cancel_limiter = None;
            build_status(&inner)
        };
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
        Ok(status)
    }

    /// Cold-path clear of one strategy's risk limit override.
    pub fn clear_strategy_limits(&self, strategy_id: &str) -> Result<RiskStatus, CommandError> {
        let mut inner = self.inner.lock().unwrap();
        let mut candidate = inner.config.clone();
        candidate.per_strategy.remove(strategy_id);
        if let Some(store) = &self.store {
            store
                .save(&candidate)
                .map_err(|e| CommandError::new("risk_persist_failed", e.to_string()))?;
        }
        inner.config = candidate;
        Ok(build_status(&inner))
    }

    /// Returns a complete point-in-time [`RiskStatus`] snapshot.
    #[must_use]
    pub fn status(&self) -> RiskStatus {
        build_status(&self.inner.lock().unwrap())
    }

    /// Fast-path O(1) admission without quote/spread checks (Backtest / Replay / unit tests).
    pub fn admit(&self, proposed: &[ProposedRiskOrder]) -> Result<(), CommandError> {
        self.admit_with_price_guard(proposed, &[], None, proposed.len().max(1))
    }

    /// Full 8-step O(1) admission check and atomic ledger reservation.
    pub fn admit_with_price_guard(
        &self,
        proposed: &[ProposedRiskOrder],
        price_checks: &[OpeningPriceCheck],
        book: Option<&OrderBookFreshness>,
        leg_count: usize,
    ) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        let has_opening = proposed.iter().any(|p| !p.reduce_only);

        // 1. Global pause, reconcile block, and per-strategy pause.
        if has_opening {
            if inner.config.paused {
                return Err(CommandError::new(
                    "trading_halted",
                    "Trading is halted; only reduce_only orders and cancellations are permitted",
                ));
            }
            if inner.reconcile_blocking {
                return Err(CommandError::new(
                    "recovery_in_progress",
                    "Account reconciliation is in progress; opening orders are temporarily blocked",
                ));
            }
            for order in proposed.iter().filter(|p| !p.reduce_only) {
                if let Some(sid) = order.strategy_id
                    && inner.config.per_strategy.get(sid.as_str()).is_some_and(|s| s.paused)
                {
                    return Err(CommandError::new(
                        "strategy_halted",
                        format!("Strategy {sid} is halted by risk policy"),
                    ));
                }
            }

            // 2. Daily loss & peak drawdown auto-halt.
            if let Some(breach) = check_drawdown_breach(&inner.config, &inner.ledger) {
                inner.config.paused = true;
                inner.close_opening_gates();
                let strategy_id = proposed.first().and_then(|p| p.strategy_id.map(|s| s.to_string()));
                if let Some(audit) = &self.audit {
                    audit.record(AuditRecord::now(AuditEvent::RiskBreach {
                        rule: breach.0.to_owned(),
                        detail: breach.1.clone(),
                        strategy_id,
                    }));
                }
                return Err(CommandError::new("risk_breach_halted", breach.1));
            }

            // 3. Quote freshness + adverse price deviation + abnormal spread.
            if let Some(freshness) = book {
                check_opening_price_and_spread(
                    &inner.config,
                    inner.price_freshness_budget,
                    price_checks,
                    freshness,
                )?;
            }
        }

        // 4. Local Self-Trade Prevention (STP) against resting opposite-side orders.
        for (idx, order) in proposed.iter().enumerate() {
            if order.reduce_only || order.price.raw() <= 0 {
                continue;
            }
            match order.side {
                OrderSide::Buy => {
                    if let Some(best_ask) = inner.ledger.best_resting_sell(order.instrument_id)
                        && order.price >= best_ask
                    {
                        return Err(CommandError::new(
                            "self_trade_prevented",
                            format!(
                                "Buy price {} crosses resting ask {} on {}",
                                order.price, best_ask, order.instrument_id
                            ),
                        ));
                    }
                }
                OrderSide::Sell => {
                    if let Some(best_bid) = inner.ledger.best_resting_buy(order.instrument_id)
                        && order.price <= best_bid
                    {
                        return Err(CommandError::new(
                            "self_trade_prevented",
                            format!(
                                "Sell price {} crosses resting bid {} on {}",
                                order.price, best_bid, order.instrument_id
                            ),
                        ));
                    }
                }
            }
            // Intra-batch STP against earlier legs in the same submission.
            for prev in &proposed[..idx] {
                if prev.reduce_only
                    || !prev.is_resting_limit
                    || prev.instrument_id != order.instrument_id
                    || prev.price.raw() <= 0
                {
                    continue;
                }
                let crosses = (order.side == OrderSide::Buy
                    && prev.side == OrderSide::Sell
                    && order.price >= prev.price)
                    || (order.side == OrderSide::Sell
                        && prev.side == OrderSide::Buy
                        && order.price <= prev.price);
                if crosses {
                    return Err(CommandError::new(
                        "self_trade_prevented",
                        format!("Batch legs self-cross on {}", order.instrument_id),
                    ));
                }
            }
        }

        // 5 & 6. Single-order notional, max open orders, market/account/per-strategy exposure (O(1)).
        let proposed_open_count = proposed.len();
        if let Some(max_open) = inner.config.max_open_orders
            && inner.ledger.open_orders_count + proposed_open_count > max_open
        {
            return Err(CommandError::new(
                "risk_limit_exceeded",
                format!(
                    "Open orders ({} + {}) exceed max_open_orders ({max_open})",
                    inner.ledger.open_orders_count, proposed_open_count
                ),
            ));
        }

        let mut added_account_notional = Decimal::ZERO;
        if proposed.len() == 1 {
            let order = &proposed[0];
            let ntl = effective_notional(order);
            if !order.reduce_only {
                check_single_notional(&inner.config, order, ntl)?;
                added_account_notional = ntl;
                if let Some(limit) = inner.config.max_market_exposure {
                    let projected = inner.ledger.market_exposure(order.instrument_id) + ntl;
                    if projected > limit {
                        return Err(CommandError::new(
                            "risk_market_limit",
                            format!("Market exposure {projected} exceeds limit {limit} on {}", order.instrument_id),
                        ));
                    }
                }
            }
            if let Some(sid) = order.strategy_id
                && let Some(strat_cfg) = inner.config.per_strategy.get(sid.as_str())
            {
                if let Some(max_open) = strat_cfg.max_open_orders {
                    let cur = inner.ledger.strategy_open_orders.get(&sid).copied().unwrap_or(0);
                    if cur + 1 > max_open {
                        return Err(CommandError::new(
                            "risk_limit_exceeded",
                            format!("Strategy {sid} open orders exceed limit {max_open}"),
                        ));
                    }
                }
                if !order.reduce_only
                    && let Some(limit) = strat_cfg.max_market_exposure
                {
                    let cur = inner.ledger.strategy_open_notional.get(&sid).copied().unwrap_or(Decimal::ZERO);
                    if cur + ntl > limit {
                        return Err(CommandError::new(
                            "risk_limit_exceeded",
                            format!("Strategy {sid} exposure {} exceeds limit {limit}", cur + ntl),
                        ));
                    }
                }
            }
        } else {
            let mut per_market_add: HashMap<InstrumentId, Decimal> = HashMap::new();
            let mut per_strat_add: HashMap<StrategyId, (usize, Decimal)> = HashMap::new();
            for order in proposed {
                let ntl = effective_notional(order);
                if !order.reduce_only {
                    check_single_notional(&inner.config, order, ntl)?;
                    *per_market_add.entry(order.instrument_id).or_insert(Decimal::ZERO) += ntl;
                    added_account_notional += ntl;
                }
                if let Some(sid) = order.strategy_id {
                    let e = per_strat_add.entry(sid).or_insert((0, Decimal::ZERO));
                    e.0 += 1;
                    if !order.reduce_only {
                        e.1 += ntl;
                    }
                }
            }
            if let Some(limit) = inner.config.max_market_exposure {
                for (inst, add) in per_market_add {
                    let projected = inner.ledger.market_exposure(inst) + add;
                    if projected > limit {
                        return Err(CommandError::new(
                            "risk_market_limit",
                            format!("Market exposure {projected} exceeds limit {limit} on {inst}"),
                        ));
                    }
                }
            }
            for (sid, (add_cnt, add_ntl)) in per_strat_add {
                if let Some(strat_cfg) = inner.config.per_strategy.get(sid.as_str()) {
                    if let Some(max_open) = strat_cfg.max_open_orders {
                        let cur = inner.ledger.strategy_open_orders.get(&sid).copied().unwrap_or(0);
                        if cur + add_cnt > max_open {
                            return Err(CommandError::new(
                                "risk_limit_exceeded",
                                format!("Strategy {sid} open orders exceed limit {max_open}"),
                            ));
                        }
                    }
                    if let Some(limit) = strat_cfg.max_market_exposure {
                        let cur = inner.ledger.strategy_open_notional.get(&sid).copied().unwrap_or(Decimal::ZERO);
                        if cur + add_ntl > limit {
                            return Err(CommandError::new(
                                "risk_limit_exceeded",
                                format!("Strategy {sid} exposure {} exceeds limit {limit}", cur + add_ntl),
                            ));
                        }
                    }
                }
            }
        }

        if added_account_notional > Decimal::ZERO
            && let Some(limit) = inner.config.max_account_exposure
        {
            let projected = inner.ledger.account_exposure() + added_account_notional;
            if projected > limit {
                return Err(CommandError::new(
                    "risk_limit_exceeded",
                    format!("Account exposure {projected} exceeds limit {limit}"),
                ));
            }
        }

        // 7. Submit rate limiter (leg-count weighted).
        if let Some(limiter) = inner.submit_limiter.as_mut()
            && !limiter.try_consume(leg_count.max(1))
        {
            return Err(CommandError::new(
                "order_denied",
                "Order submit rate limit exceeded",
            ));
        }

        // 8. Atomic reservation insert into ExposureLedger.
        for order in proposed {
            let ntl = effective_notional(order);
            inner.ledger.insert_open_order(
                order.client_order_id,
                OpenOrderEntry {
                    instrument_id: order.instrument_id,
                    strategy_id: order.strategy_id,
                    side: order.side,
                    price: order.price,
                    remaining_qty: order.quantity,
                    notional: ntl,
                    reduce_only: order.reduce_only,
                    is_resting_limit: order.is_resting_limit,
                },
            );
        }
        Ok(())
    }

    /// Independent cancel rate limit check (bypassed by emergency `Nuke`).
    pub fn admit_cancel(&self, count: usize) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(limiter) = inner.cancel_limiter.as_mut()
            && !limiter.try_consume(count.max(1))
        {
            return Err(CommandError::new(
                "cancel_rate_limited",
                "Cancel rate limit exceeded",
            ));
        }
        Ok(())
    }

    /// O(1) amend admission check for modifying price/remaining quantity on an existing order.
    pub fn admit_amend(
        &self,
        client_order_id: &ClientOrderId,
        new_price: Option<Price>,
        new_remaining_qty: Option<Decimal>,
        book: Option<&OrderBookFreshness>,
    ) -> Result<(), CommandError> {
        let inner = self.inner.lock().unwrap();
        let Some(existing) = inner.ledger.open_order_notional.get(client_order_id) else {
            return Ok(());
        };
        let target_px = new_price.unwrap_or(existing.price);
        let target_qty = new_remaining_qty.unwrap_or(existing.remaining_qty);
        let target_ntl = target_qty * target_px.as_decimal();
        let delta_ntl = (target_ntl - existing.notional).max(Decimal::ZERO);

        if !existing.reduce_only {
            if inner.config.paused && delta_ntl > Decimal::ZERO {
                return Err(CommandError::new(
                    "trading_halted",
                    "Trading is halted; notional-increasing amends are blocked",
                ));
            }
            if let Some(freshness) = book {
                let check = OpeningPriceCheck {
                    instrument_id: existing.instrument_id,
                    side: existing.side,
                    quantity: target_qty,
                    worst_exec_price: target_px.as_decimal(),
                    reduce_only: false,
                };
                check_opening_price_and_spread(
                    &inner.config,
                    inner.price_freshness_budget,
                    &[check],
                    freshness,
                )?;
            }
            if target_px.raw() > 0 {
                match existing.side {
                    OrderSide::Buy => {
                        if let Some(ask) = inner.ledger.best_resting_sell(existing.instrument_id)
                            && target_px >= ask
                        {
                            return Err(CommandError::new(
                                "self_trade_prevented",
                                format!("Amended buy price {target_px} crosses resting ask {ask}"),
                            ));
                        }
                    }
                    OrderSide::Sell => {
                        if let Some(bid) = inner.ledger.best_resting_buy(existing.instrument_id)
                            && target_px <= bid
                        {
                            return Err(CommandError::new(
                                "self_trade_prevented",
                                format!("Amended sell price {target_px} crosses resting bid {bid}"),
                            ));
                        }
                    }
                }
            }
            if let Some(limit) = inner.config.max_order_notional
                && target_ntl > limit
            {
                return Err(CommandError::new(
                    "risk_limit_exceeded",
                    format!("Amended order notional {target_ntl} exceeds limit {limit}"),
                ));
            }
            if delta_ntl > Decimal::ZERO {
                if let Some(limit) = inner.config.max_market_exposure {
                    let projected = inner.ledger.market_exposure(existing.instrument_id) + delta_ntl;
                    if projected > limit {
                        return Err(CommandError::new(
                            "risk_limit_exceeded",
                            format!("Amended market exposure {projected} exceeds limit {limit}"),
                        ));
                    }
                }
                if let Some(limit) = inner.config.max_account_exposure {
                    let projected = inner.ledger.account_exposure() + delta_ntl;
                    if projected > limit {
                        return Err(CommandError::new(
                            "risk_limit_exceeded",
                            format!("Amended account exposure {projected} exceeds limit {limit}"),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// O(1) fill callback: updates signed net position and reduces/removes open-order reservation.
    pub fn on_order_filled(
        &self,
        client_order_id: &ClientOrderId,
        instrument_id: InstrumentId,
        side: OrderSide,
        fill_qty: Decimal,
        fill_px: Decimal,
        order_closed: bool,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let signed_delta = match side {
            OrderSide::Buy => fill_qty.abs(),
            OrderSide::Sell => -fill_qty.abs(),
        };
        if !signed_delta.is_zero() {
            let prev = inner.ledger.net_position_qty.get(&instrument_id).copied().unwrap_or(Decimal::ZERO);
            inner.ledger.update_position_qty(instrument_id, prev + signed_delta, fill_px);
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

    pub fn on_order_canceled(&self, client_order_id: &ClientOrderId) {
        self.release(client_order_id);
    }

    pub fn on_order_rejected(&self, client_order_id: &ClientOrderId) {
        self.release(client_order_id);
    }

    pub fn on_order_denied(&self, client_order_id: &ClientOrderId) {
        self.release(client_order_id);
    }

    pub fn on_order_expired(&self, client_order_id: &ClientOrderId) {
        self.release(client_order_id);
    }

    /// O(1) order-updated callback: refreshes resting price and open notional.
    pub fn on_order_updated(
        &self,
        client_order_id: &ClientOrderId,
        new_price: Option<Price>,
        new_remaining_qty: Option<Decimal>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(mut entry) = inner.ledger.remove_open_order(client_order_id) {
            if let Some(px) = new_price {
                entry.price = px;
            }
            if let Some(qty) = new_remaining_qty {
                entry.remaining_qty = qty.max(Decimal::ZERO);
            }
            entry.notional = entry.remaining_qty * entry.price.as_decimal();
            inner.ledger.insert_open_order(*client_order_id, entry);
        }
    }

    /// O(1) release of an order reservation (on cancel/reject/deny/expire/submit failure).
    pub fn release(&self, client_order_id: &ClientOrderId) {
        self.inner.lock().unwrap().ledger.remove_open_order(client_order_id);
    }

    /// Updates mark-to-market equity for daily loss & peak drawdown tracking.
    pub fn on_equity_update(&self, equity: Decimal) {
        let mut inner = self.inner.lock().unwrap();
        let today = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() / SECS_PER_DAY);
        if inner.ledger.day_utc_index != Some(today) || inner.ledger.day_start_equity.is_none() {
            inner.ledger.day_utc_index = Some(today);
            inner.ledger.day_start_equity = Some(equity);
        }
        inner.ledger.current_equity = Some(equity);
        inner.ledger.peak_equity = Some(match inner.ledger.peak_equity {
            Some(prev) => prev.max(equity),
            None => equity,
        });
    }

    /// Startup / reconnect reconciliation reset of [`ExposureLedger`] (cold path only).
    pub fn sync_from_snapshot(
        &self,
        positions: &[(InstrumentId, Decimal, Decimal)],
        open_orders: &[OpenOrderSnapshot],
    ) {
        let mut inner = self.inner.lock().unwrap();
        inner.ledger.clear_orders_and_positions();
        for &(instrument_id, signed_qty, mark_px) in positions {
            inner.ledger.update_position_qty(instrument_id, signed_qty, mark_px);
        }
        for order in open_orders {
            let ntl = order.remaining_qty.abs() * order.price.as_decimal();
            inner.ledger.insert_open_order(
                order.client_order_id,
                OpenOrderEntry {
                    instrument_id: order.instrument_id,
                    strategy_id: order.strategy_id,
                    side: order.side,
                    price: order.price,
                    remaining_qty: order.remaining_qty.abs(),
                    notional: ntl,
                    reduce_only: order.reduce_only,
                    is_resting_limit: order.is_resting_limit,
                },
            );
        }
    }

    /// Cold-path convenience helper seeding [`ExposureLedger`] from Nautilus [`Cache`] at startup.
    pub fn sync_from_cache(&self, cache: &Cache) {
        let mut positions = Vec::new();
        for pos in cache.positions_open(None, None, None, None, None) {
            let signed = match pos.side {
                PositionSide::Long => pos.quantity.as_decimal().abs(),
                PositionSide::Short => -pos.quantity.as_decimal().abs(),
                _ => Decimal::ZERO,
            };
            if !signed.is_zero() {
                let px = cache
                    .quote(&pos.instrument_id)
                    .map(|q| (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO)
                    .unwrap_or(pos.avg_px_open);
                positions.push((pos.instrument_id, signed, px));
            }
        }
        let mut open_orders = Vec::new();
        for order in cache.orders_open(None, None, None, None, None) {
            let remaining = order.leaves_qty().as_decimal().abs();
            if remaining.is_zero() {
                continue;
            }
            let price = order
                .price()
                .or_else(|| order.trigger_price())
                .unwrap_or_else(|| Price::from("0"));
            let is_resting_limit =
                order.price().is_some() && !matches!(order.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok);
            open_orders.push(OpenOrderSnapshot {
                client_order_id: order.client_order_id(),
                instrument_id: order.instrument_id(),
                strategy_id: Some(order.strategy_id()),
                side: order.order_side(),
                price,
                remaining_qty: remaining,
                reduce_only: order.is_reduce_only(),
                is_resting_limit,
            });
        }
        self.sync_from_snapshot(&positions, &open_orders);
    }
}

fn effective_notional(order: &ProposedRiskOrder) -> Decimal {
    order
        .notional
        .unwrap_or_else(|| order.quantity.abs() * order.price.as_decimal())
}

fn check_single_notional(
    config: &PersistedRiskConfig,
    order: &ProposedRiskOrder,
    notional: Decimal,
) -> Result<(), CommandError> {
    if let Some(limit) = config.max_order_notional
        && notional > limit
    {
        return Err(CommandError::new(
            "risk_order_limit",
            format!("Order notional {notional} exceeds max_order_notional {limit}"),
        ));
    }
    if let Some(sid) = order.strategy_id
        && let Some(limit) = config.per_strategy.get(sid.as_str()).and_then(|s| s.max_order_notional)
        && notional > limit
    {
        return Err(CommandError::new(
            "risk_limit_exceeded",
            format!("Strategy {sid} order notional {notional} exceeds limit {limit}"),
        ));
    }
    Ok(())
}

fn check_drawdown_breach(
    config: &PersistedRiskConfig,
    ledger: &ExposureLedger,
) -> Option<(&'static str, String)> {
    let cur = ledger.current_equity?;
    if let (Some(max_loss), Some(day_start)) = (config.max_daily_loss, ledger.day_start_equity) {
        let loss = day_start - cur;
        if loss >= max_loss {
            return Some((
                "max_daily_loss",
                format!("Daily loss {loss} breached max_daily_loss {max_loss}; trading auto-halted"),
            ));
        }
    }
    if let (Some(max_dd), Some(peak)) = (config.max_drawdown_pct, ledger.peak_equity)
        && peak > Decimal::ZERO
    {
        let dd_pct = (peak - cur) * Decimal::from(100) / peak;
        if dd_pct >= max_dd {
            return Some((
                "max_drawdown_pct",
                format!("Drawdown {dd_pct:.2}% breached max_drawdown_pct {max_dd}%; trading auto-halted"),
            ));
        }
    }
    None
}

fn check_opening_price_and_spread(
    config: &PersistedRiskConfig,
    freshness_budget: Option<Duration>,
    checks: &[OpeningPriceCheck],
    book: &OrderBookFreshness,
) -> Result<(), CommandError> {
    if checks.iter().all(|c| c.reduce_only) {
        return Ok(());
    }
    if !book.feed_connected || !book.sequence_recovered {
        return Err(CommandError::new(
            "market_data_unavailable",
            "Market data feed is not connected or recovered for opening order",
        ));
    }
    let quote = book.quote.ok_or_else(|| {
        CommandError::new("quote_unavailable", "No live quote available for opening price protection")
    })?;
    let bid = quote.bid_price.as_decimal();
    let ask = quote.ask_price.as_decimal();
    if bid <= Decimal::ZERO || ask <= Decimal::ZERO || bid > ask {
        return Err(CommandError::new("quote_invalid", "Quote book is single-sided or crossed"));
    }
    if let Some(budget) = freshness_budget {
        let age_ns = book.now_ns.saturating_sub(quote.ts_event.as_u64());
        if u128::from(age_ns) > budget.as_nanos() {
            return Err(CommandError::new("quote_stale", "Cached quote exceeds freshness budget"));
        }
    }
    let mid = (bid + ask) / Decimal::TWO;
    let max_spread_bps = config.max_spread_bps.unwrap_or(DEFAULT_MAX_SPREAD_BPS);
    let spread_bps = (ask - bid) * Decimal::from(BPS_DENOMINATOR) / mid;
    if spread_bps > Decimal::from(max_spread_bps) {
        return Err(CommandError::new(
            "spread_too_wide",
            format!("Quote spread {spread_bps:.1} bps exceeds max_spread_bps ({max_spread_bps})"),
        ));
    }
    let max_dev_bps = config.max_adverse_price_bps.unwrap_or(DEFAULT_MAX_ADVERSE_PRICE_BPS);
    let max_dev = Decimal::from(max_dev_bps);
    for check in checks.iter().filter(|c| !c.reduce_only) {
        let px = check.worst_exec_price;
        if px <= Decimal::ZERO {
            continue;
        }
        let adverse_bps = match check.side {
            OrderSide::Buy if px > ask => (px - ask) * Decimal::from(BPS_DENOMINATOR) / ask,
            OrderSide::Sell if px < bid => (bid - px) * Decimal::from(BPS_DENOMINATOR) / bid,
            _ => Decimal::ZERO,
        };
        if adverse_bps > max_dev {
            return Err(CommandError::new(
                "adverse_price_deviation",
                format!(
                    "Order price {px} deviates {adverse_bps:.1} bps adversely beyond max_adverse_price_bps ({max_dev_bps})"
                ),
            ));
        }
    }
    Ok(())
}

fn build_status(inner: &GateInner) -> RiskStatus {
    let mut per_strategy = BTreeMap::new();
    for (sid, limit) in &inner.config.per_strategy {
        let open_notional = StrategyId::new_checked(sid.as_str())
            .ok()
            .and_then(|sid_id| inner.ledger.strategy_open_notional.get(&sid_id))
            .copied()
            .unwrap_or(Decimal::ZERO);
        per_strategy.insert(
            sid.clone(),
            StrategyRiskStatus {
                paused: limit.paused,
                max_order_notional: limit.max_order_notional,
                max_market_exposure: limit.max_market_exposure,
                max_open_orders: limit.max_open_orders,
                open_notional,
            },
        );
    }
    RiskStatus {
        paused: inner.config.paused,
        max_order_notional: inner.config.max_order_notional,
        max_market_exposure: inner.config.max_market_exposure,
        max_account_exposure: inner.config.max_account_exposure,
        max_adverse_price_bps: Some(inner.config.max_adverse_price_bps.unwrap_or(DEFAULT_MAX_ADVERSE_PRICE_BPS)),
        max_spread_bps: Some(inner.config.max_spread_bps.unwrap_or(DEFAULT_MAX_SPREAD_BPS)),
        max_daily_loss: inner.config.max_daily_loss,
        max_drawdown_pct: inner.config.max_drawdown_pct,
        max_open_orders: inner.config.max_open_orders,
        max_order_submit_rate: inner.config.max_order_submit_rate.clone(),
        max_cancel_rate: inner.config.max_cancel_rate.clone(),
        open_orders_count: inner.ledger.open_orders_count,
        total_open_notional: inner.ledger.total_open_notional,
        current_equity: inner.ledger.current_equity,
        peak_equity: inner.ledger.peak_equity,
        day_start_equity: inner.ledger.day_start_equity,
        per_strategy,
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
}
