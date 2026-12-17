//! O(1) incremental risk admission gate: global & per-strategy limits, daily loss / peak drawdown
//! auto-halt, quote freshness / adverse price / spread guards, local STP, exposure, and rate limits.

use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
    hash::Hash,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use nautilus_common::cache::Cache;
use nautilus_core::{Params, UUID4};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, PositionSide, TimeInForce, TradingState},
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, Venue},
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

pub const DEFAULT_QUOTE_FRESHNESS_BUDGET: Duration = Duration::from_secs(10);
const BPS_DENOMINATOR: i64 = 10_000;
const SECS_PER_DAY: u64 = 86_400;

fn rerr(code: &str, msg: impl Into<String>) -> CommandError {
    CommandError::new(code, msg)
}

pub trait OpeningGate: fmt::Debug + Send + Sync {
    fn close(&self);
    fn open(&self);
    fn account_snapshot_current(&self) -> bool {
        true
    }
}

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

impl OpenOrderSnapshot {
    fn from_order(o: &OrderAny) -> Option<Self> {
        let remaining_qty = o.leaves_qty().as_decimal().abs();
        if remaining_qty.is_zero() || o.is_closed() {
            return None;
        }
        Some(Self {
            client_order_id: o.client_order_id(),
            instrument_id: o.instrument_id(),
            strategy_id: Some(o.strategy_id()),
            side: o.order_side(),
            price: o
                .price()
                .or_else(|| o.trigger_price())
                .unwrap_or_else(|| Price::from("0")),
            remaining_qty,
            reduce_only: o.is_reduce_only(),
            is_resting_limit: o.price().is_some()
                && !matches!(o.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok),
        })
    }

    fn entry(&self) -> OpenOrderEntry {
        let remaining_qty = self.remaining_qty.abs();
        OpenOrderEntry {
            instrument_id: self.instrument_id,
            strategy_id: self.strategy_id,
            side: self.side,
            price: self.price,
            remaining_qty,
            notional: remaining_qty * self.price.as_decimal(),
            reduce_only: self.reduce_only,
            is_resting_limit: self.is_resting_limit,
        }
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
            let cid_str = order.client_order_id().to_string();
            let worst_exec_price = match order {
                OrderAny::Limit(o) => o.price.as_decimal(),
                OrderAny::StopLimit(o) => o.price.as_decimal(),
                OrderAny::LimitIfTouched(o) => o.price.as_decimal(),
                OrderAny::Market(_) => params
                    .and_then(|p| p.get(PARAMS_ORDER_LIMIT_PRICE_CAP))
                    .and_then(|v| {
                        v.as_str()
                            .or_else(|| v.as_object()?.get(&cid_str)?.as_str())
                            .and_then(|s| Decimal::from_str_exact(s).ok())
                    })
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
                                            v.as_u64()
                                                .or_else(|| v.as_object()?.get(&cid_str)?.as_u64())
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
    unattributed: HashSet<InstrumentId>,
    net_position_qty: HashMap<InstrumentId, Decimal>,
    attributed_qty: HashMap<InstrumentId, Decimal>,
    holders: HashMap<InstrumentId, HashSet<StrategyId>>,
    last_price_ns: HashMap<InstrumentId, u64>,
    position_mark_px: HashMap<InstrumentId, Decimal>,
    position_notional: HashMap<InstrumentId, Decimal>,
    total_position_notional: Decimal,
    strategy_pos_qty: HashMap<(StrategyId, InstrumentId), Decimal>,
    strategy_pos_notional: HashMap<(StrategyId, InstrumentId), Decimal>,
    strategy_total_pos_notional: HashMap<StrategyId, Decimal>,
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

fn sub_decimal<K: Eq + Hash>(map: &mut HashMap<K, Decimal>, key: &K, delta: Decimal) {
    if let Some(v) = map.get_mut(key) {
        *v = (*v - delta).max(Decimal::ZERO);
        if v.is_zero() {
            map.remove(key);
        }
    }
}

impl ExposureLedger {
    fn insert_open_order(&mut self, cid: ClientOrderId, entry: OpenOrderEntry) {
        self.remove_open_order(&cid);
        if !entry.reduce_only {
            if entry.notional > Decimal::ZERO {
                *self
                    .market_open_notional
                    .entry(entry.instrument_id)
                    .or_insert(Decimal::ZERO) += entry.notional;
                self.total_open_notional += entry.notional;
                if let Some(sid) = entry.strategy_id {
                    *self
                        .strategy_open_notional
                        .entry(sid)
                        .or_insert(Decimal::ZERO) += entry.notional;
                }
            }
            self.open_orders_count += 1;
            if let Some(sid) = entry.strategy_id {
                *self.strategy_open_orders.entry(sid).or_insert(0) += 1;
            }
        }
        if entry.is_resting_limit && entry.price.raw() > 0 {
            let book = match entry.side {
                OrderSide::Buy => &mut self.resting_bids,
                _ => &mut self.resting_asks,
            };
            *book
                .entry(entry.instrument_id)
                .or_default()
                .entry(entry.price)
                .or_insert(0) += 1;
        }
        self.open_order_notional.insert(cid, entry);
    }

    fn remove_open_order(&mut self, cid: &ClientOrderId) -> Option<OpenOrderEntry> {
        let entry = self.open_order_notional.remove(cid)?;
        if !entry.reduce_only {
            if entry.notional > Decimal::ZERO {
                sub_decimal(
                    &mut self.market_open_notional,
                    &entry.instrument_id,
                    entry.notional,
                );
                self.total_open_notional =
                    (self.total_open_notional - entry.notional).max(Decimal::ZERO);
                if let Some(sid) = entry.strategy_id {
                    sub_decimal(&mut self.strategy_open_notional, &sid, entry.notional);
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

    fn update_position_qty(&mut self, id: InstrumentId, new_signed_qty: Decimal, ref_px: Decimal) {
        let prev = self.position_notional.remove(&id).unwrap_or(Decimal::ZERO);
        self.total_position_notional = (self.total_position_notional - prev).max(Decimal::ZERO);
        if new_signed_qty.is_zero() {
            self.net_position_qty.remove(&id);
            return;
        }
        self.net_position_qty.insert(id, new_signed_qty);
        let px = if ref_px > Decimal::ZERO {
            self.position_mark_px.insert(id, ref_px);
            ref_px
        } else {
            self.position_mark_px
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO)
        };
        let ntl = new_signed_qty.abs() * px;
        if ntl > Decimal::ZERO {
            self.position_notional.insert(id, ntl);
            self.total_position_notional += ntl;
        }
    }

    fn update_strategy_position_qty(
        &mut self,
        sid: StrategyId,
        id: InstrumentId,
        new_signed: Decimal,
        ref_px: Decimal,
    ) {
        let key = (sid, id);
        if let Some(prev) = self.strategy_pos_notional.remove(&key) {
            sub_decimal(&mut self.strategy_total_pos_notional, &sid, prev);
        }
        let old = self.strategy_pos_qty.get(&key).copied().unwrap_or_default();
        let total = self.attributed_qty.entry(id).or_default();
        *total += new_signed - old;
        if total.is_zero() {
            self.attributed_qty.remove(&id);
        }
        if new_signed.is_zero() {
            if let Some(holders) = self.holders.get_mut(&id) {
                holders.remove(&sid);
                if holders.is_empty() {
                    self.holders.remove(&id);
                }
            }
            self.strategy_pos_qty.remove(&key);
            return;
        }
        if old.is_zero() {
            self.holders.entry(id).or_default().insert(sid);
        }
        self.strategy_pos_qty.insert(key, new_signed);
        let px = if ref_px > Decimal::ZERO {
            ref_px
        } else {
            self.position_mark_px
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO)
        };
        let ntl = new_signed.abs() * px;
        if ntl > Decimal::ZERO {
            self.strategy_pos_notional.insert(key, ntl);
            *self
                .strategy_total_pos_notional
                .entry(sid)
                .or_insert(Decimal::ZERO) += ntl;
        }
    }

    // Market callbacks only touch owners of this instrument. Admission never scans owners.
    fn mark_account(&mut self, id: InstrumentId, px: Decimal, ts: u64) -> bool {
        if px <= Decimal::ZERO || self.last_price_ns.get(&id).is_some_and(|last| ts < *last) {
            return false;
        }
        let qty = self.net_position_qty.get(&id).copied();
        if qty.is_none() && !self.holders.contains_key(&id) {
            return false;
        }
        self.last_price_ns.insert(id, ts);
        self.position_mark_px.insert(id, px);
        if let Some(qty) = qty {
            let value = qty.abs() * px;
            let prev = self.position_notional.insert(id, value).unwrap_or_default();
            self.total_position_notional += value - prev;
        }
        true
    }

    fn mark_market(&mut self, id: InstrumentId, px: Decimal, ts: u64) {
        if self.mark_account(id, px, ts)
            && let Some(owners) = self.holders.get(&id)
        {
            for &sid in owners {
                let key = (sid, id);
                let value = self.strategy_pos_qty[&key].abs() * px;
                let prev = self
                    .strategy_pos_notional
                    .insert(key, value)
                    .unwrap_or_default();
                *self.strategy_total_pos_notional.entry(sid).or_default() += value - prev;
            }
        }
    }

    // A REST quote can be newer than the last market callback.
    fn mark_for_admission(&mut self, quote: QuoteTick, sids: impl Iterator<Item = StrategyId>) {
        let id = quote.instrument_id;
        if self.net_position_qty.is_empty() && self.holders.is_empty() {
            return;
        }
        let px = (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO;
        if self.mark_account(id, px, quote.ts_event.as_u64()) {
            for sid in sids {
                let key = (sid, id);
                if let Some(qty) = self.strategy_pos_qty.get(&key) {
                    let value = qty.abs() * px;
                    let prev = self
                        .strategy_pos_notional
                        .insert(key, value)
                        .unwrap_or_default();
                    *self.strategy_total_pos_notional.entry(sid).or_default() += value - prev;
                }
            }
        }
    }

    fn strategy_exposure(&self, sid: StrategyId) -> Decimal {
        self.strategy_total_pos_notional
            .get(&sid)
            .copied()
            .unwrap_or(Decimal::ZERO)
            + self
                .strategy_open_notional
                .get(&sid)
                .copied()
                .unwrap_or(Decimal::ZERO)
    }

    fn best_resting_buy(&self, id: InstrumentId) -> Option<Price> {
        self.resting_bids.get(&id)?.keys().next_back().copied()
    }
    fn best_resting_sell(&self, id: InstrumentId) -> Option<Price> {
        self.resting_asks.get(&id)?.keys().next().copied()
    }
    fn market_exposure(&self, id: InstrumentId) -> Decimal {
        self.position_notional
            .get(&id)
            .copied()
            .unwrap_or(Decimal::ZERO)
            + self
                .market_open_notional
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO)
    }
    fn account_exposure(&self) -> Decimal {
        self.total_position_notional + self.total_open_notional
    }
    fn clear_orders_and_positions(&mut self) {
        *self = Self {
            position_mark_px: std::mem::take(&mut self.position_mark_px),
            day_start_equity: self.day_start_equity,
            day_utc_index: self.day_utc_index,
            peak_equity: self.peak_equity,
            current_equity: self.current_equity,
            ..Self::default()
        };
    }
}

#[derive(Clone, Debug)]
struct TokenBucketLimiter {
    capacity: f64,
    refill_per_sec: f64,
    tokens: f64,
    last_refill: Instant,
    last_simulated_ns: Option<u64>,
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
        let [h, m, s]: [u64; 3] = window_str
            .trim()
            .split(':')
            .map(str::parse::<u64>)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| format!("invalid rate limit window in '{spec}': expected HH:MM:SS"))?
            .try_into()
            .map_err(|_| format!("invalid rate limit window in '{spec}': expected HH:MM:SS"))?;
        let secs = h
            .saturating_mul(3600)
            .saturating_add(m.saturating_mul(60))
            .saturating_add(s);
        if secs == 0 {
            return Err(format!(
                "invalid rate limit window in '{spec}': duration must be > 0"
            ));
        }
        let cap = count as f64;
        Ok(Self {
            capacity: cap,
            refill_per_sec: cap / (secs as f64),
            tokens: cap,
            last_refill: Instant::now(),
            last_simulated_ns: None,
        })
    }

    fn try_consume(&mut self, cost: usize, simulated_ns: Option<u64>) -> bool {
        let elapsed = match simulated_ns {
            Some(now) => {
                let prev = self.last_simulated_ns.replace(now).unwrap_or(now);
                now.saturating_sub(prev) as f64 / 1e9
            }
            None => {
                let now = Instant::now();
                let delta = now.saturating_duration_since(self.last_refill);
                self.last_refill = now;
                delta.as_secs_f64()
            }
        };
        self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
        let needed = cost.max(1) as f64;
        if self.tokens + 1e-9 >= needed {
            self.tokens = (self.tokens - needed).max(0.0);
            true
        } else {
            false
        }
    }
}

type RateLimiters = (Option<TokenBucketLimiter>, Option<TokenBucketLimiter>);
fn parse_rate_limiters(cfg: &PersistedRiskConfig) -> Result<RateLimiters, String> {
    Ok((
        cfg.max_order_submit_rate
            .as_deref()
            .map(TokenBucketLimiter::parse)
            .transpose()?,
        cfg.max_cancel_rate
            .as_deref()
            .map(TokenBucketLimiter::parse)
            .transpose()?,
    ))
}

struct AmendVersion {
    command: Option<UUID4>,
    price: Price,
    leaves: Decimal,
}

struct AmendChain {
    confirmed: OpenOrderEntry,
    possible: Vec<AmendVersion>,
}

impl AmendChain {
    fn reserved(&self) -> OpenOrderEntry {
        let mut risk = self.confirmed.clone();
        for v in &self.possible {
            risk.notional = risk.notional.max(v.leaves * v.price.as_decimal());
            risk.price = if risk.side == OrderSide::Buy {
                risk.price.max(v.price)
            } else {
                risk.price.min(v.price)
            };
        }
        risk
    }
}

struct GateInner {
    amendments: HashMap<ClientOrderId, AmendChain>,
    halt_epoch: u64,
    breach: Option<CommandError>,
    session_paused: bool,
    config: PersistedRiskConfig,
    ledger: ExposureLedger,
    submit_limiter: Option<TokenBucketLimiter>,
    cancel_limiter: Option<TokenBucketLimiter>,
    opening_gates: Vec<Arc<dyn OpeningGate>>,
    price_freshness_budget: Option<Duration>,
    reconcile_blocking: bool,
}

impl GateInner {
    fn paused(&self) -> bool {
        self.config.paused || self.session_paused || self.breach.is_some()
    }
    fn publish_amend(&mut self, cid: &ClientOrderId) {
        let chain = &self.amendments[cid];
        let reserve = chain.reserved();
        if chain.possible.is_empty() {
            self.amendments.remove(cid);
        }
        self.ledger.insert_open_order(*cid, reserve);
    }
    fn from_config(config: PersistedRiskConfig) -> Result<Self, String> {
        config.validate()?;
        let (submit_limiter, cancel_limiter) = parse_rate_limiters(&config)?;
        Ok(Self {
            amendments: HashMap::new(),
            halt_epoch: 0,
            breach: None,
            session_paused: false,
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
        for g in &self.opening_gates {
            g.close();
        }
    }
    fn sync_gates(&self) {
        if self.paused() || self.reconcile_blocking {
            self.close_opening_gates();
        } else {
            for g in &self.opening_gates {
                g.open();
            }
        }
    }
}

// Shared atomics let the market path skip locking when flat. Simulation time has
// a single writer (the engine thread), independent of wall-clock pacing.
#[derive(Default)]
struct GateSignals {
    global_event_sync: AtomicBool,
    has_positions: AtomicBool,
    simulation_ns: AtomicU64,
}

impl GateSignals {
    fn simulated_time(&self) -> Option<u64> {
        self.simulation_ns.load(Ordering::Relaxed).checked_sub(1)
    }
    fn refresh_positions(&self, ledger: &ExposureLedger) {
        self.has_positions.store(
            !ledger.net_position_qty.is_empty() || !ledger.holders.is_empty(),
            Ordering::Release,
        );
    }
}

/// Thread-safe incremental risk admission gate shared across Live, Paper, Replay, and Backtest.
#[derive(Clone)]
pub struct RiskAdmissionGate {
    inner: Arc<Mutex<GateInner>>,
    persist_lock: Arc<Mutex<()>>,
    signals: Arc<GateSignals>,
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
    #[must_use]
    pub fn in_memory() -> Self {
        Self::in_memory_with_config(PersistedRiskConfig::default())
            .expect("default risk config must be valid")
    }
    pub fn in_memory_with_config(config: PersistedRiskConfig) -> Result<Self, String> {
        Ok(Self {
            inner: Arc::new(Mutex::new(GateInner::from_config(config)?)),
            persist_lock: Arc::new(Mutex::new(())),
            signals: Arc::default(),
            store: None,
            audit: None,
        })
    }
    pub fn with_store(
        store: Arc<RiskConfigStore>,
        audit: Option<Arc<AuditLog>>,
    ) -> anyhow::Result<Self> {
        let inner = GateInner::from_config(store.load()?).map_err(anyhow::Error::msg)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            persist_lock: Arc::new(Mutex::new(())),
            signals: Arc::default(),
            store: Some(store),
            audit,
        })
    }
    #[must_use]
    pub fn with_audit_log(mut self, audit: Arc<AuditLog>) -> Self {
        self.audit = Some(audit);
        self
    }
    pub fn set_global_event_sync(&self, enabled: bool) {
        self.signals
            .global_event_sync
            .store(enabled, Ordering::Release);
    }
    #[must_use]
    pub fn has_global_event_sync(&self) -> bool {
        self.signals.global_event_sync.load(Ordering::Acquire)
    }

    fn mutate_config(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
        refresh_limiters: bool,
        sync_gates: bool,
        f: impl FnOnce(&mut PersistedRiskConfig) -> Result<(), CommandError>,
    ) -> Result<RiskStatus, CommandError> {
        let _persist_guard = self.persist_lock.lock().unwrap();
        let (mut candidate, limiters, epoch) = {
            let inner = self.inner.lock().unwrap();
            let mut candidate = inner.config.clone();
            f(&mut candidate)?;
            let limiters = if refresh_limiters {
                candidate
                    .validate()
                    .map_err(|m| rerr("invalid_argument", m))?;
                Some(parse_rate_limiters(&candidate).map_err(|m| rerr("invalid_argument", m))?)
            } else {
                None
            };
            (candidate, limiters, inner.halt_epoch)
        };
        if let Some(store) = &self.store {
            store
                .save(&candidate)
                .map_err(|e| rerr("risk_persist_failed", e.to_string()))?;
        }
        let status = {
            let mut inner = self.inner.lock().unwrap();
            let superseded = inner.halt_epoch != epoch;
            if !sync_gates || superseded {
                candidate.paused = inner.config.paused;
            }
            // Only an explicit pause/resume can replace the session latch.
            if sync_gates && !superseded {
                if candidate.paused && !inner.config.paused {
                    inner.halt_epoch += 1;
                }
                inner.session_paused = false;
                inner.breach = None;
            }
            inner.config = candidate;
            if let Some((sub, can)) = limiters {
                inner.submit_limiter = sub;
                inner.cancel_limiter = can;
            }
            if sync_gates {
                inner.sync_gates();
            }
            build_status(&inner, self.audit.as_deref())
        };
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
        Ok(status)
    }

    fn audit_breach(&self, err: &CommandError, sid: Option<StrategyId>) {
        if let Some(audit) = &self.audit {
            audit.record(AuditRecord::now(AuditEvent::RiskBreach {
                rule: err.code.clone(),
                detail: err.message.clone(),
                strategy_id: sid.map(|s| s.to_string()),
            }));
        }
    }

    fn maybe_drawdown_halt(&self, inner: &mut GateInner) -> Result<(), CommandError> {
        let Some((_, detail)) = check_drawdown_breach(&inner.config, &mut inner.ledger) else {
            return Ok(());
        };
        let was_paused = inner.paused();
        inner.close_opening_gates();
        let err = rerr("risk_breach_halted", detail);
        if !was_paused {
            inner.halt_epoch += 1;
            inner.breach = Some(err.clone());
            self.audit_breach(&err, None);
        }
        Err(err)
    }

    pub fn register_opening_gate(&self, gate: Arc<dyn OpeningGate>) {
        let mut inner = self.inner.lock().unwrap();
        if inner.paused() || inner.reconcile_blocking {
            gate.close();
        } else {
            gate.open();
        }
        inner.opening_gates.push(gate);
    }
    pub fn set_reconcile_blocking(&self, blocking: bool) {
        let mut i = self.inner.lock().unwrap();
        i.reconcile_blocking = blocking;
        i.sync_gates();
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
        self.inner.lock().unwrap().paused()
    }
    #[must_use]
    pub fn status(&self) -> RiskStatus {
        build_status(&self.inner.lock().unwrap(), self.audit.as_deref())
    }

    pub fn sync_to_risk_engine(&self, risk_engine: &Rc<RefCell<RiskEngine>>) {
        risk_engine
            .borrow_mut()
            .set_trading_state(if self.is_paused() {
                TradingState::Reducing
            } else {
                TradingState::Active
            });
    }
    pub fn set_paused_in_memory(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) {
        {
            let mut i = self.inner.lock().unwrap();
            i.halt_epoch += 1;
            if !paused {
                i.breach = None;
            }
            i.session_paused = paused;
            i.sync_gates();
        }
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
    }
    pub fn set_paused(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        self.mutate_config(risk_engine, false, true, |c| {
            c.paused = paused;
            Ok(())
        })
    }
    pub fn set_strategy_paused(
        &self,
        strategy_id: &str,
        paused: bool,
    ) -> Result<RiskStatus, CommandError> {
        self.mutate_config(None, false, false, |c| {
            c.per_strategy
                .entry(strategy_id.to_owned())
                .or_default()
                .paused = paused;
            Ok(())
        })
    }
    pub fn configure(
        &self,
        u: RiskLimitUpdate,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        if u.is_empty() {
            return Err(rerr(
                "invalid_argument",
                "Specify at least one risk limit to set",
            ));
        }
        self.mutate_config(risk_engine, true, false, |c| {
            if let Some(sid) = u.strategy {
                if u.max_account_exposure.is_some() || u.max_adverse_price_bps.is_some() || u.max_spread_bps.is_some()
                    || u.max_daily_loss.is_some() || u.max_drawdown_pct.is_some()
                    || u.max_order_submit_rate.is_some() || u.max_cancel_rate.is_some()
                { return Err(rerr("invalid_argument", "--strategy only supports --max-order-notional, --max-market-exposure, --max-open-orders, and --strategy-paused")); }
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
    pub fn reset_drawdown_watermarks(&self) -> Result<RiskStatus, CommandError> {
        let mut inner = self.inner.lock().unwrap();
        let ledger = &mut inner.ledger;
        ledger.day_start_equity = ledger.current_equity;
        ledger.peak_equity = ledger.current_equity;
        Ok(build_status(&inner, self.audit.as_deref()))
    }
    pub fn clear_limits(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        self.mutate_config(risk_engine, true, false, |c| {
            *c = PersistedRiskConfig {
                paused: c.paused,
                ..Default::default()
            };
            Ok(())
        })
    }
    pub fn clear_strategy_limits(&self, strategy_id: &str) -> Result<RiskStatus, CommandError> {
        self.mutate_config(None, false, false, |c| {
            c.per_strategy.remove(strategy_id);
            Ok(())
        })
    }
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
        let first_sid = proposed.first().and_then(|p| p.strategy_id);
        let res = self.admit_inner(proposed, price_checks, book, leg_count);
        if let Err(ref err) = res
            && err.code != "risk_breach_halted"
        {
            self.audit_breach(err, first_sid);
        }
        res
    }
    fn admit_inner(
        &self,
        proposed: &[ProposedRiskOrder],
        price_checks: &[OpeningPriceCheck],
        book: Option<&OrderBookFreshness>,
        leg_count: usize,
    ) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        if proposed.iter().any(|p| !p.reduce_only) {
            if inner.paused() {
                if let Some(breach) = &inner.breach {
                    return Err(breach.clone());
                }
                return Err(rerr(
                    "trading_halted",
                    "Trading is halted; only reduce_only orders and cancellations are permitted",
                ));
            }
            if inner.reconcile_blocking {
                return Err(rerr(
                    "recovery_in_progress",
                    "Account reconciliation is in progress; opening orders are temporarily blocked",
                ));
            }
            for o in proposed.iter().filter(|p| !p.reduce_only) {
                if let Some(sid) = o.strategy_id
                    && inner.ledger.unattributed.contains(&o.instrument_id)
                    && inner
                        .config
                        .per_strategy
                        .get(sid.as_str())
                        .is_some_and(|s| s.max_market_exposure.is_some())
                {
                    return Err(rerr(
                        "strategy_position_unattributed",
                        "Unattributed venue position prevents verifying the strategy limit",
                    ));
                }
                if let Some(sid) = o.strategy_id
                    && inner
                        .config
                        .per_strategy
                        .get(sid.as_str())
                        .is_some_and(|s| s.paused)
                {
                    return Err(rerr(
                        "strategy_halted",
                        format!("Strategy {sid} is halted by risk policy"),
                    ));
                }
            }
            self.maybe_drawdown_halt(&mut inner)?;
            if let Some(f) = book {
                check_opening_price_and_spread(
                    &inner.config,
                    inner.price_freshness_budget,
                    price_checks,
                    f,
                )?;
                if !price_checks.is_empty()
                    && let Some(q) = f.quote
                {
                    inner
                        .ledger
                        .mark_for_admission(q, proposed.iter().filter_map(|o| o.strategy_id));
                }
            }
        }
        let mut prices = HashMap::new();
        for (idx, order) in proposed.iter().enumerate() {
            if order.reduce_only {
                continue;
            }
            let stp_px = if !order.is_resting_limit {
                price_checks
                    .get(idx)
                    .map(|c| c.worst_exec_price)
                    .filter(|p| *p > Decimal::ZERO)
                    .unwrap_or_else(|| order.price.as_decimal())
            } else {
                order.price.as_decimal()
            };
            if stp_px <= Decimal::ZERO {
                continue;
            }
            check_stp_decimal(&inner.ledger, order.instrument_id, order.side, stp_px)?;
            if proposed.len() > 1 {
                check_batch_cross(&mut prices, order.instrument_id, order.side, stp_px)?;
            }
        }
        let opening_count = proposed.iter().filter(|o| !o.reduce_only).count();
        if opening_count > 0
            && let Some(max_open) = inner.config.max_open_orders
            && inner.ledger.open_orders_count + opening_count > max_open
        {
            return Err(rerr(
                "risk_limit_exceeded",
                format!(
                    "Open orders ({} + {opening_count}) exceed max_open_orders ({max_open})",
                    inner.ledger.open_orders_count
                ),
            ));
        }
        let mut added_account_notional = Decimal::ZERO;
        if proposed.len() == 1 {
            let o = &proposed[0];
            if !o.reduce_only {
                let ntl = effective_notional(o);
                check_single_notional(&inner.config, o, ntl)?;
                added_account_notional = ntl;
                check_market_exposure(&inner.config, &inner.ledger, o.instrument_id, ntl)?;
                if let Some(sid) = o.strategy_id {
                    check_strategy_limits(&inner.config, &inner.ledger, sid, 1, Some(ntl))?;
                }
            }
        } else {
            let (mut per_market, mut per_strat) = (
                HashMap::<InstrumentId, Decimal>::new(),
                HashMap::<StrategyId, (usize, Decimal)>::new(),
            );
            for o in proposed.iter().filter(|o| !o.reduce_only) {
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
            for (inst, add) in per_market {
                check_market_exposure(&inner.config, &inner.ledger, inst, add)?;
            }
            for (sid, (cnt, ntl)) in per_strat {
                check_strategy_limits(&inner.config, &inner.ledger, sid, cnt, Some(ntl))?;
            }
        }
        if added_account_notional > Decimal::ZERO
            && let Some(limit) = inner.config.max_account_exposure
        {
            let p = inner.ledger.account_exposure() + added_account_notional;
            if p > limit {
                return Err(rerr(
                    "risk_limit_exceeded",
                    format!("Account exposure {p} exceeds limit {limit}"),
                ));
            }
        }
        let mut ids = HashSet::new();
        for order in proposed {
            if inner
                .ledger
                .open_order_notional
                .contains_key(&order.client_order_id)
                || (proposed.len() > 1 && !ids.insert(order.client_order_id))
            {
                return Err(rerr(
                    "duplicate_order",
                    "Client order ID already has an active reservation",
                ));
            }
        }
        let now = self.signals.simulated_time();
        if opening_count > 0
            && let Some(lim) = inner.submit_limiter.as_mut()
            && !lim.try_consume(leg_count.max(1), now)
        {
            return Err(rerr("order_denied", "Order submit rate limit exceeded"));
        }
        for o in proposed {
            inner.ledger.insert_open_order(
                o.client_order_id,
                OpenOrderEntry {
                    instrument_id: o.instrument_id,
                    strategy_id: o.strategy_id,
                    side: o.side,
                    price: o.price,
                    remaining_qty: o.quantity,
                    notional: effective_notional(o),
                    reduce_only: o.reduce_only,
                    is_resting_limit: o.is_resting_limit,
                },
            );
        }
        Ok(())
    }
    pub(crate) fn has_exposure_limits(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        let cfg = &inner.config;
        cfg.max_account_exposure.is_some()
            || cfg.max_market_exposure.is_some()
            || cfg
                .per_strategy
                .values()
                .any(|limit| limit.max_market_exposure.is_some())
    }

    pub(crate) fn dispatch_epoch(&self) -> u64 {
        self.inner.lock().unwrap().halt_epoch
    }

    /// Resume permits new orders, never an unsent opening from before the halt.
    /// Recheck at simulated send time without charging the rate limiter twice.
    pub(crate) fn can_dispatch(&self, cid: &ClientOrderId, epoch: u64) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .ledger
            .open_order_notional
            .get(cid)
            .is_some_and(|order| {
                order.reduce_only
                    || (inner.halt_epoch == epoch
                        && !inner.paused()
                        && !inner.reconcile_blocking
                        && !order.strategy_id.is_some_and(|id| {
                            inner
                                .config
                                .per_strategy
                                .get(id.as_str())
                                .is_some_and(|cfg| cfg.paused)
                        }))
            })
    }

    pub fn admit_cancel(&self, count: usize) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        let now = self.signals.simulated_time();
        if let Some(lim) = inner.cancel_limiter.as_mut()
            && !lim.try_consume(count.max(1), now)
        {
            let err = rerr("cancel_rate_limited", "Cancel rate limit exceeded");
            drop(inner);
            self.audit_breach(&err, None);
            return Err(err);
        }
        Ok(())
    }
    pub fn admit_amend(
        &self,
        cid: &ClientOrderId,
        new_px: Option<Price>,
        new_qty: Option<Decimal>,
        book: Option<&OrderBookFreshness>,
    ) -> Result<(), CommandError> {
        self.admit_batch_amend(&[(*cid, new_px, new_qty)], book)
    }
    pub fn admit_batch_amend(
        &self,
        legs: &[(ClientOrderId, Option<Price>, Option<Decimal>)],
        book: Option<&OrderBookFreshness>,
    ) -> Result<(), CommandError> {
        let mut inner = self.inner.lock().unwrap();
        let mut seen = HashSet::with_capacity(legs.len());
        for &(cid, ..) in legs {
            if !seen.insert(cid) {
                return Err(rerr("invalid_argument", "Duplicate order in BatchModify"));
            }
            if !inner.ledger.open_order_notional.contains_key(&cid) {
                return Err(rerr(
                    "order_not_found",
                    format!("Missing reservation for {cid}"),
                ));
            }
        }
        let active: Vec<_> = legs
            .iter()
            .map(|&(cid, new_px, new_qty)| {
                let ex = &inner.ledger.open_order_notional[&cid];
                // The reservation can contain a more aggressive in-flight price. Only the
                // confirmed version is a valid source for omitted adapter fields.
                let confirmed = inner.amendments.get(&cid).map_or(ex, |c| &c.confirmed);
                let px = new_px.unwrap_or(confirmed.price);
                let qty = new_qty.unwrap_or(confirmed.remaining_qty);
                (cid, ex.clone(), px, qty, qty * px.as_decimal())
            })
            .collect();
        if active.is_empty() {
            return Ok(());
        }
        if active.iter().any(|(_, ex, ..)| !ex.reduce_only) {
            if inner.reconcile_blocking {
                return Err(rerr(
                    "recovery_in_progress",
                    "Account reconciliation is in progress; amends are temporarily blocked",
                ));
            }
            self.maybe_drawdown_halt(&mut inner)?;
        }
        let (mut mkt_d, mut strat_d, mut acct_d, mut checks) = (
            HashMap::new(),
            HashMap::new(),
            Decimal::ZERO,
            Vec::with_capacity(active.len()),
        );
        for (_, ex, px, qty, ntl) in &active {
            if *qty <= Decimal::ZERO || px.raw() <= 0 {
                return Err(rerr(
                    "invalid_argument",
                    "Amend requires positive quantity and price",
                ));
            }
            // Exit orders still need a version and a resting price for STP.
            if ex.reduce_only {
                continue;
            }
            // An unconfirmed shrink cannot finance a different order.
            let d = (*ntl - ex.notional).max(Decimal::ZERO);
            if ex.strategy_id.is_some_and(|sid| {
                inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .is_some_and(|s| s.max_market_exposure.is_some())
            }) && inner.ledger.unattributed.contains(&ex.instrument_id)
                && d > Decimal::ZERO
            {
                return Err(rerr(
                    "strategy_position_unattributed",
                    "Unverified strategy exposure",
                ));
            }
            if inner.paused() && d > Decimal::ZERO {
                return Err(rerr(
                    "trading_halted",
                    "Trading is halted; notional-increasing amends are blocked",
                ));
            }
            if let Some(sid) = ex.strategy_id
                && inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .is_some_and(|s| s.paused)
                && d > Decimal::ZERO
            {
                return Err(rerr(
                    "strategy_halted",
                    format!("Strategy {sid} is halted by risk policy"),
                ));
            }
            if let Some(l) = inner.config.max_order_notional
                && *ntl > l
            {
                return Err(rerr(
                    "risk_limit_exceeded",
                    format!("Amended order notional {ntl} exceeds limit {l}"),
                ));
            }
            if let Some(sid) = ex.strategy_id
                && let Some(l) = inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .and_then(|s| s.max_order_notional)
                && *ntl > l
            {
                return Err(rerr(
                    "risk_limit_exceeded",
                    format!("Strategy {sid} amended order notional {ntl} exceeds limit {l}"),
                ));
            }
            *mkt_d.entry(ex.instrument_id).or_insert(Decimal::ZERO) += d;
            if let Some(sid) = ex.strategy_id {
                *strat_d.entry(sid).or_insert(Decimal::ZERO) += d;
            }
            acct_d += d;
            checks.push(OpeningPriceCheck {
                instrument_id: ex.instrument_id,
                side: ex.side,
                quantity: *qty,
                worst_exec_price: px.as_decimal(),
                reduce_only: false,
            });
        }
        if let Some(f) = book {
            check_opening_price_and_spread(
                &inner.config,
                inner.price_freshness_budget,
                &checks,
                f,
            )?;
            if !checks.is_empty()
                && let Some(q) = f.quote
            {
                inner
                    .ledger
                    .mark_for_admission(q, active.iter().filter_map(|(_, e, ..)| e.strategy_id));
            }
        }
        for (inst, d) in mkt_d {
            if d > Decimal::ZERO {
                check_market_exposure(&inner.config, &inner.ledger, inst, d)?;
            }
        }
        for (sid, d) in strat_d {
            if d > Decimal::ZERO
                && let Some(l) = inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .and_then(|s| s.max_market_exposure)
            {
                let p = inner.ledger.strategy_exposure(sid) + d;
                if p > l {
                    return Err(rerr(
                        "risk_limit_exceeded",
                        format!("Strategy {sid} amended exposure {p} exceeds limit {l}"),
                    ));
                }
            }
        }
        if acct_d > Decimal::ZERO
            && let Some(l) = inner.config.max_account_exposure
            && inner.ledger.account_exposure() + acct_d > l
        {
            return Err(rerr(
                "risk_limit_exceeded",
                format!(
                    "Amended account exposure {} exceeds limit {l}",
                    inner.ledger.account_exposure() + acct_d
                ),
            ));
        }
        let removed: Vec<_> = active
            .iter()
            .filter_map(|(cid, ..)| inner.ledger.remove_open_order(cid).map(|o| (*cid, o)))
            .collect();
        let stp = (|| {
            let mut prices = HashMap::new();
            for (_, ex, px, ..) in &active {
                check_stp_decimal(&inner.ledger, ex.instrument_id, ex.side, px.as_decimal())?;
                check_batch_cross(&mut prices, ex.instrument_id, ex.side, px.as_decimal())?;
            }
            Ok(())
        })();
        for (cid, old) in removed {
            inner.ledger.insert_open_order(cid, old);
        }
        stp?;
        let now = self.signals.simulated_time();
        if !checks.is_empty()
            && let Some(lim) = inner.submit_limiter.as_mut()
            && !lim.try_consume(checks.len(), now)
        {
            return Err(rerr("order_denied", "Order submit rate limit exceeded"));
        }
        for (cid, ex, price, leaves, _) in active {
            let chain = inner.amendments.entry(cid).or_insert_with(|| AmendChain {
                confirmed: ex,
                possible: Vec::new(),
            });
            chain.possible.push(AmendVersion {
                command: None,
                price,
                leaves,
            });
            let reserve = chain.reserved();
            inner.ledger.insert_open_order(cid, reserve);
        }
        Ok(())
    }

    pub fn bind_amend(&self, cid: &ClientOrderId, command: UUID4) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(chain) = inner.amendments.get_mut(cid)
            && !chain.possible.iter().any(|v| v.command == Some(command))
            && let Some(v) = chain.possible.iter_mut().find(|v| v.command.is_none())
        {
            v.command = Some(command);
        }
    }

    pub fn reject_amend(&self, cid: &ClientOrderId, command: Option<UUID4>) {
        let mut inner = self.inner.lock().unwrap();
        let Some(chain) = inner.amendments.get_mut(cid) else {
            return;
        };
        let pos = match command {
            Some(id) => chain.possible.iter().position(|v| v.command == Some(id)),
            None if chain.possible.len() == 1 => Some(0),
            None => None,
        };
        if let Some(pos) = pos {
            chain.possible.remove(pos);
            inner.publish_amend(cid);
        }
    }

    /// A synchronous live send failure rolls back the newest unbound plan.
    pub fn withdraw_amend(&self, cid: &ClientOrderId) {
        self.withdraw_unbound(cid, false);
    }

    /// Simulated amendments on the same order leave their queue in FIFO order.
    pub(crate) fn withdraw_queued_amend(&self, cid: &ClientOrderId) {
        self.withdraw_unbound(cid, true);
    }

    fn withdraw_unbound(&self, cid: &ClientOrderId, oldest: bool) {
        let mut inner = self.inner.lock().unwrap();
        let Some(chain) = inner.amendments.get_mut(cid) else {
            return;
        };
        let mut pending = chain
            .possible
            .iter()
            .enumerate()
            .filter(|(_, v)| v.command.is_none());
        if let Some((pos, _)) = if oldest {
            pending.next()
        } else {
            pending.next_back()
        } {
            chain.possible.remove(pos);
            inner.publish_amend(cid);
        }
    }

    pub fn on_order_filled(
        &self,
        cid: &ClientOrderId,
        id: InstrumentId,
        side: OrderSide,
        fill_qty: Decimal,
        fill_px: Decimal,
        closed: bool,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let order_sid = inner
            .ledger
            .open_order_notional
            .get(cid)
            .and_then(|e| e.strategy_id);
        let signed = match side {
            OrderSide::Buy => fill_qty.abs(),
            OrderSide::Sell => -fill_qty.abs(),
        };
        if !signed.is_zero() {
            let prev = inner
                .ledger
                .net_position_qty
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO);
            inner.ledger.update_position_qty(id, prev + signed, fill_px);
            if let Some(sid) = order_sid {
                let sp = inner
                    .ledger
                    .strategy_pos_qty
                    .get(&(sid, id))
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                inner
                    .ledger
                    .update_strategy_position_qty(sid, id, sp + signed, fill_px);
            }
            if prev + signed
                == inner
                    .ledger
                    .attributed_qty
                    .get(&id)
                    .copied()
                    .unwrap_or_default()
            {
                inner.ledger.unattributed.remove(&id);
            } else {
                inner.ledger.unattributed.insert(id);
            }
        }
        self.signals.refresh_positions(&inner.ledger);
        if closed {
            inner.amendments.remove(cid);
            inner.ledger.remove_open_order(cid);
        } else if let Some(chain) = inner.amendments.get_mut(cid) {
            for v in &mut chain.possible {
                v.leaves = (v.leaves - fill_qty.abs()).max(Decimal::ZERO);
            }
            let ex = &mut chain.confirmed;
            ex.remaining_qty = (ex.remaining_qty - fill_qty.abs()).max(Decimal::ZERO);
            ex.notional = ex.remaining_qty * ex.price.as_decimal();
            inner.publish_amend(cid);
        } else if let Some(mut e) = inner.ledger.remove_open_order(cid) {
            e.remaining_qty = (e.remaining_qty - fill_qty.abs()).max(Decimal::ZERO);
            if e.remaining_qty > Decimal::ZERO {
                e.notional = e.remaining_qty * e.price.as_decimal();
                inner.ledger.insert_open_order(*cid, e);
            }
        }
    }
    pub fn on_order_canceled(&self, cid: &ClientOrderId) {
        self.release(cid);
    }
    pub fn on_order_rejected(&self, cid: &ClientOrderId) {
        self.release(cid);
    }
    pub fn on_order_denied(&self, cid: &ClientOrderId) {
        self.release(cid);
    }
    pub fn on_order_expired(&self, cid: &ClientOrderId) {
        self.release(cid);
    }
    pub fn release(&self, cid: &ClientOrderId) {
        let mut inner = self.inner.lock().unwrap();
        inner.amendments.remove(cid);
        inner.ledger.remove_open_order(cid);
    }
    pub fn on_order_updated(
        &self,
        cid: &ClientOrderId,
        command: Option<UUID4>,
        new_px: Option<Price>,
        new_qty: Option<Decimal>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(chain) = inner.amendments.get_mut(cid) {
            let pos = chain.possible.iter().position(|v| {
                if let (Some(id), Some(bound)) = (command, v.command) {
                    return id == bound;
                }
                new_px.is_none_or(|p| p == v.price) && new_qty.is_none_or(|q| q == v.leaves)
            });
            let Some(pos) = pos else { return };
            let v = &chain.possible[pos];
            let ex = &mut chain.confirmed;
            ex.price = new_px.unwrap_or(v.price);
            ex.remaining_qty = new_qty.unwrap_or(v.leaves).max(Decimal::ZERO);
            ex.notional = ex.price.as_decimal() * ex.remaining_qty;
            chain.possible.drain(..=pos);
            inner.publish_amend(cid);
        } else if command.is_none()
            && let Some(mut e) = inner.ledger.remove_open_order(cid)
        {
            if let Some(px) = new_px {
                e.price = px;
            }
            if let Some(qty) = new_qty {
                e.remaining_qty = qty.max(Decimal::ZERO);
            }
            e.notional = e.remaining_qty * e.price.as_decimal();
            inner.ledger.insert_open_order(*cid, e);
        }
    }
    /// Reuse operator configuration, never a previous job's positions, latch or budget.
    pub(crate) fn begin_simulation(&self, initial_equity: Decimal, from_ms: u64) {
        let mut inner = self.inner.lock().unwrap();
        let day = from_ms / 1000 / SECS_PER_DAY;
        inner.ledger = ExposureLedger {
            day_start_equity: Some(initial_equity),
            peak_equity: Some(initial_equity),
            current_equity: Some(initial_equity),
            day_utc_index: Some(day),
            ..Default::default()
        };
        inner.amendments.clear();
        inner.session_paused = false;
        inner.breach = None;
        inner.halt_epoch += 1;
        self.signals.refresh_positions(&inner.ledger);
        self.signals.simulation_ns.store(
            from_ms.saturating_mul(1_000_000).saturating_add(1),
            Ordering::Relaxed,
        );
        let GateInner {
            submit_limiter,
            cancel_limiter,
            ..
        } = &mut *inner;
        for limiter in [submit_limiter, cancel_limiter].into_iter().flatten() {
            limiter.tokens = limiter.capacity;
            limiter.last_simulated_ns = None;
        }
        inner.sync_gates();
    }
    pub(crate) fn advance_simulation(&self, ts_ns: u64) {
        let next = ts_ns.saturating_add(1);
        if next > self.signals.simulation_ns.load(Ordering::Relaxed) {
            self.signals.simulation_ns.store(next, Ordering::Relaxed);
        }
    }
    pub fn on_quote(&self, quote: &QuoteTick) {
        if self.signals.has_positions.load(Ordering::Acquire)
            && quote.bid_price.raw() > 0
            && quote.ask_price >= quote.bid_price
        {
            self.on_mark(
                quote.instrument_id,
                (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO,
                quote.ts_event.as_u64(),
            );
        }
    }

    pub fn on_mark(&self, id: InstrumentId, price: Decimal, ts_ns: u64) {
        self.inner
            .lock()
            .unwrap()
            .ledger
            .mark_market(id, price, ts_ns);
    }

    pub fn on_equity_update(&self, equity: Decimal) {
        self.update_equity_day(equity, utc_day_index());
    }
    pub fn on_equity_at(&self, equity: Decimal, event_ms: u64) {
        self.update_equity_day(equity, event_ms / 1000 / SECS_PER_DAY);
    }
    fn update_equity_day(&self, equity: Decimal, today: u64) {
        let mut inner = self.inner.lock().unwrap();
        if inner.ledger.current_equity.is_some()
            && inner.ledger.day_utc_index.is_some_and(|day| day > today)
        {
            return;
        }
        if inner.ledger.day_utc_index != Some(today) || inner.ledger.day_start_equity.is_none() {
            (inner.ledger.day_utc_index, inner.ledger.day_start_equity) =
                (Some(today), Some(equity));
        }
        inner.ledger.current_equity = Some(equity);
        inner.ledger.peak_equity = Some(
            inner
                .ledger
                .peak_equity
                .map_or(equity, |prev| prev.max(equity)),
        );
        if !inner.paused() {
            let _ = self.maybe_drawdown_halt(&mut inner);
        }
    }
    pub fn sync_from_snapshot(
        &self,
        positions: &[(InstrumentId, Decimal, Decimal)],
        open_orders: &[OpenOrderSnapshot],
    ) {
        self.reconcile_snapshot(positions, open_orders, None);
    }

    pub fn reconcile_snapshot(
        &self,
        positions: &[(InstrumentId, Decimal, Decimal)],
        open_orders: &[OpenOrderSnapshot],
        cache: Option<&Cache>,
    ) {
        self.reconcile_scoped_snapshot(positions, open_orders, cache, None, None);
    }

    fn reconcile_scoped_snapshot(
        &self,
        positions: &[(InstrumentId, Decimal, Decimal)],
        open_orders: &[OpenOrderSnapshot],
        cache: Option<&Cache>,
        venue: Option<&Venue>,
        account: Option<&AccountId>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let mut known = std::mem::take(&mut inner.ledger.strategy_pos_qty);
        let mut cached = HashMap::new();
        let mut pending = Vec::new();
        if let Some(cache) = cache {
            for p in cache.positions_open_refs(venue, None, None, account, None) {
                let signed = if p.side == PositionSide::Short {
                    -p.quantity.as_decimal()
                } else {
                    p.quantity.as_decimal()
                };
                *cached
                    .entry((p.strategy_id, p.instrument_id))
                    .or_insert(Decimal::ZERO) += signed;
            }
            for o in cache.orders_inflight_refs(venue, None, None, account, None) {
                let cid = o.client_order_id();
                if let Some(entry) = inner.ledger.open_order_notional.get(&cid) {
                    pending.push((cid, entry.clone()));
                }
            }
        }
        // Prefer observed fills over an aggregate netting account's last strategy ID.
        let mut net = HashMap::new();
        for (&(_, id), &q) in &known {
            *net.entry(id).or_insert(Decimal::ZERO) += q;
        }
        let from_cache: HashSet<_> = cached
            .keys()
            .map(|&(_, i)| i)
            .filter(|id| !net.contains_key(id))
            .collect();
        for ((sid, id), q) in cached {
            if from_cache.contains(&id) {
                known.insert((sid, id), q);
                *net.entry(id).or_insert(Decimal::ZERO) += q;
            }
        }
        inner.ledger.clear_orders_and_positions();
        for &(id, qty, px) in positions {
            inner.ledger.update_position_qty(id, qty, px);
            if qty != net.get(&id).copied().unwrap_or_default() {
                inner.ledger.unattributed.insert(id);
            }
        }
        for ((sid, id), q) in known {
            if inner.ledger.net_position_qty.contains_key(&id)
                || (cache.is_some() && net.get(&id).is_some_and(Decimal::is_zero))
            {
                inner
                    .ledger
                    .update_strategy_position_qty(sid, id, q, Decimal::ZERO);
            }
        }
        self.signals.refresh_positions(&inner.ledger);
        let inflight: HashSet<_> = pending.iter().map(|(cid, _)| *cid).collect();
        inner.amendments.retain(|cid, _| inflight.contains(cid));
        for (cid, entry) in pending {
            inner.ledger.insert_open_order(cid, entry);
        }
        for o in open_orders {
            let rem = o.remaining_qty.abs();
            if let Some(chain) = inner.amendments.get_mut(&o.client_order_id) {
                chain.confirmed.price = o.price;
                chain.confirmed.remaining_qty = rem;
                chain.confirmed.notional = rem * o.price.as_decimal();
                inner.publish_amend(&o.client_order_id);
                continue;
            }
            inner.ledger.insert_open_order(o.client_order_id, o.entry());
        }
    }

    /// An order created on another client has no local pre-trade reservation.
    /// Never overwrite an existing (possibly amended) reservation on an ACK.
    pub fn observe_accepted_order(&self, order: &OrderAny) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .ledger
            .open_order_notional
            .contains_key(&order.client_order_id())
        {
            return Ok(());
        }
        if let Some(mut row) = OpenOrderSnapshot::from_order(order) {
            row.strategy_id = None;
            if !row.reduce_only && row.price.raw() <= 0 {
                return Err(format!(
                    "Missing price for external order {}",
                    row.client_order_id
                ));
            }
            inner
                .ledger
                .insert_open_order(row.client_order_id, row.entry());
        }
        Ok(())
    }

    pub fn sync_from_cache(&self, cache: &Cache) {
        self.sync_cached_exposure(cache, None, None)
            .expect("unscoped cache sync has no live account preconditions");
    }

    /// Rebuild this account's risk reservations only after native reconciliation.
    pub fn sync_account_from_cache(
        &self,
        cache: &Cache,
        venue: &Venue,
        account: &AccountId,
    ) -> Result<(), String> {
        self.sync_cached_exposure(cache, Some(venue), Some(account))
    }

    fn sync_cached_exposure(
        &self,
        cache: &Cache,
        venue: Option<&Venue>,
        account: Option<&AccountId>,
    ) -> Result<(), String> {
        let mut totals = HashMap::new();
        for p in cache.positions_open_refs(venue, None, None, account, None) {
            if account.is_some() {
                let inst = cache.instrument(&p.instrument_id).ok_or_else(|| {
                    format!("Missing instrument for position {}", p.instrument_id)
                })?;
                // Spot inventory is already accounted for in the account balances.
                if !matches!(inst, InstrumentAny::CryptoPerpetual(_)) {
                    continue;
                }
            }
            let signed = match p.side {
                PositionSide::Long => p.quantity.as_decimal().abs(),
                PositionSide::Short => -p.quantity.as_decimal().abs(),
                _ => continue,
            };
            let px = cache
                .mark_price(&p.instrument_id)
                .map(|m| m.value.as_decimal())
                .or_else(|| {
                    cache.quote(&p.instrument_id).map(|q| {
                        (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
                    })
                })
                .unwrap_or(p.avg_px_open);
            totals
                .entry(p.instrument_id)
                .or_insert((Decimal::ZERO, px))
                .0 += signed;
        }
        let positions: Vec<_> = totals.into_iter().map(|(i, (q, p))| (i, q, p)).collect();
        let open_orders: Vec<_> = cache
            .orders_open_refs(venue, None, None, account, None)
            .into_iter()
            .filter_map(|order| OpenOrderSnapshot::from_order(&order))
            .collect();
        if account.is_some() {
            if positions
                .iter()
                .any(|(_, q, p)| !q.is_zero() && *p <= Decimal::ZERO)
            {
                return Err("Missing price for non-flat position".into());
            }
            if open_orders
                .iter()
                .any(|o| o.price.raw() <= 0 && !o.reduce_only)
            {
                return Err("Missing price for open order".into());
            }
        }
        self.reconcile_scoped_snapshot(&positions, &open_orders, Some(cache), venue, account);
        Ok(())
    }
}

fn utc_day_index() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() / SECS_PER_DAY)
}
fn effective_notional(o: &ProposedRiskOrder) -> Decimal {
    o.notional
        .unwrap_or_else(|| o.quantity.abs() * o.price.as_decimal())
}
fn check_batch_cross(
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
fn check_stp_decimal(
    ledger: &ExposureLedger,
    inst: InstrumentId,
    side: OrderSide,
    price: Decimal,
) -> Result<(), CommandError> {
    let conflict = match side {
        OrderSide::Buy => ledger
            .best_resting_sell(inst)
            .filter(|&ask| price >= ask.as_decimal())
            .map(|ask| ("Buy", "ask", ask)),
        OrderSide::Sell => ledger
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
fn check_market_exposure(
    cfg: &PersistedRiskConfig,
    ledger: &ExposureLedger,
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
fn check_strategy_limits(
    cfg: &PersistedRiskConfig,
    ledger: &ExposureLedger,
    sid: StrategyId,
    add_cnt: usize,
    add_ntl: Option<Decimal>,
) -> Result<(), CommandError> {
    let Some(s) = cfg.per_strategy.get(sid.as_str()) else {
        return Ok(());
    };
    if let Some(m) = s.max_open_orders
        && ledger.strategy_open_orders.get(&sid).copied().unwrap_or(0) + add_cnt > m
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
fn check_single_notional(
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
fn check_drawdown_breach(
    cfg: &PersistedRiskConfig,
    ledger: &mut ExposureLedger,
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
                format!("Drawdown {dd:.2}% breached max_drawdown_pct {m}%; trading auto-halted"),
            ));
        }
    }
    None
}
fn check_opening_price_and_spread(
    cfg: &PersistedRiskConfig,
    freshness_budget: Option<Duration>,
    checks: &[OpeningPriceCheck],
    book: &OrderBookFreshness,
) -> Result<(), CommandError> {
    if checks.iter().all(|c| c.reduce_only) {
        return Ok(());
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
        && u128::from(book.now_ns.saturating_sub(quote.ts_event.as_u64())) > b.as_nanos()
    {
        return Err(rerr("quote_stale", "Cached quote exceeds freshness budget"));
    }
    let max_spread = cfg.max_spread_bps.unwrap_or(DEFAULT_MAX_SPREAD_BPS);
    let spread_bps = (ask - bid) * Decimal::from(BPS_DENOMINATOR) / ((bid + ask) / Decimal::TWO);
    if spread_bps > Decimal::from(max_spread) {
        return Err(rerr(
            "spread_too_wide",
            format!("Quote spread {spread_bps:.1} bps exceeds max_spread_bps ({max_spread})"),
        ));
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
    Ok(())
}

fn build_status(inner: &GateInner, audit: Option<&AuditLog>) -> RiskStatus {
    let per_strategy: BTreeMap<_, _> = inner
        .config
        .per_strategy
        .iter()
        .map(|(sid, limit)| {
            let open_notional = StrategyId::new_checked(sid.as_str())
                .ok()
                .and_then(|id| inner.ledger.strategy_open_notional.get(&id))
                .copied()
                .unwrap_or(Decimal::ZERO);
            (
                sid.clone(),
                StrategyRiskStatus {
                    paused: limit.paused,
                    max_order_notional: limit.max_order_notional,
                    max_market_exposure: limit.max_market_exposure,
                    max_open_orders: limit.max_open_orders,
                    open_notional,
                },
            )
        })
        .collect();
    let c = &inner.config;
    RiskStatus {
        paused: inner.paused(),
        max_order_notional: c.max_order_notional,
        max_market_exposure: c.max_market_exposure,
        max_account_exposure: c.max_account_exposure,
        max_adverse_price_bps: Some(
            c.max_adverse_price_bps
                .unwrap_or(DEFAULT_MAX_ADVERSE_PRICE_BPS),
        ),
        max_spread_bps: Some(c.max_spread_bps.unwrap_or(DEFAULT_MAX_SPREAD_BPS)),
        max_daily_loss: c.max_daily_loss,
        max_drawdown_pct: c.max_drawdown_pct,
        max_open_orders: c.max_open_orders,
        max_order_submit_rate: c.max_order_submit_rate.clone(),
        max_cancel_rate: c.max_cancel_rate.clone(),
        open_orders_count: inner.ledger.open_orders_count,
        total_open_notional: inner.ledger.total_open_notional,
        current_equity: inner.ledger.current_equity,
        peak_equity: inner.ledger.peak_equity,
        day_start_equity: inner.ledger.day_start_equity,
        audit_dropped: audit.map_or(0, AuditLog::dropped_count),
        per_strategy,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_core::UnixNanos;
    use nautilus_model::types::Quantity;
    use std::sync::atomic::{AtomicBool, Ordering};
    use velo_storage::StrategyRiskLimit;

    #[derive(Debug, Default)]
    struct MockGate {
        open: AtomicBool,
    }
    impl OpeningGate for MockGate {
        fn close(&self) {
            self.open.store(false, Ordering::SeqCst);
        }
        fn open(&self) {
            self.open.store(true, Ordering::SeqCst);
        }
    }

    fn prop(
        cid: &str,
        inst: &str,
        sid: Option<&str>,
        side: OrderSide,
        px: &str,
        qty: &str,
        reduce_only: bool,
    ) -> ProposedRiskOrder {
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
    fn restart_uses_first_equity_and_only_restores_operator_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("risk.json");
        let store = Arc::new(RiskConfigStore::new(&path));
        std::fs::write(&path, r#"{"max_daily_loss":"10","day_start_equity":"200","peak_equity":"300","day_utc_index":1}"#).unwrap();
        let gate = RiskAdmissionGate::with_store(store.clone(), None).unwrap();
        gate.on_equity_update(100.into());
        assert_eq!(gate.status().peak_equity, Some(100.into()));
        gate.on_equity_update(89.into());
        assert!(gate.is_paused());
        gate.configure(
            RiskLimitUpdate {
                max_open_orders: Some(3),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        assert!(gate.is_paused());
        assert!(!std::fs::read_to_string(&path).unwrap().contains("equity"));
        drop(gate);
        let reopened = RiskAdmissionGate::with_store(store, None).unwrap();
        reopened.on_equity_update(89.into());
        assert!(!reopened.is_paused());
        assert_eq!(reopened.status().day_start_equity, Some(89.into()));
        assert_eq!(reopened.status().max_open_orders, Some(3));
        reopened.on_equity_update(79.into());
        assert!(reopened.is_paused());
    }

    #[test]
    fn reset_watermarks_is_memory_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("risk.json");
        let gate =
            RiskAdmissionGate::with_store(Arc::new(RiskConfigStore::new(&path)), None).unwrap();
        gate.on_equity_update(100.into());
        gate.on_equity_update(94.into());
        std::fs::create_dir(&path).unwrap();
        let status = gate.reset_drawdown_watermarks().unwrap();
        assert_eq!(status.day_start_equity, Some(94.into()));
        assert_eq!(status.peak_equity, Some(94.into()));
    }

    fn test_book(id: InstrumentId, bid: &str, ask: &str) -> OrderBookFreshness {
        OrderBookFreshness::healthy(
            Some(QuoteTick::new(
                id,
                Price::from(bid),
                Price::from(ask),
                Quantity::from("1"),
                Quantity::from("1"),
                UnixNanos::from(100),
                UnixNanos::from(100),
            )),
            100,
        )
    }

    #[test]
    fn reduce_only_amend_refreshes_resting_ask() {
        let gate = RiskAdmissionGate::in_memory();
        let inst = "BTC-USD-PERP.HYPERLIQUID";
        let buy = |cid, price| {
            prop(
                cid,
                inst,
                Some("STRAT-1"),
                OrderSide::Buy,
                price,
                "1",
                false,
            )
        };
        let entry = buy("A", "99");
        gate.admit(std::slice::from_ref(&entry)).unwrap();
        gate.on_order_filled(
            &entry.client_order_id,
            entry.instrument_id,
            entry.side,
            1.into(),
            99.into(),
            true,
        );
        let ask = prop(
            "EXIT",
            inst,
            Some("STRAT-1"),
            OrderSide::Sell,
            "105",
            "1",
            true,
        );
        let cid = ask.client_order_id;
        gate.admit(&[ask]).unwrap();
        assert_eq!(
            gate.admit(&[buy("B", "105")]).unwrap_err().code,
            "self_trade_prevented"
        );
        let amended = Some(Price::from("101"));
        let command = UUID4::new();
        gate.admit_amend(&cid, amended, None, None).unwrap();
        gate.bind_amend(&cid, command);
        gate.on_order_updated(&cid, Some(command), amended, Some(1.into()));
        let result = gate.admit(&[buy("C", "102")]);
        assert!(
            matches!(result,Err(ref e) if e.code == "self_trade_prevented"),
            "buy 102 against updated ask 101: {result:?}"
        );
    }

    #[test]
    fn account_exposure_reflects_current_price() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_account_exposure: Some(35.into()),
            ..Default::default()
        })
        .unwrap();
        let inst = "BTC-USD-PERP.HYPERLIQUID";
        let buy = |cid, price| {
            prop(
                cid,
                inst,
                Some("STRAT-1"),
                OrderSide::Buy,
                price,
                "1",
                false,
            )
        };
        let entry = buy("A", "10");
        gate.admit(std::slice::from_ref(&entry)).unwrap();
        gate.on_order_filled(
            &entry.client_order_id,
            entry.instrument_id,
            entry.side,
            1.into(),
            10.into(),
            true,
        );
        let check = OpeningPriceCheck {
            instrument_id: entry.instrument_id,
            side: entry.side,
            quantity: 1.into(),
            worst_exec_price: 20.into(),
            reduce_only: false,
        };
        let book = test_book(entry.instrument_id, "19.99", "20.01");
        let result = gate.admit_with_price_guard(&[buy("B", "20")], &[check], Some(&book), 1);
        assert!(
            result.is_err(),
            "position 1 at midpoint 20 + new bid 20 vs limit 35, recorded exposure {}",
            gate.inner.lock().unwrap().ledger.account_exposure()
        );
    }

    #[test]
    fn amend_omitted_quantity_must_cover_cached_quantity() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_account_exposure: Some(100.into()),
            ..Default::default()
        })
        .unwrap();
        let a = prop(
            "A",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Buy,
            "10",
            "10",
            false,
        );
        let cid = a.client_order_id;
        let book = test_book(a.instrument_id, "10.99", "11.01");
        gate.admit(&[a]).unwrap();
        gate.admit_amend(&cid, None, Some(5.into()), Some(&book))
            .unwrap();
        gate.bind_amend(&cid, UUID4::new());
        // No update yet. The adapter fills omitted quantity from the cached order (10).
        let result = gate.admit_amend(&cid, Some(Price::from("11")), None, Some(&book));
        assert!(
            result.is_err(),
            "cached quantity * price = 110, gate reserved {}",
            gate.inner.lock().unwrap().ledger.account_exposure()
        );
    }

    #[test]
    fn replay_restart_earlier_day_enforces_daily_loss() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_daily_loss: Some(10.into()),
            ..Default::default()
        })
        .unwrap();
        gate.begin_simulation(100.into(), 3 * 86_400_000);
        gate.on_equity_at(80.into(), 3 * 86_400_000 + 1);
        assert!(gate.is_paused());
        gate.sync_from_snapshot(&[], &[]);
        let next = gate.clone();
        next.begin_simulation(100.into(), 86_400_000);
        assert!(!next.is_paused());
        next.sync_from_snapshot(&[], &[]);
        next.on_equity_at(85.into(), 86_400_001);
        assert!(
            next.is_paused(),
            "current equity = {:?}, expected 85",
            next.status().current_equity
        );
    }

    #[test]
    fn simulated_cancel_budget_ignores_clock_rewinds_and_resets_for_each_run() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_cancel_rate: Some("1/00:00:10".to_string()),
            ..Default::default()
        })
        .unwrap();
        gate.begin_simulation(100.into(), 1000);
        gate.admit_cancel(1).unwrap();
        gate.advance_simulation(10_999_000_000);
        assert!(gate.admit_cancel(1).is_err());
        gate.advance_simulation(1_000_000);
        assert!(gate.admit_cancel(1).is_err());
        gate.advance_simulation(11_000_000_000);
        gate.admit_cancel(1).unwrap();
        gate.begin_simulation(200.into(), 10);
        gate.admit_cancel(1).unwrap();
        assert_eq!(gate.status().peak_equity, Some(200.into()));
    }

    #[test]
    fn mark_revalues_all_owners_and_rejects_older_ticks() {
        let gate = RiskAdmissionGate::in_memory();
        let inst = "BTC-USD-PERP.HYPERLIQUID";
        let id = InstrumentId::from(inst);
        for (sid, cid) in [("STRAT-1", "A"), ("STRAT-2", "B")] {
            let o = prop(cid, inst, Some(sid), OrderSide::Buy, "10", "1", false);
            gate.admit(std::slice::from_ref(&o)).unwrap();
            gate.on_order_filled(&o.client_order_id, id, o.side, 1.into(), 10.into(), true);
        }
        gate.on_quote(&test_book(id, "19.99", "20.01").quote.unwrap());
        gate.on_mark(id, 7.into(), 80);
        let inner = gate.inner.lock().unwrap();
        assert_eq!(inner.ledger.account_exposure(), 40.into());
        for sid in ["STRAT-1", "STRAT-2"] {
            assert_eq!(
                inner.ledger.strategy_exposure(StrategyId::from(sid)),
                20.into()
            );
        }
    }

    #[test]
    fn queued_amend_rollback_preserves_newer_plan_and_original_reservation() {
        let gate = RiskAdmissionGate::in_memory();
        let a = prop(
            "A",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "10",
            "1",
            false,
        );
        let cid = a.client_order_id;
        assert_eq!(
            gate.admit(&[a.clone(), a.clone()]).unwrap_err().code,
            "duplicate_order"
        );
        assert_eq!(gate.status().open_orders_count, 0);
        gate.admit(std::slice::from_ref(&a)).unwrap();
        gate.admit_amend(&cid, None, Some(2.into()), None).unwrap();
        gate.admit_amend(&cid, None, Some(4.into()), None).unwrap();
        gate.withdraw_queued_amend(&cid);
        assert_eq!(gate.admit(&[a]).unwrap_err().code, "duplicate_order");
        assert_eq!(gate.status().total_open_notional, 40.into());
        gate.withdraw_queued_amend(&cid);
        assert_eq!(gate.status().total_open_notional, 10.into());
    }

    #[test]
    fn dispatch_rechecks_strategy_halt_but_allows_exits() {
        let gate = RiskAdmissionGate::in_memory();
        let mk = |cid, ro| {
            prop(
                cid,
                "BTC-USD-PERP.HYPERLIQUID",
                Some("STRAT-1"),
                OrderSide::Buy,
                "10",
                "1",
                ro,
            )
        };
        gate.admit(&[mk("A", false), mk("B", true)]).unwrap();
        let (open, exit) = (ClientOrderId::from("A"), ClientOrderId::from("B"));
        let epoch = gate.dispatch_epoch();
        assert!(gate.can_dispatch(&open, epoch));
        gate.set_strategy_paused("STRAT-1", true).unwrap();
        assert!(!gate.can_dispatch(&open, epoch));
        assert!(gate.can_dispatch(&exit, epoch));
        gate.set_paused_in_memory(true, None);
        assert!(gate.can_dispatch(&exit, epoch));
        assert!(!gate.config().paused);
        gate.set_strategy_paused("STRAT-1", false).unwrap();
        gate.set_paused(false, None).unwrap();
        assert!(!gate.can_dispatch(&open, epoch));
        assert!(gate.can_dispatch(&exit, epoch));
        let current = gate.dispatch_epoch();
        gate.set_paused(true, None).unwrap();
        gate.set_paused(false, None).unwrap();
        assert!(!gate.can_dispatch(&open, current));
        assert!(gate.can_dispatch(&open, gate.dispatch_epoch()));
    }

    #[test]
    fn replay_rate_refill_uses_event_time() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_order_submit_rate: Some("1/00:00:10".to_owned()),
            ..Default::default()
        })
        .unwrap();
        let order = |cid| {
            prop(
                cid,
                "BTC-USD-PERP.HYPERLIQUID",
                None,
                OrderSide::Buy,
                "10",
                "1",
                false,
            )
        };
        gate.begin_simulation(100.into(), 1000);
        gate.admit(&[order("A")]).unwrap();
        gate.release(&order("A").client_order_id);
        assert!(gate.admit(&[order("B")]).is_err());
        gate.advance_simulation(21_000_000_000);
        gate.admit(&[order("B")])
            .expect("20 simulated seconds elapsed");
    }

    #[test]
    fn flat_after_unattributed_round_trip() {
        let mut cfg = PersistedRiskConfig::default();
        cfg.per_strategy.insert(
            "STRAT-1".into(),
            StrategyRiskLimit {
                max_market_exposure: Some(100.into()),
                ..Default::default()
            },
        );
        let gate = RiskAdmissionGate::in_memory_with_config(cfg).unwrap();
        let inst = "BTC-USD-PERP.HYPERLIQUID";
        let id = InstrumentId::from(inst);
        gate.on_order_filled(
            &ClientOrderId::from("X1"),
            id,
            OrderSide::Buy,
            1.into(),
            10.into(),
            true,
        );
        gate.on_order_filled(
            &ClientOrderId::from("X2"),
            id,
            OrderSide::Sell,
            1.into(),
            10.into(),
            true,
        );
        assert_eq!(
            gate.inner.lock().unwrap().ledger.account_exposure(),
            Decimal::ZERO
        );
        gate.admit(&[prop(
            "A",
            inst,
            Some("STRAT-1"),
            OrderSide::Buy,
            "10",
            "1",
            false,
        )])
        .unwrap();
    }

    #[test]
    fn enforces_halt_daily_loss_and_drawdown_auto_halt() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_daily_loss: Some(Decimal::from(500)),
            max_drawdown_pct: Some(Decimal::from(10)),
            ..PersistedRiskConfig::default()
        })
        .unwrap();
        let og = Arc::new(MockGate::default());
        gate.register_opening_gate(og.clone());
        assert!(og.open.load(Ordering::SeqCst));

        gate.on_equity_update(Decimal::from(10_000));
        gate.admit(&[prop(
            "O1",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "50000",
            "0.01",
            false,
        )])
        .unwrap();
        gate.on_order_canceled(&ClientOrderId::from("O1"));

        // Daily loss of 600 >= 500 triggers auto-halt + closes opening gate.
        gate.on_equity_update(Decimal::from(9_400));
        assert!(gate.is_paused());
        assert!(!og.open.load(Ordering::SeqCst));
        let err = gate
            .admit(&[prop(
                "O2",
                "BTC-USD-PERP.HYPERLIQUID",
                None,
                OrderSide::Buy,
                "50000",
                "0.01",
                false,
            )])
            .unwrap_err();
        assert_eq!(err.code, "risk_breach_halted");
        assert!(gate.is_paused());
        assert!(!og.open.load(Ordering::SeqCst));

        // reduce_only still allowed when halted.
        gate.admit(&[prop(
            "O3",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Sell,
            "50000",
            "0.01",
            true,
        )])
        .unwrap();
    }

    #[test]
    fn pending_amendments_reserve_peak_until_rejected_or_confirmed() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_account_exposure: Some(100.into()),
            ..Default::default()
        })
        .unwrap();
        let order = |cid| {
            prop(
                cid,
                "BTC-USD-PERP.HYPERLIQUID",
                None,
                OrderSide::Buy,
                "10",
                "4",
                false,
            )
        };
        let a = order("A");
        let cid = a.client_order_id;
        gate.admit(std::slice::from_ref(&a)).unwrap();
        let amend = |q: i64| {
            let id = UUID4::new();
            gate.admit_amend(&cid, None, Some(q.into()), None).unwrap();
            gate.bind_amend(&cid, id);
            id
        };
        let id = amend(8);
        assert!(gate.admit(&[order("B")]).is_err());
        gate.reject_amend(&cid, Some(id));
        gate.admit(&[order("B")]).unwrap();
        gate.release(&order("B").client_order_id);
        let first = amend(8);
        let second = amend(5);
        let exposure = || gate.inner.lock().unwrap().ledger.account_exposure();
        assert_eq!(exposure(), Decimal::from(80));
        gate.on_order_filled(&cid, a.instrument_id, a.side, 1.into(), 10.into(), false);
        assert_eq!(exposure(), Decimal::from(80));
        gate.on_order_updated(&cid, Some(second), None, Some(4.into()));
        gate.on_order_updated(&cid, Some(first), None, Some(7.into()));
        assert_eq!(exposure(), Decimal::from(50));
        gate.on_order_canceled(&cid);
        assert_eq!(exposure(), Decimal::TEN);
    }

    #[test]
    fn batch_final_book_is_order_independent_and_refuses_self_cross() {
        for reverse in [false, true] {
            let g = RiskAdmissionGate::in_memory();
            let inst = "BTC-USD-PERP.HYPERLIQUID";
            let bid = prop("B", inst, None, OrderSide::Buy, "99", "1", false);
            let ask = prop("A", inst, None, OrderSide::Sell, "101", "1", false);
            let legs = |px: &str| {
                let mut legs = [
                    (bid.client_order_id, Some(Price::from(px)), None),
                    (ask.client_order_id, Some(Price::from("104")), None),
                ];
                if reverse {
                    legs.reverse();
                }
                legs
            };
            g.admit(&[bid.clone(), ask.clone()]).unwrap();
            assert_eq!(
                g.admit_batch_amend(&legs("105"), None).unwrap_err().code,
                "self_trade_prevented"
            );
            assert_eq!(
                g.inner.lock().unwrap().ledger.account_exposure(),
                Decimal::from(200)
            );
            g.admit_batch_amend(&legs("102"), None).unwrap();
            assert_eq!(
                g.inner.lock().unwrap().ledger.account_exposure(),
                Decimal::from(206)
            );
            g.reject_amend(&bid.client_order_id, None);
            assert_eq!(
                g.inner.lock().unwrap().ledger.account_exposure(),
                Decimal::from(203)
            );
        }
    }

    #[test]
    fn recovered_strategy_exposure_and_unknown_ownership_are_not_zero() {
        let mut cfg = PersistedRiskConfig::default();
        cfg.per_strategy.insert(
            "STRAT-1".into(),
            StrategyRiskLimit {
                max_market_exposure: Some(100.into()),
                ..Default::default()
            },
        );
        let gate = RiskAdmissionGate::in_memory_with_config(cfg.clone()).unwrap();
        let inst = "BTC-USD-PERP.HYPERLIQUID";
        let order = |cid, qty| prop(cid, inst, Some("STRAT-1"), OrderSide::Buy, "40", qty, false);
        let filled = order("A", "2");
        let id = filled.instrument_id;
        gate.admit(std::slice::from_ref(&filled)).unwrap();
        gate.on_order_filled(
            &filled.client_order_id,
            id,
            OrderSide::Buy,
            2.into(),
            40.into(),
            true,
        );
        let snapshot = [(id, 2.into(), 40.into())];
        for _ in 0..2 {
            assert_eq!(
                gate.admit(&[order("B", "1")]).unwrap_err().code,
                "risk_limit_exceeded"
            );
            gate.sync_from_snapshot(&snapshot, &[]);
        }
        let cold = RiskAdmissionGate::in_memory_with_config(cfg).unwrap();
        cold.sync_from_snapshot(&snapshot, &[]);
        assert_eq!(
            cold.admit(&[order("C", "1")]).unwrap_err().code,
            "strategy_position_unattributed"
        );
    }

    #[test]
    fn enforces_stp_open_orders_exposure_and_per_strategy_limits() {
        let mut cfg = PersistedRiskConfig {
            max_order_notional: Some(Decimal::from(2_000)),
            max_market_exposure: Some(Decimal::from(3_000)),
            max_open_orders: Some(3),
            ..PersistedRiskConfig::default()
        };
        cfg.per_strategy.insert(
            "STRAT-1".to_owned(),
            StrategyRiskLimit {
                paused: false,
                max_order_notional: Some(Decimal::from(1_000)),
                max_market_exposure: Some(Decimal::from(1_500)),
                max_open_orders: Some(2),
            },
        );
        let gate = RiskAdmissionGate::in_memory_with_config(cfg).unwrap();

        // Resting Buy @ 50000, qty 0.02 -> 1000 notional
        gate.admit(&[prop(
            "B1",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Buy,
            "50000",
            "0.02",
            false,
        )])
        .unwrap();

        // Local STP: Sell @ 50000 crosses resting Buy @ 50000 -> rejected!
        let stp_err = gate
            .admit(&[prop(
                "S_CROSS",
                "BTC-USD-PERP.HYPERLIQUID",
                Some("STRAT-1"),
                OrderSide::Sell,
                "50000",
                "0.01",
                false,
            )])
            .unwrap_err();
        assert_eq!(stp_err.code, "self_trade_prevented");

        // Non-crossing Sell @ 50100, qty 0.01 -> 501 notional -> exceeds STRAT-1 max_market_exposure (1000 + 501 > 1500)
        let strat_err = gate
            .admit(&[prop(
                "S_EXP",
                "BTC-USD-PERP.HYPERLIQUID",
                Some("STRAT-1"),
                OrderSide::Sell,
                "50100",
                "0.01",
                false,
            )])
            .unwrap_err();
        assert_eq!(strat_err.code, "risk_limit_exceeded");

        // Fill B1 partially and cancel remainder -> O(1) exposure transfers to position then shrinks
        gate.on_order_filled(
            &ClientOrderId::from("B1"),
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            OrderSide::Buy,
            Decimal::from_str_exact("0.01").unwrap(),
            Decimal::from(50_000),
            false,
        );
        assert_eq!(gate.status().open_orders_count, 1);
        gate.on_order_canceled(&ClientOrderId::from("B1"));
        assert_eq!(gate.status().open_orders_count, 0);
        assert_eq!(gate.status().total_open_notional, Decimal::ZERO);
    }

    #[test]
    fn rejects_wide_missing_and_expired_books_without_reservation() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_spread_bps: Some(200),
            ..Default::default()
        })
        .unwrap();
        let p = prop(
            "OPEN",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "90",
            "1",
            false,
        );
        let q = QuoteTick::new(
            p.instrument_id,
            Price::from("90"),
            Price::from("110"),
            Quantity::from("1"),
            Quantity::from("1"),
            UnixNanos::from(100),
            UnixNanos::from(100),
        );
        let check = OpeningPriceCheck {
            instrument_id: p.instrument_id,
            side: p.side,
            quantity: p.quantity,
            worst_exec_price: 90.into(),
            reduce_only: false,
        };
        for (quote, ts, code) in [
            (Some(q), 100, "spread_too_wide"),
            (None, 100, "quote_unavailable"),
            (Some(q), 50_000_000_000, "quote_stale"),
            (Some(q), 99, "quote_invalid"),
        ] {
            let book = OrderBookFreshness::healthy(quote, ts);
            let err = gate
                .admit_with_price_guard(
                    std::slice::from_ref(&p),
                    std::slice::from_ref(&check),
                    Some(&book),
                    1,
                )
                .unwrap_err();
            assert_eq!(err.code, code);
            assert_eq!(gate.status().open_orders_count, 0);
        }
    }

    #[test]
    fn enforces_price_guard_spread_and_independent_submit_cancel_rates() {
        let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
            max_adverse_price_bps: Some(100),
            max_spread_bps: Some(50),
            max_order_submit_rate: Some("2/00:00:10".to_owned()),
            max_cancel_rate: Some("1/00:00:10".to_owned()),
            ..PersistedRiskConfig::default()
        })
        .unwrap();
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
        let p = prop(
            "L1",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "52000",
            "0.01",
            false,
        );
        let bad_px = OpeningPriceCheck {
            instrument_id: p.instrument_id,
            side: OrderSide::Buy,
            quantity: p.quantity,
            worst_exec_price: Decimal::from(52_000),
            reduce_only: false,
        };
        assert_eq!(
            gate.admit_with_price_guard(&[p], &[bad_px], Some(&book), 1)
                .unwrap_err()
                .code,
            "adverse_price_deviation"
        );

        // Submit rate limit: 2 allowed, 3rd denied
        gate.admit(&[prop(
            "R1",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "49000",
            "0.01",
            false,
        )])
        .unwrap();
        gate.admit(&[prop(
            "R2",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "48000",
            "0.01",
            false,
        )])
        .unwrap();
        assert_eq!(
            gate.admit(&[prop(
                "R3",
                "BTC-USD-PERP.HYPERLIQUID",
                None,
                OrderSide::Buy,
                "47000",
                "0.01",
                false
            )])
            .unwrap_err()
            .code,
            "order_denied"
        );

        // Independent cancel rate limit: 1 allowed, 2nd rate-limited
        gate.admit_cancel(1).unwrap();
        assert_eq!(
            gate.admit_cancel(1).unwrap_err().code,
            "cancel_rate_limited"
        );
    }

    #[test]
    fn reduce_only_exempt_from_open_order_caps_and_submit_rate_limit() {
        let mut cfg = PersistedRiskConfig {
            max_open_orders: Some(1),
            max_order_submit_rate: Some("1/00:00:10".to_owned()),
            ..PersistedRiskConfig::default()
        };
        cfg.per_strategy.insert(
            "STRAT-1".to_owned(),
            StrategyRiskLimit {
                paused: false,
                max_order_notional: None,
                max_market_exposure: None,
                max_open_orders: Some(1),
            },
        );
        let gate = RiskAdmissionGate::in_memory_with_config(cfg).unwrap();
        gate.admit(&[prop(
            "O1",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Buy,
            "50000",
            "0.01",
            false,
        )])
        .unwrap();
        assert_eq!(
            gate.admit(&[prop(
                "O2",
                "BTC-USD-PERP.HYPERLIQUID",
                Some("STRAT-1"),
                OrderSide::Buy,
                "49000",
                "0.01",
                false
            )])
            .unwrap_err()
            .code,
            "risk_limit_exceeded",
        );
        // reduce_only close/SL must always pass even when open order cap & submit rate are exhausted.
        gate.admit(&[prop(
            "EXIT1",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Sell,
            "50000",
            "0.01",
            true,
        )])
        .unwrap();
        gate.admit(&[prop(
            "EXIT2",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-1"),
            OrderSide::Sell,
            "49500",
            "0.01",
            true,
        )])
        .unwrap();
        // reduce_only orders must NOT consume open_orders_count quota.
        assert_eq!(gate.status().open_orders_count, 1);
    }

    #[test]
    fn strategy_position_exposure_batch_amend_stp_and_drawdown_reset() {
        let mut cfg = PersistedRiskConfig {
            max_daily_loss: Some(Decimal::from(100)),
            ..PersistedRiskConfig::default()
        };
        cfg.per_strategy.insert(
            "STRAT-MM".to_owned(),
            StrategyRiskLimit {
                paused: false,
                max_order_notional: None,
                max_market_exposure: Some(Decimal::from(600)),
                max_open_orders: None,
            },
        );
        let gate = RiskAdmissionGate::in_memory_with_config(cfg).unwrap();
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // Reject account-only flags with --strategy
        assert_eq!(
            gate.configure(
                RiskLimitUpdate {
                    strategy: Some("STRAT-MM".into()),
                    max_daily_loss: Some(Decimal::from(50)),
                    ..Default::default()
                },
                None
            )
            .unwrap_err()
            .code,
            "invalid_argument",
        );

        // Filled strategy position counts toward StrategyRiskLimit.max_market_exposure
        gate.admit(&[prop(
            "F1",
            "BTC-USD-PERP.HYPERLIQUID",
            Some("STRAT-MM"),
            OrderSide::Buy,
            "50000",
            "0.01",
            false,
        )])
        .unwrap();
        gate.on_order_filled(
            &ClientOrderId::from("F1"),
            btc,
            OrderSide::Buy,
            Decimal::new(1, 2),
            Decimal::from(50_000),
            true,
        );
        // Existing filled position = $500; another $200 opening order exceeds $600 strategy exposure cap.
        assert_eq!(
            gate.admit(&[prop(
                "F2",
                "BTC-USD-PERP.HYPERLIQUID",
                Some("STRAT-MM"),
                OrderSide::Buy,
                "50000",
                "0.004",
                false
            )])
            .unwrap_err()
            .code,
            "risk_limit_exceeded",
        );

        // Simultaneous bid+ask upward shift via admit_batch_amend must NOT false-trip STP against old ask!
        let gate2 = RiskAdmissionGate::in_memory();
        gate2
            .admit(&[
                prop(
                    "BID1",
                    "BTC-USD-PERP.HYPERLIQUID",
                    Some("STRAT-MM"),
                    OrderSide::Buy,
                    "50000",
                    "0.01",
                    false,
                ),
                prop(
                    "ASK1",
                    "BTC-USD-PERP.HYPERLIQUID",
                    Some("STRAT-MM"),
                    OrderSide::Sell,
                    "50100",
                    "0.01",
                    false,
                ),
            ])
            .unwrap();
        // Shift bid to 50150 (above OLD ask 50100) and ask to 50250 simultaneously -> valid non-crossing post-batch book!
        gate2
            .admit_batch_amend(
                &[
                    (
                        ClientOrderId::from("BID1"),
                        Some(Price::from("50150")),
                        None,
                    ),
                    (
                        ClientOrderId::from("ASK1"),
                        Some(Price::from("50250")),
                        None,
                    ),
                ],
                None,
            )
            .unwrap();
        // Genuinely crossing post-batch legs (bid 50300 >= ask 50250) -> rejected!
        assert_eq!(
            gate2
                .admit_batch_amend(
                    &[
                        (
                            ClientOrderId::from("BID1"),
                            Some(Price::from("50300")),
                            None
                        ),
                        (
                            ClientOrderId::from("ASK1"),
                            Some(Price::from("50250")),
                            None
                        ),
                    ],
                    None
                )
                .unwrap_err()
                .code,
            "self_trade_prevented",
        );

        // Drawdown auto-halt -> reset_drawdown_watermarks -> resume allows new orders cleanly
        gate.on_equity_update(Decimal::from(1_000));
        gate.on_equity_update(Decimal::from(850));
        assert_eq!(
            gate.admit(&[prop(
                "D1",
                "BTC-USD-PERP.HYPERLIQUID",
                None,
                OrderSide::Buy,
                "50000",
                "0.001",
                false
            )])
            .unwrap_err()
            .code,
            "risk_breach_halted",
        );
        assert!(gate.is_paused());
        gate.reset_drawdown_watermarks().unwrap();
        gate.set_paused(false, None).unwrap();
        gate.admit(&[prop(
            "D2",
            "BTC-USD-PERP.HYPERLIQUID",
            None,
            OrderSide::Buy,
            "50000",
            "0.001",
            false,
        )])
        .unwrap();
    }
}

#[test]
fn equity_crosses_midnight_on_simulated_clock_and_halts_without_next_order() {
    let gate = RiskAdmissionGate::in_memory_with_config(PersistedRiskConfig {
        max_daily_loss: Some(Decimal::TEN),
        ..Default::default()
    })
    .unwrap();
    gate.on_equity_at(120.into(), 86_399_999);
    gate.on_equity_at(100.into(), 86_400_000);
    assert!(!gate.is_paused());
    gate.on_equity_at(85.into(), 86_400_001);
    assert!(gate.is_paused());
    assert_eq!(gate.inner.lock().unwrap().ledger.day_utc_index, Some(1));
    assert_eq!(gate.status().day_start_equity, Some(100.into()));
    gate.on_equity_at(84.into(), 86_400_002);
    assert_eq!(gate.inner.lock().unwrap().halt_epoch, 1);
}
