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
    data::{MarkPriceUpdate, QuoteTick},
    enums::{OrderSide, PositionSide, TimeInForce, TradingState},
    events::OrderFilled,
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, Venue},
    identifiers::{PositionId, TradeId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    position::Position,
    types::Price,
};
use nautilus_risk::engine::RiskEngine;
use rust_decimal::Decimal;
use velo_command::protocol::{
    CommandError, DEFAULT_MAX_ADVERSE_PRICE_BPS, DEFAULT_MAX_SPREAD_BPS, RiskStatus,
    StrategyRiskStatus,
};
use velo_storage::risk_config::StrategyRiskState;
use velo_storage::{AuditEvent, AuditLog, AuditRecord, PersistedRiskConfig, RiskConfigStore};

use crate::params::{
    DEFAULT_MARKET_ORDER_SLIPPAGE_BPS, PARAMS_ORDER_SLIPPAGE_BPS, approved_order_price,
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
    /// Retire this run's unsent openings independently of other strategies.
    fn set_strategy_paused(&self, _strategy: &str, _paused: bool) {}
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
            strategy_id: (!o.strategy_id().is_external() && !o.init_event().reconciliation)
                .then(|| o.strategy_id()),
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
    pub min_liquidation_buffer_bps: Option<u32>,
    pub max_daily_loss: Option<Decimal>,
    pub max_consecutive_rejections: Option<u32>,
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
            && self.min_liquidation_buffer_bps.is_none()
            && self.max_daily_loss.is_none()
            && self.max_consecutive_rejections.is_none()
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

/// Keep only a verified prefix of native events. No position quantities are
/// accumulated from order events. A cold rebuild verifies the entire prefix.
#[derive(Default)]
struct OwnerProof {
    prefix: Option<(ClientOrderId, usize, TradeId, bool)>,
}
impl OwnerProof {
    fn verify(&mut self, cache: &Cache, p: &Position) -> bool {
        let Some(first) = p.events.first() else {
            return false;
        };
        if p.strategy_id.is_external() || first.client_order_id != p.opening_order_id {
            return false;
        }
        let (start, valid) = self
            .prefix
            .filter(|(cid, n, trade, _)| {
                *cid == p.opening_order_id
                    && p.events.get(*n - 1).is_some_and(|e| e.trade_id == *trade)
            })
            .map_or((0, true), |(_, n, _, ok)| (n, ok));
        let ok = valid
            && p.events[start..].iter().all(|e| {
                e.strategy_id == p.strategy_id
                    && e.account_id == p.account_id
                    && e.instrument_id == p.instrument_id
                    && cache.order(&e.client_order_id).is_some_and(|order| {
                        order.account_id() == Some(p.account_id)
                            && order.strategy_id() == p.strategy_id
                            && order.instrument_id() == p.instrument_id
                            && !order.init_event().reconciliation
                    })
            });
        self.prefix = Some((
            p.opening_order_id,
            p.events.len(),
            p.events.last().unwrap().trade_id,
            ok,
        ));
        ok
    }
}

pub fn verified_position_owner(cache: &Cache, p: &Position) -> bool {
    OwnerProof::default().verify(cache, p)
}

mod checkpoint;
mod liquidation;
mod reserve;
mod strategy;
mod valuation;
use reserve::OpenOrderReserve;

/// Rebuildable projection of Cache, plus the session's equity watermarks.
#[derive(Default)]
struct ExposureView {
    reserve: OpenOrderReserve,
    owners: HashMap<InstrumentId, HashMap<PositionId, OwnerProof>>,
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
    account_sample_ms: u64,
    // Unlike a market tick, a later execution changes the cash/position basis.
    last_fill_ms: u64,
    last_valuation_ms: u64,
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

impl ExposureView {
    fn refresh_ownership(&mut self, id: InstrumentId) {
        // Only the completed projection can tell a true close from two
        // strategies offsetting one another in the same instrument.
        if !self.net_position_qty.contains_key(&id) && !self.holders.contains_key(&id) {
            self.position_mark_px.remove(&id);
        }
        if self.net_position_qty.get(&id).copied().unwrap_or_default()
            == self.attributed_qty.get(&id).copied().unwrap_or_default()
        {
            self.unattributed.remove(&id);
        } else {
            self.unattributed.insert(id);
        }
    }
    fn update_position_qty(&mut self, id: InstrumentId, new_signed_qty: Decimal, ref_px: Decimal) {
        let prev = self.position_notional.remove(&id).unwrap_or(Decimal::ZERO);
        self.total_position_notional = (self.total_position_notional - prev).max(Decimal::ZERO);
        let px = if ref_px > Decimal::ZERO {
            self.position_mark_px.insert(id, ref_px);
            ref_px
        } else {
            self.position_mark_px
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO)
        };
        if new_signed_qty.is_zero() {
            self.net_position_qty.remove(&id);
            return;
        }
        self.net_position_qty.insert(id, new_signed_qty);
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
        if let Some(qty) = qty {
            let value = qty.abs() * px;
            let prev = self.position_notional.insert(id, value).unwrap_or_default();
            self.total_position_notional += value - prev;
        }
        true
    }

    fn mark_market(&mut self, id: InstrumentId, px: Decimal, ts: u64) -> bool {
        if !self.mark_account(id, px, ts) {
            return false;
        }
        // Admission-only quotes may refresh exposure but cannot consume a
        // price move before it is delivered to the equity sampler.
        self.position_mark_px.insert(id, px);
        if let Some(owners) = self.holders.get(&id) {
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
        true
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
                .reserve
                .strategy_open_notional
                .get(&sid)
                .copied()
                .unwrap_or(Decimal::ZERO)
    }

    fn market_exposure(&self, id: InstrumentId) -> Decimal {
        self.position_notional
            .get(&id)
            .copied()
            .unwrap_or(Decimal::ZERO)
            + self
                .reserve
                .market_open_notional
                .get(&id)
                .copied()
                .unwrap_or(Decimal::ZERO)
    }
    fn account_exposure(&self) -> Decimal {
        self.total_position_notional + self.reserve.total_open_notional
    }
    fn clear_orders_and_positions(&mut self) {
        *self = Self {
            account_sample_ms: self.account_sample_ms,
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

    fn refill(&mut self, simulated_ns: Option<u64>) {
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
    }

    fn reconfigure(current: &mut Option<Self>, next: Option<Self>, simulated_ns: Option<u64>) {
        if let (Some(active), Some(limit)) = (current.as_mut(), &next) {
            // Settle elapsed time at the old rate. Raising the limit changes
            // future refill only, and lowering it caps the remaining balance.
            active.refill(simulated_ns);
            active.capacity = limit.capacity;
            active.refill_per_sec = limit.refill_per_sec;
            active.tokens = active.tokens.min(active.capacity);
        } else {
            *current = next;
        }
    }

    fn try_consume(&mut self, cost: usize, simulated_ns: Option<u64>) -> bool {
        self.refill(simulated_ns);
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
    dispatch_epoch: u64,
    strategy_resume_epoch: HashMap<StrategyId, u64>,
    breach: Option<CommandError>,
    strategy_state: BTreeMap<String, StrategyRiskState>,
    pending_decisions: HashMap<ClientOrderId, StrategyId>,
    liquidation: liquidation::LiquidationGuard,
    awaiting_equity: bool,
    persistence_error: Option<CommandError>,
    shutting_down: bool,
    session_paused: bool,
    config: PersistedRiskConfig,
    ledger: ExposureView,
    submit_limiter: Option<TokenBucketLimiter>,
    cancel_limiter: Option<TokenBucketLimiter>,
    opening_gates: Vec<Arc<dyn OpeningGate>>,
    price_freshness_budget: Option<Duration>,
    reconcile_blocking: bool,
}

impl GateInner {
    fn invalidate_openings(&mut self) {
        self.dispatch_epoch += 1;
        self.halt_epoch = self.dispatch_epoch;
        self.strategy_resume_epoch.clear();
    }

    // Resume permits new orders only. Invalidate the affected strategy's
    // unsent commands without disturbing a sibling's backtest queue.
    fn invalidate_resumed_strategies(
        &mut self,
        candidate: &PersistedRiskConfig,
        resume: Option<&str>,
    ) {
        for sid in self.config.per_strategy.keys() {
            if (resume == Some(sid.as_str()) || !candidate.per_strategy.contains_key(sid))
                && self.strategy_paused(sid)
                && let Ok(id) = StrategyId::new_checked(sid.as_str())
            {
                self.dispatch_epoch += 1;
                self.strategy_resume_epoch.insert(id, self.dispatch_epoch);
            }
        }
    }
    fn paused(&self) -> bool {
        self.config.paused
            || self.session_paused
            || self.breach.is_some()
            || self.persistence_error.is_some()
    }
    fn recovering(&self) -> bool {
        self.awaiting_equity || self.reconcile_blocking || self.shutting_down
    }
    fn publish_amend(&mut self, cid: &ClientOrderId) {
        let chain = &self.amendments[cid];
        let reserve = chain.reserved();
        if chain.possible.is_empty() {
            self.amendments.remove(cid);
        }
        self.ledger.reserve.insert_open_order(*cid, reserve);
    }
    fn from_config(config: PersistedRiskConfig) -> Result<Self, String> {
        config.validate()?;
        let (submit_limiter, cancel_limiter) = parse_rate_limiters(&config)?;
        Ok(Self {
            amendments: HashMap::new(),
            halt_epoch: 0,
            dispatch_epoch: 0,
            strategy_resume_epoch: HashMap::new(),
            breach: None,
            strategy_state: BTreeMap::new(),
            pending_decisions: HashMap::new(),
            liquidation: Default::default(),
            awaiting_equity: false,
            persistence_error: None,
            shutting_down: false,
            session_paused: false,
            config,
            ledger: ExposureView::default(),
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
        if self.paused() || self.recovering() || !self.liquidation.clear() {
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
    // Shared with the node's account/order handlers and ordered ingress.
    state_version: Arc<AtomicU64>,
    global_event_sync: AtomicBool,
    has_positions: AtomicBool,
    simulation_ns: AtomicU64,
}

impl GateSignals {
    fn simulated_time(&self) -> Option<u64> {
        self.simulation_ns.load(Ordering::Relaxed).checked_sub(1)
    }
    fn refresh_positions(&self, ledger: &ExposureView) {
        self.has_positions.store(
            !ledger.net_position_qty.is_empty() || !ledger.holders.is_empty(),
            Ordering::Release,
        );
    }
}

/// Thread-safe incremental risk admission gate shared across Live, Paper and Backtest.
#[derive(Clone)]
pub struct VeloRiskGuard {
    inner: Arc<Mutex<GateInner>>,
    persist_lock: Arc<Mutex<()>>,
    signals: Arc<GateSignals>,
    store: Option<Arc<RiskConfigStore>>,
    writer: Option<Arc<checkpoint::RiskWriter>>,
    audit: Option<Arc<AuditLog>>,
}

impl fmt::Debug for VeloRiskGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VeloRiskGuard")
            .field("has_store", &self.store.is_some())
            .field("has_audit", &self.audit.is_some())
            .finish()
    }
}

impl VeloRiskGuard {
    #[must_use]
    pub fn in_memory() -> Self {
        Self::in_memory_with_config(PersistedRiskConfig::default())
            .expect("default risk config must be valid")
    }
    pub fn in_memory_with_config(config: PersistedRiskConfig) -> Result<Self, String> {
        let gate = Self {
            inner: Arc::new(Mutex::new(GateInner::from_config(config)?)),
            persist_lock: Arc::new(Mutex::new(())),
            signals: Arc::default(),
            store: None,
            writer: None,
            audit: None,
        };
        gate.refresh_strategy_limits(&mut gate.inner.lock().unwrap(), None);
        Ok(gate)
    }
    pub fn with_store(
        store: Arc<RiskConfigStore>,
        audit: Option<Arc<AuditLog>>,
    ) -> anyhow::Result<Self> {
        let mut inner = GateInner::from_config(store.load()?).map_err(anyhow::Error::msg)?;
        inner.restore_checkpoint(&store)?;
        let inner = Arc::new(Mutex::new(inner));
        let signals = Arc::new(GateSignals::default());
        let writer = checkpoint::RiskWriter::start(
            store.clone(),
            inner.clone(),
            signals.state_version.clone(),
            audit.clone(),
        )?;
        let gate = Self {
            inner,
            persist_lock: Arc::new(Mutex::new(())),
            signals,
            store: Some(store),
            writer: Some(Arc::new(writer)),
            audit,
        };
        gate.refresh_strategy_limits(&mut gate.inner.lock().unwrap(), None);
        Ok(gate)
    }
    #[must_use]
    pub fn with_audit_log(mut self, audit: Arc<AuditLog>) -> Self {
        self.audit = Some(audit);
        self
    }
    #[must_use]
    pub fn state_version(&self) -> Arc<AtomicU64> {
        self.signals.state_version.clone()
    }

    // Publish under the projection lock. The host verifies the revision
    // before and after reading, including concurrent configuration updates.
    fn publish_change(&self) {
        self.signals.state_version.fetch_add(1, Ordering::Release);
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
        resume_strategy: Option<&str>,
        f: impl FnOnce(&mut PersistedRiskConfig) -> Result<(), CommandError>,
    ) -> Result<RiskStatus, CommandError> {
        let _persist_guard = self.persist_lock.lock().unwrap();
        let (mut candidate, limiters, epoch) = {
            let inner = self.inner.lock().unwrap();
            let mut candidate = inner.config.clone();
            f(&mut candidate)?;
            if sync_gates && !candidate.paused || resume_strategy.is_some() {
                if let Some(err) = &inner.persistence_error {
                    return Err(err.clone());
                }
                if inner.recovering() {
                    return Err(rerr(
                        "recovery_in_progress",
                        "Verify the account before resuming trading",
                    ));
                }
                if let Some(sid) = resume_strategy {
                    inner.check_strategy_resume(sid)?;
                } else if let Some((_, detail)) = check_drawdown_breach(&candidate, &inner.ledger) {
                    return Err(rerr("risk_breach_halted", detail));
                }
            }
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
        if let Some(store) = &self.store
            && self.signals.simulated_time().is_none()
        {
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
                    inner.invalidate_openings();
                }
                inner.session_paused = false;
                if !candidate.paused && !inner.recovering() {
                    inner.breach = None;
                }
            }
            inner.invalidate_resumed_strategies(&candidate, resume_strategy);
            // Removed limits also release the run, but cannot resurrect leases
            // issued before the pause.
            for sid in inner.config.per_strategy.keys() {
                if !candidate.per_strategy.contains_key(sid) && inner.strategy_paused(sid) {
                    for gate in &inner.opening_gates {
                        gate.set_strategy_paused(sid, false);
                    }
                }
            }
            inner.config = candidate;
            inner.refresh_liquidation_buffer();
            self.refresh_strategy_limits(&mut inner, resume_strategy);
            for sid in inner.config.per_strategy.keys() {
                inner.sync_strategy_gate(sid);
            }
            if inner.breach.is_none() {
                let _ = self.maybe_drawdown_halt(&mut inner);
            }
            self.publish_change();
            if let Some((sub, can)) = limiters {
                // Orders may have consumed tokens while persistence was in progress.
                let now = self.signals.simulated_time();
                TokenBucketLimiter::reconfigure(&mut inner.submit_limiter, sub, now);
                TokenBucketLimiter::reconfigure(&mut inner.cancel_limiter, can, now);
            }
            if sync_gates {
                inner.sync_gates();
            }
            build_status(&inner, self.audit.as_deref())
        };
        if let Some(re) = risk_engine {
            self.sync_to_risk_engine(re);
        }
        self.sync_checkpoint()?;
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
        let Some((_, detail)) = check_drawdown_breach(&inner.config, &inner.ledger) else {
            return Ok(());
        };
        inner.close_opening_gates();
        let err = rerr("risk_breach_halted", detail);
        if inner.breach.is_none() {
            inner.invalidate_openings();
            inner.breach = Some(err.clone());
            self.checkpoint_changed(inner);
            self.publish_change();
            self.audit_breach(&err, None);
        }
        Err(err)
    }

    pub fn register_opening_gate(&self, gate: Arc<dyn OpeningGate>) {
        let mut inner = self.inner.lock().unwrap();
        for sid in inner.config.per_strategy.keys() {
            gate.set_strategy_paused(sid, inner.strategy_paused(sid));
        }
        if inner.paused() || inner.recovering() || !inner.liquidation.clear() {
            gate.close();
        } else {
            gate.open();
        }
        inner.opening_gates.push(gate);
        inner.refresh_liquidation_buffer();
    }
    pub fn set_reconcile_blocking(&self, blocking: bool) {
        let mut i = self.inner.lock().unwrap();
        i.reconcile_blocking = blocking;
        self.publish_change();
        i.sync_gates();
    }
    #[must_use]
    pub fn reconcile_blocking(&self) -> bool {
        self.inner.lock().unwrap().recovering()
    }
    pub fn set_price_freshness_budget(&self, budget: Option<Duration>) {
        let mut inner = self.inner.lock().unwrap();
        inner.price_freshness_budget = budget;
        inner.refresh_liquidation_buffer();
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
            i.invalidate_openings();
            i.session_paused = paused;
            self.publish_change();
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
        self.mutate_config(risk_engine, false, true, None, |c| {
            c.paused = paused;
            Ok(())
        })
    }
    pub fn set_strategy_paused(
        &self,
        strategy_id: &str,
        paused: bool,
    ) -> Result<RiskStatus, CommandError> {
        self.mutate_config(None, false, false, (!paused).then_some(strategy_id), |c| {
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
        self.mutate_config(risk_engine, true, false, None, |c| {
            if let Some(sid) = u.strategy {
                if u.max_account_exposure.is_some()
                    || u.max_adverse_price_bps.is_some()
                    || u.max_spread_bps.is_some()
                    || u.max_drawdown_pct.is_some()
                    || u.min_liquidation_buffer_bps.is_some()
                    || u.max_order_submit_rate.is_some()
                    || u.max_cancel_rate.is_some()
                {
                    return Err(rerr(
                        "invalid_argument",
                        "Account-only limits cannot be set with --strategy",
                    ));
                }
                let e = c.per_strategy.entry(sid).or_default();
                e.max_order_notional = u.max_order_notional.or(e.max_order_notional);
                e.max_market_exposure = u.max_market_exposure.or(e.max_market_exposure);
                e.max_open_orders = u.max_open_orders.or(e.max_open_orders);
                e.max_daily_loss = u.max_daily_loss.or(e.max_daily_loss);
                e.max_consecutive_rejections = u
                    .max_consecutive_rejections
                    .or(e.max_consecutive_rejections);
            } else {
                if u.max_consecutive_rejections.is_some() {
                    return Err(rerr(
                        "invalid_argument",
                        "--max-consecutive-rejections requires --strategy",
                    ));
                }
                c.max_order_notional = u.max_order_notional.or(c.max_order_notional);
                c.max_market_exposure = u.max_market_exposure.or(c.max_market_exposure);
                c.max_account_exposure = u.max_account_exposure.or(c.max_account_exposure);
                c.max_adverse_price_bps = u.max_adverse_price_bps.or(c.max_adverse_price_bps);
                c.max_spread_bps = u.max_spread_bps.or(c.max_spread_bps);
                c.min_liquidation_buffer_bps = u
                    .min_liquidation_buffer_bps
                    .or(c.min_liquidation_buffer_bps);
                c.max_daily_loss = u.max_daily_loss.or(c.max_daily_loss);
                c.max_drawdown_pct = u.max_drawdown_pct.or(c.max_drawdown_pct);
                c.max_open_orders = u.max_open_orders.or(c.max_open_orders);
                if u.max_order_submit_rate.is_some() {
                    c.max_order_submit_rate = u.max_order_submit_rate;
                }
                if u.max_cancel_rate.is_some() {
                    c.max_cancel_rate = u.max_cancel_rate;
                }
            }
            Ok(())
        })
    }
    pub fn reset_drawdown_watermarks(&self) -> Result<RiskStatus, CommandError> {
        let _persist_guard = self.persist_lock.lock().unwrap();
        let mut inner = self.inner.lock().unwrap();
        if let Some(error) = &inner.persistence_error {
            return Err(error.clone());
        }
        if inner.recovering() || inner.ledger.current_equity.is_none() {
            return Err(rerr(
                "recovery_in_progress",
                "A current account valuation is required before resetting watermarks",
            ));
        }
        let ledger = &mut inner.ledger;
        ledger.day_start_equity = ledger.current_equity;
        ledger.peak_equity = ledger.current_equity;
        self.publish_change();
        drop(inner);
        self.sync_checkpoint()?;
        Ok(self.status())
    }
    pub fn clear_limits(
        &self,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        self.mutate_config(risk_engine, true, false, None, |c| {
            *c = PersistedRiskConfig {
                paused: c.paused,
                ..Default::default()
            };
            Ok(())
        })
    }
    pub fn clear_strategy_limits(&self, strategy_id: &str) -> Result<RiskStatus, CommandError> {
        self.mutate_config(None, false, false, None, |c| {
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
                if let Some(error) = &inner.persistence_error {
                    return Err(error.clone());
                }
                if let Some(breach) = &inner.breach {
                    return Err(breach.clone());
                }
                return Err(rerr(
                    "trading_halted",
                    "Trading is halted; only reduce_only orders and cancellations are permitted",
                ));
            }
            if inner.recovering() {
                return Err(rerr(
                    "recovery_in_progress",
                    "Account reconciliation is in progress; opening orders are temporarily blocked",
                ));
            }
            self.expire_liquidation_marks(&mut inner);
            inner.liquidation.check()?;
            for o in proposed.iter().filter(|p| !p.reduce_only) {
                if let Some(sid) = o.strategy_id
                    && inner.ledger.unattributed.contains(&o.instrument_id)
                    && inner
                        .config
                        .per_strategy
                        .get(sid.as_str())
                        .is_some_and(|s| {
                            s.max_market_exposure.is_some() || s.max_daily_loss.is_some()
                        })
                {
                    return Err(rerr(
                        "strategy_position_unattributed",
                        "Unattributed venue position prevents verifying the strategy limit",
                    ));
                }
                if let Some(sid) = o.strategy_id
                    && inner.strategy_paused(sid.as_str())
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
            && inner.ledger.reserve.open_orders_count + opening_count > max_open
        {
            return Err(rerr(
                "risk_limit_exceeded",
                format!(
                    "Open orders ({} + {opening_count}) exceed max_open_orders ({max_open})",
                    inner.ledger.reserve.open_orders_count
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
                .reserve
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
        if !proposed.is_empty() {
            self.publish_change();
        }
        for o in proposed {
            if let Some(sid) = o.strategy_id
                && inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .is_some_and(|s| s.max_consecutive_rejections.is_some())
            {
                inner.pending_decisions.insert(o.client_order_id, sid);
            }
            inner.ledger.reserve.insert_open_order(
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
            || cfg.min_liquidation_buffer_bps.is_some()
            || cfg
                .per_strategy
                .values()
                .any(|limit| limit.max_market_exposure.is_some() || limit.max_daily_loss.is_some())
    }

    pub(crate) fn dispatch_epoch(&self) -> u64 {
        self.inner.lock().unwrap().dispatch_epoch
    }

    /// Resume permits new orders, never an unsent opening from before the halt.
    /// Recheck at simulated send time without charging the rate limiter twice.
    pub(crate) fn can_dispatch(&self, cid: &ClientOrderId, epoch: u64) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .ledger
            .reserve
            .open_order_notional
            .get(cid)
            .is_some_and(|order| {
                order.reduce_only
                    || (inner.halt_epoch <= epoch
                        && !inner.paused()
                        && !inner.recovering()
                        && inner.liquidation.clear()
                        && !order.strategy_id.is_some_and(|id| {
                            inner.strategy_paused(id.as_str())
                                || inner
                                    .strategy_resume_epoch
                                    .get(&id)
                                    .is_some_and(|e| *e > epoch)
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
            if !inner.ledger.reserve.open_order_notional.contains_key(&cid) {
                return Err(rerr(
                    "order_not_found",
                    format!("Missing reservation for {cid}"),
                ));
            }
        }
        let active: Vec<_> = legs
            .iter()
            .map(|&(cid, new_px, new_qty)| {
                let ex = &inner.ledger.reserve.open_order_notional[&cid];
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
            self.expire_liquidation_marks(&mut inner);
            if inner.recovering() {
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
            if d > Decimal::ZERO || *qty > ex.remaining_qty {
                inner.liquidation.check()?;
            }
            if ex.strategy_id.is_some_and(|sid| {
                inner
                    .config
                    .per_strategy
                    .get(sid.as_str())
                    .is_some_and(|s| s.max_market_exposure.is_some() || s.max_daily_loss.is_some())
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
                && inner.strategy_paused(sid.as_str())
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
            .filter_map(|(cid, ..)| {
                inner
                    .ledger
                    .reserve
                    .remove_open_order(cid)
                    .map(|o| (*cid, o))
            })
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
            inner.ledger.reserve.insert_open_order(cid, old);
        }
        stp?;
        let now = self.signals.simulated_time();
        if !checks.is_empty()
            && let Some(lim) = inner.submit_limiter.as_mut()
            && !lim.try_consume(checks.len(), now)
        {
            return Err(rerr("order_denied", "Order submit rate limit exceeded"));
        }
        if !active.is_empty() {
            self.publish_change();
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
            inner.ledger.reserve.insert_open_order(cid, reserve);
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
            self.publish_change();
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
            self.publish_change();
        }
    }

    /// Nautilus has committed both the order and its position before publishing
    /// OrderFilled. Refresh this instrument only, including zero after a close.
    /// A duplicate notification therefore cannot add the fill a second time.
    pub fn on_cached_fill(&self, cache: &Cache, fill: &OrderFilled) {
        self.project_fill(cache, fill, false, None);
    }

    /// True if a new halt or an unprojected execution needs host attention.
    pub fn on_live_fill(&self, cache: &Cache, fill: &OrderFilled) -> bool {
        self.on_live_fill_with_quote(cache, fill, None)
    }

    /// The host supplies a fresh top from the current feed connection. When
    /// flat, market callbacks have no position to mark before the first fill.
    pub fn on_live_fill_with_quote(
        &self,
        cache: &Cache,
        fill: &OrderFilled,
        quote: Option<&QuoteTick>,
    ) -> bool {
        self.project_fill(cache, fill, true, quote)
    }

    fn project_fill(
        &self,
        cache: &Cache,
        fill: &OrderFilled,
        live: bool,
        quote: Option<&QuoteTick>,
    ) -> bool {
        let id = fill.instrument_id;
        let cid = &fill.client_order_id;
        let mut inner = self.inner.lock().unwrap();
        let verify_fill = live && !inner.recovering() && !fill.reconciliation;
        let check_recovery = inner.reconcile_blocking
            && !inner.strategy_state.is_empty()
            && inner.ledger.day_utc_index == Some(fill.ts_event.as_millis() / 1000 / SECS_PER_DAY);
        let mut unverified = Vec::new();
        let view = &mut inner.ledger;
        let mut net = Decimal::ZERO;
        let mut owned = HashMap::new();
        let mut proof = view.owners.remove(&id).unwrap_or_default();
        let mut current = HashMap::new();
        for p in cache.positions_open_refs(None, Some(&id), None, Some(&fill.account_id), None) {
            let qty = p.signed_decimal_qty();
            net += qty;
            let mut owner = proof.remove(&p.id).unwrap_or_default();
            if owner.verify(cache, &p) {
                *owned.entry(p.strategy_id).or_insert(Decimal::ZERO) += qty;
            }
            current.insert(p.id, owner);
        }
        if !current.is_empty() {
            view.owners.insert(id, current);
        }
        let previous_net = view.net_position_qty.get(&id).copied().unwrap_or_default();
        let change = net - previous_net;
        if verify_fill
            && (change.abs() != fill.last_qty.as_decimal()
                || (change > Decimal::ZERO) != (fill.order_side == OrderSide::Buy))
        {
            // A repeated callback has no net movement, but the position (even
            // after a close) already contains its trade. A Filled order alone
            // proves nothing when Nautilus failed to assign the position.
            let already_applied = change.is_zero()
                && fill
                    .position_id
                    .as_ref()
                    .and_then(|id| cache.position(id))
                    .or_else(|| cache.position_for_order_ref(cid))
                    .is_some_and(|p| {
                        p.account_id == fill.account_id
                            && p.instrument_id == id
                            && p.trade_ids.contains(&fill.trade_id)
                    });
            if !already_applied {
                inner.reconcile_blocking = true;
                inner.invalidate_openings();
                inner.close_opening_gates();
                self.publish_change();
                return true;
            }
        }
        let px = if let Some(&mark) = view.position_mark_px.get(&id) {
            mark
        } else if verify_fill
            && !change.is_zero()
            && let Some(q) = quote
            && q.instrument_id == id
            && q.bid_price.raw() > 0
            && q.ask_price >= q.bid_price
            && view
                .last_price_ns
                .get(&id)
                .is_none_or(|&ts| q.ts_event.as_u64() >= ts)
        {
            view.last_price_ns.insert(id, q.ts_event.as_u64());
            (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
        } else {
            fill.last_px.as_decimal()
        };
        view.update_position_qty(id, net, px);
        if let Some(old) = view.holders.remove(&id) {
            for sid in old {
                // Nautilus can project an inferred fill before we receive
                // the final image. Do not lose the previous owner silently.
                if check_recovery
                    && owned.get(&sid) != view.strategy_pos_qty.get(&(sid, id))
                    && (fill.reconciliation
                        || sid != fill.strategy_id
                        || (net - previous_net).abs() != fill.last_qty.as_decimal()
                        || cache.order(cid).is_none_or(|o| {
                            o.init_event().reconciliation || o.strategy_id() != sid
                        }))
                {
                    unverified.push(sid);
                }
                view.update_strategy_position_qty(sid, id, Decimal::ZERO, px);
            }
        }
        for (sid, qty) in owned {
            view.update_strategy_position_qty(sid, id, qty, px);
        }
        view.refresh_ownership(id);
        self.publish_change();
        self.signals.refresh_positions(view);
        for sid in unverified {
            if self.unverified_strategy_pnl(&mut inner, sid) {
                self.checkpoint_changed(&mut inner);
            }
        }
        if net != previous_net {
            inner.liquidation_quantity_changed(id, net);
        }
        let perpetual = (live || !inner.strategy_state.is_empty())
            && matches!(
                cache.instrument(&id),
                Some(InstrumentAny::CryptoPerpetual(_))
            );
        let halted =
            live && perpetual && self.revalue_live_fill(&mut inner, fill, net - previous_net, px);
        let Some(order) = cache.order(cid) else {
            return halted;
        };
        if order.account_id() != Some(fill.account_id) || order.instrument_id() != id {
            return halted;
        }
        self.record_decision(&mut inner, cid, false);
        if perpetual
            && !inner.strategy_state.is_empty()
            && order.strategy_id() == fill.strategy_id
            && !order.init_event().reconciliation
        {
            self.strategy_fill(&mut inner, fill, net - previous_net, px);
        }
        let leaves = order.leaves_qty().as_decimal();
        let previous = inner
            .ledger
            .reserve
            .open_order_notional
            .get(cid)
            .map(|o| o.remaining_qty)
            .unwrap_or_default();
        Self::apply_remaining(
            &mut inner,
            cid,
            (previous - leaves).max(Decimal::ZERO),
            order.is_closed() || leaves.is_zero(),
        );
        halted
    }

    // Offline reference used only by differential fixtures.
    #[cfg(test)]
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
            .reserve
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
            inner.liquidation_quantity_changed(id, prev + signed);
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
            inner.ledger.refresh_ownership(id);
        }
        self.signals.refresh_positions(&inner.ledger);
        Self::apply_remaining(&mut inner, cid, fill_qty, closed);
    }
    fn apply_remaining(
        inner: &mut GateInner,
        cid: &ClientOrderId,
        fill_qty: Decimal,
        closed: bool,
    ) {
        if closed {
            inner.amendments.remove(cid);
            inner.ledger.reserve.remove_open_order(cid);
        } else if let Some(chain) = inner.amendments.get_mut(cid) {
            for v in &mut chain.possible {
                v.leaves = (v.leaves - fill_qty.abs()).max(Decimal::ZERO);
            }
            let ex = &mut chain.confirmed;
            ex.remaining_qty = (ex.remaining_qty - fill_qty.abs()).max(Decimal::ZERO);
            ex.notional = ex.remaining_qty * ex.price.as_decimal();
            inner.publish_amend(cid);
        } else if let Some(mut e) = inner.ledger.reserve.remove_open_order(cid) {
            e.remaining_qty = (e.remaining_qty - fill_qty.abs()).max(Decimal::ZERO);
            if e.remaining_qty > Decimal::ZERO {
                e.notional = e.remaining_qty * e.price.as_decimal();
                inner.ledger.reserve.insert_open_order(*cid, e);
            }
        }
    }
    pub fn on_order_canceled(&self, cid: &ClientOrderId) {
        self.release(cid);
    }
    pub fn on_order_rejected(&self, cid: &ClientOrderId) {
        self.record_rejection(cid);
    }
    pub fn on_order_denied(&self, cid: &ClientOrderId) {
        self.record_rejection(cid);
    }
    pub fn on_order_expired(&self, cid: &ClientOrderId) {
        self.release(cid);
    }
    pub fn release(&self, cid: &ClientOrderId) {
        let mut inner = self.inner.lock().unwrap();
        inner.pending_decisions.remove(cid);
        inner.amendments.remove(cid);
        if inner.ledger.reserve.remove_open_order(cid).is_some() {
            self.publish_change();
        }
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
            self.publish_change();
        } else if command.is_none()
            && let Some(mut e) = inner.ledger.reserve.remove_open_order(cid)
        {
            if let Some(px) = new_px {
                e.price = px;
            }
            if let Some(qty) = new_qty {
                e.remaining_qty = qty.max(Decimal::ZERO);
            }
            e.notional = e.remaining_qty * e.price.as_decimal();
            inner.ledger.reserve.insert_open_order(*cid, e);
            self.publish_change();
        }
    }
    /// Reuse operator configuration, never a previous job's positions, latch or budget.
    pub(crate) fn begin_simulation(&self, initial_equity: Decimal, from_ms: u64) {
        // Even a caller passing a file-backed gate must not persist simulated results.
        if self.writer.is_some() && self.signals.simulated_time().is_none() {
            self.flush_risk_state()
                .expect("failed to close live risk checkpoint");
        }
        let mut inner = self.inner.lock().unwrap();
        let day = from_ms / 1000 / SECS_PER_DAY;
        inner.ledger = ExposureView {
            day_start_equity: Some(initial_equity),
            peak_equity: Some(initial_equity),
            current_equity: Some(initial_equity),
            day_utc_index: Some(day),
            ..Default::default()
        };
        inner.amendments.clear();
        inner.strategy_state.clear();
        inner.liquidation = Default::default();
        inner.pending_decisions.clear();
        self.refresh_strategy_limits(&mut inner, None);
        inner.awaiting_equity = false;
        inner.shutting_down = false;
        inner.session_paused = false;
        inner.breach = None;
        inner.invalidate_openings();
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
        self.reconcile_scoped_snapshot(positions, open_orders, cache, None, None, None)
            .expect("an unscoped snapshot has no equity sample to validate");
    }

    fn reconcile_scoped_snapshot(
        &self,
        positions: &[(InstrumentId, Decimal, Decimal)],
        open_orders: &[OpenOrderSnapshot],
        cache: Option<&Cache>,
        venue: Option<&Venue>,
        account: Option<&AccountId>,
        sample: Option<(u64, Decimal)>,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        if let Some((ms, _)) = sample
            && (ms
                < inner
                    .ledger
                    .account_sample_ms
                    .max(inner.ledger.last_valuation_ms)
                || inner
                    .ledger
                    .day_utc_index
                    .is_some_and(|day| day > ms / 1000 / SECS_PER_DAY))
        {
            return Err("Account snapshot predates the latest equity valuation".into());
        }
        let mut pending = Vec::new();
        let mut owners = HashMap::new();
        let mut known = HashMap::new();
        if let Some(cache) = cache {
            for p in cache.positions_open_refs(venue, None, None, account, None) {
                let mut owner = OwnerProof::default();
                if owner.verify(cache, &p) {
                    *known
                        .entry((p.strategy_id, p.instrument_id))
                        .or_insert(Decimal::ZERO) += p.signed_decimal_qty();
                }
                owners
                    .entry(p.instrument_id)
                    .or_insert_with(HashMap::new)
                    .insert(p.id, owner);
            }
            // Include pre-dispatch and pending cancel/modify reservations.
            // Only a definitive terminal event can release an existing hold.
            for (cid, entry) in &inner.ledger.reserve.open_order_notional {
                if cache.order(cid).is_none_or(|o| !o.is_closed()) {
                    pending.push((*cid, entry.clone()));
                }
            }
            for o in cache.orders_inflight_refs(venue, None, None, account, None) {
                let cid = o.client_order_id();
                if !inner.ledger.reserve.open_order_notional.contains_key(&cid)
                    && let Some(row) = OpenOrderSnapshot::from_order(&o)
                {
                    pending.push((cid, row.entry()));
                }
            }
        } else {
            // A net-only snapshot cannot establish any new owner.
            known = std::mem::take(&mut inner.ledger.strategy_pos_qty);
        }
        if account.is_some()
            && inner.reconcile_blocking
            && !inner.strategy_state.is_empty()
            && let Some(day) = sample
                .map(|(ms, _)| ms / 1000 / SECS_PER_DAY)
                .or(inner.ledger.day_utc_index)
        {
            let marks = positions.iter().map(|&(id, _, px)| (id, px)).collect();
            self.value_strategy_snapshot(&mut inner, day, &marks, Some(&known));
        }
        inner.ledger.clear_orders_and_positions();
        self.publish_change();
        inner.ledger.owners = owners;
        for &(id, qty, px) in positions {
            inner.ledger.update_position_qty(id, qty, px);
        }
        for ((sid, id), qty) in known {
            if inner.ledger.net_position_qty.contains_key(&id)
                || (cache.is_some() && inner.ledger.owners.contains_key(&id))
            {
                inner
                    .ledger
                    .update_strategy_position_qty(sid, id, qty, Decimal::ZERO);
            }
        }
        for &(id, _, _) in positions {
            inner.ledger.refresh_ownership(id);
        }
        inner.reset_liquidation_snapshot(positions, cache);
        self.signals.refresh_positions(&inner.ledger);
        let inflight: HashSet<_> = pending.iter().map(|(cid, _)| *cid).collect();
        inner
            .pending_decisions
            .retain(|cid, _| inflight.contains(cid));
        inner.amendments.retain(|cid, _| inflight.contains(cid));
        for (cid, entry) in pending {
            inner.ledger.reserve.insert_open_order(cid, entry);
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
            inner
                .ledger
                .reserve
                .insert_open_order(o.client_order_id, o.entry());
        }
        if let Some((ms, equity)) = sample {
            self.replace_equity_sample(&mut inner, equity, ms);
        }
        Ok(())
    }

    /// Restore a venue-scheduled order which has no ordinary order in Cache.
    /// Existing exposure must count even when the current limits would reject a new order.
    pub fn restore_native_reservation(&self, order: &ProposedRiskOrder) {
        let mut inner = self.inner.lock().unwrap();
        inner.ledger.reserve.insert_open_order(
            order.client_order_id,
            OpenOrderEntry {
                instrument_id: order.instrument_id,
                strategy_id: None,
                side: order.side,
                price: order.price,
                remaining_qty: order.quantity,
                notional: effective_notional(order),
                reduce_only: order.reduce_only,
                is_resting_limit: false,
            },
        );
        self.publish_change();
    }

    /// An order created on another client has no local pre-trade reservation.
    /// Never overwrite an existing (possibly amended) reservation on an ACK.
    pub fn observe_accepted_order(&self, order: &OrderAny) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .ledger
            .reserve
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
                .reserve
                .insert_open_order(row.client_order_id, row.entry());
            self.publish_change();
        }
        Ok(())
    }

    pub fn sync_from_cache(&self, cache: &Cache) {
        self.sync_cached_exposure(cache, None, None, None)
            .expect("unscoped cache sync has no live account preconditions");
    }

    /// Rebuild this account's risk reservations only after native reconciliation.
    pub fn sync_account_from_cache(
        &self,
        cache: &Cache,
        venue: &Venue,
        account: &AccountId,
    ) -> Result<(), String> {
        self.sync_cached_exposure(cache, Some(venue), Some(account), None)
    }

    /// Use prices from the same verified account image as its equity. The
    /// public mark in Cache can already be newer than the recovery snapshot.
    pub fn sync_verified_account(
        &self,
        cache: &Cache,
        venue: &Venue,
        account: &AccountId,
        sample_ms: u64,
        equity: Decimal,
        marks: &[MarkPriceUpdate],
    ) -> Result<(), String> {
        self.sync_cached_exposure(
            cache,
            Some(venue),
            Some(account),
            Some((sample_ms, equity, marks)),
        )
    }

    fn sync_cached_exposure(
        &self,
        cache: &Cache,
        venue: Option<&Venue>,
        account: Option<&AccountId>,
        verified: Option<(u64, Decimal, &[MarkPriceUpdate])>,
    ) -> Result<(), String> {
        let basis = verified.map(|(_, _, marks)| {
            marks
                .iter()
                .map(|m| (m.instrument_id, m.value.as_decimal()))
                .collect::<HashMap<_, _>>()
        });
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
            let px = basis
                .as_ref()
                .and_then(|m| m.get(&p.instrument_id).copied())
                .or_else(|| {
                    cache
                        .mark_price(&p.instrument_id)
                        .map(|m| m.value.as_decimal())
                })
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
            if positions.iter().any(|(id, q, p)| {
                !q.is_zero()
                    && (*p <= Decimal::ZERO || basis.as_ref().is_some_and(|m| !m.contains_key(id)))
            }) {
                return Err("Missing price for non-flat position".into());
            }
            if open_orders
                .iter()
                .any(|o| o.price.raw() <= 0 && !o.reduce_only)
            {
                return Err("Missing price for open order".into());
            }
        }
        self.reconcile_scoped_snapshot(
            &positions,
            &open_orders,
            Some(cache),
            venue,
            account,
            verified.map(|(ms, equity, _)| (ms, equity)),
        )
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
fn check_market_exposure(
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
fn check_strategy_limits(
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
            let state = inner.strategy_state.get(sid);
            let open_notional = StrategyId::new_checked(sid.as_str())
                .ok()
                .and_then(|id| inner.ledger.reserve.strategy_open_notional.get(&id))
                .copied()
                .unwrap_or(Decimal::ZERO);
            (
                sid.clone(),
                StrategyRiskStatus {
                    halt_reason: state.and_then(|s| s.breach.clone()),
                    paused: inner.strategy_paused(sid),
                    max_daily_loss: limit.max_daily_loss,
                    max_consecutive_rejections: limit.max_consecutive_rejections,
                    daily_pnl: state.map_or(Decimal::ZERO, |s| s.daily_pnl),
                    consecutive_rejections: state.map_or(0, |s| s.consecutive_rejections),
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
        halt_reason: inner
            .persistence_error
            .as_ref()
            .or(inner.breach.as_ref())
            .map(|e| e.message.clone()),
        recovering: inner.recovering(),
        paused: inner.paused(),
        max_order_notional: c.max_order_notional,
        max_market_exposure: c.max_market_exposure,
        max_account_exposure: c.max_account_exposure,
        max_adverse_price_bps: Some(
            c.max_adverse_price_bps
                .unwrap_or(DEFAULT_MAX_ADVERSE_PRICE_BPS),
        ),
        max_spread_bps: Some(c.max_spread_bps.unwrap_or(DEFAULT_MAX_SPREAD_BPS)),
        min_liquidation_buffer_bps: c.min_liquidation_buffer_bps,
        max_daily_loss: c.max_daily_loss,
        max_drawdown_pct: c.max_drawdown_pct,
        max_open_orders: c.max_open_orders,
        max_order_submit_rate: c.max_order_submit_rate.clone(),
        max_cancel_rate: c.max_cancel_rate.clone(),
        open_orders_count: inner.ledger.reserve.open_orders_count,
        total_open_notional: inner.ledger.reserve.total_open_notional,
        current_equity: inner.ledger.current_equity,
        peak_equity: inner.ledger.peak_equity,
        day_start_equity: inner.ledger.day_start_equity,
        audit_dropped: audit.map_or(0, AuditLog::dropped_count),
        per_strategy,
    }
}

#[cfg(test)]
mod tests;
