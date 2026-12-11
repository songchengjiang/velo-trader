//! Velo risk admission gate enforcing `max_order_notional`, `max_market_exposure`, and `halt`/`resume`.
//!
//! Production Invariant #5:
//! - `halt` persists `paused = true`, closes every venue `opening_gate`, and switches
//!   `RiskEngine::set_trading_state(TradingState::Reducing)` (blocks opening orders while
//!   allowing `reduce_only` orders and cancellations).
//! - `resume` persists `paused = false`, opens `opening_gate`, and restores
//!   `RiskEngine::set_trading_state(TradingState::Active)`.
//! - `max_order_notional` is checked upfront and pushed to Nautilus `RiskEngine` as backstop.
//! - `max_market_exposure` checks `observed (Cache positions + open orders) + reserved (in-flight +
//!   backtest NextFrameCommandBuffer) + proposed <= limit`.

use std::{
    cell::RefCell,
    collections::{HashMap, VecDeque},
    rc::Rc,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use nautilus_common::cache::Cache;
use nautilus_model::{
    enums::TradingState,
    identifiers::{ClientOrderId, InstrumentId},
    orders::Order,
};
use nautilus_risk::engine::RiskEngine;
use rust_decimal::Decimal;
use velo_command::protocol::{CommandError, RiskStatus};
use velo_venues::OrderGate;

use crate::intent_db::{AccountRiskSettings, VeloIntentDatabase};

/// Proposed order checked against Velo risk limits prior to submission.
#[derive(Clone, Debug)]
pub struct ProposedRiskOrder {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub reduce_only: bool,
    pub notional: Option<Decimal>,
}

/// Shared risk gate usable across `LiveNodeHost`, `BacktestHost`, and `paper`.
#[derive(Clone, Debug)]
pub struct RiskAdmissionGate {
    db: Option<VeloIntentDatabase>,
    state: Arc<Mutex<RiskGateState>>,
    opening_gates: Arc<Mutex<Vec<OrderGate>>>,
}

#[derive(Debug, Default)]
struct RiskGateState {
    settings: AccountRiskSettings,
    /// In-flight or backtest-buffered opening reservations keyed by `(InstrumentId, ClientOrderId)`.
    reservations: HashMap<ClientOrderId, (InstrumentId, Decimal)>,
    /// Initial reserved notional for each active opening native TWAP (`twap_id -> notional`) so
    /// repeated `twapHistory` reconciliations shrink remaining notional idempotently.
    twap_initial_notionals: HashMap<u64, Decimal>,
    /// Optional per-order-leg sliding-window submit rate limiter shared across single orders,
    /// brackets/scales, and batch `SubmitOrderList` submissions.
    submit_rate_limiter: Option<OrderSubmitRateLimiter>,
}

#[derive(Debug)]
struct OrderSubmitRateLimiter {
    spec: String,
    limit: usize,
    window: Duration,
    timestamps: VecDeque<Instant>,
}

impl OrderSubmitRateLimiter {
    fn new(spec: &str) -> Result<Self, String> {
        let (limit, window) = parse_order_rate_limit(spec)?;
        Ok(Self {
            spec: spec.trim().to_owned(),
            limit,
            window,
            timestamps: VecDeque::with_capacity(limit.min(4096)),
        })
    }

    fn try_acquire(&mut self, legs: usize, now: Instant) -> Result<(), CommandError> {
        if legs == 0 {
            return Ok(());
        }
        while let Some(&oldest) = self.timestamps.front() {
            if now.saturating_duration_since(oldest) >= self.window {
                self.timestamps.pop_front();
            } else {
                break;
            }
        }
        let active = self.timestamps.len();
        if active.saturating_add(legs) > self.limit {
            return Err(CommandError::new(
                "order_denied",
                format!(
                    "Order submit rate limit exceeded ({}, counted per order leg): requested {} leg(s), {} already used in current window",
                    self.spec, legs, active
                ),
            ));
        }
        for _ in 0..legs {
            self.timestamps.push_back(now);
        }
        Ok(())
    }
}

/// Parses a Nautilus-format rate limit string (`<limit>/<HH:MM:SS>`) into `(limit, window)`.
///
/// # Errors
///
/// Returns an error string if the format, count, or duration is invalid.
pub fn parse_order_rate_limit(input: &str) -> Result<(usize, Duration), String> {
    let trimmed = input.trim();
    let Some((limit_str, interval_str)) = trimmed.split_once('/') else {
        return Err(format!(
            "Invalid rate limit {trimmed:?}: expected `<limit>/<HH:MM:SS>`, e.g. `100/00:00:01`"
        ));
    };
    let limit = limit_str
        .parse::<usize>()
        .ok()
        .filter(|&v| v > 0)
        .ok_or_else(|| format!("Invalid rate limit count in {trimmed:?}: expected positive integer"))?;
    let parts: Vec<&str> = interval_str.split(':').collect();
    if parts.len() != 3 {
        return Err(format!(
            "Invalid rate limit interval in {trimmed:?}: expected `HH:MM:SS`, e.g. `00:00:01`"
        ));
    }
    let hours: u64 = parts[0]
        .parse()
        .map_err(|_| format!("Invalid hours in rate limit {trimmed:?}"))?;
    let mins: u64 = parts[1]
        .parse()
        .map_err(|_| format!("Invalid minutes in rate limit {trimmed:?}"))?;
    let secs: u64 = parts[2]
        .parse()
        .map_err(|_| format!("Invalid seconds in rate limit {trimmed:?}"))?;
    if mins >= 60 || secs >= 60 {
        return Err(format!(
            "Invalid minutes/seconds in rate limit {trimmed:?}: expected 00..59"
        ));
    }
    let total_secs = hours
        .saturating_mul(3600)
        .saturating_add(mins.saturating_mul(60))
        .saturating_add(secs);
    if total_secs == 0 {
        return Err(format!(
            "Invalid rate limit interval in {trimmed:?}: duration must be > 00:00:00"
        ));
    }
    Ok((limit, Duration::from_secs(total_secs)))
}

impl RiskAdmissionGate {
    /// Creates a DB-backed risk gate (for `mainnet` / `testnet`), loading persisted settings.
    ///
    /// # Errors
    ///
    /// Returns an error if loading persisted settings fails.
    pub fn with_database(db: VeloIntentDatabase) -> anyhow::Result<Self> {
        let settings = db.load_risk_settings()?;
        Ok(Self {
            db: Some(db),
            state: Arc::new(Mutex::new(RiskGateState {
                settings,
                reservations: HashMap::new(),
                twap_initial_notionals: HashMap::new(),
                submit_rate_limiter: None,
            })),
            opening_gates: Arc::new(Mutex::new(Vec::new())),
        })
    }

    /// Creates an in-memory risk gate (for `paper`, `backtest`, and `replay`).
    #[must_use]
    pub fn in_memory(
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> Self {
        Self {
            db: None,
            state: Arc::new(Mutex::new(RiskGateState {
                settings: AccountRiskSettings {
                    paused: false,
                    max_order_notional,
                    max_market_exposure,
                },
                reservations: HashMap::new(),
                twap_initial_notionals: HashMap::new(),
                submit_rate_limiter: None,
            })),
            opening_gates: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Configures the shared per-order-leg submit rate limit (`<limit>/<HH:MM:SS>`).
    ///
    /// Both single orders (1 leg) and batch `SubmitOrderList` submissions (`N` legs) share this
    /// sliding-window quota so batch submission cannot bypass `max_order_submit_rate`.
    ///
    /// # Errors
    ///
    /// Returns an error string if `spec` is not a valid `<limit>/<HH:MM:SS>` rate limit.
    pub fn set_order_submit_rate(&self, spec: &str) -> Result<(), String> {
        let limiter = OrderSubmitRateLimiter::new(spec)?;
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .submit_rate_limiter = Some(limiter);
        Ok(())
    }

    /// Registers a venue `opening_gate` that will mirror `halt` / `resume`.
    pub fn register_opening_gate(&self, gate: OrderGate) {
        let paused = self.status().paused;
        if paused {
            gate.close();
        } else {
            gate.open(gate.state().generation);
        }
        self.opening_gates
            .lock()
            .expect("opening gates poisoned")
            .push(gate);
    }

    /// Synchronizes current persisted `paused` and `max_order_notional` into Nautilus `RiskEngine`.
    pub fn sync_to_risk_engine(
        &self,
        risk_engine: &Rc<RefCell<RiskEngine>>,
        instruments: &[InstrumentId],
    ) {
        let settings = self.settings();
        let mut engine = risk_engine.borrow_mut();
        let target_state = if settings.paused {
            TradingState::Reducing
        } else {
            TradingState::Active
        };
        engine.set_trading_state(target_state);
        if let Some(limit) = settings.max_order_notional {
            for &instrument_id in instruments {
                engine.set_max_notional_per_order(instrument_id, limit);
            }
        }
    }

    /// Returns the current risk settings snapshot.
    #[must_use]
    pub fn settings(&self) -> AccountRiskSettings {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .settings
            .clone()
    }

    /// Returns the IPC [`RiskStatus`] view.
    #[must_use]
    pub fn status(&self) -> RiskStatus {
        let s = self.settings();
        RiskStatus {
            paused: s.paused,
            max_order_notional: s.max_order_notional,
            max_market_exposure: s.max_market_exposure,
        }
    }

    /// Halts or resumes opening orders (`halt` / `resume`), persisting when DB-backed,
    /// flipping all venue `opening_gate`s, and updating `RiskEngine::set_trading_state`.
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] if persisting `paused` to SQLite fails.
    pub fn set_paused(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<RiskStatus, CommandError> {
        // Close gates BEFORE persisting so concurrent openings are blocked immediately.
        if paused {
            for gate in self
                .opening_gates
                .lock()
                .expect("opening gates poisoned")
                .iter()
            {
                gate.close();
            }
        }

        if let Some(db) = &self.db {
            db.set_risk_paused(paused)
                .map_err(|e| CommandError::new("risk_unavailable", e.to_string()))?;
        }

        {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.settings.paused = paused;
        }

        if let Some(engine) = risk_engine {
            engine.borrow_mut().set_trading_state(if paused {
                TradingState::Reducing
            } else {
                TradingState::Active
            });
        }

        if !paused {
            for gate in self
                .opening_gates
                .lock()
                .expect("opening gates poisoned")
                .iter()
            {
                gate.open(gate.state().generation);
            }
        }

        Ok(self.status())
    }

    /// Records an in-flight or backtest-buffered opening order reservation.
    pub fn reserve(&self, client_order_id: ClientOrderId, instrument_id: InstrumentId, notional: Decimal) {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .reservations
            .insert(client_order_id, (instrument_id, notional));
    }

    /// Releases a previously reserved opening order once observed in `Cache` or terminated.
    pub fn release(&self, client_order_id: &ClientOrderId) {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .reservations
            .remove(client_order_id);
    }

    /// Re-keys an admitted opening native TWAP reservation from its temporary pre-dispatch ID
    /// to its confirmed venue `twap_id` so its exposure remains reserved until terminal state.
    pub fn bind_native_twap(&self, temp_cid: &ClientOrderId, twap_id: u64) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if let Some((inst, notional)) = guard.reservations.remove(temp_cid) {
            guard
                .reservations
                .insert(Self::native_twap_cid(twap_id), (inst, notional));
            guard.twap_initial_notionals.insert(twap_id, notional);
        }
    }

    /// Releases an active native TWAP exposure reservation once canceled or confirmed terminal.
    pub fn release_native_twap(&self, twap_id: u64) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.reservations.remove(&Self::native_twap_cid(twap_id));
        guard.twap_initial_notionals.remove(&twap_id);
    }

    /// Returns `true` if any active native TWAP opening reservation exists for `instrument_id`.
    #[must_use]
    pub fn has_active_native_twaps(&self, instrument_id: InstrumentId) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        guard.reservations.iter().any(|(cid, (inst, _))| {
            *inst == instrument_id && cid.as_str().starts_with("TWAP-ID-")
        })
    }

    /// Reconciles active native TWAP exposure reservations against venue `twapHistory` rows:
    /// releases reservations for TWAPs that reached a known terminal state (`Finished`,
    /// `Terminated`, `Error`) and shrinks still-running reservations by `executed_notional`
    /// (since filled slices are already reflected in `Cache` positions).
    pub fn reconcile_native_twap_history(
        &self,
        entries: &[velo_venues::VenueTwapHistoryEntry],
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let mut terminal_ids = std::collections::HashSet::new();
        let mut executed_by_id: HashMap<u64, Decimal> = HashMap::new();

        for row in entries {
            let Some(twap_id) = row.twap_id else {
                continue;
            };
            match row.status {
                velo_venues::VenueTwapStatus::Finished
                | velo_venues::VenueTwapStatus::Terminated
                | velo_venues::VenueTwapStatus::Error => {
                    terminal_ids.insert(twap_id);
                }
                velo_venues::VenueTwapStatus::Activated => {
                    let entry = executed_by_id.entry(twap_id).or_insert(Decimal::ZERO);
                    if row.executed_notional > *entry {
                        *entry = row.executed_notional;
                    }
                }
                velo_venues::VenueTwapStatus::Unknown => {}
            }
        }

        for twap_id in terminal_ids {
            guard.reservations.remove(&Self::native_twap_cid(twap_id));
            guard.twap_initial_notionals.remove(&twap_id);
        }
        for (twap_id, executed_notional) in executed_by_id {
            if executed_notional > Decimal::ZERO
                && let Some(&initial_notional) = guard.twap_initial_notionals.get(&twap_id)
                && let Some((_, reserved_notional)) =
                    guard.reservations.get_mut(&Self::native_twap_cid(twap_id))
            {
                let remaining = (initial_notional - executed_notional).max(Decimal::ZERO);
                *reserved_notional = remaining;
            }
        }
    }

    fn native_twap_cid(twap_id: u64) -> ClientOrderId {
        ClientOrderId::from(format!("TWAP-ID-{twap_id}").as_str())
    }

    /// Checks a batch of proposed orders against `paused`, `max_order_notional`,
    /// `max_market_exposure`, and the per-order-leg submit rate limit (defaulting leg count to
    /// `orders.len()`), and atomically reserves their opening notional on admission.
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] with code `"risk_paused"`, `"risk_order_limit"`,
    /// `"risk_market_limit"`, `"risk_price_unbounded"`, or `"order_denied"`.
    pub fn admit(
        &self,
        cache: &Cache,
        orders: &[ProposedRiskOrder],
    ) -> Result<(), CommandError> {
        self.admit_with_leg_count(cache, orders, orders.len())
    }

    /// Checks proposed orders against risk limits and enforces the shared per-order-leg submit
    /// rate limit for `total_legs` (counting every leg of single orders, brackets, scales, and
    /// `SubmitOrderList` batches, including `reduce_only` legs).
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] with code `"risk_paused"`, `"risk_order_limit"`,
    /// `"risk_market_limit"`, `"risk_price_unbounded"`, or `"order_denied"`.
    pub fn admit_with_leg_count(
        &self,
        cache: &Cache,
        orders: &[ProposedRiskOrder],
        total_legs: usize,
    ) -> Result<(), CommandError> {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let settings = guard.settings.clone();

        let opening_orders: Vec<&ProposedRiskOrder> =
            orders.iter().filter(|o| !o.reduce_only).collect();

        if !opening_orders.is_empty() {
            if settings.paused {
                return Err(CommandError::new(
                    "risk_paused",
                    "Opening orders are paused for this account. Use 'resume' to resume opening.",
                ));
            }

            // Per-order notional check
            if let Some(limit) = settings.max_order_notional {
                for order in &opening_orders {
                    let notional = order.notional.ok_or_else(|| {
                        CommandError::new(
                            "risk_price_unbounded",
                            "Opening order has no bounded notional price for risk check",
                        )
                    })?;
                    if notional > limit {
                        return Err(CommandError::new(
                            "risk_order_limit",
                            format!("Order notional {notional} exceeds the per-order limit {limit}"),
                        ));
                    }
                }
            }

            // Per-market gross exposure check: observed (positions + open orders) + reserved + proposed <= limit
            if let Some(limit) = settings.max_market_exposure {
                let mut proposed_by_inst: HashMap<InstrumentId, Decimal> = HashMap::new();
                for order in &opening_orders {
                    let notional = order.notional.ok_or_else(|| {
                        CommandError::new(
                            "risk_price_unbounded",
                            "Opening order has no bounded notional price for exposure check",
                        )
                    })?;
                    let entry = proposed_by_inst
                        .entry(order.instrument_id)
                        .or_insert(Decimal::ZERO);
                    *entry = entry.checked_add(notional).ok_or_else(|| {
                        CommandError::new("risk_unavailable", "Proposed market exposure overflow")
                    })?;
                }

                for (instrument_id, proposed) in proposed_by_inst {
                    let (observed, active_cids) = observed_market_exposure(cache, instrument_id);
                    let reserved: Decimal = guard
                        .reservations
                        .iter()
                        .filter(|(cid, (inst, _))| {
                            *inst == instrument_id && !active_cids.contains(*cid)
                        })
                        .map(|(_, (_, notional))| *notional)
                        .fold(Decimal::ZERO, |acc, v| acc + v);
                    let total = observed
                        .checked_add(reserved)
                        .and_then(|v| v.checked_add(proposed))
                        .ok_or_else(|| {
                            CommandError::new("risk_unavailable", "Market exposure overflow")
                        })?;
                    if total > limit {
                        return Err(CommandError::new(
                            "risk_market_limit",
                            format!(
                                "Market exposure exceeds {limit} (venue {observed}, reserved {reserved}, new {proposed})"
                            ),
                        ));
                    }
                }
            }
        }

        // Enforce per-order-leg submit rate limit BEFORE reserving exposure so rate-limited
        // submissions never leak reservations or consume partial quota.
        if let Some(limiter) = guard.submit_rate_limiter.as_mut() {
            limiter.try_acquire(total_legs, Instant::now())?;
        }

        // Reserve all admitted opening orders.
        for order in opening_orders {
            if let Some(notional) = order.notional {
                guard
                    .reservations
                    .insert(order.client_order_id, (order.instrument_id, notional));
            }
        }

        Ok(())
    }
}

/// Computes observed gross exposure for `instrument_id` directly from Nautilus `Cache`:
/// sum of open position notionals + sum of open non-reduce-only order notionals.
fn observed_market_exposure(
    cache: &Cache,
    instrument_id: InstrumentId,
) -> (Decimal, std::collections::HashSet<ClientOrderId>) {
    let mut exposure = Decimal::ZERO;
    let mut active_cids = std::collections::HashSet::new();

    // 1. Open positions
    let quote_mid = cache.quote(&instrument_id).map(|q| {
        (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
    });
    for pos in cache.positions_open(None, Some(&instrument_id), None, None, None) {
        let ref_px = quote_mid.unwrap_or_else(|| {
            Decimal::try_from(pos.avg_px_open).unwrap_or(Decimal::ZERO)
        });
        let qty = pos.quantity.as_decimal().abs();
        exposure += qty * ref_px;
    }

    // 2. Open non-reduce-only orders
    for order in cache.orders_open(None, Some(&instrument_id), None, None, None) {
        if order.is_reduce_only() {
            continue;
        }
        active_cids.insert(order.client_order_id());
        let remaining = order.leaves_qty().as_decimal();
        let px = order
            .price()
            .or_else(|| order.trigger_price())
            .map(|p| p.as_decimal())
            .or(quote_mid)
            .unwrap_or(Decimal::ZERO);
        exposure += remaining * px;
    }

    (exposure, active_cids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_leg_submit_rate_limiter_shares_quota_across_single_and_batch_and_recovers() {
        let mut limiter = OrderSubmitRateLimiter::new("5/00:00:01").unwrap();
        let t0 = Instant::now();

        // 2 single orders (2/5) + 1 3-leg batch (5/5) succeed
        limiter.try_acquire(1, t0).unwrap();
        limiter.try_acquire(1, t0 + Duration::from_millis(10)).unwrap();
        limiter.try_acquire(3, t0 + Duration::from_millis(20)).unwrap();

        // Next single order (6 > 5) and batch (7 > 5) are denied without consuming quota
        let err1 = limiter
            .try_acquire(1, t0 + Duration::from_millis(30))
            .expect_err("6th leg within 1s window must be denied");
        assert_eq!(err1.code, "order_denied");
        let err2 = limiter
            .try_acquire(2, t0 + Duration::from_millis(30))
            .expect_err("over-limit batch must be denied");
        assert_eq!(err2.code, "order_denied");

        // After 1s window slides past t0+10ms (2 slots freed), a 3-leg batch is still denied
        // without consuming the 2 freed slots, so a 2-leg batch immediately after succeeds!
        assert!(limiter.try_acquire(3, t0 + Duration::from_millis(1_015)).is_err());
        limiter.try_acquire(2, t0 + Duration::from_millis(1_015)).unwrap();
    }
}
