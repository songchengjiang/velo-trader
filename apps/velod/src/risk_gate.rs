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
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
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

/// Active opening native TWAP tracked by quantity (valued at live reference price) with
/// cache-lag protection so `twapHistory` leading local `Cache` positions never undercounts exposure.
#[derive(Clone, Debug)]
struct ActiveNativeTwap {
    instrument_id: InstrumentId,
    /// Remaining contract quantity when admitted (or restored on startup).
    total_qty: Decimal,
    /// Executed quantity already reflected in `Cache` at startup restore (`0` for newly submitted).
    baseline_executed_qty: Decimal,
    /// Monotonic max executed quantity since `baseline_executed_qty` reported by `twapHistory`.
    reported_executed_qty: Decimal,
    /// Absolute open position quantity in `Cache` when admitted/restored.
    baseline_position_qty: Decimal,
    /// Fallback reference price if `Cache` has no live quote yet.
    fallback_ref_px: Decimal,
    /// Set once venue confirmed terminal (`Finished`/`Terminated`/`Error`) or `cancel twap` ok.
    terminal: bool,
}

/// Opening native TWAP whose submission returned `OutcomeUnknown` (transport timeout/disconnect)
/// or was loaded as an unconfirmed SQLite attempt across restart; stays conservatively reserved
/// until resolved.
#[derive(Clone, Debug)]
struct UnknownNativeTwap {
    instrument_id: InstrumentId,
    qty: Option<Decimal>,
    fallback_ref_px: Decimal,
}

#[derive(Debug, Default)]
struct RiskGateState {
    settings: AccountRiskSettings,
    /// In-flight or backtest-buffered opening reservations keyed by `ClientOrderId`.
    reservations: HashMap<ClientOrderId, (InstrumentId, Decimal)>,
    /// Active opening native TWAPs keyed by venue `twap_id`, valued by remaining qty × live price.
    active_twaps: BTreeMap<u64, ActiveNativeTwap>,
    /// Unconfirmed / unknown-receipt opening native TWAPs (fail-closed exposure protection).
    unknown_twaps: HashMap<ClientOrderId, UnknownNativeTwap>,
    /// Set if startup TWAP history reconciliation failed while `max_market_exposure` is active
    /// (blocks new openings fail-closed until reconciled, while `reduce_only` remains allowed).
    twap_reconcile_required: bool,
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
                active_twaps: BTreeMap::new(),
                unknown_twaps: HashMap::new(),
                twap_reconcile_required: false,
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
                active_twaps: BTreeMap::new(),
                unknown_twaps: HashMap::new(),
                twap_reconcile_required: false,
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

    /// Binds an admitted opening native TWAP to its confirmed venue `twap_id`, tracking remaining
    /// quantity against live prices and local `Cache` position growth until confirmed terminal.
    pub fn bind_native_twap(
        &self,
        cache: &Cache,
        temp_cid: &ClientOrderId,
        twap_id: u64,
        instrument_id: InstrumentId,
        total_qty: Decimal,
        fallback_ref_px: Decimal,
    ) {
        let baseline_position_qty = observed_position_qty(cache, instrument_id);
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.reservations.remove(temp_cid);
        guard.active_twaps.insert(
            twap_id,
            ActiveNativeTwap {
                instrument_id,
                total_qty,
                baseline_executed_qty: Decimal::ZERO,
                reported_executed_qty: Decimal::ZERO,
                baseline_position_qty,
                fallback_ref_px,
                terminal: false,
            },
        );
    }

    /// Restores a still-running opening native TWAP discovered during startup reconciliation from
    /// venue `twapHistory` so daemon restarts preserve active TWAP exposure.
    pub fn restore_active_native_twap(
        &self,
        cache: &Cache,
        twap_id: u64,
        instrument_id: InstrumentId,
        total_qty: Decimal,
        executed_qty: Decimal,
        fallback_ref_px: Decimal,
    ) {
        let remaining_qty = (total_qty - executed_qty).max(Decimal::ZERO);
        if remaining_qty.is_zero() {
            return;
        }
        let baseline_position_qty = observed_position_qty(cache, instrument_id);
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard
            .active_twaps
            .entry(twap_id)
            .or_insert(ActiveNativeTwap {
                instrument_id,
                total_qty: remaining_qty,
                baseline_executed_qty: executed_qty,
                reported_executed_qty: Decimal::ZERO,
                baseline_position_qty,
                fallback_ref_px,
                terminal: false,
            });
    }

    /// Converts an opening native TWAP whose submission returned `OutcomeUnknown` (or was loaded
    /// as an unconfirmed SQLite attempt on restart) into a conservative fail-closed reservation.
    pub fn mark_native_twap_unknown(
        &self,
        cid: ClientOrderId,
        instrument_id: InstrumentId,
        qty: Option<Decimal>,
        fallback_ref_px: Decimal,
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.reservations.remove(&cid);
        guard.unknown_twaps.insert(
            cid,
            UnknownNativeTwap {
                instrument_id,
                qty,
                fallback_ref_px,
            },
        );
    }

    /// Marks whether startup TWAP history reconciliation failed (fail-closed for new openings
    /// when `max_market_exposure` is enabled until a subsequent reconciliation succeeds).
    pub fn set_twap_reconcile_required(&self, required: bool) {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .twap_reconcile_required = required;
    }

    /// Marks a native TWAP as canceled by operator/API; releases immediately if no unreflected
    /// fills remain, otherwise retains only the unreflected executed quantity until `Cache` syncs.
    pub fn release_native_twap(&self, twap_id: u64) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if let Some(twap) = guard.active_twaps.get_mut(&twap_id) {
            twap.terminal = true;
            if twap.reported_executed_qty.is_zero() {
                guard.active_twaps.remove(&twap_id);
            }
        }
    }

    /// Returns `true` if any active native TWAP opening reservation exists for `instrument_id`
    /// or if startup TWAP reconciliation still needs a retry.
    #[must_use]
    pub fn has_active_native_twaps(&self, instrument_id: InstrumentId) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        guard.twap_reconcile_required
            || guard
                .active_twaps
                .values()
                .any(|t| t.instrument_id == instrument_id)
    }

    /// Reconciles active native TWAP tracking against venue `twapHistory` rows.
    ///
    /// Updates `reported_executed_qty` and `terminal` flags monotonically without prematurely
    /// dropping exposure whose fills have not yet landed in local `Cache` positions.
    pub fn reconcile_native_twap_history(
        &self,
        cache: &Cache,
        entries: &[velo_venues::VenueTwapHistoryEntry],
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.twap_reconcile_required = false;

        let mut terminal_ids = HashSet::new();
        let mut executed_qty_by_id: HashMap<u64, Decimal> = HashMap::new();

        for row in entries {
            let Some(twap_id) = row.twap_id else {
                continue;
            };
            let exec_qty = row.executed_qty.as_decimal();
            let entry = executed_qty_by_id.entry(twap_id).or_insert(Decimal::ZERO);
            if exec_qty > *entry {
                *entry = exec_qty;
            }
            if matches!(
                row.status,
                velo_venues::VenueTwapStatus::Finished
                    | velo_venues::VenueTwapStatus::Terminated
                    | velo_venues::VenueTwapStatus::Error
            ) {
                terminal_ids.insert(twap_id);
            }
        }

        for (twap_id, twap) in &mut guard.active_twaps {
            if let Some(&venue_exec_qty) = executed_qty_by_id.get(twap_id) {
                let new_exec = (venue_exec_qty - twap.baseline_executed_qty).max(Decimal::ZERO);
                if new_exec > twap.reported_executed_qty {
                    twap.reported_executed_qty = new_exec;
                }
            }
            if terminal_ids.contains(twap_id) {
                twap.terminal = true;
            }
        }

        // Prune terminal TWAPs whose reported executed quantity is already reflected in `Cache`.
        let instruments: Vec<InstrumentId> = guard
            .active_twaps
            .values()
            .map(|t| t.instrument_id)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        for inst_id in instruments {
            let _ = compute_and_prune_twap_exposure(&mut guard, cache, inst_id);
        }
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
                if guard.twap_reconcile_required {
                    return Err(CommandError::new(
                        "risk_market_limit",
                        "Unable to verify active native TWAP exposure from venue; refusing opening order until TWAP history reconciles",
                    ));
                }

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
                    let regular_reserved: Decimal = guard
                        .reservations
                        .iter()
                        .filter(|(cid, (inst, _))| {
                            *inst == instrument_id && !active_cids.contains(*cid)
                        })
                        .map(|(_, (_, notional))| *notional)
                        .fold(Decimal::ZERO, |acc, v| acc + v);
                    let twap_reserved =
                        compute_and_prune_twap_exposure(&mut guard, cache, instrument_id)?;
                    let reserved = regular_reserved
                        .checked_add(twap_reserved)
                        .ok_or_else(|| {
                            CommandError::new("risk_unavailable", "Reserved market exposure overflow")
                        })?;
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

fn observed_position_qty(cache: &Cache, instrument_id: InstrumentId) -> Decimal {
    cache
        .positions_open(None, Some(&instrument_id), None, None, None)
        .into_iter()
        .map(|p| p.quantity.as_decimal().abs())
        .fold(Decimal::ZERO, |acc, q| acc + q)
}

/// Computes mark-to-market reserved exposure for active + unknown-receipt native TWAPs on
/// `instrument_id` using remaining quantity × live reference price, never deducting fills that
/// have not yet landed in local `Cache` positions. Prunes terminal TWAPs once fully reflected.
fn compute_and_prune_twap_exposure(
    guard: &mut RiskGateState,
    cache: &Cache,
    instrument_id: InstrumentId,
) -> Result<Decimal, CommandError> {
    let cur_pos_qty = observed_position_qty(cache, instrument_id);
    let live_ref_px = cache.quote(&instrument_id).map(|q| {
        (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO
    });

    let mut total = Decimal::ZERO;

    // 1. Unknown-receipt / unconfirmed opening native TWAPs (fail-closed)
    for unknown in guard
        .unknown_twaps
        .values()
        .filter(|u| u.instrument_id == instrument_id)
    {
        let qty = unknown.qty.ok_or_else(|| {
            CommandError::new(
                "risk_market_limit",
                format!(
                    "Unconfirmed opening native TWAP with unknown size exists on {instrument_id}; refusing new opening order"
                ),
            )
        })?;
        let px = live_ref_px.unwrap_or(unknown.fallback_ref_px);
        total = total
            .checked_add(qty * px)
            .ok_or_else(|| CommandError::new("risk_unavailable", "TWAP exposure overflow"))?;
    }

    // 2. Active confirmed opening native TWAPs, distributing observed cache position growth FIFO
    //    so concurrent TWAPs never double-credit the same fill and history-ahead-of-cache never
    //    reduces exposure before fills land in `Cache`.
    let mut credited_growth = Decimal::ZERO;
    let mut to_remove = Vec::new();
    for (&twap_id, twap) in &guard.active_twaps {
        if twap.instrument_id != instrument_id {
            continue;
        }
        let available_growth =
            (cur_pos_qty - twap.baseline_position_qty - credited_growth).max(Decimal::ZERO);
        let confirmed_in_cache = twap.reported_executed_qty.min(available_growth);
        credited_growth += confirmed_in_cache;

        let unreflected_qty = if twap.terminal {
            (twap.reported_executed_qty - confirmed_in_cache).max(Decimal::ZERO)
        } else {
            (twap.total_qty - confirmed_in_cache).max(Decimal::ZERO)
        };
        if twap.terminal && unreflected_qty.is_zero() {
            to_remove.push(twap_id);
            continue;
        }
        let px = live_ref_px.unwrap_or(twap.fallback_ref_px);
        total = total
            .checked_add(unreflected_qty * px)
            .ok_or_else(|| CommandError::new("risk_unavailable", "TWAP exposure overflow"))?;
    }

    for twap_id in to_remove {
        guard.active_twaps.remove(&twap_id);
    }

    Ok(total)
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

    #[test]
    fn native_twap_remaining_qty_live_price_and_history_ahead_of_cache_protection() {
        use nautilus_core::{UUID4, UnixNanos};
        use nautilus_model::{
            data::QuoteTick,
            enums::{LiquiditySide, OrderSide, OrderType, PositionSide},
            events::OrderFilled,
            identifiers::{AccountId, StrategyId, TradeId, TraderId, VenueOrderId},
            instruments::{CryptoPerpetual, InstrumentAny},
            position::Position,
            types::{Currency, Money, Price, Quantity},
        };
        use velo_venues::{VenueTwapHistoryEntry, VenueTwapStatus};

        let inst_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let inst = InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::build_checked(
                inst_id,
                inst_id.symbol,
                Currency::BTC(),
                Currency::USDC(),
                Currency::USDC(),
                false,
                2,
                4,
                Price::from("0.01"),
                Quantity::from("0.0001"),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                UnixNanos::from(1u64),
                UnixNanos::from(1u64),
            )
            .unwrap(),
        );

        let mut cache = Cache::default();
        cache.add_instrument(inst.clone()).unwrap();
        cache
            .add_quote(QuoteTick::new(
                inst_id,
                Price::from("50000.00"),
                Price::from("50000.00"),
                Quantity::from("1.0000"),
                Quantity::from("1.0000"),
                UnixNanos::from(10u64),
                UnixNanos::from(10u64),
            ))
            .unwrap();

        let gate = RiskAdmissionGate::in_memory(None, Some(Decimal::from(30_000)));
        let cid1 = ClientOrderId::from("TWAP-TMP-1");
        gate.admit_with_leg_count(
            &cache,
            &[ProposedRiskOrder {
                client_order_id: cid1,
                instrument_id: inst_id,
                reduce_only: false,
                notional: Some(Decimal::from(20_000)),
            }],
            1,
        )
        .unwrap();
        gate.bind_native_twap(
            &cache,
            &cid1,
            90001,
            inst_id,
            Decimal::from_str_exact("0.4").unwrap(),
            Decimal::from(50_000),
        );

        // 1. Price surges $50,000 -> $80,000 AND `twapHistory` reports 0.1 BTC executed BEFORE
        //    the fill arrives in local `Cache`!
        cache
            .add_quote(QuoteTick::new(
                inst_id,
                Price::from("80000.00"),
                Price::from("80000.00"),
                Quantity::from("1.0000"),
                Quantity::from("1.0000"),
                UnixNanos::from(20u64),
                UnixNanos::from(20u64),
            ))
            .unwrap();
        gate.reconcile_native_twap_history(
            &cache,
            &[VenueTwapHistoryEntry {
                twap_id: Some(90001),
                instrument_id: inst_id,
                side: OrderSide::Buy,
                quantity: Quantity::from("0.4000"),
                executed_qty: Quantity::from("0.1000"),
                executed_notional: Decimal::from(8_000),
                minutes: 5,
                reduce_only: false,
                randomize: false,
                status: VenueTwapStatus::Activated,
                ts_event: UnixNanos::from(20u64),
            }],
        );

        // History is ahead of `Cache` (0 pos): ALL 0.4 BTC valued at live $80,000 = $32,000 > $30k!
        let err_ahead = gate
            .admit_with_leg_count(
                &cache,
                &[ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("OPEN-AHEAD"),
                    instrument_id: inst_id,
                    reduce_only: false,
                    notional: Some(Decimal::from(1)),
                }],
                1,
            )
            .expect_err("history ahead of cache must NOT drop unreflected TWAP exposure");
        assert_eq!(err_ahead.code, "risk_market_limit");

        // 2. Even if `twapHistory` reports `Finished` (executed_qty = 0.2) BEFORE fills land in
        //    `Cache`, the unreflected 0.2 × $80,000 = $16,000 MUST remain reserved!
        gate.reconcile_native_twap_history(
            &cache,
            &[VenueTwapHistoryEntry {
                twap_id: Some(90001),
                instrument_id: inst_id,
                side: OrderSide::Buy,
                quantity: Quantity::from("0.4000"),
                executed_qty: Quantity::from("0.2000"),
                executed_notional: Decimal::from(16_000),
                minutes: 5,
                reduce_only: false,
                randomize: false,
                status: VenueTwapStatus::Finished,
                ts_event: UnixNanos::from(30u64),
            }],
        );
        let err_fin_ahead = gate
            .admit_with_leg_count(
                &cache,
                &[ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("OPEN-FIN-AHEAD"),
                    instrument_id: inst_id,
                    reduce_only: false,
                    notional: Some(Decimal::from(15_000)),
                }],
                1,
            )
            .expect_err("terminal TWAP with unreflected fills must keep reserving until Cache updates");
        assert_eq!(err_fin_ahead.code, "risk_market_limit");

        // Reduce-only order MUST still succeed!
        gate.admit_with_leg_count(
            &cache,
            &[ProposedRiskOrder {
                client_order_id: ClientOrderId::from("REDUCE-OK"),
                instrument_id: inst_id,
                reduce_only: true,
                notional: Some(Decimal::from(50_000)),
            }],
            1,
        )
        .expect("reduce-only order must always bypass max_market_exposure");

        // 3. Once the 0.2 BTC fill lands in `Cache` (0.2 × $80k = $16k observed), the terminal
        //    TWAP reservation drops to $0 and a $14k opening order ($16k + $14k = $30k) succeeds!
        let fill = OrderFilled::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("VELO-MANUAL-001"),
            inst_id,
            ClientOrderId::from("FILL-TWAP-1"),
            VenueOrderId::from("90001"),
            AccountId::from("HYPERLIQUID-001"),
            TradeId::from("T-1"),
            OrderSide::Buy,
            OrderType::Market,
            Quantity::from("0.2000"),
            Price::from("80000.00"),
            Currency::USDC(),
            LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(35u64),
            UnixNanos::from(35u64),
            false,
            Some(nautilus_model::identifiers::PositionId::from("POS-BTC-1")),
            Some(Money::from("0.00 USDC")),
            None,
        );
        let pos = Position::new(&inst, fill);
        assert_eq!(pos.side, PositionSide::Long);
        cache
            .add_position(&pos, nautilus_model::enums::OmsType::Netting)
            .unwrap();

        gate.admit_with_leg_count(
            &cache,
            &[ProposedRiskOrder {
                client_order_id: ClientOrderId::from("OPEN-AFTER-SYNC"),
                instrument_id: inst_id,
                reduce_only: false,
                notional: Some(Decimal::from(14_000)),
            }],
            1,
        )
        .expect("once Cache reflects terminal TWAP fills, reservation must release cleanly");
        assert!(!gate.has_active_native_twaps(inst_id));
    }
}
