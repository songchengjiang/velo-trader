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
    collections::{BTreeMap, HashMap, VecDeque},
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

/// Lifecycle of a confirmed opening native TWAP in [`RiskAdmissionGate`].
///
/// Strictly conservative: NEVER infers TWAP execution from same-instrument net position growth,
/// and NEVER releases exposure on a cancel ACK alone (which carries no executed quantity).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NativeTwapLifecycle {
    /// Actively running on the venue (reserves full `reserved_qty × live_ref_px`).
    Running,
    /// `cancel twap` ACK received; retains full `reserved_qty × live_ref_px` until authoritative
    /// `twapHistory` confirms a terminal state.
    CancelRequested,
    /// Authoritative `twapHistory` confirmed terminal (`Finished`/`Terminated`/`Error`) with
    /// `executed_qty > 0`. Holds `executed_qty × live_ref_px` reserved until a post-terminal
    /// authoritative venue position snapshot confirms local `Cache` position is caught up.
    TerminalAwaitingPositionSync { executed_qty: Decimal },
}

/// Active opening native TWAP tracked conservatively by quantity and valued at live reference price.
#[derive(Clone, Debug)]
struct ActiveNativeTwap {
    instrument_id: InstrumentId,
    /// Full quantity reserved while `Running` or `CancelRequested`.
    reserved_qty: Decimal,
    /// Fallback reference price if `Cache` has no live quote yet.
    fallback_ref_px: Decimal,
    lifecycle: NativeTwapLifecycle,
}

/// Restored active opening TWAP input for atomic account-wide reconciliation.
#[derive(Clone, Debug)]
pub struct RestoredNativeTwap {
    pub twap_id: u64,
    pub instrument_id: InstrumentId,
    /// Conservative full initial TWAP quantity reserved until authoritative terminal confirmation.
    pub reserved_qty: Decimal,
    pub fallback_ref_px: Decimal,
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

    /// Binds an admitted opening native TWAP to its confirmed venue `twap_id`, conservatively
    /// reserving its full quantity valued at live reference price until confirmed terminal.
    pub fn bind_native_twap(
        &self,
        temp_cid: &ClientOrderId,
        twap_id: u64,
        instrument_id: InstrumentId,
        total_qty: Decimal,
        fallback_ref_px: Decimal,
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.reservations.remove(temp_cid);
        guard.active_twaps.insert(
            twap_id,
            ActiveNativeTwap {
                instrument_id,
                reserved_qty: total_qty,
                fallback_ref_px,
                lifecycle: NativeTwapLifecycle::Running,
            },
        );
    }

    /// Atomically loads all active opening native TWAPs discovered by a full account-wide
    /// `twapHistory` reconciliation across all venue instruments, applies any terminal statuses
    /// to already-tracked TWAPs, and clears `twap_reconcile_required` in one lock acquisition.
    pub fn complete_account_twap_reconciliation(
        &self,
        restored: &[RestoredNativeTwap],
        all_entries: &[velo_venues::VenueTwapHistoryEntry],
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        for twap in restored {
            if twap.reserved_qty <= Decimal::ZERO {
                continue;
            }
            guard
                .active_twaps
                .entry(twap.twap_id)
                .or_insert(ActiveNativeTwap {
                    instrument_id: twap.instrument_id,
                    reserved_qty: twap.reserved_qty,
                    fallback_ref_px: twap.fallback_ref_px,
                    lifecycle: NativeTwapLifecycle::Running,
                });
        }
        apply_terminal_history_locked(&mut guard, all_entries);
        guard.twap_reconcile_required = false;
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

    /// Marks whether full account-wide TWAP reconciliation is still required (fail-closed for all
    /// opening orders across the account when `max_market_exposure` is enabled).
    pub fn set_twap_reconcile_required(&self, required: bool) {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .twap_reconcile_required = required;
    }

    /// Returns `true` if full account-wide TWAP reconciliation has not yet succeeded.
    #[must_use]
    pub fn needs_account_twap_reconcile(&self) -> bool {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .twap_reconcile_required
    }

    /// Records that a `cancel twap` ACK was received.
    ///
    /// Because a cancel ACK carries no executed quantity, this NEVER releases the exposure
    /// reservation; full exposure stays reserved until authoritative `twapHistory` confirms
    /// terminal status (and post-terminal position sync if `executed_qty > 0`).
    pub fn mark_native_twap_cancel_requested(&self, twap_id: u64) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if let Some(twap) = guard.active_twaps.get_mut(&twap_id)
            && twap.lifecycle == NativeTwapLifecycle::Running
        {
            twap.lifecycle = NativeTwapLifecycle::CancelRequested;
        }
    }

    /// Returns `true` if any active or awaiting-sync native TWAP reservation exists for
    /// `instrument_id`, or if account-wide TWAP reconciliation is still required.
    #[must_use]
    pub fn has_active_native_twaps(&self, instrument_id: InstrumentId) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        guard.twap_reconcile_required
            || guard
                .active_twaps
                .values()
                .any(|t| t.instrument_id == instrument_id)
    }

    /// Returns `true` if any TWAP on `instrument_id` has reached a terminal state with
    /// `executed_qty > 0` and still awaits a post-terminal authoritative position sync check.
    #[must_use]
    pub fn has_terminal_twaps_awaiting_position_sync(&self, instrument_id: InstrumentId) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        guard.active_twaps.values().any(|t| {
            t.instrument_id == instrument_id
                && matches!(
                    t.lifecycle,
                    NativeTwapLifecycle::TerminalAwaitingPositionSync { .. }
                )
        })
    }

    /// Applies single-instrument venue `twapHistory` statuses to already-tracked TWAPs.
    ///
    /// - NEVER clears `twap_reconcile_required` (only full account-wide reconciliation may do so).
    /// - NEVER shrinks `Running` / `CancelRequested` reservations based on partial fills or
    ///   net position growth.
    /// - Releases a terminal TWAP immediately ONLY when `executed_qty == 0`; when
    ///   `executed_qty > 0`, transitions it to `TerminalAwaitingPositionSync` until a subsequent
    ///   post-terminal authoritative venue position snapshot proves local `Cache` is synced.
    pub fn apply_native_twap_history_statuses(
        &self,
        entries: &[velo_venues::VenueTwapHistoryEntry],
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        apply_terminal_history_locked(&mut guard, entries);
    }

    /// Returns the current signed net position quantity observed in `Cache` for `instrument_id`.
    #[must_use]
    pub fn observed_signed_position_qty(
        &self,
        cache: &Cache,
        instrument_id: InstrumentId,
    ) -> Decimal {
        observed_signed_position_qty(cache, instrument_id)
    }

    /// Completes release of `TerminalAwaitingPositionSync` TWAPs on `instrument_id` after an
    /// authoritative venue position snapshot (`clearinghouseState`) was fetched *strictly after*
    /// observing terminal `twapHistory` status.
    ///
    /// Releases ONLY when local `Cache` signed net position did not drift while the snapshot was
    /// in flight (`cache_before == cache_after`) AND either matches the post-terminal authoritative
    /// venue position exactly (`cache_after == authoritative_venue_signed_qty`) or the venue
    /// position is flat (`authoritative_venue_signed_qty == 0`).
    pub fn release_terminal_twaps_if_position_synced(
        &self,
        cache: &Cache,
        instrument_id: InstrumentId,
        cache_before_signed_qty: Decimal,
        authoritative_venue_signed_qty: Decimal,
    ) -> bool {
        let cache_after_signed_qty = observed_signed_position_qty(cache, instrument_id);
        let synced = cache_before_signed_qty == cache_after_signed_qty
            && (cache_after_signed_qty == authoritative_venue_signed_qty
                || authoritative_venue_signed_qty.is_zero());
        if !synced {
            return false;
        }
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.active_twaps.retain(|_, twap| {
            !(twap.instrument_id == instrument_id
                && matches!(
                    twap.lifecycle,
                    NativeTwapLifecycle::TerminalAwaitingPositionSync { .. }
                ))
        });
        true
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
                        compute_twap_exposure(&guard, cache, instrument_id)?;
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

fn observed_signed_position_qty(cache: &Cache, instrument_id: InstrumentId) -> Decimal {
    cache
        .positions_open(None, Some(&instrument_id), None, None, None)
        .into_iter()
        .map(|p| {
            let abs_qty = p.quantity.as_decimal().abs();
            match p.side {
                nautilus_model::enums::PositionSide::Short => -abs_qty,
                _ => abs_qty,
            }
        })
        .fold(Decimal::ZERO, |acc, q| acc + q)
}

fn apply_terminal_history_locked(
    guard: &mut RiskGateState,
    entries: &[velo_venues::VenueTwapHistoryEntry],
) {
    let mut terminal_exec_qty: HashMap<u64, Decimal> = HashMap::new();
    for row in entries {
        let Some(twap_id) = row.twap_id else {
            continue;
        };
        if matches!(
            row.status,
            velo_venues::VenueTwapStatus::Finished
                | velo_venues::VenueTwapStatus::Terminated
                | velo_venues::VenueTwapStatus::Error
        ) {
            let exec_qty = row.executed_qty.as_decimal();
            let entry = terminal_exec_qty.entry(twap_id).or_insert(Decimal::ZERO);
            if exec_qty > *entry {
                *entry = exec_qty;
            }
        }
    }

    let mut zero_fill_terminal = Vec::new();
    for (&twap_id, twap) in &mut guard.active_twaps {
        if let Some(&executed_qty) = terminal_exec_qty.get(&twap_id) {
            if executed_qty <= Decimal::ZERO {
                zero_fill_terminal.push(twap_id);
            } else {
                twap.lifecycle =
                    NativeTwapLifecycle::TerminalAwaitingPositionSync { executed_qty };
            }
        }
    }
    for twap_id in zero_fill_terminal {
        guard.active_twaps.remove(&twap_id);
    }
}

/// Computes mark-to-market reserved exposure for active + unknown-receipt native TWAPs on
/// `instrument_id` using conservative quantity × live reference price.
///
/// Strictly avoids inferring TWAP fills from same-instrument net position changes:
/// - `Running` / `CancelRequested` TWAPs always reserve their full `reserved_qty × live_ref_px`.
/// - `TerminalAwaitingPositionSync` TWAPs reserve their confirmed `executed_qty × live_ref_px`
///   until a post-terminal authoritative venue position snapshot proves `Cache` is synced.
fn compute_twap_exposure(
    guard: &RiskGateState,
    cache: &Cache,
    instrument_id: InstrumentId,
) -> Result<Decimal, CommandError> {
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

    // 2. Confirmed opening native TWAPs (strictly conservative, zero net-position heuristic)
    for twap in guard
        .active_twaps
        .values()
        .filter(|t| t.instrument_id == instrument_id)
    {
        let qty = match twap.lifecycle {
            NativeTwapLifecycle::Running | NativeTwapLifecycle::CancelRequested => twap.reserved_qty,
            NativeTwapLifecycle::TerminalAwaitingPositionSync { executed_qty } => executed_qty,
        };
        let px = live_ref_px.unwrap_or(twap.fallback_ref_px);
        total = total
            .checked_add(qty * px)
            .ok_or_else(|| CommandError::new("risk_unavailable", "TWAP exposure overflow"))?;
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
            &cid1,
            90001,
            inst_id,
            Decimal::from_str_exact("0.4").unwrap(),
            Decimal::from(50_000),
        );

        // 1. Price surges $50,000 -> $80,000 AND `twapHistory` reports 0.1 BTC executed while
        //    TWAP is STILL `Activated`: full 0.4 BTC stays conservatively reserved at live
        //    $80,000 = $32,000 (> $30,000 limit) -> even a $1 opening order MUST be rejected!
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
        gate.apply_native_twap_history_statuses(&[VenueTwapHistoryEntry {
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
        }]);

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
            .expect_err("running TWAP must reserve full qty at live price without heuristic deduction");
        assert_eq!(err_ahead.code, "risk_market_limit");

        // 2. When `twapHistory` reports `Finished` with `executed_qty = 0.2`, TWAP transitions to
        //    `TerminalAwaitingPositionSync`: while local Cache (0.0) lags behind authoritative
        //    venue position (0.2), the 0.2 × $80,000 = $16,000 exposure MUST remain reserved!
        gate.apply_native_twap_history_statuses(&[VenueTwapHistoryEntry {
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
        }]);
        assert!(gate.has_terminal_twaps_awaiting_position_sync(inst_id));
        assert!(
            !gate.release_terminal_twaps_if_position_synced(
                &cache,
                inst_id,
                Decimal::ZERO,
                Decimal::from_str_exact("0.2").unwrap()
            ),
            "must NOT release terminal TWAP while Cache (0.0) lags authoritative venue position (0.2)"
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
            .expect_err("terminal TWAP with unreflected fills must keep reserving until Cache syncs");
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

        // 3. Once the 0.2 BTC fill lands in `Cache`, post-terminal authoritative position sync
        //    (`cache == venue == 0.2`) releases the terminal TWAP cleanly, and a $14k opening order
        //    ($16k observed + $14k = $30k <= $30k) now succeeds!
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

        // Even if Cache moved during an in-flight snapshot (cache_before != cache_after), refuse
        // release until a clean quiescent snapshot confirms cache == venue.
        assert!(!gate.release_terminal_twaps_if_position_synced(
            &cache,
            inst_id,
            Decimal::ZERO,
            Decimal::from_str_exact("0.2").unwrap()
        ));
        assert!(gate.release_terminal_twaps_if_position_synced(
            &cache,
            inst_id,
            Decimal::from_str_exact("0.2").unwrap(),
            Decimal::from_str_exact("0.2").unwrap()
        ));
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
