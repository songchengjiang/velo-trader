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
    fmt,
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

use crate::risk_store::{AccountRiskSettings, RiskStateStore};

/// Minimal opening-order venue gate hook controlled by [`RiskAdmissionGate`] on halt/resume and
/// reconciliation transitions.
pub trait OpeningGate: fmt::Debug + Send + Sync {
    /// Closes the gate, blocking new opening orders immediately.
    fn close(&self);

    /// Opens the gate on its current generation.
    fn open(&self);
}

/// Venue-agnostic TWAP history status row consumed by [`RiskAdmissionGate`] reconciliation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NativeTwapHistoryStatus {
    pub twap_id: Option<u64>,
    pub executed_qty: Decimal,
    pub is_terminal: bool,
}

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
    store: Option<Arc<dyn RiskStateStore>>,
    state: Arc<Mutex<RiskGateState>>,
    opening_gates: Arc<Mutex<Vec<Arc<dyn OpeningGate>>>>,
}

/// Outcome of applying a persisted `paused` transition in [`RiskAdmissionGate::finish_set_paused`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PauseApplyOutcome {
    /// This transition's commit sequence won, was applied to the gate, and its side effects
    /// (`on_halt` / `on_resume`) may run immediately.
    Applied,
    /// This `resume` (`paused == false`) transition won SQLite and is still the latest pause
    /// control command, but opening is still blocked (`opening_blocked_locked()` is `true`, e.g.
    /// due to an earlier in-flight `halt` latch, native TWAP reconciliation under
    /// `max_market_exposure`, post-restore reconciliation, or startup intent cleanup). Callers
    /// should arm deferred resume completion via [`RiskAdmissionGate::arm_pending_resume`] instead
    /// of invoking `on_resume()` while opening is blocked.
    AppliedDeferred { issue_seq: u64, commit_seq: u64 },
    /// A newer commit sequence (or a newer `halt` / `nuke` issued while this `resume` was in
    /// flight) superseded this transition; callers must skip stale side effects.
    Superseded,
}

/// Result of arming a deferred `resume` via [`RiskAdmissionGate::arm_pending_resume`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PendingResumeArmOutcome {
    /// Opening is already unblocked and this `resume` is still latest; run side effects now.
    ReadyNow,
    /// Deferred resume was armed and will become ready once the blocking latch clears.
    Armed,
    /// A newer `halt`, `nuke`, or newer pause commit already superseded this `resume`.
    Superseded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PendingResume {
    issue_seq: u64,
    commit_seq: u64,
}

/// RAII transition handle returned by [`RiskAdmissionGate::prepare_set_paused`].
///
/// While an async `halt` (`paused == true`) persistence is in flight, this guard keeps
/// `RiskGateState::in_flight_halts > 0` so `opening_blocked_locked()` stays `true` and opening
/// orders remain blocked fail-closed even if a concurrent older `resume` finishes first.
/// Dropping the guard without calling [`RiskAdmissionGate::finish_set_paused`] cleanly releases
/// the in-flight latch and re-synchronizes venue `opening_gate`s.
#[derive(Debug)]
pub struct PreparedPauseTransition {
    gate: RiskAdmissionGate,
    store: Option<Arc<dyn RiskStateStore>>,
    paused: bool,
    halt_armed: bool,
    issue_seq: u64,
}

impl PreparedPauseTransition {
    /// Returns the backing [`RiskStateStore`], if any.
    #[must_use]
    pub fn store(&self) -> Option<Arc<dyn RiskStateStore>> {
        self.store.clone()
    }

    /// Returns the target `paused` value for this transition.
    #[must_use]
    pub const fn paused(&self) -> bool {
        self.paused
    }
}

impl Drop for PreparedPauseTransition {
    fn drop(&mut self) {
        if self.halt_armed {
            self.halt_armed = false;
            let opening_blocked = {
                let mut guard = self.gate.state.lock().expect("risk gate state poisoned");
                guard.in_flight_halts = guard.in_flight_halts.saturating_sub(1);
                RiskAdmissionGate::opening_blocked_locked(&guard)
            };
            self.gate.sync_opening_gates(opening_blocked);
        }
    }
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
    /// Monotonic version incremented on every creation / lifecycle mutation so a stale position
    /// snapshot can NEVER release a TWAP that entered `TerminalAwaitingPositionSync` after the
    /// snapshot was initiated.
    state_version: u64,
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

/// Captured identity + state version of a pending position-sync reservation captured strictly
/// BEFORE initiating an authoritative `clearinghouseState` HTTP snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PositionSyncTarget {
    Twap {
        twap_id: u64,
        state_version: u64,
    },
    StartupPositionLag {
        instrument_id: InstrumentId,
        state_version: u64,
    },
}

/// Conservative exposure reservation for an instrument whose post-`twapHistory` authoritative
/// venue position snapshot exceeded local `Cache` during cold start or account-wide recovery
/// retry (e.g., a TWAP filled its final slice and turned terminal between position bootstrap and
/// `twapHistory`). Released via the same `(target, state_version)` causal snapshot rule once
/// local `Cache` catches up to a subsequent quiescent authoritative venue snapshot.
#[derive(Clone, Debug)]
struct StartupPositionLag {
    reserved_qty: Decimal,
    fallback_ref_px: Decimal,
    state_version: u64,
}

/// Input describing a post-`twapHistory` authoritative position lag discovered during startup
/// or account-wide recovery reconciliation.
#[derive(Clone, Debug)]
pub struct StartupPositionLagInput {
    pub instrument_id: InstrumentId,
    pub lag_qty: Decimal,
    pub fallback_ref_px: Decimal,
}

/// Structured metadata for an opening native TWAP whose submission returned `OutcomeUnknown`
/// (or was loaded as an unconfirmed SQLite `native_order_attempts` row on restart).
#[derive(Clone, Debug)]
pub struct UnknownNativeTwapInput {
    pub cid: ClientOrderId,
    pub attempt_seq: Option<i64>,
    pub instrument_id: InstrumentId,
    pub qty: Option<Decimal>,
    pub fallback_ref_px: Decimal,
}

/// Opening native TWAP whose submission returned `OutcomeUnknown` (transport timeout/disconnect)
/// or was loaded as an unconfirmed SQLite attempt across restart; stays conservatively reserved
/// fail-closed until explicitly bound to a verified venue `twap_id` or dismissed by an operator.
#[derive(Clone, Debug)]
struct UnknownNativeTwap {
    instrument_id: InstrumentId,
    qty: Option<Decimal>,
    fallback_ref_px: Decimal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StagedRiskLimitMutation {
    Clear,
    Configure {
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    },
}

/// Valuation of a single in-flight smart-order child reservation in [`RiskAdmissionGate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParentChildValuation {
    /// Fixed notional (e.g. from known order price, `price_bound`, or live submission budget).
    FixedNotional(Decimal),
    /// Quantity-only reservation for an unpriced child (e.g. recovered `Swarm`/`LocalTwap` market
    /// child with no `active_child_price`, no `price_bound`, and no order price).
    ///
    /// Dynamically valued at `leaves_qty * live_quote_conservative_px` whenever `Cache` has a
    /// positive quote for the instrument, and fails closed (blocks exposure-increasing orders on
    /// that instrument under `max_market_exposure`) whenever no positive `Cache` quote exists.
    UnpricedQty(Decimal),
}

impl ParentChildValuation {
    fn normalized(self) -> Self {
        match self {
            Self::FixedNotional(n) => Self::FixedNotional(n.max(Decimal::ZERO)),
            Self::UnpricedQty(q) => Self::UnpricedQty(q.max(Decimal::ZERO)),
        }
    }
}

#[derive(Clone, Debug)]
struct ParentAlgoReservation {
    instrument_id: InstrumentId,
    /// Unallocated remaining fixed notional budget still held by the parent algo.
    reserved_remaining_notional: Decimal,
    /// Unallocated remaining unpriced quantity held by a parked active parent awaiting deferred
    /// startup recovery when no order/bound price exists (valued dynamically from live `Cache`
    /// quote, or fail-closed if no quote exists).
    reserved_unpriced_qty: Decimal,
    /// Per-child allocated valuation while each child is in-flight (excluded when the child is
    /// already counted with a positive price in `Cache::orders_open()` so parent + child are never
    /// double-counted).
    allocated_children: HashMap<ClientOrderId, ParentChildValuation>,
    /// `true` while the parent remains active; once terminal (`release_parent_algo`), canceled or
    /// unfilled child budget is no longer refunded to `reserved_remaining_notional`.
    active: bool,
}

#[derive(Debug, Default)]
struct RiskGateState {
    settings: AccountRiskSettings,
    /// Monotonic FIFO commit sequence of the most recently applied `settings.paused` mutation so
    /// an out-of-order async reply from an earlier `resume`/`halt` can NEVER overwrite a newer
    /// SQLite-committed pause state.
    paused_commit_seq: u64,
    /// Monotonic local sequence assigned in `prepare_set_paused` for every `halt` and `resume`
    /// transition so deferred `resume` side effects can verify no newer `halt` arrived while
    /// waiting for an earlier in-flight `halt` latch to unwind.
    next_pause_issue_seq: u64,
    /// Latest `issue_seq` assigned to any `halt` (`paused = true`) transition.
    latest_halt_issue_seq: u64,
    /// Number of `halt` (`paused = true`) persistence transitions currently in flight; while
    /// non-zero, `opening_blocked_locked()` stays `true` fail-closed.
    in_flight_halts: usize,
    /// Deferred winning `resume` awaiting `!opening_blocked_locked()` (release of earlier in-flight
    /// `halt` latches, native TWAP reconciliation under `max_market_exposure`, post-restore
    /// reconciliation, startup intent cleanup, or any other opening blocker) before invoking
    /// `SmartOrderManager::on_resume()`.
    pending_resume: Option<PendingResume>,
    /// Optional staged SQLite risk-limit mutation deferred until live host activation succeeds.
    pending_risk_limit_commit: Option<StagedRiskLimitMutation>,
    /// In-flight or backtest-buffered opening reservations keyed by `ClientOrderId`.
    reservations: HashMap<ClientOrderId, (InstrumentId, Decimal)>,
    /// Opening local smart-order parent budget pools keyed by `parent_id`.
    parent_algos: HashMap<String, ParentAlgoReservation>,
    /// Cumulative terminal release count per `parent_id` (guarantees strictly single release).
    parent_algo_release_counts: HashMap<String, u64>,
    /// Active opening native TWAPs keyed by venue `twap_id`, valued by quantity × live price.
    active_twaps: BTreeMap<u64, ActiveNativeTwap>,
    /// Post-`twapHistory` cold-start/recovery position lag reservations keyed by `InstrumentId`.
    startup_position_lags: HashMap<InstrumentId, StartupPositionLag>,
    /// Monotonic state-version counter for causal position-snapshot ownership checks.
    next_twap_state_version: u64,
    /// Unconfirmed / unknown-receipt opening native TWAPs (fail-closed exposure protection).
    unknown_twaps: HashMap<ClientOrderId, UnknownNativeTwap>,
    /// Set if startup TWAP history reconciliation is pending or failed while `max_market_exposure`
    /// is active (blocks new openings fail-closed until reconciled, while `reduce_only` remains allowed).
    twap_reconcile_required: bool,
    /// Monotonic owner epoch loaded from `db_meta.owner_epoch` (defaults to `1` for in-memory).
    owner_epoch: u64,
    /// Set when the live intent DB was restored from backup (`db_meta.restored_requires_reconcile = 1`);
    /// blocks new opening orders fail-closed until startup reconciliation completes cleanly.
    restored_reconcile_required: bool,
    /// Set while startup cleanup of authoritatively terminal persisted `order_intents` is pending
    /// or failed; blocks new opening orders fail-closed (closing venue `opening_gate` and keeping
    /// `RiskEngine` in `TradingState::Reducing`) while preserving safe cancel and reduce-only flow.
    startup_intent_cleanup_blocked: bool,
    /// Set while a crash-recoverable `nuke` task is actively running (or loaded in an in-progress
    /// state on startup); prevents `resume` from unpausing mid-nuke.
    nuke_in_progress: bool,
    /// Optional per-order-leg sliding-window submit rate limiter shared across single orders,
    /// brackets/scales, and batch `SubmitOrderList` submissions.
    submit_rate_limiter: Option<OrderSubmitRateLimiter>,
}

impl RiskGateState {
    fn next_state_version(&mut self) -> u64 {
        self.next_twap_state_version = self.next_twap_state_version.saturating_add(1);
        self.next_twap_state_version
    }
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
        let (limit, window, canonical) = velo_command::protocol::parse_order_rate_limit(spec)?;
        Ok(Self {
            spec: canonical,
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

/// Parses a Nautilus-format rate limit string (`<limit>/<HH:MM:SS>`) into `(limit, window)`
/// using the shared `velo_command::protocol::parse_order_rate_limit` parser.
///
/// # Errors
///
/// Returns an error string if the format, count, or duration is invalid or overflows.
pub fn parse_order_rate_limit(input: &str) -> Result<(usize, Duration), String> {
    velo_command::protocol::parse_order_rate_limit(input).map(|(limit, window, _)| (limit, window))
}

impl RiskAdmissionGate {
    fn from_store(
        store: Arc<dyn RiskStateStore>,
        staged_override: Option<(bool, Option<Decimal>, Option<Decimal>)>,
    ) -> anyhow::Result<Self> {
        let mut settings = store.load_risk_settings()?;
        let owner_epoch = store.owner_epoch();
        let restored_reconcile_required = store.restored_requires_reconcile();
        let mut nuke_in_progress = false;
        let mut paused_commit_seq = 0u64;
        if let Some(status) = store.load_latest_nuke_startup_status()? {
            if status.in_progress {
                nuke_in_progress = true;
            }
            if status.requires_startup_latch && !settings.paused {
                let (updated, commit_seq) = store.set_risk_paused_with_seq(true)?;
                settings = updated;
                paused_commit_seq = commit_seq;
            }
        }
        let pending_risk_limit_commit = match staged_override {
            Some((true, _, _)) => {
                settings.max_order_notional = None;
                settings.max_market_exposure = None;
                Some(StagedRiskLimitMutation::Clear)
            }
            Some((false, max_order_notional, max_market_exposure))
                if max_order_notional.is_some() || max_market_exposure.is_some() =>
            {
                if let Some(limit) = max_order_notional {
                    settings.max_order_notional = Some(limit);
                }
                if let Some(limit) = max_market_exposure {
                    settings.max_market_exposure = Some(limit);
                }
                Some(StagedRiskLimitMutation::Configure {
                    max_order_notional,
                    max_market_exposure,
                })
            }
            _ => None,
        };
        Ok(Self {
            store: Some(store),
            state: Arc::new(Mutex::new(RiskGateState {
                settings,
                paused_commit_seq,
                pending_risk_limit_commit,
                owner_epoch,
                restored_reconcile_required,
                nuke_in_progress,
                ..RiskGateState::default()
            })),
            opening_gates: Arc::new(Mutex::new(Vec::new())),
        })
    }

    /// Creates a store-backed risk gate (for `mainnet` / `testnet`), loading persisted settings,
    /// `owner_epoch`, emergency nuke startup latches, and `restored_requires_reconcile`.
    ///
    /// # Errors
    ///
    /// Returns an error if loading persisted risk settings or emergency nuke state fails.
    pub fn with_store(store: Arc<dyn RiskStateStore>) -> anyhow::Result<Self> {
        Self::from_store(store, None)
    }

    /// Creates a store-backed risk gate with in-memory staged risk-limit overrides WITHOUT mutating
    /// persistent risk limits yet. Performs the exact same fatal emergency nuke state validation
    /// and startup latch initialization as [`Self::with_store`]. Call
    /// [`Self::commit_staged_risk_limits`] ONLY after live host startup, auth, and readiness
    /// succeed so failed activations leave pre-existing persisted caps untouched.
    ///
    /// # Errors
    ///
    /// Returns an error if loading existing persisted risk settings or emergency nuke state fails.
    pub fn with_store_staged_limits(
        store: Arc<dyn RiskStateStore>,
        clear_risk_limits: bool,
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> anyhow::Result<Self> {
        Self::from_store(
            store,
            Some((clear_risk_limits, max_order_notional, max_market_exposure)),
        )
    }

    /// Persists any staged risk-limit overrides to the backing store once live activation succeeds.
    /// No-op when no staged mutation is pending or when the risk gate is in-memory.
    ///
    /// # Errors
    ///
    /// Returns an error if persisting the staged mutation fails.
    pub fn commit_staged_risk_limits(&self) -> anyhow::Result<()> {
        let pending = {
            self.state
                .lock()
                .expect("risk gate state poisoned")
                .pending_risk_limit_commit
        };
        let Some(mutation) = pending else {
            return Ok(());
        };
        if let Some(store) = &self.store {
            match mutation {
                StagedRiskLimitMutation::Clear => {
                    store.clear_risk_limits()?;
                }
                StagedRiskLimitMutation::Configure {
                    max_order_notional,
                    max_market_exposure,
                } => {
                    store.configure_risk_limits(max_order_notional, max_market_exposure)?;
                }
            }
        }
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .pending_risk_limit_commit = None;
        Ok(())
    }

    /// Creates an in-memory risk gate (for `paper`, `backtest`, and `replay`).
    #[must_use]
    pub fn in_memory(
        max_order_notional: Option<Decimal>,
        max_market_exposure: Option<Decimal>,
    ) -> Self {
        Self {
            store: None,
            state: Arc::new(Mutex::new(RiskGateState {
                settings: AccountRiskSettings {
                    paused: false,
                    max_order_notional,
                    max_market_exposure,
                },
                owner_epoch: 1,
                ..RiskGateState::default()
            })),
            opening_gates: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Returns the recorded `owner_epoch` from `db_meta` (or `1` for in-memory gates).
    #[must_use]
    pub fn owner_epoch(&self) -> u64 {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .owner_epoch
    }

    /// Validates that a caller's expected `owner_epoch` matches the active DB epoch, rejecting
    /// stale epochs after a controlled backup restore.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] with code `"stale_owner_epoch"` if `expected_epoch` does not
    /// match [`Self::owner_epoch`].
    pub fn validate_owner_epoch(&self, expected_epoch: u64) -> Result<(), CommandError> {
        let current = self.owner_epoch();
        if expected_epoch != current {
            return Err(CommandError::new(
                "stale_owner_epoch",
                format!(
                    "Stale owner_epoch {expected_epoch} rejected (current owner_epoch is {current}); refresh status after restore before retrying."
                ),
            ));
        }
        Ok(())
    }

    fn is_paused_locked(guard: &RiskGateState) -> bool {
        guard.settings.paused || guard.in_flight_halts > 0
    }

    /// Returns `true` when opening orders are paused OR a `halt` persistence is currently in flight.
    #[must_use]
    pub fn is_paused_or_halting(&self) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        Self::is_paused_locked(&guard)
    }

    /// Returns `true` while at least one `halt` (`paused = true`) persistence transition is
    /// currently in flight (`in_flight_halts > 0`).
    #[must_use]
    pub fn has_in_flight_halt(&self) -> bool {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .in_flight_halts
            > 0
    }

    fn opening_blocked_locked(guard: &RiskGateState) -> bool {
        Self::is_paused_locked(guard)
            || guard.restored_reconcile_required
            || guard.startup_intent_cleanup_blocked
            || guard.nuke_in_progress
            || (guard.twap_reconcile_required && guard.settings.max_market_exposure.is_some())
    }

    fn pending_resume_still_latest_locked(guard: &RiskGateState, pending: PendingResume) -> bool {
        !guard.settings.paused
            && guard.paused_commit_seq == pending.commit_seq
            && pending.issue_seq > guard.latest_halt_issue_seq
            && !guard.nuke_in_progress
    }

    /// Returns the latest monotonic local issue sequence assigned to any `halt` transition.
    #[must_use]
    pub fn latest_halt_issue_seq(&self) -> u64 {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .latest_halt_issue_seq
    }

    /// Arms a deferred winning `resume` keyed to `(issue_seq, commit_seq)` so callers can run
    /// `on_resume()` once `!opening_blocked_locked()` holds (every opening blocker—including
    /// in-flight `halt` latches, native TWAP reconciliation under `max_market_exposure`,
    /// post-restore reconciliation, and startup intent cleanup—has cleared), while re-verifying
    /// that this `resume` is still the latest pause control command.
    #[must_use]
    pub fn arm_pending_resume(&self, issue_seq: u64, commit_seq: u64) -> PendingResumeArmOutcome {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let candidate = PendingResume {
            issue_seq,
            commit_seq,
        };
        if !Self::pending_resume_still_latest_locked(&guard, candidate) {
            return PendingResumeArmOutcome::Superseded;
        }
        if !Self::opening_blocked_locked(&guard) {
            guard.pending_resume = None;
            return PendingResumeArmOutcome::ReadyNow;
        }
        guard.pending_resume = Some(candidate);
        PendingResumeArmOutcome::Armed
    }

    /// Returns `true` while a deferred winning `resume` is still armed and has not been
    /// superseded by a newer `halt`, `nuke`, or newer pause commit.
    #[must_use]
    pub fn has_pending_resume(&self) -> bool {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let Some(pending) = guard.pending_resume else {
            return false;
        };
        if !Self::pending_resume_still_latest_locked(&guard, pending) {
            guard.pending_resume = None;
            return false;
        }
        true
    }

    /// Consumes a deferred winning `resume` strictly once `!opening_blocked_locked()` holds
    /// (every opening blocker has cleared, including in-flight `halt` latches and native TWAP
    /// reconciliation under `max_market_exposure`) and verifies it is still the latest pause
    /// control command.
    #[must_use]
    pub fn take_ready_pending_resume(&self) -> bool {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let Some(pending) = guard.pending_resume else {
            return false;
        };
        if !Self::pending_resume_still_latest_locked(&guard, pending) {
            guard.pending_resume = None;
            return false;
        }
        if Self::opening_blocked_locked(&guard) {
            return false;
        }
        guard.pending_resume = None;
        true
    }

    fn sync_opening_gates(&self, opening_blocked: bool) {
        let gates = self.opening_gates.lock().expect("opening gates poisoned");
        for gate in gates.iter() {
            if opening_blocked {
                gate.close();
            } else {
                gate.open();
            }
        }
    }

    /// Marks whether a crash-recoverable `nuke` task is actively executing, preventing `resume`
    /// from unpausing mid-nuke.
    pub fn set_nuke_in_progress(&self, active: bool) {
        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.nuke_in_progress = active;
            if active {
                guard.pending_resume = None;
            }
            Self::opening_blocked_locked(&guard)
        };
        if opening_blocked {
            self.sync_opening_gates(true);
        }
    }

    /// Returns `true` while an emergency `nuke` task is actively executing.
    #[must_use]
    pub fn is_nuke_in_progress(&self) -> bool {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .nuke_in_progress
    }

    /// Returns `true` when new opening orders are blocked pending post-restore reconciliation.
    #[must_use]
    pub fn restored_reconcile_required(&self) -> bool {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .restored_reconcile_required
    }

    /// Sets the in-memory post-restore reconciliation latch (primarily for tests).
    pub fn set_restored_reconcile_required(&self, required: bool) {
        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.restored_reconcile_required = required;
            Self::opening_blocked_locked(&guard)
        };
        self.sync_opening_gates(opening_blocked);
    }

    /// Returns `true` when startup cleanup of authoritatively terminal persisted `order_intents`
    /// is still pending or failed fail-closed.
    #[must_use]
    pub fn startup_intent_cleanup_blocked(&self) -> bool {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .startup_intent_cleanup_blocked
    }

    /// Arms or clears the fail-closed startup terminal `order_intents` cleanup latch,
    /// immediately syncing all registered venue `opening_gate`s.
    pub fn set_startup_intent_cleanup_blocked(&self, blocked: bool) {
        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.startup_intent_cleanup_blocked = blocked;
            Self::opening_blocked_locked(&guard)
        };
        self.sync_opening_gates(opening_blocked);
    }

    /// Clears `db_meta.restored_requires_reconcile = 0` once startup reconciliation completes
    /// cleanly, releasing the post-restore opening-order block (unless explicitly `paused`).
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if persisting the cleared flag to SQLite fails.
    pub fn complete_restored_reconcile(&self) -> Result<(), CommandError> {
        if let Some(store) = &self.store {
            store
                .clear_restored_reconcile_flag()
                .map_err(|e| CommandError::new("risk_unavailable", e.to_string()))?;
        }
        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.restored_reconcile_required = false;
            Self::opening_blocked_locked(&guard)
        };
        self.sync_opening_gates(opening_blocked);
        Ok(())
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

    /// Registers a venue `opening_gate` that will mirror `halt` / `resume` and reconcile gating.
    pub fn register_opening_gate(&self, gate: Arc<dyn OpeningGate>) {
        let blocked = {
            let guard = self.state.lock().expect("risk gate state poisoned");
            Self::opening_blocked_locked(&guard)
        };
        if blocked {
            gate.close();
        } else {
            gate.open();
        }
        self.opening_gates
            .lock()
            .expect("opening gates poisoned")
            .push(gate);
    }

    /// Synchronizes current persisted `paused`, reconciliation latches, and `max_order_notional`
    /// into Nautilus `RiskEngine`.
    pub fn sync_to_risk_engine(
        &self,
        risk_engine: &Rc<RefCell<RiskEngine>>,
        instruments: &[InstrumentId],
    ) {
        let (settings, opening_blocked) = {
            let guard = self.state.lock().expect("risk gate state poisoned");
            (guard.settings.clone(), Self::opening_blocked_locked(&guard))
        };
        let mut engine = risk_engine.borrow_mut();
        let target_state = if opening_blocked {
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

    /// Validates and prepares a `paused` state transition before persisting to SQLite.
    ///
    /// When `paused == true`, immediately arms the fail-closed `in_flight_halts` latch (kept armed
    /// via the returned RAII [`PreparedPauseTransition`] until [`Self::finish_set_paused`] or drop),
    /// switches `RiskEngine` to `TradingState::Reducing`, and closes all registered venue
    /// `opening_gate`s before any blocking store write so concurrent opening orders are blocked at
    /// once.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] (`nuke_in_progress`) if attempting to unpause while an emergency
    /// `nuke` task is actively executing.
    pub fn prepare_set_paused(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<PreparedPauseTransition, CommandError> {
        if !paused && self.is_nuke_in_progress() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Cannot resume opening orders while an emergency nuke task is in progress.",
            ));
        }

        let issue_seq = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.next_pause_issue_seq = guard.next_pause_issue_seq.saturating_add(1);
            let seq = guard.next_pause_issue_seq;
            if paused {
                guard.latest_halt_issue_seq = seq;
                guard.in_flight_halts = guard.in_flight_halts.saturating_add(1);
                // Any newer `halt` immediately invalidates any earlier deferred `resume`.
                guard.pending_resume = None;
            }
            seq
        };

        // Arm fail-closed in-flight halt latch and close gates BEFORE persisting so concurrent
        // openings (and concurrent earlier resumes) cannot reopen gates while halt is in flight.
        if paused {
            if let Some(engine) = risk_engine {
                engine
                    .borrow_mut()
                    .set_trading_state(TradingState::Reducing);
            }
            self.sync_opening_gates(true);
        }

        Ok(PreparedPauseTransition {
            gate: self.clone(),
            store: self.store.clone(),
            paused,
            halt_armed: paused,
            issue_seq,
        })
    }

    /// Aborts a prepared `paused` transition after durable persistence failed, releasing any
    /// in-flight halt latch and re-synchronizing `RiskEngine` and venue `opening_gate`s to the
    /// latest committed state.
    pub fn abort_set_paused(
        &self,
        mut transition: PreparedPauseTransition,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) {
        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            if transition.halt_armed {
                transition.halt_armed = false;
                guard.in_flight_halts = guard.in_flight_halts.saturating_sub(1);
            }
            Self::opening_blocked_locked(&guard)
        };

        if let Some(engine) = risk_engine {
            engine.borrow_mut().set_trading_state(if opening_blocked {
                TradingState::Reducing
            } else {
                TradingState::Active
            });
        }

        self.sync_opening_gates(opening_blocked);
    }

    /// Completes a `paused` state transition in memory after any durable store write succeeded,
    /// applying `paused` ONLY when `commit_seq` is strictly newer than the last applied FIFO
    /// commit sequence (or `0` for in-memory gates), atomically releasing any in-flight halt
    /// latch, and synchronizing `RiskEngine` and all venue `opening_gate`s.
    ///
    /// Returns the resulting [`RiskStatus`] together with [`PauseApplyOutcome::Applied`] when this
    /// transition won and was applied, or [`PauseApplyOutcome::Superseded`] when a newer commit
    /// sequence had already been applied so callers can skip stale side effects.
    pub fn finish_set_paused(
        &self,
        mut transition: PreparedPauseTransition,
        commit_seq: u64,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> (RiskStatus, PauseApplyOutcome) {
        let (outcome, opening_blocked) = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            let commit_won = if commit_seq == 0 {
                guard.paused_commit_seq = guard.paused_commit_seq.saturating_add(1);
                guard.settings.paused = transition.paused;
                true
            } else if commit_seq > guard.paused_commit_seq {
                guard.paused_commit_seq = commit_seq;
                guard.settings.paused = transition.paused;
                true
            } else {
                false
            };
            if transition.halt_armed {
                transition.halt_armed = false;
                guard.in_flight_halts = guard.in_flight_halts.saturating_sub(1);
            }
            let outcome = if !commit_won {
                PauseApplyOutcome::Superseded
            } else if transition.paused {
                guard.pending_resume = None;
                PauseApplyOutcome::Applied
            } else {
                let candidate = PendingResume {
                    issue_seq: transition.issue_seq,
                    commit_seq: guard.paused_commit_seq,
                };
                if !Self::pending_resume_still_latest_locked(&guard, candidate) {
                    guard.pending_resume = None;
                    PauseApplyOutcome::Superseded
                } else if Self::opening_blocked_locked(&guard) {
                    PauseApplyOutcome::AppliedDeferred {
                        issue_seq: candidate.issue_seq,
                        commit_seq: candidate.commit_seq,
                    }
                } else {
                    guard.pending_resume = None;
                    PauseApplyOutcome::Applied
                }
            };
            (outcome, Self::opening_blocked_locked(&guard))
        };

        if let Some(engine) = risk_engine {
            engine.borrow_mut().set_trading_state(if opening_blocked {
                TradingState::Reducing
            } else {
                TradingState::Active
            });
        }

        self.sync_opening_gates(opening_blocked);

        (self.status(), outcome)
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
        let transition = self.prepare_set_paused(paused, risk_engine)?;
        let commit_seq = if let Some(store) = transition.store() {
            match store.set_risk_paused_with_seq(paused) {
                Ok((_, seq)) => seq,
                Err(e) => {
                    self.abort_set_paused(transition, risk_engine);
                    return Err(CommandError::new("risk_unavailable", e.to_string()));
                }
            }
        } else {
            0
        };
        Ok(self
            .finish_set_paused(transition, commit_seq, risk_engine)
            .0)
    }

    /// Records an in-flight or backtest-buffered opening order reservation.
    pub fn reserve(
        &self,
        client_order_id: ClientOrderId,
        instrument_id: InstrumentId,
        notional: Decimal,
    ) {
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

    /// Checks and consumes `legs` from the shared per-order-leg submit rate limiter (used for
    /// `reduce_only` smart-order children that do not draw from an opening parent budget pool).
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] with code `"order_denied"` if the submit rate limit is exceeded.
    pub fn check_submit_rate_limit(&self, legs: usize) -> Result<(), CommandError> {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if let Some(limiter) = guard.submit_rate_limiter.as_mut() {
            limiter.try_acquire(legs, Instant::now())?;
        }
        Ok(())
    }

    /// Reserves total opening notional budget once for a local smart-order parent (`Chase`,
    /// `Swarm`, `LocalTwap`) so child slices draw from this parent pool without double-counting
    /// parent + child exposure.
    ///
    /// Callers skip this method when `reduce_only == true`.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if the account is paused/latched/reconciling or if reserving
    /// `total_notional` would exceed `max_market_exposure`.
    pub fn reserve_parent_algo(
        &self,
        parent_id: &str,
        instrument_id: InstrumentId,
        total_notional: Decimal,
        cache: &Cache,
        ref_price: Option<Decimal>,
    ) -> Result<(), CommandError> {
        if total_notional <= Decimal::ZERO {
            return Err(CommandError::new(
                "risk_price_unbounded",
                "Smart-order parent notional must be positive for risk reservation",
            ));
        }
        if let Some(px) = ref_price
            && px <= Decimal::ZERO
        {
            return Err(CommandError::new(
                "risk_price_unbounded",
                "Smart-order reference price must be positive for risk reservation",
            ));
        }

        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if Self::is_paused_locked(&guard) {
            return Err(CommandError::new(
                "risk_paused",
                "Opening orders are paused for this account. Use 'resume' to resume opening.",
            ));
        }
        if guard.nuke_in_progress {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Opening orders are blocked while an emergency nuke task is in progress.",
            ));
        }
        if guard.restored_reconcile_required {
            return Err(CommandError::new(
                "reconciliation_required",
                "Database was restored from backup; opening orders are blocked until startup reconciliation completes.",
            ));
        }
        if guard.startup_intent_cleanup_blocked {
            return Err(CommandError::new(
                "reconciliation_required",
                "Startup terminal order-intent cleanup has not completed; opening orders are blocked fail-closed.",
            ));
        }
        if let Some(limit) = guard.settings.max_market_exposure {
            if guard.twap_reconcile_required {
                return Err(CommandError::new(
                    "risk_market_limit",
                    "Unable to verify active native TWAP exposure from venue; refusing opening smart order until TWAP history reconciles",
                ));
            }
            let (observed, active_cids) = observed_market_exposure(cache, instrument_id);
            let net_reserved = compute_total_reserved_exposure(
                &guard,
                cache,
                &active_cids,
                instrument_id,
                Some(parent_id),
            )?;
            let total = observed
                .checked_add(net_reserved)
                .and_then(|v| v.checked_add(total_notional))
                .ok_or_else(|| CommandError::new("risk_unavailable", "Market exposure overflow"))?;
            if total > limit {
                return Err(CommandError::new(
                    "risk_market_limit",
                    format!(
                        "Market exposure exceeds {limit} (venue {observed}, reserved {net_reserved}, new {total_notional})"
                    ),
                ));
            }
        }

        guard.parent_algos.insert(
            parent_id.to_owned(),
            ParentAlgoReservation {
                instrument_id,
                reserved_remaining_notional: total_notional,
                reserved_unpriced_qty: Decimal::ZERO,
                allocated_children: HashMap::new(),
                active: true,
            },
        );
        Ok(())
    }

    /// Restores a persisted parent-algo reservation during startup recovery without double-counting
    /// an already-open venue child order or consuming submit rate-limit tokens.
    ///
    /// - `unallocated_remaining_notional` may be `0` when `recovered_open_child` is `Some(...)`
    ///   (e.g. a `Chase` parent whose entire remaining quantity is already resting in `Cache`).
    /// - When `recovered_open_child` is already present in `Cache::orders_open()`, its exposure is
    ///   already counted in `observed_market_exposure`, so only `unallocated_remaining_notional` is
    ///   added against `max_market_exposure`.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if opening orders are blocked, inputs are non-positive, TWAP
    /// reconciliation is pending under `max_market_exposure`, or total exposure exceeds the cap.
    pub fn restore_parent_algo(
        &self,
        parent_id: &str,
        instrument_id: InstrumentId,
        unallocated_remaining_notional: Decimal,
        recovered_open_child: Option<(ClientOrderId, Decimal)>,
        cache: &Cache,
        ref_price: Option<Decimal>,
    ) -> Result<(), CommandError> {
        if unallocated_remaining_notional < Decimal::ZERO {
            return Err(CommandError::new(
                "risk_price_unbounded",
                "Smart-order unallocated notional must be non-negative for recovery",
            ));
        }
        if let Some((_, open_notional)) = recovered_open_child
            && open_notional <= Decimal::ZERO
        {
            return Err(CommandError::new(
                "risk_price_unbounded",
                "Recovered open smart-order child notional must be positive",
            ));
        }
        if unallocated_remaining_notional <= Decimal::ZERO && recovered_open_child.is_none() {
            return Err(CommandError::new(
                "risk_price_unbounded",
                "Smart-order recovery requires positive unallocated notional or an open child order",
            ));
        }
        if let Some(px) = ref_price
            && px <= Decimal::ZERO
        {
            return Err(CommandError::new(
                "risk_price_unbounded",
                "Smart-order reference price must be positive for recovery",
            ));
        }

        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if Self::is_paused_locked(&guard) {
            return Err(CommandError::new(
                "risk_paused",
                "Opening orders are paused for this account. Use 'resume' to resume opening.",
            ));
        }
        if guard.nuke_in_progress {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Opening orders are blocked while an emergency nuke task is in progress.",
            ));
        }
        if guard.restored_reconcile_required {
            return Err(CommandError::new(
                "reconciliation_required",
                "Database was restored from backup; opening orders are blocked until startup reconciliation completes.",
            ));
        }
        if guard.startup_intent_cleanup_blocked {
            return Err(CommandError::new(
                "reconciliation_required",
                "Startup terminal order-intent cleanup has not completed; opening orders are blocked fail-closed.",
            ));
        }
        if let Some(limit) = guard.settings.max_market_exposure {
            if guard.twap_reconcile_required {
                return Err(CommandError::new(
                    "risk_market_limit",
                    "Unable to verify active native TWAP exposure from venue; refusing recovered smart order until TWAP history reconciles",
                ));
            }
            let (observed, active_cids) = observed_market_exposure(cache, instrument_id);
            let net_reserved = compute_total_reserved_exposure(
                &guard,
                cache,
                &active_cids,
                instrument_id,
                Some(parent_id),
            )?;
            let uncounted_open_child = recovered_open_child
                .as_ref()
                .filter(|(cid, _)| !active_cids.contains(cid))
                .map_or(Decimal::ZERO, |(_, n)| *n);
            let additional = unallocated_remaining_notional
                .checked_add(uncounted_open_child)
                .ok_or_else(|| CommandError::new("risk_unavailable", "Market exposure overflow"))?;
            let total = observed
                .checked_add(net_reserved)
                .and_then(|v| v.checked_add(additional))
                .ok_or_else(|| CommandError::new("risk_unavailable", "Market exposure overflow"))?;
            if total > limit {
                return Err(CommandError::new(
                    "risk_market_limit",
                    format!(
                        "Market exposure exceeds {limit} (venue {observed}, reserved {net_reserved}, recovered {additional})"
                    ),
                ));
            }
        }

        let mut allocated_children = HashMap::new();
        if let Some((cid, open_notional)) = recovered_open_child {
            allocated_children.insert(cid, ParentChildValuation::FixedNotional(open_notional));
        }
        guard.parent_algos.insert(
            parent_id.to_owned(),
            ParentAlgoReservation {
                instrument_id,
                reserved_remaining_notional: unallocated_remaining_notional,
                reserved_unpriced_qty: Decimal::ZERO,
                allocated_children,
                active: true,
            },
        );
        Ok(())
    }

    /// Transfers child-order notional budget from `parent_id`'s `reserved_remaining_notional`
    /// into `allocated_children[child_cid]` (enforcing `paused`/`nuke`/`restore` latches,
    /// `twap_reconcile_required`, per-child `max_order_notional`, market-exposure overflow when
    /// price moves above the original parent reservation, and the shared submit rate limiter)
    /// WITHOUT double-counting parent + child exposure.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if opening orders are blocked, the parent reservation is missing,
    /// `child_notional` is non-positive or exceeds `max_order_notional`, overflow would breach
    /// `max_market_exposure`, or the submit rate limit is exceeded.
    pub fn allocate_child_from_parent(
        &self,
        parent_id: &str,
        child_cid: ClientOrderId,
        child_notional: Decimal,
        cache: &Cache,
    ) -> Result<(), CommandError> {
        if child_notional <= Decimal::ZERO {
            return Err(CommandError::new(
                "risk_price_unbounded",
                "Smart-order child notional must be positive for risk allocation",
            ));
        }
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if Self::is_paused_locked(&guard) {
            return Err(CommandError::new(
                "risk_paused",
                "Opening orders are paused for this account. Use 'resume' to resume opening.",
            ));
        }
        if guard.nuke_in_progress {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Opening orders are blocked while an emergency nuke task is in progress.",
            ));
        }
        if guard.restored_reconcile_required {
            return Err(CommandError::new(
                "reconciliation_required",
                "Database was restored from backup; opening orders are blocked until startup reconciliation completes.",
            ));
        }
        if guard.startup_intent_cleanup_blocked {
            return Err(CommandError::new(
                "reconciliation_required",
                "Startup terminal order-intent cleanup has not completed; opening orders are blocked fail-closed.",
            ));
        }
        if let Some(limit) = guard.settings.max_order_notional
            && child_notional > limit
        {
            return Err(CommandError::new(
                "risk_order_limit",
                format!("Order notional {child_notional} exceeds the per-order limit {limit}"),
            ));
        }
        let (instrument_id, reserved_remaining_notional) = match guard.parent_algos.get(parent_id) {
            Some(parent) if parent.active => {
                (parent.instrument_id, parent.reserved_remaining_notional)
            }
            _ => {
                return Err(CommandError::new(
                    "risk_unavailable",
                    format!("No active parent algo budget reservation for {parent_id}"),
                ));
            }
        };
        if let Some(limit) = guard.settings.max_market_exposure {
            if guard.twap_reconcile_required {
                return Err(CommandError::new(
                    "risk_market_limit",
                    "Unable to verify active native TWAP exposure from venue; refusing smart-order child until TWAP history reconciles",
                ));
            }
            let overflow = (child_notional - reserved_remaining_notional).max(Decimal::ZERO);
            if overflow > Decimal::ZERO {
                let (observed, active_cids) = observed_market_exposure(cache, instrument_id);
                let existing_reserved = compute_total_reserved_exposure(
                    &guard,
                    cache,
                    &active_cids,
                    instrument_id,
                    None,
                )?;
                let total = observed
                    .checked_add(existing_reserved)
                    .and_then(|v| v.checked_add(overflow))
                    .ok_or_else(|| {
                        CommandError::new("risk_unavailable", "Market exposure overflow")
                    })?;
                if total > limit {
                    return Err(CommandError::new(
                        "risk_market_limit",
                        format!(
                            "Market exposure exceeds {limit} (venue {observed}, reserved {existing_reserved}, child overflow {overflow})"
                        ),
                    ));
                }
            }
        }
        if let Some(limiter) = guard.submit_rate_limiter.as_mut() {
            limiter.try_acquire(1, Instant::now())?;
        }
        let parent = guard
            .parent_algos
            .get_mut(parent_id)
            .expect("parent checked above");
        let deduct = child_notional.min(parent.reserved_remaining_notional);
        parent.reserved_remaining_notional -= deduct;
        parent.allocated_children.insert(
            child_cid,
            ParentChildValuation::FixedNotional(child_notional),
        );
        Ok(())
    }

    /// Settles a terminal child order against `parent_id`'s budget pool:
    /// - Removes `child_cid` from `allocated_children`.
    /// - Filled notional is NOT returned to the parent pool (it is now covered by live `Cache`
    ///   position exposure).
    /// - Unfilled/canceled notional returns to `reserved_remaining_notional` if the parent is
    ///   still active (allowing `Chase` re-pegs to reuse the exact parent budget).
    pub fn settle_parent_child(
        &self,
        parent_id: &str,
        child_cid: &ClientOrderId,
        filled_notional: Decimal,
        unfilled_notional: Decimal,
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let remove_parent = if let Some(parent) = guard.parent_algos.get_mut(parent_id) {
            if let Some(valuation) = parent.allocated_children.remove(child_cid)
                && parent.active
                && let ParentChildValuation::FixedNotional(allocated) = valuation
            {
                let max_refundable =
                    (allocated - filled_notional.max(Decimal::ZERO)).max(Decimal::ZERO);
                let refund = unfilled_notional.max(Decimal::ZERO).min(max_refundable);
                parent.reserved_remaining_notional += refund;
            }
            !parent.active && parent.allocated_children.is_empty()
        } else {
            false
        };
        if remove_parent && guard.parent_algos.remove(parent_id).is_some() {
            *guard
                .parent_algo_release_counts
                .entry(parent_id.to_owned())
                .or_insert(0) += 1;
        }
    }

    /// Releases all remaining unallocated parent budget once the parent reaches a terminal state.
    /// Any still-in-flight child allocation stays tracked until [`Self::settle_parent_child`]
    /// settles it, after which the parent entry is removed automatically (strictly once).
    pub fn release_parent_algo(&self, parent_id: &str) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let remove_now = if let Some(parent) = guard.parent_algos.get_mut(parent_id) {
            parent.active = false;
            parent.reserved_remaining_notional = Decimal::ZERO;
            parent.reserved_unpriced_qty = Decimal::ZERO;
            parent.allocated_children.is_empty()
        } else {
            false
        };
        if remove_now && guard.parent_algos.remove(parent_id).is_some() {
            *guard
                .parent_algo_release_counts
                .entry(parent_id.to_owned())
                .or_insert(0) += 1;
        }
    }

    /// Registers a closing/canceling parent's already-open or pending recovered child order (e.g.
    /// after a cancel-interrupted restart) so its reservation is tracked while open/pending and
    /// released strictly once upon child terminal confirmation, even if opening orders are paused.
    ///
    /// Never freezes a bogus placeholder: upgrading from [`ParentChildValuation::UnpricedQty`] or
    /// zero notional when a positive [`ParentChildValuation::FixedNotional`] becomes known replaces
    /// the prior entry cleanly, and refreshing [`ParentChildValuation::UnpricedQty`] updates leaves
    /// after offline partial fills.
    pub fn restore_closing_parent_child(
        &self,
        parent_id: &str,
        instrument_id: InstrumentId,
        child_cid: ClientOrderId,
        valuation: ParentChildValuation,
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let entry = guard
            .parent_algos
            .entry(parent_id.to_owned())
            .or_insert_with(|| ParentAlgoReservation {
                instrument_id,
                reserved_remaining_notional: Decimal::ZERO,
                reserved_unpriced_qty: Decimal::ZERO,
                allocated_children: HashMap::new(),
                active: false,
            });
        entry.active = false;
        entry.reserved_remaining_notional = Decimal::ZERO;
        entry.reserved_unpriced_qty = Decimal::ZERO;
        let incoming = valuation.normalized();
        match entry.allocated_children.entry(child_cid) {
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert(incoming);
            }
            std::collections::hash_map::Entry::Occupied(mut o) => match (*o.get(), incoming) {
                (ParentChildValuation::UnpricedQty(_), ParentChildValuation::FixedNotional(n))
                    if n > Decimal::ZERO =>
                {
                    o.insert(ParentChildValuation::FixedNotional(n));
                }
                (ParentChildValuation::UnpricedQty(_), ParentChildValuation::UnpricedQty(q)) => {
                    o.insert(ParentChildValuation::UnpricedQty(q));
                }
                (ParentChildValuation::FixedNotional(cur), next) if cur <= Decimal::ZERO => {
                    o.insert(next);
                }
                (
                    ParentChildValuation::FixedNotional(_),
                    ParentChildValuation::FixedNotional(n),
                ) if n > Decimal::ZERO => {
                    o.insert(ParentChildValuation::FixedNotional(n));
                }
                _ => {}
            },
        }
    }

    /// Registers a conservative temporary reservation for a smart-order parent parked in
    /// `awaiting_startup_reconcile` during slow/incomplete startup reconciliation (covering manual
    /// `Active`/`Paused`, `Canceling`, and strategy-owned parents alike) so exposure remains
    /// protected even if deferred SQLite recovery transiently fails after account `Ready`.
    pub fn restore_deferred_parent_reservation(
        &self,
        parent_id: &str,
        instrument_id: InstrumentId,
        active: bool,
        unallocated_fixed_notional: Decimal,
        unallocated_unpriced_qty: Decimal,
        child: Option<(ClientOrderId, ParentChildValuation)>,
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let mut allocated_children = HashMap::new();
        if let Some((cid, valuation)) = child {
            allocated_children.insert(cid, valuation.normalized());
        }
        guard.parent_algos.insert(
            parent_id.to_owned(),
            ParentAlgoReservation {
                instrument_id,
                reserved_remaining_notional: unallocated_fixed_notional.max(Decimal::ZERO),
                reserved_unpriced_qty: unallocated_unpriced_qty.max(Decimal::ZERO),
                allocated_children,
                active,
            },
        );
    }

    /// Updates the remaining open leaves quantity of an [`ParentChildValuation::UnpricedQty`]
    /// child reservation after a partial fill so exposure does not double-count filled position
    /// alongside unfilled leaves.
    pub fn update_parent_child_unpriced_leaves(
        &self,
        parent_id: &str,
        child_cid: &ClientOrderId,
        remaining_leaves: Decimal,
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if let Some(parent) = guard.parent_algos.get_mut(parent_id)
            && let Some(ParentChildValuation::UnpricedQty(qty)) =
                parent.allocated_children.get_mut(child_cid)
        {
            *qty = remaining_leaves.max(Decimal::ZERO);
        }
    }

    /// Returns the number of times `parent_id`'s parent-algo reservation has reached final
    /// terminal removal (0 while active or awaiting child terminal confirmation, 1 once released).
    #[must_use]
    pub fn parent_algo_release_count(&self, parent_id: &str) -> u64 {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .parent_algo_release_counts
            .get(parent_id)
            .copied()
            .unwrap_or(0)
    }

    /// Returns `true` if `parent_id` currently holds an active or awaiting-child parent reservation.
    #[must_use]
    pub fn has_parent_algo_reservation(&self, parent_id: &str) -> bool {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .parent_algos
            .contains_key(parent_id)
    }

    /// Returns the total currently reserved parent-algo notional on `instrument_id` (excluding any
    /// child orders already counted with a positive price in `Cache::orders_open()`).
    ///
    /// Unpriced reservations are valued dynamically from `Cache::quote(&instrument_id)` when a
    /// positive quote exists (contributing `0` here if no quote is present, while
    /// [`Self::has_unpriced_parent_algo_exposure`] reports the fail-closed unpriced state).
    #[must_use]
    pub fn parent_algo_reserved_exposure(
        &self,
        cache: &Cache,
        instrument_id: InstrumentId,
    ) -> Decimal {
        let (_, active_cids) = observed_market_exposure(cache, instrument_id);
        let guard = self.state.lock().expect("risk gate state poisoned");
        compute_parent_algo_exposure_best_effort(&guard, cache, &active_cids, instrument_id)
    }

    /// Returns `true` if any recovered parent-algo reservation on `instrument_id` currently has
    /// unpriced exposure with no live `Cache` quote available (fail-closed for opening orders).
    #[must_use]
    pub fn has_unpriced_parent_algo_exposure(
        &self,
        cache: &Cache,
        instrument_id: InstrumentId,
    ) -> bool {
        let (_, active_cids) = observed_market_exposure(cache, instrument_id);
        let guard = self.state.lock().expect("risk gate state poisoned");
        compute_parent_algo_exposure(&guard, cache, &active_cids, instrument_id, None).is_err()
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
        let state_version = guard.next_state_version();
        guard.active_twaps.insert(
            twap_id,
            ActiveNativeTwap {
                instrument_id,
                reserved_qty: total_qty,
                fallback_ref_px,
                lifecycle: NativeTwapLifecycle::Running,
                state_version,
            },
        );
    }

    /// Stages all active opening native TWAPs discovered by a full account-wide `twapHistory`
    /// fetch and applies terminal statuses to already-tracked TWAPs WITHOUT clearing
    /// `twap_reconcile_required` yet.
    ///
    /// Callers with `max_market_exposure` enabled MUST follow this with a post-`twapHistory`
    /// authoritative `clearinghouseState` snapshot and then call
    /// [`Self::complete_account_twap_position_reconciliation`].
    pub fn stage_account_twap_history(
        &self,
        restored: &[RestoredNativeTwap],
        all_entries: &[NativeTwapHistoryStatus],
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        for twap in restored {
            if twap.reserved_qty <= Decimal::ZERO {
                continue;
            }
            if !guard.active_twaps.contains_key(&twap.twap_id) {
                let state_version = guard.next_state_version();
                guard.active_twaps.insert(
                    twap.twap_id,
                    ActiveNativeTwap {
                        instrument_id: twap.instrument_id,
                        reserved_qty: twap.reserved_qty,
                        fallback_ref_px: twap.fallback_ref_px,
                        lifecycle: NativeTwapLifecycle::Running,
                        state_version,
                    },
                );
            }
        }
        apply_terminal_history_locked(&mut guard, all_entries);
    }

    /// Completes account-wide TWAP reconciliation when `max_market_exposure` is NOT active
    /// (stages active TWAPs / terminal statuses and clears `twap_reconcile_required`).
    pub fn complete_account_twap_reconciliation_without_limit(
        &self,
        restored: &[RestoredNativeTwap],
        all_entries: &[NativeTwapHistoryStatus],
    ) {
        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            for twap in restored {
                if twap.reserved_qty <= Decimal::ZERO {
                    continue;
                }
                if !guard.active_twaps.contains_key(&twap.twap_id) {
                    let state_version = guard.next_state_version();
                    guard.active_twaps.insert(
                        twap.twap_id,
                        ActiveNativeTwap {
                            instrument_id: twap.instrument_id,
                            reserved_qty: twap.reserved_qty,
                            fallback_ref_px: twap.fallback_ref_px,
                            lifecycle: NativeTwapLifecycle::Running,
                            state_version,
                        },
                    );
                }
            }
            apply_terminal_history_locked(&mut guard, all_entries);
            guard.twap_reconcile_required = false;
            Self::opening_blocked_locked(&guard)
        };
        self.sync_opening_gates(opening_blocked);
    }

    /// Atomically completes account-wide TWAP + post-`twapHistory` authoritative position
    /// reconciliation in one lock acquisition:
    ///
    /// - Re-verifies that `Cache` signed position did not drift during the snapshot
    ///   (`cache_before == cache_after`) for every checked instrument; returns `false` and keeps
    ///   `twap_reconcile_required = true` if any instrument drifted.
    /// - For instruments synced with the authoritative snapshot, releases ONLY the pre-captured
    ///   `(target, state_version)` entries whose `state_version` still matches.
    /// - For instruments where authoritative venue position diverges from `Cache` (e.g., a TWAP
    ///   executed its final slice and turned terminal between position bootstrap and `twapHistory`),
    ///   installs/updates a versioned `StartupPositionLag` reservation so opening orders cannot
    ///   exceed `max_market_exposure` before `Cache` catches up.
    /// - Clears `twap_reconcile_required = false` atomically ONLY when `clear_reconcile_required`
    ///   is `true` (i.e. all supported clearinghouses—including HIP-3—returned complete coverage).
    pub fn complete_account_twap_position_reconciliation(
        &self,
        cache: &Cache,
        cache_before_by_inst: &HashMap<InstrumentId, Decimal>,
        synced_captured_by_inst: &HashMap<InstrumentId, Vec<PositionSyncTarget>>,
        position_lags: &[StartupPositionLagInput],
        clear_reconcile_required: bool,
    ) -> bool {
        for (&inst_id, &before_qty) in cache_before_by_inst {
            let after_qty = observed_signed_position_qty(cache, inst_id);
            if after_qty != before_qty {
                return false;
            }
        }

        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");

            // 1. Release pre-captured sync targets for instruments confirmed quiescent & synced.
            for (&inst_id, captured) in synced_captured_by_inst {
                release_captured_targets_locked(&mut guard, inst_id, captured);
            }

            // 2. Install/refresh versioned startup position lag reservations for any instrument
            //    where authoritative post-`twapHistory` venue position still leads local `Cache`.
            for lag in position_lags {
                if lag.lag_qty <= Decimal::ZERO {
                    continue;
                }
                let state_version = guard.next_state_version();
                guard.startup_position_lags.insert(
                    lag.instrument_id,
                    StartupPositionLag {
                        reserved_qty: lag.lag_qty,
                        fallback_ref_px: lag.fallback_ref_px,
                        state_version,
                    },
                );
            }

            if clear_reconcile_required {
                guard.twap_reconcile_required = false;
            }
            Self::opening_blocked_locked(&guard)
        };
        self.sync_opening_gates(opening_blocked);
        true
    }

    /// Converts an opening native TWAP whose submission returned `OutcomeUnknown` (or was loaded
    /// as an unconfirmed SQLite attempt on restart) into a conservative fail-closed reservation.
    ///
    /// Automatic `twapHistory` reconciliation NEVER heuristically claims or releases this entry;
    /// it remains reserved until an operator explicitly binds a verified `twap_id` via
    /// [`Self::bind_unknown_native_twap`] or confirms non-acceptance via
    /// [`Self::dismiss_unknown_native_twap`].
    pub fn mark_native_twap_unknown(&self, input: UnknownNativeTwapInput) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.reservations.remove(&input.cid);
        let _ = input.attempt_seq;
        guard.unknown_twaps.insert(
            input.cid,
            UnknownNativeTwap {
                instrument_id: input.instrument_id,
                qty: input.qty,
                fallback_ref_px: input.fallback_ref_px,
            },
        );
    }

    /// Explicitly promotes an `OutcomeUnknown` opening native TWAP reservation into a tracked
    /// `ActiveNativeTwap::Running` entry under an operator-verified `venue_twap_id`.
    ///
    /// Never releases exposure directly: the promoted entry remains conservatively reserved until
    /// subsequent authoritative `twapHistory` confirms terminal status (and quiescent post-terminal
    /// `clearinghouseState` position sync if `executed_qty > 0`).
    pub fn bind_unknown_native_twap(
        &self,
        cid: &ClientOrderId,
        venue_twap_id: u64,
    ) -> Option<InstrumentId> {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let unknown = guard.unknown_twaps.remove(cid)?;
        let inst_id = unknown.instrument_id;
        if let Some(qty) = unknown.qty
            && qty > Decimal::ZERO
            && !guard.active_twaps.contains_key(&venue_twap_id)
        {
            let state_version = guard.next_state_version();
            guard.active_twaps.insert(
                venue_twap_id,
                ActiveNativeTwap {
                    instrument_id: inst_id,
                    reserved_qty: qty,
                    fallback_ref_px: unknown.fallback_ref_px,
                    lifecycle: NativeTwapLifecycle::Running,
                    state_version,
                },
            );
        }
        Some(inst_id)
    }

    /// Explicitly dismisses an `OutcomeUnknown` opening native TWAP reservation after operator
    /// verification confirms the venue never accepted or created the TWAP.
    pub fn dismiss_unknown_native_twap(&self, cid: &ClientOrderId) -> bool {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.unknown_twaps.remove(cid).is_some()
    }

    /// Marks whether full account-wide TWAP reconciliation is still required (fail-closed for all
    /// opening orders across the account when `max_market_exposure` is enabled).
    pub fn set_twap_reconcile_required(&self, required: bool) {
        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.twap_reconcile_required = required;
            Self::opening_blocked_locked(&guard)
        };
        self.sync_opening_gates(opening_blocked);
    }

    /// Returns `true` if full account-wide TWAP reconciliation has not yet succeeded.
    #[must_use]
    pub fn needs_account_twap_reconcile(&self) -> bool {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .twap_reconcile_required
    }

    /// Returns `true` when account-wide startup/restore reconciliation is incomplete and actively
    /// blocking new opening orders (either due to a restored DB latch or incomplete account-wide
    /// TWAP/position reconciliation while `max_market_exposure` is configured).
    #[must_use]
    pub fn account_reconcile_blocking(&self) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        guard.restored_reconcile_required
            || guard.startup_intent_cleanup_blocked
            || (guard.twap_reconcile_required && guard.settings.max_market_exposure.is_some())
    }

    /// Records that a `cancel twap` ACK was received.
    ///
    /// Because a cancel ACK carries no executed quantity, this NEVER releases the exposure
    /// reservation; full exposure stays reserved until authoritative `twapHistory` confirms
    /// terminal status (and post-terminal position sync if `executed_qty > 0`).
    pub fn mark_native_twap_cancel_requested(&self, twap_id: u64) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let next_ver = guard.next_state_version();
        if let Some(twap) = guard.active_twaps.get_mut(&twap_id)
            && twap.lifecycle == NativeTwapLifecycle::Running
        {
            twap.lifecycle = NativeTwapLifecycle::CancelRequested;
            twap.state_version = next_ver;
        }
    }

    /// Returns `true` if any tracked active or awaiting-sync native TWAP / startup position-lag
    /// reservation exists for `instrument_id`, or if account-wide TWAP reconciliation is still
    /// required.
    ///
    /// Intentionally excludes `unknown_twaps`: `OutcomeUnknown` reservations are NEVER
    /// auto-claimed or auto-released by `twapHistory` polling and require explicit operator
    /// verification (`resolve twap <seq> <twap-id|none>`).
    #[must_use]
    pub fn has_active_native_twaps(&self, instrument_id: InstrumentId) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        guard.twap_reconcile_required
            || guard.startup_position_lags.contains_key(&instrument_id)
            || guard
                .active_twaps
                .values()
                .any(|t| t.instrument_id == instrument_id)
    }

    /// Returns `true` if any TWAP or cold-start position-lag reservation on `instrument_id`
    /// currently awaits a post-terminal authoritative position snapshot check.
    #[must_use]
    pub fn has_position_sync_targets(&self, instrument_id: InstrumentId) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        guard.startup_position_lags.contains_key(&instrument_id)
            || guard.active_twaps.values().any(|t| {
                t.instrument_id == instrument_id
                    && matches!(
                        t.lifecycle,
                        NativeTwapLifecycle::TerminalAwaitingPositionSync { .. }
                    )
            })
    }

    /// Captures the exact `(target, state_version)` set currently awaiting position sync on
    /// `instrument_id` strictly BEFORE initiating a `clearinghouseState` HTTP snapshot.
    ///
    /// A subsequent snapshot response may release ONLY targets returned by this capture whose
    /// `state_version` is still unchanged — preventing an in-flight snapshot from releasing a
    /// TWAP that transitioned to terminal AFTER the snapshot began.
    #[must_use]
    pub fn capture_position_sync_targets(
        &self,
        instrument_id: InstrumentId,
    ) -> Vec<PositionSyncTarget> {
        let guard = self.state.lock().expect("risk gate state poisoned");
        let mut targets = Vec::new();
        for (&twap_id, twap) in &guard.active_twaps {
            if twap.instrument_id == instrument_id
                && matches!(
                    twap.lifecycle,
                    NativeTwapLifecycle::TerminalAwaitingPositionSync { .. }
                )
            {
                targets.push(PositionSyncTarget::Twap {
                    twap_id,
                    state_version: twap.state_version,
                });
            }
        }
        if let Some(lag) = guard.startup_position_lags.get(&instrument_id) {
            targets.push(PositionSyncTarget::StartupPositionLag {
                instrument_id,
                state_version: lag.state_version,
            });
        }
        targets
    }

    /// Applies single-instrument venue `twapHistory` statuses to already-tracked TWAPs.
    ///
    /// - NEVER clears `twap_reconcile_required` (only full account-wide reconciliation may do so).
    /// - NEVER shrinks `Running` / `CancelRequested` reservations based on partial fills or
    ///   net position growth.
    /// - Releases a terminal TWAP immediately ONLY when `executed_qty == 0`; when
    ///   `executed_qty > 0`, transitions it to `TerminalAwaitingPositionSync` (bumping
    ///   `state_version`) until a subsequent post-terminal authoritative venue position snapshot
    ///   proves local `Cache` is synced.
    pub fn apply_native_twap_history_statuses(&self, entries: &[NativeTwapHistoryStatus]) {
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

    /// Completes release of ONLY the pre-captured `(target, state_version)` entries on
    /// `instrument_id` after an authoritative venue position snapshot (`clearinghouseState`) was
    /// fetched *strictly after* those targets were captured.
    ///
    /// Releases ONLY when:
    /// 1. Local `Cache` signed net position did not drift while the snapshot was in flight
    ///    (`cache_before == cache_after`), AND
    /// 2. `cache_after == authoritative_venue_signed_qty` or `authoritative_venue_signed_qty == 0`, AND
    /// 3. Each released entry appears in `captured` with an exact `state_version` match.
    pub fn release_position_sync_targets_if_synced(
        &self,
        cache: &Cache,
        instrument_id: InstrumentId,
        cache_before_signed_qty: Decimal,
        authoritative_venue_signed_qty: Decimal,
        captured: &[PositionSyncTarget],
    ) -> bool {
        if captured.is_empty() {
            return false;
        }
        let cache_after_signed_qty = observed_signed_position_qty(cache, instrument_id);
        let synced = cache_before_signed_qty == cache_after_signed_qty
            && (cache_after_signed_qty == authoritative_venue_signed_qty
                || authoritative_venue_signed_qty.is_zero());
        if !synced {
            return false;
        }
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        release_captured_targets_locked(&mut guard, instrument_id, captured);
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
    pub fn admit(&self, cache: &Cache, orders: &[ProposedRiskOrder]) -> Result<(), CommandError> {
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
            if Self::is_paused_locked(&guard) {
                return Err(CommandError::new(
                    "risk_paused",
                    "Opening orders are paused for this account. Use 'resume' to resume opening.",
                ));
            }
            if guard.nuke_in_progress {
                return Err(CommandError::new(
                    "nuke_in_progress",
                    "Opening orders are blocked while an emergency nuke task is in progress.",
                ));
            }
            if guard.restored_reconcile_required {
                return Err(CommandError::new(
                    "reconciliation_required",
                    "Database was restored from backup; opening orders are blocked until startup reconciliation completes.",
                ));
            }
            if guard.startup_intent_cleanup_blocked {
                return Err(CommandError::new(
                    "reconciliation_required",
                    "Startup terminal order-intent cleanup has not completed; opening orders are blocked fail-closed.",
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
                            format!(
                                "Order notional {notional} exceeds the per-order limit {limit}"
                            ),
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
                    let reserved = compute_total_reserved_exposure(
                        &guard,
                        cache,
                        &active_cids,
                        instrument_id,
                        None,
                    )?;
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

fn release_captured_targets_locked(
    guard: &mut RiskGateState,
    instrument_id: InstrumentId,
    captured: &[PositionSyncTarget],
) {
    if captured.is_empty() {
        return;
    }
    let captured_set: HashSet<PositionSyncTarget> = captured.iter().copied().collect();
    guard.active_twaps.retain(|&twap_id, twap| {
        !(twap.instrument_id == instrument_id
            && matches!(
                twap.lifecycle,
                NativeTwapLifecycle::TerminalAwaitingPositionSync { .. }
            )
            && captured_set.contains(&PositionSyncTarget::Twap {
                twap_id,
                state_version: twap.state_version,
            }))
    });
    if let Some(lag) = guard.startup_position_lags.get(&instrument_id)
        && captured_set.contains(&PositionSyncTarget::StartupPositionLag {
            instrument_id,
            state_version: lag.state_version,
        })
    {
        guard.startup_position_lags.remove(&instrument_id);
    }
}

fn apply_terminal_history_locked(guard: &mut RiskGateState, entries: &[NativeTwapHistoryStatus]) {
    let mut terminal_exec_qty: HashMap<u64, Decimal> = HashMap::new();
    for row in entries {
        let Some(twap_id) = row.twap_id else {
            continue;
        };
        if row.is_terminal {
            let exec_qty = row.executed_qty;
            let entry = terminal_exec_qty.entry(twap_id).or_insert(Decimal::ZERO);
            if exec_qty > *entry {
                *entry = exec_qty;
            }
        }
    }

    let mut zero_fill_terminal = Vec::new();
    let mut updated_terminal = Vec::new();
    for (&twap_id, twap) in &guard.active_twaps {
        if let Some(&executed_qty) = terminal_exec_qty.get(&twap_id) {
            if executed_qty <= Decimal::ZERO {
                zero_fill_terminal.push(twap_id);
            } else {
                let new_lifecycle =
                    NativeTwapLifecycle::TerminalAwaitingPositionSync { executed_qty };
                if twap.lifecycle != new_lifecycle {
                    updated_terminal.push((twap_id, new_lifecycle));
                }
            }
        }
    }
    for twap_id in zero_fill_terminal {
        guard.active_twaps.remove(&twap_id);
    }
    for (twap_id, new_lifecycle) in updated_terminal {
        let ver = guard.next_state_version();
        if let Some(twap) = guard.active_twaps.get_mut(&twap_id) {
            twap.lifecycle = new_lifecycle;
            twap.state_version = ver;
        }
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
    let live_ref_px = cache
        .quote(&instrument_id)
        .map(|q| (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO);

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
            NativeTwapLifecycle::Running | NativeTwapLifecycle::CancelRequested => {
                twap.reserved_qty
            }
            NativeTwapLifecycle::TerminalAwaitingPositionSync { executed_qty } => executed_qty,
        };
        let px = live_ref_px.unwrap_or(twap.fallback_ref_px);
        total = total
            .checked_add(qty * px)
            .ok_or_else(|| CommandError::new("risk_unavailable", "TWAP exposure overflow"))?;
    }

    // 3. Cold-start / recovery post-`twapHistory` authoritative position lag reservations
    if let Some(lag) = guard.startup_position_lags.get(&instrument_id) {
        let px = live_ref_px.unwrap_or(lag.fallback_ref_px);
        total = total
            .checked_add(lag.reserved_qty * px)
            .ok_or_else(|| CommandError::new("risk_unavailable", "TWAP exposure overflow"))?;
    }

    Ok(total)
}

fn live_quote_conservative_px(cache: &Cache, instrument_id: InstrumentId) -> Option<Decimal> {
    cache.quote(&instrument_id).and_then(|q| {
        let bid = q.bid_price.as_decimal();
        let ask = q.ask_price.as_decimal();
        let px = bid.max(ask);
        (px > Decimal::ZERO).then_some(px)
    })
}

fn parent_reservation_exposure(
    parent: &ParentAlgoReservation,
    active_cids: &HashSet<ClientOrderId>,
    live_quote_px: Option<Decimal>,
) -> Result<Decimal, CommandError> {
    let mut total = parent.reserved_remaining_notional;
    if parent.reserved_unpriced_qty > Decimal::ZERO {
        let px = live_quote_px.ok_or_else(|| {
            CommandError::new(
                "risk_market_limit",
                format!(
                    "Unpriced recovered smart-order reservation on {} has no live quote; refusing new opening order",
                    parent.instrument_id
                ),
            )
        })?;
        let add = parent
            .reserved_unpriced_qty
            .checked_mul(px)
            .ok_or_else(|| CommandError::new("risk_unavailable", "Parent exposure overflow"))?;
        total = total
            .checked_add(add)
            .ok_or_else(|| CommandError::new("risk_unavailable", "Parent exposure overflow"))?;
    }
    for (cid, valuation) in &parent.allocated_children {
        if active_cids.contains(cid) {
            continue;
        }
        let child_notional = match *valuation {
            ParentChildValuation::FixedNotional(notional) => notional,
            ParentChildValuation::UnpricedQty(qty) => {
                if qty <= Decimal::ZERO {
                    Decimal::ZERO
                } else {
                    let px = live_quote_px.ok_or_else(|| {
                        CommandError::new(
                            "risk_market_limit",
                            format!(
                                "Unpriced recovered smart-order child {cid} on {} has no live quote; refusing new opening order",
                                parent.instrument_id
                            ),
                        )
                    })?;
                    qty.checked_mul(px).ok_or_else(|| {
                        CommandError::new("risk_unavailable", "Parent child exposure overflow")
                    })?
                }
            }
        };
        total = total
            .checked_add(child_notional)
            .ok_or_else(|| CommandError::new("risk_unavailable", "Parent exposure overflow"))?;
    }
    Ok(total)
}

fn compute_parent_algo_exposure(
    guard: &RiskGateState,
    cache: &Cache,
    active_cids: &HashSet<ClientOrderId>,
    instrument_id: InstrumentId,
    exclude_parent_id: Option<&str>,
) -> Result<Decimal, CommandError> {
    let live_quote_px = live_quote_conservative_px(cache, instrument_id);
    let mut total = Decimal::ZERO;
    for (pid, parent) in &guard.parent_algos {
        if parent.instrument_id != instrument_id
            || exclude_parent_id.is_some_and(|excluded| excluded == pid.as_str())
        {
            continue;
        }
        let exp = parent_reservation_exposure(parent, active_cids, live_quote_px)?;
        total = total
            .checked_add(exp)
            .ok_or_else(|| CommandError::new("risk_unavailable", "Parent exposure overflow"))?;
    }
    Ok(total)
}

fn compute_parent_algo_exposure_best_effort(
    guard: &RiskGateState,
    cache: &Cache,
    active_cids: &HashSet<ClientOrderId>,
    instrument_id: InstrumentId,
) -> Decimal {
    let live_quote_px = live_quote_conservative_px(cache, instrument_id);
    guard
        .parent_algos
        .values()
        .filter(|p| p.instrument_id == instrument_id)
        .map(|p| {
            let mut total = p.reserved_remaining_notional;
            if let Some(px) = live_quote_px
                && p.reserved_unpriced_qty > Decimal::ZERO
            {
                total += p.reserved_unpriced_qty * px;
            }
            for (cid, valuation) in &p.allocated_children {
                if active_cids.contains(cid) {
                    continue;
                }
                match *valuation {
                    ParentChildValuation::FixedNotional(notional) => total += notional,
                    ParentChildValuation::UnpricedQty(qty) => {
                        if let Some(px) = live_quote_px
                            && qty > Decimal::ZERO
                        {
                            total += qty * px;
                        }
                    }
                }
            }
            total
        })
        .fold(Decimal::ZERO, |acc, v| acc + v)
}

fn compute_total_reserved_exposure(
    guard: &RiskGateState,
    cache: &Cache,
    active_cids: &HashSet<ClientOrderId>,
    instrument_id: InstrumentId,
    exclude_parent_id: Option<&str>,
) -> Result<Decimal, CommandError> {
    let regular_reserved: Decimal = guard
        .reservations
        .iter()
        .filter(|(cid, (inst, _))| *inst == instrument_id && !active_cids.contains(*cid))
        .map(|(_, (_, notional))| *notional)
        .fold(Decimal::ZERO, |acc, v| acc + v);
    let twap_reserved = compute_twap_exposure(guard, cache, instrument_id)?;
    let parent_reserved =
        compute_parent_algo_exposure(guard, cache, active_cids, instrument_id, exclude_parent_id)?;
    regular_reserved
        .checked_add(twap_reserved)
        .and_then(|v| v.checked_add(parent_reserved))
        .ok_or_else(|| CommandError::new("risk_unavailable", "Reserved market exposure overflow"))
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
    let quote_mid = cache
        .quote(&instrument_id)
        .map(|q| (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO);
    for pos in cache.positions_open(None, Some(&instrument_id), None, None, None) {
        let ref_px = quote_mid.unwrap_or(pos.avg_px_open);
        let qty = pos.quantity.as_decimal().abs();
        exposure += qty * ref_px;
    }

    // 2. Open non-reduce-only orders
    for order in cache.orders_open(None, Some(&instrument_id), None, None, None) {
        if order.is_reduce_only() {
            continue;
        }
        let remaining = order.leaves_qty().as_decimal();
        let px = order
            .price()
            .or_else(|| order.trigger_price())
            .map(|p| p.as_decimal())
            .or(quote_mid)
            .filter(|p| *p > Decimal::ZERO)
            .unwrap_or(Decimal::ZERO);
        if remaining <= Decimal::ZERO || px > Decimal::ZERO {
            active_cids.insert(order.client_order_id());
        }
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
        limiter
            .try_acquire(1, t0 + Duration::from_millis(10))
            .unwrap();
        limiter
            .try_acquire(3, t0 + Duration::from_millis(20))
            .unwrap();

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
        assert!(
            limiter
                .try_acquire(3, t0 + Duration::from_millis(1_015))
                .is_err()
        );
        limiter
            .try_acquire(2, t0 + Duration::from_millis(1_015))
            .unwrap();
    }

    #[test]
    fn rate_limiter_accepts_canonicalizes_and_enforces_60s_and_60m_windows() {
        assert_eq!(
            parse_order_rate_limit("100/00:00:60").unwrap(),
            (100, Duration::from_secs(60))
        );
        assert_eq!(
            parse_order_rate_limit("100/00:60:00").unwrap(),
            (100, Duration::from_secs(3_600))
        );
        assert_eq!(
            parse_order_rate_limit("100/00:01:00").unwrap(),
            (100, Duration::from_secs(60))
        );
        assert_eq!(
            parse_order_rate_limit("100/+00:00:01").unwrap(),
            (100, Duration::from_secs(1))
        );
        assert_eq!(
            parse_order_rate_limit("+100/+00:+00:+60").unwrap(),
            (100, Duration::from_secs(60))
        );

        let signed_limiter = OrderSubmitRateLimiter::new("+2/+00:+00:+60").unwrap();
        assert_eq!(signed_limiter.spec, "2/00:01:00");
        assert_eq!(signed_limiter.window, Duration::from_secs(60));

        let mut limiter = OrderSubmitRateLimiter::new("2/00:00:60").unwrap();
        assert_eq!(limiter.spec, "2/00:01:00");
        assert_eq!(limiter.window, Duration::from_secs(60));
        let t0 = Instant::now();
        limiter.try_acquire(2, t0).unwrap();

        let denied = limiter
            .try_acquire(1, t0 + Duration::from_secs(59))
            .expect_err("3rd leg within 60s window must be denied");
        assert_eq!(denied.code, "order_denied");
        assert!(
            denied.message.contains("2/00:01:00"),
            "expected canonical rate spec in error message, got: {}",
            denied.message
        );

        // At t0 + 60s the full 60-second window has elapsed and quota recovers.
        limiter
            .try_acquire(2, t0 + Duration::from_secs(60))
            .unwrap();

        for bad in [
            "bogus",
            "0/00:00:01",
            "100/00:00:00",
            "100/00:01",
            "100/00:00:01:00",
            "-1/00:00:01",
            "++100/00:00:01",
            "+/00:00:01",
            "100/+ 00:00:01",
            "100/5124095:34:34",
            "100/18446744073709551615:00:00",
        ] {
            assert!(
                parse_order_rate_limit(bad).is_err(),
                "expected risk_gate parse_order_rate_limit to reject {bad:?}"
            );
            assert!(
                OrderSubmitRateLimiter::new(bad).is_err(),
                "expected OrderSubmitRateLimiter::new to reject {bad:?}"
            );
        }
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
        gate.apply_native_twap_history_statuses(&[NativeTwapHistoryStatus {
            twap_id: Some(90001),
            executed_qty: Decimal::from_str_exact("0.1").unwrap(),
            is_terminal: false,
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
            .expect_err(
                "running TWAP must reserve full qty at live price without heuristic deduction",
            );
        assert_eq!(err_ahead.code, "risk_market_limit");

        // 2. When `twapHistory` reports `Finished` with `executed_qty = 0.2`, TWAP transitions to
        //    `TerminalAwaitingPositionSync`: while local Cache (0.0) lags behind authoritative
        //    venue position (0.2), the 0.2 × $80,000 = $16,000 exposure MUST remain reserved!
        gate.apply_native_twap_history_statuses(&[NativeTwapHistoryStatus {
            twap_id: Some(90001),
            executed_qty: Decimal::from_str_exact("0.2").unwrap(),
            is_terminal: true,
        }]);
        assert!(gate.has_position_sync_targets(inst_id));
        let captured = gate.capture_position_sync_targets(inst_id);
        assert_eq!(captured.len(), 1);
        assert!(
            !gate.release_position_sync_targets_if_synced(
                &cache,
                inst_id,
                Decimal::ZERO,
                Decimal::from_str_exact("0.2").unwrap(),
                &captured,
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
            .expect_err(
                "terminal TWAP with unreflected fills must keep reserving until Cache syncs",
            );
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
        assert!(!gate.release_position_sync_targets_if_synced(
            &cache,
            inst_id,
            Decimal::ZERO,
            Decimal::from_str_exact("0.2").unwrap(),
            &captured,
        ));
        assert!(gate.release_position_sync_targets_if_synced(
            &cache,
            inst_id,
            Decimal::from_str_exact("0.2").unwrap(),
            Decimal::from_str_exact("0.2").unwrap(),
            &captured,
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

    #[test]
    fn parent_algo_reservation_avoids_double_counting_and_reuses_canceled_budget() {
        use nautilus_core::{UUID4, UnixNanos};
        use nautilus_model::{
            data::QuoteTick,
            enums::{LiquiditySide, OrderSide, OrderType, TimeInForce},
            events::{OrderAccepted, OrderFilled},
            identifiers::{AccountId, PositionId, StrategyId, TradeId, TraderId, VenueOrderId},
            instruments::{CryptoPerpetual, InstrumentAny},
            orders::{LimitOrder, OrderAny},
            position::Position,
            types::{Currency, Money, Price, Quantity},
        };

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

        // Tight max_market_exposure = $1,000, max_order_notional = $600.
        let gate =
            RiskAdmissionGate::in_memory(Some(Decimal::from(600)), Some(Decimal::from(1_000)));

        // 1. Reserve full parent budget of $1,000 -> succeeds exactly at limit.
        gate.reserve_parent_algo(
            "ALGO-1",
            inst_id,
            Decimal::from(1_000),
            &cache,
            Some(Decimal::from(50_000)),
        )
        .unwrap();
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(1_000)
        );

        // Concurrent unrelated opening order of $1 must be rejected (1000 + 1 > 1000).
        let over_err = gate
            .admit(
                &cache,
                &[ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("OTHER-1"),
                    instrument_id: inst_id,
                    reduce_only: false,
                    notional: Some(Decimal::ONE),
                }],
            )
            .unwrap_err();
        assert_eq!(over_err.code, "risk_market_limit");

        // 2. Child exceeding per-child max_order_notional ($700 > $600) is rejected cleanly.
        let child_too_big = ClientOrderId::from("VELO-ALGO-1-S0-A0");
        let per_order_err = gate
            .allocate_child_from_parent("ALGO-1", child_too_big, Decimal::from(700), &cache)
            .unwrap_err();
        assert_eq!(per_order_err.code, "risk_order_limit");
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(1_000)
        );

        // 3. Allocate Child 0 for $500 -> total exposure stays $1,000 (not $1,500!).
        let child0 = ClientOrderId::from("VELO-ALGO-1-S0-A0");
        gate.allocate_child_from_parent("ALGO-1", child0, Decimal::from(500), &cache)
            .unwrap();
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(1_000)
        );

        // Once Child 0 appears open in Cache ($500 observed), parent reserved drops to $500
        // so observed ($500) + parent_reserved ($500) == $1,000 (ZERO double-counting!).
        let mut order0 = OrderAny::Limit(LimitOrder::new(
            TraderId::from("TRADER-1"),
            StrategyId::from("VELO-MANUAL-001"),
            inst_id,
            child0,
            OrderSide::Buy,
            Quantity::from("0.0100"),
            Price::from("50000.00"),
            TimeInForce::Gtc,
            None,
            false,
            false,
            false,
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
            UUID4::new(),
            UnixNanos::from(11u64),
        ));
        order0
            .apply(nautilus_model::events::OrderEventAny::Accepted(
                OrderAccepted::new(
                    TraderId::from("TRADER-1"),
                    StrategyId::from("VELO-MANUAL-001"),
                    inst_id,
                    child0,
                    VenueOrderId::from("V-1"),
                    AccountId::from("HYPERLIQUID-001"),
                    UUID4::new(),
                    UnixNanos::from(12u64),
                    UnixNanos::from(12u64),
                    false,
                ),
            ))
            .unwrap();
        cache.add_order(order0, None, None, false).unwrap();
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(500)
        );

        // 4. Child 0 fills $200 (now in Cache Position) and cancels remaining $300 ->
        //    settle_parent_child returns ONLY the $300 unfilled notional (not the $200 filled!).
        let fill_ev = OrderFilled::new(
            TraderId::from("TRADER-1"),
            StrategyId::from("VELO-MANUAL-001"),
            inst_id,
            child0,
            VenueOrderId::from("V-1"),
            AccountId::from("HYPERLIQUID-001"),
            TradeId::from("T-1"),
            OrderSide::Buy,
            OrderType::Limit,
            Quantity::from("0.0040"), // 0.004 * 50,000 = $200
            Price::from("50000.00"),
            Currency::USDC(),
            LiquiditySide::Maker,
            UUID4::new(),
            UnixNanos::from(13u64),
            UnixNanos::from(13u64),
            false,
            Some(PositionId::from("P-1")),
            Some(Money::new(0.0, Currency::USDC())),
            None,
        );
        let pos = Position::new(&inst, fill_ev);
        cache
            .add_position(&pos, nautilus_model::enums::OmsType::Netting)
            .unwrap();
        gate.settle_parent_child("ALGO-1", &child0, Decimal::from(200), Decimal::from(300));
        // Unallocated parent pool = $500 + $300 = $800 (matching $1,000 - $200 filled!).
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(800)
        );

        // 5. Re-peg Child 1 for $500 reuses exact parent budget ($800 -> $300 remaining + $500 child1).
        let child1 = ClientOrderId::from("VELO-ALGO-1-S1-A0");
        gate.allocate_child_from_parent("ALGO-1", child1, Decimal::from(500), &cache)
            .unwrap();
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(800)
        );

        // 6. Release parent while child1 settles -> once child1 settles, parent exposure is 0.
        gate.release_parent_algo("ALGO-1");
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(500)
        );
        gate.settle_parent_child("ALGO-1", &child1, Decimal::ZERO, Decimal::from(500));
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::ZERO
        );
    }

    #[test]
    fn allocate_child_enforces_overflow_and_twap_reconcile_without_leaking_budget_or_rate() {
        use nautilus_core::{UUID4, UnixNanos};
        use nautilus_model::{
            enums::{OrderSide, TimeInForce},
            events::OrderAccepted,
            identifiers::{AccountId, StrategyId, TraderId, VenueOrderId},
            instruments::{CryptoPerpetual, InstrumentAny},
            orders::{LimitOrder, OrderAny},
            types::{Currency, Price, Quantity},
        };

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
        cache.add_instrument(inst).unwrap();

        // Tight exposure cap $1,000, generous per-order cap $2,000, and 1-leg/60s rate limit so
        // any leaked token consumption on a rejected allocation is immediately detectable!
        let gate =
            RiskAdmissionGate::in_memory(Some(Decimal::from(2_000)), Some(Decimal::from(1_000)));
        gate.set_order_submit_rate("1/00:01:00").unwrap();

        // Reserve $900 for parent ALGO-OVERFLOW ($100 headroom under $1,000 cap).
        gate.reserve_parent_algo(
            "ALGO-OVERFLOW",
            inst_id,
            Decimal::from(900),
            &cache,
            Some(Decimal::from(50_000)),
        )
        .unwrap();

        // Non-positive child notional must fail closed before rate-limit acquisition.
        let non_pos = gate
            .allocate_child_from_parent(
                "ALGO-OVERFLOW",
                ClientOrderId::from("VELO-ALGO-OV-ZERO"),
                Decimal::ZERO,
                &cache,
            )
            .unwrap_err();
        assert_eq!(non_pos.code, "risk_price_unbounded");

        // Price spikes so child slice now costs $1,050 (overflow = $150; $900 + $150 = $1,050 > $1,000).
        // Must reject with `risk_market_limit` WITHOUT mutating parent budget or consuming rate token!
        let overflow_err = gate
            .allocate_child_from_parent(
                "ALGO-OVERFLOW",
                ClientOrderId::from("VELO-ALGO-OV-1"),
                Decimal::from(1_050),
                &cache,
            )
            .unwrap_err();
        assert_eq!(overflow_err.code, "risk_market_limit");
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(900),
            "rejected overflow must not mutate parent reserved budget"
        );

        // Pending TWAP reconciliation must also reject fail-closed without consuming rate token.
        gate.set_twap_reconcile_required(true);
        let twap_err = gate
            .allocate_child_from_parent(
                "ALGO-OVERFLOW",
                ClientOrderId::from("VELO-ALGO-OV-2"),
                Decimal::from(500),
                &cache,
            )
            .unwrap_err();
        assert_eq!(twap_err.code, "risk_market_limit");
        gate.set_twap_reconcile_required(false);

        // Now a valid $950 child (overflow = $50; $900 + $50 = $950 <= $1,000) MUST succeed using
        // the single preserved rate-limit token!
        gate.allocate_child_from_parent(
            "ALGO-OVERFLOW",
            ClientOrderId::from("VELO-ALGO-OV-3"),
            Decimal::from(950),
            &cache,
        )
        .unwrap();
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(950)
        );
        gate.release_parent_algo("ALGO-OVERFLOW");
        gate.settle_parent_child(
            "ALGO-OVERFLOW",
            &ClientOrderId::from("VELO-ALGO-OV-3"),
            Decimal::ZERO,
            Decimal::from(950),
        );

        // Verify `restore_parent_algo` does NOT double-count an open child in Cache or consume
        // any rate-limit tokens (even though the 1/60s rate limit is already exhausted!).
        let open_cid = ClientOrderId::from("VELO-ALGO-RESTORE-S0-A0");
        let mut open_order = OrderAny::Limit(LimitOrder::new(
            TraderId::from("TRADER-1"),
            StrategyId::from("VELO-MANUAL-001"),
            inst_id,
            open_cid,
            OrderSide::Buy,
            Quantity::from("0.0200"), // 0.02 * $50,000 = $1,000 (exact cap!)
            Price::from("50000.00"),
            TimeInForce::Gtc,
            None,
            false,
            false,
            false,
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
            UUID4::new(),
            UnixNanos::from(20u64),
        ));
        open_order
            .apply(nautilus_model::events::OrderEventAny::Accepted(
                OrderAccepted::new(
                    TraderId::from("TRADER-1"),
                    StrategyId::from("VELO-MANUAL-001"),
                    inst_id,
                    open_cid,
                    VenueOrderId::from("V-RESTORE"),
                    AccountId::from("HYPERLIQUID-001"),
                    UUID4::new(),
                    UnixNanos::from(21u64),
                    UnixNanos::from(21u64),
                    false,
                ),
            ))
            .unwrap();
        cache.add_order(open_order, None, None, false).unwrap();

        gate.restore_parent_algo(
            "ALGO-RESTORE",
            inst_id,
            Decimal::ZERO,
            Some((open_cid, Decimal::from(1_000))),
            &cache,
            Some(Decimal::from(50_000)),
        )
        .expect("restore_parent_algo must allow open child at exact max_market_exposure without double counting or consuming rate limit");
        // Because `open_cid` is already counted in `Cache::orders_open()`, net parent reserved == 0!
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::ZERO
        );
    }

    #[test]
    fn unpriced_parent_child_fails_closed_without_quote_upgrades_on_quote_and_releases_once() {
        use nautilus_core::{UUID4, UnixNanos};
        use nautilus_model::{
            data::QuoteTick,
            enums::{OrderSide, TimeInForce},
            events::{OrderAccepted, OrderEventAny},
            identifiers::{AccountId, StrategyId, TraderId, VenueOrderId},
            orders::{MarketOrder, OrderAny},
            types::{Price, Quantity},
        };

        let gate = RiskAdmissionGate::in_memory(None, Some(Decimal::from(1_500)));
        let inst_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let cid = ClientOrderId::from("VELO-ALGO-UNPRICED-S0-A0");
        let mut cache = Cache::default();

        // 1. Register unpriced market child (0.02 BTC) with NO quote in Cache.
        gate.restore_closing_parent_child(
            "ALGO-UNPRICED",
            inst_id,
            cid,
            ParentChildValuation::UnpricedQty(Decimal::from_str_exact("0.02").unwrap()),
        );
        assert!(gate.has_unpriced_parent_algo_exposure(&cache, inst_id));

        // Opening orders fail closed with `risk_market_limit`; `reduce_only` remains allowed!
        let open_err = gate
            .admit(
                &cache,
                &[ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("OPEN-NO-QUOTE"),
                    instrument_id: inst_id,
                    reduce_only: false,
                    notional: Some(Decimal::from(100)),
                }],
            )
            .unwrap_err();
        assert_eq!(open_err.code, "risk_market_limit");

        let parent_err = gate
            .reserve_parent_algo(
                "ALGO-NEW",
                inst_id,
                Decimal::from(100),
                &cache,
                Some(Decimal::from(50_000)),
            )
            .unwrap_err();
        assert_eq!(parent_err.code, "risk_market_limit");

        gate.admit(
            &cache,
            &[ProposedRiskOrder {
                client_order_id: ClientOrderId::from("REDUCE-NO-QUOTE"),
                instrument_id: inst_id,
                reduce_only: true,
                notional: Some(Decimal::from(600)),
            }],
        )
        .expect("reduce_only must remain allowed while unpriced child lacks quote");

        // An open unpriced Market order in Cache WITHOUT quote must STILL fail closed!
        let mut market_order = OrderAny::Market(MarketOrder::new(
            TraderId::from("TRADER-1"),
            StrategyId::from("VELO-MANUAL-001"),
            inst_id,
            cid,
            OrderSide::Buy,
            Quantity::from("0.0200"),
            TimeInForce::Ioc,
            UUID4::new(),
            UnixNanos::from(10u64),
            false,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ));
        market_order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                TraderId::from("TRADER-1"),
                StrategyId::from("VELO-MANUAL-001"),
                inst_id,
                cid,
                VenueOrderId::from("V-UNPRICED"),
                AccountId::from("HYPERLIQUID-001"),
                UUID4::new(),
                UnixNanos::from(11u64),
                UnixNanos::from(11u64),
                false,
            )))
            .unwrap();
        let mut cache_with_order_no_quote = Cache::default();
        cache_with_order_no_quote
            .add_order(market_order.clone(), None, None, false)
            .unwrap();
        assert!(gate.has_unpriced_parent_algo_exposure(&cache_with_order_no_quote, inst_id));
        let still_blocked = gate
            .admit(
                &cache_with_order_no_quote,
                &[ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("OPEN-ORDER-NO-QUOTE"),
                    instrument_id: inst_id,
                    reduce_only: false,
                    notional: Some(Decimal::from(100)),
                }],
            )
            .unwrap_err();
        assert_eq!(still_blocked.code, "risk_market_limit");

        // 2. Quote arrives (50000) BEFORE child is in Cache -> exact 1000 valuation!
        let quote = QuoteTick::new(
            inst_id,
            Price::from("50000.00"),
            Price::from("50000.00"),
            Quantity::from("5.0000"),
            Quantity::from("5.0000"),
            UnixNanos::from(12u64),
            UnixNanos::from(12u64),
        );
        cache.add_quote(quote).unwrap();
        assert!(!gate.has_unpriced_parent_algo_exposure(&cache, inst_id));
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(1_000)
        );
        let over_err = gate
            .admit(
                &cache,
                &[ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("OPEN-600"),
                    instrument_id: inst_id,
                    reduce_only: false,
                    notional: Some(Decimal::from(600)),
                }],
            )
            .unwrap_err();
        assert_eq!(over_err.code, "risk_market_limit");

        let ok_cid = ClientOrderId::from("OPEN-400");
        gate.admit(
            &cache,
            &[ProposedRiskOrder {
                client_order_id: ok_cid,
                instrument_id: inst_id,
                reduce_only: false,
                notional: Some(Decimal::from(400)),
            }],
        )
        .expect("400 order must succeed once quote establishes 1000 exposure under 1500 cap");
        gate.release(&ok_cid);

        // 3. Partial fill shrinks UnpricedQty leaves (0.02 -> 0.01 -> 500 exposure).
        gate.update_parent_child_unpriced_leaves(
            "ALGO-UNPRICED",
            &cid,
            Decimal::from_str_exact("0.01").unwrap(),
        );
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(500)
        );

        // 4. Subsequent `restore_closing_parent_child` with FixedNotional upgrades cleanly (no frozen placeholder).
        gate.restore_closing_parent_child(
            "ALGO-UNPRICED",
            inst_id,
            cid,
            ParentChildValuation::FixedNotional(Decimal::from(1_000)),
        );
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::from(1_000)
        );

        // 5. Child arrives in Cache -> zero double-counting!
        cache.add_order(market_order, None, None, false).unwrap();
        assert_eq!(
            gate.parent_algo_reserved_exposure(&cache, inst_id),
            Decimal::ZERO
        );

        // 6. Settle child -> strictly single release!
        gate.settle_parent_child("ALGO-UNPRICED", &cid, Decimal::ZERO, Decimal::from(1_000));
        assert!(!gate.has_parent_algo_reservation("ALGO-UNPRICED"));
        assert_eq!(gate.parent_algo_release_count("ALGO-UNPRICED"), 1);

        // 7. Deferred active unpriced parent upgrading via `restore_parent_algo` never self-blocks.
        let empty_cache = Cache::default();
        let def_cid = ClientOrderId::from("VELO-ALGO-DEF-S0-A0");
        gate.restore_deferred_parent_reservation(
            "ALGO-DEF",
            inst_id,
            true,
            Decimal::ZERO,
            Decimal::from_str_exact("0.01").unwrap(),
            Some((
                def_cid,
                ParentChildValuation::UnpricedQty(Decimal::from_str_exact("0.01").unwrap()),
            )),
        );
        assert!(gate.has_unpriced_parent_algo_exposure(&empty_cache, inst_id));
        gate.restore_parent_algo(
            "ALGO-DEF",
            inst_id,
            Decimal::from(500),
            Some((def_cid, Decimal::from(500))),
            &empty_cache,
            Some(Decimal::from(50_000)),
        )
        .expect("restore_parent_algo must upgrade its own deferred unpriced reservation without self-blocking");
        assert!(!gate.has_unpriced_parent_algo_exposure(&empty_cache, inst_id));
        assert_eq!(
            gate.parent_algo_reserved_exposure(&empty_cache, inst_id),
            Decimal::from(1_000)
        );
    }

    #[test]
    fn deferred_pending_resume_gates_on_canonical_opening_blocked_including_twap_reconcile() {
        // 1. With `max_market_exposure` configured, `twap_reconcile_required` keeps a winning
        //    `resume` deferred both directly and after an unwinding `old_halt` finishes.
        let gate = RiskAdmissionGate::in_memory(None, Some(Decimal::from(10_000)));
        let init_halt = gate.prepare_set_paused(true, None).unwrap();
        let (_, init_outcome) = gate.finish_set_paused(init_halt, 1, None);
        assert_eq!(init_outcome, PauseApplyOutcome::Applied);

        // Arm an older in-flight halt, then win with a newer resume.
        let old_halt = gate.prepare_set_paused(true, None).unwrap();
        let resume = gate.prepare_set_paused(false, None).unwrap();
        let (_, resume_outcome) = gate.finish_set_paused(resume, 3, None);
        let PauseApplyOutcome::AppliedDeferred {
            issue_seq,
            commit_seq,
        } = resume_outcome
        else {
            panic!("expected AppliedDeferred while old_halt is in flight, got {resume_outcome:?}");
        };
        assert_eq!(
            gate.arm_pending_resume(issue_seq, commit_seq),
            PendingResumeArmOutcome::Armed
        );
        assert!(gate.has_pending_resume());

        // Enable native TWAP reconciliation requirement before `old_halt` drains.
        gate.set_twap_reconcile_required(true);
        let (_, old_halt_outcome) = gate.finish_set_paused(old_halt, 2, None);
        assert_eq!(old_halt_outcome, PauseApplyOutcome::Superseded);

        // `in_flight_halts` is now 0, but `twap_reconcile_required` + `max_market_exposure`
        // keeps opening blocked -> `take_ready_pending_resume` MUST NOT consume it prematurely!
        assert!(gate.account_reconcile_blocking());
        assert!(!gate.take_ready_pending_resume());
        assert!(gate.has_pending_resume());

        // Clearing `twap_reconcile_required` unblocks opening -> consumed strictly once!
        gate.set_twap_reconcile_required(false);
        assert!(!gate.account_reconcile_blocking());
        assert!(gate.take_ready_pending_resume());
        assert!(!gate.has_pending_resume());
        assert!(!gate.take_ready_pending_resume());

        // 2. Direct `resume` while `twap_reconcile_required` is already active (no `old_halt`)
        //    must ALSO return `AppliedDeferred`, remain armed, and be invalidated by a newer `halt`.
        let halt2 = gate.prepare_set_paused(true, None).unwrap();
        let (_, halt2_outcome) = gate.finish_set_paused(halt2, 4, None);
        assert_eq!(halt2_outcome, PauseApplyOutcome::Applied);

        gate.set_twap_reconcile_required(true);
        let resume2 = gate.prepare_set_paused(false, None).unwrap();
        let (_, resume2_outcome) = gate.finish_set_paused(resume2, 5, None);
        let PauseApplyOutcome::AppliedDeferred {
            issue_seq: issue2,
            commit_seq: commit2,
        } = resume2_outcome
        else {
            panic!(
                "expected AppliedDeferred while twap_reconcile_required is active, got {resume2_outcome:?}"
            );
        };
        assert_eq!(
            gate.arm_pending_resume(issue2, commit2),
            PendingResumeArmOutcome::Armed
        );
        assert!(gate.has_pending_resume());
        assert!(!gate.take_ready_pending_resume());

        // A newer `halt` arriving before TWAP reconciliation clears invalidates `pending_resume`.
        let newer_halt = gate.prepare_set_paused(true, None).unwrap();
        assert!(!gate.has_pending_resume());
        let (_, newer_halt_outcome) = gate.finish_set_paused(newer_halt, 6, None);
        assert_eq!(newer_halt_outcome, PauseApplyOutcome::Applied);
        gate.set_twap_reconcile_required(false);
        assert!(!gate.take_ready_pending_resume());
        assert!(!gate.has_pending_resume());

        // 3. Emergency `nuke` arriving while deferred resume waits on TWAP reconciliation also
        //    invalidates `pending_resume` even after both nuke and TWAP reconciliation clear.
        gate.set_twap_reconcile_required(true);
        let resume3 = gate.prepare_set_paused(false, None).unwrap();
        let (_, resume3_outcome) = gate.finish_set_paused(resume3, 7, None);
        let PauseApplyOutcome::AppliedDeferred {
            issue_seq: issue3,
            commit_seq: commit3,
        } = resume3_outcome
        else {
            panic!("expected AppliedDeferred for resume3, got {resume3_outcome:?}");
        };
        assert_eq!(
            gate.arm_pending_resume(issue3, commit3),
            PendingResumeArmOutcome::Armed
        );
        gate.set_nuke_in_progress(true);
        assert!(!gate.has_pending_resume());
        gate.set_nuke_in_progress(false);
        gate.set_twap_reconcile_required(false);
        assert!(!gate.take_ready_pending_resume());

        // 4. Without `max_market_exposure`, `twap_reconcile_required` does NOT block opening,
        //    so `finish_set_paused(false)` applies immediately.
        let gate_no_cap = RiskAdmissionGate::in_memory(None, None);
        let h = gate_no_cap.prepare_set_paused(true, None).unwrap();
        assert_eq!(
            gate_no_cap.finish_set_paused(h, 1, None).1,
            PauseApplyOutcome::Applied
        );
        gate_no_cap.set_twap_reconcile_required(true);
        let r = gate_no_cap.prepare_set_paused(false, None).unwrap();
        assert_eq!(
            gate_no_cap.finish_set_paused(r, 2, None).1,
            PauseApplyOutcome::Applied
        );

        // 5. `has_in_flight_halt()` tracks in-flight halt latches across finish, abort, and drop.
        assert!(!gate_no_cap.has_in_flight_halt());
        let h_abort = gate_no_cap.prepare_set_paused(true, None).unwrap();
        assert!(gate_no_cap.has_in_flight_halt());
        assert!(gate_no_cap.is_paused_or_halting());
        assert!(!gate_no_cap.settings().paused);
        gate_no_cap.abort_set_paused(h_abort, None);
        assert!(!gate_no_cap.has_in_flight_halt());
        assert!(!gate_no_cap.is_paused_or_halting());

        let h_drop = gate_no_cap.prepare_set_paused(true, None).unwrap();
        assert!(gate_no_cap.has_in_flight_halt());
        drop(h_drop);
        assert!(!gate_no_cap.has_in_flight_halt());
        assert!(!gate_no_cap.is_paused_or_halting());
    }
}
