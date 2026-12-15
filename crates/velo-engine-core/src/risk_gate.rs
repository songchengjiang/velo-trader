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
use nautilus_core::{Params, UUID4};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, TradingState},
    events::OrderUpdated,
    identifiers::{ClientOrderId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::OrderStatusReport,
};
use nautilus_risk::engine::RiskEngine;
use rust_decimal::Decimal;
use velo_command::protocol::{
    CommandError, DEFAULT_MAX_ADVERSE_PRICE_BPS, DEFAULT_MAX_SPREAD_BPS, RiskStatus,
};

use crate::{
    params::{
        DEFAULT_MARKET_ORDER_SLIPPAGE_BPS, PARAMS_ORDER_LIMIT_PRICE_CAP, PARAMS_ORDER_SLIPPAGE_BPS,
        derive_market_order_limit_price,
    },
    risk_store::{AccountRiskSettings, RiskLimitUpdate, RiskStateStore},
};

/// Result of correlating an `OrderUpdated` / `OrderModifyRejected` / `OrderModifyDenied` event
/// against an active in-flight amend overlap reservation in [`RiskAdmissionGate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AmendEventMatch {
    /// Event strictly matched the active in-flight amend target/command; overlap reservation was
    /// released and the modify waiter may be settled.
    Matched,
    /// An active in-flight amend exists for this `client_order_id`, but the event describes an
    /// unrelated/stale state or different modify command (e.g. reconciliation for pre-amend order,
    /// compensating shrink, or stale rejection); keep both reservation and waiter intact.
    Mismatch,
    /// No active amend overlap reservation exists for this `client_order_id`.
    NoReservation,
}

#[derive(Clone, Debug)]
struct AmendOverlapReservation {
    instrument_id: InstrumentId,
    overlap_notional: Decimal,
    token: u64,
    target_total_qty: Decimal,
    target_price: Option<Decimal>,
    pre_amend_venue_order_id: Option<VenueOrderId>,
    modify_command_id: Option<UUID4>,
}

/// Default quote freshness budget for live opening price protection (10 seconds).
pub const DEFAULT_QUOTE_FRESHNESS_BUDGET: Duration = Duration::from_secs(10);

/// Immutable versioned risk configuration snapshot published strictly AFTER durable persistence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RiskConfigSnapshot {
    pub version: u64,
    pub settings: AccountRiskSettings,
}

/// Opening-order execution price descriptor checked uniformly across market slippage-capped
/// orders, limit orders, order amends, trigger orders, and local smart-order child slices.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpeningPriceCheck {
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub quantity: Decimal,
    /// Rounded worst-case execution limit price in quote units.
    pub worst_exec_price: Decimal,
    pub reduce_only: bool,
}

/// Hyperliquid native `twapOrder` has no execution price. Only this request type
/// uses book and spread protection without a `max_adverse_price_bps` comparison.
#[derive(Clone, Copy, Debug)]
pub struct NativeTwap {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub reduce_only: bool,
}

/// The side of the book used to value exposure is not an execution bound.
#[derive(Clone, Copy, Debug)]
pub struct NativeTwapValuation {
    pub exposure_price: Decimal,
    pub remaining_freshness: Duration,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NativeTwapPhase {
    Admission,
    PreSend,
}

/// Fresh two-sided orderbook and feed health snapshot required for opening price protection.
///
/// Missing quotes, single-sided quotes, crossed/inverted books, stale quotes, disconnected feeds,
/// or unrecovered sequences ALWAYS fail closed (NEVER falling back to `mark_price`).
#[derive(Clone, Copy, Debug)]
pub struct OrderBookFreshness {
    pub quote: Option<QuoteTick>,
    pub now_ns: u64,
    pub feed_connected: bool,
    pub sequence_recovered: bool,
}

impl OrderBookFreshness {
    /// Builds a healthy freshness context for a live quote at timestamp `now_ns`.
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

/// Extracts rounded worst-case execution price checks for standard, market slippage-capped,
/// trigger, and smart-order child orders.
#[must_use]
pub fn extract_opening_price_checks(
    orders: &[OrderAny],
    params: Option<&Params>,
    instrument: &InstrumentAny,
    quote: Option<QuoteTick>,
) -> Vec<OpeningPriceCheck> {
    let mut checks = Vec::with_capacity(orders.len());
    for order in orders {
        let side = order.order_side();
        let qty = order.quantity().as_decimal();
        let reduce_only = order.is_reduce_only();
        let cid_str = order.client_order_id().to_string();
        let is_buy = matches!(side, OrderSide::Buy);
        let price_decimals = instrument.price_precision();
        let worst_exec_price = match order {
            OrderAny::Limit(o) => o.price.as_decimal(),
            OrderAny::StopLimit(o) => o.price.as_decimal(),
            OrderAny::LimitIfTouched(o) => o.price.as_decimal(),
            OrderAny::Market(_) => {
                let explicit_cap = params
                    .and_then(|p| p.get(PARAMS_ORDER_LIMIT_PRICE_CAP))
                    .and_then(|val| {
                        if let Some(s) = val.as_str() {
                            Decimal::from_str_exact(s).ok()
                        } else if let Some(map) = val.as_object() {
                            map.get(&cid_str)
                                .and_then(|v| v.as_str())
                                .and_then(|s| Decimal::from_str_exact(s).ok())
                        } else {
                            None
                        }
                    });
                if let Some(cap) = explicit_cap {
                    cap
                } else if let Some(q) = quote {
                    let ref_px = if is_buy {
                        q.ask_price.as_decimal()
                    } else {
                        q.bid_price.as_decimal()
                    };
                    let slippage_bps = params
                        .and_then(|p| p.get(PARAMS_ORDER_SLIPPAGE_BPS))
                        .and_then(|val| {
                            val.as_u64()
                                .or_else(|| {
                                    val.as_object()
                                        .and_then(|map| map.get(&cid_str))
                                        .and_then(|v| v.as_u64())
                                })
                                .and_then(|v| u32::try_from(v).ok())
                        })
                        .unwrap_or(DEFAULT_MARKET_ORDER_SLIPPAGE_BPS);
                    derive_market_order_limit_price(ref_px, is_buy, price_decimals, slippage_bps)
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
            OrderAny::TrailingStopMarket(o) => o.trigger_price.map_or(Decimal::ZERO, |tp| {
                derive_market_order_limit_price(
                    tp.as_decimal(),
                    is_buy,
                    price_decimals,
                    DEFAULT_MARKET_ORDER_SLIPPAGE_BPS,
                )
            }),
            _ => order
                .price()
                .or_else(|| order.trigger_price())
                .map_or(Decimal::ZERO, |p| p.as_decimal()),
        };
        checks.push(OpeningPriceCheck {
            instrument_id: order.instrument_id(),
            side,
            quantity: qty,
            worst_exec_price,
            reduce_only,
        });
    }
    checks
}

/// Minimal opening-order venue gate hook controlled by [`RiskAdmissionGate`] on halt/resume and
/// reconciliation transitions.
pub trait OpeningGate: fmt::Debug + Send + Sync {
    /// Closes the gate, blocking new opening orders immediately.
    fn close(&self);

    /// Opens the gate on its current generation.
    fn open(&self);

    fn account_snapshot_current(&self) -> bool {
        true
    }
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
    /// Serializes risk configuration updates so SQLite persistence always finishes strictly
    /// BEFORE publishing the new immutable [`RiskConfigSnapshot`] and NEVER runs while holding
    /// [`Self::state`].
    config_update_lock: Arc<Mutex<()>>,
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

/// Authoritative net position when the strategy fill ledger differs from the account.
/// This replaces the cache quantity, including on reductions, reversals and closes.
#[derive(Clone, Debug)]
struct StartupPositionLag {
    venue_qty: Decimal,
    cache_qty: Decimal,
    fallback_ref_px: Decimal,
    state_version: u64,
}

/// Fully covered account positions, staged until balances and orders also succeed.
#[derive(Debug, Default)]
pub struct AccountPositionSync {
    pub cache_before: HashMap<InstrumentId, Decimal>,
    pub synced_targets: HashMap<InstrumentId, Vec<PositionSyncTarget>>,
    pub differences: Vec<StartupPositionLagInput>,
}

/// Input describing a post-`twapHistory` authoritative position lag discovered during startup
/// or account-wide recovery reconciliation.
#[derive(Clone, Debug)]
pub struct StartupPositionLagInput {
    pub instrument_id: InstrumentId,
    pub venue_qty: Decimal,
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
    Clear {
        max_adverse_price_bps: Option<u32>,
        max_spread_bps: Option<u32>,
    },
    Configure(RiskLimitUpdate),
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

#[derive(Debug)]
struct RiskGateState {
    /// Current versioned immutable risk configuration snapshot (published strictly after SQLite
    /// persistence completes, with ZERO DB I/O while holding `RiskAdmissionGate::state`).
    config: Arc<RiskConfigSnapshot>,
    /// Set to `true` while a risk configuration update is persisting to SQLite so new opening
    /// risk admission pauses fail-closed until the new snapshot is published.
    config_update_in_progress: bool,
    /// Monotonic FIFO commit sequence of the most recently applied `paused` mutation so an
    /// out-of-order async reply from an earlier `resume`/`halt` can NEVER overwrite a newer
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
    /// `halt` latches, native TWAP reconciliation under exposure limits, post-restore
    /// reconciliation, orphan open-order reconciliation, startup intent cleanup, or any other
    /// opening blocker) before invoking `SmartOrderManager::on_resume()`.
    pending_resume: Option<PendingResume>,
    /// Optional staged SQLite risk-limit mutation deferred until live host activation succeeds.
    pending_risk_limit_commit: Option<StagedRiskLimitMutation>,
    /// In-flight or backtest-buffered opening reservations keyed by `ClientOrderId`.
    reservations: HashMap<ClientOrderId, (InstrumentId, Decimal)>,
    /// Worst-case simultaneous cancel-replace / amend overlap exposure reservations keyed by
    /// `ClientOrderId`, tagged with a unique monotonic amend sequence token, target post-amend
    /// state, pre-amend venue order ID, and originating `ModifyOrder` command ID so unrelated
    /// updates/rejections can never prematurely release exposure or settle the wrong modify.
    amend_overlaps: HashMap<ClientOrderId, AmendOverlapReservation>,
    /// Monotonic token counter for serialized per-CID amend overlap reservations.
    next_amend_overlap_seq: u64,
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
    /// Set if startup TWAP history reconciliation is pending or failed while an exposure limit
    /// (`max_market_exposure` or `max_account_exposure`) is active.
    twap_reconcile_required: bool,
    /// Independent count of external/unattributed open orders observed on the venue by the latest
    /// authoritative account-wide open-order reconciliation.
    orphan_open_order_count: u32,
    account_orders: AccountOrdersSnapshot,
    account_gate: Option<Arc<dyn OpeningGate>>,
    /// Independent latch armed whenever external orphan open orders exist or authoritative live
    /// open-order reconciliation has not yet succeeded (NEVER bypassed when exposure limits are
    /// unset or DB is fresh).
    orphan_reconcile_required: bool,
    /// Configured quote freshness budget required for opening price protection. If `None`,
    /// opening price protection fails closed (`reason=freshness_budget_unconfigured`).
    price_freshness_budget: Option<Duration>,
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

impl Default for RiskGateState {
    fn default() -> Self {
        Self {
            config: Arc::new(RiskConfigSnapshot {
                version: 1,
                settings: AccountRiskSettings::default(),
            }),
            config_update_in_progress: false,
            paused_commit_seq: 0,
            next_pause_issue_seq: 0,
            latest_halt_issue_seq: 0,
            in_flight_halts: 0,
            pending_resume: None,
            pending_risk_limit_commit: None,
            reservations: HashMap::new(),
            amend_overlaps: HashMap::new(),
            next_amend_overlap_seq: 0,
            parent_algos: HashMap::new(),
            parent_algo_release_counts: HashMap::new(),
            active_twaps: BTreeMap::new(),
            startup_position_lags: HashMap::new(),
            next_twap_state_version: 0,
            unknown_twaps: HashMap::new(),
            twap_reconcile_required: false,
            orphan_open_order_count: 0,
            account_orders: AccountOrdersSnapshot::default(),
            account_gate: None,
            orphan_reconcile_required: false,
            price_freshness_budget: Some(DEFAULT_QUOTE_FRESHNESS_BUDGET),
            owner_epoch: 1,
            restored_reconcile_required: false,
            startup_intent_cleanup_blocked: false,
            nuke_in_progress: false,
            submit_rate_limiter: None,
        }
    }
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
        staged_override: Option<(bool, RiskLimitUpdate)>,
    ) -> anyhow::Result<Self> {
        let mut settings = store.load_risk_settings()?;
        settings.validate().map_err(anyhow::Error::msg)?;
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
            Some((true, update)) => {
                settings.max_order_notional = None;
                settings.max_market_exposure = None;
                settings.max_account_exposure = None;
                if let Some(bps) = update.max_adverse_price_bps {
                    settings.max_adverse_price_bps = Some(bps);
                }
                if let Some(bps) = update.max_spread_bps {
                    settings.max_spread_bps = Some(bps);
                }
                settings.validate().map_err(anyhow::Error::msg)?;
                Some(StagedRiskLimitMutation::Clear {
                    max_adverse_price_bps: update.max_adverse_price_bps,
                    max_spread_bps: update.max_spread_bps,
                })
            }
            Some((false, update)) if !update.is_empty() => {
                if let Some(limit) = update.max_order_notional {
                    settings.max_order_notional = Some(limit);
                }
                if let Some(limit) = update.max_market_exposure {
                    settings.max_market_exposure = Some(limit);
                }
                if let Some(limit) = update.max_account_exposure {
                    settings.max_account_exposure = Some(limit);
                }
                if let Some(bps) = update.max_adverse_price_bps {
                    settings.max_adverse_price_bps = Some(bps);
                }
                if let Some(bps) = update.max_spread_bps {
                    settings.max_spread_bps = Some(bps);
                }
                settings.validate().map_err(anyhow::Error::msg)?;
                Some(StagedRiskLimitMutation::Configure(update))
            }
            _ => None,
        };
        Ok(Self {
            store: Some(store),
            config_update_lock: Arc::new(Mutex::new(())),
            state: Arc::new(Mutex::new(RiskGateState {
                config: Arc::new(RiskConfigSnapshot {
                    version: 1,
                    settings,
                }),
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
    /// persistent risk limits yet. Call [`Self::commit_staged_risk_limits`] ONLY after live host
    /// startup, auth, and readiness succeed so failed activations leave pre-existing persisted caps
    /// untouched.
    ///
    /// # Errors
    ///
    /// Returns an error if loading existing persisted risk settings, validating overrides, or
    /// loading emergency nuke state fails.
    pub fn with_store_staged_limits(
        store: Arc<dyn RiskStateStore>,
        clear_risk_limits: bool,
        update: RiskLimitUpdate,
    ) -> anyhow::Result<Self> {
        Self::from_store(store, Some((clear_risk_limits, update)))
    }

    /// Persists any staged risk-limit overrides to the backing store once live activation succeeds.
    /// No-op when no staged mutation is pending or when the risk gate is in-memory.
    ///
    /// # Errors
    ///
    /// Returns an error if persisting the staged mutation fails.
    pub fn commit_staged_risk_limits(&self) -> anyhow::Result<()> {
        let _cfg_guard = self
            .config_update_lock
            .lock()
            .expect("config update lock poisoned");
        let pending = {
            let guard = self.state.lock().expect("risk gate state poisoned");
            guard.pending_risk_limit_commit
        };
        let Some(mutation) = pending else {
            return Ok(());
        };
        if let Some(store) = &self.store {
            match mutation {
                StagedRiskLimitMutation::Clear {
                    max_adverse_price_bps,
                    max_spread_bps,
                } => {
                    store.clear_risk_limits_with_price_guard(
                        max_adverse_price_bps,
                        max_spread_bps,
                    )?;
                }
                StagedRiskLimitMutation::Configure(update) => {
                    store.configure_risk_limits(update)?;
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
        Self::in_memory_with_settings(AccountRiskSettings {
            paused: false,
            max_order_notional,
            max_market_exposure,
            max_account_exposure: None,
            max_adverse_price_bps: None,
            max_spread_bps: None,
        })
    }

    /// Creates an in-memory risk gate with complete [`AccountRiskSettings`].
    #[must_use]
    pub fn in_memory_with_settings(settings: AccountRiskSettings) -> Self {
        Self {
            store: None,
            config_update_lock: Arc::new(Mutex::new(())),
            state: Arc::new(Mutex::new(RiskGateState {
                config: Arc::new(RiskConfigSnapshot {
                    version: 1,
                    settings,
                }),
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
        guard.config.settings.paused || guard.in_flight_halts > 0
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

    fn has_any_exposure_limit(settings: &AccountRiskSettings) -> bool {
        settings.max_market_exposure.is_some() || settings.max_account_exposure.is_some()
    }

    fn stale_connection(guard: &RiskGateState) -> bool {
        guard
            .account_gate
            .as_ref()
            .is_some_and(|gate| !gate.account_snapshot_current())
    }

    /// Match admission and the final writer check, even before the async watcher wakes.
    pub fn bind_account_gate(&self, gate: Arc<dyn OpeningGate>) {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .account_gate = Some(gate);
    }

    fn opening_blocked_locked(guard: &RiskGateState) -> bool {
        guard.config_update_in_progress
            || Self::is_paused_locked(guard)
            || guard.restored_reconcile_required
            || guard.startup_intent_cleanup_blocked
            || Self::stale_connection(guard)
            || guard.orphan_reconcile_required
            || guard.orphan_open_order_count > 0
            || guard.nuke_in_progress
            || (guard.twap_reconcile_required
                && Self::has_any_exposure_limit(&guard.config.settings))
    }

    fn check_opening_latches_locked(guard: &RiskGateState) -> Result<(), CommandError> {
        if guard.config_update_in_progress {
            return Err(CommandError::new(
                "risk_config_updating",
                "Risk settings update is in progress; new opening orders are paused until persistence completes.",
            ));
        }
        if guard.nuke_in_progress {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Opening orders are blocked while an emergency nuke task is in progress.",
            ));
        }
        if Self::is_paused_locked(guard) {
            return Err(CommandError::new(
                "risk_paused",
                "Opening orders are paused for this account. Use 'resume' to resume opening.",
            ));
        }
        if guard.orphan_open_order_count > 0 {
            return Err(CommandError::new(
                "reconciliation_required",
                format!(
                    "External orphan open orders must be reconciled before opening orders (reason=orphan_open_orders count={})",
                    guard.orphan_open_order_count
                ),
            ));
        }
        if guard.orphan_reconcile_required || Self::stale_connection(guard) {
            return Err(CommandError::new(
                "reconciliation_required",
                "Account open-order reconciliation has not completed; opening orders are blocked until venue open orders reconcile.",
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
        Ok(())
    }

    /// Configures the quote freshness budget required by opening price protection.
    /// Setting `None` (or zero duration) causes opening price protection to fail closed
    /// (`reason=freshness_budget_unconfigured`).
    pub fn set_price_freshness_budget(&self, budget: Option<Duration>) {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .price_freshness_budget = budget.filter(|d| !d.is_zero());
    }

    /// Returns the currently configured quote freshness budget for opening price protection.
    #[must_use]
    pub fn price_freshness_budget(&self) -> Option<Duration> {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .price_freshness_budget
    }

    /// Arms or disarms the independent external open-order reconciliation latch (armed on live
    /// startup regardless of exposure limits or fresh DB state).
    pub fn set_orphan_reconcile_required(&self, required: bool) {
        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.orphan_reconcile_required = required;
            Self::opening_blocked_locked(&guard)
        };
        self.sync_opening_gates(opening_blocked);
    }

    /// Unresolved orders must block new exposure.
    pub fn apply_authoritative_orphan_open_orders(&self, orphan_count: u32) {
        let opening_blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.orphan_open_order_count = orphan_count;
            guard.orphan_reconcile_required = orphan_count > 0;
            Self::opening_blocked_locked(&guard)
        };
        self.sync_opening_gates(opening_blocked);
    }

    /// Read exactly the same open orders used for exposure checks, including updates
    /// from the execution stream received after the snapshot began.
    #[must_use]
    pub fn open_order_reports(
        &self,
        cache: &Cache,
        account: nautilus_model::identifiers::AccountId,
        instrument: Option<InstrumentId>,
    ) -> Vec<OrderStatusReport> {
        let guard = self.state.lock().expect("risk gate state poisoned");
        let snapshot = &guard.account_orders;
        let mut reports: Vec<_> = snapshot.current(cache, instrument).cloned().collect();
        reports.extend(
            cache
                .orders_open(None, instrument.as_ref(), None, None, None)
                .into_iter()
                .filter(|order| snapshot.use_cached(order))
                .filter_map(|order| {
                    crate::backtest_strategy_core::order_to_status_report(&order, account)
                }),
        );
        reports
    }

    /// Returns the current count of external orphan open orders observed by authoritative
    /// reconciliation.
    #[must_use]
    pub fn orphan_open_order_count(&self) -> u32 {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .orphan_open_order_count
    }

    /// Returns `true` when authoritative account-wide open-order reconciliation has not yet
    /// confirmed zero external orphan open orders.
    #[must_use]
    pub fn orphan_reconcile_required(&self) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        Self::stale_connection(&guard)
            || guard.orphan_reconcile_required
            || guard.orphan_open_order_count > 0
    }

    fn pending_resume_still_latest_locked(guard: &RiskGateState, pending: PendingResume) -> bool {
        !guard.config.settings.paused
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
            (
                guard.config.settings.clone(),
                Self::opening_blocked_locked(&guard),
            )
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

    /// Returns the current immutable versioned risk configuration snapshot.
    #[must_use]
    pub fn config_snapshot(&self) -> Arc<RiskConfigSnapshot> {
        Arc::clone(&self.state.lock().expect("risk gate state poisoned").config)
    }

    /// Returns the current risk settings snapshot.
    #[must_use]
    pub fn settings(&self) -> AccountRiskSettings {
        self.config_snapshot().settings.clone()
    }

    /// Returns the IPC [`RiskStatus`] view.
    #[must_use]
    pub fn status(&self) -> RiskStatus {
        let s = self.settings();
        RiskStatus {
            paused: s.paused,
            max_order_notional: s.max_order_notional,
            max_market_exposure: s.max_market_exposure,
            max_account_exposure: s.max_account_exposure,
            max_adverse_price_bps: Some(s.effective_max_adverse_price_bps()),
            max_spread_bps: Some(s.effective_max_spread_bps()),
        }
    }

    /// Atomically updates persisted risk settings while pausing new opening risk admission:
    /// 1. Marks `config_update_in_progress = true` and releases `self.state` (ZERO DB I/O under
    ///    the risk admission lock!).
    /// 2. Validates the proposed settings fail-closed (never silently degrades invalid/empty
    ///    values to unlimited or disabled).
    /// 3. Persists the validated settings to SQLite FIRST.
    /// 4. Publishes a new versioned immutable [`RiskConfigSnapshot`] and clears
    ///    `config_update_in_progress`.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if validation fails, a reconciliation/nuke latch forbids resuming,
    /// or durable persistence fails (leaving the previous immutable snapshot intact).
    pub fn update_risk_settings<F>(
        &self,
        mutate: F,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
        instruments: &[InstrumentId],
    ) -> Result<Arc<RiskConfigSnapshot>, CommandError>
    where
        F: FnOnce(&mut AccountRiskSettings),
    {
        let _cfg_guard = self
            .config_update_lock
            .lock()
            .expect("config update lock poisoned");

        let (prev_snapshot, latches) = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            guard.config_update_in_progress = true;
            let snap = Arc::clone(&guard.config);
            let latches = (
                guard.nuke_in_progress,
                guard.orphan_open_order_count,
                guard.orphan_reconcile_required,
                guard.restored_reconcile_required,
            );
            (snap, latches)
        };
        // Pause venue opening gates while update is in flight (risk lock already dropped!).
        self.sync_opening_gates(true);

        let restore_on_error =
            |err: CommandError| -> Result<Arc<RiskConfigSnapshot>, CommandError> {
                let opening_blocked = {
                    let mut guard = self.state.lock().expect("risk gate state poisoned");
                    guard.config_update_in_progress = false;
                    Self::opening_blocked_locked(&guard)
                };
                self.sync_opening_gates(opening_blocked);
                Err(err)
            };

        let mut next_settings = prev_snapshot.settings.clone();
        mutate(&mut next_settings);

        if let Err(err) = next_settings.validate() {
            return restore_on_error(CommandError::new("invalid_risk_config", err));
        }

        // Refuse unpausing whenever nuke, orphan open orders, or restore reconciliation is active
        // BEFORE writing to SQLite so durable `paused = true` is strictly preserved!
        if !next_settings.paused && prev_snapshot.settings.paused {
            let (nuke, orphan_count, orphan_req, restored_req) = latches;
            if nuke {
                return restore_on_error(CommandError::new(
                    "nuke_in_progress",
                    "Cannot resume opening orders while an emergency nuke task is in progress.",
                ));
            }
            if orphan_count > 0 {
                return restore_on_error(CommandError::new(
                    "reconciliation_required",
                    format!(
                        "External orphan open orders must be reconciled before resuming (reason=orphan_open_orders count={orphan_count})"
                    ),
                ));
            }
            if orphan_req {
                return restore_on_error(CommandError::new(
                    "reconciliation_required",
                    "Account open-order reconciliation has not completed; cannot resume opening orders.",
                ));
            }
            if restored_req {
                return restore_on_error(CommandError::new(
                    "reconciliation_required",
                    "Post-restore reconciliation has not completed; cannot resume opening orders while reconciliation is pending.",
                ));
            }
        }

        // Persist to SQLite FIRST with ZERO risk admission lock held!
        if let Some(store) = &self.store
            && let Err(err) = store.save_risk_settings(&next_settings)
        {
            return restore_on_error(CommandError::new("risk_unavailable", err.to_string()));
        }

        // Publish new versioned immutable snapshot under brief lock.
        let (published, opening_blocked) = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            let published = Arc::new(RiskConfigSnapshot {
                version: prev_snapshot.version.saturating_add(1),
                settings: next_settings,
            });
            guard.config = Arc::clone(&published);
            guard.config_update_in_progress = false;
            let blocked = Self::opening_blocked_locked(&guard);
            (published, blocked)
        };

        if let Some(engine) = risk_engine {
            let mut eng = engine.borrow_mut();
            eng.set_trading_state(if opening_blocked {
                TradingState::Reducing
            } else {
                TradingState::Active
            });
            if let Some(limit) = published.settings.max_order_notional {
                for &instrument_id in instruments {
                    eng.set_max_notional_per_order(instrument_id, limit);
                }
            }
        }
        self.sync_opening_gates(opening_blocked);
        Ok(published)
    }

    /// Validates and prepares a `paused` state transition before persisting to SQLite.
    ///
    /// When `paused == true`, immediately arms the fail-closed `in_flight_halts` latch (kept armed
    /// via the returned RAII [`PreparedPauseTransition`] until [`Self::finish_set_paused`] or drop),
    /// switches `RiskEngine` to `TradingState::Reducing`, and closes all registered venue
    /// `opening_gate`s before any blocking store write so concurrent opening orders are blocked at
    /// once.
    ///
    /// When `paused == false`, refuses BEFORE persisting to SQLite if emergency `nuke`, external
    /// orphan open orders (`reason=orphan_open_orders`), incomplete open-order reconciliation, or
    /// pending post-restore reconciliation forbids resuming (strictly preserving durable
    /// `paused = true`).
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] (`nuke_in_progress` or `reconciliation_required`) if attempting to
    /// unpause while a blocking latch forbids resuming.
    pub fn prepare_set_paused(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
    ) -> Result<PreparedPauseTransition, CommandError> {
        self.prepare_pause_transition(paused, risk_engine, false)
    }

    /// Only the durable pause bit may be lifted for a parked parent. All
    /// reconciliation latches still participate in the deferred transition.
    pub fn prepare_parked_resume(
        &self,
        risk_engine: &Rc<RefCell<RiskEngine>>,
    ) -> Result<PreparedPauseTransition, CommandError> {
        self.prepare_pause_transition(false, Some(risk_engine), true)
    }

    fn prepare_pause_transition(
        &self,
        paused: bool,
        risk_engine: Option<&Rc<RefCell<RiskEngine>>>,
        parked: bool,
    ) -> Result<PreparedPauseTransition, CommandError> {
        let issue_seq = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            if !paused {
                if guard.nuke_in_progress {
                    return Err(CommandError::new(
                        "nuke_in_progress",
                        "Cannot resume opening orders while an emergency nuke task is in progress.",
                    ));
                }
                if guard.orphan_open_order_count > 0 {
                    return Err(CommandError::new(
                        "reconciliation_required",
                        format!(
                            "External orphan open orders must be reconciled before resuming (reason=orphan_open_orders count={})",
                            guard.orphan_open_order_count
                        ),
                    ));
                }
                if guard.orphan_reconcile_required && !parked {
                    return Err(CommandError::new(
                        "reconciliation_required",
                        "Venue open-order orphan reconciliation has not completed; cannot resume opening orders while reconciliation is pending.",
                    ));
                }
                if guard.restored_reconcile_required {
                    return Err(CommandError::new(
                        "reconciliation_required",
                        "Post-restore reconciliation has not completed; cannot resume opening orders while reconciliation is pending.",
                    ));
                }
            }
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
    /// commit sequence (or `0` for in-memory gates), publishing a new versioned immutable
    /// [`RiskConfigSnapshot`], atomically releasing any in-flight halt latch, and synchronizing
    /// `RiskEngine` and all venue `opening_gate`s.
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
                let mut next_settings = guard.config.settings.clone();
                next_settings.paused = transition.paused;
                guard.config = Arc::new(RiskConfigSnapshot {
                    version: guard.config.version.saturating_add(1),
                    settings: next_settings,
                });
                true
            } else if commit_seq > guard.paused_commit_seq {
                guard.paused_commit_seq = commit_seq;
                let mut next_settings = guard.config.settings.clone();
                next_settings.paused = transition.paused;
                guard.config = Arc::new(RiskConfigSnapshot {
                    version: guard.config.version.saturating_add(1),
                    settings: next_settings,
                });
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

    /// Halts or resumes opening orders (`halt` / `resume`), persisting FIRST when DB-backed
    /// (with ZERO DB I/O under the risk admission lock), publishing a new versioned immutable
    /// config snapshot, flipping all venue `opening_gate`s, and updating
    /// `RiskEngine::set_trading_state`.
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] if `resume` is blocked by nuke/orphan/restore reconciliation
    /// latches (preserving durable `paused = true` untouched) or if persisting `paused` fails.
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

    /// Atomically validates and reserves worst-case simultaneous cancel-replace / amend overlap
    /// exposure for an opening order (`old_notional` already observed in `Cache` + `new_notional`
    /// replacement exposure) together with opening price protection when `book` is supplied.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if price protection, per-order notional, single-market exposure,
    /// or account-wide serial total exposure would be exceeded.
    #[allow(clippy::too_many_arguments)]
    pub fn reserve_amend_overlap(
        &self,
        cache: &Cache,
        client_order_id: ClientOrderId,
        instrument_id: InstrumentId,
        side: OrderSide,
        new_leaves_qty: Decimal,
        new_price: Decimal,
        reduce_only: bool,
        book: Option<&OrderBookFreshness>,
    ) -> Result<(), CommandError> {
        self.reserve_amend_overlap_with_token(
            cache,
            client_order_id,
            instrument_id,
            side,
            new_leaves_qty,
            new_price,
            reduce_only,
            book,
        )
        .map(|_| ())
    }

    /// Atomically validates and reserves worst-case simultaneous cancel-replace / amend overlap
    /// exposure for a single serialized amend on `client_order_id`, returning a unique monotonic
    /// token for safe release.
    ///
    /// Strictly serializes amends per `client_order_id`: if an earlier amend on the same
    /// `client_order_id` is still unconfirmed (including after timeout), a second amend is
    /// rejected with `amend_in_flight` so it can NEVER overwrite or shrink the earlier amend's
    /// exposure reservation or corrupt modify acknowledgment correlation.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if an amend is already in flight on `client_order_id`, or if
    /// price protection, per-order notional, single-market exposure, or account-wide serial total
    /// exposure would be exceeded.
    #[allow(clippy::too_many_arguments)]
    pub fn reserve_amend_overlap_with_token(
        &self,
        cache: &Cache,
        client_order_id: ClientOrderId,
        instrument_id: InstrumentId,
        side: OrderSide,
        new_leaves_qty: Decimal,
        new_price: Decimal,
        reduce_only: bool,
        book: Option<&OrderBookFreshness>,
    ) -> Result<u64, CommandError> {
        let new_notional = (new_leaves_qty * new_price).normalize();
        let price_check = OpeningPriceCheck {
            instrument_id,
            side,
            quantity: new_leaves_qty,
            worst_exec_price: new_price,
            reduce_only,
        };
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if guard.amend_overlaps.contains_key(&client_order_id) {
            return Err(CommandError::new(
                "amend_in_flight",
                format!(
                    "Order {client_order_id} already has an unconfirmed amend in flight; wait for it to settle before amending again"
                ),
            ));
        }
        let settings = guard.config.settings.clone();

        let existing_order = cache.order(&client_order_id);
        let pre_amend_filled = existing_order
            .as_ref()
            .map_or(Decimal::ZERO, |o| o.filled_qty().as_decimal());
        let pre_amend_venue_order_id = existing_order.as_deref().and_then(Order::venue_order_id);
        let target_total_qty = (pre_amend_filled + new_leaves_qty).normalize();
        let target_price = (new_price > Decimal::ZERO).then(|| new_price.normalize());

        let confirmed_reduce = reduce_only
            && confirmed_account_reduction(
                &guard,
                cache,
                instrument_id,
                side,
                new_leaves_qty,
                None,
            );
        if confirmed_reduce {
            guard.next_amend_overlap_seq = guard.next_amend_overlap_seq.saturating_add(1);
            let token = guard.next_amend_overlap_seq;
            guard.amend_overlaps.insert(
                client_order_id,
                AmendOverlapReservation {
                    instrument_id,
                    overlap_notional: Decimal::ZERO,
                    token,
                    target_total_qty,
                    target_price,
                    pre_amend_venue_order_id,
                    modify_command_id: None,
                },
            );
            return Ok(token);
        }

        if let Some(book) = book {
            validate_opening_price_protection_locked(
                &guard,
                &settings,
                cache,
                &price_check,
                book,
                None,
            )?;
        }

        if reduce_only {
            guard.next_amend_overlap_seq = guard.next_amend_overlap_seq.saturating_add(1);
            let token = guard.next_amend_overlap_seq;
            guard.amend_overlaps.insert(
                client_order_id,
                AmendOverlapReservation {
                    instrument_id,
                    overlap_notional: Decimal::ZERO,
                    token,
                    target_total_qty,
                    target_price,
                    pre_amend_venue_order_id,
                    modify_command_id: None,
                },
            );
            return Ok(token);
        }

        Self::check_opening_latches_locked(&guard)?;

        if new_notional <= Decimal::ZERO {
            return Err(CommandError::new(
                "risk_price_unbounded",
                "Amended order notional must be positive",
            ));
        }
        if let Some(limit) = settings.max_order_notional
            && new_notional > limit
        {
            return Err(CommandError::new(
                "risk_order_limit",
                format!("Order notional {new_notional} exceeds the per-order limit {limit}"),
            ));
        }

        let delta_overlap = new_notional;

        if Self::has_any_exposure_limit(&settings) && guard.twap_reconcile_required {
            return Err(CommandError::new(
                "risk_market_limit",
                "Unable to verify active native TWAP exposure from venue; refusing order amend until TWAP history reconciles",
            ));
        }

        if let Some(limit) = settings.max_market_exposure {
            let (observed, active_cids) = observed_market_exposure(cache, instrument_id, &guard);
            let reserved =
                compute_total_reserved_exposure(&guard, cache, &active_cids, instrument_id, None)?;
            let total = observed
                .checked_add(reserved)
                .and_then(|v| v.checked_add(delta_overlap))
                .ok_or_else(|| CommandError::new("risk_unavailable", "Market exposure overflow"))?;
            if total > limit {
                return Err(CommandError::new(
                    "risk_market_limit",
                    format!(
                        "Market exposure exceeds {limit} (venue {observed}, reserved {reserved}, amend overlap {delta_overlap})"
                    ),
                ));
            }
        }

        if let Some(limit) = settings.max_account_exposure {
            let (observed, active_cids) = observed_account_exposure(cache, &guard)?;
            let reserved =
                compute_total_account_reserved_exposure(&guard, cache, &active_cids, None)?;
            let total = observed
                .checked_add(reserved)
                .and_then(|v| v.checked_add(delta_overlap))
                .ok_or_else(|| {
                    CommandError::new("risk_unavailable", "Account exposure overflow")
                })?;
            if total > limit {
                return Err(CommandError::new(
                    "risk_account_limit",
                    format!(
                        "Account exposure exceeds {limit} (venue {observed}, reserved {reserved}, amend overlap {delta_overlap})"
                    ),
                ));
            }
        }

        guard.next_amend_overlap_seq = guard.next_amend_overlap_seq.saturating_add(1);
        let token = guard.next_amend_overlap_seq;
        guard.amend_overlaps.insert(
            client_order_id,
            AmendOverlapReservation {
                instrument_id,
                overlap_notional: new_notional,
                token,
                target_total_qty,
                target_price,
                pre_amend_venue_order_id,
                modify_command_id: None,
            },
        );
        Ok(token)
    }

    /// Binds the originating Nautilus `ModifyOrder` command ID (from `OrderPendingUpdate`) onto
    /// the active in-flight amend overlap reservation for strict event correlation.
    pub fn bind_amend_command_id(&self, client_order_id: &ClientOrderId, command_id: UUID4) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if let Some(entry) = guard.amend_overlaps.get_mut(client_order_id) {
            entry.modify_command_id = Some(command_id);
        }
    }

    /// Strictly correlates an incoming [`OrderUpdated`] against the active in-flight amend overlap
    /// reservation on `event.client_order_id`, releasing it ONLY when the update actually matches
    /// the in-flight amend's target post-modify state and originating command identity.
    pub fn try_release_amend_overlap_for_update(&self, event: &OrderUpdated) -> AmendEventMatch {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let Some(res) = guard.amend_overlaps.get(&event.client_order_id) else {
            return AmendEventMatch::NoReservation;
        };

        // A reconciliation snapshot can repeat the target price and size from a much
        // older OID (A -> B -> A). Only the bound command identifies this generation.
        if res
            .modify_command_id
            .is_some_and(|id| event.causation_id != Some(id))
        {
            return AmendEventMatch::Mismatch;
        }

        if event.quantity.as_decimal().normalize() != res.target_total_qty {
            return AmendEventMatch::Mismatch;
        }

        if let Some(target_px) = res.target_price {
            let event_px = event
                .price
                .or(event.trigger_price)
                .map(|p| p.as_decimal().normalize());
            if event_px != Some(target_px) {
                return AmendEventMatch::Mismatch;
            }
        }

        if event.reconciliation
            && res.pre_amend_venue_order_id.is_some()
            && event.venue_order_id == res.pre_amend_venue_order_id
        {
            return AmendEventMatch::Mismatch;
        }

        guard.amend_overlaps.remove(&event.client_order_id);
        AmendEventMatch::Matched
    }

    /// Strictly correlates an incoming `OrderModifyRejected` or `OrderModifyDenied` against the
    /// active in-flight amend overlap reservation on `client_order_id`, releasing it ONLY when
    /// the rejection matches the active modify command/generation.
    pub fn try_release_amend_overlap_for_reject(
        &self,
        client_order_id: &ClientOrderId,
        causation_id: Option<UUID4>,
        venue_order_id: Option<VenueOrderId>,
    ) -> AmendEventMatch {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let Some(res) = guard.amend_overlaps.get(client_order_id) else {
            return AmendEventMatch::NoReservation;
        };

        if let Some(expected_cmd) = res.modify_command_id {
            if causation_id != Some(expected_cmd) {
                return AmendEventMatch::Mismatch;
            }
        } else if let (Some(ev_voi), Some(pre_voi)) = (venue_order_id, res.pre_amend_venue_order_id)
            && ev_voi != pre_voi
        {
            return AmendEventMatch::Mismatch;
        }

        guard.amend_overlaps.remove(client_order_id);
        AmendEventMatch::Matched
    }

    /// Releases a previously reserved cancel-replace / amend overlap ONLY if the active reservation
    /// on `client_order_id` still matches `token` (preventing stale callers from releasing a newer
    /// amend's reservation).
    pub fn release_amend_overlap_token(&self, client_order_id: &ClientOrderId, token: u64) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        if guard
            .amend_overlaps
            .get(client_order_id)
            .is_some_and(|entry| entry.token == token)
        {
            guard.amend_overlaps.remove(client_order_id);
        }
    }

    /// Releases a previously reserved cancel-replace / amend overlap once the amend is confirmed
    /// settled or confirmed not sent / rejected (NEVER call on uncertain/timed-out amends).
    pub fn release_amend_overlap(&self, client_order_id: &ClientOrderId) {
        self.state
            .lock()
            .expect("risk gate state poisoned")
            .amend_overlaps
            .remove(client_order_id);
    }

    /// Checks opening adverse-direction price protection and abnormal wide-spread guard on a
    /// single rounded execution price (for market slippage-capped orders, limit orders, amends,
    /// trigger orders, and local smart-order child slices).
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] with code `"risk_price_guard"` and a standalone `reason=...` tag.
    pub fn check_opening_price_protection(
        &self,
        cache: &Cache,
        order: &OpeningPriceCheck,
        book: &OrderBookFreshness,
        bracket_entry: Option<(OrderSide, Decimal)>,
    ) -> Result<(), CommandError> {
        let guard = self.state.lock().expect("risk gate state poisoned");
        let settings = guard.config.settings.clone();
        validate_opening_price_protection_locked(
            &guard,
            &settings,
            cache,
            order,
            book,
            bracket_entry,
        )
    }

    /// Reserves an opening native TWAP and charges exactly one submit token.
    /// A verified pure reduction requires no book valuation.
    pub fn admit_native_twap(
        &self,
        cache: &Cache,
        twap: &NativeTwap,
        book: &OrderBookFreshness,
    ) -> Result<Option<NativeTwapValuation>, CommandError> {
        self.check_native_twap(cache, twap, book, NativeTwapPhase::Admission)
    }

    /// After journaling, revalue the same reservation against the latest book, latches
    /// and limits. Never charge another submit token or count this reservation twice.
    pub fn recheck_native_twap_pre_send(
        &self,
        cache: &Cache,
        twap: &NativeTwap,
        book: &OrderBookFreshness,
    ) -> Result<Option<NativeTwapValuation>, CommandError> {
        self.check_native_twap(cache, twap, book, NativeTwapPhase::PreSend)
    }

    /// Revalidate incoming book updates while an opening native TWAP is queued.
    pub fn check_native_twap_book(
        &self,
        instrument_id: InstrumentId,
        book: &OrderBookFreshness,
    ) -> Result<(), CommandError> {
        let guard = self.state.lock().expect("risk gate state poisoned");
        validate_opening_book_locked(&guard, instrument_id, book).map(|_| ())
    }

    fn check_native_twap(
        &self,
        cache: &Cache,
        twap: &NativeTwap,
        book: &OrderBookFreshness,
        phase: NativeTwapPhase,
    ) -> Result<Option<NativeTwapValuation>, CommandError> {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let NativeTwap {
            client_order_id,
            instrument_id,
            side,
            quantity,
            reduce_only,
        } = *twap;
        if !reduce_only {
            Self::check_opening_latches_locked(&guard)?;
            let reservation = guard.reservations.get(&client_order_id);
            let valid = match phase {
                NativeTwapPhase::Admission => reservation.is_none(),
                NativeTwapPhase::PreSend => reservation.is_some_and(|(id, _)| *id == instrument_id),
            };
            if !valid {
                return Err(CommandError::new(
                    "risk_unavailable",
                    "Unexpected native TWAP reservation state",
                ));
            }
        }

        let valuation = if reduce_only
            && confirmed_account_reduction(&guard, cache, instrument_id, side, quantity, None)
        {
            None
        } else {
            let (quote, remaining_freshness) =
                validate_opening_book_locked(&guard, instrument_id, book)?;
            let exposure_price = match side {
                OrderSide::Buy => quote.ask_price,
                OrderSide::Sell => quote.bid_price,
            }
            .as_decimal();
            Some(NativeTwapValuation {
                exposure_price,
                remaining_freshness,
            })
        };

        let notional = if reduce_only {
            None
        } else {
            let price = valuation
                .expect("opening TWAP requires a validated book")
                .exposure_price;
            let notional = quantity
                .checked_mul(price)
                .filter(|n| *n > Decimal::ZERO)
                .ok_or_else(|| {
                    CommandError::new(
                        "risk_price_unbounded",
                        "Invalid native TWAP exposure valuation",
                    )
                })?
                .normalize();
            Self::check_native_twap_exposure(
                &guard,
                cache,
                instrument_id,
                client_order_id,
                notional,
            )?;
            Some(notional)
        };
        if phase == NativeTwapPhase::Admission
            && let Some(limiter) = guard.submit_rate_limiter.as_mut()
        {
            limiter.try_acquire(1, Instant::now())?;
        }
        if let Some(notional) = notional {
            guard
                .reservations
                .insert(client_order_id, (instrument_id, notional));
        }
        Ok(valuation)
    }

    fn check_native_twap_exposure(
        guard: &RiskGateState,
        cache: &Cache,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        new_notional: Decimal,
    ) -> Result<(), CommandError> {
        let settings = &guard.config.settings;
        if let Some(limit) = settings.max_order_notional
            && new_notional > limit
        {
            return Err(CommandError::new(
                "risk_order_limit",
                format!("Order notional {new_notional} exceeds the per-order limit {limit}"),
            ));
        }

        if Self::has_any_exposure_limit(settings) && guard.twap_reconcile_required {
            return Err(CommandError::new(
                "risk_market_limit",
                "Unable to verify active native TWAP exposure from venue; refusing opening native TWAP until TWAP history reconciles",
            ));
        }

        if let Some(limit) = settings.max_market_exposure {
            let (observed, mut active_cids) = observed_market_exposure(cache, instrument_id, guard);
            active_cids.insert(client_order_id);
            let reserved =
                compute_total_reserved_exposure(guard, cache, &active_cids, instrument_id, None)?;
            let total = observed
                .checked_add(reserved)
                .and_then(|v| v.checked_add(new_notional))
                .ok_or_else(|| CommandError::new("risk_unavailable", "Market exposure overflow"))?;
            if total > limit {
                return Err(CommandError::new(
                    "risk_market_limit",
                    format!(
                        "Market exposure exceeds {limit} (venue {observed}, reserved {reserved}, order {new_notional})"
                    ),
                ));
            }
        }

        if let Some(limit) = settings.max_account_exposure {
            let (observed, mut active_cids) = observed_account_exposure(cache, guard)?;
            active_cids.insert(client_order_id);
            let reserved =
                compute_total_account_reserved_exposure(guard, cache, &active_cids, None)?;
            let total = observed
                .checked_add(reserved)
                .and_then(|v| v.checked_add(new_notional))
                .ok_or_else(|| {
                    CommandError::new("risk_unavailable", "Account exposure overflow")
                })?;
            if total > limit {
                return Err(CommandError::new(
                    "risk_account_limit",
                    format!(
                        "Account exposure exceeds {limit} (venue {observed}, reserved {reserved}, order {new_notional})"
                    ),
                ));
            }
        }

        Ok(())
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
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.reservations.remove(client_order_id);
        guard.amend_overlaps.remove(client_order_id);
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
        Self::check_opening_latches_locked(&guard)?;
        let settings = guard.config.settings.clone();
        if Self::has_any_exposure_limit(&settings) && guard.twap_reconcile_required {
            return Err(CommandError::new(
                "risk_market_limit",
                "Unable to verify active native TWAP exposure from venue; refusing opening smart order until TWAP history reconciles",
            ));
        }
        if let Some(limit) = settings.max_market_exposure {
            let (observed, active_cids) = observed_market_exposure(cache, instrument_id, &guard);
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
        if let Some(limit) = settings.max_account_exposure {
            let (observed, active_cids) = observed_account_exposure(cache, &guard)?;
            let net_reserved = compute_total_account_reserved_exposure(
                &guard,
                cache,
                &active_cids,
                Some(parent_id),
            )?;
            let total = observed
                .checked_add(net_reserved)
                .and_then(|v| v.checked_add(total_notional))
                .ok_or_else(|| {
                    CommandError::new("risk_unavailable", "Account exposure overflow")
                })?;
            if total > limit {
                return Err(CommandError::new(
                    "risk_account_limit",
                    format!(
                        "Account exposure exceeds {limit} (venue {observed}, reserved {net_reserved}, new {total_notional})"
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
        Self::check_opening_latches_locked(&guard)?;
        let settings = guard.config.settings.clone();
        if Self::has_any_exposure_limit(&settings) && guard.twap_reconcile_required {
            return Err(CommandError::new(
                "risk_market_limit",
                "Unable to verify active native TWAP exposure from venue; refusing recovered smart order until TWAP history reconciles",
            ));
        }
        if let Some(limit) = settings.max_market_exposure {
            let (observed, active_cids) = observed_market_exposure(cache, instrument_id, &guard);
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
        if let Some(limit) = settings.max_account_exposure {
            let (observed, active_cids) = observed_account_exposure(cache, &guard)?;
            let net_reserved = compute_total_account_reserved_exposure(
                &guard,
                cache,
                &active_cids,
                Some(parent_id),
            )?;
            let uncounted_open_child = recovered_open_child
                .as_ref()
                .filter(|(cid, _)| !active_cids.contains(cid))
                .map_or(Decimal::ZERO, |(_, n)| *n);
            let additional = unallocated_remaining_notional
                .checked_add(uncounted_open_child)
                .ok_or_else(|| {
                    CommandError::new("risk_unavailable", "Account exposure overflow")
                })?;
            let total = observed
                .checked_add(net_reserved)
                .and_then(|v| v.checked_add(additional))
                .ok_or_else(|| {
                    CommandError::new("risk_unavailable", "Account exposure overflow")
                })?;
            if total > limit {
                return Err(CommandError::new(
                    "risk_account_limit",
                    format!(
                        "Account exposure exceeds {limit} (venue {observed}, reserved {net_reserved}, recovered {additional})"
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
        Self::check_opening_latches_locked(&guard)?;
        let settings = guard.config.settings.clone();
        if let Some(limit) = settings.max_order_notional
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
        if Self::has_any_exposure_limit(&settings) && guard.twap_reconcile_required {
            return Err(CommandError::new(
                "risk_market_limit",
                "Unable to verify active native TWAP exposure from venue; refusing smart-order child until TWAP history reconciles",
            ));
        }
        let overflow = (child_notional - reserved_remaining_notional).max(Decimal::ZERO);
        if overflow > Decimal::ZERO {
            if let Some(limit) = settings.max_market_exposure {
                let (observed, active_cids) =
                    observed_market_exposure(cache, instrument_id, &guard);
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
            if let Some(limit) = settings.max_account_exposure {
                let (observed, active_cids) = observed_account_exposure(cache, &guard)?;
                let existing_reserved =
                    compute_total_account_reserved_exposure(&guard, cache, &active_cids, None)?;
                let total = observed
                    .checked_add(existing_reserved)
                    .and_then(|v| v.checked_add(overflow))
                    .ok_or_else(|| {
                        CommandError::new("risk_unavailable", "Account exposure overflow")
                    })?;
                if total > limit {
                    return Err(CommandError::new(
                        "risk_account_limit",
                        format!(
                            "Account exposure exceeds {limit} (venue {observed}, reserved {existing_reserved}, child overflow {overflow})"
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
        let guard = self.state.lock().expect("risk gate state poisoned");
        let (_, active_cids) = observed_market_exposure(cache, instrument_id, &guard);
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
        let guard = self.state.lock().expect("risk gate state poisoned");
        let (_, active_cids) = observed_market_exposure(cache, instrument_id, &guard);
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

    /// Commit account positions and open orders together. A stream fill during the
    /// fetch invalidates the position baseline. No strategy ownership or events are inferred.
    #[must_use]
    pub fn apply_account_snapshot(
        &self,
        cache: &Cache,
        cursor: AccountOrderCursor,
        orders: Vec<OrderStatusReport>,
        positions: Option<AccountPositionSync>,
    ) -> bool {
        if let Some(sync) = &positions
            && (sync
                .cache_before
                .iter()
                .any(|(&id, &before)| observed_signed_position_qty(cache, id) != before)
                || sync
                    .differences
                    .iter()
                    .any(|d| !sync.cache_before.contains_key(&d.instrument_id)))
        {
            return false;
        }
        let blocked = {
            let mut guard = self.state.lock().expect("risk gate state poisoned");
            if let Some(sync) = positions {
                // Only release entries whose version was captured before the venue request.
                for (id, captured) in sync.synced_targets {
                    release_captured_targets_locked(&mut guard, id, &captured);
                }
                for diff in sync.differences {
                    let state_version = guard.next_state_version();
                    guard.startup_position_lags.insert(
                        diff.instrument_id,
                        StartupPositionLag {
                            venue_qty: diff.venue_qty,
                            cache_qty: sync.cache_before[&diff.instrument_id],
                            fallback_ref_px: diff.fallback_ref_px,
                            state_version,
                        },
                    );
                }
                guard.twap_reconcile_required = false;
            }
            guard.account_orders = AccountOrdersSnapshot { cursor, orders };
            guard.orphan_open_order_count = 0;
            guard.orphan_reconcile_required = false;
            Self::opening_blocked_locked(&guard)
        };
        self.sync_opening_gates(blocked);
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
        self.mark_reserved_native_twap_unknown(input.cid, input);
    }

    /// Atomically transfer a temporary reservation to its durable unknown-attempt key.
    pub fn mark_reserved_native_twap_unknown(
        &self,
        reserved_cid: ClientOrderId,
        input: UnknownNativeTwapInput,
    ) {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        guard.reservations.remove(&reserved_cid);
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

    /// Returns `true` when account-wide startup/restore/orphan reconciliation is incomplete and
    /// actively blocking new opening orders.
    #[must_use]
    pub fn account_reconcile_blocking(&self) -> bool {
        let guard = self.state.lock().expect("risk gate state poisoned");
        Self::stale_connection(&guard)
            || guard.restored_reconcile_required
            || guard.startup_intent_cleanup_blocked
            || guard.orphan_reconcile_required
            || guard.orphan_open_order_count > 0
            || (guard.twap_reconcile_required
                && Self::has_any_exposure_limit(&guard.config.settings))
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
        if authoritative_venue_signed_qty.is_zero()
            && !cache_after_signed_qty.is_zero()
            && !guard.startup_position_lags.contains_key(&instrument_id)
        {
            let state_version = guard.next_state_version();
            guard.startup_position_lags.insert(
                instrument_id,
                StartupPositionLag {
                    venue_qty: Decimal::ZERO,
                    cache_qty: cache_after_signed_qty,
                    fallback_ref_px: Decimal::ZERO,
                    state_version,
                },
            );
        }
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

    /// Checks proposed orders against risk limits, optional opening price protection, and the
    /// shared per-order-leg submit rate limit for `total_legs`, atomically reserving admitted
    /// opening exposure within a single serial account-level ledger commit.
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] with code `"risk_paused"`, `"reconciliation_required"`,
    /// `"risk_price_guard"`, `"risk_order_limit"`, `"risk_market_limit"`, `"risk_account_limit"`,
    /// `"risk_price_unbounded"`, or `"order_denied"`.
    pub fn admit_with_leg_count(
        &self,
        cache: &Cache,
        orders: &[ProposedRiskOrder],
        total_legs: usize,
    ) -> Result<(), CommandError> {
        self.admit_internal(cache, orders, None, total_legs)
    }

    /// Checks proposed orders together with opening adverse-direction price protection and
    /// abnormal wide-spread guard inside the same atomic serial risk admission lock.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if any latch, price guard, notional, single-market, account-wide,
    /// or submit-rate rule rejects the submission.
    pub fn admit_with_price_guard(
        &self,
        cache: &Cache,
        orders: &[ProposedRiskOrder],
        price_checks: &[OpeningPriceCheck],
        book: &OrderBookFreshness,
        total_legs: usize,
    ) -> Result<(), CommandError> {
        self.admit_internal(cache, orders, Some((price_checks, book)), total_legs)
    }

    fn admit_internal(
        &self,
        cache: &Cache,
        orders: &[ProposedRiskOrder],
        price_guard: Option<(&[OpeningPriceCheck], &OrderBookFreshness)>,
        total_legs: usize,
    ) -> Result<(), CommandError> {
        let mut guard = self.state.lock().expect("risk gate state poisoned");
        let settings = guard.config.settings.clone();

        let opening_orders: Vec<&ProposedRiskOrder> =
            orders.iter().filter(|o| !o.reduce_only).collect();

        // 1. Opening latches (config update, nuke, orphan open orders, restored reconcile, pause)
        if !opening_orders.is_empty() {
            Self::check_opening_latches_locked(&guard)?;
        }

        // 2. Uniform opening adverse-direction price protection & abnormal wide-spread guard.
        //    Exempts ONLY confirmed non-reversing reduce_only orders.
        if let Some((checks, book)) = price_guard {
            let bracket_entry = checks
                .iter()
                .find(|c| !c.reduce_only)
                .map(|c| (c.side, c.quantity));
            for check in checks {
                validate_opening_price_protection_locked(
                    &guard,
                    &settings,
                    cache,
                    check,
                    book,
                    bracket_entry,
                )?;
            }
        }

        if !opening_orders.is_empty() {
            // 3. Per-order notional check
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

            // 4. Atomic single-market AND account-wide serial total exposure validation
            if Self::has_any_exposure_limit(&settings) {
                if guard.twap_reconcile_required {
                    return Err(CommandError::new(
                        "risk_market_limit",
                        "Unable to verify active native TWAP exposure from venue; refusing opening order until TWAP history reconciles",
                    ));
                }

                let mut proposed_by_inst: HashMap<InstrumentId, Decimal> = HashMap::new();
                let mut total_proposed = Decimal::ZERO;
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
                    total_proposed = total_proposed.checked_add(notional).ok_or_else(|| {
                        CommandError::new("risk_unavailable", "Proposed account exposure overflow")
                    })?;
                }

                if let Some(limit) = settings.max_market_exposure {
                    for (instrument_id, proposed) in &proposed_by_inst {
                        let (observed, active_cids) =
                            observed_market_exposure(cache, *instrument_id, &guard);
                        let reserved = compute_total_reserved_exposure(
                            &guard,
                            cache,
                            &active_cids,
                            *instrument_id,
                            None,
                        )?;
                        let total = observed
                            .checked_add(reserved)
                            .and_then(|v| v.checked_add(*proposed))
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

                if let Some(limit) = settings.max_account_exposure {
                    let (observed, active_cids) = observed_account_exposure(cache, &guard)?;
                    let reserved =
                        compute_total_account_reserved_exposure(&guard, cache, &active_cids, None)?;
                    let total = observed
                        .checked_add(reserved)
                        .and_then(|v| v.checked_add(total_proposed))
                        .ok_or_else(|| {
                            CommandError::new("risk_unavailable", "Account exposure overflow")
                        })?;
                    if total > limit {
                        return Err(CommandError::new(
                            "risk_account_limit",
                            format!(
                                "Account exposure exceeds {limit} (venue {observed}, reserved {reserved}, new {total_proposed})"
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

        // Reserve all admitted opening orders atomically inside the same lock acquisition.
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

fn confirmed_account_reduction(
    guard: &RiskGateState,
    cache: &Cache,
    instrument_id: InstrumentId,
    side: OrderSide,
    quantity: Decimal,
    entry: Option<(OrderSide, Decimal)>,
) -> bool {
    let cached = observed_signed_position_qty(cache, instrument_id);
    let net = match guard.startup_position_lags.get(&instrument_id) {
        Some(lag) if lag.cache_qty == cached => lag.venue_qty,
        Some(_) => Decimal::ZERO, // new fills require a fresh position check
        None => cached,
    };
    confirms_reduction(net, side, quantity, entry)
}

/// Returns `true` ONLY when `reduce_only` is confirmed non-reversing against either an existing
/// open position in `cache` or an opening entry leg in the same atomic bracket order list.
#[must_use]
pub fn is_confirmed_non_reversing_reduce_only(
    cache: &Cache,
    instrument_id: InstrumentId,
    side: OrderSide,
    quantity: Decimal,
    bracket_entry: Option<(OrderSide, Decimal)>,
) -> bool {
    if quantity <= Decimal::ZERO {
        return false;
    }
    confirms_reduction(
        observed_signed_position_qty(cache, instrument_id),
        side,
        quantity,
        bracket_entry,
    )
}

fn confirms_reduction(
    signed_pos: Decimal,
    side: OrderSide,
    quantity: Decimal,
    bracket_entry: Option<(OrderSide, Decimal)>,
) -> bool {
    if quantity <= Decimal::ZERO {
        return false;
    }
    let reduces_existing = match side {
        OrderSide::Sell => signed_pos > Decimal::ZERO && quantity <= signed_pos,
        OrderSide::Buy => signed_pos < Decimal::ZERO && quantity <= signed_pos.abs(),
    };
    if reduces_existing {
        return true;
    }
    if let Some((entry_side, entry_qty)) = bracket_entry {
        return entry_qty > Decimal::ZERO
            && quantity <= entry_qty
            && matches!(
                (entry_side, side),
                (OrderSide::Buy, OrderSide::Sell) | (OrderSide::Sell, OrderSide::Buy)
            );
    }
    false
}

fn validate_opening_price_protection_locked(
    guard: &RiskGateState,
    settings: &AccountRiskSettings,
    cache: &Cache,
    order: &OpeningPriceCheck,
    book: &OrderBookFreshness,
    bracket_entry: Option<(OrderSide, Decimal)>,
) -> Result<(), CommandError> {
    // ONLY confirmed non-reversing `reduce_only` orders are exempt.
    if order.reduce_only
        && confirmed_account_reduction(
            guard,
            cache,
            order.instrument_id,
            order.side,
            order.quantity,
            bracket_entry,
        )
    {
        return Ok(());
    }

    let (quote, _) = validate_opening_book_locked(guard, order.instrument_id, book)?;
    let best_bid = quote.bid_price.as_decimal();
    let best_ask = quote.ask_price.as_decimal();
    if order.worst_exec_price <= Decimal::ZERO {
        return Err(CommandError::new(
            "risk_price_guard",
            "Opening order has non-positive execution price (reason=invalid_execution_price)",
        ));
    }

    // Exact division-free adverse-direction deviation check:
    // Buy:  worst_exec_price * 10_000 > best_ask * (10_000 + max_adverse_bps)
    // Sell: worst_exec_price * 10_000 < best_bid * (10_000 - max_adverse_bps)
    let max_adverse_bps = settings.effective_max_adverse_price_bps();
    let bps_scale = Decimal::from(10_000u32);
    let exec_scaled = order
        .worst_exec_price
        .checked_mul(bps_scale)
        .ok_or_else(|| CommandError::new("risk_price_guard", "Price arithmetic overflow"))?;
    match order.side {
        OrderSide::Buy => {
            let cap_scaled = best_ask
                .checked_mul(Decimal::from(10_000u32 + max_adverse_bps))
                .ok_or_else(|| {
                    CommandError::new("risk_price_guard", "Price arithmetic overflow")
                })?;
            if exec_scaled > cap_scaled {
                return Err(CommandError::new(
                    "risk_price_guard",
                    format!(
                        "Buy worst execution price {} exceeds +{max_adverse_bps} bps above best_ask={best_ask} (default={DEFAULT_MAX_ADVERSE_PRICE_BPS} reason=adverse_price_deviation)",
                        order.worst_exec_price
                    ),
                ));
            }
        }
        OrderSide::Sell => {
            let floor_bps = 10_000u32.saturating_sub(max_adverse_bps);
            let floor_scaled = best_bid
                .checked_mul(Decimal::from(floor_bps))
                .ok_or_else(|| {
                    CommandError::new("risk_price_guard", "Price arithmetic overflow")
                })?;
            if exec_scaled < floor_scaled {
                return Err(CommandError::new(
                    "risk_price_guard",
                    format!(
                        "Sell worst execution price {} breaches -{max_adverse_bps} bps below best_bid={best_bid} (default={DEFAULT_MAX_ADVERSE_PRICE_BPS} reason=adverse_price_deviation)",
                        order.worst_exec_price
                    ),
                ));
            }
        }
    }

    Ok(())
}

/// Remaining lifetime for cache reuse, admission and the monotonic pre-wire deadline.
/// Measure venue skew at receipt so a bad future timestamp cannot become valid by waiting.
/// Even tolerated skew cannot extend the local receipt lifetime.
pub fn remaining_quote_freshness(
    quote: &QuoteTick,
    now_ns: u64,
    budget: Duration,
) -> Result<Duration, CommandError> {
    const MAX_VENUE_CLOCK_SKEW_NS: u64 = 250_000_000;
    let event = quote.ts_event.as_u64();
    let received = quote.ts_init.as_u64();
    if received > now_ns || event.saturating_sub(received) > MAX_VENUE_CLOCK_SKEW_NS {
        return Err(CommandError::new(
            "risk_price_guard",
            "Orderbook quote timestamp is in the future (reason=future_quote)",
        ));
    }
    let age = Duration::from_nanos(now_ns - event.min(received));
    if event == 0 || received == 0 || age >= budget {
        return Err(CommandError::new(
            "risk_price_guard",
            format!(
                "Orderbook quote is stale (age_ms={} budget_ms={} reason=stale_quote)",
                age.as_millis(),
                budget.as_millis()
            ),
        ));
    }
    Ok(budget - age)
}

/// Common to all opening orders, including venue-native TWAPs. No mark-price fallback.
fn validate_opening_book_locked(
    guard: &RiskGateState,
    instrument_id: InstrumentId,
    book: &OrderBookFreshness,
) -> Result<(QuoteTick, Duration), CommandError> {
    let Some(budget) = guard.price_freshness_budget.filter(|d| !d.is_zero()) else {
        return Err(CommandError::new(
            "risk_price_guard",
            "Opening price protection requires a configured quote freshness budget (reason=freshness_budget_unconfigured)",
        ));
    };

    if !book.feed_connected {
        return Err(CommandError::new(
            "risk_price_guard",
            "Orderbook feed is disconnected; refusing opening order fail-closed (reason=feed_disconnected)",
        ));
    }
    if !book.sequence_recovered {
        return Err(CommandError::new(
            "risk_price_guard",
            "Orderbook sequence is not recovered; refusing opening order fail-closed (reason=sequence_unrecovered)",
        ));
    }

    let Some(quote) = book.quote.filter(|q| q.instrument_id == instrument_id) else {
        return Err(CommandError::new(
            "risk_price_guard",
            "Missing fresh two-sided orderbook quote; refusing mark_price fallback (reason=missing_quote)",
        ));
    };

    let best_bid = quote.bid_price.as_decimal();
    let best_ask = quote.ask_price.as_decimal();
    let bid_size = quote.bid_size.as_decimal();
    let ask_size = quote.ask_size.as_decimal();
    if best_bid <= Decimal::ZERO
        || best_ask <= Decimal::ZERO
        || bid_size <= Decimal::ZERO
        || ask_size <= Decimal::ZERO
    {
        return Err(CommandError::new(
            "risk_price_guard",
            format!(
                "Incomplete two-sided orderbook quote bid={best_bid} ask={best_ask} (reason=missing_book_side)"
            ),
        ));
    }
    if best_bid >= best_ask {
        return Err(CommandError::new(
            "risk_price_guard",
            format!(
                "Crossed or inverted orderbook quote bid={best_bid} ask={best_ask} (reason=crossed_book)"
            ),
        ));
    }

    let remaining = remaining_quote_freshness(&quote, book.now_ns, budget)?;

    // Exact division-free Decimal arithmetic (zero floating-point drift):
    // spread / mid > max_spread_bps / 10_000  <=>  (ask - bid) * 20_000 > max_spread_bps * (bid + ask)
    let max_spread_bps = guard.config.settings.effective_max_spread_bps();
    let spread = best_ask - best_bid;
    let two_mid = best_bid + best_ask;
    let spread_lhs = spread
        .checked_mul(Decimal::from(20_000u32))
        .ok_or_else(|| CommandError::new("risk_price_guard", "Spread arithmetic overflow"))?;
    let spread_rhs = Decimal::from(max_spread_bps)
        .checked_mul(two_mid)
        .ok_or_else(|| CommandError::new("risk_price_guard", "Spread arithmetic overflow"))?;
    if spread_lhs > spread_rhs {
        return Err(CommandError::new(
            "risk_price_guard",
            format!(
                "Orderbook spread exceeds {max_spread_bps} bps (bid={best_bid} ask={best_ask} default={DEFAULT_MAX_SPREAD_BPS} reason=wide_spread)"
            ),
        ));
    }

    Ok((quote, remaining))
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
        // The account-wide snapshot already includes fills from every client. Until the
        // next snapshot, a changed cache may reflect either catch-up or a new execution.
        let current = observed_signed_position_qty(cache, instrument_id);
        let qty = if current == lag.cache_qty {
            lag.venue_qty.abs()
        } else {
            (lag.venue_qty + (current - lag.cache_qty))
                .abs()
                .max(lag.venue_qty.abs())
                .max(current.abs())
        };
        if qty > Decimal::ZERO && px <= Decimal::ZERO {
            return Err(CommandError::new(
                "risk_price_unbounded",
                format!("Missing price for position on {instrument_id}"),
            ));
        }
        total = qty
            .checked_mul(px)
            .and_then(|v| total.checked_add(v))
            .ok_or_else(|| CommandError::new("risk_unavailable", "Position exposure overflow"))?;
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

/// Local order versions at the start of an account read. The execution engine appends
/// an event to the order before notifying the strategy (including reservation release).
/// Exchange timestamps can repeat, arrive out of order, or predate this process.
#[derive(Debug, Default, Clone)]
pub struct AccountOrderCursor(HashMap<ClientOrderId, (VenueOrderId, usize)>);

impl AccountOrderCursor {
    #[must_use]
    pub fn capture(cache: &Cache) -> Self {
        Self(
            cache
                .orders_open(None, None, None, None, None)
                .into_iter()
                .filter_map(|o| Some((o.client_order_id(), (o.venue_order_id()?, o.event_count()))))
                .collect(),
        )
    }
}

#[derive(Debug, Default, Clone)]
struct AccountOrdersSnapshot {
    cursor: AccountOrderCursor,
    orders: Vec<OrderStatusReport>,
}

impl AccountOrdersSnapshot {
    fn use_cached(&self, order: &OrderAny) -> bool {
        self.cursor
            .0
            .get(&order.client_order_id())
            .is_none_or(|&(oid, version)| {
                order.venue_order_id() != Some(oid) || order.event_count() != version
            })
    }

    fn current<'a>(
        &'a self,
        cache: &'a Cache,
        instrument: Option<InstrumentId>,
    ) -> impl Iterator<Item = &'a OrderStatusReport> {
        self.orders.iter().filter(move |row| {
            if instrument.is_some_and(|id| row.instrument_id != id) {
                return false;
            }
            !cache
                .client_order_id(&row.venue_order_id)
                .or(row.client_order_id.as_ref())
                .and_then(|cid| cache.order(cid))
                .is_some_and(|order| {
                    order.instrument_id() == row.instrument_id
                        && order.account_id() == Some(row.account_id)
                        && (order.venue_order_id() == Some(row.venue_order_id)
                            || self
                                .cursor
                                .0
                                .get(&order.client_order_id())
                                .is_some_and(|(oid, _)| *oid == row.venue_order_id))
                        && self.use_cached(&order)
                })
        })
    }

    fn exposure(
        &self,
        cache: &Cache,
        instrument: Option<InstrumentId>,
    ) -> Result<Decimal, CommandError> {
        let mut total = Decimal::ZERO;
        for row in self.current(cache, instrument).filter(|r| !r.reduce_only) {
            let px = row
                .price
                .max(row.trigger_price)
                .map(|p| p.as_decimal())
                .filter(|p| *p > Decimal::ZERO)
                .ok_or_else(|| {
                    CommandError::new("risk_price_unbounded", "Open order has no price")
                })?;
            let remaining = row.quantity.as_decimal() - row.filled_qty.as_decimal();
            total = remaining
                .checked_mul(px)
                .and_then(|v| total.checked_add(v))
                .ok_or_else(|| {
                    CommandError::new("risk_unavailable", "Open order exposure overflow")
                })?;
        }
        Ok(total)
    }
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
    let amend_overlap: Decimal = guard
        .amend_overlaps
        .values()
        .filter(|entry| entry.instrument_id == instrument_id)
        .map(|entry| entry.overlap_notional)
        .fold(Decimal::ZERO, |acc, v| acc + v);
    let twap_reserved = compute_twap_exposure(guard, cache, instrument_id)?;
    let open_orders = guard.account_orders.exposure(cache, Some(instrument_id))?;
    let parent_reserved =
        compute_parent_algo_exposure(guard, cache, active_cids, instrument_id, exclude_parent_id)?;
    regular_reserved
        .checked_add(amend_overlap)
        .and_then(|v| v.checked_add(open_orders))
        .and_then(|v| v.checked_add(twap_reserved))
        .and_then(|v| v.checked_add(parent_reserved))
        .ok_or_else(|| CommandError::new("risk_unavailable", "Reserved market exposure overflow"))
}

/// Computes conservative account-wide reserved exposure across ALL instruments with logical order
/// deduplication (parent unallocated + child once + native TWAP once + amend overlap).
fn compute_total_account_reserved_exposure(
    guard: &RiskGateState,
    cache: &Cache,
    active_cids: &HashSet<ClientOrderId>,
    exclude_parent_id: Option<&str>,
) -> Result<Decimal, CommandError> {
    let open_orders = guard.account_orders.exposure(cache, None)?;
    let regular_reserved: Decimal = guard
        .reservations
        .iter()
        .filter(|(cid, _)| !active_cids.contains(*cid))
        .map(|(_, (_, notional))| *notional)
        .fold(Decimal::ZERO, |acc, v| acc + v);
    let amend_overlap: Decimal = guard
        .amend_overlaps
        .values()
        .map(|entry| entry.overlap_notional)
        .fold(Decimal::ZERO, |acc, v| acc + v);

    let mut twap_instruments: HashSet<InstrumentId> = HashSet::new();
    for u in guard.unknown_twaps.values() {
        twap_instruments.insert(u.instrument_id);
    }
    for t in guard.active_twaps.values() {
        twap_instruments.insert(t.instrument_id);
    }
    for &inst_id in guard.startup_position_lags.keys() {
        twap_instruments.insert(inst_id);
    }
    let mut twap_reserved = Decimal::ZERO;
    for inst_id in twap_instruments {
        let exp = compute_twap_exposure(guard, cache, inst_id)?;
        twap_reserved = twap_reserved.checked_add(exp).ok_or_else(|| {
            CommandError::new("risk_unavailable", "Account TWAP exposure overflow")
        })?;
    }

    let mut parent_reserved = Decimal::ZERO;
    for (pid, parent) in &guard.parent_algos {
        if exclude_parent_id.is_some_and(|excluded| excluded == pid.as_str()) {
            continue;
        }
        let live_quote_px = live_quote_conservative_px(cache, parent.instrument_id);
        let exp = parent_reservation_exposure(parent, active_cids, live_quote_px)?;
        parent_reserved = parent_reserved.checked_add(exp).ok_or_else(|| {
            CommandError::new("risk_unavailable", "Account parent exposure overflow")
        })?;
    }

    regular_reserved
        .checked_add(amend_overlap)
        .and_then(|v| v.checked_add(open_orders))
        .and_then(|v| v.checked_add(twap_reserved))
        .and_then(|v| v.checked_add(parent_reserved))
        .ok_or_else(|| CommandError::new("risk_unavailable", "Reserved account exposure overflow"))
}

/// Computes conservative observed gross exposure across ALL instruments in the account with
/// ZERO cross-symbol netting (`sum(|instrument_position_notional|) + sum(open_non_reduce_orders)`).
fn observed_account_exposure(
    cache: &Cache,
    guard: &RiskGateState,
) -> Result<(Decimal, std::collections::HashSet<ClientOrderId>), CommandError> {
    let mut exposure = Decimal::ZERO;
    let snapshot = &guard.account_orders;
    let mut active_cids: HashSet<_> = snapshot
        .current(cache, None)
        .filter(|r| !r.reduce_only)
        .filter_map(|r| r.client_order_id)
        .collect();

    for pos in cache.positions_open(None, None, None, None, None) {
        if guard.startup_position_lags.contains_key(&pos.instrument_id) {
            continue;
        }
        let qty = pos.quantity.as_decimal().abs();
        if qty <= Decimal::ZERO {
            continue;
        }
        let quote_mid = cache
            .quote(&pos.instrument_id)
            .map(|q| (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO)
            .filter(|p| *p > Decimal::ZERO);
        let ref_px = quote_mid
            .or_else(|| (pos.avg_px_open > Decimal::ZERO).then_some(pos.avg_px_open))
            .ok_or_else(|| {
                CommandError::new(
                    "risk_price_unbounded",
                    format!(
                        "Open position on {} has no positive reference price for account exposure valuation",
                        pos.instrument_id
                    ),
                )
            })?;
        let add = qty
            .checked_mul(ref_px)
            .ok_or_else(|| CommandError::new("risk_unavailable", "Account exposure overflow"))?;
        exposure = exposure
            .checked_add(add)
            .ok_or_else(|| CommandError::new("risk_unavailable", "Account exposure overflow"))?;
    }

    for order in cache.orders_open(None, None, None, None, None) {
        if order.is_reduce_only() || !snapshot.use_cached(&order) {
            continue;
        }
        let remaining = order.leaves_qty().as_decimal();
        let quote_mid = cache
            .quote(&order.instrument_id())
            .map(|q| (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO)
            .filter(|p| *p > Decimal::ZERO);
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
        let add = remaining
            .checked_mul(px)
            .ok_or_else(|| CommandError::new("risk_unavailable", "Account exposure overflow"))?;
        exposure = exposure
            .checked_add(add)
            .ok_or_else(|| CommandError::new("risk_unavailable", "Account exposure overflow"))?;
    }

    Ok((exposure, active_cids))
}

/// Computes observed gross exposure for `instrument_id` directly from Nautilus `Cache`:
/// sum of open position notionals + sum of open non-reduce-only order notionals.
fn observed_market_exposure(
    cache: &Cache,
    instrument_id: InstrumentId,
    guard: &RiskGateState,
) -> (Decimal, std::collections::HashSet<ClientOrderId>) {
    let mut exposure = Decimal::ZERO;
    let snapshot = &guard.account_orders;
    let mut active_cids: HashSet<_> = snapshot
        .current(cache, Some(instrument_id))
        .filter(|r| !r.reduce_only)
        .filter_map(|r| r.client_order_id)
        .collect();

    // 1. Open positions
    let quote_mid = cache
        .quote(&instrument_id)
        .map(|q| (q.bid_price.as_decimal() + q.ask_price.as_decimal()) / Decimal::TWO);
    for pos in cache.positions_open(None, Some(&instrument_id), None, None, None) {
        if guard.startup_position_lags.contains_key(&instrument_id) {
            continue;
        }
        let ref_px = quote_mid.unwrap_or(pos.avg_px_open);
        let qty = pos.quantity.as_decimal().abs();
        exposure += qty * ref_px;
    }

    // 2. Open non-reduce-only orders
    for order in cache.orders_open(None, Some(&instrument_id), None, None, None) {
        if order.is_reduce_only() || !snapshot.use_cached(&order) {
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
    use std::sync::atomic::{AtomicBool, Ordering};

    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        data::QuoteTick,
        enums::{LiquiditySide, OmsType, OrderSide, OrderType, TimeInForce},
        events::OrderFilled,
        identifiers::{AccountId, PositionId, StrategyId, Symbol, TradeId, TraderId, VenueOrderId},
        instruments::{CryptoPerpetual, Instrument, InstrumentAny},
        orders::MarketOrder,
        position::Position,
        types::{Currency, Price, Quantity},
    };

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
        use nautilus_core::UnixNanos;
        use nautilus_model::{
            instruments::{CryptoPerpetual, InstrumentAny},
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
        let open_cid = cache_test_order(&mut cache, inst_id);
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

    fn has_tag(message: &str, tag: &str) -> bool {
        message
            .split(|c: char| c.is_ascii_whitespace() || ",;[](){}|".contains(c))
            .any(|token| token == tag)
    }

    fn make_quote(inst_id: InstrumentId, bid: &str, ask: &str, ts_ns: u64) -> QuoteTick {
        QuoteTick::new(
            inst_id,
            Price::from(bid),
            Price::from(ask),
            Quantity::from("10.0"),
            Quantity::from("10.0"),
            UnixNanos::from(ts_ns),
            UnixNanos::from(ts_ns),
        )
    }

    fn make_perp_instrument(symbol: &str) -> InstrumentAny {
        let inst_id = InstrumentId::from(format!("{symbol}.HYPERLIQUID").as_str());
        InstrumentAny::CryptoPerpetual(
            CryptoPerpetual::build_checked(
                inst_id,
                Symbol::from(symbol),
                Currency::BTC(),
                Currency::USDC(),
                Currency::USDC(),
                false,
                1,
                3,
                Price::from("0.1"),
                Quantity::from("0.001"),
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
                UnixNanos::from(1),
                UnixNanos::from(1),
            )
            .unwrap(),
        )
    }

    fn add_open_long_position(cache: &mut Cache, inst: &InstrumentAny, qty: &str, px: &str) {
        let fill = OrderFilled::new(
            TraderId::from("TRADER-TEST"),
            StrategyId::from("STRAT-TEST"),
            inst.id(),
            ClientOrderId::from(format!("POS-FILL-{}", inst.id()).as_str()),
            VenueOrderId::from(format!("V-POS-{}", inst.id()).as_str()),
            AccountId::from("HYPERLIQUID-001"),
            TradeId::from(format!("T-POS-{}", inst.id()).as_str()),
            OrderSide::Buy,
            OrderType::Market,
            Quantity::from(qty),
            Price::from(px),
            Currency::USDC(),
            LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(100),
            UnixNanos::from(100),
            false,
            Some(PositionId::from(format!("POS-{}", inst.id()).as_str())),
            None,
            None,
        );
        let pos = Position::new(inst, fill);
        cache.add_position(&pos, OmsType::Netting).unwrap();
    }

    fn add_open_short_position(cache: &mut Cache, inst: &InstrumentAny, qty: &str, px: &str) {
        let fill = OrderFilled::new(
            TraderId::from("TRADER-TEST"),
            StrategyId::from("STRAT-TEST"),
            inst.id(),
            ClientOrderId::from(format!("POS-FILL-S-{}", inst.id()).as_str()),
            VenueOrderId::from(format!("V-POS-S-{}", inst.id()).as_str()),
            AccountId::from("HYPERLIQUID-001"),
            TradeId::from(format!("T-POS-S-{}", inst.id()).as_str()),
            OrderSide::Sell,
            OrderType::Market,
            Quantity::from(qty),
            Price::from(px),
            Currency::USDC(),
            LiquiditySide::Taker,
            UUID4::new(),
            UnixNanos::from(100),
            UnixNanos::from(100),
            false,
            Some(PositionId::from(format!("POS-S-{}", inst.id()).as_str())),
            None,
            None,
        );
        let pos = Position::new(inst, fill);
        cache.add_position(&pos, OmsType::Netting).unwrap();
    }

    fn cache_test_order(cache: &mut Cache, inst_id: InstrumentId) -> ClientOrderId {
        use nautilus_core::UnixNanos;
        use nautilus_model::{
            enums::TimeInForce,
            events::OrderAccepted,
            identifiers::{AccountId, StrategyId, TraderId},
            orders::LimitOrder,
            types::{Price, Quantity},
        };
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

        open_cid
    }

    #[test]
    fn venue_net_replaces_strategy_position_on_reduction_reversal_and_close() {
        let instrument = make_perp_instrument("BTC-USD-PERP");
        let id = instrument.id();
        let mut cache = Cache::default();
        add_open_long_position(&mut cache, &instrument, "2.0000", "100.00");
        for net in [1_i32, -1, 0] {
            for market in [false, true] {
                let gate = RiskAdmissionGate::in_memory_with_settings(AccountRiskSettings {
                    max_market_exposure: market.then_some(Decimal::from(200)),
                    max_account_exposure: (!market).then_some(Decimal::from(200)),
                    ..Default::default()
                });
                let sync = |before| AccountPositionSync {
                    cache_before: HashMap::from([(id, before)]),
                    differences: vec![StartupPositionLagInput {
                        instrument_id: id,
                        venue_qty: Decimal::from(net),
                        fallback_ref_px: Decimal::from(100),
                    }],
                    ..Default::default()
                };
                assert!(!gate.apply_account_snapshot(
                    &cache,
                    AccountOrderCursor::capture(&cache),
                    vec![],
                    Some(sync(Decimal::ONE))
                ));
                assert!(gate.apply_account_snapshot(
                    &cache,
                    AccountOrderCursor::capture(&cache),
                    vec![],
                    Some(sync(Decimal::TWO))
                ));
                let proposed = |cid: &str, n: i32| ProposedRiskOrder {
                    client_order_id: ClientOrderId::from(cid),
                    instrument_id: id,
                    reduce_only: false,
                    notional: Some(Decimal::from(n)),
                };
                gate.admit(&cache, &[proposed("FIRST", 200 - net.abs() * 100)])
                    .unwrap();
                assert!(gate.admit(&cache, &[proposed("SECOND", 1)]).is_err());
            }
        }
    }

    fn account_order(
        id: InstrumentId,
        oid: &str,
        price: &str,
        qty: &str,
        filled: &str,
    ) -> OrderStatusReport {
        OrderStatusReport::new(
            AccountId::from("HYPERLIQUID-001"),
            id,
            None,
            VenueOrderId::from(oid),
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            nautilus_model::enums::OrderStatus::PartiallyFilled,
            Quantity::from(qty),
            Quantity::from(filled),
            UnixNanos::from(20),
            UnixNanos::from(21),
            UnixNanos::from(22),
            None,
        )
        .with_price(Price::from(price))
    }

    #[test]
    fn accepted_during_or_after_snapshot_is_counted_once_even_with_old_exchange_time() {
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        for market in [true, false] {
            for during in [true, false] {
                let mut cache = Cache::default();
                let gate = RiskAdmissionGate::in_memory_with_settings(AccountRiskSettings {
                    max_market_exposure: market.then_some(Decimal::from(1001)),
                    max_account_exposure: (!market).then_some(Decimal::from(1001)),
                    ..Default::default()
                });
                let before = AccountOrderCursor::capture(&cache);
                if !during {
                    assert!(gate.apply_account_snapshot(&cache, before.clone(), vec![], None));
                }
                let cid = cache_test_order(&mut cache, id);
                if during {
                    let row = account_order(id, "V-RESTORE", "50000", "0.0200", "0.0100")
                        .with_client_order_id(cid);
                    assert!(gate.apply_account_snapshot(&cache, before, vec![row], None));
                }
                gate.release(&cid);
                let rows =
                    gate.open_order_reports(&cache, AccountId::from("HYPERLIQUID-001"), None);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].filled_qty.as_decimal(), Decimal::ZERO);
                let order = |cid: &str| ProposedRiskOrder {
                    client_order_id: ClientOrderId::from(cid),
                    instrument_id: id,
                    reduce_only: false,
                    notional: Some(Decimal::ONE),
                };
                gate.admit(&cache, &[order("ONE")]).unwrap();
                assert_eq!(
                    gate.admit(&cache, &[order("TWO")]).unwrap_err().code,
                    if market {
                        "risk_market_limit"
                    } else {
                        "risk_account_limit"
                    }
                );
            }
        }
    }

    #[test]
    fn snapshot_replaces_cached_copy_in_both_limits_and_clears_on_cancel() {
        let mut cache = Cache::default();
        let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let cid = cache_test_order(&mut cache, id);
        let gate = RiskAdmissionGate::in_memory_with_settings(AccountRiskSettings {
            max_market_exposure: Some(Decimal::from(1100)),
            max_account_exposure: Some(Decimal::from(1100)),
            ..Default::default()
        });
        let account = AccountId::from("HYPERLIQUID-001");
        let row =
            account_order(id, "V-RESTORE", "50000", "0.0200", "0.0100").with_client_order_id(cid);
        assert!(gate.apply_account_snapshot(
            &cache,
            AccountOrderCursor::capture(&cache),
            vec![row],
            None
        ));
        let reports = gate.open_order_reports(&cache, account, None);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].filled_qty, Quantity::from("0.0100"));
        assert_eq!(reports[0].client_order_id, Some(cid));
        let proposed = |cid: &str, notional: u32| ProposedRiskOrder {
            client_order_id: ClientOrderId::from(cid),
            instrument_id: id,
            reduce_only: false,
            notional: Some(Decimal::from(notional)),
        };
        gate.admit(&cache, &[proposed("FIRST", 600)]).unwrap();
        assert!(gate.admit(&cache, &[proposed("SECOND", 1)]).is_err());
        assert!(gate.apply_account_snapshot(
            &cache,
            AccountOrderCursor::capture(&cache),
            vec![],
            None
        ));
        assert!(gate.open_order_reports(&cache, account, None).is_empty());
        gate.admit(&cache, &[proposed("NEW", 500)]).unwrap();
        // A stream acceptance newer than the snapshot is still visible.
        assert!(gate.apply_account_snapshot(&cache, AccountOrderCursor::default(), vec![], None));
        assert_eq!(gate.open_order_reports(&cache, account, None).len(), 1);
    }

    #[test]
    fn account_orders_reserve_only_non_reducing_remaining_exposure() {
        let cache = Cache::default();
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let eth = InstrumentId::from("ETH-USD-PERP.HYPERLIQUID");
        let row = account_order(btc, "992", "80", "2", "1");
        let proposed = |instrument_id| ProposedRiskOrder {
            instrument_id,
            client_order_id: ClientOrderId::from("NEW-ORDER"),
            reduce_only: false,
            notional: Some(Decimal::from(30)),
        };
        for market in [true, false] {
            let gate = RiskAdmissionGate::in_memory_with_settings(AccountRiskSettings {
                max_market_exposure: market.then_some(Decimal::from(100)),
                max_account_exposure: (!market).then_some(Decimal::from(100)),
                ..Default::default()
            });
            gate.set_orphan_reconcile_required(true);
            assert!(gate.apply_account_snapshot(
                &cache,
                AccountOrderCursor::capture(&cache),
                vec![row.clone()],
                None
            ));
            assert!(!gate.account_reconcile_blocking());
            let order = proposed(if market { btc } else { eth });
            let err = gate
                .admit(&cache, std::slice::from_ref(&order))
                .unwrap_err();
            assert_eq!(
                err.code,
                if market {
                    "risk_market_limit"
                } else {
                    "risk_account_limit"
                }
            );
            assert!(gate.apply_account_snapshot(
                &cache,
                AccountOrderCursor::capture(&cache),
                vec![row.clone().with_reduce_only(true)],
                None
            ));
            gate.admit(&cache, &[order]).unwrap();
            assert!(gate.apply_account_snapshot(
                &cache,
                AccountOrderCursor::capture(&cache),
                vec![],
                None
            ));
            assert!(
                gate.open_order_reports(&cache, row.account_id, None)
                    .is_empty()
            );
        }
    }

    #[test]
    fn pillar2_orphan_open_order_latch_independent_of_limits_and_preserves_paused_on_resume() {
        #[derive(Debug)]
        struct InMemStore {
            saved: Mutex<AccountRiskSettings>,
        }
        impl RiskStateStore for InMemStore {
            fn load_risk_settings(&self) -> anyhow::Result<AccountRiskSettings> {
                Ok(self.saved.lock().unwrap().clone())
            }
            fn save_risk_settings(&self, settings: &AccountRiskSettings) -> anyhow::Result<()> {
                *self.saved.lock().unwrap() = settings.clone();
                Ok(())
            }
            fn owner_epoch(&self) -> u64 {
                1
            }
            fn restored_requires_reconcile(&self) -> bool {
                false
            }
            fn load_latest_nuke_startup_status(
                &self,
            ) -> anyhow::Result<Option<crate::risk_store::NukeStartupStatus>> {
                Ok(None)
            }
            fn set_risk_paused(&self, paused: bool) -> anyhow::Result<AccountRiskSettings> {
                let mut guard = self.saved.lock().unwrap();
                guard.paused = paused;
                Ok(guard.clone())
            }
            fn clear_risk_limits(&self) -> anyhow::Result<AccountRiskSettings> {
                let mut guard = self.saved.lock().unwrap();
                guard.max_order_notional = None;
                guard.max_market_exposure = None;
                guard.max_account_exposure = None;
                Ok(guard.clone())
            }
            fn configure_risk_limits(
                &self,
                update: RiskLimitUpdate,
            ) -> anyhow::Result<AccountRiskSettings> {
                let mut guard = self.saved.lock().unwrap();
                if let Some(v) = update.max_order_notional {
                    guard.max_order_notional = Some(v);
                }
                if let Some(v) = update.max_market_exposure {
                    guard.max_market_exposure = Some(v);
                }
                if let Some(v) = update.max_account_exposure {
                    guard.max_account_exposure = Some(v);
                }
                Ok(guard.clone())
            }
            fn clear_restored_reconcile_flag(&self) -> anyhow::Result<()> {
                Ok(())
            }
        }

        let store = Arc::new(InMemStore {
            saved: Mutex::new(AccountRiskSettings::default()),
        });
        // Fresh DB, max_market_exposure = None, max_account_exposure = None.
        let gate = RiskAdmissionGate::with_store(store.clone()).unwrap();
        let cache = Cache::default();
        let inst_id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");

        // Authoritative reconciliation discovers 2 external orphan open orders.
        gate.apply_authoritative_orphan_open_orders(2);
        assert!(gate.orphan_reconcile_required());
        assert_eq!(gate.orphan_open_order_count(), 2);
        assert!(!gate.settings().paused);

        // 1. Opening order rejected with reconciliation_required + reason=orphan_open_orders,
        //    and paused stays false!
        let open_err = gate
            .admit(
                &cache,
                &[ProposedRiskOrder {
                    client_order_id: ClientOrderId::from("OPEN-UNDER-ORPHAN"),
                    instrument_id: inst_id,
                    reduce_only: false,
                    notional: Some(Decimal::from(100)),
                }],
            )
            .unwrap_err();
        assert_eq!(open_err.code, "reconciliation_required");
        assert!(
            has_tag(&open_err.message, "reason=orphan_open_orders"),
            "{}",
            open_err.message
        );
        assert!(!gate.settings().paused);
        assert!(!store.saved.lock().unwrap().paused);

        // 2. reduce_only remains permitted even while orphan latch is active.
        gate.admit(
            &cache,
            &[ProposedRiskOrder {
                client_order_id: ClientOrderId::from("REDUCE-UNDER-ORPHAN"),
                instrument_id: inst_id,
                reduce_only: true,
                notional: Some(Decimal::from(100)),
            }],
        )
        .expect("reduce_only must remain allowed while orphan latch is active");

        // 3. Real halt sets paused=true in memory AND store; rejected resume keeps paused=true!
        gate.set_paused(true, None).unwrap();
        assert!(gate.settings().paused);
        assert!(store.saved.lock().unwrap().paused);

        let resume_err = gate.set_paused(false, None).unwrap_err();
        assert_eq!(resume_err.code, "reconciliation_required");
        assert!(
            has_tag(&resume_err.message, "reason=orphan_open_orders"),
            "{}",
            resume_err.message
        );
        assert!(
            gate.settings().paused,
            "rejected resume must preserve paused=true in memory"
        );
        assert!(
            store.saved.lock().unwrap().paused,
            "rejected resume must preserve paused=true in durable store"
        );

        // 4. Reducing count from 2 -> 1 does NOT clear latch; only authoritative 0 clears it.
        gate.apply_authoritative_orphan_open_orders(1);
        assert!(gate.orphan_reconcile_required());
        assert_eq!(gate.orphan_open_order_count(), 1);
        assert!(gate.set_paused(false, None).is_err());

        gate.apply_authoritative_orphan_open_orders(0);
        assert!(!gate.orphan_reconcile_required());
        assert_eq!(gate.orphan_open_order_count(), 0);
        gate.set_paused(false, None).unwrap();
        assert!(!gate.settings().paused);
        assert!(!store.saved.lock().unwrap().paused);
    }

    #[test]
    fn pillar3_price_protection_defaults_overrides_preconditions_and_reduce_only_exemption() {
        let gate = RiskAdmissionGate::in_memory(None, None);
        let btc = make_perp_instrument("BTC-USD-PERP");
        let inst_id = btc.id();
        let mut cache = Cache::default();
        cache.add_instrument(btc.clone()).unwrap();

        let now_ns = 10_000_000_000u64;
        // Normal book: bid=50000, ask=50010 (spread = 10/50000 = 2 bps <= 200 bps).
        let fresh_book = OrderBookFreshness {
            quote: Some(make_quote(
                inst_id,
                "50000.0",
                "50010.0",
                now_ns - 1_000_000,
            )),
            now_ns,
            feed_connected: true,
            sequence_recovered: true,
        };

        // Defaults: 500 bps adverse (5%), 200 bps spread (2%).
        assert_eq!(gate.settings().effective_max_adverse_price_bps(), 500);
        assert_eq!(gate.settings().effective_max_spread_bps(), 200);

        // 1. Adverse buy boundary: 50010 * 1.05 = 52510.5.
        let buy_ok = OpeningPriceCheck {
            instrument_id: inst_id,
            side: OrderSide::Buy,
            quantity: Decimal::new(1, 1),
            worst_exec_price: Decimal::from_str_exact("52510.5").unwrap(),
            reduce_only: false,
        };
        gate.check_opening_price_protection(&cache, &buy_ok, &fresh_book, None)
            .expect("buy at exact 500 bps boundary must pass");

        let buy_bad = OpeningPriceCheck {
            worst_exec_price: Decimal::from_str_exact("52510.6").unwrap(),
            ..buy_ok
        };
        let err = gate
            .check_opening_price_protection(&cache, &buy_bad, &fresh_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=adverse_price_deviation"),
            "{}",
            err.message
        );

        // 2. Adverse sell boundary: 50000 * 0.95 = 47500.0.
        let sell_ok = OpeningPriceCheck {
            instrument_id: inst_id,
            side: OrderSide::Sell,
            quantity: Decimal::new(1, 1),
            worst_exec_price: Decimal::from_str_exact("47500.0").unwrap(),
            reduce_only: false,
        };
        gate.check_opening_price_protection(&cache, &sell_ok, &fresh_book, None)
            .expect("sell at exact 500 bps boundary must pass");

        let sell_bad = OpeningPriceCheck {
            worst_exec_price: Decimal::from_str_exact("47499.9").unwrap(),
            ..sell_ok
        };
        let err = gate
            .check_opening_price_protection(&cache, &sell_bad, &fresh_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=adverse_price_deviation"),
            "{}",
            err.message
        );

        // 3. Abnormal wide spread (> 200 bps of mid = 2%): bid=50000, ask=51100 -> 1100/50550 > 200 bps.
        let wide_book = OrderBookFreshness {
            quote: Some(make_quote(
                inst_id,
                "50000.0",
                "51100.0",
                now_ns - 1_000_000,
            )),
            now_ns,
            feed_connected: true,
            sequence_recovered: true,
        };
        let buy_at_ask = OpeningPriceCheck {
            worst_exec_price: Decimal::from(51_100),
            ..buy_ok
        };
        let err = gate
            .check_opening_price_protection(&cache, &buy_at_ask, &wide_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=wide_spread"),
            "{}",
            err.message
        );

        // 4. Preconditions fail-closed with ZERO mark_price fallback:
        //    missing quote, inverted book (bid >= ask), stale quote, disconnected feed, unrecovered sequence, unconfigured budget.
        let missing_book = OrderBookFreshness {
            quote: None,
            now_ns,
            feed_connected: true,
            sequence_recovered: true,
        };
        let err = gate
            .check_opening_price_protection(&cache, &buy_ok, &missing_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=missing_quote"),
            "{}",
            err.message
        );

        let inverted_book = OrderBookFreshness {
            quote: Some(make_quote(inst_id, "50010.0", "50010.0", now_ns - 1_000)),
            now_ns,
            feed_connected: true,
            sequence_recovered: true,
        };
        let err = gate
            .check_opening_price_protection(&cache, &buy_ok, &inverted_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=crossed_book"),
            "{}",
            err.message
        );

        let stale_book = OrderBookFreshness {
            quote: Some(make_quote(
                inst_id, "50000.0", "50010.0",
                now_ns, // 15s older than now_ns + 15s > 10s default budget
            )),
            now_ns: now_ns + 15_000_000_000,
            feed_connected: true,
            sequence_recovered: true,
        };
        let err = gate
            .check_opening_price_protection(&cache, &buy_ok, &stale_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=stale_quote"),
            "{}",
            err.message
        );

        let disconnected_book = OrderBookFreshness {
            feed_connected: false,
            ..fresh_book
        };
        let err = gate
            .check_opening_price_protection(&cache, &buy_ok, &disconnected_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=feed_disconnected"),
            "{}",
            err.message
        );

        let unrecovered_book = OrderBookFreshness {
            sequence_recovered: false,
            ..fresh_book
        };
        let err = gate
            .check_opening_price_protection(&cache, &buy_ok, &unrecovered_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=sequence_unrecovered"),
            "{}",
            err.message
        );

        gate.set_price_freshness_budget(None);
        let err = gate
            .check_opening_price_protection(&cache, &buy_ok, &fresh_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=freshness_budget_unconfigured"),
            "{}",
            err.message
        );
        gate.set_price_freshness_budget(Some(DEFAULT_QUOTE_FRESHNESS_BUDGET));

        // 5. Explicit overrides (100 bps adverse / 50 bps spread) & invalid override rejection.
        gate.update_risk_settings(
            |s| {
                s.max_adverse_price_bps = Some(100);
                s.max_spread_bps = Some(50);
            },
            None,
            &[],
        )
        .unwrap();
        let buy_200bps = OpeningPriceCheck {
            worst_exec_price: Decimal::from(51_000),
            ..buy_ok
        };
        let err = gate
            .check_opening_price_protection(&cache, &buy_200bps, &fresh_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=adverse_price_deviation"),
            "{}",
            err.message
        );
        assert!(
            gate.update_risk_settings(|s| s.max_adverse_price_bps = Some(0), None, &[])
                .is_err()
        );
        assert!(
            gate.update_risk_settings(|s| s.max_adverse_price_bps = Some(10_000), None, &[])
                .is_err()
        );
        assert!(
            gate.update_risk_settings(|s| s.max_spread_bps = Some(0), None, &[])
                .is_err()
        );
        assert!(
            gate.update_risk_settings(|s| s.max_spread_bps = Some(10_001), None, &[])
                .is_err()
        );

        // 6. Confirmed non-reversing reduce_only exemption vs non-confirmed/reversing reduce_only!
        //    No position yet -> reduce_only sell is NOT confirmed non-reversing -> wide spread STILL blocks!
        let unconfirmed_reduce = OpeningPriceCheck {
            instrument_id: inst_id,
            side: OrderSide::Sell,
            quantity: Decimal::new(5, 1),
            worst_exec_price: Decimal::from(40_000),
            reduce_only: true,
        };
        assert!(
            gate.check_opening_price_protection(&cache, &unconfirmed_reduce, &wide_book, None)
                .is_err()
        );

        // Add open long 1.0 BTC -> reduce_only sell 0.5 IS confirmed non-reversing -> exempt even on wide/stale book!
        add_open_long_position(&mut cache, &btc, "1.000", "50000.0");
        gate.check_opening_price_protection(&cache, &unconfirmed_reduce, &wide_book, None)
            .expect("confirmed non-reversing reduce_only must be exempt");

        // Reversing reduce_only sell 1.5 (> 1.0 long) is NOT exempt!
        let reversing_reduce = OpeningPriceCheck {
            quantity: Decimal::new(15, 1),
            ..unconfirmed_reduce
        };
        assert!(
            gate.check_opening_price_protection(&cache, &reversing_reduce, &wide_book, None)
                .is_err()
        );

        // 7. Market slippage-cap & trigger order extraction via `extract_opening_price_checks`.
        let market_order = OrderAny::Market(MarketOrder::new(
            TraderId::from("TRADER-TEST"),
            StrategyId::from("STRAT-TEST"),
            inst_id,
            ClientOrderId::from("MKT-SLIP-1"),
            OrderSide::Buy,
            Quantity::from("0.100"),
            TimeInForce::Ioc,
            UUID4::new(),
            UnixNanos::from(now_ns),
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
        let params: nautilus_core::Params =
            serde_json::from_value(serde_json::json!({ PARAMS_ORDER_SLIPPAGE_BPS: 600 })).unwrap();
        let checks =
            extract_opening_price_checks(&[market_order], Some(&params), &btc, fresh_book.quote);
        assert_eq!(checks.len(), 1);
        let err = gate
            .check_opening_price_protection(&cache, &checks[0], &fresh_book, None)
            .unwrap_err();
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=adverse_price_deviation"),
            "{}",
            err.message
        );
    }

    #[test]
    fn pillar4_account_exposure_non_netting_dedup_amend_overlap_and_zero_db_io_under_lock() {
        let btc = make_perp_instrument("BTC-USD-PERP");
        let eth = make_perp_instrument("ETH-USD-PERP");
        let mut cache = Cache::default();
        cache.add_instrument(btc.clone()).unwrap();
        cache.add_instrument(eth.clone()).unwrap();
        cache
            .add_quote(make_quote(btc.id(), "60000.0", "60010.0", 1_000))
            .unwrap();
        cache
            .add_quote(make_quote(eth.id(), "2500.0", "2501.0", 1_000))
            .unwrap();

        // Long 0.1 BTC (+$6,000) and Short 1.0 ETH (-$2,500) -> conservative total = $8,500 (NO netting!).
        add_open_long_position(&mut cache, &btc, "0.100", "60000.0");
        add_open_short_position(&mut cache, &eth, "1.000", "2500.0");

        let gate = RiskAdmissionGate::in_memory(None, Some(Decimal::from(10_000)));
        gate.update_risk_settings(
            |s| s.max_account_exposure = Some(Decimal::from(10_000)),
            None,
            &[],
        )
        .unwrap();

        // 1. Adding $2,000 ETH short -> 8,500 + 2,000 = 10,500 > 10,000 -> rejected by account limit
        //    (even though ETH single-market exposure 2,500 + 2,000 = 4,500 <= 10,000)!
        let eth_cid_fail = ClientOrderId::from("ETH-OVER-ACCT");
        let err = gate
            .admit(
                &cache,
                &[ProposedRiskOrder {
                    client_order_id: eth_cid_fail,
                    instrument_id: eth.id(),
                    reduce_only: false,
                    notional: Some(Decimal::from(2_000)),
                }],
            )
            .unwrap_err();
        assert_eq!(err.code, "risk_account_limit");

        // 2. Adding $1,000 ETH short -> 8,500 + 1,000 = 9,500 <= 10,000 -> admitted!
        let eth_cid_ok = ClientOrderId::from("ETH-WITHIN-ACCT");
        gate.admit(
            &cache,
            &[ProposedRiskOrder {
                client_order_id: eth_cid_ok,
                instrument_id: eth.id(),
                reduce_only: false,
                notional: Some(Decimal::from(1_000)),
            }],
        )
        .expect("9500 total exposure must be admitted under 10000 account cap");

        // 3. Amend overlap ($600 extra = 0.24 ETH @ 2500) -> 9,500 + 600 = 10,100 > 10,000 -> rejected;
        //    $400 extra (0.16 ETH @ 2500) -> 9,900 <= 10,000 -> admitted and cleanly released!
        let amend_cid = ClientOrderId::from("ETH-AMEND-1");
        assert_eq!(
            gate.reserve_amend_overlap(
                &cache,
                amend_cid,
                eth.id(),
                OrderSide::Sell,
                Decimal::from_str_exact("0.24").unwrap(),
                Decimal::from(2_500),
                false,
                None,
            )
            .unwrap_err()
            .code,
            "risk_account_limit"
        );
        gate.reserve_amend_overlap(
            &cache,
            amend_cid,
            eth.id(),
            OrderSide::Sell,
            Decimal::from_str_exact("0.16").unwrap(),
            Decimal::from(2_500),
            false,
            None,
        )
        .expect("9900 total with amend overlap must pass");
        gate.release_amend_overlap(&amend_cid);

        // 4. Release confirmed non-send restores exact capacity -> $1,499 now fits (8,501 + 1,499 = 10,000),
        //    while $1,500 is conservatively rejected (8,501 + 1,500 = 10,001 > 10,000).
        gate.release(&eth_cid_ok);
        assert_eq!(
            gate.reserve_parent_algo(
                "ALGO-ACCT-OVER",
                btc.id(),
                Decimal::from(1_500),
                &cache,
                Some(Decimal::from(60_000)),
            )
            .unwrap_err()
            .code,
            "risk_account_limit"
        );
        gate.reserve_parent_algo(
            "ALGO-ACCT-1",
            btc.id(),
            Decimal::from(1_499),
            &cache,
            Some(Decimal::from(60_000)),
        )
        .expect("parent algo reserving 1499 under remaining 1499 account capacity must pass");

        // 5. Allocating a child ($500) from the parent moves budget from unallocated -> child
        //    with ZERO double counting (total stays 10,000, NOT 10,500!).
        let child_cid = ClientOrderId::from("VELO-ALGO-ACCT-CHILD-1");
        gate.allocate_child_from_parent("ALGO-ACCT-1", child_cid, Decimal::from(500), &cache)
            .expect("child allocation from already-reserved parent must not double-count");
        gate.release_parent_algo("ALGO-ACCT-1");

        // 6. Config update pauses admission, persists FIRST, and performs ZERO DB I/O while holding self.state!
        #[derive(Debug)]
        struct LockSpyStore {
            gate_slot: Mutex<Option<Arc<RiskAdmissionGate>>>,
            saved: Mutex<AccountRiskSettings>,
            saw_state_lock_free: AtomicBool,
            saw_admission_paused: AtomicBool,
        }
        impl RiskStateStore for LockSpyStore {
            fn load_risk_settings(&self) -> anyhow::Result<AccountRiskSettings> {
                Ok(self.saved.lock().unwrap().clone())
            }
            fn save_risk_settings(&self, settings: &AccountRiskSettings) -> anyhow::Result<()> {
                if let Some(g) = self.gate_slot.lock().unwrap().as_ref() {
                    // Prove self.state lock is NOT held during SQLite persistence!
                    if g.state.try_lock().is_ok() {
                        self.saw_state_lock_free.store(true, Ordering::SeqCst);
                    }
                    // Prove new risk admission is paused during config update!
                    let probe = g.admit(
                        &Cache::default(),
                        &[ProposedRiskOrder {
                            client_order_id: ClientOrderId::from("PROBE-DURING-UPDATE"),
                            instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                            reduce_only: false,
                            notional: Some(Decimal::from(10)),
                        }],
                    );
                    if probe
                        .as_ref()
                        .is_err_and(|e| e.code == "risk_config_updating")
                    {
                        self.saw_admission_paused.store(true, Ordering::SeqCst);
                    }
                }
                *self.saved.lock().unwrap() = settings.clone();
                Ok(())
            }
            fn owner_epoch(&self) -> u64 {
                1
            }
            fn restored_requires_reconcile(&self) -> bool {
                false
            }
            fn load_latest_nuke_startup_status(
                &self,
            ) -> anyhow::Result<Option<crate::risk_store::NukeStartupStatus>> {
                Ok(None)
            }
            fn set_risk_paused(&self, paused: bool) -> anyhow::Result<AccountRiskSettings> {
                let mut g = self.saved.lock().unwrap();
                g.paused = paused;
                Ok(g.clone())
            }
            fn clear_risk_limits(&self) -> anyhow::Result<AccountRiskSettings> {
                Ok(self.saved.lock().unwrap().clone())
            }
            fn configure_risk_limits(
                &self,
                _update: RiskLimitUpdate,
            ) -> anyhow::Result<AccountRiskSettings> {
                Ok(self.saved.lock().unwrap().clone())
            }
            fn clear_restored_reconcile_flag(&self) -> anyhow::Result<()> {
                Ok(())
            }
        }

        let spy = Arc::new(LockSpyStore {
            gate_slot: Mutex::new(None),
            saved: Mutex::new(AccountRiskSettings::default()),
            saw_state_lock_free: AtomicBool::new(false),
            saw_admission_paused: AtomicBool::new(false),
        });
        let spy_gate = Arc::new(RiskAdmissionGate::with_store(spy.clone()).unwrap());
        *spy.gate_slot.lock().unwrap() = Some(Arc::clone(&spy_gate));

        let v0 = spy_gate.config_snapshot().version;
        spy_gate
            .update_risk_settings(
                |s| s.max_account_exposure = Some(Decimal::from(25_000)),
                None,
                &[],
            )
            .unwrap();
        assert!(
            spy.saw_state_lock_free.load(Ordering::SeqCst),
            "save_risk_settings MUST execute with zero DB I/O under risk admission lock"
        );
        assert!(
            spy.saw_admission_paused.load(Ordering::SeqCst),
            "new risk admission MUST be paused while updating risk settings"
        );
        assert_eq!(spy_gate.config_snapshot().version, v0 + 1);
        assert_eq!(
            spy_gate.settings().max_account_exposure,
            Some(Decimal::from(25_000))
        );
    }

    #[test]
    fn p1_resume_rejected_before_unpausing_when_orphan_reconcile_incomplete_with_zero_count() {
        let gate = RiskAdmissionGate::in_memory(None, None);
        gate.set_paused(true, None).unwrap();
        gate.set_orphan_reconcile_required(true);
        assert_eq!(gate.orphan_open_order_count(), 0);
        assert!(gate.orphan_reconcile_required());

        let err = gate
            .set_paused(false, None)
            .expect_err("incomplete open-order reconciliation with count 0 must reject resume");
        assert_eq!(err.code, "reconciliation_required");
        assert!(gate.settings().paused, "paused must remain true");

        // Once authoritative sweep confirms zero orphans, resume succeeds.
        gate.apply_authoritative_orphan_open_orders(0);
        assert!(!gate.orphan_reconcile_required());
        gate.set_paused(false, None).unwrap();
        assert!(!gate.settings().paused);
    }

    #[test]
    fn p1_quote_freshness_uses_venue_ts_event_not_ts_init() {
        let gate = RiskAdmissionGate::in_memory(None, None);
        let btc = make_perp_instrument("BTC-USD-PERP");
        let mut cache = Cache::default();
        cache.add_instrument(btc.clone()).unwrap();

        let now_ns = 120_000_000_000u64;
        // 60s-old venue event time with brand-new local receipt time (`ts_init == now_ns`).
        let mut old_venue_quote = make_quote(btc.id(), "50000.0", "50010.0", 60_000_000_000);
        old_venue_quote.ts_init = UnixNanos::from(now_ns);
        let order = OpeningPriceCheck {
            instrument_id: btc.id(),
            side: OrderSide::Buy,
            quantity: Decimal::new(1, 1),
            worst_exec_price: Decimal::from(50_010),
            reduce_only: false,
        };
        let err = gate
            .check_opening_price_protection(
                &cache,
                &order,
                &OrderBookFreshness::healthy(Some(old_venue_quote), now_ns),
                None,
            )
            .expect_err("60s-old venue ts_event must be rejected under 10s freshness budget");
        assert_eq!(err.code, "risk_price_guard");
        assert!(
            has_tag(&err.message, "reason=stale_quote"),
            "{}",
            err.message
        );

        // Zero venue event time with fresh local receipt time must also fail closed.
        let mut missing_event_ts = make_quote(btc.id(), "50000.0", "50010.0", 0);
        missing_event_ts.ts_init = UnixNanos::from(now_ns);
        let err0 = gate
            .check_opening_price_protection(
                &cache,
                &order,
                &OrderBookFreshness::healthy(Some(missing_event_ts), now_ns),
                None,
            )
            .expect_err("zero venue ts_event must fail closed");
        assert_eq!(err0.code, "risk_price_guard");
        assert!(
            has_tag(&err0.message, "reason=stale_quote"),
            "{}",
            err0.message
        );

        // Fresh venue event time within 10s budget succeeds.
        let fresh_quote = make_quote(btc.id(), "50000.0", "50010.0", now_ns - 2_000_000_000);
        gate.check_opening_price_protection(
            &cache,
            &order,
            &OrderBookFreshness::healthy(Some(fresh_quote), now_ns),
            None,
        )
        .expect("fresh venue ts_event within budget must pass");
    }

    #[test]
    fn opening_quote_skew_is_bounded_at_receipt_and_never_extends_freshness() {
        let gate = RiskAdmissionGate::in_memory(None, None);
        let btc = make_perp_instrument("BTC-USD-PERP");
        let mut cache = Cache::default();
        cache.add_instrument(btc.clone()).unwrap();
        let order = OpeningPriceCheck {
            instrument_id: btc.id(),
            side: OrderSide::Buy,
            quantity: Decimal::new(1, 1),
            worst_exec_price: Decimal::from(50_010),
            reduce_only: false,
        };
        let t = 120_000_000_000u64;
        let check = |event, now| {
            let mut quote = make_quote(btc.id(), "50000.0", "50010.0", event);
            quote.ts_init = t.into();
            gate.check_opening_price_protection(
                &cache,
                &order,
                &OrderBookFreshness::healthy(Some(quote), now),
                None,
            )
        };
        for (event, now, reason) in [
            (t + 60_000_000_000, t, "future_quote"),
            (t + 60_000_000_000, t + 30_000_000_000, "future_quote"),
            (t + 100_000_000, t + 10_000_000_000, "stale_quote"),
            (t - 60_000_000_000, t, "stale_quote"),
        ] {
            let err = check(event, now).unwrap_err();
            assert_eq!(err.code, "risk_price_guard");
            assert!(has_tag(&err.message, &format!("reason={reason}")), "{err}");
        }
        check(t + 100_000_000, t).unwrap();
        check(t + 100_000_000, t + 9_999_999_999).unwrap();
    }

    #[test]
    fn p1_concurrent_and_timed_out_amend_never_shrinks_reservation_or_corrupts_waiters() {
        let btc = make_perp_instrument("BTC-USD-PERP");
        let eth = make_perp_instrument("ETH-USD-PERP");
        let mut cache = Cache::default();
        cache.add_instrument(btc.clone()).unwrap();
        cache.add_instrument(eth.clone()).unwrap();
        add_open_long_position(&mut cache, &btc, "0.100", "50000.0"); // 5,000 existing exposure

        let gate = RiskAdmissionGate::in_memory_with_settings(AccountRiskSettings {
            max_account_exposure: Some(Decimal::from(10_000)),
            ..AccountRiskSettings::default()
        });
        let cid = ClientOrderId::from("AMEND-CID-1");
        let price = Decimal::from(2_000);
        let other_order = ProposedRiskOrder {
            client_order_id: ClientOrderId::from("OTHER-4000"),
            instrument_id: btc.id(),
            reduce_only: false,
            notional: Some(Decimal::from(4_000)),
        };

        // 1. Amend #1 reserves 4,000 (total 9,000 <= 10,000) -> blocks another 4,000 order.
        let tok1 = gate
            .reserve_amend_overlap_with_token(
                &cache,
                cid,
                eth.id(),
                OrderSide::Buy,
                Decimal::TWO,
                price,
                false,
                None,
            )
            .expect("amend #1 must reserve 4000");
        assert_eq!(
            gate.admit(&cache, std::slice::from_ref(&other_order))
                .unwrap_err()
                .code,
            "risk_account_limit"
        );

        // 2. Concurrent smaller amend #2 (1,000) on same CID is rejected with `amend_in_flight`
        //    and MUST NOT shrink or overwrite amend #1's 4,000 reservation!
        let err2 = gate
            .reserve_amend_overlap_with_token(
                &cache,
                cid,
                eth.id(),
                OrderSide::Buy,
                Decimal::new(5, 1),
                price,
                false,
                None,
            )
            .expect_err("second overlapping amend on same CID must be rejected");
        assert_eq!(err2.code, "amend_in_flight");
        assert_eq!(
            gate.admit(&cache, std::slice::from_ref(&other_order))
                .unwrap_err()
                .code,
            "risk_account_limit",
            "4000 reservation from amend #1 must remain intact"
        );

        // 3. Simulated amend #1 timeout (no release called): reservation stays held and blocks
        //    further overlapping amends until late venue settlement arrives.
        assert_eq!(
            gate.reserve_amend_overlap(
                &cache,
                cid,
                eth.id(),
                OrderSide::Buy,
                Decimal::ONE,
                price,
                false,
                None,
            )
            .unwrap_err()
            .code,
            "amend_in_flight"
        );

        // Late settlement releases amend #1 cleanly.
        gate.release_amend_overlap(&cid);

        // 4. Subsequent amend #3 acquires a new token (`tok3 > tok1`); a stale out-of-order
        //    release carrying `tok1` MUST NOT release amend #3's reservation!
        let tok3 = gate
            .reserve_amend_overlap_with_token(
                &cache,
                cid,
                eth.id(),
                OrderSide::Buy,
                Decimal::TWO,
                price,
                false,
                None,
            )
            .expect("amend #3 after settlement must succeed");
        assert!(tok3 > tok1);
        gate.release_amend_overlap_token(&cid, tok1);
        assert_eq!(
            gate.admit(&cache, std::slice::from_ref(&other_order))
                .unwrap_err()
                .code,
            "risk_account_limit",
            "stale token release must NOT free newer amend #3's reservation"
        );
        gate.release_amend_overlap_token(&cid, tok3);
        gate.admit(&cache, &[other_order])
            .expect("capacity must be restored after tok3 settles");

        // 5. ManualDeskWaiters rejects overlapping modify waiters on the same CID.
        let waiters = crate::manual_desk::ManualDeskWaiters::new();
        let _rx1 = waiters
            .try_register_modify(cid)
            .expect("first modify waiter must register");
        assert!(
            waiters.try_register_modify(cid).is_err(),
            "second overlapping modify waiter on same CID must be rejected"
        );
        waiters.resolve_modify(&cid, crate::manual_desk::ManualActionAck::Confirmed);
        let _rx2 = waiters
            .try_register_modify(cid)
            .expect("modify waiter after settlement must succeed");
    }

    #[test]
    fn bound_manual_and_strategy_amends_ignore_aba_and_missing_oid_reconciliation() {
        use crate::{
            bridge::{BridgeLiveWaiters, BridgeSubscriptions, VeloStrategyBridge},
            manual_desk::{
                MANUAL_DESK_STRATEGY_ID, ManualActionAck, ManualDeskWaiters, VeloManualDesk,
            },
        };
        use nautilus_model::{
            events::{OrderAccepted, OrderEventAny, OrderPendingUpdate},
            orders::{LimitOrder, OrderAny},
        };
        use nautilus_trading::strategy::Strategy;
        use tokio::sync::{mpsc, oneshot};

        fn exercise(
            mut desk: impl Strategy,
            mut rx: oneshot::Receiver<ManualActionAck>,
            gate: &RiskAdmissionGate,
            strategy: StrategyId,
            pre_oid: Option<VenueOrderId>,
            reserve: bool,
        ) {
            let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
            let cid = ClientOrderId::from("BOUND-AMEND");
            let mut cache = Cache::default();
            cache
                .add_instrument(make_perp_instrument("BTC-USD-PERP"))
                .unwrap();
            let trader = TraderId::from("TRADER-001");
            let account = AccountId::from("HYPERLIQUID-001");
            let oid_a = VenueOrderId::from("10");
            let qty = Quantity::from("0.080");
            let price = Price::from("50000.0");
            let update = |oid, qty, price, reconciliation| {
                OrderUpdated::new(
                    trader,
                    strategy,
                    inst,
                    cid,
                    qty,
                    UUID4::new(),
                    3.into(),
                    3.into(),
                    reconciliation,
                    Some(oid),
                    Some(account),
                    Some(price),
                    None,
                    None,
                    false,
                )
            };
            if let Some(oid_b) = pre_oid {
                // The cached order actually moved from A (10) to B (11) on the same CID.
                let mut order = OrderAny::Limit(LimitOrder::new(
                    trader,
                    strategy,
                    inst,
                    cid,
                    OrderSide::Buy,
                    qty,
                    price,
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
                    1.into(),
                ));
                order
                    .apply(OrderEventAny::Accepted(OrderAccepted::new(
                        trader,
                        strategy,
                        inst,
                        cid,
                        oid_a,
                        account,
                        UUID4::new(),
                        2.into(),
                        2.into(),
                        false,
                    )))
                    .unwrap();
                order
                    .apply(OrderEventAny::Updated(update(
                        oid_b,
                        Quantity::from("0.010"),
                        Price::from("49000.0"),
                        false,
                    )))
                    .unwrap();
                assert_eq!(order.venue_order_id(), pre_oid);
                cache.add_order(order, None, None, false).unwrap();
            }
            if reserve {
                gate.reserve_amend_overlap_with_token(
                    &cache,
                    cid,
                    inst,
                    OrderSide::Buy,
                    qty.as_decimal(),
                    price.as_decimal(),
                    false,
                    None,
                )
                .unwrap();
            }
            let command = UUID4::new();
            let mut pending = OrderPendingUpdate::new(
                trader,
                strategy,
                inst,
                cid,
                Some(account),
                UUID4::new(),
                4.into(),
                4.into(),
                false,
                pre_oid,
            );
            pending.causation_id = Some(command);
            desk.on_order_pending_update(pending);
            desk.on_order_updated(update(oid_a, qty, price, true));
            assert!(matches!(
                rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            let opening = ProposedRiskOrder {
                client_order_id: ClientOrderId::from("EXCESS"),
                instrument_id: inst,
                reduce_only: false,
                notional: Some(Decimal::from(4_000)),
            };
            if reserve {
                assert_eq!(
                    gate.admit(&cache, std::slice::from_ref(&opening))
                        .unwrap_err()
                        .code,
                    "risk_account_limit"
                );
            }
            let mut confirmed = update(VenueOrderId::from("12"), qty, price, false);
            confirmed.causation_id = Some(command);
            desk.on_order_updated(confirmed);
            assert!(matches!(rx.try_recv(), Ok(ManualActionAck::Confirmed)));
            assert_eq!(
                gate.try_release_amend_overlap_for_update(&confirmed),
                AmendEventMatch::NoReservation
            );
            gate.admit(&cache, &[opening]).unwrap();
        }

        let inst = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        let cid = ClientOrderId::from("BOUND-AMEND");
        let new_gate = || {
            RiskAdmissionGate::in_memory_with_settings(AccountRiskSettings {
                max_account_exposure: Some(Decimal::from(6_000)),
                ..AccountRiskSettings::default()
            })
        };
        // Also exercise the no-reservation fallback in both waiters.
        for (pre_oid, reserve) in [
            (Some(VenueOrderId::from("11")), true),
            (None, true),
            (None, false),
        ] {
            let manual = ManualDeskWaiters::new();
            let rx = manual.try_register_modify(cid).unwrap();
            let gate = new_gate();
            exercise(
                VeloManualDesk::new(manual, gate.clone(), None),
                rx,
                &gate,
                StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                pre_oid,
                reserve,
            );

            let strategy = StrategyId::from("VELO-STRAT-TEST-1");
            let live = BridgeLiveWaiters::new();
            let rx = live.try_register_modify(cid).unwrap();
            let gate = new_gate();
            let bridge = VeloStrategyBridge::new_live(
                strategy,
                BridgeSubscriptions {
                    instrument_id: inst,
                    quotes: false,
                    trades: false,
                    book_deltas: false,
                    bar_types: vec![],
                },
                mpsc::channel(1).0,
                mpsc::unbounded_channel().0,
                live,
                gate.clone(),
                None,
                Default::default(),
            );
            exercise(bridge, rx, &gate, strategy, pre_oid, reserve);
        }
    }

    #[test]
    fn r2_p1_unrelated_order_updated_and_stale_reject_do_not_settle_inflight_amend() {
        use nautilus_core::UUID4;
        use nautilus_model::{
            events::{OrderModifyRejected, OrderPendingUpdate, OrderUpdated},
            identifiers::VenueOrderId,
        };
        use nautilus_trading::strategy::Strategy;

        let btc = make_perp_instrument("BTC-USD-PERP");
        let mut cache = Cache::default();
        cache.add_instrument(btc.clone()).unwrap();
        add_open_long_position(&mut cache, &btc, "0.100", "50000.0");

        let gate = RiskAdmissionGate::in_memory_with_settings(AccountRiskSettings {
            max_account_exposure: Some(Decimal::from(10_000)),
            ..AccountRiskSettings::default()
        });
        let cid = ClientOrderId::from("VELO-R2-AMEND");
        gate.reserve_amend_overlap_with_token(
            &cache,
            cid,
            btc.id(),
            OrderSide::Buy,
            Decimal::new(8, 2),
            Decimal::from(50_000),
            false,
            None,
        )
        .unwrap();

        let waiters = crate::manual_desk::ManualDeskWaiters::new();
        let mut rx = waiters.try_register_modify(cid).unwrap();
        let mut desk = crate::manual_desk::VeloManualDesk::new(waiters, gate.clone(), None);

        let active_cmd_id = UUID4::new();
        let mut pending_update = OrderPendingUpdate::new(
            TraderId::from("TRADER-001"),
            StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID),
            btc.id(),
            cid,
            Some(AccountId::from("HYPERLIQUID-001")),
            UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
            false,
            Some(VenueOrderId::from("10")),
        );
        pending_update.causation_id = Some(active_cmd_id);
        desk.on_order_pending_update(pending_update);

        // 1. Stale reconciliation OrderUpdated describing pre-amend order (0.010 @ 50000, oid 10)
        desk.on_order_updated(OrderUpdated::new(
            TraderId::from("TRADER-001"),
            StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID),
            btc.id(),
            cid,
            Quantity::from("0.010"),
            UUID4::new(),
            UnixNanos::from(2),
            UnixNanos::from(2),
            true,
            Some(VenueOrderId::from("10")),
            Some(AccountId::from("HYPERLIQUID-001")),
            Some(Price::from("50000.0")),
            None,
            None,
            false,
        ));
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        // 2. Compensating shrink OrderUpdated carrying a distinct causation_id (even with same
        //    qty/price) MUST NOT settle the active user amend.
        let mut shrink_update = OrderUpdated::new(
            TraderId::from("TRADER-001"),
            StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID),
            btc.id(),
            cid,
            Quantity::from("0.080"),
            UUID4::new(),
            UnixNanos::from(3),
            UnixNanos::from(3),
            false,
            Some(VenueOrderId::from("11")),
            Some(AccountId::from("HYPERLIQUID-001")),
            Some(Price::from("50000.0")),
            None,
            None,
            false,
        );
        shrink_update.causation_id = Some(UUID4::new());
        desk.on_order_updated(shrink_update);
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        // 3. Stale OrderModifyRejected from an earlier modify (different causation_id) MUST NOT
        //    settle the active amend or release its overlap reservation.
        let mut stale_reject = OrderModifyRejected::new(
            TraderId::from("TRADER-001"),
            StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID),
            btc.id(),
            cid,
            ustr::Ustr::from("stale modify rejected"),
            UUID4::new(),
            UnixNanos::from(4),
            UnixNanos::from(4),
            false,
            Some(VenueOrderId::from("10")),
            Some(AccountId::from("HYPERLIQUID-001")),
        );
        stale_reject.causation_id = Some(UUID4::new());
        desk.on_order_modify_rejected(stale_reject);
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        // Overlap reservation MUST still block an over-limit opening order (5000 pos + 4000 amend
        // overlap + 4000 new = 13000 > 10000).
        let over_limit = ProposedRiskOrder {
            client_order_id: ClientOrderId::from("VELO-R2-NEW"),
            instrument_id: btc.id(),
            reduce_only: false,
            notional: Some(Decimal::from(4_000)),
        };
        assert_eq!(
            gate.admit(&cache, std::slice::from_ref(&over_limit))
                .unwrap_err()
                .code,
            "risk_account_limit"
        );

        // 4. Matching OrderUpdated for `active_cmd_id` with target (0.080 @ 50000, oid 12) settles
        //    the waiter and releases the overlap reservation cleanly.
        let mut matching_update = OrderUpdated::new(
            TraderId::from("TRADER-001"),
            StrategyId::from(crate::manual_desk::MANUAL_DESK_STRATEGY_ID),
            btc.id(),
            cid,
            Quantity::from("0.080"),
            UUID4::new(),
            UnixNanos::from(5),
            UnixNanos::from(5),
            false,
            Some(VenueOrderId::from("12")),
            Some(AccountId::from("HYPERLIQUID-001")),
            Some(Price::from("50000.0")),
            None,
            None,
            false,
        );
        matching_update.causation_id = Some(active_cmd_id);
        desk.on_order_updated(matching_update);
        assert!(matches!(
            rx.try_recv(),
            Ok(crate::manual_desk::ManualActionAck::Confirmed)
        ));
        gate.admit(&cache, &[over_limit])
            .expect("capacity must be restored after correlated amend settles");
    }

    #[test]
    fn r2_p1_recheck_native_twap_pre_send_does_not_double_count_limits_or_rate_limit() {
        let btc = make_perp_instrument("BTC-USD-PERP");
        let mut cache = Cache::default();
        cache.add_instrument(btc.clone()).unwrap();
        let gate = RiskAdmissionGate::in_memory_with_settings(AccountRiskSettings {
            max_adverse_price_bps: Some(1),
            max_spread_bps: Some(2),
            max_market_exposure: Some(Decimal::from(600)),
            max_account_exposure: Some(Decimal::from(600)),
            ..AccountRiskSettings::default()
        });
        gate.set_order_submit_rate("1/00:01:00").unwrap();
        let now = 1_700_000_000_000_000_000u64;
        let book = |bid, ask| {
            OrderBookFreshness::healthy(
                Some(make_quote(btc.id(), bid, ask, now - 2_000_000_000)),
                now,
            )
        };
        let fresh = book("49999.0", "50001.0");
        let twap = NativeTwap {
            client_order_id: ClientOrderId::from("TWAP-R2-RECHECK"),
            instrument_id: btc.id(),
            side: OrderSide::Buy,
            quantity: Decimal::new(1, 2),
            reduce_only: false,
        };

        let bad_books = [
            (OrderBookFreshness::healthy(None, now), "missing_quote"),
            (book("0.0", "50001.0"), "missing_book_side"),
            (book("50002.0", "50001.0"), "crossed_book"),
            (book("49990.0", "50010.0"), "wide_spread"),
            (
                OrderBookFreshness {
                    now_ns: now + 9_000_000_000,
                    ..fresh
                },
                "stale_quote",
            ),
            (
                OrderBookFreshness {
                    feed_connected: false,
                    ..fresh
                },
                "feed_disconnected",
            ),
            (
                OrderBookFreshness {
                    sequence_recovered: false,
                    ..fresh
                },
                "sequence_unrecovered",
            ),
        ];
        for (invalid, reason) in bad_books {
            let err = gate.admit_native_twap(&cache, &twap, &invalid).unwrap_err();
            assert!(has_tag(&err.message, &format!("reason={reason}")), "{err}");
        }
        let admitted = gate
            .admit_native_twap(&cache, &twap, &fresh)
            .unwrap()
            .unwrap();
        assert_eq!(admitted.exposure_price, Decimal::from(50_001));
        for (invalid, reason) in bad_books {
            let err = gate
                .recheck_native_twap_pre_send(&cache, &twap, &invalid)
                .unwrap_err();
            assert!(has_tag(&err.message, &format!("reason={reason}")), "{err}");
        }

        // A large move on a tight book changes exposure, never an invented execution cap.
        let moved = OrderBookFreshness {
            now_ns: now + 1_000_000_000,
            ..book("59999.0", "60000.0")
        };
        for _ in 0..2 {
            let valuation = gate
                .recheck_native_twap_pre_send(&cache, &twap, &moved)
                .unwrap()
                .unwrap();
            assert_eq!(valuation.remaining_freshness, Duration::from_secs(7));
            assert_eq!(valuation.exposure_price, Decimal::from(60_000));
        }
        assert_eq!(
            gate.check_submit_rate_limit(1).unwrap_err().code,
            "order_denied"
        );
        let expensive = book("60000.0", "60001.0");
        assert_eq!(
            gate.recheck_native_twap_pre_send(&cache, &twap, &expensive)
                .unwrap_err()
                .code,
            "risk_market_limit"
        );
        assert_eq!(
            gate.state.lock().unwrap().reservations[&twap.client_order_id].1,
            Decimal::from(600)
        );

        let eth = make_perp_instrument("ETH-USD-PERP");
        cache.add_instrument(eth.clone()).unwrap();
        gate.reserve(ClientOrderId::from("OTHER"), eth.id(), Decimal::ONE);
        assert_eq!(
            gate.recheck_native_twap_pre_send(&cache, &twap, &moved)
                .unwrap_err()
                .code,
            "risk_account_limit"
        );
        gate.set_nuke_in_progress(true);
        assert_eq!(
            gate.recheck_native_twap_pre_send(&cache, &twap, &fresh)
                .unwrap_err()
                .code,
            "nuke_in_progress"
        );
        gate.set_nuke_in_progress(false);
        gate.set_paused(true, None).unwrap();
        assert_eq!(
            gate.recheck_native_twap_pre_send(&cache, &twap, &fresh)
                .unwrap_err()
                .code,
            "risk_paused"
        );
        gate.set_paused(false, None).unwrap();
        gate.apply_authoritative_orphan_open_orders(1);
        assert_eq!(
            gate.recheck_native_twap_pre_send(&cache, &twap, &fresh)
                .unwrap_err()
                .code,
            "reconciliation_required"
        );
    }
}
