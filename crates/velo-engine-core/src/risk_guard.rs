//! Risk gate shared by live, paper and backtest.
//!
//! Admission, amendments and cache reconciliation commit under one lock.
//! Publish the account revision before releasing it so readers can reject
//! snapshots that straddle a change. The market fast path can skip a flat gate.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
    hash::Hash,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use nautilus_common::cache::Cache;
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, PositionSide},
    events::OrderFilled,
    identifiers::PositionId,
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::Price,
};
use rust_decimal::Decimal;
use velo_command::protocol::CommandError;
use velo_storage::risk_config::StrategyRiskState;
use velo_storage::{AuditEvent, AuditLog, AuditRecord, PersistedRiskConfig, RiskConfigStore};

mod admission;
mod amendments;
mod checkpoint;
mod controls;
mod liquidation;
mod policy;
mod projection;
mod rate_limits;
mod reserve;
mod strategy;
mod valuation;

use amendments::AmendChain;
use projection::ExposureView;
use rate_limits::RateLimits;
use reserve::OpenOrderReserve;

pub use controls::{PendingHalt, PreparedResume, ResumeEpoch, RiskLimitUpdate};
pub use policy::{
    OpeningPriceCheck, OrderBookFreshness, extract_opening_price_checks, quote_budget_remaining,
};
pub use projection::{OpenOrderSnapshot, verified_position_owner};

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
struct OpenOrderEntry {
    instrument_id: InstrumentId,
    strategy_id: Option<StrategyId>,
    side: OrderSide,
    price: Price,
    remaining_qty: Decimal,
    notional: Decimal,
    unit_budget: Option<Decimal>,
    native_market: Option<Box<NativeMarketIdentity>>,
    reduce_only: bool,
    is_resting_limit: bool,
}

#[derive(Clone, Debug, PartialEq)]
struct NativeMarketIdentity {
    account: AccountId,
    init_id: nautilus_core::UUID4,
    venue_order_id: Option<nautilus_model::identifiers::VenueOrderId>,
    kind: nautilus_model::enums::OrderType,
    trigger: Price,
    protection: Option<Price>,
}

fn sub_decimal<K: Eq + Hash>(map: &mut HashMap<K, Decimal>, key: &K, delta: Decimal) {
    if let Some(v) = map.get_mut(key) {
        *v = (*v - delta).max(Decimal::ZERO);
        if v.is_zero() {
            map.remove(key);
        }
    }
}

type SnapshotEpoch = (u64, u64);
type RetireMarker = dyn Fn(SnapshotEpoch, &mut dyn FnMut() -> std::io::Result<()>) -> Option<std::io::Result<()>>
    + Send
    + Sync;

struct AccountSnapshot {
    read: Box<dyn Fn() -> Option<SnapshotEpoch> + Send + Sync>,
    retire: Box<RetireMarker>,
}

struct GateInner {
    amendments: HashMap<ClientOrderId, AmendChain>,
    signals: Arc<GateSignals>,
    instance_id: u64,
    halt_epoch: u64,
    // Separate from dispatch leases. Clear must never reset or recycle a
    // counter while an older command still refers to this strategy.
    strategy_halt_epoch: Arc<AtomicU64>,
    strategy_halt_epochs: HashMap<String, Arc<AtomicU64>>,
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
    emergency_latched: bool,
    pending_halts: usize,
    resume_pending: bool,
    config: PersistedRiskConfig,
    ledger: ExposureView,
    rates: RateLimits,
    opening_gates: Vec<Arc<dyn OpeningGate>>,
    account_snapshot: Option<Arc<AccountSnapshot>>,
    price_freshness_budget: Option<Duration>,
    dirty_seq: AtomicU64,
    verified_seq: AtomicU64,
    dirty_tx: tokio::sync::watch::Sender<u64>,
}

impl GateInner {
    fn reconcile_pending(&self) -> bool {
        self.verified_seq.load(Ordering::Acquire) < self.dirty_seq.load(Ordering::Acquire)
    }

    // Fill replay has its own reset-image invalidation rules. Signalling
    // verification must not discard a candidate that already covers it.
    fn mark_reconcile_dirty(&mut self) {
        let next = self.dirty_seq.fetch_add(1, Ordering::AcqRel) + 1;
        self.dirty_tx.send_replace(next);
    }

    fn set_emergency(&mut self, latched: bool) {
        self.emergency_latched = latched;
        self.signals
            .emergency_latched
            .store(latched, Ordering::Release);
    }

    fn invalidate_openings(&mut self) {
        self.dispatch_epoch += 1;
        self.halt_epoch = self.dispatch_epoch;
        self.signals
            .halt_epoch
            .store(self.halt_epoch, Ordering::Release);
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
            || self.emergency_latched
            || self.pending_halts != 0
            || self.resume_pending
            || self.breach.is_some()
            || self.persistence_error.is_some()
    }
    fn recovering(&self) -> bool {
        self.awaiting_equity || self.reconcile_pending() || self.shutting_down
    }
    fn from_config(config: PersistedRiskConfig) -> Result<Self, String> {
        config.validate()?;
        let rates = RateLimits::parse(&config)?;
        // Allocate only at construction. Counter addresses may be reused
        // after a guard is dropped, while its Copy receipts still exist.
        static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
        let instance_id = NEXT_INSTANCE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| "risk guard instance IDs exhausted")?;
        Ok(Self {
            amendments: HashMap::new(),
            signals: Arc::default(),
            instance_id,
            halt_epoch: 0,
            strategy_halt_epoch: Arc::default(),
            strategy_halt_epochs: HashMap::new(),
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
            emergency_latched: false,
            pending_halts: 0,
            resume_pending: false,
            config,
            ledger: ExposureView::default(),
            rates,
            opening_gates: Vec::new(),
            account_snapshot: None,
            price_freshness_budget: Some(DEFAULT_QUOTE_FRESHNESS_BUDGET),
            dirty_seq: AtomicU64::new(0),
            verified_seq: AtomicU64::new(0),
            dirty_tx: tokio::sync::watch::channel(0).0,
        })
    }
    fn close_opening_gates(&self) {
        // Both the host drain and the checkpoint writer close here.
        self.signals
            .shutting_down
            .store(self.shutting_down, Ordering::Release);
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

#[cfg(debug_assertions)]
type PersistenceHook = Box<dyn Fn(&str) + Send + Sync>;

// Shared atomics let the market path skip locking when flat. Simulation time has
// a single writer (the engine thread), independent of wall-clock pacing.
#[derive(Default)]
struct GateSignals {
    // The marker callback can hold venue locks. Never acquire inner from it.
    halt_epoch: AtomicU64,
    // Admission is unlocked during unlink, so reconciliation can also
    // change without replacing the venue connection or confirmation.
    recovery_epoch: AtomicU64,
    pending_halts: AtomicUsize,
    emergency_latched: AtomicBool,
    shutting_down: AtomicBool,
    // Per-fixture scheduling barriers across the velod/core crate boundary.
    #[cfg(debug_assertions)]
    persistence_hook: std::sync::OnceLock<PersistenceHook>,
    drain_deadline: std::sync::OnceLock<tokio::time::Instant>,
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
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn on_persistence_for_test(&self, hook: impl Fn(&str) + Send + Sync + 'static) {
        assert!(self.signals.persistence_hook.set(Box::new(hook)).is_ok());
    }

    #[cfg(debug_assertions)]
    fn persistence_point(&self, point: &str) {
        if let Some(hook) = self.signals.persistence_hook.get() {
            hook(point);
        }
    }

    #[must_use]
    pub fn in_memory() -> Self {
        Self::in_memory_with_config(PersistedRiskConfig::default())
            .expect("default risk config must be valid")
    }
    pub fn in_memory_with_config(config: PersistedRiskConfig) -> Result<Self, String> {
        let inner = GateInner::from_config(config)?;
        let gate = Self {
            signals: inner.signals.clone(),
            inner: Arc::new(Mutex::new(inner)),
            persist_lock: Arc::new(Mutex::new(())),
            store: None,
            writer: None,
            audit: None,
        };
        gate.refresh_strategy_limits(&mut gate.inner.lock().unwrap(), None, None);
        Ok(gate)
    }
    pub fn with_store(
        store: Arc<RiskConfigStore>,
        audit: Option<Arc<AuditLog>>,
    ) -> anyhow::Result<Self> {
        Self::with_store_on_repair(store, audit, |_| {})
    }

    /// Blocking startup. Notify the caller only when a pending operator pause
    /// requires rewriting the configuration, before creating the checkpoint.
    pub fn with_store_on_repair(
        store: Arc<RiskConfigStore>,
        audit: Option<Arc<AuditLog>>,
        on_repair: impl FnOnce(&std::path::Path),
    ) -> anyhow::Result<Self> {
        let config = controls::load_operator_config(&store, on_repair)?;
        let mut inner = GateInner::from_config(config).map_err(anyhow::Error::msg)?;
        inner.restore_checkpoint(&store)?;
        let signals = inner.signals.clone();
        let inner = Arc::new(Mutex::new(inner));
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
        gate.refresh_strategy_limits(&mut gate.inner.lock().unwrap(), None, None);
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
        let Some((rule, detail)) = policy::check_drawdown_breach(&inner.config, &inner.ledger)
        else {
            return Ok(());
        };
        inner.close_opening_gates();
        let err = rerr("risk_breach_halted", detail);
        if inner.breach.is_none() {
            inner.invalidate_openings();
            inner.ledger.account_loss_day = inner
                .ledger
                .day_utc_index
                .filter(|_| rule == "max_daily_loss");
            inner.breach = Some(err.clone());
            self.checkpoint_changed(inner);
            self.publish_change();
            self.audit_breach(&err, None);
        }
        Err(err)
    }

    /// Pin a recovery decision to both the execution connection and its
    /// confirmation. The second callback runs only the final marker unlink.
    pub fn bind_account_snapshot(
        &self,
        read: impl Fn() -> Option<SnapshotEpoch> + Send + Sync + 'static,
        retire: impl Fn(
            SnapshotEpoch,
            &mut dyn FnMut() -> std::io::Result<()>,
        ) -> Option<std::io::Result<()>>
        + Send
        + Sync
        + 'static,
    ) {
        let mut inner = self.inner.lock().unwrap();
        inner.account_snapshot = Some(Arc::new(AccountSnapshot {
            read: Box::new(read),
            retire: Box::new(retire),
        }));
        inner.signals.recovery_epoch.fetch_add(1, Ordering::Release);
    }

    /// IPC, node shutdown and the final checkpoint share one service budget.
    pub fn live_drain_deadline(&self) -> tokio::time::Instant {
        *self
            .signals
            .drain_deadline
            .get_or_init(|| tokio::time::Instant::now() + Duration::from_secs(30))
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
        inner.signals.recovery_epoch.fetch_add(1, Ordering::Release);
        inner.refresh_liquidation_buffer();
    }
    pub fn mark_reconcile_dirty(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.ledger.reset_candidate = None;
        inner.signals.recovery_epoch.fetch_add(1, Ordering::Release);
        inner.mark_reconcile_dirty();
        self.publish_change();
        inner.sync_gates();
    }

    #[must_use]
    pub fn reconcile_dirty_seq(&self) -> u64 {
        self.inner.lock().unwrap().dirty_seq.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn subscribe_reconcile_dirty(&self) -> tokio::sync::watch::Receiver<u64> {
        self.inner.lock().unwrap().dirty_tx.subscribe()
    }

    #[must_use]
    pub fn reconcile_pending(&self) -> bool {
        self.inner.lock().unwrap().reconcile_pending()
    }

    pub fn confirm_reconcile_seq(&self, target: u64) {
        let mut i = self.inner.lock().unwrap();
        let dirty = i.dirty_seq.load(Ordering::Acquire);
        if target > dirty {
            return;
        }
        if target == dirty && i.ledger.reset_candidate.is_some() {
            let Some(ready) = self.finish_reset_before_open(i) else {
                return;
            };
            i = ready;
        }
        i.verified_seq.fetch_max(target, Ordering::AcqRel);
        self.publish_change();
        i.sync_gates();
    }

    // Synchronous paper transitions. Asynchronous recovery must capture
    // its target before the read and confirm only that sequence.
    pub fn set_reconcile_blocking(&self, blocking: bool) {
        if blocking {
            self.mark_reconcile_dirty();
        } else {
            self.confirm_reconcile_seq(self.reconcile_dirty_seq());
        }
    }

    /// Terminal host failure. A reconciliation already in flight may still
    /// clear its own latch, but cannot reopen this session during drain.
    pub fn fail_live_session(&self) {
        self.mark_abnormal_exit();
        self.begin_live_drain();
    }

    /// Retire pending recoveries as soon as IPC stops accepting work. A
    /// requested stop still permits an orderly final checkpoint.
    pub fn begin_live_drain(&self) {
        let mut inner = self.inner.lock().unwrap();
        if !inner.shutting_down {
            inner.shutting_down = true;
            inner.invalidate_openings();
            inner.close_opening_gates();
            self.publish_change();
        }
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

    /// Reuse operator configuration, never a previous job's positions, latch or budget.
    pub fn begin_simulation(&self, initial_equity: Decimal, from_ms: u64) {
        // Even a caller passing a file-backed gate must not persist simulated results.
        if self.writer.is_some() && self.signals.simulated_time().is_none() {
            self.flush_risk_state()
                .expect("failed to close live risk checkpoint");
        }
        let mut inner = self.inner.lock().unwrap();
        let day = from_ms / 1000 / SECS_PER_DAY;
        inner.ledger = ExposureView::for_simulation(initial_equity, day);
        inner.amendments.clear();
        inner.strategy_state.clear();
        inner.liquidation = Default::default();
        inner.pending_decisions.clear();
        self.refresh_strategy_limits(&mut inner, None, None);
        inner.awaiting_equity = false;
        inner.shutting_down = false;
        self.signals.shutting_down.store(false, Ordering::Release);
        inner.session_paused = false;
        inner.set_emergency(false);
        inner.breach = None;
        inner.invalidate_openings();
        self.signals.refresh_positions(&inner.ledger);
        self.signals.simulation_ns.store(
            from_ms.saturating_mul(1_000_000).saturating_add(1),
            Ordering::Relaxed,
        );
        inner.rates.reset_simulation();
        inner.sync_gates();
    }
    pub fn advance_simulation(&self, ts_ns: u64) {
        let next = ts_ns.saturating_add(1);
        if next > self.signals.simulation_ns.load(Ordering::Relaxed) {
            self.signals.simulation_ns.store(next, Ordering::Relaxed);
        }
    }
}

fn utc_day_index() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() / SECS_PER_DAY)
}
fn effective_notional(o: &ProposedRiskOrder) -> Decimal {
    let base = o.quantity.abs() * o.price.as_decimal();
    o.notional.map_or(base, |n| n.max(base))
}

#[cfg(test)]
mod tests;
