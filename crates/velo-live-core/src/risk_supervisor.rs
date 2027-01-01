//! Operator controls, account verification and durable risk supervision.
use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use nautilus_common::cache::Cache;
#[cfg(test)]
use nautilus_model::identifiers::{ClientOrderId, PositionId};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, PositionSide},
    events::OrderFilled,
    identifiers::{AccountId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::Price,
};
use rust_decimal::Decimal;
use velo_command::{PersistedRiskConfig, protocol::CommandError};
pub use velo_engine_core::risk_guard::kernel::ReservedOrder as OpenOrderSnapshot;
pub use velo_engine_core::risk_guard::{
    DEFAULT_QUOTE_FRESHNESS_BUDGET, OpeningPriceCheck, OrderBookFreshness, ProposedRiskOrder,
    extract_opening_price_checks, quote_budget_remaining,
};
use velo_engine_core::risk_guard::{VeloRiskGuard, kernel::*};
use velo_storage::{AuditEvent, AuditLog, AuditRecord, RiskConfigStore};

mod checkpoint;
mod controls;
mod liquidation;
mod reconcile;
pub use checkpoint::CheckpointRuntime;
use checkpoint::CheckpointState;
pub use controls::{PendingHalt, PreparedResume, ResumeEpoch, RiskLimitUpdate};
use liquidation::LiquidationState;
pub use reconcile::verified_position_owner;

pub trait OpeningGate: fmt::Debug + Send + Sync {
    fn close(&self);
    fn open(&self);
    /// Retire this run's unsent openings independently of other strategies.
    fn set_strategy_paused(&self, _strategy: &str, _paused: bool) {}
    fn account_snapshot_current(&self) -> bool {
        true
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

#[cfg(debug_assertions)]
type PersistenceHook = Box<dyn Fn(&str) + Send + Sync>;

#[derive(Default)]
struct LiveSupervisorSignals {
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
}

struct LiveSupervisorInner {
    signals: Arc<LiveSupervisorSignals>,
    audit: Option<Arc<AuditLog>>,
    liquidation: liquidation::LiquidationGuard,
    persistence_error: Option<CommandError>,
    shutting_down: bool,
    session_paused: bool,
    emergency_latched: bool,
    pending_halts: usize,
    resume_pending: bool,
    opening_gates: Vec<Arc<dyn OpeningGate>>,
    account_snapshot: Option<Arc<AccountSnapshot>>,
    dirty_seq: AtomicU64,
    verified_seq: AtomicU64,
    dirty_tx: tokio::sync::watch::Sender<u64>,
}

impl LiveSupervisorInner {
    fn new(signals: Arc<LiveSupervisorSignals>, audit: Option<Arc<AuditLog>>) -> Self {
        Self {
            signals,
            audit,
            liquidation: Default::default(),
            persistence_error: None,
            shutting_down: false,
            session_paused: false,
            emergency_latched: false,
            pending_halts: 0,
            resume_pending: false,
            opening_gates: Vec::new(),
            account_snapshot: None,
            dirty_seq: AtomicU64::new(0),
            verified_seq: AtomicU64::new(0),
            dirty_tx: tokio::sync::watch::channel(0).0,
        }
    }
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
}
impl RiskRuntimeState for LiveSupervisorInner {
    fn check_opening_allowed(&self) -> Result<(), CommandError> {
        self.liquidation.check()
    }
    fn can_dispatch_opening(&self) -> bool {
        self.liquidation.clear()
    }
    fn is_paused(&self) -> bool {
        self.session_paused
            || self.emergency_latched
            || self.pending_halts != 0
            || self.resume_pending
            || self.persistence_error.is_some()
    }
    fn is_recovering(&self) -> bool {
        self.reconcile_pending() || self.shutting_down
    }
    fn pending(&self) -> bool {
        self.reconcile_pending()
    }
    fn override_halt_error(&self) -> Option<&CommandError> {
        self.persistence_error.as_ref()
    }
    fn audit_dropped(&self) -> u64 {
        self.audit.as_deref().map_or(0, AuditLog::dropped_count)
    }
    fn on_halt_transition(&self, halted: bool) {
        if halted {
            self.signals
                .shutting_down
                .store(self.shutting_down, Ordering::Release);
        }
        for g in &self.opening_gates {
            if halted {
                g.close();
            } else {
                g.open();
            }
        }
    }
    fn on_invalidate(&self, epoch: u64) {
        self.signals.halt_epoch.store(epoch, Ordering::Release);
    }
    fn on_strategy_gate_changed(&self, sid: &str, paused: bool) {
        for gate in &self.opening_gates {
            gate.set_strategy_paused(sid, paused);
        }
    }
    fn on_unverified_change(&mut self) {
        self.mark_reconcile_dirty();
    }
    fn on_begin_simulation(&mut self) {
        self.liquidation = Default::default();
        self.shutting_down = false;
        self.signals.shutting_down.store(false, Ordering::Release);
        self.session_paused = false;
        self.set_emergency(false);
    }
}

trait LiveState {
    fn live(&self) -> &LiveSupervisorInner;
    fn live_mut(&mut self) -> &mut LiveSupervisorInner;
    fn ledger_and_runtime(&mut self) -> (&mut ExposureView, &mut LiveSupervisorInner);
}
impl LiveState for GateInner {
    fn live(&self) -> &LiveSupervisorInner {
        (self.runtime.as_deref().unwrap() as &dyn std::any::Any)
            .downcast_ref()
            .expect("supervisor state")
    }
    fn live_mut(&mut self) -> &mut LiveSupervisorInner {
        self.ledger_and_runtime().1
    }
    fn ledger_and_runtime(&mut self) -> (&mut ExposureView, &mut LiveSupervisorInner) {
        let state = self.runtime.as_deref_mut().expect("supervisor runtime");
        (
            &mut self.ledger,
            (state as &mut dyn std::any::Any)
                .downcast_mut()
                .expect("supervisor state"),
        )
    }
}

#[derive(Clone)]
pub struct LiveRiskSupervisor {
    guard: VeloRiskGuard,
    inner: Arc<Mutex<GateInner>>,
    signals: Arc<GateSignals>,
    live_signals: Arc<LiveSupervisorSignals>,
    persist_lock: Arc<Mutex<()>>,
    store: Option<Arc<RiskConfigStore>>,
    writer: Option<Arc<checkpoint::RiskWriter>>,
    audit: Option<Arc<AuditLog>>,
}
impl std::ops::Deref for LiveRiskSupervisor {
    type Target = VeloRiskGuard;
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}
impl fmt::Debug for LiveRiskSupervisor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveRiskSupervisor")
            .field("has_store", &self.store.is_some())
            .field("has_audit", &self.audit.is_some())
            .finish()
    }
}

impl LiveRiskSupervisor {
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn on_persistence_for_test(&self, hook: impl Fn(&str) + Send + Sync + 'static) {
        assert!(
            self.live_signals
                .persistence_hook
                .set(Box::new(hook))
                .is_ok()
        );
    }

    #[cfg(debug_assertions)]
    fn persistence_point(&self, point: &str) {
        if let Some(hook) = self.live_signals.persistence_hook.get() {
            hook(point);
        }
    }

    #[must_use]
    pub fn guard(&self) -> &VeloRiskGuard {
        &self.guard
    }
    #[must_use]
    pub fn into_guard(self) -> VeloRiskGuard {
        self.guard
    }

    #[must_use]
    pub fn in_memory() -> Self {
        Self::in_memory_with_config(PersistedRiskConfig::default()).expect("valid default limits")
    }
    pub fn in_memory_with_config(config: PersistedRiskConfig) -> Result<Self, String> {
        Self::create(config, None, None).map_err(|e| e.to_string())
    }
    fn create(
        config: PersistedRiskConfig,
        store: Option<Arc<RiskConfigStore>>,
        audit: Option<Arc<AuditLog>>,
    ) -> anyhow::Result<Self> {
        let mut state = GateInner::from_config(config).map_err(anyhow::Error::msg)?;
        let live_signals = Arc::default();
        state.runtime = Some(Box::new(LiveSupervisorInner::new(
            Arc::clone(&live_signals),
            audit.clone(),
        )));
        if let Some(store) = &store {
            state.restore_checkpoint(store)?;
        }
        let signals = state.signals.clone();
        let inner = Arc::new(Mutex::new(state));
        let writer = store
            .as_ref()
            .map(|store| {
                checkpoint::RiskWriter::start(
                    store.clone(),
                    inner.clone(),
                    signals.state_version.clone(),
                    audit.clone(),
                )
                .map(Arc::new)
            })
            .transpose()?;
        let persist_lock = Arc::default();
        let services = Arc::new(Services {
            persist_lock: Arc::clone(&persist_lock),
            store: store.clone(),
            writer: writer.clone(),
            signals: signals.clone(),
            audit: audit.clone(),
        });
        let guard = VeloRiskGuard::from_kernel(inner.clone(), Some(services));
        guard.refresh_strategy_limits(&mut inner.lock().unwrap(), None, None);
        Ok(Self {
            guard,
            inner,
            signals,
            live_signals,
            store,
            writer,
            audit,
            persist_lock,
        })
    }
}
struct Services {
    persist_lock: Arc<Mutex<()>>,
    store: Option<Arc<RiskConfigStore>>,
    writer: Option<Arc<checkpoint::RiskWriter>>,
    signals: Arc<GateSignals>,
    audit: Option<Arc<AuditLog>>,
}
impl RiskRuntimeExt for Services {
    fn refresh_opening_limits(&self, state: &mut GateInner) {
        self.expire_liquidation_marks(state);
    }
    fn on_budget_changed(&self, state: &mut GateInner) {
        state.refresh_liquidation_buffer();
    }
    fn on_position_qty_changed(&self, state: &mut GateInner, id: InstrumentId, qty: Decimal) {
        state.liquidation_quantity_changed(id, qty);
    }
    fn on_mark(&self, state: &mut GateInner, id: InstrumentId, price: Decimal, ts_ns: u64) {
        let clear = state.live().liquidation.clear();
        state.liquidation_mark(id, price, ts_ns);
        if clear != state.live().liquidation.clear() {
            self.signals.state_version.fetch_add(1, Ordering::Release);
        }
    }
    fn on_state_dirty(&self, state: &mut GateInner) {
        self.checkpoint_changed(state);
    }
    fn before_simulation(&self) {
        self.flush_before_simulation()
            .expect("failed to close risk checkpoint");
    }
    fn on_breach(&self, err: &CommandError, sid: Option<StrategyId>) {
        if let Some(audit) = &self.audit {
            audit.record(AuditRecord::now(AuditEvent::RiskBreach {
                rule: err.code.clone(),
                detail: err.message.clone(),
                strategy_id: sid.map(|s| s.to_string()),
            }));
        }
    }
}
#[cfg(test)]
mod tests;
