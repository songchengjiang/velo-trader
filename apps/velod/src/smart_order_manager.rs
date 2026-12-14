//! Single-threaded `LocalSet` runtime manager for local parent-order smart algorithms
//! (`Chase`, `Swarm`, and local `TWAP`) across Paper and Live (`testnet` / `mainnet`) modes.
//!
//! - Uses pure state machines from `crates/smart-orders` with zero wall-clock assumptions inside
//!   the state machines.
//! - All child orders carry `VELO-ALGO-...` `ClientOrderId`s so `nuke_manager` automatically
//!   recognizes all child orders and fills as provably Velo-owned.
//! - Registers as a [`Weak`] [`EmergencyStopParticipant`] on [`LiveNodeContext`] (zero `Rc` cycles).
//! - Persists parent state transitions durably into SQLite `smart_order_parents` when `intent_db`
//!   is attached (failing closed if initial creation persistence fails before submitting any child).

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap, HashSet},
    rc::{Rc, Weak},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use nautilus_common::{
    actor::registry::try_get_actor_unchecked,
    msgbus::{self, switchboard, typed_handler::TypedHandler},
};
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::Account,
    data::QuoteTick,
    enums::{OrderSide, OrderStatus, PositionSide},
    events::OrderEventAny,
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
};
use rust_decimal::Decimal;
use smart_orders::{
    ChildOrderEvent, SmartOrderAction, SmartOrderKind, SmartOrderParent, SmartOrderStatus,
};
use tokio::{
    sync::{Notify, mpsc, watch},
    task::JoinHandle,
    time::{Instant, timeout},
};
use ustr::Ustr;
use velo_command::{
    dsl::CompiledCommand,
    protocol::{CommandError, SmartOrderSummary},
};
use velo_engine_core::{
    manual_desk::{MANUAL_DESK_STRATEGY_ID, VeloManualDesk},
    order_planner::PlanContext,
    risk_gate::{ParentChildValuation, extract_opening_price_checks},
    smart_order_planner::{
        PlannedSmartOrder, build_child_order, build_smart_order_parent, parent_to_summary,
        quote_tick_to_market_quote,
    },
};
use velo_storage::{parent_to_persisted, persisted_to_parent};

use crate::{
    live_host::LiveNodeContext,
    nuke_manager::{EmergencyFreezeSummary, EmergencyStopParticipant},
};

const ORDER_EVENT_PATTERN: &str = "events.order.*";
const CANCEL_ALGO_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const ACTIVE_POLL_INTERVAL_MS: u64 = 25;

enum BusEvent {
    Order(Box<OrderEventAny>),
    Quote(QuoteTick),
}

struct OrderSubGuard(TypedHandler<OrderEventAny>);

impl Drop for OrderSubGuard {
    fn drop(&mut self) {
        msgbus::unsubscribe_order_events(ORDER_EVENT_PATTERN.into(), &self.0);
    }
}

struct QuoteSubGuard {
    topic: String,
    handler: TypedHandler<QuoteTick>,
}

impl Drop for QuoteSubGuard {
    fn drop(&mut self) {
        msgbus::unsubscribe_quotes(self.topic.as_str().into(), &self.handler);
    }
}

#[derive(Clone, Debug)]
struct ChildTrack {
    parent_id: String,
    allocated_notional: Decimal,
    filled_notional: Decimal,
}

#[derive(Clone, Debug)]
struct PendingChildSubmit {
    submit_token: u64,
    cid: ClientOrderId,
    reduce_only: bool,
    allocated_notional: Decimal,
}

struct PendingNonTerminalAck {
    parent_id: String,
    rev: u64,
    summary: SmartOrderSummary,
    rx: std::sync::mpsc::Receiver<anyhow::Result<()>>,
}

struct AttachedRuntime {
    ctx: LiveNodeContext,
    mgr_weak: Weak<SmartOrderManager>,
    event_tx: mpsc::UnboundedSender<BusEvent>,
    _order_sub: OrderSubGuard,
    quote_subs: HashMap<InstrumentId, QuoteSubGuard>,
    cancel_driver: watch::Sender<bool>,
    driver_handle: Option<JoinHandle<()>>,
    pending_submit_handles: HashMap<u64, JoinHandle<()>>,
}

impl AttachedRuntime {
    fn stop_driver(&mut self) {
        let _ = self.cancel_driver.send(true);
        if let Some(handle) = self.driver_handle.take() {
            handle.abort();
        }
        for (_, handle) in self.pending_submit_handles.drain() {
            handle.abort();
        }
        self.quote_subs.clear();
    }
}

impl Drop for AttachedRuntime {
    fn drop(&mut self) {
        self.stop_driver();
    }
}

#[derive(Default)]
struct ManagerState {
    parents: BTreeMap<String, SmartOrderParent>,
    children: HashMap<ClientOrderId, ChildTrack>,
    /// In-flight child submissions whose pre-dispatch SQLite parent persistence has been
    /// enqueued and offloaded off `LocalSet` via `spawn_blocking`.
    pending_child_submits: HashMap<String, PendingChildSubmit>,
    /// Active opening parents loaded during transient startup account reconciliation (`connect`
    /// degraded `WaitingForReconciliation`) whose `RiskAdmissionGate` parent reservation and active
    /// stepping are deferred until account reconciliation succeeds cleanly.
    awaiting_startup_reconcile: HashSet<String>,
    /// Synchronously fenced `(owner_strategy_id, owner_epoch, run_epoch)` strategy instances
    /// forbidden from submitting any new smart-order child slices (set immediately on
    /// `Stop` / `FreezeForHandover` / `Nuke`).
    fenced_instances: HashSet<(String, u64, u64)>,
    latest_quotes: HashMap<InstrumentId, QuoteTick>,
    last_persist_errors: HashMap<String, String>,
    next_persist_retry_at: Option<Instant>,
    last_deferred_recovery_error: Option<String>,
    deferred_recovery_error_count: u64,
    next_deferred_recovery_retry_at: Option<Instant>,
    attached: Option<AttachedRuntime>,
}

impl ManagerState {
    fn clear_deferred_recovery_error_if_empty(&mut self) {
        if self.awaiting_startup_reconcile.is_empty() {
            self.last_deferred_recovery_error = None;
            self.next_deferred_recovery_retry_at = None;
        }
    }

    fn remove_awaiting_startup_reconcile(&mut self, parent_id: &str) -> bool {
        remove_awaiting_startup_reconcile_fields(
            &mut self.awaiting_startup_reconcile,
            &mut self.last_deferred_recovery_error,
            &mut self.next_deferred_recovery_retry_at,
            parent_id,
        )
    }

    fn take_pending_child_submit(&mut self, parent_id: &str) -> Option<PendingChildSubmit> {
        take_pending_child_submit_fields(
            &mut self.pending_child_submits,
            &mut self.attached,
            parent_id,
        )
    }
}

fn take_pending_child_submit_fields(
    pending_child_submits: &mut HashMap<String, PendingChildSubmit>,
    attached: &mut Option<AttachedRuntime>,
    parent_id: &str,
) -> Option<PendingChildSubmit> {
    let pending = pending_child_submits.remove(parent_id)?;
    if let Some(attached) = attached.as_mut()
        && let Some(handle) = attached
            .pending_submit_handles
            .remove(&pending.submit_token)
    {
        handle.abort();
    }
    Some(pending)
}

fn remove_awaiting_startup_reconcile_fields(
    awaiting_startup_reconcile: &mut HashSet<String>,
    last_deferred_recovery_error: &mut Option<String>,
    next_deferred_recovery_retry_at: &mut Option<Instant>,
    parent_id: &str,
) -> bool {
    let removed = awaiting_startup_reconcile.remove(parent_id);
    if awaiting_startup_reconcile.is_empty() {
        *last_deferred_recovery_error = None;
        *next_deferred_recovery_retry_at = None;
    }
    removed
}

/// Loads recent SQLite history for the operator view.
fn persisted_parent_summaries(ctx: &LiveNodeContext) -> BTreeMap<String, SmartOrderSummary> {
    let mut summaries = BTreeMap::new();
    if let Some(db) = &ctx.intent_db {
        let rows_res = if ctx.is_blocking_db_op_in_flight() {
            db.load_smart_order_parents_readonly(200)
        } else {
            db.load_smart_order_parents(200)
        };
        if let Ok(rows) = rows_res {
            for row in rows {
                if let Ok(parent) = persisted_to_parent(&row) {
                    summaries.insert(parent.parent_id.clone(), parent_to_summary(&parent));
                }
            }
        }
    }
    summaries
}

fn child_valuation_from_price(
    known_px: Option<Decimal>,
    leaves_qty: Decimal,
) -> ParentChildValuation {
    let qty = leaves_qty.max(Decimal::ZERO);
    match known_px.filter(|p| *p > Decimal::ZERO) {
        Some(px) => ParentChildValuation::FixedNotional(qty * px),
        None => ParentChildValuation::UnpricedQty(qty),
    }
}

fn valuation_fixed_notional(valuation: ParentChildValuation) -> Decimal {
    match valuation {
        ParentChildValuation::FixedNotional(notional) => notional,
        ParentChildValuation::UnpricedQty(_) => Decimal::ZERO,
    }
}

fn pending_child_valuation(parent: &SmartOrderParent) -> Option<ParentChildValuation> {
    if parent.reduce_only {
        return None;
    }
    let child_leaves =
        (parent.active_child_qty - parent.active_child_filled_qty).max(Decimal::ZERO);
    if child_leaves <= Decimal::ZERO {
        return None;
    }
    Some(child_valuation_from_price(
        parent.active_child_price.or(parent.price_bound),
        child_leaves,
    ))
}

type ParentPersistAckRx = Option<std::sync::mpsc::Receiver<anyhow::Result<()>>>;

#[derive(Clone, Copy, Debug)]
struct CancelRollbackOrigin {
    prev_status: SmartOrderStatus,
    prev_cancel_target: Option<SmartOrderStatus>,
    prev_awaiting: bool,
}

#[derive(Debug, Default)]
struct CancelPersistState {
    pending: usize,
    episode_start_rev: u64,
    latest_cancel_rev: u64,
    committed_cancel_rev: u64,
    uncommitted_rollback: Option<CancelRollbackOrigin>,
}

/// Single-threaded `LocalSet` manager for `Chase`, `Swarm`, and `LocalTwap` parent orders.
pub struct SmartOrderManager {
    state: RefCell<ManagerState>,
    // Monotonic per-parent state revision incremented on every live parent mutation so async
    // persistence continuations and non-terminal commit acks can NEVER regress newer state.
    parent_revisions: RefCell<HashMap<String, u64>>,
    // A pending terminal/cancel write must keep using the last committed snapshot even if
    // the parent has aged out of query history or SQLite reads are unavailable.
    committed_parents: RefCell<HashMap<String, SmartOrderSummary>>,
    // Highest `state_revision` confirmed committed to SQLite per parent (monotonic guard for
    // `committed_parents`).
    committed_parent_revs: RefCell<HashMap<String, u64>>,
    // In-flight non-terminal FIFO writes whose commit acks are drained non-blockingly to advance
    // `committed_parents` ONLY once SQLite confirms `Ok(())`.
    pending_non_terminal_acks: RefCell<Vec<PendingNonTerminalAck>>,
    // Per-parent cancel-persistence revision tracking: hides uncommitted `Canceling` transitions
    // until a cancel commits, and ensures an older failed cancel can NEVER roll back a newer
    // committed `Canceling` state in memory or SQLite.
    cancel_persist_states: RefCell<HashMap<String, CancelPersistState>>,
    // A settled terminal event may have been sent or suppressed by an instance fence.
    settled_terminal_events: RefCell<HashSet<String>>,
    next_seq: Cell<u64>,
    next_submit_token: Cell<u64>,
    state_notify: Rc<Notify>,
    wake_driver: Rc<Notify>,
    clock_override_ms: Cell<Option<u64>>,
}

struct PendingCancelPersistGuard<'a> {
    mgr: &'a SmartOrderManager,
    parent_id: String,
    rev: u64,
    active: bool,
}

impl<'a> PendingCancelPersistGuard<'a> {
    fn arm(
        mgr: &'a SmartOrderManager,
        parent_id: &str,
        rev: u64,
        rollback_origin: Option<CancelRollbackOrigin>,
    ) -> Self {
        let mut map = mgr.cancel_persist_states.borrow_mut();
        let entry = map.entry(parent_id.to_owned()).or_default();
        if entry.pending == 0
            && let Some(origin) = rollback_origin
        {
            entry.episode_start_rev = rev;
            entry.uncommitted_rollback = Some(origin);
        }
        entry.pending = entry.pending.saturating_add(1);
        entry.latest_cancel_rev = entry.latest_cancel_rev.max(rev);
        Self {
            mgr,
            parent_id: parent_id.to_owned(),
            rev,
            active: true,
        }
    }

    fn commit(mut self) {
        self.active = false;
        self.mgr.commit_cancel_persist(&self.parent_id, self.rev);
    }

    fn abort(mut self) -> Option<(u64, CancelRollbackOrigin)> {
        self.active = false;
        self.mgr.abort_cancel_persist(&self.parent_id, self.rev)
    }
}

impl Drop for PendingCancelPersistGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.mgr.drop_cancel_persist(&self.parent_id);
        }
    }
}

impl Default for SmartOrderManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SmartOrderManager {
    /// Creates a new detached [`SmartOrderManager`]. Call [`Self::attach_context`] to bind it
    /// to an active [`LiveNodeContext`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: RefCell::new(ManagerState::default()),
            parent_revisions: RefCell::new(HashMap::new()),
            committed_parents: RefCell::new(HashMap::new()),
            committed_parent_revs: RefCell::new(HashMap::new()),
            pending_non_terminal_acks: RefCell::new(Vec::new()),
            cancel_persist_states: RefCell::new(HashMap::new()),
            settled_terminal_events: RefCell::new(HashSet::new()),
            next_seq: Cell::new(1),
            next_submit_token: Cell::new(1),
            state_notify: Rc::new(Notify::new()),
            wake_driver: Rc::new(Notify::new()),
            clock_override_ms: Cell::new(None),
        }
    }

    fn parent_revision(&self, parent_id: &str) -> u64 {
        self.parent_revisions
            .borrow()
            .get(parent_id)
            .copied()
            .unwrap_or(0)
    }

    fn bump_parent_revision(&self, parent_id: &str) -> u64 {
        let mut map = self.parent_revisions.borrow_mut();
        let entry = map.entry(parent_id.to_owned()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    fn next_submit_token(&self) -> u64 {
        let token = self.next_submit_token.get();
        self.next_submit_token.set(token.saturating_add(1));
        token
    }

    fn is_cancel_persist_pending(&self, parent_id: &str) -> bool {
        self.cancel_persist_states
            .borrow()
            .get(parent_id)
            .is_some_and(|s| s.pending > 0 && s.uncommitted_rollback.is_some())
    }

    fn mark_cancel_persist_committed(&self, parent_id: &str, rev: u64) {
        let mut map = self.cancel_persist_states.borrow_mut();
        let entry = map.entry(parent_id.to_owned()).or_default();
        entry.committed_cancel_rev = entry.committed_cancel_rev.max(rev);
        entry.uncommitted_rollback = None;
    }

    fn commit_cancel_persist(&self, parent_id: &str, rev: u64) {
        let mut map = self.cancel_persist_states.borrow_mut();
        let entry = map.entry(parent_id.to_owned()).or_default();
        entry.pending = entry.pending.saturating_sub(1);
        entry.committed_cancel_rev = entry.committed_cancel_rev.max(rev);
        entry.uncommitted_rollback = None;
    }

    fn abort_cancel_persist(
        &self,
        parent_id: &str,
        rev: u64,
    ) -> Option<(u64, CancelRollbackOrigin)> {
        let mut map = self.cancel_persist_states.borrow_mut();
        let entry = map.get_mut(parent_id)?;
        entry.pending = entry.pending.saturating_sub(1);
        if entry.pending == 0
            && entry.committed_cancel_rev < entry.episode_start_rev
            && entry.committed_cancel_rev < rev
        {
            let episode_start_rev = entry.episode_start_rev;
            let origin = entry.uncommitted_rollback.take()?;
            Some((episode_start_rev, origin))
        } else {
            None
        }
    }

    fn drop_cancel_persist(&self, parent_id: &str) {
        let mut map = self.cancel_persist_states.borrow_mut();
        if let Some(entry) = map.get_mut(parent_id) {
            entry.pending = entry.pending.saturating_sub(1);
            if entry.pending == 0 {
                entry.uncommitted_rollback = None;
            }
        }
    }

    /// Overrides the wall-clock timestamp (in ms) for deterministic integration tests.
    pub fn set_test_clock_ms(&self, now_ms: Option<u64>) {
        self.clock_override_ms.set(now_ms);
        self.wake_driver.notify_one();
    }

    fn now_ms(&self) -> u64 {
        if let Some(ts) = self.clock_override_ms.get() {
            return ts;
        }
        let ns = get_atomic_clock_realtime().get_time_ns().as_u64();
        if ns > 0 {
            ns / 1_000_000
        } else {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                .unwrap_or(0)
        }
    }

    fn next_parent_id(&self) -> String {
        let seq = self.next_seq.get();
        self.next_seq.set(seq.saturating_add(1));
        let suffix = &UUID4::new().to_string()[..6];
        format!("ALGO-{seq}-{suffix}")
    }

    /// Attaches this manager to `ctx`, registering both its [`Weak`] [`EmergencyStopParticipant`]
    /// handle and its [`Weak`] runtime hook on `ctx` (zero `Rc` cycles), subscribing to
    /// `events.order.*`, and spawning the `LocalSet` event + timer driver task.
    pub fn attach_context(self: &Rc<Self>, ctx: &LiveNodeContext) {
        self.detach_context();

        let participant: Weak<dyn EmergencyStopParticipant> =
            Rc::downgrade(self) as Weak<dyn EmergencyStopParticipant>;
        ctx.register_emergency_participant(participant);
        ctx.register_smart_order_manager(Rc::downgrade(self));

        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let order_tx = event_tx.clone();
        let order_handler = TypedHandler::from(move |event: &OrderEventAny| {
            let _ = order_tx.send(BusEvent::Order(Box::new(event.clone())));
        });
        msgbus::subscribe_order_events(ORDER_EVENT_PATTERN.into(), order_handler.clone(), None);

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let mgr_weak = Rc::downgrade(self);
        let driver_mgr_weak = mgr_weak.clone();
        let wake = Rc::clone(&self.wake_driver);
        let driver_handle = tokio::task::spawn_local(async move {
            run_driver_loop(driver_mgr_weak, event_rx, cancel_rx, wake).await;
        });

        let mut st = self.state.borrow_mut();
        st.parents.clear();
        st.children.clear();
        st.pending_child_submits.clear();
        st.awaiting_startup_reconcile.clear();
        st.fenced_instances.clear();
        st.latest_quotes.clear();
        st.last_persist_errors.clear();
        st.next_persist_retry_at = None;
        st.last_deferred_recovery_error = None;
        st.deferred_recovery_error_count = 0;
        st.next_deferred_recovery_retry_at = None;
        st.attached = Some(AttachedRuntime {
            ctx: ctx.clone(),
            mgr_weak,
            event_tx,
            _order_sub: OrderSubGuard(order_handler),
            quote_subs: HashMap::new(),
            cancel_driver: cancel_tx,
            driver_handle: Some(driver_handle),
            pending_submit_handles: HashMap::new(),
        });
    }

    /// Detaches from the current [`LiveNodeContext`], aborting the local timer driver,
    /// unsubscribing all `MessageBus` handlers, and dropping the held `LiveNodeContext` clone so
    /// hot-swap host disposal releases all resources cleanly.
    pub fn detach_context(&self) {
        self.parent_revisions.borrow_mut().clear();
        self.committed_parents.borrow_mut().clear();
        self.committed_parent_revs.borrow_mut().clear();
        self.pending_non_terminal_acks.borrow_mut().clear();
        self.cancel_persist_states.borrow_mut().clear();
        self.settled_terminal_events.borrow_mut().clear();
        let mut st = self.state.borrow_mut();
        if let Some(mut attached) = st.attached.take() {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            if let Some(mut desk) = try_get_actor_unchecked::<VeloManualDesk>(&key) {
                for inst_id in attached.quote_subs.keys().copied() {
                    desk.unpin_algo_quotes(inst_id);
                }
            }
            attached.stop_driver();
        }
        st.parents.clear();
        st.children.clear();
        st.pending_child_submits.clear();
        st.awaiting_startup_reconcile.clear();
        st.fenced_instances.clear();
        st.latest_quotes.clear();
        st.last_persist_errors.clear();
        st.next_persist_retry_at = None;
        st.last_deferred_recovery_error = None;
        st.deferred_recovery_error_count = 0;
        st.next_deferred_recovery_retry_at = None;
    }

    /// Shuts down the manager cleanly during daemon exit.
    pub async fn shutdown(&self) {
        self.detach_context();
    }

    /// Returns `true` if any non-terminal smart-order parent (`Active`, `Paused`, or `Canceling`)
    /// is currently managed, or any terminal parent still has a pending SQLite persistence retry,
    /// or deferred startup recovery is still retrying after a SQLite read failure.
    /// Used by UX-1 `disconnect` fail-closed guards.
    #[must_use]
    pub fn has_active_parents(&self) -> bool {
        let st = self.state.borrow();
        st.parents.values().any(|p| p.status.is_active())
            || !st.pending_child_submits.is_empty()
            || !st.last_persist_errors.is_empty()
            || st.last_deferred_recovery_error.is_some()
    }

    /// Returns the most recent SQLite read failure observed during
    /// [`Self::complete_deferred_startup_recovery`], if deferred recovery is still pending retry.
    #[must_use]
    pub fn last_deferred_recovery_error(&self) -> Option<String> {
        self.state.borrow().last_deferred_recovery_error.clone()
    }

    /// Returns the total number of SQLite read failures observed during
    /// [`Self::complete_deferred_startup_recovery`] since context attachment.
    #[must_use]
    pub fn deferred_recovery_error_count(&self) -> u64 {
        self.state.borrow().deferred_recovery_error_count
    }

    /// Returns the number of smart-order parents still parked in `awaiting_startup_reconcile`.
    #[must_use]
    pub fn awaiting_startup_reconcile_count(&self) -> usize {
        self.state.borrow().awaiting_startup_reconcile.len()
    }

    /// Returns the number of child orders currently tracked in memory for active/closing parents.
    #[must_use]
    pub fn tracked_children_count(&self) -> usize {
        self.state.borrow().children.len()
    }

    /// Returns the next background driver sleep duration, or `None` when the driver can park
    /// completely idle until woken by an event.
    #[must_use]
    pub fn next_driver_sleep_duration(&self) -> Option<Duration> {
        self.next_driver_sleep()
    }

    fn current_ctx(&self) -> Result<LiveNodeContext, CommandError> {
        self.state
            .borrow()
            .attached
            .as_ref()
            .map(|a| a.ctx.clone())
            .ok_or_else(|| {
                CommandError::new(
                    "smart_order_unavailable",
                    "SmartOrderManager is not attached to an active node",
                )
            })
    }

    fn ensure_quote_subscription(&self, instrument_id: InstrumentId) {
        let inserted = {
            let mut st = self.state.borrow_mut();
            let Some(attached) = st.attached.as_mut() else {
                return;
            };
            if attached.quote_subs.contains_key(&instrument_id) {
                false
            } else {
                let tx = attached.event_tx.clone();
                let handler = TypedHandler::from(move |quote: &QuoteTick| {
                    let _ = tx.send(BusEvent::Quote(*quote));
                });
                let topic = switchboard::get_quotes_topic(instrument_id).to_string();
                msgbus::subscribe_quotes(topic.as_str().into(), handler.clone(), None);
                attached
                    .quote_subs
                    .insert(instrument_id, QuoteSubGuard { topic, handler });
                true
            }
        };
        if inserted {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            if let Some(mut desk) = try_get_actor_unchecked::<VeloManualDesk>(&key) {
                desk.pin_algo_quotes(instrument_id);
            }
        }
    }

    fn maybe_unpin_unused_quotes(&self, instrument_id: InstrumentId) {
        let removed = {
            let mut st = self.state.borrow_mut();
            let inst_str = instrument_id.to_string();
            let still_needed = st
                .parents
                .values()
                .any(|p| p.status.is_active() && p.instrument_id == inst_str);
            if still_needed {
                false
            } else {
                st.attached
                    .as_mut()
                    .is_some_and(|a| a.quote_subs.remove(&instrument_id).is_some())
            }
        };
        if removed {
            let key = Ustr::from(MANUAL_DESK_STRATEGY_ID);
            if let Some(mut desk) = try_get_actor_unchecked::<VeloManualDesk>(&key) {
                desk.unpin_algo_quotes(instrument_id);
            }
        }
    }

    /// Submits a new local smart-order parent (`Chase`, `Swarm`, or `LocalTwap`).
    ///
    /// - Reserves parent budget once in `RiskAdmissionGate` (for `!reduce_only`).
    /// - Persists initial parent row to SQLite BEFORE submitting any child order (fails closed on
    ///   persistence error with zero child orders submitted).
    /// - Dispatches slice 0 / initial passive order immediately if ready.
    pub async fn submit_command(
        &self,
        command: &CompiledCommand,
        instrument_query: Option<&str>,
    ) -> Result<SmartOrderSummary, CommandError> {
        let ctx = self.current_ctx()?;
        let effective_inst = command
            .instrument
            .as_deref()
            .or(instrument_query)
            .ok_or_else(|| {
                CommandError::new(
                    "instrument_required",
                    "Select an instrument first with `use <symbol>` or pass `for <symbol>`.",
                )
            })?;
        let instrument = ctx.resolve_instrument(effective_inst)?;
        let inst_id = instrument.id();

        // Fetch fresh quote (or fall back to Cache if available) WITHOUT holding RefCell across await.
        let quote = match ctx.query_quote(&instrument).await {
            Ok(q) => Some(q),
            Err(_) => ctx.cache.borrow().quote(&inst_id).copied(),
        };

        let (avail_balance, open_pos, ts_now) = {
            let cache = ctx.cache.borrow();
            let avail = cache
                .account_for_venue(&inst_id.venue)
                .and_then(|acc| acc.balance_free(Some(instrument.quote_currency())))
                .map(|m| m.as_decimal());
            let pos = cache
                .positions_open(None, Some(&inst_id), None, None, None)
                .into_iter()
                .find(|p| !p.quantity.is_zero())
                .map(|p| {
                    let side = match p.side {
                        PositionSide::Short => OrderSide::Sell,
                        _ => OrderSide::Buy,
                    };
                    (side, p.quantity.as_decimal().abs())
                });
            (avail, pos, get_atomic_clock_realtime().get_time_ns())
        };

        let plan_ctx = PlanContext {
            trader_id: ctx.trader_id,
            strategy_id: StrategyId::from(MANUAL_DESK_STRATEGY_ID),
            instrument: &instrument,
            quote,
            mark_price: None,
            available_quote_balance: avail_balance,
            open_position_qty: open_pos,
            ts_init: ts_now,
        };

        let now_ms = self.now_ms();
        let parent_id = self.next_parent_id();
        let (parent, parent_notional, ref_px) = build_smart_order_parent(
            command,
            &plan_ctx,
            parent_id.clone(),
            ctx.account_id.to_string(),
            ctx.owner_epoch(),
            1,
            now_ms,
        )?;

        // Fail fast if a single-child opening parent (`Chase`) exceeds per-order notional cap.
        if !parent.reduce_only
            && parent.kind == SmartOrderKind::Chase
            && let Some(max_order) = ctx.risk_gate.settings().max_order_notional
            && parent_notional > max_order
        {
            return Err(CommandError::new(
                "risk_order_limit",
                format!("Order notional {parent_notional} exceeds the per-order limit {max_order}"),
            ));
        }

        // 1. Reserve total parent notional budget once (skipped for reduce_only).
        if !parent.reduce_only {
            let cache = ctx.cache.borrow();
            ctx.risk_gate.reserve_parent_algo(
                &parent_id,
                inst_id,
                parent_notional,
                &cache,
                ref_px,
            )?;
        }

        // 2. Durable SQLite persistence BEFORE any child submission (fail closed!), enqueued on
        //    `LocalSet` in exact FIFO order and awaited off `LocalSet` via `spawn_blocking` so
        //    `LocalSet` stays responsive while strictly preserving persist-before-send.
        let initial_rev = self.bump_parent_revision(&parent_id);
        if let Some(db) = ctx.intent_db.clone() {
            let persisted = match parent_to_persisted(&parent) {
                Ok(row) => row,
                Err(err) => {
                    if !parent.reduce_only {
                        ctx.risk_gate.release_parent_algo(&parent_id);
                    }
                    return Err(err);
                }
            };
            let rx = match db.enqueue_upsert_smart_order_parent_with_ack(&persisted) {
                Ok(rx) => rx,
                Err(err) => {
                    if !parent.reduce_only {
                        ctx.risk_gate.release_parent_algo(&parent_id);
                    }
                    return Err(CommandError::new(
                        "algo_persist_failed",
                        format!("Failed to persist smart order before submission: {err}"),
                    ));
                }
            };
            let persist_res = {
                let _guard = ctx.enter_blocking_db_op();
                tokio::task::spawn_blocking(move || {
                    rx.recv()
                        .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
                })
                .await
            };
            let persist_err = match persist_res {
                Ok(Ok(())) => None,
                Ok(Err(err)) => Some(err.to_string()),
                Err(join_err) => Some(format!("smart-order persistence task failed: {join_err}")),
            };
            if let Some(err) = persist_err {
                if !parent.reduce_only {
                    ctx.risk_gate.release_parent_algo(&parent_id);
                }
                return Err(CommandError::new(
                    "algo_persist_failed",
                    format!("Failed to persist smart order before submission: {err}"),
                ));
            }
            self.remember_committed_parent_at_rev(&parent, initial_rev);
        }

        // 3. Register parent, subscribe quote feed (upstream DataEngine + local MessageBus),
        //    and execute initial step.
        {
            let mut st = self.state.borrow_mut();
            if let Some(q) = quote {
                st.latest_quotes.insert(inst_id, q);
            }
            st.parents.insert(parent_id.clone(), parent);
        }
        self.ensure_quote_subscription(inst_id);

        self.step_single_parent(&parent_id, self.now_ms());
        self.wake_driver.notify_one();

        let st = self.state.borrow();
        let parent = st
            .parents
            .get(&parent_id)
            .ok_or_else(|| CommandError::new("internal", "Smart order disappeared after insert"))?;
        self.visible_parent_summary(&st, parent)
    }

    /// Submits a typed strategy-owned local smart-order parent (`Chase`, `Swarm`, or `LocalTwap`)
    /// bound to the host-verified `(strategy_id, owner_epoch, run_epoch)`.
    ///
    /// Zero DSL formatting or re-parsing is used; reuses the exact same `RiskAdmissionGate`
    /// reservation, fail-closed SQLite persistence, and quote-subscription pipeline as manual orders.
    pub async fn submit_strategy_plan(
        &self,
        strategy_id: StrategyId,
        run_epoch: u64,
        plan: PlannedSmartOrder,
        quote: Option<QuoteTick>,
    ) -> Result<SmartOrderSummary, CommandError> {
        let ctx = self.current_ctx()?;
        let owner_epoch = ctx.owner_epoch();
        let owner_sid = strategy_id.to_string();

        if self.state.borrow().fenced_instances.contains(&(
            owner_sid.clone(),
            owner_epoch,
            run_epoch,
        )) || !ctx.is_strategy_instance_active_unfrozen(strategy_id, owner_epoch, run_epoch)
        {
            return Err(CommandError::new(
                "strategy_fenced",
                format!(
                    "Strategy {strategy_id} (owner_epoch={owner_epoch}, run_epoch={run_epoch}) is frozen or inactive and cannot submit smart orders"
                ),
            ));
        }

        let inst_id = plan.instrument_id.parse::<InstrumentId>().map_err(|err| {
            CommandError::new(
                "invalid_instrument",
                format!(
                    "Invalid smart-order instrument {}: {err}",
                    plan.instrument_id
                ),
            )
        })?;
        let parent_notional = plan.parent_notional;
        let ref_px = Some(plan.budget_price);
        let now_ms = self.now_ms();
        let parent_id = self.next_parent_id();
        let parent = plan.into_parent(
            parent_id.clone(),
            ctx.account_id.to_string(),
            Some(owner_sid.clone()),
            owner_epoch,
            run_epoch,
            now_ms,
        )?;

        if !parent.reduce_only
            && parent.kind == SmartOrderKind::Chase
            && let Some(max_order) = ctx.risk_gate.settings().max_order_notional
            && parent_notional > max_order
        {
            return Err(CommandError::new(
                "risk_order_limit",
                format!("Order notional {parent_notional} exceeds the per-order limit {max_order}"),
            ));
        }

        // Re-check fence right before reserving/persisting.
        if self.state.borrow().fenced_instances.contains(&(
            owner_sid.clone(),
            owner_epoch,
            run_epoch,
        )) || !ctx.is_strategy_instance_active_unfrozen(strategy_id, owner_epoch, run_epoch)
        {
            return Err(CommandError::new(
                "strategy_fenced",
                format!(
                    "Strategy {strategy_id} (owner_epoch={owner_epoch}, run_epoch={run_epoch}) was fenced before smart-order submission"
                ),
            ));
        }

        // 1. Reserve total parent notional budget once (skipped for reduce_only).
        if !parent.reduce_only {
            let cache = ctx.cache.borrow();
            ctx.risk_gate.reserve_parent_algo(
                &parent_id,
                inst_id,
                parent_notional,
                &cache,
                ref_px,
            )?;
        }

        // 2. Durable SQLite persistence BEFORE any child submission (fail closed!), enqueued on
        //    `LocalSet` in exact FIFO order and awaited off `LocalSet` via `spawn_blocking` so
        //    `LocalSet` stays responsive while strictly preserving persist-before-send.
        let initial_rev = self.bump_parent_revision(&parent_id);
        if let Some(db) = ctx.intent_db.clone() {
            let persisted = match parent_to_persisted(&parent) {
                Ok(row) => row,
                Err(err) => {
                    if !parent.reduce_only {
                        ctx.risk_gate.release_parent_algo(&parent_id);
                    }
                    return Err(err);
                }
            };
            let rx = match db.enqueue_upsert_smart_order_parent_with_ack(&persisted) {
                Ok(rx) => rx,
                Err(err) => {
                    if !parent.reduce_only {
                        ctx.risk_gate.release_parent_algo(&parent_id);
                    }
                    return Err(CommandError::new(
                        "algo_persist_failed",
                        format!("Failed to persist smart order before submission: {err}"),
                    ));
                }
            };
            let persist_res = {
                let _guard = ctx.enter_blocking_db_op();
                tokio::task::spawn_blocking(move || {
                    rx.recv()
                        .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
                })
                .await
            };
            let persist_err = match persist_res {
                Ok(Ok(())) => None,
                Ok(Err(err)) => Some(err.to_string()),
                Err(join_err) => Some(format!("smart-order persistence task failed: {join_err}")),
            };
            if let Some(err) = persist_err {
                if !parent.reduce_only {
                    ctx.risk_gate.release_parent_algo(&parent_id);
                }
                return Err(CommandError::new(
                    "algo_persist_failed",
                    format!("Failed to persist smart order before submission: {err}"),
                ));
            }
            self.remember_committed_parent_at_rev(&parent, initial_rev);
        }

        // 3. Register parent, subscribe quote feed, emit initial snapshot, and step immediately.
        {
            let mut st = self.state.borrow_mut();
            if let Some(q) = quote {
                st.latest_quotes.insert(inst_id, q);
            }
            st.parents.insert(parent_id.clone(), parent);
        }
        self.ensure_quote_subscription(inst_id);

        self.step_single_parent(&parent_id, self.now_ms());
        self.wake_driver.notify_one();

        let st = self.state.borrow();
        let parent = st
            .parents
            .get(&parent_id)
            .ok_or_else(|| CommandError::new("internal", "Smart order disappeared after insert"))?;
        if !parent.status.is_terminal() {
            ctx.deliver_strategy_smart_order_event(parent);
        }
        self.visible_parent_summary(&st, parent)
    }

    /// Lists smart-order parents owned strictly by `(strategy_id, owner_epoch, run_epoch)`,
    /// optionally filtered by instrument symbol/ID. Never leaks manual or other-strategy orders.
    pub fn query_parents_for_strategy(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
        instrument_query: Option<&str>,
    ) -> Result<Vec<SmartOrderSummary>, CommandError> {
        let ctx = self.current_ctx()?;
        let filter_inst_id = instrument_query
            .map(|q| ctx.resolve_instrument(q).map(|i| i.id().to_string()))
            .transpose()?;
        let owner_sid = strategy_id.as_str();

        let st = self.state.borrow();
        let mut items: Vec<SmartOrderSummary> = st
            .parents
            .values()
            .filter(|p| {
                p.owner_strategy_id.as_deref() == Some(owner_sid)
                    && p.owner_epoch == owner_epoch
                    && p.run_epoch == run_epoch
                    && filter_inst_id
                        .as_deref()
                        .is_none_or(|inst| p.instrument_id == inst)
            })
            .map(|parent| self.visible_parent_summary(&st, parent))
            .collect::<Result<_, _>>()?;
        items.sort_by(|a, b| {
            b.updated_at_ms
                .cmp(&a.updated_at_ms)
                .then_with(|| b.parent_id.cmp(&a.parent_id))
        });
        Ok(items)
    }

    /// Cancels a smart-order parent ONLY when it belongs to `(strategy_id, ctx.owner_epoch(),
    /// run_epoch)`. Attempting to cancel a manual order or another strategy/epoch's smart order
    /// is rejected cleanly with `"algo_ownership_denied"`.
    pub async fn cancel_strategy_parent(
        &self,
        strategy_id: StrategyId,
        run_epoch: u64,
        parent_id: &str,
    ) -> Result<SmartOrderSummary, CommandError> {
        let ctx = self.current_ctx()?;
        let owner_epoch = ctx.owner_epoch();
        let owner_sid = strategy_id.as_str();

        let ownership_check = {
            let st = self.state.borrow();
            st.parents.get(parent_id).map(|p| {
                p.owner_strategy_id.as_deref() == Some(owner_sid)
                    && p.owner_epoch == owner_epoch
                    && p.run_epoch == run_epoch
            })
        };
        match ownership_check {
            Some(true) => self.cancel_parent(parent_id).await,
            Some(false) => Err(CommandError::new(
                "algo_ownership_denied",
                format!(
                    "Strategy {strategy_id} is not authorized to cancel smart order {parent_id:?}"
                ),
            )),
            None => {
                // Check persisted history so attempting to cancel a persisted manual or foreign
                // smart order still returns `algo_ownership_denied` cleanly.
                if let Some(db) = &ctx.intent_db {
                    let rows_res = if ctx.is_blocking_db_op_in_flight() {
                        db.load_smart_order_parents_readonly(200)
                    } else {
                        db.load_smart_order_parents(200)
                    };
                    if let Ok(rows) = rows_res
                        && let Some(row) = rows.into_iter().find(|r| r.parent_id == parent_id)
                    {
                        let matches_owner = row.owner_strategy_id.as_deref() == Some(owner_sid)
                            && row.owner_epoch == owner_epoch
                            && row.run_epoch == run_epoch;
                        if !matches_owner {
                            return Err(CommandError::new(
                                "algo_ownership_denied",
                                format!(
                                    "Strategy {strategy_id} is not authorized to cancel smart order {parent_id:?}"
                                ),
                            ));
                        }
                    }
                }
                Err(CommandError::new(
                    "algo_not_found",
                    format!("Smart order {parent_id:?} not found"),
                ))
            }
        }
    }

    /// Synchronously fences `(strategy_id, owner_epoch, run_epoch)` so no smart-order timer or
    /// quote tick can ever submit a new child slice during `Stop`, `FreezeForHandover`, or `Nuke`.
    pub fn fence_strategy_parents(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
    ) {
        let mut st = self.state.borrow_mut();
        st.fenced_instances
            .insert((strategy_id.to_string(), owner_epoch, run_epoch));
        if let Some(attached) = &st.attached {
            attached
                .ctx
                .set_strategy_instance_frozen(strategy_id, owner_epoch, run_epoch, true);
        }
    }

    /// Synchronously pauses all active smart-order parents owned by
    /// `(strategy_id, owner_epoch, run_epoch)` when `velo strat pause` runs.
    pub fn pause_strategy_parents(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
    ) {
        let Ok(ctx) = self.current_ctx() else {
            return;
        };
        let now_ms = self.now_ms();
        let owner_sid = strategy_id.as_str();
        {
            let mut st = self.state.borrow_mut();
            let ManagerState {
                parents,
                pending_child_submits,
                last_persist_errors,
                next_persist_retry_at,
                attached,
                ..
            } = &mut *st;
            for parent in parents.values_mut() {
                if parent.owner_strategy_id.as_deref() == Some(owner_sid)
                    && parent.owner_epoch == owner_epoch
                    && parent.run_epoch == run_epoch
                {
                    if let Some(pending) = take_pending_child_submit_fields(
                        pending_child_submits,
                        attached,
                        &parent.parent_id,
                    ) {
                        if !pending.reduce_only {
                            ctx.risk_gate.settle_parent_child(
                                &parent.parent_id,
                                &pending.cid,
                                Decimal::ZERO,
                                pending.allocated_notional,
                            );
                        }
                        parent.rollback_undispatched_submit(pending.cid.as_str(), now_ms);
                    }
                    if parent.pause(now_ms) {
                        self.finalize_parent_after_transition(
                            &ctx,
                            parent,
                            last_persist_errors,
                            next_persist_retry_at,
                        );
                    }
                }
            }
        }
        self.state_notify.notify_waiters();
    }

    /// Resumes paused smart-order parents owned by `(strategy_id, owner_epoch, run_epoch)` when
    /// `velo strat resume` runs, strictly respecting global `risk_gate.settings().paused`, nuke,
    /// and post-restore reconciliation gates for non-`reduce_only` parents, rescheduling
    /// `LocalTwap` forward with zero burst catch-up, and waking the driver.
    pub fn resume_strategy_parents(
        &self,
        strategy_id: StrategyId,
        owner_epoch: u64,
        run_epoch: u64,
    ) {
        let Ok(ctx) = self.current_ctx() else {
            return;
        };
        if !ctx.is_strategy_instance_active_unfrozen(strategy_id, owner_epoch, run_epoch) {
            return;
        }
        let now_ms = self.now_ms();
        let owner_sid = strategy_id.as_str();
        let global_opening_paused = ctx.risk_gate.is_paused_or_halting()
            || ctx.is_nuke_in_progress()
            || ctx.risk_gate.restored_reconcile_required()
            || ctx.risk_gate.startup_intent_cleanup_blocked()
            || ctx.risk_gate.orphan_reconcile_required();
        let mut resumed_ids = Vec::new();
        let mut resumed_insts = Vec::new();
        let mut terminal_insts = Vec::new();
        {
            let mut st = self.state.borrow_mut();
            if st
                .fenced_instances
                .contains(&(owner_sid.to_owned(), owner_epoch, run_epoch))
            {
                return;
            }
            let ManagerState {
                parents,
                awaiting_startup_reconcile,
                last_persist_errors,
                next_persist_retry_at,
                last_deferred_recovery_error,
                next_deferred_recovery_retry_at,
                ..
            } = &mut *st;
            for parent in parents.values_mut() {
                if parent.owner_strategy_id.as_deref() != Some(owner_sid)
                    || parent.owner_epoch != owner_epoch
                    || parent.run_epoch != run_epoch
                {
                    continue;
                }
                if !parent.reduce_only && global_opening_paused {
                    continue;
                }
                let is_deferred_startup = awaiting_startup_reconcile.contains(&parent.parent_id);
                if parent.resume(now_ms) {
                    self.finalize_parent_after_transition(
                        &ctx,
                        parent,
                        last_persist_errors,
                        next_persist_retry_at,
                    );
                    if parent.status == SmartOrderStatus::Active {
                        if !is_deferred_startup {
                            if let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() {
                                resumed_insts.push(inst_id);
                            }
                            resumed_ids.push(parent.parent_id.clone());
                        }
                    } else if parent.status.is_terminal() {
                        remove_awaiting_startup_reconcile_fields(
                            awaiting_startup_reconcile,
                            last_deferred_recovery_error,
                            next_deferred_recovery_retry_at,
                            &parent.parent_id,
                        );
                        if let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() {
                            terminal_insts.push(inst_id);
                        }
                    }
                }
            }
        }
        for inst_id in resumed_insts {
            self.ensure_quote_subscription(inst_id);
        }
        for id in resumed_ids {
            self.step_single_parent(&id, now_ms);
        }
        for inst_id in terminal_insts {
            self.maybe_unpin_unused_quotes(inst_id);
        }
        self.wake_driver.notify_one();
        self.state_notify.notify_waiters();
    }

    /// Fences all smart-order parents owned by `strategy_id` (optionally scoped to a specific
    /// `(owner_epoch, run_epoch)` so delayed teardown of a stale epoch never cancels or fences a
    /// replacement instance registered under the same `StrategyId`), requests cooperative cancel
    /// on active parents, dispatches child cancellations, and waits up to `deadline` for child
    /// terminal confirmation.
    ///
    /// Reservations are NEVER released early on timeout: if a child cancel times out, the parent
    /// stays in `Canceling` and the child stays tracked so any late fill or late cancel reconciles
    /// accurately and releases the risk reservation strictly once.
    pub async fn cancel_strategy_parents_for_stop_or_handover(
        &self,
        strategy_id: StrategyId,
        epoch_scope: Option<(u64, u64)>,
        deadline: Instant,
        fail_on_unresolved: bool,
        reject_paper_cancel: bool,
    ) -> Result<usize, CommandError> {
        let ctx = self.current_ctx()?;
        let now_ms = self.now_ms();
        let owner_sid = strategy_id.as_str();

        let mut actions_to_dispatch: Vec<(String, InstrumentId, Vec<SmartOrderAction>)> =
            Vec::new();
        let mut target_parent_ids: Vec<String> = Vec::new();
        enum PendingStopPersist<'a> {
            Terminal {
                parent_id: String,
                snapshot: Box<SmartOrderParent>,
                rev: u64,
                enqueued_rx: Result<ParentPersistAckRx, CommandError>,
                actions: Vec<SmartOrderAction>,
                inst_id: Option<InstrumentId>,
            },
            NonTerminal {
                parent_id: String,
                snapshot: Box<SmartOrderParent>,
                rev: u64,
                enqueued_rx: Result<ParentPersistAckRx, CommandError>,
                actions: Vec<SmartOrderAction>,
                inst_id: Option<InstrumentId>,
                guard: PendingCancelPersistGuard<'a>,
            },
        }
        let mut pending_persists: Vec<PendingStopPersist<'_>> = Vec::new();

        {
            let mut st = self.state.borrow_mut();
            let ManagerState {
                parents,
                children,
                pending_child_submits,
                awaiting_startup_reconcile,
                fenced_instances,
                last_persist_errors,
                next_persist_retry_at,
                last_deferred_recovery_error,
                next_deferred_recovery_retry_at,
                attached,
                ..
            } = &mut *st;

            if let Some((oe, re)) = epoch_scope {
                fenced_instances.insert((owner_sid.to_owned(), oe, re));
            }

            let matching_ids: Vec<String> = parents
                .values()
                .filter(|p| {
                    p.owner_strategy_id.as_deref() == Some(owner_sid)
                        && epoch_scope
                            .is_none_or(|(oe, re)| p.owner_epoch == oe && p.run_epoch == re)
                })
                .map(|p| p.parent_id.clone())
                .collect();

            for parent_id in matching_ids {
                let Some(current) = parents.get(&parent_id) else {
                    continue;
                };
                fenced_instances.insert((
                    owner_sid.to_owned(),
                    current.owner_epoch,
                    current.run_epoch,
                ));
                self.settled_terminal_events
                    .borrow_mut()
                    .insert(parent_id.clone());
                if current.status.is_terminal()
                    && current.active_child_id.is_none()
                    && !last_persist_errors.contains_key(&parent_id)
                {
                    continue;
                }
                target_parent_ids.push(parent_id.clone());

                if current.status.is_terminal() {
                    if let Some(active_cid_str) = current.active_child_id.clone() {
                        let inst_id = current.instrument_id.parse::<InstrumentId>().ok();
                        let active_cid = ClientOrderId::from(active_cid_str.as_str());
                        if let Some(parent) = parents.get_mut(&parent_id) {
                            parent.awaiting_cancel_confirm =
                                inst_id.is_some() && !reject_paper_cancel;
                            let _ = self.bump_parent_revision(&parent_id);
                        }
                        children.entry(active_cid).or_insert_with(|| ChildTrack {
                            parent_id: parent_id.clone(),
                            allocated_notional: Decimal::ZERO,
                            filled_notional: Decimal::ZERO,
                        });
                        if let Some(inst_id) = inst_id {
                            actions_to_dispatch.push((
                                parent_id,
                                inst_id,
                                vec![SmartOrderAction::CancelChild {
                                    client_order_id: active_cid_str,
                                }],
                            ));
                        }
                    }
                    continue;
                }

                // Mutate live parent immediately BEFORE yielding to offloaded SQLite persistence so
                // concurrent fills never regress or overwrite `Canceling` back to `Active`.
                let Some(parent) = parents.get_mut(&parent_id) else {
                    continue;
                };
                if let Some(pending) =
                    take_pending_child_submit_fields(pending_child_submits, attached, &parent_id)
                {
                    if !pending.reduce_only {
                        ctx.risk_gate.settle_parent_child(
                            &parent_id,
                            &pending.cid,
                            Decimal::ZERO,
                            pending.allocated_notional,
                        );
                    }
                    parent.rollback_undispatched_submit(pending.cid.as_str(), now_ms);
                }
                let prev_status = parent.status;
                let prev_cancel_target = parent.cancel_target_status;
                let prev_awaiting = parent.awaiting_cancel_confirm;
                let rollback_origin =
                    (prev_status != SmartOrderStatus::Canceling).then_some(CancelRollbackOrigin {
                        prev_status,
                        prev_cancel_target,
                        prev_awaiting,
                    });
                let actions = parent.request_cancel(now_ms);
                let inst_id = parent.instrument_id.parse::<InstrumentId>().ok();
                let terminal = parent.status.is_terminal();
                let rev = self.bump_parent_revision(&parent_id);
                let snapshot = parent.clone();
                // Enqueue EVERY parent's FIFO write synchronously inside this `LocalSet` pass
                // BEFORE ANY `.await` yields so SQLite FIFO execution order always matches exact
                // `LocalSet` mutation order and a later parent's snapshot can NEVER overwrite a
                // partial fill committed while an earlier parent's ack was awaiting.
                let enqueued_rx = Self::enqueue_parent_persist_strict(&ctx, &snapshot);

                remove_awaiting_startup_reconcile_fields(
                    awaiting_startup_reconcile,
                    last_deferred_recovery_error,
                    next_deferred_recovery_retry_at,
                    &parent_id,
                );

                if terminal {
                    last_persist_errors
                        .entry(parent_id.clone())
                        .or_insert_with(|| {
                            "Smart order stop/handover cancel is awaiting SQLite persistence"
                                .to_owned()
                        });
                    if next_persist_retry_at.is_none() {
                        *next_persist_retry_at =
                            Some(Instant::now() + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS));
                    }
                    pending_persists.push(PendingStopPersist::Terminal {
                        parent_id,
                        snapshot: Box::new(snapshot),
                        rev,
                        enqueued_rx,
                        actions,
                        inst_id,
                    });
                } else {
                    let guard =
                        PendingCancelPersistGuard::arm(self, &parent_id, rev, rollback_origin);
                    pending_persists.push(PendingStopPersist::NonTerminal {
                        parent_id,
                        snapshot: Box::new(snapshot),
                        rev,
                        enqueued_rx,
                        actions,
                        inst_id,
                        guard,
                    });
                }
            }
        }

        let mut first_err: Option<CommandError> = None;
        for item in pending_persists {
            match item {
                PendingStopPersist::Terminal {
                    parent_id,
                    snapshot,
                    rev,
                    enqueued_rx,
                    actions,
                    inst_id,
                } => {
                    let persist_res = self
                        .finish_terminal_parent_persist_async(&ctx, &snapshot, rev, enqueued_rx)
                        .await;
                    if let Err(err) = persist_res
                        && fail_on_unresolved
                    {
                        first_err.get_or_insert(err);
                        continue;
                    }
                    if !actions.is_empty()
                        && let Some(inst_id) = inst_id
                    {
                        actions_to_dispatch.push((parent_id, inst_id, actions));
                    }
                }
                PendingStopPersist::NonTerminal {
                    parent_id,
                    snapshot,
                    rev,
                    enqueued_rx,
                    actions,
                    inst_id,
                    guard,
                } => {
                    let persist_res = match enqueued_rx {
                        Ok(rx) => {
                            self.await_enqueued_parent_persist_strict(&ctx, &snapshot, rev, rx)
                                .await
                        }
                        Err(err) => Err(err),
                    };
                    match persist_res {
                        Ok(()) => {
                            guard.commit();
                            let should_dispatch = {
                                let mut st = self.state.borrow_mut();
                                let live_is_terminal = st
                                    .parents
                                    .get(&parent_id)
                                    .is_some_and(|p| p.status.is_terminal());
                                if !live_is_terminal {
                                    st.last_persist_errors.remove(&parent_id);
                                    if st.last_persist_errors.is_empty() {
                                        st.next_persist_retry_at = None;
                                    }
                                }
                                st.parents
                                    .get(&parent_id)
                                    .is_some_and(|p| p.active_child_id.is_some())
                            };
                            if should_dispatch
                                && !actions.is_empty()
                                && let Some(inst_id) = inst_id
                            {
                                actions_to_dispatch.push((parent_id, inst_id, actions));
                            }
                        }
                        Err(err) => {
                            if fail_on_unresolved {
                                if let Some((episode_start_rev, origin)) = guard.abort() {
                                    let mut st = self.state.borrow_mut();
                                    if let Some(parent) = st.parents.get_mut(&parent_id)
                                        && parent.status == SmartOrderStatus::Canceling
                                    {
                                        parent.status = origin.prev_status;
                                        parent.cancel_target_status = origin.prev_cancel_target;
                                        parent.awaiting_cancel_confirm = origin.prev_awaiting;
                                        let new_rev = self.bump_parent_revision(&parent_id);
                                        if new_rev > episode_start_rev.saturating_add(1) {
                                            self.persist_parent_best_effort_with_rev(
                                                &ctx, parent, new_rev,
                                            );
                                        }
                                    }
                                }
                                first_err.get_or_insert(err);
                                continue;
                            }
                            // Stop/nuke path keeps `Canceling` and dispatches cancel even on
                            // persist error, so prevent any concurrent cancel failure from rolling
                            // this parent back.
                            guard.commit();
                            let should_dispatch = {
                                let mut st = self.state.borrow_mut();
                                st.last_persist_errors
                                    .insert(parent_id.clone(), err.message);
                                if st.next_persist_retry_at.is_none() {
                                    st.next_persist_retry_at = Some(
                                        Instant::now()
                                            + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS),
                                    );
                                }
                                st.parents
                                    .get(&parent_id)
                                    .is_some_and(|p| p.active_child_id.is_some())
                            };
                            if should_dispatch
                                && !actions.is_empty()
                                && let Some(inst_id) = inst_id
                            {
                                actions_to_dispatch.push((parent_id, inst_id, actions));
                            }
                        }
                    }
                }
            }
        }

        if !reject_paper_cancel {
            let dispatch_now_ms = self.now_ms();
            for (parent_id, inst_id, actions) in actions_to_dispatch {
                self.execute_actions(&ctx, &parent_id, inst_id, actions, dispatch_now_ms);
            }
            self.wake_driver.notify_one();
        }

        if let Some(err) = first_err {
            self.wake_driver.notify_one();
            return Err(err);
        }

        if !target_parent_ids.is_empty() {
            loop {
                let notified = self.state_notify.notified();
                let all_terminal = {
                    let st = self.state.borrow();
                    target_parent_ids.iter().all(|pid| {
                        !st.last_persist_errors.contains_key(pid)
                            && st.parents.get(pid).is_none_or(|p| {
                                p.status.is_terminal() && p.active_child_id.is_none()
                            })
                    })
                };
                if all_terminal {
                    break;
                }
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                if timeout(rem, notified).await.is_err() {
                    break;
                }
            }
        }

        let mut unresolved_parents = Vec::new();
        let mut unpin_insts = Vec::new();
        {
            let st = self.state.borrow();
            for pid in &target_parent_ids {
                if let Some(parent) = st.parents.get(pid) {
                    if parent.status.is_terminal()
                        && parent.active_child_id.is_none()
                        && !st.last_persist_errors.contains_key(pid)
                    {
                        if let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() {
                            unpin_insts.push(inst_id);
                        }
                    } else {
                        unresolved_parents.push(pid.clone());
                    }
                }
            }
        }
        for inst_id in unpin_insts {
            self.maybe_unpin_unused_quotes(inst_id);
        }

        if fail_on_unresolved && !unresolved_parents.is_empty() {
            return Err(CommandError::new(
                "handover_unresolved_orders",
                format!(
                    "Handover blocked: strategy {strategy_id} smart order(s) {} did not reach terminal state before deadline; source strategy remains paused/frozen.",
                    unresolved_parents.join(", ")
                ),
            ));
        }

        Ok(target_parent_ids
            .len()
            .saturating_sub(unresolved_parents.len()))
    }

    /// Lists known smart-order parents (in-memory plus persisted history in live mode), optionally
    /// filtered by instrument symbol/ID.
    pub fn query_parents(
        &self,
        instrument_query: Option<&str>,
    ) -> Result<Vec<SmartOrderSummary>, CommandError> {
        let ctx = self.current_ctx()?;
        let filter_inst_id = instrument_query
            .map(|q| ctx.resolve_instrument(q).map(|i| i.id().to_string()))
            .transpose()?;

        let mut by_id = persisted_parent_summaries(&ctx);
        let st = self.state.borrow();
        for parent in st.parents.values().filter(|p| {
            filter_inst_id
                .as_deref()
                .is_none_or(|inst| p.instrument_id == inst)
        }) {
            let summary = self.visible_parent_summary(&st, parent)?;
            by_id.insert(parent.parent_id.clone(), summary);
        }

        let mut items: Vec<SmartOrderSummary> = by_id
            .into_values()
            .filter(|s| {
                filter_inst_id
                    .as_deref()
                    .is_none_or(|inst| s.instrument_id == inst)
            })
            .collect();
        items.sort_by(|a, b| {
            b.updated_at_ms
                .cmp(&a.updated_at_ms)
                .then_with(|| b.parent_id.cmp(&a.parent_id))
        });
        Ok(items)
    }

    /// Requests cooperative cancellation of `parent_id` (`cancel algo <parent-id>`), durably
    /// persisting the cancel transition to SQLite BEFORE acknowledging or releasing parent budget,
    /// and awaiting active child cancel confirmation (bounded by `CANCEL_ALGO_WAIT_TIMEOUT`).
    pub async fn cancel_parent(&self, parent_id: &str) -> Result<SmartOrderSummary, CommandError> {
        let ctx = self.current_ctx()?;
        let now_ms = self.now_ms();
        let offload_db = ctx.is_blocking_db_op_in_flight();

        enum CancelPlan<'a> {
            ReturnImmediate(Box<SmartOrderSummary>),
            RetryTerminalPersist {
                parent: Box<SmartOrderParent>,
                rev: u64,
                summary: Box<SmartOrderSummary>,
                inst_id: Option<InstrumentId>,
            },
            RedriveActiveChild {
                actions: Vec<SmartOrderAction>,
                inst_id: Option<InstrumentId>,
            },
            PersistNonTerminal {
                candidate: Box<SmartOrderParent>,
                rev: u64,
                enqueued_rx: Result<ParentPersistAckRx, CommandError>,
                actions: Vec<SmartOrderAction>,
                inst_id: Option<InstrumentId>,
                guard: PendingCancelPersistGuard<'a>,
            },
            PersistTerminal {
                candidate: Box<SmartOrderParent>,
                rev: u64,
                enqueued_rx: Result<ParentPersistAckRx, CommandError>,
                actions: Vec<SmartOrderAction>,
                inst_id: Option<InstrumentId>,
            },
            Ready {
                actions: Vec<SmartOrderAction>,
                inst_id: Option<InstrumentId>,
                is_terminal_already: bool,
            },
        }

        let plan = {
            let mut st = self.state.borrow_mut();
            if !st.parents.contains_key(parent_id) {
                return Err(CommandError::new(
                    "algo_not_found",
                    format!("Smart order {parent_id:?} not found"),
                ));
            }
            // If a child slice is still awaiting pre-dispatch SQLite persistence (0 orders sent to
            // venue yet), roll it back cleanly before applying cancel so it is never dispatched.
            if let Some(pending) = st.take_pending_child_submit(parent_id) {
                if !pending.reduce_only {
                    ctx.risk_gate.settle_parent_child(
                        parent_id,
                        &pending.cid,
                        Decimal::ZERO,
                        pending.allocated_notional,
                    );
                }
                if let Some(parent) = st.parents.get_mut(parent_id) {
                    parent.rollback_undispatched_submit(pending.cid.as_str(), now_ms);
                    let _ = self.bump_parent_revision(parent_id);
                }
            }
            let current = st.parents.get(parent_id).expect("parent checked above");
            if current.status.is_terminal() {
                if let Some(active_cid_str) = current.active_child_id.clone() {
                    // A pending parent write must never block canceling a resting child.
                    // The final write is retried after dispatch and before acknowledging.
                    let inst_id = current.instrument_id.parse::<InstrumentId>().ok();
                    let active_cid = ClientOrderId::from(active_cid_str.as_str());
                    let parent = st.parents.get_mut(parent_id).expect("parent checked above");
                    parent.awaiting_cancel_confirm = inst_id.is_some();
                    let _ = self.bump_parent_revision(parent_id);
                    st.children.entry(active_cid).or_insert_with(|| ChildTrack {
                        parent_id: parent_id.to_owned(),
                        allocated_notional: Decimal::ZERO,
                        filled_notional: Decimal::ZERO,
                    });
                    CancelPlan::RedriveActiveChild {
                        actions: vec![SmartOrderAction::CancelChild {
                            client_order_id: active_cid_str,
                        }],
                        inst_id,
                    }
                } else {
                    let retrying = st.last_persist_errors.contains_key(parent_id);
                    let summary = parent_to_summary(current);
                    let inst_id = current.instrument_id.parse::<InstrumentId>().ok();
                    let rev = self.parent_revision(parent_id);
                    if !retrying {
                        CancelPlan::ReturnImmediate(Box::new(summary))
                    } else if offload_db {
                        CancelPlan::RetryTerminalPersist {
                            parent: Box::new(current.clone()),
                            rev,
                            summary: Box::new(summary),
                            inst_id,
                        }
                    } else {
                        let pending = current.clone();
                        self.retry_terminal_parent_persist(&ctx, &pending, rev, &mut st)?;
                        drop(st);
                        if let Some(inst_id) = inst_id {
                            self.maybe_unpin_unused_quotes(inst_id);
                        }
                        return Ok(summary);
                    }
                }
            } else if offload_db {
                // Immediately record cancel intent on the live parent and bump `state_revision`
                // BEFORE yielding to offloaded SQLite persistence so concurrent fills advance on
                // top of `Canceling` (never persisting `Active` back to SQLite or reverting
                // live fills when the async persistence resumes).
                let parent = st.parents.get_mut(parent_id).expect("parent checked above");
                let prev_status = parent.status;
                let prev_cancel_target = parent.cancel_target_status;
                let prev_awaiting = parent.awaiting_cancel_confirm;
                let rollback_origin =
                    (prev_status != SmartOrderStatus::Canceling).then_some(CancelRollbackOrigin {
                        prev_status,
                        prev_cancel_target,
                        prev_awaiting,
                    });
                let actions = parent.request_cancel(now_ms);
                let inst_id = parent.instrument_id.parse::<InstrumentId>().ok();
                let terminal = parent.status.is_terminal();
                let candidate = parent.clone();
                let rev = self.bump_parent_revision(parent_id);
                let enqueued_rx = Self::enqueue_parent_persist_strict(&ctx, &candidate);
                st.remove_awaiting_startup_reconcile(parent_id);

                if terminal {
                    // Stop the parent immediately while keeping the terminal state hidden in
                    // `last_persist_errors` until SQLite confirms the offloaded write.
                    st.last_persist_errors
                        .entry(parent_id.to_owned())
                        .or_insert_with(|| {
                            "Smart order terminal cancel is awaiting SQLite persistence".to_owned()
                        });
                    if st.next_persist_retry_at.is_none() {
                        st.next_persist_retry_at =
                            Some(Instant::now() + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS));
                    }
                    CancelPlan::PersistTerminal {
                        candidate: Box::new(candidate),
                        rev,
                        enqueued_rx,
                        actions,
                        inst_id,
                    }
                } else {
                    let guard =
                        PendingCancelPersistGuard::arm(self, parent_id, rev, rollback_origin);
                    CancelPlan::PersistNonTerminal {
                        candidate: Box::new(candidate),
                        rev,
                        enqueued_rx,
                        actions,
                        inst_id,
                        guard,
                    }
                }
            } else {
                let mut candidate = current.clone();
                let actions = candidate.request_cancel(now_ms);
                let inst_id = candidate.instrument_id.parse::<InstrumentId>().ok();
                let terminal = candidate.status.is_terminal();

                // A nonterminal cancel must persist before dispatch. A terminal candidate
                // stops the parent immediately and stays nonpublic while its write is retried.
                if !terminal {
                    let rev = self.bump_parent_revision(parent_id);
                    self.persist_parent_strict(&ctx, &candidate, rev)?;
                    self.mark_cancel_persist_committed(parent_id, rev);
                    st.last_persist_errors.remove(parent_id);
                    if st.last_persist_errors.is_empty() {
                        st.next_persist_retry_at = None;
                    }
                    st.remove_awaiting_startup_reconcile(parent_id);
                    st.parents.insert(parent_id.to_owned(), candidate.clone());
                    ctx.deliver_strategy_smart_order_event(&candidate);
                } else {
                    let rev = self.bump_parent_revision(parent_id);
                    st.remove_awaiting_startup_reconcile(parent_id);
                    st.parents.insert(parent_id.to_owned(), candidate.clone());
                    self.retry_terminal_parent_persist(&ctx, &candidate, rev, &mut st)?;
                }
                CancelPlan::Ready {
                    actions,
                    inst_id,
                    is_terminal_already: terminal,
                }
            }
        };

        let (actions, inst_id, is_terminal_already) = match plan {
            CancelPlan::ReturnImmediate(summary) => return Ok(*summary),
            CancelPlan::RetryTerminalPersist {
                parent,
                rev,
                summary,
                inst_id,
            } => {
                self.persist_terminal_parent_async(&ctx, &parent, rev)
                    .await?;
                if let Some(inst_id) = inst_id {
                    self.maybe_unpin_unused_quotes(inst_id);
                }
                return Ok(*summary);
            }
            CancelPlan::RedriveActiveChild { actions, inst_id } => (actions, inst_id, false),
            CancelPlan::Ready {
                actions,
                inst_id,
                is_terminal_already,
            } => (actions, inst_id, is_terminal_already),
            CancelPlan::PersistNonTerminal {
                candidate,
                rev,
                enqueued_rx,
                actions,
                inst_id,
                guard,
            } => {
                // Persist `Canceling` strictly BEFORE dispatching child cancel, offloaded onto
                // `spawn_blocking` while the FIFO writer is busy. NEVER overwrite live parent
                // state with `candidate` after `.await` so concurrent fills are preserved!
                let persist_res = match enqueued_rx {
                    Ok(rx) => {
                        self.await_enqueued_parent_persist_strict(&ctx, &candidate, rev, rx)
                            .await
                    }
                    Err(err) => Err(err),
                };
                if let Err(err) = persist_res {
                    if let Some((episode_start_rev, origin)) = guard.abort() {
                        let mut st = self.state.borrow_mut();
                        if let Some(parent) = st.parents.get_mut(parent_id)
                            && parent.status == SmartOrderStatus::Canceling
                        {
                            parent.status = origin.prev_status;
                            parent.cancel_target_status = origin.prev_cancel_target;
                            parent.awaiting_cancel_confirm = origin.prev_awaiting;
                            let new_rev = self.bump_parent_revision(parent_id);
                            if new_rev > episode_start_rev.saturating_add(1) {
                                self.persist_parent_best_effort_with_rev(&ctx, parent, new_rev);
                            }
                        }
                    }
                    return Err(err);
                }
                guard.commit();
                let (updated_snapshot, dispatch_actions, is_terminal_already) = {
                    let mut st = self.state.borrow_mut();
                    st.remove_awaiting_startup_reconcile(parent_id);
                    if let Some(parent) = st.parents.get(parent_id).cloned() {
                        if parent.status.is_terminal() {
                            // A concurrent fill/cancel already moved this parent to a terminal
                            // state while awaiting persistence; keep terminal persistence errors
                            // armed and only dispatch cancel if a child is somehow still open.
                            let has_child = parent.active_child_id.is_some();
                            (
                                None,
                                if has_child { actions } else { Vec::new() },
                                !has_child,
                            )
                        } else {
                            st.last_persist_errors.remove(parent_id);
                            if st.last_persist_errors.is_empty() {
                                st.next_persist_retry_at = None;
                            }
                            let has_child = parent.active_child_id.is_some();
                            (
                                Some(parent),
                                if has_child { actions } else { Vec::new() },
                                false,
                            )
                        }
                    } else {
                        (None, Vec::new(), true)
                    }
                };
                if let Some(updated_snapshot) = updated_snapshot {
                    ctx.deliver_strategy_smart_order_event(&updated_snapshot);
                }
                (dispatch_actions, inst_id, is_terminal_already)
            }
            CancelPlan::PersistTerminal {
                candidate,
                rev,
                enqueued_rx,
                actions,
                inst_id,
            } => {
                if let Err(err) = self
                    .finish_terminal_parent_persist_async(&ctx, &candidate, rev, enqueued_rx)
                    .await
                {
                    self.wake_driver.notify_one();
                    return Err(err);
                }
                (actions, inst_id, true)
            }
        };

        if !actions.is_empty()
            && let Some(inst_id) = inst_id
        {
            self.execute_actions(&ctx, parent_id, inst_id, actions, self.now_ms());
            self.wake_driver.notify_one();
        }

        if !is_terminal_already {
            let deadline = Instant::now() + CANCEL_ALGO_WAIT_TIMEOUT;
            loop {
                let notified = self.state_notify.notified();
                let done = self.state.borrow().parents.get(parent_id).is_none_or(|p| {
                    (p.status.is_terminal()
                        && (p.active_child_id.is_none() || !p.awaiting_cancel_confirm))
                        || (p.status == SmartOrderStatus::Canceling && !p.awaiting_cancel_confirm)
                });
                if done {
                    break;
                }
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                if timeout(rem, notified).await.is_err() {
                    break;
                }
            }
        }

        let (summary, terminal, pending_retry) = {
            let mut st = self.state.borrow_mut();
            let parent = st.parents.get(parent_id).ok_or_else(|| {
                CommandError::new(
                    "algo_not_found",
                    format!("Smart order {parent_id:?} not found"),
                )
            })?;
            let summary = parent_to_summary(parent);
            let terminal = parent.status.is_terminal();
            let rev = self.parent_revision(parent_id);
            let pending_retry = if terminal && st.last_persist_errors.contains_key(parent_id) {
                let pending = parent.clone();
                if ctx.is_blocking_db_op_in_flight() {
                    Some((pending, rev))
                } else {
                    self.retry_terminal_parent_persist(&ctx, &pending, rev, &mut st)?;
                    None
                }
            } else {
                None
            };
            (summary, terminal, pending_retry)
        };

        if let Some((pending, rev)) = pending_retry {
            self.persist_terminal_parent_async(&ctx, &pending, rev)
                .await?;
        }

        if terminal && let Some(inst_id) = inst_id {
            self.maybe_unpin_unused_quotes(inst_id);
        }
        Ok(summary)
    }

    /// Responds to `Action::Halt`: immediately pauses all active opening smart-order parents
    /// while preserving `reduce_only` smart orders cleanly.
    pub fn on_halt(&self) {
        let Ok(ctx) = self.current_ctx() else {
            return;
        };
        let now_ms = self.now_ms();
        let mut st = self.state.borrow_mut();
        let ManagerState {
            parents,
            pending_child_submits,
            attached,
            last_deferred_recovery_error,
            next_deferred_recovery_retry_at,
            ..
        } = &mut *st;
        for parent in parents.values_mut() {
            if !parent.reduce_only {
                if let Some(pending) = take_pending_child_submit_fields(
                    pending_child_submits,
                    attached,
                    &parent.parent_id,
                ) {
                    ctx.risk_gate.settle_parent_child(
                        &parent.parent_id,
                        &pending.cid,
                        Decimal::ZERO,
                        pending.allocated_notional,
                    );
                    parent.rollback_undispatched_submit(pending.cid.as_str(), now_ms);
                }
                if parent.pause(now_ms) {
                    self.persist_parent_best_effort(&ctx, parent);
                }
            }
        }
        if last_deferred_recovery_error.is_none() && !ctx.risk_gate.has_in_flight_halt() {
            *next_deferred_recovery_retry_at = None;
        }
        self.state_notify.notify_waiters();
    }

    /// Responds to `Action::Resume`: resumes paused smart-order parents (rescheduling `LocalTwap`
    /// forward with zero burst catch-up).
    pub fn on_resume(&self) {
        let Ok(ctx) = self.current_ctx() else {
            return;
        };
        let now_ms = self.now_ms();
        let mut resumed_ids = Vec::new();
        let mut resumed_insts = Vec::new();
        let mut terminal_insts = Vec::new();
        {
            let mut st = self.state.borrow_mut();
            let ManagerState {
                parents,
                awaiting_startup_reconcile,
                fenced_instances,
                last_persist_errors,
                next_persist_retry_at,
                last_deferred_recovery_error,
                next_deferred_recovery_retry_at,
                ..
            } = &mut *st;
            for parent in parents.values_mut() {
                if let Some(owner_sid) = parent.owner_strategy_id.as_deref()
                    && (fenced_instances.contains(&(
                        owner_sid.to_owned(),
                        parent.owner_epoch,
                        parent.run_epoch,
                    )) || !ctx.is_strategy_instance_active_unfrozen(
                        StrategyId::from(owner_sid),
                        parent.owner_epoch,
                        parent.run_epoch,
                    ))
                {
                    continue;
                }
                let is_deferred_startup = awaiting_startup_reconcile.contains(&parent.parent_id);
                if parent.resume(now_ms) {
                    self.finalize_parent_after_transition(
                        &ctx,
                        parent,
                        last_persist_errors,
                        next_persist_retry_at,
                    );
                    if parent.status == SmartOrderStatus::Active {
                        if !is_deferred_startup {
                            if let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() {
                                resumed_insts.push(inst_id);
                            }
                            resumed_ids.push(parent.parent_id.clone());
                        }
                    } else if parent.status.is_terminal() {
                        remove_awaiting_startup_reconcile_fields(
                            awaiting_startup_reconcile,
                            last_deferred_recovery_error,
                            next_deferred_recovery_retry_at,
                            &parent.parent_id,
                        );
                        if let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() {
                            terminal_insts.push(inst_id);
                        }
                    }
                }
            }
        }
        for inst_id in resumed_insts {
            self.ensure_quote_subscription(inst_id);
        }
        for id in resumed_ids {
            self.step_single_parent(&id, now_ms);
        }
        for inst_id in terminal_insts {
            self.maybe_unpin_unused_quotes(inst_id);
        }
        self.wake_driver.notify_one();
        self.state_notify.notify_waiters();
    }

    /// Synchronizes an operator's winning `resume` onto parents still parked in
    /// `awaiting_startup_reconcile` (`Paused -> Active`) WITHOUT touching or stepping any live
    /// (non-parked) parent, allocating risk, or dispatching venue orders.
    pub(crate) fn on_resume_parked_only(&self) {
        let Ok(ctx) = self.current_ctx() else {
            return;
        };
        let now_ms = self.now_ms();
        let mut terminal_insts = Vec::new();
        {
            let mut st = self.state.borrow_mut();
            let ManagerState {
                parents,
                awaiting_startup_reconcile,
                fenced_instances,
                last_persist_errors,
                next_persist_retry_at,
                last_deferred_recovery_error,
                next_deferred_recovery_retry_at,
                ..
            } = &mut *st;
            for parent in parents.values_mut() {
                if !awaiting_startup_reconcile.contains(&parent.parent_id) {
                    continue;
                }
                if let Some(owner_sid) = parent.owner_strategy_id.as_deref()
                    && (fenced_instances.contains(&(
                        owner_sid.to_owned(),
                        parent.owner_epoch,
                        parent.run_epoch,
                    )) || !ctx.is_strategy_instance_active_unfrozen(
                        StrategyId::from(owner_sid),
                        parent.owner_epoch,
                        parent.run_epoch,
                    ))
                {
                    continue;
                }
                if parent.resume(now_ms) {
                    self.finalize_parent_after_transition(
                        &ctx,
                        parent,
                        last_persist_errors,
                        next_persist_retry_at,
                    );
                    if parent.status.is_terminal() {
                        remove_awaiting_startup_reconcile_fields(
                            awaiting_startup_reconcile,
                            last_deferred_recovery_error,
                            next_deferred_recovery_retry_at,
                            &parent.parent_id,
                        );
                        if let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() {
                            terminal_insts.push(inst_id);
                        }
                    }
                }
            }
        }
        for inst_id in terminal_insts {
            self.maybe_unpin_unused_quotes(inst_id);
        }
        self.state_notify.notify_waiters();
    }

    pub(crate) fn wake_driver_for_pending_resume(&self) {
        self.wake_driver.notify_one();
    }

    fn complete_pending_resume_if_ready(&self) {
        if let Ok(ctx) = self.current_ctx() {
            let _ = ctx.complete_pending_resume_if_ready();
        }
    }

    /// Startup recovery invoked after live `connect` reaches `NodeState::Running`, startup
    /// reconciliation has populated `Cache`, and staged risk limits have been committed.
    ///
    /// - Fails closed (pausing opening orders and returning `Err`) if reading persisted smart
    ///   orders or order intents from SQLite fails.
    /// - If `owner_epoch` advanced (e.g. after DB restore), or account is paused/latched, or
    ///   `nuke` / restore reconciliation is active -> transitions recovered parents fail-closed to
    ///   `Halted` (zero slices emitted!).
    /// - Reconciles any persisted `active_child_id` (including offline partial fills) against
    ///   `Cache` and `order_intents` before rescheduling or restoring risk reservations (never
    ///   double-submitting or double-counting open venue orders!).
    /// - For `LocalTwap`: reschedules remaining slices strictly forward over remaining time with
    ///   ZERO burst catch-up (or marks `Expired` if past deadline).
    /// - Under `max_market_exposure`, never uses a synthetic `$1` fallback price when no
    ///   authoritative positive price is available; halts the recovered parent fail-closed.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if loading persisted smart orders or order intents from SQLite
    /// fails.
    pub async fn recover_from_db(&self) -> Result<(), CommandError> {
        let Ok(ctx) = self.current_ctx() else {
            return Ok(());
        };
        let Some(db) = ctx.intent_db.clone() else {
            return Ok(());
        };
        let use_readonly = ctx.is_blocking_db_op_in_flight();
        let rows_res = if use_readonly {
            db.load_active_smart_order_parents_readonly()
        } else {
            db.load_active_smart_order_parents()
        };
        let rows = match rows_res {
            Ok(rows) => rows,
            Err(err) => {
                let _ = ctx.set_risk_paused_async(true).await;
                eprintln!(
                    "velod smart_order_manager: failed to load active smart orders on startup: {err}"
                );
                return Err(CommandError::new(
                    "algo_recovery_failed",
                    format!("Failed to load active smart orders on startup: {err}"),
                ));
            }
        };
        if rows.is_empty() {
            return Ok(());
        }

        let intents_res = if use_readonly || ctx.is_blocking_db_op_in_flight() {
            db.list_order_intents_readonly()
        } else {
            db.list_order_intents()
        };
        let pending_intent_cids: HashSet<ClientOrderId> = match intents_res {
            Ok(rows) => rows.into_iter().map(|row| row.client_order_id).collect(),
            Err(err) => {
                let _ = ctx.set_risk_paused_async(true).await;
                eprintln!(
                    "velod smart_order_manager: failed to load order intents on startup: {err}"
                );
                return Err(CommandError::new(
                    "algo_recovery_failed",
                    format!("Failed to load order intents during smart-order recovery: {err}"),
                ));
            }
        };

        let now_ms = self.now_ms();
        let current_owner_epoch = ctx.owner_epoch();
        let settings = ctx.risk_gate.settings();
        let has_in_flight_halt = ctx.risk_gate.has_in_flight_halt();
        // Hard startup halt conditions (paused / nuke / post-restore reconcile) MUST halt & cancel
        // immediately. Transient startup reconciliation (`account_reconcile_blocking()` without a
        // hard halt) parks eligible active opening parents in-memory without halting them or
        // canceling resting children until `complete_deferred_startup_recovery` runs on `Ready`.
        let hard_account_halt = settings.paused
            || ctx.is_nuke_in_progress()
            || ctx.risk_gate.restored_reconcile_required();
        let transient_startup_reconcile =
            !hard_account_halt && ctx.risk_gate.account_reconcile_blocking();
        let mut deferred_for_in_flight_halt = false;

        let mut active_to_subscribe = Vec::new();
        let mut active_to_step = Vec::new();
        let mut cancels_to_redrive: Vec<(String, InstrumentId, String)> = Vec::new();

        for row in rows {
            if self.state.borrow().parents.contains_key(&row.parent_id) {
                continue;
            }
            let mut parent = match persisted_to_parent(&row) {
                Ok(p) => p,
                Err(err) => {
                    let mut failed_row = row;
                    failed_row.status = SmartOrderStatus::Failed.as_str().to_owned();
                    failed_row.updated_at_ms = now_ms;
                    let _ = db.enqueue_upsert_smart_order_parent(&failed_row);
                    eprintln!(
                        "velod smart_order_manager: corrupt state_json for {}: {err}",
                        failed_row.parent_id
                    );
                    continue;
                }
            };
            let loaded_rev = self.bump_parent_revision(&parent.parent_id);
            self.remember_committed_parent_at_rev(&parent, loaded_rev);

            // 1. Fail-closed epoch / pause / restore / nuke / strategy-owner check for non-halted
            //    parents. Do NOT `continue` early — any parent newly halted here MUST flow through
            //    the unified `Halted` child reconciliation & cancel-redrive path below on this SAME
            //    startup so known open children are never left resting on the venue!
            //
            //    Strategy-owned smart orders (`owner_strategy_id.is_some()`) NEVER auto-resume
            //    across daemon restarts:
            //    - Under transient/slow startup snapshots, park safely in `awaiting_startup_reconcile`
            //      first without emitting any new children, then converge cleanly in
            //      `complete_deferred_startup_recovery`.
            //    - Once snapshot reconciliation is ready, `Active`/`Paused` strategy parents halt
            //      and cancel any open child; `Canceling` strategy parents continue cancel
            //      reconciliation until child terminal confirmation.
            let mut newly_halted = false;
            if parent.status != SmartOrderStatus::Halted {
                if parent.owner_epoch != current_owner_epoch {
                    let reason = format!(
                        "Halted on startup: owner_epoch advanced ({} -> {})",
                        parent.owner_epoch, current_owner_epoch
                    );
                    let _ = parent.halt(now_ms, reason);
                    newly_halted = true;
                } else if hard_account_halt && (!parent.reduce_only || ctx.is_nuke_in_progress()) {
                    let reason = if ctx.is_nuke_in_progress() {
                        "Halted on startup: emergency nuke in progress".to_owned()
                    } else if ctx.risk_gate.restored_reconcile_required() {
                        "Halted on startup: post-restore reconciliation required".to_owned()
                    } else {
                        "Halted on startup: account is paused/latched".to_owned()
                    };
                    let _ = parent.halt(now_ms, reason);
                    newly_halted = true;
                } else if parent.is_strategy_owned()
                    && !transient_startup_reconcile
                    && parent.status != SmartOrderStatus::Canceling
                {
                    let _ = parent.halt(
                        now_ms,
                        "Halted on startup: strategy-owned smart orders do not auto-resume across restarts",
                    );
                    newly_halted = true;
                }
            }

            // 2. Unified `Halted` reconciliation & cancel-redrive path (covers BOTH persisted
            //    `Halted` parents with an in-flight child AND parents newly halted above on this
            //    startup!). A `Halted` parent never submits new orders; it only reconciles/cancels
            //    any leftover active child and persists its clean terminal state.
            if parent.status == SmartOrderStatus::Halted {
                self.reconcile_halted_parent_on_recovery(
                    &ctx,
                    parent,
                    newly_halted,
                    transient_startup_reconcile,
                    &pending_intent_cids,
                    now_ms,
                    &mut cancels_to_redrive,
                );
                continue;
            }

            let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() else {
                let _ = parent.halt(now_ms, "Invalid instrument_id on startup recovery");
                let mut st = self.state.borrow_mut();
                let ManagerState {
                    parents,
                    last_persist_errors,
                    next_persist_retry_at,
                    ..
                } = &mut *st;
                self.finalize_parent_after_transition(
                    &ctx,
                    &parent,
                    last_persist_errors,
                    next_persist_retry_at,
                );
                parents.insert(parent.parent_id.clone(), parent);
                continue;
            };

            let live_quote_px = ctx
                .cache
                .borrow()
                .quote(&inst_id)
                .map(|q| match parent.side {
                    OrderSide::Buy => q.ask_price.as_decimal(),
                    OrderSide::Sell => q.bid_price.as_decimal(),
                })
                .filter(|p| *p > Decimal::ZERO);

            // 2. Reconcile any in-flight active child order (including offline partial fills)
            //    against Cache & order_intents so we NEVER double-submit an already-dispatched slice!
            let mut recovered_open_child: Option<(
                ClientOrderId,
                Decimal,
                Decimal,
                ParentChildValuation,
            )> = None;
            let mut recovered_open_cid_str: Option<String> = None;
            let mut deferred_missing_child: Option<(ClientOrderId, Option<ParentChildValuation>)> =
                None;
            let mut open_order_px: Option<Decimal> = None;
            if let Some(active_cid_str) = parent.active_child_id.clone() {
                let active_cid = ClientOrderId::from(active_cid_str.as_str());
                let cache_order = {
                    let cache = ctx.cache.borrow();
                    cache.order(&active_cid).map(|o| {
                        (
                            o.status(),
                            o.is_closed(),
                            o.filled_qty().as_decimal(),
                            o.leaves_qty().as_decimal(),
                            o.price().map(|p| p.as_decimal()),
                        )
                    })
                };
                match cache_order {
                    Some((status, is_closed, filled_qty, leaves_qty, px)) => {
                        if is_closed {
                            let ev = match status {
                                OrderStatus::Filled => ChildOrderEvent::Filled {
                                    client_order_id: active_cid_str,
                                    cum_filled_qty: filled_qty,
                                    is_closed: true,
                                },
                                OrderStatus::Expired => ChildOrderEvent::Expired {
                                    client_order_id: active_cid_str,
                                    cum_filled_qty: filled_qty,
                                },
                                OrderStatus::Rejected => ChildOrderEvent::Rejected {
                                    client_order_id: active_cid_str,
                                    cum_filled_qty: filled_qty,
                                    reason: "Rejected prior to restart".into(),
                                },
                                OrderStatus::Denied => ChildOrderEvent::Denied {
                                    client_order_id: active_cid_str,
                                    reason: "Denied prior to restart".into(),
                                },
                                _ => ChildOrderEvent::Canceled {
                                    client_order_id: active_cid_str,
                                    cum_filled_qty: filled_qty,
                                    reason: None,
                                },
                            };
                            // Pure recovery reconciliation: NEVER invoke `on_tick` or install a
                            // phantom follow-up child before LocalTwap rescheduling & risk restore!
                            parent.reconcile_recovered_child_event(ev, now_ms);
                        } else {
                            // Clear any stale pre-crash `awaiting_cancel_confirm` flag so an
                            // active Chase re-evaluates cleanly and a `Canceling` parent re-drives
                            // its cancel to the venue below.
                            parent.awaiting_cancel_confirm = false;
                            // Reconcile offline partial fills BEFORE rescheduling and risk recovery.
                            if filled_qty > parent.active_child_filled_qty {
                                parent.reconcile_recovered_child_event(
                                    ChildOrderEvent::Filled {
                                        client_order_id: active_cid_str.clone(),
                                        cum_filled_qty: filled_qty,
                                        is_closed: false,
                                    },
                                    now_ms,
                                );
                            }
                            recovered_open_cid_str = Some(active_cid_str.clone());
                            open_order_px = px.filter(|p| *p > Decimal::ZERO);
                            let open_known_px = open_order_px
                                .or(parent.active_child_price)
                                .or(parent.price_bound)
                                .filter(|p| *p > Decimal::ZERO);
                            let open_ref_px = open_known_px
                                .or(live_quote_px)
                                .filter(|p| *p > Decimal::ZERO);
                            let open_valuation =
                                child_valuation_from_price(open_known_px, leaves_qty);
                            if !parent.reduce_only
                                && !transient_startup_reconcile
                                && settings.max_market_exposure.is_some()
                                && open_ref_px.is_none()
                            {
                                let _ = parent.halt(
                                    now_ms,
                                    format!(
                                        "Halted on startup: missing authoritative price for open child {active_cid_str} under max_market_exposure"
                                    ),
                                );
                                if leaves_qty > Decimal::ZERO {
                                    ctx.risk_gate.restore_closing_parent_child(
                                        &parent.parent_id,
                                        inst_id,
                                        active_cid,
                                        open_valuation,
                                    );
                                }
                            } else if leaves_qty > Decimal::ZERO {
                                let px_for_notional = open_ref_px.unwrap_or(Decimal::ONE);
                                recovered_open_child = Some((
                                    active_cid,
                                    leaves_qty,
                                    leaves_qty * px_for_notional,
                                    open_valuation,
                                ));
                            }
                        }
                    }
                    None => {
                        if transient_startup_reconcile {
                            // Startup account reconciliation/snapshot is still blocked/incomplete,
                            // so a Cache miss cannot confirm that `active_cid` is absent or
                            // terminal on the venue (especially with a pending intent). Keep the
                            // parent non-resuming & trackable in `awaiting_startup_reconcile` and
                            // `st.children` so deferred startup recovery AND late order events
                            // reconcile it cleanly without prematurely halting it.
                            parent.awaiting_cancel_confirm = false;
                            let pending_val = pending_child_valuation(&parent);
                            deferred_missing_child = Some((active_cid, pending_val));
                        } else if parent.status == SmartOrderStatus::Canceling
                            && !pending_intent_cids.contains(&active_cid)
                        {
                            // Fast-snapshot Cache miss with NO pending intent for a `Canceling`
                            // parent: the child is already absent from the venue, so finish
                            // cleanly as terminal `Canceled` with `active_child_id = None` and
                            // zero leftover `ChildTrack` / driver busy-poll.
                            parent.reconcile_recovered_child_event(
                                ChildOrderEvent::Canceled {
                                    client_order_id: active_cid_str,
                                    cum_filled_qty: parent.active_child_filled_qty,
                                    reason: None,
                                },
                                now_ms,
                            );
                            let mut st = self.state.borrow_mut();
                            let ManagerState {
                                parents,
                                children,
                                last_persist_errors,
                                next_persist_retry_at,
                                ..
                            } = &mut *st;
                            if let Some(track) = children.remove(&active_cid) {
                                let unfilled = (track.allocated_notional - track.filled_notional)
                                    .max(Decimal::ZERO);
                                ctx.risk_gate.settle_parent_child(
                                    &parent.parent_id,
                                    &active_cid,
                                    track.filled_notional,
                                    unfilled,
                                );
                            }
                            self.finalize_parent_after_transition(
                                &ctx,
                                &parent,
                                last_persist_errors,
                                next_persist_retry_at,
                            );
                            parents.insert(parent.parent_id.clone(), parent);
                            continue;
                        } else {
                            let reason = if pending_intent_cids.contains(&active_cid) {
                                format!(
                                    "Halted on startup: active child {active_cid_str} is still unconfirmed in order_intents"
                                )
                            } else {
                                format!(
                                    "Halted on startup: active child {active_cid_str} state unknown after restart"
                                )
                            };
                            let _ = parent.halt(now_ms, reason);
                            self.reconcile_halted_parent_on_recovery(
                                &ctx,
                                parent,
                                true,
                                false,
                                &pending_intent_cids,
                                now_ms,
                                &mut cancels_to_redrive,
                            );
                            continue;
                        }
                    }
                }
            }

            let defer_for_in_flight_halt = !hard_account_halt
                && has_in_flight_halt
                && !parent.reduce_only
                && !parent.is_strategy_owned()
                && parent.status == SmartOrderStatus::Active;
            let defer_opening_restore = (transient_startup_reconcile
                && ((parent.status == SmartOrderStatus::Active && !parent.reduce_only)
                    || (parent.is_strategy_owned() && parent.status.is_active())
                    || (deferred_missing_child.is_some() && parent.status.is_active())))
                || defer_for_in_flight_halt;
            if defer_for_in_flight_halt && !transient_startup_reconcile {
                deferred_for_in_flight_halt = true;
            }

            // 3. Restart-safe LocalTwap rescheduling (ZERO burst catch-up + past-deadline expiry).
            //    When transient startup reconciliation is still in flight for an opening parent,
            //    defer rescheduling until `complete_deferred_startup_recovery` runs on `Ready`.
            if !defer_opening_restore
                && !parent.is_strategy_owned()
                && parent.kind == SmartOrderKind::LocalTwap
                && parent.status == SmartOrderStatus::Active
            {
                parent.reschedule_local_twap_on_restart(now_ms);
            }

            // 4. Restore remaining opening budget in RiskAdmissionGate without double-counting an
            //    already-open Cache child or consuming submit rate-limit tokens.
            //    - When parked in `awaiting_startup_reconcile` (`defer_opening_restore`), install a
            //      conservative temporary reservation for EVERY non-`reduce_only` parent (manual
            //      `Active`/`Paused`, `Canceling`, and strategy-owned alike) so exposure stays
            //      enforced even if deferred SQLite recovery transiently fails after account `Ready`.
            //    - For `Canceling` parents (including cancel-interrupted strategy parents), ONLY
            //      restore the open child's closing reservation so it releases strictly once when
            //      the open child reaches terminal state!
            if defer_opening_restore && parent.status.is_active() && !parent.reduce_only {
                let deferred_active =
                    !parent.is_strategy_owned() && parent.status != SmartOrderStatus::Canceling;
                // Retain EVERY non-closed recovered child (absent from `Cache`, `UnpricedQty`, AND
                // priced `Submitted`/`Accepted` orders in `Cache`). Reloaded persisted intents
                // hydrate into `Cache` in `Submitted` state (`is_open() == false`,
                // `is_closed() == false`), so they are NOT in `Cache::orders_open()` yet; once an
                // order enters `Cache::orders_open()`, `RiskAdmissionGate::parent_reservation_exposure`
                // deduplicates it via `active_cids` so exposure is never double-counted.
                let child_arg = deferred_missing_child
                    .and_then(|(cid, val)| val.map(|v| (cid, v)))
                    .or_else(|| recovered_open_child.map(|(cid, _, _, val)| (cid, val)));
                let child_leaves = if let Some((_, leaves, _, _)) = recovered_open_child {
                    leaves
                } else if deferred_missing_child.is_some() {
                    (parent.active_child_qty - parent.active_child_filled_qty).max(Decimal::ZERO)
                } else {
                    Decimal::ZERO
                };
                let unallocated_qty = (parent.remaining_qty - child_leaves).max(Decimal::ZERO);
                let (unalloc_fixed, unalloc_unpriced) =
                    if deferred_active && unallocated_qty > Decimal::ZERO {
                        match open_order_px
                            .or(parent.active_child_price)
                            .or(parent.price_bound)
                            .filter(|p| *p > Decimal::ZERO)
                        {
                            Some(px) => (unallocated_qty * px, Decimal::ZERO),
                            None => (Decimal::ZERO, unallocated_qty),
                        }
                    } else {
                        (Decimal::ZERO, Decimal::ZERO)
                    };
                if unalloc_fixed > Decimal::ZERO
                    || unalloc_unpriced > Decimal::ZERO
                    || child_arg.is_some()
                {
                    ctx.risk_gate.restore_deferred_parent_reservation(
                        &parent.parent_id,
                        inst_id,
                        deferred_active,
                        unalloc_fixed,
                        unalloc_unpriced,
                        child_arg,
                    );
                }
            } else if !defer_opening_restore
                && parent.status == SmartOrderStatus::Canceling
                && !parent.reduce_only
            {
                if let Some((open_cid, _, _, open_valuation)) = recovered_open_child {
                    ctx.risk_gate.restore_closing_parent_child(
                        &parent.parent_id,
                        inst_id,
                        open_cid,
                        open_valuation,
                    );
                }
            } else if !defer_opening_restore
                && parent.status.is_active()
                && !parent.reduce_only
                && parent.remaining_qty > Decimal::ZERO
            {
                let open_leaves_qty =
                    recovered_open_child.map_or(Decimal::ZERO, |(_, leaves, _, _)| leaves);
                let unallocated_qty = (parent.remaining_qty - open_leaves_qty).max(Decimal::ZERO);
                let authoritative_px = open_order_px
                    .or(parent.active_child_price)
                    .or(parent.price_bound)
                    .or(live_quote_px)
                    .filter(|p| *p > Decimal::ZERO);

                if settings.max_market_exposure.is_some() && authoritative_px.is_none() {
                    let _ = parent.halt(
                        now_ms,
                        "Halted on startup: missing authoritative price for smart-order recovery under max_market_exposure",
                    );
                } else {
                    let effective_ref_px = authoritative_px.unwrap_or(Decimal::ONE);
                    let unallocated_notional = unallocated_qty * effective_ref_px;
                    let open_child_arg =
                        recovered_open_child.map(|(cid, _, notional, _)| (cid, notional));
                    if unallocated_notional > Decimal::ZERO || open_child_arg.is_some() {
                        let restore_res = {
                            let cache = ctx.cache.borrow();
                            ctx.risk_gate.restore_parent_algo(
                                &parent.parent_id,
                                inst_id,
                                unallocated_notional,
                                open_child_arg,
                                &cache,
                                Some(effective_ref_px),
                            )
                        };
                        if let Err(err) = restore_res {
                            let _ = parent.halt(
                                now_ms,
                                format!(
                                    "Halted on startup: risk reservation rejected ({})",
                                    err.message
                                ),
                            );
                            if let Some((open_cid, _, _, open_valuation)) = recovered_open_child {
                                ctx.risk_gate.restore_closing_parent_child(
                                    &parent.parent_id,
                                    inst_id,
                                    open_cid,
                                    open_valuation,
                                );
                            }
                        }
                    }
                }
            }

            let parent_id = parent.parent_id.clone();
            let redrive_cancel_cid = if let Some(cid_str) = recovered_open_cid_str.clone()
                && matches!(
                    parent.status,
                    SmartOrderStatus::Canceling | SmartOrderStatus::Halted
                ) {
                parent.awaiting_cancel_confirm = true;
                Some(cid_str)
            } else {
                None
            };

            let should_run = parent.status == SmartOrderStatus::Active
                && !defer_opening_restore
                && !parent.is_strategy_owned();
            {
                let mut st = self.state.borrow_mut();
                let ManagerState {
                    parents,
                    children,
                    awaiting_startup_reconcile,
                    last_persist_errors,
                    next_persist_retry_at,
                    ..
                } = &mut *st;
                if !defer_opening_restore || parent.status.is_terminal() {
                    self.finalize_parent_after_transition(
                        &ctx,
                        &parent,
                        last_persist_errors,
                        next_persist_retry_at,
                    );
                }
                if defer_opening_restore && parent.status.is_active() {
                    awaiting_startup_reconcile.insert(parent_id.clone());
                }
                let has_deferred_child_reservation = !parent.reduce_only
                    && parent.status.is_active()
                    && (deferred_missing_child.is_some_and(|(_, val)| val.is_some())
                        || recovered_open_child.is_some());
                let open_child_entry = recovered_open_child
                    .map(|(cid, _, notional, val)| {
                        (
                            cid,
                            if defer_opening_restore {
                                valuation_fixed_notional(val)
                            } else {
                                notional
                            },
                        )
                    })
                    .or_else(|| {
                        recovered_open_cid_str
                            .as_deref()
                            .map(|cid_str| (ClientOrderId::from(cid_str), Decimal::ZERO))
                    })
                    .or_else(|| {
                        deferred_missing_child.map(|(cid, val)| {
                            (cid, val.map_or(Decimal::ZERO, valuation_fixed_notional))
                        })
                    });
                if let Some((open_cid, open_notional)) = open_child_entry
                    && (parent.status.is_active() || redrive_cancel_cid.is_some())
                {
                    children.insert(
                        open_cid,
                        ChildTrack {
                            parent_id: parent_id.clone(),
                            allocated_notional: if parent.reduce_only
                                || (!parent.status.is_active() && !has_deferred_child_reservation)
                                || (defer_opening_restore && !has_deferred_child_reservation)
                            {
                                Decimal::ZERO
                            } else {
                                open_notional
                            },
                            filled_notional: Decimal::ZERO,
                        },
                    );
                } else if parent.status == SmartOrderStatus::Halted
                    && let Some(active_cid_str) = parent.active_child_id.as_deref()
                {
                    children
                        .entry(ClientOrderId::from(active_cid_str))
                        .or_insert(ChildTrack {
                            parent_id: parent_id.clone(),
                            allocated_notional: Decimal::ZERO,
                            filled_notional: Decimal::ZERO,
                        });
                }
                parents.insert(parent_id.clone(), parent);
            }
            if let Some(cid_str) = redrive_cancel_cid {
                cancels_to_redrive.push((parent_id.clone(), inst_id, cid_str));
            }
            if should_run {
                active_to_subscribe.push(inst_id);
                active_to_step.push(parent_id);
            } else if defer_opening_restore
                && (recovered_open_cid_str.is_some() || deferred_missing_child.is_some())
            {
                active_to_subscribe.push(inst_id);
            }
        }

        if deferred_for_in_flight_halt {
            let mut st = self.state.borrow_mut();
            if !st.awaiting_startup_reconcile.is_empty()
                && st.next_deferred_recovery_retry_at.is_none()
            {
                st.next_deferred_recovery_retry_at =
                    Some(Instant::now() + Duration::from_millis(10));
            }
        }
        for inst_id in active_to_subscribe {
            self.ensure_quote_subscription(inst_id);
        }
        for (parent_id, inst_id, cid_str) in cancels_to_redrive {
            self.execute_actions(
                &ctx,
                &parent_id,
                inst_id,
                vec![SmartOrderAction::CancelChild {
                    client_order_id: cid_str,
                }],
                now_ms,
            );
        }
        for parent_id in active_to_step {
            self.step_single_parent(&parent_id, now_ms);
        }
        self.wake_driver.notify_one();
        self.state_notify.notify_waiters();
        Ok(())
    }

    /// Completes startup recovery for opening smart-order parents that were parked in
    /// `awaiting_startup_reconcile` while transient startup account reconciliation was in flight.
    ///
    /// Invoked automatically by [`LiveNodeContext`] once account reconciliation succeeds cleanly
    /// and clears `account_reconcile_blocking()`, and retried automatically by the driver loop if
    /// reading `order_intents` from SQLite fails transiently.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] if reading `order_intents` from SQLite fails. On error, all parked
    /// parents remain in `awaiting_startup_reconcile`, all child tracking entries and restored risk
    /// reservations remain intact, zero fake `Canceled` events are synthesized, and an automatic
    /// driver retry is armed.
    pub fn complete_deferred_startup_recovery(
        &self,
        ctx: &LiveNodeContext,
    ) -> Result<(), CommandError> {
        {
            let mut st = self.state.borrow_mut();
            if st.awaiting_startup_reconcile.is_empty() {
                st.clear_deferred_recovery_error_if_empty();
                return Ok(());
            }
        }

        // Read `order_intents` strictly BEFORE draining `awaiting_startup_reconcile` so a SQLite
        // read failure is NEVER mistaken for "no pending intent" (which would synthesize a fake
        // `Canceled`, drop child tracking, and prematurely release restored closing reservations).
        let pending_intent_cids: HashSet<ClientOrderId> = match ctx.intent_db.as_ref() {
            Some(db) => {
                let rows_res = if ctx.is_blocking_db_op_in_flight() {
                    db.list_order_intents_readonly()
                } else {
                    db.list_order_intents()
                };
                match rows_res {
                    Ok(rows) => rows.into_iter().map(|r| r.client_order_id).collect(),
                    Err(err) => {
                        let msg = format!(
                            "Failed to load pending order_intents during deferred smart-order startup recovery: {err}"
                        );
                        eprintln!("velod smart_order_manager: {msg}");
                        {
                            let mut st = self.state.borrow_mut();
                            st.last_deferred_recovery_error = Some(msg.clone());
                            st.deferred_recovery_error_count =
                                st.deferred_recovery_error_count.saturating_add(1);
                            st.next_deferred_recovery_retry_at = Some(
                                Instant::now() + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS),
                            );
                        }
                        self.wake_driver.notify_one();
                        self.state_notify.notify_waiters();
                        return Err(CommandError::new("algo_recovery_failed", msg));
                    }
                }
            }
            None => HashSet::new(),
        };

        let deferred_ids: Vec<String> = {
            let mut st = self.state.borrow_mut();
            st.last_deferred_recovery_error = None;
            st.next_deferred_recovery_retry_at = None;
            if st.awaiting_startup_reconcile.is_empty() {
                return Ok(());
            }
            st.awaiting_startup_reconcile.drain().collect()
        };

        let now_ms = self.now_ms();
        let current_owner_epoch = ctx.owner_epoch();
        let settings = ctx.risk_gate.settings();
        let has_in_flight_halt = ctx.risk_gate.has_in_flight_halt();
        let active_nuke_latch = ctx
            .nuke_state
            .latest_report()
            .is_some_and(|report| report.latched);
        let hard_account_halt = ctx.is_nuke_in_progress()
            || ctx.risk_gate.restored_reconcile_required()
            || active_nuke_latch;
        let reversible_operator_pause =
            (settings.paused || has_in_flight_halt) && !hard_account_halt;
        let mut deferred_for_in_flight_halt = false;

        let mut active_to_subscribe = Vec::new();
        let mut active_to_step = Vec::new();
        let mut cancels_to_redrive: Vec<(String, InstrumentId, String)> = Vec::new();

        for parent_id in deferred_ids {
            let Some(mut parent) = self.state.borrow_mut().parents.remove(&parent_id) else {
                continue;
            };
            if parent.status.is_terminal() {
                if parent.status == SmartOrderStatus::Halted && parent.active_child_id.is_some() {
                    self.reconcile_halted_parent_on_recovery(
                        ctx,
                        parent,
                        false,
                        false,
                        &pending_intent_cids,
                        now_ms,
                        &mut cancels_to_redrive,
                    );
                } else {
                    self.state.borrow_mut().parents.insert(parent_id, parent);
                }
                continue;
            }
            if parent.status == SmartOrderStatus::Canceling {
                // `Canceling` parent (manual or strategy-owned) parked during slow/incomplete
                // startup snapshot: reconcile its open/closed/absent child cleanly without ever
                // auto-resuming.
                let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() else {
                    let _ =
                        parent.halt(now_ms, "Invalid instrument_id after startup reconciliation");
                    self.reconcile_halted_parent_on_recovery(
                        ctx,
                        parent,
                        true,
                        false,
                        &pending_intent_cids,
                        now_ms,
                        &mut cancels_to_redrive,
                    );
                    continue;
                };
                let mut redrive_cid: Option<(ClientOrderId, String, Decimal)> = None;
                let mut pending_missing_notional: Option<Decimal> = None;
                if let Some(active_cid_str) = parent.active_child_id.clone() {
                    let active_cid = ClientOrderId::from(active_cid_str.as_str());
                    let cache_order = {
                        let cache = ctx.cache.borrow();
                        cache.order(&active_cid).map(|o| {
                            (
                                o.status(),
                                o.is_closed(),
                                o.filled_qty().as_decimal(),
                                o.leaves_qty().as_decimal(),
                                o.price().map(|p| p.as_decimal()),
                            )
                        })
                    };
                    match cache_order {
                        Some((status, true, filled_qty, _, _)) => {
                            let ev = match status {
                                OrderStatus::Filled => ChildOrderEvent::Filled {
                                    client_order_id: active_cid_str,
                                    cum_filled_qty: filled_qty,
                                    is_closed: true,
                                },
                                OrderStatus::Expired => ChildOrderEvent::Expired {
                                    client_order_id: active_cid_str,
                                    cum_filled_qty: filled_qty,
                                },
                                OrderStatus::Rejected => ChildOrderEvent::Rejected {
                                    client_order_id: active_cid_str,
                                    cum_filled_qty: filled_qty,
                                    reason: "Rejected during startup reconciliation".into(),
                                },
                                OrderStatus::Denied => ChildOrderEvent::Denied {
                                    client_order_id: active_cid_str,
                                    reason: "Denied during startup reconciliation".into(),
                                },
                                _ => ChildOrderEvent::Canceled {
                                    client_order_id: active_cid_str,
                                    cum_filled_qty: filled_qty,
                                    reason: None,
                                },
                            };
                            if let Some(track) =
                                self.state.borrow_mut().children.remove(&active_cid)
                            {
                                let unfilled = (track.allocated_notional - track.filled_notional)
                                    .max(Decimal::ZERO);
                                ctx.risk_gate.settle_parent_child(
                                    &parent_id,
                                    &active_cid,
                                    track.filled_notional,
                                    unfilled,
                                );
                            }
                            parent.reconcile_recovered_child_event(ev, now_ms);
                        }
                        Some((_, false, filled_qty, leaves_qty, px)) => {
                            parent.awaiting_cancel_confirm = false;
                            if filled_qty > parent.active_child_filled_qty {
                                parent.reconcile_recovered_child_event(
                                    ChildOrderEvent::Filled {
                                        client_order_id: active_cid_str.clone(),
                                        cum_filled_qty: filled_qty,
                                        is_closed: false,
                                    },
                                    now_ms,
                                );
                            }
                            parent.awaiting_cancel_confirm = true;
                            let open_valuation = child_valuation_from_price(
                                px.or(parent.active_child_price).or(parent.price_bound),
                                leaves_qty,
                            );
                            let open_notional = valuation_fixed_notional(open_valuation);
                            if !parent.reduce_only && leaves_qty > Decimal::ZERO {
                                ctx.risk_gate.restore_closing_parent_child(
                                    &parent.parent_id,
                                    inst_id,
                                    active_cid,
                                    open_valuation,
                                );
                            }
                            redrive_cid = Some((active_cid, active_cid_str, open_notional));
                        }
                        None => {
                            if pending_intent_cids.contains(&active_cid) {
                                let _ = parent.halt(
                                    now_ms,
                                    format!(
                                        "Halted after startup reconciliation: canceling child {active_cid_str} is still unconfirmed in order_intents"
                                    ),
                                );
                                // No `CancelChild` was dispatched (child is absent from Cache);
                                // keep `awaiting_cancel_confirm = false` so late `OrderAccepted`
                                // or later Cache population automatically dispatches one cancel.
                                parent.awaiting_cancel_confirm = false;
                                let pending_notional =
                                    if let Some(valuation) = pending_child_valuation(&parent) {
                                        ctx.risk_gate.restore_closing_parent_child(
                                            &parent.parent_id,
                                            inst_id,
                                            active_cid,
                                            valuation,
                                        );
                                        valuation_fixed_notional(valuation)
                                    } else {
                                        Decimal::ZERO
                                    };
                                pending_missing_notional = Some(pending_notional);
                            } else {
                                if let Some(track) =
                                    self.state.borrow_mut().children.remove(&active_cid)
                                {
                                    let unfilled = (track.allocated_notional
                                        - track.filled_notional)
                                        .max(Decimal::ZERO);
                                    ctx.risk_gate.settle_parent_child(
                                        &parent_id,
                                        &active_cid,
                                        track.filled_notional,
                                        unfilled,
                                    );
                                }
                                parent.reconcile_recovered_child_event(
                                    ChildOrderEvent::Canceled {
                                        client_order_id: active_cid_str,
                                        cum_filled_qty: parent.active_child_filled_qty,
                                        reason: None,
                                    },
                                    now_ms,
                                );
                            }
                        }
                    }
                }
                {
                    let mut st = self.state.borrow_mut();
                    let ManagerState {
                        parents,
                        children,
                        last_persist_errors,
                        next_persist_retry_at,
                        ..
                    } = &mut *st;
                    self.finalize_parent_after_transition(
                        ctx,
                        &parent,
                        last_persist_errors,
                        next_persist_retry_at,
                    );
                    if let Some((active_cid, active_cid_str, open_notional)) = redrive_cid {
                        children.insert(
                            active_cid,
                            ChildTrack {
                                parent_id: parent_id.clone(),
                                allocated_notional: if parent.reduce_only {
                                    Decimal::ZERO
                                } else {
                                    open_notional
                                },
                                filled_notional: Decimal::ZERO,
                            },
                        );
                        cancels_to_redrive.push((parent_id.clone(), inst_id, active_cid_str));
                    } else if let Some(active_cid_str) = parent.active_child_id.as_deref() {
                        let pending_notional = pending_missing_notional.unwrap_or(Decimal::ZERO);
                        let track = children
                            .entry(ClientOrderId::from(active_cid_str))
                            .or_insert(ChildTrack {
                                parent_id: parent_id.clone(),
                                allocated_notional: pending_notional,
                                filled_notional: Decimal::ZERO,
                            });
                        if !parent.reduce_only && track.allocated_notional <= Decimal::ZERO {
                            track.allocated_notional = pending_notional;
                        }
                    }
                    parents.insert(parent_id, parent);
                }
                continue;
            }
            if parent.is_strategy_owned() {
                let _ = parent.halt(
                    now_ms,
                    "Halted after startup reconciliation: strategy-owned smart orders do not auto-resume across restarts",
                );
                self.reconcile_halted_parent_on_recovery(
                    ctx,
                    parent,
                    true,
                    false,
                    &pending_intent_cids,
                    now_ms,
                    &mut cancels_to_redrive,
                );
                continue;
            }

            if parent.owner_epoch != current_owner_epoch {
                let reason = format!(
                    "Halted after startup reconciliation: owner_epoch advanced ({} -> {})",
                    parent.owner_epoch, current_owner_epoch
                );
                let _ = parent.halt(now_ms, reason);
                self.reconcile_halted_parent_on_recovery(
                    ctx,
                    parent,
                    true,
                    false,
                    &pending_intent_cids,
                    now_ms,
                    &mut cancels_to_redrive,
                );
                continue;
            }

            if hard_account_halt && (!parent.reduce_only || ctx.is_nuke_in_progress()) {
                let reason = if ctx.is_nuke_in_progress() {
                    "Halted after startup reconciliation: emergency nuke in progress".to_owned()
                } else if ctx.risk_gate.restored_reconcile_required() {
                    "Halted after startup reconciliation: post-restore reconciliation required"
                        .to_owned()
                } else {
                    "Halted after startup reconciliation: emergency nuke latch is active".to_owned()
                };
                let _ = parent.halt(now_ms, reason);
                self.reconcile_halted_parent_on_recovery(
                    ctx,
                    parent,
                    true,
                    false,
                    &pending_intent_cids,
                    now_ms,
                    &mut cancels_to_redrive,
                );
                continue;
            }

            if (!parent.reduce_only && reversible_operator_pause)
                || parent.status == SmartOrderStatus::Paused
            {
                // Reversible operator `halt` (committed OR still in flight) without a hard
                // nuke/restore/epoch halt: keep the parent parked (and its resting child
                // untouched) until `halt` commits/applies (pausing cleanly), or `halt`
                // fails/supersedes/drops or `Action::Resume` clears pause state and re-invokes
                // `complete_deferred_startup_recovery`.
                if parent.status == SmartOrderStatus::Active
                    && !parent.reduce_only
                    && !settings.paused
                    && has_in_flight_halt
                {
                    deferred_for_in_flight_halt = true;
                }
                let mut st = self.state.borrow_mut();
                st.awaiting_startup_reconcile.insert(parent_id.clone());
                st.parents.insert(parent_id, parent);
                continue;
            }

            if parent.status != SmartOrderStatus::Active {
                let reason = format!(
                    "Halted after startup reconciliation: unexpected status {:?}",
                    parent.status
                );
                let _ = parent.halt(now_ms, reason);
                self.reconcile_halted_parent_on_recovery(
                    ctx,
                    parent,
                    true,
                    false,
                    &pending_intent_cids,
                    now_ms,
                    &mut cancels_to_redrive,
                );
                continue;
            }

            let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() else {
                let _ = parent.halt(now_ms, "Invalid instrument_id after startup reconciliation");
                self.reconcile_halted_parent_on_recovery(
                    ctx,
                    parent,
                    true,
                    false,
                    &pending_intent_cids,
                    now_ms,
                    &mut cancels_to_redrive,
                );
                continue;
            };

            let live_quote_px = self
                .state
                .borrow()
                .latest_quotes
                .get(&inst_id)
                .copied()
                .or_else(|| ctx.cache.borrow().quote(&inst_id).copied())
                .map(|q| match parent.side {
                    OrderSide::Buy => q.ask_price.as_decimal(),
                    OrderSide::Sell => q.bid_price.as_decimal(),
                })
                .filter(|p| *p > Decimal::ZERO);

            let mut recovered_open_child: Option<(ClientOrderId, Decimal, Decimal)> = None;
            let mut open_order_px: Option<Decimal> = None;
            if let Some(active_cid_str) = parent.active_child_id.clone() {
                let active_cid = ClientOrderId::from(active_cid_str.as_str());
                let cache_order = {
                    let cache = ctx.cache.borrow();
                    cache.order(&active_cid).map(|o| {
                        (
                            o.status(),
                            o.is_closed(),
                            o.filled_qty().as_decimal(),
                            o.leaves_qty().as_decimal(),
                            o.price().map(|p| p.as_decimal()),
                        )
                    })
                };
                match cache_order {
                    Some((status, true, filled_qty, _, _)) => {
                        let ev = match status {
                            OrderStatus::Filled => ChildOrderEvent::Filled {
                                client_order_id: active_cid_str,
                                cum_filled_qty: filled_qty,
                                is_closed: true,
                            },
                            OrderStatus::Expired => ChildOrderEvent::Expired {
                                client_order_id: active_cid_str,
                                cum_filled_qty: filled_qty,
                            },
                            OrderStatus::Rejected => ChildOrderEvent::Rejected {
                                client_order_id: active_cid_str,
                                cum_filled_qty: filled_qty,
                                reason: "Rejected during startup reconciliation".into(),
                            },
                            OrderStatus::Denied => ChildOrderEvent::Denied {
                                client_order_id: active_cid_str,
                                reason: "Denied during startup reconciliation".into(),
                            },
                            _ => ChildOrderEvent::Canceled {
                                client_order_id: active_cid_str,
                                cum_filled_qty: filled_qty,
                                reason: None,
                            },
                        };
                        if let Some(track) = self.state.borrow_mut().children.remove(&active_cid) {
                            let unfilled = (track.allocated_notional - track.filled_notional)
                                .max(Decimal::ZERO);
                            ctx.risk_gate.settle_parent_child(
                                &parent_id,
                                &active_cid,
                                track.filled_notional,
                                unfilled,
                            );
                        }
                        parent.reconcile_recovered_child_event(ev, now_ms);
                    }
                    Some((_, false, filled_qty, leaves_qty, px)) => {
                        if filled_qty > parent.active_child_filled_qty {
                            parent.reconcile_recovered_child_event(
                                ChildOrderEvent::Filled {
                                    client_order_id: active_cid_str.clone(),
                                    cum_filled_qty: filled_qty,
                                    is_closed: false,
                                },
                                now_ms,
                            );
                        }
                        open_order_px = px.filter(|p| *p > Decimal::ZERO);
                        let open_ref_px = open_order_px
                            .or(parent.active_child_price)
                            .or(parent.price_bound)
                            .or(live_quote_px)
                            .filter(|p| *p > Decimal::ZERO);
                        if !parent.reduce_only
                            && settings.max_market_exposure.is_some()
                            && open_ref_px.is_none()
                        {
                            let _ = parent.halt(
                                now_ms,
                                format!(
                                    "Halted after startup reconciliation: missing authoritative price for open child {active_cid_str} under max_market_exposure"
                                ),
                            );
                        } else if leaves_qty > Decimal::ZERO {
                            let px_for_notional = open_ref_px.unwrap_or(Decimal::ONE);
                            recovered_open_child =
                                Some((active_cid, leaves_qty, leaves_qty * px_for_notional));
                        }
                    }
                    None => {
                        let _ = parent.halt(
                            now_ms,
                            format!(
                                "Halted after startup reconciliation: active child {active_cid_str} state unknown"
                            ),
                        );
                    }
                }
            }

            if parent.status == SmartOrderStatus::Halted {
                self.reconcile_halted_parent_on_recovery(
                    ctx,
                    parent,
                    true,
                    false,
                    &pending_intent_cids,
                    now_ms,
                    &mut cancels_to_redrive,
                );
                continue;
            }

            if parent.kind == SmartOrderKind::LocalTwap && parent.status == SmartOrderStatus::Active
            {
                parent.reschedule_local_twap_on_restart(now_ms);
            }

            if parent.status.is_active()
                && !parent.reduce_only
                && parent.remaining_qty > Decimal::ZERO
            {
                let open_leaves_qty =
                    recovered_open_child.map_or(Decimal::ZERO, |(_, leaves, _)| leaves);
                let unallocated_qty = (parent.remaining_qty - open_leaves_qty).max(Decimal::ZERO);
                let authoritative_px = open_order_px
                    .or(parent.active_child_price)
                    .or(parent.price_bound)
                    .or(live_quote_px)
                    .filter(|p| *p > Decimal::ZERO);

                if settings.max_market_exposure.is_some() && authoritative_px.is_none() {
                    let _ = parent.halt(
                        now_ms,
                        "Halted after startup reconciliation: missing authoritative price for smart-order recovery under max_market_exposure",
                    );
                } else {
                    let effective_ref_px = authoritative_px.unwrap_or(Decimal::ONE);
                    let unallocated_notional = unallocated_qty * effective_ref_px;
                    let open_child_arg =
                        recovered_open_child.map(|(cid, _, notional)| (cid, notional));
                    if unallocated_notional > Decimal::ZERO || open_child_arg.is_some() {
                        let restore_res = {
                            let cache = ctx.cache.borrow();
                            ctx.risk_gate.restore_parent_algo(
                                &parent.parent_id,
                                inst_id,
                                unallocated_notional,
                                open_child_arg,
                                &cache,
                                Some(effective_ref_px),
                            )
                        };
                        if let Err(err) = restore_res {
                            if err.code == "risk_paused" && !hard_account_halt {
                                // Defensively never convert a reversible pause or in-flight `halt`
                                // rejection into terminal `Halted` or cancel resting venue orders;
                                // keep the parent parked until pause/halt settles.
                                if !ctx.risk_gate.settings().paused
                                    && ctx.risk_gate.has_in_flight_halt()
                                {
                                    deferred_for_in_flight_halt = true;
                                }
                                let mut st = self.state.borrow_mut();
                                st.awaiting_startup_reconcile.insert(parent_id.clone());
                                st.parents.insert(parent_id, parent);
                                continue;
                            }
                            let _ = parent.halt(
                                now_ms,
                                format!(
                                    "Halted after startup reconciliation: risk reservation rejected ({})",
                                    err.message
                                ),
                            );
                        }
                    }
                }
            }

            if parent.status == SmartOrderStatus::Halted {
                self.reconcile_halted_parent_on_recovery(
                    ctx,
                    parent,
                    true,
                    false,
                    &pending_intent_cids,
                    now_ms,
                    &mut cancels_to_redrive,
                );
                continue;
            }

            let should_run = parent.status == SmartOrderStatus::Active;
            {
                let mut st = self.state.borrow_mut();
                let ManagerState {
                    parents,
                    children,
                    last_persist_errors,
                    next_persist_retry_at,
                    ..
                } = &mut *st;
                self.finalize_parent_after_transition(
                    ctx,
                    &parent,
                    last_persist_errors,
                    next_persist_retry_at,
                );
                if let Some((open_cid, _, open_notional)) = recovered_open_child
                    && parent.status.is_active()
                {
                    children.insert(
                        open_cid,
                        ChildTrack {
                            parent_id: parent_id.clone(),
                            allocated_notional: if parent.reduce_only {
                                Decimal::ZERO
                            } else {
                                open_notional
                            },
                            filled_notional: Decimal::ZERO,
                        },
                    );
                }
                parents.insert(parent_id.clone(), parent);
            }
            if should_run {
                active_to_subscribe.push(inst_id);
                active_to_step.push(parent_id);
            }
        }

        if deferred_for_in_flight_halt {
            let mut st = self.state.borrow_mut();
            if !st.awaiting_startup_reconcile.is_empty()
                && st.next_deferred_recovery_retry_at.is_none()
            {
                st.next_deferred_recovery_retry_at =
                    Some(Instant::now() + Duration::from_millis(10));
            }
        }
        for inst_id in active_to_subscribe {
            self.ensure_quote_subscription(inst_id);
        }
        for (parent_id, inst_id, cid_str) in cancels_to_redrive {
            self.execute_actions(
                ctx,
                &parent_id,
                inst_id,
                vec![SmartOrderAction::CancelChild {
                    client_order_id: cid_str,
                }],
                now_ms,
            );
        }
        for parent_id in active_to_step {
            self.step_single_parent(&parent_id, now_ms);
        }
        self.wake_driver.notify_one();
        self.state_notify.notify_waiters();
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    fn reconcile_halted_parent_on_recovery(
        &self,
        ctx: &LiveNodeContext,
        mut parent: SmartOrderParent,
        newly_halted: bool,
        transient_startup_reconcile: bool,
        pending_intent_cids: &HashSet<ClientOrderId>,
        now_ms: u64,
        cancels_to_redrive: &mut Vec<(String, InstrumentId, String)>,
    ) {
        let Some(active_cid_str) = parent.active_child_id.clone() else {
            if newly_halted {
                let mut st = self.state.borrow_mut();
                let ManagerState {
                    parents,
                    last_persist_errors,
                    next_persist_retry_at,
                    ..
                } = &mut *st;
                self.finalize_parent_after_transition(
                    ctx,
                    &parent,
                    last_persist_errors,
                    next_persist_retry_at,
                );
                parents.insert(parent.parent_id.clone(), parent);
            }
            return;
        };
        let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() else {
            parent.reconcile_recovered_child_event(
                ChildOrderEvent::Canceled {
                    client_order_id: active_cid_str,
                    cum_filled_qty: parent.active_child_filled_qty,
                    reason: None,
                },
                now_ms,
            );
            let mut st = self.state.borrow_mut();
            let ManagerState {
                parents,
                last_persist_errors,
                next_persist_retry_at,
                ..
            } = &mut *st;
            self.finalize_parent_after_transition(
                ctx,
                &parent,
                last_persist_errors,
                next_persist_retry_at,
            );
            parents.insert(parent.parent_id.clone(), parent);
            return;
        };
        let active_cid = ClientOrderId::from(active_cid_str.as_str());
        let cache_order = {
            let cache = ctx.cache.borrow();
            cache.order(&active_cid).map(|o| {
                (
                    o.status(),
                    o.is_closed(),
                    o.filled_qty().as_decimal(),
                    o.leaves_qty().as_decimal(),
                    o.price().map(|p| p.as_decimal()),
                )
            })
        };
        match cache_order {
            Some((status, true, filled_qty, _, _)) => {
                let ev = match status {
                    OrderStatus::Filled => ChildOrderEvent::Filled {
                        client_order_id: active_cid_str,
                        cum_filled_qty: filled_qty,
                        is_closed: true,
                    },
                    OrderStatus::Expired => ChildOrderEvent::Expired {
                        client_order_id: active_cid_str,
                        cum_filled_qty: filled_qty,
                    },
                    OrderStatus::Rejected => ChildOrderEvent::Rejected {
                        client_order_id: active_cid_str,
                        cum_filled_qty: filled_qty,
                        reason: "Rejected prior to restart".into(),
                    },
                    OrderStatus::Denied => ChildOrderEvent::Denied {
                        client_order_id: active_cid_str,
                        reason: "Denied prior to restart".into(),
                    },
                    _ => ChildOrderEvent::Canceled {
                        client_order_id: active_cid_str,
                        cum_filled_qty: filled_qty,
                        reason: None,
                    },
                };
                parent.reconcile_recovered_child_event(ev, now_ms);
                let mut st = self.state.borrow_mut();
                let ManagerState {
                    parents,
                    children,
                    last_persist_errors,
                    next_persist_retry_at,
                    ..
                } = &mut *st;
                if let Some(track) = children.remove(&active_cid) {
                    let unfilled =
                        (track.allocated_notional - track.filled_notional).max(Decimal::ZERO);
                    ctx.risk_gate.settle_parent_child(
                        &parent.parent_id,
                        &active_cid,
                        track.filled_notional,
                        unfilled,
                    );
                }
                self.finalize_parent_after_transition(
                    ctx,
                    &parent,
                    last_persist_errors,
                    next_persist_retry_at,
                );
                parents.insert(parent.parent_id.clone(), parent);
            }
            Some((_, false, filled_qty, leaves_qty, px)) => {
                parent.awaiting_cancel_confirm = false;
                if filled_qty > parent.active_child_filled_qty {
                    parent.reconcile_recovered_child_event(
                        ChildOrderEvent::Filled {
                            client_order_id: active_cid_str.clone(),
                            cum_filled_qty: filled_qty,
                            is_closed: false,
                        },
                        now_ms,
                    );
                }
                parent.awaiting_cancel_confirm = true;
                let open_valuation = child_valuation_from_price(
                    px.or(parent.active_child_price).or(parent.price_bound),
                    leaves_qty,
                );
                let open_notional = if parent.reduce_only {
                    Decimal::ZERO
                } else {
                    valuation_fixed_notional(open_valuation)
                };
                if !parent.reduce_only && leaves_qty > Decimal::ZERO {
                    ctx.risk_gate.restore_closing_parent_child(
                        &parent.parent_id,
                        inst_id,
                        active_cid,
                        open_valuation,
                    );
                }
                let parent_id = parent.parent_id.clone();
                {
                    let mut st = self.state.borrow_mut();
                    let ManagerState {
                        parents,
                        children,
                        last_persist_errors,
                        next_persist_retry_at,
                        ..
                    } = &mut *st;
                    self.finalize_parent_after_transition(
                        ctx,
                        &parent,
                        last_persist_errors,
                        next_persist_retry_at,
                    );
                    children.insert(
                        active_cid,
                        ChildTrack {
                            parent_id: parent_id.clone(),
                            allocated_notional: open_notional,
                            filled_notional: Decimal::ZERO,
                        },
                    );
                    parents.insert(parent_id.clone(), parent);
                }
                cancels_to_redrive.push((parent_id, inst_id, active_cid_str));
            }
            None => {
                if transient_startup_reconcile {
                    // Snapshot reconciliation is still incomplete; keep this halted parent parked
                    // and its active child tracked until deferred recovery or a late order event
                    // confirms terminal state. No cancel has been dispatched yet.
                    parent.awaiting_cancel_confirm = false;
                    let pending_notional = if let Some(valuation) = pending_child_valuation(&parent)
                    {
                        ctx.risk_gate.restore_closing_parent_child(
                            &parent.parent_id,
                            inst_id,
                            active_cid,
                            valuation,
                        );
                        valuation_fixed_notional(valuation)
                    } else {
                        Decimal::ZERO
                    };
                    let mut st = self.state.borrow_mut();
                    let ManagerState {
                        parents,
                        children,
                        awaiting_startup_reconcile,
                        last_persist_errors,
                        next_persist_retry_at,
                        ..
                    } = &mut *st;
                    if newly_halted {
                        self.finalize_parent_after_transition(
                            ctx,
                            &parent,
                            last_persist_errors,
                            next_persist_retry_at,
                        );
                    }
                    awaiting_startup_reconcile.insert(parent.parent_id.clone());
                    let track = children.entry(active_cid).or_insert(ChildTrack {
                        parent_id: parent.parent_id.clone(),
                        allocated_notional: pending_notional,
                        filled_notional: Decimal::ZERO,
                    });
                    if !parent.reduce_only && track.allocated_notional <= Decimal::ZERO {
                        track.allocated_notional = pending_notional;
                    }
                    parents.insert(parent.parent_id.clone(), parent);
                    return;
                }
                let mut st = self.state.borrow_mut();
                let ManagerState {
                    parents,
                    children,
                    last_persist_errors,
                    next_persist_retry_at,
                    ..
                } = &mut *st;
                if !pending_intent_cids.contains(&active_cid) {
                    if let Some(track) = children.remove(&active_cid) {
                        let unfilled =
                            (track.allocated_notional - track.filled_notional).max(Decimal::ZERO);
                        ctx.risk_gate.settle_parent_child(
                            &parent.parent_id,
                            &active_cid,
                            track.filled_notional,
                            unfilled,
                        );
                    }
                    parent.reconcile_recovered_child_event(
                        ChildOrderEvent::Canceled {
                            client_order_id: active_cid_str,
                            cum_filled_qty: parent.active_child_filled_qty,
                            reason: None,
                        },
                        now_ms,
                    );
                    self.finalize_parent_after_transition(
                        ctx,
                        &parent,
                        last_persist_errors,
                        next_persist_retry_at,
                    );
                } else {
                    // Child is absent from Cache while still pending in `order_intents`, so NO
                    // `CancelChild` was dispatched here; clear `awaiting_cancel_confirm` so late
                    // `OrderAccepted` or later Cache population automatically dispatches one cancel
                    // without requiring `CancelRejected`, and restore closing exposure in
                    // `RiskAdmissionGate` so the unconfirmed in-flight child counts against
                    // `max_market_exposure` and settles strictly once on terminal confirmation.
                    parent.awaiting_cancel_confirm = false;
                    let pending_notional = if let Some(valuation) = pending_child_valuation(&parent)
                    {
                        ctx.risk_gate.restore_closing_parent_child(
                            &parent.parent_id,
                            inst_id,
                            active_cid,
                            valuation,
                        );
                        valuation_fixed_notional(valuation)
                    } else {
                        Decimal::ZERO
                    };
                    let track = children.entry(active_cid).or_insert(ChildTrack {
                        parent_id: parent.parent_id.clone(),
                        allocated_notional: pending_notional,
                        filled_notional: Decimal::ZERO,
                    });
                    if !parent.reduce_only && track.allocated_notional <= Decimal::ZERO {
                        track.allocated_notional = pending_notional;
                    }
                    if newly_halted {
                        self.finalize_parent_after_transition(
                            ctx,
                            &parent,
                            last_persist_errors,
                            next_persist_retry_at,
                        );
                    }
                }
                parents.insert(parent.parent_id.clone(), parent);
            }
        }
    }

    /// Persists `parent` after a state transition.
    ///
    /// Terminal transitions always use strict SQLite persistence BEFORE releasing parent risk
    /// budget: on failure, the error is recorded in `last_persist_errors`, `next_persist_retry_at`
    /// is armed (without pushing back an already-armed deadline), the parent budget is held
    /// fail-closed, and the background driver is woken to retry until SQLite recovers.
    fn finalize_parent_after_transition(
        &self,
        ctx: &LiveNodeContext,
        parent: &SmartOrderParent,
        last_persist_errors: &mut HashMap<String, String>,
        next_persist_retry_at: &mut Option<Instant>,
    ) -> bool {
        let rev = self.bump_parent_revision(&parent.parent_id);
        if parent.status.is_terminal() {
            if ctx.is_blocking_db_op_in_flight() {
                // Defer strict SQLite commit to the async driver loop while a blocking DB op
                // (degraded startup cleanup, pause, cancel, or slice persist) is contending on
                // the FIFO writer so `LocalSet` stays responsive; parent risk reservation,
                // active-algo protection, and non-terminal visibility remain held fail-closed
                // until commit.
                let first_failure = last_persist_errors
                    .insert(
                        parent.parent_id.clone(),
                        "Deferred terminal smart-order persistence while intent database writer is busy"
                            .to_owned(),
                    )
                    .is_none();
                if next_persist_retry_at.is_none() {
                    *next_persist_retry_at =
                        Some(Instant::now() + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS));
                }
                if first_failure {
                    self.wake_driver.notify_one();
                }
                false
            } else {
                self.persist_terminal_parent(
                    ctx,
                    parent,
                    rev,
                    last_persist_errors,
                    next_persist_retry_at,
                    false,
                )
                .is_ok()
            }
        } else {
            self.persist_parent_best_effort_with_rev(ctx, parent, rev);
            if !self.is_cancel_persist_pending(&parent.parent_id) {
                ctx.deliver_strategy_smart_order_event(parent);
            }
            false
        }
    }

    fn persist_terminal_parent(
        &self,
        ctx: &LiveNodeContext,
        parent: &SmartOrderParent,
        rev: u64,
        last_persist_errors: &mut HashMap<String, String>,
        next_persist_retry_at: &mut Option<Instant>,
        has_tracked_child: bool,
    ) -> Result<(), CommandError> {
        debug_assert!(parent.status.is_terminal());
        self.drain_committed_non_terminal_acks();
        if let Err(err) = self.persist_parent_strict(ctx, parent, rev) {
            // Wake the driver for a new failure. Subsequent retries keep their deadline
            // so a persistent fault cannot turn the driver into a busy loop.
            let first_failure = last_persist_errors
                .insert(parent.parent_id.clone(), err.message.clone())
                .is_none();
            if next_persist_retry_at.is_none() {
                *next_persist_retry_at =
                    Some(Instant::now() + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS));
            }
            if first_failure {
                self.wake_driver.notify_one();
            }
            return Err(err);
        }
        let completed_retry = last_persist_errors.remove(&parent.parent_id).is_some();
        if last_persist_errors.is_empty() {
            *next_persist_retry_at = None;
        }
        if !parent.reduce_only && parent.active_child_id.is_none() && !has_tracked_child {
            ctx.risk_gate.release_parent_algo(&parent.parent_id);
        }
        if parent.is_strategy_owned()
            && self
                .settled_terminal_events
                .borrow_mut()
                .insert(parent.parent_id.clone())
        {
            ctx.deliver_strategy_smart_order_event(parent);
        }
        if completed_retry {
            self.state_notify.notify_waiters();
        }
        Ok(())
    }

    fn retry_deferred_startup_recovery_if_due(&self) {
        let due = {
            let mut st = self.state.borrow_mut();
            if st.awaiting_startup_reconcile.is_empty() {
                st.clear_deferred_recovery_error_if_empty();
                false
            } else {
                st.next_deferred_recovery_retry_at
                    .is_some_and(|at| Instant::now() >= at)
            }
        };
        if !due {
            return;
        }
        let Ok(ctx) = self.current_ctx() else {
            return;
        };
        if ctx.risk_gate.account_reconcile_blocking() {
            return;
        }
        let has_recovery_error = self.state.borrow().last_deferred_recovery_error.is_some();
        if !has_recovery_error && ctx.risk_gate.has_in_flight_halt() {
            let mut st = self.state.borrow_mut();
            if !st.awaiting_startup_reconcile.is_empty() {
                st.next_deferred_recovery_retry_at =
                    Some(Instant::now() + Duration::from_millis(10));
            }
            return;
        }
        if !ctx.risk_gate.is_paused_or_halting() {
            ctx.risk_gate.sync_to_risk_engine(&ctx.risk_engine, &[]);
        }
        let _ = self.complete_deferred_startup_recovery(&ctx);
    }

    async fn retry_pending_terminal_persists_if_due(&self) {
        let due = {
            let st = self.state.borrow();
            !st.last_persist_errors.is_empty()
                && st
                    .next_persist_retry_at
                    .is_none_or(|at| Instant::now() >= at)
        };
        if due {
            self.retry_pending_terminal_persists().await;
        }
    }

    fn retry_terminal_parent_persist(
        &self,
        ctx: &LiveNodeContext,
        parent: &SmartOrderParent,
        rev: u64,
        st: &mut ManagerState,
    ) -> Result<(), CommandError> {
        let has_tracked_child = st
            .children
            .values()
            .any(|t| t.parent_id == parent.parent_id);
        self.persist_terminal_parent(
            ctx,
            parent,
            rev,
            &mut st.last_persist_errors,
            &mut st.next_persist_retry_at,
            has_tracked_child,
        )
    }

    async fn persist_terminal_parent_async(
        &self,
        ctx: &LiveNodeContext,
        parent: &SmartOrderParent,
        rev: u64,
    ) -> Result<(), CommandError> {
        let enqueued_rx = Self::enqueue_parent_persist_strict(ctx, parent);
        self.finish_terminal_parent_persist_async(ctx, parent, rev, enqueued_rx)
            .await
    }

    async fn finish_terminal_parent_persist_async(
        &self,
        ctx: &LiveNodeContext,
        parent: &SmartOrderParent,
        rev: u64,
        enqueued_rx: Result<ParentPersistAckRx, CommandError>,
    ) -> Result<(), CommandError> {
        debug_assert!(parent.status.is_terminal());
        let persist_res = match enqueued_rx {
            Ok(rx) => {
                self.await_enqueued_parent_persist_strict(ctx, parent, rev, rx)
                    .await
            }
            Err(err) => Err(err),
        };
        self.drain_committed_non_terminal_acks();
        let mut st = self.state.borrow_mut();
        if let Err(err) = persist_res {
            let first_failure = st
                .last_persist_errors
                .insert(parent.parent_id.clone(), err.message.clone())
                .is_none();
            if st.next_persist_retry_at.is_none() {
                st.next_persist_retry_at =
                    Some(Instant::now() + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS));
            }
            if first_failure {
                self.wake_driver.notify_one();
            }
            return Err(err);
        }
        // Guard against a concurrent in-memory update during the async DB wait (e.g. a resting
        // child completing while an earlier terminal snapshot with `active_child_id.is_some()` was
        // being committed): only clear pending-persist state if the in-memory parent revision still
        // matches the snapshot we just committed.
        let latest_matches = st.parents.get(&parent.parent_id).is_none_or(|current| {
            self.parent_revision(&parent.parent_id) == rev
                && current.status == parent.status
                && current.active_child_id == parent.active_child_id
                && current.filled_qty == parent.filled_qty
                && current.updated_at_ms == parent.updated_at_ms
        });
        if !latest_matches {
            st.last_persist_errors.insert(
                parent.parent_id.clone(),
                "Smart order changed while terminal persistence was in flight".to_owned(),
            );
            if st.next_persist_retry_at.is_none() {
                st.next_persist_retry_at =
                    Some(Instant::now() + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS));
            }
            self.wake_driver.notify_one();
            return Err(CommandError::new(
                "algo_persist_failed",
                format!(
                    "Smart order {} updated while terminal persistence was in flight",
                    parent.parent_id
                ),
            ));
        }
        let has_tracked_child = st
            .children
            .values()
            .any(|t| t.parent_id == parent.parent_id);
        let completed_retry = st.last_persist_errors.remove(&parent.parent_id).is_some();
        if st.last_persist_errors.is_empty() {
            st.next_persist_retry_at = None;
        }
        if !parent.reduce_only && parent.active_child_id.is_none() && !has_tracked_child {
            ctx.risk_gate.release_parent_algo(&parent.parent_id);
        }
        let should_deliver = parent.is_strategy_owned()
            && self
                .settled_terminal_events
                .borrow_mut()
                .insert(parent.parent_id.clone());
        drop(st);
        if should_deliver {
            ctx.deliver_strategy_smart_order_event(parent);
        }
        if completed_retry {
            self.state_notify.notify_waiters();
        }
        Ok(())
    }

    async fn retry_pending_terminal_persists(&self) {
        self.drain_committed_non_terminal_acks();
        let Ok(ctx) = self.current_ctx() else {
            return;
        };
        let pending_ids: Vec<String> = self
            .state
            .borrow()
            .last_persist_errors
            .keys()
            .cloned()
            .collect();
        if pending_ids.is_empty() {
            self.state.borrow_mut().next_persist_retry_at = None;
            return;
        }
        if ctx.is_startup_intent_cleanup_in_flight() {
            self.state.borrow_mut().next_persist_retry_at =
                Some(Instant::now() + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS));
            return;
        }
        let mut unpin_insts = Vec::new();
        for parent_id in pending_ids {
            let candidate = {
                let st = self.state.borrow();
                st.parents
                    .get(&parent_id)
                    .filter(|p| p.status.is_terminal())
                    .map(|p| (p.clone(), self.parent_revision(&parent_id)))
            };
            let Some((parent, rev)) = candidate else {
                self.state
                    .borrow_mut()
                    .last_persist_errors
                    .remove(&parent_id);
                continue;
            };
            let persisted_ok = if ctx.is_blocking_db_op_in_flight() {
                self.persist_terminal_parent_async(&ctx, &parent, rev)
                    .await
                    .is_ok()
            } else {
                let mut st = self.state.borrow_mut();
                self.retry_terminal_parent_persist(&ctx, &parent, rev, &mut st)
                    .is_ok()
            };
            if persisted_ok {
                let has_tracked_child = self
                    .state
                    .borrow()
                    .children
                    .values()
                    .any(|t| t.parent_id == parent_id);
                if parent.active_child_id.is_none()
                    && !has_tracked_child
                    && let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>()
                {
                    unpin_insts.push(inst_id);
                }
            }
        }
        {
            let mut st = self.state.borrow_mut();
            if st.last_persist_errors.is_empty() {
                st.next_persist_retry_at = None;
            } else {
                st.next_persist_retry_at =
                    Some(Instant::now() + Duration::from_millis(ACTIVE_POLL_INTERVAL_MS));
            }
        }
        for inst_id in unpin_insts {
            self.maybe_unpin_unused_quotes(inst_id);
        }
    }

    fn remember_committed_summary_at_rev(
        &self,
        parent_id: &str,
        rev: u64,
        summary: SmartOrderSummary,
        remove_when_done: bool,
    ) {
        let mut revs = self.committed_parent_revs.borrow_mut();
        let prev_rev = revs.get(parent_id).copied().unwrap_or(0);
        if rev < prev_rev {
            return;
        }
        revs.insert(parent_id.to_owned(), rev);
        drop(revs);
        let mut committed = self.committed_parents.borrow_mut();
        if remove_when_done {
            committed.remove(parent_id);
        } else {
            committed.insert(parent_id.to_owned(), summary);
        }
    }

    fn remember_committed_parent_at_rev(&self, parent: &SmartOrderParent, rev: u64) {
        let remove_when_done = parent.status.is_terminal() && parent.active_child_id.is_none();
        self.remember_committed_summary_at_rev(
            &parent.parent_id,
            rev,
            parent_to_summary(parent),
            remove_when_done,
        );
    }

    /// Drains any completed non-terminal SQLite commit acknowledgements without blocking,
    /// advancing `committed_parents` (guarded by monotonic `state_revision`) ONLY for commits
    /// that returned `Ok(())`.
    fn drain_committed_non_terminal_acks(&self) {
        let mut pending = self.pending_non_terminal_acks.borrow_mut();
        if pending.is_empty() {
            return;
        }
        let mut still_pending = Vec::with_capacity(pending.len());
        let mut committed_updates = Vec::new();
        for entry in pending.drain(..) {
            match entry.rx.try_recv() {
                Ok(Ok(())) => committed_updates.push((entry.parent_id, entry.rev, entry.summary)),
                Ok(Err(_)) | Err(std::sync::mpsc::TryRecvError::Disconnected) => {}
                Err(std::sync::mpsc::TryRecvError::Empty) => still_pending.push(entry),
            }
        }
        *pending = still_pending;
        drop(pending);
        for (parent_id, rev, summary) in committed_updates {
            self.remember_committed_summary_at_rev(&parent_id, rev, summary, false);
        }
    }

    fn visible_parent_summary(
        &self,
        st: &ManagerState,
        parent: &SmartOrderParent,
    ) -> Result<SmartOrderSummary, CommandError> {
        self.drain_committed_non_terminal_acks();
        let hide_uncommitted = (parent.status.is_terminal()
            && st.last_persist_errors.contains_key(&parent.parent_id))
            || self.is_cancel_persist_pending(&parent.parent_id);
        if !hide_uncommitted {
            return Ok(parent_to_summary(parent));
        }
        let awaiting = "Smart order update is awaiting SQLite persistence";
        let mut committed = self
            .committed_parents
            .borrow()
            .get(&parent.parent_id)
            .filter(|p| {
                p.owner_strategy_id == parent.owner_strategy_id
                    && p.owner_epoch == parent.owner_epoch
                    && p.run_epoch == parent.run_epoch
            })
            .cloned()
            .ok_or_else(|| {
                CommandError::new(
                    "algo_persist_pending",
                    format!("{awaiting} for {}", parent.parent_id),
                )
            })?;
        if SmartOrderStatus::parse(&committed.status).is_some_and(SmartOrderStatus::is_terminal) {
            // A previous terminal write may have committed while its child was still open.
            committed.status = "pending_persist".to_owned();
            committed.last_error = Some(awaiting.into());
        }
        Ok(committed)
    }

    fn enqueue_parent_persist_strict(
        ctx: &LiveNodeContext,
        parent: &SmartOrderParent,
    ) -> Result<ParentPersistAckRx, CommandError> {
        let Some(db) = ctx.intent_db.as_ref() else {
            return Ok(None);
        };
        let row = parent_to_persisted(parent)?;
        let parent_id = &parent.parent_id;
        // Enqueue synchronously on `LocalSet` BEFORE offloading the blocking reply wait so
        // SQLite FIFO execution order ALWAYS matches `LocalSet` state-transition order.
        let rx = db
            .enqueue_upsert_smart_order_parent_with_ack(&row)
            .map_err(|err| {
                CommandError::new(
                    "algo_persist_failed",
                    format!("Failed to persist smart order {parent_id}: {err}"),
                )
            })?;
        Ok(Some(rx))
    }

    async fn await_enqueued_parent_persist_strict(
        &self,
        ctx: &LiveNodeContext,
        parent: &SmartOrderParent,
        rev: u64,
        rx: ParentPersistAckRx,
    ) -> Result<(), CommandError> {
        if let Some(rx) = rx {
            let parent_id = parent.parent_id.clone();
            let _guard = ctx.enter_blocking_db_op();
            tokio::task::spawn_blocking(move || {
                rx.recv()
                    .map_err(|_| anyhow::anyhow!("VeloIntentDatabase writer stopped"))?
            })
            .await
            .map_err(|err| {
                CommandError::new(
                    "algo_persist_failed",
                    format!("Failed to persist smart order {parent_id} (task failed): {err}"),
                )
            })?
            .map_err(|err| {
                CommandError::new(
                    "algo_persist_failed",
                    format!("Failed to persist smart order {parent_id}: {err}"),
                )
            })?;
            self.drain_committed_non_terminal_acks();
            self.remember_committed_parent_at_rev(parent, rev);
        }
        Ok(())
    }

    fn persist_parent_strict(
        &self,
        ctx: &LiveNodeContext,
        parent: &SmartOrderParent,
        rev: u64,
    ) -> Result<(), CommandError> {
        if let Some(db) = &ctx.intent_db {
            let row = parent_to_persisted(parent)?;
            db.upsert_smart_order_parent(&row).map_err(|err| {
                CommandError::new(
                    "algo_persist_failed",
                    format!("Failed to persist smart order {}: {err}", parent.parent_id),
                )
            })?;
            self.drain_committed_non_terminal_acks();
            self.remember_committed_parent_at_rev(parent, rev);
        }
        Ok(())
    }

    fn persist_parent_best_effort(&self, ctx: &LiveNodeContext, parent: &SmartOrderParent) {
        let rev = self.bump_parent_revision(&parent.parent_id);
        self.persist_parent_best_effort_with_rev(ctx, parent, rev);
    }

    fn persist_parent_best_effort_with_rev(
        &self,
        ctx: &LiveNodeContext,
        parent: &SmartOrderParent,
        rev: u64,
    ) {
        debug_assert!(
            !parent.status.is_terminal(),
            "terminal smart-order states must use finalize_parent_after_transition / persist_parent_strict"
        );
        self.drain_committed_non_terminal_acks();
        if let Some(db) = &ctx.intent_db
            && let Ok(row) = parent_to_persisted(parent)
            && let Ok(rx) = db.enqueue_upsert_smart_order_parent_with_ack(&row)
        {
            self.pending_non_terminal_acks
                .borrow_mut()
                .push(PendingNonTerminalAck {
                    parent_id: parent.parent_id.clone(),
                    rev,
                    summary: parent_to_summary(parent),
                    rx,
                });
        }
    }

    fn handle_bus_event(&self, event: BusEvent) {
        match event {
            BusEvent::Quote(quote) => {
                let now_ms = self.now_ms();
                let inst_id = quote.instrument_id;
                let matching_ids: Vec<String> = {
                    let mut st = self.state.borrow_mut();
                    st.latest_quotes.insert(inst_id, quote);
                    st.parents
                        .values()
                        .filter(|p| {
                            p.status == SmartOrderStatus::Active
                                && !st.awaiting_startup_reconcile.contains(&p.parent_id)
                                && p.instrument_id == inst_id.to_string()
                        })
                        .map(|p| p.parent_id.clone())
                        .collect()
                };
                for parent_id in matching_ids {
                    self.step_single_parent(&parent_id, now_ms);
                }
            }
            BusEvent::Order(order_event) => {
                self.handle_order_event(*order_event);
            }
        }
    }

    fn handle_order_event(&self, ev: OrderEventAny) {
        let Ok(ctx) = self.current_ctx() else {
            return;
        };
        let cid = ev.client_order_id();
        let parent_id = {
            let st = self.state.borrow();
            st.children.get(&cid).map(|t| t.parent_id.clone())
        };
        let Some(parent_id) = parent_id else {
            return;
        };
        let now_ms = self.now_ms();

        let cache_order = {
            let cache = ctx.cache.borrow();
            cache.order(&cid).map(|o| {
                (
                    o.filled_qty().as_decimal(),
                    o.is_closed() || o.status() == OrderStatus::Filled,
                )
            })
        };
        let (parent_child_qty, parent_child_filled) = {
            let st = self.state.borrow();
            st.parents
                .get(&parent_id)
                .map(|p| (p.active_child_qty, p.active_child_filled_qty))
                .unwrap_or((Decimal::ZERO, Decimal::ZERO))
        };
        let (cache_filled_qty, cache_closed) = cache_order.unwrap_or((parent_child_filled, false));

        let child_event = match &ev {
            OrderEventAny::Filled(f) => {
                {
                    let mut st = self.state.borrow_mut();
                    if let Some(track) = st.children.get_mut(&cid) {
                        track.filled_notional += f.last_qty.as_decimal() * f.last_px.as_decimal();
                    }
                }
                let (cum_filled_qty, is_closed) = match cache_order {
                    Some((filled, closed)) => (filled.max(f.last_qty.as_decimal()), closed),
                    None => {
                        let cum = parent_child_filled + f.last_qty.as_decimal();
                        let closed = parent_child_qty > Decimal::ZERO && cum >= parent_child_qty;
                        (cum, closed)
                    }
                };
                if !is_closed {
                    let remaining_leaves = (parent_child_qty
                        - cum_filled_qty.max(parent_child_filled))
                    .max(Decimal::ZERO);
                    ctx.risk_gate.update_parent_child_unpriced_leaves(
                        &parent_id,
                        &cid,
                        remaining_leaves,
                    );
                }
                Some((
                    ChildOrderEvent::Filled {
                        client_order_id: cid.to_string(),
                        cum_filled_qty,
                        is_closed,
                    },
                    is_closed,
                ))
            }
            OrderEventAny::Canceled(c) => Some((
                ChildOrderEvent::Canceled {
                    client_order_id: cid.to_string(),
                    cum_filled_qty: cache_filled_qty,
                    reason: c.reason.map(|r| r.to_string()),
                },
                true,
            )),
            OrderEventAny::Expired(_) => Some((
                ChildOrderEvent::Expired {
                    client_order_id: cid.to_string(),
                    cum_filled_qty: cache_filled_qty,
                },
                true,
            )),
            OrderEventAny::Rejected(r) => Some((
                ChildOrderEvent::Rejected {
                    client_order_id: cid.to_string(),
                    cum_filled_qty: cache_filled_qty,
                    reason: r.reason.to_string(),
                },
                true,
            )),
            OrderEventAny::Denied(d) => Some((
                ChildOrderEvent::Denied {
                    client_order_id: cid.to_string(),
                    reason: d.reason.to_string(),
                },
                true,
            )),
            OrderEventAny::CancelRejected(r) => {
                if cache_closed {
                    Some((
                        ChildOrderEvent::Canceled {
                            client_order_id: cid.to_string(),
                            cum_filled_qty: cache_filled_qty,
                            reason: None,
                        },
                        true,
                    ))
                } else {
                    let mut st = self.state.borrow_mut();
                    let ManagerState {
                        parents,
                        last_persist_errors,
                        next_persist_retry_at,
                        ..
                    } = &mut *st;
                    if let Some(parent) = parents.get_mut(&parent_id) {
                        parent.awaiting_cancel_confirm = false;
                        parent.last_error =
                            Some(format!("Cancel rejected for child {cid}: {}", r.reason));
                        parent.updated_at_ms = parent.updated_at_ms.max(now_ms);
                        self.finalize_parent_after_transition(
                            &ctx,
                            parent,
                            last_persist_errors,
                            next_persist_retry_at,
                        );
                    }
                    self.wake_driver.notify_one();
                    self.state_notify.notify_waiters();
                    None
                }
            }
            OrderEventAny::CancelDenied(d) => {
                if cache_closed {
                    Some((
                        ChildOrderEvent::Canceled {
                            client_order_id: cid.to_string(),
                            cum_filled_qty: cache_filled_qty,
                            reason: None,
                        },
                        true,
                    ))
                } else {
                    let mut st = self.state.borrow_mut();
                    let ManagerState {
                        parents,
                        last_persist_errors,
                        next_persist_retry_at,
                        ..
                    } = &mut *st;
                    if let Some(parent) = parents.get_mut(&parent_id) {
                        parent.awaiting_cancel_confirm = false;
                        parent.last_error =
                            Some(format!("Cancel denied for child {cid}: {}", d.reason));
                        parent.updated_at_ms = parent.updated_at_ms.max(now_ms);
                        self.finalize_parent_after_transition(
                            &ctx,
                            parent,
                            last_persist_errors,
                            next_persist_retry_at,
                        );
                    }
                    self.wake_driver.notify_one();
                    self.state_notify.notify_waiters();
                    None
                }
            }
            OrderEventAny::Accepted(_) => {
                if !cache_closed {
                    let redrive = {
                        let mut st = self.state.borrow_mut();
                        if !st.awaiting_startup_reconcile.contains(&parent_id)
                            && let Some(parent) = st.parents.get_mut(&parent_id)
                            && matches!(
                                parent.status,
                                SmartOrderStatus::Canceling | SmartOrderStatus::Halted
                            )
                            && parent.active_child_id.as_deref() == Some(cid.as_str())
                            && !parent.awaiting_cancel_confirm
                            && let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>()
                        {
                            parent.awaiting_cancel_confirm = true;
                            Some((inst_id, cid.to_string()))
                        } else {
                            None
                        }
                    };
                    if let Some((inst_id, cid_str)) = redrive {
                        self.execute_actions(
                            &ctx,
                            &parent_id,
                            inst_id,
                            vec![SmartOrderAction::CancelChild {
                                client_order_id: cid_str,
                            }],
                            now_ms,
                        );
                        self.wake_driver.notify_one();
                        self.state_notify.notify_waiters();
                    }
                }
                None
            }
            _ => None,
        };

        let Some((child_event, is_terminal)) = child_event else {
            return;
        };

        if is_terminal {
            let track = self.state.borrow_mut().children.remove(&cid);
            if let Some(track) = track {
                let unfilled =
                    (track.allocated_notional - track.filled_notional).max(Decimal::ZERO);
                ctx.risk_gate.settle_parent_child(
                    &parent_id,
                    &cid,
                    track.filled_notional,
                    unfilled,
                );
            }
        }

        let (actions, inst_id, became_terminal) = {
            let mut st = self.state.borrow_mut();
            let inst_id = st
                .parents
                .get(&parent_id)
                .and_then(|p| p.instrument_id.parse::<InstrumentId>().ok());
            let latest_quote = inst_id
                .and_then(|id| {
                    st.latest_quotes
                        .get(&id)
                        .copied()
                        .or_else(|| ctx.cache.borrow().quote(&id).copied())
                })
                .and_then(quote_tick_to_market_quote);

            let ManagerState {
                parents,
                awaiting_startup_reconcile,
                fenced_instances,
                last_persist_errors,
                next_persist_retry_at,
                last_deferred_recovery_error,
                next_deferred_recovery_retry_at,
                ..
            } = &mut *st;
            let (actions, terminal) = if let Some(parent) = parents.get_mut(&parent_id) {
                let is_fenced_strategy = parent.owner_strategy_id.as_deref().is_some_and(|sid| {
                    fenced_instances.contains(&(
                        sid.to_owned(),
                        parent.owner_epoch,
                        parent.run_epoch,
                    )) || !ctx.is_strategy_instance_active_unfrozen(
                        StrategyId::from(sid),
                        parent.owner_epoch,
                        parent.run_epoch,
                    )
                });
                let is_deferred_startup = awaiting_startup_reconcile.contains(&parent_id);
                let actions = if is_deferred_startup || is_fenced_strategy {
                    // While parked awaiting startup reconciliation OR fenced for stop/handover,
                    // reconcile fills/cancels accurately (releasing reservations cleanly on
                    // terminal) WITHOUT dispatching any new child slices.
                    parent.reconcile_recovered_child_event(child_event, now_ms);
                    if is_deferred_startup
                        && parent.is_strategy_owned()
                        && !parent.status.is_terminal()
                        && parent.active_child_id.is_none()
                    {
                        let _ = parent.halt(
                            now_ms,
                            "Halted during startup reconciliation: strategy-owned smart orders do not auto-resume across restarts",
                        );
                    }
                    if parent.status.is_terminal() && parent.active_child_id.is_none() {
                        remove_awaiting_startup_reconcile_fields(
                            awaiting_startup_reconcile,
                            last_deferred_recovery_error,
                            next_deferred_recovery_retry_at,
                            &parent_id,
                        );
                    }
                    Vec::new()
                } else {
                    parent.on_child_event(child_event, now_ms, latest_quote)
                };
                let terminal = parent.status.is_terminal();
                self.finalize_parent_after_transition(
                    &ctx,
                    parent,
                    last_persist_errors,
                    next_persist_retry_at,
                );
                (actions, terminal)
            } else {
                (Vec::new(), false)
            };
            (actions, inst_id, terminal)
        };

        if !actions.is_empty()
            && let Some(inst_id) = inst_id
        {
            self.execute_actions(&ctx, &parent_id, inst_id, actions, now_ms);
        }
        if became_terminal && let Some(inst_id) = inst_id {
            self.maybe_unpin_unused_quotes(inst_id);
        }
        self.wake_driver.notify_one();
        self.state_notify.notify_waiters();
    }

    async fn tick_all_active(&self) {
        self.drain_committed_non_terminal_acks();
        self.retry_pending_terminal_persists().await;
        self.retry_deferred_startup_recovery_if_due();
        let now_ms = self.now_ms();
        let (active_ids, pending_cancel_redrives): (
            Vec<String>,
            Vec<(String, InstrumentId, String)>,
        ) = {
            let mut st = self.state.borrow_mut();
            let mut active_ids = Vec::new();
            let mut pending_cancels = Vec::new();
            let ctx = st.attached.as_ref().map(|a| a.ctx.clone());
            let ManagerState {
                parents,
                awaiting_startup_reconcile,
                ..
            } = &mut *st;
            for parent in parents.values_mut() {
                if awaiting_startup_reconcile.contains(&parent.parent_id) {
                    continue;
                }
                if parent.status == SmartOrderStatus::Active {
                    active_ids.push(parent.parent_id.clone());
                } else if matches!(
                    parent.status,
                    SmartOrderStatus::Canceling | SmartOrderStatus::Halted
                ) && !parent.awaiting_cancel_confirm
                    && let Some(active_cid_str) = parent.active_child_id.clone()
                    && let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>()
                    && let Some(ref ctx) = ctx
                {
                    let active_cid = ClientOrderId::from(active_cid_str.as_str());
                    let is_reconcilable_in_cache = ctx
                        .cache
                        .borrow()
                        .order(&active_cid)
                        .is_some_and(|o| o.is_open() || o.is_closed());
                    if is_reconcilable_in_cache {
                        parent.awaiting_cancel_confirm = true;
                        pending_cancels.push((parent.parent_id.clone(), inst_id, active_cid_str));
                    }
                }
            }
            (active_ids, pending_cancels)
        };
        if !pending_cancel_redrives.is_empty()
            && let Ok(ctx) = self.current_ctx()
        {
            for (parent_id, inst_id, cid_str) in pending_cancel_redrives {
                self.execute_actions(
                    &ctx,
                    &parent_id,
                    inst_id,
                    vec![SmartOrderAction::CancelChild {
                        client_order_id: cid_str,
                    }],
                    now_ms,
                );
            }
        }
        for parent_id in active_ids {
            self.step_single_parent(&parent_id, now_ms);
        }
    }

    fn step_single_parent(&self, parent_id: &str, now_ms: u64) {
        let Ok(ctx) = self.current_ctx() else {
            return;
        };
        let (actions, inst_id, became_terminal) = {
            let mut st = self.state.borrow_mut();
            if st.awaiting_startup_reconcile.contains(parent_id)
                || st.pending_child_submits.contains_key(parent_id)
            {
                return;
            }
            let inst_id = st
                .parents
                .get(parent_id)
                .and_then(|p| p.instrument_id.parse::<InstrumentId>().ok());
            let quote = inst_id
                .and_then(|id| {
                    st.latest_quotes
                        .get(&id)
                        .copied()
                        .or_else(|| ctx.cache.borrow().quote(&id).copied())
                })
                .and_then(quote_tick_to_market_quote);

            let ManagerState {
                parents,
                fenced_instances,
                last_persist_errors,
                next_persist_retry_at,
                ..
            } = &mut *st;
            let Some(parent) = parents.get_mut(parent_id) else {
                return;
            };
            if let Some(owner_sid) = parent.owner_strategy_id.as_deref()
                && (fenced_instances.contains(&(
                    owner_sid.to_owned(),
                    parent.owner_epoch,
                    parent.run_epoch,
                )) || !ctx.is_strategy_instance_active_unfrozen(
                    StrategyId::from(owner_sid),
                    parent.owner_epoch,
                    parent.run_epoch,
                ))
            {
                return;
            }
            let prev_status = parent.status;
            let actions = parent.on_tick(now_ms, quote);
            let terminal = parent.status.is_terminal();
            let has_submit_child = actions
                .iter()
                .any(|a| matches!(a, SmartOrderAction::SubmitChild { .. }));
            if terminal
                || (!has_submit_child && (parent.status != prev_status || !actions.is_empty()))
            {
                self.finalize_parent_after_transition(
                    &ctx,
                    parent,
                    last_persist_errors,
                    next_persist_retry_at,
                );
            } else if has_submit_child {
                // `execute_actions` strictly persists the parent with `active_child_id` off
                // `LocalSet` BEFORE venue dispatch, avoiding a duplicate SQLite write here.
                let _ = self.bump_parent_revision(parent_id);
            }
            (actions, inst_id, terminal && !prev_status.is_terminal())
        };

        if !actions.is_empty()
            && let Some(inst_id) = inst_id
        {
            self.execute_actions(&ctx, parent_id, inst_id, actions, now_ms);
        }
        if became_terminal && let Some(inst_id) = inst_id {
            self.maybe_unpin_unused_quotes(inst_id);
        }
        self.state_notify.notify_waiters();
    }

    fn execute_actions(
        &self,
        ctx: &LiveNodeContext,
        parent_id: &str,
        inst_id: InstrumentId,
        actions: Vec<SmartOrderAction>,
        now_ms: u64,
    ) {
        let instrument: Option<InstrumentAny> = ctx.cache.borrow().instrument(&inst_id).cloned();
        let quote_tick = self
            .state
            .borrow()
            .latest_quotes
            .get(&inst_id)
            .copied()
            .or_else(|| ctx.cache.borrow().quote(&inst_id).copied());
        let ts_now = get_atomic_clock_realtime().get_time_ns();

        for action in actions {
            match action {
                SmartOrderAction::SubmitChild {
                    ref client_order_id,
                    reduce_only,
                    ..
                } => {
                    let owner_meta = {
                        let st = self.state.borrow();
                        st.parents
                            .get(parent_id)
                            .filter(|p| !p.status.is_terminal())
                            .map(|p| {
                                (
                                    p.owner_strategy_id.clone(),
                                    p.owner_epoch,
                                    p.run_epoch,
                                    p.owner_strategy_id.as_ref().is_some_and(|sid| {
                                        st.fenced_instances.contains(&(
                                            sid.clone(),
                                            p.owner_epoch,
                                            p.run_epoch,
                                        ))
                                    }),
                                )
                            })
                    };
                    let Some((owner_strategy_id, owner_epoch, run_epoch, is_fenced)) = owner_meta
                    else {
                        continue;
                    };

                    // Strategy instance fence: NEVER emit a child slice once the owning instance
                    // is stopped, frozen for handover, paused, or superseded by a newer epoch.
                    if let Some(ref owner_sid) = owner_strategy_id {
                        let sid = StrategyId::from(owner_sid.as_str());
                        if is_fenced
                            || !ctx.is_strategy_instance_active_unfrozen(
                                sid,
                                owner_epoch,
                                run_epoch,
                            )
                        {
                            let mut st = self.state.borrow_mut();
                            if let Some(parent) = st.parents.get_mut(parent_id) {
                                parent.rollback_undispatched_submit(client_order_id, now_ms);
                                parent.pause(now_ms);
                                self.persist_parent_best_effort(ctx, parent);
                            }
                            self.state_notify.notify_waiters();
                            continue;
                        }
                    }

                    // Opening dispatch gate: respect `halt` (including in-flight halt), `nuke`,
                    // startup cleanup, restore, and orphan latches.
                    if !reduce_only
                        && (ctx.risk_gate.is_paused_or_halting()
                            || ctx.is_nuke_in_progress()
                            || ctx.risk_gate.restored_reconcile_required()
                            || ctx.risk_gate.startup_intent_cleanup_blocked()
                            || ctx.risk_gate.orphan_reconcile_required())
                    {
                        let mut st = self.state.borrow_mut();
                        if let Some(parent) = st.parents.get_mut(parent_id) {
                            parent.rollback_undispatched_submit(client_order_id, now_ms);
                            parent.pause(now_ms);
                            self.persist_parent_best_effort(ctx, parent);
                        }
                        self.state_notify.notify_waiters();
                        continue;
                    }
                    let Some(ref inst) = instrument else {
                        self.fail_child_sync(
                            ctx,
                            parent_id,
                            client_order_id.clone(),
                            format!("Instrument {inst_id} missing from Cache"),
                            now_ms,
                        );
                        continue;
                    };
                    let child_strategy_id = owner_strategy_id.as_deref().map_or_else(
                        || StrategyId::from(MANUAL_DESK_STRATEGY_ID),
                        StrategyId::from,
                    );
                    let (order, params, notional) = match build_child_order(
                        ctx.trader_id,
                        child_strategy_id,
                        inst,
                        &action,
                        quote_tick,
                        ts_now,
                    ) {
                        Ok(v) => v,
                        Err(err) => {
                            self.fail_child_sync(
                                ctx,
                                parent_id,
                                client_order_id.clone(),
                                err.message,
                                now_ms,
                            );
                            continue;
                        }
                    };
                    let cid = order.client_order_id();
                    // Pillar 3: enforce opening adverse-direction price protection & abnormal
                    // spread guard uniformly on every smart-order child slice (only confirmed
                    // non-reversing reduce_only orders are exempt).
                    let price_guard_res: Result<(), CommandError> = {
                        let checks = extract_opening_price_checks(
                            std::slice::from_ref(&order),
                            params.as_ref(),
                            inst,
                            quote_tick,
                        );
                        let book = ctx.order_book_freshness(inst_id, quote_tick);
                        let cache = ctx.cache.borrow();
                        let mut res = Ok(());
                        for check in &checks {
                            if let Err(err) = ctx
                                .risk_gate
                                .check_opening_price_protection(&cache, check, &book, None)
                            {
                                res = Err(err);
                                break;
                            }
                        }
                        res
                    };
                    if let Err(err) = price_guard_res {
                        self.fail_child_sync(
                            ctx,
                            parent_id,
                            client_order_id.clone(),
                            err.message,
                            now_ms,
                        );
                        continue;
                    }
                    let alloc_res = if reduce_only {
                        ctx.risk_gate.check_submit_rate_limit(1)
                    } else {
                        let cache = ctx.cache.borrow();
                        ctx.risk_gate
                            .allocate_child_from_parent(parent_id, cid, notional, &cache)
                    };
                    if let Err(err) = alloc_res {
                        self.fail_child_sync(
                            ctx,
                            parent_id,
                            client_order_id.clone(),
                            err.message,
                            now_ms,
                        );
                        continue;
                    }

                    // Persist parent with active_child_id STRICTLY BEFORE wire dispatch so
                    // restart never double-submits this slice! When DB-backed, enqueue in strict
                    // FIFO order on `LocalSet` and offload the blocking commit wait onto
                    // `spawn_blocking` inside a tracked `spawn_local` task so `LocalSet` (connect,
                    // queries, cancels) NEVER stalls behind a write-locked SQLite FIFO writer.
                    if let Some(db) = ctx.intent_db.clone() {
                        let enqueue_info = {
                            let st = self.state.borrow();
                            let mgr_weak = st.attached.as_ref().map(|a| a.mgr_weak.clone());
                            match (st.parents.get(parent_id), mgr_weak) {
                                (Some(parent), Some(mgr_weak)) => {
                                    let rev = self.parent_revision(parent_id);
                                    let snapshot = parent.clone();
                                    match parent_to_persisted(&snapshot).and_then(|row| {
                                        db.enqueue_upsert_smart_order_parent_with_ack(&row)
                                            .map_err(|err| {
                                                CommandError::new(
                                                    "algo_persist_failed",
                                                    format!(
                                                        "Failed to persist smart order {parent_id}: {err}"
                                                    ),
                                                )
                                            })
                                    }) {
                                        Ok(rx) => Ok((mgr_weak, snapshot, rev, rx)),
                                        Err(err) => Err(err),
                                    }
                                }
                                _ => Err(CommandError::new(
                                    "algo_not_found",
                                    format!(
                                        "Smart order {parent_id:?} disappeared before dispatch"
                                    ),
                                )),
                            }
                        };
                        let (mgr_weak, parent_snapshot, persist_rev, rx) = match enqueue_info {
                            Ok(v) => v,
                            Err(err) => {
                                if !reduce_only {
                                    ctx.risk_gate.settle_parent_child(
                                        parent_id,
                                        &cid,
                                        Decimal::ZERO,
                                        notional,
                                    );
                                }
                                self.fail_child_sync(
                                    ctx,
                                    parent_id,
                                    client_order_id.clone(),
                                    err.message,
                                    now_ms,
                                );
                                continue;
                            }
                        };

                        let parent_id_owned = parent_id.to_owned();
                        let client_order_id_owned = client_order_id.clone();
                        let ctx_clone = ctx.clone();
                        let inst_cloned = inst.clone();
                        let owner_strategy_id_owned = owner_strategy_id.clone();
                        let submit_token = self.next_submit_token();

                        {
                            let mut st = self.state.borrow_mut();
                            if let Some(prev) = st.pending_child_submits.insert(
                                parent_id_owned.clone(),
                                PendingChildSubmit {
                                    submit_token,
                                    cid,
                                    reduce_only,
                                    allocated_notional: notional,
                                },
                            ) && let Some(attached) = st.attached.as_mut()
                                && let Some(prev_handle) =
                                    attached.pending_submit_handles.remove(&prev.submit_token)
                            {
                                prev_handle.abort();
                            }
                        }

                        let handle = tokio::task::spawn_local(async move {
                            let persist_res = {
                                let _guard = ctx_clone.enter_blocking_db_op();
                                tokio::task::spawn_blocking(move || {
                                    rx.recv().map_err(|_| {
                                        anyhow::anyhow!("VeloIntentDatabase writer stopped")
                                    })?
                                })
                                .await
                            };

                            let Some(mgr) = mgr_weak.upgrade() else {
                                if !reduce_only {
                                    ctx_clone.risk_gate.settle_parent_child(
                                        &parent_id_owned,
                                        &cid,
                                        Decimal::ZERO,
                                        notional,
                                    );
                                }
                                return;
                            };

                            let still_pending = {
                                let mut st = mgr.state.borrow_mut();
                                if let Some(attached) = st.attached.as_mut() {
                                    attached.pending_submit_handles.remove(&submit_token);
                                }
                                let matches =
                                    st.pending_child_submits.get(&parent_id_owned).is_some_and(
                                        |p| p.submit_token == submit_token && p.cid == cid,
                                    );
                                if matches {
                                    st.pending_child_submits.remove(&parent_id_owned);
                                }
                                matches
                            };

                            let persist_err = match persist_res {
                                Ok(Ok(())) => None,
                                Ok(Err(err)) => Some(format!(
                                    "Failed to persist smart order {parent_id_owned}: {err}"
                                )),
                                Err(join_err) => Some(format!(
                                    "Failed to persist smart order {parent_id_owned} (task failed): {join_err}"
                                )),
                            };

                            if persist_err.is_none() {
                                mgr.drain_committed_non_terminal_acks();
                                mgr.remember_committed_parent_at_rev(&parent_snapshot, persist_rev);
                            }

                            if !still_pending {
                                // Canceled, halted, paused, or detached while awaiting SQLite:
                                // risk allocation was already settled when removed from
                                // `pending_child_submits`; submit ZERO child orders to venue!
                                return;
                            }

                            if let Some(err_msg) = persist_err {
                                if !reduce_only {
                                    ctx_clone.risk_gate.settle_parent_child(
                                        &parent_id_owned,
                                        &cid,
                                        Decimal::ZERO,
                                        notional,
                                    );
                                }
                                mgr.fail_child_sync(
                                    &ctx_clone,
                                    &parent_id_owned,
                                    client_order_id_owned,
                                    err_msg,
                                    mgr.now_ms(),
                                );
                                mgr.wake_driver.notify_one();
                                return;
                            }

                            // Re-verify all lifecycle/deadline/risk/price-guard/fence guards strictly BEFORE venue send.
                            let now_after = mgr.now_ms();
                            enum PreSendGuardOutcome {
                                Allow,
                                SkipUnchanged,
                                BlockedRollback,
                                PriceGuardDenied(String),
                                ExpiredTerminal { persisted_sync: bool },
                            }
                            let guard_outcome = {
                                let mut st = mgr.state.borrow_mut();
                                let can_dispatch =
                                    st.parents.get(&parent_id_owned).is_some_and(|p| {
                                        p.status == SmartOrderStatus::Active
                                            && p.active_child_id.as_deref() == Some(cid.as_str())
                                            && !st
                                                .awaiting_startup_reconcile
                                                .contains(&parent_id_owned)
                                    });
                                if !can_dispatch {
                                    PreSendGuardOutcome::SkipUnchanged
                                } else if st.parents.get(&parent_id_owned).is_some_and(|p| {
                                    p.deadline_ms.is_some_and(|deadline| now_after >= deadline)
                                }) {
                                    if !reduce_only {
                                        ctx_clone.risk_gate.settle_parent_child(
                                            &parent_id_owned,
                                            &cid,
                                            Decimal::ZERO,
                                            notional,
                                        );
                                    }
                                    let ManagerState {
                                        parents,
                                        last_persist_errors,
                                        next_persist_retry_at,
                                        ..
                                    } = &mut *st;
                                    let persisted_sync =
                                        if let Some(parent) = parents.get_mut(&parent_id_owned) {
                                            parent.rollback_undispatched_submit(
                                                &client_order_id_owned,
                                                now_after,
                                            );
                                            let _ = parent.on_tick(now_after, None);
                                            mgr.finalize_parent_after_transition(
                                                &ctx_clone,
                                                parent,
                                                last_persist_errors,
                                                next_persist_retry_at,
                                            )
                                        } else {
                                            false
                                        };
                                    PreSendGuardOutcome::ExpiredTerminal { persisted_sync }
                                } else {
                                    let strategy_blocked =
                                        owner_strategy_id_owned.as_deref().is_some_and(|sid| {
                                            st.fenced_instances.contains(&(
                                                sid.to_owned(),
                                                owner_epoch,
                                                run_epoch,
                                            )) || !ctx_clone.is_strategy_instance_active_unfrozen(
                                                StrategyId::from(sid),
                                                owner_epoch,
                                                run_epoch,
                                            )
                                        });
                                    let opening_blocked = !reduce_only
                                        && (ctx_clone.risk_gate.is_paused_or_halting()
                                            || ctx_clone.is_nuke_in_progress()
                                            || ctx_clone.risk_gate.restored_reconcile_required()
                                            || ctx_clone
                                                .risk_gate
                                                .startup_intent_cleanup_blocked()
                                            || ctx_clone.risk_gate.orphan_reconcile_required());
                                    if strategy_blocked || opening_blocked {
                                        if let Some(parent) = st.parents.get_mut(&parent_id_owned) {
                                            parent.rollback_undispatched_submit(
                                                &client_order_id_owned,
                                                now_after,
                                            );
                                            parent.pause(now_after);
                                            mgr.persist_parent_best_effort(&ctx_clone, parent);
                                        }
                                        PreSendGuardOutcome::BlockedRollback
                                    } else {
                                        // Re-validate the actual rounded child execution price
                                        // against the CURRENT fresh two-sided orderbook after
                                        // SQLite persistence waited, so a book that turned stale,
                                        // wide, or adverse during DB lock contention NEVER
                                        // dispatches to the venue.
                                        let cached_quote =
                                            ctx_clone.cache.borrow().quote(&inst_id).copied();
                                        let mgr_quote = st.latest_quotes.get(&inst_id).copied();
                                        let current_quote = match (mgr_quote, cached_quote) {
                                            (Some(m), Some(c)) => {
                                                if (c.ts_init, c.ts_event) > (m.ts_init, m.ts_event)
                                                {
                                                    Some(c)
                                                } else {
                                                    Some(m)
                                                }
                                            }
                                            (Some(m), None) => Some(m),
                                            (None, Some(c)) => Some(c),
                                            (None, None) => None,
                                        };
                                        let post_wait_price_guard: Result<(), CommandError> = {
                                            let checks = extract_opening_price_checks(
                                                std::slice::from_ref(&order),
                                                params.as_ref(),
                                                &inst_cloned,
                                                current_quote,
                                            );
                                            let book = ctx_clone
                                                .order_book_freshness(inst_id, current_quote);
                                            let cache = ctx_clone.cache.borrow();
                                            let mut res = Ok(());
                                            for check in &checks {
                                                if let Err(err) = ctx_clone
                                                    .risk_gate
                                                    .check_opening_price_protection(
                                                        &cache, check, &book, None,
                                                    )
                                                {
                                                    res = Err(err);
                                                    break;
                                                }
                                            }
                                            res
                                        };
                                        if let Err(err) = post_wait_price_guard {
                                            PreSendGuardOutcome::PriceGuardDenied(err.message)
                                        } else {
                                            st.children.insert(
                                                cid,
                                                ChildTrack {
                                                    parent_id: parent_id_owned.clone(),
                                                    allocated_notional: if reduce_only {
                                                        Decimal::ZERO
                                                    } else {
                                                        notional
                                                    },
                                                    filled_notional: Decimal::ZERO,
                                                },
                                            );
                                            PreSendGuardOutcome::Allow
                                        }
                                    }
                                }
                            };

                            match guard_outcome {
                                PreSendGuardOutcome::Allow => {}
                                PreSendGuardOutcome::SkipUnchanged
                                | PreSendGuardOutcome::BlockedRollback => {
                                    if !reduce_only {
                                        ctx_clone.risk_gate.settle_parent_child(
                                            &parent_id_owned,
                                            &cid,
                                            Decimal::ZERO,
                                            notional,
                                        );
                                    }
                                    mgr.wake_driver.notify_one();
                                    mgr.state_notify.notify_waiters();
                                    return;
                                }
                                PreSendGuardOutcome::PriceGuardDenied(reason) => {
                                    if !reduce_only {
                                        ctx_clone.risk_gate.settle_parent_child(
                                            &parent_id_owned,
                                            &cid,
                                            Decimal::ZERO,
                                            notional,
                                        );
                                    }
                                    mgr.fail_child_sync(
                                        &ctx_clone,
                                        &parent_id_owned,
                                        client_order_id_owned,
                                        reason,
                                        now_after,
                                    );
                                    mgr.wake_driver.notify_one();
                                    mgr.state_notify.notify_waiters();
                                    return;
                                }
                                PreSendGuardOutcome::ExpiredTerminal { persisted_sync } => {
                                    if persisted_sync {
                                        mgr.maybe_unpin_unused_quotes(inst_id);
                                    }
                                    mgr.wake_driver.notify_one();
                                    mgr.state_notify.notify_waiters();
                                    return;
                                }
                            }

                            let submit_res = if owner_strategy_id_owned.is_some() {
                                ctx_clone
                                    .submit_strategy_smart_order_child(
                                        child_strategy_id,
                                        owner_epoch,
                                        run_epoch,
                                        order,
                                        params,
                                    )
                                    .map_err(|e| anyhow::anyhow!(e.message))
                            } else {
                                ctx_clone
                                    .submit_via_manual_desk(order, params)
                                    .map(|_| ())
                                    .map_err(|e| anyhow::anyhow!(e.message))
                            };
                            if let Err(err) = submit_res {
                                let track = mgr.state.borrow_mut().children.remove(&cid);
                                if let Some(track) = track {
                                    ctx_clone.risk_gate.settle_parent_child(
                                        &parent_id_owned,
                                        &cid,
                                        Decimal::ZERO,
                                        track.allocated_notional,
                                    );
                                }
                                mgr.fail_child_sync(
                                    &ctx_clone,
                                    &parent_id_owned,
                                    client_order_id_owned,
                                    err.to_string(),
                                    mgr.now_ms(),
                                );
                            } else if !mgr.is_cancel_persist_pending(&parent_id_owned) {
                                let snap =
                                    mgr.state.borrow().parents.get(&parent_id_owned).cloned();
                                if let Some(snap) = snap
                                    && !snap.status.is_terminal()
                                {
                                    ctx_clone.deliver_strategy_smart_order_event(&snap);
                                }
                            }
                            mgr.wake_driver.notify_one();
                            mgr.state_notify.notify_waiters();
                        });

                        if let Some(attached) = self.state.borrow_mut().attached.as_mut() {
                            attached.pending_submit_handles.insert(submit_token, handle);
                        }
                        continue;
                    }

                    self.state.borrow_mut().children.insert(
                        cid,
                        ChildTrack {
                            parent_id: parent_id.to_owned(),
                            allocated_notional: if reduce_only { Decimal::ZERO } else { notional },
                            filled_notional: Decimal::ZERO,
                        },
                    );

                    let submit_res = if owner_strategy_id.is_some() {
                        ctx.submit_strategy_smart_order_child(
                            child_strategy_id,
                            owner_epoch,
                            run_epoch,
                            order,
                            params,
                        )
                        .map_err(|e| anyhow::anyhow!(e.message))
                    } else {
                        ctx.submit_via_manual_desk(order, params)
                            .map(|_| ())
                            .map_err(|e| anyhow::anyhow!(e.message))
                    };
                    if let Err(err) = submit_res {
                        let track = self.state.borrow_mut().children.remove(&cid);
                        if let Some(track) = track {
                            ctx.risk_gate.settle_parent_child(
                                parent_id,
                                &cid,
                                Decimal::ZERO,
                                track.allocated_notional,
                            );
                        }
                        self.fail_child_sync(
                            ctx,
                            parent_id,
                            client_order_id.clone(),
                            err.to_string(),
                            now_ms,
                        );
                    }
                }
                SmartOrderAction::CancelChild { client_order_id } => {
                    let cid = ClientOrderId::from(client_order_id.as_str());
                    let existing = ctx.cache.borrow().order(&cid).map(|o| (*o).clone());
                    let Some(order) = existing else {
                        let mut st = self.state.borrow_mut();
                        let ManagerState {
                            parents,
                            last_persist_errors,
                            next_persist_retry_at,
                            ..
                        } = &mut *st;
                        if let Some(parent) = parents.get_mut(parent_id) {
                            parent.awaiting_cancel_confirm = false;
                            parent.last_error = Some(format!(
                                "Cancel child {client_order_id} failed: order missing from Cache"
                            ));
                            parent.updated_at_ms = parent.updated_at_ms.max(now_ms);
                            self.finalize_parent_after_transition(
                                ctx,
                                parent,
                                last_persist_errors,
                                next_persist_retry_at,
                            );
                        }
                        self.wake_driver.notify_one();
                        self.state_notify.notify_waiters();
                        continue;
                    };
                    if order.is_closed() {
                        let filled = order.filled_qty().as_decimal();
                        let ev = match order.status() {
                            OrderStatus::Filled => ChildOrderEvent::Filled {
                                client_order_id,
                                cum_filled_qty: filled,
                                is_closed: true,
                            },
                            OrderStatus::Expired => ChildOrderEvent::Expired {
                                client_order_id,
                                cum_filled_qty: filled,
                            },
                            OrderStatus::Rejected => ChildOrderEvent::Rejected {
                                client_order_id,
                                cum_filled_qty: filled,
                                reason: "Rejected before cancel dispatch".into(),
                            },
                            OrderStatus::Denied => ChildOrderEvent::Denied {
                                client_order_id,
                                reason: "Denied before cancel dispatch".into(),
                            },
                            _ => ChildOrderEvent::Canceled {
                                client_order_id,
                                cum_filled_qty: filled,
                                reason: None,
                            },
                        };
                        let track = self.state.borrow_mut().children.remove(&cid);
                        if let Some(track) = track {
                            let unfilled = (track.allocated_notional - track.filled_notional)
                                .max(Decimal::ZERO);
                            ctx.risk_gate.settle_parent_child(
                                parent_id,
                                &cid,
                                track.filled_notional,
                                unfilled,
                            );
                        }
                        let (follow, became_terminal) = {
                            let mut st = self.state.borrow_mut();
                            let market_quote = quote_tick.and_then(quote_tick_to_market_quote);
                            let ManagerState {
                                parents,
                                last_persist_errors,
                                next_persist_retry_at,
                                ..
                            } = &mut *st;
                            if let Some(parent) = parents.get_mut(parent_id) {
                                let follow = parent.on_child_event(ev, now_ms, market_quote);
                                let terminal = parent.status.is_terminal();
                                self.finalize_parent_after_transition(
                                    ctx,
                                    parent,
                                    last_persist_errors,
                                    next_persist_retry_at,
                                );
                                (follow, terminal)
                            } else {
                                (Vec::new(), false)
                            }
                        };
                        if !follow.is_empty() {
                            self.execute_actions(ctx, parent_id, inst_id, follow, now_ms);
                        }
                        if became_terminal {
                            self.maybe_unpin_unused_quotes(inst_id);
                        }
                        self.wake_driver.notify_one();
                        self.state_notify.notify_waiters();
                        continue;
                    }
                    let cancel_res = ctx.cancel_order_for_smart_order(&order);
                    if let Err(err) = cancel_res {
                        let mut st = self.state.borrow_mut();
                        let ManagerState {
                            parents,
                            last_persist_errors,
                            next_persist_retry_at,
                            ..
                        } = &mut *st;
                        if let Some(parent) = parents.get_mut(parent_id) {
                            parent.awaiting_cancel_confirm = false;
                            parent.last_error = Some(format!(
                                "Cancel child {client_order_id} dispatch failed: {err}"
                            ));
                            parent.updated_at_ms = parent.updated_at_ms.max(now_ms);
                            self.finalize_parent_after_transition(
                                ctx,
                                parent,
                                last_persist_errors,
                                next_persist_retry_at,
                            );
                        }
                        self.wake_driver.notify_one();
                        self.state_notify.notify_waiters();
                    }
                }
            }
        }
    }

    fn fail_child_sync(
        &self,
        ctx: &LiveNodeContext,
        parent_id: &str,
        client_order_id: String,
        reason: String,
        now_ms: u64,
    ) {
        let terminal_inst = {
            let mut st = self.state.borrow_mut();
            let ManagerState {
                parents,
                last_persist_errors,
                next_persist_retry_at,
                ..
            } = &mut *st;
            if let Some(parent) = parents.get_mut(parent_id) {
                let _ = parent.on_child_event(
                    ChildOrderEvent::Denied {
                        client_order_id,
                        reason,
                    },
                    now_ms,
                    None,
                );
                self.finalize_parent_after_transition(
                    ctx,
                    parent,
                    last_persist_errors,
                    next_persist_retry_at,
                );
                if parent.status.is_terminal() {
                    parent.instrument_id.parse::<InstrumentId>().ok()
                } else {
                    None
                }
            } else {
                None
            }
        };
        if let Some(inst_id) = terminal_inst {
            self.maybe_unpin_unused_quotes(inst_id);
        }
        self.state_notify.notify_waiters();
    }

    fn next_driver_sleep(&self) -> Option<Duration> {
        let now_ms = self.now_ms();
        let st = self.state.borrow();
        let mut earliest_ms: Option<u64> = None;
        for parent in st.parents.values() {
            if st.awaiting_startup_reconcile.contains(&parent.parent_id) {
                continue;
            }
            let next_ms = if let Some(next_ms) = parent.next_wakeup_ms() {
                Some(next_ms)
            } else if matches!(
                parent.status,
                SmartOrderStatus::Canceling | SmartOrderStatus::Halted
            ) && parent.active_child_id.is_some()
                && !parent.awaiting_cancel_confirm
            {
                Some(now_ms.saturating_add(ACTIVE_POLL_INTERVAL_MS))
            } else {
                None
            };
            if let Some(next_ms) = next_ms {
                earliest_ms = Some(match earliest_ms {
                    Some(cur) => cur.min(next_ms),
                    None => next_ms,
                });
            }
        }
        let mut scheduled = earliest_ms.map(|target| {
            let delta = target.saturating_sub(now_ms).min(ACTIVE_POLL_INTERVAL_MS);
            Duration::from_millis(delta.max(1))
        });
        if !st.last_persist_errors.is_empty() {
            let retry = st.next_persist_retry_at.map_or_else(
                || Duration::from_millis(ACTIVE_POLL_INTERVAL_MS),
                |at| at.saturating_duration_since(Instant::now()),
            );
            scheduled = Some(scheduled.map_or(retry, |dur| dur.min(retry)));
        }
        if !st.awaiting_startup_reconcile.is_empty()
            && let Some(retry_at) = st.next_deferred_recovery_retry_at
        {
            let retry = retry_at.saturating_duration_since(Instant::now());
            scheduled = Some(scheduled.map_or(retry, |dur| dur.min(retry)));
        }
        if st
            .attached
            .as_ref()
            .is_some_and(|attached| attached.ctx.risk_gate.has_pending_resume())
        {
            let poll = Duration::from_millis(10);
            scheduled = Some(scheduled.map_or(poll, |dur| dur.min(poll)));
        }
        scheduled
    }
}

#[async_trait(?Send)]
impl EmergencyStopParticipant for SmartOrderManager {
    fn participant_name(&self) -> &'static str {
        "smart_order_manager"
    }

    async fn freeze_and_cancel_pending(&self) -> EmergencyFreezeSummary {
        let now_ms = self.now_ms();
        let mut summary = EmergencyFreezeSummary {
            participant: self.participant_name().to_owned(),
            ..EmergencyFreezeSummary::default()
        };

        let ctx = self.state.borrow().attached.as_ref().map(|a| a.ctx.clone());
        let mut children_to_cancel: Vec<(String, ClientOrderId)> = Vec::new();
        let mut terminal_insts: Vec<InstrumentId> = Vec::new();
        {
            let mut st = self.state.borrow_mut();
            let ManagerState {
                parents,
                pending_child_submits,
                awaiting_startup_reconcile,
                fenced_instances,
                last_persist_errors,
                next_persist_retry_at,
                last_deferred_recovery_error,
                next_deferred_recovery_retry_at,
                attached,
                ..
            } = &mut *st;
            for parent in parents.values_mut() {
                if let Some(ref owner_sid) = parent.owner_strategy_id {
                    fenced_instances.insert((
                        owner_sid.clone(),
                        parent.owner_epoch,
                        parent.run_epoch,
                    ));
                    self.settled_terminal_events
                        .borrow_mut()
                        .insert(parent.parent_id.clone());
                }
                if !parent.status.is_active() {
                    continue;
                }
                if let Some(pending) = take_pending_child_submit_fields(
                    pending_child_submits,
                    attached,
                    &parent.parent_id,
                ) {
                    if let Some(ctx) = &ctx
                        && !pending.reduce_only
                    {
                        ctx.risk_gate.settle_parent_child(
                            &parent.parent_id,
                            &pending.cid,
                            Decimal::ZERO,
                            pending.allocated_notional,
                        );
                    }
                    parent.rollback_undispatched_submit(pending.cid.as_str(), now_ms);
                }
                remove_awaiting_startup_reconcile_fields(
                    awaiting_startup_reconcile,
                    last_deferred_recovery_error,
                    next_deferred_recovery_retry_at,
                    &parent.parent_id,
                );
                summary.frozen_count += 1;
                summary.frozen_ids.push(parent.parent_id.clone());

                let active_child = parent.halt(now_ms, "Halted by emergency stop (nuke)");
                if let Some(cid_str) = active_child {
                    children_to_cancel.push((
                        parent.parent_id.clone(),
                        ClientOrderId::from(cid_str.as_str()),
                    ));
                    summary.canceled_pending_count += 1;
                }

                if let Some(ctx) = &ctx {
                    if !self.finalize_parent_after_transition(
                        ctx,
                        parent,
                        last_persist_errors,
                        next_persist_retry_at,
                    ) && let Some(err_msg) = last_persist_errors.get(&parent.parent_id)
                    {
                        summary.errors.push(format!(
                            "Failed to persist halted state for {}: {err_msg}",
                            parent.parent_id
                        ));
                    }
                    if let Ok(inst_id) = parent.instrument_id.parse::<InstrumentId>() {
                        terminal_insts.push(inst_id);
                    }
                }
            }
        }

        // Best-effort cancel any live active children (manual or strategy-owned); NukeManager's
        // Canceling phase also authoritatively verifies and cancels all VELO-ALGO-* orders.
        let mut undispatched_parents: Vec<String> = Vec::new();
        if let Some(ctx) = &ctx {
            for (parent_id, cid) in children_to_cancel {
                let existing = ctx.cache.borrow().order(&cid).map(|o| (*o).clone());
                let dispatched = match existing {
                    Some(order) if !order.is_closed() => {
                        ctx.cancel_order_for_smart_order(&order).is_ok()
                    }
                    _ => false,
                };
                if !dispatched {
                    undispatched_parents.push(parent_id);
                }
            }
        } else {
            undispatched_parents.extend(children_to_cancel.into_iter().map(|(pid, _)| pid));
        }
        if !undispatched_parents.is_empty() {
            let mut st = self.state.borrow_mut();
            for pid in undispatched_parents {
                if let Some(parent) = st.parents.get_mut(&pid) {
                    parent.awaiting_cancel_confirm = false;
                }
            }
        }
        for inst_id in terminal_insts {
            self.maybe_unpin_unused_quotes(inst_id);
        }

        self.wake_driver.notify_one();
        self.state_notify.notify_waiters();
        summary
    }
}

async fn run_driver_loop(
    mgr_weak: Weak<SmartOrderManager>,
    mut event_rx: mpsc::UnboundedReceiver<BusEvent>,
    mut cancel_rx: watch::Receiver<bool>,
    wake_driver: Rc<Notify>,
) {
    let mut timer_deadline: Option<Instant> = None;

    loop {
        if *cancel_rx.borrow() {
            break;
        }
        let Some(mgr) = mgr_weak.upgrade() else {
            break;
        };

        // Run due terminal persistence, deferred recovery retries, and ready deferred resumes
        // unconditionally before checking timers/events.
        mgr.complete_pending_resume_if_ready();
        mgr.retry_pending_terminal_persists_if_due().await;
        mgr.retry_deferred_startup_recovery_if_due();

        // Maintain an absolute deadline across loop iterations so frequent bus/quote events can
        // NEVER push back or starve timer ticks or pending SQLite terminal persistence retries.
        let now = Instant::now();
        timer_deadline = match mgr.next_driver_sleep() {
            Some(dur) => {
                let candidate = now + dur;
                Some(timer_deadline.map_or(candidate, |cur| cur.min(candidate)))
            }
            None => None,
        };

        if let Some(dl) = timer_deadline
            && now >= dl
        {
            timer_deadline = None;
            mgr.tick_all_active().await;
            continue;
        }
        drop(mgr);

        tokio::select! {
            biased;
            res = cancel_rx.changed() => {
                if res.is_err() || *cancel_rx.borrow() {
                    break;
                }
            }
            () = async {
                match timer_deadline {
                    Some(dl) => tokio::time::sleep_until(dl).await,
                    None => std::future::pending().await,
                }
            } => {
                timer_deadline = None;
                if let Some(mgr) = mgr_weak.upgrade() {
                    mgr.complete_pending_resume_if_ready();
                    mgr.tick_all_active().await;
                } else {
                    break;
                }
            }
            maybe_ev = event_rx.recv() => {
                let Some(ev) = maybe_ev else {
                    break;
                };
                if let Some(mgr) = mgr_weak.upgrade() {
                    mgr.handle_bus_event(ev);
                    for _ in 0..64 {
                        if let Some(dl) = timer_deadline
                            && Instant::now() >= dl
                        {
                            break;
                        }
                        match event_rx.try_recv() {
                            Ok(next_ev) => mgr.handle_bus_event(next_ev),
                            Err(_) => break,
                        }
                    }
                    mgr.complete_pending_resume_if_ready();
                    mgr.retry_pending_terminal_persists_if_due().await;
                    mgr.retry_deferred_startup_recovery_if_due();
                    if let Some(dl) = timer_deadline
                        && Instant::now() >= dl
                    {
                        timer_deadline = None;
                        mgr.tick_all_active().await;
                    }
                } else {
                    break;
                }
            }
            () = wake_driver.notified() => {
                timer_deadline = None;
                if let Some(mgr) = mgr_weak.upgrade() {
                    mgr.complete_pending_resume_if_ready();
                    mgr.tick_all_active().await;
                } else {
                    break;
                }
            }
        }
    }
}
